//! Remise des événements aux consommateurs (`./dispatch.sdd`).
//!
//! Le dispatcher (DSD `miryad-core/events`, `FR-3`, `FR-5`, `DEC-2`) : [`dispatch_once`] est
//! un cycle — pour chaque consommateur enregistré (`./config.sdd`), dans une transaction, il
//! sélectionne au plus `batch_size` événements **sans ligne de remise** pour ce consommateur
//! (`ORDER BY id`), puis `batch_size` événements dont la ligne est `pending` et l'échéance
//! `next_attempt_at` atteinte (`ORDER BY next_attempt_at, id`), le tout
//! `FOR UPDATE SKIP LOCKED`, appelle `handle` sur chacun, écrit la ligne de remise — première
//! vue : `INSERT` ; reprise : `UPDATE` — puis purge les événements plus anciens que la
//! rétention dont la ligne est **soldée** pour chacun (`./delivery.sdd`). Un échec s'enregistre
//! (`pending`, `attempts + 1`, échéance `maintenant + retry_delay`) et est abandonné au
//! plafond d'essais, jamais silencieusement oublié. La remise est **au moins une fois** : la
//! ligne n'est écrite qu'après un `handle` revenu, dans la même transaction que la sélection —
//! un crash avant le commit fait re-remettre, jamais perdre. Les consommateurs (`triggers`,
//! `notifications`) sont idempotents.
//!
//! Horloge : le dispatcher est aussi une [`PeriodicJob`] de l'objet Restate périodique
//! (`/src/workflow/periodic.sdd`), préfixe `"events"`, clé `events:dispatch` —
//! [`EventsDispatcher`] à enregistrer dans les `PeriodicJobs` de l'hôte, [`start_dispatcher`] à
//! appeler au démarrage de chaque réplique (DSD `miryad-core/events`, `DEC-2`).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue::NotSet;
use sea_orm::ActiveValue::Set;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::JoinType;
use sea_orm::Order;
use sea_orm::QueryFilter;
use sea_orm::QueryOrder;
use sea_orm::QuerySelect;
use sea_orm::TransactionTrait;
use sea_orm::entity::prelude::DateTimeUtc;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::LockBehavior;
use sea_orm::sea_query::LockType;
use sea_orm::sea_query::SelectStatement;
use sea_orm::sea_query::SimpleExpr;

use super::config::EventLimits;
use super::config::current;
use super::delivery;
use super::entity;
use super::entity::Model as Event;
use super::error::EventsFailure;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::error::WorkflowError;
use crate::workflow::periodic::JobUnavailable;
use crate::workflow::periodic::PeriodicJob;
use crate::workflow::periodic::start_periodic;

/// Un consommateur d'événements enregistré par l'hôte (`./config.sdd`, DSD
/// `miryad-core/events`, `FR-3`) : `name()` est son identifiant stable dans les lignes de
/// remise (`./delivery.sdd`), `handle` traite un événement — au moins une fois, le
/// consommateur est idempotent. Le message d'erreur de `handle` est journalisé par le
/// dispatcher, jamais rendu ailleurs ; il ne contient jamais la charge utile.
#[async_trait]
pub trait EventConsumer: Send + Sync + 'static {
    /// Nom stable du consommateur : `[a-z0-9-]`, 1 à 64 octets (`./config.sdd`).
    fn name(&self) -> &'static str;

    /// Traite un événement. `Err(message)` : échec à retenter au cycle suivant ; le message
    /// est journalisé (`./dispatch.sdd`), jamais rendu.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<Delivery, String>;
}

/// L'issue d'un `handle` pour un événement (`./dispatch.sdd`, `Exposes`, amendement 2026-11-26) :
/// [`Done`](Delivery::Done) — remis, la ligne est soldée — ou [`Deferred { until }`]
/// (`Delivery::Deferred`) — à reprendre à `until`, **sans que cela compte comme un essai**
/// (`attempts` inchangé, DSD `events` `DEC-3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// Remis : ligne `delivered`, `settled_at` posé.
    Done,
    /// Différé jusqu'à `until` : ligne `pending`, `next_attempt_at = until`, `attempts`
    /// inchangé — un report n'est pas un essai.
    Deferred {
        /// Échéance de reprise.
        until: DateTimeUtc,
    },
}

/// Le résultat d'un cycle de [`dispatch_once`] : remises réussies, remises en échec
/// (`failed`), reports (`deferred`), abandons (`abandoned`) et événements purgés (`purged`)
/// (`./dispatch.sdd`, `Exposes`, amendement 2026-11-26). Chaque appel de `handle` compte une
/// fois : `delivered` + `failed` + `deferred` + `abandoned` égale le nombre d'appels du cycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchReport {
    /// Lignes de remise soldées `delivered` pendant ce cycle (succès de `handle`).
    pub delivered: u32,
    /// Appels de `handle` ayant rendu `Err` sans atteindre `max_attempts` — retentés au cycle
    /// suivant, une fois l'échéance passée.
    pub failed: u32,
    /// Appels de `handle` ayant rendu `Deferred` — reports, qui ne comptent pas comme essais.
    pub deferred: u32,
    /// Appels de `handle` ayant rendu `Err` au dernier essai autorisé — lignes `abandoned`,
    /// soldées, plus jamais remises.
    pub abandoned: u32,
    /// Événements purgés (remis à tous et plus anciens que la rétention).
    pub purged: u64,
}

/// Plafond de la purge : au plus 1 000 événements par cycle (`./dispatch.sdd`, `Must`).
const MAX_PURGE_PER_CYCLE: u64 = 1_000;

/// Un cycle du dispatcher (`./dispatch.sdd`) : pour **chaque** consommateur configuré, dans
/// une transaction, deux sélections de `batch_size` au plus, `FOR UPDATE SKIP LOCKED` — les
/// événements sans ligne de remise pour lui (`ORDER BY id`), puis ceux dont la ligne est
/// `pending` et l'échéance atteinte (`ORDER BY next_attempt_at, id`) — et `handle` sur chacun.
/// Première vue : succès : ligne `delivered` soldée à l'instant ; échec : ligne `pending` à
/// `attempts` 1, échéance `maintenant + retry_delay(1)`, journalisée — le suivant est traité
/// quand même ; report : ligne `pending` à `attempts` 0, échéance `until`. Reprise : succès :
/// `UPDATE` `delivered` ; report : échéance repoussée, `attempts` inchangé ; échec :
/// `attempts + 1`, `UPDATE` `abandoned` au plafond d'essais (`tracing::error!`) ou `pending` à
/// la prochaine échéance — puis validation. Puis purger (`FR-5`). Deux répliques parallèles ne
/// remettent jamais le même événement au même consommateur (`SKIP LOCKED`). `handle` reçoit la
/// connexion ordinaire, jamais la transaction de remise : ses écritures sont indépendantes (au
/// moins une fois, consommateur idempotent).
///
/// # Errors
///
/// [`EventsError::NotConfigured`] (`MRD-EVENTS-005`, via `EventsFailure::Invalid`) si la
/// configuration n'est pas posée ; tout `DbErr` nu par [`EventsFailure::Db`].
pub async fn dispatch_once(db: &DatabaseConnection) -> Result<DispatchReport, EventsFailure> {
    let config = current()?;
    let consumers = config.consumers();
    let limits = config.limits();
    let mut report = DispatchReport {
        delivered: 0,
        failed: 0,
        deferred: 0,
        abandoned: 0,
        purged: 0,
    };
    for consumer in consumers {
        let (ok, ko, differe, abandonne) = remettre_a(db, consumer.as_ref(), &limits).await?;
        report.delivered = report.delivered.saturating_add(ok);
        report.failed = report.failed.saturating_add(ko);
        report.deferred = report.deferred.saturating_add(differe);
        report.abandoned = report.abandoned.saturating_add(abandonne);
    }
    report.purged = purger(db, consumers, limits.retention_secs).await?;
    Ok(report)
}

/// La clé d'objet de la chaîne de dispatch (`./dispatch.sdd`, `Exposes`) : préfixe `"events"`,
/// identifiant `dispatch` — la seule clé que [`EventsDispatcher`] reconnaît.
const CLE_DISPATCH: &str = "events:dispatch";

/// Le dispatcher vu par l'horloge des tâches récurrentes (`./dispatch.sdd`, `Exposes`, DSD
/// `miryad-core/events` `DEC-2`) : une [`PeriodicJob`] de préfixe `"events"` dont le tick de la
/// clé `events:dispatch` exécute un [`dispatch_once`] et en journalise le résultat (`debug`) ou
/// l'erreur (`error`, jamais de charge utile) — `tick` journalise et rend `Ok`, les consommateurs
/// sont idempotents.
pub struct EventsDispatcher {
    db: DatabaseConnection,
}

impl EventsDispatcher {
    /// Attache la connexion du journal au dispatcher ; l'hôte l'enregistre dans les
    /// `PeriodicJobs` de son endpoint Restate.
    #[must_use]
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

#[async_trait]
impl PeriodicJob for EventsDispatcher {
    fn prefix(&self) -> &'static str {
        "events"
    }

    /// `events:dispatch` → le tick posé dans la configuration (`./config.sdd`) ; toute autre
    /// clé → `Ok(None)` (la chaîne s'arrête). Choix conservateur ( `[?]` des `Tasks` de
    /// `./dispatch.sdd`) : configuration pas encore posée, `Ok(None)` aussi — un tick sur une
    /// cellule vide ne ferait que journaliser `MRD-EVENTS-005`, et `configure` précède de toute
    /// façon le démarrage de l'endpoint.
    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable> {
        if key != CLE_DISPATCH {
            return Ok(None);
        }
        Ok(current()
            .ok()
            .map(|config| Duration::from_secs(config.limits().tick_secs)))
    }

    /// Un cycle de remise et purge, journalisé : le rapport en `debug`, l'erreur en `error`.
    /// Le `Display` d'`EventsFailure` porte le code `MRD-EVENTS-NNN` ou le `DbErr` de passage —
    /// jamais une charge utile d'événement (`Must` de `./dispatch.sdd`). Une erreur est
    /// journalisée par le dispatcher, qui rend `Ok` : les consommateurs sont idempotents.
    async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
        match dispatch_once(&self.db).await {
            Ok(rapport) => {
                tracing::debug!(
                    key,
                    delivered = rapport.delivered,
                    failed = rapport.failed,
                    deferred = rapport.deferred,
                    abandoned = rapport.abandoned,
                    purged = rapport.purged,
                    "event dispatch cycle"
                );
            }
            Err(erreur) => {
                tracing::error!(key, %erreur, "event dispatch cycle failed");
            }
        }
        Ok(())
    }
}

/// Arme la chaîne de dispatch (`./dispatch.sdd`, `Exposes`) : `start_periodic` sur la clé
/// `events:dispatch`, idempotent, à appeler au démarrage de chaque réplique — sans consommateur
/// configuré, `dispatch_once` ne remet ni ne purge rien, la chaîne tourne à vide.
///
/// # Errors
///
/// Les codes de `start_periodic` (`/src/workflow/periodic.sdd`) : `MRD-WORKFLOW-001` (ingress
/// injoignable), `MRD-WORKFLOW-002` (ingress hors `2xx`), `MRD-WORKFLOW-007` (configuration ou
/// clé invalides — la clé de cette fonction est par construction valide).
pub async fn start_dispatcher(config: &WorkflowConfig, http: &reqwest::Client) -> Result<(), WorkflowError> {
    start_periodic(config, http, CLE_DISPATCH).await
}

/// Une phase de remise pour un consommateur (`./dispatch.sdd`, case 14) : dans une transaction,
/// deux sélections de `batch_size` au plus, `FOR UPDATE SKIP LOCKED` — (1) les événements **sans
/// ligne** de remise pour ce consommateur, `ORDER BY id` ; (2) les événements dont la ligne est
/// `pending` et dont l'échéance `next_attempt_at` est atteinte, `ORDER BY next_attempt_at, id`.
/// `handle` est appelé sur la connexion ordinaire, puis la ligne est écrite — première vue :
/// `INSERT` ; reprise : `UPDATE`. Rend (remis, échecs retentés, reports, abandons).
async fn remettre_a(
    db: &DatabaseConnection,
    consumer: &dyn EventConsumer,
    bornes: &EventLimits,
) -> Result<(u32, u32, u32, u32), EventsFailure> {
    let tx = db.begin().await?;
    // `configure` (`./config.sdd`) refuse `batch_size <= 0` : la conversion échoue hors d'un
    // état atteignable par la cellule ; dans ce cas impossible, lot vide, aucune remise.
    let limite = u64::try_from(bornes.batch_size).unwrap_or(0);
    let nom = consumer.name();
    let mut compteurs = Compteurs::default();
    // (1) Première vue : événements sans aucune ligne de remise pour ce consommateur.
    let premieres_vues = entity::Entity::find()
        .filter(SimpleExpr::not_exists(remise_par_consumateur(nom)))
        .order_by(entity::Column::Id, Order::Asc)
        .limit(limite)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .all(&tx)
        .await?;
    for event in premieres_vues {
        premier_remetteur(db, &tx, consumer, bornes, &event, &mut compteurs).await?;
    }
    // (2) Reprises : lignes `pending` dont l'échéance est atteinte, les plus anciennes d'abord.
    let reprises = entity::Entity::find()
        .join(
            JoinType::InnerJoin,
            entity::Entity::belongs_to(delivery::Entity)
                .from(entity::Column::Id)
                .to(delivery::Column::EventId)
                .into(),
        )
        .filter(Expr::col((delivery::Entity, delivery::Column::Consumer)).eq(nom))
        .filter(Expr::col((delivery::Entity, delivery::Column::State)).eq(delivery::STATE_PENDING))
        .filter(Expr::col((delivery::Entity, delivery::Column::NextAttemptAt)).lte(chrono::Utc::now()))
        .order_by(
            SimpleExpr::col((delivery::Entity, delivery::Column::NextAttemptAt)),
            Order::Asc,
        )
        .order_by(entity::Column::Id, Order::Asc)
        .limit(limite)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .all(&tx)
        .await?;
    for event in reprises {
        reprendre(db, &tx, consumer, bornes, &event, &mut compteurs).await?;
    }
    tx.commit().await?;
    Ok((
        compteurs.remis,
        compteurs.echoues,
        compteurs.diffures,
        compteurs.abandonnes,
    ))
}

/// Les quatre compteurs d'une phase de remise (remis, échecs retentés, reports, abandons).
#[derive(Clone, Copy, Default)]
struct Compteurs {
    remis: u32,
    echoues: u32,
    diffures: u32,
    abandonnes: u32,
}

/// Premier envoi d'un événement (aucune ligne de remise n'existe pour ce consommateur) :
/// `INSERT` soldé `delivered` (`attempts` 1) sur [`Delivery::Done`], `INSERT` `pending` à
/// `attempts` 0 sur [`Delivery::Deferred`] (un report n'est pas un essai), `INSERT` `pending` à
/// `attempts` 1 et échéance `maintenant + retry_delay(1)` sur `Err` — ou abandon immédiat si
/// `max_attempts` vaut 1 (`Err` au premier essai).
async fn premier_remetteur(
    db: &DatabaseConnection,
    tx: &sea_orm::DatabaseTransaction,
    consumer: &dyn EventConsumer,
    bornes: &EventLimits,
    event: &Event,
    compteurs: &mut Compteurs,
) -> Result<(), EventsFailure> {
    let maintenant = chrono::Utc::now();
    let issue = consumer.handle(db, event).await;
    match issue {
        Ok(Delivery::Done) => {
            delivery::ActiveModel {
                event_id: Set(event.id),
                consumer: Set(consumer.name().to_owned()),
                state: Set(delivery::STATE_DELIVERED.to_owned()),
                attempts: Set(1),
                next_attempt_at: Set(maintenant),
                settled_at: Set(Some(maintenant)),
            }
            .insert(tx)
            .await?;
            compteurs.remis = compteurs.remis.saturating_add(1);
        }
        Ok(Delivery::Deferred { until }) => {
            delivery::ActiveModel {
                event_id: Set(event.id),
                consumer: Set(consumer.name().to_owned()),
                state: Set(delivery::STATE_PENDING.to_owned()),
                attempts: Set(0),
                next_attempt_at: Set(until),
                settled_at: Set(None),
            }
            .insert(tx)
            .await?;
            compteurs.diffures = compteurs.diffures.saturating_add(1);
        }
        Err(message) => {
            let abandonnee = 1 >= bornes.max_attempts;
            journaliser_echec(event, consumer.name(), &message, abandonnee);
            if abandonnee {
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(consumer.name().to_owned()),
                    state: Set(delivery::STATE_ABANDONED.to_owned()),
                    attempts: Set(1),
                    next_attempt_at: Set(maintenant),
                    settled_at: Set(Some(maintenant)),
                }
                .insert(tx)
                .await?;
                compteurs.abandonnes = compteurs.abandonnes.saturating_add(1);
            } else {
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(consumer.name().to_owned()),
                    state: Set(delivery::STATE_PENDING.to_owned()),
                    attempts: Set(1),
                    next_attempt_at: Set(prochaine_echeance(maintenant, delai_essai(1, bornes))),
                    settled_at: Set(None),
                }
                .insert(tx)
                .await?;
                compteurs.echoues = compteurs.echoues.saturating_add(1);
            }
        }
    }
    Ok(())
}

/// Reprise d'un événement déjà `pending` dont l'échéance est atteinte : la ligne est relue par
/// sa clé primaire (l'`attempts` courant décide de l'abandon), `handle` est rappelé, puis la
/// ligne est mise à jour. Une remise solde `delivered` sans toucher `attempts` ; un report
/// repousse `next_attempt_at` sans toucher `attempts` ; un échec incrmente `attempts` et solde
/// `abandoned` au plafond (`tracing::error!`) ou repousse l'échéance.
async fn reprendre(
    db: &DatabaseConnection,
    tx: &sea_orm::DatabaseTransaction,
    consumer: &dyn EventConsumer,
    bornes: &EventLimits,
    event: &Event,
    compteurs: &mut Compteurs,
) -> Result<(), EventsFailure> {
    let maintenant = chrono::Utc::now();
    let nom = consumer.name();
    let ligne = delivery::Entity::find_by_id((event.id, nom.to_owned()))
        .one(tx)
        .await?;
    let tentatives = ligne.map_or(0, |ligne| ligne.attempts);
    let issue = consumer.handle(db, event).await;
    match issue {
        Ok(Delivery::Done) => {
            delivery::ActiveModel {
                event_id: Set(event.id),
                consumer: Set(nom.to_owned()),
                state: Set(delivery::STATE_DELIVERED.to_owned()),
                attempts: NotSet,
                next_attempt_at: NotSet,
                settled_at: Set(Some(maintenant)),
            }
            .update(tx)
            .await?;
            compteurs.remis = compteurs.remis.saturating_add(1);
        }
        Ok(Delivery::Deferred { until }) => {
            delivery::ActiveModel {
                event_id: Set(event.id),
                consumer: Set(nom.to_owned()),
                state: Set(delivery::STATE_PENDING.to_owned()),
                attempts: NotSet,
                next_attempt_at: Set(until),
                settled_at: Set(None),
            }
            .update(tx)
            .await?;
            compteurs.diffures = compteurs.diffures.saturating_add(1);
        }
        Err(message) => {
            let tentatives = tentatives.saturating_add(1);
            let abandonnee = tentatives >= bornes.max_attempts;
            journaliser_echec(event, nom, &message, abandonnee);
            if abandonnee {
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(nom.to_owned()),
                    state: Set(delivery::STATE_ABANDONED.to_owned()),
                    attempts: Set(tentatives),
                    next_attempt_at: Set(maintenant),
                    settled_at: Set(Some(maintenant)),
                }
                .update(tx)
                .await?;
                compteurs.abandonnes = compteurs.abandonnes.saturating_add(1);
            } else {
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(nom.to_owned()),
                    state: Set(delivery::STATE_PENDING.to_owned()),
                    attempts: Set(tentatives),
                    next_attempt_at: Set(prochaine_echeance(maintenant, delai_essai(tentatives, bornes))),
                    settled_at: Set(None),
                }
                .update(tx)
                .await?;
                compteurs.echoues = compteurs.echoues.saturating_add(1);
            }
        }
    }
    Ok(())
}

/// L'échéance du prochain essai après un échec : `maintenant + retry_delay(attempts)` — un
/// `retry_delay` débordant l'horodatage ou `None` (bornes impossibles hors `configure`) vaut
/// reprise immédiate.
fn delai_essai(attempts: i32, bornes: &EventLimits) -> chrono::TimeDelta {
    let secondes = retry_delay(attempts, bornes.retry_base_secs, bornes.retry_max_secs);
    chrono::TimeDelta::try_seconds(secondes).unwrap_or_default()
}

/// L'échéance de la prochaine reprise : `maintenant + delai` en arithmétique vérifiée — un
/// débordement d'horodatage (bornes hors de portée de `./config.sdd`) vaut reprise immédiate.
fn prochaine_echeance(
    maintenant: chrono::DateTime<chrono::Utc>,
    delai: chrono::TimeDelta,
) -> chrono::DateTime<chrono::Utc> {
    maintenant.checked_add_signed(delai).unwrap_or(maintenant)
}

/// La trace d'un échec de `handle` : type, identifiant, consommateur, message du consommateur —
/// jamais la charge utile (`./dispatch.sdd`, `Exposes`). `warn` quand l'essai sera retenté,
/// `error` quand la ligne est abandonnée (`Must` de la case 14).
fn journaliser_echec(event: &Event, consommateur: &str, message: &str, abandonnee: bool) {
    if abandonnee {
        tracing::error!(
            kind = %event.kind,
            event_id = event.id,
            consumer = ?consommateur,
            message = %message,
            "event delivery abandoned"
        );
    } else {
        tracing::warn!(
            kind = %event.kind,
            event_id = event.id,
            consumer = ?consommateur,
            message = %message,
            "event delivery failed"
        );
    }
}

/// Le délai de reprise après un essai échoué (`./dispatch.sdd`, `Exposes`, DSD `events`
/// `DEC-3`) : `min(base × 2^(attempts-1), max)` en arithmétique saturante — il double à
/// chaque essai puis plafonne. `attempts` est le nombre d'essais déjà effectués (borné
/// inférieurement à 1 : un essai de moins que zéro vaut exponentielle nulle).
pub(crate) fn retry_delay(attempts: i32, base_secs: i64, max_secs: i64) -> i64 {
    let exposant = u32::try_from(attempts.saturating_sub(1)).unwrap_or(u32::MAX);
    let facteur = 1i64.checked_shl(exposant).unwrap_or(i64::MAX);
    let expose = base_secs.saturating_mul(facteur);
    if expose > max_secs { max_secs } else { expose }
}

/// La purge (`FR-5`) : événements `created_at < maintenant − retention_secs` **et** ayant une
/// ligne de remise **soldée** (`delivered` ou `abandoned`) pour chacun des consommateurs — lignes
/// de remise d'abord, événements ensuite, dans l'ordre, au plus
/// [`MAX_PURGE_PER_CYCLE`] par cycle. Un événement non soldé à tous n'est jamais purgé ; sans
/// consommateur configuré, rien n'est purgé (aucun événement n'est « remis à tous »).
async fn purger(
    db: &DatabaseConnection,
    consumers: &[Arc<dyn EventConsumer>],
    retention_secs: i64,
) -> Result<u64, EventsFailure> {
    if consumers.is_empty() {
        return Ok(0);
    }
    // `configure` refuse `retention_secs <= 0` ; une borne débordant un `TimeDelta` ou la
    // plage horodatable est hors de portée du raisable — dans ces cas impossibles, aucune purge.
    let Some(retention) = chrono::TimeDelta::try_seconds(retention_secs) else {
        return Ok(0);
    };
    let Some(cutoff) = chrono::Utc::now().checked_sub_signed(retention) else {
        return Ok(0);
    };
    let requete = consumers
        .iter()
        .fold(entity::Entity::find(), |requete, consommateur| {
            requete.filter(SimpleExpr::exists(ligne_soldee_par_consumateur(
                consommateur.name(),
            )))
        })
        .filter(entity::Column::CreatedAt.lt(cutoff))
        .order_by(entity::Column::Id, Order::Asc)
        .limit(MAX_PURGE_PER_CYCLE);
    let candidats = requete.all(db).await?;
    if candidats.is_empty() {
        return Ok(0);
    }
    let ids: Vec<i64> = candidats.iter().map(|evenement| evenement.id).collect();
    let tx = db.begin().await?;
    delivery::Entity::delete_many()
        .filter(delivery::Column::EventId.is_in(ids.clone()))
        .exec(&tx)
        .await?;
    let rapport = entity::Entity::delete_many()
        .filter(entity::Column::Id.is_in(ids))
        .exec(&tx)
        .await?;
    tx.commit().await?;
    Ok(rapport.rows_affected)
}

/// Le sous-select corrélé « ligne de remise de l'événement courant pour le consommateur `name` »,
/// **quel que soit son état** — lu par le filtre `NOT EXISTS` de la sélection (1) : la ligne
/// existe dès le premier envoi, qu'il ait réussi, échoué ou différé ; les lignes `pending` sont
/// reprises par la sélection (2), jamais re-sélectionnées ici.
fn remise_par_consumateur(name: &str) -> SelectStatement {
    let mut sous_select = SelectStatement::new();
    sous_select
        .expr(Expr::val(1))
        .from(delivery::Entity)
        .and_where(
            Expr::col((delivery::Entity, delivery::Column::EventId))
                .equals((entity::Entity, entity::Column::Id)),
        )
        .and_where(Expr::col((delivery::Entity, delivery::Column::Consumer)).eq(name));
    sous_select
}

/// Le sous-select corrélé « ligne de remise **soldée** (`delivered` ou `abandoned`) de
/// l'événement courant pour le consommateur `name` » — lu par le `EXISTS` de la purge : une
/// ligne `pending` n'est pas soldée, l'événement attend sa reprise et n'est jamais purgé.
fn ligne_soldee_par_consumateur(name: &str) -> SelectStatement {
    let mut sous_select = remise_par_consumateur(name);
    sous_select.and_where(
        Expr::col((delivery::Entity, delivery::Column::State))
            .is_in([delivery::STATE_DELIVERED, delivery::STATE_ABANDONED]),
    );
    sous_select
}

#[cfg(test)]
mod tests {
    use super::EventsDispatcher;
    use super::dispatch_once;
    use super::start_dispatcher;
    use crate::events::error::EventsError;
    use crate::events::error::EventsFailure;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::periodic::PeriodicJob;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use std::io::Read as _;
    use std::io::Write as _;

    /// Scenario « le dispatcher est une tâche périodique » — moitié sans configuration : le
    /// préfixe porté est `"events"`, quel que soit l'état de la cellule (les deux autres
    /// assertions du scénario, `interval` `Some`/`None`, exigent la pose de la cellule et
    /// s'exercent dans un processus fils de `/tests/events_dispatch.rs`).
    #[test]
    fn le_dispatcher_porte_le_prefixe_events() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        assert_eq!(EventsDispatcher::new(db).prefix(), "events");
    }

    /// `Exposes` « `start_dispatcher` = `start_periodic(…, "events:dispatch")` » : la requête
    /// effectivement postée est `POST /Periodic/events:dispatch/start` — un mini-serveur
    /// monoprocessus capte la ligne de requête puis répond `204` (patron des mini-serveurs de
    /// `crate::workflow::error::tests`).
    #[tokio::test]
    async fn start_dispatcher_poste_le_start_de_events_dispatch() {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let Ok(lu) = stream.read(&mut chunk) else {
                    return;
                };
                if lu == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..lu]);
                if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                    break;
                }
            }
            let requete = String::from_utf8_lossy(&buf).into_owned();
            let tete = "HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n";
            let _ = stream.write_all(tete.as_bytes());
            let _ = stream.flush();
            let _ = tx.send(requete);
        });
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", addr.port()),
            ingress_url: format!("http://127.0.0.1:{}", addr.port()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
        else {
            panic!("le client reqwest de test doit se construire");
        };
        start_dispatcher(&config, &client)
            .await
            .expect("le start de la chaîne doit être accepté (204)");
        let Ok(requete) = rx.recv_timeout(std::time::Duration::from_secs(10)) else {
            panic!("aucune requête n'a été reçue par le mini-serveur");
        };
        assert!(
            requete
                .lines()
                .next()
                .is_some_and(|l| l.starts_with("POST /Periodic/events:dispatch/start")),
            "la clé armée doit être « events:dispatch », requête reçue : {requete}"
        );
    }

    /// `Raises` « `EventsFailure::Invalid` : `005` » : dans ce processus de test de la libraire
    /// la cellule de `./config.sdd` n'est jamais posée — `dispatch_once` rend
    /// `NotConfigured` (`005`) et **rien n'est exécuté** : le journal des énoncés reste vide
    /// (pas même une sélection : la configuration prime sur toute lecture).
    #[tokio::test]
    async fn dispatch_sans_configuration_rend_005_sans_aucun_enonce() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendu = dispatch_once(&db).await;
        match rendu {
            Err(EventsFailure::Invalid(err)) => {
                assert_eq!(err, EventsError::NotConfigured, "{err}");
                assert_eq!(err.code(), "MRD-EVENTS-005");
            }
            other => panic!("attendu `Invalid(NotConfigured)`, rendu : {other:?}"),
        }
        let log = db.into_transaction_log();
        assert!(log.is_empty(), "aucun énoncé avant la configuration : {log:?}");
    }

    // ── Case 14 (lot correctif C1, 2026-11-26) : suivi des essais, reports et abandons ──
    //
    // Protocole : `dispatch_once` lit la cellule `OnceLock` de `./config.sdd`, une par
    // processus ; chaque scénario qui pose des consommateurs se rejoue donc dans un
    // **processus fils dédié** (patron de `src/lymaille/secret.rs`), filtré sur lui-même.
    // Ce qui n'est pas prouvable au journal `MockDatabase` — l'évaluation effective de
    // `next_attempt_at <= maintenant` (la file ne filtre pas le `WHERE`) et l'ordre
    // `ORDER BY next_attempt_at` — est verrouillé dans `/tests/events_dispatch.rs`, en test
    // `#[ignore]` branché sur `MIRYAD_TEST_PG_URL` (banc arbitré du 2026-11-26).

    use super::Delivery;
    use super::DispatchReport;
    use super::EventConsumer;
    use super::retry_delay;
    use crate::events::config::EventKinds;
    use crate::events::config::EventLimits;
    use crate::events::config::EventsConfig;
    use crate::events::config::configure;
    use async_trait::async_trait;
    use std::collections::BTreeSet;
    use std::process::Command;
    use std::process::Output;
    use std::sync::Arc;
    use std::sync::Mutex;

    const MODE: &str = "MRD_TEST_DISPATCH_MODE";
    const MODE_REPORT: &str = "report_n_est_pas_essai";
    const MODE_ABANDON: &str = "abandonne_dernier_essai";
    const MODE_LOT: &str = "dechecs_plusnombreux_quun_lot";
    const MODE_BLOQUE: &str = "echec_ne_bloque_pas";

    fn mode() -> Option<String> {
        std::env::var(MODE).ok()
    }

    fn relance(mode_valeur: &str, nom_test: &str) -> Output {
        let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
        Command::new(exe)
            .arg(nom_test)
            .env(MODE, mode_valeur)
            .output()
            .expect("relance du binaire de test impossible")
    }

    fn fils_vert(sortie: &Output, quoi: &str) {
        let stdout = String::from_utf8_lossy(&sortie.stdout);
        let stderr = String::from_utf8_lossy(&sortie.stderr);
        assert!(
            sortie.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{quoi} : fils en échec, statut {:?}, stdout :\n{stdout}\nstderr :\n{stderr}",
            sortie.status.code(),
        );
    }

    /// Attendre un futur dans un courant synchrone dédié (corps de processus fils).
    fn block<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime de test pour attendre dispatch_once")
            .block_on(future)
    }

    /// Comportement d'un consommateur de test.
    #[derive(Clone)]
    enum Comportement {
        /// Échoue toujours sur les `id` donnés.
        EchecSurIds(Vec<i64>),
        /// Échoue sur le `id` donné à sa toute première vue seulement (défaut transitoire).
        EchecPremiereVue(i64),
        /// Report `Deferred { until }` à la première vue de chaque `id`, réussite ensuite.
        Differe(chrono::DateTime<chrono::Utc>),
    }

    /// Consommateur de test : compte ses appels, enregistre les `id` remis.
    struct Conso {
        nom: &'static str,
        comportement: Mutex<Comportement>,
        recus: Mutex<Vec<i64>>,
        tentes: Mutex<BTreeSet<i64>>,
        appels: Mutex<usize>,
    }

    impl Conso {
        fn nouvelle(nom: &'static str, comportement: Comportement) -> Arc<Self> {
            Arc::new(Self {
                nom,
                comportement: Mutex::new(comportement),
                recus: Mutex::new(Vec::new()),
                tentes: Mutex::new(BTreeSet::new()),
                appels: Mutex::new(0),
            })
        }

        fn recus(&self) -> Vec<i64> {
            self.recus.lock().expect("test mutex").clone()
        }

        fn appels(&self) -> usize {
            *self.appels.lock().expect("test mutex")
        }
    }

    #[async_trait]
    impl EventConsumer for Conso {
        fn name(&self) -> &'static str {
            self.nom
        }

        async fn handle(
            &self,
            _db: &sea_orm::DatabaseConnection,
            event: &crate::events::entity::Model,
        ) -> Result<Delivery, String> {
            *self.appels.lock().expect("test mutex") += 1;
            let premiere_vue = self.tentes.lock().expect("test mutex").insert(event.id);
            let rendu = match self.comportement.lock().expect("test mutex").clone() {
                Comportement::EchecSurIds(ids) if ids.contains(&event.id) => Err(format!(
                    "consommateur {} rejette l'événement {}",
                    self.nom, event.id
                )),
                Comportement::EchecPremiereVue(id) if event.id == id && premiere_vue => Err(format!(
                    "consommateur {} rejette l'événement {}",
                    self.nom, event.id
                )),
                Comportement::Differe(until) if premiere_vue => Ok(Delivery::Deferred { until }),
                _ => Ok(Delivery::Done),
            };
            if rendu == Ok(Delivery::Done) {
                self.recus.lock().expect("test mutex").push(event.id);
            }
            rendu
        }
    }

    /// Pose la cellule du processus fils avec les consommateurs et les bornes donnés.
    fn poser_cellule(consommateurs: Vec<Arc<dyn EventConsumer>>, limits: EventLimits) {
        let mut config = EventsConfig::new(EventKinds::default()).with_limits(limits);
        for consommateur in consommateurs {
            config = config
                .with_consumer(consommateur)
                .expect("les consommateurs de test sont bien nommés");
        }
        configure(config).expect("première pose du processus fils : ne peut pas échouer");
    }

    fn ev(id: i64) -> crate::events::entity::Model {
        crate::events::entity::Model {
            id,
            kind: "feeds.entry.created".to_string(),
            scope: format!("feed/{id}"),
            payload: serde_json::json!({}),
            created_at: chrono::Utc::now(),
            dedup_key: None,
        }
    }

    /// Ligne de remise de fixture — jeu de résultats du `SELECT` de la reprise (pending) ou
    /// du `UPDATE … RETURNING` (issue soldée).
    fn ligne(event_id: i64, consommateur: &str, etat: &str, attempts: i32) -> crate::events::delivery::Model {
        let solde = matches!(etat, "delivered" | "abandoned");
        crate::events::delivery::Model {
            event_id,
            consumer: consommateur.to_string(),
            state: etat.to_string(),
            attempts,
            next_attempt_at: chrono::Utc::now(),
            settled_at: solde.then(chrono::Utc::now),
        }
    }

    /// Les énoncés effectivement émis, rendus par `Display` (patron de `tests/events_dispatch.rs`).
    fn enonces(db: sea_orm::DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    // ——— Capture des traces (patron de `tests/events_config.rs`) ———

    #[derive(Clone, Default)]
    struct TracesCapturees(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl TracesCapturees {
        fn lignes(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().expect("mutex de test").clone()
        }
    }

    struct CoucheCapture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CoucheCapture {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut visiteur = VisiteurMessage::default();
            event.record(&mut visiteur);
            self.0
                .lock()
                .expect("mutex de test")
                .push((*event.metadata().level(), visiteur.finir()));
        }
    }

    #[derive(Default)]
    struct VisiteurMessage {
        rendu: String,
    }

    impl VisiteurMessage {
        fn finir(&self) -> String {
            self.rendu.clone()
        }
    }

    impl tracing::field::Visit for VisiteurMessage {
        fn record_debug(&mut self, field: &tracing::field::Field, valeur: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;

            if !self.rendu.is_empty() {
                self.rendu.push(' ');
            }
            let _ = write!(&mut self.rendu, "{} = {valeur:?}", field.name());
        }
    }

    fn capturer_traces() -> (tracing::subscriber::DefaultGuard, TracesCapturees) {
        use tracing_subscriber::layer::SubscriberExt as _;

        let captured = TracesCapturees::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CoucheCapture(Arc::clone(&captured.0)));
        let garde = crate::test_trace::set_default(subscriber);
        (garde, captured)
    }

    /// Scenario « le délai double puis plafonne » : `retry_delay` avec base 5 s, plafond
    /// 3 600 s rend 5, 10, 20, 3 600, 3 600 aux essais 1, 2, 3, 11 et 1 000 (arithmétique
    /// saturante : l'exponentielle de l'essai 1 000 ne déborde pas, elle plafonne).
    #[test]
    fn scenario_le_delai_double_puis_plafonne() {
        assert_eq!(retry_delay(1, 5, 3_600), 5);
        assert_eq!(retry_delay(2, 5, 3_600), 10);
        assert_eq!(retry_delay(3, 5, 3_600), 20);
        assert_eq!(retry_delay(11, 5, 3_600), 3_600);
        assert_eq!(retry_delay(1_000, 5, 3_600), 3_600);
    }

    /// Scenario « un report n'est pas un essai » (moitié `MockDatabase`) : `Deferred { until }`
    /// écrit une ligne `pending`, `attempts` 0, `next_attempt_at = until`, et `deferred` vaut 1.
    /// Le cycle suivant, rejoué **avant** l'échéance, n'appelle pas le consommateur : au
    /// journal, la sélection (2) porte le filtre d'échéance ; l'évaluation effective du
    /// `next_attempt_at <= maintenant` (rien avant, un appel après) est la moitié PostgreSQL,
    /// verrouillée en `#[ignore]` dans `/tests/events_dispatch.rs`.
    fn corps_report_defere() {
        let until = chrono::Utc::now() + chrono::TimeDelta::try_seconds(10).expect("10 s tiennent");
        let d = Conso::nouvelle("d", Comportement::Differe(until));
        poser_cellule(
            vec![Arc::clone(&d) as Arc<dyn EventConsumer>],
            EventLimits::default(),
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            // cycle 1 : selection (1) [e1] → insert différé ; selection (2) vide ; purge vide.
            .append_query_results([vec![ev(1)]])
            .append_query_results([vec![ligne(1, "d", "pending", 0)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            // cycle 2 avant l'échéance : tout est vide.
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .into_connection();
        let premier = block(dispatch_once(&db)).expect("le cycle avec report doit réussir");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 1,
                abandoned: 0,
                purged: 0
            },
            "`deferred` vaut 1 : un report n'est ni une remise ni un essai"
        );
        let second = block(dispatch_once(&db)).expect("le cycle avant échéance doit réussir");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "rien n'est remis avant l'échéance"
        );
        assert_eq!(d.appels(), 1, "le consommateur n'a été appelé qu'une fois");
        let statements = enonces(db);
        let inserts: Vec<&String> = statements
            .iter()
            .filter(|s| s.starts_with("INSERT INTO \"miryad_event_deliveries\""))
            .collect();
        assert_eq!(inserts.len(), 1, "une ligne de remise écrite : {statements:?}");
        let insert = match inserts.first() {
            Some(s) => *s,
            None => panic!("l'insertion de la ligne différée est émise"),
        };
        assert!(insert.contains("'pending'"), "la ligne est `pending` : {insert}");
        assert!(
            insert.contains(", 0,") && !insert.contains(", 1,"),
            "`attempts` vaut 0 — un report n'est pas un essai : {insert}"
        );
        assert!(
            statements.iter().all(|s| !s.starts_with("UPDATE")),
            "aucune ligne n'est soldée : {statements:?}"
        );
        let reprise = statements
            .iter()
            .find(|s| s.contains("INNER JOIN \"miryad_event_deliveries\""));
        let reprise = match reprise {
            Some(s) => s.clone(),
            None => panic!("la sélection (2) des reprises est émise : {statements:?}"),
        };
        assert!(
            reprise.contains("'pending'") && reprise.contains("next_attempt_at"),
            "la reprise filtre `pending` et l'échéance : {reprise}"
        );
        assert!(
            reprise.contains("FOR UPDATE") && reprise.contains("SKIP LOCKED"),
            "la reprise verrouille sans attendre : {reprise}"
        );
    }

    #[test]
    fn scenario_un_report_n_est_pas_un_essai() {
        if mode().as_deref() == Some(MODE_REPORT) {
            corps_report_defere();
            return;
        }
        fils_vert(
            &relance(MODE_REPORT, "scenario_un_report_n_est_pas_un_essai"),
            "scenario un report n'est pas un essai",
        );
    }

    /// Scenario « un échec est abandonné au dernier essai » (moitié `MockDatabase`) :
    /// `max_attempts` 2, consommateur en échec permanent. Essai 1 : ligne `pending` à
    /// `attempts` 1 ; essai 2 (reprise par la sélection (2)) : `attempts` atteint 2, la ligne
    /// devient `abandoned`, `settled_at` posé, `tracing::error!` (type, identifiant,
    /// consommateur) ; le cycle de plus ne rappelle personne.
    fn corps_echec_abandonne() {
        let a = Conso::nouvelle("a", Comportement::EchecSurIds(vec![1]));
        poser_cellule(
            vec![Arc::clone(&a) as Arc<dyn EventConsumer>],
            EventLimits {
                max_attempts: 2,
                ..EventLimits::default()
            },
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            // essai 1 : premier événement sans ligne, échec → ligne pending attempts 1.
            .append_query_results([vec![ev(1)]])
            .append_query_results([vec![ligne(1, "a", "pending", 1)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            // essai 2 : reprise — ligne lue à attempts 1, échec → UPDATE abandoned.
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([vec![ev(1)]])
            .append_query_results([vec![ligne(1, "a", "pending", 1)]])
            .append_query_results([vec![ligne(1, "a", "abandoned", 2)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            // cycle de plus : plus aucune sélection ne rend l'événement.
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        let premier = block(dispatch_once(&db)).expect("le premier essai doit réussir");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 0,
                failed: 1,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "le premier échec est un essai ordinaire, pas un abandon"
        );
        let second = block(dispatch_once(&db)).expect("le second essai doit réussir");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 1,
                purged: 0
            },
            "`abandoned` vaut 1 au dernier essai"
        );
        let troisieme = block(dispatch_once(&db)).expect("le cycle de plus doit réussir");
        assert_eq!(
            troisieme,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "une ligne abandonnée n'est plus jamais remise"
        );
        assert_eq!(a.appels(), 2, "le consommateur n'est plus appelé après l'abandon");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("consumer = \"a\"")
                    && ligne.contains("event_id = 1")),
            "l'abandon est journalisé en `error` (type, identifiant, consommateur) : {:?}",
            traces.lignes()
        );
        let statements = enonces(db);
        assert!(
            statements
                .iter()
                .any(|s| s.starts_with("INSERT INTO \"miryad_event_deliveries\"")
                    && s.contains("'pending'")
                    && s.contains(", 1,")),
            "la ligne du premier essai est `pending` à attempts 1 : {statements:?}"
        );
        let update = statements
            .iter()
            .find(|s| s.starts_with("UPDATE \"miryad_event_deliveries\""));
        let update = match update {
            Some(s) => s.clone(),
            None => panic!("l'abandon met à jour la ligne existante : {statements:?}"),
        };
        assert!(
            update.contains("'abandoned'"),
            "l'UPDATE solde en `abandoned` : {update}"
        );
        assert!(
            !update.contains("settled_at\", NULL") && !update.ends_with("NULL"),
            "`settled_at` est posé, pas `NULL`, dans l'UPDATE : {update}"
        );
    }

    #[test]
    fn scenario_un_echec_est_abandonne_au_dernier_essai() {
        if mode().as_deref() == Some(MODE_ABANDON) {
            corps_echec_abandonne();
            return;
        }
        fils_vert(
            &relance(MODE_ABANDON, "scenario_un_echec_est_abandonne_au_dernier_essai"),
            "scenario un échec est abandonné au dernier essai",
        );
    }

    /// Scenario « des échecs plus nombreux qu'un lot ne bloquent pas un événement neuf » :
    /// `batch_size` 2, trois événements en échec permanent puis un quatrième qui réussit.
    /// À chaque cycle la sélection (1) ne retient que les événements **sans ligne** : au
    /// second cycle, le troisième et le quatrième sont sélectionnés ensemble et le quatrième
    /// est remis (`FR-7`).
    fn corps_dechecs_plus_nombreux_qu_un_lot() {
        let z = Conso::nouvelle("z", Comportement::EchecSurIds(vec![1, 2, 3]));
        poser_cellule(
            vec![Arc::clone(&z) as Arc<dyn EventConsumer>],
            EventLimits {
                batch_size: 2,
                ..EventLimits::default()
            },
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            // cycle 1 : lot de 2 sur les quatre (les deux premiers, en échec).
            .append_query_results([vec![ev(1), ev(2)]])
            .append_query_results([vec![ligne(1, "z", "pending", 1)]])
            .append_query_results([vec![ligne(2, "z", "pending", 1)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            // cycle 2 : les deux suivants, dont le quatrième qui réussit.
            .append_query_results([vec![ev(3), ev(4)]])
            .append_query_results([vec![ligne(3, "z", "pending", 1)]])
            .append_query_results([vec![ligne(4, "z", "delivered", 1)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .into_connection();
        let premier = block(dispatch_once(&db)).expect("le premier cycle doit réussir");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 0,
                failed: 2,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "le premier lot échoue en entier"
        );
        let second = block(dispatch_once(&db)).expect("le second cycle doit réussir");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 1,
                failed: 1,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "au-delà d'un lot d'échecs, l'événement neuf est quand même remis"
        );
        assert_eq!(z.recus(), vec![4], "seul le quatrième a été remis");
        let statements = enonces(db);
        assert_eq!(
            statements
                .iter()
                .filter(|s| s.starts_with("SELECT") && s.contains("NOT EXISTS"))
                .count(),
            2,
            "deux sélections (1), une par cycle, jamais bloquées par les échecs : {statements:?}"
        );
    }

    #[test]
    fn scenario_des_echecs_plus_nombreux_qu_un_lot_ne_bloquent_pas_un_evenement_neuf() {
        if mode().as_deref() == Some(MODE_LOT) {
            corps_dechecs_plus_nombreux_qu_un_lot();
            return;
        }
        fils_vert(
            &relance(
                MODE_LOT,
                "scenario_des_echecs_plus_nombreux_qu_un_lot_ne_bloquent_pas_un_evenement_neuf",
            ),
            "scenario des échecs plus nombreux qu'un lot",
        );
    }

    /// Scenario amendé « un échec ne bloque pas les autres événements » : premier cycle — 2
    /// remises, `failed` 1, et une ligne `pending` à `attempts` **1** (pas d'oubli :
    /// l'échec s'enregistre). Second cycle, l'échéance passée : la reprise (sélection (2))
    /// retrouve l'événement, le consommateur réussit, l'UPDATE solde la ligne `delivered`.
    fn corps_echec_ne_bloque_pas() {
        let a = Conso::nouvelle("a", Comportement::EchecPremiereVue(1));
        poser_cellule(
            vec![Arc::clone(&a) as Arc<dyn EventConsumer>],
            EventLimits::default(),
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            // cycle 1 : e1 échoue (ligne pending attempts 1), e2 et e3 réussissent.
            .append_query_results([vec![ev(1), ev(2), ev(3)]])
            .append_query_results([vec![ligne(1, "a", "pending", 1)]])
            .append_query_results([vec![ligne(2, "a", "delivered", 1)]])
            .append_query_results([vec![ligne(3, "a", "delivered", 1)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            // cycle 2 (échéance passée) : reprise de e1 seul, réussite → UPDATE delivered.
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .append_query_results([vec![ev(1)]])
            .append_query_results([vec![ligne(1, "a", "pending", 1)]])
            .append_query_results([vec![ligne(1, "a", "delivered", 1)]])
            .append_query_results([Vec::<crate::events::entity::Model>::new()])
            .into_connection();
        let premier = block(dispatch_once(&db)).expect("le premier cycle doit réussir");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 2,
                failed: 1,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "l'échec sur le premier n'a pas bloqué les deux autres"
        );
        let second = block(dispatch_once(&db)).expect("le second cycle doit réussir");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 1,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0
            },
            "l'échéance passée, la reprise remet l'événement"
        );
        assert_eq!(
            a.recus(),
            vec![2, 3, 1],
            "les deux autres d'abord, le premier ensuite"
        );
        let statements = enonces(db);
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("INSERT INTO \"miryad_event_deliveries\"")
                        && s.contains("(1, 'a', 'pending', 1,")
                })
                .count(),
            1,
            "l'échec a écrit une ligne `pending` à attempts 1 : {statements:?}"
        );
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("UPDATE \"miryad_event_deliveries\"") && s.contains("'delivered'")
                })
                .count(),
            1,
            "la reprise solde la ligne par un UPDATE `delivered` : {statements:?}"
        );
    }

    #[test]
    fn scenario_un_echec_ne_bloque_pas_les_autres_evenements_amende() {
        if mode().as_deref() == Some(MODE_BLOQUE) {
            corps_echec_ne_bloque_pas();
            return;
        }
        fils_vert(
            &relance(
                MODE_BLOQUE,
                "scenario_un_echec_ne_bloque_pas_les_autres_evenements_amende",
            ),
            "scenario un échec ne bloque pas les autres (amendé)",
        );
    }
}
