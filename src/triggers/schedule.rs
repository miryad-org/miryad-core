//! Tâche périodique des liaisons horaires (`./schedule.sdd`).
//!
//! [`TriggersJob`] est une `PeriodicJob` de l'horloge `/src/workflow/periodic.rs` (DSD
//! `miryad-core/triggers`, `FR-1`, `FR-2`, `FR-3`, `DEC-1`, `DEC-3`, `OI-1`), préfixe
//! `"triggers"`, à trois formes de clé : `triggers:sync` (la chaîne de synchronisation qui
//! **démarre** idempotemment chaque chaîne, DSD `DEC-6`/`OI-1`), `triggers:internal-{nom}`
//! (liaison interne, `./config.rs`) et `triggers:{id}` (liaison de données `schedule`). Le
//! `run_key` est **dérivé du créneau** (`slot_of`, `./model.rs`) : un seul run par créneau et
//! par liaison, jamais de rafale de rattrapage (`OI-4`).

use std::time::Duration;

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::Order;
use sea_orm::QueryFilter;
use sea_orm::QueryOrder;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;

use super::config::TriggersConfig;
use super::config::current;
use super::entity;
use super::error::TriggersError;
use super::error::TriggersFailure;
use super::firing;
use super::launcher::LaunchError;
use super::launcher::LaunchRequest;
use super::launcher::LaunchTrigger;
use super::launcher::RunLauncher;
use super::model::internal_run_key;
use super::model::schedule_run_key;
use super::model::schedule_vars;
use super::model::slot_of;
use crate::events::entity as events_entity;
use crate::users::user;
use crate::users::user::SYSTEM_SUBJECT;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::client::trigger_run_keyed;
use crate::workflow::client::workflow_name_or_none;
use crate::workflow::definition;
use crate::workflow::error::WorkflowError;
use crate::workflow::periodic::JobUnavailable;
use crate::workflow::periodic::PeriodicJob;
use crate::workflow::periodic::start_periodic;

/// La clé de la chaîne de synchronisation (`./schedule.sdd`, DSD `DEC-6`).
const CLE_SYNC: &str = "triggers:sync";

/// Préfixe des clés de liaisons internes.
const CLE_INTERNE: &str = "triggers:internal-";

/// Préfixe de toute clé de la tâche.
const CLE_PREFIX: &str = "triggers:";

/// Les trois formes de clé de la tâche, plus la forme inconnue.
enum Forme<'a> {
    Sync,
    Interne(&'a str),
    Donnees(i32),
    Autre,
}

/// Classe une clé : `triggers:sync`, puis `triggers:internal-{nom}` (nom non vide), puis
/// `triggers:{id}` entier ; toute autre forme est `Autre` (`Exposes`).
fn forme_cle(cle: &str) -> Forme<'_> {
    if cle == CLE_SYNC {
        return Forme::Sync;
    }
    if let Some(nom) = cle.strip_prefix(CLE_INTERNE) {
        return if nom.is_empty() {
            Forme::Autre
        } else {
            Forme::Interne(nom)
        };
    }
    if let Some(reste) = cle.strip_prefix(CLE_PREFIX)
        && let Ok(id) = reste.parse::<i32>()
    {
        return Forme::Donnees(id);
    }
    Forme::Autre
}

/// La tâche `triggers` de l'horloge (`./schedule.sdd`, `Exposes`).
pub struct TriggersJob {
    db: DatabaseConnection,
}

impl TriggersJob {
    /// Attache la base des liaisons à la tâche ; l'hôte l'enregistre dans les `PeriodicJobs` de
    /// son endpoint Restate.
    #[must_use]
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

#[async_trait]
impl PeriodicJob for TriggersJob {
    fn prefix(&self) -> &'static str {
        "triggers"
    }

    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable> {
        interval_avec(current().ok(), &self.db, key).await
    }

    async fn tick(&self, key: &str, due_ms: i64) -> Result<(), JobUnavailable> {
        tick_avec(current().ok(), &self.db, key, due_ms).await
    }
}

/// Le corps d'`interval`, configuration en paramètre (couture interne, même patron que
/// `lancer_pour_evenement` de ./consumer.rs) : `sync` → la période posée ; `internal-{nom}` →
/// l'intervalle de la liaison interne si elle existe ; `{id}` → la ligne `schedule` `enabled`,
/// sinon `None` — la chaîne s'arrête (liaison supprimée ou désactivée). Les branches sans forme
/// reconnue ne consultent jamais la base. Ces réponses sont `Ok` ; un `DbErr` **passager** rend
/// `Err(JobUnavailable)` — **jamais** `None`, qui romprait la chaîne sur un simple incident de
/// base (amendement 2026-11-26, `Exposes`).
pub(crate) async fn interval_avec(
    config: Option<&TriggersConfig>,
    db: &DatabaseConnection,
    key: &str,
) -> Result<Option<Duration>, JobUnavailable> {
    Ok(match forme_cle(key) {
        Forme::Sync => config.map(|c| Duration::from_secs(c.sync_interval_secs())),
        Forme::Interne(nom) => config
            .and_then(|c| c.internal_named(nom))
            .and_then(|b| u64::try_from(b.interval_secs()).ok())
            .map(Duration::from_secs),
        Forme::Donnees(id) => match entity::Entity::find_by_id(id).one(db).await {
            Ok(Some(liaison)) if est_liaison_horaire_active(&liaison) => liaison
                .interval_secs
                .and_then(|secs| u64::try_from(secs).ok())
                .map(Duration::from_secs),
            Ok(_) => None,
            Err(err) => {
                tracing::error!(key, %err, "triggers interval query failed");
                return Err(JobUnavailable);
            }
        },
        Forme::Autre => None,
    })
}

/// Le corps de `tick`, configuration en paramètre (couture interne) : sans configuration,
/// journalise `004` et rend `Ok` — un tick ne rompt jamais la chaîne (`Must`). Sinon, dispatch
/// par forme de clé ; `due_ms` (l'échéance servie par l'horloge) détermine le créneau, jamais
/// l'horloge courante (amendement 2026-11-26).
pub(crate) async fn tick_avec(
    config: Option<&TriggersConfig>,
    db: &DatabaseConnection,
    key: &str,
    due_ms: i64,
) -> Result<(), JobUnavailable> {
    let Some(config) = config else {
        tracing::error!(
            key,
            code = TriggersError::NotConfigured.code(),
            "triggers periodic tick without configuration"
        );
        return Ok(());
    };
    match forme_cle(key) {
        // Le tick `sync` rend **toujours** `Ok` : le cycle suivant réessaie (`Must`).
        Forme::Sync => {
            match sync_chains_avec(config, db).await {
                Ok(count) => tracing::debug!(key, chains = count, "triggers sync cycle"),
                Err(err) => tracing::error!(key, %err, "triggers sync cycle failed"),
            }
            Ok(())
        }
        Forme::Interne(nom) => tick_interne(config, key, nom, due_ms).await,
        Forme::Donnees(id) => tick_donnees(config, db, key, id, due_ms).await,
        Forme::Autre => Ok(()),
    }
}

/// Le tir d'une liaison interne : toujours sous `SYSTEM_SUBJECT`, clé `internal_run_key(nom,
/// créneau de l'échéance)` — deux ticks de la même échéance rendent la même clé, donc
/// `PreviouslyAccepted`, jamais un second run. Un échec de lancement **passager** (ingress
/// injoignable, rejet Restate) journalise clé et code `009` et rend `Err(JobUnavailable)` ; tout
/// **autre** échec de lancement journalise `012` (`Internal`) et rend `Ok` (case C2-6, `Must`).
async fn tick_interne(
    config: &TriggersConfig,
    key: &str,
    nom: &str,
    due_ms: i64,
) -> Result<(), JobUnavailable> {
    let Some(liaison) = config.internal_named(nom) else {
        tracing::warn!(key, "triggers internal binding no longer declared");
        return Ok(());
    };
    let creneau = slot_of(due_ms, liaison.interval_secs());
    let cle = internal_run_key(nom, creneau);
    match trigger_run_keyed(
        config.workflow(),
        config.http(),
        liaison.dag(),
        liaison.vars(),
        Some(SYSTEM_SUBJECT),
        &cle,
        // Liaison interne (lot correctif C1, case 17) : aucune définition nommée en base, `None` —
        // portée `-` de l'événement de fin de run.
        None,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(err) => {
            // Jamais le `Display` de l'erreur : `RestateRejected` porte le corps de la réponse
            // (`Must` de ./schedule.sdd). Clé et code seulement — `009` si le refus vient de
            // l'ingress, `012` pour tout autre échec local (`case C2-6`).
            tracing::error!(
                key,
                code = code_du_tirage(&err),
                "triggers internal tick launch failed"
            );
            rejouer_si_passager(&err)
        }
    }
}

/// Le tir d'une liaison de données : relire la ligne (une liaison désactivée ou supprimée
/// entre-temps ne tire pas et rend `Ok` — relue à chaque reprise), le `subject` du propriétaire
/// (`011` définitif, `Ok` sinon lu), la définition **du propriétaire** (`010` définitif — dont
/// la lecture `DbErr::Json`/`Type`/`TryIntoErr` —, `Ok` sinon), puis lancer avec
/// `schedule_run_key(id, créneau de l'échéance)` et `schedule_vars`. Une erreur de base de
/// connexion ou de requête est **passagère** : `Err(JobUnavailable)`, l'échéance est rejouée
/// (`Must`, amendement 2026-11-26). Quand un lanceur est posé sur la configuration
/// (amendement #145), c'est `launcher.launch` qui est appelé **à la place** de
/// `trigger_run_keyed` pour cette liaison horaire de données ; sans lanceur, le chemin Restate
/// direct est inchangé.
async fn tick_donnees(
    config: &TriggersConfig,
    db: &DatabaseConnection,
    key: &str,
    id: i32,
    due_ms: i64,
) -> Result<(), JobUnavailable> {
    let liaison = match entity::Entity::find_by_id(id).one(db).await {
        Ok(Some(liaison)) => liaison,
        Ok(None) => return Ok(()), // ligne supprimée : rien à tirer, la synchronisation réarmera.
        Err(err) => {
            tracing::error!(key, %err, "triggers tick binding query failed");
            return Err(JobUnavailable);
        }
    };
    if !est_liaison_horaire_active(&liaison) {
        return Ok(());
    }
    let proprietaire = match user::Entity::find_by_id(liaison.owner_id).one(db).await {
        Ok(Some(utilisateur)) => utilisateur,
        Ok(None) => {
            tracing::error!(
                key,
                code = TriggersError::UnknownOwner.code(),
                "triggers binding owner has no user account"
            );
            return Ok(());
        }
        Err(err) => {
            tracing::error!(key, %err, "triggers tick owner query failed");
            return Err(JobUnavailable);
        }
    };
    let lecture = definition::Entity::find()
        .filter(definition::Column::Name.eq(liaison.workflow_name.as_str()))
        .filter(definition::Column::OwnerId.eq(proprietaire.id))
        .one(db)
        .await;
    let definition_lue = match lecture {
        Ok(Some(definition)) => definition,
        Ok(None) => {
            tracing::error!(
                key,
                code = TriggersError::DefinitionUnavailable.code(),
                "triggers binding workflow definition is unavailable"
            );
            return Ok(());
        }
        Err(err) if definition_illisible(&err) => {
            // Définition illisible : échec **définitif** (`010`) — rejouer ne lira rien de mieux.
            tracing::error!(
                key,
                code = TriggersError::DefinitionUnavailable.code(),
                "triggers binding workflow definition is unreadable"
            );
            return Ok(());
        }
        Err(err) => {
            tracing::error!(key, %err, "triggers binding definition query failed");
            return Err(JobUnavailable);
        }
    };
    let creneau = slot_of(due_ms, liaison.interval_secs.unwrap_or(0));
    let cle = schedule_run_key(id, creneau);
    let vars = schedule_vars(&liaison.vars, id, creneau);
    // Amendement #145 (`./schedule.sdd`, `Exposes`) : un lanceur posé sur la configuration est
    // appelé **à la place** de `trigger_run_keyed` pour cette liaison horaire de données ; les
    // liaisons internes gardent le chemin direct.
    if let Some(lanceur) = config.launcher() {
        return tirer_via_lanceur(
            // Déréférencement explicite : la coercion `&Arc<dyn RunLauncher>` →
            // `&dyn RunLauncher` n'est pas portée par rustc (mesuré, repro hors crate).
            &**lanceur,
            key,
            &liaison,
            &proprietaire,
            &definition_lue.steps,
            &vars,
            creneau,
        )
        .await;
    }
    match trigger_run_keyed(
        config.workflow(),
        config.http(),
        &definition_lue.steps,
        &vars,
        Some(proprietaire.subject.as_str()),
        &cle,
        // Tir de données (lot correctif C1, case 17) : le nom de la définition du propriétaire,
        // filtré par la grammaire ; jamais lu par un step, seulement la portée de l'événement de
        // fin de run.
        workflow_name_or_none(&liaison.workflow_name),
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(err) => {
            // Clé et code seulement ; `009` réservé au passager ingress, `012` pour tout autre
            // échec local (`case C2-6`).
            tracing::error!(
                key,
                code = code_du_tirage(&err),
                "triggers schedule tick launch failed"
            );
            rejouer_si_passager(&err)
        }
    }
}

/// Le tir d'une liaison horaire de données par le lanceur de l'hôte (amendement #145,
/// `Exposes`) : appelé **à la place** de `trigger_run_keyed`, avec `LaunchTrigger::Slot(créneau)`,
/// `run_key` = `schedule_run_key(id, créneau)` et `vars` = `schedule_vars`. Le texte d'une
/// `LaunchError` n'est jamais tracé (`Must` de ./launcher.sdd) : seuls la clé et le code `012`
/// (échec local de lancement, ./error.sdd) sont journalisés. `Retryable` rend `Err(JobUnavailable)`
/// — l'horloge rejoue le tick ; `Permanent` rend `Ok` après journal `012`.
async fn tirer_via_lanceur(
    lanceur: &dyn RunLauncher,
    key: &str,
    liaison: &entity::Model,
    proprietaire: &user::Model,
    definition: &definition::DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    creneau: i64,
) -> Result<(), JobUnavailable> {
    // La clé est recalculée ici plutôt que passée : la détermination est celle de
    // `schedule_run_key(id, créneau)`, preuve par ./model.sdd.
    let cle = schedule_run_key(liaison.id, creneau);
    match lanceur
        .launch(LaunchRequest {
            binding_id: i64::from(liaison.id),
            binding_name: &liaison.name,
            owner_subject: &proprietaire.subject,
            definition,
            vars,
            // Le créneau est toujours positif depuis l'horloge Restate ; une échéance négative
            // (hors contrat) ne peut pas porter un `Slot` : 0 plutôt qu'un panic.
            trigger: LaunchTrigger::Slot(u64::try_from(creneau).unwrap_or_default()),
            run_key: &cle,
            workflow_name: workflow_name_or_none(&liaison.workflow_name),
        })
        .await
    {
        // `Ok` : issue neuve ou `already_accepted` — dans les deux cas, succès.
        Ok(_) => Ok(()),
        Err(err) => {
            tracing::error!(
                key,
                code = TriggersError::Internal.code(),
                "triggers schedule tick launch failed"
            );
            match err {
                // `Retryable` : l'horloge rejoue le tick ; `Permanent` : aucun rejeu.
                LaunchError::Retryable(_) => Err(JobUnavailable),
                LaunchError::Permanent(_) => Ok(()),
            }
        }
    }
}

/// Statuer sur le refus rendu par `trigger_run_keyed` : **passager** — ingress injoignable
/// (`001`) ou rejet HTTP (`002`, porté `RunRejected` `009` par la trace de l'appelant) — rend
/// `Err(JobUnavailable)`, l'horloge rejoue le tick ; les autres (`InvalidConfig`,
/// `Serialization` : rejets déterministes, hors des deux listes du `Must`) rendent `Ok` après
/// journal `012` (`Internal`) de l'appelant — jamais `009` (case C2-6) —, sans rafale de reprise.
fn rejouer_si_passager(err: &WorkflowError) -> Result<(), JobUnavailable> {
    match err {
        WorkflowError::RestateUnreachable(_) | WorkflowError::RestateRejected { .. } => Err(JobUnavailable),
        _ => Ok(()),
    }
}

/// Le code de journal d'un tirage : `009` (`RunRejected`) pour un échec **passager** — ingress
/// injoignable ou rejet HTTP, seuls cas nommés par le `Must` — `012` (`Internal`) pour tout
/// **autre** échec de lancement (`InvalidConfig`, `Serialization` : configuration, sérialisation),
/// jamais `009` sur ces branches (case C2-6, arbitré 2026-11-27). Partagé avec ./consumer.rs
/// (case N0, arbitré 2026-11-27) : le classement y est réutilisé, jamais recopié.
#[must_use]
pub(crate) fn code_du_tirage(err: &WorkflowError) -> &'static str {
    match err {
        WorkflowError::RestateUnreachable(_) | WorkflowError::RestateRejected { .. } => {
            TriggersError::RunRejected.code()
        }
        _ => TriggersError::Internal.code(),
    }
}

/// L'erreur de lecture d'une définition est-elle une **ill lisibilité** définitive — `DbErr::Json`,
/// `DbErr::Type`, `DbErr::TryIntoErr` (`Must`, amendement 2026-11-26) — plutôt qu'un incident de
/// connexion ou de requête ?
#[must_use]
pub(crate) fn definition_illisible(err: &sea_orm::DbErr) -> bool {
    matches!(
        err,
        sea_orm::DbErr::Json(_) | sea_orm::DbErr::Type(_) | sea_orm::DbErr::TryIntoErr { .. }
    )
}

/// Démarre de façon idempotente la chaîne de chaque liaison interne et de chaque liaison de
/// données `schedule` `enabled` (`Exposes`, DSD `DEC-6`/`OI-1`) : `start_periodic` est appelé
/// pour chaque chaîne attendue **y compris vivante** — c'est `periodic` qui applique un
/// intervalle modifié via `plan_start` (DSD `FR-6`). Un échec de démarrage est journalisé et
/// **n'interrompt pas** les autres ; seul un `DbErr` de la sélection ou de la purge remonte.
/// Rend le nombre de chaînes démarrées (ou confirmées).
///
/// Supprime ensuite les lignes de ./firing.rs dont l'`event_id` n'existe plus dans
/// `miryad_events` (`Must`, amendement 2026-11-26) : un `DELETE … NOT IN` targeting la seule
/// table des tirs, jamais une écriture ailleurs (`Must not`).
///
/// # Errors
///
/// [`TriggersFailure::Db`] : un `DbErr` nu de la sélection des liaisons horaires ou de la purge
/// des tirs orphelins. Les échecs de démarrage individuels ne remontent pas — ils sont
/// journalisés (`Raises` de ./schedule.sdd).
pub async fn sync_chains(db: &DatabaseConnection) -> Result<u32, TriggersFailure> {
    let Ok(config) = current() else {
        tracing::error!(
            code = TriggersError::NotConfigured.code(),
            "triggers sync without configuration"
        );
        return Ok(0);
    };
    sync_chains_avec(config, db).await
}

/// Le corps de [`sync_chains`], configuration en paramètre (couture interne).
pub(crate) async fn sync_chains_avec(
    config: &TriggersConfig,
    db: &DatabaseConnection,
) -> Result<u32, TriggersFailure> {
    let mut chainees: u32 = 0;
    for liaison in config.internal() {
        let cle = format!("{}{}", CLE_INTERNE, liaison.name());
        if start_periode(config, &cle).await.is_ok() {
            chainees = chainees.saturating_add(1);
        }
    }
    let liaisons = entity::Entity::find()
        .filter(entity::Column::SourceKind.eq("schedule"))
        .filter(entity::Column::Enabled.eq(true))
        .order_by(entity::Column::Id, Order::Asc)
        .all(db)
        .await?;
    for liaison in liaisons {
        // Re-filtre défensif, identique au `WHERE` : une ligne `event` ou désactivée rendue hors
        // filtre ne démarre aucune chaîne — `Must not` « démarrer une chaîne pour une liaison
        // event ».
        if !est_liaison_horaire_active(&liaison) {
            continue;
        }
        let cle = format!("{}{}", CLE_PREFIX, liaison.id);
        if start_periode(config, &cle).await.is_ok() {
            chainees = chainees.saturating_add(1);
        }
    }
    purger_tirs_orphelins(db).await?;
    Ok(chainees)
}

/// Supprime les lignes de ./firing.rs dont l'`event_id` n'existe plus dans `miryad_events`
/// (`DELETE … WHERE event_id NOT IN (SELECT id FROM miryad_events)`) : la table des tirs est la
/// seule écrite (`Must not` de ./schedule.sdd) ; sous les features de cette fonction, `triggers`
/// implique `events`, donc `miryad_events` existe.
async fn purger_tirs_orphelins(db: &DatabaseConnection) -> Result<(), sea_orm::DbErr> {
    let evenements_vivants = Query::select()
        .column(events_entity::Column::Id)
        .from(events_entity::Entity)
        .to_owned();
    firing::Entity::delete_many()
        .filter(Expr::col(firing::Column::EventId).not_in_subquery(evenements_vivants))
        .exec(db)
        .await
        .map(|_| ())
}

/// Un `start_periodic` avec la trace d'échec du `Must` : la clé et le code rendu par
/// `code_du_tirage` — `009` (`RunRejected`) si `start_periodic` échoue sur une réponse de l'ingress
/// (`RestateUnreachable`/`RestateRejected`), `012` (`Internal`) pour tout autre échec local, jamais
/// le corps de la réponse ni une URL (case N0, arbitré 2026-11-27).
async fn start_periode(config: &TriggersConfig, cle: &str) -> Result<(), ()> {
    match start_periodic(config.workflow(), config.http(), cle).await {
        Ok(()) => Ok(()),
        Err(err) => {
            tracing::error!(cle, code = code_du_tirage(&err), "triggers chain start failed");
            Err(())
        }
    }
}

/// La ligne est-elle une liaison horaire active : source `schedule`, `enabled`, intervalle
/// positif (`Exposes`).
fn est_liaison_horaire_active(liaison: &entity::Model) -> bool {
    liaison.source_kind == "schedule" && liaison.enabled && liaison.interval_secs.is_some_and(|secs| secs > 0)
}

/// Arme la chaîne de synchronisation (`Exposes`) : `start_periodic` sur `triggers:sync`,
/// idempotent, à appeler au démarrage de chaque réplique — la synchronisation démarre le reste.
///
/// # Errors
///
/// Les codes de `start_periodic` (`/src/workflow/periodic.sdd`) : `MRD-WORKFLOW-001` (ingress
/// injoignable), `MRD-WORKFLOW-002` (ingress hors `2xx`), `MRD-WORKFLOW-007` (configuration
/// invalide — la clé de cette fonction est par construction valide).
pub async fn start_triggers(
    config: &WorkflowConfig,
    http: &reqwest::Client,
) -> Result<(), crate::workflow::error::WorkflowError> {
    start_periodic(config, http, CLE_SYNC).await
}

#[cfg(test)]
mod tests {
    use super::CLE_SYNC;
    use super::TriggersJob;
    use super::interval_avec;
    use super::start_triggers;
    use super::sync_chains;
    use super::sync_chains_avec;
    use super::tick_avec;
    use crate::triggers::config::InternalBinding;
    use crate::triggers::config::TriggersConfig;
    use crate::triggers::entity;
    use crate::triggers::launcher::LaunchError;
    use crate::triggers::launcher::LaunchOutcome;
    use crate::triggers::launcher::LaunchRequest;
    use crate::triggers::launcher::LaunchTrigger;
    use crate::triggers::launcher::RunLauncher;
    use crate::users::user;
    use crate::users::user::SYSTEM_SUBJECT;
    use crate::workflow::client::RunHandle;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::definition;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::definition::OnFailure;
    use crate::workflow::definition::StepDefinition;
    use crate::workflow::periodic::JobUnavailable;
    use crate::workflow::periodic::PeriodicJob as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::MockDatabase;
    use sea_orm::MockExecResult;
    use sea_orm::RuntimeErr;
    use serde_json::json;
    use std::collections::VecDeque;
    use std::io::Read as _;
    use std::io::Write as _;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    // ── Banc ──
    //
    // `MockDatabase` (backend `Postgres`) à file de jeux de résultats + stub d'ingress HTTP de
    // purs threads avec file de réponses programmées (patrons de ./consumer.rs et de
    // `crate::workflow::client::tests`). Les branches chaîne réelle (banc Restate) vivent dans
    // `/tests/workflow_periodic.rs`, rattaché à `/src/workflow/periodic.sdd`.

    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_763_942_400, 0).expect("instant de fixture valide")
    }

    fn dag_fixture() -> DagSteps {
        DagSteps(vec![StepDefinition {
            id: "wake".to_string(),
            depends_on: vec![],
            kind: "rhai".to_string(),
            config: json!({ "script": "1 + 1" }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
            on_failure: OnFailure::default(),
        }])
    }

    fn utilisateur(id: i32, subject: &str) -> user::Model {
        user::Model {
            id,
            subject: subject.to_string(),
            email: None,
            display_name: None,
            created_at: instant_fixe(),
        }
    }

    fn definition_ligne(id: i32, owner_id: i32) -> definition::Model {
        definition::Model {
            id,
            name: "rapport".to_string(),
            steps: dag_fixture(),
            owner_id: Some(owner_id),
            created_at: instant_fixe(),
        }
    }

    /// Liaison `schedule` de la base.
    fn liaison_schedule(id: i32, interval_secs: i64) -> entity::Model {
        entity::Model {
            id,
            owner_id: 11,
            name: format!("liaison-{id}"),
            enabled: true,
            source_kind: "schedule".to_string(),
            interval_secs: Some(interval_secs),
            event_kind: None,
            scope_prefix: None,
            workflow_name: "rapport".to_string(),
            vars: json!({}),
            created_at: instant_fixe(),
            updated_at: instant_fixe(),
        }
    }

    /// Liaison `event` — aucune horloge n'est nécessaire, `sync` ne la démarre jamais.
    fn liaison_event(id: i32) -> entity::Model {
        entity::Model {
            source_kind: "event".to_string(),
            interval_secs: None,
            event_kind: Some("feeds.entry.created".to_string()),
            ..liaison_schedule(id, 60)
        }
    }

    fn config_interne(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
            .with_internal(
                InternalBinding::new("feeds-poll", 300, dag_fixture())
                    .expect("la liaison interne de test est valide"),
            )
            .expect("le nom est libre")
    }

    fn config_seche(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
    }

    // ── Stub d'ingress (patron de ./consumer.rs) ──

    #[derive(Clone)]
    struct ReponseStub {
        statut: u16,
        corps: String,
    }

    fn accepted() -> ReponseStub {
        ReponseStub {
            statut: 202,
            corps: "{\"invocationId\":\"inv_test123\",\"status\":\"Accepted\"}".to_string(),
        }
    }

    fn refuse() -> ReponseStub {
        ReponseStub {
            statut: 500,
            corps: "{\"detail\":\"corps-restate\"}".to_string(),
        }
    }

    struct StubIngress {
        url: String,
        requetes: Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
    }

    impl StubIngress {
        fn spawn(reponses: Vec<ReponseStub>) -> StubIngress {
            let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
                panic!("impossible de binder un port libre sur 127.0.0.1");
            };
            let Ok(addr) = listener.local_addr() else {
                panic!("adresse locale indisponible");
            };
            let url = format!("http://127.0.0.1:{}", addr.port());
            let requetes = Arc::new(Mutex::new(Vec::new()));
            let journal = Arc::clone(&requetes);
            let file = Arc::new(Mutex::new(VecDeque::from(reponses)));
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let Ok(()) = stream.set_read_timeout(Some(Duration::from_secs(10))) else {
                        continue;
                    };
                    let Some((methode, uri, corps)) = lire_requete(&mut stream) else {
                        continue;
                    };
                    let reponse = {
                        let mut file = file.lock().expect("file du stub");
                        if file.len() > 1 {
                            file.pop_front().expect("file non vide")
                        } else {
                            file.front().cloned().expect("au moins une réponse")
                        }
                    };
                    journal
                        .lock()
                        .expect("journal du stub")
                        .push((methode, uri, corps));
                    let message = format!(
                        "HTTP/1.1 {} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        reponse.statut,
                        reponse.corps.len(),
                        reponse.corps
                    );
                    if stream.write_all(message.as_bytes()).is_err() {
                        return;
                    }
                    let _ = stream.flush();
                }
            });
            StubIngress { url, requetes }
        }

        fn requetes(&self) -> Vec<(String, String, serde_json::Value)> {
            self.requetes.lock().expect("journal du stub").clone()
        }
    }

    /// Lit exactement une requête HTTP (patron de `crate::workflow::client::tests`).
    fn lire_requete(stream: &mut TcpStream) -> Option<(String, String, serde_json::Value)> {
        let mut buffer: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 1024];
        let head_end = loop {
            if buffer.len() > 1024 * 1024 {
                return None;
            }
            let Ok(read) = stream.read(&mut chunk) else {
                return None;
            };
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(position) = buffer.windows(4).position(|fenetre| fenetre == b"\r\n\r\n") {
                break position;
            }
        };
        let head = std::str::from_utf8(&buffer[..head_end]).ok()?;
        let mut lignes = head.split("\r\n");
        let mut ligne_requete = lignes.next()?.split(' ');
        let methode = ligne_requete.next()?.to_string();
        let uri = ligne_requete.next()?.to_string();
        let mut content_length = 0usize;
        for ligne in lignes {
            let Some((nom, valeur)) = ligne.split_once(':') else {
                continue;
            };
            if nom.trim().eq_ignore_ascii_case("content-length") {
                content_length = valeur.trim().parse().ok()?;
            }
        }
        let total = head_end + 4 + content_length;
        while buffer.len() < total {
            let Ok(read) = stream.read(&mut chunk) else {
                return None;
            };
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let corps: serde_json::Value =
            serde_json::from_slice(buffer.get(head_end + 4..total)?).unwrap_or(serde_json::Value::Null);
        Some((methode, uri, corps))
    }

    /// Port libre relâché sitôt observé : toute connexion suivante est refusée.
    fn port_firme() -> String {
        let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        drop(listener);
        format!("http://127.0.0.1:{}", addr.port())
    }

    fn db_vierge() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    /// Base de fixture pour un tick `triggers:7` : la liaison `7` (60 s, propriétaire `11`),
    /// l'utilisateur `s-ana` et la définition `rapport` du propriétaire — les trois lectures
    /// dans l'ordre du tick.
    fn db_liaison_7() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection()
    }

    /// Une panne de base (connexion/requête) injectable — la forme « erreur passager » du
    /// `Must` amendé 2026-11-26.
    fn panne_base() -> DbErr {
        DbErr::Query(RuntimeErr::Internal("simulated triggers DB outage".to_string()))
    }

    /// Échéance explicite des tests de créneau : l'instant fixe de la fixture en millisecondes.
    /// Le créneau attendu en découle — jamais lu de l'horloge courante (`Exposes` amendé).
    const DUE_FIXE_MS: i64 = 1_763_942_400_000;

    // ── Capture des traces (patron de ./consumer.rs) ──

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
            let _ = write!(&mut self.rendu, "{}={valeur:?}", field.name());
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

    /// La clé est-elle exactement `prefixe-{slot_of(due_ms, intervalle)}` ? L'échéance étant une
    /// variable du test (le tick la reçoit et ne lit plus l'horloge), aucune tolérance de
    /// frontière n'est nécessaire : la détermination est prouvée sans marge.
    fn cle_de_l_echeance(cle_extraite: &str, prefixe: &str, interval_secs: i64, due_ms: i64) -> bool {
        let slot = crate::triggers::model::slot_of(due_ms, interval_secs);
        cle_extraite == format!("{prefixe}-{slot}")
    }

    // ── Scénarios ──

    /// Scenario « les intervalles suivent le type de clé » : `sync` → 30 s ; `internal-feeds-poll`
    /// → 300 s ; `7` actif → 60 s ; `8` désactivé, `9` absent, `autre` → `Ok(None)` — ces réponses
    /// de forme sont `Ok` (`Exposes` amendé 2026-11-26).
    #[tokio::test]
    async fn scenario_les_intervalles_suivent_le_type_de_cle() {
        let config = config_interne("http://127.0.0.1:1");
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:sync")
                .await
                .expect("sync répond Ok"),
            Some(Duration::from_secs(30)),
            "sync suit sync_interval_secs"
        );
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:internal-feeds-poll")
                .await
                .expect("internal répond Ok"),
            Some(Duration::from_secs(300)),
            "internal suit l'intervalle de la liaison déclarée"
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:7")
                .await
                .expect("liaison de données répond Ok"),
            Some(Duration::from_secs(60)),
            "liaison de données active : son intervalle"
        );
        let mut inactive = liaison_schedule(8, 60);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![inactive]])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:8")
                .await
                .expect("liaison désactivée répond Ok"),
            None,
            "liaison désactivée : la chaîne s'arrête"
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![Vec::<entity::Model>::new()])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:9")
                .await
                .expect("liaison absente répond Ok"),
            None,
            "liaison supprimée : la chaîne s'arrête"
        );
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:autre")
                .await
                .expect("forme inconnue répond Ok"),
            None,
            "forme inconnue : None, et la base n'est pas consultée (file vide)"
        );
    }

    /// Scenario « une liaison interne tire sous le subject système, une clé par créneau » :
    /// deux ticks du même créneau (même échéance reçue) → deux requêtes, **même clé**
    /// `trg-i-feeds-poll-{slot}` — le créneau de l'échéance — et `trigger` `miryad:system`
    /// (`SYSTEM_SUBJECT`, DSD `DEC-3`). Aucune base consultée.
    #[tokio::test]
    async fn scenario_une_liaison_interne_tire_sous_le_subject_systeme_une_cle_par_creneau() {
        let stub = StubIngress::spawn(vec![accepted(), accepted()]);
        let config = config_interne(&stub.url);
        tick_avec(
            Some(&config),
            &db_vierge(),
            "triggers:internal-feeds-poll",
            DUE_FIXE_MS,
        )
        .await
        .expect("le premier tick lance");
        tick_avec(
            Some(&config),
            &db_vierge(),
            "triggers:internal-feeds-poll",
            DUE_FIXE_MS,
        )
        .await
        .expect("le second tick du même créneau aussi");
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 2, "deux requêtes envoyées");
        let uris: Vec<&str> = requetes.iter().map(|(_, uri, _)| uri.as_str()).collect();
        assert_eq!(
            uris[0], uris[1],
            "deux ticks de la même échéance : la même clé : {uris:?}"
        );
        let extraite = uris[0]
            .strip_prefix("/DagInterpreter/trg-i-")
            .and_then(|reste| reste.strip_suffix("/run/send"))
            .unwrap_or(uris[0]);
        assert!(
            cle_de_l_echeance(extraite, "feeds-poll", 300, DUE_FIXE_MS),
            "la clé est trg-i-feeds-poll-{{slot_of(due)}} : {}",
            uris[0]
        );
        for (_, _, corps) in &requetes {
            assert_eq!(
                corps.get("trigger"),
                Some(&json!(SYSTEM_SUBJECT)),
                "le trigger est le subject système réservé : {corps}"
            );
        }
    }

    /// Scenario « une liaison de données tire sous le subject du propriétaire » : requête avec
    /// `trg-s7-{slot}` — le créneau de l'échéance reçue —, `trigger` `s-ana`,
    /// `vars.schedule.binding = 7`.
    #[tokio::test]
    async fn scenario_une_liaison_de_donnees_tire_sous_le_subject_du_proprietaire() {
        let stub = StubIngress::spawn(vec![accepted()]);
        tick_avec(
            Some(&config_seche(&stub.url)),
            &db_liaison_7(),
            "triggers:7",
            DUE_FIXE_MS,
        )
        .await
        .expect("le tick lance sous le subject du propriétaire");
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 1, "une requête envoyée");
        let Some((_, uri, corps)) = requetes.first() else {
            panic!("une requête est attendue");
        };
        let extraite = uri
            .strip_prefix("/DagInterpreter/trg-s")
            .and_then(|reste| reste.strip_suffix("/run/send"))
            .unwrap_or(uri.as_str());
        assert!(
            cle_de_l_echeance(extraite, "7", 60, DUE_FIXE_MS),
            "la clé est trg-s7-{{slot_of(due)}} : {uri}"
        );
        assert_eq!(
            corps.get("trigger"),
            Some(&json!("s-ana")),
            "le trigger est le subject du propriétaire : {corps}"
        );
        assert_eq!(
            corps.pointer("/vars/schedule/binding"),
            Some(&json!(7)),
            "les vars portent schedule.binding = 7 : {corps}"
        );
    }

    /// Scenario « une liaison désactivée ou supprimée entre-temps ne tire pas » : le tick relit la
    /// ligne — désactivée, aucune requête ne part et le rendu est `Ok` (définitif : la ligne est
    /// relue à chaque reprise, pas de reprise demandée).
    #[tokio::test]
    async fn scenario_une_liaison_desactivee_entre_temps_ne_tire_pas() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let mut inactive = liaison_schedule(7, 60);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![inactive]])
            .into_connection();
        tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7", DUE_FIXE_MS)
            .await
            .expect("liaison désactivée : Ok sans tir");
        assert!(stub.requetes().is_empty(), "aucune requête ne part");
    }

    /// Scenario « un échec passager demande la reprise, sans perdre l'échéance » : ingress
    /// injoignable, puis erreur de base à la lecture de la ligne — les deux rendent
    /// `Err(JobUnavailable)` ; levée la panne, le même tick (même échéance) lance sous le créneau
    /// de **l'échéance**, jamais de l'horloge courante. Rien du corps Restate n'est journalisé.
    #[tokio::test]
    async fn scenario_un_echec_passager_demande_la_reprise_sans_perdre_l_echeance() {
        let (_garde, traces) = capturer_traces();
        // 1) base saine, ingress injoignable (port referme) : passager → reprise demandee.
        let config_coupe = config_seche(&port_firme());
        let rendu = tick_avec(Some(&config_coupe), &db_liaison_7(), "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(
            rendu,
            Err(JobUnavailable),
            "ingress injoignable : le tick demande la reprise"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-009")
                    && ligne.contains("triggers:7")),
            "l'échec est journalisé en 009 avec la clé : {:?}",
            traces.lignes()
        );
        // 2) erreur de base à la lecture de la ligne : passager → reprise demandee, rien lancé.
        let stub = StubIngress::spawn(vec![accepted()]);
        let config = config_seche(&stub.url);
        let db_en_pan = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors([panne_base()])
            .into_connection();
        let rendu = tick_avec(Some(&config), &db_en_pan, "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(
            rendu,
            Err(JobUnavailable),
            "erreur de base à la lecture : le tick demande la reprise"
        );
        assert!(stub.requetes().is_empty(), "rien n'est lancé pendant la panne");
        // 3) panne levée, même échéance : le run part sous le créneau de l'échéance.
        let rendu = tick_avec(Some(&config), &db_liaison_7(), "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(rendu, Ok(()), "panne levée : le tick aboutit");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "un seul run part : {uris:?}");
        let creneau = crate::triggers::model::slot_of(DUE_FIXE_MS, 60);
        assert!(
            uris.first()
                .is_some_and(|uri| uri.contains(&format!("trg-s7-{creneau}"))),
            "la clé est le créneau de l'échéance {DUE_FIXE_MS} (slot {creneau}) : {uris:?}"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("corps-restate")),
            "rien du corps Restate n'est journalisé : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « une erreur de base n'arrête pas la chaîne » : un `DbErr` passager à la lecture
    /// de la ligne rend `Err(JobUnavailable)` — **jamais** `Ok(None)` qui romprait la chaîne ; la
    /// synchronisation ne peut pas compter sur le cycle suivant pour une réponse inconnue.
    #[tokio::test]
    async fn scenario_une_erreur_de_base_n_arrete_pas_la_chaine() {
        let config = config_seche("http://127.0.0.1:1");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors([panne_base()])
            .into_connection();
        let rendu = interval_avec(Some(&config), &db, "triggers:7").await;
        assert_eq!(
            rendu,
            Err(JobUnavailable),
            "un DbErr passager rend Err(JobUnavailable), jamais Ok(None)"
        );
    }

    /// Témoin de la branche `internal` du `Must` passager (case 22) : ingress injoignable au tir
    /// d'une liaison interne → `Err(JobUnavailable)` et journal clé + code `009`, sans corps.
    #[tokio::test]
    async fn temoin_tick_interne_injoignable_demande_la_reprise() {
        let config = config_interne(&port_firme());
        let (_garde, traces) = capturer_traces();
        let rendu = tick_avec(
            Some(&config),
            &db_vierge(),
            "triggers:internal-feeds-poll",
            DUE_FIXE_MS,
        )
        .await;
        assert_eq!(
            rendu,
            Err(JobUnavailable),
            "ingress injoignable : reprise demandée"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-009")),
            "l'échec est journalisé en 009 : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « les tirs orphelins sont purgés » (case 22) : une ligne de tir d'un événement
    /// présent et une d'un événement disparu — `sync_chains` ne supprime que la seconde. Base
    /// SQLite en mémoire montée par le `Migrator` de la crate (précédent `./entity.rs`) : les
    /// deux tables (`miryad_events`, `miryad_trigger_firings`) existent sous `triggers`, qui
    /// implique `events`. Aucun démarrage de chaîne ici : configuration sèche, aucune liaison
    /// `schedule`.
    #[tokio::test]
    async fn scenario_les_tirs_orphelins_sont_purges() {
        use crate::events::entity as event;
        use crate::test_pg::test_db;
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::ActiveValue::Set;
        use sea_orm::EntityTrait as _;

        let db = test_db().await;
        event::ActiveModel {
            id: Set(10),
            kind: Set("workflow.run.finished".to_string()),
            scope: Set("run/1".to_string()),
            payload: Set(json!({})),
            created_at: Set(instant_fixe()),
            dedup_key: Set(None),
        }
        .insert(&db)
        .await
        .expect("l'événement de fixture s'insère");
        for event_id in [10i64, 11i64] {
            crate::triggers::firing::ActiveModel {
                binding_id: Set(5),
                event_id: Set(event_id),
                fired_at: Set(instant_fixe()),
            }
            .insert(&db)
            .await
            .expect("la ligne de tir de fixture s'insère");
        }
        let rendu = sync_chains_avec(&config_seche("http://127.0.0.1:1"), &db)
            .await
            .expect("la synchronisation purge la table des tirs");
        assert_eq!(rendu, 0, "aucune chaîne attendue dans cette fixture");
        let tirs: Vec<i64> = crate::triggers::firing::Entity::find()
            .all(&db)
            .await
            .expect("la relecture des tirs réussit")
            .into_iter()
            .map(|tir| tir.event_id)
            .collect();
        assert_eq!(
            tirs,
            vec![10],
            "seule la ligne de l'événement disparu (11) est supprimée"
        );
    }

    /// Scenario « la synchronisation démarre chaque chaîne, un échec n'arrête pas les autres » :
    /// deux liaisons de données activées et une interne, l'ingress refuse le premier démarrage —
    /// les trois démarrages sont tentés, le compte rendu est de deux, l'échec est journalisé.
    /// La purge des tirs orphelins suit (`Must` case 22) : le journal porte le `DELETE …
    /// NOT IN (SELECT … FROM miryad_events)` unique, sans écriture ailleurs.
    #[tokio::test]
    async fn scenario_la_synchronisation_demarre_chaque_chaine_un_echec_n_arrete_pas_les_autres() {
        let stub = StubIngress::spawn(vec![refuse(), accepted(), accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60), liaison_schedule(8, 120)]])
            .append_exec_results([MockExecResult {
                last_insert_id: 0,
                rows_affected: 0,
            }])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        let rendu = sync_chains_avec(&config_interne(&stub.url), &db).await;
        assert_eq!(rendu.ok(), Some(2), "deux chaînes confirmées sur trois tentées");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 3, "les trois démarrages sont tentés : {uris:?}");
        assert!(
            uris.first()
                .is_some_and(|uri| uri.ends_with("/Periodic/triggers:internal-feeds-poll/start/send")),
            "l'interne est tentée en premier : {uris:?}"
        );
        assert!(
            uris.iter()
                .any(|uri| uri.ends_with("/Periodic/triggers:7/start/send"))
                && uris
                    .iter()
                    .any(|uri| uri.ends_with("/Periodic/triggers:8/start/send")),
            "les deux liaisons de données sont démarrées : {uris:?}"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-009")
                    && ligne.contains("triggers:internal-feeds-poll")),
            "l'échec de démarrage est journalisé, jamais le corps : {:?}",
            traces.lignes()
        );
        let enonces: Vec<String> = db
            .into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect();
        assert!(
            enonces
                .iter()
                .any(|enonce| enonce.contains("DELETE FROM \"miryad_trigger_firings\"")
                    && enonce.contains("NOT IN")
                    && enonce.contains("miryad_events")),
            "la purge des tirs orphelins suit les démarrages : {enonces:?}"
        );
    }

    /// Scenario « une liaison d'événement n'a pas de chaîne » : `sync` ne démarre rien pour elle.
    #[tokio::test]
    async fn scenario_une_liaison_devenement_na_pas_de_chaine() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_event(9)]])
            .append_exec_results([MockExecResult {
                last_insert_id: 0,
                rows_affected: 0,
            }])
            .into_connection();
        let rendu = sync_chains_avec(&config_seche(&stub.url), &db).await;
        assert_eq!(
            rendu.ok(),
            Some(0),
            "aucune chaîne démarrée pour une liaison event"
        );
        assert!(stub.requetes().is_empty(), "aucun démarrage n'est fait pour elle");
    }

    /// Scenario « un échec local de lancement se journalise 012 » (case C2-6) : une liaison
    /// interne puis une liaison de données, et un ingress qui répond `202` au corps **illisible**
    /// — `WorkflowError::Serialization`, hors des deux listes du `Must`. Les deux ticks rendent
    /// `Ok` (aucune rafale), le journal porte `MRD-TRIGGERS-012` avec la clé et **jamais**
    /// `MRD-TRIGGERS-009`.
    #[tokio::test]
    async fn scenario_un_echec_local_de_lancement_se_journalise_012() {
        let (_garde, traces) = capturer_traces();
        let corps_illisible = ReponseStub {
            statut: 202,
            corps: "pas-du-json".to_string(),
        };
        // 1) Liaison interne : la requête part, le corps 202 ne se décode pas → Serialization.
        let stub = StubIngress::spawn(vec![corps_illisible.clone()]);
        let rendu = tick_avec(
            Some(&config_interne(&stub.url)),
            &db_vierge(),
            "triggers:internal-feeds-poll",
            DUE_FIXE_MS,
        )
        .await;
        assert_eq!(
            rendu,
            Ok(()),
            "échec local au tir interne : Ok, pas de rafale de reprise"
        );
        assert_eq!(
            stub.requetes().len(),
            1,
            "une requête est partie avant le décodage"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("triggers:internal-feeds-poll")),
            "le tir interne journalise 012 avec la clé : {:?}",
            traces.lignes()
        );
        // 2) Liaison de données : les trois lectures sont saines, le tir se heurte au même
        //    202 illisible.
        let stub = StubIngress::spawn(vec![corps_illisible]);
        let rendu = tick_avec(
            Some(&config_seche(&stub.url)),
            &db_liaison_7(),
            "triggers:7",
            DUE_FIXE_MS,
        )
        .await;
        assert_eq!(
            rendu,
            Ok(()),
            "échec local au tir de données : Ok, pas de rafale de reprise"
        );
        assert_eq!(
            stub.requetes().len(),
            1,
            "une requête est partie avant le décodage"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("triggers:7")),
            "le tir de données journalise 012 avec la clé : {:?}",
            traces.lignes()
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("MRD-TRIGGERS-009")),
            "jamais 009 sur un échec local de lancement : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « un démarrage de chaîne en échec local se journalise 012 » (case N0) : une liaison
    /// interne et une configuration dont le démarrage de chaîne échoue **sans réponse de Restate** —
    /// `ingress_url` de schéma invalide, `InvalidConfig` rendu par `start_periodic` avant toute
    /// requête (`MRD-WORKFLOW-007`). `sync_chains_avec` rend `Ok(0)` (aucune chaîne confirmée) et le
    /// journal porte `MRD-TRIGGERS-012` (`Internal`) avec la clé et **jamais** `MRD-TRIGGERS-009` :
    /// la règle de code des tirs (case C2-6) déborde sur le démarrage de chaîne (arbitré 2026-11-27).
    #[tokio::test]
    async fn scenario_un_demarrage_de_chaine_en_echec_local_se_journalise_012() {
        let (_garde, traces) = capturer_traces();
        // Schéma `ftp` : `WorkflowConfig::validate` refuse avant toute requête — l'échec est local,
        // il n'y a jamais de réponse Restate à classer.
        let config = config_interne("ftp://restate-invalid.example/ingress");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![Vec::<entity::Model>::new()])
            .append_exec_results([MockExecResult {
                last_insert_id: 0,
                rows_affected: 0,
            }])
            .into_connection();
        let rendu = sync_chains_avec(&config, &db).await;
        assert_eq!(
            rendu.ok(),
            Some(0),
            "aucune chaîne confirmée : le démarrage de l'interne échoue, aucune liaison de données"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("triggers:internal-feeds-poll")),
            "le démarrage en échec local journalise 012 avec la clé : {:?}",
            traces.lignes()
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("MRD-TRIGGERS-009")),
            "jamais 009 sans réponse de Restate : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « les échecs définitifs d'un tir rendent Ok » (case C2-8, verrou d'un comportement
    /// existant), première branche : définition absente, puis définition illisible (`DbErr::Json`/
    /// `Type`/`TryIntoErr`, la parenthèse du `Must` — `definition_illisible`). Les deux rendent
    /// `Ok` sans lancement — contrairement aux passagers, aucune rafale : rejouer ne lirait rien
    /// de mieux — et journalisent `010` avec la clé. Aucune requête ne part pour la liaison
    /// cassée. La branche « propriétaire sans compte » et le tick `sync` suivent dans
    /// `temoin_echecs_definitifs_proprietaire_et_sync_rendent_ok`.
    #[tokio::test]
    async fn scenario_les_echecs_definitifs_dun_tir_rendent_ok() {
        let (_garde, traces) = capturer_traces();
        // 1) Définition absente : les liaisons et le propriétaire sont lus, la définition rend une
        //    page vide → 010 « unavailable », Ok, rien lancé.
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![Vec::<definition::Model>::new()])
            .into_connection();
        let rendu = tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(rendu, Ok(()), "définition absente : Ok, aucune rafale de reprise");
        assert!(
            stub.requetes().is_empty(),
            "aucune requête ne part sur définition absente"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-010")
                    && ligne.contains("unavailable")
                    && ligne.contains("triggers:7")),
            "la définition absente est journalisée 010 avec la clé : {:?}",
            traces.lignes()
        );
        // 2) Définition illisible : les trois formes nommées par le `Must` (la parenthèse `010` ne
        //    porte que sur la lecture de la définition) → 010 « unreadable », Ok, rien lancé.
        let illisibles = [
            DbErr::Json("definition illisible (json simulé)".to_string()),
            DbErr::Type("definition illisible (type simulé)".to_string()),
            DbErr::TryIntoErr {
                from: "serde_json::Value",
                into: "DagSteps",
                source: Arc::new(std::io::Error::other("conversion simulée")),
            },
        ];
        for err in illisibles {
            let stub = StubIngress::spawn(vec![accepted()]);
            let db = MockDatabase::new(DbBackend::Postgres)
                .append_query_results(vec![vec![liaison_schedule(7, 60)]])
                .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
                .append_query_errors([err])
                .into_connection();
            let rendu = tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7", DUE_FIXE_MS).await;
            assert_eq!(
                rendu,
                Ok(()),
                "définition illisible : Ok, aucune rafale de reprise"
            );
            assert!(
                stub.requetes().is_empty(),
                "aucune requête ne part sur définition illisible"
            );
            assert!(
                traces
                    .lignes()
                    .iter()
                    .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                        && ligne.contains("MRD-TRIGGERS-010")
                        && ligne.contains("unreadable")
                        && ligne.contains("triggers:7")),
                "la définition illisible est journalisée 010 avec la clé : {:?}",
                traces.lignes()
            );
        }
    }

    /// Scenario « les échecs définitifs d'un tir rendent Ok » (case C2-8), deuxième branche :
    /// « un propriétaire sans compte » — la liaison est lue, la page des utilisateurs est vide →
    /// `011`, `Ok`, rien lancé, et la définition n'est pas même lue : le tampon mock n'a que deux
    /// jeux, une troisième lecture, rendue en erreur par le tampon vide, ferait rougir le rendu
    /// `Ok` — la non-requête pour la liaison cassée est ainsi prouvée — ; puis « un `triggers:sync`
    /// dont la base est en erreur » — le tick sync rend **toujours** `Ok` (`Must`), la panne est
    /// journalisée par le dispatch, le cycle suivant réessaie, aucune chaîne n'est démarrée : la
    /// sélection des liaisons échoue avant tout `start_periodic`.
    #[tokio::test]
    async fn temoin_echecs_definitifs_proprietaire_et_sync_rendent_ok() {
        let (_garde, traces) = capturer_traces();
        // Propriétaire sans compte : 011, Ok, rien lancé.
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .append_query_results(vec![Vec::<user::Model>::new()])
            .into_connection();
        let rendu = tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(
            rendu,
            Ok(()),
            "propriétaire sans compte : Ok, aucune rafale de reprise"
        );
        assert!(
            stub.requetes().is_empty(),
            "aucune requête ne part sur propriétaire sans compte"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-011")
                    && ligne.contains("triggers:7")),
            "le propriétaire sans compte est journalisé 011 avec la clé : {:?}",
            traces.lignes()
        );
        // `triggers:sync` sur base en erreur : le tick sync rend **toujours** `Ok` (`Must`) — la
        // panne est journalisée par le dispatch, le cycle suivant réessaie, rien n'est démarré :
        // la sélection des liaisons échoue avant tout `start_periodic`.
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors([panne_base()])
            .into_connection();
        let rendu = tick_avec(Some(&config_seche(&stub.url)), &db, CLE_SYNC, DUE_FIXE_MS).await;
        assert_eq!(
            rendu,
            Ok(()),
            "tick sync sur base en erreur : Ok, le cycle suivant réessaie"
        );
        assert!(
            stub.requetes().is_empty(),
            "aucune chaîne n'est démarrée sur base en erreur"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("MRD-TRIGGERS-009") && !ligne.contains("MRD-TRIGGERS-012")),
            "aucun code de tir sur un tick sync : {:?}",
            traces.lignes()
        );
    }

    /// `Exposes` « `start_triggers` » : arme `triggers:sync` — `POST /Periodic/triggers:sync/start`.
    #[tokio::test]
    async fn start_triggers_arme_la_chaine_de_synchronisation() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let acces = WorkflowConfig {
            admin_url: stub.url.clone(),
            ingress_url: stub.url.clone(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        start_triggers(&acces, &reqwest::Client::new())
            .await
            .expect("le démarrage de la chaîne de synchronisation réussit");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris, vec![format!("/Periodic/{CLE_SYNC}/start/send")]);
    }

    /// Le câblage des surfaces publiques sur la cellule : ce processus de test ne pose jamais la
    /// cellule — `tick` journalise `004` et rend sans lancer, `interval` rend `None` sur les
    /// formes à config, `sync_chains` rend `Ok(0)` et ne contacte personne.
    #[tokio::test]
    async fn les_surfaces_publiques_ne_posent_rien_sans_configuration() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let tache = TriggersJob::new(db_vierge());
        assert_eq!(tache.prefix(), "triggers");
        assert_eq!(
            tache
                .interval("triggers:sync")
                .await
                .expect("l'interval ne rend jamais Err ici"),
            None,
            "sans config, sync n'a pas d'intervalle"
        );
        assert_eq!(
            tick_avec(None, &db_vierge(), "triggers:internal-feeds-poll", DUE_FIXE_MS).await,
            Ok(()),
            "sans configuration, le tick journalise 004 et rend Ok"
        );
        assert_eq!(
            sync_chains(&db_vierge()).await.ok(),
            Some(0),
            "sync_chains sans configuration journalise 004 et rend Ok(0)"
        );
        assert!(stub.requetes().is_empty(), "rien n'est lancé sans configuration");
    }

    // ── Amendement #145 : le lanceur de l'hôte ──

    /// Issue enregistrement d'un lancement par le lanceur recordeur (#145).
    type Enregistrement = (i64, String, Option<u64>);

    /// Lanceur recordeur (#145, `Scenario` « un lanceur posé remplace l'ingress... ») :
    /// enregistre ce qui lui est lancé (liaison, clé de run, créneau s'il est `Slot`) et rend
    /// une issue neutre.
    struct LanceurRecordeur {
        demandes: Arc<Mutex<Vec<Enregistrement>>>,
    }

    #[async_trait::async_trait]
    impl RunLauncher for LanceurRecordeur {
        async fn launch(&self, request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError> {
            let slot = match request.trigger {
                LaunchTrigger::Slot(creneau) => Some(creneau),
                LaunchTrigger::Event(_) => None,
            };
            self.demandes.lock().expect("mutex du lanceur record").push((
                request.binding_id,
                request.run_key.to_string(),
                slot,
            ));
            Ok(LaunchOutcome::new(
                RunHandle {
                    run_key: request.run_key.to_string(),
                    invocation_id: "invocation-lanceur".to_string(),
                },
                false,
            ))
        }
    }

    /// Lanceur rejetant au texte marqué (#145, `Scenario` « les erreurs du lanceur se classent
    /// pour l'horloge ») : `rejouable` rend `LaunchError::retryable(...)`, sinon
    /// `LaunchError::permanent(...)`. Les textes sont des marques qu'**aucune** trace ne doit
    /// jamais rendre (`Must` de ./launcher.sdd).
    struct LanceurRejetant {
        rejouable: bool,
    }

    #[async_trait::async_trait]
    impl RunLauncher for LanceurRejetant {
        async fn launch(&self, _request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError> {
            if self.rejouable {
                Err(LaunchError::retryable("marque-rejouable-x"))
            } else {
                Err(LaunchError::permanent("marque-definitive-y"))
            }
        }
    }

    /// Scenario « un lanceur posé remplace l'ingress pour une liaison horaire de données, pas
    /// pour une interne » (#145) : le lanceur enregistreur ne reçoit que la liaison de données
    /// (`trigger == Slot(créneau)`, `run_key == schedule_run_key(id, créneau)`) ; l'ingress
    /// enregistreur ne reçoit que la liaison interne, quel que soit le lanceur.
    #[tokio::test]
    async fn scenario_un_lanceur_pose_remplace_l_ingress_pour_une_donnees_pas_pour_une_interne() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let demandes = Arc::new(Mutex::new(Vec::new()));
        let config = config_interne(&stub.url).with_launcher(Arc::new(LanceurRecordeur {
            demandes: Arc::clone(&demandes),
        }));
        tick_avec(
            Some(&config),
            &db_vierge(),
            "triggers:internal-feeds-poll",
            DUE_FIXE_MS,
        )
        .await
        .expect("la liaison interne tire");
        tick_avec(Some(&config), &db_liaison_7(), "triggers:7", DUE_FIXE_MS)
            .await
            .expect("la liaison de données tire par le lanceur");
        let demandes = demandes.lock().expect("mutex du lanceur record").clone();
        assert_eq!(
            demandes.len(),
            1,
            "seule la liaison de données passe par le lanceur : {demandes:?}"
        );
        let Some((binding_id, run_key, slot)) = demandes.first() else {
            panic!("une demande est attendue");
        };
        assert_eq!(*binding_id, 7, "la liaison enregistrée est la 7");
        let creneau = crate::triggers::model::slot_of(DUE_FIXE_MS, 60);
        assert_eq!(
            run_key,
            &crate::triggers::model::schedule_run_key(7, creneau),
            "run_key = schedule_run_key(id, créneau)"
        );
        assert_eq!(
            *slot,
            Some(u64::try_from(creneau).expect("le créneau de la fixture est positif")),
            "trigger == Slot(créneau)"
        );
        let requetes = stub.requetes();
        assert_eq!(
            requetes.len(),
            1,
            "l'ingress ne reçoit que la liaison interne : {}",
            requetes.len()
        );
        assert!(
            requetes
                .first()
                .is_some_and(|(_, uri, _)| uri.contains("trg-i-feeds-poll")),
            "l'ingress reçoit la liaison interne : {:?}",
            requetes.first().map(|(_, uri, _)| uri)
        );
    }

    /// Scenario « les erreurs du lanceur se classent pour l'horloge » (#145) :
    /// `LaunchError::retryable(...)` rend `Err(JobUnavailable)` — l'horloge rejoue le tick ;
    /// `LaunchError::permanent(...)` rend `Ok` après journal `012` avec la clé. Aucun `009`
    /// (le lanceur n'a jamais contacté l'ingress) et le texte d'une erreur n'est jamais tracé.
    #[tokio::test]
    async fn scenario_les_erreurs_du_lanceur_se_classent_pour_l_horloge() {
        let (_garde, traces) = capturer_traces();
        // `Retryable` : l'horloge rejoue le tick.
        let config =
            config_seche("http://127.0.0.1:1").with_launcher(Arc::new(LanceurRejetant { rejouable: true }));
        let rendu = tick_avec(Some(&config), &db_liaison_7(), "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(
            rendu,
            Err(JobUnavailable),
            "`Retryable` : l'horloge rejoue le tick"
        );
        // `Permanent` : Ok après journal 012, aucune rafale.
        let config =
            config_seche("http://127.0.0.1:1").with_launcher(Arc::new(LanceurRejetant { rejouable: false }));
        let rendu = tick_avec(Some(&config), &db_liaison_7(), "triggers:7", DUE_FIXE_MS).await;
        assert_eq!(rendu, Ok(()), "`Permanent` : Ok, pas de rafale de reprise");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("triggers:7")),
            "l'échec définitif est journalisé 012 avec la clé : {:?}",
            traces.lignes()
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("MRD-TRIGGERS-009")),
            "aucun 009 : le lanceur n'a jamais contacté l'ingress : {:?}",
            traces.lignes()
        );
        assert!(
            traces
                .lignes()
                .iter()
                .all(|(_, ligne)| !ligne.contains("marque-rejouable")
                    && !ligne.contains("marque-definitive")),
            "le texte d'une erreur de lancement n'est jamais tracé : {:?}",
            traces.lignes()
        );
    }
}
