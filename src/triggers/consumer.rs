//! Consommateur `triggers` du journal d'événements (`./consumer.sdd`).
//!
//! Pour chaque événement remis par `../events/dispatch.rs` (DSD `miryad-core/triggers`,
//! `FR-1`, `FR-3`, `FR-4`, `DEC-2`, `DEC-3`, `DEC-4`), [`TriggersConsumer`] lance — sous le
//! `subject` du **propriétaire de la liaison**, jamais celui de l'émetteur ni `SYSTEM_SUBJECT` —
//! la définition de workflow de chaque liaison `event` `enabled` qui correspond. Le `run_key`
//! est **dérivé** de (liaison, événement) par `event_run_key` (`./model.sdd`) : un rejeu après
//! crash n'exécute pas un second run (Restate répond `PreviouslyAccepted`, DSD `DEC-2`).

use async_trait::async_trait;
use sea_orm::ActiveValue::Set;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::Order;
use sea_orm::QueryFilter;
use sea_orm::QueryOrder;
use sea_orm::entity::prelude::DateTimeUtc;

use super::config::TriggersConfig;
use super::config::current;
use super::entity;
use super::error::TriggersError;
use super::firing;
use super::launcher::LaunchError;
use super::launcher::LaunchRequest;
use super::launcher::LaunchTrigger;
use super::model::event_run_key;
use super::model::event_vars;
use crate::events::config::EventsConfig;
use crate::events::dispatch::Delivery;
use crate::events::dispatch::EventConsumer;
use crate::events::entity::Model as Event;
use crate::users::user;
use crate::workflow::client::trigger_run_keyed;
use crate::workflow::client::workflow_name_or_none;
use crate::workflow::definition;

/// Message fixe rendu quand la configuration n'est pas posée : la remise sera retentée
/// (`./consumer.sdd`, `Exposes` (1)).
const ERREUR_SANS_CONFIGURATION: &str = "triggers not configured";

/// Message fixe rendu quand au moins un lancement retentable a échoué — jamais le corps d'une
/// réponse Restate ni la charge utile de l'événement (`./consumer.sdd`, `Exposes` (4)).
const ERREUR_LANCEMENT: &str = "trigger run dispatch failed";

/// Message fixe rendu quand la lecture de l'audience échoue (`./consumer.sdd`, `Exposes` (1b),
/// case 21) : la remise sera retentée, sans que le `DbErr` nu ni la charge utile transitent.
const ERREUR_AUDIENCE: &str = "trigger audience query failed";

/// Cadence appliquée aux liaisons sur `workflow.run.finished`, en secondes (`./consumer.sdd`,
/// `Exposes` (5), DSD `miryad-core/triggers` `FR-8`) : deux tirs d'une même liaison à moins de
/// dix secondes l'un de l'autre sont fusionnés en un report.
pub(crate) const CADENCE_SECS: i64 = 10;

/// L'issue du tir d'une liaison : exécuté (lancé, rejeu, ou déjà servi), cassé (définitif —
/// journalisé, ne fait pas échouer la remise), retentable (Restate injoignable/rejeté, `DbErr`),
/// ou reporté par la cadence jusqu'à l'échéance portée (`./consumer.sdd`, `Exposes` (5)).
enum Tirage {
    Fait,
    Casse,
    Retentable,
    Reporte(chrono::DateTime<chrono::Utc>),
}

/// Le consommateur `triggers` du journal (`./consumer.sdd`, `Exposes`) : sans état propre — la
/// configuration et la base viennent de l'appel.
#[derive(Default)]
pub struct TriggersConsumer;

impl TriggersConsumer {
    /// Construit le consommateur ; `name()` est `"triggers"`, à enregistrer dans les
    /// consommateurs de la configuration `../events/config.rs`.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl EventConsumer for TriggersConsumer {
    fn name(&self) -> &'static str {
        "triggers"
    }

    /// `Exposes` (1) : sans configuration `triggers` posée, `Err` à message fixe — la remise
    /// sera retentée. Sinon, [`lancer_pour_evenement`] sous les configurations posées (la
    /// configuration d'`events` arrive en paramètre de la couture, la cellule du processus
    /// n'étant lue qu'ici) : succès → [`Delivery::Done`] (`../events/dispatch.sdd`, amendement
    /// 2026-11-26), cadence écoulée de peu → [`Delivery::Deferred`], échec retentable → `Err` à
    /// message fixe.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<Delivery, String> {
        let Ok(config) = current() else {
            return Err(ERREUR_SANS_CONFIGURATION.to_string());
        };
        lancer_pour_evenement(db, config, crate::events::config::current().ok(), event).await
    }
}

/// Le corps de `handle`, configurations en paramètre (couture interne, même patron que
/// `tick_a_l_abri` de `/src/workflow/periodic.rs`) : `handle` n'est que la lecture des cellules
/// suivi de cet appel — les `Scenario` avec configuration posée s'exercent ici, chaque cellule du
/// processus de test ne pouvant être posée qu'une fois.
///
/// `Exposes` (1b)(2)(3)(4)(5) : calculer **une fois** l'audience de l'événement (`audience_of`
/// sous la configuration d'`events` passée en paramètre ; `None` vaut « aucune règle déclarée »,
/// donc audience vide) — vide : `Ok(Done)` sans lecture de liaison ; `DbErr` : `Err` à message
/// fixe. Lire sinon les liaisons `event` `enabled` du type de l'événement, `ORDER BY id`, filtrées
/// SUR l'audience (`owner_id` membre), puis **toutes** les servir — une liaison en échec ne prive
/// jamais les autres. Pour `workflow.run.finished` seulement, la cadence de [`CADENCE_SECS`]
/// s'applique avant chaque tir ([`servir_liaison`]). Rendu, par ordre de priorité : `Deferred` à
/// la plus proche échéance si au moins une liaison est reportée ; `Err` à message fixe si au
/// moins une a échoué de façon retentable ; `Ok(Done)` sinon. Les échecs **permanents** (`010`,
/// `011`) sont journalisés et ne font pas échouer la remise.
pub(crate) async fn lancer_pour_evenement(
    db: &DatabaseConnection,
    config: &TriggersConfig,
    events: Option<&EventsConfig>,
    event: &Event,
) -> Result<Delivery, String> {
    // `Exposes` (1b) : l'audience est calculée UNE fois, avant toute lecture de liaison.
    let audience = match events {
        Some(configuration) => match crate::events::audience::audience_of(configuration, db, event).await {
            Ok(membres) => membres,
            Err(err) => {
                tracing::error!(event_id = event.id, %err, "event audience query failed");
                return Err(ERREUR_AUDIENCE.to_string());
            }
        },
        // Pas de configuration d'`events` : aucune règle déclarée, donc personne pour audience.
        None => Vec::new(),
    };
    if audience.is_empty() {
        return Ok(Delivery::Done);
    }
    let cadence = event.kind == crate::events::run_finished::RUN_FINISHED_KIND;
    let liaisons = match entity::Entity::find()
        .filter(entity::Column::SourceKind.eq("event"))
        .filter(entity::Column::Enabled.eq(true))
        .filter(entity::Column::EventKind.eq(event.kind.as_str()))
        .order_by(entity::Column::Id, Order::Asc)
        .all(db)
        .await
    {
        Ok(liaisons) => liaisons,
        Err(err) => {
            tracing::error!(event_id = event.id, %err, "trigger bindings query failed");
            return Err(ERREUR_LANCEMENT.to_string());
        }
    };
    let mut retentable = false;
    let mut report: Option<chrono::DateTime<chrono::Utc>> = None;
    for liaison in liaisons {
        // Re-filtre défensif, identique au `WHERE` ci-dessus : une ligne rendue hors filtre
        // (base contournée, concurrence entre l'émission et la remise) ne tire pas.
        if liaison.source_kind != "event"
            || !liaison.enabled
            || liaison.event_kind.as_deref() != Some(event.kind.as_str())
        {
            continue;
        }
        if liaison
            .scope_prefix
            .as_deref()
            .is_some_and(|prefixe| !crate::events::model::scope_covers(prefixe, &event.scope))
        {
            continue;
        }
        // `Exposes` (1b) : seules les liaisons dont le propriétaire est dans l'audience sont
        // candidates — filtre en mémoire, comme le re-filtre défensif ratifié du `WHERE`.
        if !audience.contains(&liaison.owner_id) {
            continue;
        }
        match servir_liaison(db, config, &liaison, event, cadence).await {
            Tirage::Fait | Tirage::Casse => {}
            Tirage::Retentable => retentable = true,
            Tirage::Reporte(echeance) => match report {
                Some(deja) if deja <= echeance => {}
                _ => report = Some(echeance),
            },
        }
    }
    // `Exposes` (4) : un report prime sur un échec retentable — les échecs seront rejoués avec
    // lui, sans essai compté.
    if let Some(until) = report {
        return Ok(Delivery::Deferred { until });
    }
    if retentable {
        return Err(ERREUR_LANCEMENT.to_string());
    }
    Ok(Delivery::Done)
}

/// La décision de cadence, pure (`./consumer.sdd`, `Exposes`, arbitré 2026-11-27) : l'échéance
/// `fired_at + CADENCE_SECS` si elle est **strictement postérieure** à `now`, `None` sinon — la
/// comparaison porte sur les instants complets, jamais sur des secondes entières tronquées : un
/// tir à `t.999` reste caduc jusqu'à `t + 10.999`, pas seulement jusqu'à `t + 10.000`. Une
/// addition en dépassement d'intervalle (`checked_add_signed`) rend `None` : plus loin que la
/// fin des instants, il n'y a rien à reporter.
pub(crate) fn echeance_cadence(fired_at: DateTimeUtc, now: DateTimeUtc) -> Option<DateTimeUtc> {
    chrono::TimeDelta::try_seconds(CADENCE_SECS)
        .and_then(|delta| fired_at.checked_add_signed(delta))
        .filter(|echeance| *echeance > now)
}

/// Le service d'une liaison candidate (`Exposes` (5)) : hors cadence, le tir direct ; sous
/// cadence (`workflow.run.finished` seulement), une ligne `./firing.rs` (liaison, événement)
/// existante veut dire « déjà servi » — liaison ignorée ; sinon, [`echeance_cadence`] sur le
/// dernier `fired_at` de la liaison peut la reporter à `fired_at + CADENCE_SECS` ; sinon tirer,
/// et au succès (accepté ou rejoué) insérer la ligne de tir. Les autres types ne lisent ni
/// n'écrivent cette table.
async fn servir_liaison(
    db: &DatabaseConnection,
    config: &TriggersConfig,
    liaison: &entity::Model,
    event: &Event,
    cadence: bool,
) -> Tirage {
    if !cadence {
        return tirer_liaison(db, config, liaison, event).await;
    }
    match firing::Entity::find_by_id((liaison.id, event.id)).one(db).await {
        Ok(Some(_)) => return Tirage::Fait,
        Ok(None) => {}
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger firing query failed");
            return Tirage::Retentable;
        }
    }
    match firing::Entity::find()
        .filter(firing::Column::BindingId.eq(liaison.id))
        .order_by_desc(firing::Column::FiredAt)
        .one(db)
        .await
    {
        Ok(Some(dernier_tir)) => {
            if let Some(echeance) = echeance_cadence(dernier_tir.fired_at, chrono::Utc::now()) {
                return Tirage::Reporte(echeance);
            }
        }
        Ok(None) => {}
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger firing query failed");
            return Tirage::Retentable;
        }
    }
    let tirage = tirer_liaison(db, config, liaison, event).await;
    if matches!(tirage, Tirage::Fait) {
        let ligne = firing::ActiveModel {
            binding_id: Set(liaison.id),
            event_id: Set(event.id),
            fired_at: Set(chrono::Utc::now()),
        };
        if let Err(err) = firing::Entity::insert(ligne).exec(db).await {
            // Le run est lancé ; rendre retentable fera rejouer la remise, la clé déterministe
            // neutralisera le second envoi (`PreviouslyAccepted`) et l'insertion sera reprise.
            tracing::error!(binding = liaison.id, %err, "trigger firing insert failed");
            return Tirage::Retentable;
        }
    }
    tirage
}

/// Le tir d'une liaison (`Exposes` (3)) : sujet du propriétaire (`011` si le compte a disparu),
/// définition **du propriétaire** (`010` si absente ou illisible), variables et clé déterministes,
/// puis `trigger_run_keyed` sous le `subject` du propriétaire — un `already_accepted` est un
/// succès (rejeu). Quand un lanceur est posé sur la configuration (amendement #145), c'est
/// `launcher.launch` qui est appelé **à la place** de `trigger_run_keyed` ; sans lanceur, le
/// chemin Restate direct est inchangé. Jamais deux écritures, jamais l'attente d'un run.
async fn tirer_liaison(
    db: &DatabaseConnection,
    config: &TriggersConfig,
    liaison: &entity::Model,
    event: &Event,
) -> Tirage {
    let proprietaire = match user::Entity::find_by_id(liaison.owner_id).one(db).await {
        Ok(Some(utilisateur)) => utilisateur,
        Ok(None) => {
            tracing::error!(
                binding = liaison.id,
                code = TriggersError::UnknownOwner.code(),
                "trigger binding owner has no user account"
            );
            return Tirage::Casse;
        }
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger binding owner query failed");
            return Tirage::Retentable;
        }
    };
    let definition_lue = match definition::Entity::find()
        .filter(definition::Column::Name.eq(liaison.workflow_name.as_str()))
        .filter(definition::Column::OwnerId.eq(proprietaire.id))
        .one(db)
        .await
    {
        Ok(Some(definition)) => definition,
        Ok(None) => {
            tracing::error!(
                binding = liaison.id,
                code = TriggersError::DefinitionUnavailable.code(),
                "trigger binding workflow definition is unavailable"
            );
            return Tirage::Casse;
        }
        Err(err) if super::schedule::definition_illisible(&err) => {
            // Définition illisible : échec **permanent** (`010`) — rejouer ne lira rien de mieux
            // (`./consumer.sdd`, `Exposes` (3)(4) ; classification de `./schedule.rs`).
            tracing::error!(
                binding = liaison.id,
                code = TriggersError::DefinitionUnavailable.code(),
                "trigger binding workflow definition is unreadable"
            );
            return Tirage::Casse;
        }
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger binding definition query failed");
            return Tirage::Retentable;
        }
    };
    let vars = event_vars(&liaison.vars, event);
    let cle = event_run_key(liaison.id, event.id);
    // Amendement #145 : un lanceur posé sur la configuration est appelé **à la place** de
    // `trigger_run_keyed` pour cette liaison de données ; sans lanceur, le chemin Restate
    // direct est inchangé. Le texte d'une `LaunchError` n'est jamais journalisé ni rendu :
    // seuls le code `012` (échec local de lancement, ./error.sdd) et l'identifiant de la
    // liaison sont tracés.
    if let Some(lanceur) = config.launcher() {
        return match lanceur
            .launch(LaunchRequest {
                binding_id: i64::from(liaison.id),
                binding_name: &liaison.name,
                owner_subject: &proprietaire.subject,
                definition: &definition_lue.steps,
                vars: &vars,
                trigger: LaunchTrigger::Event(event),
                run_key: &cle,
                workflow_name: workflow_name_or_none(&liaison.workflow_name),
            })
            .await
        {
            // `Ok` : issue neuve ou `already_accepted` — dans les deux cas, succès.
            Ok(_) => Tirage::Fait,
            Err(err) => {
                tracing::error!(
                    binding = liaison.id,
                    code = TriggersError::Internal.code(),
                    "trigger run launch failed"
                );
                match err {
                    // `Retryable` : la remise sera rejouée ; `Permanent` : liaison cassée,
                    // journalisée, la remise réussit (`./consumer.sdd`, amendement #145).
                    LaunchError::Retryable(_) => Tirage::Retentable,
                    LaunchError::Permanent(_) => Tirage::Casse,
                }
            }
        };
    }
    match trigger_run_keyed(
        config.workflow(),
        config.http(),
        &definition_lue.steps,
        &vars,
        Some(proprietaire.subject.as_str()),
        &cle,
        // Liaison de données (lot correctif C1, case 17) : le nom de sa définition, filtré par la
        // grammaire ; jamais lu par un step, seulement la portée de l'événement de fin de run.
        workflow_name_or_none(&liaison.workflow_name),
    )
    .await
    {
        // `Ok` : première émission ou rejeu (`already_accepted`) — dans les deux cas, succès.
        Ok(_) => Tirage::Fait,
        Err(err) => {
            // Jamais le `Display` de l'erreur : `RestateRejected` porte le corps de la réponse,
            // que le `Must` de ./consumer.sdd interdit de journaliser. Code et liaison seulement ;
            // le code vient de `code_du_tirage` de ./schedule.rs (case N0, arbitré 2026-11-27) :
            // `009` pour un échec Restate, `012` pour tout autre échec local. Le classement
            // retentable ne change pas — `Err` à message fixe rend la remise rejouable.
            tracing::error!(
                binding = liaison.id,
                code = super::schedule::code_du_tirage(&err),
                "trigger run launch failed"
            );
            Tirage::Retentable
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ERREUR_LANCEMENT;
    use super::ERREUR_SANS_CONFIGURATION;
    use super::TriggersConsumer;
    use super::echeance_cadence;
    use super::lancer_pour_evenement;
    use crate::events::dispatch::Delivery;
    use crate::events::dispatch::EventConsumer;
    use crate::triggers::config::TriggersConfig;
    use crate::triggers::entity;
    use crate::triggers::launcher::LaunchError;
    use crate::triggers::launcher::LaunchOutcome;
    use crate::triggers::launcher::LaunchRequest;
    use crate::triggers::launcher::LaunchTrigger;
    use crate::triggers::launcher::RunLauncher;
    use crate::triggers::model::event_run_key;
    use crate::triggers::model::event_vars;
    use crate::users::user;
    use crate::workflow::client::RunHandle;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::definition;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::definition::OnFailure;
    use crate::workflow::definition::StepDefinition;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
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
    // `MockDatabase` (backend `Postgres` — `triggers` porte `db`, seul le graphe PostgreSQL
    // compte) à file de jeux de résultats : liaisons d'abord, puis par liaison tirée l'utilisateur
    // et la définition. Le `WHERE` n'étant pas appliqué par le mock, le re-filtre défensif de
    // ./consumer.rs est ce qui trie les lignes — le journal d'énoncés prouve en plus le filtre en
    // SQL. L'ingress Restate est un stub HTTP de purs threads (patron de
    // `crate::workflow::client::tests`) avec file de réponses programmées.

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

    /// Liaison `event` de fixture, `enabled`, sans préfixe de portée.
    fn liaison(id: i32, event_kind: &str, owner_id: i32) -> entity::Model {
        entity::Model {
            id,
            owner_id,
            name: format!("liaison-{id}"),
            enabled: true,
            source_kind: "event".to_string(),
            interval_secs: None,
            event_kind: Some(event_kind.to_string()),
            scope_prefix: None,
            workflow_name: "rapport".to_string(),
            vars: json!({}),
            created_at: instant_fixe(),
            updated_at: instant_fixe(),
        }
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

    fn evenement(id: i64, kind: &str, scope: &str, payload: serde_json::Value) -> crate::events::Event {
        crate::events::Event {
            id,
            kind: kind.to_string(),
            scope: scope.to_string(),
            payload,
            created_at: instant_fixe(),
            dedup_key: None,
        }
    }

    /// Règle d'audience factice rendant toujours la même liste, sans lire la base — patron de
    /// `crate::events::audience::tests`. La cellule d'`events` du processus de test n'étant
    /// jamais posée, c'est la couture paramétrée (`Exposes`, case 21) qui apporte cette
    /// configuration à `audience_of`.
    struct RegleFixe(Vec<i32>);

    #[async_trait::async_trait]
    impl crate::events::audience::Audience for RegleFixe {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            _event: &crate::events::Event,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Ok(self.0.clone())
        }
    }

    /// Règle d'audience toujours en échec — le cas « `DbErr` de l'audience → `Err` à message
    /// fixe » de l'`Exposes` (1b).
    struct RegleEnErreur;

    #[async_trait::async_trait]
    impl crate::events::audience::Audience for RegleEnErreur {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            _event: &crate::events::Event,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Err(sea_orm::DbErr::Custom("règle d'audience en échec".to_string()))
        }
    }

    /// Configuration d'`events` déclarant `kind` avec une règle rendant `audience`, la cellule
    /// du processus restant vierge (la couture la reçoit en paramètre).
    fn config_events_avec_audience(kind: &str, audience: Vec<i32>) -> crate::events::EventsConfig {
        let mut kinds = crate::events::EventKinds::default();
        kinds
            .register_with_audience(
                kind,
                "…",
                Arc::new(RegleFixe(audience)) as Arc<dyn crate::events::audience::Audience>,
            )
            .expect("le type de test est dans la grammaire de ./../events/model.sdd");
        crate::events::EventsConfig::new(kinds)
    }

    /// Ligne de `miryad_trigger_firings` de fixture (./firing.rs, case 20).
    fn tir(
        binding_id: i32,
        event_id: i64,
        fired_at: chrono::DateTime<chrono::Utc>,
    ) -> crate::triggers::firing::Model {
        crate::triggers::firing::Model {
            binding_id,
            event_id,
            fired_at,
        }
    }

    /// Jeu de base : liaison `3` d'`ana` (`s-ana`) sur `rapport` ; événements de type
    /// `feeds.entry.created`.
    fn db_liaison_ana() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, "feeds.entry.created", 11)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection()
    }

    // ── Stub d'ingress ──

    #[derive(Clone, Debug)]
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

    fn previously_accepted() -> ReponseStub {
        ReponseStub {
            statut: 202,
            corps: "{\"invocationId\":\"inv_test123\",\"status\":\"PreviouslyAccepted\"}".to_string(),
        }
    }

    struct StubIngress {
        url: String,
        requetes: Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
    }

    impl StubIngress {
        /// Démarre un stub répondant `reponses` dans l'ordre, la dernière en boucle ensuite.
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

    /// Lit exactement une requête HTTP (head jusqu'à `\r\n\r\n`, corps selon `content-length`) ;
    /// le corps est parsé comme JSON, vide rendu `Null`. Patron de `crate::workflow::client::tests`.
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

    /// Port libre relâché sitôt observé : toute connexion suivante est refusée — l'« ingress
    /// injoignable » des scénarios (patron de `crate::workflow::periodic::tests`).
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

    fn config_vers(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
    }

    // ── Capture des traces (patron de `tests/events_config.rs`) ──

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

    /// Les énoncés effectivement émis, rendus par `Display` (patron de `tests/events_config.rs`).
    fn enonces(db: DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    // ── Scénarios ──

    /// Scenario « un événement lance le workflow lié sous le subject du propriétaire » : une
    /// requête `POST …/DagInterpreter/trg-e3-42/run/send` part avec le `trigger` `s-ana` et des
    /// `vars` portant `event.id = 42`, et le rendu est `Ok`. Le journal d'énoncés porte la
    /// sélection filtrée triée par `id`.
    #[tokio::test]
    async fn scenario_un_evenement_lance_le_workflow_lie_sous_le_subject_du_proprietaire() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = db_liaison_ana();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"})),
        )
        .await;
        assert_eq!(
            rendu,
            Ok(crate::events::dispatch::Delivery::Done),
            "le tir sous le subject du propriétaire réussit"
        );
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 1, "une seule requête : {requetes:?}");
        let Some((methode, uri, corps)) = requetes.first() else {
            panic!("une requête est attendue");
        };
        assert_eq!(methode, "POST", "{methode}");
        assert_eq!(uri, "/DagInterpreter/trg-e3-42/run/send", "{uri}");
        assert_eq!(
            corps.get("trigger"),
            Some(&json!("s-ana")),
            "le trigger est le subject du propriétaire : {corps}"
        );
        assert_eq!(
            corps.pointer("/vars/event/id"),
            Some(&json!(42)),
            "les vars portent event.id = 42 : {corps}"
        );
        let enonces = enonces(db);
        let selection = match enonces.first() {
            Some(enonce) => enonce.clone(),
            None => panic!("la sélection des liaisons est émise : {enonces:?}"),
        };
        assert!(
            selection.contains("source_kind")
                && selection.contains("enabled")
                && selection.contains("event_kind")
                && selection.contains("ORDER BY"),
            "la sélection filtre le type, l'activation et le type d'événement, triée par id : {selection}"
        );
    }

    /// Scenario « un rejeu ne lance pas un second run » : `Accepted` puis
    /// `PreviouslyAccepted` — les deux appels rendent `Ok` et **la même clé** est envoyée : la
    /// détermination de la clé (`./model.sdd`) est la seule protection, l'`invocationId` est
    /// celui retrouvé par Restate (`DEC-2`).
    #[tokio::test]
    async fn scenario_un_rejeu_ne_lance_pas_un_second_run() {
        let stub = StubIngress::spawn(vec![accepted(), previously_accepted()]);
        let config = config_vers(&stub.url);
        let events = config_events_avec_audience("feeds.entry.created", vec![11]);
        let evenement = evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"}));
        lancer_pour_evenement(&db_liaison_ana(), &config, Some(&events), &evenement)
            .await
            .expect("la première émission réussit");
        lancer_pour_evenement(&db_liaison_ana(), &config, Some(&events), &evenement)
            .await
            .expect("un PreviouslyAccepted est un succès : le rejeu ne relance rien");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 2, "deux requêtes envoyées : {uris:?}");
        assert_eq!(
            uris[0], uris[1],
            "la même clé a été envoyée aux deux appels : {uris:?}"
        );
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e3-42")),
            "la clé est celle de (liaison 3, événement 42) : {uris:?}"
        );
    }

    /// Scenario « seules les liaisons correspondantes tirent » : type d'événement différent,
    /// liaison désactivée, préfixe de portée non préfixe de la portée de l'événement, et une qui
    /// correspond — **une seule requête** part, et elle porte la clé de la correspondante.
    #[tokio::test]
    async fn scenario_seules_les_liaisons_correspondantes_tirent() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let mut hors_portee = liaison(3, "feeds.entry.created", 11);
        hors_portee.scope_prefix = Some("nope/".to_string());
        let mut inactive = liaison(2, "feeds.entry.created", 11);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, "workflow.run.completed", 11),
                inactive,
                hors_portee,
                liaison(4, "feeds.entry.created", 11),
            ]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("la liaison correspondante tire malgré les trois autres");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule requête part : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e4-42")),
            "seule la liaison 4 correspond : {uris:?}"
        );
    }

    /// Scenario « le filtre de portée ne déborde pas sur un nom voisin » (case S1, arbitré
    /// 2026-11-27) : une liaison de `scope_prefix` `feeds/1` — un événement de portée
    /// `feeds/12` (nom voisin, segment non aligné) ne la déclenche pas ; un événement de
    /// portée `feeds/1` la déclenche. Le filtre est celui de `scope_covers` de
    /// `../events/model.rs`, jamais recopié.
    #[tokio::test]
    async fn scenario_le_filtre_de_portee_ne_deborde_pas_sur_un_nom_voisin() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let config = config_vers(&stub.url);
        let events = config_events_avec_audience("feeds.entry.created", vec![11]);
        let db_avec_prefixe = || {
            let mut avec_prefixe = liaison(3, "feeds.entry.created", 11);
            avec_prefixe.scope_prefix = Some("feeds/1".to_string());
            MockDatabase::new(DbBackend::Postgres)
                .append_query_results(vec![vec![avec_prefixe]])
                .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
                .append_query_results(vec![vec![definition_ligne(5, 11)]])
                .into_connection()
        };
        lancer_pour_evenement(
            &db_avec_prefixe(),
            &config,
            Some(&events),
            &evenement(42, "feeds.entry.created", "feeds/12", json!({})),
        )
        .await
        .expect("un nom voisin ne fait pas échouer la remise");
        assert!(
            stub.requetes().is_empty(),
            "aucune requête pour la portée voisine feeds/12 : {:?}",
            stub.requetes()
        );
        lancer_pour_evenement(
            &db_avec_prefixe(),
            &config,
            Some(&events),
            &evenement(43, "feeds.entry.created", "feeds/1", json!({})),
        )
        .await
        .expect("la portée couverte tire");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule requête, pour feeds/1 : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e3-43")),
            "c'est la liaison 3 qui tire pour l'événement 43 : {uris:?}"
        );
    }

    /// Scenario « une liaison cassée ne bloque pas les autres » : la première vise une
    /// définition disparue (`010` journalisé), la seconde est lancée, et le rendu est `Ok` —
    /// l'échec permanent ne fait pas échouer la remise.
    #[tokio::test]
    async fn scenario_une_liaison_cassee_ne_bloque_pas_les_autres() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, "feeds.entry.created", 11),
                liaison(2, "feeds.entry.created", 11),
            ]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![Vec::<definition::Model>::new()])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("une liaison cassée ne fait pas échouer la remise");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule liaison est lancée : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e2-42")),
            "la seconde liaison est lancée : {uris:?}"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-010")
                    && ligne.contains("binding=1")),
            "la liaison 1 est journalisée en 010 : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « une définition illisible est une liaison cassée » (case C2-2) : deux liaisons
    /// correspondantes, la lecture de définition de la première rendant successivement
    /// `DbErr::Type`, `DbErr::Json`, `DbErr::TryIntoErr` — à chaque fois la seconde est lancée,
    /// la première est journalisée (`010`) et le rendu est `Ok(Done)` : une définition illisible
    /// est un échec permanent — la classification est celle de `./schedule.rs`
    /// (`definition_illisible`), réutilisée.
    #[tokio::test]
    async fn scenario_une_definition_illisible_est_une_liaison_cassee() {
        let stub = StubIngress::spawn(vec![accepted(), accepted()]);
        for (i, panne) in [
            sea_orm::DbErr::Type("colonne steps de type inattendu".to_string()),
            sea_orm::DbErr::Json("steps : JSON illisible".to_string()),
            sea_orm::DbErr::TryIntoErr {
                from: "serde_json::Value",
                into: "DagSteps",
                source: Arc::new(std::io::Error::other("steps : conversion impossible")),
            },
        ]
        .into_iter()
        .enumerate()
        {
            let db = MockDatabase::new(DbBackend::Postgres)
                .append_query_results(vec![vec![
                    liaison(1, "feeds.entry.created", 11),
                    liaison(2, "feeds.entry.created", 11),
                ]])
                .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
                .append_query_errors(vec![panne])
                .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
                .append_query_results(vec![vec![definition_ligne(5, 11)]])
                .into_connection();
            let (_garde, traces) = capturer_traces();
            let rendu = lancer_pour_evenement(
                &db,
                &config_vers(&stub.url),
                Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
                &evenement(42, "feeds.entry.created", "feed/1", json!({})),
            )
            .await;
            assert_eq!(
                rendu,
                Ok(Delivery::Done),
                "cas {i} : une définition illisible est un échec permanent, la remise réussit"
            );
            let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
            assert_eq!(
                uris.len(),
                i + 1,
                "cas {i} : une seule requête de plus part : {uris:?}"
            );
            assert!(
                uris.last().is_some_and(|uri| uri.contains("trg-e2-42")),
                "cas {i} : seule la seconde liaison est lancée : {uris:?}"
            );
            assert!(
                traces
                    .lignes()
                    .iter()
                    .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                        && ligne.contains("MRD-TRIGGERS-010")
                        && ligne.contains("binding=1")),
                "cas {i} : la liaison 1 est journalisée en 010 : {:?}",
                traces.lignes()
            );
        }
    }

    /// Scenario « une panne à la lecture de la définition fait réessayer » (case C2-2) : un
    /// `DbErr` de connexion (non imputable au décodage) est retentable — `Err` à message fixe,
    /// aucun run lancé.
    #[tokio::test]
    async fn scenario_une_panne_a_la_lecture_de_la_definition_fait_reessayer() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, "feeds.entry.created", 11)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_errors(vec![sea_orm::DbErr::Query(sea_orm::RuntimeErr::Internal(
                "connexion à la base perdue".to_string(),
            ))])
            .into_connection();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "un `DbErr` de connexion est retentable : la remise sera rejouée"
        );
        assert!(
            stub.requetes().is_empty(),
            "aucun run n'est lancé : {:?}",
            stub.requetes()
        );
    }

    /// Scenario « Restate injoignable fait réessayer la remise » : l'ingress est un port refusé —
    /// le rendu est l'`Err` à message fixe, nu, sans rien d'une réponse Restate.
    #[tokio::test]
    async fn scenario_restate_injoignable_fait_reessayer_la_remise() {
        let db = db_liaison_ana();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&port_firme()),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "l'échec de lancement rend le message fixe pour que le dispatcher retente"
        );
    }

    /// Scenario « la charge utile ne fuit pas » : un événement dont la charge utile et le corps
    /// de la réponse Restate portent des marques — ni le journal ni l'erreur rendue ne les
    /// contiennent.
    #[tokio::test]
    async fn scenario_la_charge_utile_ne_fuit_pas() {
        let stub = StubIngress::spawn(vec![ReponseStub {
            statut: 500,
            corps: "{\"detail\":\"corps-restate\"}".to_string(),
        }]);
        let db = db_liaison_ana();
        let (_garde, traces) = capturer_traces();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"token": "secret"})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "message fixe rendu"
        );
        for (_, ligne) in traces.lignes() {
            assert!(
                !ligne.contains("secret") && !ligne.contains("corps-restate"),
                "aucune trace ne porte la charge utile ni le corps Restate : {ligne}"
            );
        }
    }

    /// Scenario « un propriétaire sans compte est une liaison cassée » : plus de ligne
    /// `miryad_users` — `011` est journalisé, aucun run n'est lancé et le rendu est `Ok`.
    #[tokio::test]
    async fn scenario_un_proprietaire_sans_compte_est_une_liaison_cassee() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, "feeds.entry.created", 11)]])
            .append_query_results(vec![Vec::<user::Model>::new()])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("une liaison sans compte est un échec permanent, pas une remise en échec");
        assert!(stub.requetes().is_empty(), "aucun run n'est lancé");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-011")),
            "le compte disparu est journalisé en 011 : {:?}",
            traces.lignes()
        );
    }

    /// `Exposes` (1) sur la surface publique réelle : sans pose de cellule — ce processus de
    /// test n'en pose jamais — `handle` rend le message fixe « triggers not configured » et le
    /// nom du consommateur est `"triggers"`.
    #[tokio::test]
    async fn handle_sans_configuration_rend_le_message_fixe() {
        let consommateur = TriggersConsumer::new();
        assert_eq!(
            consommateur.name(),
            "triggers",
            "le nom de remise est \"triggers\""
        );
        let db = db_liaison_ana();
        let rendu = consommateur
            .handle(&db, &evenement(42, "feeds.entry.created", "feed/1", json!({})))
            .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_SANS_CONFIGURATION),
            "la cellule vierge de ce processus rend le message fixe de la spec"
        );
    }

    /// Scenario « hors de l'audience, une liaison ne tire pas » (case 21) : deux liaisons du
    /// même type, d'`ana` et de `ben`, une audience réduite à `ana` — un seul run part, pour la
    /// liaison d'`ana` ; sur un type sans règle, audience vide — **aucune lecture de liaison**
    /// et aucun run. Les deux rendent `Ok(Done)`.
    #[tokio::test]
    async fn scenario_hors_de_laudience_une_liaison_ne_tire_pas() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, "feeds.entry.created", 11),
                liaison(2, "feeds.entry.created", 12),
            ]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "le type avec audience rend `Done`");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "la liaison de `ben` ne tire pas : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e1-42")),
            "seule la liaison d'`ana` (1) est lancée : {uris:?}"
        );
        // Le type sans règle : audience vide,Ok(Done) sans même lire les liaisons.
        let db_vierge = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendu = lancer_pour_evenement(
            &db_vierge,
            &config_vers(&stub.url),
            Some(&crate::events::EventsConfig::new(
                crate::events::EventKinds::default(),
            )),
            &evenement(43, "zeta.sans.regle", "feed/1", json!({})),
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "le type sans règle rend `Done`");
        assert!(
            db_vierge.into_transaction_log().is_empty(),
            "audience vide : aucune lecture de liaison"
        );
        assert_eq!(stub.requetes().len(), 1, "aucun run de plus n'est lancé");
    }

    /// Scenario « la fin de run est cadencée sans rien perdre » (case 21) : une liaison sur
    /// `workflow.run.finished` qui a tiré il y a 3 s rend `Deferred` à `fired_at + 10 s` sans
    /// requête ; rappelée une fois la cadence écoulée — le « 8 s plus tard » est simulé par une
    /// ligne de tir dont le `fired_at` a vieilli de 11 s, faute d'horloge injectable — elle tire
    /// et insère sa ligne de tir, et rend `Ok(Done)`.
    #[tokio::test]
    async fn scenario_la_fin_de_run_est_cadencee_sans_rien_perdre() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let config = config_vers(&stub.url);
        let events = config_events_avec_audience(crate::events::RUN_FINISHED_KIND, vec![11]);
        let evenement = evenement(42, crate::events::RUN_FINISHED_KIND, "run/1", json!({}));
        // Premier appel : la liaison a tiré pour l'événement 41 il y a 3 s — report à fired_at + 10 s.
        let fired_at = chrono::Utc::now() - chrono::TimeDelta::try_seconds(3).expect("3 s");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, crate::events::RUN_FINISHED_KIND, 11)]])
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![vec![tir(3, 41, fired_at)]])
            .into_connection();
        let rendu = lancer_pour_evenement(&db, &config, Some(&events), &evenement).await;
        let attendu = fired_at + chrono::TimeDelta::try_seconds(10).expect("10 s");
        assert_eq!(
            rendu,
            Ok(Delivery::Deferred { until: attendu }),
            "reporté à la plus proche échéance de cadence : {rendu:?}"
        );
        assert!(stub.requetes().is_empty(), "aucune requête pendant le report");
        // Second appel « 8 s plus tard » : la dernière ligne de tir a 11 s, cadence écoulée —
        // la liaison tire et insère sa ligne pour cet événement.
        let aged = chrono::Utc::now() - chrono::TimeDelta::try_seconds(11).expect("11 s");
        // L'`INSERT` de Postgres part avec `RETURNING` : sa ligne est rendue par la file des
        // jeux de résultats, comme dans les tests de `../events/run_finished.rs`.
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, crate::events::RUN_FINISHED_KIND, 11)]])
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![vec![tir(3, 41, aged)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .append_query_results(vec![vec![tir(3, 42, chrono::Utc::now())]])
            .into_connection();
        let rendu = lancer_pour_evenement(&db, &config, Some(&events), &evenement).await;
        assert_eq!(rendu, Ok(Delivery::Done), "la cadence écoulée, la liaison tire");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "un seul run part : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e3-42")),
            "la clé est celle de (liaison 3, événement 42) : {uris:?}"
        );
        let enonces = enonces(db);
        assert!(
            enonces
                .iter()
                .any(|e| e.contains("miryad_trigger_firings") && e.contains("INSERT")),
            "la ligne de tir est insérée au succès : {enonces:?}"
        );
    }

    /// Scenario « une remise reprise ne consomme pas deux fois la cadence » (case 21) : deux
    /// liaisons correspondantes dont une a déjà sa ligne de tir pour cet événement — seule
    /// l'autre est tirée, et la cadence de la première n'est pas entamée.
    #[tokio::test]
    async fn scenario_une_remise_reprise_ne_consume_pas_deux_fois_la_cadence() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, crate::events::RUN_FINISHED_KIND, 11),
                liaison(2, crate::events::RUN_FINISHED_KIND, 11),
            ]])
            .append_query_results(vec![vec![tir(1, 42, chrono::Utc::now())]])
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .append_query_results(vec![vec![tir(2, 42, chrono::Utc::now())]])
            .into_connection();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience(
                crate::events::RUN_FINISHED_KIND,
                vec![11],
            )),
            &evenement(42, crate::events::RUN_FINISHED_KIND, "run/1", json!({})),
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "la remise reprise rend `Done`");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule liaison est tirée : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e2-42")),
            "la liaison 1, déjà servie pour cet événement, est ignorée : {uris:?}"
        );
    }

    /// Scenario « la cadence compare des instants » (case C2-3) : un tir à 12:00:00.999 —
    /// `echeance_cadence` appelée à 12:00:10.000 rend `Some(12:00:10.999)`, l'échéance
    /// `fired_at + CADENCE_SECS` étant **strictement postérieure** à l'instant courant ; appelée à
    /// 12:00:10.999 elle rend `None` — l'échéance n'est plus que contemporaine, la cadence est
    /// écoulée. La comparaison porte sur les instants complets, jamais sur des secondes entières
    /// tronquées (`./consumer.sdd`, `Exposes`).
    #[test]
    fn scenario_la_cadence_compare_des_instants() {
        // Minuit de fixture (`instant_fixe`) à midi : 12:00:00 pile, auquel on ajoute les
        // millisecondes du Scenario — le tir est à 12:00:00.999.
        let midi = 1_763_942_400 + 43_200;
        let tir =
            chrono::DateTime::from_timestamp(midi, 999_000_000).expect("12:00:00.999 est un instant valide");
        let echeance = chrono::TimeDelta::try_seconds(10).expect("10 s");
        let a_dix_segondes_nettes =
            chrono::DateTime::from_timestamp(midi + 10, 0).expect("12:00:10.000 est un instant valide");
        let a_dix_segondes_et_999 = chrono::DateTime::from_timestamp(midi + 10, 999_000_000)
            .expect("12:00:10.999 est un instant valide");
        assert_eq!(
            echeance_cadence(tir, a_dix_segondes_nettes),
            Some(tir + echeance),
            "à 12:00:10.000 l'échéance 12:00:10.999 est strictement postérieure : report"
        );
        assert_eq!(
            echeance_cadence(tir, a_dix_segondes_et_999),
            None,
            "à 12:00:10.999 l'échéance n'est plus que contemporaine : la cadence est écoulée"
        );
    }

    /// Scenario « un report prime sur un échec retentable » (case C2-7) : un événement
    /// `workflow.run.finished`, une liaison cadencée (1) dont le dernier tir a 3 s — reportée à
    /// `fired_at + CADENCE_SECS` — et une liaison libre (2) dont le lancement échoue de façon
    /// retentable (ingress rejeté par une réponse 500). Le rendu est `Ok(Deferred)` à l'échéance
    /// de la liaison cadencée, **jamais** `Err` : le report prime sur l'échec retentable, qui sera
    /// rejoué avec lui sans essai compté (`./consumer.sdd`, `Exposes` (4)). L'échec de la liaison 2
    /// est réel : sa requête est bien partie vers l'ingress (clé `trg-e2-42` au journal du stub).
    #[tokio::test]
    async fn scenario_un_report_prime_sur_un_echec_retentable() {
        let stub = StubIngress::spawn(vec![ReponseStub {
            statut: 500,
            corps: "{\"detail\":\"ingress en échec\"}".to_string(),
        }]);
        let fired_at = chrono::Utc::now() - chrono::TimeDelta::try_seconds(3).expect("3 s");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, crate::events::RUN_FINISHED_KIND, 11),
                liaison(2, crate::events::RUN_FINISHED_KIND, 11),
            ]])
            // Liaison 1 : pas de ligne pour l'événement 42, dernier tir (événement 41) à −3 s.
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![vec![tir(1, 41, fired_at)]])
            // Liaison 1 reportée : aucune autre lecture. Liaison 2 : aucune ligne de tir, tir direct.
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![Vec::<crate::triggers::firing::Model>::new()])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience(
                crate::events::RUN_FINISHED_KIND,
                vec![11],
            )),
            &evenement(42, crate::events::RUN_FINISHED_KIND, "run/1", json!({})),
        )
        .await;
        let attendu = fired_at + chrono::TimeDelta::try_seconds(super::CADENCE_SECS).expect("CADENCE_SECS");
        assert!(
            rendu.is_ok(),
            "le report prime sur l'échec retentable, jamais `Err` : {rendu:?}"
        );
        assert_eq!(
            rendu,
            Ok(Delivery::Deferred { until: attendu }),
            "reporté à l'échéance de la liaison cadencée (fired_at + CADENCE_SECS) : {rendu:?}"
        );
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(
            uris.len(),
            1,
            "une seule tentative de lancement, celle de la liaison libre : {uris:?}"
        );
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e2-42")),
            "la liaison libre a bien tenté son tir, l'échec est réel : {uris:?}"
        );
    }

    /// Scenario « un échec local de lancement reste retentable et se journalise 012 » (case N0) :
    /// une liaison correspondante et un ingress qui répond `202` au corps **illisible** —
    /// `WorkflowError::Serialization`, échec local sans réponse de refus Restate. Le classement ne
    /// change pas (arbitré 2026-11-27) : la remise est retentable, `Err` à message fixe ; seule la
    /// trace change — le code est rendu par `code_du_tirage` de `./schedule.rs` (`012`, `Internal`),
    /// jamais `009` sur cette branche.
    #[tokio::test]
    async fn scenario_un_echec_local_de_lancement_reste_retentable_et_se_journalise_012() {
        let stub = StubIngress::spawn(vec![ReponseStub {
            statut: 202,
            corps: "pas-du-json".to_string(),
        }]);
        let db = db_liaison_ana();
        let (_garde, traces) = capturer_traces();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "échec local : le classement retentable ne change pas, la remise sera rejouée"
        );
        assert_eq!(
            stub.requetes().len(),
            1,
            "une requête est partie avant le décodage : {:?}",
            stub.requetes()
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("binding=3")),
            "l'échec local journalise 012 avec la liaison : {:?}",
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

    /// `Exposes` (1b) — cas hors `Scenario` : un `DbErr` de la règle d'audience rend un `Err` à
    /// message fixe, sans que la base soit lue davantage (la remise sera retentée).
    #[tokio::test]
    async fn une_audience_en_erreur_rend_le_message_fixe() {
        let mut kinds = crate::events::EventKinds::default();
        kinds
            .register_with_audience(
                "feeds.entry.created",
                "…",
                Arc::new(RegleEnErreur) as Arc<dyn crate::events::audience::Audience>,
            )
            .expect("le type de test est valide");
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&port_firme()),
            Some(&crate::events::EventsConfig::new(kinds)),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"token": "secret"})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some("trigger audience query failed"),
            "le.DbErr d'audience rend un message fixe, sans charge utile"
        );
        assert!(
            db.into_transaction_log().is_empty(),
            "la règle en échec n'a rien lu : la sélection des liaisons n'est pas émise"
        );
    }

    // ── Amendement #145 : le lanceur optionnel posé sur la configuration ──

    /// Relevé d'une requête reçue par le lanceur (issue #145) : copies possédées — la
    /// `LaunchRequest` emprunte des données que `tirer_liaison` possède et qui meurent avec
    /// l'appel.
    #[derive(Clone)]
    struct Releve {
        binding_id: i64,
        binding_name: String,
        owner_subject: String,
        run_key: String,
        workflow_name: Option<String>,
        vars: serde_json::Map<String, serde_json::Value>,
        declencheur: Option<(String, i64)>,
        definition: DagSteps,
    }

    /// Lanceur enregistreur (Scenario #145 « un lanceur posé reçoit la requête complète à la
    /// place de l'ingress ») : capture chaque requête reçue et rend toujours une issue neuve.
    struct LanceurEnregistreur(Arc<Mutex<Vec<Releve>>>);

    impl LanceurEnregistreur {
        fn releves(&self) -> Vec<Releve> {
            self.0.lock().expect("journal du lanceur").clone()
        }
    }

    #[async_trait::async_trait]
    impl RunLauncher for LanceurEnregistreur {
        async fn launch(&self, request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError> {
            let declencheur = match &request.trigger {
                LaunchTrigger::Event(evenement) => Some((evenement.kind.clone(), evenement.id)),
                LaunchTrigger::Slot(_) => None,
            };
            self.0.lock().expect("journal du lanceur").push(Releve {
                binding_id: request.binding_id,
                binding_name: request.binding_name.to_string(),
                owner_subject: request.owner_subject.to_string(),
                run_key: request.run_key.to_string(),
                workflow_name: request.workflow_name.map(str::to_string),
                vars: request.vars.clone(),
                declencheur,
                definition: request.definition.clone(),
            });
            Ok(LaunchOutcome::new(
                RunHandle {
                    run_key: request.run_key.to_string(),
                    invocation_id: "invocation-lanceur".to_string(),
                },
                false,
            ))
        }
    }

    /// Lanceur qui rejette chaque tir (Scenario #145 « les erreurs du lanceur se classent comme
    /// celles de l'ingress ») : `rejouable` rend `LaunchError::retryable("x")`, sinon
    /// `LaunchError::permanent("y")` — les deux textes sont des marques qu'**aucune** trace ne
    /// doit porter.
    struct LanceurRejetant {
        rejouable: bool,
    }

    #[async_trait::async_trait]
    impl RunLauncher for LanceurRejetant {
        async fn launch(&self, _request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError> {
            if self.rejouable {
                Err(LaunchError::retryable("x"))
            } else {
                Err(LaunchError::permanent("y"))
            }
        }
    }

    /// Scenario « un lanceur posé reçoit la requête complète à la place de l'ingress » (issue
    /// #145) : une configuration avec un lanceur enregistreur, une liaison d'événement dont la
    /// définition du propriétaire existe, et un ingress factice qui échoue le test s'il est
    /// appelé — le lanceur reçoit la clé déterministe, le `subject` du propriétaire, les
    /// `event_vars`, le déclencheur `Event` et la définition du propriétaire ; l'ingress n'est
    /// jamais appelé et la remise est un succès.
    #[tokio::test]
    async fn scenario_un_lanceur_pose_recoit_la_requete_complete_a_la_place_de_l_ingress() {
        let lanceur = Arc::new(LanceurEnregistreur(Arc::new(Mutex::new(Vec::new()))));
        let lanceur_pose: Arc<dyn RunLauncher> = lanceur.clone();
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = db_liaison_ana();
        let evenement = evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"}));
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url).with_launcher(lanceur_pose),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement,
        )
        .await;
        assert_eq!(
            rendu,
            Ok(Delivery::Done),
            "la remise sous lanceur posé est un succès"
        );
        let releves = lanceur.releves();
        assert_eq!(releves.len(), 1, "le lanceur a reçu exactement une requête");
        let Some(releve) = releves.first() else {
            panic!("le lanceur a reçu une requête");
        };
        assert_eq!(
            releve.run_key,
            event_run_key(3, 42),
            "run_key == event_run_key(liaison.id, event.id)"
        );
        assert_eq!(releve.binding_id, 3, "l'identifiant de la liaison");
        assert_eq!(
            releve.binding_name, "liaison-3",
            "le nom de la liaison de données (doc du champ de ./launcher.rs ; l'entité porte son propre `name`)"
        );
        assert_eq!(releve.owner_subject, "s-ana", "owner_subject du propriétaire");
        assert_eq!(
            releve.vars,
            event_vars(&json!({}), &evenement),
            "vars == event_vars(…)"
        );
        assert_eq!(
            releve.declencheur,
            Some(("feeds.entry.created".to_string(), 42)),
            "trigger == Event(event)"
        );
        assert_eq!(releve.definition, dag_fixture(), "la définition du propriétaire");
        assert_eq!(
            releve.workflow_name.as_deref(),
            Some("rapport"),
            "le nom de workflow filtré, comme vers l'ingress"
        );
        assert!(
            stub.requetes().is_empty(),
            "l'ingress n'est jamais appelé sous lanceur posé : {:?}",
            stub.requetes()
        );
    }

    /// Scenario « les erreurs du lanceur se classent comme celles de l'ingress » (issue #145) :
    /// un lanceur qui rend `LaunchError::retryable("x")`, puis un autre qui rend
    /// `LaunchError::permanent("y")` — la première remise est retentable (`Err` à message
    /// fixe), la seconde est cassée (`Ok(Done)`, `012` journalisé avec la liaison) et **aucune**
    /// trace de niveau `info` ou plus ne porte `x` ni `y`.
    #[tokio::test]
    async fn scenario_les_erreurs_du_lanceur_se_classent_comme_celles_de_l_ingress() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let config = config_vers(&stub.url);
        let events = config_events_avec_audience("feeds.entry.created", vec![11]);
        let evenement = evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"}));
        let (_garde, traces) = capturer_traces();
        let config_rejouable = config
            .clone()
            .with_launcher(Arc::new(LanceurRejetant { rejouable: true }));
        let rendu =
            lancer_pour_evenement(&db_liaison_ana(), &config_rejouable, Some(&events), &evenement).await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "`LaunchError::Retryable` est retentable : la remise sera rejouée"
        );
        let config_definitif = config.with_launcher(Arc::new(LanceurRejetant { rejouable: false }));
        let rendu =
            lancer_pour_evenement(&db_liaison_ana(), &config_definitif, Some(&events), &evenement).await;
        assert_eq!(
            rendu,
            Ok(Delivery::Done),
            "`LaunchError::Permanent` est cassé : la remise réussit"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-012")
                    && ligne.contains("binding=3")),
            "l'échec du lanceur est journalisé 012 avec la liaison : {:?}",
            traces.lignes()
        );
        for (_, ligne) in traces.lignes() {
            assert!(
                !ligne.contains('x') && !ligne.contains('y'),
                "aucune trace ne porte le texte de l'erreur du lanceur : {ligne}"
            );
        }
        assert!(
            stub.requetes().is_empty(),
            "l'ingress n'est jamais appelé sous lanceur posé : {:?}",
            stub.requetes()
        );
    }

    /// Scenario « sans lanceur, l'ingress est appelé comme avant » (issue #145) : une
    /// configuration **sans** lanceur et un ingress factice — l'ingress reçoit un `POST` sur la
    /// clé déterministe, comme avant l'amendement. Verrou de non-régression du chemin direct :
    /// vert d'emblée attendu (le comportement existe déjà), un rouge arrête la case.
    #[tokio::test]
    async fn scenario_sans_lanceur_l_ingress_est_appelle_comme_avant() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = db_liaison_ana();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            Some(&config_events_avec_audience("feeds.entry.created", vec![11])),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"})),
        )
        .await;
        assert_eq!(
            rendu,
            Ok(Delivery::Done),
            "sans lanceur, le chemin Restate direct réussit"
        );
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 1, "une seule requête part : {requetes:?}");
        let Some((methode, uri, corps)) = requetes.first() else {
            panic!("une requête est attendue à l'ingress");
        };
        assert_eq!(methode, "POST", "{methode}");
        assert_eq!(uri, "/DagInterpreter/trg-e3-42/run/send", "{uri}");
        assert_eq!(
            corps.get("trigger"),
            Some(&json!("s-ana")),
            "le trigger est le subject du propriétaire : {corps}"
        );
        assert_eq!(
            corps.pointer("/vars/event/id"),
            Some(&json!(42)),
            "les vars portent event.id = 42 : {corps}"
        );
    }
}
