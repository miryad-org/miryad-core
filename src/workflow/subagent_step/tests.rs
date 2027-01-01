use super::*;

use crate::lymaille::definitions::mcp_server;
use crate::lymaille::host::{HostError, LymailleHost, McpDecision, McpGrant, McpRequest};
#[cfg(feature = "prometheus")]
use crate::lymaille::host_module::HostAccess;
use crate::lymaille::mcp_mount::{DynMcpAuth, DynMcpConnector};
use crate::lymaille::store::test_support::test_db;
use crate::resource::{AccessPolicy, MiryadResource};
use crate::users::membership::sync_group_memberships;
use crate::users::resolve_user;
use ::lymaille::ErrorClass;
use ::lymaille::Memory;
use ::lymaille::MemoryScope;
use ::lymaille::MemoryStore as _;
use ::lymaille::Message;
use ::lymaille::ModelProfile;
use ::lymaille::ProviderLevel;
use ::lymaille::RHAI_PAD_TOOL;
use ::lymaille::ScriptedProvider;
use ::lymaille::ToolCall;
use ::lymaille::{McpConnector, McpError, McpLister, McpTool};
use sea_orm::ActiveValue::Set;
use sea_orm::ConnectionTrait as _;
use sea_orm::Schema;
use sea_orm::entity::prelude::*;
use sea_orm::sea_query::ExprTrait as _;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

// ── fixtures ------------------------------------------------------------------------------

/// Ressource `AdminOnly` du `Scenario` « les droits sont ceux du déclencheur » — table locale
/// créée par `Schema` sur la base migrée (précédent : `src/lymaille/resource_module.rs`).
mod subsecret_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_sub_secrets")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "subsecret"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Ressource `Public` inscriptible par tous — fixture du `Scenario` lot 2 « un rejeu n'écrit
/// pas deux fois » (table créée par `Schema` sur la base migrée, ouverte en écriture par
/// `register`, pas `register_read_only`).
mod widget_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_widgets")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "widget"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Ligne de `miryad_lymaille_mcp_servers` — fixture du `Scenario` lot 2 « un serveur MCP en
/// forward fait échouer le step » (forme des fixtures de `../lymaille/mcp_access.rs`).
async fn inserer_serveur(db: &DatabaseConnection, nom: &str, auth_mode: &str, groupes: serde_json::Value) {
    use sea_orm::ActiveValue::NotSet;
    let actif = mcp_server::ActiveModel {
        id: NotSet,
        name: Set(nom.to_owned()),
        url: Set("https://mcp.example/".to_owned()),
        request_timeout_secs: Set(30),
        connect_timeout_secs: Set(5),
        auth_mode: Set(auth_mode.to_owned()),
        auth_ref: Set(None),
        allowed_groups: Set(groupes),
        created_at: Set(chrono::Utc::now()),
    };
    actif.insert(db).await.expect("ligne mcp_servers de test");
}

/// Contexte lié du step (`SUBAGENT_CONTEXT_TYPE`, privé sous `subject`) liant chaque rôle donné à un
/// serveur — écrit par `subject` lui-même via le store (les hooks de `put_context` valident
/// la liaison, `store/toolset.sdd`).
async fn lier_contexte(db: &DatabaseConnection, subject: &str, roles: &[(&str, &str)]) {
    lier_contexte_avec_toolsets(db, subject, &[], roles).await;
}

/// Contexte lié du step listant `toolsets` (la liste du contexte est la source des toolsets
/// du run — DEC-16/DEC-32) et liant chaque rôle donné à un serveur.
async fn lier_contexte_avec_toolsets(
    db: &DatabaseConnection,
    subject: &str,
    toolsets: &[&str],
    roles: &[(&str, &str)],
) {
    let mut context = ToolsetContext::new(super::SUBAGENT_CONTEXT_TYPE.to_owned(), ContextLevel::Session)
        .expect("contexte de test");
    for toolset in toolsets {
        context = context
            .with_toolset((*toolset).to_owned())
            .expect("listing toolset de test");
    }
    for (role, server) in roles {
        context = context
            .with_role((*role).to_owned(), (*server).to_owned())
            .expect("liaison role-serveur de test");
    }
    LymailleStores::new(db.clone(), subject)
        .contexts()
        .put_context(&context)
        .await
        .expect("le contexte lie est ecrit par son proprietaire");
}

/// Contexte lié de type `context_type`, privé sous `subject` (même écriture que `lier_contexte`).
async fn lier_contexte_de_type(
    db: &DatabaseConnection,
    subject: &str,
    context_type: &str,
    roles: &[(&str, &str)],
) {
    let mut context =
        ToolsetContext::new(context_type.to_owned(), ContextLevel::Session).expect("contexte de test");
    for (role, server) in roles {
        context = context
            .with_role((*role).to_owned(), (*server).to_owned())
            .expect("liaison role-serveur de test");
    }
    LymailleStores::new(db.clone(), subject)
        .contexts()
        .put_context(&context)
        .await
        .expect("le contexte lie est ecrit par son proprietaire");
}

/// Nombre de lignes du journal d'écritures pour un `run_key` (table posée par la migration).
async fn journal_rows(db: &DatabaseConnection, run_key: &str) -> usize {
    let mut select = sea_orm::sea_query::Query::select();
    select
        .column(sea_orm::sea_query::Alias::new("op_key"))
        .from(sea_orm::sea_query::Alias::new("miryad_lymaille_write_journal"))
        .and_where(sea_orm::sea_query::Expr::col(sea_orm::sea_query::Alias::new("run_key")).eq(run_key));
    db.query_all(&select)
        .await
        .expect("comptage des lignes du journal")
        .len()
}

/// Nombre de lignes de la ressource fixture.
async fn widget_rows(db: &DatabaseConnection) -> usize {
    widget_res::Entity::find()
        .all(db)
        .await
        .expect("comptage des lignes de la ressource fixture")
        .len()
}

/// Compte local de test, membre ou non du groupe `admin` (`src/lymaille/store/mod.rs`, même
/// patron : chemin de production `resolve_user` + `sync_group_memberships`).
async fn user(db: &DatabaseConnection, subject: &str, admin: bool) {
    let account = resolve_user(db, subject, None)
        .await
        .expect("compte local de test créé");
    if admin {
        sync_group_memberships(db, account.id, &["admin".to_owned()])
            .await
            .expect("appartenance au groupe admin posée");
    }
}

/// Catalogue câblé par `root` : profil `qwen` (taille de contexte connue), provider `local`
/// dont l'authentification passe par la référence `FIXED_KEY`.
async fn wire_catalog(db: &DatabaseConnection) {
    let root = LymailleStores::new(db.clone(), "root");
    root.profiles()
        .put_profile(
            &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                .with_context_size(262_144),
        )
        .await
        .expect("l'admin écrit le profil");
    root.providers()
        .put_provider(
            &Provider::new(
                "local".to_owned(),
                "openai".to_owned(),
                "http://inference.invalid/v1".to_owned(),
                Some("FIXED_KEY".to_owned()),
                ProviderLevel::User,
            )
            .expect("des références simples font un provider"),
        )
        .await
        .expect("l'admin écrit le provider");
}

/// Schéma de sortie des sous-agents de test : un objet à un champ `verdict` requis.
fn verdict_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
        "additionalProperties": false
    })
}

/// Définition de sous-agent du catalogue, avec schéma de sortie. DEC-32 : la définition ne
/// porte plus de modules ni de toolsets — ce que voit le run vient du contexte lié
/// (`select_toolsets`), restreint le cas échéant par `toolset_restriction`.
fn sub_agent(id: &str, prompt: &str) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Sub, prompt.to_owned())
        .with_profile("qwen".to_owned())
        .with_output_schema(verdict_schema())
}

/// Toolset de test qui déclare des dépendances (DEC-32 : le droit se lit sur les dépendances
/// du toolset, plus sur la définition de l'agent). `source` est le module Rhai, qui importe
/// ses dépendances (forme des fixtures de `../lymaille/interactive/assemble.rs`).
fn toolset_depends(name: &str, source: &str, deps: &[&str]) -> Toolset {
    let mut toolset = Toolset::new(
        name.to_owned(),
        format!("le toolset {name}"),
        vynil_core::Semver::parse("1.0.0").expect("la version de fixture se parse"),
        source.to_owned(),
    )
    .expect("le toolset de fixture se construit");
    for dep in deps {
        toolset = toolset
            .with_dependency((*dep).to_owned())
            .expect("une dépendance distincte est acceptée");
    }
    toolset
}

/// Écrit la version active d'un toolset au catalogue (table `miryad_lymaille_catalog_toolsets`,
/// même écriture que la fixture de `../lymaille/interactive/assemble.rs`).
async fn put_active_toolset(db: &DatabaseConnection, toolset: &Toolset) {
    let active = serde_json::to_value(toolset).expect("l'actif se sérialise");
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_catalog_toolsets"))
        .columns([
            sea_orm::sea_query::Alias::new("toolset_id"),
            sea_orm::sea_query::Alias::new("version"),
            sea_orm::sea_query::Alias::new("active"),
            sea_orm::sea_query::Alias::new("draft"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(toolset.name()),
            sea_orm::sea_query::Expr::val(toolset.version().to_string()),
            sea_orm::sea_query::Expr::val(active),
            sea_orm::sea_query::Expr::val(serde_json::Value::Null),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne active de toolset insérée");
}

/// Écrit la version active d'un toolset **privé** à la table privée
/// (`miryad_lymaille_toolsets`, amendement du 2026-12-12, issue #118) : la fixture du
/// `Scenario` « un step subagent refuse à un non-admin un toolset privé qui dépend d'un
/// module brut » — la sauvegarde refuse désormais cette dépendance par le hook de
/// `../lymaille/definitions/private_toolset.sdd`, le step la refuse en défense en profondeur.
async fn put_active_toolset_prive(db: &DatabaseConnection, owner_id: i32, toolset: &Toolset) {
    let active = serde_json::to_value(toolset).expect("l'actif se sérialise");
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_toolsets"))
        .columns([
            sea_orm::sea_query::Alias::new("owner_id"),
            sea_orm::sea_query::Alias::new("toolset_id"),
            sea_orm::sea_query::Alias::new("version"),
            sea_orm::sea_query::Alias::new("active"),
            sea_orm::sea_query::Alias::new("draft"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(owner_id),
            sea_orm::sea_query::Expr::val(toolset.name()),
            sea_orm::sea_query::Expr::val(toolset.version().to_string()),
            sea_orm::sea_query::Expr::val(active),
            sea_orm::sea_query::Expr::val(serde_json::Value::Null),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne active de toolset privé insérée");
}

/// Écrit un agent au catalogue par `root`.
async fn put_catalog_agent(db: &DatabaseConnection, definition: &AgentDefinition) {
    LymailleStores::new(db.clone(), "root")
        .agents()
        .put_agent(definition)
        .await
        .expect("l'admin écrit l'agent du catalogue");
}

/// Réponse finale sans appel d'outil.
fn final_text(text: &str) -> InferenceResponse {
    InferenceResponse::new(Message::assistant(text.to_owned(), None, Vec::new()), None)
}

/// Réponse appelant l'outil `rhai_pad` avec `script`, sous l'identifiant d'appel donné — un
/// rejeu réémet un appel sous un identifiant neuf, jamais celui déjà soldé de la session.
fn pad_call_id(id: &str, script: &str) -> InferenceResponse {
    InferenceResponse::new(
        Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(id, RHAI_PAD_TOOL, json!({ "script": script }))],
        ),
        None,
    )
}

/// Réponse appelant l'outil `rhai_pad` avec `script`.
fn pad_call(script: &str) -> InferenceResponse {
    InferenceResponse::new(
        Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(
                "call-1",
                RHAI_PAD_TOOL,
                json!({ "script": script }),
            )],
        ),
        None,
    )
}

/// Script qui soumet `{"verdict": "ok"}` — l'issue attendue des `Scenario` de succès.
const SUBMIT_OK: &str = r#"result::submit(#{ verdict: "ok" })"#;

/// Fabrique de la couture : le même provider scripté à chaque run du step ; le test en lit
/// les requêtes reçues.
struct ScriptFactory(Arc<ScriptedProvider>);

impl InferenceFactory for ScriptFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        let provider: Arc<dyn DynInference> = self.0.clone();
        provider
    }
}

/// Fabrique du `Scenario` du plafond : une inférence qui ne revient jamais.
struct HangInference;

impl DynInference for HangInference {
    fn complete_dyn(
        &self,
        _request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        Box::pin(std::future::pending::<Result<InferenceResponse, InferenceError>>())
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }
}

struct HangFactory;

impl InferenceFactory for HangFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(HangInference)
    }
}

/// Résolveur de secrets de test : la référence `FIXED_KEY` rend la valeur fixe, toute autre
/// référence est `SecretUnresolved`.
struct FixedSecret(&'static str);

impl SecretResolver for FixedSecret {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
        if reference == "FIXED_KEY" {
            Ok(Zeroizing::new(self.0.to_owned()))
        } else {
            Err(LymailleError::SecretUnresolved(reference.to_owned()))
        }
    }
}

/// Le step du scenario : `config` des dépendances, inférence de rechange, registre de
/// ressources vide sauf fixture contraire.
fn step_with(db: DatabaseConnection, factory: Arc<dyn InferenceFactory>) -> SubagentStep {
    step_with_registry(db, factory, ResourceRegistry::new())
}

/// Le step avec un registre de ressources donné (amendement lot 2 : `SubagentDeps` porte un
/// `ResourceRegistry`, plus un simple `ResourceReaders`).
fn step_with_registry(
    db: DatabaseConnection,
    factory: Arc<dyn InferenceFactory>,
    registry: ResourceRegistry,
) -> SubagentStep {
    SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("s3cret")),
            registry: Arc::new(registry),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        factory,
    )
}

/// Le step avec un hôte applicatif (amendement DEC-27) : les rôles MCP liés passent par sa
/// décision avant la table.
fn step_with_host(
    db: DatabaseConnection,
    factory: Arc<dyn InferenceFactory>,
    host: SharedHost,
    mcp: Arc<dyn McpConnectorFactory>,
) -> SubagentStep {
    SubagentStep::with_seams(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("s3cret")),
            registry: Arc::new(ResourceRegistry::new()),
            host: Some(host),
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        factory,
        mcp,
    )
}

/// Le step du `Scenario` des droits : le registre porte la ressource `AdminOnly`.
fn step_with_readers(db: DatabaseConnection, factory: Arc<dyn InferenceFactory>) -> SubagentStep {
    let mut registry = ResourceRegistry::new();
    registry.register::<subsecret_res::Entity>();
    step_with_registry(db, factory, registry)
}

fn run_info(run_key: &str, step_id: &str, trigger: Option<&str>) -> RunInfo {
    RunInfo {
        run_key: run_key.to_owned(),
        step_id: step_id.to_owned(),
        depth: 0,
        vars: json!({}),
        trigger: trigger.map(str::to_owned),
    }
}

fn config(agent: &str, task: &str) -> serde_json::Value {
    json!({ "agent": agent, "task": task })
}

/// La session `wf-…` du run, lue sous le `subject` donné (`None` quand invisible).
async fn session_of(db: &DatabaseConnection, subject: &str, run: &RunInfo) -> Option<SessionState> {
    let id = SessionId::new(session_name(run)).expect("le nom déterministe est un identifiant valide");
    LymailleStores::new(db.clone(), subject)
        .sessions()
        .load(&id)
        .await
        .expect("la session se lit")
}

// ── Scenario: sans identité du déclencheur le step échoue sans repli ----------------------

#[tokio::test(flavor = "multi_thread")]
async fn sans_identite_du_declencheur_le_step_echoue_sans_repli() {
    let db = test_db().await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-sans-identite", "s1", None);

    let error = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("sans déclencheur le step échoue, jamais sur un principal par défaut");

    assert!(
        !error.retryable,
        "l'échec d'identité n'est pas retryable : {error}"
    );
    assert_eq!(error.message, "subagent step requires a trigger identity");
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence n'est partie"
    );
}

// ── Scenario: une config invalide ne touche ni la base ni l'inférence --------------------

#[tokio::test(flavor = "multi_thread")]
async fn une_config_invalide_ne_touche_ni_base_ni_inference() {
    let db = test_db().await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-config", "s1", Some("alice"));

    let cases: Vec<serde_json::Value> = vec![
        json!({ "agent": "", "task": "inspecter" }),
        json!({ "agent": "G_sub", "task": "  " }),
        json!({ "agent": "G_sub", "task": "inspecter", "max_secs": 0 }),
        // Le `Scenario` citait `541` (plafond figé du lot 1) ; sous le plafond d'application
        // par défaut de 3600 (amendement DEC-29) c'est `3601` qui déborde — même intention,
        // « max_secs hors du plafond en force ».
        json!({ "agent": "G_sub", "task": "inspecter", "max_secs": 3601 }),
        json!({ "agent": "G_sub", "task": "inspecter", "max_turns": 0 }),
        json!({ "agent": "G_sub", "task": "inspecter", "inconnue": true }),
    ];
    for case in cases {
        let error = step
            .run(&run, case.clone(), HashMap::new())
            .await
            .expect_err("la config invalide est refusée : {case}");
        assert!(
            !error.retryable,
            "la config invalide n'est pas retryable : {error}"
        );
        assert!(
            error.message.starts_with("config subagent invalide"),
            "le message est préfixé : {error}"
        );
    }
    assert!(
        provider.requests().is_empty(),
        "la validation pure ne touche ni la base ni l'inférence"
    );
}

// ── Scenario: un agent inconnu ou qui n'est pas un sous-agent est refusé ------------------

#[tokio::test(flavor = "multi_thread")]
async fn un_agent_inconnu_ou_qui_n_est_pas_un_sous_agent_est_refuse() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    put_catalog_agent(
        &db,
        &AgentDefinition::new(
            "G_work".to_owned(),
            AgentKind::Work,
            "agent de travail".to_owned(),
        )
        .with_profile("qwen".to_owned()),
    )
    .await;
    put_catalog_agent(
        &db,
        &AgentDefinition::new("G_noschema".to_owned(), AgentKind::Sub, "sans schéma".to_owned())
            .with_profile("qwen".to_owned()),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-refus", "s1", Some("alice"));

    let unknown = step
        .run(&run, config("G_absent", "inspecter"), HashMap::new())
        .await
        .expect_err("un agent absent est refusé");
    let not_sub = step
        .run(&run, config("G_work", "inspecter"), HashMap::new())
        .await
        .expect_err("un agent de nature `work` n'est pas un sous-agent");
    let no_schema = step
        .run(&run, config("G_noschema", "inspecter"), HashMap::new())
        .await
        .expect_err("un sous-agent sans schéma de sortie est refusé");

    for error in [&unknown, &not_sub, &no_schema] {
        assert!(!error.retryable, "le refus est définitif : {error}");
    }
    assert!(unknown.message.contains("unknown agent"), "{unknown}");
    assert_eq!(not_sub.message, "agent is not a sub-agent");
    assert_eq!(no_schema.message, "sub-agent has no output schema");
    assert_ne!(unknown.message, not_sub.message);
    assert_ne!(not_sub.message, no_schema.message);
    assert!(provider.requests().is_empty(), "aucune inférence n'est partie");
}

// ── Scenario: un sous-agent rend sa sortie validée -----------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_rend_sa_sortie_validee() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-sortie", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le sous-agent soumet sa sortie");

    assert_eq!(output, json!({ "verdict": "ok" }));
    let saved = session_of(&db, "alice", &run)
        .await
        .expect("la session `wf-…` est sauvegardée sous le subject du déclencheur");
    assert!(
        !saved.history().messages().is_empty(),
        "la session porte les tours du run"
    );
    assert!(
        session_of(&db, "bob", &run).await.is_none(),
        "la session est la session d'`alice`, visible sous son seul subject"
    );
}

// ── Non-régression (amendement 2026-12-06, case 1/4) : l'extraction du corps de `run` en
//    `run_agent` ne change aucun résultat — `run` rend toujours la même sortie validée. ───────

#[tokio::test(flavor = "multi_thread")]
async fn run_rend_toujours_le_meme_resultat() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-non-regression", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le sous-agent soumet sa sortie");

    assert_eq!(
        output,
        json!({ "verdict": "ok" }),
        "la sortie validée est toujours rendue"
    );
    let saved = session_of(&db, "alice", &run)
        .await
        .expect("la session `wf-…` est sauvegardée sous le subject du déclencheur");
    assert!(
        !saved.history().messages().is_empty(),
        "la session porte les tours du run"
    );
    assert_eq!(
        provider.requests().len(),
        1,
        "une seule requête d'inférence pour le run"
    );
}

// ── Scenario: le nom de session est déterministe -------------------------------------------

#[test]
fn le_nom_de_session_est_deterministe() {
    let first = session_name(&run_info("run-a", "s1", Some("alice")));
    let second = session_name(&run_info("run-a", "s1", Some("alice")));
    let other_step = session_name(&run_info("run-a", "s2", Some("alice")));

    assert_eq!(first, second, "le même (run_key, step_id) rend le même nom");
    assert_ne!(first, other_step, "un step_id différent change le nom");
    assert!(first.starts_with("wf-"), "le préfixe est `wf-` : {first}");
    assert_eq!(first.chars().count(), 35, "35 caractères : {first}");
}

// ── Scenario: un rejeu reprend la session sauvegardée ---------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn un_rejeu_reprend_la_session_sauvegardee() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let run = run_info("t-rejeu", "s1", Some("alice"));

    // Le run interrompu : un tour terminé, sauvegardé, sans résultat soumis (`max_turns` 1).
    let first_provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("MARK-TOUR-SAUVAGE"))]));
    let first = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&first_provider))));
    let interrupted = first
        .run(
            &run,
            json!({ "agent": "G_sub", "task": "inspecter", "max_turns": 1 }),
            HashMap::new(),
        )
        .await
        .expect_err("sans résultat soumis le premier run échoue");
    assert!(!interrupted.retryable, "{interrupted}");
    let saved = session_of(&db, "alice", &run)
        .await
        .expect("le tour terminé est sauvegardé avant la coupure");
    assert!(
        saved.history().messages().iter().any(|message| matches!(
            message,
            Message::Assistant { content, .. } if content.contains("MARK-TOUR-SAUVAGE")
        )),
        "la version sauvegardée de la session finit sur un tour assistant"
    );

    // Le rejeu : la fermeture du `ctx.run` repart de zéro, même `(run_key, step_id)`.
    let replay_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let replay = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&replay_provider))));
    let output = replay
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le rejeu rend le résultat");

    assert_eq!(output, json!({ "verdict": "ok" }));
    let requests = replay_provider.requests();
    assert_eq!(
        requests.len(),
        1,
        "une seule requête : le tour sauvegardé n'est pas rejoué"
    );
    assert!(
        requests[0].messages().iter().any(|message| matches!(
            message,
            Message::Assistant { content, .. } if content.contains("MARK-TOUR-SAUVAGE")
        )),
        "la requête reprend l'historique sauvegardé, tour assistant compris"
    );
}

// ── Scenario: le plafond max_secs arrête l'agent -------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn le_plafond_max_secs_arrete_l_agent() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let step = step_with(db.clone(), Arc::new(HangFactory));
    let run = run_info("t-plafond", "s1", Some("alice"));

    let started = std::time::Instant::now();
    let error = step
        .run(
            &run,
            json!({ "agent": "G_sub", "task": "inspecter", "max_secs": 1 }),
            HashMap::new(),
        )
        .await
        .expect_err("le plafond arrête le run");

    assert!(!error.retryable, "le plafond n'est pas retryable : {error}");
    assert_eq!(error.message, "agent run exceeded max_secs");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "l'annulation coopérative s'applique au plafond, pas au-delà"
    );
    let saved = session_of(&db, "alice", &run)
        .await
        .expect("la session annulée reste sauvegardée");
    assert!(
        !saved.history().messages().is_empty(),
        "la session sauvegardée à l'annulation porte sa tâche"
    );
}

// ── Scenario: aucun secret ni prompt dans les erreurs ---------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn aucun_secret_ni_prompt_dans_les_erreurs() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "PROMPT-X tu rends un verdict")).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Err(InferenceError::new(
        ErrorClass::Permanent,
        "le fournisseur est en panne".to_owned(),
    ))]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-fuite", "s1", Some("alice"));

    let error = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("une inférence qui échoue échoue le run");

    assert!(!error.retryable, "{error}");
    assert!(
        !error.message.contains("s3cret") && !error.message.contains("PROMPT-X"),
        "le message ne cite ni le secret ni le prompt : {error}"
    );
    let debug = format!("{error:?}");
    assert!(
        !debug.contains("s3cret") && !debug.contains("PROMPT-X"),
        "le Debug ne cite ni le secret ni le prompt : {debug}"
    );
}

// ── Scenario: les droits sont ceux du déclencheur -------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn les_droits_sont_ceux_du_declencheur() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(subsecret_res::Entity))
        .await
        .expect("la table de la ressource fixture est créée");
    subsecret_res::Entity::insert(subsecret_res::ActiveModel {
        id: Set(1),
        title: Set("delta".to_owned()),
    })
    .exec(&db)
    .await
    .expect("une ligne AdminOnly existe");
    // DEC-32 : la définition ne porte plus `resources` — un toolset du contexte lié le déclare
    // en dépendance et l'expose par sa propre fonction.
    put_active_toolset(
        &db,
        &toolset_depends(
            "G_juge_outils",
            "import \"resources\" as r;\nfn lire(id) { r::get(\"subsecret\", id) }",
            &["resources"],
        ),
    )
    .await;
    put_catalog_agent(&db, &sub_agent("G_juge", "tu lis et tu rends ton verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_juge_outils"], &[]).await;
    lier_contexte_avec_toolsets(&db, "root", &["G_juge_outils"], &[]).await;
    let script = r#"
            let verdict = "forbidden";
            try { let value = G_juge_outils::lire(1); verdict = "lu"; }
            catch (e) { verdict = "forbidden"; }
            result::submit(#{ verdict: verdict })
        "#;

    // Sous le déclencheur non-admin : la lecture est refusée dans le script de l'agent.
    let alice_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(script))]));
    let alice_step = step_with_readers(db.clone(), Arc::new(ScriptFactory(Arc::clone(&alice_provider))));
    let alice_run = run_info("t-droits-alice", "s1", Some("alice"));
    let alice_output = alice_step
        .run(&alice_run, config("G_juge", "lis et juge"), HashMap::new())
        .await
        .expect("l'agent rend son verdict sous alice");

    // Sous le déclencheur admin : la même définition lit.
    let root_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(script))]));
    let root_step = step_with_readers(db.clone(), Arc::new(ScriptFactory(Arc::clone(&root_provider))));
    let root_run = run_info("t-droits-root", "s1", Some("root"));
    let root_output = root_step
        .run(&root_run, config("G_juge", "lis et juge"), HashMap::new())
        .await
        .expect("l'agent rend son verdict sous root");

    assert_eq!(alice_output, json!({ "verdict": "forbidden" }));
    assert_eq!(root_output, json!({ "verdict": "lu" }));
}

// ── Scenario lot 2: un rejeu n'écrit pas deux fois -----------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn un_rejeu_n_ecrit_pas_deux_fois() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(widget_res::Entity))
        .await
        .expect("la table de la ressource fixture est créée");
    // DEC-32 : la définition ne porte plus `resources` — un toolset du contexte lié le déclare
    // en dépendance et expose le `create` du `Scenario`.
    put_active_toolset(
            &db,
            &toolset_depends(
                "G_scribe_outils",
                "import \"resources\" as r;\nfn creer() { r::create(\"widget\", #{ id: 0, title: \"Ecriture-unique\" }) }",
                &["resources"],
            ),
        )
        .await;
    put_catalog_agent(&db, &sub_agent("G_scribe", "tu ecris puis tu rends ton verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_scribe_outils"], &[]).await;
    let registry = || {
        let mut registry = ResourceRegistry::new();
        registry.register::<widget_res::Entity>();
        registry
    };
    let run = run_info("t-rejeu-ecritures", "s1", Some("alice"));
    let create = "G_scribe_outils::creer()";

    // Le run interrompu : un `create` exécuté et journalisé, aucun résultat soumis (`max_turns` 1).
    let first_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(create))]));
    let first = step_with_registry(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&first_provider))),
        registry(),
    );
    let interrupted = first
        .run(
            &run,
            json!({ "agent": "G_scribe", "task": "ecris puis juge", "max_turns": 1 }),
            HashMap::new(),
        )
        .await
        .expect_err("sans résultat soumis le premier run échoue");
    assert!(!interrupted.retryable, "{interrupted}");
    assert_eq!(widget_rows(&db).await, 1, "le `create` du premier run a écrit");
    assert_eq!(
        journal_rows(&db, "t-rejeu-ecritures").await,
        1,
        "l'écriture est journalisée sous les clés de la session `Sub`"
    );

    // Le rejeu : session restaurée, le MÊME `create` est ré-émis — c'est le journal qui répond,
    // la ligne n'est pas doublée (`WriteScope` du step, DSD `DEC-21`).
    let replay_script = format!("{create};\nresult::submit(#{{ verdict: \"ok\" }})");
    let replay_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call_id(
        "call-rejeu",
        &replay_script,
    ))]));
    let replay = step_with_registry(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&replay_provider))),
        registry(),
    );
    let output = replay
        .run(&run, config("G_scribe", "ecris puis juge"), HashMap::new())
        .await
        .expect("le rejeu rend le résultat");

    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(
        widget_rows(&db).await,
        1,
        "une seule ligne existe : le rejeu n'a pas écrit deux fois"
    );
    assert_eq!(
        journal_rows(&db, "t-rejeu-ecritures").await,
        1,
        "une seule clé d'opération au journal après le rejeu"
    );
}

// ── Scenario lot 2: un serveur MCP en forward fait échouer le step sans retry --------------

#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_mcp_en_forward_fait_echouer_le_step_sans_retry() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur(&db, "srv_fwd", "forward", json!(["all"])).await;
    lier_contexte(&db, "alice", &[("sandbox", "srv_fwd")]).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-forward", "s1", Some("alice"));

    let error = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("un serveur `forward` lié au contexte du step est refusé en batch");

    assert!(
        !error.retryable,
        "le refus du forward n'est pas retryable : {error}"
    );
    assert!(
        error
            .message
            .contains("forward auth needs an interactive session"),
        "la phrase fixe de `build_auth` : {error}"
    );
    assert!(provider.requests().is_empty(), "aucune inférence n'est partie");

    // Seconde clause de l'amendement : un serveur dont l'usage, accordé à la liaison, est
    // retiré à l'exécution du step (relecture en base de `mcp_access`, aucun cache) est un
    // échec non retryable du même ordre.
    inserer_serveur(&db, "srv_ops", "none", json!(["ops"])).await;
    let alice = crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    sync_group_memberships(&db, alice.id, &["ops".to_owned()])
        .await
        .expect("alice membre de ops");
    lier_contexte(&db, "alice", &[("prive", "srv_ops")]).await;
    sync_group_memberships(&db, alice.id, &[])
        .await
        .expect("appartenance retrahie avant l'exécution du step");
    let refus = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("un serveur refusé ferme le step");
    assert!(!refus.retryable, "le refus d'usage n'est pas retryable : {refus}");
    assert!(
        refus.message.contains("mcp server unavailable"),
        "le texte fermé de `server_for` : {refus}"
    );
    assert!(provider.requests().is_empty(), "toujours aucune inférence");
}

// ── Scenario lot 2, amendement du 2026-11-13 (issue #82) : forward avec jeton de l'hôte -----

/// Ce que rend `forward_token` dans la fixture : fourni, absent, ou panne de l'hôte.
#[derive(Clone, Copy)]
enum RenduJeton {
    Fourni,
    Absent,
    Panne,
}

/// Hôte fixture de l'amendement #82 : `forward_token` rend `rendu` ; le compteur prouve qu'il
/// n'est consulté qu'au montage du connecteur, jamais gardé ni redemandé par appel.
struct HoteJeton {
    rendu: RenduJeton,
    appels: AtomicUsize,
}

#[async_trait::async_trait]
impl LymailleHost for HoteJeton {
    async fn forward_token(
        &self,
        _request: &McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<Option<Zeroizing<String>>, HostError> {
        let _ = self.appels.fetch_add(1, Ordering::SeqCst);
        match self.rendu {
            RenduJeton::Fourni => Ok(Some(Zeroizing::new("JETON-HOTE-FORWARD".to_owned()))),
            RenduJeton::Absent => Ok(None),
            RenduJeton::Panne => Err(HostError),
        }
    }
}

/// Le `Scenario` « un serveur MCP en forward » amendé : avec un hôte dont `forward_token` rend
/// `Some(jeton)` et `interactive_token = None`, le step aboutit et le jeton n'atteint que ce
/// serveur ; `Ok(None)` et la panne de l'hôte conservent le refus non retryable actuel, sans
/// connecteur ni inférence.
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_forward_monte_avec_le_jeton_de_l_hote() {
    for (rendu, aboutit) in [
        (RenduJeton::Fourni, true),
        (RenduJeton::Absent, false),
        (RenduJeton::Panne, false),
    ] {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        inserer_serveur(&db, "srv_fwd", "forward", json!(["all"])).await;
        put_active_toolset(&db, &toolset_sandbox()).await;
        lier_contexte_avec_toolsets(&db, "alice", &["G_sandbox_outils"], &[("sandbox", "srv_fwd")]).await;
        let hote = Arc::new(HoteJeton {
            rendu,
            appels: AtomicUsize::new(0),
        });
        let shared: SharedHost = Arc::clone(&hote) as SharedHost;
        let spy = Arc::new(SpyMcp::default());
        let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SCRIPT_DEUX_APPELS))]));
        let step = step_with_seams(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Some(shared),
            mcp,
        );
        let run = run_info("t-forward-hote", "s1", Some("alice"));

        if aboutit {
            let output = step
                .run(&run, config("G_sub", "inspecter"), HashMap::new())
                .await
                .expect("le jeton de l'hôte monte le serveur forward en batch");
            assert_eq!(output, json!({ "verdict": "ok" }));
            assert_eq!(spy.montes(), vec!["https://mcp.example/".to_owned()]);
            // Listage au montage puis deux appels d'outil : trois relevés porteurs — le jeton
            // de l'hôte est bien celui que le connecteur relève, et lui seul est concerné.
            assert_eq!(spy.releves(), vec![("https://mcp.example/".to_owned(), true); 3]);
            // Une seule consultation : au montage, jamais par appel d'outil.
            assert_eq!(hote.appels.load(Ordering::SeqCst), 1);
            assert_eq!(provider.requests().len(), 1, "un seul tour d'inférence");
        } else {
            let error = step
                .run(&run, config("G_sub", "inspecter"), HashMap::new())
                .await
                .expect_err("sans fournisseur de jeton, le refus d'avant tient");
            assert!(
                !error.retryable,
                "le refus du forward sans jeton n'est pas retryable : {error}"
            );
            assert!(
                error
                    .message
                    .contains("forward auth needs an interactive session"),
                "la phrase fixe de `build_auth` : {error}"
            );
            assert!(spy.montes().is_empty(), "aucun connecteur sans jeton");
            assert!(provider.requests().is_empty(), "aucune inférence n'est partie");
        }
    }
}

// ── Scenario: le plafond d'application borne max_secs (DEC-29) -----------------------------

/// Hôte fixture du `Scenario` DEC-27 : accorde le rôle `sandbox` au seul subject `alice`,
/// refuse (`Denied`) à tout autre — la décision se prend sur le `caller` relu par
/// `resolve_role`, c'est-à-dire sous le déclencheur. Le jeton et l'URL sont des marqueurs de
/// fuite : ils ne doivent jamais remonter dans une erreur.
struct HoteParSujet;

#[async_trait::async_trait]
impl LymailleHost for HoteParSujet {
    async fn resolve_mcp(
        &self,
        request: &McpRequest<'_>,
        caller: &CallerPrincipal,
    ) -> Result<McpDecision, HostError> {
        if request.role == "sandbox" && caller.subject == "alice" {
            Ok(McpDecision::Granted(McpGrant {
                url: "https://sbx.example/mcp".to_owned(),
                token: Zeroizing::new("JETON-HOTE".to_owned()),
                expires_at: None,
                request_timeout: None,
            }))
        } else {
            Ok(McpDecision::Denied)
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn le_plafond_dapplication_borne_max_secs() {
    let db = test_db().await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let factory: Arc<dyn InferenceFactory> = Arc::new(ScriptFactory(Arc::clone(&provider)));
    let default_step = step_with(db.clone(), Arc::clone(&factory));
    let high_step = step_with(db.clone(), Arc::clone(&factory))
        .with_max_secs_ceiling(7200)
        .expect("7200 est dans 1..=LONG_CEILING_MAX_SECS");

    // Sonde : `trigger = None`. Si la validation de `max_secs` passe, le run s'arrête à
    // l'étape 2 (« trigger identity ») ; si elle échoue, le message est préfixé
    // « config subagent invalide ». Dans les deux cas ni la base ni l'inférence ne sont
    // touchées.
    for (step, secs, accepte) in [
        (&default_step, 3600_u64, true),
        (&default_step, 3601, false),
        (&high_step, 3601, true),
        (&high_step, 7200, true),
    ] {
        let error = step
            .run(
                &run_info("t-ceiling", "s1", None),
                json!({ "agent": "G_sub", "task": "inspecter", "max_secs": secs }),
                HashMap::new(),
            )
            .await
            .expect_err("la sonde rend l'échec de validation ou d'identité");
        if accepte {
            assert_eq!(
                error.message, "subagent step requires a trigger identity",
                "max_secs={secs} doit être accepté par le plafond en force"
            );
        } else {
            assert!(
                error.message.starts_with("config subagent invalide"),
                "max_secs={secs} doit être refusé par le plafond en force : {error}"
            );
        }
    }

    // Bornes du constructeur : 0 et 14 401 refusés par la phrase fixe, 14 400 accepté.
    let refuse_zero = step_with(db.clone(), Arc::clone(&factory)).with_max_secs_ceiling(0);
    assert!(
        matches!(&refuse_zero, Err(LymailleError::InvalidDefinition(detail))
                if detail == "max_secs ceiling out of range"),
        "le plafond 0 est refusé par le constructeur"
    );
    let refuse_max = step_with(db.clone(), Arc::clone(&factory)).with_max_secs_ceiling(14_401);
    assert!(
        matches!(&refuse_max, Err(LymailleError::InvalidDefinition(detail))
                if detail == "max_secs ceiling out of range"),
        "le plafond 14 401 est refusé par le constructeur"
    );
    assert!(
        matches!(&refuse_zero, Err(e) if e.to_string().contains("max_secs ceiling out of range")),
        "le Display porte la phrase fixe"
    );
    assert!(
        step_with(db, Arc::clone(&factory))
            .with_max_secs_ceiling(LONG_CEILING_MAX_SECS)
            .is_ok(),
        "LONG_CEILING_MAX_SECS est la borne haute incluse et doit être accepté"
    );
    assert!(
        provider.requests().is_empty(),
        "les sondes ne touchent ni la base ni l'inférence"
    );
}

// ── Scenario: un rôle MCP fourni par l'hôte est résolu sous le déclencheur (DEC-27) --------

#[tokio::test(flavor = "multi_thread")]
async fn un_role_mcp_fourni_par_lhote_est_resolu_sous_le_declencheur() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "bob", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Le serveur est pourvu par l'hôte ; sa ligne table n'est qu'une trace de repli : en
    // mode `forward` il est inutilisable en batch, donc tout run accepté sous `alice` prouve
    // que la décision vient de l'hôte et non de la table.
    inserer_serveur(&db, "srv_hote", "forward", json!(["all"])).await;
    lier_contexte(&db, "alice", &[("sandbox", "srv_hote")]).await;
    lier_contexte(&db, "bob", &[("sandbox", "srv_hote")]).await;
    let hote: SharedHost = Arc::new(HoteParSujet);
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();

    // Sous `alice` : l'hôte accorde le rôle, le client est monté (connecteur espion) et le
    // run va à son terme.
    let alice_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let alice_step = step_with_host(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&alice_provider))),
        Arc::clone(&hote),
        Arc::clone(&mcp),
    );
    let alice_run = run_info("t-hote-alice", "s1", Some("alice"));
    let output = alice_step
        .run(&alice_run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("l'hôte accorde le rôle à alice : le run aboutit");
    assert_eq!(output, json!({ "verdict": "ok" }));
    assert!(
        !alice_provider.requests().is_empty(),
        "le rôle accordé, le run part à l'inférence"
    );
    assert_eq!(
        spy.montes(),
        vec!["https://sbx.example/mcp".to_owned()],
        "le client de l'hôte est monté sur l'URL du Grant"
    );

    // Sous `bob` : refus fermé de l'hôte, non retryable, sur la phrase fixe — pas celle du
    // repli `forward` (aucun repli sur la table), et rien qui vienne de l'hôte.
    let bob_provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let bob_step = step_with_host(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&bob_provider))),
        Arc::clone(&hote),
        Arc::clone(&mcp),
    );
    let bob_run = run_info("t-hote-bob", "s1", Some("bob"));
    let error = bob_step
        .run(&bob_run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("l'hôte refuse bob");
    assert!(!error.retryable, "le refus de l'hôte est définitif : {error}");
    assert!(
        error.message.contains("mcp server unavailable"),
        "la phrase fermée de refus d'hôte : {error}"
    );
    assert!(
        !error.message.contains("forward auth"),
        "aucun repli sur la table n'a été consulté : {error}"
    );
    let debug = format!("{error:?}");
    assert!(
        !debug.contains("JETON-HOTE") && !debug.contains("sbx.example"),
        "ni le jeton ni l'URL de l'hôte ne transparaissent : {debug}"
    );
    assert!(bob_provider.requests().is_empty(), "aucune inférence pour bob");

    // Sans hôte, la même liaison refuse le step de façon permanente : repli sur la ligne
    // `forward`, inutilisable en batch (`retryable: false`).
    let sans_hote_provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let sans_hote = step_with(db.clone(), Arc::new(ScriptFactory(sans_hote_provider)));
    let mute_run = run_info("t-hote-mute", "s1", Some("alice"));
    let refus = sans_hote
        .run(&mute_run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect_err("sans hôte la liaison n'est pas montageable en batch");
    assert!(!refus.retryable, "le refus sans hôte est permanent : {refus}");
    assert!(
        refus
            .message
            .contains("forward auth needs an interactive session"),
        "le repli sur la ligne `forward` est refusé : {refus}"
    );
}

// ── Montage du client hôte et des serveurs de la table (`./mcp_mount.sdd`) ──────────────

/// Espion des connecteurs MCP : chaque montage est noté (URL) ; à chaque relevé (listage au
/// montage, appel d'outil), la présence d'un porteur est notée. `McpHeaders` ne montre que la
/// présence du jeton : la fraîcheur du jeton est prouvée par le compteur de l'hôte.
#[derive(Default)]
struct SpyMcp {
    montes: Mutex<Vec<String>>,
    releves: Arc<Mutex<Vec<(String, bool)>>>,
}

impl SpyMcp {
    fn montes(&self) -> Vec<String> {
        self.montes.lock().expect("verrou de l'espion").clone()
    }

    fn releves(&self) -> Vec<(String, bool)> {
        self.releves.lock().expect("verrou de l'espion").clone()
    }
}

impl McpConnectorFactory for SpyMcp {
    fn make(
        &self,
        url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        self.montes
            .lock()
            .expect("verrou de l'espion")
            .push(url.to_owned());
        Arc::new(SpyConnector {
            url: url.to_owned(),
            auth,
            releves: Arc::clone(&self.releves),
        })
    }
}

/// Connecteur espion : sans réseau, relève la présence d'un porteur à chaque relevé.
struct SpyConnector {
    url: String,
    auth: Option<Arc<dyn DynMcpAuth>>,
    releves: Arc<Mutex<Vec<(String, bool)>>>,
}

impl SpyConnector {
    async fn relever(&self) -> Result<(), McpError> {
        let porteur = match &self.auth {
            Some(auth) => format!("{:?}", auth.headers_dyn().await?).contains("bearer: true"),
            None => false,
        };
        self.releves
            .lock()
            .expect("verrou de l'espion")
            .push((self.url.clone(), porteur));
        Ok(())
    }
}

impl McpLister for SpyConnector {
    async fn list_tools(&self) -> Result<Vec<McpTool>, McpError> {
        self.relever().await?;
        Ok(vec![McpTool::new("ping", "le ping", json!({"type": "object"}))])
    }
}

impl McpConnector for SpyConnector {
    async fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> Result<serde_json::Value, McpError> {
        self.relever().await?;
        Ok(json!({"pong": true}))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Hôte du `Scenario` « client de l'hôte » : accorde `sandbox` au seul `alice`, avec un jeton
/// différent à chaque décision. Le compteur de décisions est relu par le test.
struct HoteRotatif {
    appels: AtomicUsize,
}

#[async_trait::async_trait]
impl LymailleHost for HoteRotatif {
    async fn resolve_mcp(
        &self,
        request: &McpRequest<'_>,
        caller: &CallerPrincipal,
    ) -> Result<McpDecision, HostError> {
        let rang = self.appels.fetch_add(1, Ordering::SeqCst).saturating_add(1);
        if request.role == "sandbox" && caller.subject == "alice" {
            Ok(McpDecision::Granted(McpGrant {
                url: "https://sbx.example/mcp".to_owned(),
                token: Zeroizing::new(format!("JETON-FICTIF-{rang}")),
                expires_at: None,
                request_timeout: None,
            }))
        } else {
            Ok(McpDecision::Denied)
        }
    }
}

/// Hôte qui refuse tout rôle, à tout sujet (`Scenario` « rôle refusé »).
struct HoteRefusant;

#[async_trait::async_trait]
impl LymailleHost for HoteRefusant {
    async fn resolve_mcp(
        &self,
        _request: &McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<McpDecision, HostError> {
        Ok(McpDecision::Denied)
    }
}

/// Ligne `static` de la table, référence d'authentification `FIXED_KEY` (résolue en test), à
/// l'URL `https://mcp.example/`.
async fn inserer_serveur_statique(db: &DatabaseConnection, nom: &str) {
    inserer_serveur_statique_a(db, nom, "https://mcp.example/").await;
}

/// Ligne `static` de la table, à l'URL donnée (même référence `FIXED_KEY`).
async fn inserer_serveur_statique_a(db: &DatabaseConnection, nom: &str, url: &str) {
    use sea_orm::ActiveValue::NotSet;
    let actif = mcp_server::ActiveModel {
        id: NotSet,
        name: Set(nom.to_owned()),
        url: Set(url.to_owned()),
        request_timeout_secs: Set(30),
        connect_timeout_secs: Set(5),
        auth_mode: Set("static".to_owned()),
        auth_ref: Set(Some("FIXED_KEY".to_owned())),
        allowed_groups: Set(json!(["all"])),
        created_at: Set(chrono::Utc::now()),
    };
    actif
        .insert(db)
        .await
        .expect("ligne mcp_servers statique de test");
}

/// Le step des `Scenario` de montage : la couture d'inférence et la couture MCP, sans hôte
/// sauf fourni.
fn step_with_seams(
    db: DatabaseConnection,
    factory: Arc<dyn InferenceFactory>,
    host: Option<SharedHost>,
    mcp: Arc<dyn McpConnectorFactory>,
) -> SubagentStep {
    SubagentStep::with_seams(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("s3cret")),
            registry: Arc::new(ResourceRegistry::new()),
            host,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        factory,
        mcp,
    )
}

/// Script qui appelle deux fois l'outil du rôle `sandbox` (via le toolset qui le déclare en
/// dépendance — DEC-32 : un module de rôle, capacité brute, n'est jamais présenté en direct),
/// puis soumet le résultat.
const SCRIPT_DEUX_APPELS: &str =
    r#"G_sandbox_outils::ping(); G_sandbox_outils::ping(); result::submit(#{ verdict: "ok" })"#;

/// Script qui appelle une fois l'outil du rôle `outil` (via le toolset dépendant), puis
/// soumet le résultat.
const SCRIPT_APPEL_OUTIL: &str = r#"G_outil_outils::ping(); result::submit(#{ verdict: "ok" })"#;

/// Le toolset qui expose le rôle `sandbox`, et son listing en contexte (formes des fixtures
/// de `../lymaille/interactive/assemble.rs` : le module importe sa dépendance déclarée).
fn toolset_sandbox() -> Toolset {
    toolset_depends(
        "G_sandbox_outils",
        "import \"sandbox\" as s;\nfn ping() { s::ping(#{}) }",
        &["sandbox"],
    )
}

/// Le toolset qui expose le rôle `outil`.
fn toolset_outil() -> Toolset {
    toolset_depends(
        "G_outil_outils",
        "import \"outil\" as o;\nfn ping() { o::ping(#{}) }",
        &["outil"],
    )
}

// ── Scenario: le client de l'hôte est monté et son jeton redemandé à chaque appel ──────────

#[tokio::test(flavor = "multi_thread")]
async fn le_client_de_lhote_est_monte_et_son_jeton_redemande_a_chaque_appel() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur(&db, "srv_hote", "forward", json!(["all"])).await;
    put_active_toolset(&db, &toolset_sandbox()).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_sandbox_outils"], &[("sandbox", "srv_hote")]).await;
    let hote = Arc::new(HoteRotatif {
        appels: AtomicUsize::new(0),
    });
    let shared: SharedHost = hote.clone();
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SCRIPT_DEUX_APPELS))]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        Some(shared),
        mcp,
    );
    let run = run_info("t-client-hote", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le client de l'hôte est monté : le run aboutit");

    assert_eq!(output, json!({ "verdict": "ok" }));
    // La sortie validée ne porte ni l'URL du Grant ni le jeton fictif de l'hôte. Le chemin
    // testé réussit : aucun message d'erreur n'est produit à comparer.
    let sortie = output.to_string();
    assert!(
        !sortie.contains("sbx.example") && !sortie.contains("JETON-FICTIF"),
        "la sortie ne porte ni l'URL ni le jeton : {sortie}"
    );
    assert_eq!(spy.montes(), vec!["https://sbx.example/mcp".to_owned()]);
    // Listage au montage, puis deux appels d'outil : trois relevés porteurs.
    assert_eq!(
        spy.releves(),
        vec![("https://sbx.example/mcp".to_owned(), true); 3]
    );
    // Une décision au montage, puis une par relevé : aucun jeton gardé entre deux relevés.
    assert_eq!(hote.appels.load(Ordering::SeqCst), 4);
}

// ── Scenario: un serveur static lié au contexte est monté en batch ────────────────────────

/// Serveur `static` lié au rôle, sans hôte : seule la présence de l'en-tête d'authentification
/// est vérifiée (`McpHeaders` n'expose pas sa valeur) ; aucune assertion ne porte sur la
/// valeur du secret.
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_static_lie_au_contexte_est_monte_en_batch() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    put_active_toolset(&db, &toolset_outil()).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_outil_outils"], &[("outil", "srv_stat")]).await;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SCRIPT_APPEL_OUTIL))]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );
    let run = run_info("t-static", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le serveur static lié est monté en batch");

    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(spy.montes(), vec!["https://mcp.example/".to_owned()]);
    // Listage au montage puis appel de l'outil : deux relevés, chacun avec présence d'en-tête
    // seulement (valeur non observable).
    assert_eq!(spy.releves(), vec![("https://mcp.example/".to_owned(), true); 2]);
}

// ── Scenario: le contexte des rôles MCP est lu sous le type workflow_subagent ─────────────

#[tokio::test(flavor = "multi_thread")]
async fn le_contexte_des_roles_mcp_est_lu_sous_le_type_workflow_subagent() {
    // (a) le nom du type est un contrat : c'est sous ce nom que les serveurs sont liés.
    assert_eq!(SUBAGENT_CONTEXT_TYPE, "workflow_subagent");

    // (b) deux contextes privés d'alice : seul celui de type `workflow_subagent` est monté.
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "carol", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    inserer_serveur_statique_a(&db, "srv_autre", "https://autre.example/").await;
    put_active_toolset(&db, &toolset_sandbox()).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_sandbox_outils"], &[("sandbox", "srv_stat")]).await;
    lier_contexte_de_type(&db, "alice", "autre_type", &[("sandbox", "srv_autre")]).await;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"G_sandbox_outils::ping(); result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );
    let output = step
        .run(
            &run_info("t-type-contexte", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("le step aboutit avec le seul serveur du contexte workflow_subagent");
    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(spy.montes(), vec!["https://mcp.example/".to_owned()]);

    // (c) sans contexte de type `workflow_subagent`, le step s'exécute sans rôle MCP lié :
    // carol n'a qu'un contexte `autre_type`, rien n'est monté.
    lier_contexte_de_type(&db, "carol", "autre_type", &[("sandbox", "srv_autre")]).await;
    let spy_sans = Arc::new(SpyMcp::default());
    let mcp_sans: Arc<dyn McpConnectorFactory> = spy_sans.clone();
    let provider_sans = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step_sans = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider_sans))),
        None,
        mcp_sans,
    );
    let output_sans = step_sans
        .run(
            &run_info("t-sans-contexte", "s1", Some("carol")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("sans contexte workflow_subagent, le step aboutit sans rôle MCP");
    assert_eq!(output_sans, json!({ "verdict": "ok" }));
    assert!(
        spy_sans.montes().is_empty(),
        "aucun serveur monté sans contexte de type workflow_subagent"
    );
}

// ── Scenario: un rôle MCP refusé échoue le step avant tout tour ───────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn un_role_mcp_refuse_echoue_le_step_avant_tout_tour() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "bob", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur(&db, "srv_hote", "forward", json!(["all"])).await;
    inserer_serveur(&db, "srv_nu", "none", json!(["all"])).await;
    lier_contexte(&db, "alice", &[("sandbox", "srv_hote")]).await;
    // Nom de rôle invalide : un tiret n'est pas un identifiant Rhai, `mcp_module` le refuse
    // avant tout listage, en `Store` (retryable par défaut) que le montage rend non retryable.
    lier_contexte(&db, "bob", &[("bad-role", "srv_nu")]).await;

    // Refus de l'hôte au déclencheur (`Forbidden`) : aucun client, aucune inférence.
    let hote: SharedHost = Arc::new(HoteRefusant);
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        Some(hote),
        mcp,
    );
    let error = step
        .run(
            &run_info("t-refus-hote", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un rôle MCP refusé par l'hôte échoue le step");
    assert!(!error.retryable, "refus de l'hôte, non retryable : {error}");
    assert!(
        error.message.contains("mcp server unavailable"),
        "phrase fermée du refus : {error}"
    );
    assert!(
        spy.montes().is_empty(),
        "aucun client monté pour un refus de l'hôte"
    );
    assert!(
        provider.requests().is_empty(),
        "aucune inférence avant le premier tour (refus de l'hôte)"
    );

    // Nom de rôle invalide, sans hôte : l'échec de `mcp_module` (`Store`) est rendu non
    // retryable par le montage ; le run n'a pas commencé.
    let provider_nom = Arc::new(ScriptedProvider::new(Vec::new()));
    let step_nom = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider_nom))),
        None,
        Arc::new(SpyMcp::default()),
    );
    let error_nom = step_nom
        .run(
            &run_info("t-refus-nom", "s1", Some("bob")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un nom de rôle invalide échoue le montage");
    assert!(
        error_nom.message.contains("bad-role"),
        "l'échec vient de mcp_module, qui nomme le rôle refusé : {error_nom}"
    );
    assert!(
        !error_nom.retryable,
        "l'échec de mcp_module (Store) est forcé non retryable : {error_nom}"
    );
    assert!(
        provider_nom.requests().is_empty(),
        "aucune inférence : le run n'a pas commencé (nom de rôle invalide)"
    );
}

// ── Scenario: une sortie d'outil MCP qui écho la clé du provider est masquée ──────────────

/// Clé fictive du provider de ce `Scenario` (résolue par la référence `FIXED_KEY`).
const CLE_FICTIVE: &str = "cle-fictive-de-test";

/// Message d'échec de l'outil : il reflète la clé du provider, comme un serveur qui la rend
/// dans ses erreurs. `refus de l'outil` est le témoin que l'échec a bien été reçu.
fn message_d_echec() -> String {
    format!("refus de l'outil, jeton {CLE_FICTIVE} rejeté")
}

/// Script qui appelle l'outil du rôle `outil` via le toolset dépendant (DEC-32 : le module du
/// rôle est une capacité brute, appelable depuis le toolset qui le déclare), capture l'erreur
/// levée et la soumet : le texte reçu par l'agent est ce qu'il soumet (un tour bat une seule
/// inférence : appel et soumission sont dans le même script).
const SCRIPT_ECHEC: &str = r#"let recu = ""; try { G_outil_outils::ping(); } catch (erreur) { recu = erreur.to_string(); } result::submit(#{ verdict: recu })"#;

/// Fabrique MCP dont l'outil échoue avec un message donné.
struct FailMcp {
    message: String,
}

impl McpConnectorFactory for FailMcp {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        Arc::new(FailConnector {
            message: self.message.clone(),
        })
    }
}

/// Connecteur sans réseau : l'outil `ping` échoue avec le message de la fabrique.
struct FailConnector {
    message: String,
}

impl McpLister for FailConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Ok(vec![McpTool::new(
            "ping",
            "le ping",
            json!({"type": "object"}),
        )]))
    }
}

impl McpConnector for FailConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Err(McpError::Failed(self.message.clone())))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Le step avec une clé d'API du provider donnée (résolue par `FIXED_KEY`).
fn step_avec_cle(
    db: DatabaseConnection,
    factory: Arc<dyn InferenceFactory>,
    mcp: Arc<dyn McpConnectorFactory>,
    cle: &'static str,
) -> SubagentStep {
    SubagentStep::with_seams(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret(cle)),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        factory,
        mcp,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn un_echec_doutil_mcp_qui_echo_la_cle_du_provider_est_masque() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    put_active_toolset(&db, &toolset_outil()).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_outil_outils"], &[("outil", "srv_stat")]).await;
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(FailMcp {
        message: message_d_echec(),
    });
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SCRIPT_ECHEC))]));
    let step = step_avec_cle(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        mcp,
        CLE_FICTIVE,
    );

    let output = step
        .run(
            &run_info("t-echec", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("le run aboutit : l'échec de l'outil est capturé, puis soumis");

    // Témoin : l'agent a bien reçu le texte d'échec. La clé n'y figure pas, ni dans la sortie.
    let sortie = output.to_string();
    assert!(
        sortie.contains("refus de l'outil"),
        "l'agent a reçu le texte d'échec : {sortie}"
    );
    assert!(
        !sortie.contains(CLE_FICTIVE),
        "le texte d'échec reçu par l'agent ne porte pas la clé : {sortie}"
    );
}

// ── Scenario: un rôle MCP au nom d'un module du run échoue le step ───────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn un_role_mcp_au_nom_dun_module_du_run_echoue_le_step() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "bob", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    // DEC-32 : `resources` est une capacité du registre et `result` un module natif du run —
    // l'un comme l'autre sont des noms pris, sans qu'aucune définition ait à les accorder.
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    lier_contexte(&db, "alice", &[("resources", "srv_stat")]).await;
    lier_contexte(&db, "bob", &[("result", "srv_stat")]).await;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );

    let collision_resources = step
        .run(
            &run_info("t-collision-resources", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un rôle `resources` face au module `resources` du run échoue le step");
    assert!(
        !collision_resources.retryable,
        "non retryable : {collision_resources}"
    );
    assert!(
        collision_resources
            .message
            .contains("mcp role name collides with a module: resources"),
        "message fixe de la collision : {collision_resources}"
    );

    let collision_result = step
        .run(
            &run_info("t-collision-result", "s1", Some("bob")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un rôle `result` face au module `result` du batch échoue le step");
    assert!(!collision_result.retryable, "non retryable : {collision_result}");
    assert!(
        collision_result
            .message
            .contains("mcp role name collides with a module: result"),
        "message fixe de la collision : {collision_result}"
    );

    assert!(spy.montes().is_empty(), "aucun connecteur créé");
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence, aucun tour"
    );
}

// ── Scenario: un sous-agent lit la mémoire utilisateur sans pouvoir l'écrire ─────────────

#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_lit_la_memoire_utilisateur_sans_pouvoir_lecrire() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let memoire =
        Memory::new("profil", "titre", "corps-utilisateur").expect("la Memory de fixture est valide");
    LymailleStores::new(db.clone(), "alice")
        .memories()
        .put(&MemoryScope::user("alice"), &memoire)
        .await
        .expect("la Memory utilisateur d'alice est écrite");
    // L'écriture utilisateur échoue dans le script (`try`/`catch`) : le sous-agent en lit le
    // message, sans que le run s'arrête. La lecture utilisateur et l'écriture/relecture de
    // session réussissent. Le verdict porte, dans l'ordre : la lecture utilisateur, la relecture
    // de session, puis le message attrapé.
    let script = r#"
            let erreur = "aucune";
            try { memory_user::create("intrus", "titre", "corps-intrus"); } catch (err) { erreur = err.to_string(); }
            memory_session::create("notes", "titre", "corps-session");
            let relue = memory_session::read("notes").body;
            result::submit(#{ verdict: memory_user::read("profil").body + " | " + relue + " | " + erreur })
        "#;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(script))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-memoire-sub", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "lis ton profil"), HashMap::new())
        .await
        .expect("le sous-agent lit, écrit et relit sa mémoire et soumet sa sortie");

    let verdict = output
        .get("verdict")
        .and_then(serde_json::Value::as_str)
        .expect("la sortie porte le verdict texte");
    let parties: Vec<&str> = verdict.splitn(3, " | ").collect();
    assert_eq!(parties.len(), 3, "verdict en trois parties : {verdict}");
    assert_eq!(parties[0], "corps-utilisateur", "la lecture utilisateur réussit");
    assert_eq!(
        parties[1], "corps-session",
        "la création et la relecture de session réussissent"
    );
    assert!(
        parties[2].to_lowercase().contains("function not found"),
        "l'écriture utilisateur échoue parce que la fonction n'existe pas : {}",
        parties[2]
    );

    let session = SessionId::new(session_name(&run)).expect("le nom de session est valide");
    let stores = LymailleStores::new(db.clone(), "alice");
    let notes = stores
        .memories()
        .get(&MemoryScope::session(&session), "notes")
        .await
        .expect("la Memory de session se lit");
    assert_eq!(
        notes.map(|memory| memory.body().to_owned()),
        Some("corps-session".to_owned()),
        "la Memory de session est au store, sous la portée de session du run"
    );
    let intrus = stores
        .memories()
        .get(&MemoryScope::user("alice"), "intrus")
        .await
        .expect("la lecture du store réussit");
    assert!(intrus.is_none(), "aucune Memory utilisateur n'est écrite");
}

// ── Lot 7, case S7 : la mémoire du sous-agent se cherche par le sens (amendement du 2026-12-03) ────

/// Le step du scénario S7 : comme `step_with`, avec le service d'embedding `service`.
#[cfg(feature = "embedding")]
fn step_avec_service(
    db: DatabaseConnection,
    factory: Arc<dyn InferenceFactory>,
    service: crate::embedding::config::EmbeddingService,
) -> SubagentStep {
    SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("s3cret")),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            embedding: Some(service),
        },
        factory,
    )
}

/// Scenario S7 (`subagent_step.sdd`, amendement du 2026-12-03, lot 7) : un sous-agent monté avec un
/// service d'embedding retrouve, par la recherche de sa mémoire de session, la Memory qu'il vient
/// d'écrire dans le même run.
#[cfg(feature = "embedding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
async fn un_sous_agent_cherche_sa_memoire_de_session_avec_un_service() {
    use sea_orm_migration::MigratorTrait as _;
    let db = crate::embedding::test_support::pg_db().await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("les tables de la crate se posent sur le banc");
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu cherches tes notes")).await;

    let texte_memoire = ::lymaille::memory_embedding_text(
        &::lymaille::Memory::new("notes", "titre", "memoire-s7").expect("la Memory de fixture est valide"),
    );
    let fournisseur = Arc::new(
        crate::embedding::test_support::ScriptedProvider::nouveau("subagent-s7", 3)
            .avec_vecteur("sujet", vec![1.0, 0.0, 0.0])
            .avec_vecteur(&texte_memoire, vec![1.0, 0.0, 0.0]),
    );
    let service = crate::lymaille::store::vector::register_lymaille_memories(
        crate::embedding::config::EmbeddingService::new(db.clone())
            .expect("le service d'embedding se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte"),
    )
    .expect("la cible des Memory s'enregistre");

    let script = r#"
            memory_session::create("notes", "titre", "memoire-s7");
            let trouvees = memory_session::search("sujet", 3);
            result::submit(#{ verdict: trouvees.to_string() })
        "#;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(script))]));
    let step = step_avec_service(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        service,
    );
    let run = run_info("t-s7-sub", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "cherche tes notes"), HashMap::new())
        .await
        .expect("le sous-agent écrit puis cherche sa mémoire de session");
    let verdict = output
        .get("verdict")
        .and_then(serde_json::Value::as_str)
        .expect("la sortie porte le verdict texte");
    assert!(
        verdict.contains("notes"),
        "la recherche de la mémoire de session retrouve la Memory écrite dans le run: {verdict}"
    );
}

/// Scenario S7, côté `skill` (`subagent_step.sdd`, amendement du 2026-12-03, lot 7) : un sous-agent monté
/// avec un service appelle l'outil `skill` avec une `query` et reçoit un résultat sémantique.
#[cfg(feature = "embedding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
async fn un_sous_agent_cherche_par_le_sens_avec_un_service() {
    use sea_orm_migration::MigratorTrait as _;
    let db = crate::embedding::test_support::pg_db().await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("les tables de la crate se posent sur le banc");
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu cherches un skill")).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_deploy", skill_de_test("deploy", "Déploie le service.")),
    )
    .await;
    let contexte = ToolsetContext::new(SUBAGENT_CONTEXT_TYPE.to_owned(), ContextLevel::Session)
        .expect("contexte de test")
        .with_toolset("G_deploy".to_owned())
        .expect("listing toolset de test");
    LymailleStores::new(db.clone(), "alice")
        .contexts()
        .put_context(&contexte)
        .await
        .expect("le contexte lié est écrit par son propriétaire");

    let texte_skill = ::lymaille::skill_embedding_text("deploy", "le skill deploy", "Déploie le service.");
    let fournisseur = Arc::new(
        crate::embedding::test_support::ScriptedProvider::nouveau("subagent-skill-s7", 3)
            .avec_vecteur("sujet", vec![1.0, 0.0, 0.0])
            .avec_vecteur(&texte_skill, vec![1.0, 0.0, 0.0]),
    );
    let service = crate::lymaille::store::vector::register_lymaille_memories(
        crate::embedding::config::EmbeddingService::new(db.clone())
            .expect("le service d'embedding se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte"),
    )
    .expect("la cible des Memory s'enregistre");

    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({"query": "sujet", "limit": 2}))),
        Ok(pad_call(r#"result::submit(#{ verdict: "fin" })"#)),
    ]));
    let step = step_avec_service(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        service,
    );
    let run = run_info("t-s7-skill-sub", "s1", Some("alice"));
    let output = step
        .run(&run, config("G_sub", "cherche un skill"), HashMap::new())
        .await
        .expect("le sous-agent cherche un skill puis soumet sa sortie");
    assert_eq!(
        output.get("verdict").and_then(serde_json::Value::as_str),
        Some("fin")
    );

    let requetes = provider.requests();
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert_eq!(resultats.len(), 1, "un résultat d'outil : {resultats:?}");
    assert!(
        resultats[0].contains("deploy") && !resultats[0].contains("no semantic index"),
        "l'outil skill du sous-agent cherche par le sens : {}",
        resultats[0]
    );
}

// ── Lot 4, case M7 : outil `skill` et `session_context()` (amendement du 2026-12-01, (c) et (d)) ────

/// Skill de test, de nom `name` et de corps `body`.
fn skill_de_test(name: &str, body: &str) -> ::lymaille::Skill {
    ::lymaille::Skill::new(name.to_owned(), format!("le skill {name}"), body.to_owned())
        .expect("le skill de fixture se construit")
}

/// Toolset de test portant un skill, par `with_skill`.
fn toolset_avec_skill(name: &str, skill: ::lymaille::Skill) -> Toolset {
    toolset_depends(name, "fn ping() { 1 }", &[])
        .with_skill(skill)
        .expect("le skill de fixture est accepté")
}

/// Toolset de test portant un skill inséré tel quel, par désérialisation : `with_skill` refuse
/// le nom réservé `rhai-pad`, la règle ne tombe qu'à l'assemblage (`lymaille` 0.5.0).
fn toolset_avec_skill_brut(name: &str, skill: &::lymaille::Skill) -> Toolset {
    let mut valeur = serde_json::to_value(toolset_depends(name, "fn ping() { 1 }", &[]))
        .expect("le toolset de fixture se sérialise");
    valeur["skills"] = json!({ skill.name(): serde_json::to_value(skill).expect("le skill se sérialise") });
    serde_json::from_value(valeur).expect("le toolset fautif se désérialise")
}

/// Réponse du modèle qui appelle l'outil `skill` avec `arguments`.
fn appel_skill(id: &str, arguments: serde_json::Value) -> InferenceResponse {
    InferenceResponse::new(
        Message::assistant(String::new(), None, vec![ToolCall::new(id, "skill", arguments)]),
        None,
    )
}

/// Noms des outils annoncés dans une requête, dans l'ordre reçu.
fn noms_d_outils(requete: &InferenceRequest) -> Vec<String> {
    requete
        .tools()
        .iter()
        .filter_map(|outil| outil.get("name").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Contenus des résultats d'outil que le modèle a reçus dans une requête.
fn resultats_d_outil(requete: &InferenceRequest) -> Vec<String> {
    requete
        .messages()
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

/// Scenario « un sous-agent lit un skill et son contexte » (amendement du 2026-12-01, (c) et (d)) :
/// les requêtes annoncent `rhai_pad` puis `skill` ; le corps rendu de `deploy` arrive sans la clé
/// du provider ; `session_context()` répond le contexte ; la tâche s'ouvre sur l'avis du toolset
/// au skill réservé, écarté à l'assemblage.
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_lit_un_skill_et_son_contexte() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill(
            "G_deploy",
            skill_de_test("deploy", "Déploiement, la clé est s3cret."),
        ),
    )
    .await;
    // Le toolset fautif est enregistré avant la règle : il tombe à l'assemblage, sans faire
    // échouer le step.
    put_active_toolset(
        &db,
        &toolset_avec_skill_brut("G_fautif", &skill_de_test("rhai-pad", "corps-faux")),
    )
    .await;
    let contexte = ToolsetContext::new(SUBAGENT_CONTEXT_TYPE.to_owned(), ContextLevel::Session)
        .expect("contexte de test")
        .with_toolset("G_deploy".to_owned())
        .expect("listing toolset de test")
        .with_toolset("G_fautif".to_owned())
        .expect("listing toolset de test")
        .with_parameter("cluster".to_owned(), json!("prod-1"))
        .expect("paramètre de test")
        .with_parameter("cle".to_owned(), json!("s3cret"))
        .expect("paramètre de test");
    LymailleStores::new(db.clone(), "alice")
        .contexts()
        .put_context(&contexte)
        .await
        .expect("le contexte lié est écrit par son propriétaire");
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({"name": "deploy"}))),
        Ok(pad_call(
            r"result::submit(#{ verdict: session_context().to_string() })",
        )),
    ]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-skill", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "lis le skill deploy"), HashMap::new())
        .await
        .expect("le sous-agent lit son skill et son contexte, puis soumet sa sortie");

    let verdict = output
        .get("verdict")
        .and_then(serde_json::Value::as_str)
        .expect("la sortie porte le verdict texte");
    assert!(
        verdict.contains("prod-1"),
        "session_context() répond le contexte : {verdict}"
    );
    assert!(
        !verdict.contains("s3cret"),
        "la clé du provider n'entre pas dans session_context() : {verdict}"
    );

    let requetes = provider.requests();
    assert!(
        !requetes.is_empty(),
        "au moins une requête est adressée au provider"
    );
    for (rang, requete) in requetes.iter().enumerate() {
        assert_eq!(
            noms_d_outils(requete),
            ["rhai_pad", "skill"],
            "la requête {rang} annonce rhai_pad puis skill"
        );
    }
    let premiere = requetes.first().expect("au moins une requête");
    let avis_ouvre_la_tache = premiere.messages().iter().any(|message| {
        matches!(
            message,
            Message::User { content, .. }
                if content.contains("toolset omitted") && content.contains("a skill name is reserved")
        )
    });
    assert!(
        avis_ouvre_la_tache,
        "la tâche s'ouvre sur l'avis du toolset écarté (a skill name is reserved)"
    );
    let resultats = resultats_d_outil(requetes.get(1).expect("une requête après le skill"));
    assert_eq!(
        resultats.len(),
        1,
        "un résultat d'outil après skill : {resultats:?}"
    );
    assert!(
        resultats[0].contains("Déploiement") && !resultats[0].contains("s3cret"),
        "le corps rendu de deploy arrive sans la clé du provider : {}",
        resultats[0]
    );
}

/// Point (c) du Must : le redactor de l'outil `skill` est celui du run, clé du provider comprise.
/// Le texte est lu sur l'outil du montage de production (`skill_tool_du_step`), sans passer par le
/// masquage du tour, qui réécrit déjà tout résultat avant le modèle.
#[test]
fn l_outil_skill_du_step_masque_la_cle_du_provider() {
    let contexte = empty_context()
        .expect("le contexte vide se construit")
        .resolve(std::iter::empty::<(String, String, serde_json::Value)>())
        .expect("le contexte vide se résout");
    let toolsets = vec![toolset_avec_skill(
        "G_secret",
        skill_de_test("secret", "la clé est s3cret"),
    )];
    let limits = ScratchpadLimits::new();
    let assembled = assemble(&toolsets, &Capabilities::compiled(), &contexte, &limits);
    let skills = SessionSkills::collect(&toolsets, assembled.presentation(), contexte);
    let cle = Zeroizing::new("s3cret".to_owned());
    let outil = skill_tool_du_step(
        skills,
        Some(&cle),
        "G_sub",
        ::lymaille::Timestamp::from_millis(1_796_119_200_000),
        &limits,
        #[cfg(feature = "embedding")]
        None,
    )
    .expect("l'outil skill se monte");
    let texte = outil.call(Some("secret"), None).expect("le skill se rend");
    assert!(texte.contains("la clé est"), "le skill est bien rendu : {texte}");
    assert!(
        !texte.contains("s3cret"),
        "le redactor de l'outil masque la clé du provider : {texte}"
    );
}

/// Branche fatale du point (d) : un toolset dont le module ne compile pas fait échouer le step
/// avant tout tour. Seul le motif `a skill name is reserved` devient un avis.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_en_echec_d_assemblage_fait_echouer_le_step_sans_inference() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(&db, &toolset_depends("G_casse", "fn oops( {", &[])).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_casse"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-casse", "s1", Some("alice"));

    let erreur = step
        .run(&run, config("G_sub", "lis"), HashMap::new())
        .await
        .expect_err("un toolset au module non compilable fait échouer le step");

    assert!(!erreur.retryable, "échec non retryable : {}", erreur.message);
    assert!(
        erreur.message.starts_with("toolset assembly failed"),
        "le message nomme l'échec d'assemblage : {}",
        erreur.message
    );
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence avant l'échec"
    );
}

/// `started_at` du skill est l'instant de création de la session (amendement du 2026-12-01, (c)) :
/// un rejeu relit le même début, l'horloge ayant avancé. L'horloge du step n'est pas injectable
/// (`run` prend `SystemClock`) : le test attend une seconde entière entre les deux exécutions.
#[tokio::test(flavor = "multi_thread")]
async fn le_debut_de_session_du_skill_est_stable_au_rejeu() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_t", skill_de_test("quand", "debut={{session.started_at}}")),
    )
    .await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_t"], &[]).await;
    let run = run_info("t-quand", "s1", Some("alice"));
    let mut debuts = Vec::new();
    for _ in 0..2 {
        // Chaque exécution réémet l'appel sous un identifiant neuf : un rejeu qui reprend le même
        // identifiant recevrait le résultat déjà journalisé, sans rendre à nouveau le skill.
        let identifiant = format!("c{}", debuts.len() + 1);
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(appel_skill(&identifiant, json!({"name": "quand"}))),
            Ok(final_text("fin")),
        ]));
        let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
        let _issue = step
            .run(
                &run,
                json!({ "agent": "G_sub", "task": "lis", "max_turns": 1 }),
                HashMap::new(),
            )
            .await;
        let requetes = provider.requests();
        let resultats = match requetes.get(1) {
            Some(requete) => resultats_d_outil(requete),
            None => Vec::new(),
        };
        // La requête porte tout l'historique restauré : le résultat de cette exécution est le dernier.
        let texte = resultats
            .into_iter()
            .rev()
            .find(|texte| texte.contains("debut="))
            .expect("le skill rend le début de session");
        debuts.push(texte);
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    }
    assert_eq!(debuts.len(), 2, "deux exécutions du step");
    assert_eq!(
        debuts[0], debuts[1],
        "le rejeu relit le même début de session, l'horloge ayant avancé"
    );
}

// ── Non-régression (M6) : le module todo, enregistré par le montage commun, répond ───────────────────

#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_utilise_le_module_todo() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let script = r#"
            let id = todo::add("preparer le rapport");
            todo::set_status(id, "done");
            result::submit(#{ verdict: "todo-" + todo::get(id).status })
        "#;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(script))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-todo-sub", "s1", Some("alice")),
            config("G_sub", "planifie"),
            HashMap::new(),
        )
        .await
        .expect("le sous-agent appelle le module todo et soumet sa sortie");

    assert_eq!(output, json!({ "verdict": "todo-done" }));
}

// ── Scenario: un rôle MCP au nom d'un module de mémoire échoue le step ──────────────────

#[tokio::test(flavor = "multi_thread")]
async fn un_role_mcp_au_nom_dun_module_de_memoire_echoue_le_step() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "bob", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    lier_contexte(&db, "alice", &[("memory_session", "srv_stat")]).await;
    lier_contexte(&db, "bob", &[("memory_user", "srv_stat")]).await;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );

    let collision_session = step
        .run(
            &run_info("t-memoire-session", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un rôle `memory_session` face au module de mémoire du run échoue le step");
    assert!(
        !collision_session.retryable,
        "non retryable : {collision_session}"
    );
    assert!(
        collision_session
            .message
            .contains("mcp role name collides with a module: memory_session"),
        "message fixe de la collision : {collision_session}"
    );

    let collision_user = step
        .run(
            &run_info("t-memoire-user", "s1", Some("bob")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un rôle `memory_user` face au module de mémoire du run échoue le step");
    assert!(!collision_user.retryable, "non retryable : {collision_user}");
    assert!(
        collision_user
            .message
            .contains("mcp role name collides with a module: memory_user"),
        "message fixe de la collision : {collision_user}"
    );

    assert!(spy.montes().is_empty(), "aucun connecteur créé");
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence, aucun tour"
    );
}

// ── Profil par défaut de l'hôte (issue #75, ./subagent_step.sdd) ────────────────────────

/// Hôte fixture des `Scenario` du profil par défaut (issue #75) : désigne (ou non) le profil
/// de modèle des agents sans profil explicite, et compte ses appels — le test verrouille que
/// `default_profile` est consulté pour le pas, et pour lui seul.
struct HoteDefaut {
    profil: Mutex<Option<String>>,
    appels: AtomicUsize,
}

impl HoteDefaut {
    fn new(profil: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            profil: Mutex::new(profil.map(str::to_owned)),
            appels: AtomicUsize::new(0),
        })
    }

    fn appels(&self) -> usize {
        self.appels.load(Ordering::SeqCst)
    }
}

#[::async_trait::async_trait]
impl LymailleHost for HoteDefaut {
    async fn default_profile(&self) -> Result<Option<String>, HostError> {
        let _ = self.appels.fetch_add(1, Ordering::SeqCst);
        Ok(self.profil.lock().expect("verrou de l'hôte").clone())
    }
}

/// Hôte fixture en panne : `default_profile` échoue d'un `HostError` — erreur sans contenu,
/// dont rien ne doit traverser le `StepError`.
struct HoteDefautEnPanne;

#[::async_trait::async_trait]
impl LymailleHost for HoteDefautEnPanne {
    async fn default_profile(&self) -> Result<Option<String>, HostError> {
        Err(HostError)
    }
}

/// Sous-agent du catalogue **sans profil explicite** (`lymaille` 0.3.0 : `new` sans
/// `with_profile`), avec son schéma de sortie — fixture du `Scenario` du profil par défaut.
fn sub_agent_sans_profil(id: &str, prompt: &str) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Sub, prompt.to_owned())
        .with_output_schema(verdict_schema())
}

/// Fabrique d'inférence qui note l'adresse de chaque provider résolu : c'est par elle que le
/// test distingue le profil effectivement suivi (`qwen` → le provider `local` de
/// `http://inference.invalid/v1`).
struct FabriqueAdresse {
    provider: Arc<ScriptedProvider>,
    adresses: Mutex<Vec<String>>,
}

impl FabriqueAdresse {
    fn new(provider: Arc<ScriptedProvider>) -> Arc<Self> {
        Arc::new(Self {
            provider,
            adresses: Mutex::new(Vec::new()),
        })
    }

    fn adresses(&self) -> Vec<String> {
        self.adresses.lock().expect("verrou de la fabrique").clone()
    }
}

impl InferenceFactory for FabriqueAdresse {
    fn make(&self, address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        self.adresses.lock().expect("verrou de la fabrique").push(address);
        let provider: Arc<dyn DynInference> = self.provider.clone();
        provider
    }
}

/// Scenario « un agent sans profil suit le profil par défaut de l'hôte » (issue #75,
/// amendement du 2026-11-13 de `./subagent_step.sdd`, même règle que
/// `../lymaille/interactive/assemble.rs`) : une définition `Sub` sans profil explicite
/// s'exécute sur le profil que `LymailleHost::default_profile()` désigne — ici `qwen`, dont
/// le provider est celui visé par le client d'inférence.
#[tokio::test(flavor = "multi_thread")]
async fn un_agent_sans_profil_suit_le_profil_par_defaut_de_lhote() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(
        &db,
        &sub_agent_sans_profil("G_sans_profil", "tu rends un verdict"),
    )
    .await;
    let hote = HoteDefaut::new(Some("qwen"));
    let fabrique = FabriqueAdresse::new(Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))])));
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(SpyMcp::default());
    let step = step_with_seams(
        db,
        fabrique.clone() as Arc<dyn InferenceFactory>,
        Some(Arc::clone(&hote) as SharedHost),
        mcp,
    );

    let output = step
        .run(
            &run_info("t-defaut-qwen", "s1", Some("alice")),
            config("G_sans_profil", "rends ton verdict"),
            HashMap::new(),
        )
        .await
        .expect("le step suit le profil par défaut de l'hôte");

    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(
        fabrique.adresses(),
        vec!["http://inference.invalid/v1".to_owned()],
        "le client d'inférence est celui du provider que le profil qwen désigne"
    );
    assert_eq!(hote.appels(), 1, "l'hôte est consulté pour le profil par défaut");
}

/// Scenario « un agent sans profil suit le profil par défaut de l'hôte » (moitié « sans
/// défaut »), point 6 du `Must` (issue #75) : hôte absent, hôte qui rend `Ok(None)` ou hôte
/// en panne → `StepError` **non retryable** « no default profile configured », sans aucune
/// requête d'inférence ni texte de l'hôte.
#[tokio::test(flavor = "multi_thread")]
async fn sans_defaut_de_profil_le_step_echoue_sans_retry() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(
        &db,
        &sub_agent_sans_profil("G_sans_profil", "tu rends un verdict"),
    )
    .await;

    // Cas 1 : pas d'hôte — la règle ne consulte personne et refuse.
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let refus = step
        .run(
            &run_info("t-defaut-absent", "s1", Some("alice")),
            config("G_sans_profil", "rends ton verdict"),
            HashMap::new(),
        )
        .await
        .expect_err("un agent sans profil sans hôte est refusé");
    assert!(
        !refus.retryable,
        "l'absence de défaut n'est pas retryable : {refus}"
    );
    assert_eq!(refus.message, "no default profile configured");
    assert!(provider.requests().is_empty(), "le refus précède toute inférence");

    // Cas 2 : hôte qui rend `Ok(None)`.
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(SpyMcp::default());
    let hote_sans_defaut = HoteDefaut::new(None);
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(Vec::new())))),
        Some(Arc::clone(&hote_sans_defaut) as SharedHost),
        mcp,
    );
    let refus = step
        .run(
            &run_info("t-defaut-none", "s1", Some("alice")),
            config("G_sans_profil", "rends ton verdict"),
            HashMap::new(),
        )
        .await
        .expect_err("Ok(None) est le même refus");
    assert!(!refus.retryable, "non retryable : {refus}");
    assert_eq!(refus.message, "no default profile configured");
    assert_eq!(hote_sans_defaut.appels(), 1, "l'hôte a été consulté une fois");

    // Cas 3 : hôte en panne — `HostError` est sans contenu, rien de l'hôte ne traverse.
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(SpyMcp::default());
    let step = step_with_seams(
        db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(Vec::new())))),
        Some(Arc::new(HoteDefautEnPanne) as SharedHost),
        mcp,
    );
    let refus = step
        .run(
            &run_info("t-defaut-panne", "s1", Some("alice")),
            config("G_sans_profil", "rends ton verdict"),
            HashMap::new(),
        )
        .await
        .expect_err("une panne d'hôte est le même refus fermé");
    assert!(!refus.retryable, "non retryable : {refus}");
    assert_eq!(refus.message, "no default profile configured");
    assert!(
        !refus.message.contains("host"),
        "aucun texte d'hôte ne traverse : {refus}"
    );
}

// ── Migration `lymaille` 0.4.0 (DSD `DEC-32`) : dépendances des toolsets ──────────────────

/// Modules réservés à l'admin posés par la couture de test : le `Given` du `Scenario` — un
/// module réellement réservé — n'est pas un nom compilé de `lymaille` (la liste brute
/// `raw_admin_only_modules()` de la production, amendement du 2026-12-12, issue #118, ne le
/// porte pas) ; la couture `with_admin_only` le pose comme `inference` et `mcp`, sans changer
/// le chemin de production.
const ADMIN_RESERVE: &[&str] = &["admin_secrets"];

/// Scenario « un toolset à dépendance réservée admin échoue sans exécution » (2026-11-22) :
/// sous un déclencheur non-admin, un toolset du contexte dont une dépendance est réservée à
/// l'admin échoue le step — `StepError` non retryable nommant le module, avant tout tour
/// d'inférence (`check_grants` sur les DÉPENDANCES, DEC-32).
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_a_dependance_reservee_admin_echoue_sans_execution() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_reserve", "fn ping() { 1 }", &["admin_secrets"]),
    )
    .await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_reserve"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider)))).with_admin_only(ADMIN_RESERVE);

    let error = step
        .run(
            &run_info("t-reserve", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un toolset dépendant d'un module réservé admin échoue sous un non-admin");

    assert!(!error.retryable, "le refus est définitif : {error}");
    assert!(
        error.message.contains("module reserved to admins: admin_secrets"),
        "le refus vient de `check_grants` sur les dépendances et nomme le module réservé : \
             {error}"
    );
    assert!(provider.requests().is_empty(), "aucune inférence, aucun tour");
}

/// Scenario « un step subagent refuse à un non-admin un toolset privé qui dépend d'un module
/// brut » (amendement du 2026-12-12, issue #118, DSD `lymaille#DEC-35`) : sous un
/// déclencheur non-admin, un contexte qui nomme son toolset privé dépendant de `host` fait
/// échouer le step avant tout tour — `StepError` non retryable nommant `host`, aucune requête
/// au fournisseur (même règle de liste réservée que l'étape 4 bis de
/// `../lymaille/interactive/assemble.sdd`).
#[tokio::test(flavor = "multi_thread")]
async fn un_step_subagent_refuse_a_un_non_admin_un_toolset_prive_dependant_dun_module_brut() {
    let db = test_db().await;
    let alice = resolve_user(&db, "alice", None)
        .await
        .expect("compte local d'alice");
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_active_toolset_prive(
        &db,
        alice.id,
        &toolset_depends("mon_env", "fn ping() { 1 }", &["host"]),
    )
    .await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["mon_env"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let error = step
        .run(
            &run_info("t-module-brut", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un toolset privé dépendant d'un module brut échoue sous un non-admin");

    assert!(!error.retryable, "le refus est définitif : {error}");
    assert!(
        error.message.contains("host"),
        "le refus nomme le module brut : {error}"
    );
    assert!(provider.requests().is_empty(), "aucune requête au fournisseur");
}

/// Scenario « un toolset du catalogue garde ses dépendances brutes pour un non-admin »
/// (amendement du 2026-12-12, issue #118, DSD `lymaille#DEC-35`) : la liste brute
/// `raw_admin_only_modules()` ne lie que les toolsets **dont le déclencheur est propriétaire**
/// — un toolset `G_…` du catalogue (dépendances choisies par l'admin) conserve ses dépendances
/// brutes pour tous. Sous un déclencheur non-admin, un contexte qui nomme son toolset catalogue
/// `G_env` dépendant de `host` **passe** au step : il s'exécute, atteint le fournisseur et rend
/// sa sortie validée — `check_grants` ne nomme pas `host` (exemption `G_…`/`H_…` de
/// `prepare_run`, même règle que l'étape 4 bis de `../lymaille/interactive/assemble.sdd`).
/// Verrou de non-régression : ce test échoue si l'exemption du catalogue est retirée.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_du_catalogue_dependant_dun_module_brut_passe_au_step_pour_un_non_admin() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_active_toolset(&db, &toolset_depends("G_env", "fn ping() { 1 }", &["host"])).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_env"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-catalogue-brut", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("un toolset du catalogue dépendant d'un module brut passe au step pour un non-admin");

    assert_eq!(output, json!({ "verdict": "ok" }), "la sortie validée est rendue");
    assert!(
        !provider.requests().is_empty(),
        "le step a atteint le fournisseur, aucun refus avant tour"
    );
}

// ── Scenario: un toolset à dépendance amont AdminOnly échoue sans exécution pour un non-admin ──

/// Un `miryad_connectors::query_client::QueryClient` de style hôte : URL et jeton porteur, rien de
/// lu du processus, aucune connexion (le client ne fait que valider sa configuration) — même
/// construction que les tests de `../lymaille/upstream.rs` et de
/// `../lymaille/interactive/assemble.rs`.
#[cfg(feature = "prometheus")]
fn query_client(base_url: &str, token: &str) -> miryad_connectors::query_client::QueryClient {
    use miryad_connectors::query_client::{QueryAuth, QueryClient, QueryClientConfig};
    let config = QueryClientConfig {
        base_url: base_url.to_owned(),
        auth: QueryAuth::Bearer(token.to_owned()),
        ..Default::default()
    };
    QueryClient::new(config).expect("a valid host configuration")
}

/// Scenario « un toolset à dépendance amont `AdminOnly` échoue sans exécution pour un non-admin »
/// (2026-11-23, DSD `lymaille` `DEC-34`, feature `prometheus`) : `upstream` porte un
/// client `prometheus` en `HostAccess::AdminOnly` et un toolset du contexte déclare
/// `prometheus` — sous un déclencheur non-admin le step échoue d'un `StepError` non retryable
/// nommant le module, avant tout tour d'inférence (même forme que le `Scenario` « un toolset à
/// dépendance réservée admin échoue sans exécution »).
#[cfg(feature = "prometheus")]
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_a_dependance_amont_admin_only_echoue_sans_execution_pour_un_non_admin() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_active_toolset(
        &db,
        &toolset_depends(
            "G_prom",
            "import \"prometheus\" as m;\nfn ping() { m::query(\"up\", 0) }",
            &["prometheus"],
        ),
    )
    .await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_prom"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("s3cret")),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::new(UpstreamModules::default().with_prometheus(
                query_client("https://prom.test.invalid", "token-test"),
                HostAccess::AdminOnly,
            )),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(ScriptFactory(Arc::clone(&provider))),
    );

    let error = step
        .run(
            &run_info("t-amont-admin", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un toolset dépendant d'un module amont AdminOnly échoue sous un non-admin");

    assert!(!error.retryable, "le refus est définitif : {error}");
    assert!(
        error.message.contains("module reserved to admins: prometheus"),
        "le refus vient de `check_grants` sur les dépendances et nomme le module amont : {error}"
    );
    assert!(provider.requests().is_empty(), "aucune inférence, aucun tour");
}

/// « Un nom de dépendance absent du registre » (`Must` étape 7, DEC-32) : non retryable
/// « unknown module: <nom> » — le toolset n'est pas monté à moitié, le run ne commence pas.
#[tokio::test(flavor = "multi_thread")]
async fn une_dependance_absente_du_registre_echoue_sans_execution() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_k8s", "import \"k8s\" as k;\nfn pods() { k::list() }", &["k8s"]),
    )
    .await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_k8s"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let error = step
        .run(
            &run_info("t-dependance-inconnue", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("une dépendance absente du registre est un échec définitif");

    assert!(!error.retryable, "l'échec n'est pas retryable : {error}");
    assert_eq!(error.message, "unknown module: k8s");
    assert!(provider.requests().is_empty(), "aucune inférence, aucun tour");
}

/// `Selection::ignored()` → avis (DEC-16, reprise de la règle de
/// `../lymaille/interactive/assemble.rs`) : un nom de la restriction du sous-agent que la
/// liste du contexte ne porte pas n'est jamais ajouté, mais ouvre le premier message de la
/// tâche ; le run aboutit avec les seuls toolsets du contexte.
#[tokio::test(flavor = "multi_thread")]
async fn une_restriction_hors_liste_donne_un_avis() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(
        &db,
        &sub_agent("G_restreint", "tu rends un verdict")
            .with_toolset_restriction(vec!["G_hors_liste".to_owned()]),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-restriction-avis", "s1", Some("alice")),
            config("G_restreint", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("le step aboutit, le nom hors liste n'est qu'un avis");
    assert_eq!(output, json!({ "verdict": "ok" }));

    let requests = provider.requests();
    let first = requests.first().expect("une requête d'inférence est partie");
    assert!(
        first.messages().iter().any(|message| matches!(
            message,
            Message::User { content, .. }
                if content.contains("restricted toolset not listed by the context: G_hors_liste")
        )),
        "l'avis ouvre le premier message de la tâche"
    );
}

/// Contexte lié du step portant les paramètres donnés : le gabarit du prompt les lit.
async fn lier_contexte_avec_parametres(
    db: &DatabaseConnection,
    subject: &str,
    params: &[(&str, serde_json::Value)],
) {
    let mut context = ToolsetContext::new(super::SUBAGENT_CONTEXT_TYPE.to_owned(), ContextLevel::Session)
        .expect("contexte de test");
    for (name, value) in params {
        context = context
            .with_parameter((*name).to_owned(), value.clone())
            .expect("paramètre de test");
    }
    LymailleStores::new(db.clone(), subject)
        .contexts()
        .put_context(&context)
        .await
        .expect("le contexte lié est écrit par son propriétaire");
}

// ── Scenario: le sous-agent reçoit son prompt rendu ----------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn le_sous_agent_recoit_son_prompt_rendu() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    // `note` porte la clé du provider : sans masquage, elle sortirait dans le prompt.
    put_catalog_agent(
        &db,
        &sub_agent(
            "G_sub",
            "Cluster {{context.params.cluster}}, session {{session.agent_id}}, note {{context.params.note}}.",
        ),
    )
    .await;
    lier_contexte_avec_parametres(
        &db,
        "alice",
        &[("cluster", json!("prod-1")), ("note", json!("s3cret"))],
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-prompt-rendu", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect("le sous-agent soumet sa sortie");
    assert_eq!(output, json!({ "verdict": "ok" }));

    let requests = provider.requests();
    let first = requests.first().expect("une requête d'inférence est partie");
    let prompt = first.system_prompt();
    assert!(
        prompt.contains("Cluster prod-1"),
        "le prompt est rendu : {prompt}"
    );
    assert!(
        prompt.contains("session G_sub"),
        "le prompt porte l'agent de la session : {prompt}"
    );
    assert!(!prompt.contains("{{"), "aucun gabarit ne subsiste : {prompt}");
    assert!(
        !prompt.contains("s3cret"),
        "la clé du provider est masquée : {prompt}"
    );
}

// ── Scenario: un gabarit invalide échoue le step sans tour ---------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn un_gabarit_invalide_echoue_le_step_sans_tour() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(
        &db,
        &sub_agent("G_sub", "PROMPT-GABARIT {{context.params.absent}}"),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let error = step
        .run(
            &run_info("t-gabarit-invalide", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("un gabarit invalide échoue le step");

    assert!(
        !error.retryable,
        "l'échec de gabarit n'est pas retryable : {error}"
    );
    assert_eq!(error.message, "system prompt template invalid");
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence n'est partie"
    );
}

// ── Compaction du sous-agent : calquée sur `une_session_au_seuil_de_contexte_compacte_et_continue`

#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_au_seuil_de_contexte_compacte_avec_son_profil() {
    use ::lymaille::ReportedUsage;

    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    // Budget réduit, comme le test de référence : 8 000 tokens de fenêtre, réponse max 100.
    LymailleStores::new(db.clone(), "root")
        .profiles()
        .put_profile(
            &ModelProfile::new(
                "qwen-petit".to_owned(),
                "local".to_owned(),
                "qwen-test".to_owned(),
            )
            .with_context_size(8_000)
            .with_max_response(100),
        )
        .await
        .expect("l'admin écrit le profil au budget réduit");
    put_catalog_agent(
        &db,
        &AgentDefinition::new(
            "G_petit".to_owned(),
            AgentKind::Sub,
            "tu rends un verdict".to_owned(),
        )
        .with_profile("qwen-petit".to_owned())
        .with_output_schema(verdict_schema()),
    )
    .await;
    // Le premier tour rapporte 4 500 tokens de prompt : le tour suivant passe le seuil.
    let premier_tour = InferenceResponse::new(
        Message::assistant("premier".to_owned(), None, Vec::new()),
        Some(ReportedUsage::new(4_500, 10)),
    );
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(premier_tour),
        Ok(final_text("Résumé du début de la conversation.")),
        Ok(pad_call(SUBMIT_OK)),
    ]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-compaction", "s1", Some("alice")),
            config("G_petit", "premier tour"),
            HashMap::new(),
        )
        .await
        .expect("la compaction par le fournisseur de la session laisse le run aboutir");
    assert_eq!(output, json!({ "verdict": "ok" }));

    let requests = provider.requests();
    assert_eq!(
        requests.len(),
        3,
        "premier tour, requête de résumé, réponse du tour suivant"
    );
    assert_eq!(
        requests[1].profile(),
        requests[0].profile(),
        "le résumé part avec le profil du step"
    );
    assert!(
        requests[1].messages().iter().any(|message| matches!(
            message,
            Message::User { content, .. } if content.contains("premier tour")
        )),
        "la requête de résumé porte la transcription de la session"
    );
}

// ── Rejeu : le prompt d'une reprise est celui du premier run (instant de début de session) ──

#[tokio::test(flavor = "multi_thread")]
async fn le_prompt_de_reprise_reste_celui_du_premier_run() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(
        &db,
        &sub_agent("G_sub", "debut {{session.started_at}} agent {{session.agent_id}}"),
    )
    .await;
    let run = run_info("t-prompt-stable", "s1", Some("alice"));

    // Premier run interrompu (`max_turns` 1) : la session est sauvegardée à l'instant du début.
    let first_provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("MARK-PREMIER"))]));
    let first = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&first_provider))));
    let _interrompu = first
        .run(
            &run,
            json!({ "agent": "G_sub", "task": "inspecter", "max_turns": 1 }),
            HashMap::new(),
        )
        .await
        .expect_err("sans résultat soumis le premier run échoue");
    // L'horloge du step n'est pas injectable : une vraie attente d'une seconde et demie garantit
    // qu'un prompt rendu à l'instant courant changerait l'horodatage.
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    // Rejeu sur la même session `wf-…` : la reprise doit rendre le même prompt.
    let replay_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let replay = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&replay_provider))));
    let output = replay
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le rejeu rend le résultat");
    assert_eq!(output, json!({ "verdict": "ok" }));

    let premier = first_provider.requests();
    let reprise = replay_provider.requests();
    let prompt_premier = premier
        .first()
        .expect("le premier run a envoyé une requête")
        .system_prompt();
    let prompt_reprise = reprise
        .first()
        .expect("le rejeu a envoyé une requête")
        .system_prompt();
    assert!(
        !prompt_premier.contains("{{"),
        "le prompt du premier run est rendu : {prompt_premier}"
    );
    assert_eq!(
        prompt_reprise, prompt_premier,
        "le prompt de la reprise est celui du premier run"
    );

    let saved = session_of(&db, "alice", &run)
        .await
        .expect("la session est persistée");
    assert_eq!(
        saved.segments().len(),
        1,
        "aucune frontière de reprise n'est ouverte : un seul segment"
    );
    assert!(
        matches!(saved.segments()[0].boundary(), ::lymaille::BoundaryKind::Start),
        "le seul segment commence au début de session"
    );
}

// ── Rejeu du raisonnement dans le résumé du sous-agent (calque de assemble.rs) ─────────────

#[tokio::test(flavor = "multi_thread")]
async fn le_raisonnement_rejoue_entre_dans_le_resume_du_sous_agent() {
    use ::lymaille::{Reasoning, ReplayMode, ReportedUsage};

    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    LymailleStores::new(db.clone(), "root")
        .profiles()
        .put_profile(
            &ModelProfile::new(
                "qwen-rejeu".to_owned(),
                "local".to_owned(),
                "qwen-test".to_owned(),
            )
            .with_context_size(8_000)
            .with_max_response(100)
            .with_replay(ReplayMode::AllTurns),
        )
        .await
        .expect("l'admin écrit le profil au rejeu du raisonnement");
    put_catalog_agent(
        &db,
        &AgentDefinition::new(
            "G_rejeu".to_owned(),
            AgentKind::Sub,
            "tu rends un verdict".to_owned(),
        )
        .with_profile("qwen-rejeu".to_owned())
        .with_output_schema(verdict_schema()),
    )
    .await;
    let premier_tour = InferenceResponse::new(
        Message::assistant(
            "premier".to_owned(),
            Some(Reasoning::new(
                "qwen-test".to_owned(),
                "raisonnement de test".to_owned(),
            )),
            Vec::new(),
        ),
        Some(ReportedUsage::new(4_500, 10)),
    );
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(premier_tour),
        Ok(final_text("Résumé.")),
        Ok(pad_call(SUBMIT_OK)),
    ]));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));

    let output = step
        .run(
            &run_info("t-rejeu-resume", "s1", Some("alice")),
            config("G_rejeu", "premier tour"),
            HashMap::new(),
        )
        .await
        .expect("la compaction aboutit");
    assert_eq!(output, json!({ "verdict": "ok" }));

    let requests = provider.requests();
    assert!(
        requests.len() >= 2,
        "une requête de résumé est partie : {}",
        requests.len()
    );
    assert!(
        requests[1].messages().iter().any(|message| matches!(
            message,
            Message::User { content, .. }
                if content.contains("reasoning: raisonnement de test")
        )),
        "le raisonnement rejoué figure dans la transcription du résumé"
    );
}

// ── Amendement 2026-12-06, case 2/4 : run délégué (`run_delegated`) ───────────────────────────

/// `Scenario` « un run délégué conclut le collecteur de la requête » : le moteur branche le
/// collecteur de la requête (pas celui construit depuis le schéma) et `run_delegated` rend
/// l'issue brute. Un contexte lié leurre sous le sujet (un toolset au module non compilable)
/// prouve que le run lit le contexte **donné** par la requête, jamais le contexte lié.
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_conclut_le_collecteur_de_la_requete() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Leurre : un contexte `SUBAGENT_CONTEXT_TYPE` lié à `alice` liste un toolset au module non
    // compilable — si le run délégué lisait le contexte lié, l'assemblage échouerait.
    put_active_toolset(&db, &toolset_depends("G_casse", "fn oops( {", &[])).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_casse"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    // Le collecteur de la requête de délégation, construit comme `lymaille` le construit.
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter le leurre".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-1").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };

    let outcome = step
        .run_delegated(req)
        .await
        .expect("le run délégué se mène à son terme");

    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    // Le collecteur de la requête est conclu avec la valeur soumise — pas un collecteur construit
    // depuis le schéma.
    let concluded = collector
        .outcome()
        .expect("le collecteur se lit")
        .expect("le collecteur est conclu");
    assert_eq!(
        concluded.result(),
        Some(&json!({ "verdict": "ok" })),
        "le collecteur de la requête porte le résultat soumis"
    );
    // La session du run est sauvegardée sous le sujet de la session.
    let session_id = SessionId::new("delegue-1").expect("un identifiant non vide est valide");
    let saved = LymailleStores::new(db.clone(), "alice")
        .sessions()
        .load(&session_id)
        .await
        .expect("la session se lit");
    assert!(
        saved.is_some(),
        "la session du run délégué est sauvegardée sous le sujet de la session"
    );
    assert_eq!(provider.requests().len(), 1, "une seule requête d'inférence");
}

/// `Scenario` « l'échec d'assemblage est une erreur sans contenu » : un run délégué dont le
/// contexte donné liste un toolset en échec d'assemblage rend un `StepError` qui ne porte ni le
/// jeton, ni le sujet, ni le nom du sous-agent, ni la tâche.
#[tokio::test(flavor = "multi_thread")]
async fn l_echec_d_assemblage_d_un_run_delegue_est_une_erreur_sans_contenu() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(&db, &toolset_depends("G_casse", "fn oops( {", &[])).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    // Le contexte donné liste le toolset cassé : l'assemblage échoue avant tout tour.
    let mut contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    contexte = contexte
        .with_toolset("G_casse".to_owned())
        .expect("lister un toolset de test est accepté");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "TACHE-SECRETE-DELEGUEE".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-2").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: Some(Zeroizing::new("JETON-SENSIBLE".to_owned())),
        cancel: CancelHandle::new(),
        collector,
    };

    let erreur = step
        .run_delegated(req)
        .await
        .expect_err("un toolset en échec d'assemblage fait échouer le run délégué");

    assert!(
        !erreur.retryable,
        "l'échec n'est pas retryable : {}",
        erreur.message
    );
    assert!(
        erreur.message.starts_with("toolset assembly failed"),
        "le message nomme l'échec d'assemblage : {}",
        erreur.message
    );
    // Ni jeton, ni sujet, ni nom de sous-agent, ni tâche dans l'erreur.
    let tout = format!("{} {:?}", erreur.message, erreur);
    for interdit in ["TACHE-SECRETE-DELEGUEE", "JETON-SENSIBLE", "alice", "G_sub"] {
        assert!(
            !tout.contains(interdit),
            "l'erreur ne doit pas contenir {interdit} : {tout}"
        );
    }
    assert!(
        provider.requests().is_empty(),
        "aucune requête d'inférence avant l'échec"
    );
}

/// `Scenario` « un sous-agent délégué omet le toolset qu'il ne peut pas monter » (tâche 0.11.1) :
/// sous `run_delegated`, un toolset dont une dépendance est absente du registre des capacités est
/// retiré de la liste avant l'assemblage — la tâche s'ouvre sur l'avis « toolset omitted » nommant
/// le toolset et le module, sans autre contenu — et le run aboutit avec l'autre toolset. Le pas de
/// workflow (`run`) sur le même contexte reste un échec non retryable « unknown module ». Le refus
/// d'un module réservé aux administrateurs demandé par un non-admin (`check_grants`, qui précède
/// l'assemblage) reste un refus, jamais une omission : il est verrouillé par
/// `un_run_delegue_refuse_un_module_reserve_admin_pour_un_non_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_delegue_omet_le_toolset_qu_il_ne_peut_pas_monter() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Un toolset sans dépendance (il monte) et un autre dépendant d'un module absent du registre
    // des capacités du sous-agent (il est omit sous `run_delegated`).
    put_active_toolset(&db, &toolset_depends("G_ok", "fn ping() { 1 }", &[])).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_k8s", "import \"k8s\" as k;\nfn pods() { k::list() }", &["k8s"]),
    )
    .await;
    // Le même contexte pour les deux surfaces : listé en lié pour le pas de workflow, donné à la
    // requête pour le run délégué.
    lier_contexte_avec_toolsets(&db, "alice", &["G_ok", "G_k8s"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"G_ok::ping(); result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));

    // Run délégué : le toolset à dépendance absente est omit, le run aboutit avec l'autre.
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit")
        .with_toolset("G_ok".to_owned())
        .expect("lister un toolset de test est accepté")
        .with_toolset("G_k8s".to_owned())
        .expect("lister un toolset de test est accepté");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "TACHE-OMISSION".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-omission").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };
    let outcome = step
        .run_delegated(req)
        .await
        .expect("le run délégué aboutit sans le toolset omis");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    let concluded = collector
        .outcome()
        .expect("le collecteur se lit")
        .expect("le collecteur est conclu");
    assert_eq!(
        concluded.result(),
        Some(&json!({ "verdict": "ok" })),
        "le collecteur porte le résultat soumis"
    );
    // La tâche s'ouvre sur l'avis « toolset omitted » nommant le toolset et le module, sans autre
    // contenu (ni la tâche, ni le sujet).
    let requetes = provider.requests();
    assert_eq!(requetes.len(), 1, "une seule requête d'inférence");
    let premiere = requetes.first().expect("une requête d'inférence");
    let avis = premiere
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::User { content, .. } if content.contains("toolset omitted") => Some(content),
            _ => None,
        })
        .expect("la tâche s'ouvre sur l'avis « toolset omitted »");
    let bloc = avis
        .split("\n\n")
        .next()
        .expect("le bloc d'avis est le premier segment");
    assert!(
        bloc.contains("G_k8s") && bloc.contains("k8s"),
        "l'avis nomme le toolset et le module : {bloc}"
    );
    assert!(
        !bloc.contains("TACHE-OMISSION") && !bloc.contains("alice"),
        "l'avis ne porte aucun autre contenu : {bloc}"
    );

    // Le pas de workflow sur le même contexte : même fixture, échec non retryable
    // « unknown module » — le batch des workflows ne change pas.
    let provider_workflow = Arc::new(ScriptedProvider::new(Vec::new()));
    let step_workflow = step_with(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider_workflow))),
    );
    let error = step_workflow
        .run(
            &run_info("t-omission-workflow", "s1", Some("alice")),
            config("G_sub", "inspecter"),
            HashMap::new(),
        )
        .await
        .expect_err("le pas de workflow reste fatal sur la même fixture");
    assert!(
        !error.retryable,
        "l'échec n'est pas retryable : {}",
        error.message
    );
    assert_eq!(error.message, "unknown module: k8s");
    assert!(
        provider_workflow.requests().is_empty(),
        "aucune inférence, aucun tour"
    );
}

// ── Amendement 2026-12-06, cases 3/4 et 4/4 : droits et contexte, reprise et annulation ────

// ——— Capture des traces (patron des tests de ../auth/mod.rs) : preuve négative sur le texte
// consigné — la trace d'un rôle retiré ne cite ni le rôle, ni le serveur, ni le sujet. ———

#[derive(Clone, Default)]
struct CapturedTraces(Arc<Mutex<Vec<String>>>);

impl CapturedTraces {
    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .expect("verrou de la capture non empoisonné")
            .clone()
    }
}

struct CaptureLayer(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        if !event.metadata().target().starts_with("miryad_core") {
            return;
        }
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        self.0
            .lock()
            .expect("verrou de la capture non empoisonné")
            .push(visitor.finish());
    }
}

#[derive(Default)]
struct MessageVisitor {
    rendered: String,
}

impl MessageVisitor {
    fn finish(&self) -> String {
        self.rendered.clone()
    }
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;

        if !self.rendered.is_empty() {
            self.rendered.push(' ');
        }
        let _ = write!(&mut self.rendered, "{}={value:?}", field.name());
    }
}

fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let captured = CapturedTraces::default();
    let subscriber =
        tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
    let guard = crate::test_trace::set_default(subscriber);
    (guard, captured)
}

/// `Scenario` « le principal est celui du sujet de la session, reconstruit à chaque appel »
/// (case 3/4 (a)) : sous `run_delegated`, un toolset du contexte **donné** dont une dépendance
/// est réservée à l'admin est refusé pour un non-admin (`check_grants` sur les dépendances,
/// liste posée ici par la couture `with_admin_only` ; le toolset étant du catalogue, la liste
/// brute `raw_admin_only_modules()` ne s'y ajoute pas), sans requête au fournisseur ; le même
/// run, une fois le sujet promu admin, aboutit — le principal est reconstruit de la table à
/// chaque appel, jamais mis en cache.
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_refuse_un_module_reserve_admin_pour_un_non_admin() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Le toolset dépend de `resources`, toujours au registre (`base_capabilities`) ; la couture
    // le réserve à l'admin pour ce test.
    put_active_toolset(
        &db,
        &toolset_depends("G_reserve", "fn ping() { 1 }", &["resources"]),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step =
        step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider)))).with_admin_only(&["resources"]);
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    let contexte = contexte
        .with_toolset("G_reserve".to_owned())
        .expect("lister un toolset de test est accepté");

    // Run 1 : alice non-admin — le toolset dépend d'un module réservé, refusé avant tout tour.
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-droits").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };
    let erreur = step
        .run_delegated(req)
        .await
        .expect_err("un toolset dépendant d'un module réservé échoue pour un non-admin");
    assert!(!erreur.retryable, "le refus est définitif : {}", erreur.message);
    assert!(
        erreur.message.contains("module reserved to admins: resources"),
        "le refus vient de `check_grants` sur les dépendances et nomme le module : {}",
        erreur.message
    );
    assert!(
        provider.requests().is_empty(),
        "aucune requête au fournisseur avant le refus"
    );

    // Run 2 : alice promue admin — le principal est reconstruit de la table, le même run aboutit.
    user(&db, "alice", true).await;
    let contexte_admin = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    let contexte_admin = contexte_admin
        .with_toolset("G_reserve".to_owned())
        .expect("lister un toolset de test est accepté");
    let req_admin = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-droits").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte_admin),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };
    let outcome = step
        .run_delegated(req_admin)
        .await
        .expect("le run délégué aboutit une fois le sujet promu admin");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    assert_eq!(provider.requests().len(), 1, "une seule requête d'inférence");
}

/// `Scenario` « la liste des toolsets vient du contexte donné » (case 3/4 (b)) : sous
/// `run_delegated`, les toolsets du run sont ceux du `ToolsetContext` **donné** par la requête
/// (`select_toolsets`), jamais du contexte lié `SUBAGENT_CONTEXT_TYPE`. Un contexte lié leurre
/// listant un AUTRE toolset prouve la distinction : si le run lisait le contexte lié, le
/// toolset du contexte donné ne serait pas présenté et le script échouerait.
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_lit_les_toolsets_du_contexte_donnes() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(&db, &toolset_depends("G_donnes", "fn ping() { 1 }", &[])).await;
    put_active_toolset(&db, &toolset_depends("G_lies", "fn ping() { 1 }", &[])).await;
    // Leurre : le contexte lié `SUBAGENT_CONTEXT_TYPE` liste un autre toolset actif.
    lier_contexte_avec_toolsets(&db, "alice", &["G_lies"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"G_donnes::ping(); result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))));
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    let contexte = contexte
        .with_toolset("G_donnes".to_owned())
        .expect("lister un toolset de test est accepté");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-outils").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };

    let outcome = step
        .run_delegated(req)
        .await
        .expect("le run délégué aboutit avec le toolset du contexte donné");

    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    let concluded = collector
        .outcome()
        .expect("le collecteur se lit")
        .expect("le collecteur est conclu");
    assert_eq!(
        concluded.result(),
        Some(&json!({ "verdict": "ok" })),
        "le collecteur porte le résultat soumis"
    );
}

/// `Scenario` « un rôle MCP en auth `forward` utilise le jeton donné » (case 3/4 (c)) : sous
/// `run_delegated`, un rôle `forward` monte avec le jeton interactif que la requête donne
/// (`DelegatedRun.token`), prioritaire sur celui de l'hôte ; le connecteur relève ce jeton.
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_monte_un_role_forward_avec_le_jeton_donnes() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur(&db, "srv_fwd_donnes", "forward", json!(["all"])).await;
    put_active_toolset(&db, &toolset_sandbox()).await;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"G_sandbox_outils::ping(); result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let mut contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    contexte = contexte
        .with_toolset("G_sandbox_outils".to_owned())
        .expect("lister un toolset de test est accepté");
    contexte = contexte
        .with_role("sandbox".to_owned(), "srv_fwd_donnes".to_owned())
        .expect("liaison role-serveur de test");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-jeton-donne").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: Some(Zeroizing::new("JETON-DONNE-DELEGUE".to_owned())),
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };

    let outcome = step
        .run_delegated(req)
        .await
        .expect("le jeton donné monte le serveur forward");

    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    assert_eq!(spy.montes(), vec!["https://mcp.example/".to_owned()]);
    // Listage au montage puis un appel d'outil : deux relevés porteurs — le jeton donné est
    // bien celui que le connecteur relève.
    assert_eq!(spy.releves(), vec![("https://mcp.example/".to_owned(), true); 2]);
}

/// `Scenario` « un rôle MCP en auth `forward` utilise le jeton de l'hôte » (case 3/4 (c)) :
/// sous `run_delegated`, sans jeton donné, un rôle `forward` monte avec le jeton que fournit
/// l'hôte (`LymailleHost::forward_token`), consulté une fois au montage.
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_monte_un_role_forward_avec_le_jeton_de_l_hote() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur(&db, "srv_fwd_hote", "forward", json!(["all"])).await;
    put_active_toolset(&db, &toolset_sandbox()).await;
    let hote = Arc::new(HoteJeton {
        rendu: RenduJeton::Fourni,
        appels: AtomicUsize::new(0),
    });
    let shared: SharedHost = Arc::clone(&hote) as SharedHost;
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"G_sandbox_outils::ping(); result::submit(#{ verdict: "ok" })"#,
    ))]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        Some(shared),
        mcp,
    );
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let mut contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    contexte = contexte
        .with_toolset("G_sandbox_outils".to_owned())
        .expect("lister un toolset de test est accepté");
    contexte = contexte
        .with_role("sandbox".to_owned(), "srv_fwd_hote".to_owned())
        .expect("liaison role-serveur de test");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-jeton-hote").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };

    let outcome = step
        .run_delegated(req)
        .await
        .expect("le jeton de l'hôte monte le serveur forward");

    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );
    assert_eq!(spy.montes(), vec!["https://mcp.example/".to_owned()]);
    assert_eq!(spy.releves(), vec![("https://mcp.example/".to_owned(), true); 2]);
    // Une seule consultation de l'hôte : au montage, jamais par appel d'outil.
    assert_eq!(hote.appels.load(Ordering::SeqCst), 1);
}

/// `Scenario` « un rôle MCP en auth `forward` sans jeton est retiré avec une trace » (case 3/4
/// (c), DSD `DEC-5` (e)) : sous `run_delegated`, un rôle `forward` sans jeton donné ni fourni
/// par l'hôte est **retiré** (le run se mène à son terme), avec une trace fixe qui ne cite ni
/// le rôle, ni le serveur, ni le sujet.
#[test]
fn un_run_delegue_retire_un_role_forward_sans_jeton() {
    // Pas de capture de traces ici : couplée à ce run (base de test et runtime), la capture par
    // subscriber local se bloquait dans la suite `workflow::` complète dès que le test de
    // `rhai_step.rs` avait installé un subscriber global. La trace est prouvée à part, par
    // `la_trace_de_retrait_est_fixe_et_sans_contenu`.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("le runtime de test se construit")
        .block_on(async {
            let db = test_db().await;
            user(&db, "alice", false).await;
            user(&db, "root", true).await;
            wire_catalog(&db).await;
            put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
            inserer_serveur(&db, "srv_sans_jeton", "forward", json!(["all"])).await;
            let spy = Arc::new(SpyMcp::default());
            let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
            let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
            let step = step_with_seams(
                db.clone(),
                Arc::new(ScriptFactory(Arc::clone(&provider))),
                None,
                mcp,
            );
            let collector = Arc::new(
                ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
                    .expect("le schéma de test se compile"),
            );
            // Le contexte donné ne porte QUE le rôle forward, sans toolset : sans jeton ni hôte, le
            // rôle est retiré et le run se mène à son terme avec la seule soumission.
            let contexte = ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                .expect("le contexte de test se construit");
            let contexte = contexte
                .with_role("role_sans_jeton".to_owned(), "srv_sans_jeton".to_owned())
                .expect("liaison role-serveur de test");
            let req = DelegatedRun {
                agent: "G_sub".to_owned(),
                task: "inspecter".to_owned(),
                subject: "alice".to_owned(),
                session_id: SessionId::new("delegue-sans-jeton").expect("un identifiant non vide est valide"),
                parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
                context: Some(contexte),
                token: None,
                cancel: CancelHandle::new(),
                collector: Arc::clone(&collector),
            };

            let outcome = step
                .run_delegated(req)
                .await
                .expect("le rôle sans jeton est retiré, le run se mène à son terme");

            assert!(
                matches!(outcome.status(), SubagentStatus::Valid),
                "le run conclut valide : {outcome:?}"
            );
            assert!(spy.montes().is_empty(), "aucun connecteur sans jeton");
        });
}

/// `Scenario` « le rôle forward retiré laisse une trace fixe » (case 3/4 (c)) : la trace est un
/// message constant, sans champ — ni le rôle, ni le serveur, ni le sujet.
#[test]
fn la_trace_de_retrait_est_fixe_et_sans_contenu() {
    let (_guard, captured) = capture_traces();
    super::warn_role_dropped();
    let lignes = captured.lines();
    assert_eq!(lignes.len(), 1, "une seule trace : {lignes:?}");
    assert!(
        lignes
            .iter()
            .any(|ligne| ligne.contains("mcp role dropped: forward auth has no token")),
        "le message est celui du contrat : {lignes:?}"
    );
    for interdit in ["role_sans_jeton", "srv_sans_jeton", "alice"] {
        assert!(
            !lignes.iter().any(|ligne| ligne.contains(interdit)),
            "aucune trace ne cite {interdit} : {lignes:?}"
        );
    }
}

/// `Scenario` « un run délégué repris reprend la session sauvegardée » (case 4/4) : un run
/// délégué dont la session existe déjà (`restore_or_new`) la reprend, avec les avis de
/// provenance habituels — un changement d'empreinte de la définition ouvre la tâche de l'avis
/// « the agent definition changed since the session was saved ».
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_reprend_la_session_sauvegardee() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;

    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Run 1 : un tour texte seul — la session est sauvegardée avec la réponse assistant marquée.
    let provider_un = Arc::new(ScriptedProvider::new(vec![Ok(final_text("MARK-TOUR-SAUVAGE"))]));
    let step_un = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider_un))));
    let collecteur_un = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let session_id = SessionId::new("delegue-reprise").expect("un identifiant non vide est valide");
    let req_un = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: session_id.clone(),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(
            ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                .expect("le contexte de test se construit"),
        ),
        token: None,
        cancel: CancelHandle::new(),
        collector: collecteur_un,
    };
    let outcome_un = step_un
        .run_delegated(req_un)
        .await
        .expect("le run délégué se mène à son terme");
    assert!(
        !matches!(outcome_un.status(), SubagentStatus::Valid),
        "le run 1 ne conclut pas valide (script épuisé) : {outcome_un:?}"
    );

    // La définition change (empreinte) : la reprise porte l'avis de provenance habituel.
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict, version deux")).await;

    // Run 2 : même identifiant de session — la session sauvegardée est reprise, avec un
    // collecteur neuf (celui de la requête).
    let provider_deux = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step_deux = step_with(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider_deux))));
    let collecteur_deux = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let req_deux = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id,
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(
            ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                .expect("le contexte de test se construit"),
        ),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collecteur_deux),
    };
    let outcome_deux = step_deux
        .run_delegated(req_deux)
        .await
        .expect("la reprise se mène à son terme");
    assert!(
        matches!(outcome_deux.status(), SubagentStatus::Valid),
        "la reprise conclut valide : {outcome_deux:?}"
    );
    let concluded = collecteur_deux
        .outcome()
        .expect("le collecteur se lit")
        .expect("le collecteur est conclu");
    assert_eq!(
        concluded.result(),
        Some(&json!({ "verdict": "ok" })),
        "le collecteur porte le résultat soumis"
    );
    let requests_deux = provider_deux.requests();
    assert_eq!(requests_deux.len(), 1, "un seul tour d'inférence à la reprise");
    let messages = requests_deux.first().expect("une requête d'inférence").messages();
    assert!(
        messages.iter().any(|message| matches!(
            message,
            Message::Assistant { content, .. } if content.contains("MARK-TOUR-SAUVAGE")
        )),
        "la réponse assistant sauvegardée figure dans la reprise"
    );
    assert!(
        messages.iter().any(|message| matches!(
            message,
            Message::User { content, .. }
                if content.contains("the agent definition changed since the session was saved")
        )),
        "l'avis de provenance du changement de définition ouvre la tâche reprise"
    );
}

/// `Scenario` « l'annulation de la requête interrompt un run délégué » (case 4/4) : l'annulation
/// de la `CancelHandle` de la requête interrompt `run_batch` sans résultat accepté — le collecteur
/// est conclu `Cancelled`, sans résultat.
#[tokio::test(flavor = "multi_thread")]
async fn l_annulation_de_la_requete_interrompt_un_run_delegue() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Une inférence qui ne revient jamais : seul l'annulation peut interrompre le run.
    let step = step_with(db.clone(), Arc::new(HangFactory));
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let cancel = CancelHandle::new();
    let cancel_tache = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        cancel_tache.cancel();
    });
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-annule").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(
            ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                .expect("le contexte de test se construit"),
        ),
        token: None,
        cancel,
        collector: Arc::clone(&collector),
    };

    let outcome = step
        .run_delegated(req)
        .await
        .expect("le run délégué se mène à son terme (annulé)");
    assert!(
        matches!(outcome.status(), SubagentStatus::Cancelled),
        "le run est annulé : {outcome:?}"
    );
    let concluded = collector
        .outcome()
        .expect("le collecteur se lit")
        .expect("le collecteur est conclu");
    assert!(
        concluded.result().is_none(),
        "un run annulé n'a pas de résultat accepté"
    );
}

// ── 0.14.0 : sauvegarde à chaque étape des sous-agents délégués ──────────────────────────────

/// Fixture du `Scenario` « la sous-conversation se lit pendant le tour » (0.14.0) : répond à la
/// première requête par un appel d'outil puis se bloque à la suivante — le run « travaille
/// encore ». L'arrivée de la deuxième requête est le signal que la première itération est
/// terminée : l'appel d'outil et son résultat sont dans l'état, et la sauvegarde d'étape (quand
/// le runner est configuré avec `TurnConfig::with_step_save`) a été faite avant la requête
/// suivante.
struct PremierPuisBlocage {
    /// Script du premier appel d'outil — exécuté par le pad, ne soumet jamais.
    script: String,
    /// La première requête a déjà reçu sa réponse.
    deja: AtomicBool,
    /// Canal qui signale l'arrivée de la deuxième requête (émis une seule fois).
    arrivee: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl PremierPuisBlocage {
    /// La fixture et son signal d'arrivée : le récepteur se conclut quand la deuxième requête
    /// arrive.
    fn new(script: &str) -> (Arc<Self>, tokio::sync::oneshot::Receiver<()>) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let fixture = Arc::new(Self {
            script: script.to_owned(),
            deja: AtomicBool::new(false),
            arrivee: Mutex::new(Some(sender)),
        });
        (fixture, receiver)
    }
}

impl DynInference for PremierPuisBlocage {
    fn complete_dyn(
        &self,
        _request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        if self.deja.swap(true, Ordering::SeqCst) {
            // La première itération est terminée : l'appel d'outil et son résultat sont dans
            // l'état, la sauvegarde d'étape a eu lieu avant cette requête.
            if let Some(sender) = self
                .arrivee
                .lock()
                .expect("le verrou du signal n'est pas empoisonné")
                .take()
            {
                let _ = sender.send(());
            }
            // Le run « travaille encore » : seul l'annulation du tour l'interrompt (même forme
            // que `HangInference`, du `Scenario` du plafond et de la case 4/4).
            Box::pin(std::future::pending::<Result<InferenceResponse, InferenceError>>())
        } else {
            Box::pin(std::future::ready(Ok(pad_call(&self.script))))
        }
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }
}

/// Fabrique de la fixture : le même provider à chaque run du step (même forme que `ScriptFactory`).
struct FabriquePremierPuisBlocage(Arc<PremierPuisBlocage>);

impl InferenceFactory for FabriquePremierPuisBlocage {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        let provider: Arc<dyn DynInference> = self.0.clone();
        provider
    }
}

/// `Scenario` « la sous-conversation se lit pendant le tour » (0.14.0) : le sous-agent délégué a
/// exécuté un premier appel d'outil et travaille encore — l'historique de sa session, relu dans
/// le magasin **pendant** le tour, porte déjà la tâche et cet appel avec son résultat : le runner
/// est configuré avec `TurnConfig::with_step_save` (`lymaille` 0.11.0). Le step de workflow ne
/// change pas : la sauvegarde d'étape est une entrée propre à `AgentRun`, fausse pour lui.
#[tokio::test(flavor = "multi_thread")]
async fn la_sous_conversation_se_lit_pendant_le_tour() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // La première requête reçoit un appel d'outil qui ne soumet jamais ; la suivante se bloque :
    // le run « travaille encore » quand le magasin est relu.
    let (fournisseur, signal) =
        PremierPuisBlocage::new("memory_session::create(\"notes\", \"titre\", \"corps-session\")");
    let step = step_with(
        db.clone(),
        Arc::new(FabriquePremierPuisBlocage(Arc::clone(&fournisseur))),
    );
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let session_id = SessionId::new("delegue-lit").expect("un identifiant non vide est valide");
    let cancel = CancelHandle::new();
    let cancel_observation = cancel.clone();
    let db_observation = db.clone();
    let session_observation = session_id.clone();
    let observation = async move {
        // L'arrivée de la deuxième requête prouve que la première itération est terminée :
        // l'appel d'outil et son résultat sont dans l'état, la sauvegarde d'étape a eu lieu avant.
        tokio::time::timeout(Duration::from_secs(30), signal)
            .await
            .expect("la deuxième requête d'inférence arrive")
            .expect("le signal d'arrivée est envoyé");
        // Le run travaille encore : le magasin est relu pendant le tour.
        let lue = LymailleStores::new(db_observation, "alice")
            .sessions()
            .load(&session_observation)
            .await
            .expect("la session se lit");
        let sauvee =
            lue.expect("la session est lisible dans le magasin pendant le tour (sauvegarde à chaque étape)");
        let messages = sauvee.history().messages();
        assert!(
            messages.iter().any(|message| matches!(
                message,
                Message::User { content, .. } if content.contains("TACHE-LUE-PENDANT-LE-TOUR")
            )),
            "l'historique porte la tâche : {messages:?}"
        );
        assert!(
            messages.iter().any(|message| matches!(
                message,
                Message::Assistant { tool_calls, .. }
                    if tool_calls.iter().any(|call| call.name() == RHAI_PAD_TOOL)
            )),
            "l'historique porte le premier appel d'outil : {messages:?}"
        );
        assert!(
            messages.iter().any(|message| matches!(
                message,
                Message::ToolResult { tool, .. } if tool == RHAI_PAD_TOOL
            )),
            "l'historique porte le résultat de l'appel : {messages:?}"
        );
        // L'observation est faite : le run est annulé pour qu'il puisse se mener à son terme.
        cancel_observation.cancel();
    };
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "TACHE-LUE-PENDANT-LE-TOUR".to_owned(),
        subject: "alice".to_owned(),
        session_id: session_id.clone(),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(
            ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                .expect("le contexte de test se construit"),
        ),
        token: None,
        cancel,
        collector,
    };
    let outcome = tokio::join!(step.run_delegated(req), observation)
        .0
        .expect("le run délégué se mène à son terme");
    assert!(
        matches!(outcome.status(), SubagentStatus::Cancelled),
        "le run annulé après l'observation se mène à son terme : {outcome:?}"
    );
}

// ── Amendement 2026-12-06, case 5/5 : nom du contexte des rôles MCP ────────────────────────

/// Hôte factice de la case 5/5 : consigne le `context` de chaque [`McpRequest`] reçu en
/// `resolve_mcp` et ne pourvoit rien (`Unprovided`) — la liaison retombe sur la table, le
/// montage réussit et le nom consigné est celui sous lequel le rôle a été monté.
#[derive(Default)]
struct HoteConsigneur {
    contextes: Mutex<Vec<String>>,
}

impl HoteConsigneur {
    fn contextes(&self) -> Vec<String> {
        self.contextes
            .lock()
            .expect("verrou du consigneur non empoisonné")
            .clone()
    }
}

#[async_trait::async_trait]
impl LymailleHost for HoteConsigneur {
    async fn resolve_mcp(
        &self,
        request: &McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<McpDecision, HostError> {
        self.contextes
            .lock()
            .expect("verrou du consigneur non empoisonné")
            .push(request.context.to_owned());
        Ok(McpDecision::Unprovided)
    }
}

/// Case 5/5 : les rôles MCP se montent sous le **nom du `ToolsetContext` donné** pour un run
/// délégué (`ContextSource::Given`, comme l'assemblage interactif) et sous
/// [`SUBAGENT_CONTEXT_TYPE`] pour le pas de workflow (`ContextSource::SubagentType`,
/// comportement inchangé). L'hôte factice voit le nom sous lequel chaque rôle a été monté.
#[tokio::test(flavor = "multi_thread")]
async fn les_roles_mcp_se_montent_sous_le_nom_du_contexte_donne() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_ctx").await;
    let hote = Arc::new(HoteConsigneur::default());
    let shared: SharedHost = hote.clone();
    let spy = Arc::new(SpyMcp::default());
    let mcp: Arc<dyn McpConnectorFactory> = spy.clone();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call(SUBMIT_OK)),
        Ok(pad_call(SUBMIT_OK)),
    ]));
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        Some(shared),
        mcp,
    );

    // Phase 1 — run délégué : le contexte donné par la requête porte le rôle.
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let mut contexte = ToolsetContext::new("ctx_delegue".to_owned(), ContextLevel::Session)
        .expect("le contexte de test se construit");
    contexte = contexte
        .with_role("sandbox".to_owned(), "srv_ctx".to_owned())
        .expect("liaison role-serveur de test");
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "inspecter".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-ctx-nom").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: Some(contexte),
        token: None,
        cancel: CancelHandle::new(),
        collector: Arc::clone(&collector),
    };
    let outcome = step
        .run_delegated(req)
        .await
        .expect("le run délégué se mène à son terme");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run conclut valide : {outcome:?}"
    );

    // Phase 2 — pas de workflow : le contexte lié est celui de SUBAGENT_CONTEXT_TYPE.
    lier_contexte(&db, "alice", &[("sandbox", "srv_ctx")]).await;
    let run = run_info("t-ctx-nom", "s1", Some("alice"));
    let output = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le pas de workflow se mène à son terme");
    assert_eq!(output, json!({ "verdict": "ok" }));

    // L'hôte a vu le nom du contexte donné pour le run délégué, puis SUBAGENT_CONTEXT_TYPE
    // pour le pas de workflow — jamais l'inverse.
    assert_eq!(
        hote.contextes(),
        vec!["ctx_delegue".to_owned(), SUBAGENT_CONTEXT_TYPE.to_owned()],
        "les rôles se montent sous le nom du contexte donné, puis sous le type du workflow"
    );
}

// ── Scenario: un step de workflow voit les toolsets ajoutés pour son propriétaire (issue #116) ──

/// Hôte fixture du `Scenario` de l'issue #116 côté workflow (DSD `DEC-36`) : ajoute `G_extra`
/// au contexte des sous-agents (`SUBAGENT_CONTEXT_TYPE`) pour `alice` seulement.
struct HoteAjouteExtra;

#[async_trait::async_trait]
impl LymailleHost for HoteAjouteExtra {
    async fn context_toolsets(
        &self,
        context: &str,
        caller: &CallerPrincipal,
    ) -> Result<Vec<String>, HostError> {
        if context == SUBAGENT_CONTEXT_TYPE && caller.subject == "alice" {
            Ok(vec!["G_extra".to_owned()])
        } else {
            Ok(vec![])
        }
    }
}

/// `Scenario` « un step de workflow voit les toolsets ajoutés pour son propriétaire » (issue
/// #116, DSD `DEC-36`) : l'hôte ajoute `G_extra` au contexte des sous-agents pour `alice` ; seul
/// le sous-agent d'`alice` monte `G_extra`, celui de `bob` non (rien ajouté pour lui).
#[tokio::test(flavor = "multi_thread")]
async fn un_step_de_workflow_voit_les_toolsets_ajoutes_pour_son_proprietaire() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "bob", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    put_active_toolset(&db, &toolset_depends("G_extra", "fn ping() { 1 }", &[])).await;
    // Les contextes des sous-agents d'`alice` et de `bob` sont vides : c'est l'hôte qui ajoute
    // `G_extra`, pour `alice` seulement.
    lier_contexte_avec_toolsets(&db, "alice", &[], &[]).await;
    lier_contexte_avec_toolsets(&db, "bob", &[], &[]).await;
    let hote: SharedHost = Arc::new(HoteAjouteExtra);
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(SpyMcp::default());

    // Run d'`alice` : le sous-agent monte `G_extra` ajouté par l'hôte.
    let alice_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let alice_step = step_with_host(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&alice_provider))),
        Arc::clone(&hote),
        Arc::clone(&mcp),
    );
    let alice_run = run_info("t-116-alice", "s1", Some("alice"));
    let output = alice_step
        .run(&alice_run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le run d'alice aboutit");
    assert_eq!(output, json!({ "verdict": "ok" }));
    let alice_saved = session_of(&db, "alice", &alice_run)
        .await
        .expect("la session d'alice est sauvegardée");
    assert!(
        alice_saved.toolset_versions().contains_key("G_extra"),
        "le sous-agent d'alice monte G_extra ajouté par l'hôte : {:?}",
        alice_saved.toolset_versions()
    );

    // Run de `bob` : l'hôte n'ajoute rien pour lui, il ne monte pas `G_extra`.
    let bob_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let bob_step = step_with_host(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&bob_provider))),
        Arc::clone(&hote),
        Arc::clone(&mcp),
    );
    let bob_run = run_info("t-116-bob", "s1", Some("bob"));
    let output = bob_step
        .run(&bob_run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le run de bob aboutit");
    assert_eq!(output, json!({ "verdict": "ok" }));
    let bob_saved = session_of(&db, "bob", &bob_run)
        .await
        .expect("la session de bob est sauvegardée");
    assert!(
        !bob_saved.toolset_versions().contains_key("G_extra"),
        "le sous-agent de bob ne monte pas G_extra (rien ajouté pour lui) : {:?}",
        bob_saved.toolset_versions()
    );
}

// ── Issue #116 (DSD `DEC-36`) : une panne de l'hôte échoue le step ─────────────────────────

/// Hôte fixture de la panne de l'hôte (issue #116) : `context_toolsets` échoue d'un
/// `HostError` — erreur sans contenu, dont rien ne doit traverser.
struct HoteEnPanneToolsets;

#[async_trait::async_trait]
impl LymailleHost for HoteEnPanneToolsets {
    async fn context_toolsets(
        &self,
        _context: &str,
        _caller: &CallerPrincipal,
    ) -> Result<Vec<String>, HostError> {
        Err(HostError)
    }
}

/// Issue #116 (DSD `DEC-36`) : une panne de l'hôte échoue le step — le contexte lié existe,
/// l'hôte échoue sur `context_toolsets` pour le sujet du run ; le step rend une `StepError`
/// avant tout tour, aucune requête d'inférence ne part. Le texte est la phrase fixe de la
/// crate, jamais un texte d'hôte (`HostError` est sans contenu).
#[tokio::test(flavor = "multi_thread")]
async fn une_panne_de_lhote_echoue_le_step() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Le contexte lié existe (liste vide) : l'hôte est consulté (issue #116) et échoue.
    lier_contexte_avec_toolsets(&db, "alice", &[], &[]).await;
    let hote: SharedHost = Arc::new(HoteEnPanneToolsets);
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(SpyMcp::default());
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let step = step_with_host(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        Arc::clone(&hote),
        Arc::clone(&mcp),
    );
    let run = run_info("t-116-panne", "s1", Some("alice"));
    let error = step
        .run(&run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect_err("une panne de l'hôte échoue le step");
    assert!(
        error.message.contains("host context toolsets failed"),
        "l'échec nomme la cause fixe de la crate, sans texte d'hôte : {}",
        error.message
    );
    assert!(
        provider.requests().is_empty(),
        "aucune inférence : le step échoue avant tout tour"
    );
}

/// Requête minimale pour les Scenarios #147 : le provider factice ne lit que le fragment et la réponse.
fn request_pour_stream() -> InferenceRequest {
    let profile = ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
        .with_context_size(262_144)
        .resolve(None)
        .expect("le profil de test se resout");
    InferenceRequest::new(
        profile,
        String::new(),
        vec![::lymaille::Message::user("bonjour".to_owned())],
        Vec::new(),
        vec![None],
    )
}

/// Provider dont `complete` doit rester inutilisé : seul `stream` renvoie l'erreur du Scenario #147.
struct StreamErrorProvider;

impl ::lymaille::InferenceProvider for StreamErrorProvider {
    fn complete(
        &self,
        _request: InferenceRequest,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send {
        std::future::ready(Ok(final_text("complete ne doit pas etre appele")))
    }

    fn stream<F>(
        &self,
        _request: InferenceRequest,
        _fragments: F,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send
    where
        F: FnMut(&str) + Send,
    {
        std::future::ready(Err(InferenceError::new(
            ::lymaille::ErrorClass::ContextOverflow,
            "erreur de stream factice".to_owned(),
        )))
    }
}

/// Scenario « le stream du sous-agent délègue les fragments du provider » (issue #147).
#[tokio::test]
async fn le_stream_delegue_les_fragments_du_provider() {
    let response = final_text("alpha beta gamma");
    let inner: Arc<dyn DynInference> = Arc::new(
        ScriptedProvider::new(vec![Ok(response.clone())]).with_fragments(vec![vec![
            "alpha".to_owned(),
            "beta".to_owned(),
            "gamma".to_owned(),
        ]]),
    );
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment.to_owned());
    })
    .await;

    assert_eq!(
        fragments,
        vec!["alpha", "beta", "gamma"],
        "les fragments sont transmis separement et dans leur ordre d'emission"
    );
    assert_eq!(
        result.expect("la reponse du provider est retournee"),
        response,
        "la reponse complete est retournee sans transformation"
    );
}

/// Scenario « une erreur du stream du sous-agent est propagee » (issue #147).
#[tokio::test]
async fn une_erreur_du_stream_est_propagee() {
    let inner: Arc<dyn DynInference> = Arc::new(StreamErrorProvider);
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment.to_owned());
    })
    .await;
    let error = result.expect_err("l'erreur du provider stream est propagee");

    assert_eq!(error.class(), ::lymaille::ErrorClass::ContextOverflow);
    assert_eq!(error.message(), "erreur de stream factice");
    assert!(
        fragments.is_empty(),
        "aucun callback n'est invoque sur une erreur de stream"
    );
}

/// Scenario « le flux typé du sous-agent garde l'ordre du provider » (amendement du
/// 2026-12-23) : les fragments typés du provider traversent l'adaptateur du step séparément
/// et dans leur ordre d'émission, sans le repli agrégé qui émettrait tout le raisonnement
/// après le texte.
#[tokio::test]
async fn le_flux_typed_du_sous_agent_garde_lordre_du_provider() {
    let response = final_text("alpha beta gamma");
    let fragments_attendus = vec![
        ::lymaille::InferenceFragment::Reasoning("r1".to_owned()),
        ::lymaille::InferenceFragment::Text("t1".to_owned()),
        ::lymaille::InferenceFragment::Reasoning("r2".to_owned()),
    ];
    let inner: Arc<dyn DynInference> = Arc::new(
        ScriptedProvider::new(vec![Ok(response.clone())])
            .with_typed_fragments(vec![fragments_attendus.clone()]),
    );
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream_events(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment);
    })
    .await;

    assert_eq!(
        fragments, fragments_attendus,
        "les fragments typés sont transmis séparément et dans l'ordre d'émission du provider"
    );
    assert!(
        result.is_ok(),
        "la réponse du provider est retournée sans transformation"
    );
}

// ── Tâche 2026-12-24 (`../../lymaille/secret.sdd`) : le sujet du déclencheur passe au
//    résolveur de secret ────────────────────────────────────────────────────────────────────

/// Résolveur qui enregistre les `subject` reçus par `resolve_for` et rend une clé par sujet
/// (motif du Scenario « le propriétaire de la session atteint le résolveur » de
/// `../../lymaille/secret.sdd`) ; `resolve` seul échoue — seule la passe qui porte le sujet
/// satisfait le contrat.
#[derive(Default)]
struct ResolveurParSujet {
    sujets: Mutex<Vec<String>>,
}

impl ResolveurParSujet {
    fn sujets(&self) -> Vec<String> {
        self.sujets.lock().expect("verrou du résolveur par sujet").clone()
    }
}

#[::async_trait::async_trait]
impl SecretResolver for ResolveurParSujet {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
        Err(LymailleError::SecretUnresolved(reference.to_owned()))
    }

    async fn resolve_for(&self, _reference: &str, subject: &str) -> Result<Zeroizing<String>, LymailleError> {
        self.sujets
            .lock()
            .expect("verrou du résolveur par sujet")
            .push(subject.to_owned());
        Ok(Zeroizing::new(format!("cle-{subject}")))
    }
}

/// Tâche 2026-12-24 (`../../lymaille/secret.sdd`) : tout appel de résolution fait pour le
/// compte d'un utilisateur passe le `subject` du propriétaire du run — ici le sous-agent de
/// workflow résout le secret du provider **sous le sujet du déclencheur** (`resolve_for`,
/// jamais `resolve` nu).
#[tokio::test(flavor = "multi_thread")]
async fn le_secret_du_provider_passe_le_sujet_du_declencheur() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
    let resolveur = Arc::new(ResolveurParSujet::default());
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db: db.clone(),
            secrets: Arc::clone(&resolveur) as Arc<dyn SecretResolver>,
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(ScriptFactory(Arc::clone(&provider))),
    );
    let run = run_info("t-sujet-secret", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le sous-agent soumet sa sortie");

    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(
        resolveur.sujets(),
        vec!["alice".to_owned()],
        "le sujet du déclencheur atteint le résolveur du secret du provider"
    );
}

// ── Tâche 0.13.0 : images des outils dans un pas d'agent ────────────────────────────────

/// Fabrique MCP des images d'outils du pas d'agent (Scenario « les images d'un outil sont dites
/// non visibles dans un pas », `./subagent_step.sdd`, tâche 0.13.0) : chaque connecteur rendu
/// liste un outil `ping` et le rend avec une image PNG **apart** de sa valeur.
#[derive(Default)]
struct ImageSpyMcp;

impl McpConnectorFactory for ImageSpyMcp {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        Arc::new(ImageSpyConnector)
    }
}

/// Connecteur espion des images d'outils du pas d'agent : sans réseau,
/// `call_tool_with_images` rend la valeur et une image PNG.
struct ImageSpyConnector;

impl McpLister for ImageSpyConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Ok(vec![McpTool::new(
            "ping",
            "le ping",
            json!({"type": "object"}),
        )]))
    }
}

impl McpConnector for ImageSpyConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Ok(json!({"pong": true})))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    fn call_tool_with_images(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<(serde_json::Value, Vec<::lymaille::ImageData>), McpError>> + Send {
        let octets: Vec<u8> = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]
            .iter()
            .copied()
            .chain(b"une capture".iter().copied())
            .collect();
        std::future::ready(Ok((
            json!({"pong": true}),
            vec![::lymaille::ImageData::new(
                ::lymaille::ImageMediaType::Png,
                octets,
            )],
        )))
    }
}

/// Scenario « les images d'un outil sont dites non visibles dans un pas »
/// (`./subagent_step.sdd`, tâche 0.13.0) : le pas d'agent donne un `TurnImageCollector` au
/// `McpEnv` de chaque rôle monté et à sa `TurnConfig`, **sans port d'images** — le tour appelle
/// l'outil du rôle par le script, l'image est déposée puis drainée, et le résultat porte la mention
/// fixe « (images non visibles par ce modèle) » ; aucun octet ne part vers le fournisseur.
#[tokio::test(flavor = "multi_thread")]
async fn les_images_dun_outil_sont_dites_non_visibles_dans_un_pas() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    inserer_serveur_statique(&db, "srv_stat").await;
    put_active_toolset(&db, &toolset_outil()).await;
    lier_contexte_avec_toolsets(&db, "alice", &["G_outil_outils"], &[("outil", "srv_stat")]).await;
    // Premier tour : le script appelle l'outil du rôle **sans** soumettre — le pas fait donc une
    // seconde requête, qui porte le résultat du tool (et la mention des images non visibles).
    // Second tour : la soumission conclut le run.
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call("G_outil_outils::ping()")),
        Ok(pad_call_id("c2", SUBMIT_OK)),
    ]));
    let mcp: Arc<dyn McpConnectorFactory> = Arc::new(ImageSpyMcp);
    let step = step_with_seams(
        db.clone(),
        Arc::new(ScriptFactory(Arc::clone(&provider))),
        None,
        mcp,
    );
    let run = run_info("t-images-pas", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "inspecter"), HashMap::new())
        .await
        .expect("le pas d'agent aboutit avec l'outil du rôle");

    assert_eq!(output, json!({ "verdict": "ok" }));
    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        2,
        "deux requêtes : l'appel d'outil puis la soumission"
    );
    let note = requetes[1]
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("la seconde requête porte le résultat du tool");
    assert!(
        note.contains("(images non visibles par ce modèle)"),
        "le résultat dit que les images ne sont pas visibles (pas de port d'images dans le pas) : {note}"
    );
    assert!(
        requetes[1].images().iter().all(Vec::is_empty),
        "aucun octet d'image ne part vers le fournisseur dans un pas"
    );
}

// ── Amendement du 2026-12-31 (f) : un tour encaisse plus de huit appels d'outils ────────────

/// `Scenario` « un sous-agent enchaîne plus de huit appels d'outils » (`./subagent_step.sdd`,
/// amendement du 2026-12-31 (f)) : le budget d'itérations d'un tour vaut 200 — le défaut d'une
/// session `lymaille` — et non `DEFAULT_BATCH_MAX_TURNS` (8) : à 8, un sous-agent qui lit,
/// exécute puis rend compte échouait en plein travail (constaté sur vanyline : deux runs de
/// validation arrêtés à la huitième réponse). Un fournisseur scripté appelle `rhai_pad` douze
/// fois avant de soumettre son résultat : le run conclut `Valid` après treize requêtes.
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_enchaine_plus_de_huit_appels_d_outils() {
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    // Douze appels `rhai_pad` sans soumission, puis la soumission : treize requêtes d'un même tour.
    let mut script: Vec<Result<InferenceResponse, InferenceError>> = Vec::with_capacity(13);
    for rang in 1..=12 {
        script.push(Ok(pad_call_id(&format!("c{rang}"), "1 + 1")));
    }
    script.push(Ok(pad_call_id("c13", SUBMIT_OK)));
    let provider = Arc::new(ScriptedProvider::new(script));
    let step = step_with(db, Arc::new(ScriptFactory(Arc::clone(&provider))));
    let run = run_info("t-tour-long", "s1", Some("alice"));

    let output = step
        .run(&run, config("G_sub", "rends ton verdict"), HashMap::new())
        .await
        .expect("le tour encaisse douze appels d'outils puis la soumission");

    assert_eq!(output, json!({ "verdict": "ok" }));
    assert_eq!(
        provider.requests().len(),
        13,
        "le run conclut `Valid` après treize requêtes"
    );
}

// ── Amendement du 2026-12-31 (g) : un run délégué est borné à 3600 secondes ─────────────────

/// Inférence qui ne revient jamais mais compte ses appels (amendement du 2026-12-31 (g)) : le
/// premier appel prouve que le run a atteint `run_batch` — la tâche du plafond (`max_secs`) est
/// spawnée avant, elle est donc en place sous horloge simulée.
struct HangComptant {
    appels: Arc<AtomicUsize>,
}

impl DynInference for HangComptant {
    fn complete_dyn(
        &self,
        _request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        self.appels.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::pending::<Result<InferenceResponse, InferenceError>>())
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }
}

/// Fabrique du hang comptant : le même compteur pour chaque run du step.
struct HangComptantFactory(Arc<AtomicUsize>);

impl InferenceFactory for HangComptantFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(HangComptant {
            appels: Arc::clone(&self.0),
        })
    }
}

/// Sous horloge simulée (`start_paused`, runtime `current_thread`), `advance` réveille les tâches
/// dont l'échéance est passée, mais elles ne repartent que quand le test rend la main : quelques
/// relancements laissent la relance se produire (la tâche du plafond annule le jeton directement).
async fn relancer_les_taches() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

/// Sous horloge simulée, attendre que le run délégué ait atteint son premier appel d'inférence :
/// la tâche du plafond est spawnée avant `run_batch`, elle est donc en place quand l'appel arrive.
/// Sous `current_thread`, chaque attente du run (requête de base, verrou) a besoin d'une cession
/// du test pour reprendre — la boucle borne le nombre de cessions.
async fn attendre_premier_appel_inference(appels: &AtomicUsize) {
    for _ in 0..1_000 {
        if appels.load(Ordering::SeqCst) > 0 {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// Amendement du 2026-12-31 (g) : un run DÉLÉGUÉ depuis une conversation (`run_delegated`) a
/// `max_secs = 3600` — le plafond par défaut des sous-agents de workflow — au lieu de
/// `DEFAULT_MAX_SECS` (480) : une validation complète d'un dépôt ne tient pas en 8 minutes. Sous
/// horloge simulée, le run n'est pas coupé à 481 s ni à 3599 s, et l'est à 3600 s (+ 1 ms :
/// l'échéance du `sleep` est arrondie au millième de seconde supérieur par tokio) ; le défaut
/// d'un step de workflow reste [`DEFAULT_MAX_SECS`].
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn un_run_delegue_est_borne_a_trente_six_cents_secondes() {
    // L'horloge est reprise le temps de monter la base : une horloge en pause auto-avance vers
    // l'échéance du pool de connexion, qui expirerait (`PoolTimedOut`) — même motif que
    // `la_tache_d_avance_s_arrete_avec_le_dernier_clone` de
    // `../lymaille/interactive/manager/tests.rs`.
    tokio::time::resume();
    let db = test_db().await;
    user(&db, "alice", false).await;
    user(&db, "root", true).await;
    wire_catalog(&db).await;
    put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
    tokio::time::pause();
    let appels = Arc::new(AtomicUsize::new(0));
    let step = step_with(db, Arc::new(HangComptantFactory(Arc::clone(&appels))));
    let collector = Arc::new(
        ResultCollector::new("G_sub", &verdict_schema(), DEFAULT_CORRECTIONS)
            .expect("le schéma de test se compile"),
    );
    let cancel = CancelHandle::new();
    let req = DelegatedRun {
        agent: "G_sub".to_owned(),
        task: "valider le dépôt".to_owned(),
        subject: "alice".to_owned(),
        session_id: SessionId::new("delegue-plafond").expect("un identifiant non vide est valide"),
        parent: SessionId::new("session-parente").expect("un identifiant non vide est valide"),
        context: None,
        token: None,
        cancel: cancel.clone(),
        collector,
    };
    let run = tokio::spawn(async move { step.run_delegated(req).await });

    // Le run doit atteindre son premier appel d'inférence : la tâche du plafond est en place.
    attendre_premier_appel_inference(&appels).await;
    assert!(
        appels.load(Ordering::SeqCst) > 0,
        "le run délégué atteint son premier appel d'inférence"
    );

    // 481 s simulées : l'ancien défaut des steps de workflow (480 s, `DEFAULT_MAX_SECS`) ne
    // coupe pas un run délégué.
    tokio::time::advance(Duration::from_secs(481)).await;
    relancer_les_taches().await;
    assert!(
        !cancel.is_cancelled(),
        "un run délégué n'est pas coupé à 480 s (amendement du 2026-12-31 (g))"
    );

    // 3599 s simulées : toujours pas coupé — le plafond est de 3600 s.
    tokio::time::advance(Duration::from_secs(3599 - 481)).await;
    relancer_les_taches().await;
    assert!(
        !cancel.is_cancelled(),
        "un run délégué n'est pas coupé avant 3600 s"
    );

    // 3600 s simulées (+ 1 ms) : plafond atteint, l'annulation coopérative tombe. Sous horloge
    // simulée, l'échéance d'un `sleep` est arrondie au millième de seconde supérieur par tokio
    // (`deadline_to_tick`) : le premier tick atteignant l'échéance est 3600 s + 1 ms, à 3600 s
    // rondes le jeton n'est pas encore annulé.
    tokio::time::advance(Duration::from_secs(1) + Duration::from_millis(1)).await;
    relancer_les_taches().await;
    assert!(
        cancel.is_cancelled(),
        "un run délégué est coupé à 3600 s (amendement du 2026-12-31 (g))"
    );

    // Le run se termine annulé — l'issue brute de `run_batch`, pas un échec d'assemblage.
    let outcome = run
        .await
        .expect("le run délégué se termine après l'annulation")
        .expect("l'annulation est une issue brute, pas un échec d'assemblage");
    assert!(
        matches!(outcome.status(), SubagentStatus::Cancelled),
        "le run délégué conclut annulé : {outcome:?}"
    );
}
