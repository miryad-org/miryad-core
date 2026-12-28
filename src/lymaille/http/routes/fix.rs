//! Fixtures partagées des tests de `./http` (motif de `../store/mod.rs::test_support`) :
//! base SQLite mémoire migrée, catalogue câblé, type de contexte, contexte privé, montage
//! d'état d'auth et requêtes.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::time::Duration;

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::Query;
use serde_json::json;
use vynil_core::Semver;
use zeroize::Zeroizing;

use crate::auth::MiryadAuthState;
use crate::auth::MockOidcClient;
use crate::auth::issue_token;
use crate::lymaille::identity::Identity;
use crate::lymaille::interactive::assemble::AssembleDeps;
use crate::lymaille::interactive::assemble::DynInference;
use crate::lymaille::interactive::assemble::InferenceFactory;
use crate::lymaille::interactive::hub::EventHub;
use crate::lymaille::interactive::manager::Limits;
use crate::lymaille::interactive::manager::ManagerDeps;
use crate::lymaille::interactive::manager::SessionManager;
use crate::lymaille::mcp_mount::McpConnectorFactory;
use crate::lymaille::resource_module::ResourceRegistry;
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::test_support::test_db;
use crate::users::group;
use crate::users::membership::sync_group_memberships;
use crate::users::resolve_user;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentStore as _;
use ::lymaille::ContextLevel;
use ::lymaille::ContextType;
use ::lymaille::InferenceFragment;
use ::lymaille::InferenceRequest;
use ::lymaille::InferenceResponse;
use ::lymaille::Message;
use ::lymaille::ModelProfile;
use ::lymaille::ProfileStore as _;
use ::lymaille::Provider;
use ::lymaille::ProviderLevel;
use ::lymaille::ProviderStore as _;
use ::lymaille::ScriptedProvider;
use ::lymaille::SessionId;
use ::lymaille::SessionStore as _;
use ::lymaille::SystemClock;
use ::lymaille::Timestamp;
use ::lymaille::Toolset;
use ::lymaille::ToolsetContext;
use ::lymaille::TurnGate;

/// Poivre des tokens API de test.
pub const PEPPER: &str = "routes-test-pepper";

/// Types `SessionEventKind` attendus du miroir (le même vocabulaire que le flux SSE).
pub const KNOWN_EVENT_TYPES: &[&str] = &[
    "turn_started",
    "text_delta",
    "turn_ended",
    "run_ended",
    "token_usage",
    "todo_changed",
    "title_changed",
    "review_requested",
    "script",
    "mcp_call",
    "mcp_reconnect",
    "inference_retry",
    "overrun",
    "response_truncated",
    "empty_response",
    "user_message",
    "tool_call_summary",
    "reasoning_delta",
    "turn_stats",
    "context_usage",
    "context_compacted",
    "skill",
    "other",
    "host",
];

/// Réécrit au catalogue le profil `qwen` **avec** la déclaration vision (amendement 0.11.0
/// images, `./routes.sdd`) : `wire_catalog` l'écrit sans vision ; ce fixture le réécrit (même
/// nom, upsert). Le profil est relu à l'assemblage de chaque tour, donc réécrire avant l'envoi
/// suffit. Motif de `../interactive/manager/tests.rs` (`ecrire_profil_qwen`).
pub async fn profil_avec_vision(db: &DatabaseConnection) {
    LymailleStores::new(db.clone(), "root".to_owned())
        .profiles()
        .put_profile(
            &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                .with_context_size(262_144)
                .with_vision(true),
        )
        .await
        .expect("le profil vision s'écrit");
}

/// Les octets d'un PNG de `taille` octets en base64 standard (amendement 0.11.0 images) : la
/// signature PNG puis des zéros — les premiers octets doivent correspondre au type déclaré
/// (`lymaille` `ImageData::check`), le reste est de la charge. Sert aux tests de la route des
/// messages (image valide) et de sa borne de corps (`./mod.sdd`, 32 Mio).
pub fn image_png_base64(taille: usize) -> String {
    use base64::Engine as _;
    let signature = [0x89_u8, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
    let charge = taille.saturating_sub(signature.len());
    let mut octets = signature.to_vec();
    octets.extend(std::iter::repeat_n(0_u8, charge));
    base64::engine::general_purpose::STANDARD.encode(octets)
}

pub async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) {
    let account = resolve_user(db, subject, None)
        .await
        .expect("compte local de test cree");
    if admin {
        sync_group_memberships(db, account.id, &[group::ADMIN_GROUP_NAME.to_owned()])
            .await
            .expect("appartenance au groupe admin");
    }
}

pub async fn wire_catalog(db: &DatabaseConnection) {
    compte(db, "root", true).await;
    let stores = LymailleStores::new(db.clone(), "root".to_owned());
    stores
        .profiles()
        .put_profile(
            &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                .with_context_size(262_144),
        )
        .await
        .expect("l'admin ecrit le profil");
    stores
        .providers()
        .put_provider(
            &Provider::new(
                "local".to_owned(),
                "openai".to_owned(),
                "http://inference.invalid/v1".to_owned(),
                Some("FIXED_KEY".to_owned()),
                ProviderLevel::User,
            )
            .expect("des references simples font un provider"),
        )
        .await
        .expect("l'admin ecrit le provider");
}

pub fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
    // [B2] `with_modules` supprimé (`lymaille` 0.4.0).
    AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
}

/// Agent `work` désignant un profil **inconnu** du catalogue (amendement 0.11.0 images,
/// `Scenario` « une panne d'assemblage d'un envoi avec image ne sort pas vers le client » de
/// `../interactive/manager.sdd`) : `put_agent` ne contrôle pas l'existence du profil (seule la
/// définition de l'agent), la panne naît à l'assemblage — `resolve_profile` la rend en
/// `InvalidDefinition` à détail interne (`from_agents`).
pub fn agent_profil_inconnu(id: &str) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Work, "le prompt".to_owned())
        .with_profile("profil-inconnu".to_owned())
}

pub async fn put_agent(db: &DatabaseConnection, owner: &str, definition: &AgentDefinition) {
    LymailleStores::new(db.clone(), owner.to_owned())
        .agents()
        .put_agent(definition)
        .await
        .expect("le proprietaire ecrit son agent");
}

/// Écrit une ligne de type privé active au nom du `owner_id` dans
/// `miryad_lymaille_user_context_types` (types de contexte privés du propriétaire,
/// amendement 0.11.0 `DEC-39`) : lue à l'ouverture d'un contexte personnel dont le
/// `context_type` est de nom `Private`. Même forme que le catalogue, sans colonne
/// `script_grants` (la table ne la porte pas).
pub async fn put_type_prive(
    db: &DatabaseConnection,
    owner_id: i32,
    name: &str,
    session_kind: Option<::lymaille::SessionKind>,
    default_agent: Option<&str>,
    allowed: &[&str],
) {
    let context_type = ContextType::new(
        name.to_owned(),
        Semver::parse("1.0.0").expect("la version de fixture se parse"),
        json!({}),
    )
    .expect("le type de fixture se construit");
    let context_type = match session_kind {
        Some(kind) => context_type
            .with_session_kind(kind)
            .expect("la nature de fixture se pose"),
        None => context_type,
    };
    let context_type = match default_agent {
        Some(agent) => context_type
            .with_default_agent(agent.to_owned())
            .expect("l'agent par defaut de fixture se pose"),
        None => context_type,
    };
    let active = serde_json::to_value(context_type).expect("le type se serialise");
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_user_context_types"))
        .columns([
            "owner_id",
            "name",
            "version",
            "allowed_agents",
            "active",
            "draft",
            "created_at",
        ])
        .values(vec![
            Expr::val(owner_id),
            Expr::val(name),
            Expr::val("1.0.0"),
            Expr::val(serde_json::Value::Array(
                allowed.iter().map(|agent| json!(*agent)).collect(),
            )),
            Expr::val(active),
            Expr::null(),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de type privé insérée");
}

pub async fn inserer_contexte_prive(
    db: &DatabaseConnection,
    owner_id: i32,
    name: &str,
    context_type: Option<&str>,
) {
    let context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit");
    let value = serde_json::to_value(context).expect("le contexte se serialise");
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_user_contexts"))
        .columns(["owner_id", "name", "context", "context_type", "created_at"])
        .values(vec![
            Expr::val(owner_id),
            Expr::val(name),
            Expr::val(value),
            context_type.map_or_else(Expr::null, |name| Expr::val(name.to_owned())),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de contexte inseree");
}

/// Ligne de toolset privé avec version active et brouillon (SQL brut, même motif que
/// `./assemble.rs`).
pub async fn put_toolset_draft(
    db: &DatabaseConnection,
    owner_id: i32,
    name: &str,
    active_version: &str,
    draft_version: &str,
) {
    let active = toolset(name, active_version);
    let draft = toolset(name, draft_version);
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_toolsets"))
        .columns([
            "owner_id",
            "toolset_id",
            "version",
            "active",
            "draft",
            "created_at",
        ])
        .values(vec![
            Expr::val(owner_id),
            Expr::val(name),
            Expr::val(active_version),
            Expr::val(serde_json::to_value(active).expect("l'actif se serialise")),
            Expr::val(serde_json::to_value(draft).expect("le brouillon se serialise")),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de toolset inseree");
}

fn toolset(name: &str, version: &str) -> Toolset {
    Toolset::new(
        name.to_owned(),
        format!("le toolset de fixture {name}"),
        Semver::parse(version).expect("la version de fixture se parse"),
        "fn ping() { 1 }".to_owned(),
    )
    .expect("le toolset de fixture se construit")
}

pub struct ScriptFactory(pub Arc<ScriptedProvider>);

impl InferenceFactory for ScriptFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        let provider: Arc<dyn DynInference> = self.0.clone();
        provider
    }
}

pub fn final_text(text: &str) -> InferenceResponse {
    InferenceResponse::new(Message::assistant(text.to_owned(), None, Vec::new()), None)
}

/// Fabrique qui bloque dans `complete` (le tour reste actif — Szenarios 202 sans attendre et
/// 409 concurrent) ; motif de `../interactive/manager.rs`.
pub struct HangFactory(pub Arc<Hang>);

pub struct Hang {
    pub entered: AtomicBool,
    pub release: tokio::sync::Semaphore,
}

impl Hang {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: AtomicBool::new(false),
            release: tokio::sync::Semaphore::new(0),
        })
    }
}

impl InferenceFactory for HangFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(HangInference(Arc::clone(&self.0)))
    }
}

struct HangInference(Arc<Hang>);

impl DynInference for HangInference {
    fn complete_dyn(
        &self,
        _request: InferenceRequest,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + '_>,
    > {
        let hang = Arc::clone(&self.0);
        Box::pin(async move {
            hang.entered.store(true, AtomicOrdering::SeqCst);
            match hang.release.acquire().await {
                Ok(_permit) => Ok(final_text("jamais rendu")),
                Err(_closed) => Ok(final_text("libere")),
            }
        })
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
    > {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
    > {
        self.complete_dyn(request)
    }
}

pub struct NoMcp;

impl McpConnectorFactory for NoMcp {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn crate::lymaille::mcp_mount::DynMcpAuth>>,
    ) -> Arc<dyn crate::lymaille::mcp_mount::DynMcpConnector> {
        Arc::new(NoConnector)
    }
}

struct NoConnector;

impl ::lymaille::McpLister for NoConnector {
    fn list_tools(
        &self,
    ) -> impl Future<Output = Result<Vec<::lymaille::McpTool>, ::lymaille::McpError>> + Send {
        std::future::ready(Ok(Vec::new()))
    }
}

impl ::lymaille::McpConnector for NoConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, ::lymaille::McpError>> + Send {
        std::future::ready(Ok(json!({})))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

pub struct FixedSecret(pub &'static str);

impl SecretResolver for FixedSecret {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, crate::lymaille::LymailleError> {
        if reference == "FIXED_KEY" {
            Ok(Zeroizing::new(self.0.to_owned()))
        } else {
            Err(crate::lymaille::LymailleError::SecretUnresolved(
                reference.to_owned(),
            ))
        }
    }
}

pub fn deps_with(
    db: DatabaseConnection,
    inference: Arc<dyn InferenceFactory>,
    hub: Arc<EventHub>,
) -> ManagerDeps {
    ManagerDeps {
        assemble: AssembleDeps {
            db,
            host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
            upstream: Arc::default(),
            readers: Arc::new(ResourceRegistry::new()),
            secrets: Arc::new(FixedSecret("cle-fixe")),
            hub,
            clock: Arc::new(SystemClock::new()),
            host: None,
            #[cfg(feature = "embedding")]
            embedding: None,
            #[cfg(feature = "workflow")]
            delegation: None,
            inference,
            mcp: Arc::new(NoMcp),
        },
        gate: TurnGate::new(),
        turn_lock: None,
        limits: Limits::default(),
    }
}

pub fn test_state(db: DatabaseConnection) -> MiryadAuthState {
    MiryadAuthState {
        oidc_client: Arc::new(MockOidcClient::new()),
        cookie_key: ::cookie::Key::from(&[5u8; 64]),
        post_login_redirect: "/".to_owned(),
        post_logout_redirect: "/".to_owned(),
        db,
        secure_cookies: false,
        token_pepper: PEPPER.to_owned(),
    }
}

pub async fn token_for(db: &DatabaseConnection, subject: &str) -> String {
    compte(db, subject, false).await;
    issue_token(db, subject, "test", None, PEPPER)
        .await
        .expect("token api emis")
        .token
}

pub async fn user_id(db: &DatabaseConnection, subject: &str) -> i32 {
    Identity::new(db.clone())
        .resolve(subject)
        .await
        .expect("compte local relu")
        .user_id
}

/// L'installation type : catalogue, agent `dev` (`work`) d'alice, type `t`, contexte `c1`.
/// Rend `(db, hub, manager)` — provider scripté d'une réponse de tour.
pub async fn setup() -> (DatabaseConnection, Arc<EventHub>, SessionManager) {
    let db = test_db().await;
    wire_catalog(&db).await;
    compte(&db, "alice", false).await;
    compte(&db, "bob", false).await;
    put_agent(&db, "alice", &agent("dev", AgentKind::Work)).await;
    let alice = user_id(&db, "alice").await;
    put_type_prive(
        &db,
        alice,
        "t",
        Some(::lymaille::SessionKind::Work),
        Some("dev"),
        &["dev"],
    )
    .await;
    inserer_contexte_prive(&db, alice, "c1", Some("t")).await;
    let hub = Arc::new(EventHub::new(None, 256));
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("reponse de tour")),
        Ok(final_text("seconde reponse")),
    ]));
    let manager = SessionManager::new(deps_with(
        db.clone(),
        Arc::new(ScriptFactory(provider)),
        hub.clone(),
    ));
    (db, hub, manager)
}

/// Variante au provider bloquant : rend aussi l'anse `hang` du scénario « tour actif ».
pub async fn setup_with(hang: Arc<Hang>) -> (DatabaseConnection, Arc<EventHub>, Arc<Hang>, SessionManager) {
    let db = test_db().await;
    wire_catalog(&db).await;
    compte(&db, "alice", false).await;
    compte(&db, "bob", false).await;
    put_agent(&db, "alice", &agent("dev", AgentKind::Work)).await;
    let alice = user_id(&db, "alice").await;
    put_type_prive(
        &db,
        alice,
        "t",
        Some(::lymaille::SessionKind::Work),
        Some("dev"),
        &["dev"],
    )
    .await;
    inserer_contexte_prive(&db, alice, "c1", Some("t")).await;
    let hub = Arc::new(EventHub::new(None, 256));
    let manager = SessionManager::new(deps_with(
        db.clone(),
        Arc::new(HangFactory(Arc::clone(&hang))),
        hub.clone(),
    ));
    (db, hub, hang, manager)
}

/// Step de délégation minimal du `Scenario` « la liste dit si une session est épinglée »
/// (amendement du 2026-12-07 de `./routes.sdd`, case H7) : le `SessionManager` de ce test ne
/// lance jamais d'avance — la table porte seulement l'épinglage posé par le test. Motif de
/// `../interactive/manager.rs` (`step_delegation`) : une inférence qui ne revient jamais.
#[cfg(feature = "workflow")]
pub fn step_delegation(db: DatabaseConnection) -> Arc<crate::workflow::subagent_step::SubagentStep> {
    use crate::workflow::subagent_step::SubagentDeps;

    let step = crate::workflow::subagent_step::SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("cle-fixe")),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(JamaisFabrique),
    );
    Arc::new(step)
}

/// Fabrique d'inférence du step de la table : une inférence qui ne revient jamais
/// (motif de `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
struct JamaisFabrique;

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::InferenceFactory for JamaisFabrique {
    fn make(
        &self,
        _address: String,
        _api_key: Option<String>,
    ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
        Arc::new(JamaisInference)
    }
}

#[cfg(feature = "workflow")]
struct JamaisInference;

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::DynInference for JamaisInference {
    fn complete_dyn(
        &self,
        _request: InferenceRequest,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + '_>,
    > {
        Box::pin(std::future::pending())
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
    > {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
    > {
        self.complete_dyn(request)
    }
}

/// Toolset de test qui déclare `watch` en dépendance : `minuter` arme un minuteur d'échéance
/// (motif de `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
pub fn toolset_watch() -> Toolset {
    let mut toolset = Toolset::new(
        "G_watch".to_owned(),
        "the toolset G_watch".to_owned(),
        Semver::parse("1.0.0").expect("la version de fixture se parse"),
        "import \"watch\" as w;\nfn minuter(id, secondes) { w::after(id, secondes) }".to_owned(),
    )
    .expect("le toolset de fixture se construit");
    toolset = toolset
        .with_dependency("watch".to_owned())
        .expect("une dependance distincte est acceptee");
    toolset
}

/// Écrit la version **active** d'un toolset au catalogue (motif de
/// `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
pub async fn put_active_toolset(db: &DatabaseConnection, toolset: &Toolset) {
    let active = serde_json::to_value(toolset).expect("l'actif se serialise");
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_catalog_toolsets"))
        .columns([
            Alias::new("toolset_id"),
            Alias::new("version"),
            Alias::new("active"),
            Alias::new("draft"),
            Alias::new("created_at"),
        ])
        .values(vec![
            Expr::val(toolset.name()),
            Expr::val(toolset.version().to_string()),
            Expr::val(active),
            Expr::null(),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne active de toolset inseree");
}

/// L'agent principal déclarant les sous-agents nommés (motif de
/// `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
pub fn agent_deleguant(id: &str, sous_agents: &[&str]) -> AgentDefinition {
    agent(id, AgentKind::Work).with_delegable(sous_agents.iter().map(|name| (*name).to_owned()).collect())
}

/// Sous-agent de test portant un schéma de sortie (motif de `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
pub fn sous_agent_avec_schema(id: &str, schema: serde_json::Value) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Sub, "le prompt".to_owned())
        .with_profile("qwen".to_owned())
        .with_toolset_restriction(Vec::new())
        .with_output_schema(schema)
}

/// Ligne de contexte privé `(owner, name)` de type `context_type` listant `toolsets`
/// (DEC-32 : la liste du contexte est la source des toolsets de la session).
#[cfg(feature = "workflow")]
pub async fn inserer_contexte_prive_avec_toolsets(
    db: &DatabaseConnection,
    owner_id: i32,
    name: &str,
    context_type: Option<&str>,
    toolsets: &[&str],
) {
    let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit");
    for toolset in toolsets {
        context = context
            .with_toolset((*toolset).to_owned())
            .expect("la liste du contexte accepte le toolset");
    }
    let value = serde_json::to_value(context).expect("le contexte se serialise");
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_user_contexts"))
        .columns(["owner_id", "name", "context", "context_type", "created_at"])
        .values(vec![
            Expr::val(owner_id),
            Expr::val(name),
            Expr::val(value),
            context_type.map_or_else(Expr::null, |nom| Expr::val(nom.to_owned())),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de contexte inseree");
}

/// Réponse appelant l'outil `rhai_pad` avec `script` (motif de `../interactive/manager.rs`).
#[cfg(feature = "workflow")]
pub fn pad_call(script: &str) -> InferenceResponse {
    InferenceResponse::new(
        Message::assistant(
            String::new(),
            None,
            vec![::lymaille::ToolCall::new(
                "call-1",
                ::lymaille::RHAI_PAD_TOOL,
                json!({ "script": script }),
            )],
        ),
        None,
    )
}

pub fn hang_factory() -> Arc<Hang> {
    Hang::new()
}

pub async fn wait_entered(hang: &Hang) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !hang.entered.load(AtomicOrdering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "le provider n'a jamais ete appele"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub async fn wait_state(db: &DatabaseConnection, subject: &str, id: &SessionId, want: impl Fn(&str) -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let loaded = LymailleStores::new(db.clone(), subject.to_owned())
            .sessions()
            .load(id)
            .await
            .expect("lecture de l'etat de session");
        if let Some(state) = loaded
            && want(&state.to_json().expect("l'etat se serialise"))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "l'etat attendu n'est jamais apparu"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn post_json(uri: &str, token: &str, body: &serde_json::Value) -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .expect("requete valide")
}

pub fn get_json(uri: &str, token: &str) -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder()
        .method("GET")
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .body(axum::body::Body::empty())
        .expect("requete valide")
}

pub fn delete_empty(uri: &str, token: &str) -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder()
        .method("DELETE")
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"))
        .body(axum::body::Body::empty())
        .expect("requete valide")
}

/// État de session portant l'historique `history` (construit à la main, hors base) : l'état
/// amont n'a pas de pousseur de message public — le JSON rendu par `to_json` est complété de
/// l'historique et relu par `from_json` (mêmes types que la persistance).
pub fn state_history_fixture(id: &str, history: serde_json::Value) -> ::lymaille::SessionState {
    use ::lymaille::AgentRef;
    let id = SessionId::new(id).expect("id de fixture");
    let state = ::lymaille::SessionState::new(
        id,
        AgentRef::new("dev", "empreinte"),
        "c1",
        std::collections::BTreeMap::new(),
        Timestamp::from_millis(1_730_000_000_000),
    );
    let mut value: serde_json::Value =
        serde_json::from_str(&state.to_json().expect("l'etat se serialise")).expect("JSON d'etat");
    value["history"] = history;
    ::lymaille::SessionState::from_json(&value.to_string()).expect("l'etat historise se relit")
}

/// État d'un tour terminé avec appel d'outil (fixture du mapping d'historique) : frontière de
/// segment, prompt système, message utilisateur, appel d'outil aux arguments porteurs d'un
/// secret factice, résultat portant un autre secret, puis réponse finale.
pub fn state_with_history() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-mapping",
        json!([
            { "role": "boundary", "kind": "Start" },
            { "role": "system", "content": "PROMPT-SYSTEME" },
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": { "cle": "ARGUMENT-MCP-PRIVE" } }
                ]
            },
            { "role": "tool_result", "call_id": "call-1", "tool": "lookup", "content": "CONTENU-RESULTAT-PRIVE", "original_chars": null },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Extrait le discriminant `kind.type` du premier événement SSE d'un tampon.
pub fn extract_type(stream_text: &str) -> String {
    let data_line = stream_text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("une ligne data");
    let value: serde_json::Value = serde_json::from_str(data_line).expect("data JSON");
    value["kind"]["type"].as_str().expect("kind.type").to_owned()
}

/// Lit le corps SSE d'une réponse streaming en fragments de texte.
pub fn body_stream(response: axum::response::Response) -> impl futures::Stream<Item = String> + Unpin {
    use futures::StreamExt;
    response.into_body().into_data_stream().map(|piece| match piece {
        Ok(bytes) => String::from_utf8(bytes.to_vec()).expect("le SSE est en UTF-8"),
        Err(cause) => panic!("le corps SSE est illisible : {cause}"),
    })
}

pub async fn read_until<S>(body: &mut S, done: impl Fn(&str) -> bool) -> String
where
    S: futures::Stream<Item = String> + Unpin,
{
    use futures::StreamExt;
    let mut buffer = String::new();
    for _ in 0..40 {
        if done(&buffer) {
            return buffer;
        }
        let piece = tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("un fragment SSE dans le delai");
        match piece {
            Some(text) => buffer.push_str(&text),
            None => panic!("le flux s'est termine avant la fin attendue : {buffer}"),
        }
    }
    panic!("la fin attendue n'est jamais apparue : {buffer}");
}
