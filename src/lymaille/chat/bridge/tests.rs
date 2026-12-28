use super::{
    ChatBridge, ChatConfig, ChatSender, EVENTS_TABLE, ROOMS_TABLE, RoomContextResolver, SESSIONS_TABLE,
};
use crate::lymaille::chat::link;
use crate::lymaille::identity::Identity;
use crate::lymaille::interactive::assemble::AssembleDeps;
use crate::lymaille::interactive::assemble::DynInference;
use crate::lymaille::interactive::assemble::InferenceFactory;
use crate::lymaille::interactive::event::SessionEventKind;
use crate::lymaille::interactive::hub::EventHub;
use crate::lymaille::interactive::manager::Limits;
use crate::lymaille::interactive::manager::ManagerDeps;
use crate::lymaille::interactive::manager::SessionManager;
use crate::lymaille::mcp_mount::McpConnectorFactory;
use crate::lymaille::resource_module::ResourceRegistry;
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::test_support::test_db;
use crate::matrix::sync::MatrixEventHandler as _;
use crate::matrix::sync::MatrixMessage;
use crate::users::group;
use crate::users::membership::sync_group_memberships;
use crate::users::resolve_user;

use sea_orm::ColumnTrait as _;
use sea_orm::ConnectionTrait as _;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait as _;
use sea_orm::QueryFilter as _;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentStore as _;
use ::lymaille::Clock;
use ::lymaille::ContextLevel;
use ::lymaille::ContextType;
use ::lymaille::ErrorClass;
use ::lymaille::Event;
use ::lymaille::EventKind;
use ::lymaille::EventSink as _;
use ::lymaille::InferenceError;
use ::lymaille::InferenceFragment;
use ::lymaille::InferenceResponse;
use ::lymaille::Message;
use ::lymaille::ModelProfile;
use ::lymaille::Outcome;
use ::lymaille::ProfileStore as _;
use ::lymaille::Provider;
use ::lymaille::ProviderLevel;
use ::lymaille::ProviderStore as _;
use ::lymaille::RunId;
use ::lymaille::ScriptedProvider;
use ::lymaille::SessionId;
use ::lymaille::Timestamp;
use ::lymaille::ToolsetContext;
use ::lymaille::TurnGate;
use serde_json::json;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;
use vynil_core::Semver;
use zeroize::Zeroizing;

/// Horloge injectée : les tests posent l'instant, le pont ne voit jamais l'heure système.
pub struct FixedClock(AtomicU64);

impl FixedClock {
    fn at(millis: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(millis)))
    }
}

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.0.load(AtomicOrdering::SeqCst))
    }
}

/// Horloge système à la millise près pour les scénarios sans contrainte de temps.
fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Espion du pont : chaque `send` est mémorisé, aucun réseau.
pub struct Spy {
    pub sent: Mutex<Vec<(String, String)>>,
    pub counter: AtomicU64,
}

impl Spy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            sent: Mutex::new(Vec::new()),
            counter: AtomicU64::new(0),
        })
    }
    fn bodies(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }
    fn count(&self) -> usize {
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

#[async_trait::async_trait]
impl ChatSender for Spy {
    async fn send(&self, room_id: &str, body: &str, _txn_id: Option<&str>) -> Result<String, String> {
        let rang = self.counter.fetch_add(1, AtomicOrdering::SeqCst);
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((room_id.to_owned(), body.to_owned()));
        Ok(format!("$sent-{rang}"))
    }
    fn own_user_id(&self) -> String {
        "@bot:srv".to_owned()
    }
}

/// Résolveur d'hôte de test : rend toujours le même contexte (`None` = hôte muet).
pub struct ContexteFixe(pub Option<String>);

#[async_trait::async_trait]
impl RoomContextResolver for ContexteFixe {
    async fn resolve(&self, _room_id: &str) -> Option<String> {
        self.0.clone()
    }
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

pub struct HangFactory(pub Arc<Hang>);

pub struct Hang {
    pub entered: std::sync::atomic::AtomicBool,
    pub release: tokio::sync::Semaphore,
}

impl Hang {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: std::sync::atomic::AtomicBool::new(false),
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
        _request: ::lymaille::InferenceRequest,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        let hang = Arc::clone(&self.0);
        Box::pin(async move {
            hang.entered.store(true, AtomicOrdering::SeqCst);
            match hang.release.acquire().await {
                Ok(_permit) => Ok(final_text("libere")),
                Err(_closed) => Ok(final_text("libere")),
            }
        })
    }

    fn stream_dyn<'a>(
        &'a self,
        request: ::lymaille::InferenceRequest,
        _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        self.complete_dyn(request)
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: ::lymaille::InferenceRequest,
        _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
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

async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) {
    let account = resolve_user(db, subject, None)
        .await
        .expect("compte local de test cree");
    if admin {
        sync_group_memberships(db, account.id, &[group::ADMIN_GROUP_NAME.to_owned()])
            .await
            .expect("appartenance au groupe admin");
    }
}

async fn wire_catalog(db: &DatabaseConnection) {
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

async fn put_agent(db: &DatabaseConnection, owner: &str, definition: &AgentDefinition) {
    LymailleStores::new(db.clone(), owner.to_owned())
        .agents()
        .put_agent(definition)
        .await
        .expect("le proprietaire ecrit son agent");
}

fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
    // [B2] `with_modules` supprimé (`lymaille` 0.4.0).
    AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
}

/// Écrit une ligne de type privé active au nom du `owner_id` dans
/// `miryad_lymaille_user_context_types` (types de contexte privés du propriétaire,
/// amendement 0.11.0 `DEC-39`) : lue à l'ouverture d'un contexte personnel dont le
/// `context_type` est de nom `Private`. Même forme que le catalogue, sans colonne
/// `script_grants` (la table ne la porte pas).
async fn put_type_prive(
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

async fn inserer_contexte_prive(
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

/// L'installation du pont : catalogue, agents `dev`/`a2` d'alice, type `t` (work, défaut
/// `dev`, autorisés `{dev}`), contextes `c1` et `c2` (alice) et `c_bob` (bob). Le
/// `RoomContextResolver` de la monture rend `c1` : le texte libre ouvre une session sur ce
/// contexte (`Must` point 5 de `./bridge.sdd`, arbitrage du 2026-11-06).
struct Monture {
    db: DatabaseConnection,
    bridge: ChatBridge,
    spy: Arc<Spy>,
    clock: Arc<FixedClock>,
}

impl Monture {
    fn texte(body: &str, sender: &str, event: &str, room: &str, at_ms: u64) -> MatrixMessage {
        MatrixMessage {
            room_id: room.to_owned(),
            event_id: format!("${event}"),
            sender: sender.to_owned(),
            body: body.to_owned(),
            formatted_body: None,
            msgtype: "m.text".to_owned(),
            timestamp_ms: at_ms,
            encrypted: false,
            // Message à plat : pas de fil, pas de réponse (amendement 2026-11-16, issue #87).
            thread_root: None,
            in_reply_to: None,
        }
    }
    fn now(&self) -> u64 {
        self.clock.0.load(AtomicOrdering::SeqCst)
    }
    async fn linked(&self, mxid: &str, subject: &str) {
        let caller = Identity::new(self.db.clone())
            .resolve(subject)
            .await
            .expect("compte de test relu");
        let issued = link::issue_code(&self.db, &caller, chrono::Utc::now())
            .await
            .expect("code emis");
        link::consume_code(&self.db, mxid, &issued.code, chrono::Utc::now())
            .await
            .expect("liaison de fixture");
    }
    async fn rooms_session(&self, room: &str) -> (Option<String>, Option<String>) {
        let mut select = Query::select();
        select
            .columns([Alias::new("subject"), Alias::new("session_id")])
            .from(Alias::new(ROOMS_TABLE))
            .and_where(Expr::col(Alias::new("room_id")).eq(room));
        match self.db.query_one(&select).await.expect("ligne de salle relue") {
            None => (None, None),
            Some(row) => (
                row.try_get::<Option<String>>("", "subject").expect("subject"),
                row.try_get::<Option<String>>("", "session_id")
                    .expect("session_id"),
            ),
        }
    }
    async fn sessions_count(&self, subject: &str) -> u64 {
        let mut select = Query::select();
        select
            .column(Alias::new("session_id"))
            .from(Alias::new("miryad_lymaille_sessions"))
            .and_where(Expr::col(Alias::new("subject")).eq(subject));
        u64::try_from(self.db.query_all(&select).await.expect("sessions relues").len()).unwrap_or(u64::MAX)
    }
    async fn session_kind(&self, subject: &str) -> Option<String> {
        let mut select = Query::select();
        select
            .column(Alias::new("kind"))
            .from(Alias::new("miryad_lymaille_sessions"))
            .and_where(Expr::col(Alias::new("subject")).eq(subject));
        self.db
            .query_one(&select)
            .await
            .expect("session relue")
            .map(|row| row.try_get::<String>("", "kind").expect("kind lu"))
    }
    async fn session_context(&self, subject: &str) -> Option<String> {
        let mut select = Query::select();
        select
            .column(Alias::new("context"))
            .from(Alias::new(SESSIONS_TABLE))
            .and_where(Expr::col(Alias::new("subject")).eq(subject));
        self.db
            .query_one(&select)
            .await
            .expect("session relue")
            .and_then(|row| row.try_get::<Option<String>>("", "context").expect("context lu"))
    }
    async fn session_context_by_id(&self, session_id: &str) -> Option<String> {
        let mut select = Query::select();
        select
            .column(Alias::new("context"))
            .from(Alias::new(SESSIONS_TABLE))
            .and_where(Expr::col(Alias::new("session_id")).eq(session_id));
        self.db
            .query_one(&select)
            .await
            .expect("session relue")
            .and_then(|row| row.try_get::<Option<String>>("", "context").expect("context lu"))
    }
}

fn monture(db: DatabaseConnection, manager: SessionManager, clock: Arc<FixedClock>) -> Monture {
    monture_avec(db, manager, clock, Arc::new(ContexteFixe(Some("c1".to_owned()))))
}

fn monture_avec(
    db: DatabaseConnection,
    manager: SessionManager,
    clock: Arc<FixedClock>,
    rooms: Arc<dyn RoomContextResolver>,
) -> Monture {
    let spy = Spy::new();
    let bridge = ChatBridge::with_clock(
        db.clone(),
        manager,
        spy.clone(),
        ChatConfig {
            rooms,
            max_event_age: Duration::from_mins(5),
            dedupe_window: Duration::from_hours(168),
        },
        clock.clone(),
    );
    Monture {
        db,
        bridge,
        spy,
        clock,
    }
}

async fn installe() -> DatabaseConnection {
    let db = test_db().await;
    wire_catalog(&db).await;
    compte(&db, "alice", false).await;
    compte(&db, "bob", false).await;
    compte(&db, "eve", false).await;
    put_agent(&db, "alice", &agent("dev", AgentKind::Work)).await;
    put_agent(&db, "alice", &agent("a2", AgentKind::Work)).await;
    let alice = Identity::new(db.clone())
        .resolve("alice")
        .await
        .expect("alice")
        .user_id;
    let bob = Identity::new(db.clone())
        .resolve("bob")
        .await
        .expect("bob")
        .user_id;
    // Amendement 0.11.0 (`DEC-39`) : le type `t` est un type privé — chaque propriétaire de
    // contexte porte son propre type `t` (celui d'alice n'est pas visible de bob).
    put_type_prive(
        &db,
        alice,
        "t",
        Some(::lymaille::SessionKind::Work),
        Some("dev"),
        &["dev"],
    )
    .await;
    put_type_prive(
        &db,
        bob,
        "t",
        Some(::lymaille::SessionKind::Work),
        Some("dev"),
        &["dev"],
    )
    .await;
    inserer_contexte_prive(&db, alice, "c1", Some("t")).await;
    inserer_contexte_prive(&db, alice, "c2", Some("t")).await;
    inserer_contexte_prive(&db, bob, "c_bob", Some("t")).await;
    db
}

fn gestionnaire(db: &DatabaseConnection, inference: Arc<dyn InferenceFactory>) -> SessionManager {
    let hub = Arc::new(EventHub::new(None, 256));
    SessionManager::new(ManagerDeps {
        assemble: AssembleDeps {
            db: db.clone(),
            host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
            upstream: Arc::default(),
            readers: Arc::new(ResourceRegistry::new()),
            secrets: Arc::new(FixedSecret("cle-fixe")),
            hub,
            clock: Arc::new(::lymaille::SystemClock::new()),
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
    })
}

async fn monture_scriptee(script: Vec<Result<InferenceResponse, InferenceError>>) -> Monture {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(script)))),
    );
    monture(db, manager, FixedClock::at(1_800_000_000_000))
}

// ── Scénarios ────────────────────────────────────────────────────────────

/// Scenario « un mxid non lié n'a aucun droit » : deux messages d'`@eve:srv` dans l'heure,
/// une seule invitation, aucune session.
#[tokio::test(flavor = "multi_thread")]
async fn un_mxid_lie_na_aucun_droit() {
    let m = monture_scriptee(vec![]).await;
    m.bridge
        .on_message(Monture::texte(
            "bonjour",
            "@eve:srv",
            "e1",
            "!direct:srv",
            m.now(),
        ))
        .await;
    m.bridge
        .on_message(Monture::texte(
            "bonjour encore",
            "@eve:srv",
            "e2",
            "!direct:srv",
            m.now(),
        ))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(
        envoyes.len(),
        1,
        "une seule invitation dans l'heure : {envoyes:?}"
    );
    assert!(
        envoyes[0].contains("!link"),
        "l'invitation renvoie au code : {}",
        envoyes[0]
    );
    assert_eq!(
        m.sessions_count("eve").await,
        0,
        "aucune session pour un mxid non lié"
    );
}

/// Scenario « la liaison puis la conversation » : `!link` répond « Compte lié. », le texte
/// libre ouvre une session `Work` et la réponse revient en message.
#[tokio::test(flavor = "multi_thread")]
async fn la_liaison_puis_la_conversation() {
    let m = monture_scriptee(vec![Ok(final_text("reponse de tour"))]).await;
    let caller = Identity::new(m.db.clone()).resolve("alice").await.expect("alice");
    let issued = link::issue_code(&m.db, &caller, chrono::Utc::now())
        .await
        .expect("code emis");
    m.bridge
        .on_message(Monture::texte(
            &format!("!link {}", issued.code),
            "@alice:srv",
            "l1",
            "!d1:srv",
            m.now(),
        ))
        .await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "l2", "!d1:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes.len(), 2, "confirmation puis réponse : {envoyes:?}");
    assert_eq!(envoyes[0], "Compte lié.");
    assert_eq!(envoyes[1], "reponse de tour");
    let (subject, session) = m.rooms_session("!d1:srv").await;
    assert_eq!(
        subject.as_deref(),
        Some("alice"),
        "la salle est revendiquée par alice"
    );
    assert!(session.is_some(), "une session est persistée pour la salle");
    assert_eq!(
        m.session_kind("alice").await.as_deref(),
        Some("work"),
        "la nature vient du type"
    );
}

/// Scenario « un événement remis deux fois ne déclenche qu'un tour » : bascule de bail,
/// même `event_id`.
#[tokio::test(flavor = "multi_thread")]
async fn un_evenement_remis_deux_fois_ne_declenche_qu_un_tour() {
    let m = monture_scriptee(vec![Ok(final_text("une seule fois"))]).await;
    m.linked("@alice:srv", "alice").await;
    let message = Monture::texte("bonjour", "@alice:srv", "dup", "!d2:srv", m.now());
    m.bridge.on_message(message.clone()).await;
    m.bridge.on_message(message).await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes, vec!["une seule fois".to_owned()], "une seule réponse");
}

/// Scenario « une réponse longue est découpée » : 9000 caractères → trois messages numérotés.
#[tokio::test(flavor = "multi_thread")]
async fn une_reponse_longue_est_decoupee() {
    let paragraphe = "a".repeat(300);
    let mut longue = String::new();
    while longue.chars().count() < 9000 {
        longue.push_str(&paragraphe);
        longue.push_str("\n\n");
    }
    let m = monture_scriptee(vec![Ok(final_text(&longue))]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("long", "@alice:srv", "lg", "!d3:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes.len(), 3, "trois parties numérotées : {}", envoyes.len());
    assert!(envoyes[0].starts_with("(1/3) "), "{}", &envoyes[0]);
    assert!(envoyes[2].starts_with("(3/3) "));
}

/// Scenario « l'historique n'appelle pas de réponse » : plus vieux que `max_event_age`,
/// aucune réponse, mais l'`event_id` est quand même enregistré.
#[tokio::test(flavor = "multi_thread")]
async fn lhistorique_nappelle_pas_de_reponse() {
    let m = monture_scriptee(vec![]).await;
    m.linked("@alice:srv", "alice").await;
    let vieux = m.now().saturating_sub(360_000);
    m.bridge
        .on_message(Monture::texte(
            "historique",
            "@alice:srv",
            "vieux",
            "!d4:srv",
            vieux,
        ))
        .await;
    assert!(m.spy.bodies().is_empty(), "aucune réponse à l'historique");
    let mut select = Query::select();
    select
        .column(Alias::new("event_id"))
        .from(Alias::new(EVENTS_TABLE))
        .and_where(Expr::col(Alias::new("event_id")).eq("$vieux"));
    assert!(
        m.db.query_one(&select).await.expect("evenements relu").is_some(),
        "l'event_id est neanmoins enregistre"
    );
}

/// Scenario « un tour actif » : un second message reçoit « Un tour est en cours. », sans
/// second appel d'inférence.
#[tokio::test(flavor = "multi_thread")]
async fn un_tour_actif() {
    let db = installe().await;
    let hang = Hang::new();
    let manager = gestionnaire(&db, Arc::new(HangFactory(Arc::clone(&hang))));
    let m = monture(db, manager, FixedClock::at(wall_ms()));
    m.linked("@alice:srv", "alice").await;

    let premier = Monture::texte("premier", "@alice:srv", "t1", "!d5:srv", m.now());
    let fil = tokio::spawn({
        let bridge = m.bridge.clone();
        async move { bridge.on_message(premier).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !hang.entered.load(AtomicOrdering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "le provider n'a jamais ete appele"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    m.bridge
        .on_message(Monture::texte("second", "@alice:srv", "t2", "!d5:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert!(
        envoyes.contains(&"Un tour est en cours.".to_owned()),
        "{envoyes:?}"
    );
    hang.release.close();
    fil.await.expect("le premier message s'acheve");
}

/// Scenario « !new ferme et rouvre » : l'ancienne session est fermée, une nouvelle ouverte,
/// la salle repart de zéro.
#[tokio::test(flavor = "multi_thread")]
async fn new_ferme_et_rouvre() {
    let m = monture_scriptee(vec![Ok(final_text("premiere")), Ok(final_text("seconde"))]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "n1", "!d6:srv", m.now()))
        .await;
    let (_subject, avant) = m.rooms_session("!d6:srv").await;
    let avant = avant.expect("une session est ouverte");
    m.bridge
        .on_message(Monture::texte("!new c1", "@alice:srv", "n2", "!d6:srv", m.now()))
        .await;
    let (_subject, apres) = m.rooms_session("!d6:srv").await;
    let apres = apres.expect("une nouvelle session est ouverte");
    assert_ne!(avant, apres, "!new a ouvert une autre session");
    m.bridge
        .on_message(Monture::texte("reprends", "@alice:srv", "n3", "!d6:srv", m.now()))
        .await;
    assert!(
        m.spy.bodies().contains(&"seconde".to_owned()),
        "la salle parle a la nouvelle session"
    );
}

/// Scenario « une erreur interne ne fuit pas » : `Failed` répond par `format_error`, sans le
/// secret du message d'erreur amont.
#[tokio::test(flavor = "multi_thread")]
async fn une_erreur_interne_ne_fuit_pas() {
    let m = monture_scriptee(vec![Err(InferenceError::new(
        ErrorClass::Permanent,
        "upstream SECRET-XYZ a explosé".to_owned(),
    ))])
    .await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte(
            "declenche",
            "@alice:srv",
            "x1",
            "!d7:srv",
            m.now(),
        ))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes.len(), 1, "une seule réponse : {envoyes:?}");
    assert!(
        envoyes[0].contains("MRD-LYMAILLE-007"),
        "format_error : {}",
        envoyes[0]
    );
    assert!(!envoyes[0].contains("SECRET-XYZ"), "le secret amont ne fuit pas");
}

/// Scenario « un autre utilisateur dans la salle » : un avertissement unique, aucun envoi.
#[tokio::test(flavor = "multi_thread")]
async fn un_autre_utilisateur_dans_la_salle() {
    let m = monture_scriptee(vec![Ok(final_text("pour alice"))]).await;
    m.linked("@alice:srv", "alice").await;
    m.linked("@bob:srv", "bob").await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "s1", "!d8:srv", m.now()))
        .await;
    m.bridge
        .on_message(Monture::texte(
            "bonjour aussi",
            "@bob:srv",
            "s2",
            "!d8:srv",
            m.now(),
        ))
        .await;
    m.bridge
        .on_message(Monture::texte("encore moi", "@bob:srv", "s3", "!d8:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(
        envoyes.len(),
        2,
        "reponse d'alice + un seul avertissement : {envoyes:?}"
    );
    assert!(envoyes[1].contains("autre utilisateur"), "{}", envoyes[1]);
    assert_eq!(m.sessions_count("bob").await, 0, "aucune session pour l'intrus");
}

/// Scenario « le droit est relu à chaque message » : le principal est reconstruit à chaque
/// message (`Must` point 3), jamais mis en cache — le cas extrême est vérifié ici : compte
/// supprimé entre deux messages, le second n'ouvre plus rien et retombe sur l'invitation.
/// (Le droit admin à lui seul est prouvé dans `identity.rs` et `manager.rs`.)
#[tokio::test(flavor = "multi_thread")]
async fn le_droit_est_relu_a_chaque_message() {
    let m = monture_scriptee(vec![Ok(final_text("premier tour"))]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "r1", "!d9:srv", m.now()))
        .await;
    let supprime = crate::users::user::Entity::delete_many()
        .filter(crate::users::user::Column::Subject.eq("alice"))
        .exec(&m.db)
        .await
        .expect("compte supprime");
    assert_eq!(supprime.rows_affected, 1);
    let avant = m.spy.count();
    m.bridge
        .on_message(Monture::texte("encore", "@alice:srv", "r2", "!d9:srv", m.now()))
        .await;
    assert_eq!(
        m.spy.count(),
        avant.saturating_add(1),
        "seule l'invitation est ajoutee"
    );
    let envoyes = m.spy.bodies();
    assert!(
        envoyes.last().is_some_and(|t| t.contains("!link")),
        "le principal n'est plus reconstruit : {envoyes:?}"
    );
}

/// Scenario R13 « un contexte inconnu ou refusé est refusé » : `NotFound` indiscernable,
/// texte fixe, aucune session.
#[tokio::test(flavor = "multi_thread")]
async fn new_contexte_inconnu_ou_refuse() {
    let m = monture_scriptee(vec![]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte(
            "!new c_inconnu",
            "@alice:srv",
            "k2",
            "!da:srv",
            m.now(),
        ))
        .await;
    m.bridge
        .on_message(Monture::texte(
            "!new c_bob",
            "@alice:srv",
            "k3",
            "!da:srv",
            m.now(),
        ))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes.len(), 2, "les deux `!new` repondent : {envoyes:?}");
    for texte in &envoyes {
        assert_eq!(
            texte, "Contexte inconnu ou inaccessible.",
            "texte fixe R13 : {texte}"
        );
    }
    assert_eq!(m.sessions_count("alice").await, 0, "aucune session creee");
}

/// Scenario R13 « un agent hors ensemble est refusé » : `Forbidden` du gestionnaire traduite
/// en texte fixe Matrix.
#[tokio::test(flavor = "multi_thread")]
async fn new_agent_hors_ensemble() {
    let m = monture_scriptee(vec![]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte(
            "!new c1 a2",
            "@alice:srv",
            "a1",
            "!db2:srv",
            m.now(),
        ))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes, vec!["Agent non autorisé pour ce contexte.".to_owned()]);
    assert_eq!(m.sessions_count("alice").await, 0, "aucune session creee");
}

/// Arbitrage du 2026-11-06 (`Must` point 5) : texte libre sans session avec un
/// `RoomContextResolver` qui rend un contexte → session ouverte sur ce contexte.
#[tokio::test(flavor = "multi_thread")]
async fn texte_libre_sans_session_rouvre_sur_le_resolveur() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![Ok(
            final_text("reponse c2"),
        )])))),
    );
    let m = monture_avec(
        db,
        manager,
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(Some("c2".to_owned()))),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "q1", "!qa:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes, vec!["reponse c2".to_owned()], "le tour revient");
    assert_eq!(
        m.session_context("alice").await.as_deref(),
        Some("c2"),
        "la session s'ouvre sur le contexte du resolveur"
    );
}

/// Arbitrage du 2026-11-06 (`Must` point 5) : texte libre sans session, resolver `None` →
/// texte fixe invitant a `!new <contexte>`, aucune session.
#[tokio::test(flavor = "multi_thread")]
async fn texte_libre_sans_session_ni_contexte_repond_texte_fixe() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![Ok(
            final_text("ne doit jamais etre appele"),
        )])))),
    );
    let m = monture_avec(
        db,
        manager,
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(None)),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("bonjour", "@alice:srv", "q2", "!qb:srv", m.now()))
        .await;
    assert_eq!(
        m.spy.bodies(),
        vec!["Aucun contexte pour cette salle : utilisez `!new <contexte>`.".to_owned()],
        "texte fixe R13"
    );
    assert_eq!(m.sessions_count("alice").await, 0, "aucune session creee");
}

/// Scenario « !new ferme et rouvre » (`Tasks` de `./bridge.sdd`) : Given — session de la salle
/// dont la colonne `context` est renseignée, repli **session fermée → `RoomContextResolver`
/// → texte fixe** ; entrée — `!new` sans argument ; assertion — l'ancienne session est fermée
/// (`send` rend `NotFound`, `../interactive/manager.sdd`), la nouvelle est ouverte sur ce
/// contexte avec un `session_id` distinct — pas sur celui du resolveur (qui rend `c2` ici).
#[tokio::test(flavor = "multi_thread")]
async fn new_ferme_puis_rouvre_sur_le_contexte_ferme() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![])))),
    );
    let m = monture_avec(
        db,
        manager.clone(),
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(Some("c2".to_owned()))),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("!new c1", "@alice:srv", "z1", "!qz:srv", m.now()))
        .await;
    let (_subject, avant) = m.rooms_session("!qz:srv").await;
    let avant = avant.expect("une session est ouverte sur c1");
    assert_eq!(
        m.session_context("alice").await.as_deref(),
        Some("c1"),
        "premiere session sur c1"
    );
    m.bridge
        .on_message(Monture::texte("!new", "@alice:srv", "z2", "!qz:srv", m.now()))
        .await;
    let (_subject, apres) = m.rooms_session("!qz:srv").await;
    let apres = apres.expect("une nouvelle session est ouverte");
    assert_ne!(avant, apres, "!new a rouvre une autre session");
    let ancien = ::lymaille::SessionId::new(&avant).expect("identifiant de session valide");
    let refus = manager
        .send("alice", &ancien, "relancer l'ancienne".to_owned(), None)
        .await;
    assert!(
        matches!(refus, Err(crate::lymaille::LymailleError::NotFound(_))),
        "l'ancienne session est fermee : {refus:?}"
    );
    assert_eq!(
        m.session_context_by_id(&apres).await.as_deref(),
        Some("c1"),
        "la reouverture part du contexte de la session fermee, pas du resolveur"
    );
    assert!(
        m.spy.bodies().contains(&"Nouvelle session ouverte.".to_owned()),
        "{:?}",
        m.spy.bodies()
    );
}

/// `!new` sans argument, sans session et resolver `None` → texte fixe, aucune session.
#[tokio::test(flavor = "multi_thread")]
async fn new_sans_argument_sans_session_ni_contexte_repond_texte_fixe() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![])))),
    );
    let m = monture_avec(
        db,
        manager,
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(None)),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("!new", "@alice:srv", "w1", "!qw:srv", m.now()))
        .await;
    assert_eq!(
        m.spy.bodies(),
        vec!["Aucun contexte pour cette salle : utilisez `!new <contexte>`.".to_owned()],
        "texte fixe R13"
    );
    assert_eq!(m.sessions_count("alice").await, 0, "aucune session creee");
}

/// `Must` de `./bridge.sdd` : l'implémentation par défaut du `RoomContextResolver` —
/// `ChatConfig::default().rooms` — rend `None` pour toute salle (verrou comportemental du
/// défaut, `Tasks` de `./bridge.sdd` : en remplacement du proxy `size_of_val` de
/// `../chat/mod.rs`, qui ne prouvait que la présence d'un vtableau).
#[tokio::test(flavor = "multi_thread")]
async fn defaut_du_resolveur_rend_none() {
    let config = ChatConfig::default();
    assert_eq!(
        config.rooms.resolve("!une_salle_quelconque:srv").await,
        None,
        "le defaut de `ChatConfig` monte un resolveur qui rend `None`"
    );
}

/// Scenario « !new sans contexte resolvable ne ferme pas la session » (`Must` point 4,
/// arbitré par Sebastien le 2026-11-16) : session de la salle dont la colonne `context` est
/// `NULL` et `RoomContextResolver` rendant `None` — `!new` sans argument rend le texte fixe
/// et **ne ferme pas** la session (statut intact : `send` y est encore accepte).
#[tokio::test(flavor = "multi_thread")]
async fn new_sans_contexte_resolvable_ne_ferme_pas() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![Ok(
            final_text("sonde"),
        )])))),
    );
    let m = monture_avec(
        db,
        manager.clone(),
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(None)),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("!new c1", "@alice:srv", "f1", "!qf:srv", m.now()))
        .await;
    let (_subject, avant) = m.rooms_session("!qf:srv").await;
    let avant = avant.expect("une session est ouverte sur c1");
    // Given du Scenario : la colonne `context` de la session est `NULL` (ligne d'avant le
    // contrat R13 — la relecture du pont rendra `None`).
    let mut annuler_contexte = Query::update();
    annuler_contexte
        .table(Alias::new(SESSIONS_TABLE))
        .value(Alias::new("context"), Expr::null())
        .and_where(Expr::col(Alias::new("session_id")).eq(avant.as_str()));
    m.db.execute(&annuler_contexte)
        .await
        .expect("contexte de session mis a null");
    assert_eq!(
        m.session_context_by_id(&avant).await,
        None,
        "la session est bien sans contexte resolvable"
    );
    m.bridge
        .on_message(Monture::texte("!new", "@alice:srv", "f2", "!qf:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(
        envoyes.last().map(String::as_str),
        Some("Aucun contexte pour cette salle : utilisez `!new <contexte>`."),
        "texte fixe R13 : {envoyes:?}"
    );
    let (_subject, apres) = m.rooms_session("!qf:srv").await;
    assert_eq!(
        apres.as_deref(),
        Some(avant.as_str()),
        "la salle garde la meme session"
    );
    let id = ::lymaille::SessionId::new(&avant).expect("identifiant de session valide");
    let sonde = manager
        .send("alice", &id, "la session est encore ouverte".to_owned(), None)
        .await;
    assert!(sonde.is_ok(), "la session n'est pas fermee : {sonde:?}");
}

/// Verrou du cinquième chemin de `!new` (`Tasks` de `./bridge.sdd`, arbitré le 2026-11-23) :
/// session de la salle dont la colonne `context` est `NULL` **et** `RoomContextResolver`
/// rendant `Some(<contexte>)` — `!new` sans argument ferme la session (son `send` rend
/// `NotFound`) puis la rouvre sur le contexte du **resolveur**, avec un `session_id` distinct.
/// Comportement inchangé par le correctif I6 du 2026-11-16 (seule la branche « aucun contexte
/// résolvable » a bougé) : verrou de non-régression, la non-vacuité est prouvée par mutation.
#[tokio::test(flavor = "multi_thread")]
async fn new_sans_contexte_de_session_rouvre_sur_le_resolveur() {
    let db = installe().await;
    let manager = gestionnaire(
        &db,
        Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![])))),
    );
    let m = monture_avec(
        db,
        manager.clone(),
        FixedClock::at(1_800_000_000_000),
        Arc::new(ContexteFixe(Some("c2".to_owned()))),
    );
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("!new c1", "@alice:srv", "v1", "!qv:srv", m.now()))
        .await;
    let (_subject, avant) = m.rooms_session("!qv:srv").await;
    let avant = avant.expect("une session est ouverte sur c1");
    // Given de la tâche : la colonne `context` de la session est `NULL` (ligne d'avant le
    // contrat R13 — la relecture du pont rendra `None`) ; le repli passe donc au resolveur,
    // qui rend `c2`.
    let mut annuler_contexte = Query::update();
    annuler_contexte
        .table(Alias::new(SESSIONS_TABLE))
        .value(Alias::new("context"), Expr::null())
        .and_where(Expr::col(Alias::new("session_id")).eq(avant.as_str()));
    m.db.execute(&annuler_contexte)
        .await
        .expect("contexte de session mis a null");
    assert_eq!(
        m.session_context_by_id(&avant).await,
        None,
        "la session est bien sans contexte"
    );
    m.bridge
        .on_message(Monture::texte("!new", "@alice:srv", "v2", "!qv:srv", m.now()))
        .await;
    let (_subject, apres) = m.rooms_session("!qv:srv").await;
    let apres = apres.expect("une nouvelle session est ouverte sur le contexte du resolveur");
    assert_ne!(avant, apres, "!new a rouvre une autre session");
    let ancien = ::lymaille::SessionId::new(&avant).expect("identifiant de session valide");
    let refus = manager
        .send("alice", &ancien, "relancer l'ancienne".to_owned(), None)
        .await;
    assert!(
        matches!(refus, Err(crate::lymaille::LymailleError::NotFound(_))),
        "l'ancienne session est fermee : {refus:?}"
    );
    assert_eq!(
        m.session_context_by_id(&apres).await.as_deref(),
        Some("c2"),
        "la reouverture part du contexte du resolveur, la session fermee n'en avait aucun"
    );
    assert!(
        m.spy.bodies().contains(&"Nouvelle session ouverte.".to_owned()),
        "{:?}",
        m.spy.bodies()
    );
}

/// `Must` : `!help` rend l'aide des commandes.
#[tokio::test(flavor = "multi_thread")]
async fn help_rend_laide() {
    let m = monture_scriptee(vec![]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte("!help", "@alice:srv", "h1", "!dc:srv", m.now()))
        .await;
    let envoyes = m.spy.bodies();
    assert_eq!(envoyes.len(), 1);
    assert!(
        envoyes[0].contains("!new <contexte>"),
        "l'aide cite R13 : {}",
        envoyes[0]
    );
}

/// `Must` : `!cancel` d'un tour actif répond par « Annulé. » (via la collecte).
#[tokio::test(flavor = "multi_thread")]
async fn cancel_annule_le_tour() {
    let db = installe().await;
    let hang = Hang::new();
    let manager = gestionnaire(&db, Arc::new(HangFactory(Arc::clone(&hang))));
    let m = monture(db, manager, FixedClock::at(wall_ms()));
    m.linked("@alice:srv", "alice").await;
    let premier = Monture::texte("longtemps", "@alice:srv", "c1ev", "!dd:srv", m.now());
    let fil = tokio::spawn({
        let bridge = m.bridge.clone();
        async move { bridge.on_message(premier).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !hang.entered.load(AtomicOrdering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "le provider n'a jamais ete appele"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    m.bridge
        .on_message(Monture::texte(
            "!cancel",
            "@alice:srv",
            "c2ev",
            "!dd:srv",
            m.now(),
        ))
        .await;
    fil.await.expect("le premier message s'acheve sur l'annulation");
    assert!(
        m.spy.bodies().contains(&"Annulé.".to_owned()),
        "{:?}",
        m.spy.bodies()
    );
}

/// Scenario « les événements de délégation ne troublent pas la collecte » (2026-12-07, case
/// H6 ; amendement du 2026-12-07 de `./bridge.sdd`, DSD `DEC-8`) : le hub publie, avant le
/// `turn_ended`, `auto_turn_started`, `watcher_disarmed`, `run_interrupted` et `run_ended`
/// (aucune de ces variantes ne peut atteindre le pont par le chemin de production — les
/// tours automatiques ne se lancent pas sur une session Matrix et aucun run n'y court —, le
/// test les publie directement sur le hub pour vérifier le `continue` de la collecte). La
/// réponse du tour est envoyée en salle **une seule fois**, aucun de ces événements n'y
/// produit de message, et la collecte se termine au `turn_ended`.
// bridge.sdd (Scenario « les événements de délégation ne troublent pas la collecte », case
// H6) : le test vérifie chaque assertion du Scenario d'un tenant — découper le test en
// sous-fonctions masquerait la couverture du Scenario (précédent `../interactive/manager.rs`
// case H4).
#[allow(
    clippy::too_many_lines,
    reason = "bridge.sdd Scenario case H6 : le test vérifie chaque assertion d'un tenant, le découper masquerait la couverture"
)]
#[tokio::test(flavor = "multi_thread")]
async fn les_evenements_de_dlegation_ne_troublent_pas_la_collecte() {
    let db = installe().await;
    let hub = Arc::new(EventHub::new(None, 256));
    let manager = SessionManager::new(ManagerDeps {
        assemble: AssembleDeps {
            db: db.clone(),
            host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
            upstream: Arc::default(),
            readers: Arc::new(ResourceRegistry::new()),
            secrets: Arc::new(FixedSecret("cle-fixe")),
            hub: Arc::clone(&hub),
            clock: Arc::new(::lymaille::SystemClock::new()),
            host: None,
            #[cfg(feature = "embedding")]
            embedding: None,
            #[cfg(feature = "workflow")]
            delegation: None,
            inference: Arc::new(ScriptFactory(Arc::new(ScriptedProvider::new(vec![Ok(
                final_text("la seule reponse"),
            )])))),
            mcp: Arc::new(NoMcp),
        },
        gate: TurnGate::new(),
        turn_lock: None,
        limits: Limits::default(),
    });
    let m = monture(db, manager, FixedClock::at(wall_ms()));
    m.linked("@alice:srv", "alice").await;
    // Le message ouvre la session de la salle et lance le tour ; la session est résolue
    // immédiatement pour que les publications suivent la collecte.
    let premier = Monture::texte("bonjour", "@alice:srv", "h6a", "!dh6:srv", m.now());
    let fil = tokio::spawn({
        let bridge = m.bridge.clone();
        async move { bridge.on_message(premier).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let session = loop {
        let (_sujet, session) = m.rooms_session("!dh6:srv").await;
        if let Some(session) = session
            && let Some(id) = SessionId::new(&session)
        {
            break id;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "la session de la salle n'a jamais ete ouverte"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let at = Timestamp::from_millis(1_800_000_000_000);
    hub.publish_delegation(
        &session,
        SessionEventKind::AutoTurnStarted {
            watchers: vec!["w-h6".to_owned()],
        },
    )
    .expect("la publication de delegation est valide");
    hub.publish_delegation(
        &session,
        SessionEventKind::WatcherDisarmed {
            watcher: "w-h6".to_owned(),
        },
    )
    .expect("la publication de delegation est valide");
    hub.emit(Event::new(
        session.clone(),
        at,
        EventKind::RunInterrupted {
            run: RunId::new("r-h6").expect("un identifiant de run non vide"),
            session: session.clone(),
        },
    ));
    hub.emit(Event::new(
        session.clone(),
        at,
        EventKind::RunEnded {
            run: RunId::new("r-h6").expect("un identifiant de run non vide"),
            outcome: Outcome::Valid,
        },
    ));
    fil.await.expect("le premier message s'acheve sur le turn_ended");
    // L'abonné de la collecte est déposé : plus aucun événement ne peut le troubler ; un
    // tour postérieur au `turn_ended` prouve que la collecte s'est bien arrêtée là.
    let mut abonnements = hub.subscribe("alice", &session);
    hub.publish_delegation(
        &session,
        SessionEventKind::AutoTurnStarted {
            watchers: vec!["w-h6-bis".to_owned()],
        },
    )
    .expect("la publication de delegation est valide");
    let evenement = tokio::time::timeout(Duration::from_secs(5), abonnements.recv())
        .await
        .expect("un evenement arrive avant 5 s")
        .expect("le canal est ouvert");
    assert!(
        matches!(evenement.kind, SessionEventKind::AutoTurnStarted { .. }),
        "l'abonné témoin reçoit bien l'evenement posterieur : {evenement:?}"
    );
    drop(abonnements);
    let envoyes = m.spy.bodies();
    assert_eq!(
        envoyes,
        vec!["la seule reponse".to_owned()],
        "une seule reponse, aucun message des evenements de delegation : {envoyes:?}"
    );
}

/// `Must not` : le pont ne répond jamais à ses propres messages (redoublement du filtre de
/// `should_deliver`).
#[tokio::test(flavor = "multi_thread")]
async fn le_pont_ne_se_respond_pas() {
    let m = monture_scriptee(vec![]).await;
    m.linked("@alice:srv", "alice").await;
    m.bridge
        .on_message(Monture::texte(
            "mon propre echo",
            "@bot:srv",
            "echo",
            "!de:srv",
            m.now(),
        ))
        .await;
    assert!(m.spy.bodies().is_empty(), "aucune auto-reponse");
}
