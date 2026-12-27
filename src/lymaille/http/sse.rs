//! Flux d'événements `text/event-stream` d'une conversation
//! (`src/lymaille/http/sse.sdd`).

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::Extension;
use axum::extract::Path;
use axum::response::sse::Event;
use axum::response::sse::Sse;
use futures::Stream;
use futures::stream;
use serde_json::json;

use ::lymaille::SessionId;

use crate::auth::AuthPrincipal;
use crate::lymaille::error::LymailleError;
use crate::lymaille::interactive::event::SessionEvent;
use crate::lymaille::interactive::hub::Subscription;
use crate::lymaille::interactive::hub::SubscriptionError;
use crate::lymaille::interactive::manager::SessionManager;
use crate::rest::error::RestError;

/// Intervalle du battement SSE (`Must` de `./sse.sdd`) : un commentaire `: keepalive` quand
/// aucun événement n'arrive.
const KEEPALIVE_PERIOD: Duration = Duration::from_secs(15);

/// Corps de l'événement `error` rendu quand la sérialisation d'un `SessionEvent` échoue
/// (`Must` de `./sse.sdd`) — un code `MRD-*` nu, aucun contenu de session. Le chemin est
/// quasi-inatteignable (`SessionEvent` est un type serde ordinaire). Le code est **dérivé** de la
/// variante `Serialization` de @`LymailleError` (`../error.sdd`, code `MRD-LYMAILLE-012`, arbitrage
/// du 2026-11-06) par @`LymailleError::code` (amendement du 2026-11-11), verrouillé par le
/// `Scenario` « les codes sont stables » de `../error.sdd` — plus aucune constante nue ni dérivation
/// locale dans ce fichier.
fn serialization_error_body() -> String {
    let error = LymailleError::Serialization("session event serialization failed".to_owned());
    json!({ "code": error.code() }).to_string()
}

/// Traduction de la rupture d'abonnement en erreur REST (même table que `to_rest` de
/// `./routes.rs`, que `./sse.sdd` ne cite pas en dépendance — duplication assumée de dix lignes).
fn to_rest(error: LymailleError) -> RestError {
    match error {
        LymailleError::UnknownSubject | LymailleError::Forbidden(_) => RestError::Forbidden,
        LymailleError::NotFound(_) => RestError::NotFound,
        LymailleError::Conflict(_) => RestError::Conflict,
        LymailleError::InvalidDefinition(_) => {
            RestError::InvalidInput("invalid conversation definition".to_owned())
        }
        other => RestError::Internal(other.to_string()),
    }
}

/// `GET /api/v1/lymaille/conversations/{id}/events` (`Must` de `./sse.sdd`) : cloisonnement et
/// abonnement par `SessionManager` **avant** tout en-tête SSE (session inconnue ou d'un autre →
/// `404` ordinaire), puis flux `text/event-stream` alimenté par la `Subscription` du hub. Le flux
/// ne touche jamais la base et n'ajoute aucune donnée aux événements. Avec journal, un en-tête
/// `Last-Event-ID` numérique ouvre la reprise par `manager.subscribe_from` (amendement du
/// 2026-11-14, issue #81 lot 3) ; un en-tête absent, vide, non numérique ou hors `u64` est ignoré,
/// jamais une erreur `400`.
pub(super) async fn events(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, RestError> {
    let session = SessionId::new(id.as_str()).ok_or(RestError::NotFound)?;
    let subscription = manager
        .subscribe_from(&principal.subject, &session, last_event_id(&headers))
        .await
        .map_err(to_rest)?;
    Ok(Sse::new(event_stream(
        subscription,
        manager.has_journal(),
        encode_event,
    )))
}

/// L'en-tête `Last-Event-ID` : un entier décimal (`u64`) ou rien. Absent, vide, non numérique,
/// négatif ou hors de `u64` → `None`, jamais une erreur (`Must` de `./sse.sdd`, amendement lot 3).
fn last_event_id(headers: &axum::http::HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::HeaderName::from_static("last-event-id"))
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.parse::<u64>().ok())
}

/// Le flux lui-même : `event:` = le discriminant `type` du `SessionEvent` (miroir typé, DSD
/// `DEC-30`), `data:` = son JSON complet ; `id:` = le curseur du journal quand le hub en porte un
/// (`recv_cursor`), le compteur croissant propre à la connexion sinon — un événement servi sans
/// curseur avec journal (panne d'écriture) est émis sans ligne `id:`, les deux identifiants ne se
/// mélangent jamais (amendement du 2026-11-14 de `./sse.sdd`, issue #81 lot 3).
/// `Lagged(n)` devient `event: lagged` `{"missed":n}` et le flux continue ; `Closed` le termine ;
/// 15 s sans événement émettent le commentaire `: keepalive`. `encode` est le seam d'encodage :
/// `events` passe `encode_event` ; une erreur d'encodage devient `event: error` et le flux continue.
fn event_stream<E>(
    subscription: Subscription,
    journal: bool,
    encode: E,
) -> impl Stream<Item = Result<Event, Infallible>>
where
    E: Fn(&SessionEvent, Option<u64>) -> Result<Event, LymailleError> + Send + 'static,
{
    stream::unfold(
        (subscription, journal, 0_u64, encode),
        move |(mut subscription, journal, counter, encode)| async move {
            let (event, counter) =
                match tokio::time::timeout(KEEPALIVE_PERIOD, subscription.recv_cursor()).await {
                    Ok(Ok((cursor, session_event))) => {
                        let (id, next) = next_id(journal, counter, cursor);
                        (
                            encode(&session_event, id).unwrap_or_else(|_cause| serialization_error_event(id)),
                            next,
                        )
                    }
                    Ok(Err(SubscriptionError::Lagged(missed))) => {
                        let (id, next) = next_id(journal, counter, None);
                        (lagged_event(missed, id), next)
                    }
                    Ok(Err(SubscriptionError::Closed)) => return None,
                    Err(_elapsed) => (Event::default().comment("keepalive"), counter),
                };
            Some((Ok(event), (subscription, journal, counter, encode)))
        },
    )
}

/// L'identifiant de la ligne `id:` : avec journal, le curseur porté par l'événement (jamais le
/// compteur, même quand le curseur manque) ; sans journal, le compteur croissant de la connexion
/// (`Must` de `./sse.sdd`, amendement lot 3). Rend aussi le compteur à retenir.
fn next_id(journal: bool, counter: u64, cursor: Option<u64>) -> (Option<u64>, u64) {
    if journal {
        (cursor, counter)
    } else {
        let next = counter.checked_add(1).unwrap_or(counter);
        (Some(next), next)
    }
}

/// Poser la ligne `id:` quand un identifiant est rendu — curseur du journal ou compteur de la
/// connexion ; `None` = aucune ligne `id:` (événement servi sans curseur avec journal, `Must` de
/// `./sse.sdd`).
fn with_id(event: Event, id: Option<u64>) -> Event {
    match id {
        Some(sequence) => event.id(sequence.to_string()),
        None => event,
    }
}

/// Un `SessionEvent` en événement SSE : le nom vient du discriminant `kind.type` du miroir (les
/// variantes sont déjà en `snake_case` — `../interactive/event.sdd`), le contenu est le JSON
/// complet, recopié sans lecture d'aucun champ (un `Host` traverse tel quel). Une panne de
/// sérialisation est rendue en `Err` ; `event_stream` la remplace par `event: error`.
fn encode_event(session_event: &SessionEvent, id: Option<u64>) -> Result<Event, LymailleError> {
    let value = serde_json::to_value(session_event)
        .map_err(|cause| LymailleError::Serialization(cause.to_string()))?;
    let name = value
        .get("kind")
        .and_then(|kind| kind.get("type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("error");
    with_id(Event::default().event(name), id)
        .json_data(&value)
        .map_err(|cause| LymailleError::Serialization(cause.to_string()))
}

/// L'événement de rupture `Lagged(n)` (`Must` de `./sse.sdd`) : `event: lagged`, données
/// `{"missed": n}`, puis le flux continue.
fn lagged_event(missed: u64, id: Option<u64>) -> Event {
    match Event::default().json_data(json!({ "missed": missed })) {
        Ok(event) => with_id(event.event("lagged"), id),
        Err(_cause) => serialization_error_event(id),
    }
}

/// L'événement de panne de sérialisation : un code `MRD-*` nu, jamais un contenu de session.
fn serialization_error_event(id: Option<u64>) -> Event {
    with_id(
        Event::default().event("error").data(serialization_error_body()),
        id,
    )
}

#[cfg(test)]
mod tests {
    //! Les 7 `Scenario` de `./sse.sdd` : le flux est lu en mémoire (`oneshot`), le battement
    //! s'exerce horloge tokio en pause. Fixtures compactes : celles de `./routes.rs` ne sont
    //! citées nulle part dans `sse.sdd` (la spec est écrite avant `routes.rs`, ordre R11→R12).

    use futures::StreamExt as _;
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use sea_orm::ConnectionTrait;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::Query;
    use serde_json::json;
    use tower::ServiceExt;
    use vynil_core::Semver;
    use zeroize::Zeroizing;

    use super::events;
    use crate::auth::MiryadAuthState;
    use crate::auth::MockOidcClient;
    use crate::auth::issue_token;
    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationLimits;
    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationSessions;
    use crate::lymaille::interactive::assemble::AssembleDeps;
    use crate::lymaille::interactive::assemble::DynInference;
    use crate::lymaille::interactive::assemble::InferenceFactory;
    use crate::lymaille::interactive::event::SessionEventKind;
    use crate::lymaille::interactive::hub::EventHub;
    use crate::lymaille::interactive::hub::LogConfig;
    use crate::lymaille::interactive::manager::Limits;
    use crate::lymaille::interactive::manager::ManagerDeps;
    use crate::lymaille::interactive::manager::SessionManager;
    use crate::lymaille::mcp_mount::McpConnectorFactory;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::SeaEventLog;
    use crate::lymaille::store::test_support::test_db;
    use crate::users::resolve_user;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentDeps;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentStep;

    use ::lymaille::AgentDefinition;
    use ::lymaille::AgentKind;
    use ::lymaille::AgentStore as _;
    #[cfg(feature = "workflow")]
    use ::lymaille::Clock;
    use ::lymaille::ContextLevel;
    use ::lymaille::ContextType;
    use ::lymaille::Event;
    use ::lymaille::EventKind;
    use ::lymaille::EventSink as _;
    #[cfg(feature = "workflow")]
    use ::lymaille::InferenceFragment;
    #[cfg(feature = "workflow")]
    use ::lymaille::InferenceRequest;
    use ::lymaille::InferenceResponse;
    #[cfg(feature = "workflow")]
    use ::lymaille::ManualClock;
    use ::lymaille::Message;
    use ::lymaille::ModelProfile;
    use ::lymaille::ProfileStore as _;
    use ::lymaille::Provider;
    use ::lymaille::ProviderLevel;
    use ::lymaille::ProviderStore as _;
    use ::lymaille::RunId;
    use ::lymaille::ScriptedProvider;
    use ::lymaille::SessionId;
    use ::lymaille::SessionStore as _;
    use ::lymaille::SystemClock;
    #[cfg(feature = "workflow")]
    use ::lymaille::Timer;
    use ::lymaille::Timestamp;
    use ::lymaille::ToolsetContext;
    use ::lymaille::TurnGate;
    #[cfg(feature = "workflow")]
    use ::lymaille::WatchSettings;
    #[cfg(feature = "workflow")]
    use ::lymaille::Watcher;
    #[cfg(feature = "workflow")]
    use ::lymaille::WatcherAction;

    /// Poivre des tokens API de test (valeur fixe, sans portée hors des tests).
    const PEPPER: &str = "sse-test-pepper";

    // ── Fixtures (motif de ../interactive/manager.rs) ────────────────────────

    /// Compte local (éventuellement admin par le groupe), principal relu par `Identity`.
    async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) {
        let account = resolve_user(db, subject, None)
            .await
            .expect("compte local de test cree");
        if admin {
            crate::users::membership::sync_group_memberships(
                db,
                account.id,
                &[crate::users::group::ADMIN_GROUP_NAME.to_owned()],
            )
            .await
            .expect("appartenance au groupe admin");
        }
    }

    /// Catalogue câblé par `root` (admin) : profil `qwen`, provider `local` d'auth `FIXED_KEY`.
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

    fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
        // [B2] `with_modules` supprimé (`lymaille` 0.4.0).
        AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
    }

    async fn put_agent(db: &DatabaseConnection, owner: &str, definition: &AgentDefinition) {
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

    /// Dépendances : fabrique d'inférence et hub donnés, capacité de file 256 (le `Scenario`
    /// « retard » l'attend), MCP sans usage, horloge système.
    fn deps_with(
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

    struct ScriptFactory(Arc<ScriptedProvider>);

    impl InferenceFactory for ScriptFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            let provider: Arc<dyn DynInference> = self.0.clone();
            provider
        }
    }

    fn final_text(text: &str) -> InferenceResponse {
        InferenceResponse::new(Message::assistant(text.to_owned(), None, Vec::new()), None)
    }

    struct NoMcp;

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

    struct FixedSecret(&'static str);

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

    // ── Montage et lecture du flux ───────────────────────────────────────────

    fn test_state(db: DatabaseConnection) -> MiryadAuthState {
        MiryadAuthState {
            oidc_client: Arc::new(MockOidcClient::new()),
            cookie_key: ::cookie::Key::from(&[3u8; 64]),
            post_login_redirect: "/".to_owned(),
            post_logout_redirect: "/".to_owned(),
            db,
            secure_cookies: false,
            token_pepper: PEPPER.to_owned(),
        }
    }

    /// Compte local + token API (le Bearer `mrd_…` n'est jamais JWT-shaped : chemin token du
    /// dual-auth, `verify_bearer` n'est jamais appelé).
    async fn token_for(db: &DatabaseConnection, subject: &str) -> String {
        compte(db, subject, false).await;
        issue_token(db, subject, "test", None, PEPPER)
            .await
            .expect("token api emis")
            .token
    }

    fn events_url(id: &str) -> String {
        format!("/api/v1/lymaille/conversations/{id}/events")
    }

    fn app(manager: SessionManager, db: DatabaseConnection) -> axum::Router {
        axum::Router::new()
            .route(
                "/api/v1/lymaille/conversations/{id}/events",
                axum::routing::get(events),
            )
            .layer(axum::Extension(manager))
            .with_state(test_state(db))
    }

    async fn get_events(
        manager: &SessionManager,
        db: &DatabaseConnection,
        token: &str,
        id: &str,
    ) -> axum::response::Response {
        get_events_with(manager, db, token, id, None).await
    }

    /// Le corps SSE en fragments de texte (`into_data_stream` : `Body` seul n'est pas `Stream`).
    fn body_stream(response: axum::response::Response) -> impl futures::Stream<Item = String> + Unpin {
        response.into_body().into_data_stream().map(|piece| match piece {
            Ok(bytes) => String::from_utf8(bytes.to_vec()).expect("le SSE est en UTF-8"),
            Err(cause) => panic!("le corps SSE est illisible : {cause}"),
        })
    }

    /// Un fragment SSE, borné à 5 s — l'échec rouge est un timeout.
    async fn next_chunk<S>(body: &mut S) -> Option<String>
    where
        S: futures::Stream<Item = String> + Unpin,
    {
        tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("un fragment SSE dans le delai")
    }

    /// Lit des fragments jusqu'à rendre un tampon vérifiant `done` (ou échoue après 40 tours).
    async fn read_until<S>(body: &mut S, done: impl Fn(&str) -> bool) -> String
    where
        S: futures::Stream<Item = String> + Unpin,
    {
        let mut buffer = String::new();
        for _ in 0..40 {
            if done(&buffer) {
                return buffer;
            }
            let Some(chunk) = next_chunk(body).await else {
                panic!("le flux s'est termine avant la fin attendue : {buffer}");
            };
            buffer.push_str(&chunk);
        }
        panic!("la fin attendue n'est jamais apparue : {buffer}");
    }

    /// Attend (5 s max) que le prédicat sur l'état persisté de la session soit vrai.
    async fn wait_state(db: &DatabaseConnection, subject: &str, id: &SessionId, want: impl Fn(&str) -> bool) {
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

    /// L'installation d'un scénario type : catalogue, agent `dev` (`work`) d'alice, type `t`
    /// (type privé d'alice, amendement 0.11.0 `DEC-39`), contexte privé `c1`.
    async fn install(db: &DatabaseConnection) {
        wire_catalog(db).await;
        compte(db, "alice", false).await;
        compte(db, "bob", false).await;
        put_agent(db, "alice", &agent("dev", AgentKind::Work)).await;
        let alice = crate::lymaille::identity::Identity::new(db.clone())
            .resolve("alice")
            .await
            .expect("alice est un compte local");
        put_type_prive(
            db,
            alice.user_id,
            "t",
            Some(::lymaille::SessionKind::Work),
            Some("dev"),
            &["dev"],
        )
        .await;
        inserer_contexte_prive(db, alice.user_id, "c1", Some("t")).await;
    }

    /// L'installation d'un scénario type : catalogue, agent `dev` (`work`) d'alice, type `t`,
    /// contexte privé `c1`. Rend `(db, hub, manager)`.
    async fn setup() -> (DatabaseConnection, Arc<EventHub>, SessionManager) {
        let db = test_db().await;
        install(&db).await;
        let hub = Arc::new(EventHub::new(None, 256));
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse de tour"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(provider)),
            Arc::clone(&hub),
        ));
        (db, hub, manager)
    }

    // ── Lot 9, case H10 (./sse.sdd) : table des pilotes et horloge manuelle ──

    /// Inférence qui ne revient jamais : le step de la table ne lance aucun run dans ce
    /// `Scenario`. Le trait de `../../workflow/subagent_step.rs` se nomme par son chemin
    /// complet : importé, il entre en résolution méthode et entre en collision avec le
    /// `DynInference` de ce fichier (motif de `../interactive/manager.rs`).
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

    /// Fabrique d'inférence du step de la table : une inférence qui ne revient jamais.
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

    /// Le step de la table des pilotes : base de test, secrets de fixture, inférence qui ne
    /// revient jamais (motif de `../interactive/manager.rs`).
    #[cfg(feature = "workflow")]
    fn step_jamais(db: DatabaseConnection) -> Arc<SubagentStep> {
        let step = SubagentStep::with_inference(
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

    /// La table des pilotes du `Scenario` H10 : bornes passées (l'avance périodique ne tick
    /// pas pendant le test), step [`step_jamais`], interrupteur des tours automatiques ouvert.
    #[cfg(feature = "workflow")]
    fn table_h10(db: DatabaseConnection) -> Arc<DelegationSessions> {
        Arc::new(
            DelegationSessions::new(
                DelegationLimits {
                    auto_turn_min_interval: Duration::from_secs(3_600),
                    tick_interval: Duration::from_secs(3_600),
                    ..DelegationLimits::default()
                },
                step_jamais(db),
            )
            .expect("la table de test se construit")
            .with_watch(WatchSettings::default().allow_turn_launch(true)),
        )
    }

    /// Mêmes dépendances que [`deps_with`], mais l'horloge, la table des pilotes et la porte de
    /// tour sont choisis par le `Scenario` (case H10) : le gestionnaire s'avance à la main et la
    /// fin d'un tour s'attend sur la porte.
    #[cfg(feature = "workflow")]
    fn deps_h10(
        db: DatabaseConnection,
        inference: Arc<dyn InferenceFactory>,
        hub: Arc<EventHub>,
        clock: Arc<dyn Clock>,
        delegation: Arc<DelegationSessions>,
        gate: TurnGate,
    ) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub,
                clock,
                host: None,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: Some(delegation),
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate,
            turn_lock: None,
            limits: Limits::default(),
        }
    }

    /// Attend (5 s max) que la tâche détachée du tour soit finie : le permis du `TurnGate` meurt
    /// avec elle, **après** le rafraîchissement de l'épinglage — la porte libérée prouve que le
    /// rafraîchissement a eu lieu (motif de `../interactive/manager.rs`).
    #[cfg(feature = "workflow")]
    async fn attendre_tour_fin(gate: &TurnGate, id: &SessionId) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while gate.is_active(id) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le tour n'a jamais libere sa porte"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    // ── Journal (issue #81, lot 3) ───────────────────────────────────────────

    /// Journal de test : battement ramené à 10 ms (les défauts de `LogConfig` sont verrouillés
    /// par `../interactive/hub.sdd`). Horloge réelle partout : la base SQLite de test expire
    /// sous horloge en pause (leçon de `../interactive/hub.rs`).
    fn journal_config() -> LogConfig {
        LogConfig {
            flush_interval: Duration::from_millis(10),
            ..LogConfig::default()
        }
    }

    /// Scénario type avec hub journalisé (`with_log` sur la même base que le gestionnaire).
    async fn setup_journal() -> (DatabaseConnection, Arc<EventHub>, SessionManager) {
        let db = test_db().await;
        install(&db).await;
        let hub = Arc::new(EventHub::new(None, 256).with_log(SeaEventLog::new(db.clone()), journal_config()));
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse de tour"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(provider)),
            Arc::clone(&hub),
        ));
        (db, hub, manager)
    }

    /// Attend (5 s max) que le journal porte au moins `want` lignes pour la session —
    /// l'écriture du hub est asynchrone (tâche de lot).
    async fn journaled(db: &DatabaseConnection, id: &SessionId, want: u64) {
        let log = SeaEventLog::new(db.clone());
        for _ in 0..500 {
            if log
                .last_seq(id)
                .await
                .expect("le journal se relit")
                .is_some_and(|seq| seq >= want)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("le journal n'atteint pas le curseur {want}");
    }

    /// `count` événements d'hôte publiés sur `id`, numérotés `i`.
    fn publish_hosts(hub: &EventHub, id: &SessionId, count: u64) {
        for index in 0..count {
            hub.publish_host(id, "h", json!({ "i": index }))
                .expect("la publication hote est valide");
        }
    }

    /// Les identifiants des lignes `id:` d'un tampon SSE, dans l'ordre du flux.
    fn ids_in(buffer: &str) -> Vec<u64> {
        buffer
            .lines()
            .filter_map(|line| line.strip_prefix("id: "))
            .filter_map(|id| id.parse().ok())
            .collect()
    }

    /// Requête `GET …/events` avec un en-tête `Last-Event-ID` facultatif.
    async fn get_events_with(
        manager: &SessionManager,
        db: &DatabaseConnection,
        token: &str,
        id: &str,
        last_event_id: Option<&str>,
    ) -> axum::response::Response {
        let mut builder = axum::http::Request::builder()
            .method("GET")
            .uri(events_url(id))
            .header("Authorization", format!("Bearer {token}"));
        if let Some(cursor) = last_event_id {
            builder = builder.header("Last-Event-ID", cursor.to_owned());
        }
        let request = builder.body(axum::body::Body::empty()).expect("requete valide");
        app(manager.clone(), db.clone())
            .oneshot(request)
            .await
            .expect("le routeur repond")
    }

    // ── Scénarios ────────────────────────────────────────────────────────────

    /// Scenario « les événements arrivent dans l'ordre avec leur nom » : `turn_started`, des
    /// `text_delta`, `turn_ended`, ids croissants.
    #[tokio::test(flavor = "multi_thread")]
    async fn les_evenements_arrivent_dans_l_ordre_avec_leur_nom() {
        let (db, _hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("text/event-stream"),
            "le type du flux est `text/event-stream`"
        );
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-cache"),
            "`Cache-Control: no-cache`"
        );
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lance");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("event: turn_ended")).await;
        let started = buffer.find("event: turn_started").expect("turn_started emis");
        let delta = buffer.find("event: text_delta").expect("des text_delta emis");
        let ended = buffer.find("event: turn_ended").expect("turn_ended emis");
        assert!(
            started < delta && delta < ended,
            "l'ordre est respecte : {buffer}"
        );
        let ids: Vec<u64> = buffer
            .lines()
            .filter_map(|line| line.strip_prefix("id: "))
            .filter_map(|id| id.parse().ok())
            .collect();
        assert!(
            ids.windows(2).all(|pair| pair[0] < pair[1]),
            "les ids sont croissants : {ids:?}"
        );
        assert!(ids.len() >= 3, "un id par evenement : {ids:?}");
    }

    /// Scenario « un événement hôte traverse sans interprétation » : `event: host`, `data` portant
    /// `type` = `host`, le `kind` publié et le `payload` tel que publié.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_evenement_hote_traverse_sans_interpretation() {
        let (db, hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        hub.publish_host(&handle.id, "dashboard.show", json!({ "trace_id": "abc" }))
            .expect("la publication hote est valide");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("event: host")).await;
        let payload: serde_json::Value = serde_json::from_str(
            buffer
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .expect("une ligne data"),
        )
        .expect("le data est du JSON");
        assert_eq!(
            payload["kind"]["type"],
            json!("host"),
            "le discriminant est `host` : {payload}"
        );
        assert_eq!(
            payload["kind"]["kind"],
            json!("dashboard.show"),
            "le nom publie est porte"
        );
        assert_eq!(
            payload["kind"]["payload"],
            json!({ "trace_id": "abc" }),
            "le payload est rendu tel quel"
        );
    }

    /// Scenario « les événements de délégation sortent sous leur nom » (2026-12-07) : le flux
    /// sert, dans l'ordre, `auto_turn_started`, `watcher_disarmed` (par `publish_delegation`) et
    /// `run_interrupted` (par `hub.emit` amont), avec un `data:` JSON dont `type` vaut le même
    /// nom ; aucun ne porte de texte de tâche ni de watcher au-delà de l'identifiant.
    #[tokio::test(flavor = "multi_thread")]
    async fn les_evenements_de_dlegation_sortent_sous_leur_nom() {
        let (db, hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        hub.publish_delegation(
            &handle.id,
            SessionEventKind::AutoTurnStarted {
                watchers: vec!["w1".to_owned()],
            },
        )
        .expect("la publication est valide");
        hub.publish_delegation(
            &handle.id,
            SessionEventKind::WatcherDisarmed {
                watcher: "w1".to_owned(),
            },
        )
        .expect("la publication est valide");
        let run = RunId::new("r1").expect("un identifiant de run non vide");
        hub.emit(Event::new(
            handle.id.clone(),
            Timestamp::from_millis(1_730_000_000_000),
            EventKind::RunInterrupted {
                run,
                session: handle.id.clone(),
            },
        ));
        let mut body = body_stream(response);
        // La fin est atteinte quand le troisième événement a livré sa ligne `data:`.
        let buffer = read_until(&mut body, |text| {
            text.contains("event: run_interrupted") && text.matches("data: ").count() >= 3
        })
        .await;
        let auto = buffer
            .find("event: auto_turn_started")
            .expect("auto_turn_started emis");
        let disarmed = buffer
            .find("event: watcher_disarmed")
            .expect("watcher_disarmed emis");
        let interrupted = buffer
            .find("event: run_interrupted")
            .expect("run_interrupted emis");
        assert!(
            auto < disarmed && disarmed < interrupted,
            "l'ordre est respecte : {buffer}"
        );
        let datas: Vec<serde_json::Value> = buffer
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|line| serde_json::from_str(line).expect("le data est du JSON"))
            .collect();
        assert_eq!(datas.len(), 3, "un data par evenement : {buffer}");
        assert_eq!(
            datas[0]["kind"],
            json!({"type": "auto_turn_started", "watchers": ["w1"]}),
            "l'evenement typé ne porte que les identifiants de watchers"
        );
        assert_eq!(
            datas[1]["kind"],
            json!({"type": "watcher_disarmed", "watcher": "w1"}),
            "le desarmement ne porte que l'identifiant du watcher"
        );
        assert_eq!(
            datas[2]["kind"],
            json!({"type": "run_interrupted", "run": "r1", "session": handle.id.as_str()}),
            "l'interruption ne porte que les identifiants du run et de sa session"
        );
    }

    /// Scenario « un tour lancé par un watcher arrive sur le flux sans message préalable »
    /// (2026-12-07, case H10) : une session épinglée dont un minuteur d'échéance est armé et un
    /// watcher `LaunchTurn` sur la source `timer` ; la connexion SSE est ouverte, le gestionnaire
    /// est avancé d'un pas — le flux reçoit `auto_turn_started`, `turn_started` puis `turn_ended`
    /// (issue `valid`) ; aucun événement `user_message` n'est fabriqué par le flux ; le flux
    /// reste ouvert après `turn_ended` (un événement hôte publié ensuite l'atteint).
    // sse.sdd (Scenario « un tour lancé par un watcher arrive sur le flux sans message
    // préalable », case H10) : le test vérifie chaque assertion du Scenario d'un tenant —
    // découper le test en sous-fonctions masquerait la couverture du Scenario (précédent
    // `./../interactive/manager.rs` case H4).
    #[allow(
        clippy::too_many_lines,
        reason = "sse.sdd Scenario case H10 : le test vérifie chaque assertion d'un tenant, le découper masquerait la couverture"
    )]
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_tour_lance_par_un_watcher_arrive_sur_le_flux_sans_message_prealable() {
        let db = test_db().await;
        install(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_h10(db.clone());
        let hub = Arc::new(EventHub::new(None, 256));
        // Le fournisseur scripté répond au tour humain, puis au tour automatique du watcher.
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(final_text("reponse de tour")),
            Ok(final_text("relance servie")),
        ]));
        let gate = TurnGate::new();
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let manager = SessionManager::new(deps_h10(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Arc::clone(&hub),
            clock,
            Arc::clone(&table),
            gate.clone(),
        ));
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        // Le premier tour crée le pilote ; il se termine sans rien armer (session non épinglée).
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        attendre_tour_fin(&gate, &handle.id).await;
        // Le `Given` du Scenario : un minuteur d'échéance échu 60 s plus tard, un watcher
        // `LaunchTurn` sur la source `timer`, puis l'épinglage de la session.
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        pilote
            .driver
            .timers()
            .add(Timer::deadline("t-h10", Timestamp::from_millis(1_060_000)))
            .expect("le minuteur s'arme");
        pilote
            .driver
            .watchers()
            .add(
                Watcher::new(
                    "w-h10",
                    "timer",
                    "true",
                    WatcherAction::LaunchTurn("relance".to_owned()),
                )
                .expect("le watcher de test se construit"),
            )
            .expect("le watcher s'arme");
        let _issue = table.pin(&handle.id, horloge.now());
        assert!(table.is_pinned(&handle.id), "la session est epinglee");
        // Le minuteur échoit 120 s plus tard ; la connexion SSE est ouverte sur la session.
        horloge.advance(Duration::from_secs(120));
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        let mut body = body_stream(response);
        // Le gestionnaire est avancé d'un pas : le watcher tire et le tour automatique démarre.
        let demarres = manager.tick_once().await;
        assert_eq!(demarres, 1, "le watcher declenche un tour automatique");
        let buffer = read_until(&mut body, |text| text.contains("event: turn_ended")).await;
        let auto = buffer
            .find("event: auto_turn_started")
            .expect("auto_turn_started emis");
        let started = buffer.find("event: turn_started").expect("turn_started emis");
        let ended = buffer.find("event: turn_ended").expect("turn_ended emis");
        assert!(
            auto < started && started < ended,
            "l'ordre est respecte : {buffer}"
        );
        assert!(
            !buffer.contains("user_message"),
            "aucun evenement user_message n'est fabrique par le flux : {buffer}"
        );
        let datas: Vec<serde_json::Value> = buffer
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|line| serde_json::from_str(line).expect("le data est du JSON"))
            .collect();
        let demarrage = datas
            .iter()
            .find(|data| data["kind"]["type"] == json!("auto_turn_started"))
            .expect("le data d'auto_turn_started est servi");
        assert_eq!(
            demarrage["kind"]["watchers"],
            json!(["w-h10"]),
            "le demarrage porte l'identifiant du watcher : {demarrage}"
        );
        let fin = datas
            .iter()
            .find(|data| data["kind"]["type"] == json!("turn_ended"))
            .expect("le data de turn_ended est servi");
        assert_eq!(
            fin["kind"]["outcome"],
            json!("valid"),
            "le tour rendu est valide : {fin}"
        );
        assert_eq!(
            fin["kind"]["response"],
            json!("relance servie"),
            "le tour automatique rend la reponse scriptee : {fin}"
        );
        // Le flux reste ouvert après `turn_ended` : un événement hôte publié ensuite l'atteint
        // (un flux fermé ne rendrait jamais ce fragment).
        hub.publish_host(&handle.id, "h.apres", json!({}))
            .expect("la publication hote est valide");
        let suite = read_until(&mut body, |text| text.contains("event: host")).await;
        assert!(
            suite.contains("h.apres"),
            "le flux reste ouvert apres turn_ended : {suite}"
        );
    }

    /// Scenario « la déconnexion n'annule pas le tour » : le client ferme le flux en cours de
    /// tour, l'état est quand même sauvegardé (la tâche du tour est détachée, ./manager.sdd).
    #[tokio::test(flavor = "multi_thread")]
    async fn la_deconnexion_n_annule_pas_le_tour() {
        let (db, _hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lance");
        let mut body = body_stream(response);
        let first = next_chunk(&mut body)
            .await
            .expect("le flux livre le debut du tour");
        assert!(
            first.contains("event: turn_started") || first.contains("event: text_delta"),
            "le client lit un debut de tour : {first:?}"
        );
        drop(body); // le client se deconnecte : rien n'annule le tour
        wait_state(&db, "alice", &handle.id, |etat| {
            etat.contains("bonjour") && etat.contains("reponse de tour")
        })
        .await;
    }

    /// Scenario « session d'un autre » : `bob` ouvre le flux d'alice → `404` sans en-tête
    /// `text/event-stream` (la traduction d'erreur ordinaire précède tout en-tête SSE).
    #[tokio::test(flavor = "multi_thread")]
    async fn session_d_un_autre() {
        let (db, _hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let bob = token_for(&db, "bob").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let probe = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(
            probe.status(),
            axum::http::StatusCode::OK,
            "le flux s'ouvre pour la proprietaire"
        );
        let response = get_events(&manager, &db, &bob, handle.id.as_str()).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "introuvable indiscernable"
        );
        assert_ne!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default(),
            "text/event-stream",
            "aucun en-tete SSE n'est pose sur le 404"
        );
    }

    /// Scenario « retard » : 300 événements publiés pendant que le flux n'est pas lu (capacité
    /// 256) → `event: lagged` avec `missed > 0`, puis le flux continue.
    #[tokio::test(flavor = "multi_thread")]
    async fn retard() {
        let (db, hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        for index in 0..300 {
            hub.publish_host(&handle.id, "h", json!({ "i": index }))
                .expect("la publication hote est valide");
        }
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("event: lagged")).await;
        let payload: serde_json::Value = serde_json::from_str(
            buffer
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .expect("une ligne data"),
        )
        .expect("le data du lagged est du JSON");
        let missed = payload["missed"].as_u64().expect("missed est un nombre");
        assert!(missed > 0, "des evenement perdus sont declares : {payload}");
        let buffer = read_until(&mut body, |text| text.contains("event: host")).await;
        assert!(
            buffer.contains("event: host"),
            "le flux continue apres le lagged : {buffer}"
        );
    }

    /// Scenario « battement » : aucun événement pendant 20 s (horloge tokio en pause, avance
    /// automatique) → le commentaire `: keepalive` est émis.
    #[tokio::test]
    async fn battement() {
        let (db, _hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        let mut body = body_stream(response);
        tokio::time::pause();
        // 30 s > 15 s : sous horloge en pause, l'avance automatique saute au prochain minuteur
        // réel (le battement) et non au délai de lecture.
        let piece = tokio::time::timeout(Duration::from_secs(30), body.next())
            .await
            .expect("le battement est emis dans les 30 s");
        let chunk = piece.expect("le flux n'est pas termine");
        assert!(
            chunk.contains(": keepalive"),
            "le commentaire SSE est emis : {chunk:?}"
        );
    }

    /// Scenario « fin de session » : `close` ferme le canal du hub → le flux se termine.
    #[tokio::test(flavor = "multi_thread")]
    async fn fin_de_session() {
        let (db, _hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        let mut body = body_stream(response);
        manager.close("alice", &handle.id).await;
        let end = tokio::time::timeout(Duration::from_secs(5), async move {
            while body.next().await.is_some() {}
        })
        .await;
        assert!(end.is_ok(), "le flux s'est arrete de lui-meme");
    }

    /// Verrou du code rendu sur panne de sérialisation (`Must` de `./sse.sdd` : `event: error`
    /// `data: {"code":"MRD-LYMAILLE-…"}`) : le code est `MRD-LYMAILLE-012`, variante
    /// `Serialization` de `../error.sdd` (arbitrage du 2026-11-05) — plus `-009`, doublon de
    /// `Store`. Le corps ne porte qu'un code nu, aucun contenu de session.
    #[test]
    fn panne_de_serialisation_rend_le_code_012() {
        assert_eq!(
            super::serialization_error_body(),
            r#"{"code":"MRD-LYMAILLE-012"}"#,
            "le corps rendu par `serialization_error_event` porte le code unique -012"
        );
    }

    /// Émission de la variante (arbitrage du 2026-11-06) : le corps rendu est celui que produit
    /// le chemin d'erreur pour @`LymailleError::Serialization` — le préfixe de sa `Display` (le
    /// code, verrouillé par `../error.sdd`), rendu en JSON `{"code": …}`. Plus aucune constante
    /// nue dans `./sse.rs` : si le code de la variante bouge, ce test et le verrou `-012` ne
    /// peuvent plus être verts ensemble.
    #[test]
    fn corps_derive_de_la_variante_serialization() {
        let erreur = crate::lymaille::error::LymailleError::Serialization("cause expurgée".to_owned());
        let display = erreur.to_string();
        let code = display
            .split_once(':')
            .map_or(display.as_str(), |(code, _cause)| code);
        assert_eq!(
            super::serialization_error_body(),
            json!({ "code": code }).to_string(),
            "le corps rendu egale le corps que produit le chemin d'erreur pour la variante Serialization"
        );
    }

    /// Scenario « une panne de sérialisation n'interrompt pas le flux » : l'encodeur injecté
    /// échoue sur le deuxième événement ; le flux rend `event: error` à sa place, le premier et
    /// le troisième sont normaux, et le flux reste ouvert jusqu'à `Closed`.
    #[tokio::test(flavor = "multi_thread")]
    async fn une_panne_de_serialisation_n_interrompt_pas_le_flux() {
        let (_db, hub, manager) = setup().await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let subscription = manager
            .subscribe("alice", &handle.id)
            .await
            .expect("l'abonnement de la proprietaire");
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let encoder = move |session_event: &crate::lymaille::interactive::event::SessionEvent,
                            id: Option<u64>| {
            if counter.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(crate::lymaille::error::LymailleError::Serialization(
                    "panne injectee".to_owned(),
                ))
            } else {
                super::encode_event(session_event, id)
            }
        };
        let response = axum::response::IntoResponse::into_response(axum::response::sse::Sse::new(
            super::event_stream(subscription, false, encoder),
        ));
        let mut body = body_stream(response);
        for index in 0..3 {
            hub.publish_host(&handle.id, "h", json!({ "i": index }))
                .expect("la publication hote est valide");
        }
        manager.close("alice", &handle.id).await;
        let buffer = tokio::time::timeout(Duration::from_secs(5), async {
            let mut buffer = String::new();
            while let Some(chunk) = body.next().await {
                buffer.push_str(&chunk);
            }
            buffer
        })
        .await
        .expect("le flux se termine a la fermeture de la session");
        let names: Vec<&str> = buffer
            .lines()
            .filter_map(|line| line.strip_prefix("event: "))
            .collect();
        assert_eq!(
            names,
            ["host", "error", "host"],
            "le deuxieme evenement est remplace par `error` : {buffer}"
        );
        assert!(
            buffer.contains(r#"data: {"code":"MRD-LYMAILLE-012"}"#),
            "le corps de l'erreur porte le code -012 : {buffer}"
        );
        assert!(
            buffer.contains(r#""i":0"#) && buffer.contains(r#""i":2"#),
            "le premier et le troisieme evenements sont emis normalement : {buffer}"
        );
    }

    // ── Reprise par `Last-Event-ID` (issue #81, lot 3) ────────────────────────

    /// Scenario « la reprise sert les événements manqués puis le direct » (lot 3) : journal 1 à
    /// 5, `Last-Event-ID: 3`, sixième publié après l'ouverture — `id: 4`, `id: 5`, `id: 6` dans
    /// cet ordre, chacun une seule fois.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_reprise_sert_les_evenements_manques_puis_le_direct() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 5);
        journaled(&db, &handle.id, 5).await;
        let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("3")).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        hub.publish_host(&handle.id, "h", json!({ "i": 5 }))
            .expect("le sixieme est publie");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("id: 6")).await;
        assert_eq!(
            ids_in(&buffer),
            vec![4, 5, 6],
            "rejeu 4 et 5 puis direct 6, chacun une seule fois : {buffer}"
        );
    }

    /// Scenario « les `id` sont les curseurs du journal » (lot 3) : deux événements publiés avant
    /// l'ouverture, trois après, aucun `Last-Event-ID` — les `id:` rendus portent les curseurs du
    /// journal (3, 4, 5), pas un compteur de connexion (1, 2, 3).
    #[tokio::test(flavor = "multi_thread")]
    async fn les_id_sont_les_curseurs_du_journal() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 2);
        journaled(&db, &handle.id, 2).await;
        let response = get_events(&manager, &db, &alice, handle.id.as_str()).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        publish_hosts(&hub, &handle.id, 3);
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| ids_in(text).len() >= 3).await;
        assert_eq!(
            ids_in(&buffer),
            vec![3, 4, 5],
            "les lignes id: sont les curseurs du journal, pas un compteur de connexion : {buffer}"
        );
    }

    /// Scenario « un `Last-Event-ID` invalide est ignoré » (lot 3) : `abc`, `-1`, vide et hors
    /// `u64` — quatre réponses `200`, aucune erreur ; et le direct seul est servi (aucun rejeu).
    #[tokio::test(flavor = "multi_thread")]
    async fn un_last_event_id_invalide_est_ignore() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 5);
        journaled(&db, &handle.id, 5).await;
        for header in ["abc", "-1", "", "99999999999999999999999"] {
            let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some(header)).await;
            assert_eq!(
                response.status(),
                axum::http::StatusCode::OK,
                "un Last-Event-ID `{header}` invalide n'est jamais une erreur 400"
            );
            assert_eq!(
                response
                    .headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok()),
                Some("text/event-stream"),
                "le flux s'ouvre comme sans en-tete"
            );
            drop(response);
        }
        // Aucun rejeu : seul l'événement direct suivant arrive, avec son curseur.
        let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("abc")).await;
        hub.publish_host(&handle.id, "h", json!({ "i": 5 }))
            .expect("le sixieme est publie");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("event: host")).await;
        assert_eq!(ids_in(&buffer), vec![6], "aucun rejeu, le direct seul : {buffer}");
    }

    /// Scenario « un curseur au-delà du dernier ne rejoue rien » (lot 3) : journal 1 à 5,
    /// `Last-Event-ID: 99`, sixième publié — seul le sixième est servi, sans trou annoncé.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_curseur_au_dela_du_dernier_ne_rejoue_rien() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 5);
        journaled(&db, &handle.id, 5).await;
        let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("99")).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        hub.publish_host(&handle.id, "h", json!({ "i": 5 }))
            .expect("le sixieme est publie");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("event: host")).await;
        assert!(
            !buffer.contains("event: lagged"),
            "un curseur au-dela du dernier n'annonce aucun trou : {buffer}"
        );
        assert_eq!(ids_in(&buffer), vec![6], "seul le sixieme est servi : {buffer}");
    }

    /// Scenario « la reprise après une purge annonce le trou » (lot 3) : 1 à 40 purgés (41 à 50
    /// conservés), `Last-Event-ID: 10` — `event: lagged` `{"missed":30}` en tête, puis 41 à 50.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_reprise_apres_une_purge_annonce_le_trou() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 50);
        journaled(&db, &handle.id, 50).await;
        db.execute_unprepared("DELETE FROM miryad_lymaille_session_events WHERE seq <= 40")
            .await
            .expect("les curseurs 1 a 40 sont purges");
        let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("10")).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| ids_in(text).len() >= 10).await;
        assert!(
            buffer.contains("event: lagged") && buffer.contains(r#"{"missed":30}"#),
            "les curseurs 11 a 40 ont disparu, annonce en tete : {buffer}"
        );
        let lagged = buffer.find("event: lagged").expect("le trou est annonce");
        let premier = buffer.find("id: 41").expect("41 est le premier rejoue");
        assert!(lagged < premier, "le lagged precede le rejeu : {buffer}");
        assert_eq!(
            ids_in(&buffer),
            (41..=50).collect::<Vec<u64>>(),
            "41 a 50 sont relus en ordre : {buffer}"
        );
    }

    /// Scenario « sans journal, `Last-Event-ID` ne change rien » (lot 3) : hub sans journal,
    /// en-tête `3` — aucun rejeu, `id:` reste le compteur de la connexion (1, 2, 3).
    #[tokio::test(flavor = "multi_thread")]
    async fn sans_journal_last_event_id_ne_change_rien() {
        let (db, hub, manager) = setup().await;
        let alice = token_for(&db, "alice").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let response = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("3")).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK, "le flux s'ouvre");
        publish_hosts(&hub, &handle.id, 3);
        let mut body = body_stream(response);
        let buffer = read_until(&mut body, |text| text.contains("id: 3")).await;
        assert_eq!(
            ids_in(&buffer),
            vec![1, 2, 3],
            "le compteur de connexion, pas de rejeu : {buffer}"
        );
    }

    /// Scenario « la reprise d'une session d'un autre est un 404 » (lot 3) : `bob` envoie
    /// `Last-Event-ID: 3` sur la session d'alice — `404` sans en-tête SSE, aucune lecture du
    /// journal (le cloisonnement précède la relecture, ./../interactive/manager.sdd).
    #[tokio::test(flavor = "multi_thread")]
    async fn la_reprise_d_une_session_d_un_autre_est_un_404() {
        let (db, hub, manager) = setup_journal().await;
        let alice = token_for(&db, "alice").await;
        let bob = token_for(&db, "bob").await;
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        publish_hosts(&hub, &handle.id, 3);
        journaled(&db, &handle.id, 3).await;
        let response = get_events_with(&manager, &db, &bob, handle.id.as_str(), Some("3")).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "introuvable indiscernable, rejeu compris"
        );
        assert_ne!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default(),
            "text/event-stream",
            "aucun en-tete SSE n'est pose sur le 404"
        );
        let probe = get_events_with(&manager, &db, &alice, handle.id.as_str(), Some("3")).await;
        assert_eq!(
            probe.status(),
            axum::http::StatusCode::OK,
            "la proprietaire retrouve son flux avec rejeu"
        );
    }
}
