use super::*;
use crate::auth::PrincipalSource;
use crate::auth::cookie::build_set_cookie;
use crate::auth::oidc::{MockOidcClient, OidcIdentity};
use crate::auth::token::issue_token;
use crate::mcp::OutputFormat;
use crate::migration::Migrator;
use crate::resource::{AccessPolicy, HookError, MiryadResource};
use crate::users::resolve_user;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use sea_orm::entity::prelude::*;
use sea_orm::{ActiveModelTrait, ConnectionTrait, Database, Schema, Set};
use sea_orm_migration::MigratorTrait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

/// Entité fixture `recipes` — `OwnerOnly` en lecture et écriture, colonne de
/// possession explicite, et `before_create` hostile (rejet `HOOK-42` / « titre vide »)
/// pour le scenario de hook applicatif : la création MCP échoue toujours sur cette
/// entité, les quatre autres operations sont intactes.
mod recipe {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "recipes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub owner_id: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "recipes"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn owner_column() -> Option<Column> {
            Some(Column::OwnerId)
        }
        fn before_create<C>(
            db: &C,

            _active: ActiveModel,
            _principal: &AuthPrincipal,
        ) -> impl std::future::Future<Output = Result<ActiveModel, HookError>> + Send
        where
            C: sea_orm::ConnectionTrait,
        {
            let _ = db;
            async move { Err(HookError::with_code("HOOK-42", "titre vide")) }
        }
    }
}

/// Fixture de l'amendement 2026-11-11 (DSD `hooks-async` `AC-1`) — `before_create` lit la
/// table `recipes` par la connexion reçue et rejette `WIDGET-REF` quand elle est vide. La
/// fixture `recipe` conserve son rejet `HOOK-42` : c'est une entité distincte, et la table
/// `recipes` sert de référentiel lu. `[?]` — le `Scenario` nomme l'outil `recipes_create` ;
/// ce nom appartient à la fixture `recipe`, la fixture de lecture est donc `refrecipes`.
mod refrecipe {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "refrecipes")]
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
            "refrecipes"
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
        async fn before_create<C>(
            db: &C,
            active: ActiveModel,
            _principal: &AuthPrincipal,
        ) -> Result<ActiveModel, HookError>
        where
            C: sea_orm::ConnectionTrait,
        {
            match super::recipe::Entity::find().one(db).await {
                Ok(Some(_)) => Ok(active),
                Ok(None) => Err(HookError::with_code("WIDGET-REF", "referenced row is missing")),
                Err(erreur) => Err(HookError::new(format!("referenced row read failed: {erreur}"))),
            }
        }
    }
}

/// Fixture de politique de l'amendement 2026-11-14 (issue #77, `../rest/core.sdd`) — lecture
/// `Public`, écriture `OwnerOnly`, colonne de possession explicite : sous lecture `Public`
/// l'existence de la ligne est publique, le refus d'écriture d'autrui reste
/// `RestError::Forbidden` → `-32001` — le seul chemin de refus qui rende encore `-32001` et la
/// trace `warn` depuis le 404 uniforme des lectures `OwnerOnly`.
/// `[?]` — le `Scenario` nomme l'outil `recipes_delete` ; ce nom appartient à la fixture
/// `recipe`, la fixture de politique est donc `public_reads` (même choix que `refrecipes` au
/// cycle `hooks-async`).
mod public_read {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "public_reads")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub label: String,
        pub owner_id: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "public_reads"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn owner_column() -> Option<Column> {
            Some(Column::OwnerId)
        }
    }
}

/// Seconde entité fixture (lecture `Public`) — sert au scenario d'ordre déterministe
/// de `tools/list` (`articles_*` avant `recipes_*`).
mod article {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "articles")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub owner_id: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "articles"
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

/// Fixture du `Scenario` « l'inputSchema de _list décrit les colonnes filtrables et triables »
/// (amendement 2026-11-13, issue #78) — `project_id` (entier) et `kind` (texte) filtrables,
/// `created_at` triable, pas de `filter_column`. Table `schema_filterables`.
mod schema_filterable {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "schema_filterables")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub project_id: i32,
        pub kind: String,
        pub created_at: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "schema_filterables"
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
        fn filterable_columns() -> Vec<Column> {
            vec![Column::ProjectId, Column::Kind]
        }
        fn sortable_columns() -> Vec<Column> {
            vec![Column::CreatedAt]
        }
    }
}

fn state_around(db: DatabaseConnection) -> MiryadAuthState {
    MiryadAuthState {
        oidc_client: Arc::new(MockOidcClient::default()),
        cookie_key: cookie::Key::from(&[0u8; 64]),
        post_login_redirect: "/".to_string(),
        post_logout_redirect: "/".to_string(),
        db,
        secure_cookies: false,
        token_pepper: String::new(),
    }
}

/// Base `SQLite` en mémoire migrée (table des tokens présente, `issue_token` usable)
/// avec les trois tables de fixtures créées.
async fn migrated_state() -> MiryadAuthState {
    let db = Database::connect("sqlite::memory:")
        .await
        .expect("in-memory sqlite connects");
    Migrator::up(&db, None).await.expect("migrations apply cleanly");
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(recipe::Entity))
        .await
        .expect("recipes table creates");
    db.execute(&schema.create_table_from_entity(article::Entity))
        .await
        .expect("articles table creates");
    db.execute(&schema.create_table_from_entity(public_read::Entity))
        .await
        .expect("public_reads table creates");
    state_around(db)
}

/// Base migrée mais sans aucune table d'entité — la table `recipes` manque, toute
/// operation de l'entité echoue en `DbErr` detaille (scenario de panne de base).
async fn migrated_state_without_entities() -> MiryadAuthState {
    let db = Database::connect("sqlite::memory:")
        .await
        .expect("in-memory sqlite connects");
    Migrator::up(&db, None).await.expect("migrations apply cleanly");
    state_around(db)
}

fn app(state: MiryadAuthState, format: OutputFormat) -> Router {
    let mut registry = McpToolRegistry::new(format);
    registry.register::<recipe::Entity>();
    mcp_router(registry).with_state(state)
}

fn app_with_articles(state: MiryadAuthState, format: OutputFormat) -> Router {
    let mut registry = McpToolRegistry::new(format);
    registry.register::<recipe::Entity>();
    registry.register::<article::Entity>();
    mcp_router(registry).with_state(state)
}

fn app_with_public_reads(state: MiryadAuthState, format: OutputFormat) -> Router {
    let mut registry = McpToolRegistry::new(format);
    registry.register::<public_read::Entity>();
    mcp_router(registry).with_state(state)
}

fn app_with_schema_filterables(state: MiryadAuthState, format: OutputFormat) -> Router {
    let mut registry = McpToolRegistry::new(format);
    registry.register::<schema_filterable::Entity>();
    mcp_router(registry).with_state(state)
}

fn principal(subject: &str) -> AuthPrincipal {
    AuthPrincipal {
        subject: subject.to_string(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::ApiToken { token_id: 0 },
    }
}

async fn bearer_for(db: &DatabaseConnection, subject: &str) -> String {
    issue_token(db, subject, "handler-test", None, "")
        .await
        .expect("issuing succeeds")
        .token
}

async fn insert_recipe(db: &DatabaseConnection, id: i32, title: &str, owner_id: i32) {
    recipe::ActiveModel {
        id: Set(id),
        title: Set(title.to_string()),
        owner_id: Set(owner_id),
    }
    .insert(db)
    .await
    .expect("fixture row inserts");
}

async fn insert_public_read(db: &DatabaseConnection, id: i32, label: &str, owner_id: i32) {
    public_read::ActiveModel {
        id: Set(id),
        label: Set(label.to_string()),
        owner_id: Set(owner_id),
    }
    .insert(db)
    .await
    .expect("fixture row inserts");
}

// ——— JWT et cookie de session (gabarit duplique de ../auth/dual.rs) ———

fn make_jwt(exp: u64) -> String {
    use base64::Engine as _;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp}}}"#));
    format!("header.{payload}.sig")
}

fn future_exp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock is after epoch")
        .as_secs()
        + 3600
}

fn valid_session_cookie(state: &MiryadAuthState) -> String {
    let set_cookie = build_set_cookie(
        &OidcIdentity {
            id_token: make_jwt(future_exp()),
            subject: "session-user".to_string(),
            email: None,
            preferred_username: None,
        },
        &state.cookie_key,
        state.secure_cookies,
    );
    set_cookie
        .split(';')
        .next()
        .expect("cookie pair present")
        .to_string()
}

// ——— Requêtes et réponses servies ———

struct Served {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Served {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("corps JSON-RPC interpretable")
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    fn content_type(&self) -> Option<&str> {
        self.headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
    }
}

async fn serve(app: Router, req: Request<Body>) -> Served {
    let resp = app.oneshot(req).await.expect("router does not fail");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("readable body");
    Served {
        status,
        headers,
        body: body.to_vec(),
    }
}

fn request(method: &str, uri: &str, extra: &[(&'static str, String)], body: Body) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in extra {
        builder = builder.header(*name, value);
    }
    builder.body(body).expect("valid request")
}

fn bearer_header(token: &str) -> (&'static str, String) {
    ("Authorization", format!("Bearer {token}"))
}

fn json_body(text: &str) -> Body {
    Body::from(text.to_string())
}

/// `POST /mcp` authentifie par bearer, `Content-Type: application/json`.
async fn post_mcp(app: Router, token: &str, body: Body) -> Served {
    let bearer = bearer_header(token);
    let req = request(
        "POST",
        "/mcp",
        &[("Content-Type", "application/json".to_string()), bearer],
        body,
    );
    serve(app, req).await
}

async fn post_json(app: Router, token: &str, body: &str) -> Served {
    post_mcp(app, token, json_body(body)).await
}

// ——— Capture des traces (gabarit de ../auth/dual.rs, niveau en tete de ligne) ———

#[derive(Clone, Default)]
struct CapturedTraces(Arc<Mutex<Vec<String>>>);

impl CapturedTraces {
    fn lines(&self) -> Vec<String> {
        self.0.lock().expect("test mutex is not poisoned").clone()
    }
    fn at_level(&self, level: &str) -> Vec<String> {
        self.lines()
            .into_iter()
            .filter(|line| line.starts_with(level))
            .collect()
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
        let line = format!("{} {}", event.metadata().level(), visitor.finish());
        self.0.lock().expect("test mutex is not poisoned").push(line);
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

// ——— Sérialisation des tests du module ———
//
// Le cache d'interet de `tracing` est global et par callsite. Un test voisin sans
// capture qui emet le meme callsite `warn!` (par exemple
// `appel_refuse_par_la_politique…`, bisecte 2026-10-02) pendant la fenetre de capture
// d'un test voisin peut fixer l'entree de ce callsite a « jamais » pour la generation
// en cours : l'evenement ne remonte alors plus jusqu'a la `CaptureLayer` et
// l'assertion de comptage devient un tirage. Seuls les tests de handler.rs emettent
// les callsites `warn!`/`error!` captures ici — ils sont donc serialises deux a deux,
// ce qui supprime la course sans cacher le comportement observe.

/// Nombre de tours de test deja distribues.
static TEST_TAKEN: AtomicUsize = AtomicUsize::new(0);
/// Numéro de tour autorise a passer.
static TEST_TURN: AtomicUsize = AtomicUsize::new(0);

/// Garde de tour : rend la main au tour suivant a la fin du test, y compris sur panic.
struct SerialTurn(usize);

impl Drop for SerialTurn {
    fn drop(&mut self) {
        TEST_TURN.store(self.0.wrapping_add(1), Ordering::SeqCst);
    }
}

/// Prend le prochain tour de test. A appeler en tete de chaque test du module :
/// le tour est rendu a la fin du corps (Drop), y compris en cas d'echec d'assertion.
/// L'attente bloque le fil de test (chaque `#[tokio::test]` a son propre runtime
/// mono-fil) jusqu'a son tour — les autres tests tournent sur d'autres fils libtest.
fn serial_turn() -> SerialTurn {
    let mine = TEST_TAKEN.fetch_add(1, Ordering::SeqCst);
    while TEST_TURN.load(Ordering::SeqCst) != mine {
        std::thread::yield_now();
    }
    SerialTurn(mine)
}

// ——— Les 23 Scenario de `handler.sdd` + la parite de `Done when` ———

/// `Scenario` : « tools/call valide avec token API ».
#[tokio::test]
async fn tools_call_valide_avec_token_api() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let alice_id = resolve_user(&state.db, "alice", None).await.expect("resolve").id;
    insert_recipe(&state.db, 1, "Tarte aux pommes", alice_id).await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
            app(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recipes_get","arguments":{"id":1}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    assert_eq!(
        served.content_type(),
        Some("application/json"),
        "CONTENT_TYPE exact, sans charset : {:?}",
        served.headers.get(axum::http::header::CONTENT_TYPE)
    );
    let body = served.json();
    assert_eq!(body["jsonrpc"], "2.0");
    assert_eq!(body["id"], 1);
    assert!(
        !body.as_object().expect("objet").contains_key("error"),
        "`error` absent : {body}"
    );
    assert_eq!(body["result"]["content"][0]["type"], "text");
    let text = body["result"]["content"][0]["text"].as_str().expect("bloc text");
    let record: Value = serde_json::from_str(text).expect("le rendu est du JSON parsable");
    assert_eq!(record["title"], "Tarte aux pommes");
}

/// `Scenario` : « session cookie authentifie un tools/call comme le bearer ».
#[tokio::test]
async fn session_cookie_authentifie_un_tools_call_comme_le_bearer() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let session_id = resolve_user(&state.db, "session-user", None)
        .await
        .expect("resolve")
        .id;
    insert_recipe(&state.db, 1, "Tarte aux pommes", session_id).await;
    let cookie = valid_session_cookie(&state);
    let token = bearer_for(&state.db, "session-user").await;
    let call = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recipes_get","arguments":{"id":1}}}"#;

    let served = serve(
        app(state.clone(), OutputFormat::Json),
        request(
            "POST",
            "/mcp",
            &[
                ("Content-Type", "application/json".to_string()),
                ("Cookie", cookie),
            ],
            json_body(call),
        ),
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert!(!body.as_object().expect("objet").contains_key("error"));
    let session_text = body["result"]["content"][0]["text"].as_str().expect("bloc text");

    // Aucune distinction de `PrincipalSource` sur le fil : le meme appel porte un
    // enregistrement identique par bearer que par session.
    let served_token = post_json(app(state, OutputFormat::Json), &token, call).await;
    assert_eq!(served_token.status, StatusCode::OK);
    let token_body = served_token.json();
    let token_text = token_body["result"]["content"][0]["text"]
        .as_str()
        .expect("bloc text");
    assert_eq!(
        session_text, token_text,
        "le fil ne trahit pas la source du principal"
    );
}

/// `Scenario` : « requete sans credentials est rejetee 401 avant corps » — corps
/// non parsable livré, aucune erreur JSON-RPC n'apparait (regle « deux niveaux »).
#[tokio::test]
async fn requete_sans_credentials_est_rejetee_401_avant_corps() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let served = serve(
        app(state, OutputFormat::Json),
        request(
            "POST",
            "/mcp",
            &[("Content-Type", "application/json".to_string())],
            json_body("not-a-json"),
        ),
    )
    .await;
    assert_eq!(served.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        served.text(),
        "MRD-AUTH-001: not authenticated (no session cookie)"
    );
    assert!(
        !served.text().contains("\"error\"") && !served.text().contains("-32700"),
        "le refus est HTTP, pas une enveloppe JSON-RPC : {}",
        served.text()
    );
}

/// `Scenario` : « bearer invalide ne retombe pas sur le cookie » — la session valide
/// presente n'est jamais consultee (sinon ce serait un `200`).
#[tokio::test]
async fn bearer_invalide_ne_retombe_pas_sur_le_cookie() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let cookie = valid_session_cookie(&state);
    let served = serve(
        app(state, OutputFormat::Json),
        request(
            "POST",
            "/mcp",
            &[
                ("Content-Type", "application/json".to_string()),
                ("Authorization", "Bearer mrd_pas_un_token".to_string()),
                ("Cookie", cookie),
            ],
            json_body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#),
        ),
    )
    .await;
    assert_eq!(served.status, StatusCode::UNAUTHORIZED);
    assert_eq!(served.text(), "MRD-AUTH-014: invalid or unknown API token");
    assert!(
        !served.text().contains("result"),
        "aucun `result` rendu : {}",
        served.text()
    );
}

/// `Scenario` : « seule la méthode POST est admise » — `405` corps vide et en-tete
/// `Allow: POST` sur GET, PUT, OPTIONS et DELETE.
#[tokio::test]
async fn seule_la_methode_post_est_admise_sur_mcp() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    for method in ["GET", "PUT", "OPTIONS", "DELETE"] {
        let served = serve(
            app(state.clone(), OutputFormat::Json),
            request(
                method,
                "/mcp",
                &[("Content-Type", "application/json".to_string())],
                Body::empty(),
            ),
        )
        .await;
        assert_eq!(served.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert!(served.body.is_empty(), "corps vide attendu : {:?}", served.body);
        assert_eq!(
            served.headers.get("allow"),
            Some(&HeaderValue::from_static("POST")),
            "Allow: POST sur {method}"
        );
    }
}

/// `Scenario` : « le chemin /mcp ne se sert pas avec un slash final ».
#[tokio::test]
async fn le_chemin_mcp_ne_se_set_pas_avec_un_slash_final() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let bearer = bearer_header(&token);
    let served = serve(
        app(state, OutputFormat::Json),
        request(
            "POST",
            "/mcp/",
            &[("Content-Type", "application/json".to_string()), bearer],
            json_body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#),
        ),
    )
    .await;
    assert_eq!(served.status, StatusCode::NOT_FOUND);
    assert!(
        served.body.is_empty(),
        "aucun dispatch ne tourne : {:?}",
        served.body
    );
}

/// `Scenario` : « corps JSON non syntaxique rend -32700 sous 200 » — corps exact
/// affirme, octets non UTF-8 inclus (arbitre 2026-09-29).
#[tokio::test]
async fn corps_json_non_syntaxique_rend_moins_32700_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let expected = json!({
        "jsonrpc": "2.0",
        "id": null,
        "error": { "code": -32700, "message": "MRD-MCP-009: parse error" }
    });
    let served = post_json(app(state.clone(), OutputFormat::Json), &token, "{oops").await;
    assert_eq!(served.status, StatusCode::OK);
    assert_eq!(served.json(), expected);

    let served = post_mcp(
        app(state, OutputFormat::Json),
        &token,
        Body::from(vec![0xFFu8, 0xFE]),
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    assert_eq!(
        served.json(),
        expected,
        "les octets non UTF-8 rendent la meme enveloppe"
    );
}

/// `Scenario` : « Content-Type non JSON est rejeté 415 après l'auth » — corps exact
/// d'axum, l'`AuthPrincipal` a ete extrait d'abord.
#[tokio::test]
async fn content_type_non_json_est_rejete_415_apres_l_auth() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = serve(
        app(state, OutputFormat::Json),
        request(
            "POST",
            "/mcp",
            &[("Content-Type", "text/plain".to_string()), bearer_header(&token)],
            json_body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#),
        ),
    )
    .await;
    assert_eq!(served.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        served.text(),
        "Expected request with `Content-Type: application/json`"
    );
}

/// `Scenario` : « enveloppe invalide rend -32600 sous 200 » — `method` absent,
/// `jsonrpc` 1.0, `id` booleen : message exact a chaque fois (arbitre 2026-09-29).
#[tokio::test]
async fn enveloppe_invalide_rend_moins_32600_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let app = app(state, OutputFormat::Json);
    for body in [
        r#"{"jsonrpc":"2.0","params":{}}"#,
        r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
        r#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#,
    ] {
        let served = post_json(app.clone(), &token, body).await;
        assert_eq!(served.status, StatusCode::OK, "{body}");
        let value = served.json();
        assert!(
            value.as_object().expect("objet").contains_key("id") && value["id"].is_null(),
            "`id` present valant null : {value}"
        );
        assert_eq!(value["error"]["code"], -32600, "{body}");
        assert_eq!(
            value["error"]["message"].as_str().expect("message"),
            "MRD-MCP-010: invalid request"
        );
    }
}

/// `Scenario` : « batch refuse en -32600 » — une seule reponse, aucun dispatch.
#[tokio::test]
async fn batch_refuse_en_moins_32600() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
        app(state, OutputFormat::Json),
        &token,
        r#"[{"jsonrpc":"2.0","id":1,"method":"tools/list"}]"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let value = served.json();
    assert!(value.is_object(), "une seule reponse objet, pas un lot : {value}");
    assert!(value["id"].is_null());
    assert_eq!(value["error"]["code"], -32600);
}

/// `Scenario` : « notification sans id répond 202 quelle que soit la méthode » —
/// methode connue ou inconnue, corps vide, avant tout dispatch.
#[tokio::test]
async fn notification_sans_id_repond_202_quelle_que_soit_la_methode() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let app = app(state, OutputFormat::Json);
    for body in [
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","method":"aucune/methode"}"#,
    ] {
        let served = post_json(app.clone(), &token, body).await;
        assert_eq!(served.status, StatusCode::ACCEPTED, "{body}");
        assert!(served.body.is_empty(), "corps vide attendu : {:?}", served.body);
    }
}

/// `Scenario` : « id null explicite rend -32600, pas un 202 » (arbitre 2026-09-29).
#[tokio::test]
async fn id_null_explicite_rend_moins_32600_pas_un_202() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
        app(state, OutputFormat::Json),
        &token,
        r#"{"jsonrpc":"2.0","method":"tools/list","id":null}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let value = served.json();
    assert!(
        value.as_object().expect("objet").contains_key("id") && value["id"].is_null(),
        "`id` present valant null : {value}"
    );
    assert_eq!(value["error"]["code"], -32600);
}

/// `Scenario` : « initialize annonce la version du serveur, quelle que soit celle
/// du client » — params du client non lus, id rendu verbatim.
#[tokio::test]
async fn initialize_annonce_la_version_du_serveur() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
            app(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":"abc-123","method":"initialize","params":{"protocolVersion":"1999-01-01","capabilities":{}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(body["result"]["capabilities"], json!({ "tools": {} }));
    assert_eq!(body["result"]["serverInfo"]["name"], "miryad-core");
    assert_eq!(
        body["result"]["serverInfo"]["version"],
        env!("CARGO_PKG_VERSION"),
        "version comparee a CARGO_PKG_VERSION, pas a un litteral"
    );
    assert_eq!(body["id"], "abc-123", "l'id est rendu verbatim");
}

/// `Scenario` : « tools/list déclare cinq tools par entité » — ordre deterministe
/// (`articles_*` avant `recipes_*`, puis l'ordre des operations), schemas exacts,
/// descriptions litterales inchangees par le format `Custom`.
#[tokio::test]
async fn tools_list_declare_cinq_tools_par_entite() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
        app_with_articles(state, OutputFormat::Custom("Recette : {{title}}".to_string())),
        &token,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/list"}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    let tools = body["result"]["tools"].as_array().expect("tableau de tools");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("nom"))
        .collect();
    assert_eq!(
        names,
        [
            "articles_list",
            "articles_get",
            "articles_create",
            "articles_update",
            "articles_delete",
            "recipes_list",
            "recipes_get",
            "recipes_create",
            "recipes_update",
            "recipes_delete",
        ],
        "ordre deterministe : noms croissants puis l'ordre des operations"
    );

    let by_name = |name: &str| -> Value {
        tools
            .iter()
            .find(|tool| tool["name"] == name)
            .cloned()
            .unwrap_or_else(|| panic!("tool {name} absent"))
    };
    let id_schema = json!({
        "type": "object",
        "properties": { "id": { "type": "integer" } },
        "required": ["id"],
    });
    for name in ["recipes_get", "recipes_update", "recipes_delete"] {
        assert_eq!(by_name(name)["inputSchema"], id_schema, "{name}");
    }
    let list = by_name("recipes_list");
    let list_properties = list["inputSchema"]["properties"]
        .as_object()
        .expect("proprietes de recipes_list");
    // L'ordre de declaration (page, per_page, filter) est porte par registry.sdd :
    // `serde_json::Map` est un BTreeMap sans `preserve_order`, les cles lues sont
    // donc triees alphabetairement sur tout le chemin handler -> fil.
    assert_eq!(
        list_properties.keys().map(String::as_str).collect::<Vec<_>>(),
        ["filter", "page", "per_page"]
    );
    assert_eq!(list_properties["page"]["type"], "integer");
    assert_eq!(list_properties["per_page"]["type"], "integer");
    assert_eq!(list_properties["filter"]["type"], "string");
    assert!(
        !list["inputSchema"]
            .as_object()
            .expect("schema")
            .contains_key("required"),
        "aucun requis pour recipes_list : {list}"
    );
    assert_eq!(
        by_name("recipes_create")["inputSchema"],
        json!({ "type": "object" })
    );

    // Les descriptions sont les litteraux de la spec — l'`OutputFormat::Custom`
    // n'y introduit aucun template ni texte.
    assert_eq!(by_name("recipes_list")["description"], "List recipes, paginated");
    assert_eq!(
        by_name("recipes_get")["description"],
        "Get a single recipes by id"
    );
    assert_eq!(by_name("recipes_create")["description"], "Create a new recipes");
    assert_eq!(
        by_name("recipes_update")["description"],
        "Update an existing recipes by id"
    );
    assert_eq!(by_name("recipes_delete")["description"], "Delete a recipes by id");
    for tool in tools {
        let description = tool["description"].as_str().expect("description");
        assert!(
            !description.contains("{{"),
            "aucun gabarit dans une description : {description}"
        );
    }
}

/// `Scenario` : « l'inputSchema de _list décrit les colonnes filtrables et triables » (issue
/// #78) — schéma exact de `schema_filterables_list` : `page`/`per_page` inchangés,
/// une propriété par colonne filtrable (type dérivé de la colonne), `sort` énuméré sur les
/// colonnes triables, `order` `asc`|`desc`, `filter` toujours déclaré, pas de
/// `required`, pas d'`additionalProperties`.
#[tokio::test]
async fn list_input_schema_decrit_colonnes_filtrables_et_triables() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
        app_with_schema_filterables(state, OutputFormat::Json),
        &token,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/list"}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    let tools = body["result"]["tools"].as_array().expect("tableau de tools");
    let list = tools
        .iter()
        .find(|tool| tool["name"] == "schema_filterables_list")
        .unwrap_or_else(|| panic!("schema_filterables_list absent : {body}"));
    assert_eq!(
        list["inputSchema"],
        json!({
            "type": "object",
            "properties": {
                "page": { "type": "integer" },
                "per_page": { "type": "integer" },
                "filter": { "type": "string" },
                "project_id": { "type": "integer" },
                "kind": { "type": "string" },
                "sort": { "type": "string", "enum": ["created_at"] },
                "order": { "type": "string", "enum": ["asc", "desc"] },
            },
        })
    );
}

/// `Scenario` : « méthode JSON-RPC sans dispatch répond -32601 préfixé sous 200 ».
#[tokio::test]
async fn methode_sans_dispatch_rend_moins_32601_prefixe_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
        app(state, OutputFormat::Json),
        &token,
        r#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32601);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "MRD-MCP-008: method not found: ping"
    );
    assert!(
        !body.as_object().expect("objet").contains_key("result"),
        "`result` absent : {body}"
    );
    assert_eq!(body["id"], 7);
}

/// `Scenario` : « outil inconnu au dispatch répond -32601 sous 200 » — suffixe hors
/// table et ressource absente rendent la variante `UnknownTool` avec le nom recu.
#[tokio::test]
async fn outil_inconnu_au_dispatch_rend_moins_32601_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let app = app(state, OutputFormat::Json);
    for (id, name) in [(11, "recipes_ping"), (12, "ghost_list")] {
        let params = json!({ "name": name, "arguments": {} });
        let served = post_json(
            app.clone(),
            &token,
            &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{params}}}"#),
        )
        .await;
        assert_eq!(served.status, StatusCode::OK);
        let body = served.json();
        assert_eq!(body["error"]["code"], -32601, "{name}");
        assert_eq!(
            body["error"]["message"].as_str().expect("message"),
            format!("MRD-MCP-006: unknown tool: {name}")
        );
        assert_eq!(body["id"], id);
    }
}

/// `Scenario` : « params invalides pour tools/call répond -32602 sous 200 » —
/// `name` non textuel, `arguments` absents faute de cle requise, et `recipes_list`
/// sans arguments qui reussit (arbitre 2026-09-29).
#[tokio::test]
async fn params_invalides_pour_tools_call_rendent_moins_32602_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let app = app(state, OutputFormat::Json);

    let served = post_json(
        app.clone(),
        &token,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":123}}"#,
    )
    .await;
    let body = served.json();
    assert_eq!(served.status, StatusCode::OK);
    assert_eq!(body["error"]["code"], -32602);
    assert!(
        body["error"]["message"]
            .as_str()
            .expect("message")
            .starts_with("MRD-MCP-005: invalid params"),
        "message préfixé MRD-MCP-005 : {:?}",
        body["error"]["message"]
    );

    let served = post_json(
        app.clone(),
        &token,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"recipes_get"}}"#,
    )
    .await;
    let body = served.json();
    assert_eq!(
        body["error"]["code"], -32602,
        "arguments vides, faute de la cle id"
    );
    assert!(
        body["error"]["message"]
            .as_str()
            .expect("message")
            .starts_with("MRD-MCP-005: invalid params"),
        "{body}"
    );

    let served = post_json(
        app,
        &token,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"recipes_list"}}"#,
    )
    .await;
    let body = served.json();
    assert!(
        !body.as_object().expect("objet").contains_key("error"),
        "recipes_list sans arguments reussit : {body}"
    );
    assert_eq!(body["result"]["content"][0]["type"], "text");
}

/// `Scenario` : « appel refusé par la politique rend -32001 sous 200 » — l'echec de
/// politique ne se dit pas en `403` comme en REST ; `data` absent. Amendement 2026-11-14
/// (issue #77) : le Given est porte a la fixture lecture `Public` / ecriture `OwnerOnly` —
/// sous lecture `OwnerOnly`, le `delete` d'autrui rendrait `-32002` (404 uniforme,
/// `../rest/core.sdd`) et non `-32001`.
#[tokio::test]
async fn appel_refuse_par_la_politique_rend_moins_32001_sous_200() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let other_id = resolve_user(&state.db, "autre-possesseur", None)
        .await
        .expect("resolve")
        .id;
    insert_public_read(&state.db, 1, "Tarte d'autrui", other_id).await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
            app_with_public_reads(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"public_reads_delete","arguments":{"id":1}}}"#,
        )
        .await;
    assert_eq!(
        served.status,
        StatusCode::OK,
        "l'echec de politique n'est pas un 403"
    );
    let body = served.json();
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "MRD-MCP-001: forbidden"
    );
    assert!(
        !body["error"]
            .as_object()
            .expect("objet error")
            .contains_key("data"),
        "`data` absent : {body}"
    );
}

/// `Scenario` : « hook applicatif rend -32000 avec son code dans data » — message
/// nu du hook, aucun prefixe `MRD-`, `data` exactement `{"code":"HOOK-42"}`.
#[tokio::test]
async fn hook_applicatif_rend_moins_32000_avec_son_code_dans_data() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let served = post_json(
            app(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recipes_create","arguments":{"id":0,"title":"Gaspacho","owner_id":0}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32000);
    assert_eq!(body["error"]["message"].as_str().expect("message"), "titre vide");
    assert_eq!(body["error"]["data"], json!({ "code": "HOOK-42" }));
}

/// `Scenario` : « hook qui lit la base et refuse rend le même -32000 que le hook sans base »
/// (amendement 2026-11-11, DSD `hooks-async` `AC-1`) — le refus fondé sur une lecture en base
/// traverse `rest::core` et `From<RestError>` sans décision propre à MCP ; rien n'est écrit.
/// `[?]` — le `Scenario` nomme `recipes_create`/`recipes_get`, noms portés par la fixture
/// `recipe` (hook `HOOK-42`) ; la fixture de lecture est `refrecipes`, les outils sont donc
/// `refrecipes_create`/`refrecipes_get`, contrat par ailleurs identique.
#[tokio::test]
async fn hook_qui_lit_la_base_refuse_en_32000() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let schema = Schema::new(state.db.get_database_backend());
    state
        .db
        .execute(&schema.create_table_from_entity(refrecipe::Entity))
        .await
        .expect("refrecipes table creates");
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register::<refrecipe::Entity>();
    let router = mcp_router(registry).with_state(state.clone());
    let token = bearer_for(&state.db, "alice").await;

    let served = post_json(
            router.clone(),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"refrecipes_create","arguments":{"id":0,"title":"Gaspacho"}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32000);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "referenced row is missing",
        "le message nu du hook, sans préfixe de la crate"
    );
    assert_eq!(body["error"]["data"], json!({ "code": "WIDGET-REF" }));
    assert!(
        !body["error"]["message"]
            .as_str()
            .expect("message")
            .contains("MRD-"),
        "aucun code MRD-* sur le chemin d'un hook : {body}"
    );

    // Aucune écriture n'a eu lieu : la table `refrecipes` est vide, le rejeu du `get` échoue
    // en `-32002`.
    let served = post_json(
            router,
            &token,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"refrecipes_get","arguments":{"id":1}}}"#,
        )
        .await;
    let body = served.json();
    assert_eq!(body["error"]["code"], -32002);
}

/// `Scenario` : « delete valide rend la confirmation fixe, sous tout format » —
/// texte exactement `deleted` en `Json` comme en `Markdown`, et la relire ensuite
/// echoue bien en `-32002` (l'effet en base a eu lieu).
#[tokio::test]
async fn delete_valide_rend_la_confirmation_fixe_sous_tout_format() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let alice_id = resolve_user(&state.db, "alice", None).await.expect("resolve").id;
    let token = bearer_for(&state.db, "alice").await;

    for (format, row) in [(OutputFormat::Json, 1), (OutputFormat::Markdown, 2)] {
        insert_recipe(&state.db, row, "A supprimer", alice_id).await;
        let params = json!({ "name": "recipes_delete", "arguments": { "id": row } });
        let served = post_json(
            app(state.clone(), format),
            &token,
            &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{params}}}"#),
        )
        .await;
        assert_eq!(served.status, StatusCode::OK);
        let body = served.json();
        assert!(
            !body.as_object().expect("objet").contains_key("error"),
            "aucune erreur apres suppression commise : {body}"
        );
        let content = body["result"]["content"].as_array().expect("content");
        assert_eq!(content.len(), 1, "bloc unique");
        assert_eq!(content[0]["type"], "text");
        assert_eq!(
            content[0]["text"].as_str().expect("texte"),
            "deleted",
            "la confirmation fixe ne depend pas du gabarit de rendu"
        );
    }

    let served = post_json(
            app(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"recipes_get","arguments":{"id":1}}}"#,
        )
        .await;
    assert_eq!(
        served.json()["error"]["code"],
        -32002,
        "l'enregistrement est bien supprime"
    );
}

/// `Scenario` : « corps au-dessus de la limite par défaut répond 413 » — corps
/// d'axum prefixe `Failed to buffer the request body: `, aucune enveloppe emise.
#[tokio::test]
async fn corps_au_dessus_de_la_limite_par_defaut_repond_413() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let token = bearer_for(&state.db, "alice").await;
    let padding = "a".repeat(2 * 1024 * 1024 + 8);
    let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{{"pad":"{padding}"}}}}"#);
    let served = post_json(app(state, OutputFormat::Json), &token, &body).await;
    assert_eq!(served.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        served.text().starts_with("Failed to buffer the request body: "),
        "corps attendu prefixe : {}",
        &served.text()[..served.text().len().min(80)]
    );
    assert!(
        !served.text().contains("jsonrpc"),
        "aucune enveloppe JSON-RPC emise"
    );
}

/// `Scenario` : « panne de base rend un -32603 générique et trace le détail » —
/// message fil generique sans texte de driver, exactement un evenement `error`
/// portant le detail de la `DbErr` (arbitre 2026-09-29).
#[tokio::test]
async fn panne_de_base_rend_un_moins_32603_generique_et_trace_le_detail() {
    let _tour = serial_turn();
    let state = migrated_state_without_entities().await;
    let token = bearer_for(&state.db, "alice").await;
    let (_guard, captured) = capture_traces();
    let served = post_json(
        app(state, OutputFormat::Json),
        &token,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recipes_list","arguments":{}}}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32603);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "MRD-MCP-003: database error"
    );
    assert!(
        !served.text().contains("no such table"),
        "le detail de la DbErr ne sort jamais sur le fil : {}",
        served.text()
    );

    let errors = captured.at_level("ERROR");
    assert_eq!(errors.len(), 1, "exactement un evenement error : {errors:?}");
    assert!(
        errors[0].contains("no such table"),
        "la trace porte le detail de la DbErr : {}",
        errors[0]
    );
}

/// `Scenario` : « appel interdit trace un warn sans arguments » — un evenement
/// `warn` pour le `-32001`, jamais les arguments ni un secret. Amendement 2026-11-14
/// (issue #77) : meme fixture que le Scenario « appel refusé par la politique rend -32001
/// sous 200 » (lecture `Public` / ecriture `OwnerOnly`) — seul chemin de refus rendant
/// encore `-32001` et donc le `warn` correspondant.
#[tokio::test]
async fn appel_interdit_trace_un_warn_sans_arguments() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let other_id = resolve_user(&state.db, "autre-possesseur", None)
        .await
        .expect("resolve")
        .id;
    insert_public_read(&state.db, 1, "Tarte d'autrui", other_id).await;
    let token = bearer_for(&state.db, "alice").await;
    let (_guard, captured) = capture_traces();
    let served = post_json(
            app_with_public_reads(state, OutputFormat::Json),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"public_reads_delete","arguments":{"id":1}}}"#,
        )
        .await;
    assert_eq!(served.json()["error"]["code"], -32001);
    let warns = captured.at_level("WARN");
    assert_eq!(
        warns.len(),
        1,
        "un evenement warn est capture : lignes={:?} status={:?} body={}",
        captured.lines(),
        served.status,
        served.text()
    );
    for line in captured.lines() {
        assert!(!line.contains(&token), "aucune trace ne porte le token : {line}");
        assert!(
            !line.contains("arguments"),
            "aucune trace ne porte les arguments : {line}"
        );
    }
}

/// `Done when` : « la parite de surface est tenue : les memes refus que REST
/// produisent la meme decision `rest::core` rendue `-32001`/`-32002` par error.rs
/// (test de comparaison lu, pas suppose) » — la decision vient de `rest::core` lui-meme.
/// Amendement 2026-11-14 (issue #77) : les deux codes restent vivants — `-32001` par refus
/// d'ecriture d'autrui sous lecture `Public` (fixture `public_read` : existence publique,
/// `Forbidden` conserve), `-32002` par `get` d'une ligne d'autrui en lecture `OwnerOnly`
/// (fixture `recipe` : 404 uniforme, pas d'oracle d'existence).
#[tokio::test]
async fn parite_refus_rest_rendus_moins_32001_et_moins_32002() {
    use crate::mcp::error::McpError;
    use crate::rest::error::RestError;

    let _tour = serial_turn();
    let state = migrated_state().await;
    let alice = principal("alice");
    let other_id = resolve_user(&state.db, "autre-possesseur", None)
        .await
        .expect("resolve")
        .id;
    insert_recipe(&state.db, 1, "Tarte d'autrui", other_id).await;
    insert_public_read(&state.db, 1, "Tarte d'autrui", other_id).await;

    // La decision REST nue : ecrire la ligne d'autrui sous lecture `Public` est un
    // `RestError::Forbidden` — l'existence est publique, le refus n'est pas masque en
    // NotFound (arbitrage #77 du 2026-11-14).
    let forbidden = crate::rest::core::delete::<public_read::Entity>(&state.db, &alice, 1)
        .await
        .expect_err("le refus de politique est attendu");
    assert!(matches!(forbidden, RestError::Forbidden), "{forbidden:?}");
    let mcp: McpError = forbidden.into();
    assert_eq!(mcp.rpc_code(), -32001);
    assert_eq!(mcp.wire_message(), "MRD-MCP-001: forbidden");
    assert_eq!(mcp.data(), None);

    // La relire par le noyau REST : en lecture `OwnerOnly`, la ligne d'autrui est un
    // `RestError::NotFound` — la meme reponse qu'un identifiant inexistant (amendement #77
    // du 2026-11-13) ; en MCP, `-32002`.
    let not_found = crate::rest::core::get::<recipe::Entity>(&state.db, &alice, 1)
        .await
        .expect_err("la ligne d'autrui en lecture OwnerOnly est un NotFound");
    assert!(matches!(not_found, RestError::NotFound), "{not_found:?}");
    let mcp: McpError = not_found.into();
    assert_eq!(mcp.rpc_code(), -32002);
    assert_eq!(mcp.wire_message(), "MRD-MCP-002: resource not found");
    assert_eq!(mcp.data(), None);
}

// ——— Outils applicatifs (issue #86, tâche A3) ———

/// Schéma des `Scenario` de l'issue #86 : un objet exigeant la propriété entière
/// `occurrence` (même fixture que `./app_tool.rs`).
fn occurrence_schema() -> Value {
    json!({
        "type": "object",
        "required": ["occurrence"],
        "properties": { "occurrence": { "type": "integer" } }
    })
}

/// `Scenario` : « tools/list expose un outil applicatif après les entités (issue #86) » —
/// les cinq tools de `recipes` puis `analyse`, `description` et `inputSchema` verbatim de
/// l'enregistrement.
#[tokio::test]
async fn tools_list_expose_un_util_applicatif_apres_les_entites() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register_tool(
        "analyse",
        "Analyse une occurrence",
        occurrence_schema(),
        AccessPolicy::Public,
        |_db, _principal, _arguments| async { Ok(json!({ "verdict": "ok" })) },
    );
    let token = bearer_for(&state.db, "alice").await;
    let router = mcp_router(registry).with_state(state);
    let served = post_json(
        router,
        &token,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
    )
    .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    let tools = body["result"]["tools"].as_array().expect("tableau de tools");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("nom"))
        .collect();
    assert_eq!(
        names,
        [
            "recipes_list",
            "recipes_get",
            "recipes_create",
            "recipes_update",
            "recipes_delete",
            "analyse",
        ],
        "l'outil applicatif suit les cinq déclarations de l'entité (FR-8)"
    );
    let analyse = tools
        .iter()
        .find(|tool| tool["name"] == "analyse")
        .unwrap_or_else(|| panic!("analyse absent : {body}"));
    assert_eq!(analyse["description"], "Analyse une occurrence");
    assert_eq!(
        analyse["inputSchema"],
        occurrence_schema(),
        "inputSchema verbatim, aucune réécriture ni additionalProperties ajouté"
    );
}

/// `Scenario` : « tools/call dispatche un outil applicatif et rend son résultat (issue #86) » —
/// `Public`, arguments conformes : bloc `content` de type `text` rendant `verdict`, gestionnaire
/// appelé une fois.
#[tokio::test]
async fn tools_call_dispatche_un_util_applicatif_et_rend_son_resultat() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register_tool(
        "analyse",
        "Analyse une occurrence",
        occurrence_schema(),
        AccessPolicy::Public,
        move |_db, _principal, _arguments| {
            let calls = Arc::clone(&handler_calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "verdict": "ok" }))
            }
        },
    );
    let token = bearer_for(&state.db, "alice").await;
    let router = mcp_router(registry).with_state(state);
    let served = post_json(
            router,
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"analyse","arguments":{"occurrence":7}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert!(
        !body.as_object().expect("objet").contains_key("error"),
        "aucune erreur attendue : {body}"
    );
    assert_eq!(body["result"]["content"][0]["type"], "text");
    let text = body["result"]["content"][0]["text"].as_str().expect("bloc text");
    let record: Value = serde_json::from_str(text).expect("le rendu Record est du JSON parsable");
    assert_eq!(record["verdict"], "ok");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "le gestionnaire a été appelé une fois"
    );
}

/// `Scenario` : « un principal refusé rend -32001 sans exécuter le gestionnaire (issue #86) » —
/// `AdminOnly` hors admin, arguments conformes : `-32001`, compteur à zéro.
#[tokio::test]
async fn principal_refuse_dun_util_applicatif_rend_moins_32001_sans_executer_le_gestionnaire() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register_tool(
        "analyse",
        "Analyse une occurrence",
        occurrence_schema(),
        AccessPolicy::AdminOnly,
        move |_db, _principal, _arguments| {
            let calls = Arc::clone(&handler_calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "verdict": "ok" }))
            }
        },
    );
    let token = bearer_for(&state.db, "alice").await;
    let router = mcp_router(registry).with_state(state);
    let served = post_json(
            router,
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"analyse","arguments":{"occurrence":7}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "MRD-MCP-001: forbidden"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "le gestionnaire n'a pas été appelé"
    );
}

/// `Scenario` : « des arguments non conformes rendent -32602 (issue #86) » — `Public`,
/// `{"occurrence":"sept"}` : `-32602`, gestionnaire jamais appelé. Verrouille aussi la preuve
/// des Tasks : avec la table `tools` consultée d'abord, un nom inconnu rend toujours `-32601`.
#[tokio::test]
async fn arguments_non_conformes_dun_util_applicatif_rendent_moins_32602() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register_tool(
        "analyse",
        "Analyse une occurrence",
        occurrence_schema(),
        AccessPolicy::Public,
        move |_db, _principal, _arguments| {
            let calls = Arc::clone(&handler_calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "verdict": "ok" }))
            }
        },
    );
    let token = bearer_for(&state.db, "alice").await;
    let router = mcp_router(registry).with_state(state);
    let served = post_json(
            router.clone(),
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"analyse","arguments":{"occurrence":"sept"}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32602);
    assert!(
        body["error"]["message"]
            .as_str()
            .expect("message")
            .starts_with("MRD-MCP-005: invalid params"),
        "message préfixé MRD-MCP-005 : {:?}",
        body["error"]["message"]
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "le gestionnaire n'a pas été appelé"
    );

    let served = post_json(
        router,
        &token,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"inconnu","arguments":{}}}"#,
    )
    .await;
    let body = served.json();
    assert_eq!(body["error"]["code"], -32601);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "MRD-MCP-006: unknown tool: inconnu",
        "la consultation préalable de `tools` ne change rien pour un nom inconnu"
    );
}

/// Preuve des Tasks A3 (issue #86) : une erreur `Application` rendue par le gestionnaire
/// traverse la traduction d'./error.rs seul — `-32000`, message nu, `data.code` posé.
#[tokio::test]
async fn erreur_application_dun_util_applicatif_rend_moins_32000_avec_data_code() {
    let _tour = serial_turn();
    let state = migrated_state().await;
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    registry.register::<recipe::Entity>();
    registry.register_tool(
        "analyse",
        "Analyse une occurrence",
        occurrence_schema(),
        AccessPolicy::Public,
        |_db, _principal, _arguments| async move {
            Err::<Value, McpError>(McpError::Application(HookError::with_code(
                "MON-001",
                "occurrence close",
            )))
        },
    );
    let token = bearer_for(&state.db, "alice").await;
    let router = mcp_router(registry).with_state(state);
    let served = post_json(
            router,
            &token,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"analyse","arguments":{"occurrence":7}}}"#,
        )
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let body = served.json();
    assert_eq!(body["error"]["code"], -32000);
    assert_eq!(
        body["error"]["message"].as_str().expect("message"),
        "occurrence close",
        "le message nu de l'hôte, sans préfixe MRD-"
    );
    assert_eq!(body["error"]["data"], json!({ "code": "MON-001" }));
}
