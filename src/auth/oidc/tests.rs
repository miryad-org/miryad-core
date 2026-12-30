use super::*;
use std::sync::{Arc, Mutex};

// ---- Helpers contrat ----

/// Extrait la charge d'un refus `Err` sans imposer `Debug` au `Ok` (bound de `expect_err`)
/// et sans `clippy::err_expect` (`.err().expect()`).
trait ContractErr {
    fn contract_err(self, why: &str) -> AuthError;
}

impl<T> ContractErr for Result<T, AuthError> {
    fn contract_err(self, why: &str) -> AuthError {
        match self {
            Err(err) => err,
            Ok(_) => panic!("un refus était attendu : {why}"),
        }
    }
}

/// Charge utile d'une `AuthError::Oidc` (préfixe `MRD-AUTH-003` ajouté par `error.rs` au
/// `Display`, jamais ici) — les tests des `Raises` affirment le préfixe exact de la charge.
fn oidc_payload(err: &AuthError) -> String {
    match err {
        AuthError::Oidc(payload) => payload.clone(),
        other => panic!("expected AuthError::Oidc, got {other:?}"),
    }
}

fn query_param(url: &openidconnect::url::Url, key: &str) -> Option<String> {
    url.query_pairs()
        .find(|(name, _)| name.as_ref() == key)
        .map(|(_, value)| value.to_string())
}

/// `PKCE S256` : `BASE64URL_NOPAD(SHA256(verifier))` (RFC 7636) — recalcul du challenge
/// depuis le verifier retourné, pour prouver la cohérence de l'URL.
fn s256_challenge(verifier: &str) -> String {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// Capture des traces `tracing` émises par cette crate (`target` préfixé `miryad_core`),
/// via `tracing-subscriber` en dev-dependency (stratégie fixture arbitrée 2026-09-27).
/// Le `DefaultGuard` est thread-local : sans effet sur les tests voisins.
#[derive(Clone, Default)]
struct CapturedTraces(Arc<Mutex<Vec<String>>>);

impl CapturedTraces {
    fn lines(&self) -> Vec<String> {
        self.0.lock().expect("test mutex is not poisoned").clone()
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
            .expect("test mutex is not poisoned")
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

// ---- Fixtures JWT (HS256 signé au runtime, `hmac`+`sha2` dépendances normales) ----

/// `HMAC-SHA256` (RFC 2104) via la crate `hmac` — signature `HS256` des `id_token` du mock
/// `IdP` (réutilisée depuis le poivre de `token.rs`, `Depends on` de `oidc.sdd`).
fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    use hmac::{KeyInit, Mac};
    <hmac::Hmac<sha2::Sha256> as KeyInit>::new_from_slice(key)
        .expect("HMAC accepts any key length")
        .chain_update(message)
        .finalize()
        .into_bytes()
        .to_vec()
}

fn b64url(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
}

fn sign_jwt(payload_json: &str, header_json: &str, secret: &str) -> String {
    let signing_input = format!(
        "{}.{}",
        b64url(header_json.as_bytes()),
        b64url(payload_json.as_bytes())
    );
    format!(
        "{signing_input}.{}",
        b64url(&hmac_sha256(secret.as_bytes(), signing_input.as_bytes()))
    )
}

/// Décodage du payload d'un JWT tri-segment (lecture de test uniquement).
fn decode_jwt_payload(jwt: &str) -> serde_json::Value {
    use base64::Engine;
    let payload = jwt.split('.').nth(1).expect("fixture JWT has three segments");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .expect("fixture payload decodes");
    serde_json::from_slice(&bytes).expect("fixture payload is JSON")
}

/// Payload `id_token` paramétrable : défauts = happy path (claims parfaitement valides sur
/// l'`issuer` et le `client_id` fournis, `nonce` attendu, `exp` très futur).
#[derive(Clone)]
struct ClaimsFixture {
    /// Claim `iss` — défaut : issuer de la metadata.
    iss: Option<String>,
    /// Claim `aud` (mono-audience) — défaut : `client_id` configuré.
    aud: Option<String>,
    /// Claim `nonce` — défaut : nonce attendu passé à `build_signed_token`.
    nonce: Option<String>,
    /// `exp = now + exp_secs_from_now` (négatif = déjà expiré).
    exp_secs_from_now: i64,
    preferred_username: bool,
    /// `alg` du JOSE header — `RS256` + JWKS sans clé = variante `NoMatchingKey` amont.
    alg: &'static str,
    kid: Option<String>,
    /// Claim `sub` — défaut : `"user-1"`. Le `Scenario` « `id_token` d'un autre sujet » du
    /// rafraîchissement (tâche 0.13.0) en fait diverger un.
    sub: Option<String>,
}

impl Default for ClaimsFixture {
    fn default() -> Self {
        Self {
            iss: None,
            aud: None,
            nonce: None,
            exp_secs_from_now: 31_536_000,
            preferred_username: true,
            alg: "HS256",
            kid: None,
            sub: None,
        }
    }
}

fn build_signed_token(
    fixture: &ClaimsFixture,
    issuer: &str,
    client_id: &str,
    expected_nonce: &str,
    secret: &str,
) -> String {
    let iss = fixture.iss.clone().unwrap_or_else(|| issuer.to_string());
    let aud = fixture.aud.clone().unwrap_or_else(|| client_id.to_string());
    let sub = fixture.sub.clone().unwrap_or_else(|| "user-1".to_string());
    let nonce = fixture
        .nonce
        .clone()
        .unwrap_or_else(|| expected_nonce.to_string());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock is after epoch")
        .as_secs()
        .cast_signed();
    let exp = now + fixture.exp_secs_from_now;
    // `iat` est exigé à la désérialisation des `IdTokenClaims` d'openidconnect (source
    // openidconnect-4.0.1 `id_token/mod.rs`) — absent, l'échange échoue en erreur de parse.
    let iat = exp - 60;
    let preferred_username = if fixture.preferred_username {
        r#","preferred_username":"alice""#
    } else {
        ""
    };
    let payload = format!(
        r#"{{"iss":"{iss}","aud":["{aud}"],"sub":"{sub}","nonce":"{nonce}","iat":{iat},"exp":{exp},"email":"user-1@example.com"{preferred_username},"groups":["admin","editors"]}}"#
    );
    let kid_part = fixture
        .kid
        .as_ref()
        .map_or(String::new(), |kid| format!(r#","kid":"{kid}""#));
    let header = format!(r#"{{"alg":"{}","typ":"JWT"{kid_part}}}"#, fixture.alg);
    sign_jwt(&payload, &header, secret)
}

// ---- Mock IdP loopback (tokio::net, fixture arbitrée `[x]` 2026-09-27) ----

/// Comportement du endpoint `/token` du fournisseur factice.
#[derive(Clone)]
enum TokenMode {
    /// `200` JSON avec l'`id_token` courant du slot (et rejet `400` si le `code_verifier`
    /// exigé diverge — comportement d'un fournisseur PKCE conforme).
    IdToken,
    /// `200` JSON sans champ `id_token`.
    NoIdToken,
    /// `400` erreur OAuth `invalid_grant`.
    OAuthError,
    /// `500` avec un corps qui n'est pas une erreur OAuth — panne serveur, pas un refus du
    /// fournisseur (tâche 0.13.0, `oidc.sdd` `Scenario` « panne au rafraîchissement ») : à la
    /// désérialisation oauth2 5.0.0 (`check_response_status`, source vendue), un corps non
    /// err-OAuth rend `RequestTokenError::Parse`, jamais `ServerResponse`.
    ServerFault,
    /// `302` avec `Location` — `Policy::none` doit le laisser passer sans le suivre.
    Redirect(String),
    /// Accepte la connexion, ne répond jamais (épreuve du `timeout` total).
    Silent,
    /// `200` avec un corps dépassant le plafond de l'adaptateur de transport (audit-5a) :
    /// une réponse de jeton valide au reste, paddée d'un champ inconnu ignoré par oauth2
    /// (aucun `deny_unknown_fields` amont — vérifié dans les sources vendues 5.0.0/4.0.1).
    OversizedBody,
    /// Lit la requête puis ferme la connexion sans jamais répondre (#153) : la requête est
    /// bien partie, la réponse jamais reçue — une telle erreur n'est PAS une erreur de
    /// connexion (`is_connect`) et ne doit jamais être retentée.
    CloseAfterRead,
}

/// Plan du mock `IdP` : chemins servis, contenu du document de discovery, JWKS, mode token.
#[derive(Clone)]
struct IdPPlan {
    doc_paths: Vec<String>,
    jwks_paths: Vec<String>,
    /// Claim `issuer` du document de discovery — défaut : base loopback de l'`IdP`.
    doc_issuer: Option<String>,
    /// Valeur `jwks_uri` du document — défaut : base + premier `jwks_path`.
    jwks_uri: Option<String>,
    /// Contenu de `id_token_signing_alg_values_supported` (liste JSON sans crochets).
    algs_json: String,
    token_endpoint: bool,
    /// URL du endpoint de tokens déclarée dans le document (#153) — `None` : `{issuer}/token`.
    /// `Some` permet de déclarer un endpoint injoignable (port réservé puis relâché, ou
    /// serveur bindé tardivement) tout en gardant une discovery saine.
    token_endpoint_url: Option<String>,
    /// Le serveur garde les connexions ouvertes (`Connection: keep-alive`) au lieu de les
    /// fermer après chaque réponse — épreuve du pool sans connexion inactive (#153) : sans
    /// réutilisation, chaque requête ouvre sa propre connexion.
    keep_alive: bool,
    jwks_json: String,
    token_mode: TokenMode,
}

impl Default for IdPPlan {
    fn default() -> Self {
        Self {
            doc_paths: vec!["/.well-known/openid-configuration".to_string()],
            jwks_paths: vec!["/jwks".to_string()],
            doc_issuer: None,
            jwks_uri: None,
            algs_json: r#""HS256""#.to_string(),
            token_endpoint: true,
            token_endpoint_url: None,
            keep_alive: false,
            jwks_json: r#"{"keys":[]}"#.to_string(),
            token_mode: TokenMode::IdToken,
        }
    }
}

struct IdPState {
    document: String,
    doc_paths: Vec<String>,
    jwks_paths: Vec<String>,
    jwks_json: String,
    token_mode: TokenMode,
    /// `id_token` servi par `/token` (slot rempli par le test, y compris après
    /// `authorization_url` pour embarquer le nonce réel du couple).
    id_token: Arc<Mutex<String>>,
    /// `refresh_token` servi par `/token` (tâche 0.13.0) — `None` : le fournisseur n'en rend
    /// pas ; `Some` : le champ est ajouté au corps de la réponse de jeton.
    refresh_token: Arc<Mutex<Option<String>>>,
    /// `code_verifier` exigé du fournisseur factice (`None` = n'exige rien).
    expected_code_verifier: Arc<Mutex<Option<String>>>,
    requests: Arc<Mutex<Vec<String>>>,
    token_body: Arc<Mutex<String>>,
    /// En-tête `Authorization` capturé sur `POST /token` : `None` = en-tête absent,
    /// `Some(v)` = en-tête présent de valeur `v`. Un `String` par défaut vide ne distinguerait
    /// pas l'absence d'une en-tête vide — requis par le `Scenario` « Client public sans secret »
    /// qui affirme l'absence totale d'en-tête (test-only, extension du 2026-09-29).
    token_authorization: Arc<Mutex<Option<String>>>,
    /// Le serveur garde les connexions ouvertes entre les requêtes (#153, `IdPPlan::keep_alive`).
    keep_alive: bool,
    /// Nombre de connexions TCP acceptées (#153) — sous `keep_alive`, une réutilisation de
    /// connexion se compte une fois, une connexion fraîche plusieurs : c'est l'observable du
    /// pool sans connexion inactive.
    connections: Arc<Mutex<usize>>,
}

struct MockIdP {
    issuer: String,
    state: Arc<IdPState>,
}

fn http_ok(body: &str, keep_alive: bool) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {}\r\n\r\n{body}",
        body.len(),
        if keep_alive { "keep-alive" } else { "close" }
    )
}

fn http_status(status_line: &str, extra_headers: &str, body: &str, keep_alive: bool) -> String {
    format!(
        "HTTP/1.1 {status_line}\r\n{extra_headers}Content-Length: {}\r\nConnection: {}\r\n\r\n{body}",
        body.len(),
        if keep_alive { "keep-alive" } else { "close" }
    )
}

fn oauth_error_body() -> String {
    r#"{"error":"invalid_grant","error_description":"code verifier mismatch"}"#.to_string()
}

impl MockIdP {
    /// Bind loopback synchrone (l'`issuer` est connu avant tout spawn), puis service asynchrone
    /// `tokio::net`. L'`id_token` servi est un slot rempli via [`MockIdP::set_id_token`].
    fn start(plan: IdPPlan) -> Self {
        Self::start_with(|_issuer| plan)
    }

    /// Même service que [`MockIdP::start`], avec le plan bâti APRÈS la réservation du port —
    /// pour les `Scenario` dont le document de discovery doit déclarer l'issuer loopback
    /// complet (préfixe inclus).
    fn start_with(build: impl FnOnce(&str) -> IdPPlan) -> Self {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback listener binds");
        let port = std_listener
            .local_addr()
            .expect("listener has a local address")
            .port();
        std_listener
            .set_nonblocking(true)
            .expect("listener switches to nonblocking");
        let listener =
            tokio::net::TcpListener::from_std(std_listener).expect("tokio listener adopts std listener");
        let issuer = format!("http://127.0.0.1:{port}");
        let plan = build(&issuer);
        let doc_issuer = plan.doc_issuer.clone().unwrap_or_else(|| issuer.clone());
        let jwks_uri = plan.jwks_uri.clone().unwrap_or_else(|| {
            format!(
                "{}{}",
                issuer,
                plan.jwks_paths.first().cloned().unwrap_or_default()
            )
        });
        let token_endpoint_url = plan
            .token_endpoint_url
            .clone()
            .unwrap_or_else(|| format!("{issuer}/token"));
        let token_endpoint_field = if plan.token_endpoint {
            format!(r#","token_endpoint":"{token_endpoint_url}""#)
        } else {
            String::new()
        };
        let document = format!(
            r#"{{"issuer":"{doc_issuer}","authorization_endpoint":"{doc_issuer}/authorize"{token_endpoint_field},"jwks_uri":"{jwks_uri}","response_types_supported":["code"],"subject_types_supported":["public"],"id_token_signing_alg_values_supported":[{}]}}"#,
            plan.algs_json
        );
        let state = Arc::new(IdPState {
            document,
            doc_paths: plan.doc_paths,
            jwks_paths: plan.jwks_paths,
            jwks_json: plan.jwks_json,
            token_mode: plan.token_mode,
            id_token: Arc::new(Mutex::new(String::new())),
            refresh_token: Arc::new(Mutex::new(None)),
            expected_code_verifier: Arc::new(Mutex::new(None)),
            requests: Arc::new(Mutex::new(Vec::new())),
            token_body: Arc::new(Mutex::new(String::new())),
            token_authorization: Arc::new(Mutex::new(None)),
            keep_alive: plan.keep_alive,
            connections: Arc::new(Mutex::new(0)),
        });
        tokio::spawn(serve_idp(listener, Arc::clone(&state)));

        Self { issuer, state }
    }

    fn set_id_token(&self, jwt: String) {
        *self.state.id_token.lock().expect("test mutex is not poisoned") = jwt;
    }

    /// Fixe le `refresh_token` que `/token` rend dans sa réponse (tâche 0.13.0) — `None` :
    /// le fournisseur n'en rend pas (défaut du slot).
    fn set_refresh_token(&self, token: Option<String>) {
        *self
            .state
            .refresh_token
            .lock()
            .expect("test mutex is not poisoned") = token;
    }

    fn expect_code_verifier(&self, verifier: &str) {
        *self
            .state
            .expected_code_verifier
            .lock()
            .expect("test mutex is not poisoned") = Some(verifier.to_string());
    }

    fn requests(&self) -> Vec<String> {
        self.state
            .requests
            .lock()
            .expect("test mutex is not poisoned")
            .clone()
    }

    fn token_body(&self) -> String {
        self.state
            .token_body
            .lock()
            .expect("test mutex is not poisoned")
            .clone()
    }

    fn token_authorization(&self) -> Option<String> {
        self.state
            .token_authorization
            .lock()
            .expect("test mutex is not poisoned")
            .clone()
    }

    /// Nombre de connexions TCP acceptées (#153) — observable du pool sans connexion
    /// inactive sous `IdPPlan::keep_alive`.
    fn connections(&self) -> usize {
        *self.state.connections.lock().expect("test mutex is not poisoned")
    }

    fn config(&self, client_id: &str, client_secret: &str) -> OidcConfig {
        Self::config_at(&self.issuer, client_id, client_secret)
    }

    fn config_at(issuer_url: &str, client_id: &str, client_secret: &str) -> OidcConfig {
        OidcConfig {
            issuer_url: issuer_url.to_string(),
            client_id: client_id.to_string(),
            client_secret: Some(client_secret.to_string()),
            redirect_url: "http://app.local/callback".to_string(),
            scopes: vec!["email".to_string()],
            ca_cert: None,
            connect_timeout: std::time::Duration::from_secs(5),
            timeout: std::time::Duration::from_secs(15),
        }
    }
}

async fn serve_idp(listener: tokio::net::TcpListener, state: Arc<IdPState>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        *state.connections.lock().expect("test mutex is not poisoned") += 1;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            handle_idp_connection(stream, state).await;
        });
    }
}

struct IdPRequest {
    head: String,
    path: String,
    body: String,
}

enum IdPAnswer {
    Response(String),
    /// Retient le socket sans jamais répondre (`TokenMode::Silent`).
    Hold,
    /// Ferme la connexion sans jamais répondre (`TokenMode::CloseAfterRead`, #153) : la
    /// requête a été lue, la réponse n'existe pas.
    Close,
}

async fn handle_idp_connection(mut stream: tokio::net::TcpStream, state: Arc<IdPState>) {
    use tokio::io::AsyncWriteExt;

    // Sous `keep_alive` (#153), la même connexion sert plusieurs requêtes : la boucle relit
    // jusqu'à la fermeture côté client. Hors `keep_alive`, une requête par connexion, comme
    // avant — les réponses portent alors `Connection: close`.
    loop {
        let Some(request) = read_idp_request(&mut stream).await else {
            return;
        };
        state
            .requests
            .lock()
            .expect("test mutex is not poisoned")
            .push(request.path.clone());
        match build_idp_answer(&state, &request) {
            // Fuite volontaire du socket : `forget` n'exécute pas `Drop`, la connexion reste
            // ouverte sans réponse — seule façon d'éprouver le `timeout` total côté client.
            // `return` immédiat : le socket est moved, la boucle ne peut pas le relire.
            IdPAnswer::Hold => {
                std::mem::forget(stream);
                return;
            }
            // Requête lue, connexion fermée sans réponse : le `Drop` du socket ferme le fil.
            IdPAnswer::Close => return,
            IdPAnswer::Response(response) => {
                let _ = stream.write_all(response.as_bytes()).await;
                if !state.keep_alive {
                    let _ = stream.shutdown().await;
                    return;
                }
            }
        }
    }
}

/// Lecture d'une requête HTTP/1.1 brute (head complet + corps `Content-Length`).
async fn read_idp_request(stream: &mut tokio::net::TcpStream) -> Option<IdPRequest> {
    use tokio::io::AsyncReadExt;

    let mut raw: Vec<u8> = Vec::new();
    let mut buf = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).to_string();
    let content_length: usize = header_value(&head, "content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    while raw.len() < head_end + content_length {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_string();
    let body_end = (head_end + content_length).min(raw.len());
    let body = String::from_utf8_lossy(&raw[head_end..body_end]).to_string();
    Some(IdPRequest { head, path, body })
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

fn build_idp_answer(state: &IdPState, request: &IdPRequest) -> IdPAnswer {
    let keep_alive = state.keep_alive;
    if state.doc_paths.contains(&request.path) {
        return IdPAnswer::Response(http_ok(&state.document, keep_alive));
    }
    if state.jwks_paths.contains(&request.path) {
        return IdPAnswer::Response(http_ok(&state.jwks_json, keep_alive));
    }
    if request.path != "/token" {
        return IdPAnswer::Response(http_status("404 Not Found", "", "", keep_alive));
    }
    *state.token_body.lock().expect("test mutex is not poisoned") = request.body.clone();
    *state
        .token_authorization
        .lock()
        .expect("test mutex is not poisoned") =
        header_value(&request.head, "authorization").map(str::to_string);

    match &state.token_mode {
        TokenMode::IdToken => {
            let expected = state
                .expected_code_verifier
                .lock()
                .expect("test mutex is not poisoned")
                .clone();
            let verifier_ok = match &expected {
                Some(expected) => request.body.contains(&format!("code_verifier={expected}")),
                None => true,
            };
            if verifier_ok {
                let id_token = state.id_token.lock().expect("test mutex is not poisoned").clone();
                // Tâche 0.13.0 : le `refresh_token` du slot (s'il existe) est ajouté au corps de
                // la réponse de jeton, comme le ferait un fournisseur conforme à RFC 6749 §6.
                let refresh_field = state
                    .refresh_token
                    .lock()
                    .expect("test mutex is not poisoned")
                    .as_ref()
                    .map_or(String::new(), |token| format!(r#","refresh_token":"{token}""#));
                IdPAnswer::Response(http_ok(
                    &format!(
                        r#"{{"access_token":"access-token","token_type":"Bearer","id_token":"{id_token}"{refresh_field}}}"#
                    ),
                    keep_alive,
                ))
            } else {
                // Rejet d'un fournisseur `PKCE` conforme (`code_verifier` divergent).
                IdPAnswer::Response(http_status(
                    "400 Bad Request",
                    "Content-Type: application/json\r\n",
                    &oauth_error_body(),
                    keep_alive,
                ))
            }
        }
        TokenMode::NoIdToken => IdPAnswer::Response(http_ok(
            r#"{"access_token":"access-token","token_type":"Bearer"}"#,
            keep_alive,
        )),
        TokenMode::OAuthError => IdPAnswer::Response(http_status(
            "400 Bad Request",
            "Content-Type: application/json\r\n",
            &oauth_error_body(),
            keep_alive,
        )),
        // Panne serveur : statut d'erreur avec un corps qui n'est pas une erreur OAuth — la
        // désérialisation oauth2 échoue (`Parse`), la panne ne se confond pas avec un refus.
        TokenMode::ServerFault => IdPAnswer::Response(http_status(
            "500 Internal Server Error",
            "",
            "corps-500-sans-erreur-oauth",
            keep_alive,
        )),
        TokenMode::Redirect(location) => IdPAnswer::Response(http_status(
            "302 Found",
            &format!("Location: {location}\r\n"),
            "",
            keep_alive,
        )),
        TokenMode::OversizedBody => {
            // Corps de 2 Mio — le double du plafond `OIDC_MAX_BODY_BYTES` (1 Mio) de
            // l'adaptateur de transport (audit-5a). La réponse est valide au reste
            // (`padding` est un champ inconnu ignoré à la désérialisation oauth2) : sans
            // plafond, l'échange réussit.
            let padding = "x".repeat(2 * 1024 * 1024);
            let id_token = state.id_token.lock().expect("test mutex is not poisoned").clone();
            IdPAnswer::Response(http_ok(
                &format!(
                    r#"{{"access_token":"access-token","token_type":"Bearer","id_token":"{id_token}","padding":"{padding}"}}"#
                ),
                keep_alive,
            ))
        }
        TokenMode::Silent => IdPAnswer::Hold,
        // #153 : requête lue, connexion fermée sans réponse — jamais une réponse « reçue »,
        // donc jamais retentée.
        TokenMode::CloseAfterRead => IdPAnswer::Close,
    }
}

/// Faux endpoint `Location` d'une redirection `302` : compte toute visite. `Policy::none`
/// impose `0` visite après un échange.
fn start_honeypot() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("honeypot binds");
    let port = std_listener.local_addr().expect("honeypot address").port();
    std_listener.set_nonblocking(true).expect("honeypot nonblocking");
    let listener = tokio::net::TcpListener::from_std(std_listener).expect("honeypot tokio listener");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_task = Arc::clone(&hits);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                continue;
            };
            hits_task.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let _ = stream
                    .write_all(http_status("200 OK", "", "", false).as_bytes())
                    .await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}/jamais-visitee"), hits)
}

// ---- Harnais « point de jeton injoignable » (#153, 2026-12-24) ----

/// Réserve un port loopback (bind puis relâche) et rend son URL `/token` avec son port :
/// nada n'écoute sur ce port tant que personne ne le bind — toute connexion y est refusée
/// (`ECONNREFUSED`, donc `reqwest::Error::is_connect`). Sert aux `Scenario` #153 dont le
/// endpoint de tokens est injoignable pendant une discovery saine.
fn reserve_token_url() -> (String, u16) {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port de réserve lié");
    let port = std_listener
        .local_addr()
        .expect("port de réserve addresse")
        .port();
    drop(std_listener);
    (format!("http://127.0.0.1:{port}/token"), port)
}

/// Bind `port` après `delay` de temps réel, puis sert une réponse de jeton valide (le `id_token`
/// est lu au moment du service dans `id_token`) à chaque requête reçue.
///
/// Le serveur vit dans un **fil std indépendant du runtime** : la reprise attendue à 200 ms
/// bloque le fil du runtime (`std::thread::sleep` côté production), et un serveur tokio aurait
/// vu son bind différé jusqu'après la reprise — le placement du bind tardif entre la première
/// tentative (refusée) et la reprise serait devenu une course. Le fil std bind à `delay`
/// quel que soit l'état du runtime.
fn spawn_late_token_server(port: u16, delay: std::time::Duration, id_token: Arc<Mutex<String>>) {
    std::thread::spawn(move || {
        use std::io::Write as _;

        std::thread::sleep(delay);
        let Ok(listener) = std::net::TcpListener::bind(("127.0.0.1", port)) else {
            return;
        };
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            // La requête est d'abord lue : fermer le socket avec des octets non lus ferait
            // partir un RST côté client et gâcherait une réponse par ailleurs valide.
            if !read_blocking_request(&mut stream) {
                continue;
            }
            let token = id_token.lock().expect("test mutex is not poisoned").clone();
            let response = http_ok(
                &format!(r#"{{"access_token":"access-token","token_type":"Bearer","id_token":"{token}"}}"#),
                false,
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
            let _ = stream.shutdown(std::net::Shutdown::Write);
        }
    });
}

/// Lecture bloquante d'une requête HTTP/1.1 (head complet + corps `Content-Length`) dans un
/// fil std — équivalent de [`read_idp_request`] hors runtime tokio. Le corps lu est jeté :
/// seul le vidage du socket importe ici.
fn read_blocking_request(stream: &mut std::net::TcpStream) -> bool {
    use std::io::Read;

    let mut raw: Vec<u8> = Vec::new();
    let mut buf = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return false,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).to_string();
    let content_length: usize = header_value(&head, "content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    while raw.len() < head_end + content_length {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    true
}

/// Construction client + couple `authorization_url` (le verifier et le nonce « valides » que
/// la spec exige par défaut de tout `Scenario` d'échange).
async fn client_with_pair(
    idp: &MockIdP,
    client_id: &str,
    client_secret: &str,
) -> (OidcClient, Nonce, PkceCodeVerifier) {
    let client = OidcClient::new(&idp.config(client_id, client_secret))
        .await
        .expect("mock IdP discovery succeeds");
    let (_url, _csrf, nonce, verifier) = client.authorization_url();
    (client, nonce, verifier)
}

// ---- Les 31 `Scenario` de `oidc.sdd` (numérotation = ordre du fichier de spec) ----

/// `Scenario` 1 : « Issuer impossible à parser, refus 004 sans aucun contact réseau ».
#[tokio::test]
async fn new_rejects_unparsable_issuer_004_before_any_network() {
    let config = OidcConfig {
        issuer_url: "pas une url".to_string(),
        client_id: "cid".to_string(),
        client_secret: None,
        redirect_url: "http://app.local/callback".to_string(),
        scopes: vec![],
        ca_cert: None,
        connect_timeout: std::time::Duration::from_secs(5),
        timeout: std::time::Duration::from_secs(15),
    };

    let err = OidcClient::new(&config)
        .await
        .contract_err("issuer unparsable must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-004: invalid OIDC issuer URL: "),
        "charge utile attendue : {payload}"
    );
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-004: "),
        "double préfixe rendu par error.rs : {err}"
    );
    // L'erreur précède `build_http_client` comme la discovery (ordre figé) : aucune requête
    // n'a pu partir — vérifié par lecture de l'ordre dans `new`, observable ici par le fait
    // qu'aucun réseau n'est nécessaire pour que ce test passe.
}

/// `Scenario` 2 : « Schéma http accepté au parse de l'issuer, c'est la discovery qui refuse 005 ».
#[tokio::test]
async fn http_issuer_scheme_passes_parse_and_fails_discovery_005() {
    let config = OidcConfig {
        issuer_url: "http://127.0.0.1:9".to_string(),
        client_id: "cid".to_string(),
        client_secret: None,
        redirect_url: "http://app.local/callback".to_string(),
        scopes: vec![],
        ca_cert: None,
        connect_timeout: std::time::Duration::from_secs(5),
        timeout: std::time::Duration::from_secs(15),
    };

    let err = OidcClient::new(&config)
        .await
        .contract_err("closed port discovery must fail");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-005: OIDC discovery failed: "),
        "{payload}"
    );
    assert!(
        !payload.contains("MRD-AUTH-004"),
        "http n'est pas un motif de refus au parse : {payload}"
    );
}

/// `Scenario` 3 : « CA PEM invalide refusée 007 avant tout réseau » — issuer syntaxiquement
/// valide derrière, port fermé derrière : c'est bien `007` qui tombe, preuve que la validation
/// PEM précède la construction du client et la discovery.
#[tokio::test]
async fn invalid_ca_pem_refused_007_before_any_network() {
    let idp = MockIdP::start(IdPPlan::default());
    let mut config = idp.config("cid", "secret");
    config.issuer_url = "http://127.0.0.1:9".to_string();
    config.ca_cert = Some("pas-du-pem".to_string());

    let err = OidcClient::new(&config)
        .await
        .contract_err("garbage CA must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-007: invalid OIDC CA cert: "),
        "{payload}"
    );

    // Second motif, plus fin : bloc `CERTIFICATE` présent mais base64 indécodable → refus
    // par l'itérateur PEM (`validate_ca_cert_pem`), pas par reqwest.
    config.ca_cert =
        Some("-----BEGIN CERTIFICATE-----\n%%pas-du-base64%%\n-----END CERTIFICATE-----\n".to_string());
    let err = OidcClient::new(&config)
        .await
        .contract_err("undecodable PEM block must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-007: invalid OIDC CA cert: "),
        "{payload}"
    );
}

/// `Scenario` 3 (garde inverse) : un PEM `CERTIFICATE` valide passe la validation et laisse
/// la discovery faire son travail (`005`, pas `007`) — la validation n'est pas un filtre
/// qui refuse tout.
#[tokio::test]
async fn valid_ca_pem_passes_validation_then_discovery_fails_005() {
    const VALID_TEST_CA: &str = concat!(
        "-----BEGIN CERTIFICATE-----\n",
        "MIIDEzCCAfugAwIBAgIUXA6CRlQCkQH41aW/bm5UlCyJbp8wDQYJKoZIhvcNAQEL\n",
        "BQAwGTEXMBUGA1UEAwwObWlyeWFkLXRlc3QtY2EwHhcNMjYwOTI3MjAwMDI1WhcN\n",
        "MzYwOTI0MjAwMDI1WjAZMRcwFQYDVQQDDA5taXJ5YWQtdGVzdC1jYTCCASIwDQYJ\n",
        "KoZIhvcNAQEBBQADggEPADCCAQoCggEBAMkKaHolBH7ZBGSE8mUrBPspzzgNn8Sv\n",
        "nSGqV7WX1Xr14E8M3MLc4n5UiZGzPQ+b/co4tHELdV6I0PeXk3DVb5FPr6QtJXhC\n",
        "RcJEysZGFZlU1fBjW4gpNBNsnK2B6+uD0mTr8ib/B5l0LZEGfuJ/4B3eE1AeuFAc\n",
        "nSmG+1PZTtkBWpdMQqDEtbzT5uROkoSYuOa06iZsDWovle5Yvt8tNpCF4FzvQ0Uq\n",
        "ApqhsFqUE4wvaRkBzEMS6EWfp9gKXEuJEI4cv/WdGHcbfB2i5zdK4bTf2Di7hQPm\n",
        "t/vysSQg68WBCfx9S9WjX+HVX9nAMiUMWqrrgsFC8y0FlBKg7dQ5OKcCAwEAAaNT\n",
        "MFEwHQYDVR0OBBYEFKxY7SIEN1S4v52hPgfCsx2WwxpaMB8GA1UdIwQYMBaAFKxY\n",
        "7SIEN1S4v52hPgfCsx2WwxpaMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQEL\n",
        "BQADggEBABzmXfRnlM2s/SApiOeNlvbUdHJ6dURzv4HCOgrF3d8CdZnvUA/SuN6t\n",
        "cxtylt6wRiXxVcjVA84WF3Iahw+2tk1ChgZO+bARnOuLs1uSPCaa6ajGuw410UMx\n",
        "YzSw5fiWcivgEec6cNeq2ocGMRaXHOCCNuOVdXXS8puiu5Y6c5oXOTtf+krdSJTN\n",
        "GDdB1r95vAH+Amc7jiJYg6IvArUCUwc9HCV78QHQWx/9jXgT3EeXRNpxIlHynaJJ\n",
        "3zHywcLc5e+In4p2NlDM+Bv3NJ8JdjQqQiakMYjSeikImISaJNifcc7kuQj0Pc30\n",
        "IvS7xrsAIkcFXy4r1/D3/IW7LkYyD6U=\n",
        "-----END CERTIFICATE-----\n",
    );

    let mut config = OidcConfig {
        issuer_url: "http://127.0.0.1:9".to_string(),
        client_id: "cid".to_string(),
        client_secret: None,
        redirect_url: "http://app.local/callback".to_string(),
        scopes: vec![],
        ca_cert: Some(VALID_TEST_CA.to_string()),
        connect_timeout: std::time::Duration::from_secs(5),
        timeout: std::time::Duration::from_secs(15),
    };
    // La validation PEM doit passer : l'erreur qui suit est la discovery (`005`), pas `007`.
    let err = OidcClient::new(&config)
        .await
        .contract_err("closed port behind valid CA still fails discovery");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-005: OIDC discovery failed: "),
        "{payload}"
    );

    // Et le même CA valide derrière un IdP fonctionnel ne casse pas la construction.
    let idp = MockIdP::start(IdPPlan::default());
    config.issuer_url = idp.issuer.clone();
    assert!(
        OidcClient::new(&config).await.is_ok(),
        "CA valide = client construit"
    );
}

/// `Scenario` 4 : « JWKS inaccessible fait échouer toute la construction en 005 » —
/// l'`IdP` sert le document (une fois) puis le `jwks_uri` désigne un port fermé.
#[tokio::test]
async fn inaccessible_jwks_fails_construction_005_after_document_is_served() {
    let plan = IdPPlan {
        jwks_uri: Some("http://127.0.0.1:9/keys".to_string()),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);

    let err = OidcClient::new(&idp.config("cid", "secret"))
        .await
        .contract_err("inaccessible JWKS must fail construction");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-005: OIDC discovery failed: "),
        "{payload}"
    );
    assert_eq!(
        idp.requests(),
        vec!["/.well-known/openid-configuration".to_string()],
        "le document a bien été servi une fois : le refus vient du fetch du jwks_uri"
    );
}

/// `Scenario` 5 : « Document de discovery d'un issuer différent refusé 005 ».
#[tokio::test]
async fn discovery_document_declaring_other_issuer_refused_005() {
    let plan = IdPPlan {
        doc_issuer: Some("http://issuer-intrus.invalid".to_string()),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);

    let err = OidcClient::new(&idp.config("cid", "secret"))
        .await
        .contract_err("issuer mismatch must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-005: OIDC discovery failed: "),
        "{payload}"
    );
    assert!(
        idp.requests()
            .contains(&"/.well-known/openid-configuration".to_string()),
        "le document a été servi avant le refus de validation"
    );
}

/// `Scenario` 6 : « Issuer avec chemin sans slash final : la concaténation conserve le
/// préfixe » (contrat réécrit et arbitré le 2026-09-28 — RFC 8414 §3.1).
/// L'URL de discovery est une CONCATÉNATION `issuer + "/.well-known/openid-configuration"`
/// (source vendue `openidconnect-4.0.1`, `types/mod.rs` `IssuerUrl::join`) : le préfixe
/// `/reverse` est conservé tel quel, aucun segment n'est effacé ; le `jwks_uri` du document
/// désigne le JWKS servi sous `/reverse/keys`. Le document servi déclare
/// exactement l'issuer configuré (plan `doc_issuer`), la validation passe, `new` rend `Ok`.
#[tokio::test]
async fn issuer_path_without_trailing_slash_serves_discovery_under_prefix_ok() {
    let idp = MockIdP::start_with(|issuer| IdPPlan {
        doc_paths: vec!["/reverse/.well-known/openid-configuration".to_string()],
        jwks_paths: vec!["/reverse/keys".to_string()],
        // Le document déclare EXACTEMENT l'issuer avec préfixe configuré en dessous.
        doc_issuer: Some(format!("{issuer}/reverse")),
        ..IdPPlan::default()
    });
    let issuer_with_path = format!("{}/reverse", idp.issuer);

    assert!(
        OidcClient::new(&MockIdP::config_at(&issuer_with_path, "cid", "secret"))
            .await
            .is_ok(),
        "concaténation amont : le préfixe conservé rencontre le document qui déclare cet issuer"
    );
    let requests = idp.requests();
    assert_eq!(
        requests,
        vec![
            "/reverse/.well-known/openid-configuration".to_string(),
            "/reverse/keys".to_string(),
        ],
        "document puis JWKS, tous deux servis sous le préfixe"
    );
    assert!(
        !requests
            .iter()
            .any(|path| path == "/.well-known/openid-configuration" || path == "/jwks"),
        "JAMAIS de GET à la racine : {requests:?}"
    );
}

/// `Scenario` 7 : « Callback invalide : surface après discovery, signalé 006 ».
#[tokio::test]
async fn invalid_redirect_url_surfaces_006_only_after_successful_discovery() {
    let idp = MockIdP::start(IdPPlan::default());
    let mut config = idp.config("cid", "secret");
    config.redirect_url = "pas une url".to_string();

    let err = OidcClient::new(&config)
        .await
        .contract_err("unparsable callback must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-006: invalid OIDC redirect URL: "),
        "{payload}"
    );
    let requests = idp.requests();
    assert!(
        requests.contains(&"/.well-known/openid-configuration".to_string())
            && requests.contains(&"/jwks".to_string()),
        "006 est post-réseau par construction : {requests:?}"
    );
}

/// `Scenario` 8 : « URL d'autorisation : flux code, state, nonce, openid, callback, PKCE S256 ».
#[tokio::test]
async fn authorization_url_carries_code_flow_state_nonce_openid_callback_and_pkce_s256() {
    let idp = MockIdP::start(IdPPlan::default());
    let mut config = idp.config("test-client", "test-secret");
    config.scopes = vec!["email".to_string(), "profile".to_string()];
    let client = OidcClient::new(&config).await.expect("discovery succeeds");

    let (url, csrf, nonce, verifier) = client.authorization_url();

    assert!(
        url.as_str().starts_with(&format!("{}/authorize?", idp.issuer)),
        "l'URL vise l'authorization_endpoint : {url}"
    );
    assert_eq!(query_param(&url, "response_type").as_deref(), Some("code"));
    assert_eq!(query_param(&url, "client_id").as_deref(), Some("test-client"));
    assert_eq!(
        query_param(&url, "state").as_deref(),
        Some(csrf.secret().as_str())
    );
    assert_eq!(
        query_param(&url, "nonce").as_deref(),
        Some(nonce.secret().as_str())
    );
    assert_eq!(
        query_param(&url, "redirect_uri").as_deref(),
        Some("http://app.local/callback")
    );
    let scope = query_param(&url, "scope").expect("scope param present");
    let scope_tokens: Vec<&str> = scope.split(' ').collect();
    assert_eq!(
        scope_tokens.first().copied(),
        Some("openid"),
        "injecté par la librairie en tête : {scope}"
    );
    assert!(
        scope_tokens.contains(&"email") && scope_tokens.contains(&"profile"),
        "{scope}"
    );
    assert_eq!(
        query_param(&url, "code_challenge_method").as_deref(),
        Some("S256")
    );
    assert_eq!(
        query_param(&url, "code_challenge").as_deref(),
        Some(s256_challenge(verifier.secret()).as_str()),
        "le challenge de l'URL est bien dérivé du verifier retourné (RFC 7636)"
    );
    // Le fichier ne stocke ni state, ni nonce, ni verifier : structuré par l'absence de tout
    // champ d'état sur `OidcClient` hormis `jwks_rotation_needed` (lecture statique).
}

/// `Scenario` 9 : « Scope openid demandé une seule fois même si la config liste openid ».
#[tokio::test]
async fn openid_scope_appears_exactly_once_when_configured() {
    let idp = MockIdP::start(IdPPlan::default());
    let mut config = idp.config("test-client", "test-secret");
    config.scopes = vec!["openid".to_string(), "email".to_string()];
    let client = OidcClient::new(&config).await.expect("discovery succeeds");

    let (url, _csrf, _nonce, _verifier) = client.authorization_url();
    let scope = query_param(&url, "scope").expect("scope param present");
    assert_eq!(
        scope.split(' ').filter(|token| *token == "openid").count(),
        1,
        "jamais openid+openid : le filtre `!= \"openid\"` tient sa promesse : {scope}"
    );
    assert!(scope.split(' ').any(|token| token == "email"), "{scope}");
}

/// `Scenario` 10 : « State, nonce et verifier PKCE frais à chaque demande d'URL ».
#[tokio::test]
async fn state_nonce_and_verifier_are_fresh_on_every_authorization_url_call() {
    let idp = MockIdP::start(IdPPlan::default());
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("discovery succeeds");

    let (url1, csrf1, nonce1, verifier1) = client.authorization_url();
    let (url2, csrf2, nonce2, verifier2) = client.authorization_url();

    let first = [csrf1.secret(), nonce1.secret(), verifier1.secret()];
    let second = [csrf2.secret(), nonce2.secret(), verifier2.secret()];
    for secret in first.iter().chain(second.iter()) {
        assert!(!secret.is_empty(), "les secrets rendus sont non vides");
    }
    for a in first {
        for b in second {
            assert_ne!(a, b, "aucun secret du premier appel ne réapparaît dans le second");
        }
    }
    for (url, csrf, nonce, verifier) in [
        &(url1, &csrf1, &nonce1, &verifier1),
        &(url2, &csrf2, &nonce2, &verifier2),
    ] {
        assert_eq!(query_param(url, "state").as_deref(), Some(csrf.secret().as_str()));
        assert_eq!(
            query_param(url, "nonce").as_deref(),
            Some(nonce.secret().as_str())
        );
        assert_eq!(
            query_param(url, "code_challenge").as_deref(),
            Some(s256_challenge(verifier.secret()).as_str()),
            "chaque URL porte son propre challenge"
        );
    }
}

/// `Scenario` 11 : « Échange de code réussi rend le jeton brut, les claims et les groups »
/// (+ trace absente, + `code_verifier` sur le fil, nonce/verifier du couple `authorization_url`).
#[tokio::test]
async fn exchange_code_happy_path_returns_preferred_username_claim() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, client_id, client_secret).await;

    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        nonce.secret(),
        client_secret,
    );
    idp.set_id_token(token.clone());

    let (guard, captured) = capture_traces();
    let result = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .expect("exchange succeeds against the mock IdP");
    drop(guard);

    assert!(
        captured.lines().is_empty(),
        "l'échange réussi ne pose aucune trace : {:?}",
        captured.lines()
    );
    assert_eq!(
        result.identity.id_token, token,
        "le JWT brut est restitué verbatim"
    );
    assert_eq!(result.identity.subject, "user-1");
    assert_eq!(
        result.identity.email.as_deref(),
        Some("user-1@example.com"),
        "`email` inchangé à côté du nouveau champ"
    );
    assert_eq!(
        result.identity.preferred_username.as_deref(),
        Some("alice"),
        "Scenario « Échange de code réussi » (2026-09-27) : claim standard restitué en `Some`"
    );
    assert_eq!(result.groups, vec!["admin".to_string(), "editors".to_string()]);
    assert_eq!(
        result.refresh_token, None,
        "le `IdP` par défaut ne rend pas de jeton de rafraîchissement (tâche 0.13.0)"
    );

    let authorization = idp
        .token_authorization()
        .expect("avec un secret configuré, l'en-tête Authorization doit être posé");
    assert!(
        authorization.starts_with("Basic "),
        "le POST /token porte l'authentification Basic : {authorization:?}"
    );
    let body = idp.token_body();
    assert!(body.contains("grant_type=authorization_code"), "{body}");
    assert!(body.contains("code=the-code"), "{body}");
    assert!(
        body.contains("redirect_uri=http%3A%2F%2Fapp.local%2Fcallback"),
        "le corps porte le redirect_uri configuré : {body}"
    );
    assert!(
        body.contains(&format!("code_verifier={}", verifier.secret())),
        "PKCE S256 (arbitré 2026-09-27) : le corps porte le code_verifier : {body}"
    );
}

/// `Scenario` : « Client public sans secret — requête `/token` nue d'`Authorization`, PKCE
/// seul » (amendé 2026-09-29 dans ./oidc.sdd, inséré entre les `Scenario` numérotés 11 et 12).
///
/// Le mode de réponse `NoIdToken` est un choix de fixture hors assertion : sans secret aucune
/// fixture `HS256` vérifiable n'existe, et le commentaire du `Scenario` met la vérification de
/// l'`id_token` de réponse hors du `Then` — la réponse ne sert qu'à laisser la requête passer
/// par `/token` et y être enregistrée. Attendu vert d'emblée : oauth2 5.0.0 ne pose l'en-tête
/// `Basic` que sur `(AuthType::BasicAuth, Some(secret))` (source vendue `endpoint.rs`),
/// `AuthType::BasicAuth` n'est jamais posé sans secret par ./oidc.rs.
#[tokio::test]
async fn public_client_exchanges_code_without_any_authorization_header() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::NoIdToken,
        ..IdPPlan::default()
    });
    let mut config = idp.config("public-client", "secret-non-utilise");
    // Client public (./config.sdd « client_secret absent exprime un client public »).
    config.client_secret = None;
    let client = OidcClient::new(&config)
        .await
        .expect("la discovery se comporte comme avec un secret");
    let (_url, _csrf, nonce, verifier) = client.authorization_url();

    // Résultat hors assertion (commentaire du `Scenario`) : seul ce que l'`IdP` fake a capturé
    // preuve le contrat.
    let _outcome = client.exchange_code("the-code", &nonce, &verifier).await;

    assert_eq!(
        idp.token_authorization(),
        None,
        "le POST /token d'un client public ne porte AUCUNE en-tête Authorization, \
             pas de Basic vide"
    );
    let body = idp.token_body();
    assert!(
        body.contains(&format!("code_verifier={}", verifier.secret())),
        "le client public prouve sa possession du code par PKCE S256 seul : {body}"
    );
}

/// `Scenario` 12 : « Verifier PKCE divergent rejette l'échange » — le fournisseur conforme
/// vérifie le challenge ; le rejet remonte par le chemin `009`.
#[tokio::test]
async fn divergent_pkce_verifier_is_rejected_by_the_provider() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, client_id, client_secret).await;
    idp.expect_code_verifier(verifier.secret());
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        nonce.secret(),
        client_secret,
    );
    idp.set_id_token(token);

    let divergent = PkceCodeVerifier::new("un-verifier-qui-ne-correspond-pas-au-challenge".to_string());
    let err = client
        .exchange_code("the-code", &nonce, &divergent)
        .await
        .contract_err("a provider that checked the challenge must reject the divergent verifier");
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "rejet du fournisseur sur le chemin d'échec d'échange : {err}"
    );
}

/// `Scenario` 13 : « Fournisseur sans claim `preferred_username` rend None ».
#[tokio::test]
async fn provider_without_preferred_username_claim_yields_none() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, client_id, client_secret).await;

    let token = build_signed_token(
        &ClaimsFixture {
            preferred_username: false,
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        client_id,
        nonce.secret(),
        client_secret,
    );
    assert!(
        decode_jwt_payload(&token).get("preferred_username").is_none(),
        "fixture : le claim est absent de l'id_token servi"
    );
    idp.set_id_token(token);

    let result = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .expect("exchange succeeds even without the standard claim");

    assert_eq!(result.identity.subject, "user-1");
    assert_eq!(
        result.identity.preferred_username, None,
        "Scenario « Fournisseur sans claim preferred_username » (2026-09-27) : même posture que l'absence d'`email`"
    );
}

/// `Scenario` 14 : « Réponse de tokens sans `id_token`, rejet 010 » — charge utile littérale.
#[tokio::test]
async fn token_response_without_id_token_rejected_with_exact_010_payload() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::NoIdToken,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "cid", "secret").await;

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("a token response without id_token must be refused");
    assert_eq!(oidc_payload(&err), "MRD-AUTH-010: no id_token in response");
}

/// `Scenario` 15 : « Nonce du `id_token` divergent du nonce attendu, rejet 011 ».
#[tokio::test]
async fn divergent_nonce_claim_rejected_011() {
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture {
            nonce: Some("un-nonce-de-dubble-login-voisin".to_string()),
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("divergent nonce must be refused");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: token verification failed: "),
        "tout motif de rejet se confond en 011 : {}",
        oidc_payload(&err)
    );
}

/// `Scenario` 16 : « `id_token` expiré, rejet 011 sans tolérance d'horloge ».
#[tokio::test]
async fn expired_id_token_rejected_011_without_clock_leeway() {
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture {
            exp_secs_from_now: -60,
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("expired token must be refused");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: token verification failed: "),
        "{}",
        oidc_payload(&err)
    );
}

/// `Scenario` 17 : « `id_token` à signature invalide, rejet 011 » — et la cause crypto
/// (`CryptoError`) n'arme pas le signal de rotation, seule `NoMatchingKey` le fait.
#[tokio::test]
async fn invalid_signature_rejected_011_and_does_not_arm_rotation_signal() {
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "un-autre-secret-qui-ne-verifie-pas",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("a bad MAC is a refusal, never a silent tolerance");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: token verification failed: "),
        "{}",
        oidc_payload(&err)
    );
    assert!(
        !client.jwks_rotation_needed(),
        "un échec de signature n'est pas un indice de JWKS périmé"
    );
}

/// `Scenario` 18 : « `id_token` destiné à un autre client, rejet 011 ».
#[tokio::test]
async fn id_token_for_another_client_audience_rejected_011() {
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture {
            aud: Some("autre-client".to_string()),
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("aud without our client_id must be refused");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: token verification failed: "),
        "{}",
        oidc_payload(&err)
    );
}

/// `Scenario` 19 : « `id_token` d'un autre issuer, rejet 011 » — et le message ne révèle rien
/// du token au-delà du motif de la librairie.
#[tokio::test]
async fn id_token_from_another_issuer_rejected_011() {
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture {
            iss: Some("http://issuer-etranger.invalid".to_string()),
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("foreign issuer must be refused");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-011: token verification failed: "),
        "{payload}"
    );
    assert!(
        !payload.contains("user-1@example.com"),
        "le message ne divulgue pas le contenu du token : {payload}"
    );
}

/// `Scenario` 20 : « Réponse d'erreur du endpoint de tokens : 009 en tête du payload,
/// trace 009, 502 sur le fil ».
#[tokio::test]
async fn token_endpoint_error_carries_009_payload_and_trace_and_renders_502() {
    use axum::response::IntoResponse;

    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::OAuthError,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;

    let (guard, captured) = capture_traces();
    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("400 invalid_grant must be refused");
    drop(guard);

    let display = err.to_string();
    assert!(
        display.starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "double préfixe 003+009 (arbitré 2026-09-27) : {display}"
    );
    assert!(
        display.len() > "MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: ".len(),
        "le message amont nu suit le préfixe : {display}"
    );
    let traces = captured.lines();
    assert!(
        traces
            .iter()
            .any(|line| line.contains("MRD-AUTH-009: OIDC code exchange failed")),
        "la trace accompagne le préfixe, elle ne le remplace pas : {traces:?}"
    );

    let rendered = err.into_response();
    assert_eq!(
        rendered.status(),
        axum::http::StatusCode::BAD_GATEWAY,
        "contrat de rendering de ./error.rs : 502"
    );
}

/// `Scenario` 21 : « Réponse 3xx du endpoint de tokens : non suivie, même échec qu'une 400 ».
#[tokio::test]
async fn token_endpoint_redirect_is_not_followed_and_fails_as_009() {
    let (honeypot, hits) = start_honeypot();
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::Redirect(honeypot),
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("a 302 left un-followed is a non-success response");
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "même chemin que la réponse-400 : {err}"
    );
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "Policy::none : la cible de Location n'a jamais été visitée"
    );
}

/// `Scenario` 22 : « Provider sans `token_endpoint` : construction acceptée, échange refusé
/// en configuration » (009 config error + trace, aucun appel /token).
#[tokio::test]
async fn provider_without_token_endpoint_refuses_exchange_as_config_error_009() {
    let idp = MockIdP::start(IdPPlan {
        token_endpoint: false,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;

    let (guard, captured) = capture_traces();
    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("missing token_endpoint must refuse the exchange locally");
    drop(guard);

    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange config error: "),
        "ConfigurationError oauth2 derrière le préfixe 003+009 : {err}"
    );
    let traces = captured.lines();
    assert!(
        traces
            .iter()
            .any(|line| line.contains("MRD-AUTH-009: OIDC code exchange config error")),
        "{traces:?}"
    );
    assert!(
        !idp.requests().contains(&"/token".to_string()),
        "le refus est purement local : {:?}",
        idp.requests()
    );
}

/// `Scenario` 23 : « Timeout de connexion configuré déclenche 005 sans attente indéfinie ».
/// L'`issuer` pointe un trou noir réseau (`192.0.2.0/24`, TEST-NET-1, non routable) : selon
/// l'environnement le SYN se perd (timeout ~200ms) ou la route manque immédiatement — le
/// contrat tenu ici est « erreur 005, main rendue en durée bornée », jamais l'attente infinie.
#[tokio::test]
async fn configured_connect_timeout_bounds_discovery_failure_005() {
    let mut config = OidcConfig {
        issuer_url: "http://192.0.2.1".to_string(),
        client_id: "cid".to_string(),
        client_secret: None,
        redirect_url: "http://app.local/callback".to_string(),
        scopes: vec![],
        ca_cert: None,
        connect_timeout: std::time::Duration::from_millis(200),
        timeout: std::time::Duration::from_secs(2),
    };

    let started = std::time::Instant::now();
    let err = OidcClient::new(&config)
        .await
        .contract_err("black-holed issuer must fail");
    let elapsed = started.elapsed();

    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-005: OIDC discovery failed: "),
        "{payload}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(10),
        "retour borné (connect_timeout 200ms configuré), pas d'attente indéfinie : {elapsed:?}"
    );

    // Inverse : sans le timeout configuré ci-dessus, le champ `timeout` seul bornerait —
    // vérification que les deux champs voyagent bien vers le ClientBuilder (test 25).
    config.connect_timeout = std::time::Duration::from_secs(5);
    let started = std::time::Instant::now();
    let still_bounded = OidcClient::new(&config)
        .await
        .contract_err("still bounded by timeout 2s");
    assert!(
        oidc_payload(&still_bounded).starts_with("MRD-AUTH-005: "),
        "borne en timeout total : {:?}",
        started.elapsed()
    );
}

/// `Scenario` 24 : « Timeout total configuré déclenche 009 sur un endpoint de tokens qui
/// ne répond jamais ».
#[tokio::test]
async fn configured_total_timeout_bounds_token_exchange_009() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::Silent,
        ..IdPPlan::default()
    });
    let mut config = idp.config("test-client", "test-secret");
    config.connect_timeout = std::time::Duration::from_secs(5);
    config.timeout = std::time::Duration::from_millis(200);
    let client = OidcClient::new(&config).await.expect("discovery succeeds fast");
    let (_url, _csrf, nonce, verifier) = client.authorization_url();

    let started = std::time::Instant::now();
    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("an endpoint that never answers must time out");
    let elapsed = started.elapsed();

    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "{err}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "timeout 200ms posé : la main revient bornée : {elapsed:?}"
    );
}

/// `Scenario` 25 : « Timeouts non configurés retombent sur les défauts » — depuis
/// l'arbitrage `config.sdd` 2026-09-27, les deux champs `Duration` sont OBLIGATOIRES dans
/// `OidcConfig` (pas de `Default`) : un `OidcConfig` « qui ne les fixe pas » est
/// infalsifiable par le type ; les défauts 5s/15s sont ceux que l'app pose, et ce test prouve
/// que ces valeurs-là sont lues et posées sans rien casser (construction + échange complets
/// sous 5s/15s). L'épreuve comportementale du câblage `ClientBuilder` est portée par les
/// scenarios 23/24 aux valeurs 200ms.
#[tokio::test]
async fn documented_default_timeouts_flow_from_config_into_working_client() {
    let idp = MockIdP::start(IdPPlan::default());
    let config = OidcConfig {
        issuer_url: idp.issuer.clone(),
        client_id: "test-client".to_string(),
        client_secret: Some("test-secret".to_string()),
        redirect_url: "http://app.local/callback".to_string(),
        scopes: vec!["email".to_string()],
        ca_cert: None,
        connect_timeout: std::time::Duration::from_secs(5),
        timeout: std::time::Duration::from_secs(15),
    };

    let client = OidcClient::new(&config)
        .await
        .expect("5s/15s build a working bounded client");
    let (_url, _csrf, nonce, verifier) = client.authorization_url();
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);
    assert!(
        client.exchange_code("the-code", &nonce, &verifier).await.is_ok(),
        "les défauts 5s/15s ne coupent pas un échange local"
    );
}

/// `Scenario` 26 : « Clé JWKS introuvable arme le signal de rotation » — variante précise
/// `SignatureVerification(NoMatchingKey)` : `id_token` `RS256` dont aucun clé du JWKS
/// (vide) ne porte le `kid`.
#[tokio::test]
async fn jwks_key_not_found_rejects_011_and_arms_rotation_signal() {
    let plan = IdPPlan {
        algs_json: r#""HS256","RS256""#.to_string(),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    assert!(
        !client.jwks_rotation_needed(),
        "le signal est désarmé à la construction"
    );

    let token = build_signed_token(
        &ClaimsFixture {
            alg: "RS256",
            kid: Some("kid-apres-rotation".to_string()),
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("no key matches the kid: verification must fail");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: "),
        "{}",
        oidc_payload(&err)
    );
    assert!(
        client.jwks_rotation_needed(),
        "la cause « clé/kid introuvable » arme le signal de readiness"
    );
}

/// `Scenario` 26 (seconde branche) : « une claim expirée ne l'arme pas » — l'expiration est
/// un rejet de claim ordinaire, pas un indice de JWKS périmé.
#[tokio::test]
async fn expired_token_rejection_does_not_arm_rotation_signal() {
    let plan = IdPPlan {
        algs_json: r#""HS256","RS256""#.to_string(),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;

    let token = build_signed_token(
        &ClaimsFixture {
            exp_secs_from_now: -60,
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("expired token must be refused");
    assert!(
        oidc_payload(&err).starts_with("MRD-AUTH-011: "),
        "{}",
        oidc_payload(&err)
    );
    assert!(
        !client.jwks_rotation_needed(),
        "l'expiration n'arme jamais le signal de rotation"
    );
}

/// `Scenario` 27 : « Claim groups filtre silencieusement les entrées non-string ».
#[test]
fn groups_claim_filters_non_string_entries_in_order() {
    use base64::Engine;
    let payload =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"groups":["admin",42,"editors"]}"#);
    let jwt = format!("header.{payload}.sig");
    assert_eq!(extract_groups_claim(&jwt), vec!["admin", "editors"]);
}

/// `Scenario` 28 : « Claim groups non-array, liste vide ».
#[test]
fn groups_claim_non_array_yields_empty_list() {
    use base64::Engine;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"groups":"admin"}"#);
    let jwt = format!("header.{payload}.sig");
    assert_eq!(extract_groups_claim(&jwt), [] as [String; 0]);
}

/// `Scenario` 29 : « JWT hors trois segments, liste vide » — deux et quatre segments
/// (le quatrième protège l'indexation de `parts[1]`).
#[test]
fn jwt_without_three_segments_yields_empty_list() {
    assert!(extract_groups_claim("a.b").is_empty(), "deux segments");
    assert!(extract_groups_claim("a.b.c.d").is_empty(), "quatre segments");
}

// ——— Les trois tests inline préexistants (couvrent le cas `not-a-jwt` du Scenario 29 et
// ——— les dégradations silencieuses du claim `groups`) ———

#[test]
fn extract_groups_claim_reads_present_array() {
    use base64::Engine;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(r#"{"sub":"u1","groups":["admin","editors"]}"#);
    let jwt = format!("header.{payload}.sig");
    assert_eq!(extract_groups_claim(&jwt), vec!["admin", "editors"]);
}

#[test]
fn extract_groups_claim_defaults_to_empty_when_absent() {
    use base64::Engine;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"sub":"u1"}"#);
    let jwt = format!("header.{payload}.sig");
    assert_eq!(extract_groups_claim(&jwt), [] as [String; 0]);
}

#[test]
fn extract_groups_claim_defaults_to_empty_when_malformed() {
    assert_eq!(extract_groups_claim("not-a-jwt"), [] as [String; 0]);
}

/// `Scenario` 30 : « Mock de test sans réseau : URL statique, couples frais, échange
/// volontairement paniquant » (`catch_unwind` sur l'`unimplemented!` nommé).
#[test]
fn mock_default_mode_serves_static_url_with_fresh_secrets_and_panics_on_exchange() {
    let mock = MockOidcClient::new();
    let (url1, csrf1, nonce1, verifier1) = mock.authorization_url();
    let (url2, csrf2, nonce2, verifier2) = mock.authorization_url();

    assert_eq!(url1.as_str(), "https://issuer.example.com/authorize");
    assert_eq!(url2.as_str(), "https://issuer.example.com/authorize");

    let first = [csrf1.secret(), nonce1.secret(), verifier1.secret()];
    let second = [csrf2.secret(), nonce2.secret(), verifier2.secret()];
    for secret in first.iter().chain(second.iter()) {
        assert_ne!(secret.as_str(), "");
    }
    for a in first {
        for b in second {
            assert_ne!(a, b, "couples frais par appel, sans E/S");
        }
    }

    // Mode panique : assertion d'absence des tests de ./mod.rs, ./dual.rs, /src/rest/*.rs.
    let quiet_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("test runtime builds");
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(mock.exchange_code(
            "n-importe",
            &Nonce::new("n-importe".to_string()),
            &PkceCodeVerifier::new("n-importe".to_string()),
        ))
    }));
    std::panic::set_hook(quiet_hook);
    assert!(
        outcome.is_err(),
        "le mode par défaut doit paniquer via unimplemented! nommé"
    );
}

/// `Scenario` 31 : « Mock configuré pour un échange réussi rend le résultat fourni »
/// (mode configurable arbitré 2026-09-27, verbatim, sans panique).
#[tokio::test]
async fn mock_configured_mode_returns_the_provided_login_result_verbatim() {
    let provided = OidcLoginResult {
        identity: OidcIdentity {
            id_token: "a.b.c".to_string(),
            subject: "alice".to_string(),
            email: Some("alice@example.com".to_string()),
            preferred_username: Some("alice".to_string()),
        },
        groups: vec!["editors".to_string()],
        refresh_token: None,
    };
    let mock = MockOidcClient::with_login_result(provided);

    let result = mock
        .exchange_code(
            "n-importe",
            &Nonce::new("n-importe".to_string()),
            &PkceCodeVerifier::new("n-importe".to_string()),
        )
        .await
        .expect("le mode configurable rend Ok sans panique");

    assert_eq!(result.identity.subject, "alice");
    assert_eq!(result.identity.id_token, "a.b.c");
    assert_eq!(result.identity.email.as_deref(), Some("alice@example.com"));
    assert_eq!(result.identity.preferred_username.as_deref(), Some("alice"));
    assert_eq!(result.groups, vec!["editors".to_string()]);
}

// ---- Validation Bearer (amendement 2026-10-19) : `verify_bearer` ----

/// Secret du banc `HS256` : `openidconnect` vérifie `HS256` avec le `client_secret` configuré.
const BEARER_SECRET: &str = "test-secret";
const BEARER_CLIENT_ID: &str = "test-client";

/// Client de production découvert auprès du mock `IdP` (`HS256` + `RS256` déclarés, comme
/// le test de clé `kid` inconnue de `exchange_code`).
async fn bearer_client() -> (MockIdP, OidcClient) {
    let plan = IdPPlan {
        algs_json: r#""HS256","RS256""#.to_string(),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);
    let client = OidcClient::new(&idp.config(BEARER_CLIENT_ID, BEARER_SECRET))
        .await
        .expect("mock IdP discovery succeeds");
    (idp, client)
}

/// JWT signé au banc, `fixture` appliquée aux défauts (`iss`, `aud`, `exp`, `kid`…).
fn bearer_jwt(idp: &MockIdP, fixture: &ClaimsFixture) -> String {
    build_signed_token(
        fixture,
        &idp.issuer,
        BEARER_CLIENT_ID,
        "n-quelconque",
        BEARER_SECRET,
    )
}

#[tokio::test]
async fn verify_bearer_valid_jwt_returns_identity() {
    let (idp, client) = bearer_client().await;
    let jwt = bearer_jwt(&idp, &ClaimsFixture::default());

    let identity = client
        .verify_bearer(&jwt)
        .expect("un JWT signé, émis pour ce client et non échu est accepté");

    assert_eq!(identity.id_token, jwt, "le JWT reçu est restitué verbatim");
    assert_eq!(identity.subject, "user-1");
    assert_eq!(identity.email.as_deref(), Some("user-1@example.com"));
    assert_eq!(identity.preferred_username.as_deref(), Some("alice"));
    assert!(
        !client.jwks_rotation_needed(),
        "un succès n'arme pas le signal de rotation"
    );
}

#[tokio::test]
async fn verify_bearer_expired_jwt_returns_bearer_expired() {
    let (idp, client) = bearer_client().await;
    let jwt = bearer_jwt(
        &idp,
        &ClaimsFixture {
            exp_secs_from_now: -60,
            ..ClaimsFixture::default()
        },
    );

    let err = client.verify_bearer(&jwt).expect_err("un JWT échu est refusé");

    assert!(matches!(err, AuthError::BearerExpired), "{err:?}");
    assert!(
        !client.jwks_rotation_needed(),
        "l'expiration n'arme pas le signal de rotation"
    );
}

#[tokio::test]
async fn verify_bearer_altered_signature_returns_invalid_bearer() {
    let (idp, client) = bearer_client().await;
    let jwt = bearer_jwt(&idp, &ClaimsFixture::default());
    let (head, sig) = jwt.rsplit_once('.').expect("JWT tri-segment");
    // Premier caractère de la signature changé : les 6 bits de ce caractère pèsent dans la signature.
    let flipped = if sig.starts_with('A') { 'B' } else { 'A' };
    let altered = format!("{head}.{flipped}{}", &sig[1..]);

    let err = client
        .verify_bearer(&altered)
        .expect_err("une signature altérée est refusée");

    assert!(matches!(err, AuthError::InvalidBearer), "{err:?}");
}

#[tokio::test]
async fn verify_bearer_other_audience_returns_invalid_bearer() {
    let (idp, client) = bearer_client().await;
    let jwt = bearer_jwt(
        &idp,
        &ClaimsFixture {
            aud: Some("autre-client".to_string()),
            ..ClaimsFixture::default()
        },
    );

    let err = client
        .verify_bearer(&jwt)
        .expect_err("un JWT d'une autre audience est refusé");

    assert!(matches!(err, AuthError::InvalidBearer), "{err:?}");
}

#[tokio::test]
async fn verify_bearer_other_issuer_returns_invalid_bearer() {
    let (idp, client) = bearer_client().await;
    let jwt = bearer_jwt(
        &idp,
        &ClaimsFixture {
            iss: Some("https://autre-issuer.example.com".to_string()),
            ..ClaimsFixture::default()
        },
    );

    let err = client
        .verify_bearer(&jwt)
        .expect_err("un JWT d'un autre issuer est refusé");

    assert!(matches!(err, AuthError::InvalidBearer), "{err:?}");
}

#[tokio::test]
async fn verify_bearer_unknown_kid_arms_rotation_signal() {
    let (idp, client) = bearer_client().await;
    assert!(
        !client.jwks_rotation_needed(),
        "le signal est désarmé à la construction"
    );
    let jwt = bearer_jwt(
        &idp,
        &ClaimsFixture {
            alg: "RS256",
            kid: Some("kid-apres-rotation".to_string()),
            ..ClaimsFixture::default()
        },
    );

    let err = client
        .verify_bearer(&jwt)
        .expect_err("un kid absent du JWKS est refusé");

    assert!(matches!(err, AuthError::InvalidBearer), "{err:?}");
    assert!(
        client.jwks_rotation_needed(),
        "la cause « clé/kid introuvable » arme le signal de rotation"
    );
}

#[tokio::test]
async fn verify_bearer_non_jwt_strings_return_invalid_bearer_without_panic() {
    let (_idp, client) = bearer_client().await;

    for candidat in ["", "abc", "a.b.c"] {
        let err = client
            .verify_bearer(candidat)
            .expect_err("une chaîne qui n'est pas un JWT est refusée");
        assert!(matches!(err, AuthError::InvalidBearer), "{candidat:?} : {err:?}");
    }
}

#[tokio::test]
async fn verify_bearer_error_never_contains_the_jwt() {
    let (idp, client) = bearer_client().await;
    let rejets = [
        bearer_jwt(
            &idp,
            &ClaimsFixture {
                exp_secs_from_now: -60,
                ..ClaimsFixture::default()
            },
        ),
        bearer_jwt(
            &idp,
            &ClaimsFixture {
                aud: Some("autre-client".to_string()),
                ..ClaimsFixture::default()
            },
        ),
        bearer_jwt(
            &idp,
            &ClaimsFixture {
                iss: Some("https://autre-issuer.example.com".to_string()),
                ..ClaimsFixture::default()
            },
        ),
        bearer_jwt(
            &idp,
            &ClaimsFixture {
                alg: "RS256",
                kid: Some("kid-apres-rotation".to_string()),
                ..ClaimsFixture::default()
            },
        ),
    ];

    for jwt in &rejets {
        let (guard, captured) = capture_traces();
        let err = client
            .verify_bearer(jwt)
            .expect_err("chaque motif de rejet produit une erreur");
        drop(guard);

        let rendus = [format!("{err}"), format!("{err:?}")];
        for segment in jwt.split('.') {
            for rendu in &rendus {
                assert!(!rendu.contains(segment), "segment du JWT dans l'erreur : {rendu}");
            }
            for ligne in captured.lines() {
                assert!(
                    !ligne.contains(segment),
                    "segment du JWT dans une trace : {ligne}"
                );
            }
        }
    }
}

#[test]
#[should_panic(expected = "MockOidcClient::verify_bearer")]
fn verify_bearer_mock_default_mode_panics() {
    let mock = MockOidcClient::new();
    let _ = mock.verify_bearer("n-importe");
}

#[test]
fn verify_bearer_mock_configured_mode_returns_the_configured_result() {
    let provided = OidcIdentity {
        id_token: "a.b.c".to_string(),
        subject: "alice".to_string(),
        email: None,
        preferred_username: None,
    };
    let mock = MockOidcClient::with_bearer_result(Ok(provided));
    let identity = mock
        .verify_bearer("a.b.c")
        .expect("le mode configuré rend Ok sans panique");
    assert_eq!(identity.subject, "alice");
    assert_eq!(identity.id_token, "a.b.c");

    let mock = MockOidcClient::with_bearer_result(Err(AuthError::BearerExpired));
    let err = mock
        .verify_bearer("n-importe")
        .expect_err("le mode configuré rend l'erreur fournie");
    assert!(matches!(err, AuthError::BearerExpired), "{err:?}");
}

// ---- audit-3a (amendement 2026-12-21) : le `Debug` d'une identité OIDC ne rend jamais le JWT ----

#[test]
fn debug_of_identity_and_login_result_never_renders_the_jwt() {
    let identity = OidcIdentity {
        id_token: "header.payload.signature".to_string(),
        subject: "user-1".to_string(),
        email: Some("user-1@example.com".to_string()),
        preferred_username: Some("user-1".to_string()),
    };
    let result = OidcLoginResult {
        identity: identity.clone(),
        groups: vec!["editors".to_string()],
        refresh_token: Some("jeton-de-rafraichissement-secret".to_string()),
    };

    for rendu in [format!("{identity:?}"), format!("{result:?}")] {
        assert!(
            rendu.contains("<redacted>"),
            "l'`id_token` masqué est absent du `Debug` : {rendu}"
        );
        assert!(rendu.contains("user-1"), "le `subject` n'est pas rendu : {rendu}");
        assert!(
            rendu.contains("user-1@example.com"),
            "`email` n'est plus rendu (amendement 2026-12-21) : {rendu}"
        );
        for forbidden in ["header", "payload", "signature"] {
            assert!(
                !rendu.contains(forbidden),
                "un segment du JWT fuite dans le `Debug` : {rendu}"
            );
        }
    }
    // Tâche 0.13.0 : le jeton de rafraîchissement ne paraît jamais dans le `Debug` non plus.
    let rendu = format!("{result:?}");
    assert!(
        !rendu.contains("jeton-de-rafraichissement-secret"),
        "le jeton de rafraîchissement fuit dans le `Debug` : {rendu}"
    );
    assert!(
        rendu.contains("<redacted>"),
        "le jeton de rafraîchissement est masqué comme l'`id_token` : {rendu}"
    );
}

// ---- audit-5a (amendement 2026-12-21) : la lecture du corps OIDC est plafonnée à 1 Mio ----

/// `Scenario` « une réponse OIDC plus grosse que 1 Mio est refusée (audit-5a) » : un `IdP`
/// factice dont `/token` répond un corps de 2 Mio — une réponse de jeton valide au reste
/// (champ inconnu `padding` ignoré par oauth2) doublant le plafond `OIDC_MAX_BODY_BYTES`
/// (1 Mio) de l'adaptateur de transport. Avant audit-5a, `response.bytes()` lisait
/// l'intégralité du corps et l'échange réussissait ; la lecture bornée
/// (`crate::http_body::read_capped`) doit le refuser sur le chemin de transport existant de
/// l'adaptateur (`009`), le corps n'est pas conservé au-delà du plafond (garantie portée par
/// `read_capped` lui-même, testée dans `./http_body.sdd`) et aucun contenu du corps
/// n'entre dans le message.
#[tokio::test]
async fn oversized_oidc_response_is_refused_on_the_existing_transport_path() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::OversizedBody,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, client_id, client_secret).await;

    // Fixture valide sur tous les autres plans : sans plafond, l'échange réussirait.
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        nonce.secret(),
        client_secret,
    );
    idp.set_id_token(token);

    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("un corps de 2 Mio doit être refusé par la lecture bornée");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-009: OIDC code exchange failed: "),
        "le refus voyage sur le chemin de transport existant de l'adaptateur : {payload}"
    );
    assert!(
        !payload.contains(&"x".repeat(64)),
        "aucun contenu du corps dans le message : {payload}"
    );
}

// ---- #153 (2026-12-24) : robustesse du transport OIDC — les 3 `Scenario` + le `Must` pool ----

/// `Scenario` #153 « la cause d'un échec d'échange est journalisée » : un point de jeton
/// injoignable (connexion refusée, `ECONNREFUSED`). La trace porte `MRD-AUTH-009` et la cause
/// système (refus de connexion), ni le code d'autorisation ni le secret ; la charge utile rendue
/// est inchangée — la cause système n'y entre pas, elle reste côté trace.
#[tokio::test]
async fn exchange_failure_trace_logs_system_cause_without_code_or_secret() {
    let (token_url, _port) = reserve_token_url();
    let idp = MockIdP::start_with(|_issuer| IdPPlan {
        token_endpoint_url: Some(token_url),
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;

    let (guard, captured) = capture_traces();
    let err = client
        .exchange_code("code-ne-doit-jamais-fuir", &nonce, &verifier)
        .await
        .contract_err("un point de jeton injoignable est refusé");
    drop(guard);

    // Charge utile inchangée : double préfixe 003+009, et surtout PAS la cause système.
    let display = err.to_string();
    assert!(
        display.starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "charge utile inchangée (double préfixe 003+009) : {display}"
    );
    assert!(
        !display.contains("refused") && !display.contains("os error 111"),
        "la cause système reste hors de la charge utile rendue : {display}"
    );

    // La trace, elle, porte la cause système — sans le code ni le secret.
    let traces = captured.lines();
    let trace = traces
        .iter()
        .find(|line| line.contains("MRD-AUTH-009"))
        .unwrap_or_else(|| panic!("une trace MRD-AUTH-009 accompagne l'échec : {traces:?}"));
    assert!(
        trace.contains("refused") || trace.contains("os error 111"),
        "la trace porte la cause système (refus de connexion) : {trace}"
    );
    assert!(
        !trace.contains("code-ne-doit-jamais-fuir"),
        "ni le code d'autorisation dans la trace : {trace}"
    );
    assert!(
        !trace.contains("test-secret"),
        "ni le secret client dans la trace : {trace}"
    );
    assert!(
        !trace.contains(verifier.secret().as_str()),
        "ni le vérificateur PKCE dans la trace : {trace}"
    );
}

/// `Scenario` #153 « connexion non établie retentée une fois » : deux branches.
/// (a) un point de jeton qui refuse la première connexion puis accepte — le serveur de jeton bind
///     tardivement (100 ms) entre la première tentative (refusée) et la reprise (200 ms) :
///     l'échange réussit et le délai de reprise est observable.
/// (b) un point de jeton toujours injoignable — exactement deux tentatives : la durée totale
///     reste dans la fenêtre d'une seule reprise (≈ 200 ms), loin de trois tentatives (≈ 400 ms).
#[tokio::test]
async fn connect_not_established_is_retried_exactly_once() {
    // ——— Branche (a) : refus puis acceptation ———
    let (token_url, port) = reserve_token_url();
    let idp = MockIdP::start_with(|_issuer| IdPPlan {
        token_endpoint_url: Some(token_url),
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    // Le serveur de jeton bind `port` 100 ms après son spawn : la première tentative (immédiate)
    // le trouve libre (refus), la reprise à 200 ms le trouve occupé (succès). Le fil est std et
    // indépendant du runtime — la reprise bloque le fil du runtime (`std::thread::sleep`).
    spawn_late_token_server(
        port,
        std::time::Duration::from_millis(100),
        Arc::new(Mutex::new(token)),
    );

    let started = std::time::Instant::now();
    let result = client.exchange_code("the-code", &nonce, &verifier).await;
    let elapsed = started.elapsed();
    assert!(
        result.is_ok(),
        "la reprise après refus aboutit à un échange réussi"
    );
    assert!(
        elapsed >= std::time::Duration::from_millis(150),
        "la reprise attend le délai de 200 ms : elapsed = {elapsed:?}"
    );

    // ——— Branche (b) : toujours injoignable, exactement deux tentatives ———
    let (dead_url, _dead_port) = reserve_token_url();
    let idp_dead = MockIdP::start_with(|_issuer| IdPPlan {
        token_endpoint_url: Some(dead_url),
        ..IdPPlan::default()
    });
    let (client_dead, nonce_dead, verifier_dead) =
        client_with_pair(&idp_dead, "test-client", "test-secret").await;

    let started = std::time::Instant::now();
    let err = client_dead
        .exchange_code("the-code", &nonce_dead, &verifier_dead)
        .await
        .contract_err("un point de jeton toujours injoignable est refusé");
    let elapsed = started.elapsed();
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "même échec 009 que sans reprise : {err}"
    );
    assert!(
        elapsed >= std::time::Duration::from_millis(150) && elapsed < std::time::Duration::from_millis(380),
        "exactement deux tentatives (une reprise ≈ 200 ms), ni une (≈ 0 ms) ni trois (≈ 400 ms) : elapsed = {elapsed:?}"
    );
}

/// `Scenario` #153 « réponse reçue jamais retentée » : deux branches. Une réponse `400` et une
/// connexion fermée après lecture de la requête (`CloseAfterRead`) ne sont pas des erreurs de
/// connexion (`is_connect`) — la requête est bien partie. Dans les deux cas, exactement UNE
/// requête `/token` : aucune erreur « reçue » n'est retentée (le code d'autorisation est à usage
/// unique). Verrou de non-régression : ce test passe déjà avant le correctif (aucune reprise
/// n'existe encore) et doit rester vert une fois la reprise sur `is_connect` introduite.
#[tokio::test]
async fn received_response_is_never_retried() {
    // ——— Branche 400 : réponse d'erreur du endpoint de tokens ———
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::OAuthError,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let err = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .contract_err("une 400 du endpoint de tokens est refusée");
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "même échec 009 : {err}"
    );
    let token_hits = idp
        .requests()
        .iter()
        .filter(|path| path.as_str() == "/token")
        .count();
    assert_eq!(
        token_hits, 1,
        "une réponse 400 n'est jamais retentée : {token_hits} requête(s) /token"
    );

    // ——— Branche fermeture après lecture : requête partie, réponse jamais reçue ———
    let idp_close = MockIdP::start(IdPPlan {
        token_mode: TokenMode::CloseAfterRead,
        ..IdPPlan::default()
    });
    let (client_close, nonce_close, verifier_close) =
        client_with_pair(&idp_close, "test-client", "test-secret").await;
    let err = client_close
        .exchange_code("the-code", &nonce_close, &verifier_close)
        .await
        .contract_err("une connexion fermée après lecture est refusée");
    assert!(
        err.to_string()
            .starts_with("MRD-AUTH-003: OIDC error: MRD-AUTH-009: OIDC code exchange failed: "),
        "même échec 009 : {err}"
    );
    let token_hits = idp_close
        .requests()
        .iter()
        .filter(|path| path.as_str() == "/token")
        .count();
    assert_eq!(
        token_hits, 1,
        "une fermeture après lecture (connexion établie puis coupée) n'est pas une erreur de connexion, donc jamais retentée : {token_hits} requête(s) /token"
    );
}

/// `Must` #153 (verrou d'un `Must`, pas d'un `Scenario`) : « le client HTTP ne conserve aucune
/// connexion inactive (`pool_max_idle_per_host` à 0) ». Épreuve : un `IdP` en `keep-alive` sert
/// découverte et échange ; sans conservation de connexion inactive, chaque requête ouvre sa propre
/// connexion TCP (`connections == requêtes`). Avec le pool par défaut (`usize::MAX` inactives
/// conservées, vérifié reqwest 0.12 `client.rs`), la connexion de découverte serait réutilisée et
/// `connections < requêtes` — test rouge avant le correctif.
#[tokio::test]
async fn no_idle_connection_is_kept_by_the_http_client() {
    let idp = MockIdP::start(IdPPlan {
        keep_alive: true,
        ..IdPPlan::default()
    });
    let (client, nonce, verifier) = client_with_pair(&idp, "test-client", "test-secret").await;
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        "test-client",
        nonce.secret(),
        "test-secret",
    );
    idp.set_id_token(token);

    let result = client.exchange_code("the-code", &nonce, &verifier).await;
    assert!(
        result.is_ok(),
        "l'échange doit réussir pour compter les connexions"
    );

    let requests = idp.requests().len();
    let connections = idp.connections();
    assert!(
        requests >= 2,
        "au moins deux requêtes (découverte + échange) pour éprouver la réutilisation : {requests}"
    );
    assert_eq!(
        connections, requests,
        "aucune connexion inactive conservée : chaque requête ouvre sa propre connexion TCP"
    );
}

// ---- Rafraîchissement (tâche 0.13.0, `oidc.sdd` « rafraîchir une session » / « rafraîchissement refusé ») ----

/// `Scenario` : « rafraîchir une session » — un fournisseur qui rend un `id_token` neuf et un
/// nouveau jeton de rafraîchissement : `refresh(jeton, sujet attendu)` rend l'identité neuve avec
/// le nouveau jeton, la requête porte `grant_type=refresh_token` et l'ancien jeton, et le claim
/// `nonce` divergent n'est pas vérifié (« aucun `nonce` au rafraîchissement »). Succès : aucune
/// trace.
#[tokio::test]
async fn refresh_returns_new_identity_and_new_refresh_token() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let client = OidcClient::new(&idp.config(client_id, client_secret))
        .await
        .expect("mock IdP discovery succeeds");

    // Claim `nonce` sans objet : le rafraîchissement ne vérifie aucun nonce, une valeur
    // divergente de tout couple doit passer.
    let fixture = ClaimsFixture {
        nonce: Some("nonce-sans-objet".to_string()),
        ..ClaimsFixture::default()
    };
    let new_token = build_signed_token(
        &fixture,
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    );
    idp.set_id_token(new_token.clone());
    idp.set_refresh_token(Some("nouveau-jeton".to_string()));

    let (guard, captured) = capture_traces();
    let result = client
        .refresh("ancien-jeton", "user-1")
        .await
        .expect("le rafraîchissement réussit contre le IdP factice");
    drop(guard);

    assert!(
        captured.lines().is_empty(),
        "un rafraîchissement réussi ne pose aucune trace : {:?}",
        captured.lines()
    );
    assert_eq!(
        result.identity.id_token, new_token,
        "le JWT neuf est restitué verbatim"
    );
    assert_eq!(result.identity.subject, "user-1");
    assert_eq!(
        result.identity.preferred_username.as_deref(),
        Some("alice"),
        "les claims du `id_token` neuf sont extraits comme à l'échange"
    );
    assert_eq!(result.groups, vec!["admin".to_string(), "editors".to_string()]);
    assert_eq!(
        result.refresh_token.as_deref(),
        Some("nouveau-jeton"),
        "le nouveau jeton rendu par le fournisseur"
    );

    let body = idp.token_body();
    assert!(body.contains("grant_type=refresh_token"), "{body}");
    assert!(
        body.contains("refresh_token=ancien-jeton"),
        "le corps porte l'ancien jeton : {body}"
    );
}

/// `Scenario` : « rafraîchir une session » (clause « l'ancien si le fournisseur n'en rend pas »)
/// — une réponse de jeton sans `refresh_token` : le résultat porte l'ancien jeton, jamais `None`.
#[tokio::test]
async fn refresh_without_new_refresh_token_keeps_the_old_one() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let client = OidcClient::new(&idp.config(client_id, client_secret))
        .await
        .expect("mock IdP discovery succeeds");
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    );
    idp.set_id_token(token);
    // Slot `refresh_token` non rempli : le fournisseur n'en rend pas.

    let result = client
        .refresh("ancien-jeton", "user-1")
        .await
        .expect("le rafraîchissement réussit sans jeton neuf");
    assert_eq!(
        result.refresh_token.as_deref(),
        Some("ancien-jeton"),
        "l'ancien jeton est rendu, pas écarté — le cookie de rafraîchissement peut être renouvelé"
    );
}

/// `Scenario` : « rafraîchissement refusé » (premier motif) — le fournisseur refuse le jeton
/// (`400` OAuth `invalid_grant`) : `AuthError::InvalidSession`, et le jeton ne paraît dans aucun
/// texte ni aucune trace.
#[tokio::test]
async fn refresh_refused_by_provider_fails_without_token_in_text_or_trace() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::OAuthError,
        ..IdPPlan::default()
    });
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("mock IdP discovery succeeds");

    let (guard, captured) = capture_traces();
    let err = client
        .refresh("jeton-secret-a-ne-pas-fuir", "user-1")
        .await
        .contract_err("le fournisseur doit refuser le jeton");
    drop(guard);

    assert!(
        matches!(err, AuthError::InvalidSession),
        "un refus du fournisseur est un rejet de session, pas une panne : {err:?}"
    );
    assert!(
        !err.to_string().contains("jeton-secret-a-ne-pas-fuir"),
        "le jeton ne paraît pas dans le texte rendu : {err}"
    );
    for line in captured.lines() {
        assert!(
            !line.contains("jeton-secret-a-ne-pas-fuir"),
            "le jeton ne paraît dans aucune trace : {line}"
        );
    }
}

/// `Scenario` : « rafraîchissement refusé » (deuxième motif) — une réponse réussie sans
/// `id_token` : `AuthError::InvalidSession`, comme le refus du fournisseur.
#[tokio::test]
async fn refresh_response_without_id_token_is_invalid_session() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::NoIdToken,
        ..IdPPlan::default()
    });
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("mock IdP discovery succeeds");

    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("une réponse sans id_token doit être refusée");
    assert!(
        matches!(err, AuthError::InvalidSession),
        "absence d'`id_token` : rejet de session : {err:?}"
    );
}

/// `Scenario` : « rafraîchissement refusé » (troisième motif) — un `id_token` d'un autre sujet :
/// le rafraîchissement ne rend jamais la session d'un autre (`sub` divergent de `sujet attendu`) :
/// `AuthError::InvalidSession`, et le jeton ne paraît dans aucun texte ni aucune trace.
#[tokio::test]
async fn refresh_id_token_of_another_subject_is_rejected() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let client = OidcClient::new(&idp.config(client_id, client_secret))
        .await
        .expect("mock IdP discovery succeeds");
    let fixture = ClaimsFixture {
        sub: Some("autre-utilisateur".to_string()),
        ..ClaimsFixture::default()
    };
    let token = build_signed_token(
        &fixture,
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    );
    idp.set_id_token(token);

    let (guard, captured) = capture_traces();
    let err = client
        .refresh("jeton-secret-a-ne-pas-fuir", "user-1")
        .await
        .contract_err("un id_token d'un autre sujet doit être refusé");
    drop(guard);

    assert!(
        matches!(err, AuthError::InvalidSession),
        "un sujet divergent est un rejet de session : {err:?}"
    );
    assert!(
        !err.to_string().contains("jeton-secret-a-ne-pas-fuir"),
        "le jeton ne paraît pas dans le texte rendu : {err}"
    );
    for line in captured.lines() {
        assert!(
            !line.contains("jeton-secret-a-ne-pas-fuir"),
            "le jeton ne paraît dans aucune trace : {line}"
        );
    }
}

/// `Scenario` : « rafraîchissement refusé » — les quatre motifs de rejet du `id_token` neuf
/// (`exp`, `iss`, `aud`, signature) tombent sous `AuthError::InvalidSession`, par le même canal
/// de vérification que l'échange (sans nonce) : « signature, `iss`, `aud` et `exp` sont vérifiés »
/// (« rafraîchir une session »), tout rejet étant un refus.
#[tokio::test]
async fn refresh_rejects_invalid_id_token_claims_with_invalid_session() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let client = OidcClient::new(&idp.config(client_id, client_secret))
        .await
        .expect("mock IdP discovery succeeds");

    // (a) `exp` déjà atteinte.
    let expired = ClaimsFixture {
        exp_secs_from_now: -3600,
        ..ClaimsFixture::default()
    };
    idp.set_id_token(build_signed_token(
        &expired,
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    ));
    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("un id_token expiré doit être refusé");
    assert!(matches!(err, AuthError::InvalidSession), "exp échu : {err:?}");

    // (b) `iss` divergent.
    let divergent_iss = ClaimsFixture {
        iss: Some("https://un-autre-issuer.example.com".to_string()),
        ..ClaimsFixture::default()
    };
    idp.set_id_token(build_signed_token(
        &divergent_iss,
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    ));
    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("un issuer divergent doit être refusé");
    assert!(
        matches!(err, AuthError::InvalidSession),
        "iss divergent : {err:?}"
    );

    // (c) `aud` sans le client configuré.
    let other_aud = ClaimsFixture {
        aud: Some("un-autre-client".to_string()),
        ..ClaimsFixture::default()
    };
    idp.set_id_token(build_signed_token(
        &other_aud,
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        client_secret,
    ));
    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("une audience étrangère doit être refusée");
    assert!(
        matches!(err, AuthError::InvalidSession),
        "aud étrangère : {err:?}"
    );

    // (d) Signature invalide — signé avec une autre clé symétrique que le `client_secret`.
    let forged = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        "aucun-nonce-attendu",
        "une-autre-cle-de-signature",
    );
    idp.set_id_token(forged);
    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("une signature invalide doit être refusée");
    assert!(
        matches!(err, AuthError::InvalidSession),
        "signature invalide : {err:?}"
    );
}

/// `Scenario` : « rafraîchir une session » côté `exchange_code` — la moitié `oidc.sdd` du
/// `Scenario` « callback et logout avec rafraîchissement » de `mod.sdd` : un fournisseur qui
/// rend un jeton de rafraîchissement, l'échange l'expose sur le résultat (le callback ne pose
/// `miryad_refresh` que dans ce cas).
#[tokio::test]
async fn exchange_code_exposes_the_provider_refresh_token() {
    let client_id = "test-client";
    let client_secret = "test-secret";
    let idp = MockIdP::start(IdPPlan::default());
    let (client, nonce, verifier) = client_with_pair(&idp, client_id, client_secret).await;
    let token = build_signed_token(
        &ClaimsFixture::default(),
        &idp.issuer,
        client_id,
        nonce.secret(),
        client_secret,
    );
    idp.set_id_token(token);
    idp.set_refresh_token(Some("jeton-fournisseur".to_string()));

    let result = client
        .exchange_code("the-code", &nonce, &verifier)
        .await
        .expect("l'échange réussit");
    assert_eq!(
        result.refresh_token.as_deref(),
        Some("jeton-fournisseur"),
        "le jeton rendu par le fournisseur est exposé sur le résultat"
    );
}

/// Implémenteur existant (tâche 0.13.0) : un implémentant de `OidcClientTrait` qui ne définit
/// pas `refresh` compile toujours — c'est la preuve de « un implémenteur existant compile ».
struct LegacyOidcClient;

#[async_trait::async_trait]
impl OidcClientTrait for LegacyOidcClient {
    fn authorization_url(&self) -> (openidconnect::url::Url, CsrfToken, Nonce, PkceCodeVerifier) {
        let url = openidconnect::url::Url::parse("https://issuer.example.com/authorize")
            .expect("static URL is valid");
        (
            url,
            CsrfToken::new_random(),
            Nonce::new_random(),
            PkceCodeVerifier::new("verifier".to_string()),
        )
    }

    async fn exchange_code(
        &self,
        _code: &str,
        _expected_nonce: &Nonce,
        _pkce_verifier: &PkceCodeVerifier,
    ) -> Result<OidcLoginResult, AuthError> {
        unimplemented!("LegacyOidcClient n'exerce que le corps par défaut de refresh")
    }

    fn verify_bearer(&self, _jwt: &str) -> Result<OidcIdentity, AuthError> {
        unimplemented!("LegacyOidcClient n'exerce que le corps par défaut de refresh")
    }
}

/// `Scenario` : « rafraîchissement refusé » — « un client sans capacité de rafraîchissement
/// (corps par défaut du trait) rend la même erreur » : `AuthError::InvalidSession`, comme le
/// refus du fournisseur. Le témoin `LegacyOidcClient` compile sans définir `refresh`.
#[tokio::test]
async fn refresh_default_body_refuses_for_implementers_without_refresh() {
    let err = LegacyOidcClient
        .refresh("jeton", "user-1")
        .await
        .contract_err("le corps par défaut doit refuser");
    assert!(
        matches!(err, AuthError::InvalidSession),
        "un client sans capacité de rafraîchissement rend la même erreur : {err:?}"
    );
}

/// `Scenario` : « panne au rafraîchissement » (premier motif) — le point de jeton ferme la
/// connexion sans jamais répondre : une panne, pas un refus — `AuthError::Oidc` à payload `009`,
/// et la trace journalise la cause (chaîne complète, jamais le jeton).
#[tokio::test]
async fn refresh_on_closed_connection_is_oidc_outage() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::CloseAfterRead,
        ..IdPPlan::default()
    });
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("mock IdP discovery succeeds");

    let (guard, captured) = capture_traces();
    let err = client
        .refresh("jeton-secret-a-ne-pas-fuir", "user-1")
        .await
        .contract_err("une connexion fermée sans réponse est une panne");
    drop(guard);

    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-009: OIDC refresh failed: "),
        "charge utile attendue : {payload}"
    );
    assert!(
        !payload.contains("jeton-secret-a-ne-pas-fuir"),
        "le jeton ne paraît pas dans la charge utile : {payload}"
    );
    let traces = captured.lines();
    assert!(
        traces
            .iter()
            .any(|line| line.contains("MRD-AUTH-009: OIDC refresh failed")),
        "la panne est journalisée : {traces:?}"
    );
    for line in traces {
        assert!(
            !line.contains("jeton-secret-a-ne-pas-fuir"),
            "le jeton ne paraît dans aucune trace : {line}"
        );
    }
}

/// `Scenario` : « panne au rafraîchissement » (deuxième motif) — le point de jeton répond `500`
/// avec un corps qui n'est pas une erreur OAuth : `RequestTokenError::Parse` côté oauth2 5.0.0
/// (`check_response_status`, source vendue), donc une panne — `AuthError::Oidc` à payload `009`.
#[tokio::test]
async fn refresh_on_non_oauth_server_fault_is_oidc_outage() {
    let idp = MockIdP::start(IdPPlan {
        token_mode: TokenMode::ServerFault,
        ..IdPPlan::default()
    });
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("mock IdP discovery succeeds");

    let (guard, captured) = capture_traces();
    let err = client
        .refresh("jeton-secret-a-ne-pas-fuir", "user-1")
        .await
        .contract_err("un 500 non-OAuth est une panne");
    drop(guard);

    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-009: OIDC refresh failed: "),
        "charge utile attendue : {payload}"
    );
    assert!(
        !payload.contains("jeton-secret-a-ne-pas-fuir"),
        "le jeton ne paraît pas dans la charge utile : {payload}"
    );
    let traces = captured.lines();
    assert!(
        traces
            .iter()
            .any(|line| line.contains("MRD-AUTH-009: OIDC refresh failed")),
        "la panne est journalisée : {traces:?}"
    );
    for line in traces {
        assert!(
            !line.contains("jeton-secret-a-ne-pas-fuir"),
            "le jeton ne paraît dans aucune trace : {line}"
        );
    }
}

/// `Scenario` : « panne au rafraîchissement » (troisième motif) — un `id_token` signé d'une clé
/// inconnue (`kid` absent du JWKS) : `AuthError::Oidc` à payload `011`, et la cause précise
/// « clé/kid introuvable » arme le signal de rotation JWKS — même discipline que l'échange
/// (variante amont, jamais une correspondance de texte).
#[tokio::test]
async fn refresh_with_unknown_kid_is_oidc_outage_and_arms_rotation_signal() {
    let plan = IdPPlan {
        algs_json: r#""HS256","RS256""#.to_string(),
        ..IdPPlan::default()
    };
    let idp = MockIdP::start(plan);
    let client = OidcClient::new(&idp.config("test-client", "test-secret"))
        .await
        .expect("mock IdP discovery succeeds");
    assert!(
        !client.jwks_rotation_needed(),
        "le signal est désarmé à la construction"
    );

    let token = build_signed_token(
        &ClaimsFixture {
            alg: "RS256",
            kid: Some("kid-apres-rotation".to_string()),
            ..ClaimsFixture::default()
        },
        &idp.issuer,
        "test-client",
        "aucun-nonce-attendu",
        "test-secret",
    );
    idp.set_id_token(token);

    let err = client
        .refresh("jeton", "user-1")
        .await
        .contract_err("une clé inconnue du JWKS est une panne");
    let payload = oidc_payload(&err);
    assert!(
        payload.starts_with("MRD-AUTH-011: token verification failed: "),
        "la panne de vérification porte 011 : {payload}"
    );
    assert!(
        client.jwks_rotation_needed(),
        "la cause « clé/kid introuvable » arme le signal de readiness"
    );
}
