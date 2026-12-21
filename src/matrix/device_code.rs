//! Connexion OAuth 2.0 « device code » auprès de MAS (`src/matrix/device_code.sdd`).

use std::future::Future;
use std::time::Duration;

use rand::RngExt;
use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::time::{Instant, sleep};

use crate::http_body::{BodyError, read_capped, read_json_capped};
use crate::matrix::error::MatrixError;

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";
const DEVICE_SCOPE: &str = "urn:matrix:org.matrix.msc2967.client:device:";
const API_SCOPE: &str = "urn:matrix:org.matrix.msc2967.client:api:*";
const DEFAULT_INTERVAL_SECS: u64 = 5;
const SLOW_DOWN_STEP_SECS: u64 = 5;
const DEVICE_ID_LEN: usize = 10;

/// Plafond d'octets des corps de réponses Matrix lus par ce fichier
/// (`src/matrix/device_code.sdd`, audit-5c) : 256 Kio. Un corps plus gros est refusé
/// par message fixe ; aucun octet de corps n'est conservé ni journalisé.
pub(crate) const MATRIX_MAX_BODY_BYTES: usize = 262_144;

/// Invite affichée à l'opérateur pour approuver la connexion (`src/matrix/device_code.sdd`).
#[derive(Clone)]
pub struct DeviceCodePrompt {
    /// URL où l'opérateur saisit le code.
    pub verification_uri: String,
    /// URL qui contient déjà le code, si le serveur en fournit une.
    pub verification_uri_complete: Option<String>,
    /// Code saisi par l'opérateur. Ne sort que par `on_prompt`.
    pub user_code: String,
    /// Durée de validité du code, en secondes.
    pub expires_in_secs: u64,
}

impl std::fmt::Debug for DeviceCodePrompt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceCodePrompt")
            .field("verification_uri", &self.verification_uri)
            .field(
                "verification_uri_complete",
                &self.verification_uri_complete.as_ref().map(|_| "<redacted>"),
            )
            .field("user_code", &"<redacted>")
            .field("expires_in_secs", &self.expires_in_secs)
            .finish()
    }
}

/// Jetons remis par le flux device code (`src/matrix/device_code.sdd`). `Debug` ne montre aucun jeton.
pub(crate) struct DeviceCodeTokens {
    /// Identifiant de client OAuth, à persister pour ne pas se ré-enregistrer.
    pub(crate) client_id: String,
    /// Identifiant Matrix du compte, lu depuis `whoami`.
    pub(crate) user_id: String,
    /// Identifiant d'appareil, identique à celui demandé dans la portée.
    pub(crate) device_id: String,
    /// Jeton d'accès (durée de vie courte, 300 s sur MAS).
    pub(crate) access_token: String,
    /// Jeton de rafraîchissement, s'il est rendu.
    pub(crate) refresh_token: Option<String>,
    /// Durée de validité du jeton d'accès, si le serveur l'annonce.
    pub(crate) expires_in_secs: Option<u64>,
}

impl std::fmt::Debug for DeviceCodeTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceCodeTokens")
            .field("client_id", &self.client_id)
            .field("user_id", &self.user_id)
            .field("device_id", &self.device_id)
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_in_secs", &self.expires_in_secs)
            .finish()
    }
}

/// Connexion par device code (`src/matrix/device_code.sdd`, étapes 1 à 7).
///
/// `on_prompt` est appelé une seule fois, avant la première interrogation du serveur de jetons.
///
/// # Errors
///
/// Retourne [`MatrixError::Login`] si le serveur n'annonce pas le device code, si le code expire
/// ou est refusé, ou si l'identité ne correspond pas à l'appareil demandé ; [`MatrixError::Network`]
/// si le serveur reste injoignable ou en erreur jusqu'à l'expiration du code.
pub(crate) async fn login(
    homeserver_url: &str,
    display_name: &str,
    existing_client_id: Option<&str>,
    on_prompt: impl FnOnce(DeviceCodePrompt),
    http: &reqwest::Client,
) -> Result<DeviceCodeTokens, MatrixError> {
    // L'appelant valide d'abord sa configuration (`login_with_device_code`, ./client.sdd) : ce
    // parseur est une garde défensive ; une URL non analysable est une erreur de configuration.
    let homeserver = reqwest::Url::parse(homeserver_url)
        .map_err(|_| MatrixError::Config("homeserver_url: must be a valid URL".into()))?;
    let base = homeserver_url.trim_end_matches('/');
    let meta = with_retry(|| discover(http, base, &homeserver)).await?;
    let device_endpoint = meta
        .device_authorization
        .as_deref()
        .ok_or_else(|| MatrixError::Login("le serveur n'annonce pas le device code".into()))?;

    let client_id = if let Some(id) = existing_client_id {
        id.to_owned()
    } else {
        let endpoint = meta.registration.as_deref().ok_or_else(|| {
            MatrixError::Login("le serveur n'annonce pas l'enregistrement dynamique".into())
        })?;
        with_retry(|| register(http, endpoint, display_name, base)).await?
    };

    let device_id = new_device_id();
    let auth = with_retry(|| request_device_code(http, device_endpoint, &client_id, &device_id)).await?;
    on_prompt(DeviceCodePrompt {
        verification_uri: auth.verification_uri,
        verification_uri_complete: auth.verification_uri_complete,
        user_code: auth.user_code,
        expires_in_secs: auth.expires_in,
    });

    let interval = auth.interval.unwrap_or(DEFAULT_INTERVAL_SECS).max(1);
    let token_url = meta.token.as_str();
    let client_ref = client_id.as_str();
    let code = auth.device_code.as_str();
    let granted = poll_until_done(auth.expires_in, interval, || async move {
        poll_token(http, token_url, client_ref, code).await
    })
    .await?;

    // Les jetons sont déjà émis et le `device_code` consommé : cette dernière étape est retentée pour ne pas les perdre.
    let me = with_retry(|| whoami(http, base, &granted.access_token)).await?;
    if me.device_id.as_deref() != Some(device_id.as_str()) {
        return Err(MatrixError::Login("appareil inattendu".into()));
    }

    Ok(DeviceCodeTokens {
        client_id,
        user_id: me.user_id,
        device_id,
        access_token: granted.access_token,
        refresh_token: granted.refresh_token,
        expires_in_secs: granted.expires_in_secs,
    })
}

/// Métadonnées de découverte (`src/matrix/device_code.sdd`, étape 1).
#[derive(Deserialize)]
struct AuthMetadata {
    // Absent du JSON → chaîne vide : `validate_metadata` le refuse du message fixe (audit-4),
    // plutôt qu'une erreur de désérialisation.
    #[serde(default)]
    issuer: String,
    #[serde(rename = "token_endpoint")]
    token: String,
    #[serde(rename = "device_authorization_endpoint")]
    device_authorization: Option<String>,
    #[serde(rename = "registration_endpoint")]
    registration: Option<String>,
}

#[derive(Deserialize)]
struct Registered {
    client_id: String,
}

/// Réponse de l'endpoint d'autorisation de périphérique (étape 4).
#[derive(Deserialize)]
struct DeviceAuthorization {
    device_code: String,
    user_code: String,
    verification_uri: String,
    verification_uri_complete: Option<String>,
    expires_in: u64,
    interval: Option<u64>,
}

/// Corps de l'endpoint de jetons : erreur OAuth dans `error`, ou jetons (étape 6).
#[derive(Deserialize)]
struct TokenBody {
    error: Option<String>,
    access_token: Option<String>,
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct Whoami {
    user_id: String,
    device_id: Option<String>,
}

/// Jetons remis par l'endpoint de jetons.
struct Granted {
    access_token: String,
    refresh_token: Option<String>,
    expires_in_secs: Option<u64>,
}

/// Issue d'une interrogation de l'endpoint de jetons, indépendante du transport
/// (`src/matrix/device_code.sdd`).
enum PollOutcome<T> {
    /// Pas encore approuvé : on réessaie après l'intervalle.
    Pending,
    /// Trop fréquent : l'intervalle s'allonge de 5 s.
    SlowDown,
    /// Code expiré côté serveur : erreur de login.
    Expired,
    /// Refusé par l'opérateur : erreur de login.
    Denied,
    /// Jetons remis.
    Done(T),
    /// Erreur réessayable (transport, 5xx, 429) : on réessaie tant que le délai n'est pas dépassé.
    Transient,
    /// Erreur non réessayable.
    Failed(MatrixError),
}

/// Boucle d'interrogation (`src/matrix/device_code.sdd`) : intervalle, `slow_down`, borne `expires_in`.
/// Indépendante du transport : `poll` fait une interrogation et rend son issue.
async fn poll_until_done<T, F, Fut>(
    expires_in_secs: u64,
    mut interval_secs: u64,
    mut poll: F,
) -> Result<T, MatrixError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = PollOutcome<T>>,
{
    let started = Instant::now();
    let budget = Duration::from_secs(expires_in_secs);
    loop {
        match poll().await {
            PollOutcome::Done(value) => return Ok(value),
            PollOutcome::Pending | PollOutcome::Transient => {}
            PollOutcome::SlowDown => interval_secs = interval_secs.saturating_add(SLOW_DOWN_STEP_SECS),
            PollOutcome::Expired => return Err(MatrixError::Login("code expiré".into())),
            PollOutcome::Denied => return Err(MatrixError::Login("refusé".into())),
            PollOutcome::Failed(e) => return Err(e),
        }
        // Attente bornée par le délai restant : on n'attend jamais au-delà de `expires_in`.
        let remaining = budget.saturating_sub(started.elapsed()).as_secs();
        if interval_secs > remaining {
            return Err(MatrixError::Login("code expiré".into()));
        }
        sleep(Duration::from_secs(interval_secs)).await;
    }
}

/// Erreur réseau réessayable : transport coupé ou délai dépassé.
fn transport() -> MatrixError {
    MatrixError::Network {
        message: "connection failed or timed out".into(),
        retryable: true,
    }
}

/// Erreur de statut HTTP : 429 et 5xx sont réessayables, le reste est un échec de login.
fn status_error(status: StatusCode) -> MatrixError {
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        MatrixError::Network {
            message: format!("server error (HTTP {})", status.as_u16()),
            retryable: true,
        }
    } else {
        MatrixError::Login(format!("HTTP {}", status.as_u16()))
    }
}

fn invalid_response() -> MatrixError {
    MatrixError::Login("réponse invalide du serveur".into())
}

/// Refus fixe d'un corps trop volumineux pour la découverte, l'enregistrement et la
/// demande de code (`src/matrix/device_code.sdd`, audit-5c) : message fixe, jamais
/// aucun octet du corps.
fn too_large() -> MatrixError {
    MatrixError::Login("réponse trop volumineuse".into())
}

/// Erreur `Network` retryable d'un corps trop volumineux pour l'interrogation du jeton
/// et le `whoami` (`src/matrix/device_code.sdd`, audit-5c) : le serveur peut se
/// corriger. Message fixe, jamais aucun octet du corps.
fn too_large_transient() -> MatrixError {
    MatrixError::Network {
        message: "réponse trop volumineuse".into(),
        retryable: true,
    }
}

/// Nombre total de tentatives d'une requête hors interrogation (`src/matrix/device_code.sdd`, « Résilience »).
const RETRY_ATTEMPTS: u32 = 3;

/// Retente `attempt` après une erreur `retryable()` : 3 tentatives au total, espacées de 1 s puis 2 s.
async fn with_retry<T, F, Fut>(mut attempt: F) -> Result<T, MatrixError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, MatrixError>>,
{
    let mut delay = Duration::from_secs(1);
    let mut tried: u32 = 1;
    loop {
        match attempt().await {
            Err(err) if err.retryable() && tried < RETRY_ATTEMPTS => {
                sleep(delay).await;
                delay = delay.saturating_mul(2);
                tried = tried.saturating_add(1);
            }
            other => return other,
        }
    }
}

/// Envoie une requête et refuse toute redirection vers une autre origine que celle appelée.
async fn send(req: reqwest::RequestBuilder, url: &str) -> Result<reqwest::Response, MatrixError> {
    let expected = reqwest::Url::parse(url).map_err(|_| invalid_response())?;
    let resp = req.send().await.map_err(|_| transport())?;
    if resp.url().origin() != expected.origin() {
        return Err(MatrixError::Login(
            "redirection hors de l'hôte appelé refusée".into(),
        ));
    }
    Ok(resp)
}

/// Lit un corps JSON de réponse réussie sous plafond d'octets (`src/matrix/device_code.sdd`,
/// audit-5c). `too_large` est l'erreur rendue quand le corps dépasse
/// [`MATRIX_MAX_BODY_BYTES`] : refus fixe `Login` pour la découverte, l'enregistrement
/// et la demande de code, `Network` retryable pour le `whoami`.
async fn json_ok<T: DeserializeOwned>(
    resp: reqwest::Response,
    too_large: MatrixError,
) -> Result<T, MatrixError> {
    if !resp.status().is_success() {
        return Err(status_error(resp.status()));
    }
    match read_json_capped::<T>(resp, MATRIX_MAX_BODY_BYTES).await {
        Ok(value) => Ok(value),
        Err(BodyError::TooLarge) => Err(too_large),
        Err(BodyError::Transport(_)) => Err(transport()),
        // Un corps JSON indécodable est une réponse invalide, comme avant le plafond.
        Err(BodyError::Invalid) => Err(invalid_response()),
    }
}

/// Corps `application/x-www-form-urlencoded`, encodé par l'analyseur d'URL déjà présent.
fn form_body(pairs: &[(&str, &str)]) -> Result<String, MatrixError> {
    let url = reqwest::Url::parse_with_params("http://localhost/", pairs).map_err(|_| invalid_response())?;
    Ok(url.query().unwrap_or_default().to_owned())
}

/// Identifiant d'appareil aléatoire de 10 lettres majuscules (étape 3).
fn new_device_id() -> String {
    let mut rng = rand::rng();
    (0..DEVICE_ID_LEN).map(|_| rng.random_range('A'..='Z')).collect()
}

/// Identité du jeton (étape 7). Un corps trop volumineux rend une erreur `Network`
/// retryable (`src/matrix/device_code.sdd`, audit-5c) : le serveur peut se corriger.
async fn whoami(http: &reqwest::Client, base: &str, access_token: &str) -> Result<Whoami, MatrixError> {
    let url = format!("{base}/_matrix/client/v3/account/whoami");
    let req = http.get(&url).bearer_auth(access_token);
    json_ok(send(req, &url).await?, too_large_transient()).await
}

/// Refus fixe des métadonnées de découverte (`src/matrix/device_code.sdd`, audit-4) : aucune
/// URL, aucun fragment des métadonnées n'y figure ; le motif n'est tracé qu'au niveau `debug`
/// (code du motif seulement).
fn refused_metadata() -> MatrixError {
    MatrixError::Login("métadonnées de découverte refusées".into())
}

/// Valide la découverte avant tout usage des endpoints (`src/matrix/device_code.sdd`, audit-4).
/// Fonction pure, sans réseau. Contrôles, dans l'ordre : `issuer` présent et URL absolue valide ;
/// endpoints présents à la même origine que l'`issuer` (schéma, hôte, port) ; schéma de l'`issuer`
/// `https`, ou `http` seulement si le homeserver configuré est lui-même `http` ; hôte de l'`issuer`
/// interne seulement si l'hôte du homeserver est lui-même dans cette classe.
fn validate_metadata(homeserver: &reqwest::Url, meta: &AuthMetadata) -> Result<(), MatrixError> {
    // (a) issuer : obligatoire, URL absolue valide.
    let Ok(issuer) = reqwest::Url::parse(&meta.issuer) else {
        tracing::debug!(reason = "issuer_missing");
        return Err(refused_metadata());
    };

    // (b) endpoints présents à la même origine que l'issuer.
    for endpoint in [
        Some(meta.token.as_str()),
        meta.device_authorization.as_deref(),
        meta.registration.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        let same_origin = reqwest::Url::parse(endpoint).is_ok_and(|url| url.origin() == issuer.origin());
        if !same_origin {
            tracing::debug!(reason = "origin_mismatch");
            return Err(refused_metadata());
        }
    }

    // (c) schéma de l'issuer : https, ou http seulement si le homeserver est lui-même http.
    let scheme = issuer.scheme();
    if scheme != "https" && !(scheme == "http" && homeserver.scheme() == "http") {
        tracing::debug!(reason = "scheme");
        return Err(refused_metadata());
    }

    // (d) issuer interne seulement si l'hôte du homeserver est lui-même dans cette classe.
    if is_internal_host(&issuer) && !is_internal_host(homeserver) {
        tracing::debug!(reason = "internal_host");
        return Err(refused_metadata());
    }

    Ok(())
}

/// Vrai si l'hôte de l'URL est dans la classe « interne » de l'audit-4 : bouclage, privé
/// (RFC 1918, ULA `fc00::/7`), lien-local, non spécifiée, ou le nom `localhost`.
fn is_internal_host(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host == "localhost" {
        return true;
    }
    // Les hôtes IPv6 sont sérialisés entre crochets (`[::1]`), que l'analyseur `IpAddr`
    // n'accepte pas.
    let Ok(ip) = host
        .trim_matches(|c| c == '[' || c == ']')
        .parse::<std::net::IpAddr>()
    else {
        return false;
    };
    internal_ip(ip)
}

/// Les quatre classes internes de l'audit-4 pour une adresse littérale. Une IPv6 mappée
/// IPv4 (`::ffff:a.b.c.d`) est ramenée à son IPv4 avant le test de classe (audit-4b) :
/// la canonicalisation évite qu'une adresse interne échappe au test par la branche
/// IPv6, dont les méthodes ne connaissent pas les classes IPv4. Les méthodes diffèrent
/// entre les deux familles : IPv6 n'a ni `is_private` ni `is_link_local` — ses
/// équivalents sont `is_unique_local` (ULA `fc00::/7`) et `is_unicast_link_local`
/// (`fe80::/10`).
fn internal_ip(ip: std::net::IpAddr) -> bool {
    match ip.to_canonical() {
        std::net::IpAddr::V4(ip) => {
            ip.is_loopback() || ip.is_private() || ip.is_link_local() || ip.is_unspecified()
        }
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local() || ip.is_unspecified()
        }
    }
}

async fn discover(
    http: &reqwest::Client,
    base: &str,
    homeserver: &reqwest::Url,
) -> Result<AuthMetadata, MatrixError> {
    let stable = format!("{base}/_matrix/client/v1/auth_metadata");
    let mut resp = send(http.get(&stable), &stable).await?;
    if resp.status() == StatusCode::NOT_FOUND {
        let unstable = format!("{base}/_matrix/client/unstable/org.matrix.msc2965/auth_metadata");
        resp = send(http.get(&unstable), &unstable).await?;
    }
    let meta: AuthMetadata = json_ok(resp, too_large()).await?;
    validate_metadata(homeserver, &meta)?;
    Ok(meta)
}

async fn register(
    http: &reqwest::Client,
    endpoint: &str,
    display_name: &str,
    homeserver: &str,
) -> Result<String, MatrixError> {
    let body = json!({
        "client_name": display_name,
        "grant_types": [DEVICE_GRANT, "refresh_token"],
        "response_types": [],
        "token_endpoint_auth_method": "none",
        "application_type": "native",
        "redirect_uris": [],
        "client_uri": homeserver,
    });
    let registered: Registered = json_ok(
        send(http.post(endpoint).json(&body), endpoint).await?,
        too_large(),
    )
    .await?;
    Ok(registered.client_id)
}

async fn request_device_code(
    http: &reqwest::Client,
    endpoint: &str,
    client_id: &str,
    device_id: &str,
) -> Result<DeviceAuthorization, MatrixError> {
    let scope = format!("openid {API_SCOPE} {DEVICE_SCOPE}{device_id}");
    let body = form_body(&[("client_id", client_id), ("scope", scope.as_str())])?;
    let req = http
        .post(endpoint)
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(body);
    json_ok(send(req, endpoint).await?, too_large()).await
}

/// Une interrogation de l'endpoint de jetons (étape 6) : traduit l'échec technique en issue.
async fn poll_token(
    http: &reqwest::Client,
    endpoint: &str,
    client_id: &str,
    device_code: &str,
) -> PollOutcome<Granted> {
    match poll_token_response(http, endpoint, client_id, device_code).await {
        Ok(outcome) => outcome,
        Err(e) if e.retryable() => PollOutcome::Transient,
        Err(e) => PollOutcome::Failed(e),
    }
}

/// Lit la réponse de l'endpoint de jetons. Les erreurs OAuth se lisent dans `error` du corps,
/// jamais dans le statut (MAS répond `authorization_pending` en 403).
async fn poll_token_response(
    http: &reqwest::Client,
    endpoint: &str,
    client_id: &str,
    device_code: &str,
) -> Result<PollOutcome<Granted>, MatrixError> {
    let body = form_body(&[
        ("grant_type", DEVICE_GRANT),
        ("device_code", device_code),
        ("client_id", client_id),
    ])?;
    let req = http
        .post(endpoint)
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(body);
    let resp = send(req, endpoint).await?;
    let status = resp.status();
    // Lecture bornée (audit-5c) : remplace `resp.text()`. Un corps trop volumineux rend
    // une erreur `Network` retryable (le serveur peut se corriger) ; `read_capped` ne
    // rend jamais `Invalid`, la branche le couvre avec l'erreur de transport.
    let bytes = match read_capped(resp, MATRIX_MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(BodyError::TooLarge) => return Err(too_large_transient()),
        Err(BodyError::Transport(_) | BodyError::Invalid) => return Err(transport()),
    };

    let Ok(body) = serde_json::from_slice::<TokenBody>(&bytes) else {
        return Err(if status.is_server_error() {
            status_error(status)
        } else {
            invalid_response()
        });
    };
    if let Some(error) = body.error.as_deref() {
        return match error {
            "authorization_pending" => Ok(PollOutcome::Pending),
            "slow_down" => Ok(PollOutcome::SlowDown),
            "expired_token" => Ok(PollOutcome::Expired),
            "access_denied" => Ok(PollOutcome::Denied),
            _ if status.is_server_error() => Err(status_error(status)),
            other => Err(MatrixError::Login(format!("erreur OAuth : {other}"))),
        };
    }
    if status.is_success() {
        return match body.access_token {
            Some(access_token) => Ok(PollOutcome::Done(Granted {
                access_token,
                refresh_token: body.refresh_token,
                expires_in_secs: body.expires_in,
            })),
            None => Err(invalid_response()),
        };
    }
    Err(status_error(status))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::header::AUTHORIZATION;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Form, Json, Router};
    use serde_json::{Value, from_value, json};
    use tokio::time::Instant;

    use super::*;

    const DEVICE_PREFIX: &str = "urn:matrix:org.matrix.msc2967.client:device:";
    const USER_CODE: &str = "ABCD-1234";
    const DEVICE_CODE: &str = "DEVICE-CODE-SECRET";
    const ACCESS: &str = "ACCESS-SECRET";
    const REFRESH: &str = "REFRESH-SECRET";
    const USER_ID: &str = "@media-test-matrix-bot:example";

    // Réponses scriptées du faux endpoint de jetons.
    fn pending() -> (u16, Value) {
        (403, json!({"error": "authorization_pending"}))
    }
    fn expired() -> (u16, Value) {
        (400, json!({"error": "expired_token"}))
    }
    fn denied() -> (u16, Value) {
        (400, json!({"error": "access_denied"}))
    }
    fn success() -> (u16, Value) {
        (
            200,
            json!({"access_token": ACCESS, "refresh_token": REFRESH, "expires_in": 300, "token_type": "Bearer"}),
        )
    }

    /// Configuration d'un faux MAS. `script` est consommé par appel ; à vide, `pending` est rendu.
    #[derive(Clone)]
    struct Setup {
        device: bool,
        registration: bool,
        v1_404: bool,
        expires_in: u64,
        script: Vec<(u16, Value)>,
        whoami_failures: usize,
        /// Remplace l'endpoint d'autorisation de périphérique annoncé par la découverte
        /// (audit-4 : endpoint d'une autre origine que l'`issuer`).
        device_endpoint_override: Option<String>,
        /// Octets de bourrage ajoutés au corps de la découverte (audit-5c) ; `0` rend les
        /// métadonnées normales, `1024 * 1024` un corps de 1 Mio au-delà du plafond.
        discovery_pad_bytes: usize,
    }

    impl Setup {
        fn ok(script: Vec<(u16, Value)>) -> Self {
            Self {
                device: true,
                registration: true,
                v1_404: false,
                expires_in: 1200,
                script,
                whoami_failures: 0,
                device_endpoint_override: None,
                discovery_pad_bytes: 0,
            }
        }
    }

    #[derive(Default)]
    struct Mas {
        base: String,
        device: bool,
        registration: bool,
        v1_404: bool,
        expires_in: u64,
        script: VecDeque<(u16, Value)>,
        token_calls: Vec<Instant>,
        registrations: usize,
        device_client_ids: Vec<String>,
        device_id: Option<String>,
        discovery_hits: Vec<&'static str>,
        whoami_failures: usize,
        whoami_calls: usize,
        device_endpoint_override: Option<String>,
        discovery_pad_bytes: usize,
    }

    impl Mas {
        fn metadata(&self) -> Value {
            let mut meta = json!({
                "issuer": format!("{}/", self.base),
                "token_endpoint": format!("{}/oauth2/token", self.base),
            });
            if self.device {
                let endpoint = self
                    .device_endpoint_override
                    .clone()
                    .unwrap_or_else(|| format!("{}/oauth2/device", self.base));
                meta["device_authorization_endpoint"] = json!(endpoint);
            }
            if self.registration {
                meta["registration_endpoint"] = json!(format!("{}/oauth2/registration", self.base));
            }
            meta
        }
    }

    type Shared = Arc<Mutex<Mas>>;

    fn lock(state: &Shared) -> MutexGuard<'_, Mas> {
        state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn v1_metadata(State(state): State<Shared>) -> Response {
        let mut mas = lock(&state);
        mas.discovery_hits.push("v1");
        if mas.v1_404 {
            return StatusCode::NOT_FOUND.into_response();
        }
        if mas.discovery_pad_bytes > 0 {
            // audit-5c : la découverte répond un corps de bourrage, au-delà de
            // `MATRIX_MAX_BODY_BYTES` (256 Kio) quand le bourrage dépasse ce plafond.
            return (
                StatusCode::OK,
                Json(json!({
                    "issuer": format!("{}/", mas.base),
                    "padding": "x".repeat(mas.discovery_pad_bytes),
                })),
            )
                .into_response();
        }
        Json(mas.metadata()).into_response()
    }

    async fn unstable_metadata(State(state): State<Shared>) -> Response {
        let mut mas = lock(&state);
        mas.discovery_hits.push("unstable");
        Json(mas.metadata()).into_response()
    }

    async fn registration(State(state): State<Shared>, Json(_body): Json<Value>) -> Response {
        lock(&state).registrations += 1;
        (StatusCode::CREATED, Json(json!({"client_id": "reg-client-1"}))).into_response()
    }

    async fn device_auth(State(state): State<Shared>, Form(form): Form<HashMap<String, String>>) -> Response {
        let mut mas = lock(&state);
        mas.device_client_ids
            .push(form.get("client_id").cloned().unwrap_or_default());
        mas.device_id = form.get("scope").and_then(|scope| {
            scope
                .split_whitespace()
                .find_map(|token| token.strip_prefix(DEVICE_PREFIX))
                .map(str::to_owned)
        });
        Json(json!({
            "device_code": DEVICE_CODE,
            "user_code": USER_CODE,
            "verification_uri": format!("{}/link", mas.base),
            "expires_in": mas.expires_in,
            "interval": 5,
        }))
        .into_response()
    }

    async fn token(State(state): State<Shared>) -> Response {
        let mut mas = lock(&state);
        mas.token_calls.push(Instant::now());
        let (status, body) = mas.script.pop_front().unwrap_or_else(pending);
        let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(body)).into_response()
    }

    async fn whoami(State(state): State<Shared>, headers: HeaderMap) -> Response {
        let mut mas = lock(&state);
        mas.whoami_calls = mas.whoami_calls.saturating_add(1);
        if mas.whoami_calls <= mas.whoami_failures {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let expected = format!("Bearer {ACCESS}");
        if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) != Some(expected.as_str()) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        match &mas.device_id {
            Some(device) => Json(json!({"user_id": USER_ID, "device_id": device})).into_response(),
            None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }

    /// Faux MAS en `axum` sur port éphémère.
    struct Fake {
        base: String,
        state: Shared,
    }

    impl Fake {
        async fn start(setup: Setup) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind du faux MAS");
            let addr = listener.local_addr().expect("adresse du faux MAS");
            let base = format!("http://{addr}");
            let state: Shared = Arc::new(Mutex::new(Mas {
                base: base.clone(),
                device: setup.device,
                registration: setup.registration,
                v1_404: setup.v1_404,
                expires_in: setup.expires_in,
                script: setup.script.into(),
                whoami_failures: setup.whoami_failures,
                device_endpoint_override: setup.device_endpoint_override,
                discovery_pad_bytes: setup.discovery_pad_bytes,
                ..Mas::default()
            }));
            let app = Router::new()
                .route("/_matrix/client/v1/auth_metadata", get(v1_metadata))
                .route(
                    "/_matrix/client/unstable/org.matrix.msc2965/auth_metadata",
                    get(unstable_metadata),
                )
                .route("/oauth2/registration", post(registration))
                .route("/oauth2/device", post(device_auth))
                .route("/oauth2/token", post(token))
                .route("/_matrix/client/v3/account/whoami", get(whoami))
                .with_state(Arc::clone(&state));
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self { base, state }
        }
    }

    type Prompts = Arc<Mutex<Vec<DeviceCodePrompt>>>;

    fn new_prompts() -> Prompts {
        Arc::new(Mutex::new(Vec::new()))
    }

    async fn run(
        fake: &Fake,
        existing: Option<&str>,
        prompts: &Prompts,
    ) -> Result<DeviceCodeTokens, MatrixError> {
        let sink = Arc::clone(prompts);
        login(
            &fake.base,
            "miryad-test",
            existing,
            move |prompt| sink.lock().unwrap_or_else(PoisonError::into_inner).push(prompt),
            &reqwest::Client::new(),
        )
        .await
    }

    // Scenario: le flux nominal aboutit
    #[tokio::test(start_paused = true)]
    async fn nominal_flow_returns_tokens() {
        let fake = Fake::start(Setup::ok(vec![pending(), pending(), success()])).await;
        let prompts = new_prompts();
        let tokens = run(&fake, None, &prompts).await.expect("login nominal");

        let shown = prompts.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(shown.len(), 1, "on_prompt doit être appelé exactement une fois");
        assert_eq!(shown[0].user_code, USER_CODE);
        drop(shown);

        let mas = lock(&fake.state);
        assert_eq!(mas.token_calls.len(), 3, "deux pending puis un jeton");
        assert_eq!(tokens.user_id, USER_ID);
        assert_eq!(Some(&tokens.device_id), mas.device_id.as_ref());
        assert_eq!(tokens.access_token, ACCESS);
        assert_eq!(tokens.refresh_token.as_deref(), Some(REFRESH));
    }

    // Scenario: slow_down allonge l'intervalle
    // Porte sur la boucle seule (indépendante du transport) sous temps simulé, sans E/S réseau.
    #[tokio::test(start_paused = true)]
    async fn slow_down_extends_interval() {
        let calls: Arc<Mutex<Vec<Instant>>> = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(VecDeque::from(vec![
            PollOutcome::SlowDown,
            PollOutcome::Done(()),
        ])));
        let (rec, next) = (Arc::clone(&calls), Arc::clone(&script));
        let result = poll_until_done(1200, 5, move || {
            let (rec, next) = (Arc::clone(&rec), Arc::clone(&next));
            async move {
                rec.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(Instant::now());
                let outcome = next.lock().unwrap_or_else(PoisonError::into_inner).pop_front();
                outcome.unwrap_or(PollOutcome::Pending)
            }
        })
        .await;
        assert!(result.is_ok(), "obtenu : {result:?}");

        let calls = calls.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(calls.len(), 2, "deux interrogations attendues");
        assert_eq!(
            calls[1].duration_since(calls[0]),
            Duration::from_secs(10),
            "intervalle après slow_down"
        );
    }

    // Scenario: un code expiré ou refusé est une erreur de login
    #[tokio::test(start_paused = true)]
    async fn expired_or_denied_code_is_login_error() {
        for script in [expired(), denied()] {
            let fake = Fake::start(Setup::ok(vec![script])).await;
            let result = run(&fake, None, &new_prompts()).await;
            assert!(
                matches!(result, Err(MatrixError::Login(_))),
                "attendu Err(Login), obtenu : {result:?}"
            );
            assert_eq!(
                lock(&fake.state).token_calls.len(),
                1,
                "aucune autre interrogation"
            );
        }
    }

    // Scenario: le délai total borne l'attente
    // Porte sur la boucle seule, sous temps simulé : une interrogation toujours en attente et
    // `expires_in = 30` doivent rendre une erreur après 30 s simulées au plus.
    #[tokio::test(start_paused = true)]
    async fn total_deadline_bounds_wait() {
        let calls: Arc<Mutex<Vec<Instant>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let started = Instant::now();
        let result: Result<(), MatrixError> = poll_until_done(30, 5, move || {
            let recorded = Arc::clone(&recorded);
            async move {
                recorded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(Instant::now());
                PollOutcome::Pending
            }
        })
        .await;
        let elapsed = started.elapsed();

        assert!(
            matches!(result, Err(MatrixError::Login(_))),
            "attendu Err(Login), obtenu : {result:?}"
        );
        assert!(
            calls.lock().unwrap_or_else(PoisonError::into_inner).len() >= 2,
            "la boucle doit avoir interrogé plusieurs fois"
        );
        assert!(
            elapsed <= Duration::from_secs(30),
            "attente simulée au-delà de expires_in : {elapsed:?}"
        );
    }

    // Scenario: la découverte retombe sur le chemin instable
    #[tokio::test(start_paused = true)]
    async fn discovery_falls_back_to_unstable_path() {
        let mut setup = Setup::ok(vec![success()]);
        setup.v1_404 = true;
        let fake = Fake::start(setup).await;
        let result = run(&fake, None, &new_prompts()).await;
        assert!(result.is_ok(), "obtenu : {result:?}");
        assert_eq!(lock(&fake.state).discovery_hits, vec!["v1", "unstable"]);
    }

    // Scenario: un serveur sans device code est refusé explicitement
    #[tokio::test(start_paused = true)]
    async fn server_without_device_code_is_refused() {
        let mut setup = Setup::ok(Vec::new());
        setup.device = false;
        let fake = Fake::start(setup).await;
        let result = run(&fake, None, &new_prompts()).await;
        match result {
            Err(MatrixError::Login(message)) => {
                assert!(message.contains("device code"), "message : {message}");
            }
            other => panic!("attendu Err(Login), obtenu : {other:?}"),
        }
        assert_eq!(lock(&fake.state).token_calls.len(), 0);
    }

    // Scenario: un client_id existant évite l'enregistrement
    #[tokio::test(start_paused = true)]
    async fn existing_client_id_skips_registration() {
        let mut setup = Setup::ok(vec![success()]);
        setup.registration = false;
        let fake = Fake::start(setup).await;
        let result = run(&fake, Some("abc"), &new_prompts()).await;
        assert!(result.is_ok(), "obtenu : {result:?}");

        let mas = lock(&fake.state);
        assert_eq!(mas.registrations, 0, "aucun enregistrement attendu");
        assert_eq!(mas.device_client_ids, vec!["abc".to_owned()]);
    }

    /// Tampon partagé du subscriber de capture.
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // Scenario: aucun secret n'est journalisé
    #[tokio::test(start_paused = true)]
    async fn no_secret_is_logged() {
        let fake = Fake::start(Setup::ok(vec![pending(), success()])).await;
        let capture = Capture::default();
        let writer = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let guard = crate::test_trace::set_default(subscriber);

        let result = run(&fake, None, &new_prompts()).await;
        drop(guard);
        assert!(result.is_ok(), "obtenu : {result:?}");

        let logs =
            String::from_utf8_lossy(&capture.0.lock().unwrap_or_else(PoisonError::into_inner)).into_owned();
        for secret in [DEVICE_CODE, USER_CODE, ACCESS, REFRESH] {
            assert!(!logs.contains(secret), "secret journalisé : {secret}\n{logs}");
        }
    }

    // Scenario: le Debug de l'invite device code ne rend ni le code ni l'URL complète (audit-3d)
    #[test]
    fn prompt_debug_redacts_code_and_complete_uri() {
        let prompt = DeviceCodePrompt {
            verification_uri: "https://mas.example/link".to_owned(),
            verification_uri_complete: Some("https://mas.example/link?code=WXYZ-9876".to_owned()),
            user_code: "WXYZ-9876".to_owned(),
            expires_in_secs: 1200,
        };
        let rendered = format!("{prompt:?}");

        assert!(
            rendered.contains("verification_uri") && rendered.contains("https://mas.example/link"),
            "verification_uri (l'URL sans code) doit être rendu : {rendered}"
        );
        assert!(
            rendered.contains("<redacted>"),
            "les champs sensibles doivent être rendus <redacted> : {rendered}"
        );
        assert!(
            !rendered.contains("WXYZ-9876"),
            "le user_code ne doit pas être rendu : {rendered}"
        );
        assert!(
            !rendered.contains("code="),
            "l'URL complète ne doit pas être rendue : {rendered}"
        );
    }

    // Garde hors scénario : la résilience (amendement 2026-10-18) — un échec passager est retenté.
    #[tokio::test(start_paused = true)]
    async fn with_retry_retries_transient_errors_then_succeeds() {
        let calls = Arc::new(Mutex::new(0_u32));
        let counter = Arc::clone(&calls);
        let started = Instant::now();
        let result = with_retry(|| {
            let counter = Arc::clone(&counter);
            async move {
                let mut n = counter.lock().unwrap_or_else(PoisonError::into_inner);
                *n += 1;
                if *n < 3 { Err(transport()) } else { Ok(7_u8) }
            }
        })
        .await;
        assert!(matches!(result, Ok(7)), "obtenu : {result:?}");
        assert_eq!(*calls.lock().unwrap_or_else(PoisonError::into_inner), 3);
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(3),
            "1 s puis 2 s d'attente"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_never_retries_a_non_retryable_error() {
        let calls = Arc::new(Mutex::new(0_u32));
        let counter = Arc::clone(&calls);
        let result: Result<(), MatrixError> = with_retry(|| {
            let counter = Arc::clone(&counter);
            async move {
                *counter.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                Err(MatrixError::Login("HTTP 403".into()))
            }
        })
        .await;
        assert!(
            matches!(result, Err(MatrixError::Login(_))),
            "obtenu : {result:?}"
        );
        assert_eq!(*calls.lock().unwrap_or_else(PoisonError::into_inner), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_gives_up_after_three_attempts() {
        let calls = Arc::new(Mutex::new(0_u32));
        let counter = Arc::clone(&calls);
        let result: Result<(), MatrixError> = with_retry(|| {
            let counter = Arc::clone(&counter);
            async move {
                *counter.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                Err(transport())
            }
        })
        .await;
        assert!(
            matches!(result, Err(MatrixError::Network { retryable: true, .. })),
            "obtenu : {result:?}"
        );
        assert_eq!(*calls.lock().unwrap_or_else(PoisonError::into_inner), 3);
    }

    // Garde hors scénario : un `whoami` en échec passager après l'approbation ne perd pas les jetons.
    #[tokio::test(start_paused = true)]
    async fn whoami_failing_once_does_not_lose_the_tokens() {
        let mut setup = Setup::ok(vec![success()]);
        setup.whoami_failures = 1;
        let fake = Fake::start(setup).await;
        let prompts = new_prompts();
        let tokens = run(&fake, None, &prompts).await;
        assert!(
            tokens.is_ok(),
            "le login doit survivre à un whoami passager : {tokens:?}"
        );
        assert_eq!(lock(&fake.state).whoami_calls, 2, "un échec puis un succès");
    }

    /// `AuthMetadata` minimale pour les tests purs de `validate_metadata` (audit-4).
    fn meta_with(issuer: &str, token: &str) -> AuthMetadata {
        AuthMetadata {
            issuer: issuer.to_owned(),
            token: token.to_owned(),
            device_authorization: None,
            registration: None,
        }
    }

    /// Le refus fixe de l'audit-4 : `MatrixError::Login` portant exactement le message.
    fn assert_refused_metadata(result: Result<(), MatrixError>) {
        match result {
            Err(MatrixError::Login(message)) => {
                assert_eq!(
                    message, "métadonnées de découverte refusées",
                    "message de refus fixe"
                );
            }
            other => panic!("attendu Err(Login), obtenu : {other:?}"),
        }
    }

    // Scenario: un issuer absent ou invalide est refusé (audit-4)
    #[test]
    fn missing_or_invalid_issuer_is_refused() {
        let homeserver = reqwest::Url::parse("https://matrix.example").expect("URL de test");

        // Issuer absent : JSON sans le champ, désérialisé puis refusé.
        let without_issuer: AuthMetadata = from_value(json!({
            "token_endpoint": "https://mas.example/oauth2/token",
            "device_authorization_endpoint": "https://mas.example/oauth2/device",
            "registration_endpoint": "https://mas.example/oauth2/registration",
        }))
        .expect("des métadonnées sans issuer doivent se désérialiser");
        assert_refused_metadata(validate_metadata(&homeserver, &without_issuer));

        // Issuer invalide.
        let invalid = meta_with("pas une url", "https://mas.example/oauth2/token");
        assert_refused_metadata(validate_metadata(&homeserver, &invalid));
    }

    // Scenario: un endpoint d'une autre origine que l'issuer est refusé (audit-4)
    #[test]
    fn endpoint_from_another_origin_than_issuer_is_refused() {
        let homeserver = reqwest::Url::parse("https://matrix.example").expect("URL de test");

        let evil = meta_with("https://mas.example", "https://evil.example/token");
        assert_refused_metadata(validate_metadata(&homeserver, &evil));

        let good = meta_with("https://mas.example", "https://mas.example/oauth2/token");
        assert!(
            validate_metadata(&homeserver, &good).is_ok(),
            "un endpoint à l'origine de l'issuer doit être accepté"
        );
    }

    // Scenario: https est exigé sauf pour un homeserver http (audit-4)
    #[test]
    fn https_is_required_unless_homeserver_is_http() {
        let public = reqwest::Url::parse("https://matrix.example").expect("URL de test");
        let local = reqwest::Url::parse("http://127.0.0.1:8008").expect("URL de test");

        // Issuer http sur un homeserver public : refusé.
        let mut http_issuer = meta_with("http://mas.example", "http://mas.example/oauth2/token");
        http_issuer.device_authorization = Some("http://mas.example/oauth2/device".to_owned());
        http_issuer.registration = Some("http://mas.example/oauth2/registration".to_owned());
        assert_refused_metadata(validate_metadata(&public, &http_issuer));

        // Issuer http sur un homeserver http de bouclage : accepté.
        let mut loopback = meta_with("http://127.0.0.1:8080", "http://127.0.0.1:8080/oauth2/token");
        loopback.device_authorization = Some("http://127.0.0.1:8080/oauth2/device".to_owned());
        loopback.registration = Some("http://127.0.0.1:8080/oauth2/registration".to_owned());
        assert!(
            validate_metadata(&local, &loopback).is_ok(),
            "un issuer http sur un homeserver http doit être accepté"
        );
    }

    // Scenario: un homeserver public ne peut pas annoncer un issuer interne (audit-4)
    #[test]
    fn public_homeserver_cannot_announce_internal_issuer() {
        let public = reqwest::Url::parse("https://matrix.example").expect("URL de test");
        let local = reqwest::Url::parse("http://127.0.0.1:8008").expect("URL de test");

        for issuer in [
            "https://10.0.0.5",
            "https://localhost",
            "https://[::1]",
            "https://169.254.169.254",
        ] {
            let mut meta = meta_with(issuer, &format!("{issuer}/oauth2/token"));
            meta.device_authorization = Some(format!("{issuer}/oauth2/device"));
            meta.registration = Some(format!("{issuer}/oauth2/registration"));
            assert_refused_metadata(validate_metadata(&public, &meta));
        }

        // Issuer interne sur un homeserver interne : accepté.
        let mut loopback = meta_with("http://127.0.0.1:8080", "http://127.0.0.1:8080/oauth2/token");
        loopback.device_authorization = Some("http://127.0.0.1:8080/oauth2/device".to_owned());
        loopback.registration = Some("http://127.0.0.1:8080/oauth2/registration".to_owned());
        assert!(
            validate_metadata(&local, &loopback).is_ok(),
            "un issuer interne sur un homeserver interne doit être accepté"
        );
    }

    /// Serveur d'arrivée du Scenario « aucune requête ne part vers un endpoint refusé »
    /// (audit-4) : compte toute requête qui lui parvient.
    struct Trap {
        base: String,
        hits: Arc<AtomicUsize>,
    }

    impl Trap {
        async fn start() -> Self {
            let hits = Arc::new(AtomicUsize::new(0));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("liaison du serveur piège");
            let addr = listener.local_addr().expect("adresse du serveur piège");
            let app = Router::new().fallback(trap_hit).with_state(Arc::clone(&hits));
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                base: format!("http://{addr}"),
                hits,
            }
        }
    }

    async fn trap_hit(State(hits): State<Arc<AtomicUsize>>) -> StatusCode {
        hits.fetch_add(1, Ordering::SeqCst);
        StatusCode::INTERNAL_SERVER_ERROR
    }

    // Scenario: aucune requête ne part vers un endpoint refusé (audit-4)
    #[tokio::test(start_paused = true)]
    async fn no_request_goes_to_a_refused_endpoint() {
        let trap = Trap::start().await;
        let mut setup = Setup::ok(vec![success()]);
        setup.device_endpoint_override = Some(format!("{}/oauth2/device", trap.base));
        let fake = Fake::start(setup).await;
        let result = run(&fake, None, &new_prompts()).await;
        match result {
            Err(MatrixError::Login(message)) => {
                assert_eq!(message, "métadonnées de découverte refusées", "refus fixe");
            }
            other => panic!("attendu Err(Login), obtenu : {other:?}"),
        }
        assert_eq!(
            trap.hits.load(Ordering::SeqCst),
            0,
            "aucune requête ne doit être partie vers l'endpoint d'une autre origine"
        );
    }

    // Scenario: une réponse Matrix de 1 Mio est refusée avec un message fixe (audit-5c)
    #[tokio::test(start_paused = true)]
    async fn one_mib_matrix_response_is_refused_with_a_fixed_message() {
        // Découverte : corps de 1 Mio → refus fixe `Login("réponse trop volumineuse")`.
        let mut setup = Setup::ok(vec![(200, json!({"error": "x".repeat(1024 * 1024)}))]);
        setup.discovery_pad_bytes = 1024 * 1024;
        let fake = Fake::start(setup).await;
        let result = run(&fake, None, &new_prompts()).await;
        match result {
            Err(MatrixError::Login(message)) => {
                assert_eq!(message, "réponse trop volumineuse", "message fixe");
            }
            other => panic!("attendu Err(Login), obtenu : {other:?}"),
        }

        // Interrogation du jeton : la même taille rend une erreur `Network` retryable
        // (le serveur peut se corriger). Affirmée sur `poll_token_response`, fonction
        // interne au transport — précédents de la spec : les Scenario de temps portent
        // sur la boucle seule. Dans le flux complet, l'erreur transitoire serait
        // réessayée jusqu'à `expires_in`.
        let endpoint = format!("{}/oauth2/token", fake.base);
        let outcome = poll_token_response(&reqwest::Client::new(), &endpoint, "client", DEVICE_CODE).await;
        assert!(
            matches!(outcome, Err(MatrixError::Network { retryable: true, .. })),
            "une interrogation au corps trop volumineux doit rendre une erreur Network retryable"
        );
    }

    // Scenario: une adresse IPv6 mappée IPv4 interne est refusée (audit-4b)
    #[test]
    fn ipv4_mapped_ipv6_internal_is_refused() {
        let public = reqwest::Url::parse("https://matrix.example").expect("URL de test");

        // Bouclage, privé (RFC 1918) et lien-local, chacun mappé IPv4 : refusés.
        for issuer in [
            "https://[::ffff:127.0.0.1]",
            "https://[::ffff:10.0.0.5]",
            "https://[::ffff:169.254.169.254]",
        ] {
            let mut meta = meta_with(issuer, &format!("{issuer}/oauth2/token"));
            meta.device_authorization = Some(format!("{issuer}/oauth2/device"));
            meta.registration = Some(format!("{issuer}/oauth2/registration"));
            assert_refused_metadata(validate_metadata(&public, &meta));
        }

        // Une adresse mappée IPv4 publique est acceptée.
        let mapped_public = "https://[::ffff:93.184.216.34]";
        let mut meta = meta_with(mapped_public, &format!("{mapped_public}/oauth2/token"));
        meta.device_authorization = Some(format!("{mapped_public}/oauth2/device"));
        meta.registration = Some(format!("{mapped_public}/oauth2/registration"));
        assert!(
            validate_metadata(&public, &meta).is_ok(),
            "un issuer à une adresse mappée IPv4 publique doit être accepté"
        );
    }
}
