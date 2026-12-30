use std::sync::atomic::{AtomicBool, Ordering};

use openidconnect::{
    AuthorizationCode, ClaimsVerificationError, ClientId, ClientSecret, CsrfToken, EndpointMaybeSet,
    EndpointNotSet, EndpointSet, HttpRequest, HttpResponse, IssuerUrl, Nonce, OAuth2TokenResponse,
    PkceCodeChallenge, PkceCodeVerifier, RedirectUrl, RefreshToken, RequestTokenError, Scope,
    SignatureVerificationError, TokenResponse,
    core::{CoreAuthenticationFlow, CoreClient, CoreIdToken, CoreProviderMetadata},
};

use crate::auth::config::OidcConfig;
use crate::auth::error::AuthError;
use crate::http_body::{BodyError, read_capped};

type BuiltCoreClient = CoreClient<
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointMaybeSet,
    EndpointMaybeSet,
>;

/// Identité extraite d'un `id_token` OIDC vérifié — c'est ce qui finit dans le cookie de session
/// (cf. `auth::cookie`). Ne porte pas les groupes : ceux-ci sont éphémères, consommés une seule
/// fois par `sync_group_memberships` au login (cf. `OidcLoginResult`), jamais persistés ici.
#[derive(Clone)]
pub struct OidcIdentity {
    /// `id_token` `JWT` brut — signature et nonce vérifiés en amont par `exchange_code` ; c'est
    /// lui que le cookie de session scelle et relit tel quel.
    pub id_token: String,
    /// Claim `sub` — identifiant stable, ce que `users::resolve_user` utilise pour lier/créer un
    /// `User`.
    pub subject: String,
    /// Claim `email` — pas garanti par tous les fournisseurs/scopes, donc optionnel.
    pub email: Option<String>,
    /// Claim standard `preferred_username` — identifiant nommé garanti unique par le
    /// fournisseur, optionnel comme `email` (cf. `oidc.sdd`, ajout du 2026-09-27).
    pub preferred_username: Option<String>,
}

/// `Debug` manuel (audit-3a, amendement 2026-12-21, `CON-1` du DSD `auth` prévaut) : `id_token`
/// est rendu `<redacted>` — jamais le `JWT`, ni un préfixe, ni sa longueur ; `subject`, `email`
/// et `preferred_username` restent rendus. `OidcLoginResult` a lui aussi son `Debug` manuel
/// (tâche 0.13.0) : son champ `refresh_token` y est rendu `<redacted>`, jamais le jeton.
impl std::fmt::Debug for OidcIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcIdentity")
            .field("id_token", &"<redacted>")
            .field("subject", &self.subject)
            .field("email", &self.email)
            .field("preferred_username", &self.preferred_username)
            .finish()
    }
}

/// Résultat complet d'un échange de code réussi. `groups` (claim `groups`, spécifique à
/// Authentik — pas un claim OIDC standard) pilote la synchronisation des appartenances de groupe
/// en base (cf. feature 3, `users::sync_group_memberships`) ; il n'est jamais persisté tel quel.
/// `Clone` (arbitrage 2026-09-27) : requis par le mode configurable de `MockOidcClient`, qui
/// rend verbatim une copie du résultat fourni à la construction. `Debug` manuel (tâche 0.13.0) :
/// `refresh_token` y est rendu `<redacted>`, jamais le jeton — même rédaction que
/// [`OidcIdentity`] pour son `id_token`.
#[derive(Clone)]
pub struct OidcLoginResult {
    /// L'identité quadruple extraite de l'`id_token` vérifié — ce qui survivra dans le cookie
    /// de session.
    pub identity: OidcIdentity,
    /// Valeurs du claim `groups` (claim spécifique à Authentik, hors standard `OIDC`) —
    /// consommé une seule fois par `users::sync_group_memberships` au login, jamais persisté tel
    /// quel.
    pub groups: Vec<String>,
    /// Jeton de rafraîchissement éventuel rendu par le fournisseur (tâche 0.13.0) — jamais
    /// tracé ni affiché par `Debug`.
    pub refresh_token: Option<String>,
}

/// `Debug` manuel (tâche 0.13.0) : `refresh_token` est rendu `<redacted>` — jamais le jeton, ni
/// un préfixe, ni sa longueur ; `identity` hérite de la rédaction de [`OidcIdentity`] et `groups`
/// restent rendus.
impl std::fmt::Debug for OidcLoginResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcLoginResult")
            .field("identity", &self.identity)
            .field("groups", &self.groups)
            .field("refresh_token", &"<redacted>")
            .finish()
    }
}

/// Abstraction `async` (`Send` + `Sync`) du client du handshake `OIDC` — ce que détiennent
/// `MiryadAuthState` (sous `Arc<dyn OidcClientTrait>`) et les handlers du routeur `auth` ;
/// implémentée en production par `OidcClient`, et par `MockOidcClient` sous `cfg(test)`.
#[async_trait::async_trait]
pub trait OidcClientTrait: Send + Sync {
    /// URL d'autorisation à flux code fraîche : `state`, `nonce` et `PkceCodeVerifier` sont
    /// générés au même appel (`PkceCodeChallenge::new_random_sha256`, arbitré 2026-09-27),
    /// non persistés ici — l'appelant doit conserver le quatuor pour son propre callback.
    fn authorization_url(&self) -> (openidconnect::url::Url, CsrfToken, Nonce, PkceCodeVerifier);
    /// Échange le `code` d'autorisation contre l'identité : `pkce_verifier` doit être celui
    /// rendu par le même appel à `authorization_url` (`PKCE` `S256` inconditionnel), et
    /// `expected_nonce` le nonce rechargé du pending — la vérification des claims est déléguée
    /// à `openidconnect`.
    ///
    /// # Errors
    ///
    /// `AuthError::Oidc` (`MRD-AUTH-003`) portant en charge utile `MRD-AUTH-009` (requête
    /// d'échange impossible à construire ou endpoint en échec/`3xx`), `MRD-AUTH-010` (réponse
    /// sans `id_token`) ou `MRD-AUTH-011` (tout motif de rejet des claims confondu — seule la
    /// cause « clé/JWKS manquante » arme en outre le signal `jwks_rotation_needed`).
    async fn exchange_code(
        &self,
        code: &str,
        expected_nonce: &Nonce,
        pkce_verifier: &PkceCodeVerifier,
    ) -> Result<OidcLoginResult, AuthError>;
    /// Valide un JWT reçu en `Authorization: Bearer` (amendement 2026-10-19) : signature contre
    /// le JWKS du snapshot de discovery, `iss` égal à l'issuer découvert, `aud` contenant le
    /// `client_id`, `exp` vérifié (`iat` non contraint par la bibliothèque). Synchrone : aucune E/S, aucun nonce.
    ///
    /// # Errors
    ///
    /// `AuthError::BearerExpired` (`MRD-AUTH-020`) si le JWT est valide par ailleurs mais échu ;
    /// `AuthError::InvalidBearer` (`MRD-AUTH-019`) pour tout autre rejet (chaîne non parsable,
    /// signature, `iss`, `aud`, autre claim). Le JWT n'entre jamais dans l'erreur.
    fn verify_bearer(&self, jwt: &str) -> Result<OidcIdentity, AuthError>;
    /// Échange un jeton de rafraîchissement contre une identité neuve (tâche 0.13.0) : `expected_subject`
    /// doit égaler le claim `sub` de l'`id_token` rendu — le rafraîchissement ne rend jamais la
    /// session d'un autre sujet.
    ///
    /// Corps par défaut : refus — un implémenteur existant du trait compile sans l'implémenter.
    ///
    /// # Errors
    ///
    /// Le corps par défaut refuse toujours : `AuthError::InvalidSession` (`MRD-AUTH-002`) —
    /// « un client sans capacité de rafraîchissement (corps par défaut du trait) rend la même
    /// erreur » qu'un refus du fournisseur (`oidc.sdd`, `Scenario` « rafraîchissement refusé »).
    async fn refresh(&self, _token: &str, _expected_subject: &str) -> Result<OidcLoginResult, AuthError> {
        Err(AuthError::InvalidSession)
    }
}

/// Client `OIDC` de production, bâti sur `CoreClient` d'`openidconnect` après discovery —
/// implémente `OidcClientTrait`. Seul constructeur : `OidcClient::new(&OidcConfig)`, faillible
/// sous les codes internes `MRD-AUTH-004` à `MRD-AUTH-008` (ordre figé : parse de l'issuer,
/// PEM de `ca_cert`, client `HTTP`, discovery, parse du redirect). Porte aussi le signal de
/// rotation `JWKS` lu par `jwks_rotation_needed` (pas de re-fetch automatique).
pub struct OidcClient {
    inner: BuiltCoreClient,
    http_client: reqwest::Client,
    scopes: Vec<String>,
    /// Signal de rotation JWKS (arbitré 2026-09-27) : armé par `exchange_code` lorsque la
    /// vérification de l'`id_token` échoue pour la cause précise « clé/`kid` introuvable »
    /// (`ClaimsVerificationError::SignatureVerification(NoMatchingKey)` de la librairie, pas
    /// une correspondance de texte). Pas de re-fetch automatique : l'app câble la lecture de
    /// ce signal dans son readiness, Kubernetes redémarre le pod, un `OidcClient` neuf refait
    /// la discovery avec un JWKS frais (cf. `oidc.sdd` `Must`).
    jwks_rotation_needed: AtomicBool,
}

/// Validation de `ca_cert` AVANT toute construction du client HTTP (`oidc.sdd`, ordre figé
/// `004` → `007`/`008` → `005` → `006`) : le contenu doit porter au moins un bloc PEM
/// `CERTIFICATE` décodable, itéré via `rustls_pki_types::pem::PemObject` (la porte
/// `reqwest::Certificate::from_pem` reste ensuite la source du `007` pour un PEM structurellement
/// valide mais refusé par rustls). Aucun chemin fichier, aucune variable d'environnement.
fn validate_ca_cert_pem(ca_pem: &str) -> Result<(), AuthError> {
    use rustls_pki_types::pem::PemObject as _;

    let mut first_error: Option<String> = None;
    for item in rustls_pki_types::CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        match item {
            // Un seul bloc CERTIFICATE décodable suffit (le champ est additif, cf. `Must`).
            Ok(_certificate) => return Ok(()),
            Err(e) => {
                if first_error.is_none() {
                    first_error = Some(e.to_string());
                }
            }
        }
    }
    Err(AuthError::Oidc(format!(
        "MRD-AUTH-007: invalid OIDC CA cert: {}",
        first_error.unwrap_or_else(|| "no decodable PEM CERTIFICATE block".to_string())
    )))
}

fn build_http_client(config: &OidcConfig) -> Result<reqwest::Client, AuthError> {
    if let Some(ref ca_pem) = config.ca_cert {
        validate_ca_cert_pem(ca_pem)?;
    }

    // Timeouts bornés depuis `OidcConfig` (arbitré 2026-09-27, `config.sdd` `Must`) : plus
    // jamais d'attente réseau non bornée ; `Policy::none` laisse les `3xx` remonter tels quels.
    // #153 (2026-12-24, `oidc.sdd` `Must`) : aucune connexion inactive conservée — les appels
    // OIDC sont rares, et une connexion fermée par un intermédiaire entre deux appels ne doit
    // plus jamais être réutilisée (le pool par défaut, `usize::MAX`, la réutiliserait).
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(config.connect_timeout)
        .timeout(config.timeout)
        .pool_max_idle_per_host(0);

    if let Some(ref ca_pem) = config.ca_cert {
        let cert = reqwest::Certificate::from_pem(ca_pem.as_bytes())
            .map_err(|e| AuthError::Oidc(format!("MRD-AUTH-007: invalid OIDC CA cert: {e}")))?;
        builder = builder.add_root_certificate(cert);
    }

    builder
        .build()
        .map_err(|e| AuthError::Oidc(format!("MRD-AUTH-008: failed to build OIDC HTTP client: {e}")))
}

/// Plafond de lecture du corps des réponses `HTTP` lues par l'adaptateur de transport
/// (document de découverte, JWKS, réponse de jeton) — amendement audit 2026-12-18, constat 5
/// (arbitré 2026-12-21, `oidc.sdd`) : 1 Mio. Un corps trop gros ou une lecture en échec rend
/// l'erreur de transport existante de l'adaptateur, aucun contenu du corps dans le message.
pub(crate) const OIDC_MAX_BODY_BYTES: usize = 1_048_576;

/// Délai avant la reprise unique d'une requête OIDC dont la connexion n'a pas pu s'établir
/// (#153, 2026-12-24, `oidc.sdd`). `std::thread::sleep` et non `tokio::time::sleep` : `tokio` est
/// une dépendance **optionnelle** de `Cargo.toml` (activée par `workflow`/`matrix`/`lymaille`/
/// `feeds` seulement), absente du `Depends on` de `oidc.sdd`, et ce fichier doit compiler
/// inconditionnellement (`--no-default-features`). Le fil du runtime est bloqué 200 ms — acceptable
/// car la reprise ne se déclenche que sur un échec de connexion, rare par construction.
const CONNECT_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(200);

/// Chaîne complète des causes d'une erreur (#153, 2026-12-24, `oidc.sdd`) : le `Display` de
/// l'erreur puis celui de chaque `Error::source`, séparés par «  :  ». Réservée à la trace d'un
/// échec d'échange — la charge utile de l'erreur, elle, reste inchangée. N'emporte que des messages
/// d'erreur amont : ni code, ni vérificateur, ni jeton, ni secret.
fn error_cause_chain(err: &dyn std::error::Error) -> String {
    let mut chain = err.to_string();
    let mut source = err.source();
    while let Some(current) = source {
        chain.push_str(" : ");
        chain.push_str(&current.to_string());
        source = current.source();
    }
    chain
}

async fn send_http_request(
    client: &reqwest::Client,
    request: HttpRequest,
) -> Result<HttpResponse, BodyError> {
    let (parts, body) = request.into_parts();
    let method =
        reqwest::Method::from_bytes(parts.method.as_str().as_bytes()).unwrap_or(reqwest::Method::GET);
    let uri = parts.uri.to_string();
    let header_map = parts.headers.clone();

    // #153 (2026-12-24, `oidc.sdd`) : une requête dont la connexion n'a pas pu s'établir
    // (`reqwest::Error::is_connect` — la requête n'est jamais partie) est retentée UNE fois après
    // `CONNECT_RETRY_DELAY`. Aucune autre erreur n'est retentée : une réponse reçue (même une 4xx)
    // ou une connexion établie puis coupée prouvent que la requête a pu atteindre le fournisseur,
    // et le code d'autorisation de l'échange est à usage unique.
    let mut retried = false;
    let response = loop {
        let mut builder = client.request(method.clone(), uri.clone());
        for (name, value) in &header_map {
            builder = builder.header(name, value);
        }
        match builder.body(body.clone()).send().await {
            Ok(response) => break response,
            Err(error) if error.is_connect() && !retried => {
                retried = true;
                std::thread::sleep(CONNECT_RETRY_DELAY);
            }
            Err(error) => return Err(error.into()),
        }
    };

    let status = response.status();
    let headers = response.headers().clone();
    // Lecture bornée (audit-5a) : remplace `response.bytes()` — un corps trop gros ou une
    // lecture en échec rend `BodyError`, absorbé par le chemin de transport existant de
    // l'adaptateur (`005` pour la découverte et le JWKS, `009` pour l'échange) ; aucun
    // nouveau code `MRD-*`, aucun contenu du corps dans le message.
    let body = read_capped(response, OIDC_MAX_BODY_BYTES).await?;
    // Construction infaillible d'une `HttpResponse` depuis un statut et des en-têtes déjà validés
    // par `reqwest` : `Response::new` puis mutateurs directs, plus d'`expect` sur un `Result`
    // (purge `expect_used` de `tooling.sdd`, cf. `oidc.sdd` — le seul arrêt par panic du fichier
    // est retiré, aucun n'est ajouté).
    let mut http_response = HttpResponse::new(body);
    *http_response.status_mut() = status;
    http_response.headers_mut().extend(headers);
    Ok(http_response)
}

/// Extrait le claim `groups` du payload d'un JWT déjà vérifié (signature/expiration validées en
/// amont par `openidconnect`) — même technique que `cookie::extract_exp_claim` : on décode le
/// payload base64 nous-mêmes plutôt que de reconfigurer `CoreClient` avec des `AdditionalClaims`
/// génériques pour un seul champ non-standard. Absent ou malformé → liste vide, pas une erreur
/// (tous les fournisseurs/apps ne portent pas ce claim).
fn extract_groups_claim(jwt: &str) -> Vec<String> {
    use base64::Engine;

    let parts: Vec<&str> = jwt.split('.').collect();
    // Garde « JWT tri-segment » (`oidc.sdd`, scenario « JWT hors trois segments, liste vide ») :
    // toute autre longueur rend la liste vide ; le motif remplace la garde `len != 3` suivie de
    // l'indexation `parts[1]` (purge `indexing_slicing` de `tooling.sdd`).
    let [_, payload_segment, _] = parts.as_slice() else {
        return Vec::new();
    };
    let Ok(payload_json) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(*payload_segment) else {
        return Vec::new();
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&payload_json) else {
        return Vec::new();
    };
    let Some(groups) = value.get("groups").and_then(|g| g.as_array()) else {
        return Vec::new();
    };
    groups
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

impl OidcClient {
    /// Construit le client depuis `OidcConfig` dans l'ordre figé par `oidc.sdd` : parse de
    /// l'issuer, construction du client HTTP (CA validée), discovery du provider, puis parse du
    /// callback.
    ///
    /// # Errors
    ///
    /// [`AuthError::Oidc`] dont la charge utile porte `MRD-AUTH-004` (issuer non parsable),
    /// `MRD-AUTH-007`/`MRD-AUTH-008` (CA PEM invalide, client HTTP impossible), `MRD-AUTH-005`
    /// (discovery ou JWKS injoignable) ou `MRD-AUTH-006` (callback non parsable).
    pub async fn new(config: &OidcConfig) -> Result<Self, AuthError> {
        let issuer_url = IssuerUrl::new(config.issuer_url.clone())
            .map_err(|e| AuthError::Oidc(format!("MRD-AUTH-004: invalid OIDC issuer URL: {e:?}")))?;

        let http_client = build_http_client(config)?;

        let provider_metadata = {
            let client = http_client.clone();
            CoreProviderMetadata::discover_async(issuer_url, &move |req: HttpRequest| {
                let client = client.clone();
                async move { send_http_request(&client, req).await }
            })
            .await
            .map_err(|e| AuthError::Oidc(format!("MRD-AUTH-005: OIDC discovery failed: {e:?}")))?
        };

        let redirect_url = RedirectUrl::new(config.redirect_url.clone())
            .map_err(|e| AuthError::Oidc(format!("MRD-AUTH-006: invalid OIDC redirect URL: {e:?}")))?;

        let client = CoreClient::from_provider_metadata(
            provider_metadata,
            ClientId::new(config.client_id.clone()),
            // `Some(secret)` → authentification `Basic` à l'échange comme avant ; `None` = client
            // public, l'authentification `Basic` est omise et la possession du code repose sur
            // PKCE `S256` seul (arbitré 2026-09-27, config.sdd `Must`).
            config
                .client_secret
                .as_ref()
                .map(|secret| ClientSecret::new(secret.clone())),
        )
        .set_redirect_uri(redirect_url);

        Ok(Self {
            inner: client,
            http_client,
            scopes: config.scopes.clone(),
            jwks_rotation_needed: AtomicBool::new(false),
        })
    }

    /// Lecture du signal de rotation JWKS (arbitré le 2026-09-27) : `true` dès
    /// qu'une vérification d'`id_token` a échoué parce qu'aucune clé du JWKS (snapshot de la
    /// discovery) ne correspond au `kid`/à l'algorithme du token — la seule cause qui justifie
    /// un renouvellement du JWKS par redémarrage. Les autres rejets `MRD-AUTH-011` (expiration,
    /// audience, issuer, nonce, signature) ne l'arment jamais. Une fois armé, le signal reste
    /// armé ; c'est à l'application de le câbler dans son readiness HTTP (hors périmètre).
    #[must_use]
    pub fn jwks_rotation_needed(&self) -> bool {
        self.jwks_rotation_needed.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl OidcClientTrait for OidcClient {
    fn authorization_url(&self) -> (openidconnect::url::Url, CsrfToken, Nonce, PkceCodeVerifier) {
        // PKCE `S256` inconditionnel (arbitré 2026-09-27) : la paire (challenge, verifier) naît
        // au même appel que le CSRF et le nonce ; le verifier n'est pas persisté ici, l'appelant
        // le conserve comme le nonce pour le callback qui continuera cet appel.
        let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
        let mut auth_request = self.inner.authorize_url(
            CoreAuthenticationFlow::AuthorizationCode,
            CsrfToken::new_random,
            Nonce::new_random,
        );
        for scope in &self.scopes {
            if scope != "openid" {
                auth_request = auth_request.add_scope(Scope::new(scope.clone()));
            }
        }
        auth_request = auth_request.set_pkce_challenge(pkce_challenge);
        let (url, csrf_token, nonce) = auth_request.url();
        (url, csrf_token, nonce, pkce_verifier)
    }

    async fn exchange_code(
        &self,
        code: &str,
        expected_nonce: &Nonce,
        pkce_verifier: &PkceCodeVerifier,
    ) -> Result<OidcLoginResult, AuthError> {
        let client = self.http_client.clone();
        let exchange_fn = move |req: HttpRequest| {
            let client = client.clone();
            async move { send_http_request(&client, req).await }
        };

        let token_response = self
            .inner
            .exchange_code(AuthorizationCode::new(code.to_string()))
            .map_err(|e| {
                tracing::error!("MRD-AUTH-009: OIDC code exchange config error: {e}");
                AuthError::Oidc(format!("MRD-AUTH-009: OIDC code exchange config error: {e}"))
            })?
            // `PkceCodeVerifier` n'est pas `Clone` chez oauth2 5.0.0 (vérifié source vendue) :
            // reconstruction par `secret()`, même valeur sur le fil.
            .set_pkce_verifier(PkceCodeVerifier::new(pkce_verifier.secret().clone()))
            .request_async(&exchange_fn)
            .await
            .map_err(|e| {
                // #153 (2026-12-24, `oidc.sdd`) : la trace porte la chaîne complète des causes
                // (chaque `Error::source`, séparées par «  :  ») ; la charge utile `{e}` reste
                // inchangée — la cause système demeure côté trace et ne fuit pas dans l'erreur.
                tracing::error!(
                    "MRD-AUTH-009: OIDC code exchange failed: {}",
                    error_cause_chain(&e)
                );
                AuthError::Oidc(format!("MRD-AUTH-009: OIDC code exchange failed: {e}"))
            })?;

        let id_token = token_response
            .id_token()
            .ok_or_else(|| AuthError::Oidc("MRD-AUTH-010: no id_token in response".to_string()))?;

        let id_token_claims = id_token
            .claims(&self.inner.id_token_verifier(), expected_nonce)
            .map_err(|e| {
                // Signal de rotation JWKS : variant précis « clé introuvable » de la librairie
                // (vérifié dans la source vendue openidconnect-4.0.1, `verification::signing_key`),
                // jamais une correspondance de texte (arbitré 2026-09-27).
                if matches!(
                    &e,
                    ClaimsVerificationError::SignatureVerification(SignatureVerificationError::NoMatchingKey)
                ) {
                    self.jwks_rotation_needed.store(true, Ordering::Relaxed);
                }
                AuthError::Oidc(format!("MRD-AUTH-011: token verification failed: {e}"))
            })?;

        let subject = id_token_claims.subject().to_string();
        let email = id_token_claims.email().map(|e| e.to_string());
        let preferred_username = id_token_claims.preferred_username().map(|u| u.to_string());
        let id_token_string = id_token.to_string();
        let groups = extract_groups_claim(&id_token_string);
        // Tâche 0.13.0 : le jeton de rafraîchissement éventuel du fournisseur est exposé sur le
        // résultat — `mod.rs` ne pose `miryad_refresh` que s'il en rend un (`mod.sdd`, `Scenario`
        // « callback et logout avec rafraîchissement »). Jamais tracé, jamais rendu par `Debug`.
        let refresh_token = token_response.refresh_token().map(|token| token.secret().clone());

        Ok(OidcLoginResult {
            identity: OidcIdentity {
                id_token: id_token_string,
                subject,
                email,
                preferred_username,
            },
            groups,
            refresh_token,
        })
    }

    async fn refresh(&self, token: &str, expected_subject: &str) -> Result<OidcLoginResult, AuthError> {
        let client = self.http_client.clone();
        let exchange_fn = move |req: HttpRequest| {
            let client = client.clone();
            async move { send_http_request(&client, req).await }
        };

        // Tâche 0.13.0 (`oidc.sdd`, `Scenario` « rafraîchir une session ») : même transport que
        // l'échange de code (plafond de lecture, reprise de connexion, `Policy::none`). Le
        // contrat refus/panne est tranché sur la variante amont (`Scenario` « rafraîchissement
        // refusé » / « panne au rafraîchissement ») : une réponse d'erreur OAuth du fournisseur
        // (`RequestTokenError::ServerResponse`, oauth2 5.0.0) est un refus — `InvalidSession`,
        // sans trace ; transport, réponse illisible ou autre (`Request`/`Parse`/`Other`) est une
        // panne — `Oidc` à payload `009`, trace portant la chaîne complète des causes. Le jeton
        // n'entre dans aucune des deux : ni la trace, ni la charge utile ne le portent. La
        // construction de la requête (endpoint absent) reste une panne de configuration — `Oidc`.
        let token_response = self
            .inner
            .exchange_refresh_token(&RefreshToken::new(token.to_string()))
            .map_err(|e| {
                tracing::error!("MRD-AUTH-009: OIDC refresh config error: {e}");
                AuthError::Oidc(format!("MRD-AUTH-009: OIDC refresh config error: {e}"))
            })?
            .request_async(&exchange_fn)
            .await
            .map_err(|e| {
                // Refus du fournisseur : la réponse porte une erreur OAuth parsable — rejet de
                // session, jamais une panne. Aucun jeton dans aucun texte ni aucune trace.
                if let RequestTokenError::ServerResponse(_) = &e {
                    AuthError::InvalidSession
                } else {
                    // Panne : la requête n'a pas abouti à une réponse lisible (connexion fermée,
                    // corps non-OAuth, autre) — #153 : la trace porte la chaîne des causes, la
                    // charge utile `{e}` reste inchangée.
                    tracing::error!("MRD-AUTH-009: OIDC refresh failed: {}", error_cause_chain(&e));
                    AuthError::Oidc(format!("MRD-AUTH-009: OIDC refresh failed: {e}"))
                }
            })?;

        // Réponse réussie sans `id_token` : le fournisseur n'a rien rendu de vérifiable —
        // refus, pas panne (`Scenario` « rafraîchissement refusé »).
        let id_token = token_response.id_token().ok_or(AuthError::InvalidSession)?;

        // Aucun nonce au rafraîchissement (`oidc.sdd`, `Scenario`) : même vérificateur neutre que
        // `verify_bearer` — signature, `iss`, `aud` et `exp` restent vérifiés. Tout rejet de
        // claims est un refus (`InvalidSession`) — sauf la cause précise « clé/JWKS manquante »,
        // qui est une panne (JWKS périmé, `Scenario` « panne au rafraîchissement ») : `Oidc` à
        // payload `011` + armement du signal de rotation. Variante amont, jamais un texte.
        let nonce_neutre = |_: Option<&Nonce>| -> Result<(), String> { Ok(()) };
        let id_token_claims = id_token
            .claims(&self.inner.id_token_verifier(), nonce_neutre)
            .map_err(|e| {
                if matches!(
                    &e,
                    ClaimsVerificationError::SignatureVerification(SignatureVerificationError::NoMatchingKey)
                ) {
                    self.jwks_rotation_needed.store(true, Ordering::Relaxed);
                    AuthError::Oidc(format!("MRD-AUTH-011: token verification failed: {e}"))
                } else {
                    AuthError::InvalidSession
                }
            })?;

        let subject = id_token_claims.subject().to_string();
        if subject != expected_subject {
            // Le rafraîchissement ne rend jamais la session d'un autre sujet (`Scenario`
            // « rafraîchissement refusé ») — rejet de session, pas de panne.
            return Err(AuthError::InvalidSession);
        }

        let email = id_token_claims.email().map(|e| e.to_string());
        let preferred_username = id_token_claims.preferred_username().map(|u| u.to_string());
        let id_token_string = id_token.to_string();
        let groups = extract_groups_claim(&id_token_string);
        // Le jeton neuf si le fournisseur en rend un, l'ancien sinon (`Scenario` « l'ancien si
        // le fournisseur n'en rend pas ») — le cookie de rafraîchissement peut toujours être
        // renouvelé. Jamais tracé, jamais rendu par `Debug`.
        let refresh_token = token_response
            .refresh_token()
            .map_or_else(|| token.to_string(), |issued| issued.secret().clone());

        Ok(OidcLoginResult {
            identity: OidcIdentity {
                id_token: id_token_string,
                subject,
                email,
                preferred_username,
            },
            groups,
            refresh_token: Some(refresh_token),
        })
    }

    fn verify_bearer(&self, jwt: &str) -> Result<OidcIdentity, AuthError> {
        // Nonce neutre : un JWT `Bearer` ne transporte pas de flux de connexion (amendement
        // 2026-10-19). Tout le reste (signature, `iss`, `aud`, `exp`) reste vérifié (`iat` n'est pas contraint par la bibliothèque).
        let nonce_neutre = |_: Option<&Nonce>| -> Result<(), String> { Ok(()) };
        let id_token: CoreIdToken = jwt.parse().map_err(|_| AuthError::InvalidBearer)?;
        let claims = id_token
            .claims(&self.inner.id_token_verifier(), nonce_neutre)
            .map_err(|e| match &e {
                ClaimsVerificationError::Expired(_) => AuthError::BearerExpired,
                ClaimsVerificationError::SignatureVerification(SignatureVerificationError::NoMatchingKey) => {
                    // Même discipline que `exchange_code` : variant précis, jamais un texte.
                    self.jwks_rotation_needed.store(true, Ordering::Relaxed);
                    AuthError::InvalidBearer
                }
                _ => AuthError::InvalidBearer,
            })?;

        Ok(OidcIdentity {
            id_token: jwt.to_string(),
            subject: claims.subject().to_string(),
            email: claims.email().map(|e| e.to_string()),
            preferred_username: claims.preferred_username().map(|u| u.to_string()),
        })
    }
}

/// Contrat de test des appelants (`oidc.sdd`) : URL d'émission statique sans E/S, secrets frais
/// par appel, `exchange_code` volontairement `unimplemented!` (panique nommée = assertion
/// d'absence) par défaut. Mode configurable ajouté le 2026-09-27 : `with_login_result` rend ce
/// résultat verbatim, pour le scenario « callback succès » de `mod.sdd` sans fournisseur réseau.
#[cfg(test)]
#[derive(Debug, Default)]
pub struct MockOidcClient {
    /// `None` = mode panique (défaut) ; `Some` = mode configurable.
    exchange_result: Option<OidcLoginResult>,
    /// Résultat de `verify_bearer` (amendement 2026-10-19) : `None` = panique. Rendu une seule
    /// fois, `AuthError` n'étant pas `Clone` ; un second appel panique comme le mode par défaut.
    bearer_result: std::sync::Mutex<Option<Result<OidcIdentity, AuthError>>>,
    /// Issue de `refresh` (tâche 0.13.0) : `None` = panique. Rendue une seule fois, `AuthError`
    /// n'étant pas `Clone` ; un second appel panique comme le mode par défaut. Nom hors postfixe
    /// `result` des deux champs ci-dessus : `clippy::struct_field_names` (pédantic) l'interdit
    /// quand tous les champs d'une structure partagent le même postfixe.
    refresh_outcome: std::sync::Mutex<Option<Result<OidcLoginResult, AuthError>>>,
}

#[cfg(test)]
impl MockOidcClient {
    /// Mode par défaut : `exchange_code` et `verify_bearer` paniquent (`unimplemented!` nommé).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Mode configurable (arbitré 2026-09-27) : `exchange_code` rend `Ok` d'une copie du
    /// résultat fourni, sans panique.
    #[must_use]
    pub fn with_login_result(result: OidcLoginResult) -> Self {
        Self {
            exchange_result: Some(result),
            ..Self::default()
        }
    }

    /// Mode configurable (amendement 2026-10-19) : `verify_bearer` rend ce résultat verbatim,
    /// une seule fois.
    #[must_use]
    pub fn with_bearer_result(result: Result<OidcIdentity, AuthError>) -> Self {
        Self {
            bearer_result: std::sync::Mutex::new(Some(result)),
            ..Self::default()
        }
    }

    /// Mode configurable (tâche 0.13.0) : `refresh` rend ce résultat verbatim, une seule fois.
    #[must_use]
    pub fn with_refresh_result(result: Result<OidcLoginResult, AuthError>) -> Self {
        Self {
            refresh_outcome: std::sync::Mutex::new(Some(result)),
            ..Self::default()
        }
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl OidcClientTrait for MockOidcClient {
    fn authorization_url(&self) -> (openidconnect::url::Url, CsrfToken, Nonce, PkceCodeVerifier) {
        // Construction locale, sans I/O — sûr à exercer dans les tests du routeur. Le verifier
        // PKCE suit le même patron que CSRF/nonce : chaîne fraîche par appel.
        let url = openidconnect::url::Url::parse("https://issuer.example.com/authorize")
            .expect("static URL is valid");
        let verifier = PkceCodeVerifier::new(CsrfToken::new_random().secret().clone());
        (url, CsrfToken::new_random(), Nonce::new_random(), verifier)
    }

    async fn exchange_code(
        &self,
        _code: &str,
        _expected_nonce: &Nonce,
        _pkce_verifier: &PkceCodeVerifier,
    ) -> Result<OidcLoginResult, AuthError> {
        match &self.exchange_result {
            Some(result) => Ok(result.clone()),
            None => unimplemented!("MockOidcClient::exchange_code"),
        }
    }

    fn verify_bearer(&self, _jwt: &str) -> Result<OidcIdentity, AuthError> {
        let mut configured = self.bearer_result.lock().expect("mutex du mock non empoisonné");
        match configured.take() {
            Some(result) => result,
            None => unimplemented!("MockOidcClient::verify_bearer (aucun résultat configuré, ou déjà rendu)"),
        }
    }

    async fn refresh(&self, _token: &str, _expected_subject: &str) -> Result<OidcLoginResult, AuthError> {
        let mut configured = self.refresh_outcome.lock().expect("mutex du mock non empoisonné");
        match configured.take() {
            Some(result) => result,
            None => unimplemented!("MockOidcClient::refresh (aucun résultat configuré, ou déjà rendu)"),
        }
    }
}

#[cfg(test)]
mod tests;
