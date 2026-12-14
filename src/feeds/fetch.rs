//! Récupération HTTP sous garde réseau (`./fetch.sdd`, DSD `miryad-core/feeds` `FR-5`, `FR-6`,
//! `DEC-2`, `DEC-9`, `AC-5`) : la seule sortie réseau du module — résoudre, juger chaque adresse,
//! épingler la connexion sur les seules adresses jugées, suivre les redirections une par une en
//! les revérifiant, borner la durée et la taille, honorer les validateurs conditionnels.
//! Toute défaillance rend `FeedUnavailable` (`002`) et le journal ne porte qu'une catégorie fixe.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::ACCEPT;
use reqwest::header::CONTENT_LENGTH;
use reqwest::header::ETAG;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use reqwest::header::IF_MODIFIED_SINCE;
use reqwest::header::IF_NONE_MATCH;
use reqwest::header::LAST_MODIFIED;
use reqwest::header::LOCATION;

use crate::feeds::error::FeedsError;
use crate::feeds::policy::FeedsNetPolicy;
use crate::feeds::policy::address_allowed;
use crate::feeds::policy::normalize_url;

/// Résolution des noms d'hôtes (`./fetch.sdd`, `Exposes`) : la garde réseau juge ce que le
/// résolveur rend avant toute connexion ; les tests posent un résolveur factice.
#[async_trait]
pub(crate) trait Resolver: Send + Sync {
    /// Rend les adresses auxquelles `host` joignable sur `port` se résout ; erreur si la
    /// résolution échoue.
    async fn resolve(&self, host: &str, port: u16) -> std::io::Result<Vec<IpAddr>>;
}

/// Le `Resolver` de production : `tokio::net::lookup_host` (`./fetch.sdd`, `Exposes`).
pub(crate) struct SystemResolver;

#[async_trait]
impl Resolver for SystemResolver {
    async fn resolve(&self, host: &str, port: u16) -> std::io::Result<Vec<IpAddr>> {
        let found = tokio::net::lookup_host((host, port)).await?;
        Ok(found.map(|socket| socket.ip()).collect())
    }
}

/// Récupérateur HTTP sous garde (`./fetch.sdd`) : politique + résolveur. `Clone` ; un client
/// HTTP neuf est construit à chaque saut, jamais réutilisé (`Must not`).
#[derive(Clone)]
pub(crate) struct Fetcher {
    policy: FeedsNetPolicy,
    resolver: Arc<dyn Resolver>,
}

/// Validateurs conditionnels (`FR-6`) : `ETag` et `Last-Modified` lus à une récupération et
/// renvoyés à la suivante.
#[derive(Clone, Debug, Default)]
pub(crate) struct Validators {
    /// Valeur de l'en-tête `ETag` (au plus 1024 octets, absente sinon).
    pub(crate) etag: Option<String>,
    /// Valeur de l'en-tête `Last-Modified` (au plus 128 octets, absente sinon).
    pub(crate) last_modified: Option<String>,
}

/// Issue d'une récupération (`./fetch.sdd`, `Exposes`).
#[derive(Debug)]
pub(crate) enum FetchOutcome {
    /// `304` : rien à lire, les validateurs étaient à jour.
    NotModified,
    /// Contenu brut dans les plafonds, et les validateurs lus dans la réponse.
    Fetched {
        /// Corps brut, dans la limite de `max_bytes`.
        body: Vec<u8>,
        /// Validateurs lus dans la réponse (`ETag`, `Last-Modified`).
        validators: Validators,
    },
}

/// En-tête `Accept` des types de flux (`./fetch.sdd`, `Must`).
const ACCEPT_FEEDS: &str = concat!(
    "application/atom+xml, application/rss+xml, application/feed+json, ",
    "application/xml, text/xml;q=0.9, */*;q=0.1"
);

/// `User-Agent` de la crate : `miryad-core/<version>` (`./fetch.sdd`, `Must`).
const USER_AGENT: &str = concat!("miryad-core/", env!("CARGO_PKG_VERSION"));

/// Budget du rendu de l'en-tête `ETag` : 1024 octets au plus, absent s'il déborde.
const MAX_ETAG_BYTES: usize = 1024;

/// Budget du rendu de l'en-tête `Last-Modified` : 128 octets au plus, absent s'il déborde.
const MAX_LAST_MODIFIED_BYTES: usize = 128;

/// Statuts de redirection suivis (`./fetch.sdd`, `Must`).
const REDIRECT_STATUSES: [u16; 5] = [301, 302, 303, 307, 308];

impl Fetcher {
    /// Construit un récupérateur : politique jugée à chaque saut, résolveur partagé.
    pub(crate) fn new(policy: FeedsNetPolicy, resolver: Arc<dyn Resolver>) -> Self {
        Self { policy, resolver }
    }

    /// Récupère `url` sous `validators` : une seule échéance de `timeout_secs` couvre tout
    /// l'appel — résolutions, redirections et lecture du corps (`./fetch.sdd`, `Must`).
    ///
    /// # Errors
    ///
    /// Rend toujours `FeedsError::FeedUnavailable` en échec (`./fetch.sdd`, `Raises`) :
    /// adresse refusée, résolution en échec, redirection refusée ou trop longue, statut
    /// inattendu, taille ou durée dépassées, panne de transport (`DEC-9`).
    pub(crate) async fn fetch(
        &self,
        url: &reqwest::Url,
        validators: &Validators,
    ) -> Result<FetchOutcome, FeedsError> {
        let budget = Duration::from_secs(self.policy.timeout_secs);
        match tokio::time::timeout(budget, self.fetch_hops(url, validators)).await {
            Err(_elapsed) => {
                tracing::debug!("feeds fetch: timeout");
                Err(FeedsError::FeedUnavailable)
            }
            Ok(outcome) => outcome,
        }
    }

    /// Le corps de `fetch` sous l'échéance globale : à chaque saut, normalisation, jugement
    /// des adresses, client neuf et requête unique.
    async fn fetch_hops(
        &self,
        url: &reqwest::Url,
        validators: &Validators,
    ) -> Result<FetchOutcome, FeedsError> {
        let mut next = url.clone();
        let mut followed: u8 = 0;
        loop {
            let Ok(current) = normalize_url(next.as_str()) else {
                tracing::debug!("feeds fetch: url");
                return Err(FeedsError::FeedUnavailable);
            };
            let client = self.client_for(&current).await?;
            let mut request = client
                .get(current.clone())
                .header(ACCEPT, HeaderValue::from_static(ACCEPT_FEEDS));
            // Un validateur illisible comme en-tête est ignoré silencieusement (`Must`).
            if let Some(etag) = &validators.etag
                && let Ok(value) = HeaderValue::from_str(etag)
            {
                request = request.header(IF_NONE_MATCH, value);
            }
            if let Some(last_modified) = &validators.last_modified
                && let Ok(value) = HeaderValue::from_str(last_modified)
            {
                request = request.header(IF_MODIFIED_SINCE, value);
            }
            let Ok(mut response) = request.send().await else {
                tracing::debug!("feeds fetch: transport");
                return Err(FeedsError::FeedUnavailable);
            };
            let status = response.status();
            if status == reqwest::StatusCode::NOT_MODIFIED {
                tracing::debug!("feeds fetch: status");
                return Ok(FetchOutcome::NotModified);
            }
            if REDIRECT_STATUSES.contains(&status.as_u16()) {
                let Some(count) = followed.checked_add(1) else {
                    tracing::debug!("feeds fetch: redirect");
                    return Err(FeedsError::FeedUnavailable);
                };
                followed = count;
                if followed > self.policy.max_redirects {
                    tracing::debug!("feeds fetch: redirect");
                    return Err(FeedsError::FeedUnavailable);
                }
                let Some(location) = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|value| value.to_str().ok())
                else {
                    tracing::debug!("feeds fetch: redirect");
                    return Err(FeedsError::FeedUnavailable);
                };
                let Ok(joined) = current.join(location) else {
                    tracing::debug!("feeds fetch: redirect");
                    return Err(FeedsError::FeedUnavailable);
                };
                tracing::debug!("feeds fetch: redirect");
                next = joined;
                continue;
            }
            if status != reqwest::StatusCode::OK {
                // Aucun corps d'erreur n'est lu (`Must not`) : la réponse est abandonnée.
                tracing::debug!("feeds fetch: status");
                return Err(FeedsError::FeedUnavailable);
            }
            let announced = response
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok());
            if announced.is_some_and(|length| length > self.policy.max_bytes) {
                tracing::debug!("feeds fetch: size");
                return Err(FeedsError::FeedUnavailable);
            }
            let mut body: Vec<u8> = Vec::new();
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        let reached = body.len().checked_add(chunk.len());
                        if reached.is_none_or(|total| total > self.policy.max_bytes) {
                            tracing::debug!("feeds fetch: size");
                            return Err(FeedsError::FeedUnavailable);
                        }
                        body.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(_) => {
                        tracing::debug!("feeds fetch: transport");
                        return Err(FeedsError::FeedUnavailable);
                    }
                }
            }
            let headers = response.headers();
            return Ok(FetchOutcome::Fetched {
                body,
                validators: Validators {
                    etag: header_bounded(headers, ETAG, MAX_ETAG_BYTES),
                    last_modified: header_bounded(headers, LAST_MODIFIED, MAX_LAST_MODIFIED_BYTES),
                },
            });
        }
    }

    /// Juge l'hôte d'un saut et construit le client qui l'honore (`./fetch.sdd`, `Must`) :
    /// adresse littérale jugée sans résolution, nom résolu dont **toutes** les adresses sont
    /// jugées, connexion épinglée sur les seules adresses jugées (`resolve_to_addrs`),
    /// mandataire désactivé, redirections automatiques désactivées.
    async fn client_for(&self, url: &reqwest::Url) -> Result<reqwest::Client, FeedsError> {
        // Amendement 2026-11-29 (`./fetch.sdd`, `OI-8`) : l'hôte littéral se reconnaît à la
        // forme typée de l'URL — `Url::domain()` n'est `Some` que pour un `Host::Domain`, jamais
        // pour `Host::Ipv4` ou `Host::Ipv6` (le seul cas où `host_str()` crochète l'adresse).
        let (host, literal): (String, Option<IpAddr>) = if let Some(domain) = url.domain() {
            (domain.to_owned(), None)
        } else {
            // Forme sérialisée : IPv4 en pointillé, IPv6 entre crochets ; le nom comparé
            // aux listes est l'adresse rendue **sans crochets** par le `Display` de `IpAddr`.
            let Some(address) = url
                .host()
                .map(|host| host.to_string())
                .as_deref()
                .map(|serialized| {
                    serialized
                        .strip_prefix('[')
                        .and_then(|inner| inner.strip_suffix(']'))
                        .unwrap_or(serialized)
                })
                .and_then(|name| name.parse::<IpAddr>().ok())
            else {
                tracing::debug!("feeds fetch: url");
                return Err(FeedsError::FeedUnavailable);
            };
            (address.to_string(), Some(address))
        };
        let Some(port) = url.port_or_known_default() else {
            tracing::debug!("feeds fetch: url");
            return Err(FeedsError::FeedUnavailable);
        };
        let addresses: Vec<SocketAddr> = if let Some(address) = literal {
            // Hôte littéral IPv4 ou IPv6 : jugé directement, sans résolution.
            if !address_allowed(&self.policy, &host, address) {
                tracing::debug!("feeds fetch: address");
                return Err(FeedsError::FeedUnavailable);
            }
            vec![SocketAddr::new(address, port)]
        } else {
            let Ok(found) = self.resolver.resolve(&host, port).await else {
                tracing::debug!("feeds fetch: resolve");
                return Err(FeedsError::FeedUnavailable);
            };
            if found.is_empty() {
                tracing::debug!("feeds fetch: resolve");
                return Err(FeedsError::FeedUnavailable);
            }
            if found
                .iter()
                .any(|address| !address_allowed(&self.policy, &host, *address))
            {
                tracing::debug!("feeds fetch: address");
                return Err(FeedsError::FeedUnavailable);
            }
            found
                .into_iter()
                .map(|address| SocketAddr::new(address, port))
                .collect()
        };
        let Ok(client) = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .user_agent(USER_AGENT)
            .resolve_to_addrs(&host, &addresses)
            .build()
        else {
            tracing::debug!("feeds fetch: transport");
            return Err(FeedsError::FeedUnavailable);
        };
        Ok(client)
    }
}

/// Lit un en-tête de réponse : présent seulement si lisible en texte et de `budget` octets au
/// plus (`./fetch.sdd`, `Must` : absents s'ils débordent).
fn header_bounded(headers: &HeaderMap, name: HeaderName, budget: usize) -> Option<String> {
    headers
        .get(name)?
        .to_str()
        .ok()
        .filter(|value| value.len() <= budget)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::{FetchOutcome, Fetcher, Resolver, Validators};
    use crate::feeds::error::FeedsError;
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    use async_trait::async_trait;
    use std::collections::BTreeSet;
    use std::net::IpAddr;
    use std::sync::Arc;
    use std::sync::Mutex;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;

    // ---------------------------------------------------------------------------
    // Résolveur factice : rend toujours les mêmes adresses, ne touche jamais le DNS.
    // ---------------------------------------------------------------------------

    struct FixedResolver(Vec<IpAddr>);

    #[async_trait]
    impl Resolver for FixedResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(self.0.clone())
        }
    }

    /// Résolveur qui échoue toujours : prouve qu'aucune résolution n'est demandée (les deux
    /// `Scenario` IPv6 de l'amendement 2026-11-29, `OI-8`).
    struct FailResolver;

    #[async_trait]
    impl Resolver for FailResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Err(std::io::Error::other(
                "aucune resolution ne doit etre demandee pour une adresse litterale",
            ))
        }
    }

    // ---------------------------------------------------------------------------
    // Serveur HTTP factice : TcpListener manuel sur 127.0.0.1:0, une réponse scriptée
    // par requête reçue (patron des tests workflow, sans wiremock). Capture l'URI et
    // les en-têtes (clé en minuscules) de chaque requête ; `Reply::Done` écrit puis
    // referme, `Reply::Stall` écrit et garde la connexion ouverte sans finir le corps.
    // ---------------------------------------------------------------------------

    #[derive(Clone)]
    struct Captured {
        uri: String,
        headers: Vec<(String, String)>,
    }

    impl Captured {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }
    }

    enum Reply {
        Done(Vec<u8>),
        Stall(Vec<u8>),
    }

    struct Stub {
        port: u16,
        requests: Arc<Mutex<Vec<Captured>>>,
        _accept: tokio::task::JoinHandle<()>,
    }

    impl Stub {
        async fn spawn<F>(respond: F) -> Stub
        where
            F: Fn(&Captured) -> Reply + Send + Sync + 'static,
        {
            Self::spawn_on("127.0.0.1:0", respond).await
        }

        /// Serveur lié sur l'adresse demandée, par exemple `[::1]:0` (Scenario IPv6).
        async fn spawn_on<F>(bind: &str, respond: F) -> Stub
        where
            F: Fn(&Captured) -> Reply + Send + Sync + 'static,
        {
            let listener = TcpListener::bind(bind)
                .await
                .expect("écouteur TCP libre sur l'adresse demandée");
            let port = listener
                .local_addr()
                .expect("adresse locale de l'écouteur")
                .port();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let shared = Arc::clone(&requests);
            let scripted = Arc::new(respond);
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let shared = Arc::clone(&shared);
                    let scripted = Arc::clone(&scripted);
                    tokio::spawn(async move {
                        let Some((mut stream, request)) = read_request(stream).await else {
                            return;
                        };
                        shared
                            .lock()
                            .expect("verrou de test non corrompu")
                            .push(request.clone());
                        let (bytes, stall) = match scripted(&request) {
                            Reply::Done(bytes) => (bytes, false),
                            Reply::Stall(bytes) => (bytes, true),
                        };
                        if stream.write_all(&bytes).await.is_err() {
                            return;
                        }
                        let _ = stream.flush().await;
                        if stall {
                            std::future::pending::<()>().await;
                        }
                    });
                }
            });
            Stub {
                port,
                requests,
                _accept: accept,
            }
        }

        fn url(&self, host: &str, path: &str) -> reqwest::Url {
            reqwest::Url::parse(&format!("http://{host}:{port}{path}", port = self.port))
                .expect("URL de test construite depuis un port local")
        }

        fn requests(&self) -> Vec<Captured> {
            self.requests.lock().expect("verrou de test non corrompu").clone()
        }
    }

    /// Lit l'en-tête d'une requête GET (aucun corps) jusqu'à `\r\n\r\n`.
    async fn read_request(mut stream: TcpStream) -> Option<(TcpStream, Captured)> {
        let mut buffer: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 512];
        loop {
            if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
            let Ok(readed) = stream.read(&mut chunk).await else {
                return None;
            };
            if readed == 0 {
                return None;
            }
            buffer.extend_from_slice(chunk.get(..readed)?);
        }
        let captured = parse_request(&buffer)?;
        Some((stream, captured))
    }

    fn parse_request(buffer: &[u8]) -> Option<Captured> {
        let head_end = buffer.windows(4).position(|window| window == b"\r\n\r\n")?;
        let head = std::str::from_utf8(buffer.get(..head_end)?).ok()?;
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next()?.split(' ');
        let _method = request_line.next()?;
        let uri = request_line.next()?.to_string();
        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(key, value)| (key.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        Some(Captured { uri, headers })
    }

    fn ok_body(body: &[u8]) -> Vec<u8> {
        let mut response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        response
    }

    fn redirect(location: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 302 Found\r\nlocation: {location}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )
        .into_bytes()
    }

    // ---------------------------------------------------------------------------
    // Outils communs : politique autorisant le seul loopback, adresse, récupérateur.
    // ---------------------------------------------------------------------------

    fn net(text: &str) -> IpNet {
        text.parse::<IpNet>().expect("plage CIDR de test")
    }

    fn ip(text: &str) -> IpAddr {
        text.parse::<IpAddr>().expect("adresse IP de test")
    }

    /// Politique de test : la seule plage autorisée est `127.0.0.1/32`.
    fn loopback_policy() -> FeedsNetPolicy {
        FeedsNetPolicy {
            allowed_cidrs: vec![net("127.0.0.1/32")],
            ..Default::default()
        }
    }

    fn fetcher(policy: FeedsNetPolicy, addrs: &[IpAddr]) -> Fetcher {
        Fetcher::new(policy, Arc::new(FixedResolver(addrs.to_vec())))
    }

    /// Scenario « une adresse refusée n'est jamais contactée » : politique par défaut,
    /// adresse littérale `127.0.0.1` du serveur, puis un nom que le résolveur factice rend
    /// vers elle — `002` deux fois et le serveur n'a reçu aucune requête.
    #[tokio::test]
    async fn scenario_une_adresse_refusee_n_est_jamais_contactee() {
        let stub = Stub::spawn(|_| Reply::Done(ok_body(b"<feed/>"))).await;
        let fetcher = fetcher(FeedsNetPolicy::default(), &[ip("127.0.0.1")]);
        let literal = stub.url("127.0.0.1", "/");
        let outcome = fetcher.fetch(&literal, &Validators::default()).await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "l'adresse littérale 127.0.0.1 refusee par le defaut doit rendre 002 : {outcome:?}"
        );
        let named = stub.url("loopback.test", "/");
        let outcome = fetcher.fetch(&named, &Validators::default()).await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "le nom resolu vers 127.0.0.1 doit rendre 002 : {outcome:?}"
        );
        assert!(
            stub.requests().is_empty(),
            "le serveur ne doit avoir reçu aucune requete"
        );
    }

    /// Scenario « une seule mauvaise adresse suffit à refuser » : le résolveur rend
    /// `[127.0.0.1, 10.0.0.1]` (la première autorisée par la politique de test, la seconde
    /// refusée) — `002` sans aucune requête.
    #[tokio::test]
    async fn scenario_une_seule_mauvaise_adresse_suffit_a_refuser() {
        let stub = Stub::spawn(|_| Reply::Done(ok_body(b"<feed/>"))).await;
        let fetcher = fetcher(loopback_policy(), &[ip("127.0.0.1"), ip("10.0.0.1")]);
        let outcome = fetcher
            .fetch(&stub.url("mixed.test", "/"), &Validators::default())
            .await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "10.0.0.1 refusée doit invalider toute la résolution et rendre 002 : {outcome:?}"
        );
        assert!(
            stub.requests().is_empty(),
            "aucune requête ne doit partir vers une résolution dont une adresse est refusée"
        );
    }

    /// Scenario « la connexion vise les adresses résolues » : un nom inexistant en DNS que
    /// le résolveur factice rend vers `127.0.0.1:port` — le corps du serveur est rendu et la
    /// requête porte ce nom en `Host`.
    #[tokio::test]
    async fn scenario_la_connexion_vise_les_adresses_resolues() {
        let stub = Stub::spawn(|_| Reply::Done(ok_body(b"<feed/>"))).await;
        let fetcher = fetcher(loopback_policy(), &[ip("127.0.0.1")]);
        let outcome = fetcher
            .fetch(&stub.url("nowhere.invalid", "/flux"), &Validators::default())
            .await;
        match outcome {
            Ok(FetchOutcome::Fetched { body, .. }) => {
                assert_eq!(body, b"<feed/>", "le corps du serveur doit être rendu");
            }
            other => panic!("le nom résolu vers l'adresse autorisée doit rendre le corps : {other:?}"),
        }
        let requests = stub.requests();
        let first = requests.first().expect("le serveur a reçu la requête");
        assert_eq!(first.uri, "/flux", "la requête vise le chemin demandé");
        let host = first.header("host").expect("la requête porte un Host");
        assert!(
            host.starts_with("nowhere.invalid"),
            "la connexion est épinglée sur l'adresse résolue mais la requête porte le NOM, pas l'adresse : Host = {host}"
        );
    }

    /// Scenario « chaque redirection est revérifiée » : une redirection vers
    /// `http://169.254.169.254/` et une vers `file:///etc/passwd` rendent `002` ; une chaîne
    /// de quatre redirections avec `max_redirects` 3 rend `002` ; une chaîne de trois
    /// redirections relatives réussit.
    #[tokio::test]
    async fn scenario_chaque_redirection_est_reverifiee() {
        let stub = Stub::spawn(|request| {
            let uri = request.uri.as_str();
            if uri == "/meta" {
                return Reply::Done(redirect("http://169.254.169.254/"));
            }
            if uri == "/fichier" {
                return Reply::Done(redirect("file:///etc/passwd"));
            }
            if let Some(hop) = uri
                .strip_prefix("/hop/")
                .and_then(|rest| rest.parse::<u32>().ok())
            {
                return Reply::Done(redirect(&format!("/hop/{}", hop.saturating_add(1))));
            }
            if let Some(hop) = uri.strip_prefix("/r/").and_then(|rest| rest.parse::<u32>().ok()) {
                if hop >= 3 {
                    return Reply::Done(ok_body(b"<feed/>"));
                }
                return Reply::Done(redirect(&format!("/r/{}", hop.saturating_add(1))));
            }
            Reply::Done(ok_body(b"<feed/>"))
        })
        .await;
        let policy = FeedsNetPolicy {
            allowed_cidrs: vec![net("127.0.0.1/32")],
            max_redirects: 3,
            ..Default::default()
        };
        let fetcher = fetcher(policy, &[ip("127.0.0.1")]);
        for (path, label) in [
            ("/meta", "redirection vers les métadonnées cloud"),
            ("/fichier", "redirection vers file:///etc/passwd"),
            ("/hop/0", "chaîne de quatre redirections avec max_redirects 3"),
        ] {
            let outcome = fetcher
                .fetch(&stub.url("127.0.0.1", path), &Validators::default())
                .await;
            assert!(
                matches!(outcome, Err(FeedsError::FeedUnavailable)),
                "{label} doit rendre 002 : {outcome:?}"
            );
        }
        let outcome = fetcher
            .fetch(&stub.url("127.0.0.1", "/r/0"), &Validators::default())
            .await;
        match outcome {
            Ok(FetchOutcome::Fetched { body, .. }) => {
                assert_eq!(body, b"<feed/>", "la chaîne de trois redirections doit réussir");
            }
            other => panic!("trois redirections avec max_redirects 3 doivent réussir : {other:?}"),
        }
    }

    /// Scenario « la taille est bornée, annoncée ou non » : avec `max_bytes` 10, un corps
    /// annoncé de 11 rend `002`, un corps de 11 octets sans longueur (par morceaux) rend
    /// `002`, un corps de 10 octets est rendu.
    #[tokio::test]
    async fn scenario_la_taille_est_bornee_annoncee_ou_non() {
        let stub = Stub::spawn(|request| match request.uri.as_str() {
            "/annoncee" => Reply::Done(ok_body(b"0123456789a")),
            "/morceaux" => Reply::Done(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n9\r\n012345678\r\n2\r\nab\r\n0\r\n\r\n".to_vec(),
            ),
            "/limite" => Reply::Done(ok_body(b"0123456789")),
            _ => Reply::Done(ok_body(b"<feed/>")),
        })
        .await;
        let policy = FeedsNetPolicy {
            allowed_cidrs: vec![net("127.0.0.1/32")],
            max_bytes: 10,
            ..Default::default()
        };
        let fetcher = fetcher(policy, &[ip("127.0.0.1")]);
        let outcome = fetcher
            .fetch(&stub.url("127.0.0.1", "/annoncee"), &Validators::default())
            .await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "onze octets annoncés au plafond de dix doivent être refusés par 002 : {outcome:?}"
        );
        let outcome = fetcher
            .fetch(&stub.url("127.0.0.1", "/morceaux"), &Validators::default())
            .await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "onze octets reçus sans longueur annoncée doivent être refusés par 002 : {outcome:?}"
        );
        let outcome = fetcher
            .fetch(&stub.url("127.0.0.1", "/limite"), &Validators::default())
            .await;
        match outcome {
            Ok(FetchOutcome::Fetched { body, .. }) => {
                assert_eq!(body, b"0123456789", "dix octets au plafond de dix sont rendus");
            }
            other => panic!("le corps à la limite exacte doit être rendu : {other:?}"),
        }
    }

    /// Scenario « la durée est bornée » : `timeout_secs` 1 et un serveur qui envoie ses
    /// en-têtes sans finir le corps — `002` en moins de deux secondes.
    #[tokio::test]
    async fn scenario_la_duree_est_bornee() {
        let stub = Stub::spawn(|_| {
            Reply::Stall(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: 1000\r\n\r\nabc"
                    .to_vec(),
            )
        })
        .await;
        let policy = FeedsNetPolicy {
            allowed_cidrs: vec![net("127.0.0.1/32")],
            timeout_secs: 1,
            ..Default::default()
        };
        let fetcher = fetcher(policy, &[ip("127.0.0.1")]);
        let started = std::time::Instant::now();
        let outcome = fetcher
            .fetch(&stub.url("127.0.0.1", "/"), &Validators::default())
            .await;
        let elapsed = started.elapsed();
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "une réponse qui ne finit pas doit être coupée et rendre 002 : {outcome:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "l'échéance d'une seconde doit couper avant deux secondes : {elapsed:?}"
        );
    }

    /// Scenario « une récupération conditionnelle honore 304 » : des validateurs posés sont
    /// envoyés en `If-None-Match` et `If-Modified-Since` ; le serveur qui les reçoit rend
    /// `304` et le rendu est `NotModified`.
    #[tokio::test]
    async fn scenario_une_recuperation_conditionnelle_honore_304() {
        let stub = Stub::spawn(|request| {
            if request.header("if-none-match").is_some() && request.header("if-modified-since").is_some() {
                return Reply::Done(b"HTTP/1.1 304 Not Modified\r\nconnection: close\r\n\r\n".to_vec());
            }
            Reply::Done(ok_body(b"<feed/>"))
        })
        .await;
        let validators = Validators {
            etag: Some("\"abc\"".to_string()),
            last_modified: Some("Mon, 01 Jan 2024 00:00:00 GMT".to_string()),
        };
        let fetcher = fetcher(loopback_policy(), &[ip("127.0.0.1")]);
        let outcome = fetcher.fetch(&stub.url("127.0.0.1", "/"), &validators).await;
        assert!(
            matches!(outcome, Ok(FetchOutcome::NotModified)),
            "le 304 rendu par le serveur doit devenir NotModified : {outcome:?}"
        );
        let requests = stub.requests();
        let first = requests.first().expect("le serveur a reçu la requête");
        assert_eq!(
            first.header("if-none-match"),
            Some("\"abc\""),
            "l'ETag porté doit partir en If-None-Match"
        );
        assert_eq!(
            first.header("if-modified-since"),
            Some("Mon, 01 Jan 2024 00:00:00 GMT"),
            "le Last-Modified porté doit partir en If-Modified-Since"
        );
    }

    /// Scenario « les échecs ne se distinguent pas et ne fuient pas » : une URL portant
    /// `token=secret` vers un serveur qui rend `500` avec un corps `secret-body` — `002`, et
    /// ni l'erreur ni le journal ne contiennent « secret », l'hôte ou le statut.
    #[tokio::test]
    async fn scenario_les_echecs_ne_se_distinguent_pas_et_ne_fuient_pas() {
        let (_guard, captured) = capture_traces();
        let stub = Stub::spawn(|_| {
            Reply::Done(
                b"HTTP/1.1 500 Internal Server Error\r\ncontent-type: text/plain\r\ncontent-length: 11\r\nconnection: close\r\n\r\nsecret-body".to_vec(),
            )
        })
        .await;
        let fetcher = fetcher(loopback_policy(), &[ip("127.0.0.1")]);
        let outcome = fetcher
            .fetch(
                &stub.url("127.0.0.1", "/flux?token=secret"),
                &Validators::default(),
            )
            .await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "un statut d'erreur doit rendre 002 sans se distinguer : {outcome:?}"
        );
        let rendered = outcome.unwrap_err().to_string();
        for forbidden in ["secret", "127.0.0.1", "500"] {
            assert!(
                !rendered.contains(forbidden),
                "le message d'erreur ne doit pas contenir {forbidden:?} : {rendered}"
            );
        }
        let lines = captured.lines();
        assert!(
            !lines.is_empty(),
            "le capteur doit avoir consigné les traces du module"
        );
        let journal = lines.join("\n");
        for forbidden in ["secret", "127.0.0.1", "500"] {
            assert!(
                !journal.contains(forbidden),
                "le journal ne doit pas contenir {forbidden:?} : {journal}"
            );
        }
    }

    /// Scenario « une adresse IPv6 littérale autorisée est jointe » (amendement 2026-11-29,
    /// `OI-8`) : serveur factice lié à `[::1]`, résolveur qui échoue toujours pour prouver le
    /// « sans résolution » ; la plage `::1/128` puis la liste d'hôtes portant `::1` — sans
    /// crochets — rendent chacune le corps.
    #[tokio::test]
    async fn scenario_une_adresse_ipv6_litterale_autorisee_est_jointe() {
        let stub = Stub::spawn_on("[::1]:0", |_| Reply::Done(ok_body(b"<feed/>"))).await;
        let by_cidr = Fetcher::new(
            FeedsNetPolicy {
                allowed_cidrs: vec![net("::1/128")],
                ..Default::default()
            },
            Arc::new(FailResolver),
        );
        let outcome = by_cidr
            .fetch(&stub.url("[::1]", "/"), &Validators::default())
            .await;
        match outcome {
            Ok(FetchOutcome::Fetched { body, .. }) => {
                assert_eq!(
                    body, b"<feed/>",
                    "la plage ::1/128 doit joindre le serveur lie a [::1] sans resolution"
                );
            }
            other => panic!("l'adresse litterale ::1 ne doit passer par aucune resolution : {other:?}"),
        }
        let by_host = Fetcher::new(
            FeedsNetPolicy {
                allowed_hosts: BTreeSet::from(["::1".to_string()]),
                ..Default::default()
            },
            Arc::new(FailResolver),
        );
        let outcome = by_host
            .fetch(&stub.url("[::1]", "/"), &Validators::default())
            .await;
        match outcome {
            Ok(FetchOutcome::Fetched { body, .. }) => {
                assert_eq!(
                    body, b"<feed/>",
                    "la liste d'hotes doit recevoir ::1 sans crochets comme nom d'hote"
                );
            }
            other => panic!("le nom d'hote compare aux listes est l'adresse sans crochets : {other:?}"),
        }
        assert_eq!(
            stub.requests().len(),
            2,
            "une requête par récupération, aucune résolution"
        );
    }

    /// Scenario « une adresse IPv6 littérale refusée n'est pas contactée » (amendement
    /// 2026-11-29, `OI-8`) : la politique par défaut visée sur l'adresse littérale, puis un
    /// serveur autorisé qui redirige vers `http://[::1]:port/` — `002` deux fois et le serveur
    /// lié à `[::1]` ne reçoit aucune requête, par la redirection non plus.
    #[tokio::test]
    async fn scenario_une_adresse_ipv6_litterale_refusee_n_est_pas_contactee() {
        let v6 = Stub::spawn_on("[::1]:0", |_| Reply::Done(ok_body(b"<v6/>"))).await;
        let location = format!("http://[::1]:{}/", v6.port);
        let relay = Stub::spawn(move |request| {
            if request.uri == "/via" {
                return Reply::Done(redirect(&location));
            }
            Reply::Done(ok_body(b"<relay/>"))
        })
        .await;
        let strict = Fetcher::new(
            FeedsNetPolicy::default(),
            Arc::new(FixedResolver(vec![ip("127.0.0.1")])),
        );
        let outcome = strict.fetch(&v6.url("[::1]", "/"), &Validators::default()).await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "la politique par défaut doit refuser l'adresse littérale ::1 : {outcome:?}"
        );
        let relayed = Fetcher::new(loopback_policy(), Arc::new(FixedResolver(vec![ip("127.0.0.1")])));
        let outcome = relayed
            .fetch(&relay.url("127.0.0.1", "/via"), &Validators::default())
            .await;
        assert!(
            matches!(outcome, Err(FeedsError::FeedUnavailable)),
            "une redirection vers l'adresse littérale ::1 doit être refusée sans la contacter : {outcome:?}"
        );
        assert!(
            v6.requests().is_empty(),
            "le serveur lié à [::1] ne doit avoir reçu aucune requête, ni par la littérale ni par la redirection"
        );
    }

    // ——— Capture des traces (patron de `tests/events_config.rs`) ———

    #[derive(Clone, Default)]
    struct CapturedTraces(Arc<Mutex<Vec<String>>>);

    impl CapturedTraces {
        fn lines(&self) -> Vec<String> {
            self.0.lock().expect("verrou de test non corrompu").clone()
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
                .expect("verrou de test non corrompu")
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
}
