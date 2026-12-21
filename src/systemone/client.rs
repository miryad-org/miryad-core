//! Client HTTP vers `POST /v1/systemone` (API System One, format TypeSafe). Contrat :
//! `src/systemone/client.sdd`. Le client ne type ni les questions ni les réponses : `state`,
//! `questions` et `answers` restent des `serde_json::Value` opaques.

use std::fmt;
use std::time::Duration;
use std::time::Instant;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Map;
use serde_json::Value;

use super::error::SystemOneError;
use crate::http_body::{BodyError, read_capped, read_text_truncated};

/// Nombre maximal de caractères conservés du corps d'une réponse en erreur (`client.sdd`).
const ERROR_BODY_MAX_CHARS: usize = 512;
/// Octets lus au plus pour un corps d'erreur : 4 octets au plus par caractère, donc 512
/// caractères sont toujours atteints avant cette borne quand le corps est assez long.
const ERROR_BODY_PROBE_BYTES: usize = ERROR_BODY_MAX_CHARS * 4;
/// Plafond d'octets d'un corps de succès (`client.sdd`, amendement audit 2026-12-18,
/// constat 5, arbitré 2026-12-21) : 4 Mio. Un corps plus gros rend
/// `InvalidResponse("réponse trop volumineuse")` — message fixe, jamais aucun octet
/// du corps.
pub(crate) const SYSTEMONE_MAX_BODY_BYTES: usize = 4_194_304;

/// Configuration du client. `api_key` n'apparaît jamais dans `Debug`.
pub struct SystemOneConfig {
    /// Racine de l'API, sans le chemin `/v1/systemone` (ex. `https://ai.kydah.example`).
    pub base_url: String,
    /// Clé Bearer ; absente, aucun en-tête `Authorization` n'est envoyé.
    pub api_key: Option<String>,
    /// Délai total de la requête, en secondes ; `0` est refusé à la construction du client.
    pub timeout_secs: u64,
}

impl SystemOneConfig {
    /// Configuration sans clé et avec un délai de 30 secondes.
    #[must_use]
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            api_key: None,
            timeout_secs: 30,
        }
    }
}

impl fmt::Debug for SystemOneConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SystemOneConfig")
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

/// Corps de `POST /v1/systemone`, sérialisé tel quel.
#[derive(Debug, Clone, Serialize)]
pub struct SystemOneRequest {
    /// Identifiant du modèle de décision.
    pub model: String,
    /// État soumis au modèle : chaîne, objet ou tableau.
    pub state: Value,
    /// Questions indexées par identifiant ; forme opaque pour ce client.
    pub questions: Map<String, Value>,
}

/// Réponse de `POST /v1/systemone`. Les champs inconnus sont ignorés.
#[derive(Debug, Clone, Deserialize)]
pub struct SystemOneResponse {
    /// Modèle ayant répondu.
    pub model: String,
    /// Réponses indexées par identifiant de question ; forme opaque pour ce client.
    pub answers: Map<String, Value>,
    /// Consommation en tokens, si l'API la renvoie.
    #[serde(default)]
    pub usage: Option<Value>,
}

/// Client HTTP System One. Sans état hors son pool `reqwest`.
#[derive(Clone)]
pub struct SystemOneClient {
    http: reqwest::Client,
    url: reqwest::Url,
}

impl SystemOneClient {
    /// Construit le client à partir de sa configuration.
    ///
    /// # Errors
    ///
    /// `SystemOneError::Config` si `base_url` n'est pas une URL `http`/`https` valide ou si
    /// `timeout_secs` vaut `0`.
    pub fn new(config: SystemOneConfig) -> Result<Self, SystemOneError> {
        let SystemOneConfig {
            base_url,
            api_key,
            timeout_secs,
        } = config;
        if timeout_secs == 0 {
            return Err(SystemOneError::Config(
                "timeout_secs doit être supérieur à 0".to_string(),
            ));
        }
        let base = base_url.trim_end_matches('/');
        let url = reqwest::Url::parse(&format!("{base}/v1/systemone"))
            .map_err(|err| SystemOneError::Config(format!("base_url invalide : {err}")))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(SystemOneError::Config(format!(
                "schéma `{}` refusé, http ou https attendu",
                url.scheme()
            )));
        }
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(key) = api_key.as_deref() {
            let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))
                .map_err(|_| SystemOneError::Config("clé API non transportable en en-tête".to_string()))?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .redirect(reqwest::redirect::Policy::none())
            .default_headers(headers)
            .build()
            .map_err(|err| SystemOneError::Config(format!("client HTTP : {err}")))?;
        Ok(Self { http, url })
    }

    /// Envoie une requête `POST /v1/systemone` et renvoie la réponse décodée.
    ///
    /// # Errors
    ///
    /// `Transport` pour un échec réseau ou un délai dépassé, `Status` pour un statut hors
    /// `2xx` (corps tronqué à 512 caractères), `InvalidResponse` pour un `2xx` non décodable
    /// ou un corps au-delà de `SYSTEMONE_MAX_BODY_BYTES` (message fixe, jamais aucun octet
    /// du corps).
    pub async fn ask(&self, request: &SystemOneRequest) -> Result<SystemOneResponse, SystemOneError> {
        let started = Instant::now();
        tracing::debug!(url = %self.url, "requête System One");
        let response = self
            .http
            .post(self.url.clone())
            .json(request)
            .send()
            .await
            .map_err(SystemOneError::Transport)?;
        let status = response.status();
        tracing::debug!(
            url = %self.url,
            status = status.as_u16(),
            elapsed = ?started.elapsed(),
            "réponse System One"
        );
        if !status.is_success() {
            // Corps d'erreur borné (audit-5b) : la sonde `http_body` remplace
            // `read_error_body` — au plus `ERROR_BODY_PROBE_BYTES` octets, puis coupe à
            // `ERROR_BODY_MAX_CHARS` caractères ; une lecture en échec rend ce qui a été
            // lu, jamais une erreur.
            let body = read_text_truncated(response, ERROR_BODY_PROBE_BYTES)
                .await
                .chars()
                .take(ERROR_BODY_MAX_CHARS)
                .collect();
            return Err(SystemOneError::Status {
                status: status.as_u16(),
                body,
            });
        }
        // Lecture bornée (audit-5b) : remplace `response.bytes()` — un corps au-delà du
        // plafond rend un message fixe sans aucun contenu du corps ; l'échec de transport
        // garde son chemin existant (`Transport`).
        let bytes = read_capped(response, SYSTEMONE_MAX_BODY_BYTES)
            .await
            .map_err(|error| match error {
                BodyError::Transport(error) => SystemOneError::Transport(error),
                BodyError::TooLarge => {
                    SystemOneError::InvalidResponse("réponse trop volumineuse".to_string())
                }
                // `read_capped` ne rend jamais `Invalid` ; la branche le couvre avec son
                // message fixe (`http_body.sdd`), jamais un message inventé.
                BodyError::Invalid => SystemOneError::InvalidResponse(BodyError::Invalid.to_string()),
            })?;
        serde_json::from_slice::<SystemOneResponse>(&bytes)
            .map_err(|err| SystemOneError::InvalidResponse(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::SystemOneClient;
    use super::SystemOneConfig;
    use super::SystemOneRequest;

    /// Scenario « la configuration invalide est refusée à la construction ».
    #[test]
    fn configuration_invalide_refusee_a_la_construction() {
        let mut ftp = SystemOneConfig::new("ftp://x");
        ftp.timeout_secs = 30;
        assert!(matches!(
            SystemOneClient::new(ftp),
            Err(super::super::error::SystemOneError::Config(_))
        ));

        let bogus = SystemOneConfig::new("pas une url");
        assert!(matches!(
            SystemOneClient::new(bogus),
            Err(super::super::error::SystemOneError::Config(_))
        ));

        let mut zero = SystemOneConfig::new("https://ai.kydah.example");
        zero.timeout_secs = 0;
        assert!(matches!(
            SystemOneClient::new(zero),
            Err(super::super::error::SystemOneError::Config(_))
        ));
    }

    /// Tâche « unitaires pour new » : `base_url` avec ou sans `/` final donne la même URL.
    #[test]
    fn base_url_avec_ou_sans_slash_final_donne_la_meme_url() {
        let sans = SystemOneClient::new(SystemOneConfig::new("http://127.0.0.1:8080"))
            .expect("configuration valide");
        let avec = SystemOneClient::new(SystemOneConfig::new("http://127.0.0.1:8080/"))
            .expect("configuration valide");
        assert_eq!(sans.url.as_str(), "http://127.0.0.1:8080/v1/systemone");
        assert_eq!(avec.url.as_str(), sans.url.as_str());
    }

    /// Scenario « la clé n'apparaît jamais dans Debug ».
    #[test]
    fn la_cle_n_apparait_jamais_dans_debug() {
        let config = SystemOneConfig {
            api_key: Some("secret".to_string()),
            ..SystemOneConfig::new("https://ai.kydah.example")
        };
        let rendered = format!("{config:?}");
        assert!(!rendered.contains("secret"), "fuite de clé : {rendered}");
        assert!(rendered.contains("<redacted>"), "marqueur absent : {rendered}");
    }

    /// Consomme une requête HTTP complète (en-tête puis corps annoncé) d'un flux de test.
    /// Rend `false` si la lecture échoue. Le corps annoncé est lu jusqu'au bout pour que
    /// la fermeture du flux n'ait pas de données non lues : fermer sur des données non
    /// lues ferait rendre un RST au client et perdre la réponse déjà écrite.
    async fn read_whole_request(stream: &mut tokio::net::TcpStream) -> bool {
        use tokio::io::AsyncReadExt;
        let mut buffer: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 512];
        let head_end = loop {
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break position;
            }
            let Ok(readed) = stream.read(&mut chunk).await else {
                return false;
            };
            if readed == 0 {
                return false;
            }
            buffer.extend_from_slice(chunk.get(..readed).unwrap_or(&[]));
        };
        let Ok(head) = std::str::from_utf8(buffer.get(..head_end).unwrap_or(&[])) else {
            return false;
        };
        let mut announced = 0usize;
        for line in head.lines() {
            if let Some((name, value)) = line.split_once(':')
                && name.trim().eq_ignore_ascii_case("content-length")
                && let Ok(length) = value.trim().parse::<usize>()
            {
                announced = length;
            }
        }
        while buffer.len() < head_end + 4 + announced {
            let Ok(readed) = stream.read(&mut chunk).await else {
                return false;
            };
            if readed == 0 {
                return false;
            }
            buffer.extend_from_slice(chunk.get(..readed).unwrap_or(&[]));
        }
        true
    }

    /// Scenario « un corps de succès System One trop gros est refusé (audit-5b) » :
    /// serveur factice (`TcpListener` manuel — `axum` est interdit dans `./client.rs`)
    /// répondant `200` avec un corps de 5 Mio ; `ask` doit rendre
    /// `Err(SystemOneError::InvalidResponse("réponse trop volumineuse"))` — message
    /// fixe, sans aucun octet du corps.
    #[tokio::test]
    async fn un_corps_de_succes_system_one_trop_gros_est_refuse() {
        use tokio::io::AsyncWriteExt;
        // Corps de 5 Mio (> `SYSTEMONE_MAX_BODY_BYTES` = 4_194_304), marqué en tête :
        // toute fuite de contenu dans le message trahit le marqueur.
        let marker = b"ZZLEAK-CHECK-9F3A";
        let mut body: Vec<u8> = marker.to_vec();
        while body.len() < 5_000_000 {
            body.extend_from_slice(b"....");
        }
        body.truncate(5_000_000);
        assert_eq!(body.len(), 5_000_000, "le corps de test doit faire 5 Mio");
        let mut raw = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        raw.extend_from_slice(&body);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre");
        let port = listener
            .local_addr()
            .expect("adresse locale de l'écouteur")
            .port();
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            if !read_whole_request(&mut stream).await {
                return;
            }
            if stream.write_all(&raw).await.is_err() {
                return;
            }
            let _ = stream.flush().await;
            let _ = stream.shutdown().await;
        });

        let client = SystemOneClient::new(SystemOneConfig::new(format!("http://127.0.0.1:{port}")))
            .expect("configuration de test valide");
        let mut questions = serde_json::Map::new();
        questions.insert("q".to_string(), serde_json::json!({"type": "noul"}));
        let request = SystemOneRequest {
            model: "m".to_string(),
            state: serde_json::json!("hello"),
            questions,
        };

        let err = client
            .ask(&request)
            .await
            .expect_err("5 Mio dépasse le plafond : ask doit échouer");

        match &err {
            super::super::error::SystemOneError::InvalidResponse(message) => assert_eq!(
                message, "réponse trop volumineuse",
                "message fixe attendu, reçu {message:?}"
            ),
            other => panic!("InvalidResponse attendu, reçu {other:?}"),
        }
        assert!(
            !err.to_string()
                .contains(std::str::from_utf8(marker).expect("marqueur ASCII")),
            "aucun octet du corps ne doit fuiter dans le message : {err}"
        );
    }
}
