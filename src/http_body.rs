//! Lecture des corps de réponses HTTP sous plafond d'octets (`./http_body.sdd`).
//!
//! Sur le modèle de `./feeds/fetch.rs` : plafond contrôlé sur l'en-tête
//! `Content-Length` annoncé, puis lecture par morceaux avec somme bornée.

/// Erreur de lecture bornée d'un corps (`Exposes` de `./http_body.sdd`).
///
/// Les messages `Display` sont fixes et ne portent jamais de contenu de corps.
#[derive(Debug, thiserror::Error)]
pub(crate) enum BodyError {
    /// Corps trop volumineux pour le plafond demandé.
    #[error("corps trop volumineux")]
    TooLarge,
    /// Erreur de transport sous-jacente.
    #[error("erreur de transport HTTP")]
    Transport(#[from] reqwest::Error),
    /// Corps illisible (décodage impossible, par exemple).
    #[error("corps illisible")]
    Invalid,
}

/// Lit un corps déjà obtenu sous plafond d'octets (`Exposes` de `./http_body.sdd`).
///
/// Refuse (`TooLarge`) dès l'en-tête `Content-Length` annoncé au-delà de `max`,
/// sinon lit par `chunk()` en cumulant (somme `checked_add`) et refuse dès que le
/// total dépasse `max`. `max = 0` refuse tout corps non vide, accepte un corps vide.
///
/// # Errors
/// - [`BodyError::TooLarge`] : corps annoncé ou lu au-delà du plafond.
/// - [`BodyError::Transport`] : erreur de transport du client HTTP.
pub(crate) async fn read_capped(mut response: reqwest::Response, max: usize) -> Result<Vec<u8>, BodyError> {
    let announced = response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok());
    if announced.is_some_and(|length| length > max) {
        return Err(BodyError::TooLarge);
    }
    let mut body: Vec<u8> = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let reached = body.len().checked_add(chunk.len());
                if reached.is_none_or(|total| total > max) {
                    return Err(BodyError::TooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(error) => return Err(BodyError::Transport(error)),
        }
    }
    Ok(body)
}

/// Lit un corps JSON déjà obtenu sous plafond (`Exposes` de `./http_body.sdd`).
///
/// # Errors
/// - [`BodyError::Invalid`] : décodage `serde_json` impossible.
/// - Les mêmes erreurs que [`read_capped`] (plafond, transport).
pub(crate) async fn read_json_capped<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    max: usize,
) -> Result<T, BodyError> {
    let bytes = read_capped(response, max).await?;
    serde_json::from_slice(&bytes).map_err(|_| BodyError::Invalid)
}

/// Reconstruit une réponse avec son corps lu sous plafond (`Exposes` de
/// `./http_body.sdd`, audit-5d).
///
/// [`read_capped`] puis reconstruction d'une [`reqwest::Response`] de même statut,
/// mêmes en-têtes et même URL portant les octets lus ; l'appelant décode ensuite
/// comme avant (`json()`, `text()`, `bytes()`) et conserve ses erreurs de décodage
/// `reqwest::Error` inchangées.
///
/// # Errors
/// - Les mêmes erreurs que [`read_capped`] (plafond, transport).
/// - [`BodyError::Invalid`] : reconstruction impossible (parties de réponse
///   invalides ; inatteignable avec des parties issues d'une réponse reçue).
pub(crate) async fn buffer_capped(
    response: reqwest::Response,
    max: usize,
) -> Result<reqwest::Response, BodyError> {
    use reqwest::ResponseBuilderExt;
    let url = response.url().clone();
    let status = response.status();
    let headers = response.headers().clone();
    let body = read_capped(response, max).await?;
    let mut builder = http::Response::builder().status(status).url(url);
    for (name, value) in &headers {
        builder = builder.header(name, value);
    }
    let rebuilt = builder.body(body).map_err(|_| BodyError::Invalid)?;
    Ok(reqwest::Response::from(rebuilt))
}

/// Lit au plus `max_bytes` octets d'un corps en texte, sans erreur de taille
/// (`Exposes` de `./http_body.sdd`).
///
/// Arrêt dès que le total atteint `max_bytes`, UTF-8 avec perte coupé à une
/// frontière de caractère ; une erreur de transport rend ce qui a été lu. Sert aux
/// corps d'erreur, tronqués avant stockage.
pub(crate) async fn read_text_truncated(mut response: reqwest::Response, max_bytes: usize) -> String {
    let mut body: Vec<u8> = Vec::new();
    loop {
        if body.len() >= max_bytes {
            break;
        }
        match response.chunk().await {
            Ok(Some(chunk)) => {
                // `body.len() < max_bytes` est garanti par la garde de boucle : la
                // soustraction ne peut pas déborderde (bornes explicites, harnais).
                let Some(room) = max_bytes.checked_sub(body.len()) else {
                    break;
                };
                let take = chunk.len().min(room);
                if let Some(part) = chunk.get(..take) {
                    body.extend_from_slice(part);
                }
            }
            // Fin du corps ou erreur de transport : on rend ce qui a été lu.
            Ok(None) | Err(_) => break,
        }
    }
    // Coupe à une frontière de caractère : le préfixe UTF-8 valide s'arrête
    // juste avant un caractère incomplet, jamais au milieu.
    match std::str::from_utf8(&body) {
        Ok(text) => text.to_string(),
        Err(error) => String::from_utf8_lossy(body.get(..error.valid_up_to()).unwrap_or(&[])).into_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::{BodyError, buffer_capped, read_capped, read_json_capped, read_text_truncated};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    // -------------------------------------------------------------------------
    // Serveur HTTP factice : TcpListener manuel sur 127.0.0.1:0, réponse brute
    // scriptée par chemin (patron des tests de ./feeds/fetch.rs, sans wiremock).
    // Écrit la réponse puis referme la connexion.
    // -------------------------------------------------------------------------

    struct Stub {
        port: u16,
        _accept: tokio::task::JoinHandle<()>,
    }

    impl Stub {
        async fn spawn<F>(respond: F) -> Stub
        where
            F: Fn(&str) -> Vec<u8> + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("écouteur TCP libre");
            let port = listener
                .local_addr()
                .expect("adresse locale de l'écouteur")
                .port();
            let scripted = std::sync::Arc::new(respond);
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    let scripted = std::sync::Arc::clone(&scripted);
                    tokio::spawn(async move {
                        let Some(path) = read_path(&mut stream).await else {
                            return;
                        };
                        let raw = scripted(&path);
                        if stream.write_all(&raw).await.is_err() {
                            return;
                        }
                        let _ = stream.flush().await;
                        let _ = stream.shutdown().await;
                    });
                }
            });
            Stub {
                port,
                _accept: accept,
            }
        }

        fn url(&self, path: &str) -> reqwest::Url {
            reqwest::Url::parse(&format!("http://127.0.0.1:{port}{path}", port = self.port))
                .expect("URL de test construite depuis un port local")
        }
    }

    /// Lit l'en-tête d'une requête GET (aucun corps) jusqu'à `\r\n\r\n` et rend le chemin.
    async fn read_path(stream: &mut tokio::net::TcpStream) -> Option<String> {
        use tokio::io::AsyncReadExt;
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
        let head_end = buffer.windows(4).position(|window| window == b"\r\n\r\n")?;
        let head = std::str::from_utf8(buffer.get(..head_end)?).ok()?;
        let mut parts = head.split(' ');
        let _method = parts.next()?;
        Some(parts.next()?.to_string())
    }

    /// Réponse `200` avec `Content-Length` explicite.
    fn with_length(body: &[u8]) -> Vec<u8> {
        let mut raw = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        raw.extend_from_slice(body);
        raw
    }

    /// Réponse `200` avec `Content-Type` explicite.
    fn with_content_type(content_type: &str, body: &[u8]) -> Vec<u8> {
        let mut raw = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        raw.extend_from_slice(body);
        raw
    }

    /// Réponse `200` en `Transfer-Encoding: chunked`, **sans** `Content-Length`.
    fn chunked(chunks: &[Vec<u8>]) -> Vec<u8> {
        let mut raw = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n".to_vec();
        for chunk in chunks {
            raw.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
            raw.extend_from_slice(chunk);
            raw.extend_from_slice(b"\r\n");
        }
        raw.extend_from_slice(b"0\r\n\r\n");
        raw
    }

    /// Scenario « un corps annoncé plus gros que le plafond est refusé sans lecture »
    /// (`./http_body.sdd`) : serveur annonçant `Content-Length: 2000` et envoyant
    /// 2000 octets, `read_capped(response, 1000)` rend `Err(BodyError::TooLarge)`.
    #[tokio::test]
    async fn scenario_corps_annonce_plus_gros_que_le_plafond_refuse_sans_lecture() {
        let raw = with_length(&vec![b'x'; 2000]);
        let stub = Stub::spawn(move |_| raw.clone()).await;
        let response = reqwest::Client::new()
            .get(stub.url("/"))
            .send()
            .await
            .expect("réponse de test reçue");
        let outcome = read_capped(response, 1000).await;
        assert!(
            matches!(outcome, Err(BodyError::TooLarge)),
            "un corps annoncé plus gros que le plafond doit être refusé : {outcome:?}"
        );
    }

    /// Scenario « un corps sans Content-Length qui dépasse le plafond en cours de
    /// lecture est refusé » (`./http_body.sdd`) : serveur chunked (sans
    /// `Content-Length`) envoyant 3000 octets en trois morceaux de 1000,
    /// `read_capped(response, 1000)` rend `Err(BodyError::TooLarge)`.
    #[tokio::test]
    async fn scenario_corps_sans_content_length_depasse_le_plafond_en_cours_de_lecture() {
        let piece = vec![b'y'; 1000];
        let raw = chunked(&[piece.clone(), piece.clone(), piece]);
        let stub = Stub::spawn(move |_| raw.clone()).await;
        let response = reqwest::Client::new()
            .get(stub.url("/"))
            .send()
            .await
            .expect("réponse de test reçue");
        let outcome = read_capped(response, 1000).await;
        assert!(
            matches!(outcome, Err(BodyError::TooLarge)),
            "un corps dépassant le plafond en cours de lecture doit être refusé : {outcome:?}"
        );
    }

    /// Scenario « un corps sous le plafond est rendu intact » (`./http_body.sdd`) :
    /// 500 octets rendus tels quels par `read_capped`, décodés par
    /// `read_json_capped::<serde_json::Value>` ; un corps JSON invalide rend
    /// `Err(BodyError::Invalid)`.
    #[tokio::test]
    async fn scenario_corps_sous_le_plafond_est_rendu_intact() {
        let json = format!(r#"{{"data":"{}"}}"#, "x".repeat(489));
        assert_eq!(json.len(), 500, "le corps de test doit faire 500 octets");
        let bad = vec![b'z'; 500];
        let served = json.clone();
        let stub = Stub::spawn(move |path| match path {
            "/json" => with_length(served.as_bytes()),
            _ => with_length(&bad),
        })
        .await;
        let client = reqwest::Client::new();

        let response = client
            .get(stub.url("/json"))
            .send()
            .await
            .expect("réponse de test reçue");
        let bytes = read_capped(response, 1000)
            .await
            .expect("un corps sous le plafond est rendu");
        assert_eq!(bytes, json.as_bytes(), "les octets sont rendus tels quels");

        let response = client
            .get(stub.url("/json"))
            .send()
            .await
            .expect("réponse de test reçue");
        let value: serde_json::Value = read_json_capped(response, 1000)
            .await
            .expect("le JSON valide est décodé");
        assert_eq!(
            value["data"],
            serde_json::Value::String("x".repeat(489)),
            "le JSON est décodé fidèlement"
        );

        let response = client
            .get(stub.url("/bad"))
            .send()
            .await
            .expect("réponse de test reçue");
        let outcome = read_json_capped::<serde_json::Value>(response, 1000).await;
        assert!(
            matches!(outcome, Err(BodyError::Invalid)),
            "un corps JSON invalide rend Invalid : {outcome:?}"
        );
    }

    /// Scenario « le texte d'erreur est tronqué avant stockage » (`./http_body.sdd`) :
    /// corps d'erreur de 100 000 octets dont la coupe à 4096 tomberait au milieu du
    /// `€` (3 octets) placé après 4095 `a` ; `read_text_truncated(response, 4096)`
    /// rend au plus 4096 octets, sans caractère coupé.
    #[tokio::test]
    async fn scenario_le_texte_erreur_est_tronque_avant_stockage() {
        let mut body: Vec<u8> = vec![b'a'; 4095];
        body.extend_from_slice("€".as_bytes());
        let rest = 100_000 - body.len();
        body.extend(std::iter::repeat_n(b'a', rest));
        assert_eq!(body.len(), 100_000, "le corps de test doit faire 100 000 octets");
        let raw = with_length(&body);
        let stub = Stub::spawn(move |_| raw.clone()).await;
        let response = reqwest::Client::new()
            .get(stub.url("/"))
            .send()
            .await
            .expect("réponse de test reçue");
        let text = read_text_truncated(response, 4096).await;
        assert!(
            text.len() <= 4096,
            "la chaîne rendue fait au plus 4096 octets : {}",
            text.len()
        );
        assert!(
            !text.contains('\u{FFFD}'),
            "la chaîne ne contient jamais de caractère coupé (frontière de caractère)"
        );
        assert_eq!(
            text,
            "a".repeat(4095),
            "la coupe à une frontière de caractère rend les 4095 octets complets"
        );
    }

    /// Scenario « `buffer_capped` rend une réponse décodable comme l'originale »
    /// (`./http_body.sdd`, audit-5d) : serveur répondant `200` `application/json`
    /// `{"a":1}` ; `buffer_capped(response, 1000)` puis `.json::<Value>()` sur la
    /// réponse rendue conservent le statut et l'en-tête `content-type` et décodent le
    /// JSON ; un corps JSON invalide rend, au `.json()`, une `reqwest::Error`
    /// `is_decode()`.
    #[tokio::test]
    async fn scenario_buffer_capped_rend_une_reponse_decodable_comme_l_originale() {
        let stub = Stub::spawn(|path| match path {
            "/json" => with_content_type("application/json", br#"{"a":1}"#),
            _ => with_content_type("application/json", b"pas-du-json"),
        })
        .await;
        let client = reqwest::Client::new();

        let response = client
            .get(stub.url("/json"))
            .send()
            .await
            .expect("réponse de test reçue");
        let buffered = buffer_capped(response, 1000)
            .await
            .expect("un corps sous le plafond est reconstruit");
        assert_eq!(
            buffered.status(),
            reqwest::StatusCode::OK,
            "le statut est conservé"
        );
        assert_eq!(
            buffered
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/json"),
            "l'en-tête content-type est conservé"
        );
        let value: serde_json::Value = buffered
            .json()
            .await
            .expect("le JSON de la réponse rendue est décodé");
        assert_eq!(
            value,
            serde_json::json!({"a": 1}),
            "le JSON est décodé fidèlement"
        );

        let response = client
            .get(stub.url("/bad"))
            .send()
            .await
            .expect("réponse de test reçue");
        let buffered = buffer_capped(response, 1000)
            .await
            .expect("un corps sous le plafond est reconstruit");
        let outcome = buffered.json::<serde_json::Value>().await;
        let error = outcome.expect_err(
            "un corps JSON invalide rend une erreur reqwest::Error au décodage, comme une réponse ordinaire",
        );
        assert!(
            error.is_decode(),
            "l'erreur est une erreur de décodage reqwest : {error}"
        );
    }

    /// Scenario « `buffer_capped` refuse un corps trop gros » (`./http_body.sdd`,
    /// audit-5d) : serveur répondant avec un corps de 2000 octets,
    /// `buffer_capped(response, 1000)` rend `Err(BodyError::TooLarge)`.
    #[tokio::test]
    async fn scenario_buffer_capped_refuse_un_corps_trop_gros() {
        let raw = with_length(&vec![b'x'; 2000]);
        let stub = Stub::spawn(move |_| raw.clone()).await;
        let response = reqwest::Client::new()
            .get(stub.url("/"))
            .send()
            .await
            .expect("réponse de test reçue");
        let outcome = buffer_capped(response, 1000).await;
        assert!(
            matches!(outcome, Err(BodyError::TooLarge)),
            "un corps au-delà du plafond doit être refusé : {outcome:?}"
        );
    }

    /// `buffer_capped` conserve l'URL de la réponse d'origine (amendement audit-5d :
    /// `reqwest::ResponseBuilderExt::url()` sur le `http::Response::builder()`).
    #[tokio::test]
    async fn scenario_buffer_capped_conserve_l_url_de_la_reponse() {
        let raw = with_length(br#"{"a":1}"#);
        let stub = Stub::spawn(move |_| raw.clone()).await;
        let url = stub.url("/buffered");
        let response = reqwest::Client::new()
            .get(url.clone())
            .send()
            .await
            .expect("réponse de test reçue");
        let buffered = buffer_capped(response, 1000)
            .await
            .expect("un corps sous le plafond est reconstruit");
        assert_eq!(
            buffered.url(),
            &url,
            "l'URL de la réponse rendue est celle de la requête d'origine"
        );
    }
}
