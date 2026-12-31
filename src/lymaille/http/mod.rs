//! Surface REST+SSE des sessions interactives (`src/lymaille/http/mod.sdd`).
//!
//! Montage : la couche `lymaille` rend [`conversations_router`], que l'application
//! consommatrice merge elle-même dans son routeur (`app.merge(conversations_router(manager))`,
//! comme `me_router`/`tokens_router` — jamais par `resource_router`). Le préfixe
//! `/api/v1/lymaille` est figé ici, aucun chemin de conversation ne peut être servi ailleurs.
//!
//! Ces routes **ne sont pas des `MiryadResource`** : elles sont exemptées de la règle de parité
//! des surfaces (REST/MCP/OpenAPI) comme `/auth/*` (acté le 2026-11-03, DSD `DEC-25`), et
//! n'apparaissent donc pas dans l'OpenAPI générique. Tout droit passe pourtant par
//! `../identity.rs`, le `AuthPrincipal` du dual-auth (401 anonyme) et `rest::error` — aucune
//! décision d'accès propre ici, et jamais un identifiant d'utilisateur accepté du client : la
//! cible est toujours le `subject` de l'appelante.
//!
//! Cloisonnement : chaque handler relaie le `subject` du principal à `SessionManager`, qui ne
//! voit que les sessions de ce sujet ; la session d'un autre est un `404` indiscernable
//! d'une session absente.

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::extract::Extension;
use axum::extract::FromRef;
use axum::routing::delete;
use axum::routing::get;
use axum::routing::post;
use axum::routing::put;

use crate::auth::MiryadAuthState;
use crate::lymaille::interactive::manager::SessionManager;

pub(crate) mod routes;
mod sse;

mod memories;

/// Taille maximale d'un corps JSON sur cette surface (`Must` de la spec) : 64 Ko, posée ici —
/// le texte d'un message est borné plus fin par le handler (`32 Ko`).
const MAX_BODY_BYTES: usize = 64 * 1024;

/// Borne du corps des deux routes d'écriture de la mémoire (`POST /memories`,
/// `PUT /memories/{id}` — amendement 2026-12-23 de `./mod.sdd`) : 512 Ko au lieu de 64 Ko, pour
/// qu'un `body` de 65 536 caractères (`./memories.sdd`) passe, y compris en UTF-8 et échappé en
/// JSON. Posée par méthode sur ces deux routes (la couche méthode prime sur la couche routeur) ;
/// les autres routes gardent `MAX_BODY_BYTES`.
const MAX_MEMORY_BODY_BYTES: usize = 512 * 1024;

/// Borne du corps de `POST /conversations/{id}/messages` (amendement 0.11.0 images de
/// `./routes.sdd`, tâche 0.11.0 de `./mod.sdd`) : 32 Mio au lieu de 64 Ko, pour que les images
/// en base64 passent ; le texte reste borné à 32 Ko par le handler (`./routes.rs`). Posée par
/// méthode sur cette route (la couche méthode prime sur la couche routeur) ; les autres routes
/// gardent `MAX_BODY_BYTES`.
const MAX_MESSAGE_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Routeur des conversations interactives, à merger par l'application consommatrice (DSD
/// `FR-12`, `DEC-25`). `manager` est un `Extension` propre au routeur, jamais un état global ;
/// `S` est l'état de l'application, dont le `MiryadAuthState` est extrait pour l'extracteur
/// `AuthPrincipal` et les lectures d'état persisté (même borne que `me_router`).
///
/// Les seize routes servies, sous `/api/v1/lymaille` et nulle part ailleurs :
/// `POST /conversations` · `GET /conversations` · `POST /conversations/delete` ·
/// `POST /conversations/{id}/messages` ·
/// `GET /conversations/{id}/events` · `GET /conversations/{id}/history` ·
/// `POST /conversations/{id}/cancel` · `POST /conversations/{id}/resume` ·
/// `DELETE /conversations/{id}` · `POST /toolsets/{name}/activate` ·
/// `DELETE /toolsets/{name}/draft` · `GET /memories` · `POST /memories` ·
/// `GET /memories/{id}` · `PUT /memories/{id}` · `DELETE /memories/{id}`. Aucun slash final
/// n'est normalisé. Les cinq routes de mémoire servent la mémoire de l'utilisateur authentifié
/// (`./memories.sdd`, amendement #146 et « Création et modification » du 2026-12-23) ; leur
/// droit passe par le même `AuthPrincipal` et la même cloisonnement par `subject`. `POST
/// /conversations/delete` (0.14.0, `./routes.sdd`) supprime des sessions — le `DELETE
/// /conversations/{id}` reste une fermeture.
pub fn conversations_router<S>(manager: SessionManager) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new().nest(
        "/api/v1/lymaille",
        Router::new()
            .route(
                "/conversations",
                post(routes::create_conversation).get(routes::list_conversations),
            )
            // 0.14.0 (`./routes.sdd`) : la suppression par identifiants ou par ancienneté — le
            // segment statique `delete` l'emporte sur le paramètre `{id}` de matchit.
            .route("/conversations/delete", post(routes::delete_conversations))
            // Amendement 0.11.0 (images) : le corps de l'envoi de message porte sa propre borne
            // de 32 Mio (la couche posée ici prime sur la couche routeur de 64 Ko posée plus bas
            // — chaque `DefaultBodyLimitService` insère sa borne dans les extensions de la
            // requête, la dernière insertion l'emportant), pour que les images en base64 passent.
            // Le texte reste borné à 32 Ko par le handler ; les autres routes gardent la borne
            // routeur.
            .route(
                "/conversations/{id}/messages",
                post(routes::send_message).layer(DefaultBodyLimit::max(MAX_MESSAGE_BODY_BYTES)),
            )
            .route("/conversations/{id}/events", get(sse::events))
            .route("/conversations/{id}/history", get(routes::history))
            .route("/conversations/{id}/cancel", post(routes::cancel_conversation))
            .route("/conversations/{id}/resume", post(routes::resume_conversation))
            .route("/conversations/{id}", delete(routes::close_conversation))
            .route("/toolsets/{name}/activate", post(routes::activate_toolset_route))
            .route("/toolsets/{name}/draft", delete(routes::discard_draft_route))
            // Les deux routes d'écriture portent leur propre borne de 512 Ko (amendement
            // 2026-12-23 de `./mod.sdd`) : axum fusionne les `.route` d'un même chemin, et la
            // couche posée ici (interne à la couche routeur de 64 Ko posée plus bas — chaque
            // `DefaultBodyLimitService` insère sa borne dans les extensions de la requête, la
            // dernière insertion l'emportant) prime pour `POST` et `PUT`. Les autres routes
            // gardent la borne routeur.
            .route("/memories", get(memories::list_memories))
            .route(
                "/memories",
                post(memories::create_memory).layer(DefaultBodyLimit::max(MAX_MEMORY_BODY_BYTES)),
            )
            .route(
                "/memories/{id}",
                get(memories::read_memory).delete(memories::delete_memory),
            )
            .route(
                "/memories/{id}",
                put(memories::update_memory).layer(DefaultBodyLimit::max(MAX_MEMORY_BODY_BYTES)),
            )
            .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
            .layer(Extension(manager)),
    )
}

#[cfg(test)]
mod tests {
    //! Scénarios d'agrégation de `./mod.sdd` : table exacte des quinze routes servies, refus
    //! anonyme `401`, slash final non normalisé, corps borné à 64 Ko — sauf les deux routes
    //! d'écriture de la mémoire, bornées à 512 Ko (amendement 2026-12-23), et
    //! `POST /conversations/{id}/messages`, borné à 32 Mio (amendement 0.11.0 images).

    use super::conversations_router;
    use crate::lymaille::http::routes::fix;

    use axum::Router;
    use axum::body::Body;
    use axum::http::Method;
    use axum::http::Request;
    use axum::http::StatusCode;
    use axum::http::header::AUTHORIZATION;
    use axum::http::header::CONTENT_TYPE;
    use serde_json::json;
    use tower::ServiceExt;

    /// Le routeur monté sur son état d'auth (base de `setup`, jamais consultée par ces sondes).
    async fn mounted() -> (Router<()>, String) {
        let (db, _hub, manager) = fix::setup().await;
        let alice = fix::token_for(&db, "alice").await;
        let app = conversations_router(manager).with_state(fix::test_state(db));
        (app, alice)
    }

    async fn probe(
        app: Router<()>,
        method: Method,
        uri: &str,
        token: Option<&str>,
        body: Body,
    ) -> StatusCode {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder.body(body).expect("requete de sonde valide");
        app.oneshot(request).await.expect("le routeur repond").status()
    }

    /// Requête JSON authentifiée (`POST`/`PUT`) : `Content-Type: application/json`, même motif
    /// que `le_corps_est_borne_a_64_ko` — la borne de corps ne s'applique qu'aux corps JSON.
    fn json_request(method: Method, uri: &str, token: &str, body: Body) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .expect("requete JSON valide")
    }

    /// Scenario « les routes exactes existent, rien d'autre » (amendement #146 : treize routes ;
    /// « Création et modification » du 2026-12-23 : quinze routes) : les quinze routes
    /// (méthode comprise) appellent l'extracteur `AuthPrincipal` — une sonde anonyme y rend
    /// `401` — et aucune forme hors table n'atteint un handler (`404`/`405`, jamais `401`).
    #[tokio::test(flavor = "multi_thread")]
    async fn les_routes_exactes_existent_rien_dautre() {
        let (app, _alice) = mounted().await;
        let quinze: [(&str, &str); 15] = [
            ("POST", "/api/v1/lymaille/conversations"),
            ("GET", "/api/v1/lymaille/conversations"),
            ("POST", "/api/v1/lymaille/conversations/x1/messages"),
            ("GET", "/api/v1/lymaille/conversations/x1/events"),
            ("GET", "/api/v1/lymaille/conversations/x1/history"),
            ("POST", "/api/v1/lymaille/conversations/x1/cancel"),
            ("POST", "/api/v1/lymaille/conversations/x1/resume"),
            ("DELETE", "/api/v1/lymaille/conversations/x1"),
            ("POST", "/api/v1/lymaille/toolsets/ts/activate"),
            ("DELETE", "/api/v1/lymaille/toolsets/ts/draft"),
            ("GET", "/api/v1/lymaille/memories"),
            ("POST", "/api/v1/lymaille/memories"),
            ("GET", "/api/v1/lymaille/memories/x1"),
            ("PUT", "/api/v1/lymaille/memories/x1"),
            ("DELETE", "/api/v1/lymaille/memories/x1"),
        ];
        for (method, uri) in quinze {
            let status = probe(
                app.clone(),
                Method::from_bytes(method.as_bytes()).expect("méthode"),
                uri,
                None,
                Body::empty(),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} : route servie, principal exige"
            );
        }
        let hors_table: [(&str, &str); 6] = [
            ("PUT", "/api/v1/lymaille/conversations"),
            ("GET", "/api/v1/lymaille/conversations/x1/messages"),
            ("POST", "/api/v1/lymaille/conversations/x1/history"),
            ("DELETE", "/api/v1/lymaille/conversations/x1/events"),
            ("POST", "/api/v1/lymaille/toolsets/ts/draft"),
            ("GET", "/api/v1/lymaille/conversations/x1"),
        ];
        for (method, uri) in hors_table {
            let status = probe(
                app.clone(),
                Method::from_bytes(method.as_bytes()).expect("méthode"),
                uri,
                None,
                Body::empty(),
            )
            .await;
            assert_ne!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} : aucune route de la table ne correspond"
            );
        }
        let hors_prefixe = probe(app, Method::POST, "/conversations", None, Body::empty()).await;
        assert_eq!(
            hors_prefixe,
            StatusCode::NOT_FOUND,
            "rien n'est servi hors du préfixe figé"
        );
    }

    /// Scenario « un appel anonyme est refusé » : `POST /api/v1/lymaille/conversations` sans
    /// aucun matériau d'identité rend `401`.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_appel_anonyme_est_refuse() {
        let (app, _alice) = mounted().await;
        let status = probe(
            app,
            Method::POST,
            "/api/v1/lymaille/conversations",
            None,
            Body::empty(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "l'anonyme est refusé à la porte"
        );
    }

    /// Scenario « slash final non normalisé » : `GET /api/v1/lymaille/conversations/` n'est
    /// aucune route — `404`, ni une route de plus, ni un `401` d'extrapolation.
    #[tokio::test(flavor = "multi_thread")]
    async fn slash_final_non_normalise() {
        let (app, _alice) = mounted().await;
        let status = probe(
            app,
            Method::GET,
            "/api/v1/lymaille/conversations/",
            None,
            Body::empty(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "le slash final n'est pas normalisé"
        );
    }

    /// `Must` : corps borné à 64 Ko par `DefaultBodyLimit` posé ici — 70 Ko est refusé sans
    /// être jamais passé au `serde`. Le `RestError` n'a pas de variante `413` et la spec
    /// n'arbite pas ce code : le refus tombe dans la traduction `json_body`, le même `422` à
    /// texte fixe que tout corps invalide (écart signalé au rapport).
    #[tokio::test(flavor = "multi_thread")]
    async fn le_corps_est_borne_a_64_ko() {
        let (app, alice) = mounted().await;
        let padding = "p".repeat(70 * 1024);
        let body = Body::from(format!(r#"{{"context":"c1","padding":"{padding}"}}"#));
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/lymaille/conversations")
            .header(AUTHORIZATION, format!("Bearer {alice}"))
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .expect("requete valide");
        let status = app.oneshot(request).await.expect("le routeur repond").status();
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "le corps de 70 Ko est refusé"
        );
    }

    /// Scenario « un corps à la borne passe par le routeur monté » (amendement 2026-12-23 de
    /// `./mod.sdd`, case « Borne de corps » de `./memories.sdd`) : sur le routeur monté de
    /// `conversations_router` — avec ses couches, pas un routeur de test sans elles — un `body`
    /// de 65 536 caractères accentués passe par les deux routes d'écriture (`201` puis `200`),
    /// un corps de requête de plus de 512 Ko est refusé (`422`), et les routes hors mémoire
    /// restent bornées à 64 Ko.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_corps_a_la_borne_passe_par_le_routeur_monte() {
        let (app, alice) = mounted().await;
        // 65 536 caractères accentués : 131 072 octets en UTF-8 — au-delà de la borne de 64 Ko
        // des autres routes, sous la borne de 512 Ko des deux routes d'écriture.
        let grand_body = "é".repeat(65_536);
        let create_uri = "/api/v1/lymaille/memories?level=shared&reference=projet-1";
        let update_uri = "/api/v1/lymaille/memories/k?level=shared&reference=projet-1";

        let request = json_request(
            Method::POST,
            create_uri,
            &alice,
            Body::from(json!({ "id": "k", "title": "titre", "body": grand_body.clone() }).to_string()),
        );
        let status = app
            .clone()
            .oneshot(request)
            .await
            .expect("le routeur repond")
            .status();
        assert_eq!(
            status,
            StatusCode::CREATED,
            "le POST d'un corps de 65 536 caractères accentués rend 201"
        );

        let request = json_request(
            Method::PUT,
            update_uri,
            &alice,
            Body::from(json!({ "title": "titre", "body": grand_body }).to_string()),
        );
        let status = app
            .clone()
            .oneshot(request)
            .await
            .expect("le routeur repond")
            .status();
        assert_eq!(
            status,
            StatusCode::OK,
            "le PUT d'un corps de 65 536 caractères accentués rend 200"
        );

        let request = json_request(
            Method::POST,
            create_uri,
            &alice,
            Body::from(json!({ "id": "h", "title": "titre", "body": "é".repeat(300_000) }).to_string()),
        );
        let status = app
            .clone()
            .oneshot(request)
            .await
            .expect("le routeur repond")
            .status();
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "un corps de requête de plus de 512 Ko est refusé"
        );

        let padding = "p".repeat(70 * 1024);
        let request = json_request(
            Method::POST,
            "/api/v1/lymaille/conversations",
            &alice,
            Body::from(format!(r#"{{"context":"c1","padding":"{padding}"}}"#)),
        );
        let status = app.oneshot(request).await.expect("le routeur repond").status();
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "les routes hors mémoire restent bornées à 64 Ko"
        );
    }

    /// Amendement 0.11.0 (images) de `./routes.sdd` et tâche 0.11.0 de `./mod.sdd` : le corps
    /// de `POST /conversations/{id}/messages` a sa propre borne — 32 Mio au lieu de 64 Ko, pour
    /// que les images en base64 passent. Un corps d'image de plus de 64 Ko passe (202 sur un
    /// profil vision), un corps de plus de 32 Mio est refusé (422, le même texte fixe que tout
    /// corps invalide — `RestError` n'a pas de variante 413), et les autres routes gardent
    /// 64 Ko (verrouillé par `le_corps_est_borne_a_64_ko` ci-dessus).
    #[tokio::test(flavor = "multi_thread")]
    async fn le_corps_des_messages_a_sa_propre_borne_de_32_mio() {
        let (db, _hub, manager) = fix::setup().await;
        fix::profil_avec_vision(&db).await;
        let alice = fix::token_for(&db, "alice").await;
        let app = conversations_router(manager).with_state(fix::test_state(db));

        // Une conversation ouverte, pour un identifiant réel.
        let request = json_request(
            Method::POST,
            "/api/v1/lymaille/conversations",
            &alice,
            Body::from(json!({ "context": "c1" }).to_string()),
        );
        let response = app.clone().oneshot(request).await.expect("le routeur repond");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("corps lisible");
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("l'ouverture rend du JSON");
        let id = value["id"].as_str().expect("un id est rendu").to_owned();

        // Un corps de plus de 64 Ko (image de 100 Ko, ~137 Ko en base64) : il passe la borne
        // de 32 Mio de la route — l'image valide (profil vision) part en 202.
        let request = json_request(
            Method::POST,
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            Body::from(
                json!({
                    "text": "regarde",
                    "images": [{ "mediaType": "image/png", "data": fix::image_png_base64(100 * 1024) }],
                })
                .to_string(),
            ),
        );
        let status = app
            .clone()
            .oneshot(request)
            .await
            .expect("le routeur repond")
            .status();
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "un corps de plus de 64 Ko passe la borne de 32 Mio de la route des messages"
        );

        // Au-delà de 32 Mio : refusé (422, même texte fixe que tout corps invalide).
        let request = json_request(
            Method::POST,
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            Body::from("p".repeat(33 * 1024 * 1024)),
        );
        let status = app.oneshot(request).await.expect("le routeur repond").status();
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "un corps de plus de 32 Mio est refusé"
        );
    }
}
