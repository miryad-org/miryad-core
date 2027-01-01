//! Les 8 `Scenario` de `./routes.sdd` exercés par `tower::ServiceExt::oneshot` sur le même
//! montage que ./mod.rs (routeur + `Extension(manager)` + `DefaultBodyLimit`), SQLite
//! mémoire, provider scripté.

use super::activate_toolset_route;
use super::cancel_conversation;
use super::close_conversation;
use super::create_conversation;
use super::delete_conversations;
use super::discard_draft_route;
use super::effective_default;
use super::forward_token;
use super::history;
use super::history_events;
use super::list_conversations;
use super::render_history;
use super::resume_conversation;
use super::send_message;
use super::to_rest;
use crate::auth::AuthPrincipal;
use crate::auth::PrincipalSource;
use crate::lymaille::error::LymailleError;
use crate::lymaille::http::sse;
use crate::lymaille::interactive::hub::SubscriptionError;
use crate::lymaille::interactive::manager::SessionManager;

use crate::auth::MiryadAuthState;
use crate::auth::MockOidcClient;
use crate::auth::OidcIdentity;
use crate::lymaille::http::routes::fix;
use ::lymaille::SessionId;
use axum::Router;
use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::http::{Request, StatusCode};
use axum::response::IntoResponse as _;
use axum::routing::delete;
use axum::routing::get;
use axum::routing::post;
use fix::*;
use sea_orm::DatabaseConnection;
use serde_json::json;
use std::sync::Arc;
use tower::ServiceExt;

/// Le montage complet des handlers — miroir de `conversations_router` (l'agrégation exacte
/// est sous contrat de ./mod.rs, testée là-bas).
fn app(manager: SessionManager, db: DatabaseConnection) -> Router {
    app_on(manager, test_state(db))
}

/// Le même montage sur un état d'authentification fourni (le `MockOidcClient` de
/// `test_state` est configurable par appelant : branche Bearer des scénarios).
fn app_on(manager: SessionManager, state: MiryadAuthState) -> Router {
    Router::new()
        .nest(
            "/api/v1/lymaille",
            Router::new()
                .route(
                    "/conversations",
                    post(create_conversation).get(list_conversations),
                )
                .route("/conversations/{id}/messages", post(send_message))
                .route("/conversations/delete", post(delete_conversations))
                .route("/conversations/{id}/events", get(sse::events))
                .route("/conversations/{id}/history", get(history))
                .route("/conversations/{id}/cancel", post(cancel_conversation))
                .route("/conversations/{id}/resume", post(resume_conversation))
                .route("/conversations/{id}", delete(close_conversation))
                .route("/toolsets/{name}/activate", post(activate_toolset_route))
                .route("/toolsets/{name}/draft", delete(discard_draft_route)),
        )
        .layer(axum::Extension(manager))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .with_state(state)
}

async fn serve_json(app: Router, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = app.oneshot(request).await.expect("le routeur repond");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("corps lisible");
    let value = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            // les rendus d'erreur de `RestError` sont du texte porteur de code, pas du JSON
            Err(_cause) => serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()),
        }
    };
    (status, value)
}

async fn serve_raw(app: Router, request: Request<Body>) -> (StatusCode, Vec<u8>, Vec<String>) {
    let response = app.oneshot(request).await.expect("le routeur repond");
    let status = response.status();
    let headers = response
        .headers()
        .iter()
        .map(|(name, value)| format!("{name}: {}", value.to_str().unwrap_or("?")))
        .collect();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("corps lisible");
    (status, bytes.to_vec(), headers)
}

/// Réponse streaming (SSE) : statut lu, corps rendu comme flux de fragments UTF-8 — le
/// corps ne se lit jamais entier (`to_bytes` bouclerait sur un flux vivant).
async fn serve_stream(
    app: Router,
    request: Request<Body>,
) -> (StatusCode, impl futures::Stream<Item = String> + Unpin) {
    let response = app.oneshot(request).await.expect("le routeur repond");
    let status = response.status();
    (status, body_stream(response))
}

// ── Scénarios ────────────────────────────────────────────────────────────

/// Scenario « ouvrir puis envoyer rend 202 sans attendre » : provider lent (bloque),
/// l'ouverture rend la nature portée par le type, l'envoi revient `202` sans attendre la fin.
#[tokio::test(flavor = "multi_thread")]
async fn ouvrir_puis_envoyer_rend_202_sans_attendre() {
    let (db, _hub, hang, manager) = setup_with(hang_factory()).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    assert_eq!(body["kind"], json!("work"), "la nature vient du type : {body}");
    assert_eq!(
        body["agent_id"],
        json!("dev"),
        "l'agent est le defaut du type : {body}"
    );
    assert_eq!(body["context"], json!("c1"), "le contexte est rendu : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();

    let started = std::time::Instant::now();
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "bonjour" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "le tour est lance sans attente");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "le 202 n'a pas attendu le tour : {:?}",
        started.elapsed()
    );
    wait_entered(&hang).await;
    hang.release.add_permits(8);
}

/// Scenario « historique puis abonnement, mêmes types » (amendement historique complet, DSD
/// `DEC-30`) : après un tour terminé, l'historique rend dans l'ordre `user_message` puis
/// `turn_ended` (types exportés du flux SSE, teneurs passées au `Redactor`) ; l'abonnement au
/// flux puis un nouveau tour enchaînent sans trou de type. Le `tool_call_summary` du `Then`
/// est verrouillé au niveau du mapping (`l_historique_rend_les_trois_variantes_dans_l_ordre_persiste`) :
/// le provider scripté de la fixture n'émet pas d'appel d'outil.
#[tokio::test(flavor = "multi_thread")]
async fn historique_puis_abonnement_memes_types() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = body["id"].as_str().expect("id").to_owned();
    let session = SessionId::new(id.clone()).expect("id de session valide");
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "bonjour MARQUEUR-VISIBLE" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_state(&db, "alice", &session, |etat| etat.contains("reponse de tour")).await;

    let (status, history) = serve_json(
        app(manager.clone(), db.clone()),
        get_json(&format!("/api/v1/lymaille/conversations/{id}/history"), &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit");
    let events = history["events"].as_array().expect("evenements en tableau");
    assert!(!events.is_empty(), "l'historique porte la conversation");
    for event in events {
        let kind_type = event["kind"]["type"].as_str().expect("kind.type present");
        assert!(
            KNOWN_EVENT_TYPES.contains(&kind_type),
            "le type rendu est celui du flux SSE : {kind_type}"
        );
    }
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "turn_ended"],
        "l'historique rend le tour dans l'ordre de l'etat persiste : {events:?}"
    );
    assert_eq!(
        events[0]["kind"]["text"].as_str().expect("texte rendu"),
        "bonjour MARQUEUR-VISIBLE",
        "le message utilisateur est rendu, texte passe par le Redactor (aucun secret configure)"
    );
    assert_eq!(
        events[1]["kind"]["response"].as_str().expect("reponse rendue"),
        "reponse de tour",
        "la reponse d'assistant est rendue en turn_ended"
    );

    let (status, mut body) = serve_stream(
        app(manager.clone(), db.clone()),
        get_json(&format!("/api/v1/lymaille/conversations/{id}/events"), &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'abonnement suit l'historique");
    serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "la suite" }),
        ),
    )
    .await;
    let stream_text = read_until(&mut body, |text| text.contains("event: turn_ended")).await;
    assert!(
        stream_text.contains("event: turn_ended"),
        "le nouveau tour coule : {stream_text}"
    );
    let flux_type = extract_type(&stream_text);
    assert!(
        KNOWN_EVENT_TYPES.contains(&flux_type.as_str()),
        "les memes types traversent l'historique et le direct"
    );
}

/// Scenario « deux envois concurrents » : un tour actif, le second envoi est `409`.
#[tokio::test(flavor = "multi_thread")]
async fn deux_envois_concurrents() {
    let (db, _hub, hang, manager) = setup_with(hang_factory()).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = body["id"].as_str().expect("id").to_owned();
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "premier" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_entered(&hang).await;
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "second" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "un tour est deja actif");
    hang.release.add_permits(8);
}

/// Amendement 0.11.0 (images, `./routes.sdd`) : un envoi portant une image valide sur un profil
/// qui déclare vision rend `202` — le tour part avec l'image ; aucun refus ne vient de la route
/// (le refus de `lymaille` est le `Scenario` suivant).
#[tokio::test(flavor = "multi_thread")]
async fn un_envoi_avec_une_image_valide_rend_202() {
    let (db, _hub, manager) = setup().await;
    profil_avec_vision(&db).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({
                "text": "regarde",
                "images": [{ "mediaType": "image/png", "data": image_png_base64(20) }],
            }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "l'envoi avec une image valide part sans attente : {body}"
    );
}

/// Amendement 0.11.0 (images, `./routes.sdd`) : « un refus de `lymaille` : `422` portant son
/// identifiant » — une image refusée par `lymaille` (ici un profil sans vision) sort en `422`
/// dont le corps porte l'identifiant fixe du refus, jamais le contenu du message.
#[tokio::test(flavor = "multi_thread")]
async fn un_refus_lymaille_est_dit_avec_son_identifiant() {
    let (db, _hub, manager) = setup().await;
    // `setup` écrit le profil `qwen` SANS vision : `lymaille` refuse toute image.
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({
                "text": "regarde",
                "images": [{ "mediaType": "image/png", "data": image_png_base64(20) }],
            }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "le refus d'image est un 422 : {body}"
    );
    let texte = body.as_str().expect("le corps du 422 est un texte");
    assert!(
        texte.contains("the model profile does not declare vision"),
        "le 422 porte l'identifiant fixe du refus : {texte}"
    );
    assert!(
        !texte.contains("regarde"),
        "le 422 ne porte jamais le contenu du message : {texte}"
    );
}

/// Scenario « une panne d'assemblage d'un envoi avec image ne sort pas vers le client »
/// (`../interactive/manager.sdd`, amendement 0.11.0 ; contrat `./routes.sdd` : « toute autre
/// erreur, assemblage compris, sort à texte fixe ») : un envoi avec image dont l'assemblage
/// échoue en `InvalidDefinition` (ici l'agent `dev` désigne un profil absent du catalogue)
/// sort la réponse de `send` pour cette erreur — `422` à texte fixe, **sans son détail** ;
/// seul un refus des contrôles d'image porte son identifiant.
#[tokio::test(flavor = "multi_thread")]
async fn une_panne_d_assemblage_d_un_envoi_avec_image_ne_sort_pas_vers_le_client() {
    let (db, _hub, manager) = setup().await;
    // L'agent `dev` (agent par défaut du type `t`, autorisé) est réécrit avec un profil absent
    // du catalogue : `put_agent` ne contrôle pas son existence, la panne naît à l'assemblage.
    put_agent(&db, "alice", &agent_profil_inconnu("dev")).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({
                "text": "regarde",
                "images": [{ "mediaType": "image/png", "data": image_png_base64(20) }],
            }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "la panne d'assemblage est un 422 : {body}"
    );
    let texte = body.as_str().expect("le corps du 422 est un texte");
    assert!(
        texte.contains("invalid conversation definition"),
        "le 422 porte le texte fixe de `send` pour cette erreur : {texte}"
    );
    assert!(
        !texte.contains("profil-inconnu"),
        "le 422 ne porte jamais le détail interne de la panne : {texte}"
    );
    assert!(
        !texte.contains("regarde"),
        "le 422 ne porte jamais le contenu du message : {texte}"
    );
}

/// Amendement 0.11.0 (images, `./routes.sdd`) : « Base64 ou type invalides : `422` à texte
/// fixe » — un `data` non décodable en base64 standard est refusé à texte fixe, sans jamais
/// renvoyer le contenu reçu.
#[tokio::test(flavor = "multi_thread")]
async fn un_base64_invalide_est_refuse_a_texte_fixe() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({
                "text": "regarde",
                "images": [{ "mediaType": "image/png", "data": "pas!du!base64" }],
            }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "le base64 invalide est un 422 : {body}"
    );
    let texte = body.as_str().expect("le corps du 422 est un texte");
    assert!(
        texte.contains("invalid image data"),
        "le 422 porte le texte fixe du refus : {texte}"
    );
    assert!(
        !texte.contains("pas!du!base64"),
        "le 422 ne renvoie jamais le contenu reçu : {texte}"
    );
}

/// Amendement 0.11.0 (images, `./routes.sdd`) : « Base64 ou type invalides : `422` à texte
/// fixe » — un `mediaType` hors `image/png`/`image/jpeg`/`image/webp` est refusé à texte fixe.
#[tokio::test(flavor = "multi_thread")]
async fn un_media_type_invalide_est_refuse_a_texte_fixe() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({
                "text": "regarde",
                "images": [{ "mediaType": "image/gif", "data": image_png_base64(20) }],
            }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "le type d'image invalide est un 422 : {body}"
    );
    let texte = body.as_str().expect("le corps du 422 est un texte");
    assert!(
        texte.contains("invalid image media type"),
        "le 422 porte le texte fixe du refus : {texte}"
    );
}

/// Amendement 0.11.0 (images, `./routes.sdd`) : une liste `images` vide vaut un envoi texte —
/// `202` comme avant l'amendement, sans exigence de vision.
#[tokio::test(flavor = "multi_thread")]
async fn une_liste_images_vide_vaut_envoi_texte() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par contexte : {body}");
    let id = body["id"].as_str().expect("un id est rendu").to_owned();
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "bonjour", "images": [] }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "une liste vide vaut l'envoi texte : {body}"
    );
}

/// Scenario « la session d'un autre est introuvable » : `messages`, `cancel`, `resume`,
/// `DELETE` par `bob` rendent le même `404` qu'un identifiant inconnu.
#[tokio::test(flavor = "multi_thread")]
async fn la_session_d_un_autre_est_introuvable() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let bob = token_for(&db, "bob").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "la conversation d'alice est ouverte");
    let id = body["id"].as_str().expect("id").to_owned();

    // Ancrage des sondes positives : les mêmes routes, par la propriétaire, rendent leurs
    // statuts réels (jamais le `404` du trou de comportement).
    let base = format!("/api/v1/lymaille/conversations/{id}");
    for (suffixe, attendu) in [
        ("/messages", StatusCode::ACCEPTED),
        ("/cancel", StatusCode::OK),
        ("/resume", StatusCode::OK),
    ] {
        let (status, _) = serve_json(
            app(manager.clone(), db.clone()),
            post_json(&format!("{base}{suffixe}"), &alice, &json!({ "text": "a moi" })),
        )
        .await;
        assert_eq!(status, attendu, "alice chez elle : {suffixe}");
    }
    let (status, _, _) = serve_raw(app(manager.clone(), db.clone()), delete_empty(&base, &alice)).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "alice supprime chez elle");

    let routeur = app(manager.clone(), db.clone());
    let mut refus = Vec::new();
    for suffixe in ["/messages", "/cancel", "/resume"] {
        refus.push(
            serve_raw(
                routeur.clone(),
                post_json(&format!("{base}{suffixe}"), &bob, &json!({ "text": "x" })),
            )
            .await,
        );
    }
    refus.push(serve_raw(routeur, delete_empty(&base, &bob)).await);
    refus.push(
        serve_raw(
            app(manager, db.clone()),
            delete_empty("/api/v1/lymaille/conversations/s-inconnu", &bob),
        )
        .await,
    );
    let statuses: Vec<StatusCode> = refus.iter().map(|(status, _, _)| *status).collect();
    let bodies: Vec<Vec<u8>> = refus.iter().map(|(_, body, _)| body.clone()).collect();
    assert!(
        statuses.iter().all(|status| *status == StatusCode::NOT_FOUND),
        "les cinq refus sont des 404 : {statuses:?}"
    );
    assert!(
        bodies.windows(2).all(|pair| pair[0] == pair[1]),
        "les corps sont indiscernables"
    );
}

/// Scenario « le corps d'ouverture à l'ancienne est refusé » : `{ "kind": "work",
/// "agent_id": "a" }` (contrat d'avant R12), comme tout corps sans `context` ou à champ
/// inconnu, est `422`.
#[tokio::test(flavor = "multi_thread")]
async fn le_corps_d_ouverture_a_l_ancienne_est_refuse() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    for corps in [
        json!({ "kind": "work", "agent_id": "a" }),
        json!({}),
        json!({ "context": "c1", "inconnu": true }),
    ] {
        let (status, _) = serve_json(
            app(manager.clone(), db.clone()),
            post_json("/api/v1/lymaille/conversations", &alice, &corps),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "corps refuse : {corps}");
    }
}

/// Scenario « erreur sans fuite » : un envoi dont le texte porte un secret factice et qui
/// échoue ne rend jamais le secret.
#[tokio::test(flavor = "multi_thread")]
async fn erreur_sans_fuite() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = body["id"].as_str().expect("id").to_owned();
    let session = SessionId::new(id.clone()).expect("id valide");
    // Ancrage : la proprietaire envoie chez elle avant la fermeture (le 404 qui suit n'est
    // pas le statut par defaut du handler).
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "premier tour" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "alice envoie chez elle");
    wait_state(&db, "alice", &session, |etat| etat.contains("reponse de tour")).await;
    manager.close("alice", &session).await;

    let (status, rendu, _headers) = serve_raw(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            &alice,
            &json!({ "text": "MARQUEUR-SECRET-DANS-LE-CORPS" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "la session fermee est introuvable");
    let texte = String::from_utf8_lossy(&rendu).into_owned();
    assert!(
        !texte.contains("MARQUEUR-SECRET-DANS-LE-CORPS"),
        "la reponse d'erreur ne porte pas le texte envoye : {texte}"
    );
}

/// Scenario « le jeton Bearer est transmis, le cookie non » (volet mapping à la source) : le
/// gestionnaire n'a pas de trait espionnable (`SessionManager` est un type concret,
/// ./manager.rs est hors périmètre) ; l'extraction du matériau par source de principal est
/// verrouillée ici — `Some` pour `Bearer`, `None` pour cookie et token API. La branche `Some`
/// exercée de bout en bout par un vrai JWT validé par `MockOidcClient` est verrouillée par
/// `le_jeton_bearer_est_transmis_de_bout_en_bout`.
#[test]
fn le_jeton_bearer_est_transmis_le_cookie_non() {
    let bearer = AuthPrincipal {
        subject: "alice".to_owned(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::Bearer {
            jwt: "aaa.bbb.ccc".to_owned(),
        },
    };
    let cookie = AuthPrincipal {
        subject: "alice".to_owned(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::Session {
            id_token: "jwt-de-session".to_owned(),
        },
    };
    let api = AuthPrincipal {
        subject: "alice".to_owned(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::ApiToken { token_id: 1 },
    };
    assert_eq!(
        forward_token(&bearer.source).map(|token| (*token).clone()),
        Some("aaa.bbb.ccc".to_owned()),
        "le Bearer est transmis"
    );
    assert!(
        forward_token(&cookie.source).is_none(),
        "le cookie ne transmet rien"
    );
    assert!(
        forward_token(&api.source).is_none(),
        "le token API ne transmet rien"
    );
}

/// Scenario « le jeton Bearer est transmis, le cookie non » (volet end-to-end, clôture R12 —
/// le `SessionManager` concret n'est pas espionnable) : un envoi porté par un JWT Bearer
/// validé de bout en bout — extracteur dual (`src/auth/dual.rs`), `MockOidcClient` configuré,
/// `PrincipalSource::Bearer` réel, jamais fabriqué par le test — atteint le handler et lance
/// le tour (`202`, état persisté). La branche `Some` de `forward_token` est ainsi exercée en
/// situation par `send_message` ; le mapping (`Some` par Bearer, `None` par cookie et token
/// API) reste verrouillé à la source par `le_jeton_bearer_est_transmis_le_cookie_non`.
#[tokio::test(flavor = "multi_thread")]
async fn le_jeton_bearer_est_transmis_de_bout_en_bout() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ouverture par token API : {body}");
    let id = body["id"].as_str().expect("id").to_owned();
    let session = SessionId::new(id.clone()).expect("id de session valide");

    // Un seul appel JWT par état : le résultat de `MockOidcClient::with_bearer_result` est
    // rendu une fois (`src/auth/oidc.rs`). L'identité rendue porte l'`id_token` = le JWT reçu,
    // matériau que l'extracteur dépose dans `PrincipalSource::Bearer` et que `forward_token`
    // relaie en `Some`.
    let jwt = "aaa.bbb.ccc";
    let state = MiryadAuthState {
        oidc_client: Arc::new(MockOidcClient::with_bearer_result(Ok(OidcIdentity {
            id_token: jwt.to_owned(),
            subject: "alice".to_owned(),
            email: None,
            preferred_username: None,
        }))),
        ..test_state(db.clone())
    };
    let (status, body) = serve_json(
        app_on(manager.clone(), state),
        post_json(
            &format!("/api/v1/lymaille/conversations/{id}/messages"),
            jwt,
            &json!({ "text": "bonjour porteur" }),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "l'envoi passe par un JWT verifie de bout en bout : {body}"
    );
    wait_state(&db, "alice", &session, |etat| etat.contains("bonjour porteur")).await;
}

/// Scenario « activer son brouillon » : le toolset privé d'alice portant un brouillon est
/// promu par `POST /toolsets/{name}/activate`, rapport rendu.
#[tokio::test(flavor = "multi_thread")]
async fn activer_son_brouillon() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let alice_id = user_id(&db, "alice").await;
    put_toolset_draft(&db, alice_id, "ts_prive", "1.0.0", "2.0.0").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json("/api/v1/lymaille/toolsets/ts_prive/activate", &alice, &json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "le brouillon est promu : {body}");
    assert_eq!(body["name"], json!("ts_prive"));
    assert_eq!(body["version"], json!("2.0.0"));
    assert_eq!(body["previous_version"], json!("1.0.0"));
}

// ── Issue #144 : option `scripts` de l'historique ─────────────────────────

/// Fixture de la session de l'issue #144 : un tour dont le message d'assistant porte un
/// `ToolCall` `rhai_pad` — l'argument `script` contient un secret connu du `Redactor` — suivi
/// de son `Message::ToolResult`, puis la réponse finale du tour.
fn session_rhai_pad() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-scripts",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    {
                        "id": "call-1",
                        "name": "rhai_pad",
                        "arguments": { "script": "let cle = \"SECRET-CONNU-DU-REDACTEUR\";" }
                    }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "rhai_pad",
                "content": "valeur SECRET-CONNU-DU-REDACTEUR terminee",
                "original_chars": null
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Persiste un état de fixture chez alice pour que la route de lecture (`history`) le relise :
/// la route charge l'état persisté via l'état d'authentification, la fixture bâtit l'état à la
/// main (l'état amont n'a pas de pousseur de message public).
async fn persister_chez_alice(db: &DatabaseConnection, state: &::lymaille::SessionState) {
    use crate::lymaille::store::LymailleStores;
    use ::lymaille::SessionStore as _;
    LymailleStores::new(db.clone(), "alice".to_owned())
        .sessions()
        .save(state)
        .await
        .expect("l'état de fixture se persiste");
}

/// Scenario « l'historique avec scripts=true rend le source et le résultat d'un `rhai_pad`,
/// expurgés (issue #144) » : au niveau du mapping (`render_history_scripts` et un `Redactor`
/// portant le secret déclaré — la route de lecture n'a pas la liste des secrets de la session,
/// `Must` de `./routes.sdd`), le `tool_call_summary` de l'appel `rhai_pad` est suivi d'un
/// événement `script` dont `script` et `result` sont ceux de l'état, le secret masqué ; `agent`
/// est celui de la session, `duration_ms` vaut `0`, `error` est absent. Au niveau HTTP, la même
/// session persistée sert le même événement via `GET …/history?scripts=true` (câblage de
/// l'option) ; sans secret déclaré, le script et le résultat sont ceux de l'état tels quels.
#[tokio::test(flavor = "multi_thread")]
async fn l_historique_avec_scripts_true_rend_le_source_et_le_resultat_d_un_rhai_pad_expurges() {
    let state = session_rhai_pad();
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("SECRET-CONNU-DU-REDACTEUR")
        .expect("le secret de fixture est assez long");
    let rendu = super::render_history_scripts(&state, &redactor, effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "rhai_pad",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "script",
                    "agent": "dev",
                    "script": "let cle = \"*redacted secret*\";",
                    "script_truncated": false,
                    "duration_ms": 0,
                    "result": "valeur *redacted secret* terminee",
                    "truncated": false,
                    "error": null
                }
            },
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "reponse"
                }
            }
        ]),
        "l'événement tool_call_summary est suivi du script relu de l'état, expurgé"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json(
            "/api/v1/lymaille/conversations/s-scripts/history?scripts=true",
            &alice,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique avec l'option se relit : {body}"
    );
    let events = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "script", "turn_ended"],
        "l'option rend le script apres l'appel rhai_pad : {events:?}"
    );
    let script = &events[2]["kind"];
    assert_eq!(script["agent"], json!("dev"), "l'agent est celui de la session");
    assert_eq!(
        script["duration_ms"],
        json!(0),
        "la duree n'est pas conservee dans l'etat persiste"
    );
    assert!(
        script["error"].is_null(),
        "l'etat ne distingue pas l'echec : {script}"
    );
    assert_eq!(
        script["script"],
        json!("let cle = \"SECRET-CONNU-DU-REDACTEUR\";"),
        "sans secret declare, la route rend le script de l'etat (limite du Must)"
    );
    assert_eq!(
        script["result"],
        json!("valeur SECRET-CONNU-DU-REDACTEUR terminee"),
        "sans secret declare, la route rend le resultat de l'etat (limite du Must)"
    );
}

/// Scenario « sans l'option, l'historique reste muet sur les scripts (issue #144) » : la même
/// session — au niveau du mapping, le rendu sans l'option est strictement celui d'avant
/// l'amendement (aucun événement `script`, le `tool_call_summary` seul pour l'appel) ; au
/// niveau HTTP, `GET …/history` et `GET …/history?scripts=false` servent la même réponse, sans
/// aucun événement `script`.
#[tokio::test(flavor = "multi_thread")]
async fn sans_l_option_l_historique_reste_muet_sur_les_scripts() {
    let state = session_rhai_pad();
    let json = serde_json::to_value(super::render_history(
        &state,
        &::lymaille::Redactor::new(),
        effective_default(),
    ))
    .expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "rhai_pad",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-scripts",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "reponse"
                }
            }
        ]),
        "sans l'option, le rendu est strictement celui d'avant l'amenement"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let routeur = app(manager, db);
    let uri = "/api/v1/lymaille/conversations/s-scripts/history";
    let (status, sans, _) = serve_raw(routeur.clone(), get_json(uri, &alice)).await;
    let (status_faux, avec, _) = serve_raw(routeur, get_json(&format!("{uri}?scripts=false"), &alice)).await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit");
    assert_eq!(status_faux, StatusCode::OK, "scripts=false se relit");
    assert_eq!(sans, avec, "scripts=false est exactement l'absence de l'option");
    let rendu: serde_json::Value = serde_json::from_slice(&sans).expect("l'historique se parse");
    let types: Vec<&str> = rendu["events"]
        .as_array()
        .expect("evenements en tableau")
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "turn_ended"],
        "aucun evenement script sans l'option : {types:?}"
    );
}

/// Scenario « l'option ne livre que `rhai_pad` et refuse une valeur invalide (issue #144) » : un
/// message d'assistant portant un `ToolCall` d'un autre outil, avec arguments et résultat —
/// `GET …/history?scripts=true` rend un `tool_call_summary` sans `script` ni argument, et
/// `GET …/history?scripts=oui` rend `422`.
#[tokio::test(flavor = "multi_thread")]
async fn l_option_ne_livre_que_rhai_pad_et_refuse_une_valeur_invalide() {
    let (db, _hub, manager) = setup().await;
    let state = state_history_fixture(
        "s-autre-outil",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    {
                        "id": "call-9",
                        "name": "lookup",
                        "arguments": { "cle": "ARGUMENT-PRIVE" }
                    }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-9",
                "tool": "lookup",
                "content": "CONTENU-PRIVE",
                "original_chars": null
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    );
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let uri = "/api/v1/lymaille/conversations/s-autre-outil/history";

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json(&format!("{uri}?scripts=true"), &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'option se relit : {body}");
    let events = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "turn_ended"],
        "un autre outil ne rend aucun script : {events:?}"
    );
    let texte = body.to_string();
    assert!(
        !texte.contains("ARGUMENT-PRIVE"),
        "les arguments des autres outils ne sortent jamais : {texte}"
    );
    assert!(
        !texte.contains("CONTENU-PRIVE"),
        "le contenu de leurs ToolResult ne sort jamais : {texte}"
    );

    let (status, _) = serve_json(app(manager, db), get_json(&format!("{uri}?scripts=oui"), &alice)).await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "une valeur non booleenne est refusee"
    );
}

// ── Tâches #151/#152 (2026-12-24, `lymaille` 0.7.5) : `outcome` du `Script` relu et
//    événements `Skill` reconstruits ─────────────────────────────────────────

/// Fixture des tâches #151/#152 : un tour portant trois appels `skill` — une liste
/// (arguments vides), un chargement (`name`) et une recherche (`query`) — chacun suivi de son
/// `Message::ToolResult` portant un `outcome` (durée, sans erreur). Les contenus portent un
/// secret connu du `Redactor` pour l'assertion d'expurgation.
fn session_skill() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-skill",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-l", "name": "skill", "arguments": {} },
                    { "id": "call-c", "name": "skill", "arguments": { "name": "deploy" } },
                    { "id": "call-r", "name": "skill", "arguments": { "query": "sauvegarde" } }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-l",
                "tool": "skill",
                "content": "skills: deploy SECRET-CONNU-DU-REDACTEUR",
                "original_chars": null,
                "outcome": { "duration_ms": 12 }
            },
            {
                "role": "tool_result",
                "call_id": "call-c",
                "tool": "skill",
                "content": "corps du skill SECRET-CONNU-DU-REDACTEUR",
                "original_chars": null,
                "outcome": { "duration_ms": 5 }
            },
            {
                "role": "tool_result",
                "call_id": "call-r",
                "tool": "skill",
                "content": "deploy SECRET-CONNU-DU-REDACTEUR",
                "original_chars": null,
                "outcome": { "duration_ms": 7 }
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Le rendu exact attendu de la fixture `session_skill` avec `?scripts=true` et un `Redactor`
/// portant le secret déclaré : chaque appel `skill` est suivi de l'événement `Skill` reconstruit
/// — `result` pour la liste et la recherche, **rien** pour le chargement — masqué ; `agent` est
/// celui de la session.
fn skill_rendu_attendu() -> serde_json::Value {
    json!([
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "tool_call_summary",
                "turn": 1,
                "tool": "skill",
                "call_id": "call-l",
                "has_result": true
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "skill",
                "agent": "dev",
                "form": "list",
                "result": "skills: deploy *redacted secret*"
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "tool_call_summary",
                "turn": 1,
                "tool": "skill",
                "call_id": "call-c",
                "has_result": true
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "skill",
                "agent": "dev",
                "form": "load",
                "name": "deploy"
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "tool_call_summary",
                "turn": 1,
                "tool": "skill",
                "call_id": "call-r",
                "has_result": true
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "skill",
                "agent": "dev",
                "form": "search",
                "query": "sauvegarde",
                "result": "deploy *redacted secret*"
            }
        },
        {
            "session": "s-skill",
            "at": state_at_rfc3339(),
            "kind": {
                "type": "turn_ended",
                "turn": 1,
                "outcome": "valid",
                "response": "reponse"
            }
        }
    ])
}

/// Tâches #151/#152 (2026-12-24) : avec `?scripts=true`, chaque appel `skill` persisté est
/// suivi d'un événement `Skill` reconstruit des arguments de l'appel et de son résultat —
/// `result` pour une liste ou une recherche, **rien** pour un chargement — masqué et borné
/// comme un script ; `agent` est celui de la session. Au niveau HTTP, la session persistée
/// (avec ses `outcome`) sert les mêmes événements via `GET …/history?scripts=true`.
#[tokio::test(flavor = "multi_thread")]
async fn l_option_scripts_true_rend_un_skill_apres_chaque_appel_skill() {
    let state = session_skill();
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("SECRET-CONNU-DU-REDACTEUR")
        .expect("le secret de fixture est assez long");
    let rendu = super::render_history_scripts(&state, &redactor, effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    assert_eq!(
        json,
        skill_rendu_attendu(),
        "chaque appel skill est suivi du skill relu, expurgé ; un chargement ne rend aucun résultat"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json(
            "/api/v1/lymaille/conversations/s-skill/history?scripts=true",
            &alice,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique avec l'option se relit : {body}"
    );
    let events = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec![
            "user_message",
            "tool_call_summary",
            "skill",
            "tool_call_summary",
            "skill",
            "tool_call_summary",
            "skill",
            "turn_ended"
        ],
        "l'option rend un skill apres chaque appel skill, outcome compris : {events:?}"
    );
}

/// Tâches #151/#152 (2026-12-24) : le `Script` relu porte `duration_ms` et `error` tirés de
/// l'`outcome` du `Message::ToolResult` ; absent (états antérieurs), il reste `0` et `None`,
/// comme avant. Un échec porte l'erreur masquée de l'`outcome`.
#[test]
fn le_script_relu_porte_la_duree_et_l_erreur_de_l_outcome() {
    let state = state_history_fixture(
        "s-outcome",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-ok", "name": "rhai_pad", "arguments": { "script": "1 + 1" } },
                    { "id": "call-ko", "name": "rhai_pad", "arguments": { "script": "boom()" } }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-ok",
                "tool": "rhai_pad",
                "content": "2",
                "original_chars": null,
                "outcome": { "duration_ms": 42 }
            },
            {
                "role": "tool_result",
                "call_id": "call-ko",
                "tool": "rhai_pad",
                "content": "runtime error: boom",
                "original_chars": null,
                "outcome": { "duration_ms": 7, "error": "runtime error: boom" }
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    );
    let rendu = super::render_history_scripts(&state, &::lymaille::Redactor::new(), effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    let evenements = json.as_array().expect("un tableau d'événements");
    let scripts: Vec<&serde_json::Value> = evenements
        .iter()
        .filter(|event| event["kind"]["type"] == json!("script"))
        .collect();
    assert_eq!(
        scripts.len(),
        2,
        "les deux appels rhai_pad rendent un script : {json}"
    );
    assert_eq!(
        scripts[0]["kind"]["duration_ms"],
        json!(42),
        "la durée vient de l'outcome : {}",
        scripts[0]
    );
    assert!(
        scripts[0]["kind"]["error"].is_null(),
        "sans erreur dans l'outcome, `error` reste null : {}",
        scripts[0]
    );
    assert_eq!(
        scripts[1]["kind"]["duration_ms"],
        json!(7),
        "la durée vient de l'outcome : {}",
        scripts[1]
    );
    assert_eq!(
        scripts[1]["kind"]["error"],
        json!("runtime error: boom"),
        "l'erreur vient de l'outcome : {}",
        scripts[1]
    );
}

/// Tâches #151/#152 (2026-12-24) : sans l'option, le rendu reste strictement celui d'avant —
/// la même fixture `skill` ne rend aucun événement `skill` (les trois appels restent de
/// simples `tool_call_summary`). Le chemin sans option est `history_events`, qui ferme
/// `render_history` sur un redacteur sans secret : le rendu mapping est le chemin lui-même.
#[test]
fn sans_l_option_aucun_skill_n_est_rendu() {
    let state = session_skill();
    let json = serde_json::to_value(super::render_history(
        &state,
        &::lymaille::Redactor::new(),
        effective_default(),
    ))
    .expect("le rendu sérialise");
    let types: Vec<&str> = json
        .as_array()
        .expect("un tableau d'événements")
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec![
            "user_message",
            "tool_call_summary",
            "tool_call_summary",
            "tool_call_summary",
            "turn_ended"
        ],
        "sans l'option, aucun skill n'est rendu : {types:?}"
    );
}

/// Fixture de la session du `Scenario` « le message d'images des outils n'ouvre pas de tour »
/// (tâche 0.13.0) : message d'utilisateur, appel d'outil, résultat, message `user` ajouté par
/// `lymaille` (texte fixe `[images rendues par les outils]`, avec des images), texte de
/// l'assistant.
fn session_images_outils() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-images",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": { "cle": "x" } }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "lookup",
                "content": "res",
                "original_chars": null
            },
            {
                "role": "user",
                "content": "[images rendues par les outils]",
                "images": [
                    { "id": "img-1", "media_type": "image/png", "bytes": 4096 }
                ]
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Scenario « le message d'images des outils n'ouvre pas de tour » (tâche 0.13.0) : le message
/// que `lymaille` ajoute pour porter les images rendues par les appels d'outils du tour est
/// **muet** — il n'ouvre pas de tour : un seul `user_message`, un seul tour numéroté `1`, un
/// seul `turn_ended` en dernier. Un message d'utilisateur qui commence par ce texte **sans**
/// porter d'image n'est pas celui de l'amont : il reste un `user_message`. Au niveau HTTP, la
/// même session persistée sert le même rendu via `GET …/history`.
#[tokio::test(flavor = "multi_thread")]
async fn le_message_d_images_des_outils_n_ouvre_pas_un_tour() {
    let state = session_images_outils();
    let json = serde_json::to_value(render_history(
        &state,
        &::lymaille::Redactor::new(),
        effective_default(),
    ))
    .expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-images",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-images",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-images",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "reponse"
                }
            }
        ]),
        "le message d'images des outils est muet : un seul user_message, un tour numéroté 1, \
         un seul turn_ended en dernier : {json}"
    );

    // Le même texte sans image portée n'est pas le message de l'amont : il reste un
    // `user_message` (et ouvre un tour).
    let sans_image = state_history_fixture(
        "s-images-sans",
        json!([
            {
                "role": "user",
                "content": "[images rendues par les outils] mais sans image portee"
            }
        ]),
    );
    let json = serde_json::to_value(render_history(
        &sans_image,
        &::lymaille::Redactor::new(),
        effective_default(),
    ))
    .expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-images-sans",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "user_message",
                    "turn": 1,
                    "text": "[images rendues par les outils] mais sans image portee"
                }
            }
        ]),
        "un message qui commence par le texte sans porter d'image reste un user_message"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json("/api/v1/lymaille/conversations/s-images/history", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit : {body}");
    let evenements = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = evenements
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "turn_ended"],
        "au niveau HTTP, le message d'images des outils est muet : {evenements:?}"
    );
    assert_eq!(
        evenements[0]["kind"]["turn"],
        json!(1),
        "le tour porte le numéro 1 : {evenements:?}"
    );
}

/// Fixture de la session du `Scenario` « un appel d'inspection se relit marqué » (tâche
/// 0.13.0) : message d'assistant portant un `ToolCall` `rhai_prod_inspect` (argument `script`)
/// et son résultat.
fn session_inspection() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-inspection",
        json!([
            { "role": "user", "content": "inspecte" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    {
                        "id": "call-insp",
                        "name": "rhai_prod_inspect",
                        "arguments": { "script": "let cle = \"SECRET-CONNU-DU-REDACTEUR\";" }
                    }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-insp",
                "tool": "rhai_prod_inspect",
                "content": "valeur SECRET-CONNU-DU-REDACTEUR terminee",
                "original_chars": null
            },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Scenario « un appel d'inspection se relit marqué » (tâche 0.13.0) : avec `?scripts=true`,
/// le `tool_call_summary` d'un appel `rhai_prod_inspect` est suivi d'un `script` comme pour
/// `rhai_pad` — mêmes masquage et bornes — avec `inspection: true` ; sans l'option, aucun
/// `script`. Au niveau HTTP, la même session persistée sert le même événement via
/// `GET …/history?scripts=true`.
#[tokio::test(flavor = "multi_thread")]
async fn un_appel_d_inspection_se_relit_marque() {
    let state = session_inspection();
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("SECRET-CONNU-DU-REDACTEUR")
        .expect("le secret de fixture est assez long");
    let rendu = super::render_history_scripts(&state, &redactor, effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-inspection",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "inspecte" }
            },
            {
                "session": "s-inspection",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "rhai_prod_inspect",
                    "call_id": "call-insp",
                    "has_result": true
                }
            },
            {
                "session": "s-inspection",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "script",
                    "agent": "dev",
                    "script": "let cle = \"*redacted secret*\";",
                    "script_truncated": false,
                    "duration_ms": 0,
                    "result": "valeur *redacted secret* terminee",
                    "truncated": false,
                    "error": null,
                    "inspection": true
                }
            },
            {
                "session": "s-inspection",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "reponse"
                }
            }
        ]),
        "l'appel d'inspection se relit en script marqué, masqué comme un rhai_pad : {json}"
    );

    // Un appel `rhai_pad` ordinaire ne porte pas la marque : `inspection` vaut false et
    // disparaît du JSON (`skip_serializing_if`).
    let pad = session_rhai_pad();
    let rendu = super::render_history_scripts(&pad, &redactor, effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    let script = json
        .as_array()
        .expect("un tableau d'événements")
        .iter()
        .find(|event| event["kind"]["type"] == json!("script"))
        .expect("le rhai_pad rend un script");
    assert!(
        script["kind"].get("inspection").is_none(),
        "un rhai_pad ordinaire n'est pas une inspection : {}",
        script["kind"]
    );

    // Sans l'option, aucun `script` n'apparaît pour l'appel d'inspection.
    let rendu = render_history(&state, &::lymaille::Redactor::new(), effective_default());
    let json = serde_json::to_value(rendu).expect("le rendu sérialise");
    let types: Vec<&str> = json
        .as_array()
        .expect("un tableau d'événements")
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "turn_ended"],
        "sans l'option, aucun script n'est rendu : {types:?}"
    );
}

/// Le même `Scenario` « un appel d'inspection se relit marqué » au niveau HTTP : la session
/// persistée de l'appelante sert, via `GET …/history?scripts=true`, le `tool_call_summary`
/// suivi d'un `script` marqué `inspection: true`.
#[tokio::test(flavor = "multi_thread")]
async fn un_appel_d_inspection_se_relit_marque_au_niveau_http() {
    let state = session_inspection();
    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json(
            "/api/v1/lymaille/conversations/s-inspection/history?scripts=true",
            &alice,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique avec l'option se relit : {body}"
    );
    let evenements = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = evenements
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "tool_call_summary", "script", "turn_ended"],
        "au niveau HTTP, l'appel d'inspection se relit marqué : {evenements:?}"
    );
    assert_eq!(
        evenements[2]["kind"]["inspection"],
        json!(true),
        "le script relu porte la marque d'inspection : {}",
        evenements[2]
    );
}

/// Scenario « l'historique rend le raisonnement avant la réponse » (tâche « Raisonnement
/// dans l'historique », 2026-12-23) : un message d'assistant persisté portant un raisonnement
/// et un texte rend, au niveau du mapping, un `reasoning_delta` du même tour **avant** le
/// `turn_ended` ; un message sans raisonnement n'en produit aucun. Au niveau HTTP, la même
/// session sert les mêmes événements via `GET …/history`.
#[tokio::test(flavor = "multi_thread")]
async fn l_historique_rend_le_raisonnement_avant_la_reponse() {
    let state = state_history_fixture(
        "s-raisonnement",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": { "emitter": "m1", "text": "pense" },
                "tool_calls": []
            }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-raisonnement",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-raisonnement",
                "at": state_at_rfc3339(),
                "kind": { "type": "reasoning_delta", "turn": 1, "text": "pense" }
            },
            {
                "session": "s-raisonnement",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "voila"
                }
            }
        ]),
        "le reasoning_delta du même tour précède le turn_ended"
    );

    // Un message sans raisonnement n'en produit aucun.
    let sans = state_history_fixture(
        "s-sans-raisonnement",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": null,
                "tool_calls": []
            }
        ]),
    );
    let rendu = serde_json::to_string(&history_events(&sans)).expect("le rendu sérialise");
    assert!(
        !rendu.contains("reasoning_delta"),
        "un message sans raisonnement n'en produit aucun : {rendu}"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json("/api/v1/lymaille/conversations/s-raisonnement/history", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit : {body}");
    let events = body["events"].as_array().expect("evenements en tableau");
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["kind"]["type"].as_str().expect("kind.type present"))
        .collect();
    assert_eq!(
        types,
        vec!["user_message", "reasoning_delta", "turn_ended"],
        "la route sert le reasoning_delta avant la réponse : {events:?}"
    );
}

/// Scenario « la durée revient avec l'historique » (tâche « 0.15.0 durée du raisonnement dans
/// l'historique », `./routes.sdd`, `lymaille` 0.12.0) : le `reasoning_delta` relu porte la durée
/// persistée du raisonnement (`duration_ms`) ; un raisonnement sans durée portée ne rend pas la
/// clé. Au niveau HTTP, la même session persistée sert les mêmes événements.
#[tokio::test(flavor = "multi_thread")]
async fn la_duree_du_raisonnement_revient_avec_l_historique() {
    let state = state_history_fixture(
        "s-duree-raisonnement",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "un",
                "reasoning": { "emitter": "m1", "text": "longtemps", "duration_ms": 1500 },
                "tool_calls": []
            },
            {
                "role": "assistant",
                "content": "deux",
                "reasoning": { "emitter": "m1", "text": "encore" },
                "tool_calls": []
            }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu sérialise");
    let deltas: Vec<&serde_json::Value> = json
        .as_array()
        .expect("le rendu est un tableau")
        .iter()
        .filter(|event| event["kind"]["type"] == json!("reasoning_delta"))
        .collect();
    assert_eq!(deltas.len(), 2, "les deux raisonnements sont rendus : {json}");
    assert_eq!(
        deltas[0]["kind"]["duration_ms"],
        json!(1500),
        "le premier reasoning_delta porte la durée persistée : {}",
        deltas[0]
    );
    assert!(
        deltas[1]["kind"].get("duration_ms").is_none(),
        "le second, dont le raisonnement ne porte pas de durée, n'a pas la clé : {}",
        deltas[1]
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json(
            "/api/v1/lymaille/conversations/s-duree-raisonnement/history",
            &alice,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit : {body}");
    let events = body["events"].as_array().expect("evenements en tableau");
    let rendus: Vec<&serde_json::Value> = events
        .iter()
        .filter(|event| event["kind"]["type"] == json!("reasoning_delta"))
        .collect();
    assert_eq!(
        rendus.len(),
        2,
        "la route sert les deux raisonnements : {events:?}"
    );
    assert_eq!(
        rendus[0]["kind"]["duration_ms"],
        json!(1500),
        "la route sert la durée persistée du premier raisonnement : {}",
        rendus[0]
    );
    assert!(
        rendus[1]["kind"].get("duration_ms").is_none(),
        "la route ne sert pas la clé du second : {}",
        rendus[1]
    );
}

/// Fixture du Scenario « le `turn_ended` ferme le tour, après ses appels » (tâche « Fin de
/// tour », 2026-12-23) : un tour dont le dernier texte non vide est porté par un message qui a
/// aussi un appel d'outil, suivi de son résultat et d'une réponse vide.
fn state_fin_apres_appels() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-fin-apres-appels",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "texte",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": {} }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "lookup",
                "content": "contenu",
                "original_chars": null
            },
            { "role": "assistant", "content": "", "reasoning": null, "tool_calls": [] }
        ]),
    )
}

/// Variante pure de la fixture précédente : aucune réponse vide ne suit le message à appels.
fn state_fin_pur() -> ::lymaille::SessionState {
    state_history_fixture(
        "s-fin-pur",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "texte",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": {} }
                ]
            }
        ]),
    )
}

/// Scenario « le `turn_ended` ferme le tour, après ses appels » (tâche « Fin de tour »,
/// 2026-12-23) : un tour dont le dernier texte non vide est porté par un message qui a aussi
/// des appels d'outil, suivi d'une réponse vide, rend ce texte en `text_delta` à sa place,
/// puis les `tool_call_summary`, et `turn_ended` (`response` vide) est le **dernier**
/// événement du tour — le client ne perd plus les appels au rechargement.
#[tokio::test(flavor = "multi_thread")]
async fn le_turn_ended_ferme_le_tour_apres_ses_appels() {
    let state = state_fin_apres_appels();
    let json = serde_json::to_value(history_events(&state)).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-fin-apres-appels",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-fin-apres-appels",
                "at": state_at_rfc3339(),
                "kind": { "type": "text_delta", "turn": 1, "text": "texte" }
            },
            {
                "session": "s-fin-apres-appels",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-fin-apres-appels",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": ""
                }
            }
        ]),
        "le dernier texte du tour sort en text_delta à sa place, turn_ended (response vide) ferme le tour"
    );

    let (db, _hub, manager) = setup().await;
    persister_chez_alice(&db, &state).await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager, db),
        get_json(
            "/api/v1/lymaille/conversations/s-fin-apres-appels/history",
            &alice,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se relit : {body}");
    let events = body["events"].as_array().expect("evenements en tableau");
    let dernier = events.last().expect("au moins un événement");
    assert_eq!(
        dernier["kind"]["type"],
        json!("turn_ended"),
        "turn_ended est le DERNIER événement du tour : {events:?}"
    );
    assert_eq!(
        dernier["kind"]["response"],
        json!(""),
        "sa response est vide : {dernier}"
    );
}

/// Tâche « Fin de tour » (2026-12-23), cas pur : aucune réponse vide ne suit le message à
/// appels — la même règle, `turn_ended` (`response` vide) reste le dernier événement du tour.
#[test]
fn le_turn_ended_ferme_le_tour_meme_sans_reponse_vide() {
    let json = serde_json::to_value(history_events(&state_fin_pur())).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-fin-pur",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-fin-pur",
                "at": state_at_rfc3339(),
                "kind": { "type": "text_delta", "turn": 1, "text": "texte" }
            },
            {
                "session": "s-fin-pur",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": false
                }
            },
            {
                "session": "s-fin-pur",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": ""
                }
            }
        ]),
        "sans réponse vide suivante, la même règle : turn_ended est le dernier événement du tour"
    );
}

// ── Contrôles `Must` hors scénarios ──────────────────────────────────────

/// `Must` : liste expurgée et filtres — la liste d'alice rend ses deux résumés à six clés,
/// un filtre inconnu est un `422`, une session fermée `DELETE` est le `404` indiscernable,
/// `cancel` sans tour répond `false`.
#[tokio::test(flavor = "multi_thread")]
async fn liste_filtres_suppression_et_annulation() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let premier = manager.open("alice", "c1", None).await.expect("premiere session");
    let second = manager.open("alice", "c1", None).await.expect("seconde session");

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "la liste se relit");
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 2, "deux resumés : {items:?}");
    for item in items {
        let mut keys: Vec<String> = item.as_object().expect("item objet").keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "agent",
                "armed",
                "context",
                "id",
                "kind",
                "review",
                "title",
                "turns",
                "updated_at"
            ],
            "neuf clés expurgées (`armed` : 2026-12-07 ; `context`/`updated_at` : issue #114)"
        );
    }
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?kind=sous", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "kind inconnu refuse");

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{}/cancel", premier.id.as_str()),
            &alice,
            &json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "cancelled": false }), "aucun tour actif");

    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        get_json(
            &format!("/api/v1/lymaille/conversations/{}/history", second.id.as_str()),
            &alice,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique d'une session neuve se relit"
    );

    let (status, _, _) = serve_raw(
        app(manager.clone(), db.clone()),
        delete_empty(
            &format!("/api/v1/lymaille/conversations/{}", second.id.as_str()),
            &alice,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "suppression rend 204");
    let (status, _, _) = serve_raw(
        app(manager.clone(), db.clone()),
        delete_empty(
            &format!("/api/v1/lymaille/conversations/{}", second.id.as_str()),
            &alice,
        ),
    )
    .await;
    // `Must` de la spec (clôture R12) : le re-`DELETE` par la propriétaire est `204` idempotent —
    // la garde de visibilité (`load_state`) repasse, la fermeture du gestionnaire est silencieuse.
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "le re-DELETE par la propriétaire est idempotent"
    );
}

/// Scenario « la liste porte le contexte et la date, et se filtre » (amendement du 2026-12-13,
/// issue #114, `./routes.sdd`) : deux conversations de l'appelante sur deux contextes — `GET
/// /conversations?context=c2` ne rend que celle de `c2`, avec sa clé `context` et un `updated_at`
/// RFC 3339.
#[tokio::test(flavor = "multi_thread")]
async fn la_liste_porte_le_contexte_et_la_date_et_se_filtre() {
    let (db, _hub, manager) = setup().await;
    let alice_id = user_id(&db, "alice").await;
    inserer_contexte_prive(&db, alice_id, "c2", Some("t")).await;
    let alice = token_for(&db, "alice").await;
    manager.open("alice", "c1", None).await.expect("session sur c1");
    manager.open("alice", "c2", None).await.expect("session sur c2");

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?context=c2", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "la liste se relit");
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 1, "seule la session de c2 est rendue : {items:?}");
    assert_eq!(
        items[0]["context"],
        json!("c2"),
        "la ligne porte son contexte : {}",
        items[0]
    );
    let updated_at = items[0]["updated_at"]
        .as_str()
        .expect("updated_at est une chaîne")
        .to_owned();
    assert!(
        chrono::DateTime::parse_from_rfc3339(&updated_at).is_ok(),
        "updated_at est du RFC 3339 : {updated_at}"
    );
}

/// Scenario « chercher dans ses sessions » (0.14.0, vanyline `app/sessions#FR-19`,
/// `./routes.sdd`) : deux sessions d'Ana dont une seule parle de « Ingress », et une de Bob qui
/// en parle aussi — `GET /conversations?q=ingress` ne rend que la session d'Ana qui en parle
/// (casse ignorée ; la session de Bob n'apparaît jamais dans la liste d'Ana).
#[tokio::test(flavor = "multi_thread")]
async fn chercher_dans_ses_sessions() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let bob = token_for(&db, "bob").await;
    persister_chez(
        &db,
        "alice",
        &state_history_fixture(
            "s-ana-ingress",
            json!([
                { "role": "user", "content": "regarde Ingress" },
                { "role": "assistant", "content": "oui", "tool_calls": [] }
            ]),
        ),
    )
    .await;
    persister_chez(
        &db,
        "alice",
        &state_history_fixture(
            "s-ana-silence",
            json!([
                { "role": "user", "content": "parle d'autre chose" },
                { "role": "assistant", "content": "d'accord", "tool_calls": [] }
            ]),
        ),
    )
    .await;
    persister_chez(
        &db,
        "bob",
        &state_history_fixture(
            "s-bob-ingress",
            json!([
                { "role": "user", "content": "Ingress aussi" },
                { "role": "assistant", "content": "moi aussi", "tool_calls": [] }
            ]),
        ),
    )
    .await;

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?q=ingress", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "la liste se relit");
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 1, "la seule session d'Ana qui en parle : {items:?}");
    assert_eq!(items[0]["id"], json!("s-ana-ingress"));

    // Bob, de son côté, ne voit que la sienne — le cloisonnement au `subject` est intact.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?q=ingress", &bob),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 1, "la session de Bob : {items:?}");
    assert_eq!(items[0]["id"], json!("s-bob-ingress"));
}

/// `Must` 0.14.0 (`./routes.sdd`) : `q` porte au plus 256 caractères (au-delà, `422`), et
/// `q` vide ne filtre pas — la liste entière est rendue.
#[tokio::test(flavor = "multi_thread")]
async fn le_filtre_q_est_borne_et_le_vide_ne_filtre_pas() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    manager.open("alice", "c1", None).await.expect("session ouverte");

    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        get_json(
            &format!("/api/v1/lymaille/conversations?q={}", "q".repeat(257)),
            &alice,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "257 caractères : refusé"
    );

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json(
            &format!("/api/v1/lymaille/conversations?q={}", "q".repeat(256)),
            &alice,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "256 caractères : accepté");
    assert_eq!(
        body["items"].as_array().expect("items").len(),
        0,
        "aucune session ne contient cette chaîne"
    );

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?q=", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["items"].as_array().expect("items").len(),
        1,
        "q vide ne filtre pas : la session est rendue"
    );
}

/// `Must` 0.14.0 (`./routes.sdd`) : le filtre `q` s'applique avec les autres, **avant** la
/// limite — avec `limit=1`, sans `q` la session la plus récente est rendue ; avec `q` ne
/// correspondant qu'à la plus ancienne, c'est elle qui est rendue.
#[tokio::test(flavor = "multi_thread")]
async fn le_filtre_q_sapplique_avant_la_limite() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    persister_chez(
        &db,
        "alice",
        &state_history_fixture(
            "s-ancienne",
            json!([
                { "role": "user", "content": "Ingress" },
                { "role": "assistant", "content": "ok", "tool_calls": [] }
            ]),
        ),
    )
    .await;
    persister_chez(
        &db,
        "alice",
        &state_history_fixture(
            "s-recente",
            json!([
                { "role": "user", "content": "autre chose" },
                { "role": "assistant", "content": "ok", "tool_calls": [] }
            ]),
        ),
    )
    .await;
    vieillir(&db, "alice", "s-ancienne", 2).await;

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?limit=1", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], json!("s-recente"), "sans q, la plus récente");

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?limit=1&q=ingress", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 1, "le filtre porte avant la limite : {items:?}");
    assert_eq!(items[0]["id"], json!("s-ancienne"));
}

/// `Must` 0.14.0 (`./routes.sdd`) : le titre entre aussi dans la recherche — une session dont
/// le titre porte `q` et dont les messages non, est listée ; la session voisine sans `q` dans
/// son titre ni ses messages ne l'est pas.
#[tokio::test(flavor = "multi_thread")]
async fn le_filtre_q_prend_aussi_le_titre() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let mut state = state_history_fixture(
        "s-titre",
        json!([
            { "role": "user", "content": "bonjour" },
            { "role": "assistant", "content": "bonjour", "tool_calls": [] }
        ]),
    );
    state
        .set_title("mon Ingress")
        .expect("le titre de fixture se pose");
    persister_chez(&db, "alice", &state).await;
    persister_chez(
        &db,
        "alice",
        &state_history_fixture(
            "s-voisine",
            json!([
                { "role": "user", "content": "autre sujet" },
                { "role": "assistant", "content": "ok", "tool_calls": [] }
            ]),
        ),
    )
    .await;

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations?q=ingress", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(
        items.len(),
        1,
        "seule la session au titre porteur est listée : {items:?}"
    );
    assert_eq!(items[0]["id"], json!("s-titre"));
}

/// Scenario « supprimer une sélection ou par âge » (0.14.0, vanyline `app/sessions#FR-20`,
/// `./routes.sdd`) : des sessions d'Ana d'âges différents, dont une avec un tour actif, et une
/// session de Bob — `POST /conversations/delete` par identifiants puis par ancienneté : seules
/// les sessions d'Ana visées disparaissent, l'active est rendue dans `active`, celle de Bob
/// reste.
#[tokio::test(flavor = "multi_thread")]
async fn supprimer_une_selection_ou_par_age() {
    let (db, _hub, hang, manager) = setup_with(hang_factory()).await;
    let alice = token_for(&db, "alice").await;
    let bob = token_for(&db, "bob").await;
    let selection = selection_ana_avec_tour_actif(&db, &manager, &hang).await;

    // Passe 1 — par identifiants : une ancienne, l'active, celle de Bob, une inconnue.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations/delete",
            &alice,
            &json!({
                "ids": [
                    selection.ancienne_1.as_str(),
                    selection.active.as_str(),
                    "s-bob",
                    "inconnu"
                ]
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "suppression par identifiants : {body}");
    assert_eq!(body["deleted"], json!(1), "seule l'ancienne d'Ana");
    assert_eq!(
        body["active"],
        json!([selection.active.as_str()]),
        "la session au tour actif est rendue dans `active`"
    );

    // Ana conserve : la seconde ancienne, la récente, l'active.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut ids: Vec<String> = body["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|item| item["id"].as_str().expect("id").to_owned())
        .collect();
    let mut attendus = vec![
        selection.ancienne_2.clone(),
        selection.recente.clone(),
        selection.active.clone(),
    ];
    ids.sort();
    attendus.sort();
    assert_eq!(ids, attendus, "seules les sessions d'Ana visées disparaissent");

    // La session de Bob reste.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &bob),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "la session de Bob reste : {items:?}");
    assert_eq!(items[0]["id"], json!("s-bob"));

    // Passe 2 — par ancienneté (30 jours) : la seconde ancienne (35 jours) disparaît ; ni la
    // récente ni l'active (toutes deux récentes) ne sont touchées.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations/delete",
            &alice,
            &json!({ "older_than_days": 30 }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "suppression par ancienneté : {body}");
    assert_eq!(body["deleted"], json!(1), "seule la seconde ancienne");
    assert_eq!(body["active"], json!([]), "aucune session ancienne active");

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items");
    let ids: Vec<&str> = items
        .iter()
        .map(|item| item["id"].as_str().expect("id"))
        .collect();
    assert!(
        ids.contains(&selection.recente.as_str()) && ids.contains(&selection.active.as_str()),
        "la session récente et l'active restent : {ids:?}"
    );
    assert!(
        !ids.contains(&selection.ancienne_2.as_str()),
        "la seconde ancienne a disparu : {ids:?}"
    );

    hang.release.add_permits(8);
}

/// Fixtures du Scenario « supprimer une sélection ou par âge » : deux sessions anciennes d'Ana
/// (40 et 35 jours), une récente, une au tour actif (l'envoi part, le provider reste bloqué dans
/// `complete`), et une session de Bob persistée directement. Le tour actif est armé : l'appelant
/// relâche le pilote en fin de test.
async fn selection_ana_avec_tour_actif(
    db: &DatabaseConnection,
    manager: &SessionManager,
    hang: &fix::Hang,
) -> SelectionAna {
    let ancienne_1 = manager
        .open("alice", "c1", None)
        .await
        .expect("session ancienne 1");
    let ancienne_2 = manager
        .open("alice", "c1", None)
        .await
        .expect("session ancienne 2");
    let recente = manager.open("alice", "c1", None).await.expect("session récente");
    vieillir(db, "alice", ancienne_1.id.as_str(), 40).await;
    vieillir(db, "alice", ancienne_2.id.as_str(), 35).await;
    persister_chez(
        db,
        "bob",
        &state_history_fixture(
            "s-bob",
            json!([
                { "role": "user", "content": "bonjour" },
                { "role": "assistant", "content": "ok", "tool_calls": [] }
            ]),
        ),
    )
    .await;

    let active = manager.open("alice", "c1", None).await.expect("session active");
    let alice = token_for(db, "alice").await;
    let (status, _) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            &format!("/api/v1/lymaille/conversations/{}/messages", active.id.as_str()),
            &alice,
            &json!({ "text": "tour actif" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_entered(hang).await;

    SelectionAna {
        ancienne_1: ancienne_1.id.as_str().to_owned(),
        ancienne_2: ancienne_2.id.as_str().to_owned(),
        recente: recente.id.as_str().to_owned(),
        active: active.id.as_str().to_owned(),
    }
}

/// Les identifiants des sessions posées par `selection_ana_avec_tour_actif`.
struct SelectionAna {
    ancienne_1: String,
    ancienne_2: String,
    recente: String,
    active: String,
}

/// Scenario « corps refusé » (0.14.0, `./routes.sdd`) : les corps `{}`,
/// `{ "ids": ["a"], "older_than_days": 3 }` et `{ "older_than_days": 0 }` rendent `422` à
/// chaque fois et rien n'est supprimé — avec, pour le `Must`, le champ inconnu, la liste de
/// plus de 500 identifiants et le nombre de jours négatif.
#[tokio::test(flavor = "multi_thread")]
async fn corps_refuses() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let session = manager.open("alice", "c1", None).await.expect("session ouverte");

    let corps = [
        json!({}),
        json!({ "ids": ["a"], "older_than_days": 3 }),
        json!({ "older_than_days": 0 }),
        json!({ "ids": [], "inconnu": 1 }),
        json!({ "ids": vec!["x"; 501] }),
        json!({ "older_than_days": -1 }),
    ];
    for body in corps {
        let (status, _) = serve_json(
            app(manager.clone(), db.clone()),
            post_json("/api/v1/lymaille/conversations/delete", &alice, &body),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "corps {body} refusé");
    }

    // Rien n'est supprimé : la session est toujours là.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "rien n'est supprimé : {items:?}");
    assert_eq!(items[0]["id"], json!(session.id.as_str()));
}

/// `Must` 0.14.0 (`./routes.sdd`) : « la session supprimée est d'abord fermée dans le
/// gestionnaire ». La fermeture du gestionnaire ferme le canal du hub — un abonné reçoit
/// `Closed`. L'ordre est preuve par la fermeture elle-même : la suppression efface la ligne et
/// `close` exige une session lisible — une suppression **avant** la fermeture la rendrait
/// silencieuse (session absente) et le canal resterait ouvert.
#[tokio::test(flavor = "multi_thread")]
async fn la_session_supprimee_est_dabord_fermee() {
    let (db, hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let session = manager.open("alice", "c1", None).await.expect("session ouverte");

    // Abonné avant la suppression : seul `close` du gestionnaire ferme son canal.
    let mut abonnement = hub.subscribe("alice", &session.id);

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations/delete",
            &alice,
            &json!({ "ids": [session.id.as_str()] }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "la suppression réussit : {body}");
    assert_eq!(body["deleted"], json!(1), "la session est supprimée");

    let recu = tokio::time::timeout(std::time::Duration::from_secs(2), abonnement.recv()).await;
    assert!(
        matches!(recu, Ok(Err(SubscriptionError::Closed))),
        "la session supprimée a d'abord été fermée dans le gestionnaire — son canal est fermé \
         (une fermeture après la suppression serait silencieuse et laisserait le canal ouvert) : \
         {recu:?}"
    );
}

/// Fixture d'état de sous-agent (tests 0.14.0 `subagents`, `./routes.sdd`) : nature `sub`,
/// rattachée à `parent`, agent `agent`, créée à `millis` (champ `created_at` de l'état, nombre
/// nu de millisecondes), historique `history` — bâtie par patch du JSON d'état, même motif que
/// `state_avec_historique` (l'état amont n'a pas de pousseur public de la nature ni du parent).
fn sous_agent_fix(
    id: &str,
    agent: &str,
    parent: &str,
    millis: u64,
    history: serde_json::Value,
) -> ::lymaille::SessionState {
    let state = ::lymaille::SessionState::new(
        SessionId::new(id).expect("id de fixture"),
        ::lymaille::AgentRef::new(agent, "empreinte"),
        "c1",
        std::collections::BTreeMap::new(),
        ::lymaille::Timestamp::from_millis(millis),
    );
    let mut value: serde_json::Value =
        serde_json::from_str(&state.to_json().expect("l'etat se serialise")).expect("JSON d'etat");
    value["kind"] = json!("sub");
    value["parent"] = json!(parent);
    value["history"] = history;
    ::lymaille::SessionState::from_json(&value.to_string()).expect("l'etat de sous-agent se relit")
}

/// Scenario « les sous-agents restent visibles après rechargement » (0.14.0, `./routes.sdd`) :
/// la réponse de `GET /conversations/{id}/history` porte `subagents` — les sessions de
/// sous-agent de la conversation (identifiants `<id>-…` du même sujet), avec la session et le
/// nom de son agent ; la voisine d'identifiant `<id>0` (préfixe sans `-`) et la session d'un
/// autre sujet n'en relèvent jamais. `GET …/history` d'une de ces sessions rend son historique ;
/// sans sous-agent, la liste est vide.
#[tokio::test(flavor = "multi_thread")]
async fn les_sous_agents_restant_visibles_apres_rechargement() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;

    // La conversation d'Ana, avec un tour terminé.
    persister_chez(&db, "alice", &state_history_fixture("conv-1", json!([]))).await;
    // Le sous-agent terminé : identifiant `<id>-…`, agent nommé distinct de `dev`, nature `sub`,
    // créé après la conversation, avec son propre historique.
    persister_chez(
        &db,
        "alice",
        &sous_agent_fix(
            "conv-1-abc123",
            "reviewer",
            "conv-1",
            1_730_000_001_000,
            json!([
                { "role": "boundary", "kind": "Start" },
                { "role": "user", "content": "relis le diff" },
                {
                    "role": "assistant",
                    "content": "rien a signaler",
                    "reasoning": null,
                    "tool_calls": []
                }
            ]),
        ),
    )
    .await;
    // La voisine : préfixe `conv-1` mais pas `conv-1-` (le huitième caractère est `0`, pas `-`).
    persister_chez(&db, "alice", &state_history_fixture("conv-10", json!([]))).await;
    // Un autre sujet : même préfixe, cloisonné par `subject`.
    persister_chez(&db, "bob", &state_history_fixture("conv-1-x", json!([]))).await;

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations/conv-1/history", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique d'Ana se lit : {body}");
    assert_eq!(
        body["subagents"],
        json!([{ "session": "conv-1-abc123", "agent": "reviewer" }]),
        "la carte du sous-agent, ni la voisine ni l'autre sujet : {body}"
    );

    // `GET …/history` d'une de ces sessions rend son historique — et le sous-agent n'a pas de
    // sous-agent : liste vide.
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations/conv-1-abc123/history", &alice),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique du sous-agent se lit : {body}"
    );
    assert_eq!(
        body["subagents"],
        json!([]),
        "le sous-agent n'a pas de sous-agent"
    );
    let evenements = body["events"].as_array().expect("les evenements du sous-agent");
    assert!(
        evenements
            .iter()
            .any(|event| event["kind"]["type"] == json!("user_message")
                && event["kind"]["text"] == json!("relis le diff")),
        "l'historique du sous-agent rend son tour : {evenements:?}"
    );
    assert!(
        evenements
            .iter()
            .any(|event| event["kind"]["type"] == json!("turn_ended")),
        "le tour du sous-agent est ferme : {evenements:?}"
    );

    // Sans sous-agent : liste vide (la voisine n'a aucune session `conv-10-…`).
    let (status, body) = serve_json(
        app(manager, db),
        get_json("/api/v1/lymaille/conversations/conv-10/history", &alice),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique de la voisine se lit : {body}"
    );
    assert_eq!(body["subagents"], json!([]), "liste vide sans sous-agent");
}

/// Les cartes sont dans l'ordre de création (`Must` de 0.14.0, `./routes.sdd`) : le champ
/// `created_at` de l'état (millisecondes), pas l'ordre des lignes du store ni celui des
/// identifiants. La session créée **ensuite** est persistée la **première** : quel que soit
/// l'ordre de rendu du store (lignes ou index), un rendu non trié sortirait `conv-2-a` avant
/// `conv-2-b` et échouerait.
#[tokio::test(flavor = "multi_thread")]
async fn les_cartes_de_sous_agents_sont_dans_l_ordre_de_creation() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;

    persister_chez(&db, "alice", &state_history_fixture("conv-2", json!([]))).await;
    persister_chez(
        &db,
        "alice",
        &sous_agent_fix("conv-2-a", "deux", "conv-2", 1_730_000_002_000, json!([])),
    )
    .await;
    persister_chez(
        &db,
        "alice",
        &sous_agent_fix("conv-2-b", "un", "conv-2", 1_730_000_001_000, json!([])),
    )
    .await;

    let (status, body) = serve_json(
        app(manager, db),
        get_json("/api/v1/lymaille/conversations/conv-2/history", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se lit : {body}");
    assert_eq!(
        body["subagents"],
        json!([
            { "session": "conv-2-b", "agent": "un" },
            { "session": "conv-2-a", "agent": "deux" }
        ]),
        "l'ordre de creation, pas l'ordre des lignes ni celui des identifiants : {body}"
    );
}

/// État de session dont la todo persistée vaut `todo` (fixture du Scenario « la todo survit au
/// rechargement », 0.15.0) : l'état amont n'a pas de pousseur de todo public — le JSON de
/// l'état est complété de la todo et relu par `from_json` (même couture que
/// `state_history_fixture`, qui porte l'historique).
fn state_avec_todo(id: &str, todo: serde_json::Value) -> ::lymaille::SessionState {
    let state = state_history_fixture(id, json!([]));
    let mut value: serde_json::Value =
        serde_json::from_str(&state.to_json().expect("l'etat se serialise")).expect("JSON d'etat");
    value["todo"] = todo;
    ::lymaille::SessionState::from_json(&value.to_string()).expect("l'etat a todo se relit")
}

/// Scenario « la todo survit au rechargement » (0.15.0, `./routes.sdd`) : le corps d'historique
/// porte `todo`, la liste persistée de la session — une session dont le tour a créé deux tâches
/// les rend toutes les deux ; une session sans tâche rend `[]`. Et le `Must` : une todo
/// **illisible** (une entrée qui n'est pas une tâche reconnue) rend aussi `[]`, jamais l'échec
/// de la route.
#[tokio::test(flavor = "multi_thread")]
async fn la_todo_survit_au_rechargement() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;

    // La conversation dont le tour a créé deux tâches.
    persister_chez(
        &db,
        "alice",
        &state_avec_todo(
            "conv-todo",
            json!([
                { "id": 1, "text": "première", "status": "pending" },
                { "id": 2, "text": "seconde", "status": "done" }
            ]),
        ),
    )
    .await;
    // Une conversation sans tâche (todo vide — l'état neuf porte une todo vide).
    persister_chez(&db, "alice", &state_history_fixture("conv-sans-todo", json!([]))).await;
    // Une conversation dont la todo persistée est illisible : une entrée sans identifiant.
    persister_chez(
        &db,
        "alice",
        &state_avec_todo("conv-cassee", json!([{ "id": "x" }])),
    )
    .await;

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations/conv-todo/history", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "l'historique se lit : {body}");
    assert_eq!(
        body["todo"],
        json!([
            { "id": 1, "text": "première", "status": "pending" },
            { "id": 2, "text": "seconde", "status": "done" }
        ]),
        "la todo porte les deux tâches du tour, masquée comme le reste : {body}"
    );

    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations/conv-sans-todo/history", &alice),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "l'historique de la session sans tâche se lit : {body}"
    );
    assert_eq!(body["todo"], json!([]), "une session sans tâche rend `[]`");

    let (status, body) = serve_json(
        app(manager, db),
        get_json("/api/v1/lymaille/conversations/conv-cassee/history", &alice),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "une todo illisible ne fait pas échouer la route : {body}"
    );
    assert_eq!(body["todo"], json!([]), "une todo illisible rend `[]`");
}

/// `Must` de 0.15.0 (`./routes.sdd`) : le texte de la todo passe au `Redactor` du chemin
/// d'affichage — au niveau du mapping, un redactor portant un secret déclaré le masque dans
/// `todo` comme dans le reste de l'historique. La route de lecture passe un redactor sans secret
/// déclaré (elle n'a pas la liste des secrets de la session — même limite que `render_history`) ;
/// le test de mapping porte donc le secret, que la route ne peut pas avoir.
#[test]
fn la_todo_de_l_historique_passe_au_redactor() {
    let state = state_avec_todo(
        "conv-todo-redactee",
        json!([
            { "id": 1, "text": "porter SECRET-TODO vers la prod", "status": "pending" },
            { "id": 2, "text": "rien de sensible", "status": "done" }
        ]),
    );
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("SECRET-TODO")
        .expect("le secret du test s'ajoute au redactor");
    let todo = super::history_todo(&state, &redactor);
    assert_eq!(
        todo,
        vec![
            super::TodoEntry {
                id: 1,
                text: "porter *redacted secret* vers la prod".to_owned(),
                status: "pending".to_owned(),
            },
            super::TodoEntry {
                id: 2,
                text: "rien de sensible".to_owned(),
                status: "done".to_owned(),
            },
        ],
        "le secret du texte est masqué à sa place, le reste est repris tel quel"
    );
}

/// Persiste un état de fixture chez `subject` (généralise `persister_chez_alice` : les tests
/// 0.14.0 ont besoin de sessions d'autres sujets — le cloisonnement de la liste est au
/// `subject`).
async fn persister_chez(db: &DatabaseConnection, subject: &str, state: &::lymaille::SessionState) {
    use crate::lymaille::store::LymailleStores;
    use ::lymaille::SessionStore as _;
    LymailleStores::new(db.clone(), subject.to_owned())
        .sessions()
        .save(state)
        .await
        .expect("l'état de fixture se persiste");
}

/// Vieillit la ligne d'une session de `jours` jours (tests 0.14.0 : « par âge » et « avant la
/// limite ») — même liaison `Expr::val(DateTime)` que `SeaSessionStore::save`, portable entre
/// SQLite et PostgreSQL.
async fn vieillir(db: &DatabaseConnection, subject: &str, id: &str, jours: i64) {
    use sea_orm::ConnectionTrait as _;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::ExprTrait as _;
    use sea_orm::sea_query::Query;
    let quand = chrono::Utc::now() - chrono::Duration::days(jours);
    let mut update = Query::update();
    update.table(Alias::new("miryad_lymaille_sessions"));
    update.value(Alias::new("updated_at"), Expr::val(quand));
    update.and_where(Expr::col(Alias::new("subject")).eq(subject));
    update.and_where(Expr::col(Alias::new("session_id")).eq(id));
    db.execute(&update).await.expect("la ligne de session vieillie");
}

/// Scenario « la liste dit si une session est épinglée » (2026-12-07, case H7 ; amendement
/// du 2026-12-07 de `./routes.sdd`, DSD `FR-6`, `AC-6`) : deux sessions de l'appelante, dont
/// une épinglée **dans ce processus** par le chemin de production — un premier tour arme un
/// minuteur lointain sur le pilote (`G_watch::minuter`) et la fin du tour épingle la session
/// (`refresh_pin`, `Must` (a) de `../interactive/manager.sdd`) — `armed` vaut `true` pour la
/// première, `false` pour la seconde ; sans table de délégation, `armed` vaut `false` partout ;
/// chaque ligne porte la clé `armed` et la déclaration ts-rs de `SessionItem` déclare
/// `armed: boolean` (lue dans le test TypeScript existant).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_liste_dit_si_une_session_est_epinglee() {
    let db = crate::lymaille::store::test_support::test_db().await;
    wire_catalog(&db).await;
    compte(&db, "alice", false).await;
    compte(&db, "bob", false).await;
    put_active_toolset(&db, &toolset_watch()).await;
    put_agent(&db, "alice", &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        "alice",
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let alice = user_id(&db, "alice").await;
    put_type_prive(
        &db,
        alice,
        "t",
        Some(::lymaille::SessionKind::Work),
        Some("dev"),
        &["dev"],
    )
    .await;
    inserer_contexte_prive_avec_toolsets(&db, alice, "c1", Some("t"), &["G_watch"]).await;
    let hub = Arc::new(crate::lymaille::interactive::hub::EventHub::new(None, 256));
    let table = Arc::new(
        crate::lymaille::DelegationSessions::new(
            crate::lymaille::DelegationLimits::default(),
            step_delegation(db.clone()),
        )
        .expect("la table de test se construit"),
    );
    // Le premier tour arme un minuteur lointain sur le pilote (`G_watch::minuter`) ; la
    // seconde réponse ferme le tour.
    let provider = Arc::new(::lymaille::ScriptedProvider::new(vec![
        Ok(pad_call("G_watch::minuter(\"t-h7\", 3600)")),
        Ok(final_text("armee")),
    ]));
    let mut deps = deps_with(
        db.clone(),
        Arc::new(fix::ScriptFactory(provider)),
        Arc::clone(&hub),
    );
    deps.assemble.delegation = Some(Arc::clone(&table));
    let manager = SessionManager::new(deps);
    let alice = token_for(&db, "alice").await;
    let armee = manager.open("alice", "c1", None).await.expect("session armee");
    let ordinaire = manager
        .open("alice", "c1", None)
        .await
        .expect("session ordinaire");
    // Given : la session est épinglée dans ce processus — le premier tour arme le minuteur,
    // le rafraîchissement de fin de tour épingle la session (`Must` (a) de
    // `../interactive/manager.sdd`, case H1).
    manager
        .send("alice", &armee.id, "arme un minuteur".to_owned(), None)
        .await
        .expect("le premier tour est lance");
    attendre_epinglage(&manager, &armee.id).await;
    assert!(
        !manager.is_pinned(&ordinaire.id),
        "la session sans tour n'est pas epinglee"
    );
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "la liste se relit : {body}");
    let items = body["items"].as_array().expect("items en tableau");
    assert_eq!(items.len(), 2, "deux resumés : {items:?}");
    let ligne = |id: &SessionId| {
        items
            .iter()
            .find(|item| item["id"] == json!(id.as_str()))
            .unwrap_or_else(|| panic!("la session {id} est dans la liste"))
    };
    assert_eq!(
        ligne(&armee.id)["armed"],
        json!(true),
        "la session epinglee dans ce processus est armee"
    );
    assert_eq!(
        ligne(&ordinaire.id)["armed"],
        json!(false),
        "la session non epinglee n'est pas armee"
    );
    // Sans table de délégation, `armed` vaut `false` partout (le volet « sans délégation » ;
    // la déclaration ts-rs `armed: boolean` est lue dans le test TypeScript existant —
    // `les_corps_de_la_surface_de_session_sont_types_pour_typescript`).
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let session = manager.open("alice", "c1", None).await.expect("session");
    assert!(
        !manager.is_pinned(&session.id),
        "sans table de delegations, aucune session n'est epinglee"
    );
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        get_json("/api/v1/lymaille/conversations", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().expect("items en tableau");
    assert!(
        items.iter().all(|item| item["armed"] == json!(false)),
        "sans delegation, armed vaut false partout : {items:?}"
    );
}

/// Attend (5 s max) que la tâche détachée du tour épingle la session : le minuteur armé
/// pendant le tour est rafraîchi en fin de tour (`refresh_pin`).
#[cfg(feature = "workflow")]
async fn attendre_epinglage(manager: &SessionManager, id: &SessionId) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !manager.is_pinned(id) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "la session n'a jamais ete epinglee"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// `Must` : texte du message borné — vide et > 32 Ko sont `422`, avant tout tour.
#[tokio::test(flavor = "multi_thread")]
async fn le_texte_d_un_message_est_borne() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let (status, body) = serve_json(
        app(manager.clone(), db.clone()),
        post_json(
            "/api/v1/lymaille/conversations",
            &alice,
            &json!({ "context": "c1" }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = body["id"].as_str().expect("id").to_owned();
    for texte in [String::new(), "x".repeat(32 * 1024 + 1)] {
        let (status, _) = serve_json(
            app(manager.clone(), db.clone()),
            post_json(
                &format!("/api/v1/lymaille/conversations/{id}/messages"),
                &alice,
                &json!({ "text": texte }),
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "texte refuse : {}",
            texte.len()
        );
    }
}

/// `Must` : `DELETE /toolsets/{name}/draft` rend `204` si un brouillon existait, `404` sinon.
#[tokio::test(flavor = "multi_thread")]
async fn jeter_le_brouillon() {
    let (db, _hub, manager) = setup().await;
    let alice = token_for(&db, "alice").await;
    let alice_id = user_id(&db, "alice").await;
    put_toolset_draft(&db, alice_id, "ts_jete", "1.0.0", "2.0.0").await;
    let (status, _, _) = serve_raw(
        app(manager.clone(), db.clone()),
        delete_empty("/api/v1/lymaille/toolsets/ts_jete/draft", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "le brouillon existait");
    let (status, _, _) = serve_raw(
        app(manager.clone(), db.clone()),
        delete_empty("/api/v1/lymaille/toolsets/ts_jete/draft", &alice),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "plus de brouillon a jeter");
}

/// Scenario « historique puis abonnement, mêmes types » (volet mapping, amendement historique
/// complet DSD `DEC-30`) : l'état persisté est rendu dans son ordre, sous les trois variantes
/// de l'historique — `user_message`, `tool_call_summary` (les appels viennent avant la
/// réponse du même tour), `turn_ended` — `turn` numerote a 1, `outcome` `valid`, `at` l'instant
/// de creation de la session (fixture sans instant par message, repli du lot 4 M0b), aucune
/// donnee brute : ni prompt systeme, ni contenu de resultat d'outil, ni frontiere de segment.
#[test]
fn l_historique_rend_les_trois_variantes_dans_l_ordre_persiste() {
    let state = state_with_history();
    let events = history_events(&state);
    let json = serde_json::to_value(&events).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-mapping",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-mapping",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-mapping",
                "at": state_at_rfc3339(),
                "kind": { "type": "turn_ended", "turn": 1, "outcome": "valid", "response": "reponse" }
            }
        ]),
        "l'historique rend l'etat persiste dans son ordre, sous les trois variantes"
    );
}

/// Scenario « un tour texte, outil, texte n'a qu'une fin » (issue #122) : dans un tour, les
/// textes d'assistant non vides qui précèdent la dernière réponse sont rendus en `text_delta`,
/// à leur place et expurgés comme le flux ; un seul `turn_ended` par tour, pour le dernier
/// texte non vide.
#[test]
fn un_tour_texte_outil_texte_na_qu_une_fin() {
    let state = state_history_fixture(
        "s-une-fin",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "texte un",
                "reasoning": null,
                "tool_calls": []
            },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": {} }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "lookup",
                "content": "contenu",
                "original_chars": null
            },
            {
                "role": "assistant",
                "content": "texte deux",
                "reasoning": null,
                "tool_calls": []
            }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-une-fin",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-une-fin",
                "at": state_at_rfc3339(),
                "kind": { "type": "text_delta", "turn": 1, "text": "texte un" }
            },
            {
                "session": "s-une-fin",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-une-fin",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "texte deux"
                }
            }
        ]),
        "un tour texte, outil, texte n'a qu'une fin : le dernier texte, les précédents en text_delta"
    );
}

/// Issue #122 (amendement du 2026-12-13) : dans un `Message::Assistant` portant à la fois un
/// texte et un appel d'outil, le texte est rendu **avant** les `tool_call_summary` de son
/// message — c'est l'ordre du streaming en direct. La règle « seul le dernier texte non vide
/// d'un tour rend `turn_ended`, les textes précédents rendent `text_delta` » est inchangée : le
/// texte du message mixte n'est pas le dernier du tour, il rend donc `text_delta`.
#[test]
fn un_message_texte_et_appel_dans_le_meme_message_rend_le_texte_avant_l_appel() {
    let state = state_history_fixture(
        "s-meme-message",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "je regarde",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": {} }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "lookup",
                "content": "contenu",
                "original_chars": null
            },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": null,
                "tool_calls": []
            }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-meme-message",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-meme-message",
                "at": state_at_rfc3339(),
                "kind": { "type": "text_delta", "turn": 1, "text": "je regarde" }
            },
            {
                "session": "s-meme-message",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-meme-message",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "voila"
                }
            }
        ]),
        "le texte d'un message portant aussi un appel d'outil précède ses tool_call_summary"
    );
}

/// Scenario « l'historique ne rend ni arguments ni résultats d'outil » : l'appel d'outil est
/// rendu par son nom et son `has_result`, jamais par ses arguments ni par le contenu de son
/// resultat, tous deux porteurs de secrets factices dans la fixture.
#[test]
fn l_historique_ne_rend_ni_arguments_ni_contenus_de_resultat() {
    let state = state_with_history();
    let rendu = serde_json::to_string(&history_events(&state)).expect("le rendu serialise");
    assert!(rendu.contains("lookup"), "le nom de l'outil est rendu : {rendu}");
    assert!(
        rendu.contains("call-1"),
        "l'identifiant d'appel est rendu : {rendu}"
    );
    assert!(rendu.contains("has_result"), "has_result est rendu : {rendu}");
    assert!(
        !rendu.contains("ARGUMENT-MCP-PRIVE"),
        "les arguments d'outil ne sont jamais rendus : {rendu}"
    );
    assert!(
        !rendu.contains("CONTENU-RESULTAT-PRIVE"),
        "le contenu du resultat d'outil n'est jamais rendu : {rendu}"
    );
}

/// Tâche « historique complet » : `has_result` est `false` quand aucun `Message::ToolResult`
/// de meme `call_id` ne suit l'appel — et une reponse d'assistant vide, meme chargee d'appels,
/// ne rend pas de `turn_ended`.
#[test]
fn l_historique_marque_un_appel_sans_resultat() {
    let state = state_history_fixture(
        "s-sans-resultat",
        json!([
            { "role": "user", "content": "lanca" },
            {
                "role": "assistant",
                "content": "",
                "reasoning": null,
                "tool_calls": [
                    { "id": "call-2", "name": "rhai_pad", "arguments": { "corps": "secret-factice-d-arguments" } }
                ]
            }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-sans-resultat",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "lanca" }
            },
            {
                "session": "s-sans-resultat",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "rhai_pad",
                    "call_id": "call-2",
                    "has_result": false
                }
            }
        ]),
        "un appel sans resultat suit, a has_result faux, sans turn_ended sur texte vide"
    );
}

/// Tâche « historique complet » : le rang des tours suit les seuls messages utilisateur —
/// chaque tour acheve rend son `user_message` puis son `turn_ended`, numerotes.
#[test]
fn l_historique_numerote_les_tours_successifs() {
    let state = state_history_fixture(
        "s-deux-tours",
        json!([
            { "role": "user", "content": "premier" },
            { "role": "assistant", "content": "reponse un", "reasoning": null, "tool_calls": [] },
            { "role": "user", "content": "second" },
            { "role": "assistant", "content": "reponse deux", "reasoning": null, "tool_calls": [] }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-deux-tours",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "premier" }
            },
            {
                "session": "s-deux-tours",
                "at": state_at_rfc3339(),
                "kind": { "type": "turn_ended", "turn": 1, "outcome": "valid", "response": "reponse un" }
            },
            {
                "session": "s-deux-tours",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 2, "text": "second" }
            },
            {
                "session": "s-deux-tours",
                "at": state_at_rfc3339(),
                "kind": { "type": "turn_ended", "turn": 2, "outcome": "valid", "response": "reponse deux" }
            }
        ]),
        "les tours sont numerotes par les seuls messages utilisateur, dans l'ordre persiste"
    );
}

/// Tâche « historique complet » (`Must` : « textes passés au `Redactor` ») : les teneurs de
/// `user_message` et de `turn_ended` traversent le `Redactor` — un secret declare est remplace
/// par le masque, la donnee brute ne sort jamais de l'historique.
#[test]
fn l_historique_expurge_les_teneurs_par_le_redacteur() {
    let state = state_history_fixture(
        "s-redaction",
        json!([
            { "role": "user", "content": "bonjour CLE-SECRETE-DE-TEST" },
            { "role": "assistant", "content": "voila CLE-SECRETE-DE-TEST", "reasoning": null, "tool_calls": [] }
        ]),
    );
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("CLE-SECRETE-DE-TEST")
        .expect("le secret de fixture est assez long");
    let json = serde_json::to_value(render_history(&state, &redactor, effective_default()))
        .expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-redaction",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "user_message",
                    "turn": 1,
                    "text": "bonjour *redacted secret*"
                }
            },
            {
                "session": "s-redaction",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "voila *redacted secret*"
                }
            }
        ]),
        "les teneurs de l'historique sont expurgees par le Redactor"
    );
}

/// Tâche « Alignement `lymaille` 0.2.0 » (`./routes.sdd`, Clôture R12) : `Message::Discarded`
/// (réponse écartée, conservée pour audit seulement) n'est **jamais rendue** dans l'historique
/// et n'ouvre **aucun tour** — le rang des tours suit les seuls messages utilisateur. Contrat
/// de non-régression : le repli `_unknown_amont` du mapping la couvrait déjà par accident,
/// le bras explicite le verrouille. L'amendement historique complet (DSD `DEC-30`) ajoute le
/// `user_message` du tour, que le message écarté ne remplace ni ne décale. Tâche «
/// Raisonnement dans l'historique » (2026-12-23) : le message écarté porte un raisonnement —
/// il reste **muet**, aucun `reasoning_delta` ne sort de sa pensée.
#[test]
fn une_reponse_ecartee_n_est_jamais_rendue_ni_comptee_comme_tour() {
    let state = state_history_fixture(
        "s-discarded",
        json!([
            { "role": "user", "content": "bonjour" },
            { "role": "discarded", "cause": "empty", "reasoning": { "emitter": "m1", "text": "pensee ecartee" } },
            { "role": "assistant", "content": "reponse", "reasoning": null, "tool_calls": [] }
        ]),
    );
    let events = history_events(&state);
    let json = serde_json::to_value(&events).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-discarded",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-discarded",
                "at": state_at_rfc3339(),
                "kind": { "type": "turn_ended", "turn": 1, "outcome": "valid", "response": "reponse" }
            }
        ]),
        "la reponse ecartee n'est ni rendue, ni comptee comme tour"
    );
}

/// Lot 4, case M0b (`./routes.sdd`) : chaque événement porte l'instant de SON message
/// (`Message::at()`, `lymaille` 0.5.1), pas celui de la création de la session. Trois instants
/// distincts (utilisateur, appel d'outil, réponse finale) rendent trois `at` distincts, dans
/// l'ordre ; `ToolCallSummary` prend l'instant de l'assistant qui porte l'appel.
#[test]
fn chaque_evenement_porte_l_instant_de_son_message() {
    let mut history = ::lymaille::History::new();
    history.push(
        ::lymaille::Message::user("bonjour"),
        ::lymaille::Timestamp::from_millis(1_730_000_001_000),
    );
    history.push(
        ::lymaille::Message::assistant(
            "",
            None,
            vec![::lymaille::ToolCall::new("call-1", "lookup", json!({}))],
        ),
        ::lymaille::Timestamp::from_millis(1_730_000_002_000),
    );
    history.push(
        ::lymaille::Message::tool_result("call-1", "lookup", "contenu", None),
        ::lymaille::Timestamp::from_millis(1_730_000_003_000),
    );
    history.push(
        ::lymaille::Message::assistant("reponse", None, vec![]),
        ::lymaille::Timestamp::from_millis(1_730_000_004_000),
    );
    let state = state_avec_historique("s-horodate", &history);
    let json = serde_json::to_value(history_events(&state)).expect("le rendu serialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-horodate",
                "at": rfc3339_de(1_730_000_001_000),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-horodate",
                "at": rfc3339_de(1_730_000_002_000),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-horodate",
                "at": rfc3339_de(1_730_000_004_000),
                "kind": { "type": "turn_ended", "turn": 1, "outcome": "valid", "response": "reponse" }
            }
        ]),
        "chaque evenement porte l'instant de son message, dans l'ordre"
    );
}

/// Lot 4, case M0b : un état sans instant (format antérieur à 1.2) rend l'instant de création
/// de la session pour tous ses événements — repli, pas une date inventée.
#[test]
fn un_etat_sans_instant_date_tous_les_evenements_de_la_creation() {
    let state = state_with_history();
    let events = history_events(&state);
    assert_eq!(events.len(), 3, "trois evenements rendus : {events:?}");
    for event in &events {
        let json = serde_json::to_value(event).expect("le rendu serialise");
        assert_eq!(
            json["at"].as_str(),
            Some(state_at_rfc3339().as_str()),
            "sans instant, l'evenement vaut la creation de la session : {json}"
        );
    }
}

/// Tâche « Raisonnement dans l'historique » (2026-12-23) : le raisonnement est rendu **avant**
/// le texte de son message et ses `ToolCallSummary` — le message « je regarde » porte un
/// raisonnement, un texte et un appel ; l'ordre rendu est `reasoning_delta`, `text_delta`,
/// `tool_call_summary`, puis la fin du tour portée par le dernier texte du tour.
#[test]
fn le_raisonnement_precede_le_texte_et_les_appels_de_son_message() {
    let state = state_history_fixture(
        "s-raisonnement-position",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "je regarde",
                "reasoning": { "emitter": "m1", "text": "r1" },
                "tool_calls": [
                    { "id": "call-1", "name": "lookup", "arguments": {} }
                ]
            },
            {
                "role": "tool_result",
                "call_id": "call-1",
                "tool": "lookup",
                "content": "contenu",
                "original_chars": null
            },
            { "role": "assistant", "content": "voila", "reasoning": null, "tool_calls": [] }
        ]),
    );
    let json = serde_json::to_value(history_events(&state)).expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-raisonnement-position",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-raisonnement-position",
                "at": state_at_rfc3339(),
                "kind": { "type": "reasoning_delta", "turn": 1, "text": "r1" }
            },
            {
                "session": "s-raisonnement-position",
                "at": state_at_rfc3339(),
                "kind": { "type": "text_delta", "turn": 1, "text": "je regarde" }
            },
            {
                "session": "s-raisonnement-position",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "tool_call_summary",
                    "turn": 1,
                    "tool": "lookup",
                    "call_id": "call-1",
                    "has_result": true
                }
            },
            {
                "session": "s-raisonnement-position",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "voila"
                }
            }
        ]),
        "le raisonnement précède le texte et les appels de son message"
    );
}

/// Tâche « Raisonnement dans l'historique » (« expurgé comme le reste ») : le raisonnement de
/// l'historique passe par le `Redactor` du chemin d'affichage — un secret déclaré est remplacé
/// par le masque, la donnée brute ne sort jamais.
#[test]
fn le_raisonnement_de_l_historique_passe_par_le_redacteur() {
    let state = state_history_fixture(
        "s-raisonnement-redige",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": { "emitter": "m1", "text": "je pense a CLE-SECRETE-DE-TEST" },
                "tool_calls": []
            }
        ]),
    );
    let mut redactor = ::lymaille::Redactor::new();
    redactor
        .add_secret("CLE-SECRETE-DE-TEST")
        .expect("le secret de fixture est assez long");
    let json = serde_json::to_value(render_history(&state, &redactor, effective_default()))
        .expect("le rendu sérialise");
    assert_eq!(
        json,
        json!([
            {
                "session": "s-raisonnement-redige",
                "at": state_at_rfc3339(),
                "kind": { "type": "user_message", "turn": 1, "text": "bonjour" }
            },
            {
                "session": "s-raisonnement-redige",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "reasoning_delta",
                    "turn": 1,
                    "text": "je pense a *redacted secret*"
                }
            },
            {
                "session": "s-raisonnement-redige",
                "at": state_at_rfc3339(),
                "kind": {
                    "type": "turn_ended",
                    "turn": 1,
                    "outcome": "valid",
                    "response": "voila"
                }
            }
        ]),
        "le raisonnement est expurgé par le Redactor"
    );
}

/// Tâche « Raisonnement dans l'historique » (« borné par tour au plafond par défaut du
/// processus », `../reasoning.sdd`) : le raisonnement relu de l'état est borné **par tour** au
/// plafond par défaut du processus (`DEFAULT_REASONING_CAP_CHARS`, défaut effectif sans pose ;
/// depuis la tâche « Plafond effectif » le chemin HTTP passe `effective_default`, qui vaut cette
/// constante sans `configure_reasoning`) — troncature à une frontière de caractère, et le budget
/// repart à zéro à chaque tour.
#[test]
fn le_raisonnement_de_l_historique_est_borne_par_tour() {
    let plafond = usize::try_from(crate::lymaille::DEFAULT_REASONING_CAP_CHARS)
        .expect("le plafond par défaut tient dans un usize");
    let long = "x".repeat(plafond + 100);
    let state = state_history_fixture(
        "s-raisonnement-borne",
        json!([
            { "role": "user", "content": "premier" },
            {
                "role": "assistant",
                "content": "un",
                "reasoning": { "emitter": "m1", "text": long.clone() },
                "tool_calls": []
            },
            { "role": "user", "content": "second" },
            {
                "role": "assistant",
                "content": "deux",
                "reasoning": { "emitter": "m1", "text": long },
                "tool_calls": []
            }
        ]),
    );
    let rendu = serde_json::to_value(history_events(&state)).expect("le rendu sérialise");
    let tableau = rendu.as_array().expect("le rendu est un tableau");
    let textes: Vec<&str> = tableau
        .iter()
        .filter(|event| event["kind"]["type"] == json!("reasoning_delta"))
        .filter_map(|event| event["kind"]["text"].as_str())
        .collect();
    assert_eq!(
        textes.len(),
        2,
        "deux tours, deux raisonnements rendus : {}",
        textes.len()
    );
    for texte in &textes {
        assert_eq!(
            texte.chars().count(),
            plafond,
            "chaque tour est borné au plafond par défaut du processus"
        );
    }
}

/// Tâche « Plafond effectif » (2026-12-23, `./routes.sdd`) : `None` ou `Some(0)` → aucun
/// `reasoning_delta` — le rendu reçoit le plafond en paramètre (`render_history`), testé sans la
/// cellule de processus ; le reste du tour (texte, fin de tour) est quand même rendu.
#[test]
fn un_plafond_absent_ou_nul_ne_rend_aucun_raisonnement() {
    let state = state_history_fixture(
        "s-raisonnement-plafond-nul",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": { "emitter": "m1", "text": "une pensee qui depasse le plafond" },
                "tool_calls": []
            }
        ]),
    );
    for plafond in [None, Some(0_u64)] {
        let rendu = serde_json::to_value(render_history(&state, &::lymaille::Redactor::new(), plafond))
            .expect("le rendu sérialise");
        let types: Vec<serde_json::Value> = rendu
            .as_array()
            .expect("le rendu est un tableau")
            .iter()
            .map(|event| event["kind"]["type"].clone())
            .collect();
        assert!(
            !types.contains(&json!("reasoning_delta")),
            "plafond {plafond:?} : aucun reasoning_delta : {rendu}"
        );
        assert!(
            types.contains(&json!("turn_ended")),
            "plafond {plafond:?} : le tour reste rendu : {rendu}"
        );
    }
}

/// Tâche « Plafond effectif » (2026-12-23, `./routes.sdd`) : `Some(n)` → au plus `n`
/// caractères de raisonnement **par tour**, le budget repartant à zéro à chaque tour
/// (`Message::User`).
#[test]
fn un_plafond_effectif_borne_le_raisonnement_par_tour() {
    let state = state_history_fixture(
        "s-raisonnement-plafond-3",
        json!([
            { "role": "user", "content": "premier" },
            {
                "role": "assistant",
                "content": "un",
                "reasoning": { "emitter": "m1", "text": "abcdef" },
                "tool_calls": []
            },
            { "role": "user", "content": "second" },
            {
                "role": "assistant",
                "content": "deux",
                "reasoning": { "emitter": "m1", "text": "abcdef" },
                "tool_calls": []
            }
        ]),
    );
    let rendu = serde_json::to_value(render_history(&state, &::lymaille::Redactor::new(), Some(3)))
        .expect("le rendu sérialise");
    let textes: Vec<&str> = rendu
        .as_array()
        .expect("le rendu est un tableau")
        .iter()
        .filter(|event| event["kind"]["type"] == json!("reasoning_delta"))
        .filter_map(|event| event["kind"]["text"].as_str())
        .collect();
    assert_eq!(
        textes,
        vec!["abc", "abc"],
        "chaque tour rend au plus 3 caractères de raisonnement : {rendu}"
    );
}

/// Tâche « Plafond effectif » (2026-12-23, `./routes.sdd`) : le plafond est **par tour** — deux
/// messages d'assistant d'un même tour partagent le budget, le second ne rend rien une fois le
/// plafond épuisé ; le tour se ferme quand même.
#[test]
fn le_plafond_effectif_est_partage_par_les_messages_d_un_meme_tour() {
    let state = state_history_fixture(
        "s-raisonnement-plafond-partage",
        json!([
            { "role": "user", "content": "bonjour" },
            {
                "role": "assistant",
                "content": "un",
                "reasoning": { "emitter": "m1", "text": "abcdef" },
                "tool_calls": []
            },
            {
                "role": "assistant",
                "content": "voila",
                "reasoning": { "emitter": "m1", "text": "abcdef" },
                "tool_calls": []
            }
        ]),
    );
    let rendu = serde_json::to_value(render_history(&state, &::lymaille::Redactor::new(), Some(4)))
        .expect("le rendu sérialise");
    let tableau = rendu.as_array().expect("le rendu est un tableau");
    let textes: Vec<&str> = tableau
        .iter()
        .filter(|event| event["kind"]["type"] == json!("reasoning_delta"))
        .filter_map(|event| event["kind"]["text"].as_str())
        .collect();
    assert_eq!(
        textes,
        vec!["abcd"],
        "les deux messages du même tour partagent le budget de 4 : {rendu}"
    );
    let fin = tableau
        .iter()
        .find(|event| event["kind"]["type"] == json!("turn_ended"))
        .expect("le tour se ferme quand même");
    assert_eq!(
        fin["kind"]["response"],
        json!("voila"),
        "la fin de tour est intacte : {rendu}"
    );
}

/// Fixture de l'instant par message : l'historique est bâti par `History::push` (API publique
/// de `lymaille` 0.5.1), puis injecté dans le JSON d'état comme `state_history_fixture`.
fn state_avec_historique(id: &str, history: &::lymaille::History) -> ::lymaille::SessionState {
    let state = ::lymaille::SessionState::new(
        SessionId::new(id).expect("id de fixture"),
        ::lymaille::AgentRef::new("dev", "empreinte"),
        "c1",
        std::collections::BTreeMap::new(),
        ::lymaille::Timestamp::from_millis(1_730_000_000_000),
    );
    let mut value: serde_json::Value =
        serde_json::from_str(&state.to_json().expect("l'etat se serialise")).expect("JSON d'etat");
    value["history"] = serde_json::to_value(history).expect("l'historique se serialise");
    ::lymaille::SessionState::from_json(&value.to_string()).expect("l'etat historise se relit")
}

/// Un instant d'époque (millisecondes) en RFC 3339 UTC, même conversion que le mapping.
fn rfc3339_de(millis: i64) -> String {
    let moment =
        chrono::DateTime::from_timestamp_millis(millis).expect("un instant d'epoque en portee chrono");
    moment.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// L'instant de création de la fixture d'état (`Timestamp::from_millis(1_730_000_000_000)`)
/// en RFC 3339 UTC, même conversion que le mapping.
fn state_at_rfc3339() -> String {
    rfc3339_de(1_730_000_000_000)
}

/// `Must` (traduction) : table variante → statut, sans contenu de session dans les textes.
#[test]
fn la_traduction_des_erreurs_est_fixe() {
    let cases = [
        (LymailleError::UnknownSubject, StatusCode::FORBIDDEN),
        (LymailleError::Forbidden("x".into()), StatusCode::FORBIDDEN),
        (
            LymailleError::NotFound("session s-1".into()),
            StatusCode::NOT_FOUND,
        ),
        (
            LymailleError::Conflict("turn active".into()),
            StatusCode::CONFLICT,
        ),
        (
            LymailleError::InvalidDefinition("x".into()),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            LymailleError::Store("db down".into()),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (
            LymailleError::Run {
                message: "x".into(),
                retryable: false,
            },
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ];
    for (error, expected) in cases {
        let status = to_rest(error).into_response().status();
        assert_eq!(status, expected, "table de traduction");
    }
}
/// Scenario « les corps de la surface de session sont typés pour TypeScript » (issue #72,
/// ./routes.sdd) : les corps d'ouverture (`{ context, agent? }`), de message (`{ text }`) et
/// les réponses de session, sérialisés en JSON, voient chaque clé apparaître comme propriété
/// de leur déclaration exportée par `export_typescript` de `../interactive/event.sdd`, sans
/// propriété obligatoire en trop et sans `bigint` (aucun champ `u64` ne doit passer là ; la
/// sérialisation serde n'a pas changé — mêmes clés que les champs).
#[test]
fn les_corps_de_la_surface_de_session_sont_types_pour_typescript() {
    let dir = crate::lymaille::interactive::event::tests::scratch_dir("export-routes");
    let rendu =
        crate::lymaille::interactive::event::export_typescript(&dir).expect("l'export TypeScript réussit");
    let corps: Vec<(&str, serde_json::Value)> = vec![
        ("CreateBody", json!({ "context": "c1", "agent": null })),
        ("TextBody", json!({ "text": "bonjour" })),
        (
            "SessionBody",
            serde_json::to_value(super::SessionBody {
                id: "s1".to_owned(),
                kind: ::lymaille::SessionKind::Work,
                agent_id: "dev".to_owned(),
                context: "c1".to_owned(),
            })
            .expect("le corps d'ouverture serialise"),
        ),
        (
            "ResumeBody",
            serde_json::to_value(super::ResumeBody {
                id: "s1".to_owned(),
                kind: ::lymaille::SessionKind::Config,
                agent_id: "dev".to_owned(),
                context: "c1".to_owned(),
                notices: vec!["empreinte changee".to_owned()],
            })
            .expect("le corps de reprise serialise"),
        ),
        (
            "HistoryBody",
            serde_json::to_value(super::HistoryBody {
                events: vec![],
                subagents: vec![],
                todo: vec![],
            })
            .expect("l'historique serialise"),
        ),
    ];
    for (nom, valeur) in corps {
        let chemin = dir.join(format!("{nom}.ts"));
        assert!(rendu.contains(&chemin), "`{nom}.ts` est dans les chemins rendus");
        let texte = std::fs::read_to_string(&chemin).expect("le corps exporté se relit");
        verifier_declaration(nom, &valeur, &texte);
    }
    let session = std::fs::read_to_string(dir.join("SessionBody.ts")).expect("SessionBody.ts est écrit");
    assert!(
        session.contains("kind: SessionKind"),
        "la nature rendue vient du type exporté SessionKind : {session}"
    );
    // Issue #72 (arbitré le 2026-11-16) : les quatre corps de ./routes.rs également dérivés
    // `TS`. Leur ajout à la liste d'`export_typescript` est tâche de ../interactive/event.sdd
    // (inchangée ici) ; la déclaration est lue à la source par le même générateur que
    // l'export. Chaque clé du JSON échantillonné est propriété de la déclaration, aucune
    // propriété obligatoire n'est en trop, et aucun `u64` ne passe en `bigint` (précédent
    // `#[ts(type = "number")]` de ../interactive/event.rs).
    let derives: Vec<(&str, serde_json::Value, String)> = vec![
        (
            "CancelledBody",
            serde_json::to_value(super::CancelledBody { cancelled: true })
                .expect("le corps d'annulation sérialise"),
            ts_text::<super::CancelledBody>(),
        ),
        (
            "ListBody",
            serde_json::to_value(super::ListBody {
                items: vec![session_item_exemple()],
            })
            .expect("le corps de liste sérialise"),
            ts_text::<super::ListBody>(),
        ),
        (
            "SessionItem",
            serde_json::to_value(session_item_exemple()).expect("la ligne de liste sérialise"),
            ts_text::<super::SessionItem>(),
        ),
        (
            "ActivationBody",
            serde_json::to_value(super::ActivationBody {
                name: "ts_prive".to_owned(),
                version: "2.0.0".to_owned(),
                previous_version: Some("1.0.0".to_owned()),
            })
            .expect("le rapport d'activation sérialise"),
            ts_text::<super::ActivationBody>(),
        ),
    ];
    for (nom, valeur, texte) in &derives {
        verifier_declaration(nom, valeur, texte);
    }
    // Amendement du 2026-12-07 (case H7, DSD `FR-6`) : `SessionItem` porte `armed: boolean`.
    let session_item = std::fs::read_to_string(dir.join("SessionItem.ts")).expect("SessionItem.ts est écrit");
    assert!(
        session_item.contains("armed: boolean"),
        "la déclaration SessionItem.ts porte `armed: boolean` : {session_item}"
    );
    // Issue #72 (arbitré le 2026-11-16) : `CreateBody.agent` s'exporte `agent?: string`
    // (`#[ts(optional)]`) ; côté serde rien ne change — un corps sans `agent` reste accepté
    // et tombe sur `None` (l'agent par défaut du type du contexte, `DEC-28`).
    let create = ts_text::<super::CreateBody>();
    assert!(
        create.contains("agent?: string"),
        "le champ agent est typé optionnel : {create}"
    );
    let sans_agent: super::CreateBody = serde_json::from_value(json!({ "context": "c1" }))
        .expect("un corps sans agent reste accepté par serde");
    assert_eq!(sans_agent.context, "c1", "le contexte est lu");
    assert!(sans_agent.agent.is_none(), "l'agent absent tombe sur None");
    std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
}

/// Amendement 0.11.0 (images) : « Le type TypeScript du corps est exporté avec le champ » — la
/// déclaration `TextBody.ts` porte le champ `images` optionnel, rendu **en ligne** (aucun import
/// : la liste d'`export_typescript` de ../interactive/event.rs est inchangée) ; côté serde, un
/// corps sans `images` reste accepté et tombe sur une liste vide.
#[test]
fn le_type_du_corps_de_message_porte_les_images() {
    let dir = crate::lymaille::interactive::event::tests::scratch_dir("export-routes-images");
    crate::lymaille::interactive::event::export_typescript(&dir).expect("l'export TypeScript réussit");
    let text_body = std::fs::read_to_string(dir.join("TextBody.ts")).expect("TextBody.ts est écrit");
    assert!(
        text_body.contains("images?:"),
        "la déclaration TextBody.ts porte le champ images optionnel : {text_body}"
    );
    assert!(
        text_body.contains("image/png")
            && text_body.contains("image/jpeg")
            && text_body.contains("image/webp"),
        "le type en ligne de `images` nomme les trois types acceptés : {text_body}"
    );
    let sans_images: super::TextBody = serde_json::from_value(json!({ "text": "bonjour" }))
        .expect("un corps sans images reste accepté par serde");
    assert_eq!(sans_images.text, "bonjour", "le texte est lu");
    assert!(sans_images.images.is_empty(), "images absent vaut une liste vide");
    std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
}

/// Vérification d'une déclaration de corps contre l'échantillon JSON sérialisé : chaque clé
/// du JSON est une propriété de la déclaration, aucune propriété obligatoire n'est en trop,
/// et aucun champ `u64` ne passe en `bigint` (contrat de l'amendement du 2026-11-13). Partagée
/// par les déclarations lues dans les fichiers d'export et par celles lues à la source.
fn verifier_declaration(nom: &str, valeur: &serde_json::Value, texte: &str) {
    let champs = crate::lymaille::interactive::event::tests::decl_fields(texte);
    let noms: std::collections::BTreeSet<&str> = champs.iter().map(|(champ, ..)| champ.as_str()).collect();
    let cles: std::collections::BTreeSet<&str> = valeur
        .as_object()
        .unwrap_or_else(|| panic!("le corps {nom} sérialise en objet"))
        .keys()
        .map(String::as_str)
        .collect();
    for cle in &cles {
        assert!(
            noms.contains(cle),
            "chaque clé du JSON est propriété de la déclaration : {cle} dans {nom}"
        );
    }
    for (champ, optionnel, _) in &champs {
        assert!(
            *optionnel || cles.contains(champ.as_str()),
            "aucune propriété obligatoire de {nom} n'est en trop : {champ}"
        );
    }
    assert!(!texte.contains("bigint"), "jamais de bigint dans {nom} : {texte}");
}

/// La déclaration ts-rs d'un corps, générée par le même appel qu'`export_one` de
/// `export_typescript` (../interactive/event.rs) — la liste d'export elle-même est tâche de
/// `../interactive/event.sdd` et n'est pas touchée par cette case.
fn ts_text<T>() -> String
where
    T: ts_rs::TS + 'static,
{
    T::export_to_string(&ts_rs::Config::new()).expect("la déclaration ts-rs est générée")
}

/// Ligne de liste d'exemple (mêmes valeurs que la route `GET /conversations`) : la revue
/// rendue `done`, trois tours, épinglée dans ce processus, contexte `c1` et date RFC 3339 UTC
/// (issue #114).
fn session_item_exemple() -> super::SessionItem {
    super::SessionItem {
        id: "s1".to_owned(),
        title: "titre".to_owned(),
        agent: "dev".to_owned(),
        kind: ::lymaille::SessionKind::Work,
        turns: 3,
        review: Some("done".to_owned()),
        armed: true,
        context: "c1".to_owned(),
        updated_at: "2026-11-01T00:00:03.000Z".to_owned(),
    }
}
