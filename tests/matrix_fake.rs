//! Tests d'intégration du faux homeserver Matrix public (`src/matrix/testing.sdd`, feature
//! `matrix-test`) : les deux Scenarios de la spec, exécutés contre un @`MatrixClient` importé sur
//! une base SQLite mémoire, puis un test par ajout `Exposes` de la tâche « Observation
//! (validation 2026-12-23) » (`preset`, `visibility`, `set_membership`, `membership_requests`,
//! `fail_membership_read`). Le faux est l'unique faux pour ces routes (`src/matrix/client.sdd`,
//! amendement 2026-12-23, issue #150) ; les Scenarios unitaires de `src/matrix/client.sdd`
//! l'emploient aussi.
//!
//! Lancement : `cargo test --features matrix-test --test matrix_fake`.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(feature = "matrix-test")]
// Profondeur de layout des futures asynchrones de cette crate, mesurée : 256 (DSD `matrix` DEC-4).
#![recursion_limit = "256"]

use miryad_core::matrix::MatrixClient;
use miryad_core::matrix::MatrixConfig;
use miryad_core::matrix::MatrixError;
use miryad_core::matrix::MessageKind;
use miryad_core::matrix::testing::FakeHomeserver;
use sea_orm::ConnectOptions;
use sea_orm::Database;
use sea_orm::DatabaseConnection;
use sea_orm_migration::MigratorTrait;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

struct StoreMigrator;

impl MigratorTrait for StoreMigrator {
    fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
        miryad_core::matrix::store::migrations()
    }
}

/// Base SQLite mémoire migrée. Une seule connexion : sinon chaque connexion du pool verrait sa
/// propre base mémoire (même pattern que les tests unitaires de `src/matrix/client.rs`).
async fn fresh_db() -> DatabaseConnection {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).min_connections(1);
    let db = Database::connect(opts).await.expect("in-memory sqlite connects");
    StoreMigrator::up(&db, None)
        .await
        .expect("store migrations apply over an empty base");
    db
}

/// Client importé sur le faux homeserver public (compte `@bot:<serveur du faux>`).
async fn imported_client(hs: &FakeHomeserver) -> MatrixClient {
    let db = fresh_db().await;
    let config = MatrixConfig::new(hs.base_url(), "passphrase-150", "pod-fake");
    MatrixClient::import_session(db, config, hs.session())
        .await
        .expect("import_session contre le faux homeserver public")
}

/// Serveur du faux homeserver, extrait de l'identifiant de session `@bot:<serveur>`.
fn fake_server(hs: &FakeHomeserver) -> String {
    hs.session()
        .user_id
        .split_once(':')
        .map_or_else(String::new, |(_, rest)| rest.to_owned())
}

/// Réponse HTTP brute du faux (statut, corps) : le faux sert une requête par connexion et la
/// ferme. `matrix-test` apporte `tokio/net` et `tokio/io-util`.
async fn raw_request(hs: &FakeHomeserver, method: &str, path: &str, body: &str) -> (u16, String) {
    let addr = hs.base_url().trim_start_matches("http://").to_owned();
    let mut stream = TcpStream::connect(&addr)
        .await
        .expect("le faux homeserver écoute");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: {addr}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("la requête est écrite");
    let _ = stream.shutdown().await;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .expect("la réponse est lue jusqu'à la fermeture du faux");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text
        .split_once("\r\n\r\n")
        .expect("en-têtes de la réponse du faux");
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("statut HTTP de la réponse du faux");
    (status, body.to_owned())
}

// Scenario: un hôte éprouve le cycle d'un salon (src/matrix/testing.sdd) — un faux avec
// `@ana:<serveur>` et un client importé ; `ensure_room`, `invite`, `send` puis `remove` :
// `rooms()` porte un salon privé et chiffré où `@ana` est `leave`, et `sent()` porte le message.
#[tokio::test]
async fn hote_eprouve_le_cycle_du_salon() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let ana = format!("@ana:{}", fake_server(&hs));
    hs.add_user(&ana);
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("cycle", "Cycle")
        .await
        .expect("le salon est créé");
    client.invite(&room_id, &ana).await.expect("@ana est invitée");
    client
        .send(
            &room_id,
            "bonjour du cycle",
            None,
            MessageKind::Text,
            None,
            Some("txn-cycle-1"),
        )
        .await
        .expect("le message est envoyé");
    client.remove(&room_id, &ana).await.expect("@ana est retirée");
    let rooms = hs.rooms();
    assert_eq!(rooms.len(), 1, "un seul salon dans le faux : {rooms:?}");
    let room = rooms.first().expect("le salon du cycle");
    assert!(room.private, "le salon est privé : {room:?}");
    assert!(room.encrypted, "le salon est chiffré dès la création : {room:?}");
    assert_eq!(
        room.members
            .iter()
            .find(|(user, _)| user == &ana)
            .map(|(_, membership)| membership.as_str()),
        Some("leave"),
        "@ana termine retirée : {:?}",
        room.members
    );
    let sent = hs.sent();
    assert_eq!(sent.len(), 1, "un seul message envoyé : {sent:?}");
    let event = sent.first().expect("le message envoyé");
    assert_eq!(event.event_type, "m.room.message", "type de l'événement envoyé");
    assert_eq!(
        event.content.get("body").and_then(serde_json::Value::as_str),
        Some("bonjour du cycle"),
        "corps du message envoyé"
    );
}

// Scenario: utilisateur inconnu et droits retirés (src/matrix/testing.sdd) — le faux sans
// `@bob` puis après `deny(salon)` ; `invite` rend `UnknownUser` puis `InsufficientRights`.
#[tokio::test]
async fn utilisateur_inconnu_et_droits_retires() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("salon", "Salon")
        .await
        .expect("le salon est créé");
    let bob = format!("@bob:{}", fake_server(&hs));
    // Le faux ne connaît pas @bob : l'invitation est un 404 M_NOT_FOUND.
    let result = client.invite(&room_id, &bob).await;
    assert!(
        matches!(&result, Err(MatrixError::UnknownUser(id)) if *id == bob),
        "UnknownUser de @bob attendu, obtenu : {result:?}"
    );
    // Droits retirés sur le salon : l'invitation d'un utilisateur connu est un 403 M_FORBIDDEN.
    hs.add_user(&bob);
    hs.deny(&room_id);
    let result = client.invite(&room_id, &bob).await;
    assert!(
        matches!(&result, Err(MatrixError::InsufficientRights(id)) if *id == room_id),
        "InsufficientRights de la salle attendu, obtenu : {result:?}"
    );
}

// Ajout « Observation » (validation 2026-12-23) : `preset` — ceux que la requête de création a
// portés, `None` si absents (src/matrix/testing.sdd, Exposes).
#[tokio::test]
async fn creation_rend_le_preset_porte() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("alertes", "Alertes")
        .await
        .expect("le salon est créé");
    let room = hs
        .rooms()
        .into_iter()
        .find(|room| room.id == room_id)
        .expect("le salon créé");
    assert_eq!(
        room.preset.as_deref(),
        Some("private_chat"),
        "la requête de création porte `private_chat`"
    );
    // Création brute sans `preset` : `None`.
    let (status, _) = raw_request(&hs, "POST", "/_matrix/client/v3/createRoom", r#"{"name":"brut"}"#).await;
    assert_eq!(status, 200, "la création brute est servie");
    let rooms = hs.rooms();
    let room = rooms.last().expect("le salon créé brut");
    assert_eq!(room.preset, None, "aucun `preset` dans la requête : `None`");
}

// Ajout « Observation » (validation 2026-12-23) : `visibility` — ceux que la requête de création
// a portés, `None` si absents (src/matrix/testing.sdd, Exposes). Le `ensure_room` du client réel
// ne la porte pas : ruma 0.25 ne sérialise pas la `Visibility::Private` par défaut (mesuré) ;
// les créations brutes ci-dessous verrouillent les deux branches du faux.
#[tokio::test]
async fn creation_rend_la_visibility_portee() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    // Création brute portant la visibilité : le faux la rend.
    let (status, _) = raw_request(
        &hs,
        "POST",
        "/_matrix/client/v3/createRoom",
        r#"{"name":"publique","visibility":"public"}"#,
    )
    .await;
    assert_eq!(status, 200, "la création brute est servie");
    let rooms = hs.rooms();
    let room = rooms.last().expect("le salon créé brut");
    assert_eq!(
        room.visibility.as_deref(),
        Some("public"),
        "la requête porte `public`"
    );
    // Création brute sans `visibility` : `None`.
    let (status, _) = raw_request(&hs, "POST", "/_matrix/client/v3/createRoom", r#"{"name":"brut"}"#).await;
    assert_eq!(status, 200, "la création brute est servie");
    let rooms = hs.rooms();
    let room = rooms.last().expect("le salon créé brut");
    assert_eq!(
        room.visibility, None,
        "aucune `visibility` dans la requête : `None`"
    );
}

// Ajout « Observation » (validation 2026-12-23) : `set_membership` — pose un état, pour éprouver
// `knock` et `ban` (src/matrix/testing.sdd, Exposes).
#[tokio::test]
async fn set_membership_pose_knock_et_ban() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("salon", "Salon")
        .await
        .expect("le salon est créé");
    let ana = format!("@ana:{}", fake_server(&hs));
    let carol = format!("@carol:{}", fake_server(&hs));
    hs.set_membership(&room_id, &ana, "knock");
    hs.set_membership(&room_id, &carol, "ban");
    // Salon inconnu : sans effet, le salon n'est pas créé.
    hs.set_membership("!inconnu", "@dave", "join");
    assert_eq!(hs.rooms().len(), 1, "le salon inconnu n'est pas créé");
    let room = hs
        .rooms()
        .into_iter()
        .find(|room| room.id == room_id)
        .expect("le salon");
    assert_eq!(
        room.members
            .iter()
            .find(|(user, _)| user == &ana)
            .map(|(_, membership)| membership.as_str()),
        Some("knock"),
        "@ana est postulante : {:?}",
        room.members
    );
    assert_eq!(
        room.members
            .iter()
            .find(|(user, _)| user == &carol)
            .map(|(_, membership)| membership.as_str()),
        Some("ban"),
        "@carol est banni : {:?}",
        room.members
    );
}

// Ajout « Observation » (validation 2026-12-23) : `membership_requests` — les requêtes `invite`
// et `kick` reçues, dans l'ordre : action, salon, utilisateur
// (src/matrix/testing.sdd, Exposes). Les rejeux du client lisent l'appartenance et n'émettent
// rien : une seule entrée par opération.
#[tokio::test]
async fn membership_requests_porte_action_salon_utilisateur() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let ana = format!("@ana:{}", fake_server(&hs));
    hs.add_user(&ana);
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("salon", "Salon")
        .await
        .expect("le salon est créé");
    assert!(hs.membership_requests().is_empty(), "aucune demande au départ");
    client.invite(&room_id, &ana).await.expect("@ana est invitée");
    client
        .invite(&room_id, &ana)
        .await
        .expect("rejeu : appartenance `invite` lue, rien n'est émis");
    client.remove(&room_id, &ana).await.expect("@ana est retirée");
    client
        .remove(&room_id, &ana)
        .await
        .expect("rejeu : appartenance `leave` lue, rien n'est émis");
    assert_eq!(
        hs.membership_requests(),
        vec![
            ("invite".to_owned(), room_id.clone(), ana.clone()),
            ("kick".to_owned(), room_id, ana),
        ],
        "une seule invitation et un seul retrait, dans l'ordre (action, salon, utilisateur)"
    );
}

// Ajout « Observation » (validation 2026-12-23) : `fail_membership_read` — après une invitation
// ou un retrait refusé, la lecture suivante de l'appartenance répond `502` : panne passagère
// (src/matrix/testing.sdd, Exposes). La lecture d'avant refus répond normalement : la panne ne
// frappe que la lecture qui suit le refus.
#[tokio::test]
async fn fail_membership_read_fait_echouer_la_lecture_apres_un_refus() {
    let hs = FakeHomeserver::start()
        .await
        .expect("le faux homeserver écoute sur un port local libre");
    let ana = format!("@ana:{}", fake_server(&hs));
    hs.add_user(&ana);
    let client = imported_client(&hs).await;
    let room_id = client
        .ensure_room("salon", "Salon")
        .await
        .expect("le salon est créé");
    hs.deny(&room_id);
    hs.fail_membership_read(&room_id);
    let state_path = format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.member/{ana}");
    // Avant tout refus : la lecture d'appartenance répond normalement (`404`, @ana jamais membre).
    let (status, _) = raw_request(&hs, "GET", &state_path, "").await;
    assert_eq!(status, 404, "la lecture d'avant refus est normale");
    // Invitation refusée (droits retirés) : l'armement se convertit en panne.
    let body = format!(r#"{{"user_id":"{ana}"}}"#);
    let (status, _) = raw_request(
        &hs,
        "POST",
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &body,
    )
    .await;
    assert_eq!(status, 403, "l'invitation est refusée");
    // La lecture suivante répond `502` : panne passagère.
    let (status, _) = raw_request(&hs, "GET", &state_path, "").await;
    assert_eq!(status, 502, "la lecture d'appartenance après refus répond 502");
    // Panne passagère : la lecture suivante répond normalement.
    let (status, _) = raw_request(&hs, "GET", &state_path, "").await;
    assert_eq!(status, 404, "la panne est passagère");
}
