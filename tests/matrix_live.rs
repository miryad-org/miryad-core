//! Tests live du client Matrix contre un homeserver réel (`src/matrix/client.sdd` Tâche D,
//! `src/matrix/sync.sdd` Scenarios « test live »). Tous `#[ignore]` : lancés avec
//! `cargo test --features matrix --test matrix_live -- --ignored`, ils exigent les variables
//! d'environnement ci-dessous et échouent explicitement si l'une manque (pas de skip silencieux).
//!
//! - `MIRYAD_MATRIX_HOMESERVER` : URL du homeserver de développement.
//! - `MIRYAD_MATRIX_PASSPHRASE` : passphrase du store de chiffrement (jamais affichée).
//! - `MIRYAD_MATRIX_ROOM` : identifiant de la salle de test, forme `!x:y` (`send` n'accepte pas d'alias).
//! - `MIRYAD_MATRIX_SESSION` : JSON `{"user_id", "device_id", "access_token", "refresh_token"?}`
//!   (`SessionImport`). Les jetons ne sont jamais affichés, y compris en cas d'échec.
//! - `MIRYAD_TEST_PG_URL` : URL PostgreSQL du banc de test (jamais affichée — elle porte un mot de
//!   passe). Chaque test y ouvre un schéma neuf isolé pour le store Matrix, migrations du store
//!   appliquées (amendement 2026-12-14, E3 : ce banc n'emploie plus SQLite) ; sans elle, échec
//!   explicite (pas de repli SQLite). Exception : le banc de persistance
//!   `persisted_session_survives_token_expiry` garde son propre schéma persistant (`MIRYAD_MATRIX_PG_URL`).
//! - `MIRYAD_MATRIX_MAS_URL` : URL directe de MAS (API de compatibilité), pour
//!   `imported_session_is_refreshed` (issue #133) : le relais local du test y envoie `/login`,
//!   `/logout` et `/refresh`, tout le reste va à `MIRYAD_MATRIX_HOMESERVER`.
//! - `MIRYAD_MATRIX_PASSWORD_USER` et `MIRYAD_MATRIX_PASSWORD` : compte à mot de passe créé par
//!   le banc (`e2e/matrix-up.sh`) pour le même test. **Secrets** : jamais affichés.
//!
//! Couverts ici : connexion par `import_session`, envoi idempotent par `txn_id`, ordre chronologique
//! de `recent_messages`, non-remise des messages du bot par `run_sync` puis arrêt propre ; et
//! (tâche D bis, issue #87) relation de fil relue par `recent_messages`, réponse, édition et rejeu
//! du `txn_id` sur chacun, échec rapide d'une relation vers un événement inconnu (`matrix#OI-7`,
//! point (b), assertion `EventNotFound` depuis la tâche J du 2026-11-22). Et (issue #133,
//! amendement 2026-12-14 de `src/matrix/client.sdd`) : une session importée avec un `refresh_token`
//! de `/login` rafraîchie à l'expiration du jeton d'accès, rotation persistée, reconstruction par
//! `connect` puis seconde expiration (`imported_session_is_refreshed`). Et (issue #150,
//! amendement 2026-12-23 de `src/matrix/client.sdd`, `matrix#FR-19`) : le cycle complet d'un salon
//! privé — `ensure_room` deux fois (même identifiant, chiffré dès la création), puis invitation et
//! retrait rejouables d'un compte local jamais connecté (`ensure_room_invite_remove_cycle`) ; le
//! comportement de l'invitation d'un compte jamais connecté est consigné à l'exécution.
//!
//! À écrire quand un second compte de test existe (scénarios à deux comptes ou deux processus,
//! non écrits à ce jour) :
//! - « un seul synchronisateur par compte » : deux processus appellent `run_sync` avec le même
//!   compte et deux `holder_name` ; un message d'un second compte n'est reçu que par un des deux.
//! - « un arrêt propre libère le bail » : le détenteur reçoit `shutdown` et rend `Ok(())` ; l'autre
//!   obtient le bail en moins de 10 secondes.
//! - « réception d'un message d'un autre compte » : un message émis par un second compte est remis
//!   au handler, avec son corps (aucun test ne prouve encore la boucle de remise positive).
//! - envoi depuis un réplica qui ne tient pas le bail, salle chiffrée (`client.sdd`, hypothèse
//!   retenue le 2026-10-06 : à éprouver avec deux processus).
//!
//! Banc interactif `device_code_login_then_echo` (`#[ignore]`, un humain est requis) : variables
//! `MIRYAD_MATRIX_HOMESERVER`, `MIRYAD_MATRIX_PASSPHRASE`, `MIRYAD_MATRIX_INVITER` (identifiant
//! `@user:server` autorisé à écrire au bot), optionnelles `MIRYAD_MATRIX_CA` (**contenu** PEM, jamais
//! un chemin) et `MIRYAD_MATRIX_ECHO_TIMEOUT_SECS` (défaut 600). Le test affiche
//! `DEVICE_CODE_PROMPT url=… code=…` puis `ECHO_READY user_id=…` ; il répond au premier message de
//! l'invité par `écho de <invité> : <corps>`. Lancement :
//! `cargo test --no-default-features --features matrix --test matrix_live device_code_login_then_echo -- --ignored --nocapture`.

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
#![cfg(feature = "matrix")]
// Profondeur de layout des futures asynchrones de cette crate, mesurée : 256 (DSD `matrix` DEC-4).
#![recursion_limit = "256"]

use std::io::Write;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::any;
use miryad_core::matrix::{
    MatrixClient, MatrixConfig, MatrixError, MatrixEventHandler, MatrixMessage, MessageKind, MessageRelation,
    SessionImport,
};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};
use sea_orm_migration::MigratorTrait;
use tokio::sync::oneshot;

/// Variables requises par les tests live, listées dans chaque message d'erreur.
const REQUIRED_ENV: [&str; 4] = [
    "MIRYAD_MATRIX_HOMESERVER",
    "MIRYAD_MATRIX_PASSPHRASE",
    "MIRYAD_MATRIX_ROOM",
    "MIRYAD_MATRIX_SESSION",
];

/// Délai laissé à la boucle de sync pour recevoir (ou non) le message envoyé par le bot lui-même.
const OWN_MESSAGE_WAIT: Duration = Duration::from_secs(8);

/// Délai maximal accordé à un `send` vers un événement inconnu (tâche J, `matrix#OI-7` (b)) :
/// la vérification de racine est une requête unique, jamais la retente prolongée d'un 500.
const UNKNOWN_RELATION_BUDGET: Duration = Duration::from_secs(5);

/// Paramètres lus dans l'environnement. `Debug` absent : la session contient des jetons.
struct Live {
    homeserver: String,
    passphrase: String,
    room: String,
    session: SessionImport,
    suffix: String,
}

/// Décodage de `MIRYAD_MATRIX_SESSION`. Le message d'erreur ne reprend jamais la valeur reçue.
#[derive(serde::Deserialize)]
struct SessionJson {
    user_id: String,
    device_id: String,
    access_token: String,
    refresh_token: Option<String>,
    /// Durée de vie du jeton d'accès en millisecondes, annoncée par MAS au login de
    /// compatibilité (`expires_in_ms`) ; absente des sessions importées du banc.
    expires_in_ms: Option<i64>,
}

struct StoreMigrator;

impl MigratorTrait for StoreMigrator {
    fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
        miryad_core::matrix::store::migrations()
    }
}

/// Handler enregistreur : compte les messages remis, sans jamais en afficher le contenu.
struct Recorder {
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MatrixEventHandler for Recorder {
    async fn on_message(&self, _message: MatrixMessage) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

/// Lit les quatre variables ; échoue en nommant toutes celles qui manquent.
fn live_env() -> Live {
    let missing: Vec<&str> = REQUIRED_ENV
        .iter()
        .copied()
        .filter(|name| !std::env::var(name).is_ok_and(|value| !value.is_empty()))
        .collect();
    assert!(
        missing.is_empty(),
        "variables d'environnement absentes : {}. Variables requises pour les tests live : {}",
        missing.join(", "),
        REQUIRED_ENV.join(", ")
    );
    let session_raw = std::env::var("MIRYAD_MATRIX_SESSION").unwrap_or_default();
    let parsed: SessionJson = serde_json::from_str(&session_raw).unwrap_or_else(|_| {
        panic!(
            "MIRYAD_MATRIX_SESSION : JSON invalide, attendu {{\"user_id\", \"device_id\", \"access_token\", \"refresh_token\"?}}"
        )
    });
    Live {
        homeserver: std::env::var("MIRYAD_MATRIX_HOMESERVER").unwrap_or_default(),
        passphrase: std::env::var("MIRYAD_MATRIX_PASSPHRASE").unwrap_or_default(),
        room: std::env::var("MIRYAD_MATRIX_ROOM").unwrap_or_default(),
        session: SessionImport {
            user_id: parsed.user_id,
            device_id: parsed.device_id,
            access_token: parsed.access_token,
            refresh_token: parsed.refresh_token,
        },
        suffix: unique_suffix(),
    }
}

/// Suffixe unique par exécution (processus + horodatage) : corps et `txn_id` ne collisionnent pas
/// avec ceux d'une exécution précédente.
fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    format!("{}-{nanos}", std::process::id())
}

/// URL PostgreSQL du banc de test ; échec explicite si `MIRYAD_TEST_PG_URL` est absente ou vide,
/// dans le même style que les `MIRYAD_MATRIX_*` (pas de repli silencieux, pas de SQLite). L'URL
/// n'est jamais affichée : elle porte un mot de passe.
fn pg_url_banc() -> String {
    std::env::var("MIRYAD_TEST_PG_URL")
        .ok()
        .filter(|url| !url.is_empty())
        .unwrap_or_else(|| {
            panic!(
                "variables d'environnement absentes : MIRYAD_TEST_PG_URL. Variable requise pour \
                 les tests live : un schéma PostgreSQL neuf et isolé pour le store Matrix."
            )
        })
}

/// Schéma PostgreSQL neuf `t_<10 chiffres>_<8 hex>` sur `MIRYAD_TEST_PG_URL`, migrations du store
/// Matrix appliquées (amendement 2026-12-14, E3 : ce banc n'emploie plus SQLite). Le `search_path`
/// du pool est ce schéma **puis `public`** — le type `vector` de l'extension `pgvector` du banc vit
/// dans `public` (case V1, `src/matrix/store/test_support.sdd`). Les messages d'échec ne citent
/// jamais l'URL (mot de passe) : l'erreur d'origine est épurée.
async fn fresh_db() -> DatabaseConnection {
    let url = pg_url_banc();
    // L'erreur d'origine est conservée pour le diagnostic, l'URL (mot de passe) en est retirée.
    let scrub = |what: &str, err: sea_orm::DbErr| -> String {
        format!(
            "PostgreSQL de test : {what} : {}",
            err.to_string().replace(url.as_str(), "<url>")
        )
    };
    let boot = Database::connect(url.as_str())
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("connexion d'amorçage impossible", err)));
    let maintenant = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duree| duree.as_secs());
    let schema = format!("t_{maintenant:010}_{:08x}", rand::random::<u32>());
    boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("création du schéma de test impossible", err)));
    boot.close()
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("fermeture de l'amorçage impossible", err)));
    let mut opts = ConnectOptions::new(url.clone());
    opts.set_schema_search_path(format!("{schema},public"));
    let db = Database::connect(opts)
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("pool sur le schéma de test impossible", err)));
    StoreMigrator::up(&db, None)
        .await
        .expect("migrations du store Matrix appliquées");
    db
}

/// Client connecté par `import_session` sur une base neuve.
async fn connect(live: &Live) -> MatrixClient {
    let db = fresh_db().await;
    let config = MatrixConfig::new(
        &live.homeserver,
        &live.passphrase,
        format!("live-test-{}", live.suffix),
    );
    MatrixClient::import_session(db, config, live.session.clone())
        .await
        .expect("import_session : connexion au homeserver de test")
}

#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn import_session_connects_bot() {
    let live = live_env();
    let client = connect(&live).await;
    let user_id = client.user_id();
    assert!(!user_id.is_empty(), "user_id vide après import_session");
    assert_eq!(
        user_id, live.session.user_id,
        "user_id du client différent de celui de la session importée"
    );
}

#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn send_with_same_txn_id_is_idempotent() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");
    let body = format!("miryad live test idempotent {}", live.suffix);
    let txn = format!("live-idem-{}", live.suffix);

    let first = client
        .send(&room, &body, None, MessageKind::Text, None, Some(&txn))
        .await
        .expect("premier envoi");
    let second = client
        .send(&room, &body, None, MessageKind::Text, None, Some(&txn))
        .await
        .expect("second envoi avec le même txn_id");
    assert_eq!(first, second, "même txn_id : même event_id attendu");

    let messages = client
        .recent_messages(&room, 50)
        .await
        .expect("recent_messages de la salle de test");
    let copies = messages.iter().filter(|message| message.body == body).count();
    assert_eq!(
        copies, 1,
        "un seul message doit porter le corps unique de ce test"
    );
}

#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn recent_messages_is_chronological() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");
    let first_body = format!("miryad live test ordre a {}", live.suffix);
    let second_body = format!("miryad live test ordre b {}", live.suffix);

    client
        .send(&room, &first_body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du premier message");
    client
        .send(&room, &second_body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du second message");

    let messages = client
        .recent_messages(&room, 50)
        .await
        .expect("recent_messages de la salle de test");
    let position_first = messages
        .iter()
        .position(|message| message.body == first_body)
        .expect("premier message présent dans recent_messages");
    let position_second = messages
        .iter()
        .position(|message| message.body == second_body)
        .expect("second message présent dans recent_messages");
    assert!(
        position_first < position_second,
        "ordre croissant attendu : le premier envoi doit précéder le second"
    );
    assert!(
        messages
            .windows(2)
            .all(|pair| pair[0].timestamp_ms <= pair[1].timestamp_ms),
        "horodatages non croissants dans recent_messages"
    );
}

#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn run_sync_never_delivers_own_messages_and_stops_cleanly() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");

    let calls = Arc::new(AtomicUsize::new(0));
    let handler: Arc<dyn MatrixEventHandler> = Arc::new(Recorder {
        calls: Arc::clone(&calls),
    });
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let runner = client.clone();
    let task = tokio::spawn(async move {
        runner
            .run_sync(handler, async move {
                let _ = stop_rx.await;
            })
            .await
    });

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !task.is_finished(),
        "run_sync s'est terminé avant shutdown (bail refusé ou erreur de sync)"
    );

    let body = format!("miryad live test bot {}", live.suffix);
    client
        .send(&room, &body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du message du bot");
    tokio::time::sleep(OWN_MESSAGE_WAIT).await;

    assert!(
        !task.is_finished(),
        "run_sync s'est terminé pendant l'attente du message du bot"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "le handler ne doit jamais recevoir un message du bot lui-même"
    );

    let _ = stop_tx.send(());
    let result = task.await.expect("tâche run_sync jointe");
    result.expect("run_sync doit rendre Ok(()) après shutdown");
}

/// Délai maximal accordé à la publication de l'identité de cross-signing sur le homeserver
/// (`master_keys`), pas de 1 s entre deux interrogations du serveur.
const CROSS_SIGNING_WAIT: Duration = Duration::from_secs(60);

/// Pas entre deux interrogations du serveur (`POST /_matrix/client/v3/keys/query`).
const CROSS_SIGNING_POLL_STEP: Duration = Duration::from_secs(1);

/// Interroge le homeserver en HTTP brut au nom du bot (`POST
/// /_matrix/client/v3/keys/query`, corps `{"device_keys": {"<user_id>": []}}`) : `true` dès que
/// la réponse porte `master_keys[<user_id>]`. Un refus HTTP ou une réponse sans la clé maîtresse
/// rend `false` (l'appelant rejoue la requête). Le jeton d'accès n'est jamais affiché : il ne
/// figure ni dans l'URL ni dans le corps, et seul le statut HTTP est cité.
async fn master_keys_published(homeserver: &str, access_token: &str, user_id: &str) -> bool {
    let body = serde_json::json!({"device_keys": {user_id: []}});
    let response = reqwest::Client::new()
        .post(format!("{homeserver}/_matrix/client/v3/keys/query"))
        .bearer_auth(access_token)
        .json(&body)
        .send()
        .await
        .expect("keys/query : requête émise");
    let status = response.status();
    if !status.is_success() {
        return false;
    }
    let text = response.text().await.expect("keys/query : corps lu");
    let parsed: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|_| panic!("keys/query : JSON inattendu du corps (non affiché)"));
    parsed
        .get("master_keys")
        .and_then(|master_keys| master_keys.get(user_id))
        .is_some()
}

/// L'identité de cross-signing du bot doit être publiée sur le homeserver : après connexion par
/// `import_session` et lancement de `run_sync` (comme
/// `run_sync_never_delivers_own_messages_and_stops_cleanly`), une interrogation HTTP brute de
/// `POST /_matrix/client/v3/keys/query` doit finir par contenir `master_keys[<user_id>]` — au
/// plus 60 s, un pas de 1 s entre deux interrogations. Le jeton d'accès n'est jamais affiché.
#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn cross_signing_identity_is_published() {
    let live = live_env();
    let client = connect(&live).await;
    let user_id = client.user_id();

    let calls = Arc::new(AtomicUsize::new(0));
    let handler: Arc<dyn MatrixEventHandler> = Arc::new(Recorder {
        calls: Arc::clone(&calls),
    });
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let runner = client.clone();
    let task = tokio::spawn(async move {
        runner
            .run_sync(handler, async move {
                let _ = stop_rx.await;
            })
            .await
    });

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !task.is_finished(),
        "run_sync s'est terminé avant l'interrogation des clés (bail refusé ou erreur de sync)"
    );

    // Au plus 60 s, un pas de 1 s : la réponse de `keys/query` doit finir par contenir
    // `master_keys[<user_id>]`.
    let deadline = Instant::now() + CROSS_SIGNING_WAIT;
    let mut published = false;
    while Instant::now() < deadline {
        if master_keys_published(&live.homeserver, &live.session.access_token, &user_id).await {
            published = true;
            break;
        }
        tokio::time::sleep(CROSS_SIGNING_POLL_STEP).await;
    }

    // Arrêt de la boucle de sync comme le test modèle, puis jugement.
    let _ = stop_tx.send(());
    let result = task.await.expect("tâche run_sync jointe");
    assert!(
        published,
        "master_keys[{user_id}] absent de toutes les réponses de keys/query pendant {} s",
        CROSS_SIGNING_WAIT.as_secs()
    );
    result.expect("run_sync doit rendre Ok(()) après shutdown");
}

// ---------------------------------------------------------------------------
// Tâche D bis (2026-11-16, issue #87) : relation de fil, réponse, édition — chacun avec
// rejeu immédiat du même `txn_id` (aucun doublon) — et mesure du comportement de Palpo face
// à une relation vers un événement inconnu (`matrix#OI-7`, point (b)). Le Scenario
// « relation, réponse, édition et rejeu idempotent » de `src/matrix/client.sdd`, dont le
// volet « `edit` d'un message d'un autre compte rend NotAuthor » attend le second compte
// listé en tête du fichier.
// ---------------------------------------------------------------------------

/// Nom de serveur de la session importée, pour construire un `event_id` bien formé mais
/// nécessairement inexistant (`$…:<serveur>`).
fn server_name(live: &Live) -> String {
    live.session
        .user_id
        .split_once(':')
        .map_or_else(|| "localhost".to_owned(), |(_, server)| server.to_owned())
}

/// Cas (a) + (d) : message envoyé dans un fil (`MessageRelation::Thread`, `latest = None`) avec
/// un `txn_id` rejoué deux fois — `recent_messages` doit le relire une seule fois, avec
/// `thread_root` = la racine et le repli `in_reply_to` vers cette même racine (Scenario
/// « relation, réponse, édition et rejeu idempotent », `matrix#FR-9` / `matrix#DEC-3`).
#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn send_in_thread_relreads_thread_root() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");

    let root_body = format!("miryad live test fil racine {}", live.suffix);
    let root_id = client
        .send(&room, &root_body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du message racine");

    let thread_body = format!("miryad live test fil réponse {}", live.suffix);
    let relation = MessageRelation::Thread {
        root: root_id.clone(),
        latest: None,
    };
    let txn = format!("live-thread-{}", live.suffix);
    let first = client
        .send(
            &room,
            &thread_body,
            None,
            MessageKind::Text,
            Some(&relation),
            Some(&txn),
        )
        .await
        .expect("envoi dans le fil");
    let second = client
        .send(
            &room,
            &thread_body,
            None,
            MessageKind::Text,
            Some(&relation),
            Some(&txn),
        )
        .await
        .expect("rejeu du même txn_id dans le fil");
    assert_eq!(first, second, "même txn_id : même event_id attendu");

    let messages = client
        .recent_messages(&room, 50)
        .await
        .expect("recent_messages de la salle de test");
    let copies: Vec<&MatrixMessage> = messages
        .iter()
        .filter(|message| message.body == thread_body)
        .collect();
    assert_eq!(copies.len(), 1, "aucun doublon attendu pour le même txn_id");
    let message = copies
        .first()
        .copied()
        .expect("message de fil présent dans recent_messages");
    assert_eq!(
        message.thread_root.as_deref(),
        Some(root_id.as_str()),
        "thread_root doit porter la racine du fil (m.thread relu par recent_messages)"
    );
    assert_eq!(
        message.in_reply_to.as_deref(),
        Some(root_id.as_str()),
        "repli m.in_reply_to vers la racine attendu (latest = None, is_falling_back)"
    );

    let root_message = messages
        .iter()
        .find(|message| message.body == root_body)
        .expect("message racine présent dans recent_messages");
    assert_eq!(root_message.thread_root, None, "la racine est un message à plat");
    assert_eq!(root_message.in_reply_to, None, "la racine ne répond à rien");
}

/// Cas (b) + (d) : réponse (`MessageRelation::Reply`) vers un premier message, `txn_id` rejoué
/// deux fois — `recent_messages` doit la relire une seule fois avec `in_reply_to` = l'événement
/// visé et `thread_root = None` (arbitré le 2026-11-16 : `Reply` ne forme pas de fil).
#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn send_reply_relreads_in_reply_to() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");

    let target_body = format!("miryad live test réponse cible {}", live.suffix);
    let target_id = client
        .send(&room, &target_body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du message visé");

    let reply_body = format!("miryad live test réponse {}", live.suffix);
    let relation = MessageRelation::Reply {
        to: target_id.clone(),
    };
    let txn = format!("live-reply-{}", live.suffix);
    let first = client
        .send(
            &room,
            &reply_body,
            None,
            MessageKind::Text,
            Some(&relation),
            Some(&txn),
        )
        .await
        .expect("envoi de la réponse");
    let second = client
        .send(
            &room,
            &reply_body,
            None,
            MessageKind::Text,
            Some(&relation),
            Some(&txn),
        )
        .await
        .expect("rejeu du même txn_id pour la réponse");
    assert_eq!(first, second, "même txn_id : même event_id attendu");

    let messages = client
        .recent_messages(&room, 50)
        .await
        .expect("recent_messages de la salle de test");
    let copies: Vec<&MatrixMessage> = messages
        .iter()
        .filter(|message| message.body == reply_body)
        .collect();
    assert_eq!(copies.len(), 1, "aucun doublon attendu pour le même txn_id");
    let message = copies
        .first()
        .copied()
        .expect("réponse présente dans recent_messages");
    assert_eq!(
        message.in_reply_to.as_deref(),
        Some(target_id.as_str()),
        "in_reply_to doit porter l'événement visé (m.in_reply_to relu par recent_messages)"
    );
    assert_eq!(
        message.thread_root, None,
        "une Reply ne forme pas de fil (EnforceThread::Unthreaded, arbitré le 2026-11-16)"
    );
}

/// Cas (c) + (d) : `MatrixClient::edit` avec un `txn_id` rejoué deux fois — le corps remplacé
/// doit être visible dans `recent_messages`, une seule fois, et `edit` doit rendre l'`event_id`
/// de l'événement de **remplacement** (différent de l'original, `matrix#FR-10`). L'historique
/// étant brut (les `m.replace` ne sont pas filtrés ni agrégés), le remplacement apparaît avec son
/// corps de repli, préfixé ou non par la convention « ` * ` » : d'où `contains`.
#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn edit_body_visible_in_recent_messages() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");

    let original_body = format!("miryad live test édition avant {}", live.suffix);
    let original_id = client
        .send(&room, &original_body, None, MessageKind::Text, None, None)
        .await
        .expect("envoi du message à éditer");

    let edited_body = format!("miryad live test édition après {}", live.suffix);
    let txn = format!("live-edit-{}", live.suffix);
    let first = client
        .edit(
            &room,
            &original_id,
            &edited_body,
            None,
            MessageKind::Text,
            Some(&txn),
        )
        .await
        .expect("édition du message");
    let second = client
        .edit(
            &room,
            &original_id,
            &edited_body,
            None,
            MessageKind::Text,
            Some(&txn),
        )
        .await
        .expect("rejeu du même txn_id pour l'édition");
    assert_eq!(
        first, second,
        "même txn_id : même event_id de remplacement attendu"
    );
    assert_ne!(
        first, original_id,
        "edit rend l'event_id de l'événement de remplacement, pas celui de l'original"
    );

    let messages = client
        .recent_messages(&room, 50)
        .await
        .expect("recent_messages de la salle de test");
    let editions: Vec<&MatrixMessage> = messages
        .iter()
        .filter(|message| message.body.contains(&edited_body))
        .collect();
    assert_eq!(
        editions.len(),
        1,
        "le corps édité doit être visible une seule fois dans recent_messages (aucun doublon de \
         l'édition rejouée)"
    );
}

/// Cas (e) — une relation vers un événement inconnu échoue **vite** (arbitré le 2026-11-22,
/// `matrix#OI-7`, point (b) ; réécrit en assertion par la tâche J de `src/matrix/client.sdd`,
/// ancienne mesure `relation_to_unknown_event_measures_palpo`) :
///
/// - `Reply` : la spec promet `Err(MatrixError::EventNotFound)` (`from_fetch_error` : 404 du
///   `make_reply_event` traduit, toute autre erreur non retryable devenant `EventNotFound`).
/// - `Thread` : la racine est **vérifiée avant l'envoi** depuis la tâche J — même récupération
///   d'événement que la `Reply`, même traduction. Une racine bien formée mais inconnue rend
///   `EventNotFound` en quelques secondes au plus : le 500 de Palpo sur `/send` (constat d'origine,
///   SDK qui retente plus de 300 s) ne doit plus jamais être atteint, et aucun message n'est
///   publié. Le délai borné ci-dessous prouve l'absence de retente prolongée.
#[ignore = "nécessite un homeserver Matrix réel : voir les variables MIRYAD_MATRIX_*"]
#[tokio::test]
async fn relation_to_unknown_event_fails_fast() {
    let live = live_env();
    let client = connect(&live).await;
    let room = client
        .join_room(&live.room)
        .await
        .expect("join_room de la salle de test");
    let unknown = format!("$miryad-inexistant-{}:{}", live.suffix, server_name(&live));

    let reply = client
        .send(
            &room,
            &format!("miryad live test inconnu reply {}", live.suffix),
            None,
            MessageKind::Text,
            Some(&MessageRelation::Reply { to: unknown.clone() }),
            None,
        )
        .await;
    assert!(
        matches!(&reply, Err(MatrixError::EventNotFound(id)) if id == &unknown),
        "une Reply vers un événement inconnu doit rendre EventNotFound de l'identifiant visé \
         (matrix#FR-13, from_fetch_error) — obtenu {reply:?}"
    );

    let start = Instant::now();
    let thread = tokio::time::timeout(UNKNOWN_RELATION_BUDGET, async {
        client
            .send(
                &room,
                &format!("miryad live test inconnu thread {}", live.suffix),
                None,
                MessageKind::Text,
                Some(&MessageRelation::Thread {
                    root: unknown.clone(),
                    latest: None,
                }),
                None,
            )
            .await
    })
    .await
    .expect(
        "un fil vers une racine inconnue doit rendre la main en moins de 5 s (tâche J, \
             jamais de retente prolongée du 500 de Palpo)",
    );
    println!(
        "OI-7(b) thread racine inconnue : {} en {:.1?}",
        match &thread {
            Ok(id) => format!("accepté, event_id={id}"),
            Err(err) => format!("refusé : {err}"),
        },
        start.elapsed()
    );
    assert!(
        matches!(&thread, Err(MatrixError::EventNotFound(id)) if id == &unknown),
        "un Thread vers une racine inconnue doit rendre EventNotFound de cette racine avant \
         tout envoi (Scenario « un fil vers une racine inconnue échoue vite », tâche J) — \
         obtenu {thread:?}"
    );
}

/// Variables du banc interactif, listées dans le message d'erreur si l'une manque.
const INTERACTIVE_REQUIRED_ENV: [&str; 3] = [
    "MIRYAD_MATRIX_HOMESERVER",
    "MIRYAD_MATRIX_PASSPHRASE",
    "MIRYAD_MATRIX_INVITER",
];

/// Délai d'attente de l'écho par défaut, en secondes.
const DEFAULT_ECHO_TIMEOUT_SECS: u64 = 600;

/// Délai laissé à `run_sync` pour démarrer (sync initial) avant d'annoncer `ECHO_READY`.
const SYNC_STARTUP_DELAY: Duration = Duration::from_secs(3);

/// Paramètres du banc interactif. `Debug` absent : la passphrase y figure.
struct Interactive {
    homeserver: String,
    passphrase: String,
    inviter: String,
    ca_cert: Option<String>,
    timeout: Duration,
}

/// Lit les variables du banc interactif ; échoue en nommant celles qui manquent.
fn interactive_env() -> Interactive {
    let missing: Vec<&str> = INTERACTIVE_REQUIRED_ENV
        .iter()
        .copied()
        .filter(|name| !std::env::var(name).is_ok_and(|value| !value.is_empty()))
        .collect();
    assert!(
        missing.is_empty(),
        "variables d'environnement absentes : {}. Variables requises pour device_code_login_then_echo : {}",
        missing.join(", "),
        INTERACTIVE_REQUIRED_ENV.join(", ")
    );
    // Contenu PEM attendu : un chemin de fichier est refusé sans écho de sa valeur.
    let ca_cert = match std::env::var("MIRYAD_MATRIX_CA") {
        Ok(pem) if !pem.trim().is_empty() => {
            assert!(
                pem.contains("-----BEGIN CERTIFICATE-----"),
                "MIRYAD_MATRIX_CA : contenu PEM attendu (le certificat lui-même, pas un chemin de fichier)"
            );
            Some(pem)
        }
        _ => None,
    };
    let timeout_secs = match std::env::var("MIRYAD_MATRIX_ECHO_TIMEOUT_SECS") {
        Ok(raw) if !raw.trim().is_empty() => raw.trim().parse::<u64>().unwrap_or_else(|_| {
            panic!("MIRYAD_MATRIX_ECHO_TIMEOUT_SECS : nombre entier de secondes attendu")
        }),
        _ => DEFAULT_ECHO_TIMEOUT_SECS,
    };
    Interactive {
        homeserver: std::env::var("MIRYAD_MATRIX_HOMESERVER").unwrap_or_default(),
        passphrase: std::env::var("MIRYAD_MATRIX_PASSPHRASE").unwrap_or_default(),
        inviter: std::env::var("MIRYAD_MATRIX_INVITER").unwrap_or_default(),
        ca_cert,
        timeout: Duration::from_secs(timeout_secs),
    }
}

/// Répond `écho de <invité> : <corps>` au premier message de l'invité, puis signale au test
/// l'identifiant de l'écho (ou l'erreur d'envoi). Les messages suivants sont ignorés.
struct EchoOnce {
    inviter: String,
    client: MatrixClient,
    signal: Mutex<Option<oneshot::Sender<Result<String, String>>>>,
}

#[async_trait::async_trait]
impl MatrixEventHandler for EchoOnce {
    async fn on_message(&self, message: MatrixMessage) {
        if message.sender != self.inviter {
            return;
        }
        // Le signal est pris avant l'envoi : une seule réponse, même si la boucle remet deux fois.
        let taken = match self.signal.lock() {
            Ok(mut slot) => slot.take(),
            Err(_) => None,
        };
        let Some(tx) = taken else {
            return;
        };
        let body = format!("écho de {} : {}", self.inviter, message.body);
        let outcome = self
            .client
            .send(
                &message.room_id,
                &body,
                None,
                MessageKind::Text,
                None,
                Some(&message.event_id),
            )
            .await
            .map_err(|err| format!("envoi de l'écho échoué : {err}"));
        let _ = tx.send(outcome);
    }
}

#[ignore = "interactif : exige un humain (device code) et un homeserver Matrix, voir MIRYAD_MATRIX_*"]
#[tokio::test]
async fn device_code_login_then_echo() {
    let env = interactive_env();
    let suffix = unique_suffix();
    let db = fresh_db().await;
    let mut config = MatrixConfig::new(&env.homeserver, &env.passphrase, format!("echo-test-{suffix}"));
    config.auto_join_from = vec![env.inviter.clone()];
    config.ca_cert = env.ca_cert.clone();

    let client = MatrixClient::login_with_device_code(db, config, |prompt| {
        println!(
            "DEVICE_CODE_PROMPT url={} code={}",
            prompt.verification_uri, prompt.user_code
        );
        let _ = std::io::stdout().flush();
    })
    .await
    .expect("login_with_device_code : connexion du bot par device code");
    let bot_id = client.user_id();

    let (echo_tx, mut echo_rx) = oneshot::channel::<Result<String, String>>();
    let handler: Arc<dyn MatrixEventHandler> = Arc::new(EchoOnce {
        inviter: env.inviter.clone(),
        client: client.clone(),
        signal: Mutex::new(Some(echo_tx)),
    });
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let runner = client.clone();
    let mut task = tokio::spawn(async move {
        runner
            .run_sync(handler, async move {
                let _ = stop_rx.await;
            })
            .await
    });

    // Si run_sync meurt pendant le démarrage, l'échec est explicite plutôt qu'un ECHO_READY trompeur.
    tokio::select! {
        done = &mut task => panic!("run_sync terminé au démarrage : {done:?}"),
        () = tokio::time::sleep(SYNC_STARTUP_DELAY) => {}
    }
    println!("ECHO_READY user_id={bot_id}");
    let _ = std::io::stdout().flush();

    let mut early = None;
    let echo: Result<String, String> = tokio::select! {
        waited = tokio::time::timeout(env.timeout, &mut echo_rx) => match waited {
            Err(_elapsed) => Err(format!(
                "aucun message de {} reçu dans les {} s",
                env.inviter,
                env.timeout.as_secs()
            )),
            Ok(Err(_closed)) => Err("handler abandonné sans signal".to_owned()),
            Ok(Ok(outcome)) => outcome,
        },
        done = &mut task => {
            early = Some(done);
            Err(format!("run_sync terminé avant l'écho de {}", env.inviter))
        }
    };

    // Dans tous les cas, run_sync est arrêté proprement avant de juger le résultat.
    let sync_outcome = if let Some(done) = early {
        done.expect("tâche run_sync jointe")
    } else {
        let _ = stop_tx.send(());
        task.await.expect("tâche run_sync jointe")
    };
    let event_id = match echo {
        Ok(event_id) => event_id,
        Err(reason) => panic!("{reason} ; run_sync a rendu : {sync_outcome:?}"),
    };
    assert!(!event_id.is_empty(), "identifiant de l'écho vide");
    sync_outcome.expect("run_sync doit rendre Ok(()) après shutdown");
    println!("ECHO_OK event_id={event_id}");
}

/// Banc de persistance sur PostgreSQL : une session de bot doit survivre à un redémarrage **et** à
/// l'expiration du jeton d'accès (300 s côté MAS), c'est-à-dire que la rotation du jeton de
/// rafraîchissement est écrite dans la base de l'application. Se lance en trois temps, sans état
/// local (tout vit dans le schéma PostgreSQL, `MIRYAD_MATRIX_PG_SCHEMA`, défaut `miryad_live`) :
/// 1. `MIRYAD_MATRIX_LOGIN=1` : login par device code (invite `DEVICE_CODE_PROMPT`), puis synchronisation ;
/// 2. plus de 5 minutes plus tard, sans `MIRYAD_MATRIX_LOGIN` : `connect` restaure la session, le jeton
///    d'accès a expiré, le client doit le rafraîchir tout seul ;
/// 3. relancer une troisième fois : ne réussit que si la rotation du 2 a été persistée.
///
/// Variables : `MIRYAD_MATRIX_HOMESERVER`, `MIRYAD_MATRIX_PASSPHRASE`, `MIRYAD_MATRIX_INVITER`,
/// `MIRYAD_MATRIX_PG_URL` (porte un mot de passe, jamais affichée), `MIRYAD_MATRIX_CA` (PEM, optionnelle),
/// `MIRYAD_MATRIX_SYNC_SECS` (durée de la synchronisation, défaut 20).
#[ignore = "interactif : nécessite un homeserver Matrix réel et un PostgreSQL (MIRYAD_MATRIX_PG_URL)"]
#[tokio::test]
async fn persisted_session_survives_token_expiry() {
    const NEEDED: [&str; 4] = [
        "MIRYAD_MATRIX_HOMESERVER",
        "MIRYAD_MATRIX_PASSPHRASE",
        "MIRYAD_MATRIX_INVITER",
        "MIRYAD_MATRIX_PG_URL",
    ];
    let missing: Vec<&str> = NEEDED
        .iter()
        .copied()
        .filter(|name| !std::env::var(name).is_ok_and(|value| !value.is_empty()))
        .collect();
    assert!(
        missing.is_empty(),
        "variables d'environnement absentes : {}. Variables requises pour persisted_session_survives_token_expiry : {}",
        missing.join(", "),
        NEEDED.join(", ")
    );
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    let schema = std::env::var("MIRYAD_MATRIX_PG_SCHEMA")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "miryad_live".to_owned());
    assert!(
        schema.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
        "MIRYAD_MATRIX_PG_SCHEMA : lettres, chiffres et _ seulement"
    );
    let sync_secs: u64 = std::env::var("MIRYAD_MATRIX_SYNC_SECS")
        .ok()
        .and_then(|raw| raw.trim().parse().ok())
        .unwrap_or(20);

    // Base persistante : schéma créé une fois, migrations idempotentes (les appliquées sont sautées).
    let url = env("MIRYAD_MATRIX_PG_URL");
    let boot = Database::connect(url.as_str())
        .await
        .map_err(|err| err.to_string().replace(url.as_str(), "<url>"))
        .expect("connexion PostgreSQL d'amorçage");
    sea_orm::ConnectionTrait::execute_unprepared(&boot, &format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
        .await
        .expect("création du schéma de persistance");
    boot.close().await.expect("fermeture de l'amorçage");
    let mut opts = ConnectOptions::new(url.clone());
    opts.set_schema_search_path(schema);
    let db = Database::connect(opts)
        .await
        .map_err(|err| err.to_string().replace(url.as_str(), "<url>"))
        .expect("pool PostgreSQL sur le schéma de persistance");
    StoreMigrator::up(&db, None)
        .await
        .expect("migrations du store Matrix appliquées");

    let mut config = MatrixConfig::new(
        env("MIRYAD_MATRIX_HOMESERVER"),
        env("MIRYAD_MATRIX_PASSPHRASE"),
        "live-persist",
    );
    config.auto_join_from = vec![env("MIRYAD_MATRIX_INVITER")];
    config.ca_cert = std::env::var("MIRYAD_MATRIX_CA")
        .ok()
        .filter(|pem| !pem.trim().is_empty());

    let client = match MatrixClient::connect(db.clone(), config.clone()).await {
        Ok(client) => {
            println!("SESSION_RESTORED");
            client
        }
        Err(miryad_core::matrix::MatrixError::NotLoggedIn) if env("MIRYAD_MATRIX_LOGIN") == "1" => {
            MatrixClient::login_with_device_code(db, config, |prompt| {
                println!(
                    "DEVICE_CODE_PROMPT url={} code={}",
                    prompt.verification_uri, prompt.user_code
                );
                std::io::stdout().flush().expect("flush stdout");
            })
            .await
            .expect("login par device code")
        }
        Err(err) => panic!("connect a échoué : {err} (première fois : relancer avec MIRYAD_MATRIX_LOGIN=1)"),
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let handler: Arc<dyn MatrixEventHandler> = Arc::new(Recorder {
        calls: Arc::clone(&calls),
    });
    client
        .run_sync(handler, tokio::time::sleep(Duration::from_secs(sync_secs)))
        .await
        .expect("run_sync doit rendre Ok(()) : la session restaurée doit rester valide");
    println!("RECONNECT_OK user_id={}", client.user_id());
}

// ---------------------------------------------------------------------------
// Issue #133 (amendement 2026-12-14 de `src/matrix/client.sdd`, `matrix#DEC-7`) : une session
// importée avec un `refresh_token` de `/login` survit à l'expiration du jeton d'accès, et la
// rotation est persistée. Constat mesuré au banc : Palpo 0.4.0 ne relaie pas `/refresh` à MAS.
// Le test ouvre donc sa propre session par mot de passe auprès de MAS et l'importe en pointant
// sur un relais local (axum + reqwest, déjà dans le graphe) qui envoie `/_matrix/client/*/login`,
// `/logout` et `/refresh` à MAS, tout le reste à Palpo.
// ---------------------------------------------------------------------------

/// Les jetons de compatibilité du banc expirent à 60 s
/// (`experimental.compat_token_ttl: 60` dans `e2e/matrix-up.sh`, amendement #133 de
/// `.github/workflows/workflows.sdd`). On attend un peu plus que cette durée avant de juger
/// l'expiration : sans attente, le test ne prouve rien.
const COMPAT_TOKEN_EXPIRY_WAIT: Duration = Duration::from_secs(75);

/// Attente que la tâche de persistance du premier client ait écrit la rotation de jetons dans le
/// store avant la reconstruction par `connect` : le signal `TokensRefreshed` est émis pendant le
/// rafraîchissement, l'écriture suit.
const ROTATION_SETTLE_WAIT: Duration = Duration::from_secs(3);

/// Plafond du corps relayé : les réponses du banc sont de petites JSON Matrix (aucune
/// synchronisation n'est jouée par ce test).
const RELAY_BODY_LIMIT: usize = 8 * 1024 * 1024;

/// En-têtes sautillés à la relaye : `reqwest` les recalcule (l'hôte depuis l'URL, la longueur du
/// corps depuis les octets).
const RELAY_STRIPPED_HEADERS: [&str; 4] = ["host", "content-length", "transfer-encoding", "connection"];

/// Etat du relais local : deux homeservers en amont, un client HTTP partagé.
struct Relay {
    mas: String,
    palpo: String,
    http: reqwest::Client,
}

/// Chemins relatés vers MAS : `/_matrix/client/<version>/login`, `…/logout`, `…/logout/all` et
/// `…/refresh`. Tout le reste va à Palpo.
fn routes_to_mas(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/_matrix/client/") else {
        return false;
    };
    let mut segments = rest.split('/').filter(|segment| !segment.is_empty());
    // Le segment de version (`v3`, `unstable`, …) n'est pas un routeur.
    let _ = segments.next();
    matches!(
        (segments.next(), segments.next()),
        (Some("login" | "logout" | "refresh"), None) | (Some("logout"), Some("all"))
    )
}

/// Réponse du relais quand la requête ou la réponse amont échoue : 502 nu.
fn relay_failure() -> Response {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(Body::empty())
        .expect("relais : réponse 502 construite")
}

/// Relais une requête : même méthode, mêmes en-têtes (sauf les sautés), même corps ; la réponse
/// du cible est rendue telle quelle. Aucun jeton n'est journalisé (ni en succès ni en échec).
async fn relay_request(State(relay): State<Arc<Relay>>, request: Request) -> Response {
    let (method, uri, headers) = (
        request.method().clone(),
        request.uri().clone(),
        request.headers().clone(),
    );
    let target = if routes_to_mas(uri.path()) {
        &relay.mas
    } else {
        &relay.palpo
    };
    let path_and_query = match uri.path_and_query() {
        Some(path_and_query) => path_and_query.to_string(),
        None => String::new(),
    };
    let url = format!("{target}{path_and_query}");
    let Ok(body) = axum::body::to_bytes(request.into_body(), RELAY_BODY_LIMIT).await else {
        return relay_failure();
    };
    let mut outbound = relay.http.request(method, url);
    for (name, value) in &headers {
        if !RELAY_STRIPPED_HEADERS.contains(&name.as_str()) {
            outbound = outbound.header(name, value.clone());
        }
    }
    match outbound.body(body).send().await {
        Ok(response) => {
            let mut builder = Response::builder().status(response.status());
            for (name, value) in response.headers() {
                if !RELAY_STRIPPED_HEADERS.contains(&name.as_str()) {
                    builder = builder.header(name, value.clone());
                }
            }
            let bytes = response.bytes().await.unwrap_or_default();
            builder
                .body(Body::from(bytes))
                .expect("relais : réponse rendue au client")
        }
        Err(_) => relay_failure(),
    }
}

/// Démarre le relais local sur un port libre (127.0.0.1:0) et rend son URL. Le service tourne
/// tant que le test vit ; l'erreur d'écoute est impossible sur le loopback.
async fn start_relay(mas_url: &str, palpo_url: &str) -> String {
    let relay = Arc::new(Relay {
        mas: mas_url.to_owned(),
        palpo: palpo_url.to_owned(),
        http: reqwest::Client::new(),
    });
    let app = Router::new()
        .fallback(any(relay_request))
        .with_state(Arc::clone(&relay));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("relais : port libre attribué");
    let url = format!("http://{}", listener.local_addr().expect("adresse du relais"));
    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            eprintln!("relais local arrêté : {err}");
        }
    });
    url
}

/// Ouvre une session par mot de passe auprès de MAS (issue #133) : `POST
/// /_matrix/client/v3/login` avec `"refresh_token": true`. Le corps de réponse porte les jetons :
/// aucun n'est affiché, même en cas d'échec (seul le statut HTTP est cité).
async fn login_with_password(mas_url: &str, user: &str, password: &str) -> SessionJson {
    let body = serde_json::json!({
        "type": "m.login.password",
        "identifier": {"type": "m.id.user", "user": user},
        "password": password,
        "refresh_token": true,
    });
    let response = reqwest::Client::new()
        .post(format!("{mas_url}/_matrix/client/v3/login"))
        .json(&body)
        .send()
        .await
        .expect("login par mot de passe : requête émise");
    let status = response.status();
    let text = response.text().await.expect("login par mot de passe : corps lu");
    assert!(
        status.is_success(),
        "login par mot de passe refusé par MAS : HTTP {status} (corps non affiché)"
    );
    let parsed: SessionJson = serde_json::from_str(&text).unwrap_or_else(|_| {
        panic!("login par mot de passe : JSON inattendu du corps MAS (corps non affiché)")
    });
    assert!(
        parsed.refresh_token.is_some(),
        "MAS n'a rendu aucun refresh_token : sans lui ce test ne prouve rien"
    );
    // La preuve d'expiration : le banc fixe les jetons de compatibilité rafraîchissables à 60 s
    // (`experimental.compat_token_ttl: 60` dans `e2e/matrix-up.sh`). On l'exige ici plutôt que de
    // la supposer : sans cette durée, le test ne prouverait rien.
    assert_eq!(
        parsed.expires_in_ms,
        Some(60_000),
        "MAS n'annonce pas des jetons à 60 s (expires_in_ms attendu Some(60000), obtenu {:?}) : \
         le banc doit venir de e2e/matrix-up.sh (amendement #133)",
        parsed.expires_in_ms
    );
    parsed
}

/// Crée une salle au compte de mot de passe, par le relais (tout sauf `/login`, `/logout`,
/// `/refresh` va à Palpo). La salle du banc est privée (réservée au bot), le compte de mot de
/// passe ne la joint pas : ce test crée la sienne. Le corps ne contient aucun jeton.
async fn create_room(relay_url: &str, access_token: &str) -> String {
    let response = reqwest::Client::new()
        .post(format!("{relay_url}/_matrix/client/v3/createRoom"))
        .bearer_auth(access_token)
        .json(&serde_json::json!({"name": "e2e-refresh", "preset": "private_chat"}))
        .send()
        .await
        .expect("createRoom : requête émise");
    let status = response.status();
    let text = response.text().await.expect("createRoom : corps lu");
    assert!(status.is_success(), "createRoom refusé : HTTP {status}");
    let parsed: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|_| panic!("createRoom : JSON inattendu du corps (non affiché)"));
    parsed
        .get("room_id")
        .and_then(serde_json::Value::as_str)
        .expect("createRoom : room_id absent du corps")
        .to_owned()
}

/// Issue #133 (`matrix#DEC-7`, amendement 2026-12-14 de `src/matrix/client.sdd`) : une session
/// importée **avec** un `refresh_token` de `/login` est rafraîchie à l'expiration du jeton
/// d'accès et la rotation est persistée. Envoi, expiration, envoi, reconstruction par `connect`,
/// expiration, envoi : les trois envois réussissent (Scenario « une session importée avec
/// `refresh_token` survit à l'expiration »).
#[ignore = "nécessite le banc Palpo + MAS d'e2e/matrix-up.sh : MIRYAD_MATRIX_MAS_URL, MIRYAD_MATRIX_PASSWORD_USER, MIRYAD_MATRIX_PASSWORD"]
#[tokio::test]
async fn imported_session_is_refreshed() {
    const NEEDED: [&str; 6] = [
        "MIRYAD_MATRIX_HOMESERVER",
        "MIRYAD_MATRIX_PASSPHRASE",
        "MIRYAD_TEST_PG_URL",
        "MIRYAD_MATRIX_MAS_URL",
        "MIRYAD_MATRIX_PASSWORD_USER",
        "MIRYAD_MATRIX_PASSWORD",
    ];
    let missing: Vec<&str> = NEEDED
        .iter()
        .copied()
        .filter(|name| !std::env::var(name).is_ok_and(|value| !value.is_empty()))
        .collect();
    assert!(
        missing.is_empty(),
        "variables d'environnement absentes : {}. Variables requises pour \
         imported_session_is_refreshed : {}",
        missing.join(", "),
        NEEDED.join(", ")
    );
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    let suffix = unique_suffix();

    // Relais local : /login, /logout, /refresh vers MAS, tout le reste vers Palpo (Palpo 0.4.0
    // ne relaie pas /refresh à MAS — constat mesuré, amendement #133).
    let relay = start_relay(&env("MIRYAD_MATRIX_MAS_URL"), &env("MIRYAD_MATRIX_HOMESERVER")).await;

    // Session par mot de passe auprès de MAS (jamais par le relais : celui-ci est le
    // « homeserver » du client, pas l'authentifiateur).
    let session = login_with_password(
        &env("MIRYAD_MATRIX_MAS_URL"),
        &env("MIRYAD_MATRIX_PASSWORD_USER"),
        &env("MIRYAD_MATRIX_PASSWORD"),
    )
    .await;
    let refresh_token = session
        .refresh_token
        .clone()
        .expect("refresh_token vérifié au login");

    // Salle du test (la salle du banc est privée, le compte de mot de passe ne la joint pas).
    let room = create_room(&relay, &session.access_token).await;

    // Import sur un schéma PostgreSQL neuf, puis premier envoi (jeton neuf).
    let db = fresh_db().await;
    let config = MatrixConfig::new(
        &relay,
        env("MIRYAD_MATRIX_PASSPHRASE"),
        format!("refresh-test-{suffix}"),
    );
    let client = MatrixClient::import_session(
        db.clone(),
        config.clone(),
        SessionImport {
            user_id: session.user_id,
            device_id: session.device_id,
            access_token: session.access_token,
            refresh_token: Some(refresh_token),
        },
    )
    .await
    .expect("import_session sur le relais du test");
    client
        .join_room(&room)
        .await
        .expect("jonction à la salle du test");
    client
        .send(
            &room,
            &format!("miryad live test refresh avant {suffix}"),
            None,
            MessageKind::Text,
            None,
            None,
        )
        .await
        .expect("envoi avant expiration : le jeton neuf doit passer");

    // Expiration : un peu plus de 60 s après l'émission. Le second envoi ne réussit que si le
    // jeton a été rafraîchi par le relais — l'ancien est mort côté MAS.
    tokio::time::sleep(COMPAT_TOKEN_EXPIRY_WAIT).await;
    client
        .send(
            &room,
            &format!("miryad live test refresh après {suffix}"),
            None,
            MessageKind::Text,
            None,
            None,
        )
        .await
        .expect("envoi après expiration : le jeton doit être rafraîchi par le relais");

    // La rotation doit être écrite dans le store avant la reconstruction.
    tokio::time::sleep(ROTATION_SETTLE_WAIT).await;
    drop(client);

    // Reconstruction par connect : la session relue est la session pivotée. Seconde expiration,
    // troisième envoi — il ne réussit qu'avec le refresh_token pivoté persisté par la tâche de
    // persistance du premier client.
    let reconnected = MatrixClient::connect(db, config)
        .await
        .expect("connect : session restaurée depuis le store");
    tokio::time::sleep(COMPAT_TOKEN_EXPIRY_WAIT).await;
    reconnected
        .send(
            &room,
            &format!("miryad live test refresh reconstruit {suffix}"),
            None,
            MessageKind::Text,
            None,
            None,
        )
        .await
        .expect("envoi après seconde expiration : la rotation doit avoir été persistée");
}

// ---------------------------------------------------------------------------
// Issue #131 (amendement 2026-12-14 de `src/matrix/client.sdd`, `matrix#DEC-6`) : les
// désaccords entre le magasin de chiffrement et la session qui ne se prouvent qu'en réel.
//
// - StoreMismatch : la restauration d'une session d'un **autre appareil** sur un store qui porte
//   déjà un compte doit rendre `MatrixError::StoreMismatch` (les deux appareils nommés
//   `@user:serveur/APPAREIL`, ni jeton ni clé) ; `MatrixClient::reset_store` efface le compte et
//   le nouvel import réussit. Deux logins par mot de passe du même compte du banc
//   (`e2e/matrix-up.sh`) : même utilisateur, appareils différents. Le test
//   `store_mismatch_names_the_device_and_reset_store_repairs` ci-dessous le couvre.
// - StoreKeysConflict : **pas de test live**. La condition décrite par `src/matrix/sync.sdd` est
//   « le serveur refuse l'envoi de clés à usage unique déjà présentes pour l'appareil » (même
//   appareil, magasin neuf). matrix-sdk ne signale ce conflit que sur un `400` dont le message
//   commence par `One time key` (son canal `subscribe_to_duplicate_key_upload_errors`). Mesuré au
//   banc (Palpo 0.4.0, 2026-12-15) : deux `POST /_matrix/client/v3/keys/upload` pour le même
//   appareil (stores neufs distincts) ont tous deux rendu `200 OK` — Palpo ajoute ou remplace les
//   clés (`insert … on conflict … do update`) et ne formule jamais ce refus. `run_sync` a rendu
//   `Ok(())` deux fois : le signal n'a jamais été émis, donc la trace `MRD-MATRIX-014` non plus.
//   Conformément à la consigne (issue #131) : ni simulation, ni assertion affaiblie — le test
//   n'est pas écrit.
// ---------------------------------------------------------------------------

/// Vérifie que toutes les variables d'environnement d'un test live sont posées ; échoue en
/// nommant celles qui manquent (pas de skip silencieux — motif des tests live).
fn require_env(names: &[&str], test: &str) {
    let missing: Vec<&str> = names
        .iter()
        .copied()
        .filter(|name| !std::env::var(name).is_ok_and(|value| !value.is_empty()))
        .collect();
    assert!(
        missing.is_empty(),
        "variables d'environnement absentes : {}. Variables requises pour {test} : {}",
        missing.join(", "),
        names.join(", ")
    );
}

/// Construit un `SessionImport` à partir d'une session JSON du banc ; les jetons sont clonés,
/// jamais affichés.
fn session_import_of(session: &SessionJson) -> SessionImport {
    SessionImport {
        user_id: session.user_id.clone(),
        device_id: session.device_id.clone(),
        access_token: session.access_token.clone(),
        refresh_token: session.refresh_token.clone(),
    }
}

/// Issue #131 (`matrix#DEC-6`) : `StoreMismatch` nomme les deux appareils, et `reset_store`
/// répare. Scenario couvert : la restauration d'une session d'un autre appareil sur un store déjà
/// peuplé (amendement 2026-12-14 de `src/matrix/client.sdd`), suivi de `reset_store` puis du
/// réimport.
#[ignore = "nécessite le banc Palpo + MAS d'e2e/matrix-up.sh : MIRYAD_MATRIX_MAS_URL, MIRYAD_MATRIX_PASSWORD_USER, MIRYAD_MATRIX_PASSWORD"]
#[tokio::test]
async fn store_mismatch_names_the_device_and_reset_store_repairs() {
    require_env(
        &[
            "MIRYAD_MATRIX_HOMESERVER",
            "MIRYAD_MATRIX_PASSPHRASE",
            "MIRYAD_TEST_PG_URL",
            "MIRYAD_MATRIX_MAS_URL",
            "MIRYAD_MATRIX_PASSWORD_USER",
            "MIRYAD_MATRIX_PASSWORD",
        ],
        "store_mismatch_names_the_device_and_reset_store_repairs",
    );
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    let suffix = unique_suffix();

    // Premier appareil : premier login par mot de passe auprès de MAS (jamais affiché).
    let first = login_with_password(
        &env("MIRYAD_MATRIX_MAS_URL"),
        &env("MIRYAD_MATRIX_PASSWORD_USER"),
        &env("MIRYAD_MATRIX_PASSWORD"),
    )
    .await;

    // Import sur une base neuve : le store (account_key par défaut) accueille le compte du
    // premier appareil.
    let db = fresh_db().await;
    let config = MatrixConfig::new(
        env("MIRYAD_MATRIX_HOMESERVER"),
        env("MIRYAD_MATRIX_PASSPHRASE"),
        format!("mismatch-test-{suffix}"),
    );
    let client_first = MatrixClient::import_session(db.clone(), config.clone(), session_import_of(&first))
        .await
        .expect("import_session du premier appareil : le store neuf doit l'accueillir");

    // Second appareil : second login par mot de passe du même compte — même utilisateur, appareil
    // différent (la condition « autre appareil » du désaccord de store).
    let second = login_with_password(
        &env("MIRYAD_MATRIX_MAS_URL"),
        &env("MIRYAD_MATRIX_PASSWORD_USER"),
        &env("MIRYAD_MATRIX_PASSWORD"),
    )
    .await;
    assert_eq!(
        second.user_id, first.user_id,
        "les deux logins doivent porter le même compte"
    );
    assert_ne!(
        second.device_id, first.device_id,
        "les deux logins doivent créer des appareils différents (condition « autre appareil »)"
    );

    // Import du second appareil sur la même base et le même account_key : le store porte déjà le
    // compte du premier appareil → `StoreMismatch` nommant les deux appareils. La session importée
    // reste enregistrée (comme pour tout échec de restauration) — reset_store l'effacera.
    let mismatch = MatrixClient::import_session(db.clone(), config.clone(), session_import_of(&second)).await;
    match mismatch {
        Err(MatrixError::StoreMismatch { expected, got }) => {
            assert_eq!(
                expected,
                format!("{}/{}", first.user_id, first.device_id),
                "expected doit nommer l'appareil porté par le store (@user:serveur/APPAREIL)"
            );
            assert_eq!(
                got,
                format!("{}/{}", second.user_id, second.device_id),
                "got doit nommer l'appareil de la session refusée (@user:serveur/APPAREIL)"
            );
        }
        Err(other) => panic!(
            "l'import d'une session d'un autre appareil doit rendre StoreMismatch \
             (amendement 2026-12-14, issue #131), obtenu Err({other:?})"
        ),
        Ok(_) => panic!(
            "l'import d'une session d'un autre appareil doit être refusé (StoreMismatch), \
             pas réussi"
        ),
    }

    // reset_store efface tout ce que le store porte pour le compte (session comprise) ; aucun
    // client de ce compte ne doit être vivant : le premier est déposé, puis un bref délai pour
    // que ses tâches de fond (cross-signing, sauvegardes) se taisent avant la remise à zéro.
    drop(client_first);
    tokio::time::sleep(Duration::from_secs(2)).await;
    MatrixClient::reset_store(&db, &config.account_key)
        .await
        .expect("reset_store après StoreMismatch");

    // Le nouvel import réussit : le store neuf accueille le second appareil.
    let repaired = MatrixClient::import_session(db, config, session_import_of(&second))
        .await
        .expect("import_session après reset_store : le second appareil doit réussir");
    assert_eq!(
        repaired.user_id(),
        first.user_id,
        "le client réparé porte le compte (même utilisateur que le premier appareil)"
    );
}

// ---------------------------------------------------------------------------
// Issue #150 (amendement 2026-12-23 de `src/matrix/client.sdd`, `matrix#FR-19`) : le cycle
// complet d'un salon privé contre un homeserver réel — `ensure_room` deux fois (même
// identifiant, une seule création, salon privé et chiffré dès la création), puis invitation
// et retrait rejouables d'un compte local jamais connecté (`MIRYAD_MATRIX_PASSWORD_USER`, le
// compte à mot de passe du banc, enregistré auprès de MAS).
//
// Le comportement de l'invitation d'un compte jamais connecté est **consigné à l'exécution**
// (tâche « Issue #150 » de `src/matrix/client.sdd`) : le test asserte que le contrat distingue
// les deux issues possibles — `Ok` (le homeserver connaît le compte) ou `UnknownUser` (il ne
// le connaît pas), jamais une autre erreur — consigne l'issue observée, et complète le cycle
// en conséquence.
// ---------------------------------------------------------------------------

/// GET brut d'un événement d'état auprès du homeserver, en tant que bot (le client n'expose
/// aucune lecture d'état : le test vérifie sur le **serveur** les effets de `ensure_room`,
/// `invite` et `remove`). `None` sur `404` (événement absent) ; sinon panique — le statut HTTP
/// est nommé, le corps n'est jamais affiché.
async fn state_event(homeserver: &str, token: &str, path: &str) -> Option<serde_json::Value> {
    let response = reqwest::Client::new()
        .get(format!("{homeserver}{path}"))
        .bearer_auth(token)
        .send()
        .await
        .expect("lecture d'état : requête émise");
    let status = response.status();
    if status == StatusCode::NOT_FOUND {
        return None;
    }
    assert!(
        status.is_success(),
        "lecture d'état refusée par le homeserver : HTTP {status}"
    );
    let text = response.text().await.expect("lecture d'état : corps lu");
    serde_json::from_str(&text)
        .unwrap_or_else(|_| panic!("lecture d'état : JSON inattendu du corps (non affiché)"))
}

/// Appartenance d'un utilisateur dans une salle, lue brute auprès du homeserver en tant que bot
/// (état `m.room.member`). `None` : événement d'état absent (`404`) — jamais membre.
async fn membership(homeserver: &str, token: &str, room_id: &str, user_id: &str) -> Option<String> {
    let event = state_event(
        homeserver,
        token,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.member/{user_id}"),
    )
    .await;
    event.and_then(|value| {
        value
            .get("membership")
            .and_then(serde_json::Value::as_str)
            .map(String::from)
    })
}

/// Issue #150 (`matrix#FR-19`, amendement 2026-12-23 de `src/matrix/client.sdd`) : le cycle
/// complet d'un salon privé contre un homeserver réel. `ensure_room` deux fois — le même
/// identifiant, une seule création, un salon privé et chiffré dès la création (état
/// `m.room.encryption` présent, `m.room.join_rules` à `invite`, effet du preset
/// `private_chat`) — puis l'invitation et le retrait rejouables d'un compte local jamais
/// connecté (`MIRYAD_MATRIX_PASSWORD_USER`).
///
/// La salle est créée par le test elle-même (alias `#live150-<suffix>:<serveur du compte>`,
/// unique par exécution) : `MIRYAD_MATRIX_ROOM` n'est pas employé ici, il est exigé par
/// `live_env()` comme dans les autres tests live.
///
/// Le comportement de l'invitation d'un compte jamais connecté est **consigné à l'exécution**
/// (tâche « Issue #150 ») : le contrat distingue `Ok` (compte connu du homeserver) de
/// `UnknownUser` (compte inconnu), jamais une autre erreur ; l'issue observée est consignée,
/// puis le cycle se complète : si invité, l'appartenance `invite` est relue sur le serveur,
/// l'invitation est rejouée, puis le retrait et le retrait rejoué laissent le compte à
/// `leave` ; si inconnu, le retrait d'un compte jamais membre rend `Ok` sans requête (`Must`,
/// `remove`).
#[ignore = "nécessite le banc Palpo + MAS d'e2e/matrix-up.sh : MIRYAD_MATRIX_*, MIRYAD_TEST_PG_URL, MIRYAD_MATRIX_PASSWORD_USER"]
#[tokio::test]
async fn ensure_room_invite_remove_cycle() {
    let live = live_env();
    require_env(
        &["MIRYAD_MATRIX_PASSWORD_USER"],
        "ensure_room_invite_remove_cycle",
    );
    let target = format!(
        "@{}:{}",
        std::env::var("MIRYAD_MATRIX_PASSWORD_USER").unwrap_or_default(),
        server_name(&live)
    );
    let client = connect(&live).await;

    // Création : le même identifiant deux fois, une seule salle (alias unique par exécution).
    let localpart = format!("live150-{}", live.suffix);
    let room_id = client
        .ensure_room(&localpart, "Salon live test #150")
        .await
        .expect("ensure_room : création du salon privé chiffré");
    let again = client
        .ensure_room(&localpart, "Salon live test #150")
        .await
        .expect("ensure_room rejoué sur l'alias créé");
    assert_eq!(room_id, again, "ensure_room deux fois : le même identifiant");

    // Privé et chiffré dès la création, lus bruts auprès du homeserver en tant que bot :
    // l'état initial `m.room.encryption` figure dans la requête de création (jamais un salon
    // en clair, même brièvement) et le preset `private_chat` laisse le salon sur invitation.
    let encryption = state_event(
        &live.homeserver,
        &live.session.access_token,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.encryption/"),
    )
    .await
    .expect("le salon créé doit porter l'état initial m.room.encryption");
    assert_eq!(
        encryption.get("algorithm").and_then(serde_json::Value::as_str),
        Some("m.megolm.v1.aes-sha2"),
        "algorithme de chiffrement recommandé par le client"
    );
    let join_rules = state_event(
        &live.homeserver,
        &live.session.access_token,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.join_rules/"),
    )
    .await
    .expect("le salon créé doit porter m.room.join_rules");
    assert_eq!(
        join_rules.get("join_rule").and_then(serde_json::Value::as_str),
        Some("invite"),
        "le preset private_chat laisse le salon sur invitation"
    );

    // Invitation d'un compte local jamais connecté : comportement consigné à l'exécution
    // (tâche « Issue #150 ») — le contrat distingue `Ok` et `UnknownUser`, jamais une autre
    // erreur ; l'issue observée est consignée ici pour transcription dans la spec.
    let invited = client.invite(&room_id, &target).await;
    println!("RECORDE #150 : invitation de {target} (compte local jamais connecté) → {invited:?}");
    match invited {
        Ok(()) => {
            assert_eq!(
                membership(&live.homeserver, &live.session.access_token, &room_id, &target)
                    .await
                    .as_deref(),
                Some("invite"),
                "l'invitation doit laisser le compte à `invite` sur le serveur"
            );
            client
                .invite(&room_id, &target)
                .await
                .expect("invitation rejouée : appartenance `invite` lue, rien n'est émis");
            client
                .remove(&room_id, &target)
                .await
                .expect("retrait du compte invité");
            assert_eq!(
                membership(&live.homeserver, &live.session.access_token, &room_id, &target)
                    .await
                    .as_deref(),
                Some("leave"),
                "le retrait doit laisser le compte à `leave` sur le serveur"
            );
            client
                .remove(&room_id, &target)
                .await
                .expect("retrait rejoué : appartenance `leave` lue, rien n'est émis");
        }
        Err(MatrixError::UnknownUser(id)) => {
            assert_eq!(id, target, "UnknownUser doit nommer le compte visé");
            // Un compte jamais membre : le retrait rend `Ok` sans requête de retrait (`Must`,
            // `remove` — appartenance absente).
            client
                .remove(&room_id, &target)
                .await
                .expect("retrait d'un compte jamais membre : Ok sans requête");
        }
        Err(other) => panic!(
            "l'invitation d'un compte local doit rendre Ok (compte connu du homeserver) ou \
             UnknownUser (compte inconnu) — le contrat distingue les deux, obtenu Err({other:?})"
        ),
    }
}
