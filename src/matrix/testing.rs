//! Faux homeserver Matrix public (`src/matrix/testing.sdd`) : un serveur HTTP local en mémoire
//! qui répond au sous-ensemble de l'API client-serveur que les opérations de
//! [`MatrixClient`](crate::matrix::MatrixClient) emploient — salon privé chiffré, invitations,
//! retraits, envoi — pour éprouver les hôtes sans homeserver réel (issue #150, `matrix#FR-19`).
//!
//! Feature `matrix-test` (implique `matrix`), destinée aux `dev-dependencies` : jamais dans un
//! binaire de production. N'écoute que sur la boucle locale (`127.0.0.1`), n'émet aucune requête
//! sortante et ne journalise ni jeton ni contenu. Aucun type `matrix-sdk` ni `ruma` dans la
//! surface publique (`matrix#FR-1`).
//!
//! Limite assumée (`src/matrix/testing.sdd`) : l'état `m.room.encryption` répond `404`, les
//! messages sont donc reçus en clair ; [`FakeRoom::encrypted`] dit seulement ce que la création a
//! demandé. Pas de `sync` : toute autre route répond `404 M_UNRECOGNIZED`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

use crate::matrix::client::SessionImport;

/// Identifiant d'appareil du compte du faux (`@bot:<serveur>`), rendu par `whoami`.
const BOT_DEVICE_ID: &str = "BOTDEVICE";

/// Jeton d'accès du compte du faux. **Factice** : jamais journalisé, masqué par `Debug`
/// ([`SessionImport`]).
const BOT_ACCESS_TOKEN: &str = "faux-jeton-d-acces";

/// Taille maximale des en-têtes d'une requête servie par le faux (au-delà : connexion fermée).
const MAX_HEADER_BYTES: usize = 65_536;

/// Taille maximale du corps d'une requête servie par le faux (au-delà : connexion fermée).
const MAX_BODY_BYTES: usize = 1_048_576;

/// Un salon servi par le faux homeserver (`src/matrix/testing.sdd`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakeRoom {
    /// Identifiant de salle `!x:<serveur>`.
    pub id: String,
    /// Alias complet `#<localpart>:<serveur>`, chaîne vide si le salon n'a pas d'alias.
    pub alias: String,
    /// Nom demandé à la création, chaîne vide sinon.
    pub name: String,
    /// Visibilité demandée à la création (`private`).
    pub private: bool,
    /// La création a demandé l'état initial `m.room.encryption` ; le faux ne chiffre jamais
    /// réellement (`src/matrix/testing.sdd`, limite assumée).
    pub encrypted: bool,
    /// Preset porté par la requête de création, `None` si absent.
    pub preset: Option<String>,
    /// Visibilité portée par la requête de création, `None` si absente.
    pub visibility: Option<String>,
    /// Appartenances `(utilisateur, appartenance)` : `invite`, `join`, `leave`, `knock` ou `ban`.
    pub members: Vec<(String, String)>,
}

/// Un événement envoyé au faux homeserver (`src/matrix/testing.sdd`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FakeEvent {
    /// Identifiant de salle du destinataire.
    pub room_id: String,
    /// Identifiant d'événement rendu par le faux (`$evt<N>:<serveur>`).
    pub event_id: String,
    /// Type de l'événement (par exemple `m.room.message`).
    pub event_type: String,
    /// Contenu de l'événement, tel que reçu.
    pub content: serde_json::Value,
}

/// Salon du faux, forme interne (alias absent plutôt que chaîne vide).
#[derive(Clone)]
struct RoomRecord {
    id: String,
    alias: Option<String>,
    name: String,
    private: bool,
    encrypted: bool,
    preset: Option<String>,
    visibility: Option<String>,
    members: Vec<(String, String)>,
    /// Événements d'état ajoutés par [`FakeHomeserver::add_state_event`], rendus par la route
    /// d'état complet en plus de l'état que la création a porté.
    extra_state: Vec<(String, String, serde_json::Value)>,
}

/// État partagé du faux homeserver, gardé par un unique verrou pour chaque requête servie.
#[derive(Default)]
struct FakeState {
    server_name: String,
    users: HashSet<String>,
    rooms: Vec<RoomRecord>,
    denied: HashSet<String>,
    events: Vec<FakeEvent>,
    txn_ids: HashMap<(String, String), String>,
    membership_requests: Vec<(String, String, String)>,
    /// Salons où `fail_membership_read` a été posé : un refus (`403`) d'invitation ou de retrait
    /// les convertit en panne de la lecture d'appartenance suivante.
    fail_membership_armed: HashSet<String>,
    /// Salons dont la lecture d'appartenance suivante répond `502` (panne passagère) ; consommé
    /// par cette lecture.
    fail_membership_pending: HashSet<String>,
    /// Salons dont la lecture de l'état complet suivante répond `502` (panne passagère, armée par
    /// `fail_state_read`) ; consommée par cette lecture.
    fail_state_pending: HashSet<String>,
    /// Endpoints de clés reçus par le faux, dans l'ordre (amendement 2026-12-26, issue #155) :
    /// `keys/device_signing/upload`, `keys/signatures/upload`.
    key_uploads: Vec<String>,
    /// Corps du `keys/device_signing/upload` reçu : l'identité de cross-signing que le faux
    /// « publie » et que `keys/query` rend ensuite au compte (amendement 2026-12-26, issue
    /// #155) ; `None` tant qu'aucun téléversement n'est reçu.
    published_identity: Option<serde_json::Value>,
    /// Armé par [`FakeHomeserver::fail_device_signing_upload`] : `keys/device_signing/upload`
    /// répond `401` (authentification interactive).
    fail_device_signing: bool,
    /// Armé par [`FakeHomeserver::fail_first_device_signing_upload`] : le **premier**
    /// `keys/device_signing/upload` répond `401` (authentification interactive), l'armement est
    /// consommé par ce premier envoi ; les envois suivants sont acceptés (amendement 2026-12-26,
    /// validation 0.10.0, B4).
    fail_first_device_signing: bool,
    next_room: u64,
    next_event: u64,
}

/// Faux homeserver Matrix public (`src/matrix/testing.sdd`) : écoute `127.0.0.1` sur un port
/// libre, arrêté au `Drop`. Aucune requête sortante ; ni jeton ni contenu journalisés.
pub struct FakeHomeserver {
    base_url: String,
    server_name: String,
    state: Arc<Mutex<FakeState>>,
    accept: JoinHandle<()>,
}

impl FakeHomeserver {
    /// Démarre le faux sur `127.0.0.1` avec un port libre ; rend [`FakeHomeserver::base_url`] et
    /// [`FakeHomeserver::session`]. Arrêté au `Drop` (la tâche d'acceptation est annulée).
    ///
    /// # Errors
    ///
    /// `std::io::Error` si la liaison du socket écoute échoue (port occupé, permission refusée).
    pub async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server_name = addr.to_string();
        let state = Arc::new(Mutex::new(FakeState {
            server_name: server_name.clone(),
            ..FakeState::default()
        }));
        let acceptor = Arc::clone(&state);
        let accept = tokio::spawn(async move {
            loop {
                let Ok((stream, _peer)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&acceptor);
                tokio::spawn(async move {
                    serve_connection(stream, state).await;
                });
            }
        });
        Ok(Self {
            base_url: format!("http://{addr}"),
            server_name,
            state,
            accept,
        })
    }

    /// URL du faux homeserver (`http://127.0.0.1:<port>`), à passer à `MatrixConfig` comme
    /// `homeserver_url`.
    #[must_use]
    pub fn base_url(&self) -> String {
        self.base_url.clone()
    }

    /// Session du compte du faux (`@bot:<serveur du faux>`), à passer à
    /// [`MatrixClient::import_session`](crate::matrix::MatrixClient::import_session) avec
    /// `homeserver_url = base_url()`.
    #[must_use]
    pub fn session(&self) -> SessionImport {
        SessionImport {
            user_id: format!("@bot:{}", self.server_name),
            device_id: BOT_DEVICE_ID.to_owned(),
            access_token: BOT_ACCESS_TOKEN.to_owned(),
            refresh_token: None,
        }
    }

    /// Rend un utilisateur connu du faux : seul un utilisateur déclaré peut être invité, tout
    /// autre vaut `404 M_NOT_FOUND` à l'invitation.
    pub fn add_user(&self, user_id: &str) {
        self.lock().users.insert(user_id.to_owned());
    }

    /// Passe l'appartenance `(salon, utilisateur)` à `join` ; salon inconnu : sans effet.
    pub fn accept_invite(&self, room_id: &str, user_id: &str) {
        let mut state = self.lock();
        let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
            return;
        };
        apply_membership(&mut room.members, user_id, "join");
    }

    /// Ajoute un salon dont le compte n'est pas membre, portant l'alias
    /// `#<alias_localpart>:<serveur>` — l'alias est alors « pris par un salon étranger ».
    pub fn add_foreign_room(&self, alias_localpart: &str) {
        let mut state = self.lock();
        let id = format!("!etranger{}:{}", state.next_room, state.server_name);
        let alias = format!("#{}:{}", alias_localpart, state.server_name);
        state.next_room = state.next_room.saturating_add(1);
        state.rooms.push(RoomRecord {
            id,
            alias: Some(alias),
            name: String::new(),
            private: true,
            encrypted: false,
            preset: None,
            visibility: None,
            members: Vec::new(),
            extra_state: Vec::new(),
        });
    }

    /// Ajoute un salon **non chiffré** dont le compte est membre (`join`), portant l'alias
    /// `#<alias_localpart>:<serveur>` — « un salon rejoint mais en clair » : `ensure_room` doit
    /// le refuser (`AliasTaken`), jamais l'alerter en clair (`src/matrix/testing.sdd`, Exposes).
    pub fn add_plain_room(&self, alias_localpart: &str) {
        let mut state = self.lock();
        let id = format!("!clair{}:{}", state.next_room, state.server_name);
        let alias = format!("#{}:{}", alias_localpart, state.server_name);
        state.next_room = state.next_room.saturating_add(1);
        let bot = format!("@bot:{}", state.server_name);
        state.rooms.push(RoomRecord {
            id,
            alias: Some(alias),
            name: String::new(),
            private: true,
            encrypted: false,
            preset: None,
            visibility: None,
            members: vec![(bot, "join".to_owned())],
            extra_state: Vec::new(),
        });
    }

    /// Ajoute un événement d'état `(salon, type, clé, contenu)` au salon, rendu par la route
    /// d'état complet (`GET /rooms/{id}/state`) en plus de l'état que la création a porté — pour
    /// éprouver ce que le client lit dans l'état complet ; salon inconnu : sans effet
    /// (`src/matrix/testing.sdd`, Exposes).
    pub fn add_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        content: serde_json::Value,
    ) {
        let mut state = self.lock();
        let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
            return;
        };
        room.extra_state
            .push((event_type.to_owned(), state_key.to_owned(), content));
    }

    /// Retire au compte le droit d'inviter et de retirer dans le salon : l'invitation et le
    /// retrait y répondent `403 M_FORBIDDEN`.
    pub fn deny(&self, room_id: &str) {
        self.lock().denied.insert(room_id.to_owned());
    }

    /// Pose l'appartenance `(salon, utilisateur)` à la valeur demandée (`knock`, `ban`, …) — pour
    /// éprouver les états que le client doit distinguer ; salon inconnu : sans effet.
    pub fn set_membership(&self, room_id: &str, user_id: &str, membership: &str) {
        let mut state = self.lock();
        let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
            return;
        };
        apply_membership(&mut room.members, user_id, membership);
    }

    /// Requêtes `invite` et `kick` reçues par le faux, dans l'ordre : `(action, salon,
    /// utilisateur)`.
    #[must_use]
    pub fn membership_requests(&self) -> Vec<(String, String, String)> {
        self.lock().membership_requests.clone()
    }

    /// Armme le salon pour une panne passagère de la lecture d'appartenance : après une
    /// invitation ou un retrait refusé (`403`) dans le salon, la lecture d'appartenance qui suit
    /// ce refus répond `502` ; les lectures suivantes répondent normalement. Sans refus dans le
    /// salon, aucune lecture n'est affectée.
    pub fn fail_membership_read(&self, room_id: &str) {
        self.lock().fail_membership_armed.insert(room_id.to_owned());
    }

    /// Armme le salon : la prochaine lecture de l'état complet (`GET /rooms/{id}/state`) répond
    /// `502` (panne passagère), consommée par cette lecture ; les lectures suivantes répondent
    /// normalement (`src/matrix/testing.sdd`, Exposes).
    pub fn fail_state_read(&self, room_id: &str) {
        self.lock().fail_state_pending.insert(room_id.to_owned());
    }

    /// Endpoints de clés reçus par le faux, dans l'ordre (amendement 2026-12-26, issue #155) :
    /// `keys/device_signing/upload` et `keys/signatures/upload`.
    #[must_use]
    pub fn key_uploads(&self) -> Vec<String> {
        self.lock().key_uploads.clone()
    }

    /// Armme le refus : `keys/device_signing/upload` répond `401` (authentification interactive),
    /// comme un serveur exigeant une authentification supplémentaire pour publier les clés de
    /// cross-signing (amendement 2026-12-26, issue #155). L'endpoint est enregistré avant le
    /// refus.
    pub fn fail_device_signing_upload(&self) {
        self.lock().fail_device_signing = true;
    }

    /// Armme le refus du **premier** `keys/device_signing/upload` seulement : il répond `401`
    /// (authentification interactive), l'armement est consommé par ce premier envoi ; les envois
    /// suivants sont acceptés — « un serveur qui refuse le premier envoi, puis les accepte »
    /// (amendement 2026-12-26, validation 0.10.0, B4). L'endpoint est enregistré avant le refus,
    /// comme [`FakeHomeserver::fail_device_signing_upload`].
    pub fn fail_first_device_signing_upload(&self) {
        self.lock().fail_first_device_signing = true;
    }

    /// Salons servis par le faux, dans l'ordre de création.
    #[must_use]
    pub fn rooms(&self) -> Vec<FakeRoom> {
        self.lock()
            .rooms
            .iter()
            .map(|room| FakeRoom {
                id: room.id.clone(),
                alias: room.alias.clone().unwrap_or_default(),
                name: room.name.clone(),
                private: room.private,
                encrypted: room.encrypted,
                preset: room.preset.clone(),
                visibility: room.visibility.clone(),
                members: room.members.clone(),
            })
            .collect()
    }

    /// Événements reçus par le faux, dans l'ordre (déduplication par `txn_id` appliquée).
    #[must_use]
    pub fn sent(&self) -> Vec<FakeEvent> {
        self.lock().events.clone()
    }

    /// Verrou de l'état partagé. Le faux ne panique jamais sous verrou
    /// (`src/matrix/testing.sdd`, `Must`) : un verrou empoisonné est traversé plutôt que
    /// propagé.
    fn lock(&self) -> MutexGuard<'_, FakeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for FakeHomeserver {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

/// Pose (ou crée) l'appartenance d'un utilisateur dans un salon.
fn apply_membership(members: &mut Vec<(String, String)>, user: &str, membership: &str) {
    let Some(entry) = members.iter_mut().find(|(known, _)| known == user) else {
        members.push((user.to_owned(), membership.to_owned()));
        return;
    };
    membership.clone_into(&mut entry.1);
}

/// Appartenance actuelle d'un utilisateur dans un salon (`None` : jamais membre).
fn membership_of<'a>(room: &'a RoomRecord, user: &str) -> Option<&'a str> {
    room.members
        .iter()
        .find(|(known, _)| known == user)
        .map(|(_, membership)| membership.as_str())
}

/// Requête HTTP brute telle que le faux la route : méthode, chemin (sans la requête), corps.
struct RawRequest {
    method: String,
    path: String,
    body: Vec<u8>,
}

/// Lit une requête HTTP/1.1 complète (en-têtes puis corps borné par `content-length`). `None` :
/// connexion fermée avant la fin des en-têtes, en-têtes au-delà de [`MAX_HEADER_BYTES`] ou corps
/// au-delà de [`MAX_BODY_BYTES`].
async fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<RawRequest>> {
    let mut pending: Vec<u8> = Vec::new();
    let head_end = loop {
        let mut chunk = [0_u8; 1024];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        pending.extend(chunk.iter().take(read).copied());
        if pending.len() > MAX_HEADER_BYTES {
            return Ok(None);
        }
        if let Some(end) = pending.windows(4).position(|window| window == b"\r\n\r\n") {
            break end;
        }
    };
    let head: Vec<u8> = pending.iter().take(head_end).copied().collect();
    let head = String::from_utf8_lossy(&head).into_owned();
    let mut lines = head.lines();
    let Some(first_line) = lines.next() else {
        return Ok(None);
    };
    let mut words = first_line.split_whitespace();
    let method = words.next().unwrap_or_default().to_owned();
    let target = words.next().unwrap_or_default();
    let path = target
        .split_once('?')
        .map_or(target, |(path, _query)| path)
        .to_owned();
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .filter(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .find_map(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    if content_length > MAX_BODY_BYTES {
        return Ok(None);
    }
    let body_start = head_end.saturating_add(4);
    let mut body: Vec<u8> = pending.iter().skip(body_start).copied().collect();
    let missing = content_length.saturating_sub(body.len());
    if missing > 0 {
        let mut extra = vec![0_u8; missing];
        stream.read_exact(&mut extra).await?;
        body.extend_from_slice(&extra);
    }
    Ok(Some(RawRequest { method, path, body }))
}

/// Écrit la réponse puis ferme la connexion (une requête par connexion).
async fn write_response(stream: &mut TcpStream, status: u16, reason: &str, body: &str) {
    let message = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    if stream.write_all(message.as_bytes()).await.is_err() {
        return;
    }
    let _ = stream.shutdown().await;
}

/// Sert une requête puis ferme la connexion ; une lecture impossible abandonne la requête
/// (jamais de panique : `src/matrix/testing.sdd`, `Must`).
async fn serve_connection(mut stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let request = match read_request(&mut stream).await {
        Ok(Some(request)) => request,
        Ok(None) => return,
        Err(err) => {
            tracing::debug!(error = %err, "faux homeserver : requête illisible, connexion abandonnée");
            return;
        }
    };
    let (status, reason, body) = route(&request, &state);
    write_response(&mut stream, status, reason, &body).await;
}

/// Route une requête vers la réponse du faux. Toute route hors de celles servies par
/// `src/matrix/testing.sdd` répond `404 M_UNRECOGNIZED`.
fn route(request: &RawRequest, state: &Arc<Mutex<FakeState>>) -> (u16, &'static str, String) {
    let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
    // Chemin normalisé : sans le préfixe `/_matrix/client/` ni le segment de version.
    let Some(rest) = request.path.strip_prefix("/_matrix/client/") else {
        return unrecognized();
    };
    let rest = match rest.split_once('/') {
        Some((version, tail)) if version.starts_with(['v', 'r']) => tail,
        _ => rest,
    };
    if rest == "versions" {
        return (200, "OK", r#"{"versions":["v1.11"]}"#.to_owned());
    }
    if rest == "account/whoami" {
        let user_id = format!("@bot:{}", state.server_name);
        return (
            200,
            "OK",
            format!(r#"{{"user_id":"{user_id}","device_id":"{BOT_DEVICE_ID}"}}"#),
        );
    }
    if rest == "keys/upload" {
        return (
            200,
            "OK",
            r#"{"one_time_key_counts":{"signed_curve25519":50}}"#.to_owned(),
        );
    }
    if rest == "keys/device_signing/upload" {
        return device_signing_upload(&mut state, &request.body);
    }
    if rest == "keys/signatures/upload" {
        state.key_uploads.push("keys/signatures/upload".to_owned());
        return (200, "OK", "{}".to_owned());
    }
    if rest == "keys/query" {
        return keys_query(&state);
    }
    if rest == "joined_rooms" {
        return joined_rooms_response(&state);
    }
    if rest == "createRoom" {
        return create_room(&mut state, &request.body);
    }
    if let Some(alias) = rest.strip_prefix("directory/room/") {
        return resolve_alias(&state, alias);
    }
    if let Some(tail) = rest.strip_prefix("rooms/") {
        return route_room(request, &mut state, tail);
    }
    unrecognized()
}

/// `POST /keys/device_signing/upload` : enregistre l'endpoint et retient l'identité reçue — le
/// faux la « publie » et `keys/query` la rend ensuite au compte (amendement 2026-12-26, issue
/// #155). Armé par [`FakeHomeserver::fail_device_signing_upload`], répond `401` (authentification
/// interactive) ; l'armement `fail_first_device_signing` ne refuse que le premier envoi
/// (amendement 2026-12-26, validation 0.10.0, B4).
fn device_signing_upload(state: &mut FakeState, body: &[u8]) -> (u16, &'static str, String) {
    state.key_uploads.push("keys/device_signing/upload".to_owned());
    // Refus : armement persistant, ou armement du premier envoi seulement — consommé par ce
    // envoi (`std::mem::replace` ; le court-circuit de `||` préserve l'armement persistant).
    let refuse = state.fail_device_signing || std::mem::replace(&mut state.fail_first_device_signing, false);
    if refuse {
        return (
            401,
            "Unauthorized",
            r#"{"session":"faux-session","flows":[{"stages":["m.login.password"]}],"completed":[],"params":{}}"#
                .to_owned(),
        );
    }
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) {
        state.published_identity = Some(value);
    }
    (200, "OK", "{}".to_owned())
}

/// `POST /keys/query` : rend l'identité de cross-signing reçue par `keys/device_signing/upload`
/// (si le faux en a reçu une) — « un serveur qui publie déjà une identité » (amendement
/// 2026-12-26, issue #155) ; sinon la réponse vide valide.
fn keys_query(state: &FakeState) -> (u16, &'static str, String) {
    let Some(identity) = state.published_identity.as_ref() else {
        return (200, "OK", "{}".to_owned());
    };
    let (Some(user_id), Some(master), Some(self_signing), Some(user_signing)) = (
        identity
            .get("master_key")
            .and_then(|key| key.get("user_id"))
            .and_then(serde_json::Value::as_str),
        identity.get("master_key"),
        identity.get("self_signing_key"),
        identity.get("user_signing_key"),
    ) else {
        return (200, "OK", "{}".to_owned());
    };
    let mut master_keys = serde_json::Map::new();
    master_keys.insert(user_id.to_owned(), master.clone());
    let mut self_signing_keys = serde_json::Map::new();
    self_signing_keys.insert(user_id.to_owned(), self_signing.clone());
    let mut user_signing_keys = serde_json::Map::new();
    user_signing_keys.insert(user_id.to_owned(), user_signing.clone());
    let body = serde_json::json!({
        "device_keys": {},
        "master_keys": master_keys,
        "self_signing_keys": self_signing_keys,
        "user_signing_keys": user_signing_keys,
    });
    (200, "OK", body.to_string())
}

/// `GET /joined_rooms` : les salons où le compte a l'appartenance `join`.
fn joined_rooms_response(state: &FakeState) -> (u16, &'static str, String) {
    let bot = format!("@bot:{}", state.server_name);
    let ids: Vec<String> = state
        .rooms
        .iter()
        .filter(|room| membership_of(room, &bot).is_some_and(|membership| membership == "join"))
        .map(|room| format!("\"{}\"", room.id))
        .collect();
    (200, "OK", format!(r#"{{"joined_rooms":[{}]}}"#, ids.join(",")))
}

/// `GET /directory/room/<alias>` : résolution d'alias ; `404 M_NOT_FOUND` si inconnu.
fn resolve_alias(state: &FakeState, encoded: &str) -> (u16, &'static str, String) {
    let Some(alias) = percent_decode(encoded) else {
        return (400, "Bad Request", error_body("M_BAD_JSON", "alias illisible"));
    };
    let Some(room) = state
        .rooms
        .iter()
        .find(|room| room.alias.as_deref() == Some(alias.as_str()))
    else {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "alias inconnu du faux homeserver"),
        );
    };
    (200, "OK", format!(r#"{{"room_id":"{}","servers":[]}}"#, room.id))
}

/// `POST /createRoom` : `M_ROOM_IN_USE` si l'alias est déjà pris ; `private` et `encrypted`
/// lus dans la requête, `preset` et `visibility` rendus tels que portés ; le compte est membre
/// dès la création.
fn create_room(state: &mut FakeState, body: &[u8]) -> (u16, &'static str, String) {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "corps de création illisible"),
        );
    };
    let localpart = value.get("room_alias_name").and_then(serde_json::Value::as_str);
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    // `preset` et `visibility` : ceux que la requête a portés, `None` si absents.
    let visibility = value
        .get("visibility")
        .and_then(serde_json::Value::as_str)
        .map(String::from);
    let preset = value
        .get("preset")
        .and_then(serde_json::Value::as_str)
        .map(String::from);
    let encrypted = value
        .get("initial_state")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|events| {
            events.iter().any(|event| {
                event.get("type").and_then(serde_json::Value::as_str) == Some("m.room.encryption")
            })
        });
    if let Some(localpart) = localpart {
        let alias = format!("#{}:{}", localpart, state.server_name);
        let taken = state
            .rooms
            .iter()
            .any(|room| room.alias.as_deref() == Some(alias.as_str()));
        if taken {
            return (
                409,
                "Conflict",
                error_body("M_ROOM_IN_USE", "cet alias est déjà pris par un salon"),
            );
        }
    }
    let id = format!("!fake{}:{}", state.next_room, state.server_name);
    state.next_room = state.next_room.saturating_add(1);
    let bot = format!("@bot:{}", state.server_name);
    let alias = localpart.map(|part| format!("#{}:{}", part, state.server_name));
    state.rooms.push(RoomRecord {
        id: id.clone(),
        alias,
        name: name.to_owned(),
        private: visibility.as_deref().unwrap_or("private") == "private",
        encrypted,
        preset,
        visibility,
        members: vec![(bot, "join".to_owned())],
        extra_state: Vec::new(),
    });
    (200, "OK", format!(r#"{{"room_id":"{id}"}}"#))
}

/// Aiguille sous `rooms/<room_id>/` : jonction, invitation, retrait, état ou envoi. L'action
/// vaut seule (`join`, `invite`, `kick`) ou porte une clé (`send/<type>/<txn>`,
/// `state/<type>/<clé>`).
fn route_room(request: &RawRequest, state: &mut FakeState, tail: &str) -> (u16, &'static str, String) {
    let Some((encoded_room, rest)) = tail.split_once('/') else {
        return unrecognized();
    };
    let Some(room_id) = percent_decode(encoded_room) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "identifiant de salle illisible"),
        );
    };
    let (action, keys) = match rest.split_once('/') {
        Some((action, keys)) => (action, Some(keys)),
        None => (rest, None),
    };
    match (action, keys) {
        ("join", None) if request.method == "POST" => join_room(state, &room_id, &request.body),
        ("invite", None) if request.method == "POST" => invite(state, &room_id, &request.body),
        ("kick", None) if request.method == "POST" => kick(state, &room_id, &request.body),
        ("send", Some(keys)) if request.method == "PUT" => send_event(state, &room_id, keys, &request.body),
        ("state", None) if request.method == "GET" => room_state(state, &room_id),
        ("state", Some(keys)) => state_event(state, &room_id, keys),
        _ => unrecognized(),
    }
}

/// `POST /rooms/<room_id>/join` : le compte (ou l'utilisateur du corps) rejoint le salon. La
/// réponse porte l'identifiant de salle, exigé par `join_room_by_id`.
fn join_room(state: &mut FakeState, room_id: &str, body: &[u8]) -> (u16, &'static str, String) {
    let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "salle inconnue du faux homeserver"),
        );
    };
    let user = body_user_id(body).unwrap_or_else(|| format!("@bot:{}", state.server_name));
    apply_membership(&mut room.members, &user, "join");
    (200, "OK", format!(r#"{{"room_id":"{room_id}"}}"#))
}

/// `POST /rooms/<room_id>/invite` : `404 M_NOT_FOUND` pour une salle ou un utilisateur inconnu,
/// `403 M_FORBIDDEN` après `deny` ou pour un utilisateur déjà présent.
fn invite(state: &mut FakeState, room_id: &str, body: &[u8]) -> (u16, &'static str, String) {
    let Some(user) = body_user_id(body) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "corps d'invitation sans `user_id`"),
        );
    };
    state
        .membership_requests
        .push(("invite".to_owned(), room_id.to_owned(), user.clone()));
    if !state.rooms.iter().any(|room| room.id == room_id) {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "salle inconnue du faux homeserver"),
        );
    }
    if !state.users.contains(&user) {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "utilisateur inconnu du homeserver"),
        );
    }
    if state.denied.contains(room_id) {
        return forbid(
            state,
            room_id,
            "le compte n'a plus le droit d'inviter dans cette salle",
        );
    }
    let already_present = state
        .rooms
        .iter()
        .find(|room| room.id == room_id)
        .is_some_and(|room| {
            membership_of(room, &user)
                .is_some_and(|membership| membership == "invite" || membership == "join")
        });
    if already_present {
        return forbid(state, room_id, "utilisateur déjà présent dans la salle");
    }
    let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
        return (
            500,
            "Internal Server Error",
            error_body("M_UNKNOWN", "salle disparue entre les vérifications"),
        );
    };
    apply_membership(&mut room.members, &user, "invite");
    (200, "OK", "{}".to_owned())
}

/// `POST /rooms/<room_id>/kick` : `403 M_FORBIDDEN` après `deny` ; un membre comme une
/// invitation passent à `leave` ; un bannissement n'est jamais levé.
fn kick(state: &mut FakeState, room_id: &str, body: &[u8]) -> (u16, &'static str, String) {
    let Some(user) = body_user_id(body) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "corps de retrait sans `user_id`"),
        );
    };
    state
        .membership_requests
        .push(("kick".to_owned(), room_id.to_owned(), user.clone()));
    if !state.rooms.iter().any(|room| room.id == room_id) {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "salle inconnue du faux homeserver"),
        );
    }
    if state.denied.contains(room_id) {
        return forbid(
            state,
            room_id,
            "le compte n'a plus le droit de retirer dans cette salle",
        );
    }
    let Some(room) = state.rooms.iter_mut().find(|room| room.id == room_id) else {
        return (
            500,
            "Internal Server Error",
            error_body("M_UNKNOWN", "salle disparue entre les vérifications"),
        );
    };
    let removable =
        membership_of(room, &user).is_some_and(|membership| membership == "invite" || membership == "join");
    if removable {
        apply_membership(&mut room.members, &user, "leave");
    }
    (200, "OK", "{}".to_owned())
}

/// Refus `403 M_FORBIDDEN` d'une invitation ou d'un retrait : convertit l'armement
/// `fail_membership_read` du salon en panne de la lecture d'appartenance suivante
/// (`src/matrix/testing.sdd`, Exposes).
fn forbid(state: &mut FakeState, room_id: &str, error: &str) -> (u16, &'static str, String) {
    if state.fail_membership_armed.remove(room_id) {
        state.fail_membership_pending.insert(room_id.to_owned());
    }
    (403, "Forbidden", error_body("M_FORBIDDEN", error))
}

/// `PUT /rooms/<room_id>/send/<event_type>/<txn_id>` : déduplication par `txn_id`, puis
/// enregistrement de l'événement. Le compte doit être membre du salon.
fn send_event(state: &mut FakeState, room_id: &str, rest: &str, body: &[u8]) -> (u16, &'static str, String) {
    let Some((raw_type, raw_txn)) = rest.split_once('/') else {
        return unrecognized();
    };
    let (Some(event_type), Some(txn_id)) = (percent_decode(raw_type), percent_decode(raw_txn)) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "chemin d'envoi illisible"),
        );
    };
    let Some(room) = state.rooms.iter().find(|room| room.id == room_id) else {
        return (
            403,
            "Forbidden",
            error_body("M_FORBIDDEN", "salle inconnue du faux homeserver"),
        );
    };
    let bot = format!("@bot:{}", state.server_name);
    let member = membership_of(room, &bot).is_some_and(|membership| membership == "join");
    if !member {
        return (
            403,
            "Forbidden",
            error_body("M_FORBIDDEN", "le compte n'est pas membre de la salle"),
        );
    }
    let key = (room_id.to_owned(), txn_id.clone());
    if let Some(event_id) = state.txn_ids.get(&key) {
        return (200, "OK", format!(r#"{{"event_id":"{event_id}"}}"#));
    }
    let event_id = format!("$evt{}:{}", state.next_event, state.server_name);
    state.next_event = state.next_event.saturating_add(1);
    let content = serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
    state.events.push(FakeEvent {
        room_id: room_id.to_owned(),
        event_id: event_id.clone(),
        event_type,
        content,
    });
    state.txn_ids.insert(key, event_id.clone());
    (200, "OK", format!(r#"{{"event_id":"{event_id}"}}"#))
}

/// `GET /rooms/<room_id>/state` : la liste des événements d'état du salon, dont
/// `m.room.encryption` si le salon est chiffré, plus les événements ajoutés par
/// [`FakeHomeserver::add_state_event`] ; une lecture armée par
/// [`FakeHomeserver::fail_state_read`] répond `502` une fois (panne passagère, consommée par
/// cette lecture) ; salle inconnue : `403 M_FORBIDDEN`, comme les autres routes de salle.
fn room_state(state: &mut FakeState, room_id: &str) -> (u16, &'static str, String) {
    // Panne passagère armée par `fail_state_read` : la prochaine lecture de l'état complet
    // répond `502`, une seule fois.
    if state.fail_state_pending.remove(room_id) {
        return (
            502,
            "Bad Gateway",
            error_body("M_UNKNOWN", "panne passagère de la lecture d'état complet"),
        );
    }
    let Some(room) = state.rooms.iter().find(|room| room.id == room_id) else {
        return (
            403,
            "Forbidden",
            error_body("M_FORBIDDEN", "salle inconnue du faux homeserver"),
        );
    };
    let mut events: Vec<serde_json::Value> = Vec::new();
    if room.encrypted {
        events.push(serde_json::json!({
            "type": "m.room.encryption",
            "state_key": "",
            "content": {"algorithm": "m.megolm.v1.aes-sha2"},
        }));
    }
    for (event_type, state_key, content) in &room.extra_state {
        events.push(serde_json::json!({
            "type": event_type,
            "state_key": state_key,
            "content": content,
        }));
    }
    (200, "OK", serde_json::Value::Array(events).to_string())
}

/// `GET /rooms/<room_id>/state/<event_type>/<state_key>` : l'état `m.room.encryption` répond
/// toujours `404` (limite assumée) ; une lecture `m.room.member` d'un salon armé par
/// `fail_membership_read` répond `502` une fois (panne passagère, consommée par cette lecture) ;
/// sinon `m.room.member` rend l'appartenance demandée si le compte est membre du salon,
/// `403 M_FORBIDDEN` sinon ; salle inconnue : `403 M_FORBIDDEN` ; tout autre type :
/// `404 M_NOT_FOUND`.
fn state_event(state: &mut FakeState, room_id: &str, rest: &str) -> (u16, &'static str, String) {
    let Some((raw_type, raw_key)) = rest.split_once('/') else {
        return unrecognized();
    };
    let (Some(event_type), Some(state_key)) = (percent_decode(raw_type), percent_decode(raw_key)) else {
        return (
            400,
            "Bad Request",
            error_body("M_BAD_JSON", "chemin d'état illisible"),
        );
    };
    if event_type == "m.room.encryption" {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "état `m.room.encryption` absent"),
        );
    }
    let Some(room) = state.rooms.iter().find(|room| room.id == room_id) else {
        return (
            403,
            "Forbidden",
            error_body("M_FORBIDDEN", "salle inconnue du faux homeserver"),
        );
    };
    if event_type != "m.room.member" {
        return (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "type d'état non servi par le faux"),
        );
    }
    // Panne passagère armée par `fail_membership_read` et convertie par un refus : la lecture
    // d'appartenance qui suit le refus répond `502`, une seule fois.
    if state.fail_membership_pending.remove(room_id) {
        return (
            502,
            "Bad Gateway",
            error_body("M_UNKNOWN", "panne passagère de la lecture d'appartenance"),
        );
    }
    let bot = format!("@bot:{}", state.server_name);
    let in_room =
        membership_of(room, &bot).is_some_and(|membership| membership == "join" || membership == "invite");
    if !in_room {
        return (
            403,
            "Forbidden",
            error_body("M_FORBIDDEN", "le compte n'est pas membre de la salle"),
        );
    }
    match membership_of(room, &state_key) {
        Some(membership) => (200, "OK", format!(r#"{{"membership":"{membership}"}}"#)),
        None => (
            404,
            "Not Found",
            error_body("M_NOT_FOUND", "utilisateur jamais membre de la salle"),
        ),
    }
}

/// Identifiant d'utilisateur du corps d'une requête d'invitation ou de retrait
/// (`None` : absent ou corps illisible).
fn body_user_id(body: &[u8]) -> Option<String> {
    let value = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    value
        .get("user_id")
        .and_then(serde_json::Value::as_str)
        .map(String::from)
}

/// Décode les séquences `%XX` d'un segment de chemin (`ruma` encode `#` en `%23`). `None` :
/// séquence invalide ou UTF-8 invalide.
fn percent_decode(input: &str) -> Option<String> {
    let mut bytes = input.bytes();
    let mut out: Vec<u8> = Vec::with_capacity(input.len());
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            out.push(byte);
            continue;
        }
        let high = bytes.next()?;
        let low = bytes.next()?;
        let high = (high as char).to_digit(16)?;
        let low = (low as char).to_digit(16)?;
        let value = high.checked_mul(16)?.checked_add(low)?;
        out.push(u8::try_from(value).ok()?);
    }
    String::from_utf8(out).ok()
}

/// Corps d'erreur Matrix (`errcode` + `error`) ; les valeurs sont internes au faux.
fn error_body(errcode: &str, error: &str) -> String {
    format!(r#"{{"errcode":"{errcode}","error":"{error}"}}"#)
}

/// Toute route hors de celles servies (`src/matrix/testing.sdd`).
fn unrecognized() -> (u16, &'static str, String) {
    (
        404,
        "Not Found",
        error_body("M_UNRECOGNIZED", "requête non reconnue par le faux homeserver"),
    )
}
