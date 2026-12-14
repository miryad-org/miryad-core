//! Client Matrix de bot (`src/matrix/client.sdd`) : connexion par session existante ou importée,
//! persistance des rotations de jetons, identifiant du bot.
//!
//! Le client est une valeur `Clone` construite une fois, partagée entre la boucle de sync, les steps
//! de workflow et le code de l'application. Aucune requête réseau n'est émise à la construction hors
//! restauration de la session ; le démarrage de la synchronisation reste à `run_sync`.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use matrix_sdk::AuthSession;
use matrix_sdk::Room;
use matrix_sdk::RoomState;
use matrix_sdk::SessionChange;
use matrix_sdk::SessionMeta;
use matrix_sdk::SessionTokens;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::authentication::oauth::{ClientId, OAuthSession, UserSession};
use matrix_sdk::cross_process_lock::CrossProcessLockConfig;
use matrix_sdk::deserialized_responses::TimelineEvent;
use matrix_sdk::room::MessagesOptions;
use matrix_sdk::room::edit::{EditError, EditedContent};
use matrix_sdk::room::reply::{EnforceThread, Reply as SdkReply, ReplyError};
use matrix_sdk::ruma::events::relation::Thread;
use matrix_sdk::ruma::events::room::message::{
    AddMentions, MessageType, Relation, RoomMessageEventContent, RoomMessageEventContentWithoutRelation,
};
use matrix_sdk::ruma::events::{AnySyncMessageLikeEvent, AnySyncTimelineEvent, SyncMessageLikeEvent};
use matrix_sdk::ruma::{
    EventId, OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedTransactionId, RoomId, RoomOrAliasId, UInt,
    UserId,
};
use matrix_sdk_crypto::store::CryptoStore;
use sea_orm::DatabaseConnection;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;

use crate::matrix::config::{MatrixConfig, validate_ca_cert_pem, validate_room_id};
use crate::matrix::device_code::{self, DeviceCodePrompt, DeviceCodeTokens};
use crate::matrix::error::{MatrixError, from_sdk};
use crate::matrix::session::{self, StoredSession};
use crate::matrix::store::{SeaOrmCryptoStore, StoreError};
use crate::matrix::sync::{self, MatrixMessage, MessageParts};

/// Délai global des requêtes du device code (`src/matrix/client.sdd`). Les attentes entre deux
/// interrogations sont gérées par `device_code`, pas par ce délai.
const DEVICE_CODE_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Type de message envoyé par le bot (`src/matrix/client.sdd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageKind {
    /// Message ordinaire (`m.text`).
    Text,
    /// Notice (`m.notice`) : convention des bots, les autres bots ne répondent pas aux notices.
    Notice,
}

/// Session fournie par l'application quand le device code n'est pas possible : jeton de
/// compatibilité émis par MAS ou par l'administrateur du homeserver (`src/matrix/client.sdd`).
///
/// Un `refresh_token` issu de l'API Matrix (`/login` avec `"refresh_token": true`) rend la session
/// rafraîchie à l'expiration du jeton d'accès, la rotation étant persistée ; un jeton OAuth (par
/// exemple de device code) n'est pas utilisable ainsi, et le `/_matrix/client/v3/refresh` du
/// `homeserver_url` doit atteindre MAS. Sans `refresh_token` (session personnelle ou jeton de
/// compatibilité), la session vit la durée fixée à l'émission, puis les appels rendent
/// [`MatrixError::SessionRejected`]. Détails : [`MatrixClient::import_session`] (issue #133,
/// `matrix#DEC-7`).
#[derive(Clone)]
pub struct SessionImport {
    /// Identifiant Matrix du bot, ex. `@bot:server`.
    pub user_id: String,
    /// Identifiant d'appareil attribué au jeton.
    pub device_id: String,
    /// Jeton d'accès. **Secret** : jamais affiché par `Debug`.
    pub access_token: String,
    /// Jeton de rafraîchissement, s'il existe. **Secret** : jamais affiché par `Debug`.
    pub refresh_token: Option<String>,
}

/// `Debug` ne montre que l'identité ; les jetons et leurs noms de champs sont omis.
impl fmt::Debug for SessionImport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionImport")
            .field("user_id", &self.user_id)
            .field("device_id", &self.device_id)
            .finish_non_exhaustive()
    }
}

/// Relation d'un message envoyé (`src/matrix/client.sdd`, amendement 2026-11-16, issue #87).
/// Identifiants en `String` (`matrix#FR-1`) : la validation et la conversion en `EventId` sont
/// faites par `send`, avant toute requête réseau. Les deux formes sont exclusives par
/// construction (une seule valeur).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageRelation {
    /// Message dans le fil dont `root` est l'événement racine (`m.relates_to` de type `m.thread`).
    Thread {
        /// Identifiant de l'événement racine du fil (forme `$…`).
        root: String,
        /// Dernier événement connu du fil, cible du repli `m.in_reply_to` avec
        /// `is_falling_back: true` pour les clients sans fils ; absent : la racine.
        latest: Option<String>,
    },
    /// Réponse à l'événement `to` (`m.in_reply_to`, sans fil — arbitré le 2026-11-16,
    /// `EnforceThread::Unthreaded`).
    Reply {
        /// Identifiant de l'événement visé (forme `$…`).
        to: String,
    },
}

/// Construit le contenu d'un message : texte brut, ou texte brut plus HTML (`formatted_body`,
/// `org.matrix.custom.html`) quand `html` est fourni (`src/matrix/client.sdd`).
pub(crate) fn build_content(body: &str, html: Option<&str>, kind: MessageKind) -> RoomMessageEventContent {
    match (kind, html) {
        (MessageKind::Text, None) => RoomMessageEventContent::text_plain(body),
        (MessageKind::Text, Some(html)) => RoomMessageEventContent::text_html(body, html),
        (MessageKind::Notice, None) => RoomMessageEventContent::notice_plain(body),
        (MessageKind::Notice, Some(html)) => RoomMessageEventContent::notice_html(body, html),
    }
}

/// Applique la relation `m.thread` à un contenu : `m.relates_to` de type `m.thread` visant `root`,
/// avec le repli `m.in_reply_to` sur `latest` (sinon `root`) et `is_falling_back: true`
/// (`src/matrix/client.sdd`, issue #87). Aucune requête réseau.
pub(crate) fn apply_thread(
    content: RoomMessageEventContent,
    root: &EventId,
    latest: Option<&EventId>,
) -> RoomMessageEventContent {
    let fallback = latest.unwrap_or(root);
    RoomMessageEventContentWithoutRelation::from(content).with_relation(Some(Relation::Thread(
        Thread::plain(root.to_owned(), fallback.to_owned()),
    )))
}

/// État partagé du client (`src/matrix/client.sdd`). Visibilité `pub(crate)` : `sync.rs` lit ses
/// champs (arbitrage 2026-10-18). Les tâches de fond sont annulées au `Drop` (dernier clone disparu).
pub(crate) struct Inner {
    pub(crate) client: matrix_sdk::Client,
    pub(crate) store: SeaOrmCryptoStore,
    pub(crate) config: MatrixConfig,
    tasks: Vec<JoinHandle<()>>,
    /// Vrai une fois la boucle de sync démarrée (`run_sync`, `src/matrix/sync.sdd`).
    pub(crate) sync_started: AtomicBool,
    /// Vrai dès que le serveur a refusé une clé à usage unique déjà publiée : signal mémorisé
    /// par la tâche du canal des clés en double (`src/matrix/client.sdd`, amendement 2026-12-14,
    /// issue #131), lu par `run_sync` (`src/matrix/sync.sdd`) pour interrompre la boucle.
    pub(crate) keys_conflict: Arc<AtomicBool>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Client Matrix de bot (`src/matrix/client.sdd`). Ne rend jamais `matrix_sdk::Client` publiquement.
#[derive(Clone)]
pub struct MatrixClient {
    pub(crate) inner: Arc<Inner>,
}

impl MatrixClient {
    /// Connecte le bot à partir de la session déjà enregistrée dans le store du compte.
    ///
    /// # Errors
    ///
    /// `MatrixError::Config` si la configuration est invalide, `MatrixError::NotLoggedIn` si aucune
    /// session n'est enregistrée, `MatrixError::Store` si le store ou la session sont illisibles,
    /// `MatrixError::StorePassphrase` si la passphrase ne déchiffre pas le cipher existant et
    /// `MatrixError::StoreMismatch` si la session appartient à un autre compte ou appareil que le
    /// store (amendement 2026-12-14, issue #131).
    pub async fn connect(db: DatabaseConnection, config: MatrixConfig) -> Result<Self, MatrixError> {
        config.validate()?;
        let (store, client) = build_client(db, &config).await?;
        let stored = session::load(&store).await?.ok_or(MatrixError::NotLoggedIn)?;
        Self::start(client, store, config, stored).await
    }

    /// Connecte le bot par device code (RFC 8628, `src/matrix/device_code.sdd`), puis enregistre la
    /// session OAuth obtenue (en remplaçant l'existante) et la restaure. `on_prompt` reçoit le code
    /// à montrer à l'opérateur, une seule fois.
    ///
    /// # Errors
    ///
    /// `MatrixError::Config` si la configuration est invalide, `MatrixError::Login` si le serveur
    /// n'annonce pas le device code, si le code expire ou est refusé, `MatrixError::InvalidId` si
    /// l'identifiant du compte est mal formé, `MatrixError::Store` ou `MatrixError::Sdk` à
    /// l'enregistrement ou à la restauration, `MatrixError::Network` pour les échecs réseau,
    /// `MatrixError::StorePassphrase` ou `MatrixError::StoreMismatch` (issue #131).
    pub async fn login_with_device_code(
        db: DatabaseConnection,
        config: MatrixConfig,
        on_prompt: impl FnOnce(DeviceCodePrompt) + Send,
    ) -> Result<Self, MatrixError> {
        config.validate()?;
        let (store, client) = build_client(db, &config).await?;
        let existing = load_client_id(&store).await?;
        let http = device_code_http_client(config.ca_cert.as_deref())?;
        let tokens = device_code::login(
            &config.homeserver_url,
            &config.device_display_name,
            existing.as_deref(),
            on_prompt,
            &http,
        )
        .await?;
        let client_id = tokens.client_id.clone();
        let stored = oauth_session(tokens)?;
        CryptoStore::set_custom_value(&store, OAUTH_CLIENT_KEY, encode_client_id(&client_id)).await?;
        session::save(&store, &stored).await?;
        Self::start(client, store, config, stored).await
    }

    /// Enregistre une session importée (en remplaçant l'existante) puis la restaure. La session
    /// reste en base si la restauration échoue (arbitrage 2026-10-18).
    ///
    /// Une session importée **avec** un `refresh_token` issu de `/login` (avec
    /// `"refresh_token": true`) est rafraîchie à l'expiration du jeton d'accès et la rotation est
    /// persistée : l'envoi réussit après expiration, puis `connect` et l'envoi après une seconde
    /// expiration (amendement 2026-12-14, issue #133, `matrix#DEC-7`). Deux conditions : le
    /// `refresh_token` doit venir de l'API Matrix — un jeton OAuth, par exemple de device code,
    /// n'est pas utilisable ainsi — et le `/_matrix/client/v3/refresh` du `homeserver_url` doit
    /// atteindre MAS. **Sans** `refresh_token` (session personnelle ou jeton de compatibilité), la
    /// session vit la durée fixée à l'émission, puis les appels rendent
    /// [`MatrixError::SessionRejected`].
    ///
    /// # Errors
    ///
    /// `MatrixError::Config` si la configuration est invalide, `MatrixError::InvalidId` si
    /// `user_id` est mal formé, `MatrixError::Store` ou `MatrixError::Sdk` à l'enregistrement ou à
    /// la restauration, `MatrixError::StorePassphrase` ou `MatrixError::StoreMismatch` (issue
    /// #131) — la session importée reste enregistrée si la restauration échoue.
    pub async fn import_session(
        db: DatabaseConnection,
        config: MatrixConfig,
        session: SessionImport,
    ) -> Result<Self, MatrixError> {
        config.validate()?;
        let user_id =
            UserId::parse(&session.user_id).map_err(|_| MatrixError::InvalidId(session.user_id.clone()))?;
        let stored = StoredSession::Matrix(MatrixSession {
            meta: SessionMeta {
                user_id,
                device_id: OwnedDeviceId::from(session.device_id),
            },
            tokens: SessionTokens {
                access_token: session.access_token,
                refresh_token: session.refresh_token,
            },
        });
        let (store, client) = build_client(db, &config).await?;
        session::save(&store, &stored).await?;
        Self::start(client, store, config, stored).await
    }

    /// Efface tout ce que le store porte pour ce compte, session comprise
    /// (`src/matrix/client.sdd`, amendement 2026-12-14, issue #131) : les anciennes clés de
    /// déchiffrement sont perdues. Appelée par l'hôte seulement, jamais par la crate ; aucun
    /// client de ce compte ne doit être vivant au moment de l'appel. Ensuite : `import_session`
    /// ou `login_with_device_code`.
    ///
    /// # Errors
    ///
    /// `MatrixError::Store` si la base ou la transaction échoue.
    pub async fn reset_store(db: &DatabaseConnection, account_key: &str) -> Result<(), MatrixError> {
        SeaOrmCryptoStore::reset(db, account_key).await?;
        Ok(())
    }

    /// Identifiant Matrix du bot, ex. `@bot:server` ; chaîne vide si le client n'est pas connecté.
    #[must_use]
    pub fn user_id(&self) -> String {
        self.inner
            .client
            .user_id()
            .map_or_else(String::new, ToString::to_string)
    }

    /// Envoie un message dans une salle (`src/matrix/client.sdd`). Rend l'identifiant de l'événement.
    ///
    /// # Errors
    ///
    /// `MatrixError::InvalidId` si `room_id` n'est pas un identifiant de salle `!x:y`, ou si un
    /// identifiant d'événement de `relation` est mal formé, `MatrixError::InvitePending` si la
    /// salle est connue du client à l'état invité (issue #130 : l'invitation s'accepte par
    /// `join_room`), `MatrixError::SessionRejected` si le serveur refuse le jeton à la jonction,
    /// `MatrixError::RoomUnavailable` si la salle est inaccessible, `MatrixError::EventNotFound`
    /// si l'événement visé par une `Reply` ou la racine d'un `Thread` est introuvable (la racine
    /// est vérifiée avant l'envoi), `MatrixError::Sdk` ou `MatrixError::Network` pour les autres
    /// échecs.
    pub async fn send(
        &self,
        room_id: &str,
        body: &str,
        html: Option<&str>,
        kind: MessageKind,
        relation: Option<&MessageRelation>,
        txn_id: Option<&str>,
    ) -> Result<String, MatrixError> {
        let room_id = parse_room_id(room_id)?;
        // Tout identifiant d'événement de `relation` est validé avant toute requête réseau, comme
        // `room_id` (`src/matrix/client.sdd`, issue #87).
        let relation = relation.map(parse_relation).transpose()?;
        let content = build_content(body, html, kind);
        let room = self.joined_room(&room_id).await?;
        let content = match relation {
            None => content,
            Some(ParsedRelation::Thread { root, latest }) => {
                // Arbitré le 2026-11-22 (`src/matrix/client.sdd`, tâche J, `matrix#OI-7` (b)) :
                // la racine du fil est **vérifiée avant l'envoi** — la même récupération
                // d'événement que pour `Reply`, traduite par la même règle. Racine inconnue →
                // `EventNotFound`, sans envoi ; `latest` n'est pas vérifié.
                let root_str = root.to_string();
                room.event(&root, None)
                    .await
                    .map_err(|err| fetch_failure(&err, &root_str))?;
                apply_thread(content, &root, latest.as_deref())
            }
            Some(ParsedRelation::Reply { to }) => {
                // `EnforceThread::Unthreaded` : une réponse ne forme pas de fil (arbitré le
                // 2026-11-16) ; pour y rester, l'hôte utilise `Thread`.
                let target = to.to_string();
                room.make_reply_event(
                    RoomMessageEventContentWithoutRelation::from(content),
                    SdkReply {
                        event_id: to,
                        enforce_thread: EnforceThread::Unthreaded,
                        add_mentions: AddMentions::Yes,
                    },
                )
                .await
                .map_err(|err| from_fetch_error(err, &target))?
            }
        };
        let event_id = match txn_id {
            Some(txn) => {
                room.send(content)
                    .with_transaction_id(OwnedTransactionId::from(txn))
                    .await
            }
            None => room.send(content).await,
        }
        .map_err(|err| from_sdk(&err))?
        .response
        .event_id;
        Ok(event_id.to_string())
    }

    /// Publie un remplacement (`m.replace` avec `m.new_content`) de l'événement `event_id`
    /// (`src/matrix/client.sdd`, amendement 2026-11-16, `matrix#FR-10`). Rend l'identifiant de
    /// l'événement de **remplacement** (pas celui de l'original). Même salle, même `txn_id`, mêmes
    /// validations d'identifiants et même format de corps que [`MatrixClient::send`] ; l'édition ne
    /// porte **que** `m.replace`, sans reprendre la relation de fil de l'original. `kind` est
    /// exigé pour que l'édition d'une notice reste une notice (arbitré le 2026-11-16).
    ///
    /// # Errors
    ///
    /// `MatrixError::InvalidId` si `room_id` n'est pas un identifiant de salle `!x:y` ou si
    /// `event_id` n'est pas un identifiant d'événement `$…`, `MatrixError::InvitePending` si la
    /// salle est connue du client à l'état invité (issue #130), `MatrixError::SessionRejected` si
    /// le serveur refuse le jeton à la jonction, `MatrixError::NotAuthor` si l'événement visé
    /// n'est pas du bot, `MatrixError::EventNotFound` si le serveur ne le retrouve pas,
    /// `MatrixError::RoomUnavailable` si la salle est inaccessible, `MatrixError::Sdk` ou
    /// `MatrixError::Network` pour les autres échecs.
    pub async fn edit(
        &self,
        room_id: &str,
        event_id: &str,
        body: &str,
        html: Option<&str>,
        kind: MessageKind,
        txn_id: Option<&str>,
    ) -> Result<String, MatrixError> {
        let room_id = parse_room_id(room_id)?;
        // L'identifiant de l'événement visé est validé avant toute requête réseau, comme `room_id`
        // (`src/matrix/client.sdd`, tâche G).
        let event_id = parse_event_id(event_id)?;
        let content = build_content(body, html, kind);
        let room = self.joined_room(&room_id).await?;
        // `make_edit_event` récupère l'original (une requête de plus), refuse un événement d'état
        // et un événement qui n'est pas de l'auteur (`src/matrix/client.sdd`, `matrix#FR-10`).
        let replacement = room
            .make_edit_event(
                &event_id,
                EditedContent::RoomMessage(RoomMessageEventContentWithoutRelation::from(content)),
            )
            .await
            .map_err(|err| from_edit_error(err, event_id.as_str()))?;
        let edited = match txn_id {
            Some(txn) => {
                room.send(replacement)
                    .with_transaction_id(OwnedTransactionId::from(txn))
                    .await
            }
            None => room.send(replacement).await,
        }
        .map_err(|err| from_sdk(&err))?
        .response
        .event_id;
        Ok(edited.to_string())
    }

    /// Salle à laquelle envoyer : celle du cache du client, sinon jonction par identifiant. Une
    /// salle connue à l'état invité rend `InvitePending` sans aucune requête (amendement
    /// 2026-12-14, issue #130) : l'invitation n'est jamais acceptée par ces appels, l'hôte
    /// appelle `join_room`. Une salle inconnue du client garde la jonction à la demande.
    async fn joined_room(&self, room_id: &RoomId) -> Result<Room, MatrixError> {
        if let Some(room) = self.inner.client.get_room(room_id) {
            if room.state() == RoomState::Invited {
                return Err(MatrixError::InvitePending(room_id.to_string()));
            }
            return Ok(room);
        }
        self.inner.client.join_room_by_id(room_id).await.map_err(|err| {
            let translated = from_sdk(&err);
            tracing::warn!(room_id = %room_id, error = %translated, "jonction à la salle échouée");
            // Une erreur transitoire reste retryable (retry du step) ; une session refusée est
            // conservée telle quelle (issue #130) ; le reste est une salle inaccessible.
            if translated.retryable() || matches!(translated, MatrixError::SessionRejected) {
                translated
            } else {
                MatrixError::RoomUnavailable(room_id.to_string())
            }
        })
    }

    /// Rejoint une salle par identifiant ou par alias et rend son identifiant (`src/matrix/client.sdd`).
    ///
    /// # Errors
    ///
    /// `MatrixError::InvalidId` si `id_or_alias` est mal formé, `MatrixError::RoomUnavailable` si la
    /// jonction est refusée, `MatrixError::Sdk` ou `MatrixError::Network` pour les autres échecs.
    pub async fn join_room(&self, id_or_alias: &str) -> Result<String, MatrixError> {
        let joined = if let Ok(room_id) = RoomId::parse(id_or_alias) {
            self.inner.client.join_room_by_id(&room_id).await
        } else {
            let alias = RoomOrAliasId::parse(id_or_alias)
                .map_err(|_| MatrixError::InvalidId(id_or_alias.to_owned()))?;
            self.inner.client.join_room_by_id_or_alias(&alias, &[]).await
        };
        let room = joined.map_err(|err| from_sdk(&err))?;
        Ok(room.room_id().to_string())
    }

    /// Lit les `limit` derniers messages d'une salle, par ordre chronologique croissant
    /// (`src/matrix/client.sdd`). `limit` doit être compris entre 1 et 100.
    ///
    /// # Errors
    ///
    /// `MatrixError::Config` si `limit` est hors bornes, `MatrixError::InvalidId` si `room_id` n'est
    /// pas un identifiant de salle `!x:y`, `MatrixError::InvitePending` si la salle est connue du
    /// client à l'état invité (issue #130), `MatrixError::RoomUnavailable` ou `MatrixError::Sdk` /
    /// `MatrixError::Network` pour les échecs de lecture.
    pub async fn recent_messages(
        &self,
        room_id: &str,
        limit: u16,
    ) -> Result<Vec<MatrixMessage>, MatrixError> {
        if !(1..=100).contains(&limit) {
            return Err(MatrixError::Config(format!(
                "limit doit être compris entre 1 et 100 (reçu {limit})"
            )));
        }
        let room_id = parse_room_id(room_id)?;
        let room = self
            .inner
            .client
            .get_room(&room_id)
            .ok_or_else(|| MatrixError::RoomUnavailable(room_id.to_string()))?;
        // Amendement 2026-12-14 (issue #130) : une salle connue à l'état invité rend
        // `InvitePending` sans aucune requête ; `recent_messages` ne rejoint jamais une salle.
        if room.state() == RoomState::Invited {
            return Err(MatrixError::InvitePending(room_id.to_string()));
        }
        let mut options = MessagesOptions::backward();
        options.limit = UInt::from(limit);
        let page = room.messages(options).await.map_err(|err| from_sdk(&err))?;
        // Pagination en arrière : le plus récent d'abord, d'où l'inversion pour l'ordre croissant.
        Ok(page
            .chunk
            .iter()
            .rev()
            .filter_map(|event| text_message(room_id.as_str(), event))
            .collect())
    }

    /// Abonne la persistance des rotations, restaure la session, puis lance la tâche de fond.
    /// L'abonnement précède la restauration pour ne pas manquer un `TokensRefreshed` émis pendant
    /// celle-ci ; la tâche n'écrit qu'une fois la restauration réussie. Le canal des clés en
    /// double est également souscrit **avant** la restauration (amendement 2026-12-14, issue
    /// #131) : un signal émis pendant celle-ci ne doit pas être manqué.
    async fn start(
        client: matrix_sdk::Client,
        store: SeaOrmCryptoStore,
        config: MatrixConfig,
        stored: StoredSession,
    ) -> Result<Self, MatrixError> {
        let changes = client.subscribe_to_session_changes();
        let keys_conflict = Arc::new(AtomicBool::new(false));
        let duplicate_keys = client.subscribe_to_duplicate_key_upload_errors();
        let signal_task = spawn_duplicate_key_watch(duplicate_keys, Arc::clone(&keys_conflict));
        client
            .restore_session(to_auth_session(stored))
            .await
            .map_err(|err| from_sdk(&err))?;
        let tasks = vec![
            spawn_session_persistence(client.clone(), store.clone(), changes),
            signal_task,
        ];
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                store,
                config,
                tasks,
                sync_started: AtomicBool::new(false),
                keys_conflict,
            }),
        })
    }
}

/// Ouvre le store du compte et construit le `Client` (sans requête réseau : `homeserver_url` seul).
async fn build_client(
    db: DatabaseConnection,
    config: &MatrixConfig,
) -> Result<(SeaOrmCryptoStore, matrix_sdk::Client), MatrixError> {
    let ca_roots = config.ca_cert.as_deref().map(sdk_ca_certificates).transpose()?;
    let store = SeaOrmCryptoStore::open(db, &config.account_key, &config.store_passphrase)
        .await
        .map_err(|err| match err {
            // Amendement 2026-12-14 (issue #131, `matrix#DEC-6`) : la passphrase ne déchiffre
            // pas le cipher existant — le nommer (`StorePassphrase`), pas une erreur de store
            // générique ; les autres erreurs du store restent `Store`.
            StoreError::Cipher(_) => MatrixError::StorePassphrase,
            other => MatrixError::Store(other),
        })?;
    let lock = CrossProcessLockConfig::multi_process(config.holder_name.clone());
    // Provider TLS : `matrix-sdk` 0.19 est construit sans provider `rustls` (`default-features = false`)
    // et `reqwest` 0.13 panique à la construction du client HTTP si aucun n'est posé. L'appel est
    // idempotent et n'échoue jamais (`src/matrix/tls.sdd`, DSD `matrix` `DEC-4`).
    crate::matrix::tls::install_crypto_provider();
    // `handle_refresh_tokens` : sans lui `matrix-sdk` ne rafraîchit jamais le jeton d'accès (300 s chez
    // MAS) et la session meurt à la première expiration (`src/matrix/client.sdd`, « Rafraîchissement automatique »).
    let mut builder = matrix_sdk::Client::builder()
        .homeserver_url(&config.homeserver_url)
        .store_config(store.store_config(lock))
        .handle_refresh_tokens();
    if let Some(roots) = ca_roots {
        builder = builder.add_root_certificates(roots);
    }
    let client = builder
        .build()
        .await
        .map_err(|err| MatrixError::Sdk(err.to_string()))?;
    Ok((store, client))
}

/// Identifiant de salle `!x:y`. Un alias (`#x:y`) ou une forme invalide est `InvalidId`. La règle
/// est partagée avec `config::validate_room_id` (issue #132, 2026-12-12) : `!` seul est refusé —
/// le parseur `ruma` l'accepterait, le refus explicite vit dans la règle commune.
fn parse_room_id(room_id: &str) -> Result<OwnedRoomId, MatrixError> {
    validate_room_id(room_id)?;
    RoomId::parse(room_id).map_err(|_| MatrixError::InvalidId(room_id.to_owned()))
}

/// Relation validée : identifiants d'événement convertis, aucune requête réseau implicite
/// (`src/matrix/client.sdd`, issue #87).
enum ParsedRelation {
    Thread {
        root: OwnedEventId,
        latest: Option<OwnedEventId>,
    },
    Reply {
        to: OwnedEventId,
    },
}

/// Identifiant d'événement `$…`. Toute forme invalide est `InvalidId`.
fn parse_event_id(id: &str) -> Result<OwnedEventId, MatrixError> {
    EventId::parse(id).map_err(|_| MatrixError::InvalidId(id.to_owned()))
}

/// Valide les identifiants d'une `MessageRelation` avant toute requête (`src/matrix/client.sdd`).
fn parse_relation(relation: &MessageRelation) -> Result<ParsedRelation, MatrixError> {
    match relation {
        MessageRelation::Thread { root, latest } => Ok(ParsedRelation::Thread {
            root: parse_event_id(root)?,
            latest: latest.as_deref().map(parse_event_id).transpose()?,
        }),
        MessageRelation::Reply { to } => Ok(ParsedRelation::Reply {
            to: parse_event_id(to)?,
        }),
    }
}

/// Règle commune des récupérations d'événement visé (`src/matrix/client.sdd`) : retryable conservée
/// pour le retry du step, sinon `EventNotFound` de l'identifiant visé. Factorisée à la tâche J
/// (le troisième appelant que le `[?]` de la tâche G attendait pour factoriser) : `Reply`
/// (`from_fetch_error`), `edit` (`from_edit_error`) et la vérification de la racine de fil.
fn fetch_failure(err: &matrix_sdk::Error, event_id: &str) -> MatrixError {
    let translated = from_sdk(err);
    if translated.retryable() {
        translated
    } else {
        MatrixError::EventNotFound(event_id.to_owned())
    }
}

/// Traduit une erreur de récupération de l'événement visé par une réponse
/// (`src/matrix/client.sdd`, `matrix#DEC-3`) : retryable conservée pour le retry du step, sinon
/// `EventNotFound` de l'identifiant visé ; `Deserialization` et `StateEvent` sont des erreurs `Sdk`.
fn from_fetch_error(err: ReplyError, event_id: &str) -> MatrixError {
    match err {
        ReplyError::Fetch(inner) => fetch_failure(&inner, event_id),
        ReplyError::Deserialization | ReplyError::StateEvent => MatrixError::Sdk(err.to_string()),
    }
}

/// Traduit une erreur d'édition (`src/matrix/client.sdd`, tâche G, `matrix#FR-10`) : `NotAuthor` →
/// `NotAuthor` de l'identifiant visé ; `Fetch` par la même règle que `from_fetch_error` (retryable
/// conservée pour le retry du step, sinon `EventNotFound`) ; `StateEvent`, `IncompatibleEditType`
/// et `Deserialize` sont des erreurs `Sdk`.
fn from_edit_error(err: EditError, event_id: &str) -> MatrixError {
    match err {
        EditError::Fetch(inner) => fetch_failure(&inner, event_id),
        EditError::NotAuthor => MatrixError::NotAuthor(event_id.to_owned()),
        EditError::StateEvent | EditError::IncompatibleEditType { .. } | EditError::Deserialize(_) => {
            MatrixError::Sdk(err.to_string())
        }
    }
}

/// Message texte, notice ou emote d'un événement de l'historique (`src/matrix/client.sdd`). Rend
/// `None` pour les autres types, et pour les événements indéchiffrables (journalisés sans contenu).
fn text_message(room_id: &str, event: &TimelineEvent) -> Option<MatrixMessage> {
    if event.kind.is_utd() {
        let event_id = event
            .event_id()
            .map_or_else(|| "inconnu".to_owned(), ToString::to_string);
        tracing::warn!(room_id, event_id, "événement indéchiffrable omis de l'historique");
        return None;
    }
    let Ok(any) = event.raw().deserialize() else {
        return None;
    };
    let AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
        SyncMessageLikeEvent::Original(original),
    )) = any
    else {
        return None;
    };
    let (msgtype, body, formatted) = match &original.content.msgtype {
        MessageType::Text(text) => ("m.text", text.body.as_str(), text.formatted.as_ref()),
        MessageType::Notice(notice) => ("m.notice", notice.body.as_str(), notice.formatted.as_ref()),
        MessageType::Emote(emote) => ("m.emote", emote.body.as_str(), emote.formatted.as_ref()),
        _ => return None,
    };
    // La relation est extraite par la même fonction pure que la remise en direct (`sync.rs`).
    let (thread_root, in_reply_to) = sync::relation_ids(&original.content);
    Some(sync::to_message(MessageParts {
        room_id,
        event_id: original.event_id.as_str(),
        sender: original.sender.as_str(),
        msgtype,
        body,
        formatted_body: formatted.map(|f| f.body.as_str()),
        timestamp_ms: u64::from(original.origin_server_ts.0),
        encrypted: event.encryption_info().is_some(),
        // Lecture des relations dans l'historique : la même fonction pure que la remise en direct
        // (`src/matrix/client.sdd`, amendement 2026-11-16, `matrix#DEC-3`).
        thread_root: thread_root.as_deref(),
        in_reply_to: in_reply_to.as_deref(),
    }))
}

/// Forme persistée → session d'authentification `matrix-sdk`, dans la variante correspondante.
fn to_auth_session(stored: StoredSession) -> AuthSession {
    match stored {
        StoredSession::Matrix(session) => AuthSession::Matrix(session),
        StoredSession::OAuth { client_id, user } => AuthSession::OAuth(Box::new(OAuthSession {
            client_id: ClientId::new(client_id),
            user,
        })),
    }
}

/// Clé de la valeur personnalisée qui porte l'identifiant de client OAuth (`src/matrix/client.sdd`).
pub(crate) const OAUTH_CLIENT_KEY: &str = "miryad.matrix.oauth_client";

/// Session OAuth persistable depuis les jetons du device code (`src/matrix/client.sdd`). Rend
/// `InvalidId` si `user_id` est mal formé, comme `import_session`.
fn oauth_session(tokens: DeviceCodeTokens) -> Result<StoredSession, MatrixError> {
    let user_id =
        UserId::parse(&tokens.user_id).map_err(|_| MatrixError::InvalidId(tokens.user_id.clone()))?;
    Ok(StoredSession::OAuth {
        client_id: tokens.client_id,
        user: UserSession {
            meta: SessionMeta {
                user_id,
                device_id: OwnedDeviceId::from(tokens.device_id),
            },
            tokens: SessionTokens {
                access_token: tokens.access_token,
                refresh_token: tokens.refresh_token,
            },
        },
    })
}

/// Valeur persistée de l'identifiant de client : ses octets UTF-8 (`src/matrix/client.sdd`).
fn encode_client_id(client_id: &str) -> Vec<u8> {
    client_id.as_bytes().to_vec()
}

/// Décode la valeur persistée de l'identifiant de client. Des octets non UTF-8 sont
/// `StoreError::Corrupt`, sans contenu affiché (`src/matrix/client.sdd`).
fn decode_client_id(bytes: &[u8]) -> Result<String, MatrixError> {
    std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| {
        MatrixError::Store(StoreError::Corrupt(
            "identifiant de client OAuth non UTF-8".into(),
        ))
    })
}

/// Lit l'identifiant de client enregistré dans le store, `None` s'il n'y en a pas
/// (`src/matrix/client.sdd`).
async fn load_client_id(store: &SeaOrmCryptoStore) -> Result<Option<String>, MatrixError> {
    let Some(bytes) = CryptoStore::get_custom_value(store, OAUTH_CLIENT_KEY).await? else {
        return Ok(None);
    };
    decode_client_id(&bytes).map(Some)
}

/// Client HTTP du device code : aucune redirection suivie (`src/matrix/device_code.sdd`, `Must not`)
/// et délai global borné.
/// `ca_cert` ajouté aux racines de confiance (`src/matrix/client.sdd`, « CA interne »), sans
/// remplacer les racines publiques.
fn device_code_http_client(ca_cert: Option<&str>) -> Result<reqwest::Client, MatrixError> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(DEVICE_CODE_HTTP_TIMEOUT);
    if let Some(ca_pem) = ca_cert {
        builder = builder.add_root_certificate(device_code_ca_certificate(ca_pem)?);
    }
    builder.build().map_err(|err| MatrixError::Network {
        message: format!("client HTTP du device code : {err}"),
        retryable: false,
    })
}

/// Certificat de `config.ca_cert` pour le client HTTP du device code (`reqwest` 0.12 de la crate).
/// Le PEM est validé d'abord ; `from_pem` ne fait que stocker le contenu (rustls le lit au `build`).
fn device_code_ca_certificate(ca_pem: &str) -> Result<reqwest::Certificate, MatrixError> {
    validate_ca_cert_pem(ca_pem)?;
    reqwest::Certificate::from_pem(ca_pem.as_bytes())
        .map_err(|_| MatrixError::Config("ca_cert: invalid PEM certificate".into()))
}

/// Certificats de `config.ca_cert` pour `matrix-sdk` : le `reqwest` 0.13 ré-exporté par `matrix_sdk`,
/// distinct de celui de la crate (`src/matrix/client.sdd`).
fn sdk_ca_certificates(ca_pem: &str) -> Result<Vec<matrix_sdk::reqwest::Certificate>, MatrixError> {
    validate_ca_cert_pem(ca_pem)?;
    let certs = matrix_sdk::reqwest::Certificate::from_pem_bundle(ca_pem.as_bytes())
        .map_err(|_| MatrixError::Config("ca_cert: invalid PEM certificate".into()))?;
    if certs.is_empty() {
        return Err(MatrixError::Config("ca_cert: no PEM certificate found".into()));
    }
    Ok(certs)
}

/// Réécrit la session courante du client dans le store (`src/matrix/client.sdd`). Une erreur est
/// journalisée sans jeton, jamais remontée.
async fn persist_current_session(client: &matrix_sdk::Client, store: &SeaOrmCryptoStore) {
    let Some(current) = client.session() else {
        tracing::warn!("aucune session à persister après rotation des jetons");
        return;
    };
    let stored = match current {
        AuthSession::Matrix(session) => StoredSession::Matrix(session),
        AuthSession::OAuth(session) => StoredSession::from(session.as_ref()),
        // `AuthSession` est `#[non_exhaustive]` : une variante future n'est pas persistée à l'aveugle.
        _ => {
            tracing::warn!("variante de session Matrix inconnue : rien à persister");
            return;
        }
    };
    if let Err(err) = session::save(store, &stored).await {
        tracing::error!(error = %err, "échec de la sauvegarde de la session Matrix rafraîchie");
    }
}

/// Tâche du signal de clés en double (`src/matrix/client.sdd`, amendement 2026-12-14, issue
/// #131) : mémorise le signal dans `keys_conflict` — drapeau verrouillé lu par `run_sync`
/// (`src/matrix/sync.sdd`) — et le journalise (code `MRD-MATRIX-014`, sans clé). Le canal est
/// souscrit avant la restauration (`start`) : un signal émis pendant celle-ci est conservé par
/// le canal, jamais manqué. Le `matrix-sdk` n'émet qu'un signal par client ; la tâche s'arrête
/// après le premier.
fn spawn_duplicate_key_watch(
    mut keys: tokio::sync::broadcast::Receiver<
        Option<matrix_sdk::encryption::DuplicateOneTimeKeyErrorMessage>,
    >,
    keys_conflict: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Tout signal — message parsé (`Ok(Some(..))`), message illisible (`Ok(None)`) ou reçu
        // après un retard — dit qu'une clé à usage unique déjà publiée a été refusée par le
        // serveur ; le drapeau est verrouillé.
        if matches!(keys.recv().await, Ok(_) | Err(RecvError::Lagged(_))) {
            keys_conflict.store(true, Ordering::SeqCst);
            tracing::error!(
                "MRD-MATRIX-014: le serveur détient des clés à usage unique que ce store ne connaît pas : reset_store puis connexion avec un appareil neuf"
            );
        }
    })
}

/// Tâche de persistance des rotations (`src/matrix/client.sdd`). Sur `UnknownToken`, elle
/// journalise le code `MRD-MATRIX-011` sans rien écrire : tant qu'une session est enregistrée,
/// aucun chemin n'émet `MRD-MATRIX-002` (amendement 2026-12-14, issue #130).
fn spawn_session_persistence(
    client: matrix_sdk::Client,
    store: SeaOrmCryptoStore,
    mut changes: tokio::sync::broadcast::Receiver<SessionChange>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match changes.recv().await {
                Ok(SessionChange::TokensRefreshed) | Err(RecvError::Lagged(_)) => {
                    persist_current_session(&client, &store).await;
                }
                Ok(SessionChange::UnknownToken(_)) => {
                    tracing::error!(
                        "MRD-MATRIX-011: session Matrix refusée par le serveur (jeton inconnu) : reconnexion nécessaire"
                    );
                }
                Err(RecvError::Closed) => break,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{
        MatrixClient, MessageKind, MessageRelation, OAUTH_CLIENT_KEY, SessionImport, apply_thread,
        build_client, build_content, decode_client_id, device_code_ca_certificate, device_code_http_client,
        encode_client_id, from_edit_error, from_fetch_error, load_client_id, oauth_session, parse_room_id,
        sdk_ca_certificates, spawn_duplicate_key_watch, text_message,
    };
    use crate::matrix::config::{MatrixConfig, TEST_CA_PEM};
    use crate::matrix::device_code::DeviceCodeTokens;
    use crate::matrix::error::MatrixError;
    use crate::matrix::session::{self, StoredSession};
    use crate::matrix::store::{SeaOrmCryptoStore, StoreError};
    use matrix_sdk::RoomState;
    use matrix_sdk::SessionMeta;
    use matrix_sdk::SessionTokens;
    use matrix_sdk::authentication::matrix::MatrixSession;
    use matrix_sdk::config::{SyncSettings, SyncToken};
    use matrix_sdk::deserialized_responses::TimelineEvent;
    use matrix_sdk::ruma::EventId;
    use matrix_sdk::ruma::OwnedDeviceId;
    use matrix_sdk::ruma::RoomId;
    use matrix_sdk::ruma::UserId;
    use matrix_sdk::ruma::events::AnySyncTimelineEvent;
    use matrix_sdk::ruma::events::room::message::{MessageType, RoomMessageEventContent};
    use matrix_sdk::ruma::serde::Raw;
    use matrix_sdk_crypto::store::CryptoStore;
    use sea_orm::{ConnectOptions, Database, DatabaseConnection};
    use sea_orm_migration::MigratorTrait;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    struct StoreMigrator;

    impl MigratorTrait for StoreMigrator {
        fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
            crate::matrix::store::migrations()
        }
    }

    /// Base SQLite mémoire migrée. Une seule connexion : sinon chaque connexion du pool
    /// verrait sa propre base mémoire (même pattern que `session.rs`).
    async fn fresh_db() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts).await.expect("in-memory sqlite connects");
        StoreMigrator::up(&db, None)
            .await
            .expect("store migrations apply over an empty base");
        db
    }

    /// `(msgtype, body, formatted_body)` d'un contenu construit.
    fn parts(content: &RoomMessageEventContent) -> (String, String, Option<String>) {
        let formatted = match &content.msgtype {
            MessageType::Text(text) => text.formatted.as_ref().map(|f| f.body.clone()),
            MessageType::Notice(notice) => notice.formatted.as_ref().map(|f| f.body.clone()),
            _ => None,
        };
        (content.msgtype().to_owned(), content.body().to_owned(), formatted)
    }

    // Scenario: build_content produit texte brut ou HTML selon les entrées
    #[test]
    fn build_content_text_or_html() {
        assert_eq!(
            parts(&build_content("salut", None, MessageKind::Text)),
            ("m.text".into(), "salut".into(), None)
        );
        assert_eq!(
            parts(&build_content("salut", Some("<b>salut</b>"), MessageKind::Text)),
            ("m.text".into(), "salut".into(), Some("<b>salut</b>".into()))
        );
        assert_eq!(
            parts(&build_content("salut", None, MessageKind::Notice)),
            ("m.notice".into(), "salut".into(), None)
        );
        assert_eq!(
            parts(&build_content("salut", Some("<b>salut</b>"), MessageKind::Notice)),
            ("m.notice".into(), "salut".into(), Some("<b>salut</b>".into()))
        );
    }

    // Scenario: SessionImport masque ses jetons
    #[test]
    fn session_import_debug_hides_tokens() {
        let session = SessionImport {
            user_id: "@bot:x".into(),
            device_id: "DEVX".into(),
            access_token: "tok".into(),
            refresh_token: Some("ref".into()),
        };
        let shown = format!("{session:?}");
        assert!(!shown.contains("tok"), "jeton d'accès affiché : {shown}");
        assert!(
            !shown.contains("ref"),
            "jeton de rafraîchissement affiché : {shown}"
        );
    }

    // Scenario: connect sans session rend NotLoggedIn
    #[tokio::test]
    async fn connect_without_session_is_not_logged_in() {
        let db = fresh_db().await;
        let config = MatrixConfig::new("https://m.example", "passphrase-1", "pod-1");
        let Err(err) = MatrixClient::connect(db, config).await else {
            panic!("connect sans session doit échouer");
        };
        assert!(matches!(err, MatrixError::NotLoggedIn), "obtenu : {err}");
    }

    /// Client construit par `import_session` sur base mémoire. Aucun appel de `send`, `join_room` ou
    /// `recent_messages` n'a lieu avant les validations testées ici : elles rendent leur erreur sans
    /// toucher au réseau.
    async fn imported_client() -> MatrixClient {
        let db = fresh_db().await;
        let config = MatrixConfig::new("https://m.example", "passphrase-1", "pod-1");
        let session = SessionImport {
            user_id: "@bot:example.org".into(),
            device_id: "DEVICE1".into(),
            access_token: "tok".into(),
            refresh_token: None,
        };
        MatrixClient::import_session(db, config, session)
            .await
            .expect("import_session sur base mémoire")
    }

    // Scenario: un alias est refusé à l'envoi
    #[tokio::test]
    async fn send_refuses_room_alias() {
        let client = imported_client().await;
        let result = client
            .send("#salon:example.org", "salut", None, MessageKind::Text, None, None)
            .await;
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "obtenu : {result:?}"
        );
    }

    // Amendement 2026-12-12 (issue #132) : `parse_room_id` partage la règle de
    // `config::validate_room_id` — `!` seul est refusé (le parseur ruma l'accepterait, d'où le
    // refus explicite). Sondé directement : la fonction est pure, le test ne touche jamais au
    // réseau (invariante de `imported_client`).
    #[test]
    fn parse_room_id_refuses_lone_bang() {
        let result = parse_room_id("!");
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "`!` seul → InvalidId, obtenu : {result:?}"
        );
        assert!(
            parse_room_id("!abc:example.org").is_ok(),
            "un identifiant de salle `!local:domaine` reste accepté"
        );
        assert!(
            matches!(
                parse_room_id("#salon:example.org"),
                Err(MatrixError::InvalidId(_))
            ),
            "l'alias reste refusé"
        );
    }

    // Scenario: apply_thread pose une relation de fil avec repli (issue #87)
    #[test]
    fn apply_thread_poses_thread_relation_with_fallback() {
        let root = EventId::parse("$root").expect("racine de test valide");
        let latest = EventId::parse("$last").expect("dernier événement de test valide");
        let relates_to = |latest: Option<&EventId>| {
            let content = apply_thread(build_content("salut", None, MessageKind::Text), &root, latest);
            let json = serde_json::to_value(&content).expect("contenu sérialisable");
            json["m.relates_to"].clone()
        };
        assert_eq!(
            relates_to(None),
            serde_json::json!({
                "rel_type": "m.thread",
                "event_id": "$root",
                "is_falling_back": true,
                "m.in_reply_to": { "event_id": "$root" }
            }),
            "repli sans `latest` attendu sur la racine"
        );
        assert_eq!(
            relates_to(Some(&latest)),
            serde_json::json!({
                "rel_type": "m.thread",
                "event_id": "$root",
                "is_falling_back": true,
                "m.in_reply_to": { "event_id": "$last" }
            }),
            "repli sur `latest` attendu"
        );
    }

    // Scenario: un identifiant d'événement mal formé est refusé sans réseau (issue #87, tâche G
    // pour le volet `edit`).
    #[tokio::test]
    async fn send_refuses_malformed_event_relation() {
        let client = imported_client().await;
        let cases = [
            MessageRelation::Thread {
                root: "pas-un-id".into(),
                latest: None,
            },
            MessageRelation::Reply { to: String::new() },
            MessageRelation::Thread {
                root: "$ok".into(),
                latest: Some("x".into()),
            },
        ];
        for relation in &cases {
            let result = client
                .send(
                    "!salon:example.org",
                    "salut",
                    None,
                    MessageKind::Text,
                    Some(relation),
                    None,
                )
                .await;
            assert!(
                matches!(result, Err(MatrixError::InvalidId(_))),
                "relation {relation:?} : obtenu {result:?}"
            );
        }
        let result = client
            .edit(
                "!salon:example.org",
                "pas-un-id",
                "korrigé",
                None,
                MessageKind::Text,
                None,
            )
            .await;
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "edit avec event_id mal formé : obtenu {result:?}"
        );
    }

    // Must « edit » (issue #87, `matrix#FR-10`) : mêmes validations d'identifiants (`room_id`,
    // `event_id`) que `send`, avant toute requête réseau.
    #[tokio::test]
    async fn edit_refuses_room_alias() {
        let client = imported_client().await;
        let result = client
            .edit(
                "#salon:example.org",
                "$vise:example.org",
                "korrigé",
                None,
                MessageKind::Text,
                None,
            )
            .await;
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "obtenu : {result:?}"
        );
    }

    // Garde hors scénario (@MessageRelation, `Must` client.sdd) : `Debug`, `Clone`, `PartialEq`, `Eq`
    // — les deux formes sont discernables et comparables.
    #[test]
    fn message_relation_derives_identity() {
        let thread = MessageRelation::Thread {
            root: "$r:example.org".into(),
            latest: Some("$l:example.org".into()),
        };
        assert_eq!(thread, thread.clone());
        assert_ne!(
            thread,
            MessageRelation::Reply {
                to: "$r:example.org".into()
            }
        );
        assert!(format!("{thread:?}").contains("Thread"), "Debug : {thread:?}");
    }

    // Must « Reply » (issue #87, `matrix#DEC-3`) : traduction de la récupération de l'événement visé
    // — retryable conservée, sinon `EventNotFound` de l'identifiant visé ; `Deserialization` et
    // `StateEvent` sont des erreurs `Sdk`. Sans réseau : erreurs construites à la main.
    #[test]
    fn from_fetch_error_maps_event_lookup_failures() {
        use matrix_sdk::room::reply::ReplyError;
        use ruma::api::EndpointError;
        use ruma::api::error::FromHttpResponseError;
        let sdk_http = |status: u16, body: &str| -> matrix_sdk::Error {
            let response = ruma::exports::http::Response::builder()
                .status(status)
                .body(body.as_bytes())
                .expect("réponse de test valide");
            matrix_sdk::Error::Http(Box::new(matrix_sdk::HttpError::Api(Box::new(
                FromHttpResponseError::Server(matrix_sdk::RumaApiError::from_http_response(response)),
            ))))
        };
        let target = "$vise:example.org";
        let err = from_fetch_error(
            ReplyError::Fetch(Box::new(sdk_http(
                404,
                r#"{"errcode":"M_NOT_FOUND","error":"Not found"}"#,
            ))),
            target,
        );
        assert!(
            matches!(err, MatrixError::EventNotFound(ref id) if id.as_str() == target),
            "404 → EventNotFound de l'identifiant visé attendu, obtenu : {err}"
        );
        let err = from_fetch_error(
            ReplyError::Fetch(Box::new(sdk_http(
                429,
                r#"{"errcode":"M_LIMIT_EXCEEDED","error":"Too many requests"}"#,
            ))),
            target,
        );
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "429 retryable conservée attendue, obtenu : {err}"
        );
        for err_in in [ReplyError::Deserialization, ReplyError::StateEvent] {
            let shown = err_in.to_string();
            let err = from_fetch_error(err_in, target);
            assert!(
                matches!(err, MatrixError::Sdk(_)),
                "variante {shown} : Sdk attendu, obtenu : {err}"
            );
        }
    }

    // Must « edit » (issue #87, tâche G, `matrix#FR-10`) : traduction — `NotAuthor` → `NotAuthor` de
    // l'identifiant visé ; `Fetch` comme la réponse (`from_fetch_error` : retryable conservée, sinon
    // `EventNotFound`) ; `StateEvent`, `IncompatibleEditType` et `Deserialize` → `Sdk`. Sans réseau :
    // erreurs `EditError` construites à la main.
    #[test]
    fn from_edit_error_maps_edit_failures() {
        use matrix_sdk::room::edit::EditError;
        use ruma::api::EndpointError;
        use ruma::api::error::FromHttpResponseError;
        let sdk_http = |status: u16, body: &str| -> matrix_sdk::Error {
            let response = ruma::exports::http::Response::builder()
                .status(status)
                .body(body.as_bytes())
                .expect("réponse de test valide");
            matrix_sdk::Error::Http(Box::new(matrix_sdk::HttpError::Api(Box::new(
                FromHttpResponseError::Server(matrix_sdk::RumaApiError::from_http_response(response)),
            ))))
        };
        let target = "$vise:example.org";
        let err = from_edit_error(
            EditError::Fetch(Box::new(sdk_http(
                404,
                r#"{"errcode":"M_NOT_FOUND","error":"Not found"}"#,
            ))),
            target,
        );
        assert!(
            matches!(err, MatrixError::EventNotFound(ref id) if id.as_str() == target),
            "404 → EventNotFound de l'identifiant visé attendu, obtenu : {err}"
        );
        let err = from_edit_error(
            EditError::Fetch(Box::new(sdk_http(
                429,
                r#"{"errcode":"M_LIMIT_EXCEEDED","error":"Too many requests"}"#,
            ))),
            target,
        );
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "429 retryable conservée attendue, obtenu : {err}"
        );
        let err = from_edit_error(EditError::NotAuthor, target);
        assert!(
            matches!(err, MatrixError::NotAuthor(ref id) if id.as_str() == target),
            "NotAuthor → NotAuthor de l'identifiant visé attendu, obtenu : {err}"
        );
        let deserialize =
            serde_json::from_str::<serde_json::Value>("{ pas du json").expect_err("JSON invalide de test");
        for err_in in [
            EditError::StateEvent,
            EditError::IncompatibleEditType {
                target: "m.text".to_owned(),
                new_content: "room message",
            },
            EditError::Deserialize(deserialize),
        ] {
            let shown = err_in.to_string();
            let err = from_edit_error(err_in, target);
            assert!(
                matches!(err, MatrixError::Sdk(_)),
                "variante {shown} : Sdk attendu, obtenu : {err}"
            );
        }
    }

    // Scenario: limit hors bornes est refusée
    #[tokio::test]
    async fn recent_messages_refuses_limit_out_of_bounds() {
        let client = imported_client().await;
        for limit in [0_u16, 101] {
            let result = client.recent_messages("!salon:example.org", limit).await;
            assert!(
                matches!(result, Err(MatrixError::Config(_))),
                "limit {limit} : obtenu {result:?}"
            );
        }
    }

    /// `TimelineEvent` texte construit hors réseau (`TimelineEvent::from_plaintext`) : même chemin
    /// serde que la relecture de `Room::messages`, sans homeserver (tâche H, issue #87).
    fn history_event(body: &str, relates_to: Option<serde_json::Value>) -> TimelineEvent {
        let mut content = serde_json::json!({ "msgtype": "m.text", "body": body });
        if let Some(rel) = relates_to {
            content["m.relates_to"] = rel;
        }
        let raw = serde_json::json!({
            "type": "m.room.message",
            "sender": "@alice:example.org",
            "event_id": "$evt:example.org",
            "origin_server_ts": 1_700_000_000_000_u64,
            "content": content,
        });
        let raw = Raw::<AnySyncTimelineEvent>::from_json_string(raw.to_string())
            .expect("événement d'historique de test valide");
        TimelineEvent::from_plaintext(raw)
    }

    // Must « recent_messages » (amendement 2026-11-16, `matrix#DEC-3`) : la relation d'un message
    // d'historique est extraite comme la remise en direct (sync::relation_ids) — message de fil avec
    // repli : racine ET événement du repli rapportés.
    #[test]
    fn history_thread_message_carries_root_and_fallback() {
        let event = history_event(
            "dans le fil",
            Some(serde_json::json!({
                "rel_type": "m.thread",
                "event_id": "$root:example.org",
                "is_falling_back": true,
                "m.in_reply_to": { "event_id": "$prev:example.org" },
            })),
        );
        let message = text_message("!salon:example.org", &event).expect("message texte de l'historique");
        assert_eq!(
            message.thread_root.as_deref(),
            Some("$root:example.org"),
            "racine du fil attendue : {message:?}"
        );
        assert_eq!(
            message.in_reply_to.as_deref(),
            Some("$prev:example.org"),
            "repli du fil attendu : {message:?}"
        );
    }

    // Must « recent_messages » (amendement 2026-11-16, `matrix#DEC-3`) : réponse simple lue dans
    // l'historique — `in_reply_to` seul, comme en direct.
    #[test]
    fn history_reply_message_carries_reply_only() {
        let event = history_event(
            "réponse",
            Some(serde_json::json!({ "m.in_reply_to": { "event_id": "$vise:example.org" } })),
        );
        let message = text_message("!salon:example.org", &event).expect("message texte de l'historique");
        assert_eq!(message.thread_root, None, "pas de fil attendu : {message:?}");
        assert_eq!(
            message.in_reply_to.as_deref(),
            Some("$vise:example.org"),
            "réponse attendue : {message:?}"
        );
    }

    // Must « recent_messages » (amendement 2026-11-16, `matrix#DEC-3`) : message à plat lu dans
    // l'historique — aucune relation rapportée.
    #[test]
    fn history_flat_message_carries_no_relation() {
        let event = history_event("à plat", None);
        let message = text_message("!salon:example.org", &event).expect("message texte de l'historique");
        assert_eq!(message.thread_root, None, "aucune racine attendue : {message:?}");
        assert_eq!(message.in_reply_to, None, "aucune réponse attendue : {message:?}");
    }

    #[tokio::test]
    async fn join_room_refuses_malformed_id() {
        let client = imported_client().await;
        let result = client.join_room("salon sans forme").await;
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "obtenu : {result:?}"
        );
    }

    // ---------------------------------------------------------------------------
    // Tâche J (arbitré le 2026-11-22, `matrix#OI-7` (b)) : `send` avec `Thread`
    // vérifie la racine avant l'envoi. Le cas sans homeserver ci-dessous repose
    // sur un faux serveur HTTP local : aucune requête sortante.
    // ---------------------------------------------------------------------------

    /// Réglages du faux homeserver au-delà de son défaut (jonction acceptée, lecture
    /// d'événement 404) — amendement 2026-12-14 (issue #130).
    #[derive(Clone, Copy, Default)]
    struct FakeHomeserverBehavior {
        /// `/sync` rapporte une invitation pour la salle ; défaut : sync vide.
        invite: bool,
        /// `/join/...` répond 401 `M_UNKNOWN_TOKEN` ; défaut : jonction acceptée.
        refuse_join: bool,
    }

    /// Salle servie par le faux homeserver, avec le réglage qui lui est appliqué.
    struct FakeRoom {
        id: String,
        user_id: String,
        server: String,
        behavior: FakeHomeserverBehavior,
    }

    /// Faux homeserver minimal (tâche J, `src/matrix/client.sdd`) : enregistre la ligne de
    /// requête de chaque appel et répond selon le chemin — **toute** lecture d'événement rend
    /// 404 `M_NOT_FOUND`, la jonction, les versions et l'envoi rendent 200. Si la racine du
    /// fil n'est pas vérifiée avant l'envoi, l'envoi aboutit et le test échoue. L'amendement
    /// 2026-12-14 (issue #130) ajoute deux comportements : `/sync` rapporte une invitation
    /// (`behavior.invite`) et `/join/...` refuse la session (`behavior.refuse_join`).
    struct FakeHomeserver {
        base_url: String,
        room_id: String,
        user_id: String,
        requests: Arc<Mutex<Vec<String>>>,
        accept: tokio::task::JoinHandle<()>,
    }

    impl FakeHomeserver {
        async fn start() -> Self {
            Self::start_with(FakeHomeserverBehavior::default()).await
        }

        async fn start_with(behavior: FakeHomeserverBehavior) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("faux homeserver se lie sur un port local libre");
            let addr = listener.local_addr().expect("adresse locale du faux serveur");
            let server_name = addr.to_string();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&requests);
            let room = Arc::new(FakeRoom {
                id: format!("!salon:{server_name}"),
                user_id: format!("@bot:{server_name}"),
                server: server_name,
                behavior,
            });
            let room_id = room.id.clone();
            let user_id = room.user_id.clone();
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let sink = Arc::clone(&sink);
                    let room = Arc::clone(&room);
                    tokio::spawn(async move {
                        if let Err(err) = serve_fake_request(stream, sink, room).await {
                            tracing::debug!(error = %err, "faux homeserver : requête abandonnée");
                        }
                    });
                }
            });
            Self {
                base_url: format!("http://{addr}"),
                room_id,
                user_id,
                requests,
                accept,
            }
        }

        /// Lignes de requête reçues, dans l'ordre.
        fn requests(&self) -> Vec<String> {
            self.requests.lock().expect("verrou du faux serveur").clone()
        }
    }

    impl Drop for FakeHomeserver {
        fn drop(&mut self) {
            self.accept.abort();
        }
    }

    /// Sert une requête HTTP/1.1 puis ferme la connexion : lit les en-têtes, draine le corps,
    /// enregistre la ligne de requête, répond selon [`fake_response`].
    async fn serve_fake_request(
        mut stream: tokio::net::TcpStream,
        sink: Arc<Mutex<Vec<String>>>,
        room: Arc<FakeRoom>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut pending: Vec<u8> = Vec::new();
        let head_end = loop {
            let mut chunk = [0_u8; 1024];
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Ok(());
            }
            pending.extend_from_slice(&chunk[..read]);
            if let Some(end) = pending.windows(4).position(|window| window == b"\r\n\r\n") {
                break end;
            }
        };
        let head = String::from_utf8_lossy(&pending[..head_end]).into_owned();
        let first_line = head.lines().next().unwrap_or_default().to_owned();
        let content_length = head
            .lines()
            .skip(1)
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if !name.trim().eq_ignore_ascii_case("content-length") {
                    return None;
                }
                value.trim().parse::<usize>().ok()
            })
            .unwrap_or(0);
        let already = pending.len().saturating_sub(head_end + 4);
        let missing = content_length.saturating_sub(already);
        if missing > 0 {
            let mut body = vec![0_u8; missing];
            stream.read_exact(&mut body).await?;
        }
        sink.lock()
            .expect("verrou du faux serveur")
            .push(first_line.clone());
        let (status, reason, body) = fake_response(&first_line, &room);
        let message = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(message.as_bytes()).await?;
        stream.shutdown().await?;
        Ok(())
    }

    /// Routage du faux serveur : la lecture d'un événement (`/event/`) est **toujours** un 404
    /// `M_NOT_FOUND` (événement inconnu du serveur) ; la jonction et l'envoi réussissent ; les
    /// données de compte et l'état de chiffrement sont absents (404 = non défini, salle non
    /// chiffrée) ; tout le reste répond une coquille vide 200. Amendement 2026-12-14 (issue
    /// #130) : `/sync` rapporte une invitation (`behavior.invite`) et `/join/...` refuse la
    /// session avec 401 `M_UNKNOWN_TOKEN` (`behavior.refuse_join`).
    fn fake_response(first_line: &str, room: &FakeRoom) -> (u16, &'static str, String) {
        let path = first_line.split_whitespace().nth(1).unwrap_or_default();
        let not_found = || {
            (
                404_u16,
                "Not Found",
                r#"{"errcode":"M_NOT_FOUND","error":"not found"}"#.to_owned(),
            )
        };
        if path.contains("/versions") {
            (200, "OK", r#"{"versions":["v1.11"]}"#.to_owned())
        } else if path.contains("/sync") {
            (200, "OK", sync_body(room))
        } else if path.contains("/event/") || path.contains("/state/") || path.contains("/account_data/") {
            // Tout événement absent est 404 `M_NOT_FOUND` — dont la lecture de la racine de fil,
            // point d'honneur du test : la racine est inconnue du faux serveur.
            not_found()
        } else if path.contains("/join") {
            if room.behavior.refuse_join {
                (
                    401,
                    "Unauthorized",
                    r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Expired access token"}"#.to_owned(),
                )
            } else {
                (200, "OK", format!(r#"{{"room_id":"{}"}}"#, room.id))
            }
        } else if path.contains("/send/") {
            (200, "OK", r#"{"event_id":"$envoye:localhost"}"#.to_owned())
        } else if path.contains("/keys/upload") {
            // E2EE du SDK après un sync : un 5xx ici serait retenté pendant des minutes.
            (
                200,
                "OK",
                r#"{"one_time_key_counts":{"signed_curve25519":50}}"#.to_owned(),
            )
        } else if path.contains("/keys/query") {
            (200, "OK", "{}".to_owned())
        } else {
            (501, "Not Implemented", r#"{"errcode":"M_UNKNOWN","error":"faux serveur — requête non routée par le test : la consigner ici"}"#.to_owned())
        }
    }

    /// Corps `/sync` (amendement 2026-12-14, issue #130) : quand `behavior.invite`, une
    /// invitation pour la salle — état stripped avec la création de salle et un événement
    /// membre `invite` visant le bot, même forme que le test amont
    /// `deserialize_response_invite` de ruma-client-api — ; sinon un sync vide.
    fn sync_body(room: &FakeRoom) -> String {
        if !room.behavior.invite {
            return r#"{"next_batch":"s0"}"#.to_owned();
        }
        let inviter = format!("@alice:{}", room.server);
        serde_json::json!({
            "next_batch": "s72593_4021301_78100_365816162",
            "rooms": {
                "invite": {
                    (room.id.as_str()): {
                        "invite_state": {
                            "events": [
                                {
                                    "type": "m.room.create",
                                    "state_key": "",
                                    "sender": inviter.as_str(),
                                    "content": { "room_version": "11" },
                                    "event_id": format!("$create:{}", room.server),
                                    "origin_server_ts": 1_700_000_000_000_u64,
                                },
                                {
                                    "type": "m.room.member",
                                    "state_key": room.user_id.as_str(),
                                    "sender": inviter.as_str(),
                                    "content": { "membership": "invite" },
                                    "event_id": format!("$invite:{}", room.server),
                                    "origin_server_ts": 1_700_000_000_001_u64,
                                },
                            ],
                        },
                    },
                },
            },
        })
        .to_string()
    }

    // Scenario: un fil vers une racine inconnue échoue vite — volet unitaire sans réseau (tâche J,
    // `matrix#OI-7` (b)) : racine bien formée que le serveur ne connaît pas (404 `M_NOT_FOUND` à la
    // récupération) → `EventNotFound` de cette racine, construit par la même règle que `Reply`
    // (`from_fetch_error` : non retryable → `EventNotFound`), et **aucun envoi** publié.
    #[tokio::test]
    async fn send_thread_to_unknown_root_fails_before_publishing() {
        let hs = FakeHomeserver::start().await;
        let db = fresh_db().await;
        let config = MatrixConfig::new(hs.base_url.clone(), "passphrase-1", "pod-j");
        let session = SessionImport {
            user_id: hs.user_id.clone(),
            device_id: "DEVICEJ".into(),
            access_token: "tok".into(),
            refresh_token: None,
        };
        let client = MatrixClient::import_session(db, config, session)
            .await
            .expect("import_session contre le faux serveur local");
        let unknown = "$racine-inconnue:localhost".to_owned();
        let relation = MessageRelation::Thread {
            root: unknown.clone(),
            latest: None,
        };
        let Ok(result) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            client
                .send(
                    &hs.room_id,
                    "fil vers une racine inconnue",
                    None,
                    MessageKind::Text,
                    Some(&relation),
                    None,
                )
                .await
        })
        .await
        else {
            panic!(
                "`send` n'a pas rendu la main en 10 s — requêtes reçues : {:?}",
                hs.requests()
            );
        };
        assert!(
            matches!(&result, Err(MatrixError::EventNotFound(id)) if id == &unknown),
            "EventNotFound de la racine inconnue attendu, obtenu : {result:?} — requêtes reçues : {:?}",
            hs.requests()
        );
        let requests = hs.requests();
        assert!(
            requests.iter().any(|line| line.contains("/event/")),
            "la racine doit être récupérée avant l'envoi : {requests:?}"
        );
        assert!(
            !requests.iter().any(|line| line.contains("/send/")),
            "aucun message ne doit être publié sur une racine inconnue : {requests:?}"
        );
    }

    /// Client importé contre un faux homeserver local (même construction que la tâche J).
    async fn imported_fake_client(hs: &FakeHomeserver, device_id: &str, holder: &str) -> MatrixClient {
        let db = fresh_db().await;
        let config = MatrixConfig::new(hs.base_url.clone(), "passphrase-1", holder);
        let session = SessionImport {
            user_id: hs.user_id.clone(),
            device_id: device_id.into(),
            access_token: "tok".into(),
            refresh_token: None,
        };
        MatrixClient::import_session(db, config, session)
            .await
            .expect("import_session contre le faux serveur local")
    }

    // Scenario: envoyer dans une salle seulement invitée ne la rejoint pas (2026-12-14,
    // issue #130) : une synchronisation qui a rapporté l'invitation laisse la salle connue
    // du client à l'état invité ; `send`, `edit` puis `recent_messages` rendent chacun
    // `InvitePending` avec l'identifiant de la salle, et aucune requête `join` ni `send`
    // n'est émise — l'invitation n'est jamais acceptée par ces appels (l'hôte appelle
    // `join_room`).
    #[tokio::test]
    async fn invited_room_is_not_joined_by_send_edit_or_recent_messages() {
        let hs = FakeHomeserver::start_with(FakeHomeserverBehavior {
            invite: true,
            ..FakeHomeserverBehavior::default()
        })
        .await;
        let client = imported_fake_client(&hs, "DEVICE130", "pod-130").await;
        // Le Given du Scenario : une synchronisation réelle rapporte l'invitation — la salle
        // devient connue du client à l'état invité.
        let settings = SyncSettings::new()
            .token(SyncToken::NoToken)
            .timeout(std::time::Duration::ZERO);
        client
            .inner
            .client
            .sync_once(settings)
            .await
            .expect("le sync initial rapporte l'invitation");
        let room_id = RoomId::parse(&hs.room_id).expect("identifiant de salle de test");
        assert!(
            client
                .inner
                .client
                .get_room(&room_id)
                .is_some_and(|room| room.state() == RoomState::Invited),
            "la salle doit être connue à l'état invité après sync — requêtes reçues : {:?}",
            hs.requests()
        );
        let result = client
            .send(&hs.room_id, "salut", None, MessageKind::Text, None, None)
            .await;
        assert!(
            matches!(&result, Err(MatrixError::InvitePending(id)) if id == &hs.room_id),
            "send sur une salle invitée → InvitePending(salle), obtenu : {result:?}"
        );
        let result = client
            .edit(
                &hs.room_id,
                "$visee:localhost",
                "korrigé",
                None,
                MessageKind::Text,
                None,
            )
            .await;
        assert!(
            matches!(&result, Err(MatrixError::InvitePending(id)) if id == &hs.room_id),
            "edit sur une salle invitée → InvitePending(salle), obtenu : {result:?}"
        );
        let result = client.recent_messages(&hs.room_id, 10).await;
        assert!(
            matches!(&result, Err(MatrixError::InvitePending(id)) if id == &hs.room_id),
            "recent_messages sur une salle invitée → InvitePending(salle), obtenu : {result:?}"
        );
        let requests = hs.requests();
        assert!(
            !requests.iter().any(|line| line.contains("/join")),
            "aucune jonction ne doit être émise sur une salle invitée : {requests:?}"
        );
        assert!(
            !requests.iter().any(|line| line.contains("/send/")),
            "aucun message ne doit être publié sur une salle invitée : {requests:?}"
        );
    }

    // Scenario: un jeton refusé à la jonction reste une session rejetée (2026-12-14,
    // issue #130) : un homeserver qui répond 401 `M_UNKNOWN_TOKEN` à la jonction laisse
    // `send` rendre `SessionRejected` — l'erreur de jonction est conservée telle quelle,
    // elle ne devient plus `RoomUnavailable`.
    #[tokio::test]
    async fn join_refusing_token_keeps_session_rejected() {
        let hs = FakeHomeserver::start_with(FakeHomeserverBehavior {
            refuse_join: true,
            ..FakeHomeserverBehavior::default()
        })
        .await;
        let client = imported_fake_client(&hs, "DEVICE130B", "pod-130b").await;
        let Ok(result) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            client
                .send(
                    "!inconnue:localhost",
                    "salut",
                    None,
                    MessageKind::Text,
                    None,
                    None,
                )
                .await
        })
        .await
        else {
            panic!(
                "`send` n'a pas rendu la main en 10 s — requêtes reçues : {:?}",
                hs.requests()
            );
        };
        assert!(
            matches!(result, Err(MatrixError::SessionRejected)),
            "jonction refusant le jeton → SessionRejected, obtenu : {result:?} — requêtes reçues : {:?}",
            hs.requests()
        );
    }

    /// Jetons du device code. Les secrets ont des sous-chaînes distinctes de l'identité affichée.
    fn device_tokens(user_id: &str, refresh: Option<&str>) -> DeviceCodeTokens {
        DeviceCodeTokens {
            client_id: "client-7".into(),
            user_id: user_id.into(),
            device_id: "DEVICE7".into(),
            access_token: "tok-acc-secret".into(),
            refresh_token: refresh.map(str::to_owned),
            expires_in_secs: Some(300),
        }
    }

    // Garde hors scénario (Tâche C, aucun Scenario dédié dans client.sdd) : la session OAuth porte
    // client_id, device_id, jetons et user_id issus des jetons du device code.
    #[test]
    fn oauth_session_carries_client_device_and_tokens() {
        let stored = oauth_session(device_tokens("@bot:example.org", Some("tok-ref-secret")))
            .expect("session OAuth construite");
        let StoredSession::OAuth { client_id, user } = stored else {
            panic!("variante OAuth attendue");
        };
        assert_eq!(client_id, "client-7");
        assert_eq!(user.meta.user_id.as_str(), "@bot:example.org");
        assert_eq!(user.meta.device_id.as_str(), "DEVICE7");
        assert_eq!(user.tokens.access_token, "tok-acc-secret");
        assert_eq!(user.tokens.refresh_token.as_deref(), Some("tok-ref-secret"));
    }

    // Garde hors scénario : un refresh_token absent reste absent (session OAuth valide sans refresh).
    #[test]
    fn oauth_session_accepts_absent_refresh_token() {
        let stored =
            oauth_session(device_tokens("@bot:example.org", None)).expect("session OAuth construite");
        let StoredSession::OAuth { user, .. } = stored else {
            panic!("variante OAuth attendue");
        };
        assert!(user.tokens.refresh_token.is_none(), "refresh_token inattendu");
    }

    // Garde hors scénario : user_id mal formé → InvalidId, comme import_session.
    #[test]
    fn oauth_session_refuses_malformed_user_id() {
        let result = oauth_session(device_tokens("pas un identifiant", None));
        assert!(
            matches!(result, Err(MatrixError::InvalidId(_))),
            "obtenu : {result:?}"
        );
    }

    // Garde hors scénario : ni la session ni les jetons bruts ne montrent un jeton en `Debug`.
    #[test]
    fn oauth_session_and_tokens_debug_hide_secrets() {
        let tokens = device_tokens("@bot:example.org", Some("tok-ref-secret"));
        let shown_tokens = format!("{tokens:?}");
        let stored = oauth_session(device_tokens("@bot:example.org", Some("tok-ref-secret")))
            .expect("session OAuth construite");
        let shown_session = format!("{stored:?}");
        for shown in [shown_tokens, shown_session] {
            assert!(
                !shown.contains("tok-acc-secret") && !shown.contains("tok-ref-secret"),
                "jeton affiché : {shown}"
            );
        }
    }

    // Garde hors scénario : la valeur `miryad.matrix.oauth_client` fait l'aller-retour en UTF-8.
    #[test]
    fn client_id_value_round_trips() {
        let bytes = encode_client_id("client-7");
        assert_eq!(
            decode_client_id(&bytes).expect("UTF-8 décodé").as_str(),
            "client-7"
        );
    }

    // Garde hors scénario : des octets non UTF-8 sont une erreur de store, pas un identifiant.
    #[test]
    fn client_id_value_rejects_non_utf8() {
        let result = decode_client_id(&[0xff, 0xfe]);
        assert!(
            matches!(result, Err(MatrixError::Store(StoreError::Corrupt(_)))),
            "obtenu : {result:?}"
        );
    }

    async fn fresh_store() -> SeaOrmCryptoStore {
        let db = fresh_db().await;
        SeaOrmCryptoStore::open(db, "acc-oauth", "passphrase-1")
            .await
            .expect("store opens")
    }

    // Garde hors scénario : valeur absente → None ; après écriture, l'identifiant est relu.
    #[tokio::test]
    async fn existing_client_id_is_absent_then_round_trips() {
        let store = fresh_store().await;
        let before = load_client_id(&store).await.expect("lecture sur store vide");
        assert_eq!(before, None);
        CryptoStore::set_custom_value(&store, OAUTH_CLIENT_KEY, encode_client_id("client-7"))
            .await
            .expect("valeur écrite");
        let after = load_client_id(&store).await.expect("lecture après écriture");
        assert_eq!(after, Some("client-7".to_owned()));
    }

    // Garde hors scénario : une valeur non UTF-8 en base est StoreError::Corrupt.
    #[tokio::test]
    async fn non_utf8_stored_client_id_is_store_corrupt() {
        let store = fresh_store().await;
        CryptoStore::set_custom_value(&store, OAUTH_CLIENT_KEY, vec![0xff, 0xfe])
            .await
            .expect("valeur brute écrite");
        let result = load_client_id(&store).await;
        assert!(
            matches!(result, Err(MatrixError::Store(StoreError::Corrupt(_)))),
            "obtenu : {result:?}"
        );
    }

    /// Extrait le message d'une erreur `MatrixError::Config` ; toute autre issue fait échouer le test.
    fn config_message<T>(result: Result<T, MatrixError>) -> String {
        match result {
            Err(MatrixError::Config(message)) => message,
            Ok(_) => panic!("attendu Err(Config), obtenu Ok"),
            Err(other) => panic!("attendu Err(Config), obtenu : {other}"),
        }
    }

    // Must « CA interne » (client.sdd) : un PEM valide est accepté par chacun des deux clients HTTP.
    #[test]
    fn device_code_ca_certificate_accepts_valid_pem() {
        assert!(device_code_ca_certificate(TEST_CA_PEM).is_ok());
    }

    #[test]
    fn device_code_ca_certificate_refuses_non_pem_naming_field() {
        let message = config_message(device_code_ca_certificate("ca-bundle.pem"));
        assert!(message.contains("ca_cert"), "champ absent : {message}");
        assert!(!message.contains("ca-bundle.pem"), "valeur reprise : {message}");
    }

    #[test]
    fn sdk_ca_certificates_accepts_valid_pem() {
        assert_eq!(
            sdk_ca_certificates(TEST_CA_PEM).map(|certs| certs.len()).ok(),
            Some(1)
        );
    }

    #[test]
    fn sdk_ca_certificates_refuses_non_pem_naming_field() {
        let message = config_message(sdk_ca_certificates("ca-bundle.pem"));
        assert!(message.contains("ca_cert"), "champ absent : {message}");
        assert!(!message.contains("ca-bundle.pem"), "valeur reprise : {message}");
    }

    #[test]
    fn device_code_http_client_builds_with_and_without_ca() {
        assert!(device_code_http_client(None).is_ok());
        assert!(device_code_http_client(Some(TEST_CA_PEM)).is_ok());
    }

    #[test]
    fn device_code_http_client_refuses_non_pem_naming_field() {
        let message = config_message(device_code_http_client(Some("ca-bundle.pem")));
        assert!(message.contains("ca_cert"), "champ absent : {message}");
    }

    // Construction du `matrix_sdk::Client` avec la CA interne : sans requête réseau.
    #[tokio::test]
    async fn build_client_applies_valid_ca_cert() {
        let db = fresh_db().await;
        let mut config = MatrixConfig::new("https://m.example", "passphrase-1", "pod-1");
        config.ca_cert = Some(TEST_CA_PEM.into());
        assert!(build_client(db, &config).await.is_ok());
    }

    #[tokio::test]
    async fn build_client_refuses_non_pem_ca_cert_naming_field() {
        let db = fresh_db().await;
        let mut config = MatrixConfig::new("https://m.example", "passphrase-1", "pod-1");
        config.ca_cert = Some("ca-bundle.pem".into());
        let message = match build_client(db, &config).await {
            Err(MatrixError::Config(message)) => message,
            Ok(_) => panic!("attendu Err(Config), obtenu Ok"),
            Err(other) => panic!("attendu Err(Config), obtenu : {other}"),
        };
        assert!(message.contains("ca_cert"), "champ absent : {message}");
    }

    // ---------------------------------------------------------------------------
    // Amendement 2026-12-14 (issue #131, `matrix#DEC-6`) : phrase du store nommée,
    // reset_store, signal de clés en double mémorisé. Aucun appel réseau.
    // ---------------------------------------------------------------------------

    // Scenario: une phrase changée est nommée, et reset_store répare (2026-12-14, issue #131)
    #[tokio::test]
    async fn changed_passphrase_is_named_and_reset_store_repairs() {
        let db = fresh_db().await;
        // Given un store créé avec une passphrase, session comprise.
        let store = SeaOrmCryptoStore::open(db.clone(), "default", "première-passphrase")
            .await
            .expect("le store s'ouvre avec la première passphrase");
        let stored = StoredSession::Matrix(MatrixSession {
            meta: SessionMeta {
                user_id: UserId::parse("@bot:example.org").expect("identifiant de test valide"),
                device_id: OwnedDeviceId::from("DEVICE131"),
            },
            tokens: SessionTokens {
                access_token: "tok".into(),
                refresh_token: None,
            },
        });
        session::save(&store, &stored).await.expect("session enregistrée");
        let config = |passphrase: &str| MatrixConfig::new("https://m.example", passphrase, "pod-131");
        // When connect est appelé avec une autre passphrase : elle est nommée.
        let Err(err) = MatrixClient::connect(db.clone(), config("autre-passphrase")).await else {
            panic!("connect avec une autre passphrase doit échouer");
        };
        assert!(
            matches!(err, MatrixError::StorePassphrase),
            "passphrase changée → StorePassphrase, obtenu : {err}"
        );
        // puis reset_store : tout ce que le store porte pour le compte est effacé.
        MatrixClient::reset_store(&db, "default")
            .await
            .expect("reset_store réussit");
        // puis connect : le store se rouvre neuf avec la passphrase courante, sans session —
        // la session enregistrée sous l'ancienne passphrase a été effacée avec le cipher.
        let Err(err) = MatrixClient::connect(db, config("autre-passphrase")).await else {
            panic!("connect après reset_store doit échouer (session effacée)");
        };
        assert!(
            matches!(err, MatrixError::NotLoggedIn),
            "après reset_store → NotLoggedIn (session effacée), obtenu : {err}"
        );
    }

    // Garde hors scénario (amendement 2026-12-14, issue #131) : le signal du canal des clés en
    // double est mémorisé dans `Inner` — la tâche de fond le mémorise (drapeau verrouillé) et
    // journalise le code `MRD-MATRIX-014` sans clé, puis s'arrête. Le canal de `matrix-sdk` est
    // un canal broadcast tokio : ici un canal équivalent porte le même type de signal.
    #[tokio::test]
    async fn duplicate_key_signal_is_memorized_in_inner() {
        let (sender, receiver) = tokio::sync::broadcast::channel::<
            Option<matrix_sdk::encryption::DuplicateOneTimeKeyErrorMessage>,
        >(1);
        let keys_conflict = Arc::new(AtomicBool::new(false));
        let task = spawn_duplicate_key_watch(receiver, Arc::clone(&keys_conflict));
        assert!(
            !keys_conflict.load(Ordering::SeqCst),
            "aucun signal émis : le drapeau doit rester faux"
        );
        sender
            .send(None)
            .expect("le signal est émis (la tâche est abonné avant)");
        task.await.expect("la tâche se termine après le signal");
        assert!(
            keys_conflict.load(Ordering::SeqCst),
            "le signal de clés en double doit être mémorisé"
        );
    }
}
