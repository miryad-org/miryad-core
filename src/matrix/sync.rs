//! Partie pure de la synchronisation Matrix (`src/matrix/sync.sdd`) : types remis à l'application,
//! filtrage des messages, conversion, règle d'auto-join, durée de bail et backoff.
//!
//! Rien ici ne touche à `matrix-sdk` : les fonctions prennent des champs simples, pour être testées
//! sans homeserver. La boucle `run_sync` (étape suivante, `./sync.sdd`) s'appuie sur elles.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use matrix_sdk::config::{SyncSettings, SyncToken};
use matrix_sdk::deserialized_responses::EncryptionInfo;
use matrix_sdk::event_handler::EventHandlerDropGuard;
use matrix_sdk::ruma::api::client::keys::get_keys;
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::member::{MembershipState, StrippedRoomMemberEvent};
use matrix_sdk::ruma::events::room::message::{
    MessageType, Relation, RoomMessageEventContent, SyncRoomMessageEvent,
};
use matrix_sdk::{Client, LoopCtrl, Room};
use matrix_sdk_crypto::store::CryptoStore;

use crate::matrix::client::MatrixClient;
use crate::matrix::error::{MatrixError, from_sdk};

/// Clé du bail de synchronisation dans le store (`src/matrix/sync.sdd`, étape 1).
const SYNC_LEASE_KEY: &str = "miryad.matrix.sync";
/// Attente entre deux tentatives d'acquisition du bail (`src/matrix/sync.sdd`, étape 1).
const LEASE_RETRY: Duration = Duration::from_secs(5);
/// Délais entre les appels de jonction à une invitation (`src/matrix/sync.sdd`, Invitations).
const JOIN_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// Message texte remis à l'application (`src/matrix/sync.sdd`). Identifiants en `String` : aucun
/// type de `matrix-sdk` ni de `ruma` n'entre dans l'API publique.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MatrixMessage {
    /// Identifiant de la salle, ex. `!room:server`.
    pub room_id: String,
    /// Identifiant de l'événement : clé naturelle d'idempotence côté handler.
    pub event_id: String,
    /// Expéditeur, ex. `@alice:server`.
    pub sender: String,
    /// Corps en texte brut.
    pub body: String,
    /// Corps HTML, quand l'événement en porte un.
    pub formatted_body: Option<String>,
    /// `m.text` ou `m.emote` en remise en direct.
    pub msgtype: String,
    /// Horodatage serveur, en millisecondes depuis l'époque Unix.
    pub timestamp_ms: u64,
    /// Vrai si le message a été déchiffré (salle chiffrée).
    pub encrypted: bool,
    /// Identifiant de l'événement racine du fil (`m.thread`), `None` pour un message à plat.
    pub thread_root: Option<String>,
    /// Identifiant de l'événement auquel le message répond (`m.in_reply_to`), `None` quand il
    /// n'y a pas de réponse. Le repli `m.in_reply_to` d'un message de fil (`is_falling_back`) est
    /// rapporté ici aussi (`src/matrix/sync.sdd`, arbitrage `[?]` du 2026-11-16).
    pub in_reply_to: Option<String>,
}

/// Réception des messages texte par l'application (`src/matrix/sync.sdd`). Le harnais de chatbot
/// l'implémente ; le handler gère ses propres erreurs et doit être idempotent (un message peut être
/// remis deux fois après une bascule de bail).
#[async_trait::async_trait]
pub trait MatrixEventHandler: Send + Sync + 'static {
    /// Reçoit un message nouveau. Aucune erreur n'est remontée à la boucle de synchronisation.
    async fn on_message(&self, message: MatrixMessage);
}

/// Entrées de [`to_message`] regroupées en un seul argument (`src/matrix/sync.sdd`) : huit
/// paramètres nus dépasseraient `clippy::too_many_arguments`. Réutilisée par `recent_messages`.
#[derive(Clone, Copy)]
pub(crate) struct MessageParts<'a> {
    /// Identifiant de la salle.
    pub(crate) room_id: &'a str,
    /// Identifiant de l'événement.
    pub(crate) event_id: &'a str,
    /// Expéditeur.
    pub(crate) sender: &'a str,
    /// Type de message (`m.text`, `m.emote`, `m.notice`).
    pub(crate) msgtype: &'a str,
    /// Corps en texte brut.
    pub(crate) body: &'a str,
    /// Corps HTML, s'il existe.
    pub(crate) formatted_body: Option<&'a str>,
    /// Horodatage serveur, en millisecondes.
    pub(crate) timestamp_ms: u64,
    /// Vrai si la salle est chiffrée.
    pub(crate) encrypted: bool,
    /// Racine du fil (`m.thread`), `None` pour un message à plat.
    pub(crate) thread_root: Option<&'a str>,
    /// Événement auquel répond le message (`m.in_reply_to`, repli de fil inclus), `None` sinon.
    pub(crate) in_reply_to: Option<&'a str>,
}

/// Décide si un message est remis en direct au handler (`src/matrix/sync.sdd`). Faux pour le bot
/// lui-même, pour les `m.notice` (convention anti-boucle entre bots) et pour les remplacements
/// (éditions).
#[must_use]
pub(crate) fn should_deliver(own_user: &str, sender: &str, msgtype: &str, is_replacement: bool) -> bool {
    sender != own_user && matches!(msgtype, "m.text" | "m.emote") && !is_replacement
}

/// Convertit les entrées déjà extraites d'un événement en [`MatrixMessage`] (`src/matrix/sync.sdd`).
#[must_use]
pub(crate) fn to_message(parts: MessageParts<'_>) -> MatrixMessage {
    MatrixMessage {
        room_id: parts.room_id.to_owned(),
        event_id: parts.event_id.to_owned(),
        sender: parts.sender.to_owned(),
        body: parts.body.to_owned(),
        formatted_body: parts.formatted_body.map(str::to_owned),
        msgtype: parts.msgtype.to_owned(),
        timestamp_ms: parts.timestamp_ms,
        encrypted: parts.encrypted,
        thread_root: parts.thread_root.map(str::to_owned),
        in_reply_to: parts.in_reply_to.map(str::to_owned),
    }
}

/// Extrait (`thread_root`, `in_reply_to`) de la relation `m.relates_to` d'un contenu de message
/// déchiffré (`src/matrix/sync.sdd`, amendement 2026-11-16, `matrix#FR-12`). Fonction pure,
/// testable sans homeserver : `m.thread` donne la racine et son `m.in_reply_to` éventuel (repli
/// `is_falling_back` inclus, sans distinction), `m.in_reply_to` seul ne donne qu'une réponse,
/// toute autre relation (remplacement, annotation) ne donne rien.
#[must_use]
pub(crate) fn relation_ids(content: &RoomMessageEventContent) -> (Option<String>, Option<String>) {
    match &content.relates_to {
        Some(Relation::Thread(thread)) => (
            Some(thread.event_id.to_string()),
            thread
                .in_reply_to
                .as_ref()
                .map(|reply| reply.event_id.to_string()),
        ),
        Some(Relation::Reply(reply)) => (None, Some(reply.in_reply_to.event_id.to_string())),
        _ => (None, None),
    }
}

/// Une invitation n'est acceptée que si son inviteur figure dans `auto_join_from`
/// (`src/matrix/sync.sdd`). Liste vide : aucune invitation acceptée.
#[must_use]
pub(crate) fn invite_allowed(auto_join_from: &[String], inviter: &str) -> bool {
    auto_join_from.iter().any(|entry| entry == inviter)
}

/// Durée de bail de `miryad.matrix.sync` pour un `sync_timeout_ms` donné : `2 * sync_timeout_ms +
/// 15_000` millisecondes (`src/matrix/sync.sdd`). Saturée à `u32::MAX` plutôt que débordante.
#[must_use]
pub(crate) fn lease_ms(sync_timeout_ms: u64) -> u32 {
    let ms = sync_timeout_ms.saturating_mul(2).saturating_add(15_000);
    u32::try_from(ms).unwrap_or(u32::MAX)
}

/// Délai avant la reprise après une erreur retryable (`src/matrix/sync.sdd`) : 1 s doublant à
/// chaque tentative, plafonné à 60 s.
#[must_use]
pub(crate) fn backoff(attempt: u32) -> Duration {
    // `checked_shl` rend `None` à partir de 64 : le plafond l'absorbe sans panique.
    let secs = 1_u64.checked_shl(attempt).unwrap_or(u64::MAX).min(60);
    Duration::from_secs(secs)
}

/// Issue d'une erreur de synchronisation (`src/matrix/sync.sdd`, étape 5).
#[derive(Debug)]
pub(crate) enum SyncFailure {
    /// Erreur transitoire : reprise après `backoff`.
    Retryable,
    /// Toute autre erreur : `Err` immédiat. Un jeton refusé par le serveur y arrive déjà
    /// traduit en `MatrixError::SessionRejected` par `from_sdk` (amendement 2026-12-14,
    /// issue #130) : `NotLoggedIn` ne signifie plus que « aucune session ».
    Fatal(MatrixError),
}

/// Classe une erreur de synchronisation (`src/matrix/sync.sdd`, étape 5) : transitoire
/// (`MatrixError::retryable`), ou définitive. Le classement passe par `from_sdk` (./error.sdd) :
/// un jeton refusé — sync initial ou boucle, rafraîchissement refusé compris — y est déjà
/// `SessionRejected` (amendement 2026-12-14, issue #130).
#[must_use]
pub(crate) fn classify_sync_error(err: &matrix_sdk::Error) -> SyncFailure {
    let translated = from_sdk(err);
    if translated.retryable() {
        SyncFailure::Retryable
    } else {
        SyncFailure::Fatal(translated)
    }
}

/// Drapeau `sync_started` relâché à la sortie de `run_sync`, y compris sur annulation de sa future.
struct SyncSlot<'a>(&'a AtomicBool);

impl Drop for SyncSlot<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl MatrixClient {
    /// Boucle de synchronisation de la lecture « en direct » (`src/matrix/sync.sdd`) : prend le bail
    /// `miryad.matrix.sync`, fait un sync initial sans remise de messages, puis remet chaque message
    /// texte au `handler` jusqu'à `shutdown`. Libère le bail à la sortie (au mieux).
    ///
    /// # Errors
    ///
    /// `MatrixError::Config` si une boucle tourne déjà dans ce processus,
    /// `MatrixError::SessionRejected` si le serveur refuse le jeton (sync initial ou boucle),
    /// `MatrixError::StoreKeysConflict` si le signal de clés à usage unique déjà publiées est
    /// posé — y compris s'il est antérieur à l'appel ; le bail est alors libéré (amendement
    /// 2026-12-14, issues #130, #131), `MatrixError::Sdk` ou `MatrixError::Network` pour les
    /// erreurs non reprenables.
    pub async fn run_sync<F>(
        &self,
        handler: Arc<dyn MatrixEventHandler>,
        shutdown: F,
    ) -> Result<(), MatrixError>
    where
        F: Future<Output = ()> + Send,
    {
        if self.inner.sync_started.swap(true, Ordering::SeqCst) {
            return Err(MatrixError::Config("sync déjà démarré".into()));
        }
        let _slot = SyncSlot(&self.inner.sync_started);
        let outcome = tokio::select! {
            result = self.drive(handler) => result,
            () = shutdown => Ok(()),
        };
        self.release_lease().await;
        outcome
    }

    /// Cycle bail → sync initial → handlers → boucle, relancé à chaque perte de bail.
    async fn drive(&self, handler: Arc<dyn MatrixEventHandler>) -> Result<(), MatrixError> {
        let own = self.user_id();
        if own.is_empty() {
            return Err(MatrixError::NotLoggedIn);
        }
        // Amendement 2026-12-26 (issue #155) : après les tâches d'initialisation E2EE, le
        // premier tour de la boucle avertit si les clés privées de cross-signing ne sont pas
        // toutes présentes (code `MRD-MATRIX-019`, sans clé ni jeton) ; aucun échec de bootstrap
        // n'est bloquant, le client reste utilisable.
        self.inner
            .client
            .encryption()
            .wait_for_e2ee_initialization_tasks()
            .await;
        let cross_signing_complete = self
            .inner
            .client
            .encryption()
            .cross_signing_status()
            .await
            .is_some_and(|status| status.is_complete());
        if !cross_signing_complete {
            tracing::warn!(
                "MRD-MATRIX-019 : clés privées de cross-signing absentes ou incomplètes : le bot ne peut pas signer son appareil (vérification croisée indisponible)"
            );
        }
        // Amendement 2026-12-26 (validation 0.10.0, B4) : envoi raté — le store garde l'identité
        // avant sa publication et `matrix-sdk` ne la renvoie plus ; si les clés privées sont
        // complètes et que le serveur ne connaît aucune clé maîtresse du compte, republier
        // l'identité locale. L'helper revérifie la complétude : aucun appel dans le cas contraire.
        self.republish_failed_cross_signing_upload().await;
        let attempt = AtomicU32::new(0);
        loop {
            // Amendement 2026-12-14 (issue #131) : le signal de clés à usage unique déjà
            // publiées interrompt la boucle — y compris s'il est antérieur à l'appel. La
            // sortie libère le bail (`run_sync`, étape 4b).
            if self.inner.keys_conflict.load(Ordering::SeqCst) {
                return Err(MatrixError::StoreKeysConflict);
            }
            // Étape 1 : bail. Attente tant qu'un autre réplica le tient.
            while !self.try_lease().await? {
                tokio::time::sleep(LEASE_RETRY).await;
            }
            // Étape 2 : sync initial sans jeton, sans remise de messages.
            match initial_sync(&self.inner.client, &self.inner.config.auto_join_from).await {
                Ok(()) => attempt.store(0, Ordering::SeqCst),
                Err(err) => match classify_sync_error(&err) {
                    SyncFailure::Fatal(err) => return Err(err),
                    SyncFailure::Retryable => {
                        back_off(&attempt).await;
                        continue;
                    }
                },
            }
            // Étape 3 : handlers enregistrés après le sync initial, retirés à leur chute.
            let _handlers = self.register_handlers(&handler, &own);
            // Étape 4 : boucle. Rend Ok(()) seulement quand le bail est perdu.
            self.sync_while_leased(&attempt).await?;
        }
    }

    /// Amendement 2026-12-26 (validation 0.10.0, B4) : republication d'un envoi raté. Le store
    /// garde l'identité de cross-signing avant sa publication et `matrix-sdk` ne la renvoie plus —
    /// son « si besoin » (`bootstrap_cross_signing_if_needed`, joué à la restauration par
    /// `auto_enable_cross_signing`) regarde le store local, où l'identité est déjà présente. Après
    /// les tâches d'initialisation, si les clés privées sont complètes et que `keys/query` sur son
    /// propre compte répond **sans** clé maîtresse, `bootstrap_cross_signing(None)` republie
    /// l'identité locale (`keys/device_signing/upload` puis `keys/signatures/upload`). Jamais si le
    /// serveur connaît une clé maîtresse ni si la requête échoue ; aucun échec n'est bloquant, le
    /// client reste utilisable.
    pub(crate) async fn republish_failed_cross_signing_upload(&self) {
        let client = &self.inner.client;
        let complete = client
            .encryption()
            .cross_signing_status()
            .await
            .is_some_and(|status| status.is_complete());
        if !complete {
            return;
        }
        let Some(user_id) = client.user_id() else {
            return;
        };
        // `keys/query` sur son propre compte (liste de devices vide : tous les appareils) ; une
        // panne de la requête ne déclenche jamais la republication.
        let mut request = get_keys::v3::Request::new();
        request.device_keys.insert(user_id.to_owned(), Vec::new());
        let response = match client.send(request).await {
            Ok(response) => response,
            Err(err) => {
                tracing::warn!(error = %err, "keys/query en échec : republication du cross-signing sautée");
                return;
            }
        };
        if !response.master_keys.is_empty() {
            return;
        }
        if let Err(err) = client.encryption().bootstrap_cross_signing(None).await {
            tracing::warn!(error = %err, "republication du cross-signing en échec : le client reste utilisable");
        }
    }

    /// Boucle `sync_with_callback` tant que le bail est tenu (`src/matrix/sync.sdd`, étapes 4 et 5).
    /// Rend `Ok(())` quand le bail est perdu, `Err` pour une erreur non reprenable. Le signal de
    /// clés en double reçu pendant la boucle interrompt à la réponse de sync suivante (amendement
    /// 2026-12-14, issue #131) : `drive` le convertit en `StoreKeysConflict` au sommet de sa
    /// boucle.
    async fn sync_while_leased(&self, attempt: &AtomicU32) -> Result<(), MatrixError> {
        let config = &self.inner.config;
        let lease = lease_ms(config.sync_timeout_ms);
        let holder = config.holder_name.as_str();
        let store = &self.inner.store;
        let keys_conflict = &self.inner.keys_conflict;
        loop {
            let settings = SyncSettings::new().timeout(Duration::from_millis(config.sync_timeout_ms));
            let result = self
                .inner
                .client
                .sync_with_callback(settings, move |_response| async move {
                    if keys_conflict.load(Ordering::SeqCst) {
                        return LoopCtrl::Break;
                    }
                    attempt.store(0, Ordering::SeqCst);
                    match store.try_take_leased_lock(lease, SYNC_LEASE_KEY, holder).await {
                        Ok(Some(_)) => LoopCtrl::Continue,
                        Ok(None) => {
                            tracing::warn!("bail de synchronisation perdu : retour à l'attente");
                            LoopCtrl::Break
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "renouvellement du bail de synchronisation en échec");
                            LoopCtrl::Break
                        }
                    }
                })
                .await;
            match result {
                Ok(()) => return Ok(()),
                Err(err) => match classify_sync_error(&err) {
                    SyncFailure::Fatal(err) => return Err(err),
                    SyncFailure::Retryable => {
                        back_off(attempt).await;
                        if !self.try_lease().await? {
                            return Ok(());
                        }
                    }
                },
            }
        }
    }

    /// Prend ou prolonge le bail de synchronisation ; `false` si un autre réplica le tient.
    async fn try_lease(&self) -> Result<bool, MatrixError> {
        let lease = lease_ms(self.inner.config.sync_timeout_ms);
        self.inner
            .store
            .try_take_leased_lock(lease, SYNC_LEASE_KEY, &self.inner.config.holder_name)
            .await
            .map(|generation| generation.is_some())
            .map_err(|err| MatrixError::Sdk(format!("bail de synchronisation : {err}")))
    }

    /// Libère le bail d'une milliseconde (`src/matrix/sync.sdd`, étape 4b) ; un échec est journalisé.
    async fn release_lease(&self) {
        let outcome = self
            .inner
            .store
            .try_take_leased_lock(1, SYNC_LEASE_KEY, &self.inner.config.holder_name)
            .await;
        if let Err(err) = outcome {
            tracing::warn!(error = %err, "libération du bail de synchronisation en échec (expiration naturelle)");
        }
    }

    /// Enregistre les trois handlers d'événements (messages, invitations, indéchiffrables). Les
    /// garde-fous les retirent à leur chute.
    fn register_handlers(
        &self,
        handler: &Arc<dyn MatrixEventHandler>,
        own: &str,
    ) -> Vec<EventHandlerDropGuard> {
        let client = &self.inner.client;
        let allowed = Arc::new(self.inner.config.auto_join_from.clone());

        let message_handler = Arc::clone(handler);
        let message_own = own.to_owned();
        let messages = client.add_event_handler(
            move |event: SyncRoomMessageEvent, room: Room, encryption: Option<EncryptionInfo>| {
                let handler = Arc::clone(&message_handler);
                let own = message_own.clone();
                async move {
                    deliver_message(&handler, &own, &room, event, encryption.is_some()).await;
                }
            },
        );

        let invite_allowed_from = Arc::clone(&allowed);
        let invite_own = own.to_owned();
        let invites = client.add_event_handler(move |event: StrippedRoomMemberEvent, room: Room| {
            let allowed = Arc::clone(&invite_allowed_from);
            let own = invite_own.clone();
            async move {
                if event.content.membership == MembershipState::Invite && event.state_key.as_str() == own {
                    accept_invite(&room, event.sender.as_str(), &allowed).await;
                }
            }
        });

        let undecryptable =
            client.add_event_handler(|event: OriginalSyncRoomEncryptedEvent, room: Room| async move {
                tracing::warn!(
                    room_id = %room.room_id(),
                    event_id = %event.event_id,
                    "événement indéchiffrable non remis au handler"
                );
            });

        vec![
            client.event_handler_drop_guard(messages),
            client.event_handler_drop_guard(invites),
            client.event_handler_drop_guard(undecryptable),
        ]
    }
}

/// Attend avant la reprise après une erreur retryable (`src/matrix/sync.sdd`, étape 5).
async fn back_off(attempt: &AtomicU32) {
    let current = attempt.load(Ordering::SeqCst);
    attempt.store(current.saturating_add(1), Ordering::SeqCst);
    tokio::time::sleep(backoff(current)).await;
}

/// Sync initial sans jeton, délai nul : rien n'est remis au handler, les invitations rapportées
/// sont traitées (`src/matrix/sync.sdd`, étape 2).
async fn initial_sync(client: &Client, allowed: &[String]) -> Result<(), matrix_sdk::Error> {
    tracing::info!("sync initial : les messages reçus pendant l'arrêt ne sont pas rattrapés");
    let settings = SyncSettings::new()
        .token(SyncToken::NoToken)
        .timeout(Duration::ZERO);
    client.sync_once(settings).await?;
    for room in client.invited_rooms() {
        match room.invite_details().await {
            Ok(invite) => accept_invite(&room, invite.inviter_id.as_str(), allowed).await,
            Err(err) => {
                tracing::warn!(room_id = %room.room_id(), error = %err, "détail d'invitation illisible");
            }
        }
    }
    Ok(())
}

/// Accepte une invitation si son inviteur est autorisé ; jusqu'à quatre appels de jonction, espacés
/// de 1 s, 2 s puis 4 s (`src/matrix/sync.sdd`, Invitations).
async fn accept_invite(room: &Room, inviter: &str, allowed: &[String]) {
    if !invite_allowed(allowed, inviter) {
        tracing::info!(inviter, "invitation ignorée : inviteur non autorisé");
        return;
    }
    let mut delays = JOIN_RETRY_DELAYS.iter();
    loop {
        match room.join().await {
            Ok(()) => {
                tracing::info!(room_id = %room.room_id(), inviter, "invitation acceptée");
                return;
            }
            Err(err) => {
                let translated = from_sdk(&err);
                let Some(delay) = delays.next() else {
                    tracing::warn!(room_id = %room.room_id(), error = %translated, "jonction abandonnée");
                    return;
                };
                tracing::warn!(room_id = %room.room_id(), error = %translated, "jonction refusée, nouvelle tentative");
                tokio::time::sleep(*delay).await;
            }
        }
    }
}

/// Remet un message de salle au handler si `should_deliver` l'accepte (`src/matrix/sync.sdd`).
async fn deliver_message(
    handler: &Arc<dyn MatrixEventHandler>,
    own: &str,
    room: &Room,
    event: SyncRoomMessageEvent,
    encrypted: bool,
) {
    let SyncRoomMessageEvent::Original(original) = event else {
        return;
    };
    let (msgtype, body, formatted_body) = match &original.content.msgtype {
        MessageType::Text(text) => ("m.text", text.body.as_str(), text.formatted.as_ref()),
        MessageType::Emote(emote) => ("m.emote", emote.body.as_str(), emote.formatted.as_ref()),
        MessageType::Notice(notice) => ("m.notice", notice.body.as_str(), notice.formatted.as_ref()),
        _ => return,
    };
    let is_replacement = matches!(original.content.relates_to, Some(Relation::Replacement(_)));
    let sender = original.sender.as_str();
    if !should_deliver(own, sender, msgtype, is_replacement) {
        return;
    }
    let (thread_root, in_reply_to) = relation_ids(&original.content);
    let message = to_message(MessageParts {
        room_id: room.room_id().as_str(),
        event_id: original.event_id.as_str(),
        sender,
        msgtype,
        body,
        formatted_body: formatted_body.map(|f| f.body.as_str()),
        timestamp_ms: u64::from(original.origin_server_ts.0),
        encrypted,
        thread_root: thread_root.as_deref(),
        in_reply_to: in_reply_to.as_deref(),
    });
    deliver(handler, message).await;
}

/// Exécute `on_message` dans une tâche dédiée : un panic est journalisé, la boucle continue.
async fn deliver(handler: &Arc<dyn MatrixEventHandler>, message: MatrixMessage) {
    let room_id = message.room_id.clone();
    let event_id = message.event_id.clone();
    let task = tokio::task::spawn({
        let handler = Arc::clone(handler);
        async move { handler.on_message(message).await }
    });
    match task.await {
        Ok(()) => {}
        Err(err) if err.is_panic() => {
            tracing::error!(
                room_id,
                event_id,
                "le handler de message a paniqué ; la synchronisation continue"
            );
        }
        Err(err) => tracing::warn!(room_id, event_id, error = %err, "remise du message interrompue"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MatrixEventHandler, MatrixMessage, MessageParts, RoomMessageEventContent, SYNC_LEASE_KEY,
        SyncFailure, backoff, classify_sync_error, invite_allowed, lease_ms, relation_ids, should_deliver,
        to_message,
    };
    use crate::matrix::client::MatrixClient;
    use crate::matrix::config::MatrixConfig;
    use crate::matrix::error::MatrixError;
    use matrix_sdk::HttpError;
    use matrix_sdk_crypto::store::CryptoStore;
    use ruma::api::EndpointError;
    use ruma::api::error::FromHttpResponseError;
    use sea_orm::{ConnectOptions, Database, DatabaseConnection};
    use sea_orm_migration::MigratorTrait;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    struct StoreMigrator;

    impl MigratorTrait for StoreMigrator {
        fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
            crate::matrix::store::migrations()
        }
    }

    /// Base SQLite mémoire migrée, une seule connexion (même pattern que `client.rs`).
    async fn fresh_db() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts).await.expect("in-memory sqlite connects");
        StoreMigrator::up(&db, None)
            .await
            .expect("store migrations apply");
        db
    }

    /// Client importé sur base mémoire, hors réseau (même construction que `client.rs`).
    async fn imported_client() -> MatrixClient {
        let db = fresh_db().await;
        let config = MatrixConfig::new("https://m.example", "passphrase-1", "pod-1");
        let session = crate::matrix::client::SessionImport {
            user_id: "@bot:example.org".into(),
            device_id: "DEVICE1".into(),
            access_token: "tok".into(),
            refresh_token: None,
        };
        MatrixClient::import_session(db, config, session)
            .await
            .expect("import_session sur base mémoire")
    }

    struct Silent;

    #[async_trait::async_trait]
    impl MatrixEventHandler for Silent {
        async fn on_message(&self, _message: MatrixMessage) {}
    }

    /// Erreur `matrix-sdk` construite par le chemin public réel (même helper que `error.rs`).
    fn sdk_http(status: u16, body: &str) -> matrix_sdk::Error {
        let response = ruma::exports::http::Response::builder()
            .status(status)
            .body(body.as_bytes())
            .expect("réponse de test valide");
        let api_error = matrix_sdk::RumaApiError::from_http_response(response);
        matrix_sdk::Error::Http(Box::new(HttpError::Api(Box::new(FromHttpResponseError::Server(
            api_error,
        )))))
    }

    // Scenario: une seconde boucle dans le même processus est refusée (drapeau forcé)
    #[tokio::test]
    async fn second_sync_loop_in_same_process_is_refused() {
        let client = imported_client().await;
        client.inner.sync_started.store(true, Ordering::SeqCst);
        let result = client
            .run_sync(Arc::new(Silent), std::future::pending::<()>())
            .await;
        assert!(
            matches!(&result, Err(MatrixError::Config(message)) if message.contains("sync déjà démarré")),
            "obtenu : {result:?}"
        );
        assert!(
            client.inner.sync_started.load(Ordering::SeqCst),
            "le refus ne doit pas remettre à faux le drapeau d'une boucle en cours"
        );
    }

    // Amendement 2026-12-14 (issue #130) : un jeton refusé au sync est une session rejetée,
    // plus `NotLoggedIn` — le classement passe par `from_sdk` (./error.sdd), qui traduit déjà
    // `M_UNKNOWN_TOKEN` en `SessionRejected`.
    #[test]
    fn refused_token_is_classified_as_session_rejected() {
        let err = sdk_http(
            401,
            r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Unrecognised access token","soft_logout":false}"#,
        );
        match classify_sync_error(&err) {
            SyncFailure::Fatal(MatrixError::SessionRejected) => {}
            other => panic!("401 M_UNKNOWN_TOKEN → Fatal(SessionRejected), obtenu : {other:?}"),
        }
    }

    #[test]
    fn bad_gateway_is_classified_as_retryable() {
        let err = sdk_http(502, "<html>Bad Gateway</html>");
        assert!(matches!(classify_sync_error(&err), SyncFailure::Retryable));
    }

    #[test]
    fn forbidden_is_classified_as_fatal() {
        let err = sdk_http(403, r#"{"errcode":"M_FORBIDDEN","error":"Forbidden"}"#);
        assert!(matches!(classify_sync_error(&err), SyncFailure::Fatal(_)));
    }

    // Scenario: should_deliver filtre soi-même, les notices et les éditions
    #[test]
    fn should_deliver_filters_self_notices_and_edits() {
        let own = "@bot:x";
        assert!(!should_deliver(own, "@bot:x", "m.text", false));
        assert!(!should_deliver(own, "@a:x", "m.notice", false));
        assert!(!should_deliver(own, "@a:x", "m.text", true));
        assert!(should_deliver(own, "@a:x", "m.text", false));
        assert!(should_deliver(own, "@a:x", "m.emote", false));
    }

    // Scenario: invite_allowed n'accepte que les inviteurs listés
    #[test]
    fn invite_allowed_accepts_only_listed_inviters() {
        let allowed = vec!["@xavier:x".to_owned()];
        assert!(invite_allowed(&allowed, "@xavier:x"));
        assert!(!invite_allowed(&allowed, "@inconnu:x"));
        assert!(!invite_allowed(&[], "@xavier:x"));
    }

    // Scenario: le bail couvre un cycle de sync complet
    #[test]
    fn lease_covers_a_full_sync_cycle() {
        assert_eq!(lease_ms(30_000), 75_000);
    }

    #[test]
    fn lease_saturates_instead_of_overflowing() {
        assert_eq!(lease_ms(u64::MAX), u32::MAX);
    }

    // Scenario: le backoff double et plafonne
    #[test]
    fn backoff_doubles_then_caps_at_sixty_seconds() {
        assert_eq!(backoff(0), Duration::from_secs(1));
        assert_eq!(backoff(1), Duration::from_secs(2));
        assert_eq!(backoff(2), Duration::from_secs(4));
        assert_eq!(backoff(6), Duration::from_secs(60));
        assert_eq!(backoff(20), Duration::from_secs(60));
    }

    #[test]
    fn backoff_never_panics_on_large_attempts() {
        assert_eq!(backoff(64), Duration::from_secs(60));
        assert_eq!(backoff(u32::MAX), Duration::from_secs(60));
    }

    // Scenario: to_message reprend tous les champs
    #[test]
    fn to_message_copies_every_field() {
        let message = to_message(MessageParts {
            room_id: "!r:x",
            event_id: "$e",
            sender: "@a:x",
            msgtype: "m.text",
            body: "salut",
            formatted_body: Some("<b>salut</b>"),
            timestamp_ms: 1_700_000_000_000,
            encrypted: true,
            thread_root: Some("$root"),
            in_reply_to: Some("$prev"),
        });
        assert_eq!(
            message,
            MatrixMessage {
                room_id: "!r:x".into(),
                event_id: "$e".into(),
                sender: "@a:x".into(),
                body: "salut".into(),
                formatted_body: Some("<b>salut</b>".into()),
                msgtype: "m.text".into(),
                timestamp_ms: 1_700_000_000_000,
                encrypted: true,
                thread_root: Some("$root".into()),
                in_reply_to: Some("$prev".into()),
            }
        );
    }

    #[test]
    fn to_message_keeps_absent_formatted_body() {
        let message = to_message(MessageParts {
            room_id: "!r:x",
            event_id: "$e",
            sender: "@a:x",
            msgtype: "m.emote",
            body: "fait",
            formatted_body: None,
            timestamp_ms: 1,
            encrypted: false,
            thread_root: None,
            in_reply_to: None,
        });
        assert_eq!(message.formatted_body, None);
        assert_eq!(message.msgtype, "m.emote");
        assert!(!message.encrypted);
        assert_eq!(message.thread_root, None);
        assert_eq!(message.in_reply_to, None);
    }

    /// Contenu `m.room.message` désérialisé depuis le JSON du test : même chemin serde que la
    /// réception réelle, sans homeserver.
    fn content(json: serde_json::Value) -> RoomMessageEventContent {
        serde_json::from_value(json).expect("contenu de test valide")
    }

    // Scenario: la relation d'un message entrant est extraite (issue #87) — message d'un fil avec
    // repli m.in_reply_to (is_falling_back) : racine du fil ET événement du repli rapportés.
    #[test]
    fn relation_of_thread_message_yields_root_and_fallback_reply() {
        let thread = content(serde_json::json!({
            "msgtype": "m.text",
            "body": "dans le fil",
            "m.relates_to": {
                "rel_type": "m.thread",
                "event_id": "$root",
                "is_falling_back": true,
                "m.in_reply_to": { "event_id": "$prev" },
            },
        }));
        assert_eq!(
            relation_ids(&thread),
            (Some("$root".to_owned()), Some("$prev".to_owned()))
        );
    }

    // Scenario: la relation d'un message entrant est extraite (issue #87) — m.in_reply_to seul :
    // seule la réponse est rapportée.
    #[test]
    fn relation_of_reply_yields_reply_only() {
        let reply = content(serde_json::json!({
            "msgtype": "m.text",
            "body": "réponse",
            "m.relates_to": { "m.in_reply_to": { "event_id": "$x" } },
        }));
        assert_eq!(relation_ids(&reply), (None, Some("$x".to_owned())));
    }

    // Scenario: la relation d'un message entrant est extraite (issue #87) — message à plat : rien.
    #[test]
    fn relation_of_flat_message_yields_nothing() {
        let flat = content(serde_json::json!({ "msgtype": "m.text", "body": "à plat" }));
        assert_eq!(relation_ids(&flat), (None, None));
    }

    // Scenario: la relation d'un message entrant est extraite (issue #87) — remplacement
    // m.replace : rien (il n'est de toute façon pas remis, should_deliver l'exclut).
    #[test]
    fn relation_of_replacement_yields_nothing() {
        let edit = content(serde_json::json!({
            "msgtype": "m.text",
            "body": "* édité",
            "m.relates_to": {
                "rel_type": "m.replace",
                "event_id": "$original",
            },
            "m.new_content": { "msgtype": "m.text", "body": "édité" },
        }));
        assert_eq!(relation_ids(&edit), (None, None));
    }

    // ---------------------------------------------------------------------------
    // Amendement 2026-12-14 (issues #130, #131) : jeton refusé au sync, conflit de
    // clés. Le premier Scenario joue contre un faux homeserver local ; le second ne
    // touche jamais au réseau (le signal est mémorisé dans `Inner` par la tâche de
    // ./client.rs, posé ici directement).
    // ---------------------------------------------------------------------------

    // Scenario: un jeton refusé au sync est une session rejetée (2026-12-14, issue #130) :
    // un homeserver qui répond 401 `M_UNKNOWN_TOKEN` à `/sync` laisse `run_sync` rendre
    // `SessionRejected`, plus `NotLoggedIn`.
    #[tokio::test]
    async fn refused_token_at_sync_is_session_rejected() {
        let hs = RefusingHomeserver::start().await;
        let client = imported_fake_client(&hs).await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.run_sync(Arc::new(Silent), std::future::pending::<()>()),
        )
        .await
        .expect("run_sync doit rendre la main en 10 s");
        assert!(
            matches!(result, Err(MatrixError::SessionRejected)),
            "401 M_UNKNOWN_TOKEN au /sync → SessionRejected, obtenu : {result:?}"
        );
    }

    // Scenario: un conflit de clés arrête la synchronisation (2026-12-14, issue #131) : le
    // signal mémorisé dans `Inner` interrompt `run_sync` — y compris s'il est antérieur à
    // l'appel — qui rend `StoreKeysConflict` et libère le bail.
    #[tokio::test]
    async fn key_conflict_stops_sync_and_releases_lease() {
        let client = imported_client().await;
        // Given le signal reçu : mémorisé dans `Inner` (la tâche de fond de ./client.rs l'a posé).
        client.inner.keys_conflict.store(true, Ordering::SeqCst);
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.run_sync(Arc::new(Silent), std::future::pending::<()>()),
        )
        .await
        .expect("run_sync doit réagir au signal en moins de 10 s");
        assert!(
            matches!(result, Err(MatrixError::StoreKeysConflict)),
            "signal de clés en double → StoreKeysConflict, obtenu : {result:?}"
        );
        // Et le bail est libre : la libération d'étape 4b a posé un bail d'une milliseconde,
        // expiré — un autre détenteur le prend.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let taken = client
            .inner
            .store
            .try_take_leased_lock(lease_ms(30_000), SYNC_LEASE_KEY, "autre-replica")
            .await;
        assert!(
            matches!(taken, Ok(Some(_))),
            "le bail doit être libre pour un autre réplica, obtenu : {taken:?}"
        );
    }

    /// Faux homeserver du Scenario « un jeton refusé au sync » (amendement 2026-12-14,
    /// issue #130) : `/sync` répond 401 `M_UNKNOWN_TOKEN` ; les versions et les appels E2EE
    /// du SDK répondent 200 ; tout le reste répond 404 — **jamais un 5xx**, que le SDK
    /// retenterait pendant des minutes (retries).
    struct RefusingHomeserver {
        base_url: String,
        accept: tokio::task::JoinHandle<()>,
    }

    impl RefusingHomeserver {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("faux homeserver se lie sur un port local libre");
            let addr = listener.local_addr().expect("adresse locale du faux serveur");
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    tokio::spawn(async move {
                        if let Err(err) = serve_refused_request(stream).await {
                            tracing::debug!(error = %err, "faux homeserver : requête abandonnée");
                        }
                    });
                }
            });
            Self {
                base_url: format!("http://{addr}"),
                accept,
            }
        }
    }

    impl Drop for RefusingHomeserver {
        fn drop(&mut self) {
            self.accept.abort();
        }
    }

    /// Sert une requête HTTP/1.1 puis ferme la connexion : lit les en-têtes, draine le corps,
    /// répond selon [`refusing_response`] (même lecture que le faux homeserver de ./client.rs).
    async fn serve_refused_request(
        mut stream: tokio::net::TcpStream,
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
        let path = first_line.split_whitespace().nth(1).unwrap_or_default();
        let (status, reason, body) = refusing_response(path);
        let message = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(message.as_bytes()).await?;
        stream.shutdown().await?;
        Ok(())
    }

    /// Réponses du faux homeserver refusant : `/sync` est 401 `M_UNKNOWN_TOKEN`, les versions
    /// et les appels E2EE réussissent, le reste est 404 `M_NOT_FOUND` (jamais un 5xx).
    fn refusing_response(path: &str) -> (u16, &'static str, String) {
        if path.contains("/sync") {
            (
                401,
                "Unauthorized",
                r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Expired access token"}"#.to_owned(),
            )
        } else if path.contains("/versions") {
            (200, "OK", r#"{"versions":["v1.11"]}"#.to_owned())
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
            (
                404,
                "Not Found",
                r#"{"errcode":"M_NOT_FOUND","error":"not found"}"#.to_owned(),
            )
        }
    }

    /// Client importé contre le faux homeserver refusant (même construction que ./client.rs).
    async fn imported_fake_client(hs: &RefusingHomeserver) -> MatrixClient {
        let db = fresh_db().await;
        let config = MatrixConfig::new(hs.base_url.clone(), "passphrase-1", "pod-130");
        let session = crate::matrix::client::SessionImport {
            user_id: "@bot:example.org".into(),
            device_id: "DEVICE130".into(),
            access_token: "tok".into(),
            refresh_token: None,
        };
        MatrixClient::import_session(db, config, session)
            .await
            .expect("import_session contre le faux serveur local")
    }
}
