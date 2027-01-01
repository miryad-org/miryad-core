//! Diffusion des événements d'une session vers ses abonnés (`src/lymaille/interactive/hub.sdd`).
//!
//! Le `EventSink` des sessions interactives (DSD `FR-11`, `DEC-24`, amendé `DEC-30`) : `lymaille`
//! émet ses événements vers [`EventHub::emit`](::lymaille::EventSink::emit), synchrone, qui ne bloque pas et ne peut pas
//! échouer. Le hub convertit chaque événement amont en [`SessionEvent`] typé (./event.sdd) et le
//! **diffuse** à zéro, un ou plusieurs abonnés de la **même** session (REST+SSE, Matrix,
//! plusieurs onglets) par `tokio::sync::broadcast` ; un abonné lent est décroché proprement
//! (`Lagged`) sans ralentir le tour. Les erreurs de script partent d'abord à l'
//! [`AuditWriter`](crate::lymaille::store::AuditWriter), **depuis l'événement amont complet**
//! (../store/audit.sdd). [`EventHub::publish_host`] diffuse les événements de l'hôte sans en
//! interpréter le contenu.
//!
//! Les événements portent déjà des noms, compteurs et enregistrements masqués (jamais un secret,
//! `lymaille` garantit le masquage) : le hub n'y ajoute aucune donnée et ne journalise jamais un
//! contenu d'événement ni un contenu d'hôte.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio::sync::mpsc;

use ::lymaille::Event;
use ::lymaille::EventKind;
use ::lymaille::EventSink;
use ::lymaille::SessionId;
use ::lymaille::Timestamp;

use super::event::SessionEvent;
use super::event::SessionEventKind;
use super::event::SessionOutcome;
// Amendement 0.15.0 (`../interactive/assemble.sdd`, `Must` « todo masquée au stockage ») : la
// publication de la todo par le hub ne sert qu'avec la feature `workflow` (le `TodoSink` qui
// l'appelle est sous cette feature) — import et méthode compilés sous elle.
#[cfg(feature = "workflow")]
use super::event::TodoEntry;
use super::event::timestamp_rfc3339;
use crate::lymaille::error::LymailleError;
use crate::lymaille::host_module::HostSession;
use crate::lymaille::store::SeaEventLog;
use crate::lymaille::store::audit::AuditWriter;

/// Longueur maximale, en octets, de la forme sérialisée du `payload` d'un événement d'hôte
/// (`publish_host`, `Must` de ./hub.sdd).
pub const HOST_PAYLOAD_MAX: usize = 65_536;

/// Texte fixe de refus d'un événement d'hôte invalide (`publish_host`, `Must` de ./hub.sdd).
pub(crate) const HOST_INVALID: &str = "host event invalid";

/// Texte fixe de refus d'un événement de délégation invalide (`publish_delegation`, `Must` de
/// ./hub.sdd, amendement du 2026-12-07).
pub(crate) const DELEGATION_INVALID: &str = "delegation event invalid";

/// Texte fixe du `TurnEnded` d'échec d'assemblage (`publish_assembly_failure`, `Must` de
/// ./manager.sdd, amendement du 2026-12-13, issue #124) : le détail de l'erreur ne quitte jamais
/// le serveur — seule l'étape qui a échoué est nommée par le `code`.
pub(crate) const ASSEMBLY_FAILED_TEXT: &str = "session assembly failed";

/// Nombre maximal d'entrées de la liste `watchers` d'un `AutoTurnStarted`
/// (`publish_delegation`, `Must` de ./hub.sdd, amendement du 2026-12-07).
const DELEGATION_WATCHERS_MAX: usize = 64;

/// Basse de capacité d'une file de session, quel que soit le `capacity` demandé.
const CAPACITY_MIN: usize = 16;

/// Haute de capacité d'une file de session, quel que soit le `capacity` demandé.
const CAPACITY_MAX: usize = 4_096;

/// Au-delà de cette taille sérialisée, un événement n'est pas relayé en entier : le relais
/// reçoit `Missed` à sa place (amendement #81 lot 2 de ./hub.sdd — `NOTIFY` PostgreSQL borne la
/// charge à 8 000 octets ; `pg_relay.sdd` garde la dernière barrière à 7 900).
pub const RELAY_EVENT_MAX: usize = 7_000;

/// Session wildcard d'un `Missed` : « des événements ont pu être manqués pour **toutes** les
/// sessions » (message poussé par `./pg_relay.rs` après la reconnexion de son écoute).
const ALL_SESSIONS: &str = "*";

/// Ce que la file d'une session transporte : un événement à diffuser avec son curseur du journal
/// (`Some` quand la tâche d'écriture l'a posé — amendement #81 lot 3 de ./hub.sdd ; `None` sans
/// journal ou après une panne d'écriture), ou la marque « des événements ont pu être manqués »
/// injectée par un `Missed` venu d'une autre réplique (amendement #81 lot 2 de ./hub.sdd).
/// `Clone` : exigé par `broadcast::Sender::send`.
#[derive(Clone)]
enum Frame {
    Event(Arc<SessionEvent>, Option<u64>),
    Lagged(u64),
}

/// File bornée de la tâche d'écriture : un événement déjà converti, avec sa session, en attente
/// de son curseur (amendement #81 lot 3 de ./hub.sdd).
struct PendingEvent {
    session: String,
    event: Arc<SessionEvent>,
}

/// Journal posé par [`EventHub::with_log`] : le store, la file bornée qui alimente la tâche
/// d'écriture unique, et la borne de rejeu (`replay_max` ramené à sa borne).
struct JournalHandle {
    log: SeaEventLog,
    queue: mpsc::Sender<PendingEvent>,
    replay_max: usize,
}

/// Rejoins d'écriture de `with_log`, ramenés aux bornes de ./hub.sdd (`Must` de l'amendement
/// lot 3) : `[10 ms, 1 s]`, `[1, 512]`, `[64, 65 536]`, `[1, 10 000]`.
#[derive(Clone, Copy, Debug)]
pub struct LogConfig {
    /// Battement de la tâche d'écriture : un lot part au plus tard après ce délai.
    pub flush_interval: Duration,
    /// Événements maximum par transaction de lot.
    pub batch_max: usize,
    /// Capacité de la file bornée entre `emit` et la tâche d'écriture.
    pub queue_capacity: usize,
    /// Lignes maximum relues par `subscribe_from`.
    pub replay_max: usize,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_millis(50),
            batch_max: 64,
            queue_capacity: 4_096,
            replay_max: 1_000,
        }
    }
}

impl LogConfig {
    /// Ramène chaque rejoint à sa borne la plus proche (`Must` de ./hub.sdd).
    #[must_use]
    pub fn clamped(self) -> Self {
        Self {
            flush_interval: self
                .flush_interval
                .clamp(Duration::from_millis(10), Duration::from_secs(1)),
            batch_max: self.batch_max.clamp(1, 512),
            queue_capacity: self.queue_capacity.clamp(64, 65_536),
            replay_max: self.replay_max.clamp(1, 10_000),
        }
    }
}

/// File d'une session : le canal `broadcast` partagé entre les abonnés de cette session.
struct Slot {
    sender: broadcast::Sender<Frame>,
}

/// État partagé de l'hub (`Clone` : tous les clones partagent les mêmes canaux).
struct Inner {
    audit: Option<AuditWriter>,
    capacity: usize,
    /// Identifiant de cette réplique : UUID v4 tiré à [`EventHub::new`], jamais un nom d'hôte.
    /// Un message dont l'`origin` est celui-ci est ignoré (aucune boucle de relais).
    origin: String,
    /// `subject` de chaque session enregistrée — lu par l'audit des erreurs de script.
    subjects: Mutex<HashMap<String, String>>,
    /// Canal de diffusion de chaque session ayant un abonné (ou attendant le premier).
    slots: Mutex<HashMap<String, Arc<Slot>>>,
    /// Couture de relais entre répliques (`None` : rien ne change, comportement antérieur).
    relay: Mutex<Option<Arc<dyn EventRelay>>>,
    /// Couture de journal (`None` : rien ne change, comportement antérieur — amendement #81
    /// lot 3 de ./hub.sdd).
    journal: Mutex<Option<Arc<JournalHandle>>>,
    /// Dernier curseur diffusé par cette réplique pour chaque session (branche `Cursor` du
    /// relais, lot 3) — point de reprise des lectures du journal.
    cursor_since: Mutex<HashMap<String, u64>>,
    /// Remise des commandes `Cancel`/`Close` venues du relais (posée par ./manager.rs).
    on_command: Mutex<Option<CommandHandler>>,
}

/// Le gestionnaire posé par [`EventHub::on_command`] reçoit les commandes du relais ; alias du
/// type de la couture (alias : la forme directe déclenche `type_complexity`).
type CommandHandler = Arc<dyn Fn(RelayCommand) + Send + Sync>;

/// Hub de diffusion des événements de session vers leurs abonnés (`./hub.sdd`).
#[derive(Clone)]
pub struct EventHub {
    inner: Arc<Inner>,
}

impl EventHub {
    /// Construit un hub : `audit` reçoit les erreurs de script (`None` : pas d'audit), `capacity`
    /// borne la file de chaque session (borné à `[16, 4096]`, défaut conseillé 256).
    #[must_use]
    pub fn new(audit: Option<AuditWriter>, capacity: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                audit,
                capacity: capacity.clamp(CAPACITY_MIN, CAPACITY_MAX),
                origin: uuid::Uuid::new_v4().to_string(),
                subjects: Mutex::new(HashMap::new()),
                slots: Mutex::new(HashMap::new()),
                relay: Mutex::new(None),
                journal: Mutex::new(None),
                cursor_since: Mutex::new(HashMap::new()),
                on_command: Mutex::new(None),
            }),
        }
    }

    /// Associe la session `id` à son `subject` (appelé par ./manager.sdd à l'ouverture et à la
    /// reprise). Une session non enregistrée voit ses erreurs de script journalisées en `warn`
    /// et non auditées — jamais un événement perdu pour les abonnés.
    pub fn register(&self, id: &SessionId, subject: &str) {
        lock(&self.inner.subjects).insert(id.as_str().to_owned(), subject.to_owned());
    }

    /// Crée au besoin le canal de `id` et rend un abonnement à sa file courante. Le
    /// cloisonnement du `subject` est fait par ./manager.sdd **avant** l'abonnement.
    #[must_use]
    pub fn subscribe(&self, subject: &str, id: &SessionId) -> Subscription {
        lock(&self.inner.subjects)
            .entry(id.as_str().to_owned())
            .or_insert_with(|| subject.to_owned());
        Subscription {
            receiver: self.slot(id).sender.subscribe(),
            replay: VecDeque::new(),
            lag_first: None,
            cursor: None,
        }
    }

    /// Abonnement avec reprise : enregistre le canal **avant** de lire (aucun trou entre rejeu
    /// et direct), puis — avec journal et `after = Some(n)` — relit `read_after(id, n,
    /// replay_max)` et sert les lignes relues **avant** les directs (déduplication par curseur,
    /// amendement #81 lot 3 de ./hub.sdd). Sans journal, ou `after = None`, équivaut à
    /// [`subscribe`](Self::subscribe). Si des lignes ont été purgées entre `n` et la première
    /// conservée, ou si la relecture est tronquée à `replay_max`, le premier `recv` rend
    /// `Err(Lagged(n))` puis le flux continue.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne de lecture du journal.
    pub async fn subscribe_from(
        &self,
        subject: &str,
        id: &SessionId,
        after: Option<u64>,
    ) -> Result<Subscription, LymailleError> {
        let mut subscription = self.subscribe(subject, id);
        let handle = lock(&self.inner.journal).clone();
        if let (Some(handle), Some(after)) = (handle, after) {
            let page = handle.log.read_after(id, Some(after), handle.replay_max).await?;
            subscription.replay = page
                .events
                .iter()
                .map(|logged| (logged.seq, logged.event.clone()))
                .collect();
            if let Some(last) = page.events.last() {
                subscription.cursor = Some(last.seq);
            }
            subscription.lag_first = if page.missed > 0 {
                Some(page.missed)
            } else if page.truncated {
                Some(1)
            } else {
                None
            };
        }
        Ok(subscription)
    }

    /// Ferme le canal de `id` : les abonnés reçoivent [`SubscriptionError::Closed`]. Appelé quand
    /// le gestionnaire retire la session ; libère aussi son `subject` et son curseur de relais.
    pub fn close(&self, id: &SessionId) {
        lock(&self.inner.slots).remove(id.as_str());
        lock(&self.inner.subjects).remove(id.as_str());
        lock(&self.inner.cursor_since).remove(id.as_str());
    }

    /// Diffuse un événement d'hôte `SessionEventKind::Host { kind, payload }` aux abonnés de `id`
    /// avec l'horodatage courant, sans jamais interpréter le `payload`. Sans abonné, l'événement
    /// est abandonné comme les autres ; pas d'audit.
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`, texte `host event invalid`) :
    /// `kind` vide, ou `payload` dont la forme sérialisée dépasse [`HOST_PAYLOAD_MAX`] octets —
    /// rien n'est alors diffusé.
    pub fn publish_host(
        &self,
        id: &SessionId,
        kind: &str,
        payload: serde_json::Value,
    ) -> Result<(), LymailleError> {
        let shape = serde_json::to_string(&payload)
            .map_err(|_| LymailleError::InvalidDefinition(HOST_INVALID.to_owned()))?;
        if kind.is_empty() || shape.len() > HOST_PAYLOAD_MAX {
            return Err(LymailleError::InvalidDefinition(HOST_INVALID.to_owned()));
        }
        let event = Arc::new(SessionEvent {
            session: id.as_str().to_owned(),
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            kind: super::event::SessionEventKind::Host {
                kind: kind.to_owned(),
                payload,
            },
        });
        self.inner.route(id.as_str(), &event);
        Ok(())
    }

    /// Diffuse un événement de délégation propre à miryad (`AutoTurnStarted`, `WatcherDisarmed` —
    /// amendement du 2026-12-07 de ./hub.sdd, DSD `DEC-5` (c), (d) ; `SubagentStarted` — tâche
    /// 0.13.0, ./../driver/launcher.sdd) aux abonnés de `id` avec l'horodatage courant, **par le
    /// même chemin que** [`publish_host`](Self::publish_host) (journal, curseur et relais de
    /// réplique compris). Sans abonné, l'événement est abandonné comme tout autre ; pas d'audit.
    /// `RunInterrupted` n'y passe pas : il arrive par [`emit`](EventSink::emit) (le `RunRegistry`
    /// a le hub pour `EventSink`).
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`, texte `delegation event invalid`) :
    /// toute autre variante, liste `watchers` vide ou de plus de [`DELEGATION_WATCHERS_MAX`]
    /// entrées, identifiant de watcher vide, ou (tâche 0.13.0) identifiant de run, de session ou de
    /// sous-agent vide de `SubagentStarted` — rien n'est alors diffusé.
    pub(crate) fn publish_delegation(
        &self,
        id: &SessionId,
        kind: SessionEventKind,
    ) -> Result<(), LymailleError> {
        if !Self::delegation_kind_is_valid(&kind) {
            return Err(LymailleError::InvalidDefinition(DELEGATION_INVALID.to_owned()));
        }
        let event = Arc::new(SessionEvent {
            session: id.as_str().to_owned(),
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            kind,
        });
        self.inner.route(id.as_str(), &event);
        Ok(())
    }

    /// Diffuse le `TurnEnded` d'échec d'assemblage (`./hub.sdd`, amendement du 2026-12-13, issue
    /// #124) : **par le même chemin que les événements amont** (journal, curseur et relais de
    /// réplique compris). Le `TurnEnded` est construit ici — l'`EventKind::TurnEnded` amont ne
    /// porte pas de champ `code` — avec le texte fixe [`ASSEMBLY_FAILED_TEXT`], le `code` de
    /// l'étape qui a échoué et l'horodatage `at` (horloge du gestionnaire). Le détail de l'erreur
    /// ne quitte jamais le serveur.
    pub(crate) fn publish_assembly_failure(
        &self,
        id: &SessionId,
        turn: u64,
        at: Timestamp,
        code: &'static str,
    ) {
        let event = Arc::new(SessionEvent {
            session: id.as_str().to_owned(),
            at: timestamp_rfc3339(at),
            kind: SessionEventKind::TurnEnded {
                turn,
                outcome: SessionOutcome::Failed,
                response: ASSEMBLY_FAILED_TEXT.to_owned(),
                code: Some(code.to_owned()),
            },
        });
        self.inner.route(id.as_str(), &event);
    }

    /// Diffuse le `TodoChanged` d'une session avec sa liste complète (amendement 0.15.0 de
    /// ../interactive/event.sdd) : l'événement amont `EventKind::TodoChanged` n'a pas de champ
    /// — c'est le sink du module `todo` (../interactive/assemble.rs) qui relit la liste
    /// partagée, masque les textes et publie ici, **par le même chemin que les événements
    /// amont** (journal, curseur et relais de réplique compris). Les textes sont déjà masqués
    /// par l'appelant ; sans abonné, l'événement est abandonné comme tout autre.
    /// Amendement 0.15.0 (`../interactive/assemble.sdd`, `Must` « todo masquée au stockage ») :
    /// seul producteur est le `TodoSink` de l'assemblage, gated sous `workflow` — la méthode
    /// n'est compilée que sous cette feature.
    #[cfg(feature = "workflow")]
    pub(crate) fn publish_todo(&self, id: &SessionId, at: Timestamp, items: Vec<TodoEntry>) {
        let event = Arc::new(SessionEvent {
            session: id.as_str().to_owned(),
            at: timestamp_rfc3339(at),
            kind: SessionEventKind::TodoChanged { items },
        });
        self.inner.route(id.as_str(), &event);
    }

    /// La variante est-elle un événement de délégation valide (`publish_delegation`, `Must` de
    /// ./hub.sdd, amendement du 2026-12-07) ? `AutoTurnStarted` exige une liste `watchers` non
    /// vide, d'au plus [`DELEGATION_WATCHERS_MAX`] entrées, aucune vide ; `WatcherDisarmed` exige
    /// un identifiant non vide ; `SubagentStarted` (tâche 0.13.0, ./../driver/launcher.sdd) exige
    /// un identifiant de run, de session et de sous-agent non vides ; toute autre variante est
    /// refusée.
    fn delegation_kind_is_valid(kind: &SessionEventKind) -> bool {
        match kind {
            SessionEventKind::AutoTurnStarted { watchers } => {
                !watchers.is_empty()
                    && watchers.len() <= DELEGATION_WATCHERS_MAX
                    && watchers.iter().all(|watcher| !watcher.is_empty())
            }
            SessionEventKind::WatcherDisarmed { watcher } => !watcher.is_empty(),
            SessionEventKind::SubagentStarted { run, session, agent } => {
                !run.is_empty() && !session.is_empty() && !agent.is_empty()
            }
            _ => false,
        }
    }

    /// Émetteur lié à la session `id` (DSD `scripts-hote#DEC-7`) : le seul moyen de construire une
    /// [`HostSession`]. Il partage le hub et ne publie que dans `id`, par [`publish_host`](Self::publish_host).
    #[must_use]
    pub fn host_session(&self, id: &SessionId) -> HostSession {
        HostSession::new(id.clone(), self.clone())
    }

    /// Canal de `id`, créé au besoin avec la capacité du hub et le `subject` donné.
    fn slot(&self, id: &SessionId) -> Arc<Slot> {
        let mut slots = lock(&self.inner.slots);
        slots
            .entry(id.as_str().to_owned())
            .or_insert_with(|| {
                let (sender, _) = broadcast::channel(self.inner.capacity);
                Arc::new(Slot { sender })
            })
            .clone()
    }

    /// Attache la couture de relais entre répliques (amendement #81 lot 2 de ./hub.sdd) :
    /// constructeur, à appeler **avant tout clone du hub** et dans un runtime `tokio`. Hors
    /// runtime : `tracing::warn` et le relais reste inactif (la réception ne démarre pas),
    /// jamais de panique. La tâche de lecture ignore les messages dont l'`origin` est la
    /// réplique elle-même, diffuse les événements reçus **sans audit ni re-relais**, traduit
    /// `Missed` en `Lagged(1)` local et remet `Cancel`/`Close` au gestionnaire posé par
    /// [`EventHub::on_command`].
    #[must_use]
    pub fn with_relay(self, relay: Arc<dyn EventRelay>) -> Self {
        let mut incoming = relay.incoming();
        *lock(&self.inner.relay) = Some(relay);
        if tokio::runtime::Handle::try_current().is_err() {
            tracing::warn!("lymaille hub: with_relay called outside a tokio runtime, relay stays inactive");
            return self;
        }
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            while let Some(message) = incoming.recv().await {
                inner.apply_relay_message(&message).await;
            }
            tracing::debug!("lymaille hub: relay incoming stream closed");
        });
        self
    }

    /// Attache la couture de journal (amendement #81 lot 3 de ./hub.sdd) : mêmes règles de
    /// constructeur et de runtime que [`with_relay`](Self::with_relay) (hors runtime : `warn`,
    /// journal inactif). La tâche d'écriture unique vide la file bornée par lots (`batch_max`
    /// événements ou `flush_interval`, une transaction par lot et par session), **puis diffuse
    /// dans l'ordre d'entrée**, chaque événement portant son curseur. Une panne d'écriture ou une
    /// file pleine diffusent sans curseur (`warn`), jamais en bloquant. Avec relais en plus, le
    /// relais reçoit `Cursor(seq)` à la place de l'événement.
    #[must_use]
    pub fn with_log(self, log: SeaEventLog, config: LogConfig) -> Self {
        let config = config.clamped();
        if tokio::runtime::Handle::try_current().is_err() {
            tracing::warn!("lymaille hub: with_log called outside a tokio runtime, journal stays inactive");
            return self;
        }
        let (sender, receiver) = mpsc::channel(config.queue_capacity);
        *lock(&self.inner.journal) = Some(Arc::new(JournalHandle {
            log,
            queue: sender,
            replay_max: config.replay_max,
        }));
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(run_writer(receiver, weak, config));
        self
    }

    /// Le hub porte-t-il un journal ? Le flux SSE n'a besoin que de ce drapeau : avec journal la
    /// ligne `id:` est le curseur, sinon le compteur de la connexion — les deux ne se mélangent
    /// jamais (amendement du 2026-11-14 de ../http/sse.sdd, issue #81 lot 3). Interne à la crate,
    /// hors de l'`Exposes` de ./hub.sdd.
    #[must_use]
    pub(crate) fn has_journal(&self) -> bool {
        lock(&self.inner.journal).is_some()
    }

    /// Remet les commandes `Cancel`/`Close` venues du relais au gestionnaire (appelé une fois
    /// par ./manager.rs à sa création). Une commande sans gestionnaire est abandonnée (`debug`).
    pub fn on_command(&self, handler: Arc<dyn Fn(RelayCommand) + Send + Sync>) {
        *lock(&self.inner.on_command) = Some(handler);
    }

    /// Publie `Cancel` pour `id` vers le relais (annulation demandée aux autres répliques).
    /// Sans relais : sans effet.
    pub fn request_cancel(&self, id: &SessionId) {
        self.inner.publish_command(RelayBody::Cancel, id);
    }

    /// Publie `Close` pour `id` vers le relais (fermeture demandée aux autres répliques).
    /// Sans relais : sans effet.
    pub fn request_close(&self, id: &SessionId) {
        self.inner.publish_command(RelayBody::Close, id);
    }
}

impl EventSink for EventHub {
    /// Reçoit un événement amont : erreur de script d'abord poussée à l'audit depuis l'événement
    /// complet, puis miroir typé diffusé sans attendre. Aucun abonné → l'événement est abandonné
    /// et le canal sans abonné est libéré ; `SendError` ignoré ; jamais de blocage ni de panique.
    fn emit(&self, event: Event) {
        if let (Some(audit), EventKind::Script(record)) = (&self.inner.audit, &event.kind)
            && record.error.is_some()
        {
            match lock(&self.inner.subjects).get(event.session.as_str()) {
                Some(subject) => audit.record(subject, &event),
                None => {
                    // Sans `subject`, l'audit n'a pas d'auteur à porter à la ligne : la
                    // trace ne cite que la panne, jamais un contenu d'événement.
                    tracing::warn!("lymaille hub: script error not audited, session not registered");
                }
            }
        }
        let shared = Arc::new(SessionEvent::from(&event));
        self.inner.route(event.session.as_str(), &shared);
    }
}

impl Inner {
    /// Diffuse une trame au canal de `session` : sans abonné, la trame est abandonnée et le
    /// canal libéré (`Must not` de ./hub.sdd : retenir des événements sans abonné) ; `send`
    /// n'attend jamais et `SendError` est ignoré. Rend `true` si la trame a atteint un canal avec
    /// abonné (diffusion effective : seul cas où l'appelant retient son curseur).
    fn deliver(&self, session: &str, frame: Frame) -> bool {
        let mut slots = lock(&self.slots);
        let Some(slot) = slots.get(session) else {
            return false;
        };
        if slot.sender.receiver_count() == 0 {
            self.evict_without_subscribers(&mut slots, session);
            return false;
        }
        let _sent = slot.sender.send(frame);
        true
    }

    /// Marque une session dont le dernier abonné local est parti : son canal est libéré
    /// (`Must not` de ./hub.sdd : retenir des événements sans abonné) **et** son dernier curseur
    /// diffusé retiré — le prochain abonné repart de `seq − 1` sur le premier `Cursor` reçu,
    /// sans rejeu périmé (arbitrage du 2026-11-16 de ./hub.sdd, issue #81 lot 3). Le verrou de
    /// `slots` est détenu par l'appelant ; aucun chemin ne verrouille `slots` sous le verrou de
    /// `cursor_since`, l'ordre d'acquisition est sûr.
    fn evict_without_subscribers(
        &self,
        slots: &mut MutexGuard<'_, HashMap<String, Arc<Slot>>>,
        session: &str,
    ) {
        slots.remove(session);
        lock(&self.cursor_since).remove(session);
    }

    /// Publie un événement local vers le relais s'il y en a un : la forme sérialisée dépasse
    /// [`RELAY_EVENT_MAX`] → `Missed` à la place de l'événement (les abonnés des autres répliques
    /// verront `Lagged(1)` et reliront l'historique). Une forme infalsifiable ne se présente pas
    /// (`SessionEvent` est une valeur JSON) ; si elle se présentait, le message est abandonné.
    fn relay_event(&self, event: &Arc<SessionEvent>) {
        let Some(relay) = lock(&self.relay).clone() else {
            return;
        };
        let body = match serde_json::to_vec(&**event) {
            Ok(shape) if shape.len() > RELAY_EVENT_MAX => RelayBody::Missed,
            Ok(_shape) => RelayBody::Event(Box::new((**event).clone())),
            Err(_error) => {
                tracing::warn!("lymaille hub: event not relayed (serialization failed)");
                return;
            }
        };
        relay.publish(RelayMessage {
            origin: self.origin.clone(),
            session: event.session.clone(),
            body,
        });
    }

    /// Publie une commande de session vers le relais (sans relais : sans effet).
    fn publish_command(&self, body: RelayBody, id: &SessionId) {
        let Some(relay) = lock(&self.relay).clone() else {
            return;
        };
        relay.publish(RelayMessage {
            origin: self.origin.clone(),
            session: id.as_str().to_owned(),
            body,
        });
    }

    /// Route un événement converti : avec journal, il entre dans la file bornée de la tâche
    /// d'écriture (qui persistera puis diffusera avec curseur) — file pleine, diffusion sans
    /// curseur et `warn`, jamais d'attente ; sans journal, diffusion immédiate sans curseur puis
    /// relais de l'événement (comportement lot 2).
    fn route(&self, session: &str, event: &Arc<SessionEvent>) {
        if let Some(handle) = lock(&self.journal).clone() {
            let pending = PendingEvent {
                session: session.to_owned(),
                event: Arc::clone(event),
            };
            if let Err(error) = handle.queue.try_send(pending) {
                let dropped = match error {
                    mpsc::error::TrySendError::Full(dropped) => {
                        tracing::warn!("lymaille hub: journal queue full, event delivered without a cursor");
                        dropped
                    }
                    mpsc::error::TrySendError::Closed(dropped) => {
                        tracing::warn!(
                            "lymaille hub: journal queue closed, event delivered without a cursor"
                        );
                        dropped
                    }
                };
                let _delivered = self.deliver(&dropped.session, Frame::Event(dropped.event, None));
                self.relay_missed(&dropped.session);
            }
            return;
        }
        self.deliver(session, Frame::Event(Arc::clone(event), None));
        self.relay_event(event);
    }

    /// Publie `Cursor(seq)` vers le relais s'il y en a un (amendement #81 lot 3 : avec journal,
    /// le relais ne transporte plus que le curseur, jamais l'événement).
    fn relay_cursor(&self, session: &str, seq: u64) {
        let Some(relay) = lock(&self.relay).clone() else {
            return;
        };
        relay.publish(RelayMessage {
            origin: self.origin.clone(),
            session: session.to_owned(),
            body: RelayBody::Cursor(seq),
        });
    }

    /// Publie `Missed` pour `session` vers le relais s'il y en a un (arbitrage du 2026-11-16 de
    /// ./hub.sdd, issue #81 lot 3) : file pleine ou panne d'écriture, les autres répliques
    /// voient `Lagged(1)` et le client relit l'historique. Jamais le wildcard `"*"` : seule la
    /// session concernée est signalée.
    fn relay_missed(&self, session: &str) {
        let Some(relay) = lock(&self.relay).clone() else {
            return;
        };
        relay.publish(RelayMessage {
            origin: self.origin.clone(),
            session: session.to_owned(),
            body: RelayBody::Missed,
        });
    }

    /// Mémorise le dernier curseur **effectivement diffusé** par cette réplique pour `session`
    /// (point de reprise des lectures du journal déclenchées par le relais). N'est appelé qu'après
    /// une diffusion à un abonné local : une session sans abonné ne retient aucun curseur
    /// (arbitrage du 2026-11-16 de ./hub.sdd, issue #81 lot 3).
    fn note_cursor(&self, session: &str, seq: u64) {
        let mut since = lock(&self.cursor_since);
        let entry = since.entry(session.to_owned()).or_insert(0);
        *entry = (*entry).max(seq);
    }

    /// Dernier curseur diffusé pour `session` (`None` si aucun).
    fn last_cursor(&self, session: &str) -> Option<u64> {
        lock(&self.cursor_since).get(session).copied()
    }

    /// La session a-t-elle un abonné local (le message `Cursor` du relais ne déclenche aucune
    /// lecture sinon) ?
    fn has_local_subscriber(&self, session: &str) -> bool {
        let mut slots = lock(&self.slots);
        let Some(slot) = slots.get(session) else {
            // Pas de canal : aucun curseur ne doit subsister (course « dernier abonné parti »
            // entre la diffusion et la mémorisation du curseur), purge défensive.
            lock(&self.cursor_since).remove(session);
            return false;
        };
        if slot.sender.receiver_count() == 0 {
            self.evict_without_subscribers(&mut slots, session);
            return false;
        }
        true
    }

    /// Traite un message **venu d'une autre réplique** : le message de la réplique elle-même est
    /// ignoré (aucune boucle) ; un `Event` est diffusé localement **sans audit** (l'audit
    /// appartient à la réplique émettrice) et **sans re-relais** ; `Missed` devient `Lagged(1)`
    /// pour les abonnés locaux (wildcard `*` : toutes les sessions) ; `Cancel`/`Close` sont remis
    /// au gestionnaire ; `Cursor(seq)` (lot 3) déclenche une lecture du journal **si** la session
    /// a un abonné local — depuis le dernier curseur diffusé ici, sinon depuis `seq − 1` (une
    /// réplique neuve ne rejoue pas l'historique) — et diffuse ce qui manque.
    async fn apply_relay_message(&self, message: &RelayMessage) {
        if message.origin == self.origin {
            return;
        }
        match &message.body {
            RelayBody::Event(event) => {
                self.deliver(&message.session, Frame::Event(Arc::new((**event).clone()), None));
            }
            RelayBody::Missed => {
                if message.session == ALL_SESSIONS {
                    let mut slots = lock(&self.slots);
                    slots.retain(|session, slot| {
                        if slot.sender.receiver_count() == 0 {
                            // Le dernier abonné local est parti : même purge que partout
                            // ailleurs (canal et curseur de reprise, arbitrage du 2026-11-16).
                            lock(&self.cursor_since).remove(session);
                            return false;
                        }
                        let _sent = slot.sender.send(Frame::Lagged(1));
                        true
                    });
                } else {
                    self.deliver(&message.session, Frame::Lagged(1));
                }
            }
            RelayBody::Cancel => {
                let Some(id) = SessionId::new(&message.session) else {
                    tracing::warn!("lymaille hub: relay command with an unusable session identifier ignored");
                    return;
                };
                self.dispatch_command(RelayCommand::Cancel(id));
            }
            RelayBody::Close => {
                let Some(id) = SessionId::new(&message.session) else {
                    tracing::warn!("lymaille hub: relay command with an unusable session identifier ignored");
                    return;
                };
                self.dispatch_command(RelayCommand::Close(id));
            }
            RelayBody::Cursor(sequence) => {
                let Some(handle) = lock(&self.journal).clone() else {
                    tracing::debug!("lymaille hub: relay cursor ignored without a journal");
                    return;
                };
                if !self.has_local_subscriber(&message.session) {
                    tracing::debug!("lymaille hub: relay cursor without a local subscriber, no journal read");
                    return;
                }
                let Some(id) = SessionId::new(&message.session) else {
                    tracing::warn!("lymaille hub: relay cursor with an unusable session identifier ignored");
                    return;
                };
                // Reprise : depuis le dernier curseur diffusé ici, sinon juste avant le curseur
                // reçu (une réplique neuve ne relit pas l'historique de la session).
                let since = self
                    .last_cursor(&message.session)
                    .unwrap_or_else(|| sequence.saturating_sub(1));
                let after = Some(since);
                // Verrou C-TESTS de ./hub.sdd (2026-11-17) : le point de départ réellement
                // passé à `read_after` est observable en test — jamais depuis 0, depuis `seq − 1`.
                tracing::debug!(
                    after = ?after,
                    "lymaille hub: relay cursor replay from journal"
                );
                match handle.log.read_after(&id, after, handle.replay_max).await {
                    Ok(page) => {
                        for logged in page.events {
                            if logged.seq <= since {
                                continue;
                            }
                            let delivered = self.deliver(
                                &message.session,
                                Frame::Event(Arc::new(logged.event), Some(logged.seq)),
                            );
                            if delivered {
                                self.note_cursor(&message.session, logged.seq);
                            }
                        }
                    }
                    Err(_error) => {
                        tracing::warn!("lymaille hub: relay cursor journal read failed, nothing replayed");
                    }
                }
            }
        }
    }

    /// Remet une commande au gestionnaire posé par [`EventHub::on_command`] ; sans gestionnaire,
    /// la commande est abandonnée (`debug`).
    fn dispatch_command(&self, command: RelayCommand) {
        if let Some(handler) = lock(&self.on_command).as_ref().cloned() {
            handler(command);
        } else {
            tracing::debug!("lymaille hub: relay command dropped, no command handler");
        }
    }
}

/// Abonnement à la file d'une session, rendu par [`EventHub::subscribe`] ou
/// [`EventHub::subscribe_from`].
#[derive(Debug)]
pub struct Subscription {
    receiver: broadcast::Receiver<Frame>,
    /// Lignes relues du journal à servir avant le direct (`subscribe_from`, lot 3).
    replay: VecDeque<(u64, SessionEvent)>,
    /// `Lagged` à rendre au premier `recv` (lignes purgées ou rejeu tronqué, lot 3).
    lag_first: Option<u64>,
    /// Dernier curseur servi : les directs de curseur inférieur ou égal sont ignorés
    /// (déduplication entre rejeu et direct, `Must not` de ./hub.sdd).
    cursor: Option<u64>,
}

impl Subscription {
    /// Rend l'événement suivant de sa session, avec son curseur du journal (`None` sans journal
    /// ou quand la panne d'écriture l'a privé de curseur — amendement #81 lot 3 de ./hub.sdd).
    ///
    /// # Errors
    ///
    /// [`SubscriptionError::Lagged`] si la file a débordé (n événements perdus), si un `Missed`
    /// est venu du relais, ou au premier `recv` d'une reprise avec lignes purgées ou rejeu
    /// tronqué ; [`SubscriptionError::Closed`] si le canal a été fermé par [`EventHub::close`]
    /// ou retiré.
    pub async fn recv_cursor(&mut self) -> Result<(Option<u64>, SessionEvent), SubscriptionError> {
        loop {
            if let Some(missed) = self.lag_first.take() {
                return Err(SubscriptionError::Lagged(missed));
            }
            if let Some((seq, event)) = self.replay.pop_front() {
                self.cursor = Some(self.cursor.unwrap_or(0).max(seq));
                return Ok((Some(seq), event));
            }
            match self.receiver.recv().await {
                Ok(Frame::Event(shared, Some(seq))) => {
                    if self.cursor.is_some_and(|last| seq <= last) {
                        continue; // déjà servi par le rejeu : déduplication par curseur
                    }
                    self.cursor = Some(seq);
                    return Ok((Some(seq), (*shared).clone()));
                }
                Ok(Frame::Event(shared, None)) => return Ok((None, (*shared).clone())),
                Ok(Frame::Lagged(missed)) => Err(SubscriptionError::Lagged(missed))?,
                Err(broadcast::error::RecvError::Lagged(n)) => Err(SubscriptionError::Lagged(n))?,
                Err(broadcast::error::RecvError::Closed) => Err(SubscriptionError::Closed)?,
            }
        }
    }

    /// Rend l'événement suivant de sa session, curseur ignoré.
    ///
    /// # Errors
    ///
    /// [`SubscriptionError::Lagged`] si la file a débordé (n événements perdus), ou si un
    /// `Missed` est venu du relais (« des événements ont pu être manqués », 1 au minimum —
    /// amendement #81 lot 2 de ./hub.sdd) ; [`SubscriptionError::Closed`] si le canal a été
    /// fermé par [`EventHub::close`] ou retiré.
    pub async fn recv(&mut self) -> Result<SessionEvent, SubscriptionError> {
        self.recv_cursor().await.map(|(_cursor, event)| event)
    }
}

/// Rupture d'un abonnement : la file a débordé (n événements perdus) ou le canal est fermé.
/// Signal d'état du canal, pas une erreur applicative : pas de code `MRD-*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionError {
    /// n événements ont été perdus pendant que l'abonné ne lisait pas.
    Lagged(u64),
    /// Le canal est fermé ([`EventHub::close`] ou session retirée).
    Closed,
}

/// Verrou d'une table de l'hub : un verrou empoisonné est récupéré — l'état est un `HashMap`
/// simple qui ne peut pas rester à demi écrit.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Tâche d'écriture unique du journal (amendement #81 lot 3 de ./hub.sdd) : vide la file bornée
/// par lots (`batch_max` événements ou `flush_interval`), écrit une transaction par lot et par
/// session, puis **diffuse dans l'ordre d'entrée** chaque événement avec son curseur. Panne
/// d'écriture : le lot part sans curseur et `warn`, le flux continue. Le `Weak` évite de retenir
/// l'`Inner` — le hub clos arrête la tâche (le `sender` meurt avec lui).
async fn run_writer(
    mut receiver: mpsc::Receiver<PendingEvent>,
    weak: std::sync::Weak<Inner>,
    config: LogConfig,
) {
    loop {
        let Some(first) = receiver.recv().await else {
            return;
        };
        let mut batch = vec![first];
        while batch.len() < config.batch_max {
            match tokio::time::timeout(config.flush_interval, receiver.recv()).await {
                Ok(Some(next)) => batch.push(next),
                _ => break,
            }
        }
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let Some(handle) = lock(&inner.journal).clone() else {
            return;
        };
        let mut cursors: HashMap<usize, u64> = HashMap::new();
        let mut by_session: HashMap<&str, Vec<usize>> = HashMap::new();
        for (index, item) in batch.iter().enumerate() {
            by_session.entry(item.session.as_str()).or_default().push(index);
        }
        for (session, indices) in by_session {
            let events: Vec<SessionEvent> = indices
                .iter()
                .filter_map(|index| batch.get(*index))
                .map(|item| (*item.event).clone())
                .collect();
            let Some(id) = SessionId::new(session) else {
                continue; // texte inutilisable : diffusion sans curseur, rien à journaliser
            };
            match handle.log.append(&id, &events, chrono::Utc::now()).await {
                Ok(sequences) => {
                    for (index, sequence) in indices.iter().zip(sequences) {
                        cursors.insert(*index, sequence);
                    }
                }
                Err(_error) => {
                    tracing::warn!("lymaille hub: journal write failed, lot delivered without cursors");
                    // Un `Missed` par session du lot en panne : les autres répliques voient
                    // `Lagged(1)` (arbitrage du 2026-11-16 de ./hub.sdd).
                    inner.relay_missed(session);
                }
            }
        }
        for (index, item) in batch.iter().enumerate() {
            let cursor = cursors.get(&index).copied();
            let delivered = inner.deliver(&item.session, Frame::Event(Arc::clone(&item.event), cursor));
            if let Some(sequence) = cursor {
                // Curseur retenu seulement après diffusion effective à un abonné local.
                if delivered {
                    inner.note_cursor(&item.session, sequence);
                }
                inner.relay_cursor(&item.session, sequence);
            }
        }
        // Fin de diffusion du lot (`hub.sdd`, Must « journal batch delivered », case Q5) : seule condition
        // observable de fin de diffusion pour les tests. Le nombre seul, jamais le contenu.
        tracing::debug!(events = batch.len(), "lymaille hub: journal batch delivered");
    }
}

// ── Relais entre répliques (amendement #81 lot 2 de ./hub.sdd, DSD `DEC-31`) ──

/// Couture de relais entre répliques (implémentation partagée : `./pg_relay.rs`).
pub trait EventRelay: Send + Sync {
    /// Dépose un message vers les autres répliques : **synchrone, sans attente, infaillible**
    /// (file bornée interne ; débordement → abandon du message et `tracing::warn`, comme
    /// [`EventHub::emit`]).
    fn publish(&self, message: RelayMessage);

    /// Le flux des messages **venus des autres répliques**. Appelé une fois par
    /// [`EventHub::with_relay`] ; un relais appelé deux fois rend un récepteur déjà clos.
    fn incoming(&self) -> mpsc::Receiver<RelayMessage>;
}

/// Message de relais : la réplique d'origine, la session concernée et le corps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelayMessage {
    /// Identifiant de la réplique émettrice (UUID v4 tiré à [`EventHub::new`]). Un `Missed`
    /// de reconnexion (`./pg_relay.rs`) porte la chaîne vide.
    pub origin: String,
    /// Session concernée ; `"*"` pour un `Missed` global.
    pub session: String,
    /// Ce que la réplique émettrice demande de propager.
    pub body: RelayBody,
}

/// Corps d'un message de relais.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RelayBody {
    /// Un événement à diffuser localement (sans audit ni re-relais). Boxé : la variante amont
    /// `Skill` fait dépasser le seuil de `large_enum_variant` (tâche 0.9.0 de ./hub.sdd) ; la forme
    /// JSON est inchangée (serde traite `Box<T>` comme `T`).
    Event(Box<SessionEvent>),
    /// Curseur du journal (lot 3 — sans journal, ignoré).
    Cursor(u64),
    /// Des événements ont pu être manqués pour cette session (`session = "*"` : toutes).
    Missed,
    /// Annulation demandée pour la session.
    Cancel,
    /// Fermeture demandée pour la session.
    Close,
}

/// Commande de session reçue du relais, remise au gestionnaire par `on_command`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayCommand {
    /// Un tour a été annulé à distance.
    Cancel(SessionId),
    /// La session a été fermée à distance.
    Close(SessionId),
}

#[cfg(test)]
pub(crate) mod tests;
