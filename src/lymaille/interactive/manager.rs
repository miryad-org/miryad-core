//! Gestion du cycle de vie des sessions interactives — socle commun REST+SSE et Matrix
//! (`src/lymaille/interactive/manager.sdd`).
//!
//! Le `SessionManager` est le **socle commun** que les canaux appellent sans logique propre
//! (DSD `FR-11`, `DEC-6`) : ouvrir (nature portée par le type du contexte, `DEC-28`), envoyer,
//! suivre les événements par le hub, annuler, reprendre, fermer. Une session ne persiste que le
//! `subject` de son utilisateur ; le principal est reconstruit en base à **chaque appel**
//! (`../identity.sdd`, DSD `DEC-3`). Au plus un tour actif par session et par processus
//! (`TurnGate` de `lymaille`, `try_begin` dans `send`) ; aucun conflit inter-processus n'est
//! détecté (`session#DEC-1` de `lymaille`, dernier `save` gagne) — la crate cible un déploiement
//! mono-réplique, plusieurs répliques exigeraient de l'affinité de session. Un tour est une tâche
//! `tokio` **détachée** de la requête qui l'a lancé : fermer le client SSE n'annule pas le tour.
//!
//! L'assemblage (`./assemble.rs`) est refait à **chaque tour** dans la tâche du tour : le jeton
//! `forward` d'un tour n'y vit que pendant ce tour, jamais dans la mémoire du gestionnaire. La
//! colonne `context` de la ligne de session est posée à l'ouverture et **immuable** depuis : le
//! `save` du state par les tours met `state`/`kind`/`updated_at` à jour et ne l'écrit jamais
//! (`DEC-28`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use sea_orm::ConnectionTrait;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::Query;
use zeroize::Zeroizing;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentRef;
use ::lymaille::AgentStore as _;
use ::lymaille::CancelHandle;
use ::lymaille::ContextStore as _;
use ::lymaille::ContextType;
use ::lymaille::ImageData;
use ::lymaille::Redactor;
use ::lymaille::SessionError;
use ::lymaille::SessionFilter;
use ::lymaille::SessionId;
use ::lymaille::SessionIndex as _;
use ::lymaille::SessionKind;
use ::lymaille::SessionState;
use ::lymaille::SessionStore as _;
use ::lymaille::SessionSummary;
use ::lymaille::ToolsetContext;
use ::lymaille::ToolsetStore as _;
use ::lymaille::TurnGate;
use ::lymaille::TurnId;
use ::lymaille::select_toolsets;

use crate::lymaille::error::LymailleError;
use crate::lymaille::identity::CallerPrincipal;
use crate::lymaille::identity::IdKind;
use crate::lymaille::identity::Identity;
use crate::lymaille::identity::classify;
use crate::lymaille::resource_module::ResourceRegistry;
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;

use super::assemble::AssembleDeps;
#[cfg(feature = "workflow")]
use super::assemble::AssembledSession;
use super::assemble::assemble_external;
use super::assemble::assemble_session;
use super::assemble::assemble_turn;
use super::assemble::complete_context_toolsets;
use super::assemble::redactor_externe;
use super::event::SessionEventKind;
use super::external::ExternalEntry;
use super::external::appliquer_transcription;
use super::hub::EventHub;
use super::hub::RelayCommand;
use super::hub::Subscription;

/// Table des sessions, nom complet (`../migration.rs`) — le gestionnaire y pose et relit la
/// colonne `context`, que le store de sessions n'écrit jamais.
const SESSIONS_TABLE: &str = "miryad_lymaille_sessions";
/// Table des contextes privés (`../migration.rs`) — lecture de `context_type` au propriétaire.
const USER_CONTEXTS_TABLE: &str = "miryad_lymaille_user_contexts";
/// Table des contextes du catalogue (`../migration.rs`) — lecture de `context_type`.
const CATALOG_CONTEXTS_TABLE: &str = "miryad_lymaille_catalog_contexts";
/// Table des types de contexte (`../migration.rs`) — nature, agent par défaut, agents autorisés.
const CATALOG_CONTEXT_TYPES_TABLE: &str = "miryad_lymaille_catalog_context_types";
/// Table des types de contexte privés du propriétaire (`../migration.rs`, amendement 0.11.0
/// `DEC-39`) — lecture à l'ouverture d'un contexte personnel dont le `context_type` est de nom
/// `Private` (ressource `lymaille_context_types`, `../definitions/private_context_type.rs`).
const USER_CONTEXT_TYPES_TABLE: &str = "miryad_lymaille_user_context_types";

/// Texte de `NotFound` des sessions : absent et invisible rendent le **même** texte, l'existence
/// d'une session d'un autre n'est jamais révélée (`Must not` de `./manager.sdd`).
const SESSION_NOT_FOUND: &str = "session not found";
/// Texte de `NotFound` des contextes à l'ouverture — même indiscernabilité (absent ou invisible).
const CONTEXT_NOT_FOUND: &str = "context not found";
/// Texte de `Forbidden` d'un agent hors de l'ensemble autorisé du type (`MRD-LYMAILLE-002`,
/// AC-19 de la DSD) — l'agent retenu n'appartient pas à `allowed_agents` ou n'a pas la nature
/// du type.
const AGENT_NOT_ALLOWED: &str = "agent not allowed for this context type";
/// Texte fixe du refus d'un tour sur une session externe (`./external.sdd`) : `send`,
/// `send_with_images`, `send_auto` et la reprise sont refusés à ce message — jamais d'autre
/// texte, jamais de révélation de l'état de la session.
const EXTERNAL_NO_TURNS: &str = "external session does not accept turns";

/// Limites appliquées par le gestionnaire (`Must` de `./manager.sdd` : déchargement mémoire après
/// `idle_ttl`, défaut 30 min). Amendement du 2026-12-13 (issue #126, DSD `DEC-37`) : le plafond de
/// sessions ouvertes (`max_open_per_user`) est retiré — aucune limite au nombre de sessions
/// ouvertes par utilisateur.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Inactivité au-delà de laquelle la session est déchargée de la mémoire (jamais de l'état
    /// persisté). Verrou et déchargement **par processus** (limite mono-réplique de la spec).
    pub idle_ttl: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            idle_ttl: Duration::from_mins(30),
        }
    }
}

/// Ce que l'application fournit au gestionnaire : l'attirail d'assemblage (connexion, hub,
/// lecteurs de ressources, secrets, horloge, hôte optionnel, coutures de test), le verrou de
/// tour et les limites.
pub struct ManagerDeps {
    /// Dependances d'assemblage (`./assemble.rs`) — le moteur d'une session est assemblé à chaque
    /// tour avec elles.
    pub assemble: AssembleDeps,
    /// Verrou des tours actifs, partagé par toutes les sessions (`lymaille`).
    pub gate: TurnGate,
    /// Porte de tour **partagée** (`../turn_lock.sdd`, amendement #81 lot 1, DSD `DEC-31`) :
    /// `None` par défaut — porte locale seule, comportement inchangé. L'application y met
    /// `pg_turn_lock(..)` quand la base est PostgreSQL ; `send` prend alors un second permis,
    /// et le jeton de perte de bail de ce permis traverse l'assemblage (`./assemble.rs`).
    pub turn_lock: Option<Arc<dyn ::lymaille::TurnLock>>,
    /// Déchargement mémoire (`idle_ttl`). Amendement du 2026-12-13 (issue #126) : plus de plafond
    /// de sessions ouvertes.
    pub limits: Limits,
}

impl ManagerDeps {
    /// Deps de production : assemblage `AssembleDeps::new`, verrou neuf, porte partagée **absente**
    /// (comportement mono-réplique inchangé), limites par défaut.
    #[must_use]
    pub fn new(
        db: sea_orm::DatabaseConnection,
        readers: Arc<ResourceRegistry>,
        secrets: Arc<dyn SecretResolver>,
        hub: Arc<EventHub>,
    ) -> Self {
        Self {
            assemble: AssembleDeps::new(db, readers, secrets, hub),
            gate: TurnGate::new(),
            turn_lock: None,
            limits: Limits::default(),
        }
    }

    /// Attache la porte de tour partagée (`./manager.sdd`, amendement #81 lot 1) : l'application
    /// y met `pg_turn_lock(..)` de `../turn_lock.sdd` quand la base est PostgreSQL.
    #[must_use]
    pub fn with_turn_lock(mut self, lock: Arc<dyn ::lymaille::TurnLock>) -> Self {
        self.turn_lock = Some(lock);
        self
    }
}

/// La session rendue par `open` et `resume` : identifiant opaque, nature résolue, agent retenu,
/// contexte persisté, et les avis de provenance de la reprise (`OI-8`).
#[derive(Debug, Clone)]
pub struct SessionHandle {
    /// Identifiant opaque de la session (UUID v4 à l'ouverture).
    pub id: SessionId,
    /// Nature résolue à l'ouverture — portée par le type du contexte (`DEC-28`), jamais demandée.
    pub kind: SessionKind,
    /// Agent retenu (`agent` explicite ou `default_agent` du type).
    pub agent_id: String,
    /// Contexte sur lequel la session est ouverte — colonne immuable de la ligne.
    pub context: String,
    /// Avis de provenance de la reprise (empreinte ou version changée) ; vide à l'ouverture.
    pub notices: Vec<String>,
}

/// Erreur **classifiée** d'un envoi d'images (amendement 0.11.0, ./manager.sdd) : le refus des
/// contrôles d'image (`check_images` — identifiant fixe de `lymaille`, jamais d'octet) est
/// distingué de toute autre erreur (session, permis, assemblage, store). La route des messages
/// (`../http/routes.rs`) en tire son contrat : un refus des contrôles d'image sort en `422`
/// portant son identifiant, toute autre erreur — assemblage compris — sort à texte fixe
/// (`Scenario` « une panne d'assemblage d'un envoi avec image ne sort pas vers le client »).
#[derive(Debug)]
pub(crate) enum SendImagesError {
    /// Refus des contrôles d'image (`check_images`) — identifiant fixe de `lymaille`.
    Refus(String),
    /// Toute autre erreur (session, permis, assemblage, store) — rendue telle quelle par les
    /// chemins publics aplatis ([`SendImagesError::aplatir`]).
    Autre(LymailleError),
}

impl From<LymailleError> for SendImagesError {
    fn from(error: LymailleError) -> Self {
        Self::Autre(error)
    }
}

impl SendImagesError {
    /// Aplatit la classification en `LymailleError` (chemins publics [`SessionManager::send`],
    /// [`SessionManager::send_auto`] et [`SessionManager::send_with_images`]) : le refus redevient
    /// `InvalidDefinition` à son identifiant fixe, comme avant la classification.
    fn aplatir(self) -> LymailleError {
        match self {
            Self::Refus(identifiant) => LymailleError::InvalidDefinition(identifiant),
            Self::Autre(error) => error,
        }
    }
}

/// Mémoire d'une session ouverte : l'anse d'annulation du tour courant (publiée dès que le moteur
/// est assemblé), le drapeau d'annulation demandée avant cette publication, et l'instant du
/// dernier usage pour le déchargement `idle_ttl`.
struct Entry {
    cancel: Mutex<Option<CancelHandle>>,
    cancel_requested: AtomicBool,
    last_used: AtomicU64,
}

impl Entry {
    fn new(now_ms: u64) -> Self {
        Self {
            cancel: Mutex::new(None),
            cancel_requested: AtomicBool::new(false),
            last_used: AtomicU64::new(now_ms),
        }
    }
}

struct Inner {
    deps: ManagerDeps,
    identity: Identity,
    turns: Mutex<Table>,
    /// Verrous par session des sessions externes (`./external.sdd`, Must 0.14.0) :
    /// sérialisation de `external_record` et `external_run_pad` d'une même session — un
    /// enregistrement demandé pendant un pad attend sa fin, aucune entrée n'est perdue. Le
    /// verrou est async : il est tenu à travers le chargement, le masquage et la sauvegarde.
    /// Les références sont faibles : une entrée ne survit pas au dernier verrou tenu ou attendu.
    externals: Mutex<HashMap<SessionId, Weak<tokio::sync::Mutex<()>>>>,
    /// Sérialisation de [`SessionManager::tick_once`] (`Must` (c) de ./manager.sdd, amendement du
    /// 2026-12-07) : une session épinglée n'est jamais avancée deux fois en parallèle.
    #[cfg(feature = "workflow")]
    advance_lock: tokio::sync::Mutex<()>,
    /// L'anse de la tâche d'avance unique par processus (`Must` (c) de ./manager.sdd) : interrompue
    /// quand le dernier clone du gestionnaire tombe ([`Drop`] ci-dessous) ; `None` sans table des
    /// pilotes ni runtime courant.
    #[cfg(feature = "workflow")]
    advance_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Le dernier clone du gestionnaire tombe : la tâche d'avance est interrompue (`Must` (c) de
/// ./manager.sdd, amendement du 2026-12-07). La tâche s'arrête aussi d'elle-même quand son `Weak`
/// ne se promeut plus — les deux voies convergent vers la même fin.
#[cfg(feature = "workflow")]
impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(handle) = lock(&self.advance_task).take() {
            handle.abort();
        }
    }
}

/// Mémoire des sessions ouvertes de ce processus : entrées par session (annulation, dernier
/// usage) — les sessions fermées ou déchargées ne comptent plus — et marques de fermeture : une
/// session `close`ée rend le même `NotFound` qu'une session absente jusqu'à une `resume`
/// (`Scenario` « fermer libère la session » de ./manager.sdd). Amendement du 2026-12-13 (issue
/// #126, DSD `DEC-37`) : aucun plafond de sessions ouvertes, la table ne compte plus par sujet.
/// Mono-réplique : la table ne dit rien des autres processus (`session#DEC-1` de `lymaille`).
#[derive(Default)]
struct Table {
    by_id: HashMap<SessionId, (String, Arc<Entry>)>,
    closed: HashSet<SessionId>,
}

impl Table {
    /// Enregistre l'usage de la session `id` par `subject` : rend son entrée (créée si needed)
    /// et date son dernier usage.
    fn touch(&mut self, subject: &str, id: &SessionId, now_ms: u64) -> Arc<Entry> {
        let entry = self
            .by_id
            .entry(id.clone())
            .or_insert_with(|| (subject.to_owned(), Arc::new(Entry::new(now_ms))))
            .1
            .clone();
        entry.last_used.store(now_ms, Ordering::SeqCst);
        entry
    }

    /// Décharge une session de la mémoire (fermeture) et la marque fermée : `send` rend dès lors
    /// le même `NotFound` qu'une session absente, jusqu'à une reprise. L'état persisté demeure.
    fn close(&mut self, id: &SessionId) {
        let _removed: Option<(String, Arc<Entry>)> = self.by_id.remove(id);
        let _closed = self.closed.insert(id.clone());
    }

    /// Une session fermée (non encore reprise) dans ce processus.
    fn is_closed(&self, id: &SessionId) -> bool {
        self.closed.contains(id)
    }

    /// Reprise : la marque de fermeture est levée, la session accepte de nouveau des tours
    /// (l'état persisté relisu la rend disponible « à la demande », ./manager.sdd).
    fn reopen(&mut self, id: &SessionId) {
        let _gone = self.closed.remove(id);
    }

    /// Déchargement `idle_ttl` : les sessions inactives depuis le plafond quittent la mémoire,
    /// jamais un tour en cours (`Must` de `./manager.sdd` ; verrou et déchargement par
    /// processus — limite mono-réplique). Amendement du 2026-12-07 (`Must` (b)) : une session
    /// **épinglée** est exempte en plus ; les sessions déchargées sont rendues, pour que
    /// l'appelant oublie leur pilote (`forget`).
    fn sweep(
        &mut self,
        gate: &TurnGate,
        now_ms: u64,
        idle_ttl_ms: u64,
        is_pinned: &dyn Fn(&SessionId) -> bool,
    ) -> Vec<SessionId> {
        let mut dechargees = Vec::new();
        self.by_id.retain(|id, (_, entry)| {
            let idle_ms = now_ms.saturating_sub(entry.last_used.load(Ordering::SeqCst));
            if idle_ms < idle_ttl_ms || gate.is_active(id) || is_pinned(id) {
                return true;
            }
            dechargees.push(id.clone());
            false
        });
        dechargees
    }
}

/// Une conversation listée avec son contexte et sa date de dernière activité
/// (`./manager.sdd`, amendement du 2026-12-13, issue #114) — rendue par
/// [`SessionManager::list_entries`], lue par `../http/routes.sdd`.
pub(crate) struct ListedConversation {
    /// Le résumé expurgé de la session.
    pub summary: SessionSummary,
    /// Le contexte de la session (vide sans contexte).
    pub context: String,
    /// La date de dernière activité (colonne `updated_at` de la ligne).
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Gestionnaire des sessions interactives (`./manager.sdd`) — `Clone` : tous les clones partagent
/// la mémoire des sessions ouvertes et le verrou des tours.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

impl SessionManager {
    /// Attache un gestionnaire aux dépendances fournies. Le hub géré reçoit ici le branchement
    /// des commandes du relais (`EventHub::on_command`, amendement #81 lot 2 de ./manager.sdd) :
    /// `Cancel`/`Close` reçus d'une autre réplique s'exécutent localement sans cloisonnement
    /// supplémentaire — le cloisonnement a été fait par la réplique qui a reçu la requête.
    #[must_use]
    pub fn new(deps: ManagerDeps) -> Self {
        let identity = Identity::new(deps.assemble.db.clone());
        let hub = Arc::clone(&deps.assemble.hub);
        let inner = Arc::new(Inner {
            deps,
            identity,
            turns: Mutex::new(Table::default()),
            externals: Mutex::new(HashMap::new()),
            #[cfg(feature = "workflow")]
            advance_lock: tokio::sync::Mutex::new(()),
            #[cfg(feature = "workflow")]
            advance_task: Mutex::new(None),
        });
        // `Weak` : le hub tient le gestionnaire par sa couture de commandes, le gestionnaire
        // tient le hub par ses deps — un `Arc` ici serait un cycle.
        let weak = Arc::downgrade(&inner);
        hub.on_command(Arc::new(move |command: RelayCommand| {
            if let Some(inner) = weak.upgrade() {
                apply_relay_command(&inner, command);
            }
        }));
        // Amendement du 2026-12-07 (`Must` (c)) : la tâche d'avance unique par processus — sans
        // table des pilotes ni runtime courant, aucune tâche n'est lancée.
        #[cfg(feature = "workflow")]
        spawn_advance(&inner);
        Self { inner }
    }

    /// Ouvre une session sur le contexte `context` (arbitrage `DEC-28` : l'utilisateur choisit un
    /// contexte, pas un agent parmi N) — voir le `Must` de `./manager.sdd`.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] (`agent not allowed for this context type`, principal
    /// inconnu), [`LymailleError::NotFound`] (contexte invisible, agent insoluble — textes
    /// indiscernables), [`LymailleError::InvalidDefinition`] (contexte hôte sans agent explicite,
    /// `Config` sur `H_…`, type inutilisable). Amendement du 2026-12-13 (issue #126, DSD
    /// `DEC-37`) : plus de `Forbidden("too many open sessions")` — aucune limite au nombre de
    /// sessions ouvertes.
    pub async fn open(
        &self,
        subject: &str,
        context: &str,
        agent: Option<&str>,
    ) -> Result<SessionHandle, LymailleError> {
        self.open_session(subject, context, agent, false).await
    }

    /// Cœur de [`open`](Self::open) et [`open_external`](Self::open_external)
    /// (`./external.sdd`) : résolution `DEC-28` (nature portée par le type du contexte, agent
    /// explicite sinon défaut du type), contexte résolu et contrôlé, état neuf enregistré avec la
    /// colonne `context` — et, quand `external`, marqué par `SessionState::mark_external` **avant
    /// le premier `save`** (« externe » se lit par `SessionState::is_external`, jamais par une
    /// étiquette ni un titre).
    ///
    /// # Errors
    ///
    /// Les mêmes que [`open`](Self::open).
    // manager.sdd (`open`) et ./external.sdd (`open_external`) : le cœur partagé porte le
    // drapeau externe — le découper en deux fonctions dupliquerait la résolution DEC-28.
    async fn open_session(
        &self,
        subject: &str,
        context: &str,
        agent: Option<&str>,
        external: bool,
    ) -> Result<SessionHandle, LymailleError> {
        let caller = self.principal(subject).await?;
        let stores = self.stores(subject);
        // Résolution (`DEC-28`) : la nature vient du TYPE du contexte, l'agent retenu est
        // l'agent explicite sinon le défaut du type ; un contexte hôte `H_…` exige un agent
        // de travail explicite, aucun type n'étant en table.
        let (kind, agent_id, definition) = match classify(context)? {
            IdKind::Host => {
                let Some(agent) = agent else {
                    return Err(LymailleError::InvalidDefinition(
                        "host sessions need an explicit agent".to_string(),
                    ));
                };
                self.host_context_exists(&caller, context).await?;
                let definition = self.resolve_agent(&stores, agent).await?;
                if definition.kind() != AgentKind::Work {
                    return Err(LymailleError::InvalidDefinition(
                        "host contexts do not open config sessions".to_string(),
                    ));
                }
                (SessionKind::Work, agent.to_owned(), definition)
            }
            kind @ (IdKind::Catalog | IdKind::Private) => {
                self.resolve_type_start(&stores, &caller, kind, context, agent)
                    .await?
            }
        };
        // Amendement du 2026-12-13 (issue #126, DSD `DEC-37`) : aucun plafond de sessions
        // ouvertes — l'ouverture ne compte plus les sessions déjà ouvertes du sujet.
        let versions = self
            .toolset_versions(&caller, &stores, &definition, context)
            .await?;
        let id = SessionId::new(uuid::Uuid::new_v4().to_string())
            .ok_or_else(|| LymailleError::Store("generated session identifier was rejected".to_string()))?;
        let mut state = SessionState::new(
            id.clone(),
            AgentRef::new(definition.id(), definition.fingerprint()),
            context,
            versions,
            self.inner.deps.assemble.clock.now(),
        )
        .with_kind(kind);
        if external {
            // `./external.sdd` : la marque d'agent externe, lue par `SessionState::is_external`
            // — jamais une étiquette ni un titre. Posée avant le premier `save`.
            state.mark_external();
        }
        stores.sessions().save(&state).await.map_err(from_session)?;
        // La colonne `context` est posée ici et nulle part ailleurs : le `save` du state par
        // les tours ne l'écrit jamais (`DEC-28`).
        self.stamp_context(subject, &id, context).await?;
        self.inner.deps.assemble.hub.register(&id, subject);
        self.touch(subject, &id);
        Ok(SessionHandle {
            id,
            kind,
            agent_id,
            context: context.to_owned(),
            notices: Vec::new(),
        })
    }

    /// Ouvre une session **externe** (`./external.sdd`) : même résolution que
    /// [`open`](Self::open) — contexte résolu et contrôlé, nature portée par le type du
    /// contexte (`DEC-28`) — avec l'agent `agent_id` explicite, et la marque posée par
    /// `SessionState::mark_external` : « externe » se lit par `SessionState::is_external`,
    /// jamais par une étiquette ni un titre. Rend l'identifiant de la session.
    ///
    /// # Errors
    ///
    /// Les mêmes que [`open`](Self::open) — l'agent est explicite, donc le contrôle d'hôte
    /// n'exige rien de plus.
    pub async fn open_external(
        &self,
        subject: &str,
        context: &str,
        agent_id: &str,
    ) -> Result<SessionId, LymailleError> {
        let handle = self.open_session(subject, context, Some(agent_id), true).await?;
        Ok(handle.id)
    }

    /// Rangée une transcription sur la session externe `id` (`./external.sdd`) : les `entries`
    /// (message utilisateur, réponse, appel d'outil avec son résultat) sont masquées par le
    /// `Redactor` de la session — clé du provider du profil de l'agent, jeton absent sur ce
    /// chemin — puis rangées par les `record_*` de `lymaille`, horodatées de l'instant courant,
    /// et la session est sauvegardée.
    ///
    /// Must 0.14.0 (exclusivité) : sérialisée avec [`external_run_pad`](Self::external_run_pad)
    /// par le verrou par session (chargement compris) — un enregistrement demandé pendant un pad
    /// attend sa fin, aucune entrée n'est perdue ; elle tient le permis de session d'un tour
    /// ordinaire (porte et `turn_lock`) : la session est vue « en tour » (suppression refusée).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée, d'un autre sujet, ou non externe —
    /// le même indiscernable), [`LymailleError::Forbidden`] (principal inconnu),
    /// [`LymailleError::Conflict`] (`turn active` — permis refusé),
    /// [`LymailleError::Store`] (panne du store).
    pub async fn external_record(
        &self,
        subject: &str,
        id: &SessionId,
        entries: &[ExternalEntry],
    ) -> Result<(), LymailleError> {
        let caller = self.principal(subject).await?;
        // Propriété, marque externe et fermeture sont contrôlées avant tout verrou : un identifiant
        // inconnu, non externe ou d'un autre sujet ne crée donc aucune entrée et n'attend jamais.
        drop(self.external_state(subject, id).await?);
        // Exclusivité (`./external.sdd`, Must 0.14.0) : verrou par session, chargement compris —
        // sérialisé avec `external_run_pad`, qui attend la fin d'un pad en cours.
        let verrou = verrou_externe(&self.inner, id);
        let _garde = verrou.lock().await;
        // Permis de session d'un tour ordinaire (`./external.sdd`, Must 0.14.0) : la session est
        // vue « en tour » (suppression refusée) et ne peut pas réapparaître après suppression ;
        // un permis refusé répond `Conflict("turn active")` — ordre local puis partagé, comme
        // `start_turn`.
        let permit = match self.inner.deps.gate.try_begin(id.clone()) {
            Ok(permit) => permit,
            Err(SessionError::TurnActive(_)) => {
                return Err(LymailleError::Conflict("turn active".to_string()));
            }
            Err(other) => return Err(from_session(other)),
        };
        let shared = match self.inner.deps.turn_lock.as_ref() {
            None => None,
            Some(lock) => match lock.try_begin(id.clone()).await {
                Ok(shared) => Some(shared),
                Err(SessionError::TurnActive(_)) => {
                    drop(permit);
                    return Err(LymailleError::Conflict("turn active".to_string()));
                }
                Err(other) => {
                    drop(permit);
                    return Err(from_session(other));
                }
            },
        };
        // L'état est rechargé seulement après le verrou et les permis : aucune version lue avant
        // une attente ne peut être modifiée ou sauvegardée.
        let mut state = self.external_state(subject, id).await?;
        let redactor = redactor_externe(&self.inner.deps.assemble, &caller, state.agent().name()).await?;
        appliquer_transcription(
            &mut state,
            entries,
            &redactor,
            self.inner.deps.assemble.clock.now(),
        );
        self.stores(subject)
            .sessions()
            .save(&state)
            .await
            .map_err(from_session)?;
        // Les permis sont rendus avant le verrou de session (ordre de déclaration inverse) : un
        // appel externe en attente peut reprendre le permis dès que celui-ci est libre.
        drop(shared);
        drop(permit);
        Ok(())
    }

    /// Rend la définition `rhai_pad` de la session externe `id` (`./external.sdd`) : nom,
    /// description et schéma — la valeur constante que `TurnRunner::pad_definition` donne au
    /// modèle. Lecture pure : ni verrou de session, ni permis de tour (elle n'écrit rien).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée, d'un autre sujet, ou non externe —
    /// le même indiscernable), [`LymailleError::Forbidden`] (principal inconnu).
    pub async fn external_pad(
        &self,
        subject: &str,
        id: &SessionId,
    ) -> Result<serde_json::Value, LymailleError> {
        self.principal(subject).await?;
        drop(self.external_state(subject, id).await?);
        Ok(::lymaille::rhai_pad_definition())
    }

    /// Exécute le script Rhai `script` du pad hors tour de la session externe `id`
    /// (`./external.sdd`) : la session est assemblée exactement comme pour un tour (mêmes
    /// toolsets, mêmes droits, mêmes rôles MCP, jeton `token` de l'appelant, clé non résolue
    /// tolérée) puis le script court par `TurnRunner::run_pad`, sans aucun appel au modèle. Rend
    /// le texte que le script a produit et dit s'il a échoué.
    ///
    /// Must 0.14.0 (exclusivité) : sérialisée avec [`external_record`](Self::external_record) par
    /// le verrou par session (chargement compris) ; elle tient le permis de session d'un tour
    /// ordinaire (porte et `turn_lock`) pendant tout le pad — la session est vue « en tour »
    /// (suppression refusée) et ne peut pas réapparaître après suppression. Le pad prend ensuite
    /// son propre permis dans sa `TurnConfig` (la porte globale de `lymaille`), sans conflit avec
    /// ceux-ci.
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée, d'un autre sujet, ou non externe —
    /// le même indiscernable), [`LymailleError::Forbidden`] (principal inconnu),
    /// [`LymailleError::Conflict`] (`turn active` — permis refusé), les erreurs de l'assemblage
    /// externe, [`LymailleError::Store`] sur panne du store.
    pub async fn external_run_pad(
        &self,
        subject: &str,
        id: &SessionId,
        token: Option<Zeroizing<String>>,
        script: &str,
        cancel: &CancelHandle,
    ) -> Result<(String, bool), LymailleError> {
        let caller = self.principal(subject).await?;
        // Propriété, marque externe et fermeture sont contrôlées avant tout verrou : un identifiant
        // inconnu, non externe ou d'un autre sujet ne crée donc aucune entrée et n'attend jamais.
        drop(self.external_state(subject, id).await?);
        // Exclusivité (`./external.sdd`, Must 0.14.0) : verrou par session, chargement compris —
        // sérialisé avec `external_record`, qui attend la fin de ce pad.
        let verrou = verrou_externe(&self.inner, id);
        let _garde = verrou.lock().await;
        // Permis de session d'un tour ordinaire (`./external.sdd`, Must 0.14.0) : la session est
        // vue « en tour » pendant tout le pad ; un permis refusé répond `Conflict("turn active")`
        // — ordre local puis partagé, comme `start_turn`.
        let permit = match self.inner.deps.gate.try_begin(id.clone()) {
            Ok(permit) => permit,
            Err(SessionError::TurnActive(_)) => {
                return Err(LymailleError::Conflict("turn active".to_string()));
            }
            Err(other) => return Err(from_session(other)),
        };
        let shared = match self.inner.deps.turn_lock.as_ref() {
            None => None,
            Some(lock) => match lock.try_begin(id.clone()).await {
                Ok(shared) => Some(shared),
                Err(SessionError::TurnActive(_)) => {
                    drop(permit);
                    return Err(LymailleError::Conflict("turn active".to_string()));
                }
                Err(other) => {
                    drop(permit);
                    return Err(from_session(other));
                }
            },
        };
        // L'état est rechargé seulement après le verrou et les permis : aucune version lue avant
        // une attente ne peut être modifiée ou sauvegardée.
        let state = self.external_state(subject, id).await?;
        let kind = state.kind();
        let agent_id = state.agent().name().to_owned();
        let lease = shared.as_ref().map(::lymaille::TurnPermit::lost);
        let mut assembled = assemble_external(
            &self.inner.deps.assemble,
            &caller,
            kind,
            &agent_id,
            id,
            token,
            lease,
        )
        .await?;
        let sortie = assembled.run_pad(script, cancel).await?;
        // Fin de pad (`./external.sdd`, parité avec la fin de tour) : la portée de tour du
        // pilote est effacée puis l'épinglage rafraîchi, quelle qu'ait été l'issue.
        #[cfg(feature = "workflow")]
        refresh_pin(&self.inner, id, &assembled);
        // Les permis sont rendus avant le verrou de session (ordre de déclaration inverse) : un
        // enregistrement en attente peut reprendre le permis dès que celui-ci est libre.
        drop(shared);
        drop(permit);
        Ok(sortie)
    }

    /// Lance le tour `text` de la session `id` en tâche détachée ; le jeton `forward` ne vit que
    /// pendant ce tour. Délègue au chemin partagé [`start_turn`](Self::start_turn) avec le jeton
    /// interactif et aucun watcher (`Must` (d) de ./manager.sdd : `send` et `send_auto` partagent
    /// un même chemin interne).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre), [`LymailleError::Conflict`]
    /// (`turn active`).
    pub async fn send(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
    ) -> Result<(), LymailleError> {
        self.start_turn(subject, id, text, token, None, Vec::new())
            .await
            .map_err(SendImagesError::aplatir)
    }

    /// Lance un tour automatique demandé par des watchers (`Must` (d) de ./manager.sdd, case H4) :
    /// le message fixe des watchers (`text`) et les identifiants des demandeurs (`watchers`).
    /// Délègue au chemin partagé [`start_turn`](Self::start_turn) avec le jeton `None` et
    /// `watchers` — `AutoTurnStarted` est publié après les permis et avant la tâche détachée. Une
    /// session fermée ou absente rend `NotFound` et son pilote est oublié ; un tour actif abandonne
    /// la demande (`Conflict`, trace à message fixe — la source se redéclenchera).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée ou d'un autre),
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Conflict`] (`turn active`).
    #[cfg(feature = "workflow")]
    pub(crate) async fn send_auto(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        watchers: Vec<String>,
    ) -> Result<(), LymailleError> {
        match self
            .start_turn(subject, id, text, None, Some(watchers), Vec::new())
            .await
            .map_err(SendImagesError::aplatir)
        {
            Ok(()) => Ok(()),
            // Session fermée ou absente : le `NotFound` indiscernable, et le pilote est oublié de
            // la table (épinglage compris).
            Err(error @ LymailleError::NotFound(_)) => {
                forget_pilot(&self.inner, id);
                Err(error)
            }
            // Tour actif : la demande est abandonnée — la source se redéclenchera (le watcher reste
            // armé) ; trace à message fixe, sans contenu.
            Err(error @ LymailleError::Conflict(_)) => {
                warn_auto_turn_abandoned();
                Err(error)
            }
            // Toute autre erreur remonte telle quelle ; le pilote reste en place.
            Err(other) => Err(other),
        }
    }

    /// Lance le tour `text` de la session `id` avec les images `images` (amendement 0.11.0,
    /// ./manager.sdd) : comme [`send`](Self::send), le tour part en tâche détachée ; les
    /// contrôles de soumission des images passent **avant** la réponse à l'appelant — un refus
    /// sort en [`LymailleError::InvalidDefinition`] avec son identifiant fixe, sans aucun
    /// événement. Une liste vide vaut [`send`](Self::send).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre), [`LymailleError::Conflict`]
    /// (`turn active`), [`LymailleError::InvalidDefinition`] (image refusée — identifiant fixe
    /// de `lymaille`), [`LymailleError::Store`] (panne du store).
    pub async fn send_with_images(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
        images: Vec<ImageData>,
    ) -> Result<(), LymailleError> {
        self.send_with_images_classifiee(subject, id, text, token, images)
            .await
            .map_err(SendImagesError::aplatir)
    }

    /// Version **classifiée** de [`send_with_images`](Self::send_with_images) (amendement 0.11.0,
    /// ./manager.sdd) : même chemin, mais l'erreur rend distingué le refus des contrôles d'image
    /// ([`SendImagesError::Refus`], issu de `check_images`) de toute autre erreur
    /// ([`SendImagesError::Autre`], assemblage compris). Consommé par la route des messages
    /// (`../http/routes.rs`) : un refus sort en `422` portant son identifiant, toute autre erreur
    /// sort à texte fixe (`Scenario` « une panne d'assemblage d'un envoi avec image ne sort pas
    /// vers le client »).
    ///
    /// # Errors
    ///
    /// [`SendImagesError::Refus`] (image refusée par `check_images` — identifiant fixe de
    /// `lymaille`), [`SendImagesError::Autre`] (session absente ou d'un autre, principal inconnu,
    /// tour actif, panne d'assemblage, panne du store).
    pub(crate) async fn send_with_images_classifiee(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
        images: Vec<ImageData>,
    ) -> Result<(), SendImagesError> {
        self.start_turn(subject, id, text, token, None, images).await
    }

    /// Chemin interne partagé par [`send`](Self::send), [`send_auto`](Self::send_auto) et
    /// [`send_with_images`](Self::send_with_images) (`Must` (d) de ./manager.sdd) : seuls
    /// l'origine du jeton (`None` pour un tour automatique) et l'assemblage diffèrent.
    /// `watchers` à `Some` désigne un tour automatique : `AutoTurnStarted` est publié après les
    /// permis (porte locale, puis partagée) et **avant** la tâche détachée — jamais après un
    /// `Conflict` — et la tâche est assemblée en origine automatique, comme
    /// [`assemble_auto_session`](super::assemble::assemble_auto_session) (jeton `None`).
    /// `images` non vide suit l'amendement 0.11.0 : la session est assemblée **dans l'appel**,
    /// `check_images` passé avant la réponse, puis le tour part en tâche détachée avec cette
    /// session ; un échec rend l'erreur à l'appelant, permis relâchés, sans événement.
    ///
    /// # Errors
    ///
    /// [`SendImagesError::Autre`] enveloppant [`LymailleError::NotFound`] (session absente,
    /// fermée ou d'un autre), [`LymailleError::Forbidden`] (principal inconnu),
    /// [`LymailleError::Conflict`] (`turn active`) ; branche images : [`SendImagesError::Refus`]
    /// (image refusée par `check_images` — identifiant fixe de `lymaille`) ou
    /// [`SendImagesError::Autre`] (panne d'assemblage, panne du store).
    // manager.sdd (`Must` (d)) : le chemin partagé `send`/`send_auto` suit la spec dans l'ordre
    // cloisonnement → session fermée → permis locaux → permis partagés → publication de
    // `AutoTurnStarted` → tâche détachée ; le découper en sous-fonctions masquerait l'ordre du
    // contrat (précédent `assemble.rs` `assemble_with`).
    #[allow(
        clippy::too_many_lines,
        reason = "manager.sdd Must (d) : le chemin partagé suit l'ordre du contrat, le découper masquerait l'ordre"
    )]
    async fn start_turn(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
        watchers: Option<Vec<String>>,
        images: Vec<ImageData>,
    ) -> Result<(), SendImagesError> {
        let caller = self.principal(subject).await?;
        let state = self.readable(subject, id).await?;
        // Session externe (`./external.sdd`) : aucun tour ordinaire — refus à message fixe,
        // avant tout permis, assemblage ou requête au modèle.
        if state.is_external() {
            return Err(LymailleError::InvalidDefinition(EXTERNAL_NO_TURNS.to_string()).into());
        }
        // Session fermée par `close` et non encore reprise : le même `NotFound` indiscernable
        // qu'une session absente (`Scenario` « fermer libère la session » de ./manager.sdd).
        if lock(&self.inner.turns).is_closed(id) {
            return Err(LymailleError::NotFound(SESSION_NOT_FOUND.to_string()).into());
        }
        let permit = match self.inner.deps.gate.try_begin(id.clone()) {
            Ok(permit) => permit,
            Err(SessionError::TurnActive(_)) => {
                return Err(LymailleError::Conflict("turn active".to_string()).into());
            }
            Err(other) => return Err(from_session(other).into()),
        };
        // Porte partagée (`Must` amendé de `./manager.sdd`, issue #81 lot 1) : second permis,
        // pris **après** le permis local et tenu comme lui jusqu'à la fin du tour. Un conflit
        // de l'autre réplique relâche aussitôt le permis local et répond comme en local ;
        // toute autre panne de la porte remonte par `from_session` (retryable).
        let shared = match self.inner.deps.turn_lock.as_ref() {
            None => None,
            Some(lock) => match lock.try_begin(id.clone()).await {
                Ok(shared) => Some(shared),
                Err(SessionError::TurnActive(_)) => {
                    drop(permit);
                    return Err(LymailleError::Conflict("turn active".to_string()).into());
                }
                Err(other) => {
                    drop(permit);
                    return Err(from_session(other).into());
                }
            },
        };
        // Le jeton de perte de bail du permis partagé traverse l'assemblage : le `TurnRunner`
        // partage ce bail au lieu de reprendre un second verrou (`./assemble.rs`).
        let lease = shared.as_ref().map(::lymaille::TurnPermit::lost);
        // Tour automatique (`Must` (d)) : `AutoTurnStarted` est publié après les permis — jamais
        // après un `Conflict` — et avant la tâche détachée ; les watchers du rapport nomment les
        // demandeurs.
        if let Some(watchers) = &watchers {
            publier_auto_turn_demarre(&self.inner, id, watchers);
        }
        let entry = self.touch(subject, id);
        // L'entrée repart vierge d'annulation : l'anse du tour précédent n'a plus de prise,
        // le drapeau attend une annulation arrivée avant la publication de l'anse du tour.
        *lock(&entry.cancel) = None;
        entry.cancel_requested.store(false, Ordering::SeqCst);
        let kind = state.kind();
        let agent_id = state.agent().name().to_owned();
        // Rang du tour tenté, comme le `TurnRunner` le numérote (dernier rang de signaux + 1) :
        // il sert au `TurnEnded` d'échec d'assemblage (amendement du 2026-12-03, case A7).
        let turn = state
            .signals()
            .keys()
            .next_back()
            .map_or(TurnId::new(1), |last| last.next());
        let inner = Arc::clone(&self.inner);
        let session = id.clone();
        #[cfg(feature = "workflow")]
        let auto = watchers.is_some();
        // Amendement 0.11.0 (images, ./manager.sdd) : une liste non vide assemble la session
        // **dans l'appel** (et non dans la tâche), passe `check_images` **avant** la réponse à
        // l'appelant, puis le tour part en tâche détachée avec cette session ; un échec rend
        // l'erreur à l'appelant, permis relâchés, sans événement. Une liste vide vaut `send`,
        // sans changement — le chemin ci-dessous reste intact.
        if !images.is_empty() {
            let assembled = match assemble_turn(
                &inner.deps.assemble,
                &caller,
                kind,
                &agent_id,
                &session,
                token,
                lease,
                false,
            )
            .await
            {
                Ok(assembled) => assembled,
                Err(error) => {
                    // Pas de `TurnEnded` d'échec ici : l'amendement 0.11.0 rend l'erreur à
                    // l'appelant, sans événement — le `TurnEnded` publié par le chemin partagé
                    // ne vise que `send`/`send_auto`. La panne d'assemblage est `Autre` — jamais
                    // un `Refus` : seul `check_images` refuse une image (`Scenario` « une panne
                    // d'assemblage d'un envoi avec image ne sort pas vers le client »).
                    tracing::warn!(
                        error = %error.source,
                        "lymaille manager: assembly failed, image send refused"
                    );
                    drop(shared);
                    drop(permit);
                    return Err(SendImagesError::Autre(error.source));
                }
            };
            // Les contrôles de soumission passent avant la réponse : un refus sort classé
            // `Refus` avec l'identifiant fixe de `lymaille` (amendement 0.11.0 ; le chemin public
            // l'aplatit en `InvalidDefinition`). `check_images` ne rend que `Run` (refus) ou
            // `Store` (panne) — le `Run` devient `Refus`, toute autre erreur passe en `Autre`.
            if let Err(error) = assembled.check_images(&images) {
                // La portée de tour posée par l'assemblage (jeton et cibles) est close comme à
                // la fin d'un tour, quelle qu'ait été l'issue des contrôles : aucun jeton ne
                // reste dans la session (`Scenario` « un refus d'image ne laisse pas le jeton
                // dans la session »).
                #[cfg(feature = "workflow")]
                refresh_pin(&inner, &session, &assembled);
                drop(shared);
                drop(permit);
                return Err(match error {
                    LymailleError::Run { message, .. } => SendImagesError::Refus(message),
                    other => SendImagesError::Autre(other),
                });
            }
            *lock(&entry.cancel) = Some(assembled.cancel().clone());
            if entry.cancel_requested.load(Ordering::SeqCst) {
                assembled.cancel().cancel();
            }
            tokio::spawn(async move {
                let _permis_local = permit;
                let _permis_partage = shared;
                let mut assembled = assembled;
                match assembled.run_turn_with_images(&text, images).await {
                    Ok(output) => {
                        tracing::debug!(outcome = ?output.outcome(), "lymaille manager: turn ended");
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "lymaille manager: turn failed");
                    }
                }
                // Fin de tour (`Must` (a) de ./manager.sdd, amendement du 2026-12-07) : comme le
                // chemin partagé, l'épinglage est rafraîchi quelle qu'ait été l'issue.
                #[cfg(feature = "workflow")]
                refresh_pin(&inner, &session, &assembled);
            });
            return Ok(());
        }
        // Le tour est une tâche **détachée** : ni la requête ni l'abonné SSE ne l'annulent ;
        // les deux permis du verrou meurent avec elle (`Must` de `./manager.sdd`). Le jeton
        // `forward` ne vit que dans cette tâche, jamais dans la mémoire du gestionnaire. Un tour
        // automatique s'assemble avec le jeton `None` (`Must` (d)).
        tokio::spawn(async move {
            let permis_local = permit;
            let permis_partage = shared;
            let mut assembled = {
                // L'assemblage d'un tour porte l'étape de l'échec (`assemble_turn`, issue #124) :
                // en tour automatique le jeton est `None` et l'origine « automatique ».
                #[cfg(feature = "workflow")]
                let result = assemble_turn(
                    &inner.deps.assemble,
                    &caller,
                    kind,
                    &agent_id,
                    &session,
                    token,
                    lease,
                    auto,
                )
                .await;
                #[cfg(not(feature = "workflow"))]
                let result = assemble_turn(
                    &inner.deps.assemble,
                    &caller,
                    kind,
                    &agent_id,
                    &session,
                    token,
                    lease,
                    false,
                )
                .await;
                match result {
                    Ok(assembled) => assembled,
                    Err(error) => {
                        // Le détail reste dans la trace serveur ; le client ne voit que le texte
                        // fixe et le `code` de l'étape qui a échoué (issue #124).
                        tracing::warn!(error = %error.source, "lymaille manager: assembly failed, turn abandoned");
                        // Le tour est fini : les permis sont rendus **avant** de l'annoncer, pour
                        // qu'un client qui répond à `TurnEnded` ne soit pas refusé « turn active ».
                        drop(permis_partage);
                        drop(permis_local);
                        let at = inner.deps.assemble.clock.now();
                        inner.deps.assemble.hub.publish_assembly_failure(
                            &session,
                            turn.get(),
                            at,
                            error.step.code(),
                        );
                        return;
                    }
                }
            };
            *lock(&entry.cancel) = Some(assembled.cancel().clone());
            if entry.cancel_requested.load(Ordering::SeqCst) {
                assembled.cancel().cancel();
            }
            match assembled.run_turn(&text).await {
                Ok(output) => {
                    tracing::debug!(outcome = ?output.outcome(), "lymaille manager: turn ended");
                }
                Err(error) => {
                    tracing::warn!(error = %error, "lymaille manager: turn failed");
                }
            }
            // Fin de tour (`Must` (a) de ./manager.sdd, amendement du 2026-12-07) : la portée du
            // pilote est effacée puis l'épinglage rafraîchi, quelle qu'ait été l'issue.
            #[cfg(feature = "workflow")]
            refresh_pin(&inner, &session, &assembled);
        });
        Ok(())
    }

    /// Abonnement aux événements de la session, après cloisonnement. Vaut
    /// [`subscribe_from`](Self::subscribe_from) sans curseur (amendement #81 lot 3 de
    /// ./manager.sdd).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre).
    pub async fn subscribe(&self, subject: &str, id: &SessionId) -> Result<Subscription, LymailleError> {
        self.subscribe_from(subject, id, None).await
    }

    /// Abonnement avec reprise après un curseur du journal, après cloisonnement (amendement #81
    /// lot 3 de ./manager.sdd) : cloisonne comme [`subscribe`](Self::subscribe) puis délègue à
    /// [`EventHub::subscribe_from`] (./hub.sdd). Le cloisonnement est vérifié **avant** toute
    /// lecture du journal : une session d'un autre `subject` rend le même `NotFound`
    /// indiscernable, sans révéler l'existence d'un journal.
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre) ; [`LymailleError::Store`]
    /// (`MRD-LYMAILLE-009`) si la lecture du journal de reprise échoue.
    pub async fn subscribe_from(
        &self,
        subject: &str,
        id: &SessionId,
        after: Option<u64>,
    ) -> Result<Subscription, LymailleError> {
        self.principal(subject).await?;
        self.readable(subject, id).await?;
        self.inner
            .deps
            .assemble
            .hub
            .subscribe_from(subject, id, after)
            .await
    }

    /// Le hub du gestionnaire porte-t-il un journal ? Interne à la crate, pour la ligne `id:` du
    /// flux SSE (curseur vs compteur de connexion — amendement du 2026-11-14 de ../http/sse.sdd,
    /// issue #81 lot 3).
    #[must_use]
    pub(crate) fn has_journal(&self) -> bool {
        self.inner.deps.assemble.hub.has_journal()
    }

    /// Annule (coopérativement) le tour actif ; `true` si un tour était actif **ici**.
    /// Amendement #81 lot 2 : l'annulation est aussi relayée aux autres répliques — un tour
    /// ailleurs n'est pas visible d'ici ; dans ce cas la valeur rendue reste `false` et vaut
    /// « annulation demandée » (./manager.sdd).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre).
    pub async fn cancel(&self, subject: &str, id: &SessionId) -> Result<bool, LymailleError> {
        self.principal(subject).await?;
        self.readable(subject, id).await?;
        let active = self.inner.deps.gate.is_active(id);
        if active {
            self.signal(id);
        }
        self.inner.deps.assemble.hub.request_cancel(id);
        Ok(active)
    }

    /// Reprend une session persistée : état relu via le store, avis de provenance rendus.
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, invisible, ou sans colonne `context`), puis
    /// les erreurs de l'assemblage de la reprise.
    pub async fn resume(&self, subject: &str, id: &SessionId) -> Result<SessionHandle, LymailleError> {
        let caller = self.principal(subject).await?;
        let state = self.readable(subject, id).await?;
        // Session externe (`./external.sdd`) : la reprise est un tour ordinaire, refusée à
        // message fixe — aucun assemblage, aucune requête.
        if state.is_external() {
            return Err(LymailleError::InvalidDefinition(EXTERNAL_NO_TURNS.to_string()));
        }
        // La colonne `context` de la ligne est la source du contexte rendu ; une ligne qui n'en
        // porte pas (session d'avant le lot 2 — garde) est un `NotFound` indiscernable.
        let context = self
            .read_context_column(subject, id)
            .await?
            .ok_or_else(|| LymailleError::NotFound(SESSION_NOT_FOUND.to_string()))?;
        let kind = state.kind();
        let agent_id = state.agent().name().to_owned();
        // La restauration proprement dite est celle de `lymaille` (`restore_session` sous
        // l'assemblage) : les avis de provenance remontent à l'appelant, la reprise continue.
        let assembled = assemble_session(
            &self.inner.deps.assemble,
            &caller,
            kind,
            &agent_id,
            id,
            None,
            None,
        )
        .await?;
        self.inner.deps.assemble.hub.register(id, subject);
        // Une session fermée que l'on reprend est rouverte : la marque de fermeture est levée,
        // les tours sont de nouveau acceptés (l'état relisu est seul juge de sa disponibilité).
        lock(&self.inner.turns).reopen(id);
        self.touch(subject, id);
        Ok(SessionHandle {
            id: id.clone(),
            kind,
            agent_id,
            context,
            notices: assembled.notices().to_vec(),
        })
    }

    /// Ferme la session : annule un tour actif, ferme le hub, décharge la mémoire et la marque
    /// fermée — `send` rend dès lors le même `NotFound` qu'une session absente, jusqu'à une
    /// `resume`. L'état persisté demeure (la purge est `../store/purge.sdd`). Silencieuse sur
    /// session inconnue. Amendement #81 lot 2 : la fermeture est aussi relayée aux autres
    /// répliques (sans relais : sans effet). Amendement du 2026-12-07 (`Must` (b)) : le pilote de
    /// la session est oublié de la table, épinglage compris.
    pub async fn close(&self, subject: &str, id: &SessionId) {
        if self.principal(subject).await.is_err() || self.readable(subject, id).await.is_err() {
            tracing::debug!("lymaille manager: close on an unknown or invisible session");
            return;
        }
        if self.inner.deps.gate.is_active(id) {
            self.signal(id);
        }
        self.inner.deps.assemble.hub.close(id);
        lock(&self.inner.turns).close(id);
        forget_pilot(&self.inner, id);
        self.inner.deps.assemble.hub.request_close(id);
    }

    /// Résumés expurgés (titre masqué) des sessions de `subject` selon le filtre — le
    /// cloisonnement au `subject` porte **même pour un admin** (issue #123, `Amendement
    /// 2026-12-12`), la limite s'appliquant à ces sessions.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Store`] (panne d'index).
    pub async fn list(
        &self,
        subject: &str,
        filter: &SessionFilter,
    ) -> Result<Vec<SessionSummary>, LymailleError> {
        self.principal(subject).await?;
        let stores = self.stores(subject);
        // Issue #123 (`Amendement 2026-12-12` de ./manager.sdd) : la liste de conversations est
        // cloisonnée au `subject` **même pour un admin**, avant la limite — l'inspection
        // `FR-9` (../store/session_index.sdd) reste le chemin non restreint.
        let ids = stores
            .session_index()
            .own_only()
            .list(filter)
            .await
            .map_err(from_session)?;
        let mut summaries = Vec::new();
        for id in ids {
            if let Some(state) = stores.sessions().load(&id).await.map_err(from_session)? {
                // Résumés expurgés : le titre passe par le `Redactor` (`from_state`).
                summaries.push(SessionSummary::from_state(&state, &Redactor::new()));
            }
        }
        Ok(summaries)
    }

    /// Les conversations de `subject` avec leur résumé, leur contexte et leur date de dernière
    /// activité (`./manager.sdd`, amendement du 2026-12-13, issue #114) — le filtre `context`
    /// (égalité exacte) et le filtre `query` (0.14.0, `../http/routes.sdd` : titre ou message
    /// d'utilisateur ou d'assistant contenant la requête, casse ignorée) s'appliquent **avant** la
    /// limite, avec les filtres d'agent et de revue. [`list`](Self::list) (publique) est inchangée
    /// ; celle-ci est lue par `../http/routes.sdd`.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Store`] (panne d'index).
    pub(crate) async fn list_entries(
        &self,
        subject: &str,
        filter: &SessionFilter,
        context: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<ListedConversation>, LymailleError> {
        self.principal(subject).await?;
        let stores = self.stores(subject);
        // Issue #123 : cloisonnée au `subject` **même pour un admin**, avant la limite.
        let entries = stores
            .session_index()
            .own_only()
            .list_entries(filter, context, query)
            .await
            .map_err(from_session)?;
        let mut conversations = Vec::new();
        for entry in entries {
            if let Some(state) = stores.sessions().load(&entry.id).await.map_err(from_session)? {
                conversations.push(ListedConversation {
                    summary: SessionSummary::from_state(&state, &Redactor::new()),
                    context: entry.context,
                    updated_at: entry.updated_at,
                });
            }
        }
        Ok(conversations)
    }

    /// La session `id` est-elle épinglée dans la table des pilotes ? (`Must` (a) de
    /// ./manager.sdd, amendement du 2026-12-07) — sans table de délégation, jamais. Consommée par
    /// l'indicateur `armed` de ../http/routes.sdd (case H7).
    #[cfg(feature = "workflow")]
    #[must_use]
    pub(crate) fn is_pinned(&self, id: &SessionId) -> bool {
        is_pinned_here(&self.inner, id)
    }

    /// La session `id` a-t-elle un tour actif **dans ce processus** ? (`POST
    /// /conversations/delete` de ../http/routes.sdd, 0.14.0 : une session dont un tour est actif
    /// n'est pas supprimée et figure dans `active`.) La porte des tours est la seule source ; la
    /// visibilité de la session reste à la charge de l'appelant.
    #[must_use]
    pub(crate) fn turn_active(&self, id: &SessionId) -> bool {
        self.inner.deps.gate.is_active(id)
    }

    /// Nombre de verrous externes encore vivants, pour le Scenario de la table bornée.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn external_lock_count(&self) -> usize {
        let mut verrous = lock(&self.inner.externals);
        verrous.retain(|_, verrou| verrou.upgrade().is_some());
        verrous.len()
    }

    /// Une avance de la délégation (`Must` (c) de ./manager.sdd, amendement du 2026-12-07) :
    /// (1) `maintenant` de l'horloge du gestionnaire ; (2) `expire` — les épinglages atteints de
    /// `max_pin_duration` sont désépinglés, leur pilote reste jusqu'au déchargement ; (3) chaque
    /// session épinglée est avancée (`DelegationDriver::tick`) — une erreur de `tick` laisse une
    /// trace `warn` à message fixe et passe à la session suivante ; chaque watcher désarmé du
    /// rapport est publié (`WatcherDisarmed`) ; le tour automatique du rapport est lancé
    /// ([`send_auto`](Self::send_auto)) sous le sujet de la session et compte dans le nombre de
    /// tours **démarrés** (`Must` (d), case H4) — `NotFound` et `Forbidden` oublient le pilote,
    /// `Conflict` est déjà tracé ; un pilote qui n'est plus armé est désépinglé. Sérialisée par le
    /// verrou async du gestionnaire : une session épinglée n'est jamais avancée deux fois en
    /// parallèle. Sans table des pilotes, inert.
    ///
    /// Rend le nombre de tours automatiques **démarrés** par cette avance (`send_auto` a rendu
    /// `Ok`).
    #[cfg(feature = "workflow")]
    pub(crate) async fn tick_once(&self) -> usize {
        let _garde = self.inner.advance_lock.lock().await;
        let Some(table) = self.inner.deps.assemble.delegation.as_ref() else {
            return 0;
        };
        let maintenant = self.inner.deps.assemble.clock.now();
        // (2) Les épinglages expirés sont désépinglés ; leur pilote reste jusqu'au déchargement.
        let _expires = table.expire(maintenant);
        let mut demarres = 0usize;
        // (3) Les sessions épinglées sont avancées, une par une.
        for (id, entree) in table.pinned() {
            let Ok(rapport) = entree
                .driver
                .tick(maintenant, self.inner.deps.gate.is_active(&id))
            else {
                tracing::warn!("lymaille manager: delegation tick failed, session skipped");
                continue;
            };
            for watcher in &rapport.disarmed {
                publier_watcher_desarme(&self.inner, &id, watcher);
            }
            // Case H4 (`Must` (d)) : le tour automatique du rapport est lancé sous le sujet de la
            // session ; `NotFound` et `Forbidden` oublient le pilote, `Conflict` est déjà tracé
            // par `send_auto`, toute autre erreur laisse le pilote en place.
            if let Some(auto_turn) = rapport.auto_turn {
                match self
                    .send_auto(&entree.subject, &id, auto_turn.text, auto_turn.watchers)
                    .await
                {
                    Ok(()) => demarres = demarres.saturating_add(1),
                    Err(LymailleError::NotFound(_) | LymailleError::Forbidden(_)) => {
                        table.forget(&id);
                    }
                    Err(_) => {}
                }
            }
            if !entree.driver.is_armed() {
                table.unpin(&id);
            }
        }
        demarres
    }

    // ── Aides internes ──────────────────────────────────────────────────────

    /// Principal relu en base à cet appel ; un compte retiré entre deux appels échoue l'appel
    /// (`Must` : `UnknownSubject` → `Forbidden`).
    async fn principal(&self, subject: &str) -> Result<CallerPrincipal, LymailleError> {
        self.inner
            .identity
            .resolve(subject)
            .await
            .map_err(|error| match error {
                LymailleError::UnknownSubject => {
                    LymailleError::Forbidden("no local account for this session subject".to_string())
                }
                other => other,
            })
    }

    /// Stores liés au `subject`, hôte compris (résolution `H_…` des contextes à l'assemblage).
    fn stores(&self, subject: &str) -> LymailleStores {
        let stores = LymailleStores::new(self.inner.deps.assemble.db.clone(), subject.to_owned());
        match &self.inner.deps.assemble.host {
            Some(host) => stores.with_host(Arc::clone(host)),
            None => stores,
        }
    }

    /// Cloisonnement : la ligne (state) de la session lue par le store indexé `(subject, id)` —
    /// absente comme tenue par un autre rend le même `NotFound` (`Must not` de la spec).
    async fn readable(&self, subject: &str, id: &SessionId) -> Result<SessionState, LymailleError> {
        self.stores(subject)
            .sessions()
            .load(id)
            .await
            .map_err(from_session)?
            .ok_or_else(|| LymailleError::NotFound(SESSION_NOT_FOUND.to_string()))
    }

    /// État d'une session externe après les contrôles de propriété, de marque et de fermeture.
    /// Ces contrôles précèdent tout verrou de session (`./external.sdd`, Must 0.14.0).
    async fn external_state(&self, subject: &str, id: &SessionId) -> Result<SessionState, LymailleError> {
        let state = self.readable(subject, id).await?;
        if !state.is_external() || lock(&self.inner.turns).is_closed(id) {
            return Err(LymailleError::NotFound(SESSION_NOT_FOUND.to_string()));
        }
        Ok(state)
    }

    /// Contexte d'un identifiant `H_…` : rendu par l'hôte pour ce principal ; absent comme
    /// hôte inexistant est le même `NotFound` indiscernable (`host.sdd`, échec fermé).
    async fn host_context_exists(
        &self,
        caller: &CallerPrincipal,
        context: &str,
    ) -> Result<(), LymailleError> {
        // Échec fermé (`host.sdd`) : hôte absent, `None` ou `Err` rendent le même `NotFound`.
        let found = match &self.inner.deps.assemble.host {
            Some(host) => host.resolve_context(context, caller).await.unwrap_or_default(),
            None => None,
        };
        if found.is_none() {
            return Err(LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()));
        }
        Ok(())
    }

    /// Résolution (`DEC-28` révisé le 2026-11-05) d'un contexte non hôte pour `open` : référence
    /// visible du type, `ContextType` amont (colonne `active`) et colonne `allowed_agents`,
    /// `lymaille::resolve_start` contre le catalogue d'agents (0.2.0), agent retenu et nature de
    /// la session. Amendement 0.11.0 (`DEC-39`) : la table du type se choisit sur le nom de la
    /// référence au contexte du propriétaire — un nom `Private` est lu dans les types privés du
    /// propriétaire du contexte, un `G_…` dans le catalogue. Référence absente ou type
    /// inexistant/inutilisable : `InvalidDefinition("context has no usable type")` ; type sans
    /// défaut sans agent explicite : `InvalidDefinition("agent required: the context type has no
    /// default agent")` ; agent hors de l'ensemble autorisé ou de nature incompatible avec le
    /// `session_kind` du type : `Forbidden`.
    async fn resolve_type_start(
        &self,
        stores: &LymailleStores,
        caller: &CallerPrincipal,
        kind: IdKind,
        context: &str,
        agent: Option<&str>,
    ) -> Result<(SessionKind, String, AgentDefinition), LymailleError> {
        let reference = self.visible_context_type(caller, kind, context).await?;
        let Some(reference) = reference else {
            return Err(LymailleError::InvalidDefinition(
                "context has no usable type".to_string(),
            ));
        };
        // Amendement 0.11.0 (`DEC-39`) : un contexte personnel lit son `context_type` au
        // propriétaire du contexte (le contexte privé n'est visible que du sien —
        // `visible_context_type`) ; un contexte du catalogue ne référence que le catalogue.
        let owner = (kind == IdKind::Private).then_some(caller.user_id);
        let Some((context_type, allowed)) = self.context_type(&reference, owner).await? else {
            return Err(LymailleError::InvalidDefinition(
                "context has no usable type".to_string(),
            ));
        };
        // `lymaille::resolve_start` (0.2.0) : le `default_agent` du type résolu contre le
        // catalogue d'agents — introuvable, sous-agent ou nature incohérente avec le
        // `session_kind` du type → `InvalidDefinition`. Un type sans défaut ne résout
        // rien et le catalogue n'est pas lu.
        let start = ::lymaille::resolve_start(&context_type, &stores.agents())
            .await
            .map_err(|error| match error {
                ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
                other => LymailleError::InvalidDefinition(other.to_string()),
            })?;
        let agent_id = match agent.or_else(|| context_type.default_agent()) {
            Some(agent) => agent.to_owned(),
            None => {
                return Err(LymailleError::InvalidDefinition(
                    "agent required: the context type has no default agent".to_string(),
                ));
            }
        };
        if !allowed.iter().any(|allowed| allowed == &agent_id) {
            // Amendement du 2026-12-26 (agents personnels, ./manager.sdd) : un agent explicite
            // absent de `allowed_agents` est accepté si l'hôte l'accorde à CE principal
            // (`LymailleHost::allows_agent`, ./host.sdd) ; sans hôte, `false` ou `Err` : le
            // refus actuel. La méthode n'est consultée QUE pour un agent explicite
            // (`agent.is_some()`) — un agent par défaut hors liste reste refusé sans appel — et
            // n'est pas appelée pour un agent déjà permis ; les autres contrôles (agent lisible
            // par ce principal, nature du type) restent ci-dessous.
            let accorde = if agent.is_some() {
                match &self.inner.deps.assemble.host {
                    Some(host) => host
                        .allows_agent(context, &agent_id, caller)
                        .await
                        .unwrap_or(false),
                    None => false,
                }
            } else {
                false
            };
            if !accorde {
                return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
            }
        }
        // L'agent retenu : le défaut déjà résolu par `resolve_start` (catalogue vérifié), un
        // agent explicite relu pour ce principal. Un `start` `None` équivaut à l'absence de
        // `default_agent` : atteint plus haut par le refus « agent required ».
        let definition = match (agent, start) {
            (Some(_), _) => self.resolve_agent(stores, &agent_id).await?,
            (None, Some(target)) => target.agent().clone(),
            (None, None) => {
                return Err(LymailleError::InvalidDefinition(
                    "agent required: the context type has no default agent".to_string(),
                ));
            }
        };
        // Nature (`DEC-28` révisé) : le `session_kind` du type quand il en porte un — la nature
        // de l'agent doit l'égaler — sinon la nature de l'agent résolu. Les `Sub` (et toute
        // nature amont inconnue d'ici) ne sont pas des natures de session interactive
        // (`Must not`).
        let kind = match context_type.session_kind() {
            Some(kind @ (SessionKind::Work | SessionKind::Config)) => {
                if definition.kind() != agent_kind_of(kind) {
                    return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
                }
                kind
            }
            Some(_) | None => match definition.kind() {
                AgentKind::Work => SessionKind::Work,
                AgentKind::Config => SessionKind::Config,
                _ => {
                    return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
                }
            },
        };
        Ok((kind, agent_id, definition))
    }

    /// Visibilité du contexte et colonne `context_type` de sa ligne : `G_…` du catalogue
    /// (public), sinon la table privée de l'appelant — un contexte d'un autre est un `NotFound`
    /// indiscernable.
    async fn visible_context_type(
        &self,
        caller: &CallerPrincipal,
        kind: IdKind,
        context: &str,
    ) -> Result<Option<String>, LymailleError> {
        let mut select = Query::select();
        select
            .column(Alias::new("context_type"))
            .from(Alias::new(if kind == IdKind::Catalog {
                CATALOG_CONTEXTS_TABLE
            } else {
                USER_CONTEXTS_TABLE
            }))
            .and_where(Expr::col(Alias::new("name")).eq(context));
        if kind == IdKind::Private {
            select.and_where(Expr::col(Alias::new("owner_id")).eq(caller.user_id));
        }
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        let Some(row) = row else {
            return Err(LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()));
        };
        row.try_get::<Option<String>>("", "context_type")
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))
    }

    /// Ligne du type de contexte (`DEC-28` révisé le 2026-11-05, amendement 0.11.0 `DEC-39`) : le
    /// `ContextType` amont (colonne `active`), qui porte la nature (`session_kind`) et l'agent par
    /// défaut (`default_agent`), plus la colonne miryad `allowed_agents`. Amendement 0.11.0 : la
    /// table se choisit sur le nom de la référence — un nom `Private` est lu dans les types privés
    /// du `owner` (table `miryad_lymaille_user_context_types`, filtrée par `owner_id`), un `G_…`
    /// dans le catalogue ; le type d'un autre utilisateur est donc introuvable. Un nom qui ne se
    /// classe pas (préfixe réservé, identifiant invalide) reste lu au catalogue — comportement
    /// inchangé, le refus « aucun type exploitable » le couvre. Ligne absente, `active` nul ou JSON
    /// illisible — type inexistant ou inutilisable : `Ok(None)`, le refus « aucun type exploitable »
    /// est posé par l'appelant.
    async fn context_type(
        &self,
        name: &str,
        owner: Option<i32>,
    ) -> Result<Option<(ContextType, Vec<String>)>, LymailleError> {
        let prive = owner.is_some() && matches!(classify(name), Ok(IdKind::Private));
        let mut select = Query::select();
        select
            .columns([Alias::new("active"), Alias::new("allowed_agents")])
            .from(Alias::new(if prive {
                USER_CONTEXT_TYPES_TABLE
            } else {
                CATALOG_CONTEXT_TYPES_TABLE
            }));
        select.and_where(Expr::col(Alias::new("name")).eq(name));
        if let Some(owner) = owner.filter(|_| prive) {
            select.and_where(Expr::col(Alias::new("owner_id")).eq(owner));
        }
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        let Some(row) = row else { return Ok(None) };
        let db_text = |error: sea_orm::DbErr| LymailleError::Store(crate::lymaille::store::db_text(&error));
        let active: Option<serde_json::Value> = row.try_get("", "active").map_err(db_text)?;
        let Some(brute) = active.filter(|version| !version.is_null()) else {
            return Ok(None);
        };
        let Ok(context_type) = serde_json::from_value::<ContextType>(brute) else {
            return Ok(None);
        };
        let allowed: serde_json::Value = row.try_get("", "allowed_agents").map_err(db_text)?;
        let allowed: Vec<String> = allowed.as_array().map_or_else(Vec::new, |values| {
            values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect()
        });
        Ok(Some((context_type, allowed)))
    }

    /// Définition de l'agent relue pour ce principal (privé ou catalogue) ; insoluble : le même
    /// `NotFound` indiscernable qu'un contexte invisible (`Raises` de `open`).
    async fn resolve_agent(
        &self,
        stores: &LymailleStores,
        agent_id: &str,
    ) -> Result<AgentDefinition, LymailleError> {
        stores
            .agents()
            .get_agent(agent_id)
            .await
            .map_err(|error| match error {
                ::lymaille::AgentsError::Store(text) => LymailleError::Store(text),
                other => LymailleError::InvalidDefinition(other.to_string()),
            })?
            .ok_or_else(|| LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()))
    }

    /// Versions effectives des toolsets **actifs** de la session — l'état initial posé à
    /// l'ouverture porte les mêmes versions que l'assemblage, la reprise du premier tour
    /// n'émet donc aucun avis fantôme. `DEC-32` : les toolsets sont la liste du contexte lié,
    /// **complétée par les ajouts de l'hôte pour l'appelant** (issue #116, DSD `DEC-36` — la même
    /// liste que l'assemblage), restreinte pour un sous-agent par `select_toolsets`
    /// (`lymaille` 0.4.0) — la définition de `Work` ou `Config` n'en porte pas ; la sélection est
    /// celle de `./assemble.rs::resolve_scope`, sans restriction étendue : les noms hors liste sont
    /// ignorés ici comme à l'assemblage, et un nom ajouté par l'hôte introuvable en base n'entre
    /// dans aucune version.
    async fn toolset_versions(
        &self,
        caller: &CallerPrincipal,
        stores: &LymailleStores,
        definition: &AgentDefinition,
        context: &str,
    ) -> Result<BTreeMap<String, String>, LymailleError> {
        let mut added: Vec<String> = Vec::new();
        let contexte = if context.is_empty() {
            None
        } else {
            match stores
                .contexts()
                .get_context(context)
                .await
                .map_err(from_toolsets)?
            {
                Some(contexte) => {
                    let (completed, names_added, _names_refused) = complete_context_toolsets(
                        contexte,
                        context,
                        caller,
                        self.inner.deps.assemble.host.as_ref(),
                    )
                    .await?;
                    added = names_added;
                    Some(completed)
                }
                None => None,
            }
        };
        let selection = if let Some(contexte) = &contexte {
            select_toolsets(contexte, definition)
        } else {
            let vide = ToolsetContext::new("empty".to_owned(), ::lymaille::ContextLevel::Session)
                .map_err(from_toolsets)?;
            select_toolsets(&vide, definition)
        };
        let mut versions = BTreeMap::new();
        for name in selection.names() {
            match stores.toolsets().get_active(name).await.map_err(from_toolsets)? {
                Some(toolset) => {
                    let _entered: Option<String> =
                        versions.insert(name.to_owned(), toolset.version().to_string());
                }
                // Un nom ajouté par l'hôte et introuvable en base n'entre dans aucune version
                // (l'assemblage le signale en avis) ; un nom du contexte introuvable échoue.
                None if added.contains(name) => {}
                None => {
                    return Err(LymailleError::NotFound(format!("unknown toolset: {name}")));
                }
            }
        }
        Ok(versions)
    }

    /// Pose la colonne `context` de la ligne (immuable depuis l'ouverture — `DEC-28`).
    async fn stamp_context(&self, subject: &str, id: &SessionId, context: &str) -> Result<(), LymailleError> {
        let update = Query::update()
            .table(Alias::new(SESSIONS_TABLE))
            .values([(Alias::new("context"), Expr::val(context.to_owned()))])
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("session_id")).eq(id.as_str()))
            .to_owned();
        self.inner
            .deps
            .assemble
            .db
            .execute(&update)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        Ok(())
    }

    /// Colonne `context` brute de la ligne `(subject, id)`.
    async fn read_context_column(
        &self,
        subject: &str,
        id: &SessionId,
    ) -> Result<Option<String>, LymailleError> {
        let select = Query::select()
            .column(Alias::new("context"))
            .from(Alias::new(SESSIONS_TABLE))
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("session_id")).eq(id.as_str()))
            .to_owned();
        let db_text = |error: sea_orm::DbErr| LymailleError::Store(crate::lymaille::store::db_text(&error));
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(db_text)?;
        match row {
            Some(row) => row.try_get::<Option<String>>("", "context").map_err(db_text),
            None => Ok(None),
        }
    }

    /// Touche mémoire : décharge les oisives (`idle_ttl`) et date l'usage de `id`. Amendement du
    /// 2026-12-07 (`Must` (b)) : les sessions déchargées sont oubliées de la table des pilotes.
    fn touch(&self, subject: &str, id: &SessionId) -> Arc<Entry> {
        let now_ms = self.inner.deps.assemble.clock.now().as_millis();
        let idle_ttl_ms = u64::try_from(self.inner.deps.limits.idle_ttl.as_millis()).unwrap_or(u64::MAX);
        let mut table = lock(&self.inner.turns);
        let dechargees = table.sweep(&self.inner.deps.gate, now_ms, idle_ttl_ms, &|session_id| {
            is_pinned_here(&self.inner, session_id)
        });
        for dechargee in &dechargees {
            forget_pilot(&self.inner, dechargee);
        }
        table.touch(subject, id, now_ms)
    }

    /// Signale l'annulation au tour actif : l'anse publiée est annulée (coopératif), sinon le
    /// drapeau attend que la tâche du tour la publie.
    fn signal(&self, id: &SessionId) {
        signal_inner(&self.inner, id);
    }
}

/// Signale l'annulation au tour actif de `inner` (corps partagé par la méthode
/// [`SessionManager::signal`] et par les commandes du relais, qui n'ont pas de
/// [`SessionManager`] sous la main).
fn signal_inner(inner: &Inner, id: &SessionId) {
    let entry = lock(&inner.turns)
        .by_id
        .get(id)
        .map(|(_, entry)| Arc::clone(entry));
    let Some(entry) = entry else { return };
    match lock(&entry.cancel).as_ref().cloned() {
        Some(handle) => handle.cancel(),
        None => entry.cancel_requested.store(true, Ordering::SeqCst),
    }
}

/// Exécute localement une commande reçue du relais (amendement #81 lot 2 de ./manager.sdd) :
/// sans cloisonnement supplémentaire — le cloisonnement a été fait par la réplique qui a reçu
/// la requête. `Cancel` annule le tour si la session est **active ici** ; `Close` ferme la
/// session si elle est active **ou chargée ici**. Une commande pour une session inconnue d'ici
/// est ignorée sans erreur.
fn apply_relay_command(inner: &Inner, command: RelayCommand) {
    let (id, is_close) = match command {
        RelayCommand::Cancel(id) => (id, false),
        RelayCommand::Close(id) => (id, true),
    };
    let active = inner.deps.gate.is_active(&id);
    let loaded = lock(&inner.turns).by_id.contains_key(&id);
    if !active && !loaded {
        tracing::debug!("lymaille manager: relay command for a session unknown here ignored");
        return;
    }
    if active {
        signal_inner(inner, &id);
    }
    if is_close {
        inner.deps.assemble.hub.close(&id);
        lock(&inner.turns).close(&id);
        // Amendement du 2026-12-07 (`Must` (b)) : la fermeture reçue du relais oublie le pilote
        // comme `close` local — épinglage compris.
        forget_pilot(inner, &id);
    }
}

/// Fin de tour (`Must` (a) de ./manager.sdd, amendement du 2026-12-07) : la portée de tour du
/// pilote est effacée, puis l'épinglage rafraîchi — pilote armé (`DelegationDriver::is_armed`) →
/// épinglage à l'instant de l'horloge du gestionnaire ; un refus de plafond ne fait **rien** de
/// plus (`FR-4` rattrape la session déchargeable) ; pilote désarmé ou absent → désépinglage.
/// Sans table des pilotes (`deps.assemble.delegation` à `None`), tout est inerte.
#[cfg(feature = "workflow")]
fn refresh_pin(inner: &Inner, session: &SessionId, assembled: &AssembledSession) {
    assembled.end_turn();
    let Some(table) = inner.deps.assemble.delegation.as_ref() else {
        return;
    };
    let armee = table.get(session).is_some_and(|pilote| pilote.driver.is_armed());
    if armee {
        let maintenant = inner.deps.assemble.clock.now();
        // L'issue est écartée exprès : un refus de plafond ne fait rien de plus (`Must` (a)).
        let _issue = table.pin(session, maintenant);
    } else {
        table.unpin(session);
    }
}

/// Oublie le pilote de la session dans la table des pilotes (`Must` (b) de ./manager.sdd,
/// amendement du 2026-12-07) : le pilote part, l'état persisté à la dernière sauvegarde demeure.
/// Sans table des pilotes, inerte.
#[cfg(feature = "workflow")]
fn forget_pilot(inner: &Inner, id: &SessionId) {
    if let Some(table) = inner.deps.assemble.delegation.as_ref() {
        table.forget(id);
    }
}

/// Sans la feature `workflow`, pas de table des pilotes : inerte (les appelantes — `close`,
/// `touch` — ne sont pas gateées par la feature).
#[cfg(not(feature = "workflow"))]
fn forget_pilot(_inner: &Inner, _id: &SessionId) {}

/// Lance la tâche d'avance unique par processus (`Must` (c) de ./manager.sdd, amendement du
/// 2026-12-07) : elle tient un `Weak` du gestionnaire, appelle `tick_once` toutes les
/// `tick_interval` (rattrapage `Skip`) et s'arrête quand le `Weak` ne se promeut plus. Son
/// `JoinHandle` est interrompu quand le dernier clone du gestionnaire tombe ([`Drop`] de `Inner`).
/// Sans table des pilotes ou sans runtime `tokio` courant, aucune tâche n'est lancée (les tests
/// pilotent `tick_once` à la main).
#[cfg(feature = "workflow")]
fn spawn_advance(inner: &Arc<Inner>) {
    let Some(table) = inner.deps.assemble.delegation.as_ref() else {
        return;
    };
    if tokio::runtime::Handle::try_current().is_err() {
        tracing::debug!("lymaille manager: no tokio runtime, the advance task is not launched");
        return;
    }
    let tick_interval = table.limits().tick_interval;
    let weak = Arc::downgrade(inner);
    let handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(tick_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let Some(inner) = weak.upgrade() else {
                break;
            };
            let _demarres = SessionManager { inner }.tick_once().await;
        }
        tracing::debug!("lymaille manager: advance task stopped");
    });
    *lock(&inner.advance_task) = Some(handle);
}

/// Publie `WatcherDisarmed` pour un watcher désarmé (`Must` (c) de ./manager.sdd) : un refus du
/// hub laisse une trace `warn` à message fixe, sans contenu, et n'arrête pas l'avance.
#[cfg(feature = "workflow")]
fn publier_watcher_desarme(inner: &Inner, id: &SessionId, watcher: &str) {
    let kind = SessionEventKind::WatcherDisarmed {
        watcher: watcher.to_owned(),
    };
    if inner.deps.assemble.hub.publish_delegation(id, kind).is_err() {
        tracing::warn!("lymaille manager: watcher disarmed event refused");
    }
}

/// Publie `AutoTurnStarted` pour un tour automatique (`Must` (d) de ./manager.sdd, case H4) :
/// publié après les permis (porte locale, puis partagée) et **avant** la tâche détachée — jamais
/// après un `Conflict`. Un refus du hub laisse une trace `warn` à message fixe, sans contenu, et
/// n'arrête pas le tour.
fn publier_auto_turn_demarre(inner: &Inner, id: &SessionId, watchers: &[String]) {
    let kind = SessionEventKind::AutoTurnStarted {
        watchers: watchers.to_vec(),
    };
    if inner.deps.assemble.hub.publish_delegation(id, kind).is_err() {
        tracing::warn!("lymaille manager: auto turn started event refused");
    }
}

/// Trace `warn` à message fixe d'une demande automatique abandonnée (`Must` (d) de
/// ./manager.sdd, case H4) : un tour de la session est actif, la demande est abandonnée — la
/// source se redéclenchera (le watcher reste armé). Fonction pure : la trace est à message fixe,
/// sans contenu (CON-6 — aucun abonné tracing dans les tests, la trace n'est pas observable ici).
#[cfg(feature = "workflow")]
fn warn_auto_turn_abandoned() {
    tracing::warn!("lymaille manager: auto turn abandoned, a turn is active");
}

/// La session `id` est-elle épinglée dans la table des pilotes ? (`Must` (a) de ./manager.sdd,
/// amendement du 2026-12-07) — sans table des pilotes, jamais.
#[cfg(feature = "workflow")]
#[must_use]
fn is_pinned_here(inner: &Inner, id: &SessionId) -> bool {
    inner
        .deps
        .assemble
        .delegation
        .as_ref()
        .is_some_and(|table| table.is_pinned(id))
}

/// Sans la feature `workflow`, pas de table des pilotes : jamais épinglée.
#[cfg(not(feature = "workflow"))]
#[must_use]
fn is_pinned_here(_inner: &Inner, _id: &SessionId) -> bool {
    false
}

/// Verrou d'une table du gestionnaire : un verrou empoisonné est récupéré — l'état est une
/// `HashMap` simple qui ne peut pas rester à demi écrit (précédent `./hub.rs`).
/// Nature d'agent correspondant à une nature de session (`DEC-28` révisé : `work` ↔ `Work`,
/// `config` ↔ `Config` ; `Sub` n'est pas une nature de session interactive).
const fn agent_kind_of(kind: SessionKind) -> AgentKind {
    match kind {
        SessionKind::Work => AgentKind::Work,
        SessionKind::Config => AgentKind::Config,
        _ => AgentKind::Sub,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Verrou par session de la session externe `id` (`./external.sdd`, Must 0.14.0). La table ne
/// garde que des références faibles : le verrou vit tant qu'un appel le tient ou l'attend, puis
/// les entrées expirées sont retirées à la prochaine utilisation. Le verrou est async :
/// `external_record` et `external_run_pad` le tiennent à travers le chargement, le masquage et la
/// sauvegarde — un enregistrement demandé pendant un pad attend sa fin.
fn verrou_externe(inner: &Inner, id: &SessionId) -> Arc<tokio::sync::Mutex<()>> {
    let mut verrous = lock(&inner.externals);
    verrous.retain(|_, verrou| verrou.upgrade().is_some());
    if let Some(verrou) = verrous.get(id).and_then(Weak::upgrade) {
        return verrou;
    }
    let verrou = Arc::new(tokio::sync::Mutex::new(()));
    verrous.insert(id.clone(), Arc::downgrade(&verrou));
    verrou
}

/// Erreur de session (`SessionError`) d'un store de sessions : panne de stockage → `Store`,
/// refus → `Run` non retryable (motif de `from_session` dans `./assemble.rs` ; la fonction y
/// est privée, le gestionnaire n'importe pas l'assemblage pour un simple mappage).
fn from_session(error: SessionError) -> LymailleError {
    match error {
        SessionError::Store(text) => LymailleError::Store(text),
        // Panne d'infrastructure de la porte de tour remplaçable (`../error.sdd`, amendement
        // `lymaille` 0.3.0) : une erreur que l'appelant peut relancer ; le conflit `TurnActive`
        // ne passe jamais ici (traité en `Conflict("turn active")` par l'appelant).
        SessionError::TurnLock(text) => LymailleError::Run {
            message: format!("turn lock failed: {text}"),
            retryable: true,
        },
        other => LymailleError::Run {
            message: other.to_string(),
            retryable: false,
        },
    }
}

/// Erreur d'un store de toolsets (`ToolsetsError`) : panne de stockage → `Store`, refus →
/// `InvalidDefinition` (même mappage que `from_toolsets` de `./assemble.rs`, privé à son fichier).
fn from_toolsets(error: ::lymaille::ToolsetsError) -> LymailleError {
    match error {
        ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
        other => LymailleError::InvalidDefinition(other.to_string()),
    }
}

#[cfg(test)]
mod tests;
