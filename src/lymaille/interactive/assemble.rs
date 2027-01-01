//! Assemblage du moteur d'une session interactive (`src/lymaille/interactive/assemble.sdd`).
//!
//! Pendant interactif de l'assemblage batch de `../../workflow/subagent_step.rs` : même patron
//! `InferenceFactory`/`DynProvider` (les types du step batch sont privés à leur module), même
//! `ScratchpadEngine`. Pour **ce** principal : agent et profil relus via ses stores, toolsets
//! **actifs** (jamais un brouillon) listés par le contexte lié à la session — privé de l'appelant,
//! `G_…` du catalogue, `H_…` par `resolve_context` de l'hôte (`SeaContextStore` ne lit jamais la
//! ligne privée d'un autre, règle 3 de `../store/mod.rs`), restreints pour un sous-agent par
//! `select_toolsets` (`lymaille` 0.4.0, `DEC-32`) ; le droit se contrôle par `check_grants` sur
//! les **dépendances** de ces toolsets (noms `AdminOnly` du registre d'hôte et modules amont
//! réservés — `../upstream.rs`, amendement du 2026-12-06 —, plus la liste brute
//! `raw_admin_only_modules()` selon le propriétaire du toolset, amendement du 2026-12-12,
//! issue #118),
//! plus sur la définition qui ne porte plus de modules. Les capacités **brutes** (module des
//! features compilées et `host`, clients amont fournis par l'application, `resources` avec le
//! sujet de la session, tous les modules d'hôte enregistrés, modules des rôles MCP) entrent dans
//! un registre `Capabilities` :
//! seule la fonction `assemble` des toolsets produit la `Presentation` présentée au LLM — aucun
//! module brut n'est présenté. Pour chaque rôle lié du contexte ou exigé par les toolsets et leurs
//! types : `resolve_role` (hôte d'abord, repli table `mcp_access`) et `build_auth` avec le jeton
//! du tour. Une session `Config` n'assemble **aucun** client MCP et reçoit les modules de
//! configuration (`config_registration` sur nos stores).
//!
//! Le jeton `forward` n'est transmis qu'à `build_auth` et ne vit que dans le `SeaMcpAuth` du tour.
//! Aucune décision de droit n'est dupliquée : tout passe par `../identity.rs`, `../mcp_access.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use sea_orm::DatabaseConnection;
use zeroize::Zeroizing;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentRef;
use ::lymaille::AgentStore as _;
use ::lymaille::CancelHandle;
use ::lymaille::Capabilities;
use ::lymaille::Clock;
use ::lymaille::ConfigEnv;
use ::lymaille::ConfigStores;
use ::lymaille::ContextStore as _;
use ::lymaille::ContextType;
use ::lymaille::ContextTypeStore as _;
use ::lymaille::DefaultStrategy;
#[cfg(feature = "workflow")]
use ::lymaille::Event;
use ::lymaille::EventSink;
use ::lymaille::ImageData;
use ::lymaille::InferenceError;
use ::lymaille::InferenceFragment;
use ::lymaille::InferenceProvider;
use ::lymaille::InferenceRequest;
use ::lymaille::InferenceResponse;
use ::lymaille::InspectEnv;
use ::lymaille::InspectTool;
use ::lymaille::InspectionHost;
use ::lymaille::InspectionSlot;
use ::lymaille::InspectionTargetRef;
use ::lymaille::McpEnv;
use ::lymaille::McpRetryPolicy;
use ::lymaille::ModelSnapshot;
use ::lymaille::ModuleDescriptor;
use ::lymaille::NativeTool;
use ::lymaille::Presentation;
use ::lymaille::ProfileStore as _;
use ::lymaille::Provenance;
use ::lymaille::Provider;
use ::lymaille::ProviderStore as _;
use ::lymaille::ProviderSummarizer;
use ::lymaille::ResolvedContext;
use ::lymaille::ResolvedProfile;
use ::lymaille::RestoredSession;
use ::lymaille::RigConfig;
use ::lymaille::RigProvider;
use ::lymaille::Scratchpad;
use ::lymaille::ScratchpadEngine;
use ::lymaille::ScratchpadLimits;
use ::lymaille::SegmentContext;
use ::lymaille::SessionError;
use ::lymaille::SessionId;
use ::lymaille::SessionKind;
use ::lymaille::SessionState;
use ::lymaille::SessionStore as _;
use ::lymaille::SkillTool;
use ::lymaille::SystemClock;
use ::lymaille::Timestamp;
use ::lymaille::Toolset;
use ::lymaille::ToolsetContext;
use ::lymaille::ToolsetStore as _;
use ::lymaille::TurnConfig;
use ::lymaille::TurnImageCollector;
use ::lymaille::TurnLock;
use ::lymaille::TurnOutput;
use ::lymaille::TurnPermit;
use ::lymaille::TurnRunner;
use ::lymaille::assemble;
use ::lymaille::config_registration;
use ::lymaille::mcp_shell_descriptor;
use ::lymaille::restore_session;
use ::lymaille::session_context_registration;
use ::lymaille::session_tool_definitions;

use crate::lymaille::driver::NotificationSource;
#[cfg(feature = "workflow")]
use crate::lymaille::driver::StateExtras;
#[cfg(feature = "workflow")]
use crate::lymaille::driver::{
    DelegationDriver, DelegationSessions, DriverDeps, LauncherScope, McpPump, SessionDelegation,
    SessionSubagentLauncher, TurnScope,
};
use crate::lymaille::driver::{ExtrasSessionStore, SharedExtras};
use crate::lymaille::error::LymailleError;
use crate::lymaille::host::SharedHost;
use crate::lymaille::host_module::{HostCall, HostModules, HostSelect, mount_host_modules};
use crate::lymaille::identity::{
    CallerPrincipal, IdKind, Identity, check_grants, classify, raw_admin_only_modules,
};
use crate::lymaille::install_crypto_provider;
use crate::lymaille::interactive::images::SeaImageStore;
use crate::lymaille::mcp_access::{
    McpAuthMode, RoleBinding, SeaHostMcpAuth, auth_mode, build_auth, forward_token, resolve_role, server_for,
};
use crate::lymaille::mcp_mount::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DynConnector, DynMcpAuth, DynMcpConnector,
    McpConnectorFactory, MountDeps, RmcpConnectorFactory, mount_role_watched, timeout,
};
use crate::lymaille::natives::{
    MEMORY_MODULE_NAMES, MemoryEnv, SessionSkills, memory_modules, register_modules,
};
use crate::lymaille::resource_module::{ResourceRegistry, resources_module};
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::SeaContextStore;
use crate::lymaille::store::SeaSessionStore;
use crate::lymaille::upstream::UpstreamModules;
#[cfg(feature = "workflow")]
use ::lymaille::{InferenceLimiter, LocalCounter, RunRegistry, TimerSource, TodoList, UserInbox, WatcherSet};

use super::hub::EventHub;

/// Couture d'inférence (test) : produit le client d'inférence d'un provider, là où la production
/// construit un [`RigProvider`]. duplicat assumé de la couture de
/// `../../workflow/subagent_step.rs` : cette dernière est privée à son module et le module
/// `workflow` est gated par la feature `workflow`, que `lymaille` seul n'active pas
/// (`References` de la spec).
pub(crate) trait InferenceFactory: Send + Sync {
    /// Client pour l'adresse et la clé du provider résolu. `api_key` est déjà sortie de son
    /// `Zeroizing` ; nulle trace n'en porte la valeur.
    fn make(&self, address: String, api_key: Option<String>) -> Arc<dyn DynInference>;
}

/// Client d'inférence sous forme objet : [`InferenceProvider`] de `lymaille` n'est pas
/// object-safe (méthodes `impl Future`), le pas d'indirection est posé ici.
pub(crate) trait DynInference: Send + Sync {
    fn complete_dyn(
        &self,
        request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>>;

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>>;

    /// Flux typé (amendement du 2026-12-23, `./assemble.sdd`) : délègue à
    /// [`InferenceProvider::stream_events`] du provider sous-jacent, fragments typés dans leur
    /// ordre de réception. Sans lui le repli par défaut de `lymaille` émet tout le raisonnement
    /// après le texte.
    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>>;
}

impl<P> DynInference for P
where
    P: InferenceProvider + Sync + 'static,
{
    fn complete_dyn(
        &self,
        request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        Box::pin(self.complete(request))
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        Box::pin(self.stream(request, fragments))
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        Box::pin(self.stream_events(request, fragments))
    }
}

/// Fabrique de production : un [`RigProvider`] par provider résolu (feature `rig` de `lymaille`).
struct RigInferenceFactory;

impl InferenceFactory for RigInferenceFactory {
    fn make(&self, address: String, api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(RigProvider::new(&RigConfig::new(address, api_key)))
    }
}

/// Client objet rendu compatible avec le générique [`InferenceProvider`] de `lymaille`. `Clone` : un
/// `Arc`, partagé entre les tours et le résumeur de compaction (`./assemble.sdd`, amendement du
/// 2026-12-03 (b)).
#[derive(Clone)]
struct DynProvider(Arc<dyn DynInference>);

impl InferenceProvider for DynProvider {
    fn complete(
        &self,
        request: InferenceRequest,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send {
        self.0.complete_dyn(request)
    }

    fn stream<F>(
        &self,
        request: InferenceRequest,
        mut fragments: F,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send
    where
        F: FnMut(&str) + Send,
    {
        Box::pin(async move { self.0.stream_dyn(request, &mut fragments).await })
    }

    /// Flux typé (amendement du 2026-12-23, `./assemble.sdd`) : délègue au `stream_events` du
    /// client sous-jacent plutôt que de laisser le repli par défaut de `lymaille` émettre tout
    /// le raisonnement après le texte.
    fn stream_events<F>(
        &self,
        request: InferenceRequest,
        mut fragments: F,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send
    where
        F: FnMut(InferenceFragment) + Send,
    {
        Box::pin(async move { self.0.stream_events_dyn(request, &mut fragments).await })
    }
}

/// Ce que l'application fournit à l'assemblage (`Must` de la spec) : connexion, lecteurs de
/// ressources, secrets, hub d'événements, horloge, hôte optionnel, modules amont (`../upstream.rs`,
/// aucun client par défaut), et les deux coutures de test (inférence, connecteurs MCP) dont les
/// valeurs par défaut sont les fabriques de production.
pub struct AssembleDeps {
    /// Connexion à la base de l'application (identité, stores, module des ressources).
    pub db: DatabaseConnection,
    /// Registre des modules d'hôte enregistrés (`../host_module.rs`, DSD `scripts-hote`) :
    /// ceux que la définition accorde sont montés à l'étape 5, les noms `AdminOnly` augmentent
    /// la liste réservée de `check_grants` (amendement du 2026-11-11). `Default` est vide.
    pub host_modules: Arc<HostModules>,
    /// Modules amont `prometheus`, `loki` et `feeds` de `vynil-core` relayés par `lymaille`
    /// (`../upstream.rs`, amendement du 2026-12-06, DSD `DEC-34`) : clients construits par
    /// l'application au montage et politiques choisies par l'hôte ; enregistrés au registre
    /// `Capabilities` avant `resources` et les modules d'hôte, leurs noms `AdminOnly` augmentent
    /// la liste réservée de `check_grants`. `Default` ne porte aucun client : une application
    /// qui n'en fournit pas ne change en rien.
    pub upstream: Arc<UpstreamModules>,
    /// Registre des entités lisibles et écrivable par les agents (`../resource_module.rs`).
    pub readers: Arc<ResourceRegistry>,
    /// Résolveur des références d'authentification (`../secret.rs`).
    pub secrets: Arc<dyn SecretResolver>,
    /// Diffusion des événements de session (`./hub.rs`) — l'`EventSink` des tours et des modules.
    pub hub: Arc<EventHub>,
    /// Horloge des états, des tours et des modules.
    pub clock: Arc<dyn Clock>,
    /// Hôte applicatif optionnel (DSD `DEC-27`) : contextes `H_…` et décisions MCP.
    pub host: Option<SharedHost>,
    /// Service d'embedding de l'hôte (amendement du 2026-12-03, lot 7, `S7`) : passé à la mémoire et à l'outil
    /// `skill` de la session. `None` par défaut ; rupture du littéral, notée au CHANGELOG.
    #[cfg(feature = "embedding")]
    pub embedding: Option<crate::embedding::config::EmbeddingService>,
    /// Table des pilotes de délégation des sessions (lot 9, `Must` (a), DSD
    /// `miryad-core/delegation-sessions` `DEC-1`, `DEC-8` (a)) : l'assemblage y crée le pilote de
    /// la session au premier tour et le retrouve ensuite ; c'est l'**unique** champ que le lot 9
    /// ajoute à `AssembleDeps`, pour que la suite n'en casse plus. `None` laisse le comportement
    /// antérieur à l'identique : ni module `delegate`, ni `todo`, store non décoré en effet.
    /// Rupture du littéral, notée au CHANGELOG ; c'est la dernière de la 0.5.0 (`DEC-1`).
    #[cfg(feature = "workflow")]
    pub delegation: Option<Arc<DelegationSessions>>,
    /// Couture d'inférence : [`RigInferenceFactory`] en production. Traité `pub(crate)` : la
    /// couture n'est pas une surface publique — `AssembleDeps::new` pose la fabrique de
    /// production, les tests de ce fichier remplacent le champ.
    pub(crate) inference: Arc<dyn InferenceFactory>,
    /// Couture des connecteurs MCP : [`RmcpConnectorFactory`] en production. Traité
    /// `pub(crate)` comme la couture d'inférence.
    pub(crate) mcp: Arc<dyn McpConnectorFactory>,
}

impl AssembleDeps {
    /// Construit les dépendances de production : fabriques `rig` et `rmcp`, horloge système,
    /// registre d'hôte vide et sans hôte (l'application ajoute `host` et `host_modules` par
    /// construction des champs).
    #[must_use]
    pub fn new(
        db: DatabaseConnection,
        readers: Arc<ResourceRegistry>,
        secrets: Arc<dyn SecretResolver>,
        hub: Arc<EventHub>,
    ) -> Self {
        Self {
            db,
            host_modules: Arc::new(HostModules::new()),
            upstream: Arc::default(),
            readers,
            secrets,
            hub,
            clock: Arc::new(SystemClock::new()),
            host: None,
            #[cfg(feature = "embedding")]
            embedding: None,
            #[cfg(feature = "workflow")]
            delegation: None,
            inference: Arc::new(RigInferenceFactory),
            mcp: Arc::new(RmcpConnectorFactory),
        }
    }
}

/// Le store décoré du `TurnRunner` (`./assemble.sdd`, `Must` (f)) : décoré **toujours** —
/// `SharedExtras::new(pilote)` sous délégation, `SharedExtras::none()` sinon — pour que le type
/// du coureur ne dépende pas de la présence du pilote.
type SessionStoreDelegue = ExtrasSessionStore<SeaSessionStore, SharedExtras>;

/// Session assemblée : le `TurnRunner` prêt à recevoir les tours de l'utilisateur, l'annulation
/// racine de la session et les avis de provenance (rôles omis, écarts de reprise `OI-8`).
pub struct AssembledSession {
    runner: TurnRunner<DynProvider, DefaultStrategy<ProviderSummarizer<DynProvider>>, SessionStoreDelegue>,
    cancel: CancelHandle,
    notices: Vec<String>,
    toolset_versions: BTreeMap<String, String>,
    /// Le moteur de la session — conservé pour l'introspection de test (modules montés).
    engine: Arc<ScratchpadEngine>,
    /// Le pilote de la session (lot 9, `Must` (b)) : la portée de tour et la pompe y sont posées
    /// à chaque assemblage (case G4, run G-b) ; `end_turn` efface la portée ; la table
    /// (`deps.delegation`) reste la référence entre les tours.
    #[cfg(feature = "workflow")]
    delegation: Option<Arc<SessionDelegation>>,
}

impl std::fmt::Debug for AssembledSession {
    /// Opaque par construction : le moteur et le coureur portent des secrets (redactor, auths
    /// MCP) — rien n'y est rendu.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssembledSession").finish_non_exhaustive()
    }
}

impl AssembledSession {
    /// Le tour `text` de l'utilisateur, sous l'annulation racine de la session.
    ///
    /// # Errors
    ///
    /// `LymailleError::Store` sur panne du store de session, `LymailleError::Run` sinon.
    pub async fn run_turn(&mut self, text: &str) -> Result<TurnOutput, LymailleError> {
        let cancel = self.cancel.clone();
        self.runner.run_turn(text, &cancel).await.map_err(from_session)
    }

    /// Les contrôles de soumission d'un envoi d'images, sans rien ranger ni ouvrir de tour
    /// (amendement 0.11.0, `./assemble.sdd`) : le profil de la session doit déclarer vision, le
    /// port d'images posé à l'assemblage doit exister, et chaque image ne doit pas être vide, ne
    /// doit pas dépasser la borne et doit correspondre à son type déclaré. Relais du
    /// `TurnRunner::check_images` de `lymaille` — l'hôte peut refuser l'envoi avant d'y répondre.
    ///
    /// # Errors
    ///
    /// `LymailleError::Run` sur refus d'une image (texte fixe de `lymaille`, jamais d'octet),
    /// `LymailleError::Store` sur panne du store.
    pub fn check_images(&self, images: &[ImageData]) -> Result<(), LymailleError> {
        self.runner.check_images(images).map_err(from_session)
    }

    /// Le tour `text` de l'utilisateur avec les images `images`, sous l'annulation racine de la
    /// session (amendement 0.11.0, `./assemble.sdd`) : les contrôles de soumission passent avant
    /// tout, puis les octets sont rangés par le port posé à l'assemblage et le tour court comme
    /// [`Self::run_turn`].
    ///
    /// # Errors
    ///
    /// `LymailleError::Store` sur panne du store de session, `LymailleError::Run` sinon (refus
    /// d'une image compris — texte fixe de `lymaille`, jamais d'octet).
    pub async fn run_turn_with_images(
        &mut self,
        text: &str,
        images: Vec<ImageData>,
    ) -> Result<TurnOutput, LymailleError> {
        let cancel = self.cancel.clone();
        self.runner
            .run_turn_with_images(text, images, &cancel)
            .await
            .map_err(from_session)
    }

    /// Le script Rhai `script` du pad hors tour (`./external.sdd`) : exécuté par
    /// `TurnRunner::run_pad` exactement comme dans un tour — mêmes toolsets, mêmes droits, mêmes
    /// rôles MCP, annulation `cancel` de l'appelant fusionnée à la racine de la session — sans
    /// aucun appel au modèle et sans ajouter de message à l'historique. Rend le texte que le
    /// script a produit et dit s'il a échoué ; l'état est sauvegardé après le script.
    ///
    /// # Errors
    ///
    /// `LymailleError::Store` sur panne du store de session, `LymailleError::Run` sinon.
    pub(crate) async fn run_pad(
        &mut self,
        script: &str,
        cancel: &CancelHandle,
    ) -> Result<(String, bool), LymailleError> {
        self.runner.run_pad(script, cancel).await.map_err(from_session)
    }

    /// L'anse d'annulation racine de la session.
    #[must_use]
    pub const fn cancel(&self) -> &CancelHandle {
        &self.cancel
    }

    /// Les avis de provenance produits à l'assemblage (rôles optionnels omis, reprise).
    #[must_use]
    pub fn notices(&self) -> &[String] {
        &self.notices
    }

    /// Les versions effectives des toolsets montés (`Provenance` de la session).
    #[must_use]
    pub const fn toolset_versions(&self) -> &BTreeMap<String, String> {
        &self.toolset_versions
    }

    /// Le moteur assemblé de la session — pour l'introspection (fonctions et modules montés).
    #[must_use]
    pub fn engine(&self) -> Arc<ScratchpadEngine> {
        Arc::clone(&self.engine)
    }

    /// Efface la portée de tour du pilote de la session (`Must` (d), lot 9 run G-b) : le
    /// gestionnaire l'appelle à la fin du tour, quelle qu'en soit l'issue. Sans pilote, il ne
    /// fait rien.
    #[cfg(feature = "workflow")]
    pub(crate) fn end_turn(&self) {
        if let Some(entry) = self.delegation.as_ref() {
            entry.scope.clear();
        }
    }
}

/// Message fixe d'une liste de tâches illisible à l'écriture (`./assemble.sdd`, `Must` (f)) : un
/// verrou empoisonné n'écrit jamais une liste vide qui perdrait les tâches. Fonction pure à part
/// pour que le `Scenario` en prouve le message sans installer de subscriber (`CON-6`).
#[cfg(feature = "workflow")]
fn trace_todo_illisible() -> &'static str {
    "todo list unreadable"
}

/// Trace `warn` de la liste de tâches illisible à l'écriture : le message fixe de
/// [`trace_todo_illisible`] — jamais le contenu.
#[cfg(feature = "workflow")]
fn warn_todo_illisible() {
    tracing::warn!("{}", trace_todo_illisible());
}

/// Les extras du tour (`./assemble.sdd`, `Must` (f)) : le pilote de la session et la liste de
/// tâches montée à ce tour. À chaque `save`, les valeurs du pilote sont posées d'abord, puis la
/// todo. Amendement du 2026-12-07 (e2), case G10 : quand la restauration a été refusée
/// (`preserve_state`), les extras n'écrivent ni watchers, ni minuteurs, ni handles de runs — l'état
/// en base reste intact ; la todo, elle, reste écrite (une todo saine même vide). Quand la todo de
/// l'état était illisible à **ce** tour (`todo_illisible`), la todo n'est écrite que si la liste du
/// tour n'est pas vide — la todo d'origine demeure tant qu'aucune tâche neuve n'y est ajoutée, qui
/// la remplace alors. `Clone` de [`TodoList`] : un handle partagé, les clones voient les mêmes
/// tâches. Amendement 0.15.0 (`Must` « todo masquée au stockage ») : le texte des tâches est
/// masqué par le redactor de la session (clé du fournisseur, jeton du tour — même masqueur que
/// l'événement) **avant** d'être posé dans l'état persisté.
#[cfg(feature = "workflow")]
struct TurnExtras {
    driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
    todo: TodoList,
    /// La restauration de l'état persisté a été refusée (`Must` (e2)) : les valeurs du pilote ne
    /// sont pas écrites — la todo, elle, l'est (voir `apply_to`).
    preserve_state: bool,
    /// La todo de l'état était illisible à ce tour (avis « todo list ignored ») : la todo n'est
    /// écrite que si la liste du tour porte une tâche — une liste vide laisse la todo d'origine
    /// intacte.
    todo_illisible: bool,
    /// Le redactor de la session (amendement 0.15.0) : masque le texte des tâches avant
    /// l'écriture dans l'état persisté — la relecture de l'historique ne rend jamais un secret
    /// que le direct masquait.
    redactor: ::lymaille::Redactor,
}

#[cfg(feature = "workflow")]
impl StateExtras for TurnExtras {
    fn apply_to(&self, state: &mut SessionState) {
        if !self.preserve_state {
            self.driver.apply_to(state);
        }
        match self.todo.to_values() {
            Ok(values) => {
                // Amendement du 2026-12-07 (e2), case G10 : une todo **illisible** à l'assemblage
                // n'est écrite que dès que la liste du tour porte une tâche — tant qu'elle reste
                // vide, la todo d'origine demeure ; la première tâche neuve la remplace. Une todo
                // saine reste écrite à chaque sauvegarde, même vide (une liste vidée par l'agent
                // serait persistée vide — `lymaille` 0.6.0 n'offre pourtant aucune suppression).
                // Amendement 0.15.0 (`Must` « todo masquée au stockage ») : le texte des tâches
                // est masqué par le redactor de la session — même masqueur que l'événement —
                // AVANT d'être posé dans l'état persisté.
                let values: Vec<serde_json::Value> = values
                    .iter()
                    .map(|value| self.redactor.redact_json(value))
                    .collect();
                if !self.todo_illisible || !values.is_empty() {
                    state.set_todo(values);
                }
            }
            Err(_poisoned) => warn_todo_illisible(),
        }
    }
}

/// Verrou de passage d'un assemblage (`./assemble.sdd`, amendement #81 lot 1, DSD `DEC-31`) :
/// le gestionnaire tient déjà le vrai permis auprès de la porte partagée ; le `TurnRunner` de
/// `lymaille` ne doit donc **pas** reprendre un second verrou, mais voir la perte du bail.
/// Premier `try_begin` → un `TurnPermit` porteur du jeton `lost` du permis du gestionnaire ;
/// second appel (même assemblage) → `TurnActive`, comme une porte qui refuserait.
/// Privé à ce fichier (`pub(crate)`), jamais une surface publique.
struct LeaseTurnLock {
    /// Jeton de perte de bail du permis tenu par le gestionnaire (partagé par clones).
    lost: CancelHandle,
    /// Le jeton n'est attaché qu'au premier permis : un assemblage = un tour sous ce bail.
    taken: std::sync::atomic::AtomicBool,
}

impl TurnLock for LeaseTurnLock {
    fn try_begin(
        &self,
        session: SessionId,
    ) -> Pin<Box<dyn Future<Output = Result<TurnPermit, SessionError>> + Send>> {
        let premier = !self.taken.swap(true, std::sync::atomic::Ordering::SeqCst);
        let lost = self.lost.clone();
        Box::pin(async move {
            if premier {
                // `release` vide : c'est le gestionnaire qui libère le vrai verrou, pas nous.
                Ok(TurnPermit::new(session, || {}, lost))
            } else {
                Err(SessionError::TurnActive(session))
            }
        })
    }
}

/// L'étape de l'assemblage qui a échoué (`./assemble.sdd`, amendement du 2026-12-13, issue
/// #124). L'étape est portée par le type d'erreur interne de l'assemblage et **jamais déduite
/// d'un texte** : elle est taguée au site d'échec. Lue par `./manager.sdd` pour nommer l'étape du
/// `TurnEnded` d'échec d'assemblage — le détail de l'erreur ne quitte jamais le serveur.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssembleStep {
    /// La définition de l'agent (agent inconnu, panne du store des définitions).
    AgentUnavailable,
    /// Le profil absent, inconnu ou sans défaut.
    ProfileMissing,
    /// Le provider, le secret ou le client d'inférence.
    ProviderUnavailable,
    /// Le contexte, les toolsets, les droits ou les types requis.
    ToolsetFailed,
    /// Le montage d'un serveur MCP.
    McpFailed,
    /// Le reste.
    Internal,
}

impl AssembleStep {
    /// Le code fixe de l'étape, porté par le `code` du `TurnEnded` (`./manager.sdd`, issue
    /// #124) — jamais le détail de l'erreur.
    #[must_use]
    pub(crate) const fn code(self) -> &'static str {
        match self {
            Self::AgentUnavailable => "agent_unavailable",
            Self::ProfileMissing => "profile_missing",
            Self::ProviderUnavailable => "provider_unavailable",
            Self::ToolsetFailed => "toolset_failed",
            Self::McpFailed => "mcp_failed",
            Self::Internal => "internal",
        }
    }
}

/// L'erreur interne de l'assemblage : l'[étape](AssembleStep) qui a produit l'échec et l'erreur
/// `lymaille` elle-même. Les fonctions publiques ([`assemble_session`], [`assemble_auto_session`])
/// continuent de rendre [`LymailleError`] — l'étape n'est lue que par le gestionnaire
/// (`./manager.sdd`, issue #124).
#[derive(Debug)]
pub(crate) struct AssembleError {
    /// L'étape qui a échoué.
    pub(crate) step: AssembleStep,
    /// L'erreur `lymaille` elle-même (détail qui ne quitte jamais le serveur).
    pub(crate) source: LymailleError,
}

/// Un échec non tagué est `internal` : seuls les sites tagués (agent, profil, provider, toolset,
/// MCP) portent une étape précise (`./assemble.sdd`, amendement du 2026-12-13, issue #124).
impl From<LymailleError> for AssembleError {
    fn from(source: LymailleError) -> Self {
        Self {
            step: AssembleStep::Internal,
            source,
        }
    }
}

/// Tague `source` avec l'étape `pas` — le site d'échec nomme son étape, jamais l'inverse
/// (`./assemble.sdd`, amendement du 2026-12-13, issue #124).
fn au_pas(pas: AssembleStep, source: LymailleError) -> AssembleError {
    AssembleError { step: pas, source }
}

/// Assemble le moteur et le `TurnRunner` de la session `session` de l'agent `agent_id` pour ce
/// principal (`Must` de la spec, étapes 1 à 6).
///
/// # Errors
///
/// - `LymailleError::NotFound` : agent inconnu de ce principal, toolset actif listé par le
///   contexte absent.
/// - `LymailleError::Forbidden` : dépendance d'un toolset réservée aux admins (`check_grants`,
///   étape 4 bis), rôle **requis** vers un serveur refusé (`"mcp server unavailable"`), `forward`
///   sans jeton.
/// - `LymailleError::InvalidDefinition` : nom de module invalide ou pris, moteur impossible à
///   construire. Un toolset en échec d'assemblage n'est **pas** une erreur : il est omis et
///   signalé dans `notices`.
/// - `LymailleError::Store` / `LymailleError::Config` / `LymailleError::Run` : pannes des stores,
///   collision de nom de rôle MCP, du moteur ou d'un tour.
// Spec `assemble.sdd` (tâche bail de #81, 2026-11-15 ; amendement du 2026-12-07 (g)) : entrée
// publique à 7 paramètres — la signature-contract ; l'origine du tour ne concerne que
// `assemble_with` (9 paramètres, amendement (g)).
#[allow(clippy::too_many_arguments)]
pub async fn assemble_session(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    agent_id: &str,
    session: &SessionId,
    token: Option<Zeroizing<String>>,
    lease: Option<CancelHandle>,
) -> Result<AssembledSession, LymailleError> {
    assemble_with(
        deps,
        caller,
        kind,
        agent_id,
        session,
        token,
        lease,
        &[],
        TurnOrigin::Human,
    )
    .await
    .map_err(|error| error.source)
}

/// L'origine d'un tour (`./assemble.sdd`, amendement du 2026-12-07 (g), DSD `DEC-5` (e)) :
/// privée à ce fichier — la seule différence de politique est le retrait d'un rôle `forward`
/// sans jeton en tour automatique. L'origine externe (`./external.sdd`) n'a aucune politique de
/// rôle propre (`is_automatic` faux comme `Human`) ; ses deux différences sont la clé non résolue
/// tolérée à l'étape 3 ([`TurnOrigin::tolere_cle_absente`]) et l'absence de surveillance
/// (`TurnOrigin::is_external`, Must 0.14.0).
#[derive(Clone, Copy, PartialEq, Eq)]
enum TurnOrigin {
    /// `assemble_session` : l'appelant fournit (ou non) le jeton interactif.
    Human,
    /// `assemble_auto_session` : tour déclenché sans jeton interactif.
    Automatic,
    /// `assemble_external` (`./external.sdd`) : pad hors tour d'un agent externe — même
    /// politique de rôles que `Human`, mais une référence de clé refusée n'interrompt pas
    /// l'assemblage.
    External,
}

impl TurnOrigin {
    /// Le tour est-il automatique ?
    #[must_use]
    const fn is_automatic(self) -> bool {
        matches!(self, Self::Automatic)
    }

    /// La clé du fournisseur est-elle non résolue tolérée (`./external.sdd`) ? Sur ce seul
    /// chemin, une référence de clé que le résolveur refuse n'interrompt pas l'assemblage :
    /// `api_key` absente, masquage sur le jeton seul.
    #[must_use]
    const fn tolere_cle_absente(self) -> bool {
        matches!(self, Self::External)
    }

    /// L'assemblage est-il celui d'un agent externe (`./external.sdd`) ? Must 0.14.0 : sur ce
    /// chemin aucune surveillance n'est montée — aucun pilote de délégation, donc ni pompe, ni
    /// inbox, ni modules `delegate`/`todo`/`watch` : rien ne pourrait réveiller la session.
    // La seule consommation est le saut de `session_delegation`, lui-même derrière `workflow`.
    #[cfg(feature = "workflow")]
    #[must_use]
    const fn is_external(self) -> bool {
        matches!(self, Self::External)
    }
}

/// Assemble la session pour un tour **automatique** (`./assemble.sdd`, amendement du 2026-12-07
/// (g)) : jeton `None`, origine « automatique » — un rôle `forward` sans jeton est retiré **même
/// s'il est requis** (trace et avis sans nom), tout autre refus suit la politique habituelle.
///
/// # Errors
///
/// Les mêmes que [`assemble_session`], moins le refus `forward` sans jeton (retiré en origine
/// automatique).
// Spec `assemble.sdd` (`Must` (g), amendement du 2026-12-13, issue #124) : la signature est
// fixée par la spec et rend `LymailleError` ; le gestionnaire appelle `assemble_turn` (qui porte
// l'étape de l'échec) avec la même configuration — jeton `None`, origine automatique — donc cette
// entrée n'a plus de consommateur de production. L'allow provisoire demeure jusqu'à ce que la
// spec retire l'entrée.
#[allow(dead_code)]
pub(crate) async fn assemble_auto_session(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    agent_id: &str,
    session: &SessionId,
    lease: Option<CancelHandle>,
) -> Result<AssembledSession, LymailleError> {
    assemble_turn(deps, caller, kind, agent_id, session, None, lease, true)
        .await
        .map_err(|error| error.source)
}

/// Assemblage d'un tour pour le gestionnaire (`./manager.sdd`, amendement du 2026-12-13, issue
/// #124) : même configuration que [`assemble_session`] (origine humaine, jeton fourni) ou que
/// [`assemble_auto_session`] (origine automatique, jeton `None`), mais rend [`AssembleError`] —
/// l'étape qui a échoué, lue par le gestionnaire pour nommer le `TurnEnded` d'échec. En origine
/// automatique le jeton est **forcément** `None` (un tour automatique n'a pas de jeton
/// interactif).
// Spec `assemble.sdd` (amendement du 2026-12-13, issue #124) et `./manager.sdd` : l'assemblage
// d'un tour porte la signature-contract plus l'origine du tour — 8 paramètres, l'origine
// automatique forcée sans jeton interactif.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn assemble_turn(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    agent_id: &str,
    session: &SessionId,
    token: Option<Zeroizing<String>>,
    lease: Option<CancelHandle>,
    automatic: bool,
) -> Result<AssembledSession, AssembleError> {
    let origin = if automatic {
        TurnOrigin::Automatic
    } else {
        TurnOrigin::Human
    };
    let token = if automatic { None } else { token };
    assemble_with(deps, caller, kind, agent_id, session, token, lease, &[], origin).await
}

/// Assemblage du chemin externe (`./external.sdd`, `SessionManager::external_run_pad`) : même
/// configuration qu'un tour ordinaire (origine humaine, jeton fourni par l'appelant), avec le
/// signal de perte du bail partagé transmis au runner. Une référence de clé que le résolveur
/// refuse n'interrompt pas l'assemblage : `api_key` absente, masquage sur le jeton seul.
///
/// # Errors
///
/// Les mêmes que [`assemble_session`], moins le refus de clé non résolue (tolérée sur ce chemin).
pub(crate) async fn assemble_external(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    agent_id: &str,
    session: &SessionId,
    token: Option<Zeroizing<String>>,
    lease: Option<CancelHandle>,
) -> Result<AssembledSession, LymailleError> {
    assemble_with(
        deps,
        caller,
        kind,
        agent_id,
        session,
        token,
        lease,
        &[],
        TurnOrigin::External,
    )
    .await
    .map_err(|error| error.source)
}

/// Stratégie de compaction d'une session (`./assemble.sdd`, amendement du 2026-12-03 (b)) : le
/// résumé passe par le fournisseur de la session, avec le profil de la session ; le rejeu du
/// raisonnement suit ce même profil.
fn strategie_de_session(
    provider: &DynProvider,
    profile: &ResolvedProfile,
) -> DefaultStrategy<ProviderSummarizer<DynProvider>> {
    DefaultStrategy::new(
        ProviderSummarizer::new(provider.clone(), profile.clone()),
        profile.replay(),
    )
}

/// Cœur de `assemble_session` avec la liste de modules réservés injectée — séparateur du
/// `Scenario` « un module réservé à l'admin est refusé à l'assemblage » ; la fonction publique
/// passe la liste vide.
// Spec `assemble.sdd` (tâche bail de #81, 2026-11-15 ; amendement du 2026-12-07 (g)) : 9
// paramètres — le jeton de bail puis l'origine du tour s'ajoutent à une signature-contract ;
// `assemble_session` et `assemble_auto_session` restent les entrées à 7 et 6.
#[allow(clippy::too_many_arguments)]
// Spec `assemble.sdd` (`Must`, étapes 1 à 6) : le corps suit l'ordre des étapes de la spec et le
// pilote du lot 9 (`Must` amendé du 2026-12-07 (b) à (d)) s'insère entre les étapes 4 et 4 bis —
// le découper délayerait le contrat étape par étape.
#[allow(
    clippy::too_many_lines,
    reason = "assemble.sdd : le corps suit les étapes 1 à 6 de la spec, le pilote du lot 9 (b à d) s'y insère"
)]
async fn assemble_with(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    agent_id: &str,
    session: &SessionId,
    token: Option<Zeroizing<String>>,
    lease: Option<CancelHandle>,
    reserved: &[&str],
    origin: TurnOrigin,
) -> Result<AssembledSession, AssembleError> {
    install_crypto_provider();
    // Étapes 1 à 3 : stores du sujet de l'appelant, définition relue, profil et client
    // d'inférence — la référence d'auth n'est résolue qu'ici, à la construction du client
    // (`DEC-16`). Étape 3 (`DEC-32`) : la définition ne porte plus de modules, plus de
    // `check_grants` sur elle — le droit se lit sur les dépendances des toolsets (étape 4 bis).
    // Origine externe (`./external.sdd`) : une référence de clé refusée n'interrompt pas
    // l'assemblage (`tolere_cle_absente`).
    let resolved = resolve_inference_cle(deps, caller, agent_id, origin.tolere_cle_absente()).await?;
    // Étape 4 : toolsets actifs du contexte lié (immuable, porté par l'état persisté — `DEC-28`),
    // complétés par les ajouts de l'hôte pour l'appelant (issue #116, DSD `DEC-36`), restreints
    // pour un sous-agent par `select_toolsets` ; les noms ignorés de la restriction et les noms
    // ajoutés introuvables sont des avis, jamais des toolsets ajoutés. L'étape de l'échec est
    // taguée dans `resolve_scope` elle-même (issue #124) : le LOAD du store de sessions est
    // `internal`, le reste du périmètre `toolset_failed`.
    let scope = resolve_scope(deps, caller, &resolved.stores, &resolved.definition, session).await?;
    // L'annulation racine de la session est créée avant les montages `delegate`/`todo` du lot 9
    // (case G3, `Must` (c)) — déplacement en amont sans changement de comportement.
    let cancel = CancelHandle::new();
    // Lot 9, run G-a (`Must` (b), DSD `miryad-core/delegation-sessions` `DEC-8` (a)) : pilote de
    // la session — créé au premier tour, retrouvé ensuite (`delegation.get`). Sans table
    // (`deps.delegation` = `None`), session `Config` ou sous-agent : rien, le comportement reste
    // celui de l'avant-lot. Les avis du pilote rejoignent ceux de l'assemblage.
    // Origine externe (`./external.sdd`, Must 0.14.0) : aucune surveillance n'est montée — aucun
    // pilote, donc ni pompe, ni inbox, ni modules `delegate`/`todo`/`watch`
    // (`modules_delegation` rend vide sans pilote) : rien ne pourrait réveiller la session.
    #[cfg(feature = "workflow")]
    let (delegation_entry, delegation_notices, delegation_cibles, delegation_candidats) =
        if origin.is_external() {
            (None, Vec::new(), BTreeMap::new(), Vec::new())
        } else {
            session_delegation(deps, caller, kind, session, &resolved, &scope).await?
        };
    // Lot 9, run G-b (case G3, `Must` (c)) et run W (case W2, `Must` (c2)) : les modules
    // `delegate`, `todo` et `watch` entrent dans le registre brut avant `assemble(...)`, leurs
    // noms rejoignent la garde `taken` avant tout montage MCP. Sans pilote, aucun module — le
    // comportement reste celui de l'avant-lot.
    // Amendement du 2026-12-07 (e2), case G10 : le booléen signale une todo illisible à ce tour —
    // les extras du tour n'écriront la todo que si la liste du tour porte une tâche.
    #[cfg(feature = "workflow")]
    let (delegation_modules, delegation_todo, todo_illisible, modules_notices) = modules_delegation(
        deps,
        &resolved,
        session,
        delegation_entry.as_deref(),
        &cancel,
        token.as_ref(),
        &delegation_candidats,
    )
    .await?;
    // Tâche 0.13.0 (`./assemble.sdd`, images des outils) : un collecteur d'images par session
    // assemblée — le même est donné à la `TurnConfig` et au `McpEnv` de chaque rôle MCP monté,
    // pour que les images rendues par un tool atteignent le modèle du tour suivant.
    let image_collector = Arc::new(TurnImageCollector::new());
    // Étapes 4 bis, 4 ter et 5 (jusqu'au montage des rôles) : droit sur les dépendances, registre
    // brut des capacités, modules MCP — aucune capacité n'est présentée telle quelle, seul
    // `assemble` produit la `Presentation`.
    let (capabilities, sources, mut notices) = gather_capabilities(
        deps,
        caller,
        kind,
        &scope,
        session,
        &resolved,
        token.as_ref(),
        reserved,
        origin,
        &image_collector,
        #[cfg(feature = "workflow")]
        delegation_modules,
    )
    .await?;
    #[cfg(feature = "workflow")]
    {
        notices.extend(delegation_notices);
        notices.extend(modules_notices);
    }
    // Fin d'étape 5 : `assemble` des toolsets actifs sur le registre brut, puis le moteur sur la
    // présentation — un toolset en échec d'assemblage est omis et signalé en avis, jamais fatal.
    // Amendement #146 : la référence du niveau partagé est résolue avant la construction du
    // moteur (`MemoryEnv`) ; une panne de l'hôte ne fait pas échouer l'ouverture.
    let shared_reference = shared_reference_for(deps, caller, &scope).await;
    // Tâche du 2026-12-24 (`assemble.sdd`) : l'emplacement d'inspection est créé ici et partagé entre
    // les modules de configuration (`config_registration`) et l'outil `rhai_prod_inspect` de la session
    // `Config` — le même `InspectionSlot`, pour que la cible ouverte par les modules soit celle que
    // l'outil lit.
    let inspection_slot = Arc::new(InspectionSlot::new());
    let (engine, assembly_notices, skills) = build_engine(
        deps,
        &resolved,
        kind,
        session,
        &scope,
        &capabilities,
        token.as_ref(),
        shared_reference.as_deref(),
        &inspection_slot,
        #[cfg(feature = "workflow")]
        delegation_entry.as_deref(),
    )?;
    notices.extend(assembly_notices);
    let toolset_versions: BTreeMap<String, String> = scope
        .toolsets
        .iter()
        .map(|toolset| (toolset.name().to_owned(), toolset.version().to_string()))
        .collect();

    // Étape 6 : état et pad — reprise via `restore_session` quand la session existe (avis de
    // provenance transmis, `OI-8`), sinon état neuf de la nature demandée.
    let session_store = resolved.stores.sessions();
    let provenance = Provenance::new(resolved.definition.fingerprint(), toolset_versions.clone());
    let (state, pad, restore_notices) = if session_store.load(session).await.map_err(from_session)?.is_some()
    {
        let restored: RestoredSession =
            restore_session(&session_store, session, Arc::clone(&engine), &provenance)
                .await
                .map_err(from_session)?;
        restored.into_parts()
    } else {
        let fresh = SessionState::new(
            session.clone(),
            AgentRef::new(resolved.definition.id(), resolved.definition.fingerprint()),
            scope.context_name.clone(),
            toolset_versions.clone(),
            deps.clock.now(),
        )
        .with_kind(kind);
        (fresh, Scratchpad::new(Arc::clone(&engine)), Vec::new())
    };
    notices.extend(restore_notices);

    let limits = ScratchpadLimits::new();
    let budget = resolved.profile.budget(
        u64::try_from(::lymaille::DEFAULT_SUMMARY_PROMPT.chars().count()).unwrap_or(u64::MAX),
        u64::try_from(limits.render_cap_chars()).unwrap_or(u64::MAX),
    );
    let turn_config = TurnConfig::new(
        Arc::clone(&deps.clock),
        configured_redactor(resolved.api_key.as_ref(), token.as_ref()),
        Arc::clone(&deps.hub) as Arc<dyn EventSink>,
        CancelHandle::new(),
        budget,
    )
    .with_agent(resolved.definition.id());
    // Amendement 0.11.0 (images, `./assemble.sdd` `Must`) : le port des octets est posé sur
    // **chaque** session assemblée — sans lui, un tour soumis avec une image est refusé avant tout
    // (`StoreUnavailable`). Les octets vivent sur la base de l'hôte (`./images.rs`).
    let turn_config = turn_config.with_image_store(Arc::new(SeaImageStore::new(deps.db.clone())));
    // Tâche 0.13.0 (`./assemble.sdd`) : le même collecteur que celui des `McpEnv` des rôles montés
    // — le tour le draine après les résultats d'une itération et range les images par le port.
    let turn_config = turn_config.with_image_collector(Arc::clone(&image_collector));
    // Bail partagé (`./assemble.sdd`, amendement #81 lot 1) : sous `Some(lost)`, le coureur
    // voit la perte du bail porté par le permis du gestionnaire sans reprendre de verrou ;
    // sous `None`, la porte par défaut de `lymaille` est conservée, rien ne change.
    let turn_config = match lease {
        Some(lost) => turn_config.with_turn_lock(Arc::new(LeaseTurnLock {
            lost,
            taken: std::sync::atomic::AtomicBool::new(false),
        })),
        None => turn_config,
    };
    // Amendement du 2026-12-01 (d) : `skill` est construit une fois l'état connu (début de session),
    // et les définitions du segment gardent un ordre fixe (`lymaille` 0.5.0, reprise : un ordre ou
    // une valeur instable ajouterait un segment à chaque tour). Tâche du 2026-12-24 (`assemble.sdd`) :
    // cet ordre est `session_tool_definitions(kind)` — `rhai_pad`, `skill` puis `rhai_prod_inspect`
    // pour `Config`, `rhai_pad`, `skill` seuls pour les autres natures.
    // Garde : l'outil passe toujours par `skill_tool_de_session`, seul porteur du redactor de session
    // (clé du provider, jeton) ; le test `le_skill_masque_la_cle_du_provider` n'observe que ce chemin.
    // Amendement du 2026-12-03 (a) : prompt rendu puis masqué, avant que `skills` ne parte dans l'outil.
    // 0.14.0 (`./assemble.sdd`) : les instructions que l'hôte donne au projet rejoignent ce prompt ;
    // une panne de l'hôte fait échouer le tour, comme `context_toolsets`.
    let instructions = instructions_hote(deps, caller, &scope).await?;
    let prompt = prompt_de_session(
        &resolved,
        &scope,
        &skills,
        state.created_at(),
        token.as_ref(),
        instructions.as_deref(),
    )
    .map_err(|error| au_pas(AssembleStep::AgentUnavailable, error))?;
    let skill_tool = skill_tool_de_session(deps, skills, &resolved, &state, &limits, token.as_ref())?;
    // Tâche du 2026-12-24 (`assemble.sdd`) : l'outil `rhai_prod_inspect` de la session `Config` est
    // construit ici — tant que `resolved` est intact (`resolved.client` et `resolved.profile` ne
    // sont déplacés dans le provider et le coureur que plus bas) — puis enregistré sur le coureur
    // après `skill`. Le connecteur d'inspection est éphémère : il est créé à l'appel de l'outil,
    // pour lister seulement, jamais monté sur le moteur (`Must not` — « monter un client MCP pour
    // une session `Config` »).
    let inspection = if kind == SessionKind::Config {
        Some(outil_inspection_de_session(
            deps,
            caller,
            &resolved,
            token.as_ref(),
            capabilities,
            &inspection_slot,
            session,
        )?)
    } else {
        None
    };
    let segment = SegmentContext::new(
        prompt,
        session_tool_definitions(kind),
        ModelSnapshot::new(resolved.profile.model(), resolved.profile.replay()),
    );
    let provider = DynProvider(resolved.client);
    let strategy = strategie_de_session(&provider, &resolved.profile);
    // Lot 9, run G-c (case G7, `Must` (f)) : le store est décoré pour le coureur — chaque `save`
    // écrit les valeurs du pilote **et** la todo montée à ce tour dans l'état. Sans pilote,
    // `SharedExtras::none()` : rien n'est écrit, le type du coureur ne change pas.
    #[cfg(feature = "workflow")]
    let store_tour = {
        let extras = match (delegation_entry.as_ref(), delegation_todo.as_ref()) {
            (Some(entry), Some(todo)) => SharedExtras::new(Arc::new(TurnExtras {
                driver: Arc::clone(&entry.driver),
                todo: todo.clone(),
                // Amendement du 2026-12-07 (e2), case G10 : un état refusé n'est jamais
                // réécrit ; une todo illisible à ce tour n'est pas écrasée.
                preserve_state: entry.preserve_state,
                todo_illisible,
                // Amendement 0.15.0 (`Must` « todo masquée au stockage ») : le même masqueur que
                // l'événement (clé du fournisseur, jeton du tour) masque le texte des tâches
                // avant leur écriture dans l'état persisté.
                redactor: configured_redactor(resolved.api_key.as_ref(), token.as_ref()),
            })),
            _ => SharedExtras::none(),
        };
        ExtrasSessionStore::new(resolved.stores.sessions(), Arc::new(extras))
    };
    #[cfg(not(feature = "workflow"))]
    let store_tour = ExtrasSessionStore::new(resolved.stores.sessions(), Arc::new(SharedExtras::none()));
    let mut runner = TurnRunner::new(
        provider,
        strategy,
        resolved.profile,
        segment,
        pad,
        store_tour,
        state,
        turn_config,
    );
    runner.with_native_tool(skill_tool).map_err(from_session)?;
    // Tâche du 2026-12-24 (`assemble.sdd`) : l'outil d'inspection de la session `Config`, construit
    // plus haut tant que `resolved` est intact, est enregistré ici — sur les mêmes stores et le même
    // `InspectionSlot` que les modules de configuration. Les autres natures sont inchangées.
    if let Some(inspection) = inspection {
        runner.with_native_tool(inspection).map_err(from_session)?;
    }
    // Lot 9, run G-b (case G4, `Must` (d)) : la portée de tour du pilote porte le contexte stocké
    // et un clone du jeton du tour ; amendement 0.11.0 : elle porte aussi les cibles de
    // délégation relues de l'hôte à ce tour. La pompe suit les rôles montés à ce tour
    // (remplacement, `DEC-8` (d)) ; la boîte du pilote est donnée au coureur. Sans pilote, rien
    // ne change.
    #[cfg(feature = "workflow")]
    if let Some(entry) = delegation_entry.as_ref() {
        entry
            .scope
            .set(delegation_du_tour(&scope, token.as_ref(), delegation_cibles));
        entry.pump.set_sources(sources);
        runner.with_inbox(entry.driver.inbox());
    }
    #[cfg(not(feature = "workflow"))]
    let _ = sources;
    Ok(AssembledSession {
        runner,
        cancel,
        notices,
        toolset_versions,
        engine,
        #[cfg(feature = "workflow")]
        delegation: delegation_entry,
    })
}

/// Message fixe de l'absence de profil par défaut (amendement du 2026-11-13, issue #75,
/// ./assemble.sdd) : un agent sans profil explicite et sans profil fourni par l'hôte (hôte
/// absent, `Ok(None)` ou `Err(HostError)` — erreur sans contenu, jamais citée) — porté par
/// [`LymailleError::Config`] (`MRD-LYMAILLE-008`, non retryable).
const SANS_PROFIL_PAR_DEFAUT: &str = "no default profile configured";

/// Étapes 1 à 3 : stores du sujet de l'appelant, définition de l'agent relu, profil et client
/// d'inférence de la session.
struct Resolved {
    stores: LymailleStores,
    definition: AgentDefinition,
    profile: ResolvedProfile,
    api_key: Option<Zeroizing<String>>,
    client: Arc<dyn DynInference>,
}

/// Enveloppe à trois arguments de [`resolve_inference_cle`] — **test seulement** : le chemin de
/// production passe par [`resolve_inference_cle`] (l'origine porte la tolérance), les tests
/// d'`./assemble.rs` appellent la forme sans tolérance.
#[cfg(test)]
async fn resolve_inference(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    agent_id: &str,
) -> Result<Resolved, AssembleError> {
    resolve_inference_cle(deps, caller, agent_id, false).await
}

/// Stores liés au sujet de l'appelant (routage `owner_id` de `../store/toolset.rs` — un contexte,
/// un toolset ou une ligne d'autrui est introuvable par construction), définition relue, puis
/// profil et provider ; la référence d'auth n'est résolue qu'ici, à la construction du client
/// (`DEC-16`). Étape 3 (`DEC-32`) : la définition ne porte plus de modules — aucun `check_grants`
/// ici, le droit se contrôle sur les dépendances des toolsets à l'étape 4 bis de
/// `assemble_with`. `tolere_cle` vrai ⇒ une référence de clé que le résolveur refuse rend
/// `api_key` **absente** au lieu d'échouer l'assemblage (chemin externe, `./external.sdd`) ;
/// faux ⇒ l'erreur remonte taguée `ProviderUnavailable`, comme avant.
async fn resolve_inference_cle(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    agent_id: &str,
    tolere_cle: bool,
) -> Result<Resolved, AssembleError> {
    let stores = match &deps.host {
        Some(host) => {
            LymailleStores::new(deps.db.clone(), caller.subject.clone()).with_host(Arc::clone(host))
        }
        None => LymailleStores::new(deps.db.clone(), caller.subject.clone()),
    };
    // Étapes 1 à 3 : la définition de l'agent est `agent_unavailable` ; le profil (absent, sans
    // défaut, inconnu) est `profile_missing` ; le provider, le secret et le client d'inférence
    // sont `provider_unavailable` (issue #124 — l'étape est taguée au site, jamais déduite).
    let definition: AgentDefinition = stores
        .agents()
        .get_agent(agent_id)
        .await
        .map_err(|error| au_pas(AssembleStep::AgentUnavailable, from_agents(error)))?
        .ok_or_else(|| {
            au_pas(
                AssembleStep::AgentUnavailable,
                LymailleError::NotFound(format!("unknown agent: {agent_id}")),
            )
        })?;
    // Été 2 (amendement du 2026-11-13, issue #75, ./assemble.sdd) : un agent dont la définition
    // ne désigne pas de profil (`profile()` = `None`, définition sans `with_profile` — la colonne
    // dérivée `profile` est alors la chaîne vide, ./../definitions/agent.rs) suit le profil par
    // défaut de l'hôte : `LymailleHost::default_profile()`, relu à **chaque** ouverture, jamais
    // mis en cache. Hôte absent, `Ok(None)` ou `Err(HostError)` (erreur sans contenu, dont rien
    // ne traverse) rendent la même `Config` nommant la cause (`MRD-LYMAILLE-008`, non
    // retryable). Un agent à profil explicite ne consulte pas l'hôte ; un nom désigné qui
    // n'existe pas reste l'erreur de profil inconnu inchangée (via `resolve_profile`).
    let profil: String = match definition.profile() {
        Some(nom) => nom.to_owned(),
        None => match deps.host.as_ref() {
            Some(hote) => hote
                .default_profile()
                .await
                .map_err(|_| {
                    au_pas(
                        AssembleStep::ProfileMissing,
                        LymailleError::Config(SANS_PROFIL_PAR_DEFAUT.to_owned()),
                    )
                })?
                .ok_or_else(|| {
                    au_pas(
                        AssembleStep::ProfileMissing,
                        LymailleError::Config(SANS_PROFIL_PAR_DEFAUT.to_owned()),
                    )
                })?,
            None => {
                return Err(au_pas(
                    AssembleStep::ProfileMissing,
                    LymailleError::Config(SANS_PROFIL_PAR_DEFAUT.to_owned()),
                ));
            }
        },
    };
    let profile = stores
        .profiles()
        .resolve_profile(&profil, None)
        .await
        .map_err(|error| {
            let source = from_agents(error);
            // Issue #124 : une panne du store des profils n'est ni un profil « absent », ni
            // « inconnu », ni « sans défaut » — elle nomme `internal` ; seule la résolution
            // sémantique (profil absent, inconnu ou sans taille résolvable) nomme
            // `profile_missing` (`./manager.sdd`, amendement du 2026-12-13).
            let pas = if matches!(source, LymailleError::Store(_)) {
                AssembleStep::Internal
            } else {
                AssembleStep::ProfileMissing
            };
            au_pas(pas, source)
        })?;
    let provider: Provider = stores
        .providers()
        .get_provider(profile.provider())
        .await
        .map_err(|error| au_pas(AssembleStep::ProviderUnavailable, from_agents(error)))?
        .ok_or_else(|| {
            au_pas(
                AssembleStep::ProviderUnavailable,
                LymailleError::Config("inference provider is unknown".to_string()),
            )
        })?;
    // La référence d'auth du provider est résolue **sous le sujet de l'appelant**
    // (`resolve_for`, tâche 2026-12-24, `../secret.sdd`) : une clé par utilisateur est rendue
    // pour le propriétaire de la session, jamais pour un sujet absent. Origine externe
    // (`./external.sdd`) : une référence refusée n'interrompt pas l'assemblage — `api_key`
    // absente, masquage sur le jeton seul ; trace à message fixe, jamais le contenu.
    let api_key: Option<Zeroizing<String>> = match provider.auth() {
        Some(reference) => match deps.secrets.resolve_for(reference, &caller.subject).await {
            Ok(key) => Some(key),
            Err(_) if tolere_cle => {
                tracing::warn!("lymaille assemble: provider key unresolved on the external path");
                None
            }
            Err(error) => {
                return Err(au_pas(AssembleStep::ProviderUnavailable, error));
            }
        },
        None => None,
    };
    let client = deps.inference.make(
        provider.address().to_owned(),
        api_key.as_deref().map(ToString::to_string),
    );
    Ok(Resolved {
        stores,
        definition,
        profile,
        api_key,
        client,
    })
}

/// Le `Redactor` de la session du chemin externe (`./external.sdd`, consommé par
/// `SessionManager::external_record`) : la clé du provider du profil de l'agent `agent_id`,
/// résolue sous le sujet de l'appelant par la chaîne definition → profil → provider →
/// `resolve_for` de [`resolve_inference_cle`] (étapes 1 à 3), posée sur le `Redactor` — pas de
/// jeton sur ce chemin. Une référence de clé refusée n'interrompt pas (`tolere_cle` vrai) :
/// `api_key` absente, masquage sur rien. Le client d'inférence construit par
/// [`resolve_inference_cle`] est jeté : seule la clé sert ici.
///
/// # Errors
///
/// Les erreurs de la chaîne definition → profil → provider ([`AssembleStep::AgentUnavailable`],
/// [`AssembleStep::ProfileMissing`], [`AssembleStep::ProviderUnavailable`]) — jamais la clé
/// refusée.
pub(crate) async fn redactor_externe(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    agent_id: &str,
) -> Result<::lymaille::Redactor, LymailleError> {
    let resolved = resolve_inference_cle(deps, caller, agent_id, true)
        .await
        .map_err(|error| error.source)?;
    Ok(configured_redactor(resolved.api_key.as_ref(), None))
}

/// Étape 4 : le périmètre de la session — toolsets actifs (sélection du contexte), contexte
/// persisté, rôles exigés, et les noms de restriction hors contexte (`Selection::ignored()`).
struct Scope {
    context_name: String,
    /// Contexte **stocké** brut (avant complétion par l'hôte, issue #116) — `None` sans contexte
    /// lié. Porté par la délégation : un run délégué reçoit le contexte stocké et le complète
    /// lui-même pour son sujet (`../../workflow/subagent_step.sdd`).
    #[cfg_attr(not(feature = "workflow"), allow(dead_code))]
    // ../../workflow/subagent_step.sdd, issue #116 : lu par `delegation_du_tour` et `declare_subagents` sous `workflow` seulement ; sans `workflow`, aucun consommateur.
    stored: Option<ToolsetContext>,
    /// Noms ajoutés par l'hôte (issue #116, DSD `DEC-36`) et **réellement trouvés** — leur
    /// toolset est monté. `declare_subagents` complète le contexte stocké avec ceux-ci pour le
    /// contrôle de compatibilité de la délégation ; un nom ajouté introuvable n'y est jamais
    /// ajouté (il ferait échouer `delegable_subagents`).
    #[cfg_attr(not(feature = "workflow"), allow(dead_code))]
    // Issue #116 (DSD `DEC-36`) : lu par `declare_subagents` sous `workflow` seulement ; sans `workflow`, aucun consommateur.
    host_added: Vec<String>,
    context: Option<ToolsetContext>,
    bindings: BTreeMap<String, String>,
    toolsets: Vec<Toolset>,
    required: BTreeSet<String>,
    optional: BTreeSet<String>,
    ignored: Vec<String>,
}

/// Contexte de secours d'une session sans contexte lié : une liste vide, aucun toolset
/// (`select_toolsets` y rend `names` vide ; pour un sous-agent restreint, ses noms sont `ignored`).
fn empty_context() -> Result<ToolsetContext, LymailleError> {
    ToolsetContext::new("empty".to_owned(), ::lymaille::ContextLevel::Session).map_err(from_toolsets)
}

/// Message fixe d'une panne de l'hôte sur `context_toolsets` (issue #116) : [`HostError`] ne porte
/// aucun contenu, la crate rend sa propre phrase — jamais le nom du contexte ni l'appelant.
const HOST_TOOLSETS_FAILED: &str = "host context toolsets failed";

/// Message fixe d'une panne de l'hôte sur `session_instructions` (0.14.0, `./assemble.sdd`) :
/// [`HostError`](crate::lymaille::host::HostError) ne porte aucun contenu, la crate rend sa propre
/// phrase — jamais le sujet, le contexte ni un texte venu de l'hôte. Comme
/// [`HOST_TOOLSETS_FAILED`], elle fait échouer le tour.
const HOST_INSTRUCTIONS_FAILED: &str = "host session instructions failed";

/// Message fixe d'une panne de l'hôte sur la délégation (amendement 0.11.0, `./assemble.sdd`) :
/// [`HostError`] ne porte aucun contenu, la crate rend sa propre phrase — jamais le nom du
/// contexte, l'appelant, une cible ni un texte venu de l'hôte. Une telle panne fait échouer le
/// tour, comme [`HOST_TOOLSETS_FAILED`].
#[cfg(feature = "workflow")]
const HOST_DELEGATION_FAILED: &str = "host delegation failed";

/// Ajout d'une toolset par l'hôte à un contexte **stocké** selon l'appelant (issue #116, DSD
/// `DEC-36`). Rend le contexte complété, les noms **réellement ajoutés** (pas un doublon de la
/// liste du contexte) et les noms **refusés** par `with_toolset` (vides/blank — défense en
/// profondeur, jamais abandonnés en silence) ; le consommateur applique sa politique « ajouté
/// introuvable » et « refusé » à ces noms. Garde : seuls les contextes stockés (`classify` →
/// `Catalog` ou `Private`) reçoivent des ajouts — un contexte hôte (`H_…`) est déjà fourni par
/// `resolve_context`. Sans hôte, aucun nom ajouté. **Une panne de l'hôte échoue** (`Store` à message
/// fixe) — comme celle de `resolve_context`, jamais un échec ouvert (issue #116).
///
/// # Errors
///
/// [`LymailleError::Store`] (code `MRD-LYMAILLE-009`, message fixe [`HOST_TOOLSETS_FAILED`]) sur une
/// panne de l'hôte.
pub(crate) async fn complete_context_toolsets(
    context: ToolsetContext,
    context_name: &str,
    caller: &CallerPrincipal,
    host: Option<&SharedHost>,
) -> Result<(ToolsetContext, Vec<String>, Vec<String>), LymailleError> {
    let Ok(kind) = classify(context_name) else {
        return Ok((context, Vec::new(), Vec::new()));
    };
    if !matches!(kind, IdKind::Catalog | IdKind::Private) {
        return Ok((context, Vec::new(), Vec::new()));
    }
    let Some(host) = host else {
        return Ok((context, Vec::new(), Vec::new()));
    };
    let rendered = host
        .context_toolsets(context_name, caller)
        .await
        .map_err(|_panne| LymailleError::Store(HOST_TOOLSETS_FAILED.to_owned()))?;
    let mut added: Vec<String> = Vec::new();
    let mut refused: Vec<String> = Vec::new();
    let mut context = context;
    for name in rendered {
        if context.toolset_names().contains(&name) {
            continue;
        }
        match context.clone().with_toolset(name.clone()) {
            Ok(next) => {
                context = next;
                added.push(name);
            }
            Err(_refus) => refused.push(name),
        }
    }
    Ok((context, added, refused))
}

/// Toolsets **actifs** de la session (`DEC-32`) : la liste du contexte lié à la session
/// (immuable, porté par l'état persisté — `DEC-28`) — privé de l'appelant ou `G_…` du catalogue,
/// `H_…` par `resolve_context` de l'hôte, `SeaContextStore` ne lit jamais la ligne privée d'un
/// autre (règle 3 de `../store/mod.rs`) — complétée par les ajouts de l'hôte pour l'appelant
/// (issue #116, DSD `DEC-36`, avant la restriction) — restreinte pour un sous-agent par
/// `select_toolsets` (`lymaille` 0.4.0) : la restriction n'étend jamais la liste, ses noms hors
/// liste sont reportés en `ignored`, comme un nom ajouté par l'hôte et introuvable en base. Puis
/// les rôles exigés par les toolsets et aplatis de leurs types (`DEC-28`).
///
/// Rend l'erreur interne de l'assemblage (`AssembleError`) : chaque site d'échec tague son étape
/// (issue #124, `./assemble.sdd`, amendement du 2026-12-13) — un échec de chargement du store de
/// sessions est `internal` (il n'a rien à voir avec les toolsets), tout le reste de la résolution
/// du périmètre est `toolset_failed`. L'étape est taguée au site, jamais déduite d'un texte.
async fn resolve_scope(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    stores: &LymailleStores,
    definition: &AgentDefinition,
    session: &SessionId,
) -> Result<Scope, AssembleError> {
    let state = stores
        .sessions()
        .load(session)
        .await
        .map_err(|error| au_pas(AssembleStep::Internal, from_session(error)))?;
    let context_name = state.map_or_else(String::new, |state| state.toolset_context().to_owned());
    let mut added: Vec<String> = Vec::new();
    let mut refused: Vec<String> = Vec::new();
    let mut contexte_stocks: Option<ToolsetContext> = None;
    let context: Option<ToolsetContext> = if context_name.is_empty() {
        None
    } else {
        match stores
            .contexts()
            .get_context(&context_name)
            .await
            .map_err(|error| au_pas(AssembleStep::ToolsetFailed, from_toolsets(error)))?
        {
            Some(context) => {
                contexte_stocks = Some(context.clone());
                let (completed, names_added, names_refused) =
                    complete_context_toolsets(context, &context_name, caller, deps.host.as_ref())
                        .await
                        .map_err(|error| au_pas(AssembleStep::ToolsetFailed, error))?;
                added = names_added;
                refused = names_refused;
                Some(completed)
            }
            None => None,
        }
    };
    let selection = if let Some(context) = &context {
        ::lymaille::select_toolsets(context, definition)
    } else {
        let vide = empty_context().map_err(|error| au_pas(AssembleStep::ToolsetFailed, error))?;
        ::lymaille::select_toolsets(&vide, definition)
    };
    let mut toolsets: Vec<Toolset> = Vec::new();
    let mut host_added: Vec<String> = Vec::new();
    let mut ignored: Vec<String> = selection.ignored().to_vec();
    // Défense en profondeur (issue #116) : un nom refusé par l'hôte (vide/blank) est signalé comme
    // un nom ajouté introuvable, jamais abandonné en silence.
    ignored.extend(refused);
    for name in selection.names() {
        match stores
            .toolsets()
            .get_active(name)
            .await
            .map_err(|error| au_pas(AssembleStep::ToolsetFailed, from_toolsets(error)))?
        {
            Some(toolset) => {
                toolsets.push(toolset);
                if added.contains(name) {
                    // Nom ajouté par l'hôte et réellement trouvé (issue #116, DSD `DEC-36`) : son
                    // toolset est monté — `declare_subagents` complétera le contexte stocké avec.
                    host_added.push(name.clone());
                }
            }
            None if added.contains(name) => {
                // Un nom ajouté par l'hôte et introuvable en base est ignoré et rejoint les noms
                // `ignored` (avis), sans faire échouer l'assemblage (issue #116, DSD `DEC-36`).
                ignored.push(name.clone());
            }
            None => {
                return Err(au_pas(
                    AssembleStep::ToolsetFailed,
                    LymailleError::NotFound(format!("unknown toolset: {name}")),
                ));
            }
        }
    }
    let bindings: BTreeMap<String, String> =
        context.as_ref().map_or_else(BTreeMap::new, toolset_context_roles);
    let (required, optional) = role_requirements(&toolsets, stores)
        .await
        .map_err(|error| au_pas(AssembleStep::ToolsetFailed, error))?;
    Ok(Scope {
        context_name,
        stored: contexte_stocks,
        host_added,
        context,
        bindings,
        toolsets,
        required,
        optional,
        ignored,
    })
}

/// Constante appariée à `../mcp_access.rs` (privée là-bas) : la phrase fixe du refus d'un rôle
/// `forward` sans jeton interactif (`build_auth`) — seul cas où un tour automatique retire un
/// rôle au lieu d'échouer (`Must` (g)).
const FORWARD_NEEDS_SESSION: &str = "forward auth needs an interactive session";

/// Constante appariée à `../mcp_access.rs` (privée là-bas) : le texte fixe du refus d'usage d'un
/// serveur MCP (`SERVER_UNAVAILABLE`) — serveur absent et serveur non autorisé le portent tous
/// deux, pas d'oracle d'existence.
const SERVER_UNAVAILABLE: &str = "mcp server unavailable";

/// Avis fixe d'un rôle `forward` retiré en tour automatique (`./assemble.sdd`, `Must` (g)) :
/// jamais le rôle, le serveur, le sujet ni la tâche.
const ROLE_FORWARD_OMIS: &str = "mcp role omitted: forward auth has no token";

/// Trace d'un rôle `forward` retiré faute de jeton (`./assemble.sdd`, `Must` (g)) : un message
/// **fixe**, sans champ — jamais le rôle, le serveur, le sujet ni la tâche. Équivalent local de
/// la fonction de ../../`workflow/subagent_step.rs` (privée là-bas et gated par la feature
/// `workflow`). Fonction à part pour que le `Scenario` en prouve le message sans installer de
/// subscriber (`CON-6`).
fn trace_role_dropped() -> &'static str {
    "mcp role dropped: forward auth has no token"
}

/// Trace `warn` du rôle retiré : le message fixe de [`trace_role_dropped`].
fn warn_role_dropped() {
    tracing::warn!("{}", trace_role_dropped());
}

/// L'erreur est exactement l'absence de session interactive pour l'auth `forward`
/// ([`FORWARD_NEEDS_SESSION`]) : seul cas où un tour automatique retire un rôle au lieu
/// d'échouer (`Must` (g), DSD `DEC-5` (e)).
fn is_forward_without_token(error: &LymailleError) -> bool {
    matches!(error, LymailleError::Forbidden(message) if message == FORWARD_NEEDS_SESSION)
}

/// Clients MCP par rôle (étape 5) : la boucle sur les rôles requis puis optionnels, et la
/// **politique** de l'assemblage. Le montage d'un rôle (liaison, auth, connecteur, module,
/// source de notifications sur le même connecteur) est `mcp_mount::mount_role_watched` — le
/// `rhai::Module` brut du rôle est enregistré par l'appelant dans le registre `Capabilities`
/// (jamais présenté tel quel), la source rejoint la pompe du pilote (lot 9, run G-b, `Must` (d)).
/// Un rôle **requis** refusé fait échouer la session ; un rôle optionnel refusé par le serveur
/// (`"mcp server unavailable"`) n'émet qu'un avis, toute autre erreur de montage reste fatale.
/// Seule exception, en tour automatique : un rôle `forward` sans jeton est retiré, requis compris.
/// Une session `Config` n'assemble aucun client MCP.
// Spec `assemble.sdd` (amendement du 2026-12-07 (g)) : l'origine du tour atteint la politique des
// rôles `forward` ; signature par ailleurs fixée par ./mcp_mount.sdd (garde de collision,
// `taken`, amendement 2026-11-07).
#[allow(clippy::too_many_arguments)]
async fn mount_mcp_roles(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    scope: &Scope,
    session: &SessionId,
    resolved: &Resolved,
    token: Option<&Zeroizing<String>>,
    registry_names: &[&str],
    origin: TurnOrigin,
    images: &Arc<TurnImageCollector>,
) -> Result<
    (
        Vec<(String, rhai::Module)>,
        Vec<Arc<dyn NotificationSource>>,
        Vec<String>,
    ),
    LymailleError,
> {
    let mut granted: Vec<(String, rhai::Module)> = Vec::new();
    let mut sources: Vec<Arc<dyn NotificationSource>> = Vec::new();
    let mut notices: Vec<String> = Vec::new();
    if kind == SessionKind::Config {
        return Ok((granted, sources, notices));
    }
    let mounts = MountDeps {
        db: &deps.db,
        secrets: &deps.secrets,
        host: deps.host.as_ref(),
        mcp: deps.mcp.as_ref(),
        // 0.14.0 (`../host.sdd`) : chaque `McpRequest` posée à l'hôte porte la session qui
        // assemble — un rôle pourvu en cours de session est utilisable au tour suivant.
        session: session.as_str(),
    };
    let mcp_redactor = Arc::new(configured_redactor(resolved.api_key.as_ref(), token));
    for role in scope.required.iter().chain(scope.optional.iter()) {
        let is_required = scope.required.contains(role);
        let env = McpEnv::new(
            Arc::clone(&mcp_redactor),
            Arc::clone(&deps.hub) as Arc<dyn EventSink>,
            Arc::clone(&deps.clock),
            session.clone(),
            McpRetryPolicy::default(),
        )
        // Tâche 0.13.0 (`./assemble.sdd`) : le collecteur de la session assemblée — les images
        // rendues par un tool de ce rôle sont déposées ici à chaque appel qui se complète.
        .with_image_collector(Arc::clone(images));
        match mount_role_watched(
            &mounts,
            caller,
            &scope.context_name,
            role,
            scope.bindings.get(role).map(String::as_str),
            token,
            registry_names,
            env,
        )
        .await
        {
            // Un nom invalide échoue déjà dans `mcp_module` (erreur `Store`), un nom pris dans la
            // garde `taken` en amont — un nom rendu disponible entre-temps est la même `Config`
            // que la garde (`Capabilities::with_module`).
            Ok(mounted) => {
                granted.push((role.clone(), mounted.module));
                // `None` = le connecteur porte le jeton interactif de l'utilisateur (amendement
                // du 2026-12-07, DSD `DEC-6` amendé, `DEC-8` (d)) : il n'est pas donné à la pompe
                // — le jeton ne survit pas au tour, ses notifications ne sont pas relayées.
                if let Some(source) = mounted.source {
                    sources.push(source);
                }
            }
            Err(LymailleError::Forbidden(message)) if !is_required && message == "mcp server unavailable" => {
                notices.push(format!("role {role} omitted: mcp server unavailable"));
            }
            // Lot 9, run G-c (case G6, `Must` (g)) : en tour automatique, un rôle `forward`
            // sans jeton est retiré **même s'il est requis** — trace et avis sans nom ; un
            // toolset qui en dépend est omis à sa raison fixe (`failures()`), jamais fatal.
            Err(error) if origin.is_automatic() && is_forward_without_token(&error) => {
                warn_role_dropped();
                notices.push(ROLE_FORWARD_OMIS.to_owned());
            }
            Err(error) => return Err(error),
        }
    }
    Ok((granted, sources, notices))
}

/// Les capacités brutes de la session, remplies jusqu'au montage des rôles MCP (`Must` étapes
/// 4 bis à 5, `DEC-32`) :
///
/// - étape 4 bis : `check_grants` sur les **dépendances** de chaque toolset actif, la liste
///   réservée étant celle de l'appel augmentée des noms `AdminOnly` du registre d'hôte et des
///   modules amont réservés (`upstream.reserved_names()`, amendement du 2026-12-06), plus la
///   liste brute `raw_admin_only_modules()` selon le propriétaire du toolset lu par `classify`
///   (amendement du 2026-12-12, issue #118) — un toolset qui dépend d'un module réservé pour un
///   non-admin est un `Forbidden` nommant le module, jamais la source (défense en profondeur :
///   l'enrobage de `../host_module.rs` revalide à chaque appel) ;
/// - étape 5 (première moitié) : le registre brut (`build_capabilities`), puis les modules
///   `delegate`, `todo` et `watch` du pilote (lot 9, run G-b case G3 `Must` (c) et run W case W2
///   `Must` (c2)) — leurs noms rejoignent la garde de collision **avant** tout montage MCP ;
/// - étape 4 ter : la garde de collision de `../mcp_mount.rs` reçoit en `registry_names` les noms
///   du registre déjà rempli — un rôle MCP du nom d'un tel module est refusé comme un rôle du nom
///   d'un module de base, avant tout montage (même garde que `../script_runner.rs`) ;
/// - les modules des rôles montés entrent dans le registre (`with_module`), jamais dans la
///   présentation ; leurs sources de notifications (un connecteur par rôle, `FR-10`) sont rendues
///   à l'appelant pour la pompe du pilote (case G4, `Must` (d)).
///
/// Les avis rendus : les noms hors liste de la restriction (`Selection::ignored()`), puis les
/// rôles optionnels omis.
// Spec `assemble.sdd` (tâche migration `lymaille` 0.4.0, DEC-32 ; amendement du 2026-12-07 (g)) :
// les paramètres portent la même séparation d'étapes que `mount_mcp_roles` (garde de
// collision, `taken`) ; l'origine du tour atteint la politique des rôles ; le collecteur d'images
// de la session (tâche 0.13.0) atteint le `McpEnv` de chaque rôle monté.
#[allow(clippy::too_many_arguments)]
async fn gather_capabilities(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    scope: &Scope,
    session: &SessionId,
    resolved: &Resolved,
    token: Option<&Zeroizing<String>>,
    reserved: &[&str],
    origin: TurnOrigin,
    images: &Arc<TurnImageCollector>,
    #[cfg(feature = "workflow")] delegation_modules: Vec<(String, rhai::Module)>,
) -> Result<(Capabilities, Vec<Arc<dyn NotificationSource>>, Vec<String>), AssembleError> {
    let mut base: Vec<&str> = reserved.to_vec();
    base.extend(deps.host_modules.admin_only_names());
    // Amendement du 2026-12-06 (`../upstream.sdd`, DSD `DEC-34`) : les modules amont dont la
    // politique vaut `AdminOnly` rejoignent la liste réservée, comme les noms `AdminOnly` du
    // registre d'hôte.
    base.extend(deps.upstream.reserved_names());
    // Amendement du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste brute des
    // capacités (`raw_admin_only_modules()`) ne rejoint la liste réservée que selon le
    // propriétaire du toolset, lu par `classify(nom)` — un toolset `Private`, ou un nom que
    // `classify` refuse, l'ajoute ; un toolset du catalogue (`G_…`) ou d'hôte ne l'ajoute jamais
    // (l'administrateur ou l'application a choisi ses dépendances ; DEC-35 (3) : `FR-9` borne
    // les dépendances aux droits du propriétaire).
    for toolset in &scope.toolsets {
        let dependencies: Vec<String> = toolset.dependencies().iter().cloned().collect();
        let brut = if matches!(classify(toolset.name()), Ok(IdKind::Catalog | IdKind::Host)) {
            Vec::new()
        } else {
            raw_admin_only_modules()
        };
        let mut reserved_toolset: Vec<&str> = base.clone();
        reserved_toolset.extend(brut.iter().map(String::as_str));
        // Étape 4 bis : le droit sur les dépendances des toolsets est `toolset_failed` (issue
        // #124) — contexte, toolsets, droits et types requis.
        check_grants(caller, &dependencies, &reserved_toolset)
            .map_err(|error| au_pas(AssembleStep::ToolsetFailed, error))?;
    }
    let mut capabilities = build_capabilities(deps, caller, session)?;
    // Lot 9, run G-b (case G3, `Must` (c)) et run W (case W2, `Must` (c2)) : `delegate`, `todo`
    // et `watch` sont dans le registre brut **avant** `assemble(...)` ; leurs noms rejoignent
    // `taken` avant tout montage MCP — un rôle de ce nom est refusé comme tout nom pris.
    #[cfg(feature = "workflow")]
    let delegation_active = !delegation_modules.is_empty();
    #[cfg(feature = "workflow")]
    for (name, module) in delegation_modules {
        let Some(next) = capabilities.with_module(&name, Arc::new(module)) else {
            return Err(au_pas(
                AssembleStep::Internal,
                LymailleError::InvalidDefinition(format!("invalid module name: {name}")),
            ));
        };
        capabilities = next;
    }
    let mut registry_names: Vec<&str> = capabilities.modules().map(|(name, _)| name).collect();
    // Amendement du 2026-12-01 (a) : les noms des modules de Memory sont pris avant tout montage.
    registry_names.extend(MEMORY_MODULE_NAMES);
    // Correctif du 2026-12-10 (`Must` (c2) (i)) : quand la délégation est active, le nom `watch`
    // est pris **même** si le module n'est pas monté (état de délégation persisté refusé,
    // `preserve_state`) — un rôle MCP de ce nom est refusé comme tout nom pris, au lieu de
    // prendre la place du module natif. Sans pilote (`delegation_modules` vide), rien ne change.
    #[cfg(feature = "workflow")]
    if delegation_active && !registry_names.contains(&"watch") {
        registry_names.push("watch");
    }
    // Amendement 0.11.0 (`agent-sessions/delegation#FR-19`) : même motif pour `delegate` — la
    // liste de candidats vide de ce tour ne monte pas le module (`Must` (c) du lot 9 inchangé),
    // mais son nom reste pris dès qu'un pilote existe.
    #[cfg(feature = "workflow")]
    if delegation_active && !registry_names.contains(&"delegate") {
        registry_names.push("delegate");
    }
    let (mcp_modules, sources, mut notices) = mount_mcp_roles(
        deps,
        caller,
        kind,
        scope,
        session,
        resolved,
        token,
        &registry_names,
        origin,
        images,
    )
    .await
    .map_err(|error| au_pas(AssembleStep::McpFailed, error))?;
    for (role, module) in mcp_modules {
        let Some(next) = capabilities.with_module(&role, Arc::new(module)) else {
            return Err(au_pas(
                AssembleStep::McpFailed,
                LymailleError::Config(format!("mcp role name collides with a module: {role}")),
            ));
        };
        capabilities = next;
    }
    notices.extend(
        scope
            .ignored
            .iter()
            .map(|name| format!("restricted toolset not listed by the context: {name}")),
    );
    Ok((capabilities, sources, notices))
}

/// Les capacités brutes de la session (`Must` étape 5, `DEC-32`) : le registre des modules des
/// features compilées (dont `host`, ajouté par `Capabilities::compiled` — noté au rapport), les
/// clients amont fournis par l'application (`../upstream.rs`, `apply` — amendement du 2026-12-06,
/// ordre du contrat : avant `resources` et les modules d'hôte, un module d'hôte du nom d'un module
/// amont échoue fermé au lieu de le remplacer en silence), plus `resources` avec le sujet de la
/// session (lecture et écritures, `../resource_module.rs` — interactive : `scope = None`, pas de
/// journal), plus **tous** les modules d'hôte enregistrés (`mount_host_modules(…, All)` —
/// l'enrobage d'autorité de `../host_module.rs` revalide la politique à chaque appel). Aucune de
/// ces capacités n'est présentée au LLM : `assemble` ne les donne en dépendance qu'aux toolsets
/// qui les déclarent.
fn build_capabilities(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
) -> Result<Capabilities, LymailleError> {
    // Amendement du 2026-12-06 (`../upstream.sdd`, DSD `DEC-34`) : ordre d'enregistrement du
    // contrat — `compiled()`, les clients amont, puis `resources`, puis les modules d'hôte.
    let capabilities = deps.upstream.apply(Capabilities::compiled());
    let resources = resources_module(
        Arc::clone(&deps.readers),
        deps.db.clone(),
        caller.subject.clone(),
        None,
    );
    let mut capabilities = capabilities
        .with_module("resources", Arc::new(resources))
        .ok_or_else(|| LymailleError::InvalidDefinition("invalid module name: resources".to_owned()))?;
    for (name, module) in mount_host_modules(
        &deps.host_modules,
        deps.db.clone(),
        &HostCall::new(caller.subject.as_str()).with_session(deps.hub.host_session(session)),
        HostSelect::All,
    ) {
        let Some(next) = capabilities.with_module(name, Arc::new(module)) else {
            return Err(LymailleError::InvalidDefinition(format!(
                "host module name invalid or taken: {name}"
            )));
        };
        capabilities = next;
    }
    Ok(capabilities)
}

/// Trace d'une panne de résolution de la référence partagée (`./assemble.sdd`, amendement
/// #146) : message **fixe**, sans champ — jamais le contexte, le sujet ni la cause.
fn trace_shared_reference_failed() -> &'static str {
    "shared memory reference resolution failed"
}

/// Référence du niveau partagé de la session (`./assemble.sdd`, amendement #146) : `deps.host`
/// présent → `LymailleHost::shared_memory_reference(nom du contexte lié, caller)` ; hôte absent
/// → `None`. Une panne de l'hôte **ne fait pas échouer l'ouverture** : trace `warn` à message
/// fixe, niveau partagé non monté (`None`). La valeur rendue est passée telle quelle à
/// `MemoryEnv::shared_reference` — une référence vide ou blanche y vaut `None` (../natives.sdd).
async fn shared_reference_for(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    scope: &Scope,
) -> Option<String> {
    let host = deps.host.as_ref()?;
    match host.shared_memory_reference(&scope.context_name, caller).await {
        Ok(reference) => reference,
        Err(_panne) => {
            tracing::warn!("{}", trace_shared_reference_failed());
            None
        }
    }
}

/// Moteur de la session (fin d'étape 5, `DEC-32`) : seul `assemble(toolsets actifs, capacités
/// brutes, contexte résolu, limites)` produit la `Presentation` — un toolset en échec d'assemblage
/// est omis et signalé en avis, jamais fatal. Pour une session `Config`, l'enregistrement des
/// modules de configuration sur nos stores, en lecture seule pour l'hôte, sans aucun client MCP
/// monté dessus (`agent-sessions#BR-8`).
// Spec `assemble.sdd` (`Must` (c2) (iii), amendement du 2026-12-09, lot 9 run W3 ; amendement
// #146) : le pilote de la session et la référence du niveau partagé rejoignent les paramètres —
// le doublon de la source `workspace` et la construction de `MemoryEnv` ; la tâche du 2026-12-24
// (`assemble.sdd`) y ajoute l'emplacement d'inspection partagé — sous `workflow`, dix paramètres —
// la même allowance que `assemble_session` et `assemble_with`.
#[allow(clippy::too_many_arguments)]
fn build_engine(
    deps: &AssembleDeps,
    resolved: &Resolved,
    kind: SessionKind,
    session: &SessionId,
    scope: &Scope,
    capabilities: &Capabilities,
    token: Option<&Zeroizing<String>>,
    shared_reference: Option<&str>,
    inspection_slot: &Arc<InspectionSlot>,
    #[cfg(feature = "workflow")] delegation: Option<&SessionDelegation>,
) -> Result<(Arc<ScratchpadEngine>, Vec<String>, SessionSkills), AssembleError> {
    let limits = ScratchpadLimits::new();
    // Le contexte résolu est `toolset_failed` (issue #124) ; le reste de l'étape 5 (mémoire,
    // construction du moteur) est `internal`.
    let resolved_context =
        resolve_context(scope).map_err(|error| au_pas(AssembleStep::ToolsetFailed, error))?;
    let assembled = assemble(&scope.toolsets, capabilities, &resolved_context, &limits);
    // Amendement du 2026-12-01 (b) : les skills des seuls toolsets présentés, lus avant que la
    // présentation ne parte au moteur.
    let skills = SessionSkills::collect(
        &scope.toolsets,
        assembled.presentation(),
        resolved_context.clone(),
    );
    // Un toolset qui ne se monte pas est omis et signalé (nom et raison fixe, jamais la source),
    // les autres sont présentés — l'assemblage de la session n'échoue pas pour autant.
    let notices: Vec<String> = assembled
        .failures()
        .iter()
        .map(|failure| format!("toolset omitted: {failure}"))
        .collect();
    // Amendement du 2026-12-01 (c) : modules de Memory de la nature de la session, enregistrés
    // par `register_modules` ; la nature est celle de la session, `Sub` pour tout autre cas.
    // Amendement du 2026-12-09 (`Must` (c2) (iii), lot 9 run W3) : avec un pilote, le sink des
    // modules de Memory est le doublon de la source `workspace` (hub miryad d'abord, puis le
    // concentrateur du pilote) ; sans pilote, celui d'avant.
    #[cfg(feature = "workflow")]
    let sink: Arc<dyn EventSink> = match delegation {
        Some(entry) => Arc::new(WorkspaceSink {
            hub: Arc::clone(&deps.hub) as Arc<dyn EventSink>,
            concentrator: entry.driver.hub(),
        }),
        None => Arc::clone(&deps.hub) as Arc<dyn EventSink>,
    };
    #[cfg(not(feature = "workflow"))]
    let sink: Arc<dyn EventSink> = Arc::clone(&deps.hub) as Arc<dyn EventSink>;
    let memory_env = MemoryEnv {
        stores: &resolved.stores,
        session,
        sink: &sink,
        clock: &deps.clock,
        // Amendement #146 : la référence du niveau partagé résolue par l'hôte avant la
        // construction du moteur ; une référence vide ou blanche y vaut niveau non monté.
        shared_reference,
        #[cfg(feature = "embedding")]
        embedding: deps.embedding.as_ref(),
    };
    let memory = memory_modules(nature_de_memoire(kind), &memory_env)?;
    let mut builder = register_modules(
        ScratchpadEngine::builder(limits, assembled.into_presentation()),
        memory,
    );
    // Amendement du 2026-12-01 (c) : `session_context()` rend le contexte résolu, masqué par le
    // redactor de la session (secrets du provider et du jeton).
    builder = builder.with_registration(session_context_registration(
        resolved_context,
        Arc::new(configured_redactor(resolved.api_key.as_ref(), token)),
    ));
    if kind == SessionKind::Config {
        // Tâche du 2026-12-24 (`assemble.sdd`) : l'emplacement d'inspection est celui créé par
        // `assemble_with` et partagé avec l'outil `rhai_prod_inspect` — un clone de l'`Arc`, pas un
        // slot neuf, pour que la cible ouverte par les modules soit celle que l'outil lit.
        let slot = Arc::clone(inspection_slot);
        let registration = config_registration(
            ConfigStores::new(
                resolved.stores.agents(),
                resolved.stores.toolsets(),
                resolved.stores.context_types(),
                resolved.stores.contexts(),
            ),
            resolved.stores.session_index(),
            resolved.stores.sessions(),
            slot,
            ConfigEnv::new(
                configured_redactor(resolved.api_key.as_ref(), token),
                Arc::clone(&deps.hub) as Arc<dyn EventSink>,
                Arc::clone(&deps.clock),
                session.clone(),
            ),
        );
        builder = builder.with_registration(registration);
    }
    Ok((
        Arc::new(
            builder
                .build()
                .map_err(|error| LymailleError::InvalidDefinition(format!("engine build failed: {error}")))?,
        ),
        notices,
        skills,
    ))
}

/// L'hôte d'inspection d'une session `Config` (tâche du 2026-12-24, `assemble.sdd`) : il décrit
/// les rôles MCP par **listage seul** — aucun tool de serveur n'est appelé, et ses erreurs ne portent
/// ni secret ni URL. Il porte l'emplacement d'inspection et les stores des contextes : les liaisons,
/// le nom de contexte passé à `resolve_role`/`forward_token` et la résolution de serveur sont ceux de
/// la **cible** ouverte dans l'emplacement — jamais ceux de la session `Config` ; les droits restent
/// ceux du sujet. Un rôle que la cible ne lie pas n'a pas de descripteur (le trait `InspectionHost`
/// l'autorise) ; un rôle que la cible lie mais dont la résolution échoue est signalé, jamais omis. La
/// duplication de la logique de connecteur de `../mcp_mount.rs` (privée là-bas, hors périmètre de
/// cette spec) est assumée : mêmes règles, mêmes erreurs, sans jeton interactif.
struct InspectionHostSession {
    db: DatabaseConnection,
    caller: CallerPrincipal,
    host: Option<SharedHost>,
    secrets: Arc<dyn SecretResolver>,
    mcp: Arc<dyn McpConnectorFactory>,
    slot: Arc<InspectionSlot>,
    contexts: SeaContextStore,
    /// Identifiant de la session `Config` qui inspecte (0.14.0, `../host.sdd`) : il identifie
    /// chaque `McpRequest` posée à l'hôte pour la cible, jamais une trace.
    session: String,
}

impl InspectionHostSession {
    /// Descripteur du rôle MCP `role` du contexte `context` (celui de la cible), lié au serveur
    /// `server`, par **listage seul** : résolution de la liaison (`resolve_role`, hôte d'abord —
    /// aucune décision de droit dupliquée), connecteur éphémère, puis liste des tools du serveur
    /// (`mcp_shell_descriptor`). Aucune décision de droit n'est dupliquée : tout passe par
    /// `../mcp_access.rs`.
    async fn descripteur_de_role(
        &self,
        context: &str,
        role: &str,
        server: &str,
    ) -> Result<ModuleDescriptor, LymailleError> {
        let binding = resolve_role(
            self.host.as_deref(),
            &self.db,
            &self.caller,
            &self.session,
            context,
            role,
            Some(server),
        )
        .await?;
        let connector = self.connecteur_de_role(context, role, binding).await?;
        let lister = DynConnector(connector);
        mcp_shell_descriptor(role, &lister)
            .await
            .map_err(|error| LymailleError::Store(error.to_string()))
    }

    /// Connecteur **éphémère** d'inspection du rôle `role` du contexte `context` (celui de la
    /// cible) : la logique de `connector_for` de `../mcp_mount.rs`, sans jeton interactif —
    /// l'inspection liste, elle ne détient pas la session de l'utilisateur. Un `forward` s'appuie
    /// sur le jeton de l'hôte (`forward_token`), un `static` sur son secret, un `none` sur aucune
    /// auth.
    async fn connecteur_de_role(
        &self,
        context: &str,
        role: &str,
        binding: RoleBinding,
    ) -> Result<Arc<dyn DynMcpConnector>, LymailleError> {
        match binding {
            RoleBinding::Host(grant) => {
                let host = self
                    .host
                    .as_ref()
                    .ok_or_else(|| LymailleError::Config("host binding without a host".to_string()))?;
                // Le jeton du `Grant` n'est pas lu ici : l'auth le redemande à chaque appel.
                let auth: Arc<dyn DynMcpAuth> = Arc::new(SeaHostMcpAuth::new(
                    Arc::clone(host),
                    Identity::new(self.db.clone()),
                    self.caller.subject.clone(),
                    self.session.clone(),
                    context.to_owned(),
                    role.to_owned(),
                ));
                Ok(self.mcp.make(
                    &grant.url,
                    DEFAULT_REQUEST_TIMEOUT,
                    DEFAULT_CONNECT_TIMEOUT,
                    Some(auth),
                ))
            }
            RoleBinding::Table(model) => {
                let forward = auth_mode(&model.auth_mode) == McpAuthMode::Forward;
                // Pas de jeton interactif pour l'inspection : un `forward` rely sur le jeton de
                // l'hôte, les autres modes ne consultent aucun fournisseur.
                let token = if forward {
                    forward_token(
                        self.host.as_deref(),
                        &self.caller,
                        &self.session,
                        context,
                        role,
                        None,
                    )
                    .await
                } else {
                    None
                };
                let auth = build_auth(&model, Arc::clone(&self.secrets), &self.caller.subject, token)?
                    .map(|sea_auth| Arc::new(sea_auth) as Arc<dyn DynMcpAuth>);
                Ok(self.mcp.make(
                    &model.url,
                    timeout(model.request_timeout_secs),
                    timeout(model.connect_timeout_secs),
                    auth,
                ))
            }
        }
    }

    /// Descripteur du serveur MCP `server` ouvert comme cible d'inspection **sans contexte**
    /// (tâche 0.12.0, `assemble.sdd`) : droit et serveur par le même chemin que les rôles —
    /// `server_for` (absent et non autorisé rendent le même texte fixe, pas d'oracle) — puis le
    /// connecteur éphémère de `connecteur_de_role`, sans jeton interactif, et le listage seul de
    /// `mcp_shell_descriptor("mcp", …)`. Aucun tool n'est appelé ; les erreurs rendues par cette
    /// méthode portent soit le texte fixe d'un refus d'usage (`../mcp_access.rs`), soit la phrase
    /// fixe `server_indescriptible`, jamais l'URL, un secret ni la source.
    ///
    /// Aucun contexte ne lie le serveur : le contexte de la requête `forward` est vide et le nom
    /// du serveur passe pour le rôle — c'est le seul identifiant dont dispose l'hôte pour
    /// fournir le jeton `forward` de l'appelant.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] : serveur absent, non autorisé, ou `forward` sans jeton —
    /// les textes fixes de `../mcp_access.sdd`. [`LymailleError::Store`] : panne de base ou
    /// listage en échec.
    async fn descripteur_de_serveur(&self, server: &str) -> Result<ModuleDescriptor, LymailleError> {
        // Droit et serveur par le même chemin que les rôles : `server_for` tranche l'usage et
        // rend la ligne de la table — absent et non autorisé portent le même texte fixe
        // (`SERVER_UNAVAILABLE`), sans aucune connexion.
        let modele = server_for(&self.db, &self.caller, server).await?;
        // Connecteur éphémère par le même chemin que les rôles (`connecteur_de_role`), sans jeton
        // interactif : un `forward` s'appuie sur le jeton de l'hôte (`forward_token`), un
        // `static` sur son secret, un `none` sur aucune auth.
        let connecteur = self
            .connecteur_de_role("", server, RoleBinding::Table(modele))
            .await?;
        // Listage seul : la coquille porte les noms réels, signatures et documentation des
        // tools (`mcp_shell_descriptor`), le module étant nommé `mcp` quel que soit le serveur.
        let lister = DynConnector(connecteur);
        mcp_shell_descriptor("mcp", &lister)
            .await
            .map_err(|error| LymailleError::Store(error.to_string()))
    }
}

impl InspectionHost for InspectionHostSession {
    async fn role_descriptors(&self, roles: &[String]) -> Result<Vec<ModuleDescriptor>, String> {
        // Les liaisons sont celles de la CIBLE ouverte dans l'emplacement — jamais celles de la
        // session `Config` (tâche du 2026-12-24, `assemble.sdd`) : le nom de contexte, la liaison
        // et la résolution de serveur passent tous par la cible ; les droits restent ceux du sujet.
        let Some(InspectionTargetRef::Definition { context, .. }) = self.slot.get() else {
            // Aucune cible de définition ouverte : le trait n'impose aucun descripteur.
            return Ok(Vec::new());
        };
        let bindings = match self.contexts.get_context(&context).await {
            Ok(Some(cible)) => toolset_context_roles(&cible),
            // La cible n'existe plus : plus aucune liaison, donc aucun descripteur (le trait
            // l'autorise). Défense — `definition_pad` relit la cible avant cet appel.
            Ok(None) => BTreeMap::new(),
            Err(_erreur) => {
                // La cible ne se relit pas : aucun rôle ne peut être listé — refus fermé sur une
                // phrase fixe, jamais la source de l'erreur. Défense — même relecture amont.
                tracing::warn!("mcp role inspection target unreadable");
                return Err(ROLES_INDESCRIVIBLES.to_owned());
            }
        };
        let mut described = Vec::new();
        for role in roles {
            // Un rôle que la cible ne lie pas n'est pas un rôle MCP de cette cible : pas de
            // descripteur (le trait l'autorise), jamais une erreur.
            let Some(server) = bindings.get(role.as_str()) else {
                continue;
            };
            match self.descripteur_de_role(&context, role, server).await {
                Ok(descriptor) => described.push(descriptor),
                Err(_erreur) => {
                    // Panne ou refus : phrase fixe nommant le rôle, jamais l'URL, un secret ou
                    // la source de l'erreur.
                    tracing::warn!("mcp role inspection failed");
                    return Err(role_indescriptible(role));
                }
            }
        }
        Ok(described)
    }

    /// Descripteur du serveur MCP `server` ouvert comme cible d'inspection **sans contexte**
    /// (tâche 0.12.0, `assemble.sdd`) : droit et connecteur par le même chemin que les rôles
    /// (`server_for` de `../mcp_access.rs`, `connecteur_de_role`), puis listage seul de
    /// `mcp_shell_descriptor("mcp", …)`. Aucun tool n'est appelé ; un refus d'usage rend le texte
    /// fixe de `../mcp_access.rs` (pas d'oracle d'existence), un listage en échec la phrase fixe
    /// `server_indescriptible` — jamais l'URL, un secret ni la source de l'erreur.
    async fn server_descriptors(&self, server: &str) -> Result<ModuleDescriptor, String> {
        match self.descripteur_de_serveur(server).await {
            Ok(descriptor) => Ok(descriptor),
            Err(erreur) => {
                // Refus d'usage : le texte étendu de `texte_refus_usage` (tâche 0.13.0 — il
                // commence par le texte fixe de `../mcp_access.sdd`, nomme le serveur, jamais un
                // secret) ; un autre `Forbidden` garde son texte fixe ; toute autre erreur ferme
                // sur la phrase fixe qui nomme le serveur, jamais la source.
                tracing::warn!("mcp server inspection failed");
                Err(texte_refus_serveur(erreur, server))
            }
        }
    }
}

/// Phrase fixe d'une inspection MCP dont la cible ne se relit pas (défense — voir
/// `role_descriptors`) : aucun rôle n'est nommé, jamais la source de l'erreur.
const ROLES_INDESCRIVIBLES: &str = "mcp roles cannot be described";

/// Texte fixe d'un rôle MCP indescriptible (tâche du 2026-12-24, `assemble.sdd`) : il nomme le rôle,
/// jamais une URL, un secret ni l'erreur de l'hôte.
#[must_use]
fn role_indescriptible(role: &str) -> String {
    format!("mcp role cannot be described: {role}")
}

/// Texte fixe d'un serveur MCP indescriptible (tâche 0.12.0, `assemble.sdd`) : il nomme le
/// serveur, jamais une URL, un secret ni la source de l'erreur.
#[must_use]
fn server_indescriptible(server: &str) -> String {
    format!("mcp server cannot be described: {server}")
}

/// Texte d'un refus d'inspection de serveur MCP (tâches 0.12.0 et 0.13.0, `assemble.sdd`) : un
/// refus d'usage (`SERVER_UNAVAILABLE` de `../mcp_access.rs`, serveur absent ou non autorisé)
/// porte le texte étendu [`texte_refus_usage`] — il commence par le texte fixe, nomme le serveur
/// demandé et dit que la cible reste dessus ; un autre `Forbidden` (`forward auth needs an
/// interactive session`) garde son texte fixe ; toute autre erreur (panne de base, listage en
/// échec) ferme sur la phrase fixe qui nomme le serveur, jamais la source.
#[must_use]
fn texte_refus_serveur(erreur: LymailleError, server: &str) -> String {
    match erreur {
        LymailleError::Forbidden(message) if message == SERVER_UNAVAILABLE => texte_refus_usage(server),
        LymailleError::Forbidden(message) => message,
        _ => server_indescriptible(server),
    }
}

/// Texte fixe d'un refus d'usage à l'inspection d'un serveur MCP (tâche 0.13.0, `assemble.sdd`,
/// Scenario « un serveur refusé à l'inspection le dit ») : il commence par le texte fixe de
/// `../mcp_access.rs`, nomme le serveur demandé et dit à la cible de rester dessus — en ouvrir
/// une autre, ne pas réessayer, le signaler à l'utilisateur. Même texte pour un serveur absent :
/// le nom est celui que l'appelant a demandé, rien d'autre ne fuit (pas d'oracle d'existence).
#[must_use]
fn texte_refus_usage(server: &str) -> String {
    format!(
        "mcp server unavailable: {server} - stay on this target: do not open another server, do not retry, report it to the user"
    )
}

/// L'outil d'inspection `rhai_prod_inspect` d'une session `Config` (tâche du 2026-12-24,
/// `assemble.sdd`) : `InspectTool` sur les **mêmes** stores et le **même** `InspectionSlot` que les
/// modules de configuration. Le moteur de base ne donne que les limites (le moteur de session est
/// retenu par l'`Arc` rendu par `build_engine`, non cloneable) ; les capacités brutes sont lues une
/// fois en coquilles et jamais exécutées. L'`InspectionHost` porte l'emplacement et les stores des
/// contextes : il décrit les rôles MCP de la **cible** ouverte, par listage seul.
fn outil_inspection_de_session(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    resolved: &Resolved,
    token: Option<&Zeroizing<String>>,
    capabilities: Capabilities,
    inspection_slot: &Arc<InspectionSlot>,
    session: &SessionId,
) -> Result<Arc<dyn NativeTool>, AssembleError> {
    let base = ScratchpadEngine::builder(ScratchpadLimits::new(), Presentation::new())
        .build()
        .map_err(|error| LymailleError::InvalidDefinition(format!("engine build failed: {error}")))?;
    let env = InspectEnv::new(
        base,
        configured_redactor(resolved.api_key.as_ref(), token),
        Arc::clone(&deps.clock),
        capabilities,
    );
    let host = InspectionHostSession {
        db: deps.db.clone(),
        caller: caller.clone(),
        host: deps.host.clone(),
        secrets: Arc::clone(&deps.secrets),
        mcp: Arc::clone(&deps.mcp),
        slot: Arc::clone(inspection_slot),
        contexts: resolved.stores.contexts(),
        session: session.as_str().to_owned(),
    };
    let inspection: Arc<dyn NativeTool> = Arc::new(InspectTool::new(
        ConfigStores::new(
            resolved.stores.agents(),
            resolved.stores.toolsets(),
            resolved.stores.context_types(),
            resolved.stores.contexts(),
        ),
        resolved.stores.sessions(),
        Arc::clone(inspection_slot),
        host,
        env,
    ));
    Ok(inspection)
}

/// Contexte résolu de la portée (le contexte lié, ou le contexte vide sans lien) : paramètres et rôles que le gabarit
/// du prompt et les skills voient.
fn resolve_context(scope: &Scope) -> Result<ResolvedContext, LymailleError> {
    match scope.context.as_ref() {
        Some(context) => context
            .resolve(std::iter::empty::<(String, String, serde_json::Value)>())
            .map_err(from_toolsets),
        None => empty_context()?
            .resolve(std::iter::empty::<(String, String, serde_json::Value)>())
            .map_err(from_toolsets),
    }
}

/// Prompt système de la session (amendement du 2026-12-03, point (a)) : la métadonnée est celle de l'outil `skill`
/// (`session_meta`, sur le début de session connu), le contexte celui de la portée, puis le rendu est masqué.
/// `instructions` : les instructions de projet que l'hôte a rendues pour ce tour (0.14.0,
/// [`LymailleHost::session_instructions`](crate::lymaille::host::LymailleHost::session_instructions),
/// `../host.sdd`) — `None` laisse le prompt au gabarit seul.
fn prompt_de_session(
    resolved: &Resolved,
    scope: &Scope,
    skills: &SessionSkills,
    started_at: Timestamp,
    token: Option<&Zeroizing<String>>,
    instructions: Option<&str>,
) -> Result<String, LymailleError> {
    let context = resolve_context(scope)?;
    let meta = skills.session_meta(resolved.definition.id(), started_at)?;
    prompt_systeme(
        resolved.definition.id(),
        resolved.definition.prompt(),
        &context,
        &meta,
        &configured_redactor(resolved.api_key.as_ref(), token),
        instructions,
    )
}

/// Titre fixe sous lequel les instructions de l'hôte rejoignent le prompt système (0.14.0,
/// `./assemble.sdd`) : jamais interprété comme gabarit, jamais traduit.
const TITRE_INSTRUCTIONS_HOTE: &str = "## Instructions du projet";

/// Plafond, en **octets**, des instructions de l'hôte (`Must` 0.14.0) : au-delà, le texte est coupé
/// sur une frontière de caractère et la coupe est marquée ([`INSTRUCTIONS_COUPES`]).
const INSTRUCTIONS_MAX_OCTETS: usize = 32 * 1024;

/// Marque posée après des instructions de l'hôte tronquées — jamais sur un texte complet.
const INSTRUCTIONS_COUPES: &str = " [... truncated]";

/// Borne les instructions de l'hôte à [`INSTRUCTIONS_MAX_OCTETS`] octets : coupe sur une frontière
/// de caractère (jamais au milieu d'un caractère multioctet), marque de coupe ajoutée. Un texte
/// déjà dans le plafond repart tel quel.
fn borner_instructions(texte: &str) -> String {
    if texte.len() <= INSTRUCTIONS_MAX_OCTETS {
        return texte.to_owned();
    }
    // Le marqueur tient dans le plafond : la soustraction ne sature jamais (32 Kio ≫ la marque).
    let budget = INSTRUCTIONS_MAX_OCTETS.saturating_sub(INSTRUCTIONS_COUPES.len());
    // Marche arrière jusqu'à une frontière de caractère : `budget` peut tomber au milieu d'un
    // caractère multioctet. L'index 0 est toujours une frontière, la boucle termine.
    let mut fin = budget;
    while !texte.is_char_boundary(fin) {
        fin = fin.saturating_sub(1);
    }
    format!("{}{INSTRUCTIONS_COUPES}", texte.get(..fin).unwrap_or_default())
}

/// Instructions de projet que l'hôte donne à la session (0.14.0, `./assemble.sdd`) : `deps.host`
/// présent → [`LymailleHost::session_instructions`](crate::lymaille::host::LymailleHost::session_instructions)
/// pour le sujet de l'appelant et le nom du contexte lié ; hôte absent → `None`. Un texte vide ou
/// blanc vaut aucune instruction — le prompt reste celui du gabarit.
///
/// # Errors
///
/// [`LymailleError::Store`] (message fixe [`HOST_INSTRUCTIONS_FAILED`]) sur une panne de l'hôte —
/// comme [`HOST_TOOLSETS_FAILED`], le tour échoue : jamais un échec ouvert ni un silence, et jamais
/// le texte de l'hôte.
async fn instructions_hote(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    scope: &Scope,
) -> Result<Option<String>, LymailleError> {
    let Some(host) = deps.host.as_ref() else {
        return Ok(None);
    };
    match host
        .session_instructions(&caller.subject, &scope.context_name)
        .await
    {
        Ok(Some(texte)) if !texte.trim().is_empty() => Ok(Some(texte)),
        Ok(_) => Ok(None),
        Err(_panne) => Err(LymailleError::Store(HOST_INSTRUCTIONS_FAILED.to_owned())),
    }
}

/// Prompt système d'une session (amendement du 2026-12-03, point (a)) : le gabarit de la définition rendu avec le
/// contexte résolu et la métadonnée de session, puis masqué par le redactor de la session. Un échec du rendu donne le
/// texte fixe `system prompt template invalid` ; le message de `lymaille` (qui peut citer des lignes du gabarit) ne part
/// qu'en trace serveur, avec l'identifiant de l'agent.
///
/// `instructions` (0.14.0, `./assemble.sdd`) : le texte que l'hôte donne au projet, ajouté **après**
/// le gabarit sous [`TITRE_INSTRUCTIONS_HOTE`], masqué par le même `redactor` et borné à
/// [`INSTRUCTIONS_MAX_OCTETS`]. Il n'est jamais passé au rendu de gabarit : `{{…}}` qu'il contient
/// partent tels quels.
fn prompt_systeme(
    agent_id: &str,
    gabarit: &str,
    context: &ResolvedContext,
    meta: &::lymaille::SessionMeta,
    redactor: &::lymaille::Redactor,
    instructions: Option<&str>,
) -> Result<String, LymailleError> {
    match ::lymaille::render_prompt(gabarit, context, meta) {
        Ok(rendu) => Ok(match instructions {
            Some(texte) => format!(
                "{}\n\n{TITRE_INSTRUCTIONS_HOTE}\n{}",
                redactor.redact(&rendu),
                borner_instructions(&redactor.redact(texte))
            ),
            None => redactor.redact(&rendu),
        }),
        Err(error) => {
            tracing::warn!(agent = agent_id, error = %error, "system prompt template invalid");
            Err(LymailleError::InvalidDefinition(
                "system prompt template invalid".to_owned(),
            ))
        }
    }
}

/// Outil `skill` d'une session (amendement du 2026-12-01, point (d)) : les skills présentés, le
/// contexte résolu et le redactor de la session (secrets du provider et du jeton).
fn skill_tool_de_session(
    deps: &AssembleDeps,
    skills: SessionSkills,
    resolved: &Resolved,
    state: &SessionState,
    limits: &ScratchpadLimits,
    token: Option<&Zeroizing<String>>,
) -> Result<Arc<SkillTool>, LymailleError> {
    #[cfg(not(feature = "embedding"))]
    let _ = deps;
    skills.into_tool(
        resolved.definition.id(),
        state.created_at(),
        limits,
        configured_redactor(resolved.api_key.as_ref(), token),
        #[cfg(feature = "embedding")]
        deps.embedding.as_ref(),
    )
}

/// Nature d'agent des modules de Memory d'une session (amendement du 2026-12-01, point (c)) :
/// `Work` → `Work`, `Config` → `Config`, toute autre session → `Sub`, la plus restreinte.
fn nature_de_memoire(kind: SessionKind) -> AgentKind {
    match kind {
        SessionKind::Work => AgentKind::Work,
        SessionKind::Config => AgentKind::Config,
        _ => AgentKind::Sub,
    }
}

/// Rôles requis et optionnels exigés par les toolsets actifs : leurs déclarations propres et
/// l'aplatissement des types de contexte requis (DSD `DEC-28`). Un type absent est une lacune de
/// `check_context` (ouverture), pas un échec d'assemblage : il n'ajoute aucun rôle.
///
/// `pub(crate)` (amendement du 2026-11-11, `../script_runner.sdd`) : l'exécuteur de script applique
/// la **même politique** de rôles requis et optionnels que l'assemblage — la résolution n'a qu'une
/// copie.
pub(crate) async fn role_requirements(
    toolsets: &[Toolset],
    stores: &LymailleStores,
) -> Result<(BTreeSet<String>, BTreeSet<String>), LymailleError> {
    let mut required: BTreeSet<String> = BTreeSet::new();
    let mut optional: BTreeSet<String> = BTreeSet::new();
    for toolset in toolsets {
        for (name, declaration) in toolset.roles() {
            if declaration.required() {
                let _ = required.insert(name.clone());
            } else {
                let _ = optional.insert(name.clone());
            }
        }
    }
    let type_names: BTreeSet<String> = toolsets
        .iter()
        .flat_map(|toolset| toolset.type_requirements().keys().cloned())
        .collect();
    let mut types: BTreeMap<String, ContextType> = BTreeMap::new();
    for name in type_names {
        if let Some(context_type) = stores
            .context_types()
            .get_type(&name)
            .await
            .map_err(from_toolsets)?
        {
            let _ = types.insert(name, context_type);
        }
    }
    let lookup = |name: &str| types.get(name).cloned();
    for toolset in toolsets {
        for name in toolset.type_requirements().keys() {
            if let Some(context_type) = types.get(name) {
                // L'aplatissement d'un type incohérent est une lacune de définition : elle
                // bloque l'ouverture (`check_context`), pas l'assemblage d'une session déjà
                // ouverte — le type est traité comme n'apportant aucun rôle.
                if let Ok(flat) = context_type.flatten(&lookup) {
                    required.extend(flat.required_roles().iter().cloned());
                    optional.extend(flat.optional_roles().iter().cloned());
                }
            }
        }
    }
    let _ = &optional;
    optional.retain(|role| !required.contains(role));
    Ok((required, optional))
}

/// Liaisons rôle → serveur d'un contexte, lues par `ToolsetContext::role_references()` (`lymaille`
/// 0.5.1, FR-23 / AC-22 : tri par rôle, identique après un aller-retour de sérialisation).
///
/// `pub(crate)` (amendement du 2026-11-11, `../script_runner.sdd`) : l'exécuteur de script résout
/// les liaisons **comme à l'étape 4 de `assemble_session`** — la résolution n'a qu'une copie.
pub(crate) fn toolset_context_roles(context: &ToolsetContext) -> BTreeMap<String, String> {
    context.role_references().into_iter().collect()
}

/// Le `Redactor` d'une session : les secrets connus du tour (clé d'API du provider, jeton
/// forward) y entrent à la construction et n'en sortent jamais.
fn configured_redactor(
    api_key: Option<&Zeroizing<String>>,
    token: Option<&Zeroizing<String>>,
) -> ::lymaille::Redactor {
    let mut redactor = ::lymaille::Redactor::default();
    for secret in api_key.into_iter().chain(token) {
        // Une valeur trop courte pour être masquée est un échec de construction du redactor,
        // pas une raison d'abandonner la session : elle est ignorée (`lymaille` la refuse par
        // principe, le secret n'en circule pas moins dans le tour).
        let _ = redactor.add_secret(secret.to_string());
    }
    redactor
}

/// Avis fixe d'un sous-agent non déclaré (`Must` (b), lot 9) : jamais son nom ni sa raison — le
/// texte fixe fait partie du `Scenario` « les sous-agents déclarés sont ceux que la définition
/// autorise ».
#[cfg(feature = "workflow")]
const SOUS_AGENT_NON_DELEGABLE: &str = "sub-agent not delegable";

/// L'`EventSink` du registre (lot 9, run G-d, case G11, amendement du 2026-12-08) : le
/// `Reporter` de `lymaille` signe chaque événement qu'il publie avec son parent de registre —
/// depuis l'amendement, l'identifiant du pilote, pas celui de la session cliente. Cet adaptateur
/// remet l'identifiant de la session sur chaque événement avant de le donner au hub : aucun
/// abonné ne voit le parent de registre comme session d'un événement.
#[cfg(feature = "workflow")]
struct RestaurateurDeSession {
    /// La session cliente — la session à laquelle les abonnés s'attendent.
    session: SessionId,
    /// Le hub miryad, `EventSink` réel de la session.
    inner: Arc<EventHub>,
}

#[cfg(feature = "workflow")]
impl EventSink for RestaurateurDeSession {
    fn emit(&self, mut event: Event) {
        event.session = self.session.clone();
        self.inner.emit(event);
    }
}

/// Les lectures de délégation de l'hôte d'un tour (amendement 0.11.0, `agent-sessions/delegation#FR-19`) :
/// la liste des sous-agents candidats (`LymailleHost::delegation_subagents` — `Some` remplace
/// `delegable()` de la définition, une liste vide valant aucune délégation) et les cibles de
/// délégation (`LymailleHost::delegation_targets`), chacune avec son contexte obtenu par
/// `LymailleHost::resolve_context` — une cible dont le contexte n'est pas rendu (`Ok(None)`) est
/// écartée. Les deux lectures ont lieu **à chaque tour** (l'assemblage est refait à chaque tour) et
/// leur résultat est remis à la portée de tour du pilote (`delegation_du_tour`).
///
/// # Errors
///
/// [`LymailleError::Store`] (message fixe [`HOST_DELEGATION_FAILED`]) sur une panne de l'hôte —
/// liste, cibles ou contexte d'une cible : comme [`HOST_TOOLSETS_FAILED`], jamais un échec ouvert
/// ni un silence, et jamais le texte de l'hôte.
#[cfg(feature = "workflow")]
async fn host_delegation(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    scope: &Scope,
) -> Result<(Option<Vec<String>>, BTreeMap<String, ToolsetContext>), LymailleError> {
    let Some(host) = deps.host.as_ref() else {
        return Ok((None, BTreeMap::new()));
    };
    let liste = host
        .delegation_subagents(&scope.context_name, caller)
        .await
        .map_err(|_panne| LymailleError::Store(HOST_DELEGATION_FAILED.to_owned()))?;
    let rendues = host
        .delegation_targets(&scope.context_name, caller)
        .await
        .map_err(|_panne| LymailleError::Store(HOST_DELEGATION_FAILED.to_owned()))?;
    let mut cibles = BTreeMap::new();
    for (nom, identifiant) in rendues {
        match host.resolve_context(&identifiant, caller).await {
            Ok(Some(contexte)) => {
                let _ = cibles.insert(nom, contexte);
            }
            // Cible dont le contexte n'est pas rendu : écartée (amendement 0.11.0).
            Ok(None) => {}
            Err(_panne) => {
                return Err(LymailleError::Store(HOST_DELEGATION_FAILED.to_owned()));
            }
        }
    }
    Ok((liste, cibles))
}

/// Le pilote de la session (lot 9, `Must` (b), DSD `miryad-core/delegation-sessions` `DEC-8` (a)) :
/// sous table, session `Work` et définition acceptée par `MainAgent::from_definition` (une session
/// `Config` et un sous-agent n'en ont jamais, `CON-1`), le pilote est retrouvé dans la table
/// (`get`) — l'assemblage est refait à chaque tour, le pilote survit entre les tours — ou construit
/// puis inséré atomiquement (`get_or_insert` : deux assemblages concurrents de la même session
/// obtiennent le même pilote). **Registre figé** (`Must` (h), amendement du 2026-12-07) : un pilote
/// retrouvé n'est **jamais** reconstruit — l'empreinte des sous-agents déclarés à cet assemblage ne
/// sert qu'à l'avis fixe « sub-agent list unchanged until the session is reloaded » quand elle
/// diffère de la sienne ; son échec ne fait pas échouer le tour et ses avis « sub-agent not
/// delegable » ne sont pas répétés. Sans table, le comportement reste celui de l'avant-lot :
/// `(None, aucun avis)`.
///
/// Amendement 0.11.0 (`agent-sessions/delegation#FR-19`) : dès qu'un pilote est possible, la liste
/// des sous-agents candidats (`LymailleHost::delegation_subagents`) et les cibles de délégation
/// (`LymailleHost::delegation_targets`, chacune avec son contexte résolu par
/// `LymailleHost::resolve_context` — cible dont le contexte n'est pas rendu : écartée) sont relues
/// de l'hôte **à chaque tour** ; une panne de l'hôte fait échouer le tour, un pilote existant ne
/// dispense pas. La liste rendue remplace `delegable()` de la définition ; les cibles rejoignent la
/// portée de tour du pilote. Le rendu porte en plus les candidats de ce tour (vide sans pilote) :
/// une liste vide ne monte pas le module `delegate`.
///
/// # Errors
///
/// [`LymailleError::InvalidDefinition`] pour un schéma déclaré invalide ou une définition
/// incompatible — **pilote neuf seulement** ; [`LymailleError::Store`] sur panne de stockage,
/// verrou empoisonné ou panne de l'hôte sur la délégation ([`HOST_DELEGATION_FAILED`]), à message
/// fixe.
#[cfg(feature = "workflow")]
#[allow(clippy::type_complexity)]
// Spec `assemble.sdd` (amendement 0.11.0) : le pilote, ses avis, les cibles de la portée de tour
// et la liste de candidats de ce tour — quatre valeurs d'un seul calcul.
async fn session_delegation(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    kind: SessionKind,
    session: &SessionId,
    resolved: &Resolved,
    scope: &Scope,
) -> Result<
    (
        Option<Arc<SessionDelegation>>,
        Vec<String>,
        BTreeMap<String, ToolsetContext>,
        Vec<String>,
    ),
    LymailleError,
> {
    let Some(table) = deps.delegation.as_ref() else {
        return Ok((None, Vec::new(), BTreeMap::new(), Vec::new()));
    };
    if kind == SessionKind::Config || ::lymaille::MainAgent::from_definition(&resolved.definition).is_none() {
        return Ok((None, Vec::new(), BTreeMap::new(), Vec::new()));
    }
    // Amendement 0.11.0 : la liste et les cibles de l'hôte sont relues à chaque tour — une panne
    // fait échouer le tour, comme `context_toolsets` (issue #116) ; le calcul des sous-agents
    // déclarés vient après, et un pilote existant ne dispense pas de cette lecture.
    let (hote_liste, cibles) = host_delegation(deps, caller, scope).await?;
    // Les candidats de ce tour : la liste de l'hôte quand elle est rendue (`Some`, même vide),
    // sinon `delegable()` de la définition — c'est elle que porte le module `delegate` (une liste
    // vide ne le monte pas).
    let candidats: Vec<String> = match &hote_liste {
        Some(liste) => liste.clone(),
        None => resolved.definition.delegable().to_vec(),
    };
    // Registre figé (`Must` (h), amendement du 2026-12-07) : le pilote existant est rendu tel
    // quel — la mémoire du processus fait foi. Le calcul ci-dessous ne sert qu'à l'avis : son
    // échec ne fait pas échouer le tour (trace fixe), et ses avis « sub-agent not delegable » ne
    // sont pas répétés.
    if let Some(existant) = table.get(session) {
        let avis = match declare_subagents(resolved, scope, hote_liste.as_deref(), &cibles).await {
            Ok((declares, _non_delegable)) => match empreinte_delegation(&declares) {
                Ok(empreinte) if empreinte == existant.fingerprint => Vec::new(),
                Ok(_autre) => vec![SUBAGENT_LIST_INCHANGED.to_owned()],
                Err(_error) => {
                    warn_empreinte_sous_agents();
                    Vec::new()
                }
            },
            Err(_error) => {
                warn_empreinte_sous_agents();
                Vec::new()
            }
        };
        return Ok((Some(existant), avis, cibles, candidats));
    }
    // Pilote neuf : les erreurs échouent fermé (`Must` (b)) — jamais un pilote sans sous-agent
    // masquant une définition invalide.
    let (declares, mut notices) = declare_subagents(resolved, scope, hote_liste.as_deref(), &cibles).await?;
    let fingerprint = empreinte_delegation(&declares)?;
    let declares_names: BTreeSet<String> = declares.keys().cloned().collect();
    let scope_pilote = LauncherScope::default();
    let launcher = Arc::new(SessionSubagentLauncher::new(
        table.step(),
        caller.subject.clone(),
        session.clone(),
        scope_pilote.clone(),
        Arc::clone(&deps.hub),
    ));
    // Un concentrateur `lymaille` neuf pour la session — ce n'est pas le hub miryad : l'`EventSink`
    // du registre est l'adaptateur restaurateur de session ci-dessous, les événements de run du
    // pilote vont au concentrateur de session.
    let session_hub = Arc::new(::lymaille::EventHub::new());
    // Parent de registre (case G11, amendement du 2026-12-08, DSD `DEC-8`) : `<session>-<uuid v4
    // sans tirets>`, neuf à chaque construction de pilote — `lymaille` en dérive les sessions des
    // runs (`<parent de registre>-run-N`), uniques même après redémarrage, déchargement ou
    // reconstruction. Un identifiant refusé suit le précédent de `manager.rs` : l'`Err` du module
    // est propagée avec son code.
    let parent_registre = SessionId::new(format!("{session}-{}", uuid::Uuid::new_v4().simple()))
        .ok_or_else(|| LymailleError::Store("generated registry parent was rejected".to_string()))?;
    let registry = Arc::new(
        RunRegistry::new(
            launcher,
            declares,
            Arc::new(RestaurateurDeSession {
                session: session.clone(),
                inner: Arc::clone(&deps.hub),
            }) as Arc<dyn EventSink>,
            Arc::clone(&deps.clock),
            Arc::clone(&session_hub),
            parent_registre,
        )
        .map_err(|error| map_driver_error(&error))?,
    );
    // La pompe vit plus que le tour : son masqueur ne reçoit **aucun** jeton du tour
    // (amendement du 2026-12-07, DSD `DEC-6` amendé) — la clé du fournisseur seule. Les
    // connecteurs porteurs du jeton interactif ne donnent d'ailleurs aucune source
    // (`mount_role_watched`, `source: None`).
    let pump = McpPump::new(
        Vec::new(),
        Arc::new(configured_redactor(resolved.api_key.as_ref(), None)),
    );
    let driver = DelegationDriver::new(DriverDeps {
        registry,
        limiter: Arc::new(InferenceLimiter::new(
            resolved.profile.concurrency(),
            Arc::new(LocalCounter::new()),
        )),
        hub: session_hub,
        watchers: Arc::new(WatcherSet::new()),
        timers: Arc::new(TimerSource::new()),
        inbox: UserInbox::default(),
        pump: pump.clone(),
        limits: table.limits(),
    })?;
    // Lot 9, run W2 (`Must` (c2) (ii), amendement du 2026-12-09) : l'hôte porte l'interrupteur
    // des tours automatiques — la table le pose à la construction du pilote ; il révoque aussi
    // les watchers de tour déjà persistés (`../driver/delegation.sdd`).
    driver.set_turn_launch_allowed(table.watch_settings().turn_launch_allowed());
    // Lot 9, run G-c (case G5, `Must` (e)) : le pilote **neuf** est restauré depuis l'état
    // persisté de la session — tout ou rien. La restauration précède l'insertion : le pilote
    // restauré n'est rendu visible dans la table qu'ensuite. Amendement du 2026-12-07 (e1), (e2)
    // (case G10) : les handles de runs orphelins sont écartés d'une copie de l'état avant la
    // restauration ; un refus de restauration marque l'entrée « état préservé ».
    let (preserve_state, restoration) = restaurer_pilote_neuf(
        &driver,
        &resolved.stores,
        session,
        &declares_names,
        deps.clock.now(),
    )
    .await?;
    let entree = SessionDelegation {
        driver: Arc::new(driver),
        scope: scope_pilote,
        pump,
        subject: caller.subject.clone(),
        fingerprint,
        preserve_state,
    };
    // Atomique : si la session a déjà un pilote (assemblage concurrent), c'est le sien qui est
    // rendu (`Must` de `./../driver/sessions.sdd`). Dans ce cas l'entrée fraîche restaurée est
    // jetée : un pilote déjà présent n'est **pas** restauré (`Must` (e)) et ses avis de
    // restauration ne s'y appliquent pas.
    let neuf = Arc::new(entree);
    let rendu = table.get_or_insert(session, Arc::clone(&neuf));
    if Arc::ptr_eq(&rendu, &neuf) {
        notices.extend(restoration);
    }
    Ok((Some(rendu), notices, cibles, candidats))
}

/// Avis fixe du registre d'un pilote existant non mis à jour (lot 9, run G-d, case G8, `Must` (h),
/// amendement du 2026-12-07, DSD `DEC-8` (c)) : `lymaille` 0.6.0 ne permet pas de mettre à jour les
/// sous-agents d'un `RunRegistry`, et le remplacer perdrait les résultats non lus, la numérotation,
/// les événements en attente et le plafond des tours automatiques. La nouvelle liste s'applique au
/// pilote suivant (déchargement ou redémarrage).
#[cfg(feature = "workflow")]
const SUBAGENT_LIST_INCHANGED: &str = "sub-agent list unchanged until the session is reloaded";

/// Trace d'un échec du calcul des sous-agents déclarés d'un pilote existant (lot 9, run G-d,
/// case G8, `Must` (h)) : un message **fixe**, sans champ — jamais le contenu ni sa cause. Le
/// calcul ne sert qu'à l'avis « liste inchangée » : son échec ne fait pas échouer le tour.
/// Fonction pure à part pour que le `Scenario` en prouve le message sans installer de subscriber
/// (`CON-6`).
#[cfg(feature = "workflow")]
fn trace_empreinte_sous_agents_echouee() -> &'static str {
    "sub-agent list computation failed"
}

/// Trace `warn` de l'échec du calcul des sous-agents déclarés d'un pilote existant : le message
/// fixe de [`trace_empreinte_sous_agents_echouee`].
#[cfg(feature = "workflow")]
fn warn_empreinte_sous_agents() {
    tracing::warn!("{}", trace_empreinte_sous_agents_echouee());
}

/// Avis fixe d'un contenu de délégation persisté refusé à la restauration (lot 9, run G-c,
/// case G5, `Must` (e)) : l'assemblage réussit, le pilote reste vide — jamais le contenu ni sa
/// cause.
#[cfg(feature = "workflow")]
const DELEGATION_STATE_IGNORED: &str = "delegation state ignored";

/// Avis fixe du module `watch` non monté parce que l'état de délégation persisté a été refusé
/// (lot 9, run W2, `Must` (c2) (i), amendement du 2026-12-09) : ce que l'agent armerait ne
/// serait jamais écrit — message fixe, sans contenu.
#[cfg(feature = "workflow")]
const WATCH_UNAVAILABLE: &str = "watch unavailable: the saved delegation state was refused";

/// Avis fixe d'un handle de run orphelin écarté avant la restauration (lot 9, run G-d, case G10,
/// `Must` (e1)) : UN seul, sans nom — jamais le nom du sous-agent ni celui du run.
#[cfg(feature = "workflow")]
const SUB_AGENT_RUN_DISCARDED: &str = "sub-agent run discarded";

/// Trace d'un contenu de délégation persisté refusé (lot 9, run G-c, case G5, `Must` (e)) : un
/// message **fixe**, sans champ — jamais le contenu persisté ni sa cause. Fonction pure à part
/// pour que le `Scenario` en prouve le message sans installer de subscriber (`CON-6`).
#[cfg(feature = "workflow")]
fn trace_delegation_state_ignored() -> &'static str {
    "delegation state ignored"
}

/// Trace `warn` du contenu de délégation refusé : le message fixe de
/// [`trace_delegation_state_ignored`].
#[cfg(feature = "workflow")]
fn warn_delegation_state_ignored() {
    tracing::warn!("{}", trace_delegation_state_ignored());
}

/// Restaure un pilote **neuf** depuis l'état persisté de la session (lot 9, run G-c, case G5,
/// `Must` (e)) : tout ou rien ([`DelegationDriver::restore`]). Un contenu persisté mal formé ne
/// fait pas échouer l'assemblage : trace `warn` à message fixe, avis fixe `delegation state
/// ignored`, le pilote reste vide. Sans état persisté, rien à restaurer.
///
/// Amendement du 2026-12-07 (case G10) : **avant** la restauration, les handles de runs dont le
/// sous-agent n'est plus déclaré sont écartés d'une copie de l'état (un avis fixe, sans nom) ; un
/// refus de restauration rend `true` — l'entrée sera marquée « état préservé » et les extras du
/// tour n'écriront plus rien (`Must` (e2)).
///
/// # Errors
///
/// [`LymailleError::Store`] sur panne du store de session (la relecture de l'état), à message
/// fixe — un refus de contenu n'est jamais une erreur ici.
#[cfg(feature = "workflow")]
async fn restaurer_pilote_neuf(
    driver: &DelegationDriver<SessionSubagentLauncher>,
    stores: &LymailleStores,
    session: &SessionId,
    declares: &BTreeSet<String>,
    now: Timestamp,
) -> Result<(bool, Vec<String>), LymailleError> {
    let Some(state) = stores.sessions().load(session).await.map_err(from_session)? else {
        return Ok((false, Vec::new()));
    };
    // Amendement du 2026-12-07 (e1) (case G10) : les runs d'un sous-agent retiré de la définition
    // sont écartés seuls — watchers et minuteurs sont alors restaurés normalement.
    let (state, orphelins) = ecarter_runs_orphelins(&state, declares);
    let mut notices = Vec::new();
    if orphelins {
        notices.push(SUB_AGENT_RUN_DISCARDED.to_owned());
    }
    match driver.restore(&state, now) {
        Ok(()) => Ok((false, notices)),
        Err(_error) => {
            // Amendement du 2026-12-07 (e2) (case G10) : un refus de restauration marque
            // l'entrée « état préservé » — l'état en base reste intact tant que le pilote vit.
            warn_delegation_state_ignored();
            notices.push(DELEGATION_STATE_IGNORED.to_owned());
            Ok((true, notices))
        }
    }
}

/// Amendement du 2026-12-07 (e1) (lot 9, case G10) : écarte d'une **copie** de l'état les handles
/// de runs dont le sous-agent n'est plus déclaré (la définition a changé entre deux processus). Un
/// handle illisible n'est **pas** écarté : il fera refuser la restauration comme tout contenu mal
/// formé. Rend la copie et si au moins un handle a été écarté — auquel cas l'assemblage rend UN
/// avis fixe, sans nom.
#[cfg(feature = "workflow")]
fn ecarter_runs_orphelins(state: &SessionState, declares: &BTreeSet<String>) -> (SessionState, bool) {
    let mut kept = Vec::new();
    let mut discard = false;
    for value in state.run_handles() {
        match serde_json::from_value::<::lymaille::RunRecord>(value.clone()) {
            Ok(record) if !declares.contains(record.subagent()) => discard = true,
            // Un handle déclaré, ou illisible (la restauration le refusera) : conservé.
            _ => kept.push(value.clone()),
        }
    }
    let mut copie = state.clone();
    if discard {
        copie.set_run_handles(kept);
    }
    (copie, discard)
}

/// Avis fixe d'une liste de tâches relue illisible (lot 9, run G-b, case G3, `Must` (c)) : la
/// session continue avec une liste neuve — jamais le contenu de l'état ni la cause.
#[cfg(feature = "workflow")]
const TODO_LIST_IGNORED: &str = "todo list ignored";

/// Doublon de l'`EventSink` pour la source `workspace` (lot 9, run W3, `Must` (c2) (iii), DSD
/// `miryad-core/delegation-sessions` `FR-10`) : donné aux modules de Memory d'une session qui a
/// un pilote (le module `todo` a son propre doublon, [`TodoSink`], qui enrichit le
/// `TodoChanged`). Il émet **d'abord** vers le hub miryad, puis, pour `TodoChanged` et
/// `MemoryChanged`, notifie le concentrateur du pilote par `lymaille::workspace_notification`.
/// Un échec de notification ne perd jamais l'événement (le hub l'a déjà reçu) : trace `warn` à
/// message fixe, sans contenu. Sans pilote, le sink des modules reste exactement celui d'avant —
/// ce doublon n'est pas monté.
#[cfg(feature = "workflow")]
struct WorkspaceSink {
    /// Le hub miryad de la session — reçoit tout événement, avant le concentrateur.
    hub: Arc<dyn EventSink>,
    /// Le concentrateur de la session du pilote — reçoit les notifications `workspace`.
    concentrator: Arc<::lymaille::EventHub>,
}

#[cfg(feature = "workflow")]
impl EventSink for WorkspaceSink {
    fn emit(&self, event: Event) {
        // La notification est calculée avant l'émission : `workspace_notification` est pure,
        // l'ordre observable reste le hub miryad d'abord, le concentrateur ensuite.
        let change = ::lymaille::workspace_notification(&event);
        self.hub.emit(event);
        if let Some(change) = change
            && self
                .concentrator
                .notify(change.source(), change.name(), change.data().clone(), change.at())
                .is_err()
        {
            // Message fixe, sans contenu : ni l'événement ni la cause de l'échec ne sont tracés.
            tracing::warn!("lymaille assemble: workspace notification refused");
        }
    }
}

/// Doublon de la source `workspace` du module `todo` (amendement 0.15.0 de ./event.sdd) : même
/// doublon que [`WorkspaceSink`] — hub miryad d'abord, puis concentrateur du pilote pour
/// `TodoChanged` — avec une différence : l'événement amont `EventKind::TodoChanged` n'a pas de
/// champ, alors que le fil porte la liste COMPLÈTE après le changement. Ce sink tient donc un
/// handle de la liste partagée (le même que le module) et le `Redactor` de la session : sur un
/// `TodoChanged`, il relit la liste, masque les textes et publie l'événement enrichi par
/// [`EventHub::publish_todo`] (hub miryad) — l'événement amont nu n'est jamais relayé, un seul
/// `todo_changed` par changement. Les autres événements passent tels quels.
#[cfg(feature = "workflow")]
struct TodoSink {
    /// Le hub miryad de la session — publie le `TodoChanged` enrichi.
    hub: Arc<EventHub>,
    /// Le concentrateur de la session du pilote — reçoit les notifications `workspace`.
    concentrator: Arc<::lymaille::EventHub>,
    /// La liste partagée de la session — le même handle que le module `todo`.
    todo: TodoList,
    /// Le redactor de la session — masque le texte des tâches, comme le reste des événements.
    redactor: ::lymaille::Redactor,
}

#[cfg(feature = "workflow")]
impl TodoSink {
    /// La liste complète, masquée, dans l'ordre de la liste. Une liste illisible (verrou empoisonné —
    /// jamais un chemin de session) vaut une liste vide et **une** trace à message fixe, jamais
    /// la cause ni le contenu.
    fn entries(&self) -> Vec<super::event::TodoEntry> {
        match self.todo.items() {
            Ok(items) => items
                .iter()
                .map(|item| super::event::TodoEntry {
                    id: item.id(),
                    text: self.redactor.redact(item.text()),
                    status: item.status().as_str().to_owned(),
                })
                .collect(),
            Err(_poisoned) => {
                // Message fixe, sans contenu : ni la liste ni la cause ne sont tracées.
                tracing::warn!("lymaille assemble: todo list unreadable at emit");
                Vec::new()
            }
        }
    }
}

#[cfg(feature = "workflow")]
impl EventSink for TodoSink {
    fn emit(&self, event: Event) {
        // La notification est calculée avant l'émission : `workspace_notification` est pure,
        // l'ordre observable reste le hub miryad d'abord, le concentrateur ensuite.
        let change = ::lymaille::workspace_notification(&event);
        if matches!(event.kind, ::lymaille::EventKind::TodoChanged) {
            let items = self.entries();
            self.hub.publish_todo(&event.session, event.at, items);
        } else {
            self.hub.emit(event);
        }
        if let Some(change) = change
            && self
                .concentrator
                .notify(change.source(), change.name(), change.data().clone(), change.at())
                .is_err()
        {
            // Message fixe, sans contenu : ni l'événement ni la cause de l'échec ne sont tracés.
            tracing::warn!("lymaille assemble: workspace notification refused");
        }
    }
}

/// Les noms réellement déclarés au registre d'un pilote : les clés de la map sérialisée dans son
/// empreinte ([`empreinte_delegation`], `DEC-8` (c)) — `lymaille` 0.10.0 n'expose pas les déclarés
/// d'un `RunRegistry` (`declared` reste privé). L'empreinte est la sérialisation canonique d'une
/// `BTreeMap<String, …>` produite par [`empreinte_delegation`] : un échec de lecture est une
/// erreur de stockage à message fixe, jamais un panic.
///
/// # Errors
///
/// [`LymailleError::Store`] à message fixe si l'empreinte n'est pas lue comme un objet JSON —
/// impossible par construction, le chemin existe pour ne jamais paniquer.
#[cfg(feature = "workflow")]
fn declares_registre(entry: &SessionDelegation) -> Result<BTreeSet<String>, LymailleError> {
    let value = serde_json::from_str::<serde_json::Value>(&entry.fingerprint)
        .map_err(|_error| LymailleError::Store("delegation driver: fingerprint read failed".to_owned()))?;
    let Some(object) = value.as_object() else {
        return Err(LymailleError::Store(
            "delegation driver: fingerprint read failed".to_owned(),
        ));
    };
    Ok(object.keys().cloned().collect())
}

/// Les modules `delegate`, `todo` et `watch` de la session (lot 9, run G-b case G3 et run W case
/// W2, `Must` (c) et (c2)) : sous pilote, `delegate` (le principal, le registre et le limiteur du
/// pilote, l'annulation racine du tour, le redactor de session), `todo` (la liste relue de l'état
/// persisté, la session, le doublon enrichi de la source `workspace` en `EventSink` — [`TodoSink`] :
/// hub miryad d'abord avec la liste complète, puis concentrateur du pilote, `Must` (c2) (iii) et
/// amendement 0.15.0 de ./event.sdd —, l'horloge — `FR-8`) et `watch` (les
/// collections du pilote, l'horloge de la session, les réglages de la table — `DEC-9`). Une liste
/// relue illisible vaut une liste neuve et **un** avis fixe, jamais l'échec de la session — et le
/// booléen rendu le signale : les extras de ce tour n'écriront la todo que si la liste du tour
/// porte une tâche (amendement du 2026-12-07 (e2), case G10). Amendement du 2026-12-09
/// (`Must` (c2) (i), run W2) : état de délégation refusé (`preserve_state`), `watch` n'est pas
/// monté et l'avis fixe [`WATCH_UNAVAILABLE`] est rendu. Sans pilote, aucun module, aucune liste.
/// Amendement 0.11.0 (`agent-sessions/delegation#FR-19`) : avec une liste de candidats vide
/// (`candidats`), le module `delegate` n'existe pas — `todo` et `watch` montent toujours. Le module
/// `result` n'est **pas** monté ici (il appartient aux sous-agents,
/// `../../workflow/subagent_step.sdd`).
///
/// # Errors
///
/// [`LymailleError::Store`] sur panne du store de session (la relecture de la liste) ou sur une
/// empreinte de pilote illisible ([`declares_registre`]), à message fixe.
#[cfg(feature = "workflow")]
async fn modules_delegation(
    deps: &AssembleDeps,
    resolved: &Resolved,
    session: &SessionId,
    entry: Option<&SessionDelegation>,
    cancel: &CancelHandle,
    token: Option<&Zeroizing<String>>,
    candidats: &[String],
) -> Result<(Vec<(String, rhai::Module)>, Option<TodoList>, bool, Vec<String>), LymailleError> {
    let Some(entry) = entry else {
        return Ok((Vec::new(), None, false, Vec::new()));
    };
    // La preuve du principal est celle que `session_delegation` a contrôlée ; une définition
    // devenue incompatible entre-temps ne monte aucun module (défense, pas un chemin de session).
    // Amendement 0.11.0 (`Scenario` « la liste de l'hôte remplace celle de la définition »,
    // ligne And) puis 0.13.0 (`Scenario` « un sous-agent sans schéma de sortie n'est pas annoncé ») :
    // le module `delegate` porte la liste **effective** de ce tour — les candidats réellement
    // déclarés au registre du pilote (les clés de la map sérialisée dans l'empreinte), pas la
    // liste brute des candidats : `agents()` et `start()` suivent la liste déclarée au registre.
    let declares = declares_registre(entry)?;
    let monte: Vec<String> = candidats
        .iter()
        .filter(|nom| declares.contains(*nom))
        .cloned()
        .collect();
    let definition_tour = resolved.definition.clone().with_delegable(monte.clone());
    let Some(main) = ::lymaille::MainAgent::from_definition(&definition_tour) else {
        return Ok((Vec::new(), None, false, Vec::new()));
    };
    let mut modules = Vec::new();
    if !monte.is_empty() {
        let delegate = ::lymaille::delegate_module(
            main,
            entry.driver.registry(),
            entry.driver.limiter(),
            cancel.clone(),
            Arc::new(configured_redactor(resolved.api_key.as_ref(), token)),
        );
        modules.push(("delegate".to_owned(), delegate));
    }
    // La liste de tâches est relue de l'état persisté (l'état de l'étape 6 n'existe pas encore
    // ici — les modules montent avant `assemble(...)`) : une lecture ou une forme impossible vaut
    // une liste neuve et un avis fixe.
    let (list, todo_illisible, mut notices) = match resolved.stores.sessions().load(session).await {
        Ok(Some(state)) => match TodoList::from_values(state.todo()) {
            Ok(list) => (list, false, Vec::new()),
            Err(_error) => (TodoList::new(), true, vec![TODO_LIST_IGNORED.to_owned()]),
        },
        Ok(None) => (TodoList::new(), false, Vec::new()),
        Err(error) => return Err(from_session(error)),
    };
    // Doublon de la source `workspace` (`Must` (c2) (iii), lot 9 run W3) : le module `todo` émet
    // d'abord vers le hub miryad, puis notifie le concentrateur du pilote pour `TodoChanged`.
    // Amendement 0.15.0 (./event.sdd) : ce doublon est un [`TodoSink`] — il tient la liste
    // partagée et le redactor de la session et publie le `TodoChanged` enrichi de la liste
    // complète. Sous pilote uniquement — cette fonction ne monte aucun module sans pilote.
    let todo_sink: Arc<dyn EventSink> = Arc::new(TodoSink {
        hub: Arc::clone(&deps.hub),
        concentrator: entry.driver.hub(),
        todo: list.clone(),
        redactor: configured_redactor(resolved.api_key.as_ref(), token),
    });
    let todo = ::lymaille::todo_module(list.clone(), session.clone(), todo_sink, Arc::clone(&deps.clock));
    // Module `watch` (`Must` (c2), amendement du 2026-12-08, DSD `delegation-sessions` `DEC-9`) :
    // les collections du pilote, l'horloge de la session et les réglages posés par l'hôte sur la
    // table. Amendement du 2026-12-09 (`Must` (c2) (i)) : quand l'état de délégation a été refusé
    // (`preserve_state`), `watch` n'est **pas monté** — ce que l'agent armerait ne serait jamais
    // écrit — et l'avis fixe [`WATCH_UNAVAILABLE`] est rendu à chaque assemblage.
    modules.push(("todo".to_owned(), todo));
    if entry.preserve_state {
        notices.push(WATCH_UNAVAILABLE.to_owned());
    } else {
        // La preuve est une seconde lecture de la même définition — `delegate_module` a consommé
        // la première ; cette définition vient d'être acceptée plus haut, la branche défensive ne
        // monte donc rien plutôt que de paniquer.
        let watch_settings = deps
            .delegation
            .as_ref()
            .map_or_else(::lymaille::WatchSettings::default, |table| table.watch_settings());
        let Some(main_watch) = ::lymaille::MainAgent::from_definition(&resolved.definition) else {
            return Ok((Vec::new(), None, false, Vec::new()));
        };
        let watch = ::lymaille::watch_module(
            main_watch,
            entry.driver.watchers(),
            entry.driver.timers(),
            Arc::clone(&deps.clock),
            watch_settings,
        );
        modules.push(("watch".to_owned(), watch));
    }
    Ok((modules, Some(list), todo_illisible, notices))
}

/// La portée de tour posée sur le pilote à chaque assemblage (lot 9, run G-b, case G4,
/// `Must` (d)) : le contexte **stocké** de la session (issue #116 — un run délégué le complète
/// lui-même pour son sujet, `../../workflow/subagent_step.sdd`), un clone du jeton du tour et les
/// cibles de délégation du tour (amendement 0.11.0 — `LymailleHost::delegation_targets`, relues à
/// chaque tour par `session_delegation`). Une session sans contexte lié porte `None` — aucun
/// contexte factice n'est rendu au sous-agent.
#[cfg(feature = "workflow")]
fn delegation_du_tour(
    scope: &Scope,
    token: Option<&Zeroizing<String>>,
    cibles: BTreeMap<String, ToolsetContext>,
) -> TurnScope {
    TurnScope::new(scope.stored.clone(), token.cloned(), cibles)
}

/// Le contexte complet du contrôle de compatibilité de la délégation (issue #116, DSD `DEC-36`) :
/// le contexte **stocké** de la session, complété par les noms ajoutés par l'hôte et réellement
/// trouvés (leur toolset est monté). Un nom ajouté introuvable n'y est jamais ajouté : il ferait
/// échouer `delegable_subagents` ; il est déjà un avis porté par la portée de la session. Chaque
/// nom a déjà été accepté par `with_toolset` dans `complete_context_toolsets` ; un refus ici
/// (impossible par construction) écarte le nom — le sous-agent restreint à ce toolset n'est alors
/// pas déclaré (avis fixe). Sans contexte lié, le contexte de secours [`empty_context`].
#[cfg(feature = "workflow")]
fn contexte_delegation(scope: &Scope) -> Result<ToolsetContext, LymailleError> {
    let empty = empty_context()?;
    let mut context = match scope.stored.clone() {
        Some(stored) => stored,
        None => empty,
    };
    for name in &scope.host_added {
        if let Ok(completed) = context.clone().with_toolset(name.clone()) {
            context = completed;
        }
    }
    Ok(context)
}

/// Les types de contexte exigés par les toolsets actifs de la session et par ceux des cibles de
/// délégation, lus une fois auprès du store des types de contexte : `delegable_subagents` prend
/// une lookup synchrone — même motif que `role_requirements`.
///
/// # Errors
///
/// [`LymailleError::Store`] / [`LymailleError::InvalidDefinition`] sur une panne du store des
/// types de contexte ([`from_toolsets`]).
#[cfg(feature = "workflow")]
async fn types_exiges(
    resolved: &Resolved,
    scope: &Scope,
    cibles_toolsets: &[(ToolsetContext, Vec<Toolset>)],
) -> Result<BTreeMap<String, ContextType>, LymailleError> {
    let type_names: BTreeSet<String> = scope
        .toolsets
        .iter()
        .chain(cibles_toolsets.iter().flat_map(|(_, toolsets)| toolsets))
        .flat_map(|toolset| toolset.type_requirements().keys().cloned())
        .collect();
    let mut types: BTreeMap<String, ContextType> = BTreeMap::new();
    for name in type_names {
        if let Some(context_type) = resolved
            .stores
            .context_types()
            .get_type(&name)
            .await
            .map_err(from_toolsets)?
        {
            let _ = types.insert(name, context_type);
        }
    }
    Ok(types)
}

/// Les sous-agents déclarés (`Must` (b), lot 9 ; amendement 0.11.0) : ceux que
/// `delegable_subagents` de `lymaille` garde pour la définition principale **de ce tour** — la
/// liste de l'hôte quand elle est rendue (`hote_liste`, `Some` remplace `delegable()` de la
/// définition, même vide), sinon celle de la définition — le contexte de la session **ou au moins
/// un contexte de cible** (l'union des `kept` de chaque contrôle), chacun avec son schéma de sortie
/// et le nombre de corrections par défaut (`DEFAULT_CORRECTIONS` — aucun accesseur de définition ne
/// le surcharge en `lymaille` 0.6.0). Les définitions des sous-agents se lisent par l'`AgentStore`
/// du principal, comme le reste de l'assemblage. Un sous-agent introuvable, sans schéma de sortie
/// ou retiré par `delegable_subagents` n'est pas déclaré et donne UN avis **nommé** par écarté — le
/// sous-agent et sa raison (tâche 0.13.0, `Scenario` « un sous-agent sans schéma de sortie n'est
/// pas annoncé »), jamais la tâche ni le schéma.
///
/// # Errors
///
/// [`LymailleError::InvalidDefinition`] / [`LymailleError::Store`] sur lecture d'une définition de
/// sous-agent ou d'un type de contexte en panne, ou sur une définition incompatible avec le
/// contexte (`ToolsetsError`). Une cible incompatible n'est **pas** une erreur : son contrôle
/// n'ajoute aucun sous-agent (la cible est écartée du OU).
#[cfg(feature = "workflow")]
async fn declare_subagents(
    resolved: &Resolved,
    scope: &Scope,
    hote_liste: Option<&[String]>,
    cibles: &BTreeMap<String, ToolsetContext>,
) -> Result<(BTreeMap<String, (serde_json::Value, u32)>, Vec<String>), LymailleError> {
    // Issue #116 (DSD `DEC-36`) : le contrôle de compatibilité de la délégation porte sur la
    // liste **complète** — le contexte stocké, complété par les noms ajoutés par l'hôte et
    // réellement trouvés (`contexte_delegation`). La portée de tour du pilote, elle, ne porte que
    // le contexte stocké — un run délégué le complète lui-même pour son sujet
    // (`delegation_du_tour`).
    let context = contexte_delegation(scope)?;
    // Amendement 0.11.0 : les candidats sont la liste de l'hôte quand elle est rendue (`Some`,
    // même vide), sinon `delegable()` de la définition. `delegable_subagents` itère la liste de
    // candidats de sa définition principale : la définition porte donc celle de ce tour — le
    // contrôle de compatibilité (toolsets, types, rôles) reste le sien.
    let candidats: Vec<String> = match hote_liste {
        Some(liste) => liste.to_vec(),
        None => resolved.definition.delegable().to_vec(),
    };
    let main = resolved.definition.clone().with_delegable(candidats.clone());
    // Amendement 0.11.0 : les toolsets actifs de chaque contexte de cible — la compatibilité avec
    // une cible se contrôle sur la liste de cette cible, pas sur celle de la session. Un nom
    // introuvable au store actif laisse la cible sans son toolset : son contrôle échoue et elle
    // n'ajoute aucun sous-agent (elle est écartée du OU).
    let mut cibles_toolsets: Vec<(ToolsetContext, Vec<Toolset>)> = Vec::new();
    for contexte in cibles.values() {
        let mut toolsets = Vec::new();
        for name in contexte.toolset_names() {
            if let Some(toolset) = resolved
                .stores
                .toolsets()
                .get_active(name)
                .await
                .map_err(from_toolsets)?
            {
                toolsets.push(toolset);
            }
        }
        cibles_toolsets.push((contexte.clone(), toolsets));
    }
    // Les types de contexte exigés par les toolsets actifs de la session et par ceux des cibles,
    // lus une fois (`types_exiges`) : `delegable_subagents` prend une lookup synchrone — même
    // motif que `role_requirements`.
    let types = types_exiges(resolved, scope, &cibles_toolsets).await?;
    let lookup = |name: &str| types.get(name).cloned();
    let mut subagents: Vec<AgentDefinition> = Vec::new();
    for id in &candidats {
        if let Some(definition) = resolved
            .stores
            .agents()
            .get_agent(id)
            .await
            .map_err(from_agents)?
        {
            subagents.push(definition);
        }
    }
    // Amendement 0.11.0 : un sous-agent est déclaré s'il est compatible avec le contexte de la
    // session OU avec au moins un contexte de cible — l'union des `kept` de chaque contrôle. Le
    // contrôle du contexte de session échoue fermé comme avant ; une cible incompatible n'ajoute
    // rien. Tâche 0.13.0 : le contrôle de session est conservé **entier** — ses `removed` portent
    // la raison de chaque écart, relue pour l'avis nommé ci-dessous (les cibles n'ajoutent que des
    // `kept`, jamais de raison).
    let session_control =
        ::lymaille::delegable_subagents(&main, &subagents, &scope.toolsets, &context, &lookup)
            .map_err(from_toolsets)?;
    let mut kept: BTreeSet<String> = session_control.kept().iter().cloned().collect();
    // Raison de l'écart de chaque candidat retiré par le contrôle de session — la source des avis
    // nommés (tâche 0.13.0). `RemovalReason` est `#[non_exhaustive]` : la branche de garde couvre
    // `Incompatible` et toute variante future avec le texte le plus proche (hors Scenario 0.13.0,
    // écart remonté au rapport).
    let mut ecart: BTreeMap<String, &'static str> = BTreeMap::new();
    for retire in session_control.removed() {
        let raison = match retire.reason() {
            ::lymaille::RemovalReason::DefinitionMissing => "definition missing",
            ::lymaille::RemovalReason::ToolsetMissing => "toolsets not available here",
            _ => "toolsets not compatible here",
        };
        let _ = ecart.insert(retire.id().to_owned(), raison);
    }
    for (contexte, toolsets) in &cibles_toolsets {
        if let Ok(delegation) =
            ::lymaille::delegable_subagents(&main, &subagents, toolsets, contexte, &lookup)
        {
            kept.extend(delegation.kept().iter().cloned());
        }
    }
    let mut declares: BTreeMap<String, (serde_json::Value, u32)> = BTreeMap::new();
    let mut notices: Vec<String> = Vec::new();
    for id in &candidats {
        let schema = if kept.contains(id) {
            subagents
                .iter()
                .find(|candidate| candidate.id() == id.as_str())
                .and_then(AgentDefinition::output_schema)
        } else {
            None
        };
        // Tâche 0.13.0 (Scenario « un sous-agent sans schéma de sortie n'est pas annoncé ») :
        // un avis **nommé** par écarté — le sous-agent et sa raison, jamais la tâche ni le
        // schéma. Candidate retenue sans schéma de sortie (`no output schema`) ; sinon la
        // raison du contrôle de session (`definition missing`, `toolsets not available here`,
        // …). Tout candidat hors `kept` est dans `ecart` (le contrôle de session itère tous les
        // candidats) — le garde n'est qu'une défense.
        if let Some(schema) = schema {
            let _ = declares.insert(id.clone(), (schema.clone(), ::lymaille::DEFAULT_CORRECTIONS));
        } else {
            let raison = if kept.contains(id) {
                "no output schema"
            } else {
                ecart.get(id.as_str()).copied().unwrap_or("definition missing")
            };
            notices.push(format!("{SOUS_AGENT_NON_DELEGABLE}: {id} ({raison})"));
        }
    }
    Ok((declares, notices))
}

/// L'empreinte de l'ensemble déclaré (`Must` (b), lot 9) : sérialisation canonique du `BTreeMap`
/// (noms triés, schémas, corrections) — déterministe d'un tour à l'autre (`DEC-8` (c)).
#[cfg(feature = "workflow")]
fn empreinte_delegation(
    declares: &BTreeMap<String, (serde_json::Value, u32)>,
) -> Result<String, LymailleError> {
    serde_json::to_string(declares).map_err(|_error| {
        // Une map de textes et de JSON se sérialise : l'échec est impossible ; message fixe, sans
        // contenu.
        LymailleError::Store("delegation driver: fingerprint serialization failed".to_owned())
    })
}

/// Mappe une cause `lymaille` pendant la construction du pilote sur l'erreur de l'hôte : un verrou
/// empoisonné est une erreur de stockage à message fixe ; un schéma déclaré invalide est une
/// définition invalide à message fixe (jamais son contenu).
#[cfg(feature = "workflow")]
fn map_driver_error(error: &::lymaille::DelegationError) -> LymailleError {
    match error {
        ::lymaille::DelegationError::Poisoned => {
            LymailleError::Store("delegation driver: internal lock poisoned".to_owned())
        }
        _ => LymailleError::InvalidDefinition("delegation driver: invalid declared sub-agent".to_owned()),
    }
}

/// Erreur d'un store de définitions (`AgentsError`) : panne de stockage → `Store`, refus →
/// `InvalidDefinition`.
fn from_agents(error: ::lymaille::AgentsError) -> LymailleError {
    match error {
        ::lymaille::AgentsError::Store(text) => LymailleError::Store(text),
        other => LymailleError::InvalidDefinition(other.to_string()),
    }
}

/// Erreur d'un store de toolsets (`ToolsetsError`) — même règle que [`from_agents`].
fn from_toolsets(error: ::lymaille::ToolsetsError) -> LymailleError {
    match error {
        ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
        other => LymailleError::InvalidDefinition(other.to_string()),
    }
}

/// Erreur de session (`SessionError`) : panne de stockage → `Store`, refus → `Run` non
/// retryable.
fn from_session(error: SessionError) -> LymailleError {
    match error {
        SessionError::Store(text) => LymailleError::Store(text),
        other => LymailleError::Run {
            message: other.to_string(),
            retryable: false,
        },
    }
}
#[cfg(test)]
mod tests;
