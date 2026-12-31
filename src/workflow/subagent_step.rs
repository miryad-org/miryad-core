//! Kind natif `"subagent"` (features `workflow` **et** `lymaille`) : sous-agent `lymaille` en
//! run batch autonome depuis un workflow (`src/workflow/subagent_step.sdd`, DSD `FR-6`,
//! `DEC-10` à `DEC-12`).
//!
//! Un seul `ctx.run` : le kind est ordinaire, le run entier est la fermeture du `ctx.run` du
//! dispatcher. La session porte un nom déterministe dérivé de `(run_key, step_id)` : à un rejeu,
//! la session sauvegardée est reprise (`restore_session`), jamais recommencée. Le step tourne
//! sous le `subject` du déclencheur (`RunInfo::trigger`) ; sans identité il échoue sans repli.
//! Le plafond `max_secs` (défaut [`DEFAULT_MAX_SECS`], borné par le plafond d'application
//! `max_secs_ceiling` — défaut [`DEFAULT_LONG_CEILING_SECS`, amendement DEC-29]) est appliqué par
//! l'annulation coopérative `CancelHandle`. Le kind est routé vers le handler dédié `execute_long`
//! du dispatcher, dont les bornes couvrent ce plafond (DSD `OI-4`, `OI-11`).
//!
//! L'application enregistre elle-même le kind : `registry.register(SubagentStep::new(deps))`.
//! Amendement lot 2 (DSD `DEC-20`, `DEC-21`) : le module `resources` écrit sous `WriteScope`
//! `(run_key, step_key)` — idempotent au rejeu par le journal d'écritures — et les rôles MCP du
//! contexte lié passent par `mcp_access` sans session interactive : un `forward` est refusé.
//! Amendement R15 (DSD `DEC-27`, `DEC-29`) : le plafond d'application se règle par
//! `with_max_secs_ceiling` (l'application qui le change lie `recommended_options_for` à la même
//! valeur) ; `SubagentDeps::host` donne à `resolve_role` l'autorité de l'hôte sur les rôles MCP
//! liés, sous le principal du déclencheur. Le montage des rôles (`./mcp_mount.sdd`, `mount_role`)
//! ajoute chaque client au moteur du run avant le premier tour : un échec est fatal.
//! Amendement du 2026-12-06 (`src/lymaille/upstream.sdd`, DSD `DEC-34`) : `SubagentDeps` porte les
//! modules amont `prometheus`, `loki` et `feeds` de `vynil-core` (`upstream`, `Default` sans
//! client) ; le registre du step devient `Capabilities::compiled()` + `upstream.apply(…)` +
//! `resources` + rôles MCP (même ordre que `../lymaille/interactive/assemble.rs`), et la liste
//! réservée lue par `check_grants` vaut `upstream.reserved_names()`, augmentée par toolset de la
//! liste brute `raw_admin_only_modules()` pour un toolset privé ou de nom refusé par `classify`
//! (amendement du 2026-12-12, issue #118).
//! Aucune erreur, aucune trace ne contient un prompt, un secret, un contenu de session ou de
//! ressource.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use zeroize::Zeroizing;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentRef;
use ::lymaille::AgentStore as _;
use ::lymaille::CancelHandle;
use ::lymaille::Capabilities;
use ::lymaille::ContextLevel;
use ::lymaille::ContextStore as _;
use ::lymaille::DEFAULT_BATCH_MAX_TURNS;
use ::lymaille::DEFAULT_CORRECTIONS;
use ::lymaille::DEFAULT_SUMMARY_PROMPT;
use ::lymaille::DefaultStrategy;
use ::lymaille::EventSink;
use ::lymaille::InferenceError;
use ::lymaille::InferenceFragment;
use ::lymaille::InferenceProvider;
use ::lymaille::InferenceRequest;
use ::lymaille::InferenceResponse;
use ::lymaille::McpEnv;
use ::lymaille::McpRetryPolicy;
use ::lymaille::ModelSnapshot;
use ::lymaille::NativeModule;
use ::lymaille::NullSink;
use ::lymaille::ProfileStore as _;
use ::lymaille::Provenance;
use ::lymaille::Provider;
use ::lymaille::ProviderStore as _;
use ::lymaille::ProviderSummarizer;
use ::lymaille::ResolvedContext;
use ::lymaille::ResolvedProfile;
use ::lymaille::RestoredSession;
use ::lymaille::ResultCollector;
use ::lymaille::RigConfig;
use ::lymaille::RigProvider;
use ::lymaille::Scratchpad;
use ::lymaille::ScratchpadEngine;
use ::lymaille::ScratchpadLimits;
use ::lymaille::SegmentContext;
use ::lymaille::SessionId;
use ::lymaille::SessionKind;
use ::lymaille::SessionState;
use ::lymaille::SessionStore as _;
use ::lymaille::SubagentOutcome;
use ::lymaille::SubagentStatus;
use ::lymaille::SystemClock;
use ::lymaille::TodoList;
use ::lymaille::Toolset;
use ::lymaille::ToolsetContext;
use ::lymaille::ToolsetStore as _;
use ::lymaille::TurnConfig;
use ::lymaille::TurnImageCollector;
use ::lymaille::TurnRunner;
use ::lymaille::assemble;
use ::lymaille::native_modules;
use ::lymaille::restore_session;
use ::lymaille::result_module;
use ::lymaille::rhai_pad_definition;
use ::lymaille::run_batch;
use ::lymaille::select_toolsets;
use ::lymaille::session_context_registration;
use ::lymaille::skill_definition;
use ::lymaille::todo_module;

use sea_orm::DatabaseConnection;

use crate::lymaille::error::LymailleError;
use crate::lymaille::host::SharedHost;
use crate::lymaille::identity::{
    CallerPrincipal, IdKind, Identity, check_grants, classify, raw_admin_only_modules,
};
use crate::lymaille::install_crypto_provider;
use crate::lymaille::interactive::assemble::complete_context_toolsets;
use crate::lymaille::mcp_mount::{McpConnectorFactory, MountDeps, RmcpConnectorFactory, mount_role};
use crate::lymaille::natives::{
    MEMORY_MODULE_NAMES, MemoryEnv, SessionSkills, memory_modules, register_modules,
};
use crate::lymaille::resource_module::{ResourceRegistry, resources_module};
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::SeaSessionStore;
use crate::lymaille::store::WriteScope;
use crate::lymaille::upstream::UpstreamModules;

use super::dispatcher::{DEFAULT_LONG_CEILING_SECS, LONG_CEILING_MAX_SECS};
use super::step::MiryadWorkflowStep;
use super::step::RunInfo;
use super::step::StepError;

/// Plafond par défaut du run d'un sous-agent, en secondes (DSD `OI-4`, décidé par `DEC-10`) —
/// strictement sous la borne ≈ 11 min d'un `ctx.run` par défaut.
pub const DEFAULT_MAX_SECS: u64 = 480;

/// Type de contexte sous lequel le step lit ses rôles MCP liés, et nom du contexte de toolsets des
/// sessions qu'il produit : la même clé partout, pour que la reprise retrouve un contexte homologue.
/// Identifiant valide au sens de `identity::classify` (`_`, jamais `-` : un nom avec `-` ne serait
/// jamais relu).
///
/// **Contrat** : c'est le nom sous lequel l'utilisateur lie ses serveurs MCP au step. Un renommage
/// laisse silencieusement sans effet les contextes déjà liés en base.
pub const SUBAGENT_CONTEXT_TYPE: &str = "workflow_subagent";

/// Itérations d'inférence permises à un tour de batch (`with_max_steps`) : 200 — le défaut d'une
/// session `lymaille`. Un tour enchaîne plusieurs requêtes : chaque appel d'outil (`skill`,
/// `session_context()` dans `rhai_pad`, soumission) est suivi d'une nouvelle requête du même tour.
/// Ce budget ne borne donc que ces itérations ; `lymaille` (`run_batch`, `run_turn_until`)
/// termine le tour dès que le collecteur est conclu, sans requête de clôture. À
/// `DEFAULT_BATCH_MAX_TURNS` (8, amendement du 2026-12-02 (e)), un sous-agent qui lit, exécute
/// puis rend compte échouait en plein travail (amendement du 2026-12-31 (f), constaté sur
/// vanyline : deux runs de validation arrêtés à la huitième réponse). Le nombre de tours d'un run
/// reste borné par `max_turns`, et sa durée par `max_secs`.
const MAX_INFERENCES_PER_TURN: u32 = 200;

/// Plafond en secondes d'un run DÉLÉGUÉ depuis une conversation (`run_delegated`, amendement du
/// 2026-12-31 (g)) : 3600 — le plafond par défaut des sous-agents de workflow — au lieu de
/// [`DEFAULT_MAX_SECS`] (480) : une validation complète d'un dépôt ne tient pas en 8 minutes. Le
/// défaut d'un step de workflow reste [`DEFAULT_MAX_SECS`].
const DELEGATED_MAX_SECS: u64 = 3600;

/// Nom de session déterministe d'un step : `"wf-"` suivi des 32 premiers hexadécimaux de
/// `sha256(run_key + "\0" + step_id)` — 35 caractères. Un rejeu (la fermeture du `ctx.run`
/// relancée depuis zéro après une coupure) retrouve la même session (`DEC-10`).
pub(crate) fn session_name(run: &RunInfo) -> String {
    let mut hasher = Sha256::new();
    hasher.update(run.run_key.as_bytes());
    hasher.update(b"\0");
    hasher.update(run.step_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("wf-{}", digest.chars().take(32).collect::<String>())
}

/// Les dépendances que l'application fournit au step `subagent` (`SubagentDeps`).
pub struct SubagentDeps {
    /// Connexion à la base de l'application (identité, stores, module des ressources).
    pub db: DatabaseConnection,
    /// Résolveur des références d'authentification des providers (`src/lymaille/secret.sdd`).
    pub secrets: Arc<dyn SecretResolver>,
    /// Registre des entités lues **et écrites** par les agents — amendement lot 2 (DSD `DEC-21`) :
    /// `readers` devient `registry`, un [`ResourceRegistry`] (`src/lymaille/resource_module.sdd`).
    pub registry: Arc<ResourceRegistry>,
    /// Extension de l'application hôte (`src/lymaille/host.sdd`) — amendement DEC-27 : les rôles
    /// MCP liés qu'elle pourvoit sont tranchés par sa décision, sous le principal du
    /// déclencheur. `None` par défaut : seule la liaison classique de `mcp_servers` répond.
    pub host: Option<SharedHost>,
    /// Modules amont `prometheus`, `loki` et `feeds` de `vynil-core` relayés par `lymaille`
    /// (`src/lymaille/upstream.sdd`, amendement du 2026-12-06, DSD `DEC-34`) : clients construits
    /// par l'application au montage et politiques choisies par l'hôte ; enregistrés au registre
    /// `Capabilities` avant `resources` (`upstream.apply`), leurs noms `AdminOnly` augmentent la
    /// liste réservée de `check_grants`. `Default` ne porte aucun client : une application qui n'en
    /// fournit pas ne change en rien.
    pub upstream: Arc<UpstreamModules>,
    /// Service d'embedding de l'application (amendement du 2026-12-03, lot 7, `S7`) : quand la cible des Memory
    /// y est enregistrée, la mémoire et l'outil `skill` du run se cherchent par le sens. `None` par défaut.
    #[cfg(feature = "embedding")]
    pub embedding: Option<crate::embedding::config::EmbeddingService>,
}

/// Couture d'inférence du step (test) : produit le client d'inférence d'un provider, là où la
/// production construit un [`RigProvider`]. Aucun réseau dans les tests : un `ScriptedProvider`
/// de `lymaille` tient lieu de client.
// Visibilité élargie en `pub(crate)` pour les fixtures de `../lymaille/driver/launcher.sdd`.
pub(crate) trait InferenceFactory: Send + Sync {
    /// Client pour l'adresse et la clé du provider résolu. `api_key` est déjà sortie de son
    /// `Zeroizing` (le constructeur de `RigConfig` exige un `String`) ; nulle trace n'en porte
    /// la valeur.
    fn make(&self, address: String, api_key: Option<String>) -> Arc<dyn DynInference>;
}

/// Client d'inférence sous forme objet (couture interne) : [`InferenceProvider`] de `lymaille`
/// n'est pas object-safe (méthodes `impl Future`), le pas d'indirection est posé ici.
// Visibilité élargie en `pub(crate)` pour les fixtures de `../lymaille/driver/launcher.sdd`.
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

    /// Flux typé (amendement du 2026-12-23, `./subagent_step.sdd`) : délègue à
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

/// Fabrique de production : un [`RigProvider`] par provider résolu (feature `rig` de `lymaille`,
/// activée par la feature `lymaille` de la crate).
struct RigInferenceFactory;

impl InferenceFactory for RigInferenceFactory {
    fn make(&self, address: String, api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(RigProvider::new(&RigConfig::new(address, api_key)))
    }
}

/// Client objet rendu compatible avec le générique [`InferenceProvider`] de `lymaille`. Cloneable :
/// le résumeur de compaction et le tour partagent le même fournisseur.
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

    /// Flux typé (amendement du 2026-12-23, `./subagent_step.sdd`) : délègue au `stream_events`
    /// du client sous-jacent plutôt que de laisser le repli par défaut de `lymaille` émettre tout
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

/// Kind `"subagent"` : run batch d'un sous-agent `lymaille` sous le sujet du déclencheur.
pub struct SubagentStep {
    deps: SubagentDeps,
    inference: Arc<dyn InferenceFactory>,
    /// Plafond d'application de `max_secs` (amendement DEC-29) : la validation de la `config`
    /// refuse tout `max_secs` hors de `1..=max_secs_ceiling`. Sans `with_max_secs_ceiling`,
    /// [`DEFAULT_LONG_CEILING_SECS`] ; l'application qui le change lie le handler
    /// `execute_long` à la même valeur par `recommended_options_for` (./dispatcher.sdd).
    max_secs_ceiling: u64,
    /// Couture des connecteurs MCP du montage (`./mcp_mount.sdd`) : [`RmcpConnectorFactory`] en
    /// production, un connecteur espion en test. Privée (amendement DEC-27, accord du développeur
    /// principal) : `SubagentDeps` garde sa forme de littéral publique.
    mcp: Arc<dyn McpConnectorFactory>,
    /// Liste des modules réservés à l'admin lue par `check_grants` sur les **dépendances** des
    /// toolsets à l'étape 7 (amendement DEC-32) : les noms `AdminOnly` des modules amont présents
    /// (`upstream.reserved_names()`, amendement du 2026-12-06, `../upstream.sdd`, DSD `DEC-34`) —
    /// un `Vec` (partie amont dans l'ordre `feeds`, `loki`, `prometheus`, sans doublon). Amendement
    /// du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste brute
    /// `raw_admin_only_modules()` s'ajoute par toolset dans `prepare_run`, pour un toolset privé
    /// ou de nom refusé par `classify`, jamais pour un `G_…` ni un `H_…`. Le step ne monte pas de
    /// modules d'hôte (`SubagentDeps` ne porte pas de `HostModules`) ; la couture
    /// `#[cfg(test)] with_admin_only` remplace cette liste comme `inference` et `mcp`, pour
    /// verrouiller le `Scenario` « un toolset à dépendance réservée admin échoue sans exécution ».
    admin_only: Vec<&'static str>,
}

/// La liste réservée de base lue par `check_grants` sur les dépendances des toolsets : les noms
/// `AdminOnly` des modules amont présents (`upstream.reserved_names()`, amendement du 2026-12-06,
/// `../upstream.sdd`, DSD `DEC-34`) — partie amont dans l'ordre `feeds`, `loki`, `prometheus`,
/// sans doublon. Amendement du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste brute
/// `raw_admin_only_modules()` s'ajoute **par toolset** dans `prepare_run`, selon son propriétaire
/// — jamais pour un `G_…` ni un `H_…` (même règle que l'étape 4 bis de
/// `../lymaille/interactive/assemble.sdd`).
fn admin_only_list(upstream: &UpstreamModules) -> Vec<&'static str> {
    upstream.reserved_names()
}

impl SubagentStep {
    /// Construit le step autour des dépendances de l'application, avec les fabriques de
    /// production (`rig`, `rmcp`) et le plafond d'application par défaut
    /// ([`DEFAULT_LONG_CEILING_SECS`], DEC-29).
    #[must_use]
    pub fn new(deps: SubagentDeps) -> Self {
        let admin_only = admin_only_list(&deps.upstream);
        Self {
            deps,
            inference: Arc::new(RigInferenceFactory),
            max_secs_ceiling: DEFAULT_LONG_CEILING_SECS,
            mcp: Arc::new(RmcpConnectorFactory),
            admin_only,
        }
    }

    /// Fixe le plafond d'application de `max_secs` (amendement DEC-29) : `ceiling` dans
    /// `1..=LONG_CEILING_MAX_SECS`, strictement couvert par les bornes du handler `execute_long`
    /// que l'application lie à la même valeur (`recommended_options_for(ceiling)`).
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] si `ceiling` est hors de `1..=LONG_CEILING_MAX_SECS`
    /// (`"max_secs ceiling out of range"`).
    pub fn with_max_secs_ceiling(self, ceiling: u64) -> Result<Self, LymailleError> {
        if !(1..=LONG_CEILING_MAX_SECS).contains(&ceiling) {
            return Err(LymailleError::InvalidDefinition(
                "max_secs ceiling out of range".to_owned(),
            ));
        }
        Ok(Self {
            max_secs_ceiling: ceiling,
            ..self
        })
    }

    /// Construit le step avec une fabrique d'inférence de rechange (tests unitaires uniquement —
    /// un `ScriptedProvider` remplace `RigProvider`, aucun réseau).
    // Visibilité élargie en `pub(crate)` pour les fixtures de `../lymaille/driver/launcher.sdd`.
    #[cfg(test)]
    pub(crate) fn with_inference(deps: SubagentDeps, factory: Arc<dyn InferenceFactory>) -> Self {
        Self::with_seams(deps, factory, Arc::new(RmcpConnectorFactory))
    }

    /// Construit le step avec les deux coutures de test : inférence (`ScriptedProvider`) et
    /// connecteurs MCP (espion). Aucun réseau.
    #[cfg(test)]
    fn with_seams(
        deps: SubagentDeps,
        factory: Arc<dyn InferenceFactory>,
        mcp: Arc<dyn McpConnectorFactory>,
    ) -> Self {
        let admin_only = admin_only_list(&deps.upstream);
        Self {
            deps,
            inference: factory,
            max_secs_ceiling: DEFAULT_LONG_CEILING_SECS,
            mcp,
            admin_only,
        }
    }

    /// Remplace la liste des modules réservés à l'admin (couture de test seule — la production lit
    /// les noms `AdminOnly` des modules amont, plus la liste brute `raw_admin_only_modules()`
    /// selon le propriétaire du toolset) : le `Scenario` « un toolset à dépendance réservée admin
    /// échoue sans exécution » pose ainsi son `Given`.
    // Visibilité élargie en `pub(crate)` pour les fixtures de `../lymaille/driver/launcher.sdd`.
    #[cfg(test)]
    pub(crate) fn with_admin_only(mut self, admin_only: &'static [&'static str]) -> Self {
        self.admin_only = admin_only.to_vec();
        self
    }
}

/// `config` du kind `"subagent"`, après rendu de template (`task` peut référencer `inputs`).
/// Clés inconnues refusées.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubagentConfig {
    agent: String,
    task: String,
    max_secs: Option<u64>,
    max_turns: Option<u32>,
}

/// Étape 1 — échec de parse ou de validation de la `config` : non retryable, aucun accès.
fn invalid(detail: impl std::fmt::Display) -> StepError {
    StepError {
        message: format!("config subagent invalide: {detail}"),
        retryable: false,
    }
}

/// Échec non retryable à message fixe (étapes 2 à 11).
fn permanent(message: impl Into<String>) -> StepError {
    StepError {
        message: message.into(),
        retryable: false,
    }
}

/// Erreur de [`LymailleError`] → [`StepError`] : le message est le `Display` de l'erreur (code
/// `MRD-LYMAILLE-NNN`, jamais de secret ni de contenu de session), `retryable` suit sa décision.
/// S'applique aux étapes 1 à 8 (rien n'a encore été exécuté).
fn from_lymaille(error: &LymailleError) -> StepError {
    StepError {
        retryable: error.retryable(),
        message: error.to_string(),
    }
}

/// Erreur d'un store de définitions (`AgentsError`) aux étapes 3 à 6 : une panne de stockage est
/// retryable (comme `LymailleError::Store`), tout refus de l'hôte ne l'est pas.
fn from_agents(error: ::lymaille::AgentsError) -> StepError {
    match error {
        ::lymaille::AgentsError::Store(text) => from_lymaille(&LymailleError::Store(text)),
        other => permanent(other.to_string()),
    }
}

/// Erreur d'un store de toolsets (`ToolsetsError`) aux étapes 7 et 8 — même règle que
/// [`from_agents`].
fn from_toolsets(error: ::lymaille::ToolsetsError) -> StepError {
    match error {
        ::lymaille::ToolsetsError::Store(text) => from_lymaille(&LymailleError::Store(text)),
        other => permanent(other.to_string()),
    }
}

/// Erreur de session (`SessionError`) aux étapes 8 et 9 — même règle que [`from_agents`].
fn from_session(error: ::lymaille::SessionError) -> StepError {
    match error {
        ::lymaille::SessionError::Store(text) => from_lymaille(&LymailleError::Store(text)),
        other => permanent(other.to_string()),
    }
}

/// Validation pure de la `config` (`Must` étape 1), avant tout accès. Le `max_secs` demandé est
/// borné par le plafond d'application `ceiling` (amendement DEC-29, défaut
/// [`DEFAULT_LONG_CEILING_SECS`]).
fn validate(cfg: &SubagentConfig, ceiling: u64) -> Result<(), StepError> {
    if cfg.agent.is_empty() {
        return Err(invalid("agent vide"));
    }
    if cfg.task.trim().is_empty() {
        return Err(invalid("task vide"));
    }
    if let Some(max_secs) = cfg.max_secs
        && !(1..=ceiling).contains(&max_secs)
    {
        return Err(invalid(format!("max_secs hors de 1..={ceiling} : {max_secs}")));
    }
    if cfg.max_turns == Some(0) {
        return Err(invalid("max_turns doit être supérieur ou égal à 1"));
    }
    Ok(())
}

/// Raiso fixed d'un `SubagentOutcome` `Failed` : la raison posée par `lymaille` (phrase fixe),
/// sinon les lieux de schéma de la dernière soumission (jamais une valeur soumise), sinon une
/// phrase fixe.
fn failure_reason(outcome: &SubagentOutcome) -> String {
    if let Some(reason) = outcome.reason() {
        return reason.to_owned();
    }
    outcome
        .errors()
        .first()
        .map_or_else(|| "no valid result was accepted".to_owned(), String::clone)
}

/// Étapes 9 à 11 — l'issue du run batch. `Valid` rend la valeur soumise et validée ;
/// `Cancelled` est le plafond atteint ; `Failed`/erreur de run est un échec non retryable (le
/// run peut avoir eu des effets — DSD `DEC-11`).
fn outcome_to_result(outcome: &SubagentOutcome) -> Result<Value, StepError> {
    match outcome.status() {
        SubagentStatus::Valid => outcome
            .result()
            .cloned()
            .ok_or_else(|| permanent("agent run failed: valid outcome without a result")),
        SubagentStatus::Cancelled => Err(permanent("agent run exceeded max_secs")),
        SubagentStatus::Failed | SubagentStatus::Interrupted => Err(permanent(format!(
            "agent run failed: {}",
            failure_reason(outcome)
        ))),
        // Statut ajouté par une version mineure de `lymaille` : jamais reconnu au lot 1, il ne
        // vaut pas un succès — échec non retryable, comme `Failed`.
        _ => Err(permanent("agent run failed: unknown outcome status")),
    }
}

/// Issue des étapes 3 à 6 : tout ce que le moteur construit, résolu sous le `subject` du
/// déclencheur (le principal est reconstruit depuis la table des utilisateurs à chaque run —
/// jamais de droits mis en cache).
struct Resolved {
    /// Fabrique des stores `lymaille`, liée au sujet du déclencheur.
    stores: LymailleStores,
    /// Principal reconstruit du déclencheur (droits relus à l'exécution, DSD `FR-4`) — relu à
    /// l'étape 7 pour le contrôle d'usage des serveurs MCP liés.
    caller: CallerPrincipal,
    /// Définition lue du sous-agent.
    definition: AgentDefinition,
    /// Profil effectif de la définition.
    profile: ResolvedProfile,
    /// Client d'inférence du provider (production : `rig` ; la couture de test le remplace).
    client: Arc<dyn DynInference>,
    /// Clé d'API résolue de la référence d'authentification du provider ; enregistrée auprès du
    /// `Redactor` de la session, elle n'en sort jamais.
    api_key: Option<Zeroizing<String>>,
}

/// Message fixe de l'absence de profil par défaut (amendement du 2026-11-13, issue #75,
/// `./subagent_step.sdd` point 6) : une définition sans profil explicite et sans profil fourni
/// par l'hôte (hôte absent, `Ok(None)` ou `Err(HostError)` — erreur sans contenu, jamais citée).
/// Porté par un `StepError` **non retryable**, même règle que
/// `../lymaille/interactive/assemble.rs`.
const SANS_PROFIL_PAR_DEFAUT: &str = "no default profile configured";

impl SubagentStep {
    /// Étapes 3 à 6 : crypto, principal, définition (nature `Sub`, schéma de sortie présent),
    /// défense en profondeur sur les modules (DSD `FR-9`), profil, provider, secret, client.
    async fn resolve(&self, agent: &str, trigger: &str) -> Result<Resolved, StepError> {
        install_crypto_provider();
        let caller = Identity::new(self.deps.db.clone())
            .resolve(trigger)
            .await
            .map_err(|error| from_lymaille(&error))?;
        let stores = LymailleStores::new(self.deps.db.clone(), trigger.to_owned());
        let definition: AgentDefinition = stores
            .agents()
            .get_agent(agent)
            .await
            .map_err(from_agents)?
            .ok_or_else(|| permanent(format!("unknown agent: {agent}")))?;
        if definition.kind() != AgentKind::Sub {
            return Err(permanent("agent is not a sub-agent"));
        }
        definition
            .output_schema()
            .ok_or_else(|| permanent("sub-agent has no output schema"))?;
        // Étape 5 (amendement DEC-32) : la définition d'agent ne porte plus de modules
        // (`AgentDefinition::modules` supprimé) — le droit d'accord ne se contrôle plus ici, il
        // se lit à l'étape 7 sur les dépendances des toolsets (`check_grants`, liste réservée :
        // noms `AdminOnly` des modules amont, plus la liste brute `raw_admin_only_modules()` selon
        // le propriétaire du toolset — amendement du 2026-12-12, issue #118).
        // Issue #75 (./subagent_step.sdd point 6, amendement du 2026-11-13, même règle que
        // `../lymaille/interactive/assemble.rs`) : une définition sans profil explicite suit le
        // profil par défaut de l'hôte (`LymailleHost::default_profile()`, relu à chaque
        // exécution du step) ; absence, `Ok(None)` ou panne d'hôte rendent le `StepError` **non
        // retryable** de message fixe, sans texte de l'hôte. Un profil désigné se résout
        // inchangé.
        let profil: String = match definition.profile() {
            Some(nom) => nom.to_owned(),
            None => match self.deps.host.as_ref() {
                Some(hote) => hote
                    .default_profile()
                    .await
                    .map_err(|_| permanent(SANS_PROFIL_PAR_DEFAUT))?
                    .ok_or_else(|| permanent(SANS_PROFIL_PAR_DEFAUT))?,
                None => return Err(permanent(SANS_PROFIL_PAR_DEFAUT)),
            },
        };
        let profile = stores
            .profiles()
            .resolve_profile(&profil, None)
            .await
            .map_err(from_agents)?;
        let provider: Provider = stores
            .providers()
            .get_provider(profile.provider())
            .await
            .map_err(from_agents)?
            .ok_or_else(|| permanent("inference provider is unknown"))?;
        // La référence d'auth du provider est résolue **sous le sujet du déclencheur du
        // run** (`resolve_for`, tâche 2026-12-24, `../secret.sdd`) : `trigger` est le
        // `subject` de la personne qui a déclenché le run.
        let api_key: Option<Zeroizing<String>> = match provider.auth() {
            Some(reference) => Some(
                self.deps
                    .secrets
                    .resolve_for(reference, trigger)
                    .await
                    .map_err(|error| from_lymaille(&error))?,
            ),
            None => None,
        };
        let client = self.inference.make(
            provider.address().to_owned(),
            api_key.as_deref().map(ToString::to_string),
        );
        Ok(Resolved {
            stores,
            caller,
            definition,
            profile,
            client,
            api_key,
        })
    }

    /// Étapes 3 à 11, partagées par `run` (step de workflow) et `run_delegated` (délégation de
    /// session) — extraction de l'amendement 2026-12-06 (case 1/4) : résolution du principal, de la
    /// définition et du profil, assemblage du moteur, session (reprise ou neuve), runner, run batch.
    /// Rend l'`SubagentOutcome` **brut** de `run_batch` : `run` le convertit en sortie de step
    /// ([`outcome_to_result`]), `run_delegated` le rend tel quel (case 2/4 — le registre lit l'issue
    /// dans le collecteur de la requête). C'est la forme la plus simple qui serve les deux appelants.
    async fn run_agent(&self, req: AgentRun) -> Result<SubagentOutcome, StepError> {
        let AgentRun {
            agent,
            subject,
            trigger,
            task,
            session_id,
            scope,
            context_source,
            token,
            cancel,
            max_turns,
            max_secs,
            collector,
            step_save,
        } = req;

        // ── 3 à 6. principal, définition, profil, provider, secret, client ──
        let resolved = self.resolve(&agent, &subject).await?;
        let schema = resolved
            .definition
            .output_schema()
            .cloned()
            .ok_or_else(|| permanent("sub-agent has no output schema"))?;
        let clock: Arc<dyn ::lymaille::Clock> = Arc::new(SystemClock::new());
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        // Tâche 0.13.0 (`./subagent_step.sdd`, images des outils) : un collecteur d'images par
        // run — le même est donné au `McpEnv` de chaque rôle MCP monté et à la `TurnConfig` du
        // pas. Le pas n'a **pas** de port d'images : le tour draine le collecteur et le résultat
        // dit alors que les images ne sont pas visibles.
        let images = Arc::new(TurnImageCollector::new());

        // ── 7. contexte (lié ou donné), toolsets sélectionnés, capacités et rôles MCP → moteur ──
        // Le scope d'idempotence du run : les clés fournies par l'appelant (amendement lot 2,
        // DSD `DEC-21`) — un rejeu rejourne les écritures sous les mêmes clés du journal.
        let host = ModuleHost {
            step: self,
            stores: &resolved.stores,
            trigger: &trigger,
            session_id: &session_id,
            scope: &scope,
            sink: &sink,
            clock: &clock,
            images: &images,
        };
        let request = RunRequest {
            context_source: &context_source,
            schema: &schema,
            api_key: resolved.api_key.as_ref(),
            token: token.as_ref(),
            collector,
        };
        let prepared = prepare_run(self, &resolved, &host, &request).await?;
        let parts = prepared.parts;

        // ── 8. session : reprise si elle existe (avis de provenance transmis), sinon état neuf `Sub` ──
        let session_store = resolved.stores.sessions();
        let (state, pad, notices) = restore_or_new(
            &session_store,
            &session_id,
            &parts.engine,
            &resolved.definition,
            &parts.toolset_versions,
            &clock,
        )
        .await?;

        // ── 9. moteur du principal, prompt rendu et outil `skill` construits sur l'état connu ──
        let prompt = prompt_du_step(&resolved, &parts.contexte, &parts.skills, state.created_at())?;
        let skill = skill_tool_du_step(
            parts.skills,
            resolved.api_key.as_ref(),
            resolved.definition.id(),
            state.created_at(),
            &ScratchpadLimits::new(),
            #[cfg(feature = "embedding")]
            self.deps.embedding.as_ref(),
        )?;
        let mut runner = build_runner(RunnerParts {
            resolved: &resolved,
            session_store,
            state,
            pad,
            sink: &sink,
            clock: &clock,
            images: &images,
            render_cap_chars: parts.render_cap_chars,
            skill,
            prompt,
            step_save,
        })?;

        // ── 10. plafond max_secs + run batch ──
        // Les avis de provenance d'une reprise (DSD OI-8) et les noms hors liste de la
        // restriction (`Selection::ignored()`, DEC-16) ouvrent le premier message de la tâche.
        let mut notices = notices;
        notices.extend(prepared.avis);
        let task = if notices.is_empty() {
            task
        } else {
            format!("{}\n\n{}", notices.join("\n"), task)
        };
        let timer = {
            let cancel = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(max_secs)).await;
                cancel.cancel();
            })
        };
        let outcome = run_batch(&mut runner, &task, &parts.collector, &cancel, max_turns).await;
        timer.abort();

        // ── 11. issue brute — aucune session n'est supprimée (rétention : DSD OI-7) ──
        match outcome {
            Ok(outcome) => Ok(outcome),
            Err(error) => Err(permanent(format!("agent run failed: {error}"))),
        }
    }

    /// Run délégué d'un sous-agent depuis une session interactive (amendement 2026-12-06, case
    /// 2/4, DSD `miryad-core/delegation-sessions` `FR-1`, `FR-2`) : le même moteur que le step de
    /// workflow ([`SubagentStep::run_agent`]), mais le contexte de toolsets est celui que la requête
    /// donne (`ContextSource::Given`), le collecteur est celui de la requête (branché au lieu d'en
    /// construire un depuis le schéma), et l'issue de `run_batch` est rendue **telle quelle** — le
    /// `Valid`/échec n'est pas converti en sortie de step (le registre lit l'issue dans le
    /// collecteur de la requête). Aucun jeton, sujet, nom de sous-agent ni tâche dans une erreur ni
    /// une trace.
    ///
    /// # Errors
    ///
    /// [`StepError`] quand le sous-agent n'a pas pu être assemblé ou mené — son message ne porte ni
    /// le jeton, ni le sujet, ni le nom du sous-agent, ni la tâche.
    pub(crate) async fn run_delegated(&self, req: DelegatedRun) -> Result<SubagentOutcome, StepError> {
        let DelegatedRun {
            agent,
            task,
            subject,
            session_id,
            parent,
            context,
            token,
            cancel,
            collector,
        } = req;
        let scope = WriteScope {
            // Clés d'idempotence du journal d'écritures d'un run délégué (arbitré le 2026-12-06,
            // `./subagent_step.sdd` case 2/4) : la session parente en `run_key`, l'identifiant de
            // la session du run en `step_key` — stable à la reprise.
            run_key: parent.as_str().to_owned(),
            step_key: session_id.as_str().to_owned(),
        };
        self.run_agent(AgentRun {
            agent,
            subject: subject.clone(),
            trigger: subject,
            task,
            session_id,
            scope,
            context_source: ContextSource::Given(context),
            token,
            cancel,
            max_turns: DEFAULT_BATCH_MAX_TURNS,
            // Amendement du 2026-12-31 (g) : un run délégué est borné à 3600 s (le plafond par
            // défaut des sous-agents de workflow), pas au défaut des steps de workflow.
            max_secs: DELEGATED_MAX_SECS,
            collector: Some(collector),
            // 0.14.0 (`./subagent_step.sdd`) : la sous-conversation d'un run délégué se lit dans
            // le magasin pendant qu'il travaille — sauvegarde à chaque étape (`lymaille` 0.11.0).
            step_save: true,
        })
        .await
    }
}

/// Contexte des constructions d'étape 7 : les objets déjà disponibles, rien de plus — un module
/// dont la construction exigerait davantage n'est pas câblé.
struct ModuleHost<'a> {
    step: &'a SubagentStep,
    stores: &'a LymailleStores,
    trigger: &'a str,
    session_id: &'a SessionId,
    /// Scope d'idempotence du step batch (amendement lot 2, DSD `DEC-21`) : les clés de la
    /// session `Sub`, sous lesquelles le module `resources` journalise ses écritures.
    scope: &'a WriteScope,
    sink: &'a Arc<dyn EventSink>,
    clock: &'a Arc<dyn ::lymaille::Clock>,
    /// Collecteur d'images du run (tâche 0.13.0, `./subagent_step.sdd`) : le `McpEnv` de chaque
    /// rôle monté le reçoit, et la `TurnConfig` du pas le draine — sans port d'images, le
    /// résultat dit que les images ne sont pas visibles.
    images: &'a Arc<TurnImageCollector>,
}

/// Début de l'étape 7 (amendement DEC-32) : le registre des capacités brutes du run — un
/// [`Capabilities::compiled`] (les modules des features compilées de `lymaille`, dont `host`), puis
/// les clients amont fournis par l'application (`upstream.apply`, amendement du 2026-12-06,
/// DSD `DEC-34` — ordre du contrat : avant `resources`, comme
/// `../lymaille/interactive/assemble.rs` ; le step ne monte aucun module d'hôte), auquel
/// `with_module` ajoute `resources` sous le `WriteScope` du step. Les modules des rôles MCP montés
/// le complètent ensuite ; les modules natifs (`todo`, `memory_*`, `result`) n'y entrent pas — ils
/// viennent de la nature `Sub` de `lymaille` (`native_modules`) et sont enregistrés sur le moteur.
/// Aucune capacité n'est présentée au LLM : `assemble` ne les donne qu'aux toolsets qui les
/// déclarent.
fn base_capabilities(host: &ModuleHost<'_>) -> Result<Capabilities, StepError> {
    let resources = resources_module(
        Arc::clone(&host.step.deps.registry),
        host.step.deps.db.clone(),
        host.trigger.to_owned(),
        Some(host.scope.clone()),
    );
    // Amendement du 2026-12-06 (`../upstream.sdd`, DSD `DEC-34`) : ordre d'enregistrement du
    // contrat — `compiled()`, les clients amont, puis `resources`.
    let capabilities = host.step.deps.upstream.apply(Capabilities::compiled());
    let capabilities = capabilities
        .with_module("resources", Arc::new(resources))
        .ok_or_else(|| permanent("invalid module name: resources"))?;
    Ok(capabilities)
}

/// Les modules natifs du run (amendement DEC-32) : la nature `Sub` de `lymaille` les décide —
/// `native_modules(Sub, sans parent, sans mémoire partagée)` rend `todo`, `memory_session`,
/// `memory_user` (lecture seule pour un sous-agent) et `result`, jamais une liste portée par la
/// définition. `todo` et `result` sont construits ici ; les deux modules de Memory viennent du
/// montage commun (`natives::memory_modules`). Tous sont rendus dans l'ordre natif, puis
/// enregistrés sur le moteur du pad par `natives::register_modules`.
fn native_registrations(
    host: &ModuleHost<'_>,
    collector: &Arc<ResultCollector>,
) -> Result<Vec<(&'static str, rhai::Module)>, StepError> {
    // Les modules de Memory viennent du montage commun (`natives::memory_modules`, amendement
    // du 2026-12-01 (a)) : leurs stores, portées et droits sont ceux de la nature `Sub`, liés au
    // `subject` du déclencheur par `host.stores`.
    let env = MemoryEnv {
        stores: host.stores,
        session: host.session_id,
        sink: host.sink,
        clock: host.clock,
        shared_reference: None,
        #[cfg(feature = "embedding")]
        embedding: host.step.deps.embedding.as_ref(),
    };
    let mut memory = memory_modules(AgentKind::Sub, &env).map_err(|error| from_lymaille(&error))?;
    let mut registrations: Vec<(&'static str, rhai::Module)> = Vec::new();
    for native in native_modules(AgentKind::Sub, false, false) {
        let module = match &native {
            NativeModule::Todo => todo_module(
                TodoList::new(),
                host.session_id.clone(),
                Arc::clone(host.sink),
                Arc::clone(host.clock),
            ),
            // Modules de Memory : pris dans le montage commun, à leur place dans l'ordre natif.
            NativeModule::MemorySession | NativeModule::MemoryUser(_) => {
                let name = native.name();
                let index = memory
                    .iter()
                    .position(|(known, _)| *known == name)
                    .ok_or_else(|| permanent(format!("native module not wired for a sub-agent: {name}")))?;
                registrations.push(memory.remove(index));
                continue;
            }
            NativeModule::Result => result_module(Arc::clone(collector)),
            // Modules des autres natures (`delegate`, `session`, configuration) : la nature
            // `Sub` sans parent ne les nomme jamais — un apparition future est un échec, pas un
            // silence.
            other => {
                return Err(permanent(format!(
                    "native module not wired for a sub-agent: {}",
                    other.name()
                )));
            }
        };
        registrations.push((native.name(), module));
    }
    Ok(registrations)
}

/// Liaisons rôle → serveur d'un contexte, lues par `ToolsetContext::role_references()`
/// (`lymaille` 0.5.1) : pas de passage par la forme sérialisée (précédent :
/// `../lymaille/interactive/assemble.rs`, `toolset_context_roles`).
fn context_roles(context: &ToolsetContext) -> Vec<(String, String)> {
    context.role_references()
}

/// Échec d'un montage de rôle MCP (étape 7) : message de [`from_lymaille`], `retryable: false`
/// forcé. Le montage précède le premier tour ; un rejeu ne changerait ni un refus d'autorité ni
/// une panne de base qu'on ne veut pas relancer en silence (`./subagent_step.sdd`, Must étape 7).
fn mount_failure(error: &LymailleError) -> StepError {
    StepError {
        retryable: false,
        ..from_lymaille(error)
    }
}

/// `Redactor` du run hors moteur : celui des clients MCP (amendement 2026-11-07) et celui de l'outil
/// `skill` (amendement 2026-12-01, (c)). La clé d'API résolue du provider y entre à la construction
/// et n'en sort jamais, pour qu'une sortie d'outil qui l'écho soit masquée. Copie locale de `configured_redactor` d'`interactive/assemble.rs` (privée
/// là-bas) : une valeur trop courte est ignorée, jamais fatale.
fn mcp_redactor(api_key: Option<&Zeroizing<String>>) -> ::lymaille::Redactor {
    let mut redactor = ::lymaille::Redactor::default();
    if let Some(secret) = api_key {
        let _ = redactor.add_secret(secret.to_string());
    }
    redactor
}

/// Message fixe de l'absence de session interactive pour l'auth `forward` (`build_auth`,
/// `../lymaille/mcp_access.rs` — constante privée là-bas, appariée ici comme `SKILL_NAME_RESERVED`) :
/// un rôle `forward` sans jeton échoue avec ce message exact.
const FORWARD_NEEDS_SESSION: &str = "forward auth needs an interactive session";

/// Politique d'un rôle MCP `forward` sans jeton (case 3/4, DSD `DEC-5` (e)) : un step de workflow
/// (`ContextSource::SubagentType`) reste fatal comme avant ([`ForwardPolicy::Fatal`]) ; un run
/// délégué (`ContextSource::Given`) retire le rôle d'une trace sans contenu
/// ([`ForwardPolicy::Drop`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ForwardPolicy {
    /// `ContextSource::SubagentType` : un `forward` sans jeton est un `StepError` non retryable.
    Fatal,
    /// `ContextSource::Given` : un `forward` sans jeton retire le rôle, d'une trace sans contenu.
    Drop,
}

/// La trace d'un rôle `forward` retiré faute de jeton (case 3/4 (c), DSD `DEC-5` (e)) : un message
/// **fixe**, sans champ — jamais le rôle, le serveur, le sujet ni la tâche. Fonction à part pour
/// que le test en prouve le contenu sans passer par `run_delegated`.
fn warn_role_dropped() {
    tracing::warn!("mcp role dropped: forward auth has no token");
}

/// L'erreur est exactement l'absence de session interactive pour l'auth `forward` (`build_auth`) :
/// seul cas où un run délégué retire un rôle au lieu d'échouer (case 3/4 (c)).
fn is_forward_without_token(error: &LymailleError) -> bool {
    matches!(error, LymailleError::Forbidden(message) if message == FORWARD_NEEDS_SESSION)
}

/// Fin de l'étape 7 (DSD `DEC-27`, `DEC-20`, amendement DEC-32, case 3/4) : chaque rôle MCP du
/// contexte (lié `SUBAGENT_CONTEXT_TYPE` pour un step de workflow, **donné** par la requête pour un
/// run délégué) est **monté** en client par `mount_role` (`./mcp_mount.sdd`), sous le principal du
/// déclencheur, **sous le nom du contexte du run** (`context.name()` : le type du sous-agent pour
/// un step de workflow, le nom du contexte donné pour un run délégué — cas 5/5,
/// `subagent_step.sdd`), avec le jeton interactif de la requête (`token`, `None` pour un step de
/// workflow).
/// Les modules bruts obtenus rejoignent le registre `Capabilities` du run (ils ne sont jamais
/// présentés au LLM : seuls les toolsets qui les déclarent les atteignent). Un rôle `forward` sans
/// jeton donné ni fourni par l'hôte suit [`ForwardPolicy`] : retiré d'une trace sans contenu en run
/// délégué (`Drop`), fatal en step de workflow (`Fatal`). Tout autre échec (refus, panne de l'hôte,
/// nom invalide) est fatal et précède le premier tour, sans avis ni repli. Le `Grant` de l'hôte n'est
/// ni persisté ni tracé ; aucun texte de l'hôte ne remonte dans l'erreur.
async fn mount_context_roles(
    host: &ModuleHost<'_>,
    resolved: &Resolved,
    context: Option<&ToolsetContext>,
    interactive_token: Option<&Zeroizing<String>>,
    policy: ForwardPolicy,
    taken: &[&str],
) -> Result<Vec<(String, rhai::Module)>, StepError> {
    let Some(context) = context else {
        return Ok(Vec::new());
    };
    let step = host.step;
    let deps = MountDeps {
        db: &step.deps.db,
        secrets: &step.deps.secrets,
        host: step.deps.host.as_ref(),
        mcp: step.mcp.as_ref(),
        // 0.14.0 (`../host.sdd`) : la session du run délégué identifie chaque `McpRequest`.
        session: host.session_id.as_str(),
    };
    let mut mounted = Vec::new();
    let redactor = Arc::new(mcp_redactor(resolved.api_key.as_ref()));
    for (role, server) in context_roles(context) {
        let env = McpEnv::new(
            Arc::clone(&redactor),
            Arc::clone(host.sink),
            Arc::clone(host.clock),
            host.session_id.clone(),
            McpRetryPolicy::default(),
        )
        // Tâche 0.13.0 (`./subagent_step.sdd`) : le collecteur du run — les images rendues par
        // un tool de ce rôle sont déposées ici à chaque appel qui se complète.
        .with_image_collector(Arc::clone(host.images));
        let module = match mount_role(
            &deps,
            &resolved.caller,
            context.name(),
            &role,
            Some(&server),
            interactive_token,
            taken,
            env,
        )
        .await
        {
            Ok(module) => module,
            Err(error) => {
                // Case 3/4 (c), DSD `DEC-5` (e) : un run délégué (`Drop`) retire un rôle `forward`
                // sans jeton d'une trace sans contenu ; un step de workflow (`Fatal`) échoue comme
                // avant. Tout autre échec de montage reste fatal sur les deux surfaces.
                if policy == ForwardPolicy::Drop && is_forward_without_token(&error) {
                    warn_role_dropped();
                    continue;
                }
                return Err(mount_failure(&error));
            }
        };
        mounted.push((role, module));
    }
    Ok(mounted)
}

/// Prompt système du run (amendement du 2026-12-03, point (a), DSD `OI-17`) : le gabarit de la définition rendu
/// avec le contexte résolu et la métadonnée de session (`session_meta`, sur le début de session connu), puis masqué
/// par le `Redactor` du run. Un échec de rendu est un `StepError` non retryable au texte fixe
/// `system prompt template invalid` ; le détail de `lymaille` (qui peut citer des lignes du gabarit) ne part qu'en
/// trace serveur, avec l'identifiant de l'agent.
fn prompt_du_step(
    resolved: &Resolved,
    contexte: &ResolvedContext,
    skills: &SessionSkills,
    started_at: ::lymaille::Timestamp,
) -> Result<String, StepError> {
    let agent = resolved.definition.id();
    let meta = skills
        .session_meta(agent, started_at)
        .map_err(|error| StepError {
            retryable: false,
            ..from_lymaille(&error)
        })?;
    match ::lymaille::render_prompt(resolved.definition.prompt(), contexte, &meta) {
        Ok(rendu) => Ok(mcp_redactor(resolved.api_key.as_ref()).redact(&rendu)),
        Err(error) => {
            tracing::warn!(agent = agent, error = %error, "system prompt template invalid");
            Err(permanent("system prompt template invalid"))
        }
    }
}

/// Outil `skill` du run (amendement du 2026-12-01, (c)) : les skills présentés, le contexte résolu et
/// le `Redactor` du run, qui connaît la clé d'API du provider. Un échec de montage est non retryable.
fn skill_tool_du_step(
    skills: SessionSkills,
    api_key: Option<&Zeroizing<String>>,
    agent: &str,
    started_at: ::lymaille::Timestamp,
    limits: &ScratchpadLimits,
    #[cfg(feature = "embedding")] embedding: Option<&crate::embedding::config::EmbeddingService>,
) -> Result<Arc<::lymaille::SkillTool>, StepError> {
    skills
        .into_tool(
            agent,
            started_at,
            limits,
            mcp_redactor(api_key),
            #[cfg(feature = "embedding")]
            embedding,
        )
        .map_err(|error| StepError {
            retryable: false,
            ..from_lymaille(&error)
        })
}

/// Motif de l'échec d'assemblage qui écarte un toolset dont un skill porte le nom réservé `rhai-pad`
/// (`lymaille` 0.5.0). Cet échec n'est pas fatal : le toolset rejoint les avis (amendement du
/// 2026-12-01, (d)).
const SKILL_NAME_RESERVED: &str = "a skill name is reserved";

/// Moteur du run, collecteur de ses résultats soumission et contexte assemblé (étapes 7 et 9).
struct EngineParts {
    /// Moteur du pad, où le module `result` du collecteur est branché.
    engine: Arc<ScratchpadEngine>,
    /// Collecteur des valeurs soumises par l'agent, validées contre le schéma de sortie.
    collector: Arc<ResultCollector>,
    /// Versions des toolsets effectifs, pour la provenance de la session.
    toolset_versions: BTreeMap<String, String>,
    /// Plafond de rendu du pad, entrée du budget de tour.
    render_cap_chars: usize,
    /// Skills des seuls toolsets présentés, pour l'outil `skill` (étape 9, amendement (c)).
    skills: SessionSkills,
    /// Contexte résolu du run : le gabarit du prompt système le lit (étape 9, amendement du 2026-12-03 (a)).
    contexte: ResolvedContext,
    /// Avis des toolsets écartés (skill réservé, ou dépendance absente du registre en run
    /// délégué — tâche 0.11.1), qui ouvrent la tâche.
    avis: Vec<String>,
}

/// Fin de l'étape 7 et début de l'étape 9 (amendement DEC-32) : contrôle des dépendances (un nom
/// absent du registre des capacités est un échec non retryable « unknown module: <nom> », jamais
/// un toolset monté à moitié), `assemble(toolsets, capacités, contexte, limites)` qui produit la
/// `Presentation`, puis moteur `ScratchpadEngine::builder(limits, presentation)` avec les modules
/// natifs de la nature `Sub` — dont le `result_module(collector)`. Une panne d'assemblage d'un
/// toolset est non retryable : le run ne commence pas (parité avec l'interactif écartée par cette
/// spec, qui rend l'avis fatal — écart signalé au rapport). Exception — run délégué (tâche 0.11.1) :
/// un toolset dont une dépendance est absente du registre est retiré de la liste avant `assemble`,
/// avec un avis « toolset omitted » nommant le toolset et le module ; le pas de workflow
/// (`ContextSource::SubagentType`) reste fatal. `check_grants` (`prepare_run`, qui précède) reste
/// un refus dans les deux cas : un module réservé n'est jamais omit.
fn assemble_and_engine(
    host: &ModuleHost<'_>,
    definition: &AgentDefinition,
    toolsets: &[Toolset],
    capabilities: &Capabilities,
    context: Option<&ToolsetContext>,
    request: &RunRequest<'_>,
) -> Result<EngineParts, StepError> {
    // Un nom de dépendance absent du registre → échec non retryable nommant le module, avant
    // l'assemblage (`Must` étape 7, amendement DEC-32) — jamais le repli « toolset monté à
    // moitié » de l'avis d'assemblage. Exception — run délégué (tâche 0.11.1) : le toolset est
    // retiré de la liste avant `assemble`, avec un avis « toolset omitted » nommant le toolset et
    // le module (un humain lit l'avis, comme en interactif) ; le pas de workflow reste fatal.
    let omit_missing = matches!(request.context_source, ContextSource::Given(_));
    let mut avis: Vec<String> = Vec::new();
    let mut retained: Vec<Toolset> = Vec::with_capacity(toolsets.len());
    for toolset in toolsets {
        match toolset
            .dependencies()
            .iter()
            .find(|dependency| capabilities.get(dependency).is_none())
        {
            Some(dependency) if omit_missing => avis.push(format!(
                "toolset omitted: {} (unknown module: {dependency})",
                toolset.name()
            )),
            Some(dependency) => return Err(permanent(format!("unknown module: {dependency}"))),
            None => retained.push(toolset.clone()),
        }
    }
    let limits = ScratchpadLimits::new();
    let resolved_context: ResolvedContext = match context {
        Some(context) => context
            .resolve(std::iter::empty::<(String, String, Value)>())
            .map_err(from_toolsets)?,
        None => empty_context()?
            .resolve(std::iter::empty::<(String, String, Value)>())
            .map_err(from_toolsets)?,
    };
    let assembled = assemble(&retained, capabilities, &resolved_context, &limits);
    // Un toolset au skill réservé `rhai-pad` tombe seul : il rejoint les avis qui ouvrent la tâche
    // (amendement du 2026-12-01, (d)). Tout autre échec d'assemblage reste fatal en batch
    // (arbitrage du 2026-11-23).
    for failure in assembled.failures() {
        if matches!(failure, ::lymaille::ToolsetsError::InvalidToolset { reason, .. } if *reason == SKILL_NAME_RESERVED)
        {
            avis.push(format!("toolset omitted: {failure}"));
        } else {
            return Err(permanent(format!("toolset assembly failed: {failure}")));
        }
    }
    // Les skills des seuls toolsets présentés, lus avant que la présentation ne parte au moteur.
    let skills = SessionSkills::collect(&retained, assembled.presentation(), resolved_context.clone());
    // Le collecteur des valeurs soumises : celui de la requête de délégation quand il est donné
    // (amendement 2026-12-06, case 2/4 — `run_delegated` branche le collecteur de la requête au
    // lieu d'en construire un depuis le schéma), sinon construit ici depuis le schéma de sortie.
    let collector = match request.collector.clone() {
        Some(collector) => collector,
        None => Arc::new(
            ResultCollector::new(definition.id(), request.schema, DEFAULT_CORRECTIONS)
                .map_err(|error| permanent(format!("agent run failed: {error}")))?,
        ),
    };
    // Étape 9 : `builder(limits, presentation)` puis les enregistrements des modules natifs de
    // la nature `Sub` — le seul canal ouvert à l'hôte depuis `lymaille` 0.4.0
    // (`Presentation::with_module` est `pub(crate)` : seul `assemble` présente ; le module
    // `result` du collecteur entre donc par ce canal, origine `Host` au catalogue, comme la
    // registration de configuration de `../lymaille/interactive/assemble.rs`). Un toolset ne
    // peut porter l'un de ces noms natifs : `assemble` le refuse déjà.
    // L'enregistrement passe par `natives::register_modules` (le `#[allow]` de l'erreur amont y
    // est porté une seule fois, `src/workflow/subagent_step.sdd`, Must étape 9).
    let builder = register_modules(
        ScratchpadEngine::builder(limits, assembled.into_presentation()),
        native_registrations(host, &collector)?,
    );
    // Amendement du 2026-12-01, (c) : `session_context()` rend le contexte résolu, masqué par le
    // `Redactor` du run (clé d'API du provider).
    let builder = builder.with_registration(session_context_registration(
        resolved_context.clone(),
        Arc::new(mcp_redactor(request.api_key)),
    ));
    let engine = Arc::new(
        builder
            .build()
            .map_err(|error| permanent(format!("agent run failed: {error}")))?,
    );
    let toolset_versions: BTreeMap<String, String> = retained
        .iter()
        .map(|toolset| (toolset.name().to_owned(), toolset.version().to_string()))
        .collect();
    Ok(EngineParts {
        engine,
        collector,
        toolset_versions,
        render_cap_chars: limits.render_cap_chars(),
        skills,
        contexte: resolved_context,
        avis,
    })
}

/// Contexte de secours du step quand aucun contexte `SUBAGENT_CONTEXT_TYPE` n'est lié : vide, à
/// la clé déterministe de la session (les sessions reprises le relisent sous ce nom).
fn empty_context() -> Result<ToolsetContext, StepError> {
    ToolsetContext::new(SUBAGENT_CONTEXT_TYPE.to_owned(), ContextLevel::Session).map_err(from_toolsets)
}

/// Étape 8 : la session déterministe — `restore_session` quand elle existe (les avis de
/// provenance de `lymaille` sont transmis à l'agent, DSD `OI-8` : accepté au lot 1, pas
/// d'échec sur empreinte différente), sinon un état neuf de nature `Sub` (`Must not` : la
/// délégation, que la nature `Sub` ne porte pas).
async fn restore_or_new(
    store: &SeaSessionStore,
    session_id: &SessionId,
    engine: &Arc<ScratchpadEngine>,
    definition: &AgentDefinition,
    toolset_versions: &BTreeMap<String, String>,
    clock: &Arc<dyn ::lymaille::Clock>,
) -> Result<(SessionState, Scratchpad, Vec<String>), StepError> {
    if store.load(session_id).await.map_err(from_session)?.is_some() {
        let provenance = Provenance::new(definition.fingerprint(), toolset_versions.clone());
        let restored: RestoredSession = restore_session(store, session_id, Arc::clone(engine), &provenance)
            .await
            .map_err(from_session)?;
        return Ok(restored.into_parts());
    }
    let state = SessionState::new(
        session_id.clone(),
        AgentRef::new(definition.id(), definition.fingerprint()),
        SUBAGENT_CONTEXT_TYPE,
        toolset_versions.clone(),
        clock.now(),
    )
    .with_kind(SessionKind::Sub);
    Ok((state, Scratchpad::new(Arc::clone(engine)), Vec::new()))
}

/// Ce que requiert la construction du `TurnRunner` (étape 9) — groupée pour une signature lisible.
struct RunnerParts<'a> {
    resolved: &'a Resolved,
    session_store: SeaSessionStore,
    state: SessionState,
    pad: Scratchpad,
    sink: &'a Arc<dyn EventSink>,
    clock: &'a Arc<dyn ::lymaille::Clock>,
    /// Collecteur d'images du run (tâche 0.13.0, `./subagent_step.sdd`) : la `TurnConfig` le
    /// reçoit ; sans port d'images dans le pas, le tour dit que les images ne sont pas visibles.
    images: &'a Arc<TurnImageCollector>,
    render_cap_chars: usize,
    /// Outil `skill` du run, enregistré après `rhai_pad` (amendement du 2026-12-01, (c)).
    skill: Arc<::lymaille::SkillTool>,
    /// Prompt système rendu et masqué (`prompt_du_step`, amendement du 2026-12-03, (a)).
    prompt: String,
    /// Sauvegarde à chaque étape (`TurnConfig::with_step_save`, 0.14.0) : vrai pour un run
    /// délégué, faux pour le step de workflow.
    step_save: bool,
}

/// Étape 9 : le `TurnRunner` du principal — le store de session est lié au `subject` du
/// déclencheur, le `Redactor` connaît la clé d'API sans qu'elle n'en sorte. Le segment annonce
/// `rhai_pad` puis `skill`, dans cet ordre fixe (amendement du 2026-12-01, (d)). La compaction
/// passe par le fournisseur et le profil du step, rejeu du profil compris (amendement du 2026-12-03, (b)).
fn build_runner(
    parts: RunnerParts<'_>,
) -> Result<
    TurnRunner<DynProvider, DefaultStrategy<ProviderSummarizer<DynProvider>>, SeaSessionStore>,
    StepError,
> {
    let mut redactor = ::lymaille::Redactor::new();
    if let Some(secret) = parts.resolved.api_key.as_deref() {
        // Enregistré auprès du Redactor de la session : masqué dans toute trace produite par
        // le pad ; la valeur ne quitte jamais cet objet.
        redactor
            .add_secret(secret.to_owned())
            .map_err(|error| permanent(format!("agent run failed: {error}")))?;
    }
    let budget = parts.resolved.profile.budget(
        u64::try_from(DEFAULT_SUMMARY_PROMPT.chars().count()).unwrap_or(u64::MAX),
        u64::try_from(parts.render_cap_chars).unwrap_or(u64::MAX),
    );
    let mut turn_config = TurnConfig::new(
        Arc::clone(parts.clock),
        redactor,
        Arc::clone(parts.sink),
        CancelHandle::new(),
        budget,
    )
    .with_max_steps(MAX_INFERENCES_PER_TURN)
    .with_agent(parts.resolved.definition.id())
    // Tâche 0.13.0 (`./subagent_step.sdd`) : le même collecteur que celui des `McpEnv` des rôles
    // montés — le tour le draine après les résultats d'une itération. Le pas n'a pas de port
    // d'images : le résultat dit alors que les images ne sont pas visibles.
    .with_image_collector(Arc::clone(parts.images));
    if parts.step_save {
        // 0.14.0 (`./subagent_step.sdd`) : un run délégué depuis une conversation offre la
        // sauvegarde à chaque étape, pour que sa sous-conversation se lise dans le magasin
        // pendant qu'il travaille. Le step de workflow ne change pas.
        turn_config = turn_config.with_step_save();
    }
    let segment = SegmentContext::new(
        parts.prompt,
        vec![rhai_pad_definition(), skill_definition()],
        ModelSnapshot::new(parts.resolved.profile.model(), parts.resolved.profile.replay()),
    );
    let provider = DynProvider(Arc::clone(&parts.resolved.client));
    let strategy = DefaultStrategy::new(
        ProviderSummarizer::new(provider.clone(), parts.resolved.profile.clone()),
        parts.resolved.profile.replay(),
    );
    let mut runner = TurnRunner::new(
        provider,
        strategy,
        parts.resolved.profile.clone(),
        segment,
        parts.pad,
        parts.session_store,
        parts.state,
        turn_config,
    );
    runner.with_native_tool(parts.skill).map_err(|error| StepError {
        retryable: false,
        ..from_session(error)
    })?;
    Ok(runner)
}

/// Le moteur du run et les avis de sélection qui ouvrent la tâche (étape 7).
struct PreparedRun {
    parts: EngineParts,
    /// Noms de la restriction que la liste du contexte ne porte pas (`Selection::ignored()`).
    avis: Vec<String>,
}

/// Étape 7 complète (amendement DEC-32) : contexte lié `SUBAGENT_CONTEXT_TYPE` relu sous le sujet
/// du déclencheur, toolsets sélectionnés par `select_toolsets` et relus actifs par nom (« unknown
/// toolset » sinon), `check_grants` sur les DÉPENDANCES de chaque toolset (droit réservé à l'admin
/// refusé avant tout tour, nommant le module — la liste réservée vaut `upstream.reserved_names()`,
/// amendement du 2026-12-06, plus la liste brute `raw_admin_only_modules()` selon le propriétaire
/// du toolset, amendement du 2026-12-12, issue #118), registre `Capabilities` (capacités
/// compilées de l'hôte, clients amont par `upstream.apply`, `resources` sous le `WriteScope` du
/// run, modules des rôles MCP montés par `mount_context_roles`), puis assemblage et moteur. Les
/// noms hors liste de la restriction ne sont qu'un avis, jamais un ajout ni un échec
/// (`Selection::ignored()`, DEC-16).
async fn prepare_run(
    step: &SubagentStep,
    resolved: &Resolved,
    host: &ModuleHost<'_>,
    request: &RunRequest<'_>,
) -> Result<PreparedRun, StepError> {
    // Le contexte du run : lié sous `SUBAGENT_CONTEXT_TYPE` pour un step de workflow
    // (`ContextSource::SubagentType`), donné par la requête pour un run délégué
    // (`ContextSource::Given`, amendement 2026-12-06, case 2/4). Sa liste est la source des
    // toolsets du run, que la définition peut seulement restreindre (`select_toolsets`,
    // DEC-16/DEC-32) ; ses rôles sont montés en clients MCP (DSD `DEC-27`, `DEC-20`).
    let context: Option<ToolsetContext> = match request.context_source {
        ContextSource::SubagentType => resolved
            .stores
            .contexts()
            .get_context(SUBAGENT_CONTEXT_TYPE)
            .await
            .map_err(from_toolsets)?,
        ContextSource::Given(context) => context.clone(),
    };
    // Issue #116 (DSD `DEC-36`) : la liste du contexte stocké est complétée par les ajouts de
    // l'hôte pour le sujet du run, **avant** la restriction — mêmes règles que l'assemblage
    // (`../lymaille/interactive/assemble.sdd`) : un nom ajouté introuvable est ignoré avec un avis,
    // un nom refusé par l'hôte est signalé, et une panne de l'hôte échoue le run. Aucun contexte
    // stocké (session sans lien) : aucun appel à l'hôte.
    let mut added: Vec<String> = Vec::new();
    let mut refused: Vec<String> = Vec::new();
    let context = match context {
        Some(context) => {
            let context_name = context.name().to_owned();
            let (completed, names_added, names_refused) =
                complete_context_toolsets(context, &context_name, &resolved.caller, step.deps.host.as_ref())
                    .await
                    .map_err(|error| from_lymaille(&error))?;
            added = names_added;
            refused = names_refused;
            Some(completed)
        }
        None => None,
    };
    let empty = empty_context()?;
    let selection = select_toolsets(context.as_ref().unwrap_or(&empty), &resolved.definition);
    let mut toolsets: Vec<Toolset> = Vec::new();
    // Défense en profondeur (issue #116) : un nom refusé par l'hôte (vide/blank) est signalé comme
    // un nom ajouté introuvable, jamais abandonné en silence.
    let mut added_avis: Vec<String> = refused
        .into_iter()
        .map(|name| format!("restricted toolset not listed by the context: {name}"))
        .collect();
    for name in selection.names() {
        match resolved
            .stores
            .toolsets()
            .get_active(name)
            .await
            .map_err(from_toolsets)?
        {
            Some(toolset) => toolsets.push(toolset),
            // Un nom ajouté par l'hôte et introuvable en base est ignoré avec un avis, jamais un
            // échec (issue #116, DSD `DEC-36`) ; un nom du contexte introuvable échoue.
            None if added.contains(name) => {
                added_avis.push(format!("restricted toolset not listed by the context: {name}"));
            }
            None => {
                return Err(permanent(format!("unknown toolset: {name}")));
            }
        }
    }
    // Les noms de la restriction que la liste du contexte ne porte pas : un avis, jamais un
    // ajout ni un échec (`Selection::ignored()`, DEC-16).
    let restriction_avis: Vec<String> = selection
        .ignored()
        .iter()
        .map(|name| format!("restricted toolset not listed by the context: {name}"))
        .collect();
    // Défense en profondeur (amendement DEC-32) : le droit d'accord se lit sur les DÉPENDANCES
    // des toolsets — un réservé à l'admin refusé à un non-admin échoue le step avant tout tour,
    // nommant le module. Amendement du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste
    // brute `raw_admin_only_modules()` s'ajoute selon le propriétaire du toolset, lu par
    // `classify(nom)` — pour un toolset `Private` ou de nom refusé, jamais pour un `G_…` ni un
    // `H_…` (même règle que l'étape 4 bis de `../lymaille/interactive/assemble.sdd`).
    for toolset in &toolsets {
        let dependencies: Vec<String> = toolset.dependencies().iter().cloned().collect();
        let brut = if matches!(classify(toolset.name()), Ok(IdKind::Catalog | IdKind::Host)) {
            Vec::new()
        } else {
            raw_admin_only_modules()
        };
        let mut reserved: Vec<&str> = step.admin_only.clone();
        reserved.extend(brut.iter().map(String::as_str));
        check_grants(&resolved.caller, &dependencies, &reserved).map_err(|error| from_lymaille(&error))?;
    }
    let mut capabilities = base_capabilities(host)?;
    // Noms réservés à la garde de collision (`./mcp_mount.sdd`, étape 0) : ceux du registre
    // des capacités et ceux des modules natifs de la nature `Sub` — `result` y figure, que
    // `assemble_and_engine` enregistre ensuite sur le moteur.
    let mut taken_names: Vec<String> = capabilities.modules().map(|(name, _)| name.to_owned()).collect();
    taken_names.extend(
        native_modules(AgentKind::Sub, false, false)
            .iter()
            .map(|native| (*native.name()).to_owned()),
    );
    // Amendement du 2026-12-01 (b) : les modules de Memory sont réservés explicitement, en plus
    // de la table native ci-dessus.
    taken_names.extend(MEMORY_MODULE_NAMES.iter().map(|name| (*name).to_owned()));
    let taken: Vec<&str> = taken_names.iter().map(String::as_str).collect();
    // Politique du `forward` sans jeton (case 3/4 (c), DSD `DEC-5` (e)) : un step de workflow
    // (`SubagentType`) reste fatal ; un run délégué (`Given`) retire le rôle d'une trace.
    let policy = match request.context_source {
        ContextSource::SubagentType => ForwardPolicy::Fatal,
        ContextSource::Given(_) => ForwardPolicy::Drop,
    };
    let mounted =
        mount_context_roles(host, resolved, context.as_ref(), request.token, policy, &taken).await?;
    for (role, module) in mounted {
        let Some(next) = capabilities.with_module(&role, Arc::new(module)) else {
            return Err(permanent(format!("mcp role name collides with a module: {role}")));
        };
        capabilities = next;
    }
    let mut parts = assemble_and_engine(
        host,
        &resolved.definition,
        &toolsets,
        &capabilities,
        context.as_ref(),
        request,
    )?;
    let mut avis = restriction_avis;
    avis.extend(added_avis);
    avis.append(&mut parts.avis);
    Ok(PreparedRun { parts, avis })
}

/// Source du contexte de toolsets d'un run d'agent (amendement 2026-12-06, cases 1/4 et 2/4) :
/// le contexte lié `SUBAGENT_CONTEXT_TYPE` pour un step de workflow, ou le contexte que la requête
/// de délégation donne.
enum ContextSource {
    /// Lecture du contexte lié `SUBAGENT_CONTEXT_TYPE` sous le sujet du déclencheur — le
    /// comportement du step de workflow, inchangé par l'extraction.
    SubagentType,
    /// Contexte **stocké** donné par la requête de délégation (`run_delegated`, case 2/4) —
    /// `None` pour une session parente sans contexte lié (issue #116) : le step ne complète
    /// jamais un contexte absent et ne questionne pas l'hôte.
    Given(Option<ToolsetContext>),
}

/// Entrées propres à un run d'agent, partagées par [`prepare_run`] et [`assemble_and_engine`]
/// (amendement 2026-12-06, cases 1/4 et 2/4) : la source du contexte, le schéma de sortie, le
/// secret du provider, le jeton interactif et — pour un run délégué — le collecteur de la requête.
/// Regroupées dans un struct pour rester sous la limite d'arguments du harnais
/// (`clippy::too_many_arguments`, deny).
struct RunRequest<'a> {
    /// Source du contexte de toolsets — lié (`SubagentType`) pour un step de workflow, donné
    /// (`Given`) pour un run délégué.
    context_source: &'a ContextSource,
    /// Schéma de sortie du sous-agent : le collecteur de repli se construit depuis lui.
    schema: &'a Value,
    /// Secret du provider, pour le masquage (`Redactor`) du contexte de session.
    api_key: Option<&'a Zeroizing<String>>,
    /// Jeton interactif de la requête de délégation (case 3/4) : passé en `interactive_token` au
    /// montage des rôles MCP en auth `forward`. `None` pour un step de workflow.
    token: Option<&'a Zeroizing<String>>,
    /// Collecteur de la requête de délégation (case 2/4) ; `None` en construit un depuis `schema`.
    collector: Option<Arc<ResultCollector>>,
}

/// Run d'agent partagé par `run` (step de workflow) et `run_delegated` (délégation de session) —
/// extraction de l'amendement 2026-12-06 (case 1/4) : tout ce que [`SubagentStep::run_agent`]
/// (étapes 3 à 11) reçoit de plus que la méthode elle-même. `run` construit un `AgentRun` de
/// [`ContextSource::SubagentType`], sans jeton ni collecteur, et rend le même résultat qu'avant.
struct AgentRun {
    /// Nom du sous-agent à résoudre et assembler.
    agent: String,
    /// `subject` du principal — le principal est reconstruit depuis la table des utilisateurs sous
    /// ce sujet à chaque run (droits relus, jamais mis en cache).
    subject: String,
    /// Sujet « déclencheur » porté par le [`ModuleHost`] (stores et module `resources`).
    trigger: String,
    /// Tâche du run, ouverte des avis de provenance et de sélection le cas échéant.
    task: String,
    /// Identifiant de session du run (déterministe pour un step de workflow, donné par la requête
    /// pour un run délégué).
    session_id: SessionId,
    /// Clés d'idempotence du journal d'écritures du run.
    scope: WriteScope,
    /// Source du contexte de toolsets.
    context_source: ContextSource,
    /// Jeton interactif optionnel — passé en `interactive_token` au montage des rôles MCP en auth
    /// `forward` (case 3/4) ; `None` pour un step de workflow.
    token: Option<Zeroizing<String>>,
    /// Annulation coopérative du run (celle de la requête pour un run délégué).
    cancel: CancelHandle,
    /// Budget de tours du run batch.
    max_turns: u32,
    /// Plafond en secondes du run (annulation coopérative).
    max_secs: u64,
    /// Collecteur de la requête de délégation ; `None` pour un step de workflow, qui en construit
    /// un depuis le schéma de sortie.
    collector: Option<Arc<ResultCollector>>,
    /// Sauvegarde à chaque étape offerte au runner (`TurnConfig::with_step_save`, 0.14.0,
    /// `./subagent_step.sdd`) : vrai pour un run **délégué** depuis une conversation, pour que sa
    /// sous-conversation soit lisible dans le magasin pendant qu'il travaille ; faux pour le step
    /// de workflow, dont le comportement ne change pas.
    step_save: bool,
}

/// Requête d'un run délégué d'un sous-agent (amendement 2026-12-06, case 2/4, DSD
/// `miryad-core/delegation-sessions` `FR-1`, `FR-2`) : ce que `./../lymaille/driver/launcher.sdd`
/// adapte d'une `LaunchRequest` de `lymaille` pour appeler [`SubagentStep::run_delegated`].
pub(crate) struct DelegatedRun {
    /// Nom du sous-agent, tel que la définition de l'agent principal le déclare.
    pub(crate) agent: String,
    /// Tâche confiée au sous-agent — entrée du run : jamais dans une erreur ni une trace.
    pub(crate) task: String,
    /// Sujet de la session dont procède la délégation — le principal est reconstruit sous ce sujet
    /// (jamais plus de droits que l'utilisateur, `FR-2`).
    pub(crate) subject: String,
    /// Identifiant de session du sous-agent : neuf, ou la session sauvegardée à reprendre selon
    /// `resumed`.
    pub(crate) session_id: SessionId,
    /// Session parente (celle de l'agent principal) — `run_key` du journal d'écritures.
    pub(crate) parent: SessionId,
    /// Contexte **stocké** donné de la session — `None` pour une session sans contexte lié
    /// (issue #116 : le step complète lui-même un contexte stocké reçu pour le sujet du run, et
    /// ne questionne jamais l'hôte sans contexte stocké).
    pub(crate) context: Option<ToolsetContext>,
    /// Jeton interactif optionnel du tour — passé en `interactive_token` au montage des rôles MCP
    /// en auth `forward` (case 3/4), jamais dans une trace.
    pub(crate) token: Option<Zeroizing<String>>,
    /// Annulation de la requête de délégation (un enfant de celle de l'appelant).
    pub(crate) cancel: CancelHandle,
    /// Collecteur de la requête : c'est lui que le moteur conclut, au lieu d'un collecteur construit
    /// depuis le schéma.
    pub(crate) collector: Arc<ResultCollector>,
}

#[async_trait::async_trait]
impl MiryadWorkflowStep for SubagentStep {
    fn kind(&self) -> &'static str {
        "subagent"
    }

    async fn run(
        &self,
        run: &RunInfo,
        config: Value,
        _inputs: HashMap<String, Value>,
    ) -> Result<Value, StepError> {
        // ── 1. config (validation pure, aucun accès) ──
        let cfg: SubagentConfig = serde_json::from_value(config).map_err(invalid)?;
        validate(&cfg, self.max_secs_ceiling)?;
        let max_secs = cfg.max_secs.unwrap_or(DEFAULT_MAX_SECS);
        let max_turns = cfg.max_turns.unwrap_or(DEFAULT_BATCH_MAX_TURNS);

        // ── 2. identité du déclencheur — jamais de repli (DSD FR-10) ──
        let trigger = run
            .trigger
            .clone()
            .ok_or_else(|| permanent("subagent step requires a trigger identity"))?;

        // ── 3 à 11. run partagé (amendement 2026-12-06, case 1/4) : contexte lié
        // `SUBAGENT_CONTEXT_TYPE` (`ContextSource::SubagentType`), sans jeton ni collecteur — le
        // comportement du step de workflow, inchangé par l'extraction. ──
        let outcome = self
            .run_agent(AgentRun {
                agent: cfg.agent,
                subject: trigger.clone(),
                trigger,
                task: cfg.task,
                session_id: SessionId::new(session_name(run)).ok_or_else(|| {
                    permanent("the deterministic session name is not a valid session identifier")
                })?,
                scope: WriteScope {
                    run_key: run.run_key.clone(),
                    step_key: run.step_id.clone(),
                },
                context_source: ContextSource::SubagentType,
                token: None,
                cancel: CancelHandle::new(),
                max_turns,
                max_secs,
                collector: None,
                // 0.14.0 (`./subagent_step.sdd`) : le step de workflow ne change pas — pas de
                // sauvegarde à chaque étape, seule la sauvegarde de fin de tour.
                step_save: false,
            })
            .await?;
        outcome_to_result(&outcome)
    }
}
#[cfg(test)]
mod tests;
