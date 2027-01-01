//! Exécuteur de script Rhai sans boucle d'inférence (`src/lymaille/script_runner.sdd`).
//!
//! Fonction de bibliothèque seule : aucune route, aucun outil MCP, aucun cache. Le script est fourni
//! par l'hôte (`DEC-5`) et s'exécute sous l'identité de celui qui le regarde, à droits bornés par le
//! **type du contexte** (colonne `script_grants`, `lymaille#DEC-28`) intersectée avec le principal
//! relu à chaque appel de module (`FR-4`, `FR-5`). Les modules montés sont exactement ceux de
//! l'assemblage de session restreints aux droits : `resources` (avec écritures, sans journal), les
//! modules d'hôte nommés, les modules amont `prometheus`, `loki` et `diag` nommés **et** dont un
//! client est fourni (amendement 2026-12-16, DSD `lymaille#DEC-38` et `dashboards#DEC-7`) et les
//! rôles MCP des toolsets accordés — ni les modules natifs de
//! `lymaille`, ni `fs`/`shell`, ni la configuration (DSD `DEC-3` révisé, `OI-5`). Le moteur est un
//! `rhai::Engine` dédié (`DEC-6`) qui évalue sur un thread dédié — le pont
//! `vynil_core::rt::block_on` des modules enrobés l'exige — sous plafonds de durée, d'opérations et
//! de taille (`FR-7`).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rhai::{Dynamic, Engine, EvalAltResult};
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};
use serde_json::Value as JsonValue;
use vynil_core::cancel::{self, CancelToken};
use zeroize::Zeroizing;

use ::lymaille::{
    Clock, ContextStore as _, EventSink, McpEnv, McpRetryPolicy, NullSink, SessionId, SystemClock, Toolset,
    ToolsetContext, ToolsetStore as _,
};

use crate::lymaille::definitions::{catalog_context, context_type, user_context};
use crate::lymaille::error::LymailleError;
use crate::lymaille::host::{LymailleHost, SharedHost};
use crate::lymaille::host_module::{HostCall, HostModules, HostSelect, mount_host_modules};
// Amendement 2026-12-16 (DSD `lymaille#DEC-38`, `dashboards#DEC-7`) : la politique des modules
// amont scriptés se compare à `HostAccess::AdminOnly` — même `any` que `script_module`.
#[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
use crate::lymaille::host_module::HostAccess;
use crate::lymaille::identity::{CallerPrincipal, IdKind, caller_of, classify};
use crate::lymaille::install_crypto_provider;
use crate::lymaille::interactive::assemble::{role_requirements, toolset_context_roles};
use crate::lymaille::mcp_mount::{McpConnectorFactory, MountDeps, RmcpConnectorFactory, mount_role};
use crate::lymaille::resource_module::{ResourceRegistry, dynamic_to_json, resources_module};
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::db_text;
use crate::lymaille::upstream::UpstreamModules;

/// Limites d'une exécution (`Must`, arbitrage du 2026-11-11, DSD `scripts-hote#FR-7`) : durée,
/// opérations Rhai et taille sérialisée du résultat. `Default` = 5 s, 1 000 000 opérations,
/// 256 KiB ; l'application les relève ou les resserre. Un dépassement est une erreur typée,
/// jamais une troncature silencieuse (`AC-5`).
#[derive(Debug, Clone)]
pub struct ScriptLimits {
    /// Durée maximale de l'évaluation : au-delà, la progression coupe (`ScriptTimeout`).
    pub max_duration: Duration,
    /// Plafond d'opérations Rhai (`ScriptOperationLimit`).
    pub max_operations: u64,
    /// Taille sérialisée maximale du résultat (`ScriptResultTooLarge`) ; ramenée aussi aux
    /// plafonds de chaîne, de tableau et de table de l'`Engine`.
    pub max_result_bytes: usize,
}

impl Default for ScriptLimits {
    fn default() -> Self {
        Self {
            max_duration: Duration::from_secs(5),
            max_operations: 1_000_000,
            max_result_bytes: 256 * 1024,
        }
    }
}

/// Ce que l'application fournit à l'exécuteur (`Must`) : ce que regroupe `AssembleDeps` pour le
/// montage — connexion, registres, hôte optionnel, secrets, coutume des connecteurs MCP et
/// horloge. Aucun hub d'événements : le script n'émet pas d'événements de session, les modules
/// MCP montés versent dans un puits (`NullSink`).
pub struct ScriptDeps {
    /// Connexion à la base de l'application (identité, type du contexte, module des ressources).
    pub db: DatabaseConnection,
    /// Registre des entités lues et écrites par les scripts (`../resource_module.rs`).
    pub readers: Arc<ResourceRegistry>,
    /// Registre des modules d'hôte enregistrés (`../host_module.rs`) : seuls ceux que
    /// `script_grants.modules` nomme sont montés. `Default` est vide.
    pub host_modules: Arc<HostModules>,
    /// Résolveur des références d'authentification des serveurs (`../secret.rs`).
    pub secrets: Arc<dyn SecretResolver>,
    /// Horloge des environnements MCP montés.
    pub clock: Arc<dyn Clock>,
    /// Hôte applicatif optionnel (DSD `lymaille#DEC-27`) : contextes `H_…` et décisions MCP.
    pub host: Option<SharedHost>,
    /// Couture des connecteurs MCP : [`RmcpConnectorFactory`] en production. Traité `pub(crate)`
    /// comme dans `AssembleDeps` : la couture n'est pas une surface publique, les tests injectent
    /// un espion.
    pub(crate) mcp: Arc<dyn McpConnectorFactory>,
    /// Modules amont `prometheus`, `loki` et `diag` fournis par l'application
    /// (`../upstream.rs`, amendement 2026-12-16, DSD `lymaille#DEC-38` et `dashboards#DEC-7`) :
    /// par défaut aucun client — sans [`Self::with_upstream`], aucun module amont n'est monté
    /// dans les scripts (comportement inchangé).
    pub upstream: Arc<UpstreamModules>,
}

impl ScriptDeps {
    /// Construit les dépendances de production : fabrique `rmcp` et horloge système, sans hôte
    /// (l'application ajoute `host` par construction des champs, comme pour `AssembleDeps`).
    #[must_use]
    pub fn new(
        db: DatabaseConnection,
        readers: Arc<ResourceRegistry>,
        host_modules: Arc<HostModules>,
        secrets: Arc<dyn SecretResolver>,
    ) -> Self {
        Self {
            db,
            readers,
            host_modules,
            secrets,
            clock: Arc::new(SystemClock::new()),
            host: None,
            mcp: Arc::new(RmcpConnectorFactory),
            upstream: Arc::default(),
        }
    }

    /// Les modules amont de l'application (amendement 2026-12-16, DSD `lymaille#DEC-38`,
    /// `dashboards#DEC-7`) : un module `prometheus`, `loki` ou `diag` est monté dans un script
    /// si et seulement si `script_grants.modules` le nomme **et** que le client correspondant
    /// est fourni ici. Sans appel, aucun client : comportement inchangé, aucun appelant
    /// existant de [`Self::new`] ne change.
    #[must_use]
    pub fn with_upstream(mut self, upstream: Arc<UpstreamModules>) -> Self {
        self.upstream = upstream;
        self
    }
}

/// Exécuteur de scripts d'hôte (`FR-4`) : sans état, sans cache — même texte et deux sujets
/// donnent chacun le résultat de **leur** principal.
pub struct ScriptRunner {
    deps: ScriptDeps,
}

impl ScriptRunner {
    /// L'exécuteur branché sur les dépendances de montage.
    #[must_use]
    pub fn new(deps: ScriptDeps) -> Self {
        Self { deps }
    }

    /// Stores `SeaORM` liés au `subject` (base, hôte éventuel) — la même fabrique qu'à l'assemblage.
    fn stores_for(&self, subject: &str) -> LymailleStores {
        match &self.deps.host {
            Some(host) => {
                LymailleStores::new(self.deps.db.clone(), subject.to_owned()).with_host(Arc::clone(host))
            }
            None => LymailleStores::new(self.deps.db.clone(), subject.to_owned()),
        }
    }

    /// Exécute le script `source` sous l'identité du `subject`, dans le contexte `context`, sous
    /// `limits`. Le `token` n'est transmis qu'à `build_auth` (auth `forward`) et disparaît avec
    /// l'appel.
    ///
    /// # Errors
    ///
    /// - `LymailleError::UnknownSubject` : `subject` sans compte local.
    /// - `LymailleError::Forbidden` : contexte ou type absent, sans version active, ou
    ///   `script_grants` illisible — ou une référence de type hors `G_…`, un type privé qui
    ///   n'apporte aucun droit (amendement 0.11.0, `DEC-39`) (`"script grants unavailable"`) ;
    ///   rôle **requis** refusé
    ///   (`"mcp server unavailable"`) ; module amont `AdminOnly` pour un spectateur non admin ou
    ///   en collision avec un module d'hôte du même nom (`"upstream module unavailable"`,
    ///   amendement 2026-12-16).
    /// - `LymailleError::ScriptTimeout` / `ScriptOperationLimit` / `ScriptResultTooLarge` :
    ///   dépassements typés (`AC-5`).
    /// - `LymailleError::ScriptFailed` : le script a échoué — message Rhai sans le source, sans
    ///   ligne, sans jeton ni URL.
    /// - `LymailleError::Store` / `Config` / `InvalidDefinition` : pannes des lectures de
    ///   résolution et du montage, comme à l'assemblage.
    pub async fn run(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        limits: &ScriptLimits,
        token: Option<Zeroizing<String>>,
    ) -> Result<JsonValue, LymailleError> {
        // Un jeton jamais annulé : `run` garde son comportement d'avant #71 et il n'y a qu'une
        // seule implémentation (amendement du 2026-11-13, issue #71).
        self.run_cancellable(context, subject, source, limits, token, &CancelToken::new())
            .await
    }

    /// Même contrat que [`Self::run`], plus l'annulation par `cancel` (amendement du 2026-11-13,
    /// issue #71) : le crochet `on_progress` rend aussi la main quand le jeton est annulé et un
    /// [`vynil_core::cancel::scope`] est posé dans la fermeture du thread d'évaluation — le jeton
    /// courant est un `thread_local` — pour que `sleep` (remplacé sur l'`Engine` dédié par une
    /// attente par tranches, le `sleep` natif de Rhai n'étant pas interruptible) et les ponts
    /// `block_on` des modules observent l'annulation. Une annulation rend `ScriptCancelled`,
    /// distincte de `ScriptTimeout`, jamais un résultat partiel ; un jeton déjà annulé avant le
    /// démarrage rend `ScriptCancelled` sans qu'aucun module n'ait été appelé.
    ///
    /// # Errors
    ///
    /// Les mêmes que [`Self::run`], plus :
    ///
    /// - `LymailleError::ScriptCancelled` : le jeton a été annulé (avant le démarrage ou en cours
    ///   d'évaluation).
    pub async fn run_cancellable(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        limits: &ScriptLimits,
        token: Option<Zeroizing<String>>,
        cancel: &CancelToken,
    ) -> Result<JsonValue, LymailleError> {
        if cancel.is_cancelled() {
            // Rien n'est monté, aucun module appelé : l'annulation précède tout.
            return Err(LymailleError::ScriptCancelled);
        }
        install_crypto_provider();
        // Étape 1 : le principal, relu à l'appel (`../identity.rs`). Les modules relisent le leur
        // à chaque appel (enrobage `host_module`, `resources_module`) : aucun principal en cache.
        let caller = caller_of(&self.deps.db, subject).await?;
        let stores = self.stores_for(subject);
        // Étape 2 : contexte puis type, comme à l'étape 4 de `assemble_session` ; la version
        // active du type fournit `script_grants` (échec fermé : aucun droit sans type).
        let (context_object, grants) = resolve_grants(
            &self.deps.db,
            &stores,
            &caller,
            context,
            self.deps.host.as_deref(),
        )
        .await?;
        // Étape 3 : les modules montés, et seulement ceux-là.
        let mut engine = Engine::new();
        // Amendement du 2026-12-12 (issue #120, ./script_runner.sdd `Must` étape 3 bis) : le
        // moteur n'accède ni au système de fichiers ni aux sorties du processus — le résolveur
        // par défaut de Rhai lit des fichiers `.rhai` et `print`/`debug` écrivent sur stdout ;
        // le résolveur factice refuse tout `import` et les deux gestionnaires jettent le texte.
        // Les modules montés restent joignables par leur nom qualifié, sans `import`.
        engine.set_module_resolver(rhai::module_resolvers::DummyModuleResolver::new());
        engine.on_print(|_texte: &str| {});
        engine.on_debug(|_texte: &str, _source: Option<&str>, _pos: rhai::Position| {});
        // Script : écritures ouvertes (`DEC-3` révisé), `scope = None` — aucun journal (`./resource_module.sdd`).
        let resources = resources_module(
            Arc::clone(&self.deps.readers),
            self.deps.db.clone(),
            subject.to_owned(),
            None,
        );
        let _registered = engine.register_static_module("resources", Arc::new(resources));
        // Noms déjà accordés, pour la garde de collision de `../mcp_mount.rs`.
        let mut disabled: Vec<String> = vec!["resources".to_owned()];
        // Amendement 2026-12-16 (DSD `lymaille#DEC-38`, `dashboards#DEC-7`) : les modules amont
        // `prometheus`, `loki` et `diag` nommés par `script_grants.modules` et dont un client est
        // fourni — avant les modules d'hôte, dont un du même nom ne remplace jamais un amont.
        #[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
        self.mount_upstream_modules(&mut engine, &caller, &grants.modules, &mut disabled)?;
        for (name, module) in mount_host_modules(
            &self.deps.host_modules,
            self.deps.db.clone(),
            &HostCall::new(subject),
            HostSelect::Named(&grants.modules),
        ) {
            let _registered = engine.register_static_module(name, Arc::new(module));
            disabled.push((*name).to_owned());
        }
        let toolsets = load_granted_toolsets(&stores, &grants.toolsets).await?;
        self.mount_mcp_roles(McpMountArgs {
            engine: &mut engine,
            caller: &caller,
            context,
            context_object: &context_object,
            toolsets: &toolsets,
            token: token.as_ref(),
            disabled: &mut disabled,
        })
        .await?;
        // Étape 4 : plafonds de l'`Engine` dédié et évaluation sur un thread dédié (le pont
        // `block_on` des modules enrobés l'exige ; le runtime tokio n'est pas bloqué).
        engine.set_max_operations(limits.max_operations);
        engine.set_max_string_size(limits.max_result_bytes);
        engine.set_max_array_size(limits.max_result_bytes);
        engine.set_max_map_size(limits.max_result_bytes);
        let deadline = Instant::now()
            .checked_add(limits.max_duration)
            .unwrap_or_else(Instant::now);
        let jeton_progress = cancel.clone();
        engine.on_progress(move |_operations: u64| {
            // L'annulation prime sur le délai : une seule main rendue, un seul résultat typé.
            if jeton_progress.is_cancelled() {
                return Some(Dynamic::from(SCRIPT_CANCELLED));
            }
            (Instant::now() >= deadline).then(|| Dynamic::from("script time limit reached"))
        });
        // Le `sleep` natif de Rhai est un `std::thread::sleep` non interruptible : l'`Engine`
        // dédié le remplace par une attente par tranches qui observe le jeton (issue #71).
        let jeton_sommeil = cancel.clone();
        engine.register_fn("sleep", move |seconds: i64| -> Result<(), Box<EvalAltResult>> {
            sleep_cancellable(&jeton_sommeil, seconds)
        });
        let script = source.to_owned();
        let jeton_eval = cancel.clone();
        let evaluation =
            tokio::task::spawn_blocking(move || cancel::scope(&jeton_eval, || engine.eval(&script))).await;
        let cancelled = cancel.is_cancelled();
        match evaluation {
            // Panic du thread d'évaluation (y compris d'une closure de module) : confiné, message
            // fixe, le thread appelant ne panique jamais.
            Err(panic) => {
                tracing::warn!("lymaille script runner: evaluation thread failed: {panic}");
                Err(LymailleError::ScriptFailed(
                    "script evaluation thread failed".to_owned(),
                ))
            }
            // Le jeton a été annulé : pas de résultat, même partiel (`ScriptCancelled`).
            Ok(Ok(_)) if cancelled => Err(LymailleError::ScriptCancelled),
            Ok(Ok(rendered)) => render_value(&rendered, limits),
            Ok(Err(error)) => Err(script_error(*error, cancelled)),
        }
    }

    /// Montée des rôles MCP des toolsets accordés, **identique à l'étape 3 de
    /// `assemble_session`** : mêmes `role_requirements`, mêmes `toolset_context_roles`, même
    /// `mount_role`, même politique (requis refusé → échec ; optionnel refusé — message exact
    /// `"mcp server unavailable"` → omis ; autres erreurs → fatal). Le `Redactor` porte le jeton
    /// forward pour la traçabilité du refus ; le jeton n'est jamais monté ni tracé.
    async fn mount_mcp_roles(&self, args: McpMountArgs<'_>) -> Result<(), LymailleError> {
        let McpMountArgs {
            engine,
            caller,
            context,
            context_object,
            toolsets,
            token,
            disabled,
        } = args;
        let stores = self.stores_for(&caller.subject);
        let (required, optional) = role_requirements(toolsets, &stores).await?;
        let bindings = toolset_context_roles(context_object);
        let mut redactor = ::lymaille::Redactor::default();
        if let Some(secret) = token {
            // Une valeur trop courte pour être masquée est ignorée, comme à l'assemblage.
            let _added = redactor.add_secret(secret.to_string());
        }
        let redactor = Arc::new(redactor);
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let session = SessionId::new("lymaille-script")
            .ok_or_else(|| LymailleError::Config("the script session label must be non-empty".to_owned()))?;
        let mounts = MountDeps {
            db: &self.deps.db,
            secrets: &self.deps.secrets,
            host: self.deps.host.as_ref(),
            mcp: self.deps.mcp.as_ref(),
            // 0.14.0 (`../host.sdd`) : un script porte la même étiquette de session que ses
            // `McpEnv` — l'hôte y rattache sa décision.
            session: session.as_str(),
        };
        for role in required.iter().chain(optional.iter()) {
            let is_required = required.contains(role);
            let registered: Vec<&str> = disabled.iter().map(String::as_str).collect();
            let env = McpEnv::new(
                Arc::clone(&redactor),
                Arc::clone(&sink),
                Arc::clone(&self.deps.clock),
                session.clone(),
                McpRetryPolicy::default(),
            );
            match mount_role(
                &mounts,
                caller,
                context,
                role,
                bindings.get(role.as_str()).map(String::as_str),
                token,
                &registered,
                env,
            )
            .await
            {
                Ok(module) => {
                    // `lymaille` 0.4.0 (`DEC-32`) : `mount_role` rend le `rhai::Module` du rôle.
                    let _registered = engine.register_static_module(role.as_str(), Arc::new(module));
                    disabled.push(role.clone());
                }
                Err(LymailleError::Forbidden(message))
                    if !is_required && message == "mcp server unavailable" => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Montage des modules amont scriptés (amendement 2026-12-16, DSD `lymaille#DEC-38`,
    /// `dashboards#DEC-7`) : pour chaque nom de `script_grants.modules`, le module Rhai et la
    /// politique de l'hôte rendus par [`UpstreamModules::script_module`] (`../upstream.rs`). Un
    /// nom sans client fourni est sans effet ; `feeds` n'est jamais monté par ce chemin. La
    /// politique est lue **une fois** sur le principal de l'étape 1 (`OI-16` : aucune
    /// revalidation par appel) : `AdminOnly` pour un spectateur non admin fait échouer `run`
    /// avant toute évaluation. Un module d'hôte du même nom ne remplace jamais un module amont
    /// fourni — échec fermé, comme à l'assemblage.
    #[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
    fn mount_upstream_modules(
        &self,
        engine: &mut Engine,
        caller: &CallerPrincipal,
        modules: &BTreeSet<String>,
        disabled: &mut Vec<String>,
    ) -> Result<(), LymailleError> {
        for name in modules {
            let Some((module, access)) = self.deps.upstream.script_module(name) else {
                // Nommé sans client : sans effet.
                continue;
            };
            if access == HostAccess::AdminOnly && !caller.is_admin {
                return Err(upstream_unavailable());
            }
            if self.deps.host_modules.get(name).is_some() {
                // Échec fermé : un `HostModule` de l'hôte nommé comme un amont fourni ne le
                // remplace pas (même refus qu'à l'assemblage, message propre au script).
                return Err(upstream_unavailable());
            }
            let _registered = engine.register_static_module(name.as_str(), Arc::new(module));
            disabled.push(name.clone());
        }
        Ok(())
    }
}

/// Les droits du script : `script_grants` de la version **active** du type du contexte, jamais un
/// brouillon, et le contexte lui-même (pour les liaisons rôle → serveur).
struct Grants {
    toolsets: Vec<String>,
    modules: BTreeSet<String>,
}

/// Les paramètres de la montée MCP — groupés en structure privée pour rester sous la limite de
/// sept arguments du harnais (`tooling.sdd`), sans `allow` hors spec.
struct McpMountArgs<'a> {
    engine: &'a mut Engine,
    caller: &'a CallerPrincipal,
    context: &'a str,
    context_object: &'a ToolsetContext,
    toolsets: &'a [Toolset],
    token: Option<&'a Zeroizing<String>>,
    disabled: &'a mut Vec<String>,
}

/// Texte fixe de l'échec fermé : aucun droit sans type lisible (`Must`).
fn grants_unavailable() -> LymailleError {
    LymailleError::Forbidden("script grants unavailable".to_owned())
}

/// Texte fixe du refus des modules amont scriptés (amendement 2026-12-16, `Must`) : politique
/// `AdminOnly` pour un spectateur non admin, ou collision avec un module d'hôte du même nom.
#[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
fn upstream_unavailable() -> LymailleError {
    LymailleError::Forbidden("upstream module unavailable".to_owned())
}

/// Erreur d'un store de définitions (`ToolsetsError`) — même traduction qu'à l'assemblage.
fn from_toolsets(error: ::lymaille::ToolsetsError) -> LymailleError {
    match error {
        ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
        other => LymailleError::InvalidDefinition(other.to_string()),
    }
}

/// Étape 2 : le contexte est résolu comme à l'étape 4 de `assemble_session` — privé de l'appelant,
/// `G_…` du catalogue ou `H_…` de l'hôte, jamais celui d'un autre (`SeaContextStore`) — puis ses
/// droits : pour un `G_…`/privé, sa référence de type, lue sur la **ligne** de ce contexte (la
/// colonne `context_type` de la table d'origine ; `ToolsetContext` ne la porte pas) et la version
/// active de ce type, dont le `script_grants` doit se lire : contexte ou type absent, sans active,
/// ou grants illisible → l'échec fermé du `Must`. Amendement 0.11.0 (DSD `DEC-39`) : seule une
/// référence de type en `G_…` désigne un type du catalogue — tout autre nom est un type privé,
/// qui n'apporte aucun droit de script, et le catalogue n'est jamais lu par ce nom. Un contexte
/// `H_…` résolu visible par `resolve_context` n'a pas de type en base : ses droits viennent de
/// [`LymailleHost::script_grants`] (amendement du 2026-11-13, issue #70) ; hôte absent, méthode par
/// défaut (`Ok(None)`) ou panne (`Err(HostError)`, sans contenu) → le même échec fermé.
async fn resolve_grants(
    db: &DatabaseConnection,
    stores: &LymailleStores,
    caller: &CallerPrincipal,
    context: &str,
    host: Option<&dyn LymailleHost>,
) -> Result<(ToolsetContext, Grants), LymailleError> {
    let kind = classify(context).map_err(|_| grants_unavailable())?;
    let context_object: Option<ToolsetContext> = stores
        .contexts()
        .get_context(context)
        .await
        .map_err(from_toolsets)?;
    let Some(context_object) = context_object else {
        return Err(grants_unavailable());
    };
    let grants = match kind {
        // Les droits d'un contexte d'hôte (issue #70) : la visibilité a déjà été tranchée par
        // `resolve_context` ci-dessus ; la panne de l'hôte est une erreur sans contenu, traduite
        // en l'échec fermé fixe.
        IdKind::Host => {
            let host = host.ok_or_else(grants_unavailable)?;
            let granted = host
                .script_grants(context, caller)
                .await
                .map_err(|_| grants_unavailable())?
                .ok_or_else(grants_unavailable)?;
            Grants {
                toolsets: granted.toolsets,
                modules: granted.modules.into_iter().collect(),
            }
        }
        IdKind::Catalog | IdKind::Private => {
            let type_reference = match kind {
                IdKind::Catalog => catalog_context::Entity::find()
                    .filter(catalog_context::Column::Name.eq(context))
                    .one(db)
                    .await
                    .map_err(|error| LymailleError::Store(db_text(&error)))?
                    .and_then(|row| row.context_type),
                IdKind::Private => user_context::Entity::find()
                    .filter(user_context::Column::OwnerId.eq(caller.user_id))
                    .filter(user_context::Column::Name.eq(context))
                    .one(db)
                    .await
                    .map_err(|error| LymailleError::Store(db_text(&error)))?
                    .and_then(|row| row.context_type),
                IdKind::Host => None,
            };
            let Some(type_reference) = type_reference else {
                return Err(grants_unavailable());
            };
            // Amendement 0.11.0 (DSD `DEC-39`) : seul un `context_type` en `G_…` désigne un
            // type du catalogue ; tout autre nom est un type privé, qui n'apporte aucun droit
            // de script — le catalogue n'est jamais lu par ce nom.
            if !type_reference.starts_with("G_") {
                return Err(grants_unavailable());
            }
            let row = context_type::Entity::find()
                .filter(context_type::Column::Name.eq(type_reference.as_str()))
                .one(db)
                .await
                .map_err(|error| LymailleError::Store(db_text(&error)))?;
            let Some(row) = row else {
                return Err(grants_unavailable());
            };
            if row.active.as_ref().is_none_or(JsonValue::is_null) {
                return Err(grants_unavailable());
            }
            let (toolsets, modules) = parse_grants(&row.script_grants).ok_or_else(grants_unavailable)?;
            Grants { toolsets, modules }
        }
    };
    Ok((context_object, grants))
}

/// La porte de lecture des `script_grants` : objet à exactement `toolsets` et `modules`, chacun
/// un tableau de chaînes (la forme que le hook de `../definitions/context_type.rs` impose à
/// l'écriture) ; toute autre forme est « illisible », échec fermé.
fn parse_grants(value: &JsonValue) -> Option<(Vec<String>, BTreeSet<String>)> {
    let entries = value.as_object()?;
    if entries.len() != 2 || !entries.contains_key("toolsets") || !entries.contains_key("modules") {
        return None;
    }
    let toolsets = string_array(entries.get("toolsets")?)?;
    let modules = string_array(entries.get("modules")?)?;
    Some((toolsets, modules.into_iter().collect()))
}

/// Tableau JSON de chaînes, sinon `None`.
fn string_array(value: &JsonValue) -> Option<Vec<String>> {
    value
        .as_array()
        .filter(|values| values.iter().all(serde_json::Value::is_string))
        .map(|values| {
            values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect()
        })
}

/// Les toolsets accordés, en version **active** (`SeaToolsetStore`, jamais un brouillon). Un
/// toolset sans ligne active est un droit introuvable : échec fermé, la porte n'a pas à pardonner.
async fn load_granted_toolsets(
    stores: &LymailleStores,
    names: &[String],
) -> Result<Vec<Toolset>, LymailleError> {
    let mut toolsets = Vec::with_capacity(names.len());
    for name in names {
        let toolset = stores
            .toolsets()
            .get_active(name)
            .await
            .map_err(from_toolsets)?
            .ok_or_else(grants_unavailable)?;
        toolsets.push(toolset);
    }
    Ok(toolsets)
}

/// Le `Dynamic` rendu, converti par la conversion du module des ressources et contrôlé en taille
/// sérialisée — jamais tronqué (`AC-5`).
fn render_value(rendered: &Dynamic, limits: &ScriptLimits) -> Result<JsonValue, LymailleError> {
    let Some(value) = dynamic_to_json(rendered) else {
        return Err(LymailleError::ScriptFailed(
            "result is not a JSON value".to_owned(),
        ));
    };
    let Ok(serialized) = serde_json::to_vec(&value) else {
        return Err(LymailleError::Serialization(
            "script result could not be serialized".to_owned(),
        ));
    };
    if serialized.len() > limits.max_result_bytes {
        return Err(LymailleError::ScriptResultTooLarge);
    }
    Ok(value)
}

/// Marqueur rendu à Rhai par l'annulation (`on_progress`, `sleep_cancellable`) : combiné à un
/// jeton annulé après l'évaluation, il distingue l'annulation du délai (`ScriptCancelled`,
/// amendement du 2026-11-13, issue #71).
const SCRIPT_CANCELLED: &str = "script cancelled";

/// Le `sleep` de l'`Engine` dédié (issue #71) : attente par tranches de 20 ms sur le jeton —
/// annulé, elle lève un `ErrorRuntime` porté par [`SCRIPT_CANCELLED`] au lieu de dormir.
fn sleep_cancellable(token: &CancelToken, seconds: i64) -> Result<(), Box<EvalAltResult>> {
    const STEP: Duration = Duration::from_millis(20);
    let total = u64::try_from(seconds).unwrap_or(0);
    let remaining = Duration::from_secs(total);
    let start = Instant::now();
    loop {
        if token.is_cancelled() {
            return Err(Box::new(EvalAltResult::ErrorRuntime(
                Dynamic::from(SCRIPT_CANCELLED),
                rhai::Position::NONE,
            )));
        }
        let Some(left) = remaining.checked_sub(start.elapsed()) else {
            return Ok(());
        };
        std::thread::sleep(STEP.min(left));
    }
}

/// L'erreur de l'évaluation, typée (`Must` étape 5) : la coupure de progression est le délai —
/// ou l'annulation si le jeton est annulé (`ScriptCancelled`, issue #71) —,
/// `ErrorTooManyOperations` le plafond d'opérations, `ErrorDataTooLarge` un dépassement de taille ;
/// un `ErrorRuntime` porté par le marqueur d'annulation est l'annulation d'un `sleep` ; toute
/// autre erreur est le message du script, expurgé par [`leaf_message`].
fn script_error(error: EvalAltResult, cancelled: bool) -> LymailleError {
    match error {
        EvalAltResult::ErrorTerminated(..) if cancelled => LymailleError::ScriptCancelled,
        EvalAltResult::ErrorTerminated(..) => LymailleError::ScriptTimeout,
        EvalAltResult::ErrorRuntime(reason, _) if cancelled && reason.to_string() == SCRIPT_CANCELLED => {
            LymailleError::ScriptCancelled
        }
        EvalAltResult::ErrorTooManyOperations(..) => LymailleError::ScriptOperationLimit,
        EvalAltResult::ErrorDataTooLarge(..) => LymailleError::ScriptResultTooLarge,
        other => LymailleError::ScriptFailed(leaf_message(&other)),
    }
}

/// Le message utile d'une erreur Rhai, **sans le source** : les enveloppes d'appel de fonction
/// (dont la Display porte le source de la fonction appelée) sont traversées jusqu'à la feuille —
/// message d'exécution porté par un module (`forbidden`, `internal error`, …) ou Display de la
/// feuille elle-même (aucune ne porte le source du script).
fn leaf_message(error: &EvalAltResult) -> String {
    let mut current = error;
    loop {
        match current {
            EvalAltResult::ErrorInFunctionCall(_, _, inner, _) => current = inner,
            EvalAltResult::ErrorRuntime(value, _) => return value.to_string(),
            other => return other.to_string(),
        }
    }
}
#[cfg(test)]
mod tests;
