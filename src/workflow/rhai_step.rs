//! Kind natif `"rhai"` (feature `workflow`) : exécution d'un script Rhai via
//! [`vynil_core::engine::Script`], seul `impl` de [`MiryadWorkflowStep`] fourni par la crate.
//!
//! Le script reçoit trois variables — `inputs` (les sorties des steps amont déclarés, telles que
//! livrées par le trait), `config` (le `config` complet du step, `script` compris) et `run`
//! (l'identité du run) — ainsi que la fonction `render` (rendu Handlebars du même contexte que
//! `./template.sdd`). Le script doit se réduire à une `Map` Rhai, rendue telle quelle en JSON. Tout échec (config mal formé, erreur
//! d'exécution Rhai, panic interne) est un [`StepError`] `retryable: false` : rejouer un script
//! qui a échoué rendrait le même résultat.
//!
//! L'évaluation Rhai est synchrone et son moteur vit exclusivement dans une tâche
//! `tokio::task::spawn_blocking` : un script lent ne doit pas monopoliser le thread de travail
//! qui sert les autres invocations concurrentes. À l'intérieur de cette tâche, l'**évaluation**
//! est déléguée à un fil dédié à pile dimensionnée (`SCRIPT_STACK_SIZE`, arbitrage `OI-9`
//! rendu le 2026-11-01, `DEC-10`) : le plafond de 512 niveaux d'appels du moteur est ainsi
//! épuisé avant la pile native, et une récursion profonde rend l'erreur `Stack overflow` de rhai
//! au lieu d'avorter le processus. Chaque exécution est aussi bornée en durée
//! (`timeout_secs`, FR-18) : à l'expiration le moteur annule le script de façon coopérative et
//! rend `MRD-WORKFLOW-009` sans attendre la fin du fil. Aucun `Script` n'est porté par [`RhaiStep`] —
//! chaque `run` construit son moteur neuf, aucune variable d'une invocation ne fuit vers
//! l'autre.
//!
//! Ce fichier ne connaît ni accès DB, ni appel HTTP, ni client MCP. Son moteur Rhai est construit
//! par liste blanche explicite (amendement 2026-10-30, `DEC-8`) : trois registrars de
//! `vynil-core` (`core`, `crypto`, `semver`), quatre fonctions `log_*` propres au step, les shims d'`add_common` et `render` —
//! jamais `get_env`, les fichiers ou le shell, quelles que soient les features de `vynil-core`
//! activées ailleurs dans le graphe. `sleep(INT)` vient du groupe `core` de `vynil-core` et est
//! interrompu par l'annulation ; `sleep(FLOAT)` reste le substrat non coopératif du `lang_core` de
//! rhai (`DEC-8`, 2026-11-01 et 2026-11-12).
//! Le point d'extension est
//! [`RhaiStep::with_setup`] (issue sebt3/miryad-core#27) : l'application empile des closures
//! qui, à chaque exécution, enregistrent leurs fonctions hôte sur le moteur neuf — jamais un
//! besoin additionnel codé en dur ici.
//! Sous les features `prometheus`, `loki` et `diag` (amendements 2026-12-16, DSD
//! `miryad-core/lymaille#DEC-38`), l'application monte à chaque exécution les modules statiques
//! correspondants — `RhaiStep::with_prometheus`, `RhaiStep::with_loki`, `RhaiStep::with_diag` —
//! avec un client qu'elle fournit toujours : enregistrés avant les closures de `with_setup`
//! (qu'ils peuvent remplacer), jamais construits ni configurés par la crate, et ni URL ni jeton
//! dans une trace ou une erreur de ce fichier. La liste blanche des registrars est inchangée.
//!
//! [`MiryadWorkflowStep`]: super::step::MiryadWorkflowStep
//! [`StepError`]: super::step::StepError

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::Duration;

use rhai::{EvalAltResult, ModuleResolver, Position};
use serde::Deserialize;
use serde_json::Value;
use vynil_core::cancel::{self, CancelToken};
use vynil_core::engine::{
    Dynamic, Engine, FileModuleResolver, ImmutableString, Scope, Script, core_rhai_register,
};
use vynil_core::hashes::crypto_rhai_register;
use vynil_core::semver::semver_rhai_register;
use vynil_core::{RhaiRes, rhai_err_str};

use super::error::WorkflowError;
use super::step::{MiryadWorkflowStep, RunInfo, StepError};
use super::template::render_str;

/// Plafond d'opérations Rhai par exécution : `spawn_blocking` isole le thread de travail mais ne
/// peut pas interrompre une tâche bloquante — sans ce plafond, un `loop {}` occuperait un thread
/// du pool bloquant indéfiniment (`./rhai_step.sdd` `Must`, étape 2).
const MAX_OPERATIONS: u64 = 10_000_000;

/// Durée d'exécution par défaut d'un script, en secondes, quand `timeout_secs` est absent
/// (`./rhai_step.sdd` « Durée d'exécution », `FR-18`, valeur confirmée par le développeur
/// principal le 2026-11-01).
const DEFAULT_TIMEOUT_SECS: u64 = 300;

/// Plafond de `timeout_secs`, en secondes (`./rhai_step.sdd` « Durée d'exécution », `FR-18`,
/// valeur confirmée par le développeur principal le 2026-11-01) : les valeurs valides sont
/// `1..=MAX_TIMEOUT_SECS`.
const MAX_TIMEOUT_SECS: u64 = 3600;

/// Taille de pile du fil dédié d'évaluation, en octets (`./rhai_step.sdd` « Fil d'exécution du
/// script », arbitrage `dsd/miryad-core/workflow.md` `OI-9` rendu le 2026-11-01, `DEC-10`) :
/// 256 Mio réservés (engagés à la touche), soit deux fois le pire cas de 125 Mio mesuré par
/// `lymaille` en release à 512 niveaux d'appels. Sur la pile par défaut (~2 Mio) du fil
/// `spawn_blocking`, la récursion avortait le processus dès 144 niveaux en debug et entre 256
/// et 384 en release (mesure A6 du 2026-11-01) ; cette pile garantit que
/// `set_max_call_levels(512)` — la limite logique — s'épuise avant la pile native.
const SCRIPT_STACK_SIZE: usize = 256 * 1024 * 1024;

/// Plafond en octets d'une sortie de script (`print`, `debug`) (amendement 2026-12-14, issue
/// #137, `dsd/miryad-core/workflow.md` `DEC-17`) : chaque appel devient un événement
/// `tracing::debug!` dont le texte est borné à ce plafond — coupé sur une frontière de caractère,
/// suivi de `…`. Rien n'est écrit sur la sortie standard du processus.
const MAX_SCRIPT_OUTPUT: usize = 4096;

/// Plafond d'imports Rhai imbriqués en cours de résolution (`./rhai_step.sdd`, amendement
/// 2026-12-15, cas 4 de « résolveur de modules borné ») : au plus ce nombre d'imports
/// imbriqués peuvent être en cours de résolution dans la même chaîne ; le suivant est refusé
/// en erreur d'exécution `imports trop profonds: <p>` — jamais une récursion native qui
/// déborde la pile du fil.
const MAX_IMPORTS_IMBRIQUES: usize = 32;

/// Fermeture d'extension posée par [`RhaiStep::with_setup`] : le type exact des éléments de
/// `RhaiStep::setups`, dicté par `./rhai_step.sdd` `Must` — elle reçoit le `Script` neuf de
/// l'exécution, puis `config` et `inputs` en lecture seule. Alias privé de lisibilité — le
/// contrat est ce type, nommé ou non.
type SetupFn = dyn Fn(&mut Script, &Value, &HashMap<String, Value>) + Send + Sync + 'static;

/// Échec de la **mécanique** du fil dédié d'évaluation (`./rhai_step.sdd` « Fil d'exécution du
/// script », 2026-11-01), distinct d'une erreur Rhai : traduit à l'étape 4 sous le message
/// `rhai task panicked: {e}` où `{e}` est le `Display` **brut** de l'erreur sous-jacente — une
/// seule forme de message, aucune prose ajoutée, comme pour un `JoinError`.
enum EvalThreadError {
    /// Panique dans le fil d'évaluation : le sender est tombé sans rien émettre, le canal est
    /// fermé sans valeur (`Handles`, jointure par canal `mpsc`). Rendu : `Display` de
    /// `mpsc::RecvError`.
    ChannelClosed(mpsc::RecvError),
    /// Le fil d'évaluation n'a pas pu être créé (ressource système) : plié dans le même rendu
    /// d'étape 4, la spec ne lui donne pas de message propre et le script n'a pas été évalué.
    /// Rendu : `Display` de l'`io::Error` brut.
    Spawn(std::io::Error),
}

impl std::fmt::Display for EvalThreadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChannelClosed(e) => write!(f, "{e}"),
            Self::Spawn(e) => write!(f, "{e}"),
        }
    }
}

/// Le `config` du kind `"rhai"`, désérialisé depuis le JSON opaque livré à
/// [`MiryadWorkflowStep::run`] — deux champs attendus (`script`, `timeout_secs`), les autres clés
/// restent accessibles au script via la variable `config` (le JSON complet lui est exposé,
/// `script` compris).
#[derive(Deserialize)]
struct RhaiConfig {
    /// Texte source Rhai évalué par [`Script::eval_map_json`].
    script: String,
    /// Durée d'exécution du script, en secondes (`./rhai_step.sdd` « Durée d'exécution »,
    /// `FR-18`) : absent ⇒ [`DEFAULT_TIMEOUT_SECS`] ; hors `1..=MAX_TIMEOUT_SECS` ⇒ `StepError`
    /// non retryable, vérifié avant toute évaluation.
    #[serde(default)]
    timeout_secs: Option<u64>,
}

/// Kind de step `"rhai"` : exécute le script porté par le `config` du step via
/// [`vynil_core::engine::Script`].
///
/// L'application consommatrice enregistre elle-même cette instance dans son
/// `super::step::StepRegistry` (aucun auto-enregistrement). Deux champs, posés à la construction
/// et jamais réécrits : `resolver_path` (chemins recherchés par les `import` Rhai) et `setups`
/// (fermetures d'extension posées par [`Self::with_setup`], vides par défaut). Sous les features
/// `prometheus`, `loki` et `diag` (amendements 2026-12-16), un champ optionnel par capacité : un
/// client fourni par l'application, posé par `Self::with_prometheus`, `Self::with_loki` ou
/// `Self::with_diag`, absent par défaut — un second appel remplace le premier. Aucun `Script` n'y
/// survit entre deux appels — chaque `run` construit son moteur neuf.
pub struct RhaiStep {
    resolver_path: Vec<String>,
    setups: Vec<Arc<SetupFn>>,
    /// Client `prometheus` fourni par l'application, monté à chaque `run` par
    /// `Self::with_prometheus` (amendement 2026-12-16) ; `None` par défaut : module absent.
    #[cfg(feature = "prometheus")]
    prometheus: Option<miryad_connectors::query_client::QueryClient>,
    /// Client `loki` fourni par l'application, monté à chaque `run` par `Self::with_loki`
    /// (amendement 2026-12-16) ; `None` par défaut : module absent.
    #[cfg(feature = "loki")]
    loki: Option<miryad_connectors::query_client::QueryClient>,
    /// Client `diag` fourni par l'application, identité comprise, monté à chaque `run` par
    /// `Self::with_diag` (amendement 2026-12-16) ; `None` par défaut : module absent.
    #[cfg(feature = "diag")]
    diag: Option<vynil_core::diag::DiagClient>,
}

impl RhaiStep {
    /// Construit un kind `"rhai"` autorisant l'`import` de modules Rhai depuis `resolver_path`
    /// (un `FileModuleResolver` par chemin, dans l'ordre, posés par `build_script`). Décision
    /// explicite de l'app : miryad-core n'ajoute lui-même aucun chemin (`Default` rend la liste
    /// vide, tout `import` échoue alors en erreur catégorisée, jamais en erreur brute). N'ajoute
    /// aucune closure de setup — le comportement est celui d'avant `with_setup`.
    #[must_use]
    pub fn new(resolver_path: Vec<String>) -> Self {
        Self {
            resolver_path,
            setups: Vec::new(),
            #[cfg(feature = "prometheus")]
            prometheus: None,
            #[cfg(feature = "loki")]
            loki: None,
            #[cfg(feature = "diag")]
            diag: None,
        }
    }

    /// Empile une closure d'extension appelée à **chaque** exécution, dans le
    /// `spawn_blocking` de `run`, sur le `Script` neuf de l'exécution — après la construction du
    /// moteur par liste blanche (`build_script`), la pose du plafond d'opérations et les
    /// `set_dynamic` de `inputs`/`config`, avant `eval_map_json` : la closure voit les deux
    /// variables déjà posées et peut enregistrer des fonctions hôte sur `script.engine` (issue
    /// sebt3/miryad-core#27, `./rhai_step.sdd` `Must`).
    ///
    /// **Cumulatif, dans l'ordre d'enregistrement** : plusieurs `with_setup` n'écrasent jamais
    /// l'un l'autre ; une fonction Rhai enregistrée sous le même nom par deux closures suit la
    /// règle du moteur Rhai (la dernière enregistrée prévaut). `new` et `Default` n'ajoutent
    /// aucune closure.
    ///
    /// La closure reçoit `config` et `inputs` en lecture seule : à l'app d'en déduire le
    /// contexte des fonctions qu'elle enregistre (identité, projet…). Elle est rappelée sur un
    /// `Script` neuf à chaque `run` ; un état capturé (`Arc<Mutex<..>>`…) reste la
    /// responsabilité de l'app.
    ///
    /// # Code hôte `async` : `block_on` sur un runtime multi-thread
    ///
    /// Une fonction Rhai est **synchrone**. Une closure qui doit appeler du code hôte `async`
    /// capture un [`tokio::runtime::Handle`] (obtenu hors de la closure, dans le contexte du
    /// runtime) et y fait `block_on` dans la fonction enregistrée : c'est légitime ici car la
    /// closure s'exécute sur un thread du **pool bloquant** de `spawn_blocking`, jamais sur un
    /// thread de travail — à condition que le runtime soit **multi-thread** (un `block_on` sur
    /// un runtime current-thread depuis son propre thread de travail panique ou deadlocke).
    ///
    /// # Plafond d'opérations : surcharge à la charge de l'app
    ///
    /// `MAX_OPERATIONS` n'a pas de paramètre dédié : la closure reçoit `&mut Script` et peut
    /// appeler `script.engine.set_max_operations(..)` elle-même — une surcharge possible mais
    /// volontaire, à la charge de l'app, jamais un défaut de la crate (`./rhai_step.sdd`
    /// `Must`, arbitrage 2026-10-04).
    ///
    /// # Durée d'exécution : une closure non coopérative peut survivre au timeout
    ///
    /// Chaque exécution est bornée en durée par `timeout_secs` (`./rhai_step.sdd` « Durée
    /// d'exécution », `FR-18`) et s'exécute dans une portée d'annulation coopérative de
    /// `vynil-core`. À l'expiration, `run` annule le jeton et rend l'erreur `MRD-WORKFLOW-009`
    /// **sans attendre la fin du fil** : une closure non coopérative — qui bloque sans rendre la
    /// main au moteur — peut donc survivre à cette erreur dans son fil du pool bloquant jusqu'à
    /// ce qu'elle rende la main elle-même. C'est un risque d'app, pas une garantie de la crate.
    #[must_use]
    pub fn with_setup<F>(mut self, f: F) -> Self
    where
        F: Fn(&mut Script, &Value, &HashMap<String, Value>) + Send + Sync + 'static,
    {
        self.setups.push(Arc::new(f));
        self
    }

    /// Monte le module statique `prometheus` du script (amendement 2026-12-16, DSD
    /// `miryad-core/lymaille#DEC-38`) : à **chaque** `run`, le moteur neuf reçoit
    /// `miryad_connectors::prometheus::prometheus_module(client)` (fonctions `query` et
    /// `query_range`), enregistré **avant** les closures de [`Self::with_setup`] — l'application
    /// peut donc le remplacer. Un second appel remplace le premier ; sans appel, le module est
    /// absent et un script qui l'appelle échoue (fonction introuvable). Aucune politique d'accès :
    /// comme `with_setup`, c'est un choix de l'application au montage, et le client est toujours
    /// fourni par elle — la crate n'en construit ni URL ni identité. Ni URL ni jeton n'apparaît
    /// dans une trace ou une erreur de ce fichier.
    #[cfg(feature = "prometheus")]
    #[must_use]
    pub fn with_prometheus(mut self, client: miryad_connectors::query_client::QueryClient) -> Self {
        self.prometheus = Some(client);
        self
    }

    /// Monte le module statique `loki` du script (amendement 2026-12-16, DSD
    /// `miryad-core/lymaille#DEC-38`) : à **chaque** `run`, le moteur neuf reçoit
    /// `miryad_connectors::loki::loki_module(client)` (fonction `query_range`), enregistré
    /// **avant** les closures de [`Self::with_setup`] — l'application peut donc le remplacer. Un
    /// second appel remplace le premier ; sans appel, le module est absent et un script qui
    /// l'appelle échoue (fonction introuvable). Aucune politique d'accès : comme `with_setup`,
    /// c'est un choix de l'application au montage, et le client est toujours fourni par elle — la
    /// crate n'en construit ni URL ni identité. Ni URL ni jeton n'apparaît dans une trace ou une
    /// erreur de ce fichier.
    #[cfg(feature = "loki")]
    #[must_use]
    pub fn with_loki(mut self, client: miryad_connectors::query_client::QueryClient) -> Self {
        self.loki = Some(client);
        self
    }

    /// Monte le module statique `diag` du script (amendement 2026-12-16, DSD
    /// `miryad-core/lymaille#DEC-38`) : à **chaque** `run`, le moteur neuf reçoit
    /// `vynil_core::diag::diag_module(client)` (fonction `get_item`), enregistré **avant** les
    /// closures de [`Self::with_setup`] — l'application peut donc le remplacer. Un second appel
    /// remplace le premier ; sans appel, aucun module `diag` : le comportement est inchangé.
    /// Aucune politique d'accès : comme `with_setup`, c'est un choix de l'application au montage ;
    /// tout auteur d'un script de workflow lit alors l'API de diagnostic avec l'identité du client
    /// fourni. La construction ne fait aucune E/S ; ni URL ni jeton n'apparaît dans une trace ou
    /// une erreur de ce fichier.
    #[cfg(feature = "diag")]
    #[must_use]
    pub fn with_diag(mut self, client: vynil_core::diag::DiagClient) -> Self {
        self.diag = Some(client);
        self
    }
}

/// Aucun chemin de résolution par défaut, aucune closure de setup : les capacités d'`import` et
/// de fonctions hôte sont présentes, jamais activées par la crate (décision,
/// 2026-09-23 et arbitrage #27 2026-10-04, `./rhai_step.sdd` `Must`).
impl Default for RhaiStep {
    fn default() -> Self {
        Self {
            resolver_path: Vec::new(),
            setups: Vec::new(),
            #[cfg(feature = "prometheus")]
            prometheus: None,
            #[cfg(feature = "loki")]
            loki: None,
            #[cfg(feature = "diag")]
            diag: None,
        }
    }
}

/// Borne une sortie de script (`print`, `debug`) à [`MAX_SCRIPT_OUTPUT`] octets (amendement
/// 2026-12-14, issue #137, `dsd/miryad-core/workflow.md` `DEC-17`) : sous le plafond, le texte est
/// rendu tel quel ; au-delà, il est coupé sur une frontière de caractère (jamais au milieu d'un
/// caractère UTF-8) et suivi de `…`.
fn borner(texte: &str) -> String {
    if texte.len() <= MAX_SCRIPT_OUTPUT {
        return texte.to_string();
    }
    let mut fin = MAX_SCRIPT_OUTPUT;
    while !texte.is_char_boundary(fin) {
        fin = fin.saturating_sub(1);
    }
    // `fin` est une frontière de caractère < `texte.len()` : la tranche est toujours présente.
    let prefix = texte.get(..fin).unwrap_or(texte);
    format!("{prefix}…")
}

/// Résolveur de modules privé (amendement 2026-12-14, issue #137, `dsd/miryad-core/workflow.md`
/// `DEC-17`) : remplace le `ModuleResolversCollection` de `FileModuleResolver` que `build_script`
/// portait auparavant. `FileModuleResolver` accepte un chemin absolu ou `../` et suit les liens
/// symboliques hors de sa base ; celui-ci borne chaque `import` aux entrées de `resolver_path`
/// (dans l'ordre) en vérifiant le chemin **réel** (liens suivis) sous la racine réelle. Pour
/// `import "<p>"` :
///
/// 1. `<p>` absolu ou contenant un composant `..` ⇒ erreur, sans accès disque ;
/// 2. pour chaque racine, dans l'ordre : candidat = racine + `<p>`, extension forcée à `rhai` ;
///    candidat absent ⇒ racine suivante ;
/// 3. candidat et racine canonicalisés ; si le candidat réel n'est pas sous la racine réelle ⇒
///    erreur, **sans** essayer les racines suivantes ;
/// 4. un module déjà en cours de résolution (pile bornée des chemins réels) qu'on importe à
///    nouveau ⇒ erreur d'exécution `import circulaire: <p>` ; plus de
///    [`MAX_IMPORTS_IMBRIQUES`] imports imbriqués ⇒ erreur `imports trop profonds: <p>`
///    (amendement 2026-12-15 : un module qui s'importe lui-même abattait le processus hôte
///    par débordement de pile) ;
/// 5. sinon, résolution déléguée au `FileModuleResolver` de la racine, **créé une fois par racine**
///    à la construction et conservé pour la durée de l'exécution (amendement 2026-12-15,
///    `./rhai_step.sdd` cas 5) : son cache évite de relire et de réévaluer un module déjà importé.
///
/// Aucune racine ne porte le module (dont `resolver_path` vide) ⇒ `ErrorModuleNotFound`. Les refus
/// (cas 1, 3 et 4) citent `<p>` tel qu'écrit par le script, jamais un chemin du serveur. Les liens
/// **internes** à la racine passent (montage d'une `ConfigMap` Kubernetes : `fichier → ..data/fichier`).
/// Les `import` écrits dans un module importé passent par le même résolveur (résolveur de l'engine).
struct BoundedResolver {
    roots: Vec<PathBuf>,
    /// Un `FileModuleResolver` par racine, dans le **même ordre** que `roots` (amendement
    /// 2026-12-15, `./rhai_step.sdd` cas 5) : créé une seule fois à la construction et conservé
    /// pour la durée de l'exécution — son cache évite de relire et de réévaluer un module déjà
    /// importé. Les deux vecteurs sont construits ensemble par [`BoundedResolver::new`], donc de
    /// même longueur.
    resolvers: Vec<FileModuleResolver>,
    /// Chemins **réels** (canonicalisés, liens suivis) des modules en cours de résolution
    /// (cas 4 de l'amendement 2026-12-15) : un chemin déjà présent est un cycle
    /// (`import circulaire: <p>`), la pile au plafond refuse tout import imbriqué de plus
    /// (`imports trop profonds: <p>`). Un chemin y est retiré dès que la résolution du module
    /// se termine, succès ou erreur — la pile ne se corrompt jamais entre deux imports.
    pile: Mutex<Vec<PathBuf>>,
}

impl BoundedResolver {
    /// Construit le résolveur portant les entrées de `resolver_path` dans l'ordre : un
    /// `FileModuleResolver` par racine, dans le même ordre, conservé pour la durée de l'exécution
    /// (amendement 2026-12-15, cas 5 — son cache est alors partagé par tous les `import` de cette
    /// exécution).
    fn new(resolver_path: Vec<String>) -> Self {
        let roots: Vec<PathBuf> = resolver_path.into_iter().map(PathBuf::from).collect();
        let resolvers = roots
            .iter()
            .map(|racine| FileModuleResolver::new_with_path(racine.clone()))
            .collect();
        Self {
            roots,
            resolvers,
            pile: Mutex::new(Vec::new()),
        }
    }
}

impl ModuleResolver for BoundedResolver {
    fn resolve(
        &self,
        engine: &Engine,
        source: Option<&str>,
        path: &str,
        pos: Position,
    ) -> Result<rhai::Shared<rhai::Module>, Box<EvalAltResult>> {
        // Cas 1 : chemin absolu ou composant `..` → refus, sans accès disque.
        let demandé = Path::new(path);
        if demandé.is_absolute()
            || demandé
                .components()
                .any(|composant| composant == std::path::Component::ParentDir)
        {
            return Err(Box::new(refus_import(path, pos)));
        }
        for (racine, resolveur) in self.roots.iter().zip(&self.resolvers) {
            let candidat = candidate_path(racine, path);
            // Cas 2 : candidat absent (ou illisible) → racine suivante.
            let Ok(réel_candidat) = std::fs::canonicalize(&candidat) else {
                continue;
            };
            let Ok(réel_racine) = std::fs::canonicalize(racine) else {
                continue;
            };
            // Cas 3 : le candidat réel sort de la racine réelle → refus, sans autres racines.
            if !réel_candidat.starts_with(&réel_racine) {
                return Err(Box::new(refus_import(path, pos)));
            }
            // Cas 4 (amendement 2026-12-15) : pile bornée des chemins réels en cours de
            // résolution. Un chemin déjà présent est un module qui s'importe lui-même ou deux
            // modules qui s'importent en cercle ; la pile au plafond refuse tout import
            // imbriqué de plus. Les deux refus sont des erreurs d'exécution du script — jamais
            // une panique ni un abandon du processus (c'est le débordement de pile mesuré avant
            // correctif). Verrou empoisonné ⇒ erreur du script, jamais `unwrap`/`expect`.
            let mut pile = match self.pile.lock() {
                Ok(pile) => pile,
                Err(empoisonné) => {
                    return Err(Box::new(EvalAltResult::ErrorRuntime(
                        Dynamic::from(format!(
                            "import refusé : pile de résolution indisponible ({empoisonné})"
                        )),
                        pos,
                    )));
                }
            };
            if pile.contains(&réel_candidat) {
                return Err(Box::new(import_circulaire(path, pos)));
            }
            if pile.len() >= MAX_IMPORTS_IMBRIQUES {
                return Err(Box::new(imports_trop_profonds(path, pos)));
            }
            pile.push(réel_candidat.clone());
            drop(pile);
            // Cas 5 (amendement 2026-12-15) : résolution déléguée au `FileModuleResolver` de la
            // racine, créé une fois par racine et conservé — son cache évite de relire et de
            // réévaluer un module déjà importé. Le verrou de la pile n'est PAS tenu pendant cet
            // appel : les `import` imbriqués du module passent par ce même résolveur.
            let rendu = resolveur.resolve(engine, source, path, pos);
            // Le chemin quitte la pile quand la résolution du module se termine, succès OU
            // erreur : la pile ne se corrompt jamais entre deux imports (un import en échec ne
            // marque pas son module « en cours de résolution » pour le suivant). Verrou
            // empoisonné ⇒ erreur du script, jamais `unwrap`/`expect`.
            return match self.pile.lock() {
                Ok(mut pile) => {
                    pile.retain(|chemin| chemin != &réel_candidat);
                    rendu
                }
                Err(empoisonné) => Err(Box::new(EvalAltResult::ErrorRuntime(
                    Dynamic::from(format!(
                        "import refusé : pile de résolution indisponible ({empoisonné})"
                    )),
                    pos,
                ))),
            };
        }
        // Aucune racine ne porte le module (dont `resolver_path` vide).
        Err(Box::new(EvalAltResult::ErrorModuleNotFound(
            path.to_string(),
            pos,
        )))
    }
}

/// Erreur d'exécution du refus d'import (cas 1 et 3 de [`BoundedResolver`]) : cite `<p>` tel
/// qu'écrit par le script, jamais un chemin du serveur. Renvoyée non encadrée — les appelants la
/// encadrent dans le `Box<EvalAltResult>` que le `ModuleResolver` attend.
fn refus_import(path: &str, pos: Position) -> EvalAltResult {
    EvalAltResult::ErrorRuntime(
        Dynamic::from(format!("import refusé hors du resolver_path: {path}")),
        pos,
    )
}

/// Erreur d'exécution d'un import circulaire (cas 4 de [`BoundedResolver`], amendement
/// 2026-12-15) : un module déjà en cours de résolution qu'on importe à nouveau. Même type
/// d'erreur que [`refus_import`], même règle : cite `<p>` tel qu'écrit par le script, jamais un
/// chemin du serveur. Renvoyée non encadrée — les appelants l'encadrent dans le
/// `Box<EvalAltResult>` que le `ModuleResolver` attend.
fn import_circulaire(path: &str, pos: Position) -> EvalAltResult {
    EvalAltResult::ErrorRuntime(Dynamic::from(format!("import circulaire: {path}")), pos)
}

/// Erreur d'exécution d'imports trop profondément imbriqués (cas 4 de [`BoundedResolver`],
/// amendement 2026-12-15) : la pile des chemins réels en cours de résolution a atteint
/// [`MAX_IMPORTS_IMBRIQUES`], tout import imbriqué de plus est refusé. Même type d'erreur et
/// même règle que [`refus_import`]. Renvoyée non encadrée — les appelants l'encadrent dans le
/// `Box<EvalAltResult>` que le `ModuleResolver` attend.
fn imports_trop_profonds(path: &str, pos: Position) -> EvalAltResult {
    EvalAltResult::ErrorRuntime(Dynamic::from(format!("imports trop profonds: {path}")), pos)
}

/// Chemin candidat d'un `import` sous une racine : `racine + <p>` avec l'extension forcée à `rhai`
/// (comme `FileModuleResolver::get_file_path`).
fn candidate_path(racine: &Path, path: &str) -> PathBuf {
    racine.join(path).with_extension("rhai")
}

/// Construit le `Script` neuf d'une exécution par la liste blanche explicite de
/// `./rhai_step.sdd` (« Construction du moteur », amendement 2026-10-30, `dsd/miryad-core/workflow.md`
/// `DEC-8`, `FR-16`) : `Script` à la main (`Engine::new()`, `Scope::new()`), résolveur de modules =
/// [`BoundedResolver`] portant les entrées de `resolver_path` dans l'ordre (vide ⇒ tout `import`
/// échoue, fail-closed ; absolu, `../` et liens sortants de la racine refusés — amendement
/// 2026-12-14, issue #137, `DEC-17`) ; plafonds d'expression et d'appels de `new_bare`
/// (`256`/`128`, `512`) ; puis, **dans cet ordre exact**, les trois registrars de `vynil-core`
/// 0.9.1 (`core`, `crypto`, `semver`), les quatre `log_*` du step ([`register_step_logs`]), les
/// sorties du script routées vers `tracing` ([`register_script_output`], amendement 2026-12-14) et
/// les shims de [`Script::add_common`] (`assert`, `import_run`, `import_template` — leur chemin de
/// saut appelle `log_debug`, enregistré avant).
/// Ne sont **jamais** enregistrés : le groupe hôte (`host_rhai_register` : `get_env`, les `log_*`
/// du processus, `fs`, `shell`), ni les registrars `password`, `oci`, `http`, `s3`, `k8s` — quelles que soient les features de `vynil-core` activées ailleurs
/// dans le graphe. Un registrar ajouté plus tard par `vynil-core` n'atteint les scripts que par un
/// amendement de la spec ; la liste est relue à chaque montée de `vynil-core`. Substrat accepté
/// (`./rhai_step.sdd` « Liste blanche », arbitrage 2026-11-01) : `sleep(FLOAT)` est enregistré par
/// rhai lui-même dans son `lang_core` sur tout `Engine::new`, bloquant et non coopératif ;
/// `sleep(INT)` vient de `core` et se réveille à l'annulation.
fn build_script(resolver_path: Vec<String>, run: &RunInfo) -> Script {
    let mut script = Script {
        engine: Engine::new(),
        ctx: Scope::new(),
    };
    script
        .engine
        .set_module_resolver(BoundedResolver::new(resolver_path));
    script.engine.set_max_expr_depths(256, 128);
    script.engine.set_max_call_levels(512);
    core_rhai_register(&mut script.engine);
    crypto_rhai_register(&mut script.engine);
    semver_rhai_register(&mut script.engine);
    register_step_logs(&mut script.engine, run);
    register_script_output(&mut script.engine, run);
    script.add_common();
    script
}

/// Enregistre les quatre fonctions Rhai `log_debug`, `log_info`, `log_warn`, `log_error`
/// (`fn(message: string)`, `./rhai_step.sdd` « Liste blanche », `FR-17`) : chacune émet
/// `tracing::debug!`/`info!`/`warn!`/`error!` avec les champs structurés `run_key` et `step_id`
/// (clones capturés de `run`) et le message — le journal est celui du step, pas celui du
/// processus. Elles ne font rien d'autre. `log_debug` est requis par le chemin de saut des shims
/// `import_run`/`import_template` d'[`Script::add_common`], d'où l'enregistrement avant celui-ci.
fn register_step_logs(engine: &mut Engine, run: &RunInfo) {
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.register_fn("log_debug", move |message: ImmutableString| {
        tracing::debug!(run_key = %run_key, step_id = %step_id, "{message}");
    });
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.register_fn("log_info", move |message: ImmutableString| {
        tracing::info!(run_key = %run_key, step_id = %step_id, "{message}");
    });
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.register_fn("log_warn", move |message: ImmutableString| {
        tracing::warn!(run_key = %run_key, step_id = %step_id, "{message}");
    });
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.register_fn("log_error", move |message: ImmutableString| {
        tracing::error!(run_key = %run_key, step_id = %step_id, "{message}");
    });
}

/// Route les sorties du script (`print`, `debug`) vers `tracing` (amendement 2026-12-14, issue
/// #137, `dsd/miryad-core/workflow.md` `DEC-17`) : `build_script` pose `engine.on_print` et
/// `engine.on_debug` — chaque appel devient un événement `tracing::debug!` portant les champs
/// structurés `run_key` et `step_id` (clones capturés de `run`) et le texte borné à
/// [`MAX_SCRIPT_OUTPUT`] octets ([`borner`]) ; `on_debug` ajoute au message la position rendue par
/// rhai. Rien n'est écrit sur la sortie standard du processus (les handlers par défaut de rhai,
/// qui font `println!`, sont remplacés).
fn register_script_output(engine: &mut Engine, run: &RunInfo) {
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.on_print(move |texte| {
        let message = borner(texte);
        tracing::debug!(run_key = %run_key, step_id = %step_id, "{message}");
    });
    let (run_key, step_id) = (run.run_key.clone(), run.step_id.clone());
    engine.on_debug(move |texte, _source, pos| {
        let message = format!("{} @ {pos}", borner(texte));
        tracing::debug!(run_key = %run_key, step_id = %step_id, "{message}");
    });
}

/// Évalue un `Script` déjà préparé dans le **fil dédié** à pile dimensionnée
/// (`./rhai_step.sdd` « Fil d'exécution du script », 2026-11-01, arbitrage
/// `dsd/miryad-core/workflow.md` `OI-9` rendu, `DEC-10`) : annulation coopérative
/// (`on_progress` lit le jeton, `cancel::scope` s'ouvre DANS le fil), puis jointure par canal
/// `mpsc` — une panique du fil d'évaluation ferme le canal sans valeur
/// ([`EvalThreadError::ChannelClosed`]). Extraction hors de la closure bloquante de `run` pour la
/// limite `too_many_lines` du harnais (`tooling.sdd`), comportement strictement inchangé : le code
/// est déplacé tel quel ; les Scenario « un script qui dépasse `timeout_secs` est interrompu »,
/// « un script bloqué dans `sleep` rend le timeout sans attendre le fil », « `sleep(INT)` est
/// interrompu par l'annulation » et « une récursion jusqu'au plafond ne fait pas avorter le
/// processus » le verrouillent.
fn evaluer_dans_fil_dedie(
    mut script: Script,
    script_source: String,
    eval_token: CancelToken,
) -> Result<Result<Value, vynil_core::Error>, EvalThreadError> {
    // Annulation coopérative (« Durée d'exécution », `FR-18`) : `on_progress` est appelé
    // à chaque point d'opération (arête arrière de boucle, rhai 1.26.1 `Op::Tick`) et
    // rend Some(valeur) pour mettre fin à l'évaluation dès que le jeton est annulé —
    // `ErrorTerminated`, le fil s'arrête de lui-même peu après. Le contrôle du plafond
    // d'opérations est opéré par le moteur avant ce rappel (rhai `track_operation`) :
    // `on_progress` n'empiète jamais sur `MAX_OPERATIONS` ni sur sa surcharge par une
    // closure de `setups`.
    let progress_token = eval_token.clone();
    script.engine.on_progress(move |_operations: u64| {
        progress_token
            .is_cancelled()
            .then(|| Dynamic::from("cancelled: timeout_secs reached"))
    });
    // Fil d'exécution (`./rhai_step.sdd` « Fil d'exécution du script », 2026-11-01,
    // arbitrage `OI-9` rendu, `DEC-10`) : l'évaluation passe dans un **fil dédié** à pile
    // de `SCRIPT_STACK_SIZE`, créé ici — dans le `spawn_blocking` appelant — et joint par canal
    // `mpsc`, afin que `set_max_call_levels(512)` s'épuise avant la pile native (mesure
    // A6 : avortement dès 144 niveaux en debug sur la pile de ~2 Mio). Le moteur et le
    // `Scope` (`Script`) passent par mouvement (`Send`, vérifié à la compilation) ; le
    // jeton d'annulation est un clone partageant le même drapeau (`Send + Sync`) ; les
    // closures de `setups` et leur contexte runtime restent sur CE fil (`JoinError`
    // inchangé). `cancel::scope` s'ouvre DANS le fil d'évaluation : le jeton de
    // `vynil_core::cancel` est porté par le thread-local du fil qui ouvre la portée.
    let (sender, receiver) = mpsc::channel::<Result<Value, vynil_core::Error>>();
    let scope_token = eval_token;
    let eval_thread = std::thread::Builder::new()
        .stack_size(SCRIPT_STACK_SIZE)
        .spawn(move || {
            // Étape 5 — l'évaluation s'exécute dans la portée d'annulation de
            // `vynil-core` : les appels natifs bloquants qui liraient le jeton rendent
            // `Error::Cancelled` en 25 ms environ. La `Map` JSON est rendue telle quelle.
            let rendu = cancel::scope(&scope_token, || script.eval_map_json(&script_source));
            // Une panique n'atteint pas cet envoi : le sender tombe avec le unwind et le
            // canal se ferme sans valeur (étape 4).
            let _ = sender.send(rendu);
        })
        .map_err(EvalThreadError::Spawn)?;
    // Jointure par canal : une valeur reçue prouve que le fil a fini d'émettre ; un canal
    // fermé sans valeur est sa panique — jamais un panic qui remonte (`Handles`). Le
    // `JoinHandle` n'est pas joint, la jointure du canal le rend redondant.
    drop(eval_thread);
    receiver.recv().map_err(EvalThreadError::ChannelClosed)
}

#[async_trait::async_trait]
impl MiryadWorkflowStep for RhaiStep {
    fn kind(&self) -> &'static str {
        "rhai"
    }

    fn raw_fields(&self) -> &'static [&'static str] {
        &["script"]
    }

    async fn run(
        &self,
        run: &RunInfo,
        config: Value,
        inputs: HashMap<String, Value>,
    ) -> Result<Value, StepError> {
        // Étape 1 — le `config` doit porter `script` ; un config mal formé ne se corrige pas en
        // rejouant (déterministe vis-à-vis de l'entrée).
        let rhai_config = serde_json::from_value::<RhaiConfig>(config.clone()).map_err(|e| StepError {
            message: format!("config rhai invalide: {e}"),
            retryable: false,
        })?;
        // Étape 1 bis — bornes de `timeout_secs` validées APRÈS la désérialisation et AVANT toute
        // évaluation (`./rhai_step.sdd` « Durée d'exécution », `FR-18`, dans l'ordre des branches
        // `Handles`) : absent ⇒ défaut ; hors `1..=MAX_TIMEOUT_SECS` ⇒ erreur de config non
        // retryable, aucun `Script` n'est construit.
        let timeout_secs = rhai_config.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS);
        if !(1..=MAX_TIMEOUT_SECS).contains(&timeout_secs) {
            return Err(StepError {
                message: format!(
                    "config rhai invalide: timeout_secs doit être compris entre 1 et {MAX_TIMEOUT_SECS}"
                ),
                retryable: false,
            });
        }
        // Le `resolver_path` et les `Arc` de `setups` sont clonés avant le `move` : la tâche
        // bloquant le thread ne doit rien à `&self`, et un `Script` neuf est construit à chaque
        // exécution — aucun état ne survit d'un `run` à l'autre.
        let resolver_path = self.resolver_path.clone();
        let setups = self.setups.clone();
        // Clients des modules montés par l'application (amendements 2026-12-16) : clonés avant le
        // `move`, comme `resolver_path` et `setups` — la tâche bloquante ne doit rien à `&self`.
        #[cfg(feature = "prometheus")]
        let prometheus = self.prometheus.clone();
        #[cfg(feature = "loki")]
        let loki = self.loki.clone();
        #[cfg(feature = "diag")]
        let diag = self.diag.clone();
        let run = run.clone();
        // Jeton d'annulation coopérative (« Durée d'exécution », `FR-18`) : le clone lu dans le
        // fil par `on_progress` et par le `cancel::scope` de l'évaluation ; l'original, annulé à
        // l'expiration du plafond de durée sous `tokio::time::timeout`, interrompt le fil au
        // prochain point de contrôle sans que `run` l'attende.
        let token = CancelToken::new();
        let eval_token = token.clone();
        // Étape 2 — évaluation hors du thread de travail tokio (le script, fourni par un admin,
        // peut boucler) ; un panic éventuel — y compris une closure de `setups` qui panique — y
        // est confiné et capturé en `JoinError` à l'étape 4 ; une panique du fil dédié
        // d'évaluation l'est par la jointure du canal (même étape, même message).
        let evaluation = tokio::task::spawn_blocking(move || {
            let mut script = build_script(resolver_path, &run);
            script.engine.set_max_operations(MAX_OPERATIONS);
            // Conversion infaillible HashMap→Map (pas de `serde_json::to_value` : aucun Result
            // ici). `config` est exposé en entier, `script` compris.
            script.set_dynamic("inputs", &Value::Object(inputs.clone().into_iter().collect()));
            // Identité du run (2026-10-06, `./rhai_step.sdd` étape 2) : même objet que `run` dans
            // le contexte de `./template.sdd`.
            script.set_dynamic(
                "run",
                &serde_json::json!({
                    "run_key": run.run_key,
                    "step_id": run.step_id,
                    "depth": run.depth,
                }),
            );
            // Variables de run (2026-10-30, lot B, `./rhai_step.sdd` « Variables de run », `FR-14`,
            // `CON-8`) : `run.vars` posée comme variable ORDINAIRE (jamais `push_constant` : une
            // constante map mutée fait paniquer Rhai avec l'optimiseur par défaut), à côté de
            // `inputs` et `run`, avant les closures de `setups`. Objet JSON, `{}` sans variables ;
            // une modification dans un script est locale à l'exécution (moteur neuf à chaque `run`).
            script.set_dynamic("vars", &run.vars);
            script.set_dynamic("config", &config);
            // Fonction `render` (2026-10-06) : enregistrée AVANT les closures de `setups`, pour
            // qu'une closure de l'app puisse la surcharger. Clones de `run` et `inputs` capturés ;
            // erreur de rendu → erreur Rhai d'exécution (non retryable à l'étape 3).
            let render_run = run.clone();
            let render_inputs = inputs.clone();
            script
                .engine
                .register_fn("render", move |template: String| -> RhaiRes<String> {
                    render_str(&template, &render_run, &render_inputs).map_err(|e| rhai_err_str(e.message))
                });
            // Modules statiques montés par l'application (amendements 2026-12-16, DSD
            // `miryad-core/lymaille#DEC-38`) : enregistrés AVANT les closures de `setups` —
            // l'application peut donc les remplacer. Le client stocké est monté à chaque
            // exécution (moteur neuf à chaque `run`) ; la crate n'y ajoute aucune politique
            // d'accès, et ni URL ni jeton n'apparaît dans une trace ou une erreur de ce fichier.
            #[cfg(feature = "prometheus")]
            if let Some(client) = prometheus {
                script.engine.register_static_module(
                    "prometheus",
                    rhai::Shared::new(miryad_connectors::prometheus::prometheus_module(client)),
                );
            }
            #[cfg(feature = "loki")]
            if let Some(client) = loki {
                script.engine.register_static_module(
                    "loki",
                    rhai::Shared::new(miryad_connectors::loki::loki_module(client)),
                );
            }
            #[cfg(feature = "diag")]
            if let Some(client) = diag {
                script
                    .engine
                    .register_static_module("diag", rhai::Shared::new(vynil_core::diag::diag_module(client)));
            }
            // Closures d'extension (`with_setup`, #27) : après les `set_dynamic`, avant
            // l'évaluation — elles voient `inputs`/`config` posés et peuvent enregistrer des
            // fonctions hôte sur `script.engine`. Ordre d'enregistrement ; la première qui
            // panique interrompt tout (les suivantes ne tournent pas, le script n'est pas
            // évalué) — `Handles` de ./rhai_step.sdd.
            for setup in &setups {
                setup(&mut script, &config, &inputs);
            }
            // Évaluation dans le fil dédié (`./rhai_step.sdd` « Fil d'exécution du script » ;
            // extraction pour la limite `too_many_lines` du harnais — comportement strictement
            // inchangé, la doc et les `Scenario` sont sur la fonction).
            evaluer_dans_fil_dedie(script, rhai_config.script, eval_token)
        });
        // Le futur de la tâche bloquante est attendu sous le plafond de durée (« Durée
        // d'exécution ») : à l'expiration, `run` annule le jeton et rend IMMÉDIATEMENT le rendu
        // de `WorkflowError::ScriptTimeout` (`MRD-WORKFLOW-009`), sans attendre la fin du fil —
        // un fil non coopératif (le `sleep` du substrat rhai, une closure de `setups` qui ne rend
        // pas la main) y survit jusqu'à ce qu'il rende la main de lui-même, comportement accepté
        // (`./rhai_step.sdd` « Liste blanche », arbitrage `DEC-8` du 2026-11-01).
        match tokio::time::timeout(Duration::from_secs(timeout_secs), evaluation).await {
            Ok(joined) => match joined
                // Étape 4 — panic à l'intérieur du bloc bloquant lui-même (thread du
                // `spawn_blocking`, y compris une closure de `setups` qui panique) : le
                // `JoinError` le capture, le thread appelant ne panique jamais.
                .map_err(|e| StepError {
                    message: format!("rhai task panicked: {e}"),
                    retryable: false,
                })? {
                // Étape 4 bis — panic du fil dédié d'évaluation (canal fermé sans valeur) ou
                // création de ce fil impossible : même message, aucune traduction dédiée
                // (`Handles`, 2026-11-01).
                Err(e) => Err(StepError {
                    message: format!("rhai task panicked: {e}"),
                    retryable: false,
                }),
                // Étape 5 — valeur JSON rendue par le script, aucune enveloppe.
                Ok(Ok(rendu)) => Ok(rendu),
                // Étape 3 — tout échec Rhai (`Error::RhaiError` comme `SerializationError`) est non
                // retryable : déterministe vis-à-vis de l'entrée, rien à gagner à rejouer ; le
                // `Display` thiserror de `vynil_core::Error` porte déjà le contexte utile. Un
                // script qui échoue pour une autre cause que la durée garde son message habituel.
                Ok(Err(e)) => Err(StepError {
                    message: e.to_string(),
                    retryable: false,
                }),
            },
            Err(_elapsed) => {
                token.cancel();
                Err(StepError {
                    message: WorkflowError::ScriptTimeout {
                        seconds: timeout_secs,
                    }
                    .to_string(),
                    retryable: false,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::error::WorkflowError;
    use super::super::step::MiryadWorkflowStep;
    use super::super::step::RunInfo;
    use super::super::step::StepRegistry;
    use super::{RhaiStep, Script};
    use crate::workflow::template::render_config;
    use serde_json::{Value, json};
    use std::collections::HashMap;

    fn no_inputs() -> HashMap<String, Value> {
        HashMap::new()
    }

    /// `RunInfo` neutre (#26 lot A) : le kind `"rhai"` l'ignore (`_run`), le script ne voit
    /// toujours que `inputs` et `config` — aucun changement de comportement attendu.
    fn run_info() -> RunInfo {
        RunInfo {
            run_key: "t".into(),
            step_id: "s".into(),
            depth: 0,
            vars: json!({}),
            trigger: None,
        }
    }

    /// Chemin des fixtures de résolution de modules Rhai, ancré sur la racine du dépôt via
    /// `CARGO_MANIFEST_DIR` (indépendant du répertoire courant du runner).
    fn fixture_resolver_path() -> String {
        concat!(env!("CARGO_MANIFEST_DIR"), "/src/workflow/fixtures_rhai").to_string()
    }

    /// Scenario « script simple retourne une Map JSON » : `inputs.name` est exposé au script, la
    /// `Map` rendue par `eval_map_json` ressort telle quelle, sans enveloppe.
    #[tokio::test]
    async fn script_simple_retourne_une_map_json() {
        let step = RhaiStep::default();
        let mut inputs: HashMap<String, Value> = HashMap::new();
        inputs.insert("name".to_string(), json!("Ada"));
        let rendu = step
            .run(
                &run_info(),
                json!({ "script": "#{ greeting: \"hello \" + inputs.name }" }),
                inputs,
            )
            .await
            .expect("le script se réduit à une Map, run devait rendre un Ok");
        assert_eq!(rendu, json!({ "greeting": "hello Ada" }));
    }

    /// Scenario « config sans champ script est rejeté avant toute évaluation » : l'erreur vient
    /// de la désérialisation (`from_value` seul), jamais de Rhai — le message porte le préfixe
    /// contractuel et le manquement rapporté par serde, et aucune trace d'exécution de script
    /// n'apparaît. Le « aucun `Script` construit » n'est observable que par là : assertion sur le
    /// message seul, consignée dans le rapport de l'implementer.
    #[tokio::test]
    async fn config_sans_script_est_rejete_avant_toute_evaluation() {
        let step = RhaiStep::default();
        let Err(erreur) = step
            .run(&run_info(), json!({ "not_a_script": 1 }), no_inputs())
            .await
        else {
            panic!("une config sans `script` devait être refusée avant toute évaluation");
        };
        assert!(!erreur.retryable, "config invalide : jamais retryable");
        assert!(
            erreur.message.starts_with("config rhai invalide: "),
            "message attendu préfixé « config rhai invalide: », rendu : {:#?}",
            erreur.message
        );
        assert!(
            erreur.message.contains("missing field"),
            "le message doit venir de serde (preuve que `from_value` seul a échoué) : {:#?}",
            erreur.message
        );
        assert!(
            !erreur.message.contains("Rhai script error"),
            "aucune évaluation Rhai n'a pu avoir lieu : {:#?}",
            erreur.message
        );
    }

    /// Scenario « script qui échoue à l'exécution rend une erreur non-retryable » : `throw
    /// "boom"` remonte le texte de l'erreur Rhai portée par `vynil_core::Error`, sans retry.
    #[tokio::test]
    async fn script_qui_echoue_rend_une_erreur_non_retryable() {
        let step = RhaiStep::default();
        let Err(erreur) = step
            .run(&run_info(), json!({ "script": "throw \"boom\"" }), no_inputs())
            .await
        else {
            panic!("`throw \"boom\"` devait rendre un Err");
        };
        assert!(!erreur.retryable, "script échoué : jamais retryable");
        assert!(
            erreur.message.contains("boom"),
            "le texte de l'erreur Rhai doit transiter : {:#?}",
            erreur.message
        );
    }

    /// Scenario « script qui ne rend pas une Map échoue proprement » : `42` ne se réduit pas à
    /// une `Map` — `eval_map_json` échoue côté `vynil-core`, le message vient tel quel, sans
    /// panic et sans Ok d'une valeur non-objet.
    #[tokio::test]
    async fn script_qui_ne_rend_pas_une_map_echoue_proprement() {
        let step = RhaiStep::default();
        let rendu = step
            .run(&run_info(), json!({ "script": "42" }), no_inputs())
            .await;
        match rendu {
            Ok(valeur) => panic!("`42` ne devait jamais rendre un Ok, rendu : {valeur}"),
            Err(erreur) => {
                assert!(!erreur.retryable, "non-Map : jamais retryable");
                assert!(
                    !erreur.message.is_empty(),
                    "le message vient de `vynil_core::Error`, jamais vide"
                );
            }
        }
    }

    /// Scenario « config accessible au script au-delà du champ script » : `config.extra` est
    /// visible du script — c'est le JSON complet qui est exposé, et `RhaiConfig` n'est pas fermé
    /// aux champs inconnus.
    #[tokio::test]
    async fn config_accessible_au_script_au_dela_du_champ_script() {
        let step = RhaiStep::default();
        let rendu = step
            .run(
                &run_info(),
                json!({ "script": "#{ x: config.extra }", "extra": 7 }),
                no_inputs(),
            )
            .await
            .expect("le script se réduit à une Map, run devait rendre un Ok");
        assert_eq!(rendu, json!({ "x": 7 }));
    }

    /// Scenario « script qui boucle indéfiniment est interrompu par le plafond d'opérations » :
    /// `loop {}` rend une erreur Rhai non retryable en temps borné au lieu d'occuper un thread
    /// bloquant indéfiniment.
    #[tokio::test]
    async fn script_qui_boucle_est_interrompu_par_le_plafond() {
        let step = RhaiStep::default();
        let rendu = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            step.run(&run_info(), json!({ "script": "loop {}; #{}" }), no_inputs()),
        )
        .await
        .expect("le plafond d'opérations devait interrompre la boucle avant 30 s");
        match rendu {
            Ok(valeur) => panic!("une boucle infinie ne devait jamais rendre un Ok : {valeur}"),
            Err(erreur) => {
                assert!(
                    !erreur.retryable,
                    "un script qui boucle est déterministe : jamais retryable"
                );
                assert!(
                    erreur.message.to_lowercase().contains("operations"),
                    "erreur de dépassement d'opérations attendue : {:#?}",
                    erreur.message
                );
            }
        }
    }

    /// Scenario « deux appels successifs n'interfèrent jamais » : même instance de [`RhaiStep`],
    /// trois appels. Observable déterministe retenu (consigné au rapport) : une variable de
    /// script posée au premier appel ne doit ni survivre au second (une instance de `Script`
    /// réutilisée garderait `contamination` dans son `Scope` persistant et rendrait alors un Ok
    /// empoisonné — le test basculerait), ni invalider le moteur du troisième.
    #[tokio::test]
    async fn deux_appels_successifs_n_interferent_jamais() {
        let step = RhaiStep::default();
        // Appel A : dépose une variable de script et un input nommés, se termine en Ok.
        let mut inputs_a: HashMap<String, Value> = HashMap::new();
        inputs_a.insert("dep".to_string(), json!("Ada"));
        let rendu_a = step
            .run(
                &run_info(),
                json!({ "script": "let contamination = \"fuite\"; #{ a: contamination }" }),
                inputs_a,
            )
            .await
            .expect("l'appel A, script valide, devait rendre un Ok");
        assert_eq!(rendu_a, json!({ "a": "fuite" }));
        // Appel B : référence cette variable — elle ne doit pas exister (nouveau `Script`,
        // nouveau `Scope`). Un `Ok` ici prouverait un `Script` partagé.
        let rendu_b: Result<Value, _> = step
            .run(
                &run_info(),
                json!({ "script": "#{ b: contamination }" }),
                no_inputs(),
            )
            .await;
        match rendu_b {
            Ok(valeur) => {
                panic!("la variable de l'appel A a fui vers l'appel B (Script réutilisé) : {valeur}");
            }
            Err(erreur) => {
                assert!(!erreur.retryable, "variable absente : jamais retryable");
                assert!(
                    erreur.message.contains("contamination") && erreur.message.contains("not found"),
                    "erreur catégorisée « variable introuvable » attendue : {:#?}",
                    erreur.message
                );
            }
        }
        // Appel C : le moteur est intact, ses helpers enregistrés par `new_bare` répondent.
        let rendu_c = step
            .run(
                &run_info(),
                json!({ "script": "#{ c: base64_encode(\"x\") }" }),
                no_inputs(),
            )
            .await
            .expect("l'appel C, script valide, devait rendre un Ok");
        assert_eq!(rendu_c, json!({ "c": "eA==" }));
    }

    /// Scenario « `RhaiStep::default()` n'ouvre aucun import, `RhaiStep::new(...)` le permet » :
    /// le script `import` un module `lib`. Sans chemin de résolution, l'échec est catégorisé
    /// « Module not found » (convention `import_run`/`ErrorModuleNotFound` de `add_common`,
    /// jamais une erreur brute) ; avec le répertoire de fixture comme chemin, la fonction du
    /// module importé répond. Fidèle au source Rhai réel (rhai 1.26.1 sous `vynil-core` 0.7.7) :
    /// `import` est une instruction terminée par `;` (la forme `import("lib")::value()` évoquée
    /// par la spec n'existe pas — écart consigné au rapport) et la fixture est un module à `fn`
    /// nue, publique par défaut (`pub fn` et `export fn` ne sont pas valides pour une fonction
    /// sous cette version, vérifié en source : `tokenizer.rs`, `parser.rs`).
    #[tokio::test]
    async fn default_n_ouvre_aucun_import_new_le_permet() {
        let script = "import \"lib\" as m;\n#{ x: m::value() }";
        // default() : aucun chemin de résolution → module introuvable, erreur catégorisée.
        let par_defaut = RhaiStep::default();
        let Err(erreur) = par_defaut
            .run(&run_info(), json!({ "script": script }), no_inputs())
            .await
        else {
            panic!("sans chemin de résolution, `import \"lib\"` devait échouer");
        };
        assert!(!erreur.retryable, "module introuvable : jamais retryable");
        assert!(
            erreur.message.contains("Module not found") && erreur.message.contains("lib"),
            "l'erreur doit être catégorisée `ErrorModuleNotFound` pour `lib` : {:#?}",
            erreur.message
        );
        // new(vec![chemin]) : le même script réussit et rend la valeur du module importé.
        let avec_chemin = RhaiStep::new(vec![fixture_resolver_path()]);
        let rendu = avec_chemin
            .run(&run_info(), json!({ "script": script }), no_inputs())
            .await
            .expect("avec le chemin de fixture, l'import doit résoudre");
        assert_eq!(rendu, json!({ "x": 41 }));
    }

    /// Scenario « `with_setup` enregistre une fonction hôte appelable par le script » (#27) : la
    /// closure enregistre `double` sur le moteur de l'exécution, le script l'appelle normalement.
    #[tokio::test]
    async fn with_setup_enregistre_une_fonction_hote_appelable_par_le_script() {
        let step = RhaiStep::default().with_setup(|s, _config, _inputs| {
            s.engine.register_fn("double", |x: i64| x * 2);
        });
        let rendu = step
            .run(
                &run_info(),
                json!({ "script": "#{ v: double(21) }" }),
                no_inputs(),
            )
            .await
            .expect("la fonction hôte `double` enregistrée par `with_setup` doit répondre");
        assert_eq!(rendu, json!({ "v": 42 }));
    }

    /// Scenario « la closure de `with_setup` reçoit config et inputs » (#27) : les deux paramètres
    /// sont transmis en lecture seule à chaque closure ; `ctx_name()`/`ctx_extra()` rendent les
    /// valeurs capturées par clonage depuis les références reçues.
    #[tokio::test]
    async fn la_closure_de_with_setup_recoit_config_et_inputs() {
        let step = RhaiStep::default().with_setup(|s, config, inputs| {
            let name = inputs
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let extra = config.get("extra").and_then(Value::as_i64).unwrap_or(0);
            s.engine.register_fn("ctx_name", move || name.clone());
            s.engine.register_fn("ctx_extra", move || extra);
        });
        let mut inputs: HashMap<String, Value> = HashMap::new();
        inputs.insert("name".to_string(), json!("Ada"));
        let rendu = step
            .run(
                &run_info(),
                json!({ "script": "#{ a: ctx_name(), b: ctx_extra() }", "extra": 7 }),
                inputs,
            )
            .await
            .expect("les fonctions hôte voient config et inputs, run devait rendre un Ok");
        assert_eq!(rendu, json!({ "a": "Ada", "b": 7 }));
    }

    /// Scenario « plusieurs `with_setup` sont cumulatifs, dans l'ordre » (#27) : les deux closures
    /// sont effectives (le « dernier gagne » serait un effacement silencieux), appelées dans
    /// l'ordre d'enregistrement — pour `g` redéfinie, la règle du moteur Rhai (dernière
    /// enregistrée) prévaut.
    #[tokio::test]
    async fn plusieurs_with_setup_sont_cumulatifs_dans_l_ordre() {
        let step = RhaiStep::default()
            .with_setup(|s, _config, _inputs| {
                s.engine.register_fn("f", || 1_i64);
                s.engine.register_fn("g", || 10_i64);
            })
            .with_setup(|s, _config, _inputs| {
                s.engine.register_fn("h", || 2_i64);
                s.engine.register_fn("g", || 20_i64);
            });
        let rendu = step
            .run(
                &run_info(),
                json!({ "script": "#{ f: f(), h: h(), g: g() }" }),
                no_inputs(),
            )
            .await
            .expect("les deux closures cumulées devaient être effectives");
        assert_eq!(rendu, json!({ "f": 1, "h": 2, "g": 20 }));
    }

    /// Scenario « la closure est rappelée à chaque exécution sur un Script neuf » (#27) : le
    /// compteur capturé est incrémenté à chaque `run` (vaut 2 après deux appels), et chaque
    /// exécution a vu sa propre fonction enregistrée — la valeur rendue porte le numéro
    /// d'appel, preuve qu'aucun état de `Script` ne survit d'une exécution à l'autre.
    #[tokio::test]
    async fn la_closure_est_rappelee_a_chaque_execution_sur_un_script_neuf() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let appelee = Arc::new(AtomicUsize::new(0));
        let compteur = Arc::clone(&appelee);
        let step = RhaiStep::default().with_setup(move |s, _config, _inputs| {
            let numero = compteur.fetch_add(1, Ordering::SeqCst) + 1;
            s.engine
                .register_fn("apparitions", move || i64::try_from(numero).unwrap_or(i64::MAX));
        });
        let premier = step
            .run(
                &run_info(),
                json!({ "script": "#{ v: apparitions() }" }),
                no_inputs(),
            )
            .await
            .expect("la closure doit s'exécuter au premier run");
        assert_eq!(premier, json!({ "v": 1 }));
        let second = step
            .run(
                &run_info(),
                json!({ "script": "#{ v: apparitions() }" }),
                no_inputs(),
            )
            .await
            .expect("la closure doit être rappelée au second run, pas seulement au premier");
        assert_eq!(second, json!({ "v": 2 }));
        assert_eq!(
            appelee.load(Ordering::SeqCst),
            2,
            "une closure par run, jamais mise en cache"
        );
    }

    /// Scenario « la closure peut appeler du code async par `block_on` dans le pool bloquant »
    /// (#27) : la closure capture un `Handle` de runtime multi-thread, la fonction Rhai qu'elle
    /// enregistre y fait `block_on` — légitime car elle s'exécute sur un thread du pool
    /// bloquant, jamais un thread de travail. Pas de deadlock, pas de panic « Cannot start a
    /// runtime ».
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn la_closure_peut_appeler_du_code_async_par_block_on_dans_le_pool_bloquant() {
        let handle = tokio::runtime::Handle::current();
        let step = RhaiStep::default().with_setup(move |s, _config, _inputs| {
            let handle = handle.clone();
            s.engine
                .register_fn("slow", move || handle.block_on(std::future::ready(5_i64)));
        });
        let rendu = step
            .run(&run_info(), json!({ "script": "#{ v: slow() }" }), no_inputs())
            .await
            .expect("block_on sur le Handle capturé doit rendre 5, sans deadlock");
        assert_eq!(rendu, json!({ "v": 5 }));
    }

    /// Scenario « une closure de `with_setup` qui panique est traduite en erreur non-retryable »
    /// (#27) — premier chemin de test de la branche `JoinError` (`Handles`, couverture qui
    /// n'était que lecture depuis 2026-09-23) : le panic de la closure est capturé par le
    /// `spawn_blocking`, le message porte le préfixe contractuel, aucun panic ne remonte au
    /// test. La sonde (seconde closure, compteur) prouve que les closures suivantes ne sont pas
    /// appelées — donc que le script n'a pas été évalué.
    #[tokio::test]
    async fn une_closure_de_with_setup_qui_panique_est_traduite_en_erreur_non_retryable() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let sonde = Arc::new(AtomicUsize::new(0));
        let sonde_appel = Arc::clone(&sonde);
        let step = RhaiStep::default()
            .with_setup(|_s, _config, _inputs| panic!("setup boom"))
            .with_setup(move |_s, _config, _inputs| {
                let _ = sonde_appel.fetch_add(1, Ordering::SeqCst);
            });
        // Script valide : s'il avait été évalué, `run` rendrait un Ok — l'Err attendu prouve
        // l'interruption avant l'évaluation, la sonde à 0 qu'aucune closure suivante n'a tourné.
        let Err(erreur) = step
            .run(&run_info(), json!({ "script": "#{ v: 1 }" }), no_inputs())
            .await
        else {
            panic!("une closure qui panique ne devait jamais rendre un Ok");
        };
        assert!(!erreur.retryable, "panic de closure : jamais retryable");
        assert!(
            erreur.message.starts_with("rhai task panicked: "),
            "message attendu préfixé « rhai task panicked: », rendu : {:#?}",
            erreur.message
        );
        assert_eq!(
            sonde.load(Ordering::SeqCst),
            0,
            "les closures suivantes ne sont pas appelées après le panic, et le script n'a pas été évalué"
        );
    }

    /// Scenario « sans `with_setup` le comportement est inchangé » (#27) : `Default` et
    /// `new(vec![])` sans closure gardent les Scenario préexistants à l'identique (verrouillés
    /// par les sept tests ci-dessus, inchangés) ; une fonction hôte non enregistrée est une
    /// erreur Rhai non retryable, jamais un comportement par défaut ajouté par la crate. Test
    /// de non-régression : il verte d'emblée par construction — le Scenario décrit précisément
    /// une invariance (écart consigné au rapport de l'implementer).
    #[tokio::test]
    async fn sans_with_setup_le_comportement_est_inchange() {
        for step in [RhaiStep::default(), RhaiStep::new(Vec::new())] {
            let mut inputs: HashMap<String, Value> = HashMap::new();
            inputs.insert("name".to_string(), json!("Ada"));
            let rendu = step
                .run(
                    &run_info(),
                    json!({ "script": "#{ greeting: \"hello \" + inputs.name }" }),
                    inputs,
                )
                .await
                .expect("sans with_setup, le script simple doit se comporter comme avant #27");
            assert_eq!(rendu, json!({ "greeting": "hello Ada" }));

            let Err(erreur) = step
                .run(&run_info(), json!({ "script": "#{ v: double(1) }" }), no_inputs())
                .await
            else {
                panic!("`double` n'est enregistrée par aucune closure : le script devait échouer");
            };
            assert!(!erreur.retryable, "fonction introuvable : jamais retryable");
            assert!(
                erreur.message.contains("double") && erreur.message.to_lowercase().contains("not found"),
                "erreur Rhai « fonction introuvable » attendue pour `double` : {:#?}",
                erreur.message
            );
        }
    }

    /// Scenario « le script n'est jamais rendu mais les autres champs de config le sont »
    /// (2026-10-06) : le rendu central (`render_config`, ./template.sdd, sous le contrat de
    /// ./dispatcher.sdd) précède `run`. `script` doit être recopié intact (`raw_fields` du kind),
    /// `nom` rendu ; le script lit `config.nom` déjà rendu.
    #[tokio::test]
    async fn le_script_n_est_jamais_rendu_mais_les_autres_champs_de_config_le_sont() {
        let mut inputs: HashMap<String, Value> = HashMap::new();
        inputs.insert("a".to_string(), json!("Ada"));
        let config = json!({
            "script": r#"#{ s: "{{inputs.a}}", v: config.nom }"#,
            "nom": "{{inputs.a}}"
        });
        let config_rendue = render_config(&config, &run_info(), &inputs, RhaiStep::default().raw_fields())
            .expect("le rendu central de la config ne doit pas échouer");
        let rendu = RhaiStep::default()
            .run(&run_info(), config_rendue, inputs)
            .await
            .expect("le script se réduit à une Map, run devait rendre un Ok");
        assert_eq!(rendu, json!({ "s": "{{inputs.a}}", "v": "Ada" }));
    }

    /// Scenario « le script lit l'identité du run » (2026-10-06) : la variable `run` expose
    /// `run_key` et `depth` du `RunInfo` reçu par `run`.
    #[tokio::test]
    async fn le_script_lit_l_identite_du_run() {
        let run = RunInfo {
            run_key: "r1".into(),
            step_id: "s1".into(),
            depth: 2,
            vars: json!({}),
            trigger: None,
        };
        let rendu = RhaiStep::default()
            .run(
                &run,
                json!({ "script": "#{ k: run.run_key, d: run.depth }" }),
                no_inputs(),
            )
            .await
            .expect("la variable `run` doit être disponible au script");
        assert_eq!(rendu, json!({ "k": "r1", "d": 2 }));
    }

    /// Scenario « la fonction render utilise le contexte du run » (2026-10-06) : `render` rend
    /// une chaîne avec les `inputs` du step, comme la config d'un autre kind.
    #[tokio::test]
    async fn la_fonction_render_utilise_le_contexte_du_run() {
        let mut inputs: HashMap<String, Value> = HashMap::new();
        inputs.insert("a".to_string(), json!("Ada"));
        let rendu = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": r#"#{ m: render("salut {{inputs.a}}") }"# }),
                inputs,
            )
            .await
            .expect("render doit rendre la chaîne avec le contexte du step");
        assert_eq!(rendu, json!({ "m": "salut Ada" }));
    }

    /// Scenario « render échoue en erreur de script non retryable » (2026-10-06) : une variable
    /// absente en mode strict fait échouer le script, non retryable, message porteur de
    /// `template invalide`.
    #[tokio::test]
    async fn render_echoue_en_erreur_de_script_non_retryable() {
        let Err(erreur) = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": r#"#{ m: render("{{inputs.absent}}") }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("une variable absente dans `render` devait faire échouer le script");
        };
        assert!(!erreur.retryable, "erreur de rendu : jamais retryable");
        assert!(
            erreur.message.contains("template invalide"),
            "message attendu porteur de « template invalide » : {:#?}",
            erreur.message
        );
    }

    /// Scenario « `raw_fields` du kind rhai » (2026-10-06) : le registre expose `&["script"]` pour
    /// le kind `"rhai"`.
    #[test]
    fn raw_fields_du_kind_rhai_vaut_script() {
        let mut registre = StepRegistry::new();
        registre
            .register(RhaiStep::default())
            .expect("l'enregistrement d'un kind neuf ne doit pas échouer");
        assert_eq!(registre.raw_fields("rhai"), Some(&["script"][..]));
    }

    /// Scenario « le moteur n'expose ni l'environnement du processus ni les accès hôtes »
    /// (A4, `FR-16`, « Liste blanche » ; amendé 2026-11-01 : la moitié `sleep` est retirée du
    /// Scenario — `sleep` vient du `lang_core` de rhai, substrat accepté (`DEC-8`), et sera
    /// verrouillée par le Scenario réservé A5 « un script bloqué dans sleep rend le timeout sans
    /// attendre le fil ») : `get_env` (groupe hôte `core_host`) n'est jamais enregistré par
    /// `build_script` — le script échoue en erreur Rhai « fonction inconnue » non retryable.
    #[tokio::test]
    async fn le_moteur_n_expose_ni_lenvironnement_du_processus_ni_les_acces_hotes() {
        let Err(erreur) = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": r#"#{ v: get_env("HOME") }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("`get_env` ne doit jamais être atteignable par un script, run devait rendre un Err");
        };
        assert!(!erreur.retryable, "fonction inconnue : jamais retryable");
        assert!(
            erreur.message.contains("get_env") && erreur.message.to_lowercase().contains("not found"),
            "`get_env` doit être désignée comme fonction inconnue : {:#?}",
            erreur.message
        );
    }

    /// Scenario « fichiers et shell restent absents même quand les features de `vynil-core` sont
    /// actives » (A4, `FR-16`) : le graphe de test compile `vynil-core` avec `fs` et `shell`
    /// (dev-dependency, /miryad-core.sdd tâche A1) ; la liste blanche ne doit jamais appeler leurs
    /// registrars. La sonde `Script::new_bare` du même test prouve que `is_file` (nom lu au source
    /// de `fs_fns`) et `shell_run` (source de `shell_fns`) existent bien dans ce graphe — c'est le
    /// contraste qui attribue leur absence à la liste blanche, non à un défaut de features.
    #[tokio::test]
    async fn fichiers_et_shell_resten_absents_meme_quand_les_features_de_vynil_core_sont_actives() {
        for (script, fonction) in [
            (
                r#"#{ v: is_file("/miryad-a4-sentinelle-inexistante") }"#,
                "is_file",
            ),
            (r#"#{ v: shell_run("true") }"#, "shell_run"),
        ] {
            let Err(erreur) = RhaiStep::default()
                .run(&run_info(), json!({ "script": script }), no_inputs())
                .await
            else {
                panic!(
                    "`{fonction}` ne doit jamais être atteignable par un script, run devait rendre un Err"
                );
            };
            assert!(!erreur.retryable, "fonction inconnue : jamais retryable");
            assert!(
                erreur.message.contains(fonction) && erreur.message.to_lowercase().contains("not found"),
                "`{fonction}` doit être désignée comme fonction inconnue : {:#?}",
                erreur.message
            );
        }
        // Sonde de contraste : les deux mêmes fonctions répondent sous `Script::new_bare` — elles
        // sont compilées dans ce graphe (features `fs` et `shell` via la dev-dependency).
        let mut sonde = Script::new_bare(Vec::new());
        let present = sonde
            .eval(r#"is_file("/miryad-a4-sentinelle-inexistante")"#)
            .expect("le registrar `fs` est compilé dans le graphe de test (dev-dependency `fs`)");
        assert_eq!(
            present.as_bool(),
            Ok(false),
            "`is_file` doit répondre sous `new_bare`"
        );
        let code = sonde
            .eval(r#"shell_run("true")"#)
            .expect("le registrar `shell` est compilé dans le graphe de test (dev-dependency `shell`)");
        assert_eq!(
            code.as_int(),
            Ok(0),
            "`shell_run` doit répondre 0 sous `new_bare` (code de sortie)"
        );
    }

    /// Scenario « les helpers purs restent disponibles » (A4, `FR-16`) : la liste blanche garde les
    /// trois registrars — au moins une fonction de chaque groupe : `crypto` (`sha256`,
    /// `crc32_hash`), `core` (`date_now`/`format`, `yaml_encode`, `glob`), `semver` (`semver_from`
    /// et `<`) ; les shims `import_run`/`import_template` d'`add_common`
    /// sautent silencieusement un module absent (trace `log_debug`, jamais erreur). Test
    /// d'invariance : vert d'emblée sous le `new_bare` actuel — il rougit si `build_script`
    /// enregistrait trop peu.
    #[tokio::test]
    async fn les_helpers_purs_resten_disponibles() {
        // `crc32_hash` rend un `u32` rhai que `eval_map_json` ne sait sérialiser qu'en chaîne du
        // nom de type (et sans `==` mélangé `u32`/`i64`) : sa valeur est rendue via `to_string`.
        let script = r#"
import_run("zz_module_absent", #{});
import_template("zz_module_absent", #{});
#{
    sha: sha256("hello"),
    crc: to_string(crc32_hash("hello")),
    glob_hit: glob("miryad.txt", "*.txt"),
    glob_miss: glob("miryad.txt", "*.rs"),
    yml: yaml_encode(#{ k: 1 }),
    semver_lt: semver_from("1.2.3") < semver_from("2.0.0"),
    chrono_type: type_of(date_now()),
    chrono_year: date_now().format("%Y"),
}"#;
        let rendu = RhaiStep::default()
            .run(&run_info(), json!({ "script": script }), no_inputs())
            .await
            .unwrap_or_else(|erreur| {
                panic!(
                    "les six registrars purs et les shims devaient tous répondre : {}",
                    erreur.message
                )
            });
        assert_eq!(
            rendu["sha"],
            json!("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"),
            "`crypto` : sha256(\"hello\")"
        );
        assert_eq!(
            rendu["crc"],
            json!("907060870"),
            "`crypto` : crc32(\"hello\") = 0x3610A686"
        );
        assert_eq!(rendu["glob_hit"], json!(true), "`glob` : match de *.txt");
        assert_eq!(rendu["glob_miss"], json!(false), "`glob` : non-match *.rs");
        assert_eq!(
            rendu["yml"],
            json!("k: 1\n"),
            "`yaml` : yaml_encode trié, terminé par un saut de ligne"
        );
        assert_eq!(rendu["semver_lt"], json!(true), "`semver` : comparaison d'ordres");
        assert_eq!(
            rendu["chrono_type"],
            json!("DateTimeHandler"),
            "`chrono` : date_now et type enregistré"
        );
        let annee: u32 = rendu["chrono_year"]
            .as_str()
            .unwrap_or_default()
            .parse()
            .expect("l'année rendue par `format(\"%Y\")` est un nombre");
        assert!(
            (2020..=2100).contains(&annee),
            "`chrono` : année plausible, rendu {annee}"
        );
    }

    /// Scenario « `log_info` émet un événement `tracing` du step » (A4, `FR-17`) : chaque `log_*`
    /// émet au niveau qui lui correspond, porte le message et les champs structurés `run_key` et
    /// `step_id` du step — et rien d'autre.
    #[tokio::test]
    async fn log_info_emet_un_evenement_tracing_du_step() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let journal = CaptureJournal::default();
        // Le garde thread-local de l'idiome `auth/oidc.rs` n'atteindrait pas les événements émis
        // dans le pool `spawn_blocking` : c'est le subscriber global qui joue le rôle de capture.
        // Sans effet sur les tests voisins : aucun n'installe de subscriber global (vérifié au
        // source à l'implémentation A4) et la couche ne retient que la cible de ce fichier.
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry::Registry::default().with(CoucheJournal(journal.clone())),
        )
        .expect("aucun autre test de la crate n'installe de subscriber global");

        let run = RunInfo {
            run_key: "r1".into(),
            step_id: "s1".into(),
            depth: 0,
            vars: json!({}),
            trigger: None,
        };

        let rendu = RhaiStep::default()
            .run(
                &run,
                json!({ "script": r#"log_info("bonjour"); #{ ok: true }"# }),
                no_inputs(),
            )
            .await
            .unwrap_or_else(|erreur| {
                panic!(
                    "log_info ne doit pas faire échouer le script : {}",
                    erreur.message
                )
            });
        assert_eq!(rendu, json!({ "ok": true }));

        let evenement = trouver_evenement(&journal, "bonjour").expect("un événement de message `bonjour`");
        assert_eq!(
            evenement.niveau,
            tracing::Level::INFO,
            "log_info doit émettre au niveau INFO"
        );
        assert_champs_du_step(&evenement, "r1", "s1");

        // Les trois autres niveaux, chacun le sien (« log_debug, log_warn et log_error émettent
        // chacun leur niveau »).
        for (fonction, niveau, message) in [
            ("log_debug", tracing::Level::DEBUG, "a4-sonde-debug"),
            ("log_warn", tracing::Level::WARN, "a4-sonde-warn"),
            ("log_error", tracing::Level::ERROR, "a4-sonde-error"),
        ] {
            let script = format!(r#"{fonction}("{message}"); #{{}}"#);
            let rendu = RhaiStep::default()
                .run(&run, json!({ "script": script }), no_inputs())
                .await
                .unwrap_or_else(|erreur| {
                    panic!(
                        "`{fonction}` ne doit pas faire échouer le script : {}",
                        erreur.message
                    )
                });
            assert_eq!(rendu, json!({}));
            let evenement = trouver_evenement(&journal, message)
                .unwrap_or_else(|| panic!("un événement de message `{message}`"));
            assert_eq!(
                evenement.niveau, niveau,
                "`{fonction}` doit émettre au niveau {niveau}"
            );
            assert_champs_du_step(&evenement, "r1", "s1");
        }
    }

    /// Scenario « un script qui dépasse `timeout_secs` est interrompu » (A5, `FR-18`) : le plafond
    /// d'opérations est levé par `set_max_operations(0)` (0 = illimité, rhai 1.26.1) — seule la
    /// durée peut arrêter `loop {}`. Le rendu est un `StepError` non retryable dont le message est
    /// le rendu de `WorkflowError::ScriptTimeout { seconds: 1 }` (préfixe `MRD-WORKFLOW-009`), en
    /// moins de 5 s. Le garde externe de 30 s ne doit jamais sonner en vert (rendu à ~1 s) : il
    /// borne la phase rouge, où `timeout_secs` est ignoré et la boucle file sans fin. Que le fil
    /// bloquant s'arrête de lui-même peu après est prouvé par la fin du test elle-même : la
    /// destruction du runtime tokio en attente des tâches bloquantes, un fil qui ne s'arrêterait
    /// pas ferait suspendre le test plutôt que le passer.
    #[tokio::test]
    async fn un_script_qui_depasse_timeout_secs_est_interrompu() {
        let step = RhaiStep::default().with_setup(|s, _config, _inputs| {
            s.engine.set_max_operations(0);
        });
        let debut = std::time::Instant::now();
        let resultat = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            step.run(
                &run_info(),
                json!({ "script": "loop {}", "timeout_secs": 1 }),
                no_inputs(),
            ),
        )
        .await
        .expect("`timeout_secs` devait rendre une erreur en moins de 30 s");
        let duree = debut.elapsed();
        match resultat {
            Ok(valeur) => panic!("une boucle sans plafond ne devait jamais rendre un Ok : {valeur}"),
            Err(erreur) => {
                assert!(
                    !erreur.retryable,
                    "durée dépassée : rejouer dépasserait de nouveau, jamais retryable"
                );
                assert!(
                    erreur.message.starts_with("MRD-WORKFLOW-009"),
                    "message attendu préfixé `MRD-WORKFLOW-009` : {:#?}",
                    erreur.message
                );
                assert_eq!(
                    erreur.message,
                    WorkflowError::ScriptTimeout { seconds: 1 }.to_string(),
                    "le message est le rendu de `ScriptTimeout {{ seconds: 1 }}`"
                );
                assert!(
                    duree < std::time::Duration::from_secs(5),
                    "rendu attendu en moins de 5 s, mesuré {duree:?}"
                );
            }
        }
    }

    /// Scenario « `sleep(INT)` est interrompu par l'annulation » (2026-11-12) : `sleep(INT)` de
    /// `core` se réveille à l'annulation du jeton, le script est terminé (`ErrorTerminated`,
    /// non rattrapable) et le fil libère son moteur. Sonde : une closure de `setups` enregistre
    /// une fonction qui capture un `Arc` neuf par exécution ; le `Weak` correspondant doit tomber
    /// à zéro dans les 3 s suivant le `ScriptTimeout` (un fil dormant ~10 s garderait le moteur).
    #[tokio::test]
    async fn sleep_int_est_interrompu_par_l_annulation() {
        let sonde: std::sync::Arc<std::sync::Mutex<Option<std::sync::Weak<()>>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let partage = std::sync::Arc::clone(&sonde);
        let etape = RhaiStep::default().with_setup(move |s, _, _| {
            let jeton = std::sync::Arc::new(());
            if let Ok(mut case) = partage.lock() {
                *case = Some(std::sync::Arc::downgrade(&jeton));
            }
            s.engine.register_fn("sonde", move || {
                let _ = &jeton;
            });
        });
        let resultat = etape
            .run(
                &run_info(),
                json!({ "script": "sleep(10); #{}", "timeout_secs": 1 }),
                no_inputs(),
            )
            .await;
        let erreur = resultat.expect_err("le timeout de 1 s doit expirer");
        assert!(
            erreur.message.starts_with("MRD-WORKFLOW-009"),
            "{:#?}",
            erreur.message
        );
        let faible = sonde
            .lock()
            .ok()
            .and_then(|case| case.clone())
            .expect("la closure de setup a dû s'exécuter");
        let limite = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while faible.strong_count() > 0 && std::time::Instant::now() < limite {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            faible.strong_count(),
            0,
            "`sleep(INT)` aurait dû être interrompu : le moteur est resté vivant"
        );
    }

    /// Scenario « un script bloqué dans `sleep` rend le timeout sans attendre le fil »
    /// (A5, `FR-18`, arbitrage `DEC-8` du 2026-11-01) : `sleep` vient du `lang_core` de rhai,
    /// bloquant pour le fil et non coopératif. Le rendu de l'erreur `ScriptTimeout` doit survenir
    /// en moins de 5 s alors que le `sleep(10)` survit dans son fil jusqu'à son terme — assertion
    /// du message à ~1 s puis de la durée, la seule preuve que le retour n'a pas attendu le fil.
    /// Le test lui-même dure ~10 s : la destruction du runtime tokio en attend le fil survivant,
    /// comportement accepté et non un échec.
    #[tokio::test]
    async fn un_script_bloque_dans_sleep_rend_le_timeout_sans_attendre_le_fil() {
        let debut = std::time::Instant::now();
        let resultat = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": "sleep(10); #{}", "timeout_secs": 1 }),
                no_inputs(),
            )
            .await;
        let duree = debut.elapsed();
        match resultat {
            Ok(valeur) => {
                panic!("`sleep(10)` ne devait pas s'achever avant `timeout_secs` 1, rendu : {valeur}")
            }
            Err(erreur) => {
                assert!(!erreur.retryable, "durée dépassée : jamais retryable");
                assert!(
                    erreur.message.starts_with("MRD-WORKFLOW-009"),
                    "message attendu préfixé `MRD-WORKFLOW-009` : {:#?}",
                    erreur.message
                );
                assert_eq!(
                    erreur.message,
                    WorkflowError::ScriptTimeout { seconds: 1 }.to_string(),
                    "le message est le rendu de `ScriptTimeout {{ seconds: 1 }}`"
                );
                assert!(
                    duree < std::time::Duration::from_secs(5),
                    "le rendu ne doit pas attendre la fin du `sleep` : mesuré {duree:?}"
                );
            }
        }
    }

    /// Scenario « `timeout_secs` hors bornes est une config invalide » (A5, `FR-18`) : `0` et
    /// `3601` sont refusés avant toute évaluation, au message exact du `Must` ; `3600` est la
    /// borne haute valide — la même config est alors acceptée et le script évalué. Le cas absent
    /// (défaut 300) est verrouillé par tous les autres tests du module, qui n'ont pas de
    /// `timeout_secs` et doivent rester verts à l'identique.
    #[tokio::test]
    async fn timeout_secs_hors_bornes_est_une_config_invalide() {
        for valeur in [0_u64, 3601] {
            let config = json!({ "script": "#{}", "timeout_secs": valeur });
            match RhaiStep::default().run(&run_info(), config, no_inputs()).await {
                Ok(rendu) => {
                    panic!(
                        "`timeout_secs` {valeur} devait être refusé avant toute évaluation, rendu : {rendu}"
                    )
                }
                Err(erreur) => {
                    assert!(
                        !erreur.retryable,
                        "`timeout_secs` {valeur} hors bornes : jamais retryable"
                    );
                    assert_eq!(
                        erreur.message,
                        "config rhai invalide: timeout_secs doit être compris entre 1 et 3600",
                        "message exact du `Must` « Durée d'exécution » pour `timeout_secs` {valeur}"
                    );
                }
            }
        }
        // 3600 est dans `1..=MAX_TIMEOUT_SECS` : config acceptée, script évalué normalement.
        let rendu = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": "#{ ok: true }", "timeout_secs": 3600 }),
                no_inputs(),
            )
            .await
            .expect("3600 est la borne haute valide : la config doit être acceptée et le script évalué");
        assert_eq!(rendu, json!({ "ok": true }));
    }

    /// Scenario « une récursion jusqu'au plafond ne fait pas avorter le processus » (A6, 2026-10-30,
    /// `dsd/miryad-core/workflow.md` `OI-9` ; amendé 2026-11-01 — arbitrage rendu : fil dédié de
    /// 256 Mio) : le script du Scenario s'appelle lui-même sans cas de base et doit être arrêté
    /// par `set_max_call_levels(512)` de `build_script` avant que les ~512 couches n'épuisent la
    /// pile native — la mesure A6 du 2026-11-01 sur la pile de ~2 Mio du `spawn_blocking` faisait
    /// avorter le processus dès 144 niveaux en debug. Ce test ne corrige aucun plafond. Le message
    /// attendu désigne le dépassement des niveaux d'appels : rhai 1.26.1 rend ce dépassement sous
    /// la variante `ErrorStackOverflow` (« Stack overflow », lu au source : `func/script.rs`,
    /// `types/error.rs`) ; c'est la seule voie d'apparition de ce texte dans ce test, un
    /// débordement de pile natif n'ayant pas de message — il avorte. Le test tourne dans les
    /// conditions du step réel : via `RhaiStep::run`, donc dans le fil dédié d'évaluation à pile
    /// dimensionnée (`SCRIPT_STACK_SIZE`), jamais dans le fil du test.
    #[tokio::test]
    async fn une_recursion_jusqu_au_plafond_ne_fait_pas_avorter_le_processus() {
        let step = RhaiStep::default();
        let resultat = step
            .run(
                &run_info(),
                json!({ "script": "fn f(n) { f(n + 1) } f(0); #{}" }),
                no_inputs(),
            )
            .await;
        match resultat {
            Ok(valeur) => panic!(
                "une récursion sans cas de base devait échouer sur le plafond d'appels de Rhai, rendu : {valeur}"
            ),
            Err(erreur) => {
                assert!(
                    !erreur.retryable,
                    "récursion plafonnée : déterministe vis-à-vis de l'entrée, jamais retryable"
                );
                assert!(
                    erreur.message.to_lowercase().contains("stack overflow"),
                    "le message doit désigner le dépassement des niveaux d'appels de Rhai \
                     (`ErrorStackOverflow` sous rhai 1.26.1) : {:#?}",
                    erreur.message
                );
            }
        }
    }

    /// Scenario « `vars` est lisible, modifiable localement et sans panique » (B6, 2026-10-30,
    /// lot B, `FR-14`, `CON-8`, « Variables de run ») : `RunInfo.vars` est posée comme variable
    /// ordinaire `vars` à côté de `inputs` et `run`. Trois temps sur la même instance et le même
    /// `RunInfo` : lecture (`{"a": "p1"}`), modification locale sans panique — `vars.project = "x"`
    /// ne doit jamais toucher le piège de la constante map (`set_dynamic`, jamais `push_constant`) —
    /// puis relecture `p1` au run suivant : le moteur est neuf à chaque exécution, la modification
    /// ne se propage ni aux autres steps ni au run.
    #[tokio::test]
    async fn vars_est_lisible_modifiable_localement_et_sans_panique() {
        let run = RunInfo {
            run_key: "r1".into(),
            step_id: "s1".into(),
            depth: 0,
            vars: json!({ "project": "p1" }),
            trigger: None,
        };
        let step = RhaiStep::default();
        let premier = step
            .run(&run, json!({ "script": "#{ a: vars.project }" }), no_inputs())
            .await
            .expect("la variable `vars` doit être lisible par le script");
        assert_eq!(
            premier,
            json!({ "a": "p1" }),
            "`vars.project` lu depuis RunInfo.vars"
        );
        let second = step
            .run(
                &run,
                json!({ "script": "vars.project = \"x\"; #{ b: vars.project }" }),
                no_inputs(),
            )
            .await
            .expect("modifier `vars` dans un script est légal (variable ordinaire) : jamais de panique");
        assert_eq!(
            second,
            json!({ "b": "x" }),
            "la modification est visible dans le script qui la fait"
        );
        let troisieme = step
            .run(&run, json!({ "script": "#{ a: vars.project }" }), no_inputs())
            .await
            .expect("un run suivant avec les mêmes `vars` doit relire `p1`");
        assert_eq!(
            troisieme,
            json!({ "a": "p1" }),
            "la modification est locale à l'exécution : moteur neuf à chaque `run`"
        );
    }

    /// Répertoire temporaire unique pour les `Scenario` de résolveur de modules (aucune crate
    /// `tempfile` en dev-dependencies) : nom dérivé du pid et d'un compteur, créé par l'appelant,
    /// supprimé en fin de test (meilleure effort — une panique en phase rouge le laisse dans
    /// `/tmp`, sans collision car le pid change à chaque exécution).
    fn temp_dir(nom: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static COMPTEUR: AtomicUsize = AtomicUsize::new(0);
        let unique = COMPTEUR.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("miryad_rhai_{nom}_{pid}_{unique}"));
        std::fs::create_dir_all(&dir).expect("répertoire temporaire créé");
        dir
    }

    /// Scenario « print et debug partent dans les traces, bornés » (2026-12-14, `DEC-17`) : le
    /// moteur de [`build_script`](super::build_script) est évalué **sur le fil du test** (pas via
    /// `run`, donc ni pool bloquant ni fil dédié) ; `print` et `debug` deviennent des événements
    /// `tracing` de niveau DEBUG portant `run_key` et `step_id`, le texte étant borné à 4096 octets
    /// (coupé sur une frontière de caractère, suivi de `…`). La capture est **thread-local**
    /// (`with_default`) : les événements émis sur ce fil n'atteignent pas le subscriber global posé
    /// par le test `log_info`, et aucun test voisin n'est affecté.
    #[tokio::test]
    async fn print_et_debug_partent_dans_les_traces_bornes() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let journal = CaptureJournal::default();
        let run = RunInfo {
            run_key: "r1".into(),
            step_id: "s1".into(),
            depth: 0,
            vars: json!({}),
            trigger: None,
        };
        let grand = "x".repeat(10_000);
        let script = format!(r#"print("salut"); debug(42); print("{grand}");"#);

        crate::test_trace::with_default(
            tracing_subscriber::registry::Registry::default().with(CoucheJournal(journal.clone())),
            || {
                let mut moteur = super::build_script(Vec::new(), &run);
                let _ = moteur
                    .eval(&script)
                    .expect("print/debug ne doivent pas faire échouer le script");
            },
        );

        let evenements = journal.0.lock().expect("test mutex is not poisoned");
        assert_eq!(
            evenements.len(),
            3,
            "print, debug puis print : trois événements `debug` attendus"
        );
        for evenement in evenements.iter() {
            assert_eq!(
                evenement.niveau,
                tracing::Level::DEBUG,
                "print et debug émettent tous deux au niveau DEBUG"
            );
            assert_champs_du_step(evenement, "r1", "s1");
        }
        // Le dernier texte (le `print` de 10 000 caractères) est borné à 4096 octets plus `…`.
        let dernier = evenements.last().expect("au moins un événement capturé");
        let message = dernier
            .champs
            .iter()
            .find(|(nom, _)| nom == "message")
            .map(|(_, valeur)| valeur.as_str())
            .expect("un champ `message`");
        assert!(
            message.ends_with('…'),
            "le texte borné se termine par `…` : {message:?}"
        );
        let prefix = message.strip_suffix('…').expect("`…` retiré du texte borné");
        assert!(
            prefix.len() <= 4096,
            "le texte borné fait au plus 4096 octets (mesuré {})",
            prefix.len()
        );
        assert!(
            prefix.len() < 10_000,
            "la borne a bien coupé le texte de 10 000 caractères (préfixe de {} octets)",
            prefix.len()
        );
    }

    /// Scenario « un import absolu ou remontant est refusé » (2026-12-14, `DEC-17`) : `import
    /// "../m"` (composant `..`) et `import "<chemin absolu>"` (absolu) sont refusés **sans accès
    /// disque**, au message `import refusé hors du resolver_path: <p>` où `<p>` est le chemin tel
    /// qu'écrit par le script. Le message ne cite jamais le chemin de la racine de résolution (le
    /// « chemin du répertoire » du `Scenario`) — seul `<p>`, fourni par le script, y figure.
    #[tokio::test]
    async fn un_import_absolu_ou_remontant_est_refuse() {
        let base = std::fs::canonicalize(temp_dir("absolu")).expect("base canonicalisée");
        // Racine de résolution `base/racine` ; module `base/module.rhai` dans son répertoire parent.
        let root = base.join("racine");
        std::fs::create_dir_all(&root).expect("racine créée");
        let module_parent = base.join("module.rhai");
        std::fs::write(&module_parent, "fn value() { 7 }").expect("module parent écrit");

        let root_str = root.to_string_lossy().into_owned();
        let step = RhaiStep::new(vec![root_str.clone()]);
        let run = run_info();

        // `import "../module"` : composant `..` → refus, sans accès disque.
        let Err(erreur) = step
            .run(
                &run,
                json!({ "script": "import \"../module\" as m; #{ v: m::value() }" }),
                no_inputs(),
            )
            .await
        else {
            panic!("`import \"../module\"` devait être refusé");
        };
        assert!(!erreur.retryable, "refus d'import : jamais retryable");
        assert!(
            erreur.message.contains("import refusé hors du resolver_path"),
            "message attendu : {:#?}",
            erreur.message
        );
        assert!(
            !erreur.message.contains(&root_str),
            "le message ne cite pas la racine de résolution : {:#?}",
            erreur.message
        );

        // `import "<chemin absolu du module>"` : absolu → refus. `<p>` est le chemin absolu tel que
        // le script l'a écrit ; la racine de résolution ne doit jamais y figurer.
        let script_absolu = format!("import \"{}\" as m; #{{}}", module_parent.to_string_lossy());
        let Err(erreur) = step
            .run(&run, json!({ "script": script_absolu }), no_inputs())
            .await
        else {
            panic!("`import \"<absolu>\"` devait être refusé");
        };
        assert!(!erreur.retryable, "refus d'import : jamais retryable");
        assert!(
            erreur.message.contains("import refusé hors du resolver_path"),
            "message attendu : {:#?}",
            erreur.message
        );
        assert!(
            !erreur.message.contains(&root_str),
            "le message ne cite pas la racine de résolution : {:#?}",
            erreur.message
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « un lien symbolique sortant est refusé, un lien interne passe » (2026-12-14,
    /// `DEC-17`) : `root/dehors.rhai` est un lien vers un fichier hors de la racine → refus (le
    /// chemin **réel**, liens suivis, sort de la racine) ; la disposition d'une `ConfigMap`
    /// Kubernetes (`..2026/module.rhai`, `..data → ..2026`, `module.rhai → ..data/module.rhai`) est
    /// un lien **interne** à la racine → passe et rend la valeur exportée.
    #[tokio::test]
    async fn un_lien_symbolique_sortant_est_refuse_un_lien_interne_passe() {
        let base = std::fs::canonicalize(temp_dir("symlink")).expect("base canonicalisée");
        // Cible hors de la racine, pour le lien sortant.
        let hors = base.join("hors.rhai");
        std::fs::write(&hors, "fn value() { 99 }").expect("hors écrit");
        let root = base.join("racine");
        std::fs::create_dir_all(&root).expect("racine créée");
        // Lien sortant : root/dehors.rhai → hors.rhai (hors de la racine).
        std::os::unix::fs::symlink(&hors, root.join("dehors.rhai")).expect("lien sortant créé");
        // Disposition ConfigMap : ..2026/module.rhai, ..data → ..2026, module.rhai → ..data/module.rhai.
        let dir_2026 = root.join("..2026");
        std::fs::create_dir_all(&dir_2026).expect("..2026 créé");
        std::fs::write(dir_2026.join("module.rhai"), "fn value() { 5 }").expect("module.rhai écrit");
        std::os::unix::fs::symlink("..2026", root.join("..data")).expect("..data créé");
        std::os::unix::fs::symlink("..data/module.rhai", root.join("module.rhai"))
            .expect("module.rhai (lien interne) créé");

        let step = RhaiStep::new(vec![root.to_string_lossy().into_owned()]);
        let run = run_info();

        // `import "dehors"` : le lien réel sort de la racine → refus.
        let Err(erreur) = step
            .run(
                &run,
                json!({ "script": "import \"dehors\" as d; #{ v: d::value() }" }),
                no_inputs(),
            )
            .await
        else {
            panic!("`import \"dehors\"` (lien sortant) devait être refusé");
        };
        assert!(!erreur.retryable, "refus d'import : jamais retryable");
        assert!(
            erreur.message.contains("import refusé hors du resolver_path"),
            "message attendu : {:#?}",
            erreur.message
        );

        // `import "module"` : lien interne (ConfigMap) → passe, rend la valeur exportée.
        let rendu = step
            .run(
                &run,
                json!({ "script": "import \"module\" as m; #{ v: m::value() }" }),
                no_inputs(),
            )
            .await
            .expect("le lien interne (ConfigMap) doit passer et rendre la valeur");
        assert_eq!(rendu, json!({ "v": 5 }));

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « l'ordre des racines et les imports imbriqués sont conservés » (2026-12-14,
    /// `DEC-17`) : deux racines portant chacune `commun.rhai` (valeurs distinctes) — `commun`
    /// résout vers la **première** racine ; un module de la seconde importe `"../x"` (composant
    /// `..`) — cet import **imbriqué** passe par le même résolveur et est refusé, `x` n'étant jamais
    /// cherché sur le disque.
    #[tokio::test]
    async fn l_ordre_des_racines_et_les_imports_imbriques_sont_conserves() {
        let base = std::fs::canonicalize(temp_dir("ordres")).expect("base canonicalisée");
        let root1 = base.join("root1");
        let root2 = base.join("root2");
        std::fs::create_dir_all(&root1).expect("root1 créé");
        std::fs::create_dir_all(&root2).expect("root2 créé");
        std::fs::write(root1.join("commun.rhai"), "fn value() { \"r1\" }").expect("commun r1 écrit");
        std::fs::write(root2.join("commun.rhai"), "fn value() { \"r2\" }").expect("commun r2 écrit");
        // Module de la seconde racine important `../x` : `x` n'existe pas, mais le refus porte sur
        // le composant `..`, indépendamment de l'existence de `x`.
        std::fs::write(
            root2.join("imbrique.rhai"),
            "import \"../x\" as x;\nfn value() { 0 }",
        )
        .expect("imbrique écrit");

        let step = RhaiStep::new(vec![
            root1.to_string_lossy().into_owned(),
            root2.to_string_lossy().into_owned(),
        ]);
        let run = run_info();

        // `commun` résout vers la première racine (ordre conservé).
        let rendu = step
            .run(
                &run,
                json!({ "script": "import \"commun\" as c; #{ v: c::value() }" }),
                no_inputs(),
            )
            .await
            .expect("`commun` doit résoudre vers la première racine");
        assert_eq!(
            rendu,
            json!({ "v": "r1" }),
            "`commun` est celui de la première racine"
        );

        // Le module de la seconde importe `../x` : l'import imbriqué est refusé.
        let Err(erreur) = step
            .run(
                &run,
                json!({ "script": "import \"imbrique\" as i; #{ v: i::value() }" }),
                no_inputs(),
            )
            .await
        else {
            panic!("l'import imbriqué `../x` devait être refusé");
        };
        assert!(!erreur.retryable, "refus d'import imbriqué : jamais retryable");
        assert!(
            erreur.message.contains("import refusé hors du resolver_path"),
            "message attendu : {:#?}",
            erreur.message
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « un module importé plusieurs fois n'est évalué qu'une fois » (2026-12-15,
    /// amendement « résolveur de modules borné », cas 5) : le corps de `m.rhai` appelle `log_info`
    /// à son niveau supérieur ; le script importe `m` cinq fois. Le corps ne doit avoir été évalué
    /// qu'une fois — un seul événement `log_info` — car la délégation résout vers un
    /// `FileModuleResolver` créé une fois par racine et conservé par le `BoundedResolver` : son
    /// cache évite de relire et de réévaluer un module déjà importé.
    ///
    /// **Écart de mécanisme mesuré (signalé, non contourné)** : le `When` du Scenario écrit « dans
    /// une boucle », mais rhai **n'évalue pas** un `import` dans un corps de boucle `for` ni dans un
    /// corps de `if` (mesuré : zéro évaluation, `eval` rend Ok) — un `import` n'est résolu qu'au
    /// niveau supérieur du script et dans un corps de fonction. La forme la plus proche exécutable
    /// de « cinq fois `import "m" as m;` » est donc la même instruction exécutée cinq fois via cinq
    /// appels d'une fonction la portant. Le contrat (`Then` : une seule évaluation pour cinq
    /// imports) est exercé à l'identique ; le mécanisme du `When` est à amender (rapport).
    ///
    /// Le moteur est évalué **sur le fil du test** via [`build_script`] (même motif que le Scenario
    /// « print et debug partent dans les traces, bornés ») : la capture thread-local (`with_default`)
    /// atteint ces événements, alors que ceux émis via `run` vivraient dans le pool bloquant et le
    /// fil d'évaluation (subscriber global, une seule pose par processus — déjà prise par le test
    /// `log_info`).
    #[test]
    fn un_module_importe_plusieurs_fois_n_est_evalue_qu_une_fois() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let journal = CaptureJournal::default();
        let base = std::fs::canonicalize(temp_dir("cache")).expect("base canonicalisée");
        std::fs::write(base.join("m.rhai"), r#"log_info("m-evalue");"#).expect("m.rhai écrit");
        let run = run_info();
        let script = r#"fn importer() { import "m" as m; } importer(); importer(); importer(); importer(); importer(); #{}"#;

        crate::test_trace::with_default(
            tracing_subscriber::registry::Registry::default().with(CoucheJournal(journal.clone())),
            || {
                let mut moteur = super::build_script(vec![base.to_string_lossy().into_owned()], &run);
                let _ = moteur
                    .eval(script)
                    .expect("les cinq imports de `m` doivent tous se résoudre");
            },
        );

        let evenements = journal.0.lock().expect("test mutex is not poisoned");
        let evaluations = evenements
            .iter()
            .filter(|evenement| {
                evenement.niveau == tracing::Level::INFO
                    && evenement
                        .champs
                        .iter()
                        .any(|(nom, valeur)| nom == "message" && valeur == "m-evalue")
            })
            .count();
        assert_eq!(
            evaluations, 1,
            "le corps de `m` doit avoir été évalué une seule fois (un seul événement `log_info`) : {evaluations} capturés"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « un module qui s'importe lui-même, ou deux qui s'importent en cercle, rendent
    /// une erreur » (2026-12-15, amendement « résolveur de modules borné », cas 4) : `a.rhai`
    /// s'importe lui-même, `b.rhai` et `c.rhai` s'importent en cercle. Chaque exécution échoue
    /// avec `import circulaire`, le processus survit — **avant correctif, l'auto-import faisait
    /// déborder la pile native et abattait le processus** (SIGABRT mesuré) — et le message ne cite
    /// pas le chemin du répertoire de résolution : seul `<p>` tel qu'écrit par le script y figure.
    #[tokio::test]
    async fn un_module_qui_s_importe_lui_meme_ou_en_cercle_rend_une_erreur() {
        let base = std::fs::canonicalize(temp_dir("cercle")).expect("base canonicalisée");
        std::fs::write(base.join("a.rhai"), r#"import "a" as x;"#).expect("a.rhai écrit");
        std::fs::write(base.join("b.rhai"), r#"import "c" as c;"#).expect("b.rhai écrit");
        std::fs::write(base.join("c.rhai"), r#"import "b" as b;"#).expect("c.rhai écrit");

        let root = base.to_string_lossy().into_owned();
        let step = RhaiStep::new(vec![root.clone()]);
        let run = run_info();

        for script in [r#"import "a" as m; #{}"#, r#"import "b" as m; #{}"#] {
            let Err(erreur) = step.run(&run, json!({ "script": script }), no_inputs()).await else {
                panic!("`{script}` (import circulaire) devait échouer");
            };
            assert!(!erreur.retryable, "import circulaire : jamais retryable");
            assert!(
                erreur.message.contains("import circulaire"),
                "message attendu porteur de « import circulaire » : {:#?}",
                erreur.message
            );
            assert!(
                !erreur.message.contains(&root),
                "le message ne cite pas le chemin du répertoire de résolution : {:#?}",
                erreur.message
            );
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « des imports trop profondément imbriqués rendent une erreur » (2026-12-15, cas 4) :
    /// une chaîne de 40 modules `m0` à `m39`, chacun important le suivant. Importer `m0` échoue
    /// avec `imports trop profonds` : la pile des chemins réels en cours de résolution du
    /// `BoundedResolver` refuse de dépasser le plafond d'imports imbriqués de la spec.
    #[tokio::test]
    async fn des_imports_trop_profondement_imbriques_rendent_une_erreur() {
        let base = std::fs::canonicalize(temp_dir("profondeur")).expect("base canonicalisée");
        for indice in 0..40_u32 {
            let corps = if indice == 39 {
                "fn value() { 39 }".to_string()
            } else {
                format!("import \"m{}\" as x;", indice + 1)
            };
            std::fs::write(base.join(format!("m{indice}.rhai")), corps).expect("module écrit");
        }

        let step = RhaiStep::new(vec![base.to_string_lossy().into_owned()]);
        let Err(erreur) = step
            .run(
                &run_info(),
                json!({ "script": r#"import "m0" as m; #{}"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("la chaîne de 40 imports imbriqués devait échouer sur la profondeur");
        };
        assert!(!erreur.retryable, "profondeur dépassée : jamais retryable");
        assert!(
            erreur.message.contains("imports trop profonds"),
            "message attendu porteur de « imports trop profonds » : {:#?}",
            erreur.message
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    /// Scenario « sans `with_prometheus` ni `with_loki`, aucun de ces modules » (amendement
    /// 2026-12-16) : invariance — [`RhaiStep::default`] ne monte aucun module ; un script qui
    /// appelle une requête `prometheus`, puis une de `loki`, échoue chacune parce que le module
    /// est introuvable. Test d'invariance : vert d'emblée par nature (le Scenario décrit une
    /// invariance, précédent #27), il verrouille l'absence de module par défaut — un montage
    /// silencieux par la crate le ferait rougir.
    #[cfg(all(feature = "prometheus", feature = "loki"))]
    #[tokio::test]
    async fn sans_with_prometheus_ni_with_loki_aucun_deces_modules() {
        let step = RhaiStep::default();
        for (script, module) in [
            (r#"#{ v: prometheus::query("up", 0) }"#, "prometheus"),
            (
                r#"#{ v: loki::query_range("{job=\"miryad\"}", 0, 1000, 10, "forward") }"#,
                "loki",
            ),
        ] {
            let Err(erreur) = step
                .run(&run_info(), json!({ "script": script }), no_inputs())
                .await
            else {
                panic!("`{script}` doit échouer : aucun module n'est monté par défaut");
            };
            assert!(!erreur.retryable, "module introuvable : jamais retryable");
            assert!(
                erreur.message.to_lowercase().contains("not found"),
                "erreur « introuvable » attendue pour `{module}` : {:#?}",
                erreur.message
            );
            assert!(
                erreur.message.contains(module),
                "l'erreur doit désigner `{module}` : {:#?}",
                erreur.message
            );
        }
    }

    /// Scenario « sans `with_diag`, aucun module `diag` » (amendement 2026-12-16) : invariance —
    /// le même script que le Scenario « `with_diag` monte le module `diag` » (un `genre` hors de
    /// la liste fermée) échoue ici parce que le module `diag` est introuvable, jamais par une
    /// validation du client (qui exigerait un module monté). Vert d'emblée par nature, comme
    /// ci-dessus.
    #[cfg(feature = "diag")]
    #[tokio::test]
    async fn sans_with_diag_aucun_module_diag() {
        let Err(erreur) = RhaiStep::default()
            .run(
                &run_info(),
                json!({ "script": r#"#{ v: diag::get_item("genre-inexistant", "ns", "nom", "state") }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("sans `with_diag`, `diag::get_item` doit échouer");
        };
        assert!(!erreur.retryable, "module introuvable : jamais retryable");
        assert!(
            erreur.message.to_lowercase().contains("not found"),
            "erreur « introuvable » attendue pour `diag` : {:#?}",
            erreur.message
        );
        assert!(
            erreur.message.contains("diag"),
            "l'erreur doit désigner `diag` : {:#?}",
            erreur.message
        );
    }

    /// Client de test des Scenario « `with_prometheus` monte le module `prometheus` » et «
    /// `with_loki` monte le module `loki` » (amendement 2026-12-16) : URL `http://127.0.0.1:1` —
    /// port fermé, connexion refusée immédiatement, aucun serveur. La construction ne peut pas
    /// échouer (URL absolue valide, aucune CA) ; un échec ici serait un bug du test lui-même.
    #[cfg(any(feature = "prometheus", feature = "loki"))]
    fn query_client_connexion_refusee() -> miryad_connectors::query_client::QueryClient {
        let config = miryad_connectors::query_client::QueryClientConfig {
            base_url: "http://127.0.0.1:1".to_string(),
            auth: miryad_connectors::query_client::QueryAuth::Bearer("jeton-de-test".to_string()),
            ..miryad_connectors::query_client::QueryClientConfig::default()
        };
        miryad_connectors::query_client::QueryClient::new(config)
            .expect("client de test : URL absolue valide, la construction ne peut pas échouer")
    }

    /// Client diag de test sans réseau (amendement 2026-12-16, Scenario « `with_diag` monte le
    /// module `diag` ») : `bearer_client` sur une `kube::Config` d'URL `http://` — le script du
    /// Scenario échoue sur la validation locale (`DIAGC-001`) avant toute requête, ce client
    /// n'atteint donc jamais le réseau. `bearer_client` exige un runtime tokio courant
    /// (`#[tokio::test]` le fournit).
    #[cfg(feature = "diag")]
    fn diag_client_sans_reseau() -> vynil_core::diag::DiagClient {
        let kube_config = kube::Config::new("http://127.0.0.1:1".parse().expect("URL de test valide"));
        let kube_client = vynil_core::diag::bearer_client(&kube_config, "jeton")
            .expect("client diag de test : runtime tokio courant, jeton non vide");
        vynil_core::diag::DiagClient::new(kube_client, vynil_core::diag::DiagConfig::default())
    }

    /// Scenario « `with_prometheus` monte le module `prometheus` » (amendement 2026-12-16) : le
    /// module est monté à chaque `run` — l'appel du script atteint le noyau HTTP et échoue sur la
    /// connexion refusée (erreur typée `QUERY-008`, « source unreachable »), **non** sur un module
    /// introuvable (qui prouverait que le module n'est jamais monté).
    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn with_prometheus_monte_le_module_prometheus() {
        // Identité client globale de `vynil-core` : contrat amont — l'application hôte la pose
        // au démarrage, avant toute requête HTTP (`client_name.sdd`, sans fallback embarqué).
        // Idempotente entre tests parallèles : `OnceLock::set`, le premier appel gagne.
        vynil_core::set_client_name(|| "miryad-core-tests".to_string());
        let step = RhaiStep::default().with_prometheus(query_client_connexion_refusee());
        let Err(erreur) = step
            .run(
                &run_info(),
                json!({ "script": r#"#{ v: prometheus::query("up", 0) }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("une requête vers un port fermé devait échouer");
        };
        assert!(!erreur.retryable, "échec de requête : jamais retryable");
        assert!(
            erreur.message.contains("QUERY-008"),
            "échec typé de connexion refusée (`QUERY-008`) attendu : {:#?}",
            erreur.message
        );
        assert!(
            !erreur.message.to_lowercase().contains("not found"),
            "l'échec doit être la connexion refusée, non un module introuvable : {:#?}",
            erreur.message
        );
    }

    /// Scenario « `with_loki` monte le module `loki` » (amendement 2026-12-16) : même preuve que
    /// pour `prometheus` — la requête `query_range` du module atteint le noyau HTTP et échoue sur
    /// la connexion refusée (`QUERY-008`), non sur un module introuvable.
    #[cfg(feature = "loki")]
    #[tokio::test]
    async fn with_loki_monte_le_module_loki() {
        // Identité client globale de `vynil-core` : même contrat amont que dans le test
        // `prometheus` (pose au démarrage, idempotente entre tests parallèles).
        vynil_core::set_client_name(|| "miryad-core-tests".to_string());
        let step = RhaiStep::default().with_loki(query_client_connexion_refusee());
        let Err(erreur) = step
            .run(
                &run_info(),
                json!({ "script": r#"#{ v: loki::query_range("{job=\"miryad\"}", 0, 1000, 10, "forward") }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("une requête vers un port fermé devait échouer");
        };
        assert!(!erreur.retryable, "échec de requête : jamais retryable");
        assert!(
            erreur.message.contains("QUERY-008"),
            "échec typé de connexion refusée (`QUERY-008`) attendu : {:#?}",
            erreur.message
        );
        assert!(
            !erreur.message.to_lowercase().contains("not found"),
            "l'échec doit être la connexion refusée, non un module introuvable : {:#?}",
            erreur.message
        );
    }

    /// Scenario « `with_diag` monte le module `diag` » (amendement 2026-12-16, features `diag`
    /// et `workflow`) : l'appel `diag::get_item` du script avec un `genre` hors de la liste
    /// fermée échoue sur la **validation locale** du client diag (`DIAGC-001`, « unknown kind »),
    /// sans aucune requête réseau — preuve que le module est bien monté (un module absent échouerait
    /// sur « introuvable », un client non monté n'aurait aucune validation à rendre).
    #[cfg(feature = "diag")]
    #[tokio::test]
    async fn with_diag_monte_le_module_diag() {
        let step = RhaiStep::default().with_diag(diag_client_sans_reseau());
        let Err(erreur) = step
            .run(
                &run_info(),
                json!({ "script": r#"#{ v: diag::get_item("genre-inexistant", "ns", "nom", "state") }"# }),
                no_inputs(),
            )
            .await
        else {
            panic!("un genre hors de la liste fermée devait échouer");
        };
        assert!(
            !erreur.retryable,
            "validation locale déterministe : jamais retryable"
        );
        assert!(
            erreur.message.contains("DIAGC-001"),
            "erreur de validation locale du client diag (`DIAGC-001`) attendue : {:#?}",
            erreur.message
        );
        assert!(
            erreur.message.contains("unknown kind"),
            "le message doit désigner le genre refusé : {:#?}",
            erreur.message
        );
    }

    /// Un événement `tracing` capturé : niveau et champs rendus (`message`, `run_key`, `step_id`).
    #[derive(Clone, Debug)]
    struct EvenementCapture {
        niveau: tracing::Level,
        champs: Vec<(String, String)>,
    }

    #[derive(Clone, Default)]
    struct CaptureJournal(std::sync::Arc<std::sync::Mutex<Vec<EvenementCapture>>>);

    /// Couche de capture à la `CaptureLayer` de `auth/oidc.rs`, étendue au niveau et aux champs
    /// nommés ; ne retient que les événements de la cible de ce fichier.
    struct CoucheJournal(CaptureJournal);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CoucheJournal {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event
                .metadata()
                .target()
                .starts_with("miryad_core::workflow::rhai_step")
            {
                return;
            }
            let mut visiteur = VisiteurChamps::default();
            event.record(&mut visiteur);
            self.0
                .0
                .lock()
                .expect("test mutex is not poisoned")
                .push(EvenementCapture {
                    niveau: *event.metadata().level(),
                    champs: visiteur.champs,
                });
        }
    }

    #[derive(Default)]
    struct VisiteurChamps {
        champs: Vec<(String, String)>,
    }

    impl tracing::field::Visit for VisiteurChamps {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.champs.push((field.name().to_string(), format!("{value:?}")));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.champs.push((field.name().to_string(), value.to_string()));
        }
    }

    fn trouver_evenement(journal: &CaptureJournal, message: &str) -> Option<EvenementCapture> {
        journal
            .0
            .lock()
            .expect("test mutex is not poisoned")
            .iter()
            .find(|evenement| {
                evenement
                    .champs
                    .iter()
                    .any(|(nom, valeur)| nom == "message" && valeur == message)
            })
            .cloned()
    }

    /// Les deux champs structurés du step, `run_key` et `step_id`, aux valeurs attendues.
    fn assert_champs_du_step(evenement: &EvenementCapture, run_key: &str, step_id: &str) {
        for (champ, attendu) in [("run_key", run_key), ("step_id", step_id)] {
            let rendu = evenement
                .champs
                .iter()
                .find(|(nom, _)| nom == champ)
                .map(|(_, valeur)| valeur.as_str());
            assert_eq!(rendu, Some(attendu), "le champ `{champ}` doit valoir `{attendu}`");
        }
    }
}
