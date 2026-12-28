//! Hôte miryad-core de la bibliothèque `lymaille` (`src/lymaille/mod.sdd`, Solution
//! `dsd/miryad-core/lymaille.md`). La feature `lymaille` implique `db` : tout build qui compile
//! ce module compile aussi `sea-orm`, `resource`, `rbac`, `users` et `migration`. Le module
//! fournit à `lymaille` ce qu'elle laisse à l'hôte — stockage SeaORM de ses objets, identité et
//! droits de l'appelant, installation du provider TLS, résolution des références de secret — et
//! expose les `MiryadResource` de l'application aux agents par le module Rhai `resources`.
//!
//! Déploiement requis : base présente, migrations `lymaille::migrations()` appliquées via
//! `miryad_core::migration::Migrator` (elles y sont assemblées sous la feature), provider TLS
//! installé par le montage de l'état — appel de `install_crypto_provider` (idempotent) avant tout
//! appel d'inférence ou MCP.
//!
//! Déploiement multi-réplique (amendement du 2026-11-14, issue #81, DSD `DEC-31`) : la limite
//! « mono-réplique » du lot 2 est levée, sous PostgreSQL uniquement — sans lui, chaque réplique
//! reste une bulle (hub et verrou de tour en mémoire, `pg_turn_lock` rend `None`). Le montage
//! complet d'une réplique ajoute trois pièces, toutes optionnelles et cumulables :
//!
//! - `EventHub::with_log(SeaEventLog::new(db), LogConfig::default())` : le journal des
//!   événements (table de `migration`, écrite par la tâche d'écriture du hub, purgée par
//!   `purge_sessions`) pose un curseur monotone par session ; le flux SSE le rend en `id:` et
//!   rejoue sur `Last-Event-ID` (`http::sse`, `store::events`).
//! - `EventHub::with_relay(PgEventRelay::connect(&db, PgRelayConfig::default())?)` sous la feature
//!   de compilation `lymaille-pg` : relais `LISTEN/NOTIFY` entre répliques (`interactive::pg_relay`) —
//!   événements, marques `Missed` après reconnexion, commandes `Cancel`/`Close` ; l'écoute tient
//!   une connexion **dédiée**, hors des besoins courants du pool.
//! - `ManagerDeps::with_turn_lock(pg_turn_lock(&db, heartbeat))` (`turn_lock`) : la porte de tour
//!   `PgTurnLock`, verrou consultatif transactionnel partagé entre processus — un tour par
//!   session, toutes répliques confondues. Il retient **une** connexion du pool pendant toute sa
//!   durée : dimensionner le pool de chaque réplique au nombre de tours simultanés attendus, en
//!   plus de ses besoins habituels.
//!
//! Les trois câblés, une session est ouverte, annulée, reprise et suivie indifféremment d'une
//! réplique à l'autre ; aucun des trois, le comportement reste celui du lot 2, mono-réplique.
//!
//! Surfaces du lot 2 : sessions interactives par REST+SSE (`http::conversations_router`) et par
//! Matrix (`chat`, features `lymaille` **et** `matrix`), toutes deux adossées au même
//! `SessionManager` — un seul gestionnaire partagé, jamais un par surface. La rétention est
//! déléguée à l'application : `purge_sessions` est planifié par elle (aucune tâche interne). Le
//! montage des routeurs (`conversations_router`, et le pont Matrix) est fait par l'application,
//! jamais par ce module.
//!
//! Mémoire d'un utilisateur (amendement 2026-12-06, DSD `miryad-core/memoire-semantique` `OI-8`) :
//! la crate n'offre que l'API Rust des `Memory` d'un utilisateur — énumération des portées
//! (`store::memory_scopes`) et purge d'un sujet (`store::purge_subject_memories`) —, aucune route
//! ni outil n'est monté pour elles.
//!
//! Hôte applicatif (amendement DEC-27/DEC-30) : l'application fournit un `SharedHost` (optionnel)
//! à `LymailleStores::with_host`, à `SubagentDeps::host` et au gestionnaire de sessions
//! (`ManagerDeps`) pour ses serveurs MCP et ses contextes `H_…`. L'export TypeScript des
//! événements de session se fait **côté application** par
//! `interactive::event::export_typescript(dir)` : aucun fichier `.ts` n'est livré avec la crate.
//! Le pourquoi complet (FR, DEC, Open Issues) est dans `dsd/miryad-core/lymaille.md`.

/// Ressources de définition administrées par l'admin au lot 1 : agents et toolsets du catalogue,
/// profils de modèle, providers (`src/lymaille/definitions/mod.sdd`).
pub mod definitions;

/// Pilotage de la délégation des sessions interactives (`src/lymaille/driver/mod.sdd`, DSD
/// `miryad-core/delegation-sessions`, `DEC-7`) : bornes de la délégation, garde des tours lancés
/// par un watcher et pompe des notifications MCP, tenus entre les tours par le pilote.
pub mod driver;

/// Erreurs de l'hôte `lymaille` : un code `MRD-LYMAILLE-NNN` par variante et la décision de
/// retryabilité consommée par le step `subagent` (`src/lymaille/error.sdd`).
pub mod error;

/// Point d'extension de l'application hôte : serveurs MCP et contextes `H_…` fournis par elle
/// (`src/lymaille/host.sdd`). Ré-exports à plat : `LymailleHost`, `McpRequest`, `McpDecision`,
/// `McpGrant`, `HostError`, `SharedHost` (amendement DEC-27/DEC-30 de ./mod.sdd).
pub mod host;

/// Modules Rhai de l'hôte et registre `HostModules` (`src/lymaille/host_module.sdd`) : modules
/// déclarés par l'application (nom, politique d'accès, fonctions), montés et enrobés d'un contrôle
/// d'autorité central ; `register` échoue sur un nom réservé ou en double. Ré-exports à plat :
/// `HostAccess`, `HostModule`, `HostFunction`, `HostCallError`, `HostModules`, `HostSelect`
/// (amendement 2026-11-11, DSD `scripts-hote`, de ./mod.sdd).
pub mod host_module;

/// Surface REST+SSE des sessions interactives (`src/lymaille/http/mod.sdd`) : routeur
/// auto-monté `conversations_router`, hors parité des ressources (acté 2026-11-03).
pub mod http;

/// Surface Matrix des sessions interactives (`src/lymaille/chat/mod.sdd`) : annuaire
/// mxid → principal, mise en forme des sorties et pont `MatrixEventHandler` — glue des
/// features `lymaille` et `matrix` (DSD `FR-13`, `DEC-26`).
#[cfg(all(feature = "lymaille", feature = "matrix"))]
pub mod chat;

/// Socle des sessions interactives (`src/lymaille/interactive/mod.sdd`) : cycle de vie des
/// sessions (`SessionManager`, `ManagerDeps`), diffusion des événements (`EventHub`) et leur
/// miroir exportable (`SessionEvent`, `SessionEventKind`, `SessionOutcome`). Ré-exports à plat de
/// l'amendement DEC-27/DEC-30 de ./mod.sdd ; `interactive::event::export_typescript` est promis
/// par son chemin, l'export TypeScript se fait côté application.
pub mod interactive;

/// Identité de l'appelant : principal reconstruit par appel, préfixe réservé `G_`, droits
/// d'accord de modules (`src/lymaille/identity.sdd`).
pub mod identity;

/// Droit d'usage des serveurs MCP et en-têtes d'authentification (`src/lymaille/mcp_access.sdd`).
/// Ré-exports à plat : `server_for`, `SeaMcpAuth` (amendement lot 2) et `resolve_role`,
/// `RoleBinding`, `SeaHostMcpAuth` (amendement DEC-27/DEC-30) de ./mod.sdd.
pub mod mcp_access;

/// Montage d'un client MCP par rôle, commun aux sessions interactives et au step batch
/// (`src/lymaille/mcp_mount.sdd`), `pub(crate)` : aucun ré-export à plat ; le step batch
/// (`crate::workflow::subagent_step`) y accède par ce chemin.
pub(crate) mod mcp_mount;

/// Migrations SeaORM internes du module (`src/lymaille/migration.sdd`), privées : l'API est le
/// ré-export `migrations` ci-dessous, assemblé par `crate::migration::Migrator` sous `lymaille`.
mod migration;

/// Montage commun des modules natifs de Memory d'une session (`src/lymaille/natives.sdd`) :
/// `memory_session` et `memory_user` avec leurs droits par nature d'agent, `pub(crate)`.
pub(crate) mod natives;

/// Module Rhai `resources` : lecture seule des `MiryadResource` par les agents, délégation
/// intégrale à `rest::core` (`src/lymaille/resource_module.sdd`).
pub mod resource_module;

/// Raisonnement du modèle diffusé par défaut (`src/lymaille/reasoning.sdd`, arbitrage du
/// 2026-12-21) : plafond par défaut configurable par l'hôte, appliqué aux profils **lus** par le
/// store qui ne portent pas leur propre réglage. Privé : l'API est le ré-export à plat
/// `configure_reasoning` / `DEFAULT_REASONING_CAP_CHARS` ci-dessous.
mod reasoning;

/// Résolution des références d'authentification des providers (`src/lymaille/secret.sdd`).
pub mod secret;

/// Exécuteur de script Rhai sans boucle d'inférence (`src/lymaille/script_runner.sdd`) : le
/// script fourni par l'hôte s'exécute sous son identité, à droits bornés par le type du contexte,
/// sous plafonds de durée, d'opérations et de taille (`ScriptLimits`). Ré-exports à plat :
/// `ScriptRunner`, `ScriptLimits` (amendement 2026-11-11, DSD `scripts-hote`, de ./mod.sdd).
pub mod script_runner;

/// Index sémantiques des Memory (`src/lymaille/semantic.sdd`, feature `embedding`) : les
/// implémentations du port `SemanticSearch` posées sur les niveaux de mémoire.
#[cfg(feature = "embedding")]
pub(crate) mod semantic;

/// Stores SeaORM des traits hôte de `lymaille` : huit stores liés à un `subject`, fabriqués par
/// `LymailleStores` (`src/lymaille/store/mod.sdd`).
pub mod store;

/// Installation idempotente du provider TLS `rustls` (`src/lymaille/tls.sdd`), privée : l'API est
/// le ré-export `install_crypto_provider` ci-dessous.
mod tls;

/// Porte de tour partagée entre répliques (`src/lymaille/turn_lock.sdd`, DSD `DEC-31`,
/// issue #81 lot 1) : verrou consultatif transactionnel PostgreSQL derrière `lymaille::TurnLock`.
/// Ré-exports à plat : `PgTurnLock`, `pg_turn_lock` (amendement #81 lot 1 de ./mod.sdd).
pub mod turn_lock;

/// Modules amont de `vynil-core` relayés par `lymaille` (`src/lymaille/upstream.sdd`) : clients
/// fournis au montage par l'application (`prometheus`, `loki`) et politique de `feeds`,
/// enregistrés au registre `Capabilities` d'une session et noms réservés à `check_grants` selon
/// la politique choisie par l'hôte.
pub mod upstream;

// Ré-exports à plat (ordre alphabétique des sous-modules, comme les déclarations ci-dessus) —
// exactement la liste fermée du `Must` de ./mod.sdd et de ses amendements : lot 1
// (`error`, `identity`, `migration`, `secret`, `store`, `tls`), amendement lot 2 (`host`, `http`,
// `interactive`, `mcp_access`, `store`), amendement DEC-27/DEC-30 (`host`, `interactive` par son
// chemin `event::export_typescript`, `mcp_access`) et amendement 2026-11-11 DSD `scripts-hote`
// (`host_module`, `script_runner`) et amendement 2026-12-06 DSD `lymaille` `DEC-34`
// (`upstream`) et amendement 2026-12-06 API mémoire d'un utilisateur DSD
// `miryad-core/memoire-semantique` `OI-8` (`store`) et amendement 2026-12-06 pilotage de la
// délégation DSD `miryad-core/delegation-sessions` `DEC-7` (`driver`). `store` et `definitions`
// restent aussi atteignables par leur chemin : leurs entités et stores se nomment par
// sous-module (collisions de noms).
pub use driver::DelegationLimits;
// Amendement du 2026-12-07 (lot 9, DSD `miryad-core/delegation-sessions` `DEC-1`, `DEC-8` (a)) :
// la table des pilotes de délégation — le champ public `AssembleDeps::delegation` la porte,
// l'hôte la construit (`DelegationSessions::new`).
#[cfg(feature = "workflow")]
pub use driver::DelegationSessions;
pub use error::LymailleError;
pub use host::{HostError, LymailleHost, McpDecision, McpGrant, McpRequest, SharedHost};
pub use host_module::{
    HostAccess, HostCall, HostCallError, HostFunction, HostModule, HostModules, HostSelect, HostSession,
};
pub use http::conversations_router;
pub use identity::{CallerPrincipal, Identity};
pub use interactive::{
    EventHub, ManagerDeps, SessionEvent, SessionEventKind, SessionManager, SessionOutcome,
};
pub use mcp_access::{RoleBinding, SeaHostMcpAuth, SeaMcpAuth, resolve_role, server_for};
pub use migration::migrations;
// Amendement du 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`, tâche 0.11.0 de `migration.sdd`) :
// la migration dédiée des types de contexte d'utilisateur — `mod migration` est privé, le ré-export
// porte la fonction, enchaînée en toute fin de liste par `crate::migration::Migrator`
// (`../migration/mod.rs`) et jamais par `migrations`, assemblée en milieu de chaîne.
pub(crate) use migration::images_migrations;
pub(crate) use migration::user_context_types_migrations;
pub use reasoning::{DEFAULT_REASONING_CAP_CHARS, configure_reasoning};
pub use script_runner::{ScriptLimits, ScriptRunner};
pub use secret::{EnvSecretResolver, SecretResolver};
pub use store::{
    AuditWriter, LymailleStores, MemoryScopeCount, PurgeReport, delete_memory, list_memories, memory_scopes,
    purge_sessions, purge_subject_memories, read_memory,
};
pub use tls::install_crypto_provider;
pub use turn_lock::{PgTurnLock, pg_turn_lock};
pub use upstream::UpstreamModules;

#[cfg(test)]
mod tests {
    /// Scenario « les chemins plats existent » : la liste fermée du `Exposes` de `mod.sdd` et de
    /// ses amendements — lot 1 : `LymailleError`, `SecretResolver`, `EnvSecretResolver`,
    /// `Identity`, `CallerPrincipal`, `LymailleStores`, `migrations`, `install_crypto_provider` ;
    /// amendement lot 2 : `mcp_access::server_for`, `mcp_access::SeaMcpAuth`,
    /// `interactive::{SessionManager, ManagerDeps, EventHub}`, `http::conversations_router`,
    /// `store::{purge_sessions, PurgeReport, AuditWriter}` ; amendement DEC-27/DEC-30 :
    /// `host::{LymailleHost, McpRequest, McpDecision, McpGrant, HostError, SharedHost}`,
    /// `interactive::{SessionEvent, SessionEventKind, SessionOutcome}`,
    /// `interactive::event::export_typescript` (promis par son chemin, non à plat),
    /// `mcp_access::{resolve_role, RoleBinding, SeaHostMcpAuth}` ; amendement 2026-11-11
    /// (DSD `scripts-hote`) : `host_module::{HostAccess, HostModule, HostFunction, HostCallError,
    /// HostModules, HostSelect}` et `script_runner::{ScriptRunner, ScriptLimits}` ; amendement
    /// 2026-12-06 (DSD `lymaille` `DEC-34`) : `upstream::UpstreamModules` ; amendement
    /// 2026-12-06 (API mémoire d'un utilisateur, DSD `miryad-core/memoire-semantique` `OI-8`) :
    /// `store::{MemoryScopeCount, memory_scopes, purge_subject_memories}` — chaque item résout
    /// depuis `crate::lymaille::` sans nommer les sous-modules (sauf le chemin `event::export_typescript`
    /// promis tel quel par l'amendement). Amendement 2026-12-06 (pilotage de la délégation, DSD
    /// `miryad-core/delegation-sessions` `DEC-7`) : `DelegationLimits` à plat. Compilation seule —
    /// témoins de type en position de
    /// paramètre, rien n'est instancié ni appelé (forme des témoins `Option<>` de
    /// `../workflow/mod.rs`, qui évitent `no_effect_underscore_binding` et `type_complexity` sous
    /// harnais pedantic). Les fonctions sont référencées en valeur, `black_box`ées sans appel.
    #[test]
    fn chemins_plats_resolvent() {
        fn witness(
            _: Option<crate::lymaille::LymailleError>,
            _: Option<&dyn crate::lymaille::SecretResolver>,
            _: Option<crate::lymaille::EnvSecretResolver>,
            _: Option<crate::lymaille::Identity>,
            _: Option<crate::lymaille::CallerPrincipal>,
            _: Option<crate::lymaille::LymailleStores>,
        ) {
        }
        // Amendement lot 2 : surfaces REST+SSE, sessions interactives, rétention, MCP serveur.
        fn witness_lotte2(
            _: Option<crate::lymaille::SeaMcpAuth>,
            _: Option<crate::lymaille::SessionManager>,
            _: Option<crate::lymaille::ManagerDeps>,
            _: Option<crate::lymaille::EventHub>,
            _: Option<crate::lymaille::PurgeReport>,
            _: Option<crate::lymaille::AuditWriter>,
        ) {
        }
        // Amendement DEC-27/DEC-30 : point d'extension de l'application hôte.
        fn witness_hote(
            _: Option<&dyn crate::lymaille::LymailleHost>,
            _: Option<crate::lymaille::McpRequest<'_>>,
            _: Option<crate::lymaille::McpDecision>,
            _: Option<crate::lymaille::McpGrant>,
            _: Option<crate::lymaille::HostError>,
            _: Option<crate::lymaille::SharedHost>,
        ) {
        }
        // Amendement DEC-27/DEC-30 : événements de session et résolution de rôle par l'hôte.
        fn witness_evenements(
            _: Option<crate::lymaille::SessionEvent>,
            _: Option<crate::lymaille::SessionEventKind>,
            _: Option<crate::lymaille::SessionOutcome>,
            _: Option<crate::lymaille::RoleBinding>,
            _: Option<crate::lymaille::SeaHostMcpAuth>,
        ) {
        }
        // Amendement 2026-11-11 (DSD `scripts-hote`) : modules Rhai de l'hôte. `HostModule` est un
        // trait (témoin `dyn`), `HostSelect` porte une durée de vie.
        fn witness_host_modules(
            _: Option<crate::lymaille::HostAccess>,
            _: Option<&dyn crate::lymaille::HostModule>,
            _: Option<crate::lymaille::HostFunction>,
            _: Option<crate::lymaille::HostCallError>,
            _: Option<crate::lymaille::HostModules>,
            _: Option<crate::lymaille::HostSelect<'_>>,
        ) {
        }
        // Amendement 2026-11-11 (DSD `scripts-hote`) : exécutateur de scripts et ses limites.
        fn witness_script_runner(
            _: Option<crate::lymaille::ScriptRunner>,
            _: Option<crate::lymaille::ScriptLimits>,
        ) {
        }
        // Amendement #81 lot 1 (DSD `DEC-31`) : porte de tour partagée PostgreSQL.
        fn witness_turn_lock(
            _: Option<crate::lymaille::PgTurnLock>,
            _: Option<std::sync::Arc<dyn ::lymaille::TurnLock>>,
        ) {
        }
        // Amendement 2026-12-06 (DSD `lymaille` `DEC-34`) : modules amont de `vynil-core`.
        fn witness_upstream(_: Option<crate::lymaille::UpstreamModules>) {}
        // Amendement 2026-12-06 (API mémoire d'un utilisateur, DSD
        // `miryad-core/memoire-semantique` `OI-8`) : énumération des portées et purge d'un sujet.
        fn witness_memoire_utilisateur(_: Option<crate::lymaille::MemoryScopeCount>) {}
        // Amendement 2026-12-06 (pilotage de la délégation, DSD
        // `miryad-core/delegation-sessions` `DEC-7`) : ré-export à plat `driver::DelegationLimits`.
        fn witness_delegation(_: Option<crate::lymaille::DelegationLimits>) {}
        // Amendement 2026-12-07 (lot 9, DSD `miryad-core/delegation-sessions` `DEC-1`) : ré-export
        // à plat `driver::DelegationSessions`, sous `workflow` (la table porte le champ public
        // `AssembleDeps::delegation`).
        #[cfg(feature = "workflow")]
        fn witness_sessions(_: Option<crate::lymaille::DelegationSessions>) {}
        witness(None, None, None, None, None, None);
        witness_lotte2(None, None, None, None, None, None);
        witness_hote(None, None, None, None, None, None);
        witness_evenements(None, None, None, None, None);
        witness_host_modules(None, None, None, None, None, None);
        witness_script_runner(None, None);
        witness_turn_lock(None, None);
        witness_upstream(None);
        witness_memoire_utilisateur(None);
        witness_delegation(None);
        #[cfg(feature = "workflow")]
        witness_sessions(None);
        std::hint::black_box(crate::lymaille::migrations);
        std::hint::black_box(crate::lymaille::install_crypto_provider);
        std::hint::black_box(crate::lymaille::server_for::<sea_orm::DatabaseConnection>);
        // `S = MiryadAuthState` : le `FromRef` recouvrement d'`axum` suffit — référence en valeur
        // sans montage réel (le test de montage complet est dans `http/mod.rs`).
        std::hint::black_box(crate::lymaille::conversations_router::<crate::auth::MiryadAuthState>);
        std::hint::black_box(crate::lymaille::purge_sessions);
        std::hint::black_box(crate::lymaille::resolve_role);
        std::hint::black_box(crate::lymaille::interactive::event::export_typescript);
        std::hint::black_box(crate::lymaille::pg_turn_lock);
        std::hint::black_box(crate::lymaille::memory_scopes);
        std::hint::black_box(crate::lymaille::purge_subject_memories);
    }

    /// Scenario « la feature implique db » : sous `--no-default-features --features lymaille`,
    /// `crate::resource::MiryadResource` (accessible seulement sous `db`, que `lymaille`
    /// implique) et `crate::lymaille::LymailleStores` coexistent dans le même graphe — la
    /// compilation de ce test est la preuve. `MiryadResource` n'est pas objet-safe (fonctions
    /// statiques, types associés issus de `EntityTrait`) : il est référencé en position de
    /// contrainte générique, non en `dyn`.
    #[test]
    fn la_feature_implique_db() {
        fn witness<R: crate::resource::MiryadResource>(_: Option<crate::lymaille::LymailleStores>) {}
        witness::<crate::lymaille::definitions::agent::Entity>(None);
    }
}
