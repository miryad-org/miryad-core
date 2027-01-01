// Profondeur de layout de la future de `matrix::client::MatrixClient::send` sous `matrix-sdk` 0.19 :
// mesurée à 130 au-delà de la limite par défaut de 128 — DSD `matrix` `DEC-4`.
#![recursion_limit = "256"]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc(html_root_url = "https://docs.rs/miryad-core")]
//! # miryad-core
//!
//! Moteur générique derrière le template d'application **miryad**.
//! Vous décrivez votre modèle de données via le trait `MiryadResource` (`resource::MiryadResource`,
//! feature `db`), `miryad-core` fournit tout le reste : auth OIDC, RBAC/ownership, API REST,
//! MCP, `OpenAPI`, et scaffolding frontend.
//!
//! > **80% de l'application vient gratuitement** — une seule implémentation de trait
//! > par entité, lue telle quelle par REST et MCP (zéro duplication).
//!
//! ## Architecture
//!
//! ```text
//! [ Vue 3 + shadcn-vue ]              ← scaffoldé côté app consommatrice
//!         │  REST (cookie OIDC ou token API)
//!         ▼
//! [ miryad-core — couche générique ]   ← jamais de code par entité à écrire
//!   ├─ REST CRUD (axum)
//!   ├─ MCP (tools CRUD, sortie markdown/json/yaml)
//!   ├─ Auth (OIDC + cookie + tokens API, dual-auth)
//!   ├─ RBAC/ownership (par entité)
//!   └─ IR frontend + service statique SPA
//!         │  SeaORM
//!         ▼
//! [ Entités SeaORM → PostgreSQL (CNPG) ]
//! ```
//!
//! ## Installation
//!
//! ```toml
//! [dependencies]
//! miryad-core = { version = "0.1", features = ["mcp"] }
//! sea-orm = { version = "2", features = ["macros", "runtime-tokio-rustls"] }
//! axum = "0.8"
//! ```
//!
//! ## Démarrage rapide
//!
//! ```rust,ignore
//! use axum::Router;
//! use sea_orm::entity::prelude::*;
//! use miryad_core::{
//!     auth::MiryadAuthState,
//!     migration::Migrator,
//!     resource::{AccessPolicy, MiryadResource},
//!     rest::resource_router,
//! };
//! use sea_orm_migration::MigratorTrait;
//!
//! // 1. Déclarez une entité SeaORM
//! #[derive(Clone, Debug, PartialEq, DeriveEntityModel, serde::Serialize, serde::Deserialize)]
//! #[sea_orm(table_name = "recipes")]
//! pub struct Model { #[sea_orm(primary_key)] pub id: i32, pub title: String, pub owner_id: i32 }
//! #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)] pub enum Relation {}
//! impl ActiveModelBehavior for ActiveModel {}
//!
//! // 2. Implémentez MiryadResource — c'est tout
//! impl MiryadResource for Entity {
//!     fn resource_name() -> &'static str { "recipes" }
//!     fn read_policy() -> AccessPolicy { AccessPolicy::Public }
//!     fn write_policy() -> AccessPolicy { AccessPolicy::OwnerOnly }
//!     fn owner_column() -> Option<Column> { Some(Column::OwnerId) }
//! }
//!
//! // 3. Montez les routeurs dans votre AppState (FromRef<MiryadAuthState>)
//! # async fn example(db: sea_orm::DatabaseConnection, auth_state: MiryadAuthState) {
//! Migrator::up(&db, None).await.unwrap();
//! let app: Router = Router::new()
//!     .merge(miryad_core::auth::auth_router::<MiryadAuthState>())
//!     .merge(resource_router::<Entity, MiryadAuthState>())
//!     .with_state(auth_state);
//! # }
//! ```
//!
//! * REST: `GET/POST /api/v1/recipes`, `GET/PUT/DELETE /api/v1/recipes/{id}`
//!   — paginé (`?page=&per_page=&filter=`), RBAC automatique.
//! * `MCP` (feature `mcp`, module `mcp`) : `POST /mcp` — 5 tools par entité.
//! * `OpenAPI` toujours disponible via [`rest::openapi`], Swagger UI derrière `swagger-ui`.
//! * IR frontend pour le générateur TypeScript (feature `db`) : `ir::resource_ir` / `ir::IrRegistry`.
//!
//! ## Profil sans base de données
//!
//! Compilée sans `db` (`--no-default-features`), la crate ne tire ni `sea-orm` ni entités, RBAC,
//! migrations ni tokens API : elle fournit l'authentification OIDC (cookie de session, extracteurs,
//! validation d'un JWT OIDC en `Authorization: Bearer`) et le contrat `OpenAPI` (`rest::openapi`).
//! L'application écrit alors ses propres routes ; la crate n'en monte aucune hors `/auth/*`,
//! `/api/openapi.json` et `/api/swagger-ui`.
//!
//! ```rust,ignore
//! use miryad_core::auth::{auth_router, MiryadAuthState, OidcClient};
//! use miryad_core::rest::openapi::openapi_router;
//! let oidc = Arc::new(OidcClient::new(&oidc_config).await?);
//! let state = MiryadAuthState { oidc_client: oidc, cookie_key, post_login_redirect, post_logout_redirect, secure_cookies };
//! let app = Router::new().merge(auth_router::<MiryadAuthState>()).merge(openapi_router::<MiryadAuthState>(spec)).with_state(state);
//! ```
//!
//! ## Feature flags
//!
//! | Feature | Effet | Dépendances lourdes |
//! |---------|-------|---------------------|
//! | `static-frontend` *(default)* | `frontend::static_frontend_router` — service SPA | `tower-http` |
//! | `swagger-ui` | Swagger UI sur `/api/swagger-ui` | `utoipa-swagger-ui` |
//! | `db` *(default)* | Entités `MiryadResource`, comptes locaux, RBAC, migrations internes, tokens API ; active `sea-orm` | `sea-orm`, `sea-orm-migration` |
//! | `mcp` | Serveur MCP JSON-RPC sur `/mcp` (implique `db`) | `vynil-core` (Handlebars) |
//! | `workflow` | Moteur de workflow DAG sur Restate (implique `db`) — **aucune** route sur le `axum::Router` de l'app (services liés par l'app elle-même, `Endpoint::builder()` ; voir `dsd/miryad-core/workflow.md`) | `restate-sdk`, `uuid`, `tokio`, `vynil-core` (`rhai`) |
//! | `prometheus` | Lecture Prometheus : avec `workflow`, `RhaiStep::with_prometheus` ; avec `lymaille`, `UpstreamModules::with_prometheus` et scripts de `ScriptRunner` | `miryad-connectors` |
//! | `loki` | Lecture Loki, mêmes branchements (`with_loki`) | `miryad-connectors` |
//! | `diag` | Lecture de l'API de diagnostic des instances vynil, mêmes branchements (`with_diag`) ; le client porte une identité unique pour l'application | `vynil-core`, `kube`, `k8s-openapi` |
//! | `systemone` | Client HTTP vers l'API System One (`POST /v1/systemone`), ré-export de `miryad_connectors::systemone` — **aucune** route, aucun état | `miryad-connectors` |
//! | `matrix` | Client Matrix de bot sur `matrix-sdk` 0.18 (E2EE, store `SeaORM`), hors défaut ; implique `db` | `matrix-sdk`, `matrix-sdk-crypto`, `matrix-sdk-store-encryption`, `zeroize`, `tokio` |
//! | `lymaille` | Hôte de la bibliothèque `lymaille` : stores `SeaORM` de ses objets, module des ressources, kind `subagent` avec `workflow` ; implique `db` | `lymaille`, `rhai`, `rustls`, `zeroize`, `tokio`, `vynil-core` |
//! | `dashboards` | Backend de tableaux de bord : registre de widgets, définitions déclaratives, résolution et export TypeScript — **aucun** rendu, aucune route (à l'hôte) ; service de widget scripté avec `lymaille` ; hors défaut, implique `db` | `jsonschema`, `ts-rs` |
//! | `events` | Journal d'événements : boîte d'envoi `emit` transactionnelle et dispatcher vers les consommateurs — **aucune** route, aucune surface montée ; hors défaut, implique `workflow` (donc `db`) | aucune de plus (via `workflow`) |
//! | `triggers` | Déclencheurs de workflow : liaisons paramétrées par horaire ou par événement, réveillées par l'objet périodique de `workflow`, consommées via le journal d'événements ; hors défaut, implique `events` (donc `workflow` et `db`) | aucune de plus (via `events`) |
//! | `notifications` | Boîte de réception : notifications créées à la remise des événements, lecture groupée, marquage, coupures, purge par l'objet périodique de `workflow` ; surfaces REST et MCP fournies par la crate ; hors défaut, implique `events` (donc `workflow` et `db`) | aucune de plus (via `events`) |
//! | `feeds` | Flux Atom et RSS : abonnements, récupération gardée, entrées dédoublonnées ; surfaces REST et MCP fournies par la crate ; hors défaut, implique `triggers` (donc `events`, `workflow` et `db`) | `feed-rs`, `ipnet` |
//! | `embedding` | Plongaisons sémantiques : colonnes `vector`, réconciliation par step et recherche exacte sans index ; surfaces REST et MCP fournies par la crate ; hors défaut, implique `triggers` (donc `events`, `workflow` et `db`) ; exige PostgreSQL et `pgvector` | `sea-orm/sqlx-postgres` |
//!
//! Voir aussi la bibliothèque [`dsd/`](https://github.com/miryad-org/miryad-core/tree/main/dsd) : le Domain
//! [`miryad-core`](https://github.com/miryad-org/miryad-core/blob/main/dsd/miryad-core.md) et une Solution par
//! surface (architecture, décisions, points ouverts).
//!
//! ## Conventions
//!
//! * Pas de `println!`/`dbg!` — [`tracing`].
//! * Erreurs avec code unique `MRD-<DOMAINE>-NNN` (`MRD-AUTH-XXX`, `MRD-REST-XXX`).
//! * `HookError` (`resource::HookError`) reste l'erreur **applicative** de l'application
//!   consommatrice : jamais de code `MRD-*` sur ce chemin, chaque surface la restitue sans lui
//!   imposer la taxonomie de la crate.
//! * Tables internes préfixées `miryad_*`, migrations isolées (tracking table dédiée).

#![warn(rustdoc::broken_intra_doc_links, rustdoc::missing_crate_level_docs)]
// Famille panic/unwrap/indexation interdite en production (`[lints]` de Cargo.toml, harnais
// contractualisé par `tooling.sdd`) mais tolérée sous `cfg(test)` : les modules de tests inline
// héritent de cette exemption depuis la racine de crate, sans `#[allow]` dispersés.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]

// `prometheus` et `loki` demandées seules ne font que relayer `miryad-connectors` à l'hôte ;
// `diag` seule relaye `vynil-core` (DSD `lymaille` `DEC-38`, connecteurs depuis 0.14.0).
#[cfg(any(feature = "prometheus", feature = "loki"))]
use miryad_connectors as _;
#[cfg(feature = "diag")]
use vynil_core as _;

/// Authentification OIDC, cookies de session, tokens API et extracteurs axum.
///
/// Point d'entrée principal : [`auth::MiryadAuthState`] + [`auth::auth_router`].
/// Le dual-auth (cookie **ou** `Authorization: Bearer`) est consommé via
/// [`auth::AuthPrincipal`] — voir [`auth::dual`] et [`auth::middleware::AuthUser`].
pub mod auth;

/// Service statique SPA pour le frontend compilé (feature `static-frontend`).
#[cfg(feature = "static-frontend")]
pub mod frontend;

/// Lecture bornée des corps de réponses HTTP (`./http_body.sdd`) : plafond d'octets sur
/// l'en-tête `Content-Length` annoncé puis lecture par morceaux, pour tous les clients
/// sortants de la crate. Sans gating de feature.
// Les helpers ont des appelants sous features différentes (`matrix`, `workflow`, `systemone`) :
// aucun sous-ensemble de features ne les utilise tous (./http_body.sdd).
#[allow(dead_code)]
pub(crate) mod http_body;

/// Représentation intermédiaire par entité pour le générateur frontend TypeScript (feature `db`).
///
/// Voir [`ir::resource_ir`] et [`ir::IrRegistry`].
#[cfg(feature = "db")]
pub mod ir;

/// Serveur MCP — tools CRUD génériques, sortie JSON/YAML/Markdown (feature `mcp`).
#[cfg(feature = "mcp")]
pub mod mcp;

/// Migrations SeaORM internes (`miryad_*`, feature `db`). À appliquer au démarrage de l'app :
/// `miryad_core::migration::Migrator::up(&db, None).await`.
#[cfg(feature = "db")]
pub mod migration;

/// Pagination partagée par REST et MCP (MCP via `rest::core::list`) — volontairement hors de
/// `rest/`.
pub mod query;

/// RBAC row-level et filtrage de liste par propriétaire (feature `db`).
#[cfg(feature = "db")]
pub mod rbac;

/// Contrat central [`resource::MiryadResource`] et [`resource::AccessPolicy`] (feature `db`).
#[cfg(feature = "db")]
pub mod resource;

/// API REST générique — routeur CRUD + OpenAPI.
pub mod rest;

/// Client HTTP vers l'API System One (feature `systemone`, désactivée par défaut) : `POST
/// /v1/systemone`, aucune route montée, aucun état hors le pool `reqwest` ; ré-export de
/// `miryad_connectors::systemone` depuis 0.14.0.
#[cfg(feature = "systemone")]
pub mod systemone;

/// Client Matrix de bot (feature `matrix`, désactivée par défaut) : E2EE sur `matrix-sdk` 0.18, store
/// de chiffrement dans la base de l'application.
#[cfg(feature = "matrix")]
pub mod matrix;

/// Hôte de la bibliothèque `lymaille` (feature `lymaille`, désactivée par défaut) : stores SeaORM
/// de ses objets, identité de l'appelant, module des ressources exposé aux LLM ; avec `workflow`,
/// kind `subagent`. Implique `db` ; voir `dsd/miryad-core/lymaille.md`.
#[cfg(feature = "lymaille")]
pub mod lymaille;

/// Gestion utilisateurs/groupes (résolution, synchronisation OIDC, comptes de service ; feature
/// `db`).
#[cfg(feature = "db")]
pub mod users;

/// Moteur de workflow à DAG (feature `workflow`) : définitions persistées en base, exécutées par
/// un cluster Restate self-hosté. Ne monte **aucune** route sur le `axum::Router` de l'app — les
/// services `restate-sdk` sont liés par l'app consommatrice elle-même ; voir
/// `dsd/miryad-core/workflow.md`.
#[cfg(feature = "workflow")]
pub mod workflow;

/// Backend de tableaux de bord (feature `dashboards`, désactivée par défaut, implique `db`) :
/// registre de widgets, définitions déclaratives, résolution et export TypeScript — backend seul,
/// sans rendu ni route ; voir `dsd/miryad-core/dashboards.md`.
#[cfg(feature = "dashboards")]
pub mod dashboards;

/// Journal d'événements (feature `events`, désactivée par défaut, implique `workflow` donc
/// `db`) : boîte d'envoi transactionnelle et remise aux consommateurs ; voir
/// `dsd/miryad-core/events.md`.
#[cfg(feature = "events")]
pub mod events;

/// Flux Atom et RSS (feature `feeds`, désactivée par défaut, implique `triggers`, donc
/// `events`, `workflow` et `db`) ; voir `dsd/miryad-core/feeds.md`.
#[cfg(feature = "feeds")]
pub mod feeds;

/// Déclencheurs de workflow (feature `triggers`, désactivée par défaut, implique `events`,
/// donc `workflow` et `db`) : liaisons de données par horaire ou par événement ; voir
/// `dsd/miryad-core/triggers.md`.
#[cfg(feature = "triggers")]
pub mod triggers;

/// Notifications (feature `notifications`, désactivée par défaut, implique `events`, donc
/// `workflow` et `db`) ; voir `dsd/miryad-core/notifications.md`.
#[cfg(feature = "notifications")]
pub mod notifications;

/// Plongaisons (feature `embedding`, désactivée par défaut, implique `triggers`, donc `events`,
/// `workflow` et `db`, et `sea-orm/sqlx-postgres`) ; voir `dsd/miryad-core/embedding.md`.
#[cfg(feature = "embedding")]
pub mod embedding;

/// Schémas jetables du banc PostgreSQL de test (`./test_pg.sdd`, case Q4) : création unique, purge des
/// schémas périmés. Code de test seulement.
#[cfg(all(test, feature = "db"))]
pub(crate) mod test_pg;

/// Pose des abonnés `tracing` de test, sans cache d'intérêt empoisonné (`./test_trace.sdd`,
/// issue #117) : `set_default` et `with_default` posent le gardien d'intérêt puis délèguent.
/// Code de test seulement.
#[cfg(test)]
pub(crate) mod test_trace;

#[cfg(test)]
mod tests {
    /// Scénario verrouillé : « workflow gated par la feature workflow » (`./lib.sdd`, amendement
    /// 2026-09-23). Même méthode que `mcp_gated_compiles` : le test entier est placé sous
    /// `#[cfg(feature = "workflow")]` — dans les six combinaisons sans la feature, `workflow`
    /// « n'est pas déclaré du tout » (`Handles` de `./lib.sdd`) et un test résiduel vide serait
    /// précisément le squelette que ce contrat refuse. Sous
    /// `--no-default-features --features workflow`, les quatre chemins plats du `Then` résolvent.
    #[cfg(feature = "workflow")]
    #[test]
    fn workflow_gated_compiles() {
        // Les quatre chemins du `Then` en position de type, sans instanciation ni liaison
        // (mêmes raisons de harnais que `chemins_plats_resolvent_sans_structure_interne`).
        fn witness(
            _: Option<crate::workflow::DagInterpreter>,
            _: Option<crate::workflow::StepDispatcher>,
            _: Option<Box<dyn crate::workflow::MiryadWorkflowStep>>,
            _: Option<crate::workflow::StepRegistry>,
        ) {
        }
        witness(None, None, None, None);
        // Clause « But » du scénario : aucune route n'apparaît sur un `axum::Router` construit
        // sans que l'app n'appelle elle-même `Endpoint::builder()`. La garantie est structurelle
        // (`Forbids` de `./workflow/mod.sdd` : aucun `axum`/`tower` dans le module) ; ce témoin
        // l'exécute : un routeur assemblé par l'app sans intervention de `workflow` reste vide.
        assert!(
            !axum::Router::<()>::new().has_routes(),
            "workflow ne doit monter aucune route sur un Router que l'app ne construit pas elle-même"
        );
    }

    /// Scénario verrouillé : « sans db la surface se réduit à auth, query et `rest::openapi` »
    /// (`./lib.sdd`, amendement 2026-10-19). Sous `--no-default-features` (sans `db`), les six
    /// chemins du `Then` compilent. La clause d'absence (aucun `sea-orm` dans le graphe normal)
    /// n'est pas un test Rust : elle se prouve par `cargo tree -e normal -i sea-orm`.
    #[cfg(not(feature = "db"))]
    #[test]
    fn db_absent_surface() {
        fn witness(
            _: Option<crate::auth::MiryadAuthState>,
            _: Option<crate::auth::AuthPrincipal>,
            _: Option<crate::auth::middleware::AuthUser>,
            _: Option<crate::query::Pagination>,
        ) {
        }
        fn _openapi_surface<S>()
        where
            S: Clone + Send + Sync + 'static,
        {
            std::hint::black_box(crate::rest::openapi::openapi_router::<S>);
        }
        witness(None, None, None, None);
        std::hint::black_box(crate::auth::auth_router::<crate::auth::MiryadAuthState>);
    }

    /// Scénario verrouillé : « les modules d'entités sont gatés par db » (`./lib.sdd`,
    /// amendement 2026-10-19). Sous `--no-default-features --features db`, les sept chemins du
    /// `Then` compilent : types en position `Option`, items de fonction référencés sans appel,
    /// fonctions génériques sous leurs bornes.
    #[cfg(feature = "db")]
    #[test]
    fn db_gates_modules() {
        fn witness(_: Option<crate::ir::IrRegistry>, _: Option<crate::migration::Migrator>) {}
        fn _resource_trait_resolves<E: crate::resource::MiryadResource>() {}
        fn _rbac_surface<E>()
        where
            E: crate::resource::MiryadResource,
            E::Model: sea_orm::ModelTrait<Entity = E>,
        {
            std::hint::black_box(crate::rbac::can_read::<E>);
        }
        fn _rest_surface<E, S>()
        where
            E: crate::rest::RestEntity,
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::rest::resource_router::<E, S>);
        }
        witness(None, None);
        std::hint::black_box(crate::users::resolve_user::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::auth::validate_token);
    }

    /// Scénario verrouillé : « mcp, workflow et matrix impliquent db » (`./lib.sdd`, amendement
    /// 2026-10-19). Sous chacune de ces features (sans `db` explicite), `resource` est résolvable
    /// et `db` est activée par implication dans `[features]`.
    #[cfg(any(feature = "mcp", feature = "workflow", feature = "matrix"))]
    #[test]
    fn features_imply_db() {
        fn _resource_trait_resolves<E: crate::resource::MiryadResource>() {}
        let db_active = cfg!(feature = "db");
        assert!(
            db_active,
            "`mcp`, `workflow` et `matrix` doivent impliquer `db` dans `[features]`"
        );
    }

    /// Scénario verrouillé : « surface sous dashboards » (`./lib.sdd`, amendement 2026-11-24).
    /// Sous `--no-default-features --features dashboards` (qui implique `db` dans `[features]`),
    /// le module gate résout par les chemins plats `miryad_core::dashboards::…` — types en
    /// position `Option`, items de fonction référencés sans appel — et la doc de crate honore le
    /// paragraphe amendé du `Must` : le tableau nomme la feature `dashboards` (hors `default`,
    /// implique `db`) et le croisement `dashboards` + `lymaille` (service de widget scripté) sans
    /// le présenter comme une feature ; le `///` de la déclaration ne promet aucun rendu — le
    /// module est backend seul (`./dashboards/mod.sdd` `Purpose`).
    #[cfg(feature = "dashboards")]
    #[test]
    fn dashboards_gated_surface() {
        fn witness(
            _: Option<crate::dashboards::DashboardsError>,
            _: Option<crate::dashboards::DashboardsFailure>,
            _: Option<crate::dashboards::DashboardDef>,
            _: Option<crate::dashboards::WidgetRegistry>,
        ) {
        }
        witness(None, None, None, None);
        std::hint::black_box(crate::dashboards::export_typescript);
        std::hint::black_box(crate::dashboards::configure);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let dashboards_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `dashboards`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `dashboards` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-24)",
            );
        assert!(
            dashboards_row.contains("implique `db`") && dashboards_row.contains("`lymaille`"),
            "la ligne `dashboards` doit dire qu'elle implique `db` et nommer le croisement avec \
             `lymaille` (service de widget scripté) : `{dashboards_row}`"
        );
        assert!(
            !doc.contains("| `dashboards,lymaille`"),
            "le croisement `dashboards` + `lymaille` est nommé sans être présenté comme une \
             feature (`Must` de `./lib.sdd`, amendement 2026-11-24)"
        );
        let decl_at = lib
            .find("pub mod dashboards;")
            .expect("`pub mod dashboards` est déclaré à la racine");
        // La déclaration est précédée de son `#[cfg(feature = "dashboards")]` : la collecte remonte
        // au-delà des lignes d'attribut (et des lignes vides) avant de prendre le bloc `///`, sinon
        // `mod_doc` serait vide et l'assert suivant vacue.
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod dashboards` doit trouver un bloc de doc non vide \
             (garde anti-vacuité) : `{mod_doc}`"
        );
        // « ne promet aucun rendu » s'honore par la négation explicite de la doc corrigée
        // (« backend seul, sans rendu ni route ») : un simple `!contains("rendu")` serait rouge sur
        // cette formulation même, et n'était vert que par la vacuité de la collecte.
        assert!(
            mod_doc.contains("backend seul") && mod_doc.contains("sans rendu"),
            "le `///` de `pub mod dashboards` doit dire le module backend seul et nier tout rendu \
             (`./dashboards/mod.sdd` `Purpose`) : `{mod_doc}`"
        );
    }

    /// Scénario verrouillé : « surface sous events » (`./lib.sdd`, amendement 2026-11-24).
    /// Sous `--no-default-features --features events` (qui implique `workflow`, donc `db`,
    /// dans `[features]`), le module gate résout par les chemins plats `miryad_core::events::…`
    /// — types en position `Option`, items de fonction référencés sans appel — et la doc de
    /// crate honore le paragraphe amendé du `Must` : le tableau nomme la feature `events`
    /// hors `default`, impliquant `workflow`, et le `///` de la déclaration porte la même
    /// implication.
    #[cfg(feature = "events")]
    #[test]
    fn events_gated_surface() {
        fn witness(
            _: Option<crate::events::EventsError>,
            _: Option<crate::events::EventsFailure>,
            _: Option<crate::events::NewEvent>,
            _: Option<crate::events::EventsConfig>,
        ) {
        }
        witness(None, None, None, None);
        std::hint::black_box(crate::events::validate_kind_name);
        std::hint::black_box(crate::events::configure);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let events_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `events`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `events` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-24)",
            );
        assert!(
            events_row.contains("hors défaut") && events_row.contains("implique `workflow`"),
            "la ligne `events` doit dire la feature hors défaut et impliquant `workflow` : \
             `{events_row}`"
        );
        let decl_at = lib
            .find("pub mod events;")
            .expect("`pub mod events` est déclaré à la racine");
        // La déclaration est précédée de son `#[cfg(feature = "events")]` : la collecte remonte
        // au-delà des lignes d'attribut (et des lignes vides) avant de prendre le bloc `///`,
        // sinon `mod_doc` serait vide et l'assert suivant vacue (piège consigné au cycle
        // `dashboards`).
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod events` doit trouver un bloc de doc non vide \
             (garde anti-vacuité) : `{mod_doc}`"
        );
        assert!(
            mod_doc.contains("implique `workflow`"),
            "le `///` de `pub mod events` doit dire l'implication de `workflow` (`Must` de \
             `./lib.sdd`, amendement 2026-11-24) : `{mod_doc}`"
        );
    }

    /// Scénario verrouillé : « surface sous triggers » (`./lib.sdd`, amendement 2026-11-24).
    /// Sous `--no-default-features --features triggers` (qui implique `events`, donc
    /// `workflow` et `db`, dans `[features]`), le module gate résout par les chemins plats
    /// `miryad_core::triggers::…` — types en position `Option`, items de fonction référencés
    /// sans appel — et la doc de crate honore le paragraphe amendé du `Must` : le tableau
    /// nomme la feature `triggers` hors `default`, impliquant `events`, et le `///` de la
    /// déclaration porte la même implication.
    #[cfg(feature = "triggers")]
    #[test]
    fn triggers_gated_surface() {
        fn witness(
            _: Option<crate::triggers::TriggersError>,
            _: Option<crate::triggers::TriggersFailure>,
            _: Option<crate::triggers::InternalBinding>,
            _: Option<crate::triggers::TriggersConfig>,
        ) {
        }
        witness(None, None, None, None);
        std::hint::black_box(crate::triggers::validate_name);
        std::hint::black_box(crate::triggers::configure);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let triggers_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `triggers`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `triggers` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-24)",
            );
        assert!(
            triggers_row.contains("hors défaut") && triggers_row.contains("implique `events`"),
            "la ligne `triggers` doit dire la feature hors défaut et impliquant `events` : \
             `{triggers_row}`"
        );
        let decl_at = lib
            .find("pub mod triggers;")
            .expect("`pub mod triggers` est déclaré à la racine");
        // Même collecte que `events_gated_surface` : saut des lignes d'attribut avant le bloc
        // `///`, garde anti-vacuité.
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod triggers` doit trouver un bloc de doc non vide \
             (garde anti-vacuité) : `{mod_doc}`"
        );
        assert!(
            mod_doc.contains("implique `events`"),
            "le `///` de `pub mod triggers` doit dire l'implication de `events` (`Must` de \
             `./lib.sdd`, amendement 2026-11-24) : `{mod_doc}`"
        );
    }

    /// Scénario verrouillé : « surface sous notifications » (`./lib.sdd`, amendement
    /// 2026-11-27). Sous `--no-default-features --features notifications` (qui implique
    /// `events`, donc `workflow` et `db`, dans `[features]`), le module gate résout par les
    /// chemins plats `miryad_core::notifications::…` — types en position `Option`, items de
    /// fonction référencés sans appel — et la doc de crate honore le paragraphe amendé du
    /// `Must` : le tableau nomme la feature `notifications` hors `default`, impliquant
    /// `events`, et le `///` de la déclaration porte la même implication.
    #[cfg(feature = "notifications")]
    #[test]
    fn notifications_gated_surface() {
        fn witness(
            _: Option<crate::notifications::NotificationsError>,
            _: Option<crate::notifications::NotificationsFailure>,
            _: Option<crate::notifications::NotificationsConsumer>,
            _: Option<crate::notifications::NotificationsJob>,
        ) {
        }
        witness(None, None, None, None);
        std::hint::black_box(crate::notifications::start_notifications);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let notifications_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `notifications`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `notifications` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-27)",
            );
        assert!(
            notifications_row.contains("hors défaut") && notifications_row.contains("implique `events`"),
            "la ligne `notifications` doit dire la feature hors défaut et impliquant `events` : \
             `{notifications_row}`"
        );
        let decl_at = lib
            .find("pub mod notifications;")
            .expect("`pub mod notifications` est déclaré à la racine");
        // Même collecte que `events_gated_surface` : saut des lignes d'attribut avant le bloc
        // `///`, garde anti-vacuité.
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod notifications` doit trouver un bloc de doc non \
             vide (garde anti-vacuité) : `{mod_doc}`"
        );
        assert!(
            mod_doc.contains("implique `events`"),
            "le `///` de `pub mod notifications` doit dire l'implication de `events` (`Must` \
             de `./lib.sdd`, amendement 2026-11-27) : `{mod_doc}`"
        );
    }

    /// Scénario verrouillé : « la surface plate existe sous feeds » (`./feeds/mod.sdd`, cases
    /// F20 et V10) et « surface sous feeds » (`./lib.sdd`, amendement 2026-11-27). Sous
    /// `--no-default-features --features feeds` (qui implique `triggers`, donc `events`,
    /// `workflow` et `db`, dans `[features]`), le module gate résout par les chemins plats
    /// `miryad_core::feeds::…` — types en position `Option`, items de fonction référencés sans
    /// appel — et la doc de crate honore le paragraphe amendé du `Must` : le tableau nomme la
    /// feature `feeds` hors `default`, impliquant `triggers`, et le `///` de la déclaration
    /// porte la même implication. Sous les features additionnelles, `register_feed_tools`
    /// (`mcp`) et `FeedsHostModule` (`lymaille`) s'ajoutent à la surface, au `cfg` près de
    /// l'`Exposes` de `./feeds/mod.sdd`. Les ré-exports neufs de la recherche, sous `embedding`
    /// en plus de `feeds` (amendement 2026-11-29, case V10), sont nommés par le test distinct
    /// `feeds_search_gated_surface` — seuil `too_many_lines` du harnais oblige.
    #[cfg(feature = "feeds")]
    #[test]
    fn feeds_gated_surface() {
        // Témoins en position de type, groupés par tranche de sept paramètres ou moins (seuil
        // `clippy::too_many_arguments`, harnais `pedantic`) — jamais instanciés.
        fn witness_error_policy(
            _: Option<crate::feeds::FeedsError>,
            _: Option<crate::feeds::FeedsFailure>,
            _: Option<crate::feeds::FeedsNetPolicy>,
            _: Option<crate::feeds::IpNet>,
        ) {
        }
        fn witness_service(
            _: Option<crate::feeds::FeedsLimits>,
            _: Option<crate::feeds::FeedsService>,
            _: Option<crate::feeds::FeedAudience>,
        ) {
        }
        fn witness_views(
            _: Option<crate::feeds::SubscriptionView>,
            _: Option<crate::feeds::EntryItem>,
            _: Option<crate::feeds::EntryDetail>,
            _: Option<crate::feeds::EntryFilter>,
            _: Option<crate::feeds::EntryStateChange>,
        ) {
        }
        fn witness_poll(_: Option<crate::feeds::PollReport>, _: Option<crate::feeds::FeedsPollStep>) {}
        // `feeds_router` est générique sur l'état de l'hôte : résolu sous les bornes `where`
        // qu'il exige, jamais instancié (patron de `all_features_surface`).
        fn _feeds_router_resolves<S>()
        where
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::feeds::feeds_router::<S>);
        }
        #[cfg(feature = "mcp")]
        fn _register_feed_tools_resolves() {
            std::hint::black_box(crate::feeds::register_feed_tools);
        }
        // `FeedsHostModule` n'existe que sous `lymaille` en plus de `feeds` (`Exposes` de
        // `./feeds/mod.sdd`) ; en position de type, jamais instancié.
        #[cfg(feature = "lymaille")]
        fn witness_host(_: Option<crate::feeds::FeedsHostModule>) {}
        witness_error_policy(None, None, None, None);
        witness_service(None, None, None);
        witness_views(None, None, None, None, None);
        witness_poll(None, None);
        // Fonctions et constante référencées en valeur sans être appelées — leur sémantique est
        // prouvée dans les tests inline de leurs fichiers (patron de
        // `notifications_gated_surface`).
        std::hint::black_box(crate::feeds::FEED_ENTRY_CREATED);
        std::hint::black_box(crate::feeds::feed_scope);
        std::hint::black_box(crate::feeds::register_feed_events);
        std::hint::black_box(crate::feeds::subscribe);
        std::hint::black_box(crate::feeds::unsubscribe);
        std::hint::black_box(crate::feeds::list_subscriptions);
        std::hint::black_box(crate::feeds::list_entries);
        std::hint::black_box(crate::feeds::get_entry);
        std::hint::black_box(crate::feeds::set_entry_state);
        std::hint::black_box(crate::feeds::mark_all_read);
        std::hint::black_box(crate::feeds::poll_due);
        std::hint::black_box(crate::feeds::feeds_poll_binding);
        #[cfg(feature = "lymaille")]
        witness_host(None);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let feeds_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `feeds`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `feeds` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-27)",
            );
        assert!(
            feeds_row.contains("hors défaut") && feeds_row.contains("implique `triggers`"),
            "la ligne `feeds` doit dire la feature hors défaut et impliquant `triggers` : \
             `{feeds_row}`"
        );
        let decl_at = lib
            .find("pub mod feeds;")
            .expect("`pub mod feeds` est déclaré à la racine");
        // Même collecte que `notifications_gated_surface` : saut des lignes d'attribut avant le
        // bloc `///`, garde anti-vacuité.
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod feeds` doit trouver un bloc de doc non vide \
             (garde anti-vacuité) : `{mod_doc}`"
        );
        assert!(
            mod_doc.contains("implique `triggers`"),
            "le `///` de `pub mod feeds` doit dire l'implication de `triggers` (`Must` de \
             `./lib.sdd`, amendement 2026-11-27) : `{mod_doc}`"
        );
    }

    /// Scénario verrouillé : « la surface plate existe sous feeds » (`./feeds/mod.sdd`,
    /// amendement 2026-11-29, case V10) — la tranche des ré-exports neufs de la recherche,
    /// complémentaire de `feeds_gated_surface` (case F20). Sous
    /// `--no-default-features --features feeds,embedding`, les chemins plats neufs
    /// `miryad_core::feeds::…` résolvent — items de fonction référencés sans appel,
    /// `feeds_search_router` résolu sous les bornes `where` qu'il exige, jamais instancié
    /// (patron d'`embedding_gated_surface`) — et `register_feed_search_tool` s'y ajoute sous
    /// `mcp` en plus (case V8 de `./feeds/mcp.sdd`). Le ré-export `pub(crate)`
    /// `vector_migrations` est prouvé vivant par son appelant de `./migration/mod.rs` (case V3).
    #[cfg(all(feature = "feeds", feature = "embedding"))]
    #[test]
    fn feeds_search_gated_surface() {
        fn _feed_search_resolves<S>()
        where
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::feeds::search_entries);
            std::hint::black_box(crate::feeds::register_feed_entries);
            std::hint::black_box(crate::feeds::feeds_search_router::<S>);
        }
        #[cfg(feature = "mcp")]
        fn _register_feed_search_tool_resolves() {
            std::hint::black_box(crate::feeds::register_feed_search_tool);
        }
    }

    /// Verrou de la description du type `feeds.entry.created` (solde du `[?]` de
    /// `src/feeds/audience.sdd`, case F9) : la description portée par le
    /// registre — celle qu'affiche le catalogue notifiable de
    /// `src/notifications/preferences.rs` — est exactement `"New entry in a subscribed feed"`.
    /// Patron « catalogue » des tests de `src/events/config.rs` : `notifiable()` est
    /// l'accesseur `pub(crate)` de `src/events/config.rs` qui alimente ce catalogue, atteint
    /// ici depuis les tests de la même crate. Tranche consignée : `notifiable()` n'existe que
    /// sous la feature `notifications` (le `cfg` de son graphe dans `events/config.rs`) — sous
    /// `feeds` seul, aucune surface publique n'expose la description stockée ; le verrou tourne
    /// donc sous `feeds` + `notifications`, couvert par les profils `vanyline` et `complet` de
    /// `/tooling.sdd`.
    #[cfg(all(feature = "feeds", feature = "notifications"))]
    #[test]
    fn feeds_entry_created_porte_sa_description() {
        let mut kinds = crate::events::EventKinds::default();
        crate::feeds::register_feed_events(&mut kinds).expect("la déclaration du type des flux réussit");
        assert_eq!(
            kinds.notifiable(),
            vec![(crate::feeds::FEED_ENTRY_CREATED, "New entry in a subscribed feed")],
            "le type `feeds.entry.created` porté par le registre alimentant le catalogue \
             notifiable porte exactement la description de `src/feeds/audience.sdd`"
        );
    }

    /// Scénario verrouillé : « la surface plate existe sous embedding » (`./embedding/mod.sdd`,
    /// case E17) et « surface sous embedding » (`./lib.sdd`, amendement 2026-11-29). Sous
    /// `--no-default-features --features embedding` (qui implique `triggers`, donc `events`,
    /// `workflow` et `db`, et ajoute `sea-orm/sqlx-postgres`, dans `[features]`), le module gate
    /// résout par les chemins plats `miryad_core::embedding::…` — types en position `Option`,
    /// items de fonction référencés sans appel — et la doc de crate honore l'amendement : le
    /// tableau nomme la feature `embedding` hors `default`, impliquant `triggers`, et exigeant
    /// PostgreSQL et `pgvector` ; le `///` de la déclaration porte la même implication. Sous les
    /// features additionnelles, `register_search_tool` (`mcp`) et `LymailleProvider`
    /// (`lymaille`) s'ajoutent à la surface, au `cfg` près de l'`Exposes` de
    /// `./embedding/mod.sdd`.
    #[cfg(feature = "embedding")]
    #[test]
    fn embedding_gated_surface() {
        // Témoins en position de type, groupés par tranche de sept paramètres ou moins (seuil
        // `clippy::too_many_arguments`, harnais `pedantic`) — jamais instanciés.
        fn witness_error_provider(
            _: Option<crate::embedding::EmbeddingError>,
            _: Option<crate::embedding::EmbeddingFailure>,
            _: Option<crate::embedding::Embedding>,
            _: Option<&dyn crate::embedding::EmbeddingProvider>,
            _: Option<crate::embedding::ProviderError>,
        ) {
        }
        fn witness_service(
            _: Option<crate::embedding::EmbeddingLimits>,
            _: Option<crate::embedding::EmbeddingService>,
            _: Option<crate::embedding::ReconcileReport>,
            _: Option<crate::embedding::EmbeddingReconcileStep>,
        ) {
        }
        fn witness_search(
            _: Option<crate::embedding::SearchParams>,
            _: Option<crate::embedding::SearchHit<()>>,
            _: Option<crate::embedding::SearchResults<()>>,
        ) {
        }
        // `search_router` est générique sur la ressource et l'état de l'hôte : résolu sous les
        // bornes `where` qu'il exige, jamais instancié (patron de `all_features_surface`).
        fn _search_router_resolves<E, S>()
        where
            E: crate::embedding::EmbeddableResource,
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::embedding::default_text::<E>);
            std::hint::black_box(crate::embedding::search::<E>);
            std::hint::black_box(crate::embedding::search_router::<E, S>);
        }
        #[cfg(feature = "mcp")]
        fn _register_search_tool_resolves<E: crate::embedding::EmbeddableResource>() {
            std::hint::black_box(crate::embedding::register_search_tool::<E>);
        }
        // `LymailleProvider` n'existe que sous `lymaille` en plus d'`embedding` (`Exposes` de
        // `./embedding/mod.sdd`) ; en position de type, jamais instancié.
        #[cfg(feature = "lymaille")]
        fn _witness_lymaille(_: Option<crate::embedding::LymailleProvider<()>>) {}
        witness_error_provider(None, None, None, None, None);
        witness_service(None, None, None, None);
        witness_search(None, None, None);
        // Fonctions et constantes référencées en valeur sans être appelées — leur sémantique est
        // prouvée dans les tests inline de leurs fichiers (patron de
        // `notifications_gated_surface`).
        std::hint::black_box(crate::embedding::add_embedding_columns::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::embedding::drop_embedding_columns::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::embedding::reconcile);
        std::hint::black_box(crate::embedding::embedding_reconcile_binding);
        std::hint::black_box(crate::embedding::DEFAULT_SEARCH_LIMIT);
        std::hint::black_box(crate::embedding::MAX_SEARCH_LIMIT);
        std::hint::black_box(crate::embedding::MAX_QUERY_BYTES);
        let lib = crate_source();
        let doc = crate_doc_block(lib);
        let embedding_row = doc
            .lines()
            .find(|line| line.trim_start().starts_with("//! | `embedding`"))
            .expect(
                "le tableau des features de la doc de crate doit nommer `embedding` \
                 (`Must` de `./lib.sdd`, amendement 2026-11-29)",
            );
        assert!(
            embedding_row.contains("hors défaut") && embedding_row.contains("implique `triggers`"),
            "la ligne `embedding` doit dire la feature hors défaut et impliquant `triggers` : \
             `{embedding_row}`"
        );
        assert!(
            embedding_row.contains("PostgreSQL") && embedding_row.contains("pgvector"),
            "la ligne `embedding` doit dire l'exigence de PostgreSQL et de `pgvector` \
             (amendement 2026-11-29 de `./lib.sdd`) : `{embedding_row}`"
        );
        let decl_at = lib
            .find("pub mod embedding;")
            .expect("`pub mod embedding` est déclaré à la racine");
        // Même collecte que `notifications_gated_surface` : saut des lignes d'attribut avant le
        // bloc `///`, garde anti-vacuité.
        let mod_doc: String = lib[..decl_at]
            .lines()
            .rev()
            .skip_while(|line| {
                let trimmed = line.trim_start();
                trimmed.is_empty() || trimmed.starts_with("#[")
            })
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !mod_doc.is_empty(),
            "la collecte du `///` de `pub mod embedding` doit trouver un bloc de doc non vide \
             (garde anti-vacuité) : `{mod_doc}`"
        );
        assert!(
            mod_doc.contains("implique `triggers`"),
            "le `///` de `pub mod embedding` doit dire l'implication de `triggers` (`Must` de \
             `./lib.sdd`, amendement 2026-11-29) : `{mod_doc}`"
        );
    }

    // Les six tests de contrat documentaire (`test_lint_exemption_alignment`,
    // `query_doc_matches_reality`, `hook_error_doc`, `doc_links_feature_stable`,
    // `documented_paths_resolve`, `bin_target_unaffected`) comparent le contrat racine au source
    // de `lib.rs` et de `Cargo.toml` tels que compilés : `include_str!` donne exactement la
    // matière que lit rustdoc, sans relancer cargo depuis un test. Les chemins d'items génériques
    // (`resource_router`, `resource_ir`, les routeurs gatés) sont résolus en position d'item de
    // fonction ou sous bornes `where`, jamais instanciés ni appelés.

    fn crate_source() -> &'static str {
        include_str!("lib.rs")
    }

    fn cargo_toml_source() -> &'static str {
        include_str!("../Cargo.toml")
    }

    /// Le bloc `//!` (documentation de crate) du source, lignes jointes.
    fn crate_doc_block(source: &str) -> String {
        source
            .lines()
            .filter(|line| line.starts_with("//!"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Cibles des liens du bloc `//!` : liens en ligne `](cible)`, et liens raccourcis
    /// [`chemin`] non suivis de `(` ni `[` (les liens complets [`libellé`](cible) sont couverts
    /// par leur cible).
    fn intra_doc_targets(doc: &str) -> Vec<String> {
        let mut targets = Vec::new();
        for (pos, _) in doc.match_indices("](") {
            let after = &doc[pos + 2..];
            let end = after.find([')', ' ']).unwrap_or(after.len());
            targets.push(after[..end].to_string());
        }
        for (pos, _) in doc.match_indices("[`") {
            let after = &doc[pos..];
            let Some(close) = after.find("`]") else {
                continue;
            };
            let next = after[close + 2..].chars().next();
            if matches!(next, Some('(' | '[')) {
                continue;
            }
            targets.push(after[2..close].to_string());
        }
        targets
    }

    /// Scénario verrouillé : « surface par défaut complète » (`./lib.sdd`). Le `Given` est la
    /// compilation en features par défaut (`static-frontend`) : sous les combinaisons sans cette
    /// feature, `frontend` « n'est pas déclaré du tout » (`Handles` de `./lib.sdd`) et un test
    /// résiduel serait le squelette que ce contrat refuse — même méthode que
    /// `workflow_gated_compiles`. Les neuf chemins `miryad_core::…` du `Then` compilent : huit
    /// par témoins de types en position `Option`, `frontend` par l'item de
    /// `frontend::static_frontend_router` sous les mêmes bornes `S`, jamais appelé.
    #[cfg(all(feature = "static-frontend", feature = "db"))]
    #[test]
    fn default_surface_compiles() {
        fn witness(
            _: Option<crate::auth::MiryadAuthState>,
            _: Option<crate::ir::IrRegistry>,
            _: Option<crate::migration::Migrator>,
            _: Option<crate::query::Pagination>,
            _: Option<crate::rbac::ListAccess>,
            _: Option<crate::resource::AccessPolicy>,
            _: Option<crate::rest::error::RestError>,
        ) {
        }
        fn witness_users(_: Option<crate::users::User>) {}
        fn _frontend_router<S: Clone + Send + Sync + 'static>() {
            let router = crate::frontend::static_frontend_router::<S>("spa");
            std::mem::drop(router);
        }
        witness(None, None, None, None, None, None, None);
        witness_users(None);
        std::hint::black_box(crate::auth::auth_router::<crate::auth::MiryadAuthState>);
    }

    /// Scénario verrouillé : « mcp gated par la feature mcp » (`./lib.sdd`). Sous
    /// `--no-default-features --features mcp`, les quatre items publics promis par l'`Exposes`
    /// de `./lib.sdd` (`mcp_router`, `McpToolRegistry`, `McpError`, `OutputFormat`) sont
    /// résolvables.
    #[cfg(feature = "mcp")]
    #[test]
    fn mcp_gated_compiles() {
        fn witness(
            _: Option<crate::mcp::McpToolRegistry>,
            _: Option<crate::mcp::McpError>,
            _: Option<crate::mcp::OutputFormat>,
        ) {
        }
        witness(None, None, None);
        std::hint::black_box(crate::mcp::mcp_router::<crate::auth::MiryadAuthState>);
    }

    /// Scénario verrouillé : « static-frontend retiré garde le reste de la surface »
    /// (`./lib.sdd`). Sous `--no-default-features`, `rest` reste disponible — témoin de type ;
    /// `resource` et `ir`, gatés par `db` (amendement 2026-10-19), ne sont plus témoins ici.
    /// La clause « `frontend` n'est pas déclaré » est
    /// structurelle et vérifiée par la combinaison elle-même : `frontend.rs`, seul consommateur
    /// de `tower-http`, n'est pas compilé — une déclaration hors `#[cfg]` ferait échouer le build
    /// bien avant le test, et tout chemin `crate::frontend::…` serait une erreur de compilation.
    /// La clause « `tower-http` n'est pas dans le graphe de dépendances » est verrouillée par les
    /// deux lignes contractuelles de `/Cargo.toml` : dépendance `optional = true`, activable
    /// uniquement par `static-frontend`.
    #[cfg(not(feature = "static-frontend"))]
    #[test]
    fn static_frontend_absent_surface() {
        // `rest::error` est gaté par `db` : témoin de type sous `db` seulement.
        #[cfg(feature = "db")]
        {
            fn witness(_: Option<crate::rest::error::RestError>) {}
            witness(None);
        }
        let cargo = cargo_toml_source();
        assert!(
            cargo.contains("static-frontend = [\"dep:tower-http\"]"),
            "`tower-http` ne doit être activable que par `static-frontend`"
        );
        let tower_line = cargo
            .lines()
            .find(|line| line.trim_start().starts_with("tower-http ="))
            .expect("`tower-http` doit rester déclaré dans `[dependencies]`");
        assert!(
            tower_line.contains("optional = true"),
            "`tower-http` doit rester une dépendance optionnelle"
        );
    }

    /// Scénario verrouillé : « chemins documentés résolus sans ré-export racine » (`./lib.sdd`).
    /// Les onze chemins promis par la documentation racine résolvent depuis les chemins plats
    /// `miryad_core::<module>::…` — types en position `Option`, items de fonction concrets
    /// référencés sans appel, `resource_router` et `resource_ir` (génériques) résolus sous les
    /// bornes `where` qu'ils exigent, jamais instanciés. Clause « But » : aucun `pub use` de
    /// racine n'apparaît dans le source (`Must not` de `./lib.sdd`).
    #[cfg(feature = "db")]
    #[test]
    fn documented_paths_resolve() {
        fn witness(
            _: Option<crate::auth::AuthPrincipal>,
            _: Option<crate::auth::middleware::AuthUser>,
            _: Option<crate::auth::MiryadAuthState>,
            _: Option<crate::ir::IrRegistry>,
            _: Option<crate::migration::Migrator>,
            _: Option<crate::resource::AccessPolicy>,
        ) {
        }
        fn _resource_trait_resolves<E: crate::resource::MiryadResource>() {}
        fn _generic_surface_paths<E, S>()
        where
            E: crate::rest::RestEntity,
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::rest::resource_router::<E, S>);
            std::hint::black_box(crate::ir::resource_ir::<E>);
        }
        witness(None, None, None, None, None, None);
        std::hint::black_box(crate::auth::auth_router::<crate::auth::MiryadAuthState>);
        std::hint::black_box(crate::rest::openapi::openapi_router::<crate::auth::MiryadAuthState>);
        let has_root_pub_use = crate_source()
            .lines()
            .any(|line| line.trim_start().starts_with("pub use "));
        assert!(
            !has_root_pub_use,
            "les chemins consommés sont `miryad_core::<module>::…` : aucun `pub use` de racine (`Must not` de `./lib.sdd`)"
        );
    }

    /// Scénario verrouillé : « exemption alignée exactement sur la famille stricte »
    /// (`./lib.sdd`). La liste des entrées `deny` de `[lints.clippy]` de `/Cargo.toml` hors les
    /// deux groupes `pedantic`/`cargo` (la famille stricte, treize lints) est comparée à la liste
    /// de l'attribut `#![cfg_attr(test, allow(…))]` de `./lib.rs` : les deux listes sont
    /// identiques, et ni `pedantic` ni `cargo` ne figurent dans l'exemption.
    #[test]
    fn test_lint_exemption_alignment() {
        let mut deny_entries: Vec<String> = Vec::new();
        let mut in_section = false;
        for line in cargo_toml_source().lines() {
            let line = line.trim();
            if line == "[lints.clippy]" {
                in_section = true;
            } else if in_section && line.starts_with('[') {
                break;
            } else if in_section
                && !line.is_empty()
                && !line.starts_with('#')
                && let Some((key, value)) = line.split_once('=')
                && value.contains("deny")
            {
                deny_entries.push(key.trim().to_string());
            }
        }
        let groups: Vec<&String> = deny_entries
            .iter()
            .filter(|entry| entry.as_str() == "pedantic" || entry.as_str() == "cargo")
            .collect();
        assert_eq!(
            groups.len(),
            2,
            "`pedantic` et `cargo` doivent rester `deny` dans `[lints.clippy]`"
        );
        let strict: Vec<String> = deny_entries
            .into_iter()
            .filter(|entry| entry != "pedantic" && entry != "cargo")
            .collect();
        assert_eq!(
            strict.len(),
            13,
            "la famille stricte compte exactement treize lints `deny`"
        );
        let lib = crate_source();
        let attr_at = lib
            .find("#![cfg_attr(")
            .expect("la racine porte ses attributs `cfg_attr`");
        let after_attr = &lib[attr_at..];
        let allow_at = after_attr
            .find("allow(")
            .expect("l'exemption racine est un `allow(…)` sous `cfg_attr(test, …)`");
        let allow_body = &after_attr[allow_at + "allow(".len()..];
        let allow_end = allow_body.find(')').expect("`allow(…)` est fermé");
        let mut allowed: Vec<String> = allow_body[..allow_end]
            .split(',')
            .map(|entry| entry.trim().trim_start_matches("clippy::").to_string())
            .filter(|entry| !entry.is_empty())
            .collect();
        assert!(
            !allowed
                .iter()
                .any(|entry| entry == "pedantic" || entry == "cargo"),
            "aucun lint des groupes `pedantic` ou `cargo` dans l'exemption `cfg(test)`"
        );
        let mut strict_sorted = strict;
        strict_sorted.sort();
        allowed.sort();
        assert_eq!(
            allowed, strict_sorted,
            "l'exemption `cfg(test)` doit contenir exactement les treize lints de la famille stricte"
        );
    }

    /// Scénario verrouillé : « commentaire de @query aligne la réalité » (`./lib.sdd`, arbitré
    /// le 2026-09-29, à l'unisson du `Must` de `./query.sdd`). Le `///` de
    /// `pub mod query` présente la pagination comme partagée par REST et MCP (MCP via
    /// `rest::core::list`) — jamais l'énumération « REST/GraphQL/MCP » ni le futur « plus tard ».
    #[test]
    fn query_doc_matches_reality() {
        let lib = crate_source();
        let decl_at = lib
            .find("pub mod query;")
            .expect("`pub mod query` est déclaré à la racine");
        let doc: String = lib[..decl_at]
            .lines()
            .rev()
            .take_while(|line| line.trim_start().starts_with("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            doc.contains("REST et MCP") && doc.contains("rest::core::list"),
            "le commentaire de @query doit le présenter comme la pagination partagée par REST et MCP (MCP via `rest::core::list`) : `{doc}`"
        );
        assert!(
            !doc.contains("REST/GraphQL/MCP") && !doc.contains("plus tard"),
            "le commentaire de @query ne doit plus présenter GraphQL comme consommant @query ni promettre un « plus tard » : `{doc}`"
        );
    }

    /// Scénario verrouillé : « documentation de `HookError` » (`./lib.sdd`). Le bloc `//!`
    /// présente `HookError` comme l'erreur applicative de l'application consommatrice, exclue des
    /// codes `MRD-<DOMAINE>-NNN` que la crate réserve à ses erreurs internes.
    #[test]
    fn hook_error_doc() {
        let doc = crate_doc_block(crate_source());
        assert!(
            doc.contains("HookError"),
            "le bloc `//!` doit nommer `HookError` (`Must` de `./lib.sdd`)"
        );
        assert!(
            doc.contains("applicative"),
            "`HookError` doit être présentée comme l'erreur applicative de l'application consommatrice"
        );
        assert!(
            doc.contains("MRD"),
            "la documentation racine doit situer l'exclusion de `HookError` hors de la taxonomie `MRD-<DOMAINE>-NNN`"
        );
    }

    /// Scénario verrouillé : « cargo doc propre sur les combinaisons de features »
    /// (`./lib.sdd`). Le bloc `//!` est compilé sur toutes les combinaisons : nul lien intra-doc
    /// qu'il porte ne peut viser un module gated (`frontend`, `mcp`, `workflow`),
    /// faute de quoi `rustdoc::broken_intra_doc_links` sonne dès que la feature est amputée —
    /// `Raises` de `./lib.sdd` promet zéro tel avertissement, la correction attendue étant une
    /// forme robuste au graphe de features, pas la désactivation du lint. Seconde clause : les
    /// modules publics prévus apparaissent sur la page racine avec leur documentation — toute
    /// déclaration `pub mod` porte son `///` de rôle (`Must` de `./lib.sdd`). Les lancements
    /// effectifs de `cargo doc` sur chaque combinaison de `/tooling.sdd` comptent des
    /// `broken_intra_doc_links` au brut — étape de la batterie, tenue par le validator.
    #[test]
    fn doc_links_feature_stable() {
        const GATED: [&str; 8] = [
            "frontend",
            "mcp",
            "workflow",
            "ir",
            "migration",
            "rbac",
            "resource",
            "users",
        ];
        let doc = crate_doc_block(crate_source());
        for target in intra_doc_targets(&doc) {
            let base = target.split('#').next().unwrap_or("");
            if base.starts_with("http") {
                continue;
            }
            let head = base.split("::").next().unwrap_or(base);
            assert!(
                !GATED.contains(&head),
                "lien intra-doc du bloc `//!` vers un module gated : `{target}` casse sous toute combinaison sans cette feature"
            );
        }
        let lines: Vec<&str> = crate_source().lines().collect();
        for (index, line) in lines.iter().enumerate() {
            let trimmed = line.trim_start();
            if !trimmed.starts_with("pub mod ") {
                continue;
            }
            let mut previous = index;
            while previous > 0 && lines[previous - 1].trim_start().starts_with("#[") {
                previous -= 1;
            }
            assert!(
                previous > 0 && lines[previous - 1].trim_start().starts_with("///"),
                "`{trimmed}` doit être documenté par un commentaire `///` de rôle (`Must` de `./lib.sdd`)"
            );
        }
    }

    /// Scénario verrouillé : « surface complète en toutes features » (`./lib.sdd`). Sous
    /// `--all-features` — seule combinaison de la batterie `/tooling.sdd` où tous les modules
    /// gatés compilent ensemble — les douze chemins `miryad_core::…` du `Then` compilent : huit
    /// modules toujours compilés par témoins de types, `workflow` par ses quatre items promis,
    /// `frontend` et `mcp` par l'item de leur routeur sous bornes, jamais appelé ; `dashboards`,
    /// `events` et `triggers` s'y ajoutent depuis l'amendement 2026-11-24 par des témoins de
    /// leurs modules gates, `notifications` et `feeds` depuis l'amendement 2026-11-27, et
    /// `embedding` depuis l'amendement 2026-11-29.
    #[cfg(all(feature = "static-frontend", feature = "mcp", feature = "workflow"))]
    #[test]
    fn all_features_surface() {
        fn witness(
            _: Option<crate::auth::MiryadAuthState>,
            _: Option<crate::ir::IrRegistry>,
            _: Option<crate::migration::Migrator>,
            _: Option<crate::query::Pagination>,
        ) {
        }
        fn witness_always(
            _: Option<crate::rbac::ListAccess>,
            _: Option<crate::resource::AccessPolicy>,
            _: Option<crate::rest::error::RestError>,
            _: Option<crate::users::User>,
        ) {
        }
        fn witness_workflow(
            _: Option<crate::workflow::DagInterpreter>,
            _: Option<crate::workflow::StepDispatcher>,
            _: Option<Box<dyn crate::workflow::MiryadWorkflowStep>>,
            _: Option<crate::workflow::StepRegistry>,
        ) {
        }
        fn _gated_routers<S: Clone + Send + Sync + 'static>()
        where
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            let frontend = crate::frontend::static_frontend_router::<S>("spa");
            std::mem::drop(frontend);
            std::hint::black_box(crate::mcp::mcp_router::<S>);
        }
        // Amendement 2026-11-24 (`dashboards`) : sous `--all-features`, le module gated
        // `dashboards` fait partie de la surface complète — témoins de types, jamais instanciés.
        #[cfg(feature = "dashboards")]
        fn witness_dashboards(
            _: Option<crate::dashboards::DashboardsError>,
            _: Option<crate::dashboards::WidgetRegistry>,
        ) {
        }
        // Amendement 2026-11-24 (`events`, `triggers`) : même contrat pour les deux modules
        // gated de plus — témoins de types, jamais instanciés.
        #[cfg(feature = "events")]
        fn witness_events(_: Option<crate::events::EventsError>, _: Option<crate::events::NewEvent>) {}
        #[cfg(feature = "triggers")]
        fn witness_triggers(
            _: Option<crate::triggers::TriggersError>,
            _: Option<crate::triggers::InternalBinding>,
        ) {
        }
        // Amendement 2026-11-27 (`notifications`) : même contrat pour le module gated de
        // plus — témoins de types, jamais instanciés.
        #[cfg(feature = "notifications")]
        fn witness_notifications(
            _: Option<crate::notifications::NotificationsError>,
            _: Option<crate::notifications::NotificationsConsumer>,
        ) {
        }
        // Amendement 2026-11-27 (`feeds`) : même contrat pour le module gated de plus —
        // témoins de types, jamais instanciés.
        #[cfg(feature = "feeds")]
        fn witness_feeds(_: Option<crate::feeds::FeedsError>, _: Option<crate::feeds::FeedsService>) {}
        // Amendement 2026-11-29 (`embedding`) : même contrat pour le module gated de plus —
        // témoins de types, jamais instanciés.
        #[cfg(feature = "embedding")]
        fn witness_embedding(
            _: Option<crate::embedding::EmbeddingError>,
            _: Option<crate::embedding::EmbeddingService>,
        ) {
        }
        witness(None, None, None, None);
        witness_always(None, None, None, None);
        witness_workflow(None, None, None, None);
        #[cfg(feature = "dashboards")]
        witness_dashboards(None, None);
        #[cfg(feature = "events")]
        witness_events(None, None);
        #[cfg(feature = "triggers")]
        witness_triggers(None, None);
        #[cfg(feature = "notifications")]
        witness_notifications(None, None);
        #[cfg(feature = "feeds")]
        witness_feeds(None, None);
        #[cfg(feature = "embedding")]
        witness_embedding(None, None);
    }

    /// Scénario verrouillé : « l'exécutable miryad reste hors de l'exemption racine »
    /// (`./lib.sdd`). L'exemption de la famille stricte est un `#![cfg_attr(test, allow(…))]` de
    /// la racine de bibliothèque ; la cible binaire `miryad` (`./bin/miryad.rs`) est une crate
    /// distincte qui ne l'hérite jamais. Verrous : l'exemption reste conditionnée à `test` (jamais
    /// un `#![allow]` nu, `Must not` de `./lib.sdd`), le source de l'exécutable ne porte aucune
    /// exemption propre, et aucun site de la famille stricte n'y apparaît — `cargo clippy
    /// --all-targets` de la batterie `/tooling.sdd` garde ainsi tout son sens sur la cible binaire
    /// (un `unwrap()` ajouté sous l'exemption hypothétique serait rattrapé ici comme par le
    /// `deny`).
    #[test]
    fn bin_target_unaffected() {
        let lines: Vec<&str> = crate_source().lines().collect();
        let test_conditioned_exemption = lines.windows(3).any(|window| {
            window[0].trim_start().starts_with("#![cfg_attr(")
                && window[1].trim() == "test,"
                && window[2].trim().starts_with("allow(")
        });
        assert!(
            test_conditioned_exemption,
            "l'exemption racine doit être un `#![cfg_attr(test, allow(…))]` conditionné à `test`"
        );
        let has_unconditional_allow = crate_source()
            .lines()
            .any(|line| line.trim_start().starts_with("#![allow("));
        assert!(
            !has_unconditional_allow,
            "aucun `#![allow]` inconditionnel à la racine : il neutraliserait le harnais (`Must not` de `./lib.sdd`)"
        );
        let bin = include_str!("bin/miryad.rs");
        assert!(
            !bin.contains("cfg_attr(test") && !bin.contains("allow(clippy::"),
            "l'exécutable ne doit porter aucune exemption de la famille stricte"
        );
        for marker in [
            ".unwrap()",
            ".expect(",
            "panic!(",
            "unreachable!(",
            "todo!(",
            "unimplemented!(",
            "dbg!",
        ] {
            assert!(
                !bin.contains(marker),
                "l'exécutable reste soumis aux `deny` de la famille stricte : site `{marker}`"
            );
        }
    }
}
