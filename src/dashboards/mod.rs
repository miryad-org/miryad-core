//! Backend de tableaux de bord (feature `dashboards`) — registre de widgets, définitions
//! déclaratives, résolution et export TypeScript. Backend seul : aucun rendu. Les routes
//! optionnelles de résolution et d'exécution (`routes`) sont montées par l'hôte (DSD
//! `miryad-core/dashboards#DEC-4`, amende `DEC-7`).
//!
//! Déclarations de modules en ordre alphabétique ; ré-exports plats en ordre alphabétique du module
//! d'origine, selon `./mod.sdd`.

pub(crate) mod builtin;
pub mod config;
pub mod entity;
pub mod error;
pub mod export;
pub(crate) mod migration;
pub mod model;
pub mod output;
/// Les tableaux suivent la suppression de leur propriétaire
/// (`./owner_migration.sdd`, issue #121).
pub(crate) mod owner_migration;
pub mod registry;
pub mod resolve;
pub mod routes;
#[cfg(feature = "lymaille")]
pub mod scripted;
pub mod validate;

pub use config::{DashboardBounds, DashboardDefaults, DashboardWriteCheck, DashboardsConfig, configure};
pub use error::{DashboardsError, DashboardsFailure};
pub use export::export_typescript;
// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` (amendement 2026-11-24 de
// `/src/migration/mod.sdd`, clos : l'assemblage appelle `crate::dashboards::migrations()` hors
// `cfg(test)`).
pub(crate) use migration::migrations;
pub use model::{
    DASHBOARD_GRID_COLUMNS, DashboardBody, DashboardDef, DashboardView, Kind, Layout, Origin, Resolved,
    Widget, WidgetOutput,
};
pub use output::validate_output;
pub(crate) use owner_migration::owner_migrations;
pub use registry::{
    ContextCheck, GENERIC_TYPES, RegisteredType, TimeseriesLimits, TypeCheck, WidgetRegistry, WidgetTypeDef,
};
pub use resolve::{delete_by_screen, reset, resolve};
pub use routes::{DashboardRouteHost, RouteRefusal, dashboard_routes};
// ./mod.sdd `Must` (amendement 2026-12-26, #156) : la route d'exécution et ses types ne
// sortent que sous le croisement `dashboards,lymaille`.
#[cfg(feature = "lymaille")]
pub use routes::{RunError, RunRequest, RunResponse, dashboard_widget_routes};
pub use validate::{validate_definition, validate_ephemeral, validate_screen};

#[cfg(test)]
mod tests {
    /// Scenario « la surface plate existe sous dashboards » (`./mod.sdd`) : chaque ré-export plat de
    /// la spec est nommé, en position de type ou de valeur — compilation seule, rien n'est appelé.
    /// Le module entier est gated par `/src/lib.rs` sous `#[cfg(feature = "dashboards")]` ; le
    /// témoin n'existe donc que sous cette feature. Sous `dashboards` seule, `scripted` ne résout
    /// pas : la preuve en est négative, aucun témoin ne le nomme hors de son croisement.
    #[test]
    fn surface_plate_resout_sans_structure_interne() {
        // Témoins en position de type : chaque type nommé en paramètre `Option`, jamais instancié
        // (les liaisons `_…` sont proscrites sous harnais pedantic — `no_effect_underscore_binding`).
        fn witness_error(
            _: Option<crate::dashboards::DashboardsError>,
            _: Option<crate::dashboards::DashboardsFailure>,
        ) {
        }
        fn witness_model_body(
            _: Option<crate::dashboards::Layout>,
            _: Option<crate::dashboards::Widget>,
            _: Option<crate::dashboards::DashboardBody>,
            _: Option<crate::dashboards::DashboardDef>,
        ) {
        }
        fn witness_model_view(
            _: Option<crate::dashboards::DashboardView>,
            _: Option<crate::dashboards::Kind>,
            _: Option<crate::dashboards::Origin>,
            _: Option<crate::dashboards::Resolved>,
            _: Option<crate::dashboards::WidgetOutput>,
        ) {
        }
        fn witness_config(
            _: Option<crate::dashboards::DashboardBounds>,
            _: Option<crate::dashboards::DashboardsConfig>,
            _: Option<&dyn crate::dashboards::DashboardDefaults>,
            _: Option<&dyn crate::dashboards::DashboardWriteCheck>,
        ) {
        }
        fn witness_registry(
            _: Option<crate::dashboards::WidgetRegistry>,
            _: Option<crate::dashboards::WidgetTypeDef>,
            _: Option<crate::dashboards::RegisteredType>,
            _: Option<crate::dashboards::TypeCheck>,
            _: Option<crate::dashboards::ContextCheck>,
            _: Option<crate::dashboards::TimeseriesLimits>,
        ) {
        }
        fn witness_routes(
            _: Option<&dyn crate::dashboards::DashboardRouteHost>,
            _: Option<crate::dashboards::RouteRefusal>,
        ) {
        }
        // Les trois fonctions de résolution sont génériques sur la connexion : instanciées sur
        // `sea_orm::DatabaseConnection` (type, jamais de connexion ouverte), jamais appelées.
        fn witness_resolve<C: sea_orm::ConnectionTrait>() {
            std::hint::black_box(crate::dashboards::resolve::<C>);
            std::hint::black_box(crate::dashboards::reset::<C>);
            std::hint::black_box(crate::dashboards::delete_by_screen::<C>);
        }
        witness_error(None, None);
        witness_model_body(None, None, None, None);
        witness_model_view(None, None, None, None, None);
        witness_config(None, None, None, None);
        witness_registry(None, None, None, None, None, None);
        witness_routes(None, None);
        witness_resolve::<sea_orm::DatabaseConnection>();
        // Constantes et fonctions en position de valeur, référencées sans être appelées.
        std::hint::black_box(crate::dashboards::DASHBOARD_GRID_COLUMNS);
        std::hint::black_box(crate::dashboards::GENERIC_TYPES);
        std::hint::black_box(crate::dashboards::configure);
        std::hint::black_box(crate::dashboards::validate_definition);
        std::hint::black_box(crate::dashboards::validate_ephemeral);
        std::hint::black_box(crate::dashboards::validate_screen);
        std::hint::black_box(crate::dashboards::validate_output);
        std::hint::black_box(crate::dashboards::export_typescript);
        // Les routes optionnelles de résolution (`./routes.sdd`, issue #156) : le routeur est
        // générique sur l'état, instancié sur `MiryadAuthState` (type, jamais monté).
        std::hint::black_box(crate::dashboards::dashboard_routes::<crate::auth::MiryadAuthState>);
        // Le ré-export `pub(crate)` consommé par `/src/migration/mod.rs`.
        std::hint::black_box(crate::dashboards::migrations);
    }

    /// Scenario « le service scripté existe sous son croisement » (`./mod.sdd`) : ce test n'existe
    /// que sous `dashboards,lymaille` ; sous `dashboards` seul, `scripted` ne résout pas.
    #[cfg(feature = "lymaille")]
    #[test]
    fn service_scripte_resout_sous_le_croisement() {
        fn witness(_: Option<crate::dashboards::scripted::WidgetService>) {}
        witness(None);
    }

    /// Amendement 2026-12-26 (#156, `./mod.sdd`) : la route d'exécution et ses types
    /// (`RunRequest`, `RunResponse`, `RunError`) existent sous le croisement — compilation
    /// seule, rien n'est instancié ni appelé.
    #[cfg(feature = "lymaille")]
    #[test]
    fn routes_execution_resoutent_sous_le_croisement() {
        fn witness(
            _: Option<crate::dashboards::RunRequest>,
            _: Option<crate::dashboards::RunResponse>,
            _: Option<crate::dashboards::RunError>,
        ) {
        }
        witness(None, None, None);
        // La route est générique sur l'état, instanciée sur `MiryadAuthState` (type, jamais
        // montée), comme `dashboard_routes` ci-dessus.
        std::hint::black_box(crate::dashboards::dashboard_widget_routes::<crate::auth::MiryadAuthState>);
    }
}
