//! Déclencheurs de workflow (feature `triggers`, implique `events`, donc `workflow` et `db`) —
//! agrégation contractuelle portée par `./mod.sdd` : déclarations, gating et ré-exports plats ;
//! tout le comportement est chez les enfants (`./error.sdd` `./model.sdd` `./entity.sdd`
//! `./migration.sdd` `./config.sdd` `./consumer.sdd` `./firing.sdd` `./schedule.sdd`).
//!
//! Le module n'implémente **aucune** horloge : l'horloge est l'objet Restate périodique de
//! `/src/workflow/periodic.rs` (le réveil des liaisons horaires, `./schedule.rs`) et le journal
//! d'événements de `../events/` est le déclencheur des liaisons `event` (`./consumer.rs`). La
//! ressource `workflow_triggers` (`./entity.rs`) se monte par le CRUD générique de la crate —
//! ce fichier ne déclare aucune route. DSD `miryad-core/triggers`.

pub mod config;
pub mod consumer;
pub mod entity;
pub mod error;
pub mod firing;
pub mod launcher;
pub(crate) mod migration;
pub mod model;
pub mod schedule;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules, comme les
// déclarations ci-dessus), exactement la liste de l'`Exposes` de ./mod.sdd. À l'intérieur des
// accolades, rustfmt impose son tri des noms — pure cosmetique.
pub use config::{InternalBinding, TriggersConfig, configure};
pub use consumer::TriggersConsumer;
pub use error::{TriggersError, TriggersFailure};
pub use launcher::{LaunchError, LaunchOutcome, LaunchRequest, LaunchTrigger, RunLauncher};
// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-24).
pub(crate) use migration::migrations;
pub use model::{
    MAX_INTERVAL_SECS, MIN_INTERVAL_SECS, event_run_key, event_vars, internal_run_key, schedule_run_key,
    schedule_vars, slot_of, validate_name, validate_source,
};
pub use schedule::{TriggersJob, start_triggers, sync_chains};

#[cfg(test)]
mod tests {
    /// Scenario « la surface plate existe sous triggers » (`./mod.sdd`) : chaque ré-export plat
    /// de la spec est nommé, en position de type ou de valeur — compilation seule, rien n'est
    /// appelé ni instancié. Le module entier est gated par `/src/lib.rs` sous
    /// `#[cfg(feature = "triggers")]` ; le témoin n'existe que sous cette feature.
    #[test]
    fn surface_plate_resout_sans_structure_interne() {
        // Témoins en position de type : chaque type nommé en paramètre `Option`, jamais
        // instancié (les liaisons `_…` sont proscrites sous harnais pedantic —
        // `no_effect_underscore_binding`). Aucun chemin nommé ne cite `config`, `consumer`,
        // `entity`, `error`, `launcher`, `migration`, `model` ni `schedule`.
        fn witness_error(
            _: Option<crate::triggers::TriggersError>,
            _: Option<crate::triggers::TriggersFailure>,
        ) {
        }
        fn witness_config(
            _: Option<crate::triggers::InternalBinding>,
            _: Option<crate::triggers::TriggersConfig>,
        ) {
        }
        fn witness_consumer(_: Option<crate::triggers::TriggersConsumer>) {}
        fn witness_job(_: Option<crate::triggers::TriggersJob>) {}
        // Amendement #145 (`./launcher.sdd`) : les cinq ré-exports plats du lanceur optionnel,
        // en position de type — `RunLauncher` derrière `Box<dyn …>` comme le témoin de
        // `EventConsumer` ci-dessous.
        fn witness_launcher(
            _: Option<Box<dyn crate::triggers::RunLauncher>>,
            _: Option<crate::triggers::LaunchRequest<'_>>,
            _: Option<crate::triggers::LaunchTrigger<'_>>,
            _: Option<crate::triggers::LaunchOutcome>,
            _: Option<crate::triggers::LaunchError>,
        ) {
        }
        witness_error(None, None);
        witness_config(None, None);
        witness_consumer(None);
        witness_job(None);
        witness_launcher(None, None, None, None, None);
        // Constantes et fonctions référencées en valeur sans être appelées (les constantes ne
        // portent qu'une valeur — la position de type est impossible) ; leur sémantique est
        // prouvée dans les tests inline de leurs fichiers.
        std::hint::black_box(crate::triggers::MIN_INTERVAL_SECS);
        std::hint::black_box(crate::triggers::MAX_INTERVAL_SECS);
        std::hint::black_box(crate::triggers::validate_name);
        std::hint::black_box(crate::triggers::validate_source);
        std::hint::black_box(crate::triggers::slot_of);
        std::hint::black_box(crate::triggers::schedule_run_key);
        std::hint::black_box(crate::triggers::event_run_key);
        std::hint::black_box(crate::triggers::internal_run_key);
        std::hint::black_box(crate::triggers::event_vars);
        std::hint::black_box(crate::triggers::schedule_vars);
        std::hint::black_box(crate::triggers::configure);
        std::hint::black_box(crate::triggers::sync_chains);
        std::hint::black_box(crate::triggers::start_triggers);
    }

    /// Scenario « triggers implique events » (`./mod.sdd`) : sous la combinaison `triggers`, la
    /// feature `events` est active (Chaîne `triggers = ["events"]`, `/tooling.sdd`) et un chemin
    /// `events::EventConsumer` résout — compilation seule.
    #[test]
    fn triggers_implique_events() {
        fn witness_consumateur_journal(_: Option<Box<dyn crate::events::EventConsumer>>) {}
        witness_consumateur_journal(None);
        std::hint::black_box(crate::events::emit::<sea_orm::DatabaseConnection>);
    }
}
