//! Moteur de workflow à DAG (feature `workflow`) : des workflows persistés en base, édités par
//! l'admin via le CRUD générique de `WorkflowDefinition` comme toute autre entité, et exécutés
//! par un cluster Restate self-hosté — un par cluster Kubernetes, jamais géré par cette crate.
//!
//! `workflow` ne monte **aucune** route sur le `axum::Router` de l'app : ses services parlent le
//! protocole `restate-sdk`, servis par un `HttpServer`/`Endpoint` que l'app construit et lie
//! elle-même dans son propre `main()`. Schéma de déploiement (StatefulSet Restate, vynil box)
//! dans `dsd/miryad-core/workflow.md`.
//!
//! Les kinds natifs à dépendance externe ne sont **pas** enregistrés par le moteur : l'application les
//! enregistre elle-même dans son `StepRegistry`, comme `RhaiStep` — `register(SystemOneStep::new(client))`
//! sous `workflow` + `systemone`, `register(MatrixSendStep::new(client))` et
//! `register(MatrixEditStep::new(client))` sous `workflow` + `matrix`,
//! `register(SubagentStep::new(deps))` sous `workflow` + `lymaille` (./subagent_step.sdd).

pub mod client;
pub mod definition;
pub mod dispatcher;
pub mod durable;
pub mod error;
pub mod interpreter;
#[cfg(all(feature = "workflow", feature = "matrix"))]
pub mod matrix_step;
pub mod periodic;
pub mod predicate;
pub mod rhai_step;
pub mod step;
#[cfg(all(feature = "workflow", feature = "lymaille"))]
pub mod subagent_step;
pub mod subworkflow;
#[cfg(all(feature = "workflow", feature = "systemone"))]
pub mod systemone_step;
mod template;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules, comme les déclarations
// ci-dessus) ; à l'intérieur des accolades, rustfmt (style edition 2024) impose son tri des noms —
// pure cosmetique sur la liste du `Must` de ./mod.sdd. `validate_dag` (et tout autre item
// `pub(crate)` d'un enfant) reste volontairement hors de cette liste (`Must not` de ./mod.sdd) :
// jamais atteint depuis l'extérieur de la crate.
pub use client::{
    InvocationFilter, InvocationStatus, JournalEntry, KeyedRun, RunHandle, WorkflowConfig, cancel_invocation,
    invocation_journal, invocation_statuses, list_invocations, register_deployment, reject_awakeable,
    resolve_awakeable, trigger_run, trigger_run_keyed_with_context, trigger_run_named,
    trigger_run_named_with_context, trigger_run_with_context,
};
pub use definition::{
    ActiveModel as WorkflowDefinitionActiveModel, Column as WorkflowDefinitionColumn, DagSteps,
    Entity as WorkflowDefinition, Model as WorkflowDefinitionModel, OnFailure, StepDefinition,
    WorkflowPolicy, configure_policy,
};
pub use dispatcher::{StepDispatcher, recommended_options};
pub use durable::{MiryadDurableStep, StepContext};
pub use error::WorkflowError;
pub use interpreter::DagInterpreter;
#[cfg(all(feature = "workflow", feature = "matrix"))]
pub use matrix_step::{MatrixEditStep, MatrixSendStep};
pub use periodic::{Periodic, PeriodicJob, PeriodicJobs, start_periodic};
pub use predicate::{Op, Predicate};
pub use rhai_step::RhaiStep;
pub use step::{MiryadWorkflowStep, RunInfo, StepError, StepRegistry};
#[cfg(all(feature = "workflow", feature = "lymaille"))]
pub use subagent_step::{SubagentDeps, SubagentStep};
pub use subworkflow::SubWorkflowStep;
#[cfg(all(feature = "workflow", feature = "systemone"))]
pub use systemone_step::SystemOneStep;

#[cfg(test)]
mod tests {
    /// Scénario verrouillé : « chemins plats résolvent sans connaître la structure interne du
    /// module » (`./mod.sdd`). Compilation seule — aucun comportement au-delà de la résolution.
    ///
    /// Forme tranchée à l'implémentation : le nom propre de la crate (`miryad_core::workflow::…`,
    /// celui du scénario) ne résout pas dans la cible unitaire d'une lib — `E0433`, cargo ne passe
    /// pas le self-`--extern` à la cible `--test`. La convention des tests inline de la crate est
    /// `crate::`/`super::` ; elle vérifie la résolution des neuf mêmes chemins plats, étendus depuis
    /// #26 aux quatre chemins neufs (`MiryadDurableStep`, `StepContext`, `SubWorkflowStep`,
    /// `RunInfo`). La résolution depuis l'extérieur par un consommateur est exercée par les crates
    /// de `tests/` (`use miryad_core::workflow::…`). Aucun des treize chemins ci-dessous ne nomme
    /// `client`, `dispatcher`, `durable`, `interpreter`, `step`, `rhai_step`, `error`, `definition`
    /// ni `subworkflow`.
    #[test]
    fn chemins_plats_resolvent_sans_structure_interne() {
        // Trois témoins locaux de quatre paramètres : chaque type est référencé en position de
        // type, rien n'est instancié, appelé ni lié (les liaisons `_…` sous harnais pedantic sont
        // proscrites — `no_effect_underscore_binding`, `type_complexity`).
        fn witness_execution(
            _: Option<crate::workflow::DagInterpreter>,
            _: Option<crate::workflow::StepDispatcher>,
            _: Option<Box<dyn crate::workflow::MiryadWorkflowStep>>,
            _: Option<crate::workflow::StepRegistry>,
        ) {
        }
        fn witness_definition(
            _: Option<crate::workflow::WorkflowConfig>,
            _: Option<crate::workflow::RhaiStep>,
            _: Option<crate::workflow::WorkflowError>,
            _: Option<crate::workflow::WorkflowDefinition>,
        ) {
        }
        fn witness_lot_26(
            _: Option<Box<dyn crate::workflow::MiryadDurableStep>>,
            _: Option<crate::workflow::StepContext<'_>>,
            _: Option<crate::workflow::SubWorkflowStep>,
            _: Option<crate::workflow::RunInfo>,
        ) {
        }
        // Issue #80 (amendement du 2026-11-13 de ./mod.sdd) : les trois types du client
        // d'administration en position de type, les quatre fonctions en position de valeur —
        // sans jamais nommer `client`.
        fn witness_admin(
            _: Option<crate::workflow::InvocationStatus>,
            _: Option<crate::workflow::InvocationFilter>,
            _: Option<crate::workflow::JournalEntry>,
        ) {
        }
        // Issue #84 (amendement du 2026-11-18 de ./mod.sdd) : les deux chemins du prédicat
        // `when` en position de type, sans jamais nommer `predicate`.
        fn witness_predicate(_: Option<crate::workflow::Predicate>, _: Option<crate::workflow::Op>) {}
        // Amendement 2026-11-24 (`periodic`, DSD `triggers#DEC-1`) : les trois types de l'objet
        // périodique en position de type — sans jamais nommer `periodic`.
        fn witness_periodic(
            _: Option<crate::workflow::Periodic>,
            _: Option<Box<dyn crate::workflow::PeriodicJob>>,
            _: Option<crate::workflow::PeriodicJobs>,
        ) {
        }
        // Amendement 2026-12-05 (`on_failure`, issue #26, DSD `workflow` `FR-22`) : l'énumération
        // de la politique d'échec en position de type — sans jamais nommer `definition`.
        fn witness_on_failure(_: Option<crate::workflow::OnFailure>) {}
        // Amendement #145 : `KeyedRun` en position de type — sans jamais nommer `client`.
        fn witness_keyed_run(_: Option<crate::workflow::KeyedRun>) {}
        witness_execution(None, None, None, None);
        witness_definition(None, None, None, None);
        witness_lot_26(None, None, None, None);
        witness_admin(None, None, None);
        witness_predicate(None, None);
        witness_periodic(None, None, None);
        witness_on_failure(None);
        witness_keyed_run(None);
        // Neuvième chemin : `configure_policy`, référencé en valeur sans être appelé — sa sémantique
        // `OnceLock` est prouvée par `tests/workflow_policy.rs`, hors de ce scénario.
        std::hint::black_box(crate::workflow::configure_policy);
        std::hint::black_box(crate::workflow::invocation_statuses);
        std::hint::black_box(crate::workflow::list_invocations);
        std::hint::black_box(crate::workflow::cancel_invocation);
        std::hint::black_box(crate::workflow::invocation_journal);
        // Issue #26 (awakeable) : les deux fonctions de résolution, en dernier dans la liste plate.
        std::hint::black_box(crate::workflow::resolve_awakeable);
        std::hint::black_box(crate::workflow::reject_awakeable);
        // Amendement 2026-11-24 (`periodic`) : la fonction de planification en position de
        // valeur, sans appel (mêmes motifs que `configure_policy` ci-dessus).
        std::hint::black_box(crate::workflow::start_periodic);
        // Amendement 2026-11-27 (`events#FR-8`, case C2-10) : `trigger_run_named` en position de
        // valeur, sans appel (mêmes motifs que ci-dessus) — sans jamais nommer `client`.
        std::hint::black_box(crate::workflow::trigger_run_named);
        // Amendement #145 : `trigger_run_keyed_with_context` en position de valeur, sans appel
        // (mêmes motifs que ci-dessus) — sans jamais nommer `client`.
        std::hint::black_box(crate::workflow::trigger_run_keyed_with_context);
    }

    /// Scenario « les steps croisés n'existent que sous leur croisement de features » : ces deux tests
    /// n'existent que sous leur `cfg` — leur compilation est la preuve ; sous `workflow` seul, aucun
    /// des deux chemins ne résout (`E0432`).
    #[cfg(all(feature = "workflow", feature = "systemone"))]
    #[test]
    fn systemone_step_est_importable_sous_son_croisement() {
        fn witness(_: Option<crate::workflow::SystemOneStep>) {}
        witness(None);
    }

    #[cfg(all(feature = "workflow", feature = "matrix"))]
    #[test]
    fn matrix_send_step_est_importable_sous_son_croisement() {
        fn witness(_: Option<crate::workflow::MatrixSendStep>) {}
        witness(None);
    }

    /// Issue #87 (amendement du 2026-11-16 de ./mod.sdd, matrix#FR-11) : `MatrixEditStep` est
    /// ré-exporté à plat à côté de `MatrixSendStep`, sous le même croisement.
    #[cfg(all(feature = "workflow", feature = "matrix"))]
    #[test]
    fn matrix_edit_step_est_importable_sous_son_croisement() {
        fn witness(_: Option<crate::workflow::MatrixEditStep>) {}
        witness(None);
    }

    #[cfg(all(feature = "workflow", feature = "lymaille"))]
    #[test]
    fn subagent_step_est_importable_sous_son_croisement() {
        fn witness(_: Option<(crate::workflow::SubagentStep, crate::workflow::SubagentDeps)>) {}
        witness(None);
    }
}
