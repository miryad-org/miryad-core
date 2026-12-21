//! Crate d'intégration rattachée à `src/workflow/mod.sdd` : le `Scenario` « chemins plats
//! résolvent sans connaître la structure interne du module », depuis l'extérieur de la crate
//! (`miryad_core::workflow::…`, chemin d'un vrai consommateur — le test unitaire de `mod.rs` n'a
//! que `crate::`, `E0433` sur le nom propre de la crate en cible `--test` d'une lib).
//! Compilation seule : aucun des chemins exercés ne nomme `client`, `dispatcher`, `durable`,
//! `interpreter`, `step`, `rhai_step`, `error`, `definition` ni `subworkflow`.
//!
//! Depuis l'issue #80 (amendement du 2026-11-13 de ./mod.sdd), le test exerce en plus les trois
//! types du client d'administration (`InvocationStatus`, `InvocationFilter`, `JournalEntry`) en
//! position de type et ses quatre fonctions (`invocation_statuses`, `list_invocations`,
//! `cancel_invocation`, `invocation_journal`) en position de valeur — toujours sans jamais nommer
//! `client`.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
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
#![cfg(feature = "workflow")]

/// Scenario « chemins plats résolvent sans connaître la structure interne du module » : les neuf
/// chemins du `Scenario` étendus aux quatre chemins plats du lot #26 (`MiryadDurableStep`,
/// `StepContext`, `SubWorkflowStep`, `RunInfo`) — treize chemins au total, douze référencés en
/// position de type (rien n'est instancié ni appelé) et `configure_policy` en position de valeur.
#[test]
fn chemins_plats_resolvent_depuis_l_exterieur() {
    fn witness_execution(
        _: Option<miryad_core::workflow::DagInterpreter>,
        _: Option<miryad_core::workflow::StepDispatcher>,
        _: Option<Box<dyn miryad_core::workflow::MiryadWorkflowStep>>,
        _: Option<miryad_core::workflow::StepRegistry>,
    ) {
    }
    fn witness_definition(
        _: Option<miryad_core::workflow::WorkflowConfig>,
        _: Option<miryad_core::workflow::RhaiStep>,
        _: Option<miryad_core::workflow::WorkflowError>,
        _: Option<miryad_core::workflow::WorkflowDefinition>,
    ) {
    }
    fn witness_lot_26(
        _: Option<Box<dyn miryad_core::workflow::MiryadDurableStep>>,
        _: Option<miryad_core::workflow::StepContext<'_>>,
        _: Option<miryad_core::workflow::SubWorkflowStep>,
        _: Option<miryad_core::workflow::RunInfo>,
    ) {
    }
    // Issue #80 (amendement du 2026-11-13 de ./mod.sdd) : les types du client d'administration en
    // position de type, sans instanciation.
    fn witness_admin(
        _: Option<miryad_core::workflow::InvocationStatus>,
        _: Option<miryad_core::workflow::InvocationFilter>,
        _: Option<miryad_core::workflow::JournalEntry>,
    ) {
    }
    // Issue #84 (amendement du 2026-11-18 de ./mod.sdd) : les deux chemins du prédicat `when`
    // en position de type, sans jamais nommer `predicate`.
    fn witness_predicate(_: Option<miryad_core::workflow::Predicate>, _: Option<miryad_core::workflow::Op>) {}
    // Amendement 2026-11-24 (`periodic`, DSD `triggers#DEC-1`) : les trois types de l'objet
    // périodique en position de type, `start_periodic` en position de valeur — sans jamais
    // nommer `periodic`.
    fn witness_periodic(
        _: Option<miryad_core::workflow::Periodic>,
        _: Option<Box<dyn miryad_core::workflow::PeriodicJob>>,
        _: Option<miryad_core::workflow::PeriodicJobs>,
    ) {
    }
    // Amendement 2026-12-05 (`on_failure`, issue #26, DSD `workflow` `FR-22`) : l'énumération de
    // la politique d'échec en position de type — sans jamais nommer `definition`.
    fn witness_on_failure(_: Option<miryad_core::workflow::OnFailure>) {}
    // Amendement #145 : `KeyedRun` en position de type — sans jamais nommer `client`.
    fn witness_keyed_run(_: Option<miryad_core::workflow::KeyedRun>) {}
    witness_execution(None, None, None, None);
    witness_definition(None, None, None, None);
    witness_lot_26(None, None, None, None);
    witness_admin(None, None, None);
    witness_predicate(None, None);
    witness_periodic(None, None, None);
    witness_on_failure(None);
    std::hint::black_box(miryad_core::workflow::configure_policy);
    // Les quatre fonctions d'administration en position de valeur, sans appel (mêmes motifs que
    // `configure_policy` ci-dessus : la résolution du chemin plat est la seule chose prouvée).
    std::hint::black_box(miryad_core::workflow::invocation_statuses);
    std::hint::black_box(miryad_core::workflow::list_invocations);
    std::hint::black_box(miryad_core::workflow::cancel_invocation);
    std::hint::black_box(miryad_core::workflow::invocation_journal);
    // Issue #26 (awakeable, amendé 2026-11-14) : les deux fonctions de résolution par l'ingress,
    // en dernier dans la liste plate, en position de valeur sans appel (mêmes motifs que ci-dessus).
    std::hint::black_box(miryad_core::workflow::resolve_awakeable);
    std::hint::black_box(miryad_core::workflow::reject_awakeable);
    // Amendement 2026-11-24 (`periodic`) : la fonction de planification en position de valeur,
    // sans appel (mêmes motifs que `configure_policy` ci-dessus).
    std::hint::black_box(miryad_core::workflow::start_periodic);
    // Amendement 2026-11-27 (`events#FR-8`, case C2-10) : `trigger_run_named` en position de
    // valeur, sans appel (mêmes motifs que ci-dessus) — sans jamais nommer `client`.
    std::hint::black_box(miryad_core::workflow::trigger_run_named);
    // Amendement #148 : les deux fonctions publiques avec context en position de valeur, sans
    // appel (mêmes motifs que ci-dessus) — sans jamais nommer `client`.
    std::hint::black_box(miryad_core::workflow::trigger_run_with_context);
    std::hint::black_box(miryad_core::workflow::trigger_run_named_with_context);
    // Amendement #145 : `trigger_run_keyed_with_context` (position de valeur, sans appel — mêmes
    // motifs que ci-dessus) et `KeyedRun` (position de type) rejoignent la liste plate — sans
    // jamais nommer `client`.
    std::hint::black_box(miryad_core::workflow::trigger_run_keyed_with_context);
    witness_keyed_run(None);
}

/// Scenario « les steps croisés n'existent que sous leur croisement de features » : depuis l'extérieur de
/// la crate, `SystemOneStep` et `MatrixSendStep` ne résolvent que sous leur croisement (le test est lui-même
/// gated par `cfg`). Depuis #87 (amendement du 2026-11-16 de ./mod.sdd), `MatrixEditStep` est exercé sous le
/// même croisement `workflow` + `matrix`.
#[cfg(feature = "systemone")]
#[test]
fn systemone_step_resout_depuis_l_exterieur() {
    fn witness(_: Option<miryad_core::workflow::SystemOneStep>) {}
    witness(None);
}

#[cfg(feature = "matrix")]
#[test]
fn matrix_send_step_resout_depuis_l_exterieur() {
    fn witness(_: Option<miryad_core::workflow::MatrixSendStep>) {}
    witness(None);
}

#[cfg(feature = "matrix")]
#[test]
fn matrix_edit_step_resout_depuis_l_exterieur() {
    fn witness(_: Option<miryad_core::workflow::MatrixEditStep>) {}
    witness(None);
}
