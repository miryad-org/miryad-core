//! Crate d'intégration rattachée à `src/lymaille/reasoning.sdd` : le `Scenario` « la
//! configuration ne se pose qu'une fois » pose la cellule `OnceLock` de `./reasoning.rs` et ne
//! peut donc s'exercer que dans un processus de test dédié (même mécanisme que
//! `tests/triggers_config.rs` et `tests/workflow_policy.rs`, `Tasks` de la spec : « un processus
//! par fichier de `tests/` »). Ce binaire est ce processus : un seul `#[test]`, seul poseur de la
//! cellule de ce processus. `apply_default` étant `pub(crate)`, la preuve de la pose se limite
//! ici aux accès publics — premier `configure_reasoning` `Ok`, appels suivants
//! `Err(LymailleError::Config(…))` sans effet (le « le défaut reste 4096 » du `Scenario` est
//! garanti par la sémantique de `OnceLock::set`, qui ne remplace jamais une valeur posée).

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
#![cfg(feature = "lymaille")]

use miryad_core::lymaille::DEFAULT_REASONING_CAP_CHARS;
use miryad_core::lymaille::LymailleError;
use miryad_core::lymaille::configure_reasoning;

/// `Scenario` « la configuration ne se pose qu'une fois » (`src/lymaille/reasoning.sdd`) :
/// première pose `Ok` ; un second appel — y compris `None` — rend
/// `Err(LymailleError::Config("reasoning default already configured"))` (`MRD-LYMAILLE-008`) sans
/// changer le défaut. Le plafond documenté est rappelé sur le chemin public.
#[test]
fn la_configuration_ne_se_pose_qu_une_fois() {
    assert_eq!(
        DEFAULT_REASONING_CAP_CHARS, 262_144,
        "le plafond par défaut documenté est 256 Ki caractères"
    );
    configure_reasoning(Some(4096)).expect("la première pose du défaut réussit");
    let refuse = configure_reasoning(Some(8192))
        .expect_err("un second réglage est refusé, jamais un remplacement silencieux");
    assert!(
        matches!(
            &refuse,
            LymailleError::Config(cause) if cause == "reasoning default already configured"
        ),
        "la variante et le texte fixes du refus sont attendus : {refuse}"
    );
    let refuse_nul = configure_reasoning(None).expect_err("même `None` après pose est refusé, sans effet");
    assert!(
        matches!(&refuse_nul, LymailleError::Config(_)),
        "le refus d'un second appel est toujours `Config` : {refuse_nul}"
    );
}
