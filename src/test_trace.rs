//! Pose des abonnés `tracing` de test, sans cache d'intérêt empoisonné (`./test_trace.sdd`,
//! issue #117). Code de test seulement.
//!
//! `tracing` mémorise l'intérêt d'un callsite pour tout le processus : un test qui émet une
//! trace sans abonné de capture peut faire mémoriser `never`, et la capture thread-local d'un
//! test voisin reste alors vide (issue #117). Un seul point de pose : [`set_default`] et
//! [`with_default`] posent d'abord le gardien d'intérêt, puis délèguent aux fonctions de
//! `tracing` qu'ils enveloppent. Ce fichier ne dépend que de `std` et de `tracing` (aucun
//! `crate::`) : les tests d'intégration le compilent par
//! `#[path = "../src/test_trace.rs"] mod test_trace;`.

use tracing::subscriber::{DefaultGuard, Interest};

/// Gardien d'intérêt privé : `register_callsite` rend `Interest::sometimes()` et le gardien ne
/// reçoit jamais d'événement (comportement des copies actuelles). Deux `Dispatch` sont créés
/// une seule fois par processus et jamais libérés : `tracing-core` ne fige plus l'intérêt d'un
/// callsite tant que davantage qu'un répartiteur est vivant (`has_just_one`), et tout recalcul
/// croise au moins un répartiteur non-`never` — un `never` mémorisé par une émission sans
/// abonné est reconstruit. Jamais posé comme défaut.
#[derive(Debug)]
struct InterestGuard;

impl tracing::Subscriber for InterestGuard {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, _event: &tracing::Event<'_>) {}

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}

    fn register_callsite(&self, _metadata: &tracing::Metadata<'_>) -> Interest {
        Interest::sometimes()
    }
}

/// Les `Dispatch` du gardien : créés une seule fois par processus, jamais libérés (un `static`
/// n'est jamais droppé), sans effet hors le cache d'intérêt global.
static GUARD: std::sync::OnceLock<[tracing::dispatcher::Dispatch; 2]> = std::sync::OnceLock::new();

/// Pose le gardien d'intérêt (idempotent, une seule création par processus).
fn install_interest_guard() {
    GUARD.get_or_init(|| {
        [
            tracing::dispatcher::Dispatch::new(InterestGuard),
            tracing::dispatcher::Dispatch::new(InterestGuard),
        ]
    });
}

/// Pose `subscriber` comme abonné par défaut du fil appelant, **après** le gardien d'intérêt
/// (issue #117). Délègue à [`tracing::subscriber::set_default`], mêmes bornes.
pub(crate) fn set_default<S>(subscriber: S) -> DefaultGuard
where
    S: tracing::Subscriber + Send + Sync + 'static,
{
    install_interest_guard();
    tracing::subscriber::set_default(subscriber)
}

/// Pose `subscriber` pour la durée de `f`, **après** le gardien d'intérêt (issue #117). Délègue
/// à [`tracing::subscriber::with_default`], mêmes bornes.
// Consommée par `workflow/rhai_step.rs` sous feature `workflow` seulement ; les crates
// d'intégration n'incluent le module que pour `set_default` (`./test_trace.sdd`, `Exposes` :
// les deux fonctions existent dans tous les graphes, chacune sans consommateur dans certains).
#[allow(dead_code)]
pub(crate) fn with_default<S, T>(subscriber: S, f: impl FnOnce() -> T) -> T
where
    S: tracing::Subscriber + Send + Sync + 'static,
{
    install_interest_guard();
    tracing::subscriber::with_default(subscriber, f)
}

#[cfg(test)]
mod tests {
    use super::set_default;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    /// Cible dédiée au Scenario « une trace émise hors capture ne fige pas l'intérêt du
    /// callsite » : une expansion de macro = un callsite, traversé par les deux fils du Scenario.
    const CIBLE: &str = "miryad_core_test_trace_scenario";

    /// Capture les événements de `CIBLE` (std + `tracing` seulement : `./test_trace.sdd`,
    /// `Must` — le fichier ne dépend que de `std` et de `tracing`).
    #[derive(Clone, Default)]
    struct Captureur(Arc<Mutex<Vec<String>>>);

    impl Captureur {
        fn lignes(&self) -> Vec<String> {
            self.0
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .clone()
        }
    }

    impl tracing::Subscriber for Captureur {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == CIBLE
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() != CIBLE {
                return;
            }
            let mut visiteur = Visitante::default();
            event.record(&mut visiteur);
            self.0
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .push(visiteur.0);
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    #[derive(Default)]
    struct Visitante(String);

    impl tracing::field::Visit for Visitante {
        fn record_debug(&mut self, champ: &tracing::field::Field, valeur: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            if !self.0.is_empty() {
                self.0.push(' ');
            }
            let _ = write!(&mut self.0, "{}={valeur:?}", champ.name());
        }
    }

    /// Scenario « une trace émise hors capture ne fige pas l'intérêt du callsite » : la capture
    /// est posée d'abord par [`set_default`] sur le fil du test ; un autre fil, sans abonné (le
    /// défaut thread-local n'est pas hérité : ce fil voit `NoSubscriber`), traverse le premier le
    /// callsite — c'est lui qui fige `never` quand un seul répartiteur a vécu — puis le fil du
    /// test le traverse à son tour : l'événement du fil du test est capturé. Le test devient rouge
    /// si le gardien d'intérêt est neutralisé (témoin permanent, comme
    /// `le_point_de_trace_reste_visible_apres_un_lot_sans_capture` de
    /// `lymaille::interactive::hub::tests`).
    ///
    /// Limite : le témoin ne discrimine que lancé seul, dans un processus neuf, avec un filtre
    /// exact — en suite complète, un test antérieur a déjà installé le gardien pour tout le
    /// processus (il n'est jamais libéré), et le témoin reste vert même neutralisé.
    #[test]
    fn une_trace_emise_hors_capture_ne_fige_pas_l_interet_du_callsite() {
        /// Le callsite du Scenario : une seule expansion de macro, traversée par les deux fils.
        fn emission() {
            tracing::debug!(target: CIBLE, "emission");
        }

        // Given : un abonné de capture posé par `set_default` sur le fil du test.
        let captureur = Captureur::default();
        let garde = set_default(captureur.clone());

        // When : un autre fil, sans abonné, traverse le premier le callsite…
        std::thread::spawn(emission)
            .join()
            .expect("le fil émetteur sans abonné se termine");

        // … puis le fil du test le traverse à son tour.
        emission();
        drop(garde);

        // Then : l'événement du fil du test est capturé.
        let lignes = captureur.lignes();
        assert!(
            lignes.iter().any(|ligne| ligne.contains("emission")),
            "l'événement du fil du test est capturé : {lignes:?}"
        );
    }

    /// Appels directs refusés par le test de parcours (`./test_trace.sdd`, `Must`) : tout
    /// fichier de `src/` et `tests/`, autre que `./test_trace.rs`, qui en contient un.
    const APPELS_DIRECTS: [&str; 2] = ["subscriber::set_default(", "subscriber::with_default("];

    /// Tous les fichiers `.rs` sous `dir`, récursivement.
    fn fichiers_rs(dir: &Path) -> Vec<PathBuf> {
        let mut acc = Vec::new();
        let lecture = dir
            .read_dir()
            .unwrap_or_else(|erreur| panic!("{} illisible : {erreur}", dir.display()));
        for entree in lecture {
            let chemin = entree
                .unwrap_or_else(|erreur| panic!("entrée illisible : {erreur}"))
                .path();
            if chemin.is_dir() {
                acc.extend(fichiers_rs(&chemin));
            } else if chemin.extension().is_some_and(|extension| extension == "rs") {
                acc.push(chemin);
            }
        }
        acc
    }

    /// Scenario « aucun appel direct ne subsiste » : aucun fichier de `src/` et `tests/`,
    /// autre que `./test_trace.rs`, ne contient d'appel direct `subscriber::set_default(` ou
    /// `subscriber::with_default(`. L'échec nomme chaque fichier contrevenant.
    #[test]
    fn aucun_appel_direct_ne_subsiste() {
        let racine = Path::new(env!("CARGO_MANIFEST_DIR"));
        let soi = racine.join("src").join("test_trace.rs");
        let mut contrevenants = Vec::new();
        for sous_repertoire in ["src", "tests"] {
            for chemin in fichiers_rs(&racine.join(sous_repertoire)) {
                if chemin == soi {
                    continue;
                }
                let contenu = std::fs::read_to_string(&chemin)
                    .unwrap_or_else(|erreur| panic!("{} illisible : {erreur}", chemin.display()));
                if APPELS_DIRECTS.iter().any(|appel| contenu.contains(*appel)) {
                    contrevenants.push(chemin);
                }
            }
        }
        assert!(
            contrevenants.is_empty(),
            "appels directs subsistant dans : {contrevenants:?}"
        );
    }
}
