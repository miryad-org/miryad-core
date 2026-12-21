//! Couture par laquelle l'hôte lance les runs des liaisons de données (feature `triggers`,
//! issue #145) — contrat porté par `./launcher.sdd`. `TriggersConsumer` et la chaîne horaire
//! appellent ce lanceur **à la place** de `trigger_run_keyed` pour les liaisons de **données**
//! (événements et horaire), quand un lanceur est posé sur la configuration ; les liaisons
//! internes (feeds, embedding) n'y passent jamais et, sans lanceur posé, le comportement
//! actuel est inchangé. Fichier **déclaratif** (types et trait) : aucune requête, aucune
//! horloge, aucun `tokio::spawn` — le lancement lui-même relève de l'hôte.
//!
//! L'exactement-un-run reste porté par la clé de run déterministe (`run_key`, déjà calculée par
//! la crate et transmise telle quelle, DSD `miryad-core/triggers` `FR-3`) : l'hôte doit la
//! transmettre à l'ingress Restate sans la régénérer.
//!
//! DSD `miryad-core/triggers` (`FR-3`, `DEC-4`).

use crate::events::Event;
use crate::workflow::client::RunHandle;
use crate::workflow::definition::DagSteps;

/// Couture optionnelle par laquelle l'hôte lance un run de liaison de données (`./launcher.sdd`,
/// `Exposes`). Posé sur [`TriggersConfig`](crate::triggers::TriggersConfig) et tenu par
/// `Arc<dyn RunLauncher>` — le trait est objet-sûr (`Must`). Appelé **à la place** de
/// `trigger_run_keyed` pour les liaisons de données ; jamais pour une liaison interne
/// (`InternalBinding`).
#[async_trait::async_trait]
pub trait RunLauncher: Send + Sync {
    /// Lance le run décrit par `request` et rend l'issue du run déclenché (ou retrouvé).
    ///
    /// `request.run_key` est la clé déterministe déjà calculée par la crate : l'implémentation
    /// doit la transmettre telle quelle à l'ingress (l'exactement-un-run repose sur elle,
    /// `./launcher.sdd`, `Purpose`).
    ///
    /// # Errors
    ///
    /// [`LaunchError::Retryable`] quand le tir doit être rejoué (même classement que
    /// `Tirage::Retentable` du consommateur et `Err(JobUnavailable)` de la chaîne horaire),
    /// [`LaunchError::Permanent`] quand aucun rejeu ne doit avoir lieu (`Tirage::Casse` côté
    /// consommateur, `Ok` après journal côté horaire). Le texte porté par l'erreur n'est
    /// jamais journalisé au niveau `info` ou au-dessus ni copié dans un événement
    /// (`./launcher.sdd`, `Must`).
    async fn launch(&self, request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError>;
}

/// Ce que l'hôte reçoit pour lancer un run de liaison de données (`./launcher.sdd`, `Exposes`).
/// Construit par la crate seulement (`#[non_exhaustive]`, sans constructeur public) et jamais
/// `Clone` ni sérialisé (`Must`) ; son [`Debug`](std::fmt::Debug) ne rend ni `vars`, ni la
/// définition, ni le `subject` du propriétaire (`Must`).
#[non_exhaustive]
pub struct LaunchRequest<'a> {
    /// Identifiant de la liaison de données qui tire le run.
    pub binding_id: i64,
    /// Nom de la liaison de données.
    pub binding_name: &'a str,
    /// `subject` du propriétaire de la liaison — identité qui porte le run
    /// (DSD `miryad-core/triggers` `FR-4`). Jamais rendu par le [`Debug`](std::fmt::Debug).
    pub owner_subject: &'a str,
    /// Définition **du propriétaire**, lue en base (`./model.sdd`, `./entity.sdd`). Jamais
    /// rendue par le [`Debug`](std::fmt::Debug).
    pub definition: &'a DagSteps,
    /// Variables déjà calculées du run (`event_vars` ou `schedule_vars`, `./model.sdd`).
    /// Jamais rendues par le [`Debug`](std::fmt::Debug).
    pub vars: &'a serde_json::Map<String, serde_json::Value>,
    /// Ce qui tire la liaison : l'événement ou le créneau horaire (`slot_of`, `./model.sdd`).
    pub trigger: LaunchTrigger<'a>,
    /// Clé déterministe déjà calculée (`event_run_key` ou `schedule_run_key`, `./model.sdd`) —
    /// l'exactement-un-run repose sur elle : à transmettre telle quelle à l'ingress.
    pub run_key: &'a str,
    /// Nom du workflow filtré par `workflow_name_or_none` (`/src/workflow/client.sdd`), ou
    /// `None` quand la définition ne porte pas de nom de workflow propre.
    pub workflow_name: Option<&'a str>,
}

/// [`Debug`](std::fmt::Debug) manuel de `./launcher.sdd` (`Must`) : ni `vars`, ni la
/// définition, ni le `subject` — seuls l'identifiant et le nom de la liaison, la clé de run, le
/// nom de workflow et le discriminant du déclencheur sont rendus.
impl std::fmt::Debug for LaunchRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let declencheur = match &self.trigger {
            LaunchTrigger::Event(_) => "Event",
            LaunchTrigger::Slot(_) => "Slot",
        };
        f.debug_struct("LaunchRequest")
            .field("binding_id", &self.binding_id)
            .field("binding_name", &self.binding_name)
            .field("run_key", &self.run_key)
            .field("workflow_name", &self.workflow_name)
            .field("trigger", &declencheur)
            .finish_non_exhaustive()
    }
}

/// Ce qui tire la liaison de données (`./launcher.sdd`, `Exposes`) : l'événement qui porte la
/// liaison `event`, ou le créneau horaire d'une liaison `schedule` (`slot_of`, `./model.sdd`).
#[non_exhaustive]
pub enum LaunchTrigger<'a> {
    /// L'événement du journal qui a déclenché la liaison `event` (`../events/model.sdd`).
    Event(&'a Event),
    /// Le créneau horaire (index dérivé de l'échéance) d'une liaison `schedule`.
    Slot(u64),
}

/// Issue d'un lancement (`./launcher.sdd`, `Exposes`) — la même forme que le `KeyedRun` de
/// `/src/workflow/client.sdd` : la poignée du run (nouveau ou retrouvé) et le signal de
/// rejouage par l'ingress.
#[non_exhaustive]
pub struct LaunchOutcome {
    /// Poignée du run déclenché (ou retrouvé) : `run_key` transmis et `invocation_id` de
    /// l'invocation Restate.
    pub handle: RunHandle,
    /// Vrai quand l'ingress a répondu `status: "PreviouslyAccepted"` — le run existe déjà sous
    /// cette clé, aucun second run n'a été créé.
    pub already_accepted: bool,
}

impl LaunchOutcome {
    /// Construit l'issue donnée (`./launcher.sdd`, `Must` — constructeur public pour l'hôte et
    /// pour les tests).
    #[must_use]
    pub fn new(handle: RunHandle, already_accepted: bool) -> Self {
        Self {
            handle,
            already_accepted,
        }
    }
}

/// Erreur de lancement rendue par l'hôte (`./launcher.sdd`, `Exposes`). Le [`Display`](std::fmt::Display)
/// rend le texte donné par l'hôte ; ce texte n'est **jamais** journalisé au niveau `info` ou
/// au-dessus ni copié dans un événement — seuls l'identifiant de la liaison et le code
/// `MRD-TRIGGERS-012` (échec local de lancement, `./error.sdd`) sont tracés par l'appelant
/// (`Must`).
#[non_exhaustive]
#[derive(Debug, PartialEq, Eq)]
pub enum LaunchError {
    /// Le tir doit être rejoué : même classement que `Tirage::Retentable` du consommateur et
    /// `Err(JobUnavailable)` de la chaîne horaire.
    Retryable(String),
    /// Aucun rejeu : `Tirage::Casse` côté consommateur, `Ok` après journal côté horaire.
    Permanent(String),
}

impl LaunchError {
    /// Construit une [`LaunchError::Retryable`] portant `text` (`./launcher.sdd`, `Must` —
    /// constructeur public pour l'hôte et pour les tests).
    #[must_use]
    pub fn retryable(text: impl Into<String>) -> Self {
        Self::Retryable(text.into())
    }

    /// Construit une [`LaunchError::Permanent`] portant `text` (`./launcher.sdd`, `Must` —
    /// constructeur public pour l'hôte et pour les tests).
    #[must_use]
    pub fn permanent(text: impl Into<String>) -> Self {
        Self::Permanent(text.into())
    }
}

/// [`Display`](std::fmt::Display) de `./launcher.sdd` (`Exposes`) : rend le texte donné par
/// l'hôte, tel quel, pour les deux classements.
impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(text) | Self::Permanent(text) => f.write_str(text),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{LaunchError, LaunchOutcome, LaunchRequest, LaunchTrigger, RunLauncher};
    use crate::workflow::client::RunHandle;
    use crate::workflow::definition::{DagSteps, OnFailure, StepDefinition};

    /// Définition à un step nommé — fixture du `Scenario` « le Debug d'une requête ne fuit
    /// rien » : le nom du step ne doit jamais paraître dans le `Debug` d'une requête.
    fn definition_avec_step(nom: &str) -> DagSteps {
        DagSteps(vec![StepDefinition {
            id: nom.to_string(),
            depends_on: vec![],
            kind: "rhai".to_string(),
            config: serde_json::json!({ "script": "1 + 1" }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
            on_failure: OnFailure::default(),
        }])
    }

    /// Lanceur factice du `Scenario` « un lanceur factice est objet-sûr et rend l'issue
    /// donnée » : rend toujours `LaunchOutcome::new(handle, true)` avec un `run_key` donné.
    struct Factice;

    #[async_trait::async_trait]
    impl RunLauncher for Factice {
        async fn launch(&self, _request: LaunchRequest<'_>) -> Result<LaunchOutcome, LaunchError> {
            Ok(LaunchOutcome::new(
                RunHandle {
                    run_key: "cle-de-run".to_string(),
                    invocation_id: "invocation-1".to_string(),
                },
                true,
            ))
        }
    }

    /// Scenario « un lanceur factice est objet-sûr et rend l'issue donnée » (`./launcher.sdd`) :
    /// tenu par `Arc<dyn RunLauncher>` — la forme que la configuration portera — et rendu par
    /// `launch`, l'issue conserve `already_accepted` et le `run_key` du handle.
    #[tokio::test]
    async fn un_lanceur_factice_est_objet_sur_et_rend_l_issue_donnee() {
        let lanceur: Arc<dyn RunLauncher> = Arc::new(Factice);
        let vars = serde_json::Map::new();
        let definition = definition_avec_step("visible");
        let requete = LaunchRequest {
            binding_id: 7,
            binding_name: "rapport",
            owner_subject: "alice",
            definition: &definition,
            vars: &vars,
            trigger: LaunchTrigger::Slot(3),
            run_key: "liaison-7@3",
            workflow_name: None,
        };
        let issue = lanceur
            .launch(requete)
            .await
            .expect("le lanceur factice rend toujours l'issue donnée");
        assert!(issue.already_accepted);
        assert_eq!(issue.handle.run_key, "cle-de-run");
    }

    /// Scenario « les erreurs de lancement se classent » (`./launcher.sdd`) : `Retryable` et
    /// `Permanent` sont distincts et leur `Display` rend le texte donné par l'hôte.
    #[test]
    fn les_erreurs_de_lancement_se_classent() {
        let rejouable = LaunchError::retryable("x");
        let definitive = LaunchError::permanent("y");
        assert_ne!(rejouable, definitive);
        assert!(matches!(rejouable, LaunchError::Retryable(_)));
        assert!(matches!(definitive, LaunchError::Permanent(_)));
        assert_eq!(rejouable.to_string(), "x");
        assert_eq!(definitive.to_string(), "y");
    }

    /// Scenario « le Debug d'une requête ne fuit rien » (`./launcher.sdd`) : ni `vars`, ni la
    /// définition, ni le `subject` du propriétaire ne paraissent dans la sortie `{:?}`.
    #[test]
    fn le_debug_d_une_requete_ne_fuit_rien() {
        let mut vars = serde_json::Map::new();
        vars.insert("secret".to_string(), serde_json::json!("S3CRET"));
        let definition = definition_avec_step("visible");
        let requete = LaunchRequest {
            binding_id: 7,
            binding_name: "rapport",
            owner_subject: "alice",
            definition: &definition,
            vars: &vars,
            trigger: LaunchTrigger::Slot(3),
            run_key: "liaison-7@3",
            workflow_name: None,
        };
        let rendu = format!("{requete:?}");
        assert!(!rendu.contains("S3CRET"));
        assert!(!rendu.contains("alice"));
        assert!(!rendu.contains("visible"));
    }
}
