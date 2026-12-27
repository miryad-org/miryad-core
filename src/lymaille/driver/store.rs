//! Décorateur du store de session qui persiste l'état de délégation (`./store.sdd`) : à
//! **chaque** sauvegarde, écrit dans l'état les valeurs que le pilote tient entre les tours
//! (watchers, minuteurs, handles de runs : `./delegation.sdd`, `values()`) sans attendre le
//! montage du tour suivant (DSD `miryad-core/delegation-sessions`, `FR-4`, `DEC-7`). `load`
//! délègue tel quel ; `save` travaille sur une **copie** de l'état, y applique `StateExtras`,
//! puis délègue au store décoré : l'état de l'appelant n'est pas modifié et l'erreur du store
//! décoré est rendue telle quelle.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use ::lymaille::{SessionId, SessionResult, SessionState, SessionStore, SubagentLauncher};

use crate::lymaille::driver::delegation::DelegationDriver;

/// Les extras que chaque sauvegarde écrit dans l'état (`./store.sdd`) : les valeurs que le
/// pilote tient entre les tours. `apply_to` travaille sur la copie de l'état que le décorateur
/// a faite de l'état reçu.
pub(crate) trait StateExtras: Send + Sync {
    /// Pose les extras dans `state` (`SessionState::set_watchers`, `set_timers` et
    /// `set_run_handles` — ces derniers seulement quand les handles sont lisibles).
    fn apply_to(&self, state: &mut SessionState);
}

/// Les extras partagés par l'assemblage (`./store.sdd`, amendement du 2026-12-07, lot 9 run G-c,
/// DSD `DEC-7`, `DEC-8`) : l'`Arc` des extras du tour sous délégation, ou aucun (`none()`). Le
/// `TurnRunner` porte le décorateur dans tous les cas — son type ne dépend plus de la présence
/// du pilote. `Clone` partage l'`Arc` ; le `Debug` est manuel : « présent » ou non, jamais le
/// contenu.
pub(crate) struct SharedExtras(Option<Arc<dyn StateExtras>>);

impl SharedExtras {
    /// Les extras du tour, construits depuis `extras`.
    // Allow conservé : le constructeur n'est consommé que sous `workflow` (`TurnExtras`,
    // l'assemblage interactif) ; sous `lymaille` seule il n'a pas d'appelant de production.
    // ./store.sdd.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn new(extras: Arc<dyn StateExtras>) -> Self {
        Self(Some(extras))
    }

    /// Aucun extra : `apply_to` ne fait rien, l'état n'est pas touché.
    #[must_use]
    pub(crate) fn none() -> Self {
        Self(None)
    }
}

impl Clone for SharedExtras {
    fn clone(&self) -> Self {
        Self(self.0.as_ref().map(Arc::clone))
    }
}

impl fmt::Debug for SharedExtras {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Seulement la présence : jamais le contenu des extras (`Must not` de ./store.sdd).
        f.debug_struct("SharedExtras")
            .field("présent", &self.0.is_some())
            .finish()
    }
}

impl StateExtras for SharedExtras {
    /// Délègue aux extras fournis, ou ne fait rien pour `none()` : l'état reste intact.
    fn apply_to(&self, state: &mut SessionState) {
        if let Some(extras) = &self.0 {
            extras.apply_to(state);
        }
    }
}

/// Le décorateur du store de session (`./store.sdd`) : `load` délègue tel quel, sans lire ni
/// modifier le résultat ; `save` copie l'état, y applique les extras, puis délègue au store
/// décoré. L'état de l'appelant n'est pas modifié ; les champs autres que `watchers`, `timers`
/// et `run_handles` ne changent jamais ; l'erreur du store décoré est rendue telle quelle.
pub(crate) struct ExtrasSessionStore<S, E> {
    inner: S,
    extras: Arc<E>,
}

impl<S, E> ExtrasSessionStore<S, E> {
    /// Construit le décorateur sur le store décoré `inner` et les extras `extras`, partagés
    /// entre les clones.
    #[must_use]
    pub(crate) fn new(inner: S, extras: Arc<E>) -> Self {
        Self { inner, extras }
    }
}

impl<S: Clone, E> Clone for ExtrasSessionStore<S, E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            extras: Arc::clone(&self.extras),
        }
    }
}

impl<S: SessionStore, E: StateExtras> SessionStore for ExtrasSessionStore<S, E> {
    /// Délègue la lecture sans lire ni modifier le résultat : la restauration de la délégation
    /// est `./delegation.sdd` `restore`, appelée par l'assemblage sur l'état relu.
    fn load(&self, id: &SessionId) -> impl Future<Output = SessionResult<Option<SessionState>>> + Send {
        self.inner.load(id)
    }

    /// Sauve une **copie** de l'état augmentée des extras : l'état de l'appelant n'est pas
    /// modifié et l'erreur du store décoré est rendue telle quelle.
    async fn save(&self, state: &SessionState) -> SessionResult<()> {
        let mut augmented = state.clone();
        self.extras.apply_to(&mut augmented);
        self.inner.save(&augmented).await
    }
}

impl<L: SubagentLauncher> StateExtras for DelegationDriver<L> {
    /// Pose les valeurs du pilote dans l'état. Quand le registre de runs est illisible
    /// (`run_handles` vaut `None`, `./delegation.sdd`), les `run_handles` de l'état restent
    /// **intacts** : une illisibilité n'écrit jamais une liste vide qui perdrait les runs en
    /// cours à la restauration.
    fn apply_to(&self, state: &mut SessionState) {
        let values = self.values();
        state.set_watchers(values.watchers);
        state.set_timers(values.timers);
        if let Some(run_handles) = values.run_handles {
            state.set_run_handles(run_handles);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::sync::Mutex;

    use serde_json::json;

    use ::lymaille::{
        AgentRef, CancelHandle, DelegationError, DelegationResult, EventHub, InferenceLimiter, LaunchRequest,
        LocalCounter, ManualClock, NullSink, Redactor, RunRegistry, SessionError, SessionId, SessionResult,
        SessionState, SessionStore, SubagentLauncher, SubagentOutcome, Timer, TimerSource, Timestamp,
        UserInbox, Watcher, WatcherAction, WatcherSet,
    };

    use crate::lymaille::driver::delegation::{DelegationDriver, DriverDeps};
    use crate::lymaille::driver::limits::DelegationLimits;
    use crate::lymaille::driver::pump::McpPump;

    use super::{ExtrasSessionStore, SharedExtras, StateExtras};

    /// Instant de référence des scénarios (millisecondes depuis l'époque).
    const T0: u64 = 1_000_000;

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn session_id() -> SessionId {
        SessionId::new("session-principale").expect("l'identifiant de test est valide")
    }

    fn other_session() -> SessionId {
        SessionId::new("session-inconnue").expect("l'identifiant de test est valide")
    }

    /// Un état de session neuf, portant aucune délégation.
    fn plain_state() -> SessionState {
        SessionState::new(
            session_id(),
            AgentRef::new("agent-test", "empreinte-test"),
            "ctx-test",
            BTreeMap::new(),
            at(0),
        )
    }

    /// Un état dont l'historique, la todo et les compteurs de tokens sont renseignés (forme
    /// fil : c'est la seule voie publique de renseigner l'historique).
    fn state_with_history_and_counters() -> SessionState {
        let document = json!({
            "id": "session-principale",
            "agent": {"name": "agent-test", "fingerprint": "empreinte-test"},
            "format": {"major": 1, "minor": 0},
            "history": [{"role": "user", "content": "hello"}],
            "todo": [{"task": "tâche de test"}],
            "tokens": {"prompt": 5, "completion": 7, "reasoning": 2},
        });
        SessionState::from_json(&document.to_string()).expect("le document de test se lit")
    }

    /// Lanceur factice : son run ne se termine qu'à l'annulation ; le registre le garde donc
    /// « en cours » (`records()` le porte).
    struct NeverEndingLauncher;

    impl SubagentLauncher for NeverEndingLauncher {
        fn launch(
            &self,
            request: LaunchRequest,
        ) -> impl Future<Output = DelegationResult<SubagentOutcome>> + Send {
            never_ends(request)
        }
    }

    async fn never_ends(request: LaunchRequest) -> DelegationResult<SubagentOutcome> {
        request.cancel().cancelled().await;
        Err(DelegationError::Launch)
    }

    /// Les dépendances complètes d'un pilote : concentrateur neuf, watchers vides, minuteurs
    /// vides, pompe sans source, bornes par défaut (le même montage que les tests de
    /// `./delegation.rs`).
    fn deps() -> DriverDeps<NeverEndingLauncher> {
        let hub = Arc::new(EventHub::new());
        let mut declared = BTreeMap::new();
        declared.insert("worker".to_owned(), (json!({"type": "object"}), 0));
        DriverDeps {
            registry: Arc::new(
                RunRegistry::new(
                    Arc::new(NeverEndingLauncher),
                    declared,
                    Arc::new(NullSink::new()),
                    Arc::new(ManualClock::new(at(0))),
                    Arc::clone(&hub),
                    session_id(),
                )
                .expect("le registre se construit sur un schéma valide"),
            ),
            limiter: Arc::new(InferenceLimiter::new(
                NonZeroU64::new(8).expect("la limite de test est non nulle"),
                Arc::new(LocalCounter::new()),
            )),
            hub,
            watchers: Arc::new(WatcherSet::new()),
            timers: Arc::new(TimerSource::new()),
            inbox: UserInbox::default(),
            pump: McpPump::new(Vec::new(), Arc::new(Redactor::new())),
            limits: DelegationLimits::default(),
        }
    }

    /// Store factice : consigne les états reçus à `save` et répond à `load` depuis une carte
    /// préprogrammée ; `save` échoue avec `SessionError::Store` quand un message lui est donné.
    struct RecordingStore {
        saved: Mutex<Vec<SessionState>>,
        states: Mutex<BTreeMap<SessionId, SessionState>>,
        save_error: Option<String>,
    }

    impl RecordingStore {
        fn new() -> Self {
            Self {
                saved: Mutex::new(Vec::new()),
                states: Mutex::new(BTreeMap::new()),
                save_error: None,
            }
        }

        fn with_state(state: SessionState) -> Self {
            let store = Self::new();
            let _inserted = store
                .states
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .insert(state.id().clone(), state);
            store
        }

        fn failing(message: &str) -> Self {
            let mut store = Self::new();
            store.save_error = Some(message.to_owned());
            store
        }

        fn saved_last(&self) -> SessionState {
            self.saved()
                .into_iter()
                .next_back()
                .expect("le store factice a reçu au moins une sauvegarde")
        }

        fn saved(&self) -> Vec<SessionState> {
            self.saved
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .clone()
        }

        fn read(&self, id: &SessionId) -> Option<SessionState> {
            self.states
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .get(id)
                .cloned()
        }

        fn write(&self, state: &SessionState) -> SessionResult<()> {
            if let Some(message) = &self.save_error {
                return Err(SessionError::Store(message.clone()));
            }
            self.saved
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .push(state.clone());
            Ok(())
        }
    }

    impl SessionStore for RecordingStore {
        fn load(&self, id: &SessionId) -> impl Future<Output = SessionResult<Option<SessionState>>> + Send {
            std::future::ready(Ok(self.read(id)))
        }

        fn save(&self, state: &SessionState) -> impl Future<Output = SessionResult<()>> + Send {
            std::future::ready(self.write(state))
        }
    }

    /// Extras factices : posent des watchers et des minuteurs, et les handles de runs seulement
    /// quand ils sont lisibles — `run_handles: None` simule un registre illisible
    /// (`./delegation.sdd`).
    struct FakeExtras {
        watchers: Vec<serde_json::Value>,
        timers: Vec<serde_json::Value>,
        run_handles: Option<Vec<serde_json::Value>>,
    }

    impl FakeExtras {
        fn new(watchers: Vec<serde_json::Value>, timers: Vec<serde_json::Value>) -> Self {
            Self {
                watchers,
                timers,
                run_handles: Some(Vec::new()),
            }
        }

        fn with_run_handles(mut self, run_handles: Option<Vec<serde_json::Value>>) -> Self {
            self.run_handles = run_handles;
            self
        }
    }

    impl StateExtras for FakeExtras {
        fn apply_to(&self, state: &mut SessionState) {
            state.set_watchers(self.watchers.clone());
            state.set_timers(self.timers.clone());
            if let Some(handles) = &self.run_handles {
                state.set_run_handles(handles.clone());
            }
        }
    }

    // Scenario: save écrit les valeurs du pilote dans l'état sauvegardé
    #[tokio::test]
    async fn save_writes_the_driver_values_into_the_saved_state() {
        let extras = FakeExtras::new(vec![json!({"id": "w1"})], vec![json!({"id": "t1"})])
            .with_run_handles(Some(vec![json!({"run": "run-1"})]));
        let store = ExtrasSessionStore::new(RecordingStore::new(), Arc::new(extras));

        store.save(&plain_state()).await.expect("la sauvegarde réussit");

        let received = store.inner.saved_last();
        assert_eq!(
            received.watchers(),
            [json!({"id": "w1"})].as_slice(),
            "le store factice a reçu le watcher"
        );
        assert_eq!(
            received.timers(),
            [json!({"id": "t1"})].as_slice(),
            "le store factice a reçu le minuteur"
        );
        assert_eq!(
            received.run_handles(),
            [json!({"run": "run-1"})].as_slice(),
            "le store factice a reçu le handle de run"
        );
    }

    // Scenario: l'état de l'appelant n'est pas modifié
    #[tokio::test]
    async fn the_callers_state_is_not_modified() {
        let extras = FakeExtras::new(vec![json!({"id": "w1"})], vec![json!({"id": "t1"})])
            .with_run_handles(Some(vec![json!({"run": "run-1"})]));
        let store = ExtrasSessionStore::new(RecordingStore::new(), Arc::new(extras));
        let state = plain_state();

        store.save(&state).await.expect("la sauvegarde réussit");

        assert!(
            state.watchers().is_empty(),
            "l'état de l'appelant ne porte aucun watcher"
        );
        assert!(
            state.timers().is_empty(),
            "l'état de l'appelant ne porte aucun minuteur"
        );
        assert!(
            state.run_handles().is_empty(),
            "l'état de l'appelant ne porte aucun run"
        );
    }

    // Scenario: les autres champs passent tels quels
    #[tokio::test]
    async fn the_other_fields_pass_through_unchanged() {
        let extras = FakeExtras::new(vec![json!({"id": "w1"})], vec![json!({"id": "t1"})]);
        let store = ExtrasSessionStore::new(RecordingStore::new(), Arc::new(extras));
        let state = state_with_history_and_counters();

        store.save(&state).await.expect("la sauvegarde réussit");

        let received = store.inner.saved_last();
        assert_eq!(received.history(), state.history(), "l'historique passe inchangé");
        assert_eq!(received.todo(), state.todo(), "la todo passe inchangée");
        assert_eq!(
            received.tokens(),
            state.tokens(),
            "les compteurs de tokens passent inchangés"
        );
    }

    // Scenario: load délègue sans toucher au résultat
    #[tokio::test]
    async fn load_delegates_without_touching_the_result() {
        let saved_state = state_with_history_and_counters();
        let store = ExtrasSessionStore::new(
            RecordingStore::with_state(saved_state.clone()),
            Arc::new(FakeExtras::new(Vec::new(), Vec::new())),
        );

        let found = store.load(&session_id()).await.expect("la lecture réussit");
        assert_eq!(found, Some(saved_state), "l'état identique est rendu pour s1");
        let missing = store.load(&other_session()).await.expect("la lecture réussit");
        assert_eq!(missing, None, "rien n'est rendu pour s2");
    }

    // Scenario: une erreur du store décoré est rendue telle quelle
    #[tokio::test]
    async fn an_error_of_the_decorated_store_is_returned_as_is() {
        const MARKER: &str = "le store décoré échoue volontairement";
        let store = ExtrasSessionStore::new(
            RecordingStore::failing(MARKER),
            Arc::new(FakeExtras::new(Vec::new(), Vec::new())),
        );
        let error = store
            .save(&plain_state())
            .await
            .expect_err("le store décoré échoue");
        match error {
            SessionError::Store(message) => {
                assert_eq!(message, MARKER, "la même erreur est rendue");
            }
            _ => panic!("l'erreur du store décoré est rendue telle quelle, obtenu `{error}`"),
        }
    }

    // Scenario: des handles illisibles laissent ceux de l'état intacts (ajouté le 2026-12-06)
    #[tokio::test]
    async fn unreadable_handles_leave_the_states_ones_intact() {
        let existing = json!({"run": "run-depart", "subagent": "worker", "session": "s-sous-agent"});
        let mut state = plain_state();
        state.set_run_handles(vec![existing.clone()]);

        // Un pilote dont `values().run_handles` vaut `None` (registre empoisonné,
        // `./delegation.sdd`) est simulé par des extras factices : ils posent watchers et
        // minuteurs et laissent les handles intacts.
        let extras =
            FakeExtras::new(vec![json!({"id": "w1"})], vec![json!({"id": "t1"})]).with_run_handles(None);
        let store = ExtrasSessionStore::new(RecordingStore::new(), Arc::new(extras));

        store.save(&state).await.expect("la sauvegarde réussit");

        let received = store.inner.saved_last();
        assert_eq!(
            received.run_handles(),
            [existing].as_slice(),
            "le handle de l'état est toujours là : un registre illisible n'écrit jamais une liste vide"
        );
        assert_eq!(
            received.watchers(),
            [json!({"id": "w1"})].as_slice(),
            "les watchers sont ceux du pilote"
        );
        assert_eq!(
            received.timers(),
            [json!({"id": "t1"})].as_slice(),
            "les minuteurs sont ceux du pilote"
        );
    }

    // Scenario: un vrai pilote pose ses trois collections
    #[tokio::test]
    async fn a_real_driver_sets_its_three_collections() {
        let deps = deps();
        let registry = Arc::clone(&deps.registry);
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        timers
            .add(Timer::deadline("t1", at(T0 + 60_000)))
            .expect("le minuteur s'ajoute");
        let _run = registry
            .start("worker", "tâche de test", &CancelHandle::new(), None)
            .expect("le run démarre");

        let driver = DelegationDriver::new(deps).expect("un pilote neuf se construit");
        let values = driver.values();
        let store = ExtrasSessionStore::new(RecordingStore::new(), Arc::new(driver));

        store.save(&plain_state()).await.expect("la sauvegarde réussit");

        let received = store.inner.saved_last();
        assert_eq!(
            received.watchers(),
            values.watchers.as_slice(),
            "l'état reçu porte les watchers du pilote"
        );
        assert_eq!(
            received.timers(),
            values.timers.as_slice(),
            "l'état reçu porte les minuteurs du pilote"
        );
        assert_eq!(
            received.run_handles(),
            values
                .run_handles
                .expect("le registre est lisible : les handles sont portés")
                .as_slice(),
            "l'état reçu porte les handles de runs du pilote"
        );
    }

    // Scenario: SharedExtras::none ne touche à rien (2026-12-07)
    #[test]
    fn shared_extras_none_ne_touche_a_rien() {
        let mut state = plain_state();
        state.set_watchers(vec![json!({"id": "w1"})]);
        state.set_timers(vec![json!({"id": "t1"})]);
        state.set_run_handles(vec![json!({"run": "r1"})]);
        let avant = state.clone();

        SharedExtras::none().apply_to(&mut state);

        assert_eq!(
            state.watchers(),
            avant.watchers(),
            "l'état est identique : aucun watcher n'est écrit ni effacé"
        );
        assert_eq!(
            state.timers(),
            avant.timers(),
            "l'état est identique : aucun minuteur n'est écrit ni effacé"
        );
        assert_eq!(
            state.run_handles(),
            avant.run_handles(),
            "l'état est identique : aucun handle de run n'est écrit ni effacé"
        );
    }

    // Scenario: SharedExtras délègue aux extras fournis (2026-12-07)
    #[test]
    fn shared_extras_delegate_aux_extras_fournis() {
        let watcher = json!({"id": "w1", "contenu": "CONTENU-INTERDIT"});
        let shared = SharedExtras::new(Arc::new(FakeExtras::new(vec![watcher.clone()], Vec::new())));
        let mut state = plain_state();

        shared.apply_to(&mut state);

        assert_eq!(
            state.watchers(),
            [watcher].as_slice(),
            "l'état porte le watcher posé par les extras fournis"
        );
        let rendu = format!("{shared:?}");
        assert!(
            rendu.contains("présent"),
            "le Debug indique « présent » : {rendu}"
        );
        assert!(
            !rendu.contains("CONTENU-INTERDIT"),
            "le Debug ne montre aucun contenu : {rendu}"
        );
    }
}
