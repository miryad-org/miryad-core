//! Pilote de délégation d'une session interactive (`./delegation.sdd`) : ce que la délégation de
//! `lymaille` exige de l'hôte **entre** les tours (DSD `miryad-core/delegation-sessions`,
//! `FR-3` à `FR-5`, `FR-9`, `FR-10`, `DEC-7`). L'avance périodique `tick` reprend l'ordre de
//! `SessionHost::tick` de `lymaille` 0.6.0 ; le pilote ne lance aucun tour, ne démarre aucune
//! tâche, ne lit aucune horloge ni base : tout vient de l'appelant.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use ::lymaille::{
    DelegationError, DelegationResult, EventHub, InferenceLimiter, RunRecord, RunRegistry, SessionState,
    SubagentLauncher, TimerSource, Timestamp, UserInbox, WatcherAction, WatcherSet,
};

use crate::lymaille::driver::guard::{AutoTurn, AutoTurnGuard};
use crate::lymaille::driver::limits::DelegationLimits;
use crate::lymaille::driver::pump::McpPump;
use crate::lymaille::error::LymailleError;

/// Les objets partagés que le pilote tient entre les tours (`./delegation.sdd`).
pub(crate) struct DriverDeps<L: SubagentLauncher> {
    /// Registre des runs de sous-agents de la session.
    pub(crate) registry: Arc<RunRegistry<L>>,
    /// Limiteur de requêtes simultanées vers le moteur d'inférence (`FR-3`).
    pub(crate) limiter: Arc<InferenceLimiter>,
    /// Concentrateur d'événements de la session.
    pub(crate) hub: Arc<EventHub>,
    /// Ensemble des watchers de la session (`FR-5`).
    pub(crate) watchers: Arc<WatcherSet>,
    /// Source des minuteurs de la session.
    pub(crate) timers: Arc<TimerSource>,
    /// Boîte des messages injectés dans le tour suivant.
    pub(crate) inbox: UserInbox,
    /// Pompe des notifications MCP (`FR-10`).
    // Allow conservé : lu par `tick`, dont le consommateur est la boucle d'avance de
    // ./../interactive/manager.sdd (run H-a) ; l'allow disparaît avec elle. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) pump: McpPump,
    /// Bornes de la délégation, validées à la construction.
    pub(crate) limits: DelegationLimits,
}

/// Les valeurs à persister avec la session (`./delegation.sdd`) : les trois collections courantes.
/// Le `Debug` ne montre que des comptes, jamais le contenu persisté.
#[derive(Clone, PartialEq)]
pub(crate) struct DriverValues {
    /// La forme persistée des watchers (`WatcherSet::to_values`).
    pub(crate) watchers: Vec<serde_json::Value>,
    /// La forme persistée des minuteurs (`TimerSource::to_values`).
    pub(crate) timers: Vec<serde_json::Value>,
    /// Les handles des runs en cours, sérialisés (`RunRegistry::records`) ; `None` quand le
    /// registre est illisible : jamais une liste vide, qui ferait écrire à `./store.sdd` un état
    /// sans handle et perdrait les runs en cours.
    pub(crate) run_handles: Option<Vec<serde_json::Value>>,
}

impl fmt::Debug for DriverValues {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverValues")
            .field("watcher_count", &self.watchers.len())
            .field("timer_count", &self.timers.len())
            .field("run_handle_count", &self.run_handles.as_ref().map_or(0, Vec::len))
            .finish()
    }
}

/// Le rapport d'une avance (`./delegation.sdd`) : le tour automatique à démarrer maintenant, les
/// watchers désarmés et déjà retirés du `WatcherSet`, les identifiants des watchers dont le
/// prédicat a échoué.
#[allow(dead_code)]
// ./delegation.sdd : produit par `tick`, dont le consommateur est la boucle d'avance de
// ./../interactive/manager.sdd (run H-a) ; l'allow disparaît avec elle.
#[derive(Debug, PartialEq)]
pub(crate) struct DriverReport {
    /// Le tour automatique à démarrer maintenant, s'il y en a un.
    pub(crate) auto_turn: Option<AutoTurn>,
    /// Les watchers désarmés, déjà retirés du `WatcherSet`.
    pub(crate) disarmed: Vec<String>,
    /// Les identifiants des watchers dont le prédicat a échoué.
    pub(crate) failures: Vec<String>,
}

/// Le pilote de délégation d'une session interactive (`./delegation.sdd`) : il tient les objets
/// partagés entre les tours et offre l'avance périodique, les valeurs à persister et l'état armé.
pub(crate) struct DelegationDriver<L: SubagentLauncher> {
    deps: DriverDeps<L>,
    /// La garde des tours automatiques de la session (`./guard.sdd`) : mutabilité intérieure,
    /// `tick` reste à `&self` ; un verrou empoisonné est une erreur de stockage à message fixe.
    // Allow conservé : lue par `tick`, dont le consommateur est la boucle d'avance de
    // ./../interactive/manager.sdd (run H-a) ; l'allow disparaît avec elle. ./delegation.sdd.
    #[allow(dead_code)]
    guard: Mutex<AutoTurnGuard>,
    /// L'interrupteur des tours automatiques de l'hôte (`./delegation.sdd`, amendement du
    /// 2026-12-09, DSD `DEC-9`) : vrai par défaut ; l'assemblage y pose le réglage de la table à
    /// la construction du pilote (`set_turn_launch_allowed`). Mutabilité intérieure : `tick`
    /// reste à `&self`.
    turn_launch_allowed: AtomicBool,
}

impl<L: SubagentLauncher> DelegationDriver<L> {
    /// Construit le pilote sur des objets partagés déjà construits par l'hôte : les bornes sont
    /// validées, puis la source des minuteurs est rattachée au concentrateur, une fois.
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) pour des bornes invalides ;
    /// [`LymailleError::Store`] (`MRD-LYMAILLE-009`) à message fixe pour un verrou interne
    /// empoisonné.
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn new(deps: DriverDeps<L>) -> Result<Self, LymailleError> {
        deps.limits.validate()?;
        deps.hub
            .attach_timers(Arc::clone(&deps.timers))
            .map_err(|error| map_delegation_error(&error))?;
        // Les bornes sont `Copy` : la garde est lue avant que `deps` ne soit déplacé.
        let limits = deps.limits;
        Ok(Self {
            deps,
            guard: Mutex::new(AutoTurnGuard::new(limits)),
            // Vrai par défaut (`./delegation.sdd`, amendement du 2026-12-09) : l'interrupteur
            // n'est fermé que par l'assemblage, qui pose le réglage de la table à la construction.
            turn_launch_allowed: AtomicBool::new(true),
        })
    }

    /// Pose l'interrupteur des tours automatiques de l'hôte (`./delegation.sdd`, amendement du
    /// 2026-12-09, DSD `DEC-9`) : vrai par défaut ; l'assemblage y pose le réglage de la table à
    /// la construction du pilote. Fermé, `tick` n'offre aucun `launch` à la garde et désarme
    /// chaque watcher dont l'action lance un tour — l'interrupteur fait foi sur ce qu'une session
    /// persistée a gardé.
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn set_turn_launch_allowed(&self, allowed: bool) {
        self.turn_launch_allowed.store(allowed, Ordering::SeqCst);
    }

    /// Avance périodique de la délégation, à l'instant `now`, sachant si un tour de la session
    /// est actif. L'ordre des avances est celui de `SessionHost::tick` de `lymaille` 0.6.0 :
    /// limiteur, minuteurs, pompe MCP, puis évaluation des watchers sur chaque événement du
    /// concentrateur. Amendement du 2026-12-09 (DSD `DEC-9`) : interrupteur de l'hôte fermé,
    /// aucun `launch` n'est offert à la garde et chaque watcher de tour est désarmé et retiré du
    /// `WatcherSet`.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Store`] (`MRD-LYMAILLE-009`) à message fixe pour un verrou interne
    /// empoisonné.
    // Allow conservé : consommateur la boucle d'avance de ./../interactive/manager.sdd
    // (run H-a) ; l'allow disparaît avec elle. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn tick(&self, now: Timestamp, turn_active: bool) -> Result<DriverReport, LymailleError> {
        // 1. Le limiteur avance.
        self.deps.limiter.tick();
        // 2. Les minuteurs tirent leurs échéances dans le concentrateur.
        self.deps
            .timers
            .tick(now)
            .map_err(|error| map_delegation_error(&error))?;
        // 3. La pompe MCP livre les notifications prêtes au concentrateur.
        self.deps.pump.drain(&self.deps.hub, now);
        // 4. Les watchers sont évalués sur chaque événement : les notifications `Inject` sont
        //    versées dans la boîte avec le texte fixe du watcher, jamais le contenu de
        //    l'événement ; les `launches` et les échecs de prédicat sont réunis.
        let mut launches: Vec<(String, String)> = Vec::new();
        let mut failures = Vec::new();
        for event in self
            .deps
            .hub
            .poll()
            .map_err(|error| map_delegation_error(&error))?
        {
            let triggered = self.deps.watchers.evaluate(&event);
            for notification in triggered.notifications() {
                self.deps.inbox.send(notification.text());
            }
            launches.extend(triggered.launches().iter().cloned());
            failures.extend(triggered.failures().iter().cloned());
        }
        // 4 bis. L'interrupteur de l'hôte fait foi (`./delegation.sdd`, amendement du 2026-12-09,
        // DSD `DEC-9`) : fermé, `tick` n'offre **aucun** `launch` à la garde et chaque watcher
        // dont l'action lance un tour — restauré ou posé par l'hôte — est retiré du `WatcherSet`
        // et nommé dans `disarmed` ; un watcher qui injecte une notification n'est pas concerné.
        let mut revoked: Vec<String> = Vec::new();
        let offered: Vec<(String, String)> = if self.turn_launch_allowed.load(Ordering::SeqCst) {
            launches
        } else {
            let tourneurs: Vec<String> = self
                .deps
                .watchers
                .watchers()
                .iter()
                .filter(|watcher| matches!(watcher.action(), WatcherAction::LaunchTurn(_)))
                .map(|watcher| watcher.id().to_owned())
                .collect();
            for id in &tourneurs {
                self.deps.watchers.remove(id);
            }
            revoked = tourneurs;
            Vec::new()
        };
        // 5. La garde des tours automatiques est offerte à chaque avance, même sans lancement :
        //    c'est ainsi qu'une demande différée finit par démarrer. interrupteur fermé, elle ne
        //    reçoit que les lancements des watchers permis — aucun.
        let outcome = {
            let mut guard = self
                .guard
                .lock()
                .map_err(|_poisoned| map_delegation_error(&DelegationError::Poisoned))?;
            guard.offer(&offered, now, turn_active)
        };
        // 6. Le désarmement retire chaque watcher du `WatcherSet` : d'abord ceux révoqués par
        //    l'interrupteur (déjà retirés), puis ceux que la garde désarme.
        let mut disarmed = revoked;
        for id in &outcome.disarm {
            self.deps.watchers.remove(id);
            disarmed.push(id.clone());
        }
        Ok(DriverReport {
            auto_turn: outcome.start,
            disarmed,
            failures,
        })
    }

    /// Vrai dès qu'un watcher ou un minuteur est armé ou qu'un run de sous-agent est en cours.
    #[must_use]
    // Allow conservé : consommateur la boucle d'avance de ./../interactive/manager.sdd
    // (run H-a) ; l'allow disparaît avec elle. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn is_armed(&self) -> bool {
        if !self.deps.watchers.watchers().is_empty() {
            return true;
        }
        if !self.deps.timers.to_values().is_empty() {
            return true;
        }
        match self.deps.registry.records() {
            Ok(records) => !records.is_empty(),
            Err(_error) => {
                // Un registre illisible ne prouve pas l'absence de run : la session reste armée
                // (`FR-6`), à message fixe, sans contenu.
                tracing::warn!("lymaille driver: run records unreadable, the session stays armed");
                true
            }
        }
    }

    /// Les valeurs à persister avec la session : les trois collections courantes. Deux appels
    /// consécutifs sans changement rendent des valeurs égales. Les `run_handles` valent `None`
    /// quand le registre est illisible : `./store.sdd` laisse alors les handles de l'état
    /// intacts, jamais une liste vide n'est écrite.
    #[must_use]
    pub(crate) fn values(&self) -> DriverValues {
        DriverValues {
            watchers: self.deps.watchers.to_values(),
            timers: self.deps.timers.to_values(),
            run_handles: self.run_handles(),
        }
    }

    /// Les handles des runs en cours, sérialisés en JSON ; `None` quand le registre est
    /// illisible (verrou empoisonné), avec une trace `warn` à message fixe.
    fn run_handles(&self) -> Option<Vec<serde_json::Value>> {
        handles_of(self.deps.registry.records())
    }

    /// Restaure les collections de délégation depuis l'état relu par `restore_session`, **tout ou
    /// rien** : le contenu de `state` est d'abord validé sans rien toucher, puis les trois
    /// collections ne sont remplacées que si tout est valide. Un contenu absent se lit comme un
    /// ensemble vide ; un contenu invalide refuse tout et laisse les collections telles qu'elles
    /// étaient. Les minuteurs remplacés tirent leurs échéances manquées une fois, et un run non
    /// terminé produit l'événement de fin « interrompu » référençant sa session.
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) à message fixe, sans contenu, pour
    /// un contenu persisté mal formé (watcher qui ne compile pas, minuteur illisible, handle de run
    /// illisible) ; [`LymailleError::Store`] (`MRD-LYMAILLE-009`) à message fixe pour un verrou
    /// interne empoisonné.
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn restore(&self, state: &SessionState, now: Timestamp) -> Result<(), LymailleError> {
        // 1. Valider sans rien toucher : un refus laisse les trois collections telles qu'elles
        //    étaient.
        let _validated_watchers = WatcherSet::from_values(state.watchers())
            .map_err(|_error| LymailleError::InvalidDefinition(INVALID_PERSISTED_CONTENT.to_owned()))?;
        // Les minuteurs sont validés **entièrement** (forme, identifiants vides ou dupliqués) sur
        // une source jetable que rien n'écoute : `restore_values` la remplit puis elle est
        // abandonnée, la vraie n'est pas touchée.
        TimerSource::new()
            .restore_values(state.timers(), now)
            .map_err(|_error| LymailleError::InvalidDefinition(INVALID_PERSISTED_CONTENT.to_owned()))?;
        let mut records: Vec<RunRecord> = Vec::with_capacity(state.run_handles().len());
        let mut seen: Vec<String> = Vec::new();
        for value in state.run_handles() {
            let record: RunRecord = serde_json::from_value(value.clone())
                .map_err(|_error| LymailleError::InvalidDefinition(INVALID_PERSISTED_CONTENT.to_owned()))?;
            let id = record.run().as_str().to_owned();
            if seen.contains(&id) {
                return Err(LymailleError::InvalidDefinition(
                    INVALID_PERSISTED_CONTENT.to_owned(),
                ));
            }
            seen.push(id);
            records.push(record);
        }
        // 2. Remplacer. Les runs d'abord : c'est la seule collection que miryad ne peut pas
        //    valider d'avance (le registre refuse un sous-agent qui n'est plus déclaré, par
        //    exemple après l'édition de la définition de l'agent) ; s'il refuse, rien d'autre n'a
        //    été touché. Les minuteurs et les watchers ont été validés en entier à l'étape 1 :
        //    leur remplacement ne peut plus échouer (hors verrou empoisonné).
        self.deps
            .registry
            .restore(records)
            .map_err(|error| map_restore_error(&error))?;
        self.deps
            .timers
            .restore_values(state.timers(), now)
            .map_err(|error| map_restore_error(&error))?;
        self.deps
            .watchers
            .restore_from(state.watchers())
            .map_err(|error| map_restore_error(&error))?;
        Ok(())
    }

    /// Le concentrateur d'événements de la session — accesseur de production, lu par le doublon
    /// de la source `workspace` du montage interactif (`../interactive/assemble.sdd`, `Must`
    /// (c2) (iii), lot 9 run W3).
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn hub(&self) -> Arc<EventHub> {
        Arc::clone(&self.deps.hub)
    }

    /// L'ensemble des watchers de la session — accesseur de production, lu par le montage du
    /// module `watch` de `../interactive/assemble.sdd` (`Must` (c2), lot 9 run W).
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn watchers(&self) -> Arc<WatcherSet> {
        Arc::clone(&self.deps.watchers)
    }

    /// La source des minuteurs de la session — accesseur de production, lu par le montage du
    /// module `watch` de `../interactive/assemble.sdd` (`Must` (c2), lot 9 run W).
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn timers(&self) -> Arc<TimerSource> {
        Arc::clone(&self.deps.timers)
    }

    /// Le registre des runs de sous-agents de la session (pour l'assemblage du tour).
    #[must_use]
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn registry(&self) -> Arc<RunRegistry<L>> {
        Arc::clone(&self.deps.registry)
    }

    /// Le limiteur de requêtes de la session (pour l'assemblage du tour).
    #[must_use]
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn limiter(&self) -> Arc<InferenceLimiter> {
        Arc::clone(&self.deps.limiter)
    }

    /// La boîte des messages injectés (clone : les clones partagent la même file).
    #[must_use]
    // Allow conservé : consommateur l'assemblage interactif, gatingué `workflow` ; sous
    // `lymaille` seule, aucun appelant de production. ./delegation.sdd.
    #[allow(dead_code)]
    pub(crate) fn inbox(&self) -> UserInbox {
        self.deps.inbox.clone()
    }
}

/// Mappe une cause interne de `lymaille` sur l'erreur de l'hôte : un verrou empoisonné est une
/// erreur de stockage à message fixe ; les autres causes (draguées par une source d'événements
/// enregistrée) portent aussi un message fixe, sans contenu.
fn map_delegation_error(error: &DelegationError) -> LymailleError {
    match error {
        DelegationError::Poisoned => {
            LymailleError::Store("delegation driver: internal lock poisoned".to_owned())
        }
        _ => LymailleError::Store("delegation driver: delegation step failed".to_owned()),
    }
}

/// Message fixe d'un contenu persisté refusé à la restauration : jamais le contenu lui-même
/// (watcher, minuteur ou handle de run fautif).
const INVALID_PERSISTED_CONTENT: &str = "delegation driver: invalid persisted delegation content";

/// Mappe une cause interne de `lymaille` pendant la restauration : un verrou empoisonné est une
/// erreur de stockage à message fixe ; les autres causes (un run persisté refusé par le registre)
/// sont des définitions invalides à message fixe, sans contenu.
fn map_restore_error(error: &DelegationError) -> LymailleError {
    match error {
        DelegationError::Poisoned => map_delegation_error(error),
        _ => LymailleError::InvalidDefinition(INVALID_PERSISTED_CONTENT.to_owned()),
    }
}

/// Les handles de runs à persister : `Some` de leur forme JSON quand le registre se lit, `None`
/// quand il est illisible (verrou empoisonné), avec une trace `warn` à message fixe. Un registre
/// illisible ne devient jamais une liste vide : les handles de l'état restent intacts à la
/// sauvegarde (`./store.sdd`). Fonction pure, appelée avec le résultat de `RunRegistry::records`.
fn handles_of(records: DelegationResult<Vec<RunRecord>>) -> Option<Vec<serde_json::Value>> {
    match records {
        // La sérialisation d'un `RunRecord` ne peut pas échouer : ses champs sont des textes et
        // des identifiants.
        Ok(records) => Some(
            records
                .iter()
                .map(|record| serde_json::to_value(record).unwrap_or_default())
                .collect(),
        ),
        Err(_error) => {
            tracing::warn!("lymaille driver: run records unreadable, run handles left untouched");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
    use std::task::{Context, Poll, Waker};

    use serde_json::json;

    use ::lymaille::{
        AgentRef, CancelHandle, DelegationError, DelegationResult, EventHub, EventKind, EventSink,
        InferenceLimiter, LaunchRequest, LocalCounter, ManualClock, McpNotification, NullSink, RecordingSink,
        Redactor, RequestCounter, RunId, RunRecord, RunRegistry, SessionId, SessionState, SubagentLauncher,
        SubagentOutcome, SubagentStatus, Timer, TimerSource, Timestamp, UserInbox, Watcher, WatcherAction,
        WatcherSet,
    };

    use crate::lymaille::driver::guard::AutoTurn;
    use crate::lymaille::driver::limits::DelegationLimits;
    use crate::lymaille::driver::pump::{McpPump, NotificationSource};
    use crate::lymaille::error::LymailleError;

    use super::{DelegationDriver, DriverDeps, DriverValues};

    /// Instant de référence des scénarios (millisecondes depuis l'époque).
    const T0: u64 = 1_000_000;

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn session_id() -> SessionId {
        SessionId::new("session-principale").expect("l'identifiant de test est valide")
    }

    /// Lanceur factice : son run ne se termine qu'à l'annulation ; le registre le conclut
    /// « annulé » (un run annulé par son appelant se conclut annulé, quel que soit ce que rend
    /// le lanceur).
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

    /// Compteur de requêtes factice : le test contrôle `in_flight` de l'extérieur, comme le
    /// compteur partagé entre processus que prévoit le trait.
    struct FakeCounter(AtomicU64);

    impl FakeCounter {
        fn new(in_flight: u64) -> Self {
            Self(AtomicU64::new(in_flight))
        }

        fn set(&self, in_flight: u64) {
            self.0.store(in_flight, AtomicOrdering::SeqCst);
        }
    }

    impl RequestCounter for FakeCounter {
        fn in_flight(&self) -> u64 {
            self.0.load(AtomicOrdering::SeqCst)
        }

        fn acquired(&self) {
            self.0.fetch_add(1, AtomicOrdering::SeqCst);
        }

        fn released(&self) {
            self.0.fetch_sub(1, AtomicOrdering::SeqCst);
        }
    }

    /// Source MCP factice à file préprogrammée (le décor de ./pump.sdd).
    struct FakeSource {
        queue: Mutex<VecDeque<McpNotification>>,
    }

    impl FakeSource {
        fn new(notifications: Vec<McpNotification>) -> Self {
            Self {
                queue: Mutex::new(VecDeque::from(notifications)),
            }
        }
    }

    impl NotificationSource for FakeSource {
        fn try_next(&self) -> Option<McpNotification> {
            self.queue.lock().expect("test mutex is not poisoned").pop_front()
        }
    }

    /// Le registre des runs d'un lanceur factice, sur un concentrateur neuf, dont les événements
    /// vont au puits `sink`.
    fn registry_with_sink(
        hub: &Arc<EventHub>,
        launcher: Arc<NeverEndingLauncher>,
        sink: Arc<dyn EventSink>,
    ) -> Arc<RunRegistry<NeverEndingLauncher>> {
        let mut declared = BTreeMap::new();
        declared.insert("worker".to_owned(), (json!({"type": "object"}), 0));
        Arc::new(
            RunRegistry::new(
                launcher,
                declared,
                sink,
                Arc::new(ManualClock::new(at(0))),
                Arc::clone(hub),
                session_id(),
            )
            .expect("le registre se construit sur un schéma valide"),
        )
    }

    /// Les dépendances complètes d'un pilote : concentrateur neuf, watchers vides, minuteurs
    /// vides, pompe sans source, bornes par défaut.
    fn deps() -> DriverDeps<NeverEndingLauncher> {
        deps_on(Arc::new(NullSink::new()))
    }

    /// Les dépendances complètes d'un pilote dont le registre enregistre ses événements de run
    /// dans `sink` (pour observer l'événement « interrompu » d'une restauration).
    fn deps_on(sink: Arc<dyn EventSink>) -> DriverDeps<NeverEndingLauncher> {
        let hub = Arc::new(EventHub::new());
        DriverDeps {
            registry: registry_with_sink(&hub, Arc::new(NeverEndingLauncher), sink),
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

    /// Un état de session neuf, portant aucune délégation.
    fn state() -> SessionState {
        SessionState::new(
            session_id(),
            AgentRef::new("agent-test", "empreinte-test"),
            "ctx-test",
            BTreeMap::new(),
            at(0),
        )
    }

    /// Le même puits, vu comme trait objet : la coercion `Arc<RecordingSink>` →
    /// `Arc<dyn EventSink>` se fait ici, sur un type déjà fixé.
    fn as_sink(sink: &Arc<RecordingSink>) -> Arc<dyn EventSink> {
        let concrete: Arc<RecordingSink> = Arc::clone(sink);
        concrete
    }

    /// Construit le pilote d'un test : la construction ne peut échouer que sur des bornes
    /// invalides, que ces tests ne construisent pas (ou alors ils l'exigent eux-mêmes).
    fn build_driver(deps: DriverDeps<NeverEndingLauncher>) -> DelegationDriver<NeverEndingLauncher> {
        match DelegationDriver::new(deps) {
            Ok(driver) => driver,
            Err(error) => panic!("un pilote neuf se construit : {error}"),
        }
    }

    // Scenario: un pilote neuf n'est pas armé
    #[test]
    fn a_fresh_driver_is_not_armed() {
        let deps = deps();
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let driver = build_driver(deps);
        assert!(
            !driver.is_armed(),
            "un pilote sans watcher, sans minuteur et sans run n'est pas armé"
        );

        let watcher = Watcher::new(
            "w1",
            "mcp",
            "true",
            WatcherAction::Inject("pods prêts".to_owned()),
        )
        .expect("le prédicat compile");
        watchers.add(watcher).expect("le watcher s'ajoute");
        assert!(driver.is_armed(), "un watcher armé arme le pilote");
        assert!(watchers.remove("w1"), "le watcher se retire");
        assert!(!driver.is_armed(), "retiré, le watcher ne arme plus le pilote");

        timers
            .add(Timer::deadline("t1", at(T0 + 60_000)))
            .expect("le minuteur s'ajoute");
        assert!(driver.is_armed(), "un minuteur d'échéance arme le pilote");
        assert!(
            timers.remove("t1").expect("le minuteur se retire"),
            "le minuteur se retire"
        );
        assert!(!driver.is_armed(), "retiré, le minuteur ne arme plus le pilote");
    }

    // Scenario: un run en cours arme le pilote
    #[tokio::test]
    async fn a_running_run_arms_the_driver() {
        let deps = deps();
        let registry = Arc::clone(&deps.registry);
        let driver = build_driver(deps);
        assert!(!driver.is_armed(), "le départ est neutre");

        let handle = registry
            .start("worker", "tâche de test", &CancelHandle::new(), None)
            .expect("le run démarre");
        assert!(driver.is_armed(), "un run en cours arme le pilote");

        registry.cancel(handle.run()).expect("l'annulation passe");
        let outcome = registry.wait(handle.run()).await.expect("le run se conclut");
        assert_eq!(
            outcome.status(),
            SubagentStatus::Cancelled,
            "le run annulé se conclut annulé"
        );
        assert!(!driver.is_armed(), "un run terminé ne arme plus le pilote");
    }

    // Scenario: les valeurs persistées portent les trois collections
    #[tokio::test]
    async fn persisted_values_carry_the_three_collections() {
        let deps = deps();
        let registry = Arc::clone(&deps.registry);
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let driver = build_driver(deps);

        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        timers
            .add(Timer::deadline("t1", at(T0 + 60_000)))
            .expect("le minuteur s'ajoute");
        let _handle = registry
            .start("worker", "tâche de test", &CancelHandle::new(), None)
            .expect("le run démarre");

        let values = driver.values();
        assert!(
            !values.watchers.is_empty(),
            "le watcher est porté par les valeurs persistées"
        );
        assert!(
            !values.timers.is_empty(),
            "le minuteur est porté par les valeurs persistées"
        );
        let handles = values
            .run_handles
            .as_ref()
            .expect("le registre est lisible : les handles sont portés");
        assert!(
            !handles.is_empty(),
            "le run en cours est porté par les valeurs persistées"
        );

        let again = driver.values();
        assert_eq!(
            values, again,
            "deux appels consécutifs sans changement rendent des valeurs égales"
        );
    }

    // Case « values() sur un registre illisible » (ajoutée le 2026-12-06, DSD `FR-4`) : le
    // `Debug` des valeurs persistées compte un registre illisible (`None`) à zéro, jamais son
    // contenu.
    #[test]
    fn the_debug_of_driver_values_counts_an_unreadable_registry_to_zero() {
        let values = DriverValues {
            watchers: vec![],
            timers: vec![],
            run_handles: None,
        };
        let debug = format!("{values:?}");
        assert!(
            debug.contains("run_handle_count: 0"),
            "un registre illisible compte à zéro : {debug}"
        );
    }

    // Scenario: values() sur un registre illisible (case ajoutée le 2026-12-06, DSD `FR-4`) :
    // `run_handles` vaut `None` quand `RunRegistry::records()` échoue (verrou empoisonné) —
    // jamais une liste vide qui ferait écrire à ./store.sdd un état sans handle. Le verrou du
    // registre est privé à `lymaille` et jamais tenu pendant du code hôte : l'échec ne se provoque
    // pas depuis ici ; la décision est donc une fonction pure, `handles_of`, appelée avec le
    // résultat de `records()` et testée directement avec une erreur.
    #[test]
    fn values_on_an_unreadable_registry_reports_none() {
        // Le registre illisible : `None`, jamais une liste vide.
        assert_eq!(
            super::handles_of(Err(DelegationError::Poisoned)),
            None,
            "un registre illisible rend None"
        );
        // Un registre lisible sans run : `Some(vide)` — la distinction qu'exploite ./store.sdd.
        assert_eq!(
            super::handles_of(Ok(Vec::new())),
            Some(Vec::new()),
            "un registre lisible sans run rend Some(vide)"
        );
        // Et le pilote lui-même rend `Some` quand son registre se lit.
        let driver = build_driver(deps());
        assert_eq!(
            driver.values().run_handles,
            Some(Vec::new()),
            "un pilote au registre lisible rend Some(vide)"
        );
    }

    // Scenario: des limites invalides sont refusées à la construction
    #[test]
    fn invalid_limits_are_refused_at_construction() {
        let mut deps = deps();
        deps.limits.max_pinned_sessions = 0;
        let error = match DelegationDriver::new(deps) {
            Ok(_driver) => panic!("des bornes invalides sont refusées"),
            Err(error) => error,
        };
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        let message = error.to_string();
        assert!(
            message.starts_with("MRD-LYMAILLE-004"),
            "le refus porte le code MRD-LYMAILLE-004 : {message}"
        );
        assert!(
            message.contains("max_pinned_sessions"),
            "le refus nomme le champ fautif : {message}"
        );
    }

    // Scenario: l'avance suit l'ordre du contrat
    #[test]
    fn the_advance_follows_the_contract_order() {
        // Le limiteur : une place, déjà prise de l'extérieur. La demande mise en file ne peut
        // être accordée que par l'avance du limiteur (`InferenceLimiter::tick`) — c'est
        // l'effet observable de sa première avance du contrat.
        let fake = Arc::new(FakeCounter::new(1));
        let counter: Arc<dyn RequestCounter> = fake.clone();
        let limiter = Arc::new(InferenceLimiter::new(
            NonZeroU64::new(1).expect("la limite de test est non nulle"),
            counter,
        ));
        let mut waiting = Box::pin(limiter.acquire());
        let mut context = Context::from_waker(Waker::noop());
        assert!(
            waiting.as_mut().poll(&mut context).is_pending(),
            "la place est prise de l'extérieur : la demande attend, aucune avance ne l'a accordée"
        );

        let mut deps = deps();
        deps.limiter = Arc::clone(&limiter);

        // La pompe MCP : une notification prête, dont les paramètres sont masqués par le
        // Redactor qui connaît le secret.
        let mut redactor = Redactor::new();
        redactor
            .add_secret("secret-123")
            .expect("le secret de test a la longueur requise");
        let source = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-test",
            "notifications/resources/updated",
            json!({"leak": "secret-123"}),
        )]));
        deps.pump = McpPump::new(vec![source], Arc::new(redactor));

        // Les watchers : celui de la source `mcp` voit l'événement MCP — son prédicat ne passe
        // que sur la valeur masquée —, celui de la source `timer` voit le minuteur.
        deps.watchers
            .add(
                Watcher::new(
                    "w-mcp",
                    "mcp",
                    "event.data.params.leak == \"*redacted secret*\"",
                    WatcherAction::Inject("pods prêts".to_owned()),
                )
                .expect("le prédicat MCP compile"),
            )
            .expect("le watcher MCP s'ajoute");
        deps.watchers
            .add(
                Watcher::new(
                    "w-timer",
                    "timer",
                    "true",
                    WatcherAction::Inject("échéance atteinte".to_owned()),
                )
                .expect("le prédicat minuteur compile"),
            )
            .expect("le watcher minuteur s'ajoute");

        // Le minuteur, déjà échu à l'instant de l'avance.
        let now = at(T0 + 10_000);
        deps.timers
            .add(Timer::deadline("t1", at(T0 + 9_000)))
            .expect("le minuteur s'ajoute");

        // La place libérée de l'extérieur n'est rendue qu'à l'avance du limiteur.
        fake.set(0);

        let driver = build_driver(deps);
        let report = driver.tick(now, false).expect("l'avance se joue");
        assert!(
            report.failures.is_empty(),
            "aucun prédicat n'échoue : {:?}",
            report.failures
        );

        // 1. Le limiteur a avancé : la demande en file a reçu sa place pendant l'avance.
        assert!(
            matches!(waiting.as_mut().poll(&mut context), Poll::Ready(_permit)),
            "le limiteur a avancé pendant l'avance : la demande en file reçoit sa place"
        );

        // 2-4. Le minuteur a tiré son événement, la notification MCP a été livrée, et les
        // watchers ont été évalués sur les deux événements de la même avance.
        let inbox_text = format!("{:?}", driver.inbox());
        assert!(
            inbox_text.contains("pods prêts"),
            "le watcher de la source mcp voit l'événement MCP : {inbox_text}"
        );
        assert!(
            inbox_text.contains("échéance atteinte"),
            "le watcher de la source timer voit l'événement du minuteur : {inbox_text}"
        );
        assert!(
            !inbox_text.contains("secret-123"),
            "le contenu de la notification MCP n'entre pas dans la boîte : {inbox_text}"
        );
    }

    // Scenario: Inject va à la boîte avec le texte fixe, jamais le contenu
    #[test]
    fn inject_goes_to_the_inbox_with_the_fixed_text_never_the_content() {
        let mut deps = deps();
        // Le Redactor ne connaît pas le secret : le contenu de la notification traverse le
        // concentrateur nu — la boîte ne doit recevoir que le texte fixe du watcher.
        let source = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-test",
            "notifications/resources/updated",
            json!({"leak": "secret-123"}),
        )]));
        deps.pump = McpPump::new(vec![source], Arc::new(Redactor::new()));

        deps.watchers
            .add(
                Watcher::new(
                    "w1",
                    "mcp",
                    "true",
                    WatcherAction::Inject("pods prêts".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");

        let driver = build_driver(deps);
        let report = driver.tick(at(T0), false).expect("l'avance se joue");
        assert!(report.failures.is_empty(), "aucun prédicat n'échoue");

        let inbox_text = format!("{:?}", driver.inbox());
        assert!(
            inbox_text.contains("pods prêts"),
            "la boîte reçoit le texte fixe du watcher : {inbox_text}"
        );
        assert!(
            !inbox_text.contains("secret-123"),
            "la boîte ne contient le contenu de l'événement nulle part : {inbox_text}"
        );
    }

    // Scenario: un prédicat qui échoue est signalé sans effet de bord
    #[test]
    fn a_failing_predicate_is_reported_without_side_effect() {
        let deps = deps();
        // Le prédicat appelle une fonction que le moteur isolé ne présente pas : la
        // souscription compile (elle est acceptée) mais l'évaluation échoue.
        deps.watchers
            .add(
                Watcher::new(
                    "w-bad",
                    "mcp",
                    "forbidden()",
                    WatcherAction::Inject("jamais injecté".to_owned()),
                )
                .expect("la souscription est acceptée"),
            )
            .expect("le watcher s'ajoute");

        // L'événement est livré directement au concentrateur : le test éprouve l'évaluation
        // seule, sans pompe ni minuteur.
        deps.hub
            .notify("mcp", "x", json!({}), at(T0))
            .expect("la notification est reçue par le concentrateur");

        let driver = build_driver(deps);
        let report = driver.tick(at(T0), false).expect("l'avance se joue");

        assert_eq!(
            report.failures,
            vec!["w-bad".to_owned()],
            "le watcher dont le prédicat échoue est nommé"
        );
        assert!(
            report.auto_turn.is_none(),
            "aucun prédicat n'accepte l'événement : la garde n'a rien à démarrer"
        );
        assert!(report.disarmed.is_empty(), "personne n'est désarmé");
        let inbox_text = format!("{:?}", driver.inbox());
        assert!(
            !inbox_text.contains("jamais injecté"),
            "la boîte est vide : aucun Inject n'a eu lieu : {inbox_text}"
        );
    }

    // Scenario: un LaunchTurn devient un tour automatique unique
    #[test]
    fn a_launch_turn_becomes_a_single_auto_turn() {
        let deps = deps();
        deps.watchers
            .add(
                Watcher::new(
                    "w1",
                    "timer",
                    "true",
                    WatcherAction::LaunchTurn("relance un".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        deps.watchers
            .add(
                Watcher::new(
                    "w2",
                    "timer",
                    "true",
                    WatcherAction::LaunchTurn("relance deux".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        // Deux minuteurs échoient au même tick : leurs deux événements déclenchent les deux
        // watchers dans le même ordre d'insertion.
        deps.timers
            .add(Timer::deadline("t1", at(T0)))
            .expect("le minuteur s'ajoute");
        deps.timers
            .add(Timer::deadline("t2", at(T0)))
            .expect("le minuteur s'ajoute");

        let driver = build_driver(deps);

        // Le `Debug` des valeurs persistées ne montre que des comptes, jamais le contenu.
        let debug = format!("{:?}", driver.values());
        assert!(
            debug.contains("watcher_count"),
            "le Debug de DriverValues ne montre que des comptes : {debug}"
        );
        assert!(
            !debug.contains("relance"),
            "le Debug de DriverValues ne montre aucun contenu persisté : {debug}"
        );

        let report = driver.tick(at(T0), false).expect("l'avance se joue");
        assert_eq!(
            report.auto_turn,
            Some(AutoTurn {
                text: "relance un\nrelance deux".to_owned(),
                watchers: vec!["w1".to_owned(), "w2".to_owned()],
            }),
            "les deux demandes fusionnent en un seul tour automatique, dans l'ordre d'arrivée"
        );
        assert!(report.disarmed.is_empty(), "personne n'est désarmé");
    }

    // Scenario: un tour actif diffère le LaunchTurn
    #[test]
    fn an_active_turn_defers_the_launch_turn() {
        let deps = deps();
        deps.watchers
            .add(
                Watcher::new(
                    "w1",
                    "timer",
                    "true",
                    WatcherAction::LaunchTurn("relance".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        deps.timers
            .add(Timer::deadline("t1", at(T0)))
            .expect("le minuteur s'ajoute");

        let driver = build_driver(deps);

        let first = driver.tick(at(T0), true).expect("l'avance se joue");
        assert!(
            first.auto_turn.is_none(),
            "un tour actif n'est ni interrompu ni doublé : la demande est différée"
        );

        // Seconde avance, sans nouvelle demande : la demande différée démarre quand même —
        // c'est pour cela que la garde est offerte à chaque avance, même vide.
        let second = driver.tick(at(T0 + 10_000), false).expect("l'avance se joue");
        assert_eq!(
            second.auto_turn,
            Some(AutoTurn {
                text: "relance".to_owned(),
                watchers: vec!["w1".to_owned()],
            }),
            "la demande différée démarre à l'avance suivante, même sans nouvelle demande"
        );
    }

    // Scenario: le plafond horaire désarme et retire le watcher
    #[test]
    fn the_hourly_cap_disarms_and_removes_the_watcher() {
        let mut deps = deps();
        deps.limits.auto_turns_per_hour = 1;
        deps.watchers
            .add(
                Watcher::new(
                    "w1",
                    "timer",
                    "true",
                    WatcherAction::LaunchTurn("relance".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        deps.timers
            .add(Timer::deadline("t1", at(T0)))
            .expect("le minuteur s'ajoute");

        let timers = Arc::clone(&deps.timers);
        let watchers = Arc::clone(&deps.watchers);
        let driver = build_driver(deps);

        let first = driver.tick(at(T0), false).expect("l'avance se joue");
        assert!(
            first.auto_turn.is_some(),
            "le premier tour démarre : le plafond horaire n'est pas encore atteint"
        );

        // Le watcher se redéclenche : un second minuteur échu peu après.
        timers
            .add(Timer::deadline("t2", at(T0 + 1_000)))
            .expect("le minuteur s'ajoute");
        let second = driver.tick(at(T0 + 1_000), false).expect("l'avance se joue");
        assert!(
            second.auto_turn.is_none(),
            "le plafond horaire atteint ne démarre rien"
        );
        assert_eq!(
            second.disarmed,
            vec!["w1".to_owned()],
            "le watcher demandeur est désarmé au lieu d'être retenté"
        );
        assert!(
            watchers.watchers().is_empty(),
            "le watcher désarmé est retiré du WatcherSet par le pilote"
        );
    }

    // Scenario: un watcher de tour restauré est désarmé quand l'hôte refuse les tours
    // automatiques (lot 9, run W2, 2026-12-09, DSD `DEC-9`) : l'interrupteur de l'hôte fait foi
    // sur ce qu'une session persistée a gardé — aucun `launch` n'atteint la garde, le watcher de
    // tour est retiré du `WatcherSet` et nommé dans `disarmed`, le watcher `Inject` n'est pas
    // concerné ; avec l'interrupteur à vrai, le même scénario démarre un tour.
    #[test]
    fn a_restored_turn_watcher_is_disarmed_when_the_host_refuses_auto_turns() {
        let deps_refus = deps();
        let watchers = Arc::clone(&deps_refus.watchers);
        watchers
            .add(
                Watcher::new(
                    "w-turn",
                    "mcp",
                    "true",
                    WatcherAction::LaunchTurn("relance".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        watchers
            .add(
                Watcher::new(
                    "w-inject",
                    "mcp",
                    "true",
                    WatcherAction::Inject("pods prêts".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        // L'événement qui accepte les deux watchers, livré directement au concentrateur.
        deps_refus
            .hub
            .notify("mcp", "x", json!({}), at(T0))
            .expect("la notification est reçue par le concentrateur");

        let driver = build_driver(deps_refus);
        driver.set_turn_launch_allowed(false);
        let report = driver.tick(at(T0), false).expect("l'avance se joue");
        assert!(
            report.auto_turn.is_none(),
            "l'interrupteur refusant les tours, aucun tour n'est demandé"
        );
        assert_eq!(
            report.disarmed,
            vec!["w-turn".to_owned()],
            "le watcher de tour est désarmé, seul"
        );
        let restants: Vec<String> = {
            let todos = watchers.watchers();
            todos.iter().map(|watcher| watcher.id().to_owned()).collect()
        };
        assert_eq!(
            restants,
            vec!["w-inject".to_owned()],
            "le `WatcherSet` ne porte plus que le watcher `Inject`"
        );
        let inbox_text = format!("{:?}", driver.inbox());
        assert!(
            inbox_text.contains("pods prêts"),
            "la notification `Inject` est versée dans la boîte : {inbox_text}"
        );

        // Avec l'interrupteur rendu à vrai, le même scénario démarre un tour.
        let deps_verite = deps();
        let watchers_verite = Arc::clone(&deps_verite.watchers);
        watchers_verite
            .add(
                Watcher::new(
                    "w-turn",
                    "mcp",
                    "true",
                    WatcherAction::LaunchTurn("relance".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        watchers_verite
            .add(
                Watcher::new(
                    "w-inject",
                    "mcp",
                    "true",
                    WatcherAction::Inject("pods prêts".to_owned()),
                )
                .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        deps_verite
            .hub
            .notify("mcp", "x", json!({}), at(T0))
            .expect("la notification est reçue par le concentrateur");
        let driver_verite = build_driver(deps_verite);
        driver_verite.set_turn_launch_allowed(true);
        let report_verite = driver_verite.tick(at(T0), false).expect("l'avance se joue");
        assert!(
            report_verite.auto_turn.is_some(),
            "avec l'interrupteur à vrai, le watcher de tour démarre un tour"
        );
    }

    // Scenario: une restauration valide remplace tout
    #[tokio::test]
    async fn a_valid_restore_replaces_everything() {
        let sink = Arc::new(RecordingSink::new());
        let deps = deps_on(as_sink(&sink));
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let registry = Arc::clone(&deps.registry);
        let source = build_driver(deps);

        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        // Une échéance déjà passée d'une minute à l'instant de la restauration.
        timers
            .add(Timer::deadline("t1", at(T0)))
            .expect("le minuteur s'ajoute");
        let handle = registry
            .start("worker", "tâche de test", &CancelHandle::new(), None)
            .expect("le run démarre");
        let values = source.values();
        let handles = values
            .run_handles
            .as_ref()
            .expect("le registre est lisible : les handles sont portés");
        let record: RunRecord = serde_json::from_value(
            handles
                .first()
                .expect("le run en cours est porté par les valeurs persistées")
                .clone(),
        )
        .expect("le handle de run se désérialise");

        let mut state = state();
        state.set_watchers(values.watchers.clone());
        state.set_timers(values.timers.clone());
        state.set_run_handles(
            values
                .run_handles
                .clone()
                .expect("le registre est lisible : les handles sont portés"),
        );

        // La cible : un pilote neuf, dont le registre enregistre ses événements de run.
        let target_sink = Arc::new(RecordingSink::new());
        let target = build_driver(deps_on(as_sink(&target_sink)));

        target
            .restore(&state, at(T0 + 60_000))
            .expect("la restauration valide réussit");

        // Les watchers sont ceux de l'état.
        assert_eq!(
            target.watchers().to_values(),
            values.watchers,
            "les watchers restaurés sont ceux de l'état"
        );
        // Le minuteur échu a tiré son événement, une seule fois : il atteint le concentrateur
        // par la source que la construction a rattachée.
        let timer_events: Vec<_> = target
            .hub()
            .poll()
            .expect("le concentrateur se draine")
            .into_iter()
            .filter(|event| event.source() == "timer")
            .collect();
        assert_eq!(
            timer_events.len(),
            1,
            "le minuteur échu tire un événement, une fois"
        );
        let again: Vec<_> = target
            .hub()
            .poll()
            .expect("le concentrateur se draine")
            .into_iter()
            .filter(|event| event.source() == "timer")
            .collect();
        assert!(
            again.is_empty(),
            "l'échéance manquée ne se repasse pas : {again:?}"
        );
        // Le run non terminé a produit l'événement « interrompu » référençant sa session.
        let interrupted: Vec<_> = target_sink
            .events()
            .into_iter()
            .filter(|event| matches!(event.kind, EventKind::RunInterrupted { .. }))
            .collect();
        assert_eq!(
            interrupted.len(),
            1,
            "le run non terminé produit l'événement « interrompu »"
        );
        match interrupted.first().map(|event| &event.kind) {
            Some(EventKind::RunInterrupted { run, session }) => {
                assert_eq!(
                    run.as_str(),
                    handle.run().as_str(),
                    "l'événement nomme le run interrompu"
                );
                assert_eq!(
                    session.as_str(),
                    record.session().as_str(),
                    "l'événement référence la session du sous-agent"
                );
            }
            _ => panic!("l'événement filtré est un RunInterrupted"),
        }
    }

    // Scenario: un contenu invalide ne touche rien
    #[test]
    fn an_invalid_content_touches_nothing() {
        let deps = deps();
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let driver = build_driver(deps);

        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        timers
            .add(Timer::deadline("t1", at(T0 + 600_000)))
            .expect("le minuteur s'ajoute");

        let mut state = state();
        state.set_watchers(vec![json!({
            "id": "w2",
            "source": "timer",
            "predicate": "true",
            "action": {"kind": "inject", "text": "autre"},
        })]);
        // Minuteur mal formé : pas de schedule.
        state.set_timers(vec![json!({"id": "t2"})]);

        let error = match driver.restore(&state, at(T0)) {
            Ok(()) => panic!("un contenu invalide est refusé"),
            Err(error) => error,
        };
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        assert!(
            error.to_string().starts_with("MRD-LYMAILLE-004"),
            "le refus porte le code MRD-LYMAILLE-004 : {error}"
        );
        assert!(
            !error.to_string().contains("t2"),
            "le message du refus est fixe, sans contenu : {error}"
        );
        // w1 est toujours là, les minuteurs et les runs inchangés.
        assert!(
            watchers.watchers().iter().any(|watcher| watcher.id() == "w1"),
            "le watcher w1 est toujours là"
        );
        assert_eq!(
            timers.to_values().len(),
            1,
            "les minuteurs sont inchangés : t1 seul"
        );
        assert_eq!(
            driver.values().run_handles,
            Some(Vec::new()),
            "les runs sont inchangés : aucun, le registre reste lisible"
        );
    }

    // Scenario: un watcher dont le prédicat ne compile pas ne touche rien non plus
    #[test]
    fn a_watcher_with_an_uncompilable_predicate_touches_nothing() {
        let deps = deps();
        let timers = Arc::clone(&deps.timers);
        let driver = build_driver(deps);

        timers
            .add(Timer::deadline("t-old", at(T0 + 600_000)))
            .expect("le minuteur s'ajoute");

        let mut state = state();
        // Watcher dont le prédicat ne compile pas comme expression.
        state.set_watchers(vec![json!({
            "id": "w-bad",
            "source": "timer",
            "predicate": "1 +",
            "action": {"kind": "inject", "text": "jamais"},
        })]);
        // Minuteur valide, sérialisé dans sa forme persistée.
        state.set_timers(vec![
            serde_json::to_value(Timer::deadline("t-new", at(T0 + 600_000)))
                .expect("la sérialisation d'un minuteur ne peut pas échouer"),
        ]);

        let error = match driver.restore(&state, at(T0)) {
            Ok(()) => panic!("un prédicat qui ne compile pas est refusé"),
            Err(error) => error,
        };
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        assert_eq!(
            timers.to_values().len(),
            1,
            "les minuteurs sont restés ce qu'ils étaient : t-old seul"
        );
    }

    // Scenario: un run dont le sous-agent n'est plus déclaré ne touche à rien (ajouté à la
    // validation du run B, DSD `FR-4` : « tout ou rien »)
    #[test]
    fn a_run_of_an_undeclared_subagent_touches_nothing() {
        let deps = deps();
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let driver = build_driver(deps);
        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        timers
            .add(Timer::deadline("t1", at(T0 + 600_000)))
            .expect("le minuteur s'ajoute");

        // Un état valide pour les watchers et les minuteurs, dont le run vise un sous-agent que
        // le registre ne déclare pas.
        let mut state = state();
        state.set_watchers(vec![json!({
            "id": "w2",
            "source": "timer",
            "predicate": "true",
            "action": {"kind": "inject", "text": "autre"},
        })]);
        state.set_timers(vec![
            serde_json::to_value(Timer::deadline("t2", at(T0 + 1_000))).expect("le minuteur se sérialise"),
        ]);
        let source = RunRecord::new(
            RunId::new("run-fantome").expect("un identifiant de run valide"),
            "fantome".to_owned(),
            SessionId::new("s-fantome").expect("un identifiant de session valide"),
        );
        state.set_run_handles(vec![
            serde_json::to_value(source).expect("le handle de run se sérialise"),
        ]);

        let error = match driver.restore(&state, at(T0)) {
            Ok(()) => panic!("un run de sous-agent non déclaré est refusé"),
            Err(error) => error,
        };
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        assert!(
            !error.to_string().contains("fantome"),
            "le message du refus est fixe, sans contenu : {error}"
        );
        assert!(
            watchers.watchers().iter().any(|watcher| watcher.id() == "w1"),
            "le watcher w1 est toujours là, w2 n'a pas remplacé"
        );
        assert!(
            !watchers.watchers().iter().any(|watcher| watcher.id() == "w2"),
            "w2 n'est pas entré"
        );
        assert_eq!(
            timers.to_values().len(),
            1,
            "les minuteurs sont inchangés : t1 seul"
        );
    }

    // Scenario: cohérence — un aller-retour `values()` → état → `restore()`
    #[tokio::test]
    async fn a_round_trip_restores_the_same_collections() {
        let deps = deps();
        let watchers = Arc::clone(&deps.watchers);
        let timers = Arc::clone(&deps.timers);
        let registry = Arc::clone(&deps.registry);
        let source = build_driver(deps);

        watchers
            .add(
                Watcher::new("w1", "timer", "true", WatcherAction::Inject("relance".to_owned()))
                    .expect("le prédicat compile"),
            )
            .expect("le watcher s'ajoute");
        // Une échéance future : l'aller-retour ne doit pas la tirer.
        timers
            .add(Timer::deadline("t1", at(T0 + 600_000)))
            .expect("le minuteur s'ajoute");
        let _handle = registry
            .start("worker", "tâche de test", &CancelHandle::new(), None)
            .expect("le run démarre");

        let values = source.values();
        let mut state = state();
        state.set_watchers(values.watchers.clone());
        state.set_timers(values.timers.clone());
        state.set_run_handles(
            values
                .run_handles
                .clone()
                .expect("le registre est lisible : les handles sont portés"),
        );

        let sink = Arc::new(RecordingSink::new());
        let target = build_driver(deps_on(as_sink(&sink)));
        target
            .restore(&state, at(T0))
            .expect("l'aller-retour se restaure");

        assert_eq!(
            target.values(),
            values,
            "l'aller-retour rend les mêmes watchers, minuteurs et runs"
        );
        // Le run non terminé de l'état restauré a produit l'événement « interrompu ».
        assert!(
            sink.events()
                .iter()
                .any(|event| matches!(event.kind, EventKind::RunInterrupted { .. })),
            "le run non terminé de l'état restauré produit l'événement « interrompu »"
        );
    }
}
