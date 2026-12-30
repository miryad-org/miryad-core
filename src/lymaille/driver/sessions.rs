//! Table des pilotes de délégation des sessions interactives (`./sessions.sdd`, DSD
//! `miryad-core/delegation-sessions`, `FR-6`, `DEC-2`, `DEC-7`, `DEC-8` (a)) : l'assemblage est
//! refait à chaque tour et le gestionnaire charge et décharge les sessions, alors que le pilote
//! (`./delegation.sdd`) doit survivre entre les tours. Cette table tient, par processus, le
//! pilote de chaque session armée. Elle ne lance aucune tâche, ne lit aucune horloge et ne parle
//! ni à la base ni au fournisseur.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use ::lymaille::{SessionId, Timestamp, WatchSettings};

use crate::lymaille::driver::delegation::DelegationDriver;
use crate::lymaille::driver::launcher::{LauncherScope, SessionSubagentLauncher};
use crate::lymaille::driver::limits::DelegationLimits;
use crate::lymaille::driver::pump::McpPump;
use crate::lymaille::error::LymailleError;
use crate::workflow::subagent_step::SubagentStep;

/// Le pilote et son contexte pour **une** session (`./sessions.sdd`) : le pilote tenu entre les
/// tours, la portée de tour partagée avec le lanceur, un clone de la pompe du pilote (les clones
/// partagent leurs sources), le sujet de la session et l'empreinte des sous-agents déclarés au
/// montage (`DEC-8` (c)). Le `Debug` est manuel — jamais le sujet ni un contenu.
pub(crate) struct SessionDelegation {
    /// Le pilote de la session (`./delegation.sdd`).
    pub(crate) driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
    /// La portée de tour, partagée avec le lanceur de sous-agents (`./launcher.sdd`).
    pub(crate) scope: LauncherScope,
    /// Clone de la pompe du pilote : les clones partagent leurs sources (`./pump.sdd`).
    pub(crate) pump: McpPump,
    /// Le sujet de la session — jamais rendu par le `Debug`. Lu par la boucle d'avance et le tour
    /// automatique de ./../interactive/manager.sdd (`send_auto`, case H4).
    pub(crate) subject: String,
    /// L'empreinte des sous-agents déclarés au montage (`DEC-8` (c)) — jamais rendue par le
    /// `Debug`.
    pub(crate) fingerprint: String,
    /// La restauration de l'état persisté a été refusée (`../interactive/assemble.sdd`,
    /// amendement du 2026-12-07 (e2)) : tant que ce pilote vit, les extras du tour n'écrivent ni
    /// watchers, ni minuteurs, ni handles de runs — l'état en base reste intact. Jamais rendu par
    /// le `Debug`.
    pub(crate) preserve_state: bool,
}

impl fmt::Debug for SessionDelegation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionDelegation").finish_non_exhaustive()
    }
}

/// La table des pilotes de délégation des sessions (`./sessions.sdd`) : un état partagé par
/// clone (`Arc`), bornes et step fixés à la construction.
pub struct DelegationSessions {
    limits: DelegationLimits,
    step: Arc<SubagentStep>,
    watch_settings: WatchSettings,
    inner: Arc<Mutex<Etat>>,
}

/// L'état partagé de la table : les pilotes par session et les épinglages (l'instant du **premier**
/// épinglage — `Returns` de `pin`, la date n'est jamais renouvelée).
#[derive(Default)]
struct Etat {
    table: HashMap<SessionId, Arc<SessionDelegation>>,
    pinned: HashMap<SessionId, Timestamp>,
}

impl Clone for DelegationSessions {
    fn clone(&self) -> Self {
        Self {
            limits: self.limits,
            step: Arc::clone(&self.step),
            watch_settings: self.watch_settings.clone(),
            inner: Arc::clone(&self.inner),
        }
    }
}

impl fmt::Debug for DelegationSessions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Seulement des nombres : jamais un identifiant de session ni un sujet (`Must`). Un
        // verrou occupé ou empoisonné compte zéro — un `Debug` n'avorte jamais.
        let (drivers, epingles) = self
            .inner
            .try_lock()
            .map_or((0, 0), |etat| (etat.table.len(), etat.pinned.len()));
        f.debug_struct("DelegationSessions")
            .field("driver_count", &drivers)
            .field("pin_count", &epingles)
            .finish_non_exhaustive()
    }
}

impl DelegationSessions {
    /// Construit la table : les bornes sont validées (`DelegationLimits::validate`).
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) pour des bornes invalides.
    pub fn new(limits: DelegationLimits, step: Arc<SubagentStep>) -> Result<Self, LymailleError> {
        limits.validate()?;
        Ok(Self {
            limits,
            step,
            watch_settings: WatchSettings::default(),
            inner: Arc::new(Mutex::new(Etat::default())),
        })
    }

    /// Pose les réglages du module `watch` que l'assemblage monte
    /// (`./sessions.sdd`, amendement du 2026-12-08, lot 9 run W) : sans cet appel,
    /// [`WatchSettings::default`] — tours automatiques refusés à l'agent. Amendement du
    /// 2026-12-09 (lot 9, run W2, `Scenario` « les sources déclarées par l'hôte sont écartées ») :
    /// les **sources déclarées sont écartées** — aucune voie de notification n'existant pour une
    /// source d'hôte, un watcher sur une telle source serait refusé comme source inconnue ;
    /// l'autorisation des tours et les bornes posées par `with_watch` sont conservées.
    #[must_use]
    // Allow harnais : la signature par valeur est celle que prescribe ./sessions.sdd (Exposes,
    // 2026-12-08) ; `settings` n'est lu que par accesseurs, jamais consumé.
    #[allow(clippy::needless_pass_by_value)]
    pub fn with_watch(self, settings: WatchSettings) -> Self {
        Self {
            watch_settings: WatchSettings::default()
                .allow_turn_launch(settings.turn_launch_allowed())
                .max_watchers(settings.watcher_limit())
                .max_timers(settings.timer_limit())
                .min_period(settings.minimum_period())
                .max_text_chars(settings.text_char_limit()),
            ..self
        }
    }

    /// Les réglages du module `watch` (`./sessions.sdd`, amendement du 2026-12-08), rendus en
    /// clone.
    #[must_use]
    pub fn watch_settings(&self) -> WatchSettings {
        self.watch_settings.clone()
    }

    /// Les bornes de la délégation (`Copy`).
    #[must_use]
    pub fn limits(&self) -> DelegationLimits {
        self.limits
    }

    /// Le step de workflow des lanceurs de sous-agents (`./launcher.sdd`).
    #[must_use]
    pub fn step(&self) -> Arc<SubagentStep> {
        Arc::clone(&self.step)
    }

    /// Le pilote de la session, s'il y en a un. Un verrou empoisonné rend `None` (`Raises`).
    #[must_use]
    pub(crate) fn get(&self, id: &SessionId) -> Option<Arc<SessionDelegation>> {
        let etat = lock(&self.inner)?;
        etat.table.get(id).map(Arc::clone)
    }

    /// Rend l'entrée **déjà présente** si elle existe (celle fournie est alors ignorée), sinon
    /// insère et rend la fournie — atomique : deux assemblages concurrents de la même session
    /// obtiennent le même pilote (`Must`).
    pub(crate) fn get_or_insert(
        &self,
        id: &SessionId,
        entry: Arc<SessionDelegation>,
    ) -> Arc<SessionDelegation> {
        let Some(mut etat) = lock(&self.inner) else {
            return entry;
        };
        if let Some(existante) = etat.table.get(id) {
            return Arc::clone(existante);
        }
        etat.table.insert(id.clone(), Arc::clone(&entry));
        entry
    }

    /// Retire le pilote de la session **et son épinglage** (`./sessions.sdd`) ; `false` si elle n'en
    /// portait pas. Un pilote retiré n'est plus rendu par `get`, ni par `pinned`, ni compté dans le
    /// plafond (`Must`).
    pub(crate) fn forget(&self, id: &SessionId) -> bool {
        let Some(mut etat) = lock(&self.inner) else {
            return false;
        };
        etat.pinned.remove(id);
        etat.table.remove(id).is_some()
    }

    /// Épingle la session `id` à l'instant `now` fourni par l'appelant (`Returns` de
    /// `./sessions.sdd`) : `Pinned` (nouvel épinglage), `AlreadyPinned` (déjà épinglée — la date
    /// n'est **pas** renouvelée, les 4 h comptent depuis le premier) ou `Refused` (le plafond est
    /// atteint par d'autres sessions, ou la session n'a aucun pilote dans la table). Une session
    /// déjà épinglée n'est jamais `Refused` (`Must`).
    #[must_use]
    pub(crate) fn pin(&self, id: &SessionId, now: Timestamp) -> PinOutcome {
        let Some(mut etat) = lock(&self.inner) else {
            return PinOutcome::Refused;
        };
        if !etat.table.contains_key(id) {
            return PinOutcome::Refused;
        }
        if etat.pinned.contains_key(id) {
            return PinOutcome::AlreadyPinned;
        }
        if etat.pinned.len() >= self.limits.max_pinned_sessions {
            return PinOutcome::Refused;
        }
        etat.pinned.insert(id.clone(), now);
        PinOutcome::Pinned
    }

    /// Désépingle la session `id` ; `false` si elle n'était pas épinglée.
    pub(crate) fn unpin(&self, id: &SessionId) -> bool {
        let Some(mut etat) = lock(&self.inner) else {
            return false;
        };
        etat.pinned.remove(id).is_some()
    }

    /// La session `id` est-elle épinglée ? Un verrou empoisonné rend `false` (`Raises`).
    #[must_use]
    pub(crate) fn is_pinned(&self, id: &SessionId) -> bool {
        lock(&self.inner).is_some_and(|etat| etat.pinned.contains_key(id))
    }

    /// Les sessions dont l'épinglage a atteint `max_pin_duration`, **déjà désépinglées** (leur
    /// pilote reste dans la table : le gestionnaire décide du déchargement). La comparaison
    /// `now − épinglée_à` se fait en arithmétique saturée : une horloge qui recule n'expire
    /// rien (`Must`). Consommée par `tick_once` de ./../interactive/manager.sdd (case H3) — ce
    /// module n'est gatinguée que sous `workflow` + `lymaille`, le profil qui la consomme.
    /// ./sessions.sdd.
    #[must_use]
    pub(crate) fn expire(&self, now: Timestamp) -> Vec<SessionId> {
        let Some(mut etat) = lock(&self.inner) else {
            return Vec::new();
        };
        let duree = u64::try_from(self.limits.max_pin_duration.as_millis()).unwrap_or(u64::MAX);
        let mut expires = Vec::new();
        etat.pinned.retain(|id, epinglée_a| {
            let ecoule = now.as_millis().saturating_sub(epinglée_a.as_millis());
            if ecoule >= duree {
                expires.push(id.clone());
                false
            } else {
                true
            }
        });
        expires.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        expires
    }

    /// Les sessions épinglées et leur entrée, en **ordre croissant de l'identifiant**
    /// (`./sessions.sdd`). Consommée par `tick_once` de ./../interactive/manager.sdd (case H3) —
    /// ce module n'est gatinguée que sous `workflow` + `lymaille`, le profil qui la consomme.
    /// ./sessions.sdd.
    #[must_use]
    pub(crate) fn pinned(&self) -> Vec<(SessionId, Arc<SessionDelegation>)> {
        let Some(etat) = lock(&self.inner) else {
            return Vec::new();
        };
        let mut epinglees: Vec<(SessionId, Arc<SessionDelegation>)> = etat
            .pinned
            .keys()
            .filter_map(|id| etat.table.get(id).map(|entree| (id.clone(), Arc::clone(entree))))
            .collect();
        epinglees.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
        epinglees
    }
}

/// L'issue d'une demande d'épinglage (`./sessions.sdd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PinOutcome {
    /// Nouvel épinglage.
    Pinned,
    /// Déjà épinglée : la date d'épinglage n'est pas renouvelée.
    AlreadyPinned,
    /// Refusé : plafond atteint par d'autres sessions, ou session sans pilote.
    Refused,
}

/// Verrou de la table, poison récupéré (`./sessions.sdd`, `Raises`) — même motif que
/// `./launcher.rs`.
fn lock(table: &Mutex<Etat>) -> Option<MutexGuard<'_, Etat>> {
    match table.lock() {
        Ok(guard) => Some(guard),
        Err(_poisoned) => {
            warn_table_poisoned();
            None
        }
    }
}

/// Trace d'un verrou empoisonné : message **fixe**, sans identifiant de session ni contenu.
/// Fonction à part pour que les `Scenario` en prouvent le contenu sans capture de trace
/// (`CON-6`).
fn warn_table_poisoned() {
    tracing::warn!("lymaille driver: sessions table lock poisoned");
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::pin::Pin;
    use std::sync::Arc;

    use serde_json::json;
    use zeroize::Zeroizing;

    use ::lymaille::{
        EventHub, InferenceError, InferenceFragment, InferenceLimiter, InferenceRequest, InferenceResponse,
        LocalCounter, NullSink, Redactor, RunRegistry, SessionId, SystemClock, TimerSource, Timestamp,
        UserInbox, WatcherSet,
    };

    use crate::lymaille::driver::delegation::{DelegationDriver, DriverDeps};
    use crate::lymaille::driver::launcher::{LauncherScope, SessionSubagentLauncher};
    use crate::lymaille::driver::limits::DelegationLimits;
    use crate::lymaille::driver::pump::McpPump;
    use crate::lymaille::driver::sessions::{DelegationSessions, PinOutcome, SessionDelegation};
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::test_support::test_db;
    use crate::workflow::subagent_step::{DynInference, InferenceFactory, SubagentDeps, SubagentStep};

    /// Identifiant de session **unique par test** (DSD `CON-5`).
    fn session_id(tag: &str) -> SessionId {
        SessionId::new(format!("sessions-{tag}")).expect("un identifiant non vide est valide")
    }

    /// Le step de la table : base mémoire, résolveur de secrets qui ne résout rien, inférence qui
    /// ne revient jamais — la table ne l'invoque jamais, elle ne le tient que pour ses lanceurs.
    async fn step() -> Arc<SubagentStep> {
        let db = test_db().await;
        let step = SubagentStep::with_inference(
            SubagentDeps {
                db,
                secrets: Arc::new(RienNeResolveRien),
                registry: Arc::new(ResourceRegistry::new()),
                host: None,
                upstream: Arc::default(),
                #[cfg(feature = "embedding")]
                embedding: None,
            },
            Arc::new(JamaisFabrique),
        );
        Arc::new(step)
    }

    /// Résolveur de secrets de test : ne résout aucune référence.
    struct RienNeResolveRien;

    impl SecretResolver for RienNeResolveRien {
        fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
            Err(LymailleError::SecretUnresolved(reference.to_owned()))
        }
    }

    /// Fabrique d'inférence de test : une inférence qui ne revient jamais (la table ne lance
    /// aucun run).
    struct JamaisFabrique;

    impl InferenceFactory for JamaisFabrique {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            Arc::new(JamaisInference)
        }
    }

    /// Inférence qui ne revient jamais.
    struct JamaisInference;

    impl DynInference for JamaisInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
            Box::pin(std::future::pending())
        }

        fn stream_dyn<'a>(
            &'a self,
            request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
            self.complete_dyn(request)
        }

        fn stream_events_dyn<'a>(
            &'a self,
            request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
            self.complete_dyn(request)
        }
    }

    /// Le pilote d'une entrée : lanceur de session sur le step, registre avec un sous-agent
    /// déclaré — le lanceur est celui de `./launcher.sdd`, jamais lancé ici (la table n'avance
    /// personne).
    fn driver(step: Arc<SubagentStep>, tag: &str) -> Arc<DelegationDriver<SessionSubagentLauncher>> {
        let scope = LauncherScope::default();
        let launcher = Arc::new(SessionSubagentLauncher::new(
            step,
            "alice".to_owned(),
            session_id(tag),
            scope,
            // Hub miryad neutre : la table ne lance aucun run (la publication n'est jamais
            // atteinte depuis ces fixtures).
            Arc::new(crate::lymaille::interactive::hub::EventHub::new(None, 256)),
        ));
        let hub = Arc::new(EventHub::new());
        let mut declared = BTreeMap::new();
        declared.insert("worker".to_owned(), (json!({"type": "object"}), 0));
        let registry = Arc::new(
            RunRegistry::new(
                launcher,
                declared,
                Arc::new(NullSink::new()),
                Arc::new(SystemClock::new()),
                Arc::clone(&hub),
                session_id(tag),
            )
            .expect("le registre se construit sur un schéma valide"),
        );
        let driver = DelegationDriver::new(DriverDeps {
            registry,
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
        })
        .expect("un pilote neuf se construit");
        Arc::new(driver)
    }

    /// L'entrée de la table : pilote, portée vide, pompe sans source, sujet et empreinte.
    fn entry(
        driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
        subject: &str,
    ) -> Arc<SessionDelegation> {
        Arc::new(SessionDelegation {
            driver,
            scope: LauncherScope::default(),
            pump: McpPump::new(Vec::new(), Arc::new(Redactor::new())),
            subject: subject.to_owned(),
            fingerprint: "empreinte-test".to_owned(),
            preserve_state: false,
        })
    }

    // Scenario: un assemblage concurrent rend le même pilote
    #[tokio::test]
    async fn un_assemblage_concurrent_rend_le_meme_pilote() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("concurrent");
        let a = entry(driver(Arc::clone(&step), "concurrent-a"), "alice");
        let b = entry(driver(step, "concurrent-b"), "alice");
        let premier = table.get_or_insert(&s1, Arc::clone(&a));
        let second = table.get_or_insert(&s1, b);
        assert!(
            Arc::ptr_eq(&premier, &a),
            "le premier appel rend l'entrée fournie"
        );
        assert!(
            Arc::ptr_eq(&second, &premier),
            "le second appel rend l'entrée déjà présente"
        );
        assert!(
            table.get(&s1).is_some(),
            "la table porte un pilote pour la session"
        );
        let rendu = format!("{table:?}");
        assert!(
            rendu.contains("driver_count: 1"),
            "la table ne porte qu'un pilote : {rendu}"
        );
    }

    // Scenario: forget retire le pilote et l'épinglage (lot 9, run H-a : la partie épinglage
    // rejoint le `Scenario` complet).
    #[tokio::test]
    async fn forget_retire_le_pilote_et_l_epinglage() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("forget");
        table.get_or_insert(&s1, entry(driver(step, "forget"), "alice"));
        assert!(table.get(&s1).is_some(), "le pilote est dans la table");
        assert_eq!(
            table.pin(&s1, Timestamp::from_millis(T0)),
            PinOutcome::Pinned,
            "la session est épinglée"
        );
        assert!(table.forget(&s1), "forget retire le pilote");
        assert!(
            table.get(&s1).is_none(),
            "un pilote retiré n'est plus rendu par get"
        );
        assert!(!table.is_pinned(&s1), "forget retire aussi l'épinglage");
        assert!(
            table.pinned().is_empty(),
            "un pilote retiré n'est plus dans pinned()"
        );
        assert!(!table.forget(&s1), "un second forget rend false");
    }

    /// Instant de référence des `Scenario` d'épinglage : assez loin de zéro pour qu'une horloge
    /// qui recule reste dans les entiers.
    const T0: u64 = 7_200_000;

    // Scenario: le plafond d'épinglage est tenu
    #[tokio::test]
    async fn le_plafond_d_epinglage_est_tenu() {
        let step = step().await;
        let limites = DelegationLimits {
            max_pinned_sessions: 2,
            ..DelegationLimits::default()
        };
        let table = DelegationSessions::new(limites, Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("plafond-1");
        let s2 = session_id("plafond-2");
        let s3 = session_id("plafond-3");
        for (id, tag) in [(&s1, "plafond-1"), (&s2, "plafond-2"), (&s3, "plafond-3")] {
            table.get_or_insert(id, entry(driver(Arc::clone(&step), tag), "alice"));
        }
        let t0 = Timestamp::from_millis(T0);
        assert_eq!(table.pin(&s1, t0), PinOutcome::Pinned, "premier épinglage");
        assert_eq!(
            table.pin(&s2, t0),
            PinOutcome::Pinned,
            "second épinglage, le plafond n'est pas encore atteint"
        );
        assert_eq!(
            table.pin(&s3, t0),
            PinOutcome::Refused,
            "le plafond est atteint par d'autres sessions"
        );
        assert_eq!(
            table.pin(&s1, t0),
            PinOutcome::AlreadyPinned,
            "une session déjà épinglée n'est jamais Refused"
        );
        let epinglees = table.pinned();
        let ids: Vec<&str> = epinglees.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(
            ids,
            vec![s1.as_str(), s2.as_str()],
            "pinned() rend s1 et s2, en ordre croissant d'identifiant"
        );
    }

    // Scenario: épingler une session sans pilote est refusé
    #[tokio::test]
    async fn epingler_une_session_sans_pilote_est_refuse() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s9 = session_id("sans-pilote");
        assert_eq!(
            table.pin(&s9, Timestamp::from_millis(T0)),
            PinOutcome::Refused,
            "une session sans pilote ne s'épingle pas"
        );
        assert!(
            !table.is_pinned(&s9),
            "le refus ne laisse aucun épinglage derrière lui"
        );
    }

    // Scenario: la durée d'épinglage est comptée depuis le premier épinglage
    #[tokio::test]
    async fn la_duree_d_epinglage_est_comptee_depuis_le_premier_epinglage() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("duree");
        table.get_or_insert(&s1, entry(driver(step, "duree"), "alice"));
        let t0 = Timestamp::from_millis(T0);
        assert_eq!(table.pin(&s1, t0), PinOutcome::Pinned, "premier épinglage à t0");
        assert_eq!(
            table.pin(&s1, Timestamp::from_millis(T0 + 3 * 3_600_000)),
            PinOutcome::AlreadyPinned,
            "la date d'épinglage n'est pas renouvelée"
        );
        assert!(
            table
                .expire(Timestamp::from_millis(T0 + 3 * 3_600_000 + 59 * 60_000))
                .is_empty(),
            "à 3 h 59 min depuis le premier épinglage, rien n'expire"
        );
        let expires = table.expire(Timestamp::from_millis(T0 + 4 * 3_600_000));
        assert_eq!(
            expires,
            vec![s1.clone()],
            "à 4 h (max_pin_duration par défaut), l'épinglage expire"
        );
        assert!(!table.is_pinned(&s1), "expire désépingle la session rendue");
        assert!(
            table.get(&s1).is_some(),
            "le pilote reste dans la table — le gestionnaire décide du déchargement"
        );
    }

    // Scenario: une horloge qui recule n'expire rien
    #[tokio::test]
    async fn une_horloge_qui_recule_n_expire_rien() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("recule");
        table.get_or_insert(&s1, entry(driver(step, "recule"), "alice"));
        assert_eq!(table.pin(&s1, Timestamp::from_millis(T0)), PinOutcome::Pinned);
        assert!(
            table.expire(Timestamp::from_millis(T0 - 3_600_000)).is_empty(),
            "une horloge qui recule n'expire rien (arithmétique saturée)"
        );
        assert!(
            table.is_pinned(&s1),
            "la session reste épinglée après une horloge qui recule"
        );
    }

    // Scenario: libérer une place permet un nouvel épinglage
    #[tokio::test]
    async fn liberer_une_place_permet_un_nouvel_epinglage() {
        let step = step().await;
        let limites = DelegationLimits {
            max_pinned_sessions: 2,
            ..DelegationLimits::default()
        };
        let table = DelegationSessions::new(limites, Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("libere-1");
        let s2 = session_id("libere-2");
        let s3 = session_id("libere-3");
        for (id, tag) in [(&s1, "libere-1"), (&s2, "libere-2"), (&s3, "libere-3")] {
            table.get_or_insert(id, entry(driver(Arc::clone(&step), tag), "alice"));
        }
        let t0 = Timestamp::from_millis(T0);
        assert_eq!(table.pin(&s1, t0), PinOutcome::Pinned);
        assert_eq!(table.pin(&s2, t0), PinOutcome::Pinned);
        assert_eq!(table.pin(&s3, t0), PinOutcome::Refused, "le plafond est atteint");
        assert!(table.unpin(&s1), "unpin libère la place");
        assert_eq!(
            table.pin(&s3, Timestamp::from_millis(T0 + 60_000)),
            PinOutcome::Pinned,
            "la place libérée permet un nouvel épinglage"
        );
    }

    // Scenario: des limites invalides sont refusées
    #[tokio::test]
    async fn des_limites_invalides_sont_refusees() {
        let limites = DelegationLimits {
            max_pinned_sessions: 0,
            ..DelegationLimits::default()
        };
        let error =
            DelegationSessions::new(limites, step().await).expect_err("des bornes invalides sont refusées");
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
    }

    // Scenario « Réglages de watch » (lot 9, run W, 2026-12-08, ./sessions.sdd) : sans
    // `with_watch`, les réglages par défaut (tours automatiques refusés à l'agent) ; la valeur
    // posée est vue par un clone et la table d'origine conserve les siens.
    #[tokio::test]
    async fn les_reglages_de_watch_sont_partages_par_les_clones() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        assert_eq!(
            table.watch_settings(),
            ::lymaille::WatchSettings::default(),
            "sans with_watch, les réglages par défaut"
        );
        let reglee = table
            .clone()
            .with_watch(::lymaille::WatchSettings::default().allow_turn_launch(true));
        assert!(
            reglee.watch_settings().turn_launch_allowed(),
            "with_watch pose l'autorisation des tours automatiques"
        );
        assert!(
            reglee.clone().watch_settings().turn_launch_allowed(),
            "un clone partage les réglages"
        );
        assert!(
            !table.watch_settings().turn_launch_allowed(),
            "la table sans with_watch garde les réglages par défaut"
        );
    }

    // Scenario « les sources déclarées par l'hôte sont écartées » (lot 9, run W2, 2026-12-09,
    // ./sessions.sdd) : `with_watch` ne retient que l'autorisation des tours et les bornes —
    // aucune voie de notification n'existant pour une source d'hôte, les sources déclarées sont
    // écartées ; un watcher sur une telle source serait refusé comme source inconnue.
    #[tokio::test]
    async fn les_sources_declarees_sont_ecartees() {
        let step = step().await;
        let posees = ::lymaille::WatchSettings::default()
            .allow_turn_launch(true)
            .max_watchers(7)
            .max_timers(3)
            .min_period(std::time::Duration::from_secs(5))
            .max_text_chars(100)
            .source("forge");
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides")
            .with_watch(posees);
        let reglus = table.watch_settings();
        assert!(
            reglus.sources().is_empty(),
            "les sources déclarées sont écartées : {:?}",
            reglus.sources()
        );
        assert!(
            reglus.turn_launch_allowed(),
            "l'autorisation des tours posée par `with_watch` est conservée"
        );
        assert_eq!(reglus.watcher_limit(), 7, "la borne des watchers est conservée");
        assert_eq!(reglus.timer_limit(), 3, "la borne des minuteurs est conservée");
        assert_eq!(
            reglus.minimum_period(),
            std::time::Duration::from_secs(5),
            "la période minimale est conservée"
        );
        assert_eq!(reglus.text_char_limit(), 100, "la borne de texte est conservée");
        assert!(
            table.clone().watch_settings().sources().is_empty(),
            "un clone partage les réglages écartés"
        );
    }

    // Scenario: les Debug ne révèlent rien — lot 9, run H-a : le sujet ne figure dans aucun
    // `Debug`, le nombre de pilotes et le nombre d'épinglés y figurent.
    #[tokio::test]
    async fn les_debug_ne_revelent_rien() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("debug");
        table.get_or_insert(&s1, entry(driver(step, "debug"), "alice"));
        assert_eq!(
            table.pin(&s1, Timestamp::from_millis(T0)),
            PinOutcome::Pinned,
            "la session est épinglée"
        );
        let rendu = format!("{:?} {:?}", table, table.get(&s1));
        assert!(
            !rendu.contains("alice"),
            "le sujet ne figure dans aucun Debug : {rendu}"
        );
        assert!(
            rendu.contains("driver_count: 1"),
            "le nombre de pilotes figure dans le Debug de la table : {rendu}"
        );
        assert!(
            rendu.contains("pin_count: 1"),
            "le nombre d'épinglés figure dans le Debug de la table : {rendu}"
        );
    }
}
