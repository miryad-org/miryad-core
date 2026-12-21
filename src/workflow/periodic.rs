//! Horloge des tâches récurrentes de la crate (feature `workflow`, `./periodic.sdd`) : un objet
//! virtuel Restate `Periodic`, clé = identifiant de tâche (`prefixe:…`), dont `start` est
//! idempotent et dont `run` **se replanifie d'abord** (`send_after`) puis exécute le travail —
//! patron de l'exemple `cron.rs` de `restate-sdk` 0.12.1 (DSD `miryad-core/triggers#DEC-1`).
//!
//! Les tâches sont des [`PeriodicJob`] enregistrées par préfixe de clé dans [`PeriodicJobs`] ;
//! `events` (dispatcher), `triggers` (liaisons horaires) et plus tard `feeds` et `embedding` en
//! sont les clients. L'hôte lie [`Periodic`] à son endpoint Restate comme `DagInterpreter` et
//! `StepDispatcher`, et arme chaque chaîne par [`start_periodic`] (idempotent).

use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use restate_sdk::prelude::{
    ContextClient, ContextReadState, ContextSideEffects, ContextWriteState, HandlerError, HandlerResult,
    ObjectContext,
};

use crate::http_body::read_text_truncated;
use crate::workflow::client::RESTATE_ERROR_BODY_BYTES;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::error::WorkflowError;
use crate::workflow::error::classify_transport_error;

/// La tâche récurrente branchée sur l'horloge (`./periodic.sdd`, `Exposes`) : `prefix()` route
/// les clés (avant le premier `:`) ; `interval(key, …)` rend le délai avant le prochain tick —
/// `Ok(None)` **arrête la chaîne** (liaison supprimée ou désactivée), `Err` si la réponse est
/// momentanément inconnue ; `tick(key, due_ms)` est le travail de l'échéance `due_ms`
/// (millisecondes UTC), reçu avec la clé **entière**. Une erreur définitive est journalisée par
/// la tâche, qui rend alors `Ok`.
#[async_trait]
pub trait PeriodicJob: Send + Sync + 'static {
    /// Préfixe de clé servi par la tâche : `[a-z0-9-]`, sans `:` (`"events"`, `"triggers"`, …).
    fn prefix(&self) -> &'static str;

    /// Délai avant le prochain tick de cette clé ; `Ok(None)` pour arrêter la chaîne.
    ///
    /// # Errors
    ///
    /// [`JobUnavailable`] si la réponse est momentanément inconnue (base ou Restate
    /// indisponibles) : l'horloge relit plus tard, la chaîne n'est pas rompue.
    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable>;

    /// Le travail de l'échéance `due_ms` (millisecondes UTC).
    ///
    /// # Errors
    ///
    /// [`JobUnavailable`] demande de rejouer **ce même** tick ; une erreur définitive est
    /// journalisée par la tâche, qui rend `Ok`.
    async fn tick(&self, key: &str, due_ms: i64) -> Result<(), JobUnavailable>;
}

/// « le travail ne peut pas être décidé ou mené maintenant » (`./periodic.sdd`, `Exposes`) —
/// base ou Restate indisponibles : l'horloge réessaie, la chaîne n'est jamais rompue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobUnavailable;

impl std::fmt::Display for JobUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("periodic work unavailable now, retry later")
    }
}

impl std::error::Error for JobUnavailable {}

/// Le registre préfixe → tâche ([`PeriodicJob`]) utilisé par l'objet `Periodic` pour router une
/// clé. `Clone` : chaque liaison d'endpoint partage le même registre.
#[derive(Clone, Default)]
pub struct PeriodicJobs {
    jobs: Vec<Arc<dyn PeriodicJob>>,
}

impl PeriodicJobs {
    /// Enregistre `job` sous son [`prefix`](PeriodicJob::prefix).
    ///
    /// # Errors
    ///
    /// [`WorkflowError::InvalidConfig`] (`MRD-WORKFLOW-007`) si le préfixe est vide, sort de la
    /// grammaire `[a-z0-9-]` (cette grammaire exclut donc le `:`) ou porte le préfixe d'une
    /// tâche déjà enregistrée ; le registre est alors inchangé.
    pub fn register(&mut self, job: Arc<dyn PeriodicJob>) -> Result<(), WorkflowError> {
        let prefixe = job.prefix();
        if prefixe.is_empty() {
            return Err(WorkflowError::InvalidConfig(
                "periodic job prefix is empty, expected [a-z0-9-]".to_string(),
            ));
        }
        if !prefixe
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(WorkflowError::InvalidConfig(format!(
                "periodic job prefix is not [a-z0-9-]: {prefixe}"
            )));
        }
        if self.jobs.iter().any(|j| j.prefix() == prefixe) {
            return Err(WorkflowError::InvalidConfig(format!(
                "periodic job prefix already registered: {prefixe}"
            )));
        }
        self.jobs.push(job);
        Ok(())
    }

    /// La tâche dont le préfixe précède le premier `:` de `key` ; `None` si aucune tâche
    /// n'est enregistrée sous ce préfixe (clé orpheline). Seule le routage regarde le
    /// préfixe : la clé **entière** est ce que la tâche reçoit (`Must` de `./periodic.sdd`).
    pub(crate) fn job_for(&self, key: &str) -> Option<&Arc<dyn PeriodicJob>> {
        let prefixe = key.split(':').next().unwrap_or(key);
        self.jobs.iter().find(|j| j.prefix() == prefixe)
    }
}

/// La clé d'état Restate de l'objet : l'instant du prochain tick, en millisecondes UTC (`i64`).
const ETAT_PROCHAINE_ECHEANCE: &str = "next_due_ms";

/// La clé d'état Restate : l'intervalle courant de la chaîne, en millisecondes (`u64`) — lu par
/// `start` pour décider `Keep` ou `Arm` (`./periodic.sdd`, `Must`).
const ETAT_INTERVALLE: &str = "interval_ms";

/// La clé d'état Restate : la génération de la chaîne (`u64`). Elle ne décroît jamais et
/// n'est jamais effacée : chaque `run` reçoit sa génération et ignore les appels périmés.
const ETAT_GENERATION: &str = "generation";

/// Marge d'incertitude sur la vie d'une chaîne (`./periodic.sdd`, `Must` de `start`) : une
/// échéance dépassée de plus d'une minute signale une chaîne suspendue (DSD `triggers#OI-1`),
/// à réarmer.
const MARGE_VIVANTE_MS: i64 = 60_000;

/// Plafond d'un intervalle ramené en `i64` : au-delà (réalité de banc exclue), l'arithmétique
/// sature à `i64::MAX` — l'échéance reste dans le futur, la replanification reprend plus tard.
fn millis_i64(d: u64) -> i64 {
    i64::try_from(d).unwrap_or(i64::MAX)
}

/// Longueur maximale d'une clé d'objet acceptée par [`start_periodic`], en octets.
const MAX_CLE_OCTETS: usize = 128;

/// L'objet virtuel Restate `Periodic` (`./periodic.sdd`) : clé = identifiant de tâche, `start`
/// sans entrée et `run` d'entrée `generation: u64` (les appels d'une génération périmée
/// n'ont aucun effet : jamais deux chaînes). Servi par l'hôte sur son propre endpoint, comme
/// `DagInterpreter`.
pub struct Periodic {
    jobs: PeriodicJobs,
}

impl Periodic {
    /// Attache le registre de tâches au service ; l'hôte lie ensuite l'instance à son `Endpoint`.
    #[must_use]
    pub fn new(jobs: PeriodicJobs) -> Self {
        Self { jobs }
    }
}

#[restate_sdk::object(name = "Periodic", client_visibility = "pub(crate)")]
impl Periodic {
    /// Arme la chaîne selon [`plan_start`] : vivante de même intervalle → rien ; `interval`
    /// `None` → arrêt (génération + 1) s'il existait un état, rien sinon ; sinon (absente,
    /// suspendue, intervalle différent) → armement de la génération suivante. Idempotent : deux
    /// appels ne créent qu'une chaîne.
    #[handler(invocation_retry_policy(
        max_attempts = 4294967295,
        max_interval = "10s",
        on_max_attempts = "pause"
    ))]
    async fn start(&self, ctx: ObjectContext<'_>) -> Result<(), HandlerError> {
        let cle = ctx.key();
        let etat = lire_etat(&ctx).await?;
        match tache_vers(&self.jobs, cle) {
            Some(job) => {
                // Les deux valeurs qui décident des commandes journalisées viennent du journal.
                let maintenant = ctx.run(heure_journalisee).await?;
                let intervalle_ms = {
                    let job = Arc::clone(job);
                    let cle = cle.to_owned();
                    ctx.run(move || intervalle_journalise(job, cle)).await?
                };
                appliquer_plan(&ctx, plan_start(&etat, intervalle_ms, maintenant));
            }
            None => arreter_chaine(&ctx),
        }
        Ok(())
    }

    /// Un tick de la génération `generation` : appel périmé → rien ; `interval` `None` → arrêt ;
    /// sinon **replanification d'abord** (état, `send_after` vers `run(generation)`), **puis**
    /// `tick(key, due)` — `due` est l'échéance servie, lue de l'état. Un [`JobUnavailable`] du
    /// tick fait rendre une erreur retentable : Restate rejoue le handler, le journal redonne
    /// les mêmes décisions et le même `due` ; une panique est rattrapée et vaut `Ok`.
    #[handler(invocation_retry_policy(
        max_attempts = 4294967295,
        max_interval = "10s",
        on_max_attempts = "pause"
    ))]
    async fn run(&self, ctx: ObjectContext<'_>, generation: u64) -> Result<(), HandlerError> {
        let cle = ctx.key();
        let etat = lire_etat(&ctx).await?;
        if etat.generation != generation {
            return Ok(());
        }
        let Some(due) = etat.next_due_ms else {
            return Ok(());
        };
        let Some(job) = tache_vers(&self.jobs, cle) else {
            arreter_chaine(&ctx);
            return Ok(());
        };
        let intervalle_ms = {
            let job = Arc::clone(job);
            let cle = cle.to_owned();
            ctx.run(move || intervalle_journalise(job, cle)).await?
        };
        let Some(intervalle_ms) = intervalle_ms else {
            arreter_chaine(&ctx);
            return Ok(());
        };
        let maintenant = ctx.run(heure_journalisee).await?;
        ctx.set(
            ETAT_PROCHAINE_ECHEANCE,
            maintenant.saturating_add(millis_i64(intervalle_ms)),
        );
        ctx.object_client::<PeriodicClient>(ctx.key())
            .run(generation)
            .send_after(Duration::from_millis(intervalle_ms));
        tick_a_l_abri(Arc::clone(job), cle.to_owned(), due).await?;
        Ok(())
    }
}

/// Les trois valeurs d'état de la chaîne (`Must` de `./periodic.sdd`). Génération absente : `0`
/// — toute génération armée est strictement positive, un `run` reçu sans chaîne armée est donc
/// périmé.
async fn lire_etat(ctx: &ObjectContext<'_>) -> Result<ChainState, HandlerError> {
    Ok(ChainState {
        next_due_ms: ctx.get::<i64>(ETAT_PROCHAINE_ECHEANCE).await?,
        interval_ms: ctx.get::<u64>(ETAT_INTERVALLE).await?,
        generation: ctx.get::<u64>(ETAT_GENERATION).await?.unwrap_or(0),
    })
}

/// Routage de la clé vers sa tâche, avec la trace d'avertissement du `Must` « une clé dont le
/// préfixe n'a pas de `PeriodicJob` enregistrée arrête la chaîne et journalise un avertissement ».
fn tache_vers<'a>(jobs: &'a PeriodicJobs, cle: &str) -> Option<&'a Arc<dyn PeriodicJob>> {
    let trouvee = jobs.job_for(cle);
    if trouvee.is_none() {
        tracing::warn!(
            key = %cle,
            "periodic chain stopped: no job registered for this key prefix"
        );
    }
    trouvee
}

/// Arrêter la chaîne : échéance et intervalle effacés. La génération survit (`Must` : elle
/// n'est jamais effacée) et rend périmés les `run` déjà programmés.
fn arreter_chaine(ctx: &ObjectContext<'_>) {
    ctx.clear(ETAT_PROCHAINE_ECHEANCE);
    ctx.clear(ETAT_INTERVALLE);
}

/// Appliquer la décision de [`plan_start`] : `Keep` ne touche rien ; `Arm` pose les trois
/// valeurs d'état puis `send_after(d)` vers `run(generation)` ; `Stop` pose la génération
/// suivante et efface échéance et intervalle.
fn appliquer_plan(ctx: &ObjectContext<'_>, plan: StartPlan) {
    match plan {
        StartPlan::Keep => {}
        StartPlan::Arm {
            generation,
            next_due_ms,
            interval_ms,
        } => {
            ctx.set(ETAT_GENERATION, generation);
            ctx.set(ETAT_PROCHAINE_ECHEANCE, next_due_ms);
            ctx.set(ETAT_INTERVALLE, interval_ms);
            ctx.object_client::<PeriodicClient>(ctx.key())
                .run(generation)
                .send_after(Duration::from_millis(interval_ms));
        }
        StartPlan::Stop { generation } => {
            ctx.set(ETAT_GENERATION, generation);
            arreter_chaine(ctx);
        }
    }
}

/// Arme la chaîne `key` de l'objet `Periodic` : `POST {ingress_url}/Periodic/{key}/start/send`,
/// corps vide, **sans attendre** la fin du handler (fire-and-forget Restate) ; idempotent, à
/// appeler au démarrage de chaque réplique.
///
/// # Errors
///
/// - [`WorkflowError::InvalidConfig`] (`MRD-WORKFLOW-007`) : `key` hors de la grammaire
///   `[A-Za-z0-9:_-]` sur 1 à 128 octets ou sans `:`, refusée **avant toute requête** ; ou
///   `ingress_url` (ou `admin_url`) invalide par [`WorkflowConfig::validate`].
/// - [`WorkflowError::RestateUnreachable`] (`MRD-WORKFLOW-001`) : ingress injoignable.
/// - [`WorkflowError::RestateRejected`] (`MRD-WORKFLOW-002`) : l'ingress répond hors `2xx`,
///   corps verbatim (comme `trigger_run` de ./client.rs).
pub async fn start_periodic(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    key: &str,
) -> Result<(), WorkflowError> {
    valider_cle(key)?;
    config.validate()?;
    let reponse = http
        .post(format!("{}/Periodic/{}/start/send", config.ingress_url, key))
        .send()
        .await
        .map_err(classify_transport_error)?;
    let statut = reponse.status();
    if !statut.is_success() {
        // Amendement audit-5 (2026-12-21, ./periodic.sdd) : corps d'erreur tronqué à
        // 4 096 octets **avant stockage** dans `RestateRejected` — même plafond et même
        // lecteur que ./client.rs (`RESTATE_ERROR_BODY_BYTES`).
        let corps = read_text_truncated(reponse, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: statut.as_u16(),
            body: corps,
        });
    }
    Ok(())
}

/// Grammaire d'une clé d'objet : `[A-Za-z0-9:_-]`, 1 à 128 octets, contenant au moins un `:` —
/// vérifiée avant toute requête (`./periodic.sdd`, `Scenario` « une clé mal formée est refusée
/// avant toute requête »).
fn valider_cle(cle: &str) -> Result<(), WorkflowError> {
    let correcte = !cle.is_empty()
        && cle.len() <= MAX_CLE_OCTETS
        && cle
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
        && cle.contains(':');
    if correcte {
        return Ok(());
    }
    Err(WorkflowError::InvalidConfig(format!(
        "periodic key must be 1 to {MAX_CLE_OCTETS} bytes of [A-Za-z0-9:_-] containing a ':': {cle}"
    )))
}

/// Le `tick` de `job` pour l'échéance `due_ms`, exécuté sur une tâche tokio dédiée, sa panique
/// rattrapée par la `JoinError` et journalisée (clé seulement) : jamais de boucle de reprise sur
/// une panique (`Must` de `./periodic.sdd`). `restate-sdk` sert ses handlers sur tokio
/// (`http_server`) ; le rattrapage n'a pas de courant porteur hors runtime tokio.
async fn tick_a_l_abri(job: Arc<dyn PeriodicJob>, cle: String, due_ms: i64) -> Result<(), JobUnavailable> {
    let cle_pour_trace = cle.clone();
    let jointure = tokio::spawn(async move { job.tick(&cle, due_ms).await });
    match jointure.await {
        Ok(rendu) => rendu,
        Err(erreur) if erreur.is_panic() => {
            tracing::error!(key = %cle_pour_trace, "periodic tick panicked");
            Ok(())
        }
        Err(_) => {
            tracing::error!(key = %cle_pour_trace, "periodic tick was cancelled");
            Ok(())
        }
    }
}

/// Fermeture de `ctx.run` lisant l'`interval` de `job` (`Must` de `./periodic.sdd` : toute valeur
/// qui décide d'une commande journalisée vient du journal). Un [`JobUnavailable`] est une erreur
/// **retentable** : le bloc `run` est rejoué par Restate, la chaîne n'est pas rompue.
async fn intervalle_journalise(job: Arc<dyn PeriodicJob>, cle: String) -> HandlerResult<Option<u64>> {
    job.interval(&cle)
        .await
        .map(|opt| opt.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)))
        .map_err(|_erreur| HandlerError::from("periodic interval unavailable, retry"))
}

/// Fermeture de `ctx.run` lisant l'heure (`Must` de `./periodic.sdd` : horodatage **journalisé**,
/// rejeu déterministe — jamais de `SystemTime::now` hors d'un `ctx.run`). Avant 1970 (hors
/// réalité du déploiement) : `0`.
async fn heure_journalisee() -> HandlerResult<i64> {
    Ok(maintenant_ms())
}

/// L'instant courant en millisecondes UTC, lu **uniquement** par [`heure_journalisee`] dans un
/// `ctx.run`.
fn maintenant_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// L'état de chaîne de l'objet `Periodic`, réduit à ses trois valeurs (`./periodic.sdd`,
/// `Exposes`) : échéance et intervalle en millisecondes, génération monotone. Structure pure
/// pour rendre [`plan_start`] testable sans Restate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChainState {
    pub(crate) next_due_ms: Option<i64>,
    pub(crate) interval_ms: Option<u64>,
    pub(crate) generation: u64,
}

/// La décision de `start` (`./periodic.sdd`, `Exposes`) : ne rien faire, armer une chaîne de la
/// génération suivante, ou arrêter la chaîne (génération suivante, échéance effacée).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartPlan {
    Keep,
    Arm {
        generation: u64,
        next_due_ms: i64,
        interval_ms: u64,
    },
    Stop {
        generation: u64,
    },
}

/// La décision de `start` hors de Restate (`./periodic.sdd`, `Exposes`) : chaîne **vivante**
/// (`next_due_ms` présent et `maintenant < next_due_ms + 60 000`) de même intervalle → `Keep` ;
/// `interval` `None` → `Stop` s'il existait un état de chaîne, `Keep` sinon ; dans tous les
/// autres cas (absente, échéance dépassée de plus d'une minute, intervalle différent) → `Arm` de
/// la génération suivante, `next_due_ms = maintenant + d`. Les générations des décisions valables
/// sont la génération précédente plus un (l'arithmétique sature à `u64::MAX`, réalité de banc
/// exclue).
#[must_use]
pub(crate) fn plan_start(etat: &ChainState, intervalle_ms: Option<u64>, maintenant_ms: i64) -> StartPlan {
    match intervalle_ms {
        Some(d) => {
            let vivante = etat
                .next_due_ms
                .is_some_and(|due| maintenant_ms < due.saturating_add(MARGE_VIVANTE_MS));
            if vivante && etat.interval_ms == Some(d) {
                StartPlan::Keep
            } else {
                StartPlan::Arm {
                    generation: etat.generation.saturating_add(1),
                    next_due_ms: maintenant_ms.saturating_add(millis_i64(d)),
                    interval_ms: d,
                }
            }
        }
        None => {
            if etat.next_due_ms.is_some() {
                StartPlan::Stop {
                    generation: etat.generation.saturating_add(1),
                }
            } else {
                StartPlan::Keep
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    // ── Tâches factices ──

    /// Tâche de fixture : enregistre dans `recus` chaque clé entière reçue par `tick`.
    struct Sonde {
        prefix: &'static str,
        recus: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl PeriodicJob for Sonde {
        fn prefix(&self) -> &'static str {
            self.prefix
        }
        async fn interval(&self, _key: &str) -> Result<Option<Duration>, JobUnavailable> {
            Ok(Some(Duration::from_secs(3)))
        }
        async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
            self.recus.lock().expect("journal de test").push(key.to_string());
            Ok(())
        }
    }

    /// Tâche de fixture dont `tick` rend toujours `Err(JobUnavailable)` (moitié « rejoué » du
    /// Scenario « un tick indisponible est rejoué, une panique ne l'est pas »).
    struct Indisponible;

    #[async_trait]
    impl PeriodicJob for Indisponible {
        fn prefix(&self) -> &'static str {
            "sonde"
        }
        async fn interval(&self, _key: &str) -> Result<Option<Duration>, JobUnavailable> {
            Ok(Some(Duration::from_secs(3)))
        }
        async fn tick(&self, _key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
            Err(JobUnavailable)
        }
    }

    /// Tâche de fixture dont `tick` panique à son deuxième appel, réussit aux autres ; le
    /// compteur est partagé avec le test (`Arc`) pour l'observer sans `Any`/downcast.
    struct Paniqueuse {
        appels: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PeriodicJob for Paniqueuse {
        fn prefix(&self) -> &'static str {
            "sonde"
        }
        async fn interval(&self, _key: &str) -> Result<Option<Duration>, JobUnavailable> {
            Ok(Some(Duration::from_secs(3)))
        }
        async fn tick(&self, _key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
            let n = self.appels.fetch_add(1, Ordering::SeqCst) + 1;
            assert!(n != 2, "tick de fixture : panique au deuxième appel");
            Ok(())
        }
    }

    /// Se lie à un port libre de la boucle locale puis le relâche : toute connexion suivante est
    /// refusée — l'« ingress injoignable » du test de clé, sans serveur du tout (patron de
    /// `crate::workflow::error::tests`).
    fn port_firme() -> u16 {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        drop(listener);
        addr.port()
    }

    fn client_test() -> reqwest::Client {
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
        else {
            panic!("le client reqwest de test doit se construire");
        };
        client
    }

    /// Scenario « un préfixe se route vers sa tâche » : deux tâches factices `"events"` et
    /// `"triggers"` ; `"events:dispatch"` et `"triggers:7"` atteignent chacune **sa** tâche avec
    /// la **clé entière**. Une clé d'un préfixe inconnu ne route nulle part.
    #[tokio::test]
    async fn un_prefixe_se_route_vers_sa_tache() {
        let recus_events = Arc::new(Mutex::new(Vec::new()));
        let recus_triggers = Arc::new(Mutex::new(Vec::new()));
        let mut jobs = PeriodicJobs::default();
        jobs.register(Arc::new(Sonde {
            prefix: "events",
            recus: Arc::clone(&recus_events),
        }))
        .expect("le préfixe « events » est libre");
        jobs.register(Arc::new(Sonde {
            prefix: "triggers",
            recus: Arc::clone(&recus_triggers),
        }))
        .expect("le préfixe « triggers » est libre");

        for cle in ["events:dispatch", "triggers:7"] {
            let trouvee = jobs
                .job_for(cle)
                .unwrap_or_else(|| panic!("la clé {cle} doit atteindre sa tâche"));
            trouvee.tick(cle, 0).await.expect("la sonde rend Ok sur son tick");
        }
        assert_eq!(
            *recus_events.lock().expect("journal events"),
            vec!["events:dispatch".to_string()],
            "la clé du préfixe « events » atteint la tâche events avec la clé entière"
        );
        assert_eq!(
            *recus_triggers.lock().expect("journal triggers"),
            vec!["triggers:7".to_string()],
            "la clé du préfixe « triggers » atteint la tâche triggers avec la clé entière"
        );
        assert!(
            jobs.job_for("inconnu:1").is_none(),
            "aucune tâche sous le préfixe « inconnu »"
        );
    }

    /// Scenario « register refuse un préfixe mauvais ou pris » : sur un registre portant
    /// `"events"`, un second `"events"`, le préfixe vide et `"Ev:ents"` rendent chacun
    /// `InvalidConfig` (`MRD-WORKFLOW-007`) et le registre reste inchangé (un préfixe neuf
    /// s'enregistre toujours après les échecs, `"events"` reste unique et routable).
    #[test]
    fn register_refuse_un_prefixe_mauvais_ou_pris() {
        let refusables: [(&str, &str); 3] = [
            ("events", "second « events » : préfixe déjà pris"),
            ("", "préfixe vide"),
            ("Ev:ents", "hors grammaire [a-z0-9-] et portant un « : »"),
        ];
        let mut jobs = PeriodicJobs::default();
        jobs.register(Arc::new(Sonde {
            prefix: "events",
            recus: Arc::new(Mutex::new(Vec::new())),
        }))
        .expect("le premier « events » s'enregistre");
        for (prefix, quoi) in refusables {
            let err = jobs
                .register(Arc::new(Sonde {
                    prefix,
                    recus: Arc::new(Mutex::new(Vec::new())),
                }))
                .expect_err(quoi);
            assert!(
                matches!(err, WorkflowError::InvalidConfig(_)),
                "attendu InvalidConfig pour {quoi}, rendu : {err}"
            );
            assert!(
                err.to_string()
                    .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
                "le code 007 doit ouvrir le rendu, rendu : {err}"
            );
        }
        // Registre inchangé : « events » reste routable et un préfixe neuf s'enregistre encore.
        assert!(jobs.job_for("events:dispatch").is_some(), "« events » est intact");
        jobs.register(Arc::new(Sonde {
            prefix: "feeds",
            recus: Arc::new(Mutex::new(Vec::new())),
        }))
        .expect("les refus n'ont rien corrompu : « feeds » s'enregistre");
        assert!(jobs.job_for("feeds:x").is_some());
    }

    /// Scenario « une clé mal formée est refusée avant toute requête » : `""`,
    /// `"sans-deux-points"`, `"a/b:c"` et une clé de 129 octets rendent chacune `InvalidConfig`
    /// (`MRD-WORKFLOW-007`) **sans contacter l'ingress** — l'ingress de ce test est un port
    /// refusant : un appel réseau aurait rendu `RestateUnreachable` (`001`), jamais `007`.
    #[tokio::test]
    async fn une_cle_mal_formee_est_refusee_avant_toute_requete() {
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", port_firme()),
            ingress_url: format!("http://127.0.0.1:{}", port_firme()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let cle_129 = format!("x:{}", "y".repeat(127));
        assert_eq!(cle_129.len(), 129, "la fixture doit faire 129 octets");
        for cle in ["", "sans-deux-points", "a/b:c", cle_129.as_str()] {
            let rendu = start_periodic(&config, &client_test(), cle).await;
            let Err(err) = rendu else {
                panic!("la clé {cle:?} devait être refusée, rendu : Ok");
            };
            assert!(
                matches!(err, WorkflowError::InvalidConfig(_)),
                "la clé {cle:?} doit rendre InvalidConfig avant toute requête, rendu : {err}"
            );
            assert!(
                err.to_string()
                    .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
                "le code 007 doit ouvrir le rendu, rendu : {err}"
            );
        }
    }

    /// Moitié rattrapable du Scenario « une chaîne survit à l'échec de son travail » : le seam
    /// `tick_a_l_abri` rattrape la panique du deuxième appel de `tick` sans la propager, et la
    /// tâche est rappelée après (la chaîne n'est pas rompue). La survie sur un vrai banc Restate
    /// s'exerce dans `/tests/workflow_periodic.rs`.
    #[tokio::test]
    async fn un_tick_qui_panique_est_rattrape_sans_rompre_la_chaine() {
        let appels = Arc::new(AtomicUsize::new(0));
        let tache: Arc<dyn PeriodicJob> = Arc::new(Paniqueuse {
            appels: Arc::clone(&appels),
        });
        tick_a_l_abri(Arc::clone(&tache), "sonde:a".to_string(), 0)
            .await
            .expect("une panique est rattrapée : le seam rend Ok");
        tick_a_l_abri(Arc::clone(&tache), "sonde:a".to_string(), 0)
            .await
            .expect("une panique est rattrapée : le seam rend Ok");
        tick_a_l_abri(tache, "sonde:a".to_string(), 0)
            .await
            .expect("une panique est rattrapée : le seam rend Ok");
        assert_eq!(
            appels.load(Ordering::SeqCst),
            3,
            "les trois ticks ont été tentés : la panique du deuxième n'a rompu ni l'appel ni la suite"
        );
    }

    /// Scenario « un tick indisponible est rejoué, une panique ne l'est pas » : la couture du
    /// tick rend le `Err(JobUnavailable)` **propagé** (Restate rejouera le handler, donc ce même
    /// tick), alors que la panique d'une autre tâche rend `Ok` (journalisée, clé seulement —
    /// jamais de boucle de reprise sur une panique).
    #[tokio::test]
    async fn un_tick_indisponible_est_rejoue_une_panique_ne_l_est_pas() {
        let indisponible: Arc<dyn PeriodicJob> = Arc::new(Indisponible);
        let rendu = tick_a_l_abri(indisponible, "sonde:u".to_string(), 1_700_000_000_000).await;
        assert_eq!(
            rendu.err(),
            Some(JobUnavailable),
            "le `Err(JobUnavailable)` de `tick` est propagé par la couture — le tick sera rejoué"
        );
        let paniqueuse: Arc<dyn PeriodicJob> = Arc::new(Paniqueuse {
            appels: Arc::new(AtomicUsize::new(1)),
        });
        let rendu = tick_a_l_abri(paniqueuse, "sonde:p".to_string(), 1_700_000_000_000).await;
        assert!(rendu.is_ok(), "la panique est rattrapée et vaut Ok : {rendu:?}");
    }

    /// Scenario « `plan_start` décide sans Restate » : table complète — état vide → `Arm`, vivant
    /// de même intervalle → `Keep`, vivant d'un autre intervalle → `Arm`, dépassé de 61 s →
    /// `Arm`, vivant avec `interval` `None` → `Stop` ; chaque `Arm`/`Stop` porte la génération
    /// précédente plus un. Le cas « état absent avec `None` → `Keep` » ferme le `Must`
    /// (« `Stop` si un état de chaîne existait, `Keep` sinon »).
    #[test]
    fn plan_start_decide_sans_restate() {
        const D3: u64 = 3_000;
        const D30: u64 = 30_000;
        let maintenant: i64 = 1_700_000_000_000;

        let vide = ChainState {
            next_due_ms: None,
            interval_ms: None,
            generation: 0,
        };
        assert_eq!(
            plan_start(&vide, Some(D3), maintenant),
            StartPlan::Arm {
                generation: 1,
                next_due_ms: maintenant.saturating_add(i64::try_from(D3).unwrap_or(i64::MAX)),
                interval_ms: D3,
            },
            "état vide : armer"
        );

        let vivant = ChainState {
            next_due_ms: Some(maintenant.saturating_add(15_000)),
            interval_ms: Some(D3),
            generation: 4,
        };
        assert_eq!(
            plan_start(&vivant, Some(D3), maintenant),
            StartPlan::Keep,
            "chaîne vivante de même intervalle : ne rien faire"
        );
        assert_eq!(
            plan_start(&vivant, Some(D30), maintenant),
            StartPlan::Arm {
                generation: 5,
                next_due_ms: maintenant.saturating_add(i64::try_from(D30).unwrap_or(i64::MAX)),
                interval_ms: D30,
            },
            "intervalle différent : réarmer sur le nouveau, sans seconde chaîne"
        );
        assert_eq!(
            plan_start(&vivant, None, maintenant),
            StartPlan::Stop { generation: 5 },
            "`interval` `None` sur chaîne vivante : arrêter, génération + 1"
        );

        let depasse = ChainState {
            next_due_ms: Some(maintenant.saturating_sub(61_000)),
            interval_ms: Some(D3),
            generation: 7,
        };
        assert_eq!(
            plan_start(&depasse, Some(D3), maintenant),
            StartPlan::Arm {
                generation: 8,
                next_due_ms: maintenant.saturating_add(i64::try_from(D3).unwrap_or(i64::MAX)),
                interval_ms: D3,
            },
            "échéance dépassée de 61 s (chaîne suspendue) : réarmer"
        );

        assert_eq!(
            plan_start(&vide, None, maintenant),
            StartPlan::Keep,
            "aucun état de chaîne et `interval` `None` : rien à arrêter"
        );
    }

    /// `Exposes` « `start_periodic` poste `POST {ingress_url}/Periodic/{key}/start/send`, corps
    /// vide » : un mini-serveur capte la ligne de requête et le corps (patron des mini-serveurs
    /// de `crate::workflow::error::tests` et de ./dispatch.rs) et répond `202`.
    #[tokio::test]
    async fn start_periodic_poste_sur_start_send_sans_corps() {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let Ok(lu) = std::io::Read::read(&mut stream, &mut chunk) else {
                    return;
                };
                if lu == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..lu]);
                if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                    break;
                }
            }
            let requete = String::from_utf8_lossy(&buf).into_owned();
            let tete = "HTTP/1.1 202 Accepted\r\nconnection: close\r\n\r\n";
            let _ = std::io::Write::write_all(&mut stream, tete.as_bytes());
            let _ = std::io::Write::flush(&mut stream);
            let _ = tx.send(requete);
        });
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", addr.port()),
            ingress_url: format!("http://127.0.0.1:{}", addr.port()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let rendu = start_periodic(&config, &client_test(), "sonde:a").await;
        assert!(rendu.is_ok(), "le /send doit être accepté (202) : {rendu:?}");
        let Ok(requete) = rx.recv_timeout(std::time::Duration::from_secs(10)) else {
            panic!("aucune requête n'a été reçue par le mini-serveur");
        };
        let premiere_ligne = requete.lines().next().unwrap_or_default().to_string();
        assert!(
            premiere_ligne.starts_with("POST /Periodic/sonde:a/start/send HTTP/"),
            "l'armement doit être un fire-and-forget `/start/send`, requête reçue : {requete}"
        );
        let fin_des_en_tetes = requete
            .find("\r\n\r\n")
            .unwrap_or_else(|| panic!("requête sans fin d'en-têtes : {requete}"));
        let corps = &requete[fin_des_en_tetes + 4..];
        assert!(corps.is_empty(), "le corps doit être vide, reçu : {corps:?}");
    }

    /// Scenario « le corps d'erreur de start est tronqué avant stockage (audit-5e) » : un
    /// ingress factice répond `500` avec un corps de 100 Kio → `RestateRejected { body }`
    /// porte au plus 4 096 octets. La troncature est **avant stockage** dans la variante
    /// (amendement audit-5 de ./periodic.sdd, via `crate::http_body::read_text_truncated` et
    /// `crate::workflow::client::RESTATE_ERROR_BODY_BYTES`), pas seulement au rendu `Display`.
    #[tokio::test]
    async fn corps_erreur_de_start_tronque_avant_stockage() {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let Ok(lu) = std::io::Read::read(&mut stream, &mut chunk) else {
                    return;
                };
                if lu == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..lu]);
                if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                    break;
                }
            }
            let tete =
                "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 100000\r\nconnection: close\r\n\r\n";
            let _ = std::io::Write::write_all(&mut stream, tete.as_bytes());
            // Le client s'arrête de lire à 4 096 octets puis referme la connexion :
            // l'écriture du reste du corps peut échouer (pipe rompu), sans conséquence
            // sur le contrat testé — le corps stocké est ce qui a été lu sous plafond.
            for piece in vec![b'x'; 100_000].chunks(4096) {
                if std::io::Write::write_all(&mut stream, piece).is_err() {
                    break;
                }
            }
            let _ = std::io::Write::flush(&mut stream);
        });
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", addr.port()),
            ingress_url: format!("http://127.0.0.1:{}", addr.port()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let rendu = start_periodic(&config, &client_test(), "sonde:a").await;
        let Err(err) = rendu else {
            panic!("le 500 avec un corps de 100 Kio devait rendre un Err");
        };
        let WorkflowError::RestateRejected { status, body } = err else {
            panic!("variante attendue RestateRejected : {err:?}");
        };
        assert_eq!(status, 500, "le statut observé est reporté");
        assert!(
            body.len() <= 4_096,
            "le corps stocké porte au plus 4 096 octets (tronqué avant stockage) : {}",
            body.len()
        );
    }
}
