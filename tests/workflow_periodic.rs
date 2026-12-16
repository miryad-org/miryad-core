//! Crate d'intégration rattachée à `src/workflow/periodic.sdd` : les six `Scenario` qui exigent
//! un vrai `restate-server` (objets virtuels, `send_after`, suspension/reprise de chaîne, marge
//! d'une minute de `start`). Contrairement aux scénarios unitaires inline de `./periodic.rs`
//! (routage, `register`, validation de clé, rattrapage de panique), ceux-ci ne se prouvent que
//! contre Restate : conteneur `podman` (image `docker.restate.dev/restatedev/restate:1.8.1`,
//! réseau hôte, ports libres — banc de `./workflow_restate.rs`), l'objet `Periodic` servi dans le
//! processus de test avec une `PeriodicJob` de fixture, et l'armement par `start_periodic`.
//!
//! Tous `#[ignore]` : ils exigent `podman` et l'image, ce que ni la batterie ni la CI n'ont.
//! Lancement explicite :
//! `cargo test --no-default-features --features workflow --test workflow_periodic -- --ignored`.
//! Cas `[ ]` tant qu'une exécution réelle sur le banc n'a pas eu lieu (même clause que AC-16 de
//! `./interpreter.sdd`).

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie.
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

use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use miryad_core::workflow::WorkflowConfig;
use miryad_core::workflow::periodic::JobUnavailable;
use miryad_core::workflow::periodic::Periodic;
use miryad_core::workflow::periodic::PeriodicJob;
use miryad_core::workflow::periodic::PeriodicJobs;
use miryad_core::workflow::periodic::start_periodic;
use miryad_core::workflow::register_deployment;
use restate_sdk::prelude::Endpoint;
use restate_sdk::prelude::HttpServer;

const IMAGE: &str = "docker.restate.dev/restatedev/restate:1.8.1";

/// Intervalle commun de toutes les chaînes de fixture : assez lent pour que le restate-server
/// journalise distinctement chaque tick, assez rapide pour que les fenêtres de mesure tiennent.
const TICK: Duration = Duration::from_secs(3);

fn libre_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("un port libre doit être obtenable")
}

/// Conteneur Restate jetable : supprimé au `Drop`, même sur échec de test (patron de
/// `./workflow_restate.rs`).
struct RestateConteneur {
    nom: String,
}

impl Drop for RestateConteneur {
    fn drop(&mut self) {
        let _ = Command::new("podman").args(["rm", "-f", &self.nom]).output();
    }
}

/// Conteneur `restate-server` jetable, réseau hôte ; rend ses ports ingress et admin, plus un
/// port applicatif **non bindé** que la pile du test lie elle-même (pour pouvoir la relier après
/// une interruption de service — scénarios de suspension).
fn lancer_une_fois() -> (RestateConteneur, u16, u16, u16) {
    let (ingress, admin, node, app) = (libre_port(), libre_port(), libre_port(), libre_port());
    let nom = format!("miryad-periodic-test-{app}");
    let lance = Command::new("podman")
        .args(["run", "-d", "--name", &nom, "--network=host"])
        .args([
            "-e",
            &format!("RESTATE_INGRESS__BIND_ADDRESS=127.0.0.1:{ingress}"),
        ])
        .args(["-e", &format!("RESTATE_ADMIN__BIND_ADDRESS=127.0.0.1:{admin}")])
        .args(["-e", &format!("RESTATE_BIND_ADDRESS=127.0.0.1:{node}")])
        .args([
            "-e",
            &format!("RESTATE_ADVERTISED_ADDRESS=http://127.0.0.1:{node}"),
        ])
        .arg(IMAGE)
        .output()
        .expect("podman doit être installé");
    assert!(
        lance.status.success(),
        "podman run a échoué : {}",
        String::from_utf8_lossy(&lance.stderr)
    );
    (RestateConteneur { nom }, ingress, admin, app)
}

/// Lance Restate et attend son admin API. `libre_port` libère chaque port avant que le serveur ne
/// le prenne : un conteneur mort ou muet est journalisé puis relancé sur des ports neufs, trois
/// essais au plus.
async fn lancer_conteneur() -> (RestateConteneur, u16, u16, u16) {
    let http = reqwest::Client::new();
    for essai in 1..=3 {
        let (conteneur, ingress, admin, app) = lancer_une_fois();
        let sante = format!("http://127.0.0.1:{admin}/health");
        let echeance = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while std::time::Instant::now() < echeance {
            if http
                .get(&sante)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                return (conteneur, ingress, admin, app);
            }
            let etat = Command::new("podman")
                .args(["inspect", "-f", "{{.State.Running}}", &conteneur.nom])
                .output();
            if etat.is_ok_and(|o| String::from_utf8_lossy(&o.stdout).trim() == "false") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        if let Ok(journal) = Command::new("podman")
            .args(["logs", "--tail", "50", &conteneur.nom])
            .output()
        {
            println!(
                "Restate indisponible (essai {essai}/3, ingress {ingress}, admin {admin}) :\n{}{}",
                String::from_utf8_lossy(&journal.stdout),
                String::from_utf8_lossy(&journal.stderr)
            );
        }
    }
    panic!("Restate n'a démarré à aucun des trois essais (journaux ci-dessus)");
}

// ——— Tâche de fixture ———

/// `PeriodicJob` de fixture, préfixe `"sonde"` : comptabilise les tentatives de `tick`
/// (`appels`), journalise les ticks réussis (`horloge` : `(clé, millisecondes UTC)`), et se
/// règle par scenario :
/// - `panique_au` : `tick` panique à la Nième tentative (survie de la chaîne) ;
/// - `arret_apres` : `interval` rend `None` dès `arret_apres` tentatives (arrêt de chaîne),
///   jusqu'à ce que `relance` soit posé (le `start` ultérieur qui réarme) ;
/// - `intervalle_ms` : l'intervalle courant, modifiable en cours de route (réarmement par
///   `start_periodic` sur un intervalle changé — scenario « un intervalle modifié… »).
struct Sonde {
    intervalle_ms: AtomicU64,
    appels: AtomicUsize,
    horloge: Mutex<Vec<(String, u128)>>,
    panique_au: Option<usize>,
    arret_apres: Option<usize>,
    relance: AtomicBool,
}

impl Sonde {
    fn reglee(intervalle: Duration, panique_au: Option<usize>, arret_apres: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            intervalle_ms: AtomicU64::new(u64::try_from(intervalle.as_millis()).unwrap_or(u64::MAX)),
            appels: AtomicUsize::new(0),
            horloge: Mutex::new(Vec::new()),
            panique_au,
            arret_apres,
            relance: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl PeriodicJob for Sonde {
    fn prefix(&self) -> &'static str {
        "sonde"
    }
    async fn interval(&self, _key: &str) -> Result<Option<Duration>, JobUnavailable> {
        if let Some(n) = self.arret_apres
            && self.appels.load(Ordering::SeqCst) >= n
            && !self.relance.load(Ordering::SeqCst)
        {
            return Ok(None);
        }
        Ok(Some(Duration::from_millis(
            self.intervalle_ms.load(Ordering::SeqCst),
        )))
    }
    async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
        let n = self.appels.fetch_add(1, Ordering::SeqCst) + 1;
        assert!(
            self.panique_au != Some(n),
            "tick de fixture : panique à la tentative {n}"
        );
        let instant = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        self.horloge
            .lock()
            .expect("horloge de fixture")
            .push((key.to_string(), instant));
        Ok(())
    }
}

// ——— Pile de test ———

/// Pile d'un scenario : conteneur, endpoint `Periodic` servi dans le processus (relable après
/// interruption), configuration Restate et registre de la tâche de fixture.
struct Pile {
    _conteneur: RestateConteneur,
    config: WorkflowConfig,
    http: reqwest::Client,
    jobs: PeriodicJobs,
    port_app: u16,
    serveur: Option<tokio::task::JoinHandle<()>>,
}

impl Pile {
    /// Conteneur + endpoint liant `Periodic` (la tâche de fixture) + attente de l'admin API +
    /// `register_deployment`.
    async fn demarrer(job: Arc<dyn PeriodicJob>) -> Self {
        let mut jobs = PeriodicJobs::default();
        jobs.register(job)
            .expect("la fixture s'enregistre sous « sonde »");
        let (conteneur, ingress, admin, app) = lancer_conteneur().await;
        let mut pile = Self {
            _conteneur: conteneur,
            config: WorkflowConfig {
                admin_url: format!("http://127.0.0.1:{admin}"),
                ingress_url: format!("http://127.0.0.1:{ingress}"),
                deployment_url: format!("http://127.0.0.1:{app}"),
            },
            http: reqwest::Client::new(),
            jobs,
            port_app: app,
            serveur: None,
        };
        pile.relier_endpoint().await;
        pile.enregistrer().await;
        pile
    }

    /// Lie l'endpoint à `port_app` et le sert (à la première mise en route comme après une
    /// interruption : le port a été libéré par l'`abort` du task précédent).
    async fn relier_endpoint(&mut self) {
        let endpoint = Endpoint::builder().bind(Periodic::new(self.jobs.clone())).build();
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", self.port_app))
            .await
            .expect("le port de l'endpoint doit se binder");
        self.serveur = Some(tokio::spawn(HttpServer::new(endpoint).serve(listener)));
    }

    /// Mort du service : le task de service est abîmé, le port libéré — la chaîne se suspend
    /// côté Restate (pas de rafale de rattrapage mesurée, DSD `triggers#OI-1`).
    fn tuer_service(&mut self) {
        if let Some(serveur) = self.serveur.take() {
            serveur.abort();
        }
    }

    /// Relance du service après interruption, puis re-registrement du déploiement (idempotent).
    async fn relancer_service(&mut self) {
        // Laisse le port se libérer avant la nouvelle liaison.
        tokio::time::sleep(Duration::from_millis(250)).await;
        self.relier_endpoint().await;
        self.enregistrer().await;
    }

    async fn enregistrer(&self) {
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let up = self
                .http
                .get(format!("{}/health", self.config.admin_url))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            if up {
                break;
            }
            assert!(Instant::now() < deadline, "Restate n'a pas démarré en 60 s");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        register_deployment(&self.config, &self.http)
            .await
            .expect("l'enregistrement du déploiement doit réussir");
    }

    async fn arme(&self, cle: &str) {
        start_periodic(&self.config, &self.http, cle)
            .await
            .unwrap_or_else(|err| panic!("start_periodic({cle}) doit réussir : {err}"));
    }
}

// ——— Observation de l'horloge de fixture ———

fn maintenant_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}

/// Horodatage du premier tick de `cle` journalisé depuis `depuis_ms` (la marque) — base des
/// décomptes « sans doublon » et « sans rafale » : des ticks de rattrapage simultanés au premier
/// tick repris tombent dans la fenêtre, quel que soit le délai de détection du test.
fn premier_tick(sonde: &Sonde, cle: &str, depuis_ms: u128) -> u128 {
    sonde
        .horloge
        .lock()
        .expect("horloge de fixture")
        .iter()
        .filter(|(k, t)| k == cle && *t >= depuis_ms)
        .map(|(_, t)| *t)
        .min()
        .expect("un tick repris a été observé")
}

fn compte(sonde: &Sonde, cle: &str, depuis_ms: u128) -> usize {
    sonde
        .horloge
        .lock()
        .expect("horloge de fixture")
        .iter()
        .filter(|(k, t)| k == cle && *t >= depuis_ms)
        .count()
}

/// Attend que `n` ticks (réussis) de `cle` aient été journalisés depuis `depuis_ms`, dans la
/// `fenetre` — échec explicite au-delà.
async fn attendre_ticks(sonde: &Sonde, cle: &str, depuis_ms: u128, n: usize, fenetre: Duration) {
    let echeance = Instant::now() + fenetre;
    loop {
        if compte(sonde, cle, depuis_ms) >= n {
            return;
        }
        assert!(
            Instant::now() < echeance,
            "{n} tick(s) de {cle} attendu(s) dans {fenetre:?} depuis la marque, observés : {}",
            compte(sonde, cle, depuis_ms)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ============================================================================
// Scenario : start est idempotent (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image docker.restate.dev/restatedev/restate:1.8.1 ; lancement : \
            cargo test --no-default-features --features workflow --test workflow_periodic -- --ignored"]
async fn start_est_idempotent() {
    let sonde = Sonde::reglee(TICK, None, None);
    let pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:a").await;
    // Second appel pour la même clé : la chaîne ne doit pas se dupliquer.
    pile.arme("sonde:a").await;
    attendre_ticks(&sonde, "sonde:a", 0, 2, Duration::from_secs(10)).await;

    let t0 = maintenant_ms();
    let avant = compte(&sonde, "sonde:a", 0);
    pile.arme("sonde:b").await;
    tokio::time::sleep(Duration::from_secs(7)).await;
    let delta_a = compte(&sonde, "sonde:a", t0);
    // Fenêtre de 7 s à 3 s : une chaîne = 1 à 3 ticks ; une chaîne dupliquée en produirait ≥ 4.
    assert!(
        (1..=3).contains(&delta_a),
        "la première clé ne produit qu'une chaîne (1 à 3 ticks en 7 s), observés : {delta_a}"
    );
    let b = compte(&sonde, "sonde:b", 0);
    assert!(
        b >= 1,
        "la seconde clé a sa chaîne indépendante, ticks « b » : {b}"
    );
    let _ = avant;
}

// ============================================================================
// Scenario : une chaîne survit à l'échec de son travail (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image ; même banc que start_est_idempotent"]
async fn une_chaine_survit_a_l_echec_de_son_travail() {
    let sonde = Sonde::reglee(TICK, Some(2), None); // panique à la 2e tentative
    let pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:ko").await;
    // Quatre intervalles : t≈3 (tick 1), t≈6 (tick 2 : panique), t≈9, t≈12. Attente bornée plutôt
    // que sommeil fixe : un runner chargé décale les ticks sans rompre la chaîne.
    let limite = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < limite
        && (sonde.appels.load(Ordering::SeqCst) < 4 || compte(&sonde, "sonde:ko", 0) < 3)
    {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let tentatives = sonde.appels.load(Ordering::SeqCst);
    let reussis = compte(&sonde, "sonde:ko", 0);
    assert!(
        tentatives >= 4 && reussis >= 3,
        "les ticks suivants la panique (2e tentative) ont bien lieu : tentatives {tentatives}, \
         réussis {reussis} — la panique est journalisée, la chaîne n'est pas rompue"
    );
}

// ============================================================================
// Scenario : interval None arrête la chaîne (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image ; même banc que start_est_idempotent"]
async fn interval_none_arrete_la_chaine() {
    let sonde = Sonde::reglee(TICK, None, Some(2)); // None dès la 3e lecture d'interval
    let pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:stop").await;
    attendre_ticks(&sonde, "sonde:stop", 0, 2, Duration::from_secs(12)).await;
    // Le troisième `run` lit `interval` → None : état effacé, la chaîne s'arrête.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let marque = maintenant_ms();
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert_eq!(
        compte(&sonde, "sonde:stop", marque),
        0,
        "aucun tick après le deuxième n'a lieu"
    );
    // Un `start` ultérieur réarme : l'état ayant été effacé et `interval` rendu de nouveau
    // `Some` (relance posée), la chaîne repart.
    sonde.relance.store(true, Ordering::SeqCst);
    pile.arme("sonde:stop").await;
    attendre_ticks(&sonde, "sonde:stop", marque, 1, Duration::from_secs(10)).await;
}

// ============================================================================
// Scenario : une chaîne suspendue est réarmée par start (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image ; dure ~2 min ; même banc que start_est_idempotent"]
async fn une_chaine_suspendue_est_rearmee_par_start() {
    let sonde = Sonde::reglee(TICK, None, None);
    let mut pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:susp").await;
    attendre_ticks(&sonde, "sonde:susp", 0, 1, Duration::from_secs(10)).await;
    // Service arrêté plus de 60 s au-delà de l'échéance : la chaîne se suspend, sans erreur
    // (DSD `triggers#OI-1`).
    pile.tuer_service();
    tokio::time::sleep(Duration::from_secs(75)).await;
    pile.relancer_service().await;
    let marque = maintenant_ms();
    pile.arme("sonde:susp").await;
    // Reprise au plus 10 s (plafond `max_interval`, DSD `triggers#DEC-9`) plus un intervalle
    // (3 s) après la relance, avec 2 s de marge : 15 s.
    attendre_ticks(&sonde, "sonde:susp", marque, 1, Duration::from_secs(15)).await;
    // Le décompte du « sans doublon » démarre au premier tick repris, pas de la relance :
    // ~9 s à 3 s, une chaîne unique rend 2 à 4 ticks, une doublée ≥ 6.
    let t_repris = premier_tick(&sonde, "sonde:susp", marque);
    tokio::time::sleep(Duration::from_secs(9)).await;
    let apres = compte(&sonde, "sonde:susp", t_repris);
    assert!(
        apres <= 5,
        "reprise sans doublon (fenêtre ~9 s après le premier tick repris, chaîne unique : \
         ≤ 5 ticks), observés : {apres}"
    );
}

// ============================================================================
// Scenario : la mort du service en plein cycle ne produit pas de rafale (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image ; dure ~45 s ; même banc que start_est_idempotent"]
async fn la_mort_du_service_en_plein_cycle_ne_produit_pas_de_rafale() {
    let sonde = Sonde::reglee(TICK, None, None);
    let mut pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:raf").await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    // 15 s d'indisponibilité : l'échéance ne dépasse pas la marge d'une minute — à la relance,
    // la chaîne reprend à l'intervalle normal, sans tick de rattrapage multiple.
    pile.tuer_service();
    tokio::time::sleep(Duration::from_secs(15)).await;
    let marque = maintenant_ms();
    pile.relancer_service().await;
    // Premier tick au plus 10 s (plafond `max_interval`, DSD `triggers#DEC-9`) plus un
    // intervalle (3 s) après la relance, avec 2 s de marge : 15 s.
    attendre_ticks(&sonde, "sonde:raf", marque, 1, Duration::from_secs(15)).await;
    // Décompte du « sans rafale » à partir du premier tick repris, pas de la relance :
    // ~12 s à 3 s, une chaîne normale = 4 à 5 ticks ; une rafale de rattrapage (ou une chaîne
    // doublée) en produirait davantage d'un coup.
    let t_repris = premier_tick(&sonde, "sonde:raf", marque);
    tokio::time::sleep(Duration::from_secs(12)).await;
    let fenetre = compte(&sonde, "sonde:raf", t_repris);
    assert!(
        fenetre <= 6,
        "les ticks reprennent à l'intervalle normal, sans rattrapage : {fenetre} ticks en ~12 s \
         après le premier tick repris"
    );
    assert!(
        fenetre >= 3,
        "la chaîne a repris normalement : {fenetre} ticks en ~12 s après le premier tick repris"
    );
}

// ============================================================================
// Scenario : un intervalle modifié ne crée pas de seconde chaîne (banc Restate)
// ============================================================================

#[tokio::test]
#[ignore = "exige podman et l'image ; même banc que start_est_idempotent"]
async fn un_intervalle_modifie_ne_cree_pas_de_seconde_chaine() {
    let sonde = Sonde::reglee(Duration::from_secs(30), None, None);
    let pile = Pile::demarrer(Arc::clone(&sonde) as Arc<dyn PeriodicJob>).await;
    pile.arme("sonde:int").await;
    // L'intervalle passe de 30 s à 3 s et `start_periodic` est rappelé : `start` doit réarmer la
    // MÊME chaîne (génération suivante), jamais en doubler une seconde sur l'ancien rythme.
    sonde.intervalle_ms.store(3_000, Ordering::SeqCst);
    pile.arme("sonde:int").await;
    let t0 = maintenant_ms();
    attendre_ticks(&sonde, "sonde:int", t0, 1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    let fenetre = compte(&sonde, "sonde:int", t0);
    // ~ 10 à 20 s à 3 s : une chaîne unique = au plus 7 ticks ; une chaîne doublée sur un rythme
    // partagé en produirait au moins 9. Aucun tick n'était attendu avant le réarmement (30 s).
    assert!(
        fenetre >= 3,
        "les ticks arrivent toutes les 3 s : {fenetre} ticks depuis le réarmement"
    );
    assert!(
        fenetre <= 8,
        "un seul tick par échéance, pas de seconde chaîne : {fenetre} ticks depuis le réarmement"
    );
}
