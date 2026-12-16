//! Couture d'exécution des widgets scriptés (`./executor.sdd`) : trait `ScriptExecutor` et
//! `CrateExecutor`, enveloppe de `ScriptRunner::run_cancellable` (`/src/lymaille/script_runner.sdd`).
//! Rien des droits, plafonds ou montage n'est réimplémenté ici : seule la traduction des erreurs
//! typées de `lymaille` en `DashboardsError` à messages fixes vit dans ce fichier.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;
use vynil_core::cancel::CancelToken;

use crate::dashboards::error::DashboardsError;
use crate::lymaille::error::LymailleError;
use crate::lymaille::script_runner::{ScriptLimits, ScriptRunner};

/// Service d'exécution d'un script de widget par l'appelant (`./service.sdd`) : les tests
/// injectent un exécuteur factice, la production [`CrateExecutor`].
#[async_trait]
pub trait ScriptExecutor: Send + Sync {
    /// Exécute `source` sous `subject` dans le contexte `context`, annulable par `cancel`.
    ///
    /// # Errors
    ///
    /// `DashboardsError` : `017`..`020`, `022`, `023`, `024` (table de [`translate`]).
    async fn execute(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        cancel: &CancelToken,
    ) -> Result<JsonValue, DashboardsError>;
}

/// Exécuteur de production : [`ScriptRunner`] de `lymaille` et les plafonds donnés par l'hôte,
/// transmis tels quels à `run_cancellable`. Le jeton d'un serveur MCP en mode `forward` n'est
/// jamais transmis (`None`), et aucun `ScriptRunner` n'est construit ici.
pub struct CrateExecutor {
    runner: Arc<ScriptRunner>,
    limits: ScriptLimits,
}

impl CrateExecutor {
    /// L'exécuteur branché sur un `ScriptRunner` partagé et les plafonds de l'hôte.
    #[must_use]
    pub fn new(runner: Arc<ScriptRunner>, limits: ScriptLimits) -> Self {
        Self { runner, limits }
    }
}

#[async_trait]
impl ScriptExecutor for CrateExecutor {
    async fn execute(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        cancel: &CancelToken,
    ) -> Result<JsonValue, DashboardsError> {
        self.runner
            .run_cancellable(context, subject, source, &self.limits, None, cancel)
            .await
            .map_err(translate)
    }
}

/// Table de traduction `LymailleError` → `DashboardsError` (`./executor.sdd`, `Exposes`) :
/// erreurs typées de script mappées une à une, droits et sujet inconnu en `Forbidden` (`022`),
/// annulation en `Cancelled` (`023`), toute autre variante en `Internal` (`024`) à message fixe,
/// la cause étant journalisée et jamais rendue.
pub(crate) fn translate(error: LymailleError) -> DashboardsError {
    match error {
        LymailleError::ScriptTimeout => DashboardsError::ScriptTimeout,
        LymailleError::ScriptOperationLimit => DashboardsError::ScriptOperationLimit,
        LymailleError::ScriptResultTooLarge => DashboardsError::ScriptResultTooLarge,
        LymailleError::ScriptFailed(message) => DashboardsError::ScriptFailed { message },
        LymailleError::ScriptCancelled => DashboardsError::Cancelled,
        LymailleError::Forbidden(_) | LymailleError::UnknownSubject => DashboardsError::Forbidden,
        cause => {
            // `./executor.sdd` `Must` : la cause d'une panne interne est journalisée, jamais rendue.
            tracing::error!(
                cause = %cause,
                "dashboards::scripted::executor: panne interne lymaille traduite en Internal"
            );
            DashboardsError::Internal
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use sea_orm::DatabaseConnection;
    use serde_json::{Value as JsonValue, json};
    use vynil_core::cancel::CancelToken;
    use zeroize::Zeroizing;

    use ::lymaille::SystemClock;

    use super::{CrateExecutor, ScriptExecutor, translate};
    use crate::dashboards::error::DashboardsError;
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::host_module::HostModules;
    use crate::lymaille::mcp_mount::{
        DynMcpAuth, DynMcpConnector, McpConnectorFactory, RmcpConnectorFactory,
    };
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::script_runner::{ScriptDeps, ScriptLimits, ScriptRunner};
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::test_support::{
        grants, inserer_contexte, inserer_serveur, inserer_toolset_actif, inserer_type, test_db, toolset,
    };
    use crate::users::resolve_user;

    // ── Capture des traces (fixture de `src/auth/oidc.rs`, même contrat) ────

    #[derive(Clone, Default)]
    struct CapturedTraces(Arc<Mutex<Vec<String>>>);

    impl CapturedTraces {
        fn lines(&self) -> Vec<String> {
            self.0.lock().expect("verrou de test non poisonné").clone()
        }
    }

    struct CaptureLayer(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut visitor = MessageVisitor::default();
            event.record(&mut visitor);
            self.0
                .lock()
                .expect("verrou de test non poisonné")
                .push(visitor.finish());
        }
    }

    #[derive(Default)]
    struct MessageVisitor {
        rendered: String,
    }

    impl MessageVisitor {
        fn finish(&self) -> String {
            self.rendered.clone()
        }
    }

    impl tracing::field::Visit for MessageVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;

            if !self.rendered.is_empty() {
                self.rendered.push(' ');
            }
            let _ = write!(&mut self.rendered, "{}={value:?}", field.name());
        }
    }

    fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
        use tracing_subscriber::layer::SubscriberExt as _;
        let captured = CapturedTraces::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
        let guard = crate::test_trace::set_default(subscriber);
        (guard, captured)
    }

    // ── Fixtures de base réelle (modèle de `src/lymaille/script_runner.rs`) ─

    /// Résolveur de secrets factice : jamais appelé par les scripts de ces Scenario.
    struct FixedSecret;

    impl SecretResolver for FixedSecret {
        fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
            Ok(Zeroizing::new(format!("secret-{reference}")))
        }
    }

    /// Dépendances d'un `ScriptRunner` réel sans outil monté : registres vides, pas d'hôte.
    fn deps(db: DatabaseConnection) -> ScriptDeps {
        ScriptDeps {
            db,
            readers: Arc::new(ResourceRegistry::new()),
            host_modules: Arc::new(HostModules::new()),
            secrets: Arc::new(FixedSecret),
            clock: Arc::new(SystemClock::new()),
            host: None,
            mcp: Arc::new(RmcpConnectorFactory),
            upstream: Arc::default(),
        }
    }

    /// Fabrique MCP espionne (motif des tests de `/src/lymaille/script_runner.rs`) : le rôle monté
    /// d'un toolset accordé est listable et appelable sans réseau.
    struct SpyFactory;

    impl McpConnectorFactory for SpyFactory {
        fn make(
            &self,
            _url: &str,
            _request_timeout: Duration,
            _connect_timeout: Duration,
            _auth: Option<Arc<dyn DynMcpAuth>>,
        ) -> Arc<dyn DynMcpConnector> {
            Arc::new(SpyConnector)
        }
    }

    /// Connecteur espion : un outil unique `ping`, tout appel rend `{"pong": true}` (motif des
    /// tests de `/src/lymaille/script_runner.rs`, sous sa forme minimale sans journal).
    struct SpyConnector;

    impl DynMcpConnector for SpyConnector {
        fn list_dyn(
            &self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<::lymaille::McpTool>, ::lymaille::McpError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async {
                Ok(vec![::lymaille::McpTool::new(
                    "ping",
                    "le ping",
                    json!({"type": "object"}),
                )])
            })
        }

        fn call_dyn(
            &self,
            _name: &str,
            _arguments: &JsonValue,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<JsonValue, ::lymaille::McpError>> + Send + '_>,
        > {
            Box::pin(async { Ok(json!({"pong": true})) })
        }

        fn reconnect_dyn(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(std::future::ready(()))
        }
    }

    /// Dépendances d'un `ScriptRunner` réel avec la fabrique espionne : les rôles MCP montés
    /// n'appellent aucun serveur.
    fn deps_with_spy(db: DatabaseConnection) -> ScriptDeps {
        ScriptDeps {
            mcp: Arc::new(SpyFactory),
            ..deps(db)
        }
    }

    /// Base réelle avec un type de contexte aux droits vides et son contexte `G_dash` ;
    /// `ana` y a un compte local, `ben` n'en a aucun. Sert aux scénarios sans toolset monté.
    async fn base_avec_contexte() -> DatabaseConnection {
        let db = test_db().await;
        resolve_user(&db, "ana", None)
            .await
            .expect("le compte local d'ana est créé");
        inserer_type(&db, "G_t_dash", grants(&[], &[]), true).await;
        inserer_contexte(&db, "G_dash", Some("G_t_dash"), &[]).await;
        db
    }

    /// Base réelle du Scenario des deux sujets de droits différents (`./executor.sdd`, lot
    /// correctif C1 case 7) : un type de contexte dont `script_grants` accorde le toolset `G_ops`
    /// du catalogue (version active, rôle requis `grafana`), un contexte `G_dash` le liant au
    /// serveur `grafana_srv` ouvert à `all`, `ana` y a un compte local, `ben` n'en a aucun.
    /// Fixtures partagées avec les tests de `/src/lymaille/script_runner.rs`
    /// (`../store/test_support.rs` de `store/mod.rs`).
    async fn base_aux_droits_accordes() -> DatabaseConnection {
        let db = test_db().await;
        resolve_user(&db, "ana", None)
            .await
            .expect("le compte local d'ana est créé");
        inserer_serveur(
            &db,
            "grafana_srv",
            "http://espion.invalid/grafana",
            "none",
            None,
            json!(["all"]),
        )
        .await;
        inserer_toolset_actif(&db, &toolset("G_ops", &[("grafana", true)])).await;
        inserer_type(&db, "G_t_dash", grants(&["G_ops"], &[]), true).await;
        inserer_contexte(&db, "G_dash", Some("G_t_dash"), &[("grafana", "grafana_srv")]).await;
        db
    }

    // ── Scénarios ───────────────────────────────────────────────────────────

    /// Scenario « les erreurs typées de lymaille deviennent des erreurs MRD-DASHBOARDS » :
    /// chaque variante mappe sur le code de la table de `./executor.sdd`.
    #[test]
    fn scenario_les_erreurs_typees_de_lymaille_deviennent_des_erreurs_mrd_dashboards() {
        let cases: Vec<(LymailleError, &str)> = vec![
            (LymailleError::ScriptTimeout, "MRD-DASHBOARDS-018"),
            (LymailleError::ScriptOperationLimit, "MRD-DASHBOARDS-019"),
            (LymailleError::ScriptResultTooLarge, "MRD-DASHBOARDS-020"),
            (LymailleError::ScriptFailed("x".to_string()), "MRD-DASHBOARDS-017"),
            (LymailleError::ScriptCancelled, "MRD-DASHBOARDS-023"),
            (
                LymailleError::Forbidden("script grants unavailable".to_string()),
                "MRD-DASHBOARDS-022",
            ),
            (LymailleError::UnknownSubject, "MRD-DASHBOARDS-022"),
        ];
        for (error, code) in cases {
            let rendered = translate(error);
            assert_eq!(rendered.code(), code, "traduction inattendue : {rendered:?}");
        }
        assert_eq!(
            translate(LymailleError::ScriptFailed("x".to_string())),
            DashboardsError::ScriptFailed {
                message: "x".to_string()
            },
            "le message du script passe tel quel (déjà sans source ni ligne)"
        );
    }

    /// Scenario « une panne interne ne fuit pas sa cause » : une `Store` portant une URL de
    /// base rend `Internal` (`024`) au message fixe sans cette URL, et la cause est journalisée.
    #[test]
    fn scenario_une_panne_interne_ne_fuit_pas_sa_cause() {
        let (_guard, captured) = capture_traces();
        let url = "https://usager:motdepasse@db.internal:5432/app";
        let rendered = translate(LymailleError::Store(format!("connection to {url} failed")));
        assert_eq!(rendered, DashboardsError::Internal);
        assert_eq!(rendered.code(), "MRD-DASHBOARDS-024");
        let message = rendered.message();
        assert!(
            !message.contains(url) && !message.contains("db.internal") && !message.contains("http"),
            "le message fixe ne porte jamais l'URL de la cause : {message}"
        );
        let traces = captured.lines();
        assert!(
            traces.iter().any(|line| line.contains(url)),
            "la cause est journalisée par tracing::error, jamais rendue : {traces:?}"
        );
    }

    /// Scenario « un script s'exécute sous le sujet donné, dans le contexte donné » :
    /// `ScriptRunner` réel sur base réelle — le type du contexte accorde le toolset `G_ops` à
    /// `ana`, qui obtient son résultat par le rôle MCP monté ; `ben`, sans compte, n'a aucun
    /// droit et est refusé en `022` (`UnknownSubject` traduit, `./executor.sdd` `Raises`).
    /// Croisement droits du type × sujet : la fixture de droits est celle du `Scenario` des deux
    /// sujets, case 7 du lot correctif C1.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_script_sexecute_sous_le_sujet_donne_dans_le_contexte_donne() {
        let db = base_aux_droits_accordes().await;
        let executor = CrateExecutor::new(
            Arc::new(ScriptRunner::new(deps_with_spy(db.clone()))),
            ScriptLimits::default(),
        );
        let token = CancelToken::new();
        let rendu = executor
            .execute("G_dash", "ana", "grafana::ping(#{})", &token)
            .await
            .expect("ana obtient le résultat du toolset accordé par le type du contexte");
        assert_eq!(rendu, json!({"pong": true}));
        let refus = executor
            .execute("G_dash", "ben", "grafana::ping(#{})", &token)
            .await
            .expect_err("ben n'a aucun compte local, donc aucun droit");
        assert_eq!(
            refus.code(),
            "MRD-DASHBOARDS-022",
            "le sujet sans compte est refusé en Forbidden : {refus:?}"
        );
    }

    /// Scenario « l'annulation arrête le script » : `loop {}` coupé par le jeton, `Cancelled`
    /// (`023`) rendu sans attendre le plafond de durée.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_lannulation_arrete_le_script_sans_attendre_le_plafond() {
        let db = base_avec_contexte().await;
        // `./executor.sdd` `Must` : aucun plafond n'est écrit dans ce fichier — seul le plafond
        // d'opérations est relevé à son maximum de type pour que l'annulation borne le test
        // avant tout dépassement ; la durée reste le défaut de l'hôte.
        let limites = ScriptLimits {
            max_operations: u64::MAX,
            ..Default::default()
        };
        let executor = CrateExecutor::new(Arc::new(ScriptRunner::new(deps(db.clone()))), limites.clone());
        let token = CancelToken::new();
        let canceller = {
            let annule = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                annule.cancel();
            })
        };
        let started = tokio::time::Instant::now();
        let refus = executor
            .execute("G_dash", "ana", "loop {}", &token)
            .await
            .expect_err("une boucle sans fin ne rend jamais de résultat");
        let duree = started.elapsed();
        let _joined = canceller.await;
        assert_eq!(
            refus.code(),
            "MRD-DASHBOARDS-023",
            "l'annulation rend Cancelled : {refus:?}"
        );
        assert!(
            duree < limites.max_duration,
            "annulé sans attendre le plafond de durée : {duree:?} >= {:?}",
            limites.max_duration
        );
    }
}
