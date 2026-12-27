//! Service d'exécution du widget scripté d'un tableau stocké (`./service.sdd`).
//!
//! Portage de `app/src/widgets/{run,runtime}.rs` de `vanyline`, sans la route ni le choix de
//! contexte de domaine (DSD `miryad-core/dashboards`, `FR-7`, `FR-8`, `FR-11`) : à partir d'un
//! tableau stocké et d'un identifiant de widget, le service **relit le script dans la définition
//! du spectateur** — jamais fourni par l'appelant —, le fait exécuter sous l'identité du
//! spectateur dans le contexte que l'hôte résout depuis l'écran ([`ScreenContext`], DSD `DEC-1`),
//! valide la sortie (`../output.sdd`), la met en cache (`./cache.sdd`) et rend un [`WidgetRun`].
//! La politique (durée de vie par défaut, plafonds) et la route restent à l'hôte (DSD `DEC-4`).
//! L'interruption par l'utilisateur est l'**abandon** de l'appel : le futur est lâché, le cache
//! annule le jeton quand le dernier demandeur abandonne (`./cache.sdd`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash as _, Hasher as _};
use std::sync::Arc;

use sea_orm::ColumnTrait;
use sea_orm::ConnectionTrait;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;
use serde::Serialize;
use serde_json::Value as JsonValue;
use ts_rs::TS;

use super::cache::CacheKey;
use super::cache::Clock;
use super::cache::ComputeFn;
use super::cache::Entry;
use super::cache::WidgetCache;
use super::executor::ScriptExecutor;
use crate::dashboards::entity::Column;
use crate::dashboards::entity::Entity;
use crate::dashboards::error::DashboardsError;
use crate::dashboards::error::DashboardsFailure;
use crate::dashboards::model::WidgetOutput;
use crate::dashboards::output::validate_output;

/// Le seul type de widget que le service exécute : tout autre type est un widget d'un autre
/// service, `WidgetNotFound` sans distinction (`Must` de ./service.sdd).
const SCRIPTED_TYPE: &str = "scripted";

/// Durée de vie par défaut d'une entrée quand la `config` du widget n'en porte pas : la valeur
/// de repli de [`WidgetServiceOptions::default`] (politique de l'hôte, DSD `FR-8`).
const DEFAULT_TTL_SECS: u64 = 3600;

/// L'identité du spectateur, **fournie par l'hôte** (la crate n'infère rien) : `owner_id` borne
/// la lecture du tableau (`OwnerOnly` de ../entity.sdd), `subject` est l'identité `lymaille` sous
/// laquelle le script s'exécute.
#[derive(Clone, Debug)]
pub struct WidgetViewer {
    /// Propriétaire dont la ligne de tableau est lue (`id + owner_id`).
    pub owner_id: i32,
    /// Identité `lymaille` sous laquelle le script s'exécute, aussi premier segment de la clé de
    /// cache : un résultat ne passe jamais d'un spectateur à un autre.
    pub subject: String,
}

/// La résolution d'un nom d'écran en contexte de script (`G_…`, `H_…`), **à l'hôte** (DSD
/// `DEC-1`) : le service ne choisit jamais de contexte ni d'écran, il pose la question.
pub trait ScreenContext: Send + Sync + 'static {
    /// Le contexte de script de l'écran `screen`, `None` si l'écran n'en a pas — le service rend
    /// alors `NoContext` (`025`) sans appeler l'exécuteur.
    fn context_for(&self, screen: &str) -> Option<String>;
}

/// La politique de durée de vie de l'hôte : la valeur appliquée quand `config.ttl_secs` est
/// absent. Le défaut `3600` est un repli de la crate, pas une valeur imposée (DSD `FR-8`).
#[derive(Clone, Debug)]
pub struct WidgetServiceOptions {
    /// Durée de vie en secondes quand la `config` du widget ne porte pas `ttl_secs`.
    pub default_ttl_secs: u64,
}

impl Default for WidgetServiceOptions {
    fn default() -> Self {
        Self {
            default_ttl_secs: DEFAULT_TTL_SECS,
        }
    }
}

/// Le résultat d'un appel : la sortie validée, son horodatage, la durée du calcul et si l'entrée
/// vient du cache. `computed_at` est la forme RFC 3339 UTC de l'horodatage posé par le cache.
#[derive(Clone, Debug, Serialize, TS)]
pub struct WidgetRun {
    /// La sortie du script, déjà validée par `validate_output`.
    pub output: WidgetOutput,
    /// Horodatage RFC 3339 UTC de la fin du calcul (celui de l'entrée servie).
    pub computed_at: String,
    /// Durée du calcul mesurée par [`Clock`], en millisecondes.
    pub duration_ms: u64,
    /// Vrai seulement quand l'entrée vient du cache (`./cache.sdd`, `Fetched`).
    pub cached: bool,
}

/// Empreinte d'un script pour la clé de cache : deux scripts identiques dans un même processus
/// partagent la même valeur, un script modifié change de clé. Le cache étant mémoire du
/// processus uniquement (`./cache.sdd`, `Must not`), aucune stabilité inter-processus n'est
/// requise : le hachage standard de la bibliothèque suffit, sans dépendance nouvelle
/// (`./service.sdd`, `Depends on`).
fn script_hash(script: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    script.hash(&mut hasher);
    hasher.finish()
}

/// Le service d'exécution des widgets scriptés : exécuteur, cache et résolution d'écran sont
/// injectés (`Clone` par `Arc` internes).
#[derive(Clone)]
pub struct WidgetService {
    executor: Arc<dyn ScriptExecutor>,
    cache: Arc<dyn WidgetCache>,
    contexts: Arc<dyn ScreenContext>,
    options: WidgetServiceOptions,
    clock: Clock,
}

impl WidgetService {
    /// Le service branché sur un exécuteur, un cache, une résolution d'écran, une politique de
    /// durée de vie et une horloge (la production passe `Utc::now`, les tests une horloge
    /// réglable — `./cache.sdd`).
    #[must_use]
    pub fn new(
        executor: Arc<dyn ScriptExecutor>,
        cache: Arc<dyn WidgetCache>,
        contexts: Arc<dyn ScreenContext>,
        options: WidgetServiceOptions,
        clock: Clock,
    ) -> Self {
        Self {
            executor,
            cache,
            contexts,
            options,
            clock,
        }
    }

    /// Exécute le widget `widget_id` du tableau `dashboard_id` pour le spectateur `viewer`, dans
    /// l'ordre du `Must` de ./service.sdd : lecture bornée `id + owner_id` (ligne absente ou d'un
    /// autre propriétaire : `WidgetNotFound` sans distinction), recherche du widget de type
    /// `scripted`, relecture de `script` et `ttl_secs` dans la définition stockée (aucun script
    /// ne vient de l'appelant — la signature n'en porte aucun), résolution du contexte par
    /// [`ScreenContext`], clé de cache à l'empreinte du script, puis `WidgetCache::get_or_compute`
    /// dont le calcul exécute le script sous le sujet du spectateur, mesure sa durée par l'horloge
    /// et valide sa sortie. Une sortie invalide (`021`) et une erreur d'exécution (`017`..`024`)
    /// ne sont jamais mises en cache ; un `DbErr` traverse nu.
    ///
    /// # Errors
    ///
    /// [`DashboardsError::WidgetNotFound`] (`016`) : ligne absente ou d'un autre propriétaire,
    /// widget absent ou d'un type autre que `scripted` — sans distinction ;
    /// [`DashboardsError::ConfigInvalid`] (`007`) : `script` absent, non chaîne ou vide, `ttl_secs`
    /// qui n'est pas un entier positif ou nul (défense en profondeur) ;
    /// [`DashboardsError::NoContext`] (`025`) : l'écran du tableau n'a pas de contexte de script ;
    /// tout code `017`..`024` rendu par l'exécuteur ou `021` rendu par `validate_output` ; tout
    /// `DbErr` nu par [`DashboardsFailure::Db`].
    pub async fn execute<C: ConnectionTrait>(
        &self,
        db: &C,
        viewer: &WidgetViewer,
        dashboard_id: i32,
        widget_id: &str,
        refresh: bool,
    ) -> Result<WidgetRun, DashboardsFailure> {
        // Le contexte vient de la résolution d'écran de l'hôte (étape (4) du `Must`).
        self.execute_with(db, viewer, dashboard_id, widget_id, refresh, None)
            .await
    }

    /// Comme [`WidgetService::execute`], mais le contexte du script est **celui que l'appelant du
    /// service donne** (l'hôte, jamais une requête HTTP) au lieu de [`ScreenContext::context_for`]
    /// (amendement 2026-12-26, #156, ./service.sdd) ; la clé de cache porte ce contexte. Le reste
    /// du `Must` de ./service.sdd est inchangé : lecture bornée `id + owner_id`, widget de type
    /// `scripted` uniquement, `script` et `ttl_secs` relus dans la définition stockée (aucun
    /// script ne vient de l'appelant), sortie validée avant toute mise en cache, `DbErr` nu.
    ///
    /// # Errors
    ///
    /// [`DashboardsError::WidgetNotFound`] (`016`) : ligne absente ou d'un autre propriétaire,
    /// widget absent ou d'un type autre que `scripted` — sans distinction ;
    /// [`DashboardsError::ConfigInvalid`] (`007`) : `script` absent, non chaîne ou vide, `ttl_secs`
    /// qui n'est pas un entier positif ou nul (défense en profondeur) ;
    /// tout code `017`..`024` rendu par l'exécuteur ou `021` rendu par `validate_output` ; tout
    /// `DbErr` nu par [`DashboardsFailure::Db`]. Le contexte étant donné, [`DashboardsError::NoContext`]
    /// (`025`) n'est pas rendu par cette voie.
    pub async fn execute_in<C: ConnectionTrait>(
        &self,
        db: &C,
        viewer: &WidgetViewer,
        dashboard_id: i32,
        widget_id: &str,
        refresh: bool,
        context: String,
    ) -> Result<WidgetRun, DashboardsFailure> {
        self.execute_with(db, viewer, dashboard_id, widget_id, refresh, Some(context))
            .await
    }

    /// Cœur partagé de [`WidgetService::execute`] et [`WidgetService::execute_in`]
    /// (amendement 2026-12-26, #156) : même ordre du `Must` de ./service.sdd, le contexte étant
    /// fourni par l'appelant (`Some`, voie `execute_in`) ou résolu par [`ScreenContext`] (`None`,
    /// voie `execute` — auquel cas un écran sans contexte rend [`DashboardsError::NoContext`]).
    async fn execute_with<C: ConnectionTrait>(
        &self,
        db: &C,
        viewer: &WidgetViewer,
        dashboard_id: i32,
        widget_id: &str,
        refresh: bool,
        context_don: Option<String>,
    ) -> Result<WidgetRun, DashboardsFailure> {
        // (1) La ligne bornée id + propriétaire : absente ou d'un autre propriétaire, c'est la
        // même erreur, sans distinction.
        let Some(ligne) = Entity::find()
            .filter(Column::Id.eq(dashboard_id))
            .filter(Column::OwnerId.eq(viewer.owner_id))
            .one(db)
            .await?
        else {
            return Err(DashboardsError::WidgetNotFound.into());
        };
        // (2) Le widget, de type `scripted` uniquement — tout le reste est « introuvable ».
        let Some(widget) = ligne
            .body
            .widgets
            .iter()
            .find(|candidate| candidate.id == widget_id)
        else {
            return Err(DashboardsError::WidgetNotFound.into());
        };
        if widget.widget_type != SCRIPTED_TYPE {
            return Err(DashboardsError::WidgetNotFound.into());
        }
        // (3) Relecture du script et du ttl dans la définition stockée (aucun script ne vient de
        // l'appelant) ; la `config` est contrôlée à l'écriture — défense en profondeur.
        let config_invalide = || DashboardsError::ConfigInvalid {
            widget: widget_id.to_string(),
        };
        let Some(script) = widget
            .config
            .get("script")
            .and_then(JsonValue::as_str)
            .filter(|texte| !texte.is_empty())
        else {
            return Err(config_invalide().into());
        };
        let ttl_config = match widget.config.get("ttl_secs") {
            None => None,
            Some(value) => Some(value.as_u64().ok_or_else(config_invalide)?),
        };
        // (4) Le contexte est à l'hôte : soit l'appelant du service le donne (voie `execute_in`),
        // soit le service pose la question à `ScreenContext` et n'y répond jamais lui-même.
        let context = match context_don {
            Some(context) => context,
            None => match self.contexts.context_for(&ligne.screen) {
                Some(context) => context,
                None => return Err(DashboardsError::NoContext.into()),
            },
        };
        // (5) La clé : sujet, contexte, tableau, widget, empreinte du script.
        let key = CacheKey {
            subject: viewer.subject.clone(),
            context: context.clone(),
            dashboard: dashboard_id,
            widget: widget_id.to_string(),
            script_hash: script_hash(script),
        };
        // (6) La durée de vie vient de la config, sinon de la politique de l'hôte.
        let ttl_secs = ttl_config.unwrap_or(self.options.default_ttl_secs);
        let executor = Arc::clone(&self.executor);
        let clock = Arc::clone(&self.clock);
        let subject = viewer.subject.clone();
        let script = script.to_string();
        let compute: ComputeFn = Box::new(move |cancel| {
            Box::pin(async move {
                let started = clock();
                let value = executor.execute(&context, &subject, &script, &cancel).await?;
                // Jamais en cache une sortie invalide : l'erreur rendue avorte l'Entry.
                let output = validate_output(value)?;
                let ended = clock();
                let measured = ended.signed_duration_since(started).num_milliseconds();
                Ok(Entry {
                    output,
                    computed_at: ended,
                    duration_ms: u64::try_from(measured).unwrap_or(u64::MAX),
                })
            })
        });
        let cache = Arc::clone(&self.cache);
        let fetched = cache.get_or_compute(key, ttl_secs, refresh, compute).await?;
        // (7) Le WidgetRun : computed_at en RFC 3339 UTC, cached tel que le cache l'a dit.
        Ok(WidgetRun {
            output: fetched.entry.output,
            computed_at: fetched.entry.computed_at.to_rfc3339(),
            duration_ms: fetched.entry.duration_ms,
            cached: fetched.cached,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use chrono::DateTime;
    use futures::future::BoxFuture;
    use sea_orm::DatabaseConnection;
    use sea_orm::MockDatabase;
    use serde_json::Value as JsonValue;
    use serde_json::json;
    use vynil_core::cancel::CancelToken;

    use super::Clock;
    use super::ScreenContext;
    use super::WidgetService;
    use super::WidgetServiceOptions;
    use super::WidgetViewer;
    use crate::dashboards::entity::Model;
    use crate::dashboards::error::DashboardsError;
    use crate::dashboards::error::DashboardsFailure;
    use crate::dashboards::model::DashboardBody;
    use crate::dashboards::model::Layout;
    use crate::dashboards::model::Widget;
    use crate::dashboards::model::WidgetOutput;
    use crate::dashboards::scripted::cache::CacheKey;
    use crate::dashboards::scripted::cache::ComputeFn;
    use crate::dashboards::scripted::cache::Entry;
    use crate::dashboards::scripted::cache::Fetched;
    use crate::dashboards::scripted::cache::MemoryWidgetCache;
    use crate::dashboards::scripted::cache::WidgetCache;
    use crate::dashboards::scripted::executor::ScriptExecutor;

    /// L'horloge fixe des tests inline : un instant figé, aucune lecture du système.
    fn fixed_clock() -> Clock {
        let fixed = DateTime::from_timestamp(1_700_000_000, 0).expect("instant figé de test");
        Arc::new(move || fixed)
    }

    /// Le spectateur des Scenario : propriétaire 1, sujet « ana ».
    fn viewer() -> WidgetViewer {
        WidgetViewer {
            owner_id: 1,
            subject: "ana".to_string(),
        }
    }

    /// Un widget `scripted` de config donnée.
    fn scripted_widget(id: &str, config: JsonValue) -> Widget {
        Widget {
            id: id.to_string(),
            widget_type: "scripted".to_string(),
            config,
            x: 0,
            y: 0,
            w: 4,
            h: 4,
        }
    }

    /// La ligne stockée rendue par la file `MockDatabase`.
    fn ligne(id: i32, owner_id: i32, screen: &str, widgets: Vec<Widget>) -> Model {
        let fixed = DateTime::from_timestamp(1_700_000_000, 0).expect("instant figé de test");
        Model {
            id,
            owner_id,
            screen: screen.to_string(),
            kind: "custom".to_string(),
            title: "tableau".to_string(),
            body: DashboardBody {
                layout: Layout::default(),
                widgets,
            },
            created_at: fixed,
            updated_at: fixed,
        }
    }

    /// La base factice : une file de jeux de lignes, un `SELECT` consommé par appel.
    fn db_avec(queues: Vec<Vec<Model>>) -> DatabaseConnection {
        MockDatabase::new(sea_orm::DbBackend::Sqlite)
            .append_query_results(queues)
            .into_connection()
    }

    /// Les énoncés effectivement émis (patron de `tests/dashboards_config.rs`) : la file ne
    /// filtre rien, seul l'énoncé prouve le `WHERE`.
    fn statements_du_log(db: DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    /// L'exécuteur factice : enregistre (contexte, sujet, script) à chaque appel et rend l'issue
    /// choisie.
    struct ExecMock {
        outcome: Result<JsonValue, DashboardsError>,
        calls: Arc<Mutex<Vec<(String, String, String)>>>,
    }

    impl ExecMock {
        fn new(outcome: Result<JsonValue, DashboardsError>) -> Self {
            Self {
                outcome,
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn calls(&self) -> Vec<(String, String, String)> {
            self.calls.lock().expect("verrou de test non poisonné").clone()
        }
    }

    #[async_trait]
    impl ScriptExecutor for ExecMock {
        async fn execute(
            &self,
            context: &str,
            subject: &str,
            source: &str,
            _cancel: &CancelToken,
        ) -> Result<JsonValue, DashboardsError> {
            self.calls.lock().expect("verrou de test non poisonné").push((
                context.to_string(),
                subject.to_string(),
                source.to_string(),
            ));
            self.outcome.clone()
        }
    }

    /// La résolution d'écran factice : le contexte donné pour tout écran, ou `None`.
    struct FixedContext(Option<String>);

    impl ScreenContext for FixedContext {
        fn context_for(&self, _screen: &str) -> Option<String> {
            self.0.clone()
        }
    }

    /// Le cache factice : enregistre `(clé, ttl_secs, refresh)` et rend une entrée posée sans
    /// jamais appeler `compute` — les Scenario de politesse du service n'ont pas besoin du
    /// mécanisme de `./cache.sdd`, prouvé par les tests inline de ce fichier.
    struct RecordingCache {
        calls: Arc<Mutex<Vec<(CacheKey, u64, bool)>>>,
    }

    impl RecordingCache {
        fn new() -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn calls(&self) -> Vec<(CacheKey, u64, bool)> {
            self.calls.lock().expect("verrou de test non poisonné").clone()
        }
    }

    impl WidgetCache for RecordingCache {
        fn get_or_compute(
            &self,
            key: CacheKey,
            ttl_secs: u64,
            refresh: bool,
            _compute: ComputeFn,
        ) -> BoxFuture<'_, Result<Fetched, DashboardsError>> {
            self.calls
                .lock()
                .expect("verrou de test non poisonné")
                .push((key, ttl_secs, refresh));
            Box::pin(std::future::ready(Ok(Fetched {
                entry: Entry {
                    output: WidgetOutput {
                        widget_type: "bar".to_string(),
                        config: json!({"data": []}),
                    },
                    computed_at: DateTime::from_timestamp(1_700_000_000, 0).expect("instant figé de test"),
                    duration_ms: 0,
                },
                cached: true,
            })))
        }
    }

    /// Scenario « un widget scripté s'exécute et rend sa sortie » : la voie complète est prouvée
    /// dans le binaire `tests/dashboards_config.rs` (la validation de sortie lit la cellule de
    /// ../config.sdd, jamais posée dans ce processus). La partie de ce Scenario qui ne dépend pas
    /// de la configuration est verrouillée ici : la clé porte le contexte résolu et le script de
    /// la ligne est transmis à l'exécuteur sous le sujet du spectateur — voir le test du Scenario
    /// « le script n'est jamais fourni par l'appelant », même Given avec une issue d'erreur pour
    /// n'appeler aucune validation.
    ///
    /// Scenario « le script n'est jamais fourni par l'appelant » : la signature de `execute`
    /// n'accepte que `(db, viewer, dashboard_id, widget_id, refresh)` — aucun paramètre ne porte
    /// de script, ce que le compilateur vérifie par l'appel même. La preuve dynamique : l'unique
    /// source vue par l'exécuteur est celle de la définition stockée, exécutée sous le sujet du
    /// spectateur dans le contexte résolu. L'issue choisie est une erreur d'exécution : la
    /// validation de sortie n'est jamais atteinte dans ce processus sans configuration.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_le_script_n_est_jamais_fourni_par_l_appelant() {
        let row = ligne(
            5,
            1,
            "home",
            vec![scripted_widget("w1", json!({"script": "script_stocke"}))],
        );
        let db = db_avec(vec![vec![row]]);
        let executor = Arc::new(ExecMock::new(Err(DashboardsError::ScriptFailed {
            message: "capturé".to_string(),
        })));
        let service = WidgetService::new(
            executor.clone(),
            Arc::new(MemoryWidgetCache::new(fixed_clock())),
            Arc::new(FixedContext(Some("G_home".to_string()))),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let rendu = service.execute(&db, &viewer(), 5, "w1", false).await;
        assert!(
            matches!(
                rendu,
                Err(DashboardsFailure::Invalid(DashboardsError::ScriptFailed { .. }))
            ),
            "l'erreur de l'exécuteur traverse telle quelle : {rendu:?}"
        );
        let calls = executor.calls();
        assert_eq!(
            calls.as_slice(),
            [(
                "G_home".to_string(),
                "ana".to_string(),
                "script_stocke".to_string()
            )],
            "l'exécuteur ne voit que le script de la définition stockée, sous le sujet du spectateur"
        );
    }

    /// Scenario « un tableau d'un autre propriétaire est introuvable, sans distinction » : ligne
    /// d'un autre propriétaire (file vide, le `WHERE` borné est la preuve), identifiant inexistant
    /// (file vide), widget `markdown` (ligne rendue, widget présent mais d'un autre type) — les
    /// trois rendent `WidgetNotFound` (`016`) et rien n'est exécuté.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_tableau_d_un_autre_proprietaire_est_introuvable_sans_distinction() {
        let markdown = {
            let mut widget = scripted_widget("w1", json!({"script": "1 + 1"}));
            widget.widget_type = "markdown".to_string();
            widget
        };
        let db = db_avec(vec![
            Vec::new(),
            Vec::new(),
            vec![ligne(5, 2, "home", vec![markdown])],
        ]);
        let executor = Arc::new(ExecMock::new(Err(DashboardsError::Internal)));
        let cache = Arc::new(RecordingCache::new());
        let service = WidgetService::new(
            executor.clone(),
            cache.clone(),
            Arc::new(FixedContext(Some("G_home".to_string()))),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let spectateur = viewer();
        for dashboard_id in [5, 999, 5] {
            let rendu = service.execute(&db, &spectateur, dashboard_id, "w1", false).await;
            match rendu {
                Err(DashboardsFailure::Invalid(DashboardsError::WidgetNotFound)) => {}
                other => panic!("attendu WidgetNotFound (016) pour le tableau {dashboard_id} : {other:?}"),
            }
        }
        assert!(
            cache.calls().is_empty() && executor.calls().is_empty(),
            "rien n'est mis en cache ni exécuté sur un tableau introuvable"
        );
        let statements = statements_du_log(db);
        assert_eq!(statements.len(), 3, "une lecture par appel : {statements:?}");
        for (statement, dashboard_id) in statements.iter().zip([5_i32, 999, 5]) {
            assert!(
                statement.contains(&format!("\"id\" = {dashboard_id}"))
                    && statement.contains("\"owner_id\" = 1"),
                "la lecture est bornée id + propriétaire du spectateur : {statement}"
            );
        }
    }

    /// Scenario « un écran sans contexte de script est refusé » : `ScreenContext` muet sur
    /// l'écran du tableau — `NoContext` (`025`) et l'exécuteur n'est pas appelé.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_ecran_sans_contexte_de_script_est_refuse() {
        let row = ligne(
            5,
            1,
            "home",
            vec![scripted_widget("w1", json!({"script": "1 + 1"}))],
        );
        let db = db_avec(vec![vec![row]]);
        let executor = Arc::new(ExecMock::new(Ok(json!({"type": "bar", "config": {"data": []}}))));
        let service = WidgetService::new(
            executor.clone(),
            Arc::new(MemoryWidgetCache::new(fixed_clock())),
            Arc::new(FixedContext(None)),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let rendu = service.execute(&db, &viewer(), 5, "w1", false).await;
        match rendu {
            Err(DashboardsFailure::Invalid(DashboardsError::NoContext)) => {}
            other => panic!("attendu NoContext (025) : {other:?}"),
        }
        assert!(
            executor.calls().is_empty(),
            "sans contexte de script, l'exécuteur n'est pas appelé"
        );
    }

    /// Scenario « la durée de vie vient de la config, sinon de l'hôte » : le cache reçoit `60`
    /// pour le widget qui porte `ttl_secs: 60`, et `3600` — le `default_ttl_secs` de l'hôte —
    /// pour celui qui n'en porte pas.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_la_duree_de_vie_vient_de_la_config_sinon_de_l_hote() {
        let row = ligne(
            5,
            1,
            "home",
            vec![
                scripted_widget("w1", json!({"script": "1", "ttl_secs": 60})),
                scripted_widget("w2", json!({"script": "1"})),
            ],
        );
        let db = db_avec(vec![vec![row.clone()], vec![row]]);
        let cache = Arc::new(RecordingCache::new());
        let service = WidgetService::new(
            Arc::new(ExecMock::new(Err(DashboardsError::Internal))),
            cache.clone(),
            Arc::new(FixedContext(Some("G_home".to_string()))),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let spectateur = viewer();
        for widget_id in ["w1", "w2"] {
            let rendu = service
                .execute(&db, &spectateur, 5, widget_id, false)
                .await
                .expect("le cache factice rend une entrée");
            assert!(rendu.cached, "c'est l'entrée posée du cache factice");
        }
        let vues = cache.calls();
        let recues: Vec<(&str, u64)> = vues
            .iter()
            .map(|(key, ttl, _refresh)| (key.widget.as_str(), *ttl))
            .collect();
        assert_eq!(
            recues.as_slice(),
            [("w1", 60), ("w2", 3600)],
            "le ttl vient de la config, sinon de default_ttl_secs"
        );
    }

    /// Scenario « modifier le script change la clé de cache » : trois appels sur le même widget
    /// dont le script change entre le premier et le second reviennent à la version du premier au
    /// troisième — `script_hash` diffèrent entre premier et second, se retrouvent au troisième.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_modifier_le_script_change_la_cle_de_cache() {
        let avec_script = |texte: &str| {
            vec![ligne(
                5,
                1,
                "home",
                vec![scripted_widget("w1", json!({"script": texte}))],
            )]
        };
        let db = db_avec(vec![
            avec_script("version 1"),
            avec_script("version 2"),
            avec_script("version 1"),
        ]);
        let cache = Arc::new(RecordingCache::new());
        let service = WidgetService::new(
            Arc::new(ExecMock::new(Err(DashboardsError::Internal))),
            cache.clone(),
            Arc::new(FixedContext(Some("G_home".to_string()))),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let spectateur = viewer();
        for _ in 0..3 {
            service
                .execute(&db, &spectateur, 5, "w1", false)
                .await
                .expect("le cache factice rend une entrée");
        }
        let vues = cache.calls();
        let (premiere, seconde, troisieme) = match vues.as_slice() {
            [(premiere, _, _), (seconde, _, _), (troisieme, _, _)] => (premiere, seconde, troisieme),
            other => panic!("trois appels, trois clés reçues : {other:?}"),
        };
        assert_eq!(premiere.widget, "w1");
        assert_eq!(premiere.subject, seconde.subject, "la clé garde le sujet");
        assert_ne!(
            premiere.script_hash, seconde.script_hash,
            "un script modifié change la clé de cache"
        );
        assert_eq!(
            premiere.script_hash, troisieme.script_hash,
            "la même définition du script porte la même empreinte"
        );
    }

    /// Amendement 2026-12-26 (#156, `./service.sdd`) : `execute_in` est comme `execute`, mais le
    /// contexte vient de l'appelant du service (l'hôte, jamais une requête HTTP) au lieu de
    /// `ScreenContext::context_for` ; la clé de cache porte ce contexte et l'exécuteur le reçoit.
    /// La résolution d'écran injectée est contrôlée : `Some("G_ecran")` prouve que la clé ne
    /// prend pas le contexte résolu, `None` prouve que `ScreenContext` n'est pas consulté (sinon
    /// `NoContext` serait rendu au lieu de l'issue de l'exécuteur).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn amendement_execute_in_utilise_le_contexte_don_par_l_appelant() {
        let row = ligne(
            5,
            1,
            "home",
            vec![scripted_widget("w1", json!({"script": "script_stocke"}))],
        );
        // La clé de cache porte le contexte donné, pas celui que `ScreenContext` résoudrait.
        let db = db_avec(vec![vec![row.clone()]]);
        let cache = Arc::new(RecordingCache::new());
        let service = WidgetService::new(
            Arc::new(ExecMock::new(Err(DashboardsError::Internal))),
            cache.clone(),
            Arc::new(FixedContext(Some("G_ecran".to_string()))),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        service
            .execute_in(&db, &viewer(), 5, "w1", false, "H_don".to_string())
            .await
            .expect("le cache factice rend une entrée");
        let vues = cache.calls();
        let [une_seule] = vues.as_slice() else {
            panic!("un appel, une clé reçue : {vues:?}");
        };
        assert_eq!(
            une_seule.0.context, "H_don",
            "la clé de cache porte le contexte donné par l'appelant, pas celui résolu par ScreenContext"
        );

        // La voie complète : l'exécuteur reçoit le contexte donné, sous le sujet du spectateur,
        // avec le script de la définition stockée. `FixedContext(None)` : si le service
        // consultait encore `ScreenContext`, `NoContext` serait rendu. L'issue est une erreur
        // d'exécution pour n'atteindre aucune validation de sortie (cellule non posée ici).
        let db = db_avec(vec![vec![row]]);
        let executor = Arc::new(ExecMock::new(Err(DashboardsError::ScriptFailed {
            message: "capturé".to_string(),
        })));
        let service = WidgetService::new(
            executor.clone(),
            Arc::new(MemoryWidgetCache::new(fixed_clock())),
            Arc::new(FixedContext(None)),
            WidgetServiceOptions::default(),
            fixed_clock(),
        );
        let rendu = service
            .execute_in(&db, &viewer(), 5, "w1", false, "H_don".to_string())
            .await;
        assert!(
            matches!(
                rendu,
                Err(DashboardsFailure::Invalid(DashboardsError::ScriptFailed { .. }))
            ),
            "l'erreur de l'exécuteur traverse telle quelle : {rendu:?}"
        );
        assert_eq!(
            executor.calls().as_slice(),
            [(
                "H_don".to_string(),
                "ana".to_string(),
                "script_stocke".to_string()
            )],
            "l'exécuteur reçoit le contexte donné par l'appelant"
        );
    }
}
