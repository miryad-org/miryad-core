use super::{ScriptDeps, ScriptLimits, ScriptRunner};
use crate::lymaille::error::LymailleError;
use crate::lymaille::host::{HostError, LymailleHost, McpRequest, ScriptGrants, SharedHost};
use crate::lymaille::host_module::{HostAccess, HostCall, HostFunction, HostModule, HostModules};
use crate::lymaille::identity::{CallerPrincipal, Identity};
use crate::lymaille::mcp_mount::{DynMcpAuth, DynMcpConnector, McpConnectorFactory};
use crate::lymaille::resource_module::ResourceRegistry;
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::test_support::{
    grants, inserer_contexte, inserer_serveur, inserer_toolset_actif, inserer_type, test_db, toolset,
};
#[cfg(feature = "diag")]
use crate::lymaille::upstream::UpstreamModules;
use crate::resource::{AccessPolicy, MiryadResource};
use crate::users::group;
use crate::users::membership::sync_group_memberships;
use crate::users::resolve_user;
use ::lymaille::{ContextLevel, McpConnector, McpError, McpLister, McpTool, SystemClock, ToolsetContext};
use sea_orm::entity::prelude::*;
use sea_orm::sea_query::{Alias, Query};
use sea_orm::{
    ActiveModelTrait,
    ActiveValue::{NotSet, Set},
    ConnectionTrait, Schema,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use vynil_core::cancel::CancelToken;
use zeroize::Zeroizing;

// ── Fixtures ────────────────────────────────────────────────────────────

/// Ressource `recipes` `OwnerOnly` avec colonne propriétaire et booléen écrivable — fixture
/// des Scenario « un spectateur… » et « un script agit… » (`script_runner.sdd`).
mod recipes {
    use super::*;

    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_recipes")]
    #[serde(default)]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub approved: bool,
        pub owner_id: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "recipes"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn owner_column() -> Option<Column> {
            Some(Column::OwnerId)
        }
    }
}

/// Module d'hôte factice : nom et politique paramétrés, une fonction `show(x)` d'arité 1 qui
/// rend `x` — les Scenario prouvent que l'enrobage décide, jamais le module (forme de la
/// fixture de `./host_module.rs`).
struct ModuleFixture {
    name: &'static str,
    access: HostAccess,
}

impl HostModule for ModuleFixture {
    fn name(&self) -> &'static str {
        self.name
    }
    fn access(&self) -> HostAccess {
        self.access
    }
    fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
        vec![HostFunction {
            name: "show",
            params: 1,
            call: Arc::new(|args: &mut [rhai::Dynamic]| {
                Ok(args.first().cloned().unwrap_or(rhai::Dynamic::UNIT))
            }),
        }]
    }
}

/// Registre d'hôte des fixtures : modules `view` et `act` (`Authenticated`), `guet`
/// (`AdminOnly`).
fn host_registry() -> Arc<HostModules> {
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(ModuleFixture {
            name: "view",
            access: HostAccess::Authenticated,
        }))
        .expect("view se registre");
    registry
        .register(Arc::new(ModuleFixture {
            name: "act",
            access: HostAccess::Authenticated,
        }))
        .expect("act se registre");
    registry
        .register(Arc::new(ModuleFixture {
            name: "guet",
            access: HostAccess::AdminOnly,
        }))
        .expect("guet se registre");
    Arc::new(registry)
}

fn empty_host_registry() -> Arc<HostModules> {
    Arc::new(HostModules::new())
}

/// Base neuve migrée (tables lymaille comprises).
async fn db_test() -> DatabaseConnection {
    test_db().await
}

/// Compte local (éventuellement admin par le groupe), principal relu par `Identity`.
async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) -> CallerPrincipal {
    let account = resolve_user(db, subject, None)
        .await
        .expect("compte local de test cree");
    if admin {
        sync_group_memberships(db, account.id, &[group::ADMIN_GROUP_NAME.to_owned()])
            .await
            .expect("appartenance au groupe admin");
    }
    Identity::new(db.clone())
        .resolve(subject)
        .await
        .expect("principal relu")
}

/// Retire toutes les appartenances d'un compte (retrait du groupe admin des Scenario).
async fn retirer_groupes(db: &DatabaseConnection, user_id: i32) {
    sync_group_memberships(db, user_id, &[])
        .await
        .expect("appartenances retirees");
}

/// Table physique de la fixture `recipes`.
async fn create_recipes_table(db: &DatabaseConnection) {
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(recipes::Entity))
        .await
        .expect("table recipes creee");
}

/// Ligne `recipes` d'un propriétaire, rend son `id`.
async fn inserer_recette(db: &DatabaseConnection, owner_id: i32, title: &str, approved: bool) -> i32 {
    let inserted = recipes::ActiveModel {
        id: NotSet,
        title: Set(title.to_owned()),
        approved: Set(approved),
        owner_id: Set(owner_id),
    }
    .insert(db)
    .await
    .expect("ligne recipe inseree");
    inserted.id
}

/// Résolveur de secrets de test : `FIXED_KEY` rend la valeur fixe, toute autre référence est
/// `SecretUnresolved`.
struct FixedSecret;

impl SecretResolver for FixedSecret {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
        if reference == "FIXED_KEY" {
            Ok(Zeroizing::new("cle-fixe".to_owned()))
        } else {
            Err(LymailleError::SecretUnresolved(reference.to_owned()))
        }
    }
}

/// Fabrique MCP espionne : chaque connecteur enregistré loggue `url` et, au premier listing
/// puis au premier appel d'outil, la présence d'un porteur dans les en-têtes rendus par
/// l'auth du rôle (motif de `./interactive/assemble.rs`). `fail_text` rend tous les appels
/// d'outils en échec au texte donné (fixture de la panne de connecteur).
#[derive(Default)]
struct SpyFactory {
    log: Arc<Mutex<Vec<(String, bool)>>>,
    tool_calls: Arc<Mutex<Vec<String>>>,
    calls: Arc<AtomicUsize>,
    fail_text: Arc<Mutex<Option<String>>>,
}

impl SpyFactory {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn fail(&self, text: &str) {
        *self.fail_text.lock().expect("verrou de lespion") = Some(text.to_owned());
    }

    fn log(&self) -> Vec<(String, bool)> {
        self.log.lock().expect("verrou de lespion").clone()
    }

    fn tool_calls(&self) -> Vec<String> {
        self.tool_calls.lock().expect("verrou de lespion").clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl McpConnectorFactory for SpyFactory {
    fn make(
        &self,
        url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        let _ = self.calls.fetch_add(1, Ordering::SeqCst);
        Arc::new(SpyConnector {
            url: url.to_owned(),
            auth,
            log: Arc::clone(&self.log),
            tool_calls: Arc::clone(&self.tool_calls),
            probed_list: Arc::new(AtomicBool::new(false)),
            probed_call: Arc::new(AtomicBool::new(false)),
            fail_text: Arc::clone(&self.fail_text),
        })
    }
}

/// Connecteur espion : sans réseau, rend un outil unique `ping`, sonde l'auth au premier
/// listing et au premier appel, échoue au texte `fail_text` à l'appel si posé.
struct SpyConnector {
    url: String,
    auth: Option<Arc<dyn DynMcpAuth>>,
    log: Arc<Mutex<Vec<(String, bool)>>>,
    tool_calls: Arc<Mutex<Vec<String>>>,
    probed_list: Arc<AtomicBool>,
    probed_call: Arc<AtomicBool>,
    fail_text: Arc<Mutex<Option<String>>>,
}

impl SpyConnector {
    /// Presence d'un porteur dans les en-têtes de l'auth (la valeur n'est pas observable
    /// depuis `McpHeaders`, motif de `./interactive/assemble.rs`).
    async fn bearer(&self) -> bool {
        match &self.auth {
            Some(auth) => match auth.headers_dyn().await {
                Ok(headers) => format!("{headers:?}").contains("bearer: true"),
                Err(_) => false,
            },
            None => false,
        }
    }
}

impl McpLister for SpyConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        let url = self.url.clone();
        let log = Arc::clone(&self.log);
        let probed = Arc::clone(&self.probed_list);
        async move {
            if !probed.swap(true, Ordering::SeqCst) {
                let bearer = self.bearer().await;
                log.lock().expect("verrou de lespion").push((url.clone(), bearer));
            }
            Ok(vec![McpTool::new("ping", "le ping", json!({"type": "object"}))])
        }
    }
}

impl McpConnector for SpyConnector {
    fn call_tool(
        &self,
        name: &str,
        _arguments: &JsonValue,
    ) -> impl Future<Output = Result<JsonValue, McpError>> + Send {
        let url = self.url.clone();
        let tool_calls = Arc::clone(&self.tool_calls);
        let probed = Arc::clone(&self.probed_call);
        let fail = self.fail_text.lock().expect("verrou de lespion").clone();
        async move {
            let bearer = if probed.swap(true, Ordering::SeqCst) {
                false
            } else {
                self.bearer().await
            };
            tool_calls
                .lock()
                .expect("verrou de lespion")
                .push(format!("{url}|{name}|bearer:{bearer}"));
            match fail {
                Some(text) => Err(McpError::Failed(text)),
                None => Ok(json!({"pong": true})),
            }
        }
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Dépendances de test : registre de ressources, registre d'hôte, fabrique MCP espionne.
fn deps_with(
    db: DatabaseConnection,
    readers: Arc<ResourceRegistry>,
    host_modules: Arc<HostModules>,
    mcp: Arc<SpyFactory>,
) -> ScriptDeps {
    ScriptDeps {
        db,
        readers,
        host_modules,
        secrets: Arc::new(FixedSecret),
        clock: Arc::new(SystemClock::new()),
        host: None,
        mcp,
        upstream: Arc::default(),
    }
}

fn recipes_registry() -> Arc<ResourceRegistry> {
    let mut registry = ResourceRegistry::new();
    registry.register::<recipes::Entity>();
    Arc::new(registry)
}

fn empty_registry() -> Arc<ResourceRegistry> {
    Arc::new(ResourceRegistry::new())
}

/// Les titres des lignes rendues par `resources::list`, triés par position.
fn listed_titles(rendu: &JsonValue) -> Vec<String> {
    rendu
        .get("items")
        .and_then(JsonValue::as_array)
        .expect("la cle items est rendue")
        .iter()
        .map(|item| {
            item.get("title")
                .and_then(JsonValue::as_str)
                .expect("le titre de la ligne")
                .to_owned()
        })
        .collect()
}

// ── Scénarios ───────────────────────────────────────────────────────────

/// Scenario « un spectateur n'obtient que ce que son principal peut faire » (AC-3) : même
/// script, deux sujets, deux résultats ; un `subject` sans compte rend `UnknownSubject`.
#[tokio::test(flavor = "multi_thread")]
async fn un_spectateur_n_obtient_que_ce_que_son_principal_peut_faire() {
    let db = db_test().await;
    create_recipes_table(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    inserer_recette(&db, alice.user_id, "tarte", false).await;
    inserer_recette(&db, bob.user_id, "soupe", false).await;
    inserer_type(&db, "G_recettes", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_cuisine", Some("G_recettes"), &[]).await;
    let deps = deps_with(
        db.clone(),
        recipes_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let rendu_alice = runner
        .run(
            "G_cuisine",
            "alice",
            r#"resources::list("recipes", "")"#,
            &limites,
            None,
        )
        .await
        .expect("alice liste ses lignes");
    assert_eq!(listed_titles(&rendu_alice), vec!["tarte".to_owned()]);

    let rendu_bob = runner
        .run(
            "G_cuisine",
            "bob",
            r#"resources::list("recipes", "")"#,
            &limites,
            None,
        )
        .await
        .expect("bob liste ses lignes");
    assert_eq!(listed_titles(&rendu_bob), vec!["soupe".to_owned()]);

    let refus = runner
        .run("G_cuisine", "carol", "1 + 1", &limites, None)
        .await
        .expect_err("carol naucun compte");
    assert!(
        matches!(refus, LymailleError::UnknownSubject),
        "le sujet sans compte est refuse avant tout : {refus:?}"
    );
}

/// Scenario « un script agit sous les droits de son spectateur » : la ligne d'alice est mise
/// à jour (hooks et `write_policy` de `rest::core` appliqués), celle de bob échoue en
/// `ScriptFailed` (`not found` — 404 uniforme sous lecture `OwnerOnly`).
#[tokio::test(flavor = "multi_thread")]
async fn un_script_agit_sous_les_droits_de_son_spectateur() {
    let db = db_test().await;
    create_recipes_table(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    let ligne_alice = inserer_recette(&db, alice.user_id, "tarte", false).await;
    let ligne_bob = inserer_recette(&db, bob.user_id, "soupe", false).await;
    inserer_type(&db, "G_recettes", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_cuisine", Some("G_recettes"), &[]).await;
    let deps = deps_with(
        db.clone(),
        recipes_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let script_alice = format!(r#"resources::update("recipes", {ligne_alice}, #{{ approved: true }})"#);
    let rendu = runner
        .run("G_cuisine", "alice", &script_alice, &limites, None)
        .await
        .expect("alice approuve sa ligne");
    assert_eq!(rendu.get("approved").and_then(JsonValue::as_bool), Some(true));
    let relue = recipes::Entity::find_by_id(ligne_alice)
        .one(&db)
        .await
        .expect("la ligne dalice se relit")
        .expect("la ligne dalice existe");
    assert!(relue.approved, "la ligne dalice est mise a jour en base");

    let script_bob = format!(r#"resources::update("recipes", {ligne_bob}, #{{ approved: true }})"#);
    let refus = runner
        .run("G_cuisine", "alice", &script_bob, &limites, None)
        .await
        .expect_err("alice ne peut pas ecrire la ligne de bob");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            // Motif `not found` : 404 uniforme sur la ligne d'autrui sous lecture
            // `OwnerOnly` (./script_runner.sdd #77).
            assert!(
                message.contains("not found"),
                "le refus nomme le motif : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
    let relue = recipes::Entity::find_by_id(ligne_bob)
        .one(&db)
        .await
        .expect("la ligne de bob se relit")
        .expect("la ligne de bob existe");
    assert!(!relue.approved, "la ligne de bob est restee intacte");
}

/// Scenario « un module d'hôte accordé est appelable, un autre non » : `view` monté, `act`
/// inconnu, et un module `AdminOnly` accordé refusé par un non-admin.
#[tokio::test(flavor = "multi_thread")]
async fn un_module_hote_accorde_est_appelable_un_autre_non() {
    let db = db_test().await;
    let alice = compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_mod", grants(&[], &["view"]), true).await;
    inserer_contexte(&db, "G_modctx", Some("G_t_mod"), &[]).await;
    inserer_type(&db, "G_t_vip", grants(&[], &["guet"]), true).await;
    inserer_contexte(&db, "G_vipctx", Some("G_t_vip"), &[]).await;
    let deps = deps_with(db.clone(), empty_registry(), host_registry(), SpyFactory::new());
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let rendu = runner
        .run("G_modctx", "alice", "view::show(7)", &limites, None)
        .await
        .expect("le module accorde est appelable");
    assert_eq!(rendu, json!(7));

    let refus = runner
        .run("G_modctx", "alice", "act::show(7)", &limites, None)
        .await
        .expect_err("le module non accorde est inconnu");
    assert!(
        matches!(refus, LymailleError::ScriptFailed(_)),
        "le module non accorde est une fonction inconnue : {refus:?}"
    );

    let refus = runner
        .run("G_vipctx", "alice", "guet::show(7)", &limites, None)
        .await
        .expect_err("un non-admin ne passe pas la politique AdminOnly");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(message.contains("forbidden"), "le refus est rendu : {message}");
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
    let _ = alice;
}

/// Module d'hôte `lieu` du Scenario « un script ne reçoit aucune session » : `where()` rend
/// `"none"` hors session et l'identifiant de la session sinon (DSD `scripts-hote#DEC-7`).
struct Lieu;

impl HostModule for Lieu {
    fn name(&self) -> &'static str {
        "lieu"
    }
    fn access(&self) -> HostAccess {
        HostAccess::Authenticated
    }
    fn functions(&self, call: &HostCall) -> Vec<HostFunction> {
        let lieu = call
            .session()
            .map_or_else(|| "none".to_owned(), |session| session.id().to_owned());
        vec![HostFunction {
            name: "where",
            params: 0,
            call: Arc::new(move |_args: &mut [rhai::Dynamic]| Ok(rhai::Dynamic::from(lieu.clone()))),
        }]
    }
}

// ——— Scenario : « un script ne reçoit aucune session » ———
#[tokio::test(flavor = "multi_thread")]
async fn un_script_ne_recoit_aucune_session() {
    let db = db_test().await;
    let _alice = compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_lieu", grants(&[], &["lieu"]), true).await;
    inserer_contexte(&db, "G_lieu", Some("G_t_lieu"), &[]).await;
    let mut registry = HostModules::new();
    registry.register(Arc::new(Lieu)).expect("lieu se registre");
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        Arc::new(registry),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);

    let rendu = runner
        .run("G_lieu", "alice", "lieu::where()", &ScriptLimits::default(), None)
        .await
        .expect("le module accordé est appelable");
    assert_eq!(rendu, json!("none"), "le script appelle le module sans session");
}

/// Préparation du Scenario 4 : deux serveurs dont l'espion refuse l'accès selon le groupe du
/// porteur (`grafana_admin`/`meteo_admin` restreints à `admin`), deux toolsets actifs (rôle
/// requis `grafana`, rôle optionnel `meteo`), leurs types et contextes de liaison.
async fn fixtures_role_mcp(db: &DatabaseConnection) {
    inserer_serveur(
        db,
        "grafana_srv",
        "http://espion.invalid/grafana",
        "static",
        Some("FIXED_KEY"),
        json!(["all"]),
    )
    .await;
    inserer_serveur(
        db,
        "grafana_admin",
        "http://espion.invalid/admin",
        "none",
        None,
        json!(["admin"]),
    )
    .await;
    inserer_serveur(
        db,
        "meteo_admin",
        "http://espion.invalid/meteo",
        "none",
        None,
        json!(["admin"]),
    )
    .await;
    inserer_toolset_actif(db, &toolset("G_ops", &[("grafana", true)])).await;
    inserer_toolset_actif(db, &toolset("G_meteo", &[("meteo", false)])).await;
    inserer_type(db, "G_t_ops", grants(&["G_ops"], &[]), true).await;
    inserer_contexte(db, "G_ops_ok", Some("G_t_ops"), &[("grafana", "grafana_srv")]).await;
    inserer_contexte(db, "G_ops_deny", Some("G_t_ops"), &[("grafana", "grafana_admin")]).await;
    inserer_type(db, "G_t_meteo", grants(&["G_meteo"], &[]), true).await;
    inserer_contexte(db, "G_meteo_deny", Some("G_t_meteo"), &[("meteo", "meteo_admin")]).await;
}

/// Scenario « un rôle MCP d'un toolset accordé est monté comme dans une session » : le
/// connecteur reçoit l'appel avec l'authentification résolue pour le spectateur ; un rôle
/// **requis** refusé fait échouer en `Forbidden("mcp server unavailable")` ; un rôle
/// optionnel refusé est omis.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_mcp_d_un_toolset_accorde_est_monte_comme_dans_une_session() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    fixtures_role_mcp(&db).await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        Arc::clone(&spy),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let rendu = runner
        .run("G_ops_ok", "alice", "grafana::ping(#{})", &limites, None)
        .await
        .expect("le role monte est appelable comme en session");
    assert_eq!(rendu, json!({"pong": true}));
    assert!(
        spy.log()
            .contains(&("http://espion.invalid/grafana".to_owned(), true)),
        "lauth statique resolue pour le spectateur au montage : {:?}",
        spy.log()
    );
    assert!(
        spy.tool_calls()
            .iter()
            .any(|appel| appel.contains("ping") && appel.contains("bearer:true")),
        "lappel porte lauth resolue : {:?}",
        spy.tool_calls()
    );

    let refus = runner
        .run("G_ops_deny", "alice", "grafana::ping(#{})", &limites, None)
        .await
        .expect_err("le role requis vers un serveur interdit fait echouer");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "mcp server unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    let rendu = runner
        .run("G_meteo_deny", "alice", "40 + 2", &limites, None)
        .await
        .expect("le role optionnel refuse est simplement omis");
    assert_eq!(rendu, json!(42));
    assert!(
        !spy.tool_calls().iter().any(|appel| appel.contains("meteo")),
        "aucun appel au role omis : {:?}",
        spy.tool_calls()
    );
    assert!(
        !spy.log().iter().any(|(url, _)| url.ends_with("/meteo")),
        "aucun connecteur monte pour le role omis : {:?}",
        spy.log()
    );
    assert_eq!(
        spy.calls(),
        1,
        "un seul connecteur cree : le role refuse (requis ou optionnel) n'en cree aucun"
    );
}

/// Scenario « un type de contexte absent ou sans version active ne donne aucun droit » :
/// échec fermé `Forbidden("script grants unavailable")` dans les deux cas.
#[tokio::test(flavor = "multi_thread")]
async fn un_type_de_contexte_absent_ou_sans_version_active_ne_donne_aucun_droit() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_inactive", grants(&[], &[]), false).await;
    inserer_contexte(&db, "G_orphelin", Some("G_t_inactive"), &[]).await;
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let refus = runner
        .run("G_inconnu", "alice", "1 + 1", &limites, None)
        .await
        .expect_err("le contexte inconnu ne donne aucun droit");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    let refus = runner
        .run("G_orphelin", "alice", "1 + 1", &limites, None)
        .await
        .expect_err("un type sans version active ne donne aucun droit");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « durée, opérations et taille échouent en erreur typée » (AC-5) : jamais de
/// valeur tronquée.
#[tokio::test(flavor = "multi_thread")]
async fn duree_operations_et_taille_echouent_en_erreur_typed() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_vide", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_vide", Some("G_t_vide"), &[]).await;
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);

    let duree = ScriptLimits {
        max_duration: Duration::from_millis(100),
        max_operations: 1 << 60,
        ..Default::default()
    };
    let refus = runner
        .run("G_vide", "alice", "loop {}", &duree, None)
        .await
        .expect_err("la boucle infinie depasse la duree");
    assert!(
        matches!(refus, LymailleError::ScriptTimeout),
        "duree typée attendue : {refus:?}"
    );

    let operations = ScriptLimits {
        max_duration: Duration::from_secs(10),
        max_operations: 1000,
        ..Default::default()
    };
    let refus = runner
        .run(
            "G_vide",
            "alice",
            "let x = 0; for i in 0..200000 { x += 1; } x",
            &operations,
            None,
        )
        .await
        .expect_err("la boucle depasse les operations");
    assert!(
        matches!(refus, LymailleError::ScriptOperationLimit),
        "operations typées attendues : {refus:?}"
    );

    let taille = ScriptLimits {
        max_duration: Duration::from_secs(10),
        max_result_bytes: 64,
        ..Default::default()
    };
    let refus = runner
        .run(
            "G_vide",
            "alice",
            "let s = \"aaaa\"; while s.len() < 500 { s += s; } s",
            &taille,
            None,
        )
        .await
        .expect_err("le resultat depasse la taille");
    assert!(
        matches!(refus, LymailleError::ScriptResultTooLarge),
        "taille typée attendue : {refus:?}"
    );
}

/// Scenario « le droit est relu à chaque appel de module » : premier passage sous le groupe
/// admin, second refusé après le retrait.
#[tokio::test(flavor = "multi_thread")]
async fn le_droit_est_relu_a_chaque_appel_de_module() {
    let db = db_test().await;
    let alice = compte(&db, "alice", true).await;
    inserer_type(&db, "G_t_vip", grants(&[], &["guet"]), true).await;
    inserer_contexte(&db, "G_vipctx", Some("G_t_vip"), &[]).await;
    let deps = deps_with(db.clone(), empty_registry(), host_registry(), SpyFactory::new());
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let rendu = runner
        .run("G_vipctx", "alice", "guet::show(7)", &limites, None)
        .await
        .expect("ladmin passe la politique AdminOnly");
    assert_eq!(rendu, json!(7));

    retirer_groupes(&db, alice.user_id).await;

    let refus = runner
        .run("G_vipctx", "alice", "guet::show(7)", &limites, None)
        .await
        .expect_err("le retrait du groupe est effectif au second appel");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(message.contains("forbidden"), "le refus est rendu : {message}");
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « une erreur de script ne cite ni le source ni de ligne ni de jeton » : erreur
/// Rhai, lecture en base qui échoue, panne de connecteur `forward` — le message reste
/// expurgé.
#[tokio::test(flavor = "multi_thread")]
async fn une_erreur_de_script_ne_cite_ni_le_source_ni_une_ligne_ni_un_jeton() {
    // Erreur Rhai et panne de lecture côté base : même base, table `recipes` absente.
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_vide", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_vide", Some("G_t_vide"), &[]).await;
    let deps = deps_with(
        db.clone(),
        recipes_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let refus = runner
            .run(
                "G_vide",
                "alice",
                "function f() { return 1 / 0; }\nlet trace = \"FRAGMENT_SOURCE_UNIQUE_zl9k\";\nif trace.len() == 0 { print(trace); }\nf()",
                &limites,
                None,
            )
            .await
            .expect_err("le script leve une erreur Rhai");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                !message.contains("FRAGMENT_SOURCE_UNIQUE_zl9k") && !message.contains("function f"),
                "le message ne cite ni le source ni une ligne : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }

    let refus = runner
        .run(
            "G_vide",
            "alice",
            r#"resources::get("recipes", 1)"#,
            &limites,
            None,
        )
        .await
        .expect_err("la lecture de la table absente echoue");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                !message.contains("no such table")
                    && !message.contains("DbErr")
                    && !message.contains("SELECT"),
                "le detail dune DbErr ne remonte pas : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }

    // Panne du connecteur d'un rôle `forward` : ni le jeton ni l'URL n'apparaissent.
    inserer_serveur(
        &db,
        "fwd_srv",
        "http://espion.invalid/fwd",
        "forward",
        None,
        json!(["all"]),
    )
    .await;
    inserer_toolset_actif(&db, &toolset("G_fwd", &[("fwd", true)])).await;
    inserer_type(&db, "G_t_fwd", grants(&["G_fwd"], &[]), true).await;
    inserer_contexte(&db, "G_fwdctx", Some("G_t_fwd"), &[("fwd", "fwd_srv")]).await;
    let spy = SpyFactory::new();
    spy.fail("le serveur a refuse le porteur JETON-UNIQUE-jk7q");
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        Arc::clone(&spy),
    );
    let runner = ScriptRunner::new(deps);
    let jeton = Zeroizing::new("JETON-UNIQUE-jk7q".to_owned());
    let refus = runner
        .run("G_fwdctx", "alice", "fwd::ping(#{})", &limites, Some(jeton))
        .await
        .expect_err("le connecteur qui echoue echoue le script");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                !message.contains("JETON-UNIQUE-jk7q") && !message.contains("espion.invalid"),
                "ni le jeton ni lURL ne paraissent : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
}

// Le type des Scenario ci-dessus impose aussi le typage public de `ScriptLimits`.
#[allow(dead_code)]
fn limites_typage(limite: &ScriptLimits) -> (Duration, u64, usize, BTreeSet<String>) {
    (
        limite.max_duration,
        limite.max_operations,
        limite.max_result_bytes,
        BTreeSet::new(),
    )
}

// ── Fixtures des Scenario hôte (#70, #82) et annulation (#71) ─────────────

/// Hôte factice des Scenario `H_…` (issues #70 et #82) : rend visible `H_sandbox_alice_web`
/// pour `alice` seulement (rôle `sandbox` lié à `sandbox_srv`), accorde ses `ScriptGrants`
/// (méthode `script_grants` — `None` si la fixture n'en porte aucun, `Err` si `panne`), et
/// peut fournir un jeton `forward` (`forward`).
struct HoteSandbox {
    grants: Option<ScriptGrants>,
    panne: bool,
    forward: Option<String>,
}

impl HoteSandbox {
    fn granting(grants: ScriptGrants) -> Self {
        Self {
            grants: Some(grants),
            panne: false,
            forward: None,
        }
    }

    fn sans_droits() -> Self {
        Self {
            grants: None,
            panne: false,
            forward: None,
        }
    }

    fn en_panne() -> Self {
        Self {
            grants: None,
            panne: true,
            forward: None,
        }
    }

    fn avec_jeton_forward(jeton: &str) -> Self {
        Self {
            grants: None,
            panne: false,
            forward: Some(jeton.to_owned()),
        }
    }
}

#[async_trait::async_trait]
impl LymailleHost for HoteSandbox {
    async fn resolve_context(
        &self,
        id: &str,
        caller: &CallerPrincipal,
    ) -> Result<Option<ToolsetContext>, HostError> {
        if id == "H_sandbox_alice_web" && caller.subject == "alice" {
            let context = ToolsetContext::new("H_sandbox_alice_web".to_owned(), ContextLevel::Shared)
                .expect("le contexte de fixture se construit")
                .with_role("sandbox".to_owned(), "sandbox_srv".to_owned())
                .expect("la liaison de fixture est acceptee");
            return Ok(Some(context));
        }
        Ok(None)
    }

    async fn script_grants(
        &self,
        context: &str,
        caller: &CallerPrincipal,
    ) -> Result<Option<ScriptGrants>, HostError> {
        if context != "H_sandbox_alice_web" || caller.subject != "alice" {
            return Ok(None);
        }
        if self.panne {
            return Err(HostError);
        }
        Ok(self.grants.clone())
    }

    async fn forward_token(
        &self,
        _request: &McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<Option<Zeroizing<String>>, HostError> {
        Ok(self.forward.clone().map(Zeroizing::new))
    }
}

/// Module d'hôte espion (Scenario « l'annulation avant le démarrage n'exécute rien ») :
/// compte chaque appel de sa fonction — la preuve que rien n'a été exécuté.
struct ModuleEspion {
    appels: Arc<AtomicUsize>,
}

impl HostModule for ModuleEspion {
    fn name(&self) -> &'static str {
        "espion"
    }
    fn access(&self) -> HostAccess {
        HostAccess::Authenticated
    }
    fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
        let appels = Arc::clone(&self.appels);
        vec![HostFunction {
            name: "show",
            params: 1,
            call: Arc::new(move |args: &mut [rhai::Dynamic]| {
                let _ = appels.fetch_add(1, Ordering::SeqCst);
                Ok(args.first().cloned().unwrap_or(rhai::Dynamic::UNIT))
            }),
        }]
    }
}

/// Dépendances avec un hôte posé (les fixtures `deps_with` gardent `host: None`).
fn deps_with_host(
    db: DatabaseConnection,
    readers: Arc<ResourceRegistry>,
    host_modules: Arc<HostModules>,
    mcp: Arc<SpyFactory>,
    host: SharedHost,
) -> ScriptDeps {
    ScriptDeps {
        db,
        readers,
        host_modules,
        secrets: Arc::new(FixedSecret),
        clock: Arc::new(SystemClock::new()),
        host: Some(host),
        mcp,
        upstream: Arc::default(),
    }
}

/// L'annulation d'un script en boucle ou en sommeil (Scenario #71) : lance
/// `run_cancellable` et annule le jeton après `delay` ; rend l'exécution et la mesure.
async fn annule_apres(
    runner: &ScriptRunner,
    script: &str,
    limites: &ScriptLimits,
    delay: Duration,
) -> (Result<serde_json::Value, LymailleError>, Duration) {
    let token = CancelToken::new();
    let canceller = {
        let annule = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            annule.cancel();
        })
    };
    let mesure = tokio::time::Instant::now();
    let rendu = runner
        .run_cancellable("G_vide", "alice", script, limites, None, &token)
        .await;
    let duree = mesure.elapsed();
    let _joined = canceller.await;
    (rendu, duree)
}

// ── Scenario #82 (hôte) : un rôle forward est monté avec le jeton de l'hôte ────────────────

/// Scenario « un rôle forward est monté avec le jeton de l'hôte » : serveur `forward` lié au
/// rôle d'un toolset accordé, hôte dont `forward_token` rend `Some(jeton)`, `token = None` —
/// le connecteur reçoit un porteur qui n'atteint que ce serveur ; sans fournisseur, le refus
/// actuel, sans jeton ni URL dans l'erreur.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_forward_est_monte_avec_le_jeton_de_l_hote() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_serveur(
        &db,
        "fwd_srv",
        "http://espion.invalid/fwd",
        "forward",
        None,
        json!(["all"]),
    )
    .await;
    inserer_toolset_actif(&db, &toolset("G_fwd", &[("fwd", true)])).await;
    inserer_type(&db, "G_t_fwd", grants(&["G_fwd"], &[]), true).await;
    inserer_contexte(&db, "G_fwdctx", Some("G_t_fwd"), &[("fwd", "fwd_srv")]).await;
    let limites = ScriptLimits::default();

    // Hôte qui fournit : le module est monté, l'appel porte un porteur sur ce seul serveur.
    let spy = SpyFactory::new();
    let hote: SharedHost = Arc::new(HoteSandbox::avec_jeton_forward("JETON-FORWARD-HOTE-jh4x"));
    let deps = deps_with_host(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        Arc::clone(&spy),
        hote,
    );
    let runner = ScriptRunner::new(deps);
    let rendu = runner
        .run("G_fwdctx", "alice", "fwd::ping(#{})", &limites, None)
        .await
        .expect("le jeton de l'hôte monte le rôle forward");
    assert_eq!(rendu, json!({"pong": true}));
    assert!(
        spy.tool_calls()
            .iter()
            .any(|appel| appel.contains("/fwd") && appel.contains("bearer:true")),
        "le jeton de l'hôte n'atteint que le serveur forward : {:?}",
        spy.tool_calls()
    );

    // Hôte sans fournisseur : le refus actuel, inchangé, sans jeton ni URL.
    let spy = SpyFactory::new();
    let hote: SharedHost = Arc::new(HoteSandbox::sans_droits());
    let deps = deps_with_host(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        Arc::clone(&spy),
        hote,
    );
    let runner = ScriptRunner::new(deps);
    let refus = runner
        .run("G_fwdctx", "alice", "fwd::ping(#{})", &limites, None)
        .await
        .expect_err("sans fournisseur forward, le refus actuel tient");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert_eq!(message, "forward auth needs an interactive session");
            assert!(
                !message.contains("JETON-FORWARD-HOTE-jh4x") && !message.contains("espion.invalid"),
                "l'erreur ne cite ni jeton ni URL : {message}"
            );
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

// ── Scenario #70 : contexte `H_…` dont l'hôte accorde les droits ───────────────────────────

/// Scenario « un contexte hôte dont l'hôte accorde un rôle MCP exécute un script » : visible
/// pour `alice` avec `ScriptGrants { toolsets: ["G_ops"], modules: [] }`, le connecteur reçoit
/// l'appel authentifié pour `alice` ; `bob`, invisible, échoue en `Forbidden`.
#[tokio::test(flavor = "multi_thread")]
async fn un_contexte_hote_dont_l_hote_accorde_un_role_mcp_execute_un_script() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    compte(&db, "bob", false).await;
    inserer_serveur(
        &db,
        "sandbox_srv",
        "http://espion.invalid/sandbox",
        "static",
        Some("FIXED_KEY"),
        json!(["all"]),
    )
    .await;
    inserer_toolset_actif(&db, &toolset("G_ops", &[("sandbox", true)])).await;
    let spy = SpyFactory::new();
    let hote: SharedHost = Arc::new(HoteSandbox::granting(ScriptGrants {
        toolsets: vec!["G_ops".to_owned()],
        modules: Vec::new(),
    }));
    let deps = deps_with_host(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        Arc::clone(&spy),
        hote,
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let rendu = runner
        .run(
            "H_sandbox_alice_web",
            "alice",
            "sandbox::ping(#{})",
            &limites,
            None,
        )
        .await
        .expect("le rôle accordé par l'hôte est monté comme en session");
    assert_eq!(rendu, json!({"pong": true}));
    assert!(
        spy.tool_calls()
            .iter()
            .any(|appel| appel.contains("ping") && appel.contains("bearer:true")),
        "l'appel porte l'authentification resolue pour alice : {:?}",
        spy.tool_calls()
    );

    let refus = runner
        .run("H_sandbox_alice_web", "bob", "sandbox::ping(#{})", &limites, None)
        .await
        .expect_err("le contexte n'est pas visible pour bob");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « l'hôte ne contourne pas les droits réservés ni le principal » : le module
/// `AdminOnly` `guet` accordé par l'hôte échoue pour un non-admin (`forbidden`), passe pour
/// un admin ; un hôte sans la méthode `script_grants` garde l'échec fermé.
#[tokio::test(flavor = "multi_thread")]
async fn lhote_ne_contourne_pas_les_droits_reserves_ni_le_principal() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    let hote: SharedHost = Arc::new(HoteSandbox::granting(ScriptGrants {
        toolsets: Vec::new(),
        modules: vec!["guet".to_owned()],
    }));
    let deps = deps_with_host(
        db.clone(),
        empty_registry(),
        host_registry(),
        SpyFactory::new(),
        hote,
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let refus = runner
        .run("H_sandbox_alice_web", "alice", "guet::show(7)", &limites, None)
        .await
        .expect_err("le grant d'un hôte ne franchit pas AdminOnly");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(message.contains("forbidden"), "le refus est rendu : {message}");
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }

    // L'admin passe : même contexte hôte, principal relu admin.
    let admin = compte(&db, "carol", true).await;
    let rendu = runner
        .run("H_sandbox_alice_web", "carol", "guet::show(7)", &limites, None)
        .await
        .expect_err("l'hôte ne rend pas le contexte visible pour carol");
    // Le contexte n'est visible que d'`alice` : la porte est d'abord la visibilité, vérifiée
    // par le test précédent. La porte AdminOnly est prouvée ci-dessous sous le principal
    // admin d'alice elle-même.
    match &rendu {
        LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
    let _ = admin;
    // Alice admin : le module accordé passe, le principal est relu à l'appel du module.
    sync_group_memberships(
        &db,
        {
            let compte = resolve_user(&db, "alice", None).await.expect("le compte d'alice");
            compte.id
        },
        &[group::ADMIN_GROUP_NAME.to_owned()],
    )
    .await
    .expect("alice rejoint le groupe admin");
    let rendu = runner
        .run("H_sandbox_alice_web", "alice", "guet::show(7)", &limites, None)
        .await
        .expect("l'admin passe la politique AdminOnly");
    assert_eq!(rendu, json!(7));

    // Hôte sans la méthode : l'échec fermé tient (défaut `Ok(None)`).
    let hote_sans: SharedHost = Arc::new(HoteSandbox::sans_droits());
    let deps = deps_with_host(
        db.clone(),
        empty_registry(),
        host_registry(),
        SpyFactory::new(),
        hote_sans,
    );
    let runner = ScriptRunner::new(deps);
    let refus = runner
        .run("H_sandbox_alice_web", "alice", "guet::show(7)", &limites, None)
        .await
        .expect_err("l'hôte sans la méthode ne donne aucun droit");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

// ── Scenario #71 : annulation ──────────────────────────────────────────────────────────────

/// Scenario « un script en boucle ou en sommeil est interrompu par l'annulation » : `loop {}`
/// et `sleep(30)` rendent `ScriptCancelled` dans la seconde qui suit l'annulation, sans
/// résultat partiel.
#[tokio::test(flavor = "multi_thread")]
async fn un_script_en_boucle_ou_en_sommeil_est_interrompu_par_l_annulation() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_vide", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_vide", Some("G_t_vide"), &[]).await;
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits {
        max_duration: Duration::from_secs(30),
        max_operations: u64::MAX,
        ..Default::default()
    };

    for script in ["loop {}", "sleep(30)"] {
        let (rendu, duree) = annule_apres(&runner, script, &limites, Duration::from_millis(100)).await;
        assert!(
            matches!(&rendu, Err(LymailleError::ScriptCancelled)),
            "`ScriptCancelled` attendue pour {script}, obtenu : {rendu:?}"
        );
        assert!(
            duree < Duration::from_millis(900),
            "l'annulation de {script} rend la main dans la seconde, mesuré : {duree:?}"
        );
    }
}

/// Scenario « l'annulation avant le démarrage n'exécute rien » : jeton déjà annulé, le module
/// d'hôte espion n'a rien reçu.
#[tokio::test(flavor = "multi_thread")]
async fn l_annulation_avant_le_demarrage_n_execute_rien() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_esp", grants(&[], &["espion"]), true).await;
    inserer_contexte(&db, "G_espctx", Some("G_t_esp"), &[]).await;
    let appels = Arc::new(AtomicUsize::new(0));
    let mut registres = HostModules::new();
    registres
        .register(Arc::new(ModuleEspion {
            appels: Arc::clone(&appels),
        }))
        .expect("espion se registre");
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        Arc::new(registres),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();
    let token = CancelToken::new();
    token.cancel();

    let refus = runner
        .run_cancellable("G_espctx", "alice", "espion::show(7)", &limites, None, &token)
        .await
        .expect_err("le jeton déjà annulé annule avant tout");
    assert!(
        matches!(refus, LymailleError::ScriptCancelled),
        "`ScriptCancelled` attendue, obtenu : {refus:?}"
    );
    assert_eq!(
        appels.load(Ordering::SeqCst),
        0,
        "aucun module d'hôte n'a été appelé"
    );
}

/// Scenario « annulation et délai restent deux erreurs distinctes » : `ScriptTimeout` sans
/// annulation, `ScriptCancelled` avec — un seul résultat typé, sans panique ; `run` sans
/// jeton se comporte comme avant.
#[tokio::test(flavor = "multi_thread")]
async fn annulation_et_delai_resten_deux_erreurs_distinctes() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_vide", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_vide", Some("G_t_vide"), &[]).await;
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let duree = ScriptLimits {
        max_duration: Duration::from_millis(300),
        max_operations: 1 << 60,
        ..Default::default()
    };

    let refus = runner
        .run_cancellable("G_vide", "alice", "loop {}", &duree, None, &CancelToken::new())
        .await
        .expect_err("sans annulation, le délai typé tient");
    assert!(
        matches!(refus, LymailleError::ScriptTimeout),
        "`ScriptTimeout` attendu sans annulation, obtenu : {refus:?}"
    );

    let (rendu, _mesure) = annule_apres(&runner, "loop {}", &duree, Duration::from_millis(50)).await;
    assert!(
        matches!(&rendu, Err(LymailleError::ScriptCancelled)),
        "`ScriptCancelled` attendue avec annulation (les deux bornes sont atteintes : un \
             seul résultat typé), obtenu : {rendu:?}"
    );

    let refus = runner
        .run("G_vide", "alice", "loop {}", &duree, None)
        .await
        .expect_err("run sans jeton garde le comportement d'avant");
    assert!(
        matches!(refus, LymailleError::ScriptTimeout),
        "`ScriptTimeout` attendu de `run`, obtenu : {refus:?}"
    );
}

/// Extension `H_…` (issue #70) du Scenario « un type de contexte absent ou sans version
/// active ne donne aucun droit » : hôte absent, hôte rendant `None` (méthode par défaut) et
/// hôte en panne rendent le même échec fermé pour un contexte `H_…`.
#[tokio::test(flavor = "multi_thread")]
async fn un_contexte_hote_sans_droits_est_un_echec_ferme() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    let limites = ScriptLimits::default();

    for hote in [
        None,
        Some(Arc::new(HoteSandbox::sans_droits()) as SharedHost),
        Some(Arc::new(HoteSandbox::en_panne()) as SharedHost),
    ] {
        let mut deps = deps_with(
            db.clone(),
            empty_registry(),
            empty_host_registry(),
            SpyFactory::new(),
        );
        deps.host = hote;
        let runner = ScriptRunner::new(deps);
        let refus = runner
            .run("H_sandbox_alice_web", "alice", "1 + 1", &limites, None)
            .await
            .expect_err("le contexte hôte sans droits ne donne aucun droit");
        match &refus {
            LymailleError::Forbidden(message) => assert_eq!(message, "script grants unavailable"),
            autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
        }
    }
}

/// Scenario « un script ne lit aucun fichier du serveur » (amendement du 2026-12-12,
/// issue #120) : le résolveur de modules du moteur est factice — un `import` par chemin
/// absolu est refusé (`ScriptFailed`, la constante du fichier n'apparaît jamais) ; un
/// script qui appelle `resources::…` sans `import` réussit (les modules montés restent
/// joignables par leur nom qualifié).
#[tokio::test(flavor = "multi_thread")]
async fn un_script_ne_lit_aucun_fichier_du_serveur() {
    let db = db_test().await;
    create_recipes_table(&db).await;
    let alice = compte(&db, "alice", false).await;
    inserer_recette(&db, alice.user_id, "tarte", false).await;
    inserer_type(&db, "G_recettes", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_cuisine", Some("G_recettes"), &[]).await;
    let deps = deps_with(
        db.clone(),
        recipes_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    );
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    // Le fichier `.rhai` du Given, écrit par le test : il exporte la constante canary. Un
    // module Rhai expose ses **fonctions** comme membres (un `const` de fichier ne l'est
    // pas) — la constante voyage donc dans la fonction qui la rend.
    let dossier = std::env::temp_dir().join(format!("miryad-script-runner-120-{}", std::process::id()));
    std::fs::create_dir_all(&dossier).expect("dossier de test créé");
    let chemin = dossier.join("module.rhai");
    std::fs::write(&chemin, "fn valeur() { \"valeur-canary-import-9f3k\" }")
        .expect("fichier .rhai de test écrit");

    let script_import = format!(
        r#"import "{}" as canary_fichier; canary_fichier::valeur()"#,
        chemin.display()
    );
    let refus = runner
        .run("G_cuisine", "alice", &script_import, &limites, None)
        .await
        .expect_err("un import par chemin absolu est refusé par le résolveur factice");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                !message.contains("valeur-canary-import-9f3k"),
                "la constante importée n'apparaît jamais : {message}"
            );
            assert!(
                !message.contains("fn valeur"),
                "le source du fichier importé n'apparaît jamais : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }

    // Sans `import`, un module monté reste joignable par son nom qualifié.
    let rendu = runner
        .run(
            "G_cuisine",
            "alice",
            r#"resources::list("recipes", "")"#,
            &limites,
            None,
        )
        .await
        .expect("un script sans import réussit");
    assert_eq!(listed_titles(&rendu), vec!["tarte".to_owned()]);

    let _ = std::fs::remove_dir_all(&dossier);
}

/// Scenario « print et debug n'écrivent rien » (amendement du 2026-12-12, issue #120) :
/// `on_print` / `on_debug` du moteur du script jettent le texte — ni sortie standard, ni
/// trace. Prouvé par re-exécution : ce test relance son propre binaire en mode enfant
/// (garde par variable d'environnement, `--nocapture`) ; l'enfant exécute un script qui
/// appelle `print` puis `debug` avec un canary et rend `42`, et écrit la valeur rendue
/// dans un fichier ; le parent asserte que l'enfant a réussi, que ni sa sortie standard ni
/// sa sortie d'erreur ne portent le canary, et que la valeur est rendue.
#[tokio::test(flavor = "multi_thread")]
async fn print_et_debug_n_ecrivent_rien() {
    const GARDE: &str = "MIRYAD_SCRIPT_RUNNER_PRINT_DEBUG_ENFANT";
    const SORTIE: &str = "MIRYAD_SCRIPT_RUNNER_PRINT_DEBUG_SORTIE";
    const CANARY: &str = "canary-print-debug-9f3k";

    if std::env::var_os(GARDE).is_some() {
        // Branche enfant : exécute le script et écrit la valeur rendue dans le fichier.
        let db = db_test().await;
        compte(&db, "alice", false).await;
        inserer_type(&db, "G_print", grants(&[], &[]), true).await;
        inserer_contexte(&db, "G_contexte_print", Some("G_print"), &[]).await;
        let deps = deps_with(db, empty_registry(), empty_host_registry(), SpyFactory::new());
        let runner = ScriptRunner::new(deps);
        let script = format!(r#"print("{CANARY}"); debug("{CANARY}"); 42"#);
        let rendu = runner
            .run(
                "G_contexte_print",
                "alice",
                &script,
                &ScriptLimits::default(),
                None,
            )
            .await
            .expect("le script rend sa valeur");
        let chemin = std::env::var_os(SORTIE).expect("chemin de sortie de l'enfant");
        std::fs::write(chemin, rendu.to_string()).expect("valeur rendue écrite");
        return;
    }

    // Branche parente : relance ce binaire en enfant et observe ses sorties.
    let executable = std::env::current_exe().expect("binaire de test courant");
    let dossier = std::env::temp_dir().join(format!("miryad-print-debug-{}", std::process::id()));
    std::fs::create_dir_all(&dossier).expect("dossier de test créé");
    let chemin = dossier.join("rendu.txt");
    let chemin_enfant = chemin.clone();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(executable)
            .arg("--exact")
            .arg("lymaille::script_runner::tests::print_et_debug_n_ecrivent_rien")
            .arg("--nocapture")
            .env(GARDE, "1")
            .env(SORTIE, chemin_enfant)
            .output()
    })
    .await
    .expect("la relance s'exécute")
    .expect("la relance du binaire de test aboutit");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        output.status.success(),
        "l'enfant a réussi ; stdout : {stdout} ; stderr : {stderr}"
    );
    assert!(
        stdout.contains("running 1 test"),
        "l'enfant a exécuté exactement ce test ; stdout : {stdout}"
    );
    assert!(
        !stdout.contains(CANARY) && !stderr.contains(CANARY),
        "print et debug n'écrivent rien — le canary ne traverse aucune sortie ; \
         stdout : {stdout}"
    );
    let rendu = std::fs::read_to_string(&chemin).expect("la valeur rendue est écrite par l'enfant");
    assert_eq!(rendu.trim(), "42", "la valeur du script est rendue");
    let _ = std::fs::remove_dir_all(&dossier);
}

// ── Amendement 2026-12-16 : modules amont `prometheus`, `loki`, `diag` dans les scripts ────

/// Client diag de test sans réseau (amendement 2026-12-16, motif des tests de
/// `../workflow/rhai_step.rs`, `diag_client_sans_reseau`) : `bearer_client` sur une
/// `kube::Config` d'URL `http://127.0.0.1:1` — la validation locale du client (`DIAGC-001`)
/// échoue avant toute requête, ce client n'atteint donc jamais le réseau. `bearer_client`
/// exige un runtime tokio courant (les `#[tokio::test]` ci-dessous le fournissent).
#[cfg(feature = "diag")]
fn diag_client_sans_reseau() -> vynil_core::diag::DiagClient {
    let kube_config = kube::Config::new("http://127.0.0.1:1".parse().expect("URL de test valide"));
    let kube_client = vynil_core::diag::bearer_client(&kube_config, "jeton")
        .expect("client diag de test : runtime tokio courant, jeton non vide");
    vynil_core::diag::DiagClient::new(kube_client, vynil_core::diag::DiagConfig::default())
}

/// Le script des quatre Scenario amont : un appel `diag::get_item` avec un genre hors de la
/// liste fermée — monté, il échoue sur la validation locale du client (`DIAGC-001`,
/// « unknown kind ») ; absent, il échoue sur le module introuvable.
#[cfg(feature = "diag")]
const SCRIPT_DIAG: &str = r#"diag::get_item("genre-inexistant", "ns", "nom", "state")"#;

/// Scenario « un module amont accordé par le type de contexte est monté dans le script »
/// (amendement 2026-12-16, features `diag` et `lymaille`) : client diag `Authenticated`
/// fourni, `script_grants.modules` nomme `diag` — l'appel du script échoue sur la
/// validation locale du client (`DIAGC-001`, « unknown kind ») : le module est bien monté
/// (un module absent échouerait sur « introuvable », sans validation aucune à rendre).
#[cfg(feature = "diag")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_amont_accorde_par_le_type_de_contexte_est_monte_dans_le_script() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_diag", grants(&[], &["diag"]), true).await;
    inserer_contexte(&db, "G_diagctx", Some("G_t_diag"), &[]).await;
    let upstream =
        Arc::new(UpstreamModules::default().with_diag(diag_client_sans_reseau(), HostAccess::Authenticated));
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    )
    .with_upstream(upstream);
    let runner = ScriptRunner::new(deps);

    let refus = runner
        .run("G_diagctx", "alice", SCRIPT_DIAG, &ScriptLimits::default(), None)
        .await
        .expect_err("la validation locale du client diag échoue le script");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                message.contains("DIAGC-001") && message.contains("unknown kind"),
                "l'erreur de validation locale du client diag est portée : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « un module amont non accordé n'est pas monté » (amendement 2026-12-16) : le
/// même client fourni, un type dont `script_grants.modules` est vide — le même script
/// échoue en `ScriptFailed` parce que le module `diag` est introuvable ; la validation
/// locale du client, elle, n'est jamais atteinte.
#[cfg(feature = "diag")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_amont_non_accorde_n_est_pas_monte() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_diag", grants(&[], &[]), true).await;
    inserer_contexte(&db, "G_diagctx", Some("G_t_diag"), &[]).await;
    let upstream =
        Arc::new(UpstreamModules::default().with_diag(diag_client_sans_reseau(), HostAccess::Authenticated));
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    )
    .with_upstream(upstream);
    let runner = ScriptRunner::new(deps);

    let refus = runner
        .run("G_diagctx", "alice", SCRIPT_DIAG, &ScriptLimits::default(), None)
        .await
        .expect_err("le module amont non accordé est introuvable");
    match &refus {
        LymailleError::ScriptFailed(message) => {
            assert!(
                message.contains("diag") && !message.contains("DIAGC-001"),
                "le module `diag` est introuvable et sa validation locale jamais atteinte : \
                 {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « un module amont `AdminOnly` est refusé à un spectateur non admin »
/// (amendement 2026-12-16) : client diag `AdminOnly` accordé par le type de contexte —
/// un non-admin fait échouer `run` en `Forbidden("upstream module unavailable")` avant
/// toute évaluation ; un admin évalue le script (la validation locale du client y échoue :
/// le module est monté pour lui).
#[cfg(feature = "diag")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_amont_admin_only_est_refuse_a_un_spectateur_non_admin() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    compte(&db, "carol", true).await;
    inserer_type(&db, "G_t_diag", grants(&[], &["diag"]), true).await;
    inserer_contexte(&db, "G_diagctx", Some("G_t_diag"), &[]).await;
    let upstream =
        Arc::new(UpstreamModules::default().with_diag(diag_client_sans_reseau(), HostAccess::AdminOnly));
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        empty_host_registry(),
        SpyFactory::new(),
    )
    .with_upstream(upstream);
    let runner = ScriptRunner::new(deps);
    let limites = ScriptLimits::default();

    let refus = runner
        .run("G_diagctx", "alice", SCRIPT_DIAG, &limites, None)
        .await
        .expect_err("le non-admin ne passe pas la politique AdminOnly");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert_eq!(message, "upstream module unavailable");
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    // L'admin évalue le script : le module est monté pour lui, la validation locale du
    // client diag échoue le script — jamais `Forbidden`.
    let rendu = runner
        .run("G_diagctx", "carol", SCRIPT_DIAG, &limites, None)
        .await;
    match rendu {
        Err(LymailleError::ScriptFailed(message)) => {
            assert!(
                message.contains("DIAGC-001"),
                "le module est monté et évalué pour l'admin : {message}"
            );
        }
        autre => panic!("`ScriptFailed` attendue pour l'admin, obtenu : {autre:?}"),
    }
}

/// Scenario « un module d'hôte ne remplace pas un module amont » (amendement 2026-12-16) :
/// un client diag fourni (politique `Authenticated`, pour isoler la règle de collision de
/// la règle `AdminOnly`) et un module d'hôte nommé `diag`, tous deux accordés — `run`
/// échoue en `Forbidden("upstream module unavailable")` sans évaluation (échec fermé,
/// comme à l'assemblage : un `HostModule` de l'hôte nommé comme un amont fourni échoue
/// au lieu de remplacer silencieusement le module amont).
#[cfg(feature = "diag")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_hote_ne_remplace_pas_un_module_amont() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    inserer_type(&db, "G_t_diag", grants(&[], &["diag"]), true).await;
    inserer_contexte(&db, "G_diagctx", Some("G_t_diag"), &[]).await;
    let mut registres = HostModules::new();
    registres
        .register(Arc::new(ModuleFixture {
            name: "diag",
            access: HostAccess::Authenticated,
        }))
        .expect("le module d'hôte nommé diag se registre");
    let upstream =
        Arc::new(UpstreamModules::default().with_diag(diag_client_sans_reseau(), HostAccess::Authenticated));
    let deps = deps_with(
        db.clone(),
        empty_registry(),
        Arc::new(registres),
        SpyFactory::new(),
    )
    .with_upstream(upstream);
    let runner = ScriptRunner::new(deps);

    let refus = runner
        .run("G_diagctx", "alice", SCRIPT_DIAG, &ScriptLimits::default(), None)
        .await
        .expect_err("le module d'hôte ne remplace pas le module amont");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert_eq!(message, "upstream module unavailable");
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

// ── Tâche 2026-12-24 (`../secret.sdd`) : le sujet du spectateur passe au résolveur ────────

/// Résolveur qui enregistre les `subject` reçus par `resolve_for` et rend une clé par sujet
/// (motif du Scenario « le propriétaire de la session atteint le résolveur » de
/// `../secret.sdd`) ; `resolve` seul échoue — seule la passe qui porte le sujet satisfait le
/// contrat.
#[derive(Default)]
struct ResolveurParSujet {
    sujets: Mutex<Vec<String>>,
}

impl ResolveurParSujet {
    fn sujets(&self) -> Vec<String> {
        self.sujets.lock().expect("verrou du résolveur par sujet").clone()
    }
}

#[::async_trait::async_trait]
impl SecretResolver for ResolveurParSujet {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
        Err(LymailleError::SecretUnresolved(reference.to_owned()))
    }

    async fn resolve_for(&self, _reference: &str, subject: &str) -> Result<Zeroizing<String>, LymailleError> {
        self.sujets
            .lock()
            .expect("verrou du résolveur par sujet")
            .push(subject.to_owned());
        Ok(Zeroizing::new(format!("cle-{subject}")))
    }
}

// ── Tâche 0.11.0 (amendement `DEC-39`) : un type privé n'emprunte pas les droits du catalogue ──

/// Ligne de contexte privé `(owner, name)` désignant le type `context_type` (SQL brut, même
/// motif que `../interactive/manager.rs` — les hooks ne sont pas sollicités).
async fn inserer_contexte_prive(db: &DatabaseConnection, owner_id: i32, name: &str, context_type: &str) {
    let context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit");
    let value = serde_json::to_value(context).expect("le contexte se serialise");
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("miryad_lymaille_user_contexts"))
        .columns(["owner_id", "name", "context", "context_type", "created_at"])
        .values(vec![
            Expr::val(owner_id),
            Expr::val(name),
            Expr::val(value),
            Expr::val(context_type.to_owned()),
            Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de contexte inseree");
}

/// Scenario « un type privé n'emprunte pas les droits du catalogue » (amendement 0.11.0,
/// DSD `DEC-39`) : un contexte personnel désignant `t` — un nom hors `G_…`, donc un type
/// privé — n'emprunte pas les droits d'une ligne nue `t` au catalogue qui accorde le module
/// d'hôte `view` : `run` échoue en `Forbidden("script grants unavailable")`, le catalogue
/// n'étant jamais lu par ce nom.
#[tokio::test(flavor = "multi_thread")]
async fn un_type_prive_n_emprunte_pas_les_droits_du_catalogue() {
    let db = db_test().await;
    let alice = compte(&db, "alice", false).await;
    // Ligne nue `t` au catalogue : accorde le module d'hôte `view`.
    inserer_type(&db, "t", grants(&[], &["view"]), true).await;
    // Contexte personnel de alice, désignant le type `t`.
    inserer_contexte_prive(&db, alice.user_id, "perso", "t").await;
    let deps = deps_with(db, empty_registry(), host_registry(), SpyFactory::new());
    let runner = ScriptRunner::new(deps);

    let refus = runner
        .run("perso", "alice", "view::show(7)", &ScriptLimits::default(), None)
        .await
        .expect_err("un type privé n'accorde aucun droit de script (DEC-39)");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert_eq!(message, "script grants unavailable");
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

/// Tâche 2026-12-24 (`../secret.sdd`) : l'exécuteur de dashboard scripté résout le secret
/// statique d'un serveur MCP **sous le sujet du spectateur** de l'exécution — le `subject`
/// passé à `run` atteint le résolveur (`resolve_for`), jamais `resolve` nu.
#[tokio::test(flavor = "multi_thread")]
async fn le_script_passe_le_sujet_du_spectateur_au_resolveur() {
    let db = db_test().await;
    compte(&db, "alice", false).await;
    fixtures_role_mcp(&db).await;
    let resolveur = Arc::new(ResolveurParSujet::default());
    let deps = ScriptDeps {
        db: db.clone(),
        readers: empty_registry(),
        host_modules: Arc::new(HostModules::new()),
        secrets: Arc::clone(&resolveur) as Arc<dyn SecretResolver>,
        clock: Arc::new(SystemClock::new()),
        host: None,
        mcp: SpyFactory::new(),
        upstream: Arc::default(),
    };
    let runner = ScriptRunner::new(deps);

    let rendu = runner
        .run(
            "G_ops_ok",
            "alice",
            "grafana::ping(#{})",
            &ScriptLimits::default(),
            None,
        )
        .await
        .expect("le rôle statique monte avec l'authentification résolue sous le sujet");
    assert_eq!(rendu, json!({"pong": true}));
    // Le connecteur espion sonde l'auth au listing puis à l'appel : deux résolutions, toutes
    // deux sous le sujet du spectateur — le contrat est « chaque résolution porte le sujet »,
    // pas un nombre d'appels (le listing dépend du chemin du script).
    let sujets = resolveur.sujets();
    assert!(
        !sujets.is_empty(),
        "le sujet du spectateur atteint le résolveur du secret statique"
    );
    assert!(
        sujets.iter().all(|sujet| sujet == "alice"),
        "chaque résolution porte le sujet du spectateur : {sujets:?}"
    );
}
