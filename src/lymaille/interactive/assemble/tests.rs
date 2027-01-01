use super::*;
#[cfg(feature = "workflow")]
use crate::lymaille::DelegationLimits;
use crate::lymaille::definitions::mcp_server;
use crate::lymaille::host_module::{HostAccess, HostCall, HostCallError, HostFunction, HostModule};
use crate::lymaille::identity::Identity;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::event::SessionEvent;
use crate::lymaille::interactive::event::SessionEventKind;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::event::SessionOutcome;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::hub::Subscription;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::manager::Limits;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::manager::ManagerDeps;
#[cfg(feature = "workflow")]
use crate::lymaille::interactive::manager::SessionManager;
use crate::lymaille::mcp_mount::{DynMcpAuth, DynMcpConnector, McpConnectorFactory};
use crate::lymaille::store::test_support::test_db;
use crate::users::group;
use crate::users::membership::sync_group_memberships;
use crate::users::resolve_user;
#[cfg(feature = "workflow")]
use crate::workflow::subagent_step::{SubagentDeps, SubagentStep};
#[cfg(feature = "workflow")]
use ::lymaille::RunOutcome;
use ::lymaille::rhai_pad_definition;
use ::lymaille::{
    AgentKind, ContextLevel, ModelProfile, ProviderLevel, Redactor, RunEnv, RunStatus, ScriptedProvider,
    ToolsetContext,
};
use ::lymaille::{BoundaryKind, ManualClock, Presentation, Skill, ToolCall, builtin_rhai_pad_skill};
use ::lymaille::{ImageData, ImageMediaType};
use ::lymaille::{McpConnector, McpError, McpLister, McpTool};
#[cfg(feature = "workflow")]
use ::lymaille::{McpNotification, SubagentStatus, Watcher, WatcherAction};
use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::ConnectionTrait;
use serde_json::json;
#[cfg(feature = "workflow")]
use std::collections::VecDeque;
use std::sync::Mutex;
#[cfg(feature = "workflow")]
use std::sync::Weak;
use std::time::Duration;
use vynil_core::Semver;

// ── Fixtures ────────────────────────────────────────────────────────────

/// Base neuve migrée.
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

/// Catalogue câblé par `root` (admin) : profil `qwen`, provider `local` d'auth `FIXED_KEY`.
async fn wire_catalog(db: &DatabaseConnection) {
    let root = compte(db, "root", true).await;
    let _ = root;
    let stores = LymailleStores::new(db.clone(), "root".to_owned());
    stores
        .profiles()
        .put_profile(
            &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                .with_context_size(262_144),
        )
        .await
        .expect("l'admin ecrit le profil");
    stores
        .providers()
        .put_provider(
            &Provider::new(
                "local".to_owned(),
                "openai".to_owned(),
                "http://inference.invalid/v1".to_owned(),
                Some("FIXED_KEY".to_owned()),
                ProviderLevel::User,
            )
            .expect("des references simples font un provider"),
        )
        .await
        .expect("l'admin ecrit le provider");
}

/// Définition d'agent de test (nature `Work` par défaut des scénarios). DEC-32 : une
/// définition de `Work` ou `Config` ne porte pas de toolsets — ce que voit la session vient
/// du contexte lié (`select_toolsets`) ; seul un sous-agent peut les restreindre, par
/// [`agent_sous_agent`].
fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
}

/// Sous-agent de test restreint aux toolsets nommés (`AgentKind::Sub`, DEC-32 : la
/// restriction n'est portée que par un sous-agent, et ne fait qu'intersecter la liste du
/// contexte).
fn agent_sous_agent(id: &str, restriction: &[&str]) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Sub, "le prompt".to_owned())
        .with_profile("qwen".to_owned())
        .with_toolset_restriction(restriction.iter().map(|name| (*name).to_owned()).collect())
}

/// Écrit un agent privé (par son propriétaire — `classify` route vers la table privée).
async fn put_agent(db: &DatabaseConnection, owner: &CallerPrincipal, definition: &AgentDefinition) {
    LymailleStores::new(db.clone(), owner.subject.clone())
        .agents()
        .put_agent(definition)
        .await
        .expect("le proprietaire ecrit son agent");
}

/// Toolset de test nommé, avec type requis optionnel.
fn toolset(name: &str, version: &str, type_required: Option<&str>) -> Toolset {
    let toolset = Toolset::new(
        name.to_owned(),
        format!("the toolset {name}"),
        Semver::parse(version).expect("la version de fixture se parse"),
        "fn ping() { 1 }".to_owned(),
    )
    .expect("le toolset de fixture se construit");
    match type_required {
        Some(type_name) => toolset
            .with_type_requirement(
                ::lymaille::TypeRequirement::new(
                    type_name.to_owned(),
                    Semver::parse("1.0.0").expect("la version de requirement se parse"),
                )
                .expect("un nom non vide fait un requirement"),
            )
            .expect("la declaration du type est acceptee"),
        None => toolset,
    }
}

/// Toolset de test qui déclare des dépendances (DEC-32 : le droit se lit sur les dépendances
/// du toolset, plus sur la définition de l'agent). `source` est le module Rhai, qui peut
/// importer ses dépendances.
fn toolset_depends(name: &str, source: &str, deps: &[&str]) -> Toolset {
    let mut toolset = Toolset::new(
        name.to_owned(),
        format!("the toolset {name}"),
        Semver::parse("1.0.0").expect("la version de fixture se parse"),
        source.to_owned(),
    )
    .expect("le toolset de fixture se construit");
    for dep in deps {
        toolset = toolset
            .with_dependency((*dep).to_owned())
            .expect("une dependance distincte est acceptee");
    }
    toolset
}

/// Écrit la version **active** d'un toolset au catalogue, et un brouillon si `draft`.
async fn put_active_toolset(db: &DatabaseConnection, toolset: &Toolset, draft: Option<&Toolset>) {
    let active = serde_json::to_value(toolset).expect("l'actif se serialise");
    let draft_value = draft.map(|draft| serde_json::to_value(draft).expect("le brouillon se serialise"));
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_catalog_toolsets"))
        .columns([
            sea_orm::sea_query::Alias::new("toolset_id"),
            sea_orm::sea_query::Alias::new("version"),
            sea_orm::sea_query::Alias::new("active"),
            sea_orm::sea_query::Alias::new("draft"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(toolset.name()),
            sea_orm::sea_query::Expr::val(toolset.version().to_string()),
            sea_orm::sea_query::Expr::val(active),
            sea_orm::sea_query::Expr::val(draft_value),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne active de toolset inseree");
}

/// Écrit la version **active** d'un toolset privé au table privée
/// (`miryad_lymaille_toolsets`, amendement du 2026-12-12, issue #118) : la fixture du
/// `Scenario` « un non-admin n'atteint pas l'environnement du processus par un toolset privé »
/// — un toolset déjà stocké avec une dépendance brute (la sauvegarde le refuse désormais par
/// le hook de `../definitions/private_toolset.sdd`, l'assemblage le refuse en défense en
/// profondeur).
async fn put_active_toolset_prive(db: &DatabaseConnection, owner_id: i32, toolset: &Toolset) {
    let active = serde_json::to_value(toolset).expect("l'actif se serialise");
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_toolsets"))
        .columns([
            sea_orm::sea_query::Alias::new("owner_id"),
            sea_orm::sea_query::Alias::new("toolset_id"),
            sea_orm::sea_query::Alias::new("version"),
            sea_orm::sea_query::Alias::new("active"),
            sea_orm::sea_query::Alias::new("draft"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(owner_id),
            sea_orm::sea_query::Expr::val(toolset.name()),
            sea_orm::sea_query::Expr::val(toolset.version().to_string()),
            sea_orm::sea_query::Expr::val(active),
            sea_orm::sea_query::Expr::val(serde_json::Value::Null),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne active de toolset prive inseree");
}

/// Écrit un type de contexte au catalogue par `root`, avec ses rôles (nom, requis).
async fn put_type(db: &DatabaseConnection, name: &str, roles: &[(&str, bool)]) {
    let mut context_type = ContextType::new(
        name.to_owned(),
        Semver::parse("1.0.0").expect("la version de fixture se parse"),
        json!({}),
    )
    .expect("le type de fixture se construit");
    for (role, required) in roles {
        context_type = context_type
            .with_role(::lymaille::RoleSpec::new((*role).to_owned(), *required))
            .expect("le role de fixture est accepte");
    }
    LymailleStores::new(db.clone(), "root".to_owned())
        .context_types()
        .put_type(&context_type)
        .await
        .expect("l'admin ecrit le type de contexte");
}

/// Ligne de contexte privé (table `miryad_lymaille_user_contexts`, owner donné), listant
/// `toolsets` (la liste du contexte est la source des toolsets de la session — DEC-32) et
/// liant `roles` (rôle → serveur).
async fn inserer_contexte(
    db: &DatabaseConnection,
    owner_id: i32,
    name: &str,
    toolsets: &[&str],
    roles: &[(&str, &str)],
) {
    let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit");
    for toolset in toolsets {
        context = context
            .with_toolset((*toolset).to_owned())
            .expect("la liste du contexte accepte le toolset");
    }
    for (role, server) in roles {
        context = context
            .with_role((*role).to_owned(), (*server).to_owned())
            .expect("la liaison de fixture est acceptee");
    }
    inserer_contexte_de(db, owner_id, context).await;
}

/// Ligne de contexte privé pour un contexte déjà construit (paramètres compris) : même table
/// et mêmes colonnes que [`inserer_contexte`].
async fn inserer_contexte_de(db: &DatabaseConnection, owner_id: i32, context: ToolsetContext) {
    let name = context.name().to_owned();
    let value = serde_json::to_value(context).expect("le contexte se serialise");
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_user_contexts"))
        .columns([
            sea_orm::sea_query::Alias::new("owner_id"),
            sea_orm::sea_query::Alias::new("name"),
            sea_orm::sea_query::Alias::new("context"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(owner_id),
            sea_orm::sea_query::Expr::val(name),
            sea_orm::sea_query::Expr::val(value),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert).await.expect("ligne de contexte inseree");
}

/// Ligne de contexte du catalogue (`miryad_lymaille_catalog_contexts`, nom `G_…`, lu de tous),
/// listant `toolsets` — fixture des `Scenario` de l'issue #116 (un contexte catalogue dont
/// l'hôte ajoute des toolsets selon l'appelant).
async fn inserer_contexte_catalogue(db: &DatabaseConnection, name: &str, toolsets: &[&str]) {
    let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::Shared)
        .expect("le contexte de fixture se construit");
    for toolset in toolsets {
        context = context
            .with_toolset((*toolset).to_owned())
            .expect("la liste du contexte accepte le toolset");
    }
    let value = serde_json::to_value(context).expect("le contexte se serialise");
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_catalog_contexts"))
        .columns([
            sea_orm::sea_query::Alias::new("name"),
            sea_orm::sea_query::Alias::new("context"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(name),
            sea_orm::sea_query::Expr::val(value),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne de contexte catalogue inseree");
}

/// Toolset de test portant un skill.
fn toolset_avec_skill(name: &str, skill: Skill) -> Toolset {
    toolset(name, "1.0.0", None)
        .with_skill(skill)
        .expect("le skill de fixture est accepté")
}

/// Toolset de test portant un skill inséré tel quel, par désérialisation : `Toolset::with_skill`
/// refuse le nom réservé, la règle ne tombe qu'à l'assemblage (`lymaille` 0.5.0).
fn toolset_avec_skill_brut(name: &str, skill: &Skill) -> Toolset {
    let mut valeur = serde_json::to_value(toolset(name, "1.0.0", None)).expect("le toolset se serialise");
    valeur["skills"] = json!({ skill.name(): serde_json::to_value(skill).expect("le skill se serialise") });
    serde_json::from_value(valeur).expect("le toolset fautif se désérialise")
}

/// Skill de test, de nom `name` et de corps `body`.
fn skill_de_test(name: &str, body: &str) -> Skill {
    Skill::new(name.to_owned(), format!("le skill {name}"), body.to_owned())
        .expect("le skill de fixture se construit")
}

/// Réponse du modèle qui appelle l'outil `skill` avec `arguments`.
fn appel_skill(id: &str, arguments: serde_json::Value) -> InferenceResponse {
    InferenceResponse::new(
        ::lymaille::Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(id.to_owned(), "skill", arguments)],
        ),
        None,
    )
}

/// Noms des outils annoncés dans une requête, dans l'ordre reçu.
fn noms_d_outils(requete: &InferenceRequest) -> Vec<String> {
    requete
        .tools()
        .iter()
        .filter_map(|outil| outil.get("name").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Contenus des résultats d'outil que le modèle a reçus dans une requête.
fn resultats_d_outil(requete: &InferenceRequest) -> Vec<String> {
    requete
        .messages()
        .iter()
        .filter_map(|message| match message {
            ::lymaille::Message::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

/// Persiste, sous `caller`, une session d'avant l'amendement du 2026-12-01 : son unique segment
/// ne porte que `rhai_pad`, comme le faisait `TurnRunner` avant l'annonce de `skill`. Le tour
/// joué (réponse `premier`) écrit l'état et le segment.
async fn persister_session_avant_amendement(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
) {
    let resolved = resolve_inference(deps, caller, "dev")
        .await
        .expect("la résolution de l'agent réussit");
    let limits = ScratchpadLimits::new();
    let budget = resolved.profile.budget(
        u64::try_from(::lymaille::DEFAULT_SUMMARY_PROMPT.chars().count()).unwrap_or(u64::MAX),
        u64::try_from(limits.render_cap_chars()).unwrap_or(u64::MAX),
    );
    let moteur = ScratchpadEngine::builder(limits, Presentation::new())
        .build()
        .expect("le moteur vide se construit");
    let segment = SegmentContext::new(
        resolved.definition.prompt().to_owned(),
        vec![rhai_pad_definition()],
        ModelSnapshot::new(resolved.profile.model(), resolved.profile.replay()),
    );
    let etat = SessionState::new(
        session.clone(),
        AgentRef::new(resolved.definition.id(), resolved.definition.fingerprint()),
        "moncontexte",
        BTreeMap::from([("G_outils".to_owned(), "1.0.0".to_owned())]),
        deps.clock.now(),
    )
    .with_kind(SessionKind::Work);
    let provider = DynProvider(resolved.client);
    let mut ancienne = TurnRunner::new(
        provider.clone(),
        DefaultStrategy::new(
            ProviderSummarizer::new(provider, resolved.profile.clone()),
            ::lymaille::ReplayMode::None,
        ),
        resolved.profile,
        segment,
        Scratchpad::new(Arc::new(moteur)),
        resolved.stores.sessions(),
        etat,
        TurnConfig::new(
            Arc::clone(&deps.clock),
            Redactor::default(),
            Arc::clone(&deps.hub) as Arc<dyn EventSink>,
            CancelHandle::new(),
            budget,
        ),
    );
    let _premier = ancienne
        .run_turn("bonjour", &CancelHandle::new())
        .await
        .expect("le tour persiste la session d'avant l'amendement");
}

/// Persiste, sous `caller`, une session `Config` d'avant la tâche du 2026-12-24 : son unique
/// segment ne porte que les définitions `rhai_pad` et `skill` — `rhai_prod_inspect` n'existait
/// pas encore pour la nature `Config`. Le tour joué (réponse `premier`) écrit l'état et le segment.
async fn persister_session_config_avant_inpection(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
) {
    let resolved = resolve_inference(deps, caller, "cfg")
        .await
        .expect("la résolution de l'agent réussit");
    let limits = ScratchpadLimits::new();
    let budget = resolved.profile.budget(
        u64::try_from(::lymaille::DEFAULT_SUMMARY_PROMPT.chars().count()).unwrap_or(u64::MAX),
        u64::try_from(limits.render_cap_chars()).unwrap_or(u64::MAX),
    );
    let moteur = ScratchpadEngine::builder(limits, Presentation::new())
        .build()
        .expect("le moteur vide se construit");
    let segment = SegmentContext::new(
        resolved.definition.prompt().to_owned(),
        vec![rhai_pad_definition(), ::lymaille::skill_definition()],
        ModelSnapshot::new(resolved.profile.model(), resolved.profile.replay()),
    );
    let etat = SessionState::new(
        session.clone(),
        AgentRef::new(resolved.definition.id(), resolved.definition.fingerprint()),
        String::new(),
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(SessionKind::Config);
    let provider = DynProvider(resolved.client);
    let mut ancienne = TurnRunner::new(
        provider.clone(),
        DefaultStrategy::new(
            ProviderSummarizer::new(provider, resolved.profile.clone()),
            ::lymaille::ReplayMode::None,
        ),
        resolved.profile,
        segment,
        Scratchpad::new(Arc::new(moteur)),
        resolved.stores.sessions(),
        etat,
        TurnConfig::new(
            Arc::clone(&deps.clock),
            Redactor::default(),
            Arc::clone(&deps.hub) as Arc<dyn EventSink>,
            CancelHandle::new(),
            budget,
        ),
    );
    let _premier = ancienne
        .run_turn("bonjour", &CancelHandle::new())
        .await
        .expect("le tour persiste la session Config d'avant l'inpection");
}

/// Bornes des segments de la session persistée de `subject`.
async fn bornes_persistees(db: &DatabaseConnection, subject: &str, session: &SessionId) -> Vec<BoundaryKind> {
    LymailleStores::new(db.clone(), subject.to_owned())
        .sessions()
        .load(session)
        .await
        .expect("la session se relit")
        .expect("la session est persistée")
        .segments()
        .iter()
        .map(::lymaille::Segment::boundary)
        .collect()
}

/// Ligne de `miryad_lymaille_mcp_servers`.
async fn inserer_serveur(
    db: &DatabaseConnection,
    name: &str,
    url: &str,
    auth_mode: &str,
    groupes: serde_json::Value,
) {
    let actif = mcp_server::ActiveModel {
        id: NotSet,
        name: Set(name.to_owned()),
        url: Set(url.to_owned()),
        request_timeout_secs: Set(30),
        connect_timeout_secs: Set(5),
        auth_mode: Set(auth_mode.to_owned()),
        auth_ref: Set(None),
        allowed_groups: Set(groupes),
        created_at: Set(chrono::Utc::now()),
    };
    actif.insert(db).await.expect("ligne mcp_servers de test");
}

/// État de session persisté, contexte `context`, nature `kind`.
async fn inserer_session(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
    context: &str,
    kind: SessionKind,
) {
    let stores = LymailleStores::new(deps.db.clone(), caller.subject.clone());
    let state = SessionState::new(
        session.clone(),
        AgentRef::new("dev", "empreinte"),
        context,
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(kind);
    stores
        .sessions()
        .save(&state)
        .await
        .expect("etat de session sauve");
}

/// Dépendances de test : provider scripté partagé, fabrique MCP donnée (espion par défaut
/// chez les appelants existants ; amendement du 2026-12-07, lot 9 run G-b : la fabrique à
/// files de notifications du `Scenario` des sources en a besoin).
fn deps_with(
    db: DatabaseConnection,
    provider: Arc<ScriptedProvider>,
    mcp: Arc<dyn McpConnectorFactory>,
) -> AssembleDeps {
    AssembleDeps {
        db,
        host_modules: Arc::new(HostModules::new()),
        upstream: Arc::default(),
        readers: Arc::new(ResourceRegistry::new()),
        secrets: Arc::new(FixedSecret("cle-fixe")),
        hub: Arc::new(EventHub::new(None, 16)),
        clock: Arc::new(SystemClock::new()),
        host: None,
        #[cfg(feature = "embedding")]
        embedding: None,
        #[cfg(feature = "workflow")]
        delegation: None,
        inference: Arc::new(ScriptFactory(provider)),
        mcp,
    }
}

/// Dépendances de test dont l'horloge est pilotée par le test (`ManualClock`, avançable).
fn deps_avec_horloge(
    db: DatabaseConnection,
    provider: Arc<ScriptedProvider>,
    horloge: &Arc<ManualClock>,
) -> AssembleDeps {
    AssembleDeps {
        clock: Arc::clone(horloge) as Arc<dyn Clock>,
        ..deps_with(db, provider, SpyFactory::new())
    }
}

/// Fabrique d'inférence : le même provider scripté à chaque session.
struct ScriptFactory(Arc<ScriptedProvider>);

impl InferenceFactory for ScriptFactory {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        let provider: Arc<dyn DynInference> = self.0.clone();
        provider
    }
}

/// Hôte fixture des `Scenario` du profil par défaut (issue #75) : le profil qu'il désigne est
/// commutable en cours de test (preuve que le défaut est relu à **chaque** ouverture) et
/// chaque appel est compté (preuve qu'un agent à profil explicite ne le consulte pas).
struct HoteProfil {
    profil: Mutex<Option<String>>,
    appels: std::sync::atomic::AtomicUsize,
}

impl HoteProfil {
    fn new(profil: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            profil: Mutex::new(profil.map(str::to_owned)),
            appels: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn set(&self, profil: Option<&str>) {
        *self.profil.lock().expect("verrou de l'hôte") = profil.map(str::to_owned);
    }

    fn appels(&self) -> usize {
        self.appels.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteProfil {
    async fn default_profile(&self) -> Result<Option<String>, crate::lymaille::host::HostError> {
        let _ = self.appels.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.profil.lock().expect("verrou de l'hôte").clone())
    }
}

/// Hôte fixture du `Scenario` « sans profil par défaut, l'erreur nomme la cause » : sa
/// résolution échoue d'un `HostError` — erreur sans contenu, dont rien ne doit traverser.
struct HoteEnPanne;

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteEnPanne {
    async fn default_profile(&self) -> Result<Option<String>, crate::lymaille::host::HostError> {
        Err(crate::lymaille::host::HostError)
    }
}

/// Hôte fixture des `Scenario` de l'issue #116 (DSD `DEC-36`) : ajoute les noms `noms` au
/// contexte `context` pour le sujet `sujet` seulement ; aucun ajout pour tout autre appelant ou
/// tout autre contexte.
struct HoteAjouts {
    context: String,
    sujet: String,
    noms: Vec<String>,
}

impl HoteAjouts {
    fn new(context: &str, sujet: &str, noms: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            context: context.to_owned(),
            sujet: sujet.to_owned(),
            noms: noms.iter().map(|nom| (*nom).to_owned()).collect(),
        })
    }
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteAjouts {
    async fn context_toolsets(
        &self,
        context: &str,
        caller: &CallerPrincipal,
    ) -> Result<Vec<String>, crate::lymaille::host::HostError> {
        if context == self.context && caller.subject == self.sujet {
            Ok(self.noms.clone())
        } else {
            Ok(vec![])
        }
    }
}

/// Hôte fixture du `Scenario` « une session sans contexte lié » (issue #116, DSD `DEC-36`) :
/// ajoute `noms` à **tout** contexte pour le sujet `sujet`, et compte chaque appel — un appel
/// portant un contexte factice prouverait que la délégation a rendu autre chose que « pas de
/// contexte stocké ». Un contexte utilisateur peut porter légitimement le nom `empty` : le test
/// ne repose jamais sur ce nom.
#[cfg(feature = "workflow")]
struct HoteAjoutsTous {
    sujet: String,
    noms: Vec<String>,
    appels: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "workflow")]
impl HoteAjoutsTous {
    fn new(sujet: &str, noms: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            sujet: sujet.to_owned(),
            noms: noms.iter().map(|nom| (*nom).to_owned()).collect(),
            appels: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn appels(&self) -> usize {
        self.appels.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(feature = "workflow")]
#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteAjoutsTous {
    async fn context_toolsets(
        &self,
        _context: &str,
        caller: &CallerPrincipal,
    ) -> Result<Vec<String>, crate::lymaille::host::HostError> {
        let _ = self.appels.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if caller.subject == self.sujet {
            Ok(self.noms.clone())
        } else {
            Ok(vec![])
        }
    }
}

/// Hôte fixture des `Scenario` #146 (référence du niveau partagé) : rend la réponse donnée
/// pour `shared_memory_reference` (référence, `None` ou `Err(HostError)`) et note le nom du
/// contexte reçu à chaque appel.
struct HoteReference {
    reponse: Result<Option<String>, crate::lymaille::host::HostError>,
    contextes: Mutex<Vec<String>>,
}

impl HoteReference {
    fn new(reponse: Result<Option<String>, crate::lymaille::host::HostError>) -> Arc<Self> {
        Arc::new(Self {
            reponse,
            contextes: Mutex::new(Vec::new()),
        })
    }

    fn contextes(&self) -> Vec<String> {
        self.contextes.lock().expect("verrou de l'hôte").clone()
    }
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteReference {
    async fn shared_memory_reference(
        &self,
        context: &str,
        _caller: &CallerPrincipal,
    ) -> Result<Option<String>, crate::lymaille::host::HostError> {
        self.contextes
            .lock()
            .expect("verrou de l'hôte")
            .push(context.to_owned());
        self.reponse.clone()
    }
}

/// Hôte fixture de l'amendement 0.11.0 (`./assemble.sdd`, DSD
/// `agent-sessions/delegation#FR-19`) : la liste des sous-agents est commutable en cours de test
/// (`None` = la liste de la définition s'applique, `Some` la remplace — vide = aucune délégation),
/// les cibles sont des couples (nom désignable, identifiant `H_…`) et chaque identifiant résout
/// au contexte posé (`Err(())` = le `resolve_context` de l'hôte est en panne). Les drapeaux de
/// panne rendent `delegation_subagents` / `delegation_targets` en échec — l'amendement 0.11.0
/// fait échouer le tour sur une panne de l'hôte.
#[cfg(feature = "workflow")]
struct HoteDelegation {
    sous_agents: Mutex<Option<Vec<String>>>,
    cibles: Mutex<Vec<(String, String)>>,
    contextes: Mutex<BTreeMap<String, Result<ToolsetContext, ()>>>,
    panne_liste: bool,
    panne_cibles: bool,
}

#[cfg(feature = "workflow")]
impl HoteDelegation {
    fn nouveau() -> Arc<Self> {
        Arc::new(Self {
            sous_agents: Mutex::new(None),
            cibles: Mutex::new(Vec::new()),
            contextes: Mutex::new(BTreeMap::new()),
            panne_liste: false,
            panne_cibles: false,
        })
    }

    fn en_panne(panne_liste: bool, panne_cibles: bool) -> Arc<Self> {
        Arc::new(Self {
            sous_agents: Mutex::new(None),
            cibles: Mutex::new(Vec::new()),
            contextes: Mutex::new(BTreeMap::new()),
            panne_liste,
            panne_cibles,
        })
    }

    fn set_liste(&self, liste: Option<&[&str]>) {
        *self.sous_agents.lock().expect("verrou de l'hôte") =
            liste.map(|noms| noms.iter().map(|nom| (*nom).to_owned()).collect());
    }

    fn set_cibles(&self, cibles: &[(&str, &str)]) {
        *self.cibles.lock().expect("verrou de l'hôte") = cibles
            .iter()
            .map(|(cible, identifiant)| ((*cible).to_owned(), (*identifiant).to_owned()))
            .collect();
    }

    fn poser_contexte(&self, identifiant: &str, contexte: Result<ToolsetContext, ()>) {
        self.contextes
            .lock()
            .expect("verrou de l'hôte")
            .insert(identifiant.to_owned(), contexte);
    }
}

#[cfg(feature = "workflow")]
#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteDelegation {
    async fn delegation_subagents(
        &self,
        _context: &str,
        _caller: &CallerPrincipal,
    ) -> Result<Option<Vec<String>>, crate::lymaille::host::HostError> {
        if self.panne_liste {
            return Err(crate::lymaille::host::HostError);
        }
        Ok(self.sous_agents.lock().expect("verrou de l'hôte").clone())
    }

    async fn delegation_targets(
        &self,
        _context: &str,
        _caller: &CallerPrincipal,
    ) -> Result<Vec<(String, String)>, crate::lymaille::host::HostError> {
        if self.panne_cibles {
            return Err(crate::lymaille::host::HostError);
        }
        Ok(self.cibles.lock().expect("verrou de l'hôte").clone())
    }

    async fn resolve_context(
        &self,
        id: &str,
        _caller: &CallerPrincipal,
    ) -> Result<Option<ToolsetContext>, crate::lymaille::host::HostError> {
        match self.contextes.lock().expect("verrou de l'hôte").get(id) {
            Some(Ok(contexte)) => Ok(Some(contexte.clone())),
            Some(Err(())) => Err(crate::lymaille::host::HostError),
            None => Ok(None),
        }
    }
}

/// Contexte cible d'un `Scenario` de l'amendement 0.11.0 : un contexte `H_…` (le niveau est
/// sans effet sur le contrôle de compatibilité) listant `toolsets`.
#[cfg(feature = "workflow")]
fn contexte_cible(nom: &str, toolsets: &[&str]) -> ToolsetContext {
    let mut context =
        ToolsetContext::new(nom.to_owned(), ContextLevel::User).expect("le contexte de fixture se construit");
    for toolset in toolsets {
        context = context
            .with_toolset((*toolset).to_owned())
            .expect("la liste du contexte accepte le toolset");
    }
    context
}

/// Fabrique d'inférence des `Scenario` du profil par défaut : relaie le provider scripté et
/// note l'adresse de chaque provider résolu — c'est par elle que le test distingue les
/// profils (`qwen` → `local`, `autre` → le provider d'`http://autre.invalid/v1`).
struct FabriqueAdresse {
    provider: Arc<ScriptedProvider>,
    adresses: Mutex<Vec<String>>,
}

impl FabriqueAdresse {
    fn new(provider: Arc<ScriptedProvider>) -> Arc<Self> {
        Arc::new(Self {
            provider,
            adresses: Mutex::new(Vec::new()),
        })
    }

    fn adresses(&self) -> Vec<String> {
        self.adresses.lock().expect("verrou de la fabrique").clone()
    }
}

impl InferenceFactory for FabriqueAdresse {
    fn make(&self, address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        self.adresses.lock().expect("verrou de la fabrique").push(address);
        let provider: Arc<dyn DynInference> = self.provider.clone();
        provider
    }
}

/// Résolveur de secrets de test : `FIXED_KEY` rend la valeur fixe, toute autre référence
/// est `SecretUnresolved`.
struct FixedSecret(&'static str);

impl SecretResolver for FixedSecret {
    fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
        if reference == "FIXED_KEY" {
            Ok(Zeroizing::new(self.0.to_owned()))
        } else {
            Err(LymailleError::SecretUnresolved(reference.to_owned()))
        }
    }
}

// Case G1 (lot 9, `assemble.sdd`, `Must` (a)) : `AssembleDeps::new` pose `delegation: None`
// — sans table, le comportement reste celui de l'avant-lot.
#[cfg(feature = "workflow")]
#[tokio::test]
async fn assemble_deps_new_ne_porte_aucun_pilote() {
    let db = db_test().await;
    let deps = AssembleDeps::new(
        db,
        Arc::new(ResourceRegistry::new()),
        Arc::new(FixedSecret("cle-fixe")),
        Arc::new(EventHub::new(None, 16)),
    );
    assert!(
        deps.delegation.is_none(),
        "sans délégation, le champ vaut None (`Must` (a))"
    );
}

// ── Lot 9, run G-a, case G2 (`Must` (b)) : pilote de la session à l'assemblage ──────────

/// Agent principal déclarant les sous-agents nommés (lot 9, G2).
#[cfg(feature = "workflow")]
fn agent_deleguant(id: &str, sous_agents: &[&str]) -> AgentDefinition {
    agent(id, AgentKind::Work).with_delegable(sous_agents.iter().map(|name| (*name).to_owned()).collect())
}

/// Sous-agent de test portant un schéma de sortie (lot 9, G2).
#[cfg(feature = "workflow")]
fn sous_agent_avec_schema(id: &str, schema: serde_json::Value) -> AgentDefinition {
    agent_sous_agent(id, &[]).with_output_schema(schema)
}

/// Sous-agent de test **sans restriction** de toolsets (issue #116) : il voit la liste entière du
/// contexte — c'est par lui qu'un run délégué montre la complétion du contexte stocké par l'hôte
/// (une restriction vide, `Some([])`, monterait aucun toolset et masquerait l'ajout).
#[cfg(feature = "workflow")]
fn sous_agent_sans_restriction(id: &str, schema: serde_json::Value) -> AgentDefinition {
    agent(id, AgentKind::Sub).with_output_schema(schema)
}

/// Inférence qui ne revient jamais : l'assemblage ne lance aucun run de sous-agent. Le trait
/// de `../../workflow/subagent_step.rs` se nomme par son chemin complet : importé, il entre en
/// résolution méthode et entre en collision avec le `DynInference` de ce fichier (deux
/// impls blanket pour tout `InferenceProvider`).
#[cfg(feature = "workflow")]
struct JamaisInference;

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::DynInference for JamaisInference {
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

/// Fabrique d'inférence du step de la table : une inférence qui ne revient jamais.
#[cfg(feature = "workflow")]
struct JamaisFabrique;

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::InferenceFactory for JamaisFabrique {
    fn make(
        &self,
        _address: String,
        _api_key: Option<String>,
    ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
        Arc::new(JamaisInference)
    }
}

/// Le step de la table des pilotes : base mémoire, secrets non résolus, inférence qui ne
/// revient jamais — la table ne le tient que pour ses lanceurs, l'assemblage n'en lance aucun.
#[cfg(feature = "workflow")]
async fn table_step() -> Arc<SubagentStep> {
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db: test_db().await,
            secrets: Arc::new(FixedSecret("cle-fixe")),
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

/// La table des pilotes de test : bornes par défaut, step [`table_step`].
#[cfg(feature = "workflow")]
async fn table_pilotes() -> Arc<DelegationSessions> {
    Arc::new(
        DelegationSessions::new(DelegationLimits::default(), table_step().await)
            .expect("la table de test se construit"),
    )
}

/// Scenario « le pilote est créé une fois par session » (lot 9, G2) : deux assemblages de la
/// même session partagent le même pilote (même `Arc`), la table ne porte qu'un pilote ; une
/// autre session reçoit un autre pilote.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn le_pilote_est_cree_une_fois_par_session() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-pilote-une-fois").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote_premier = premier.delegation.expect("un pilote est construit");
    let pilote_second = second.delegation.expect("le pilote est retrouvé");
    assert!(
        Arc::ptr_eq(&pilote_premier, &pilote_second),
        "les deux assemblages partagent le même pilote"
    );
    assert!(
        table.get(&session).is_some(),
        "la table porte le pilote de la session"
    );
    assert!(
        format!("{table:?}").contains("driver_count: 1"),
        "la table ne porte qu'un pilote : {table:?}"
    );

    let autre = SessionId::new("s-pilote-autre").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &autre, "moncontexte", SessionKind::Work).await;
    let troisieme = assemble_session(&deps, &alice, SessionKind::Work, "dev", &autre, None, None)
        .await
        .expect("l'autre session s'assemble");
    let pilote_autre = troisieme.delegation.expect("l'autre session a son pilote");
    assert!(
        !Arc::ptr_eq(&pilote_premier, &pilote_autre),
        "une autre session reçoit un autre pilote"
    );
    assert!(
        format!("{table:?}").contains("driver_count: 2"),
        "la table porte les deux pilotes : {table:?}"
    );
}

/// Scenario « une session Config n'a pas de pilote » (lot 9, G2) : la table reste vide,
/// l'assemblage ne porte aucun pilote et aucun client MCP n'est monté. Amendement du
/// 2026-12-07 (lot 9, run G-b, case G3) : les modules `delegate`/`todo` que le `Scenario`
/// refuse sont assertés ici — aucun n'est accordé à une session Config.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_session_config_n_a_pas_de_pilote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    let table = table_pilotes().await;
    let spy = SpyFactory::new();
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-pilote-config").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    assert!(
        table.get(&session).is_none(),
        "la table reste vide pour une session Config"
    );
    assert!(
        assembled.delegation.is_none(),
        "une session Config n'a pas de pilote"
    );
    assert!(
        format!("{table:?}").contains("driver_count: 0"),
        "la table est vide : {table:?}"
    );
    assert_eq!(spy.calls(), 0, "aucun client MCP n'est monté pour Config");
    // Case G3 (run G-b) : `delegate` et `todo` ne sont accordés à aucune session Config —
    // le module brut n'est pas enregistré dans le moteur (DEC-32 : seul un toolset qui les
    // déclare les atteindrait, et aucun pilote — donc aucune capacité — n'existe ici).
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("cfg", &redactor, &clock);
    let delegate = pad.run("delegate::agents()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            delegate.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "une session Config n'a pas de module `delegate` : {:?}",
        delegate.status()
    );
    let todo = pad.run("todo::list()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            todo.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "une session Config n'a pas de module `todo` : {:?}",
        todo.status()
    );
}

/// Scenario « les sous-agents déclarés sont ceux que la définition autorise » (lot 9, G2) :
/// `reviewer` (présent, avec schéma) est déclaré, `ghost` (absent du catalogue) ne l'est pas — un
/// avis **nommé** portant sa raison `definition missing` (tâche 0.13.0, cedant l'« avis sans nom »
/// du 2026-12-07 ; écart de spec remonté) — et l'empreinte change si le schéma de `reviewer`
/// change. Le registre n'a pas d'accesseur public des déclarés : la preuve passe par l'empreinte
/// (la sérialisation canonique de l'ensemble déclaré) et par l'avis.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_sous_agents_declares_sont_ceux_que_la_definition_autorise() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer", "ghost"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-pilote-declares").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "reviewer".to_owned(),
        (json!({"type": "object"}), ::lymaille::DEFAULT_CORRECTIONS),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "seul `reviewer` est déclaré, avec son schéma et les corrections par défaut"
    );
    // Tâche 0.13.0 : un écarté reçoit un avis **nommé** — le sous-agent et sa raison. `ghost` est
    // absent du catalogue → `definition missing`. L'ancien Scenario 2026-12-07 (« un avis sans nom
    // est rendu ») est surcedé par le Scenario 0.13.0 « un sous-agent sans schéma de sortie n'est
    // pas annoncé » — écart de spec remonté au rapport.
    assert!(
        assembled
            .notices()
            .contains(&format!("{SOUS_AGENT_NON_DELEGABLE}: ghost (definition missing)")),
        "l'avis nommé porte `ghost` et sa raison `definition missing` : {:?}",
        assembled.notices()
    );

    // Le schéma de `reviewer` change : l'entrée est oubliée — le registre figé (case G8,
    // `Must` (h)) ne reconstruit jamais un pilote, la nouvelle liste s'applique au pilote
    // suivant — et le pilote neuf porte une autre empreinte.
    let empreinte_avant = pilote.fingerprint.clone();
    assert!(table.forget(&session), "l'entrée de la session est retirée");
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema(
            "reviewer",
            json!({"type": "object", "properties": {"verdict": {"type": "string"}}}),
        ),
    )
    .await;
    let reassembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote_neuf = reassembled.delegation.expect("un pilote neuf est construit");
    assert_ne!(
        pilote_neuf.fingerprint, empreinte_avant,
        "l'empreinte change si le schéma de `reviewer` change"
    );
}

/// Scenario « un sous-agent sans schéma de sortie n'est pas annoncé » (0.13.0, `./assemble.sdd`) :
/// `bon` (définition, schéma, toolsets disponibles) est déclaré ; `sans_schema` (définition sans
/// schéma de sortie), `hors_toolsets` (toolsets non disponibles ici) et `fantome` (aucune
/// définition) sont écartés, chacun avec **un avis nommé** portant sa raison (`no output schema`,
/// `toolsets not available here`, `definition missing`). Le `Given` du Scenario nomme trois
/// candidats mais son `Then` rend les trois raisons : le quatrième candidat (`fantome`) couvre la
/// raison `definition missing`, sinon le `Then` n'est pas vérifiable. La preuve de l'ensemble
/// déclaré passe par l'empreinte (le registre n'a pas d'accesseur public des déclarés) et par
/// `delegate::agents()`, qui ne rend que `bon`.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_sans_schema_de_sortie_n_est_pas_annonce() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation_noms(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_dl"], &[]).await;
    put_agent(
        &db,
        &alice,
        &agent_deleguant("dev", &["bon", "sans_schema", "hors_toolsets", "fantome"]),
    )
    .await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("bon", json!({"type": "object"})),
    )
    .await;
    // `sans_schema` : définition présente, aucun schéma de sortie (même fixture que
    // `un_sous_agent_sans_schema_ne_remplit_pas_le_registre_fige`).
    put_agent(
        &db,
        &alice,
        &AgentDefinition::new("sans_schema".to_owned(), AgentKind::Sub, "le prompt".to_owned()),
    )
    .await;
    // `hors_toolsets` : définition présente, restreinte à un toolset que le contexte de la
    // session ne porte pas. `fantome` : aucune définition au catalogue.
    put_agent(&db, &alice, &agent_sous_agent("hors_toolsets", &["G_inconnu"])).await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-0130-sans-schema").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "bon".to_owned(),
        (json!({"type": "object"}), ::lymaille::DEFAULT_CORRECTIONS),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "seul `bon` est déclaré"
    );
    // Ligne Then du Scenario : `delegate::agents()` ne rend que `bon` — le montage du module
    // `delegate` porte les candidats réellement déclarés au registre du pilote (les clés de la
    // map sérialisée dans l'empreinte), pas la liste brute des candidats.
    let nb = lancer_script(&assembled, "G_dl::nb()").await;
    assert!(
        matches!(nb.status(), RunStatus::Ok),
        "`delegate` répond via le toolset : {:?}",
        nb.status()
    );
    assert_eq!(
        nb.text().trim(),
        "1",
        "`agents()` ne rend qu'un seul nom : {}",
        nb.text()
    );
    let nom = lancer_script(&assembled, "G_dl::nom(0)").await;
    assert_eq!(
        nom.text().trim(),
        "bon",
        "`agents()` ne rend que `bon`, pas les candidats écartés : {}",
        nom.text()
    );
    // Un avis par écarté nomme le sous-agent et sa raison — aucun avis fixe sans nom, aucun avis
    // pour le déclaré. Seuls les avis « sub-agent not delegable » sont comptés : la fixture
    // persiste la session et la reprise ajoute ses propres avis de provenance.
    let avis: Vec<&String> = assembled
        .notices()
        .iter()
        .filter(|notice| notice.starts_with(SOUS_AGENT_NON_DELEGABLE))
        .collect();
    assert_eq!(avis.len(), 3, "un avis par écarté, aucun autre : {avis:?}");
    for (nom, raison) in [
        ("sans_schema", "no output schema"),
        ("hors_toolsets", "toolsets not available here"),
        ("fantome", "definition missing"),
    ] {
        assert!(
            avis.iter()
                .any(|notice| notice.contains(nom) && notice.contains(raison)),
            "un avis nommé porte `{nom}` et sa raison `{raison}` : {avis:?}"
        );
    }
}

// ── Amendement 0.11.0 : liste et cibles de délégation réglées par l'hôte ──────────────

/// Source du toolset de test qui déclare `todo` (DEC-32 : le pad n'atteint ce module que par un
/// jeu d'outils qui le déclare). Motif de `toolset_delegation()` sans la dépendance `delegate` :
/// avec une liste vide de l'hôte, `delegate` n'est pas monté et ce toolset serait omis.
/// Amendement 0.15.0 (`../interactive/event.sdd`, Scenario « la todo avance en direct ») :
/// `terminer(id)` passe une tâche à `done` — le second changement que le Scenario déclenche.
#[cfg(feature = "workflow")]
fn toolset_todo() -> Toolset {
    toolset_depends(
        "G_todo",
        "import \"todo\" as t;\nfn todos() { t::list().len() }\nfn ajouter(texte) { t::add(texte) }\nfn terminer(id) { t::set_status(id, \"done\") }",
        &["todo"],
    )
}

/// État du Scenario « la liste de l'hôte remplace celle de la définition » : principal, hôte à
/// liste commutable, dépendances (table des pilotes + hôte) et session.
#[cfg(feature = "workflow")]
struct ScenariListeHote {
    alice: CallerPrincipal,
    hote: Arc<HoteDelegation>,
    deps: AssembleDeps,
    session: SessionId,
}

/// Montage du Scenario « la liste de l'hôte remplace celle de la définition » : catalogue,
/// toolsets `G_ping`, `G_todo` et `G_dl`, contexte `moncontexte`, agents `dev` (déléguant à
/// `a`), `a` et `b` (sous-agents à schéma) ; hôte réglé sur la liste `["b"]`, table des
/// pilotes branchée et session `s-0110-liste` insérée.
#[cfg(feature = "workflow")]
async fn monter_scenari_liste_hote() -> ScenariListeHote {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_todo(), None).await;
    put_active_toolset(&db, &toolset_delegation_noms(), None).await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_ping", "G_todo", "G_dl"],
        &[],
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["a"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("a", json!({"type": "object"})),
    )
    .await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema(
            "b",
            json!({"type": "object", "properties": {"verdict": {"type": "string"}}}),
        ),
    )
    .await;
    let table = table_pilotes().await;
    let hote = HoteDelegation::nouveau();
    hote.set_liste(Some(&["b"]));
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-liste").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    ScenariListeHote {
        alice,
        hote,
        deps,
        session,
    }
}

/// Exécute `script` dans un pad neuf du moteur de la session, dans l'environnement `dev`
/// (redactor par défaut, horloge système) — le même contrat que le `pad`/`env` du Scenario.
#[cfg(feature = "workflow")]
async fn lancer_script(assembled: &AssembledSession, script: &str) -> RunOutcome {
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    pad.run(script, &CancelHandle::new(), &env).await
}

/// Scenario « la liste de l'hôte remplace celle de la définition » (amendement 0.11.0,
/// `./assemble.sdd`, DSD `agent-sessions/delegation#FR-19`) : la définition autorise `a`, l'hôte
/// rend `b` — seul `b` est déclaré ; puis l'hôte rend une liste vide : le module `delegate`
/// n'existe pas, mais le pilote reste (todo monte toujours, observé par le toolset qui le déclare).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_liste_de_lhote_remplace_celle_de_la_definition() {
    let scen = monter_scenari_liste_hote().await;
    let assembled = assemble_session(
        &scen.deps,
        &scen.alice,
        SessionKind::Work,
        "dev",
        &scen.session,
        None,
        None,
    )
    .await
    .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "b".to_owned(),
        (
            json!({"type": "object", "properties": {"verdict": {"type": "string"}}}),
            ::lymaille::DEFAULT_CORRECTIONS,
        ),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "seul `b` est déclaré : la liste de l'hôte remplace celle de la définition (`a` non déclaré)"
    );

    // Ligne And du Scenario 0.11.0 : avec `b`, le module `delegate` porte la liste **effective**
    // de l'hôte — `agents()` ne rend que `b`, `start("b", …)` lance un run et `start("a", …)`
    // est refusé (la définition autorise `a`, la liste de l'hôte est `b`).
    let nb = lancer_script(&assembled, "G_dl::nb()").await;
    assert!(
        matches!(nb.status(), RunStatus::Ok),
        "`delegate` répond via le toolset : {:?}",
        nb.status()
    );
    assert_eq!(
        nb.text().trim(),
        "1",
        "`agents()` ne rend qu'un seul nom : {}",
        nb.text()
    );
    let nom = lancer_script(&assembled, "G_dl::nom(0)").await;
    assert_eq!(
        nom.text().trim(),
        "b",
        "`agents()` ne rend que `b`, pas le `a` de la définition : {}",
        nom.text()
    );
    let lance = lancer_script(&assembled, "G_dl::lancer(\"b\", \"verdict\")").await;
    assert!(
        matches!(lance.status(), RunStatus::Ok),
        "`start(\"b\", …)` lance un run : {:?}",
        lance.status()
    );
    let refuse = lancer_script(&assembled, "G_dl::lancer(\"a\", \"tâche\")").await;
    assert!(
        !matches!(refuse.status(), RunStatus::Ok),
        "`start(\"a\", …)` est refusé — `a` n'est pas dans la liste de l'hôte : {:?}",
        refuse.status()
    );

    // L'hôte rend une liste vide : le module `delegate` n'existe pas (Scenario 0.11.0). Le
    // pilote reste construit (registre figé, case G8) et `todo` monte toujours.
    scen.hote.set_liste(Some(&[]));
    let reassembled = assemble_session(
        &scen.deps,
        &scen.alice,
        SessionKind::Work,
        "dev",
        &scen.session,
        None,
        None,
    )
    .await
    .expect("la session se réassemble avec la liste vide de l'hôte");
    assert!(
        reassembled.delegation.is_some(),
        "le pilote reste construit avec une liste vide de l'hôte"
    );
    let delegate = lancer_script(&reassembled, "delegate::agents()").await;
    assert!(
        matches!(
            delegate.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "avec la liste vide, le module `delegate` n'existe pas : {:?}",
        delegate.status()
    );
    // DEC-32 : `todo` ne s'atteint que par un toolset qui le déclare — le module brut n'est pas
    // enregistré dans le moteur ; le toolset `G_todo` monte la todo et répond.
    let todos = lancer_script(&reassembled, "G_todo::todos()").await;
    assert!(
        matches!(todos.status(), RunStatus::Ok),
        "todo reste monté avec une liste vide, observé par le toolset qui le déclare : {:?}",
        todos.status()
    );
}

/// Amendement 0.11.0 : un nom de la liste de l'hôte illisible pour l'appelant (définition
/// absente) n'est pas déclaré — un avis **nommé** portant sa raison `definition missing` (tâche
/// 0.13.0, cedant l'« avis fixe sans nom » ; écart de spec remonté), l'ensemble déclaré reste vide.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_nom_de_la_liste_de_lhote_illisible_n_est_pas_declare() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &[])).await;
    let table = table_pilotes().await;
    let hote = HoteDelegation::nouveau();
    hote.set_liste(Some(&["fantome"]));
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-illisible").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let vide: BTreeMap<String, (serde_json::Value, u32)> = BTreeMap::new();
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&vide).expect("la sérialisation attendue se construit"),
        "le nom illisible n'est pas déclaré : l'ensemble déclaré reste vide"
    );
    // Tâche 0.13.0 : l'écarté reçoit un avis **nommé** — le sous-agent et sa raison. `fantome` n'a
    // aucune définition → `definition missing`. (L'ancien amendement 0.11.0 disait « l'avis fixe
    // sans nom est inchangé » ; le Scenario 0.13.0 l'a cedé — écart de spec remonté.)
    assert!(
        assembled.notices().contains(&format!(
            "{SOUS_AGENT_NON_DELEGABLE}: fantome (definition missing)"
        )),
        "l'avis nommé porte `fantome` et sa raison `definition missing` : {:?}",
        assembled.notices()
    );
}

/// Amendement 0.11.0 : les cibles de l'hôte sont relues à chaque tour et remises à la portée de
/// tour du pilote (nom → contexte résolu) ; une cible dont le contexte n'est pas rendu est
/// écartée.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_cibles_de_lhote_montent_dans_la_portee_de_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let hote = HoteDelegation::nouveau();
    hote.set_cibles(&[("dev", "H_dev"), ("prod", "H_absent")]);
    hote.poser_contexte("H_dev", Ok(contexte_cible("H_dev", &["G_ping"])));
    // « H_absent » ne résout à aucun contexte : sa cible est écartée de la portée.
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-cibles").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert_eq!(
        pilote.scope.cibles_posees(),
        vec!["dev".to_owned()],
        "la portée de tour porte la cible résolue ; la cible sans contexte est écartée"
    );
}

/// Amendement 0.11.0 : un sous-agent est déclaré s'il est compatible avec le contexte de la
/// session OU avec au moins un contexte de cible — un sous-agent restreint à un toolset que
/// seule la cible liste est déclaré ; sans la cible, il ne l'est pas.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_compatible_avec_une_seule_cible_est_declare() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset("G_cible", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["cible_seule"])).await;
    put_agent(
        &db,
        &alice,
        &agent_sous_agent("cible_seule", &["G_cible"]).with_output_schema(json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let hote = HoteDelegation::nouveau();
    hote.set_cibles(&[("dev", "H_dev")]);
    hote.poser_contexte("H_dev", Ok(contexte_cible("H_dev", &["G_ping", "G_cible"])));
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-or").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "cible_seule".to_owned(),
        (json!({"type": "object"}), ::lymaille::DEFAULT_CORRECTIONS),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "le sous-agent compatible avec la seule cible est déclaré"
    );

    // Sans la cible (le contexte de session ne liste pas `G_cible`) : le même sous-agent n'est
    // pas déclaré — c'est bien la cible qui le rend délégable.
    assert!(table.forget(&session), "l'entrée de la session est retirée");
    hote.set_cibles(&[]);
    let sans_cible = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble sans cible");
    let pilote_sans = sans_cible.delegation.as_ref().expect("le pilote est reconstruit");
    let vide: BTreeMap<String, (serde_json::Value, u32)> = BTreeMap::new();
    assert_eq!(
        pilote_sans.fingerprint,
        serde_json::to_string(&vide).expect("la sérialisation attendue se construit"),
        "sans la cible, le sous-agent restreint à `G_cible` n'est pas déclaré"
    );
}

/// Amendement 0.11.0 : une panne de l'hôte sur la délégation fait échouer le tour — comme pour
/// `context_toolsets` (issue #116) : `Store` à message fixe [`HOST_DELEGATION_FAILED`], jamais
/// un échec ouvert ni un silence. Les trois lectures de l'hôte (liste, cibles, contexte d'une
/// cible) font échouer le tour, y compris sur un pilote déjà construit.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_panne_de_lhote_sur_la_delegation_fait_echouer_le_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));

    // Cas 1 : la liste (`delegation_subagents`) est en panne.
    let hote = HoteDelegation::en_panne(true, false);
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-panne-liste").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let err = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une panne de l'hôte sur la liste fait échouer le tour");
    assert!(
        matches!(&err, LymailleError::Store(message) if message == HOST_DELEGATION_FAILED),
        "l'échec est un `Store` à message fixe : {err:?}"
    );

    // Cas 2 : les cibles (`delegation_targets`) sont en panne.
    let hote = HoteDelegation::en_panne(false, true);
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-panne-cibles").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let err = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une panne de l'hôte sur les cibles fait échouer le tour");
    assert!(
        matches!(&err, LymailleError::Store(message) if message == HOST_DELEGATION_FAILED),
        "l'échec est un `Store` à message fixe : {err:?}"
    );

    // Cas 3 : le contexte d'une cible (`resolve_context`) est en panne.
    let hote = HoteDelegation::nouveau();
    hote.set_cibles(&[("dev", "H_dev")]);
    hote.poser_contexte("H_dev", Err(()));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-panne-contexte").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let err = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une panne de l'hôte sur le contexte d'une cible fait échouer le tour");
    assert!(
        matches!(&err, LymailleError::Store(message) if message == HOST_DELEGATION_FAILED),
        "l'échec est un `Store` à message fixe : {err:?}"
    );

    // Cas 4 : un pilote déjà construit ne dispense pas — l'amendement est inconditionnel.
    let hote = HoteDelegation::nouveau();
    hote.set_liste(Some(&["reviewer"]));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-0110-panne-existant").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le premier assemblage construit le pilote");
    let hote = HoteDelegation::en_panne(true, false);
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let err = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un pilote existant ne dispense pas d'une panne de l'hôte");
    assert!(
        matches!(&err, LymailleError::Store(message) if message == HOST_DELEGATION_FAILED),
        "l'échec est un `Store` à message fixe : {err:?}"
    );
}

// ── Lot 9, run G-b, case G3 (`Must` (c)) : modules `delegate` et `todo` ────────────────

/// Source du toolset de test qui déclare `delegate` et `todo` en dépendances (DEC-32 : le
/// pad n'atteint ces modules que par un jeu d'outils qui les déclare). `lancer` sert au trou
/// B4 (l'annulation racine annule un run lancé par `delegate`).
#[cfg(feature = "workflow")]
fn toolset_delegation() -> Toolset {
    toolset_depends(
        "G_del",
        "import \"delegate\" as d;\nimport \"todo\" as t;\nfn agents() { d::agents().len() }\nfn ajouter(texte) { t::add(texte) }\nfn todos() { t::list().len() }\nfn lancer(texte) { d::start(\"reviewer\", texte) }\nfn lancer_nom(nom, texte) { d::start(nom, texte) }",
        &["delegate", "todo"],
    )
}

/// Source du toolset de test qui déclare `delegate` et expose la liste des sous-agents par leur
/// nom — pas de dépendance `todo` : c'est le toolset du Scenario « la liste de l'hôte remplace
/// celle de la définition » (ligne And), qui atteint `agents()` et `start()` par nom.
#[cfg(feature = "workflow")]
fn toolset_delegation_noms() -> Toolset {
    toolset_depends(
        "G_dl",
        "import \"delegate\" as d;\nfn nb() { d::agents().len() }\nfn nom(i) { d::agents()[i] }\nfn lancer(nom, texte) { d::start(nom, texte) }",
        &["delegate"],
    )
}

/// Scenario « une session Work expose delegate et todo » (lot 9, G3) : sous pilote, un
/// script de la session atteint les deux modules par le toolset qui les déclare ; le module
/// brut n'est jamais présenté au pad (DEC-32).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_session_work_expose_delegate_et_todo() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-g3-expose").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    assert!(
        assembled.delegation.is_some(),
        "le pilote est construit — les modules ne montent que sous pilote"
    );
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted")),
        "le toolset qui déclare `delegate`/`todo` s'assemble : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    // DEC-32 : les modules bruts ne sont jamais présentés au pad — l'appel direct échoue,
    // le module n'est pas enregistré dans le moteur de la session.
    let brut_delegate = pad.run("delegate::agents()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            brut_delegate.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le module brut `delegate` n'est pas présenté au pad (DEC-32) : {:?}",
        brut_delegate.status()
    );
    let brut_todo = pad.run("todo::list()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            brut_todo.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le module brut `todo` n'est pas présenté au pad (DEC-32) : {:?}",
        brut_todo.status()
    );
    // Le jeu d'outils qui déclare les dépendances les atteint : les deux modules répondent
    // (appel direct du module présenté — l'`import` de la session est fermé, DEC-32).
    let ajoute = pad
        .run(
            "G_del::ajouter(\"tache\") + G_del::todos()",
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ajoute.status(), RunStatus::Ok),
        "`todo` répond via le toolset : {:?}",
        ajoute.status()
    );
    assert_eq!(
        ajoute.text().trim(),
        "2",
        "l'ajout rend l'identifiant (1) et le compteur vaut 1 : {}",
        ajoute.text()
    );
    let agents = pad.run("G_del::agents()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(agents.status(), RunStatus::Ok),
        "`delegate` répond via le toolset : {:?}",
        agents.status()
    );
}

/// Tâche G3 : « un sous-agent … n'expose pas delegate » — une session assemblée sur une
/// définition `Sub` n'a jamais de pilote (`Must` (b)), donc aucune capacité `delegate`/`todo` :
/// le toolset qui les déclare est omis avec un avis, et le module brut n'est pas enregistré
/// dans le moteur (DEC-32). L'échec « unknown module » d'un run de sous-agent porté par
/// `../../workflow/subagent_step.rs` est la même absence, du côté du step.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_nexpose_pas_delegate() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_del"], &[]).await;
    put_agent(&db, &alice, &agent_sous_agent("reviewer", &["G_del"])).await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-g3-sous-agent").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "reviewer", &session, None, None)
        .await
        .expect("la session du sous-agent s'assemble, le toolset omis n'est jamais fatal");
    assert!(
        assembled.delegation.is_none(),
        "un sous-agent n'a pas de pilote — aucune capacité `delegate`/`todo`"
    );
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted")),
        "le toolset qui déclare `delegate` est omis avec un avis : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("reviewer", &redactor, &clock);
    let refus = pad.run("delegate::agents()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            refus.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le moteur du sous-agent n'a pas de module brut `delegate` : {:?}",
        refus.status()
    );
}

/// Scenario « un rôle nommé delegate ou todo est refusé » (lot 9, G3) : chaque rôle porte
/// l'un ou l'autre nom, lié à un serveur valide — l'assemblage refuse en `Config` avant tout
/// montage (la garde `taken` reçoit les noms des modules de délégation). Amendement du
/// 2026-12-08 (lot 9, run W, `Must` (c2)) : le rôle nommé `watch` est refusé comme les deux
/// autres — le module `watch` du pilote entre dans `taken`.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_role_nomme_delegate_ou_todo_est_refuse() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_del", &[("delegate", false)]).await;
    put_type(&db, "T_todo", &[("todo", false)]).await;
    put_type(&db, "T_watch", &[("watch", false)]).await;
    inserer_serveur(&db, "srv_g3", "http://espion.invalid/g3", "none", json!(["all"])).await;
    put_active_toolset(&db, &toolset("G_req_del", "1.0.0", Some("T_del")), None).await;
    put_active_toolset(&db, &toolset("G_req_todo", "1.0.0", Some("T_todo")), None).await;
    put_active_toolset(&db, &toolset("G_req_watch", "1.0.0", Some("T_watch")), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "ctx_del",
        &["G_req_del"],
        &[("delegate", "srv_g3")],
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "ctx_todo",
        &["G_req_todo"],
        &[("todo", "srv_g3")],
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "ctx_watch",
        &["G_req_watch"],
        &[("watch", "srv_g3")],
    )
    .await;
    let table = table_pilotes().await;
    let spy = SpyFactory::new();
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    deps.delegation = Some(Arc::clone(&table));

    for (contexte, identifiant, role) in [
        ("ctx_del", "s-g3-role-del", "delegate"),
        ("ctx_todo", "s-g3-role-todo", "todo"),
        ("ctx_watch", "s-w-role-watch", "watch"),
    ] {
        let session = SessionId::new(identifiant).expect("identifiant de session de test");
        inserer_session(&deps, &alice, &session, contexte, SessionKind::Work).await;
        match assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None).await {
            Err(LymailleError::Config(message)) => assert!(
                message.contains("mcp role name collides with a module:") && message.contains(role),
                "le rôle `{role}` est refusé comme nom pris : {message}"
            ),
            Ok(_) => panic!("le rôle `{role}` doit être refusé à l'assemblage"),
            Err(erreur) => panic!("le rôle `{role}` doit être refusé en Config : {erreur:?}"),
        }
    }
    assert_eq!(
        spy.calls(),
        0,
        "la garde précède tout montage : aucun connecteur n'est rendu"
    );
}

// ── Lot 9, run W, case W2 (`Must` (c2)) : module `watch` ─────────────────────────────────

/// Source du toolset de test qui déclare `watch` en dépendance (lot 9, run W, `Must` (c2) ;
/// DEC-32 : le pad n'atteint ce module que par un jeu d'outils qui le déclare). `arm` pose un
/// watcher, `lancer` un watcher qui demande un tour, `minuter` un minuteur.
#[cfg(feature = "workflow")]
fn toolset_watch() -> Toolset {
    toolset_depends(
        "G_watch",
        "import \"watch\" as w;\nfn arm(texte) { w::on(\"w1\", \"workspace\", \"true\", texte) }\nfn lancer(texte) { w::launch_on(\"lw1\", \"workspace\", \"true\", texte) }\nfn minuter(id, secondes) { w::after(id, secondes) }",
        &["watch"],
    )
}

/// Scenario « l'agent arme un watcher qui survit au tour » (lot 9, run W, 2026-12-08,
/// `Must` (c2)) : le script du tour arme un watcher et un minuteur par le toolset qui déclare
/// `watch` ; le store décoré les écrit dans l'état au `save` du tour ; un pilote neuf (après
/// `forget`) les restaure et est armé.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn l_agent_arme_un_watcher_qui_survit_au_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_watch"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call(
                "G_watch::arm(\"deploy fini\"); G_watch::minuter(\"t-w\", 3600)",
            )),
            Ok(final_text("fait")),
        ])),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-w-survit").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    assembled
        .run_turn("arme un watcher et un minuteur")
        .await
        .expect("le tour se joue");

    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    assert_eq!(
        etat.watchers().len(),
        1,
        "l'état relu porte le watcher armé : {:?}",
        etat.watchers()
    );
    assert_eq!(
        etat.timers().len(),
        1,
        "l'état relu porte le minuteur armé : {:?}",
        etat.timers()
    );

    // Pilote neuf : `forget` retire l'ancien, le réassemblage restaure l'état persisté.
    drop(assembled);
    assert!(table.forget(&session), "l'entrée de la session est retirée");
    let neuf = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote = neuf.delegation.expect("un pilote neuf est construit");
    assert!(
        pilote.driver.is_armed(),
        "le pilote neuf restaure le watcher et le minuteur"
    );
}

/// Run W (case W2) : assemble la session `Work` `identifiant` sur la table donnée, appelle
/// `launch_on` par le toolset qui déclare `watch` ; rend le statut de l'appel et si le pilote
/// est armé après l'appel.
#[cfg(feature = "workflow")]
async fn lancer_par_watch(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    table: Arc<DelegationSessions>,
    identifiant: &str,
) -> (RunStatus, bool) {
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table);
    let session = SessionId::new(identifiant.to_owned()).expect("identifiant de session de test");
    inserer_session(&deps, alice, &session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let rendu = Scratchpad::new(assembled.engine())
        .run("G_watch::lancer(\"tour auto\")", &CancelHandle::new(), &env)
        .await;
    let arme = assembled
        .delegation
        .as_ref()
        .expect("le pilote est construit")
        .driver
        .is_armed();
    (rendu.status(), arme)
}

/// Scenario « les tours automatiques suivent le réglage de l'hôte » (lot 9, run W,
/// 2026-12-08, `Must` (c2)) : sur la table par défaut, `launch_on` n'existe pas dans le
/// module — l'appel échoue sans rien armer ; sur la table `with_watch`, il arme le watcher.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_tours_automatiques_suivent_le_reglage_de_l_hote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_watch"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;

    // Table par défaut : tours automatiques refusés — `launch_on` n'existe pas.
    let (refuse, arme_defaut) = lancer_par_watch(&db, &alice, table_pilotes().await, "s-w-defaut").await;
    assert!(
        !matches!(refuse, RunStatus::Ok),
        "sans le réglage, `launch_on` n'existe pas dans le module : {refuse:?}"
    );
    assert!(!arme_defaut, "rien n'est armé sur la table par défaut");

    // Table réglée : `launch_on` arme le watcher de tour.
    let table_reglee = Arc::new(
        DelegationSessions::new(DelegationLimits::default(), table_step().await)
            .expect("la table de test se construit")
            .with_watch(::lymaille::WatchSettings::default().allow_turn_launch(true)),
    );
    let (statut, arme_reglee) = lancer_par_watch(&db, &alice, table_reglee, "s-w-reglee").await;
    assert!(
        matches!(statut, RunStatus::Ok),
        "avec le réglage, `launch_on` arme le watcher : {statut:?}"
    );
    assert!(arme_reglee, "le watcher de tour est armé sur la table réglée");
}

/// Scenario « sans table ou hors session `Work`, pas de module watch » (lot 9, run W,
/// 2026-12-08, `Must` (c2)) : comme `delegate`, le module n'existe ni sans table de
/// délégation ni pour une session `Config` — le toolset qui le déclare est omis à l'avis
/// habituel et le module brut n'est pas enregistré dans le moteur (DEC-32).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn sans_table_ou_hors_session_work_pas_de_module_watch() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_watch"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    let clock = SystemClock::new();
    let redactor = Redactor::default();

    // Sans table : aucun pilote, aucun module — le toolset est omis à son avis.
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-w-sans-table").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let assemble = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage réussit sans table");
    assert!(
        assemble.delegation.is_none(),
        "aucun pilote sans table de délégation"
    );
    assert!(
        assemble
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted") && notice.contains("G_watch")),
        "le toolset qui déclare `watch` est omis à l'avis habituel : {:?}",
        assemble.notices()
    );
    let pad = Scratchpad::new(assemble.engine());
    let env = RunEnv::new("dev", &redactor, &clock);
    let brut = pad.run("watch::list()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            brut.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le module brut `watch` n'est pas enregistré dans le moteur : {:?}",
        brut.status()
    );

    // Session `Config` avec table : même absence.
    let table = table_pilotes().await;
    let mut deps_config = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps_config.delegation = Some(Arc::clone(&table));
    let session_config = SessionId::new("s-w-config").expect("identifiant de session de test");
    inserer_session(&deps_config, &alice, &session_config, "", SessionKind::Config).await;
    let assemble_config = assemble_session(
        &deps_config,
        &alice,
        SessionKind::Config,
        "cfg",
        &session_config,
        None,
        None,
    )
    .await
    .expect("l'assemblage Config réussit");
    assert!(
        assemble_config.delegation.is_none(),
        "une session Config n'a pas de pilote"
    );
    let env_config = RunEnv::new("cfg", &redactor, &clock);
    let brut_config = Scratchpad::new(assemble_config.engine())
        .run("watch::list()", &CancelHandle::new(), &env_config)
        .await;
    assert!(
        matches!(
            brut_config.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "une session Config n'a pas de module `watch` : {:?}",
        brut_config.status()
    );
}

// ── Lot 9, run W2, case W2b (`Must` (c2), amendement du 2026-12-09) : état refusé,
//    révocation, horloge de l'assemblage et tour automatique ─────────────────────────────

/// Scenario « un état refusé ne monte pas watch » (lot 9, run W2, 2026-12-09, `Must` (c2)
/// (i)) : quand la restauration de l'état de délégation a été refusée (`preserve_state`),
/// `watch` n'est **pas** monté — ce que l'agent armerait ne serait jamais écrit — et l'avis
/// fixe « watch unavailable: the saved delegation state was refused » est rendu à chaque
/// assemblage ; `delegate` et `todo` restent montés et l'état persisté est inchangé.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_etat_refuse_ne_monte_pas_watch() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_ping", "G_watch", "G_del"],
        &[],
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        // Lecture seule : ni todo ni délégation ne sont écrites par ce tour.
        Ok(pad_call("G_del::agents(); G_del::todos()")),
        Ok(final_text("fait")),
    ]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-w2-refuse").expect("identifiant de session de test");
    // Un watcher mal formé refuse la restauration : l'entrée sera « état préservé ».
    let watcher_malforme = json!({"id": "w1"});
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        vec![watcher_malforme.clone()],
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un état refusé n'échoue pas l'assemblage");
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice == "watch unavailable: the saved delegation state was refused"),
        "l'avis fixe est rendu à chaque assemblage : {:?}",
        assembled.notices()
    );
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted") && notice.contains("G_watch")),
        "le toolset qui déclare `watch` est omis — le module n'est pas monté : {:?}",
        assembled.notices()
    );

    // L'appel `watch::on` échoue : le module est absent du moteur ; `delegate` et `todo`
    // restent montés.
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let watch_appel = pad.run("G_watch::arm(\"x\")", &CancelHandle::new(), &env).await;
    assert!(
        !matches!(watch_appel.status(), RunStatus::Ok),
        "l'appel `watch::on` échoue : le module n'est pas monté — {:?}",
        watch_appel.status()
    );
    let del_appel = pad
        .run("G_del::agents(); G_del::todos()", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(del_appel.status(), RunStatus::Ok),
        "`delegate` et `todo` restent montés : {:?}",
        del_appel.status()
    );

    // Un tour se joue : l'état persisté est inchangé — le watcher d'origine est préservé.
    let mut assembled = assembled;
    assembled
        .run_turn("relit les modules")
        .await
        .expect("le tour se joue");
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let watchers_relus = etat.watchers();
    assert_eq!(
        watchers_relus.len(),
        1,
        "le watcher d'origine est préservé : {watchers_relus:?}"
    );
    assert_eq!(
        watchers_relus[0], watcher_malforme,
        "le watcher d'origine est préservé à l'identique"
    );
}

/// Correctif du 2026-12-10 (lot 9, run W2, `Must` (c2)) : le nom `watch` entre dans `taken`
/// dès que la délégation est active, **même** quand le module n'est pas monté parce que
/// l'état de délégation persisté a été refusé (`preserve_state`) — un rôle MCP de ce nom est
/// refusé comme tout nom pris, au lieu de prendre la place du module natif.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_role_watch_est_refuse_sur_un_etat_delegation_refuse() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_watch", &[("watch", false)]).await;
    inserer_serveur(
        &db,
        "srv_watch_refuse",
        "http://espion.invalid/watch-refuse",
        "none",
        json!(["all"]),
    )
    .await;
    put_active_toolset(&db, &toolset("G_req_watch", "1.0.0", Some("T_watch")), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "ctx_watch",
        &["G_req_watch"],
        &[("watch", "srv_watch_refuse")],
    )
    .await;
    let spy = SpyFactory::new();
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-w2-role-watch-refuse").expect("identifiant de session de test");
    // Un watcher mal formé refuse la restauration : l'entrée sera « état préservé » et le
    // module `watch` n'est pas monté — le nom reste pris.
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "ctx_watch",
        SessionKind::Work,
        vec![json!({"id": "w1"})],
    )
    .await;

    match assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None).await {
        Err(LymailleError::Config(message)) => assert!(
            message.contains("mcp role name collides with a module:") && message.contains("watch"),
            "le rôle `watch` est refusé comme nom pris : {message}"
        ),
        Ok(_) => panic!("le rôle `watch` doit être refusé à l'assemblage"),
        Err(erreur) => panic!("le rôle `watch` doit être refusé en Config : {erreur:?}"),
    }
    assert_eq!(
        spy.calls(),
        0,
        "la garde précède tout montage : aucun connecteur n'est rendu"
    );
}

/// Scenario « l'interrupteur de l'hôte révoque les tours persistés » (lot 9, run W2,
/// 2026-12-09, `Must` (c2) (ii)) : à la construction d'un pilote, l'assemblage pose le
/// réglage de l'hôte ; un watcher `LaunchTurn` déjà persisté est désarmé par l'avance et
/// aucun tour n'est demandé.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn l_interrupteur_de_l_hote_revoque_les_tours_persistes() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_watch"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    // Table refusant les tours automatiques (réglage explicite).
    let table = Arc::new(
        DelegationSessions::new(DelegationLimits::default(), table_step().await)
            .expect("la table de test se construit")
            .with_watch(::lymaille::WatchSettings::default().allow_turn_launch(false)),
    );
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table);
    let session = SessionId::new("s-w2-revoque").expect("identifiant de session de test");
    // Un watcher `LaunchTurn` persisté, que la restauration accepte.
    let watcher_tour = json!({
        "id": "w-turn",
        "source": "mcp",
        "predicate": "true",
        "action": {"kind": "launch_turn", "text": "relance"},
    });
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        vec![watcher_tour],
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert_eq!(
        ids_des_watchers(pilote),
        vec!["w-turn".to_owned()],
        "le watcher persisté est restauré dans le pilote neuf"
    );

    // L'événement que le watcher accepte, livré au concentrateur de session du pilote.
    let instant = Timestamp::from_millis(1_000_000);
    pilote
        .driver
        .hub()
        .notify("mcp", "x", json!({}), instant)
        .expect("la notification est reçue par le concentrateur");
    let report = pilote.driver.tick(instant, false).expect("l'avance se joue");
    assert!(
        report.auto_turn.is_none(),
        "l'interrupteur de l'hôte refuse les tours : aucun tour n'est demandé"
    );
    assert_eq!(
        report.disarmed,
        vec!["w-turn".to_owned()],
        "le watcher de tour persisté est désarmé"
    );
    assert!(
        ids_des_watchers(pilote).is_empty(),
        "le watcher désarmé est retiré du `WatcherSet`"
    );
}

/// Toolset qui pose une échéance et la relit (lot 9, run W2, `Must` (c2), Scenario «
/// l'échéance posée suit l'horloge de l'assemblage ») : `echeance` rend l'instant dû du
/// minuteur dans sa forme persistée.
#[cfg(feature = "workflow")]
fn toolset_watch_echeance() -> Toolset {
    toolset_depends(
        "G_watch_ech",
        "import \"watch\" as w;\nfn poser(id, secondes) { w::after(id, secondes) }\nfn echeance(id) { let l = w::list(); l.timers[0].schedule.due }",
        &["watch"],
    )
}

/// Scenario « l'échéance posée suit l'horloge de l'assemblage » (lot 9, run W2,
/// 2026-12-09) : le minuteur posé par `watch::after` est dû à l'instant de l'horloge de
/// l'assemblage plus le délai — jamais l'heure du mur.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn l_echeance_posee_suit_l_horloge_de_l_assemblage() {
    // L'horloge de l'assemblage est pilotée par le test : `t0`.
    const T0: u64 = 1_000_000;
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch_echeance(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_watch_ech"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(T0)));
    let mut deps = deps_avec_horloge(db.clone(), Arc::new(ScriptedProvider::new(Vec::new())), &horloge);
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-w2-echeance").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");

    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let rendu = Scratchpad::new(assembled.engine())
        .run(
            "G_watch_ech::poser(\"t\", 120); G_watch_ech::echeance(\"t\")",
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(rendu.status(), RunStatus::Ok),
        "l'échéance est posée et relue : {:?}",
        rendu.status()
    );
    assert_eq!(
        rendu.text().trim(),
        (T0 + 120_000).to_string(),
        "le minuteur est dû à `t0` + 120 s : {}",
        rendu.text()
    );
}

/// Scenario « un tour automatique monte watch » (lot 9, run W2, 2026-12-09) : en origine
/// automatique, le module `watch` est monté avec les **mêmes réglages** que pour un tour
/// humain — `launch_on` existe (réglage de la table) et les bornes de la table s'appliquent.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_tour_automatique_monte_watch() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_watch(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_watch"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    // Table autorisant les tours et bornée à un seul watcher : ce sont les réglages de la
    // table que le module `watch` du tour automatique doit porter.
    let table = Arc::new(
        DelegationSessions::new(DelegationLimits::default(), table_step().await)
            .expect("la table de test se construit")
            .with_watch(
                ::lymaille::WatchSettings::default()
                    .allow_turn_launch(true)
                    .max_watchers(1),
            ),
    );
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table);
    let session = SessionId::new("s-w2-auto").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_auto_session(&deps, &alice, SessionKind::Work, "dev", &session, None)
        .await
        .expect("le tour automatique s'assemble");

    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let pad = Scratchpad::new(assembled.engine());
    let lance = pad
        .run("G_watch::lancer(\"tour auto\")", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(lance.status(), RunStatus::Ok),
        "en tour automatique, `launch_on` existe avec les réglages de la table : {:?}",
        lance.status()
    );
    let second = pad
        .run("G_watch::arm(\"second\")", &CancelHandle::new(), &env)
        .await;
    assert!(
        !matches!(second.status(), RunStatus::Ok),
        "la borne `max_watchers` de la table s'applique au tour automatique : {:?}",
        second.status()
    );
    let arme = assembled
        .delegation
        .as_ref()
        .expect("le pilote est construit")
        .driver
        .is_armed();
    assert!(
        arme,
        "le watcher de tour est armé en tour automatique, comme pour un tour humain"
    );
}

// ── Lot 9, run W3 (`Must` (c2) (iii)) : source `workspace` ──────────────────────────────

/// Textes fixes des watchers `Inject` de la source `workspace` (lot 9, run W3) : jamais le
/// contenu de l'événement, seulement le texte déclaré par le watcher.
#[cfg(feature = "workflow")]
const W3_TODO_TEXTE: &str = "texte fixe W3 todo";
#[cfg(feature = "workflow")]
const W3_MEMOIRE_TEXTE: &str = "texte fixe W3 mémoire";

/// Scenario « un changement de todo alimente la source workspace » (lot 9, run W3,
/// 2026-12-09, `Must` (c2) (iii)) : avec un pilote, le `EventSink` du module `todo` est un
/// doublon qui notifie le concentrateur du pilote — un watcher `Inject` sur la source
/// `workspace` dont le prédicat accepte `todo_changed` voit l'événement, `tick` verse le
/// texte fixe dans la boîte du pilote, et la source `workspace` n'a livré que cet
/// événement (une seule injection).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_changement_de_todo_alimente_la_source_workspace() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    montage_g11(&db, &alice).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-w3-todo").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    let pilote = assembled.delegation.clone().expect("le pilote est construit");
    // Un watcher `Inject` sur la source `workspace`, dont le prédicat accepte `todo_changed`.
    let watcher = Watcher::new(
        "w-todo",
        "workspace",
        "event.name == \"todo_changed\"",
        WatcherAction::Inject(W3_TODO_TEXTE.to_owned()),
    )
    .expect("le prédicat compile");
    pilote.driver.watchers().add(watcher).expect("le watcher s'arme");

    // Le script ajoute une tâche par le module `todo`.
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let ajoute = pad
        .run("G_del::ajouter(\"tâche\")", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(ajoute.status(), RunStatus::Ok),
        "la tâche est ajoutée par le module `todo` : {:?}",
        ajoute.status()
    );

    // L'avance évalue les watchers : le `todo_changed` du module `todo` a atteint le
    // concentrateur du pilote et la notification est dans la boîte.
    let report = pilote
        .driver
        .tick(deps.clock.now(), false)
        .expect("l'avance se joue");
    assert!(
        report.failures.is_empty(),
        "aucun prédicat n'échoue : {:?}",
        report.failures
    );
    let boite = format!("{:?}", pilote.driver.inbox());
    assert!(
        boite.contains(W3_TODO_TEXTE),
        "le texte fixe du watcher est dans la boîte du pilote : {boite}"
    );
    assert_eq!(
        boite.matches(W3_TODO_TEXTE).count(),
        1,
        "la source `workspace` n'a livré que cet événement : {boite}"
    );
}

/// Scenario « un changement de Memory alimente la source workspace » (lot 9, run W3,
/// 2026-12-09, `Must` (c2) (iii)) : avec un pilote, le `EventSink` des modules de Memory est
/// le même doublon — un watcher `Inject` sur la source `workspace` dont le prédicat accepte
/// `memory_changed` voit l'événement, `tick` verse le texte fixe dans la boîte du pilote, et
/// le hub de la session a **aussi** reçu l'événement (le doublon émet d'abord vers lui).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_changement_de_memory_alimente_la_source_workspace() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-w3-memoire").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    // L'abonné est posé avant l'assemblage : tout ce que le hub diffuse pour cette session y
    // arrive.
    let mut abonné = deps.hub.subscribe("alice", &session);
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    let pilote = assembled.delegation.clone().expect("le pilote est construit");
    // Un watcher `Inject` sur la source `workspace`, dont le prédicat accepte `memory_changed`.
    let watcher = Watcher::new(
        "w-memoire",
        "workspace",
        "event.name == \"memory_changed\"",
        WatcherAction::Inject(W3_MEMOIRE_TEXTE.to_owned()),
    )
    .expect("le prédicat compile");
    pilote.driver.watchers().add(watcher).expect("le watcher s'arme");

    // Le script écrit une entrée de Memory de session.
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);
    let ecrite = pad
        .run(
            r#"memory_session::create("n", "titre", "corps-secret"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ecrite.status(), RunStatus::Ok),
        "la session crée sa Memory de session : {:?} {}",
        ecrite.status(),
        ecrite.text()
    );

    // L'avance évalue les watchers : le `memory_changed` du module de Memory a atteint le
    // concentrateur du pilote et la notification est dans la boîte.
    let report = pilote
        .driver
        .tick(deps.clock.now(), false)
        .expect("l'avance se joue");
    assert!(
        report.failures.is_empty(),
        "aucun prédicat n'échoue : {:?}",
        report.failures
    );
    let boite = format!("{:?}", pilote.driver.inbox());
    assert!(
        boite.contains(W3_MEMOIRE_TEXTE),
        "le texte fixe du watcher est dans la boîte du pilote : {boite}"
    );

    // Le hub de la session a aussi reçu l'événement — le doublon émet d'abord vers lui.
    let evenement = attend_evenement(
        &mut abonné,
        |kind| matches!(kind, SessionEventKind::Other { name } if name == "MemoryChanged"),
        "un `MemoryChanged` arrive sur le hub de la session",
    )
    .await;
    assert_eq!(
        evenement.session,
        session.as_str(),
        "`MemoryChanged` porte la session réelle : {}",
        evenement.session
    );
}

// ── Lot 9, run G-b, case G4 (`Must` (d)) : portée de tour, sources et boîte ────────────

/// Fabrique d'inférence du step de la table portée sur la base du test : le provider scripté
/// du test reçoit les requêtes des runs de sous-agent (le trait du step se nomme par son
/// chemin complet — même raison que [`JamaisFabrique`]).
#[cfg(feature = "workflow")]
struct FabriqueScriptee(Arc<ScriptedProvider>);

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::InferenceFactory for FabriqueScriptee {
    fn make(
        &self,
        _address: String,
        _api_key: Option<String>,
    ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
        let provider: Arc<dyn crate::workflow::subagent_step::DynInference> = self.0.clone();
        provider
    }
}

/// Le step de la table des pilotes porté sur la base du test (les runs de sous-agent y
/// lisent leur définition) et le provider scripté du test.
#[cfg(feature = "workflow")]
fn table_step_sur(db: DatabaseConnection, provider: Arc<ScriptedProvider>) -> Arc<SubagentStep> {
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("cle-fixe")),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(FabriqueScriptee(provider)),
    );
    Arc::new(step)
}

/// Le step de la table des pilotes porté sur la base du test **et sur l'hôte** (issue #116,
/// DSD `DEC-36`) : le contexte d'un run de sous-agent y est complété par le même hôte que la
/// session parente.
#[cfg(feature = "workflow")]
fn table_step_sur_avec_hote(
    db: DatabaseConnection,
    provider: Arc<ScriptedProvider>,
    hote: SharedHost,
) -> Arc<SubagentStep> {
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("cle-fixe")),
            registry: Arc::new(ResourceRegistry::new()),
            host: Some(hote),
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(FabriqueScriptee(provider)),
    );
    Arc::new(step)
}

/// La table des pilotes portée sur un step donné (même patron que [`table_pilotes`]).
#[cfg(feature = "workflow")]
fn table_pilotes_avec(step: Arc<SubagentStep>) -> Arc<DelegationSessions> {
    Arc::new(
        DelegationSessions::new(DelegationLimits::default(), step).expect("la table de test se construit"),
    )
}

/// Réponse appelant l'outil `rhai_pad` avec `script` (les runs de sous-agent des Scenario de
/// la portée de tour).
#[cfg(feature = "workflow")]
fn pad_call(script: &str) -> InferenceResponse {
    InferenceResponse::new(
        ::lymaille::Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(
                "call-1",
                ::lymaille::RHAI_PAD_TOOL,
                json!({ "script": script }),
            )],
        ),
        None,
    )
}

/// Scenario « la portée de tour est posée puis effacée » (lot 9, G4) : la portée du pilote
/// porte le contexte résolu et le jeton du tour, posés à l'assemblage ; un run lancé sous
/// elle se mène à son terme (le lanceur lit la portée posée à l'assemblage — mutation
/// « portée neuve » tuée) ; `end_turn` l'efface et un lancement après effacement échoue à
/// sa raison fixe.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_portee_de_tour_est_posée_puis_effacee() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    // Le sous-agent restreint à `G_ping` : son run ne se mène à son terme que si la portée
    // posée à l'assemblage porte le contexte résolu de la session (qui liste `G_ping`).
    put_agent(
        &db,
        &alice,
        &agent_sous_agent("reviewer", &["G_ping"]).with_output_schema(json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "G_ping::ping(); result::submit(#{ verdict: \"ok\" })",
    ))]));
    let table = table_pilotes_avec(table_step_sur(db.clone(), Arc::clone(&provider)));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-g4-portee").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let jeton = Some(Zeroizing::new("JETON-G4-TEST".to_owned()));

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, jeton, None)
        .await
        .expect("la session Work s'assemble avec un jeton");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert!(
        pilote.scope.is_set(),
        "la portée de tour est posée à l'assemblage"
    );
    // Trous de mutation B1 : la portée porte BIEN un clone du jeton du tour — l'accesseur
    // de test ne montre que sa présence, jamais sa valeur.
    assert!(
        pilote.scope.token_pose(),
        "la portée porte un clone du jeton du tour"
    );

    // Le lanceur lit la portée posée à l'assemblage : le run se mène à son terme sous le
    // contexte résolu de la session.
    let registre = pilote.driver.registry();
    let handle = registre
        .start("reviewer", "inspecter", &CancelHandle::new(), None)
        .expect("le run démarre");
    let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run lancé sous la portée posée à l'assemblage se mène à son terme : {outcome:?}"
    );

    // `end_turn` efface la portée ; un lancement après effacement échoue à sa raison fixe.
    assembled.end_turn();
    assert!(
        !pilote.scope.is_set(),
        "end_turn efface la portée de tour du pilote"
    );
    assert!(
        !pilote.scope.token_pose(),
        "la portée effacée ne porte plus de jeton"
    );
    let handle = registre
        .start("reviewer", "inspecter", &CancelHandle::new(), None)
        .expect("le run démarre");
    let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Failed),
        "un lancement après end_turn échoue : {outcome:?}"
    );
    assert_eq!(
        outcome.reason(),
        Some("the host failed to launch the sub-agent"),
        "le registre rapporte l'échec de lancement à sa raison fixe"
    );
}

/// File de notifications d'un connecteur à file propre (lot 9, run G-b) : chaque connecteur
/// rendu draine **sa propre** file.
#[cfg(feature = "workflow")]
type FileNotifications = Arc<Mutex<VecDeque<McpNotification>>>;

/// Fabrique MCP à files de notifications par URL (lot 9, run G-b, case G4) : le test pousse
/// la notification du serveur voulu (« le serveur émet »). Amendement du 2026-12-07 (jeton
/// interactif, Scenario « le jeton interactif n'est jamais retenu après le tour ») : elle
/// note en plus un `Weak` de l'authentification qu'elle reçoit pour chaque connecteur —
/// [`FileFactory::auth_vivante`] prouve qu'aucune référence vivante ne reste à l'auth d'un
/// rôle dont le connecteur doit mourir avec le tour.
#[cfg(feature = "workflow")]
#[derive(Default)]
struct FileFactory {
    files: Arc<Mutex<BTreeMap<String, FileNotifications>>>,
    auths: Arc<Mutex<AuthesFaibles>>,
}

/// Auths surveillées par [`FileFactory`] : un `Weak` par URL de connecteur rendu.
#[cfg(feature = "workflow")]
type AuthesFaibles = Vec<(String, Weak<dyn DynMcpAuth>)>;

#[cfg(feature = "workflow")]
impl FileFactory {
    fn file(&self, url: &str) -> FileNotifications {
        self.files
            .lock()
            .expect("verrou des files")
            .entry(url.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())))
            .clone()
    }

    /// Pousse une notification dans la file du connecteur de `url`.
    fn push(&self, url: &str, notification: McpNotification) {
        self.file(url)
            .lock()
            .expect("verrou de la file")
            .push_back(notification);
    }

    /// L'authentification rendue au connecteur de `url` est-elle encore référencée ?
    /// (accesseur de test du Scenario « le jeton interactif n'est jamais retenu après le tour »)
    fn auth_vivante(&self, url: &str) -> bool {
        self.auths
            .lock()
            .expect("verrou des auths")
            .iter()
            .any(|(notee, weak)| notee == url && weak.upgrade().is_some())
    }
}

#[cfg(feature = "workflow")]
impl McpConnectorFactory for FileFactory {
    fn make(
        &self,
        url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        if let Some(auth) = &auth {
            self.auths
                .lock()
                .expect("verrou des auths")
                .push((url.to_owned(), Arc::downgrade(auth)));
        }
        Arc::new(FileConnector {
            queue: self.file(url),
            auth,
        })
    }
}

/// Connecteur à file propre : sans réseau, rend un outil unique et draine sa file. Il retient
/// l'auth qu'il reçoit — c'est elle que le `Weak` de la fabrique surveille.
#[cfg(feature = "workflow")]
struct FileConnector {
    queue: FileNotifications,
    // Le champ ne sert qu'à « tenir » l'auth vivante tant que le connecteur vit (le `Weak`
    // de la fabrique la surveille) ; il n'est jamais lu — Scenario « le jeton interactif
    // n'est jamais retenu après le tour » (./interactive/assemble.sdd, 2026-12-07).
    #[allow(dead_code)]
    auth: Option<Arc<dyn DynMcpAuth>>,
}

#[cfg(feature = "workflow")]
impl McpLister for FileConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Ok(vec![McpTool::new(
            "ping",
            "le ping",
            json!({"type": "object"}),
        )]))
    }
}

#[cfg(feature = "workflow")]
impl McpConnector for FileConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Ok(json!({"pong": true})))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    fn try_next_notification(&self) -> Option<McpNotification> {
        self.queue.lock().expect("verrou de la file").pop_front()
    }
}

/// Réécrit le contexte `moncontexte` : le toolset `G_src` avec les liaisons de rôle données
/// (Scenario « les sources de la pompe suivent les rôles du tour », trou de mutation B6,
/// run G-b).
#[cfg(feature = "workflow")]
async fn ecrire_contexte_src(db: &DatabaseConnection, roles: &[(&str, &str)]) {
    let mut contexte = ToolsetContext::new("moncontexte".to_owned(), ContextLevel::User)
        .expect("le contexte de réécriture se construit")
        .with_toolset("G_src".to_owned())
        .expect("la liste du contexte accepte le toolset");
    for (role, serveur) in roles {
        contexte = contexte
            .with_role((*role).to_owned(), (*serveur).to_owned())
            .expect("la liaison de réécriture est acceptée");
    }
    LymailleStores::new(db.clone(), "alice".to_owned())
        .contexts()
        .put_context(&contexte)
        .await
        .expect("le contexte est réécrit");
}

/// Scenario « les sources de la pompe suivent les rôles du tour » (lot 9, G4) : le premier
/// tour monte deux rôles, le second n'en monte qu'un ; la notification d'un connecteur du
/// premier tour n'est plus lue après le second, celle du connecteur monté à ce tour l'est.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_sources_de_la_pompe_suivent_les_roles_du_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_src", &[("role_a", false), ("role_b", false)]).await;
    put_active_toolset(&db, &toolset("G_src", "1.0.0", Some("T_src")), None).await;
    inserer_serveur(&db, "srv_a", "http://espion.invalid/a", "none", json!(["all"])).await;
    inserer_serveur(&db, "srv_b", "http://espion.invalid/b", "none", json!(["all"])).await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_src"],
        &[("role_a", "srv_a"), ("role_b", "srv_b")],
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let files = Arc::new(FileFactory::default());
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        files.clone(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-g4-sources").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Tour 1 : les deux rôles sont montés — la pompe compte deux sources.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le premier tour s'assemble");
    let pilote = premier.delegation.as_ref().expect("le pilote est construit");
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 2"),
        "le tour 1 monte deux rôles : {pilote:?}"
    );

    // « Le serveur émet » : une notification en file chez le connecteur de `role_b`.
    files.push(
        "http://espion.invalid/b",
        McpNotification::new("srv_b", "methode-b", json!({})),
    );

    // Le contexte est réécrit : seul `role_a` reste lié (`role_b` devient sans liaison).
    ecrire_contexte_src(&db, &[("role_a", "srv_a")]).await;

    // Tour 2 : seul `role_a` est monté — la pompe compte une source, `role_b` est omis en
    // avis, et la notification du connecteur du premier tour n'est plus lue.
    let second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le second tour s'assemble");
    let pilote = second.delegation.as_ref().expect("le pilote est retrouvé");
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 1"),
        "le tour 2 ne monte qu'un rôle : {pilote:?}"
    );
    assert!(
        second
            .notices()
            .contains(&"role role_b omitted: mcp server unavailable".to_owned()),
        "le rôle sans liaison est omis en avis : {:?}",
        second.notices()
    );
    let livre = pilote.pump.drain(&pilote.driver.hub(), deps.clock.now());
    assert_eq!(
        livre, 0,
        "la notification d'un connecteur du premier tour n'est plus lue"
    );
    assert!(
        pilote
            .driver
            .hub()
            .poll()
            .expect("le concentrateur sonde")
            .is_empty(),
        "aucun événement MCP n'atteint le concentrateur"
    );

    // Contrôle : une notification du connecteur monté à ce tour est lue.
    files.push(
        "http://espion.invalid/a",
        McpNotification::new("srv_a", "methode-a", json!({})),
    );
    let livre = pilote.pump.drain(&pilote.driver.hub(), deps.clock.now());
    assert_eq!(livre, 1, "la notification du connecteur monté à ce tour est lue");
    let events = pilote.driver.hub().poll().expect("le concentrateur sonde");
    assert_eq!(events.len(), 1, "un seul événement MCP atteint le concentrateur");

    // Trous de mutation B6 : `set_sources` ne doit rien ignorer sur une liste vide — un tour
    // sans aucun rôle monté vide la pompe (comptage 0).
    ecrire_contexte_src(&db, &[]).await;
    let troisieme = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le troisième tour s'assemble");
    let pilote = troisieme.delegation.as_ref().expect("le pilote est retrouvé");
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 0"),
        "un tour sans aucun rôle vide la pompe : {pilote:?}"
    );
}

/// Texte fixe versé dans la boîte du pilote par le watcher du Scenario (jamais le contenu
/// de l'événement déclencheur).
#[cfg(feature = "workflow")]
const FIN_DEPLOIEMENT: &str = "le déploiement est fini";

/// Les textes de tous les messages d'une requête, joints (Scenario de la boîte du pilote).
#[cfg(feature = "workflow")]
fn textes_requete(requete: &InferenceRequest) -> String {
    requete
        .messages()
        .iter()
        .map(|message| match message {
            ::lymaille::Message::System { content, .. }
            | ::lymaille::Message::User { content, .. }
            | ::lymaille::Message::Assistant { content, .. }
            | ::lymaille::Message::ToolResult { content, .. } => content.clone(),
            _ => String::new(),
        })
        .collect::<Vec<String>>()
        .join("\n")
}

/// Scenario « la boîte du pilote atteint le tour » (lot 9, G4) : un watcher dont la
/// notification fixe a été versée dans la boîte du pilote — le tour suivant porte ce texte,
/// jamais le contenu de l'événement déclencheur.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_boite_du_pilote_atteint_le_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("tres bien"))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-g4-boite").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");

    // Le watcher observe la source intégrée `workspace` ; l'événement déclencheur porte un
    // contenu qui ne doit jamais atteindre la requête.
    let watcher = Watcher::new(
        "w1",
        "workspace",
        "true",
        WatcherAction::Inject(FIN_DEPLOIEMENT.to_owned()),
    )
    .expect("le watcher de test se construit");
    pilote
        .driver
        .watchers()
        .add(watcher)
        .expect("le watcher est armé");
    let maintenant = deps.clock.now();
    pilote
        .driver
        .hub()
        .notify(
            "workspace",
            "fin",
            json!({"leak": "CONTENU-EVENEMENT-INTERDIT"}),
            maintenant,
        )
        .expect("l'événement parvient au concentrateur");
    pilote
        .driver
        .tick(maintenant, false)
        .expect("l'avance du pilote réussit");

    let sortie = assembled
        .run_turn("bonjour")
        .await
        .expect("le tour se joue sous l'annulation racine");
    assert!(
        sortie.response().contains("tres bien"),
        "le tour rend la réponse scriptée : {:?}",
        sortie.response()
    );
    let requetes = provider.requests();
    assert!(!requetes.is_empty(), "au moins une requête au fournisseur");
    for requete in &requetes {
        let textes = textes_requete(requete);
        assert!(
            textes.contains(FIN_DEPLOIEMENT),
            "la requête porte le texte fixe du watcher : {textes}"
        );
        assert!(
            !textes.contains("CONTENU-EVENEMENT-INTERDIT"),
            "la requête ne porte aucun contenu de l'événement déclencheur : {textes}"
        );
        assert!(
            !requete.system_prompt().contains("CONTENU-EVENEMENT-INTERDIT"),
            "le prompt système ne porte aucun contenu de l'événement déclencheur"
        );
    }
}

// ── Amendement du 2026-12-07 : le jeton interactif ne survit pas au tour ────────────────

/// Le jeton interactif des Scenario « le jeton interactif n'est jamais retenu après le tour »
/// et « un jeton émis par l'hôte garde la source » (./interactive/assemble.sdd).
#[cfg(feature = "workflow")]
const JETON_TEST: &str = "s3cr3t-token";

/// Ligne de `miryad_lymaille_mcp_servers` avec une référence d'authentification (le mode
/// `static` exige une référence — `build_auth`).
#[cfg(feature = "workflow")]
async fn inserer_serveur_avec_ref(
    db: &DatabaseConnection,
    name: &str,
    url: &str,
    auth_mode: &str,
    auth_ref: &str,
    groupes: serde_json::Value,
) {
    let actif = mcp_server::ActiveModel {
        id: NotSet,
        name: Set(name.to_owned()),
        url: Set(url.to_owned()),
        request_timeout_secs: Set(30),
        connect_timeout_secs: Set(5),
        auth_mode: Set(auth_mode.to_owned()),
        auth_ref: Set(Some(auth_ref.to_owned())),
        allowed_groups: Set(groupes),
        created_at: Set(chrono::Utc::now()),
    };
    actif.insert(db).await.expect("ligne mcp_servers de test");
}

/// Hôte fixture du Scenario « un jeton émis par l'hôte garde la source » : `forward_token`
/// rend le jeton posé ; `resolve_mcp` garde son défaut (`Unprovided`, repli sur la table).
#[cfg(feature = "workflow")]
struct HoteJetton {
    rendu: Option<String>,
}

#[cfg(feature = "workflow")]
#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteJetton {
    async fn forward_token(
        &self,
        _request: &crate::lymaille::host::McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<Option<Zeroizing<String>>, crate::lymaille::host::HostError> {
        Ok(self.rendu.clone().map(Zeroizing::new))
    }
}

/// Scenario « le jeton interactif n'est jamais retenu après le tour » (amendement du
/// 2026-12-07, DSD `DEC-6` amendé, `DEC-8` (d)) : un rôle `static` et un rôle `forward`
/// assemblés avec le jeton `s3cr3t-token` — la pompe ne compte que la source du rôle
/// `static`, l'authentification du connecteur `forward` n'est plus référencée après le
/// lâcher de la session assemblée, et le masqueur de la pompe ne masque pas le jeton.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn le_jeton_interactif_n_est_jamais_retenu_apres_le_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_jeton", &[("role_stat", false), ("role_fwd", false)]).await;
    put_active_toolset(&db, &toolset("G_jeton", "1.0.0", Some("T_jeton")), None).await;
    inserer_serveur_avec_ref(
        &db,
        "srv_stat",
        "http://espion.invalid/stat",
        "static",
        "REF_STAT",
        json!(["all"]),
    )
    .await;
    inserer_serveur(
        &db,
        "srv_fwd",
        "http://espion.invalid/fwd",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_jeton"],
        &[("role_stat", "srv_stat"), ("role_fwd", "srv_fwd")],
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let files = Arc::new(FileFactory::default());
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        files.clone(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-jeton-interactif").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        Some(Zeroizing::new(JETON_TEST.to_owned())),
        None,
    )
    .await
    .expect("la session s'assemble avec le jeton interactif");
    let pilote = assembled.delegation.clone().expect("le pilote est construit");
    // Les deux rôles sont montés ; seul le `static` donne une source à la pompe.
    assert!(
        files
            .files
            .lock()
            .expect("verrou des files")
            .contains_key("http://espion.invalid/stat"),
        "le rôle static est monté"
    );
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 1"),
        "seul le rôle static donne une source : {pilote:?}"
    );

    assembled.end_turn();
    drop(assembled);

    // La pompe compte toujours la source du rôle `static` ; l'authentification du
    // connecteur `forward` n'est plus référencée par la table ni par le pilote — celle du
    // `static` vit, tenue par sa source.
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 1"),
        "après le tour la pompe ne compte que la source du rôle static : {pilote:?}"
    );
    assert!(
        !files.auth_vivante("http://espion.invalid/fwd"),
        "l'authentification forward n'est plus référencée après le lâcher de la session"
    );
    assert!(
        files.auth_vivante("http://espion.invalid/stat"),
        "l'authentification du rôle static vit, tenue par sa source"
    );

    // Le masqueur de la pompe ne connaît pas le jeton : une notification du connecteur
    // `static` dont les paramètres portent la chaîne arrive telle quelle au concentrateur.
    files.push(
        "http://espion.invalid/stat",
        McpNotification::new("srv_stat", "methode", json!({"jeton": JETON_TEST})),
    );
    let livre = pilote.pump.drain(&pilote.driver.hub(), deps.clock.now());
    assert_eq!(livre, 1, "la notification du rôle static est lue");
    let events = pilote.driver.hub().poll().expect("le concentrateur sonde");
    let event = events
        .first()
        .expect("un seul événement MCP atteint le concentrateur");
    assert!(
        event.data().to_string().contains(JETON_TEST),
        "le masqueur de la pompe ne masque pas le jeton interactif : {}",
        event.data()
    );
}

/// Scenario « un jeton émis par l'hôte garde la source » (amendement du 2026-12-07, DSD
/// `DEC-6` amendé, `DEC-5` (e)) : un rôle `forward` assemblé sans jeton interactif avec un
/// hôte dont `forward_token` rend un jeton — la pompe compte la source de ce rôle et relaye
/// ses notifications.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_jeton_emis_par_lhote_garde_la_source() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_hote", &[("role_fwd", false)]).await;
    put_active_toolset(&db, &toolset("G_hote", "1.0.0", Some("T_hote")), None).await;
    inserer_serveur(
        &db,
        "srv_fwd2",
        "http://espion.invalid/fwd2",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_hote"],
        &[("role_fwd", "srv_fwd2")],
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let files = Arc::new(FileFactory::default());
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        files.clone(),
    );
    deps.delegation = Some(table_pilotes().await);
    deps.host = Some(Arc::new(HoteJetton {
        rendu: Some("jeton-hote".to_owned()),
    }));
    let session = SessionId::new("s-jeton-hote").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le rôle forward au jeton de l'hôte est monté");
    let pilote = assembled.delegation.clone().expect("le pilote est construit");
    assert!(
        format!("{:?}", pilote.pump).contains("source_count: 1"),
        "le jeton émis par l'hôte garde la source : {pilote:?}"
    );
    assembled.end_turn();
    drop(assembled);

    // Contrôle : la notification du connecteur est relayée — la source vit dans la pompe.
    files.push(
        "http://espion.invalid/fwd2",
        McpNotification::new("srv_fwd2", "methode", json!({})),
    );
    let livre = pilote.pump.drain(&pilote.driver.hub(), deps.clock.now());
    assert_eq!(livre, 1, "la notification du rôle forward est relayée");
}

/// État de session persisté avec la liste de tâches donnée (trou de mutation B3, run G-b) :
/// le module `todo` relit sa liste de l'état persisté — la fixture pose cette liste avant
/// l'assemblage.
#[cfg(feature = "workflow")]
async fn inserer_session_avec_todo(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
    context: &str,
    kind: SessionKind,
    todo: Vec<serde_json::Value>,
) {
    let stores = LymailleStores::new(deps.db.clone(), caller.subject.clone());
    let mut state = SessionState::new(
        session.clone(),
        AgentRef::new("dev", "empreinte"),
        context,
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(kind);
    state.set_todo(todo);
    stores
        .sessions()
        .save(&state)
        .await
        .expect("etat de session sauve");
}

/// Trous de mutation B2 (run G-b) : une session Config n'a pas de pilote, donc aucun module
/// `delegate`/`todo` — un toolset qui les déclare en dépendances est omis avec un avis fixe
/// (« a dependency is not available »), l'assemblage n'est pas fatal et aucun connecteur MCP
/// n'est rendu. La mutation « les modules de délégation sont au registre brut même sans
/// pilote » ferait assembler `G_del` et faire disparaître l'avis.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_delegation_est_omis_pour_une_session_config() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "ctx_del_config", &["G_del"], &[]).await;
    let spy = SpyFactory::new();
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gb-config-omis").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "ctx_del_config", SessionKind::Config).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'omission d'un toolset n'est jamais fatale");
    assert!(
        assembled.delegation.is_none(),
        "une session Config n'a pas de pilote"
    );
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted")
                && notice.contains("a dependency is not available")),
        "le toolset qui déclare `delegate`/`todo` est omis à sa raison fixe : {:?}",
        assembled.notices()
    );
    assert_eq!(spy.calls(), 0, "aucun connecteur MCP n'est rendu pour Config");
}

/// Trous de mutation B3 (run G-b) : la liste `todo` du pilote est relue de l'état persisté —
/// une tâche persistée est là à l'assemblage (`G_del::todos()` vaut 1) et le prochain
/// identifiant suit le plus grand lu (`ajouter` rend 2, pas 1). La mutation « liste neuve à
/// chaque assemblage » rendrait 0 puis 1.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_todo_est_relue_de_l_etat() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gb-todo-reprise").expect("identifiant de session de test");
    inserer_session_avec_todo(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        vec![json!({"id": 1, "text": "tache persistee", "status": "pending"})],
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let relue = pad.run("G_del::todos()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(relue.status(), RunStatus::Ok),
        "le module `todo` répond via le toolset : {:?}",
        relue.status()
    );
    assert_eq!(
        relue.text().trim(),
        "1",
        "la tâche persistée est relue de l'état : {}",
        relue.text()
    );
    let ajoute = pad
        .run("G_del::ajouter(\"nouvelle\")", &CancelHandle::new(), &env)
        .await;
    assert_eq!(
        ajoute.text().trim(),
        "2",
        "le prochain identifiant suit le plus grand lu : {}",
        ajoute.text()
    );
}

/// Trous de mutation B3 (run G-b) : une liste relue illisible vaut une liste neuve **et un
/// avis fixe** (`todo list ignored`), jamais l'échec de la session.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_todo_illisible_est_ignoree_avec_un_avis() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gb-todo-illisible").expect("identifiant de session de test");
    inserer_session_avec_todo(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        vec![json!({"id": "pas-un-id", "text": "tache", "status": "pending"})],
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("une liste illisible n'est jamais fatale");
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("todo list ignored")),
        "l'avis fixe accompagne la liste neuve : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let relue = pad.run("G_del::todos()", &CancelHandle::new(), &env).await;
    assert_eq!(
        relue.text().trim(),
        "0",
        "la liste illisible est ignorée au profit d'une liste neuve : {}",
        relue.text()
    );
}

/// Trous de mutation B4 (run G-b, `Must` (c)) : le module `delegate` monte sous l'annulation
/// racine du tour — annuler la session annule un run déjà lancé. Le run est lancé **après**
/// l'annulation racine : un run sous un enfant déjà annulé se conclut `Cancelled` de façon
/// déterministe (le `settle` du registre lit d'abord `entry.cancel.is_cancelled()`). La
/// mutation « un handle neuf au lieu du clone de l'annulation racine » laisserait le run vivre.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn annuler_le_tour_annule_un_run_delegate() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "G_ping::ping(); result::submit(#{ verdict: \"ok\" })",
    ))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes_avec(table_step_sur(
        db.clone(),
        Arc::clone(&provider),
    )));
    let session = SessionId::new("s-gb-annulation").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);

    // L'annulation racine du tour tombe avant le lancement : le run démarre déjà annulé.
    assembled.cancel().cancel();
    let lance = pad
        .run("G_del::lancer(\"inspecter\")", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(lance.status(), RunStatus::Ok),
        "le lancement sous annulation racine déjà annulée démarre le run : {:?}",
        lance.status()
    );
    let run = ::lymaille::RunId::new(lance.text().trim()).expect("l'identifiant de run est rendu");
    let outcome = pilote
        .driver
        .registry()
        .wait(&run)
        .await
        .expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Cancelled),
        "l'annulation de la session annule le run lancé par `delegate` : {outcome:?}"
    );
}

/// Trou de mutation M11 (validation du run G-b) : le seul texte libre que `delegate` rend au
/// script est la raison d'un échec (`result::fail`) ; le masqueur donné au module est la seule
/// barrière entre la clé ou le jeton du tour et le script de l'agent principal.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_raison_dun_echec_delegue_est_masquee() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(
            &db,
            &toolset_depends(
                "G_raison",
                "import \"delegate\" as d;\nfn raison(texte) { let id = d::start(\"reviewer\", texte); d::wait(id).reason }",
                &["delegate"],
            ),
            None,
        )
        .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_raison"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "result::fail(\"echec avec jeton-de-tour-masque\")",
    ))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes_avec(table_step_sur(
        db.clone(),
        Arc::clone(&provider),
    )));
    let session = SessionId::new("s-gb-raison").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        Some(Zeroizing::new("jeton-de-tour-masque".to_owned())),
        None,
    )
    .await
    .expect("la session Work s'assemble");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let lu = pad
        .run("G_raison::raison(\"x\")", &CancelHandle::new(), &env)
        .await;

    assert!(
        matches!(lu.status(), RunStatus::Ok),
        "la raison est lue : {:?}",
        lu.status()
    );
    assert!(
        lu.text().contains("echec avec"),
        "la raison arrive au script : {}",
        lu.text()
    );
    assert!(
        !lu.text().contains("jeton-de-tour-masque"),
        "le jeton du tour est masqué avant le script : {}",
        lu.text()
    );
}

/// Trous de mutation B5 (run G-b, case G3) : sans pilote, aucun module `delegate`/`todo` ne
/// monte — leurs noms ne rejoignent **pas** la garde de collision. Un rôle MCP nommé
/// `delegate`, lié à un serveur valide, est monté normalement. La mutation « les noms sont
/// réservés inconditionnellement » refuserait l'assemblage en `Config`.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn sans_table_un_role_nomme_delegate_est_monte() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_del_seul", &[("delegate", false)]).await;
    inserer_serveur(
        &db,
        "srv_del_seul",
        "http://espion.invalid/del-seul",
        "none",
        json!(["all"]),
    )
    .await;
    put_active_toolset(&db, &toolset("G_del_seul", "1.0.0", Some("T_del_seul")), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "ctx_del_seul",
        &["G_del_seul"],
        &[("delegate", "srv_del_seul")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    // Pas de table : `deps.delegation` reste `None` — aucun pilote, aucun module.
    let session = SessionId::new("s-gb-role-sans-table").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "ctx_del_seul", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("sans pilote, le rôle nommé `delegate` est monté");
    assert!(
        assembled.delegation.is_none(),
        "sans table, aucun pilote ne monte"
    );
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("collides")),
        "le rôle nommé `delegate` ne heurte aucune garde : {:?}",
        assembled.notices()
    );
    assert_eq!(
        spy.calls(),
        1,
        "le connecteur du rôle est rendu : {:?}",
        spy.log()
    );
}

/// Fabrique MCP espionne : chaque connecteur rendu enregistre `url` et, au premier listing
/// (fait par `mcp_module` à l'assemblage), la présence d'un porteur dans les en-têtes rendus
/// par l'auth du rôle.
struct SpyFactory {
    log: Arc<Mutex<Vec<(String, bool)>>>,
    calls: std::sync::atomic::AtomicUsize,
}

impl SpyFactory {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            log: Arc::new(Mutex::new(Vec::new())),
            calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn log(&self) -> Vec<(String, bool)> {
        self.log.lock().expect("verrou de lespion").clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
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
        let _ = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Arc::new(SpyConnector {
            url: url.to_owned(),
            auth,
            log: Arc::clone(&self.log),
            probed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }
}

/// Connecteur espion : sans réseau, rend un outil unique et sonde l'auth au premier listing.
struct SpyConnector {
    url: String,
    auth: Option<Arc<dyn DynMcpAuth>>,
    log: Arc<Mutex<Vec<(String, bool)>>>,
    probed: Arc<std::sync::atomic::AtomicBool>,
}

impl McpLister for SpyConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        let url = self.url.clone();
        let log = Arc::clone(&self.log);
        let probed = Arc::clone(&self.probed);
        let headers = self.auth.as_ref().map(|auth| auth.headers_dyn());
        async move {
            if !probed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let bearer = match headers {
                    Some(headers) => match headers.await {
                        Ok(headers) => format!("{headers:?}").contains("bearer: true"),
                        Err(_) => false,
                    },
                    None => false,
                };
                log.lock().expect("verrou de lespion").push((url.clone(), bearer));
            }
            Ok(vec![McpTool::new("ping", "le ping", json!({"type": "object"}))])
        }
    }
}

impl McpConnector for SpyConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Ok(json!({"pong": true})))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Fabrique MCP qui note les `call_tool` reçus — fixture du Scenario « inspection des rôles de la
/// cible » (2026-12-24, `assemble.sdd`) : l'inspection **liste**, elle n'appelle aucun tool de
/// serveur ; `SpyFactory` ne compte que les connexions, pas les appels.
#[derive(Default)]
struct RecordingFactory {
    calls: Arc<Mutex<Vec<String>>>,
}

impl RecordingFactory {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Noms des tools appelés, dans l'ordre.
    fn calls(&self) -> Vec<String> {
        self.calls
            .lock()
            .expect("verrou de la fabrique enregistreuse")
            .clone()
    }
}

impl McpConnectorFactory for RecordingFactory {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        Arc::new(RecordingConnector {
            calls: Arc::clone(&self.calls),
        })
    }
}

/// Connecteur enregistreur : sans réseau, rend un outil unique et note chaque `call_tool`.
struct RecordingConnector {
    calls: Arc<Mutex<Vec<String>>>,
}

impl McpLister for RecordingConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Ok(vec![McpTool::new(
            "ping",
            "le ping",
            json!({"type": "object"}),
        )]))
    }
}

impl McpConnector for RecordingConnector {
    fn call_tool(
        &self,
        name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        let name = name.to_owned();
        let calls = Arc::clone(&self.calls);
        async move {
            calls
                .lock()
                .expect("verrou du connecteur enregistreur")
                .push(name);
            Ok(json!({"pong": true}))
        }
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Réponse finale sans appel d'outil.
fn final_text(text: &str) -> InferenceResponse {
    InferenceResponse::new(
        ::lymaille::Message::assistant(text.to_owned(), None, Vec::new()),
        None,
    )
}

// ── Scénarios ───────────────────────────────────────────────────────────

/// Scenario « un module réservé à l'admin est refusé à l'assemblage » : `Forbidden`, la
/// liste réservée étant le séparateur injecté (liste de production vide). DEC-32 : le droit
/// se lit sur les dépendances des toolsets du contexte, plus sur la définition.
#[tokio::test(flavor = "multi_thread")]
async fn un_module_reserve_refuse_assemblage() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_reserve", "fn ping() { 1 }", &["admin_only"]),
        None,
    )
    .await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_reserve"], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-reserve").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let Err(refus) = assemble_with(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        None,
        None,
        &["admin_only"],
        TurnOrigin::Human,
    )
    .await
    else {
        panic!("un module reserve doit refuser lassemblage d'un non-admin");
    };
    assert!(
        matches!(
            &refus.source,
            LymailleError::Forbidden(message) if message.contains("admin_only")
        ),
        "le refus nomme le module reserve : {refus:?}"
    );
    // Amendement du 2026-12-13 (issue #124) : le droit sur les dépendances d'un toolset est
    // l'étape `toolset_failed`, portée par le type d'erreur interne de l'assemblage.
    assert_eq!(
        refus.step,
        AssembleStep::ToolsetFailed,
        "l'échec de droit nomme son étape : {refus:?}"
    );
}

/// Issue #124 (`./assemble.sdd`, amendement du 2026-12-13) : un échec de chargement du store de
/// sessions dans `resolve_scope` n'est **pas** une étape toolset — c'est `internal`. La table des
/// sessions est déposée après la fixture : `SeaSessionStore::load` échoue en
/// `SessionError::Store` (panne de requête), et l'assemblage échoue avec l'étape `internal` —
/// l'étape est taguée au site d'échec, jamais déduite d'un texte.
#[tokio::test(flavor = "multi_thread")]
async fn le_chargement_de_session_en_panne_nomme_internal() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-panne-session").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    // La table des sessions disparaît : le `load` de `resolve_scope` échoue sur le store.
    db.execute_unprepared("DROP TABLE miryad_lymaille_sessions")
        .await
        .expect("la table des sessions est déposée");

    let Err(refus) = assemble_with(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        None,
        None,
        &[],
        TurnOrigin::Human,
    )
    .await
    else {
        panic!("une panne du store de sessions doit faire échouer l'assemblage");
    };
    assert!(
        matches!(refus.source, LymailleError::Store(_)),
        "l'échec est bien une panne du store : {refus:?}"
    );
    assert_eq!(
        refus.step,
        AssembleStep::Internal,
        "un LOAD du store de sessions n'est pas une étape toolset : {refus:?}"
    );
}

/// Scenario « un non-admin n'atteint pas l'environnement du processus par un toolset privé »
/// (amendement du 2026-12-12, issue #118, DSD `lymaille#DEC-35`) : le toolset privé actif qui
/// dépend de `host` et appelle `host::get_env`, dans le contexte privé du non-admin, fait
/// échouer l'assemblage en `Forbidden` nommant `host`, jamais la source ; un administrateur
/// dans la même situation est assemblé.
#[tokio::test(flavor = "multi_thread")]
async fn un_non_admin_natteint_pas_lenvironnement_du_processus_par_un_toolset_prive() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let dependant = toolset_depends("mon_env", "fn ping() { host::get_env(\"HOME\") }", &["host"]);
    put_active_toolset_prive(&db, alice.user_id, &dependant).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["mon_env"], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-env-prive").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un non-admin n'atteint pas l'environnement du processus");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert!(
                message.contains("host"),
                "le refus nomme le module brut : {message}"
            );
            assert!(
                !message.contains("fn ping"),
                "le source du toolset ne traverse jamais : {message}"
            );
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    // Un administrateur dans la même situation est assemblé.
    let root = compte(&db, "root", true).await;
    put_active_toolset_prive(&db, root.user_id, &dependant).await;
    put_agent(&db, &root, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, root.user_id, "moncontexte", &["mon_env"], &[]).await;
    let session_root = SessionId::new("s-env-prive-root").expect("identifiant de session de test");
    inserer_session(&deps, &root, &session_root, "moncontexte", SessionKind::Work).await;
    assemble_session(&deps, &root, SessionKind::Work, "dev", &session_root, None, None)
        .await
        .expect("un administrateur dans la meme situation est assemble");
}

/// Scenario « un toolset du catalogue garde ses dépendances brutes pour tous » (amendement du
/// 2026-12-12, issue #118, DSD `lymaille#DEC-35`) : un toolset `G_…` actif écrit par un
/// administrateur, qui dépend de `host`, dans le contexte d'un non-admin — l'assemblage
/// réussit et le toolset est présenté (la liste brute ne lie que les toolsets privés,
/// DEC-35 (3) : `FR-9` borne les dépendances aux droits du propriétaire). Verrou de
/// non-régression : la liste brute ne doit jamais reachir un toolset du catalogue.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_du_catalogue_garde_ses_dependances_brutes_pour_tous() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let dependant = toolset_depends("G_env", "fn ping() { 1 }", &["host"]);
    put_active_toolset(&db, &dependant, None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_env"], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-catalogue-brut").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un toolset du catalogue garde ses dependances brutes pour un non-admin");
    // L'avis d'omission d'un toolset porte la forme fixe `toolset omitted: <raison>` ; les
    // avis de provenance de la reprise de session (la fixture `inserer_session` sauve une
    // provenance vide : « toolset `G_env` was not available when the session was saved »)
    // nomment les toolsets sans rien ombrer. L'assertion ne porte donc que sur la forme
    // d'omission — le toolset du catalogue n'est omis d'aucun avis.
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted") && notice.contains("G_env")),
        "le toolset du catalogue n'est omis d'aucun avis : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let rendu = pad.run("G_env::ping()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(rendu.status(), RunStatus::Ok),
        "le toolset du catalogue est presente : {:?}",
        rendu.status()
    );
}

/// `Scenario` « l'hôte ajoute un toolset privé à un contexte du catalogue » (issue #116, DSD
/// `DEC-36`) : `G_home` liste `G_base`, l'hôte ajoute `perso` pour `alice` seulement — la session
/// d'`alice` monte `G_base` et `perso`, celle de `bob` seulement `G_base`.
#[tokio::test(flavor = "multi_thread")]
async fn l_hote_ajoute_un_toolset_prive_a_un_contexte_du_catalogue() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    inserer_contexte_catalogue(&db, "G_home", &["G_base"]).await;
    put_active_toolset(&db, &toolset("G_base", "1.0.0", None), None).await;
    put_active_toolset_prive(&db, alice.user_id, &toolset("perso", "1.0.0", None)).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let hote: SharedHost = HoteAjouts::new("G_home", "alice", &["perso"]);
    deps.host = Some(hote);
    let session_alice = SessionId::new("s-116-alice").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session_alice, "G_home", SessionKind::Work).await;
    let session_bob = SessionId::new("s-116-bob").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &session_bob, "G_home", SessionKind::Work).await;

    let alice_assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session_alice,
        None,
        None,
    )
    .await
    .expect("le tour d'alice s'assemble");
    assert!(
        alice_assembled.toolset_versions().contains_key("G_base"),
        "alice monte G_base : {:?}",
        alice_assembled.toolset_versions()
    );
    assert!(
        alice_assembled.toolset_versions().contains_key("perso"),
        "alice monte le toolset ajouté par l'hôte : {:?}",
        alice_assembled.toolset_versions()
    );

    let bob_assembled = assemble_session(&deps, &bob, SessionKind::Work, "dev", &session_bob, None, None)
        .await
        .expect("le tour de bob s'assemble");
    assert!(
        bob_assembled.toolset_versions().contains_key("G_base"),
        "bob monte G_base : {:?}",
        bob_assembled.toolset_versions()
    );
    assert!(
        !bob_assembled.toolset_versions().contains_key("perso"),
        "bob ne monte pas le toolset qui ne lui a pas été ajouté : {:?}",
        bob_assembled.toolset_versions()
    );
}

/// `Scenario` « un nom ajouté introuvable est signalé sans échec » (issue #116, DSD `DEC-36`) :
/// l'hôte ajoute `absent` (aucun toolset de ce nom) — l'assemblage réussit, `G_base` est monté et
/// `absent` figure dans les noms ignorés (avis).
#[tokio::test(flavor = "multi_thread")]
async fn un_nom_ajoute_introuvable_est_signale_sans_echec() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    inserer_contexte_catalogue(&db, "G_home", &["G_base"]).await;
    put_active_toolset(&db, &toolset("G_base", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let hote: SharedHost = HoteAjouts::new("G_home", "alice", &["absent"]);
    deps.host = Some(hote);
    let session = SessionId::new("s-116-absent").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "G_home", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un nom ajouté introuvable ne fait pas échouer l'assemblage");
    assert!(
        assembled.toolset_versions().contains_key("G_base"),
        "G_base est monté : {:?}",
        assembled.toolset_versions()
    );
    assert!(
        assembled.notices().iter().any(|avis| avis.contains("absent")),
        "le nom introuvable figure dans les avis : {:?}",
        assembled.notices()
    );
}

/// `Scenario` « un toolset ajouté reste soumis aux droits » (issue #116, DSD `DEC-36`, `DEC-35`) :
/// un toolset privé d'un non-admin dépendant de `host`, ajouté par l'hôte — il est refusé comme
/// s'il était listé par le contexte (`Forbidden` nommant `host`).
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_ajoute_reste_soumis_aux_droits() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let dependant = toolset_depends("mon_env", "fn ping() { 1 }", &["host"]);
    put_active_toolset_prive(&db, alice.user_id, &dependant).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let hote: SharedHost = HoteAjouts::new("moncontexte", "alice", &["mon_env"]);
    deps.host = Some(hote);
    let session = SessionId::new("s-116-droits").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un toolset ajouté reste soumis aux droits");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert!(
                message.contains("host"),
                "le refus nomme le module brut : {message}"
            );
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

/// Issue #116 (DSD `DEC-36`), volet délégation : une session liée à `G_home` dont l'hôte ajoute
/// `absent` (aucun toolset de ce nom) — la session parente le signale en avis, et le run
/// délégué du sous-agent reçoit le contexte **stocké**, le complète lui-même et conclut avec
/// l'avis du nom introuvable. Le contexte complété du parent (porteur de `absent`) ne doit pas
/// être remis au sous-agent : complété une seconde fois, il verrait `absent` déjà listé et
/// échouerait sur « unknown toolset ».
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_survient_quand_lhote_ajoute_un_nom_introuvable() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_base", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_sans_restriction("reviewer", json!({"type": "object"})),
    )
    .await;
    inserer_contexte_catalogue(&db, "G_home", &["G_base"]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "result::submit(#{ verdict: \"ok\" })",
    ))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let hote: SharedHost = HoteAjouts::new("G_home", "alice", &["absent"]);
    deps.host = Some(Arc::clone(&hote));
    deps.delegation = Some(table_pilotes_avec(table_step_sur_avec_hote(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&hote),
    )));
    let session = SessionId::new("s-116-delegue").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "G_home", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session parente s'assemble — `absent` est un avis");
    assert!(
        assembled.notices().iter().any(|avis| avis.contains("absent")),
        "la session parente signale le nom ajouté introuvable : {:?}",
        assembled.notices()
    );
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let lance = pilote
        .driver
        .registry()
        .start("reviewer", "inspecter", &CancelHandle::new(), None)
        .expect("le run délégué démarre");
    let outcome = pilote
        .driver
        .registry()
        .wait(lance.run())
        .await
        .expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run délégué conclut valide — le step reçoit le contexte stocké et le complète \
         lui-même : {outcome:?}"
    );
    // L'avis du nom introuvable ouvre la tâche du sous-agent.
    assert!(
        provider
            .requests()
            .iter()
            .any(|request| request.messages().iter().any(|message| matches!(
                message,
                ::lymaille::Message::User { content, .. }
                    if content.contains("restricted toolset not listed by the context: absent")
            ))),
        "l'avis du nom introuvable ouvre la tâche du sous-agent : {:?}",
        provider.requests().len()
    );
}

/// Issue #116 (DSD `DEC-36`), session **sans contexte lié** : la délégation ne doit pas rendre
/// un contexte factice au sous-agent — l'hôte n'est pas questionné pour lui ajouter des
/// toolsets (les ajouts ne s'appliquent qu'à une session liée à un contexte stocké). Le
/// sous-agent ne reçoit rien que le parent n'ait : pas de toolset, pas d'appel à l'hôte.
/// L'information « pas de contexte stocké » est portée par la délégation — un contexte
/// utilisateur peut porter légitimement le nom `empty`, le test ne repose jamais sur ce nom.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_run_delegue_sans_contexte_ne_recoit_aucun_ajout_de_lhote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_extra", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "result::submit(#{ verdict: \"ok\" })",
    ))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    // L'hôte ajoute `G_extra` à **tout** contexte pour alice : si le sous-agent était
    // questionné sur un contexte factice, il recevrait `G_extra` que le parent n'a pas.
    let hote = HoteAjoutsTous::new("alice", &["G_extra"]);
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    deps.delegation = Some(table_pilotes_avec(table_step_sur_avec_hote(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&hote) as SharedHost,
    )));
    // Session sans contexte lié.
    let session = SessionId::new("s-116-sans-contexte").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session sans contexte s'assemble");
    assert_eq!(
        hote.appels(),
        0,
        "la session parente ne questionne jamais l'hôte (pas de contexte stocké)"
    );
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let lance = pilote
        .driver
        .registry()
        .start("reviewer", "inspecter", &CancelHandle::new(), None)
        .expect("le run délégué démarre");
    let outcome = pilote
        .driver
        .registry()
        .wait(lance.run())
        .await
        .expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run délégué conclut valide : {outcome:?}"
    );
    assert_eq!(
        hote.appels(),
        0,
        "l'hôte n'est jamais questionné — pas de contexte stocké, donc aucun ajout"
    );
}

/// Issue #116 (DSD `DEC-36`), volet délégation : l'hôte ajoute `G_extra` — un toolset
/// existant — au contexte stocké d'`alice`. Le sous-agent `reviewer` restreint à `G_extra` est
/// déclaré (sa restriction s'applique à la liste complète, ajouts de l'hôte compris) et son run
/// délégué voit ce toolset : son pad l'appelle et se mène à son terme. Un nom ajouté introuvable
/// n'est jamais ajouté au contrôle de compatibilité (il le ferait échouer) — seuls les noms dont
/// le toolset est réellement monté le sont.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_restreint_a_un_toolset_ajoute_par_lhote_est_declare() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_extra", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &agent_sous_agent("reviewer", &["G_extra"]).with_output_schema(json!({"type": "object"})),
    )
    .await;
    // Contexte stocké : liste vide — `G_extra` ne vient que des ajouts de l'hôte.
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        "G_extra::ping(); result::submit(#{ verdict: \"ok\" })",
    ))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let hote: SharedHost = HoteAjouts::new("moncontexte", "alice", &["G_extra"]);
    deps.host = Some(Arc::clone(&hote));
    deps.delegation = Some(table_pilotes_avec(table_step_sur_avec_hote(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&hote),
    )));
    let session = SessionId::new("s-116-restriction").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session parente s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    // `reviewer` est déclaré : sa restriction au toolset ajouté par l'hôte s'applique à la liste
    // complète (registre figé : la preuve passe par l'empreinte de l'ensemble déclaré).
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "reviewer".to_owned(),
        (json!({"type": "object"}), ::lymaille::DEFAULT_CORRECTIONS),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "le sous-agent restreint au toolset ajouté par l'hôte est déclaré"
    );
    assert!(
        !assembled.notices().contains(&SOUS_AGENT_NON_DELEGABLE.to_owned()),
        "aucun avis fixe de sous-agent non délégable : {:?}",
        assembled.notices()
    );
    // Le run délégué voit le toolset : son pad l'appelle et se mène à son terme.
    let registre = pilote.driver.registry();
    let lance = registre
        .start("reviewer", "inspecter", &CancelHandle::new(), None)
        .expect("le run délégué démarre");
    let outcome = registre.wait(lance.run()).await.expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le run voit le toolset ajouté par l'hôte : {outcome:?}"
    );
}

/// Issue #116 (DSD `DEC-36`), volet délégation : l'hôte ajoute `G_extra` (trouvé) et `absent`
/// (introuvable) au contexte stocké d'`alice` — la déclaration de `reviewer` (restreint à
/// `G_extra`) fonctionne quand même : le nom ajouté introuvable n'est pas ajouté au contrôle de
/// compatibilité (il le ferait échouer), il reste un avis de la portée de la session.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_nom_ajoute_introuvable_ne_casse_pas_la_declaration_des_sous_agents() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_extra", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &agent_sous_agent("reviewer", &["G_extra"]).with_output_schema(json!({"type": "object"})),
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let hote: SharedHost = HoteAjouts::new("moncontexte", "alice", &["G_extra", "absent"]);
    deps.host = Some(Arc::clone(&hote));
    deps.delegation = Some(table_pilotes_avec(table_step_sur_avec_hote(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&hote),
    )));
    let session = SessionId::new("s-116-introuvable").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble — `absent` est un avis, jamais un échec");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    let mut attendu = BTreeMap::new();
    attendu.insert(
        "reviewer".to_owned(),
        (json!({"type": "object"}), ::lymaille::DEFAULT_CORRECTIONS),
    );
    assert_eq!(
        pilote.fingerprint,
        serde_json::to_string(&attendu).expect("la sérialisation attendue se construit"),
        "la déclaration n'est pas cassée par un nom ajouté introuvable"
    );
    assert!(
        !assembled.notices().contains(&SOUS_AGENT_NON_DELEGABLE.to_owned()),
        "aucun avis fixe de sous-agent non délégable : {:?}",
        assembled.notices()
    );
    assert!(
        assembled.notices().iter().any(|avis| avis.contains("absent")),
        "le nom ajouté introuvable reste un avis de la portée de la session : {:?}",
        assembled.notices()
    );
}

/// Scenario « un rôle requis vers un serveur interdit fait échouer » :
/// `Forbidden("mcp server unavailable")`.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_requis_vers_un_serveur_interdit_fait_echouer() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("kubectl", true)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "admin_srv",
        "http://espion.invalid/admin",
        "none",
        json!(["admin"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("kubectl", "admin_srv")],
    )
    .await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-requis").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("le role requis vers un serveur interdit echoue");
    match &refus {
        LymailleError::Forbidden(message) => assert_eq!(message, "mcp server unavailable"),
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }
}

/// Scenario « un rôle optionnel refusé est omis avec avis » : succès, `notices` nomme le
/// rôle, aucun client monté pour lui.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_optionnel_refuse_est_omis_avec_avis() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("meteo", false)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "admin_srv",
        "http://espion.invalid/admin",
        "none",
        json!(["admin"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("meteo", "admin_srv")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-optional").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage reussit sans le role optionnel");
    assert!(
        assembled.notices().iter().any(|notice| notice.contains("meteo")),
        "l'avis nomme le role omis : {:?}",
        assembled.notices()
    );
    assert_eq!(spy.calls(), 0, "aucun client MCP n'est monte pour le role omis");
}

/// Scenario « seul l'actif est employé » : `active` v1 + `draft` v2 → v1 montée.
#[tokio::test(flavor = "multi_thread")]
async fn seul_lactif_est_employe() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(
        &db,
        &toolset("G_util", "1.0.0", None),
        Some(&toolset("G_util", "2.0.0", None)),
    )
    .await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_util"], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-actif").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage monte la version active");
    assert_eq!(
        assembled.toolset_versions().get("G_util").map(String::as_str),
        Some("1.0.0"),
        "la version active, jamais le brouillon"
    );
}

/// Scenario « une session Config n'a aucun client MCP » : modules de configuration
/// présents (`sessions::list` exécutable), zéro connecteur monté.
#[tokio::test(flavor = "multi_thread")]
async fn une_session_config_na_aucun_client_mcp() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    inserer_serveur(
        &db,
        "public_srv",
        "http://espion.invalid/public",
        "none",
        json!(["all"]),
    )
    .await;
    // La définition Config n'a pas de toolset : les liaisons du contexte ne montent rien.
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("config"))])),
        spy.clone(),
    );
    let session = SessionId::new("s-config").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;

    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("lassemblage Config reussit");
    assert_eq!(spy.calls(), 0, "aucun client MCP n'est monte pour Config");
    // Le module de configuration est enregistre : `sessions::list()` s'execute.
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("cfg", &redactor, &clock);
    let outcome = pad.run("sessions::list()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(outcome.status(), RunStatus::Ok),
        "le module `sessions` des sessions Config est monte : {:?}",
        outcome.status()
    );
    let _ = assembled.run_turn("bonjour").await;
}

/// Scenario « le jeton forward n'atteint que son serveur » : deux serveurs liés, seul le
/// `forward` reçoit l'en-tête porteur.
#[tokio::test(flavor = "multi_thread")]
async fn le_jeton_forward_natteint_que_son_serveur() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("public_role", true), ("fwd_role", true)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "srv_none",
        "http://espion.invalid/none",
        "none",
        json!(["all"]),
    )
    .await;
    inserer_serveur(
        &db,
        "srv_fwd",
        "http://espion.invalid/fwd",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("public_role", "srv_none"), ("fwd_role", "srv_fwd")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-token").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let _assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        Some(Zeroizing::new("jeton-tour".to_owned())),
        None,
    )
    .await
    .expect("lassemblage monte les deux serveurs autorises");
    let log = spy.log();
    let vu = |url: &str| {
        log.iter()
            .find(|(seen, _)| seen == url)
            .map(|(_, bearer)| *bearer)
    };
    assert_eq!(
        vu("http://espion.invalid/fwd"),
        Some(true),
        "le serveur forward recoit le porteur"
    );
    assert_eq!(
        vu("http://espion.invalid/none"),
        Some(false),
        "le serveur sans auth ne recoit rien"
    );
}

/// Scenario « contexte d'un autre utilisateur » : la ligne de `bob` n'est jamais lue. Alice a
/// son propre contexte `commun` qui liste le toolset mais ne lie pas le rôle requis ; la
/// ligne de même nom de `bob` lie ce rôle à un serveur que la table autorise — si elle était
/// lue, un client serait monté (compteur d'espion) et l'assemblage réussirait.
#[tokio::test(flavor = "multi_thread")]
async fn contexte_dun_autre_utilisateur() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    put_type(&db, "prodtype", &[("meteo", true)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    // Le contexte de `bob`, du même nom, lie le rôle à un serveur que la table autorise :
    // s'il était lu, un client serait monté (compteur d'espion).
    inserer_serveur(
        &db,
        "public_srv",
        "http://espion.invalid/public",
        "none",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        bob.user_id,
        "commun",
        &["G_kube"],
        &[("meteo", "public_srv")],
    )
    .await;
    // Le contexte d'alice, même nom, liste le toolset sans lier le rôle : seul le sien est lu.
    inserer_contexte(&db, alice.user_id, "commun", &["G_kube"], &[]).await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-autre").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "commun", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("le contexte d'autrui ne lie rien pour alice");
    assert!(
        matches!(&refus, LymailleError::Forbidden(message) if message == "mcp server unavailable"),
        "sans liaison lisible, le role requis echoue : {refus:?}"
    );
    assert_eq!(
        spy.calls(),
        0,
        "le serveur lie par le contexte de bob n'est jamais contacte"
    );
}

/// Un rôle requis en `forward` sans jeton de tour est refusé (`build_auth`, phrase fixe).
#[tokio::test(flavor = "multi_thread")]
async fn forward_sans_jeton_refuse_assemblage() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("fwd_role", true)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "srv_fwd",
        "http://espion.invalid/fwd",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("fwd_role", "srv_fwd")],
    )
    .await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-nu").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un forward sans jeton de tour est refuse");
    assert!(
        matches!(&refus, LymailleError::Forbidden(message)
                if message == "forward auth needs an interactive session"),
        "la phrase fixe de `build_auth` : {refus:?}"
    );
}

/// Module d'hôte de fixture : une fonction `show(x)` d'arité 1 qui rend `x`, politique au
/// choix (précédent : la fixture de `../host_module.rs`).
struct Temoignage {
    name: &'static str,
    access: HostAccess,
}

impl HostModule for Temoignage {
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

/// Toolset de fixture qui importe un module d'hôte nommé `module` et le relais par
/// `show(x)` — la dépendance déclarée est ce qui rend le module appelable (DEC-32).
fn toolset_important(name: &str, module: &str) -> Toolset {
    toolset_depends(
        name,
        &format!("import \"{module}\" as m;\nfn show(x) {{ m::show(x) }}"),
        &[module],
    )
}

/// Scenario « un module d'hôte réservé à l'admin accordé à un non-admin est refusé à
/// l'assemblage » (amendement du 2026-11-11, reformulé DEC-32) : `Forbidden` nommant le
/// module pour un non-admin, lu sur la dépendance du toolset du contexte ; pour un admin
/// l'assemblage réussit et le module enregistré est appelable depuis le toolset qui le
/// déclare. L'omission d'un toolset dont la dépendance manque au registre a son test
/// propre : `un_toolset_a_dependance_absente_est_omis_en_avis_pour_un_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn un_module_hote_reserve_refuse_assemblage() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", true).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "dashboard",
            access: HostAccess::AdminOnly,
        }))
        .expect("`dashboard` s'enregistre");
    // `G_dash` dépend de `dashboard` (enregistré, `AdminOnly`) ; `G_fantome` dépend de
    // `fantome`, absent du registre — son omission en avis est assertée par le test dédié
    // `un_toolset_a_dependance_absente_est_omis_en_avis_pour_un_admin`.
    put_active_toolset(&db, &toolset_important("G_dash", "dashboard"), None).await;
    put_active_toolset(&db, &toolset_important("G_fantome", "fantome"), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_dash"], &[]).await;
    inserer_contexte(&db, bob.user_id, "moncontexte", &["G_dash", "G_fantome"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-hote").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une dependance d'AdminOnly refuse l'assemblage d'un non-admin");
    assert!(
        matches!(&refus, LymailleError::Forbidden(message) if message.contains("dashboard")),
        "le refus nomme le module d'hôte : {refus:?}"
    );

    let admin_session = SessionId::new("s-hote-admin").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &admin_session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &bob, SessionKind::Work, "dev", &admin_session, None, None)
        .await
        .expect("l'admin assemble avec le module d'hôte en dependance");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let monte = pad.run("G_dash::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        matches!(monte.status(), RunStatus::Ok),
        "`dashboard`, en dependance du toolset, est appelable depuis lui : {:?}",
        monte.status()
    );
    let brut = pad.run("dashboard::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        !matches!(brut.status(), RunStatus::Ok),
        "le module brut `dashboard` n'est pas presente au-dela du toolset"
    );
}

/// Scenario « un toolset dont une dépendance manque au registre est omis en avis pour un
/// admin » (2026-11-23, DSD `lymaille` `DEC-32`) : volet admin extrait de
/// `un_module_hote_reserve_refuse_assemblage`, mêmes fixtures `G_fantome` — l'assemblage
/// réussit, `notices` nomme `G_fantome`, le toolset n'est pas présenté, les autres toolsets
/// du contexte le sont, aucune erreur.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_a_dependance_absente_est_omis_en_avis_pour_un_admin() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let bob = compte(&db, "bob", true).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "dashboard",
            access: HostAccess::AdminOnly,
        }))
        .expect("`dashboard` s'enregistre");
    // `G_dash` dépend de `dashboard` (enregistré, `AdminOnly`) ; `G_fantome` dépend de
    // `fantome`, absent du registre — omission en avis pour l'admin, jamais une erreur.
    put_active_toolset(&db, &toolset_important("G_dash", "dashboard"), None).await;
    put_active_toolset(&db, &toolset_important("G_fantome", "fantome"), None).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, bob.user_id, "moncontexte", &["G_dash", "G_fantome"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-omission-admin").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &bob, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'admin assemble avec le toolset dont la dependance manque au registre");
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("G_fantome")),
        "le toolset dont la dependance n'est pas dans le registre est omis en avis : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let absent = pad.run("G_fantome::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        !matches!(absent.status(), RunStatus::Ok),
        "`G_fantome`, omis pour dependance indisponible, n'est pas presente"
    );
    let monte = pad.run("G_dash::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        matches!(monte.status(), RunStatus::Ok),
        "les autres toolsets du contexte sont presentes : {:?}",
        monte.status()
    );
}

/// Scenario « la même omission vaut pour un non-admin » (2026-11-23, DSD `lymaille`
/// `DEC-32`) : le même registre et le même toolset `G_fantome` dans le contexte d'un
/// appelant non-admin (`fantome` n'est pas un module réservé) — l'assemblage réussit avec
/// le même avis, jamais `Forbidden` (le refus ne vise que les modules réservés admin).
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_a_dependance_absente_est_omis_en_avis_pour_un_non_admin() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "dashboard",
            access: HostAccess::AdminOnly,
        }))
        .expect("`dashboard` s'enregistre");
    // Le contexte du non-admin liste `G_fantome` seul : lister `G_dash` (dépendance `dashboard`,
    // `AdminOnly`) déclencherait le refus des modules réservés — un autre Scenario.
    put_active_toolset(&db, &toolset_important("G_fantome", "fantome"), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_fantome"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-omission-non-admin").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // L'assemblage réussit : `fantome` n'est pas dans la liste réservée (les noms `AdminOnly`
    // du registre d'hôte, ici `dashboard` ; `G_fantome` est un toolset du catalogue, la liste
    // brute `raw_admin_only_modules()` ne le vise jamais — amendement du 2026-12-12, issue
    // #118), donc jamais `Forbidden` — le refus ne vise que les modules réservés admin.
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage reussit pour un non-admin : fantome n'est pas reserve");
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("G_fantome")),
        "le meme avis nomme le toolset omis : {:?}",
        assembled.notices()
    );
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let absent = pad.run("G_fantome::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        !matches!(absent.status(), RunStatus::Ok),
        "le toolset omis n'est pas presente pour un non-admin davantage"
    );
}

/// Scenario « un rôle optionnel au nom d'un module accordé fait échouer l'assemblage » :
/// verrou de non-régression de la garde de collision (étape 0 de `../mcp_mount.rs`,
/// commit `a01e406`) — `Config` fatale même pour un optionnel, sans avis et sans connecteur.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_optionnel_au_nom_dun_module_accorde_fait_echouer() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("resources", false)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "public_srv",
        "http://espion.invalid/public",
        "none",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("resources", "public_srv")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-collision").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un rôle optionnel nommé `resources` entre en collision avec le module accordé");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "mcp role name collides with a module: resources"),
        "la collision est une `Config` fatale, pas un avis : {refus:?}"
    );
    assert_eq!(
        spy.calls(),
        0,
        "aucun connecteur n'est monté pour le rôle en collision"
    );
}

/// Scenario « un rôle du nom d'un module d'hôte monté est refusé » (amendement du
/// 2026-11-11, étape 4 ter, reformulé DEC-32) : la garde de collision de `../mcp_mount.rs`
/// reçoit en `taken` les noms du registre `Capabilities` déjà rempli — modules des features
/// compilées, `resources`, modules d'hôte enregistrés (l'étape 5 les enregistre tous) ; un
/// rôle MCP nommé `dashboard` est refusé comme un rôle nommé `resources` : `Config` fixe
/// avant tout montage, aucun connecteur monté, et le module d'hôte n'est pas écrasé.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_du_nom_dun_module_hote_monte_est_refuse() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    // `dashboard` est enregistré : c'est un module que l'étape 5 enregistre dans le registre.
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "dashboard",
            access: HostAccess::Authenticated,
        }))
        .expect("`dashboard` s'enregistre");
    put_type(&db, "prodtype", &[("dashboard", false)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "public_srv",
        "http://espion.invalid/public",
        "none",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("dashboard", "public_srv")],
    )
    .await;
    let spy = SpyFactory::new();
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-collision-hote").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un rôle nommé `dashboard` entre en collision avec le module d'hôte monté");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "mcp role name collides with a module: dashboard"),
        "la collision avec un module d'hôte est la même `Config` que pour `resources` : {refus:?}"
    );
    assert_eq!(
        spy.calls(),
        0,
        "aucun connecteur n'est monté pour le rôle en collision, et le module d'hôte n'est pas écrasé"
    );
}

/// Module d'hôte `ui` de la fixture de `une_fonction_dhote_dune_session_publie_dans_son_flux`
/// (DSD `scripts-hote#FR-8`, `DEC-7`) : `navigate(to)` publie `ui.navigate` dans la session du
/// contexte d'appel, et refuse sans session.
struct Ui;

impl HostModule for Ui {
    fn name(&self) -> &'static str {
        "ui"
    }
    fn access(&self) -> HostAccess {
        HostAccess::Authenticated
    }
    fn functions(&self, call: &HostCall) -> Vec<HostFunction> {
        let session = call.session().cloned();
        vec![HostFunction {
            name: "navigate",
            params: 1,
            call: Arc::new(move |args: &mut [rhai::Dynamic]| {
                let Some(session) = &session else {
                    return Err(HostCallError::new("no session"));
                };
                let to = args
                    .first()
                    .and_then(|to| to.clone().into_string().ok())
                    .unwrap_or_default();
                session.emit("ui.navigate", json!({ "to": to }))?;
                Ok(rhai::Dynamic::UNIT)
            }),
        }]
    }
}

/// Appel de `rhai_pad` d'un script (argument `script`, `rhai_pad_definition`).
fn appel_rhai_pad(id: &str, script: &str) -> InferenceResponse {
    InferenceResponse::new(
        ::lymaille::Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(
                id.to_owned(),
                "rhai_pad",
                json!({ "script": script }),
            )],
        ),
        None,
    )
}

/// Réponse du modèle qui appelle l'outil d'inspection `rhai_prod_inspect` avec le script
/// `script` (argument `script`, `rhai_prod_inspect_definition`).
fn appel_rhai_prod_inspect(id: &str, script: &str) -> InferenceResponse {
    InferenceResponse::new(
        ::lymaille::Message::assistant(
            String::new(),
            None,
            vec![ToolCall::new(
                id.to_owned(),
                "rhai_prod_inspect",
                json!({ "script": script }),
            )],
        ),
        None,
    )
}

/// Scenario « une fonction d'hôte d'une session publie dans son flux SSE » (DSD
/// `scripts-hote#FR-8`, `AC-7`, amendement du 2026-12-03 de `assemble.sdd`) : un tour de la
/// première session appelle `ui::navigate` par `rhai_pad` ; seul l'abonné de cette session
/// reçoit le `host` `ui.navigate`, la seconde session d'`alice` ne reçoit rien.
#[tokio::test(flavor = "multi_thread")]
async fn une_fonction_dhote_dune_session_publie_dans_son_flux() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut registry = HostModules::new();
    registry.register(Arc::new(Ui)).expect("`ui` s'enregistre");
    // Un module brut n'est jamais présenté au LLM : l'appel passe par un toolset qui le dépend.
    put_active_toolset(
        &db,
        &toolset_depends(
            "G_ui",
            "import \"ui\" as m;\nfn navigate(to) { m::navigate(to) }",
            &["ui"],
        ),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ui"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("c1", "G_ui::navigate(\"/projets\")")),
        Ok(final_text("fin")),
    ]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.host_modules = Arc::new(registry);
    let premiere = SessionId::new("s-ui-1").expect("identifiant de session de test");
    let seconde = SessionId::new("s-ui-2").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &premiere, "moncontexte", SessionKind::Work).await;
    inserer_session(&deps, &alice, &seconde, "moncontexte", SessionKind::Work).await;
    let mut sur_premiere = deps.hub.subscribe("alice", &premiere);
    let mut sur_seconde = deps.hub.subscribe("alice", &seconde);
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &premiere, None, None)
        .await
        .expect("l'assemblage de la première session réussit");
    let _seconde = assemble_session(&deps, &alice, SessionKind::Work, "dev", &seconde, None, None)
        .await
        .expect("l'assemblage de la seconde session réussit");
    let _tour = assembled
        .run_turn("ouvre les projets")
        .await
        .expect("le tour se joue");

    let evenement = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = sur_premiere
                .recv()
                .await
                .expect("le hub diffuse à la première session");
            if matches!(&event.kind, SessionEventKind::Host { .. }) {
                return event;
            }
        }
    })
    .await
    .expect("un `host` arrive sur le flux de la première session");
    assert!(
        matches!(&evenement.kind,
                SessionEventKind::Host { kind, payload }
                    if kind == "ui.navigate" && *payload == json!({ "to": "/projets" })),
        "le `host` porte ui.navigate avec le payload du module : {:?}",
        evenement.kind
    );
    let fuite = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            let event = sur_seconde
                .recv()
                .await
                .expect("le hub diffuse à la seconde session");
            if matches!(&event.kind, SessionEventKind::Host { .. }) {
                return event;
            }
        }
    })
    .await;
    assert!(fuite.is_err(), "la seconde session ne reçoit aucun `host`");
}

/// Scenario « la mémoire utilisateur passe d'une session Config à une session de travail »
/// (amendement du 2026-12-01, point (c)) : la session `Config` d'`alice` crée la Memory
/// utilisateur `m` ; sa session de travail la lit, sans pouvoir y écrire ; `bob` ne la voit pas.
#[tokio::test(flavor = "multi_thread")]
async fn la_memoire_utilisateur_passe_dune_session_config_a_une_session_de_travail() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);

    let config = SessionId::new("s-memoire-config").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &config, "", SessionKind::Config).await;
    let assembled_config = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &config, None, None)
        .await
        .expect("lassemblage Config reussit");
    let pad_config = Scratchpad::new(assembled_config.engine());
    let ecrite = pad_config
        .run(
            r#"memory_user::create("m", "titre", "corps-m"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ecrite.status(), RunStatus::Ok),
        "la configuration crée la Memory utilisateur `m` : {:?} {}",
        ecrite.status(),
        ecrite.text()
    );

    let travail = SessionId::new("s-memoire-travail").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &travail, "", SessionKind::Work).await;
    let assembled_work = assemble_session(&deps, &alice, SessionKind::Work, "dev", &travail, None, None)
        .await
        .expect("lassemblage de travail reussit");
    let pad_work = Scratchpad::new(assembled_work.engine());
    let lue = pad_work
        .run(r#"memory_user::read("m").body"#, &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(lue.status(), RunStatus::Ok) && lue.text().contains("corps-m"),
        "la session de travail lit la Memory utilisateur : {:?} {}",
        lue.status(),
        lue.text()
    );
    let refus = pad_work
        .run(
            r#"memory_user::create("ecriture", "titre", "corps"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(
            refus.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "la session de travail n'écrit pas au niveau utilisateur : {:?}",
        refus.status()
    );

    let bob_session = SessionId::new("s-memoire-bob").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &bob_session, "", SessionKind::Work).await;
    let assembled_bob = assemble_session(&deps, &bob, SessionKind::Work, "dev", &bob_session, None, None)
        .await
        .expect("lassemblage de bob reussit");
    let pad_bob = Scratchpad::new(assembled_bob.engine());
    let vue = pad_bob
        .run(r"memory_user::list().len()", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(vue.status(), RunStatus::Ok) && vue.text().trim() == "0",
        "bob ne voit pas la Memory utilisateur d'alice : {:?} {}",
        vue.status(),
        vue.text()
    );
}

/// Scenario « la mémoire de session reste dans sa session » (amendement du 2026-12-01,
/// point (c)) : la session crée sa Memory de session et la relit au tour suivant ; une autre
/// session du même utilisateur liste sa mémoire de session : vide.
#[tokio::test(flavor = "multi_thread")]
async fn la_memoire_de_session_reste_dans_sa_session() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);

    let premiere = SessionId::new("s-session-un").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &premiere, "", SessionKind::Work).await;
    let assembled_un = assemble_session(&deps, &alice, SessionKind::Work, "dev", &premiere, None, None)
        .await
        .expect("lassemblage de la premiere session reussit");
    let pad_un = Scratchpad::new(assembled_un.engine());
    let creee = pad_un
        .run(
            r#"memory_session::create("n", "titre", "corps-n"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(creee.status(), RunStatus::Ok),
        "la session crée sa Memory de session : {:?} {}",
        creee.status(),
        creee.text()
    );
    let relue = pad_un
        .run(r#"memory_session::read("n").body"#, &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(relue.status(), RunStatus::Ok) && relue.text().contains("corps-n"),
        "la session relit sa Memory de session au tour suivant : {:?} {}",
        relue.status(),
        relue.text()
    );

    let deuxieme = SessionId::new("s-session-deux").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &deuxieme, "", SessionKind::Work).await;
    let assembled_deux = assemble_session(&deps, &alice, SessionKind::Work, "dev", &deuxieme, None, None)
        .await
        .expect("lassemblage de la seconde session reussit");
    let pad_deux = Scratchpad::new(assembled_deux.engine());
    let liste = pad_deux
        .run(r"memory_session::list().len()", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(liste.status(), RunStatus::Ok) && liste.text().trim() == "0",
        "une autre session liste sa mémoire de session vide : {:?} {}",
        liste.status(),
        liste.text()
    );
}

/// Scenario S7 (`assemble.sdd`, amendement du 2026-12-03, lot 7) : une session montée avec un service
/// d'embedding retrouve, par la recherche de sa mémoire de session, la Memory qu'elle vient d'écrire.
#[cfg(feature = "embedding")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
async fn la_memoire_de_session_se_cherche_par_le_sens_avec_un_service() {
    use sea_orm_migration::MigratorTrait as _;
    let db = crate::embedding::test_support::pg_db().await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("les tables de la crate se posent sur le banc");
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;

    let texte_memoire = ::lymaille::memory_embedding_text(
        &::lymaille::Memory::new("memoire-s7", "titre", "corps-s7").expect("la Memory de fixture est valide"),
    );
    let fournisseur = Arc::new(
        crate::embedding::test_support::ScriptedProvider::nouveau("assemble-s7", 3)
            .avec_vecteur("sujet", vec![1.0, 0.0, 0.0])
            .avec_vecteur(&texte_memoire, vec![1.0, 0.0, 0.0]),
    );
    let service = crate::lymaille::store::vector::register_lymaille_memories(
        crate::embedding::config::EmbeddingService::new(db.clone())
            .expect("le service d'embedding se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte"),
    )
    .expect("la cible des Memory s'enregistre");
    let deps = AssembleDeps {
        embedding: Some(service),
        ..deps_with(
            db.clone(),
            Arc::new(ScriptedProvider::new(Vec::new())),
            SpyFactory::new(),
        )
    };
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("s7", &redactor, &clock);

    let session = SessionId::new("s-s7").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de la session réussit");
    let pad = Scratchpad::new(assembled.engine());
    let ecrite = pad
        .run(
            r#"memory_session::create("memoire-s7", "titre", "corps-s7"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ecrite.status(), RunStatus::Ok),
        "la session écrit sa Memory de session : {:?} {}",
        ecrite.status(),
        ecrite.text()
    );
    let trouvee = pad
        .run(
            r#"memory_session::search("sujet", 3).to_string()"#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(trouvee.status(), RunStatus::Ok) && trouvee.text().contains("memoire-s7"),
        "la session retrouve par le sens la Memory qu'elle a écrite : {:?} {}",
        trouvee.status(),
        trouvee.text()
    );
}

/// Scenario « un rôle au nom d'un module de mémoire est refusé » (amendement du 2026-12-01,
/// point (a)) : `taken` porte `MEMORY_MODULE_NAMES`, un rôle `memory_user` lié à un serveur
/// valide échoue comme un nom déjà pris, avant tout montage de connecteur.
#[tokio::test(flavor = "multi_thread")]
async fn un_role_au_nom_dun_module_de_memoire_est_refuse() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "prodtype", &[("memory_user", true)]).await;
    put_active_toolset(&db, &toolset("G_kube", "1.0.0", Some("prodtype")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "public_srv",
        "http://espion.invalid/public",
        "none",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_kube"],
        &[("memory_user", "public_srv")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-collision-memoire").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un rôle nommé `memory_user` entre en collision avec le module de mémoire");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "mcp role name collides with a module: memory_user"),
        "la collision avec un module de mémoire est refusée comme un nom pris : {refus:?}"
    );
    assert_eq!(
        spy.calls(),
        0,
        "aucun connecteur n'est monté pour le rôle en collision"
    );
}

/// Volet négatif des `Scenario` #146 : une session `Work` assemblée avec ces dépendances ne
/// monte pas le niveau partagé — un script qui appelle `memory_shared` échoue, le module
/// n'existe pas.
async fn le_niveau_partage_n_est_pas_monte(
    deps: &AssembleDeps,
    alice: &CallerPrincipal,
    session_id: &str,
    env: &RunEnv<'_>,
) {
    let session = SessionId::new(session_id).expect("identifiant de session de test");
    inserer_session(deps, alice, &session, "", SessionKind::Work).await;
    let assembled = assemble_session(deps, alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage de travail reussit");
    let pad = Scratchpad::new(assembled.engine());
    let refus = pad
        .run(
            r#"memory_shared::create("note", "titre", "corps"); "ok""#,
            &CancelHandle::new(),
            env,
        )
        .await;
    assert!(
        !matches!(refus.status(), RunStatus::Ok),
        "sans référence résolue, `memory_shared` n'est pas monté : {:?} {}",
        refus.status(),
        refus.text()
    );
}

/// Scenario « la référence de l'hôte monte `memory_shared` dans une session de travail » (#146) :
/// un hôte qui rend `Some("projet-1")` monte le module dans une session `Work` — l'hôte reçoit
/// le nom du contexte lié (vide sans contexte) ; avec un hôte absent, une réponse `None` ou
/// `Some("")`, le niveau n'est pas monté.
#[tokio::test(flavor = "multi_thread")]
async fn la_reference_de_lhote_monte_memory_shared_dans_une_session_de_travail() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);

    // L'hôte rend une référence : la session de travail monte `memory_shared` et écrit dans la
    // portée partagée.
    let hote = HoteReference::new(Ok(Some("projet-1".to_owned())));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-partagee").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage de travail reussit");
    let pad = Scratchpad::new(assembled.engine());
    let ecrite = pad
        .run(
            r#"memory_shared::create("note", "titre", "corps-partage"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ecrite.status(), RunStatus::Ok),
        "la session de travail monte `memory_shared` : {:?} {}",
        ecrite.status(),
        ecrite.text()
    );
    let relue = pad
        .run(r#"memory_shared::read("note").body"#, &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(relue.status(), RunStatus::Ok) && relue.text().contains("corps-partage"),
        "la session relit la Memory partagée : {:?} {}",
        relue.status(),
        relue.text()
    );
    assert_eq!(
        hote.contextes(),
        vec![String::new()],
        "l'hôte reçoit le nom du contexte lié — vide sans contexte"
    );

    // Une réponse `None` : le niveau partagé n'est pas monté, l'hôte est quand même consulté.
    let hote_none = HoteReference::new(Ok(None));
    deps.host = Some(Arc::clone(&hote_none) as SharedHost);
    le_niveau_partage_n_est_pas_monte(&deps, &alice, "s-partagee-none", &env).await;
    assert_eq!(
        hote_none.contextes(),
        vec![String::new()],
        "l'hôte est consulté même pour une réponse `None`"
    );

    // `Some("")` : une référence blanche vaut niveau non monté.
    let hote_vide = HoteReference::new(Ok(Some(String::new())));
    deps.host = Some(Arc::clone(&hote_vide) as SharedHost);
    le_niveau_partage_n_est_pas_monte(&deps, &alice, "s-partagee-vide", &env).await;

    // Hôte absent : rien n'est consulté, le niveau n'est pas monté.
    deps.host = None;
    le_niveau_partage_n_est_pas_monte(&deps, &alice, "s-partagee-sans-hote", &env).await;
}

/// Scenario « une panne de l'hôte n'empêche pas l'ouverture » (#146) :
/// `shared_memory_reference` rend `Err(HostError)` — l'hôte est consulté, sa panne est
/// tolérée : l'assemblage réussit et le niveau partagé n'est pas monté.
#[tokio::test(flavor = "multi_thread")]
async fn une_panne_de_lhote_n_empeche_pas_l_ouverture() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);
    let hote = HoteReference::new(Err(crate::lymaille::host::HostError));
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    le_niveau_partage_n_est_pas_monte(&deps, &alice, "s-partagee-panne", &env).await;
    assert_eq!(
        hote.contextes(),
        vec![String::new()],
        "l'hôte est consulté malgré la panne"
    );
}

/// Scenario « une écriture de Memory émet `MemoryChanged` sur le hub de la session »
/// (amendement du 2026-12-01, point (c)) : le sink des modules de Memory est le hub de la
/// session. Le hub ne diffuse que le nom de la variante amont (`Other`), jamais le corps.
#[tokio::test(flavor = "multi_thread")]
async fn une_ecriture_de_memoire_emet_memory_changed_sur_le_hub_de_la_session() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-evenement-memoire").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let mut abonnement = deps.hub.subscribe("alice", &session);
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage de travail reussit");
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);
    let pad = Scratchpad::new(assembled.engine());
    let ecrite = pad
        .run(
            r#"memory_session::create("n", "titre", "corps-secret"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(ecrite.status(), RunStatus::Ok),
        "la session crée sa Memory de session : {:?} {}",
        ecrite.status(),
        ecrite.text()
    );

    let evenement = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = abonnement.recv().await.expect("le hub diffuse à la session");
            if matches!(&event.kind, SessionEventKind::Other { name } if name == "MemoryChanged") {
                return event;
            }
        }
    })
    .await
    .expect("un `MemoryChanged` arrive sur le hub de la session");
    let trace = serde_json::to_string(&evenement).expect("l'événement se sérialise");
    assert!(
        !trace.contains("corps-secret"),
        "l'événement ne porte jamais le corps : {trace}"
    );
}

/// Scenario « une session reprise relit sa Memory de session » : un tour persiste la session,
/// puis `assemble_session` la réassemble sur le même `SessionId` (comme `manager.rs` à chaque
/// tour) ; le nouveau moteur relit `n`, créée avant la sauvegarde.
#[tokio::test(flavor = "multi_thread")]
async fn une_session_reprise_relit_sa_memoire_de_session() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("ok"))])),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-reprise-memoire").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("memoire", &redactor, &clock);

    let mut premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage de travail reussit");
    let pad = Scratchpad::new(premier.engine());
    let creee = pad
        .run(
            r#"memory_session::create("n", "titre", "corps-n"); "ok""#,
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(creee.status(), RunStatus::Ok),
        "la session crée sa Memory de session : {:?} {}",
        creee.status(),
        creee.text()
    );
    // Le tour persiste la session (état et segment) ; le moteur est ensuite abandonné.
    let _tour = premier
        .run_turn("bonjour")
        .await
        .expect("le tour persiste la session");
    drop(premier);

    let reprise = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le réassemblage sur le même SessionId reussit");
    let pad_reprise = Scratchpad::new(reprise.engine());
    let relue = pad_reprise
        .run(r#"memory_session::read("n").body"#, &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(relue.status(), RunStatus::Ok) && relue.text().contains("corps-n"),
        "la session reprise relit sa Memory de session : {:?} {}",
        relue.status(),
        relue.text()
    );
}

/// Scenario « l'outil skill est annoncé et lit un skill » (amendement du 2026-12-01, points (b)
/// et (d)) : la requête annonce `rhai_pad` puis `skill` ; le modèle reçoit la liste des skills
/// (avec `deploy`) puis le corps rendu de `deploy`.
#[tokio::test(flavor = "multi_thread")]
async fn l_outil_skill_est_annonce_et_lit_un_skill() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_outils", skill_de_test("deploy", "corps-deploy")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_outils"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({}))),
        Ok(appel_skill("c2", json!({"name": "deploy"}))),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-skill").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        noms_d_outils(&requetes[0]),
        ["rhai_pad", "skill"],
        "la requête annonce rhai_pad puis skill"
    );
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert_eq!(resultats.len(), 2, "deux résultats d'outil : {resultats:?}");
    assert!(
        resultats[0].contains("deploy"),
        "la liste des skills porte deploy : {}",
        resultats[0]
    );
    assert!(
        resultats[1].contains("corps-deploy"),
        "le corps rendu de deploy est donné : {}",
        resultats[1]
    );
}

/// Scenario « un skill réservé est écarté avec un avis » (amendement du 2026-12-01, point (b)) :
/// le toolset fautif, inséré désérialisé en base, tombe à l'assemblage avec l'avis « toolset
/// omitted » et la raison `a skill name is reserved` ; le second toolset est présenté ; `skill`
/// lit `rhai-pad` dans le skill intégré, jamais dans le corps fautif.
#[tokio::test(flavor = "multi_thread")]
async fn un_skill_reserve_est_ecarte_avec_un_avis() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill_brut("G_fautif", &skill_de_test("rhai-pad", "corps-faux")),
        None,
    )
    .await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_sain", skill_de_test("sain", "corps-sain")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_fautif", "G_sain"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({"name": "rhai-pad"}))),
        Ok(appel_skill("c2", json!({"name": "sain"}))),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-skill-reserve").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let avis = assembled.notices().to_vec();
    assert!(
        avis.iter()
            .any(|avis| avis.contains("toolset omitted") && avis.contains("a skill name is reserved")),
        "l'avis nomme le toolset écarté pour un skill réservé : {avis:?}"
    );
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");

    let integre = builtin_rhai_pad_skill(&ScratchpadLimits::new()).expect("le skill intégré se construit");
    let premiere_ligne = integre
        .body()
        .lines()
        .find(|ligne| !ligne.trim().is_empty())
        .expect("le skill intégré a un corps");
    let requetes = provider.requests();
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert_eq!(resultats.len(), 2, "deux résultats d'outil : {resultats:?}");
    assert!(
        resultats[0].contains(premiere_ligne) && !resultats[0].contains("corps-faux"),
        "rhai-pad rend le skill intégré, jamais le corps fautif : {}",
        resultats[0]
    );
    assert!(
        resultats[1].contains("corps-sain"),
        "le second toolset est présenté : {}",
        resultats[1]
    );
}

/// Scenario « `session_context()` rend le contexte masqué » (amendement du 2026-12-01, point (c)) :
/// `params.cluster` a sa valeur ; la clé du provider, posée en paramètre, n'apparaît pas.
#[tokio::test(flavor = "multi_thread")]
async fn session_context_rend_le_contexte_masque() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let contexte = ToolsetContext::new("moncontexte".to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit")
        .with_parameter("cluster".to_owned(), json!("prod-1"))
        .expect("le paramètre de fixture est accepté")
        .with_parameter("cle".to_owned(), json!("cle-fixe"))
        .expect("le paramètre de fixture est accepté");
    inserer_contexte_de(&db, alice.user_id, contexte).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-session-context").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("contexte", &redactor, &clock);
    let pad = Scratchpad::new(assembled.engine());

    let cluster = pad
        .run("session_context().params.cluster", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(cluster.status(), RunStatus::Ok) && cluster.text().contains("prod-1"),
        "params.cluster a sa valeur : {:?} {}",
        cluster.status(),
        cluster.text()
    );
    let tout = pad
        .run("session_context().to_string()", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(tout.status(), RunStatus::Ok)
            && tout.text().contains("prod-1")
            && !tout.text().contains("cle-fixe"),
        "la clé du provider n'apparaît pas dans le contexte : {:?} {}",
        tout.status(),
        tout.text()
    );
}

/// Scenario « une session reprise répond à skill » (`lymaille` 0.5.0, `sebt3/lymaille#23`, et
/// amendement du 2026-12-01) : une session persistée dont le segment n'annonce que `rhai_pad`
/// est rouverte ; la requête annonce `rhai_pad` puis `skill`, un segment `Restore` s'ajoute, et
/// `skill` répond la liste des skills ; un second tour n'ajoute aucun segment.
#[tokio::test(flavor = "multi_thread")]
async fn une_session_reprise_repond_a_skill() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_outils", skill_de_test("deploy", "corps-deploy")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_outils"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("premier")),
        Ok(appel_skill("c1", json!({}))),
        Ok(final_text("fin")),
        Ok(final_text("second")),
    ]));
    let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_796_119_200_000)));
    let deps = deps_avec_horloge(db.clone(), Arc::clone(&provider), &horloge);
    let session = SessionId::new("s-reprise-skill").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    persister_session_avant_amendement(&deps, &alice, &session).await;
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start],
        "la session d'avant l'amendement n'a qu'un segment"
    );

    let mut reprise = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la reprise réussit");
    let _tour = reprise
        .run_turn("encore")
        .await
        .expect("le tour de reprise se joue");
    let requetes = provider.requests();
    assert_eq!(
        noms_d_outils(&requetes[1]),
        ["rhai_pad", "skill"],
        "la reprise annonce rhai_pad puis skill"
    );
    let resultats = resultats_d_outil(&requetes[2]);
    assert!(
        resultats.iter().any(|resultat| resultat.contains("deploy"))
            && !resultats.iter().any(|resultat| resultat.contains("unknown tool")),
        "skill répond la liste, jamais « unknown tool » : {resultats:?}"
    );
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start, BoundaryKind::Restore],
        "la reprise ajoute un segment Restore"
    );

    // Le second tour passe par un nouvel assemblage sur le même SessionId, comme le gestionnaire
    // à chaque tour (manager.rs) : l'horloge avance, le segment doit rester celui de la reprise.
    horloge.advance(Duration::from_secs(60));
    drop(reprise);
    let mut suivante = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la reprise suivante réussit");
    let _second = suivante
        .run_turn("encore une fois")
        .await
        .expect("le second tour se joue");
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start, BoundaryKind::Restore],
        "un second tour n'ajoute aucun segment"
    );
}

/// Scenario S7, côté `skill` (`assemble.sdd`, amendement du 2026-12-03, lot 7) : une session montée
/// avec un service appelle l'outil `skill` avec une `query` et reçoit un résultat sémantique, pas
/// l'erreur d'index absent.
#[cfg(feature = "embedding")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
async fn le_skill_de_session_cherche_par_le_sens_avec_un_service() {
    use sea_orm_migration::MigratorTrait as _;
    let db = crate::embedding::test_support::pg_db().await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("les tables de la crate se posent sur le banc");
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_ops", skill_de_test("deploy", "Déploie le service.")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ops"], &[]).await;

    let texte_skill = ::lymaille::skill_embedding_text("deploy", "le skill deploy", "Déploie le service.");
    let fournisseur_semantique = Arc::new(
        crate::embedding::test_support::ScriptedProvider::nouveau("assemble-skill-s7", 3)
            .avec_vecteur("sujet", vec![1.0, 0.0, 0.0])
            .avec_vecteur(&texte_skill, vec![1.0, 0.0, 0.0]),
    );
    let service = crate::lymaille::store::vector::register_lymaille_memories(
        crate::embedding::config::EmbeddingService::new(db.clone())
            .expect("le service d'embedding se monte")
            .with_provider(fournisseur_semantique)
            .expect("le fournisseur se monte"),
    )
    .expect("la cible des Memory s'enregistre");

    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({"query": "sujet", "limit": 2}))),
        Ok(final_text("fin")),
    ]));
    let deps = AssembleDeps {
        embedding: Some(service),
        ..deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new())
    };
    let session = SessionId::new("s-skill-s7").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");

    let requetes = provider.requests();
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert_eq!(resultats.len(), 1, "un résultat d'outil : {resultats:?}");
    assert!(
        resultats[0].contains("deploy") && !resultats[0].contains("no semantic index"),
        "l'outil skill de la session cherche par le sens : {}",
        resultats[0]
    );
}

/// Point (d) du Must : le redactor de l'outil `skill` est celui de la session. Le corps d'un
/// skill qui cite la clé du provider ne la rend jamais.
#[tokio::test(flavor = "multi_thread")]
async fn le_skill_masque_la_cle_du_provider() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_secret", skill_de_test("secret", "la clé est cle-fixe")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_secret"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_skill("c1", json!({"name": "secret"}))),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-skill-secret").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");

    let requetes = provider.requests();
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert_eq!(resultats.len(), 1, "un résultat d'outil : {resultats:?}");
    assert!(
        resultats[0].contains("la clé est"),
        "le skill est bien lu : {}",
        resultats[0]
    );
    assert!(
        !resultats[0].contains("cle-fixe"),
        "la clé du provider ne sort jamais par skill : {}",
        resultats[0]
    );

    // La masque du tour masque aussi le résultat qui part au modèle : pour prouver le redactor
    // de l'outil lui-même, son texte est lu directement, construit par le même montage que
    // `assemble_with` (`skill_tool_de_session`, `SessionSkills::collect`, `assemble`).
    let resolved = resolve_inference(&deps, &alice, "dev")
        .await
        .expect("la résolution de l'agent réussit");
    let contexte = empty_context()
        .expect("le contexte vide se construit")
        .resolve(std::iter::empty::<(String, String, serde_json::Value)>())
        .expect("le contexte vide se résout");
    let toolsets = vec![toolset_avec_skill(
        "G_secret",
        skill_de_test("secret", "la clé est cle-fixe"),
    )];
    let limits = ScratchpadLimits::new();
    let assembled = assemble(&toolsets, &Capabilities::compiled(), &contexte, &limits);
    let skills = SessionSkills::collect(&toolsets, assembled.presentation(), contexte);
    let etat = SessionState::new(
        SessionId::new("s-masque").expect("identifiant de session de test"),
        AgentRef::new(resolved.definition.id(), resolved.definition.fingerprint()),
        "moncontexte",
        BTreeMap::new(),
        deps.clock.now(),
    );
    let outil = skill_tool_de_session(&deps, skills, &resolved, &etat, &limits, None)
        .expect("l'outil skill se monte");
    let texte = outil.call(Some("secret"), None).expect("le skill se rend");
    assert!(texte.contains("la clé est"), "le skill est bien rendu : {texte}");
    assert!(
        !texte.contains("cle-fixe"),
        "le redactor de l'outil masque la clé du provider : {texte}"
    );
}

/// Point (d) du Must : `{{session.started_at}}` est l'instant de création de la session, lu
/// après une reprise réelle, et non l'instant courant.
#[tokio::test(flavor = "multi_thread")]
async fn le_skill_donne_le_debut_de_session_apres_reprise() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_active_toolset(
        &db,
        &toolset_avec_skill("G_debut", skill_de_test("debut", "debut={{session.started_at}}")),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_debut"], &[]).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("premier")),
        Ok(appel_skill("c1", json!({"name": "debut"}))),
        Ok(final_text("fin")),
    ]));
    let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_796_119_200_000)));
    let deps = deps_avec_horloge(db.clone(), Arc::clone(&provider), &horloge);
    let session = SessionId::new("s-debut-skill").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut premiere = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _tour = premiere
        .run_turn("bonjour")
        .await
        .expect("le tour persiste la session");
    drop(premiere);

    // Une heure plus tard, la reprise relit la session créée à l'instant d'avant.
    horloge.advance(Duration::from_secs(3600));
    let mut reprise = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la reprise réussit");
    let _tour = reprise
        .run_turn("encore")
        .await
        .expect("le tour de reprise se joue");

    let attendu = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(1_796_119_200_000)
        .expect("l'instant de création est représentable")
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let requetes = provider.requests();
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert!(
        resultats
            .iter()
            .any(|resultat| resultat.contains(&format!("debut={attendu}"))),
        "started_at est l'instant de création ({attendu}) : {resultats:?}"
    );
}

/// Toolset inconnu : `NotFound`, sans effet.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_inconnu_aborde_assemblage() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_present", "1.0.0", None), None).await;
    // Le contexte liste un toolset connu et un absent : l'absence arrête l'assemblage.
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_present", "G_absent"], &[]).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-absent").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un toolset absent arrete lassemblage");
    assert!(
        matches!(&refus, LymailleError::NotFound(message) if message.contains("G_absent")),
        "le toolset est nomme : {refus:?}"
    );
}

/// Scenario « un agent sans profil suit le profil par défaut de l'hôte » (issue #75,
/// amendement du 2026-11-13 de ./assemble.sdd) : un agent sans profil explicite ouvre sur le
/// profil que `LymailleHost::default_profile()` désigne — relu à **chaque** ouverture, sans
/// réécrire l'agent ; un agent à profil explicite ne consulte pas l'hôte.
#[tokio::test(flavor = "multi_thread")]
async fn un_agent_sans_profil_suit_le_profil_par_defaut_de_lhote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    // Second profil `autre` et second provider d'adresse distincte : l'adresse vue par la
    // fabrique d'inférence distingue le profil effectivement résolu.
    let stores = LymailleStores::new(db.clone(), "root".to_owned());
    stores
        .profiles()
        .put_profile(
            &ModelProfile::new("autre".to_owned(), "autre".to_owned(), "autre-test".to_owned())
                .with_context_size(262_144),
        )
        .await
        .expect("l'admin ecrit le second profil");
    stores
        .providers()
        .put_provider(
            &Provider::new(
                "autre".to_owned(),
                "openai".to_owned(),
                "http://autre.invalid/v1".to_owned(),
                Some("FIXED_KEY".to_owned()),
                ProviderLevel::User,
            )
            .expect("des references simples font un provider"),
        )
        .await
        .expect("l'admin ecrit le second provider");
    let alice = compte(&db, "alice", false).await;
    // Agent sans profil explicite (`new` sans `with_profile`, `lymaille` 0.3.0) ; sans
    // toolset : DEC-32, une définition de `Work` n'en porte pas.
    let sans_profil = AgentDefinition::new("dev".to_owned(), AgentKind::Work, "le prompt".to_owned());
    put_agent(&db, &alice, &sans_profil).await;
    let hote = HoteProfil::new(Some("qwen"));
    let fabrique = FabriqueAdresse::new(Arc::new(ScriptedProvider::new(Vec::new())));
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.inference = Arc::clone(&fabrique) as Arc<dyn InferenceFactory>;
    deps.host = Some(Arc::clone(&hote) as SharedHost);

    // Première ouverture : l'hôte désigne `qwen`, la session s'ouvre sur son provider.
    let session_un = SessionId::new("s-defaut-1").expect("identifiant de session de test");
    assemble_session(&deps, &alice, SessionKind::Work, "dev", &session_un, None, None)
        .await
        .expect("lassemblage suit le profil par defaut de l hote");
    assert_eq!(
        fabrique.adresses(),
        vec!["http://inference.invalid/v1".to_owned()],
        "la premiere session souvre sur qwen (le provider de qwen)"
    );
    assert_eq!(hote.appels(), 1, "l hote est consulte pour l agent sans profil");

    // L'hôte change de réponse : la session suivante suit, sans que l'agent ait été réécrit —
    // preuve : le défaut est relu à chaque ouverture.
    hote.set(Some("autre"));
    let session_deux = SessionId::new("s-defaut-2").expect("identifiant de session de test");
    assemble_session(&deps, &alice, SessionKind::Work, "dev", &session_deux, None, None)
        .await
        .expect("la session suivante suit le nouveau defaut");
    assert_eq!(
        fabrique.adresses(),
        vec![
            "http://inference.invalid/v1".to_owned(),
            "http://autre.invalid/v1".to_owned(),
        ],
        "la seconde session souvre sur autre : le defaut est relu a chaque ouverture"
    );
    assert_eq!(hote.appels(), 2, "le defaut est relu a chaque ouverture");

    // Agent à profil explicite : l'hôte n'est pas consulté.
    put_agent(&db, &alice, &agent("dev2", AgentKind::Work)).await;
    let avant = hote.appels();
    let session_trois = SessionId::new("s-defaut-3").expect("identifiant de session de test");
    assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev2",
        &session_trois,
        None,
        None,
    )
    .await
    .expect("un agent a profil explicite s assemble sans consulter l hote");
    assert_eq!(
        hote.appels(),
        avant,
        "un agent a profil explicite ne consulte pas l hote"
    );
}

/// Scenario « sans profil par défaut, l'erreur nomme la cause » (issue #75, amendement du
/// 2026-11-13 de ./assemble.sdd) : agent sans profil et hôte absent, puis hôte qui rend
/// `Ok(None)`, puis `Err(HostError)` — les trois rendent `Config("no default profile
/// configured")` (`MRD-LYMAILLE-008`, non retryable), sans aucun texte de l'hôte.
#[tokio::test(flavor = "multi_thread")]
async fn sans_profil_par_defaut_l_erreur_nomme_la_cause() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    // Agent sans profil explicite ni toolset (DEC-32 : une définition de `Work` ne porte pas
    // de toolsets).
    let sans_profil = AgentDefinition::new("dev".to_owned(), AgentKind::Work, "le prompt".to_owned());
    put_agent(&db, &alice, &sans_profil).await;

    // Cas 1 : hôte absent (`AssembleDeps::host = None`).
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-sans-defaut").expect("identifiant de session de test");
    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un agent sans profil sans hôte est refusé");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "no default profile configured"),
        "l'hôte absent rend la Config nommant la cause : {refus:?}"
    );

    // Cas 2 : hôte qui rend `Ok(None)`.
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host = Some(HoteProfil::new(None) as SharedHost);
    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("Ok(None) est le même refus");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "no default profile configured"),
        "l'hôte sans défaut rend la même Config : {refus:?}"
    );

    // Cas 3 : hôte en panne — `HostError` est sans contenu, rien de l'hôte ne traverse.
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host = Some(Arc::new(HoteEnPanne) as SharedHost);
    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une panne d'hôte est le même refus fermé");
    assert!(
        matches!(&refus, LymailleError::Config(message)
                if message == "no default profile configured"),
        "la panne d'hôte rend la même Config, sans texte de l'hôte : {refus:?}"
    );
    assert!(
        !refus.to_string().contains("host"),
        "aucun texte d'hôte ne traverse : {refus}"
    );
}

// ── Issue #81 lot 1 — `lease` (amendement du 2026-11-14, DSD `DEC-31`) ───

/// Fabrique qui annule un jeton de bail pendant l'inférence : le tour est coupé en cours
/// de route, comme quand le verrou PostgreSQL d'un autre processus est perdu.
struct FabriqueAnnulation {
    provider: Arc<ScriptedProvider>,
    lost: CancelHandle,
}

impl InferenceFactory for FabriqueAnnulation {
    fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
        Arc::new(AnnulationPendantInference {
            provider: Arc::clone(&self.provider),
            lost: self.lost.clone(),
        })
    }
}

struct AnnulationPendantInference {
    provider: Arc<ScriptedProvider>,
    lost: CancelHandle,
}

impl DynInference for AnnulationPendantInference {
    fn complete_dyn(
        &self,
        request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        let provider = Arc::clone(&self.provider);
        let lost = self.lost.clone();
        Box::pin(async move {
            lost.cancel();
            provider.complete_dyn(request).await
        })
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        let provider = Arc::clone(&self.provider);
        let lost = self.lost.clone();
        Box::pin(async move {
            lost.cancel();
            provider.stream_dyn(request, fragments).await
        })
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        let provider = Arc::clone(&self.provider);
        let lost = self.lost.clone();
        Box::pin(async move {
            lost.cancel();
            provider.stream_events_dyn(request, fragments).await
        })
    }
}

/// Session de fixture posée et agent `dev` prêts : rendition du `AssembleDeps` configuré.
async fn setup_bail(db: &DatabaseConnection, alice: &CallerPrincipal) -> SessionId {
    put_agent(db, alice, &agent("dev", AgentKind::Work)).await;
    SessionId::new("s-bail").expect("identifiant de session de test")
}

/// Scenario « le jeton de bail traverse l'assemblage » : le jeton `lost` du permis partagé
/// est celui du `TurnConfig` ; annulé pendant l'inférence, le tour se termine `Cancelled`
/// et `TurnLeaseLost` est émis avant `TurnEnded`, sans sauvegarde du tour.
#[tokio::test(flavor = "multi_thread")]
async fn le_jeton_de_bail_traverse_lassemblage() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let session = setup_bail(&db, &alice).await;
    let lost = CancelHandle::new();
    let deps = AssembleDeps {
        inference: Arc::new(FabriqueAnnulation {
            provider: Arc::new(ScriptedProvider::new(vec![Ok(final_text("jamais rendu"))])),
            lost: lost.clone(),
        }),
        ..deps_with(
            db.clone(),
            Arc::new(ScriptedProvider::new(Vec::new())),
            SpyFactory::new(),
        )
    };
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let mut abonnement = deps.hub.subscribe("alice", &session);

    let mut assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        None,
        Some(lost.clone()),
    )
    .await
    .expect("lassemblage avec bail reussit");
    let sortie = assembled
        .run_turn("bonjour")
        .await
        .expect("la perte du bail est un resultat, pas une erreur");
    assert!(
        matches!(sortie.outcome(), ::lymaille::Outcome::Cancelled),
        "le tour perdu est annule : {:?}",
        sortie.outcome()
    );
    let mut kinds = Vec::new();
    loop {
        let Ok(rendu) = tokio::time::timeout(Duration::from_secs(5), abonnement.recv()).await else {
            panic!("aucun evenement n'arrive apres le tour : {kinds:?}");
        };
        let rendu = rendu.expect("le canal est ouvert");
        let termine = matches!(rendu.kind, SessionEventKind::TurnEnded { .. });
        kinds.push(rendu.kind);
        if termine {
            break;
        }
    }
    let position_perte = kinds
        .iter()
        .position(|kind| matches!(kind, SessionEventKind::TurnLeaseLost { .. }))
        .expect("TurnLeaseLost est emis pendant le tour perdu");
    let position_fin = kinds
        .iter()
        .position(|kind| matches!(kind, SessionEventKind::TurnEnded { .. }))
        .expect("TurnEnded clot le tour");
    assert!(
        position_perte < position_fin,
        "TurnLeaseLost precede TurnEnded : {kinds:?}"
    );
    assert!(
        !matches!(
            kinds.last(),
            Some(SessionEventKind::TurnEnded { response, .. }) if !response.is_empty()
        ),
        "TurnEnded ne porte aucune réponse : {kinds:?}"
    );
}

/// Scenario « sans `lease`, rien ne change » (volet assemblage) : deux tours successifs
/// sous `lease = None` restent `Valid` — la porte par défaut de `lymaille` est conservee.
#[tokio::test(flavor = "multi_thread")]
async fn le_verrou_de_passage_attache_le_jeton_une_fois() {
    let lost = CancelHandle::new();
    let porte = LeaseTurnLock {
        lost: lost.clone(),
        taken: std::sync::atomic::AtomicBool::new(false),
    };
    let session = SessionId::new("s-passage").expect("identifiant de session de test");
    let permis = porte
        .try_begin(session.clone())
        .await
        .expect("le premier appel rend un permis");
    assert!(!permis.lost().is_cancelled(), "le permis nait sans perte de bail");
    lost.cancel();
    assert!(
        permis.lost().is_cancelled(),
        "le permis partage le jeton du gestionnaire"
    );
    let refus = porte
        .try_begin(session.clone())
        .await
        .expect_err("un second appel ne reprend pas le bail");
    assert!(
        matches!(refus, SessionError::TurnActive(ref id) if *id == session),
        "le second appel est un conflit : {refus:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sans_lease_les_tours_successifs_restant_normaux() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let session = setup_bail(&db, &alice).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![
            Ok(final_text("premier")),
            Ok(final_text("second")),
        ])),
        SpyFactory::new(),
    );
    inserer_session(&deps, &alice, &session, "", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage sans bail reussit");
    let premier = assembled.run_turn("un").await.expect("le premier tour aboutit");
    let second = assembled
        .run_turn("deux")
        .await
        .expect("le second tour aboutit comme avant");
    assert!(
        matches!(premier.outcome(), ::lymaille::Outcome::Valid)
            && matches!(second.outcome(), ::lymaille::Outcome::Valid),
        "sans bail, les tours sont valides : {:?} puis {:?}",
        premier.outcome(),
        second.outcome()
    );
}

// ── Migration `lymaille` 0.4.0 (`DEC-32`, 2026-11-22) ─────────────────────

/// Scenario « un toolset qui dépend d'un module réservé admin est refusé à un non-admin » :
/// `Forbidden` nommant `secrets` — jamais la source du toolset ; pour un admin l'assemblage
/// réussit et la présentation ne contient pas le module brut `secrets`, appelable seulement
/// depuis le toolset qui le déclare.
#[tokio::test(flavor = "multi_thread")]
async fn un_toolset_qui_depend_dun_module_reserve_admin_est_refuse_a_un_non_admin() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", true).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "secrets",
            access: HostAccess::AdminOnly,
        }))
        .expect("`secrets` s'enregistre");
    put_active_toolset(&db, &toolset_important("G_secrecy", "secrets"), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_secrecy"], &[]).await;
    inserer_contexte(&db, bob.user_id, "moncontexte", &["G_secrecy"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-deps").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un toolset dependant d'un module AdminOnly refuse l'assemblage d'un non-admin");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert!(
                message.contains("secrets"),
                "le refus nomme le module : {refus:?}"
            );
            assert!(
                !message.contains("import") && !message.contains("G_secrecy"),
                "le refus ne porte pas la source du toolset : {message}"
            );
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    let admin_session = SessionId::new("s-deps-admin").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &admin_session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &bob, SessionKind::Work, "dev", &admin_session, None, None)
        .await
        .expect("l'admin assemble le toolset qui depend d'AdminOnly");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let through = pad.run("G_secrecy::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        matches!(through.status(), RunStatus::Ok),
        "le toolset qui declare `secrets` en dependance l'appelle : {:?}",
        through.status()
    );
    let brut = pad.run("secrets::show(42)", &CancelHandle::new(), &env).await;
    assert!(
        matches!(
            brut.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le module brut `secrets` n'est pas dans la presentation : {:?}",
        brut.status()
    );
}

/// Scenario « un module brut n'est jamais présenté » : contexte sans toolset et module d'hôte
/// enregistré — la `Presentation` ne contient ni `resources` ni le module d'hôte ; un toolset
/// qui déclare `resources` en dépendance le rend appelable depuis son propre module.
#[tokio::test(flavor = "multi_thread")]
async fn un_module_brut_nest_jamais_presente() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "dashboard",
            access: HostAccess::Authenticated,
        }))
        .expect("`dashboard` s'enregistre");
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    let session = SessionId::new("s-brut").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("lassemblage reussit sans toolset");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    for script in ["resources::describe()", "dashboard::show(42)"] {
        let refus = pad.run(script, &CancelHandle::new(), &env).await;
        assert!(
            matches!(
                refus.status(),
                RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
            ),
            "`{script}` : un module brut n'est pas presente : {:?}",
            refus.status()
        );
    }

    // Le toolset qui declare `resources` en dependance l'appelle depuis son propre module.
    put_active_toolset(
        &db,
        &toolset_depends(
            "G_res",
            "import \"resources\" as r;\nfn probe() { r::describe() }",
            &["resources"],
        ),
        None,
    )
    .await;
    inserer_contexte(&db, alice.user_id, "avecres", &["G_res"], &[]).await;
    let avec_res = SessionId::new("s-brut-res").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &avec_res, "avecres", SessionKind::Work).await;
    let assemble_avec = assemble_session(&deps, &alice, SessionKind::Work, "dev", &avec_res, None, None)
        .await
        .expect("lassemblage avec le toolset dependant de resources reussit");
    let pad_avec = Scratchpad::new(assemble_avec.engine());
    let through = pad_avec.run("G_res::probe()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(through.status(), RunStatus::Ok),
        "`resources` est appelable depuis le toolset qui le declare : {:?}",
        through.status()
    );
    let brut = pad_avec
        .run("resources::describe()", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(
            brut.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "toujours pas presente en brut : {:?}",
        brut.status()
    );
}

/// Scenario « la restriction d'un sous-agent n'étend pas le contexte » : le contexte liste
/// `G_a` et `G_b`, le sous-agent est restreint à `G_a` et `G_c` — seul `G_a` est monté,
/// `G_c` figure dans les avis (`Selection::ignored()`).
#[tokio::test(flavor = "multi_thread")]
async fn la_restriction_dun_sous_agent_netend_pas_le_contexte() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_a", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset("G_b", "1.0.0", None), None).await;
    put_agent(&db, &alice, &agent_sous_agent("sub", &["G_a", "G_c"])).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_a", "G_b"], &[]).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session = SessionId::new("s-restriction").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "sub", &session, None, None)
        .await
        .expect("lassemblage du sous-agent restreint reussit");
    assert_eq!(
        assembled
            .toolset_versions()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["G_a"],
        "seule l'intersection est montee : ni `G_b` hors de la restriction, ni `G_c` hors du contexte"
    );
    assert!(
        assembled.notices().iter().any(|notice| notice.contains("G_c")),
        "le nom ignore de la restriction est un avis : {:?}",
        assembled.notices()
    );
}

#[test]
fn toolset_context_roles_rend_chaque_liaison_apres_aller_retour() {
    let context = ToolsetContext::new("ctx_roles".to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit")
        .with_role("kubectl".to_owned(), "srv_admin".to_owned())
        .expect("la liaison de fixture est acceptee")
        .with_role("github".to_owned(), "srv_forge".to_owned())
        .expect("la liaison de fixture est acceptee");
    let attendu: BTreeMap<String, String> = BTreeMap::from([
        ("github".to_owned(), "srv_forge".to_owned()),
        ("kubectl".to_owned(), "srv_admin".to_owned()),
    ]);
    assert_eq!(toolset_context_roles(&context), attendu);

    let json = serde_json::to_value(&context).expect("le contexte se serialise");
    let relu: ToolsetContext = serde_json::from_value(json).expect("le JSON se redeserialise en contexte");
    assert_eq!(toolset_context_roles(&relu), attendu);
}

/// Agent de test au prompt donné, profil `qwen`, en nature `Work`.
fn agent_avec_prompt(id: &str, prompt: &str) -> AgentDefinition {
    AgentDefinition::new(id.to_owned(), AgentKind::Work, prompt.to_owned()).with_profile("qwen".to_owned())
}

/// Contexte utilisateur `moncontexte` (sans toolset) portant les paramètres donnés.
fn contexte_avec_parametres(params: &[(&str, serde_json::Value)]) -> ToolsetContext {
    let mut context = ToolsetContext::new("moncontexte".to_owned(), ContextLevel::User)
        .expect("le contexte de fixture se construit");
    for (name, value) in params {
        context = context
            .with_parameter((*name).to_owned(), value.clone())
            .expect("le paramètre de fixture s'ajoute");
    }
    context
}

/// Scenario: le prompt système est rendu et masqué
#[tokio::test(flavor = "multi_thread")]
async fn le_prompt_systeme_est_rendu_et_masque() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(
        &db,
        &alice,
        &agent_avec_prompt(
            "dev",
            "Cluster {{context.params.cluster}}, agent {{session.agent_id}}, clé {{context.params.cle}}",
        ),
    )
    .await;
    inserer_contexte_de(
        &db,
        alice.user_id,
        contexte_avec_parametres(&[("cluster", json!("prod-1")), ("cle", json!("cle-fixe"))]),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("fin"))]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-prompt-rendu").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");

    let requetes = provider.requests();
    let systeme = requetes[0].system_prompt();
    assert!(
        systeme.starts_with("Cluster prod-1, agent dev, clé "),
        "le prompt est rendu avec le contexte et l'agent : {systeme}"
    );
    assert!(
        !systeme.contains("cle-fixe"),
        "la clé du provider n'atteint jamais le prompt : {systeme}"
    );
    assert!(!systeme.contains("{{"), "aucun gabarit ne subsiste : {systeme}");
}

/// Refus d'ouverture d'un agent dont le gabarit est `prompt` : l'erreur rendue, sans tour.
async fn refus_du_gabarit(prompt: &str) -> LymailleError {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent_avec_prompt("dev", prompt)).await;
    refuser_l_ouverture(db, alice).await
}

/// Gabarit mal formé : `put_agent` le refuse à l'écriture (`store/catalog.sdd`), donc la ligne
/// est posée par une insertion brute de test ; le refus visé est celui de l'ouverture.
async fn refus_du_gabarit_mal_forme(prompt: &str) -> LymailleError {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    inserer_agent_brut(&db, alice.user_id, &agent_avec_prompt("dev", prompt)).await;
    refuser_l_ouverture(db, alice).await
}

/// Insertion brute d'une définition privée, sans aucun contrôle d'écriture (fixture de test).
async fn inserer_agent_brut(db: &DatabaseConnection, owner_id: i32, definition: &AgentDefinition) {
    let value = serde_json::to_value(definition).expect("la définition se sérialise");
    let kind = serde_json::to_value(definition.kind())
        .expect("la nature se sérialise")
        .as_str()
        .expect("la nature est un texte")
        .to_owned();
    let mut insert = sea_orm::sea_query::Query::insert();
    insert
        .into_table(sea_orm::sea_query::Alias::new("miryad_lymaille_agents"))
        .columns([
            sea_orm::sea_query::Alias::new("owner_id"),
            sea_orm::sea_query::Alias::new("agent_id"),
            sea_orm::sea_query::Alias::new("kind"),
            sea_orm::sea_query::Alias::new("profile"),
            sea_orm::sea_query::Alias::new("definition"),
            sea_orm::sea_query::Alias::new("created_at"),
        ])
        .values(vec![
            sea_orm::sea_query::Expr::val(owner_id),
            sea_orm::sea_query::Expr::val(definition.id().to_owned()),
            sea_orm::sea_query::Expr::val(kind),
            sea_orm::sea_query::Expr::val(definition.profile().unwrap_or_default().to_owned()),
            sea_orm::sea_query::Expr::val(value),
            sea_orm::sea_query::Expr::val(chrono::Utc::now()),
        ])
        .expect("les colonnes et valeurs de fixture correspondent");
    db.execute(&insert)
        .await
        .expect("ligne d'agent insérée à la main");
}

/// Suite de `refus_du_gabarit` : contexte, session et assemblage, qui doivent refuser.
async fn refuser_l_ouverture(db: DatabaseConnection, alice: CallerPrincipal) -> LymailleError {
    inserer_contexte_de(
        &db,
        alice.user_id,
        contexte_avec_parametres(&[("cluster", json!("prod-1"))]),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-gabarit-refuse").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un gabarit invalide refuse l'ouverture");
    assert!(provider.requests().is_empty(), "aucun tour n'est joué");
    refus
}

/// Scenario: une variable absente du gabarit refuse l'ouverture
#[tokio::test(flavor = "multi_thread")]
async fn une_variable_absente_refuse_louverture() {
    let refus = refus_du_gabarit("Cluster {{context.params.inconnu}}").await;
    assert!(
        matches!(&refus, LymailleError::InvalidDefinition(message) if message == "system prompt template invalid"),
        "l'erreur est le texte fixe, sans le gabarit ni la variable : {refus:?}"
    );
}

/// Scenario: une variable absente du gabarit refuse l'ouverture (gabarit à la syntaxe invalide)
#[tokio::test(flavor = "multi_thread")]
async fn un_gabarit_mal_forme_refuse_louverture_sans_ligne_du_gabarit() {
    let refus = refus_du_gabarit_mal_forme("Ligne une\nBonjour {{#if cluster}} sans fin").await;
    assert!(
        matches!(&refus, LymailleError::InvalidDefinition(message) if message == "system prompt template invalid"),
        "l'erreur est le texte fixe, sans aucune ligne du gabarit : {refus:?}"
    );
}

/// Scenario: une reprise sans changement n'ouvre aucun segment
#[tokio::test(flavor = "multi_thread")]
async fn une_reprise_sans_changement_nouvre_aucun_segment() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(
        &db,
        &alice,
        &agent_avec_prompt("dev", "Debut {{session.started_at}}"),
    )
    .await;
    inserer_contexte_de(&db, alice.user_id, contexte_avec_parametres(&[])).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("premier")),
        Ok(final_text("second")),
        Ok(final_text("troisieme")),
    ]));
    let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_796_119_200_000)));
    let deps = deps_avec_horloge(db.clone(), Arc::clone(&provider), &horloge);
    let session = SessionId::new("s-reprise-stable").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Chaque tour passe par un nouvel assemblage sur le même SessionId, comme le gestionnaire.
    let mut premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage réussit");
    let _tour = premier
        .run_turn("bonjour")
        .await
        .expect("le premier tour se joue");
    drop(premier);
    horloge.advance(Duration::from_secs(60));
    let mut second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la première reprise réussit");
    let _tour = second.run_turn("encore").await.expect("le second tour se joue");
    drop(second);
    horloge.advance(Duration::from_secs(60));
    let mut troisieme = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la seconde reprise réussit");
    let _tour = troisieme
        .run_turn("encore une fois")
        .await
        .expect("le troisième tour se joue");

    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start],
        "les reprises sans changement n'ouvrent aucun segment"
    );
    let requetes = provider.requests();
    assert!(
        requetes[0].system_prompt().contains("Debut 2026-12-01T10:00:00Z"),
        "le prompt porte le début de session : {}",
        requetes[0].system_prompt()
    );
    assert_eq!(
        requetes[0].system_prompt(),
        requetes[2].system_prompt(),
        "le prompt est le même à la reprise"
    );
}

/// Scenario: une session au seuil de contexte compacte et continue
#[tokio::test(flavor = "multi_thread")]
async fn une_session_au_seuil_de_contexte_compacte_et_continue() {
    use ::lymaille::ReportedUsage;

    let db = db_test().await;
    wire_catalog(&db).await;
    // Budget réduit : 8 000 tokens de fenêtre, réponse max 100. Le prompt de résumé et le rendu
    // des outils pèsent environ 4 000 tokens ; un premier tour rapporté à 4 500 tokens de
    // prompt place le second tour au-delà du seuil de compaction.
    LymailleStores::new(db.clone(), "root".to_owned())
        .profiles()
        .put_profile(
            &ModelProfile::new(
                "qwen-petit".to_owned(),
                "local".to_owned(),
                "qwen-test".to_owned(),
            )
            .with_context_size(8_000)
            .with_max_response(100),
        )
        .await
        .expect("l'admin ecrit le profil au budget réduit");
    let alice = compte(&db, "alice", false).await;
    put_agent(
        &db,
        &alice,
        &AgentDefinition::new("dev".to_owned(), AgentKind::Work, "le prompt".to_owned())
            .with_profile("qwen-petit".to_owned()),
    )
    .await;
    inserer_contexte_de(&db, alice.user_id, contexte_avec_parametres(&[])).await;
    let premier_tour = InferenceResponse::new(
        ::lymaille::Message::assistant("premier".to_owned(), None, Vec::new()),
        Some(ReportedUsage::new(4_500, 10)),
    );
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(premier_tour),
        Ok(final_text("Résumé du début de la conversation.")),
        Ok(final_text("second")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-compaction").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let premier = assembled
        .run_turn("bonjour")
        .await
        .expect("le premier tour se joue");
    assert!(
        matches!(premier.outcome(), ::lymaille::Outcome::Valid),
        "le premier tour est valide : {:?}",
        premier.outcome()
    );
    let second = assembled
        .run_turn("encore")
        .await
        .expect("le second tour se joue");
    assert!(
        matches!(second.outcome(), ::lymaille::Outcome::Valid),
        "la compaction par le fournisseur de la session laisse le tour valide : {:?}",
        second.outcome()
    );

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        3,
        "premier tour, requête de résumé, réponse du second tour"
    );
    assert_eq!(
        requetes[1].profile(),
        requetes[0].profile(),
        "le résumé part avec le profil de la session"
    );
    assert!(
        requetes[1].messages().iter().any(|message| matches!(
            message,
            ::lymaille::Message::User { content, .. } if content.contains("bonjour")
        )),
        "la requête de résumé porte la transcription, par le fournisseur de la session"
    );
    let suite = requetes[2].messages();
    assert!(
        suite.iter().any(|message| matches!(
            message,
            ::lymaille::Message::User { content, .. } if content.contains("Résumé du début")
        )),
        "l'historique repart du résumé : {suite:?}"
    );
    assert!(
        !suite.iter().any(|message| matches!(
            message,
            ::lymaille::Message::User { content, .. } if content.contains("bonjour")
        )),
        "l'historique compacté ne porte plus le premier tour : {suite:?}"
    );
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start, BoundaryKind::Compaction],
        "la compaction ouvre un segment après le début"
    );
}

/// Le raisonnement rejoué par le profil de la session entre dans la requête de résumé de la
/// compaction (`./assemble.sdd`, amendement du 2026-12-03 (b) : `profil.replay()`). Sous
/// `ReplayMode::None` la transcription n'en porte pas trace.
#[tokio::test(flavor = "multi_thread")]
async fn le_raisonnement_rejoue_entre_dans_le_resume() {
    use ::lymaille::{Reasoning, ReplayMode, ReportedUsage};

    let db = db_test().await;
    wire_catalog(&db).await;
    LymailleStores::new(db.clone(), "root".to_owned())
        .profiles()
        .put_profile(
            &ModelProfile::new(
                "qwen-rejeu".to_owned(),
                "local".to_owned(),
                "qwen-test".to_owned(),
            )
            .with_context_size(8_000)
            .with_max_response(100)
            .with_replay(ReplayMode::AllTurns),
        )
        .await
        .expect("l'admin ecrit le profil au rejeu du raisonnement");
    let alice = compte(&db, "alice", false).await;
    put_agent(
        &db,
        &alice,
        &AgentDefinition::new("dev".to_owned(), AgentKind::Work, "le prompt".to_owned())
            .with_profile("qwen-rejeu".to_owned()),
    )
    .await;
    inserer_contexte_de(&db, alice.user_id, contexte_avec_parametres(&[])).await;
    let premier_tour = InferenceResponse::new(
        ::lymaille::Message::assistant(
            "premier",
            Some(Reasoning::new("qwen-test", "raisonnement de test")),
            Vec::new(),
        ),
        Some(ReportedUsage::new(4_500, 10)),
    );
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(premier_tour),
        Ok(final_text("Résumé.")),
        Ok(final_text("second")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-rejeu-resume").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage de travail réussit");
    let _premier = assembled
        .run_turn("bonjour")
        .await
        .expect("le premier tour se joue");
    let second = assembled
        .run_turn("encore")
        .await
        .expect("le second tour se joue");
    assert!(
        matches!(second.outcome(), ::lymaille::Outcome::Valid),
        "la compaction aboutit : {:?}",
        second.outcome()
    );

    let requetes = provider.requests();
    assert!(
        requetes[1].messages().iter().any(|message| matches!(
            message,
            ::lymaille::Message::User { content, .. }
                if content.contains("reasoning: raisonnement de test")
        )),
        "le raisonnement rejoué figure dans la transcription du résumé"
    );
}

// ── Modules amont `prometheus`, `loki` et `feeds` (`DEC-34`, 2026-11-23) ────

/// Un `miryad_connectors::query_client::QueryClient` de style hôte : URL et jeton porteur, rien de
/// lu du processus, aucune connexion (le client ne fait que valider sa configuration) — même
/// construction que les tests de `../upstream.rs`.
#[cfg(feature = "prometheus")]
fn query_client(base_url: &str, token: &str) -> miryad_connectors::query_client::QueryClient {
    use miryad_connectors::query_client::{QueryAuth, QueryClient, QueryClientConfig};
    let config = QueryClientConfig {
        base_url: base_url.to_owned(),
        auth: QueryAuth::Bearer(token.to_owned()),
        ..Default::default()
    };
    QueryClient::new(config).expect("a valid host configuration")
}

/// Toolset de fixture qui déclare `prometheus` en dépendance et importe son module : l'import
/// ne réussit que si le module amont est au registre `Capabilities` (DEC-32) — un module
/// absent du registre omet le toolset en avis, comme `G_fantome`.
#[cfg(feature = "prometheus")]
fn toolset_amont(name: &str) -> Toolset {
    toolset_depends(
        name,
        "import \"prometheus\" as m;\nfn ping() { 1 }",
        &["prometheus"],
    )
}

/// Scenario « un module amont `AdminOnly` est refusé à un non-admin » (2026-11-23, DSD
/// `lymaille` `DEC-34`, feature `prometheus`) : `Forbidden` nommant `prometheus`,
/// sans source de toolset ; avec un appelant admin l'assemblage réussit et `prometheus`
/// n'est jamais présenté tel quel — appelable seulement depuis le toolset qui le déclare.
#[cfg(feature = "prometheus")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_amont_admin_only_est_refuse_a_un_non_admin() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", true).await;
    put_active_toolset(&db, &toolset_amont("G_prom"), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_prom"], &[]).await;
    inserer_contexte(&db, bob.user_id, "moncontexte", &["G_prom"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.upstream = Arc::new(UpstreamModules::default().with_prometheus(
        query_client("https://prom.test.invalid", "token-test"),
        HostAccess::AdminOnly,
    ));
    let session = SessionId::new("s-amont").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un module amont AdminOnly refuse l'assemblage d'un non-admin");
    match &refus {
        LymailleError::Forbidden(message) => {
            assert!(
                message.contains("prometheus"),
                "le refus nomme le module amont : {refus:?}"
            );
            assert!(
                !message.contains("import") && !message.contains("G_prom"),
                "le refus ne porte pas la source du toolset : {message}"
            );
        }
        autre => panic!("`Forbidden` attendue, obtenu : {autre:?}"),
    }

    let admin_session = SessionId::new("s-amont-admin").expect("identifiant de session de test");
    inserer_session(&deps, &bob, &admin_session, "moncontexte", SessionKind::Work).await;
    let assembled = assemble_session(&deps, &bob, SessionKind::Work, "dev", &admin_session, None, None)
        .await
        .expect("l'admin assemble le toolset qui depend du module amont");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let through = pad.run("G_prom::ping()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(through.status(), RunStatus::Ok),
        "le module amont est appelable depuis le toolset qui le declare : {:?}",
        through.status()
    );
    let brut = pad
        .run("prometheus::query(\"up\", 0)", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(
            brut.status(),
            RunStatus::Failed(::lymaille::ScriptErrorClass::NotFound)
        ),
        "le module brut `prometheus` n'est pas dans la presentation : {:?}",
        brut.status()
    );
}

/// Scenario « un module amont Authenticated est accordé à un non-admin » (2026-11-23, DSD
/// `lymaille` `DEC-34`, feature `prometheus`) : la politique `Authenticated` ne
/// réserve pas le module — l'assemblage d'un non-admin réussit, aucun refus, et le toolset
/// qui le déclare l'appelle depuis son propre module.
#[cfg(feature = "prometheus")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_amont_authenticated_est_accorde_a_un_non_admin() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset_amont("G_prom"), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_prom"], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.upstream = Arc::new(UpstreamModules::default().with_prometheus(
        query_client("https://prom.test.invalid", "token-test"),
        HostAccess::Authenticated,
    ));
    let session = SessionId::new("s-amont-auth").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la politique Authenticated n'accuse aucun refus pour un non-admin");
    let pad = Scratchpad::new(assembled.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let through = pad.run("G_prom::ping()", &CancelHandle::new(), &env).await;
    assert!(
        matches!(through.status(), RunStatus::Ok),
        "le module amont accordé est appelable depuis le toolset qui le declare : {:?}",
        through.status()
    );
}

/// Scenario « un module d'hôte du nom d'un module amont échoue fermé » (2026-11-23, DSD
/// `lymaille` `DEC-34`, feature `prometheus`) : l'ordre d'enregistrement du contrat
/// (`compiled()`, `apply`, `resources`, modules d'hôte) fait échouer un `HostModule` nommé
/// `prometheus` au lieu de remplacer silencieusement le module amont.
#[cfg(feature = "prometheus")]
#[tokio::test(flavor = "multi_thread")]
async fn un_module_hote_du_nom_dun_module_amont_echoue_ferme() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let mut registry = HostModules::new();
    registry
        .register(Arc::new(Temoignage {
            name: "prometheus",
            access: HostAccess::Authenticated,
        }))
        .expect("`prometheus` s'enregistre cote hote");
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host_modules = Arc::new(registry);
    deps.upstream = Arc::new(UpstreamModules::default().with_prometheus(
        query_client("https://prom.test.invalid", "token-test"),
        HostAccess::Authenticated,
    ));
    let session = SessionId::new("s-amont-collision").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("le module d'hote du nom du module amont echoue ferme");
    assert!(
        matches!(&refus, LymailleError::InvalidDefinition(message)
                if message == "host module name invalid or taken: prometheus"),
        "l'echec est ferme, le module amont n'est pas remplace en silence : {refus:?}"
    );
}
// ── Lot 9, run G-c, case G5 (`Must` (e)) : restauration du pilote neuf ──────────────────

/// Les valeurs persistées d'un watcher armé (lot 9, run G-c, case G5) : la forme que
/// `WatcherSet::to_values` rend et que `DelegationDriver::restore` relit.
#[cfg(feature = "workflow")]
fn watcher_vers_persistance(id: &str) -> Vec<serde_json::Value> {
    let watchers = WatcherSet::new();
    watchers
        .add(
            Watcher::new(id, "timer", "true", WatcherAction::Inject("relance".to_owned()))
                .expect("le prédicat compile"),
        )
        .expect("le watcher s'ajoute");
    watchers.to_values()
}

/// État de session persisté portant les watchers de délégation donnés (lot 9, run G-c,
/// case G5) — la fixture pose cet état **avant** l'assemblage.
#[cfg(feature = "workflow")]
async fn inserer_session_avec_watchers(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
    context: &str,
    kind: SessionKind,
    watchers: Vec<serde_json::Value>,
) {
    let stores = LymailleStores::new(deps.db.clone(), caller.subject.clone());
    let mut state = SessionState::new(
        session.clone(),
        AgentRef::new("dev", "empreinte"),
        context,
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(kind);
    state.set_watchers(watchers);
    stores
        .sessions()
        .save(&state)
        .await
        .expect("etat de session sauve");
}

/// Les identifiants des watchers que le pilote porte (lot 9, run G-c).
#[cfg(feature = "workflow")]
fn ids_des_watchers(pilote: &SessionDelegation) -> Vec<String> {
    pilote
        .driver
        .watchers()
        .watchers()
        .iter()
        .map(|watcher| watcher.id().to_owned())
        .collect()
}

/// Scenario « seul un pilote neuf est restauré » (lot 9, G5) : un premier état persisté
/// portant `w1` restaure le pilote neuf ; un second état portant `w2`, alors que le pilote
/// est en mémoire, n'ajoute ni ne remplace rien.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn seul_un_pilote_neuf_est_restauré() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let table = table_pilotes().await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(Arc::clone(&table));
    let session = SessionId::new("s-gc-restaure").expect("identifiant de session de test");
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        watcher_vers_persistance("w1"),
    )
    .await;

    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote_premier = premier.delegation.as_ref().expect("le pilote est construit");
    assert_eq!(
        ids_des_watchers(pilote_premier),
        ["w1".to_owned()],
        "le premier assemblage restaure le watcher persisté du pilote neuf"
    );

    // Second état persisté portant `w2` — le pilote est déjà en mémoire : il n'est pas
    // restauré (la mémoire du processus fait foi).
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        watcher_vers_persistance("w2"),
    )
    .await;
    let second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote_second = second.delegation.as_ref().expect("le pilote est retrouvé");
    assert!(
        Arc::ptr_eq(&pilote_premier.driver, &pilote_second.driver),
        "le second assemblage retrouve le même pilote"
    );
    assert_eq!(
        ids_des_watchers(pilote_second),
        ["w1".to_owned()],
        "le second assemblage n'ajoute ni ne remplace rien : le pilote reste à `w1`"
    );
}

/// Scenario « un état persisté mal formé est ignoré avec un avis » (lot 9, G5) : un watcher
/// qui ne se compile pas refuse la restauration **tout entière** — l'assemblage réussit, le
/// pilote ne porte aucun watcher, minuteur ni run, et l'avis fixe `delegation state ignored`
/// est rendu.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_etat_persiste_mal_forme_est_ignore_avec_un_avis() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gc-mal-forme").expect("identifiant de session de test");
    // Un watcher dont la forme persistée est incomplète : `WatcherSet::from_values` le refuse.
    inserer_session_avec_watchers(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        vec![json!({"id": "w1"})],
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un contenu persisté mal formé n'échoue pas l'assemblage");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert!(
        ids_des_watchers(pilote).is_empty(),
        "le pilote ne porte aucun watcher : {:?}",
        ids_des_watchers(pilote)
    );
    assert!(
        pilote.driver.timers().to_values().is_empty(),
        "le pilote ne porte aucun minuteur"
    );
    assert!(
        pilote
            .driver
            .values()
            .run_handles
            .expect("le registre est lisible : les handles sont portés")
            .is_empty(),
        "le pilote ne porte aucun run"
    );
    assert!(
        assembled.notices().contains(&DELEGATION_STATE_IGNORED.to_owned()),
        "l'avis fixe est rendu : {:?}",
        assembled.notices()
    );
    assert!(
        !assembled.notices().iter().any(|notice| notice.contains("w1")),
        "l'avis ne nomme jamais le contenu refusé : {:?}",
        assembled.notices()
    );
}

/// Scenario « un état persisté mal formé est ignoré avec un avis » (lot 9, G5) : la trace est
/// un message constant, sans champ — jamais le contenu persisté ni sa cause. Fonction pure
/// testée à part : aucun test n'installe de subscriber (`CON-6`).
#[cfg(feature = "workflow")]
#[test]
fn la_trace_du_contenu_refuse_est_fixe_et_sans_contenu() {
    assert_eq!(
        trace_delegation_state_ignored(),
        "delegation state ignored",
        "le message est celui du contrat"
    );
}
// ── Lot 9, run G-c, case G7 (`Must` (f)) : store décoré ──────────────────────────────────

/// Scenario « un tour sauvegarde les valeurs du pilote » (lot 9, G7) : un minuteur armé sur
/// le pilote est écrit dans l'état par le `save` du `TurnRunner` — le store décoré pose les
/// valeurs du pilote à **chaque** sauvegarde.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_tour_sauvegarde_les_valeurs_du_pilote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("ok"))])),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gc-minuteur").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    // Minuteur armé sur le pilote — assez loin dans le futur pour ne pas tirer pendant le
    // tour : le `save` du coureur doit le porter dans l'état persisté.
    let echeance = Timestamp::from_millis(deps.clock.now().as_millis() + 3_600_000);
    assembled
        .delegation
        .as_ref()
        .expect("le pilote est construit")
        .driver
        .timers()
        .add(::lymaille::Timer::deadline("t-gc", echeance))
        .expect("le minuteur s'arme");

    assembled.run_turn("bonjour").await.expect("le tour se joue");

    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let minuteurs = etat.timers();
    assert_eq!(
        minuteurs.len(),
        1,
        "l'état relu porte le minuteur armé : {minuteurs:?}"
    );
    assert_eq!(
        minuteurs[0]["id"],
        json!("t-gc"),
        "le minuteur relu est celui armé : {minuteurs:?}"
    );
}

/// Scenario « sans délégation, rien ne change » (lot 9, G7) : sans pilote, le store décoré
/// n'ajoute rien — l'état relu ne porte ni valeurs de délégation ni todo ; le tour a bien
/// eu lieu (historique).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn sans_dlegation_le_store_n_ajoute_rien() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("ok"))])),
        SpyFactory::new(),
    );
    // `delegation` reste `None` : pas de pilote, pas de modules.
    let session = SessionId::new("s-gc-sans-del").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble sans pilote");
    assert!(
        assembled.delegation.is_none(),
        "aucun pilote sans table de délégation"
    );
    assembled.run_turn("bonjour").await.expect("le tour se joue");

    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    assert!(
        etat.watchers().is_empty(),
        "aucun watcher n'est écrit : {:?}",
        etat.watchers()
    );
    assert!(
        etat.timers().is_empty(),
        "aucun minuteur n'est écrit : {:?}",
        etat.timers()
    );
    assert!(
        etat.run_handles().is_empty(),
        "aucun handle de run n'est écrit : {:?}",
        etat.run_handles()
    );
    assert!(
        etat.todo().is_empty(),
        "aucune todo n'est écrite : {:?}",
        etat.todo()
    );
    assert!(!etat.history().messages().is_empty(), "le tour a bien eu lieu");
}

/// Scenario « la todo survit d'un tour à l'autre » (lot 9, G7) : une tâche ajoutée par
/// `todo` pendant le premier tour est écrite dans l'état par le store décoré ; la session
/// réassemblée la relit (case G3) et le second tour la voit.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_todo_survit_d_un_tour_a_l_autre() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call("G_del::ajouter(\"tâche persistée\")")),
        Ok(final_text("fait")),
        Ok(pad_call("G_del::todos()")),
        Ok(final_text("vu")),
    ]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gc-todo-survit").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let mut premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    premier
        .run_turn("ajoute une tâche")
        .await
        .expect("le premier tour se joue");
    drop(premier);

    // L'état relu porte la tâche — c'est le store décoré qui l'a écrite au `save` du tour.
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let todo = etat.todo();
    assert_eq!(todo.len(), 1, "l'état relu porte la tâche ajoutée : {todo:?}");
    assert_eq!(
        todo[0]["text"],
        json!("tâche persistée"),
        "la tâche relu est celle ajoutée : {todo:?}"
    );

    // Réassemblage sur le même `SessionId`, comme le gestionnaire : le module `todo` relit
    // la liste de l'état (case G3) — le second tour la voit.
    let mut second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le réassemblage réussit");
    let pad = Scratchpad::new(second.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let relue = pad.run("G_del::todos()", &CancelHandle::new(), &env).await;
    assert_eq!(
        relue.text().trim(),
        "1",
        "la liste relue de l'état porte la tâche : {}",
        relue.text()
    );
    let _tour = second
        .run_turn("liste la todo")
        .await
        .expect("le second tour se joue");
}

/// Scenario « un secret dans une tâche ne ressort pas » (0.15.0, `./assemble.sdd`) : un **vrai
/// tour** ajoute une tâche contenant le jeton du tour — l'état persisté porte le texte masqué
/// (même masqueur que l'événement : clé du fournisseur et jeton du tour) et la route
/// d'historique le rend masqué aussi. La relecture ne rend jamais un secret que le direct
/// masquait.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_secret_dans_une_tache_ne_ressort_pas() {
    use tower::ServiceExt as _;
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_todo(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_todo"], &[]).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call("G_todo::ajouter(\"tâche avec s3cr3t-token\")")),
        Ok(final_text("fait")),
    ]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-0150-todo-masquee").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Un vrai tour : le provider scripte l'appel `rhai_pad` qui ajoute la tâche portant le
    // jeton du tour ; c'est le store décoré qui écrit la todo à chaque `save`.
    let mut assembled = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session,
        Some(Zeroizing::new(JETON_TEST.to_owned())),
        None,
    )
    .await
    .expect("la session Work s'assemble avec le jeton");
    assembled
        .run_turn("ajoute une tâche")
        .await
        .expect("le tour se joue");
    drop(assembled);

    // L'état persisté porte la tâche masquée — jamais le jeton.
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let todo = etat.todo();
    assert_eq!(todo.len(), 1, "l'état relu porte la tâche ajoutée : {todo:?}");
    assert!(
        !todo[0]["text"]
            .as_str()
            .is_some_and(|texte| texte.contains(JETON_TEST)),
        "l'état persisté ne porte jamais le jeton : {todo:?}"
    );
    assert_eq!(
        todo[0]["text"],
        json!("tâche avec *redacted secret*"),
        "le texte de la tâche est masqué au stockage : {todo:?}"
    );

    // La route d'historique rend la même todo masquée : elle relit l'état persisté (son
    // redactor de chemin est vide — le masquage vient du stockage, pas de la route).
    let gestionnaire = SessionManager::new(ManagerDeps {
        assemble: deps_with(
            db.clone(),
            Arc::new(ScriptedProvider::new(Vec::new())),
            SpyFactory::new(),
        ),
        gate: ::lymaille::TurnGate::new(),
        turn_lock: None,
        limits: Limits::default(),
    });
    let app = crate::lymaille::http::conversations_router(gestionnaire)
        .with_state(crate::lymaille::http::routes::fix::test_state(db.clone()));
    let jeton_http = crate::lymaille::http::routes::fix::token_for(&db, "alice").await;
    let requete = axum::http::Request::builder()
        .method(axum::http::Method::GET)
        .uri(format!(
            "/api/v1/lymaille/conversations/{}/history",
            session.as_str()
        ))
        .header(axum::http::header::AUTHORIZATION, format!("Bearer {jeton_http}"))
        .body(axum::body::Body::empty())
        .expect("la requête d'historique est valide");
    let reponse = app.oneshot(requete).await.expect("la route d'historique répond");
    assert_eq!(
        reponse.status(),
        axum::http::StatusCode::OK,
        "la route d'historique répond 200"
    );
    let octets = axum::body::to_bytes(reponse.into_body(), usize::MAX)
        .await
        .expect("le corps de l'historique se lit");
    let corps: serde_json::Value = serde_json::from_slice(&octets).expect("l'historique est du JSON");
    let todo_http = corps["todo"].as_array().expect("la réponse porte la todo");
    assert_eq!(todo_http.len(), 1, "la route rend la tâche persistée : {corps}");
    assert!(
        !todo_http[0]["text"]
            .as_str()
            .is_some_and(|texte| texte.contains(JETON_TEST)),
        "la route d'historique ne rend jamais le jeton : {corps}"
    );
    assert_eq!(
        todo_http[0]["text"],
        json!("tâche avec *redacted secret*"),
        "la route d'historique rend le texte masqué : {corps}"
    );
}
// ── Lot 9, run G-c, case G6 (`Must` (g)) : tour automatique ──────────────────────────────

/// Scenario « un tour automatique retire un rôle forward sans jeton » (lot 9, G6) : un rôle
/// **requis** en auth `forward`, sans jeton fourni par l'hôte — `assemble_auto_session`
/// réussit sans le rôle (avis sans nom, toolset omis à sa raison fixe, aucun connecteur),
/// `assemble_session` sans jeton échoue comme avant.
#[tokio::test(flavor = "multi_thread")]
async fn un_tour_automatique_retire_un_role_forward_sans_jeton() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_sandbox", &[("sandbox", true)]).await;
    put_active_toolset(&db, &toolset("G_type", "1.0.0", Some("T_sandbox")), None).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_sandbox", "fn sandbox_ping() { 1 }", &["sandbox"]),
        None,
    )
    .await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "srv_sandbox",
        "http://espion.invalid/sandbox",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_type", "G_sandbox"],
        &[("sandbox", "srv_sandbox")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-gc-auto").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Tour automatique : le rôle requis est retiré, l'assemblage réussit.
    let assembled = assemble_auto_session(&deps, &alice, SessionKind::Work, "dev", &session, None)
        .await
        .expect("en tour automatique, un forward sans jeton retire le rôle au lieu d'échouer");
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice == ROLE_FORWARD_OMIS),
        "l'avis du rôle retiré est le texte fixe, sans nom : {:?}",
        assembled.notices()
    );
    assert!(
        assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted")
                && notice.contains("G_sandbox")
                && notice.contains("a dependency is not available")),
        "le toolset qui dépend du rôle est omis à sa raison fixe : {:?}",
        assembled.notices()
    );
    assert_eq!(
        spy.calls(),
        0,
        "le refus d'auth précède toute création de connecteur"
    );

    // Surface humaine : le même rôle requis échoue comme avant.
    let refus = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("un forward requis sans jeton échoue en surface humaine");
    assert!(
        matches!(&refus, LymailleError::Forbidden(message)
                if message == "forward auth needs an interactive session"),
        "la phrase fixe de `build_auth` : {refus:?}"
    );
}

/// `Must` (g) : « tout autre refus suit la politique habituelle » (trou de mutation signalé par la
/// validation du run G-c).
#[tokio::test(flavor = "multi_thread")]
async fn en_tour_automatique_un_autre_refus_reste_fatal() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_p", &[("sandbox", true)]).await;
    put_active_toolset(&db, &toolset("G_p", "1.0.0", Some("T_p")), None).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    // Rôle requis sur un serveur interdit à l'appelant : seul le refus « forward sans jeton »
    // retire un rôle (`assemble.sdd`, `Must` (g)).
    inserer_serveur(&db, "srv_p", "http://espion.invalid/p", "none", json!(["ops"])).await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_p"],
        &[("sandbox", "srv_p")],
    )
    .await;
    let spy = SpyFactory::new();
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        spy.clone(),
    );
    let session = SessionId::new("s-sonde").expect("id");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let r = assemble_auto_session(&deps, &alice, SessionKind::Work, "dev", &session, None).await;
    assert!(
        matches!(&r, Err(LymailleError::Forbidden(m)) if m == "mcp server unavailable"),
        "un rôle requis refusé pour une autre raison fait toujours échouer le tour automatique"
    );
}

/// Scenario « un tour automatique monte un rôle forward que l'hôte fournit » (lot 9, G6) :
/// le même rôle requis, un hôte dont `forward_token` rend un jeton — le rôle est monté, son
/// jeton n'atteint que ce serveur ; les traces du retrait sont des messages fixes prouvés à
/// part (fonction pure, `CON-6`).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_tour_automatique_monte_un_role_forward_que_lhote_fournit() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_sandbox2", &[("sandbox", true)]).await;
    put_active_toolset(&db, &toolset("G_type2", "1.0.0", Some("T_sandbox2")), None).await;
    put_active_toolset(
        &db,
        &toolset_depends("G_sandbox2", "fn sandbox_ping() { 1 }", &["sandbox"]),
        None,
    )
    .await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    inserer_serveur(
        &db,
        "srv_sandbox",
        "http://espion.invalid/sandbox",
        "forward",
        json!(["all"]),
    )
    .await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_type2", "G_sandbox2"],
        &[("sandbox", "srv_sandbox")],
    )
    .await;
    let files = Arc::new(FileFactory::default());
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        files.clone(),
    );
    deps.host = Some(Arc::new(HoteJetton {
        rendu: Some("jeton-hote-auto".to_owned()),
    }));
    let session = SessionId::new("s-gc-auto-hote").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    let assembled = assemble_auto_session(&deps, &alice, SessionKind::Work, "dev", &session, None)
        .await
        .expect("le rôle forward au jeton de l'hôte est monté en tour automatique");
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("toolset omitted")),
        "le toolset qui dépend du rôle monté s'assemble : {:?}",
        assembled.notices()
    );
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice == ROLE_FORWARD_OMIS),
        "le rôle est monté, pas retiré"
    );
    // Le jeton n'atteint que ce serveur : un seul connecteur, celui de `srv_sandbox`.
    let urls: Vec<String> = files
        .files
        .lock()
        .expect("verrou des files")
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        urls,
        ["http://espion.invalid/sandbox".to_owned()],
        "le jeton de l'hôte n'atteint que le serveur du rôle"
    );
}

/// Scenario « un tour automatique retire un rôle forward sans jeton » (lot 9, G6) : la trace
/// du rôle retiré est un message constant, sans champ — jamais le rôle, le serveur, le sujet
/// ni la tâche. Fonction pure testée à part : aucun test n'installe de subscriber (`CON-6`).
#[test]
fn la_trace_du_role_retire_est_fixe_et_sans_nom() {
    assert_eq!(
        trace_role_dropped(),
        "mcp role dropped: forward auth has no token",
        "le message est celui du contrat"
    );
}

// ── Lot 9, run G-d, case G10 (`Must` amendé du 2026-12-07 (e1), (e2)) ────────────────────

/// Les valeurs de délégation d'un état persisté (lot 9, run G-d, case G10) : la fixture pose
/// cet état **avant** l'assemblage.
#[cfg(feature = "workflow")]
struct ValeursDelegation {
    watchers: Vec<serde_json::Value>,
    timers: Vec<serde_json::Value>,
    run_handles: Vec<serde_json::Value>,
    todo: Vec<serde_json::Value>,
}

/// État de session persisté portant les valeurs de délégation données (lot 9, run G-d,
/// case G10).
#[cfg(feature = "workflow")]
async fn inserer_session_avec_valeurs(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
    context: &str,
    kind: SessionKind,
    valeurs: ValeursDelegation,
) {
    let stores = LymailleStores::new(deps.db.clone(), caller.subject.clone());
    let mut state = SessionState::new(
        session.clone(),
        AgentRef::new("dev", "empreinte"),
        context,
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(kind);
    state.set_watchers(valeurs.watchers);
    state.set_timers(valeurs.timers);
    state.set_run_handles(valeurs.run_handles);
    state.set_todo(valeurs.todo);
    stores
        .sessions()
        .save(&state)
        .await
        .expect("etat de session sauve");
}

/// Insertion d'une session portant uniquement les watchers donnés comme valeurs de délégation
/// (minuteurs, handles de runs et todo vides) — fixture des `Scenario` « état refusé » (G10).
#[cfg(feature = "workflow")]
async fn inserer_session_watchers(
    deps: &AssembleDeps,
    caller: &CallerPrincipal,
    session: &SessionId,
    watchers: Vec<serde_json::Value>,
) {
    inserer_session_avec_valeurs(
        deps,
        caller,
        session,
        "moncontexte",
        SessionKind::Work,
        ValeursDelegation {
            watchers,
            timers: Vec::new(),
            run_handles: Vec::new(),
            todo: Vec::new(),
        },
    )
    .await;
}

/// Les valeurs persistées d'un minuteur armé loin dans le futur (lot 9, run G-d, case G10) :
/// la forme que `TimerSource::to_values` rend et que la restauration relit sans tirer.
#[cfg(feature = "workflow")]
fn timer_vers_persistance(id: &str, now: Timestamp) -> Vec<serde_json::Value> {
    let timers = TimerSource::new();
    timers
        .add(::lymaille::Timer::deadline(
            id,
            Timestamp::from_millis(now.as_millis() + 3_600_000),
        ))
        .expect("le minuteur s'arme");
    timers.to_values()
}

/// Le handle JSON d'un run de `subagent` dans `session` (lot 9, run G-d, case G10) : la forme
/// que `RunRegistry::records` rend et que `DelegationDriver::restore` relit.
#[cfg(feature = "workflow")]
fn handle_de_run(session: &SessionId, subagent: &str) -> serde_json::Value {
    json!({
        "run": format!("run-orphelin-{subagent}"),
        "subagent": subagent,
        "session": session.as_str(),
    })
}

/// Relit l'état persisté de la session (helper des Scenario du lot 9, run G-d).
#[cfg(feature = "workflow")]
async fn etat_persiste(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    session: &SessionId,
) -> SessionState {
    LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté")
}

/// Fixture des Scenario du lot 9, run G-d : catalogue, compte `alice`, toolsets `G_ping` et
/// `G_del`, contexte `moncontexte`, agent `dev` et son sous-agent `reviewer` à schéma de
/// sortie, deps sur le provider donné, table des pilotes. Chaque test insère ensuite sa
/// propre session.
#[cfg(feature = "workflow")]
async fn fixture_gd(provider: Arc<ScriptedProvider>) -> (DatabaseConnection, CallerPrincipal, AssembleDeps) {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(db.clone(), provider, SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    (db, alice, deps)
}

/// Scenario « un run orphelin est écarté sans perdre les watchers » (lot 9, G10, `Must`
/// (e1)) : un état persisté portant un watcher, un minuteur et un handle de run d'un
/// sous-agent que la définition ne déclare plus — l'assemblage écarte le handle d'une copie
/// de l'état (UN avis fixe, sans nom), restaure watchers et minuteurs normalement, et le
/// tour suivant ne perd pas les valeurs du pilote.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_run_orphelin_est_ecarte_sans_perdre_les_watchers() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("ok"))])),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gd-orphelin").expect("identifiant de session de test");
    inserer_session_avec_valeurs(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        ValeursDelegation {
            watchers: watcher_vers_persistance("w1"),
            timers: timer_vers_persistance("t-orph", deps.clock.now()),
            run_handles: vec![handle_de_run(&session, "fantome")],
            todo: Vec::new(),
        },
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert_eq!(
        ids_des_watchers(pilote),
        ["w1".to_owned()],
        "le watcher est restauré malgré le run orphelin écarté"
    );
    assert_eq!(
        pilote.driver.timers().to_values().len(),
        1,
        "le minuteur est restauré : {:?}",
        pilote.driver.timers().to_values()
    );
    assert_eq!(
        pilote.driver.values().run_handles,
        Some(Vec::new()),
        "aucun run ne reste dans le pilote : le handle orphelin est écarté"
    );
    assert_eq!(
        assembled
            .notices()
            .iter()
            .filter(|notice| *notice == "sub-agent run discarded")
            .count(),
        1,
        "l'avis fixe est rendu une seule fois : {:?}",
        assembled.notices()
    );
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice.contains("fantome")),
        "l'avis ne nomme jamais le sous-agent : {:?}",
        assembled.notices()
    );

    // Un tour est joué : le `save` du coureur réécrit les valeurs du pilote — le watcher et
    // le minuteur survivent au tour.
    let mut assembled = assembled;
    assembled.run_turn("bonjour").await.expect("le tour se joue");
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    assert_eq!(
        etat.watchers().len(),
        1,
        "l'état sauvegardé porte toujours le watcher : {:?}",
        etat.watchers()
    );
    assert_eq!(
        etat.timers().len(),
        1,
        "l'état sauvegardé porte toujours le minuteur : {:?}",
        etat.timers()
    );
}

/// Scenario « un état refusé n'est pas écrasé » (lot 9, G10, `Must` (e2)) : un état portant
/// un watcher valide et un watcher mal formé refuse la restauration — l'entrée est marquée
/// « état préservé » et deux tours ne réécrivent **rien** : les valeurs d'origine sont relues
/// à l'identique. Un état sain d'une autre session est écrit normalement.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_etat_refuse_n_est_pas_ecrase() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![
            Ok(final_text("ok")),
            Ok(final_text("ok")),
        ])),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gd-refuse").expect("identifiant de session de test");
    let bon = watcher_vers_persistance("w1")
        .first()
        .cloned()
        .expect("le watcher de fixture se sérialise");
    let original = vec![bon, json!({"id": "w2"})];
    inserer_session_watchers(&deps, &alice, &session, original.clone()).await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un contenu refusé n'échoue pas l'assemblage");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert!(
        ids_des_watchers(pilote).is_empty(),
        "le pilote est vide : {:?}",
        ids_des_watchers(pilote)
    );
    assert!(
        assembled.notices().contains(&DELEGATION_STATE_IGNORED.to_owned()),
        "l'avis fixe est rendu : {:?}",
        assembled.notices()
    );
    drop(assembled);

    // Deux tours : l'état en base reste intact (l'entrée est « état préservé »).
    for tour in ["premier", "second"] {
        let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
            .await
            .expect("la session se réassemble");
        assembled.run_turn(tour).await.expect("le tour se joue");
    }
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    assert_eq!(
        etat.watchers(),
        original.as_slice(),
        "l'état relu porte toujours les deux valeurs d'origine : {:?}",
        etat.watchers()
    );

    // Un état sain d'une **autre** session est écrit normalement : son watcher, restauré,
    // est réécrit par le `save` du tour (cet état n'est pas « préservé »).
    let saine = SessionId::new("s-gd-refuse-saine").expect("identifiant de session de test");
    let watcher_sain = watcher_vers_persistance("w-saine");
    inserer_session_watchers(&deps, &alice, &saine, watcher_sain.clone()).await;
    let mut autre = assemble_session(&deps, &alice, SessionKind::Work, "dev", &saine, None, None)
        .await
        .expect("l'autre session s'assemble");
    autre.run_turn("bonjour").await.expect("le tour se joue");
    let etat_sain = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&saine)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    assert_eq!(
        etat_sain.watchers(),
        watcher_sain.as_slice(),
        "l'état sain de l'autre session est écrit normalement : {:?}",
        etat_sain.watchers()
    );
}
/// Scenario « une todo illisible n'est remplacée que par une tâche neuve » (lot 9, run G-d,
/// case G10, `Must` (e2), amendement du 2026-12-07) : un état dont la todo est illisible et
/// qui porte une délégation saine. Chaque assemblage fondé sur la todo illisible rend l'avis
/// « todo list ignored » ; après un premier tour qui ne touche pas à la todo, l'état porte la
/// todo d'origine ; après un second tour qui y ajoute une tâche, il porte la seule tâche
/// neuve — la todo illisible est remplacée — et l'assemblage suivant ne rend plus l'avis.
/// Watchers et minuteurs sont écrits normalement (la délégation est saine).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_todo_illisible_n_est_remplacee_que_par_une_tache_neuve() {
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("ok")),
        Ok(pad_call("G_del::ajouter(\"tâche neuve\")")),
        Ok(final_text("fait")),
    ]));
    let (db, alice, deps) = fixture_gd(provider).await;
    let session = SessionId::new("s-gd-todo-remplacee").expect("identifiant de session de test");
    let todo_originale = vec![json!({"id": "pas-un-id", "text": "tache", "status": "pending"})];
    let watchers = watcher_vers_persistance("w1");
    let timers = timer_vers_persistance("t1", deps.clock.now());
    inserer_session_avec_valeurs(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        ValeursDelegation {
            watchers: watchers.clone(),
            timers: timers.clone(),
            run_handles: Vec::new(),
            todo: todo_originale.clone(),
        },
    )
    .await;

    // Premier assemblage : la todo illisible donne une liste vide et l'avis fixe.
    let mut premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    assert!(
        premier.notices().iter().any(|notice| notice == TODO_LIST_IGNORED),
        "l'avis fixe accompagne la liste neuve : {:?}",
        premier.notices()
    );
    premier
        .run_turn("bonjour")
        .await
        .expect("le premier tour se joue");
    drop(premier);

    // Après le premier tour (la todo n'est pas touchée) : l'état porte la todo d'origine —
    // watchers et minuteurs, eux, sont écrits normalement.
    let etat = etat_persiste(&db, &alice, &session).await;
    assert_eq!(
        etat.todo(),
        todo_originale.as_slice(),
        "l'état relu porte la todo d'origine : {:?}",
        etat.todo()
    );
    assert_eq!(
        etat.watchers(),
        watchers.as_slice(),
        "les watchers sont écrits normalement : {:?}",
        etat.watchers()
    );
    assert_eq!(
        etat.timers().len(),
        1,
        "le minuteur est écrit normalement : {:?}",
        etat.timers()
    );

    // Second assemblage : la todo est toujours illisible — l'avis est rendu à nouveau.
    let mut second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    assert!(
        second.notices().iter().any(|notice| notice == TODO_LIST_IGNORED),
        "l'avis fixe est rendu à chaque assemblage fondé sur la todo illisible : {:?}",
        second.notices()
    );
    second
        .run_turn("ajoute une tâche")
        .await
        .expect("le second tour se joue");
    drop(second);

    // Après le second tour : la liste neuve remplace la todo illisible — la seule tâche neuve.
    let etat = etat_persiste(&db, &alice, &session).await;
    let todo = etat.todo();
    assert_eq!(todo.len(), 1, "l'état porte la seule tâche neuve : {todo:?}");
    assert_eq!(
        todo[0]["text"],
        json!("tâche neuve"),
        "la tâche relu est celle ajoutée : {todo:?}"
    );
    assert_eq!(
        todo[0]["status"],
        json!("pending"),
        "la tâche neuve est `pending` : {todo:?}"
    );

    // L'assemblage suivant ne rend plus l'avis : la todo relue est saine.
    let troisieme = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    assert!(
        !troisieme
            .notices()
            .iter()
            .any(|notice| notice == TODO_LIST_IGNORED),
        "l'assemblage suivant ne rend plus l'avis : {:?}",
        troisieme.notices()
    );
}

/// Reassemblage du Scenario « une définition d'agent modifiée ne reconstruit pas le registre » :
/// le pilote est le même (`Arc`), l'avis fixe est rendu, aucun registre reconstruit.
#[cfg(feature = "workflow")]
async fn reassemblage_registre_fige(
    deps: &AssembleDeps,
    alice: &CallerPrincipal,
    session: &SessionId,
    pilote: &Arc<SessionDelegation>,
    tour: &str,
) {
    let suivi = assemble_session(deps, alice, SessionKind::Work, "dev", session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote_suivi = suivi.delegation.clone().expect("le pilote est retrouvé");
    assert!(
        Arc::ptr_eq(pilote, &pilote_suivi),
        "le pilote est le même ({tour}) : aucun registre reconstruit"
    );
    assert!(
        suivi
            .notices()
            .iter()
            .any(|notice| notice == SUBAGENT_LIST_INCHANGED),
        "l'avis fixe est rendu ({tour}) : {:?}",
        suivi.notices()
    );
}

/// Scenario « une définition d'agent modifiée ne reconstruit pas le registre » (lot 9, run
/// G-d, case G8, `Must` (h), amendement du 2026-12-07) : un pilote en mémoire, la définition
/// change (un sous-agent de plus) — les assemblages suivants rendent le **même** pilote (`Arc`
/// identique) avec l'avis fixe « sub-agent list unchanged until the session is reloaded » à
/// chacun ; le sous-agent ajouté n'est pas lançable ; sans changement de définition, aucun
/// avis ; après `forget`, l'assemblage suivant construit un pilote qui le déclare.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn une_definition_modifiee_ne_reconstruit_pas_le_registre() {
    let (db, alice, deps) = fixture_gd(Arc::new(ScriptedProvider::new(Vec::new()))).await;
    let table = deps.delegation.clone().expect("la table des pilotes est posée");
    let session = SessionId::new("s-gd-registre-fige").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Premier assemblage : le pilote est construit sur la définition courante.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = premier.delegation.clone().expect("le pilote est construit");
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let pad = Scratchpad::new(premier.engine());
    let declares = pad.run("G_del::agents()", &CancelHandle::new(), &env).await;
    assert_eq!(
        declares.text().trim(),
        "1",
        "le pilote déclare le sous-agent de la définition : {}",
        declares.text()
    );

    // La définition change : un sous-agent de plus.
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer", "revue"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("revue", json!({"type": "object"})),
    )
    .await;

    // Deux assemblages suivants : le même pilote (`Arc` identique) à chacun, l'avis fixe à
    // chacun, et le sous-agent ajouté n'est pas lançable (registre figé).
    for tour in ["premier réassemblage", "second réassemblage"] {
        reassemblage_registre_fige(&deps, &alice, &session, &pilote, tour).await;
    }
    let troisieme = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pad = Scratchpad::new(troisieme.engine());
    let lance = pad
        .run(
            "G_del::lancer_nom(\"revue\", \"inspecter\")",
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(lance.status(), RunStatus::Failed(_))
            && lance.text().contains("not declared by the main agent"),
        "le sous-agent ajouté n'est pas lançable : le registre est figé, à sa raison — {}",
        lance.text()
    );

    // Sans changement de définition : aucun avis.
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    let sans_changement = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    assert!(
        Arc::ptr_eq(
            &pilote,
            &sans_changement
                .delegation
                .clone()
                .expect("le pilote est retrouvé")
        ),
        "le pilote est toujours le même"
    );
    assert!(
        !sans_changement
            .notices()
            .iter()
            .any(|notice| notice == SUBAGENT_LIST_INCHANGED),
        "sans changement de définition, aucun avis : {:?}",
        sans_changement.notices()
    );

    // La définition change de nouveau, puis `forget` : l'assemblage suivant construit un
    // pilote qui déclare le sous-agent ajouté.
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer", "revue"])).await;
    assert!(table.forget(&session), "la session portait un pilote");
    let apres = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let pilote_apres = apres.delegation.clone().expect("un pilote est construit");
    assert!(
        !Arc::ptr_eq(&pilote, &pilote_apres),
        "après forget, le pilote est un nouveau"
    );
    let pad = Scratchpad::new(apres.engine());
    let lance = pad
        .run(
            "G_del::lancer_nom(\"revue\", \"inspecter\")",
            &CancelHandle::new(),
            &env,
        )
        .await;
    assert!(
        matches!(lance.status(), RunStatus::Ok),
        "après forget, le pilote neuf déclare le sous-agent ajouté : {}",
        lance.text()
    );
    assert!(
        Arc::ptr_eq(
            &table.get(&session).expect("la session porte un pilote"),
            &pilote_apres
        ),
        "la table porte le pilote neuf"
    );
}

/// Mutation « le pilote existant propage l'échec de déclaration » (lot 9, run G-d, reprise E1,
/// `Must` (h)) : le toolset actif du contexte exige un type que le catalogue ne porte pas —
/// `delegable_subagents` rend `Incompatible` (trou `UnknownType`) ; le pilote existant n'est
/// pas reconstruit, l'échec ne fait pas échouer l'assemblage et aucun avis n'est rendu.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_type_inconnu_ne_casse_pas_le_registre_fige() {
    use sea_orm::sea_query::ExprTrait as _;
    let (db, alice, deps) = fixture_gd(Arc::new(ScriptedProvider::new(Vec::new()))).await;
    let session = SessionId::new("s-gd-type-inconnu").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Premier assemblage : le pilote est construit sur la définition et les toolsets courants.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = premier.delegation.clone().expect("le pilote est construit");

    // Le toolset actif G_del exige maintenant un type que le catalogue ne porte pas :
    // `delegable_subagents` échoue (`Incompatible`, trou `UnknownType`). La ligne active est
    // mise à jour en place — `toolset_id` est unique au catalogue.
    let modifie = toolset("G_del", "1.0.0", Some("type-inexistant"))
        .with_dependency("delegate".to_owned())
        .expect("la dépendance delegate est acceptée")
        .with_dependency("todo".to_owned())
        .expect("la dépendance todo est acceptée");
    let actif = serde_json::to_value(&modifie).expect("l'actif se sérialise");
    let mut update = sea_orm::sea_query::Query::update();
    update
        .table(sea_orm::sea_query::Alias::new("miryad_lymaille_catalog_toolsets"))
        .value(
            sea_orm::sea_query::Alias::new("active"),
            sea_orm::sea_query::Expr::val(actif),
        );
    update.and_where(sea_orm::sea_query::Expr::col(sea_orm::sea_query::Alias::new("toolset_id")).eq("G_del"));
    db.execute(&update)
        .await
        .expect("la ligne active de G_del est mise à jour");

    // L'assemblage suivant : le pilote existant est rendu tel quel, sans avis.
    let suivi = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'échec de déclaration ne fait pas échouer l'assemblage");
    let rendu = suivi.delegation.clone().expect("le pilote est retrouvé");
    assert!(
        Arc::ptr_eq(&pilote, &rendu),
        "le pilote existant est rendu tel quel"
    );
    assert!(
        !suivi
            .notices()
            .iter()
            .any(|notice| notice == SUBAGENT_LIST_INCHANGED)
            && !suivi
                .notices()
                .iter()
                .any(|notice| notice == SOUS_AGENT_NON_DELEGABLE),
        "aucun avis du chemin du pilote existant n'est rendu : {:?}",
        suivi.notices()
    );
}

/// Mutation « le pilote existant répète les avis de non-délégation » (lot 9, run G-d, reprise
/// E1, `Must` (h)) : la définition ajoute un sous-agent **sans schéma de sortie** —
/// `declare_subagents` produit l'avis « sub-agent not delegable » mais les déclarés ne changent
/// pas : l'empreinte est égale, le pilote existant est rendu tel quel et **sans** avis.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_sous_agent_sans_schema_ne_remplit_pas_le_registre_fige() {
    let (db, alice, deps) = fixture_gd(Arc::new(ScriptedProvider::new(Vec::new()))).await;
    let session = SessionId::new("s-gd-sans-schema").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Premier assemblage : le pilote est construit sur la définition courante.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session Work s'assemble");
    let pilote = premier.delegation.clone().expect("le pilote est construit");

    // La définition ajoute un sous-agent sans schéma de sortie : il n'est pas déclarable, mais
    // les sous-agents déclarés ne changent pas.
    put_agent(
        &db,
        &alice,
        &AgentDefinition::new("bruit".to_owned(), AgentKind::Sub, "le prompt".to_owned()),
    )
    .await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer", "bruit"])).await;

    let suivi = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    let rendu = suivi.delegation.clone().expect("le pilote est retrouvé");
    assert!(
        Arc::ptr_eq(&pilote, &rendu),
        "le pilote existant est rendu tel quel"
    );
    assert!(
        !suivi
            .notices()
            .iter()
            .any(|notice| notice == SOUS_AGENT_NON_DELEGABLE),
        "l'avis « sub-agent not delegable » n'est pas répété : {:?}",
        suivi.notices()
    );
    assert!(
        !suivi
            .notices()
            .iter()
            .any(|notice| notice == SUBAGENT_LIST_INCHANGED),
        "l'empreinte des déclarés est égale : aucun avis « liste inchangée » — {:?}",
        suivi.notices()
    );
}

/// Mutation « filtrer aussi l'illisible » (lot 9, run G-d, reprise E1, `Must` (e1)) : un
/// handle de run **illisible** n'est pas écarté par le filtre des orphelins — il fait refuser
/// la restauration comme tout contenu mal formé : avis « delegation state ignored », pilote
/// vide, et l'état préservé (watcher et handle d'origine relus à l'identique après un tour).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_handle_de_run_illisible_fait_refuser_la_restoration() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(vec![Ok(final_text("ok"))])),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gd-handle-illisible").expect("identifiant de session de test");
    let watchers = watcher_vers_persistance("w1");
    // Un handle de run dont la forme ne se lit pas : ni `subagent` ni `session`.
    let handle_illisible = json!({"run": "r1"});
    inserer_session_avec_valeurs(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        ValeursDelegation {
            watchers: watchers.clone(),
            timers: Vec::new(),
            run_handles: vec![handle_illisible.clone()],
            todo: Vec::new(),
        },
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un contenu illisible n'échoue pas l'assemblage");
    let pilote = assembled.delegation.as_ref().expect("le pilote est construit");
    assert!(
        ids_des_watchers(pilote).is_empty(),
        "le pilote est vide : la restauration a été refusée — {:?}",
        ids_des_watchers(pilote)
    );
    assert!(
        assembled.notices().contains(&DELEGATION_STATE_IGNORED.to_owned()),
        "l'avis « delegation state ignored » est rendu : {:?}",
        assembled.notices()
    );
    assert!(
        !assembled
            .notices()
            .iter()
            .any(|notice| notice == SUB_AGENT_RUN_DISCARDED),
        "le handle illisible n'est pas un orphelin écarté : {:?}",
        assembled.notices()
    );
    drop(assembled);

    // Un tour : l'entrée est « état préservé » — les valeurs d'origine demeurent.
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    assembled.run_turn("bonjour").await.expect("le tour se joue");
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let watchers_relus = etat.watchers();
    assert_eq!(
        watchers_relus.len(),
        1,
        "le watcher d'origine est préservé : {watchers_relus:?}"
    );
    assert_eq!(
        watchers_relus[0], watchers[0],
        "le watcher d'origine est préservé à l'identique"
    );
    let handles = etat.run_handles();
    assert_eq!(
        handles.len(),
        1,
        "le handle illisible d'origine est préservé : {handles:?}"
    );
    assert_eq!(
        handles[0], handle_illisible,
        "le handle est préservé à l'identique"
    );
}

/// Mutation « `preserve_state` bloque aussi la todo » (lot 9, run G-d, reprise E2, `Must` (e2)) :
/// un état **refusé** (watcher mal formé) qui porte une todo **saine** — la todo reste écrite :
/// le tour qui y ajoute une tâche la voit au store (tâche d'origine puis tâche neuve), alors
/// que les watchers du pilote refusé ne sont pas réécrits (état préservé).
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn un_etat_refuse_ecrit_la_todo_saine() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_delegation(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        &db,
        &alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call("G_del::ajouter(\"tâche ajoutée\")")),
        Ok(final_text("fait")),
    ]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gd-refuse-todo-saine").expect("identifiant de session de test");
    // Un watcher mal formé refuse la restauration ; la todo, saine, porte une tâche.
    let watcher_malforme = json!({"id": "w2"});
    let todo_saine = vec![json!({"id": 1, "text": "tâche d'origine", "status": "pending"})];
    inserer_session_avec_valeurs(
        &deps,
        &alice,
        &session,
        "moncontexte",
        SessionKind::Work,
        ValeursDelegation {
            watchers: vec![watcher_malforme.clone()],
            timers: Vec::new(),
            run_handles: Vec::new(),
            todo: todo_saine.clone(),
        },
    )
    .await;

    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("un contenu refusé n'échoue pas l'assemblage");
    assert!(
        assembled.notices().contains(&DELEGATION_STATE_IGNORED.to_owned()),
        "la restauration est refusée : {:?}",
        assembled.notices()
    );
    drop(assembled);

    // Le tour ajoute une tâche par le module `todo` : sous « état préservé », la todo reste
    // écrite — le store porte la tâche d'origine puis la tâche neuve.
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session se réassemble");
    assembled
        .run_turn("ajoute une tâche")
        .await
        .expect("le tour se joue");
    let etat = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(&session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    let todo = etat.todo();
    assert_eq!(todo.len(), 2, "la todo écrite porte les deux tâches : {todo:?}");
    assert_eq!(
        todo[0]["text"],
        json!("tâche d'origine"),
        "la tâche d'origine est conservée : {todo:?}"
    );
    assert_eq!(
        todo[1]["text"],
        json!("tâche ajoutée"),
        "la tâche du tour est écrite : {todo:?}"
    );
    // Les watchers du pilote refusé ne sont pas réécrits : l'état préservé.
    let watchers = etat.watchers();
    assert_eq!(
        watchers.len(),
        1,
        "le watcher mal formé d'origine est préservé : {watchers:?}"
    );
    assert_eq!(
        watchers[0], watcher_malforme,
        "le watcher mal formé est préservé à l'identique"
    );
}

// ── Lot 9, run G-d, reprise G-d (case G11, amendement 2026-12-08) ─────────────────────────

/// Run retenu à une porte déterministe — le patron de `GatedInference` de
/// `./../driver/launcher.rs`, privé à ce module : au premier appel il signale `started`,
/// puis attend `release` avant de répondre par le provider scripté. Le test lit le registre
/// tant que le run est retenu (`records()`), puis le relâche.
#[cfg(feature = "workflow")]
struct PorteRun {
    provider: Arc<ScriptedProvider>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::DynInference for PorteRun {
    fn complete_dyn(
        &self,
        request: InferenceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
        Box::pin(async move {
            self.started.notify_one();
            self.release.notified().await;
            let inner: Arc<dyn crate::workflow::subagent_step::DynInference> = self.provider.clone();
            inner.complete_dyn(request).await
        })
    }

    fn stream_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        Box::pin(async move {
            self.started.notify_one();
            self.release.notified().await;
            let inner: Arc<dyn crate::workflow::subagent_step::DynInference> = self.provider.clone();
            inner.stream_dyn(request, fragments).await
        })
    }

    fn stream_events_dyn<'a>(
        &'a self,
        request: InferenceRequest,
        fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
    ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
        Box::pin(async move {
            self.started.notify_one();
            self.release.notified().await;
            let inner: Arc<dyn crate::workflow::subagent_step::DynInference> = self.provider.clone();
            inner.stream_events_dyn(request, fragments).await
        })
    }
}

#[cfg(feature = "workflow")]
impl crate::workflow::subagent_step::InferenceFactory for PorteRun {
    fn make(
        &self,
        _address: String,
        _api_key: Option<String>,
    ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
        Arc::new(PorteRun {
            provider: Arc::clone(&self.provider),
            started: Arc::clone(&self.started),
            release: Arc::clone(&self.release),
        })
    }
}

/// Le step de la table des pilotes porté sur la run à porte (même patron que [`table_step_sur`],
/// mais la fabrique est celle de la porte).
#[cfg(feature = "workflow")]
fn step_avec_porte(db: DatabaseConnection, porte: PorteRun) -> Arc<SubagentStep> {
    let step = SubagentStep::with_inference(
        SubagentDeps {
            db,
            secrets: Arc::new(FixedSecret("cle-fixe")),
            registry: Arc::new(ResourceRegistry::new()),
            host: None,
            upstream: Arc::default(),
            #[cfg(feature = "embedding")]
            embedding: None,
        },
        Arc::new(porte),
    );
    Arc::new(step)
}

/// Une ancienne session de sous-agent persistée sous `<session>-run-1` avec un historique
/// reconnaissable (le marqueur) : l'état que `restore_or_new` du step trouverait si le
/// registre dérivait la session du run de la session cliente.
#[cfg(feature = "workflow")]
async fn inserer_ancienne_session_de_run(
    deps: &AssembleDeps,
    alice: &CallerPrincipal,
    session: &SessionId,
    marqueur: &str,
) -> SessionId {
    let ancienne = SessionId::new(format!("{session}-run-1")).expect("un identifiant non vide est valide");
    let brut = SessionState::new(
        ancienne.clone(),
        AgentRef::new("reviewer", "empreinte-ancienne"),
        "moncontexte",
        BTreeMap::new(),
        deps.clock.now(),
    )
    .with_kind(SessionKind::Sub);
    let texte = brut.to_json().expect("l'état se sérialise");
    let mut document: serde_json::Value = serde_json::from_str(&texte).expect("le document se relit");
    document["history"] = json!([{ "role": "user", "content": marqueur }]);
    let etat = SessionState::from_json(&serde_json::to_string(&document).expect("le document se réécrit"))
        .expect("l'état porteur de l'historique se relit");
    LymailleStores::new(deps.db.clone(), alice.subject.clone())
        .sessions()
        .save(&etat)
        .await
        .expect("l'ancienne session de run est persistée");
    ancienne
}

/// Le catalogue des deux `Scenario` de la case G11 : toolsets, contexte, l'agent `dev`
/// délégant et le sous-agent `reviewer` avec schéma.
#[cfg(feature = "workflow")]
async fn montage_g11(db: &DatabaseConnection, alice: &CallerPrincipal) {
    put_active_toolset(db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(db, &toolset_delegation(), None).await;
    inserer_contexte(db, alice.user_id, "moncontexte", &["G_ping", "G_del"], &[]).await;
    put_agent(db, alice, &agent_deleguant("dev", &["reviewer"])).await;
    put_agent(
        db,
        alice,
        &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
    )
    .await;
}

/// Lance un run de sous-agent par la session assemblée et le retient à la porte : rend
/// l'identifiant de run rendu par le script et la session que le registre a dérivée —
/// `records()` porte exactement ce run.
#[cfg(feature = "workflow")]
async fn run_retenu_a_la_porte(
    assemble: &AssembledSession,
    env: &RunEnv<'_>,
    started: &Arc<tokio::sync::Notify>,
    etape: &str,
) -> (::lymaille::RunId, ::lymaille::SessionId) {
    let pilote = assemble.delegation.clone().expect("le pilote est construit");
    let pad = Scratchpad::new(assemble.engine());
    let lance = pad
        .run("G_del::lancer(\"inspecter\")", &CancelHandle::new(), env)
        .await;
    assert!(
        matches!(lance.status(), RunStatus::Ok),
        "le {etape} run démarre : {}",
        lance.text()
    );
    let run = ::lymaille::RunId::new(lance.text().trim()).expect("l'identifiant de run est rendu");
    tokio::time::timeout(Duration::from_secs(60), started.notified())
        .await
        .expect("le run atteint la porte");
    let records = pilote.driver.registry().records().expect("le registre se lit");
    assert_eq!(
        records.len(),
        1,
        "le registre porte le run retenu ({etape}) : {records:?}"
    );
    (run, records[0].session().clone())
}

/// Relâche la porte et attend la conclusion du run au registre : il conclut valide.
#[cfg(feature = "workflow")]
async fn relache_et_conclut(
    assemble: &AssembledSession,
    run: &::lymaille::RunId,
    release: &Arc<tokio::sync::Notify>,
    etape: &str,
) {
    release.notify_one();
    let pilote = assemble.delegation.clone().expect("le pilote est construit");
    let outcome = pilote
        .driver
        .registry()
        .wait(run)
        .await
        .expect("le run se conclut");
    assert!(
        matches!(outcome.status(), SubagentStatus::Valid),
        "le {etape} run conclut valide : {outcome:?}"
    );
}

/// Aucune requête au fournisseur ne porte l'historique ancien (le marqueur).
#[cfg(feature = "workflow")]
fn aucune_requete_ne_porte_le_marqueur(provider: &ScriptedProvider, marqueur: &str, etape: &str) {
    assert!(
        !provider
            .requests()
            .iter()
            .any(|requete| textes_requete(requete).contains(marqueur)),
        "aucune requête au fournisseur ne porte l'historique ancien ({etape})"
    );
}

/// L'ancienne session de sous-agent est inchangée : son historique est exactement celui de
/// l'insertion — le marqueur y figure, rien d'autre.
#[cfg(feature = "workflow")]
async fn ancienne_session_inchangee(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    ancienne: &SessionId,
    marqueur: &str,
    etape: &str,
) {
    let relue = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(ancienne)
        .await
        .expect("l'ancienne session se relit")
        .expect("l'ancienne session est persistée");
    assert_eq!(
        relue.history().messages().len(),
        1,
        "l'ancienne session est inchangée ({etape}) : {:?}",
        relue.history().messages()
    );
    assert!(
        relue.history().messages().iter().any(|item| matches!(
            item,
            ::lymaille::Message::User { content, .. } if content.contains(marqueur)
        )),
        "l'ancienne session porte toujours son historique ({etape}) : {:?}",
        relue.history().messages()
    );
}

/// La session que le run a réellement écrite : chargée sous l'identifiant que `records()`
/// a rendu, elle porte la tâche confiée au run.
#[cfg(feature = "workflow")]
async fn session_ecrite_par_le_run(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    session_run: &SessionId,
    tache: &str,
    etape: &str,
) {
    let ecrite = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(session_run)
        .await
        .expect("la session du run se relit")
        .expect("le run a réellement écrit sa session");
    assert!(
        ecrite.history().messages().iter().any(|item| matches!(
            item,
            ::lymaille::Message::User { content, .. } if content.contains(tache)
        )),
        "la session écrite par le run {etape} porte sa tâche : {:?}",
        ecrite.history().messages()
    );
}

/// Attend, sans polling, le premier événement du filtre sur l'abonnement de la session —
/// les autres événements sont passés (le hub diffuse aussi ceux du tour).
#[cfg(feature = "workflow")]
async fn attend_evenement(
    abonné: &mut Subscription,
    filtre: fn(&SessionEventKind) -> bool,
    attente: &str,
) -> SessionEvent {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let evenement = abonné.recv().await.expect("le hub diffuse à la session");
            if filtre(&evenement.kind) {
                return evenement;
            }
        }
    })
    .await
    .expect(attente)
}

/// Persiste un handle de run sur l'état de la session — le pilote suivant le restaure et
/// interrompt le run resté en cours.
#[cfg(feature = "workflow")]
async fn persister_handle_run(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    session: &SessionId,
    handle: serde_json::Value,
) {
    let stores = LymailleStores::new(db.clone(), alice.subject.clone());
    let mut etat = stores
        .sessions()
        .load(session)
        .await
        .expect("l'état se relit")
        .expect("l'état est persisté");
    etat.set_run_handles(vec![handle]);
    stores
        .sessions()
        .save(&etat)
        .await
        .expect("l'état avec le handle est persisté");
}

/// `RunInterrupted` porte le run interrompu et désigne la session que le run interrompu a
/// écrite — et ce run a réellement écrit cette session.
#[cfg(feature = "workflow")]
async fn run_interrompu_designe_sa_session(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    interrompu: &SessionEvent,
    run_attendu: &::lymaille::RunId,
    session_ecrite: &SessionId,
) {
    match &interrompu.kind {
        SessionEventKind::RunInterrupted {
            run,
            session: session_interrompue,
        } => {
            assert_eq!(
                run,
                run_attendu.as_str(),
                "`RunInterrupted` porte le run interrompu : {run}"
            );
            assert_eq!(
                session_interrompue,
                session_ecrite.as_str(),
                "`RunInterrupted` désigne la session que le run interrompu a écrite : {session_interrompue}"
            );
        }
        autre => panic!("l'événement filtré est un `RunInterrupted` : {autre:?}"),
    }
    // Le run interrompu a réellement écrit la session qu'il désigne.
    let ecrite = LymailleStores::new(db.clone(), alice.subject.clone())
        .sessions()
        .load(session_ecrite)
        .await
        .expect("la session du run se relit")
        .expect("le run a réellement écrit sa session");
    assert!(
        !ecrite.history().messages().is_empty(),
        "la session du run porte son historique : {:?}",
        ecrite.history().messages()
    );
}

/// Scenario « les sessions de runs sont uniques et connues du registre » (lot 9, run G-d,
/// reprise G-d, case G11, `Must` (b) « Parent de registre », amendement du 2026-12-08) : le
/// registre est construit avec l'identifiant de session du pilote (`<session>-<uuid>`), que
/// `lymaille` dérive en sessions de runs (`<parent de registre>-run-N`) — uniques même après
/// `forget`. Une ancienne session de sous-agent persistée sous `<session>-run-1` : aucun des
/// deux runs de pilotes ne la touche (aucune requête au fournisseur ne porte son historique,
/// elle est inchangée), et les deux handles désignent des sessions distinctes commençant par
/// `<session>-`, chacune étant celle que le run a réellement écrite.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_sessions_de_runs_sont_uniques_et_connues_du_registre() {
    const MARQUEUR: &str = "historique-ancien-7f2b";
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    montage_g11(&db, &alice).await;
    // Une réponse scriptée par run : le run soumet `{"verdict": "ok"}` et se conclut.
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(pad_call(r#"result::submit(#{ verdict: "ok" })"#)),
        Ok(pad_call(r#"result::submit(#{ verdict: "ok" })"#)),
    ]));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let porte = PorteRun {
        provider: Arc::clone(&provider),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    };
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes_avec(step_avec_porte(db.clone(), porte)));
    let session = SessionId::new("s-gd-sessions-runs").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let table = deps.delegation.clone().expect("la table des pilotes est posée");
    // Une ancienne session de sous-agent persistée sous `<session>-run-1`.
    let ancienne = inserer_ancienne_session_de_run(&deps, &alice, &session, MARQUEUR).await;
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);

    // Premier pilote : le run est retenu à la porte, `records()` lit la session que le
    // registre a dérivée, puis il est relâché et se conclut.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le premier pilote s'assemble");
    let (run_un, session_un) = run_retenu_a_la_porte(&premier, &env, &started, "premier").await;
    relache_et_conclut(&premier, &run_un, &release, "premier").await;

    // Aucune requête au fournisseur ne porte l'historique ancien, et l'ancienne session est
    // inchangée.
    aucune_requete_ne_porte_le_marqueur(&provider, MARQUEUR, "premier run");
    ancienne_session_inchangee(&db, &alice, &ancienne, MARQUEUR, "premier run").await;
    // Le handle désigne une session commençant par `<session>-`, et c'est bien celle que le
    // run a réellement écrite.
    assert!(
        session_un.as_str().starts_with(&format!("{}-", session.as_str())),
        "la session du run 1 commence par la session cliente : {}",
        session_un.as_str()
    );
    session_ecrite_par_le_run(&db, &alice, &session_un, "inspecter", "1").await;

    // Second pilote (après `forget`) : même contrat — une session neuve, distincte de la
    // première, que le second run a réellement écrite.
    assert!(table.forget(&session), "la session portait un pilote");
    let second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le second pilote s'assemble");
    let (run_deux, session_deux) = run_retenu_a_la_porte(&second, &env, &started, "second").await;
    relache_et_conclut(&second, &run_deux, &release, "second").await;
    assert_ne!(
        session_un, session_deux,
        "les deux runs portent des sessions distinctes"
    );
    assert!(
        session_deux
            .as_str()
            .starts_with(&format!("{}-", session.as_str())),
        "la session du run 2 commence par la session cliente : {}",
        session_deux.as_str()
    );
    aucune_requete_ne_porte_le_marqueur(&provider, MARQUEUR, "second run compris");
    ancienne_session_inchangee(&db, &alice, &ancienne, MARQUEUR, "fin").await;
    session_ecrite_par_le_run(&db, &alice, &session_deux, "inspecter", "2").await;
}

/// Scenario « les événements de run portent la session réelle » (lot 9, run G-d, reprise G-d,
/// case G11, `Must` (b) « Parent de registre », amendement du 2026-12-08) : le registre signe
/// chaque événement de son parent — depuis l'amendement, l'identifiant du pilote. L'`EventSink`
/// privé du registre remet l'identifiant de la session sur chaque événement avant de le donner
/// au hub. Un run se termine, et le pilote suivant restaure un run resté en cours : `RunEnded`
/// et `RunInterrupted` sont reçus sur le hub de la session avec l'identifiant de la session,
/// jamais le parent de registre, et `RunInterrupted` désigne la session que le run interrompu
/// a écrite.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn les_evenements_de_run_portent_la_session_reelle() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    montage_g11(&db, &alice).await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
        r#"result::submit(#{ verdict: "ok" })"#,
    ))]));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let porte = PorteRun {
        provider: Arc::clone(&provider),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    };
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.delegation = Some(table_pilotes_avec(step_avec_porte(db.clone(), porte)));
    let session = SessionId::new("s-gd-evenements-run").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let table = deps.delegation.clone().expect("la table des pilotes est posée");
    // L'abonné est posé avant l'assemblage : tout ce que le hub diffuse pour cette session y
    // arrive.
    let mut abonné = deps.hub.subscribe(&alice.subject, &session);
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);

    // Premier pilote : le run est retenu à la porte — le handle dans la forme que `records()`
    // rend — puis relâché : il se conclut, `RunEnded` arrive sur le hub de la session.
    let premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le premier pilote s'assemble");
    let (run_un, session_un) = run_retenu_a_la_porte(&premier, &env, &started, "premier").await;
    // Le handle dans la forme que `records()` rend — le pilote suivant le restaure.
    let pilote = premier.delegation.clone().expect("le pilote est construit");
    let records_un = pilote.driver.registry().records().expect("le registre se lit");
    let handle = serde_json::to_value(records_un.first().expect("le registre porte le run retenu"))
        .expect("le handle se sérialise");
    relache_et_conclut(&premier, &run_un, &release, "premier").await;
    let fini = attend_evenement(
        &mut abonné,
        |kind| matches!(kind, SessionEventKind::RunEnded { .. }),
        "un `RunEnded` arrive sur le flux de la session",
    )
    .await;
    assert_eq!(
        fini.session,
        session.as_str(),
        "`RunEnded` porte la session réelle, jamais le parent de registre : {}",
        fini.session
    );
    assert!(
        matches!(&fini.kind, SessionEventKind::RunEnded { run, outcome }
                if run == run_un.as_str() && matches!(outcome, SessionOutcome::Valid)),
        "`RunEnded` porte le run et son résultat : {:?}",
        fini.kind
    );

    // Le pilote suivant restaure le handle d'un run resté en cours : `RunInterrupted` désigne
    // la session que le run interrompu a écrite.
    assert!(table.forget(&session), "la session portait un pilote");
    persister_handle_run(&db, &alice, &session, handle).await;
    let _second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le second pilote s'assemble");
    let interrompu = attend_evenement(
        &mut abonné,
        |kind| matches!(kind, SessionEventKind::RunInterrupted { .. }),
        "un `RunInterrupted` arrive sur le flux de la session",
    )
    .await;
    assert_eq!(
        interrompu.session,
        session.as_str(),
        "`RunInterrupted` porte la session réelle, jamais le parent de registre : {}",
        interrompu.session
    );
    run_interrompu_designe_sa_session(&db, &alice, &interrompu, &run_un, &session_un).await;
}

/// Le module `todo` émet ses événements avec la session réelle, et non le parent de registre
/// (case G11, `Must` (b), amendement du 2026-12-08) : le module reçoit la session à
/// l'assemblage (`modules_delegation`) et son `TodoChanged` arrive sur le hub de la session
/// avec l'identifiant de la session. La mutation « todo reçoit le parent de registre » la
/// rend rouge : l'événement est signé d'une autre session et l'abonné de la session ne le
/// voit jamais.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn le_module_todo_emet_avec_la_session_reelle() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    montage_g11(&db, &alice).await;
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let mut deps = deps_with(db.clone(), provider, SpyFactory::new());
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-gd-todo-session-reelle").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    // L'abonné est posé avant l'assemblage : tout ce que le hub diffuse pour cette session y
    // arrive.
    let mut abonné = deps.hub.subscribe(&alice.subject, &session);
    let assemble = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    let pad = Scratchpad::new(assemble.engine());
    let clock = SystemClock::new();
    let redactor = Redactor::default();
    let env = RunEnv::new("dev", &redactor, &clock);
    let ajoute = pad
        .run("G_del::ajouter(\"tâche\")", &CancelHandle::new(), &env)
        .await;
    assert!(
        matches!(ajoute.status(), RunStatus::Ok),
        "todo::add répond (par le toolset qui le déclare) : {}",
        ajoute.text()
    );
    let evenement = attend_evenement(
        &mut abonné,
        |kind| matches!(kind, SessionEventKind::TodoChanged { .. }),
        "un `TodoChanged` arrive sur le flux de la session",
    )
    .await;
    assert_eq!(
        evenement.session,
        session.as_str(),
        "`TodoChanged` porte la session réelle, jamais le parent de registre : {}",
        evenement.session
    );
}

/// Scenario « la todo avance en direct » (0.15.0, `./event.sdd`) : un abonné et un tour qui
/// ajoute deux tâches puis en termine une voient **trois** `todo_changed` — un par changement,
/// sans doublon — et chacun porte la liste COMPLÈTE après son changement, dans l'ordre de la
/// liste ; le dernier porte les deux tâches, la première `done`. Les événements sont lus en JSON
/// : le contrat est celui du fil (forme sérialisée), pas celui de la variante Rust.
#[cfg(feature = "workflow")]
#[tokio::test(flavor = "multi_thread")]
async fn la_todo_avance_en_direct() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_active_toolset(&db, &toolset("G_ping", "1.0.0", None), None).await;
    put_active_toolset(&db, &toolset_todo(), None).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &["G_ping", "G_todo"], &[]).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.delegation = Some(table_pilotes().await);
    let session = SessionId::new("s-0150-todo-direct").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    // L'abonné est posé avant l'assemblage : tout ce que le hub diffuse pour cette session y
    // arrive.
    let mut abonné = deps.hub.subscribe(&alice.subject, &session);
    let assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("la session s'assemble");
    // Un tour qui ajoute deux tâches puis en termine une — par le toolset qui déclare `todo`
    // (DEC-32 : le pad n'atteint le module que par lui).
    for script in [
        "G_todo::ajouter(\"première\")",
        "G_todo::ajouter(\"seconde\")",
        "G_todo::terminer(1)",
    ] {
        let rendu = lancer_script(&assembled, script).await;
        assert!(
            matches!(rendu.status(), RunStatus::Ok),
            "le script `{script}` passe par le module `todo` : {}",
            rendu.text()
        );
    }
    // Trois `todo_changed` arrivent, chacun avec la liste complète après son changement.
    let mut formes = Vec::new();
    while formes.len() < 3 {
        let evenement = tokio::time::timeout(Duration::from_secs(5), abonné.recv())
            .await
            .expect("un `todo_changed` arrive sur le flux de la session")
            .expect("le hub diffuse à la session");
        let forme = serde_json::to_value(&evenement.kind).expect("l'événement sérialise");
        if forme["type"] == json!("todo_changed") {
            assert_eq!(
                evenement.session,
                session.as_str(),
                "`todo_changed` porte la session réelle : {}",
                evenement.session
            );
            formes.push(forme);
        }
    }
    assert_eq!(
        formes,
        vec![
            json!({
                "type": "todo_changed",
                "items": [{ "id": 1, "text": "première", "status": "pending" }]
            }),
            json!({
                "type": "todo_changed",
                "items": [
                    { "id": 1, "text": "première", "status": "pending" },
                    { "id": 2, "text": "seconde", "status": "pending" }
                ]
            }),
            json!({
                "type": "todo_changed",
                "items": [
                    { "id": 1, "text": "première", "status": "done" },
                    { "id": 2, "text": "seconde", "status": "pending" }
                ]
            }),
        ],
        "trois `todo_changed`, le dernier portant les deux tâches, la première `done`"
    );
    // Pas de doublon : aucun quatrième `todo_changed` n'arrive (le hub n'a reçu qu'un seul
    // événement par changement).
    if let Ok(Ok(evenement)) = tokio::time::timeout(Duration::from_millis(200), abonné.recv()).await {
        let forme = serde_json::to_value(&evenement.kind).expect("l'événement sérialise");
        assert_ne!(
            forme["type"],
            json!("todo_changed"),
            "un seul `todo_changed` par changement, sans doublon : {forme}"
        );
    }
}

/// Requête minimale pour les Scenarios #147 : le provider factice ne lit que le fragment et la réponse.
fn request_pour_stream() -> InferenceRequest {
    let profile = ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
        .with_context_size(262_144)
        .resolve(None)
        .expect("le profil de test se resout");
    InferenceRequest::new(
        profile,
        String::new(),
        vec![::lymaille::Message::user("bonjour".to_owned())],
        Vec::new(),
        vec![None],
    )
}

/// Provider dont `complete` doit rester inutilisé : seul `stream` renvoie l'erreur du Scenario #147.
struct StreamErrorProvider;

impl ::lymaille::InferenceProvider for StreamErrorProvider {
    fn complete(
        &self,
        _request: InferenceRequest,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send {
        std::future::ready(Ok(final_text("complete ne doit pas etre appele")))
    }

    fn stream<F>(
        &self,
        _request: InferenceRequest,
        _fragments: F,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceError>> + Send
    where
        F: FnMut(&str) + Send,
    {
        std::future::ready(Err(InferenceError::new(
            ::lymaille::ErrorClass::ContextOverflow,
            "erreur de stream factice".to_owned(),
        )))
    }
}

/// Scenario « le stream délègue les fragments du provider » (issue #147).
#[tokio::test]
async fn le_stream_delegue_les_fragments_du_provider() {
    let response = final_text("alpha beta gamma");
    let inner: Arc<dyn DynInference> = Arc::new(
        ScriptedProvider::new(vec![Ok(response.clone())]).with_fragments(vec![vec![
            "alpha".to_owned(),
            "beta".to_owned(),
            "gamma".to_owned(),
        ]]),
    );
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment.to_owned());
    })
    .await;

    assert_eq!(
        fragments,
        vec!["alpha", "beta", "gamma"],
        "les fragments sont transmis separement et dans leur ordre d'emission"
    );
    assert_eq!(
        result.expect("la reponse du provider est retournee"),
        response,
        "la reponse complete est retournee sans transformation"
    );
}

/// Scenario « une erreur du stream est propagee » (issue #147).
#[tokio::test]
async fn une_erreur_du_stream_est_propagee() {
    let inner: Arc<dyn DynInference> = Arc::new(StreamErrorProvider);
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment.to_owned());
    })
    .await;
    let error = result.expect_err("l'erreur du provider stream est propagee");

    assert_eq!(error.class(), ::lymaille::ErrorClass::ContextOverflow);
    assert_eq!(error.message(), "erreur de stream factice");
    assert!(
        fragments.is_empty(),
        "aucun callback n'est invoque sur une erreur de stream"
    );
}

/// Scenario « le flux typé garde l'ordre du provider » (amendement du 2026-12-23) : les
/// fragments typés du provider traversent l'adaptateur de la session séparément et dans leur
/// ordre d'émission, sans le repli agrégé qui émettrait tout le raisonnement après le texte.
#[tokio::test]
async fn le_flux_typed_garde_lordre_du_provider() {
    let response = final_text("alpha beta gamma");
    let fragments_attendus = vec![
        ::lymaille::InferenceFragment::Reasoning("r1".to_owned()),
        ::lymaille::InferenceFragment::Text("t1".to_owned()),
        ::lymaille::InferenceFragment::Reasoning("r2".to_owned()),
    ];
    let inner: Arc<dyn DynInference> = Arc::new(
        ScriptedProvider::new(vec![Ok(response.clone())])
            .with_typed_fragments(vec![fragments_attendus.clone()]),
    );
    let provider = DynProvider(inner);
    let mut fragments = Vec::new();
    let result = ::lymaille::InferenceProvider::stream_events(&provider, request_pour_stream(), |fragment| {
        fragments.push(fragment);
    })
    .await;

    assert_eq!(
        fragments, fragments_attendus,
        "les fragments typés sont transmis séparément et dans l'ordre d'émission du provider"
    );
    assert!(
        result.is_ok(),
        "la réponse du provider est retournée sans transformation"
    );
}

/// Scenario « la configuration reçoit `rhai_prod_inspect` » (2026-12-24, `lymaille`
/// `agent-sessions#FR-1`, `AC-6bis`) : la session de nature `Config` annonce `rhai_pad`,
/// `skill` puis `rhai_prod_inspect` — les définitions de `session_tool_definitions(Config)` — et
/// l'appel de l'outil répond (sans cible d'inspection, le texte rendu dit comment en ouvrir une,
/// jamais « unknown tool ») ; la session `Work` n'annonce que `rhai_pad` et `skill`.
#[tokio::test(flavor = "multi_thread")]
async fn la_configuration_recoit_rhai_prod_inspect() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;

    // Session Config : trois définitions annoncées, l'appel de l'outil répond.
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_prod_inspect("c1", "1 + 1")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-inspect").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("lassemblage Config réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");
    let requetes = provider.requests();
    assert_eq!(
        noms_d_outils(&requetes[0]),
        ["rhai_pad", "skill", "rhai_prod_inspect"],
        "la session Config annonce les trois définitions de session"
    );
    let resultats = resultats_d_outil(requetes.last().expect("au moins une requête"));
    assert!(
        !resultats.is_empty() && !resultats.iter().any(|resultat| resultat.contains("unknown tool")),
        "l'appel de rhai_prod_inspect répond, jamais « unknown tool » : {resultats:?}"
    );
    assert!(
        resultats
            .iter()
            .any(|resultat| resultat.contains("inspect::open_context")),
        "sans cible, le texte rendu dit comment en ouvrir une : {resultats:?}"
    );

    // Session Work : les deux définitions d'avant, inchangées.
    let provider_work = Arc::new(ScriptedProvider::new(vec![Ok(final_text("fin"))]));
    let deps_work = deps_with(db.clone(), Arc::clone(&provider_work), SpyFactory::new());
    let session_work = SessionId::new("s-inspect-work").expect("identifiant de session de test");
    inserer_session(&deps_work, &alice, &session_work, "", SessionKind::Work).await;
    let mut assembled_work = assemble_session(
        &deps_work,
        &alice,
        SessionKind::Work,
        "dev",
        &session_work,
        None,
        None,
    )
    .await
    .expect("l'assemblage Work réussit");
    let _tour = assembled_work
        .run_turn("bonjour")
        .await
        .expect("le tour Work se joue");
    let requetes_work = provider_work.requests();
    assert_eq!(
        noms_d_outils(&requetes_work[0]),
        ["rhai_pad", "skill"],
        "la session Work n'annonce que rhai_pad et skill"
    );
}

/// Scenario « inspection des rôles de la cible » (2026-12-24, `assemble.sdd`) : la session
/// `Config` d'`alice` ne lie aucun rôle ; la cible ouverte `cible` lie `kubectl` au serveur
/// `prod`, la cible ouverte ensuite `cible_ko` lie `fantome` à un serveur absent. Le script ouvre
/// la cible puis appelle `modules()` : les tools du serveur de la CIBLE sont listés (listage
/// seul, aucun tool appelé), le rôle non résolu est signalé par la phrase fixe, et aucune erreur
/// ne porte de secret ni d'URL.
#[tokio::test(flavor = "multi_thread")]
async fn l_inspection_des_roles_de_la_cible() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    inserer_serveur(&db, "prod", "http://mcp.invalid/prod", "none", json!(["all"])).await;
    // La session Config ne lie aucun rôle ; les deux cibles, chacune un rôle.
    inserer_contexte(&db, alice.user_id, "cible", &[], &[("kubectl", "prod")]).await;
    inserer_contexte(&db, alice.user_id, "cible_ko", &[], &[("fantome", "absent")]).await;

    let recording = RecordingFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_context(\"cfg\", \"cible\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(appel_rhai_pad(
            "p3",
            "inspect::open_context(\"cfg\", \"cible_ko\")",
        )),
        Ok(appel_rhai_prod_inspect("p4", "modules()")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&recording) as Arc<dyn McpConnectorFactory>,
    );
    let session = SessionId::new("s-cible").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        5,
        "cinq requêtes : deux ouvertures, deux inspections, la finale"
    );
    // Phase 1 : le rôle lié par la cible est listé — c'est le rôle de la CIBLE, pas celui de la
    // session `Config` (qui ne lie aucun rôle).
    let phase1 = resultats_d_outil(&requetes[2]);
    assert!(
        phase1.iter().any(|resultat| resultat.contains("kubectl")),
        "le rôle de la cible apparaît dans modules() : {phase1:?}"
    );
    // Phase 2 : le rôle lié par la cible mais non résolu est signalé par la phrase fixe — jamais
    // omis en silence, jamais porteur d'un secret ni d'une URL.
    let phase2 = resultats_d_outil(&requetes[4]);
    assert!(
        phase2
            .iter()
            .any(|resultat| resultat.contains("mcp role cannot be described: fantome")),
        "le rôle non résolu est signalé avec la phrase fixe : {phase2:?}"
    );
    assert!(
        !phase2
            .iter()
            .any(|resultat| resultat.contains("cle-fixe") || resultat.contains("http://mcp.invalid")),
        "aucune erreur ne porte de secret ni d'URL : {phase2:?}"
    );
    assert!(
        recording.calls().is_empty(),
        "aucun tool de serveur n'est appelé : {:?}",
        recording.calls()
    );
}

/// Scenario « une session de configuration persistée gagne l'outil » (2026-12-24,
/// `assemble.sdd`) : une session `Config` persistée dont le segment n'annonce que `rhai_pad` et
/// `skill` est rouverte ; la requête annonce `rhai_pad`, `skill` puis `rhai_prod_inspect`, et un
/// segment `Restore` s'ouvre.
#[tokio::test(flavor = "multi_thread")]
async fn une_session_de_configuration_persistee_gagne_l_outil() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("premier")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    let session = SessionId::new("s-config-persistee").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;

    persister_session_config_avant_inpection(&deps, &alice, &session).await;
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start],
        "la session d'avant l'inpection n'a qu'un segment"
    );

    let mut reprise = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("la reprise réussit");
    let _tour = reprise
        .run_turn("encore")
        .await
        .expect("le tour de reprise se joue");
    let requetes = provider.requests();
    assert_eq!(
        noms_d_outils(&requetes[1]),
        ["rhai_pad", "skill", "rhai_prod_inspect"],
        "la reprise annonce les trois définitions de session Config"
    );
    assert_eq!(
        bornes_persistees(&db, &alice.subject, &session).await,
        [BoundaryKind::Start, BoundaryKind::Restore],
        "la reprise ouvre un segment Restore"
    );
}

// ── Tâche 2026-12-24 (`../secret.sdd`) : le propriétaire de la session atteint le résolveur ──

/// Résolveur du Scenario « le propriétaire de la session atteint le résolveur »
/// (`../secret.sdd`) : enregistre les `subject` reçus par `resolve_for` et rend une clé
/// différente par sujet ; `resolve` seul échoue — seule la passe qui porte le sujet satisfait
/// le Scenario (« un résolveur qui enregistre les `subject` reçus et rend une clé différente
/// par `subject` »).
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

/// Fabrique d'inférence qui note la clé reçue à chaque construction de client — c'est par
/// elle que le Scenario vérifie « chaque client d'inférence est construit avec la clé de son
/// utilisateur ».
struct FabriqueCle {
    provider: Arc<ScriptedProvider>,
    cles: Mutex<Vec<Option<String>>>,
}

impl FabriqueCle {
    fn new(provider: Arc<ScriptedProvider>) -> Arc<Self> {
        Arc::new(Self {
            provider,
            cles: Mutex::new(Vec::new()),
        })
    }

    fn cles(&self) -> Vec<Option<String>> {
        self.cles.lock().expect("verrou de la fabrique à clés").clone()
    }
}

impl InferenceFactory for FabriqueCle {
    fn make(&self, _address: String, api_key: Option<String>) -> Arc<dyn DynInference> {
        self.cles
            .lock()
            .expect("verrou de la fabrique à clés")
            .push(api_key);
        let provider: Arc<dyn DynInference> = self.provider.clone();
        provider
    }
}

/// Scenario « le propriétaire de la session atteint le résolveur » (`../secret.sdd`, tâche
/// 2026-12-24) : deux utilisateurs lancent chacun une session sur le même provider ; le
/// résolveur enregistre les `subject` reçus et rend une clé différente par sujet ; chaque
/// client d'inférence est construit avec la clé de son utilisateur.
#[tokio::test(flavor = "multi_thread")]
async fn le_proprietaire_de_la_session_atteint_le_resolveur() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    let bob = compte(&db, "bob", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
    let resolveur = Arc::new(ResolveurParSujet::default());
    let provider = Arc::new(ScriptedProvider::new(Vec::new()));
    let fabrique = FabriqueCle::new(Arc::clone(&provider));
    let mut deps = deps_with(db, Arc::clone(&provider), SpyFactory::new());
    deps.secrets = Arc::clone(&resolveur) as Arc<dyn SecretResolver>;
    deps.inference = Arc::clone(&fabrique) as Arc<dyn InferenceFactory>;

    let session_alice = SessionId::new("s-resolveur-alice").expect("identifiant de session de test");
    assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session_alice,
        None,
        None,
    )
    .await
    .expect("la session d'alice s'assemble sur le provider du catalogue");
    let session_bob = SessionId::new("s-resolveur-bob").expect("identifiant de session de test");
    assemble_session(&deps, &bob, SessionKind::Work, "dev", &session_bob, None, None)
        .await
        .expect("la session de bob s'assemble sur le même provider");

    assert_eq!(
        resolveur.sujets(),
        vec!["alice".to_owned(), "bob".to_owned()],
        "le résolveur reçoit le sujet du propriétaire de chaque session"
    );
    assert_eq!(
        fabrique.cles(),
        vec![Some("cle-alice".to_owned()), Some("cle-bob".to_owned())],
        "chaque client d'inférence est construit avec la clé de son utilisateur"
    );
}

/// Écrit au catalogue le profil `qwen` **avec** ou **sans** la déclaration vision : `wire_catalog`
/// l'écrit sans vision ; ce fixture le réécrit (même nom, upsert) pour le `Scenario` des images
/// (`./assemble.sdd`, amendement 0.11.0). Le profil est relu à l'assemblage, donc deux sessions
/// assemblées de part et d'autre de la réécriture voient deux profils différents.
async fn ecrire_profil_qwen(db: &DatabaseConnection, vision: bool) {
    let root = compte(db, "root", true).await;
    let _ = root;
    LymailleStores::new(db.clone(), "root".to_owned())
        .profiles()
        .put_profile(
            &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                .with_context_size(262_144)
                .with_vision(vision),
        )
        .await
        .expect("l'admin écrit le profil");
}

/// Les octets d'un petit PNG : sa signature, puis une charge — les premiers octets doivent
/// correspondre au type déclaré (`lymaille` `ImageData::check`).
fn image_png() -> ImageData {
    let mut octets = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
    octets.extend_from_slice(b"une capture");
    ImageData::new(ImageMediaType::Png, octets)
}

/// Amendement 0.11.0 (images, `./assemble.sdd` `Must`) : l'assemblage pose le port d'images sur
/// chaque session — une session assemblée sur un profil qui déclare vision accepte une image
/// valide (`check_images`), une session assemblée sans vision la refuse, avec le texte fixe du
/// refus et jamais d'octet.
#[tokio::test]
async fn une_session_avec_un_profil_vision_accepte_une_image_valide() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    let deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    let session_avec_vision = SessionId::new("s-images-vision").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session_avec_vision, "", SessionKind::Work).await;
    let session_sans_vision = SessionId::new("s-images-sans-vision").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session_sans_vision, "", SessionKind::Work).await;

    // Profil qui déclare vision : le contrôle de soumission passe — le port posé par l'assemblage
    // rend les octets rangeables.
    ecrire_profil_qwen(&db, true).await;
    let avec_vision = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session_avec_vision,
        None,
        None,
    )
    .await
    .expect("la session au profil vision s'assemble");
    avec_vision
        .check_images(&[image_png()])
        .expect("une image valide passe le contrôle sur un profil qui déclare vision");

    // Profil sans vision : le refus porte le texte fixe de `lymaille`, sans octet.
    ecrire_profil_qwen(&db, false).await;
    let sans_vision = assemble_session(
        &deps,
        &alice,
        SessionKind::Work,
        "dev",
        &session_sans_vision,
        None,
        None,
    )
    .await
    .expect("la session au profil sans vision s'assemble");
    let refus = sans_vision
        .check_images(&[image_png()])
        .expect_err("un profil qui ne déclare pas vision refuse une image");
    let texte = refus.to_string();
    assert!(
        texte.contains("the model profile does not declare vision"),
        "le refus porte le texte fixe du contrôle : {texte}"
    );
    assert!(
        !texte.contains("capture"),
        "aucune erreur ne porte d'octet d'image : {texte}"
    );
}

/// Fabrique MCP des images d'outils (Scenario « une image d'outil arrive au modèle »,
/// `./assemble.sdd`, tâche 0.13.0) : chaque connecteur rendu liste un outil `ping` et le rend
/// avec une image PNG **apart** de sa valeur.
struct ImageSpyFactory;

impl McpConnectorFactory for ImageSpyFactory {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        Arc::new(ImageSpyConnector)
    }
}

/// Connecteur espion des images d'outils : sans réseau, `call_tool_with_images` rend la valeur
/// et l'image PNG posée à la construction.
struct ImageSpyConnector;

impl McpLister for ImageSpyConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Ok(vec![McpTool::new(
            "ping",
            "le ping",
            json!({"type": "object"}),
        )]))
    }
}

impl McpConnector for ImageSpyConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Ok(json!({"pong": true})))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    fn call_tool_with_images(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<(serde_json::Value, Vec<ImageData>), McpError>> + Send {
        std::future::ready(Ok((json!({"pong": true}), vec![image_png()])))
    }
}

/// Fixtures du Scenario « une image d'outil arrive au modèle » (`./assemble.sdd`, tâche 0.13.0) :
/// un type de contexte portant le rôle `shot`, son serveur, le toolset qui déclare le rôle et
/// l'importe (DEC-32 : le script n'atteint le module du rôle que par le toolset qui le déclare en
/// dépendance), et le contexte privé qui lie le rôle au serveur.
async fn ecrire_role_image(db: &DatabaseConnection, alice: &CallerPrincipal) {
    put_type(db, "T_img", &[("shot", false)]).await;
    inserer_serveur(db, "srv_img", "http://espion.invalid/img", "none", json!(["all"])).await;
    let toolset_img = toolset_depends(
        "G_img",
        "import \"shot\" as s;\nfn shot() { s::ping(#{}) }",
        &["shot"],
    )
    .with_type_requirement(
        ::lymaille::TypeRequirement::new(
            "T_img".to_owned(),
            Semver::parse("1.0.0").expect("la version de requirement se parse"),
        )
        .expect("un nom non vide fait un requirement"),
    )
    .expect("la declaration du type est acceptee");
    put_active_toolset(db, &toolset_img, None).await;
    inserer_contexte(
        db,
        alice.user_id,
        "moncontexte",
        &["G_img"],
        &[("shot", "srv_img")],
    )
    .await;
}

/// Joue un tour « regarde » sur une session neuve du rôle `shot`, avec un fournisseur scripté
/// (appel d'outil puis réponse finale) : rend les requêtes du fournisseur, dans l'ordre.
async fn tour_role_image(
    db: &DatabaseConnection,
    alice: &CallerPrincipal,
    session: &str,
) -> Vec<InferenceRequest> {
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("c1", "G_img::shot()")),
        Ok(final_text("fait")),
    ]));
    let deps = deps_with(db.clone(), Arc::clone(&provider), Arc::new(ImageSpyFactory));
    let identifiant = SessionId::new(session).expect("identifiant de session de test");
    inserer_session(&deps, alice, &identifiant, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, alice, SessionKind::Work, "dev", &identifiant, None, None)
        .await
        .expect("la session au rôle MCP s'assemble");
    assembled.run_turn("regarde").await.expect("le tour se joue");
    provider.requests()
}

/// Scenario « une image d'outil arrive au modèle » (`./assemble.sdd`, tâche 0.13.0) : un profil
/// qui voit, un rôle MCP dont un tool rend un bloc image `image/png` ; le tour appelle ce tool
/// par le script, la requête suivante au fournisseur porte les octets — rangés par
/// `SeaImageStore` puis relus par le port posé sur la session. Avec un profil qui ne voit pas,
/// le résultat porte « (images non visibles par ce modèle) » et aucun octet ne part.
/// `multi_thread` : le module du rôle appelle son connecteur par `block_on` (runtime à fils
/// requis), comme les tests de rôles MCP qui jouent un tour.
#[tokio::test(flavor = "multi_thread")]
async fn une_image_doutil_arrive_au_modele() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
    ecrire_role_image(&db, &alice).await;

    // Profil qui voit : le tour appelle le tool par le script ; la requête suivante porte les
    // octets, relus par le port d'images posé sur la session (`SeaImageStore`).
    ecrire_profil_qwen(&db, true).await;
    let requetes = tour_role_image(&db, &alice, "s-images-outil").await;
    assert_eq!(
        requetes.len(),
        2,
        "deux requêtes : l'appel d'outil puis la réponse finale"
    );
    let envoyees: Vec<&ImageData> = requetes[1]
        .images()
        .iter()
        .flat_map(|groupe| groupe.iter())
        .collect();
    assert_eq!(
        envoyees.len(),
        1,
        "la requête suivante porte l'image rendue par le tool"
    );
    assert_eq!(
        envoyees[0].media_type(),
        ImageMediaType::Png,
        "l'image porte son type déclaré"
    );
    assert_eq!(
        envoyees[0].bytes(),
        image_png().bytes(),
        "les octets relus par le port sont ceux rangés par `SeaImageStore`"
    );

    // Profil qui ne voit pas : le résultat du tool porte la mention fixe, aucun octet ne part.
    ecrire_profil_qwen(&db, false).await;
    let requetes_sans = tour_role_image(&db, &alice, "s-images-outil-sans-vision").await;
    assert_eq!(
        requetes_sans.len(),
        2,
        "deux requêtes : l'appel d'outil puis la réponse finale"
    );
    let note = requetes_sans[1]
        .messages()
        .iter()
        .find_map(|message| match message {
            ::lymaille::Message::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("la requête suivante porte le résultat du tool");
    assert!(
        note.contains("(images non visibles par ce modèle)"),
        "le résultat dit que les images ne sont pas visibles : {note}"
    );
    assert!(
        requetes_sans[1].images().iter().all(Vec::is_empty),
        "aucun octet d'image ne part vers un profil qui ne voit pas"
    );
}

// ── Tâche 0.12.0 (`assemble.sdd`) : inspecter un serveur MCP sans contexte ────────────

/// Hôte fixture du Scenario « inspecter un serveur MCP sans contexte (0.12.0) » :
/// `forward_token` rend le jeton posé (ou `None`) ; `resolve_mcp` garde son défaut
/// (`Unprovided`, repli sur la table). Non gated `workflow` : l'inspection n'en dépend pas.
struct HoteJetonInspection {
    rendu: Option<String>,
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteJetonInspection {
    async fn forward_token(
        &self,
        _request: &crate::lymaille::host::McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<Option<Zeroizing<String>>, crate::lymaille::host::HostError> {
        Ok(self.rendu.clone().map(Zeroizing::new))
    }
}

/// Connecteur dont le listage échoue — fixture du Scenario « inspecter un serveur MCP sans
/// contexte (0.12.0) » : son erreur porte une URL, pour prouver qu'aucune source d'erreur ne
/// traverse l'inspection.
struct EchecConnector;

impl McpLister for EchecConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        std::future::ready(Err(McpError::Unreachable(
            "http://mcp.invalid/grafana : le serveur ne répond pas".to_owned(),
        )))
    }
}

impl McpConnector for EchecConnector {
    fn call_tool(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        std::future::ready(Err(McpError::Unreachable("jamais appelé".to_owned())))
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Fabrique MCP qui rend un [`EchecConnector`] — le listage échoue toujours.
struct EchecFactory;

impl McpConnectorFactory for EchecFactory {
    fn make(
        &self,
        _url: &str,
        _request_timeout: Duration,
        _connect_timeout: Duration,
        _auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        Arc::new(EchecConnector)
    }
}

/// Scenario « inspecter un serveur MCP sans contexte (0.12.0) », première clause : le serveur
/// `grafana` de la table (mode `none`) qu'aucun contexte ne lie, ouvert à l'appelante ; la cible
/// ouverte est `McpServer`. `modules()` liste le module `mcp` et les fonctions portent les noms
/// réels, signatures et documentation du listage ; aucun tool n'est appelé, aucun résultat ne
/// porte l'URL ni le secret.
#[tokio::test(flavor = "multi_thread")]
async fn inspecter_un_serveur_mcp_sans_contexte() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    // Le serveur de la table est ouvert à tous ; aucun contexte ne le lie.
    inserer_serveur(
        &db,
        "grafana",
        "http://mcp.invalid/grafana",
        "none",
        json!(["all"]),
    )
    .await;

    let recording = RecordingFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"grafana\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(appel_rhai_prod_inspect(
            "p3",
            r#"let f = functions("mcp")[0]; f.path + " | " + f.signature + " | " + f.doc"#,
        )),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&recording) as Arc<dyn McpConnectorFactory>,
    );
    let session = SessionId::new("s-mcp-sans-contexte").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        4,
        "quatre requêtes : ouverture, deux inspections, la finale"
    );
    // Le module `mcp` est listé, quel que soit le nom du serveur.
    let phase_modules = resultats_d_outil(&requetes[2]);
    assert!(
        phase_modules.iter().any(|resultat| resultat.contains("mcp")),
        "le module `mcp` apparaît dans modules() : {phase_modules:?}"
    );
    // Les fonctions portent les noms réels, signatures et documentation du listage.
    let phase_fonctions = resultats_d_outil(&requetes[3]);
    let texte = phase_fonctions.join("\n");
    assert!(
        texte.contains("mcp::ping"),
        "le nom réel du tool figure : {phase_fonctions:?}"
    );
    assert!(
        texte.contains("ping(arguments)"),
        "la signature réelle du tool figure : {phase_fonctions:?}"
    );
    assert!(
        texte.contains("le ping"),
        "la documentation réelle du tool figure : {phase_fonctions:?}"
    );
    // Aucun tool n'est appelé, et aucun résultat ne porte l'URL ni le secret.
    assert!(
        recording.calls().is_empty(),
        "aucun tool de serveur n'est appelé : {:?}",
        recording.calls()
    );
    assert!(
        !texte.contains("http://mcp.invalid") && !texte.contains("cle-fixe"),
        "aucun résultat ne porte l'URL ni le secret : {phase_fonctions:?}"
    );
}

/// Scenario « inspecter un serveur MCP sans contexte (0.12.0) », deuxième clause : un serveur
/// absent ou non autorisé à l'appelante rend le même texte fixe `mcp server unavailable`
/// (`../mcp_access.sdd`, pas d'oracle), sans aucune connexion — aucun connecteur n'est construit.
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_absent_ou_non_autorise_reste_indescriptible() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    // Réservé au groupe admin : alice (non admin) n'y est pas autorisée. `fantome` n'existe pas.
    inserer_serveur(
        &db,
        "interdit",
        "http://mcp.invalid/interdit",
        "none",
        json!(["admin"]),
    )
    .await;

    let spy = SpyFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"interdit\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(appel_rhai_pad("p3", "inspect::open_mcp(\"fantome\")")),
        Ok(appel_rhai_prod_inspect("p4", "modules()")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&spy) as Arc<dyn McpConnectorFactory>,
    );
    let session = SessionId::new("s-mcp-oracle").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        5,
        "cinq requêtes : deux ouvertures, deux inspections, la finale"
    );
    let texte = |index: usize| resultats_d_outil(&requetes[index]).join("\n");
    assert!(
        texte(2).contains("mcp server unavailable"),
        "le serveur non autorisé rend le texte fixe : {:?}",
        requetes[2]
    );
    assert!(
        texte(4).contains("mcp server unavailable"),
        "le serveur absent rend le même texte, pas d'oracle d'existence : {:?}",
        requetes[4]
    );
    assert!(
        !texte(2).contains("http://mcp.invalid") && !texte(4).contains("http://mcp.invalid"),
        "aucun refus ne porte l'URL du serveur"
    );
    assert_eq!(
        spy.calls(),
        0,
        "sans aucune connexion : aucun connecteur n'est construit pour un refus d'usage"
    );
}

/// Scenario « un serveur refusé à l'inspection le dit » (0.13.0, `assemble.sdd`) : un serveur que
/// l'appelant n'a pas le droit d'employer, ouvert par `inspect::open_mcp` — le refus commence par
/// le texte fixe `mcp server unavailable`, nomme le serveur demandé et dit que la cible reste
/// dessus : en ouvrir une autre, ne pas réessayer, le signaler à l'utilisateur. Même texte pour un
/// serveur absent (pas d'oracle d'existence), sans aucune connexion.
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_refuse_a_l_inspection_le_dit() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    // Réservé au groupe admin : alice (non admin) n'a pas le droit de l'employer. `fantome` n'existe pas.
    inserer_serveur(
        &db,
        "interdit",
        "http://mcp.invalid/interdit",
        "none",
        json!(["admin"]),
    )
    .await;

    let spy = SpyFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"interdit\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(appel_rhai_pad("p3", "inspect::open_mcp(\"fantome\")")),
        Ok(appel_rhai_prod_inspect("p4", "modules()")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&spy) as Arc<dyn McpConnectorFactory>,
    );
    let session = SessionId::new("s-mcp-refus-dit").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        5,
        "cinq requêtes : deux ouvertures, deux inspections, la finale"
    );
    // Le refus d'usage est le résultat d'outil de l'appel d'inspection portant le texte fixe et le
    // nom du serveur (les ouvertures précédentes du même tour rendent aussi leur résultat, `"()"`).
    let refus_de = |index: usize, serveur: &str| -> String {
        resultats_d_outil(&requetes[index])
            .into_iter()
            .find(|resultat| resultat.contains("mcp server unavailable") && resultat.contains(serveur))
            .unwrap_or_else(|| {
                panic!("le refus d'usage de {serveur} figure dans les résultats de la requête {index}")
            })
    };
    let refus_interdit = refus_de(2, "interdit");
    let refus_fantome = refus_de(4, "fantome");
    for (refus, serveur) in [(&refus_interdit, "interdit"), (&refus_fantome, "fantome")] {
        assert!(
            refus.starts_with("mcp server unavailable"),
            "le refus commence par le texte fixe : {refus:?}"
        );
        assert!(
            refus.contains(serveur),
            "le refus nomme le serveur demandé ({serveur}) : {refus:?}"
        );
        assert!(
            refus.contains("stay on this target")
                && refus.contains("do not open another server")
                && refus.contains("do not retry")
                && refus.contains("report it to the user"),
            "le refus dit que la cible reste dessus : en ouvrir une autre, ne pas réessayer, le signaler à l'utilisateur : {refus:?}"
        );
        assert!(
            !refus.contains("http://mcp.invalid"),
            "aucun refus ne porte l'URL du serveur : {refus:?}"
        );
    }
    // Même texte pour un serveur absent : pas d'oracle d'existence — à nom rendu, les deux textes
    // sont identiques.
    assert_eq!(
        refus_interdit.replace("interdit", "<serveur>"),
        refus_fantome.replace("fantome", "<serveur>"),
        "un serveur absent rend le même texte qu'un serveur refusé : pas d'oracle"
    );
    assert_eq!(
        spy.calls(),
        0,
        "sans aucune connexion : aucun connecteur n'est construit pour un refus d'usage"
    );
}

/// Scenario « inspecter un serveur MCP sans contexte (0.12.0) », troisième clause : un listage en
/// échec rend `mcp server cannot be described: grafana`, sans URL, secret ni source d'erreur.
#[tokio::test(flavor = "multi_thread")]
async fn un_listage_en_echec_nomme_le_serveur() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    inserer_serveur(
        &db,
        "grafana",
        "http://mcp.invalid/grafana",
        "none",
        json!(["all"]),
    )
    .await;

    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"grafana\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(final_text("fin")),
    ]));
    let deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::new(EchecFactory) as Arc<dyn McpConnectorFactory>,
    );
    let session = SessionId::new("s-mcp-listage-ko").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    assert_eq!(
        requetes.len(),
        3,
        "trois requêtes : ouverture, inspection, la finale"
    );
    let texte = resultats_d_outil(&requetes[2]).join("\n");
    assert!(
        texte.contains("mcp server cannot be described: grafana"),
        "le listage en échec rend la phrase fixe qui nomme le serveur : {texte}"
    );
    assert!(
        !texte.contains("http://mcp.invalid")
            && !texte.contains("cle-fixe")
            && !texte.contains("ne répond pas"),
        "aucune URL, aucun secret, aucune source d'erreur : {texte}"
    );
}

/// Scenario « inspecter un serveur MCP sans contexte (0.12.0) », quatrième clause : le serveur en
/// mode `forward` se liste avec le jeton que l'hôte fournit pour l'appelante — le connecteur est
/// listé avec le porteur du jeton, et le jeton ne figure dans aucun texte. L'inspection exige la
/// fonction réellement listée (`ping`, seul tool que rend [`SpyFactory`]) : `contains("mcp")` seul
/// passerait aussi sur un listage en échec (`mcp server cannot be described: fwd`).
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_forward_se_liste_avec_le_jeton_de_lhote() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    inserer_serveur(&db, "fwd", "http://mcp.invalid/fwd", "forward", json!(["all"])).await;

    let spy = SpyFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"fwd\")")),
        Ok(appel_rhai_prod_inspect(
            "p2",
            r#"modules(); functions("mcp")[0].path"#,
        )),
        Ok(final_text("fin")),
    ]));
    let mut deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&spy) as Arc<dyn McpConnectorFactory>,
    );
    deps.host = Some(Arc::new(HoteJetonInspection {
        rendu: Some("jeton-hote".to_owned()),
    }));
    let session = SessionId::new("s-mcp-forward").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let log = spy.log();
    let bearer = log
        .iter()
        .find(|(url, _)| url == "http://mcp.invalid/fwd")
        .map(|(_, bearer)| *bearer);
    assert_eq!(
        bearer,
        Some(true),
        "le serveur forward est listé avec le porteur du jeton de l'hôte : {log:?}"
    );
    let requetes = provider.requests();
    let texte = resultats_d_outil(&requetes[2]).join("\n");
    assert!(
        texte.contains("mcp::ping"),
        "la fonction réellement listée par le connecteur figure dans l'inspection : {texte}"
    );
    assert!(
        !texte.contains("cannot be described"),
        "le listage a réussi — aucune phrase d'échec : {texte}"
    );
    assert!(
        !texte.contains("jeton-hote"),
        "le jeton de l'hôte ne figure dans aucun texte : {texte}"
    );
}

/// Scenario « inspecter un serveur MCP sans contexte (0.12.0) », quatrième clause (sans jeton) :
/// le serveur `forward` dont l'hôte ne fournit aucun jeton rend le refus fixe, sans aucune
/// connexion.
#[tokio::test(flavor = "multi_thread")]
async fn un_serveur_forward_sans_jeton_reste_refuse() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent("cfg", AgentKind::Config)).await;
    inserer_serveur(&db, "fwd", "http://mcp.invalid/fwd", "forward", json!(["all"])).await;

    let spy = SpyFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(appel_rhai_pad("p1", "inspect::open_mcp(\"fwd\")")),
        Ok(appel_rhai_prod_inspect("p2", "modules()")),
        Ok(final_text("fin")),
    ]));
    let mut deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&spy) as Arc<dyn McpConnectorFactory>,
    );
    // L'hôte ne fournit aucun jeton pour l'appelante.
    deps.host = Some(Arc::new(HoteJetonInspection { rendu: None }));
    let session = SessionId::new("s-mcp-forward-sans-jeton").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "", SessionKind::Config).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Config, "cfg", &session, None, None)
        .await
        .expect("l'assemblage Config réussit");
    let _tour = assembled.run_turn("inspecte").await.expect("le tour se joue");

    let requetes = provider.requests();
    let texte = resultats_d_outil(&requetes[2]).join("\n");
    assert!(
        texte.contains("forward auth needs an interactive session"),
        "le refus fixe du `forward` sans jeton : {texte}"
    );
    assert_eq!(
        spy.calls(),
        0,
        "sans aucune connexion : le refus porte avant tout connecteur"
    );
}

// ── 0.14.0 : la session identifie ses requêtes MCP, l'hôte donne ses instructions ──

/// Hôte fixture du `Scenario` « l'hôte sait quelle session demande un rôle » (0.14.0,
/// `../host.sdd`) : il enregistre chaque requête MCP reçue (`session`, `context`, `role`) et
/// refuse les `refus` premiers appels de `resolve_mcp`, puis pourvoit le rôle.
struct HoteMemoire {
    requetes: Mutex<Vec<(String, String, String)>>,
    refus: Mutex<usize>,
}

impl HoteMemoire {
    fn new(refus: usize) -> Arc<Self> {
        Arc::new(Self {
            requetes: Mutex::new(Vec::new()),
            refus: Mutex::new(refus),
        })
    }

    /// `(session, context, role)` de chaque requête reçue, dans l'ordre d'arrivée.
    fn requetes(&self) -> Vec<(String, String, String)> {
        self.requetes.lock().expect("verrou de l'hôte mémoire").clone()
    }
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteMemoire {
    async fn resolve_mcp(
        &self,
        request: &crate::lymaille::host::McpRequest<'_>,
        _caller: &CallerPrincipal,
    ) -> Result<crate::lymaille::host::McpDecision, crate::lymaille::host::HostError> {
        self.requetes.lock().expect("verrou de l'hôte mémoire").push((
            request.session.to_owned(),
            request.context.to_owned(),
            request.role.to_owned(),
        ));
        let refuse = {
            let mut restants = self.refus.lock().expect("verrou des refus de l'hôte");
            if *restants > 0 {
                *restants -= 1;
                true
            } else {
                false
            }
        };
        if refuse {
            Ok(crate::lymaille::host::McpDecision::Denied)
        } else {
            Ok(crate::lymaille::host::McpDecision::Granted(
                crate::lymaille::host::McpGrant {
                    url: "http://hote.invalid/mcp".to_owned(),
                    token: Zeroizing::new("jeton-hote".to_owned()),
                    expires_at: None,
                    request_timeout: None,
                },
            ))
        }
    }
}

/// `Scenario` « l'hôte sait quelle session demande un rôle » (0.14.0, `../host.sdd`) : un hôte
/// qui enregistre les requêtes et refuse au premier tour puis pourvoit. La même session joue
/// deux tours sans être rouverte — **chaque** requête porte l'identifiant de la session qui
/// assemble, le rôle refusé au premier tour n'est qu'omis en avis, et au second il est monté.
#[tokio::test(flavor = "multi_thread")]
async fn l_hote_sait_quelle_session_demande_un_role() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_type(&db, "T_session", &[("role_hote", false)]).await;
    put_active_toolset(&db, &toolset("G_session", "1.0.0", Some("T_session")), None).await;
    inserer_contexte(
        &db,
        alice.user_id,
        "moncontexte",
        &["G_session"],
        &[("role_hote", "srv_hote")],
    )
    .await;
    put_agent(&db, &alice, &agent_avec_prompt("dev", "Travaille.")).await;
    let spy = SpyFactory::new();
    let provider = Arc::new(ScriptedProvider::new(vec![
        Ok(final_text("fin")),
        Ok(final_text("fin")),
    ]));
    let mut deps = deps_with(
        db.clone(),
        Arc::clone(&provider),
        Arc::clone(&spy) as Arc<dyn McpConnectorFactory>,
    );
    let hote = HoteMemoire::new(1);
    deps.host = Some(Arc::clone(&hote) as SharedHost);
    let session = SessionId::new("s-hote-session").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;

    // Tour 1 : l'hôte refuse — rôle optionnel, donc omis en avis, aucun connecteur ouvert.
    let mut premier = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le premier tour s'assemble");
    let _fin = premier
        .run_turn("bonjour")
        .await
        .expect("le premier tour se joue");
    assert!(
        premier
            .notices()
            .contains(&"role role_hote omitted: mcp server unavailable".to_owned()),
        "le rôle refusé au tour 1 est omis en avis : {:?}",
        premier.notices()
    );
    assert_eq!(spy.calls(), 0, "aucun connecteur pour un rôle refusé par l'hôte");

    // Tour 2 : la même session, jamais rouverte — l'hôte pourvoit, le rôle est monté.
    let mut second = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("le second tour s'assemble");
    let _fin = second.run_turn("encore").await.expect("le second tour se joue");
    assert!(
        !second.notices().iter().any(|notice| notice.contains("role_hote")),
        "le rôle pourvu au tour 2 est monté, sans avis d'omission : {:?}",
        second.notices()
    );
    assert_eq!(
        spy.calls(),
        1,
        "le rôle pourvu au tour 2 ouvre son connecteur, sans rouvrir la session"
    );

    let requetes = hote.requetes();
    assert!(!requetes.is_empty(), "l'hôte a bien été consulté");
    for (demandeuse, context, role) in &requetes {
        assert_eq!(
            demandeuse,
            session.as_str(),
            "chaque requête porte l'identifiant de la session qui l'a émise : {requetes:?}"
        );
        assert_eq!(
            context, "moncontexte",
            "la requête porte le contexte : {requetes:?}"
        );
        assert_eq!(role, "role_hote", "la requête porte le rôle : {requetes:?}");
    }
}

/// Hôte fixture du `Scenario` « les instructions de l'hôte entrent dans le prompt » (0.14.0,
/// `./assemble.sdd`) : rend `texte` comme instructions de session, ou aucune.
struct HoteInstructions {
    texte: Option<String>,
}

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteInstructions {
    async fn session_instructions(
        &self,
        _subject: &str,
        _context: &str,
    ) -> Result<Option<String>, crate::lymaille::host::HostError> {
        Ok(self.texte.clone())
    }
}

/// Compteur des identifiants de session de [`prompt_avec_hote`] : la gate de tour de `lymaille`
/// est **globale au processus** (`agent-sessions/session#FR-4` : au plus un tour actif par
/// session, quel que soit le runner) — deux tests parallèles partageant un identifiant se
/// heurteraient à `TurnActive`. La fixture reçoit un identifiant unique par appel.
static COMPTEUR_INSTRUCTIONS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Prompt système de la session « dev » sur `moncontexte`, avec l'hôte `hote` — fixture des deux
/// `Scenario` des instructions de l'hôte.
async fn prompt_avec_hote(hote: HoteInstructions) -> String {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(
        &db,
        &alice,
        &agent_avec_prompt("dev", "Cluster {{context.params.cluster}}"),
    )
    .await;
    inserer_contexte_de(
        &db,
        alice.user_id,
        contexte_avec_parametres(&[("cluster", json!("prod-1"))]),
    )
    .await;
    let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("fin"))]));
    let mut deps = deps_with(db.clone(), Arc::clone(&provider), SpyFactory::new());
    deps.host = Some(Arc::new(hote) as SharedHost);
    let numero = COMPTEUR_INSTRUCTIONS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let session = SessionId::new(format!("s-instructions-{numero}")).expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let mut assembled = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect("l'assemblage réussit");
    let _tour = assembled.run_turn("bonjour").await.expect("le tour se joue");
    provider.requests()[0].system_prompt().to_owned()
}

/// `Scenario` « les instructions de l'hôte entrent dans le prompt » (0.14.0, `./assemble.sdd`) :
/// le texte rendu par l'hôte rejoint le prompt après le gabarit, sous le titre fixe, **non
/// interprété comme gabarit** et avec le secret connu masqué par le même `redactor`.
#[tokio::test(flavor = "multi_thread")]
async fn les_instructions_de_l_hote_entrent_dans_le_prompt() {
    let systeme = prompt_avec_hote(HoteInstructions {
        texte: Some("Utilise {{tabs}} et la clé cle-fixe.".to_owned()),
    })
    .await;
    assert!(
        systeme.starts_with("Cluster prod-1"),
        "le gabarit de la définition reste rendu en premier : {systeme}"
    );
    assert!(
        systeme.contains("## Instructions du projet"),
        "les instructions suivent un titre fixe : {systeme}"
    );
    assert!(
        systeme.contains("Utilise {{tabs}} et la clé "),
        "le texte de l'hôte n'est pas interprété comme gabarit : {systeme}"
    );
    assert!(
        systeme.contains("*redacted secret*"),
        "le secret connu des instructions est masqué : {systeme}"
    );
    assert!(
        !systeme.contains("cle-fixe"),
        "aucun secret connu n'atteint le prompt : {systeme}"
    );
}

/// Seconde moitié du même `Scenario` : sans instructions (`None`), le prompt est **inchangé** —
/// ni titre, ni section, rien d'ajouté au gabarit rendu.
#[tokio::test(flavor = "multi_thread")]
async fn sans_instructions_le_prompt_est_inchange() {
    let systeme = prompt_avec_hote(HoteInstructions { texte: None }).await;
    assert_eq!(
        systeme, "Cluster prod-1",
        "le prompt est exactement le gabarit rendu"
    );
}

/// `Must` 0.14.0 de `./assemble.sdd`, sans `Scenario` propre : les instructions de l'hôte sont
/// bornées à 32 Kio, la coupe tombant sur une frontière de caractère et étant marquée. Le texte
/// long porte un octet de décalage devant des caractères de 4 octets — sans la marche arrière sur
/// la frontière, la coupe du plafond tomberait au milieu d'un caractère.
#[test]
fn les_instructions_de_l_hote_sont_bornees() {
    let court = "Utilise {{tabs}}.".to_owned();
    assert_eq!(
        borner_instructions(&court),
        court,
        "sous le plafond, le texte repart tel quel"
    );

    let long = format!("x{}", "\u{1F600}".repeat(20_000));
    let borner = borner_instructions(&long);
    assert!(
        borner.len() <= INSTRUCTIONS_MAX_OCTETS,
        "le plafond de 32 Kio est respecté : {}",
        borner.len()
    );
    assert!(
        borner.ends_with(INSTRUCTIONS_COUPES),
        "la coupe est marquée : {borner}"
    );
    let tete = borner.strip_suffix(INSTRUCTIONS_COUPES).unwrap_or_default();
    assert!(tete.starts_with('x'), "le début du texte est conservé");
    assert!(
        tete.chars().skip(1).all(|c| c == '\u{1F600}'),
        "aucun caractère n'est coupé en deux"
    );
    // Plafond 32 768 moins la marque (16) = 32 752 octets ; moins l'octet de décalage, la dernière
    // frontière de caractère usable est 1 + 8 187 × 4 = 32 749, soit 8 188 caractères.
    assert_eq!(tete.len(), 32_749, "la coupe est sur une frontière de caractère");
    assert_eq!(
        tete.chars().count(),
        8_188,
        "la marche arrière s'arrête à la frontière précédente"
    );
}

/// Hôte fixture du `Must` 0.14.0 de `./assemble.sdd` : sa panne sur `session_instructions` —
/// le tour doit échouer, jamais un échec ouvert ni un silence.
struct HoteInstructionsEnPanne;

#[::async_trait::async_trait]
impl crate::lymaille::host::LymailleHost for HoteInstructionsEnPanne {
    async fn session_instructions(
        &self,
        _subject: &str,
        _context: &str,
    ) -> Result<Option<String>, crate::lymaille::host::HostError> {
        Err(crate::lymaille::host::HostError)
    }
}

/// `Must` 0.14.0 de `./assemble.sdd`, sans `Scenario` propre : une panne de l'hôte sur
/// `session_instructions` fait échouer le tour, avec le message fixe [`HOST_INSTRUCTIONS_FAILED`]
/// — comme pour `context_toolsets`, jamais le texte de l'hôte, jamais un échec ouvert ni un
/// silence.
#[tokio::test(flavor = "multi_thread")]
async fn une_panne_de_lhote_sur_les_instructions_fait_echouer_le_tour() {
    let db = db_test().await;
    wire_catalog(&db).await;
    let alice = compte(&db, "alice", false).await;
    put_agent(&db, &alice, &agent_avec_prompt("dev", "Travaille.")).await;
    inserer_contexte(&db, alice.user_id, "moncontexte", &[], &[]).await;
    let mut deps = deps_with(
        db.clone(),
        Arc::new(ScriptedProvider::new(Vec::new())),
        SpyFactory::new(),
    );
    deps.host = Some(Arc::new(HoteInstructionsEnPanne) as SharedHost);
    let session = SessionId::new("s-instructions-panne").expect("identifiant de session de test");
    inserer_session(&deps, &alice, &session, "moncontexte", SessionKind::Work).await;
    let err = assemble_session(&deps, &alice, SessionKind::Work, "dev", &session, None, None)
        .await
        .expect_err("une panne de l'hôte sur les instructions fait échouer le tour");
    assert!(
        matches!(&err, LymailleError::Store(message) if message == HOST_INSTRUCTIONS_FAILED),
        "le tour échoue sur le message fixe, jamais sur un texte d'hôte : {err:?}"
    );
}
