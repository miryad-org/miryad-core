//! Agent externe : pad hors tour et transcription (`src/lymaille/interactive/external.sdd`).
//!
//! Un hôte conduit lui-même une conversation (agent externe, vanyline `app/acp#FR-6`, `FR-8`) en
//! s'appuyant sur les sessions de la librairie : le `rhai_pad` du contexte, avec les droits d'une
//! session ordinaire, et une transcription rangée dans le même magasin, donc listée, cherchée,
//! supprimée et purgée comme les autres. Les méthodes du gestionnaire
//! (`SessionManager::{open_external, external_record, external_pad, external_run_pad}`) vivent dans
//! `./manager.rs` ; ce fichier porte le type des entrées de transcription et l'application pure de
//! ces entrées sur l'état d'une session.
//!
//! « Externe » se lit par `SessionState::is_external` (marque posée par
//! `SessionState::mark_external` à l'ouverture), jamais par une étiquette ni un titre.

use ::lymaille::Redactor;
use ::lymaille::SessionState;
use ::lymaille::Timestamp;

/// Une entrée de transcription d'une session externe (`src/lymaille/interactive/external.sdd`) :
/// un message de l'utilisateur, une réponse de l'assistant, ou un appel d'outil avec son résultat.
/// Le contenu est rangé tel quel par `lymaille` (`SessionState::record_*`) ; le masquage par le
/// `Redactor` de la session est fait ici, avant l'enregistrement.
#[derive(Debug, Clone)]
pub enum ExternalEntry {
    /// Un message de l'utilisateur (`SessionState::record_user`).
    User {
        /// Texte du message, masqué par le `Redactor` avant d'être rangé.
        content: String,
    },
    /// Une réponse de l'assistant, sans raisonnement ni appel d'outil
    /// (`SessionState::record_assistant`).
    Assistant {
        /// Texte de la réponse, masqué par le `Redactor` avant d'être rangé.
        content: String,
    },
    /// Un appel d'outil avec son résultat (`SessionState::record_tool_call`) : l'appel est rangé
    /// comme message d'assistant portant l'appel, puis le résultat.
    ToolCall {
        /// Identifiant de l'appel, corrélation avec le résultat — masqué par le `Redactor`
        /// (Must 0.14.0 de `./external.sdd`).
        call_id: String,
        /// Nom de l'outil appelé — masqué par le `Redactor` (Must 0.14.0 de `./external.sdd`).
        name: String,
        /// Arguments de l'appel, masqués clé par clé par le `Redactor`.
        arguments: serde_json::Value,
        /// Texte du résultat, masqué par le `Redactor`.
        result: String,
        /// L'appel a échoué : le résultat porte alors son texte d'échec dans l'`outcome`.
        is_error: bool,
    },
}

/// Application pure des `entries` sur `state` : chaque contenu passe par le `redactor` de la
/// session avant d'être rangé par les `record_*` de `lymaille`, horodaté de l'instant `at`. Aucune
/// entrée n'est rangée non masquée — la librairie ne masque rien d'elle-même sur ce chemin.
pub(crate) fn appliquer_transcription(
    state: &mut SessionState,
    entries: &[ExternalEntry],
    redactor: &Redactor,
    at: Timestamp,
) {
    for entry in entries {
        match entry {
            ExternalEntry::User { content } => {
                state.record_user(redactor.redact(content), at);
            }
            ExternalEntry::Assistant { content } => {
                state.record_assistant(redactor.redact(content), at);
            }
            ExternalEntry::ToolCall {
                call_id,
                name,
                arguments,
                result,
                is_error,
            } => {
                // 0.14.0 (`./external.sdd`) : le `call_id` et le nom d'outil sont masqués par le
                // même `redactor` que les textes.
                state.record_tool_call(
                    redactor.redact(call_id),
                    redactor.redact(name),
                    redactor.redact_json(arguments),
                    redactor.redact(result),
                    *is_error,
                    at,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
    use std::time::Duration;

    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::Query;
    use serde_json::json;
    use zeroize::Zeroizing;

    use ::lymaille::AgentDefinition;
    use ::lymaille::AgentKind;
    use ::lymaille::AgentStore as _;
    use ::lymaille::CancelHandle;
    use ::lymaille::ContextLevel;
    use ::lymaille::ContextType;
    use ::lymaille::InferenceError;
    use ::lymaille::InferenceFragment;
    use ::lymaille::InferenceRequest;
    use ::lymaille::InferenceResponse;
    use ::lymaille::Message;
    use ::lymaille::ModelProfile;
    use ::lymaille::ProfileStore as _;
    use ::lymaille::Provider;
    use ::lymaille::ProviderLevel;
    use ::lymaille::ProviderStore as _;
    use ::lymaille::SessionError;
    use ::lymaille::SessionFilter;
    use ::lymaille::SessionId;
    use ::lymaille::SessionKind;
    use ::lymaille::SessionStore as _;
    use ::lymaille::SystemClock;
    use ::lymaille::Toolset;
    use ::lymaille::ToolsetContext;
    use ::lymaille::TurnGate;
    use ::lymaille::TurnPermit;

    use super::ExternalEntry;
    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationLimits;
    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationSessions;
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::host_module::HostAccess;
    use crate::lymaille::host_module::HostCall;
    use crate::lymaille::host_module::HostFunction;
    use crate::lymaille::host_module::HostModule;
    use crate::lymaille::host_module::HostModules;
    use crate::lymaille::identity::CallerPrincipal;
    use crate::lymaille::identity::Identity;
    use crate::lymaille::interactive::assemble::AssembleDeps;
    use crate::lymaille::interactive::assemble::DynInference;
    use crate::lymaille::interactive::assemble::InferenceFactory;
    use crate::lymaille::interactive::event::SessionEventKind;
    use crate::lymaille::interactive::event::SessionOutcome;
    use crate::lymaille::interactive::hub::EventHub;
    use crate::lymaille::interactive::hub::Subscription;
    use crate::lymaille::interactive::manager::Limits;
    use crate::lymaille::interactive::manager::ManagerDeps;
    use crate::lymaille::interactive::manager::SessionManager;
    use crate::lymaille::mcp_mount::McpConnectorFactory;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::purge::delete_sessions;
    use crate::lymaille::store::test_support::test_db;
    use crate::users::group;
    use crate::users::membership::sync_group_memberships;
    use crate::users::resolve_user;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentDeps;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentStep;
    use vynil_core::Semver;

    // ── Fixtures ────────────────────────────────────────────────────────────
    //
    // Duplication assumée des idiommes de `./manager/tests.rs` (ce fichier n'est pas dans le
    // `Can modify` de `external.sdd`) : base SQLite mémoire migrée (`test_support::test_db`),
    // catalogue câblé par `root` (profil `qwen`, provider `local` d'auth `FIXED_KEY`), agents et
    // types privés écrits par leur propriétaire, lignes de contextes posées en SQL brut.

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

    /// Définition d'agent de test, profil `qwen`.
    fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
        AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
    }

    /// Écrit un agent privé (par son propriétaire).
    async fn put_agent(db: &DatabaseConnection, owner: &CallerPrincipal, definition: &AgentDefinition) {
        LymailleStores::new(db.clone(), owner.subject.clone())
            .agents()
            .put_agent(definition)
            .await
            .expect("le proprietaire ecrit son agent");
    }

    /// Le JSON du `ContextType` de fixture (nature `session_kind`, agent par défaut).
    fn brut_type(
        name: &str,
        session_kind: Option<SessionKind>,
        default_agent: Option<&str>,
    ) -> serde_json::Value {
        let context_type = ContextType::new(
            name.to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            json!({}),
        )
        .expect("le type de fixture se construit");
        let context_type = match session_kind {
            Some(kind) => context_type
                .with_session_kind(kind)
                .expect("la nature de fixture se pose"),
            None => context_type,
        };
        let context_type = match default_agent {
            Some(agent) => context_type
                .with_default_agent(agent.to_owned())
                .expect("l'agent par défaut de fixture se pose"),
            None => context_type,
        };
        serde_json::to_value(context_type).expect("le type se serialise")
    }

    /// Écrit une ligne de type privé active au nom du `owner_id` (table
    /// `miryad_lymaille_user_context_types`), lue à l'ouverture d'un contexte personnel.
    #[allow(
        clippy::too_many_arguments,
        reason = "external.sdd : fixture dupliquée de manager/tests.rs, même forme que put_type_prive"
    )]
    async fn put_type_prive(
        db: &DatabaseConnection,
        owner_id: i32,
        name: &str,
        session_kind: Option<SessionKind>,
        default_agent: Option<&str>,
        allowed: &[&str],
    ) {
        let active = brut_type(name, session_kind, default_agent);
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_user_context_types"))
            .columns([
                "owner_id",
                "name",
                "version",
                "allowed_agents",
                "active",
                "draft",
                "created_at",
            ])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(name),
                Expr::val("1.0.0"),
                Expr::val(serde_json::Value::Array(
                    allowed.iter().map(|agent| json!(*agent)).collect(),
                )),
                Expr::val(active),
                Expr::null(),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de type privé insérée");
    }

    /// Ligne de contexte privé `(owner, name)` de type `context_type`, listant `toolsets` (la
    /// liste du contexte est la source des toolsets de la session — DEC-32).
    async fn inserer_contexte_prive(
        db: &DatabaseConnection,
        owner_id: i32,
        name: &str,
        context_type: &str,
        toolsets: &[&str],
    ) {
        let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
            .expect("le contexte de fixture se construit");
        for toolset in toolsets {
            context = context
                .with_toolset((*toolset).to_owned())
                .expect("la liste du contexte accepte le toolset");
        }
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

    /// Toolset privé offrant la fonction Rhai `ping` qui répond « pong » — la fonction appelée par
    /// le pad du `Scenario` « le pad d'un agent externe a les droits de l'utilisateur ».
    fn toolset_ext() -> Toolset {
        Toolset::new(
            "ext".to_owned(),
            "le toolset externe".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "fn ping() { \"pong\" }".to_owned(),
        )
        .expect("le toolset de fixture se construit")
    }

    /// Écrit la version **active** d'un toolset privé au table privée de `owner_id`.
    async fn put_toolset_prive_actif(db: &DatabaseConnection, owner_id: i32, toolset: &Toolset) {
        let active = serde_json::to_value(toolset).expect("l'actif se serialise");
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_toolsets"))
            .columns([
                Alias::new("owner_id"),
                Alias::new("toolset_id"),
                Alias::new("version"),
                Alias::new("active"),
                Alias::new("draft"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(toolset.name()),
                Expr::val(toolset.version().to_string()),
                Expr::val(active),
                Expr::val(serde_json::Value::Null),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne active de toolset prive inseree");
    }

    /// Le décor d'un agent externe : catalogue, agent `dev` (`Work`) privé d'alice, type `t`
    /// (`Work`, défaut `dev`, autorisé `dev`) et contexte privé `c1` de ce type. `avec_toolset`
    /// ajoute le toolset `ext` au contexte et l'écrit actif au propriétaire. Rend le principal
    /// d'alice.
    async fn setup_externe(db: &DatabaseConnection, avec_toolset: bool) -> CallerPrincipal {
        wire_catalog(db).await;
        let alice = compte(db, "alice", false).await;
        put_agent(db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type_prive(
            db,
            alice.user_id,
            "t",
            Some(SessionKind::Work),
            Some("dev"),
            &["dev"],
        )
        .await;
        let toolsets: &[&str] = if avec_toolset { &["ext"] } else { &[] };
        inserer_contexte_prive(db, alice.user_id, "c1", "t", toolsets).await;
        if avec_toolset {
            let ext = toolset_ext();
            put_toolset_prive_actif(db, alice.user_id, &ext).await;
        }
        alice
    }

    // ── Doubles d'inférence ─────────────────────────────────────────────────

    /// Compteur des appels au modèle : `fabrications` (client construit) et `requetes` (appel
    /// `complete`/`stream`). Le `Scenario` « pas de tour ordinaire sur une session externe » prouve
    /// qu'aucune requête ne part au modèle ; le pad hors tour ne fait aucune requête non plus.
    #[derive(Default)]
    struct CompteurModele {
        fabrications: AtomicUsize,
        requetes: AtomicUsize,
    }

    /// Fabrique d'inférence qui compte et rend un provider qui compte lui aussi.
    struct FabriqueComptee(Arc<CompteurModele>);

    impl InferenceFactory for FabriqueComptee {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            self.0.fabrications.fetch_add(1, AtomicOrdering::SeqCst);
            Arc::new(ProviderComptee(Arc::clone(&self.0)))
        }
    }

    /// Réponse finale vide — jamais rendue sur ces chemins (le pad et le refus n'appellent pas le
    /// modèle) ; si elle l'était, le compteur `requetes` le trahit.
    fn reponse_vide() -> InferenceResponse {
        InferenceResponse::new(Message::assistant(String::new(), None, Vec::new()), None)
    }

    /// Client d'inférence qui compte chaque requête avant de rendre une réponse vide.
    struct ProviderComptee(Arc<CompteurModele>);

    impl DynInference for ProviderComptee {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
            self.0.requetes.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(std::future::ready(Ok(reponse_vide())))
        }

        fn stream_dyn<'a>(
            &'a self,
            _request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
            self.0.requetes.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(std::future::ready(Ok(reponse_vide())))
        }

        fn stream_events_dyn<'a>(
            &'a self,
            _request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + 'a>> {
            self.0.requetes.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(std::future::ready(Ok(reponse_vide())))
        }
    }

    /// Fabrique MCP sans usage : aucun rôle MCP dans les fixtures, donc jamais appelée.
    struct NoMcp;

    impl McpConnectorFactory for NoMcp {
        fn make(
            &self,
            _url: &str,
            _request_timeout: std::time::Duration,
            _connect_timeout: std::time::Duration,
            _auth: Option<Arc<dyn crate::lymaille::mcp_mount::DynMcpAuth>>,
        ) -> Arc<dyn crate::lymaille::mcp_mount::DynMcpConnector> {
            Arc::new(NoConnector)
        }
    }

    struct NoConnector;

    impl ::lymaille::McpLister for NoConnector {
        fn list_tools(
            &self,
        ) -> impl Future<Output = Result<Vec<::lymaille::McpTool>, ::lymaille::McpError>> + Send {
            std::future::ready(Ok(Vec::new()))
        }
    }

    impl ::lymaille::McpConnector for NoConnector {
        fn call_tool(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> impl Future<Output = Result<serde_json::Value, ::lymaille::McpError>> + Send {
            std::future::ready(Ok(json!({})))
        }

        fn reconnect(&self) -> impl Future<Output = ()> + Send {
            std::future::ready(())
        }
    }

    /// Résolveur de secrets de test : la référence `FIXED_KEY` rend `cle-fixe` (le secret masqué
    /// des transcriptions), toute autre référence est refusée.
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

    /// Dépendances de test : fabrique d'inférence comptée, connecteurs MCP sans usage, horloge
    /// système, limites par défaut.
    fn deps_ext(db: DatabaseConnection, inference: Arc<dyn InferenceFactory>) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub: Arc::new(EventHub::new(None, 256)),
                clock: Arc::new(SystemClock::new()),
                host: None,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: None,
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate: TurnGate::new(),
            turn_lock: None,
            limits: Limits::default(),
        }
    }

    /// Lecture de l'état persisté de la session `id` pour `subject`.
    async fn etat(
        db: &DatabaseConnection,
        subject: &str,
        id: &SessionId,
    ) -> Option<::lymaille::SessionState> {
        LymailleStores::new(db.clone(), subject.to_owned())
            .sessions()
            .load(id)
            .await
            .expect("la session se relit")
    }

    // ── Fixtures du pad bloqué ──────────────────────────────────────────────
    //
    // Les Scenarios « un enregistrement pendant un pad n'est pas perdu » et « pas de
    // suppression pendant un pad » bloquent un pad dans une fonction du contexte : un module
    // d'hôte fixture (précédent : `Temoignage` de ./assemble/tests.rs) dont la fonction signale
    // son entrée puis bloque le thread du script — le script court sur un thread dédié
    // (`evaluate_on_thread` de `lymaille`), donc le blocage n'emprisonne pas la boucle tokio.

    /// Le module d'hôte fixture `gate` : `attendre()` pose `entre` puis bloque sur la barrière —
    /// le test (deuxième parti) la lève pour libérer le pad.
    struct Bloqueur {
        entre: Arc<AtomicBool>,
        barriere: Arc<std::sync::Barrier>,
    }

    impl Bloqueur {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entre: Arc::new(AtomicBool::new(false)),
                barriere: Arc::new(std::sync::Barrier::new(2)),
            })
        }
    }

    impl HostModule for Bloqueur {
        fn name(&self) -> &'static str {
            "gate"
        }
        fn access(&self) -> HostAccess {
            HostAccess::Authenticated
        }
        fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
            let entre = Arc::clone(&self.entre);
            let barriere = Arc::clone(&self.barriere);
            vec![HostFunction {
                name: "attendre",
                params: 0,
                call: Arc::new(move |_args: &mut [rhai::Dynamic]| {
                    entre.store(true, AtomicOrdering::SeqCst);
                    barriere.wait();
                    Ok(rhai::Dynamic::from("bloque puis libere"))
                }),
            }]
        }
    }

    /// Porte de tour partagée de test : l'ensemble des sessions tenues est observable et le
    /// signal de perte de bail peut être déclenché pendant un pad.
    struct PorteDeTest {
        active: Arc<std::sync::Mutex<std::collections::HashSet<SessionId>>>,
        lost: CancelHandle,
    }

    impl PorteDeTest {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                active: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
                lost: CancelHandle::new(),
            })
        }

        fn est_pris(&self, id: &SessionId) -> bool {
            self.active
                .lock()
                .expect("verrou de la table active")
                .contains(id)
        }

        fn signal_perte(&self) {
            self.lost.cancel();
        }
    }

    impl ::lymaille::TurnLock for PorteDeTest {
        fn try_begin(
            &self,
            session: SessionId,
        ) -> Pin<Box<dyn Future<Output = Result<TurnPermit, SessionError>> + Send>> {
            let active = Arc::clone(&self.active);
            let lost = self.lost.clone();
            Box::pin(async move {
                let inserted = active
                    .lock()
                    .expect("verrou de la table active")
                    .insert(session.clone());
                if !inserted {
                    return Err(SessionError::TurnActive(session));
                }
                let table = Arc::clone(&active);
                let relache = session.clone();
                Ok(TurnPermit::new(
                    session,
                    move || {
                        let _retire = table.lock().expect("verrou de la table active").remove(&relache);
                    },
                    lost,
                ))
            })
        }
    }

    /// Toolset privé qui relais le module d'hôte `gate` : la dépendance déclarée est ce qui rend
    /// le module appelable (DEC-32 — motif de `toolset_important` de ./assemble/tests.rs).
    fn toolset_bloquant() -> Toolset {
        Toolset::new(
            "ext".to_owned(),
            "le toolset externe".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "import \"gate\" as g;\nfn bloquer() { g::attendre() }".to_owned(),
        )
        .expect("le toolset de fixture se construit")
        .with_dependency("gate".to_owned())
        .expect("la dépendance du module d'hôte est acceptée")
    }

    /// Le décor d'un pad bloqué : comme `setup_externe`, mais le toolset `ext` relais le module
    /// d'hôte fixture `gate` (dépendance déclarée). Rend le principal d'alice et le bloqueur —
    /// `wait_pad_bloque` attend son entrée, la barrière le libère.
    async fn setup_bloquant(db: &DatabaseConnection) -> (CallerPrincipal, Arc<Bloqueur>) {
        wire_catalog(db).await;
        let alice = compte(db, "alice", false).await;
        put_agent(db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type_prive(
            db,
            alice.user_id,
            "t",
            Some(SessionKind::Work),
            Some("dev"),
            &["dev"],
        )
        .await;
        inserer_contexte_prive(db, alice.user_id, "c1", "t", &["ext"]).await;
        let ext = toolset_bloquant();
        put_toolset_prive_actif(db, alice.user_id, &ext).await;
        (alice, Bloqueur::new())
    }

    /// Attend (5 s max) que la fonction bloquante ait été appelée — le pad est lancé et tient ses
    /// verrous et permis (motif de `wait_entered` de ./manager/tests.rs).
    async fn wait_pad_bloque(bloqueur: &Bloqueur) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !bloqueur.entre.load(AtomicOrdering::SeqCst) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le pad n'a jamais atteint la fonction bloquante"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Draine les événements jusqu'à `TurnEnded` (ou 5 s) ; la liste des kinds reçus
    /// (dupliqué de ./manager/tests.rs — ce fichier n'y est pas dans le `Can modify`).
    async fn drain(sub: &mut Subscription) -> Vec<SessionEventKind> {
        let mut kinds = Vec::new();
        loop {
            let rendu = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await
                .expect("un evenement arrive avant 5 s");
            let kind = rendu.expect("le canal est ouvert").kind;
            let termine = matches!(kind, SessionEventKind::TurnEnded { .. });
            kinds.push(kind);
            if termine {
                return kinds;
            }
        }
    }

    /// Le refus d'une fonction externe : le même `NotFound` indiscernable, quelle que soit la
    /// session (inconnue, d'un autre sujet, non externe, fermée).
    async fn refuse_not_found<T, F>(future: F, motif: &str)
    where
        F: Future<Output = Result<T, LymailleError>>,
        T: std::fmt::Debug,
    {
        let err = future.await.expect_err(motif);
        assert!(matches!(err, LymailleError::NotFound(_)), "{motif} : {err}");
    }

    /// L'entrée de refus : un message utilisateur qui ne doit jamais être écrit.
    fn entree_rien() -> ExternalEntry {
        ExternalEntry::User {
            content: "rien".to_owned(),
        }
    }

    /// Vérifie les trois entrées de la transcription une à une dans l'historique : message
    /// utilisateur masqué, appel (`call_id`, nom, arguments) et son résultat masqués, réponse
    /// masquée — plus aucune occurrence du secret.
    fn verifier_transcription_masquee(messages: &[Message]) {
        assert_eq!(
            messages.len(),
            4,
            "trois entrées, l'appel en fait porter deux : {messages:?}"
        );
        // 1. Le message de l'utilisateur, masqué.
        match messages.first() {
            Some(Message::User { content, .. }) => {
                assert_eq!(
                    content, "bonjour *redacted secret*",
                    "le message est masqué : {content}"
                );
            }
            autre => panic!("un message utilisateur attendu : {autre:?}"),
        }
        // 2. L'appel d'outil : `call_id` et nom masqués par le même redactor, arguments masqués
        // clé par clé — puis le résultat, masqué, portant le même `call_id` et le même nom.
        match messages.get(1) {
            Some(Message::Assistant { tool_calls, .. }) => {
                let appel = tool_calls
                    .first()
                    .expect("l'appel est porté par le message d'assistant");
                assert_eq!(
                    appel.id(),
                    "c-*redacted secret*",
                    "le call_id est masqué par le redactor"
                );
                assert_eq!(
                    appel.name(),
                    "ping-*redacted secret*",
                    "le nom d'outil est masqué par le redactor"
                );
                assert_eq!(
                    appel.arguments(),
                    &json!({ "jeton": "*redacted secret*" }),
                    "les arguments sont masqués clé par clé"
                );
            }
            autre => panic!("un message d'assistant portant l'appel attendu : {autre:?}"),
        }
        match messages.get(2) {
            Some(Message::ToolResult {
                call_id,
                tool,
                content,
                ..
            }) => {
                assert_eq!(
                    call_id, "c-*redacted secret*",
                    "le call_id du résultat est masqué"
                );
                assert_eq!(tool, "ping-*redacted secret*", "le nom du résultat est masqué");
                assert_eq!(
                    content, "valeur *redacted secret*",
                    "le résultat est masqué : {content}"
                );
            }
            autre => panic!("le résultat de l'appel est attendu : {autre:?}"),
        }
        // 3. La réponse de l'assistant, masquée.
        match messages.get(3) {
            Some(Message::Assistant { content, .. }) => {
                assert_eq!(
                    content, "réponse *redacted secret*",
                    "la réponse est masquée : {content}"
                );
            }
            autre => panic!("une réponse d'assistant attendue : {autre:?}"),
        }
        // Plus une occurrence de `cle-fixe` dans tout l'historique : la substitution du
        // redactor à la place.
        let brut = serde_json::to_string(messages).expect("l'historique se sérialise");
        assert!(
            !brut.contains("cle-fixe"),
            "aucun secret en clair dans l'historique : {brut}"
        );
        assert!(
            brut.contains("*redacted secret*"),
            "les secrets sont masqués par la substitution du redactor : {brut}"
        );
    }

    /// Le provider du profil `qwen` passe en auth refusée : la référence `AUTRE_CLE` est
    /// refusée par le résolveur de test (`FixedSecret` ne résout que `FIXED_KEY`).
    async fn provider_refuse(db: &DatabaseConnection) {
        LymailleStores::new(db.clone(), "root".to_owned())
            .providers()
            .put_provider(
                &Provider::new(
                    "local".to_owned(),
                    "openai".to_owned(),
                    "http://inference.invalid/v1".to_owned(),
                    Some("AUTRE_CLE".to_owned()),
                    ProviderLevel::User,
                )
                .expect("des references simples font un provider"),
            )
            .await
            .expect("l'admin réécrit le provider");
    }

    /// Un tour ordinaire sur une autre session échoue comme avant : l'assemblage nomme son
    /// étape, la réponse est le texte fixe, le fournisseur n'est jamais appelé.
    async fn verifier_tour_ordinaire_echoue(manager: &SessionManager, compteur: &CompteurModele) {
        let ordinaire = manager
            .open("alice", "c1", None)
            .await
            .expect("une session ordinaire s'ouvre");
        let mut sub = manager
            .subscribe("alice", &ordinaire.id)
            .await
            .expect("l'abonnement de la propriétaire réussit");
        manager
            .send("alice", &ordinaire.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lancé");
        let kinds = drain(&mut sub).await;
        match kinds.last() {
            Some(SessionEventKind::TurnEnded {
                outcome: SessionOutcome::Failed,
                response,
                code,
                ..
            }) => {
                assert_eq!(
                    response, "session assembly failed",
                    "la réponse est le texte fixe, sans détail d'erreur"
                );
                assert_eq!(
                    code.as_deref(),
                    Some("provider_unavailable"),
                    "la clé refusée nomme son étape : {kinds:?}"
                );
            }
            autre => panic!("TurnEnded failed attendu en dernier : {autre:?} ({kinds:?})"),
        }
        assert!(
            compteur.requetes.load(AtomicOrdering::SeqCst) == 0,
            "le fournisseur n'est jamais appelé : l'assemblage a échoué à la clé"
        );
    }

    // ── Fixtures de la table des pilotes (Must 0.14.0 « surveillance ») ─────
    //
    // Dupliqués de ./manager/tests.rs (ce fichier n'y est pas dans le `Can modify`) : une table
    // dont le step ne lance aucun run — l'assemblage n'en crée qu'un pilote, jamais un run.

    /// Inférence qui ne revient jamais : le step de la table ne lance aucun run dans ce
    /// `Scenario`. Le trait de `../../workflow/subagent_step.rs` se nomme par son chemin complet
    /// (motif de `./manager/tests.rs`).
    #[cfg(feature = "workflow")]
    struct JamaisInference;

    #[cfg(feature = "workflow")]
    impl crate::workflow::subagent_step::DynInference for JamaisInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + '_>,
        > {
            Box::pin(std::future::pending())
        }

        fn stream_dyn<'a>(
            &'a self,
            request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(&str) + Send + 'a),
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
        > {
            self.complete_dyn(request)
        }

        fn stream_events_dyn<'a>(
            &'a self,
            request: InferenceRequest,
            _fragments: &'a mut (dyn FnMut(InferenceFragment) + Send + 'a),
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + 'a>,
        > {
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

    /// La table des pilotes de test : bornes par défaut, step sans run (motif de
    /// `table_pilotes_avec` de ./manager/tests.rs).
    #[cfg(feature = "workflow")]
    fn table_pilotes(db: DatabaseConnection) -> Arc<DelegationSessions> {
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
            Arc::new(JamaisFabrique),
        );
        Arc::new(
            DelegationSessions::new(DelegationLimits::default(), Arc::new(step))
                .expect("la table de test se construit"),
        )
    }

    // ── Scenario: le pad d'un agent externe a les droits de l'utilisateur ───

    #[tokio::test(flavor = "multi_thread")]
    async fn le_pad_d_un_agent_externe_a_les_droits_de_l_utilisateur() {
        let db = test_db().await;
        let _alice = setup_externe(&db, true).await;
        let _bob = compte(&db, "bob", false).await;
        let compteur = Arc::new(CompteurModele::default());
        let manager = SessionManager::new(deps_ext(
            db.clone(),
            Arc::new(FabriqueComptee(Arc::clone(&compteur))),
        ));
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre sur le contexte d'alice");

        // Le pad d'alice appelle la fonction du toolset du contexte : elle répond comme dans une
        // session ordinaire, sans aucune requête au modèle.
        let (texte, echoue) = manager
            .external_run_pad("alice", &id, None, "ext::ping()", &CancelHandle::new())
            .await
            .expect("le pad d'alice court");
        assert!(!echoue, "le script n'a pas échoué : {texte}");
        assert!(
            texte.contains("pong"),
            "la fonction du toolset répond dans le pad : {texte}"
        );
        assert_eq!(
            compteur.requetes.load(AtomicOrdering::SeqCst),
            0,
            "le pad hors tour ne fait aucune requête au modèle"
        );

        // Pour Bob sur la même session : refus indiscernable d'une session inconnue, sans
        // exécution (le contrôle de propriété précède l'assemblage).
        let refusee = manager
            .external_run_pad("bob", &id, None, "ext::ping()", &CancelHandle::new())
            .await
            .expect_err("bob n'exécute pas le pad de la session d'une autre");
        assert!(
            matches!(refusee, LymailleError::NotFound(_)),
            "le refus de bob est un NotFound indiscernable : {refusee}"
        );
        assert!(
            refusee.to_string().contains("MRD-LYMAILLE-010"),
            "le refus cite NotFound (MRD-LYMAILLE-010) : {refusee}"
        );
        assert_eq!(
            compteur.requetes.load(AtomicOrdering::SeqCst),
            0,
            "le refus de bob n'exécute aucun script ni requête"
        );
    }

    // ── Scenario: la transcription rejoint les conversations ────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn la_transcription_rejoint_les_conversations() {
        let db = test_db().await;
        let _alice = setup_externe(&db, false).await;
        let compteur = Arc::new(CompteurModele::default());
        let manager = SessionManager::new(deps_ext(
            db.clone(),
            Arc::new(FabriqueComptee(Arc::clone(&compteur))),
        ));
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        // Un message, un appel d'outil avec son résultat, une réponse — chacun portant le secret
        // `cle-fixe` (résolu par le résolveur de test pour le provider du profil). Le `call_id` et
        // le nom portent aussi le secret : le Must 0.14.0 les masque par le même redactor.
        manager
            .external_record(
                "alice",
                &id,
                &[
                    ExternalEntry::User {
                        content: "bonjour cle-fixe".to_owned(),
                    },
                    ExternalEntry::ToolCall {
                        call_id: "c-cle-fixe".to_owned(),
                        name: "ping-cle-fixe".to_owned(),
                        arguments: json!({ "jeton": "cle-fixe" }),
                        result: "valeur cle-fixe".to_owned(),
                        is_error: false,
                    },
                    ExternalEntry::Assistant {
                        content: "réponse cle-fixe".to_owned(),
                    },
                ],
            )
            .await
            .expect("la transcription est rangée");

        // La session figure dans la liste des conversations d'alice.
        let conversations = manager
            .list("alice", &SessionFilter::new())
            .await
            .expect("la liste se lit");
        assert!(
            conversations.iter().any(|conversa| conversa.id() == &id),
            "la session externe figure dans la liste des conversations"
        );

        // L'historique porte les trois entrées, une à une, secrets masqués — l'appel en fait
        // porter deux (l'appel porté par un message d'assistant, puis son résultat).
        let state = etat(&db, "alice", &id).await.expect("la session est persistée");
        verifier_transcription_masquee(state.history().messages());

        // Supprimée, elle n'a plus aucune ligne.
        delete_sessions(&db, "alice", &[id.as_str().to_owned()])
            .await
            .expect("la session se supprime");
        assert!(
            etat(&db, "alice", &id).await.is_none(),
            "plus aucune ligne après suppression"
        );
        assert!(
            !manager
                .list("alice", &SessionFilter::new())
                .await
                .expect("la liste se relit")
                .iter()
                .any(|conversa| conversa.id() == &id),
            "la session supprimée ne figure plus dans la liste"
        );
    }

    // ── Scenario: pas de tour ordinaire sur une session externe ─────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn pas_de_tour_ordinaire_sur_une_session_externe() {
        let db = test_db().await;
        let _alice = setup_externe(&db, false).await;
        let compteur = Arc::new(CompteurModele::default());
        let manager = SessionManager::new(deps_ext(
            db.clone(),
            Arc::new(FabriqueComptee(Arc::clone(&compteur))),
        ));
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        // Un message envoyé par la route ordinaire est refusé à message fixe.
        let erreur = manager
            .send("alice", &id, "bonjour".to_owned(), None)
            .await
            .expect_err("un tour ordinaire est refusé sur une session externe");
        assert!(
            matches!(
                &erreur,
                LymailleError::InvalidDefinition(message) if message == "external session does not accept turns"
            ),
            "le refus est à message fixe : {erreur}"
        );
        // La reprise est refusée comme un tour ordinaire.
        let reprise = manager
            .resume("alice", &id)
            .await
            .expect_err("la reprise est refusée sur une session externe");
        assert!(
            matches!(
                &reprise,
                LymailleError::InvalidDefinition(message) if message == "external session does not accept turns"
            ),
            "la reprise est refusée à message fixe : {reprise}"
        );
        // Aucune requête ne part au modèle : ni assemblage, ni appel.
        assert_eq!(
            compteur.fabrications.load(AtomicOrdering::SeqCst),
            0,
            "aucun assemblage (donc aucune requête) ne part au modèle"
        );
        assert_eq!(
            compteur.requetes.load(AtomicOrdering::SeqCst),
            0,
            "aucune requête ne part au modèle"
        );
    }

    // ── Scenario: un enregistrement pendant un pad n'est pas perdu ──────────

    /// Must 0.14.0 (exclusivité) : `external_record` et `external_run_pad` d'une même session
    /// sont sérialisés par le gestionnaire (verrou par session, chargement compris) — un
    /// enregistrement demandé pendant un pad attend sa fin, et l'état final porte les entrées
    /// enregistrées et les variables du pad.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_enregistrement_pendant_un_pad_n_est_pas_perdu() {
        let db = test_db().await;
        let (_alice, bloqueur) = setup_bloquant(&db).await;
        let compteur = Arc::new(CompteurModele::default());
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let mut host_modules = HostModules::new();
        let module: Arc<dyn HostModule> = bloqueur.clone();
        host_modules
            .register(module)
            .expect("le module gate s'enregistre");
        deps.assemble.host_modules = Arc::new(host_modules);
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        // Le pad bloque dans la fonction du contexte : il tient le verrou de session et les
        // permis de tour.
        let session = id.clone();
        let cancel = CancelHandle::new();
        let gestionnaire = manager.clone();
        let pad = tokio::spawn(async move {
            gestionnaire
                .external_run_pad(
                    "alice",
                    &session,
                    None,
                    "let note = ext::bloquer(); note",
                    &cancel,
                )
                .await
        });
        wait_pad_bloque(&bloqueur).await;

        // L'enregistrement demandé pendant le pad attend sa fin — il n'est ni perdu, ni exécuté
        // par-dessus le pad.
        let session = id.clone();
        let gestionnaire = manager.clone();
        let record = tokio::spawn(async move {
            gestionnaire
                .external_record(
                    "alice",
                    &session,
                    &[ExternalEntry::User {
                        content: "pendant le pad".to_owned(),
                    }],
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !record.is_finished(),
            "l'enregistrement attend la fin du pad (verrou par session)"
        );

        // Libération du pad : il se termine, l'enregistrement suit.
        bloqueur.barriere.wait();
        let (texte, echoue) = pad
            .await
            .expect("la tâche du pad se rejoint")
            .expect("le pad court");
        assert!(!echoue, "le script n'a pas échoué : {texte}");
        assert!(
            texte.contains("bloque puis libere"),
            "le pad se termine après la libération : {texte}"
        );
        record
            .await
            .expect("la tâche d'enregistrement se rejoint")
            .expect("l'enregistrement est rangé");

        // L'état final porte les entrées enregistrées et les variables du pad.
        let state = etat(&db, "alice", &id).await.expect("la session se relit");
        assert!(state.is_external(), "la session reste externe");
        let messages = state.history().messages();
        assert_eq!(
            messages.len(),
            1,
            "seule l'entrée de l'enregistrement est rangée : {messages:?}"
        );
        match messages.first() {
            Some(Message::User { content, .. }) => {
                assert_eq!(
                    content, "pendant le pad",
                    "l'entrée enregistrée est portée : {content}"
                );
            }
            autre => panic!("le message de l'enregistrement est attendu : {autre:?}"),
        }
        assert!(
            state.variables().contains_key("note"),
            "les variables du pad sont portées : {:?}",
            state.variables()
        );
    }

    // ── Scenario: pas de suppression pendant un pad ─────────────────────────

    /// Must 0.14.0 (exclusivité) : `external_run_pad` tient le permis de session d'un tour
    /// ordinaire — pendant un pad la session est vue « en tour » : c'est le verrou que lit la
    /// route `POST /conversations/delete` (`../http/routes.rs`, hors `Can modify` — le test
    /// prouve le verrou lui-même), elle la refuse comme pour un tour actif ; la suppression
    /// réussit après la fin du pad.
    #[tokio::test(flavor = "multi_thread")]
    async fn pas_de_suppression_pendant_un_pad() {
        let db = test_db().await;
        let (_alice, bloqueur) = setup_bloquant(&db).await;
        let compteur = Arc::new(CompteurModele::default());
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let mut host_modules = HostModules::new();
        let module: Arc<dyn HostModule> = bloqueur.clone();
        host_modules
            .register(module)
            .expect("le module gate s'enregistre");
        deps.assemble.host_modules = Arc::new(host_modules);
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        let session = id.clone();
        let cancel = CancelHandle::new();
        let gestionnaire = manager.clone();
        let pad = tokio::spawn(async move {
            gestionnaire
                .external_run_pad("alice", &session, None, "ext::bloquer()", &cancel)
                .await
        });
        wait_pad_bloque(&bloqueur).await;

        // Pendant le pad, la session est vue « en tour » : la suppression demandée est refusée
        // comme pour un tour actif.
        assert!(
            manager.turn_active(&id),
            "la session est vue « en tour » pendant le pad"
        );

        // Libération : le pad se termine, le permis de tour est rendu.
        bloqueur.barriere.wait();
        let (_texte, echoue) = pad
            .await
            .expect("la tâche du pad se rejoint")
            .expect("le pad court");
        assert!(!echoue, "le script n'a pas échoué");
        assert!(
            !manager.turn_active(&id),
            "le permis de tour est rendu à la fin du pad"
        );

        // La suppression réussit après la fin du pad : plus aucune ligne.
        delete_sessions(&db, "alice", &[id.as_str().to_owned()])
            .await
            .expect("la session se supprime");
        assert!(
            etat(&db, "alice", &id).await.is_none(),
            "plus aucune ligne après suppression"
        );
    }

    // ── Scenario: les refus des fonctions externes ──────────────────────────

    /// Must : toute fonction refuse, comme une session inconnue, la session d'un autre sujet, la
    /// session non externe et — 0.14.0 — la session fermée ; `send_with_images` est refusé sur
    /// une session externe à message fixe. Chacun est refusé sans rien écrire : historiques
    /// vides, aucune fabrication de client d'inférence.
    #[tokio::test(flavor = "multi_thread")]
    async fn les_refus_des_fonctions_externes() {
        let db = test_db().await;
        let _alice = setup_externe(&db, false).await;
        let _bob = compte(&db, "bob", false).await;
        let compteur = Arc::new(CompteurModele::default());
        let manager = SessionManager::new(deps_ext(
            db.clone(),
            Arc::new(FabriqueComptee(Arc::clone(&compteur))),
        ));
        // Une session ordinaire d'Ana, une session externe d'Ana, une session externe fermée.
        let ordinaire = manager
            .open("alice", "c1", None)
            .await
            .expect("une session ordinaire s'ouvre");
        let externe = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");
        let fermee = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");
        manager.close("alice", &fermee).await;

        // Les trois fonctions rendent le même NotFound indiscernable, pour la session ordinaire,
        // pour Bob sur la session externe d'Ana (cloisonnement) et pour la session fermée
        // (0.14.0 — comme `send`).
        for (sujet, session, motif) in [
            (
                "alice",
                &ordinaire.id,
                "une session non externe est refusée aux fonctions externes",
            ),
            ("bob", &externe, "la session d'un autre sujet est refusée"),
            (
                "alice",
                &fermee,
                "une session fermée est refusée aux fonctions externes",
            ),
        ] {
            refuse_not_found(manager.external_record(sujet, session, &[entree_rien()]), motif).await;
            refuse_not_found(manager.external_pad(sujet, session), motif).await;
            refuse_not_found(
                manager.external_run_pad(sujet, session, None, "ext::ping()", &CancelHandle::new()),
                motif,
            )
            .await;
        }

        // `send_with_images` sur la session externe : refus à message fixe.
        let refusal = manager
            .send_with_images("alice", &externe, "bonjour".to_owned(), None, Vec::new())
            .await
            .expect_err("un tour ordinaire est refusé sur une session externe");
        assert!(
            matches!(
                &refusal,
                LymailleError::InvalidDefinition(message) if message == "external session does not accept turns"
            ),
            "le refus est à message fixe : {refusal}"
        );

        // Sans rien écrire : historiques vides, aucune fabrication de client d'inférence.
        for session in [&ordinaire.id, &externe, &fermee] {
            let state = etat(&db, "alice", session).await.expect("la session se relit");
            assert!(
                state.history().messages().is_empty(),
                "aucune entrée n'a été écrite : {session:?}"
            );
        }
        assert_eq!(
            compteur.fabrications.load(AtomicOrdering::SeqCst),
            0,
            "aucun assemblage n'est parti au modèle"
        );
        assert_eq!(
            compteur.requetes.load(AtomicOrdering::SeqCst),
            0,
            "aucune requête n'est partie au modèle"
        );
    }

    // ── Scenario: la clé non résolue et les secrets ─────────────────────────

    /// Must 0.14.0 : sur le chemin externe seul, une référence de clé refusée par le résolveur
    /// n'interrompt ni l'assemblage du pad ni `external_record` (clé absente, masquage sur le
    /// jeton seul) ; un tour ordinaire continue d'échouer comme avant (`provider_unavailable`).
    #[tokio::test(flavor = "multi_thread")]
    async fn la_cle_non_resolue_et_les_secrets() {
        let db = test_db().await;
        let _alice = setup_externe(&db, false).await;
        // Le provider du profil `qwen` passe en auth refusée : la référence `AUTRE_CLE` est
        // refusée par le résolveur de test (`FixedSecret` ne résout que `FIXED_KEY`).
        provider_refuse(&db).await;
        let compteur = Arc::new(CompteurModele::default());
        let manager = SessionManager::new(deps_ext(
            db.clone(),
            Arc::new(FabriqueComptee(Arc::clone(&compteur))),
        ));
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        // Le pad réussit malgré la clé refusée ; le texte rendu porte le jeton de l'appelant —
        // masqué par le redactor (jeton seul, la clé est absente). Le script pose aussi le jeton
        // dans une variable : une variable portant un secret est écartée de l'état persisté, pas
        // masquée — l'état ne porte donc ni le texte ni la variable.
        let jeton = "jeton-de-test-externe";
        let (texte, echoue) = manager
            .external_run_pad(
                "alice",
                &id,
                Some(Zeroizing::new(jeton.to_owned())),
                "let j = \"jeton-de-test-externe\"; j",
                &CancelHandle::new(),
            )
            .await
            .expect("le pad réussit malgré la clé refusée");
        assert!(!echoue, "le script n'a pas échoué : {texte}");
        assert!(
            texte.contains("*redacted secret*"),
            "le jeton est masqué dans le texte rendu : {texte}"
        );
        assert!(
            !texte.contains(jeton),
            "le texte rendu ne porte plus le jeton : {texte}"
        );

        // L'état ne porte pas le jeton ; la session reste externe.
        let state = etat(&db, "alice", &id).await.expect("la session se relit");
        assert!(state.is_external(), "la session reste externe");
        let brut = state.to_json().expect("l'état se sérialise");
        assert!(!brut.contains(jeton), "l'état ne porte pas le jeton : {brut}");

        // `external_record` suit la même règle : la clé refusée n'interrompt pas la
        // transcription.
        manager
            .external_record(
                "alice",
                &id,
                &[ExternalEntry::User {
                    content: "transcription".to_owned(),
                }],
            )
            .await
            .expect("la transcription est rangée malgré la clé refusée");
        let state = etat(&db, "alice", &id).await.expect("la session se relit");
        assert!(
            state.is_external(),
            "la session reste externe avec sa transcription"
        );
        assert!(
            !state.history().messages().is_empty(),
            "la transcription est rangée"
        );

        // Un tour ordinaire sur une autre session échoue comme avant.
        verifier_tour_ordinaire_echoue(&manager, &compteur).await;
    }

    // ── Must 0.14.0 : permis refusé → Conflict("turn active") ───────────────

    /// Must 0.14.0 (exclusivité) : `external_record` et `external_run_pad` tiennent chacun le
    /// permis de session d'un tour ordinaire ; un permis refusé répond `Conflict("turn active")`
    /// — sans exécution ni écriture. La porte est clonée avant la construction du gestionnaire
    /// (les clones partagent son état) pour activer un tour sur la session.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_tour_actif_refuse_les_fonctions_externes() {
        let db = test_db().await;
        let _alice = setup_externe(&db, true).await;
        let compteur = Arc::new(CompteurModele::default());
        let deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let porte = deps.gate.clone();
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        let tour = porte
            .try_begin(id.clone())
            .expect("le test active un tour sur la session");
        // `external_record` : le permis est refusé — Conflict à message fixe.
        let refusee = manager
            .external_record(
                "alice",
                &id,
                &[ExternalEntry::User {
                    content: "pendant".to_owned(),
                }],
            )
            .await
            .expect_err("un permis refusé répond Conflict");
        assert!(
            matches!(&refusee, LymailleError::Conflict(message) if message == "turn active"),
            "le refus est Conflict(\"turn active\") : {refusee}"
        );
        // `external_run_pad` : même refus, sans exécution du script.
        let refusee = manager
            .external_run_pad("alice", &id, None, "ext::ping()", &CancelHandle::new())
            .await
            .expect_err("un permis refusé répond Conflict");
        assert!(
            matches!(refusee, LymailleError::Conflict(_)),
            "le refus est Conflict : {refusee}"
        );
        // Sans rien écrire : historique vide, aucune fabrication de client.
        let state = etat(&db, "alice", &id).await.expect("la session se relit");
        assert!(state.history().messages().is_empty(), "rien n'a été écrit");
        assert_eq!(
            compteur.fabrications.load(AtomicOrdering::SeqCst),
            0,
            "aucun assemblage n'est parti au modèle"
        );

        // Relâchement : l'enregistrement passe.
        drop(tour);
        manager
            .external_record(
                "alice",
                &id,
                &[ExternalEntry::User {
                    content: "apres".to_owned(),
                }],
            )
            .await
            .expect("l'enregistrement passe une fois le permis rendu");
    }

    // ── Must 0.14.0 : l'assemblage externe ne monte aucune surveillance ─────

    /// Must 0.14.0 : l'assemblage externe ne monte aucune surveillance — rien ne pourrait
    /// réveiller la session. Avec une table des pilotes, un pad externe ne crée aucun pilote
    /// (ni pompe, ni inbox, ni modules `delegate`/`todo`/`watch`) ; un tour ordinaire, lui,
    /// crée bien son pilote.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn l_assemblage_externe_ne_monte_aucune_surveillance() {
        let db = test_db().await;
        let _alice = setup_externe(&db, false).await;
        let compteur = Arc::new(CompteurModele::default());
        let table = table_pilotes(db.clone());
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        deps.assemble.delegation = Some(Arc::clone(&table));
        let manager = SessionManager::new(deps);

        // Le pad externe : aucun pilote ne naît de son assemblage.
        let externe = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");
        let (texte, echoue) = manager
            .external_run_pad("alice", &externe, None, "1 + 1", &CancelHandle::new())
            .await
            .expect("le pad court");
        assert!(!echoue, "le script n'a pas échoué : {texte}");
        assert!(
            table.get(&externe).is_none(),
            "l'assemblage externe ne monte aucune surveillance : aucun pilote"
        );

        // Contraste : un tour ordinaire crée bien son pilote (la table le retrouve).
        let ordinaire = manager
            .open("alice", "c1", None)
            .await
            .expect("une session ordinaire s'ouvre");
        manager
            .send("alice", &ordinaire.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lancé");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while table.get(&ordinaire.id).is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le tour ordinaire n'a jamais monté son pilote"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            table.get(&externe).is_none(),
            "le pilote du tour ordinaire ne regarde pas la session externe"
        );
    }

    /// Suppression réellement servie par la route des conversations, avec le même montage
    /// d'authentification que les tests de `./http/routes.rs`.
    async fn suppression_route(
        app: axum::Router,
        jeton: &str,
        id: &SessionId,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt as _;

        let corps = serde_json::to_vec(&json!({ "ids": [id.as_str()] }))
            .expect("le corps de suppression se sérialise");
        let request = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri("/api/v1/lymaille/conversations/delete")
            .header(axum::http::header::AUTHORIZATION, format!("Bearer {jeton}"))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(corps))
            .expect("la requête de suppression est valide");
        let response = app.oneshot(request).await.expect("la route répond");
        let statut = response.status();
        let octets = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("le corps de suppression se lit");
        let rapport = serde_json::from_slice(&octets).expect("le rapport est du JSON");
        (statut, rapport)
    }

    // ── Scenario: la table des verrous ne grossit pas ───────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn la_table_des_verrous_ne_grossit_pas() {
        let db = test_db().await;
        let (_alice, bloqueur) = setup_bloquant(&db).await;
        let _bob = compte(&db, "bob", false).await;
        let compteur = Arc::new(CompteurModele::default());
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let mut host_modules = HostModules::new();
        let module: Arc<dyn HostModule> = bloqueur.clone();
        host_modules
            .register(module)
            .expect("le module gate s'enregistre");
        deps.assemble.host_modules = Arc::new(host_modules);
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");

        let session = id.clone();
        let cancel = CancelHandle::new();
        let gestionnaire = manager.clone();
        let pad = tokio::spawn(async move {
            gestionnaire
                .external_run_pad("alice", &session, None, "ext::bloquer()", &cancel)
                .await
        });
        wait_pad_bloque(&bloqueur).await;

        // Bob ne doit pas attendre le verrou d'Ana : sa propriété est refusée avant tout verrou.
        let (fini_tx, fini_rx) = tokio::sync::oneshot::channel();
        let session = id.clone();
        let gestionnaire = manager.clone();
        let bob = tokio::spawn(async move {
            let resultat = gestionnaire
                .external_record("bob", &session, &[entree_rien()])
                .await;
            let _ = fini_tx.send(());
            resultat
        });
        let bob_sans_attente = tokio::time::timeout(Duration::from_millis(50), fini_rx)
            .await
            .is_ok();

        // Les identifiants inconnus ne doivent pas laisser de verrou derrière eux non plus.
        for inconnu in ["inconnu-table-1", "inconnu-table-2"] {
            let inconnu = SessionId::new(inconnu.to_owned()).expect("identifiant de test valide");
            refuse_not_found(
                manager.external_record("alice", &inconnu, &[entree_rien()]),
                "un identifiant inconnu est refusé",
            )
            .await;
        }

        bloqueur.barriere.wait();
        pad.await
            .expect("la tâche du pad se rejoint")
            .expect("le pad se termine");
        let bob_resultat = bob.await.expect("la tâche de Bob se rejoint");
        assert!(
            matches!(bob_resultat, Err(LymailleError::NotFound(_))),
            "Bob est refusé comme une session inconnue : {bob_resultat:?}"
        );
        assert_eq!(
            (bob_sans_attente, manager.external_lock_count()),
            (true, 0),
            "Bob n'attend pas et la table des verrous est vide à la fin"
        );
    }

    // ── Scenario: bail partagé perdu pendant un pad ─────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn bail_partage_perdu_pendant_un_pad() {
        let db = test_db().await;
        let (_alice, bloqueur) = setup_bloquant(&db).await;
        let compteur = Arc::new(CompteurModele::default());
        let porte = PorteDeTest::new();
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let mut host_modules = HostModules::new();
        let module: Arc<dyn HostModule> = bloqueur.clone();
        host_modules
            .register(module)
            .expect("le module gate s'enregistre");
        deps.assemble.host_modules = Arc::new(host_modules);
        deps.turn_lock = Some(porte.clone());
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");
        let avant = etat(&db, "alice", &id)
            .await
            .expect("la session est persistée")
            .to_json()
            .expect("l'état initial se sérialise");

        let session = id.clone();
        let cancel = CancelHandle::new();
        let gestionnaire = manager.clone();
        let pad = tokio::spawn(async move {
            gestionnaire
                .external_run_pad(
                    "alice",
                    &session,
                    None,
                    "let note = ext::bloquer(); note",
                    &cancel,
                )
                .await
        });
        wait_pad_bloque(&bloqueur).await;
        let partage_pris = porte.est_pris(&id);

        porte.signal_perte();
        bloqueur.barriere.wait();
        let resultat = pad.await.expect("la tâche du pad se rejoint");
        assert!(partage_pris, "le permis partagé est bien tenu");
        let apres = etat(&db, "alice", &id)
            .await
            .expect("la session est persistée")
            .to_json()
            .expect("l'état final se sérialise");
        assert!(
            resultat.is_err(),
            "la perte du bail interrompt le pad : {resultat:?}"
        );
        assert_eq!(
            apres, avant,
            "la perte du bail pendant le pad n'a rien sauvegardé"
        );
    }

    // ── Scenario: le verrou partagé et la suppression ───────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn le_verrou_partage_et_la_suppression() {
        let db = test_db().await;
        let (_alice, bloqueur) = setup_bloquant(&db).await;
        let compteur = Arc::new(CompteurModele::default());
        let porte = PorteDeTest::new();
        let mut deps = deps_ext(db.clone(), Arc::new(FabriqueComptee(Arc::clone(&compteur))));
        let mut host_modules = HostModules::new();
        let module: Arc<dyn HostModule> = bloqueur.clone();
        host_modules
            .register(module)
            .expect("le module gate s'enregistre");
        deps.assemble.host_modules = Arc::new(host_modules);
        deps.turn_lock = Some(porte.clone());
        let manager = SessionManager::new(deps);
        let id = manager
            .open_external("alice", "c1", "dev")
            .await
            .expect("une session externe s'ouvre");
        manager
            .external_record(
                "alice",
                &id,
                &[ExternalEntry::User {
                    content: "transcription".to_owned(),
                }],
            )
            .await
            .expect("la transcription est rangée");

        let session = id.clone();
        let cancel = CancelHandle::new();
        let gestionnaire = manager.clone();
        let pad = tokio::spawn(async move {
            gestionnaire
                .external_run_pad(
                    "alice",
                    &session,
                    None,
                    "let note = ext::bloquer(); note",
                    &cancel,
                )
                .await
        });
        wait_pad_bloque(&bloqueur).await;
        let partage_pris = porte.est_pris(&id);
        let session_active = manager.turn_active(&id);

        let app = crate::lymaille::http::conversations_router(manager.clone())
            .with_state(crate::lymaille::http::routes::fix::test_state(db.clone()));
        let jeton_http = crate::lymaille::http::routes::fix::token_for(&db, "alice").await;
        let (statut, rapport) = suppression_route(app.clone(), &jeton_http, &id).await;

        // Libérer toujours le pad avant les assertions : un refus de la route ne laisse pas une
        // tâche bloquée derrière un test en échec.
        bloqueur.barriere.wait();
        let resultat_pad = pad.await.expect("la tâche du pad se rejoint");
        assert!(partage_pris, "le verrou partagé a été pris");
        assert!(session_active, "la session est vue en tour");
        assert_eq!(statut, axum::http::StatusCode::OK);
        assert_eq!(rapport["deleted"], json!(0), "aucune suppression pendant le pad");
        assert_eq!(
            rapport["active"],
            json!([id.as_str()]),
            "la route rend la session active"
        );
        let (_texte, echoue) = resultat_pad.expect("le pad se termine");
        assert!(!echoue, "le pad se termine après la libération");
        let state = etat(&db, "alice", &id).await.expect("la session se relit");
        assert_eq!(state.history().messages().len(), 1);
        match state.history().messages().first() {
            Some(Message::User { content, .. }) => {
                assert_eq!(content, "transcription", "la transcription est intacte");
            }
            autre => panic!("le message de transcription est attendu : {autre:?}"),
        }
        assert!(
            state.variables().contains_key("note"),
            "les variables du pad sont conservées"
        );

        // Après la fin du pad, la même route peut supprimer la session.
        let (statut, rapport) = suppression_route(app, &jeton_http, &id).await;
        assert_eq!(statut, axum::http::StatusCode::OK);
        assert_eq!(rapport["deleted"], json!(1));
        assert_eq!(rapport["active"], json!([]));
        assert!(etat(&db, "alice", &id).await.is_none());
    }
}
