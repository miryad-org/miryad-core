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
        /// Identifiant de l'appel, corrélation avec le résultat.
        call_id: String,
        /// Nom de l'outil appelé.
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
                state.record_tool_call(
                    call_id.clone(),
                    name.clone(),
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
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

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
    use ::lymaille::SessionFilter;
    use ::lymaille::SessionId;
    use ::lymaille::SessionKind;
    use ::lymaille::SessionStore as _;
    use ::lymaille::SystemClock;
    use ::lymaille::Toolset;
    use ::lymaille::ToolsetContext;
    use ::lymaille::TurnGate;

    use super::ExternalEntry;
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::host_module::HostModules;
    use crate::lymaille::identity::CallerPrincipal;
    use crate::lymaille::identity::Identity;
    use crate::lymaille::interactive::assemble::AssembleDeps;
    use crate::lymaille::interactive::assemble::DynInference;
    use crate::lymaille::interactive::assemble::InferenceFactory;
    use crate::lymaille::interactive::hub::EventHub;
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
        // `cle-fixe` (résolu par le résolveur de test pour le provider du profil).
        manager
            .external_record(
                "alice",
                &id,
                &[
                    ExternalEntry::User {
                        content: "bonjour cle-fixe".to_owned(),
                    },
                    ExternalEntry::ToolCall {
                        call_id: "c1".to_owned(),
                        name: "ping".to_owned(),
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

        // L'historique porte les trois entrées, secrets masqués : plus une occurrence de `cle-fixe`,
        // la substitution du redactor à la place.
        let state = etat(&db, "alice", &id).await.expect("la session est persistée");
        let messages = state.history().messages();
        assert!(!messages.is_empty(), "l'historique porte la transcription rangée");
        let brut = serde_json::to_string(messages).expect("l'historique se sérialise");
        assert!(
            !brut.contains("cle-fixe"),
            "aucun secret en clair dans l'historique : {brut}"
        );
        assert!(
            brut.contains("*redacted secret*"),
            "les secrets sont masqués par la substitution du redactor : {brut}"
        );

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
}
