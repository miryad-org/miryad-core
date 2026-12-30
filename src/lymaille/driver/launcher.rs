//! Lanceur de sous-agents d'une session interactive (`./launcher.sdd`, DSD
//! `miryad-core/delegation-sessions`, `FR-1`, `FR-2`, `FR-7`, `DEC-5` (e)) : il adapte une
//! `LaunchRequest` de `lymaille` à `SubagentStep::run_delegated` (`./../../workflow/subagent_step.sdd`),
//! sous le **principal de la session** (jamais plus de droits que l'utilisateur, `FR-2`), avec le
//! contexte de toolsets de la session. Rien n'est assemblé ici : le registre est tenu entre les
//! tours par le pilote (`./delegation.sdd`), alors que le contexte et l'éventuel jeton sont ceux du
//! tour en cours — le lanceur lit une **portée de tour** que l'assemblage pose à chaque montage
//! (`./../interactive/assemble.sdd`, lot d'intégration).
//!
//! `launch` ne connaît qu'une erreur : [`DelegationError::Launch`], sans cause — la cause
//! ([`StepError`](crate::workflow::step::StepError) : définition introuvable, droit réservé refusé,
//! serveur MCP refusé…) reste dans une trace `tracing::warn!` à **message fixe**, jamais dans
//! l'erreur, un `Debug` ni une trace à contenu (sujet, jeton, nom de sous-agent, tâche).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use zeroize::Zeroizing;

use ::lymaille::{
    DelegationError, DelegationResult, LaunchRequest, SessionId, SubagentLauncher, SubagentOutcome,
    ToolsetContext,
};

use crate::lymaille::interactive::event::SessionEventKind;
use crate::lymaille::interactive::hub::EventHub;
use crate::workflow::subagent_step::{DelegatedRun, SubagentStep};

/// Portée de tour (`./launcher.sdd`) : le contexte de toolsets de la session, le jeton
/// interactif du tour et les cibles de délégation du tour, posés par l'assemblage à chaque
/// montage. Le `Debug` est manuel — jamais le jeton, jamais le contexte, jamais les cibles.
#[derive(Clone)]
pub(crate) struct TurnScope {
    /// Le contexte **stocké** de toolsets de la session, lu seul — `None` pour une session sans
    /// contexte lié (issue #116 : aucun contexte factice n'est rendu au sous-agent, qui complète
    /// lui-même un contexte stocké reçu).
    context: Option<ToolsetContext>,
    /// Le jeton interactif du tour — `None` pour un tour automatique ou une session sans jeton.
    token: Option<Zeroizing<String>>,
    /// Les cibles de délégation du tour : nom désignable → contexte où le sous-agent travaille
    /// alors (amendement 0.11.0, `./launcher.sdd`) — lus par l'assemblage depuis
    /// `LymailleHost::delegation_targets` (`./../interactive/assemble.sdd`) et remis ici à chaque
    /// tour. Autorisées par [`SessionSubagentLauncher::authorize_target`] et lues à chaque
    /// lancement : une requête avec cible mène le run sur le contexte de cette cible.
    targets: BTreeMap<String, ToolsetContext>,
}

impl fmt::Debug for TurnScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TurnScope").finish_non_exhaustive()
    }
}

impl TurnScope {
    /// Construit la portée de tour : le contexte **stocké** de toolsets de la session (ou `None`),
    /// le jeton interactif du tour et les cibles de délégation du tour (amendement 0.11.0) — posée
    /// par l'assemblage à chaque montage (`./../interactive/assemble.sdd`, lot 9 run G-b).
    #[must_use]
    pub(crate) fn new(
        context: Option<ToolsetContext>,
        token: Option<Zeroizing<String>>,
        targets: BTreeMap<String, ToolsetContext>,
    ) -> Self {
        Self {
            context,
            token,
            targets,
        }
    }
}

/// Porteur de la portée de tour (`./launcher.sdd`) : partagé par clone (`Arc<Mutex<…>>`) — deux
/// clones partagent la même portée. `set` remplace la portée précédente ; `clear` l'efface.
#[derive(Clone, Default, Debug)]
pub(crate) struct LauncherScope {
    inner: Arc<Mutex<Option<TurnScope>>>,
}

impl LauncherScope {
    /// Pose la portée, en remplace la précédente.
    pub(crate) fn set(&self, scope: TurnScope) {
        *lock(&self.inner) = Some(scope);
    }

    /// Efface la portée.
    pub(crate) fn clear(&self) {
        *lock(&self.inner) = None;
    }

    /// Whether a scope is set.
    // Allow conservé : méthode contractuelle de ./launcher.sdd sans appelant de production —
    // empruntée par les tests du montage interactif ; l'allow disparaît avec son premier
    // consommateur de production. ./launcher.sdd.
    #[allow(dead_code)]
    pub(crate) fn is_set(&self) -> bool {
        lock(&self.inner).is_some()
    }

    /// Whether the current scope carries a token — test accessor only (`./../interactive/assemble.sdd`,
    /// lot 9 run G-b, trou B1) : it shows the presence of the token, never its value.
    #[cfg(test)]
    pub(crate) fn token_pose(&self) -> bool {
        lock(&self.inner)
            .as_ref()
            .is_some_and(|scope| scope.token.is_some())
    }

    /// Noms (triés) des cibles posées à la portée — test accessor only
    /// (`./../interactive/assemble.sdd`, amendement 0.11.0) : les noms désignables des cibles de
    /// délégation du tour, jamais les contextes ni aucun contenu d'hôte.
    #[cfg(test)]
    pub(crate) fn cibles_posees(&self) -> Vec<String> {
        lock(&self.inner)
            .as_ref()
            .map_or_else(Vec::new, |scope| scope.targets.keys().cloned().collect())
    }

    /// Un **clone** de la portée courante : le run en garde sa propre copie — effacer la portée à
    /// la fin du tour ne touche pas un run en cours (`DEC-5` (e)).
    fn current(&self) -> Option<TurnScope> {
        lock(&self.inner).clone()
    }
}

/// Verrou de la portée, poison récupéré (même motif que `./../interactive/manager.rs`) : la portée
/// ne porte aucun invariant qu'un poison puisse rompre.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Lanceur de sous-agents d'une session interactive (`./launcher.sdd`) : il implémente
/// `lymaille::SubagentLauncher` en déléguant à [`SubagentStep::run_delegated`], sous le sujet de la
/// session. Le `Debug` est manuel — jamais le sujet, jamais le jeton.
pub(crate) struct SessionSubagentLauncher {
    step: Arc<SubagentStep>,
    subject: String,
    parent: SessionId,
    scope: LauncherScope,
    /// Le hub miryad de la session mère (tâche 0.13.0) : il publie `SubagentStarted` au
    /// lancement d'un run, **après** les contrôles de portée et de cible, **avant** que le run ne
    /// soit mené (`Scenario` « un lancement publie son démarrage et sa session se relit »). Jamais
    /// rendu par le `Debug`.
    hub: Arc<EventHub>,
}

impl fmt::Debug for SessionSubagentLauncher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionSubagentLauncher").finish_non_exhaustive()
    }
}

impl SessionSubagentLauncher {
    /// Construit le lanceur sur le step, le sujet de la session, la session parente, la portée de
    /// tour partagée avec l'assemblage et le hub miryad de la session parente (tâche 0.13.0).
    pub(crate) fn new(
        step: Arc<SubagentStep>,
        subject: String,
        parent: SessionId,
        scope: LauncherScope,
        hub: Arc<EventHub>,
    ) -> Self {
        Self {
            step,
            subject,
            parent,
            scope,
            hub,
        }
    }
}

/// La trace d'un lancement échoué (`./launcher.sdd`, `Raises`) : un message **fixe**, sans champ —
/// jamais le sujet, le jeton, le nom du sous-agent, la tâche ni le texte de l'erreur. La cause
/// (`StepError` : définition introuvable, droit réservé refusé, serveur MCP refusé…) ne remonte
/// nulle part. Fonction à part pour que les Scenario en prouvent le contenu sans capture de trace
/// (un subscriber installerait un test global susceptible de bloquer la suite).
fn warn_launch_failed() {
    tracing::warn!("delegated sub-agent launch failed");
}

/// Trace fixe de l'échec de publication du `SubagentStarted` sur le hub miryad (tâche 0.13.0,
/// `./launcher.sdd`) : l'échec de publication ne fait **pas** échouer le lancement — le run est
/// mené quand même. Message fixe, sans champ — jamais le sujet, le jeton, le nom du sous-agent,
/// l'identifiant du run, la session ni le texte de l'erreur. Fonction à part pour que les Scenario
/// en prouvent le contenu sans capture de trace.
fn warn_subagent_start_publication_failed() {
    tracing::warn!("subagent start publication failed");
}

impl SubagentLauncher for SessionSubagentLauncher {
    async fn launch(&self, request: LaunchRequest) -> DelegationResult<SubagentOutcome> {
        // La portée de tour (`./launcher.sdd`, Must) : le run en garde sa **copie** — effacer
        // la portée à la fin du tour ne touche pas un run en cours (`DEC-5` (e)). Sans portée
        // (aucun tour en cours), rien n'est assemblé, sans trace : l'absence de portée est un
        // état de montage (`./../interactive/assemble.sdd`), pas une panne de l'hôte.
        let Some(current) = self.scope.current() else {
            return Err(DelegationError::Launch);
        };
        // Contexte du run (amendement 0.11.0, `./launcher.sdd`) : celui de la **cible** désignée
        // quand la requête en porte une, à la place du contexte de la session. Une cible absente
        // de la portée — effacée ou remplacée entre l'autorisation et cette lecture — est un
        // refus, **jamais** le contexte de la session.
        let context = match request.target() {
            None => current.context,
            Some(target) => {
                if let Some(cible) = current.targets.get(target) {
                    Some(cible.clone())
                } else {
                    warn_launch_failed();
                    return Err(DelegationError::Launch);
                }
            }
        };
        // Tâche 0.13.0 (`./launcher.sdd`, `Scenario` « un lancement publie son démarrage et sa
        // session se relit ») : le démarrage du run est publié sur le hub miryad de la session
        // mère — **après** les contrôles de portée et de cible (sans portée ou cible inconnue, rien
        // n'est publié), **avant** que le run ne soit mené (donc avant tout `run_ended`). Des
        // identifiants seulement, jamais la tâche confiée ni son résultat (`CON-4`). Un échec de
        // publication ne fait **pas** échouer le lancement : trace fixe, le run continue.
        if self
            .hub
            .publish_delegation(
                &self.parent,
                SessionEventKind::SubagentStarted {
                    run: request.run().as_str().to_owned(),
                    session: request.session().as_str().to_owned(),
                    agent: request.subagent().to_owned(),
                },
            )
            .is_err()
        {
            warn_subagent_start_publication_failed();
        }
        // Identifiant de session du run (`./launcher.sdd`, `Must`, amendement du 2026-12-08) :
        // **celui de la requête**, tel quel — neuf comme reprise. Le registre en dérive tout
        // (`<parent de registre>-run-N`) sur un parent unique par pilote
        // (`./../interactive/assemble.sdd`, `Must` (b)) : l'unicité après un redémarrage, un
        // déchargement ou une reconstruction est celle du parent, et l'identifiant employé est
        // toujours celui que le registre connaît (`records`, `RunInterrupted`, `resume`).
        let run = DelegatedRun {
            agent: request.subagent().to_owned(),
            task: request.task().to_owned(),
            // Le sujet de la session : le principal est reconstruit depuis la table des
            // utilisateurs à chaque lancement, droits relus — jamais plus que l'utilisateur
            // (`FR-2`).
            subject: self.subject.clone(),
            session_id: request.session().clone(),
            parent: self.parent.clone(),
            context,
            token: current.token,
            // L'annulation du parent se propage (`lymaille` `delegation#FR-7`) : la
            // `CancelHandle` de la requête est un enfant de celle de l'appelant.
            cancel: request.cancel().clone(),
            collector: Arc::clone(request.collector()),
        };
        if let Ok(outcome) = self.step.run_delegated(run).await {
            Ok(outcome)
        } else {
            warn_launch_failed();
            Err(DelegationError::Launch)
        }
    }

    /// Cibles de délégation autorisées (amendement 0.11.0, `./launcher.sdd`) : exactement les
    /// noms posés à la portée de tour du moment — portée non posée : refus. Le registre demande
    /// cette autorisation avant d'enregistrer un run sur une cible désignée ; le refus ne porte
    /// aucun contenu (le registre le rend d'ailleurs en `Launch` fixe quelle que soit l'erreur).
    fn authorize_target(&self, _subagent: &str, target: &str) -> DelegationResult<()> {
        let connue = self
            .scope
            .current()
            .is_some_and(|scope| scope.targets.contains_key(target));
        if connue {
            Ok(())
        } else {
            Err(DelegationError::Launch)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::time::Duration;

    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::ExprTrait;
    use serde_json::json;
    use vynil_core::Semver;

    use ::lymaille::ProfileStore as _;
    use ::lymaille::SessionStore as _;
    use ::lymaille::{
        AgentDefinition, AgentKind, AgentStore as _, CancelHandle, ContextLevel, EventHub, EventSink,
        InferenceError, InferenceFragment, InferenceRequest, InferenceResponse, Message, ModelProfile,
        NullSink, Provider, ProviderLevel, ProviderStore as _, RHAI_PAD_TOOL, RunRegistry, ScriptedProvider,
        SubagentStatus, SystemClock, ToolCall, Toolset,
    };

    use super::*;

    use crate::lymaille::error::LymailleError;
    use crate::lymaille::interactive::event::SessionEventKind;
    use crate::lymaille::interactive::event::SessionOutcome;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::test_support::test_db;
    use crate::users::membership::sync_group_memberships;
    use crate::users::resolve_user;
    use crate::workflow::subagent_step::{DynInference, InferenceFactory, SubagentDeps, SubagentStep};

    // ── fixtures (même forme que les tests de ./../../workflow/subagent_step.rs) ───────────────

    /// Résolveur de secrets de test : la référence `FIXED_KEY` rend la valeur fixe, toute autre
    /// référence est `SecretUnresolved`.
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

    /// Fabrique de la couture : le même provider scripté à chaque run du step ; le test en lit les
    /// requêtes reçues.
    struct ScriptFactory(Arc<ScriptedProvider>);

    impl InferenceFactory for ScriptFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            let provider: Arc<dyn DynInference> = self.0.clone();
            provider
        }
    }

    /// Inférence qui ne revient jamais : seul l'annulation peut interrompre le run (Scenario de
    /// l'annulation du parent).
    struct HangInference;

    impl DynInference for HangInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
            Box::pin(std::future::pending::<Result<InferenceResponse, InferenceError>>())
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

    /// Fabrique du Scenario de l'annulation : une inférence qui ne revient jamais.
    struct HangFactory;

    impl InferenceFactory for HangFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            Arc::new(HangInference)
        }
    }

    /// Inférence à portes déterministes (Scenario du jeton cloné) : au premier appel elle signale
    /// `started` puis attend `release` avant de répondre par le provider scripté. Le test efface la
    /// portée entre les deux : l'effacement tombe en plein run, sans sleep ni polling.
    struct GatedInference {
        provider: Arc<ScriptedProvider>,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl DynInference for GatedInference {
        fn complete_dyn(
            &self,
            request: InferenceRequest,
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
            Box::pin(async move {
                self.started.notify_one();
                self.release.notified().await;
                let inner: Arc<dyn DynInference> = self.provider.clone();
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
                let inner: Arc<dyn DynInference> = self.provider.clone();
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
                let inner: Arc<dyn DynInference> = self.provider.clone();
                inner.stream_events_dyn(request, fragments).await
            })
        }
    }

    /// Fabrique du Scenario du jeton cloné : le même `GatedInference` à chaque run du step.
    struct GatedFactory {
        provider: Arc<ScriptedProvider>,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl InferenceFactory for GatedFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            Arc::new(GatedInference {
                provider: Arc::clone(&self.provider),
                started: Arc::clone(&self.started),
                release: Arc::clone(&self.release),
            })
        }
    }

    /// Le step des Scenario : `config` des dépendances, inférence de rechange, registre de
    /// ressources vide ; `admin_only` posé par la couture pour le Scenario du module réservé.
    fn build_step(
        db: DatabaseConnection,
        factory: Arc<dyn InferenceFactory>,
        admin_only: Option<&'static [&'static str]>,
    ) -> SubagentStep {
        let step = SubagentStep::with_inference(
            SubagentDeps {
                db,
                secrets: Arc::new(FixedSecret("s3cret")),
                registry: Arc::new(ResourceRegistry::new()),
                host: None,
                upstream: Arc::default(),
                #[cfg(feature = "embedding")]
                embedding: None,
            },
            factory,
        );
        match admin_only {
            Some(list) => step.with_admin_only(list),
            None => step,
        }
    }

    /// Compte local de test, membre ou non du groupe `admin` (même patron que
    /// `./../../workflow/subagent_step.rs`).
    async fn user(db: &DatabaseConnection, subject: &str, admin: bool) {
        let account = resolve_user(db, subject, None)
            .await
            .expect("compte local de test créé");
        if admin {
            sync_group_memberships(db, account.id, &["admin".to_owned()])
                .await
                .expect("appartenance au groupe admin posée");
        }
    }

    /// Catalogue câblé : profil `qwen` (taille de contexte connue), provider `local` dont
    /// l'authentification passe par la référence `FIXED_KEY`.
    async fn wire_catalog(db: &DatabaseConnection) {
        let root = LymailleStores::new(db.clone(), "root");
        root.profiles()
            .put_profile(
                &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                    .with_context_size(262_144),
            )
            .await
            .expect("l'admin écrit le profil");
        root.providers()
            .put_provider(
                &Provider::new(
                    "local".to_owned(),
                    "openai".to_owned(),
                    "http://inference.invalid/v1".to_owned(),
                    Some("FIXED_KEY".to_owned()),
                    ProviderLevel::User,
                )
                .expect("des références simples font un provider"),
            )
            .await
            .expect("l'admin écrit le provider");
    }

    /// Écrit un agent au catalogue par `root`.
    async fn put_catalog_agent(db: &DatabaseConnection, definition: &AgentDefinition) {
        LymailleStores::new(db.clone(), "root")
            .agents()
            .put_agent(definition)
            .await
            .expect("l'admin écrit l'agent du catalogue");
    }

    /// Schéma de sortie des sous-agents de test : un objet à un champ `verdict` requis.
    fn verdict_schema() -> serde_json::Value {
        json!({
            "type": "object",
            "properties": { "verdict": { "type": "string" } },
            "required": ["verdict"],
            "additionalProperties": false
        })
    }

    /// Définition de sous-agent du catalogue, avec schéma de sortie.
    fn sub_agent(id: &str, prompt: &str) -> AgentDefinition {
        AgentDefinition::new(id.to_owned(), AgentKind::Sub, prompt.to_owned())
            .with_profile("qwen".to_owned())
            .with_output_schema(verdict_schema())
    }

    /// Contexte de test marqué : le gabarit du prompt du sous-agent lit `context.params.marque` —
    /// la marque prouve quel contexte a assemblé le run (amendement 0.11.0, `./launcher.sdd` :
    /// « un sous-agent travaille sur la cible désignée »).
    fn contexte_marque(marque: &str) -> ToolsetContext {
        ToolsetContext::new(marque.to_owned(), ContextLevel::Session)
            .expect("le contexte de test se construit")
            .with_parameter("marque".to_owned(), json!(marque))
            .expect("la marque de test est acceptée")
    }

    /// Sous-agent dont le gabarit du prompt rend la marque du contexte résolu — le prompt reçu au
    /// fournisseur dit alors le contexte sur lequel le run a été assemblé.
    fn sub_agent_marque(id: &str) -> AgentDefinition {
        sub_agent(id, "marque : {{context.params.marque}}")
    }

    /// Toolset qui déclare `resources` en dépendance — module réservé posé par la couture dans le
    /// Scenario du non-admin.
    fn toolset_reserve() -> Toolset {
        let toolset = Toolset::new(
            "G_reserve".to_owned(),
            "le toolset G_reserve".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "fn ping() { 1 }".to_owned(),
        )
        .expect("le toolset de fixture se construit");
        toolset
            .with_dependency("resources".to_owned())
            .expect("une dépendance distincte est acceptée")
    }

    /// Écrit la version active d'un toolset au catalogue (même écriture que
    /// `./../../workflow/subagent_step.rs`).
    async fn write_toolset_actif(db: &DatabaseConnection, toolset: &Toolset) {
        let active = serde_json::to_value(toolset).expect("l'actif se sérialise");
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
                sea_orm::sea_query::Expr::val(serde_json::Value::Null),
                sea_orm::sea_query::Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne active de toolset insérée");
    }

    /// Réponse appelant l'outil `rhai_pad` avec `script`.
    fn pad_call(script: &str) -> InferenceResponse {
        InferenceResponse::new(
            Message::assistant(
                String::new(),
                None,
                vec![ToolCall::new(
                    "call-1",
                    RHAI_PAD_TOOL,
                    json!({ "script": script }),
                )],
            ),
            None,
        )
    }

    /// Script qui soumet `{"verdict": "ok"}` — l'issue attendue des Scenario de succès.
    const SUBMIT_OK: &str = r#"result::submit(#{ verdict: "ok" })"#;

    /// La session parente des runs délégués d'un test — **unique par test** : le registre dérive
    /// l'identifiant de session du run (`<parent de registre>-<run>`) et le tour de garde de
    /// `lymaille` est un static propre au processus, tenu par identifiant de session (`lymaille`
    /// `runtime/turn.rs`, `GATE` ; au plus un tour actif par session) : deux tests partageant un
    /// identifiant de session se heurtent à `TurnActive` en parallèle. Depuis l'amendement du
    /// 2026-12-08 le lanceur emploie l'identifiant de la requête tel quel — l'unicité par test
    /// reste celle du parent (et du parent de registre, `<parent>-x` pour le Scenario de
    /// l'identifiant de la requête).
    fn parent(tag: &str) -> SessionId {
        SessionId::new(format!("session-principale-{tag}")).expect("un identifiant non vide est valide")
    }

    /// Le registre des runs du lanceur : le sous-agent `G_sub` déclaré avec le schéma de test.
    fn registry(
        launcher: Arc<SessionSubagentLauncher>,
        tag: &str,
    ) -> Arc<RunRegistry<SessionSubagentLauncher>> {
        let mut declared = BTreeMap::new();
        declared.insert("G_sub".to_owned(), (verdict_schema(), 0));
        Arc::new(
            RunRegistry::new(
                launcher,
                declared,
                Arc::new(NullSink::new()),
                Arc::new(SystemClock::new()),
                Arc::new(EventHub::new()),
                parent(tag),
            )
            .expect("le registre se construit sur un schéma valide"),
        )
    }

    /// La portée de tour des Scenario : le contexte de session donné, sans jeton.
    fn tour_sans_jeton() -> TurnScope {
        TurnScope {
            context: Some(
                ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                    .expect("le contexte de test se construit"),
            ),
            token: None,
            targets: BTreeMap::new(),
        }
    }

    /// Hub miryad neutre des tests qui ne publient rien (la publication est le Sujet du
    /// Scenario « un lancement publie son démarrage et sa session se relit », seul abonné).
    fn hub_miryad() -> Arc<crate::lymaille::interactive::hub::EventHub> {
        Arc::new(crate::lymaille::interactive::hub::EventHub::new(None, 256))
    }

    /// Identifiants de session persistés d'un sujet (`miryad_lymaille_sessions`).
    async fn sessions_de_sujet(db: &DatabaseConnection, subject: &str) -> Vec<String> {
        let mut select = sea_orm::sea_query::Query::select();
        select
            .column(sea_orm::sea_query::Alias::new("session_id"))
            .from(sea_orm::sea_query::Alias::new("miryad_lymaille_sessions"))
            .and_where(sea_orm::sea_query::Expr::col(sea_orm::sea_query::Alias::new("subject")).eq(subject));
        db.query_all(&select)
            .await
            .expect("l'énumération des sessions réussit")
            .into_iter()
            .map(|row| {
                row.try_get::<String>("", "session_id")
                    .expect("session_id est un texte")
            })
            .collect()
    }

    // Scenario: sans portée de tour, rien n'est lancé

    #[tokio::test(flavor = "multi_thread")]
    async fn sans_portee_de_tour_rien_est_lance() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        // La portée n'a jamais été posée.
        let scope = LauncherScope::default();
        let launcher = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("sans-portee"),
            scope,
            hub_miryad(),
        ));
        let registry = registry(Arc::clone(&launcher), "sans-portee");
        let handle = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le run démarre");
        let outcome = registry.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Failed),
            "sans portée de tour, le lancement échoue : {outcome:?}"
        );
        assert_eq!(
            outcome.reason(),
            Some("the host failed to launch the sub-agent"),
            "le registre rapporte l'échec de lancement à sa raison fixe"
        );
        assert!(
            provider.requests().is_empty(),
            "aucune requête ne part vers le fournisseur"
        );
    }

    // Scenario: un run se mène sous les droits de la session

    #[tokio::test(flavor = "multi_thread")]
    async fn un_run_se_mene_sous_les_droits_de_la_session() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        let scope = LauncherScope::default();
        scope.set(tour_sans_jeton());
        let launcher = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("droits"),
            scope,
            hub_miryad(),
        ));
        let registry = registry(Arc::clone(&launcher), "droits");
        let handle = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le run démarre");
        let outcome = registry.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Valid),
            "le run se mène à son terme sous le sujet de la session : {outcome:?}"
        );
        assert_eq!(
            outcome.result(),
            Some(&json!({ "verdict": "ok" })),
            "le collecteur de la requête est conclu valide avec le résultat soumis"
        );
        assert_eq!(provider.requests().len(), 1, "une seule requête d'inférence");
    }

    // Scenario: un module réservé est refusé à un non-admin

    #[tokio::test(flavor = "multi_thread")]
    async fn un_module_reserve_est_refuse_a_un_non_admin() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        write_toolset_actif(&db, &toolset_reserve()).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        // `resources` réservé à l'admin pour ce test (couture du step) ; alice n'est pas admin.
        let step = build_step(
            db,
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Some(&["resources"]),
        );
        let scope = LauncherScope::default();
        let mut contexte = tour_sans_jeton()
            .context
            .expect("le contexte de test est présent");
        contexte = contexte
            .with_toolset("G_reserve".to_owned())
            .expect("lister un toolset de test est accepté");
        scope.set(TurnScope {
            context: Some(contexte),
            token: None,
            targets: BTreeMap::new(),
        });
        let launcher = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("reserve"),
            scope,
            hub_miryad(),
        ));
        let registry = registry(Arc::clone(&launcher), "reserve");
        let handle = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le run démarre");
        let outcome = registry.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Failed),
            "le module réservé est refusé à un non-admin : {outcome:?}"
        );
        assert!(
            provider.requests().is_empty(),
            "aucune exécution : aucune requête au fournisseur"
        );
        // La trace laissée est un message FIXE émis par `warn_launch_failed` — fonction sans
        // argument, elle ne peut pas porter le sujet ni le nom du module (aucune capture de trace
        // ici : un subscriber installerait un test global susceptible de bloquer la suite).
    }

    // Scenario: l'annulation du parent propage

    #[tokio::test(flavor = "multi_thread")]
    async fn l_annulation_du_parent_propage() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        // Une inférence qui ne revient jamais : seul l'annulation peut interrompre le run.
        let step = build_step(db, Arc::new(HangFactory), None);
        let scope = LauncherScope::default();
        scope.set(tour_sans_jeton());
        let launcher = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("annulation"),
            scope,
            hub_miryad(),
        ));
        let registry = registry(Arc::clone(&launcher), "annulation");
        let handle = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le run démarre");
        // L'annulation passe par le registre : la `CancelHandle` de la requête (enfant de celle de
        // l'appelant) est celle que le lanceur passe au run — l'annulation du parent se propage
        // (`delegation#FR-7`).
        let run = handle.run().clone();
        let reg = Arc::clone(&registry);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            reg.cancel(&run).expect("le run est connu du registre");
        });
        let outcome = registry.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Cancelled),
            "le run se termine annulé : {outcome:?}"
        );
        assert!(
            outcome.result().is_none(),
            "un run annulé n'a pas de résultat accepté"
        );
    }

    // Scenario: le jeton est cloné, pas partagé

    #[tokio::test(flavor = "multi_thread")]
    async fn le_jeton_est_clone_pas_partage() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let step = build_step(
            db,
            Arc::new(GatedFactory {
                provider: Arc::clone(&provider),
                started: Arc::clone(&started),
                release: Arc::clone(&release),
            }),
            None,
        );
        let scope = LauncherScope::default();
        scope.set(TurnScope {
            context: Some(
                ToolsetContext::new("session_deleguee".to_owned(), ContextLevel::Session)
                    .expect("le contexte de test se construit"),
            ),
            token: Some(Zeroizing::new("JETON-TOUR".to_owned())),
            targets: BTreeMap::new(),
        });
        let launcher = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("jeton"),
            // Un clone de la portée : le test et le lanceur partagent la même portée.
            scope.clone(),
            hub_miryad(),
        ));
        let registry = registry(Arc::clone(&launcher), "jeton");
        // Run 1 : lancé portée posée — il garde sa copie du jeton.
        let handle_un = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le premier run démarre");
        // Attendre, sans polling, que le run 1 soit EN PLEIN RUN (arrivé à l'inférence, qu'une
        // porte retient) avant d'effacer : l'effacement tombe pendant le run, jamais avant son
        // lancement ni après sa fin. Le run garde alors sa propre copie du jeton.
        tokio::time::timeout(Duration::from_secs(60), started.notified())
            .await
            .expect("le run 1 atteint l'inférence");
        scope.clear();
        release.notify_one();
        let outcome_un = registry
            .wait(handle_un.run())
            .await
            .expect("le premier run se conclut");
        assert!(
            matches!(outcome_un.status(), SubagentStatus::Valid),
            "le run lancé avant l'effacement continue avec sa copie : {outcome_un:?}"
        );
        // Un nouveau lancement après l'effacement échoue : le lanceur lit la portée vivante.
        let handle_deux = registry
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le second run démarre");
        let outcome_deux = registry
            .wait(handle_deux.run())
            .await
            .expect("le second run se conclut");
        assert!(
            matches!(outcome_deux.status(), SubagentStatus::Failed),
            "un lancement après l'effacement échoue : {outcome_deux:?}"
        );
        assert_eq!(
            provider.requests().len(),
            1,
            "le second lancement n'envoie aucune requête"
        );
    }

    // Scenario: les Debug ne révèlent rien

    #[tokio::test(flavor = "multi_thread")]
    async fn les_debug_ne_revelent_rien() {
        let db = test_db().await;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        let tour = TurnScope {
            context: Some(
                ToolsetContext::new("ctx_test".to_owned(), ContextLevel::Session)
                    .expect("le contexte de test se construit"),
            ),
            token: Some(Zeroizing::new("s3cr3t-token".to_owned())),
            targets: BTreeMap::new(),
        };
        let rendu_tour = format!("{:?}", tour.clone());
        let scope = LauncherScope::default();
        scope.set(tour);
        let lanceur = SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("debug"),
            scope.clone(),
            hub_miryad(),
        );
        let rendu = format!("{lanceur:?} {scope:?} {rendu_tour}");
        assert!(
            !rendu.contains("s3cr3t-token"),
            "le jeton ne figure dans aucun Debug : {rendu}"
        );
        assert!(
            !rendu.contains("alice"),
            "le sujet ne figure dans aucun Debug : {rendu}"
        );
    }

    // Scenario: le lanceur emploie l'identifiant de la requête (2026-12-08)

    #[tokio::test(flavor = "multi_thread")]
    async fn le_lanceur_emploie_l_identifiant_de_la_requete() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        // Le run est retenu à la porte avant l'inférence : retenu, `records()` lit la session
        // que le registre a dérivée ; relâché, le run se mène à son terme.
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let gatees = GatedFactory {
            provider: Arc::clone(&provider),
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        };
        let step = build_step(db.clone(), Arc::new(gatees), None);
        let scope = LauncherScope::default();
        scope.set(tour_sans_jeton());
        // Le lanceur porte la session réelle ; le registre est construit sur un parent distinct
        // (`<parent>-x`) — la session du run dérive du parent du registre, pas de celui du
        // lanceur, et le lanceur emploie l'identifiant de la requête tel quel.
        let parent_id = parent("requete-identifiant");
        let lanceur = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent_id.clone(),
            scope,
            hub_miryad(),
        ));
        let registre = registry(Arc::clone(&lanceur), "requete-identifiant-x");
        let handle = registre
            .start("G_sub", "inspecter", &CancelHandle::new(), None)
            .expect("le run démarre");
        started.notified().await;
        // Retenu, le registre porte la session qu'il a dérivée : `<parent>-x-run-1` — l'identifiant
        // de la requête, sans suffixe.
        let attendu = format!("{parent_id}-x-run-1");
        let attendu_id = SessionId::new(&attendu).expect("un texte non vide fait un identifiant");
        let records = registre.records().expect("le registre se lit");
        assert!(
            records.iter().any(|record| record.session() == &attendu_id),
            "la session du run dans `records()` est `{attendu}` : {records:?}"
        );
        release.notify_one();
        let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Valid),
            "le run se mène à son terme : {outcome:?}"
        );
        // La session persistée du run est la même que celle de `records()` : elle est persistée
        // sous cet identifiant, et alice n'a aucune autre session de sous-agent — ni sous
        // `<parent>-run-1` (celui qu'un lanceur dérivant de sa propre session numéroterait), ni
        // sous un suffixe quelconque.
        let identifiants = sessions_de_sujet(&db, "alice").await;
        assert_eq!(
            identifiants,
            vec![attendu.clone()],
            "le run a persisté sa session sous l'identifiant de la requête : {identifiants:?}"
        );
    }

    // Amendement 0.11.0 : cibles de délégation (`./launcher.sdd`)

    // Must : « authorize_target accepte exactement ces noms (portée non posée : refus) » — la
    // portée non posée refuse. (Le défaut `lymaille` refuse déjà tout : ce test verrouille le
    // contrat de l'implémentation, pas un comportement manquant.)

    #[tokio::test(flavor = "multi_thread")]
    async fn authorize_target_refuse_sans_portee() {
        let db = test_db().await;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        let lanceur = SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("autorise-sans-portee"),
            LauncherScope::default(),
            hub_miryad(),
        );
        assert!(
            matches!(
                lanceur.authorize_target("G_sub", "dev"),
                Err(DelegationError::Launch)
            ),
            "sans portée de tour, la cible est refusée"
        );
        assert!(
            provider.requests().is_empty(),
            "l'autorisation n'assemble rien : aucune requête"
        );
    }

    // Must : « authorize_target accepte exactement ces noms (portée non posée : refus) » — les
    // noms de la portée seule sont acceptés, tout autre nom est refusé.

    #[tokio::test(flavor = "multi_thread")]
    async fn authorize_target_accepte_exactement_les_noms_de_la_portee() {
        let db = test_db().await;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        let scope = LauncherScope::default();
        let lanceur = SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("autorise-portee"),
            scope.clone(),
            hub_miryad(),
        );
        let mut cibles = BTreeMap::new();
        cibles.insert("dev".to_owned(), contexte_marque("H_b"));
        scope.set(TurnScope::new(Some(contexte_marque("H_a")), None, cibles));
        assert!(
            lanceur.authorize_target("G_sub", "dev").is_ok(),
            "la cible posée à la portée est acceptée"
        );
        assert!(
            matches!(
                lanceur.authorize_target("G_sub", "prod"),
                Err(DelegationError::Launch)
            ),
            "une cible hors portée est refusée"
        );
        assert!(
            provider.requests().is_empty(),
            "l'autorisation n'assemble rien : aucune requête"
        );
    }

    // Scenario: un sous-agent travaille sur la cible désignée

    #[tokio::test(flavor = "multi_thread")]
    async fn un_sous_agent_travaille_sur_la_cible_designee() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent_marque("G_sub")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        // La session est sur `H_a` ; la portée porte la cible `dev` et son contexte `H_b`.
        let mut cibles = BTreeMap::new();
        cibles.insert("dev".to_owned(), contexte_marque("H_b"));
        let scope = LauncherScope::default();
        scope.set(TurnScope::new(Some(contexte_marque("H_a")), None, cibles));
        let lanceur = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("cible-designee"),
            scope,
            hub_miryad(),
        ));
        let registre = registry(Arc::clone(&lanceur), "cible-designee");
        // La cible `dev` est autorisée (portée posée) : le run démarre sur le contexte de la cible.
        let handle = registre
            .start("G_sub", "inspecter", &CancelHandle::new(), Some("dev"))
            .expect("la cible désignée est autorisée : le run démarre");
        let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Valid),
            "le run mené sur la cible se conclut : {outcome:?}"
        );
        let requetes = provider.requests();
        assert_eq!(requetes.len(), 1, "une seule requête d'inférence");
        let systeme = requetes[0].system_prompt();
        assert!(
            systeme.contains("H_b"),
            "le premier run est assemblé sur le contexte de la cible : {systeme}"
        );
        assert!(
            !systeme.contains("H_a"),
            "le contexte de la session n'est pas celui du run : {systeme}"
        );
        // La cible `prod` est hors portée : refus, sans assemblage.
        let refuse = registre.start("G_sub", "inspecter", &CancelHandle::new(), Some("prod"));
        assert!(
            matches!(refuse, Err(DelegationError::Launch)),
            "une cible hors portée échoue : {refuse:?}"
        );
        assert_eq!(
            provider.requests().len(),
            1,
            "le second lancement n'envoie aucune requête : il échoue sans assemblage"
        );
    }

    // Must : « une cible absente de la portée donne Err(Launch), jamais le contexte de la
    // session » — la portée peut être remplacée entre l'autorisation (dans `start`, synchrone) et
    // la lecture du lanceur. Runtime `current_thread` : la tâche lancée par le registre ne tourne
    // qu'au premier await — la portée est remplacée entre les deux sans condition de course.

    #[tokio::test(flavor = "current_thread")]
    async fn une_cible_absente_de_la_portee_ne_tombe_pas_sur_le_contexte_de_session() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent_marque("G_sub")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let step = build_step(db, Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        let mut cibles = BTreeMap::new();
        cibles.insert("dev".to_owned(), contexte_marque("H_b"));
        let scope = LauncherScope::default();
        scope.set(TurnScope::new(Some(contexte_marque("H_a")), None, cibles));
        let lanceur = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent("cible-volatil"),
            scope.clone(),
            hub_miryad(),
        ));
        let registre = registry(Arc::clone(&lanceur), "cible-volatil");
        let handle = registre
            .start("G_sub", "inspecter", &CancelHandle::new(), Some("dev"))
            .expect("la cible est autorisée tant que la portée la porte");
        // La portée est remplacée par une portée sans la cible `dev`, avant que le run ne la lise.
        scope.set(TurnScope::new(
            Some(contexte_marque("H_a")),
            None,
            BTreeMap::new(),
        ));
        let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Failed),
            "la cible absente de la portée refuse le run : {outcome:?}"
        );
        assert!(
            provider.requests().is_empty(),
            "jamais le contexte de la session : aucune requête au fournisseur"
        );
    }

    // Scenario: un lancement publie son démarrage et sa session se relit (0.13.0)

    /// Adaptateur du test (même motif que `RestaurateurDeSession` de
    /// ./../interactive/assemble.rs) : le `Reporter` de `lymaille` signe chaque événement qu'il
    /// publie avec son parent de registre — l'identifiant du pilote, pas celui de la session
    /// cliente. L'adaptateur remet l'identifiant de la session mère sur chaque événement avant
    /// de le donner au hub miryad : aucun abonné ne voit le parent de registre comme session.
    struct RelaisVersSessionMere {
        /// La session cliente — la session à laquelle les abonnés s'attendent.
        session: SessionId,
        /// Le hub miryad, `EventSink` réel de la session.
        hub: Arc<crate::lymaille::interactive::hub::EventHub>,
    }

    impl EventSink for RelaisVersSessionMere {
        fn emit(&self, mut event: ::lymaille::Event) {
            event.session = self.session.clone();
            self.hub.emit(event);
        }
    }

    /// Hub miryad de la session mère, journal compris (la rejeu se prouve sur la base) — horloge
    /// réelle : la base de test est connectée (même leçon que les tests du hub).
    fn hub_avec_journal(db: &DatabaseConnection) -> Arc<crate::lymaille::interactive::hub::EventHub> {
        Arc::new(
            crate::lymaille::interactive::hub::EventHub::new(None, 256).with_log(
                crate::lymaille::store::SeaEventLog::new(db.clone()),
                crate::lymaille::interactive::hub::LogConfig {
                    flush_interval: Duration::from_millis(10),
                    ..crate::lymaille::interactive::hub::LogConfig::default()
                },
            ),
        )
    }

    /// Registre construit sur un parent distinct (`<parent>-x`) : comme en production, les
    /// événements du registre portent le parent de registre — l'adaptateur `RelaisVersSessionMere`
    /// remet l'identifiant de la session mère sur chaque événement avant le hub miryad.
    fn registre_relaye(
        lanceur: Arc<SessionSubagentLauncher>,
        hub: &Arc<crate::lymaille::interactive::hub::EventHub>,
        parent_id: &SessionId,
    ) -> Arc<RunRegistry<SessionSubagentLauncher>> {
        let mut declares = BTreeMap::new();
        declares.insert("G_sub".to_owned(), (verdict_schema(), 0));
        Arc::new(
            RunRegistry::new(
                lanceur,
                declares,
                Arc::new(RelaisVersSessionMere {
                    session: parent_id.clone(),
                    hub: Arc::clone(hub),
                }) as Arc<dyn EventSink>,
                Arc::new(SystemClock::new()),
                Arc::new(EventHub::new()),
                SessionId::new(format!("{parent_id}-x")).expect("un texte non vide fait un identifiant"),
            )
            .expect("le registre se construit sur un schéma valide"),
        )
    }

    /// La relecture rejoue les événements du run dans l'ordre, curseurs compris (la diffusion en
    /// direct n'a lieu qu'après la persistance — les deux événements ont été reçus en direct,
    /// donc rejouables).
    async fn rejeu_session_mere(
        hub: &Arc<crate::lymaille::interactive::hub::EventHub>,
        parent_id: &SessionId,
        session_du_run: &str,
    ) {
        let mut reprise = hub
            .subscribe_from("alice", parent_id, Some(0))
            .await
            .expect("la reprise depuis l'origine réussit");
        for attendu in [
            SessionEventKind::SubagentStarted {
                run: "run-1".to_owned(),
                session: session_du_run.to_owned(),
                agent: "G_sub".to_owned(),
            },
            SessionEventKind::RunEnded {
                run: "run-1".to_owned(),
                outcome: SessionOutcome::Valid,
            },
        ] {
            let (curseur, rejoue) = tokio::time::timeout(Duration::from_secs(10), reprise.recv_cursor())
                .await
                .expect("la rejeu arrive dans l'échéance")
                .expect("la reprise reçoit");
            assert!(curseur.is_some(), "l'événement rejoué porte son curseur");
            assert_eq!(
                rejoue.kind, attendu,
                "la relecture rejoue les événements du run dans l'ordre"
            );
        }
    }

    /// Scenario « un lancement publie son démarrage et sa session se relit » (0.13.0,
    /// `./launcher.sdd`) : les abonnés de la session mère reçoivent `subagent_started` (run,
    /// session du run, sous-agent) **avant** `run_ended` du même run, et l'événement est rejoué à
    /// la relecture de la session mère comme les autres ; la session du run se relit par le
    /// propriétaire (la tâche est son premier message — historique HTTP) et par personne d'autre
    /// (le store est indexé par `(subject, session_id)`).
    #[tokio::test(flavor = "multi_thread")]
    async fn un_lancement_publie_son_demarrage_et_sa_session_se_relit() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "root", true).await;
        wire_catalog(&db).await;
        put_catalog_agent(&db, &sub_agent("G_sub", "tu rends un verdict")).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(SUBMIT_OK))]));
        let step = build_step(db.clone(), Arc::new(ScriptFactory(Arc::clone(&provider))), None);
        // Hub miryad de la session mère, journal compris (la rejeu se prouve sur la base).
        let hub = hub_avec_journal(&db);
        let scope = LauncherScope::default();
        scope.set(tour_sans_jeton());
        let parent_id = parent("lancement-publie");
        let lanceur = Arc::new(SessionSubagentLauncher::new(
            Arc::new(step),
            "alice".to_owned(),
            parent_id.clone(),
            scope,
            Arc::clone(&hub),
        ));
        // Registre construit sur un parent distinct (`<parent>-x`) : comme en production, les
        // événements du registre portent le parent de registre — l'adaptateur remet la session
        // mère avant le hub miryad.
        let registre = registre_relaye(Arc::clone(&lanceur), &hub, &parent_id);
        let mut abonné = hub.subscribe("alice", &parent_id);
        let handle = registre
            .start("G_sub", "inspecter la tâche", &CancelHandle::new(), None)
            .expect("le run démarre");
        let outcome = registre.wait(handle.run()).await.expect("le run se conclut");
        assert!(
            matches!(outcome.status(), SubagentStatus::Valid),
            "le run se mène à son terme : {outcome:?}"
        );
        // Les abonnés de la session mère reçoivent `subagent_started` avant `run_ended` du même
        // run — le journal les diffuse dans l'ordre de publication (le démarrage est publié avant
        // que le run ne soit mené, la fin émise à sa conclusion).
        let session_du_run = format!("{parent_id}-x-run-1");
        let mut recus = Vec::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(Duration::from_secs(10), abonné.recv())
                .await
                .expect("les deux événements arrivent dans l'échéance")
                .expect("l'abonné reçoit");
            assert_eq!(
                event.session,
                parent_id.as_str(),
                "l'événement porte la session mère, pas le parent de registre"
            );
            recus.push(event.kind);
        }
        match &recus[0] {
            SessionEventKind::SubagentStarted { run, session, agent } => {
                assert_eq!(run, "run-1", "le démarrage porte l'identifiant du run");
                assert_eq!(
                    session,
                    session_du_run.as_str(),
                    "le démarrage porte la session du run, pas celle de la mère"
                );
                assert_eq!(agent, "G_sub", "le démarrage porte le sous-agent lancé");
            }
            autre => panic!("`subagent_started` précède `run_ended` du même run, obtenu : {autre:?}"),
        }
        match &recus[1] {
            SessionEventKind::RunEnded { run, .. } => {
                assert_eq!(run.as_str(), "run-1", "`run_ended` porte le même run");
            }
            autre => panic!("le run se termine par `run_ended`, obtenu : {autre:?}"),
        }
        // L'événement est rejoué à la relecture de la session mère comme les autres : les deux
        // événements du run, dans l'ordre, curseurs compris (la diffusion en direct n'a lieu qu'
        // après la persistance — les deux ont été reçus, donc rejouables).
        rejeu_session_mere(&hub, &parent_id, &session_du_run).await;
        // La session du run se relit par le propriétaire : la tâche est son premier message
        // (historique HTTP), et par personne d'autre — le store est indexé par sujet.
        let identifiant = SessionId::new(&session_du_run).expect("un texte non vide fait un identifiant");
        let etat = LymailleStores::new(db.clone(), "alice".to_owned())
            .sessions()
            .load(&identifiant)
            .await
            .expect("la lecture du store réussit")
            .expect("la session du run se relit par son propriétaire");
        match etat.history().messages().first() {
            Some(Message::User { content, .. }) => assert_eq!(
                content, "inspecter la tâche",
                "la tâche est le premier message de la session du run"
            ),
            autre => panic!("le premier message de la session du run est la tâche : {autre:?}"),
        }
        assert!(
            LymailleStores::new(db, "bob".to_owned())
                .sessions()
                .load(&identifiant)
                .await
                .expect("la lecture du store réussit")
                .is_none(),
            "la session du run est invisible pour un autre sujet"
        );
    }
}
