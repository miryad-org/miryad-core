//! Montage commun des modules natifs de Memory d'une session (`src/lymaille/natives.sdd`, case M1,
//! amendement #146) : `memory_session`, `memory_shared` (seulement si l'hôte fournit une référence
//! partagée) et `memory_user`, avec les droits que la nature de l'agent donne (table
//! `native_modules` de `lymaille`, qui fait foi).

use std::sync::Arc;

#[cfg(feature = "embedding")]
use ::lymaille::SemanticIndex;
use ::lymaille::{
    AgentKind, Clock, EngineBuilder, EventSink, MemoryAccess, MemoryLevel, MemoryScopes, NativeModule,
    Presentation, Redactor, ResolvedContext, ScratchpadLimits, SessionId, SessionMeta, Skill, SkillTool,
    Timestamp, Toolset, builtin_rhai_pad_skill, memory_module, memory_module_read_only, native_modules,
};

#[cfg(feature = "embedding")]
use crate::embedding::config::EmbeddingService;
use crate::lymaille::LymailleError;
#[cfg(feature = "embedding")]
use crate::lymaille::semantic::{MemoryIndex, SkillIndex};
use crate::lymaille::store::LymailleStores;
#[cfg(feature = "embedding")]
use crate::lymaille::store::vector::MEMORIES_TABLE;

/// Noms Rhai des modules de Memory montés par ce fichier, dans l'ordre de la table `lymaille`.
/// `memory_shared` n'est monté que si l'hôte fournit une référence non vide (amendement #146).
pub(crate) const MEMORY_MODULE_NAMES: [&str; 3] = ["memory_session", "memory_shared", "memory_user"];

/// Ce que le montage d'une session lit de l'hôte pour rendre ses modules de Memory.
pub(crate) struct MemoryEnv<'a> {
    /// Fabrique des stores, liée au `subject` de la session.
    pub(crate) stores: &'a LymailleStores,
    /// Identifiant de la session, portée du niveau de session.
    pub(crate) session: &'a SessionId,
    /// Canal des événements émis par les modules d'écriture.
    pub(crate) sink: &'a Arc<dyn EventSink>,
    /// Horloge des événements.
    pub(crate) clock: &'a Arc<dyn Clock>,
    /// Référence du niveau partagé des `Memory` (amendement #146) : `None`, ou une référence vide
    /// ou blanche, = niveau non monté. La portée du niveau reste (`subject`, `shared`, référence) —
    /// jamais partagée entre deux sujets.
    pub(crate) shared_reference: Option<&'a str>,
    /// Service d'embedding de l'hôte (amendement du 2026-12-03, lot 7) : quand la cible des Memory y est
    /// enregistrée, les niveaux montés portent leur index sémantique.
    #[cfg(feature = "embedding")]
    pub(crate) embedding: Option<&'a EmbeddingService>,
}

/// Rend les modules de Memory d'une nature d'agent, dans l'ordre de la table `lymaille`.
///
/// # Errors
///
/// `LymailleError::Config("unknown memory access")` si `lymaille` ajoute un accès que ce montage ne
/// connaît pas : jamais un accès accordé au silence.
pub(crate) fn memory_modules(
    kind: AgentKind,
    env: &MemoryEnv<'_>,
) -> Result<Vec<(&'static str, rhai::Module)>, LymailleError> {
    // Les stores et les portées sont ceux du `subject` : la référence utilisateur est ce `subject` ;
    // la référence du niveau partagé vient de l'hôte (amendement #146) — une référence vide ou
    // blanche vaut `None` (niveau non monté).
    let memories = Arc::new(env.stores.memories());
    let shared = env
        .shared_reference
        .map(str::trim)
        .filter(|reference| !reference.is_empty());
    let scopes = |level: MemoryLevel, reference: &str| {
        // Le deuxième argument de `MemoryScopes::new` est la référence du niveau partagé
        // (amendement #146) ; les autres niveaux la laissent vide.
        let partagee = match level {
            MemoryLevel::Shared => reference,
            _ => "",
        };
        let portees = MemoryScopes::new(env.stores.subject(), partagee, env.session);
        indexed(portees, env, level, reference)
    };
    let mut modules = Vec::new();
    for native in native_modules(kind, false, shared.is_some()) {
        let name = native.name();
        let module = match native {
            NativeModule::MemorySession => memory_module(
                MemoryLevel::Session,
                Arc::clone(&memories),
                scopes(MemoryLevel::Session, env.session.as_str()),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            // Niveau partagé (amendement #146) : monté seulement si l'hôte a fourni une référence
            // non blanche ; les droits par nature sont ceux de la table de `lymaille` (`Work` et
            // `Sub`, jamais `Config`).
            NativeModule::MemoryShared => match shared {
                Some(reference) => memory_module(
                    MemoryLevel::Shared,
                    Arc::clone(&memories),
                    scopes(MemoryLevel::Shared, reference),
                    Arc::clone(env.sink),
                    Arc::clone(env.clock),
                ),
                None => continue,
            },
            NativeModule::MemoryUser(MemoryAccess::Read) => memory_module_read_only(
                MemoryLevel::User,
                Arc::clone(&memories),
                scopes(MemoryLevel::User, env.stores.subject()),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            NativeModule::MemoryUser(MemoryAccess::ReadWrite) => memory_module(
                MemoryLevel::User,
                Arc::clone(&memories),
                scopes(MemoryLevel::User, env.stores.subject()),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            NativeModule::MemoryUser(_) => {
                return Err(LymailleError::Config("unknown memory access".to_owned()));
            }
            _ => continue,
        };
        modules.push((name, module));
    }
    Ok(modules)
}

/// Porte à un niveau de Memory son index sémantique (`natives.sdd`, amendement du 2026-12-03, lot 7) :
/// avec un service dont la cible des Memory est enregistrée, l'index de la portée `(subject, niveau,
/// référence)` ; sans service, les portées restent telles quelles, et la recherche répond l'index absent.
#[cfg(feature = "embedding")]
fn indexed(portees: MemoryScopes, env: &MemoryEnv<'_>, level: MemoryLevel, reference: &str) -> MemoryScopes {
    match env
        .embedding
        .filter(|service| service.target(MEMORIES_TABLE).is_some())
    {
        Some(service) => portees.with_index(
            level,
            SemanticIndex::new(Arc::new(MemoryIndex::new(
                service.clone(),
                env.stores.subject().to_owned(),
                level,
                reference.to_owned(),
            ))),
        ),
        None => portees,
    }
}

/// Sans la feature `embedding`, il n'y a pas d'index : les portées restent telles quelles.
#[cfg(not(feature = "embedding"))]
fn indexed(
    portees: MemoryScopes,
    _env: &MemoryEnv<'_>,
    _level: MemoryLevel,
    _reference: &str,
) -> MemoryScopes {
    portees
}

/// Enregistre chaque module rendu sous son nom, dans l'ordre reçu.
// Erreur de 128 octets imposée en amont : `with_registration` exige `ScratchpadResult<()>` (natives.sdd, Must `register_modules`).
#[allow(clippy::result_large_err)]
pub(crate) fn register_modules(
    builder: EngineBuilder,
    modules: Vec<(&'static str, rhai::Module)>,
) -> EngineBuilder {
    modules.into_iter().fold(builder, |builder, (name, module)| {
        builder.with_registration(move |engine| {
            let _registered = engine.register_static_module(name, Arc::new(module));
            Ok(())
        })
    })
}

/// Les skills que la session présente à son outil `skill` (`natives.sdd`, case M2) : ceux des seuls
/// toolsets que l'assemblage présente, chacun avec le nom de son toolset.
pub(crate) struct SessionSkills {
    /// Skills retenus, avec le nom de leur toolset.
    presented: Vec<(String, Skill)>,
    /// Toolsets présentés, en `(nom, description)`.
    toolsets: Vec<(String, String)>,
    /// Contexte résolu de la session, pour le rendu des skills.
    context: ResolvedContext,
}

impl SessionSkills {
    /// Retient les skills des seuls toolsets que `presentation` nomme : un toolset omis à l'assemblage
    /// n'apporte aucun skill. Aucun filtre `rhai-pad` ici : `lymaille` le fait tomber à l'assemblage.
    pub(crate) fn collect(
        toolsets: &[Toolset],
        presentation: &Presentation,
        context: ResolvedContext,
    ) -> Self {
        let presented_names = |name: &str| {
            presentation
                .toolsets()
                .iter()
                .any(|toolset| toolset.name() == name)
        };
        let retained = toolsets
            .iter()
            .filter(|toolset| presented_names(toolset.name()))
            .flat_map(|toolset| {
                toolset
                    .skills()
                    .values()
                    .map(|skill| (toolset.name().to_owned(), skill.clone()))
            })
            .collect();
        let toolsets = presentation
            .toolsets()
            .iter()
            .map(|toolset| (toolset.name().to_owned(), toolset.description().to_owned()))
            .collect();
        Self {
            presented: retained,
            toolsets,
            context,
        }
    }

    /// Métadonnée de session (`natives.sdd`, amendement du 2026-12-03, case A1) : l'agent, le début en RFC 3339 UTC, les
    /// toolsets présentés, les skills retenus (sans le skill intégré) et aucun sous-agent. Le prompt système et l'outil
    /// `skill` la lisent tous deux : elle est la même pour l'un et l'autre.
    ///
    /// # Errors
    ///
    /// `LymailleError::InvalidDefinition("session start out of range")` quand `started_at` n'est pas une date représentable.
    pub(crate) fn session_meta(
        &self,
        agent: &str,
        started_at: Timestamp,
    ) -> Result<SessionMeta, LymailleError> {
        let started = rfc3339_utc(started_at)?;
        let skill_names = self
            .presented
            .iter()
            .map(|(_, skill)| skill.name().to_owned())
            .collect();
        Ok(SessionMeta::new(
            agent.to_owned(),
            started,
            self.toolsets.clone(),
            skill_names,
            None,
        ))
    }

    /// Construit l'outil `skill` de la session : les skills retenus, le skill intégré, le contexte, le plafond de
    /// rendu de `limits`, le `redactor` et les métadonnées de session (`session_meta`).
    ///
    /// # Errors
    ///
    /// `LymailleError::InvalidDefinition("session start out of range")` quand `started_at` n'est pas
    /// représentable en date ; `LymailleError::InvalidDefinition("skill tool unavailable: …")` quand `lymaille`
    /// refuse l'outil (le message ne porte que des noms).
    pub(crate) fn into_tool(
        self,
        agent: &str,
        started_at: Timestamp,
        limits: &ScratchpadLimits,
        redactor: Redactor,
        #[cfg(feature = "embedding")] embedding: Option<&EmbeddingService>,
    ) -> Result<Arc<SkillTool>, LymailleError> {
        // Index des skills retenus (amendement du 2026-12-03, lot 7) : nom et texte `skill_embedding_text`.
        #[cfg(feature = "embedding")]
        let index = embedding.map(|service| {
            let skills = self
                .presented
                .iter()
                .map(|(_, skill)| {
                    (
                        skill.name().to_owned(),
                        ::lymaille::skill_embedding_text(skill.name(), skill.description(), skill.body()),
                    )
                })
                .collect();
            SemanticIndex::new(Arc::new(SkillIndex::new(service.clone(), skills)))
        });
        let session = self.session_meta(agent, started_at)?;
        let builtin = builtin_rhai_pad_skill(limits).map_err(|error| unavailable(&error))?;
        let tool = SkillTool::new(
            self.presented,
            builtin,
            self.context,
            session,
            limits.render_cap_chars(),
            Arc::new(redactor),
        )
        .map_err(|error| unavailable(&error))?;
        #[cfg(feature = "embedding")]
        let tool = match index {
            Some(index) => tool.with_semantic_index(index),
            None => tool,
        };
        Ok(Arc::new(tool))
    }
}

/// Le début de session en RFC 3339 UTC à la seconde (`2026-12-01T10:00:00Z`).
fn rfc3339_utc(started_at: Timestamp) -> Result<String, LymailleError> {
    let out_of_range = || LymailleError::InvalidDefinition("session start out of range".to_owned());
    let millis = i64::try_from(started_at.as_millis()).map_err(|_| out_of_range())?;
    let instant = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis).ok_or_else(out_of_range)?;
    Ok(instant.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// Erreur de `lymaille` sur l'outil `skill`, dite par son nom seulement.
fn unavailable(error: &::lymaille::ToolsetsError) -> LymailleError {
    LymailleError::InvalidDefinition(format!("skill tool unavailable: {error}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::lymaille::MemoryStore as _;
    use ::lymaille::{
        AgentKind, CancelHandle, Capabilities, Clock, ContextLevel, EventSink, ManualClock, MemoryScope,
        NullSink, Presentation, PresentedToolset, Redactor, ResolvedContext, RunEnv, RunOutcome, RunStatus,
        Scratchpad, ScratchpadEngine, ScratchpadLimits, SessionId, Skill, Timestamp, Toolset, ToolsetContext,
        assemble, builtin_rhai_pad_skill, render_prompt,
    };
    use serde_json::{Value, json};
    use vynil_core::Semver;

    use super::{MEMORY_MODULE_NAMES, MemoryEnv, SessionSkills, memory_modules, register_modules};
    use crate::lymaille::LymailleError;
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::test_support::test_db;
    use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};
    use sea_orm::{ConnectionTrait, DatabaseConnection, QueryResult};

    /// Référence de portée d'une Memory utilisateur, lue en base (`miryad_lymaille_memories`) : la
    /// ligne est la clé `(subject, level, reference, memory_id)` que le store écrit.
    async fn user_reference_of(db: &DatabaseConnection, subject: &str, memory_id: &str) -> String {
        let select = Query::select()
            .column(Alias::new("reference"))
            .from(Alias::new("miryad_lymaille_memories"))
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("level")).eq("user"))
            .and_where(Expr::col(Alias::new("memory_id")).eq(memory_id))
            .to_owned();
        let row: Option<QueryResult> = db
            .query_one(&select)
            .await
            .expect("la lecture de la Memory utilisateur réussit");
        row.expect("la Memory utilisateur est en base")
            .try_get::<String>("", "reference")
            .expect("la colonne reference se lit")
    }

    /// Les trois natures d'agent qui reçoivent un montage de Memory.
    const NATURES: [AgentKind; 3] = [AgentKind::Work, AgentKind::Config, AgentKind::Sub];

    /// Exécute `script` dans la session `session` de `stores`, avec les modules rendus pour `kind`.
    /// Chaque appel construit son moteur et sa pile : aucune variable ne survit d'un appel à l'autre.
    async fn execute(
        kind: AgentKind,
        stores: &LymailleStores,
        session: &SessionId,
        script: &str,
    ) -> RunOutcome {
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
        let env = MemoryEnv {
            stores,
            session,
            sink: &sink,
            clock: &clock,
            shared_reference: None,
            #[cfg(feature = "embedding")]
            embedding: None,
        };
        let modules = memory_modules(kind, &env).expect("les modules de Memory se rendent");
        let engine = register_modules(
            ScratchpadEngine::builder(ScratchpadLimits::new(), Presentation::new()),
            modules,
        )
        .build()
        .expect("le moteur de test se construit");
        let pad = Scratchpad::new(Arc::new(engine));
        let redactor = Redactor::new();
        let run_env = RunEnv::new("agent-de-test", &redactor, clock.as_ref());
        pad.run(script, &CancelHandle::new(), &run_env).await
    }

    /// Exécute `script` comme [`execute`], avec la référence du niveau partagé (amendement #146).
    async fn execute_avec_partagee(
        kind: AgentKind,
        stores: &LymailleStores,
        session: &SessionId,
        shared_reference: Option<&str>,
        script: &str,
    ) -> RunOutcome {
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
        let env = MemoryEnv {
            stores,
            session,
            sink: &sink,
            clock: &clock,
            shared_reference,
            #[cfg(feature = "embedding")]
            embedding: None,
        };
        let modules = memory_modules(kind, &env).expect("les modules de Memory se rendent");
        let engine = register_modules(
            ScratchpadEngine::builder(ScratchpadLimits::new(), Presentation::new()),
            modules,
        )
        .build()
        .expect("le moteur de test se construit");
        let pad = Scratchpad::new(Arc::new(engine));
        let redactor = Redactor::new();
        let run_env = RunEnv::new("agent-de-test", &redactor, clock.as_ref());
        pad.run(script, &CancelHandle::new(), &run_env).await
    }

    fn succeeded(outcome: &RunOutcome) -> bool {
        matches!(outcome.status(), RunStatus::Ok)
    }

    fn failed(outcome: &RunOutcome) -> bool {
        matches!(outcome.status(), RunStatus::Failed(_))
    }

    /// Scenario: les droits suivent la nature de l'agent
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn les_droits_suivent_la_nature_de_l_agent() {
        let db = test_db().await;
        let stores = LymailleStores::new(db.clone(), "alice");
        let session = SessionId::new("s1").expect("identifiant de session non vide");

        // Chaque nature rend `memory_session` et `memory_user`, et eux seuls.
        for kind in NATURES {
            let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
            let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
            let env = MemoryEnv {
                stores: &stores,
                session: &session,
                sink: &sink,
                clock: &clock,
                shared_reference: None,
                #[cfg(feature = "embedding")]
                embedding: None,
            };
            let names: Vec<&str> = memory_modules(kind, &env)
                .expect("les modules de Memory se rendent")
                .iter()
                .map(|(name, _)| *name)
                .collect();
            // Sans référence partagée, chaque nature ne monte que les deux niveaux historiques :
            // le niveau partagé n'apparaît qu'avec une référence (amendement #146).
            assert_eq!(
                names,
                vec!["memory_session", "memory_user"],
                "modules de Memory pour {kind:?}"
            );
        }

        // Le niveau utilisateur est écrit par la configuration ; les autres natures le lisent.
        let written = execute(
            AgentKind::Config,
            &stores,
            &session,
            r#"memory_user::create("profil", "titre", "corps-utilisateur"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&written),
            "la configuration écrit la Memory utilisateur: {}",
            written.text()
        );
        // La référence du niveau utilisateur est le `subject` des stores, pas une constante.
        assert_eq!(
            user_reference_of(&db, "alice", "profil").await,
            "alice",
            "la portée utilisateur est le subject d'alice"
        );

        for kind in NATURES {
            let nature = format!("{kind:?}").to_lowercase();

            // La mémoire de session s'écrit et se relit dans toutes les natures.
            let session_script = format!(
                r#"memory_session::create("session-{nature}", "titre", "corps-session-{nature}"); memory_session::read("session-{nature}").body"#
            );
            let session_outcome = execute(kind, &stores, &session, &session_script).await;
            assert!(
                succeeded(&session_outcome),
                "{kind:?} écrit la Memory de session: {}",
                session_outcome.text()
            );
            assert!(
                session_outcome
                    .text()
                    .contains(&format!("corps-session-{nature}")),
                "{kind:?} relit sa Memory de session: {}",
                session_outcome.text()
            );

            // Le niveau utilisateur répond en lecture dans toutes les natures.
            let read_outcome = execute(
                kind,
                &stores,
                &session,
                r#"let n = memory_user::list().len(); memory_user::read("profil").body"#,
            )
            .await;
            assert!(
                succeeded(&read_outcome),
                "{kind:?} lit le niveau utilisateur: {}",
                read_outcome.text()
            );
            assert!(
                read_outcome.text().contains("corps-utilisateur"),
                "{kind:?} relit la Memory utilisateur: {}",
                read_outcome.text()
            );

            // L'écriture utilisateur : réussie en configuration, refusée (fonction absente) ailleurs.
            let write_script = format!(r#"memory_user::create("ecriture-{nature}", "titre", "corps"); "ok""#);
            let write_outcome = execute(kind, &stores, &session, &write_script).await;
            if kind == AgentKind::Config {
                assert!(
                    succeeded(&write_outcome),
                    "la configuration écrit au niveau utilisateur: {}",
                    write_outcome.text()
                );
            } else {
                // Le refus est la fonction absente du module, pas une erreur quelconque.
                assert!(
                    failed(&write_outcome),
                    "{kind:?} n'écrit pas au niveau utilisateur: {}",
                    write_outcome.text()
                );
                assert!(
                    write_outcome.text().to_lowercase().contains("function not found"),
                    "{kind:?} échoue parce que la fonction d'écriture est absente: {}",
                    write_outcome.text()
                );
            }
        }
    }

    /// Scenario: les portées cloisonnent
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn les_portees_cloisonnent() {
        let db = test_db().await;
        let alice = LymailleStores::new(db.clone(), "alice");
        let bob = LymailleStores::new(db, "bob");
        let s1 = SessionId::new("s1").expect("identifiant de session non vide");
        let s2 = SessionId::new("s2").expect("identifiant de session non vide");

        // Une Memory utilisateur d'alice, écrite en configuration.
        let user = execute(
            AgentKind::Config,
            &alice,
            &s1,
            r#"memory_user::create("profil", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&user),
            "la configuration écrit la Memory utilisateur d'alice: {}",
            user.text()
        );

        // Une Memory de session d'alice, dans la session s1.
        let note = execute(
            AgentKind::Work,
            &alice,
            &s1,
            r#"memory_session::create("note", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&note),
            "alice écrit une Memory de session en s1: {}",
            note.text()
        );

        let listing =
            r#"memory_user::list().len().to_string() + "/" + memory_session::list().len().to_string()"#;

        // Alice, dans une autre session s2, voit la Memory utilisateur et aucune Memory de session.
        let alice_s2 = execute(AgentKind::Work, &alice, &s2, listing).await;
        assert!(
            succeeded(&alice_s2),
            "alice liste ses niveaux en s2: {}",
            alice_s2.text()
        );
        assert!(
            alice_s2.text() == "1/0",
            "alice voit 1 Memory utilisateur et 0 de session en s2: {}",
            alice_s2.text()
        );

        // Bob, aussi en session s1, ne voit rien.
        let bob_s1 = execute(AgentKind::Work, &bob, &s1, listing).await;
        assert!(
            succeeded(&bob_s1),
            "bob liste ses niveaux en s1: {}",
            bob_s1.text()
        );
        assert!(
            bob_s1.text() == "0/0",
            "bob ne voit rien, même en s1 d'alice: {}",
            bob_s1.text()
        );
    }

    /// Scenario « un agent de travail avec une référence reçoit `memory_shared`, écrit sous la
    /// portée partagée (#146) » : avec une référence, un agent de travail monte `memory_shared`
    /// entre `memory_session` et `memory_user` ; la ligne écrite est lue par le store du même
    /// sujet sous la portée (`subject`, `shared`, référence), et par aucun autre sujet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn un_agent_de_travail_avec_une_reference_recoit_memory_shared() {
        let db = test_db().await;
        let alice = LymailleStores::new(db.clone(), "alice");
        let bob = LymailleStores::new(db, "bob");
        let session = SessionId::new("s1").expect("identifiant de session non vide");

        // Les noms rendus pour `Work` avec une référence : la table complète, dans son ordre.
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
        let env = MemoryEnv {
            stores: &alice,
            session: &session,
            sink: &sink,
            clock: &clock,
            shared_reference: Some("projet-1"),
            #[cfg(feature = "embedding")]
            embedding: None,
        };
        let names: Vec<&str> = memory_modules(AgentKind::Work, &env)
            .expect("les modules de Memory se rendent")
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(
            names,
            MEMORY_MODULE_NAMES.to_vec(),
            "un agent de travail avec une référence monte les trois modules de Memory"
        );

        // L'écriture sous la portée partagée.
        let ecrite = execute_avec_partagee(
            AgentKind::Work,
            &alice,
            &session,
            Some("projet-1"),
            r#"memory_shared::create("note", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&ecrite),
            "l'agent de travail écrit la Memory partagée: {}",
            ecrite.text()
        );

        // La ligne est lue par le store du même sujet, sous la portée (`alice`, shared, "projet-1").
        let lue = alice
            .memories()
            .get(&MemoryScope::shared("projet-1"), "note")
            .await
            .expect("la lecture de la Memory partagée réussit");
        assert_eq!(
            lue.expect("la Memory partagée est en base").body(),
            "corps",
            "la ligne porte le corps écrit"
        );

        // Aucun autre sujet ne la lit : le niveau reste par utilisateur.
        let chez_bob = bob
            .memories()
            .get(&MemoryScope::shared("projet-1"), "note")
            .await
            .expect("la lecture chez l'autre sujet réussit");
        assert!(
            chez_bob.is_none(),
            "bob ne lit pas la Memory partagée d'alice sous la même référence"
        );
    }

    /// Scenario « sans référence, ou pour un agent de configuration, `memory_shared` n'est pas
    /// monté (#146) » : `None` et une référence blanche ne montent rien pour un agent de travail ;
    /// une référence ne monte rien pour un agent de configuration — les droits par nature sont
    /// ceux de la table de `lymaille`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sans_reference_ou_configuration_memory_shared_nest_pas_monte() {
        let db = test_db().await;
        let stores = LymailleStores::new(db, "alice");
        let session = SessionId::new("s1").expect("identifiant de session non vide");

        let cas: [(AgentKind, Option<&str>); 3] = [
            (AgentKind::Work, None),
            (AgentKind::Work, Some("   ")),
            (AgentKind::Config, Some("projet-1")),
        ];
        for (kind, reference) in cas {
            let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
            let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
            let env = MemoryEnv {
                stores: &stores,
                session: &session,
                sink: &sink,
                clock: &clock,
                shared_reference: reference,
                #[cfg(feature = "embedding")]
                embedding: None,
            };
            let names: Vec<&str> = memory_modules(kind, &env)
                .expect("les modules de Memory se rendent")
                .iter()
                .map(|(name, _)| *name)
                .collect();
            assert!(
                !names.iter().any(|name| name.contains("shared")),
                "memory_shared n'est pas monté pour {kind:?} avec la référence {reference:?}: {names:?}"
            );
        }
    }

    /// Scenario « la mémoire de session survit à la réouverture de la session (#146) » : une session
    /// qui a écrit une Memory de session la relit après une nouvelle assemblée des modules avec le
    /// même sujet et le même identifiant de session — la portée la persiste ; un autre identifiant
    /// ne voit rien.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn la_memoire_de_session_survit_a_la_reouverture_de_la_session() {
        let db = test_db().await;
        let stores = LymailleStores::new(db, "alice");
        let s1 = SessionId::new("s1").expect("identifiant de session non vide");
        let s2 = SessionId::new("s2").expect("identifiant de session non vide");

        let ecrite = execute(
            AgentKind::Work,
            &stores,
            &s1,
            r#"memory_session::create("n", "t", "c"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&ecrite),
            "la session s1 écrit sa Memory de session: {}",
            ecrite.text()
        );

        // Nouvelle assemblée des modules, même sujet, même identifiant de session : la lecture la trouve.
        let relue = execute(AgentKind::Work, &stores, &s1, r#"memory_session::read("n").body"#).await;
        assert!(
            succeeded(&relue),
            "la session rouverte relit sa Memory de session: {}",
            relue.text()
        );
        assert_eq!(relue.text(), "c", "le corps relu est `c`");

        // Un autre identifiant de session ne voit rien : la portée est l'identifiant de session.
        let vide = execute(
            AgentKind::Work,
            &stores,
            &s2,
            r"memory_session::list().len().to_string()",
        )
        .await;
        assert!(
            succeeded(&vide),
            "l'autre session liste son niveau: {}",
            vide.text()
        );
        assert_eq!(
            vide.text(),
            "0",
            "un autre identifiant de session ne voit aucune Memory"
        );
    }

    /// Début de session de référence : 2026-12-01T10:00:00Z, en millisecondes depuis l'époque.
    const DEBUT_MS: u64 = 1_796_119_200_000;

    /// Toolset de test, présenté sous son nom, avec le skill donné.
    fn toolset_avec(name: &str, skill: Skill) -> Toolset {
        Toolset::new(
            name.to_owned(),
            format!("le toolset {name}"),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "fn ping() { 1 }".to_owned(),
        )
        .expect("le toolset de fixture se construit")
        .with_skill(skill)
        .expect("le skill de fixture s'ajoute")
    }

    /// Skill de test, nommé et décrit, avec son corps.
    fn skill(name: &str, description: &str, body: &str) -> Skill {
        Skill::new(name.to_owned(), description.to_owned(), body.to_owned())
            .expect("le skill de fixture se construit")
    }

    /// Contexte résolu sans paramètre.
    fn contexte_vide() -> ResolvedContext {
        ToolsetContext::new("ctx-skills".to_owned(), ContextLevel::User)
            .expect("le contexte de fixture se construit")
            .resolve(std::iter::empty::<(String, String, Value)>())
            .expect("le contexte de fixture se résout")
    }

    /// Contexte résolu avec le paramètre `cluster` valant `prod-42`.
    fn contexte_avec_cluster() -> ResolvedContext {
        ToolsetContext::new("ctx-skills".to_owned(), ContextLevel::User)
            .expect("le contexte de fixture se construit")
            .with_parameter("cluster".to_owned(), json!("prod-42"))
            .expect("le paramètre de fixture s'ajoute")
            .resolve(std::iter::empty::<(String, String, Value)>())
            .expect("le contexte de fixture se résout")
    }

    /// Scenario: seuls les toolsets présentés apportent leurs skills
    #[test]
    fn seuls_les_toolsets_presentes_apportent_leurs_skills() {
        let ops = toolset_avec(
            "ops",
            skill("deploy", "déploie le service", "Déploie le service."),
        );

        // Un toolset enregistré avant la règle : `audit` et un skill `rhai-pad`, que `with_skill` refuse.
        let pad = skill("rhai-pad", "faux skill", "Faux.");
        assert!(
            Toolset::new(
                "neuf".to_owned(),
                "le toolset neuf".to_owned(),
                Semver::parse("1.0.0").expect("la version de fixture se parse"),
                "fn ping() { 1 }".to_owned(),
            )
            .expect("le toolset de fixture se construit")
            .with_skill(pad.clone())
            .is_err(),
            "with_skill refuse le skill rhai-pad (premisse du scénario)"
        );
        let vieux = toolset_avec("vieux", skill("audit", "audite", "Audit."));
        let mut texte = serde_json::to_value(&vieux).expect("le toolset se sérialise");
        texte["skills"]["rhai-pad"] = serde_json::to_value(&pad).expect("le skill se sérialise");
        let vieux: Toolset =
            serde_json::from_value(texte).expect("le toolset d'avant la règle se désérialise");

        // Un toolset omis à l'assemblage pour une autre raison : son module ne compile pas.
        let casse = Toolset::new(
            "casse".to_owned(),
            "le toolset casse".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "fn oops( {".to_owned(),
        )
        .expect("le toolset de fixture se construit")
        .with_skill(skill("oops", "casse", "Cassé."))
        .expect("le skill de fixture s'ajoute");

        let toolsets = vec![ops, vieux, casse];
        let limits = ScratchpadLimits::new();
        let assembled = assemble(&toolsets, &Capabilities::compiled(), &contexte_vide(), &limits);
        let presentes: Vec<&str> = assembled
            .presentation()
            .toolsets()
            .iter()
            .map(PresentedToolset::name)
            .collect();
        assert_eq!(
            presentes,
            vec!["ops"],
            "l'assemblage ne présente que `ops` (premisse du scénario)"
        );

        let outil = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_vide())
            .into_tool(
                "agent-test",
                Timestamp::from_millis(DEBUT_MS),
                &limits,
                Redactor::new(),
                #[cfg(feature = "embedding")]
                None,
            )
            .expect("l'outil skill se monte");

        let liste = outil.call(None, None).expect("la liste des skills se rend");
        let lignes: Vec<&str> = liste.lines().collect();
        assert!(
            !lignes.iter().any(|ligne| ligne.starts_with("- oops:")),
            "`oops` d'un toolset omis pour un module non compilable n'est pas listé: {liste}"
        );
        assert!(
            lignes.iter().any(|ligne| ligne.starts_with("- deploy:")),
            "la liste porte `deploy`: {liste}"
        );
        assert_eq!(
            lignes
                .iter()
                .filter(|ligne| ligne.starts_with("- rhai-pad:"))
                .count(),
            1,
            "la liste porte un seul `rhai-pad`, le skill intégré: {liste}"
        );
        assert!(
            !lignes.iter().any(|ligne| ligne.starts_with("- audit:")),
            "`audit` d'un toolset non présenté n'est pas listé: {liste}"
        );

        let integre = builtin_rhai_pad_skill(&limits).expect("le skill intégré se construit");
        let lu = outil.call(Some("rhai-pad"), None).expect("rhai-pad se lit");
        assert_eq!(lu, integre.body(), "lire rhai-pad rend le texte intégré");
    }

    /// Raises: `InvalidDefinition("session start out of range")` quand le début de session n'est pas une date.
    #[test]
    fn un_debut_de_session_hors_bornes_est_refuse() {
        let limits = ScratchpadLimits::new();
        let hors_bornes = [
            Timestamp::from_millis(u64::MAX),
            Timestamp::from_millis(u64::try_from(i64::MAX).expect("i64::MAX tient dans u64")),
        ];
        for instant in hors_bornes {
            let erreur = SessionSkills::collect(&[], &Presentation::new(), contexte_vide())
                .into_tool(
                    "agent-test",
                    instant,
                    &limits,
                    Redactor::new(),
                    #[cfg(feature = "embedding")]
                    None,
                )
                .expect_err("un début de session non représentable est refusé");
            assert!(
                matches!(&erreur, LymailleError::InvalidDefinition(message) if message == "session start out of range"),
                "le refus nomme l'horodatage hors bornes: {erreur:?}"
            );
        }
    }

    /// Scenario: le texte d'un skill est rendu et masqué
    #[test]
    fn le_texte_dun_skill_est_rendu_et_masque() {
        let corps = "Cluster {{context.params.cluster}}, démarrage {{session.started_at}}, jeton s3cret-value-123. Agent {{session.agent_id}}. Skills {{#each session.skills}}[{{this}}]{{/each}}. Toolsets {{#each session.toolsets}}<{{name}}>{{/each}}.";
        let ops = toolset_avec("ops", skill("deploy", "déploie le service", corps));
        let toolsets = vec![ops];
        let limits = ScratchpadLimits::new();
        let assembled = assemble(
            &toolsets,
            &Capabilities::compiled(),
            &contexte_avec_cluster(),
            &limits,
        );

        let mut redactor = Redactor::new();
        redactor
            .add_secret("s3cret-value-123")
            .expect("le secret de fixture est accepté");
        let outil = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_avec_cluster())
            .into_tool(
                "agent-test",
                Timestamp::from_millis(DEBUT_MS),
                &limits,
                redactor,
                #[cfg(feature = "embedding")]
                None,
            )
            .expect("l'outil skill se monte");

        let texte = outil.call(Some("deploy"), None).expect("le skill se lit");
        assert!(
            texte.contains("prod-42"),
            "le texte porte la valeur du paramètre: {texte}"
        );
        assert!(
            texte.contains("2026-12-01T10:00:00Z"),
            "le texte porte le début de session en RFC 3339 UTC: {texte}"
        );
        assert!(
            texte.contains("Agent agent-test."),
            "le gabarit voit l'identifiant d'agent passé à into_tool: {texte}"
        );
        assert!(
            texte.contains("Skills [deploy]."),
            "les skills de la session sont ceux retenus, sans rhai-pad: {texte}"
        );
        assert!(
            texte.contains("Toolsets <ops>."),
            "les toolsets de la session sont ceux présentés, et eux seuls: {texte}"
        );
        assert!(
            !texte.contains("s3cret-value-123"),
            "le secret déclaré n'apparaît pas dans le texte: {texte}"
        );
    }

    /// Scenario: la métadonnée du prompt est celle de l'outil skill
    #[test]
    fn la_metadonnee_du_prompt_est_celle_de_loutil_skill() {
        let corps = "Agent {{session.agent_id}}, début {{session.started_at}}, toolsets {{#each session.toolsets}}<{{name}}>{{/each}}, skills {{#each session.skills}}[{{this}}]{{/each}}.";
        let toolsets = vec![toolset_avec("ops", skill("deploy", "déploie le service", corps))];
        let limits = ScratchpadLimits::new();
        let assembled = assemble(&toolsets, &Capabilities::compiled(), &contexte_vide(), &limits);
        let debut = Timestamp::from_millis(DEBUT_MS);

        let meta = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_vide())
            .session_meta("main", debut)
            .expect("la métadonnée de session se rend");
        let prompt = render_prompt(corps, &contexte_vide(), &meta).expect("le gabarit du prompt se rend");

        let outil = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_vide())
            .into_tool(
                "main",
                debut,
                &limits,
                Redactor::new(),
                #[cfg(feature = "embedding")]
                None,
            )
            .expect("l'outil skill se monte");
        let texte = outil.call(Some("deploy"), None).expect("le skill se lit");

        assert!(
            prompt.contains("Agent main, début 2026-12-01T10:00:00Z, toolsets <ops>, skills [deploy]."),
            "le prompt voit l'agent, le début, les toolsets et les skills de la session: {prompt}"
        );
        assert_eq!(
            prompt, texte,
            "le prompt système et l'outil skill rendent les mêmes valeurs"
        );
    }

    /// Exécute `script` comme `execute`, avec `embedding` pour les index sémantiques des niveaux.
    #[cfg(feature = "embedding")]
    async fn execute_avec(
        kind: AgentKind,
        stores: &LymailleStores,
        session: &SessionId,
        script: &str,
        embedding: Option<&crate::embedding::config::EmbeddingService>,
    ) -> RunOutcome {
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
        let env = MemoryEnv {
            stores,
            session,
            sink: &sink,
            clock: &clock,
            shared_reference: None,
            embedding,
        };
        let modules = memory_modules(kind, &env).expect("les modules de Memory se rendent");
        let engine = register_modules(
            ScratchpadEngine::builder(ScratchpadLimits::new(), Presentation::new()),
            modules,
        )
        .build()
        .expect("le moteur de test se construit");
        let pad = Scratchpad::new(Arc::new(engine));
        let redactor = Redactor::new();
        let run_env = RunEnv::new("agent-de-test", &redactor, clock.as_ref());
        pad.run(script, &CancelHandle::new(), &run_env).await
    }

    /// Scenario « avec un service, la mémoire et les skills se cherchent ; sans, l'index est absent »
    /// (`natives.sdd`, amendement du 2026-12-03, lot 7) : avec un service dont la cible des Memory est
    /// enregistrée, les deux niveaux de mémoire et l'outil `skill` ont leur index ; sans service, ils
    /// répondent l'erreur d'index absent de `lymaille`.
    #[cfg(feature = "embedding")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn avec_un_service_la_memoire_et_les_skills_se_cherchent_sans_lindex_est_absent() {
        use sea_orm_migration::MigratorTrait as _;
        let db = crate::embedding::test_support::pg_db().await;
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("les tables de la crate se posent sur le banc");
        let stores = LymailleStores::new(db.clone(), "alice");
        let session = SessionId::new("s-s6").expect("identifiant de session non vide");

        let memoire = ::lymaille::Memory::new("profil", "titre", "corps").expect("une Memory valide");
        let texte_memoire = ::lymaille::memory_embedding_text(&memoire);
        let texte_skill =
            ::lymaille::skill_embedding_text("deploy", "déploie le service", "Déploie le service.");
        let fournisseur = Arc::new(
            crate::embedding::test_support::ScriptedProvider::nouveau("natives-s6", 3)
                .avec_vecteur("sujet", vec![1.0, 0.0, 0.0])
                .avec_vecteur(&texte_memoire, vec![1.0, 0.0, 0.0])
                .avec_vecteur(&texte_skill, vec![1.0, 0.0, 0.0]),
        );
        let service = crate::lymaille::store::vector::register_lymaille_memories(
            crate::embedding::config::EmbeddingService::new(db.clone())
                .expect("le service d'embedding se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte"),
        )
        .expect("la cible des Memory s'enregistre");

        let ecrite = execute(
            AgentKind::Config,
            &stores,
            &session,
            r#"memory_user::create("profil", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&ecrite),
            "la Memory utilisateur s'écrit: {}",
            ecrite.text()
        );

        // Avec le service : la mémoire utilisateur se cherche et rend la Memory écrite.
        let avec = execute_avec(
            AgentKind::Work,
            &stores,
            &session,
            r#"memory_user::search("sujet", 3)"#,
            Some(&service),
        )
        .await;
        assert!(
            succeeded(&avec) && avec.text().contains("profil"),
            "avec un service, la mémoire utilisateur se cherche: {}",
            avec.text()
        );
        // Sans service : l'index est absent, erreur explicite de `lymaille`.
        let sans = execute_avec(
            AgentKind::Work,
            &stores,
            &session,
            r#"memory_user::search("sujet", 3)"#,
            None,
        )
        .await;
        assert!(
            failed(&sans) && sans.text().contains("no semantic index"),
            "sans service, la recherche de mémoire répond l'index absent: {}",
            sans.text()
        );

        // Les skills : avec le service, l'outil cherche ; sans, il répond l'index absent.
        let toolsets = vec![toolset_avec(
            "ops",
            skill("deploy", "déploie le service", "Déploie le service."),
        )];
        let limits = ScratchpadLimits::new();
        let assembled = assemble(&toolsets, &Capabilities::compiled(), &contexte_vide(), &limits);
        let requete = json!({"query": "sujet", "limit": 2});
        let avec_index = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_vide())
            .into_tool(
                "main",
                Timestamp::from_millis(DEBUT_MS),
                &limits,
                Redactor::new(),
                Some(&service),
            )
            .expect("l'outil skill se monte avec le service");
        let trouve = ::lymaille::NativeTool::call(avec_index.as_ref(), &requete, &CancelHandle::new()).await;
        assert!(
            trouve.as_ref().is_ok_and(|texte| texte.contains("deploy")),
            "avec un service, l'outil skill cherche par le sens: {trouve:?}"
        );
        let sans_index = SessionSkills::collect(&toolsets, assembled.presentation(), contexte_vide())
            .into_tool(
                "main",
                Timestamp::from_millis(DEBUT_MS),
                &limits,
                Redactor::new(),
                None,
            )
            .expect("l'outil skill se monte sans service");
        let absent = ::lymaille::NativeTool::call(sans_index.as_ref(), &requete, &CancelHandle::new()).await;
        assert!(
            absent
                .as_ref()
                .is_err_and(|erreur| erreur.contains("no semantic index is provided for the skills")),
            "sans service, l'outil skill répond l'index absent: {absent:?}"
        );
    }

    /// Scenario « un service sans cible des Memory laisse l'index absent » (`natives.sdd`, amendement du
    /// 2026-12-03, lot 7) : un service présent dont la cible des Memory n'est pas enregistrée ne donne
    /// aucun index aux niveaux de mémoire ; la recherche répond l'index absent de `lymaille`.
    #[cfg(feature = "embedding")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn un_service_sans_cible_des_memory_laisse_lindex_absent() {
        use sea_orm_migration::MigratorTrait as _;
        let db = crate::embedding::test_support::pg_db().await;
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("les tables de la crate se posent sur le banc");
        let stores = LymailleStores::new(db.clone(), "alice");
        let session = SessionId::new("s-sans-cible").expect("identifiant de session non vide");
        let fournisseur = Arc::new(crate::embedding::test_support::ScriptedProvider::nouveau(
            "natives-sans-cible",
            3,
        ));
        // Le service a un fournisseur, mais `register_lymaille_memories` n'est pas appelé.
        let service = crate::embedding::config::EmbeddingService::new(db.clone())
            .expect("le service d'embedding se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte");

        let sans_cible = execute_avec(
            AgentKind::Work,
            &stores,
            &session,
            r#"memory_user::search("sujet", 3)"#,
            Some(&service),
        )
        .await;
        assert!(
            failed(&sans_cible) && sans_cible.text().contains("no semantic index"),
            "sans cible des Memory, la recherche répond l'index absent: {}",
            sans_cible.text()
        );
    }
}
