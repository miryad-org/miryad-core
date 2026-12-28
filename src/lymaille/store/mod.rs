//! Stores `SeaORM` des traits hôte de `lymaille`, construits par principal
//! (`src/lymaille/store/mod.sdd`).
//!
//! Les traits de `lymaille` ne prennent aucun propriétaire en paramètre (DSD `DEC-7`) : chaque
//! store est lié à un `subject` et n'est jamais partagé entre deux sujets. `LymailleStores` est
//! la fabrique — un exemplaire par montage de l'état, `Clone` mais jamais recyclé d'un sujet à
//! l'autre.
//!
//! Règles communes à tous les stores (./mod.sdd, clé de voûte du module) :
//!
//! 1. **Cloisonnement** : le `subject` du store fixe la frontière. Une lecture ou une écriture
//!    ne touche jamais la ligne privée d'un autre `subject` (DSD `AC-7`). Le catalogue
//!    (`miryad_lymaille_catalog_agents`, `miryad_lymaille_catalog_toolsets`) est lisible de
//!    tous ; le privé (`agents`, `toolsets`, lignes à `owner_id`) n'est lisible que de son
//!    propriétaire.
//! 2. **Principal à chaque appel** : les stores de définitions (agents, toolsets) résolvent le
//!    principal par [`Identity::resolve`] à chaque opération (DSD `DEC-3`) — `UnknownSubject`
//!    pour un `subject` sans compte, jamais de principal mis en cache ; l'`owner_id` d'une ligne
//!    privée est `CallerPrincipal::user_id`. Sessions et mémoires sont clés par `subject` et ne
//!    résolvent pas le principal.
//! 3. **Résolution d'un identifiant de définition** : [`identity::classify`] tranche —
//!    `Catalog` : la table `catalog_*` ; `Private` : la table privée avec
//!    `owner_id = user_id` ; `ReservedPrefix` ou identifiant invalide à la lecture : `Ok(None)`,
//!    jamais une erreur. Une résolution est **une** requête sur **une** table, sans union
//!    (DSD `DEC-19`).
//! 4. **Écriture d'une définition** : [`identity::check_write`] d'abord (`Catalog` exige un
//!    admin, `ReservedPrefix` refusé), l'objet passe par sa validation `lymaille` avant tout
//!    `INSERT`/`UPDATE`, l'écriture est un upsert sur la clé de la table visée et réécrit les
//!    colonnes dérivées comme les hooks de `../definitions/`.
//! 5. **Traduction des refus** : un refus de l'hôte (`Forbidden`, `ReservedPrefix`,
//!    `UnknownSubject`, `InvalidDefinition`) est rendu à `lymaille` par la variante
//!    `Store(<Display de la LymailleError, code MRD-LYMAILLE-NNN compris>)` de l'erreur du
//!    trait ; un `DbErr` devient `Store([`db_text`])` — jamais un secret ni le contenu d'un
//!    objet dans ce texte.
//! 6. **Horodatages** : `created_at` et `updated_at` sont posés par le store à l'heure UTC
//!    courante.

pub mod audit;
pub mod catalog;
pub mod draft;
pub mod events;
pub mod memory;
pub mod memory_user;
pub mod publish;
pub mod purge;
pub mod session;
pub mod session_index;
pub mod toolset;
pub mod write_journal;

/// Migration des brouillons de toolsets en `jsonb` sous PostgreSQL (`./draft_migration.sdd`).
pub(crate) mod draft_migration;
pub(crate) use draft_migration::draft_migrations;
/// Relecture des définitions d'agents écrites par `lymaille` 0.3
/// (`./agent_migration.sdd`, issue #119).
pub(crate) mod agent_migration;
pub(crate) use agent_migration::agent_migrations;
/// Migration de vectorisation des Memory (`./vector_migration.sdd`), compilée seulement sous
/// `embedding` en plus de `lymaille`.
#[cfg(feature = "embedding")]
pub(crate) mod vector_migration;
#[cfg(feature = "embedding")]
pub(crate) use vector_migration::vector_migrations;
/// Memory comme table vectorisée (`./vector.sdd`), compilée seulement sous `embedding`.
#[cfg(feature = "embedding")]
pub mod vector;
#[cfg(feature = "embedding")]
pub use vector::register_lymaille_memories;

pub use audit::AuditWriter;
pub use catalog::{SeaAgentStore, SeaProfileStore, SeaProviderStore};
pub use draft::SeaDraftStore;
pub use events::{LoggedEvent, ReplayPage, SeaEventLog};
pub use memory::SeaMemoryStore;
pub use memory_user::{
    MemoryScopeCount, delete_memory, list_memories, memory_scopes, purge_subject_memories, read_memory,
};
pub use purge::{PurgeReport, purge_sessions};
pub use session::SeaSessionStore;
pub use session_index::SeaSessionIndex;
pub use toolset::{SeaContextStore, SeaContextTypeStore, SeaToolsetStore};
pub use write_journal::WriteScope;

use sea_orm::DatabaseConnection;
use sea_orm::DbErr;

use super::host::SharedHost;
use super::identity::Identity;

/// Fabrique des stores du module, liée à un `subject` (DSD `DEC-7`) : jamais partagé entre deux
/// sujets, chaque store qu'elle rend est `Clone` et porte le même `subject`.
#[derive(Clone)]
pub struct LymailleStores {
    db: DatabaseConnection,
    identity: Identity,
    subject: String,
    /// Hôte partagé pour la résolution des identifiants `H_…` (amendement DEC-27) : `None` par
    /// défaut, posé par [`LymailleStores::with_host`] ; seule la fabrique de contextes le propage.
    host: Option<SharedHost>,
}

impl LymailleStores {
    /// Attache la fabrique à une connexion et à un `subject` de session (verbatim, claim `sub`).
    #[must_use]
    pub fn new(db: DatabaseConnection, subject: impl Into<String>) -> Self {
        let identity = Identity::new(db.clone());
        Self {
            db,
            identity,
            subject: subject.into(),
            host: None,
        }
    }

    /// Attache l'hôte partagé (amendement DEC-27 de ./mod.sdd) : `contexts()` délègue à cet hôte
    /// la résolution des identifiants `H_…` (./toolset.sdd) ; les autres stores l'ignorent.
    #[must_use]
    pub fn with_host(mut self, host: SharedHost) -> Self {
        self.host = Some(host);
        self
    }

    /// Le `subject` auquel cette fabrique (et chaque store qu'elle rend) est liée.
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// Store des sessions, clé par `(subject, session_id)` (`./session.sdd`).
    #[must_use]
    pub fn sessions(&self) -> SeaSessionStore {
        SeaSessionStore::new(self.db.clone(), self.subject.clone())
    }

    /// Store des définitions d'agent, catalogue et privé (`./catalog.sdd`).
    #[must_use]
    pub fn agents(&self) -> SeaAgentStore {
        SeaAgentStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Store des profils de modèle, table globale (`./catalog.sdd`).
    #[must_use]
    pub fn profiles(&self) -> SeaProfileStore {
        SeaProfileStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Store des providers, table globale en lecture libre (`./catalog.sdd`).
    #[must_use]
    pub fn providers(&self) -> SeaProviderStore {
        SeaProviderStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Store des toolsets, version active et brouillon (`./toolset.sdd`).
    #[must_use]
    pub fn toolsets(&self) -> SeaToolsetStore {
        SeaToolsetStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Store des types de contexte, table globale interne (`./toolset.sdd`).
    #[must_use]
    pub fn context_types(&self) -> SeaContextTypeStore {
        SeaContextTypeStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Store des contextes de toolset, table globale interne (`./toolset.sdd`).
    #[must_use]
    pub fn contexts(&self) -> SeaContextStore {
        SeaContextStore::new(
            self.db.clone(),
            self.identity.clone(),
            self.subject.clone(),
            self.host.clone(),
        )
    }

    /// Store des mémoires, clé par `(subject, portée, identifiant)` (`./memory.sdd`).
    #[must_use]
    pub fn memories(&self) -> SeaMemoryStore {
        SeaMemoryStore::new(self.db.clone(), self.subject.clone())
    }

    /// Store des brouillons de définitions (`./draft.sdd`, amendement lot 2 de `./mod.sdd`).
    #[must_use]
    pub fn drafts(&self) -> SeaDraftStore {
        SeaDraftStore::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }

    /// Index des sessions et de leurs erreurs de script (`./session_index.sdd`, amendement lot 2
    /// de `./mod.sdd`).
    #[must_use]
    pub fn session_index(&self) -> SeaSessionIndex {
        SeaSessionIndex::new(self.db.clone(), self.identity.clone(), self.subject.clone())
    }
}

/// Texte expurgé d'un `DbErr` pour la règle 5 : ni un secret, ni le contenu d'un objet. Le
/// `Display` de `SeaORM` 2.x/sqlx 0.9 ne rend que le message de la base — l'instruction et ses
/// paramètres liés n'apparaissent que dans le `Debug`. Seule réserve : une erreur de
/// décodage d'une colonne peut avoir sa cause (le texte serde) qui cite la valeur décodée —
/// elle est réduite à une phrase fixe.
///
/// La détection du décodage se fait par sonde sur le `Debug` de l'erreur : les variantes
/// de décodage du pilote sqlx (`ColumnDecode`, `Decode`) y laissent leur nom de variante
/// (`Debug` dérivé, `RuntimeErr`/`DbErr` le propagent). Aucun chemin d'import sqlx n'est écrit
/// ici à dessein : `sea_orm::sqlx` et la variante sqlx de `RuntimeErr` n'existent que
/// derrière la feature `sqlx-dep` de `sea-orm`, que notre `Cargo.toml` n'active pas — une
/// correspondance structurelle sur ces variantes rendrait ce fichier incompilable selon le
/// graphe de features. Angle mort assumé : un futur erreur de décodage dont le `Debug` ne
/// porterait aucun de ces marqueurs (autre moteur, renommage amont) passerait en pass-through
/// de son `Display` ; les erreurs de syntaxe `serde_json` ne citent pas la valeur brute,
/// l'exposition y est limitée. Une fausse correspondance (le texte d'une erreur quelconque
/// contenant ces marqueurs) réduit à la phrase fixe : c'est perdant en précision, jamais en
/// confidentialité.
pub(crate) fn db_text(error: &DbErr) -> String {
    let debug_probe = format!("{error:?}");
    if debug_probe.contains("ColumnDecode") || debug_probe.contains("Decode(") {
        "database failed to decode a stored column".to_owned()
    } else {
        error.to_string()
    }
}

/// Base de test des stores : SQLite mémoire ou PostgreSQL réel derrière `MIRYAD_TEST_PG_URL`,
/// migrations de l'hôte appliquées (`src/matrix/store/test_support.sdd`, même contrat pour le
/// module `lymaille`, dont le store n'exerce les règles que sur une base migrée).
#[cfg(test)]
pub(crate) mod test_support {
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::sea_query::{Alias, Expr, Query};
    use sea_orm::{ActiveModelTrait, ConnectionTrait, DatabaseConnection};

    use ::lymaille::{ContextLevel, ContextType, RoleDecl, Toolset, ToolsetContext};
    use vynil_core::Semver;

    use crate::lymaille::definitions::mcp_server;

    /// Variable d'environnement qui porte l'URL PostgreSQL de test (jamais affichée).
    const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

    /// URL PostgreSQL de test, si la variable est posée et non vide.
    fn pg_url() -> Option<String> {
        std::env::var(PG_URL_VAR).ok().filter(|value| !value.is_empty())
    }

    /// Base neuve et migrée (migrations de l'hôte, `lymaille` comprises sous la feature) :
    /// délègue à [`crate::test_pg::test_db`] (`src/test_pg.sdd`, case W5). Sans
    /// `MIRYAD_TEST_PG_URL` : SQLite mémoire, une seule connexion (sinon chaque connexion du
    /// pool verrait sa propre base). Avec : un schéma neuf `t_<10 chiffres>_<8 hex>` sur la base
    /// PostgreSQL, et un pool dont le `search_path` est ce schéma **puis `public`** (case V1,
    /// `/src/feeds/vector_migration.sdd`). Les messages d'échec ne citent jamais l'URL (elle
    /// porte un mot de passe).
    pub(crate) async fn test_db() -> DatabaseConnection {
        crate::test_pg::test_db().await
    }

    /// Base PostgreSQL neuve, migrée, dont le pool n'a qu'**une** connexion (`hub.sdd`, case Q2, `DEC-4`) :
    /// le sémaphore FIFO d'un pool à une connexion sert de recette déterministe. Pas de repli : sans
    /// `MIRYAD_TEST_PG_URL`, le test échoue en nommant la variable.
    pub(crate) async fn test_db_pg_une_connexion() -> DatabaseConnection {
        crate::test_pg::test_db_une_connexion().await
    }

    // ── Fixtures du catalogue (motif des tests de `../script_runner.rs`) ────
    // Déplacées ici par la case 7 du lot correctif C1 (`../../dashboards/scripted/executor.sdd`)
    // pour que le scénario des deux sujets de droits différents croise les droits du type avec un
    // ScriptRunner réel sans dupliquer la fixture.

    /// Valeur de `script_grants` contractuelle : objet à exactement `toolsets` et `modules`.
    pub(crate) fn grants(toolsets: &[&str], modules: &[&str]) -> serde_json::Value {
        serde_json::json!({"toolsets": toolsets, "modules": modules})
    }

    /// Ligne de type de contexte au catalogue. `active` : la version active est posée (sinon la
    /// ligne n'en porte aucune — le type est là mais sans droits activables).
    pub(crate) async fn inserer_type(
        db: &DatabaseConnection,
        name: &str,
        script_grants: serde_json::Value,
        active: bool,
    ) {
        let context_type = ContextType::new(
            name.to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            serde_json::json!({}),
        )
        .expect("le type de fixture se construit");
        let active_value = if active {
            serde_json::to_value(context_type).expect("l'actif se serialise")
        } else {
            serde_json::Value::Null
        };
        let active_expr = if active {
            Expr::val(active_value)
        } else {
            Expr::null()
        };
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_context_types"))
            .columns([
                Alias::new("name"),
                Alias::new("version"),
                Alias::new("allowed_agents"),
                Alias::new("script_grants"),
                Alias::new("active"),
                Alias::new("draft"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(name),
                Expr::val("1.0.0"),
                Expr::val(serde_json::json!([])),
                Expr::val(script_grants),
                active_expr,
                Expr::null(),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de type insérée");
    }

    /// Ligne de contexte du catalogue (`miryad_lymaille_catalog_contexts`), référence de type
    /// optionnelle et liaisons rôle → serveur.
    pub(crate) async fn inserer_contexte(
        db: &DatabaseConnection,
        name: &str,
        type_ref: Option<&str>,
        roles: &[(&str, &str)],
    ) {
        let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::Shared)
            .expect("le contexte de fixture se construit");
        for (role, server) in roles {
            context = context
                .with_role((*role).to_owned(), (*server).to_owned())
                .expect("la liaison de fixture est acceptée");
        }
        let value = serde_json::to_value(context).expect("le contexte se serialise");
        let type_expr = match type_ref {
            Some(reference) => Expr::val(reference.to_owned()),
            None => Expr::null(),
        };
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_contexts"))
            .columns([
                Alias::new("name"),
                Alias::new("context"),
                Alias::new("context_type"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(name),
                Expr::val(value),
                type_expr,
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de contexte insérée");
    }

    /// Toolset actif au catalogue, avec ses rôles déclarés (nom, requis).
    pub(crate) fn toolset(name: &str, roles: &[(&str, bool)]) -> Toolset {
        let mut toolset = Toolset::new(
            name.to_owned(),
            format!("le toolset {name}"),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "fn noop() { 1 }".to_owned(),
        )
        .expect("le toolset de fixture se construit");
        for (role, required) in roles {
            toolset = toolset
                .with_role(RoleDecl::new((*role).to_owned(), *required))
                .expect("le role de fixture est accepte");
        }
        toolset
    }

    /// Écrit la version **active** d'un toolset (et jamais un brouillon).
    pub(crate) async fn inserer_toolset_actif(db: &DatabaseConnection, toolset: &Toolset) {
        let active = serde_json::to_value(toolset).expect("l'actif se serialise");
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_toolsets"))
            .columns([
                Alias::new("toolset_id"),
                Alias::new("version"),
                Alias::new("active"),
                Alias::new("draft"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(toolset.name()),
                Expr::val(toolset.version().to_string()),
                Expr::val(active),
                Expr::null(),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne active de toolset insérée");
    }

    /// Ligne de `miryad_lymaille_mcp_servers`.
    pub(crate) async fn inserer_serveur(
        db: &DatabaseConnection,
        name: &str,
        url: &str,
        auth_mode: &str,
        auth_ref: Option<&str>,
        groupes: serde_json::Value,
    ) {
        let actif = mcp_server::ActiveModel {
            id: NotSet,
            name: Set(name.to_owned()),
            url: Set(url.to_owned()),
            request_timeout_secs: Set(30),
            connect_timeout_secs: Set(5),
            auth_mode: Set(auth_mode.to_owned()),
            auth_ref: Set(auth_ref.map(str::to_owned)),
            allowed_groups: Set(groupes),
            created_at: Set(chrono::Utc::now()),
        };
        actif.insert(db).await.expect("ligne mcp_servers de test");
    }

    /// Scenario (case V1, `/src/feeds/vector_migration.sdd`) : le `search_path` posé par
    /// `test_db` porte le schéma neuf **puis `public`** — `test_db` applique le migrateur
    /// central et sans ce `public`, le type `vector` de l'extension `pgvector` (qui vit dans
    /// `public` sur le banc) serait introuvable dès que la liste centrale portera des colonnes
    /// `vector`. Banc : `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn le_search_path_de_test_resout_le_type_vector() {
        assert!(
            pg_url().is_some(),
            "MIRYAD_TEST_PG_URL absente : ce test exige le banc PostgreSQL"
        );
        let db = test_db().await;
        let ligne = db
            .query_one_raw(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT current_schema() AS sch, (to_regtype('vector') IS NOT NULL)::text AS connu"
                    .to_owned(),
            ))
            .await
            .expect("la sonde de search_path réussit")
            .expect("la sonde rend une ligne");
        let schema: String = ligne
            .try_get::<String>("", "sch")
            .expect("current_schema() est une chaîne");
        assert!(
            schema.starts_with("t_"),
            "le schéma courant est un schéma de test neuf : {schema}"
        );
        let connu: String = ligne
            .try_get::<String>("", "connu")
            .expect("la sonde to_regtype est une chaîne");
        assert_eq!(
            connu, "true",
            "le type vector se résout dans le search_path : celui-ci doit porter public après le schéma de test"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::LymailleStores;
    use super::test_support::test_db;
    use crate::users::membership::{self, sync_group_memberships};
    use crate::users::resolve_user;
    use ::lymaille::AgentDefinition;
    use ::lymaille::AgentKind;
    use ::lymaille::AgentStore as _;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::entity::prelude::*;

    /// Compte local de test, membre ou non du groupe `admin`.
    async fn user(db: &DatabaseConnection, subject: &str, admin: bool) {
        let account = resolve_user(db, subject, None)
            .await
            .expect("compte local de test créé");
        if admin {
            sync_group_memberships(db, account.id, &["admin".to_string()])
                .await
                .expect("appartenance au groupe admin posée");
        }
    }

    /// Retrait de toutes les appartenances d'un compte (fixture : le chemin de production des
    /// appartenances est `sync_group_memberships`).
    async fn strip_memberships(db: &DatabaseConnection, subject: &str) {
        let account = crate::users::user::Entity::find()
            .filter(crate::users::user::Column::Subject.eq(subject))
            .one(db)
            .await
            .expect("compte local retrouvé")
            .expect("le compte local existe");
        membership::Entity::delete_many()
            .filter(membership::Column::UserId.eq(account.id))
            .exec(db)
            .await
            .expect("appartenances retirées");
    }

    fn agent(id: &str) -> AgentDefinition {
        AgentDefinition::new(id.to_string(), AgentKind::Work, "prompt de test".to_string())
            .with_profile("qwen".to_string())
    }

    /// Les huit accesseurs rendent bien les huit types de store (`Exposes`), et l'amendement lot 2
    /// ajoute `drafts()` et `session_index()` — test des chemins plats : les nouveaux enfants
    /// (`audit`, `purge`, `write_journal`) et leurs types atteignables à plat depuis `store`
    /// (`AuditWriter`, `purge_sessions`, `PurgeReport`, `WriteScope`).
    #[tokio::test]
    async fn the_factory_renders_the_eight_stores() {
        let db = test_db().await;
        let stores = LymailleStores::new(db.clone(), "alice");
        let _: super::SeaSessionStore = stores.sessions();
        let _: super::SeaAgentStore = stores.agents();
        let _: super::SeaProfileStore = stores.profiles();
        let _: super::SeaProviderStore = stores.providers();
        let _: super::SeaToolsetStore = stores.toolsets();
        let _: super::SeaContextTypeStore = stores.context_types();
        let _: super::SeaContextStore = stores.contexts();
        let _: super::SeaMemoryStore = stores.memories();
        let _: super::SeaDraftStore = stores.drafts();
        let _: super::SeaSessionIndex = stores.session_index();
        assert_eq!(stores.subject(), "alice", "`subject()` rend le sujet verbatim");
        let clone = stores.clone();
        assert_eq!(clone.subject(), "alice", "la fabrique est `Clone`");

        // Chemins plats de l'amendement lot 2 : les ré-exports du module `store` existent et
        // portent les contrats annoncés par `./mod.sdd` (`Exposes`).
        let audit: super::AuditWriter = super::AuditWriter::spawn(db.clone());
        drop(audit);
        let report: super::PurgeReport =
            super::purge_sessions(&db, chrono::Utc::now(), super::purge::DEFAULT_RETENTION)
                .await
                .expect("la purge d'une base sans sessions réussit");
        assert_eq!(
            report,
            super::PurgeReport {
                sessions: 0,
                script_errors: 0,
                write_journal: 0,
                session_events: 0,
                session_memories: 0,
                session_images: 0,
            },
            "`purge_sessions` ré-exporté rend un rapport à zéro sur une base neuve"
        );
        let scope = super::WriteScope {
            run_key: "run-plat".to_string(),
            step_key: "step-plat".to_string(),
        };
        let key = super::write_journal::op_key(
            super::write_journal::Op::Create,
            "widget",
            None,
            &serde_json::json!({"v": 1}),
        );
        assert_eq!(key.len(), 64, "`op_key` est un SHA-256 hexadécimal");
        assert!(
            matches!(super::write_journal::replay(&db, &scope, &key).await, Ok(None)),
            "aucune écriture journalisée sur une base neuve"
        );
    }

    /// `Scenario` « deux sujets ne se voient pas, le catalogue est commun » : la ligne privée
    /// d'`alice` est invisible à `bob`, la ligne `G_y` du catalogue écrite par un admin est
    /// lisible des deux.
    #[tokio::test]
    async fn two_subjects_are_separated_and_the_catalog_is_shared() {
        let db = test_db().await;
        user(&db, "alice", false).await;
        user(&db, "bob", false).await;
        user(&db, "root", true).await;

        LymailleStores::new(db.clone(), "alice")
            .agents()
            .put_agent(&agent("x"))
            .await
            .expect("alice écrit son agent privé `x`");
        LymailleStores::new(db.clone(), "root")
            .agents()
            .put_agent(&agent("G_y"))
            .await
            .expect("l'admin écrit `G_y` au catalogue");

        let bob = LymailleStores::new(db.clone(), "bob").agents();
        assert!(
            matches!(bob.get_agent("x").await, Ok(None)),
            "`bob` ne lit pas le privé d'une autre : {:?}",
            bob.get_agent("x").await
        );
        assert_eq!(
            bob.get_agent("G_y").await.expect("le catalogue se lit"),
            Some(agent("G_y")),
            "`G_y` est la définition du catalogue"
        );
        assert_eq!(
            LymailleStores::new(db.clone(), "alice")
                .agents()
                .get_agent("G_y")
                .await
                .expect("le catalogue se lit"),
            Some(agent("G_y")),
            "le catalogue est commun"
        );
    }

    /// `Scenario` « un identifiant de casse réservée n'est ni lu ni écrit » : la lecture rend
    /// `Ok(None)` (règle 3, jamais une erreur), l'écriture est un refus dont le texte cite
    /// `MRD-LYMAILLE-003` (règle 5).
    #[tokio::test]
    async fn the_reserved_case_is_neither_read_nor_written() {
        let db = test_db().await;
        user(&db, "bob", false).await;
        let agents = LymailleStores::new(db.clone(), "bob").agents();

        assert!(
            matches!(agents.get_agent("g_x").await, Ok(None)),
            "la lecture de `g_x` rend `Ok(None)` : {:?}",
            agents.get_agent("g_x").await
        );
        let refused = agents
            .put_agent(&agent("g_x"))
            .await
            .expect_err("l'écriture de `g_x` est refusée");
        let text = refused.to_string();
        assert!(
            text.contains("MRD-LYMAILLE-003"),
            "le refus de préfixe réservé cite le code MRD (règle 5) : {text}"
        );
    }

    /// `Scenario` « l'écriture au catalogue exige un admin au moment de l'appel » (DSD `AC-5`) :
    /// retirée du groupe admin entre les deux appels, `alice` est refusée au second — le
    /// principal n'est jamais mis en cache (règle 2).
    #[tokio::test]
    async fn the_catalog_write_requires_admin_at_call_time() {
        let db = test_db().await;
        user(&db, "alice", true).await;
        let agents = LymailleStores::new(db.clone(), "alice").agents();

        agents
            .put_agent(&agent("G_a"))
            .await
            .expect("admin, alice écrit `G_a` au catalogue");

        strip_memberships(&db, "alice").await;

        let refused = agents
            .put_agent(&agent("G_b"))
            .await
            .expect_err("non-admin au second appel, l'écriture est refusée");
        let text = refused.to_string();
        assert!(
            text.contains("MRD-LYMAILLE-002"),
            "le refus cite le code MRD (règle 5) : {text}"
        );
    }

    /// `Scenario` « un subject sans compte est refusé » (DSD `DEC-3`) : lecture d'agent par
    /// `ghost` → variante `Store` citant `MRD-LYMAILLE-001`, aucune ligne créée.
    #[tokio::test]
    async fn a_subject_without_account_is_refused() {
        let db = test_db().await;
        let agents = LymailleStores::new(db.clone(), "ghost").agents();

        let refused = agents
            .get_agent("x")
            .await
            .expect_err("aucun compte derrière `ghost`");
        let text = refused.to_string();
        assert!(
            text.contains("MRD-LYMAILLE-001"),
            "`UnknownSubject` traverse en `Store` avec son code : {text}"
        );
        let rows = crate::users::user::Entity::find()
            .all(&db)
            .await
            .expect("relecture de miryad_users");
        assert!(rows.is_empty(), "la résolution ne crée aucun compte : {rows:?}");
    }

    /// Règle 5, branche « erreur de décodage » de `db_text` : une colonne JSON corrompue en base
    /// est rendue à `lymaille` par la phrase fixe — ni le texte serde, ni la valeur de la colonne
    /// (le secret ci-dessous) ne doivent apparaître dans l'erreur.
    ///
    /// Exercé sur SQLite seulement : la colonne `definition` y est un `TEXT` (affinité SQLite,
    /// pas de contrôle JSON) que l'on peut corrompre par un `UPDATE` brut ; PostgreSQL stocke un
    /// vrai `json` et refuserait la corruption au `UPDATE`, il n'y a donc là-bas aucun
    /// `ColumnDecode` à exercer — le tester sur PG serait un faux test.
    #[tokio::test]
    async fn a_corrupt_json_column_is_reduced_to_a_fixed_sentence() {
        let db = test_db().await;
        if !matches!(db.get_database_backend(), sea_orm::DatabaseBackend::Sqlite) {
            return;
        }
        user(&db, "root", true).await;
        let agents = LymailleStores::new(db.clone(), "root").agents();
        agents
            .put_agent(&agent("G_x"))
            .await
            .expect("la fixture écrit `G_x` au catalogue");
        db.execute_unprepared(
            "UPDATE miryad_lymaille_catalog_agents SET definition = '{\"prompt\":\"SECRET-dans-la-colonne\"'",
        )
        .await
        .expect("SQLite accepte la colonne corrompue (JSON tronqué, pas de contrôle)");

        let refused = agents
            .get_agent("G_x")
            .await
            .expect_err("la colonne corrompue ne se décode pas");
        let text = refused.to_string();
        assert!(
            text.ends_with("database failed to decode a stored column"),
            "le décodage raté est réduit à la phrase fixe, préfixe de `Store` compris (règle 5) : {text}"
        );
        assert!(
            !text.contains("SECRET"),
            "la valeur de la colonne ne fuit pas dans l'erreur : {text}"
        );
    }

    /// Amendement DEC-27 de ./mod.sdd : `with_host` propage l'hôte au store de contextes —
    /// sans hôte, `contexts()` rend `Ok(None)` fermé sur `H_…` ; avec hôte, `get_context`
    /// délègue à `resolve_context`. La table des contextes est retirée : preuve qu'aucune
    /// requête ne part sur le chemin `H_…`.
    #[tokio::test]
    async fn with_host_propagates_the_host_to_the_context_store() {
        use ::lymaille::ContextStore as _;

        struct GrantHost;
        #[async_trait::async_trait]
        impl crate::lymaille::host::LymailleHost for GrantHost {
            async fn resolve_context(
                &self,
                id: &str,
                _caller: &crate::lymaille::identity::CallerPrincipal,
            ) -> Result<Option<::lymaille::ToolsetContext>, crate::lymaille::host::HostError> {
                if id == "H_sbx" {
                    Ok(Some(
                        ::lymaille::ToolsetContext::new(
                            "H_sbx".to_string(),
                            ::lymaille::ContextLevel::Shared,
                        )
                        .expect("contexte de fixture"),
                    ))
                } else {
                    Ok(None)
                }
            }
        }

        let db = test_db().await;
        user(&db, "alice", false).await;
        // La table `miryad_lymaille_contexts` n'existe plus sous lot 2 (`DEC-20`) : la moindre
        // requête sur le chemin `H_…` rendrait une erreur, pas `None` — preuve d'absence de
        // requête.

        let stores = LymailleStores::new(db.clone(), "alice");
        assert!(
            matches!(stores.contexts().get_context("H_sbx").await, Ok(None)),
            "`None` par défaut, sans `with_host` : {:?}",
            stores.contexts().get_context("H_sbx").await
        );

        let stores = stores.with_host(std::sync::Arc::new(GrantHost));
        assert!(
            stores
                .contexts()
                .get_context("H_sbx")
                .await
                .expect("l'hôte propagé par `with_host` répond")
                .is_some(),
            "avec hôte, `contexts()` délègue à `resolve_context`"
        );
    }

    /// Amendement 2026-12-06 (API mémoire d'un utilisateur, DSD
    /// `miryad-core/memoire-semantique` `OI-8`) : test de chemins plats du module `store` — les
    /// trois noms ré-exportés à plat se nomment depuis `crate::lymaille::store::` sans nommer le
    /// module `memory_user`. Compilation seule, forme des témoins du test
    /// `chemins_plats_resolvent` de `../mod.rs` : témoins `Option<>` en paramètre, fonctions
    /// référencées en valeur et `black_box`ées sans appel.
    #[test]
    fn les_chemins_plats_du_store_resolvent() {
        fn witness(_: Option<crate::lymaille::store::MemoryScopeCount>) {}
        witness(None);
        std::hint::black_box(crate::lymaille::store::memory_scopes);
        std::hint::black_box(crate::lymaille::store::purge_subject_memories);
    }
}
