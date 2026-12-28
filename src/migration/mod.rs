//! Migrations internes (`miryad_*`) — à appliquer via [`Migrator`](crate::migration::Migrator)::`up`.

mod lock;
mod m20260822_000001_create_api_tokens;
mod m20260822_000002_create_users_groups;
mod m20260822_000003_seed_admin_group;
#[cfg(feature = "workflow")]
mod m20260923_000001_create_workflow_definitions;
mod m20260930_000001_index_api_tokens_subject;

pub use lock::up_locked;

use sea_orm::sea_query::IntoIden;

/// Migrateur interne miryad-core (tables `miryad_*`, tracking table dédiée).
///
/// **Attention — `fresh` et `reset` héritées de `sea_orm_migration` restent destructeurs
/// au-delà de `miryad_*`** : `fresh` droppe **toutes** les tables de la connexion, celles de
/// l'application consommatrice comprises. Pas de wrapper — ne jamais les appeler sur une
/// connexion partagée en production (arbitré le 2026-09-29, ./mod.sdd `Must`).
///
/// **`steps` `Some(n)` peut laisser le moteur dans un état partiel** — par exemple une base à
/// jour de la migration 002 sans le groupe `admin` posé par le seed 003. C'est une
/// responsabilité du caller : aucun wrapper ne force `None` ; n'appeler `up`/`down` avec
/// `Some(n)` que si cet état intermédiaire est celui voulu (arbitré le
/// 2026-09-29, ./mod.sdd `Must`).
pub struct Migrator;

impl sea_orm_migration::MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
        let migrations = vec![
            Box::new(m20260822_000001_create_api_tokens::Migration)
                as Box<dyn sea_orm_migration::MigrationTrait>,
            Box::new(m20260822_000002_create_users_groups::Migration),
            Box::new(m20260822_000003_seed_admin_group::Migration),
            #[cfg(feature = "workflow")]
            Box::new(m20260923_000001_create_workflow_definitions::Migration),
            Box::new(m20260930_000001_index_api_tokens_subject::Migration),
        ];
        // Amendement 2026-10-06 (`matrix`) : fin de liste, jamais avant une entrée existante.
        // Le type est annoté : sous `lymaille` un second `collect()` enchaîne dessus et
        // l'inférence ne remonte plus le `dyn` depuis l'expression de retour.
        #[cfg(feature = "matrix")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::matrix::store::migrations())
            .collect();
        // Amendement 2026-11-02 (`lymaille`) : fin de liste, après les entrées `matrix`
        // éventuelles, jamais avant une entrée existante. Le type est annoté : sous `dashboards`
        // un second `collect()` enchaîne dessus et l'inférence ne remonte plus le `dyn` depuis
        // l'expression de retour (même raison que l'annotation `matrix` ci-dessus).
        #[cfg(feature = "lymaille")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::migrations())
            .collect();
        // Amendement 2026-11-24 (`dashboards`) : fin de liste, après les entrées `lymaille`
        // éventuelles, jamais avant une entrée existante. Le type est annoté : sous `events`
        // un second `collect()` enchaîne dessus et l'inférence ne remonte plus le `dyn` depuis
        // l'expression de retour (même raison que l'annotation `matrix` ci-dessus).
        #[cfg(feature = "dashboards")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::dashboards::migrations())
            .collect();
        // Amendement 2026-11-24 (`events`) : fin de liste, après les entrées `dashboards`
        // éventuelles, jamais avant une entrée existante. Le type est annoté : sous `triggers`
        // un second `collect()` enchaîne dessus (même raison que ci-dessus).
        #[cfg(feature = "events")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::events::migrations())
            .collect();
        // Amendement 2026-11-24 (`triggers`) : fin de liste, après l'entrée `events` (la feature
        // l'implique), jamais avant une entrée existante.
        #[cfg(feature = "triggers")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::triggers::migrations())
            .collect();
        // Amendement 2026-11-27 (`notifications`) : fin de liste, après les entrées `events` et,
        // le cas échéant, `triggers`, jamais avant une entrée existante.
        #[cfg(feature = "notifications")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::notifications::migrations())
            .collect();
        // Amendement 2026-11-27 (`feeds`, case F3 du lot 2) : toute fin de liste, après les
        // entrées `events`, `triggers` et, le cas échéant, `notifications`, jamais avant une
        // entrée existante.
        #[cfg(feature = "feeds")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> =
            migrations.into_iter().chain(crate::feeds::migrations()).collect();
        // Amendement 2026-11-29 (`feeds` et `embedding`, case V3 du lot 3) : toute fin de liste,
        // après l'entrée `feeds` (`m20261129_000001_create_feeds`), jamais avant une entrée
        // existante. L'une des deux features seule n'ajoute rien — le garde est la conjunction
        // des deux ; le ré-export `vector_migrations` de `crate::feeds` n'existe que sous
        // `embedding` (`../feeds/vector_migration.sdd`, une entrée :
        // `m20261130_000001_add_feed_entry_embedding`).
        #[cfg(all(feature = "feeds", feature = "embedding"))]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::feeds::vector_migrations())
            .collect();
        // Amendement 2026-12-03 (lot 7, case S2) : toute fin de liste, après les entrées de
        // vectorisation des flux, pour garder l'ordre central chronologique
        // (`../lymaille/store/vector_migration.sdd`).
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::store::vector_migrations())
            .collect();
        // Amendement 2026-12-04 (lot 7, case Q1) : toute fin de liste, après la vectorisation des Memory
        // (`../lymaille/store/draft_migration.sdd`).
        #[cfg(feature = "lymaille")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::store::draft_migrations())
            .collect();
        // Amendement 2026-12-12 (issue #119) : toute fin de liste, après l'entrée des brouillons
        // (`../lymaille/store/agent_migration.sdd`), jamais avant une entrée existante.
        #[cfg(feature = "lymaille")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::store::agent_migrations())
            .collect();
        // Amendement 2026-12-12 (issue #121) : toute fin de liste, après l'entrée lymaille
        // (le cas échéant), jamais avant une entrée existante
        // (`../dashboards/owner_migration.sdd`).
        #[cfg(feature = "dashboards")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::dashboards::owner_migrations())
            .collect();
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`, tâche 0.11.0 de
        // `../lymaille/migration.sdd`) : toute fin de liste, après l'entrée lymaille (le cas
        // échéant) et les entrées des stores, jamais avant une entrée existante — les types de
        // contexte personnels (`../lymaille/migration.rs`,
        // `../lymaille/definitions/private_context_type.sdd`).
        #[cfg(feature = "lymaille")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::user_context_types_migrations())
            .collect();
        // Amendement 2026-12-28 (tâche 0.11.0 images de `../lymaille/migration.sdd`,
        // `../lymaille/interactive/images.sdd`) : toute fin de liste, après la migration des
        // types de contexte personnels — les octets des images des conversations
        // (`../lymaille/migration.rs`, `miryad_lymaille_images`).
        #[cfg(feature = "lymaille")]
        let migrations: Vec<Box<dyn sea_orm_migration::MigrationTrait>> = migrations
            .into_iter()
            .chain(crate::lymaille::images_migrations())
            .collect();
        migrations
    }

    /// Table de suivi dédiée, distincte du défaut `seaql_migrations` — une app consommatrice
    /// compose ce `Migrator` avec son propre `MigratorTrait` métier sur la même connexion
    /// (pattern documenté). Sans ça, `sea_orm_migration::Migrator::up()` valide que *toute*
    /// entrée de la table de suivi est connue du migrateur en cours d'exécution : le second
    /// migrateur à tourner échoue sur les entrées laissées par le premier.
    fn migration_table_name() -> sea_orm::DynIden {
        sea_orm::sea_query::Alias::new("seaql_migrations_miryad_core").into_iden()
    }
}

/// Rattrapage du schéma vectoriel (`./mod.sdd`, Amendement 2026-12-26, DSD
/// `miryad-core/embedding` `FR-10`) : appelle `ensure_embedding_columns` pour chaque table
/// vectorisée de la crate selon les features actives — `miryad_feeds_entries` sous `feeds`,
/// `miryad_lymaille_memories` sous `lymaille` — et rend `true` quand tout est posé, `false`
/// quand l'extension `vector` est indisponible (non installée et non créable par le rôle
/// courant). Idempotente : un second appel ne refait rien. L'hôte l'appelle après
/// `Migrator::up` — et l'appelle aussi pour ses propres tables.
///
/// Base non PostgreSQL : `false` sans requête — les migrations vectorielles sont des no-op hors
/// PostgreSQL et la recherche exige PostgreSQL ; l'hôte démarre dégradé (`FR-10`).
///
/// # Errors
///
/// [`sea_orm::DbErr`] propagé par les sondes du catalogue et par la pose déléguée à
/// [`crate::embedding::migration::ensure_embedding_columns`] (`../embedding/migration.rs`).
// Amendement 2026-12-26 (`FR-10`, ./mod.sdd) : signature `async` imposée par le contrat ; le lint ne vise que le graphe `embedding` seul, sans table vectorisée à assurer.
#[cfg(feature = "embedding")]
#[allow(clippy::unused_async)]
pub async fn ensure_vector_schema<C: sea_orm::ConnectionTrait>(db: &C) -> Result<bool, sea_orm::DbErr> {
    // Hors PostgreSQL : false sans requête — la recherche exige PostgreSQL, l'hôte démarre
    // dégradé (`FR-10`) ; les migrations vectorielles sont des no-op hors PostgreSQL.
    if db.get_database_backend() != sea_orm::DbBackend::Postgres {
        return Ok(false);
    }
    // Les deux jeux de colonnes sont sondés et posés indépendamment : `false` quand l'un au
    // moins manque (extension indisponible), `true` quand tout est posé. Les gardes de feature
    // rendent `true` la table absente du graphe — un graphe sans table vectorisée n'a rien à
    // assurer.
    #[cfg(feature = "feeds")]
    let entries = crate::embedding::migration::ensure_embedding_columns(
        db,
        "miryad_feeds_entries",
        &["title", "summary", "content"],
    )
    .await?;
    #[cfg(not(feature = "feeds"))]
    let entries = true;
    #[cfg(feature = "lymaille")]
    let memories =
        crate::embedding::migration::ensure_embedding_columns(db, "miryad_lymaille_memories", &["memory"])
            .await?;
    #[cfg(not(feature = "lymaille"))]
    let memories = true;
    Ok(entries && memories)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Database;
    use sea_orm_migration::MigratorTrait as _;
    use sea_orm_migration::prelude::*;

    /// Migrateur indépendant représentant l'app consommatrice — utilise le
    /// `migration_table_name()` par défaut (`seaql_migrations`), comme documenté pour le pattern
    /// "composer deux `MigratorTrait` sur la même connexion".
    struct AppMigrator;

    impl MigratorTrait for AppMigrator {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![Box::new(AppMigration)]
        }
    }

    #[derive(DeriveMigrationName)]
    struct AppMigration;

    #[async_trait::async_trait]
    impl MigrationTrait for AppMigration {
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            manager
                .create_table(
                    Table::create()
                        .table(Alias::new("app_widgets"))
                        .col(
                            ColumnDef::new(Alias::new("id"))
                                .integer()
                                .not_null()
                                .primary_key(),
                        )
                        .to_owned(),
                )
                .await
        }

        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            manager
                .drop_table(Table::drop().table(Alias::new("app_widgets")).to_owned())
                .await
        }
    }

    /// Base `SQLite` en mémoire vide — canal de test de la batterie de `/tooling.sdd`, sans base
    /// externe (pattern du test inline existant, même harnais que les sœurs `m20260923_*` et
    /// `m20260930_*`).
    async fn fresh_db() -> sea_orm::DatabaseConnection {
        sea_orm::Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite connects")
    }

    /// Stems enregistrés dans `migrations()`, en ordre d'enregistrement : les trois internes en
    /// ordre figé, puis sous `workflow` la 004 gated, puis l'index de 2026-09-30 (dernière
    /// position réelle, arbitrage du 2026-09-29 tracé dans ./mod.sdd).
    /// L'ordre d'enregistrement coïncide avec l'ordre lexicographique des versions (règle
    /// `mYYYYMMDD_NNNNNN_nom` de ./mod.sdd), donc aussi avec le tri `@Order::Asc` de
    /// `get_migration_models` (vérifié au source `exec.rs:26`).
    fn registered_stems() -> Vec<&'static str> {
        let mut stems = vec![
            "m20260822_000001_create_api_tokens",
            "m20260822_000002_create_users_groups",
            "m20260822_000003_seed_admin_group",
        ];
        #[cfg(feature = "workflow")]
        stems.push("m20260923_000001_create_workflow_definitions");
        stems.push("m20260930_000001_index_api_tokens_subject");
        #[cfg(feature = "matrix")]
        stems.push("m20261006_000001_create_matrix_store");
        #[cfg(feature = "lymaille")]
        stems.extend([
            "m20261103_000001_create_lymaille_tables",
            "m20261104_000001_lymaille_lot2",
            "m20261113_000001_lymaille_provenance",
            "m20261114_000001_lymaille_session_events",
            "m20261122_000001_lymaille_toolset_provenance",
        ]);
        #[cfg(feature = "dashboards")]
        stems.push("m20261124_000001_create_dashboards");
        #[cfg(feature = "events")]
        stems.push("m20261124_000002_create_events");
        #[cfg(feature = "triggers")]
        stems.extend([
            "m20261124_000003_create_triggers",
            "m20261127_000001_create_trigger_firings",
        ]);
        #[cfg(feature = "notifications")]
        stems.push("m20261128_000001_create_notifications");
        #[cfg(feature = "feeds")]
        stems.push("m20261129_000001_create_feeds");
        #[cfg(all(feature = "feeds", feature = "embedding"))]
        stems.push("m20261130_000001_add_feed_entry_embedding");
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        stems.push("m20261204_000001_add_lymaille_memory_embedding");
        #[cfg(feature = "lymaille")]
        stems.push("m20261205_000001_lymaille_toolset_draft_jsonb");
        #[cfg(feature = "lymaille")]
        stems.push("m20261212_000001_lymaille_legacy_agent_definitions");
        #[cfg(feature = "dashboards")]
        stems.push("m20261212_000002_dashboards_owner_fk");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : toute fin de liste, enchaînée
        // par le `Migrator` central après les entrées ci-dessus (règle `mYYYYMMDD_NNNNNN_nom` de
        // ./mod.sdd, `../lymaille/migration.rs`).
        #[cfg(feature = "lymaille")]
        stems.push("m20261227_000001_lymaille_user_context_types");
        // Amendement 2026-12-28 (tâche 0.11.0 images de `../lymaille/migration.sdd`) : toute fin
        // de liste, après les types de contexte personnels — la table des images des conversations.
        #[cfg(feature = "lymaille")]
        stems.push("m20261228_000001_lymaille_images");
        stems
    }

    /// Versions rendues par `Migrator::get_migration_models` (table de tracking dédiée, tri
    /// `version` ascendant vérifié au source de sea-orm-migration 2.0.2).
    async fn dedicated_versions(db: &sea_orm::DatabaseConnection) -> Vec<String> {
        Migrator::get_migration_models(db)
            .await
            .expect("dedicated tracking table is readable")
            .into_iter()
            .map(|model| model.version)
            .collect()
    }

    /// Lecture SQL brute de la colonne `version` d'une table de tracking (défaut ou dédiée) —
    /// la sonde échoue en `DbErr` quand la table est absente.
    async fn raw_versions(
        db: &sea_orm::DatabaseConnection,
        table: &str,
    ) -> Result<Vec<String>, sea_orm::DbErr> {
        let rows = db
            .query_all_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Sqlite,
                format!("SELECT version FROM {table} ORDER BY version ASC"),
                Vec::<sea_orm::Value>::new(),
            ))
            .await?;
        rows.iter()
            .map(|row| row.try_get::<String>("", "version"))
            .collect()
    }

    /// Scenario : « @migrations enregistre les trois internes en ordre figé puis les évolutions
    /// chronologiques ». Contrat vérifié : la liste compte exactement les enregistrements des
    /// specs filles — quatre, cinq sous `workflow` — dans l'ordre figé des trois internes suivi
    /// des évolutions chronologiques (la 004 gated sous `workflow`, l'index de 2026-09-30 en
    /// dernière position), chaque entrée au statut `Pending` avant tout contact base.
    #[tokio::test]
    async fn get_migration_files_registers_the_registered_migrations_in_frozen_order() {
        let files = Migrator::get_migration_files();
        let names: Vec<&str> = files.iter().map(sea_orm_migration::Migration::name).collect();
        assert_eq!(
            names,
            registered_stems(),
            "les trois internes en ordre figé, puis les enregistrements chronologiques"
        );
        assert!(
            files
                .iter()
                .all(|file| file.status() == sea_orm_migration::MigrationStatus::Pending),
            "chaque entry porte le statut Pending avant tout contact base"
        );
    }

    /// Scenario : « le tracking dédié porte toutes les entrées sous
    /// `seaql_migrations_miryad_core` ». Contrat vérifié : `install` auto-crée la table dédiée au
    /// premier `up`, et `get_migration_models` rend exactement les enregistrements — quatre
    /// versions, cinq sous `workflow` — dans l'ordre du tri `version` ascendant.
    #[tokio::test]
    async fn the_dedicated_tracking_table_carries_the_registered_versions() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up returns Ok(()) over an empty in-memory base");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("seaql_migrations_miryad_core")
                .await
                .expect("has_table probe succeeds"),
            "la table de tracking dédiée est auto-créée par install au premier up"
        );
        assert_eq!(
            dedicated_versions(&db).await,
            registered_stems(),
            "le tracking dédié porte exactement les enregistrements, version triée ascendante"
        );
    }

    /// Scenario : « le défaut `seaql_migrations` n'est jamais créé par le Migrator miryad-core ».
    #[tokio::test]
    async fn the_default_seaql_migrations_is_never_created_by_the_miryad_core_migrator() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up returns Ok(()) over an empty in-memory base");
        let manager = SchemaManager::new(&db);
        assert!(
            !manager
                .has_table("seaql_migrations")
                .await
                .expect("has_table probe succeeds"),
            "la sonde répond false : le Migrator n'écrit que dans sa table dédiée"
        );
        assert!(
            raw_versions(&db, "seaql_migrations").await.is_err(),
            "la lecture SQL brute de `seaql_migrations` échoue en DbErr, table absente"
        );
    }

    /// Scenario : « steps Some(1) n'applique que la tête de l'ordre ».
    #[tokio::test]
    async fn steps_some_one_applies_only_the_head_of_the_registration_order() {
        let db = fresh_db().await;
        Migrator::up(&db, Some(1))
            .await
            .expect("up Some(1) applies the head and returns Ok(())");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("miryad_api_tokens")
                .await
                .expect("has_table probe succeeds"),
            "la tête de l'ordre (001) est appliquée"
        );
        assert!(
            !manager
                .has_table("miryad_users")
                .await
                .expect("has_table probe succeeds"),
            "la suite de l'ordre (002) n'est pas touchée"
        );
        assert_eq!(
            dedicated_versions(&db).await,
            vec!["m20260822_000001_create_api_tokens"],
            "le tracking rend la seule ligne de la tête"
        );
    }

    /// Scenario : « steps Some(0) installe le tracking sans rien appliquer ».
    #[tokio::test]
    async fn steps_some_zero_installs_the_tracking_table_without_applying_anything() {
        let db = fresh_db().await;
        Migrator::up(&db, Some(0))
            .await
            .expect("up Some(0) returns Ok(()) with an empty application");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("seaql_migrations_miryad_core")
                .await
                .expect("has_table probe succeeds"),
            "Some(0) installe quand même la table de tracking"
        );
        assert!(
            dedicated_versions(&db).await.is_empty(),
            "zéro ligne rendue par get_migration_models"
        );
        for table in [
            "miryad_api_tokens",
            "miryad_users",
            "miryad_groups",
            "miryad_group_memberships",
        ] {
            assert!(
                !manager.has_table(table).await.expect("has_table probe succeeds"),
                "aucune table `miryad_*` des filles n'existe : {table}"
            );
        }
    }

    /// Scenario : « un second up applique rien quand tout est appliqué ». Contrat vérifié : le
    /// second `up` retourne `Ok(())`, `get_pending_migrations` rend une liste vide, le snapshot
    /// avant/après du tracking est inchangé et celui-ci compte exactement les enregistrements —
    /// quatre lignes, cinq sous `workflow`.
    #[tokio::test]
    async fn a_second_up_applies_nothing_when_everything_is_already_applied() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("first up applies everything");
        let before = dedicated_versions(&db).await;
        Migrator::up(&db, None)
            .await
            .expect("second up returns Ok(()) without applying anything");
        assert!(
            Migrator::get_pending_migrations(&db)
                .await
                .expect("pending list is readable")
                .is_empty(),
            "get_pending_migrations rend une liste vide"
        );
        assert_eq!(
            dedicated_versions(&db).await,
            before,
            "le second up laisse le tracking inchangé — aucun rejeu, aucune ligne ajoutée"
        );
        assert_eq!(
            before,
            registered_stems(),
            "le tracking d'une base appliquée porte exactement les enregistrements"
        );
    }

    /// Scenario : « down d'un pas défait la dernière appliquée, l'index `api_tokens` ». Contrat
    /// vérifié : `exec_down_with` itère les appliquées en ordre inverse de `migrations()`
    /// (vérifié au source sea-orm-migration 2.0.2, `exec.rs:305`), donc `down(Some(1))` défait
    /// `m20260930_000001_index_api_tokens_subject` — et lui seule — sans toucher au seed 003,
    /// `miryad_groups` intacte.
    #[tokio::test]
    async fn down_one_step_undoes_the_last_applied_entry() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies every registered migration");
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) returns Ok(())");
        let applied: Vec<String> = Migrator::get_applied_migrations(&db)
            .await
            .expect("applied list is readable")
            .iter()
            .map(sea_orm_migration::Migration::name)
            .map(str::to_string)
            .collect();
        let pending: Vec<String> = Migrator::get_pending_migrations(&db)
            .await
            .expect("pending list is readable")
            .iter()
            .map(sea_orm_migration::Migration::name)
            .map(str::to_string)
            .collect();
        let mut expected_applied = registered_stems();
        let last_registered = expected_applied
            .pop()
            .expect("the registration list is never empty");
        // Sous `matrix`, la dernière entrée enregistrée est la migration du store (amendement
        // 2026-10-06, en fin de liste) ; sous `lymaille`, c'est la cinquième migration du module
        // — la provenance des toolsets (amendements 2026-11-02, 2026-11-03, du 2026-11-13 issue
        // #73, du 2026-11-14 issue #81 lot 3 et du 2026-11-22 migration lymaille 0.4.0), ajoutée
        // après toutes les autres en fin de liste ; sous `dashboards`, c'est la migration du
        // module (amendement 2026-11-24, ajoutée après `lymaille`) ; sous `events`, c'est la
        // migration du module events, ajoutée en fin de liste après `dashboards` (amendement
        // 2026-11-24) ; sous `triggers`, c'est la seconde migration du module triggers — la
        // table des tirs — ajoutée après la sienne en fin de liste (amendements 2026-11-24 et
        // 2026-11-26) ; sous `notifications`, c'est la migration du module notifications, ajoutée
        // en fin de liste après `events` et, le cas échéant, `triggers` (amendement 2026-11-27) ;
        // sous `feeds`, c'est la migration du module feeds, ajoutée en **toute fin de liste**
        // après `events`, `triggers` et, le cas échéant, `notifications` (amendement 2026-11-27,
        // case F3 du lot 2) ; sous `feeds` **et** `embedding`, c'est la migration de vectorisation
        // des entrées de flux, ajoutée après la sienne en toute fin de liste (amendement
        // 2026-11-29, case V3 du lot 3). Amendement 2026-12-12 (issues #119, #121) : sous
        // `dashboards`, c'est la migration de la clé propriétaire, en toute fin après l'entrée
        // lymaille ; sous `lymaille` seule, c'est la relecture des définitions d'agents 0.3.
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, c'est la
        // migration des types de contexte personnels, enchaînée en toute fin après l'entrée
        // lymaille et, le cas échéant, celle de la clé propriétaire. Amendement 2026-12-28
        // (tâche 0.11.0 images) : sous `lymaille`, c'est la migration des images, enchaînée en
        // toute fin après les types de contexte personnels. C'est elle que `down(Some(1))` défait.
        let expected_last = if cfg!(feature = "lymaille") {
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            "m20261212_000002_dashboards_owner_fk"
        } else if cfg!(all(feature = "feeds", feature = "embedding")) {
            "m20261130_000001_add_feed_entry_embedding"
        } else if cfg!(feature = "feeds") {
            "m20261129_000001_create_feeds"
        } else if cfg!(feature = "notifications") {
            "m20261128_000001_create_notifications"
        } else if cfg!(feature = "triggers") {
            "m20261127_000001_create_trigger_firings"
        } else if cfg!(feature = "events") {
            "m20261124_000002_create_events"
        } else if cfg!(feature = "matrix") {
            "m20261006_000001_create_matrix_store"
        } else {
            "m20260930_000001_index_api_tokens_subject"
        };
        assert_eq!(
            last_registered, expected_last,
            "la dernière appliquée en ordre d'enregistrement n'est pas la seed 003"
        );
        assert_eq!(
            applied, expected_applied,
            "get_applied_migrations rend tout sauf la dernière, en ordre @migrations"
        );
        assert_eq!(
            pending,
            vec![last_registered.to_string()],
            "get_pending_migrations rend la seule entrée défaite"
        );
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("miryad_groups")
                .await
                .expect("has_table probe succeeds"),
            "le rollback de 002 n'a pas été touché"
        );
    }

    /// Scenario : « la consommatrice installée en tête ne contamine pas le tracking miryad-core ».
    #[tokio::test]
    async fn an_app_migrator_installed_first_does_not_contaminate_the_miryad_core_tracking() {
        let db = fresh_db().await;
        AppMigrator::up(&db, None)
            .await
            .expect("the app migrator installs first under the default seaql_migrations");
        Migrator::up(&db, None)
            .await
            .expect("Ok(()) without DbErr::Custom of missing version — no contamination");
        let manager = SchemaManager::new(&db);
        for table in [
            "miryad_api_tokens",
            "miryad_users",
            "miryad_groups",
            "miryad_group_memberships",
        ] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les tables de schéma `miryad_*` des trois filles sont posées : {table}"
            );
        }
        assert_eq!(
            dedicated_versions(&db).await,
            registered_stems(),
            "les entrées miryad ne sont couchées que dans `seaql_migrations_miryad_core`"
        );
        assert_eq!(
            raw_versions(&db, "seaql_migrations")
                .await
                .expect("the default table exists, created by the app migrator"),
            vec!["mod".to_string()],
            "`seaql_migrations` ne contient que l'entrée du migrateur applicatif"
        );
    }

    /// Scenario : « la quatrième migration n'existe que sous la feature workflow » (amendement
    /// 2026-09-23 — dixième `Scenario` de ./mod.sdd). Contrat vérifié sur les deux graphes : le
    /// tracking porte exactement les enregistrements du graphe de features courant — quatre
    /// entrées sans `workflow`, cinq avec — et `miryad_workflow_definitions` n'existe que sous
    /// `workflow`, son entrée étant la quatrième, après les trois internes et avant l'index.
    #[tokio::test]
    async fn the_workflow_definitions_entry_exists_only_under_the_workflow_feature() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the registrations on a fresh base");
        let manager = SchemaManager::new(&db);
        let has_workflow_table = manager
            .has_table("miryad_workflow_definitions")
            .await
            .expect("has_table probe succeeds");
        let tracked = dedicated_versions(&db).await;
        assert_eq!(
            tracked,
            registered_stems(),
            "le tracking porte exactement les enregistrements du graphe de features courant"
        );
        #[cfg(not(feature = "workflow"))]
        assert!(
            !has_workflow_table,
            "sans `workflow`, la table `miryad_workflow_definitions` n'existe pas"
        );
        #[cfg(feature = "workflow")]
        {
            assert!(
                has_workflow_table,
                "avec `workflow`, la table `miryad_workflow_definitions` existe"
            );
            assert_eq!(
                tracked.get(3).map(String::as_str),
                Some("m20260923_000001_create_workflow_definitions"),
                "l'entrée workflow est la quatrième, après les trois internes"
            );
        }
    }

    /// Scenario (amendement 2026-10-06) : « sous matrix, le Migrator applique aussi les tables du
    /// store ». Les tables `miryad_matrix_*` existent après les historiques, et `down` les retire
    /// avant elles, sans toucher aux tables historiques. Sous `lymaille` (amendement 2026-11-02,
    /// en fin de liste après `matrix`), la migration du module est dernière et défaite en premier
    /// : le store devient l'avant-dernière, retirée au deuxième pas.
    #[cfg(feature = "matrix")]
    #[tokio::test]
    async fn matrix_store_tables_are_applied_last_and_removed_first() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the matrix store");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("miryad_matrix_kv")
                .await
                .expect("has_table probe succeeds"),
            "les tables miryad_matrix_* existent après up"
        );
        let expected_last: &str = if cfg!(feature = "lymaille") {
            // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) puis amendement du
            // 2026-12-28 (tâche 0.11.0 images) : la migration des images ferme la liste sous
            // `lymaille`, en toute fin après les types de contexte personnels.
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            // Amendement 2026-12-12 (issue #121) : la migration de la clé propriétaire ferme la
            // liste, en toute fin après l'entrée lymaille — avec ou sans `lymaille`.
            "m20261212_000002_dashboards_owner_fk"
        } else if cfg!(all(feature = "feeds", feature = "embedding")) {
            // Sous `feeds` **et** `embedding`, la migration de vectorisation des entrées de flux
            // est ajoutée en toute fin de liste après celle des flux (amendement 2026-11-29, case
            // V3 du lot 3) : elle ferme le tracking.
            "m20261130_000001_add_feed_entry_embedding"
        } else if cfg!(feature = "feeds") {
            // La migration du module feeds est ajoutée en toute fin de liste après `events`,
            // `triggers` et, le cas échéant, `notifications` (amendement 2026-11-27, case F3 du
            // lot 2) : elle ferme le tracking.
            "m20261129_000001_create_feeds"
        } else if cfg!(feature = "notifications") {
            // La migration du module notifications est ajoutée en fin de liste après `events`
            // et, le cas échéant, `triggers` (amendement 2026-11-27) : elle ferme le tracking.
            "m20261128_000001_create_notifications"
        } else if cfg!(feature = "triggers") {
            // La seconde migration du module triggers (la table des tirs) est ajoutée après
            // toutes les autres en fin de liste (amendement 2026-11-26, après la sienne du
            // 2026-11-24) : elle ferme le tracking.
            "m20261127_000001_create_trigger_firings"
        } else if cfg!(feature = "events") {
            // Celle du module events ferme la liste sous `events` sans `triggers` (amendement
            // 2026-11-24, après `dashboards`).
            "m20261124_000002_create_events"
        } else {
            "m20261006_000001_create_matrix_store"
        };
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some(expected_last),
            "la dernière entrée du tracking est la dernière ajoutée en fin de liste"
        );
        #[cfg(all(
            not(feature = "lymaille"),
            not(feature = "dashboards"),
            not(feature = "events")
        ))]
        {
            Migrator::down(&db, Some(1))
                .await
                .expect("down défait le store avant les tables historiques");
            assert!(
                !manager
                    .has_table("miryad_matrix_kv")
                    .await
                    .expect("has_table probe succeeds"),
                "down retire les tables miryad_matrix_* avant les historiques"
            );
            assert!(
                manager
                    .has_table("miryad_api_tokens")
                    .await
                    .expect("has_table probe succeeds"),
                "les tables historiques ne sont pas touchées"
            );
        }
        #[cfg(feature = "lymaille")]
        {
            // Écart consigné (amendement lymaille lot 2, 2026-11-03, remonté) : sous `lymaille`,
            // la remontée vers le store matrix traverse les deux migrations du module, dont la
            // première (lot 1) dropperait strictement ses tables internes `context_types` et
            // `contexts`, supprimées par le `up` de la seconde — que son propre `down` ne doit pas
            // recréer (clause de `../lymaille/migration.sdd`). La chaîne `down` s'arrête en `DbErr`
            // « no such table » (verrou : `first_down_drops_every_lot1_table` de ce fichier-là) et
            // la défaite du store matrix n'est plus exerçable sous le graphe `matrix,lymaille` :
            // seule l'ordre d'enregistrement est sondé ici.
            assert!(
                manager
                    .has_table("miryad_matrix_kv")
                    .await
                    .expect("has_table probe succeeds"),
                "sous `lymaille`, les tables du store matrix restent posées (chaîne down bloquée)"
            );
        }
    }

    /// Scenario (amendement 2026-11-27, case N3 du lot 2) : « les notifications s'ajoutent en
    /// fin de liste et se défont en tête ». `m20261128_000001_create_notifications` est la
    /// dernière entrée du tracking — après `events` et, le cas échéant, `triggers` (la feature
    /// les implique via `events`) — ; ses deux tables existent après `up` et disparaissent après
    /// un `down` d'un seul cran, les tables d'`events` restant en place.
    /// Sous `feeds` (amendement 2026-11-27, case F3 du lot 2, en toute fin de liste après la
    /// sienne) : la vérrou « dernière entrée » est retiré — c'est la migration des flux qui ferme
    /// alors le tracking, vérroué par le test neuf ci-dessous — et un cran préalable défait feeds
    /// pour que le cran du contrat reste celui des notifications, sur le patron des `down` gatés
    /// du test dashboards (précédent `cfg(not(feature = "events"))`). Sous `feeds` **et**
    /// `embedding` (amendement 2026-11-29, case V3 du lot 3) : un cran de vectorisation précède
    /// celui des flux, même patron.
    #[cfg(feature = "notifications")]
    #[tokio::test]
    async fn notifications_tables_are_applied_last_and_removed_first() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the notifications module");
        let manager = SchemaManager::new(&db);
        for table in ["miryad_notifications", "miryad_notification_mutes"] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les deux tables du module notifications existent après up : {table}"
            );
        }
        for table in ["miryad_events", "miryad_event_deliveries"] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les tables d'`events` (impliquées par `notifications`) sont posées : {table}"
            );
        }
        #[cfg(all(
            not(feature = "feeds"),
            not(feature = "lymaille"),
            not(feature = "dashboards")
        ))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261128_000001_create_notifications"),
            "la migration des notifications est la dernière entrée du tracking"
        );
        // Amendement 2026-12-12 (issues #119, #121) puis 2026-12-27 (DSD
        // `miryad-core/lymaille#DEC-39`), puis amendement du 2026-12-28 (tâche 0.11.0 images) :
        // sous `lymaille`, c'est la migration des images qui ferme la liste, après les types de
        // contexte personnels et, le cas échéant, la clé propriétaire.
        #[cfg(all(
            feature = "notifications",
            feature = "lymaille",
            not(feature = "feeds"),
            feature = "dashboards"
        ))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261228_000001_lymaille_images"),
            "sous notifications, lymaille et dashboards sans feeds, les images ferment le tracking"
        );
        #[cfg(all(
            feature = "notifications",
            feature = "lymaille",
            not(feature = "feeds"),
            not(feature = "dashboards")
        ))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261228_000001_lymaille_images"),
            "sous notifications et lymaille sans feeds ni dashboards, les images ferment le tracking"
        );
        // Les migrations qui ferment la liste au-dessus des notifications (images, types de
        // contexte personnels, clé propriétaire, relecture des agents 0.3, brouillons jsonb,
        // vectorisations, flux — selon les features) se défont en tête, une par une : fonction
        // d'aide séparée pour la limite `too_many_lines` du harnais, même raison que la
        // séparation de `undo_module_tails` plus bas.
        undo_migrations_above_notifications(&db).await;
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des notifications en tête");
        assert!(
            !dedicated_versions(&db)
                .await
                .iter()
                .any(|version| version == "m20261128_000001_create_notifications"),
            "le pas retire l'entrée du module notifications du tracking"
        );
        for table in ["miryad_notifications", "miryad_notification_mutes"] {
            assert!(
                !manager.has_table(table).await.expect("has_table probe succeeds"),
                "down retire {table} avant les tables d'`events`"
            );
        }
        for table in ["miryad_events", "miryad_event_deliveries"] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les tables d'`events` restent en place après le pas : {table}"
            );
        }
    }

    /// Défait une par une, en tête du tracking, les migrations des modules ajoutés en fin de
    /// liste au-dessus des notifications, selon les features actives — images sous `lymaille`
    /// (amendement du 2026-12-28, tâche 0.11.0), types de contexte personnels (amendement
    /// 2026-12-27, DSD `miryad-core/lymaille#DEC-39`), clé propriétaire sous `dashboards`
    /// (issue #121), relecture des définitions d'agents 0.3 et brouillons jsonb sous `lymaille`
    /// (amendement 2026-12-12, issue #119 ; amendement 2026-12-04, lot 7 case Q1), vectorisation
    /// des Memory sous `lymaille` **et** `embedding` (amendement 2026-12-03, lot 7 case S2),
    /// vectorisation des entrées de flux sous `feeds` **et** `embedding` (amendement 2026-11-29,
    /// case V3 du lot 3) puis le module feeds lui-même (amendement 2026-11-27, case F3 du lot 2)
    /// — pour que le cran suivant du test reste bien celui des notifications. Les crans no-op
    /// hors PostgreSQL laissent leurs tables en place. Fonction d'aide du test N3 ci-dessus,
    /// séparée pour la limite `too_many_lines` du harnais, même raison que `undo_module_tails`
    /// plus bas.
    #[cfg(feature = "notifications")]
    async fn undo_migrations_above_notifications(db: &sea_orm::DatabaseConnection) {
        // Amendement 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, la migration des images
        // se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait la migration des images (amendement 2026-12-28)");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, la
        // migration des types de contexte personnels se défait en tête — no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(db, Some(1)).await.expect(
            "down Some(1) défait la migration des types de contexte personnels (amendement 2026-12-27)",
        );
        // Amendement 2026-12-12 (issue #121) : sous `dashboards`, la migration de la clé
        // propriétaire ferme la liste (avec ou sans `lymaille`) : elle se défait en tête, no-op
        // hors PostgreSQL.
        #[cfg(feature = "dashboards")]
        Migrator::down(db, Some(1)).await.expect(
            "down Some(1) défait d'abord la migration de la clé propriétaire (amendement 2026-12-12)",
        );
        // Amendement 2026-12-12 (issue #119) : sous `lymaille`, la relecture des définitions
        // d'agents 0.3 se défait en tête — après la clé propriétaire sous `dashboards`, avant les
        // brouillons sinon ; no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait la relecture des définitions d'agents (amendement 2026-12-12)");
        // Sous `lymaille`, la migration des brouillons jsonb ferme la liste (amendement 2026-12-04,
        // lot 7 case Q1) : elle se défait en tête, no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait la migration des brouillons jsonb, sous lymaille");
        // Sous `lymaille` et `embedding`, la vectorisation des Memory ferme la liste : elle se
        // défait en tête (amendement 2026-12-03, lot 7 case S2).
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la vectorisation des Memory, en tête sous lymaille");
        #[cfg(all(feature = "feeds", feature = "embedding"))]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la migration de vectorisation des entrées de flux (amendement 2026-11-29, case V3 du lot 3, en toute fin de liste après celle des flux)");
        #[cfg(feature = "feeds")]
        Migrator::down(db, Some(1))
            .await
            .expect("down Some(1) défait puis la migration du module feeds (amendement 2026-11-27, case F3 du lot 2, en toute fin de liste après la sienne)");
    }

    /// Amendement 2026-12-12 (issue #121) : sous `notifications` + `dashboards` sans `lymaille`
    /// ni `feeds`, la migration de la clé propriétaire ferme la liste après les notifications —
    /// la relecture des définitions d'agents 0.3 n'existe que sous `lymaille`. Verrou « dernière
    /// entrée » du test N3 ci-dessus, isolé à côté de lui pour le laisser sous la limite
    /// `too_many_lines` du harnais.
    #[cfg(all(
        feature = "notifications",
        feature = "dashboards",
        not(feature = "lymaille"),
        not(feature = "feeds")
    ))]
    #[tokio::test]
    async fn notifications_owner_fk_closes_the_list_without_lymaille_or_feeds() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the modules");
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261212_000002_dashboards_owner_fk"),
            "sous notifications et dashboards sans lymaille ni feeds, la clé propriétaire ferme le tracking"
        );
    }

    /// Le dernier nom de @migrations / la dernière entrée du tracking sous `feeds` : la
    /// migration des flux, ou celle qui la ferme en toute fin selon les features — images sous
    /// `lymaille` (amendement du 2026-12-28, tâche 0.11.0), clé propriétaire sous `dashboards`
    /// (issue #121), sinon les flux. Sonde compacte (limite `too_many_lines` du harnais, même
    /// raison que les sondes `has_table`/`has_column` des tests voisins). Gaté comme ses usages :
    /// sous `embedding`, les deux verrous « dernière entrée » du test sont retirés.
    #[cfg(all(feature = "feeds", not(feature = "embedding")))]
    fn expected_last_under_feeds() -> &'static str {
        if cfg!(feature = "lymaille") {
            // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, c'est la
            // migration des images qui ferme la liste, après les types de contexte personnels
            // (amendement 2026-12-27, DSD `miryad-core/lymaille#DEC-39`).
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            "m20261212_000002_dashboards_owner_fk"
        } else {
            "m20261129_000001_create_feeds"
        }
    }

    /// Scenario (amendement 2026-11-27, case F3 du lot 2) : « la migration des flux ferme la
    /// liste ». Sur les graphes `feeds` seul et `--all-features` : les noms de @migrations sont
    /// lus — `m20261129_000001_create_feeds` est le dernier nom, après `events`, `triggers` et,
    /// le cas échéant, `notifications` — et la chaîne complète montée sur SQLite en fait la
    /// dernière entrée du tracking. Les quatre tables `miryad_feeds*` existent après `up` et
    /// disparaissent après un `down` d'un seul cran, qui la défait en tête sans toucher aux
    /// tables chaînées avant elle (les tables d'`events`, impliquées par `triggers`, et celles de
    /// `notifications` le cas échéant). Patron du test N3 ci-dessus.
    /// Sous `embedding` en plus de `feeds` (amendement 2026-11-29, case V3 du lot 3, en toute fin
    /// de liste après la sienne) : les verrous « dernière entrée » sont retirés — c'est la
    /// migration de vectorisation qui ferme alors le tracking, verrouillée par les tests neufs ci-
    /// dessous — et un cran préalable défait la vectorisation pour que le cran du contrat reste
    /// celui des flux, sur le patron des `down` gatés de feeds au test des notifications.
    #[cfg(feature = "feeds")]
    #[tokio::test]
    async fn feeds_tables_are_applied_last_and_removed_first() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the feeds module");
        let manager = SchemaManager::new(&db);
        for table in [
            "miryad_feeds",
            "miryad_feeds_subscriptions",
            "miryad_feeds_entries",
            "miryad_feeds_entry_states",
        ] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les quatre tables du module feeds existent après up : {table}"
            );
        }
        #[cfg(not(feature = "embedding"))]
        let files = Migrator::get_migration_files();
        #[cfg(not(feature = "embedding"))]
        assert_eq!(
            files.last().map(sea_orm_migration::Migration::name),
            Some(expected_last_under_feeds()),
            "le dernier nom de @migrations est celui des flux, ou celui des images / des types de contexte personnels / de la clé propriétaire"
        );
        #[cfg(not(feature = "embedding"))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some(expected_last_under_feeds()),
            "la dernière entrée du tracking est la migration des flux, ou celle des images / des types de contexte personnels / de la clé propriétaire"
        );
        // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, la migration des
        // images se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des images (amendement 2026-12-28)");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, la
        // migration des types de contexte personnels se défait en tête — no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait la migration des types de contexte personnels (amendement 2026-12-27)",
        );
        // Amendement 2026-12-12 (issue #121) : sous `dashboards`, la migration de la clé
        // propriétaire ferme la liste (avec ou sans `lymaille`) : elle se défait en tête, no-op
        // hors PostgreSQL.
        #[cfg(feature = "dashboards")]
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait d'abord la migration de la clé propriétaire (amendement 2026-12-12)",
        );
        // Amendement 2026-12-12 (issue #119) : sous `lymaille`, la relecture des définitions
        // d'agents 0.3 se défait en tête — après la clé propriétaire sous `dashboards`, avant les
        // brouillons sinon ; no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la relecture des définitions d'agents (amendement 2026-12-12)");
        // Sous `lymaille`, la migration des brouillons jsonb ferme la liste (amendement 2026-12-04,
        // lot 7 case Q1) : elle se défait en tête, no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des brouillons jsonb, sous lymaille");
        // Sous `lymaille` et `embedding`, la vectorisation des Memory ferme la liste : elle se
        // défait en tête (amendement 2026-12-03, lot 7 case S2).
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la vectorisation des Memory, en tête sous lymaille");
        #[cfg(feature = "embedding")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la migration de vectorisation des entrées de flux (amendement 2026-11-29, case V3 du lot 3, en toute fin de liste après la sienne)");
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des flux en tête");
        assert!(
            !dedicated_versions(&db)
                .await
                .iter()
                .any(|version| version == "m20261129_000001_create_feeds"),
            "le pas retire l'entrée du module feeds du tracking"
        );
        for table in [
            "miryad_feeds",
            "miryad_feeds_subscriptions",
            "miryad_feeds_entries",
            "miryad_feeds_entry_states",
        ] {
            assert!(
                !manager.has_table(table).await.expect("has_table probe succeeds"),
                "down retire {table} avant les tables chaînées avant elle"
            );
        }
        for table in ["miryad_events", "miryad_event_deliveries"] {
            assert!(
                manager.has_table(table).await.expect("has_table probe succeeds"),
                "les tables d'`events` (impliquées par `triggers`, impliqué par `feeds`) restent \
                 en place : {table}"
            );
        }
        #[cfg(feature = "notifications")]
        assert!(
            manager
                .has_table("miryad_notifications")
                .await
                .expect("has_table probe succeeds"),
            "les tables de `notifications` restent en place : feeds se défait avant elles"
        );
    }

    /// Scenario (amendement 2026-11-29, case V3 du lot 3, volet énumération sous les deux
    /// features) : la vectorisation des entrées de flux ferme la liste.
    /// `m20261130_000001_add_feed_entry_embedding` est le dernier nom de @migrations, positionnée
    /// juste après la migration des flux `m20261129_000001_create_feeds`, jamais avant une entrée
    /// existante.
    #[cfg(all(feature = "feeds", feature = "embedding"))]
    #[test]
    fn feed_entry_embedding_closes_the_registration_under_both_features() {
        let files = Migrator::get_migration_files();
        let names: Vec<&str> = files.iter().map(sea_orm_migration::Migration::name).collect();
        // Amendement 2026-12-12 (issues #119, #121), puis 2026-12-27 (DSD
        // `miryad-core/lymaille#DEC-39`), puis amendement du 2026-12-28 (tâche 0.11.0 images) :
        // sous `lymaille`, les images ferment la liste, en toute fin après les types de contexte
        // personnels (amendement 2026-12-03, lot 7 case S2 : la vectorisation des Memory ferme la
        // liste avant les deux) ; sous `dashboards` seul, la clé propriétaire la ferme.
        let attendu = if cfg!(feature = "lymaille") {
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            "m20261212_000002_dashboards_owner_fk"
        } else {
            "m20261130_000001_add_feed_entry_embedding"
        };
        assert_eq!(
            names.last().copied(),
            Some(attendu),
            "la migration de vectorisation est le dernier nom de @migrations"
        );
        assert!(
            names.windows(2).any(|pair| pair
                == [
                    "m20261129_000001_create_feeds",
                    "m20261130_000001_add_feed_entry_embedding",
                ]),
            "l'entrée est placée après celle des flux, en toute fin de liste"
        );
    }

    /// Scenario (amendement 2026-11-29, case V3 du lot 3, volet « une seule des deux features »)
    /// : sur tout graphe où l'une des deux features manque — `feeds` seul, `embedding` seul ou
    /// toute combinaison sans les deux — aucune énumération ne porte l'entrée de vectorisation.
    #[cfg(not(all(feature = "feeds", feature = "embedding")))]
    #[test]
    fn feed_entry_embedding_is_absent_under_a_single_feature() {
        let files = Migrator::get_migration_files();
        let names: Vec<&str> = files.iter().map(sea_orm_migration::Migration::name).collect();
        assert!(
            !names.contains(&"m20261130_000001_add_feed_entry_embedding"),
            "l'une des deux features `feeds` et `embedding` seule n'ajoute rien : {names:?}"
        );
    }

    /// Scenario (amendement 2026-11-29, case V3 du lot 3, volet chaîne SQLite sous
    /// `--all-features`) : `up` complet puis remontée. La chaîne complète s'applique sur SQLite,
    /// la vectorisation comprise — no-op sur base non PostgreSQL (`../feeds/vector_migration.sdd`
    /// `Must`) : aucune colonne `embedding` n'apparaît sur `miryad_feeds_entries`. La remontée
    /// défait l'entrée en tête : sa ligne de tracking part au premier cran, le schéma des flux
    /// reste en place.
    #[cfg(all(feature = "feeds", feature = "embedding"))]
    #[tokio::test]
    async fn feed_entry_embedding_chain_applies_and_rolls_back_on_sqlite() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("la chaîne complète s'applique sur SQLite, vectorisation comprise");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("miryad_feeds_entries")
                .await
                .expect("has_table probe succeeds"),
            "la chaîne des flux a été appliquée jusqu'à ses tables"
        );
        assert!(
            !manager
                .has_column("miryad_feeds_entries", "embedding")
                .await
                .expect("has_column probe succeeds"),
            "up est un no-op sur SQLite : aucune colonne d'embedding n'est posée"
        );
        let ferme = if cfg!(feature = "lymaille") {
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            "m20261212_000002_dashboards_owner_fk"
        } else {
            "m20261130_000001_add_feed_entry_embedding"
        };
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some(ferme),
            "l'entrée qui ferme la liste est celle attendue (vectorisation, images, types de \
             contexte personnels ou clé propriétaire)"
        );
        // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, la migration des
        // images se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des images (amendement 2026-12-28)");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, la
        // migration des types de contexte personnels se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait la migration des types de contexte personnels (amendement 2026-12-27)",
        );
        #[cfg(feature = "dashboards")]
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait d'abord la migration de la clé propriétaire (amendement 2026-12-12)",
        );
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la relecture des définitions d'agents (amendement 2026-12-12)");
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des brouillons jsonb, sous lymaille");
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait ensuite la vectorisation des Memory, sous lymaille");
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration de vectorisation en tête");
        assert!(
            !dedicated_versions(&db)
                .await
                .iter()
                .any(|version| version == "m20261130_000001_add_feed_entry_embedding"),
            "le cran retire l'entrée de vectorisation du tracking"
        );
        assert!(
            manager
                .has_table("miryad_feeds_entries")
                .await
                .expect("has_table probe succeeds"),
            "le down no-op sur SQLite ne touche aucun schéma : la table des flux reste en place"
        );
    }

    /// La dernière entrée du tracking sous les modules ajoutés en fin de liste après `lymaille` :
    /// la dernière ajoutée — types de contexte personnels (amendement 2026-12-27, DSD
    /// `miryad-core/lymaille#DEC-39`), clé propriétaire (issue #121), vectorisation des entrées de
    /// flux sous `feeds` **et** `embedding` (case V3 du lot 3), flux (case F3 du lot 2),
    /// notifications, tirs, journal d'événements ou tableaux. Sonde compacte (limite
    /// `too_many_lines` du harnais, même raison que la séparation de `undo_module_tails` ci-dessous).
    #[cfg(all(
        feature = "lymaille",
        any(feature = "dashboards", feature = "events", feature = "triggers")
    ))]
    fn expected_module_tail_last() -> &'static str {
        if cfg!(feature = "lymaille") {
            // Amendement du 2026-12-28 (tâche 0.11.0 images) : les images ferment le tracking,
            // ajoutées en toute fin de liste après les types de contexte personnels (amendement
            // 2026-12-27, DSD `miryad-core/lymaille#DEC-39`) et, le cas échéant, la clé
            // propriétaire.
            "m20261228_000001_lymaille_images"
        } else if cfg!(feature = "dashboards") {
            // Amendement 2026-12-12 (issue #121) : la migration de la clé propriétaire ferme le
            // tracking, ajoutée en toute fin de liste après l'entrée lymaille.
            "m20261212_000002_dashboards_owner_fk"
        } else if cfg!(all(feature = "feeds", feature = "embedding")) {
            // Sous `feeds` **et** `embedding`, la migration de vectorisation des entrées de flux
            // ferme le tracking, ajoutée en toute fin de liste après celle des flux (amendement
            // 2026-11-29, case V3 du lot 3).
            "m20261130_000001_add_feed_entry_embedding"
        } else if cfg!(feature = "feeds") {
            // Sous `feeds`, la migration du module ferme le tracking, ajoutée en toute fin de
            // liste après `events`, `triggers` et, le cas échéant, `notifications` (amendement
            // 2026-11-27, case F3 du lot 2).
            "m20261129_000001_create_feeds"
        } else if cfg!(feature = "notifications") {
            // Sous `notifications`, la migration du module ferme le tracking, ajoutée en fin de
            // liste après `events` et, le cas échéant, `triggers` (amendement 2026-11-27).
            "m20261128_000001_create_notifications"
        } else if cfg!(feature = "triggers") {
            // Sous `triggers`, la seconde migration du module (la table des tirs, amendement
            // 2026-11-26) ferme le tracking, ajoutée après la sienne du 2026-11-24.
            "m20261127_000001_create_trigger_firings"
        } else if cfg!(feature = "events") {
            "m20261124_000002_create_events"
        } else {
            "m20261124_000001_create_dashboards"
        }
    }

    /// Remonte les migrations des modules ajoutés en fin de liste après `lymaille`
    /// (`dashboards`, `events`, `triggers` — amendements 2026-11-24, dans cet ordre d'ajout —
    /// puis `notifications` — amendement 2026-11-27 — puis `feeds` — amendement 2026-11-27, case
    /// F3 du lot 2, en toute fin de liste — puis la vectorisation des entrées de flux sous
    /// `feeds` **et** `embedding` — amendement 2026-11-29, case V3 du lot 3, en toute fin de
    /// liste — puis la relecture des définitions d'agents 0.3 (issue #119) et la clé
    /// propriétaire des tableaux (issue #121) — amendement 2026-12-12 — puis les types de
    /// contexte personnels — amendement 2026-12-27, DSD `miryad-core/lymaille#DEC-39` — puis les
    /// images — amendement 2026-12-28, tâche 0.11.0, en toute fin de liste), une par une en
    /// ordre inverse, sans toucher au reste du module lymaille. Func séparée pour la limite
    /// `too_many_lines` du harnais, même raison que les sondes compactes ci-dessous.
    #[cfg(all(
        feature = "lymaille",
        any(feature = "dashboards", feature = "events", feature = "triggers")
    ))]
    async fn undo_module_tails(db: &sea_orm::DatabaseConnection, manager: &SchemaManager<'_>) {
        async fn has_table(manager: &SchemaManager<'_>, name: &str) -> bool {
            manager.has_table(name).await.expect("has_table probe succeeds")
        }
        async fn has_column(manager: &SchemaManager<'_>, table: &str, column: &str) -> bool {
            manager
                .has_column(table, column)
                .await
                .expect("has_column probe succeeds")
        }
        assert_eq!(
            dedicated_versions(db).await.last().map(String::as_str),
            Some(expected_module_tail_last()),
            "sous les modules ajoutés après `lymaille`, c'est la dernière ajoutée en fin de \
             liste qui ferme le tracking"
        );
        let queueued: Vec<(&str, Option<&str>)> = vec![
            // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, la migration des
            // images ferme la liste (après les types de contexte personnels) et se défait en tête.
            // Sa sonde de table est la table qu'elle crée.
            ("m20261228_000001_lymaille_images", Some("miryad_lymaille_images")),
            // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, la
            // migration des types de contexte personnels ferme la liste (après la clé propriétaire
            // sous `dashboards`) et se défait en tête. Sa sonde de table est la table qu'elle crée.
            (
                "m20261227_000001_lymaille_user_context_types",
                Some("miryad_lymaille_user_context_types"),
            ),
            // Amendement 2026-12-12 (issue #121) : sous `dashboards`, la migration de la clé
            // propriétaire ferme la liste et se défait en tête. Sa sonde de table est `None` :
            // no-op hors PostgreSQL.
            #[cfg(feature = "dashboards")]
            ("m20261212_000002_dashboards_owner_fk", None),
            // Amendement 2026-12-12 (issue #119) : sous `lymaille`, la relecture des définitions
            // d'agents 0.3 ferme la liste (après la clé propriétaire sous `dashboards`) et se
            // défait en tête. Sa sonde de table est `None` : no-op.
            #[cfg(feature = "lymaille")]
            ("m20261212_000001_lymaille_legacy_agent_definitions", None),
            // Sous `lymaille`, la migration des brouillons jsonb ferme la liste (amendement 2026-12-04,
            // lot 7 case Q1) et se défait en tête. Sa sonde de table est `None` : no-op hors PostgreSQL.
            #[cfg(feature = "lymaille")]
            ("m20261205_000001_lymaille_toolset_draft_jsonb", None),
            // Sous `lymaille` **et** `embedding`, la vectorisation des Memory ferme la liste
            // (amendement 2026-12-03, lot 7 case S2) et se défait en tête. Sa sonde de table est
            // `None` : hors PostgreSQL le `down` est un no-op.
            #[cfg(all(feature = "lymaille", feature = "embedding"))]
            ("m20261204_000001_add_lymaille_memory_embedding", None),
            // Sous `feeds` **et** `embedding`, la vectorisation ferme la liste et se défait en
            // tête (amendement 2026-11-29, case V3 du lot 3). Sa sonde de table est `None` :
            // hors PostgreSQL le `down` est un no-op (`../feeds/vector_migration.sdd` `Must`) —
            // seule la ligne de tracking bouge, la table des entrées reste en place et sera
            // défaite au cran des flux.
            #[cfg(all(feature = "feeds", feature = "embedding"))]
            ("m20261130_000001_add_feed_entry_embedding", None),
            #[cfg(feature = "feeds")]
            ("m20261129_000001_create_feeds", Some("miryad_feeds")),
            #[cfg(feature = "notifications")]
            (
                "m20261128_000001_create_notifications",
                Some("miryad_notifications"),
            ),
            #[cfg(feature = "triggers")]
            (
                "m20261127_000001_create_trigger_firings",
                Some("miryad_trigger_firings"),
            ),
            #[cfg(feature = "triggers")]
            (
                "m20261124_000003_create_triggers",
                Some("miryad_workflow_triggers"),
            ),
            #[cfg(feature = "events")]
            ("m20261124_000002_create_events", Some("miryad_events")),
            #[cfg(feature = "dashboards")]
            ("m20261124_000001_create_dashboards", Some("miryad_dashboards")),
        ];
        for (stem, table) in queueued {
            Migrator::down(db, Some(1))
                .await
                .expect("down Some(1) défait la migration du module ajouté après lymaille");
            assert!(
                !dedicated_versions(db).await.iter().any(|v| v == stem),
                "le pas retire bien l'entrée {stem} du tracking"
            );
            if let Some(table) = table {
                assert!(
                    !has_table(manager, table).await,
                    "le pas retire la table {table} avant celles du module lymaille"
                );
            } else {
                // Cran no-op hors PostgreSQL (vectorisation, relecture des agents 0.3, clé
                // propriétaire) : il laisse en place la table qu'il touche.
                let vectorisee = match stem {
                    "m20261204_000001_add_lymaille_memory_embedding" => "miryad_lymaille_memories",
                    "m20261205_000001_lymaille_toolset_draft_jsonb" => "miryad_lymaille_toolsets",
                    "m20261212_000001_lymaille_legacy_agent_definitions" => "miryad_lymaille_agents",
                    "m20261212_000002_dashboards_owner_fk" => "miryad_dashboards",
                    _ => "miryad_feeds_entries",
                };
                assert!(
                    has_table(manager, vectorisee).await,
                    "le pas de vectorisation ne touche aucun schéma sur SQLite (no-op) et \
                     laisse {vectorisee} en place : {stem}"
                );
            }
        }
        assert!(
            has_column(manager, "miryad_lymaille_catalog_toolsets", "managed_by").await,
            "ces pas ne touchent pas encore le module lymaille"
        );
    }

    /// Scenario (amendement 2026-11-02, étendu lot 2 le 2026-11-03, provenance le 2026-11-13,
    /// journal d'événements le 2026-11-14 et provenance des toolsets le 2026-11-22) : « sous
    /// lymaille, le Migrator applique aussi les tables du module ». Les tables `miryad_lymaille_*`
    /// existent en dernier (après les historiques et les `miryad_matrix_*` éventuelles), et
    /// `down(Some(1))` défait d'abord la dernière migration du module — la provenance des toolsets,
    /// qui ne retire que ses trois colonnes — puis le journal d'événements (sa table), puis la
    /// provenance (ses colonnes), puis le lot 2, sans toucher aux tables historiques ni à celles
    /// du lot 1. Sous `dashboards`, puis `events`, puis `triggers` (amendements 2026-11-24, fin
    /// de liste après `lymaille`, dans cet ordre d'ajout), les modules ajoutés après lui sont
    /// défaits avant ses cinq migrations, en ordre inverse. Amendement du 2026-12-28 (tâche
    /// 0.11.0 images) : les images ferment la liste sous `lymaille` et se défont en tête, avant
    /// les types de contexte personnels et les entrées des stores.
    #[cfg(feature = "lymaille")]
    #[tokio::test]
    async fn lymaille_tables_are_applied_last_and_removed_first() {
        /// Sonde `has_table` compacte (limite `too_many_lines` du harnais, ce test parcours la
        /// chaîne `down` pas à pas).
        async fn has_table(manager: &SchemaManager<'_>, name: &str) -> bool {
            manager.has_table(name).await.expect("has_table probe succeeds")
        }
        /// Sonde `has_column` compacte (même limite).
        async fn has_column(manager: &SchemaManager<'_>, table: &str, column: &str) -> bool {
            manager
                .has_column(table, column)
                .await
                .expect("has_column probe succeeds")
        }
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the lymaille module");
        let manager = SchemaManager::new(&db);
        assert!(
            has_table(&manager, "miryad_lymaille_catalog_agents").await,
            "les tables miryad_lymaille_* existent après up"
        );
        assert!(
            has_table(&manager, "miryad_lymaille_mcp_servers").await,
            "les tables du lot 2 existent aussi après up"
        );
        #[cfg(not(any(feature = "dashboards", feature = "events", feature = "triggers")))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261228_000001_lymaille_images"),
            "les images (amendement du 2026-12-28, tâche 0.11.0) sont la dernière entrée du \
             tracking, au-dessus des types de contexte personnels"
        );
        // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille` sans
        // `dashboards`/`events`/`triggers`, les images ferment la liste et se défont en tête ;
        // les types de contexte personnels (amendement 2026-12-27, DSD
        // `miryad-core/lymaille#DEC-39`) suivent, puis la relecture des définitions d'agents 0.3
        // (amendement 2026-12-12, issue #119), puis les brouillons, puis la provenance des
        // toolsets, migration lymaille 0.4.0 du 2026-11-22, redevient la dernière entrée
        // lymaille. Sous `dashboards`, `events` ou `triggers`, `undo_module_tails` défait la file
        // depuis sa tête.
        #[cfg(not(any(feature = "dashboards", feature = "events", feature = "triggers")))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la migration des images");
        #[cfg(not(any(feature = "dashboards", feature = "events", feature = "triggers")))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la relecture des définitions d'agents 0.3");
        #[cfg(not(any(feature = "dashboards", feature = "events", feature = "triggers")))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des brouillons jsonb");
        #[cfg(all(
            feature = "lymaille",
            any(feature = "dashboards", feature = "events", feature = "triggers")
        ))]
        undo_module_tails(&db, &manager).await;
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la dernière migration du module en premier");
        assert!(
            !has_column(&manager, "miryad_lymaille_catalog_toolsets", "managed_by").await,
            "le premier pas retire les colonnes de provenance des toolsets"
        );
        assert!(
            has_column(&manager, "miryad_lymaille_catalog_agents", "managed_by").await,
            "le premier pas ne touche pas la provenance du catalogue (issue #73)"
        );
        assert!(
            has_table(&manager, "miryad_lymaille_session_events").await,
            "le premier pas ne touche pas encore le journal d'événements"
        );
        Migrator::down(&db, Some(1))
            .await
            .expect("le second pas défait le journal d'événements");
        assert!(
            !has_table(&manager, "miryad_lymaille_session_events").await,
            "le second pas retire la table du journal d'événements"
        );
        assert!(
            has_column(&manager, "miryad_lymaille_catalog_agents", "managed_by").await,
            "le second pas ne touche pas encore les colonnes de provenance du catalogue"
        );
        Migrator::down(&db, Some(1))
            .await
            .expect("le troisième pas défait la provenance du catalogue");
        assert!(
            !has_column(&manager, "miryad_lymaille_catalog_agents", "managed_by").await,
            "le troisième pas retire les colonnes de provenance du catalogue"
        );
        assert!(
            has_table(&manager, "miryad_lymaille_mcp_servers").await,
            "le troisième pas ne défait pas encore le lot 2"
        );
        Migrator::down(&db, Some(1))
            .await
            .expect("le quatrième pas défait le lot 2");
        assert!(
            !has_table(&manager, "miryad_lymaille_mcp_servers").await,
            "le quatrième pas retire les tables du lot 2"
        );
        assert!(
            has_table(&manager, "miryad_lymaille_catalog_agents").await,
            "les tables du lot 1 ne sont défaites qu'au cinquième pas"
        );
        assert!(
            has_table(&manager, "miryad_api_tokens").await,
            "les tables historiques ne sont pas touchées"
        );
    }

    /// Scenario (amendement 2026-11-24) : « sous dashboards, le Migrator applique aussi les
    /// tables du module ». La table `miryad_dashboards` existe après les historiques (et les
    /// entrées `matrix`/`lymaille` éventuelles — dashboards s'ajoute en fin de liste après
    /// toutes), et `down(Some(1))` la défait en premier sans toucher aux tables historiques.
    /// Sous `events` puis `triggers` (amendement 2026-11-24, fin de liste après `dashboards`),
    /// ces deux migrations ferment la liste avant elle : elles sont défaits d'abord, et la
    /// remontée de `miryad_dashboards` intervient au deuxième ou troisième pas. Sous `feeds`
    /// (case F3 du lot 2) puis sous `feeds` **et** `embedding` (amendement 2026-11-29, case V3 du
    /// lot 3), les crans de vectorisation et des flux précèdent les siens, même patron.
    #[cfg(feature = "dashboards")]
    #[tokio::test]
    async fn dashboards_table_is_applied_last_and_removed_first() {
        let db = fresh_db().await;
        Migrator::up(&db, None)
            .await
            .expect("up applies the historical migrations and the dashboards module");
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("miryad_dashboards")
                .await
                .expect("has_table probe succeeds"),
            "la table miryad_dashboards existe après up"
        );
        // Amendement 2026-12-12 (issue #121) puis amendement du 2026-12-28 (tâche 0.11.0 images) :
        // sous `dashboards` seul, la migration de la clé propriétaire ferme la liste — en toute
        // fin, après l'entrée lymaille le cas échéant ; sous `lymaille` en plus, ce sont les
        // images qui ferment la liste. La migration du module dashboards n'est plus la dernière
        // entrée du tracking.
        #[cfg(not(feature = "lymaille"))]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261212_000002_dashboards_owner_fk"),
            "la migration de la clé propriétaire est la dernière entrée du tracking"
        );
        #[cfg(feature = "lymaille")]
        assert_eq!(
            dedicated_versions(&db).await.last().map(String::as_str),
            Some("m20261228_000001_lymaille_images"),
            "les images ferment la liste sous `lymaille` (amendement du 2026-12-28)"
        );
        // Amendement du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille`, la migration des
        // images se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des images (amendement 2026-12-28)");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille`, la
        // migration des types de contexte personnels se défait en tête.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait la migration des types de contexte personnels (amendement 2026-12-27)",
        );
        // Amendement 2026-12-12 (issue #121) : la migration de la clé propriétaire se défait en
        // tête, no-op hors PostgreSQL.
        Migrator::down(&db, Some(1)).await.expect(
            "down Some(1) défait d'abord la migration de la clé propriétaire (amendement 2026-12-12)",
        );
        // Amendement 2026-12-12 (issue #119) : sous `lymaille`, la relecture des définitions
        // d'agents 0.3 se défait en tête — après la clé propriétaire ; no-op.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la relecture des définitions d'agents (amendement 2026-12-12)");
        // Sous `lymaille`, la migration des brouillons jsonb ferme la liste (amendement 2026-12-04,
        // lot 7 case Q1) : elle se défait en tête, no-op hors PostgreSQL.
        #[cfg(feature = "lymaille")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration des brouillons jsonb, sous lymaille");
        // Sous `lymaille` et `embedding`, la vectorisation des Memory ferme la liste : elle se
        // défait en tête (amendement 2026-12-03, lot 7 case S2).
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la vectorisation des Memory, en tête sous lymaille");
        #[cfg(all(feature = "feeds", feature = "embedding"))]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la migration de vectorisation des entrées de flux (amendement 2026-11-29, case V3 du lot 3, en toute fin de liste après celle des flux)");
        #[cfg(feature = "feeds")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait puis la migration du module feeds (amendement 2026-11-27, case F3 du lot 2, en toute fin de liste après `notifications`)");
        #[cfg(feature = "notifications")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait d'abord la migration du module notifications (amendement 2026-11-27, fin de liste après `events`/`triggers`)");
        #[cfg(feature = "triggers")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait ensuite la seconde migration du module triggers (la table des tirs, amendement 2026-11-26)");
        #[cfg(feature = "triggers")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait ensuite la migration du module triggers");
        #[cfg(feature = "events")]
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait ensuite la migration du module events");
        Migrator::down(&db, Some(1))
            .await
            .expect("down Some(1) défait la migration dashboards en premier");
        assert!(
            !manager
                .has_table("miryad_dashboards")
                .await
                .expect("has_table probe succeeds"),
            "down retire miryad_dashboards avant les historiques"
        );
        assert!(
            manager
                .has_table("miryad_api_tokens")
                .await
                .expect("has_table probe succeeds"),
            "les tables historiques ne sont pas touchées"
        );
    }

    /// Scenario : « le migrateur consommatrice au tracking défaut s'installe après
    /// miryad-core ». Contrat vérifié : l'`AppMigrator` au `migration_table_name` par défaut
    /// compose après le `Migrator` miryad-core sans collision, `has_table` répond `true` pour
    /// `seaql_migrations`, et un rejeu du `Migrator` miryad-core reste `Ok(())`.
    #[tokio::test]
    async fn composes_with_an_independent_migrator_sharing_the_default_table_name() {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite connects");

        Migrator::up(&db, None)
            .await
            .expect("miryad-core migrations apply cleanly");
        // Nom de tracking de l'`AppMigration` : `#[derive(DeriveMigrationName)]` enregistre le
        // stem du fichier source déclarant (`get_file_stem(file!())`, vérifié au source de
        // sea-orm-macros/sea-orm-migration 2.0.2). Ce test est inline dans `src/migration/mod.rs`,
        // donc l'entrée est couchée dans `seaql_migrations` sous le nom `mod` — stem de ./mod.rs.
        // Inoffensif tant que les tables de test (`app_widgets`) restent distinctes des tables
        // `miryad_*` : aucun renommage, arbitré le 2026-09-29 (./mod.sdd `Must`).
        AppMigrator::up(&db, None)
            .await
            .expect("app migrator composes without colliding on the tracking table");

        // Then du Scenario : c'est l'`AppMigrator` qui installe la table de suivi par défaut.
        let manager = SchemaManager::new(&db);
        assert!(
            manager
                .has_table("seaql_migrations")
                .await
                .expect("has_table probe succeeds"),
            "`has_table` répond true pour `seaql_migrations` après le run de l'app"
        );

        // Régression : réappliquer le migrateur miryad-core après que l'app ait tourné son propre
        // migrateur (table de suivi par défaut) ne doit pas non plus échouer.
        Migrator::up(&db, None)
            .await
            .expect("miryad-core migrator remains idempotent alongside an app migrator");
    }

    /// Scenario (Amendement 2026-12-26, `FR-10`, volet hors PostgreSQL) : `ensure_vector_schema`
    /// sur une base SQLite rend `false` — la recherche exige PostgreSQL, l'hôte démarre
    /// dégradé ; aucune requête n'est émise, la base est inchangée.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn ensure_vector_schema_sur_sqlite_rend_faux() {
        let db = fresh_db().await;
        assert!(
            !ensure_vector_schema(&db)
                .await
                .expect("ensure_vector_schema réussit hors PostgreSQL"),
            "false sur une base non PostgreSQL : la recherche exige PostgreSQL"
        );
    }

    /// Tests exigeant PostgreSQL (amendement 2026-12-26, `FR-10`) : convention des bancs des
    /// modules vectoriels, chaque test son propre schéma, filtre `banc_pg`, `#[ignore]` sans
    /// banc. Bancs : `MIRYAD_TEST_PG_URL` (base portant l'extension `vector`) et
    /// `MIRYAD_TEST_PG_NOVECTOR_URL` (base sans, rôle ordinaire).
    #[cfg(all(feature = "embedding", feature = "feeds", feature = "lymaille"))]
    mod banc_pg {
        use crate::embedding::migration::drop_embedding_columns;
        use crate::embedding::test_support::pg_db;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use sea_orm_migration::MigratorTrait as _;

        /// Table des entrées de flux (`../feeds/vector_migration.rs`).
        const ENTRIES_TABLE: &str = "miryad_feeds_entries";
        /// Table des Memory (`../lymaille/store/vector_migration.rs`).
        const MEMORIES_TABLE: &str = "miryad_lymaille_memories";

        /// Combien des sept colonnes de la crate sont posées sur `table` (table résolue par le
        /// `search_path` courant, sonde `pg_attribute` — patron des sondes de
        /// `../../embedding/migration.rs`).
        async fn colonnes_crate(db: &DatabaseConnection, table: &str) -> i64 {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT count(*) AS presentes FROM pg_attribute \
                         WHERE attrelid = to_regclass('{table}') \
                           AND attname IN ('embedding', 'embedding_model', 'embedded_at', \
                                           'embedding_revision', 'embedding_stale', 'embedding_attempts', \
                                           'embedding_claimed_until') \
                           AND NOT attisdropped"
                    ),
                ))
                .await
                .expect("la sonde pg_attribute réussit")
                .expect("la sonde rend une ligne");
            row.try_get::<i64>("", "presentes")
                .expect("presentes est un entier")
        }

        /// Le déclencheur `miryad_embedding_<table>` existe-t-il sur la table du schéma courant ?
        /// (filtre `current_schema()`, patron des bancs de `../../embedding/migration.rs`).
        async fn declencheur_present(db: &DatabaseConnection, table: &str) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT tg.tgname FROM pg_trigger tg \
                     JOIN pg_class c ON c.oid = tg.tgrelid \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = current_schema() AND tg.tgname = 'miryad_embedding_{table}' \
                     AND NOT tg.tgisinternal"
                ),
            ))
            .await
            .expect("la sonde pg_trigger réussit")
            .is_some()
        }

        /// Connexion au banc SANS l'extension `vector` (`MIRYAD_TEST_PG_NOVECTOR_URL`), schéma
        /// jetable, `search_path` « &lt;schéma&gt;,public » (patron de `etape_sans_extension` de
        /// `../../embedding/migration.rs`). Prémise vérifiée : l'extension `vector` n'y est pas
        /// installée. Aucun message d'échec ne contient d'URL (elles portent un mot de passe) :
        /// l'URL sans extension prolonge l'URL du banc (même hôte, `miryad_novector` contre
        /// `miryad`) — on remplace la plus longue d'abord, puis la plus courte, pour qu'aucun
        /// fragment de mot de passe ne survive.
        async fn base_sans_extension() -> DatabaseConnection {
            let novector_url = std::env::var("MIRYAD_TEST_PG_NOVECTOR_URL")
                .expect("MIRYAD_TEST_PG_NOVECTOR_URL posée pour ce test");
            let scrub = {
                let novector = novector_url.clone();
                let banc =
                    std::env::var("MIRYAD_TEST_PG_URL").expect("MIRYAD_TEST_PG_URL posée pour ce test");
                move |text: &str| {
                    text.replace(novector.as_str(), "<url>")
                        .replace(banc.as_str(), "<url>")
                }
            };
            let boot = Database::connect(novector_url.as_str())
                .await
                .unwrap_or_else(|err| {
                    panic!("connexion d'amorçage impossible : {}", scrub(&err.to_string()))
                });
            let schema = crate::test_pg::fresh_schema(&boot)
                .await
                .unwrap_or_else(|err| panic!("création du schéma impossible : {}", scrub(&err.to_string())));
            boot.close().await.unwrap_or_else(|err| {
                panic!("fermeture de l'amorçage impossible : {}", scrub(&err.to_string()))
            });
            let mut opts = ConnectOptions::new(novector_url);
            opts.set_schema_search_path(format!("{schema},public"));
            let db = Database::connect(opts).await.unwrap_or_else(|err| {
                panic!(
                    "pool sur la base sans extension impossible : {}",
                    scrub(&err.to_string())
                )
            });
            // Prémise : cette base ne porte pas l'extension `vector`.
            let extension = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT extname FROM pg_extension WHERE extname = 'vector'".to_owned(),
                ))
                .await
                .expect("la sonde pg_extension réussit");
            assert!(
                extension.is_none(),
                "la base MIRYAD_TEST_PG_NOVECTOR_URL ne doit pas porter l'extension vector"
            );
            db
        }

        /// Une entrée de flux posée après le `up` complet (pas de clé étrangère sur `feed_id` :
        /// aucune ligne `miryad_feeds` n'est nécessaire, patron des bancs de
        /// `../../feeds/vector_migration.rs`).
        async fn inserer_entree(db: &DatabaseConnection) {
            db.execute_unprepared(&format!(
                "INSERT INTO {ENTRIES_TABLE} (feed_id, identity, fetched_at, title, summary, content, author) \
                 VALUES (1, 'urn:uuid:v2-banc', '2026-11-30T00:00:00Z', 'Titre', '<p>Résumé</p>', '<p>Contenu</p>', 'Auteure')"
            ))
            .await
            .expect("l'entrée se pose");
        }

        /// Le titre de l'entrée, sans les colonnes de suivi (base sans extension).
        async fn entree_sans_suivi(db: &DatabaseConnection) -> String {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!("SELECT title FROM {ENTRIES_TABLE} WHERE feed_id = 1"),
                ))
                .await
                .expect("la sonde du titre réussit")
                .expect("l'entrée existe");
            row.try_get::<String>("", "title").expect("title est une chaîne")
        }

        /// `(titre, embedding_stale, embedding_revision)` de l'entrée (colonnes posées).
        async fn entree_avec_suivi(db: &DatabaseConnection) -> (String, bool, i64) {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT title, embedding_stale, embedding_revision \
                         FROM {ENTRIES_TABLE} WHERE feed_id = 1"
                    ),
                ))
                .await
                .expect("la sonde de l'entrée réussit")
                .expect("l'entrée existe");
            (
                row.try_get::<String>("", "title").expect("title est une chaîne"),
                row.try_get::<bool>("", "embedding_stale")
                    .expect("embedding_stale est un booléen"),
                row.try_get::<i64>("", "embedding_revision")
                    .expect("embedding_revision est un entier"),
            )
        }

        /// Scenario (Amendement 2026-12-26, `FR-10`) — base du banc SANS `vector` : le
        /// migrateur central réussit, la ligne préexistante est posée, `ensure_vector_schema`
        /// rend `false` et ne pose aucune colonne sur les deux tables vectorisées.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL et MIRYAD_TEST_PG_NOVECTOR_URL)"]
        async fn sans_extension_ensure_vector_schema_ne_pose_rien() {
            let db = base_sans_extension().await;
            super::super::Migrator::up(&db, None)
                .await
                .expect("le migrateur central réussit sur une base sans l'extension vector");
            inserer_entree(&db).await;
            assert!(
                !super::super::ensure_vector_schema(&db)
                    .await
                    .expect("ensure_vector_schema réussit sans l'extension"),
                "false : l'extension vector est indisponible"
            );
            assert_eq!(
                colonnes_crate(&db, ENTRIES_TABLE).await,
                0,
                "aucune colonne de la crate sur les entrées de flux"
            );
            assert_eq!(
                colonnes_crate(&db, MEMORIES_TABLE).await,
                0,
                "aucune colonne de la crate sur les Memory"
            );
            assert_eq!(
                entree_sans_suivi(&db).await,
                "Titre",
                "la ligne préexistante est intacte"
            );
        }

        /// Scenario (Amendement 2026-12-26, `FR-10`) — base du banc AVEC `vector`, colonnes
        /// retirées après coup (l'extension installée plus tard, `FR-10`) :
        /// `ensure_vector_schema` pose les deux jeux de sept colonnes et les deux déclencheurs,
        /// la ligne préexistante est intacte aux défauts serveur, et un second appel est
        /// idempotent.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn avec_extension_ensure_vector_schema_pose_les_colonnes_manquantes() {
            let db = pg_db().await;
            super::super::Migrator::up(&db, None)
                .await
                .expect("le migrateur central réussit sur le banc");
            inserer_entree(&db).await;
            // `FR-10` : l'extension a été installée après le `up` initial — on retire les
            // colonnes posées pour reproduire l'état « colonnes manquantes ».
            drop_embedding_columns(&db, ENTRIES_TABLE)
                .await
                .expect("le retrait des colonnes des entrées réussit");
            drop_embedding_columns(&db, MEMORIES_TABLE)
                .await
                .expect("le retrait des colonnes des Memory réussit");

            assert!(
                super::super::ensure_vector_schema(&db)
                    .await
                    .expect("ensure_vector_schema réussit avec l'extension"),
                "true : l'extension vector est disponible"
            );
            assert_eq!(
                colonnes_crate(&db, ENTRIES_TABLE).await,
                7,
                "les sept colonnes de la crate sont posées sur les entrées de flux"
            );
            assert_eq!(
                colonnes_crate(&db, MEMORIES_TABLE).await,
                7,
                "les sept colonnes de la crate sont posées sur les Memory"
            );
            assert!(
                declencheur_present(&db, ENTRIES_TABLE).await,
                "le déclencheur des entrées de flux est posé"
            );
            assert!(
                declencheur_present(&db, MEMORIES_TABLE).await,
                "le déclencheur des Memory est posé"
            );
            let (titre, stale, revision) = entree_avec_suivi(&db).await;
            assert_eq!(titre, "Titre", "la ligne préexistante est intacte");
            assert!(stale, "la ligne est périmée aux défauts serveur");
            assert_eq!(revision, 0, "la révision de départ est 0");

            // Idempotence : un second appel ne refait rien.
            assert!(
                super::super::ensure_vector_schema(&db)
                    .await
                    .expect("le second appel réussit"),
                "true au second appel"
            );
            assert_eq!(
                colonnes_crate(&db, ENTRIES_TABLE).await,
                7,
                "les colonnes des entrées de flux sont toujours là"
            );
            assert_eq!(
                colonnes_crate(&db, MEMORIES_TABLE).await,
                7,
                "les colonnes des Memory sont toujours là"
            );
        }
    }
}
