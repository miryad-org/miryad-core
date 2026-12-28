use sea_orm_migration::prelude::*;

/// Nom unique de l'index posé par ce fichier (`m20260930_000001_index_api_tokens_subject.sdd`
/// `Must` : littéral unique du fichier, jamais recalculé par un `Iden` sur l'entité — `SeaORM` 2
/// ne porte pas d'`Index` sur `DeriveEntityModel`).
const INDEX_NAME: &str = "idx_miryad_api_tokens_subject";

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_index(
                Index::create()
                    .name(INDEX_NAME)
                    .table(Alias::new("miryad_api_tokens"))
                    .col(Alias::new("subject"))
                    .if_not_exists()
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_index(
                Index::drop()
                    .name(INDEX_NAME)
                    .table(Alias::new("miryad_api_tokens"))
                    .to_owned(),
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{INDEX_NAME, Migration};
    use crate::migration::Migrator;
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
    use sea_orm_migration::prelude::*;

    const TABLE: &str = "miryad_api_tokens";
    const STEM: &str = "m20260930_000001_index_api_tokens_subject";

    /// Base vide passée par le `Migrator` complet (`Migrator::up` sur `sqlite::memory:` — même
    /// harnais que les sœurs `m20260923_000001_*` ; sous feature `workflow` la 004 s'ajoute,
    /// sans effet sur les assertions de ce fichier).
    async fn migrated_db() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite connects");
        Migrator::up(&db, None).await.expect("migrations apply cleanly");
        db
    }

    /// `PRAGMA index_list` de `miryad_api_tokens` : paires (nom, unique) — sonde du `Scenario`
    /// « up pose un index nommé » (la spec autorise « `PRAGMA index_list` côté `SQLite` »).
    async fn index_list(db: &DatabaseConnection) -> Vec<(String, i64)> {
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                format!("PRAGMA index_list('{TABLE}')"),
                Vec::<sea_orm::Value>::new(),
            ))
            .await
            .expect("PRAGMA index_list succeeds");
        rows.iter()
            .map(|row| {
                (
                    row.try_get::<String>("", "name").expect("index name is a string"),
                    row.try_get::<i64>("", "unique")
                        .expect("unique flag is an integer"),
                )
            })
            .collect()
    }

    /// Colonnes de l'index sous son nom (`PRAGMA index_info`) — une seule ligne attendue.
    async fn index_columns(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                format!("PRAGMA index_info('{INDEX_NAME}')"),
                Vec::<sea_orm::Value>::new(),
            ))
            .await
            .expect("PRAGMA index_info succeeds");
        rows.iter()
            .map(|row| {
                row.try_get::<String>("", "name")
                    .expect("column name is a string")
            })
            .collect()
    }

    /// `Scenario` : « up pose un index nommé sur la colonne subject » — index non unique nommé
    /// `idx_miryad_api_tokens_subject` sur la seule colonne `subject`, et nom du stem enregistré
    /// dans la table de tracking.
    #[tokio::test]
    async fn up_poses_named_index_on_subject_column() {
        let db = migrated_db().await;

        let indexes = index_list(&db).await;
        let entry = indexes
            .iter()
            .find(|(name, _)| name == INDEX_NAME)
            .expect("named index idx_miryad_api_tokens_subject present after Migrator::up");
        assert_eq!(
            entry.1, 0,
            "the index is non-unique (several tokens per subject is the normal case)"
        );

        assert_eq!(
            index_columns(&db).await,
            vec!["subject".to_string()],
            "single-column index on subject"
        );

        let versions: Vec<String> = Migrator::get_migration_models(&db)
            .await
            .expect("tracking table is readable")
            .into_iter()
            .map(|model| model.version)
            .collect();
        assert!(
            versions.iter().any(|version| version == STEM),
            "le nom de l'index est tracking sous le stem {STEM} : {versions:?}"
        );
    }

    /// `Scenario` : « rejeu de up est idempotent, down est strict » — second `up` `Ok(())` sans
    /// effet (`if_not_exists`), premier `down` `Ok(())`, second `down` `Err` (strict, sans
    /// `if_exists`, règle `mod.sdd`).
    #[tokio::test]
    async fn up_replay_is_idempotent_and_down_is_strict() {
        let db = migrated_db().await;
        let manager = SchemaManager::new(&db);

        let before = index_list(&db).await;
        assert!(
            before.iter().any(|(name, _)| name == INDEX_NAME),
            "pré-condition : l'index est posé par le Migrator::up complet"
        );

        Migration
            .up(&manager)
            .await
            .expect("replayed up returns Ok(()) thanks to if_not_exists");
        assert_eq!(
            index_list(&db).await.len(),
            before.len(),
            "the replay leaves the index list unchanged"
        );

        Migration
            .down(&manager)
            .await
            .expect("first down returns Ok(()) and drops the index");
        assert!(
            !index_list(&db).await.iter().any(|(name, _)| name == INDEX_NAME),
            "down dropped the index"
        );

        let second = Migration.down(&manager).await;
        assert!(
            second.is_err(),
            "strict down (no if_exists) on a base without the index returns Err<DbErr> — règle mod.sdd"
        );
    }

    /// `Scenario` : « la migration suit l'ordre d'enregistrement attendu » — quatre entrées
    /// après les trois internes ; une de plus sous `workflow` (004), une de plus sous `matrix`
    /// puis cinq sous `lymaille`, une sous `dashboards`, une sous `events` et deux sous
    /// `triggers`, une sous `notifications` et une sous `feeds` (amendements 2026-10-06,
    /// 2026-11-02, lot 2 2026-11-03, du 2026-11-13, du 2026-11-14, du 2026-11-22 et du
    /// 2026-11-24, et l'amendement 2026-11-26 qui ajoute la table des tirs en fin de liste, puis
    /// l'amendement 2026-11-27 qui ajoute la migration des notifications en toute fin, puis
    /// l'amendement 2026-11-27 (case F3 du lot 2) qui ajoute la migration des flux en **toute**
    /// fin, et l'amendement 2026-11-29 (case V3 du lot 3) qui ajoute la vectorisation des entrées
    /// de flux sous `feeds` **et** `embedding`, puis l'amendement 2026-12-12 (issues #119, #121)
    /// qui ajoute la relecture des définitions d'agents 0.3 sous `lymaille` et la clé
    /// propriétaire des tableaux sous `dashboards`, chacune en dernier, puis l'amendement
    /// 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) qui ajoute les types de contexte
    /// personnels sous `lymaille` en toute fin de liste, puis l'amendement du 2026-12-28
    /// (tâche 0.11.0 images) qui ajoute la table des images sous `lymaille` en toute fin.
    #[tokio::test]
    async fn get_migration_files_registers_the_index_migration_after_the_three_internals() {
        let files = Migrator::get_migration_files();
        let names: Vec<&str> = files.iter().map(sea_orm_migration::Migration::name).collect();

        let mut expected = vec![
            "m20260822_000001_create_api_tokens",
            "m20260822_000002_create_users_groups",
            "m20260822_000003_seed_admin_group",
        ];
        #[cfg(feature = "workflow")]
        expected.push("m20260923_000001_create_workflow_definitions");
        expected.push(STEM);
        #[cfg(feature = "matrix")]
        expected.push("m20261006_000001_create_matrix_store");
        #[cfg(feature = "lymaille")]
        expected.extend([
            "m20261103_000001_create_lymaille_tables",
            "m20261104_000001_lymaille_lot2",
            "m20261113_000001_lymaille_provenance",
            "m20261114_000001_lymaille_session_events",
            "m20261122_000001_lymaille_toolset_provenance",
        ]);
        #[cfg(feature = "dashboards")]
        expected.push("m20261124_000001_create_dashboards");
        #[cfg(feature = "events")]
        expected.push("m20261124_000002_create_events");
        #[cfg(feature = "triggers")]
        expected.extend([
            "m20261124_000003_create_triggers",
            "m20261127_000001_create_trigger_firings",
        ]);
        #[cfg(feature = "notifications")]
        expected.push("m20261128_000001_create_notifications");
        #[cfg(feature = "feeds")]
        expected.push("m20261129_000001_create_feeds");
        #[cfg(all(feature = "feeds", feature = "embedding"))]
        expected.push("m20261130_000001_add_feed_entry_embedding");
        #[cfg(all(feature = "lymaille", feature = "embedding"))]
        expected.push("m20261204_000001_add_lymaille_memory_embedding");
        #[cfg(feature = "lymaille")]
        expected.push("m20261205_000001_lymaille_toolset_draft_jsonb");
        #[cfg(feature = "lymaille")]
        expected.push("m20261212_000001_lymaille_legacy_agent_definitions");
        #[cfg(feature = "dashboards")]
        expected.push("m20261212_000002_dashboards_owner_fk");
        // Amendement 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : toute fin de liste, après
        // l'entrée lymaille et, le cas échéant, la clé propriétaire.
        #[cfg(feature = "lymaille")]
        expected.push("m20261227_000001_lymaille_user_context_types");
        // Amendement du 2026-12-28 (tâche 0.11.0 images) : toute fin de liste, après les types de
        // contexte personnels.
        #[cfg(feature = "lymaille")]
        expected.push("m20261228_000001_lymaille_images");

        assert_eq!(
            names, expected,
            "l'index s'inscrit après les internes et la 004 gatée ; en fin de liste, hors \
             `lymaille`, `dashboards`, `events`, `triggers` ni `notifications`, la migration \
             matrix est dernière, sous `lymaille` c'est la dernière migration du module — la \
             provenance des toolsets (migration lymaille 0.4.0 du 2026-11-22) — sous `dashboards` \
             sans `events` c'est la migration du module dashboards qui ferme la liste, sous \
             `events` puis `triggers` c'est la migration de chacun de ces modules, dans cet ordre \
             d'ajout, et sous `notifications` c'est la migration du module notifications, ajoutée \
             après elles toutes, et sous `feeds` c'est la migration du module feeds, ajoutée en \
             toute fin de liste après elles toutes, et sous `feeds` **et** `embedding` c'est la \
             vectorisation des entrées de flux, ajoutée en toute fin de liste après la sienne, \
             et amendement 2026-12-12 (issues #119, #121) : sous `lymaille` c'est la relecture \
             des définitions d'agents 0.3, en toute fin après les brouillons, et sous \
             `dashboards` c'est la clé propriétaire qui ferme la liste, et amendement \
             2026-12-27 (DSD `miryad-core/lymaille#DEC-39`) : sous `lymaille` ce sont les \
             types de contexte personnels qui ferment la liste, en toute fin, et amendement \
             du 2026-12-28 (tâche 0.11.0 images) : sous `lymaille` ce sont les images qui \
             ferment la liste, en toute fin \
             (amendements 2026-10-06, 2026-11-02, \
             2026-11-03, du 2026-11-13, du 2026-11-14, du 2026-11-22, du 2026-11-24, du \
             2026-11-26, du 2026-11-27, du 2026-11-29, du 2026-12-12, du 2026-12-27 et du \
             2026-12-28)"
        );
    }
}
