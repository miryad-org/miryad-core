//! Migration des brouillons de toolsets en `jsonb` sous PostgreSQL (`./draft_migration.sdd`, arbitrage du
//! 2026-12-04) : `m20261205_000001_lymaille_toolset_draft_jsonb`.

use sea_orm::ConnectionTrait;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` du contrat (`./draft_migration.sdd` `Must`).
const NAME: &str = "m20261205_000001_lymaille_toolset_draft_jsonb";

/// Tables dont la colonne `draft` passe de `json` à `jsonb` (`../migration.rs`), dans l'ordre d'`up`.
const TABLES: [&str; 2] = ["miryad_lymaille_toolsets", "miryad_lymaille_catalog_toolsets"];

/// Migrations du module à chaîner en toute fin de la liste centrale (`/src/migration/mod.sdd`) : une seule
/// entrée, précédent `crate::lymaille::store::vector_migrations`.
#[must_use]
pub(crate) fn draft_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    /// Sur base non PostgreSQL, ne fait rien et réussit (`Must`). Sur PostgreSQL, rend `draft` `jsonb` sur les
    /// deux tables : `NULL` reste `NULL`.
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        for table in TABLES {
            db.execute_unprepared(&format!(
                "ALTER TABLE {table} ALTER COLUMN draft TYPE jsonb USING draft::jsonb"
            ))
            .await?;
        }
        Ok(())
    }

    /// Symétrique d'`up` : ne fait rien et réussit hors PostgreSQL ; sur PostgreSQL, rend `draft` `json`, dans
    /// l'ordre inverse.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        for table in TABLES.iter().rev() {
            db.execute_unprepared(&format!(
                "ALTER TABLE {table} ALTER COLUMN draft TYPE json USING draft::json"
            ))
            .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::NAME;
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::Statement;
    use sea_orm_migration::prelude::*;

    /// Entrée de migration inscrite au registre du module, par son nom.
    fn entree_du_registre() -> Box<dyn MigrationTrait> {
        super::draft_migrations()
            .into_iter()
            .find(|entree| entree.name() == NAME)
            .expect("la migration des brouillons jsonb est inscrite à son registre")
    }

    /// Base SQLite en mémoire, une seule connexion, migrée par les migrations du module `lymaille`.
    async fn base_sqlite_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        let manager = SchemaManager::new(&db);
        for migration in crate::lymaille::migration::migrations() {
            migration
                .up(&manager)
                .await
                .expect("les migrations lymaille s'appliquent sur SQLite");
        }
        db
    }

    /// Le schéma de la base SQLite : nom et définition de chaque objet, dans l'ordre du nom.
    async fn schema_sqlite(db: &DatabaseConnection) -> Vec<(String, String)> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT name, sql FROM sqlite_master ORDER BY name".to_owned(),
            ))
            .await
            .expect("la sonde sqlite_master réussit");
        rows.iter()
            .map(|row| {
                (
                    row.try_get::<String>("", "name").expect("name est une chaîne"),
                    row.try_get::<String>("", "sql").unwrap_or_default(),
                )
            })
            .collect()
    }

    /// Scenario « sans PostgreSQL rien ne change » : base SQLite migrée, `up` puis `down` de l'entrée du
    /// registre réussissent sans modifier le schéma.
    #[tokio::test]
    async fn sans_postgresql_rien_ne_change() {
        let db = base_sqlite_migree().await;
        let avant = schema_sqlite(&db).await;
        let manager = SchemaManager::new(&db);
        let entree = entree_du_registre();
        entree
            .up(&manager)
            .await
            .expect("up réussit et ne fait rien sur SQLite");
        entree
            .down(&manager)
            .await
            .expect("down réussit et ne fait rien sur SQLite");
        assert_eq!(
            schema_sqlite(&db).await,
            avant,
            "le schéma est inchangé sur SQLite"
        );
    }

    /// Scenario « un brouillon s'active sous PostgreSQL » (partie schéma) : après la migration, la colonne
    /// `draft` des deux tables est `jsonb`, et l'égalité à une valeur `jsonb` — la garde de `update_promote` —
    /// se résout sur chacune. Le passage des trois tests d'activation est prouvé par le banc du module
    /// `activation`.
    ///
    /// Banc : `MIRYAD_TEST_PG_URL=… cargo test --all-features --lib -- --include-ignored draft_migration`.
    mod banc_pg {
        use super::super::TABLES;
        use crate::lymaille::identity::{CallerPrincipal, Identity};
        use crate::lymaille::interactive::activation::activate_toolset;
        use crate::lymaille::store::test_support::test_db;
        use crate::lymaille::store::toolset::SeaToolsetStore;
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use ::lymaille::Toolset;
        use ::lymaille::ToolsetStore as _;
        use sea_orm::ConnectionTrait;
        use sea_orm::DatabaseConnection;
        use sea_orm::DbBackend;
        use sea_orm::Statement;
        use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};
        use sea_orm_migration::MigratorTrait as _;
        use vynil_core::Semver;

        /// Refus explicite d'une base qui n'est pas PostgreSQL (`DEC-4` du 2026-12-04) : un test neuf de ce
        /// module ne s'appuie jamais sur SQLite.
        fn exiger_postgresql(db: &DatabaseConnection) {
            assert!(
                db.get_database_backend() == DbBackend::Postgres,
                "exige PostgreSQL (MIRYAD_TEST_PG_URL)"
            );
        }

        /// Forme sérialisée d'un toolset `name` en version `version`.
        fn toolset_json(name: &str, version: &str) -> serde_json::Value {
            let toolset = Toolset::new(
                name.to_owned(),
                format!("the toolset {name}"),
                Semver::parse(version).expect("la version de fixture se parse"),
                "fn ping() { 1 }".to_owned(),
            )
            .expect("le toolset de fixture se construit");
            serde_json::to_value(toolset).expect("le toolset de fixture se sérialise")
        }

        /// Compte local de test, principal non-admin.
        async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) -> CallerPrincipal {
            let account = resolve_user(db, subject, None)
                .await
                .expect("compte local de test créé");
            CallerPrincipal {
                user_id: account.id,
                subject: subject.to_owned(),
                is_admin: admin,
            }
        }

        /// Insertion brute d'une ligne de toolset avec son brouillon (`version` 1.0.0, `active` v1).
        async fn inserer(
            db: &DatabaseConnection,
            table: &str,
            owner_id: Option<i32>,
            name: &str,
            v1: serde_json::Value,
            brouillon: serde_json::Value,
        ) {
            let mut insert = Query::insert();
            insert.into_table(Alias::new(table));
            let mut columns: Vec<&str> = Vec::new();
            let mut values: Vec<Expr> = Vec::new();
            if let Some(owner_id) = owner_id {
                columns.push("owner_id");
                values.push(Expr::val(owner_id));
            }
            columns.extend(["toolset_id", "version", "active", "draft", "created_at"]);
            values.push(Expr::val(name));
            values.push(Expr::val("1.0.0"));
            values.push(Expr::val(Some(v1)));
            values.push(Expr::val(Some(brouillon)));
            values.push(Expr::val(chrono::Utc::now()));
            insert
                .columns(columns.iter().copied().map(Alias::new))
                .values(values)
                .expect("les colonnes et valeurs de fixture correspondent");
            db.execute(&insert).await.expect("ligne de toolset insérée");
        }

        /// Relecture brute de `(version, active, draft)` d'une ligne.
        async fn ligne(
            db: &DatabaseConnection,
            table: &str,
            owner_id: Option<i32>,
            name: &str,
        ) -> (String, Option<serde_json::Value>, Option<serde_json::Value>) {
            let mut select = Query::select();
            select
                .columns([Alias::new("version"), Alias::new("active"), Alias::new("draft")])
                .from(Alias::new(table));
            if let Some(owner_id) = owner_id {
                select.and_where(Expr::col(Alias::new("owner_id")).eq(owner_id));
            }
            select.and_where(Expr::col(Alias::new("toolset_id")).eq(name));
            let row = db
                .query_one(&select)
                .await
                .expect("relecture de la ligne")
                .expect("la ligne existe");
            (
                row.try_get::<String>("", "version").expect("version lue"),
                row.try_get::<Option<serde_json::Value>>("", "active")
                    .expect("active lue"),
                row.try_get::<Option<serde_json::Value>>("", "draft")
                    .expect("draft lu"),
            )
        }

        /// Le type SQL de la colonne `draft` de `table`, lu dans `information_schema`.
        async fn type_de_draft(db: &DatabaseConnection, table: &str) -> String {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT data_type FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = '{table}' AND column_name = 'draft'"
                ),
            ))
            .await
            .expect("la sonde information_schema réussit")
            .expect("la colonne draft existe")
            .try_get::<String>("", "data_type")
            .expect("data_type est une chaîne")
        }

        /// Nombre de crans à défaire pour que le `down` atteigne la migration des brouillons :
        /// les entrées ajoutées après elle en toute fin de liste dépendent des features — sous
        /// `--all-features`, la relecture des définitions d'agents 0.3 puis la clé propriétaire ;
        /// sous `lymaille` sans `dashboards`, la relecture des agents seule
        /// (`./agent_migration.sdd`, Scenario « les tests de la migration des brouillons défont
        /// toujours la leur »). Le nombre est calculé depuis la position de la migration dans le
        /// `Migrator` central : toute combinaison de features reste couverte.
        fn crans_jusqu_aux_brouillons() -> u32 {
            let migrations = Migrator::migrations();
            let position = migrations
                .iter()
                .position(|entree| entree.name() == super::super::NAME)
                .expect("la migration des brouillons est inscrite au migrateur central");
            u32::try_from(migrations.len() - position).expect("le nombre de crans tient en u32")
        }

        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_colonne_draft_est_jsonb_et_son_egalite_se_resout() {
            let db = test_db().await;
            exiger_postgresql(&db);
            Migrator::up(&db, None)
                .await
                .expect("le migrateur central s'applique sur le banc");
            for table in TABLES {
                assert_eq!(
                    type_de_draft(&db, table).await,
                    "jsonb",
                    "la colonne draft de {table} est jsonb"
                );
                db.execute_unprepared(&format!("SELECT 1 FROM {table} WHERE draft = '{{}}'::jsonb"))
                    .await
                    .expect("l'égalité jsonb se résout sur draft");
            }
        }

        /// Scenario « un brouillon s'active sous PostgreSQL » : un toolset privé et un toolset du catalogue
        /// portant chacun un brouillon sont activés par `activate_toolset`. L'activation réussit, `active`
        /// porte le brouillon, `draft` est NULL, et la valeur relue est celle du brouillon. Les noms de table
        /// sont écrits en dur.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn un_brouillon_sactive_sous_postgresql() {
            let db = test_db().await;
            exiger_postgresql(&db);
            // Les lignes existent avant la migration : `down` rend `draft` en `json`, les brouillons sont posés
            // au format d'avant, puis `up` les convertit. C'est ce passage qu'une relecture par le store vérifie.
            // Le nombre de crans dépend des features (les migrations ajoutées après l'entrée des
            // brouillons en fin de liste) : il est calculé depuis la position de la migration dans
            // le `Migrator`.
            Migrator::down(&db, Some(crans_jusqu_aux_brouillons()))
                .await
                .expect("down rend draft en json avant la pose des lignes");
            assert_eq!(
                type_de_draft(&db, "miryad_lymaille_toolsets").await,
                "json",
                "draft des toolsets privés est revenu en json avant la pose des lignes"
            );
            assert_eq!(
                type_de_draft(&db, "miryad_lymaille_catalog_toolsets").await,
                "json",
                "draft du catalogue est revenu en json avant la pose des lignes"
            );
            let alice = compte(&db, "alice", false).await;
            let root = compte(&db, "root", true).await;
            let brouillon_prive = toolset_json("mon_toolset", "2.0.0");
            let brouillon_catalogue = toolset_json("G_git", "2.0.0");
            inserer(
                &db,
                "miryad_lymaille_toolsets",
                Some(alice.user_id),
                "mon_toolset",
                toolset_json("mon_toolset", "1.0.0"),
                brouillon_prive.clone(),
            )
            .await;
            inserer(
                &db,
                "miryad_lymaille_catalog_toolsets",
                None,
                "G_git",
                toolset_json("G_git", "1.0.0"),
                brouillon_catalogue.clone(),
            )
            .await;
            Migrator::up(&db, None)
                .await
                .expect("up convertit les brouillons existants en jsonb");

            let prive = activate_toolset(&db, &alice, "mon_toolset")
                .await
                .expect("le propriétaire active son brouillon privé sous PostgreSQL");
            assert_eq!(prive.version, "2.0.0", "la version dérivée du brouillon privé");
            let catalogue = activate_toolset(&db, &root, "G_git")
                .await
                .expect("l'admin active le brouillon du catalogue sous PostgreSQL");
            assert_eq!(
                catalogue.version, "2.0.0",
                "la version dérivée du brouillon du catalogue"
            );

            let (_, active, draft) = ligne(
                &db,
                "miryad_lymaille_toolsets",
                Some(alice.user_id),
                "mon_toolset",
            )
            .await;
            assert_eq!(
                active.as_ref(),
                Some(&brouillon_prive),
                "active porte le brouillon privé"
            );
            assert!(draft.is_none(), "draft est NULL après activation (privé)");
            let (_, active, draft) = ligne(&db, "miryad_lymaille_catalog_toolsets", None, "G_git").await;
            assert_eq!(
                active.as_ref(),
                Some(&brouillon_catalogue),
                "active porte le brouillon du catalogue"
            );
            assert!(draft.is_none(), "draft est NULL après activation (catalogue)");

            // Relecture par le store de production (`get_active`, celui du montage des sessions) : le toolset
            // rendu est le brouillon activé, des deux côtés.
            let store = SeaToolsetStore::new(db.clone(), Identity::new(db.clone()), alice.subject.clone());
            let prive_relu = store
                .get_active("mon_toolset")
                .await
                .expect("le store relit le toolset privé activé")
                .expect("le store rend le toolset privé actif");
            assert_eq!(
                serde_json::to_value(&prive_relu).expect("le toolset relu se sérialise"),
                brouillon_prive,
                "le store relit le toolset privé à l'identique"
            );
            let catalogue_relu = store
                .get_active("G_git")
                .await
                .expect("le store relit le toolset du catalogue activé")
                .expect("le store rend le toolset du catalogue actif");
            assert_eq!(
                serde_json::to_value(&catalogue_relu).expect("le toolset relu se sérialise"),
                brouillon_catalogue,
                "le store relit le toolset du catalogue à l'identique"
            );
        }

        /// Scenario « un brouillon s'active sous PostgreSQL » (volet descente) : `down` rend `draft` en `json`
        /// sur les deux tables, dans l'ordre inverse de `up`. Les noms de table sont écrits en dur.
        /// Le nombre de crans à défaire dépend des features : il est calculé depuis la position de
        /// la migration dans le `Migrator` central.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn le_down_rend_draft_en_json_sous_postgresql() {
            let db = test_db().await;
            exiger_postgresql(&db);
            Migrator::down(&db, Some(crans_jusqu_aux_brouillons()))
                .await
                .expect("down défait la migration des brouillons sous PostgreSQL");
            assert_eq!(
                type_de_draft(&db, "miryad_lymaille_toolsets").await,
                "json",
                "draft des toolsets privés revient en json"
            );
            assert_eq!(
                type_de_draft(&db, "miryad_lymaille_catalog_toolsets").await,
                "json",
                "draft du catalogue revient en json"
            );
        }
    }
}
