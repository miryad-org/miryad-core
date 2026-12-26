//! Migration de vectorisation des entrées de flux (`./vector_migration.sdd`, DSD
//! `miryad-core/embedding`, `FR-8`, `DEC-12`) : `m20261130_000001_add_feed_entry_embedding` rend
//! `miryad_feeds_entries` vectorisable par le helper `add_embedding_columns` de `../embedding`,
//! sans réécrire `m20261129_000001_create_feeds` — contrat de schéma immuable.
//!
//! Sur base **non PostgreSQL**, `up` et `down` ne font rien et réussissent : la liste centrale
//! reste applicable à une base SQLite (tests de la crate, DSD `embedding` `OI-4`). Sur
//! PostgreSQL, `up` pose les sept colonnes et le déclencheur sur `title`, `summary` et `content`
//! par `ensure_embedding_columns` (Amendement 2026-12-26, `FR-10`) : une extension `vector`
//! indisponible ne fait pas échouer `up` — la migration est enregistrée sans colonnes, et
//! `ensure_vector_schema` de `/src/migration/mod.rs` les pose plus tard ; `down` ne retire les
//! colonnes que si elles existent.
//!
//! L'enregistrement dans la liste centrale de `/src/migration/mod.rs` est la case V3.

use sea_orm::ConnectionTrait;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::Statement;
use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`./vector_migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`vector_migration`).
const NAME: &str = "m20261130_000001_add_feed_entry_embedding";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, case V3, en toute fin
/// de liste) : une seule entrée. Consommé hors `cfg(test)` par `/src/migration/mod.rs` via le
/// ré-export `vector_migrations` de ./mod.rs (case V3 close).
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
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
    /// Sur base non PostgreSQL, ne fait rien et réussit (`Must`) : la liste centrale reste
    /// applicable à une base SQLite. Sur PostgreSQL, rend la table vectorisable par le helper
    /// `ensure_embedding_columns` d'`embedding` (Amendement 2026-12-26, `FR-10`), sur les trois
    /// colonnes sources littérales du contrat (DSD `DEC-12`) : une extension indisponible ne
    /// fait pas échouer `up` — la migration est enregistrée sans colonnes, et
    /// `ensure_vector_schema` de `/src/migration/mod.rs` les pose plus tard.
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_connection().get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        crate::embedding::migration::ensure_embedding_columns(
            manager.get_connection(),
            "miryad_feeds_entries",
            &["title", "summary", "content"],
        )
        .await
        .map(|_| ())
    }

    /// Symétrique d'`up` : ne fait rien et réussit hors PostgreSQL ; sur PostgreSQL, défait
    /// déclencheur, fonction et les sept colonnes (`../embedding/migration.rs`) — mais seulement
    /// si les colonnes existent (Amendement 2026-12-26, `FR-10`) : `up` a pu être enregistré
    /// sans colonnes quand l'extension était indisponible.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        if !colonnes_embedding_posees(db).await? {
            return Ok(());
        }
        crate::embedding::migration::drop_embedding_columns(db, "miryad_feeds_entries").await
    }
}

/// Les sept colonnes de la crate sont-elles déjà posées sur `miryad_feeds_entries` ? Sonde SQL
/// brute du catalogue (`pg_attribute`, table résolue par le `search_path` courant) —
/// `SchemaManager::has_column` n'est pas utilisable en build consommateur : la feature
/// `sqlx-postgres` de `sea-orm-migration` n'est activée que par les dev-dependencies de cette
/// crate (commentaire de `Cargo.toml`).
async fn colonnes_embedding_posees<C: ConnectionTrait>(db: &C) -> Result<bool, DbErr> {
    let row = db
        .query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "SELECT 1 AS presente FROM pg_attribute \
             WHERE attrelid = to_regclass('miryad_feeds_entries') AND attname = 'embedding' \
               AND NOT attisdropped"
                .to_owned(),
        ))
        .await?;
    Ok(row.is_some())
}

#[cfg(test)]
mod tests {
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::Statement;
    use sea_orm_migration::prelude::*;

    /// Nom de la table des entrées, sous sa forme de sonde SQL.
    const ENTRIES_TABLE: &str = "miryad_feeds_entries";

    /// Base SQLite en mémoire migrée des flux (une seule connexion, patron `./migration.rs` :
    /// sinon chaque connexion du pool verrait sa propre base mémoire), portant une entrée.
    async fn base_sqlite_migree_des_flux() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        let manager = SchemaManager::new(&db);
        for migration in crate::feeds::migration::migrations() {
            migration
                .up(&manager)
                .await
                .expect("les migrations des flux s'appliquent sur SQLite");
        }
        db.execute_unprepared(&format!(
            "INSERT INTO {ENTRIES_TABLE} (feed_id, identity, fetched_at, title, summary, content, author) \
             VALUES (1, 'urn:uuid:v2-sqlite', '2026-11-30T00:00:00Z', 'Titre', '<p>Résumé</p>', '<p>Contenu</p>', 'Auteure')"
        ))
        .await
        .expect("l'entrée se pose");
        db
    }

    /// Les colonnes de `miryad_feeds_entries` dans l'ordre de pose (`pragma_table_info`).
    async fn colonnes_sqlite(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!("SELECT name FROM pragma_table_info('{ENTRIES_TABLE}') ORDER BY cid"),
            ))
            .await
            .expect("la sonde pragma_table_info réussit");
        rows.iter()
            .map(|row| row.try_get::<String>("", "name").expect("name est une chaîne"))
            .collect()
    }

    /// Scenario « le registre rend une entrée nommée » (`Must` : exactement une migration
    /// `m20261130_000001_add_feed_entry_embedding`) : lecture du nom, sans base.
    #[test]
    fn le_registre_rend_une_entree_nommee() {
        let entries = super::migrations();
        assert_eq!(
            entries.len(),
            1,
            "migrations() doit rendre exactement une entrée (`Must` de ./vector_migration.sdd)"
        );
        let entry = entries.first().expect("une entrée au moins");
        assert_eq!(
            entry.name(),
            "m20261130_000001_add_feed_entry_embedding",
            "le nom de l'entrée est celui du contrat"
        );
    }

    /// Scenario « sur SQLite la migration ne fait rien » : base migrée des flux portant une
    /// entrée, `up` puis `down` réussissent et la table est inchangée (mêmes colonnes, entrée
    /// toujours là).
    #[tokio::test]
    async fn sur_sqlite_la_migration_ne_fait_rien() {
        let db = base_sqlite_migree_des_flux().await;
        let avant = colonnes_sqlite(&db).await;
        assert!(
            avant.contains(&"title".to_string())
                && avant.contains(&"summary".to_string())
                && avant.contains(&"content".to_string()),
            "la table des entrées est bien migrée des flux : {avant:?}"
        );
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit et ne fait rien sur SQLite");
        super::Migration
            .down(&manager)
            .await
            .expect("down réussit et ne fait rien sur SQLite");
        assert_eq!(
            colonnes_sqlite(&db).await,
            avant,
            "les colonnes de la table sont inchangées"
        );
        let row = db
            .query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT identity FROM {ENTRIES_TABLE} WHERE feed_id = 1 \
                     AND identity = 'urn:uuid:v2-sqlite'"
                ),
            ))
            .await
            .expect("la sonde de l'entrée réussit");
        assert!(row.is_some(), "l'entrée est intacte");
    }

    /// Tests exigeant PostgreSQL : convention de `../embedding/test_support.sdd`, chaque test
    /// son propre schéma (`pg_db`), filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use crate::embedding::test_support::pg_db;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use sea_orm_migration::prelude::*;

        /// Nom de la table des entrées, sous sa forme de sonde SQL.
        const ENTRIES_TABLE: &str = "miryad_feeds_entries";

        /// Nom du déclencheur et de la fonction posés par le helper d'`embedding` pour cette
        /// table (`../embedding/migration.rs` : préfixe `miryad_embedding_` + nom de table).
        const TRIGGER: &str = "miryad_embedding_miryad_feeds_entries";

        /// Les sept colonnes de la crate, dans l'ordre de nom (comparaison triée).
        const COLONNES_CRATE: [&str; 7] = [
            "embedded_at",
            "embedding",
            "embedding_attempts",
            "embedding_claimed_until",
            "embedding_model",
            "embedding_revision",
            "embedding_stale",
        ];

        /// Sur le banc, les migrations des flux appliquées (`./migration.rs`), la table des
        /// entrées portant une entrée.
        async fn entrees_portant_une_entree() -> DatabaseConnection {
            let db = pg_db().await;
            let manager = SchemaManager::new(&db);
            for migration in crate::feeds::migration::migrations() {
                migration
                    .up(&manager)
                    .await
                    .expect("les migrations des flux s'appliquent sur le banc");
            }
            db.execute_unprepared(&format!(
                "INSERT INTO {ENTRIES_TABLE} (feed_id, identity, fetched_at, title, summary, content, author) \
                 VALUES (1, 'urn:uuid:v2-banc', '2026-11-30T00:00:00Z', 'Titre', '<p>Résumé</p>', '<p>Contenu</p>', 'Auteure')"
            ))
            .await
            .expect("l'entrée se pose");
            db
        }

        /// Les colonnes de la crate présentes sur `miryad_feeds_entries` dans le schéma courant
        /// (filtre `current_schema()`, patron des sondes de `../embedding/migration.rs`).
        async fn colonnes_crate(db: &DatabaseConnection) -> Vec<String> {
            let rows = db
                .query_all_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT column_name FROM information_schema.columns \
                         WHERE table_schema = current_schema() AND table_name = '{ENTRIES_TABLE}' \
                         AND column_name IN \
                           ('embedding', 'embedding_model', 'embedded_at', 'embedding_revision', \
                            'embedding_stale', 'embedding_attempts', 'embedding_claimed_until') \
                         ORDER BY column_name"
                    ),
                ))
                .await
                .expect("la sonde information_schema.columns réussit");
            rows.iter()
                .map(|row| {
                    row.try_get::<String>("", "column_name")
                        .expect("column_name est une chaîne")
                })
                .collect()
        }

        /// Le déclencheur du helper d'`embedding` existe-t-il sur la table du schéma courant ?
        async fn declencheur_present(db: &DatabaseConnection) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT tg.tgname FROM pg_trigger tg \
                     JOIN pg_class c ON c.oid = tg.tgrelid \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = current_schema() AND tg.tgname = '{TRIGGER}' \
                     AND NOT tg.tgisinternal"
                ),
            ))
            .await
            .expect("la sonde pg_trigger réussit")
            .is_some()
        }

        /// La révision de suivi de l'entrée posée.
        async fn revision(db: &DatabaseConnection) -> i64 {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!("SELECT embedding_revision AS revision FROM {ENTRIES_TABLE} WHERE feed_id = 1"),
                ))
                .await
                .expect("la sonde de révision réussit")
                .expect("l'entrée existe");
            row.try_get::<i64>("", "revision").expect("revision est un int8")
        }

        /// Scenario « sur PostgreSQL la table devient vectorisable » : `up` pose les sept
        /// colonnes et le déclencheur ; la modification de `content` avance la révision, celle
        /// de `author` ne fait plus rien ; `down` défait colonnes et déclencheur.
        /// Banc : `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn sur_postgresql_la_table_devient_vectorisable() {
            let db = entrees_portant_une_entree().await;
            let manager = SchemaManager::new(&db);
            super::super::Migration
                .up(&manager)
                .await
                .expect("up réussit sur le banc");
            assert_eq!(
                colonnes_crate(&db).await,
                COLONNES_CRATE,
                "les sept colonnes de la crate sont posées"
            );
            assert!(
                declencheur_present(&db).await,
                "le déclencheur du helper d'embedding est posé"
            );
            assert_eq!(revision(&db).await, 0, "la révision de départ est 0");

            db.execute_unprepared(&format!(
                "UPDATE {ENTRIES_TABLE} SET content = '<p>Contenu modifié</p>' WHERE feed_id = 1"
            ))
            .await
            .expect("la modification du contenu réussit");
            assert_eq!(
                revision(&db).await,
                1,
                "le contenu, colonne source, avance la révision"
            );

            db.execute_unprepared(&format!(
                "UPDATE {ENTRIES_TABLE} SET author = 'Autre autrice' WHERE feed_id = 1"
            ))
            .await
            .expect("la modification de l'auteur réussit");
            assert_eq!(
                revision(&db).await,
                1,
                "`author` n'est pas une colonne source : plus rien n'avance"
            );

            super::super::Migration
                .down(&manager)
                .await
                .expect("down réussit sur le banc");
            assert!(
                colonnes_crate(&db).await.is_empty(),
                "les sept colonnes sont parties"
            );
            assert!(!declencheur_present(&db).await, "le déclencheur est parti");
        }

        /// Versions inscrites au tracking dédié (`seaql_migrations_miryad_core`), en ordre
        /// croissant — la sonde du `up` du migrateur central sur la base sans extension.
        async fn versions_tracking(db: &DatabaseConnection) -> Vec<String> {
            let rows = db
                .query_all_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT version FROM seaql_migrations_miryad_core ORDER BY version ASC".to_owned(),
                ))
                .await
                .expect("la sonde du tracking dédié réussit");
            rows.iter()
                .map(|row| {
                    row.try_get::<String>("", "version")
                        .expect("version est une chaîne")
                })
                .collect()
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

        /// Scenario (Amendement 2026-12-26, `FR-10`) — base du banc SANS `vector`, rôle
        /// ordinaire : le migrateur central réussit, la migration de vectorisation est
        /// enregistrée au tracking dédié sans qu'aucune colonne de la crate ne soit posée, et
        /// son `down` ne retire rien.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL et MIRYAD_TEST_PG_NOVECTOR_URL)"]
        async fn le_migrateur_central_reussit_sur_une_base_sans_vector() {
            let db = base_sans_extension().await;
            crate::migration::Migrator::up(&db, None)
                .await
                .expect("le migrateur central réussit sur une base sans l'extension vector");
            assert!(
                versions_tracking(&db)
                    .await
                    .contains(&"m20261130_000001_add_feed_entry_embedding".to_string()),
                "la migration de vectorisation est enregistrée au tracking dédié"
            );
            assert!(
                colonnes_crate(&db).await.is_empty(),
                "aucune colonne de la crate n'est posée sans l'extension"
            );
            let manager = SchemaManager::new(&db);
            super::super::Migration
                .down(&manager)
                .await
                .expect("down réussit sur une base sans l'extension vector");
            assert!(
                colonnes_crate(&db).await.is_empty(),
                "le down ne retire rien : aucune colonne n'apparaît ni ne disparaît"
            );
        }
    }
}
