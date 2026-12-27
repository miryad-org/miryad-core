//! Migration de vectorisation des Memory (`./vector_migration.sdd`, DSD `miryad-core/memoire-semantique`,
//! `FR-3`, `DEC-3`) : `m20261204_000001_add_lymaille_memory_embedding` rend
//! `miryad_lymaille_memories` vectorisable, sans réécrire les migrations de `lymaille`.
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm::ConnectionTrait;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::Statement;
use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` du contrat (`./vector_migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`vector_migration`).
const NAME: &str = "m20261204_000001_add_lymaille_memory_embedding";

/// Table des Memory, nom complet (`../migration.sdd`).
const MEMORIES_TABLE: &str = "miryad_lymaille_memories";

/// Migrations du module à chaîner en toute fin de la liste centrale (`/src/migration/mod.sdd`,
/// amendement 2026-12-03) : une seule entrée, précédent `crate::feeds::vector_migrations`.
#[must_use]
pub(crate) fn vector_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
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
    /// Sur base non PostgreSQL, ne fait rien et réussit (`Must`). Sur PostgreSQL : `memory` passe
    /// de `json` à `jsonb` (le déclencheur d'`add_embedding_columns` exige `IS DISTINCT FROM`),
    /// puis `vector_id` (clé entière, `BIGSERIAL UNIQUE`), puis `ensure_embedding_columns`
    /// (Amendement 2026-12-26, `FR-10`) — les étapes 1 et 2 s'appliquent toujours, `pgvector` ou
    /// non ; une extension indisponible ne fait pas échouer `up`.
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        db.execute_unprepared(&format!(
            "ALTER TABLE {MEMORIES_TABLE} ALTER COLUMN memory TYPE jsonb USING memory::jsonb"
        ))
        .await?;
        db.execute_unprepared(&format!(
            "ALTER TABLE {MEMORIES_TABLE} ADD COLUMN vector_id BIGSERIAL UNIQUE"
        ))
        .await?;
        crate::embedding::migration::ensure_embedding_columns(db, MEMORIES_TABLE, &["memory"])
            .await
            .map(|_| ())
    }

    /// Symétrique d'`up` : ne fait rien et réussit hors PostgreSQL ; sur PostgreSQL, défait les
    /// colonnes d'embedding — seulement si elles existent (Amendement 2026-12-26, `FR-10` :
    /// `up` a pu être enregistré sans colonnes quand l'extension était indisponible) — puis
    /// `vector_id`, puis rend `memory` en `json`.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        if colonnes_embedding_posees(db).await? {
            crate::embedding::migration::drop_embedding_columns(db, MEMORIES_TABLE).await?;
        }
        db.execute_unprepared(&format!("ALTER TABLE {MEMORIES_TABLE} DROP COLUMN vector_id"))
            .await?;
        db.execute_unprepared(&format!(
            "ALTER TABLE {MEMORIES_TABLE} ALTER COLUMN memory TYPE json USING memory::json"
        ))
        .await?;
        Ok(())
    }
}

/// Les sept colonnes de la crate sont-elles déjà posées sur `miryad_lymaille_memories` ? Sonde
/// SQL brute du catalogue (`pg_attribute`, table résolue par le `search_path` courant) —
/// `SchemaManager::has_column` n'est pas utilisable en build consommateur : la feature
/// `sqlx-postgres` de `sea-orm-migration` n'est activée que par les dev-dependencies de cette
/// crate (commentaire de `Cargo.toml`).
async fn colonnes_embedding_posees<C: ConnectionTrait>(db: &C) -> Result<bool, DbErr> {
    let row = db
        .query_one_raw(Statement::from_string(
            db.get_database_backend(),
            format!(
                "SELECT 1 AS presente FROM pg_attribute \
                 WHERE attrelid = to_regclass('{MEMORIES_TABLE}') AND attname = 'embedding' \
                   AND NOT attisdropped"
            ),
        ))
        .await?;
    Ok(row.is_some())
}

#[cfg(test)]
mod tests {
    use super::{MEMORIES_TABLE, NAME};
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::Statement;
    use sea_orm_migration::prelude::*;

    /// Entrée de migration inscrite au registre du module `lymaille`, par son nom.
    fn entree_du_registre() -> Box<dyn MigrationTrait> {
        super::vector_migrations()
            .into_iter()
            .find(|entree| entree.name() == NAME)
            .expect("la migration de vectorisation des Memory est inscrite à son registre")
    }

    /// Base SQLite en mémoire, une seule connexion, migrée par toutes les migrations du module
    /// `lymaille` (patron de `../../feeds/vector_migration.rs`).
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

    /// Les colonnes de `miryad_lymaille_memories` dans l'ordre de pose (`pragma_table_info`).
    async fn colonnes_sqlite(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!("SELECT name FROM pragma_table_info('{MEMORIES_TABLE}') ORDER BY cid"),
            ))
            .await
            .expect("la sonde pragma_table_info réussit");
        rows.iter()
            .map(|row| row.try_get::<String>("", "name").expect("name est une chaîne"))
            .collect()
    }

    /// Scenario « sans PostgreSQL rien ne change » : base SQLite migrée, `up` puis `down` de
    /// l'entrée du registre réussissent sans modifier le schéma.
    #[tokio::test]
    async fn sans_postgresql_rien_ne_change() {
        let db = base_sqlite_migree().await;
        let avant = colonnes_sqlite(&db).await;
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
            colonnes_sqlite(&db).await,
            avant,
            "le schéma de la table des Memory est inchangé sur SQLite"
        );
    }

    /// Tests exigeant PostgreSQL : convention de `../../embedding/test_support.sdd`, chaque test
    /// son propre schéma (`pg_db`), filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::{MEMORIES_TABLE, entree_du_registre};
        use crate::embedding::test_support::pg_db;
        use crate::lymaille::store::memory::SeaMemoryStore;
        use ::lymaille::Memory;
        use ::lymaille::MemoryScope;
        use ::lymaille::MemoryStore as _;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use sea_orm_migration::prelude::*;

        /// Les colonnes d'embedding de la crate présentes sur la table des Memory, dans le schéma
        /// courant (filtre `current_schema()`, patron de `../../feeds/vector_migration.rs`).
        async fn colonnes_embedding(db: &DatabaseConnection) -> i64 {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT COUNT(*) AS n FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = '{MEMORIES_TABLE}' \
                     AND column_name IN \
                       ('embedding', 'embedding_model', 'embedded_at', 'embedding_revision', \
                        'embedding_stale', 'embedding_attempts', 'embedding_claimed_until')"
                ),
            ))
            .await
            .expect("la sonde information_schema.columns réussit")
            .expect("la sonde rend une ligne")
            .try_get::<i64>("", "n")
            .expect("n est un entier")
        }

        /// Sonde d'une ligne : `vector_id`, `embedding_stale` et `embedding_revision` de la Memory
        /// de `memory_id` donné.
        async fn sonde(db: &DatabaseConnection, memory_id: &str) -> (i64, bool, i64) {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT vector_id, embedding_stale, embedding_revision \
                         FROM {MEMORIES_TABLE} WHERE memory_id = '{memory_id}'"
                    ),
                ))
                .await
                .expect("la sonde de la Memory réussit")
                .expect("la Memory existe");
            (
                row.try_get::<i64>("", "vector_id")
                    .expect("vector_id est renseigné"),
                row.try_get::<bool>("", "embedding_stale")
                    .expect("embedding_stale est un booléen"),
                row.try_get::<i64>("", "embedding_revision")
                    .expect("embedding_revision est un entier"),
            )
        }

        /// Scenario « la table devient vectorisable sous PostgreSQL » : une Memory écrite avant la
        /// migration ; `up` pose `vector_id` (renseigné, unique) et les colonnes d'embedding ; la
        /// modification de la Memory la marque à revectoriser ; le store la relit à l'identique.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_table_devient_vectorisable_sous_postgresql() {
            let db = pg_db().await;
            let manager = SchemaManager::new(&db);
            // Migrations du module `lymaille` antérieures à la nôtre (aucune clé étrangère entre
            // elles : le registre s'applique sans les autres migrations de l'hôte).
            for migration in crate::lymaille::migration::migrations() {
                migration
                    .up(&manager)
                    .await
                    .expect("les migrations lymaille antérieures s'appliquent sur le banc");
            }
            let store = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let scope = MemoryScope::shared("alpha");
            store
                .put(
                    &scope,
                    &Memory::new("a", "titre a", "corps a").expect("une Memory valide"),
                )
                .await
                .expect("la Memory d'avant migration s'écrit");

            entree_du_registre()
                .up(&manager)
                .await
                .expect("up réussit sur le banc");

            assert_eq!(
                colonnes_embedding(&db).await,
                7,
                "les sept colonnes d'embedding sont posées"
            );
            let (vector_id, _, revision) = sonde(&db, "a").await;
            assert!(vector_id > 0, "vector_id est renseigné : {vector_id}");
            assert_eq!(revision, 0, "la révision de départ est 0");

            store
                .put(
                    &scope,
                    &Memory::new("b", "titre b", "corps b").expect("une Memory valide"),
                )
                .await
                .expect("la seconde Memory s'écrit");
            let (vector_id_b, _, _) = sonde(&db, "b").await;
            assert_ne!(vector_id, vector_id_b, "vector_id est unique");

            db.execute_unprepared(&format!(
                "UPDATE {MEMORIES_TABLE} SET embedding_stale = false WHERE memory_id = 'a'"
            ))
            .await
            .expect("la remise à jour de l'état de revectorisation réussit");
            store
                .put(
                    &scope,
                    &Memory::new("a", "titre a", "corps modifié").expect("une Memory valide"),
                )
                .await
                .expect("la modification de la Memory s'écrit");
            let (_, stale, revision) = sonde(&db, "a").await;
            assert!(stale, "la Memory modifiée est marquée à revectoriser");
            assert_eq!(revision, 1, "la révision avance après la modification");

            let relue = store
                .get(&scope, "a")
                .await
                .expect("la relecture réussit")
                .expect("la Memory existe");
            assert_eq!(relue.title(), "titre a", "le titre est relu à l'identique");
            assert_eq!(relue.body(), "corps modifié", "le corps est relu à l'identique");
        }

        /// La colonne `vector_id` est-elle posée sur la table des Memory du schéma courant ?
        async fn vector_id_present(db: &DatabaseConnection) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = '{MEMORIES_TABLE}' \
                     AND column_name = 'vector_id'"
                ),
            ))
            .await
            .expect("la sonde information_schema.columns réussit")
            .is_some()
        }

        /// Le type SQL de la colonne `memory` (`udt_name` : `json` ou `jsonb`).
        async fn type_de_memoire(db: &DatabaseConnection) -> String {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT udt_name FROM information_schema.columns \
                         WHERE table_schema = current_schema() AND table_name = '{MEMORIES_TABLE}' \
                         AND column_name = 'memory'"
                    ),
                ))
                .await
                .expect("la sonde information_schema.columns réussit")
                .expect("la colonne memory existe");
            row.try_get::<String>("", "udt_name")
                .expect("udt_name est une chaîne")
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
        /// ordinaire : `up` réussit quand même — `memory` passe en `jsonb` et `vector_id` est
        /// posé (étapes 1 et 2 s'appliquent toujours), sans aucune colonne d'embedding ;
        /// `down` réussit et retire `vector_id`, rend `memory` en `json`, la Memory étant
        /// intacte.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL et MIRYAD_TEST_PG_NOVECTOR_URL)"]
        async fn la_migration_reussit_sur_une_base_sans_vector() {
            let db = base_sans_extension().await;
            let manager = SchemaManager::new(&db);
            for migration in crate::lymaille::migration::migrations() {
                migration
                    .up(&manager)
                    .await
                    .expect("les migrations lymaille s'appliquent sur une base sans vector");
            }
            let store = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let scope = MemoryScope::shared("alpha");
            store
                .put(
                    &scope,
                    &Memory::new("a", "titre a", "corps a").expect("une Memory valide"),
                )
                .await
                .expect("la Memory d'avant migration s'écrit");

            entree_du_registre()
                .up(&manager)
                .await
                .expect("up réussit sur une base sans l'extension vector");
            assert_eq!(
                colonnes_embedding(&db).await,
                0,
                "aucune colonne d'embedding n'est posée sans l'extension"
            );
            assert!(
                vector_id_present(&db).await,
                "vector_id est posé : l'étape 2 s'applique toujours"
            );
            assert_eq!(
                type_de_memoire(&db).await,
                "jsonb",
                "memory est passé en jsonb : l'étape 1 s'applique toujours"
            );

            entree_du_registre()
                .down(&manager)
                .await
                .expect("down réussit sur une base sans l'extension vector");
            assert_eq!(
                colonnes_embedding(&db).await,
                0,
                "toujours aucune colonne d'embedding"
            );
            assert!(!vector_id_present(&db).await, "vector_id est retiré");
            assert_eq!(type_de_memoire(&db).await, "json", "memory est revenue en json");
            let relue = store
                .get(&scope, "a")
                .await
                .expect("la relecture réussit")
                .expect("la Memory existe");
            assert_eq!(relue.title(), "titre a", "la Memory est intacte");
        }
    }
}
