//! `up_locked` — la montée des migrations sérialisée entre réplicas
//! (`src/migration/lock.sdd`, issue miryad-org/miryad-core#142).
//!
//! Sur une base PostgreSQL vierge, deux réplicas qui jouent `MigratorTrait::up` ensemble se
//! disputent la création de la table de suivi : `sea_orm_migration` émet
//! `CREATE TABLE IF NOT EXISTS` sans verrou, non atomique sous PostgreSQL — le perdant viole
//! `pg_type_typname_nsp_index` et sort. [`up_locked`] sérialise la montée : un verrou
//! consultatif PostgreSQL (`pg_advisory_xact_lock`) est pris avant `up` et relâché après. Il est
//! générique sur le `MigratorTrait`, pour que l'application consommatrice l'applique aussi à son
//! propre migrateur (table de suivi propre, exposée à la même course). Sans PostgreSQL (SQLite,
//! tests), c'est `up` sans verrou.
//!
//! **Taille du pool** : le pool de l'application doit offrir au moins **deux** connexions — une
//! tient le verrou (la transaction du verrou), `up` en emprunte une autre (jamais la transaction
//! du verrou). Un pool d'une seule connexion échoue sur l'expiration d'acquisition de sqlx ; il
//! ne reste pas bloqué indéfiniment.
//!
//! Le verrou est lié à la transaction (`pg_advisory_xact_lock`) : une connexion perdue ou un
//! processus tué libère le verrou côté PostgreSQL ; aucune table n'est écrite. `lock_timeout` est
//! toujours posé (`300s`) : on n'attend jamais le verrou sans borne.

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseBackend;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::Statement;
use sea_orm::TransactionTrait;
use sea_orm::Value;
use sea_orm_migration::MigratorTrait;

/// Clé du verrou consultatif : les huit premiers octets (big-endian) du SHA-256 de la chaîne
/// `miryad_core_migrations`, lus comme `i64`. Valeur figée, vérifiée par le test « la clé est
/// stable » (`./lock.sdd`, `Scenario`). `pub(crate)` : interne à la crate, jamais exposée.
pub(crate) const LOCK_KEY: i64 = 8_509_039_999_611_156_421;

/// Bornage de l'acquisition du verrou : `lock_timeout` est toujours posé, on n'attend jamais le
/// verrou sans borne (`./lock.sdd`, `Must not`). Posé dans la transaction du verrou (`SET LOCAL`).
const LOCK_TIMEOUT_SQL: &str = "SET LOCAL lock_timeout = '300s'";
/// Prise du verrou : verrou consultatif **transactionnel** PostgreSQL, **bloquant** — un réplica
/// attend que l'autre ait fini. Lié à la transaction : libéré par la validation, l'annulation ou
/// la perte de connexion ; aucune table n'est écrite (`./lock.sdd`, `Must`).
const ADVISORY_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock($1)";

/// Montée des migrations `M` sérialisée entre réplicas (`./lock.sdd`).
///
/// Sous PostgreSQL, ouvre une transaction, y pose `lock_timeout`, prend le verrou consultatif
/// [`LOCK_KEY`] (bloquant, borné par `lock_timeout`), puis applique `M::up(db, steps)` sur `db`
/// (une autre connexion du pool, jamais la transaction du verrou) et valide la transaction (le
/// verrou est libéré par la fin de la transaction). Sous tout autre backend (SQLite, MySQL),
/// `M::up(db, steps)` directement, sans transaction ni verrou.
///
/// **Le pool de l'application doit offrir au moins deux connexions** : une tient le verrou, `up`
/// en emprunte une autre. Un pool d'une seule connexion échoue sur l'expiration d'acquisition de
/// sqlx, il ne reste pas bloqué indéfiniment.
///
/// # Errors
///
/// `DbErr` : celle de `M::up` telle quelle, ou celle de l'ouverture de la transaction, de la
/// prise du verrou (y compris l'expiration de `lock_timeout`) ou de la validation. Rien n'est
/// converti en code `MRD-*` : le contrat des erreurs de migration reste celui de `./mod.sdd`
/// (`DbErr` brut).
pub async fn up_locked<M: MigratorTrait>(db: &DatabaseConnection, steps: Option<u32>) -> Result<(), DbErr> {
    let backend = db.get_database_backend();
    if backend != DatabaseBackend::Postgres {
        // SQLite, MySQL : ni verrou ni transaction — `up` directement (`./lock.sdd`, `Must`).
        return M::up(db, steps).await;
    }
    // Une transaction tenue sur une connexion du pool porte le verrou ; `up` emprunte une autre
    // connexion du pool (jamais la transaction du verrou). Le pool doit donc offrir au moins deux
    // connexions (bloc `//!` de ce fichier).
    let txn = db.begin().await?;
    txn.execute_raw(Statement::from_string(backend, LOCK_TIMEOUT_SQL))
        .await?;
    txn.query_one_raw(Statement::from_sql_and_values(
        backend,
        ADVISORY_LOCK_SQL,
        [Value::from(LOCK_KEY)],
    ))
    .await?;
    tracing::debug!("migration lock: acquired");
    match M::up(db, steps).await {
        Ok(()) => {
            // La validation libère le verrou : il est lié à la transaction (`xact`).
            txn.commit().await?;
            tracing::debug!("migration lock: released");
            Ok(())
        }
        Err(error) => {
            // `up` a échoué : on annule la transaction (le verrou est libéré) et on rend l'erreur
            // de `up` telle quelle (`./lock.sdd`, `Must`).
            let _rollback = txn.rollback().await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{LOCK_KEY, up_locked};
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm_migration::prelude::*;
    use sha2::{Digest, Sha256};
    use std::time::Duration;

    use crate::migration::Migrator;

    /// Variable d'environnement portant l'URL PostgreSQL du banc (jamais affichée : elle porte un
    /// mot de passe).
    fn pg_url() -> Option<String> {
        std::env::var("MIRYAD_TEST_PG_URL")
            .ok()
            .filter(|valeur| !valeur.is_empty())
    }

    /// Versions de la table de tracking dédiée `seaql_migrations_miryad_core`, en ordre ascendant.
    async fn tracking_versions(db: &DatabaseConnection) -> Vec<String> {
        Migrator::get_migration_models(db)
            .await
            .expect("la table de tracking dédiée est lisible")
            .into_iter()
            .map(|model| model.version)
            .collect()
    }

    /// Scenario « sans PostgreSQL, `up_locked` équivaut à up » : sur SQLite mémoire vierge, deux
    /// appels à `up_locked` rendent `Ok(())` et les migrations sont appliquées une seule fois
    /// (table de suivi identique après le second appel, chaque migration enregistrée exactement
    /// une fois).
    #[tokio::test]
    async fn sans_postgres_up_locked_equivaut_a_up() {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("base SQLite mémoire de test");
        let nb_registrees = Migrator::get_migration_files().len();
        up_locked::<Migrator>(&db, None)
            .await
            .expect("premier appel : Ok(())");
        let apres_premier = tracking_versions(&db).await;
        up_locked::<Migrator>(&db, None)
            .await
            .expect("second appel : Ok(())");
        let apres_second = tracking_versions(&db).await;
        assert_eq!(
            apres_premier, apres_second,
            "le second appel ne change rien : les migrations sont appliquées une seule fois"
        );
        assert_eq!(
            apres_second.len(),
            nb_registrees,
            "toutes les migrations enregistrées sont appliquées"
        );
        let mut distinct = apres_second.clone();
        distinct.sort();
        let nb = distinct.len();
        distinct.dedup();
        assert_eq!(
            distinct.len(),
            nb,
            "chaque migration enregistrée exactement une fois"
        );
    }

    /// Scenario « la clé est stable » : les huit premiers octets (big-endian) du SHA-256 de la
    /// chaîne `miryad_core_migrations`, lus comme `i64`, valent [`LOCK_KEY`] (valeur littérale
    /// figée dans le test).
    #[test]
    fn la_cle_est_stable() {
        let mut digest = Sha256::new();
        digest.update(b"miryad_core_migrations");
        let hash = digest.finalize();
        let octets: [u8; 32] = hash.into();
        let (tete, _suite) = octets.split_at(8);
        let cle: [u8; 8] = tete.try_into().expect("huit premiers octets du condensé");
        assert_eq!(
            i64::from_be_bytes(cle),
            LOCK_KEY,
            "LOCK_KEY est bien les huit premiers octets du SHA-256 de la clé, en i64 big-endian"
        );
    }

    // ── Scénarios contre PostgreSQL réel (`#[ignore]`, banc `crate::test_pg`) ──────────────

    /// Migration de test dont l'`up` échoue toujours (Scenario « l'erreur de up est rendue et le
    /// verrou est libéré »).
    struct FailingMigration;

    impl MigrationName for FailingMigration {
        fn name(&self) -> &'static str {
            "failing_test_migration"
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for FailingMigration {
        async fn up(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
            Err(DbErr::Custom("migration de test en échec".to_owned()))
        }

        async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
            Ok(())
        }
    }

    /// `MigratorTrait` de test dont la seule migration échoue en `up`.
    struct FailingMigrator;

    impl MigratorTrait for FailingMigrator {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![Box::new(FailingMigration)]
        }
    }

    /// Scenario « deux montées simultanées sur une base PostgreSQL vierge réussissent toutes
    /// deux » : sur un schéma PostgreSQL neuf et vierge (pool d'au moins quatre connexions), deux
    /// tâches appellent ensemble `up_locked::<Migrator>` ; dix essais, schéma recréé à chaque
    /// essai ; les deux appels rendent `Ok(())` à chaque essai et la table de suivi porte chaque
    /// migration une seule fois.
    ///
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --lib migration::lock -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn deux_montees_simultanees_reussissent_sur_postgres() {
        let Some(_url) = pg_url() else { return };
        let nb_registrees = Migrator::get_migration_files().len();
        for essai in 0..10 {
            // Schéma PostgreSQL neuf et vierge à chaque essai (`crate::test_pg`), pool par défaut
            // (dix connexions, soit au moins les quatre exigées par le Scenario).
            let db = crate::test_pg::test_db_bare().await;
            let db_a = db.clone();
            let db_b = db.clone();
            let (premier, second) = tokio::join!(
                up_locked::<Migrator>(&db_a, None),
                up_locked::<Migrator>(&db_b, None),
            );
            premier.expect("première montée simultanée : Ok(())");
            second.expect("seconde montée simultanée : Ok(())");
            let versions = tracking_versions(&db).await;
            assert_eq!(
                versions.len(),
                nb_registrees,
                "essai {essai} : toutes les migrations sont appliquées"
            );
            let mut distinct = versions.clone();
            distinct.sort();
            let nb = distinct.len();
            distinct.dedup();
            assert_eq!(
                distinct.len(),
                nb,
                "essai {essai} : la table de suivi porte chaque migration une seule fois"
            );
        }
    }

    /// Scenario « l'erreur de up est rendue et le verrou est libéré » : sur PostgreSQL, un
    /// `MigratorTrait` de test dont la seule migration échoue en `up` ; deux appels à `up_locked`
    /// rendent `Err(DbErr)` (le second n'attend pas le verrou : il est libéré par l'annulation de
    /// la transaction du premier) et aucun appel ne dépasse quelques secondes.
    ///
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn l_erreur_de_up_est_rendue_et_le_verrou_est_libere() {
        let Some(_url) = pg_url() else { return };
        let db = crate::test_pg::test_db_bare().await;
        // Borne generous : la migration échoue immédiatement et le verrou est relâché par
        // l'annulation ; seule une non-libération du verrou ferait attendre `lock_timeout`
        // (300 s) et donc dépasser cette borne.
        let borne = Duration::from_secs(30);
        let premier = tokio::time::timeout(borne, up_locked::<FailingMigrator>(&db, None))
            .await
            .expect("le premier appel ne dépasse pas la borne : le verrou bloque");
        assert!(
            premier.is_err(),
            "la migration échoue : up_locked doit rendre Err"
        );
        let second = tokio::time::timeout(borne, up_locked::<FailingMigrator>(&db, None))
            .await
            .expect("le second appel n'attend pas le verrou : il est libéré par le premier");
        assert!(second.is_err(), "la migration échoue : up_locked doit rendre Err");
    }
}
