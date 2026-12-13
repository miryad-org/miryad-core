//! Les tableaux suivent la suppression de leur propriétaire
//! (`./owner_migration.sdd`, issue #121) : `m20261212_000002_dashboards_owner_fk`.
//!
//! `miryad_dashboards.owner_id` n'a pas de clé étrangère, les tableaux d'un utilisateur supprimé
//! restent. La crate ne supprime pas d'utilisateur elle-même : la cascade en base couvre toutes
//! les voies de suppression de l'hôte.

use sea_orm::ConnectionTrait;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` du contrat (`./owner_migration.sdd` `Must`).
const NAME: &str = "m20261212_000002_dashboards_owner_fk";

/// Migration du module à chaîner en toute fin de la liste centrale
/// (`/src/migration/mod.sdd`, amendement du 2026-12-12) : une seule entrée, après
/// `crate::lymaille::store::agent_migrations`.
#[must_use]
pub(crate) fn owner_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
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
    /// Sous PostgreSQL : (1) **supprime** les lignes de `miryad_dashboards` dont `owner_id` ne
    /// désigne aucun `miryad_users.id` ; (2) pose la clé étrangère
    /// `fk_miryad_dashboards_owner` (`owner_id` → `miryad_users.id`, `ON DELETE CASCADE`). Sur un
    /// autre backend — SQLite n'est pas un hôte supporté et ne sait pas ajouter une clé
    /// étrangère — ne fait rien et réussit (`Must`).
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        db.execute_unprepared(
            "DELETE FROM miryad_dashboards \
             WHERE NOT EXISTS (SELECT 1 FROM miryad_users u WHERE u.id = miryad_dashboards.owner_id)",
        )
        .await?;
        db.execute_unprepared(
            "ALTER TABLE miryad_dashboards \
             ADD CONSTRAINT fk_miryad_dashboards_owner FOREIGN KEY (owner_id) \
             REFERENCES miryad_users(id) ON DELETE CASCADE",
        )
        .await?;
        Ok(())
    }

    /// Retire la clé ; les lignes supprimées par `up` ne reviennent pas (`Must`). Même no-op hors
    /// PostgreSQL.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        db.execute_unprepared("ALTER TABLE miryad_dashboards DROP CONSTRAINT fk_miryad_dashboards_owner")
            .await?;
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
        super::owner_migrations()
            .into_iter()
            .find(|entree| entree.name() == NAME)
            .expect("la migration de la clé propriétaire est inscrite à son registre")
    }

    /// Base SQLite en mémoire, une seule connexion, migrée par les migrations du module
    /// `dashboards` (`m20261124_000001_create_dashboards`, motif de
    /// `../lymaille/store/draft_migration.rs`).
    async fn base_sqlite_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        let manager = SchemaManager::new(&db);
        for migration in crate::dashboards::migration::migrations() {
            migration
                .up(&manager)
                .await
                .expect("les migrations dashboards s'appliquent sur SQLite");
        }
        db
    }

    /// Ligne complète à insérer (`body` un JSON vide, horodatages posés par le test — aucun
    /// défaut serveur dans la table, motif de `./migration.rs`).
    async fn inserer_ligne(db: &DatabaseConnection, owner_id: i64, screen: &str, kind: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_dashboards (owner_id, screen, kind, title, body, created_at, updated_at) \
             VALUES ({owner_id}, '{screen}', '{kind}', 'titre', '{{}}', \
             '2026-12-12T00:00:00Z', '2026-12-12T00:00:00Z')"
        ))
        .await
        .expect("ligne de tableau insérée");
    }

    /// Nombre de lignes de `miryad_dashboards` vérifiant `ou` (comptage en entier, lu au type de
    /// la colonne — `i64` sous PostgreSQL, repli `i32` sous SQLite).
    async fn compter(db: &DatabaseConnection, ou: &str) -> i64 {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!("SELECT COUNT(*) AS n FROM miryad_dashboards WHERE {ou}"),
            ))
            .await
            .expect("le comptage réussit");
        let row = rows.first().expect("COUNT(*) rend une ligne");
        row.try_get::<i64>("", "n")
            .or_else(|_| row.try_get::<i32>("", "n").map(i64::from))
            .expect("le comptage est un entier")
    }

    /// Retire la clé étrangère si elle existe (`IF EXISTS`) — simule une table antérieure à la
    /// migration, quel que soit l'état de la chaîne sur le banc.
    async fn retirer_la_cle(db: &DatabaseConnection) {
        db.execute_unprepared(
            "ALTER TABLE miryad_dashboards DROP CONSTRAINT IF EXISTS fk_miryad_dashboards_owner",
        )
        .await
        .expect("la clé est retirée si elle existe");
    }

    /// La clé `fk_miryad_dashboards_owner` est-elle posée ? (sonde `pg_constraint`, restreinte au
    /// schéma courant par `search_path` du pool).
    async fn contrainte_posée(db: &DatabaseConnection) -> bool {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT 1 AS present FROM pg_constraint \
                 WHERE conname = 'fk_miryad_dashboards_owner' \
                 AND conrelid = 'miryad_dashboards'::regclass",
            ))
            .await
            .expect("la sonde pg_constraint réussit");
        !rows.is_empty()
    }

    /// Scenario « `owner_migrations` rend une entrée » : lecture du nom, sans base — test normal.
    #[test]
    fn owner_migrations_rend_une_entree() {
        let entries = super::owner_migrations();
        assert_eq!(
            entries.len(),
            1,
            "owner_migrations() doit rendre exactement une entrée"
        );
        assert_eq!(
            entries.first().expect("une entrée au moins").name(),
            "m20261212_000002_dashboards_owner_fk",
            "le nom de l'entrée est celui du contrat"
        );
    }

    /// Scenario « SQLite n'est pas affecté » : base SQLite migrée par `m20261124_000001`, `up`
    /// puis `down` réussissent et la table est inchangée (la ligne posée demeure).
    #[tokio::test]
    async fn sqlite_n_est_pas_affecte() {
        let db = base_sqlite_migree().await;
        inserer_ligne(&db, 7, "home", "custom").await;
        let manager = SchemaManager::new(&db);
        entree_du_registre()
            .up(&manager)
            .await
            .expect("up réussit et ne fait rien sur SQLite");
        entree_du_registre()
            .down(&manager)
            .await
            .expect("down réussit et ne fait rien sur SQLite");
        assert_eq!(
            compter(&db, "owner_id = 7").await,
            1,
            "la table est inchangée sur SQLite"
        );
    }

    /// Scenario « supprimer l'utilisateur supprime ses tableaux » : PostgreSQL migré, deux
    /// utilisateurs ayant chacun un tableau ; la ligne `miryad_users` du premier est supprimée —
    /// son tableau a disparu (cascade), celui du second reste.
    ///
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --all-features -- --ignored owner_migration`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn supprimer_l_utilisateur_supprime_ses_tableaux() {
        let db = crate::test_pg::test_db().await;
        retirer_la_cle(&db).await;
        entree_du_registre()
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur le banc");
        let alice = crate::users::resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice créé");
        let bob = crate::users::resolve_user(&db, "bob", None)
            .await
            .expect("compte local de bob créé");
        inserer_ligne(&db, i64::from(alice.id), "home", "custom").await;
        inserer_ligne(&db, i64::from(bob.id), "home", "custom").await;
        db.execute_unprepared(&format!("DELETE FROM miryad_users WHERE id = {}", alice.id))
            .await
            .expect("la ligne de miryad_users d'alice est supprimée");
        assert_eq!(
            compter(&db, &format!("owner_id = {}", alice.id)).await,
            0,
            "le tableau d'alice a disparu avec son utilisateur"
        );
        assert_eq!(
            compter(&db, &format!("owner_id = {}", bob.id)).await,
            1,
            "le tableau de bob reste"
        );
    }

    /// Scenario « les orphelins existants sont purgés » : une table posée avec un tableau dont le
    /// propriétaire n'existe pas ; `up` supprime la ligne et pose la clé.
    ///
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn les_orphelins_existants_sont_purges() {
        let db = crate::test_pg::test_db().await;
        retirer_la_cle(&db).await;
        inserer_ligne(&db, 999_999, "home", "custom").await;
        entree_du_registre()
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur le banc");
        assert_eq!(
            compter(&db, "owner_id = 999999").await,
            0,
            "la ligne orpheline est supprimée par up"
        );
        assert!(contrainte_posée(&db).await, "la clé étrangère est posée par up");
    }
}
