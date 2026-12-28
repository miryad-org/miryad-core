//! `purge_sessions` — rétention des sessions et de leurs traces
//! (`src/lymaille/store/purge.sdd`, DSD `DEC-22`, `AC-13`).
//!
//! Le trait `SessionStore` de `lymaille` n'a pas de suppression : une session `Sub` par
//! (clé de workflow, step) s'accumulerait sans fin dans `miryad_lymaille_sessions`.
//! `purge_sessions` supprime les sessions dont `updated_at` précède `now - retention`, quelle
//! que soit leur nature, ainsi que les traces qui les accompagnent : erreurs de script
//! (`./audit.sdd`) et journal d'écritures de ressources (`./write_journal.sdd`) plus anciens que
//! le même seuil. L'application **planifie** l'appel ; la crate ne démarre rien. `now` est un
//! paramètre — jamais l'horloge — pour des tests déterministes.
//!
//! Avant de supprimer les sessions, `purge_sessions` retire les Memory de session
//! (`MemoryLevel::Session`) dont (`subject`, référence) désigne une session purgée — rapprochement
//! par (`subject`, identifiant de session), une seule requête (`FR-7`, `DEC-5`). Le compte
//! correspondant est `PurgeReport::session_memories`. Les Memory `user` et `shared` ne sont jamais
//! touchées. Amendement 0.11.0 images : elle retire aussi les lignes de `miryad_lymaille_images`
//! dont `session_id` désigne une session purgée — une seule requête, même patron
//! (`PurgeReport::session_images`).

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;

use chrono::DateTime;
use chrono::Duration;
use chrono::Utc;

use ::lymaille::MemoryLevel;

use crate::lymaille::error::LymailleError;

use super::audit;
use super::db_text;
use super::events::SeaEventLog;
use super::write_journal;

/// Table des sessions, nom complet (`../migration.sdd`, `./session.sdd`).
const SESSIONS_TABLE: &str = "miryad_lymaille_sessions";

/// Table des mémoires, nom complet (`../migration.sdd`, `./memory.sdd`).
const MEMORIES_TABLE: &str = "miryad_lymaille_memories";

/// Table des images, nom complet (`../migration.sdd`, amendement 0.11.0 images).
const IMAGES_TABLE: &str = "miryad_lymaille_images";

/// Rétention par défaut proposée à l'application (`./purge.sdd`) : 30 jours.
pub const DEFAULT_RETENTION: Duration = Duration::days(30);

/// Nombre de lignes supprimées par table (`./purge.sdd`).
#[derive(Debug, Clone, PartialEq)]
pub struct PurgeReport {
    /// Sessions de `miryad_lymaille_sessions` supprimées.
    pub sessions: u64,
    /// Erreurs de script de `miryad_lymaille_script_errors` supprimées.
    pub script_errors: u64,
    /// Entrées de `miryad_lymaille_write_journal` supprimées.
    pub write_journal: u64,
    /// Événements de `miryad_lymaille_session_events` supprimés (amendement du 2026-11-14,
    /// issue #81 lot 3).
    pub session_events: u64,
    /// Mémoires de session (`miryad_lymaille_memories`, niveau `session`) supprimées avec leur
    /// session (amendement du 2026-12-01, DSD `memoire-semantique#FR-7`, `DEC-5`).
    pub session_memories: u64,
    /// Images de `miryad_lymaille_images` supprimées avec leur session (amendement 0.11.0 images).
    pub session_images: u64,
}

/// Supprime, dans cet ordre, les Memory de session (`session_memories`) dont la session est
/// purgée, les images (`session_images`) dont la session est purgée, puis les sessions
/// `updated_at < now - retention`, puis les erreurs de script, les entrées de journal d'écritures
/// et les événements du journal de session `< cutoff` (`./purge.sdd`, `FR-7`, `DEC-5`, amendement
/// 0.11.0 images). Chaque suppression dans sa propre requête, sans transaction englobante : une
/// purge partielle reste valide. Une interruption entre les deux suppressions laisse la session en
/// place sans sa mémoire, et le passage suivant termine la purge. Idempotente — un second appel
/// immédiat rend des zéros.
///
/// # Errors
///
/// - [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) : `retention` non positive, nulle
///   ou négative (une rétention négative mettrait le `cutoff` dans le futur et viderait tout), ou
///   hors de portée du calendrier ;
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne de la base, texte expurgé (règle 5 de
///   `./mod.sdd`).
pub async fn purge_sessions(
    db: &DatabaseConnection,
    now: DateTime<Utc>,
    retention: Duration,
) -> Result<PurgeReport, LymailleError> {
    if retention <= Duration::zero() {
        return Err(LymailleError::InvalidDefinition(
            "retention must be positive".to_owned(),
        ));
    }
    // Arithmétique vérifiée : un dépassement de calendrier est une erreur, jamais une panique.
    let cutoff = now
        .checked_sub_signed(retention)
        .ok_or_else(|| LymailleError::InvalidDefinition("retention out of calendar range".to_owned()))?;
    // Les Memory de session partent avec leur session, avant elle (`./purge.sdd`, `FR-7`, `DEC-5`) :
    // rapprochement par (`subject`, identifiant de session), une seule requête, niveau `session` seul.
    let session_memories = Query::delete()
        .from_table(Alias::new(MEMORIES_TABLE))
        .and_where(Expr::col(Alias::new("level")).eq(MemoryLevel::Session.as_str()))
        .and_where(Expr::exists(
            Query::select()
                .expr(Expr::val(1))
                .from(Alias::new(SESSIONS_TABLE))
                .and_where(
                    Expr::col((Alias::new(SESSIONS_TABLE), Alias::new("subject")))
                        .equals((Alias::new(MEMORIES_TABLE), Alias::new("subject"))),
                )
                .and_where(
                    Expr::col((Alias::new(SESSIONS_TABLE), Alias::new("session_id")))
                        .equals((Alias::new(MEMORIES_TABLE), Alias::new("reference"))),
                )
                .and_where(Expr::col((Alias::new(SESSIONS_TABLE), Alias::new("updated_at"))).lt(cutoff))
                .to_owned(),
        ))
        .to_owned();
    let session_memories = db
        .execute(&session_memories)
        .await
        .map_err(|error| LymailleError::Store(db_text(&error)))?
        .rows_affected();
    // Les images des sessions purgées partent avec elles, avant les sessions (amendement 0.11.0
    // images) : rapprochement par `session_id`, une seule requête, même patron que les Memory.
    let session_images = Query::delete()
        .from_table(Alias::new(IMAGES_TABLE))
        .and_where(Expr::exists(
            Query::select()
                .expr(Expr::val(1))
                .from(Alias::new(SESSIONS_TABLE))
                .and_where(
                    Expr::col((Alias::new(SESSIONS_TABLE), Alias::new("session_id")))
                        .equals((Alias::new(IMAGES_TABLE), Alias::new("session_id"))),
                )
                .and_where(Expr::col((Alias::new(SESSIONS_TABLE), Alias::new("updated_at"))).lt(cutoff))
                .to_owned(),
        ))
        .to_owned();
    let session_images = db
        .execute(&session_images)
        .await
        .map_err(|error| LymailleError::Store(db_text(&error)))?
        .rows_affected();
    let statement = Query::delete()
        .from_table(Alias::new(SESSIONS_TABLE))
        .and_where(Expr::col(Alias::new("updated_at")).lt(cutoff))
        .to_owned();
    let sessions = db
        .execute(&statement)
        .await
        .map_err(|error| LymailleError::Store(db_text(&error)))?
        .rows_affected();
    // Les traces suivent, chacune dans sa requête (`./purge.sdd`).
    let script_errors = audit::purge_before(db, cutoff).await?;
    let journal = write_journal::purge_before(db, cutoff).await?;
    let session_events = SeaEventLog::new(db.clone()).purge_before(cutoff).await?;
    Ok(PurgeReport {
        sessions,
        script_errors,
        write_journal: journal,
        session_events,
        session_memories,
        session_images,
    })
}

#[cfg(test)]
mod tests {
    use super::DEFAULT_RETENTION;
    use super::PurgeReport;
    use super::purge_sessions;
    use crate::lymaille::store::test_support::test_db;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::Query;

    /// `now` de fixture : instant figé, la fonction ne lit jamais l'horloge (`./purge.sdd`).
    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
            .expect("now de test")
            .with_timezone(&chrono::Utc)
    }

    /// Horodatage `days` jours avant `now()`, en littéral SQL.
    fn ago(days: i64) -> String {
        (now() - chrono::Duration::days(days)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    /// Ligne de session posée brutalement avec son `updated_at` (la purge ne lit pas l'état).
    async fn insert_session(db: &DatabaseConnection, subject: &str, id: &str, updated_at: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_sessions (subject, session_id, kind, state, updated_at) \
             VALUES ('{subject}', '{id}', 'work', '{{}}', '{updated_at}')"
        ))
        .await
        .expect("ligne de session de test insérée");
    }

    async fn insert_script_error(db: &DatabaseConnection, session_id: &str, at: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_script_errors (subject, session_id, turn, class, text, at) \
             VALUES ('alice', '{session_id}', NULL, 'runtime', 'erreur masquée', '{at}')"
        ))
        .await
        .expect("ligne d'audit de test insérée");
    }

    async fn insert_journal_row(db: &DatabaseConnection, run: &str, step: &str, op: &str, at: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_write_journal (run_key, step_key, op_key, result, created_at) \
             VALUES ('{run}', '{step}', '{op}', '{{\"v\": 1}}', '{at}')"
        ))
        .await
        .expect("ligne de journal de test insérée");
    }

    /// Nombre total de lignes d'une table.
    async fn count_all(db: &DatabaseConnection, table: &str) -> usize {
        db.query_all(
            &Query::select()
                .expr_as(Expr::val(1), Alias::new("row_probe"))
                .from(Alias::new(table))
                .to_owned(),
        )
        .await
        .unwrap_or_else(|error| panic!("comptage sur {table} : {error}"))
        .len()
    }

    /// `Scenario` « seules les sessions anciennes disparaissent » : trois sessions de 1, 20 et 40
    /// jours, rétention de 30 jours — seule celle de 40 jours disparaît, `PurgeReport.sessions = 1`.
    #[tokio::test]
    async fn only_the_old_sessions_disappear() {
        let db = test_db().await;
        insert_session(&db, "alice", "s-1j", &ago(1)).await;
        insert_session(&db, "alice", "s-20j", &ago(20)).await;
        insert_session(&db, "alice", "s-40j", &ago(40)).await;

        let report = purge_sessions(&db, now(), chrono::Duration::days(30))
            .await
            .expect("la purge réussit");
        assert_eq!(report.sessions, 1, "`PurgeReport.sessions = 1` : {report:?}");
        let kept: Vec<String> = {
            let rows = db
                .query_all(
                    &Query::select()
                        .column(Alias::new("session_id"))
                        .from(Alias::new("miryad_lymaille_sessions"))
                        .to_owned(),
                )
                .await
                .expect("relecture des sessions");
            rows.iter()
                .map(|row| {
                    let id: String = row.try_get("", "session_id").expect("colonne session_id");
                    id
                })
                .collect()
        };
        let mut kept_sorted = kept.clone();
        kept_sorted.sort();
        assert_eq!(
            kept_sorted,
            vec!["s-1j".to_string(), "s-20j".to_string()],
            "la session de 40 jours a disparu, les deux d'après le seuil restent : {kept:?}"
        );
    }

    /// `Scenario` « les traces suivent » : erreurs de script et entrées de journal de 40 jours et
    /// de 1 jour — seules celles de 40 jours disparaissent.
    #[tokio::test]
    async fn the_traces_follow() {
        let db = test_db().await;
        insert_script_error(&db, "s-vieux", &ago(40)).await;
        insert_script_error(&db, "s-neuf", &ago(1)).await;
        insert_journal_row(&db, "run-vieux", "step", "op", &ago(40)).await;
        insert_journal_row(&db, "run-neuf", "step", "op", &ago(1)).await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge avec la rétention par défaut réussit");
        assert_eq!(
            report,
            PurgeReport {
                sessions: 0,
                script_errors: 1,
                write_journal: 1,
                session_events: 0,
                session_memories: 0,
                session_images: 0,
            },
            "une trace de chaque table disparaît"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_script_errors").await,
            1,
            "seule l'erreur récente reste"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_write_journal").await,
            1,
            "seule l'entrée de journal récente reste"
        );
    }

    /// `Scenario` `idempotence` : un second appel immédiat rend trois zéros.
    #[tokio::test]
    async fn a_second_call_is_three_zeros() {
        let db = test_db().await;
        insert_session(&db, "alice", "s-40j", &ago(40)).await;
        insert_script_error(&db, "s-40j", &ago(40)).await;
        insert_journal_row(&db, "run", "step", "op", &ago(40)).await;

        let first = purge_sessions(&db, now(), chrono::Duration::days(30))
            .await
            .expect("la première purge réussit");
        assert_eq!(first.sessions, 1, "la première purge fait son travail");
        let second = purge_sessions(&db, now(), chrono::Duration::days(30))
            .await
            .expect("la seconde purge réussit");
        assert_eq!(
            second,
            PurgeReport {
                sessions: 0,
                script_errors: 0,
                write_journal: 0,
                session_events: 0,
                session_memories: 0,
                session_images: 0,
            },
            "un second appel immédiat rend trois zéros"
        );
    }

    /// `Scenario` « rétention nulle refusée » : `InvalidDefinition` (code `MRD-LYMAILLE-004`) et
    /// rien n'est supprimé.
    #[tokio::test]
    async fn a_zero_retention_is_refused() {
        let db = test_db().await;
        insert_session(&db, "alice", "s-40j", &ago(40)).await;

        let refused = purge_sessions(&db, now(), chrono::Duration::zero())
            .await
            .expect_err("une rétention nulle viderait tout : elle est refusée");
        assert!(
            refused.to_string().contains("MRD-LYMAILLE-004"),
            "`InvalidDefinition` avec son code : {refused}"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_sessions").await,
            1,
            "la session ancienne est encore là : rien n'est supprimé"
        );
    }

    /// `Scenario` « une rétention non positive est refusée » : une rétention **négative** rendrait
    /// un `cutoff` dans le futur et viderait toute la table — `InvalidDefinition` (code
    /// `MRD-LYMAILLE-004`) et aucune ligne supprimée (renforcement acté 2026-11-04 ; le cas nul
    /// est verrouillé par `a_zero_retention_is_refused`).
    #[tokio::test]
    async fn a_negative_retention_is_refused() {
        let db = test_db().await;
        insert_session(&db, "alice", "s-1j", &ago(1)).await;
        insert_session(&db, "alice", "s-40j", &ago(40)).await;

        let refused = purge_sessions(&db, now(), chrono::Duration::days(-1))
            .await
            .expect_err(
                "une rétention négative met le cutoff dans le futur et viderait tout : elle est refusée",
            );
        assert!(
            refused.to_string().contains("MRD-LYMAILLE-004"),
            "`InvalidDefinition` avec son code : {refused}"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_sessions").await,
            2,
            "aucune ligne supprimée, y compris la session ancienne : {refused}"
        );
    }

    /// `Scenario` « les autres tables sont intactes » : des agents, des toolsets et des mémoires
    /// anciens — la purge ne touche que les sessions et leurs deux traces (`Must not`).
    #[tokio::test]
    async fn the_other_tables_are_intact() {
        let db = test_db().await;
        let old = ago(40);
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_agents (owner_id, agent_id, kind, profile, definition, created_at) \
             VALUES (1, 'vieux', 'work', 'qwen', '{{}}', '{old}')"
        ))
        .await
        .expect("agent privé ancien inséré");
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_toolsets (owner_id, toolset_id, version, active, draft, created_at) \
             VALUES (1, 'vieux-ts', '1.0.0', NULL, NULL, '{old}')"
        ))
        .await
        .expect("toolset privé ancien inséré");
        db.execute_unprepared(
            "INSERT INTO miryad_lymaille_memories (subject, level, reference, memory_id, memory) \
             VALUES ('alice', 'user', 'r', 'm1', '{}')",
        )
        .await
        .expect("mémoire inséré");

        purge_sessions(&db, now(), chrono::Duration::days(30))
            .await
            .expect("la purge réussit");
        assert_eq!(
            count_all(&db, "miryad_lymaille_agents").await,
            1,
            "l'agent ancien existe encore"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_toolsets").await,
            1,
            "le toolset ancien existe encore"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_memories").await,
            1,
            "le mémoire existe encore"
        );
    }

    /// `Scenario` (amendement du 2026-11-14, issue #81 lot 3) « la purge supprime les événements
    /// anciens » : des lignes du journal de session de 40 jours et de 1 jour — seules les
    /// anciennes partent, `PurgeReport.session_events` vaut leur nombre, un second appel rend
    /// zéro.
    #[tokio::test]
    async fn the_session_events_follow_their_own_purge_step() {
        let db = test_db().await;
        insert_journal_event(&db, "s-vieux", 1, &ago(40)).await;
        insert_journal_event(&db, "s-vieux", 2, &ago(40)).await;
        insert_journal_event(&db, "s-neuf", 1, &ago(1)).await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge avec la rétention par défaut réussit");
        assert_eq!(report.session_events, 2, "les deux événements anciens partent");
        assert_eq!(
            count_all(&db, "miryad_lymaille_session_events").await,
            1,
            "l'événement récent reste"
        );
        let second = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la seconde purge réussit");
        assert_eq!(second.session_events, 0, "un second appel immédiat rend zéro");
    }

    /// Ligne de session dont `updated_at` est un instant (`DateTime<Utc>`) lié comme le fait la
    /// purge : même format que `cutoff` sous SQLite (texte) et sous PostgreSQL (timestamp).
    async fn insert_session_at(
        db: &DatabaseConnection,
        subject: &str,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) {
        let statement = Query::insert()
            .into_table(Alias::new("miryad_lymaille_sessions"))
            .columns(["subject", "session_id", "kind", "state", "updated_at"])
            .values(vec![
                Expr::val(subject),
                Expr::val(id),
                Expr::val("work"),
                Expr::val("{}"),
                Expr::val(at),
            ])
            .expect("colonnes de session de test")
            .to_owned();
        db.execute(&statement).await.expect("session de test insérée");
    }

    /// Borne exacte : une session inactive depuis exactement la rétention (`updated_at ==
    /// cutoff`) et sa Memory de session sont **conservées** (la purge supprime `< cutoff`, pas
    /// `<=`), dans les deux suppressions.
    #[tokio::test]
    async fn the_exact_cutoff_is_kept() {
        let db = test_db().await;
        insert_session_at(&db, "alice", "s-borne", now() - chrono::Duration::days(30)).await;
        insert_memory(&db, "alice", "session", "s-borne", "m-borne").await;
        insert_image(&db, "s-borne", "img-borne").await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge réussit");
        assert_eq!(report.sessions, 0, "la session au seuil exact reste : {report:?}");
        assert_eq!(
            report.session_memories, 0,
            "sa Memory de session reste : {report:?}"
        );
        assert_eq!(
            report.session_images, 0,
            "son image reste (amendement 0.11.0 images) : {report:?}"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_sessions").await,
            1,
            "la session reste"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_memories").await,
            1,
            "la Memory reste"
        );
        assert_eq!(count_all(&db, "miryad_lymaille_images").await, 1, "l'image reste");
    }

    /// Mémoire posée brutalement (`subject`, niveau, référence, identifiant).
    async fn insert_memory(db: &DatabaseConnection, subject: &str, level: &str, reference: &str, id: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_memories (subject, level, reference, memory_id, memory) \
             VALUES ('{subject}', '{level}', '{reference}', '{id}', '{{}}')"
        ))
        .await
        .expect("mémoire de test insérée");
    }

    /// `Scenario` « la mémoire de session part avec sa session » (2026-12-01, `FR-7`, `DEC-5`) :
    /// session `s1` d'`alice` de 40 jours et session `s1` de `bob` de 1 jour, chacune avec une
    /// Memory de session ; une Memory utilisateur d'`alice` de référence `alice`. Seule la Memory
    /// de session d'`alice` disparaît ; un second appel rend zéro.
    #[tokio::test]
    async fn the_session_memories_follow_their_session() {
        let db = test_db().await;
        insert_session(&db, "alice", "s1", &ago(40)).await;
        insert_session(&db, "bob", "s1", &ago(1)).await;
        insert_memory(&db, "alice", "session", "s1", "m-alice").await;
        insert_memory(&db, "bob", "session", "s1", "m-bob").await;
        insert_memory(&db, "alice", "user", "alice", "m-user").await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge réussit");
        assert_eq!(
            report.session_memories, 1,
            "seule la Memory de session d'alice part : {report:?}"
        );
        assert_eq!(report.sessions, 1, "la session d'alice part : {report:?}");
        assert_eq!(
            count_all(&db, "miryad_lymaille_memories").await,
            2,
            "la Memory de session de bob et la Memory utilisateur d'alice restent"
        );
        let second = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la seconde purge réussit");
        assert_eq!(second.session_memories, 0, "un second appel rend zéro");
    }

    /// Les Memory `user` et `shared` ne sont jamais purgées (`Must`, `DEC-5`), même quand leur
    /// référence vaut l'identifiant d'une session purgée : seul le niveau `session` est visé.
    #[tokio::test]
    async fn the_user_and_shared_memories_are_never_purged() {
        let db = test_db().await;
        insert_session(&db, "alice", "s1", &ago(40)).await;
        insert_memory(&db, "alice", "user", "s1", "m-user").await;
        insert_memory(&db, "alice", "shared", "s1", "m-shared").await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge réussit");
        assert_eq!(
            report.session_memories, 0,
            "aucune Memory de session : {report:?}"
        );
        assert_eq!(
            count_all(&db, "miryad_lymaille_memories").await,
            2,
            "les Memory user et shared de même référence restent"
        );
    }

    /// Image posée brutalement (identifiant et octets factices) pour la session donnée
    /// (`./purge.sdd`, amendement 0.11.0 images) — même motif que [`insert_memory`], octets par
    /// valeur liée (portable SQLite et PostgreSQL, comme `SeaImageStore::put`).
    async fn insert_image(db: &DatabaseConnection, session: &str, id: &str) {
        let statement = Query::insert()
            .into_table(Alias::new("miryad_lymaille_images"))
            .columns(["id", "session_id", "media_type", "bytes", "created_at"])
            .values(vec![
                Expr::val(id),
                Expr::val(session),
                Expr::val("image/png"),
                Expr::val(b"png".to_vec()),
                Expr::val(now()),
            ])
            .expect("colonnes d'image de test")
            .to_owned();
        db.execute(&statement).await.expect("image de test insérée");
    }

    /// Amendement 0.11.0 images : les images des sessions purgées partent avec leur session —
    /// même cutoff, même comparaison `< cutoff`, rapprochement par `session_id` ; les images d'une
    /// session conservée restent ; un second appel immédiat rend zéro.
    #[tokio::test]
    async fn the_session_images_follow_their_session() {
        let db = test_db().await;
        insert_session(&db, "alice", "s-40j", &ago(40)).await;
        insert_session(&db, "bob", "s-1j", &ago(1)).await;
        insert_image(&db, "s-40j", "img-alice-1").await;
        insert_image(&db, "s-40j", "img-alice-2").await;
        insert_image(&db, "s-1j", "img-bob").await;

        let report = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la purge réussit");
        assert_eq!(
            report.session_images, 2,
            "les deux images d'alice partent avec sa session : {report:?}"
        );
        assert_eq!(report.sessions, 1, "la session d'alice part : {report:?}");
        assert_eq!(
            count_all(&db, "miryad_lymaille_images").await,
            1,
            "l'image de bob, session conservée, reste"
        );
        let second = purge_sessions(&db, now(), DEFAULT_RETENTION)
            .await
            .expect("la seconde purge réussit");
        assert_eq!(second.session_images, 0, "un second appel rend zéro");
    }

    /// Ligne du journal de session posée brutalement (le test n'exerce pas le store, seulement
    /// la purge par âge).
    async fn insert_journal_event(db: &DatabaseConnection, session: &str, seq: i64, at: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_session_events (session_id, seq, created_at, kind, event) \
             VALUES ('{session}', {seq}, '{at}', 'turn_started', '{{\"session\": \"{session}\", \
             \"at\": \"{at}\", \"kind\": {{\"type\": \"turn_started\", \"turn\": 0}}}}')"
        ))
        .await
        .expect("ligne du journal de session insérée");
    }
}
