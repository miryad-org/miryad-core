//! `memory_scopes`, `purge_subject_memories`, `list_memories`, `read_memory` et
//! `delete_memory` — l'API Rust des Memory d'un utilisateur
//! (`src/lymaille/store/memory_user.sdd`, DSD `miryad-core/memoire-semantique` `OI-8`, `OI-10`).
//!
//! La crate ne monte aucune route ni outil : ce fichier offre les deux opérations qu'aucun store
//! par portée ne peut porter — énumérer les portées qui portent des `Memory` pour un appelant,
//! et purger toutes les `Memory` d'un sujet — et, depuis l'amendement #146, la surface de
//! lecture et de suppression **par utilisateur** (niveaux utilisateur et partagé), qui passe par
//! `SeaMemoryStore` (`./memory.sdd`). La mémoire reste privée, admin compris (`OI-10`) :
//! `CallerPrincipal::is_admin` n'est jamais lu ici.

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::Func;
use sea_orm::sea_query::Order;
use sea_orm::sea_query::Query;

use ::lymaille::Memory;
use ::lymaille::MemoryLevel;
use ::lymaille::MemoryScope;
use ::lymaille::MemoryStore;
use ::lymaille::MemorySummary;
use ::lymaille::ModulesError;

use crate::lymaille::error::LymailleError;
use crate::lymaille::identity::CallerPrincipal;

use super::db_text;
use super::memory::SeaMemoryStore;

/// Table des mémoires, nom complet (`../migration.sdd`, `./memory.sdd`).
const MEMORIES_TABLE: &str = "miryad_lymaille_memories";

/// Dénombrement d'une portée (`./memory_user.sdd`, `Exposes`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryScopeCount {
    /// Texte canonique du niveau (`MemoryLevel::as_str` : `user` ou `session`) ; un niveau
    /// stocké inconnu est rendu tel quel, sans erreur.
    pub level: String,
    /// Référence de la portée : le `subject` pour `user`, l'identifiant de session pour `session`.
    pub reference: String,
    /// Nombre de `Memory` portées par ce couple.
    pub count: u64,
}

/// Énumère les portées qui portent des `Memory` pour l'appelant (`./memory_user.sdd`) : une
/// entrée par couple (`level`, `reference`), triées par `level` puis `reference` croissants,
/// liste vide quand l'appelant n'en porte aucune. Une seule requête de dénombrement, filtrée par
/// le `subject` de l'appelant ; `caller.is_admin` n'est jamais lu (`OI-10` : la mémoire reste
/// privée, admin compris).
///
/// # Errors
///
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne de la base, texte expurgé (règle 5 de
///   `./mod.sdd`).
pub async fn memory_scopes(
    db: &DatabaseConnection,
    caller: &CallerPrincipal,
) -> Result<Vec<MemoryScopeCount>, LymailleError> {
    let select = Query::select()
        .columns([Alias::new("level"), Alias::new("reference")])
        .expr_as(
            Func::count(Expr::col(Alias::new("memory_id"))),
            Alias::new("count"),
        )
        .from(Alias::new(MEMORIES_TABLE))
        .and_where(Expr::col(Alias::new("subject")).eq(caller.subject.as_str()))
        .add_group_by([Expr::col(Alias::new("level")), Expr::col(Alias::new("reference"))])
        .order_by(Alias::new("level"), Order::Asc)
        .order_by(Alias::new("reference"), Order::Asc)
        .to_owned();
    let rows = db
        .query_all(&select)
        .await
        .map_err(|error| LymailleError::Store(db_text(&error)))?;
    rows.iter()
        .map(|row| {
            Ok(MemoryScopeCount {
                level: row
                    .try_get::<String>("", "level")
                    .map_err(|error| LymailleError::Store(db_text(&error)))?,
                reference: row
                    .try_get::<String>("", "reference")
                    .map_err(|error| LymailleError::Store(db_text(&error)))?,
                // `COUNT(*)` se décode en `i64` sur les deux moteurs (sqlx-sqlite refuse `u64`) ;
                // la conversion échouerait seulement sur un compteur négatif, impossible ici.
                count: u64::try_from(
                    row.try_get::<i64>("", "count")
                        .map_err(|error| LymailleError::Store(db_text(&error)))?,
                )
                .map_err(|_cause| LymailleError::Store("stored memory count is unreadable".to_owned()))?,
            })
        })
        .collect()
}

/// Supprime toutes les `Memory` du sujet, tous niveaux et toutes références confondus
/// (`./memory_user.sdd`) — y compris les colonnes d'embedding portées par la ligne (DSD
/// `embedding#DEC-3`), sans autre étape. Une seule requête `DELETE`, sans transaction
/// englobante ; **idempotente** : un second appel immédiat rend `0`. Ne touche ni aux sessions,
/// ni à leur index, ni à `miryad_users`, ni aux événements du journal : le retrait complet d'un
/// compte reste à l'hôte.
///
/// # Errors
///
/// - [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) : `subject` vide — jamais une
///   suppression sans condition de sujet, refusée **avant toute requête** ;
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne de la base, texte expurgé (règle 5 de
///   `./mod.sdd`).
pub async fn purge_subject_memories(db: &DatabaseConnection, subject: &str) -> Result<u64, LymailleError> {
    if subject.is_empty() {
        return Err(LymailleError::InvalidDefinition(
            "subject must not be empty".to_owned(),
        ));
    }
    let statement = Query::delete()
        .from_table(Alias::new(MEMORIES_TABLE))
        .and_where(Expr::col(Alias::new("subject")).eq(subject))
        .to_owned();
    let removed = db
        .execute(&statement)
        .await
        .map_err(|error| LymailleError::Store(db_text(&error)))?
        .rows_affected();
    // Trace `Must` : le **nombre** de lignes supprimées seulement, jamais le sujet.
    tracing::info!(rows = removed, "lymaille subject memories purged");
    Ok(removed)
}

/// Liste les `Memory` de l'appelant à un niveau donné (amendement #146 de `./memory_user.sdd`) :
/// `User` → ses `Memory` utilisateur (la portée est la sienne, la `reference` est ignorée),
/// `Shared` → la portée partagée de la `reference` rognée non vide. La mémoire d'un autre
/// `subject` n'est jamais lue : le store est lié au `subject` de l'appelant (`./memory.sdd`,
/// DSD `AC-7`) ; `caller.is_admin` n'est jamais lu (`OI-10`). Les résumés rendus ne portent
/// jamais le corps.
///
/// # Errors
///
/// - [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) : `Session` (la mémoire de session
///   n'est pas une surface hors session) ou `Shared` avec une `reference` rognée vide — refusé
///   avant toute requête ;
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne du store, texte expurgé, sans contenu
///   de Memory.
pub async fn list_memories(
    db: &DatabaseConnection,
    caller: &CallerPrincipal,
    level: MemoryLevel,
    reference: &str,
) -> Result<Vec<MemorySummary>, LymailleError> {
    let scope = scope_for_caller(caller, level, reference)?;
    let store = SeaMemoryStore::new(db.clone(), caller.subject.clone());
    store.list(&scope).await.map_err(from_memory_store)
}

/// Lit la `Memory` de l'appelant à un niveau donné (amendement #146 de `./memory_user.sdd`) :
/// `None` quand aucune ne porte cet identifiant dans la portée de l'appelant. La mémoire d'un
/// autre `subject` n'est jamais lue (`./memory.sdd`, DSD `AC-7`) ; `caller.is_admin` n'est
/// jamais lu (`OI-10`).
///
/// # Errors
///
/// - [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) : `Session` ou `Shared` avec une
///   `reference` rognée vide — refusé avant toute requête ;
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne du store, texte expurgé, sans contenu
///   de Memory.
pub async fn read_memory(
    db: &DatabaseConnection,
    caller: &CallerPrincipal,
    level: MemoryLevel,
    reference: &str,
    id: &str,
) -> Result<Option<Memory>, LymailleError> {
    let scope = scope_for_caller(caller, level, reference)?;
    let store = SeaMemoryStore::new(db.clone(), caller.subject.clone());
    store.get(&scope, id).await.map_err(from_memory_store)
}

/// Supprime la `Memory` de l'appelant à un niveau donné (amendement #146 de
/// `./memory_user.sdd`) ; rend `true` si la ligne existait. La suppression d'une ligne emporte ses
/// colonnes d'embedding (même ligne, DSD `embedding#DEC-3`). La mémoire d'un autre `subject`
/// n'est jamais supprimée (`./memory.sdd`, DSD `AC-7`) ; `caller.is_admin` n'est jamais lu
/// (`OI-10`).
///
/// # Errors
///
/// - [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) : `Session` ou `Shared` avec une
///   `reference` rognée vide — refusé avant toute requête ;
/// - [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne du store, texte expurgé, sans contenu
///   de Memory.
pub async fn delete_memory(
    db: &DatabaseConnection,
    caller: &CallerPrincipal,
    level: MemoryLevel,
    reference: &str,
    id: &str,
) -> Result<bool, LymailleError> {
    let scope = scope_for_caller(caller, level, reference)?;
    let store = SeaMemoryStore::new(db.clone(), caller.subject.clone());
    store.delete(&scope, id).await.map_err(from_memory_store)
}

/// Portée d'un niveau pour l'appelant (amendement #146) : `User` → la portée utilisateur du
/// `subject` (la `reference` est ignorée) ; `Shared` → la portée partagée de la `reference`,
/// rognée non vide ; `Session` → refus fixe : la mémoire de session n'est pas une surface hors
/// session. Aucun refus ne cite la `reference` (`Must not` : ni référence, ni contenu).
fn scope_for_caller(
    caller: &CallerPrincipal,
    level: MemoryLevel,
    reference: &str,
) -> Result<MemoryScope, LymailleError> {
    match level {
        MemoryLevel::User => Ok(MemoryScope::user(caller.subject.as_str())),
        MemoryLevel::Shared => {
            let reference = reference.trim();
            if reference.is_empty() {
                return Err(LymailleError::InvalidDefinition(
                    "shared memory reference must not be empty".to_owned(),
                ));
            }
            Ok(MemoryScope::shared(reference))
        }
        MemoryLevel::Session => Err(LymailleError::InvalidDefinition(
            "session memory is not a surface outside sessions".to_owned(),
        )),
        // `MemoryLevel` est `#[non_exhaustive]` : un niveau amont inconnu ne peut porter aucune
        // portée ici — refus fixe, sans contenu.
        _ => Err(LymailleError::InvalidDefinition(
            "unknown memory level".to_owned(),
        )),
    }
}

/// Traduit un échec du store de mémoires (`./memory.sdd`) en erreur de l'hôte : `SeaMemoryStore`
/// ne rend que la variante `Store`, dont le texte est déjà expurgé par `db_text` (règle 5 de
/// `./mod.sdd`) ; il voyage comme cause de `LymailleError::Store` (`MRD-LYMAILLE-009`), sans
/// contenu de Memory. Toute autre variante amont — impossible depuis ce store — est réduite à une
/// phrase fixe : certaines portent un identifiant de Memory (`Must not`).
fn from_memory_store(error: ModulesError) -> LymailleError {
    match error {
        ModulesError::Store(text) => LymailleError::Store(text),
        _ => LymailleError::Store("memory store failed".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryScopeCount;
    use super::delete_memory;
    use super::list_memories;
    use super::memory_scopes;
    use super::purge_subject_memories;
    use super::read_memory;
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::identity::CallerPrincipal;
    use crate::lymaille::store::memory::SeaMemoryStore;
    use crate::lymaille::store::test_support::test_db;
    use ::lymaille::Memory;
    use ::lymaille::MemoryLevel;
    use ::lymaille::MemoryScope;
    use ::lymaille::MemoryStore as _;
    use ::lymaille::MemorySummary;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Query;

    /// Principal d'appel de test : seul `subject` est lu par `memory_scopes` (`./memory_user.sdd`
    /// `Accepts`) ; construit directement comme dans `../identity.rs`.
    fn caller(subject: &str, is_admin: bool) -> CallerPrincipal {
        CallerPrincipal {
            user_id: 1,
            subject: subject.to_owned(),
            is_admin,
        }
    }

    /// Mémoire posée brutalement (`subject`, niveau, référence, identifiant) — même fixture que
    /// `./purge.rs`.
    async fn insert_memory(db: &DatabaseConnection, subject: &str, level: &str, reference: &str, id: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO miryad_lymaille_memories (subject, level, reference, memory_id, memory) \
             VALUES ('{subject}', '{level}', '{reference}', '{id}', '{{}}')"
        ))
        .await
        .expect("mémoire de test insérée");
    }

    /// Mémoire de fixture, écrite par le store lui-même (`./memory.sdd`) — même forme que les
    /// tests du store de mémoires.
    fn memory(id: &str, title: &str, body: &str) -> Memory {
        Memory::new(id, title, body).expect("une Memory valide")
    }

    /// Identifiants d'une liste de résumés, dans l'ordre rendu.
    fn identifiers(summaries: &[MemorySummary]) -> Vec<&str> {
        summaries.iter().map(MemorySummary::id).collect()
    }

    /// `Scenario` « les portées d'un appelant sont dénombrées, triées, sans celles d'un autre » :
    /// alice porte trois `user`, deux de `s2` et une de `s1` ; bob un `user`. L'ordre exact est
    /// `session/s1`, `session/s2`, `user/alice` et rien de bob.
    #[tokio::test]
    async fn the_scopes_of_a_caller_are_counted_and_sorted_without_others() {
        let db = test_db().await;
        for id in ["m1", "m2", "m3"] {
            insert_memory(&db, "alice", "user", "alice", id).await;
        }
        insert_memory(&db, "alice", "session", "s2", "m4").await;
        insert_memory(&db, "alice", "session", "s2", "m5").await;
        insert_memory(&db, "alice", "session", "s1", "m6").await;
        insert_memory(&db, "bob", "user", "bob", "m7").await;

        let scopes = memory_scopes(&db, &caller("alice", false))
            .await
            .expect("l'énumération réussit");
        assert_eq!(
            scopes,
            vec![
                MemoryScopeCount {
                    level: "session".to_owned(),
                    reference: "s1".to_owned(),
                    count: 1,
                },
                MemoryScopeCount {
                    level: "session".to_owned(),
                    reference: "s2".to_owned(),
                    count: 2,
                },
                MemoryScopeCount {
                    level: "user".to_owned(),
                    reference: "alice".to_owned(),
                    count: 3,
                },
            ],
            "dénombrement trié par `level` puis `reference`, sans les portées de bob"
        );
    }

    /// `Scenario` « un appelant sans Memory n'a aucune portée » : la liste est vide.
    #[tokio::test]
    async fn a_caller_without_memory_has_no_scope() {
        let db = test_db().await;
        insert_memory(&db, "bob", "user", "bob", "m1").await;

        let scopes = memory_scopes(&db, &caller("alice", false))
            .await
            .expect("l'énumération réussit");
        assert!(scopes.is_empty(), "alice ne porte aucune Memory : {scopes:?}");
    }

    /// `Scenario` « l'administrateur ne voit pas la mémoire d'autrui » : un principal admin dont
    /// le `subject` est bob ne voit que les portées de bob (`is_admin` n'ouvre rien).
    #[tokio::test]
    async fn an_admin_does_not_see_the_memory_of_another() {
        let db = test_db().await;
        insert_memory(&db, "alice", "user", "alice", "m1").await;
        insert_memory(&db, "alice", "session", "s1", "m2").await;
        insert_memory(&db, "bob", "user", "bob", "m3").await;

        let scopes = memory_scopes(&db, &caller("bob", true))
            .await
            .expect("l'énumération réussit");
        assert_eq!(
            scopes,
            vec![MemoryScopeCount {
                level: "user".to_owned(),
                reference: "bob".to_owned(),
                count: 1,
            }],
            "seules les portées de bob, malgré `is_admin`"
        );
    }

    /// `Scenario` « purger un sujet retire tous ses niveaux et seulement les siens » : alice
    /// possède deux `user` et deux `session`, bob une de chaque niveau. La purge d'`alice` rend
    /// `4`, ses portées deviennent vides, celles de bob sont intactes.
    #[tokio::test]
    async fn purging_a_subject_removes_all_levels_and_only_its_own() {
        let db = test_db().await;
        insert_memory(&db, "alice", "user", "alice", "a1").await;
        insert_memory(&db, "alice", "user", "alice", "a2").await;
        insert_memory(&db, "alice", "session", "s1", "a3").await;
        insert_memory(&db, "alice", "session", "s2", "a4").await;
        insert_memory(&db, "bob", "user", "bob", "b1").await;
        insert_memory(&db, "bob", "session", "s1", "b2").await;

        let removed = purge_subject_memories(&db, "alice")
            .await
            .expect("la purge réussit");
        assert_eq!(removed, 4, "les quatre Memory d'alice sont parties");
        let alice_scopes = memory_scopes(&db, &caller("alice", false))
            .await
            .expect("l'énumération réussit");
        assert!(
            alice_scopes.is_empty(),
            "alice n'a plus aucune portée : {alice_scopes:?}"
        );
        let bob_scopes = memory_scopes(&db, &caller("bob", false))
            .await
            .expect("l'énumération réussit");
        assert_eq!(
            bob_scopes,
            vec![
                MemoryScopeCount {
                    level: "session".to_owned(),
                    reference: "s1".to_owned(),
                    count: 1,
                },
                MemoryScopeCount {
                    level: "user".to_owned(),
                    reference: "bob".to_owned(),
                    count: 1,
                },
            ],
            "les deux Memory de bob sont intactes"
        );
    }

    /// `Scenario` « la purge est idempotente » : un second appel immédiat rend `0`.
    #[tokio::test]
    async fn a_second_purge_is_zero() {
        let db = test_db().await;
        insert_memory(&db, "alice", "user", "alice", "a1").await;
        insert_memory(&db, "alice", "session", "s1", "a2").await;

        let first = purge_subject_memories(&db, "alice")
            .await
            .expect("la première purge réussit");
        assert_eq!(first, 2, "la première purge fait son travail");
        let second = purge_subject_memories(&db, "alice")
            .await
            .expect("la seconde purge réussit");
        assert_eq!(second, 0, "un second appel immédiat rend 0");
    }

    /// `Scenario` « la purge d'un sujet inconnu ne fait rien » : `fantome` ne porte aucune
    /// Memory, la purge rend `0` et la base est inchangée.
    #[tokio::test]
    async fn purging_an_unknown_subject_does_nothing() {
        let db = test_db().await;
        insert_memory(&db, "bob", "user", "bob", "b1").await;

        let removed = purge_subject_memories(&db, "fantome")
            .await
            .expect("la purge d'un sujet inconnu réussit");
        assert_eq!(removed, 0, "rien à supprimer pour un sujet inconnu");
        let bob_scopes = memory_scopes(&db, &caller("bob", false))
            .await
            .expect("l'énumération réussit");
        assert_eq!(
            bob_scopes,
            vec![MemoryScopeCount {
                level: "user".to_owned(),
                reference: "bob".to_owned(),
                count: 1,
            }],
            "la base est inchangée"
        );
    }

    /// `Scenario` « un sujet vide est refusé avant toute requête » : `InvalidDefinition` (code
    /// `MRD-LYMAILLE-004`) et aucune requête — preuve par le journal d'énoncés de `MockDatabase`
    /// (même pattern que `../identity.rs`), donc aucune ligne supprimée.
    #[tokio::test]
    async fn an_empty_subject_is_refused_before_any_query() {
        let conn = MockDatabase::new(DbBackend::Sqlite).into_connection();

        let refused = purge_subject_memories(&conn, "")
            .await
            .expect_err("un sujet vide ne purge rien");
        assert!(
            matches!(&refused, LymailleError::InvalidDefinition(_)),
            "`InvalidDefinition` attendu : {refused:?}"
        );
        assert!(
            refused.to_string().contains("MRD-LYMAILLE-004"),
            "le refus cite le code MRD : {refused}"
        );
        let log = conn.into_transaction_log();
        assert!(log.is_empty(), "aucune requête ne part : {log:?}");
    }

    /// `Scenario` « la purge laisse les sessions et leur index » : la Memory de session d'`alice`
    /// est supprimée, la session de `miryad_lymaille_sessions` reste.
    #[tokio::test]
    async fn a_purge_leaves_sessions_and_their_index() {
        let db = test_db().await;
        db.execute_unprepared(
            "INSERT INTO miryad_lymaille_sessions (subject, session_id, kind, state, updated_at) \
             VALUES ('alice', 's1', 'work', '{}', '2026-12-01T00:00:00Z')",
        )
        .await
        .expect("session de test insérée");
        insert_memory(&db, "alice", "session", "s1", "a1").await;

        let removed = purge_subject_memories(&db, "alice")
            .await
            .expect("la purge réussit");
        assert_eq!(removed, 1, "la Memory de session d'alice est partie");
        let sessions = db
            .query_all(
                &Query::select()
                    .column(Alias::new("session_id"))
                    .from(Alias::new("miryad_lymaille_sessions"))
                    .to_owned(),
            )
            .await
            .expect("relecture des sessions");
        assert_eq!(
            sessions.len(),
            1,
            "la session reste dans miryad_lymaille_sessions"
        );
        let memories = db
            .query_all(
                &Query::select()
                    .column(Alias::new("memory_id"))
                    .from(Alias::new("miryad_lymaille_memories"))
                    .to_owned(),
            )
            .await
            .expect("relecture des mémoires");
        assert!(memories.is_empty(), "la Memory de session est supprimée");
    }

    /// `Scenario` « une panne de base est une erreur de store sans contenu » : table retirée,
    /// `memory_scopes` et `purge_subject_memories` rendent `Store` (code `MRD-LYMAILLE-009`)
    /// dont le texte ne porte ni le sujet, ni une référence, ni un identifiant de Memory.
    #[tokio::test]
    async fn a_database_failure_is_a_store_error_without_content() {
        let db = test_db().await;
        insert_memory(&db, "alice", "user", "ref-confidentielle", "m-confidentiel").await;
        db.execute_unprepared("DROP TABLE miryad_lymaille_memories")
            .await
            .expect("la table est retirée pour exercer la panne");

        let refused = memory_scopes(&db, &caller("alice", false))
            .await
            .expect_err("la table retirée fait échouer la requête");
        assert!(
            matches!(&refused, LymailleError::Store(_)),
            "`Store` attendu : {refused:?}"
        );
        let text = refused.to_string();
        assert!(text.contains("MRD-LYMAILLE-009"), "le code MRD est cité : {text}");
        for secret in ["alice", "ref-confidentielle", "m-confidentiel"] {
            assert!(!text.contains(secret), "le texte ne cite pas `{secret}` : {text}");
        }

        let refused = purge_subject_memories(&db, "alice")
            .await
            .expect_err("la table retirée fait échouer la suppression");
        assert!(
            matches!(&refused, LymailleError::Store(_)),
            "`Store` attendu : {refused:?}"
        );
        let text = refused.to_string();
        assert!(text.contains("MRD-LYMAILLE-009"), "le code MRD est cité : {text}");
        for secret in ["alice", "ref-confidentielle", "m-confidentiel"] {
            assert!(!text.contains(secret), "le texte ne cite pas `{secret}` : {text}");
        }
    }

    /// `Scenario` « liste, lecture et suppression des Memory utilisateur et partagées d'un
    /// appelant (#146) » : alice porte deux `user` et une `shared` de référence `projet-1`, bob
    /// une `shared` de même référence. Les listes d'alice ne portent que les siennes (jamais
    /// celle de bob), la lecture rend la Memory, la suppression rend `true` puis `false`, et la
    /// Memory de bob est intacte.
    #[tokio::test]
    async fn list_read_and_delete_of_a_callers_user_and_shared_memories() {
        let db = test_db().await;
        let alice = SeaMemoryStore::new(db.clone(), "alice".to_owned());
        let bob = SeaMemoryStore::new(db.clone(), "bob".to_owned());
        let user = MemoryScope::user("alice");
        let shared = MemoryScope::shared("projet-1");
        alice
            .put(&user, &memory("u1", "titre u1", "corps u1"))
            .await
            .expect("la Memory utilisateur u1 s'écrit");
        alice
            .put(&user, &memory("u2", "titre u2", "corps u2"))
            .await
            .expect("la Memory utilisateur u2 s'écrit");
        alice
            .put(&shared, &memory("s1", "titre s1", "corps s1"))
            .await
            .expect("la Memory partagée s1 d'alice s'écrit");
        bob.put(&shared, &memory("b1", "titre b1", "corps b1"))
            .await
            .expect("la Memory partagée b1 de bob s'écrit");

        let alice_caller = caller("alice", false);
        let bob_caller = caller("bob", false);
        let user_list = list_memories(&db, &alice_caller, MemoryLevel::User, "")
            .await
            .expect("la liste utilisateur réussit");
        assert_eq!(
            identifiers(&user_list),
            vec!["u1", "u2"],
            "les deux Memory utilisateur d'alice, triées par identifiant"
        );
        let shared_list = list_memories(&db, &alice_caller, MemoryLevel::Shared, "projet-1")
            .await
            .expect("la liste partagée réussit");
        assert_eq!(
            identifiers(&shared_list),
            vec!["s1"],
            "la Memory partagée d'alice, jamais celle de bob"
        );

        let read = read_memory(&db, &alice_caller, MemoryLevel::Shared, "projet-1", "s1")
            .await
            .expect("la lecture réussit")
            .expect("la Memory partagée d'alice existe");
        assert_eq!(
            read,
            memory("s1", "titre s1", "corps s1"),
            "la lecture rend la Memory"
        );

        assert!(
            delete_memory(&db, &alice_caller, MemoryLevel::Shared, "projet-1", "s1")
                .await
                .expect("la première suppression réussit"),
            "la ligne existait : la suppression rend true"
        );
        assert!(
            !delete_memory(&db, &alice_caller, MemoryLevel::Shared, "projet-1", "s1")
                .await
                .expect("la seconde suppression réussit"),
            "la ligne n'existe plus : la suppression rend false"
        );

        let bob_list = list_memories(&db, &bob_caller, MemoryLevel::Shared, "projet-1")
            .await
            .expect("la liste de bob réussit");
        assert_eq!(
            identifiers(&bob_list),
            vec!["b1"],
            "la Memory partagée de bob est intacte"
        );
    }

    /// `Scenario` « le niveau session et une référence partagée vide sont refusés (#146) » : les
    /// deux appels rendent `InvalidDefinition` (code `MRD-LYMAILLE-004`), avant toute requête —
    /// preuve par le journal d'énoncés de `MockDatabase`, même pattern que « un sujet vide est
    /// refusé avant toute requête ».
    #[tokio::test]
    async fn the_session_level_and_a_blank_shared_reference_are_refused() {
        let conn = MockDatabase::new(DbBackend::Sqlite).into_connection();
        let caller = caller("alice", false);

        let refused = list_memories(&conn, &caller, MemoryLevel::Session, "s1")
            .await
            .expect_err("le niveau session n'est pas une surface hors session");
        assert!(
            matches!(&refused, LymailleError::InvalidDefinition(_)),
            "`InvalidDefinition` attendu : {refused:?}"
        );
        assert!(
            refused.to_string().contains("MRD-LYMAILLE-004"),
            "le refus cite le code MRD : {refused}"
        );

        let refused = list_memories(&conn, &caller, MemoryLevel::Shared, "  ")
            .await
            .expect_err("une référence partagée blanche est refusée");
        assert!(
            matches!(&refused, LymailleError::InvalidDefinition(_)),
            "`InvalidDefinition` attendu : {refused:?}"
        );
        assert!(
            refused.to_string().contains("MRD-LYMAILLE-004"),
            "le refus cite le code MRD : {refused}"
        );

        let log = conn.into_transaction_log();
        assert!(log.is_empty(), "aucune requête ne part : {log:?}");
    }

    /// La référence du niveau partagé est rognée avant de construire la portée (arbitrage) : une
    /// Memory écrite par `SeaMemoryStore` sous `MemoryScope::shared("projet-1")` est listée par
    /// `list_memories` avec la référence non rognée `" projet-1 "` — la portée construite est
    /// celle de la référence rognée.
    #[tokio::test]
    async fn a_padded_shared_reference_lists_the_memory_of_the_trimmed_scope() {
        let db = test_db().await;
        let alice = SeaMemoryStore::new(db.clone(), "alice".to_owned());
        alice
            .put(
                &MemoryScope::shared("projet-1"),
                &memory("s1", "titre s1", "corps s1"),
            )
            .await
            .expect("la Memory partagée s'écrit");

        let listed = list_memories(&db, &caller("alice", false), MemoryLevel::Shared, " projet-1 ")
            .await
            .expect("la liste réussit");
        assert_eq!(
            identifiers(&listed),
            vec!["s1"],
            "la référence rognée pointe la portée écrite : {listed:?}"
        );
    }
}
