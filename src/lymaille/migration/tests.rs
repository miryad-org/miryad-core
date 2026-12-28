use super::{Migration, TABLE_PREFIX, images_migrations, migrations, user_context_types_migrations};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement, Value};
use sea_orm_migration::prelude::*;

/// Les huit tables du `Must` du lot 1, suffixe + colonnes déclarées, dans l'ordre de `up`. Les
/// deux tables internes `context_types` et `contexts` n'y figurent plus : exception du
/// 2026-11-04 (`/AGENTS.md`, feature jamais déployée) — amendement en place de
/// `m20261103_000001`, remplacées par les tables du lot 2 (DSD `DEC-20`).
const TABLES: [(&str, &[&str]); 8] = [
    (
        "catalog_agents",
        &["id", "agent_id", "kind", "profile", "definition", "created_at"],
    ),
    (
        "agents",
        &[
            "id",
            "owner_id",
            "agent_id",
            "kind",
            "profile",
            "definition",
            "created_at",
        ],
    ),
    (
        "catalog_toolsets",
        &["id", "toolset_id", "version", "active", "draft", "created_at"],
    ),
    (
        "toolsets",
        &[
            "id",
            "owner_id",
            "toolset_id",
            "version",
            "active",
            "draft",
            "created_at",
        ],
    ),
    ("profiles", &["id", "name", "profile", "created_at"]),
    (
        "providers",
        &["id", "name", "kind", "level", "provider", "created_at"],
    ),
    (
        "sessions",
        &["subject", "session_id", "kind", "state", "updated_at"],
    ),
    (
        "memories",
        &["subject", "level", "reference", "memory_id", "memory"],
    ),
];

/// Les dix tables de l'« Amendement lot 2 », suffixe + colonnes déclarées, dans l'ordre de
/// `up` (`down` le parcourt à l'envers). `catalog_context_types` porte la colonne des agents
/// autorisés (`allowed_agents`, DSD `DEC-28` révisé le 2026-11-05) et la colonne des droits de
/// script (`script_grants`, amendement du 2026-11-11, DSD `scripts-hote` `DEC-2`, JSON `NOT
/// NULL` par défaut `{"toolsets":[],"modules":[]}`) ; `kind` et `default_agent`
/// ne sont plus des colonnes — nature et agent par défaut vivent dans le `ContextType` de
/// `lymaille` 0.2.0, colonne `active`. Les deux tables de contextes portent en plus
/// `context_type` (TEXT nullable, référence par `name` à un type du catalogue — arbitrage
/// `DEC-28` du 2026-11-05, modification en place, `/AGENTS.md`) ; la colonne `context` de
/// `sessions` n'y figure pas : elle n'est pas déclarée par le lot 2, elle y est **ajoutée**
/// par `ALTER TABLE` (son test propre, « les contextes portent leur type et les sessions leur
/// contexte »).
const TABLES_LOT2: [(&str, &[&str]); 10] = [
    (
        "catalog_context_types",
        &[
            "id",
            "name",
            "version",
            "allowed_agents",
            "script_grants",
            "active",
            "draft",
            "created_at",
        ],
    ),
    (
        "catalog_contexts",
        &["id", "name", "context", "context_type", "created_at"],
    ),
    (
        "user_contexts",
        &["id", "owner_id", "name", "context", "context_type", "created_at"],
    ),
    (
        "mcp_servers",
        &[
            "id",
            "name",
            "url",
            "request_timeout_secs",
            "connect_timeout_secs",
            "auth_mode",
            "auth_ref",
            "allowed_groups",
            "created_at",
        ],
    ),
    (
        "write_journal",
        &["run_key", "step_key", "op_key", "result", "created_at"],
    ),
    (
        "script_errors",
        &["id", "subject", "session_id", "turn", "class", "text", "at"],
    ),
    ("matrix_links", &["mxid", "subject", "created_at"]),
    ("matrix_link_codes", &["code_hash", "subject", "expires_at"]),
    (
        "matrix_rooms",
        &["room_id", "subject", "session_id", "agent_id", "updated_at"],
    ),
    ("matrix_events", &["event_id", "seen_at"]),
];

/// Les deux tables internes que l'amendement lot 2 remplace par les tables à identifiant
/// entier (`ContextTypeStore` et `ContextStore`). Depuis l'exception du 2026-11-04
/// (`/AGENTS.md`) elles ne se créent plus nulle part : le `up` du lot 1 ne les pose plus et
/// celles du lot 2 ne les suppriment que conditionnellement (`if exists`).
const LOT1_REPLACED: [&str; 2] = ["context_types", "contexts"];

/// Contrainte unique et index posés par le lot 2 : (nom d'index, suffixe de table). L'unicité
/// `UNIQUE(owner_id, name)` de `user_contexts` est posée comme index unique (précédent lot 1),
/// sondée comme les autres par `has_index`.
const LOT2_INDEXES: [(&str, &str); 5] = [
    ("uq_miryad_lymaille_user_contexts_owner_name", "user_contexts"),
    ("idx_miryad_lymaille_script_errors_session", "script_errors"),
    ("idx_miryad_lymaille_matrix_links_subject", "matrix_links"),
    (
        "idx_miryad_lymaille_matrix_link_codes_subject",
        "matrix_link_codes",
    ),
    ("idx_miryad_lymaille_matrix_events_seen_at", "matrix_events"),
];

/// Noms de suivi des cinq entrées du module, dans l'ordre chronologique (`Amendement lot 2`,
/// puis amendement du 2026-11-13 de la provenance — issue #73, puis du 2026-11-14 du journal
/// d'événements — issue #81 lot 3, puis de la provenance des toolsets — migration lymaille
/// 0.4.0 du 2026-11-22, DSD `DEC-32`).
const MIGRATION_NAMES: [&str; 5] = [
    "m20261103_000001_create_lymaille_tables",
    "m20261104_000001_lymaille_lot2",
    "m20261113_000001_lymaille_provenance",
    "m20261114_000001_lymaille_session_events",
    "m20261122_000001_lymaille_toolset_provenance",
];

/// Les neuf colonnes de provenance (issue #73) : trois tables du catalogue, trois colonnes
/// `TEXT NULL` chacune (« la migration de provenance ajoute neuf colonnes nullables »).
const PROVENANCE_TABLES: [&str; 3] = ["catalog_context_types", "catalog_contexts", "catalog_agents"];
const PROVENANCE_COLUMNS: [&str; 3] = ["managed_by", "managed_version", "managed_digest"];

struct LymailleMigrator;

impl MigratorTrait for LymailleMigrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        migrations()
    }
}

fn table(suffix: &str) -> String {
    format!("{TABLE_PREFIX}{suffix}")
}

async fn fresh_db() -> DatabaseConnection {
    Database::connect("sqlite::memory:")
        .await
        .expect("in-memory sqlite connects")
}

/// La seconde entrée rendue par `migrations()` (le lot 2). Appelable avant implémentation :
/// l'assertion de longueur échoue sur l'entrée manquante — comportement absent, pas erreur de
/// construction — et la dispatch par `Box<dyn MigrationTrait>` évite de nommer le type ici.
fn lot2() -> Box<dyn MigrationTrait> {
    let mut entries = migrations();
    assert_eq!(
        entries.len(),
        MIGRATION_NAMES.len(),
        "migrations() rend les cinq entrées du module (amendement lot 2, provenance #73, journal #81, provenance des toolsets 0.4.0)"
    );
    entries.remove(1)
}

/// La troisième entrée rendue par `migrations()` (la provenance, issue #73) — même dispatch
/// effectif que `lot2()`, pour que les rejeux `up`/`down` émettent réellement leur DDL.
fn provenance() -> Box<dyn MigrationTrait> {
    let mut entries = migrations();
    assert_eq!(
        entries.len(),
        MIGRATION_NAMES.len(),
        "migrations() rend la troisième entrée du module (amendement du 2026-11-13, issue #73)"
    );
    entries.remove(2)
}

/// La quatrième entrée rendue par `migrations()` (le journal d'événements, amendement du
/// 2026-11-14, issue #81 lot 3) — même dispatch effectif que `lot2()`.
fn session_events() -> Box<dyn MigrationTrait> {
    let mut entries = migrations();
    assert_eq!(
        entries.len(),
        MIGRATION_NAMES.len(),
        "migrations() rend la quatrième entrée du module (amendement du 2026-11-14, issue #81 lot 3)"
    );
    entries.remove(3)
}

/// La cinquième entrée rendue par `migrations()` (la provenance des toolsets, migration
/// lymaille 0.4.0 du 2026-11-22, DSD `DEC-32`) — même dispatch effectif que `lot2()`.
fn toolset_provenance() -> Box<dyn MigrationTrait> {
    let mut entries = migrations();
    assert_eq!(
        entries.len(),
        MIGRATION_NAMES.len(),
        "migrations() rend la cinquième entrée du module (migration lymaille 0.4.0 du 2026-11-22)"
    );
    entries.remove(4)
}

/// Ligne d'`agents` (privé) : `owner_id` + `agent_id` et les colonnes NOT NULL.
async fn insert_agent(db: &DatabaseConnection, owner_id: i64, agent_id: &str) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}agents (owner_id, agent_id, kind, profile, definition, created_at) \
             VALUES ({owner_id}, '{agent_id}', 'work', 'p', '{{}}', '2026-11-03T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Ligne de `catalog_agents` : `agent_id` (`G_…`) et les colonnes NOT NULL, sans propriétaire.
async fn insert_catalog_agent(db: &DatabaseConnection, agent_id: &str) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}catalog_agents (agent_id, kind, profile, definition, created_at) \
             VALUES ('{agent_id}', 'work', 'p', '{{}}', '2026-11-03T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Scenario : « up crée les tables du contrat avec le préfixe ». Huit tables depuis l'exception
/// du 2026-11-04 (`/AGENTS.md`) : le `up` de `m20261103_000001` amendé en place ne crée plus
/// `context_types` ni `contexts` — remplacées par les tables du lot 2, il doit en rester absent.
/// Son `up` est appelé **directement** sur une base vide, figé hors migrateur. Sonde aussi
/// l'index (`subject`, `updated_at`) de `sessions`.
#[tokio::test]
async fn first_up_creates_the_eight_prefixed_tables_and_not_the_internal_ones() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    Migration
        .up(&manager)
        .await
        .expect("le up du lot 1 retourne Ok(()) sur une base vide");
    for (suffix, columns) in TABLES {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "la table {name} existe après up"
        );
        for column in columns {
            assert!(
                manager
                    .has_column(name.as_str(), *column)
                    .await
                    .expect("has_column probe succeeds"),
                "la table {name} porte la colonne {column}"
            );
        }
    }
    for suffix in LOT1_REPLACED {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "le up amendé du lot 1 ne crée plus {name} (exception du 2026-11-04, /AGENTS.md)"
        );
    }
    assert!(
        manager
            .has_index(
                table("sessions").as_str(),
                "idx_miryad_lymaille_sessions_subject_updated"
            )
            .await
            .expect("has_index probe succeeds"),
        "l'index (subject, updated_at) existe sur miryad_lymaille_sessions"
    );
}

/// `Must` : « `up` sur une base où une table existe déjà est idempotent » — attribut du lot 1.
/// Le rejeu est effectif : le second `up` passe par `Migration.up` **directement** (motif du
/// précédent `m20260930_000001_index_api_tokens_subject`), sinon le `Migrator` n'émet aucun DDL.
/// Depuis l'exception du 2026-11-04, le `up` du lot 1 ne crée que ses huit tables : rejoué après
/// le lot 2, il ne peut plus reposer `context_types` ni `contexts`.
#[tokio::test]
async fn first_up_is_replayable_on_a_database_where_the_tables_already_exist() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    Migration.up(&manager).await.expect("premier up du lot 1 réussit");
    Migration
        .up(&manager)
        .await
        .expect("le up rejoué retourne Ok(()) grâce à if_not_exists");
    for (suffix, _) in TABLES {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "{name} subsiste au rejeu du up du lot 1"
        );
    }
}

/// Scenario : « down les supprime toutes » — attribut du lot 1, sur une base qui ne l'a vu
/// que lui : sa remontée stricte, tables dans l'ordre inverse de `up`, ne laisse aucune de ses
/// huit tables. Depuis l'exception du 2026-11-04 (`/AGENTS.md`), son `up` ne crée plus
/// `context_types` ni `contexts` et son `down` ne les dropperait que si son `up` les avait
/// créées : la chaîne `down` complète sous `lymaille` est de nouveau cohérente, prouvée par
/// les tests de remontée `crate::migration::m20260822_*`.
#[tokio::test]
async fn first_down_drops_every_lot1_table() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    Migration
        .up(&manager)
        .await
        .expect("le up du lot 1 pose ses huit tables");
    Migration
        .down(&manager)
        .await
        .expect("le down du lot 1 retourne Ok(()) sur une base lot 1 uniquement");
    for (suffix, _) in TABLES {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "le down du lot 1 supprime {name}"
        );
    }
}

/// Scenario (amendement lot 2, étendu le 2026-11-22) : `migrations()` rend
/// `[lot 1, lot 2, provenance, journal d'événements, provenance des toolsets]` dans l'ordre
/// chronologique — l'ordre d'assemblage de `crate::migration::Migrator` en dépend.
#[test]
fn migrations_returns_the_five_module_entries_in_chronological_order() {
    let entries = migrations();
    let names: Vec<&str> = entries.iter().map(|entry| entry.name()).collect();
    assert_eq!(
        names, MIGRATION_NAMES,
        "les cinq entrées du module, en ordre chronologique"
    );
}

/// Scenario (amendement lot 2) : `up` pose les dix nouvelles tables avec leurs colonnes, laisse
/// les huit tables du lot 1 en place, et ne laisse aucune trace de `context_types`/`contexts` :
/// depuis l'exception du 2026-11-04 ces tables ne se créent nulle part, et le `up` du lot 2 ne
/// les supprime que conditionnellement (`if exists`) au cas où une base les aurait héritées
/// d'un état antérieur à l'amendement.
#[tokio::test]
async fn lot2_up_replaces_the_internal_tables_with_the_ten_new_tables() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    let manager = SchemaManager::new(&db);
    for (suffix, columns) in TABLES_LOT2 {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "la table {name} du lot 2 existe après up"
        );
        for column in columns {
            assert!(
                manager
                    .has_column(name.as_str(), *column)
                    .await
                    .expect("has_column probe succeeds"),
                "la table {name} porte la colonne {column}"
            );
        }
    }
    for suffix in LOT1_REPLACED {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "{name} n'existe nulle part après le up complet (exception du 2026-11-04, /AGENTS.md)"
        );
    }
    for (suffix, _) in TABLES {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "le up du lot 2 ne touche pas la table {name} du lot 1"
        );
    }
}

/// Scenario (alignement `lymaille` 0.2.0, DSD `DEC-28` révisé le 2026-11-05) :
/// `catalog_context_types` porte la colonne des agents autorisés. `kind` et `default_agent`
/// **ne sont plus des colonnes** — la nature et l'agent par défaut sont portés par le
/// `ContextType` de `lymaille` 0.2.0 dans la colonne `active` (modification en place du `up`,
/// exception `/AGENTS.md` du 2026-11-05, table jamais déployée).
#[tokio::test]
async fn lot2_catalog_context_types_porte_la_colonne_des_agents_autorises() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    let manager = SchemaManager::new(&db);
    let name = table("catalog_context_types");
    assert!(
        manager
            .has_column(name.as_str(), "allowed_agents")
            .await
            .expect("has_column probe succeeds"),
        "la table {name} porte la colonne allowed_agents (DSD `DEC-28`)"
    );
    for column in ["kind", "default_agent"] {
        assert!(
            !manager
                .has_column(name.as_str(), column)
                .await
                .expect("has_column probe succeeds"),
            "la table {name} ne porte plus la colonne {column} (lymaille 0.2.0, DSD `DEC-28` révisé)"
        );
    }
}

/// Scenario (amendement du 2026-11-11, DSD `scripts-hote` `DEC-2`) : `catalog_context_types`
/// porte la colonne des droits de script. `script_grants` (`JSON NOT NULL` par défaut
/// `{"toolsets":[],"modules":[]}`) est posée à côté de `allowed_agents` en retouche **en
/// place** de `m20261104_000001` (feature jamais déployée, exception `/AGENTS.md`). Le rejeu
/// du `up` est idempotent (`if_not_exists`) et le `down` est cohérent : la table tombe avec sa
/// colonne, aucune colonne isolée ne survit.
#[tokio::test]
async fn lot2_catalog_context_types_porte_la_colonne_des_grants_de_script() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    let manager = SchemaManager::new(&db);
    let name = table("catalog_context_types");
    assert!(
        manager
            .has_column(name.as_str(), "script_grants")
            .await
            .expect("has_column probe succeeds"),
        "la table {name} porte la colonne script_grants (DSD `scripts-hote` `DEC-2`)"
    );
    lot2()
        .up(&manager)
        .await
        .expect("le up du lot 2 rejoué retourne Ok(()) — if_not_exists sur la création");
    assert!(
        manager
            .has_column(name.as_str(), "script_grants")
            .await
            .expect("has_column probe succeeds"),
        "la colonne script_grants subsiste au rejeu du up (up idempotent)"
    );
    // `NOT NULL DEFAULT {"toolsets":[],"modules":[]}` : une ligne insérée sans la colonne la
    // porte à la valeur par défaut du contrat.
    db.execute_unprepared(&format!(
        "INSERT INTO {name} (name, version, allowed_agents, created_at) \
             VALUES ('G_t', '1.0.0', '[]', '2026-11-11T00:00:00Z')"
    ))
    .await
    .expect("une ligne sans script_grants se pose avec le défaut de la colonne");
    let mut lecture = sea_orm::sea_query::Query::select();
    lecture
        .column(sea_orm::sea_query::Alias::new("script_grants"))
        .from(sea_orm::sea_query::Alias::new(name.as_str()));
    let row = db
        .query_one(&lecture)
        .await
        .expect("la colonne relue est lisible")
        .expect("la ligne insérée est relue");
    let brut: String = row
        .try_get("", "script_grants")
        .or_else(|_| {
            row.try_get::<serde_json::Value>("", "script_grants")
                .map(|v| v.to_string())
        })
        .expect("script_grants est une colonne JSON lisible en texte");
    let rendu: serde_json::Value = serde_json::from_str(&brut).expect("le défaut posé est un JSON valide");
    assert_eq!(
        rendu,
        serde_json::json!({"toolsets": [], "modules": []}),
        "le défaut de script_grants est `{{\"toolsets\":[],\"modules\":[]}}`"
    );
    lot2()
        .down(&manager)
        .await
        .expect("le down du lot 2 retourne Ok(())");
    assert!(
        !manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "le down du lot 2 emporte la table avec sa colonne script_grants (chaîne down cohérente)"
    );
}

/// Scenarios (réalignement R10, DSD `DEC-28`, arbitrage du 2026-11-05) : « les contextes
/// portent leur type et les sessions leur contexte ». Après le `up` complet, `context_type`
/// (TEXT nullable) existe sur `catalog_contexts` et `user_contexts` (modification en place du
/// `up`, exception `/AGENTS.md`, tables jamais déployées), et `context` (TEXT nullable) existe
/// sur `sessions` — ajoutée par `ALTER TABLE` par le lot 2, jamais par une retouche du lot 1.
#[tokio::test]
async fn contexts_carry_their_type_and_sessions_their_context() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    let manager = SchemaManager::new(&db);
    for suffix in ["catalog_contexts", "user_contexts"] {
        let name = table(suffix);
        assert!(
            manager
                .has_column(name.as_str(), "context_type")
                .await
                .expect("has_column probe succeeds"),
            "la table {name} porte la colonne context_type (arbitrage DEC-28 du 2026-11-05)"
        );
    }
    assert!(
        manager
            .has_column(table("sessions").as_str(), "context")
            .await
            .expect("has_column probe succeeds"),
        "la table des sessions porte la colonne context ajoutée par le lot 2 (DEC-28)"
    );
}

/// Scenario (réalignement R10, DSD `DEC-28`) : la remontée du lot 2 retire ces colonnes —
/// `context_type` part avec les tables de contextes (elles sont du lot 2), `context` est
/// supprimée de `sessions` par le `down` du lot 2, qui l'a ajoutée : la chaîne `down` est
/// cohérente avec le `up`, et un rejeu complet repose la colonne.
#[tokio::test]
async fn lot2_rollback_removes_the_columns_it_added() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("premier up complet réussit");
    // Depuis la migration lymaille 0.4.0 du 2026-11-22, la dernière appliquée est la
    // provenance des toolsets : quatre pas de down défont la provenance des toolsets, le
    // journal, la provenance puis le lot 2.
    LymailleMigrator::down(&db, Some(4)).await.expect(
        "quatre pas de down défont la provenance des toolsets, le journal, la provenance puis le lot 2",
    );
    for suffix in ["catalog_contexts", "user_contexts"] {
        assert!(
            !manager
                .has_table(table(suffix).as_str())
                .await
                .expect("has_table probe succeeds"),
            "{suffix} est supprimée avec ses colonnes par le down du lot 2"
        );
    }
    assert!(
        manager
            .has_table(table("sessions").as_str())
            .await
            .expect("has_table probe succeeds"),
        "le down du lot 2 ne touche pas la table sessions du lot 1"
    );
    assert!(
        !manager
            .has_column(table("sessions").as_str(), "context")
            .await
            .expect("has_column probe succeeds"),
        "le down du lot 2 retire la colonne context qu'il avait ajoutée (chaîne down cohérente)"
    );
    LymailleMigrator::up(&db, None)
        .await
        .expect("le rejeu du up complet réussit après la remontée");
    assert!(
        manager
            .has_column(table("sessions").as_str(), "context")
            .await
            .expect("has_column probe succeeds"),
        "le rejeu du up repose la colonne context (ALTER gardé, idempotence du `Must` parent)"
    );
}

/// Scenarios (amendement lot 2, tâche « tests `has_table`/`has_index` d'abord ») : la
/// contrainte `UNIQUE(owner_id, name)` de `user_contexts` et les quatre index de recherche
/// (`script_errors.session_id`, `matrix_links.subject`, `matrix_link_codes.subject`,
/// `matrix_events.seen_at`) sont posés.
#[tokio::test]
async fn lot2_up_poses_the_declared_unique_constraint_and_indexes() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    let manager = SchemaManager::new(&db);
    for (index, suffix) in LOT2_INDEXES {
        let name = table(suffix);
        assert!(
            manager
                .has_index(name.as_str(), index)
                .await
                .expect("has_index probe succeeds"),
            "l'index {index} existe sur {name}"
        );
    }
}

/// `Must` (« mêmes conventions que ci-dessus », amendement lot 2) : le rejeu du `up` du lot 2
/// est idempotent. Effectif par dispatch direct (`MigrationTrait::up` sur la seconde entrée) :
/// les suppressions des tables internes passent par `if_exists` — elles n'existent plus après
/// une première application — et les créations par `if_not_exists`.
#[tokio::test]
async fn lot2_up_is_replayable_on_a_database_where_it_already_ran() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("premier up complet réussit");
    lot2()
            .up(&manager)
            .await
            .expect("le up du lot 2 rejoué retourne Ok(()) — if_exists sur les suppressions, if_not_exists sur les créations");
    for (suffix, _) in TABLES_LOT2 {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "{name} subsiste au rejeu du up du lot 2"
        );
    }
}

/// Scenario (amendement lot 2) : `down` du lot 2 supprime ses dix tables dans l'ordre inverse
/// **sans** recréer `context_types` ni `contexts`, et sans toucher aux autres tables du lot 1.
#[tokio::test]
async fn lot2_down_undoes_lot2_without_recreating_the_internal_tables() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les schémas des deux lots");
    lot2()
        .down(&manager)
        .await
        .expect("le down du lot 2 retourne Ok(())");
    for (suffix, _) in TABLES_LOT2 {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "le down du lot 2 supprime {name}"
        );
    }
    for suffix in LOT1_REPLACED {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "le down du lot 2 ne recrée pas {name} (clause « sans recréer » de l'amendement)"
        );
    }
    assert!(
        manager
            .has_table(table("sessions").as_str())
            .await
            .expect("has_table probe succeeds"),
        "les tables du lot 1 ne sont pas touchées par le down du lot 2"
    );
}

/// Scenario (amendement lot 2, par le `Migrator` d'un test) : `up` complet, remontée du lot 2
/// (`down(Some(1))`), puis `up` complet laisse le schéma lot 2 sans `context_types`/`contexts`
/// — le `down` du lot 2 ne les recrée pas (clause « sans recréer ») et son `up` ne les recrée
/// pas davantage (`if_exists` sur les suppressions, pas de création).
///
/// Le `down` complet (`None`) est de nouveau praticable depuis l'exception du 2026-11-04
/// (`/AGENTS.md`) : il n'atteint plus de drop strict de ces deux tables, et il est exercé par
/// les tests de remontée `crate::migration::m20260822_*`.
#[tokio::test]
async fn a_lot2_rollback_then_a_full_up_leaves_no_internal_context_tables() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("premier up complet réussit");
    // Quatre pas : la provenance des toolsets (migration lymaille 0.4.0 du 2026-11-22), puis
    // le journal d'événements (amendement du 2026-11-14, issue #81 lot 3), puis la provenance
    // (issue #73), puis le lot 2.
    LymailleMigrator::down(&db, Some(4))
            .await
            .expect("quatre pas de down défont la provenance des toolsets, le journal, la provenance puis le lot 2, dernières appliquées");
    LymailleMigrator::up(&db, None)
        .await
        .expect("le rejeu du up complet réussit");
    for (suffix, _) in TABLES_LOT2 {
        let name = table(suffix);
        assert!(
            manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "{name} est reposée par le rejeu"
        );
    }
    for suffix in LOT1_REPLACED {
        let name = table(suffix);
        assert!(
            !manager
                .has_table(name.as_str())
                .await
                .expect("has_table probe succeeds"),
            "{name} reste absente après down d'un pas puis up complet"
        );
    }
}

/// Scenario : « l'unicité de `agent_id` est par table, et par propriétaire pour le privé ».
#[tokio::test]
async fn agent_id_is_unique_per_table_and_per_owner_for_the_private_table() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None).await.expect("up returns Ok(())");

    insert_agent(&db, 1, "x")
        .await
        .expect("first private agent x for owner 1 inserts");
    let second = insert_agent(&db, 1, "x").await;
    assert!(
        second.is_err(),
        "le second x du même propriétaire échoue — UNIQUE(owner_id, agent_id)"
    );
    insert_agent(&db, 2, "x")
        .await
        .expect("x chez un propriétaire différent coexiste — l'unicité est par propriétaire");

    insert_catalog_agent(&db, "G_x")
        .await
        .expect("first catalog agent G_x inserts");
    let second = insert_catalog_agent(&db, "G_x").await;
    assert!(
        second.is_err(),
        "le second G_x du catalogue échoue — UNIQUE(agent_id) au catalogue"
    );
}

/// Ligne de `catalog_contexts` : `name` (`G_…`), `context` JSON et `created_at` — les colonnes
/// NOT NULL du lot 2, sans provenance (les colonnes `managed_*` ne sont pas encore posées).
async fn insert_catalog_context(db: &DatabaseConnection, name: &str) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}catalog_contexts (name, context, created_at) \
             VALUES ('{name}', '{{}}', '2026-11-13T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Ligne de `catalog_context_types` : les colonnes NOT NULL du lot 2 (`script_grants` à son
/// défaut).
async fn insert_catalog_context_type(db: &DatabaseConnection, name: &str) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}catalog_context_types (name, version, allowed_agents, created_at) \
             VALUES ('{name}', '1.0.0', '[]', '2026-11-13T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Les migrations du module jusqu'au lot 2 inclus, appliquées **directement** sur une base
/// vide (le chemin complet via le `Migrator` inclurait la provenance — la base du Scenario
/// « la migration de provenance ajoute neuf colonnes nullables » est le niveau lot 2, avec
/// des lignes déjà écrites).
async fn up_through_lot2(manager: &SchemaManager<'_>) {
    let entries = migrations();
    for entry in entries.into_iter().take(2) {
        entry
            .up(manager)
            .await
            .expect("les migrations précédentes (lot 1 puis lot 2) s'appliquent");
    }
}

/// Sonde les neuf colonnes de provenance (`has_column`), présentes ou absentes selon `voulues`.
async fn assert_provenance_columns(manager: &SchemaManager<'_>, voulues: bool) {
    for suffix in PROVENANCE_TABLES {
        let name = table(suffix);
        for column in PROVENANCE_COLUMNS {
            let present = manager
                .has_column(name.as_str(), column)
                .await
                .expect("has_column probe succeeds");
            assert_eq!(
                present, voulues,
                "colonne {column} sur {name} : présence {present}, attendue {voulues}"
            );
        }
    }
}

/// Lecture brute de `managed_by` sur une table du catalogue — `None` = la ligne existante est
/// bien « non gérée » après l'`ADD COLUMN` nullable.
async fn managed_by_de(db: &DatabaseConnection, suffix: &str) -> Option<Option<String>> {
    let mut select = sea_orm::sea_query::Query::select();
    select
        .column(sea_orm::sea_query::Alias::new("managed_by"))
        .from(sea_orm::sea_query::Alias::new(table(suffix).as_str()));
    db.query_one(&select)
        .await
        .expect("managed_by se relit")
        .map(|row| {
            row.try_get::<Option<String>>("", "managed_by")
                .expect("managed_by est une colonne TEXT nullable")
        })
}

/// Scenario (amendement du 2026-11-13, issue #73) : « la migration de provenance ajoute neuf
/// colonnes nullables ». Base au niveau lot 2 avec des lignes dans les trois tables du
/// catalogue : `up` pose `managed_by`, `managed_version`, `managed_digest` (`TEXT NULL`) sur
/// chacune, les lignes existantes valent `NULL`, et le second `up` ne fait rien
/// (`has_column` avant chaque `ALTER TABLE`, SQLite n'ayant pas `ADD COLUMN IF NOT EXISTS`).
#[tokio::test]
async fn provenance_up_ajoute_neuf_colonnes_nullables() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    up_through_lot2(&manager).await;
    insert_catalog_agent(&db, "G_a1")
        .await
        .expect("une ligne de catalog_agents préexistante");
    insert_catalog_context(&db, "G_c1")
        .await
        .expect("une ligne de catalog_contexts préexistante");
    insert_catalog_context_type(&db, "G_t1")
        .await
        .expect("une ligne de catalog_context_types préexistante");

    provenance()
        .up(&manager)
        .await
        .expect("le up de la provenance retourne Ok(()) sur une base lot 2");
    assert_provenance_columns(&manager, true).await;
    for suffix in PROVENANCE_TABLES {
        assert_eq!(
            managed_by_de(&db, suffix).await,
            Some(None),
            "la ligne préexistante de {suffix} vaut NULL après l'ADD COLUMN nullable"
        );
    }

    provenance()
        .up(&manager)
        .await
        .expect("le up rejoué ne fait rien — has_column garde chaque ALTER TABLE");
    assert_provenance_columns(&manager, true).await;
    for suffix in PROVENANCE_TABLES {
        assert_eq!(
            managed_by_de(&db, suffix).await,
            Some(None),
            "le rejeu du up ne touche pas les lignes de {suffix}"
        );
    }
}

/// Scenario (amendement du 2026-11-13, issue #73) : « le down retire les colonnes de
/// provenance ». Après application complète, le `down` de la migration retire les neuf
/// colonnes (`has_column` d'abord, strict ailleurs) et laisse les autres colonnes et les
/// lignes intactes.
#[tokio::test]
async fn provenance_down_retire_les_colonnes_de_provenance() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les trois migrations");
    insert_catalog_agent(&db, "G_a1")
        .await
        .expect("une ligne de catalog_agents");
    insert_catalog_context(&db, "G_c1")
        .await
        .expect("une ligne de catalog_contexts");
    insert_catalog_context_type(&db, "G_t1")
        .await
        .expect("une ligne de catalog_context_types");
    assert_provenance_columns(&manager, true).await;

    provenance()
        .down(&manager)
        .await
        .expect("le down de la provenance retourne Ok(())");
    assert_provenance_columns(&manager, false).await;

    // Les autres colonnes et les lignes sont intactes : les colonnes NOT NULL d'origine
    // existent et chaque table rend toujours sa ligne.
    for (suffix, column) in [
        ("catalog_agents", "agent_id"),
        ("catalog_contexts", "name"),
        ("catalog_context_types", "version"),
    ] {
        let name = table(suffix);
        assert!(
            manager
                .has_column(name.as_str(), column)
                .await
                .expect("has_column probe succeeds"),
            "le down de la provenance laisse la colonne {column} de {name} en place"
        );
        let mut select = sea_orm::sea_query::Query::select();
        select
            .expr(sea_orm::sea_query::Expr::cust("COUNT(*)"))
            .from(sea_orm::sea_query::Alias::new(name.as_str()));
        let row = db
            .query_one(&select)
            .await
            .expect("le comptage des lignes réussit")
            .expect("COUNT(*) rend une ligne");
        let count: i64 = row
            .try_get("", "COUNT(*)")
            .or_else(|_| row.try_get::<i32>("", "COUNT(*)").map(i64::from))
            .expect("le comptage est un entier");
        assert_eq!(count, 1, "la ligne préexistante de {name} est intacte");
    }
}

/// La table du journal d'événements (amendement du 2026-11-14, issue #81 lot 3) et ses
/// colonnes déclarées, plus l'index de purge par âge.
const EVENTS_TABLE: (&str, &[&str]) = (
    "session_events",
    &["session_id", "seq", "created_at", "kind", "event"],
);
const EVENTS_INDEX: &str = "idx_miryad_lymaille_session_events_created";

/// Les migrations du module jusqu'à la provenance incluse (les trois premières), appliquées
/// **directement** sur une base vide — le niveau de base du Scenario « la migration du journal
/// d'événements crée sa table ».
async fn up_through_provenance(manager: &SchemaManager<'_>) {
    let entries = migrations();
    for entry in entries.into_iter().take(3) {
        entry
            .up(manager)
            .await
            .expect("les migrations précédentes (lot 1, lot 2 puis provenance) s'appliquent");
    }
}

/// Ligne du journal posée brutalement : `session_id` + `seq` et les colonnes NOT NULL.
async fn insert_event_row(db: &DatabaseConnection, session: &str, seq: i64) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}session_events (session_id, seq, created_at, kind, event) \
             VALUES ('{session}', {seq}, '2026-11-14T00:00:00Z', 'text_delta', '{{\"a\": 1}}')"
    ))
    .await
    .map(|_| ())
}

/// Scenario (amendement du 2026-11-14, issue #81) : « la migration du journal d'événements
/// crée sa table ». Base des migrations précédentes : `up` crée `miryad_lymaille_session_events`
/// avec ses cinq colonnes et son index de purge, `IF NOT EXISTS` — le second `up` ne fait rien.
#[tokio::test]
async fn session_events_up_cree_sa_table_et_rejoue_sans_effet() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    up_through_provenance(&manager).await;

    session_events()
        .up(&manager)
        .await
        .expect("le up du journal retourne Ok(()) sur une base des migrations précédentes");
    let name = table(EVENTS_TABLE.0);
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "la table {name} existe après up"
    );
    for column in EVENTS_TABLE.1 {
        assert!(
            manager
                .has_column(name.as_str(), *column)
                .await
                .expect("has_column probe succeeds"),
            "la table {name} porte la colonne {column}"
        );
    }
    assert!(
        manager
            .has_index(name.as_str(), EVENTS_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index {EVENTS_INDEX} existe sur {name}"
    );

    session_events()
        .up(&manager)
        .await
        .expect("le up rejoué ne fait rien — if_not_exists sur la création");
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "{name} subsiste au rejeu du up (up idempotent)"
    );
}

/// Scenario (amendement du 2026-11-14, issue #81) : « le journal refuse un curseur en double ».
/// La clé primaire composite `(session_id, seq)` refuse le doublon, pas le `(session, seq)`
/// d'une autre session.
#[tokio::test]
async fn le_journal_refuse_un_curseur_en_double() {
    let db = fresh_db().await;
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les cinq migrations");
    insert_event_row(&db, "s1", 1)
        .await
        .expect("la ligne (s1, 1) se pose");
    let duplicate = insert_event_row(&db, "s1", 1).await;
    assert!(
        duplicate.is_err(),
        "le second (s1, 1) échoue — clé primaire composite (session_id, seq)"
    );
    insert_event_row(&db, "s2", 1)
        .await
        .expect("le (s2, 1) coexiste — les curseurs sont propres à chaque session");
}

/// Scenario (amendement du 2026-11-14, issue #81) : « le down retire la table du journal ».
/// Le `down` de la migration retire la table (et son index avec elle) ; après la chaîne `down`
/// complète, plus aucune table `miryad_lymaille_*` n'existe.
#[tokio::test]
async fn session_events_down_retire_la_table_du_journal() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les cinq migrations");
    // Depuis la migration lymaille 0.4.0 du 2026-11-22, deux pas défont la provenance des
    // toolsets puis le journal (les deux dernières appliquées).
    LymailleMigrator::down(&db, Some(2))
        .await
        .expect("deux pas de down défont la provenance des toolsets puis le journal");
    let name = table(EVENTS_TABLE.0);
    assert!(
        !manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "le down du journal supprime {name}"
    );
    assert!(
        !manager
            .has_index(name.as_str(), EVENTS_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index {EVENTS_INDEX} n'existe plus avec sa table"
    );

    LymailleMigrator::down(&db, None)
        .await
        .expect("le down de toute la chaîne réussit après celui du journal");
    for (suffix, _) in TABLES {
        assert!(
            !manager
                .has_table(table(suffix).as_str())
                .await
                .expect("has_table probe succeeds"),
            "plus aucune table du lot 1 : {suffix}"
        );
    }
    for (suffix, _) in TABLES_LOT2 {
        assert!(
            !manager
                .has_table(table(suffix).as_str())
                .await
                .expect("has_table probe succeeds"),
            "plus aucune table du lot 2 : {suffix}"
        );
    }
    assert!(
        !manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "la table du journal reste absente après la chaîne complète"
    );
}

/// Les trois colonnes de provenance des toolsets (migration lymaille 0.4.0 du 2026-11-22,
/// DSD `miryad-core/lymaille#DEC-32`) : une seule table du catalogue, trois colonnes
/// `TEXT NULL`.
const TOOLSET_PROVENANCE_COLUMNS: [&str; 3] = ["managed_by", "managed_version", "managed_digest"];

/// Ligne de `catalog_toolsets` : `toolset_id` (`G_…`), `version` et `created_at` — les colonnes
/// `NOT NULL` du lot 1, sans provenance (les colonnes `managed_*` ne sont pas encore posées).
async fn insert_catalog_toolset(db: &DatabaseConnection, toolset_id: &str) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}catalog_toolsets (toolset_id, version, created_at) \
             VALUES ('{toolset_id}', '1.0.0', '2026-11-22T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Les migrations du module jusqu'au journal d'événements inclus (les quatre premières),
/// appliquées **directement** sur une base vide — le niveau de base du Scenario « la migration
/// de provenance des toolsets ajoute trois colonnes nullables ».
async fn up_through_session_events(manager: &SchemaManager<'_>) {
    let entries = migrations();
    for entry in entries.into_iter().take(4) {
        entry
            .up(manager)
            .await
            .expect("les migrations précédentes (lot 1, lot 2, provenance puis journal) s'appliquent");
    }
}

/// Sonde les trois colonnes de provenance des toolsets (`has_column`), présentes ou absentes
/// selon `voulues`.
async fn assert_toolset_provenance_columns(manager: &SchemaManager<'_>, voulues: bool) {
    let name = table("catalog_toolsets");
    for column in TOOLSET_PROVENANCE_COLUMNS {
        let present = manager
            .has_column(name.as_str(), column)
            .await
            .expect("has_column probe succeeds");
        assert_eq!(
            present, voulues,
            "colonne {column} sur {name} : présence {present}, attendue {voulues}"
        );
    }
}

/// Scenario (migration lymaille 0.4.0 du 2026-11-22, DSD `DEC-32`) : « la migration de
/// provenance des toolsets ajoute trois colonnes nullables ». Base des migrations précédentes
/// avec une ligne préexistante dans `miryad_lymaille_catalog_toolsets` : `up` pose
/// `managed_by`, `managed_version`, `managed_digest` (`TEXT NULL`, un `ALTER TABLE … ADD
/// COLUMN` par colonne), la ligne existante vaut `NULL`, et le second `up` ne fait rien
/// (`has_column` avant chaque `ALTER TABLE`, SQLite n'ayant pas `ADD COLUMN IF NOT EXISTS`).
#[tokio::test]
async fn toolset_provenance_up_ajoute_trois_colonnes_nullables() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    up_through_session_events(&manager).await;
    insert_catalog_toolset(&db, "G_ts1")
        .await
        .expect("une ligne de catalog_toolsets préexistante");

    toolset_provenance().up(&manager).await.expect(
        "le up de la provenance des toolsets retourne Ok(()) sur une base des migrations précédentes",
    );
    assert_toolset_provenance_columns(&manager, true).await;
    assert_eq!(
        managed_by_de(&db, "catalog_toolsets").await,
        Some(None),
        "la ligne préexistante de catalog_toolsets vaut NULL après l'ADD COLUMN nullable"
    );

    toolset_provenance()
        .up(&manager)
        .await
        .expect("le up rejoué ne fait rien — has_column garde chaque ALTER TABLE");
    assert_toolset_provenance_columns(&manager, true).await;
    assert_eq!(
        managed_by_de(&db, "catalog_toolsets").await,
        Some(None),
        "le rejeu du up ne touche pas les lignes de catalog_toolsets"
    );
}

/// Scenario (migration lymaille 0.4.0 du 2026-11-22, DSD `DEC-32`) : « le down retire les
/// colonnes de provenance des toolsets ». Après application complète, le `down` de la migration
/// retire les trois colonnes (`has_column` d'abord, strict ailleurs), laisse les autres colonnes
/// et les lignes intactes, et ne touche pas aux colonnes de la provenance #73.
#[tokio::test]
async fn toolset_provenance_down_retire_les_colonnes_de_provenance() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    LymailleMigrator::up(&db, None)
        .await
        .expect("le up complet pose les cinq migrations");
    insert_catalog_toolset(&db, "G_ts1")
        .await
        .expect("une ligne de catalog_toolsets");
    assert_toolset_provenance_columns(&manager, true).await;

    toolset_provenance()
        .down(&manager)
        .await
        .expect("le down de la provenance des toolsets retourne Ok(())");
    assert_toolset_provenance_columns(&manager, false).await;

    // Les autres colonnes et la ligne sont intactes, et les colonnes de la provenance #73
    // (les trois tables du lot précédent) ne sont pas touchées.
    let name = table("catalog_toolsets");
    assert!(
        manager
            .has_column(name.as_str(), "toolset_id")
            .await
            .expect("has_column probe succeeds"),
        "le down de la provenance des toolsets laisse la colonne toolset_id de {name} en place"
    );
    let mut select = sea_orm::sea_query::Query::select();
    select
        .expr(sea_orm::sea_query::Expr::cust("COUNT(*)"))
        .from(sea_orm::sea_query::Alias::new(name.as_str()));
    let row = db
        .query_one(&select)
        .await
        .expect("le comptage des lignes réussit")
        .expect("COUNT(*) rend une ligne");
    let count: i64 = row
        .try_get("", "COUNT(*)")
        .or_else(|_| row.try_get::<i32>("", "COUNT(*)").map(i64::from))
        .expect("le comptage est un entier");
    assert_eq!(count, 1, "la ligne préexistante de {name} est intacte");
    assert!(
        manager
            .has_column(table("catalog_agents").as_str(), "managed_by")
            .await
            .expect("has_column probe succeeds"),
        "le down de la provenance des toolsets ne touche pas les colonnes de provenance des autres tables du catalogue (issue #73)"
    );
}

// ── Amendement du 2026-12-27 (DSD `miryad-core/lymaille#DEC-39`, tâche 0.11.0) : les types de
// contexte d'utilisateur ────────────────────────────────────────────────────────────────────────

/// La sixième migration du module n'est pas dans [`migrations`] : la chaîne centrale
/// (`crate::migration::Migrator`) assemble `migrations()` en milieu de liste — avant les entrées
/// des stores — et cette migration, postérieure à toutes, est rendue par la fonction dédiée
/// `user_context_types_migrations()` pour aller en **toute fin de liste**. Dispatch par cette
/// fonction, même motif que [`lot2`].
fn user_context_types() -> Box<dyn MigrationTrait> {
    let entries = user_context_types_migrations();
    assert_eq!(
        entries.len(),
        1,
        "la fonction dédiée rend l'entrée des types de contexte d'utilisateur"
    );
    entries
        .into_iter()
        .next()
        .expect("la liste dédiée n'est jamais vide")
}

/// Design de l'amendement 2026-12-27 : `migrations()` du module reste les **cinq** entrées
/// assemblées en milieu de chaîne centrale — la migration dédiée n'y figure pas (sinon l'ordre
/// chronologique de la chaîne centrale serait rompu : les entrées des stores
/// `m20261205_*`/`m20261212_000001` lui sont postérieures).
#[test]
fn la_migration_des_types_personnels_n_est_pas_dans_migrations() {
    assert!(
        !migrations()
            .iter()
            .any(|entree| entree.name() == "m20261227_000001_lymaille_user_context_types"),
        "migrations() du module reste les cinq entrées du `Must` (lot 1, lot 2, provenance #73, journal #81, provenance des toolsets 0.4.0)"
    );
}

/// Colonnes de `miryad_lymaille_user_context_types` (contrat `Must` de
/// `../definitions/private_context_type.sdd`, amendement du 2026-12-27) : **aucune** colonne
/// `script_grants` — un type privé n'accorde aucun droit de script.
const USER_CONTEXT_TYPES_COLUMNS: [&str; 8] = [
    "id",
    "owner_id",
    "name",
    "version",
    "allowed_agents",
    "active",
    "draft",
    "created_at",
];

/// L'index unique `(owner_id, name)` — même motif que `uq_miryad_lymaille_user_contexts_owner_name`
/// du lot 2, sondé comme les autres par `has_index`.
const USER_CONTEXT_TYPES_INDEX: &str = "uq_miryad_lymaille_user_context_types_owner_name";

/// Ligne de `user_context_types` : `owner_id` + `name` et les colonnes NOT NULL.
async fn insert_user_context_type(
    db: &DatabaseConnection,
    owner_id: i64,
    name: &str,
) -> Result<(), sea_orm::DbErr> {
    db.execute_unprepared(&format!(
        "INSERT INTO {TABLE_PREFIX}user_context_types (owner_id, name, version, allowed_agents, created_at) \
             VALUES ({owner_id}, '{name}', '1.0.0', '[]', '2026-12-27T00:00:00Z')"
    ))
    .await
    .map(|_| ())
}

/// Scenario (amendement du 2026-12-27, DSD `DEC-39`) : « up crée la table des types de contexte
/// d'utilisateur avec son unicité ». `has_table`/`has_column`/`has_index` sur la table et les huit
/// colonnes du contrat ; le rejeu du `up` est idempotent (`if_not_exists`, règle du `Must` parent).
#[tokio::test]
async fn user_context_types_up_cree_sa_table_avec_son_uninite() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    user_context_types()
        .up(&manager)
        .await
        .expect("le up retourne Ok(()) sur une base vide");
    let name = table("user_context_types");
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "la table {name} existe après up"
    );
    for colonne in USER_CONTEXT_TYPES_COLUMNS {
        assert!(
            manager
                .has_column(name.as_str(), colonne)
                .await
                .expect("has_column probe succeeds"),
            "la table {name} porte la colonne {colonne}"
        );
    }
    assert!(
        !manager
            .has_column(name.as_str(), "script_grants")
            .await
            .expect("has_column probe succeeds"),
        "la table {name} ne porte aucune colonne script_grants (DSD `DEC-39` : un type privé \
         n'accorde aucun droit de script)"
    );
    assert!(
        manager
            .has_index(name.as_str(), USER_CONTEXT_TYPES_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index unique (owner_id, name) {USER_CONTEXT_TYPES_INDEX} existe sur {name}"
    );

    user_context_types()
        .up(&manager)
        .await
        .expect("le up rejoué retourne Ok(()) — if_not_exists sur la création");
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "{name} subsiste au rejeu du up (up idempotent)"
    );
}

/// Scenario (contrat `Must` de `../definitions/private_context_type.sdd`) : « unicité
/// (`owner_id`, `name`) » — le doublon du même propriétaire échoue, le même nom chez un autre
/// propriétaire coexiste (même motif que `agents` et `toolsets` du lot 1).
#[tokio::test]
async fn l_unicite_des_types_personnels_est_par_proprietaire() {
    let db = fresh_db().await;
    user_context_types()
        .up(&SchemaManager::new(&db))
        .await
        .expect("le up pose la table");
    insert_user_context_type(&db, 1, "forge")
        .await
        .expect("première ligne de owner 1");
    let doublon = insert_user_context_type(&db, 1, "forge").await;
    assert!(
        doublon.is_err(),
        "le second forge du même propriétaire échoue — UNIQUE(owner_id, name)"
    );
    insert_user_context_type(&db, 2, "forge")
        .await
        .expect("forge chez un propriétaire différent coexiste — l'unicité est par propriétaire");
}

/// Scenario (amendement du 2026-12-27) : « down symétrique » — le `down` strict retire la table
/// (et son index avec elle, les deux backends lient l'index à sa table), comme le `down` du
/// journal d'événements.
#[tokio::test]
async fn user_context_types_down_supprime_sa_table() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    user_context_types()
        .up(&manager)
        .await
        .expect("le up pose la table");
    user_context_types()
        .down(&manager)
        .await
        .expect("le down retourne Ok(())");
    let name = table("user_context_types");
    assert!(
        !manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "le down supprime {name}"
    );
    assert!(
        !manager
            .has_index(name.as_str(), USER_CONTEXT_TYPES_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index {USER_CONTEXT_TYPES_INDEX} n'existe plus avec sa table"
    );
}

/// Dispatch de la fonction dédiée `images_migrations()` (tâche 0.11.0 images, amendement du
/// 2026-12-28) — même motif effectif que [`lot2`], pour que les rejeux `up`/`down` émettent
/// réellement leur DDL. Appelable avant implémentation : l'assertion de longueur échoue sur
/// l'entrée manquante — comportement absent, pas erreur de construction.
fn images() -> Box<dyn MigrationTrait> {
    let entries = images_migrations();
    assert_eq!(
        entries.len(),
        1,
        "la fonction dédiée rend l'entrée de la table des images"
    );
    entries
        .into_iter()
        .next()
        .expect("la liste dédiée n'est jamais vide")
}

/// Design de la tâche images (`src/lymaille/migration.sdd`, `Must` « 0.11.0 images ») :
/// `migrations()` du module reste les **cinq** entrées assemblées en milieu de chaîne centrale —
/// la migration des images n'y figure pas (sinon l'ordre chronologique de la chaîne centrale
/// serait rompu : elle est postérieure à toutes, comme [`user_context_types`]).
#[test]
fn la_migration_des_images_n_est_pas_dans_migrations() {
    assert!(
        !migrations()
            .iter()
            .any(|entree| entree.name() == "m20261228_000001_lymaille_images"),
        "migrations() du module reste les cinq entrées du `Must` (lot 1, lot 2, provenance #73, \
         journal #81, provenance des toolsets 0.4.0)"
    );
}

/// Colonnes de `miryad_lymaille_images` (`Must` de `../migration.sdd`, « 0.11.0 images ») :
/// `id`, `session_id`, `media_type`, `bytes` binaire, `created_at`.
const IMAGES_COLUMNS: [&str; 5] = ["id", "session_id", "media_type", "bytes", "created_at"];

/// L'index sur `session_id` — sondé comme les autres par `has_index`.
const IMAGES_INDEX: &str = "idx_miryad_lymaille_images_session";

/// Scenario (tâche 0.11.0 images, `Must` de `../migration.sdd`) : « up crée la table des
/// images » — `has_table`/`has_column`/`has_index` sur la table, les cinq colonnes du contrat et
/// l'index sur `session_id` ; le type déclaré de `bytes` est binaire (le backend SQLite rend
/// `ColumnDef::binary()` en `blob`). Le rejeu du `up` est idempotent (`if_not_exists`, règle du
/// `Must` parent).
#[tokio::test]
async fn images_up_cree_sa_table_et_son_index() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    images()
        .up(&manager)
        .await
        .expect("le up retourne Ok(()) sur une base vide");
    let name = table("images");
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "la table {name} existe après up"
    );
    for colonne in IMAGES_COLUMNS {
        assert!(
            manager
                .has_column(name.as_str(), colonne)
                .await
                .expect("has_column probe succeeds"),
            "la table {name} porte la colonne {colonne}"
        );
    }
    // Le type déclaré de `bytes` est binaire : la sonde lit la déclaration rendue par le schéma.
    let rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!("SELECT type FROM pragma_table_info('{name}') WHERE name = 'bytes'"),
            Vec::<Value>::new(),
        ))
        .await
        .expect("pragma_table_info succeeds");
    let type_bytes = rows
        .first()
        .and_then(|row| row.try_get::<String>("", "type").ok())
        .unwrap_or_default();
    assert!(
        type_bytes.to_ascii_lowercase().contains("blob"),
        "la colonne bytes est déclarée binaire (déclaration SQLite : {type_bytes})"
    );
    assert!(
        manager
            .has_index(name.as_str(), IMAGES_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index sur session_id {IMAGES_INDEX} existe sur {name}"
    );
    images()
        .up(&manager)
        .await
        .expect("le up rejoué retourne Ok(()) — if_not_exists sur la création");
    assert!(
        manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "{name} subsiste au rejeu du up (up idempotent)"
    );
}

/// `Must` (`../migration.sdd`, « 0.11.0 images », amendement du 2026-12-28) : l'`id` de
/// `miryad_lymaille_images` est une **clé primaire TEXT** (uuid v4 généré par le port,
/// `../interactive/images.sdd`), pas un entier auto-incrémenté. Sonde sur `pragma_table_info` :
/// le type déclaré est `TEXT` et la colonne porte le rang de clé primaire.
#[tokio::test]
async fn l_id_des_images_est_text_cle_primaire() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    images().up(&manager).await.expect("le up pose la table");
    let name = table("images");
    let rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!("SELECT type, pk FROM pragma_table_info('{name}') WHERE name = 'id'"),
            Vec::<Value>::new(),
        ))
        .await
        .expect("pragma_table_info succeeds");
    let row = rows.first().expect("la colonne id de la table des images existe");
    let type_id = row
        .try_get::<String>("", "type")
        .expect("le type déclaré se lit en texte");
    assert_eq!(
        type_id.to_ascii_uppercase(),
        "TEXT",
        "l'id des images est déclaré TEXT (uuid v4), pas un entier auto-incrémenté"
    );
    let pk = row
        .try_get::<i64>("", "pk")
        .expect("le rang de clé primaire se lit");
    assert_eq!(
        pk, 1,
        "l'id des images est la clé primaire de {name} (rang 1 dans pragma_table_info)"
    );
}

/// Scenario (tâche 0.11.0 images) : « down strict » — le `down` strict retire la table (et son
/// index avec elle, les deux backends lient l'index à sa table), comme le `down` du journal
/// d'événements.
#[tokio::test]
async fn images_down_supprime_sa_table() {
    let db = fresh_db().await;
    let manager = SchemaManager::new(&db);
    images().up(&manager).await.expect("le up pose la table");
    images().down(&manager).await.expect("le down retourne Ok(())");
    let name = table("images");
    assert!(
        !manager
            .has_table(name.as_str())
            .await
            .expect("has_table probe succeeds"),
        "le down supprime {name}"
    );
    assert!(
        !manager
            .has_index(name.as_str(), IMAGES_INDEX)
            .await
            .expect("has_index probe succeeds"),
        "l'index {IMAGES_INDEX} n'existe plus avec sa table"
    );
}
