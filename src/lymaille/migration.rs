//! Migrations SeaORM internes du module `lymaille` (`src/lymaille/migration.sdd`).
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/lymaille/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261103_000001_create_lymaille_tables";

/// Préfixe complet des tables du module (`src/lymaille/migration.sdd` `Must`).
const TABLE_PREFIX: &str = "miryad_lymaille_";

/// Migrations du module à assembler par l'hôte (`src/migration/mod.sdd`, amendement `lymaille`) :
/// le lot 1, puis le lot 2, puis la provenance du catalogue, puis le journal d'événements, puis
/// la provenance des toolsets (amendements lot 2 du 2026-11-03, du 2026-11-13 de l'issue #73, du
/// 2026-11-14 de l'issue #81 lot 3 et du 2026-11-22 de la migration `lymaille` 0.4.0), en ordre
/// chronologique.
#[must_use]
pub fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![
        Box::new(Migration),
        Box::new(m20261104_000001_lymaille_lot2::Migration),
        Box::new(m20261113_000001_lymaille_provenance::Migration),
        Box::new(m20261114_000001_lymaille_session_events::Migration),
        Box::new(m20261122_000001_lymaille_toolset_provenance::Migration),
    ]
}

/// Sixième migration du module — « Amendement du 2026-12-27 (DSD
/// `miryad-core/lymaille#DEC-39`, tâche 0.11.0 de `src/lymaille/migration.sdd`) » : les types de
/// contexte **personnels** (`miryad_lymaille_user_context_types`, contrat de
/// `./definitions/private_context_type.sdd`). Rendue **séparément** de [`migrations`] : la chaîne
/// centrale (`crate::migration::Migrator`) assemble `migrations()` en milieu de liste — avant les
/// entrées des stores (`../store/draft_migration.sdd`, `../store/agent_migration.sdd`) — et cette
/// migration, postérieure à toutes, doit aller en **toute fin de liste** sans rompre l'ordre
/// chronologique de la chaîne centrale (règle `mYYYYMMDD_NNNNNN_nom` de `../migration/mod.sdd`).
/// Même motif que `../store/draft_migration.sdd` et `../store/agent_migration.sdd` : une fonction
/// dédiée, enchaînée en fin de liste par le `Migrator` central.
#[must_use]
pub(crate) fn user_context_types_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(m20261227_000001_lymaille_user_context_types::Migration)]
}

/// Septième migration du module — « Amendement du 2026-12-28 (tâche 0.11.0 images de
/// `src/lymaille/migration.sdd`, `src/lymaille/interactive/images.sdd`) » : les octets des
/// images des conversations (`miryad_lymaille_images`). Rendue **séparément** de [`migrations`],
/// même motif que [`user_context_types_migrations`] : enchaînée en **toute fin de liste** par le
/// `Migrator` central.
#[must_use]
pub(crate) fn images_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(m20261228_000001_lymaille_images::Migration)]
}

/// Première migration du module (lot 1) : pose les huit tables puis les index. Les tables
/// internes `context_types` et `contexts` ne sont plus dans sa liste : exception du 2026-11-04
/// (`/AGENTS.md`, feature jamais déployée), amendement en place autorisé, remplacées par les
/// tables du lot 2.
struct Migration;

/// Nom de table complet : `TABLE_PREFIX` + suffixe.
fn table_name(suffix: &str) -> String {
    format!("{TABLE_PREFIX}{suffix}")
}

/// Colonne `id` INTEGER PK auto-incrémentée (`Must`).
fn id() -> ColumnDef {
    ColumnDef::new(Alias::new("id"))
        .integer()
        .not_null()
        .auto_increment()
        .primary_key()
        .to_owned()
}

/// Colonne texte `NOT NULL` (identifiants, kinds, références).
fn text(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).text().not_null().to_owned()
}

/// Colonne texte `NOT NULL UNIQUE` — unicité monocolonne du catalogue et des noms
/// (`Must` : `agent_id`/`toolset_id`/`name` **UNIQUE**).
fn unique_text(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name))
        .text()
        .not_null()
        .unique_key()
        .to_owned()
}

/// Colonne `INTEGER NOT NULL` (`owner_id`, `users.id` sans `FOREIGN KEY`, `Must`).
fn owner(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).integer().not_null().to_owned()
}

/// Colonne `INTEGER NOT NULL` sans sémantique de propriétaire (durées de `mcp_servers`,
/// amendement lot 2).
fn number(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).integer().not_null().to_owned()
}

/// Colonne texte nullable (références sans NOT NULL dans l'amendement lot 2 : `auth_ref`,
/// `matrix_rooms`, `script_errors`).
fn opt_text(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).text().to_owned()
}

/// Colonne `INTEGER` nullable (`turn` de `script_errors`, amendement lot 2).
fn opt_number(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).integer().to_owned()
}

/// Colonne JSON `NOT NULL` — la valeur sérialisée est la source de vérité (DSD `DEC-17`).
fn json(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).json().not_null().to_owned()
}

/// Colonne JSON nullable (`active` / `draft` des toolsets, DSD `DEC-18`).
fn opt_json(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name)).json().to_owned()
}

/// Colonne `TIMESTAMP WITH TIME ZONE NOT NULL`, sans défaut serveur (`Must not` : le
/// peuplement incombe au consommateur).
fn timestamp(name: &str) -> ColumnDef {
    ColumnDef::new(Alias::new(name))
        .timestamp_with_time_zone()
        .not_null()
        .to_owned()
}

/// Spécification d'une table : suffixe, colonnes, colonnes de la clé primaire. Une `id`
/// PK auto-incrémentée porte sa clé primaire en ligne ; les autres (dont les PK composées
/// de `sessions` et `memories`) sont posées par la liste `primary_key`.
struct TableSpec {
    suffix: &'static str,
    columns: Vec<ColumnDef>,
    primary_key: &'static [&'static str],
}

/// Les huit tables du `Must`, dans l'ordre de `up` (`down` le parcourt à l'envers). Aucune
/// `FOREIGN KEY` (couplage lâche, comme `owner_id` de `miryad_workflow_definitions`).
fn table_specs() -> Vec<TableSpec> {
    let mut specs = definition_table_specs();
    specs.extend(store_table_specs());
    specs
}

/// Tables des définitions : catalogue (sans propriétaire) et privé (`owner_id`), plus
/// `profiles` et `providers`.
fn definition_table_specs() -> Vec<TableSpec> {
    vec![
        TableSpec {
            suffix: "catalog_agents",
            columns: vec![
                id(),
                unique_text("agent_id"),
                text("kind"),
                text("profile"),
                json("definition"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
        TableSpec {
            suffix: "agents",
            columns: vec![
                id(),
                owner("owner_id"),
                text("agent_id"),
                text("kind"),
                text("profile"),
                json("definition"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
        TableSpec {
            suffix: "catalog_toolsets",
            columns: vec![
                id(),
                unique_text("toolset_id"),
                text("version"),
                opt_json("active"),
                opt_json("draft"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
        TableSpec {
            suffix: "toolsets",
            columns: vec![
                id(),
                owner("owner_id"),
                text("toolset_id"),
                text("version"),
                opt_json("active"),
                opt_json("draft"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
        TableSpec {
            suffix: "profiles",
            columns: vec![
                id(),
                unique_text("name"),
                json("profile"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
        TableSpec {
            suffix: "providers",
            columns: vec![
                id(),
                unique_text("name"),
                text("kind"),
                text("level"),
                json("provider"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        },
    ]
}

/// Tables des stores d'exécution : `sessions` et `memories` (PK composées). Les tables internes
/// `context_types` et `contexts` ne se créent plus : exception du 2026-11-04 (`/AGENTS.md`,
/// feature jamais déployée), amendement en place — remplacées par `catalog_context_types`,
/// `catalog_contexts` et `user_contexts` du lot 2 (DSD `DEC-20`).
fn store_table_specs() -> Vec<TableSpec> {
    vec![
        TableSpec {
            suffix: "sessions",
            columns: vec![
                text("subject"),
                text("session_id"),
                text("kind"),
                text("state"),
                timestamp("updated_at"),
            ],
            primary_key: &["subject", "session_id"],
        },
        TableSpec {
            suffix: "memories",
            columns: vec![
                text("subject"),
                text("level"),
                text("reference"),
                text("memory_id"),
                json("memory"),
            ],
            primary_key: &["subject", "level", "reference", "memory_id"],
        },
    ]
}

/// Contraintes d'unicité composites posées comme index nommés (`Must` : le privé est
/// `UNIQUE(owner_id, …)`, pas une unicité monocolonne). Noms choisis à l'implémentation, la
/// spec ne les nomme pas (précédent `matrix::store::migration`).
const UNIQUE_INDEXES: [(&str, &str, &[&str]); 2] = [
    (
        "uq_miryad_lymaille_agents_owner_agent",
        "agents",
        &["owner_id", "agent_id"],
    ),
    (
        "uq_miryad_lymaille_toolsets_owner_toolset",
        "toolsets",
        &["owner_id", "toolset_id"],
    ),
];

/// Index de recherche (`Must`) : (`subject`, `updated_at`) sur `sessions`.
const INDEXES: [(&str, &str, &[&str]); 1] = [(
    "idx_miryad_lymaille_sessions_subject_updated",
    "sessions",
    &["subject", "updated_at"],
)];

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for spec in table_specs() {
            let mut statement = Table::create();
            statement
                .table(Alias::new(table_name(spec.suffix)))
                .if_not_exists();
            for column in spec.columns {
                statement.col(column);
            }
            if !spec.primary_key.is_empty() {
                let mut primary_key = Index::create();
                for column in spec.primary_key {
                    primary_key.col(Alias::new(*column));
                }
                statement.primary_key(&mut primary_key);
            }
            manager.create_table(statement.take()).await?;
        }
        for (name, suffix, columns) in UNIQUE_INDEXES {
            let mut index = Index::create();
            index
                .unique()
                .if_not_exists()
                .name(name)
                .table(Alias::new(table_name(suffix)));
            for column in columns {
                index.col(Alias::new(*column));
            }
            manager.create_index(index.take()).await?;
        }
        for (name, suffix, columns) in INDEXES {
            let mut index = Index::create();
            index
                .if_not_exists()
                .name(name)
                .table(Alias::new(table_name(suffix)));
            for column in columns {
                index.col(Alias::new(*column));
            }
            manager.create_index(index.take()).await?;
        }
        Ok(())
    }

    /// Remontée stricte, non idempotent (règle de `src/migration/mod.sdd`) : `drop_table` sans
    /// `if_exists`, tables dans l'ordre inverse de `up`.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for spec in table_specs().iter().rev() {
            manager
                .drop_table(
                    Table::drop()
                        .table(Alias::new(table_name(spec.suffix)))
                        .to_owned(),
                )
                .await?;
        }
        Ok(())
    }
}

/// Seconde migration du module — « Amendement lot 2 » du `src/lymaille/migration.sdd` : remplace
/// les deux tables internes du lot 1 (`context_types`, `contexts`, aucune donnée de production,
/// la feature n'est pas déployée) par les tables à identifiant entier lues par les stores du lot 2
/// (DSD `DEC-20`), et pose les tables MCP, journal d'écriture, audit et pont Matrix. Module nommé
/// du nom de suivi, comme les fichiers de `crate::migration` ; la migration du lot 1 reste
/// immuable, c'est ici que passe le changement de schéma.
///
/// Mêmes conventions que le lot 1 : préfixe `miryad_lymaille_`, `if_not_exists` sur les créations,
/// JSON en `ColumnDef::json()`, aucune `FOREIGN KEY`, aucun défaut serveur d'horodatage. Les
/// tables `matrix_*` sont créées même sans la feature `matrix` — le schéma ne dépend pas des
/// features. Colonnes d'horodatage toutes `NOT NULL` (peuplement à l'écriture, jamais serveur) ;
/// les colonnes que l'amendement liste sans `NOT NULL` (références du pont Matrix, colonnes de
/// `script_errors` hors `id`, `auth_ref`) restent nullables.
mod m20261104_000001_lymaille_lot2 {
    use sea_orm_migration::prelude::*;

    use super::{
        TableSpec, id, json, number, opt_json, opt_number, opt_text, owner, table_name, text, timestamp,
        unique_text,
    };

    /// Nom de migration (`src/lymaille/migration.sdd`, amendement lot 2), explicite : le
    /// `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261104_000001_lymaille_lot2";

    /// Les deux tables internes remplacées par celles de ce `up`, dans l'ordre de déclaration du
    /// lot 1. Depuis l'exception du 2026-11-04 (`/AGENTS.md`, feature jamais déployée) le `up` du
    /// lot 1 ne les crée plus : leur suppression ici n'est plus qu'un nettoyage conditionnel
    /// (`if_exists`) pour une base ayant hérité d'un état antérieur à l'amendement.
    const REPLACED: [&str; 2] = ["context_types", "contexts"];

    /// Seconde migration du module, rendue par `super::migrations()` en second.
    pub(super) struct Migration;

    /// Colonnes de `catalog_context_types` : la forme catalogue (`id`, `name` unique, `version`,
    /// versions actives et brouillon, horodatage) plus `allowed_agents`, colonne DEC-28 portée par
    /// le type depuis `lymaille` 0.2.0 (`DSD DEC-28` révisé le 2026-11-05 : nature et agent par
    /// défaut vivent dans le `ContextType` amont, colonne `active`, plus par des colonnes —
    /// modification en place, exception `/AGENTS.md` du 2026-11-05, table jamais déployée), plus
    /// `script_grants` (amendement du 2026-11-11, DSD `scripts-hote` `DEC-2` : objet JSON
    /// `{"toolsets":[…],"modules":[…]}` des droits accordés aux scripts, `NOT NULL` par défaut
    /// droits vides — retouche **en place** de cette migration, exception `/AGENTS.md` à poser,
    /// feature jamais déployée). Contrat de l'entité : `../definitions/context_type.sdd`.
    fn context_type_columns() -> Vec<ColumnDef> {
        vec![
            id(),
            unique_text("name"),
            text("version"),
            json("allowed_agents"),
            ColumnDef::new(Alias::new("script_grants"))
                .json()
                .not_null()
                .default(Expr::val(serde_json::json!({ "toolsets": [], "modules": [] })))
                .to_owned(),
            opt_json("active"),
            opt_json("draft"),
            timestamp("created_at"),
        ]
    }

    /// Les dix tables de l'amendement, dans l'ordre de `up` (`down` le parcourt à l'envers).
    /// `catalog_context_types` et `catalog_contexts` suivent la forme catalogue (PK entière, nom
    /// unique) — les noms des deux tables portent le `G_` du catalogue (grammaire `lymaille`
    /// 0.2.0 `[A-Za-z0-9_-]+`, arbitrage du 2026-11-05 qui renverse l'option (a) du 2026-11-04,
    /// `../definitions/context_type.sdd`) ;
    /// `user_contexts` la forme privée (`owner_id`, unicité par propriétaire) ;
    /// `write_journal` a une PK composée (spec `../store/write_journal.sdd`).
    fn table_specs() -> Vec<TableSpec> {
        vec![
            TableSpec {
                suffix: "catalog_context_types",
                columns: context_type_columns(),
                primary_key: &[],
            },
            TableSpec {
                suffix: "catalog_contexts",
                columns: vec![
                    id(),
                    unique_text("name"),
                    json("context"),
                    opt_text("context_type"),
                    timestamp("created_at"),
                ],
                primary_key: &[],
            },
            TableSpec {
                suffix: "user_contexts",
                columns: vec![
                    id(),
                    owner("owner_id"),
                    text("name"),
                    opt_text("context_type"),
                    json("context"),
                    timestamp("created_at"),
                ],
                primary_key: &[],
            },
            TableSpec {
                suffix: "mcp_servers",
                columns: vec![
                    id(),
                    unique_text("name"),
                    text("url"),
                    number("request_timeout_secs"),
                    number("connect_timeout_secs"),
                    text("auth_mode"),
                    opt_text("auth_ref"),
                    json("allowed_groups"),
                    timestamp("created_at"),
                ],
                primary_key: &[],
            },
            TableSpec {
                suffix: "write_journal",
                columns: vec![
                    text("run_key"),
                    text("step_key"),
                    text("op_key"),
                    json("result"),
                    timestamp("created_at"),
                ],
                primary_key: &["run_key", "step_key", "op_key"],
            },
            TableSpec {
                suffix: "script_errors",
                columns: vec![
                    id(),
                    opt_text("subject"),
                    opt_text("session_id"),
                    opt_number("turn"),
                    opt_text("class"),
                    opt_text("text"),
                    timestamp("at"),
                ],
                primary_key: &[],
            },
            TableSpec {
                suffix: "matrix_links",
                columns: vec![text("mxid"), text("subject"), timestamp("created_at")],
                primary_key: &["mxid"],
            },
            TableSpec {
                suffix: "matrix_link_codes",
                columns: vec![text("code_hash"), text("subject"), timestamp("expires_at")],
                primary_key: &["code_hash"],
            },
            TableSpec {
                suffix: "matrix_rooms",
                columns: vec![
                    text("room_id"),
                    opt_text("subject"),
                    opt_text("session_id"),
                    opt_text("agent_id"),
                    timestamp("updated_at"),
                ],
                primary_key: &["room_id"],
            },
            TableSpec {
                suffix: "matrix_events",
                columns: vec![text("event_id"), timestamp("seen_at")],
                primary_key: &["event_id"],
            },
        ]
    }

    /// Unicité privée posée comme index unique nommé (`UNIQUE(owner_id, name)` de `user_contexts`,
    /// même motif que `agents` et `toolsets` du lot 1).
    const UNIQUE_INDEXES: [(&str, &str, &[&str]); 1] = [(
        "uq_miryad_lymaille_user_contexts_owner_name",
        "user_contexts",
        &["owner_id", "name"],
    )];

    /// Index de recherche des tables du lot 2 (`script_errors.session_id`,
    /// `matrix_links.subject`, `matrix_link_codes.subject`, `matrix_events.seen_at`).
    const INDEXES: [(&str, &str, &[&str]); 4] = [
        (
            "idx_miryad_lymaille_script_errors_session",
            "script_errors",
            &["session_id"],
        ),
        (
            "idx_miryad_lymaille_matrix_links_subject",
            "matrix_links",
            &["subject"],
        ),
        (
            "idx_miryad_lymaille_matrix_link_codes_subject",
            "matrix_link_codes",
            &["subject"],
        ),
        (
            "idx_miryad_lymaille_matrix_events_seen_at",
            "matrix_events",
            &["seen_at"],
        ),
    ];

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            // Suppression conditionnelle des tables internes héritées : depuis l'exception du
            // 2026-11-04 (`/AGENTS.md`) le `up` du lot 1 ne les crée plus, elles n'existent donc
            // sur aucune base neuve — `if_exists` garde ce `up` idempotent et vert dans les deux
            // états (règle du `Must` parent : les créations sont `if_not_exists`, les `down` sont
            // stricts, les suppressions d'`up` restent conditionnelles).
            for suffix in REPLACED {
                manager
                    .drop_table(
                        Table::drop()
                            .table(Alias::new(table_name(suffix)))
                            .if_exists()
                            .to_owned(),
                    )
                    .await?;
            }
            for spec in table_specs() {
                let mut statement = Table::create();
                statement
                    .table(Alias::new(table_name(spec.suffix)))
                    .if_not_exists();
                for column in spec.columns {
                    statement.col(column);
                }
                if !spec.primary_key.is_empty() {
                    let mut primary_key = Index::create();
                    for column in spec.primary_key {
                        primary_key.col(Alias::new(*column));
                    }
                    statement.primary_key(&mut primary_key);
                }
                manager.create_table(statement.take()).await?;
            }
            for (name, suffix, columns) in UNIQUE_INDEXES {
                let mut index = Index::create();
                index
                    .unique()
                    .if_not_exists()
                    .name(name)
                    .table(Alias::new(table_name(suffix)));
                for column in columns {
                    index.col(Alias::new(*column));
                }
                manager.create_index(index.take()).await?;
            }
            for (name, suffix, columns) in INDEXES {
                let mut index = Index::create();
                index
                    .if_not_exists()
                    .name(name)
                    .table(Alias::new(table_name(suffix)));
                for column in columns {
                    index.col(Alias::new(*column));
                }
                manager.create_index(index.take()).await?;
            }
            // Réalignement R10 (DSD `DEC-28`, arbitrage du 2026-11-05) : le lot 2 **ajoute** la
            // colonne `context` TEXT NULL à `sessions` (le contexte sur lequel la session est
            // ouverte, immuable après l'ouverture), par `ALTER TABLE … ADD COLUMN` portable —
            // jamais par une retouche du lot 1. Le rejeu du `Must` parent (idempotence) garde
            // l'ajout par `has_column` : sans ce garde, le second `up` échouerait sur une colonne
            // déjà présente.
            if !manager
                .has_column(table_name("sessions").as_str(), "context")
                .await?
            {
                manager
                    .alter_table(
                        Table::alter()
                            .table(Alias::new(table_name("sessions")))
                            .add_column(opt_text("context"))
                            .to_owned(),
                    )
                    .await?;
            }
            Ok(())
        }

        /// Remontée stricte, non idempotent (règle de `src/migration/mod.sdd`) : colonne `context`
        /// de `sessions` retirée d'abord (c'est le lot 2 qui l'a ajoutée — R10, chaîne `down`
        /// cohérente), puis `drop_table` sans `if_exists`, tables dans l'ordre inverse de `up`,
        /// **sans** recréer `context_types` ni `contexts` (clause de l'amendement lot 2 : la
        /// suppression des tables internes n'est annulée par aucun `down` — leur réapparition
        /// relève d'un acte manuel).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            manager
                .alter_table(
                    Table::alter()
                        .table(Alias::new(table_name("sessions")))
                        .drop_column(Alias::new("context"))
                        .to_owned(),
                )
                .await?;
            for spec in table_specs().iter().rev() {
                manager
                    .drop_table(
                        Table::drop()
                            .table(Alias::new(table_name(spec.suffix)))
                            .to_owned(),
                    )
                    .await?;
            }
            Ok(())
        }
    }
}

/// Troisième migration du module — « Amendement du 2026-11-13 (issue #73) » du
/// `src/lymaille/migration.sdd` : la **provenance du catalogue**. Trois colonnes `TEXT NULL` —
/// `managed_by`, `managed_version`, `managed_digest` — sur chacune des trois tables publiées par
/// l'hôte (`catalog_context_types`, `catalog_contexts`, `catalog_agents`), lues par
/// `../store/publish.sdd` pour le chemin système create-only. Nouvelle migration (règle par
/// défaut de `/AGENTS.md`, aucune exception) : les deux migrations committées restent immuables.
/// Une instruction `ALTER TABLE … ADD COLUMN` par colonne, portable SQLite et PostgreSQL, gardée
/// par `has_column` avant chaque ajout (idempotent — SQLite n'a pas `ADD COLUMN IF NOT EXISTS`) ;
/// les lignes existantes valent `NULL` (« non gérée »). Aucun index ; aucune autre table ni
/// colonne ne change (la colonne `profile` des agents est hors de ce lot, issue #75).
mod m20261113_000001_lymaille_provenance {
    use sea_orm_migration::prelude::*;

    use super::{opt_text, table_name};

    /// Nom de migration (`src/lymaille/migration.sdd`, amendement du 2026-11-13), explicite : le
    /// `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261113_000001_lymaille_provenance";

    /// Les trois tables du catalogue publiables par l'hôte (contrat d'emploi :
    /// `../store/publish.sdd`).
    const TABLES: [&str; 3] = ["catalog_context_types", "catalog_contexts", "catalog_agents"];

    /// Les trois colonnes de provenance, dans l'ordre de pose (`managed_by` = marque de la
    /// source, `managed_version` = version publiée, `managed_digest` = empreinte SHA-256 du
    /// contenu stocké).
    const COLUMNS: [&str; 3] = ["managed_by", "managed_version", "managed_digest"];

    /// Troisième migration du module, rendue par `super::migrations()` en troisième.
    pub(super) struct Migration;

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        /// Neuf `ALTER TABLE … ADD COLUMN` `TEXT NULL`, chacun gardé par `has_column` : le rejeu
        /// est idempotent (règle du `Must` parent) et les lignes existantes restent à `NULL`.
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for suffix in TABLES {
                let name = table_name(suffix);
                for column in COLUMNS {
                    if !manager.has_column(name.as_str(), column).await? {
                        manager
                            .alter_table(
                                Table::alter()
                                    .table(Alias::new(name.as_str()))
                                    .add_column(opt_text(column))
                                    .to_owned(),
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        }

        /// Remontée : les neuf colonnes sont retirées **si elles existent** (la migration peut
        /// n'avoir jamais été appliquée sur une base descendue plus haut dans la chaîne) ;
        /// strict ailleurs, comme les autres `down` (règle de `src/migration/mod.sdd`).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for suffix in TABLES {
                let name = table_name(suffix);
                for column in COLUMNS {
                    if manager.has_column(name.as_str(), column).await? {
                        manager
                            .alter_table(
                                Table::alter()
                                    .table(Alias::new(name.as_str()))
                                    .drop_column(Alias::new(column))
                                    .to_owned(),
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        }
    }
}

/// Quatrième migration du module — « Amendement du 2026-11-14 (issue #81, lot 3, DSD `DEC-31`) »
/// du `src/lymaille/migration.sdd` : le **journal d'événements de session**. Nouvelle migration
/// (règle par défaut de `/AGENTS.md`, aucune exception — la table n'existe pas encore) : les trois
/// migrations committées restent immuables. Son `up` crée `IF NOT EXISTS`
/// `miryad_lymaille_session_events` : `session_id` TEXT NOT NULL, `seq` BIGINT NOT NULL,
/// `created_at` TIMESTAMP WITH TIME ZONE NOT NULL, `kind` TEXT NOT NULL, `event` JSON NOT NULL
/// (`ColumnDef::json()`, jamais `json_binary()`), **clé primaire composite** `(session_id, seq)`
/// (les écrivains concurrents de répliques différentes ne reçoivent jamais le même curseur), un
/// index `idx_miryad_lymaille_session_events_created` sur `created_at` (purge par âge), aucune
/// `FOREIGN KEY` (couplage lâche). Son `down` est strict : `drop_table` emporte la table et son
/// index. Contrat d'emploi : `./store/events.sdd`. Aucune autre table ni colonne ne change.
mod m20261114_000001_lymaille_session_events {
    use sea_orm_migration::prelude::*;

    use super::{TableSpec, json, table_name, text, timestamp};

    /// Nom de migration (`src/lymaille/migration.sdd`, amendement du 2026-11-14), explicite : le
    /// `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261114_000001_lymaille_session_events";

    /// Index de purge par âge (`created_at`) posé par le `Must` de l'amendement.
    const PURGE_INDEX: &str = "idx_miryad_lymaille_session_events_created";

    /// Quatrième migration du module, rendue par `super::migrations()` en quatrième.
    pub(super) struct Migration;

    /// Colonne `seq` : le curseur BIGINT de la session (`Must` de l'amendement — `u64` rendu par
    /// le store, stocké en BIGINT signé, portables SQLite et PostgreSQL).
    fn seq() -> ColumnDef {
        ColumnDef::new(Alias::new("seq"))
            .big_integer()
            .not_null()
            .to_owned()
    }

    /// La table unique de l'amendement : PK composite `(session_id, seq)` posée comme les autres
    /// PK composées (`sessions`, `memories`, `write_journal`).
    fn table_specs() -> Vec<TableSpec> {
        vec![TableSpec {
            suffix: "session_events",
            columns: vec![
                text("session_id"),
                seq(),
                timestamp("created_at"),
                text("kind"),
                json("event"),
            ],
            primary_key: &["session_id", "seq"],
        }]
    }

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        /// Création `IF NOT EXISTS` de la table et de son index : le rejeu ne fait rien (règle du
        /// `Must` parent).
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs() {
                let mut statement = Table::create();
                statement
                    .table(Alias::new(table_name(spec.suffix)))
                    .if_not_exists();
                for column in spec.columns {
                    statement.col(column);
                }
                if !spec.primary_key.is_empty() {
                    let mut primary_key = Index::create();
                    for column in spec.primary_key {
                        primary_key.col(Alias::new(*column));
                    }
                    statement.primary_key(&mut primary_key);
                }
                manager.create_table(statement.take()).await?;
            }
            for (index, suffix, columns) in [(PURGE_INDEX, "session_events", &["created_at"][..])] {
                let mut statement = Index::create();
                statement
                    .if_not_exists()
                    .name(index)
                    .table(Alias::new(table_name(suffix)));
                for column in columns {
                    statement.col(Alias::new(*column));
                }
                manager.create_index(statement.take()).await?;
            }
            Ok(())
        }

        /// Remontée stricte, non idempotent (règle de `src/migration/mod.sdd`) : `drop_table` sans
        /// `if_exists` — la table tombe avec son index (les deux backends lient l'index à sa
        /// table).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs().iter().rev() {
                manager
                    .drop_table(
                        Table::drop()
                            .table(Alias::new(table_name(spec.suffix)))
                            .to_owned(),
                    )
                    .await?;
            }
            Ok(())
        }
    }
}

/// Cinquième migration du module — « Migration `lymaille` 0.4.0 » (2026-11-22, DSD
/// `miryad-core/lymaille#DEC-32`, arbitrages `OI-14`) du `src/lymaille/migration.sdd` : la
/// **provenance des toolsets du catalogue**. Trois colonnes `TEXT NULL` — `managed_by`,
/// `managed_version`, `managed_digest` — sur `miryad_lymaille_catalog_toolsets`, même contrat que
/// la provenance du catalogue (#73) étendue à la quatrième table publiable. Nouvelle migration
/// (règle par défaut de `/AGENTS.md`, aucune exception) : les quatre migrations committées restent
/// immuables. Une instruction `ALTER TABLE … ADD COLUMN` par colonne, portable SQLite et
/// PostgreSQL, gardée par `has_column` avant chaque ajout (idempotent — SQLite n'a pas `ADD COLUMN
/// IF NOT EXISTS`) ; les lignes existantes valent `NULL` (« non gérée »). Aucun index ; aucune
/// autre table ni colonne ne change. Ajoutée en fin de liste, après le journal d'événements
/// (règle de `../migration/mod.sdd` : jamais avant une entrée existante).
mod m20261122_000001_lymaille_toolset_provenance {
    use sea_orm_migration::prelude::*;

    use super::{opt_text, table_name};

    /// Nom de migration (`src/lymaille/migration.sdd`, migration lymaille 0.4.0 du 2026-11-22),
    /// explicite : le `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261122_000001_lymaille_toolset_provenance";

    /// La table des toolsets du catalogue (quatrième table publiable par l'hôte, DSD `DEC-32`).
    const TABLES: [&str; 1] = ["catalog_toolsets"];

    /// Les trois colonnes de provenance, dans l'ordre de pose (`managed_by` = marque de la
    /// source, `managed_version` = version publiée, `managed_digest` = empreinte SHA-256 du
    /// contenu stocké) — même contrat que la provenance #73.
    const COLUMNS: [&str; 3] = ["managed_by", "managed_version", "managed_digest"];

    /// Cinquième migration du module, rendue par `super::migrations()` en cinquième.
    pub(super) struct Migration;

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        /// Trois `ALTER TABLE … ADD COLUMN` `TEXT NULL`, chacun gardé par `has_column` : le rejeu
        /// est idempotent (règle du `Must` parent) et les lignes existantes restent à `NULL`.
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for suffix in TABLES {
                let name = table_name(suffix);
                for column in COLUMNS {
                    if !manager.has_column(name.as_str(), column).await? {
                        manager
                            .alter_table(
                                Table::alter()
                                    .table(Alias::new(name.as_str()))
                                    .add_column(opt_text(column))
                                    .to_owned(),
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        }

        /// Remontée : les trois colonnes sont retirées **si elles existent** (la migration peut
        /// n'avoir jamais été appliquée sur une base descendue plus haut dans la chaîne) ;
        /// strict ailleurs, comme les autres `down` (règle de `src/migration/mod.sdd`).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for suffix in TABLES {
                let name = table_name(suffix);
                for column in COLUMNS {
                    if manager.has_column(name.as_str(), column).await? {
                        manager
                            .alter_table(
                                Table::alter()
                                    .table(Alias::new(name.as_str()))
                                    .drop_column(Alias::new(column))
                                    .to_owned(),
                            )
                            .await?;
                    }
                }
            }
            Ok(())
        }
    }
}

/// Sixième migration du module — « Amendement du 2026-12-27 (DSD
/// `miryad-core/lymaille#DEC-39`, tâche 0.11.0 de `src/lymaille/migration.sdd`) » : les types de
/// contexte **personnels** de `./definitions/private_context_type.sdd`. Nouvelle migration
/// additive (règle par défaut de `/AGENTS.md`, aucune exception) : les cinq migrations committées
/// du module restent immuables. Son `up` crée `IF NOT EXISTS`
/// `miryad_lymaille_user_context_types` : `id` PK entière auto-incrémentée, `owner_id` INTEGER NOT
/// NULL, `name` et `version` TEXT NOT NULL, `allowed_agents` JSON NOT NULL, `active` et `draft`
/// JSON nullables (DSD `DEC-18`), `created_at` TIMESTAMP WITH TIME ZONE NOT NULL — **aucune**
/// colonne `script_grants` (un type privé n'accorde aucun droit de script), aucune `FOREIGN KEY`
/// (couplage lâche, comme `owner_id` des lignes privées). Unicité `(owner_id, name)` posée comme
/// index unique nommé `uq_miryad_lymaille_user_context_types_owner_name` (même motif que
/// `uq_miryad_lymaille_user_contexts_owner_name` du lot 2). Son `down` est strict : `drop_table`
/// sans `if_exists`, la table tombe avec son index. Rendue par
/// [`super::user_context_types_migrations`], enchaînée en toute fin de liste par le `Migrator`
/// central — jamais par [`super::migrations`], assemblée en milieu de chaîne.
mod m20261227_000001_lymaille_user_context_types {
    use sea_orm_migration::prelude::*;

    use super::{TableSpec, id, json, opt_json, owner, table_name, text, timestamp};

    /// Nom de migration (`src/lymaille/migration.sdd`, amendement du 2026-12-27, DSD `DEC-39`),
    /// explicite : le `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261227_000001_lymaille_user_context_types";

    /// Index unique `(owner_id, name)` — même motif que `uq_miryad_lymaille_user_contexts_owner_name`
    /// du lot 2 (contrat `Must` : unicité par propriétaire, pas une unicité monocolonne).
    const UNIQUE_INDEX: &str = "uq_miryad_lymaille_user_context_types_owner_name";

    /// Sixième migration du module, rendue par `super::user_context_types_migrations()`.
    pub(crate) struct Migration;

    /// La table unique de l'amendement : forme privée (`owner_id`, unicité par propriétaire),
    /// colonnes du contrat `Must` de `../definitions/private_context_type.sdd` — aucune colonne
    /// `script_grants` (un type privé n'accorde aucun droit de script).
    fn table_specs() -> Vec<TableSpec> {
        vec![TableSpec {
            suffix: "user_context_types",
            columns: vec![
                id(),
                owner("owner_id"),
                text("name"),
                text("version"),
                json("allowed_agents"),
                opt_json("active"),
                opt_json("draft"),
                timestamp("created_at"),
            ],
            primary_key: &[],
        }]
    }

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        /// Création `IF NOT EXISTS` de la table et de son index unique : le rejeu ne fait rien
        /// (règle du `Must` parent).
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs() {
                let mut statement = Table::create();
                statement
                    .table(Alias::new(table_name(spec.suffix)))
                    .if_not_exists();
                for column in spec.columns {
                    statement.col(column);
                }
                manager.create_table(statement.take()).await?;
            }
            let mut index = Index::create();
            index
                .unique()
                .if_not_exists()
                .name(UNIQUE_INDEX)
                .table(Alias::new(table_name("user_context_types")));
            index.col(Alias::new("owner_id"));
            index.col(Alias::new("name"));
            manager.create_index(index.take()).await?;
            Ok(())
        }

        /// Remontée stricte, non idempotent (règle de `src/migration/mod.sdd`) : `drop_table` sans
        /// `if_exists` — la table tombe avec son index (les deux backends lient l'index à sa
        /// table).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs().iter().rev() {
                manager
                    .drop_table(
                        Table::drop()
                            .table(Alias::new(table_name(spec.suffix)))
                            .to_owned(),
                    )
                    .await?;
            }
            Ok(())
        }
    }
}

/// Septième migration du module — « Amendement du 2026-12-28 (tâche 0.11.0 images de
/// `src/lymaille/migration.sdd`, `src/lymaille/interactive/images.sdd`) » : les octets des images
/// jointes aux messages (`miryad_lymaille_images`). Rendue **séparément** de [`super::migrations`],
/// assemblée en milieu de chaîne — enchaînée en **toute fin de liste** par le `Migrator` central
/// (`crate::migration::Migrator`), après la migration des types de contexte personnels.
mod m20261228_000001_lymaille_images {
    use sea_orm_migration::prelude::*;

    use super::{TableSpec, table_name, text, timestamp};

    /// Nom de migration (`src/lymaille/migration.sdd`, tâche 0.11.0 images), explicite : le
    /// `DeriveMigrationName` donnerait le stem du fichier parent (`migration`).
    const NAME: &str = "m20261228_000001_lymaille_images";

    /// Index sur `session_id` (`Must` : « index sur `session_id` ») — lecture par session, même
    /// motif que `idx_miryad_lymaille_script_errors_session` du lot 2.
    const SESSION_INDEX: &str = "idx_miryad_lymaille_images_session";

    /// Septième migration du module, rendue par `super::images_migrations()`.
    pub(crate) struct Migration;

    /// Colonne `id` **TEXT clé primaire** (`Must` de `src/lymaille/migration.sdd`, « 0.11.0
    /// images », amendement du 2026-12-28) : l'identifiant est un uuid v4 généré par le port
    /// (`../interactive/images.sdd`), jamais un entier auto-incrémenté — d'où une colonne dédiée
    /// plutôt que le [`super::id`] INTEGER des autres tables du module.
    fn id() -> ColumnDef {
        ColumnDef::new(Alias::new("id"))
            .text()
            .not_null()
            .primary_key()
            .to_owned()
    }

    /// La table unique de l'amendement : colonnes du contrat `Must` de
    /// `src/lymaille/migration.sdd` — `id` TEXT clé primaire (uuid v4), `session_id`,
    /// `media_type`, `bytes` binaire, `created_at`. Aucune `FOREIGN KEY` (couplage lâche, comme
    /// les autres tables du module).
    fn table_specs() -> Vec<TableSpec> {
        vec![TableSpec {
            suffix: "images",
            columns: vec![
                id(),
                text("session_id"),
                text("media_type"),
                ColumnDef::new(Alias::new("bytes")).binary().not_null().to_owned(),
                timestamp("created_at"),
            ],
            primary_key: &[],
        }]
    }

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            NAME
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        /// Création `IF NOT EXISTS` de la table et de son index : le rejeu ne fait rien
        /// (règle du `Must` parent).
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs() {
                let mut statement = Table::create();
                statement
                    .table(Alias::new(table_name(spec.suffix)))
                    .if_not_exists();
                for column in spec.columns {
                    statement.col(column);
                }
                manager.create_table(statement.take()).await?;
            }
            let mut index = Index::create();
            index
                .if_not_exists()
                .name(SESSION_INDEX)
                .table(Alias::new(table_name("images")));
            index.col(Alias::new("session_id"));
            manager.create_index(index.take()).await?;
            Ok(())
        }

        /// Remontée stricte, non idempotent (règle de `src/migration/mod.sdd`) : `drop_table` sans
        /// `if_exists` — la table tombe avec son index (les deux backends lient l'index à sa
        /// table).
        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for spec in table_specs().iter().rev() {
                manager
                    .drop_table(
                        Table::drop()
                            .table(Alias::new(table_name(spec.suffix)))
                            .to_owned(),
                    )
                    .await?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
