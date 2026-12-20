use super::*;
use crate::resource::{AccessPolicy, MiryadResource};
use crate::test_pg::test_db;
use sea_orm::entity::prelude::*;
use sea_orm::{ActiveValue::Set, ConnectionTrait, EntityTrait, Schema};
use serde::{Deserialize, Serialize};

/// Ressource `Public` avec colonne de filtre déclarée — fixture du `Scenario` « describe ne
/// liste que les ressources lisibles » et des tests de pagination.
mod public_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_publics")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "public_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
        fn filter_column() -> Option<Column> {
            Some(Column::Title)
        }
    }
}

/// Ressource `AdminOnly` — fixtures des Scenario « describe », « une ressource inconnue ou
/// interdite ne fuit pas » et « le droit est relu à chaque appel ».
mod secret_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_secrets")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "secret_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Ressource `OwnerOnly` avec colonne propriétaire — fixture du `Scenario` « list et get
/// suivent les mêmes politiques que REST ».
mod owner_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_owners")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub owner_id: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "owner_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::OwnerOnly
        }
        fn owner_column() -> Option<Column> {
            Some(Column::OwnerId)
        }
    }
}

/// Ressource `Public` en lecture, `AdminOnly` en écriture, sans colonne propriétaire —
/// fixture du `Scenario` lot 2 « describe indique writable » : lisible, non inscriptible
/// pour un non-admin.
mod gated_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_gateds")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "gated_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Ressource `Public` dont `before_create` refuse un libellé vide — fixture du `Scenario`
/// lot 2 « un hook refuse avec son message ».
mod hooked {
    use super::*;
    use crate::resource::HookError;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_hooked")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub label: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "hooked"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }

        fn before_create<C>(
            db: &C,

            active: ActiveModel,
            _principal: &crate::auth::AuthPrincipal,
        ) -> impl std::future::Future<Output = Result<ActiveModel, HookError>> + Send
        where
            C: sea_orm::ConnectionTrait,
        {
            let _ = db;
            async move {
                let label = match &active.label {
                    sea_orm::ActiveValue::Set(value) | sea_orm::ActiveValue::Unchanged(value) => {
                        value.clone()
                    }
                    sea_orm::ActiveValue::NotSet => String::new(),
                };
                if label.is_empty() {
                    return Err(HookError::new("label must not be empty"));
                }
                Ok(active)
            }
        }
    }
}

/// Ressource `Public` à colonne `name` sous contrainte `UNIQUE` (index posé à la main, la
/// fixture n'a pas de migration) et `label_column` déclarée — fixture du `Scenario` lot 2
/// « une fenêtre de crash est rattrapée par relecture ».
mod unique_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_uniques")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub name: String,
        pub note: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "unique_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
        fn label_column() -> Option<Column> {
            Some(Column::Name)
        }
    }
}

/// Entité de test dont le champ `parent` est désérialisé par une structure imbriquée qui refuse
/// les champs inconnus — fixture du Scenario #143 « un champ inconnu serde est localisé ».
mod nested_unknown_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Nested {
        pub known: String,
    }

    #[derive(Clone, Debug, PartialEq, Serialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_nested_unknown")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub parent: Json,
    }

    #[derive(Deserialize)]
    struct WireModel {
        id: i32,
        parent: Nested,
    }

    impl<'de> Deserialize<'de> for Model {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let wire = WireModel::deserialize(deserializer)?;
            let parent = serde_json::to_value(wire.parent).map_err(serde::de::Error::custom)?;
            Ok(Self { id: wire.id, parent })
        }
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "nested_unknown_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Entité de test dont le désérialiseur racine échoue sans consulter un champ — fixture du
/// Scenario #143 « une erreur serde sans chemin reste générique ».
mod root_error_res {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_root_error")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    impl<'de> Deserialize<'de> for Model {
        fn deserialize<D>(_deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            Err(serde::de::Error::custom("root failure"))
        }
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "root_error_res"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }
}

/// Base migrée (`miryad_users` comprise, exigée par la chaîne déléguée ; sous `lymaille`, la
/// migration `m20261104_000001` pose aussi la table du journal) — `./test_pg.sdd`, case W5 :
/// SQLite mémoire ou schéma neuf du banc selon `MIRYAD_TEST_PG_URL`.
async fn migrated_db() -> DatabaseConnection {
    test_db().await
}

/// Crée la table physique d'une entité fixture sur une base déjà migrée.
async fn create_entity_table<E: sea_orm::EntityTrait>(db: &DatabaseConnection, entity: E) {
    let schema = Schema::new(db.get_database_backend());
    db.execute(&schema.create_table_from_entity(entity))
        .await
        .expect("entity table creates");
}

/// Crée l'index `UNIQUE` de la fixture `unique_res` (la fixture n'a pas de migration).
async fn create_unique_index(db: &DatabaseConnection) {
    db.execute_unprepared("CREATE UNIQUE INDEX llm_uniques_name_unique ON llm_uniques (name)")
        .await
        .expect("l'index unique de la fixture crée");
}

/// Nombre de lignes du journal d'écritures (`m20261104_000001` l'a posée, base migrée).
async fn journal_row_count(db: &DatabaseConnection) -> usize {
    let mut select = sea_orm::sea_query::Query::select();
    select
        .column(sea_orm::sea_query::Alias::new("op_key"))
        .from(sea_orm::sea_query::Alias::new("miryad_lymaille_write_journal"));
    db.query_all(&select)
        .await
        .expect("comptage des lignes du journal")
        .len()
}

/// `WriteScope` de fixture — run et step d'un step batch simulé.
fn write_scope() -> WriteScope {
    WriteScope {
        run_key: "run-fixture".to_string(),
        step_key: "step-fixture".to_string(),
    }
}

/// Registre des deux seules ressources du `Given` du Scenario `describe` : une `Public`,
/// une `AdminOnly`.
fn public_and_secret_readers() -> ResourceRegistry {
    let mut readers = ResourceRegistry::new();
    readers
        .register::<public_res::Entity>()
        .register::<secret_res::Entity>();
    readers
}

/// Les trois entités du registre, clés en ordre croissant.
fn all_readers() -> ResourceRegistry {
    let mut readers = ResourceRegistry::new();
    readers
        .register::<public_res::Entity>()
        .register::<owner_res::Entity>()
        .register::<secret_res::Entity>();
    readers
}

/// Moteur Rhai avec le module `resources` du `subject` — exécution de scripts réels, jamais
/// d'appel Rust contournant le module. Session interactive (`scope = None`).
fn engine(registry: ResourceRegistry, db: DatabaseConnection, subject: &str) -> rhai::Engine {
    engine_scope(registry, db, subject, None)
}

/// Moteur Rhai avec `scope` — `Some` pour simuler un step batch rejouable.
fn engine_scope(
    registry: ResourceRegistry,
    db: DatabaseConnection,
    subject: &str,
    scope: Option<WriteScope>,
) -> rhai::Engine {
    let module = resources_module(Arc::new(registry), db, subject.to_string(), scope);
    let mut engine = rhai::Engine::new();
    let _registered = engine.register_static_module("resources", Arc::new(module));
    engine
}

/// Principal de fixture à l'appel direct de `rest::core` (forme du registre MCP).
fn rest_principal(subject: &str) -> AuthPrincipal {
    AuthPrincipal {
        subject: subject.to_string(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::ApiToken { token_id: 0 },
    }
}

/// Texte de l'erreur d'un script qui doit échouer : le message utile porté par
/// `ErrorRuntime` (sans son préfixe d'affichage `Runtime error: `), ou le `Display` de
/// l'erreur de Rhai elle-même (fonction inconnue).
fn error_text<T: std::fmt::Debug>(result: Result<T, Box<EvalAltResult>>) -> String {
    match result {
        Ok(value) => panic!("le script doit échouer, il a rendu {value:?}"),
        Err(error) => match *error {
            EvalAltResult::ErrorRuntime(value, _) => value.into_string().unwrap_or_else(ToString::to_string),
            other => other.to_string(),
        },
    }
}

fn as_map(value: Dynamic) -> Map {
    value.try_cast::<Map>().expect("une valeur de tableau de champs")
}

fn as_array(value: &Dynamic) -> Array {
    value.clone().try_cast::<Array>().expect("un tableau")
}

fn text(map: &Map, key: &str) -> String {
    map.get(key)
        .unwrap_or_else(|| panic!("la clé `{key}` est rendue"))
        .clone()
        .into_string()
        .unwrap_or_else(|v| panic!("la clé `{key}` est une chaîne, rendue : {v:?}"))
}

fn boolean(map: &Map, key: &str) -> bool {
    map.get(key)
        .unwrap_or_else(|| panic!("la clé `{key}` est rendue"))
        .as_bool()
        .unwrap_or_else(|v| panic!("la clé `{key}` est un booléen, rendu : {v:?}"))
}

fn integer(map: &Map, key: &str) -> i64 {
    map.get(key)
        .unwrap_or_else(|| panic!("la clé `{key}` est rendue"))
        .as_int()
        .unwrap_or_else(|v| panic!("la clé `{key}` est un entier, rendu : {v:?}"))
}

/// Le `#{ name, type, nullable, primary_key }` du champ nommé dans le tableau `fields`.
fn field(fields: &Array, name: &str) -> Map {
    fields
        .iter()
        .map(|f| as_map(f.clone()))
        .find(|f| text(f, "name") == name)
        .unwrap_or_else(|| panic!("le champ `{name}` est rendu : {fields:?}"))
}

// ——— Scenario : « describe ne liste que les ressources lisibles » ———
#[tokio::test(flavor = "multi_thread")]
async fn describe_lists_only_readable_resources() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    create_entity_table(&db, secret_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(public_and_secret_readers(), db, "alice");

    let described = engine
        .eval::<Array>(r"resources::describe()")
        .expect("describe réussit");
    assert_eq!(
        described.len(),
        1,
        "seule la ressource `Public` apparaît pour un non-admin"
    );
    let entry = as_map(described.into_iter().next().expect("une entrée"));
    assert_eq!(text(&entry, "name"), "public_res");
    assert_eq!(
        text(&entry, "filter_column"),
        "title",
        "la colonne de filtre déclarée est rendue"
    );
    let fields = as_array(entry.get("fields").expect("la clé fields"));
    assert_eq!(fields.len(), 2, "les deux colonnes de l'entité");
    let names: Vec<String> = fields.iter().map(|f| text(&as_map(f.clone()), "name")).collect();
    assert_eq!(names, ["id", "title"]);
    let title = field(&fields, "title");
    assert_eq!(text(&title, "type"), "string");
    assert!(!boolean(&title, "nullable"));
    assert!(!boolean(&title, "primary_key"));
    let id = field(&fields, "id");
    assert!(boolean(&id, "primary_key"));
}

// ——— Scenario : « list et get suivent les mêmes politiques que REST » ———
// Écart mesuré à l'exécution, remonté en question : le `Then` de la spec dit `not found`
// comme `rest::core::get`, or `rest::core::get` refuse la ligne étrangère `OwnerOnly` par
// `RestError::Forbidden` (`static_verdict` → `None`, `can_read` → `false`). Le test verrouille
// la PARITÉ avec le verdict direct de `rest::core::get`, quelle que soit sa variante.
#[tokio::test(flavor = "multi_thread")]
async fn list_and_get_follow_the_same_policies_as_rest() {
    let db = migrated_db().await;
    create_entity_table(&db, owner_res::Entity).await;
    let alice = crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let bob = crate::users::resolve_user(&db, "bob", None)
        .await
        .expect("le compte local de bob");
    let alice_row = owner_res::Entity::insert(owner_res::ActiveModel {
        title: Set("la tarte d'alice".to_string()),
        owner_id: Set(alice.id),
        ..Default::default()
    })
    .exec(&db)
    .await
    .expect("la ligne d'alice est insérée");
    let bob_row = owner_res::Entity::insert(owner_res::ActiveModel {
        title: Set("la tarte de bob".to_string()),
        owner_id: Set(bob.id),
        ..Default::default()
    })
    .exec(&db)
    .await
    .expect("la ligne de bob est insérée");

    let engine = engine(all_readers(), db.clone(), "alice");

    let listed = engine
        .eval::<Dynamic>(r#"resources::list("owner_res", "")"#)
        .expect("list réussit");
    let listed = as_map(listed);
    let items = as_array(listed.get("items").expect("la clé items"));
    assert_eq!(items.len(), 1, "list ne rend que les lignes de l'appelant");
    let item = as_map(items[0].clone());
    assert_eq!(
        integer(&item, "id"),
        i64::from(alice_row.last_insert_id),
        "la ligne rendue est bien celle insérée pour alice"
    );
    assert_eq!(
        integer(&item, "owner_id"),
        i64::from(alice.id),
        "la ligne rendue est celle d'alice"
    );

    // Parité exacte avec l'appel REST direct, mêmes entrées normalisées.
    let direct = crate::rest::core::list::<owner_res::Entity>(
        &db,
        &rest_principal("alice"),
        Some(1),
        Some(crate::lymaille::resource_module::LLM_DEFAULT_PER_PAGE),
        None,
        crate::query::ListQuery::default(),
    )
    .await
    .expect("rest::core::list direct réussit");
    assert_eq!(
        integer(&listed, "page"),
        i64::try_from(direct.page).expect("page tient en i64")
    );
    assert_eq!(
        integer(&listed, "total_items"),
        i64::try_from(direct.total_items).expect("total_items tient en i64")
    );

    // `get` sur la ligne de l'autre : le module rend le message fixe correspondant au verdict
    // DIRECT de `rest::core::get` — aucune décision propre ici.
    let direct_get =
        crate::rest::core::get::<owner_res::Entity>(&db, &rest_principal("alice"), bob_row.last_insert_id)
            .await;
    let expected = match direct_get {
        Err(RestError::NotFound) => "not found",
        Err(RestError::Forbidden) => "forbidden",
        other => panic!("le get direct doit échouer, il a rendu {other:?}"),
    };
    let script = format!(r#"resources::get("owner_res", {})"#, bob_row.last_insert_id);
    let message = error_text(engine.eval::<Dynamic>(&script));
    assert_eq!(message, expected, "la parité avec rest::core::get est le contrat");
}

// ——— Scenario : « une ressource inconnue ou interdite ne fuit pas » ———
#[tokio::test(flavor = "multi_thread")]
async fn unknown_or_forbidden_resource_does_not_leak() {
    let db = migrated_db().await;
    create_entity_table(&db, secret_res::Entity).await;
    let inserted = secret_res::Entity::insert(secret_res::ActiveModel {
        title: Set("contenu classifié".to_string()),
        ..Default::default()
    })
    .exec(&db)
    .await
    .expect("la ligne secret est insérée");
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(all_readers(), db, "alice");

    let message = error_text(engine.eval::<Dynamic>(&format!(
        r#"resources::get("secret_res", {})"#,
        inserted.last_insert_id
    )));
    assert_eq!(message, "forbidden", "ressource AdminOnly par un non-admin");
    assert!(
        !message.contains("contenu classifié"),
        "aucun contenu de ligne : {message}"
    );
    assert!(
        !message.contains("MRD-"),
        "jamais de code MRD-* au script : {message}"
    );

    let message = error_text(engine.eval::<Dynamic>(r#"resources::get("n_existe_pas", 1)"#));
    assert_eq!(message, "unknown resource: n_existe_pas");
}

// ——— Scenario : « la pagination est écrêtée » ———
#[tokio::test(flavor = "multi_thread")]
async fn pagination_is_capped() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    for n in 0..80 {
        public_res::Entity::insert(public_res::ActiveModel {
            title: Set(format!("ligne {n}")),
            ..Default::default()
        })
        .exec(&db)
        .await
        .expect("les lignes de fixture sont insérées");
    }
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(all_readers(), db, "alice");

    let listed = as_map(
        engine
            .eval::<Dynamic>(r#"resources::list("public_res", "", 1, 1000)"#)
            .expect("list réussit"),
    );
    assert_eq!(
        integer(&listed, "per_page"),
        50,
        "per_page est écrêté à LLM_MAX_PER_PAGE"
    );
    assert_eq!(
        as_array(listed.get("items").expect("la clé items")).len(),
        50,
        "items compte 50 lignes"
    );
    assert_eq!(integer(&listed, "total_items"), 80);
}

// ——— Scenario : « le droit est relu à chaque appel » ———
#[tokio::test(flavor = "multi_thread")]
async fn rights_are_reread_on_every_call() {
    let db = migrated_db().await;
    create_entity_table(&db, secret_res::Entity).await;
    secret_res::Entity::insert(secret_res::ActiveModel {
        title: Set("classifié".to_string()),
        ..Default::default()
    })
    .exec(&db)
    .await
    .expect("la ligne secret est insérée");
    let alice = crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    crate::users::membership::sync_group_memberships(&db, alice.id, &["admin".to_string()])
        .await
        .expect("alice membre du groupe admin seedé");
    let engine = engine(all_readers(), db.clone(), "alice");

    let listed = as_map(
        engine
            .eval::<Dynamic>(r#"resources::list("secret_res", "")"#)
            .expect("l'admin lit la ressource AdminOnly"),
    );
    assert_eq!(as_array(listed.get("items").expect("la clé items")).len(), 1);

    // Retrait du groupe admin entre les deux appels (même fixture que `identity.rs`).
    crate::users::membership::Entity::delete_many()
        .filter(crate::users::membership::Column::UserId.eq(alice.id))
        .exec(&db)
        .await
        .expect("retrait des appartenances d'alice");

    let message = error_text(engine.eval::<Dynamic>(r#"resources::list("secret_res", "")"#));
    assert_eq!(message, "forbidden", "le droit est relu à chaque appel");
}

// ——— Scenario lot 2 : « une écriture suit les mêmes politiques que REST » ———
#[tokio::test(flavor = "multi_thread")]
async fn a_write_follows_the_same_policies_as_rest() {
    let db = migrated_db().await;
    create_entity_table(&db, secret_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(all_readers(), db.clone(), "alice");

    let message = error_text(
        engine.eval::<Dynamic>(r#"resources::create("secret_res", #{ id: 0, title: "classifié" })"#),
    );
    assert_eq!(
        message, "forbidden",
        "la `write_policy` AdminOnly refuse le non-admin"
    );
    assert_eq!(
        secret_res::Entity::find()
            .all(&db)
            .await
            .expect("la table secret est lisible")
            .len(),
        0,
        "aucune ligne n'est créée par le refus"
    );

    // Parité : le verdict direct de `rest::core::create` est bien `Forbidden` — le module ne
    // décide rien par lui-même.
    assert!(
        matches!(
            crate::rest::core::create::<secret_res::Entity>(
                &db,
                &rest_principal("alice"),
                secret_res::Model {
                    id: 0,
                    title: "classifié".to_string(),
                },
            )
            .await,
            Err(RestError::Forbidden)
        ),
        "le refus vient de rest::core, pas d'une règle du module"
    );
}

// ——— Scenario lot 2 : « un hook refuse avec son message » ———
#[tokio::test(flavor = "multi_thread")]
async fn a_hook_refusal_keeps_its_message() {
    let db = migrated_db().await;
    create_entity_table(&db, hooked::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let mut registry = ResourceRegistry::new();
    registry.register::<hooked::Entity>();
    let engine = engine(registry, db.clone(), "alice");

    let message = error_text(engine.eval::<Dynamic>(r#"resources::create("hooked", #{ id: 0, label: "" })"#));
    assert_eq!(
        message, "hook refused: label must not be empty",
        "le message du HookError est rendu tel quel, sans code ni détail"
    );
    assert!(
        !message.contains("MRD-"),
        "jamais de code MRD-* sur le chemin d'un hook : {message}"
    );
    assert_eq!(
        hooked::Entity::find()
            .all(&db)
            .await
            .expect("la table hooked est lisible")
            .len(),
        0,
        "le refus du hook interrompt avant l'écriture"
    );

    // Contrôle positif : le rejet vient du hook, pas du module — un libellé licite passe.
    let created = as_map(
        engine
            .eval::<Dynamic>(r#"resources::create("hooked", #{ id: 0, label: "tarte" })"#)
            .expect("le hook laisse passer un libellé licite"),
    );
    assert_eq!(text(&created, "label"), "tarte");
}

// ——— Scenario lot 2 : « un step rejoué ne duplique pas un create » ———
#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_step_does_not_duplicate_a_create() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine_scope(
        public_and_secret_readers(),
        db.clone(),
        "alice",
        Some(write_scope()),
    );

    let script = r#"resources::create("public_res", #{ id: 0, title: "tarte" })"#;
    let first = as_map(engine.eval::<Dynamic>(script).expect("le premier create réussit"));
    let id = integer(&first, "id");
    let second = as_map(engine.eval::<Dynamic>(script).expect("le rejeu réussit"));
    assert_eq!(
        integer(&second, "id"),
        id,
        "le résultat journalisé est rendu tel quel"
    );
    assert_eq!(text(&second, "title"), "tarte");

    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        1,
        "une seule ligne existe après rejeu"
    );
    assert_eq!(
        journal_row_count(&db).await,
        1,
        "une seule écriture est journalisée, le rejeu n'a rien réécrit"
    );
}

// ——— Scenario lot 2 : « une fenêtre de crash est rattrapée par relecture » ———
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_window_is_caught_by_rereading() {
    let db = migrated_db().await;
    create_entity_table(&db, unique_res::Entity).await;
    create_unique_index(&db).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    // Crash simulé : la ligne est créée, le `record` du journal ne l'a jamais été.
    unique_res::Entity::insert(unique_res::ActiveModel {
        name: Set("miam".to_string()),
        note: Set("x".to_string()),
        ..Default::default()
    })
    .exec(&db)
    .await
    .expect("la ligne du run crashé est insérée");
    let mut registry = ResourceRegistry::new();
    registry.register::<unique_res::Entity>();
    let engine = engine_scope(registry, db.clone(), "alice", Some(write_scope()));

    let replayed = as_map(
        engine
            .eval::<Dynamic>(r#"resources::create("unique_res", #{ id: 0, name: "miam", note: "x" })"#)
            .expect("le rejeu du même create réussit sans doublon"),
    );
    assert_eq!(text(&replayed, "name"), "miam", "la ligne relue est rendue");
    assert_eq!(
        unique_res::Entity::find()
            .all(&db)
            .await
            .expect("la table unique est lisible")
            .len(),
        1,
        "toujours une seule ligne"
    );
    assert_eq!(
        journal_row_count(&db).await,
        1,
        "le succès rattrapé est journalisé"
    );

    let message =
        error_text(engine.eval::<Dynamic>(
            r#"resources::create("unique_res", #{ id: 0, name: "miam", note: "différent" })"#,
        ));
    assert_eq!(
        message, "conflict",
        "corps différent de la ligne existante sous contrainte d'unicité"
    );
    assert_eq!(
        unique_res::Entity::find()
            .all(&db)
            .await
            .expect("la table unique est lisible")
            .len(),
        1,
        "le conflit n'a rien écrit"
    );
    assert_eq!(journal_row_count(&db).await, 1, "le conflit n'est pas journalisé");
}

// ——— Scenario lot 2 : « la session interactive n'écrit pas dans le journal » ———
#[tokio::test(flavor = "multi_thread")]
async fn an_interactive_session_does_not_write_the_journal() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(public_and_secret_readers(), db.clone(), "alice");

    let _ = engine
        .eval::<Dynamic>(r#"resources::create("public_res", #{ id: 0, title: "tarte" })"#)
        .expect("l'écriture interactive réussit");
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        1,
        "la ligne est écrite"
    );
    assert_eq!(
        journal_row_count(&db).await,
        0,
        "`scope = None` : la table du journal reste vide"
    );
}

// ——— Scenario lot 2 : « plafond d'écritures » ———
#[tokio::test(flavor = "multi_thread")]
async fn writes_are_capped_per_run() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(public_and_secret_readers(), db.clone(), "alice");

    engine
        .eval::<()>(r#"for n in 1..=100 { resources::create("public_res", #{ id: 0, title: "tarte" + n }) }"#)
        .expect("les 100 premières écritures passent");
    let message = error_text(
        engine.eval::<Dynamic>(r#"resources::create("public_res", #{ id: 0, title: "la ligne de trop" })"#),
    );
    assert_eq!(message, "write limit reached", "la 101e écriture échoue");
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        100,
        "cent lignes, pas une de plus"
    );
}

// ——— Scenario lot 2 : « describe indique writable » ———
#[tokio::test(flavor = "multi_thread")]
async fn describe_shows_writable() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    create_entity_table(&db, gated_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let mut registry = ResourceRegistry::new();
    registry
        .register::<public_res::Entity>()
        .register::<gated_res::Entity>();
    let engine = engine(registry, db, "alice");

    let described = engine
        .eval::<Array>(r"resources::describe()")
        .expect("describe réussit");
    assert_eq!(described.len(), 2, "les deux ressources sont lisibles");
    let entries: Vec<(String, Map)> = described
        .into_iter()
        .map(|entry| {
            let entry = as_map(entry);
            (text(&entry, "name"), entry)
        })
        .collect();
    let writable_of = |name: &str| -> Option<bool> {
        entries
            .iter()
            .find(|(entry_name, _)| entry_name == name)
            .map(|(_, entry)| boolean(entry, "writable"))
    };
    assert_eq!(
        writable_of("public_res"),
        Some(true),
        "écriture `Public` : writable = true"
    );
    assert_eq!(
        writable_of("gated_res"),
        Some(false),
        "écriture `AdminOnly` par un non-admin : writable = false"
    );
}

// ——— Must amendement lot 2 « idempotence en batch » : `update` et `delete` rejoués rendent
// le résultat journalisé ; une `delete` sans attestation du journal sur ligne absente reste
// `not found`. ———
#[tokio::test(flavor = "multi_thread")]
async fn journaled_updates_and_deletes_replay_their_result() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine_scope(
        public_and_secret_readers(),
        db.clone(),
        "alice",
        Some(write_scope()),
    );

    let created = as_map(
        engine
            .eval::<Dynamic>(r#"resources::create("public_res", #{ id: 0, title: "tarte" })"#)
            .expect("le create réussit"),
    );
    let id = integer(&created, "id");

    let update_script =
        format!(r#"resources::update("public_res", {id}, #{{ id: {id}, title: "nouveau" }})"#);
    let updated = as_map(engine.eval::<Dynamic>(&update_script).expect("l'update réussit"));
    assert_eq!(text(&updated, "title"), "nouveau");
    let replayed = as_map(
        engine
            .eval::<Dynamic>(&update_script)
            .expect("le rejeu de l'update réussit"),
    );
    assert_eq!(
        integer(&replayed, "id"),
        id,
        "le résultat journalisé est rendu tel quel"
    );
    assert_eq!(text(&replayed, "title"), "nouveau");
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        1,
        "l'update rejoué n'a rien dupliqué"
    );

    let delete_script = format!(r#"resources::delete("public_res", {id})"#);
    let deleted = as_map(engine.eval::<Dynamic>(&delete_script).expect("le delete réussit"));
    assert!(boolean(&deleted, "deleted"));
    let replayed_delete = as_map(
        engine
            .eval::<Dynamic>(&delete_script)
            .expect("le rejeu du delete réussit sans retoucher la base"),
    );
    assert!(
        boolean(&replayed_delete, "deleted"),
        "le journal atteste le succès"
    );
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        0,
        "la ligne est supprimée une seule fois"
    );
    assert_eq!(
        journal_row_count(&db).await,
        3,
        "create + update + delete : trois écritures journalisées ; les rejeux rendent le \
             journal sans rien y ajouter"
    );

    let message = error_text(engine.eval::<Dynamic>(r#"resources::delete("public_res", 999)"#));
    assert_eq!(
        message, "not found",
        "delete d'une ligne absente sans attestation du journal"
    );
}

// ——— Scenario #143 : « un corps inconnu est refusé » ———
#[tokio::test(flavor = "multi_thread")]
async fn un_corps_inconnu_donne_unknown_field_localise() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(public_and_secret_readers(), db.clone(), "alice");

    let message =
        error_text(engine.eval::<Dynamic>(r#"resources::create("public_res", #{ champ_inconnu: 1 })"#));
    assert_eq!(
        message, "invalid body: unknown field `champ_inconnu`",
        "le champ inconnu est nommé entre backticks, sans texte serde au script"
    );
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        0,
        "aucune ligne n'est créée par le refus"
    );
}

// ——— Scenario #143 : « une forme de champ invalide est localisée » ———
#[tokio::test(flavor = "multi_thread")]
async fn une_forme_de_champ_invalide_est_localisee() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let engine = engine(public_and_secret_readers(), db.clone(), "alice");

    let message = error_text(engine.eval::<Dynamic>(r#"resources::create("public_res", #{ title: 1 })"#));
    assert_eq!(
        message, "invalid body: field `title` has the wrong shape",
        "le chemin du champ fautif est rendu entre backticks"
    );
    assert!(
        !message.contains('1'),
        "la valeur du corps ne doit jamais apparaître au script : {message}"
    );
    assert!(
        !message.contains("invalid type"),
        "le texte serde ne doit jamais apparaître au script : {message}"
    );
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        0,
        "aucune ligne n'est créée par le refus"
    );
}

// ——— Scenario #143 : « un corps non-objet garde le message général » ———
#[tokio::test(flavor = "multi_thread")]
async fn un_corps_non_objet_garde_invalid_body() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;

    let error = model_from_json::<public_res::Entity>(&JsonValue::from(1))
        .expect_err("un corps non-objet est refusé");
    assert_eq!(error.message(), "invalid body");
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        0,
        "aucune ligne n'est créée par le refus"
    );
}

// ——— Scenario #143 : « un champ inconnu serde est localisé » ———
#[test]
fn un_champ_inconnu_serde_imbrique_est_localise() {
    let error = model_from_json::<nested_unknown_res::Entity>(&serde_json::json!({
        "id": 0,
        "parent": { "enfant": "valeur-secrete" }
    }))
    .expect_err("la clé inconnue dans la structure imbriquée est refusée");
    let message = error.message();
    assert_eq!(
        message, "invalid body: unknown field `parent.enfant`",
        "le chemin complet du champ inconnu est rendu entre backticks"
    );
    assert!(
        !message.contains("valeur-secrete"),
        "la valeur du corps ne doit jamais apparaître au script : {message}"
    );
    assert!(
        !message.contains("expected"),
        "le texte serde ne doit jamais apparaître au script : {message}"
    );
    assert!(
        !message.contains("unknown field `enfant`"),
        "seul le chemin localisé est rendu, pas le détail serde : {message}"
    );
}

// ——— Scenario #143 : « une erreur serde sans chemin reste générique » ———
#[test]
fn une_erreur_serde_sans_chemin_reste_generique() {
    let error = model_from_json::<root_error_res::Entity>(&serde_json::json!({
        "id": 0,
        "title": "valeur-racine-secrete"
    }))
    .expect_err("le désérialiseur racine doit échouer sans segment de champ");
    let message = error.message();
    assert_eq!(message, "invalid body");
    assert!(
        !message.contains("valeur-racine-secrete"),
        "la valeur du corps ne doit jamais apparaître au script : {message}"
    );
    assert!(
        !message.contains("root failure"),
        "le texte serde ne doit jamais apparaître au script : {message}"
    );
    assert!(
        !message.contains("expected"),
        "aucun détail de forme serde n'est rendu au script : {message}"
    );
}

// ——— Scenario : « une écriture batch sans subject échoue » ———
#[tokio::test(flavor = "multi_thread")]
async fn une_ecriture_batch_sans_subject_donne_no_account_for_this_session() {
    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    // Aucun `resolve_user` : le déclencheur du step batch n'a pas de compte local — `FR-10`,
    // jamais d'identité par défaut.
    let engine = engine_scope(
        public_and_secret_readers(),
        db.clone(),
        "declarateur-sans-compte",
        Some(write_scope()),
    );

    let message =
        error_text(engine.eval::<Dynamic>(r#"resources::create("public_res", #{ id: 0, title: "tarte" })"#));
    assert_eq!(
        message, "no account for this session",
        "une écriture batch sans compte de déclencheur échoue, jamais une identité par défaut"
    );
    assert_eq!(
        public_res::Entity::find()
            .all(&db)
            .await
            .expect("la table public est lisible")
            .len(),
        0,
        "aucune ligne n'est créée"
    );
    assert_eq!(
        journal_row_count(&db).await,
        0,
        "aucune écriture n'est journalisée non plus"
    );
}

// ——— Lot 1, contrat amendé par `DEC-21` : le test « aucune écriture n'existe » est retiré —
// les verbes d'écriture existent et sont verrouillés par les Scenario lot 2 ci-dessus.

// ——— Lot 3, case E16 (amendement 2026-11-29, DSD `miryad-core/embedding` `FR-7`, `DEC-9`) ———

/// Ressource `Public` vectorisable — fixture du `searchable = true` de `describe()` et du
/// refus d'option sans base réelle (Scenario « les refus de recherche sont fixes »).
#[cfg(feature = "embedding")]
mod public_embedded {
    use super::*;
    use crate::embedding::source::EmbeddableResource;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_public_embeddings")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "public_embedded"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::Public
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }

    impl EmbeddableResource for Entity {
        fn embedding_columns() -> Vec<Column> {
            vec![Column::Title]
        }
    }
}

/// Ressource `AdminOnly` vectorisable — la seconde ressource du `Given` du Scenario
/// « les refus de recherche sont fixes » : ouverte à la recherche, interdite au non-admin.
#[cfg(feature = "embedding")]
mod admin_embedded {
    use super::*;
    use crate::embedding::source::EmbeddableResource;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
    #[sea_orm(table_name = "llm_admin_embeddings")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}

    impl MiryadResource for Entity {
        fn resource_name() -> &'static str {
            "admin_embedded"
        }
        fn read_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn write_policy() -> AccessPolicy {
            AccessPolicy::AdminOnly
        }
        fn owner_column() -> Option<Column> {
            None
        }
    }

    impl EmbeddableResource for Entity {
        fn embedding_columns() -> Vec<Column> {
            vec![Column::Title]
        }
    }
}

// ——— Scenario : « les refus de recherche sont fixes » (partie sans banc) ———
// Les trois refus qui ne consultent aucune base d'embedding : ressource enregistrée sans
// recherche et ressource inconnue rendent `unknown resource: <nom>` ; l'option refusée
// (`offset`) rend `invalid arguments` avant toute délégation — le `MockDatabase` PostgreSQL
// du service reste intact, preuve que le refus ne lit rien. Le refus `forbidden` du même
// `Given` exige un `EmbeddingService` monté sur une base réelle (`EmbeddingService::new`
// refuse tout backend non-PostgreSQL et le contrôle d'accès délégué lit `users` et `rbac`) :
// il est verrouillé sur le banc, `les_refus_de_recherche_sont_fixes_banc_pg`.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "embedding")]
async fn les_refus_de_recherche_sont_fixes_sans_banc() {
    use crate::embedding::config::EmbeddingService;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    let db = migrated_db().await;
    create_entity_table(&db, public_res::Entity).await;
    create_entity_table(&db, public_embedded::Entity).await;
    create_entity_table(&db, admin_embedded::Entity).await;
    crate::users::resolve_user(&db, "alice", None)
        .await
        .expect("le compte local d'alice");
    let base = MockDatabase::new(DbBackend::Postgres);
    let temoin = base.into_connection();
    let service = EmbeddingService::new(temoin.clone())
        .expect("la base PostgreSQL fictive se monte")
        .register::<public_embedded::Entity>()
        .expect("la table publique s'enregistre")
        .register::<admin_embedded::Entity>()
        .expect("la table admin s'enregistre");
    let mut registry = ResourceRegistry::new();
    registry
        .register::<public_res::Entity>()
        .register::<public_embedded::Entity>()
        .register::<admin_embedded::Entity>()
        .register_search::<public_embedded::Entity>(service.clone())
        .register_search::<admin_embedded::Entity>(service);
    let engine = engine(registry, db.clone(), "alice");

    // Ressource enregistrée sans recherche : le verbe n'est pas exposé pour elle.
    let message = error_text(engine.eval::<Dynamic>(r#"resources::search("public_res", "recherche")"#));
    assert_eq!(message, "unknown resource: public_res");

    // Ressource `AdminOnly` avec recherche, option inconnue : `invalid arguments` — le refus
    // des options précède la délégation, donc la politique (et la base).
    let message = error_text(
        engine.eval::<Dynamic>(r#"resources::search("admin_embedded", "recherche", #{ offset: 1 })"#),
    );
    assert_eq!(message, "invalid arguments");

    // Ressource absente du registre.
    let message = error_text(engine.eval::<Dynamic>(r#"resources::search("n_existe_pas", "recherche")"#));
    assert_eq!(message, "unknown resource: n_existe_pas");

    assert!(
        temoin.into_transaction_log().is_empty(),
        "aucun de ces refus ne consulte la base d'embedding"
    );

    // `describe()` gagne `searchable` : vrai pour la ressource ouverte à la recherche, faux
    // pour celle qui ne l'est pas ; la ressource `AdminOnly` n'apparaît pas pour un non-admin.
    let described = engine
        .eval::<Array>(r"resources::describe()")
        .expect("describe réussit");
    let searchable_of = |name: &str| -> Option<bool> {
        described
            .iter()
            .map(|entry| as_map(entry.clone()))
            .find(|entry| text(entry, "name") == name)
            .map(|entry| boolean(&entry, "searchable"))
    };
    assert_eq!(
        searchable_of("public_res"),
        Some(false),
        "une ressource sans recherche est rendue searchable = false"
    );
    assert_eq!(
        searchable_of("public_embedded"),
        Some(true),
        "une ressource ouverte à la recherche est rendue searchable = true"
    );
    assert_eq!(
        searchable_of("admin_embedded"),
        None,
        "la ressource `AdminOnly` n'apparaît pas pour un non-admin"
    );
}

/// Tests exigeant PostgreSQL + pgvector : convention de `../../embedding/test_support.sdd`,
/// banc `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
#[cfg(feature = "embedding")]
mod banc_pg {
    use super::*;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::migration::add_embedding_columns;
    use crate::embedding::reconcile::reconcile;
    use crate::embedding::search::SearchParams;
    use crate::embedding::search::search;
    use crate::embedding::test_support::ScriptedProvider;
    use crate::embedding::test_support::pg_db;
    use crate::migration::Migrator;
    use sea_orm_migration::MigratorTrait;

    /// Ressource `OwnerOnly` nommée `res`, vectorisable — fixture du Scenario « un agent
    /// cherche sous les mêmes politiques » : table `res_rows(id, title, owner_id)`.
    mod searched {
        use super::*;
        use crate::embedding::source::EmbeddableResource;

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "res_rows")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
            pub owner_id: i32,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "res"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn owner_column() -> Option<Column> {
                Some(Column::OwnerId)
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Principal d'agent comme le module en reconstruit un (parité de la référence directe
    /// avec ce que `resources::search` délègue).
    fn agent_principal(subject: &str) -> AuthPrincipal {
        AuthPrincipal {
            subject: subject.to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::Agent,
        }
    }

    /// Monte le banc de la ressource `res` : schéma neuf, table `OwnerOnly` vectorisée — la
    /// clé est `GENERATED BY DEFAULT AS IDENTITY` car `rest::core::create` retire la PK du
    /// corps (`create_ignore_la_pk_du_corps`) et que le contrôle de crédit écrit via le
    /// module —, une ligne par compte, chaque insertion posant sa clé explicitement
    /// (convention des bancs de `../../embedding/search.rs`) ; la plus proche du sujet est
    /// celle d'autrui (`a autrui`, distance 0.05, contre 0.5 pour `a moi`) — service
    /// vectorisé par `reconcile`, registre ouvert à la recherche par `register_search` et
    /// moteur Rhai d'alice. Rend le service, l'identifiant
    /// du compte d'alice, la clé de la ligne d'autrui et le moteur.
    async fn monter_res() -> (EmbeddingService, i32, i32, rhai::Engine) {
        let db = pg_db().await;
        Migrator::up(&db, None)
            .await
            .expect("les tables de la crate se posent sur le banc");
        db.execute_unprepared(
                "CREATE TABLE res_rows (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table de la ressource `res` se pose");
        add_embedding_columns(&db, "res_rows", &["title"])
            .await
            .expect("les colonnes d'embedding se posent");
        let script = ScriptedProvider::nouveau("m1", 3)
            .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
            .avec_vecteur("a moi", vec![1.0, 0.5, 0.0])
            .avec_vecteur("a autrui", vec![1.0, 0.05, 0.0]);
        let fournisseur: std::sync::Arc<dyn crate::embedding::provider::EmbeddingProvider> =
            std::sync::Arc::new(script);
        let alice = crate::users::resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let bob = crate::users::resolve_user(&db, "bob", None)
            .await
            .expect("le compte local de bob");
        searched::Entity::insert(searched::ActiveModel {
            id: Set(1),
            title: Set("a moi".to_string()),
            owner_id: Set(alice.id),
        })
        .exec(&db)
        .await
        .expect("la ligne d'alice est insérée");
        let ligne_autrui = searched::Entity::insert(searched::ActiveModel {
            id: Set(2),
            title: Set("a autrui".to_string()),
            owner_id: Set(bob.id),
        })
        .exec(&db)
        .await
        .expect("la ligne de bob est insérée")
        .last_insert_id;
        // Piège PostgreSQL : une identité `GENERATED BY DEFAULT` ne consomme pas les clés
        // posées explicitement ci-dessus — la suite serait encore à 1 et le `create` du
        // contrôle de crédit (qui retire sa PK, `rest::core::create`) buterait sur la
        // PRIMARY KEY en `conflict`. On la remonte au-delà des clés de fixture.
        db.execute_unprepared("ALTER TABLE res_rows ALTER COLUMN id RESTART WITH 100")
            .await
            .expect("la suite d'identité est remontée au-delà des clés de fixture");
        let service = EmbeddingService::new(db.clone())
            .expect("la base PostgreSQL se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte")
            .register::<searched::Entity>()
            .expect("la table de `res` s'enregistre dans le service");
        let rapport = reconcile(&service)
            .await
            .expect("la vectorisation des deux lignes réussit");
        assert_eq!(rapport.embedded, 2, "les deux lignes sont vectorisées");
        let mut registry = ResourceRegistry::new();
        registry
            .register::<searched::Entity>()
            .register_search::<searched::Entity>(service.clone());
        let engine = engine(registry, db.clone(), "alice");
        (service, alice.id, ligne_autrui, engine)
    }

    /// Verrouille résultat par résultat la parité du script avec la référence directe :
    /// mêmes lignes dans le même ordre, propriétaire appelant, même distance — ou `()` en
    /// repli. Rend les clés rendues, dans l'ordre.
    fn parite_items(
        items: &[Dynamic],
        direct: &crate::embedding::search::SearchResults<searched::Model>,
        alice_id: i32,
    ) -> Vec<i64> {
        assert_eq!(
            items.len(),
            direct.items.len(),
            "les mêmes lignes qu'`embedding::search`, ni plus ni moins"
        );
        let mut cles = Vec::with_capacity(items.len());
        for (hit, direct_hit) in items.iter().zip(direct.items.iter()) {
            let hit = as_map(hit.clone());
            let item = as_map(hit.get("item").expect("la clé item").clone());
            assert_eq!(
                integer(&item, "id"),
                i64::from(direct_hit.item.id),
                "dans l'ordre d'`embedding::search`"
            );
            assert_eq!(
                integer(&item, "owner_id"),
                i64::from(alice_id),
                "ses seules lignes : jamais celles d'autrui"
            );
            let distance = hit.get("distance").expect("la clé distance");
            match direct_hit.distance {
                Some(attendu) => assert!(
                    distance
                        .clone()
                        .as_float()
                        .is_ok_and(|obtenu| (obtenu - attendu).abs() < 1e-9),
                    "à la distance d'`embedding::search` : attendu {attendu}, rendu {distance:?}"
                ),
                None => assert!(
                    distance.is_unit(),
                    "en repli, `distance` vaut `()` : rendu {distance:?}"
                ),
            }
            cles.push(integer(&item, "id"));
        }
        cles
    }

    // ——— Scenario : « un agent cherche sous les mêmes politiques » ———
    // Sur le banc : la ressource `OwnerOnly` `res`, ouverte à la recherche par
    // `register_search`, porte des lignes de deux comptes dont la plus proche du sujet
    // appartient à autrui. Le script `search("res", "…", #{limit: 5})` doit rendre les
    // seules lignes de l'appelant, dans l'ordre et aux distances d'`embedding::search`
    // direct sous le même principal, et ne consommer aucun crédit d'écriture.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn un_agent_cherche_sous_les_memes_policies_banc_pg() {
        let (service, alice_id, ligne_autrui, engine) = monter_res().await;

        // La référence : `embedding::search` direct sous le principal que le module
        // reconstruirait — mêmes paramètres, même service.
        let direct = search::<searched::Entity>(
            &service,
            &agent_principal("alice"),
            SearchParams {
                query: "recherche".to_string(),
                limit: Some(5),
                max_distance: None,
            },
        )
        .await
        .expect("la recherche directe réussit");

        let rendu = as_map(
            engine
                .eval::<Dynamic>(r#"resources::search("res", "recherche", #{ limit: 5 })"#)
                .expect("le script de recherche réussit"),
        );
        let items = as_array(rendu.get("items").expect("la clé items"));
        assert!(
            !items.is_empty(),
            "la recherche rend les lignes de l'appelant, pas une liste vide"
        );
        let cles = parite_items(&items, &direct, alice_id);
        assert!(
            !cles.contains(&i64::from(ligne_autrui)),
            "jamais la ligne d'autrui, même la plus proche : {cles:?}"
        );
        assert_eq!(
            boolean(&rendu, "degraded"),
            direct.degraded,
            "`degraded` est celui d'`embedding::search`"
        );
        assert_eq!(
            integer(&rendu, "not_up_to_date"),
            i64::try_from(direct.not_up_to_date).expect("le compte tient en i64"),
            "`not_up_to_date` est celui d'`embedding::search`"
        );

        // Aucune recherche ne consomme de crédit d'écriture : après 101 recherches, la
        // première écriture passe encore (`write limit reached` trahirait un crédit brûlé).
        engine
            .eval::<()>(r#"for n in 1..=101 { resources::search("res", "recherche") }"#)
            .expect("cent une recherches réussissent");
        let create_script =
            format!("resources::create(\"res\", #{{ id: 0, title: \"tarte\", owner_id: {alice_id} }})");
        let _created = engine.eval::<Dynamic>(&create_script).expect(
            "la première écriture passe après 101 recherches : la recherche ne consomme \
                 aucun crédit d'écriture",
        );
    }

    // ——— Scenario : « les refus de recherche sont fixes » (partie `forbidden`, sur banc) ———
    // Le refus `Forbidden` vient d'`embedding::search` lui-même (politique de lecture lue
    // sous `rbac`) : il exige un service monté sur une base réelle — `EmbeddingService::new`
    // refuse tout backend non-PostgreSQL. Les autres refus du même `Given` sont verrouillés
    // par `les_refus_de_recherche_sont_fixes_sans_banc`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn les_refus_de_recherche_sont_fixes_banc_pg() {
        let db = pg_db().await;
        Migrator::up(&db, None)
            .await
            .expect("les tables de la crate se posent sur le banc");
        db.execute_unprepared(
            "CREATE TABLE llm_admin_embeddings (id integer PRIMARY KEY, title text NOT NULL)",
        )
        .await
        .expect("la table `AdminOnly` se pose");
        add_embedding_columns(&db, "llm_admin_embeddings", &["title"])
            .await
            .expect("les colonnes d'embedding se posent");
        let fournisseur = std::sync::Arc::new(
            ScriptedProvider::nouveau("m1", 3).avec_vecteur("recherche", vec![1.0, 0.0, 0.0]),
        );
        crate::users::resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        admin_embedded::Entity::insert(admin_embedded::ActiveModel {
            id: Set(1),
            title: Set("sous administration".to_string()),
        })
        .exec(&db)
        .await
        .expect("la ligne admin est insérée");
        let service = EmbeddingService::new(db.clone())
            .expect("la base PostgreSQL se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte")
            .register::<admin_embedded::Entity>()
            .expect("la table admin s'enregistre");
        let mut registry = ResourceRegistry::new();
        registry
            .register::<admin_embedded::Entity>()
            .register_search::<admin_embedded::Entity>(service);
        let engine = engine(registry, db, "alice");

        let message =
            error_text(engine.eval::<Dynamic>(r#"resources::search("admin_embedded", "recherche")"#));
        assert_eq!(message, "forbidden", "l'`AdminOnly` refuse le non-admin");
        assert!(
            !message.contains("MRD-"),
            "jamais de code MRD-* au script : {message}"
        );
    }
}
