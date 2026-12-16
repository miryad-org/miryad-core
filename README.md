# miryad-core

[![docs.rs](https://img.shields.io/docsrs/miryad-core)](https://docs.rs/miryad-core)
[![Crates.io](https://img.shields.io/crates/v/miryad-core)](https://crates.io/crates/miryad-core)

Moteur générique derrière **miryad**, template d'application Rust/Vue « à la Debian » :
vous décrivez votre modèle de données via le trait `MiryadResource`, miryad-core fournit
tout le reste — auth OIDC, RBAC/ownership, REST/MCP, OpenAPI, frontend admin —
**sans code par entité à écrire ni à maintenir**. Entités, RBAC, REST et MCP relèvent de la
feature `db` (activée par défaut) ; un profil sans base est décrit plus bas.

> Une seule implémentation de trait par entité, lue telle quelle par REST et MCP.

## Installation

```toml
[dependencies]
miryad-core = { version = "0.1", features = ["mcp"] }
sea-orm = { version = "2", features = ["macros", "runtime-tokio-rustls"] }
axum = "0.8"
```

## Démarrage rapide

```rust
use sea_orm::entity::prelude::*;
use miryad_core::{
    auth::MiryadAuthState,
    migration::Migrator,
    resource::{AccessPolicy, MiryadResource},
    rest::resource_router,
};
use sea_orm_migration::MigratorTrait;

// 1. Entité SeaORM
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "recipes")]
pub struct Model { #[sea_orm(primary_key)] pub id: i32, pub title: String, pub owner_id: i32 }
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)] pub enum Relation {}
impl ActiveModelBehavior for ActiveModel {}

// 2. Contrat unique — tout le reste est fourni
impl MiryadResource for Entity {
    fn resource_name() -> &'static str { "recipes" }
    fn read_policy() -> AccessPolicy { AccessPolicy::Public }
    fn write_policy() -> AccessPolicy { AccessPolicy::OwnerOnly }
    fn owner_column() -> Option<Column> { Some(Column::OwnerId) }
}

// 3. Montage axum (FromRef<MiryadAuthState>)
# async fn example(db: sea_orm::DatabaseConnection, auth_state: MiryadAuthState) {
Migrator::up(&db, None).await.unwrap();
let app = axum::Router::new()
    .merge(miryad_core::auth::auth_router::<MiryadAuthState>())
    .merge(resource_router::<Entity, MiryadAuthState>())
    .with_state(auth_state);
# }
```

* REST (`db`): `GET/POST /api/v1/recipes`, `GET/PUT/DELETE /api/v1/recipes/{id}` — paginé, filtré, RBAC auto.
* MCP (`mcp`, implique `db`): `POST /mcp` — 5 tools CRUD par entité.
* OpenAPI : `rest::openapi`. Le document des entités (`resource_openapi`) relève de `db` ; `openapi_router`
  sert n'importe quel document fourni par l'application. Swagger UI derrière `swagger-ui`.
* IR frontend pour le générateur TypeScript (`db`) : `ir::resource_ir`.

## Feature flags

| Feature | Effet | Dépendances |
|---------|-------|-------------|
| `static-frontend` *(default)* | Service SPA `frontend::static_frontend_router` | `tower-http` |
| `swagger-ui` | Swagger UI sur `/api/swagger-ui` | `utoipa-swagger-ui` |
| `db` *(default)* | Entités `MiryadResource`, comptes locaux, RBAC, migrations, tokens API — active `sea-orm` | `sea-orm`, `sea-orm-migration`, `hmac`, `sha2`, `rand`, `chrono`, `hex` |
| `mcp` | Serveur MCP JSON-RPC (implique `db`) | `vynil-core` |
| `workflow` | Moteur de workflow (DAG, Restate, steps Rhai, templating Handlebars central) ; implique `db` | `restate-sdk`, `vynil-core`, `tokio`, `uuid` |
| `prometheus` | Lecture Prometheus : avec `workflow`, `RhaiStep::with_prometheus` ; avec `lymaille`, `UpstreamModules::with_prometheus` et scripts de `ScriptRunner` | `vynil-core` |
| `loki` | Lecture Loki, mêmes branchements (`with_loki`) | `vynil-core` |
| `diag` | Lecture de l'API de diagnostic des instances vynil, mêmes branchements (`with_diag`) ; le client porte une identité unique pour l'application | `vynil-core`, `kube`, `k8s-openapi` |
| `systemone` | Client System One (`POST /v1/systemone`) ; kind de workflow `systemone` avec `workflow` | aucune |
| `matrix` | Client Matrix de bot (E2EE, store SeaORM), hors défaut ; implique `db` | `matrix-sdk`, `matrix-sdk-crypto`, `matrix-sdk-store-encryption`, `zeroize`, `tokio` |
| `lymaille` | Hôte de la bibliothèque `lymaille` (0.7.0) : stores SeaORM de ses objets, module des ressources, mémoire des sessions (`memory_session`, `memory_user`), outil `skill` et `session_context()`, kind `subagent` avec `workflow` ; avec `workflow`, délégation dans les sessions interactives (sous-agents, watchers, minuteurs ; **un seul réplica**, voir le CHANGELOG) ; implique `db` | `lymaille`, `rhai`, `rustls`, `zeroize`, `tokio`, `vynil-core` |
| `dashboards` | Backend de tableaux de bord : registre de types de widget à schémas JSON, définitions datées, résolution par écran, export TypeScript ; widget `scripted` (Rhai) avec `lymaille` ; implique `db` | `jsonschema`, `ts-rs` |
| `events` | Journal d'événements : émission transactionnelle, déduplication, dispatcher de remises par consommateur, audience par type, événement de fin de run ; implique `workflow` | aucune directe |
| `triggers` | Déclencheurs de workflow : liaisons par source d'événement ou horaire (cadence), tirs suivis et purgés ; implique `events` | aucune directe |
| `notifications` | Notifications in-app : boîte de réception par utilisateur nourrie par le journal (consommateur `NotificationsConsumer` à enregistrer dans la configuration d'`events`), coupures par type et portée, purge périodique Restate (`NotificationsJob` + `start_notifications`), routes de compte `/api/v1/notifications` (`notifications_router`, préfixe réservé une fois le routeur fusionné) et outils MCP à parité (`register_notification_tools`, avec `mcp`) ; implique `events` | aucune directe |
| `feeds` | Flux Atom/RSS : abonnements par utilisateur (plafond 200 par défaut), récupération gardée contre les adresses non publiques avec revalidation conditionnelle `304`, événement `feeds.entry.created` d'audience abonnés du flux, step de poll `feeds_poll` et sa liaison interne `feeds-poll`, routes de compte `/api/v1/feeds` (`feeds_router`, préfixe réservé une fois le routeur fusionné) et outils MCP à parité (`register_feed_tools`, avec `mcp`), module d'hôte Rhai `feed_reader` en lecture seule (avec `lymaille`) ; câblage : `register_feed_events` dans la configuration d'`events`, `FeedsService` construit une fois — politique réseau lue des variables `MIRYAD_FEEDS_{ALLOWED_CIDRS,ALLOWED_HOSTS,DENIED_CIDRS,MAX_BYTES,TIMEOUT_SECS,MAX_REDIRECTS}` (défauts et bornes : doc de `feeds::policy`) —, `FeedsPollStep` + `feeds_poll_binding` via `TriggersConfig::with_internal` ; implique `triggers`, donc `events` | `feed-rs`, `ipnet` |
| `embedding` | Plongaisons sémantiques : contrat `EmbeddableResource` (texte vectorisé depuis les colonnes sources, surchargeable), helpers de migration `add_embedding_columns`/`drop_embedding_columns` qui posent sur la table une colonne `vector` sans dimension ni index, ses colonnes compagnes et un déclencheur qui invalide sur tout chemin d'écriture ; réconciliation par le pas de workflow `embedding_reconcile` (`EmbeddingReconcileStep` + `embedding_reconcile_binding` via `TriggersConfig::with_internal`) — réservation par bail, appel au fournisseur hors transaction, réindexation sur changement de modèle ou de dimension sans migration ; recherche exacte par distance cosinus sans index, condition d'accès dans la même requête, repli mot-clé signalé `degraded` sans fournisseur ou fournisseur en panne ; surfaces de recherche : route `GET /api/v1/{resource}/search` (`search_router`, à fusionner à côté de `resource_router`, sans OpenAPI ni IR), outil MCP `{resource}_search` (`register_search_tool`, avec `mcp`) et recherche des agents par `register_search` du module de ressources (avec `lymaille`) ; avec `feeds`, recherche des entrées de flux dans les seuls flux suivis — `GET /api/v1/feeds/entries/search` (`feeds_search_router`), outil `feeds_entries_search` (`register_feed_search_tool`) et `FeedsHostModule::with_search` ; câblage : `EmbeddingService` construit une fois et passé à toutes les surfaces, fournisseur fourni au montage sur le port `EmbeddingProvider` de la crate (adaptateur `LymailleProvider` sous `lymaille`) ; exige PostgreSQL et `pgvector` (extension créée par un super-utilisateur, son schéma dans le `search_path`) ; implique `triggers`, donc `events` | `sea-orm/sqlx-postgres` (et `lymaille/embedder` sous `lymaille`) |

```bash
cargo doc --open --features mcp,swagger-ui
```

## Sans base de données

Sans la feature `db` (`default-features = false`), la crate ne tire ni `sea-orm` ni `sea-orm-migration`.
Ce profil sert une application qui écrit ses propres routes et n'a pas besoin de tables :

```toml
[dependencies]
miryad-core = { version = "0.1", default-features = false, features = ["swagger-ui"] }
```

Ajouter `static-frontend` à `features` si l'application sert son frontend compilé
(`default-features = false` le désactive).

Ce qui reste disponible :

* authentification OIDC navigateur (`auth::auth_router` : `/auth/login`, `/auth/callback`, `/auth/logout`)
  et cookie de session ;
* extracteurs `AuthUser` et `AuthPrincipal`, avec la validation d'un JWT OIDC en `Authorization: Bearer`
  (signature contrôlée contre le JWKS de l'émetteur, sans base) ;
* `rest::openapi::openapi_router` (et `swagger_ui_router` avec `swagger-ui`) pour un document OpenAPI écrit à la main ;
* le routeur frontend `frontend::static_frontend_router` (`static-frontend`) ;
* `query::Pagination`.

Ce qui disparaît :

* les entités `MiryadResource`, les routes REST générées (`resource_router`) et les outils MCP ;
* RBAC, comptes locaux, groupes et tokens API ;
* les migrations internes, le workflow et le client Matrix.

## Documentation

* Crate : <https://docs.rs/miryad-core>
* Architecture, décisions et reste à faire : [`dsd/`](dsd/) (Domain [`miryad-core`](dsd/miryad-core.md) et une
  Solution par surface)

## Licence

BSD 3-Clause. Les fichiers du store de chiffrement Matrix (`src/matrix/store/`, feature `matrix`) portent des portions dérivées de `matrix-sdk-sqlite` sous Apache-2.0 : voir `NOTICE` et `LICENSE-APACHE`.
