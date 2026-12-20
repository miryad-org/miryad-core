//! Module Rhai `resources` : accès des agents `lymaille` aux `MiryadResource` (`src/lymaille/
//! resource_module.sdd`). Une seule troisième surface (DSD `FR-2`, `DEC-15`, écritures au lot 2
//! `DEC-21`) : chaque lecture délègue à `rest::core::list` / `rest::core::get` et chaque écriture
//! à `rest::core::create` / `update` / `delete` — mêmes politiques, mêmes hooks que REST et MCP,
//! **aucune décision d'accès propre** (précédent : `src/mcp/registry.sdd`). Le principal est
//! reconstruit à **chaque appel** depuis le `subject` de la session (DSD `FR-4`, `DEC-3`) par
//! `Identity::resolve`, jamais mis en cache. Fonctions Rhai synchrones, pont `async` par
//! `vynil_core::rt::block_on` (précédent : les modules de `lymaille`). En step batch
//! (`scope = Some(WriteScope)`), les écritures sont idempotentes au rejeu par le journal
//! d'écritures (`store/write_journal.sdd`) : `replay`, sinon écrire, puis `record`. Sous la
//! feature `embedding`, le module ouvre aussi la recherche sémantique par `search(ressource,
//! requête[, options])`, déléguée à `embedding::search` (amendement 2026-11-29, DSD
//! `miryad-core/embedding` `FR-7`, `DEC-9`).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rhai::{Array, Dynamic, EvalAltResult, ImmutableString, Map, Module, Position};
use sea_orm::sea_query::Iden;
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};
use serde_json::{Value as JsonValue, json};
use vynil_core::rt::block_on;

use crate::auth::{AuthPrincipal, PrincipalSource};
use crate::ir::{EntityIr, resource_ir};
use crate::lymaille::store::write_journal::{Op, WriteScope, op_key, record, replay};
use crate::query::Pagination;
use crate::rbac::{ListAccess, can_create, list_access};
use crate::rest::RestEntity;
use crate::rest::core;
use crate::rest::error::RestError;
use crate::users::user;

#[cfg(feature = "embedding")]
use crate::embedding::config::EmbeddingService;
#[cfg(feature = "embedding")]
use crate::embedding::error::{EmbeddingError, EmbeddingFailure};
#[cfg(feature = "embedding")]
use crate::embedding::search::SearchParams;
#[cfg(feature = "embedding")]
use crate::embedding::source::EmbeddableResource;

use super::error::LymailleError;
use crate::lymaille::identity::Identity;

/// Plafond de `per_page` côté agent (DSD `OI-6`) : la taille d'une réponse est bornée ici et par
/// le plafond de rendu du bac à sable de `lymaille` (`SandboxLimits`), pas par un second plafond.
pub const LLM_MAX_PER_PAGE: u64 = 50;

/// `per_page` par défaut quand le script n'en donne pas — les 100 de la REST ne sont pas la
/// granularité d'un contexte de LLM.
pub const LLM_DEFAULT_PER_PAGE: u64 = 20;

/// Échecs du module, rendus en messages Rhai **fixes et courts** (spec `Must` « Erreurs »,
/// amendement lot 2) : jamais le texte brut d'une `DbErr` ni d'une `RestError` — le détail part
/// en `tracing::warn!`, sans contenu de ligne. Seule exception assumée : le message d'un
/// `HookError`, texte applicatif sans code ni contenu de ligne, rendu tel quel après `hook refused: `.
enum Failure {
    /// Ressource absente du registre — ou absente de sa partie écriture (`register_read_only`) :
    /// message `unknown resource: <nom>`.
    UnknownResource(String),
    /// `subject` de la session sans compte local (`Identity::resolve` → `UnknownSubject`).
    UnknownSubject,
    /// `RestError::NotFound` délégué.
    NotFound,
    /// `RestError::Forbidden` délégué — l'oracle d'existence de `rest::core` est préservé.
    Forbidden,
    /// Corps de script refusé par la conversion en `E::Model` : forme non-objet ou erreur serde
    /// sans chemin exploitable (amendement lot 2).
    InvalidBody,
    /// Champ absent de l'IR ou erreur serde `unknown field` : le chemin est rendu entre backticks.
    UnknownField(String),
    /// Autre erreur de forme serde avec un chemin de champ exploitable.
    InvalidFieldShape(String),
    /// Violation de contrainte d'unicité en création, sans correspondance trouvée en relecture
    /// (amendement lot 2, fenêtre de crash).
    Conflict,
    /// Marqueur de contrôle : violation d'unicité en création — relue par `label_column` par
    /// [`Handle::create`] avant le `conflict` ; jamais rendue telle quelle.
    UniqueViolation,
    /// `HookError` applicatif délégué : `hook refused: <message>` (amendement lot 2).
    HookRefused(String),
    /// Plafond [`MAX_WRITES_PER_RUN`] atteint pour la session ou le step (amendement lot 2).
    WriteLimit,
    /// Requête ou option de recherche refusée (amendement 2026-11-29, DSD
    /// `miryad-core/embedding` `FR-7`) : clé d'option inconnue, type faux, ou
    /// `EmbeddingError::InvalidQuery` délégué — jamais la valeur fautive.
    #[cfg(feature = "embedding")]
    InvalidArguments,
    /// Toute autre cause (détail déjà expédié en `warn!` par [`Failure::log`]).
    Internal,
}

/// Plafond d'écritures par session interactive ou par step (`max_writes_per_run` de la spec,
/// amendement lot 2) : borne un agent qui s'emballe. Compté à chaque appel `create`, `update`
/// ou `delete` — y compris au rejeu, pour que le compteur d'une reprise reproduise exactement
/// les appels du run d'origine.
const MAX_WRITES_PER_RUN: usize = 100;

impl Failure {
    /// Trace le détail (jamais un contenu de ligne) et rend la variante `internal error`.
    fn log(detail: impl std::fmt::Display) -> Self {
        tracing::warn!("lymaille resources module: {detail}");
        Self::Internal
    }

    /// Le pont `block_on` : refus du pont lui-même (runtime `current_thread`, exécution annulée)
    /// est une panne d'infrastructure, trace et rend `internal error`.
    fn bridge(detail: impl std::fmt::Display) -> Self {
        Self::log(detail)
    }

    /// Trace le détail (jamais un contenu de ligne) et rend la variante demandée.
    fn logged(detail: impl std::fmt::Display, failure: Self) -> Self {
        tracing::warn!("lymaille resources module: {detail}");
        failure
    }

    /// Message fixe rendu au script.
    fn message(&self) -> String {
        match self {
            Self::UnknownResource(name) => format!("unknown resource: {name}"),
            Self::UnknownSubject => "no account for this session".to_string(),
            Self::NotFound => "not found".to_string(),
            Self::Forbidden => "forbidden".to_string(),
            Self::InvalidBody => "invalid body".to_string(),
            Self::UnknownField(field) => format!("invalid body: unknown field `{field}`"),
            Self::InvalidFieldShape(field) => {
                format!("invalid body: field `{field}` has the wrong shape")
            }
            // `UniqueViolation` est un marqueur de contrôle rattrapé par la relecture ; si elle
            // atteignait le script, le `conflict` est le seul rendu honnête.
            Self::Conflict | Self::UniqueViolation => "conflict".to_string(),
            Self::HookRefused(message) => format!("hook refused: {message}"),
            Self::WriteLimit => "write limit reached".to_string(),
            #[cfg(feature = "embedding")]
            Self::InvalidArguments => "invalid arguments".to_string(),
            Self::Internal => "internal error".to_string(),
        }
    }

    /// Erreur d'exécution Rhai portant le message fixe (forme des modules de `lymaille`).
    fn into_eval_error(self) -> EvalAltResult {
        EvalAltResult::ErrorRuntime(Dynamic::from(self.message()), Position::NONE)
    }
}

impl From<Failure> for Box<EvalAltResult> {
    fn from(failure: Failure) -> Self {
        Box::new(failure.into_eval_error())
    }
}

impl From<RestError> for Failure {
    fn from(err: RestError) -> Self {
        match err {
            RestError::NotFound => Self::NotFound,
            RestError::Forbidden => Self::Forbidden,
            // Le `HookError` est un texte applicatif, sans code `MRD-*` ni contenu de ligne :
            // sa `message` est rendue telle quel après le préfixe (amendement lot 2).
            RestError::Application(hook) => {
                Self::logged(hook.message.clone(), Self::HookRefused(hook.message))
            }
            // Fenêtre de crash du `create` : marqueur de contrôle et non `internal error` (`./resource_module.sdd` #77).
            RestError::UniqueViolation => Self::UniqueViolation,
            other => Self::log(other),
        }
    }
}

impl From<LymailleError> for Failure {
    fn from(err: LymailleError) -> Self {
        match err {
            LymailleError::UnknownSubject => Self::UnknownSubject,
            other => Self::log(other),
        }
    }
}

impl From<sea_orm::DbErr> for Failure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::log(err)
    }
}

/// Traduction des échecs d'`embedding::search` (amendement 2026-11-29) : messages **fixes** —
/// `Forbidden` délégué tel quel, refus de paramètre (`InvalidQuery`) rendu `invalid arguments`
/// sans nommer la borne, toute autre cause en trace et `internal error`.
#[cfg(feature = "embedding")]
impl From<EmbeddingFailure> for Failure {
    fn from(err: EmbeddingFailure) -> Self {
        match err {
            EmbeddingFailure::Db(err) => Self::log(err),
            EmbeddingFailure::Invalid(EmbeddingError::Forbidden) => Self::Forbidden,
            EmbeddingFailure::Invalid(EmbeddingError::InvalidQuery(_)) => Self::InvalidArguments,
            other @ EmbeddingFailure::Invalid(_) => Self::log(other),
        }
    }
}

/// Trait privé d'accès en lecture à une entité enregistrée — enveloppe type-érasée de
/// `E: RestEntity`, déléguant intégralement à `rest::core` (aucune décision d'accès ici).
#[async_trait::async_trait]
trait Reader: Send + Sync {
    /// IR de l'entité (`resource_ir::<E>()`), pour `describe()`.
    fn ir(&self) -> EntityIr;

    /// La ressource est-elle lisible par cet appelant — `rbac::list_access` ≠ `Forbidden`, sans
    /// lire de ligne.
    async fn list_readable(
        &self,
        db: &DatabaseConnection,
        user: &user::Model,
    ) -> Result<bool, sea_orm::DbErr>;

    /// Liste déléguée : `rest::core::list` avec les valeurs de pagination déjà normalisées.
    async fn list(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        page: u64,
        per_page: u64,
        filter: Option<&str>,
    ) -> Result<JsonValue, Failure>;

    /// Ligne déléguée : `rest::core::get`.
    async fn get(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
    ) -> Result<JsonValue, Failure>;
}

struct ReaderImpl<E>(std::marker::PhantomData<E>);

#[async_trait::async_trait]
impl<E: RestEntity> Reader for ReaderImpl<E> {
    fn ir(&self) -> EntityIr {
        resource_ir::<E>()
    }

    async fn list_readable(
        &self,
        db: &DatabaseConnection,
        user: &user::Model,
    ) -> Result<bool, sea_orm::DbErr> {
        Ok(!matches!(
            list_access::<E>(db, user).await?,
            ListAccess::Forbidden
        ))
    }

    async fn list(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        page: u64,
        per_page: u64,
        filter: Option<&str>,
    ) -> Result<JsonValue, Failure> {
        // `resources::list` n'a ni critères ni tri : `ListQuery::default()` (arbitré 2026-11-16) —
        // le module Rhai garde page/per_page/filter.
        let page_result = core::list::<E>(
            db,
            principal,
            Some(page),
            Some(per_page),
            filter,
            crate::query::ListQuery::default(),
        )
        .await?;
        serde_json::to_value(page_result).map_err(Failure::log)
    }

    async fn get(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
    ) -> Result<JsonValue, Failure> {
        let record = core::get::<E>(db, principal, id).await?;
        serde_json::to_value(record).map_err(Failure::log)
    }
}

/// Trait privé d'accès en écriture à une entité enregistrée — enveloppe type-érasée de
/// `E: RestEntity`, déléguant intégralement à `rest::core::{create, update, delete}` (mêmes
/// `write_policy`, `owner_column` et hooks que REST et MCP, aucune décision d'accès ici —
/// amendement lot 2, DSD `DEC-21`).
#[async_trait::async_trait]
trait Writer: Send + Sync {
    /// Le principal peut-il écrire d'après `rbac` (`can_create` sur la `write_policy`, sans lire
    /// de ligne) — porte `writable` de `describe()`.
    async fn writable(&self, db: &DatabaseConnection, user: &user::Model) -> Result<bool, sea_orm::DbErr>;

    /// Création déléguée : `rest::core::create`. Une violation d'unicité rend
    /// [`Failure::UniqueViolation`] pour que le rejeu batch la rattape par relecture.
    async fn create(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        body: &JsonValue,
    ) -> Result<JsonValue, Failure>;

    /// Mise à jour déléguée : `rest::core::update` (naturellement idempotente).
    async fn update(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
        body: &JsonValue,
    ) -> Result<JsonValue, Failure>;

    /// Suppression déléguée : `rest::core::delete`, rendue `#{ deleted: true }`.
    async fn delete(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
    ) -> Result<JsonValue, Failure>;

    /// Relecture après violation d'unicité en création (fenêtre de crash du batch) : la ligne
    /// dont `label_column` porte la valeur du corps et dont tous les champs non-PK du corps sont
    /// égaux, sinon `None`.
    async fn reread_matching(
        &self,
        db: &DatabaseConnection,
        body: &JsonValue,
    ) -> Result<Option<JsonValue>, Failure>;
}

struct WriterImpl<E>(std::marker::PhantomData<E>);

/// Corps Rhai (déjà en JSON) converti en `E::Model` : un champ absent de l'IR ou une erreur serde
/// `unknown field` nomme le chemin entre backticks ; une autre erreur de forme nomme son chemin,
/// sans valeur ni texte serde au script. Le détail serde part en trace.
fn model_from_json<E: RestEntity>(body: &JsonValue) -> Result<E::Model, Failure> {
    let Some(object) = body.as_object() else {
        return Err(Failure::InvalidBody);
    };
    let ir = resource_ir::<E>();
    if let Some(key) = object
        .keys()
        .find(|key| !ir.fields.iter().any(|field| &field.name == *key))
    {
        return Err(Failure::logged(
            format!("unknown field `{key}`"),
            Failure::UnknownField(key.clone()),
        ));
    }
    serde_path_to_error::deserialize(body.clone()).map_err(|err| {
        let path = err.path().to_string();
        let unknown_field = err.inner().to_string().starts_with("unknown field");
        let path_is_usable = path != "."
            && !path.is_empty()
            && err
                .path()
                .iter()
                .all(|segment| !matches!(segment, serde_path_to_error::Segment::Unknown));
        let failure = if !path_is_usable {
            Failure::InvalidBody
        } else if unknown_field {
            Failure::UnknownField(path)
        } else {
            Failure::InvalidFieldShape(path)
        };
        Failure::logged(err, failure)
    })
}

/// Nom de champ de la clé primaire (la comparaison de relecture l'ignore : la PK est retirée du
/// corps par `rest::core::create`, une PK auto-attribuée n'est jamais « égale » au `0` du corps).
fn primary_key_field<E: RestEntity>() -> Option<String> {
    resource_ir::<E>()
        .fields
        .into_iter()
        .find(|field| field.is_primary_key)
        .map(|field| field.name)
}

#[async_trait::async_trait]
impl<E: RestEntity> Writer for WriterImpl<E> {
    async fn writable(&self, db: &DatabaseConnection, user: &user::Model) -> Result<bool, sea_orm::DbErr> {
        can_create::<E>(db, user).await
    }

    async fn create(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        body: &JsonValue,
    ) -> Result<JsonValue, Failure> {
        let model = model_from_json::<E>(body)?;
        // La violation d'unicité arrive déjà traduite en `RestError::UniqueViolation` par
        // `rest::core::create` (`unique_violation_or_database`, issue #77) : `RestError::Database`
        // n'en porte jamais une, aucune garde `sql_err()` ici (arbitré 2026-11-16).
        let created = core::create::<E>(db, principal, model).await?;
        serde_json::to_value(created).map_err(Failure::log)
    }

    async fn update(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
        body: &JsonValue,
    ) -> Result<JsonValue, Failure> {
        let model = model_from_json::<E>(body)?;
        let updated = core::update::<E>(db, principal, id, model).await?;
        serde_json::to_value(updated).map_err(Failure::log)
    }

    async fn delete(
        &self,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        id: i32,
    ) -> Result<JsonValue, Failure> {
        core::delete::<E>(db, principal, id).await?;
        Ok(json!({ "deleted": true }))
    }

    async fn reread_matching(
        &self,
        db: &DatabaseConnection,
        body: &JsonValue,
    ) -> Result<Option<JsonValue>, Failure> {
        let Some(label_column) = E::label_column() else {
            return Ok(None);
        };
        let Some(object) = body.as_object() else {
            return Ok(None);
        };
        let label_name = label_column.to_string();
        let Some(label_value) = (match object.get(&label_name) {
            Some(JsonValue::String(text)) => Some(sea_orm::Value::from(text.as_str())),
            Some(JsonValue::Number(number)) => number.as_i64().map(sea_orm::Value::from),
            _ => None,
        }) else {
            return Ok(None);
        };
        let primary_key = primary_key_field::<E>();
        for row in E::find().filter(label_column.eq(label_value)).all(db).await? {
            let row_json = serde_json::to_value(&row).map_err(Failure::log)?;
            let matches = object.iter().all(|(key, value)| {
                if primary_key.as_deref() == Some(key.as_str()) {
                    return true;
                }
                row_json.get(key) == Some(value)
            });
            if matches {
                return Ok(Some(row_json));
            }
        }
        Ok(None)
    }
}

/// Trait privé d'accès en recherche sémantique à une entité enregistrée (amendement
/// 2026-11-29, DSD `miryad-core/embedding` `FR-7`, `DEC-9`) — enveloppe type-érasée de
/// `E: EmbeddableResource`, déléguant intégralement à `embedding::search` (mêmes politiques de
/// lecture que REST et MCP, aucune décision d'accès ici).
#[cfg(feature = "embedding")]
#[async_trait::async_trait]
trait Searcher: Send + Sync {
    /// Recherche déléguée : `embedding::search::<E>` sur la base du service, rendue en JSON
    /// (`#{ items: [#{ item, distance }], degraded, not_up_to_date }`, `distance` nul en repli).
    async fn search(
        &self,
        service: &EmbeddingService,
        principal: &AuthPrincipal,
        params: SearchParams,
    ) -> Result<JsonValue, Failure>;
}

#[cfg(feature = "embedding")]
struct SearcherImpl<E>(std::marker::PhantomData<E>);

#[cfg(feature = "embedding")]
#[async_trait::async_trait]
impl<E: EmbeddableResource> Searcher for SearcherImpl<E> {
    async fn search(
        &self,
        service: &EmbeddingService,
        principal: &AuthPrincipal,
        params: SearchParams,
    ) -> Result<JsonValue, Failure> {
        let results = crate::embedding::search::search::<E>(service, principal, params).await?;
        serde_json::to_value(results).map_err(Failure::log)
    }
}

/// La partie recherche d'une entrée du registre (amendement 2026-11-29) : le service monté par
/// l'hôte (base, fournisseur, cible de la table) et l'enveloppe de délégation de l'entité.
#[cfg(feature = "embedding")]
struct SearchSlot {
    service: EmbeddingService,
    searcher: Box<dyn Searcher>,
}

/// Ce que le module expose d'une entité enregistrée : la lecture toujours, l'écriture seulement
/// si `register` (et non `register_read_only`) l'a ouverte, la recherche seulement si
/// `register_search` l'a ouverte (amendement 2026-11-29).
struct Entry {
    reader: Box<dyn Reader>,
    writer: Option<Box<dyn Writer>>,
    #[cfg(feature = "embedding")]
    search: Option<SearchSlot>,
}

/// Registre type-érasé des entités lues et écrites par les agents (précédent :
/// `McpToolRegistry`, `src/mcp/registry.sdd`) — `BTreeMap` trié par `resource_name`, aucune
/// entité par défaut : l'application choisit celles qu'elle ouvre aux agents.
#[derive(Default)]
pub struct ResourceRegistry {
    entries: BTreeMap<&'static str, Entry>,
}

/// Nom du lot 1 du registre, conservé comme alias déprécié de [`ResourceRegistry`] (amendement
/// lot 2, DSD `DEC-21`) : le registre porte désormais les écritures, son nom dit registre, pas
/// lecteurs.
#[deprecated(note = "renamed to `ResourceRegistry` (amendement lot 2, DSD `DEC-21`)")]
pub type ResourceReaders = ResourceRegistry;

impl ResourceRegistry {
    /// Registre vide.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enregistre lecture **et** écriture de `E` sous `E::resource_name()`, rend `&mut Self` pour
    /// l'enchaînement.
    ///
    /// # Panics
    ///
    /// Une clé déjà présente — y compris le même type enregistré deux fois — est une erreur de
    /// programmation détectée au démarrage (`assert!` explicite, même règle que
    /// `src/mcp/registry.rs`).
    pub fn register<E: RestEntity>(&mut self) -> &mut Self {
        let name = E::resource_name();
        assert!(
            !self.entries.contains_key(name),
            "`{name}` is already registered in the agent resource registry — duplicate \
             `resource_name` (the same entity type registered twice counts) is a programming \
             error, refusing to register it a second time"
        );
        self.entries.insert(
            name,
            Entry {
                reader: Box::new(ReaderImpl::<E>(std::marker::PhantomData)),
                writer: Some(Box::new(WriterImpl::<E>(std::marker::PhantomData))),
                #[cfg(feature = "embedding")]
                search: None,
            },
        );
        self
    }

    /// N'enregistre que la lecture de `E` — les verbes d'écriture traitent la ressource comme
    /// absente du registre (`unknown resource: <nom>` : le verbe n'est pas exposé pour elle,
    /// aucune décision d'accès propre). Même `assert!` de collision que [`Self::register`].
    ///
    /// # Panics
    ///
    /// Une clé déjà présente — y compris le même type enregistré deux fois — est une erreur de
    /// programmation détectée au démarrage (`assert!` explicite, même règle que
    /// `src/mcp/registry.rs`).
    pub fn register_read_only<E: RestEntity>(&mut self) -> &mut Self {
        let name = E::resource_name();
        assert!(
            !self.entries.contains_key(name),
            "`{name}` is already registered in the agent resource registry — duplicate \
             `resource_name` (the same entity type registered twice counts) is a programming \
             error, refusing to register it a second time"
        );
        self.entries.insert(
            name,
            Entry {
                reader: Box::new(ReaderImpl::<E>(std::marker::PhantomData)),
                writer: None,
                #[cfg(feature = "embedding")]
                search: None,
            },
        );
        self
    }

    /// Ouvre la recherche sémantique de `E` (amendement 2026-11-29, DSD
    /// `miryad-core/embedding` `FR-7`, `DEC-9`), **déjà enregistrée** par [`Self::register`] ou
    /// [`Self::register_read_only`] : le verbe `search` délègue à `embedding::search::<E>` sur la
    /// base du `service`, principal reconstruit à chaque appel, sans décision d'accès propre.
    /// Une recherche ne consomme aucun crédit d'écriture.
    ///
    /// # Panics
    ///
    /// Erreur de programmation détectée au démarrage, comme une collision (`assert!` explicite) :
    /// `E` absente du registre, ou sa table absente du `service` (déclaration d'embedding
    /// invalide comprise).
    #[cfg(feature = "embedding")]
    pub fn register_search<E: EmbeddableResource>(&mut self, service: EmbeddingService) -> &mut Self {
        let name = E::resource_name();
        assert!(
            self.entries.contains_key(name),
            "`{name}` is not registered in the agent resource registry — `register_search` only \
             opens the search of an entity already registered by `register` or \
             `register_read_only`; register it first"
        );
        let table = crate::embedding::source::declaration::<E>()
            .ok()
            .map(|declaration| declaration.table);
        assert!(
            table
                .as_ref()
                .is_some_and(|table| service.target(table).is_some()),
            "`{name}` has no embedding target registered in the `EmbeddingService` given to \
             `register_search` — declare a valid embedding and register the entity's table in \
             the service (`EmbeddingService::register`) first"
        );
        if let Some(entry) = self.entries.get_mut(name) {
            entry.search = Some(SearchSlot {
                service,
                searcher: Box::new(SearcherImpl::<E>(std::marker::PhantomData)),
            });
        }
        self
    }
}

/// Convertit une valeur Rhai (corps de script) en `serde_json::Value` — réciproque de
/// [`json_to_dynamic`] ; une valeur de forme non convertible (fonction, tableau interne) rend
/// `None`, traduite en `invalid body` par l'appelant.
///
/// `pub(crate)` (amendement du 2026-11-11, `../script_runner.sdd`) : l'exécuteur de script convertit
/// le `Dynamic` rendu **par la même conversion** que le module des ressources — une seule copie.
pub(crate) fn dynamic_to_json(value: &Dynamic) -> Option<JsonValue> {
    if value.is::<()>() {
        Some(JsonValue::Null)
    } else if value.is::<bool>() {
        value.as_bool().ok().map(JsonValue::Bool)
    } else if value.is::<i64>() {
        value.as_int().ok().map(|number| JsonValue::Number(number.into()))
    } else if value.is::<f64>() {
        value
            .as_float()
            .ok()
            .and_then(|number| serde_json::Number::from_f64(number).map(JsonValue::Number))
    } else if let Ok(text) = value.clone().into_string() {
        Some(JsonValue::String(text))
    } else if let Some(items) = value.clone().try_cast::<Array>() {
        let converted = items
            .into_iter()
            .map(|item| dynamic_to_json(&item))
            .collect::<Option<Vec<JsonValue>>>()?;
        Some(JsonValue::Array(converted))
    } else if let Some(map) = value.clone().try_cast::<Map>() {
        let mut object = serde_json::Map::new();
        for (key, item) in map {
            object.insert(key.to_string(), dynamic_to_json(&item)?);
        }
        Some(JsonValue::Object(object))
    } else {
        None
    }
}

/// Convertit un `serde_json::Value` (sortie de la délégation `rest::core`) en valeur Rhai.
/// `rhai` est compilé sans sa feature `serde` : la conversion est faite ici.
pub(crate) fn json_to_dynamic(value: JsonValue) -> Dynamic {
    match value {
        JsonValue::Null => Dynamic::UNIT,
        JsonValue::Bool(b) => Dynamic::from(b),
        JsonValue::Number(number) => number
            .as_i64()
            .map(Dynamic::from)
            .or_else(|| number.as_f64().map(Dynamic::from))
            .unwrap_or(Dynamic::UNIT),
        JsonValue::String(s) => Dynamic::from(s),
        JsonValue::Array(items) => Dynamic::from(items.into_iter().map(json_to_dynamic).collect::<Array>()),
        JsonValue::Object(object) => Dynamic::from(
            object
                .into_iter()
                .map(|(key, value)| (key.into(), json_to_dynamic(value)))
                .collect::<Map>(),
        ),
    }
}

/// Construit une valeur Rhai `#{}` à partir de ses champs nommés (forme des modules de
/// `lymaille`).
fn rhai_map<const N: usize>(fields: [(&str, Dynamic); N]) -> Dynamic {
    Dynamic::from(
        fields
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<Map>(),
    )
}

/// Options `#{ limit, max_distance }` de `search` (amendement 2026-11-29) : une clé autre que
/// ces deux-là, un `limit` non entier ou un `max_distance` non numérique est
/// `invalid arguments`, sans que la valeur fautive paraisse ; les bornes des valeurs lues
/// relèvent de `embedding::search::validate`, pas d'ici.
#[cfg(feature = "embedding")]
fn search_options(options: Option<JsonValue>) -> Result<(Option<u64>, Option<f64>), Failure> {
    let Some(options) = options else {
        return Ok((None, None));
    };
    let JsonValue::Object(options) = options else {
        return Err(Failure::InvalidArguments);
    };
    let mut limit = None;
    let mut max_distance = None;
    for (key, value) in options {
        match key.as_str() {
            "limit" => limit = Some(value.as_u64().ok_or(Failure::InvalidArguments)?),
            "max_distance" => max_distance = Some(value.as_f64().ok_or(Failure::InvalidArguments)?),
            _ => return Err(Failure::InvalidArguments),
        }
    }
    Ok((limit, max_distance))
}

/// Entrée `#{ name, filter_column, fields, writable }` de `describe()` — `filter_column` vaut
/// `()` quand l'entité n'en déclare pas ; `fields` est le tableau des `#{ name, type, nullable,
/// primary_key }` de `resource_ir::<E>()` ; `writable` est le droit d'écrire du principal
/// (amendement lot 2).
fn describe_entry(name: &str, ir: EntityIr, writable: bool) -> Dynamic {
    let fields: Array = ir
        .fields
        .into_iter()
        .map(|field| {
            rhai_map([
                ("name", Dynamic::from(field.name)),
                ("type", Dynamic::from(field.r#type)),
                ("nullable", Dynamic::from(field.nullable)),
                ("primary_key", Dynamic::from(field.is_primary_key)),
            ])
        })
        .collect();
    rhai_map([
        ("name", Dynamic::from(name.to_owned())),
        (
            "filter_column",
            ir.filter_column.map_or(Dynamic::UNIT, Dynamic::from),
        ),
        ("fields", Dynamic::from(fields)),
        ("writable", Dynamic::from(writable)),
    ])
}

/// État partagé des fonctions du module : registre, connexion, `subject` de la session, scope
/// d'idempotence du step batch et compteur d'écritures de la session ou du step.
#[derive(Clone)]
struct Handle {
    registry: Arc<ResourceRegistry>,
    db: DatabaseConnection,
    subject: String,
    scope: Option<WriteScope>,
    writes: Arc<AtomicUsize>,
}

impl Handle {
    /// Plafond d'écritures de la session ou du step : chaque appel `create`, `update` ou
    /// `delete` en consomme un, avant toute autre décision — un run rejoué rejoue le même
    /// nombre d'appels et se voit refuser les mêmes.
    fn charge_write(&self) -> Result<(), Failure> {
        if self.writes.fetch_add(1, Ordering::Relaxed) >= MAX_WRITES_PER_RUN {
            return Err(Failure::WriteLimit);
        }
        Ok(())
    }

    /// Partie écriture du registre pour `resource` — une ressource enregistrée en lecture seule
    /// (`register_read_only`) n'expose pas les verbes : `unknown resource: <nom>`.
    fn writer_of(&self, resource: &str) -> Result<&dyn Writer, Failure> {
        self.registry
            .entries
            .get(resource)
            .and_then(|entry| entry.writer.as_deref())
            .ok_or_else(|| Failure::UnknownResource(resource.to_owned()))
    }

    /// `Identity::resolve` du `subject` à CET instant, puis le `AuthPrincipal` passé à
    /// `rest::core` (DSD `FR-4`, `DEC-3` : jamis mis en cache entre deux appels). Une écriture
    /// batch sans compte de déclencheur échoue là (`no account for this session`, `FR-10`).
    async fn resolve_principal(&self) -> Result<AuthPrincipal, Failure> {
        let caller = Identity::new(self.db.clone()).resolve(&self.subject).await?;
        Ok(AuthPrincipal {
            subject: caller.subject,
            email: None,
            preferred_username: None,
            // Seule variante non portée par un transport HTTP (`auth/principal.sdd`,
            // amendement 2026-11-02) : accès d'agent reconstruit hors requête ; aucun
            // consommateur ne lit `source`.
            source: PrincipalSource::Agent,
        })
    }

    /// `describe()` : une entrée par ressource enregistrée dont `list_access` ≠ `Forbidden`,
    /// triées par nom (`entries` est un `BTreeMap`) ; `writable` est le droit d'écrire du
    /// principal d'après `rbac`, sans lire de ligne — une ressource non ouverte à l'écriture
    /// (`register_read_only`) n'y est jamais inscriptible. Sous `embedding`, `searchable` dit si
    /// `register_search` a ouvert la recherche de la ressource (amendement 2026-11-29).
    async fn describe(&self) -> Result<Array, Failure> {
        let caller = Identity::new(self.db.clone()).resolve(&self.subject).await?;
        let account = user::Entity::find_by_id(caller.user_id)
            .one(&self.db)
            .await?
            .ok_or(Failure::UnknownSubject)?;
        let mut entries = Array::new();
        for (name, entry) in &self.registry.entries {
            if entry.reader.list_readable(&self.db, &account).await? {
                let writable = match &entry.writer {
                    Some(writer) => writer.writable(&self.db, &account).await?,
                    None => false,
                };
                #[cfg(feature = "embedding")]
                let described = {
                    let mut described = describe_entry(name, entry.reader.ir(), writable);
                    if let Ok(mut map) = described.as_map_mut() {
                        let _searchable =
                            map.insert("searchable".into(), Dynamic::from(entry.search.is_some()));
                    }
                    described
                };
                #[cfg(not(feature = "embedding"))]
                let described = describe_entry(name, entry.reader.ir(), writable);
                entries.push(described);
            }
        }
        Ok(entries)
    }

    /// `list()` : principal résolu, ressource cherchée dans le registre, pagination normalisée
    /// par `Pagination::from_raw` puis écrêtée à `LLM_MAX_PER_PAGE`, délégation à `rest::core`.
    async fn list(
        &self,
        resource: &str,
        filter: Option<&str>,
        page: Option<u64>,
        per_page: Option<u64>,
    ) -> Result<Dynamic, Failure> {
        let principal = self.resolve_principal().await?;
        let entry = self
            .registry
            .entries
            .get(resource)
            .ok_or_else(|| Failure::UnknownResource(resource.to_owned()))?;
        let pagination = Pagination::from_raw(page, Some(per_page.unwrap_or(LLM_DEFAULT_PER_PAGE)));
        let per_page = pagination.per_page.min(LLM_MAX_PER_PAGE);
        let value = entry
            .reader
            .list(&self.db, &principal, pagination.page, per_page, filter)
            .await?;
        Ok(json_to_dynamic(value))
    }

    /// `get()` : principal résolu, ressource cherchée, ligne déléguée à `rest::core::get`.
    async fn get(&self, resource: &str, id: i64) -> Result<Dynamic, Failure> {
        let principal = self.resolve_principal().await?;
        let entry = self
            .registry
            .entries
            .get(resource)
            .ok_or_else(|| Failure::UnknownResource(resource.to_owned()))?;
        let id = i32::try_from(id).map_err(|_| Failure::log("get id out of the i32 range"))?;
        let value = entry.reader.get(&self.db, &principal, id).await?;
        Ok(json_to_dynamic(value))
    }

    /// `search()` (amendement 2026-11-29, DSD `miryad-core/embedding` `FR-7`) : principal
    /// reconstruit à chaque appel, ressource cherchée dans la partie recherche du registre
    /// (absente du registre **ou sans recherche** : `unknown resource: <nom>`), options triées
    /// avant toute délégation (`invalid arguments`), puis recherche déléguée à
    /// `embedding::search` sur la base du service — mêmes politiques que REST et MCP, aucune
    /// décision d'accès propre, aucun crédit d'écriture consommé.
    #[cfg(feature = "embedding")]
    async fn search(
        &self,
        resource: &str,
        query: String,
        options: Option<JsonValue>,
    ) -> Result<Dynamic, Failure> {
        let principal = self.resolve_principal().await?;
        let slot = self
            .registry
            .entries
            .get(resource)
            .and_then(|entry| entry.search.as_ref())
            .ok_or_else(|| Failure::UnknownResource(resource.to_owned()))?;
        let (limit, max_distance) = search_options(options)?;
        let value = slot
            .searcher
            .search(
                &slot.service,
                &principal,
                SearchParams {
                    query,
                    limit,
                    max_distance,
                },
            )
            .await?;
        Ok(json_to_dynamic(value))
    }

    /// `create()` (amendement lot 2) — ordre d'idempotence imposé par `store/write_journal.sdd` :
    /// `replay` ; sinon écrire ; puis `record`. La violation d'unicité au rejeu batch est
    /// rattrapée par relecture sur `label_column` : contenu égal, succès journalisé ; contenu
    /// différent, `conflict`.
    async fn create(&self, resource: String, body: JsonValue) -> Result<Dynamic, Failure> {
        self.charge_write()?;
        let principal = self.resolve_principal().await?;
        let writer = self.writer_of(&resource)?;
        let key = op_key(Op::Create, &resource, None, &body);
        if let Some(scope) = &self.scope
            && let Some(journaled) = replay(&self.db, scope, &key).await?
        {
            return Ok(json_to_dynamic(journaled));
        }
        let outcome = writer.create(&self.db, &principal, &body).await;
        let value = match outcome {
            Ok(value) => value,
            Err(Failure::UniqueViolation) if self.scope.is_some() => {
                match writer.reread_matching(&self.db, &body).await? {
                    Some(row) => row,
                    None => return Err(Failure::Conflict),
                }
            }
            Err(Failure::UniqueViolation) => return Err(Failure::Conflict),
            Err(other) => return Err(other),
        };
        self.record_write(&key, &value).await?;
        Ok(json_to_dynamic(value))
    }

    /// `update()` — naturellement idempotent ; le journal rend le résultat déjà obtenu au rejeu.
    async fn update(&self, resource: String, id: i64, body: JsonValue) -> Result<Dynamic, Failure> {
        self.charge_write()?;
        let principal = self.resolve_principal().await?;
        let id = i32::try_from(id).map_err(|_| Failure::log("update id out of the i32 range"))?;
        let writer = self.writer_of(&resource)?;
        let key = op_key(Op::Update, &resource, Some(id), &body);
        if let Some(scope) = &self.scope
            && let Some(journaled) = replay(&self.db, scope, &key).await?
        {
            return Ok(json_to_dynamic(journaled));
        }
        let value = writer.update(&self.db, &principal, id, &body).await?;
        self.record_write(&key, &value).await?;
        Ok(json_to_dynamic(value))
    }

    /// `delete()` — naturellement idempotent ; une ligne déjà absente sans que le journal
    /// l'atteste reste `not found` (le succès du rejeu vient du `replay`, pas d'un pardon).
    async fn delete(&self, resource: String, id: i64) -> Result<Dynamic, Failure> {
        self.charge_write()?;
        let principal = self.resolve_principal().await?;
        let id = i32::try_from(id).map_err(|_| Failure::log("delete id out of the i32 range"))?;
        let writer = self.writer_of(&resource)?;
        let key = op_key(Op::Delete, &resource, Some(id), &JsonValue::Null);
        if let Some(scope) = &self.scope
            && let Some(journaled) = replay(&self.db, scope, &key).await?
        {
            return Ok(json_to_dynamic(journaled));
        }
        let value = writer.delete(&self.db, &principal, id).await?;
        self.record_write(&key, &value).await?;
        Ok(json_to_dynamic(value))
    }

    /// `record` du résultat de l'écriture dans le journal du step (aucun effet en session
    /// interactive, `scope = None`).
    async fn record_write(&self, key: &str, result: &JsonValue) -> Result<(), Failure> {
        if let Some(scope) = &self.scope {
            record(&self.db, scope, key, result).await?;
        }
        Ok(())
    }
}

/// Pont sync → async d'une future du module (forme du `bridge` des modules de `lymaille`) : le
/// refus du pont lui-même est tracé et rendu `internal error`.
fn drive<T>(future: impl Future<Output = Result<T, Failure>>) -> Result<T, Box<EvalAltResult>> {
    match block_on(future) {
        Ok(outcome) => outcome.map_err(Into::into),
        Err(bridge_err) => Err(Failure::bridge(bridge_err).into()),
    }
}

/// Construit le module Rhai `resources` : `describe()`, `list(ressource, filtre)`,
/// `list(ressource, filtre, page, par_page)`, `get(ressource, id)`, et les verbes d'écriture
/// `create(ressource, corps)`, `update(ressource, id, corps)`, `delete(ressource, id)`
/// (amendement lot 2). Sous `embedding`, aussi `search(ressource, requête)` et
/// `search(ressource, requête, options)` (amendement 2026-11-29). `scope = None` : session
/// interactive, pas de journal ; `scope = Some` : step batch idempotent par
/// `store/write_journal.sdd`.
#[must_use]
pub fn resources_module(
    registry: Arc<ResourceRegistry>,
    db: DatabaseConnection,
    subject: String,
    scope: Option<WriteScope>,
) -> Module {
    let mut module = Module::new();
    let handle = Handle {
        registry,
        db,
        subject,
        scope,
        writes: Arc::new(AtomicUsize::new(0)),
    };

    let describe_handle = handle.clone();
    let _describe = module.set_native_fn("describe", move || -> Result<Array, Box<EvalAltResult>> {
        drive(describe_handle.describe())
    });
    let list_handle = handle.clone();
    let _list_2 = module.set_native_fn(
        "list",
        move |resource: ImmutableString, filter: ImmutableString| -> Result<Dynamic, Box<EvalAltResult>> {
            let filter = if filter.is_empty() {
                None
            } else {
                Some(filter.as_str())
            };
            drive(list_handle.list(resource.as_str(), filter, None, None))
        },
    );
    let page_list_handle = handle.clone();
    let _list_4 = module.set_native_fn(
        "list",
        move |resource: ImmutableString,
              filter: ImmutableString,
              page: i64,
              per_page: i64|
              -> Result<Dynamic, Box<EvalAltResult>> {
            let filter = if filter.is_empty() {
                None
            } else {
                Some(filter.as_str())
            };
            drive(page_list_handle.list(
                resource.as_str(),
                filter,
                u64::try_from(page).ok(),
                u64::try_from(per_page).ok(),
            ))
        },
    );
    let get_handle = handle.clone();
    let _get = module.set_native_fn(
        "get",
        move |resource: ImmutableString, id: i64| -> Result<Dynamic, Box<EvalAltResult>> {
            drive(get_handle.get(resource.as_str(), id))
        },
    );
    #[cfg(feature = "embedding")]
    register_search_functions(&mut module, &handle);
    let create_handle = handle.clone();
    let _create = module.set_native_fn(
        "create",
        move |resource: ImmutableString, body: Map| -> Result<Dynamic, Box<EvalAltResult>> {
            match dynamic_to_json(&Dynamic::from(body)) {
                Some(body) => drive(create_handle.create(resource.to_string(), body)),
                None => Err(Failure::InvalidBody.into()),
            }
        },
    );
    let update_handle = handle.clone();
    let _update = module.set_native_fn(
        "update",
        move |resource: ImmutableString, id: i64, body: Map| -> Result<Dynamic, Box<EvalAltResult>> {
            match dynamic_to_json(&Dynamic::from(body)) {
                Some(body) => drive(update_handle.update(resource.to_string(), id, body)),
                None => Err(Failure::InvalidBody.into()),
            }
        },
    );
    let delete_handle = handle;
    let _delete = module.set_native_fn(
        "delete",
        move |resource: ImmutableString, id: i64| -> Result<Dynamic, Box<EvalAltResult>> {
            drive(delete_handle.delete(resource.to_string(), id))
        },
    );
    module
}

/// Enregistre les deux arités de `search` sur le module (amendement 2026-11-29, DSD
/// `miryad-core/embedding` `FR-7`) : `search(ressource, requête)` et
/// `search(ressource, requête, #{ limit, max_distance })` — options converties en JSON, la forme
/// non convertible étant refusée `invalid arguments` avant tout appel.
#[cfg(feature = "embedding")]
fn register_search_functions(module: &mut Module, handle: &Handle) {
    let search_handle = handle.clone();
    let _search_2 = module.set_native_fn(
        "search",
        move |resource: ImmutableString, query: ImmutableString| -> Result<Dynamic, Box<EvalAltResult>> {
            drive(search_handle.search(resource.as_str(), query.to_string(), None))
        },
    );
    let options_search_handle = handle.clone();
    let _search_3 = module.set_native_fn(
        "search",
        move |resource: ImmutableString,
              query: ImmutableString,
              options: Map|
              -> Result<Dynamic, Box<EvalAltResult>> {
            match dynamic_to_json(&Dynamic::from(options)) {
                Some(options) => {
                    drive(options_search_handle.search(resource.as_str(), query.to_string(), Some(options)))
                }
                None => Err(Failure::InvalidArguments.into()),
            }
        },
    );
}

#[cfg(test)]
mod tests;
