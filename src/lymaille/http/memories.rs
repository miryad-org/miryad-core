//! Handlers JSON de la mémoire de l'utilisateur (`src/lymaille/http/memories.sdd`).

use axum::Json;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::extract::rejection::QueryRejection;
use axum::http::StatusCode;
use serde::Deserialize;
use serde::Serialize;

use ::lymaille::Memory;
use ::lymaille::MemoryLevel;
use ::lymaille::MemoryScope;
use ::lymaille::MemoryStore as _;
use ::lymaille::ModulesError;

use crate::auth::AuthPrincipal;
use crate::auth::MiryadAuthState;
use crate::lymaille::error::LymailleError;
use crate::lymaille::identity::CallerPrincipal;
use crate::lymaille::identity::Identity;
use crate::lymaille::store::SeaMemoryStore;
use crate::rest::error::RestError;

/// Query commune des cinq routes : `level` obligatoire (`user` ou `shared`), `reference`
/// obligatoire non blanche pour `shared`, ignorée pour `user`. Tout champ inconnu est refusé.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MemoryQuery {
    /// Niveau demandé, en chaîne — validée à la main, jamais par serde.
    level: Option<String>,
    /// Référence de la portée partagée (chez l'hôte : un identifiant de projet).
    reference: Option<String>,
}

/// Liste rendue par `GET /memories` : les résumés de l'appelant, dans l'ordre du store.
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct MemoryListBody {
    /// Les mémoires de l'appelant pour le niveau et la référence demandés.
    items: Vec<MemoryItem>,
}

/// Résumé d'une mémoire listée : l'identifiant et le titre, jamais le corps.
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct MemoryItem {
    /// Identifiant de la mémoire.
    id: String,
    /// Titre de la mémoire.
    title: String,
}

/// Mémoire rendue par `GET /memories/{id}`, `POST /memories` et `PUT /memories/{id}` : le corps
/// est rendu tel que stocké à son propriétaire (aucun masquage — c'est sa donnée).
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct MemoryBody {
    /// Identifiant de la mémoire.
    id: String,
    /// Titre de la mémoire.
    title: String,
    /// Corps de la mémoire, tel que stocké.
    body: String,
}

/// Corps `POST /memories` : `{ id, title, body }` (`Returns` de `./memories.sdd`).
/// `deny_unknown_fields` refuse tout champ inconnu, comme la query commune.
#[derive(Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryCreate {
    /// Identifiant de la mémoire, dans les bornes d'écriture de `./memories.sdd`.
    id: String,
    /// Titre, non blanc, dans les bornes d'écriture de `./memories.sdd`.
    title: String,
    /// Corps, dans les bornes d'écriture de `./memories.sdd`.
    body: String,
}

/// Corps `PUT /memories/{id}` : `{ title, body }` — l'identifiant vient du chemin, jamais du
/// corps (`Returns` de `./memories.sdd`). `deny_unknown_fields` refuse tout champ inconnu.
#[derive(Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryUpdate {
    /// Titre, non blanc, dans les bornes d'écriture de `./memories.sdd`.
    title: String,
    /// Corps, dans les bornes d'écriture de `./memories.sdd`.
    body: String,
}

/// Traduction des erreurs (`Raises` de `./memories.sdd`, même table que `./routes.sdd`) :
/// `UnknownSubject`/`Forbidden` → `403`, `InvalidDefinition` → `422` à texte fixe, le reste
/// (dont `Store`, code `MRD-LYMAILLE-009`) → `500` — le code voyage dans la `Display` portée par
/// la trace `error!` de `RestError::Internal`, jamais sur le fil, et le texte d'une erreur ne
/// porte jamais un contenu de Memory.
fn to_rest(error: LymailleError) -> RestError {
    match error {
        LymailleError::UnknownSubject | LymailleError::Forbidden(_) => RestError::Forbidden,
        LymailleError::InvalidDefinition(_) => RestError::InvalidInput("invalid memory request".to_owned()),
        other => RestError::Internal(other.to_string()),
    }
}

/// Le principal d'appel du `subject` du `AuthPrincipal` (`Must` : le `subject` vient uniquement
/// du principal, jamais de la query ni d'un corps), résolu comme `./routes.sdd` — un `subject`
/// sans compte local est un `403`, jamais un principal vide.
async fn caller_of(auth: &MiryadAuthState, subject: &str) -> Result<CallerPrincipal, RestError> {
    Identity::new(auth.db.clone())
        .resolve(subject)
        .await
        .map_err(to_rest)
}

/// La portée demandée par la query commune (`Accepts` de `./memories.sdd`) : `level` obligatoire
/// en chaîne validée à la main — `user` ou `shared` seulement, `session` comme toute autre
/// valeur et l'absence de `level` rendent `422` ; pour `shared`, la `reference` doit être non
/// blanche, pour `user` elle est ignorée. La `reference` rendue est rognée (`trim`) : la portée
/// du store est construite sur la valeur rognée (arbitrage — même référence que
/// `../store/memory_user.sdd`). Tout champ inconnu de la query est refusé par
/// `deny_unknown_fields` et rendu au même `422` à texte fixe.
fn scope_of(query: &Result<Query<MemoryQuery>, QueryRejection>) -> Result<(MemoryLevel, String), RestError> {
    let query = match query {
        Ok(Query(query)) => query,
        Err(_rejection) => return Err(RestError::InvalidInput("invalid memory query".to_owned())),
    };
    let level = match query.level.as_deref() {
        Some("user") => MemoryLevel::User,
        Some("shared") => MemoryLevel::Shared,
        Some(_) | None => {
            return Err(RestError::InvalidInput("invalid memory level".to_owned()));
        }
    };
    let reference = query.reference.clone().unwrap_or_default();
    let reference = reference.trim().to_owned();
    if level == MemoryLevel::Shared && reference.is_empty() {
        return Err(RestError::InvalidInput(
            "shared memory reference required".to_owned(),
        ));
    }
    Ok((level, reference))
}

/// Corps JSON accepté : toute syntaxe ou forme invalide (champ inconnu, champ manquant) est le
/// même `422` à texte fixe (`Returns` de `./memories.sdd`, champ inconnu refusé).
fn json_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, RestError> {
    match body {
        Ok(Json(value)) => Ok(value),
        Err(_rejection) => Err(RestError::InvalidInput("invalid memory body".to_owned())),
    }
}

/// Borne d'écriture de l'identifiant (`Returns` de `./memories.sdd`), en caractères.
const MAX_ID_CHARS: usize = 128;

/// Borne d'écriture du titre (`Returns` de `./memories.sdd`), en caractères.
const MAX_TITLE_CHARS: usize = 200;

/// Borne d'écriture du corps (`Returns` de `./memories.sdd`), en caractères.
const MAX_BODY_CHARS: usize = 65_536;

/// Borne d'écriture de l'`id` (`Returns` de `./memories.sdd`) : 1 à 128 caractères, sans `/`
/// ni blanc en tête ou en queue. Le blanc interne passe la borne HTTP mais est refusé plus bas
/// par `Memory::new` (`./memories.rs`, branche défensive) — le même `422` à texte fixe.
fn valid_id(id: &str) -> Result<(), RestError> {
    if !id.is_empty() && id.chars().count() <= MAX_ID_CHARS && !id.contains('/') && id.trim() == id {
        Ok(())
    } else {
        Err(RestError::InvalidInput("invalid memory id".to_owned()))
    }
}

/// Borne d'écriture du `title` (`Returns` de `./memories.sdd`) : non blanc, au plus 200
/// caractères.
fn valid_title(title: &str) -> Result<(), RestError> {
    if !title.trim().is_empty() && title.chars().count() <= MAX_TITLE_CHARS {
        Ok(())
    } else {
        Err(RestError::InvalidInput("invalid memory title".to_owned()))
    }
}

/// Borne d'écriture du `body` (`Returns` de `./memories.sdd`) : au plus 65 536 caractères.
fn valid_body(body: &str) -> Result<(), RestError> {
    if body.chars().count() <= MAX_BODY_CHARS {
        Ok(())
    } else {
        Err(RestError::InvalidInput("invalid memory body".to_owned()))
    }
}

/// Portée du store pour la portée demandée — miroir de `scope_for_caller` (privée) de
/// `../store/memory_user.rs` : `User` → la portée utilisateur du `subject` (la `reference` est
/// ignorée) ; `Shared` → la portée partagée de la `reference` rognée. `scope_of` a déjà refusé
/// `Session` (et toute autre valeur) avant cet appel : la branche joker garde le même refus
/// fixe que le store, jamais un `unreachable!`.
fn store_scope(level: MemoryLevel, reference: &str, subject: &str) -> Result<MemoryScope, RestError> {
    match level {
        MemoryLevel::User => Ok(MemoryScope::user(subject)),
        MemoryLevel::Shared => Ok(MemoryScope::shared(reference)),
        _ => Err(RestError::InvalidInput("invalid memory level".to_owned())),
    }
}

/// Traduit un échec du store de mémoires en erreur de l'hôte — miroir de `from_memory_store`
/// (privée) de `../store/memory_user.rs` : la variante `Store` porte un texte déjà expurgé par
/// `db_text` ; toute autre variante amont — impossible depuis ce store — est réduite à une
/// phrase fixe, sans contenu de Memory (`Must not` de `../store/memory.sdd`).
fn from_memory_store(error: ModulesError) -> LymailleError {
    match error {
        ModulesError::Store(text) => LymailleError::Store(text),
        _ => LymailleError::Store("memory store failed".to_owned()),
    }
}

/// `GET /memories?level=&reference=` : les mémoires de l'appelant (ordre du store), résumés
/// `{id, title}` — le corps n'apparaît jamais dans une liste.
pub(super) async fn list_memories(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    query: Result<Query<MemoryQuery>, QueryRejection>,
) -> Result<Json<MemoryListBody>, RestError> {
    let (level, reference) = scope_of(&query)?;
    let caller = caller_of(&auth, &principal.subject).await?;
    let items = crate::lymaille::store::list_memories(&auth.db, &caller, level, &reference)
        .await
        .map_err(to_rest)?;
    Ok(Json(MemoryListBody {
        items: items
            .iter()
            .map(|summary| MemoryItem {
                id: summary.id().to_owned(),
                title: summary.title().to_owned(),
            })
            .collect(),
    }))
}

/// `GET /memories/{id}?level=&reference=` : la mémoire de l'appelant rendue `{id, title, body}`
/// (le corps est rendu tel que stocké à son propriétaire) ; absente ou d'un autre : le même
/// `404` indiscernable (seule la portée du principal est lue).
pub(super) async fn read_memory(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<String>,
    query: Result<Query<MemoryQuery>, QueryRejection>,
) -> Result<Json<MemoryBody>, RestError> {
    let (level, reference) = scope_of(&query)?;
    let caller = caller_of(&auth, &principal.subject).await?;
    let memory = crate::lymaille::store::read_memory(&auth.db, &caller, level, &reference, &id)
        .await
        .map_err(to_rest)?
        .ok_or(RestError::NotFound)?;
    Ok(Json(MemoryBody {
        id: memory.id().to_owned(),
        title: memory.title().to_owned(),
        body: memory.body().to_owned(),
    }))
}

/// `DELETE /memories/{id}?level=&reference=` : `204` si la ligne existait dans la portée de
/// l'appelant, `404` sinon — la suppression d'un autre est le même `404` qu'une ligne absente.
pub(super) async fn delete_memory(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<String>,
    query: Result<Query<MemoryQuery>, QueryRejection>,
) -> Result<StatusCode, RestError> {
    let (level, reference) = scope_of(&query)?;
    let caller = caller_of(&auth, &principal.subject).await?;
    if crate::lymaille::store::delete_memory(&auth.db, &caller, level, &reference, &id)
        .await
        .map_err(to_rest)?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(RestError::NotFound)
    }
}

/// `POST /memories?level=&reference=` : crée la Memory de l'appelant dans la portée demandée
/// (`Returns` de `./memories.sdd`) — `201` `{ id, title, body }` ; l'identifiant déjà pris dans
/// la portée rend `409` ; les bornes d'écriture sont celles du `Returns` (sinon `422`). Le
/// `subject` vient uniquement du principal ; la mémoire d'un autre n'est jamais écrite.
pub(super) async fn create_memory(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    query: Result<Query<MemoryQuery>, QueryRejection>,
    body: Result<Json<MemoryCreate>, JsonRejection>,
) -> Result<(StatusCode, Json<MemoryBody>), RestError> {
    let (level, reference) = scope_of(&query)?;
    let body = json_body(body)?;
    valid_id(&body.id)?;
    valid_title(&body.title)?;
    valid_body(&body.body)?;
    let caller = caller_of(&auth, &principal.subject).await?;
    if crate::lymaille::store::read_memory(&auth.db, &caller, level, &reference, &body.id)
        .await
        .map_err(to_rest)?
        .is_some()
    {
        return Err(RestError::UniqueViolation);
    }
    let scope = store_scope(level, &reference, &caller.subject)?;
    // `Memory::new` refuse tout blanc dans l'identifiant (y compris interne, que la borne HTTP
    // laisse passer) : le même `422` à texte fixe, jamais un `500` ni un contenu de Memory.
    let memory = Memory::new(&body.id, &body.title, &body.body)
        .map_err(|_cause| RestError::InvalidInput("invalid memory id".to_owned()))?;
    SeaMemoryStore::new(auth.db.clone(), caller.subject.clone())
        .put(&scope, &memory)
        .await
        .map_err(|error| to_rest(from_memory_store(error)))?;
    Ok((
        StatusCode::CREATED,
        Json(MemoryBody {
            id: body.id,
            title: body.title,
            body: body.body,
        }),
    ))
}

/// `PUT /memories/{id}?level=&reference=` : remplace le titre et le corps de la Memory de
/// l'appelant (`Returns` de `./memories.sdd`) — `200` `{ id, title, body }` ; absente (ou
/// d'un autre) : le même `404` indiscernable, jamais de création. L'`id` vient du chemin, le
/// `subject` uniquement du principal ; les bornes d'écriture sont celles du `Returns`.
pub(super) async fn update_memory(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<String>,
    query: Result<Query<MemoryQuery>, QueryRejection>,
    body: Result<Json<MemoryUpdate>, JsonRejection>,
) -> Result<(StatusCode, Json<MemoryBody>), RestError> {
    let (level, reference) = scope_of(&query)?;
    let body = json_body(body)?;
    valid_id(&id)?;
    valid_title(&body.title)?;
    valid_body(&body.body)?;
    let caller = caller_of(&auth, &principal.subject).await?;
    if crate::lymaille::store::read_memory(&auth.db, &caller, level, &reference, &id)
        .await
        .map_err(to_rest)?
        .is_none()
    {
        return Err(RestError::NotFound);
    }
    let scope = store_scope(level, &reference, &caller.subject)?;
    let memory = Memory::new(&id, &body.title, &body.body)
        .map_err(|_cause| RestError::InvalidInput("invalid memory id".to_owned()))?;
    SeaMemoryStore::new(auth.db.clone(), caller.subject.clone())
        .put(&scope, &memory)
        .await
        .map_err(|error| to_rest(from_memory_store(error)))?;
    Ok((
        StatusCode::OK,
        Json(MemoryBody {
            id,
            title: body.title,
            body: body.body,
        }),
    ))
}

#[cfg(test)]
mod tests {
    //! Les `Scenario` de `./memories.sdd` exercés par `tower::ServiceExt::oneshot` sur le
    //! montage des routes de mémoire, SQLite mémoire (motif de `../routes/tests.rs`).

    use super::create_memory;
    use super::delete_memory;
    use super::list_memories;
    use super::read_memory;
    use super::update_memory;
    use crate::lymaille::http::routes::fix;
    use crate::lymaille::store::memory::SeaMemoryStore;
    use crate::lymaille::store::test_support::test_db;

    use ::lymaille::Memory;
    use ::lymaille::MemoryScope;
    use ::lymaille::MemoryStore as _;
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::StatusCode;
    use axum::http::header::AUTHORIZATION;
    use axum::http::header::CONTENT_TYPE;
    use axum::routing::get;
    use sea_orm::DatabaseConnection;
    use serde_json::Value;
    use serde_json::json;
    use tower::ServiceExt;

    /// Le montage des routes de mémoire — miroir du nest de `conversations_router` (l'agrégation
    /// exacte est sous contrat de ./mod.rs, testée là-bas).
    fn app(db: DatabaseConnection) -> Router {
        Router::new()
            .nest(
                "/api/v1/lymaille",
                Router::new()
                    .route("/memories", get(list_memories).post(create_memory))
                    .route(
                        "/memories/{id}",
                        get(read_memory).put(update_memory).delete(delete_memory),
                    ),
            )
            .with_state(fix::test_state(db))
    }

    /// Réponse lue : statut et corps JSON (ou le texte d'erreur rendu par `RestError`).
    async fn serve(app: Router, request: Request<Body>) -> (StatusCode, Value) {
        let response = app.oneshot(request).await.expect("le routeur repond");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("corps lisible");
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_cause| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };
        (status, value)
    }

    fn get_bearer(uri: &str, token: &str) -> Request<Body> {
        Request::builder()
            .method("GET")
            .uri(uri)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .expect("requete de lecture valide")
    }

    fn delete_bearer(uri: &str, token: &str) -> Request<Body> {
        Request::builder()
            .method("DELETE")
            .uri(uri)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .expect("requete de suppression valide")
    }

    /// Requête JSON (`POST`/`PUT`) : corps sérialisé, `Content-Type: application/json`.
    fn json_bearer(method: &str, uri: &str, token: &str, body: &Value) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("requete JSON valide")
    }

    /// Mémoire posée par le store lui-même (`./memory.sdd`), même motif que les tests de
    /// `../store/memory_user.rs`.
    async fn seed(
        db: &DatabaseConnection,
        subject: &str,
        scope: MemoryScope,
        id: &str,
        title: &str,
        body: &str,
    ) {
        SeaMemoryStore::new(db.clone(), subject.to_owned())
            .put(&scope, &Memory::new(id, title, body).expect("une Memory valide"))
            .await
            .expect("la Memory de test s'écrit");
    }

    /// Scenario « un utilisateur liste, lit et supprime sa mémoire utilisateur et son niveau
    /// partagé » : alice porte `u1` (utilisateur) et `s1` (partagée, référence `projet-1`) ; les
    /// listes portent respectivement `u1` et `s1`, la lecture rend `{id,title,body}`, le
    /// `DELETE` du même chemin rend `204` puis `404`.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_utilisateur_liste_lit_et_supprime_sa_memoire_utilisateur_et_son_niveau_partage() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        seed(
            &db,
            "alice",
            MemoryScope::user("alice"),
            "u1",
            "titre u1",
            "corps u1",
        )
        .await;
        seed(
            &db,
            "alice",
            MemoryScope::shared("projet-1"),
            "s1",
            "titre s1",
            "corps s1",
        )
        .await;

        let (status, body) = serve(
            app(db.clone()),
            get_bearer("/api/v1/lymaille/memories?level=user", &alice),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "liste utilisateur : {body}");
        assert_eq!(
            body["items"],
            json!([{ "id": "u1", "title": "titre u1" }]),
            "la liste utilisateur porte u1 : {body}"
        );

        let (status, body) = serve(
            app(db.clone()),
            get_bearer(
                "/api/v1/lymaille/memories?level=shared&reference=projet-1",
                &alice,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "liste partagée : {body}");
        assert_eq!(
            body["items"],
            json!([{ "id": "s1", "title": "titre s1" }]),
            "la liste partagée porte s1 : {body}"
        );

        let (status, body) = serve(
            app(db.clone()),
            get_bearer(
                "/api/v1/lymaille/memories/s1?level=shared&reference=projet-1",
                &alice,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "lecture : {body}");
        assert_eq!(
            body,
            json!({ "id": "s1", "title": "titre s1", "body": "corps s1" }),
            "la lecture rend id, title, body : {body}"
        );

        let uri = "/api/v1/lymaille/memories/s1?level=shared&reference=projet-1";
        let (status, body) = serve(app(db.clone()), delete_bearer(uri, &alice)).await;
        assert_eq!(
            status,
            StatusCode::NO_CONTENT,
            "la suppression de la ligne existante rend 204 : {body}"
        );
        let (status, body) = serve(app(db.clone()), delete_bearer(uri, &alice)).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "la seconde suppression rend 404 : {body}"
        );
    }

    /// La référence du niveau partagé est rognée avant de construire la portée (arbitrage) : une
    /// Memory écrite par `SeaMemoryStore` sous `MemoryScope::shared("projet-1")` est listée par
    /// `GET /memories?level=shared&reference=%20projet-1%20` — la référence de la query arrive
    /// non rognée (`" projet-1 "`) et la portée construite est celle de la référence rognée.
    #[tokio::test(flavor = "multi_thread")]
    async fn une_reference_partagee_entouree_espaces_est_listee() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        seed(
            &db,
            "alice",
            MemoryScope::shared("projet-1"),
            "s1",
            "titre s1",
            "corps s1",
        )
        .await;

        let (status, body) = serve(
            app(db),
            get_bearer(
                "/api/v1/lymaille/memories?level=shared&reference=%20projet-1%20",
                &alice,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "liste partagée : {body}");
        assert_eq!(
            body["items"],
            json!([{ "id": "s1", "title": "titre s1" }]),
            "la référence rognée liste s1 : {body}"
        );
    }

    /// Scenario « la mémoire d'un autre utilisateur est invisible » : bob porte une Memory
    /// partagée `s1` de référence `projet-1` ; la liste d'alice sur ce niveau est vide et la
    /// lecture de `s1` par alice rend `404`.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_memoire_dun_autre_utilisateur_est_invisible() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        seed(
            &db,
            "bob",
            MemoryScope::shared("projet-1"),
            "s1",
            "titre s1",
            "corps s1",
        )
        .await;

        let (status, body) = serve(
            app(db.clone()),
            get_bearer(
                "/api/v1/lymaille/memories?level=shared&reference=projet-1",
                &alice,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "liste partagée d'alice : {body}");
        assert_eq!(
            body["items"],
            json!([]),
            "la liste d'alice ne porte jamais la mémoire de bob : {body}"
        );

        let (status, body) = serve(
            app(db.clone()),
            get_bearer(
                "/api/v1/lymaille/memories/s1?level=shared&reference=projet-1",
                &alice,
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "la lecture de la mémoire de bob est un 404 indiscernable : {body}"
        );
    }

    /// Scenario « paramètres invalides » : un utilisateur authentifié reçoit `422` sur
    /// `?level=session`, `?level=shared` sans référence, `?level=x`, sans `level`, avec un champ
    /// inconnu ou une référence partagée blanche ; sans authentification, `401`.
    #[tokio::test(flavor = "multi_thread")]
    async fn parametres_invalides_revendent_422_et_anonyme_401() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        let refuses = [
            "/api/v1/lymaille/memories?level=session",
            "/api/v1/lymaille/memories?level=shared",
            "/api/v1/lymaille/memories?level=shared&reference=",
            "/api/v1/lymaille/memories?level=x",
            "/api/v1/lymaille/memories",
            "/api/v1/lymaille/memories?level=user&inconnu=1",
            "/api/v1/lymaille/memories/s1?level=session",
            "/api/v1/lymaille/memories/s1?level=x",
            "/api/v1/lymaille/memories/s1",
        ];
        for uri in refuses {
            let (status, body) = serve(app(db.clone()), get_bearer(uri, &alice)).await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "GET {uri} : paramètres invalides refusés en 422 : {body}"
            );
        }
        let (status, body) = serve(
            app(db.clone()),
            delete_bearer("/api/v1/lymaille/memories/s1?level=x", &alice),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "DELETE avec paramètres invalides refusé en 422 : {body}"
        );

        let anonyme = Request::builder()
            .method("GET")
            .uri("/api/v1/lymaille/memories?level=user")
            .body(Body::empty())
            .expect("requete anonyme valide");
        let (status, body) = serve(app(db), anonyme).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "l'anonyme est refusé à la porte : {body}"
        );
    }

    /// Scenario « création puis modification » : un utilisateur authentifié `POST` `k` au
    /// niveau partagé (`201` `{ id, title, body }`), `POST` `k` à nouveau (`409` —
    /// l'identifiant est déjà pris dans la portée), `PUT` `k` (`200` avec le nouveau contenu
    /// relu), puis `PUT` un identifiant absent (`404`, jamais de création).
    #[tokio::test(flavor = "multi_thread")]
    async fn creation_puis_modification() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        let create_uri = "/api/v1/lymaille/memories?level=shared&reference=projet-1";
        let update_uri = "/api/v1/lymaille/memories/k?level=shared&reference=projet-1";

        let (status, body) = serve(
            app(db.clone()),
            json_bearer(
                "POST",
                create_uri,
                &alice,
                &json!({ "id": "k", "title": "titre k", "body": "corps k" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "la création rend 201 : {body}");
        assert_eq!(
            body,
            json!({ "id": "k", "title": "titre k", "body": "corps k" }),
            "la création rend id, title, body : {body}"
        );

        let (status, body) = serve(
            app(db.clone()),
            json_bearer(
                "POST",
                create_uri,
                &alice,
                &json!({ "id": "k", "title": "autre titre", "body": "autre corps" }),
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::CONFLICT,
            "l'identifiant déjà pris dans la portée rend 409 : {body}"
        );

        let (status, body) = serve(
            app(db.clone()),
            json_bearer(
                "PUT",
                update_uri,
                &alice,
                &json!({ "title": "nouveau titre", "body": "nouveau corps" }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "la modification rend 200 : {body}");
        assert_eq!(
            body,
            json!({ "id": "k", "title": "nouveau titre", "body": "nouveau corps" }),
            "la modification rend le nouveau contenu : {body}"
        );

        let (status, body) = serve(app(db.clone()), get_bearer(update_uri, &alice)).await;
        assert_eq!(status, StatusCode::OK, "la relecture rend 200 : {body}");
        assert_eq!(
            body,
            json!({ "id": "k", "title": "nouveau titre", "body": "nouveau corps" }),
            "la relecture porte le nouveau contenu : {body}"
        );

        let (status, body) = serve(
            app(db),
            json_bearer(
                "PUT",
                "/api/v1/lymaille/memories/absent?level=shared&reference=projet-1",
                &alice,
                &json!({ "title": "titre", "body": "corps" }),
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "le PUT d'un absent rend 404, jamais de création : {body}"
        );
    }

    /// Scenario « écriture hors bornes » : un utilisateur authentifié `POST` un titre blanc,
    /// un identifiant contenant `/`, un corps de 65 537 caractères ou au niveau `session` —
    /// chaque appel rend `422` et rien n'est écrit.
    #[tokio::test(flavor = "multi_thread")]
    async fn ecriture_hors_bornes() {
        let db = test_db().await;
        let alice = fix::token_for(&db, "alice").await;
        let create_uri = "/api/v1/lymaille/memories?level=shared&reference=projet-1";
        let refus = [
            (
                json!({ "id": "k", "title": "   ", "body": "corps" }),
                "titre blanc",
            ),
            (
                json!({ "id": "a/b", "title": "titre", "body": "corps" }),
                "identifiant contenant `/`",
            ),
            (
                json!({ "id": "k", "title": "titre", "body": "x".repeat(65_537) }),
                "corps de 65 537 caractères",
            ),
        ];
        for (body, libelle) in refus {
            let (status, rendu) =
                serve(app(db.clone()), json_bearer("POST", create_uri, &alice, &body)).await;
            assert_eq!(
                status,
                StatusCode::UNPROCESSABLE_ENTITY,
                "{libelle} : écriture hors bornes refusée en 422 : {rendu}"
            );
        }
        let (status, body) = serve(
            app(db.clone()),
            json_bearer(
                "POST",
                "/api/v1/lymaille/memories?level=session",
                &alice,
                &json!({ "id": "k", "title": "titre", "body": "corps" }),
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "le niveau session n'est pas monté : 422 : {body}"
        );

        let (status, body) = serve(app(db), get_bearer(create_uri, &alice)).await;
        assert_eq!(status, StatusCode::OK, "liste après refus : {body}");
        assert_eq!(body["items"], json!([]), "rien n'est écrit par un refus : {body}");
    }
}
