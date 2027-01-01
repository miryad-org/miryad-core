//! Handlers JSON des conversations interactives (`src/lymaille/http/routes.sdd`).

use axum::Json;
use axum::extract::Extension;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use sea_orm::ConnectionTrait as _;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use serde::Deserialize;
use serde::Serialize;
use std::time::Duration;
use zeroize::Zeroizing;

use ::lymaille::DraftKind;
use ::lymaille::ImageData;
use ::lymaille::ImageMediaType;
use ::lymaille::Message;
use ::lymaille::RHAI_PAD_TOOL;
use ::lymaille::Reasoning;
use ::lymaille::Redactor;
use ::lymaille::ReviewState;
use ::lymaille::ScriptInput;
use ::lymaille::ScriptRecord;
use ::lymaille::SessionFilter;
use ::lymaille::SessionId;
use ::lymaille::SessionKind;
use ::lymaille::SessionState;
use ::lymaille::SessionStore as _;
use ::lymaille::SessionSummary;
use ::lymaille::Timestamp;
use ::lymaille::TodoList;
use ::lymaille::ToolOutcome;

use crate::auth::AuthPrincipal;
use crate::auth::MiryadAuthState;
use crate::auth::PrincipalSource;
use crate::lymaille::definitions::toolset::DEFAULT_RENDER_CAP_CHARS;
use crate::lymaille::error::LymailleError;
use crate::lymaille::identity::Identity;
use crate::lymaille::interactive::activation::activate_toolset;
use crate::lymaille::interactive::activation::discard_draft;
use crate::lymaille::interactive::event::SessionEvent;
use crate::lymaille::interactive::event::SessionEventKind;
use crate::lymaille::interactive::event::SessionOutcome;
use crate::lymaille::interactive::event::TodoEntry;
use crate::lymaille::interactive::event::borne_script;
use crate::lymaille::interactive::manager::ListedConversation;
use crate::lymaille::interactive::manager::SendImagesError;
use crate::lymaille::interactive::manager::SessionHandle;
use crate::lymaille::interactive::manager::SessionManager;
use crate::lymaille::reasoning::effective_default;
use crate::lymaille::store::LymailleStores;
use crate::lymaille::store::db_text;
use crate::lymaille::store::purge::delete_sessions;
use crate::rest::error::RestError;

/// Plafond du texte d'un message (`Must` de `./routes.sdd`) : 32 Ko. Le corps total est borné
/// plus haut par `DefaultBodyLimit` — 32 Mio sur cette seule route depuis l'amendement 0.11.0
/// (images), 64 Ko ailleurs (`./mod.sdd`).
const MAX_TEXT_BYTES: usize = 32 * 1024;

/// Plafond du filtre `q` de la liste (`Must` de `./routes.sdd`, 0.14.0) : 256 caractères, au-delà
/// un `422` à texte fixe.
const MAX_QUERY_CHARS: usize = 256;

/// Plafond des identifiants de `POST /conversations/delete` (`Must` de `./routes.sdd`, 0.14.0) :
/// 500 au plus, au-delà un `422` à texte fixe.
const MAX_DELETE_IDS: usize = 500;

/// Table des sessions, nom complet (`../store/purge.sdd`, `../store/session_index.sdd`) — lue
/// directement par le filtre « par ancienneté » de `POST /conversations/delete` : le `Purpose` de
/// `./routes.sdd` autorise les routes à lire le store persisté via l'état d'authentification
/// (précédent `history` et la garde `DELETE`).
const SESSIONS_TABLE: &str = "miryad_lymaille_sessions";

/// Traduction des erreurs `LymailleError` (`Must` de `./routes.sdd`) : textes fixes, jamais le
/// contenu d'un message, d'un jeton, d'un prompt ni d'une URL. `UnknownSubject`/`Forbidden` →
/// `403`, `NotFound` → `404` indiscernable, `Conflict` → `409`, `InvalidDefinition` → `422` ;
/// `Store` et le reste → `500` — le code `MRD-LYMAILLE-*` voyage dans la `Display` portée par la
/// trace `error!` de `RestError::Internal`, jamais sur le fil.
fn to_rest(error: LymailleError) -> RestError {
    match error {
        LymailleError::UnknownSubject | LymailleError::Forbidden(_) => RestError::Forbidden,
        LymailleError::NotFound(_) => RestError::NotFound,
        LymailleError::Conflict(_) => RestError::Conflict,
        LymailleError::InvalidDefinition(_) => {
            RestError::InvalidInput("invalid conversation definition".to_owned())
        }
        other => RestError::Internal(other.to_string()),
    }
}

/// Corps JSON accepté : toute syntaxe ou forme invalide est le même `422` à texte fixe ; les
/// corps à l'ancienne (`kind`/`agent_id`, tout champ inconnu, `context` manquant) tombent là
/// (`Must` de `./routes.sdd`, `Scenario` « le corps d'ouverture à l'ancienne est refusé »).
fn json_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, RestError> {
    match body {
        Ok(Json(value)) => Ok(value),
        Err(_rejection) => Err(RestError::InvalidInput("invalid JSON body".to_owned())),
    }
}

/// Identifiant de session du chemin : toute forme invalide est un `404` indiscernable.
fn parse_session(text: &str) -> Result<SessionId, RestError> {
    SessionId::new(text).ok_or(RestError::NotFound)
}

/// Jeton `forward` transmis à `SessionManager::send` (`Must` de `./routes.sdd`) : seul le JWT
/// Bearer d'une session OIDC validée est relayé ; le cookie de session et les tokens API n'en
/// transmettent aucun. Le jeton n'est jamais journalisé.
fn forward_token(source: &PrincipalSource) -> Option<Zeroizing<String>> {
    match source {
        PrincipalSource::Bearer { jwt } => Some(Zeroizing::new(jwt.clone())),
        PrincipalSource::Session { .. } | PrincipalSource::ApiToken { .. } | PrincipalSource::Agent => None,
    }
}

/// Anse JSON d'une session ouverte ou reprise (`Must` de `./routes.sdd`) : la nature rendue est
/// celle que le type du contexte a résolue (`DEC-28`), jamais une nature demandée à l'appelant.
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct SessionBody {
    /// Identifiant opaque de la session.
    id: String,
    /// Nature résolue (`work`/`config`, lowercase comme l'amont).
    kind: SessionKind,
    /// Agent retenu (explicite ou défaut du type).
    agent_id: String,
    /// Contexte persisté de la session.
    context: String,
}

/// Anse de `resume` : la même session, plus les avis de provenance de la reprise (`OI-8`).
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct ResumeBody {
    /// Identifiant opaque de la session.
    id: String,
    /// Nature rechargée.
    kind: SessionKind,
    /// Agent rechargé.
    agent_id: String,
    /// Contexte relu de la ligne (colonne immuable).
    context: String,
    /// Avis de provenance (empreinte ou version changée) ; vide quand rien n'a bougé.
    notices: Vec<String>,
}

/// Le corps `{ "context": "…", "agent": "…" }` de l'ouverture (`DEC-28`) : `deny_unknown_fields`
/// est ce qui refuse le contrat d'avant R12 (`kind`, `agent_id`) comme tout champ inconnu.
#[derive(Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateBody {
    /// Nom du contexte (`G_…`, privé, ou `H_…`) sur lequel ouvrir.
    context: String,
    /// Agent explicite, sinon le défaut du type du contexte (`#[ts(optional)]` de l'arbitrage
    /// #72 du 2026-11-16 : `agent?: string` à l'export ; côté serde, absent vaut `None`, inchangé).
    #[ts(optional)]
    agent: Option<String>,
}

/// Le corps `{ "text": "…", "images": [ … ] }` d'un message (amendement 0.11.0 images,
/// `./routes.sdd`) : `text` non vide et ≤ 32 Ko ; `images` facultatif, chaque entrée portant un
/// `mediaType` (`image/png`, `image/jpeg`, `image/webp`) et un `data` en base64. Le type
/// TypeScript du champ est rendu **en ligne** (`#[ts(type = …)]`) : `ImageBody` n'est pas exporté
/// et la liste d'`export_typescript` de ../interactive/event.rs reste inchangée.
#[derive(Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub(crate) struct TextBody {
    /// Texte du message (non vide, ≤ 32 Ko — vérifié par le handler).
    text: String,
    /// Images jointes au message (amendement 0.11.0) — facultative : absente ou vide, l'envoi
    /// vaut un envoi texte. Base64 ou type invalides : `422` à texte fixe ; un refus de
    /// `lymaille` : `422` portant son identifiant.
    #[serde(default)]
    #[ts(optional)]
    #[ts(type = "Array<{ mediaType: \"image/png\" | \"image/jpeg\" | \"image/webp\"; data: string }>")]
    images: Vec<ImageBody>,
}

/// Une image du corps d'un message (amendement 0.11.0, `./routes.sdd`) : le nom MIME sérialisé
/// du type déclaré (la clé JSON est `mediaType`) et les octets en base64 standard (la clé JSON
/// est `data`). Tout autre type ou base64 invalide est un `422` à texte fixe (`decode_images`).
#[derive(Deserialize)]
pub(crate) struct ImageBody {
    /// Nom MIME sérialisé du type déclaré : `image/png`, `image/jpeg` ou `image/webp`.
    #[serde(rename = "mediaType")]
    media_type: String,
    /// Octets de l'image en base64 standard.
    data: String,
}

/// Filtre de liste `?agent=&kind=&limit=&context=&q=` — tout est optionnel, le vide garde tout.
/// `context` filtre par égalité exacte sur le contexte de la session (issue #114) ; `q` (0.14.0)
/// restreint aux sessions dont le titre ou un message d'utilisateur ou d'assistant contient la
/// requête, casse ignorée.
#[derive(Deserialize)]
pub(super) struct ListQuery {
    agent: Option<String>,
    kind: Option<String>,
    limit: Option<String>,
    context: Option<String>,
    q: Option<String>,
}

/// Filtre `?scripts=` de l'historique (issue #144) : booléen, défaut `false` ; toute valeur
/// non booléenne est refusée en `422` (`Must` de `./routes.sdd`). La valeur est portée en
/// chaîne et parsée à la main — même motif que le filtre `kind` de la liste : le refus est un
/// `422` à texte fixe, jamais une rejection d'extracteur.
#[derive(Deserialize)]
pub(super) struct HistoryQuery {
    scripts: Option<String>,
}

/// Résumés expurgés rendus par `GET /conversations` : six clés par ligne, le détail (fonctions,
/// erreurs rhai) de `SessionSummary` reste derrière.
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct ListBody {
    /// Les sessions de l'appelante selon le filtre.
    items: Vec<SessionItem>,
}

#[derive(Serialize, ts_rs::TS)]
pub(crate) struct SessionItem {
    id: String,
    title: String,
    agent: String,
    kind: SessionKind,
    #[ts(type = "number")]
    turns: u64,
    review: Option<String>,
    /// Vrai si la session est **épinglée dans ce processus** (amendement du 2026-12-07 de
    /// `./routes.sdd`, DSD `FR-6` : `SessionManager::is_pinned`) ; faux sans délégation, sans
    /// état armé ou si le plafond a refusé l'épinglage. Aucune autre information sur la
    /// délégation n'est exposée.
    armed: bool,
    /// Le contexte de la session (amendement du 2026-12-13, issue #114) — chaîne, **vide sans
    /// contexte**.
    context: String,
    /// La date de dernière activité (amendement du 2026-12-13, issue #114) — RFC 3339 UTC.
    updated_at: String,
}

#[derive(Serialize, ts_rs::TS)]
pub(crate) struct CancelledBody {
    /// `true` si un tour actif venait d'être signalé.
    cancelled: bool,
}

/// L'historique rendu sous les types du flux (`Must` de `./routes.sdd`, DSD `DEC-30`) : mêmes
/// `SessionEvent` que le SSE, le client lit puis s'abonne sans trou de type.
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct HistoryBody {
    /// L'état persisté rendu en événements (chronologique).
    events: Vec<SessionEvent>,
    /// Cartes de sous-agent de la conversation (`Must` de 0.14.0) : sessions `<id>-…` du même
    /// sujet, dans l'ordre de création ; liste vide sans sous-agent. Le type TypeScript est rendu
    /// **en ligne** (`#[ts(type = …)]`) : `SubagentBody` n'est pas exporté et la liste
    /// d'`export_typescript` de ../interactive/event.rs reste inchangée (précédent
    /// `TextBody.images`).
    #[ts(type = "Array<{ session: string; agent: string }>")]
    subagents: Vec<SubagentBody>,
    /// La liste des tâches persistée de la session (`Must` de 0.15.0, `./routes.sdd`) : les
    /// [`TodoEntry`] de ../interactive/event.sdd, masquées comme le reste de l'historique ;
    /// liste vide quand il n'y en a pas ou qu'elle est illisible.
    todo: Vec<TodoEntry>,
}

/// Carte d'un sous-agent de l'historique (`Must` de 0.14.0, `./routes.sdd`) : l'identifiant de
/// la session de sous-agent (`<id>-…`) et le nom de son agent. Non exportée pour TypeScript — le
/// type est rendu en ligne sur `HistoryBody.subagents` (précédent `ImageBody`).
#[derive(Serialize)]
pub(crate) struct SubagentBody {
    /// Identifiant de la session de sous-agent.
    session: String,
    /// Nom de l'agent de la session de sous-agent.
    agent: String,
}

/// Le rapport d'activation rendu par `POST /toolsets/{name}/activate` (miroir JSON de
/// `ActivationReport`).
#[derive(Serialize, ts_rs::TS)]
pub(crate) struct ActivationBody {
    name: String,
    version: String,
    previous_version: Option<String>,
}

fn session_body(handle: &SessionHandle) -> SessionBody {
    SessionBody {
        id: handle.id.as_str().to_owned(),
        kind: handle.kind,
        agent_id: handle.agent_id.clone(),
        context: handle.context.clone(),
    }
}

/// `POST /conversations` : ouverture par contexte (`DEC-28`) — la nature vient du TYPE du
/// contexte, l'agent est optionnel (défaut du type sinon).
pub(super) async fn create_conversation(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    body: Result<Json<CreateBody>, JsonRejection>,
) -> Result<(StatusCode, Json<SessionBody>), RestError> {
    let body = json_body(body)?;
    let handle = manager
        .open(&principal.subject, &body.context, body.agent.as_deref())
        .await
        .map_err(to_rest)?;
    Ok((StatusCode::CREATED, Json(session_body(&handle))))
}

/// `GET /conversations?agent=&kind=&limit=` : résumés expurgés des sessions de l'appelante.
pub(super) async fn list_conversations(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListBody>, RestError> {
    let mut filter = SessionFilter::new();
    if let Some(agent) = query.agent {
        filter = filter.with_agent(agent);
    }
    filter = match query.kind.as_deref() {
        None => filter,
        Some("work") => filter.with_kind(SessionKind::Work),
        Some("config") => filter.with_kind(SessionKind::Config),
        Some(_) => return Err(RestError::InvalidInput("invalid kind filter".to_owned())),
    };
    if let Some(limit) = query.limit {
        let parsed = limit
            .parse::<usize>()
            .map_err(|_cause| RestError::InvalidInput("invalid limit filter".to_owned()))?;
        filter = filter.with_limit(parsed);
    }
    // Filtre `q` (0.14.0, `Must` de `./routes.sdd`) : au plus 256 caractères, `q` vide ne filtre
    // pas — le filtre lui-même est appliqué par l'index, **avant** la limite.
    let query_filter = query.q.as_deref().filter(|q| !q.is_empty());
    if let Some(q) = query_filter
        && q.chars().count() > MAX_QUERY_CHARS
    {
        return Err(RestError::InvalidInput("invalid q filter".to_owned()));
    }
    let entries = manager
        .list_entries(
            &principal.subject,
            &filter,
            query.context.as_deref(),
            query_filter,
        )
        .await
        .map_err(to_rest)?;
    Ok(Json(ListBody {
        items: entries
            .iter()
            .map(|entry| session_item(&manager, entry))
            .collect(),
    }))
}

/// Ligne expurgée d'une conversation listée : le titre est déjà masqué par le `Redactor` côté
/// `list_entries` de `SessionManager` ; l'état de revue ne rend que sa classe, jamais la raison ;
/// `armed` dit si la session est épinglée dans ce processus (amendement du 2026-12-07, DSD
/// `FR-6`) ; `context` et `updated_at` complètent la ligne (amendement du 2026-12-13, issue
/// #114) — le contexte est vide sans contexte, la date en RFC 3339 UTC.
fn session_item(manager: &SessionManager, entry: &ListedConversation) -> SessionItem {
    let summary = &entry.summary;
    SessionItem {
        id: summary.id().as_str().to_owned(),
        title: summary.title().to_owned(),
        agent: summary.agent().to_owned(),
        kind: summary.kind(),
        turns: summary.turns(),
        review: render_review(summary.review()),
        armed: session_armed(manager, summary),
        context: entry.context.clone(),
        updated_at: entry
            .updated_at
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    }
}

/// `armed` de la ligne de liste : la session est-elle épinglée dans ce processus
/// (`SessionManager::is_pinned`, amendement du 2026-12-07 de `./routes.sdd`, DSD `FR-6`) ? Gaté
/// comme l'indicateur lui-même : sans la feature `workflow`, pas de table des pilotes — jamais.
#[cfg(feature = "workflow")]
fn session_armed(manager: &SessionManager, summary: &SessionSummary) -> bool {
    manager.is_pinned(summary.id())
}

#[cfg(not(feature = "workflow"))]
fn session_armed(_manager: &SessionManager, _summary: &SessionSummary) -> bool {
    false
}

fn render_review(review: Option<&ReviewState>) -> Option<String> {
    match review {
        Some(ReviewState::Done) => Some("done".to_owned()),
        Some(ReviewState::Requested(_)) => Some("requested".to_owned()),
        Some(_) | None => None,
    }
}

/// `POST /conversations/{id}/messages` : lance le tour sans l'attendre (`202`) ; le jeton Bearer
/// de la requête, s'il existe, est transmis à `send` (usage `forward`, jamais journalisé).
/// Amendement 0.11.0 (images) : le corps peut porter `images` ; une base64 ou un type invalide
/// est un `422` à texte fixe (`decode_images`), et un refus d'image de `lymaille` est un `422`
/// portant son identifiant (`send_error`). Une liste vide vaut l'envoi texte d'avant.
pub(super) async fn send_message(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Path(id): Path<String>,
    body: Result<Json<TextBody>, JsonRejection>,
) -> Result<StatusCode, RestError> {
    let session = parse_session(&id)?;
    let body = json_body(body)?;
    if body.text.is_empty() || body.text.len() > MAX_TEXT_BYTES {
        return Err(RestError::InvalidInput(
            "message text must be non-empty and at most 32 KiB".to_owned(),
        ));
    }
    let images = decode_images(body.images)?;
    manager
        .send_with_images_classifiee(
            &principal.subject,
            &session,
            body.text,
            forward_token(&principal.source),
            images,
        )
        .await
        .map_err(send_error)?;
    Ok(StatusCode::ACCEPTED)
}

/// Décode les images du corps d'un message (amendement 0.11.0, `./routes.sdd`) : chaque entrée
/// porte un `mediaType` (`image/png`, `image/jpeg`, `image/webp`) et un `data` en base64
/// standard. Un type hors liste ou une base64 invalide est un `422` à **texte fixe**, jamais le
/// contenu reçu. Une liste vide rend une liste vide — l'envoi vaut alors l'envoi texte d'avant.
fn decode_images(images: Vec<ImageBody>) -> Result<Vec<ImageData>, RestError> {
    use base64::Engine as _;
    images
        .into_iter()
        .map(|image| {
            let media_type = match image.media_type.as_str() {
                "image/png" => ImageMediaType::Png,
                "image/jpeg" => ImageMediaType::Jpeg,
                "image/webp" => ImageMediaType::Webp,
                _ => {
                    return Err(RestError::InvalidInput("invalid image media type".to_owned()));
                }
            };
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(image.data.as_bytes())
                .map_err(|_cause| RestError::InvalidInput("invalid image data".to_owned()))?;
            Ok(ImageData::new(media_type, bytes))
        })
        .collect()
}

/// Traduction des erreurs de l'envoi d'un message avec images (amendement 0.11.0,
/// `./routes.sdd`) : comme [`to_rest`], sauf qu'un refus des contrôles d'image de `lymaille`
/// ([`SendImagesError::Refus`] — image rejetée par `check_images`, texte fixe de `lymaille`,
/// jamais d'octet) sort en `422` **portant son identifiant**. Toute autre erreur
/// ([`SendImagesError::Autre`], assemblage compris) suit [`to_rest`] — `InvalidDefinition` y
/// sort à texte fixe, sans son détail interne (`Scenario` « une panne d'assemblage d'un envoi
/// avec image ne sort pas vers le client » de `../interactive/manager.sdd`).
fn send_error(error: SendImagesError) -> RestError {
    match error {
        SendImagesError::Refus(identifiant) => RestError::InvalidInput(identifiant),
        SendImagesError::Autre(erreur) => to_rest(erreur),
    }
}

/// `POST /conversations/{id}/cancel` : annulation coopérative du tour actif.
pub(super) async fn cancel_conversation(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Path(id): Path<String>,
) -> Result<Json<CancelledBody>, RestError> {
    let session = parse_session(&id)?;
    let cancelled = manager
        .cancel(&principal.subject, &session)
        .await
        .map_err(to_rest)?;
    Ok(Json(CancelledBody { cancelled }))
}

/// `POST /conversations/{id}/resume` : reprise de l'état persisté avec les avis de provenance.
pub(super) async fn resume_conversation(
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Path(id): Path<String>,
) -> Result<Json<ResumeBody>, RestError> {
    let session = parse_session(&id)?;
    let handle = manager
        .resume(&principal.subject, &session)
        .await
        .map_err(to_rest)?;
    Ok(Json(ResumeBody {
        id: handle.id.as_str().to_owned(),
        kind: handle.kind,
        agent_id: handle.agent_id,
        context: handle.context,
        notices: handle.notices,
    }))
}

/// Valeur du paramètre `scripts` de l'historique (issue #144, amendement de `./routes.sdd`) :
/// `true` et `false` seulement, `false` quand le paramètre est absent — toute autre valeur est
/// un `422` à texte fixe.
fn scripts_flag(query: &HistoryQuery) -> Result<bool, RestError> {
    match query.scripts.as_deref() {
        None | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(_autre) => Err(RestError::InvalidInput("invalid scripts filter".to_owned())),
    }
}

/// `GET /conversations/{id}/history` : l'état persisté rendu sous les types du flux SSE
/// (`DEC-30`). Session inconnue ou d'un autre : le même `404` que partout. L'option
/// `?scripts=true` (issue #144) ajoute, après le résumé de chaque appel `rhai_pad` ou
/// `rhai_prod_inspect` (celui-ci marqué `inspection`, tâche 0.13.0), l'événement `Script` relu
/// de l'état ; sans elle, le rendu est strictement celui d'avant l'amendement. La réponse porte
/// en plus `subagents` (`Must` de 0.14.0) : les sessions de sous-agent de la conversation
/// (identifiants `<id>-…` du même sujet), dans l'ordre de création, et `todo` (`Must` de 0.15.0) :
/// la liste des tâches persistée de la session, masquée, vide sans tâche ou si illisible.
pub(super) async fn history(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<String>,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<HistoryBody>, RestError> {
    let include_scripts = scripts_flag(&query)?;
    let session = parse_session(&id)?;
    let state = load_state(&auth.db, &principal.subject, &session).await?;
    let events = if include_scripts {
        render_history_scripts(&state, &Redactor::new(), effective_default())
    } else {
        history_events(&state)
    };
    let subagents = subagent_cards(&auth.db, &principal.subject, &session).await?;
    let todo = history_todo(&state, &Redactor::new());
    Ok(Json(HistoryBody {
        events,
        subagents,
        todo,
    }))
}

/// La todo persistée d'une session (`Must` de 0.15.0, `./routes.sdd`) : relue par
/// [`TodoList::from_values`] — le même lecteur que celui de l'assemblage
/// (`../interactive/assemble.rs`) — donc une forme impossible vaut une **liste vide**, jamais
/// l'échec de la route. Les textes passent par le `Redactor` du chemin d'affichage ; la route de
/// lecture n'a pas la liste des secrets de la session, le redactor est donc sans secret déclaré
/// (même limite que `render_history`). Le redactor est reçu en paramètre pour être testé avec un
/// secret déclaré (précédent `render_history`).
fn history_todo(state: &SessionState, redactor: &Redactor) -> Vec<TodoEntry> {
    let Ok(list) = TodoList::from_values(state.todo()) else {
        return Vec::new();
    };
    let Ok(items) = list.items() else {
        return Vec::new();
    };
    items
        .iter()
        .map(|item| TodoEntry {
            id: item.id(),
            text: redactor.redact(item.text()),
            status: item.status().as_str().to_owned(),
        })
        .collect()
}

/// Cartes de sous-agent d'une conversation (`Must` de 0.14.0, `./routes.sdd`) : sessions du même
/// sujet dont l'identifiant commence par `<id>-` — le préfixe est filtré **côté Rust**, jamais en
/// SQL (`../store/purge.sdd` : les identifiants sont des textes libres, `%` et `_` y seraient
/// des jokers). Ordre de création : le champ `created_at` de l'état (millisecondes, nombre nu —
/// la table des sessions n'a pas cette colonne), départagé par identifiant pour que le rendu soit
/// déterministe à instants égaux. Une ligne d'état illisible est ignorée avec une trace, jamais
/// l'échec de la route (`../store/session_index.rs`) ; la trace ne cite ni la session ni le
/// contenu.
async fn subagent_cards(
    db: &sea_orm::DatabaseConnection,
    subject: &str,
    id: &SessionId,
) -> Result<Vec<SubagentBody>, RestError> {
    // `ExprTrait` en scope local seulement : importé au module, il heurterait les `max`/`min`
    // natifs du fichier (ambiguïté avec les méthodes SQL du trait) — même motif que
    // `aged_session_ids`.
    use sea_orm::sea_query::ExprTrait as _;
    let prefix = format!("{}-", id.as_str());
    let select = sea_orm::sea_query::Query::select()
        .column(Alias::new("session_id"))
        .column(Alias::new("state"))
        .from(Alias::new(SESSIONS_TABLE))
        .and_where(Expr::col(Alias::new("subject")).eq(subject))
        .to_owned();
    let rows = db
        .query_all(&select)
        .await
        .map_err(|error| to_rest(LymailleError::Store(db_text(&error))))?;
    let mut cartes: Vec<(u64, String, SubagentBody)> = Vec::new();
    for row in rows {
        let session_text: String = row
            .try_get("", "session_id")
            .map_err(|error| to_rest(LymailleError::Store(db_text(&error))))?;
        if !session_text.starts_with(prefix.as_str()) {
            continue;
        }
        let state_text: String = row
            .try_get("", "state")
            .map_err(|error| to_rest(LymailleError::Store(db_text(&error))))?;
        let Ok(state) = SessionState::from_json(&state_text) else {
            tracing::warn!("lymaille history: unreadable sub-agent session state, card skipped");
            continue;
        };
        cartes.push((
            state.created_at().as_millis(),
            session_text.clone(),
            SubagentBody {
                session: session_text,
                agent: state.agent().name().to_owned(),
            },
        ));
    }
    cartes.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(cartes.into_iter().map(|(_, _, carte)| carte).collect())
}

/// `DELETE /conversations/{id}` : fermeture — la session d'un autre est le même `404` qu'une
/// session absente (`close` du gestionnaire est silencieuse, la garde de visibilité est ici).
pub(super) async fn close_conversation(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    Path(id): Path<String>,
) -> Result<StatusCode, RestError> {
    let session = parse_session(&id)?;
    load_state(&auth.db, &principal.subject, &session).await?;
    manager.close(&principal.subject, &session).await;
    Ok(StatusCode::NO_CONTENT)
}

/// Corps de `POST /conversations/delete` (`Must` de `./routes.sdd`, 0.14.0) : `ids` OU
/// `older_than_days`, jamais les deux ni aucun ; `deny_unknown_fields` refuse tout champ inconnu.
/// Le handler borne la liste à 500 identifiants et exige `older_than_days ≥ 1`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteBody {
    /// Identifiants de sessions à supprimer (500 au plus).
    ids: Option<Vec<String>>,
    /// Âge minimal en jours (≥ 1) des sessions à supprimer, sur `updated_at`.
    older_than_days: Option<u64>,
}

/// Réponse de `POST /conversations/delete` (`Must` de `./routes.sdd`, 0.14.0).
#[derive(Serialize)]
pub(crate) struct DeleteReportBody {
    /// Nombre de sessions supprimées — sous-sessions comprises (`PurgeReport::sessions` de
    /// `../store/purge.sdd`).
    deleted: u64,
    /// Identifiants des sessions visées dont un tour est actif : non supprimées, rendues ici.
    active: Vec<String>,
}

/// `POST /conversations/delete` (`Must` de `./routes.sdd`, 0.14.0) : suppression par identifiants
/// ou par ancienneté, **par** [`delete_sessions`] du store — une session dont un tour est actif
/// n'est pas supprimée et figure dans `active` ; par ancienneté, sur `updated_at`, seules les
/// sessions de l'appelante. Une session supprimée est d'abord fermée dans le gestionnaire.
/// `DELETE /conversations/{id}` reste une fermeture, sans rien effacer.
pub(super) async fn delete_conversations(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(manager): Extension<SessionManager>,
    body: Result<Json<DeleteBody>, JsonRejection>,
) -> Result<Json<DeleteReportBody>, RestError> {
    let body = json_body(body)?;
    // `ids` OU `older_than_days`, jamais les deux ni aucun (`Must`, 0.14.0) : refus à texte fixe.
    let cible: Vec<String> = match (body.ids, body.older_than_days) {
        (Some(ids), None) => {
            if ids.len() > MAX_DELETE_IDS {
                return Err(RestError::InvalidInput("too many ids".to_owned()));
            }
            ids
        }
        (None, Some(jours)) => aged_session_ids(&auth.db, &principal.subject, jours).await?,
        _ => return Err(RestError::InvalidInput("invalid delete body".to_owned())),
    };
    // Cloisonnement puis garde du tour actif : une session absente ou tenue par un autre est
    // ignorée sans erreur — jamais distinguée d'une session inconnue ; une session au tour actif
    // n'est ni fermée ni supprimée, elle figure dans `active`.
    let mut active: Vec<String> = Vec::new();
    let mut a_supprimer: Vec<String> = Vec::new();
    for id in cible {
        // Un identifiant vide ne peut pas être une session ; il est ignoré sans erreur, comme un
        // identifiant inconnu (`../store/purge.sdd`).
        let Some(session) = SessionId::new(&id) else {
            continue;
        };
        if !session_est_a_soi(&auth.db, &principal.subject, &session).await? {
            continue;
        }
        if manager.turn_active(&session) {
            active.push(id);
            continue;
        }
        // La session supprimée est d'abord fermée dans le gestionnaire (`Must`, 0.14.0).
        manager.close(&principal.subject, &session).await;
        a_supprimer.push(id);
    }
    let rapport = delete_sessions(&auth.db, &principal.subject, &a_supprimer)
        .await
        .map_err(to_rest)?;
    Ok(Json(DeleteReportBody {
        deleted: rapport.sessions,
        active,
    }))
}

/// La session `id` est-elle une session de `subject` ? Garde de visibilité de la suppression
/// (`Must` de `./routes.sdd`, 0.14.0) : absente comme tenue par un autre rend `false` — la route
/// ne distingue jamais « absent » et « d'un autre » (`Must not`).
async fn session_est_a_soi(
    db: &sea_orm::DatabaseConnection,
    subject: &str,
    id: &SessionId,
) -> Result<bool, RestError> {
    match load_state(db, subject, id).await {
        Ok(_) => Ok(true),
        Err(RestError::NotFound) => Ok(false),
        Err(erreur) => Err(erreur),
    }
}

/// Identifiants des sessions de `subject` dont `updated_at` précède `now - jours` (filtre « par
/// ancienneté » de `POST /conversations/delete`, `Must` de `./routes.sdd`, 0.14.0) — même
/// comparaison `updated_at < cutoff` que `purge_sessions` (`../store/purge.sdd`), portable SQLite
/// et PostgreSQL. `jours < 1` ou hors de portée du calendrier : `422` à texte fixe — jamais une
/// suppression généralisée par dépassement.
async fn aged_session_ids(
    db: &sea_orm::DatabaseConnection,
    subject: &str,
    jours: u64,
) -> Result<Vec<String>, RestError> {
    // `ExprTrait` en scope local seulement : importé au module, il heurterait les `max`/`min`
    // natifs du fichier (ambiguïté avec les méthodes SQL du trait).
    use sea_orm::sea_query::ExprTrait as _;
    if jours < 1 {
        return Err(RestError::InvalidInput("invalid older_than_days".to_owned()));
    }
    let jours_i64 = i64::try_from(jours)
        .map_err(|_cause| RestError::InvalidInput("invalid older_than_days".to_owned()))?;
    let duree = chrono::Duration::try_days(jours_i64)
        .ok_or_else(|| RestError::InvalidInput("invalid older_than_days".to_owned()))?;
    let cutoff = chrono::Utc::now()
        .checked_sub_signed(duree)
        .ok_or_else(|| RestError::InvalidInput("invalid older_than_days".to_owned()))?;
    let select = sea_orm::sea_query::Query::select()
        .column(Alias::new("session_id"))
        .from(Alias::new(SESSIONS_TABLE))
        .and_where(Expr::col(Alias::new("subject")).eq(subject))
        .and_where(Expr::col(Alias::new("updated_at")).lt(cutoff))
        .to_owned();
    let rows = db
        .query_all(&select)
        .await
        .map_err(|error| to_rest(LymailleError::Store(db_text(&error))))?;
    rows.iter()
        .map(|row| {
            row.try_get("", "session_id")
                .map_err(|error| to_rest(LymailleError::Store(db_text(&error))))
        })
        .collect()
}

/// `POST /toolsets/{name}/activate` : le propriétaire promeut son brouillon (`../interactive/
/// activation.sdd`) — aucune décision de droit propre ici.
pub(super) async fn activate_toolset_route(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(name): Path<String>,
) -> Result<Json<ActivationBody>, RestError> {
    let caller = Identity::new(auth.db.clone())
        .resolve(&principal.subject)
        .await
        .map_err(to_rest)?;
    let report = activate_toolset(&auth.db, &caller, &name)
        .await
        .map_err(to_rest)?;
    Ok(Json(ActivationBody {
        name: report.name,
        version: report.version,
        previous_version: report.previous_version,
    }))
}

/// `DELETE /toolsets/{name}/draft` : jette le brouillon — `204` s'il existait, `404` sinon.
pub(super) async fn discard_draft_route(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(name): Path<String>,
) -> Result<StatusCode, RestError> {
    let caller = Identity::new(auth.db.clone())
        .resolve(&principal.subject)
        .await
        .map_err(to_rest)?;
    if discard_draft(&auth.db, &caller, DraftKind::Toolset, &name)
        .await
        .map_err(to_rest)?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(RestError::NotFound)
    }
}

/// Lecture de la ligne d'état pour les routes que `SessionManager` ne borne pas lui-même
/// (`history`, `DELETE`) : le store est indexé `(subject, id)`, absente comme tenue par un autre
/// rend le même `NotFound` (`Must not` de la spec).
async fn load_state(
    db: &sea_orm::DatabaseConnection,
    subject: &str,
    id: &SessionId,
) -> Result<SessionState, RestError> {
    LymailleStores::new(db.clone(), subject.to_owned())
        .sessions()
        .load(id)
        .await
        .map_err(|error| to_rest(LymailleError::Store(error.to_string())))?
        .ok_or(RestError::NotFound)
}

/// Rendu de l'état persisté en événements du flux (DSD `DEC-30`, arbitrage historique complet du
/// 2026-11-05 ; amendement du 2026-12-13, issue #122 ; tâches « Raisonnement dans l'historique »
/// et « Fin de tour » du 2026-12-23) : dans l'ordre de l'état, chaque `Message::User` rend
/// `UserMessage { turn, text }` (il ouvre un tour) ; un raisonnement non vide d'un
/// `Message::Assistant` rend `ReasoningDelta { turn, text, duration_ms }` **avant** le texte de
/// son message et ses `ToolCallSummary`, expurgé, borné par tour au plafond **effectif** du
/// processus (`reasoning::effective_default`, tâche « Plafond effectif » du 2026-12-23 ; `None` ou
/// `Some(0)` ne rend aucun `reasoning_delta` ; la durée reprise du raisonnement persisté,
/// `duration_ms`, est omise du JSON quand le raisonnement ne la porte pas — tâche 0.15.0) ; chaque
/// `ToolCall` d'un message d'assistant rend
/// `ToolCallSummary`
/// (`has_result` = un `Message::ToolResult` de même `call_id` suit) — le texte d'un message
/// d'assistant est rendu **avant** les `ToolCallSummary` de ce même message (ordre du streaming
/// en direct). Dans un tour, le **dernier** texte d'assistant non vide ferme le tour : s'il est
/// porté par un message sans appels, il rend `TurnEnded { outcome : valid, response }` ; s'il a
/// des appels, il sort en `TextDelta` à sa place et le `TurnEnded { response : "" }` retenu est
/// **toujours le dernier** événement du tour rendu (le client ne perd plus les appels au
/// rechargement) ; les textes précédents du même tour rendent `TextDelta`, chacun à l'instant de
/// son message. Les teneurs (`text`, `response`) passent par le `Redactor` du chemin d'affichage ;
/// ni arguments d'outil ni contenu de `ToolResult` ne sortent. `System` (prompt), `Boundary` et
/// `Discarded` (réponse écartée, conservée pour audit seulement — son raisonnement compris) ne
/// sont jamais rendus et ne comptent pas comme tour. Les messages que `lymaille` ajoute pour
/// porter les images rendues par les appels d'outils d'un tour (texte fixe
/// `[images rendues par les outils]`, éventuellement suivi d'une note, **et** images portées)
/// sont muets : ils n'ouvrent pas de tour et ne coupent pas la recherche du dernier texte du
/// tour (tâche 0.13.0). Chaque événement porte l'instant de son
/// message (`Message::at()`) ; un message sans instant (état antérieur au format 1.2) garde
/// l'instant de création de la session.
fn history_events(state: &SessionState) -> Vec<SessionEvent> {
    render_history(state, &Redactor::new(), effective_default())
}

/// Rendu effectif de l'état (même contrat que `history_events`) avec le `Redactor` du chemin
/// d'affichage : la couture porte l'expurgation des teneurs (`Must` : « textes passés au
/// `Redactor` ») et le plafond de raisonnement, reçu en paramètre (tâche « Plafond effectif »,
/// 2026-12-23 : `None` ou `Some(0)` → aucun `reasoning_delta` ; `Some(n)` → `n` caractères au
/// plus par tour) — le rendu est testable sans la cellule de processus, le chemin HTTP passant
/// `reasoning::effective_default`. La route la ferme sur un redacteur sans secret déclaré — la
/// route de lecture n'a pas la liste des secrets de la session ; c'est la convention déjà prise
/// côté `SessionManager::list` (`SessionSummary::from_state`).
fn render_history(state: &SessionState, redactor: &Redactor, plafond: Option<u64>) -> Vec<SessionEvent> {
    let created = timestamp_rfc3339(state.created_at());
    let session = state.id().as_str().to_owned();
    let messages = state.history().messages();
    let mut events = Vec::new();
    let mut turn = 0_u64;
    // Tâche « Raisonnement dans l'historique » (2026-12-23) : budget de raisonnement du tour
    // courant, en caractères après expurgation, borné au plafond effectif reçu en paramètre
    // (tâche « Plafond effectif », 2026-12-23) ; remis à zéro à chaque tour (`Message::User`).
    let mut raisonne = 0_usize;
    // Tâche « Fin de tour » (2026-12-23) : le `TurnEnded` du tour courant est retenu jusqu'à la
    // fermeture du tour (prochain `Message::User` ou fin de l'historique) — il est **toujours**
    // le dernier événement du tour rendu, les `ToolCallSummary` des appels du tour ne le
    // précèdent plus.
    let mut fin: Option<SessionEvent> = None;
    for (index, message) in messages.iter().enumerate() {
        let at = message.at().map_or_else(|| created.clone(), timestamp_rfc3339);
        // Tâche 0.13.0 (`Scenario` « le message d'images des outils n'ouvre pas de tour »,
        // `./routes.sdd`) : le message que `lymaille` ajoute pour porter les images rendues par
        // les appels d'outils du tour est **muet** — il n'ouvre pas de tour (ni `user_message`,
        // ni incrément de tour, ni fermeture du tour en cours) et ne rend aucun événement.
        if message_images_outils(message) {
            continue;
        }
        match message {
            Message::User { content, .. } => {
                if let Some(fin) = fin.take() {
                    events.push(fin);
                }
                turn = turn.saturating_add(1);
                raisonne = 0;
                events.push(SessionEvent {
                    session: session.clone(),
                    at: at.clone(),
                    kind: SessionEventKind::UserMessage {
                        turn,
                        text: redactor.redact(content),
                    },
                });
            }
            Message::Assistant {
                content,
                reasoning,
                tool_calls,
                ..
            } => {
                // Tâche « Raisonnement dans l'historique » (2026-12-23) : un raisonnement non
                // vide rend `ReasoningDelta` **avant** le texte de son message et ses
                // `ToolCallSummary` (`reasoning_event`, expurgé, borné par tour au plafond par
                // défaut du processus).
                if let Some(pensee) = reasoning
                    && let Some(event) = reasoning_event(
                        &session,
                        &at,
                        pensee,
                        redactor,
                        turn.max(1),
                        &mut raisonne,
                        plafond,
                    )
                {
                    events.push(event);
                }
                // Issue #122 (amendement du 2026-12-13) + tâche « Fin de tour » (2026-12-23) :
                // dans un tour, seul le **dernier** texte d'assistant non vide ferme le tour
                // (`dernier_texte_du_tour`). Si le message qui le porte n'a pas d'appels, il
                // rend `TurnEnded { response }` retenu jusqu'à la fin du tour ; s'il a des
                // appels, le texte sort en `TextDelta` à sa place et le
                // `TurnEnded { response : "" }` retenu ferme le tour après ses
                // `ToolCallSummary`. Un historique rendu ne porte jamais d'échec d'assemblage
                // (issue #124) : le `code` reste absent. Le texte d'un message est rendu
                // **avant** les `ToolCallSummary` de ce même message — c'est l'ordre du
                // streaming en direct.
                if !content.is_empty() {
                    let fin_de_tour = dernier_texte_du_tour(messages, index);
                    if fin_de_tour && tool_calls.is_empty() {
                        fin = Some(fin_de_tour_event(
                            &session,
                            &at,
                            turn.max(1),
                            redactor.redact(content),
                        ));
                    } else {
                        events.push(SessionEvent {
                            session: session.clone(),
                            at: at.clone(),
                            kind: SessionEventKind::TextDelta {
                                turn: turn.max(1),
                                text: redactor.redact(content),
                            },
                        });
                        if fin_de_tour {
                            fin = Some(fin_de_tour_event(&session, &at, turn.max(1), String::new()));
                        }
                    }
                }
                for call in tool_calls {
                    events.push(SessionEvent {
                        session: session.clone(),
                        at: at.clone(),
                        kind: SessionEventKind::ToolCallSummary {
                            turn: turn.max(1),
                            tool: call.name().to_owned(),
                            call_id: call.id().to_owned(),
                            has_result: messages.iter().skip(index.saturating_add(1)).any(|later| {
                                matches!(later,
                                        Message::ToolResult { call_id, .. }
                                            if call_id == call.id())
                            }),
                        },
                    });
                }
            }
            Message::System { .. }
            | Message::ToolResult { .. }
            | Message::Boundary { .. }
            | Message::Discarded { .. } => {}
            _unknown_amont => {}
        }
    }
    if let Some(fin) = fin {
        events.push(fin);
    }
    events
}

/// L'événement `ReasoningDelta` d'un raisonnement non vide (tâche « Raisonnement dans
/// l'historique », 2026-12-23) : expurgé par le `Redactor` du chemin d'affichage, borné **par
/// tour** au plafond **effectif** reçu en paramètre (tâche « Plafond effectif », 2026-12-23 —
/// le chemin HTTP passe `reasoning::effective_default`, `../reasoning.sdd`) : `None` ou
/// `Some(0)` → aucun événement ; `Some(n)` → au plus `n` caractères par tour, troncature à une
/// frontière de caractère, le reste omis une fois le plafond épuisé (même sémantique que
/// l'émission amont). `raisonne` porte le budget déjà consommé du tour (caractères après
/// expurgation), mis à jour ici ; `None` quand le raisonnement est vide ou le plafond épuisé.
/// Tâche 0.15.0 « durée du raisonnement dans l'historique » (`./routes.sdd`, `lymaille` 0.12.0) :
/// l'événement porte la durée persistée du raisonnement (`Reasoning::duration_ms`) — `None`
/// (état antérieur au format qui la porte, ou raisonnement sans durée mesurée) omis du JSON.
fn reasoning_event(
    session: &str,
    at: &str,
    pensee: &Reasoning,
    redactor: &Redactor,
    turn: u64,
    raisonne: &mut usize,
    plafond: Option<u64>,
) -> Option<SessionEvent> {
    // Tâche « Plafond effectif » (2026-12-23) : `None` (défaut effectif du processus retiré) ne
    // rend **aucun** `reasoning_delta` ; `Some(n)` borne au n-ième caractère. Le plafond est reçu
    // en paramètre (`render_history`), testé sans la cellule de processus ; le chemin HTTP passe
    // `reasoning::effective_default` (`../reasoning.sdd`).
    let cap = plafond?;
    if pensee.text().is_empty() {
        return None;
    }
    let masked = redactor.redact(pensee.text());
    // Le plafond reçu (caractères) tient dans un `usize` sur toute plateforme supportée ; le
    // repli est défensif, jamais atteint (aucun `unwrap` en production).
    let plafond = usize::try_from(cap).unwrap_or(usize::MAX);
    let reste = plafond.saturating_sub(*raisonne);
    let texte: String = masked.chars().take(reste).collect();
    if texte.is_empty() {
        return None;
    }
    *raisonne = raisonne.saturating_add(texte.chars().count());
    Some(SessionEvent {
        session: session.to_owned(),
        at: at.to_owned(),
        kind: SessionEventKind::ReasoningDelta {
            turn,
            text: texte,
            // Tâche 0.15.0 « durée du raisonnement dans l'historique » (`./routes.sdd`) : la
            // durée que `lymaille` 0.12.0 a persistée avec le raisonnement, quand elle la porte.
            duration_ms: pensee.duration_ms(),
        },
    })
}

/// Le message est-il celui que `lymaille` ajoute pour porter les images rendues par les appels
/// d'outils d'un tour (tâche 0.13.0, `./routes.sdd`, `Scenario` « le message d'images des outils
/// n'ouvre pas de tour ») ? Le texte fixe `[images rendues par les outils]`, éventuellement suivi
/// d'une note d'images ignorées, **et** des références d'images portées. Un message
/// d'utilisateur qui commence par ce texte sans porter d'image n'est pas celui de l'amont : il
/// reste un message utilisateur ordinaire.
fn message_images_outils(message: &Message) -> bool {
    matches!(
        message,
        Message::User {
            content, images, ..
        } if content.starts_with(TOOL_IMAGES_MESSAGE) && !images.is_empty()
    )
}

/// Le message d'assistant à l'indice `index` porte-t-il le **dernier** texte non vide de son
/// tour ? La recherche s'arrête au prochain `Message::User` (ouverture du tour suivant) ;
/// `Discarded`/`System`/`ToolResult`/`Boundary` sont sautés (issue #122, amendement du
/// 2026-12-13). Le message d'images des outils ne coupe pas la recherche (tâche 0.13.0) : il
/// n'ouvre pas de tour, il est invisible à la logique de tour.
fn dernier_texte_du_tour(messages: &[Message], index: usize) -> bool {
    !messages
        .iter()
        .skip(index.saturating_add(1))
        .take_while(|later| !matches!(later, Message::User { .. }) || message_images_outils(later))
        .any(|later| matches!(later, Message::Assistant { content, .. } if !content.is_empty()))
}

/// L'événement `TurnEnded` qui ferme un tour (tâche « Fin de tour », 2026-12-23) : outcome
/// `valid`, sans code d'échec d'assemblage — un historique rendu ne porte jamais d'échec
/// d'assemblage (issue #124), `code` reste donc absent. `response` porte le texte du dernier
/// message d'assistant non vide du tour s'il n'a pas d'appels ; il est vide sinon (le texte
/// sort alors en `TextDelta` à sa place).
fn fin_de_tour_event(session: &str, at: &str, turn: u64, response: String) -> SessionEvent {
    SessionEvent {
        session: session.to_owned(),
        at: at.to_owned(),
        kind: SessionEventKind::TurnEnded {
            turn,
            outcome: SessionOutcome::Valid,
            response,
            code: None,
        },
    }
}

/// Rendu de l'état persisté avec l'option `scripts=true` (issue #144, amendement de
/// `./routes.sdd`, tâches #151/#152 et 0.13.0) : le rendu standard — `render_history`,
/// **inchangé** pour le cas sans option — complété d'un événement de détail **après** le
/// `ToolCallSummary` de chaque appel `rhai_pad` ou `rhai_prod_inspect` (le `Script` relu, ce
/// dernier marqué `inspection`) et de chaque appel `skill` (l'événement `Skill` reconstruit).
/// Les arguments des autres outils et le contenu de leurs `ToolResult` ne sortent jamais.
fn render_history_scripts(
    state: &SessionState,
    redactor: &Redactor,
    plafond: Option<u64>,
) -> Vec<SessionEvent> {
    let mut rendered = Vec::new();
    for event in render_history(state, redactor, plafond) {
        let detail = detail_event(state, &event, redactor);
        rendered.push(event);
        if let Some(detail) = detail {
            rendered.push(detail);
        }
    }
    rendered
}

/// Nom de l'outil `skill` de `lymaille` 0.7.5 (tâches #151/#152) : la constante amont est
/// privée, le nom est recopié ici comme `RHAI_PAD_TOOL` l'est pour le pad.
const SKILL_TOOL: &str = "skill";

/// Nom de l'outil d'inspection `rhai_prod_inspect` de `lymaille` (tâche 0.13.0) : la constante
/// amont est privée, le nom est recopié ici comme `RHAI_PAD_TOOL` et `SKILL_TOOL` le sont.
const INSPECT_TOOL: &str = "rhai_prod_inspect";

/// Texte fixe du message utilisateur que `lymaille` ajoute pour porter les images rendues par
/// les appels d'outils d'un tour (tâche 0.13.0, `./routes.sdd`) : la constante amont est
/// privée, le texte est recopié ici. Il peut être suivi d'une note d'images ignorées.
const TOOL_IMAGES_MESSAGE: &str = "[images rendues par les outils]";

/// L'événement de détail relu de l'état persisté pour un `ToolCallSummary` (issue #144,
/// amendement de `./routes.sdd`, tâches #151/#152 et 0.13.0) : le `Script` relu d'un appel
/// `rhai_pad` ou d'un appel `rhai_prod_inspect` (marqué `inspection`), l'événement `Skill`
/// reconstruit d'un appel `skill` — `None` pour tout autre outil : l'option ne livre que ces
/// trois outils (`Must` de `./routes.sdd`).
fn detail_event(state: &SessionState, summary: &SessionEvent, redactor: &Redactor) -> Option<SessionEvent> {
    let SessionEventKind::ToolCallSummary { tool, call_id, .. } = &summary.kind else {
        return None;
    };
    if tool == RHAI_PAD_TOOL {
        Some(script_event(state, summary, call_id, redactor, false))
    } else if tool == INSPECT_TOOL {
        Some(script_event(state, summary, call_id, redactor, true))
    } else if tool == SKILL_TOOL {
        Some(skill_event(state, summary, call_id, redactor))
    } else {
        None
    }
}

/// L'événement `Script` relu de l'état persisté pour un appel `rhai_pad` ou
/// `rhai_prod_inspect` (issue #144, amendement de `./routes.sdd`, tâches #151/#152 et 0.13.0) :
/// `script` = l'argument `script` du `ToolCall` (chaîne ; absent ou non chaîne → `""`),
/// `result` = le `content` du `Message::ToolResult` de même `call_id` (`""` s'il n'existe pas
/// encore), l'un et l'autre passés au `Redactor` du chemin d'affichage via `ScriptRecord::new`
/// (plafond de rendu `DEFAULT_RENDER_CAP_CHARS`) puis le source borné à 16 384 caractères comme
/// le direct (`borne_script`) ; `truncated` et `script_truncated` en découlent. `agent` est le
/// nom de l'agent de la session. `duration_ms` et `error` viennent de l'`outcome` du
/// `ToolResult` (tâches #151/#152) : la durée de l'appel et son texte d'échec **déjà masqué et
/// borné par l'amont**, recopié tel quel ; absent (états antérieurs au format qui porte
/// l'`outcome`), `0` et `None`, comme avant. `inspection` marque un script qui a tourné dans
/// une inspection (tâche 0.13.0, `Scenario` « un appel d'inspection se relit marqué ») : vrai
/// pour `rhai_prod_inspect` seulement, la marque portant sur le même `ScriptInput` que le
/// direct amont. L'événement porte l'instant et la session du résumé qui le précède (la
/// variante `Script` ne porte pas de rang de tour).
fn script_event(
    state: &SessionState,
    summary: &SessionEvent,
    call_id: &str,
    redactor: &Redactor,
    inspection: bool,
) -> SessionEvent {
    let script = tool_call_script(state, call_id);
    let result = tool_result_content(state, call_id);
    let outcome = tool_result_outcome(state, call_id);
    // 8 000 tient dans un `usize` sur toute plateforme supportée ; le repli est défensif,
    // jamais atteint (aucun `unwrap` en production).
    let render_cap = usize::try_from(DEFAULT_RENDER_CAP_CHARS).unwrap_or(usize::MAX);
    let input = ScriptInput::new(state.agent().name(), &script, &result, Duration::ZERO);
    // Tâche 0.13.0 : un appel `rhai_prod_inspect` se relit marqué `inspection: true`, comme
    // l'amont marque son propre `ScriptInput` ; un `rhai_pad` ordinaire reste sans marque.
    let input = if inspection {
        input.with_inspection()
    } else {
        input
    };
    let record = ScriptRecord::new(redactor, render_cap, input);
    let (script, script_truncated) = borne_script(&record.script);
    SessionEvent {
        session: summary.session.clone(),
        at: summary.at.clone(),
        kind: SessionEventKind::Script {
            agent: record.agent.clone(),
            script,
            script_truncated,
            duration_ms: outcome.as_ref().map_or(0, ToolOutcome::duration_ms),
            result: record.result.clone(),
            truncated: record.truncated,
            error: outcome
                .as_ref()
                .and_then(|outcome| outcome.error())
                .map(str::to_owned),
            // La route d'historique reconstruit depuis l'état : la marque vient de l'outil
            // (`rhai_prod_inspect` seulement), pas de l'état persisté.
            inspection: record.inspection,
        },
    }
}

/// L'événement `Skill` reconstruit de l'état persisté pour un appel `skill` (tâches #151/#152,
/// amendement de `./routes.sdd`) : la forme dérivée des arguments de l'appel — `search` avec
/// un `query`, `load` avec un `name`, `list` sinon — ; `result` = le `content` du
/// `Message::ToolResult` de même `call_id` pour une liste ou une recherche, **rien** pour un
/// chargement ; `query`, `name` et `document` recopiés des arguments. Les textes passent au
/// `Redactor` du chemin d'affichage et sont bornés comme un script : `result` par
/// `ScriptRecord::new` (plafond de rendu `DEFAULT_RENDER_CAP_CHARS`), les arguments par
/// `borne_script` (16 384 caractères). En échec (`outcome.error` présent), `result` vaut
/// `None` et `error` porte le texte d'échec **déjà masqué et borné par l'amont**, recopié tel
/// quel — parité avec l'événement `SkillCall` du direct ; sans `outcome` (états antérieurs),
/// `duration_ms` et l'absence d'échec sont présumés, comme pour un script. `agent` est le nom
/// de l'agent de la session ; l'événement porte l'instant et la session du résumé qui le
/// précède (la variante `Skill` ne porte pas de rang de tour).
fn skill_event(
    state: &SessionState,
    summary: &SessionEvent,
    call_id: &str,
    redactor: &Redactor,
) -> SessionEvent {
    let arguments = tool_call_arguments(state, call_id);
    let query = string_argument(&arguments, "query");
    let name = string_argument(&arguments, "name");
    let document = string_argument(&arguments, "document");
    let form = if query.is_some() {
        "search"
    } else if name.is_some() {
        "load"
    } else {
        "list"
    };
    let outcome = tool_result_outcome(state, call_id);
    // 8 000 tient dans un `usize` sur toute plateforme supportée ; le repli est défensif,
    // jamais atteint (aucun `unwrap` en production).
    let render_cap = usize::try_from(DEFAULT_RENDER_CAP_CHARS).unwrap_or(usize::MAX);
    // Le `content` du résultat, masqué et borné comme le `result` d'un script : un
    // `ScriptRecord` vide de source ne sert que de véhicule à cette transformation.
    let recorded = ScriptRecord::new(
        redactor,
        render_cap,
        ScriptInput::new(
            state.agent().name(),
            "",
            &tool_result_content(state, call_id),
            Duration::ZERO,
        ),
    );
    // En échec, le texte porté est l'erreur de l'`outcome` (déjà masquée et bornée par
    // l'amont), jamais le contenu rendu ; un chargement ne rend aucun texte.
    let error = outcome
        .as_ref()
        .and_then(|outcome| outcome.error())
        .map(str::to_owned);
    let result = if error.is_some() || form == "load" {
        None
    } else {
        Some(recorded.result.clone())
    };
    SessionEvent {
        session: summary.session.clone(),
        at: summary.at.clone(),
        kind: SessionEventKind::Skill {
            agent: state.agent().name().to_owned(),
            form: form.to_owned(),
            query: query.map(|query| bound_argument(redactor, &query)),
            name: name.map(|name| bound_argument(redactor, &name)),
            document: document.map(|document| bound_argument(redactor, &document)),
            result,
            error,
        },
    }
}

/// Les arguments d'un appel de l'état (tâches #151/#152) : l'objet `arguments` du `ToolCall`
/// de même `call_id`, objet vide s'il n'existe pas.
fn tool_call_arguments(state: &SessionState, call_id: &str) -> serde_json::Value {
    state
        .history()
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::Assistant { tool_calls, .. } => tool_calls.iter().find(|call| call.id() == call_id),
            _ => None,
        })
        .map_or_else(serde_json::Value::default, |call| call.arguments().clone())
}

/// La chaîne d'un argument d'appel (tâches #151/#152) : présente et chaîne seulement, `None`
/// sinon (argument absent ou non chaîne).
fn string_argument(arguments: &serde_json::Value, key: &str) -> Option<String> {
    arguments
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// Un argument de skill masqué puis borné à 16 384 caractères comme le source d'un script
/// (tâches #151/#152, `borne_script` de `../interactive/event.rs`).
fn bound_argument(redactor: &Redactor, argument: &str) -> String {
    let (bounded, _truncated) = borne_script(&redactor.redact(argument));
    bounded
}

/// L'`outcome` du `Message::ToolResult` de même `call_id` (tâches #151/#152) : la durée et le
/// texte d'échec masqué que la boucle de tour a enregistrés ; `None` s'il n'existe pas encore
/// (états antérieurs au format qui porte l'`outcome`, appels annulés).
fn tool_result_outcome(state: &SessionState, call_id: &str) -> Option<ToolOutcome> {
    state
        .history()
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::ToolResult {
                call_id: result_id,
                outcome,
                ..
            } if result_id == call_id => outcome.clone(),
            _ => None,
        })
}

/// L'argument `script` d'un appel de l'état (issue #144) : chaîne ; absent ou non chaîne →
/// `""` (`Must` de `./routes.sdd`).
fn tool_call_script(state: &SessionState, call_id: &str) -> String {
    state
        .history()
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::Assistant { tool_calls, .. } => tool_calls.iter().find(|call| call.id() == call_id),
            _ => None,
        })
        .and_then(|call| call.arguments().get("script"))
        .and_then(|script| script.as_str())
        .unwrap_or_default()
        .to_owned()
}

/// Le `content` du `Message::ToolResult` de même `call_id` (issue #144) : `""` s'il n'existe
/// pas encore (`Must` de `./routes.sdd`).
fn tool_result_content(state: &SessionState, call_id: &str) -> String {
    state
        .history()
        .messages()
        .iter()
        .find_map(|message| match message {
            Message::ToolResult {
                call_id: result_id,
                content,
                ..
            } if result_id == call_id => Some(content.as_str()),
            _ => None,
        })
        .unwrap_or_default()
        .to_owned()
}

/// Instant amont en RFC 3339 UTC (même conversion que `../interactive/event.rs`, fonction privée
/// là-bas) : un instant hors de portée est ramené à l'heure courante, jamais un événement perdu.
fn timestamp_rfc3339(at: Timestamp) -> String {
    let millis = i64::try_from(at.as_millis()).unwrap_or(i64::MAX);
    let moment = chrono::DateTime::from_timestamp_millis(millis).unwrap_or_else(chrono::Utc::now);
    moment.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod fix;
