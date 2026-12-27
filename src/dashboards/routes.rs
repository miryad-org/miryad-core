//! Routes HTTP optionnelles du module `dashboards` (`./routes.sdd`, issue #156).
//!
//! Le routeur est optionnel : sans montage, rien ne change (DSD `miryad-core/dashboards#DEC-7`).
//! La traduction requête → `screen` et le contexte d'un widget passent par les crochets de
//! l'hôte ([`DashboardRouteHost`]) ; l'identité ne vient QUE de `AuthPrincipal` et de
//! `resolve_user` (`Must`). Ce fichier porte la résolution
//! (`GET /api/v1/dashboards/resolve`) et, sous `lymaille`, l'exécution d'un widget scripté
//! (`POST /api/v1/dashboards/widgets/run`).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::{Extension, FromRef, Query, State};
use axum::routing::get;

use crate::auth::{AuthPrincipal, MiryadAuthState};
use crate::dashboards::error::DashboardsError;
use crate::dashboards::error::DashboardsFailure;
use crate::dashboards::model::Resolved;
use crate::dashboards::resolve;
use crate::rest::error::RestError;
use crate::users::resolve_user;

#[cfg(feature = "lymaille")]
use crate::dashboards::entity::{Column, Entity};
#[cfg(feature = "lymaille")]
use crate::dashboards::model::WidgetOutput;
#[cfg(feature = "lymaille")]
use crate::dashboards::scripted::{WidgetService, WidgetViewer};
#[cfg(feature = "lymaille")]
use axum::routing::post;
#[cfg(feature = "lymaille")]
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
#[cfg(feature = "lymaille")]
use serde::Deserialize;
#[cfg(feature = "lymaille")]
use serde::Serialize;
#[cfg(feature = "lymaille")]
use ts_rs::TS;

/// Refus d'un crochet de l'hôte : le refus ne dit pas pourquoi (`Exposes` de ./routes.sdd).
/// La route le rend en `400` portant `MRD-DASHBOARDS-030`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteRefusal;

/// Crochets de l'hôte pour les routes de tableaux de bord (`Exposes` de ./routes.sdd, DSD
/// `dashboards#DEC-7`) : traduction des paramètres de la requête en `screen` et contexte de
/// script d'un widget. L'exécution d'un widget ne consulte que `widget_context`, jamais `screen` :
/// un hôte qui restreint des écrans applique la même règle dans les deux. Le contrôle d'accès aux objets nommés appartient à l'hôte : la route
/// ne lit jamais un `screen`, un contexte ni une identité dans la requête (`Must not`).
#[async_trait::async_trait]
pub trait DashboardRouteHost: Send + Sync + 'static {
    /// Traduit les paramètres de la requête en `screen` de cet appel. Défaut : `home` si
    /// `params` est vide ou ne porte que `scope=home`, sinon [`RouteRefusal`]. L'hôte vérifie
    /// ici que les objets nommés sont à l'appelant.
    async fn screen(
        &self,
        _principal: &AuthPrincipal,
        _user_id: i32,
        params: &BTreeMap<String, String>,
    ) -> Result<String, RouteRefusal> {
        let vide_ou_seulement_home = params.is_empty()
            || (params.len() == 1
                && params
                    .get_key_value("scope")
                    .is_some_and(|(_, valeur)| valeur == "home"));
        if vide_ou_seulement_home {
            Ok("home".to_string())
        } else {
            Err(RouteRefusal)
        }
    }

    /// Le contexte de script de cet écran pour cette requête. Défaut `Ok(None)` : le
    /// `ScreenContext` du service s'applique.
    async fn widget_context(
        &self,
        _principal: &AuthPrincipal,
        _user_id: i32,
        _screen: &str,
        _params: &BTreeMap<String, String>,
    ) -> Result<Option<String>, RouteRefusal> {
        Ok(None)
    }
}

/// Traduction explicite des `DashboardsFailure` du module en `RestError` (`Raises` de
/// ./routes.sdd) : un `DbErr` nu → `Database` (`500`), le `screen` refusé → `InvalidQuery`
/// (`400` portant le code `MRD-DASHBOARDS-030`), un défaut absent ou invalide et tout autre
/// code → `Internal` (`500`, détail en trace par /src/rest/error.rs). Jamais une valeur venue
/// de la requête sur le fil : les messages sont ceux, fixes et bornés, de ./error.rs.
fn to_rest_error(err: DashboardsFailure) -> RestError {
    match err {
        DashboardsFailure::Db(db_err) => RestError::Database(db_err),
        DashboardsFailure::Invalid(err) => match err {
            refused @ DashboardsError::ScreenRefused => RestError::InvalidQuery(refused.to_string()),
            other => RestError::Internal(other.to_string()),
        },
    }
}

/// Même rendu pour un [`RouteRefusal`] d'un crochet : `400` portant `MRD-DASHBOARDS-030`.
fn refus_ecran() -> RestError {
    RestError::InvalidQuery(DashboardsError::ScreenRefused.to_string())
}

/// Monte `GET /api/v1/dashboards/resolve` sous `/api/v1/dashboards` — `Exposes` de
/// ./routes.sdd. Chaque route exige un principal (contrat dual-auth de `/src/auth/dual.rs`) et
/// agit sur l'utilisateur de `resolve_user`. Le `host` est une `Extension` propre au routeur,
/// jamais un état global (précédent de `feeds_router`). Aucun fragment `OpenAPI` ni IR.
pub fn dashboard_routes<S>(host: Arc<dyn DashboardRouteHost>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new().nest(
        "/api/v1/dashboards",
        Router::new()
            .route("/resolve", get(resolve_handler))
            .layer(Extension(host)),
    )
}

async fn resolve_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(host): Extension<Arc<dyn DashboardRouteHost>>,
    Query(params): Query<BTreeMap<String, String>>,
) -> Result<Json<Resolved>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let screen = host
        .screen(&principal, user.id, &params)
        .await
        .map_err(|_| refus_ecran())?;
    let resolu = resolve(&auth.db, user.id, &screen).await.map_err(to_rest_error)?;
    Ok(Json(resolu))
}

/// La requête d'exécution d'un widget scripté (`Exposes` de ./routes.sdd) : le tableau et le
/// widget visés, la demande de rafraîchissement du cache, puis les paramètres de la requête.
/// Aucun script, aucun contexte, aucun écran ni aucune identité n'entre par la requête
/// (`Must not`) : un champ inattendu atterrit dans `params`, jamais sur le fil de l'exécution.
/// L'export TypeScript (./export.sdd, issue #156) écrit la forme à plat
/// `{ dashboard: number, widget: string, refresh?: boolean, [param: string]: string | number | boolean | undefined }` : l'intersection
/// produite par `flatten` refuse tout littéral sous `tsc --strict`.
#[cfg(feature = "lymaille")]
#[derive(Clone, Debug, Deserialize, TS)]
#[ts(
    type = "{ dashboard: number, widget: string, refresh?: boolean, [param: string]: string | number | boolean | undefined }"
)]
pub struct RunRequest {
    /// Identifiant du tableau de bord visé — la ligne est relue bornée à l'appelant.
    pub dashboard: i32,
    /// Identifiant du widget scripté dans ce tableau.
    pub widget: String,
    /// Demande de recalcul forcé, ignorant une entrée de cache encore jeune.
    #[serde(default)]
    pub refresh: bool,
    /// Les paramètres de la requête, transmis au crochet [`DashboardRouteHost::widget_context`].
    #[serde(flatten)]
    pub params: BTreeMap<String, String>,
}

/// L'erreur portée par une réponse `failed` (`Exposes` de ./routes.sdd) : le code et le message
/// **fixes** de la crate. Jamais la source du script, un jeton ni une URL (`Must`).
#[cfg(feature = "lymaille")]
#[derive(Clone, Debug, Serialize, TS)]
pub struct RunError {
    /// Code stable de la crate (`MRD-DASHBOARDS-NNN`).
    pub code: String,
    /// Message fixe de la crate, borné à 200 octets.
    pub message: String,
}

/// La réponse de la route d'exécution (`Exposes` de ./routes.sdd) : `ready` avec la sortie
/// validée, son horodatage, la durée du calcul et l'indication de cache ; `failed` avec l'erreur
/// de la crate. Un échec du script ou de sa sortie est un `200` `failed`, pas une erreur HTTP :
/// un widget en échec ne casse pas le tableau (`FR-11`).
#[cfg(feature = "lymaille")]
#[derive(Clone, Debug, Serialize, TS)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RunResponse {
    /// Le widget a produit sa sortie — calculée ou servie par le cache.
    Ready {
        /// La sortie du script, déjà validée.
        output: WidgetOutput,
        /// Horodatage RFC 3339 UTC de la fin du calcul (celui de l'entrée servie).
        computed_at: String,
        /// Durée du calcul en millisecondes.
        duration_ms: u64,
        /// Vrai seulement quand l'entrée vient du cache.
        cached: bool,
    },
    /// Le script ou sa sortie a échoué : le code et le message de la crate.
    Failed {
        /// L'erreur de la crate, code et message fixes.
        error: RunError,
    },
}

/// Monte `POST /api/v1/dashboards/widgets/run` sous `/api/v1/dashboards` — `Exposes` de
/// ./routes.sdd, sous la feature `lymaille`. Même contrat que [`dashboard_routes`] : chaque
/// route exige un principal (contrat dual-auth de `/src/auth/dual.rs`) et agit sur l'utilisateur
/// de `resolve_user` ; `host` et `service` sont des `Extension` propres au routeur, jamais un
/// état global (précédent de `feeds_router`). Aucun fragment `OpenAPI` ni IR.
#[cfg(feature = "lymaille")]
pub fn dashboard_widget_routes<S>(host: Arc<dyn DashboardRouteHost>, service: WidgetService) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new().nest(
        "/api/v1/dashboards",
        Router::new()
            .route("/widgets/run", post(run_handler))
            .layer(Extension(host))
            .layer(Extension(service)),
    )
}

/// Les codes qui sont un échec du script ou de sa sortie (`Must` de ./routes.sdd) : `007`,
/// `017` à `022`, `024`. Rendus en `200` `failed` portant le code et le message de la crate,
/// pour qu'un widget en échec ne casse pas le tableau (`FR-11`).
#[cfg(feature = "lymaille")]
fn est_echec_du_script(err: &DashboardsError) -> bool {
    matches!(
        err,
        DashboardsError::ConfigInvalid { .. }
            | DashboardsError::ScriptFailed { .. }
            | DashboardsError::ScriptTimeout
            | DashboardsError::ScriptOperationLimit
            | DashboardsError::ScriptResultTooLarge
            | DashboardsError::OutputInvalid
            | DashboardsError::Forbidden
            | DashboardsError::Internal
    )
}

/// Traduction des échecs de la voie d'exécution (`Raises` de ./routes.sdd) : le tableau absent
/// ou d'autrui et le widget absent ou non scripté → `NotFound` (`404`) ; l'écran sans contexte
/// → `InvalidInput` (`422` portant `MRD-DASHBOARDS-025`) ; toute autre panne → `Internal`
/// (`500`, détail en trace par /src/rest/error.rs). Jamais une valeur venue de la requête sur le
/// fil : les messages sont ceux, fixes et bornés, de ./error.rs.
#[cfg(feature = "lymaille")]
fn echec_execution(err: DashboardsError) -> RestError {
    match err {
        DashboardsError::WidgetNotFound => RestError::NotFound,
        absent @ DashboardsError::NoContext => RestError::InvalidInput(absent.to_string()),
        other => RestError::Internal(other.to_string()),
    }
}

#[cfg(feature = "lymaille")]
async fn run_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(host): Extension<Arc<dyn DashboardRouteHost>>,
    Extension(service): Extension<WidgetService>,
    Json(req): Json<RunRequest>,
) -> Result<Json<RunResponse>, RestError> {
    // L'identité ne vient QUE de `AuthPrincipal` et de `resolve_user` (`Must`) : ni `owner_id`
    // ni `subject` ne sont lus dans la requête.
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    // (1) La ligne du tableau, bornée à l'appelant : absente ou d'un autre, c'est le même
    // `404`, sans distinction. Le `screen` de la ligne est celui posé au crochet.
    let ligne = Entity::find()
        .filter(Column::Id.eq(req.dashboard))
        .filter(Column::OwnerId.eq(user.id))
        .one(&auth.db)
        .await
        .map_err(RestError::Database)?;
    let Some(ligne) = ligne else {
        return Err(RestError::NotFound);
    };
    // (2) Le contexte de script de cet écran pour cette requête : à l'hôte, jamais dans la
    // requête (`Must not`). Un refus du crochet est `422` portant `MRD-DASHBOARDS-031`.
    let contexte = host
        .widget_context(&principal, user.id, &ligne.screen, &req.params)
        .await
        .map_err(|_| RestError::InvalidInput(DashboardsError::ContextRefused.to_string()))?;
    // (3) L'exécution : avec le contexte donné par l'hôte, sinon le chemin ordinaire du service
    // (résolution par `ScreenContext`). Le script est toujours relu dans la définition stockée —
    // aucun script ne vient de la requête.
    let viewer = WidgetViewer {
        owner_id: user.id,
        subject: principal.subject.clone(),
    };
    let rendu = match contexte {
        Some(contexte) => {
            service
                .execute_in(
                    &auth.db,
                    &viewer,
                    req.dashboard,
                    &req.widget,
                    req.refresh,
                    contexte,
                )
                .await
        }
        None => {
            service
                .execute(&auth.db, &viewer, req.dashboard, &req.widget, req.refresh)
                .await
        }
    };
    match rendu {
        Ok(run) => Ok(Json(RunResponse::Ready {
            output: run.output,
            computed_at: run.computed_at,
            duration_ms: run.duration_ms,
            cached: run.cached,
        })),
        // Un `DbErr` traverse nu : `500` générique, détail en trace.
        Err(DashboardsFailure::Db(db_err)) => Err(RestError::Database(db_err)),
        Err(DashboardsFailure::Invalid(err)) => {
            // Un échec du script ou de sa sortie ne casse pas le tableau (`FR-11`) : `200`
            // `failed` portant le code et le message de la crate.
            if est_echec_du_script(&err) {
                Ok(Json(RunResponse::Failed {
                    error: RunError {
                        code: err.code().to_string(),
                        message: err.message(),
                    },
                }))
            } else {
                Err(echec_execution(err))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Les quatre `Scenario` de ./routes.sdd : deux de résolution, deux d'exécution sous
    //! `lymaille`. Les routes lisent la cellule de ./config.sdd (la validation de la définition
    //! et la validation de sortie passent par `current`), posable une seule fois par processus :
    //! chaque scénario se rejoue donc dans un **processus fils dédié** (précédent de
    //! `src/events/dispatch.rs`), filtré sur lui-même. La cellule n'est jamais posée dans ce
    //! processus de test de la librairie — contrat des tests de ./config.sdd.

    use std::collections::BTreeMap;
    use std::process::Command;
    use std::process::Output;
    use std::sync::Arc;

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::DatabaseConnection;
    use tower::ServiceExt as _;

    use super::DashboardRouteHost;
    use super::RouteRefusal;
    use super::dashboard_routes;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{AuthPrincipal, MiryadAuthState, issue_token};
    use crate::dashboards::config::DashboardDefaults;
    use crate::dashboards::model::DashboardDef;
    use crate::dashboards::model::Layout;
    use crate::dashboards::{DashboardsConfig, WidgetRegistry, configure};
    use crate::test_pg::test_db;
    use crate::users::resolve_user;

    /// Variable d'environnement qui armé le corps d'un scénario dans le processus fils.
    const MODE_VAR: &str = "MRD_TEST_DASHBOARDS_ROUTES_MODE";

    /// Relance le binaire de test, filtré sur le scénario nommé, avec la variable d'armement.
    fn relance(nom_test: &str) -> Output {
        let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
        Command::new(exe)
            .arg(nom_test)
            .env(MODE_VAR, "fils")
            .output()
            .expect("relance du binaire de test impossible")
    }

    /// Le fils doit rendre exactement un test passé.
    fn fils_vert(sortie: &Output, quoi: &str) {
        let stdout = String::from_utf8_lossy(&sortie.stdout);
        let stderr = String::from_utf8_lossy(&sortie.stderr);
        assert!(
            sortie.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{quoi} : fils en échec, statut {:?}, stdout :\n{stdout}\nstderr :\n{stderr}",
            sortie.status.code(),
        );
    }

    /// Source de défauts des tests : tout écran a un tableau par défaut (widgets vides — la
    /// validation ne consulte alors ni registre ni bornes).
    struct DefautsTest;

    impl DashboardDefaults for DefautsTest {
        fn default_for(&self, screen: &str) -> Option<DashboardDef> {
            Some(DashboardDef {
                title: format!("tableau {screen}"),
                layout: Layout::default(),
                widgets: Vec::new(),
            })
        }
    }

    /// Pose la cellule du processus fils : défauts pour tout écran, registre vide.
    fn pose_cellule() {
        configure(DashboardsConfig::new(
            WidgetRegistry::default(),
            Arc::new(DefautsTest),
        ))
        .expect("première pose du processus fils : ne peut pas échouer");
    }

    /// Hôte du premier scénario : n'implémente aucune méthode — les deux défauts s'appliquent.
    struct HoteDefauts;

    impl DashboardRouteHost for HoteDefauts {}

    /// Hôte du second scénario : traduit `scope=project&project=web` en `project/7`, mais
    /// pour son seul propriétaire ; toute autre requête est refusée.
    struct HoteCrochets {
        owner_id: i32,
    }

    #[async_trait::async_trait]
    impl DashboardRouteHost for HoteCrochets {
        async fn screen(
            &self,
            _principal: &AuthPrincipal,
            user_id: i32,
            params: &BTreeMap<String, String>,
        ) -> Result<String, RouteRefusal> {
            let projet_web = params.get("scope").map(String::as_str) == Some("project")
                && params.get("project").map(String::as_str) == Some("web");
            if projet_web && user_id == self.owner_id {
                Ok("project/7".to_string())
            } else {
                Err(RouteRefusal)
            }
        }
    }

    /// État d'authentification minimal (patron de /src/notifications/rest.rs) : client OIDC
    /// simulé, clé de cookie fixe, poivre de token connu.
    fn test_state(db: DatabaseConnection) -> MiryadAuthState {
        MiryadAuthState {
            oidc_client: Arc::new(MockOidcClient::default()),
            cookie_key: ::cookie::Key::from(&[0u8; 64]),
            post_login_redirect: "/".to_string(),
            post_logout_redirect: "/".to_string(),
            db,
            secure_cookies: false,
            token_pepper: "test-pepper".to_string(),
        }
    }

    fn app(host: Arc<dyn DashboardRouteHost>, state: MiryadAuthState) -> Router {
        dashboard_routes::<MiryadAuthState>(host).with_state(state)
    }

    /// `GET` avec un token Bearer : statut et corps brut.
    async fn get(app: &Router, uri: &str, token: &str) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(uri)
                    .header("Authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .expect("valid request"),
            )
            .await
            .expect("router does not fail");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    /// Token Bearer d'un sujet, poivre connu par `test_state`.
    async fn token_de(db: &DatabaseConnection, sujet: &str) -> String {
        issue_token(db, sujet, "bootstrap", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token
    }

    /// Corps du `Scenario` « une application sans écran de domaine » : hôte sans méthode,
    /// défauts pour `home` — sans paramètres puis `?scope=home`, `200` sur le défaut ;
    /// `?scope=project&project=x`, `400` portant `MRD-DASHBOARDS-030`.
    async fn corps_sans_ecran_de_domaine() {
        pose_cellule();
        let db = test_db().await;
        resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        let token = token_de(&db, "ana").await;
        let app = app(Arc::new(HoteDefauts), test_state(db));

        // Sans paramètres : le défaut rend `home`, résolution du défaut de l'hôte.
        let (status, corps) = get(&app, "/api/v1/dashboards/resolve", &token).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "sans paramètres : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(
            value["origin"], "default",
            "le défaut de l'hôte est rendu : {corps}"
        );
        assert_eq!(value["dashboard"]["screen"], "home", "écran home : {corps}");

        // `?scope=home` : le défaut du crochet l'accepte, même résultat.
        let (status, corps) = get(&app, "/api/v1/dashboards/resolve?scope=home", &token).await;
        assert_eq!(status, StatusCode::OK, "?scope=home : 200 attendu, rendu {corps}");
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(value["dashboard"]["screen"], "home", "écran home : {corps}");

        // `?scope=project&project=x` : le défaut refuse, `400` portant le code de la crate.
        let (status, corps) = get(&app, "/api/v1/dashboards/resolve?scope=project&project=x", &token).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "?scope=project&project=x : 400 attendu, rendu {corps}"
        );
        assert!(
            corps.contains("MRD-DASHBOARDS-030"),
            "le 400 porte le code MRD-DASHBOARDS-030 : {corps}"
        );
    }

    /// `Scenario` « une application sans écran de domaine » (`./routes.sdd`) — le scénario
    /// lui-même ne fait que relancer le fils dédié (la cellule est unique par processus).
    #[tokio::test]
    async fn scenario_une_application_sans_ecran_de_domaine() {
        if std::env::var_os(MODE_VAR).is_some() {
            corps_sans_ecran_de_domaine().await;
            return;
        }
        let sortie = relance("scenario_une_application_sans_ecran_de_domaine");
        fils_vert(&sortie, "Scenario « une application sans écran de domaine »");
    }

    /// Corps du `Scenario` « les crochets de l'hôte » : l'hôte traduit
    /// `scope=project&project=web` en `project/7` pour son seul propriétaire — le
    /// propriétaire obtient `200` sur `project/7`, un autre utilisateur un `400`.
    async fn corps_crochets_de_l_hote() {
        pose_cellule();
        let db = test_db().await;
        let proprietaire = resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        resolve_user(&db, "bob", None).await.expect("resolve succeeds");
        let token_proprietaire = token_de(&db, "ana").await;
        let token_autre = token_de(&db, "bob").await;
        let app = app(
            Arc::new(HoteCrochets {
                owner_id: proprietaire.id,
            }),
            test_state(db),
        );
        let uri = "/api/v1/dashboards/resolve?scope=project&project=web";

        // Le propriétaire : 200 sur `project/7`, rendu tel quel.
        let (status, corps) = get(&app, uri, &token_proprietaire).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "le propriétaire résout project/7 : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(
            value["dashboard"]["screen"], "project/7",
            "l'écran traduit par le crochet est résolu : {corps}"
        );

        // Un autre utilisateur : le crochet refuse, `400` portant le code de la crate.
        let (status, corps) = get(&app, uri, &token_autre).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "un autre utilisateur : 400 attendu, rendu {corps}"
        );
        assert!(
            corps.contains("MRD-DASHBOARDS-030"),
            "le 400 porte le code MRD-DASHBOARDS-030 : {corps}"
        );
    }

    /// `Scenario` « les crochets de l'hôte » (`./routes.sdd`) — même protocole : fils dédié.
    #[tokio::test]
    async fn scenario_les_crochets_de_l_hote() {
        if std::env::var_os(MODE_VAR).is_some() {
            corps_crochets_de_l_hote().await;
            return;
        }
        let sortie = relance("scenario_les_crochets_de_l_hote");
        fils_vert(&sortie, "Scenario « les crochets de l'hôte »");
    }

    // ── Scénarios d'exécution (`POST /api/v1/dashboards/widgets/run`, sous `lymaille`) ─────

    #[cfg(feature = "lymaille")]
    use std::sync::Mutex;

    #[cfg(feature = "lymaille")]
    use chrono::DateTime;

    #[cfg(feature = "lymaille")]
    use sea_orm::{ActiveModelTrait as _, ActiveValue};

    #[cfg(feature = "lymaille")]
    use super::DashboardsError;
    #[cfg(feature = "lymaille")]
    use super::dashboard_widget_routes;
    #[cfg(feature = "lymaille")]
    use crate::dashboards::entity::ActiveModel;
    #[cfg(feature = "lymaille")]
    use crate::dashboards::model::{DashboardBody, Widget};
    #[cfg(feature = "lymaille")]
    use crate::dashboards::registry::TimeseriesLimits;
    #[cfg(feature = "lymaille")]
    use crate::dashboards::scripted::{
        Clock, MemoryWidgetCache, ScreenContext, ScriptExecutor, WidgetService, WidgetServiceOptions,
    };

    /// Hôte du scénario d'exécution : `widget_context` lit le paramètre `sandbox` de la
    /// requête — `Some(valeur)` quand il est présent, `None` sinon (le `ScreenContext` du
    /// service s'applique alors).
    #[cfg(feature = "lymaille")]
    struct HoteSandbox;

    #[cfg(feature = "lymaille")]
    #[async_trait::async_trait]
    impl DashboardRouteHost for HoteSandbox {
        async fn widget_context(
            &self,
            _principal: &AuthPrincipal,
            _user_id: i32,
            _screen: &str,
            params: &BTreeMap<String, String>,
        ) -> Result<Option<String>, RouteRefusal> {
            Ok(params.get("sandbox").cloned())
        }
    }

    /// Hôte du scénario des refus : `widget_context` refuse toujours.
    #[cfg(feature = "lymaille")]
    struct HoteRefus;

    #[cfg(feature = "lymaille")]
    #[async_trait::async_trait]
    impl DashboardRouteHost for HoteRefus {
        async fn widget_context(
            &self,
            _principal: &AuthPrincipal,
            _user_id: i32,
            _screen: &str,
            _params: &BTreeMap<String, String>,
        ) -> Result<Option<String>, RouteRefusal> {
            Err(RouteRefusal)
        }
    }

    /// L'exécuteur factice des scénarios d'exécution : enregistre `(contexte, sujet, script)` à
    /// chaque appel et rend l'issue choisie.
    #[cfg(feature = "lymaille")]
    struct ExecRoutage {
        outcome: Result<serde_json::Value, DashboardsError>,
        calls: Arc<Mutex<Vec<(String, String, String)>>>,
    }

    #[cfg(feature = "lymaille")]
    impl ExecRoutage {
        fn new(
            outcome: Result<serde_json::Value, DashboardsError>,
            calls: Arc<Mutex<Vec<(String, String, String)>>>,
        ) -> Self {
            Self { outcome, calls }
        }
    }

    #[cfg(feature = "lymaille")]
    #[async_trait::async_trait]
    impl ScriptExecutor for ExecRoutage {
        async fn execute(
            &self,
            context: &str,
            subject: &str,
            source: &str,
            _cancel: &vynil_core::cancel::CancelToken,
        ) -> Result<serde_json::Value, DashboardsError> {
            self.calls.lock().expect("verrou de test non poisonné").push((
                context.to_string(),
                subject.to_string(),
                source.to_string(),
            ));
            self.outcome.clone()
        }
    }

    /// La résolution d'écran factice des scénarios : un contexte pour tout écran (la voie
    /// ordinaire du service, sans contexte donné par l'hôte).
    #[cfg(feature = "lymaille")]
    struct ContexteFixe(Option<String>);

    #[cfg(feature = "lymaille")]
    impl ScreenContext for ContexteFixe {
        fn context_for(&self, _screen: &str) -> Option<String> {
            self.0.clone()
        }
    }

    /// L'horloge fixe des scénarios d'exécution : un instant figé, aucune lecture du système.
    #[cfg(feature = "lymaille")]
    fn horloge_fixee() -> Clock {
        let fixed = DateTime::from_timestamp(1_700_000_000, 0).expect("instant figé de test");
        Arc::new(move || fixed)
    }

    /// Le service des scénarios d'exécution : exécuteur donné, cache mémoire réel (le second
    /// appel d'un scénario `cached` doit vraiment venir du cache), résolution d'écran factice,
    /// politique par défaut, horloge fixe.
    #[cfg(feature = "lymaille")]
    fn service_avec(executor: Arc<dyn ScriptExecutor>) -> WidgetService {
        WidgetService::new(
            executor,
            Arc::new(MemoryWidgetCache::new(horloge_fixee())),
            Arc::new(ContexteFixe(Some("G_test".to_string()))),
            WidgetServiceOptions::default(),
            horloge_fixee(),
        )
    }

    /// Pose la cellule du processus fils d'exécution : registre avec les types génériques (`bar`
    /// scriptable — la sortie validée du script, `scripted` — le type du widget), défauts pour
    /// tout écran.
    #[cfg(feature = "lymaille")]
    fn pose_cellule_execution() {
        configure(DashboardsConfig::new(
            WidgetRegistry::with_generic_types(TimeseriesLimits::default()),
            Arc::new(DefautsTest),
        ))
        .expect("première pose du processus fils : ne peut pas échouer");
    }

    /// Insère la ligne du tableau des scénarios d'exécution : `screen` donné, un seul widget
    /// scripté `w1` dont le script est celui de la base. Insertion directe (`ActiveModel::insert`,
    /// les hooks d'écriture ne sont pas montés ici). Rend l'identifiant de la ligne.
    #[cfg(feature = "lymaille")]
    async fn inserer_tableau_scripte(db: &DatabaseConnection, owner_id: i32, screen: &str) -> i32 {
        let widget = Widget {
            id: "w1".to_string(),
            widget_type: "scripted".to_string(),
            config: serde_json::json!({"script": "script-de-la-base"}),
            x: 0,
            y: 0,
            w: 4,
            h: 4,
        };
        let fige = DateTime::from_timestamp(1_700_000_000, 0).expect("instant figé de test");
        let active = ActiveModel {
            id: ActiveValue::NotSet,
            owner_id: ActiveValue::Set(owner_id),
            screen: ActiveValue::Set(screen.to_string()),
            kind: ActiveValue::Set("custom".to_string()),
            title: ActiveValue::Set("tableau".to_string()),
            body: ActiveValue::Set(DashboardBody {
                layout: Layout::default(),
                widgets: vec![widget],
            }),
            created_at: ActiveValue::Set(fige),
            updated_at: ActiveValue::Set(fige),
        };
        let ligne = active.insert(db).await.expect("la ligne du tableau s'insère");
        ligne.id
    }

    /// La sortie valide d'un script : un `bar` dont la `config` passe le schéma générique.
    #[cfg(feature = "lymaille")]
    fn sortie_valide() -> serde_json::Value {
        serde_json::json!({"type": "bar", "config": {"data": []}})
    }

    /// Monte le routeur d'exécution sur l'état de test.
    #[cfg(feature = "lymaille")]
    fn app_execution(
        host: Arc<dyn DashboardRouteHost>,
        service: WidgetService,
        state: MiryadAuthState,
    ) -> Router {
        dashboard_widget_routes::<MiryadAuthState>(host, service).with_state(state)
    }

    /// `POST` JSON avec un token Bearer : statut et corps brut.
    #[cfg(feature = "lymaille")]
    async fn post(app: &Router, uri: &str, corps: &str, token: &str) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("Authorization", format!("Bearer {token}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(corps.to_string()))
                    .expect("valid request"),
            )
            .await
            .expect("router does not fail");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    /// Corps du `Scenario` « exécution avec le contexte de la requête » : un widget scripté d'un
    /// tableau de l'appelant et un hôte dont `widget_context` lit `sandbox` — le premier appel
    /// est `ready` et l'exécuteur a reçu le contexte construit avec `dev` ; le même appel rend
    /// `cached` vrai.
    #[cfg(feature = "lymaille")]
    async fn corps_execution_avec_le_contexte_de_la_requete() {
        pose_cellule_execution();
        let db = test_db().await;
        let ana = resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        let token = token_de(&db, "ana").await;
        let dashboard_id = inserer_tableau_scripte(&db, ana.id, "home").await;

        let appels = Arc::new(Mutex::new(Vec::new()));
        let service = service_avec(Arc::new(ExecRoutage::new(
            Ok(sortie_valide()),
            Arc::clone(&appels),
        )));
        let app = app_execution(Arc::new(HoteSandbox), service, test_state(db));
        let uri = "/api/v1/dashboards/widgets/run";
        let requete = serde_json::json!({"dashboard": dashboard_id, "widget": "w1", "sandbox": "dev"});

        // Premier appel : `ready`, l'exécuteur a reçu le contexte construit avec `dev`.
        let (status, corps) = post(&app, uri, &requete.to_string(), &token).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "premier appel : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(value["status"], "ready", "le widget prêt est rendu : {corps}");
        assert_eq!(
            value["cached"], false,
            "le premier appel calcule, il ne vient pas du cache : {corps}"
        );
        assert_eq!(
            value["output"]["type"], "bar",
            "la sortie validée du script est rendue : {corps}"
        );
        let enregistres = appels.lock().expect("verrou de test non poisonné").clone();
        assert_eq!(
            enregistres,
            vec![(
                "dev".to_string(),
                "ana".to_string(),
                "script-de-la-base".to_string()
            )],
            "l'exécuteur a reçu le contexte de la requête, le sujet et le script de la base : \
             {enregistres:?}"
        );

        // Le même appel : `cached` vrai, l'exécuteur n'est pas rappelé.
        let (status, corps) = post(&app, uri, &requete.to_string(), &token).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "second appel : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(value["status"], "ready", "le widget prêt est rendu : {corps}");
        assert_eq!(value["cached"], true, "le second appel vient du cache : {corps}");
        let enregistres = appels.lock().expect("verrou de test non poisonné").clone();
        assert_eq!(
            enregistres.len(),
            1,
            "l'exécuteur n'est rappelé que par le premier appel : {enregistres:?}"
        );
    }

    /// `Scenario` « exécution avec le contexte de la requête » (`./routes.sdd`) — même protocole :
    /// fils dédié (la cellule est unique par processus).
    #[cfg(feature = "lymaille")]
    #[tokio::test]
    async fn scenario_execution_avec_le_contexte_de_la_requete() {
        if std::env::var_os(MODE_VAR).is_some() {
            corps_execution_avec_le_contexte_de_la_requete().await;
            return;
        }
        let sortie = relance("scenario_execution_avec_le_contexte_de_la_requete");
        fils_vert(&sortie, "Scenario « exécution avec le contexte de la requête »");
    }

    /// Corps du `Scenario` « refus et échecs » : le tableau d'un autre (`404`), un
    /// `widget_context` qui refuse (`422` portant `MRD-DASHBOARDS-031`), un script qui échoue
    /// (`200` `failed` portant le code de la crate) et un champ `script` glissé dans la requête
    /// (le script exécuté est celui de la base). Les quatre cas sont chacun un helper nommé.
    #[cfg(feature = "lymaille")]
    async fn corps_refus_et_echecs() {
        pose_cellule_execution();
        let db = test_db().await;
        let ana = resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        resolve_user(&db, "bob", None).await.expect("resolve succeeds");
        let token_ana = token_de(&db, "ana").await;
        let token_bob = token_de(&db, "bob").await;
        let dashboard_id = inserer_tableau_scripte(&db, ana.id, "home").await;
        cas_tableau_d_un_autre(&db, dashboard_id, &token_bob).await;
        cas_widget_context_refuse(&db, dashboard_id, &token_ana).await;
        cas_script_en_echec(&db, dashboard_id, &token_ana).await;
        cas_script_glisse(&db, dashboard_id, &token_ana).await;
    }

    /// Cas (1) du `Scenario` « refus et échecs » : le tableau d'un autre — la ligne bornée à
    /// l'appelant est absente, `404` sans distinction.
    #[cfg(feature = "lymaille")]
    async fn cas_tableau_d_un_autre(db: &DatabaseConnection, dashboard_id: i32, token: &str) {
        let app = app_execution(
            Arc::new(HoteSandbox),
            service_avec(Arc::new(ExecRoutage::new(
                Ok(sortie_valide()),
                Arc::new(Mutex::new(Vec::new())),
            ))),
            test_state(db.clone()),
        );
        let requete = serde_json::json!({"dashboard": dashboard_id, "widget": "w1"});
        let (status, corps) = post(
            &app,
            "/api/v1/dashboards/widgets/run",
            &requete.to_string(),
            token,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "le tableau d'un autre est introuvable : 404 attendu, rendu {corps}"
        );
    }

    /// Cas (2) du `Scenario` « refus et échecs » : un `widget_context` qui refuse — `422`
    /// portant `MRD-DASHBOARDS-031`.
    #[cfg(feature = "lymaille")]
    async fn cas_widget_context_refuse(db: &DatabaseConnection, dashboard_id: i32, token: &str) {
        let app = app_execution(
            Arc::new(HoteRefus),
            service_avec(Arc::new(ExecRoutage::new(
                Ok(sortie_valide()),
                Arc::new(Mutex::new(Vec::new())),
            ))),
            test_state(db.clone()),
        );
        let requete = serde_json::json!({"dashboard": dashboard_id, "widget": "w1"});
        let (status, corps) = post(
            &app,
            "/api/v1/dashboards/widgets/run",
            &requete.to_string(),
            token,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "widget_context refusé : 422 attendu, rendu {corps}"
        );
        assert!(
            corps.contains("MRD-DASHBOARDS-031"),
            "le 422 porte le code MRD-DASHBOARDS-031 : {corps}"
        );
    }

    /// Cas (3) du `Scenario` « refus et échecs » : un script qui échoue — `200` `failed`
    /// portant le code et le message de la crate (un widget en échec ne casse pas le tableau).
    #[cfg(feature = "lymaille")]
    async fn cas_script_en_echec(db: &DatabaseConnection, dashboard_id: i32, token: &str) {
        let echec = Err(DashboardsError::ScriptFailed {
            message: "boom".to_string(),
        });
        let app = app_execution(
            Arc::new(HoteDefauts),
            service_avec(Arc::new(ExecRoutage::new(
                echec,
                Arc::new(Mutex::new(Vec::new())),
            ))),
            test_state(db.clone()),
        );
        let requete = serde_json::json!({"dashboard": dashboard_id, "widget": "w1"});
        let (status, corps) = post(
            &app,
            "/api/v1/dashboards/widgets/run",
            &requete.to_string(),
            token,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "un widget en échec ne casse pas le tableau : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(
            value["status"], "failed",
            "l'échec du script est un `failed` : {corps}"
        );
        assert_eq!(
            value["error"]["code"], "MRD-DASHBOARDS-017",
            "le `failed` porte le code de la crate : {corps}"
        );
        assert_eq!(
            value["error"]["message"], "script failed: boom",
            "le `failed` porte le message fixe de la crate : {corps}"
        );
    }

    /// Cas (4) du `Scenario` « refus et échecs » : un champ `script` glissé dans la requête —
    /// le script exécuté est celui de la base, jamais celui de la requête.
    #[cfg(feature = "lymaille")]
    async fn cas_script_glisse(db: &DatabaseConnection, dashboard_id: i32, token: &str) {
        let glisses = Arc::new(Mutex::new(Vec::new()));
        let app = app_execution(
            Arc::new(HoteSandbox),
            service_avec(Arc::new(ExecRoutage::new(
                Ok(sortie_valide()),
                Arc::clone(&glisses),
            ))),
            test_state(db.clone()),
        );
        let requete = serde_json::json!({
            "dashboard": dashboard_id,
            "widget": "w1",
            "script": "script-glisse",
            "sandbox": "dev",
        });
        let (status, corps) = post(
            &app,
            "/api/v1/dashboards/widgets/run",
            &requete.to_string(),
            token,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "le script glissé ne change rien : 200 attendu, rendu {corps}"
        );
        let value: serde_json::Value = serde_json::from_str(&corps).expect("valid JSON body");
        assert_eq!(
            value["status"], "ready",
            "le widget du tableau est exécuté : {corps}"
        );
        let enregistres = glisses.lock().expect("verrou de test non poisonné").clone();
        assert_eq!(
            enregistres,
            vec![(
                "dev".to_string(),
                "ana".to_string(),
                "script-de-la-base".to_string()
            )],
            "le script exécuté est celui de la base, jamais celui de la requête : {enregistres:?}"
        );
    }

    /// `Scenario` « refus et échecs » (`./routes.sdd`) — même protocole : fils dédié.
    #[cfg(feature = "lymaille")]
    #[tokio::test]
    async fn scenario_refus_et_echecs() {
        if std::env::var_os(MODE_VAR).is_some() {
            corps_refus_et_echecs().await;
            return;
        }
        let sortie = relance("scenario_refus_et_echecs");
        fils_vert(&sortie, "Scenario « refus et échecs »");
    }
}
