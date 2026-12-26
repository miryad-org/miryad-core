//! Routes HTTP optionnelles du module `dashboards` (`./routes.sdd`, issue #156).
//!
//! Le routeur est optionnel : sans montage, rien ne change (DSD `miryad-core/dashboards#DEC-7`).
//! La traduction requête → `screen` et le contexte d'un widget passent par les crochets de
//! l'hôte ([`DashboardRouteHost`]) ; l'identité ne vient QUE de `AuthPrincipal` et de
//! `resolve_user` (`Must`). Ce fichier ne porte que la résolution
//! (`GET /api/v1/dashboards/resolve`) ; la route d'exécution sous `lymaille` vient ensuite.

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

/// Refus d'un crochet de l'hôte : le refus ne dit pas pourquoi (`Exposes` de ./routes.sdd).
/// La route le rend en `400` portant `MRD-DASHBOARDS-030`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteRefusal;

/// Crochets de l'hôte pour les routes de tableaux de bord (`Exposes` de ./routes.sdd, DSD
/// `dashboards#DEC-7`) : traduction des paramètres de la requête en `screen` et contexte de
/// script d'un widget. Le contrôle d'accès aux objets nommés appartient à l'hôte : la route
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

#[cfg(test)]
mod tests {
    //! Les deux `Scenario` de résolution de ./routes.sdd. La route de résolution lit la cellule
    //! de ./config.sdd (la validation de la définition passe par `current`), posable une seule
    //! fois par processus : chaque scénario se rejoue donc dans un **processus fils dédié**
    //! (précédent de `src/events/dispatch.rs`), filtré sur lui-même. La cellule n'est jamais
    //! posée dans ce processus de test de la librairie — contrat des tests de ./config.sdd.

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
}
