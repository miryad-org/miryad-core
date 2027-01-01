//! Montage d'un client MCP par rôle, commun à la session interactive et au step batch
//! (`src/lymaille/mcp_mount.sdd`, DSD `DEC-27`, `DEC-20`, `FR-9`, `FR-14`). Ce module porte la
//! couture des connecteurs MCP (fabrique de production et adaptateurs objets), déplacée de
//! `interactive/assemble.rs`, et `mount_role` : résolution de la liaison du rôle, authentification,
//! connecteur, module Rhai accordé. La politique d'un rôle refusé reste chez l'appelant.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use sea_orm::DatabaseConnection;
use zeroize::Zeroizing;

use ::lymaille::ImageData;
use ::lymaille::McpAuth;
use ::lymaille::McpClientConfig;
use ::lymaille::McpConnector;
use ::lymaille::McpEnv;
use ::lymaille::McpError;
use ::lymaille::McpHeaders;
use ::lymaille::McpLister;
use ::lymaille::McpNotification;
use ::lymaille::McpTool;
use ::lymaille::RmcpConnector;
use ::lymaille::mcp_module;

use super::error::LymailleError;
use super::host::SharedHost;
use super::identity::{CallerPrincipal, Identity};
use super::mcp_access::{
    McpAuthMode, RoleBinding, SeaHostMcpAuth, auth_mode, build_auth, forward_token, resolve_role,
};
use super::secret::SecretResolver;
use crate::lymaille::driver::NotificationSource;

/// Auth MCP sous forme objet : [`McpAuth`] de `lymaille` n'est pas object-safe (méthode
/// `impl Future`), le pas d'indirection est posé ici.
pub(crate) trait DynMcpAuth: Send + Sync {
    fn headers_dyn(&self) -> Pin<Box<dyn Future<Output = Result<McpHeaders, McpError>> + Send + '_>>;
}

impl<A> DynMcpAuth for A
where
    A: McpAuth + Sync + 'static,
{
    fn headers_dyn(&self) -> Pin<Box<dyn Future<Output = Result<McpHeaders, McpError>> + Send + '_>> {
        Box::pin(self.headers())
    }
}

/// Auth en forme objet pour le connecteur production : `RmcpConnector` est générique sur son
/// auth, la liste des rôles ne peut pas monomorphiser deux auth différentes par appel — le pas
/// d'indirection inverse (objet → `impl McpAuth`) est posé ici.
struct BoxAuth(Option<Arc<dyn DynMcpAuth>>);

impl std::fmt::Debug for BoxAuth {
    /// Opaque : l'auth sous-jacente peut porter un jeton.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoxAuth").finish_non_exhaustive()
    }
}

impl McpAuth for BoxAuth {
    fn headers(&self) -> impl Future<Output = Result<McpHeaders, McpError>> + Send {
        // Le futur retourné par `McpAuth::headers` ne peut pas emprunter `self` (RPIT sans
        // `use<'_>`) : l'`Arc` est déplacé dans le futur, qui le lâche à sa fin.
        let auth = self.0.clone();
        Box::pin(async move {
            match auth {
                Some(auth) => auth.headers_dyn().await,
                None => Ok(McpHeaders::new()),
            }
        })
    }
}

/// Future de [`DynMcpConnector::call_tool_with_images_dyn`] : la valeur rendue et les images,
/// apart (tâche 0.13.0 de `./mcp_mount.sdd`). Le pas de type évite la complexité excessée de la
/// signature (lint `pedantic`).
type CallImagesFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(serde_json::Value, Vec<ImageData>), McpError>> + Send + 'a>>;

/// Connecteur MCP sous forme objet : [`McpConnector`] de `lymaille` n'est pas object-safe ; le
/// pas d'indirection est posé ici (même raison que `DynInference`).
pub(crate) trait DynMcpConnector: Send + Sync {
    fn list_dyn(&self) -> Pin<Box<dyn Future<Output = Result<Vec<McpTool>, McpError>> + Send + '_>>;
    fn call_dyn(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, McpError>> + Send + '_>>;
    fn reconnect_dyn(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
    /// Lecture **synchrone et non bloquante** de la prochaine notification que le serveur a émise
    /// (amendement du 2026-12-07, DSD `FR-10`, `DEC-8` (d)) : `None` quand aucune n'est prête.
    /// Délègue à `McpConnector::try_next_notification` de `lymaille` 0.6.0. Le corps par défaut
    /// (`None`) calque celui d'amont : un connecteur qui ne porte pas de notifications — y compris
    /// les espions qui n'implémentent pas `McpConnector` et donc passent par cet impl manuel — le
    /// rend sans attente ; l'impl blanket le surclasse pour déléger au connecteur réel.
    fn try_next_notification_dyn(&self) -> Option<McpNotification> {
        None
    }
    /// Appel d'outil avec les images qu'il rend, à travers l'adaptateur objet (tâche 0.13.0 de
    /// `./mcp_mount.sdd` : sans lui, aucune image ne passe). Le corps par défaut délègue à
    /// [`Self::call_dyn`] et ne rend aucune image — même motif que le corps par défaut de
    /// `McpConnector::call_tool_with_images` d'amont : les implémentations manuelles (espions,
    /// dont celui de `../dashboards/scripted/executor.rs`) compilent inchangées ; l'impl blanket
    /// le surclasse pour déléger au connecteur réel.
    fn call_tool_with_images_dyn(&self, name: &str, arguments: &serde_json::Value) -> CallImagesFuture<'_> {
        let name = name.to_owned();
        let arguments = arguments.clone();
        Box::pin(async move {
            let value = self.call_dyn(&name, &arguments).await?;
            Ok((value, Vec::new()))
        })
    }
}

impl<C> DynMcpConnector for C
where
    C: McpConnector + 'static,
{
    fn list_dyn(&self) -> Pin<Box<dyn Future<Output = Result<Vec<McpTool>, McpError>> + Send + '_>> {
        Box::pin(self.list_tools())
    }

    fn call_dyn(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, McpError>> + Send + '_>> {
        // Le futur de `call_tool` ne capture pas les références d'appel (RPITIT sans
        // `use<'_, '_>`) : nom et arguments sont copiés dans le futur, qui ne garde que l'emprunt
        // de `self`.
        let name = name.to_owned();
        let arguments = arguments.clone();
        Box::pin(async move { self.call_tool(&name, &arguments).await })
    }

    fn reconnect_dyn(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.reconnect())
    }

    fn try_next_notification_dyn(&self) -> Option<McpNotification> {
        self.try_next_notification()
    }

    fn call_tool_with_images_dyn(&self, name: &str, arguments: &serde_json::Value) -> CallImagesFuture<'_> {
        // Le futur de `call_tool_with_images` ne capture pas les références d'appel (RPITIT sans
        // `use<'_, '_>`) : nom et arguments sont copiés dans le futur, qui ne garde que l'emprunt
        // de `self`.
        let name = name.to_owned();
        let arguments = arguments.clone();
        Box::pin(async move { self.call_tool_with_images(&name, &arguments).await })
    }
}

/// Connecteur objet rendu compatible avec le générique [`McpConnector`] de `lymaille` — la voie
/// d'injection des clients MCP par rôle dans `mcp_module` (la tâche `[?]` de la spec, tranchée
/// dans le source de `lymaille` 0.1.0 : `mcp_module` est générique sur le connecteur, un seul
/// type concret peut donc passer, les autres étant derrière cet adaptateur).
pub(crate) struct DynConnector(pub(crate) Arc<dyn DynMcpConnector>);

impl McpLister for DynConnector {
    fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
        self.0.list_dyn()
    }
}

impl McpConnector for DynConnector {
    fn call_tool(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
        self.0.call_dyn(name, arguments)
    }

    fn call_tool_with_images(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> impl Future<Output = Result<(serde_json::Value, Vec<ImageData>), McpError>> + Send {
        self.0.call_tool_with_images_dyn(name, arguments)
    }

    fn reconnect(&self) -> impl Future<Output = ()> + Send {
        self.0.reconnect_dyn()
    }
}

/// Source de notifications d'un connecteur monté (amendement du 2026-12-07, DSD `FR-10`,
/// `DEC-6`, `DEC-8` (d)) : elle lit les notifications du connecteur par [`DynMcpConnector::try_next_notification_dyn`],
/// une méthode synchrone qui n'attend jamais. Elle ne porte **ni** le jeton, **ni** l'URL, **ni**
/// le sujet ; son `Debug` est donc opaque (rien de ces trois-là n'y figure).
pub(crate) struct ConnectorSource(pub(crate) Arc<dyn DynMcpConnector>);

impl std::fmt::Debug for ConnectorSource {
    /// Opaque : le connecteur sous-jacent peut porter un jeton, une URL ou un sujet.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorSource").finish_non_exhaustive()
    }
}

impl NotificationSource for ConnectorSource {
    fn try_next(&self) -> Option<McpNotification> {
        self.0.try_next_notification_dyn()
    }
}

/// Fabrique des connecteurs MCP (couture de test) : production → [`RmcpConnector`] ; les tests
/// injectent un connecteur espion — la voie par défaut n'a pas de serveur MCP factice publié par
/// `lymaille` dans le graphe de la crate (`Scenario` « le jeton forward n'atteint que son
/// serveur », tâche `[?]` de la spec tranchée par le connecteur injecté).
pub(crate) trait McpConnectorFactory: Send + Sync {
    /// Connecteur vers `url`, avec les timeouts du serveur et l'auth du rôle (`None` = aucun
    /// en-tête). La clé et le jeton ne figurent dans aucune trace.
    fn make(
        &self,
        url: &str,
        request_timeout: Duration,
        connect_timeout: Duration,
        auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector>;
}

/// Fabrique de production : un [`RmcpConnector`] par rôle (streamable HTTP, TLS par
/// `install_crypto_provider`).
pub(crate) struct RmcpConnectorFactory;

/// Taille d'une réponse MCP acceptée par les connecteurs montés (tâche 0.13.0 de
/// `./mcp_mount.sdd`) : 6 Mio, la borne d'une image de 4 Mio rendue en base64. Le défaut d'amont
/// (1 Mio) rejetterait ces images avec `McpError::LimitExceeded`.
const MAX_MCP_RESPONSE_BYTES: usize = 6 * 1024 * 1024;

/// Configuration d'un connecteur monté : les timeouts du serveur et le plafond de réponse de
/// 6 Mio ([`MAX_MCP_RESPONSE_BYTES`]).
fn client_config(url: &str, request_timeout: Duration, connect_timeout: Duration) -> McpClientConfig {
    McpClientConfig::new(url)
        .with_request_timeout(request_timeout)
        .with_connect_timeout(connect_timeout)
        .with_max_response_bytes(MAX_MCP_RESPONSE_BYTES)
}

impl McpConnectorFactory for RmcpConnectorFactory {
    fn make(
        &self,
        url: &str,
        request_timeout: Duration,
        connect_timeout: Duration,
        auth: Option<Arc<dyn DynMcpAuth>>,
    ) -> Arc<dyn DynMcpConnector> {
        let config = client_config(url, request_timeout, connect_timeout);
        Arc::new(RmcpConnector::new(config, Arc::new(BoxAuth(auth))))
    }
}

/// Timeouts de connexion MCP par défaut quand la ligne ne les fixe pas (relus du modèle sinon).
pub(crate) const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// secondes de la colonne → `Duration`. Les hooks de `../definitions/mcp_server.rs` garantissent
/// 1..=600 et 1..=60 ; une ligne hors contrat retombe sur le défaut, jamais un `unwrap`.
pub(crate) fn timeout(seconds: i32) -> Duration {
    u64::try_from(seconds).map_or(DEFAULT_REQUEST_TIMEOUT, Duration::from_secs)
}

/// Dépendances du montage (`Must` de `./mcp_mount.sdd`) : emprunts seulement, le constructeur de
/// l'appelant garde la propriété.
pub(crate) struct MountDeps<'a> {
    /// Base de l'application (résolution des liaisons, relecture du droit d'usage).
    pub(crate) db: &'a DatabaseConnection,
    /// Résolveur des références d'authentification des serveurs de la table.
    pub(crate) secrets: &'a Arc<dyn SecretResolver>,
    /// Hôte applicatif optionnel : sans lui, seule la liaison classique est possible.
    pub(crate) host: Option<&'a SharedHost>,
    /// Couture des connecteurs : [`RmcpConnectorFactory`] en production, espion en test.
    pub(crate) mcp: &'a dyn McpConnectorFactory,
    /// Identifiant de la session qui assemble (0.14.0, `../host.sdd`) : il identifie chaque
    /// [`McpRequest`](super::host::McpRequest) posée à l'hôte, jamais une trace.
    pub(crate) session: &'a str,
}

/// Connecteur du rôle selon sa liaison (étapes 2 et 3 de `mount_role`), et le drapeau « le
/// connecteur porte le jeton interactif de l'utilisateur » (amendement du 2026-12-07, DSD
/// `DEC-6` amendé). Une liaison `Host` sans hôte dans les dépendances est un échec fermé
/// (`Config`) : aucun connecteur n'est créé. Pour un serveur `forward` de la table, le jeton est
/// celui de la session interactive, sinon celui que fournit l'hôte (`forward_token`, amendement
/// du 2026-11-13, issue #82) — d'où l'`async`. Le drapeau vaut `true` uniquement pour une liaison
/// de la table en mode `forward` montée avec un jeton interactif : `forward_token` rend le jeton
/// interactif prioritaire, donc ce cas est exactement celui où le connecteur porte le jeton de
/// l'utilisateur (aucune logique de résolution n'est dupliquée ici — le mode et la présence du
/// jeton suffisent). Liaison hôte : le délai de requête du connecteur est
/// `McpGrant::request_timeout` s'il est posé, sinon le défaut (`Must` de `./mcp_mount.sdd`).
async fn connector_for(
    deps: &MountDeps<'_>,
    caller: &CallerPrincipal,
    context: &str,
    role: &str,
    binding: RoleBinding,
    interactive_token: Option<&Zeroizing<String>>,
) -> Result<(Arc<dyn DynMcpConnector>, bool), LymailleError> {
    match binding {
        RoleBinding::Host(grant) => {
            let host = deps
                .host
                .ok_or_else(|| LymailleError::Config("host binding without a host".to_string()))?;
            // Le jeton du `Grant` n'est pas lu ici : l'auth le redemande à chaque appel.
            let auth: Arc<dyn DynMcpAuth> = Arc::new(SeaHostMcpAuth::new(
                Arc::clone(host),
                Identity::new(deps.db.clone()),
                caller.subject.clone(),
                deps.session.to_owned(),
                context.to_owned(),
                role.to_owned(),
            ));
            Ok((
                deps.mcp.make(
                    &grant.url,
                    grant.request_timeout.unwrap_or(DEFAULT_REQUEST_TIMEOUT),
                    DEFAULT_CONNECT_TIMEOUT,
                    Some(auth),
                ),
                false,
            ))
        }
        RoleBinding::Table(model) => {
            // `forward` : jeton interactif prioritaire, sinon celui de l'hôte (issue #82). Les
            // autres modes ne consultent ni l'un ni l'autre fournisseur.
            let forward = auth_mode(&model.auth_mode) == McpAuthMode::Forward;
            let token = if forward {
                forward_token(
                    deps.host.map(|host| &**host),
                    caller,
                    deps.session,
                    context,
                    role,
                    interactive_token,
                )
                .await
            } else {
                interactive_token.cloned()
            };
            let auth = build_auth(&model, Arc::clone(deps.secrets), &caller.subject, token)?
                .map(|sea_auth| Arc::new(sea_auth) as Arc<dyn DynMcpAuth>);
            // Le connecteur porte le jeton interactif seulement en mode `forward` avec ce jeton :
            // un `static` porte le secret résolu, un `none` aucune auth, et un `forward` sans
            // jeton interactif porte le jeton émis par l'hôte (`forward_token`).
            let porte_jeton_interactif = forward && interactive_token.is_some();
            Ok((
                deps.mcp.make(
                    &model.url,
                    timeout(model.request_timeout_secs),
                    timeout(model.connect_timeout_secs),
                    auth,
                ),
                porte_jeton_interactif,
            ))
        }
    }
}

/// Rôle monté avec sa source de notifications (amendement du 2026-12-07, DSD `FR-10`, `DEC-6`,
/// `DEC-8` (d)) : le module et la source partagent le **même** connecteur — un seul connecteur par
/// rôle, jamais un second client. La source ne porte ni le jeton, ni l'URL, ni le sujet.
///
/// `source` vaut `None` quand le connecteur porte le **jeton interactif de l'utilisateur**
/// (amendement du 2026-12-07, arbitré après la validation de G4) : liaison de la table en auth
/// `forward` avec `interactive_token` `Some` — la crate ne garde jamais un jeton d'utilisateur
/// au-delà du tour, donc ce connecteur n'est pas donné à la pompe et ses notifications ne sont
/// pas relayées. Toute autre liaison — hôte, `static`, `none`, `forward` au jeton émis par l'hôte
/// — rend `Some`.
pub(crate) struct MountedRole {
    pub(crate) module: rhai::Module,
    pub(crate) source: Option<Arc<dyn NotificationSource>>,
}

/// Monte le rôle `role` du contexte `context` : résolution de la liaison, connecteur, module Rhai
/// accordé **et** source de notifications sur le même connecteur (amendement du 2026-12-07, DSD
/// `FR-10`, `DEC-6`, `DEC-8` (d)). Mêmes paramètres, mêmes règles, mêmes erreurs que [`mount_role`]
/// (garde de collision d'abord, `resolve_role`, `connector_for`, `mcp_module`) ; un refus, une
/// panne ou une liaison incohérente remontent en erreur, la politique reste chez l'appelant.
///
/// Quand cette fonction rend `Ok`, le connecteur est **déjà ouvert** : la liste d'outils a été lue
/// par `mcp_module`, une notification émise ensuite est reçue sans autre appel. Aucune connexion
/// n'est ouverte pour un rôle refusé.
#[allow(clippy::too_many_arguments)] // Signature fixée par ./mcp_mount.sdd (amendement 2026-11-07, paramètre `taken`).
pub(crate) async fn mount_role_watched(
    deps: &MountDeps<'_>,
    caller: &CallerPrincipal,
    context: &str,
    role: &str,
    bound_server: Option<&str>,
    interactive_token: Option<&Zeroizing<String>>,
    taken: &[&str],
    env: McpEnv,
) -> Result<MountedRole, LymailleError> {
    // Étape 0 (`./mcp_mount.sdd`) : `lymaille::assemble` ignore en silence un module au nom déjà
    // pris ; la collision est refusée ici, avant toute résolution. `Config`, jamais `Forbidden`.
    if taken.contains(&role) {
        return Err(LymailleError::Config(format!(
            "mcp role name collides with a module: {role}"
        )));
    }
    let binding = resolve_role(
        deps.host.map(|host| &**host),
        deps.db,
        caller,
        deps.session,
        context,
        role,
        bound_server,
    )
    .await?;
    let (connector, porte_jeton_interactif) =
        connector_for(deps, caller, context, role, binding, interactive_token).await?;
    // Un seul connecteur par rôle : une copie va au module (`DynConnector`), l'autre à la source
    // (`ConnectorSource`) — sauf si le connecteur porte le jeton interactif de l'utilisateur
    // (amendement du 2026-12-07, DSD `DEC-6` amendé) : la source vaut alors `None`, la crate ne
    // garde aucun jeton d'utilisateur au-delà du tour. `lymaille` 0.4.0 (`DEC-32`) : `mcp_module`
    // rend le `rhai::Module` du rôle ; un nom de rôle invalide le fait échouer ici même — l'erreur
    // `Store` est celle d'avant la migration, conservée telle quelle. L'appelant enregistre le
    // module (`Capabilities::with_module`) ; un nom déjà pris est sa garde, la même `Config`.
    let module = mcp_module(role, Arc::new(DynConnector(Arc::clone(&connector))), env)
        .await
        .map_err(|error| LymailleError::Store(error.to_string()))?;
    Ok(MountedRole {
        module,
        source: (!porte_jeton_interactif)
            .then(|| Arc::new(ConnectorSource(connector)) as Arc<dyn NotificationSource>),
    })
}

/// Monte le rôle `role` du contexte `context` : résolution de la liaison, connecteur, module
/// Rhai accordé. Délégué à [`mount_role_watched`], dont il ne rend que le module — signature et
/// comportement inchangés, aucun appelant n'a bougé. Un refus, une panne ou une liaison
/// incohérente remontent en erreur ; la politique (fatal ou avis) reste chez l'appelant. `taken` :
/// noms déjà pris (modules accordés et modules d'office) ; un rôle qui en porte un est refusé en
/// `Config` avant toute résolution.
#[allow(clippy::too_many_arguments)] // Signature fixée par ./mcp_mount.sdd (amendement 2026-11-07, paramètre `taken`).
pub(crate) async fn mount_role(
    deps: &MountDeps<'_>,
    caller: &CallerPrincipal,
    context: &str,
    role: &str,
    bound_server: Option<&str>,
    interactive_token: Option<&Zeroizing<String>>,
    taken: &[&str],
    env: McpEnv,
) -> Result<rhai::Module, LymailleError> {
    mount_role_watched(
        deps,
        caller,
        context,
        role,
        bound_server,
        interactive_token,
        taken,
        env,
    )
    .await
    .map(|mounted| mounted.module)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lymaille::EventHub;
    use crate::lymaille::definitions::mcp_server;
    use crate::lymaille::host::{HostError, LymailleHost, McpDecision, McpGrant, McpRequest};
    use crate::lymaille::store::test_support::test_db;
    use crate::users::resolve_user;
    use ::lymaille::{
        EventSink, ImageData, ImageMediaType, McpNotification, McpRetryPolicy, Redactor, SessionId,
        SystemClock,
    };
    use sea_orm::ActiveModelTrait;
    use sea_orm::ActiveValue::{NotSet, Set};
    use serde_json::json;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // ── Fixtures ────────────────────────────────────────────────────────────

    /// Base neuve migrée (SQLite mémoire, ou PostgreSQL si `MIRYAD_TEST_PG_URL`).
    async fn db_migre() -> DatabaseConnection {
        test_db().await
    }

    /// Compte local de test et principal non-admin relu par `Identity`.
    async fn compte(db: &DatabaseConnection, subject: &str) -> CallerPrincipal {
        let _account = resolve_user(db, subject, None)
            .await
            .expect("compte local de test cree");
        Identity::new(db.clone())
            .resolve(subject)
            .await
            .expect("principal relu")
    }

    /// Ligne de `mcp_servers` ouverte à `all`, d'URL `https://<nom>.example/mcp`.
    async fn inserer_serveur(db: &DatabaseConnection, nom: &str, auth_mode: &str, auth_ref: Option<&str>) {
        let actif = mcp_server::ActiveModel {
            id: NotSet,
            name: Set(nom.to_string()),
            url: Set(format!("https://{nom}.example/mcp")),
            request_timeout_secs: Set(30),
            connect_timeout_secs: Set(5),
            auth_mode: Set(auth_mode.to_string()),
            auth_ref: Set(auth_ref.map(str::to_owned)),
            allowed_groups: Set(json!(["all"])),
            created_at: Set(chrono::Utc::now()),
        };
        actif.insert(db).await.expect("ligne mcp_servers de test");
    }

    /// Résolveur de secrets de test : toute référence rend la même valeur.
    struct FixedSecret;

    impl SecretResolver for FixedSecret {
        fn resolve(&self, _reference: &str) -> Result<Zeroizing<String>, LymailleError> {
            Ok(Zeroizing::new("cle-test".to_owned()))
        }
    }

    /// Hôte factice : la décision du n-ième appel (1-based) vient de `rendre` ; le compteur
    /// prouve la relecture de l'autorité à chaque appel.
    struct ScriptedHost {
        appels: AtomicUsize,
        rendre: Box<dyn Fn(usize) -> Result<McpDecision, HostError> + Send + Sync>,
    }

    impl ScriptedHost {
        fn new(
            rendre: impl Fn(usize) -> Result<McpDecision, HostError> + Send + Sync + 'static,
        ) -> Arc<Self> {
            Arc::new(Self {
                appels: AtomicUsize::new(0),
                rendre: Box::new(rendre),
            })
        }

        fn appels(&self) -> usize {
            self.appels.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl LymailleHost for ScriptedHost {
        async fn resolve_mcp(
            &self,
            _request: &McpRequest<'_>,
            _caller: &CallerPrincipal,
        ) -> Result<McpDecision, HostError> {
            let rang = self.appels.fetch_add(1, Ordering::SeqCst).saturating_add(1);
            (self.rendre)(rang)
        }
    }

    /// Hôte factice de l'amendement #82 : `forward_token` rend ce qu'on lui a posé ; les autres
    /// méthodes gardent leurs défauts (`resolve_mcp` refusé, aucune liaison `Host`).
    struct HoteForward {
        rendu: Result<Option<String>, HostError>,
    }

    #[async_trait::async_trait]
    impl LymailleHost for HoteForward {
        async fn forward_token(
            &self,
            _request: &McpRequest<'_>,
            _caller: &CallerPrincipal,
        ) -> Result<Option<Zeroizing<String>>, HostError> {
            Ok(self.rendu.clone()?.map(Zeroizing::new))
        }
    }

    fn grant(url: &str, token: &str, expires_at: Option<chrono::DateTime<chrono::Utc>>) -> McpGrant {
        McpGrant {
            url: url.to_string(),
            token: Zeroizing::new(token.to_string()),
            expires_at,
            request_timeout: None,
        }
    }

    /// Fabrique espionne : chaque connecteur rendu est noté (URL) **et le délai de requête reçu**
    /// (amendement 2027-01-01, `McpGrant::request_timeout`) ; à chaque relevé d'en-têtes
    /// fait par le connecteur (listage au montage, appel d'outil), la présence d'un porteur est
    /// notée. `McpHeaders` ne montre que la présence du jeton, pas sa valeur.
    ///
    /// Amendement du 2026-12-07 (scénarios `mount_role_watched`) : la fabrique partage en plus
    /// une **file de notifications** — le test y pousse (« le serveur émet »), chaque connecteur
    /// rendu la draine par `try_next_notification` — et compte les **listages d'outils** de
    /// chaque connecteur. Les tests antérieurs ne lisent ni l'une ni l'autre : vides par défaut.
    #[derive(Default)]
    struct SpyFactory {
        montes: Mutex<Vec<String>>,
        delais: Mutex<Vec<Duration>>,
        releves: Arc<Mutex<Vec<(String, bool)>>>,
        file: Arc<Mutex<VecDeque<McpNotification>>>,
        listages: Arc<AtomicUsize>,
    }

    impl SpyFactory {
        fn montes(&self) -> Vec<String> {
            self.montes.lock().expect("verrou de lespion").clone()
        }

        /// Délais de requête reçus par la fabrique, dans l'ordre des montages.
        fn delais(&self) -> Vec<Duration> {
            self.delais.lock().expect("verrou de lespion").clone()
        }

        fn releves(&self) -> Vec<(String, bool)> {
            self.releves.lock().expect("verrou de lespion").clone()
        }

        /// Pousse une notification dans la file que les connecteurs rendus drainent.
        fn push(&self, notification: McpNotification) {
            self.file
                .lock()
                .expect("verrou de la file espion")
                .push_back(notification);
        }

        /// Nombre de listages d'outils faits par les connecteurs rendus.
        fn listages(&self) -> usize {
            self.listages.load(Ordering::SeqCst)
        }
    }

    impl McpConnectorFactory for SpyFactory {
        fn make(
            &self,
            url: &str,
            request_timeout: Duration,
            _connect_timeout: Duration,
            auth: Option<Arc<dyn DynMcpAuth>>,
        ) -> Arc<dyn DynMcpConnector> {
            self.montes
                .lock()
                .expect("verrou de lespion")
                .push(url.to_owned());
            self.delais
                .lock()
                .expect("verrou de lespion")
                .push(request_timeout);
            Arc::new(SpyConnector {
                url: url.to_owned(),
                auth,
                releves: Arc::clone(&self.releves),
                file: Arc::clone(&self.file),
                listages: Arc::clone(&self.listages),
            })
        }
    }

    /// Connecteur espion : sans réseau, relève les en-têtes de son auth à chaque connexion.
    struct SpyConnector {
        url: String,
        auth: Option<Arc<dyn DynMcpAuth>>,
        releves: Arc<Mutex<Vec<(String, bool)>>>,
        file: Arc<Mutex<VecDeque<McpNotification>>>,
        listages: Arc<AtomicUsize>,
    }

    impl SpyConnector {
        async fn relever(&self) -> Result<(), McpError> {
            let porteur = match &self.auth {
                Some(auth) => format!("{:?}", auth.headers_dyn().await?).contains("bearer: true"),
                None => false,
            };
            self.releves
                .lock()
                .expect("verrou de lespion")
                .push((self.url.clone(), porteur));
            Ok(())
        }
    }

    impl McpLister for SpyConnector {
        async fn list_tools(&self) -> Result<Vec<McpTool>, McpError> {
            self.listages.fetch_add(1, Ordering::SeqCst);
            self.relever().await?;
            Ok(vec![McpTool::new("ping", "le ping", json!({"type": "object"}))])
        }
    }

    impl McpConnector for SpyConnector {
        async fn call_tool(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> Result<serde_json::Value, McpError> {
            self.relever().await?;
            Ok(json!({"pong": true}))
        }

        fn reconnect(&self) -> impl Future<Output = ()> + Send {
            std::future::ready(())
        }

        /// Drainage synchrone de la file partagée avec la fabrique : `None` quand elle est vide
        /// (les tests antérieurs ne poussent jamais de notification).
        fn try_next_notification(&self) -> Option<McpNotification> {
            self.file.lock().expect("verrou de la file espion").pop_front()
        }
    }

    fn env() -> McpEnv {
        McpEnv::new(
            Arc::new(Redactor::new()),
            Arc::new(EventHub::new(None, 16)) as Arc<dyn EventSink>,
            Arc::new(SystemClock::new()),
            SessionId::new("s-montage").expect("identifiant de session de test"),
            McpRetryPolicy::default(),
        )
    }

    /// Erreur attendue d'un montage (le `Result` ne porte pas `Debug` pour le module).
    fn echec_de<T>(resultat: Result<T, LymailleError>) -> LymailleError {
        match resultat {
            Ok(_) => panic!("le montage devait echouer"),
            Err(erreur) => erreur,
        }
    }

    /// `mount_role` des Scenario : contexte `G_prod`, serveur lié donné, `env()`, aucun nom pris.
    async fn monter(
        deps: &MountDeps<'_>,
        alice: &CallerPrincipal,
        role: &str,
        server: &str,
        jeton: Option<&Zeroizing<String>>,
    ) -> Result<rhai::Module, LymailleError> {
        mount_role(deps, alice, "G_prod", role, Some(server), jeton, &[], env()).await
    }

    // ── Scenarios ───────────────────────────────────────────────────────────

    /// Scenario « un rôle servi par l'hôte monte un client dont le jeton est redemandé à chaque
    /// appel » : le client vise l'URL du `Grant`, l'espion voit un porteur à chaque relevé
    /// (listage puis deux appels d'outil), et l'hôte est relu à chaque relevé.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_role_servi_par_lhote_monte_un_client_dont_le_jeton_est_redemande_a_chaque_appel() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let host = ScriptedHost::new(|rang| {
            Ok(McpDecision::Granted(grant(
                "https://sbx/mcp",
                &format!("jeton-{rang}"),
                None,
            )))
        });
        let shared: SharedHost = host.clone();
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let module = mount_role(&deps, &alice, "G_prod", "sandbox", None, None, &[], env())
            .await
            .expect("le rôle pourvu par l'hôte est monté");
        let mut moteur = rhai::Engine::new();
        let _enregistre = moteur.register_static_module("sandbox", Arc::new(module));
        let _premier = moteur
            .eval::<rhai::Dynamic>("sandbox::ping(#{})")
            .expect("premier appel d'outil");
        let _second = moteur
            .eval::<rhai::Dynamic>("sandbox::ping(#{})")
            .expect("second appel d'outil");

        assert_eq!(spy.montes(), vec!["https://sbx/mcp".to_string()]);
        assert_eq!(
            spy.releves(),
            vec![
                ("https://sbx/mcp".to_string(), true),
                ("https://sbx/mcp".to_string(), true),
                ("https://sbx/mcp".to_string(), true),
            ]
        );
        // Une décision au montage, puis une par relevé : aucun jeton gardé entre deux relevés.
        assert_eq!(host.appels(), 4);
    }

    /// Scenario « le délai de l'hôte est facultatif » (`./host.sdd`) : un `Grant` sans
    /// `request_timeout` monte le connecteur avec le délai de requête par défaut.
    #[tokio::test(flavor = "multi_thread")]
    async fn le_delai_de_lhote_est_facultatif() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let shared: SharedHost =
            ScriptedHost::new(|_| Ok(McpDecision::Granted(grant("https://sbx/mcp", "jeton", None))));
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let _module = mount_role(&deps, &alice, "G_prod", "sandbox", None, None, &[], env())
            .await
            .expect("le rôle pourvu par l'hôte est monté");

        assert_eq!(
            spy.delais(),
            vec![DEFAULT_REQUEST_TIMEOUT],
            "sans `request_timeout`, le connecteur reçoit le délai par défaut"
        );
    }

    /// Scenario « l'hôte allonge le délai de son serveur » (`./mcp_mount.sdd`) : le `Grant` porte
    /// `request_timeout` de 3600 s ; la fabrique reçoit cette valeur, non le défaut.
    #[tokio::test(flavor = "multi_thread")]
    async fn lhote_allonge_le_delai_de_son_serveur() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let shared: SharedHost = ScriptedHost::new(|_| {
            Ok(McpDecision::Granted(McpGrant {
                request_timeout: Some(Duration::from_secs(3600)),
                ..grant("https://sbx/mcp", "jeton", None)
            }))
        });
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let _module = mount_role(&deps, &alice, "G_prod", "sandbox", None, None, &[], env())
            .await
            .expect("le rôle pourvu par l'hôte est monté");

        assert_eq!(
            spy.delais(),
            vec![Duration::from_secs(3600)],
            "le délai du `Grant` prime sur le défaut"
        );
    }

    /// Scenario « un rôle refusé par l'hôte n'est pas monté » : `Forbidden` fixe, aucun
    /// connecteur créé.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_role_refuse_par_lhote_nest_pas_monte() {
        let db = db_migre().await;
        let bob = compte(&db, "bob").await;
        let shared: SharedHost = ScriptedHost::new(|_| Ok(McpDecision::Denied));
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let erreur = echec_de(mount_role(&deps, &bob, "G_prod", "sandbox", None, None, &[], env()).await);

        assert!(
            matches!(&erreur, LymailleError::Forbidden(message) if message == "mcp server unavailable"),
            "refus attendu : {erreur:?}"
        );
        assert!(spy.montes().is_empty(), "aucun connecteur ne doit être créé");
    }

    /// Scenario « un serveur static est monté avec son en-tête » : sans hôte, la table porte le
    /// serveur `static` ; l'espion voit un porteur. La valeur du secret n'est pas observable
    /// par `McpHeaders` (présence seulement) : voir le rapport.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_serveur_static_est_monte_avec_son_en_tete() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        inserer_serveur(&db, "stat", "static", Some("REF_STAT")).await;
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: None,
            mcp: &spy,
            session: "s-mount",
        };

        let _module = mount_role(&deps, &alice, "G_prod", "stat", Some("stat"), None, &[], env())
            .await
            .expect("le serveur static est monté");

        assert_eq!(
            spy.releves(),
            vec![("https://stat.example/mcp".to_string(), true)],
            "le listage au montage porte le secret résolu"
        );
    }

    /// Scenario « un serveur sans authentification est monté sans en-tête ».
    #[tokio::test(flavor = "multi_thread")]
    async fn un_serveur_sans_authentification_est_monte_sans_en_tete() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        inserer_serveur(&db, "nu", "none", None).await;
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: None,
            mcp: &spy,
            session: "s-mount",
        };

        let _module = mount_role(&deps, &alice, "G_prod", "nu", Some("nu"), None, &[], env())
            .await
            .expect("le serveur sans auth est monté");

        assert_eq!(spy.releves(), vec![("https://nu.example/mcp".to_string(), false)]);
    }

    /// Scenario « un serveur forward sans jeton interactif est refusé, puis un module accordé dont
    /// le jeton n'atteint que ce serveur » : `forward` (rôle `fwd`) et `none` (rôle `plain`)
    /// montés avec le même jeton ; seul `fwd` porte le porteur.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_serveur_forward_sans_jeton_interactif_est_refuse() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        inserer_serveur(&db, "fwd", "forward", None).await;
        inserer_serveur(&db, "plain", "none", None).await;
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: None,
            mcp: &spy,
            session: "s-mount",
        };

        let refus = echec_de(monter(&deps, &alice, "fwd", "fwd", None).await);
        assert!(
            matches!(&refus, LymailleError::Forbidden(message) if message == "forward auth needs an interactive session"),
            "refus attendu : {refus:?}"
        );
        assert!(spy.montes().is_empty(), "aucun connecteur sans jeton interactif");

        let jeton = Zeroizing::new("jeton-session".to_owned());
        let _fwd = monter(&deps, &alice, "fwd", "fwd", Some(&jeton))
            .await
            .expect("le serveur forward est monté avec le jeton du tour");
        let _plain = monter(&deps, &alice, "plain", "plain", Some(&jeton))
            .await
            .expect("le serveur sans auth est monté");

        assert_eq!(
            spy.releves(),
            vec![
                ("https://fwd.example/mcp".to_string(), true),
                ("https://plain.example/mcp".to_string(), false),
            ]
        );

        // Amendement du 2026-11-13 (issue #82) : un hôte dont `forward_token` rend
        // `Some(jeton)`, sans jeton interactif — le module est accordé et le jeton de l'hôte
        // n'atteint que ce serveur (`plain`, monté dans le même tour, reste sans porteur).
        let avec_jeton: SharedHost = Arc::new(HoteForward {
            rendu: Ok(Some("jeton-hote-forward".to_owned())),
        });
        let deps_hote = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&avec_jeton),
            mcp: &spy,
            session: "s-mount",
        };
        let _fwd = monter(&deps_hote, &alice, "fwd", "fwd", None)
            .await
            .expect("le jeton de l'hôte monte le serveur forward");
        let _plain = monter(&deps_hote, &alice, "plain", "plain", None)
            .await
            .expect("le serveur sans auth reste monté sans porteur");
        assert_eq!(
            &spy.releves()[2..],
            &[
                ("https://fwd.example/mcp".to_string(), true),
                ("https://plain.example/mcp".to_string(), false),
            ],
            "le jeton de l'hôte n'atteint que le serveur forward"
        );

        // `Ok(None)` puis une panne de l'hôte rendent le refus ci-dessus, sans nouveau connecteur.
        let montes_avant = spy.montes().len();
        for hote in [
            Arc::new(HoteForward { rendu: Ok(None) }) as SharedHost,
            Arc::new(HoteForward {
                rendu: Err(HostError),
            }) as SharedHost,
        ] {
            let deps_sans = MountDeps {
                db: &db,
                secrets: &secrets,
                host: Some(&hote),
                mcp: &spy,
                session: "s-mount",
            };
            let refus = echec_de(monter(&deps_sans, &alice, "fwd", "fwd", None).await);
            assert!(
                matches!(&refus, LymailleError::Forbidden(message) if message == "forward auth needs an interactive session"),
                "le refus d'avant tient sans fournisseur de jeton : {refus:?}"
            );
        }
        assert_eq!(
            spy.montes().len(),
            montes_avant,
            "aucun connecteur pour un jeton absent ou en panne"
        );
    }

    /// Scenario « un jeton hôte expiré fait échouer le montage » : `Forbidden` fixe, aucun texte
    /// de l'hôte, aucun connecteur.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_jeton_hote_expire_fait_echouer_le_montage() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let passe = chrono::Utc::now() - chrono::Duration::seconds(60);
        let shared: SharedHost = ScriptedHost::new(move |_| {
            Ok(McpDecision::Granted(grant(
                "https://sbx/mcp",
                "perime",
                Some(passe),
            )))
        });
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let erreur = echec_de(mount_role(&deps, &alice, "G_prod", "sandbox", None, None, &[], env()).await);

        assert!(
            matches!(&erreur, LymailleError::Forbidden(message) if message == "mcp server unavailable"),
            "refus fixe attendu : {erreur:?}"
        );
        assert!(spy.montes().is_empty(), "aucun connecteur pour un jeton expiré");
    }

    /// Scenario « une liaison hôte sans hôte est un échec fermé » : le choix du connecteur pour
    /// une liaison `Host` sans hôte dans les `MountDeps` est `Config`, sans connecteur.
    #[tokio::test(flavor = "multi_thread")]
    async fn une_liaison_hote_sans_hote_est_un_echec_ferme() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: None,
            mcp: &spy,
            session: "s-mount",
        };
        let liaison = RoleBinding::Host(grant("https://sbx/mcp", "jeton", None));

        let erreur = echec_de(connector_for(&deps, &alice, "G_prod", "sandbox", liaison, None).await);

        assert!(
            matches!(&erreur, LymailleError::Config(message) if message == "host binding without a host"),
            "échec fermé attendu : {erreur:?}"
        );
        assert_eq!(spy.montes(), Vec::<String>::new());
    }

    /// Scenario « un rôle qui porte le nom d'un module déjà accordé est refusé » : `resources`
    /// puis `todo`, chacun lié à un serveur valide et présent dans `taken` : `Config` fixe,
    /// l'hôte n'est jamais consulté, aucun connecteur créé.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_role_qui_porte_le_nom_dun_module_deja_accorde_est_refuse() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        inserer_serveur(&db, "res", "none", None).await;
        inserer_serveur(&db, "tod", "none", None).await;
        let host = ScriptedHost::new(|_| Ok(McpDecision::Denied));
        let shared: SharedHost = host.clone();
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };
        let taken = ["resources", "todo"];

        for (role, server) in [("resources", "res"), ("todo", "tod")] {
            let erreur =
                echec_de(mount_role(&deps, &alice, "G_prod", role, Some(server), None, &taken, env()).await);
            assert!(
                matches!(&erreur, LymailleError::Config(message)
                    if *message == format!("mcp role name collides with a module: {role}")),
                "collision attendue pour {role} : {erreur:?}"
            );
        }
        assert_eq!(host.appels(), 0, "l'hôte ne doit jamais être consulté");
        assert!(spy.montes().is_empty(), "aucun connecteur ne doit être créé");
    }

    /// Scenario « la source de notifications partage le connecteur du module » (2026-12-07) :
    /// l'espion n'est créé qu'**une** fois (le module et la source partagent le connecteur),
    /// `source.try_next()` rend la notification puis `None`, sans appel intermédiaire d'outil.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_source_de_notifications_partage_le_connecteur_du_module() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let shared: SharedHost = ScriptedHost::new(|_| {
            Ok(McpDecision::Granted(grant(
                "https://sbx/mcp",
                "jeton-partage",
                None,
            )))
        });
        let spy = SpyFactory::default();
        spy.push(McpNotification::new(
            "srv-sandbox",
            "notifications/resources/updated",
            json!({"uri": "file:///sandbox"}),
        ));
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let monte = mount_role_watched(&deps, &alice, "G_prod", "sandbox", None, None, &[], env())
            .await
            .expect("le rôle pourvu par l'hôte est monté");

        assert_eq!(
            spy.montes(),
            vec!["https://sbx/mcp".to_string()],
            "l'espion n'est créé qu'une fois : module et source partagent le connecteur"
        );
        // Liaison hôte : la source est rendue (`Some`) — seul le jeton interactif la retire.
        let source = monte
            .source
            .expect("la source d'un rôle servi par l'hôte est rendue");
        let notification = source
            .try_next()
            .expect("la source rend la notification du connecteur");
        assert_eq!(
            notification.method(),
            "notifications/resources/updated",
            "c'est la notification poussée sur la file du connecteur"
        );
        assert!(
            source.try_next().is_none(),
            "puis la source rend None, sans appel intermédiaire d'outil"
        );
        // Le module rendu est bien le module accordé : enregistré sous le nom du rôle, son outil
        // s'appelle à travers le même connecteur.
        let mut moteur = rhai::Engine::new();
        let _enregistre = moteur.register_static_module("sandbox", Arc::new(monte.module));
        let _pong = moteur
            .eval::<rhai::Dynamic>("sandbox::ping(#{})")
            .expect("le module accordé appelle son outil");
    }

    /// Scenario « `mount_role_watched` refuse comme `mount_role` » (2026-12-07) : un rôle refusé
    /// par l'hôte rend `Forbidden("mcp server unavailable")` sans créer de connecteur ; une
    /// collision de nom rend `Config` sans consulter l'hôte. La collision est vérifiée la première :
    /// le compteur de l'hôte doit rester à zéro (la garde répond avant toute résolution).
    #[tokio::test(flavor = "multi_thread")]
    async fn mount_role_watched_refuse_comme_mount_role() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let bob = compte(&db, "bob").await;
        inserer_serveur(&db, "res", "none", None).await;
        let host = ScriptedHost::new(|_| Ok(McpDecision::Denied));
        let shared: SharedHost = host.clone();
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        // Collision de nom : la garde répond avant toute résolution — l'hôte n'est pas consulté
        // et aucun connecteur n'est créé.
        let erreur = echec_de(
            mount_role_watched(
                &deps,
                &alice,
                "G_prod",
                "resources",
                Some("res"),
                None,
                &["resources"],
                env(),
            )
            .await,
        );
        assert!(
            matches!(&erreur, LymailleError::Config(message)
                if *message == "mcp role name collides with a module: resources"),
            "collision attendue : {erreur:?}"
        );
        assert_eq!(host.appels(), 0, "l'hôte ne doit jamais être consulté");
        assert!(spy.montes().is_empty(), "aucun connecteur pour une collision");

        // Rôle refusé par l'hôte : le refus de mount_role, sans connecteur.
        let erreur =
            echec_de(mount_role_watched(&deps, &bob, "G_prod", "sandbox", None, None, &[], env()).await);
        assert!(
            matches!(&erreur, LymailleError::Forbidden(message) if message == "mcp server unavailable"),
            "refus attendu : {erreur:?}"
        );
        assert!(spy.montes().is_empty(), "aucun connecteur pour un rôle refusé");
    }

    /// Scenario « la source ne révèle rien dans son Debug » (2026-12-07) : construite sur un rôle
    /// servi par l'hôte pour le sujet `alice` et le jeton `s3cr3t-token`, son `Debug` ne montre ni
    /// `alice`, ni le jeton, ni l'URL du serveur. La source est celle que `mount_role_watched`
    /// construit — un `ConnectorSource` sur le connecteur du rôle — assemblée ici par la même voie
    /// (résolution de la liaison, connecteur), le `Debug` de la source stockée étant celui de
    /// `ConnectorSource`.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_source_ne_revele_rien_dans_son_debug() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let shared: SharedHost = ScriptedHost::new(|_| {
            Ok(McpDecision::Granted(grant(
                "https://confidentiel.example/mcp",
                "s3cr3t-token",
                None,
            )))
        });
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let binding = resolve_role(
            deps.host.map(|host| &**host),
            deps.db,
            &alice,
            "s-mount",
            "G_prod",
            "sandbox",
            None,
        )
        .await
        .expect("la liaison du rôle servi par l'hôte est résolue");
        let (connecteur, _porte) = connector_for(&deps, &alice, "G_prod", "sandbox", binding, None)
            .await
            .expect("le connecteur du rôle est construit");
        let source = ConnectorSource(connecteur);

        let debug = format!("{source:?}");
        assert!(
            !debug.contains("alice"),
            "le sujet ne figure pas dans le Debug : {debug}"
        );
        assert!(
            !debug.contains("s3cr3t-token"),
            "le jeton ne figure pas dans le Debug : {debug}"
        );
        assert!(
            !debug.contains("confidentiel.example") && !debug.contains("https://"),
            "l'URL du serveur ne figure pas dans le Debug : {debug}"
        );
    }

    /// Scenario « un connecteur monté est déjà ouvert » (2026-12-07) : quand `mount_role_watched`
    /// rend `Ok`, le connecteur a déjà listé ses outils (`mcp_module`) ; une notification émise
    /// **ensuite** par le serveur est lue par `source.try_next()` sans autre appel (pas de nouveau
    /// listage). Verrou : `mcp_module` liste déjà au montage, aucun code de production supplémentaire
    /// ne est nécessaire.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_connecteur_monte_est_deja_ouvert() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        let shared: SharedHost =
            ScriptedHost::new(|_| Ok(McpDecision::Granted(grant("https://sbx/mcp", "jeton", None))));
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let deps = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&shared),
            mcp: &spy,
            session: "s-mount",
        };

        let monte = mount_role_watched(&deps, &alice, "G_prod", "sandbox", None, None, &[], env())
            .await
            .expect("le rôle est monté");

        assert!(
            spy.listages() >= 1,
            "le connecteur a listé ses outils au montage : {}",
            spy.listages()
        );
        let listages_avant = spy.listages();

        // Le serveur émet une notification après le montage.
        spy.push(McpNotification::new(
            "srv-sbx",
            "notifications/resources/updated",
            json!({}),
        ));
        // Liaison hôte : la source est rendue (`Some`).
        let source = monte
            .source
            .expect("la source d'un rôle servi par l'hôte est rendue");
        let notification = source.try_next().expect("la notification émise ensuite est lue");
        assert_eq!(
            notification.method(),
            "notifications/resources/updated",
            "c'est la notification émise après le montage"
        );
        assert_eq!(
            spy.listages(),
            listages_avant,
            "lire la notification ne déclenche aucun autre appel"
        );
    }

    /// Scenario « un rôle forward au jeton interactif n'a pas de source » (amendement du
    /// 2026-12-07, DSD `DEC-6` amendé, `DEC-8` (d)) : `forward` monté avec le jeton interactif →
    /// `source: None` (le module est accordé) ; `static` → `Some` ; `forward` au jeton émis par
    /// l'hôte, sans jeton interactif → `Some`.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_role_forward_au_jeton_interactif_na_pas_de_source() {
        let db = db_migre().await;
        let alice = compte(&db, "alice").await;
        inserer_serveur(&db, "fwd2", "forward", None).await;
        inserer_serveur(&db, "stat2", "static", Some("REF_STAT2")).await;
        let spy = SpyFactory::default();
        let secrets: Arc<dyn SecretResolver> = Arc::new(FixedSecret);
        let jeton = Zeroizing::new("s3cr3t-token".to_owned());
        let sans_hote = MountDeps {
            db: &db,
            secrets: &secrets,
            host: None,
            mcp: &spy,
            session: "s-mount",
        };

        // `forward` avec le jeton interactif : le module est accordé, mais aucune source — le
        // connecteur porteur du jeton de l'utilisateur n'est jamais gardé.
        let monte = mount_role_watched(
            &sans_hote,
            &alice,
            "G_prod",
            "fwd2",
            Some("fwd2"),
            Some(&jeton),
            &[],
            env(),
        )
        .await
        .expect("le rôle forward est monté avec le jeton du tour");
        assert!(
            monte.source.is_none(),
            "le connecteur porteur du jeton interactif n'a pas de source"
        );
        // Le module accordé reste appelable : le connecteur vit dans le module.
        let mut moteur = rhai::Engine::new();
        let _enregistre = moteur.register_static_module("fwd2", Arc::new(monte.module));
        let _pong = moteur
            .eval::<rhai::Dynamic>("fwd2::ping(#{})")
            .expect("le module accordé appelle son outil");

        // `static` : la source est rendue.
        let monte_stat = mount_role_watched(
            &sans_hote,
            &alice,
            "G_prod",
            "stat2",
            Some("stat2"),
            None,
            &[],
            env(),
        )
        .await
        .expect("le serveur static est monté");
        assert!(
            monte_stat.source.is_some(),
            "le rôle static garde sa source, quel que soit le jeton interactif"
        );

        // `forward` au jeton émis par l'hôte, sans jeton interactif : la source est rendue.
        let avec_jeton: SharedHost = Arc::new(HoteForward {
            rendu: Ok(Some("jeton-hote".to_owned())),
        });
        let deps_hote = MountDeps {
            db: &db,
            secrets: &secrets,
            host: Some(&avec_jeton),
            mcp: &spy,
            session: "s-mount",
        };
        let monte_hote = mount_role_watched(
            &deps_hote,
            &alice,
            "G_prod",
            "fwd2",
            Some("fwd2"),
            None,
            &[],
            env(),
        )
        .await
        .expect("le rôle forward au jeton de l'hôte est monté");
        assert!(
            monte_hote.source.is_some(),
            "le jeton émis par l'hôte (décision de l'hôte, `DEC-5` (e)) garde la source"
        );
    }

    /// Connecteur espion des images d'outils (Scenario « les images traversent le connecteur ») :
    /// il rend la valeur posée à sa construction, et les images rendues **apart** de la valeur.
    struct ImageSpyConnector {
        valeur: serde_json::Value,
        images: Vec<ImageData>,
    }

    impl McpLister for ImageSpyConnector {
        fn list_tools(&self) -> impl Future<Output = Result<Vec<McpTool>, McpError>> + Send {
            std::future::ready(Ok(vec![McpTool::new(
                "shot",
                "la capture",
                json!({"type": "object"}),
            )]))
        }
    }

    impl McpConnector for ImageSpyConnector {
        fn call_tool(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> impl Future<Output = Result<serde_json::Value, McpError>> + Send {
            std::future::ready(Ok(self.valeur.clone()))
        }

        fn reconnect(&self) -> impl Future<Output = ()> + Send {
            std::future::ready(())
        }

        fn call_tool_with_images(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> impl Future<Output = Result<(serde_json::Value, Vec<ImageData>), McpError>> + Send {
            std::future::ready(Ok((self.valeur.clone(), self.images.clone())))
        }
    }

    /// Scenario « les images traversent le connecteur » : un connecteur monté derrière
    /// `DynConnector` dont `call_tool_with_images` rend une image, puis une réponse de 3 Mio ;
    /// l'image est rendue à travers l'adaptateur objet, la réponse de 3 Mio arrive intacte, et la
    /// configuration des connecteurs montés porte 6 Mio (`max_response_bytes`), la borne d'une
    /// image de 4 Mio rendue en base64.
    #[tokio::test]
    async fn les_images_traversent_le_connecteur() {
        let octets: Vec<u8> = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]
            .iter()
            .copied()
            .chain(b"une capture".iter().copied())
            .collect();
        let connecteur = DynConnector(Arc::new(ImageSpyConnector {
            valeur: json!({"pong": true}),
            images: vec![ImageData::new(ImageMediaType::Png, octets.clone())],
        }));
        let (valeur, images) = connecteur
            .call_tool_with_images("shot", &json!({}))
            .await
            .expect("l'appel d'outil traverse l'adaptateur objet");
        assert_eq!(
            valeur,
            json!({"pong": true}),
            "la valeur rendue est celle du serveur"
        );
        assert_eq!(
            images.len(),
            1,
            "l'image rendue traverse `DynConnector`, apart de la valeur"
        );
        assert_eq!(images[0].media_type(), ImageMediaType::Png);
        assert_eq!(
            images[0].bytes(),
            &octets[..],
            "les octets de l'image sont intacts à travers l'adaptateur"
        );

        // Une réponse de 3 Mio traverse également l'adaptateur : la valeur arrive intacte.
        let grosse = "x".repeat(3 * 1024 * 1024);
        let connecteur_gros = DynConnector(Arc::new(ImageSpyConnector {
            valeur: json!(grosse),
            images: Vec::new(),
        }));
        let (valeur_grosse, images_grosses) = connecteur_gros
            .call_tool_with_images("shot", &json!({}))
            .await
            .expect("la réponse de 3 Mio traverse le connecteur");
        assert_eq!(valeur_grosse, json!(grosse), "la réponse de 3 Mio arrive intacte");
        assert!(
            images_grosses.is_empty(),
            "aucune image n'est rendue avec cette réponse"
        );

        // La configuration des connecteurs montés accepte la réponse de 3 Mio : le plafond porte
        // 6 Mio (6 * 1024 * 1024 = 6 291 456), au-delà du défaut d'amont (1 Mio) qui la rejeterait.
        let config = client_config(
            "https://sbx/mcp",
            DEFAULT_REQUEST_TIMEOUT,
            DEFAULT_CONNECT_TIMEOUT,
        );
        assert!(
            format!("{config:?}").contains("max_response_bytes: 6291456"),
            "la configuration des connecteurs montés porte 6 Mio de réponse : {config:?}"
        );
    }
}
