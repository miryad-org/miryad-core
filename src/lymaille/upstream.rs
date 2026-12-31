//! Modules amont relayés par `lymaille` (`src/lymaille/upstream.sdd`) : `miryad-connectors`
//! depuis 0.14.0 pour `prometheus` et `loki`, `vynil-core` pour `diag`.
//!
//! `lymaille` expose sous feature quatre modules qui ne sont pas des `HostModule` : `prometheus`
//! et `loki` (connecteurs de lecture de `miryad-connectors`, chacun sur un
//! `miryad_connectors::query_client::QueryClient` que l'**application** construit et configure —
//! URL, jeton — jamais ici), `diag` (lecture de l'API de diagnostic des instances vynil, sur un
//! `vynil_core::diag::DiagClient` portant une identité Kubernetes : le RBAC de l'apiserver ne
//! distingue pas les utilisateurs, la politique `HostAccess` de l'hôte est la seule barrière de ce
//! côté de miryad) et `feeds` (récupération de flux, enregistré au registre `Capabilities` par
//! `Capabilities::compiled()` dès que sa feature est compilée). Ce fichier ne fait que mémoriser
//! les clients fournis au montage, les enregistrer au registre `Capabilities` d'une session
//! (`apply`), nommer les modules amont réservés aux admins selon la politique choisie par l'hôte
//! (`reserved_names`, DSD `miryad-core/lymaille#DEC-34`) et rendre à un script le module et la
//! politique du client fourni (`script_module`, amendement 2026-12-16, DSD `dashboards#DEC-7`).
//!
//! Ordre d'enregistrement (contrat pour les consommateurs) : `Capabilities::compiled()`, puis
//! `apply`, **puis** `resources` et les modules d'hôte — un `HostModule` de l'hôte nommé
//! `prometheus`, `loki`, `diag` ou `feeds` échoue donc en « host module name invalid or taken »
//! (échec fermé) au lieu de remplacer silencieusement le module amont. Aucune logique de requête,
//! de pagination ni de rendu : tout est dans `miryad-connectors` et `vynil-core`.

use std::fmt;

use ::lymaille::Capabilities;

// Sans aucune des sous-features, aucun champ ni méthode ne référence `HostAccess` :
// l'import porte le même `any` que les champs de la struct.
#[cfg(any(
    feature = "prometheus",
    feature = "loki",
    feature = "diag",
    feature = "lymaille-feeds"
))]
use crate::lymaille::host_module::HostAccess;

/// Les modules amont `prometheus`, `loki` (`miryad-connectors`), `diag` (`vynil-core`) et `feeds`
/// relayés par `lymaille` : les clients fournis au montage par l'application et la politique de
/// `feeds`. `Default` ne porte aucun client : une application qui n'en fournit pas ne change en
/// rien (`apply` rend le registre inchangé, `reserved_names()` est vide). `Debug` est manuel : il
/// ne montre que les noms des modules présents et leur politique, jamais l'URL ni le jeton d'un
/// client.
#[derive(Clone, Default)]
pub struct UpstreamModules {
    /// Client `prometheus` et politique de l'hôte (feature `prometheus`).
    #[cfg(feature = "prometheus")]
    prometheus: Option<(miryad_connectors::query_client::QueryClient, HostAccess)>,
    /// Client `loki` et politique de l'hôte (feature `loki`).
    #[cfg(feature = "loki")]
    loki: Option<(miryad_connectors::query_client::QueryClient, HostAccess)>,
    /// Client `diag` et politique de l'hôte (feature `diag`) : le client porte une identité
    /// Kubernetes unique pour l'application, la politique est la seule barrière de ce côté de
    /// miryad (amendement 2026-12-16, DSD `miryad-core/lymaille#DEC-38`).
    #[cfg(feature = "diag")]
    diag: Option<(vynil_core::diag::DiagClient, HostAccess)>,
    /// Politique de `feeds` ; `None` est le défaut `AdminOnly` (feature `lymaille-feeds`).
    #[cfg(feature = "lymaille-feeds")]
    feeds_access: Option<HostAccess>,
}

impl UpstreamModules {
    /// Relie le module `prometheus` sur `client`, un [`miryad_connectors::query_client::QueryClient`]
    /// que l'application a construit et configuré (URL, jeton) ; rien n'est lu du processus.
    /// `access` est la politique de l'hôte — paramètre **obligatoire** : aucun défaut implicite
    /// pour des données d'exploitation. Un second appel du même constructeur **remplace** le
    /// premier, sans erreur (comme `lymaille`).
    #[cfg(feature = "prometheus")]
    #[must_use]
    pub fn with_prometheus(
        mut self,
        client: miryad_connectors::query_client::QueryClient,
        access: HostAccess,
    ) -> Self {
        self.prometheus = Some((client, access));
        self
    }

    /// Relie le module `loki` sur `client`, un [`miryad_connectors::query_client::QueryClient`] que
    /// l'application a construit et configuré (URL, jeton) ; rien n'est lu du processus.
    /// `access` est la politique de l'hôte — paramètre **obligatoire** : aucun défaut implicite
    /// pour des données d'exploitation. Un second appel du même constructeur **remplace** le
    /// premier, sans erreur (comme `lymaille`).
    #[cfg(feature = "loki")]
    #[must_use]
    pub fn with_loki(
        mut self,
        client: miryad_connectors::query_client::QueryClient,
        access: HostAccess,
    ) -> Self {
        self.loki = Some((client, access));
        self
    }

    /// Relie le module `diag` sur `client`, un [`vynil_core::diag::DiagClient`] que l'application
    /// a construit et configuré (identité Kubernetes comprise) ; rien n'est lu du processus.
    /// `access` est la politique de l'hôte — paramètre **obligatoire** : le RBAC de l'apiserver
    /// ne distingue pas les utilisateurs (le client porte une identité unique pour l'application),
    /// la politique est la seule barrière de ce côté de miryad. Un second appel du même
    /// constructeur **remplace** le premier, sans erreur (comme `lymaille`).
    #[cfg(feature = "diag")]
    #[must_use]
    pub fn with_diag(mut self, client: vynil_core::diag::DiagClient, access: HostAccess) -> Self {
        self.diag = Some((client, access));
        self
    }

    /// Règle la politique de `feeds` (feature `lymaille-feeds`). Le défaut est `AdminOnly` :
    /// `feeds` fait récupérer par le serveur des URL fournies par un script.
    #[cfg(feature = "lymaille-feeds")]
    #[must_use]
    pub fn with_feeds_access(mut self, access: HostAccess) -> Self {
        self.feeds_access = Some(access);
        self
    }

    /// Enregistre les clients présents au registre `Capabilities` d'une session : pour chaque
    /// client présent, le module amont correspondant (les politiques sont lues par
    /// [`Self::reserved_names`]). Pure : ne touche à rien d'autre — `feeds` est déjà au registre
    /// par [`Capabilities::compiled`] quand sa feature est compilée. Sans client, rend le
    /// registre inchangé.
    ///
    /// Ordre d'enregistrement (contrat pour les consommateurs) : `Capabilities::compiled()`,
    /// puis `apply`, puis `resources` et les modules d'hôte.
    #[cfg_attr(
        not(any(feature = "prometheus", feature = "loki", feature = "diag")),
        allow(clippy::unused_self)
    )] // ./upstream.sdd `Must` : sans aucune des trois features client, `apply` est l'identité — `self` n'a rien à lire.
    pub(crate) fn apply(&self, capabilities: Capabilities) -> Capabilities {
        // Ombres successives plutôt qu'un `mut` : sans aucune sous-feature le corps est
        // l'identité, et un `mut` jamais muté avertirait sous `lymaille` seul.
        #[cfg(feature = "prometheus")]
        let capabilities = if let Some((client, _)) = self.prometheus.as_ref() {
            capabilities.with_prometheus(client.clone())
        } else {
            capabilities
        };
        #[cfg(feature = "loki")]
        let capabilities = if let Some((client, _)) = self.loki.as_ref() {
            capabilities.with_loki(client.clone())
        } else {
            capabilities
        };
        #[cfg(feature = "diag")]
        let capabilities = if let Some((client, _)) = self.diag.as_ref() {
            capabilities.with_diag(client.clone())
        } else {
            capabilities
        };
        capabilities
    }

    /// Les noms des modules amont dont la politique vaut [`HostAccess::AdminOnly`], dans l'ordre
    /// `diag`, `feeds`, `loki`, `prometheus`, sans doublon. Lue par l'assemblage pour augmenter la
    /// liste réservée de `check_grants`, comme `HostModules::admin_only_names()`.
    #[cfg(not(any(
        feature = "prometheus",
        feature = "loki",
        feature = "diag",
        feature = "lymaille-feeds"
    )))]
    #[allow(clippy::unused_self)] // ./upstream.sdd `Must` : cette variante n'existe que sans aucune des quatre sous-features — la liste est vide, `self` n'a rien à lire.
    pub(crate) fn reserved_names(&self) -> Vec<&'static str> {
        // Sans aucune des quatre sous-features, la liste réservée est vide (identité de la
        // spec : « les consommateurs compilent identiquement sur toutes les combinaisons »).
        Vec::new()
    }

    /// Les noms des modules amont dont la politique vaut [`HostAccess::AdminOnly`], dans l'ordre
    /// `diag`, `feeds`, `loki`, `prometheus`, sans doublon. Lue par l'assemblage pour augmenter la
    /// liste réservée de `check_grants`, comme `HostModules::admin_only_names()`.
    #[cfg(any(
        feature = "prometheus",
        feature = "loki",
        feature = "diag",
        feature = "lymaille-feeds"
    ))]
    pub(crate) fn reserved_names(&self) -> Vec<&'static str> {
        let mut names: Vec<&'static str> = Vec::new();
        #[cfg(feature = "diag")]
        if self
            .diag
            .as_ref()
            .is_some_and(|(_, access)| *access == HostAccess::AdminOnly)
        {
            names.push("diag");
        }
        #[cfg(feature = "lymaille-feeds")]
        if self.feeds_access.unwrap_or(HostAccess::AdminOnly) == HostAccess::AdminOnly {
            names.push("feeds");
        }
        #[cfg(feature = "loki")]
        if self
            .loki
            .as_ref()
            .is_some_and(|(_, access)| *access == HostAccess::AdminOnly)
        {
            names.push("loki");
        }
        #[cfg(feature = "prometheus")]
        if self
            .prometheus
            .as_ref()
            .is_some_and(|(_, access)| *access == HostAccess::AdminOnly)
        {
            names.push("prometheus");
        }
        names
    }

    /// Le module Rhai et la politique de l'hôte pour un nom d'amont scripté (amendement
    /// 2026-12-16, DSD `dashboards#DEC-7`) : `prometheus`, `loki` ou `diag`, sur le client fourni
    /// au montage par l'application ; `None` sinon — sans client, ou pour un nom hors de ces
    /// trois (`feeds` compris, dont la politique ne se mate pas en module). Pure : ne construit
    /// que le module de l'amont sur le client déjà fourni, aucune requête, aucune configuration
    /// lue du processus.
    #[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
    pub(crate) fn script_module(&self, name: &str) -> Option<(rhai::Module, HostAccess)> {
        #[cfg(feature = "prometheus")]
        if name == "prometheus" {
            return self.prometheus.as_ref().map(|(client, access)| {
                (
                    miryad_connectors::prometheus::prometheus_module(client.clone()),
                    *access,
                )
            });
        }
        #[cfg(feature = "loki")]
        if name == "loki" {
            return self
                .loki
                .as_ref()
                .map(|(client, access)| (miryad_connectors::loki::loki_module(client.clone()), *access));
        }
        #[cfg(feature = "diag")]
        if name == "diag" {
            return self
                .diag
                .as_ref()
                .map(|(client, access)| (vynil_core::diag::diag_module(client.clone()), *access));
        }
        None
    }
}

/// `Debug` manuel : seulement les noms des modules présents et leur politique — le `Debug` d'un
/// `QueryClient` imprimerait son `base_url`, le client n'est donc jamais formaté.
#[cfg(not(any(
    feature = "prometheus",
    feature = "loki",
    feature = "diag",
    feature = "lymaille-feeds"
)))]
impl fmt::Debug for UpstreamModules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Sans aucune sous-feature, la struct ne porte rien à montrer.
        f.debug_struct("UpstreamModules").finish()
    }
}

/// `Debug` manuel : seulement les noms des modules présents et leur politique — le `Debug` d'un
/// `QueryClient` imprimerait son `base_url` comme le `Debug` d'un `DiagClient` montre sa
/// configuration, les clients ne sont donc jamais formatés.
#[cfg(any(
    feature = "prometheus",
    feature = "loki",
    feature = "diag",
    feature = "lymaille-feeds"
))]
impl fmt::Debug for UpstreamModules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("UpstreamModules");
        #[cfg(feature = "diag")]
        if let Some((_, access)) = self.diag.as_ref() {
            shown.field("diag", access);
        }
        #[cfg(feature = "lymaille-feeds")]
        {
            shown.field("feeds", &self.feeds_access.unwrap_or(HostAccess::AdminOnly));
        }
        #[cfg(feature = "loki")]
        if let Some((_, access)) = self.loki.as_ref() {
            shown.field("loki", access);
        }
        #[cfg(feature = "prometheus")]
        if let Some((_, access)) = self.prometheus.as_ref() {
            shown.field("prometheus", access);
        }
        shown.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::UpstreamModules;
    // Même `any` que les champs de la struct : sans sous-feature, aucun test ne nomme `HostAccess`.
    #[cfg(any(
        feature = "prometheus",
        feature = "loki",
        feature = "diag",
        feature = "lymaille-feeds"
    ))]
    use crate::lymaille::host_module::HostAccess;
    use ::lymaille::Capabilities;

    /// Un `miryad_connectors::query_client::QueryClient` de style hôte : URL et jeton porteur, rien de
    /// lu du processus, aucune connexion (le client ne fait que valider sa configuration) — même
    /// construction que les tests de `lymaille` (`src/scratchpad/capabilities.rs`).
    #[cfg(any(feature = "prometheus", feature = "loki"))]
    fn query_client(base_url: &str, token: &str) -> miryad_connectors::query_client::QueryClient {
        use miryad_connectors::query_client::{QueryAuth, QueryClient, QueryClientConfig};
        let config = QueryClientConfig {
            base_url: base_url.to_owned(),
            auth: QueryAuth::Bearer(token.to_owned()),
            ..Default::default()
        };
        QueryClient::new(config).expect("a valid host configuration")
    }

    /// Un `vynil_core::diag::DiagClient` sans réseau : URL et jeton porteur, aucune requête —
    /// `bearer_client` ne valide que la configuration et construit le `kube::Client`, il exige
    /// un runtime tokio courant (d'où `#[tokio::test]` sur les consommateurs). Construction
    /// prescrite par les `Tasks` de ./upstream.sdd (amendement 2026-12-16, DSD
    /// `miryad-core/lymaille#DEC-38`).
    #[cfg(feature = "diag")]
    fn diag_client(base_url: &str, token: &str) -> vynil_core::diag::DiagClient {
        use vynil_core::diag::{DiagClient, DiagConfig, bearer_client};
        let config = kube::Config::new(base_url.parse().expect("a syntactically valid URI"));
        DiagClient::new(
            bearer_client(&config, token).expect("a bearer client over the fixture configuration"),
            DiagConfig::default(),
        )
    }

    /// Scenario « sans client ni politique, rien ne change » : `Default` ne porte aucun client —
    /// `apply` rend le registre inchangé (mêmes noms) et `reserved_names()` ne contient ni
    /// `prometheus` ni `loki`.
    #[test]
    fn sans_client_ni_politique_rien_ne_change() {
        let upstream = UpstreamModules::default();
        let registry = Capabilities::compiled();
        let applied = upstream.apply(registry.clone());
        let names: Vec<&str> = registry.modules().map(|(name, _)| name).collect();
        let applied_names: Vec<&str> = applied.modules().map(|(name, _)| name).collect();
        assert_eq!(names, applied_names, "le registre est identique (mêmes noms)");
        let reserved = upstream.reserved_names();
        assert!(
            !reserved.contains(&"prometheus") && !reserved.contains(&"loki"),
            "reserved_names() ne contient ni prometheus ni loki : {reserved:?}"
        );
    }

    /// Scenario « un client prometheus entre au registre sous la politique de l'hôte » : le
    /// registre contient le module `prometheus` et, sous [`HostAccess::Authenticated`],
    /// `reserved_names()` ne le contient pas.
    #[cfg(feature = "prometheus")]
    #[test]
    fn un_client_prometheus_entre_au_registre_sous_la_politique_de_lhote() {
        let upstream = UpstreamModules::default().with_prometheus(
            query_client("https://prom.example", "token"),
            HostAccess::Authenticated,
        );
        let applied = upstream.apply(Capabilities::compiled());
        assert!(
            applied.get("prometheus").is_some(),
            "le registre contient le module prometheus"
        );
        assert!(
            !upstream.reserved_names().contains(&"prometheus"),
            "la politique Authenticated ne réserve pas prometheus"
        );
    }

    /// Scenario « prometheus `AdminOnly` est réservé » : la liste contient `"prometheus"`
    /// (politique [`HostAccess::AdminOnly`]).
    #[cfg(feature = "prometheus")]
    #[test]
    fn prometheus_admin_only_est_reserve() {
        let upstream = UpstreamModules::default().with_prometheus(
            query_client("https://prom.example", "token"),
            HostAccess::AdminOnly,
        );
        let reserved = upstream.reserved_names();
        assert!(
            reserved.contains(&"prometheus"),
            "la liste contient prometheus : {reserved:?}"
        );
    }

    /// Scenario « loki suit la même règle » : le registre contient `loki` dans les deux cas,
    /// `reserved_names()` ne le contient que sous [`HostAccess::AdminOnly`].
    #[cfg(feature = "loki")]
    #[test]
    fn loki_suit_la_meme_regle() {
        let admin = UpstreamModules::default().with_loki(
            query_client("https://loki-admin.example", "token-a"),
            HostAccess::AdminOnly,
        );
        let auth = UpstreamModules::default().with_loki(
            query_client("https://loki.example", "token-b"),
            HostAccess::Authenticated,
        );
        for upstream in [&admin, &auth] {
            assert!(
                upstream.apply(Capabilities::compiled()).get("loki").is_some(),
                "le registre contient loki dans les deux cas"
            );
        }
        assert!(
            admin.reserved_names().contains(&"loki"),
            "AdminOnly réserve loki : {:?}",
            admin.reserved_names()
        );
        assert!(
            !auth.reserved_names().contains(&"loki"),
            "Authenticated ne réserve pas loki : {:?}",
            auth.reserved_names()
        );
    }

    /// Scenario « feeds est `AdminOnly` par défaut et reste réglable » (feature `lymaille-feeds`).
    #[cfg(feature = "lymaille-feeds")]
    #[test]
    fn feeds_admin_only_par_defaut_et_reglable() {
        let by_default = UpstreamModules::default();
        let adjusted = by_default.clone().with_feeds_access(HostAccess::Authenticated);
        assert!(
            by_default.reserved_names().contains(&"feeds"),
            "la politique par défaut est AdminOnly : feeds réservé"
        );
        assert!(
            !adjusted.reserved_names().contains(&"feeds"),
            "la politique réglée sur Authenticated ne réserve pas feeds"
        );
    }

    /// Scenario « un second appel remplace le premier » : le registre ne porte qu'un module
    /// `prometheus` (celui du second client, sans erreur) et `reserved_names()` ne le contient
    /// pas — la politique retenue est celle du second appel.
    #[cfg(feature = "prometheus")]
    #[test]
    fn un_second_appel_remplace_le_premier() {
        let client_a = query_client("https://prom-a.example", "token-a");
        let client_b = query_client("https://prom-b.example", "token-b");
        let upstream = UpstreamModules::default()
            .with_prometheus(client_a.clone(), HostAccess::AdminOnly)
            .with_prometheus(client_b.clone(), HostAccess::Authenticated);
        let applied = upstream.apply(Capabilities::compiled());
        assert_eq!(
            applied
                .modules()
                .filter(|(name, _)| *name == "prometheus")
                .count(),
            1,
            "le registre ne porte qu'un module prometheus, sans erreur"
        );
        assert!(
            !upstream.reserved_names().contains(&"prometheus"),
            "la politique retenue est celle du second appel (Authenticated)"
        );
        // Le module gardé est celui du second client : pointeur distinct d'un registre construit
        // avec le premier seul (même contrôle que les tests du registre `lymaille`).
        let only_a = UpstreamModules::default()
            .with_prometheus(client_a, HostAccess::AdminOnly)
            .apply(Capabilities::compiled());
        assert_ne!(
            rhai::Shared::as_ptr(applied.get("prometheus").expect("un module prometheus")),
            rhai::Shared::as_ptr(only_a.get("prometheus").expect("un module prometheus")),
            "le module gardé est celui de client_b"
        );
    }

    /// Scenario « le Debug ne révèle ni URL ni jeton » : le texte contient `prometheus` et la
    /// politique, mais ni l'URL ni le jeton du client.
    #[cfg(feature = "prometheus")]
    #[test]
    fn le_debug_ne_revele_ni_url_ni_jeton() {
        let upstream = UpstreamModules::default().with_prometheus(
            query_client("https://prom.interne.example", "s3cr3t-token"),
            HostAccess::AdminOnly,
        );
        let shown = format!("{upstream:?}");
        assert!(
            shown.contains("prometheus") && shown.contains("AdminOnly"),
            "le texte contient le nom du module et sa politique : {shown}"
        );
        assert!(
            !shown.contains("prom.interne.example") && !shown.contains("s3cr3t-token"),
            "ni l'URL ni le jeton ne fuient : {shown}"
        );
    }

    /// Scenario « un client diag entre au registre sous la politique de l'hôte » (features
    /// `diag` et `lymaille`) : le registre contient le module `diag` et, sous
    /// [`HostAccess::Authenticated`], `reserved_names()` ne le contient pas.
    #[cfg(feature = "diag")]
    #[tokio::test]
    async fn un_client_diag_entre_au_registre_sous_la_politique_de_lhote() {
        let upstream = UpstreamModules::default().with_diag(
            diag_client("http://apiserver.example", "token"),
            HostAccess::Authenticated,
        );
        let applied = upstream.apply(Capabilities::compiled());
        assert!(
            applied.get("diag").is_some(),
            "le registre contient le module diag"
        );
        assert!(
            !upstream.reserved_names().contains(&"diag"),
            "la politique Authenticated ne réserve pas diag"
        );
    }

    /// Scenario « diag `AdminOnly` est réservé » (features `diag` et `lymaille`) : la liste
    /// contient `"diag"` (politique [`HostAccess::AdminOnly`]).
    #[cfg(feature = "diag")]
    #[tokio::test]
    async fn diag_admin_only_est_reserve() {
        let upstream = UpstreamModules::default().with_diag(
            diag_client("http://apiserver.example", "token"),
            HostAccess::AdminOnly,
        );
        let reserved = upstream.reserved_names();
        assert!(
            reserved.contains(&"diag"),
            "la liste contient diag : {reserved:?}"
        );
    }

    /// Scenario « le Debug ne révèle ni URL ni jeton du client diag » (features `diag` et
    /// `lymaille`) : le texte contient `diag` et la politique, mais ni l'URL ni le jeton.
    #[cfg(feature = "diag")]
    #[tokio::test]
    async fn le_debug_ne_revele_ni_url_ni_jeton_du_client_diag() {
        let upstream = UpstreamModules::default().with_diag(
            diag_client("http://apiserver.interne.example", "s3cr3t-token"),
            HostAccess::AdminOnly,
        );
        let shown = format!("{upstream:?}");
        assert!(
            shown.contains("diag") && shown.contains("AdminOnly"),
            "le texte contient le nom du module et sa politique : {shown}"
        );
        assert!(
            !shown.contains("apiserver.interne.example") && !shown.contains("s3cr3t-token"),
            "ni l'URL ni le jeton ne fuient : {shown}"
        );
    }

    /// Scenario « la liste réservée est triée et sans doublon » (amendement 2026-12-16 : les
    /// **quatre** modules fournis en `AdminOnly`, toutes sous-features compilées) — ordre
    /// `diag`, `feeds`, `loki`, `prometheus`, sans doublon.
    #[cfg(all(
        feature = "prometheus",
        feature = "loki",
        feature = "diag",
        feature = "lymaille-feeds"
    ))]
    #[tokio::test]
    async fn la_liste_reservee_est_triee_sans_doublon() {
        let upstream = UpstreamModules::default()
            .with_diag(
                diag_client("http://apiserver.example", "token-d"),
                HostAccess::AdminOnly,
            )
            .with_prometheus(
                query_client("https://prom.example", "token-p"),
                HostAccess::AdminOnly,
            )
            .with_loki(
                query_client("https://loki.example", "token-l"),
                HostAccess::AdminOnly,
            )
            .with_feeds_access(HostAccess::AdminOnly);
        assert_eq!(
            upstream.reserved_names(),
            ["diag", "feeds", "loki", "prometheus"],
            "ordre diag, feeds, loki, prometheus, sans doublon"
        );
    }

    /// `script_module` (amendement 2026-12-16, DSD `dashboards#DEC-7`) : le module et la
    /// politique du client fourni pour `prometheus`, `loki` ou `diag` ; `None` sinon — sans
    /// client, ou pour un nom hors de ces trois (`feeds` compris, dont la politique ne se
    /// mate pas en module).
    #[cfg(any(feature = "prometheus", feature = "loki", feature = "diag"))]
    #[tokio::test]
    async fn script_module_rend_le_module_et_la_politique_du_client_fourni() {
        // Sans client : aucun module pour aucun des trois noms, ni pour `feeds`.
        let empty = UpstreamModules::default();
        #[cfg(feature = "prometheus")]
        assert!(
            empty.script_module("prometheus").is_none(),
            "sans client, aucun module prometheus"
        );
        #[cfg(feature = "loki")]
        assert!(
            empty.script_module("loki").is_none(),
            "sans client, aucun module loki"
        );
        #[cfg(feature = "diag")]
        assert!(
            empty.script_module("diag").is_none(),
            "sans client, aucun module diag"
        );
        assert!(
            empty.script_module("feeds").is_none(),
            "feeds n'est jamais un module scripté, sa politique comprise"
        );

        // Avec le client fourni : le module de l'amont et la politique de l'hôte.
        #[cfg(feature = "prometheus")]
        {
            let upstream = UpstreamModules::default().with_prometheus(
                query_client("https://prom.example", "token-p"),
                HostAccess::AdminOnly,
            );
            let (module, access) = upstream
                .script_module("prometheus")
                .expect("un module prometheus sur le client fourni");
            assert_eq!(access, HostAccess::AdminOnly, "la politique de l'hôte");
            assert!(
                !module.is_empty(),
                "le module de miryad-connectors, pas un module vide"
            );
        }
        #[cfg(feature = "loki")]
        {
            let upstream = UpstreamModules::default().with_loki(
                query_client("https://loki.example", "token-l"),
                HostAccess::Authenticated,
            );
            let (module, access) = upstream
                .script_module("loki")
                .expect("un module loki sur le client fourni");
            assert_eq!(access, HostAccess::Authenticated, "la politique de l'hôte");
            assert!(
                !module.is_empty(),
                "le module de miryad-connectors, pas un module vide"
            );
        }
        #[cfg(feature = "diag")]
        {
            let upstream = UpstreamModules::default().with_diag(
                diag_client("http://apiserver.example", "token-d"),
                HostAccess::AdminOnly,
            );
            let (module, access) = upstream
                .script_module("diag")
                .expect("un module diag sur le client fourni");
            assert_eq!(access, HostAccess::AdminOnly, "la politique de l'hôte");
            assert!(!module.is_empty(), "le module de vynil-core, pas un module vide");
        }
    }
}
