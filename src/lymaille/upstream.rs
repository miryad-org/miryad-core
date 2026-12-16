//! Modules amont de `vynil-core` relayés par `lymaille` (`src/lymaille/upstream.sdd`).
//!
//! `lymaille` expose sous feature trois modules qui ne sont pas des `HostModule` : `prometheus`
//! et `loki` (connecteurs de lecture, chacun sur un `vynil_core::query_client::QueryClient` que
//! l'**application** construit et configure — URL, jeton — jamais ici) et `feeds`
//! (récupération de flux, enregistré au registre `Capabilities` par `Capabilities::compiled()`
//! dès que sa feature est compilée). Ce fichier ne fait que mémoriser les clients fournis au
//! montage, les enregistrer au registre `Capabilities` d'une session (`apply`) et nommer les
//! modules amont réservés aux admins selon la politique choisie par l'hôte
//! (`reserved_names`, DSD `miryad-core/lymaille#DEC-34`).
//!
//! Ordre d'enregistrement (contrat pour les consommateurs) : `Capabilities::compiled()`, puis
//! `apply`, **puis** `resources` et les modules d'hôte — un `HostModule` de l'hôte nommé
//! `prometheus`, `loki` ou `feeds` échoue donc en « host module name invalid or taken » (échec
//! fermé) au lieu de remplacer silencieusement le module amont. Aucune logique de requête, de
//! pagination ni de rendu : tout est dans `vynil-core`.

use std::fmt;

use ::lymaille::Capabilities;

// Sans aucune des trois sous-features, aucun champ ni méthode ne référence `HostAccess` :
// l'import porte le même `any` que les champs de la struct.
#[cfg(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds"))]
use crate::lymaille::host_module::HostAccess;

/// Les modules amont `prometheus`, `loki` et `feeds` de `vynil-core` relayés par `lymaille` : les
/// clients fournis au montage par l'application et la politique de `feeds`. `Default` ne porte
/// aucun client : une application qui n'en fournit pas ne change en rien (`apply` rend le registre
/// inchangé, `reserved_names()` est vide). `Debug` est manuel : il ne montre que les noms des
/// modules présents et leur politique, jamais l'URL ni le jeton d'un client.
#[derive(Clone, Default)]
pub struct UpstreamModules {
    /// Client `prometheus` et politique de l'hôte (feature `prometheus`).
    #[cfg(feature = "prometheus")]
    prometheus: Option<(vynil_core::query_client::QueryClient, HostAccess)>,
    /// Client `loki` et politique de l'hôte (feature `loki`).
    #[cfg(feature = "loki")]
    loki: Option<(vynil_core::query_client::QueryClient, HostAccess)>,
    /// Politique de `feeds` ; `None` est le défaut `AdminOnly` (feature `lymaille-feeds`).
    #[cfg(feature = "lymaille-feeds")]
    feeds_access: Option<HostAccess>,
}

impl UpstreamModules {
    /// Relie le module `prometheus` sur `client`, un [`vynil_core::query_client::QueryClient`]
    /// que l'application a construit et configuré (URL, jeton) ; rien n'est lu du processus.
    /// `access` est la politique de l'hôte — paramètre **obligatoire** : aucun défaut implicite
    /// pour des données d'exploitation. Un second appel du même constructeur **remplace** le
    /// premier, sans erreur (comme `lymaille`).
    #[cfg(feature = "prometheus")]
    #[must_use]
    pub fn with_prometheus(
        mut self,
        client: vynil_core::query_client::QueryClient,
        access: HostAccess,
    ) -> Self {
        self.prometheus = Some((client, access));
        self
    }

    /// Relie le module `loki` sur `client`, un [`vynil_core::query_client::QueryClient`] que
    /// l'application a construit et configuré (URL, jeton) ; rien n'est lu du processus.
    /// `access` est la politique de l'hôte — paramètre **obligatoire** : aucun défaut implicite
    /// pour des données d'exploitation. Un second appel du même constructeur **remplace** le
    /// premier, sans erreur (comme `lymaille`).
    #[cfg(feature = "loki")]
    #[must_use]
    pub fn with_loki(mut self, client: vynil_core::query_client::QueryClient, access: HostAccess) -> Self {
        self.loki = Some((client, access));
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
        not(any(feature = "prometheus", feature = "loki")),
        allow(clippy::unused_self)
    )] // ./upstream.sdd `Must` : sans aucune des deux features client, `apply` est l'identité — `self` n'a rien à lire.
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
        capabilities
    }

    /// Les noms des modules amont dont la politique vaut [`HostAccess::AdminOnly`], dans l'ordre
    /// `feeds`, `loki`, `prometheus`, sans doublon. Lue par l'assemblage pour augmenter la liste
    /// réservée de `check_grants`, comme `HostModules::admin_only_names()`.
    #[cfg(not(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds")))]
    #[allow(clippy::unused_self)] // ./upstream.sdd `Must` : cette variante n'existe que sans aucune des trois sous-features — la liste est vide, `self` n'a rien à lire.
    pub(crate) fn reserved_names(&self) -> Vec<&'static str> {
        // Sans aucune des trois sous-features, la liste réservée est vide (identité de la
        // spec : « les consommateurs compilent identiquement sur toutes les combinaisons »).
        Vec::new()
    }

    /// Les noms des modules amont dont la politique vaut [`HostAccess::AdminOnly`], dans l'ordre
    /// `feeds`, `loki`, `prometheus`, sans doublon. Lue par l'assemblage pour augmenter la liste
    /// réservée de `check_grants`, comme `HostModules::admin_only_names()`.
    #[cfg(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds"))]
    pub(crate) fn reserved_names(&self) -> Vec<&'static str> {
        let mut names: Vec<&'static str> = Vec::new();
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
}

/// `Debug` manuel : seulement les noms des modules présents et leur politique — le `Debug` d'un
/// `QueryClient` imprimerait son `base_url`, le client n'est donc jamais formaté.
#[cfg(not(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds")))]
impl fmt::Debug for UpstreamModules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Sans aucune sous-feature, la struct ne porte rien à montrer.
        f.debug_struct("UpstreamModules").finish()
    }
}

/// `Debug` manuel : seulement les noms des modules présents et leur politique — le `Debug` d'un
/// `QueryClient` imprimerait son `base_url`, le client n'est donc jamais formaté.
#[cfg(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds"))]
impl fmt::Debug for UpstreamModules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("UpstreamModules");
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
    #[cfg(any(feature = "prometheus", feature = "loki", feature = "lymaille-feeds"))]
    use crate::lymaille::host_module::HostAccess;
    use ::lymaille::Capabilities;

    /// Un `vynil_core::query_client::QueryClient` de style hôte : URL et jeton porteur, rien de
    /// lu du processus, aucune connexion (le client ne fait que valider sa configuration) — même
    /// construction que les tests de `lymaille` (`src/scratchpad/capabilities.rs`).
    #[cfg(any(feature = "prometheus", feature = "loki"))]
    fn query_client(base_url: &str, token: &str) -> vynil_core::query_client::QueryClient {
        use vynil_core::query_client::{QueryAuth, QueryClient, QueryClientConfig};
        let config = QueryClientConfig {
            base_url: base_url.to_owned(),
            auth: QueryAuth::Bearer(token.to_owned()),
            ..Default::default()
        };
        QueryClient::new(config).expect("a valid host configuration")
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

    /// Scenario « la liste réservée est triée et sans doublon » (les trois sous-features compilées).
    #[cfg(all(feature = "prometheus", feature = "loki", feature = "lymaille-feeds"))]
    #[test]
    fn la_liste_reservee_est_triee_sans_doublon() {
        let upstream = UpstreamModules::default()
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
            ["feeds", "loki", "prometheus"],
            "ordre feeds, loki, prometheus, sans doublon"
        );
    }
}
