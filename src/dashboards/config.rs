//! Configuration du backend de tableaux de bord par cellule de processus (`./config.sdd`).
//!
//! L'hôte configure le backend **une fois** au démarrage (DSD `miryad-core/dashboards`, `DEC-5`) :
//! registre des types de widget, source des tableaux par défaut, bornes d'une définition — posés
//! dans une cellule `OnceLock` de processus, comme `workflow::configure_policy`. Les fonctions de
//! `./validate.sdd`, `./output.sdd` et `./resolve.sdd` lisent cette cellule par [`current`].

use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use super::error::DashboardsError;
use super::model::DashboardDef;
use super::registry::WidgetRegistry;
use crate::auth::AuthPrincipal;

/// Bornes d'une définition de tableau de bord (DSD `miryad-core/dashboards`, `FR-1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DashboardBounds {
    /// Nombre maximal de widgets d'une définition.
    pub max_widgets: usize,
    /// Taille maximale d'une définition, en octets.
    pub max_bytes: usize,
}

impl Default for DashboardBounds {
    /// Les bornes du DSD `FR-1` : 24 widgets, 65 536 octets.
    fn default() -> Self {
        Self {
            max_widgets: 24,
            max_bytes: 65_536,
        }
    }
}

/// Source des tableaux de bord par défaut, versionnée dans le code de l'hôte (DSD `FR-3`).
pub trait DashboardDefaults: Send + Sync + 'static {
    /// Le tableau par défaut de l'écran `screen`, `None` pour un écran sans défaut.
    fn default_for(&self, screen: &str) -> Option<DashboardDef>;
}

/// Contrôle d'écriture de l'hôte sur l'écran, avec l'identité de l'appelant (amendement
/// 2026-12-13, issue #115, DSD `miryad-core/dashboards` `DEC-6`) : joué par `./entity.sdd` à la
/// création d'un tableau (`screen` et `kind` sont immuables ensuite), un refus est une erreur 4xx
/// à message fixe (`WriteRefused`, `MRD-DASHBOARDS-029`). Sans contrôle posé, rien ne change.
#[async_trait::async_trait]
pub trait DashboardWriteCheck: Send + Sync + 'static {
    /// L'hôte accepte ou refuse la création d'un tableau de `principal` sur `screen`, de genre
    /// `kind` ; la forme de `screen` reste opaque à la crate (DSD `DEC-1`).
    async fn check_create(&self, principal: &AuthPrincipal, screen: &str, kind: &str) -> Result<(), ()>;
}

/// La configuration posée une fois par processus : registre, source de défauts, bornes.
#[derive(Clone)]
pub struct DashboardsConfig {
    registry: WidgetRegistry,
    defaults: Arc<dyn DashboardDefaults>,
    write_check: Option<Arc<dyn DashboardWriteCheck>>,
    bounds: DashboardBounds,
}

impl DashboardsConfig {
    /// Construit la configuration du registre et de la source de défauts donnés, aux bornes par
    /// défaut. Ne valide rien : le registre est déjà validé par `register`.
    #[must_use]
    pub fn new(registry: WidgetRegistry, defaults: Arc<dyn DashboardDefaults>) -> Self {
        Self {
            registry,
            defaults,
            write_check: None,
            bounds: DashboardBounds::default(),
        }
    }

    /// Remplace les bornes de cette configuration.
    #[must_use]
    pub fn with_bounds(mut self, bounds: DashboardBounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Pose le contrôle d'écriture de l'hôte (issue #115, DSD `dashboards#DEC-6`) ; sans appel,
    /// aucun contrôle n'est posé et la création n'est pas contrôlée.
    #[must_use]
    pub fn with_write_check(mut self, write_check: Arc<dyn DashboardWriteCheck>) -> Self {
        self.write_check = Some(write_check);
        self
    }

    /// Le registre de widgets configuré.
    pub(crate) fn registry(&self) -> &WidgetRegistry {
        &self.registry
    }

    /// La source des tableaux par défaut.
    pub(crate) fn defaults(&self) -> &Arc<dyn DashboardDefaults> {
        &self.defaults
    }

    /// Le contrôle d'écriture de l'hôte, s'il a été posé par [`DashboardsConfig::with_write_check`].
    pub(crate) fn write_check(&self) -> Option<&Arc<dyn DashboardWriteCheck>> {
        self.write_check.as_ref()
    }

    /// Les bornes effectives d'une définition.
    pub(crate) fn bounds(&self) -> DashboardBounds {
        self.bounds
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes : Debug manuel « noms de types et bornes seulement ».
impl fmt::Debug for DashboardsConfig {
    /// Noms de types et bornes seulement : ni le contenu du registre, ni les closures.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DashboardsConfig")
            .field("registry", &"WidgetRegistry")
            .field("defaults", &"dyn DashboardDefaults")
            .field("write_check", &self.write_check.is_some())
            .field("bounds", &self.bounds)
            .finish()
    }
}

/// Cellule de configuration du processus — posée uniquement par [`configure`], lue par
/// `./validate.sdd`, `./output.sdd` et `./resolve.sdd`. Jamais posée, `current` est une erreur
/// typée : aucun défaut implicite (registre vide, bornes par défaut) ne remplace `configure`.
static CONFIG: OnceLock<DashboardsConfig> = OnceLock::new();

/// Fixe la configuration du backend — à appeler au plus une fois par processus.
///
/// # Errors
///
/// [`DashboardsError::AlreadyConfigured`] (`MRD-DASHBOARDS-013`) si une configuration a déjà été
/// posée : le premier appel ne peut pas échouer ; un second ne change rien — la première
/// configuration reste effective.
pub fn configure(config: DashboardsConfig) -> Result<(), DashboardsError> {
    CONFIG.set(config).map_err(|_| DashboardsError::AlreadyConfigured)
}

/// La configuration posée ; [`DashboardsError::NotConfigured`] (`MRD-DASHBOARDS-012`) avant
/// `configure`, jamais un défaut implicite. Sans allocation ni verrou autre que `OnceLock`.
pub(crate) fn current() -> Result<&'static DashboardsConfig, DashboardsError> {
    CONFIG.get().ok_or(DashboardsError::NotConfigured)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::DashboardBounds;
    use super::DashboardDefaults;
    use super::DashboardWriteCheck;
    use super::DashboardsConfig;
    use super::WidgetRegistry;
    use super::current;
    use crate::auth::AuthPrincipal;
    use crate::dashboards::error::DashboardsError;
    use crate::dashboards::model::DashboardDef;

    /// Source de défauts nulle : aucun écran n'a de tableau par défaut.
    struct NoDefaults;

    impl DashboardDefaults for NoDefaults {
        fn default_for(&self, _screen: &str) -> Option<DashboardDef> {
            None
        }
    }

    /// Construit une configuration de test : registre par défaut, source de défauts nulle.
    fn test_config() -> DashboardsConfig {
        DashboardsConfig::new(WidgetRegistry::default(), Arc::new(NoDefaults))
    }

    /// Scenario « avant configuration, current est une erreur typée » : dans ce processus de test
    /// de la librairie, aucune pose n'est faite (les poses vivent dans le binaire d'intégration
    /// `tests/dashboards_config.rs`) ; `current()` rend `NotConfigured` et son code
    /// `MRD-DASHBOARDS-012`, jamais un défaut implicite.
    #[test]
    fn scenario_avant_configuration_current_est_une_erreur_typed() {
        let outcome = current();
        assert!(
            matches!(outcome, Err(DashboardsError::NotConfigured)),
            "`current` sans pose doit rendre `NotConfigured`, jamais un défaut implicite"
        );
        let Err(err) = outcome else {
            panic!("la cellule ne doit pas être posée dans ce processus");
        };
        assert_eq!(err.code(), "MRD-DASHBOARDS-012");
    }

    /// Scenario « les bornes par défaut sont celles du DSD » : `DashboardBounds::default()` porte
    /// 24 widgets et 65 536 octets (DSD `FR-1`).
    #[test]
    fn scenario_les_bornes_par_defaut_sont_celles_du_dsd() {
        let bounds = DashboardBounds::default();
        assert_eq!(bounds.max_widgets, 24, "borne par défaut de widgets : DSD FR-1");
        assert_eq!(bounds.max_bytes, 65_536, "borne par défaut de taille : DSD FR-1");
    }

    /// Scenario « `with_bounds` remplace les bornes » : construite aux bornes par défaut, la
    /// configuration rend `3`/`1024` après `with_bounds`.
    #[test]
    fn scenario_with_bounds_remplace_les_bornes() {
        let config = test_config();
        assert_eq!(
            config.bounds(),
            DashboardBounds::default(),
            "`new` pose les bornes par défaut"
        );
        let config = config.with_bounds(DashboardBounds {
            max_widgets: 3,
            max_bytes: 1024,
        });
        assert_eq!(
            config.bounds(),
            DashboardBounds {
                max_widgets: 3,
                max_bytes: 1024
            },
            "`with_bounds` remplace les bornes"
        );
    }

    /// Amendement 2026-12-13 (issue #115, `./config.sdd`, DSD `dashboards#DEC-6`) : `new` ne pose
    /// aucun contrôle d'écriture ; `with_write_check` le pose ; sans appel, aucun contrôle — la
    /// configuration rendue reste une `DashboardsConfig` complète.
    #[test]
    fn scenario_with_write_check_pose_un_controle_et_sans_appel_aucun() {
        struct ToutRefuse;

        #[async_trait::async_trait]
        impl DashboardWriteCheck for ToutRefuse {
            async fn check_create(
                &self,
                _principal: &AuthPrincipal,
                _screen: &str,
                _kind: &str,
            ) -> Result<(), ()> {
                Err(())
            }
        }

        let sans = test_config();
        assert!(
            sans.write_check().is_none(),
            "`new` ne pose aucun contrôle d'écriture"
        );
        let avec = sans.clone().with_write_check(Arc::new(ToutRefuse));
        assert!(
            avec.write_check().is_some(),
            "`with_write_check` pose le contrôle de l'hôte"
        );
        assert!(
            sans.write_check().is_none(),
            "`with_write_check` laisse la configuration d'origine sans contrôle"
        );
    }

    /// `Exposes` « Debug manuel (noms de types et bornes seulement) » : le rendu porte les bornes
    /// et aucun contenu de registre ni closure.
    #[test]
    fn debug_ne_porte_que_noms_de_types_et_bornes() {
        let bounds = DashboardBounds {
            max_widgets: 7,
            max_bytes: 99,
        };
        let rendered = format!("{:?}", test_config().with_bounds(bounds));
        assert!(rendered.contains("DashboardsConfig"), "{rendered}");
        assert!(rendered.contains("WidgetRegistry"), "{rendered}");
        assert!(rendered.contains("max_widgets: 7"), "{rendered}");
        assert!(rendered.contains("max_bytes: 99"), "{rendered}");
        assert!(!rendered.contains("bar"), "{rendered}");
    }
}
