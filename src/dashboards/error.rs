//! Erreurs `MRD-DASHBOARDS-NNN` du backend de tableaux de bord (`./error.sdd`).
//!
//! Énumération unique du module `dashboards` : un code par cas, un message **fixe et borné**
//! (jamais le contenu d'une définition, d'un script, d'une URL ni d'un jeton). Un `sea_orm::DbErr`
//! ne reçoit jamais de code ici : il traverse nu par [`DashboardsFailure::Db`].

use std::fmt;

use crate::resource::HookError;

/// Budget de `DashboardsError::message` : 200 octets, coupe reculée sur une frontière de
/// caractère (`./error.sdd`, `Must`).
const MAX_MESSAGE_BYTES: usize = 200;

/// Erreur interne du module `dashboards`. Chaque variante porte un code `MRD-DASHBOARDS-NNN`
/// et un message fixe ; les champs chargés d'un identifiant de widget sont les seules données
/// variables, jamais une `config`, un `script`, une valeur ou une URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DashboardsError {
    /// `MRD-DASHBOARDS-001` — plus de widgets que le maximum autorisé dans une définition.
    TooManyWidgets,
    /// `MRD-DASHBOARDS-002` — définition dépassant la taille maximale autorisée.
    DefinitionTooLarge,
    /// `MRD-DASHBOARDS-003` — type de widget absent du registre ; `widget` est l'identifiant
    /// fourni par l'appelant.
    UnknownWidgetType {
        /// Identifiant du widget incriminé, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-004` — grille invalide (hors bornes, chevauchement) ; `widget` est
    /// l'identifiant fautif quand la grille fautrice est rattachable à un widget.
    InvalidGrid {
        /// Identifiant du widget fautif, si identifiable.
        widget: Option<String>,
    },
    /// `MRD-DASHBOARDS-005` — deux widgets partagent le même identifiant ; `widget` est cet
    /// identifiant dupliqué.
    DuplicateWidgetId {
        /// Identifiant dupliqué, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-006` — `config` du widget n'est pas un objet JSON ; `widget` est
    /// l'identifiant fourni par l'appelant, jamais la config elle-même.
    ConfigNotObject {
        /// Identifiant du widget incriminé, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-007` — `config` rejetée par le schéma du type de widget ; `widget` est
    /// l'identifiant fourni par l'appelant, jamais la config elle-même.
    ConfigInvalid {
        /// Identifiant du widget incriminé, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-008` — contexte refusé pour le widget ; `widget` est l'identifiant fourni
    /// par l'appelant.
    ContextRejected {
        /// Identifiant du widget incriminé, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-009` — un widget scripté ne peut pas être éphémère ; `widget` est
    /// l'identifiant fourni par l'appelant.
    EphemeralScripted {
        /// Identifiant du widget incriminé, fourni par l'appelant.
        widget: String,
    },
    /// `MRD-DASHBOARDS-010` — aucun tableau de bord par défaut là où un en faut un.
    NoDefault,
    /// `MRD-DASHBOARDS-011` — enregistrement d'un widget dans le registre refusé (identifiant
    /// ou schéma déclaré invalide).
    InvalidRegistration,
    /// `MRD-DASHBOARDS-012` — le backend de tableaux de bord n'est pas configuré.
    NotConfigured,
    /// `MRD-DASHBOARDS-013` — seconde tentative de configuration du backend.
    AlreadyConfigured,
    /// `MRD-DASHBOARDS-014` — écran de tableau de bord invalide.
    InvalidScreen,
    /// `MRD-DASHBOARDS-015` — genre (`kind`) de tableau de bord invalide.
    InvalidKind,
    /// `MRD-DASHBOARDS-016` — widget introuvable.
    WidgetNotFound,
    /// `MRD-DASHBOARDS-017` — échec d'un script de widget ; `message` est le message **déjà sans
    /// source, sans ligne ni jeton** que l'exécuteur rend, tronqué à 200 octets.
    ScriptFailed {
        /// Message expurgé rendu par l'exécuteur de script.
        message: String,
    },
    /// `MRD-DASHBOARDS-018` — le script a dépassé sa limite de durée.
    ScriptTimeout,
    /// `MRD-DASHBOARDS-019` — le script a dépassé sa limite d'opérations.
    ScriptOperationLimit,
    /// `MRD-DASHBOARDS-020` — le résultat du script dépasse la taille autorisée.
    ScriptResultTooLarge,
    /// `MRD-DASHBOARDS-021` — la sortie du script ne se valide pas contre la sortie attendue.
    OutputInvalid,
    /// `MRD-DASHBOARDS-022` — droit manquant à l'appel.
    Forbidden,
    /// `MRD-DASHBOARDS-023` — exécution annulée par l'appelant.
    Cancelled,
    /// `MRD-DASHBOARDS-024` — erreur interne du backend, sans charge utile.
    Internal,
    /// `MRD-DASHBOARDS-025` — aucun contexte disponible pour le widget qui en exige un.
    NoContext,
    /// `MRD-DASHBOARDS-026` — échec d'export d'un tableau de bord.
    ExportFailed,
    /// `MRD-DASHBOARDS-027` — écriture d'un champ immuable ; `field` est le nom statique du
    /// champ, jamais sa valeur.
    ImmutableField {
        /// Nom statique du champ immuable.
        field: &'static str,
    },
    /// `MRD-DASHBOARDS-028` — titre de tableau de bord invalide.
    InvalidTitle,
    /// `MRD-DASHBOARDS-029` — écriture refusée par le contrôle d'écriture de l'hôte posé dans la
    /// configuration (issue #115, DSD `dashboards#DEC-6`) ; message fixe, jamais l'écran ni
    /// l'identité de l'appelant.
    WriteRefused,
    /// `MRD-DASHBOARDS-030` — écran refusé (amendement 2026-12-26, #156) ; message fixe.
    ScreenRefused,
    /// `MRD-DASHBOARDS-031` — contexte du widget refusé (amendement 2026-12-26, #156) ; message
    /// fixe.
    ContextRefused,
}

impl DashboardsError {
    /// Code stable `MRD-DASHBOARDS-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::TooManyWidgets => "MRD-DASHBOARDS-001",
            Self::DefinitionTooLarge => "MRD-DASHBOARDS-002",
            Self::UnknownWidgetType { .. } => "MRD-DASHBOARDS-003",
            Self::InvalidGrid { .. } => "MRD-DASHBOARDS-004",
            Self::DuplicateWidgetId { .. } => "MRD-DASHBOARDS-005",
            Self::ConfigNotObject { .. } => "MRD-DASHBOARDS-006",
            Self::ConfigInvalid { .. } => "MRD-DASHBOARDS-007",
            Self::ContextRejected { .. } => "MRD-DASHBOARDS-008",
            Self::EphemeralScripted { .. } => "MRD-DASHBOARDS-009",
            Self::NoDefault => "MRD-DASHBOARDS-010",
            Self::InvalidRegistration => "MRD-DASHBOARDS-011",
            Self::NotConfigured => "MRD-DASHBOARDS-012",
            Self::AlreadyConfigured => "MRD-DASHBOARDS-013",
            Self::InvalidScreen => "MRD-DASHBOARDS-014",
            Self::InvalidKind => "MRD-DASHBOARDS-015",
            Self::WidgetNotFound => "MRD-DASHBOARDS-016",
            Self::ScriptFailed { .. } => "MRD-DASHBOARDS-017",
            Self::ScriptTimeout => "MRD-DASHBOARDS-018",
            Self::ScriptOperationLimit => "MRD-DASHBOARDS-019",
            Self::ScriptResultTooLarge => "MRD-DASHBOARDS-020",
            Self::OutputInvalid => "MRD-DASHBOARDS-021",
            Self::Forbidden => "MRD-DASHBOARDS-022",
            Self::Cancelled => "MRD-DASHBOARDS-023",
            Self::Internal => "MRD-DASHBOARDS-024",
            Self::NoContext => "MRD-DASHBOARDS-025",
            Self::ExportFailed => "MRD-DASHBOARDS-026",
            Self::ImmutableField { .. } => "MRD-DASHBOARDS-027",
            Self::InvalidTitle => "MRD-DASHBOARDS-028",
            Self::WriteRefused => "MRD-DASHBOARDS-029",
            Self::ScreenRefused => "MRD-DASHBOARDS-030",
            Self::ContextRefused => "MRD-DASHBOARDS-031",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::TooManyWidgets => "too many widgets in the dashboard definition".to_string(),
            Self::DefinitionTooLarge => "dashboard definition exceeds its size limit".to_string(),
            Self::UnknownWidgetType { widget } => {
                format!("unknown widget type for widget {widget}")
            }
            Self::InvalidGrid { widget: Some(widget) } => {
                format!("invalid grid layout for widget {widget}")
            }
            Self::InvalidGrid { widget: None } => "invalid grid layout".to_string(),
            Self::DuplicateWidgetId { widget } => format!("duplicate widget id {widget}"),
            Self::ConfigNotObject { widget } => {
                format!("config is not a JSON object for widget {widget}")
            }
            Self::ConfigInvalid { widget } => format!("config is invalid for widget {widget}"),
            Self::ContextRejected { widget } => {
                format!("context rejected for widget {widget}")
            }
            Self::EphemeralScripted { widget } => {
                format!("scripted widget {widget} cannot be ephemeral")
            }
            Self::NoDefault => "no default dashboard is configured".to_string(),
            Self::InvalidRegistration => "invalid dashboard widget registration".to_string(),
            Self::NotConfigured => "dashboards are not configured".to_string(),
            Self::AlreadyConfigured => "dashboards are already configured".to_string(),
            Self::InvalidScreen => "invalid dashboard screen".to_string(),
            Self::InvalidKind => "invalid dashboard kind".to_string(),
            Self::WidgetNotFound => "dashboard widget not found".to_string(),
            Self::ScriptFailed { message } => format!("script failed: {message}"),
            Self::ScriptTimeout => "script execution timed out".to_string(),
            Self::ScriptOperationLimit => "script exceeded its operation limit".to_string(),
            Self::ScriptResultTooLarge => "script result exceeds its size limit".to_string(),
            Self::OutputInvalid => "script output is invalid".to_string(),
            Self::Forbidden => "forbidden".to_string(),
            Self::Cancelled => "execution was cancelled".to_string(),
            Self::Internal => "internal dashboard error".to_string(),
            Self::NoContext => "no context available for the widget".to_string(),
            Self::ExportFailed => "dashboard export failed".to_string(),
            Self::ImmutableField { field } => format!("field {field} is immutable"),
            Self::InvalidTitle => "invalid dashboard title".to_string(),
            Self::WriteRefused => "write refused for this screen".to_string(),
            Self::ScreenRefused => "screen refused".to_string(),
            Self::ContextRefused => "widget context refused".to_string(),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for DashboardsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for DashboardsError {}

/// Couper `text` à `MAX_MESSAGE_BYTES` au plus, en reculant à la frontière de caractère
/// précédente ; jamais d'indexation non gardée ni de panic.
fn truncate_message(text: &str) -> String {
    if text.len() <= MAX_MESSAGE_BYTES {
        return text.to_string();
    }
    // Un caractère UTF-8 fait au plus 4 octets : la boucle recule de 3 octets au plus.
    let mut end = MAX_MESSAGE_BYTES;
    while !text.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    match text.get(..end) {
        Some(cut) => cut.to_string(),
        None => String::new(),
    }
}

/// Enveloppe des fonctions du module qui touchent la base : un `sea_orm::DbErr` traverse nu,
/// jamais recodé en `MRD-DASHBOARDS-*`.
#[derive(Debug)]
pub enum DashboardsFailure {
    /// Rejet exprimable en `MRD-DASHBOARDS-NNN`.
    Invalid(DashboardsError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<DashboardsError> for DashboardsFailure {
    fn from(err: DashboardsError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for DashboardsFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for DashboardsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for DashboardsFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(err) => Some(err),
            Self::Db(err) => Some(err),
        }
    }
}

/// Conversion pour les hooks exposés aux applications consommatrices : `HookError` ne porte
/// jamais de code `MRD-*` (`/.specdd/bootstrap.project.md`) — le `code` est la constante
/// applicative `"dashboard_invalid"`, le `message` porte le `Display` avec son identifiant.
pub(crate) fn to_hook_error(err: &DashboardsError) -> HookError {
    HookError::with_code("dashboard_invalid", err.to_string())
}

#[cfg(test)]
mod tests {
    use super::DashboardsError;
    use super::DashboardsFailure;
    use super::to_hook_error;

    /// Liste les 31 variantes de `./error.sdd` avec leur code et, le cas échéant, l'identifiant
    /// de widget que leur message doit porter.
    fn variants_and_codes() -> Vec<(DashboardsError, &'static str, Option<&'static str>)> {
        let widget = "w1";
        vec![
            (DashboardsError::TooManyWidgets, "MRD-DASHBOARDS-001", None),
            (DashboardsError::DefinitionTooLarge, "MRD-DASHBOARDS-002", None),
            (
                DashboardsError::UnknownWidgetType {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-003",
                Some(widget),
            ),
            (
                DashboardsError::InvalidGrid {
                    widget: Some(widget.to_string()),
                },
                "MRD-DASHBOARDS-004",
                Some(widget),
            ),
            (
                DashboardsError::DuplicateWidgetId {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-005",
                Some(widget),
            ),
            (
                DashboardsError::ConfigNotObject {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-006",
                Some(widget),
            ),
            (
                DashboardsError::ConfigInvalid {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-007",
                Some(widget),
            ),
            (
                DashboardsError::ContextRejected {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-008",
                Some(widget),
            ),
            (
                DashboardsError::EphemeralScripted {
                    widget: widget.to_string(),
                },
                "MRD-DASHBOARDS-009",
                Some(widget),
            ),
            (DashboardsError::NoDefault, "MRD-DASHBOARDS-010", None),
            (DashboardsError::InvalidRegistration, "MRD-DASHBOARDS-011", None),
            (DashboardsError::NotConfigured, "MRD-DASHBOARDS-012", None),
            (DashboardsError::AlreadyConfigured, "MRD-DASHBOARDS-013", None),
            (DashboardsError::InvalidScreen, "MRD-DASHBOARDS-014", None),
            (DashboardsError::InvalidKind, "MRD-DASHBOARDS-015", None),
            (DashboardsError::WidgetNotFound, "MRD-DASHBOARDS-016", None),
            (
                DashboardsError::ScriptFailed {
                    message: "boom".to_string(),
                },
                "MRD-DASHBOARDS-017",
                None,
            ),
            (DashboardsError::ScriptTimeout, "MRD-DASHBOARDS-018", None),
            (DashboardsError::ScriptOperationLimit, "MRD-DASHBOARDS-019", None),
            (DashboardsError::ScriptResultTooLarge, "MRD-DASHBOARDS-020", None),
            (DashboardsError::OutputInvalid, "MRD-DASHBOARDS-021", None),
            (DashboardsError::Forbidden, "MRD-DASHBOARDS-022", None),
            (DashboardsError::Cancelled, "MRD-DASHBOARDS-023", None),
            (DashboardsError::Internal, "MRD-DASHBOARDS-024", None),
            (DashboardsError::NoContext, "MRD-DASHBOARDS-025", None),
            (DashboardsError::ExportFailed, "MRD-DASHBOARDS-026", None),
            (
                DashboardsError::ImmutableField { field: "id" },
                "MRD-DASHBOARDS-027",
                None,
            ),
            (DashboardsError::InvalidTitle, "MRD-DASHBOARDS-028", None),
            (DashboardsError::WriteRefused, "MRD-DASHBOARDS-029", None),
            (DashboardsError::ScreenRefused, "MRD-DASHBOARDS-030", None),
            (DashboardsError::ContextRefused, "MRD-DASHBOARDS-031", None),
        ]
    }

    /// Scenario « chaque variante porte son code et un message fixe » : les 31 variantes sont
    /// instanciées, `code()` rend le `MRD-DASHBOARDS-NNN` listé à `Exposes`, le `Display`
    /// commence par `"MRD-DASHBOARDS-NNN: "`, le message ne porte que l'identifiant de widget
    /// fourni — et les 31 codes sont deux à deux distincts (un code n'est attribué qu'une fois).
    #[test]
    fn scenario_chaque_variante_porte_son_code_et_un_message_fixe() {
        let cases = variants_and_codes();
        assert_eq!(cases.len(), 31, "les 31 variantes de la spec sont couvertes");
        let mut codes: Vec<&str> = Vec::new();
        for (err, expected_code, embedded) in &cases {
            assert_eq!(err.code(), *expected_code, "code inattendu pour {err:?}");
            let rendered = err.to_string();
            assert!(
                rendered.starts_with(&format!("{expected_code}: ")),
                "le Display doit commencer par le code suivi de « : » : {rendered}"
            );
            let message = err.message();
            assert!(
                !message.is_empty(),
                "le message fixe ne doit pas être vide : {rendered}"
            );
            assert!(
                message.len() <= 200,
                "le message est borné à 200 octets : {} octets",
                message.len()
            );
            if let Some(id) = embedded {
                assert!(
                    message.contains(id),
                    "le message porte l'identifiant de widget fourni : {message}"
                );
            }
            assert!(
                !message.contains("http"),
                "le message ne porte jamais d'URL : {message}"
            );
            assert!(
                !codes.contains(expected_code),
                "le code {expected_code} est attribué deux fois"
            );
            codes.push(err.code());
        }
    }

    /// Amendement 2026-12-13 (issue #115, `./error.sdd`) : la variante `WriteRefused` porte le
    /// code `MRD-DASHBOARDS-029` et le message fixe contracté `write refused for this screen` —
    /// jamais l'écran ni l'identité de l'appelant.
    #[test]
    fn scenario_le_message_de_write_refused_est_fixe_sans_ecran_ni_identite() {
        let err = DashboardsError::WriteRefused;
        assert_eq!(err.code(), "MRD-DASHBOARDS-029");
        assert_eq!(err.message(), "write refused for this screen");
        let rendered = err.to_string();
        assert_eq!(
            rendered, "MRD-DASHBOARDS-029: write refused for this screen",
            "le Display porte le code et le message fixe"
        );
    }

    /// Amendement 2026-12-26 (#156, `./error.sdd`) : les variantes `ScreenRefused` et
    /// `ContextRefused` portent leurs codes `MRD-DASHBOARDS-030` / `MRD-DASHBOARDS-031` et leurs
    /// messages fixes contractés `screen refused` / `widget context refused` — jamais l'écran, le
    /// contexte ni l'identité de l'appelant.
    #[test]
    fn amendement_2026_12_26_screen_refused_et_context_refused() {
        let err = DashboardsError::ScreenRefused;
        assert_eq!(err.code(), "MRD-DASHBOARDS-030");
        assert_eq!(err.message(), "screen refused");
        assert_eq!(
            err.to_string(),
            "MRD-DASHBOARDS-030: screen refused",
            "le Display porte le code et le message fixe"
        );

        let err = DashboardsError::ContextRefused;
        assert_eq!(err.code(), "MRD-DASHBOARDS-031");
        assert_eq!(err.message(), "widget context refused");
        assert_eq!(
            err.to_string(),
            "MRD-DASHBOARDS-031: widget context refused",
            "le Display porte le code et le message fixe"
        );
    }

    /// Scenario « un message est borné » : une `ScriptFailed` dont le message fait 10 000
    /// octets rend un `message()` d'au plus 200 octets, terminé sur une frontière de caractère
    /// — la coupe recule et ne tranche aucun caractère UTF-8, sans panic.
    #[test]
    fn scenario_un_message_est_borne() {
        // Le préfixe fixe « script failed: : » fait 15 octets ; l'octet 200 tombe ainsi au
        // milieu du premier `é` du message embarqué (décalage 184 dans la charge utile).
        let mut payload = "a".repeat(184);
        payload.push_str(&"é".repeat((10_000 - 184) / 2));
        assert!(
            payload.len() + 15 >= 10_000 - 2,
            "charge utile d'environ 10 000 octets"
        );
        let err = DashboardsError::ScriptFailed { message: payload };
        let rendered = err.message();
        assert!(
            rendered.len() <= 200,
            "le message doit faire au plus 200 octets : {} octets",
            rendered.len()
        );
        assert!(
            std::str::from_utf8(rendered.as_bytes()).is_ok(),
            "la troncature doit finir sur une frontière de caractère"
        );
        assert!(
            !rendered.contains('\u{FFFD}'),
            "aucun caractère de remplacement ne doit apparaître : {rendered}"
        );
        assert!(
            rendered.starts_with("script failed: "),
            "le message fixe garde son préfixe : {rendered}"
        );
        assert_eq!(
            rendered,
            format!("script failed: {}", "a".repeat(184)),
            "la coupe recule à la frontière de caractère précédente (199 octets)"
        );
    }

    /// Scenario « un `DbErr` traverse sans être recodé » : `From<sea_orm::DbErr>` construit la
    /// variante `Db`, le texte rendu est celui du `DbErr` nu, sans aucun code `MRD-DASHBOARDS`.
    #[test]
    fn scenario_un_dberr_traverse_sans_etre_recode() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = DashboardsFailure::from(db_err);
        assert!(
            matches!(&failure, DashboardsFailure::Db(_)),
            "un DbErr doit atteindre la variante Db, jamais être recodé : {failure}"
        );
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu, sans code ajouté"
        );
        assert!(
            !rendered.contains("MRD-DASHBOARDS"),
            "aucun code MRD-DASHBOARDS ne doit apparaître : {rendered}"
        );
    }

    /// Scenario « la conversion en `HookError` ne porte pas de code MRD dans son champ code » :
    /// le `code` vaut la constante `"dashboard_invalid"` et le `message` est le `Display`,
    /// donc commence par `MRD-DASHBOARDS-004`.
    #[test]
    fn scenario_conversion_hook_error_sans_code_mrd_dans_le_champ_code() {
        let err = DashboardsError::InvalidGrid {
            widget: Some("w1".to_string()),
        };
        let hook = to_hook_error(&err);
        assert_eq!(
            hook.code.as_deref(),
            Some("dashboard_invalid"),
            "HookError ne porte jamais de code MRD-* : {:?}",
            hook.code
        );
        assert!(
            hook.message.starts_with("MRD-DASHBOARDS-004"),
            "le message est le Display de la variante : {}",
            hook.message
        );
    }
}
