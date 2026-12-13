//! Configuration du client Matrix (`src/matrix/config.sdd`).

use std::fmt;

use matrix_sdk::ruma::{RoomId, UserId};

use crate::matrix::error::MatrixError;

/// Configuration que l'application fournit pour construire un client Matrix (`src/matrix/config.sdd`).
#[derive(Clone)]
pub struct MatrixConfig {
    /// URL de base du serveur client-serveur, ex. `https://matrix.example.org`.
    pub homeserver_url: String,
    /// Protège le `StoreCipher` du compte. **Secret** : jamais affiché par `Debug`.
    pub store_passphrase: String,
    /// Identifiant stable et unique par réplica (typiquement le nom du pod), détenteur du bail.
    pub holder_name: String,
    /// Clé de compte dans les tables du store. Défaut `"default"`.
    pub account_key: String,
    /// Nom d'appareil affiché côté serveur. Défaut `"miryad"`.
    pub device_display_name: String,
    /// Identifiants `@user:server` dont les invitations sont acceptées. Vide : aucune invitation.
    pub auto_join_from: Vec<String>,
    /// Délai de long-poll de la synchronisation, en millisecondes. Défaut `30_000`.
    pub sync_timeout_ms: u64,
    /// Certificat CA interne, **contenu PEM** (jamais un chemin de fichier), ajouté aux racines de
    /// confiance des clients HTTP. Défaut `None` : racines publiques seules.
    pub ca_cert: Option<String>,
}

impl MatrixConfig {
    /// Construit une configuration avec les défauts de `src/matrix/config.sdd`.
    #[must_use]
    pub fn new(
        homeserver_url: impl Into<String>,
        store_passphrase: impl Into<String>,
        holder_name: impl Into<String>,
    ) -> Self {
        Self {
            homeserver_url: homeserver_url.into(),
            store_passphrase: store_passphrase.into(),
            holder_name: holder_name.into(),
            account_key: "default".into(),
            device_display_name: "miryad".into(),
            auto_join_from: Vec::new(),
            sync_timeout_ms: 30_000,
            ca_cert: None,
        }
    }

    /// Vérifie la cohérence de la configuration (`src/matrix/config.sdd`).
    ///
    /// # Errors
    ///
    /// Retourne [`MatrixError::Config`] nommant le champ fautif.
    pub fn validate(&self) -> Result<(), MatrixError> {
        validate_homeserver_url(&self.homeserver_url)?;
        require_non_blank("store_passphrase", &self.store_passphrase)?;
        require_non_blank("holder_name", &self.holder_name)?;
        require_non_blank("account_key", &self.account_key)?;
        for entry in &self.auto_join_from {
            // Forme actuelle (parties non vides) puis analyseur ruma (issue #132) : le domaine
            // doit être un nom de serveur, pas une URL. L'erreur reste Config nommant le champ.
            auto_join_entry_shape(entry)?;
            if UserId::parse(entry).is_err() {
                return Err(config_error(
                    "auto_join_from",
                    "each entry must be a valid @local:domain server name",
                ));
            }
        }
        if !(SYNC_TIMEOUT_MIN_MS..=SYNC_TIMEOUT_MAX_MS).contains(&self.sync_timeout_ms) {
            return Err(config_error(
                "sync_timeout_ms",
                "must be between 1000 and 120000 milliseconds (inclusive)",
            ));
        }
        if let Some(ca_pem) = &self.ca_cert {
            validate_ca_cert_pem(ca_pem)?;
        }
        Ok(())
    }
}

impl fmt::Debug for MatrixConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MatrixConfig")
            .field("homeserver_url", &self.homeserver_url)
            .field("store_passphrase", &"<redacted>")
            .field("holder_name", &self.holder_name)
            .field("account_key", &self.account_key)
            .field("device_display_name", &self.device_display_name)
            .field("auto_join_from", &self.auto_join_from)
            .field("sync_timeout_ms", &self.sync_timeout_ms)
            .field("ca_cert", &self.ca_cert)
            .finish()
    }
}

const SYNC_TIMEOUT_MIN_MS: u64 = 1_000;
const SYNC_TIMEOUT_MAX_MS: u64 = 120_000;

/// Construit l'erreur de configuration en nommant le champ fautif. Ne cite jamais la valeur
/// (la passphrase est un secret).
fn config_error(field: &str, reason: &str) -> MatrixError {
    MatrixError::Config(format!("{field}: {reason}"))
}

fn validate_homeserver_url(raw: &str) -> Result<(), MatrixError> {
    let url = reqwest::Url::parse(raw).map_err(|_| config_error("homeserver_url", "must be a valid URL"))?;
    match url.scheme() {
        "http" | "https" => Ok(()),
        _ => Err(config_error("homeserver_url", "scheme must be http or https")),
    }
}

fn require_non_blank(field: &str, value: &str) -> Result<(), MatrixError> {
    if value.trim().is_empty() {
        return Err(config_error(field, "must not be blank"));
    }
    Ok(())
}

/// `ca_cert` est un contenu PEM : au moins un bloc `CERTIFICATE` décodable, itéré via
/// `rustls_pki_types::pem::PemObject` comme `validate_ca_cert_pem` de `src/auth/oidc.rs`. Le contenu
/// n'est jamais repris dans l'erreur (un certificat est public, mais la valeur peut être un chemin).
pub(crate) fn validate_ca_cert_pem(ca_pem: &str) -> Result<(), MatrixError> {
    use rustls_pki_types::pem::PemObject as _;

    let decodable =
        rustls_pki_types::CertificateDer::pem_slice_iter(ca_pem.as_bytes()).any(|item| item.is_ok());
    if decodable {
        Ok(())
    } else {
        Err(config_error(
            "ca_cert",
            "must contain at least one decodable PEM CERTIFICATE block",
        ))
    }
}

/// Forme `@local:domaine` d'une entrée `auto_join_from` (parties non vides) — contrôle actuel,
/// complété par l'analyseur ruma de `validate_user_id` (issue #132, 2026-12-12).
fn auto_join_entry_shape(entry: &str) -> Result<(), MatrixError> {
    let malformed = || config_error("auto_join_from", "each entry must have the form @local:domain");
    let rest = entry.strip_prefix('@').ok_or_else(malformed)?;
    match rest.split_once(':') {
        Some((local, domain)) if !local.is_empty() && !domain.is_empty() => Ok(()),
        _ => Err(malformed()),
    }
}

/// Valide au démarrage un identifiant d'utilisateur Matrix `@local:domaine` (issue #132,
/// 2026-12-12) — l'analyseur `ruma` de la connexion. L'hôte l'appelle sur l'identifiant de son
/// bot, qui n'est pas un champ de [`MatrixConfig`].
///
/// # Errors
///
/// [`MatrixError::InvalidId`] portant la valeur si l'identifiant n'est pas un `@local:domaine`
/// valide (nom de serveur, port admis ; un domaine schématisé `https://…` est refusé).
pub fn validate_user_id(user_id: &str) -> Result<(), MatrixError> {
    if UserId::parse(user_id).is_ok() {
        Ok(())
    } else {
        Err(MatrixError::InvalidId(user_id.to_owned()))
    }
}

/// Valide au démarrage un identifiant de salle Matrix `!local:domaine` (issue #132, 2026-12-12) —
/// l'analyseur `ruma` de l'envoi. `ruma` ne vérifie que le sigil `!` et l'absence de NUL : une
/// forme sans domaine comme `!abc` est acceptée. Le `!` seul — préfixe nu que `ruma` accepte —
/// est refusé explicitement en plus. L'hôte l'appelle sur son salon, qui n'est pas un champ de
/// [`MatrixConfig`].
///
/// # Errors
///
/// [`MatrixError::InvalidId`] portant la valeur si le parseur `ruma` refuse l'identifiant (sigil
/// `!` absent, NUL présent) ou si l'identifiant vaut exactement `!` (refus explicite, en plus du
/// parseur).
pub fn validate_room_id(room_id: &str) -> Result<(), MatrixError> {
    if room_id == "!" || RoomId::parse(room_id).is_err() {
        return Err(MatrixError::InvalidId(room_id.to_owned()));
    }
    Ok(())
}

/// Certificat autosigné de test (CA, EC P-256, CN `miryad-test-ca`), généré avec
/// `openssl req -x509 -newkey ec ... -addext basicConstraints=critical,CA:TRUE`.
#[cfg(test)]
pub(crate) const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBmTCCAT+gAwIBAgIUS/jl044BjfBujZFzZ76XwAsH+DkwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwObWlyeWFkLXRlc3QtY2EwIBcNMjYxMDE4MTIxNDI2WhgPMjEy
NjA5MjQxMjE0MjZaMBkxFzAVBgNVBAMMDm1pcnlhZC10ZXN0LWNhMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEae1t/Sqgs155dyLxhCJWC+hkbgXirG7YqszIiDAr
rArolfVlV4otkuF1WUjL8LBdY51iwvOiLUA5PUNS6vXENaNjMGEwHQYDVR0OBBYE
FN/ZPIw0iPGz0W9sAwlW8R8x+tBuMB8GA1UdIwQYMBaAFN/ZPIw0iPGz0W9sAwlW
8R8x+tBuMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMAoGCCqGSM49
BAMCA0gAMEUCIDbvmK7iTdQfhDzlq5+SniME+tGHl3hmbU9TB/TSazRtAiEAu1f8
c2WibRwU9Vt/oNbETA2Rt65qENDqarM+eeO7JuU=
-----END CERTIFICATE-----
";

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> MatrixConfig {
        MatrixConfig::new("https://m.example", "p", "pod-1")
    }

    /// Extrait le message d'une erreur `MatrixError::Config` ; toute autre issue fait échouer le test.
    fn config_error(result: Result<(), MatrixError>) -> String {
        match result {
            Err(MatrixError::Config(message)) => message,
            other => panic!("attendu Err(Config), obtenu : {other:?}"),
        }
    }

    // Scenario: les défauts sont posés par new
    #[test]
    fn new_sets_defaults() {
        let c = MatrixConfig::new("https://m.example", "p", "pod-1");
        assert_eq!(c.homeserver_url, "https://m.example");
        assert_eq!(c.store_passphrase, "p");
        assert_eq!(c.holder_name, "pod-1");
        assert_eq!(c.account_key, "default");
        assert_eq!(c.device_display_name, "miryad");
        assert_eq!(c.auto_join_from, Vec::<String>::new());
        assert_eq!(c.sync_timeout_ms, 30_000);
    }

    #[test]
    fn valid_config_passes_validate() {
        assert!(valid().validate().is_ok());
    }

    // Scenario: validate refuse les valeurs invalides (URL)
    #[test]
    fn validate_refuses_non_http_url() {
        let mut c = valid();
        c.homeserver_url = "ftp://x".into();
        assert!(config_error(c.validate()).contains("homeserver_url"));
    }

    #[test]
    fn validate_refuses_unparsable_url() {
        let mut c = valid();
        c.homeserver_url = "pas une url".into();
        assert!(config_error(c.validate()).contains("homeserver_url"));
    }

    #[test]
    fn validate_refuses_url_without_host() {
        // Pour http/https, le parseur rejette déjà toute URL sans hôte (`empty host`).
        let mut c = valid();
        for raw in ["https:", "http://", "http:"] {
            c.homeserver_url = raw.into();
            assert!(
                config_error(c.validate()).contains("homeserver_url"),
                "entrée : {raw}"
            );
        }
    }

    #[test]
    fn validate_accepts_http_and_https_urls() {
        let mut c = valid();
        c.homeserver_url = "http://m.example:8008".into();
        assert!(c.validate().is_ok());
        c.homeserver_url = "https://m.example".into();
        assert!(c.validate().is_ok());
    }

    // Scenario: validate refuse les valeurs invalides (champs vides après trim)
    #[test]
    fn validate_refuses_blank_holder_name() {
        let mut c = valid();
        c.holder_name = " ".into();
        assert!(config_error(c.validate()).contains("holder_name"));
    }

    #[test]
    fn validate_refuses_blank_store_passphrase() {
        let mut c = valid();
        c.store_passphrase = "   ".into();
        assert!(config_error(c.validate()).contains("store_passphrase"));
    }

    #[test]
    fn validate_refuses_blank_account_key() {
        let mut c = valid();
        c.account_key = " \t ".into();
        assert!(config_error(c.validate()).contains("account_key"));
    }

    // Scenario: validate refuse les valeurs invalides (auto_join_from)
    #[test]
    fn validate_refuses_auto_join_entry_without_at_sign() {
        let mut c = valid();
        c.auto_join_from = vec!["alice".into()];
        assert!(config_error(c.validate()).contains("auto_join_from"));
    }

    #[test]
    fn validate_refuses_auto_join_entry_without_domain() {
        let mut c = valid();
        c.auto_join_from = vec!["@alice".into()];
        assert!(config_error(c.validate()).contains("auto_join_from"));
        c.auto_join_from = vec!["@alice:".into()];
        assert!(config_error(c.validate()).contains("auto_join_from"));
    }

    #[test]
    fn validate_refuses_auto_join_entry_with_empty_local_part() {
        let mut c = valid();
        c.auto_join_from = vec!["@:m.example".into()];
        assert!(config_error(c.validate()).contains("auto_join_from"));
    }

    #[test]
    fn validate_accepts_well_formed_auto_join_entries() {
        let mut c = valid();
        c.auto_join_from = vec!["@alice:m.example".into(), "@bob:other.example".into()];
        assert!(c.validate().is_ok());
    }

    // Scenario: validate_user_id refuse au démarrage ce que la connexion refuserait
    // (amendement 2026-12-12, issue #132) — analyseur ruma de l'identifiant de connexion.
    #[test]
    fn validate_user_id_refuses_what_connection_would_refuse() {
        for bad in ["bot-sans-arobase", "@bot", "@bot:", "@bot:https://matrix.example"] {
            let result = validate_user_id(bad);
            assert!(
                matches!(result, Err(MatrixError::InvalidId(_))),
                "entrée {bad:?} → InvalidId, obtenu : {result:?}"
            );
        }
        assert!(
            validate_user_id("@bot:matrix.example:8448").is_ok(),
            "un domaine avec port est un nom de serveur valide"
        );
    }

    // Scenario: validate_room_id refuse les formes invalides (amendement 2026-12-12, issue #132)
    // — `!` seul est refusé explicitement (le parseur ruma l'accepterait).
    #[test]
    fn validate_room_id_refuses_invalid_forms() {
        for bad in ["!", "#salon:example.org"] {
            let result = validate_room_id(bad);
            assert!(
                matches!(result, Err(MatrixError::InvalidId(_))),
                "entrée {bad:?} → InvalidId, obtenu : {result:?}"
            );
        }
        assert!(
            validate_room_id("!abc:example.org").is_ok(),
            "un identifiant de salle `!local:domaine` est valide"
        );
        assert!(
            validate_room_id("!abc").is_ok(),
            "ruma ne vérifie que le sigil et les NUL : `!abc` sans domaine est accepté"
        );
    }

    // Scenario: auto_join_from refuse un domaine qui n'est pas un nom de serveur (issue #132) —
    // la forme `@local:domaine` passe, l'analyseur ruma non ; l'erreur reste Config nommant le champ.
    #[test]
    fn validate_refuses_auto_join_domain_that_is_not_a_server_name() {
        let mut c = valid();
        c.auto_join_from = vec!["@a:https://matrix.example".into()];
        assert!(config_error(c.validate()).contains("auto_join_from"));
    }

    // Scenario: validate refuse les valeurs invalides (sync_timeout_ms, bornes incluses)
    #[test]
    fn validate_refuses_sync_timeout_below_range() {
        let mut c = valid();
        c.sync_timeout_ms = 10;
        assert!(config_error(c.validate()).contains("sync_timeout_ms"));
        c.sync_timeout_ms = 999;
        assert!(config_error(c.validate()).contains("sync_timeout_ms"));
    }

    #[test]
    fn validate_refuses_sync_timeout_above_range() {
        let mut c = valid();
        c.sync_timeout_ms = 120_001;
        assert!(config_error(c.validate()).contains("sync_timeout_ms"));
    }

    #[test]
    fn validate_accepts_sync_timeout_bounds() {
        let mut c = valid();
        c.sync_timeout_ms = 1_000;
        assert!(c.validate().is_ok());
        c.sync_timeout_ms = 120_000;
        assert!(c.validate().is_ok());
    }

    // Scenario: la passphrase n'apparaît jamais dans Debug
    #[test]
    fn debug_redacts_store_passphrase() {
        let c = MatrixConfig::new("https://m.example", "secret", "pod-1");
        let shown = format!("{c:?}");
        assert!(!shown.contains("secret"), "fuite de passphrase : {shown}");
        assert!(shown.contains("<redacted>"), "absence de <redacted> : {shown}");
    }

    // Scenario: ca_cert est validé comme un contenu PEM (amendement 2026-10-18)
    #[test]
    fn ca_cert_none_passes_validate() {
        let c = valid();
        assert_eq!(c.ca_cert, None);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn ca_cert_file_name_refused_naming_field_without_echoing_value() {
        let mut c = valid();
        c.ca_cert = Some("ca-bundle.pem".into());
        let message = config_error(c.validate());
        assert!(message.contains("ca_cert"), "champ absent : {message}");
        assert!(!message.contains("ca-bundle.pem"), "valeur reprise : {message}");
    }

    #[test]
    fn ca_cert_valid_pem_passes_validate() {
        let mut c = valid();
        c.ca_cert = Some(TEST_CA_PEM.into());
        assert!(c.validate().is_ok());
    }
}
