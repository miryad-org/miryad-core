//! Taxonomie d'erreur du client System One : configuration, transport, statut HTTP rejeté,
//! réponse invalide, sous codes `MRD-SYSTEMONE-NNN`. Compile seulement sous la feature `systemone`.

use thiserror::Error;

/// Erreur du client `systemone`. Seul `client.rs` construit ces variantes.
///
/// `reqwest::Error` embarqué interdit `Clone` et `PartialEq` : le type n'implémente que `Error`
/// (derive) et `Debug` (à la main — la variante `Status` rend `body` sous la forme `<redacted>`,
/// amendement audit-7 ; les autres variantes gardent le rendu du derive). Pas de
/// `From<reqwest::Error>` : le client choisit explicitement la variante.
#[derive(Error)]
pub enum SystemOneError {
    /// `MRD-SYSTEMONE-001` — `Config` : `base_url`, `timeout_secs` ou schéma refusés à la
    /// construction du client.
    #[error("MRD-SYSTEMONE-001: invalid configuration: {0}")]
    Config(String),
    /// `MRD-SYSTEMONE-002` — `Transport` : échec réseau ou délai dépassé pendant `ask`.
    #[error("MRD-SYSTEMONE-002: transport error: {0}")]
    Transport(reqwest::Error),
    /// `MRD-SYSTEMONE-003` — `Status` : réponse hors `2xx`. `body` est tronqué à 512 caractères
    /// par le client à la construction, jamais par cette erreur.
    #[error("MRD-SYSTEMONE-003: system one rejected request (status {status})")]
    Status {
        /// Code numérique observé sur la réponse.
        status: u16,
        /// Début du corps de réponse, tronqué à 512 caractères.
        body: String,
    },
    /// `MRD-SYSTEMONE-004` — `InvalidResponse` : réponse `2xx` non désérialisable en
    /// `SystemOneResponse`, ou corps illisible.
    #[error("MRD-SYSTEMONE-004: invalid response: {0}")]
    InvalidResponse(String),
}

impl std::fmt::Debug for SystemOneError {
    /// `Status` rend `body` sous la forme `<redacted>` (amendement audit-7) ; les autres
    /// variantes conservent le rendu du derive.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Config(message) => f.debug_tuple("Config").field(message).finish(),
            Self::Transport(err) => f.debug_tuple("Transport").field(err).finish(),
            Self::Status { status, .. } => f
                .debug_struct("Status")
                .field("status", status)
                .field("body", &"<redacted>")
                .finish(),
            Self::InvalidResponse(message) => f.debug_tuple("InvalidResponse").field(message).finish(),
        }
    }
}

impl SystemOneError {
    /// Indique si rejouer la requête peut aboutir. `Config` et `InvalidResponse` sont
    /// déterministes ; `Transport` n'est retryable que sur délai ou connexion ; `Status` l'est
    /// pour `429`, `529` et tout `5xx`.
    #[must_use]
    pub fn retryable(&self) -> bool {
        match self {
            Self::Config(_) | Self::InvalidResponse(_) => false,
            Self::Transport(err) => err.is_timeout() || err.is_connect(),
            Self::Status { status, .. } => *status == 429 || *status == 529 || *status >= 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SystemOneError;

    /// Scenario « les codes et messages sont stables » : une variante de chaque sorte, chaque
    /// `to_string()` commence par son code `MRD-SYSTEMONE-001` à `-004`.
    #[test]
    fn codes_et_messages_sont_stables() {
        let Err(builder_err) = reqwest::Client::new().get("http://[::1").build() else {
            panic!("une URL invalide devait échouer à la construction de la requête");
        };
        let cases = [
            (
                SystemOneError::Config("x".to_string()),
                "MRD-SYSTEMONE-001: invalid configuration: x",
            ),
            (
                SystemOneError::Transport(builder_err),
                "MRD-SYSTEMONE-002: transport error: ",
            ),
            (
                SystemOneError::Status {
                    status: 422,
                    body: "boom".to_string(),
                },
                "MRD-SYSTEMONE-003: system one rejected request (status 422)",
            ),
            (
                SystemOneError::InvalidResponse("y".to_string()),
                "MRD-SYSTEMONE-004: invalid response: y",
            ),
        ];
        for (err, prefix) in cases {
            let rendered = err.to_string();
            assert!(
                rendered.starts_with(prefix),
                "rendu inattendu, préfixe attendu `{prefix}` : {rendered}"
            );
        }
    }

    /// Scenario « la retryabilité suit le statut » : `429`, `529`, `500`, `503` retryables ;
    /// `401`, `422`, `404` non retryables.
    #[test]
    fn retryabilite_suit_le_statut() {
        let status = |status: u16| SystemOneError::Status {
            status,
            body: String::new(),
        };
        for code in [429, 529, 500, 503] {
            assert!(status(code).retryable(), "{code} doit être retryable");
        }
        for code in [401, 422, 404] {
            assert!(!status(code).retryable(), "{code} ne doit pas être retryable");
        }
    }

    /// Scenario « config et réponse invalides ne se rejouent pas » : `Config` et
    /// `InvalidResponse` ne sont jamais retryables.
    #[test]
    fn config_et_reponse_invalides_ne_se_rejouent_pas() {
        assert!(!SystemOneError::Config("x".to_string()).retryable());
        assert!(!SystemOneError::InvalidResponse("y".to_string()).retryable());
    }

    /// Scenario « le message d'une erreur de statut ne contient pas le corps (audit-7a) » :
    /// le `Display` vaut `MRD-SYSTEMONE-003: system one rejected request (status 400)` et ne
    /// contient pas le corps ; le champ `body` reste lisible par accès direct.
    #[test]
    fn message_erreur_de_statut_sans_corps() {
        let err = SystemOneError::Status {
            status: 400,
            body: "secret-du-serveur".to_string(),
        };
        let rendu = err.to_string();
        assert_eq!(
            rendu,
            "MRD-SYSTEMONE-003: system one rejected request (status 400)"
        );
        assert!(
            !rendu.contains("secret-du-serveur"),
            "le corps ne doit pas paraître dans le message : {rendu}"
        );
        assert!(matches!(
            &err,
            SystemOneError::Status { body, .. } if body == "secret-du-serveur"
        ));
    }

    /// Scenario « le Debug d'une erreur de statut ne contient pas le corps (audit-7c) » :
    /// `{:?}` contient `400` et `<redacted>` et ne contient pas le corps.
    #[test]
    fn debug_erreur_de_statut_sans_corps() {
        let err = SystemOneError::Status {
            status: 400,
            body: "secret-du-serveur".to_string(),
        };
        let rendu = format!("{err:?}");
        assert!(rendu.contains("400"), "le statut doit paraître : {rendu}");
        assert!(
            rendu.contains("<redacted>"),
            "le corps doit être masqué : {rendu}"
        );
        assert!(
            !rendu.contains("secret-du-serveur"),
            "le corps ne doit pas paraître dans le Debug : {rendu}"
        );
    }

    /// Le `Debug` des autres variantes garde le rendu du derive (complément audit-7 de la spec :
    /// `Config("x")`, `Transport(..)`, `InvalidResponse("y")`) — le `Debug` manuel ne change que
    /// la variante `Status`.
    #[test]
    fn autres_variantes_gardent_le_rendu_du_derive() {
        assert_eq!(
            format!("{:?}", SystemOneError::Config("x".to_string())),
            "Config(\"x\")"
        );
        assert_eq!(
            format!("{:?}", SystemOneError::InvalidResponse("y".to_string())),
            "InvalidResponse(\"y\")"
        );
        let Err(builder_err) = reqwest::Client::new().get("http://[::1").build() else {
            panic!("une URL invalide devait échouer à la construction de la requête");
        };
        let rendu = format!("{:?}", SystemOneError::Transport(builder_err));
        assert!(
            rendu.starts_with("Transport(") && rendu.ends_with(')'),
            "forme tuple attendue : {rendu}"
        );
    }
}
