//! Erreur du client Matrix (`src/matrix/error.sdd`).

use crate::matrix::store::StoreError;

/// Erreur du client Matrix. Chaque variante porte un code `MRD-MATRIX-NNN` ; aucune ne contient
/// de jeton, de passphrase ni de contenu de message.
#[derive(Debug, thiserror::Error)]
pub enum MatrixError {
    /// Configuration invalide.
    #[error("MRD-MATRIX-001: invalid configuration: {0}")]
    Config(String),
    /// Aucune session Matrix pour ce compte.
    #[error("MRD-MATRIX-002: no matrix session for this account (log in or import a session first)")]
    NotLoggedIn,
    /// Erreur du store de chiffrement.
    #[error("MRD-MATRIX-003: store error: {0}")]
    Store(#[from] StoreError),
    /// Échec de connexion.
    #[error("MRD-MATRIX-004: login failed: {0}")]
    Login(String),
    /// Identifiant Matrix mal formé.
    #[error("MRD-MATRIX-005: invalid matrix identifier: {0}")]
    InvalidId(String),
    /// Salon inconnu du compte, non rejoignable, ou refus de permission.
    #[error("MRD-MATRIX-006: room unavailable: {0}")]
    RoomUnavailable(String),
    /// Erreur réseau ou serveur ; `retryable` indique si un nouvel essai a un sens.
    #[error("MRD-MATRIX-007: network error: {message}")]
    Network {
        /// Description sans contenu de message ni jeton.
        message: String,
        /// Vrai si un nouvel essai est pertinent (transport coupé, délai, 5xx, 429).
        retryable: bool,
    },
    /// Toute autre erreur de `matrix-sdk`, non retryable.
    #[error("MRD-MATRIX-008: matrix sdk error: {0}")]
    Sdk(String),
    /// Événement visé par une réponse ou une édition inconnu du serveur, ou illisible pour le
    /// compte ; porte l'identifiant de l'événement, jamais son contenu. Non retryable.
    #[error("MRD-MATRIX-009: event not found: {0}")]
    EventNotFound(String),
    /// Édition d'un événement envoyé par un autre compte (interdit par la spécification Matrix) ;
    /// porte l'identifiant de l'événement. Non retryable.
    #[error("MRD-MATRIX-010: not the author of event: {0}")]
    NotAuthor(String),
    /// Session Matrix refusée par le serveur (jeton inconnu, compte désactivé ou verrouillé) :
    /// il faut se connecter ou importer une nouvelle session. Non retryable (amendement
    /// 2026-12-14, issue #130).
    #[error("MRD-MATRIX-011: matrix session rejected by the server: log in or import a new session")]
    SessionRejected,
    /// Invitation en attente : la salle doit d'abord être rejointe par `join_room` ; porte
    /// l'identifiant de salle. Non retryable (amendement 2026-12-14, issue #131). Décidée par
    /// ./client.rs et ./sync.rs, jamais par `from_sdk`.
    #[error("MRD-MATRIX-012: invitation pending, accept it with join_room first: {0}")]
    InvitePending(String),
    /// Le store de chiffrement appartient à un autre compte/appareil que la session ; `expected`
    /// et `got` sont `@user:serveur/APPAREIL`, ni jeton ni clé. Non retryable (amendement
    /// 2026-12-14, issue #131).
    #[error(
        "MRD-MATRIX-013: crypto store belongs to {expected}, session is {got}: use a new account_key or reset_store"
    )]
    StoreMismatch {
        /// Identifiant `@user:serveur/APPAREIL` du store.
        expected: String,
        /// Identifiant `@user:serveur/APPAREIL` de la session.
        got: String,
    },
    /// Le serveur détient des clés à usage unique que ce store ne connaît pas : `reset_store`
    /// puis connexion avec un appareil neuf. Non retryable (amendement 2026-12-14, issue #131).
    /// Décidée par ./client.rs et ./sync.rs, jamais par `from_sdk`.
    #[error(
        "MRD-MATRIX-014: server already holds one-time keys this crypto store does not know: reset_store and log in with a new device"
    )]
    StoreKeysConflict,
    /// La passphrase du store ne déchiffre pas le cipher existant : restaurer le store ou
    /// `reset_store`. Non retryable (amendement 2026-12-14, issue #131). Décidée par ./client.rs,
    /// jamais par `from_sdk`.
    #[error("MRD-MATRIX-015: store passphrase does not open this crypto store: restore it or reset_store")]
    StorePassphrase,
    /// Utilisateur inconnu du homeserver : l'invitation le vise, le serveur ne le connaît pas.
    /// Non retryable (amendement 2026-12-23, issue #150). Décidée par ./client.rs, jamais par
    /// `from_sdk`.
    #[error("MRD-MATRIX-016: unknown user on the homeserver: {0}")]
    UnknownUser(String),
    /// Droits insuffisants dans la salle : le compte n'a pas le droit d'inviter ou de retirer.
    /// Non retryable (amendement 2026-12-23, issue #150). Décidée par ./client.rs, jamais par
    /// `from_sdk`.
    #[error("MRD-MATRIX-017: insufficient rights in room: {0}")]
    InsufficientRights(String),
    /// Alias pris par un salon inutilisable : le compte n'en est pas membre, ou le salon n'est
    /// pas chiffré. Non retryable (amendement 2026-12-23, issue #150). Décidée par
    /// ./client.rs, jamais par `from_sdk`.
    #[error("MRD-MATRIX-018: room alias taken by an unusable room (not a member, or not encrypted): {0}")]
    AliasTaken(String),
}

impl MatrixError {
    /// Vrai si un nouvel essai de l'opération a un sens (décision consommée par `matrix_send`).
    #[must_use]
    pub fn retryable(&self) -> bool {
        match self {
            Self::Network { retryable, .. } => *retryable,
            Self::Store(StoreError::Db(_)) => true,
            _ => false,
        }
    }
}

/// Traduit une erreur `matrix-sdk` en [`MatrixError`] (`src/matrix/error.sdd`). La décision se
/// fait par le statut HTTP et le type de transport, jamais par sous-chaîne de message.
pub(crate) fn from_sdk(e: &matrix_sdk::Error) -> MatrixError {
    match e {
        matrix_sdk::Error::Http(http) => from_http(http),
        // Amendement 2026-12-12 (issue #129) : erreurs transitoires non-HTTP du SDK — requête
        // dédupliquée dont l'exécution partagée a échoué, délai dépassé — retryables (un nouvel
        // essai rend la cause réelle), message fixe sans contenu (src/matrix/error.sdd `Must`).
        matrix_sdk::Error::ConcurrentRequestFailed => MatrixError::Network {
            message: "a concurrent request failed".into(),
            retryable: true,
        },
        matrix_sdk::Error::Timeout => MatrixError::Network {
            message: "timed out".into(),
            retryable: true,
        },
        // Amendement 2026-12-14 (issue #131) : le store de chiffrement appartient à un autre
        // appareil ; les autres erreurs du store restent `Sdk`.
        matrix_sdk::Error::CryptoStoreError(inner) => from_crypto_store(inner),
        // La restauration d'une session emballe la même erreur dans `OlmError` (mesuré au banc).
        matrix_sdk::Error::OlmError(olm) => match olm.as_ref() {
            matrix_sdk_crypto::OlmError::Store(inner) => from_crypto_store(inner),
            _ => MatrixError::Sdk(e.to_string()),
        },
        _ => MatrixError::Sdk(e.to_string()),
    }
}

/// Traduit une erreur du store de chiffrement du SDK (`src/matrix/error.sdd`, amendement
/// 2026-12-14) : un store d'un autre appareil est nommé (`@user:serveur/APPAREIL` par côté, ni
/// jeton ni clé) ; toute autre erreur du store reste `Sdk`.
fn from_crypto_store(e: &matrix_sdk_crypto::store::CryptoStoreError) -> MatrixError {
    match e {
        matrix_sdk_crypto::store::CryptoStoreError::MismatchedAccount { expected, got } => {
            MatrixError::StoreMismatch {
                expected: format!("{}/{}", expected.0, expected.1),
                got: format!("{}/{}", got.0, got.1),
            }
        }
        _ => MatrixError::Sdk(e.to_string()),
    }
}

fn from_http(e: &matrix_sdk::HttpError) -> MatrixError {
    match e {
        matrix_sdk::HttpError::Cached(inner) => from_http(inner),
        matrix_sdk::HttpError::Reqwest(transport)
            if transport.is_timeout() || transport.is_connect() || transport.is_request() =>
        {
            MatrixError::Network {
                message: "connection failed or timed out".into(),
                retryable: true,
            }
        }
        // Amendement 2026-12-14 (issue #130) : le jeton de rafraîchissement a été refusé.
        matrix_sdk::HttpError::RefreshToken(refresh) => from_refresh(refresh),
        _ => match e.as_client_api_error() {
            Some(api) => from_api(api),
            None => MatrixError::Sdk(e.to_string()),
        },
    }
}

/// Traduit un jeton de rafraîchissement refusé (`src/matrix/error.sdd`, amendement 2026-12-14) :
/// sans jeton de rafraîchissement, la session est rejetée ; `MatrixAuth` se traduit comme une
/// erreur HTTP mais tout `4xx` hors `429` devient `SessionRejected` ; `OAuth` ne rejette la
/// session que si le serveur répond `invalid_grant`.
fn from_refresh(e: &matrix_sdk::RefreshTokenError) -> MatrixError {
    match e {
        matrix_sdk::RefreshTokenError::RefreshTokenRequired => MatrixError::SessionRejected,
        matrix_sdk::RefreshTokenError::MatrixAuth(inner) => from_refresh_matrix_auth(inner),
        matrix_sdk::RefreshTokenError::OAuth(oauth) => {
            if oauth_refresh_rejected(oauth) {
                MatrixError::SessionRejected
            } else {
                MatrixError::Network {
                    message: "oauth token refresh failed".into(),
                    retryable: true,
                }
            }
        }
    }
}

/// `MatrixAuth` d'un rafraîchissement (`src/matrix/error.sdd`, amendement 2026-12-14) : tout
/// `4xx` hors `429` devient `SessionRejected` ; transport, `5xx` et `429` restent la traduction
/// HTTP normale (`Network` retryable, etc.).
fn from_refresh_matrix_auth(e: &matrix_sdk::HttpError) -> MatrixError {
    if let Some(api) = e.as_client_api_error() {
        let status = api.status_code.as_u16();
        if (400..500).contains(&status) && status != 429 {
            return MatrixError::SessionRejected;
        }
    }
    from_http(e)
}

/// Vrai si le serveur OAuth a refusé le rafraîchissement avec `invalid_grant` : la session est
/// rejetée, pas un échec transitoire (`src/matrix/error.sdd`, amendement 2026-12-14). Même
/// décision que le SDK dans son chemin de rafraîchissement.
fn oauth_refresh_rejected(e: &matrix_sdk::authentication::oauth::OAuthError) -> bool {
    use matrix_sdk::authentication::oauth::error::{BasicErrorResponseType, RequestTokenError};
    matches!(
        e,
        matrix_sdk::authentication::oauth::OAuthError::RefreshToken(
            RequestTokenError::ServerResponse(response)
        ) if *response.error() == BasicErrorResponseType::InvalidGrant
    )
}

/// Décision sur une erreur API Matrix (`src/matrix/error.sdd`, amendement 2026-12-14) : l'`errcode`
/// est décidée **avant** le statut HTTP — `M_UNKNOWN_TOKEN`, `M_USER_DEACTIVATED`,
/// `M_USER_LOCKED`, ou tout statut `401`, rejettent la session ; le reste suit le statut.
fn from_api(api: &matrix_sdk::ruma::api::error::Error) -> MatrixError {
    let session_refused = api.error_kind().is_some_and(|kind| {
        matches!(
            kind,
            matrix_sdk::ruma::api::error::ErrorKind::UnknownToken(_)
                | matrix_sdk::ruma::api::error::ErrorKind::UserDeactivated
                | matrix_sdk::ruma::api::error::ErrorKind::UserLocked
        )
    });
    if session_refused || api.status_code.as_u16() == 401 {
        return MatrixError::SessionRejected;
    }
    from_status(api.status_code.as_u16())
}

fn from_status(status: u16) -> MatrixError {
    match status {
        429 => MatrixError::Network {
            message: "rate limited (HTTP 429)".into(),
            retryable: true,
        },
        500..=599 => MatrixError::Network {
            message: format!("server error (HTTP {status})"),
            retryable: true,
        },
        403 => MatrixError::RoomUnavailable("forbidden (HTTP 403)".into()),
        404 => MatrixError::RoomUnavailable("not found (HTTP 404)".into()),
        _ => MatrixError::Sdk(format!("HTTP {status}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use matrix_sdk::HttpError;
    use ruma::api::EndpointError;
    use ruma::api::error::FromHttpResponseError;
    use sea_orm::DbErr;
    use std::sync::Arc;

    /// `HttpError` API construite par le chemin public réel : réponse HTTP → `RumaApiError`
    /// (`from_http_response` de ruma, qui garde le statut même pour un corps non-JSON).
    fn api_http_error(status: u16, body: &str) -> HttpError {
        let response = ruma::exports::http::Response::builder()
            .status(status)
            .body(body.as_bytes())
            .expect("réponse de test valide");
        let api_error = matrix_sdk::RumaApiError::from_http_response(response);
        HttpError::Api(Box::new(FromHttpResponseError::Server(api_error)))
    }

    /// Erreur `matrix-sdk` construite par le chemin public réel (voir `api_http_error`).
    fn sdk_http(status: u16, body: &str) -> matrix_sdk::Error {
        matrix_sdk::Error::Http(Box::new(api_http_error(status, body)))
    }

    /// `matrix_sdk::Error` portant un `HttpError::RefreshToken` (amendement 2026-12-14).
    fn sdk_refresh_token(refresh: matrix_sdk::RefreshTokenError) -> matrix_sdk::Error {
        matrix_sdk::Error::Http(Box::new(HttpError::RefreshToken(refresh)))
    }

    /// `matrix_sdk::Error` portant une erreur OAuth de rafraîchissement avec `error` donné
    /// (amendement 2026-12-14 : seul `invalid_grant` rejette la session).
    fn sdk_oauth_refresh(
        error: matrix_sdk::authentication::oauth::error::BasicErrorResponseType,
    ) -> matrix_sdk::Error {
        use matrix_sdk::authentication::oauth::error::{RequestTokenError, StandardErrorResponse};
        let oauth = matrix_sdk::authentication::oauth::OAuthError::RefreshToken(
            RequestTokenError::ServerResponse(StandardErrorResponse::new(error, None, None)),
        );
        sdk_refresh_token(matrix_sdk::RefreshTokenError::OAuth(Arc::new(oauth)))
    }

    // Scenario: les codes sont stables
    #[test]
    fn codes_are_stable() {
        let cases = [
            (MatrixError::Config("x".into()), "MRD-MATRIX-001"),
            (MatrixError::NotLoggedIn, "MRD-MATRIX-002"),
            (
                MatrixError::Store(StoreError::Cipher("x".into())),
                "MRD-MATRIX-003",
            ),
            (MatrixError::Login("x".into()), "MRD-MATRIX-004"),
            (MatrixError::InvalidId("x".into()), "MRD-MATRIX-005"),
            (MatrixError::RoomUnavailable("x".into()), "MRD-MATRIX-006"),
            (
                MatrixError::Network {
                    message: "x".into(),
                    retryable: true,
                },
                "MRD-MATRIX-007",
            ),
            (MatrixError::Sdk("x".into()), "MRD-MATRIX-008"),
            (MatrixError::EventNotFound("$ev".into()), "MRD-MATRIX-009"),
            (MatrixError::NotAuthor("$ev".into()), "MRD-MATRIX-010"),
        ];
        for (err, code) in cases {
            let msg = err.to_string();
            assert!(msg.starts_with(code), "attendu préfixe {code}, obtenu : {msg}");
        }
    }

    // Scenario: les codes sont stables — Display d'EventNotFound/NotAuthor porte l'identifiant de
    // l'événement, jamais son contenu (amendement 2026-11-16, issue #87).
    #[test]
    fn event_variants_display_carries_event_id_not_content() {
        let msg = MatrixError::EventNotFound("$AbCdef:example.org".into()).to_string();
        assert_eq!(
            msg, "MRD-MATRIX-009: event not found: $AbCdef:example.org",
            "Display d'EventNotFound"
        );
        let msg = MatrixError::NotAuthor("$AbCdef:example.org".into()).to_string();
        assert_eq!(
            msg, "MRD-MATRIX-010: not the author of event: $AbCdef:example.org",
            "Display de NotAuthor"
        );
    }

    // Scenario: la retryabilité suit le type d'erreur
    #[test]
    fn retryable_follows_error_kind() {
        let cases = [
            (
                MatrixError::Network {
                    message: "x".into(),
                    retryable: true,
                },
                true,
            ),
            (
                MatrixError::Network {
                    message: "x".into(),
                    retryable: false,
                },
                false,
            ),
            (MatrixError::RoomUnavailable("x".into()), false),
            (MatrixError::Login("x".into()), false),
            (
                MatrixError::Store(StoreError::Db(DbErr::Custom("boom".into()))),
                true,
            ),
            (MatrixError::Store(StoreError::Cipher("x".into())), false),
            (MatrixError::EventNotFound("$ev".into()), false),
            (MatrixError::NotAuthor("$ev".into()), false),
        ];
        for (err, expected) in cases {
            assert_eq!(err.retryable(), expected, "variante : {err}");
        }
    }

    // Scenario: 429 et 5xx sont retryables, 403 et 404 ne le sont pas
    #[test]
    fn from_sdk_429_is_retryable_network() {
        let err = from_sdk(&sdk_http(
            429,
            r#"{"errcode":"M_LIMIT_EXCEEDED","error":"Too many requests","retry_after_ms":1000}"#,
        ));
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "obtenu : {err:?}"
        );
    }

    #[test]
    fn from_sdk_502_is_retryable_network() {
        // Corps non-JSON, comme le renvoie un reverse proxy : le statut doit tout de même passer.
        let err = from_sdk(&sdk_http(502, "<html>Bad Gateway</html>"));
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "obtenu : {err:?}"
        );
    }

    #[test]
    fn from_sdk_403_is_room_unavailable() {
        let err = from_sdk(&sdk_http(403, r#"{"errcode":"M_FORBIDDEN","error":"Forbidden"}"#));
        assert!(matches!(err, MatrixError::RoomUnavailable(_)), "obtenu : {err:?}");
    }

    #[test]
    fn from_sdk_404_is_room_unavailable() {
        let err = from_sdk(&sdk_http(404, r#"{"errcode":"M_NOT_FOUND","error":"Not found"}"#));
        assert!(matches!(err, MatrixError::RoomUnavailable(_)), "obtenu : {err:?}");
    }

    // Scenario: les erreurs transitoires du SDK sont retryables (amendement 2026-12-12,
    // issue #129) — `ConcurrentRequestFailed` (requête dédupliquée dont l'exécution partagée a
    // échoué) et `Timeout` rendent `Network { retryable: true }`, message fixe.
    #[test]
    fn from_sdk_transient_sdk_errors_are_retryable_network() {
        let cases = [
            matrix_sdk::Error::ConcurrentRequestFailed,
            matrix_sdk::Error::Timeout,
        ];
        for err in cases {
            let translated = from_sdk(&err);
            assert!(
                matches!(translated, MatrixError::Network { retryable: true, .. }),
                "erreur transitoire du SDK → Network {{ retryable: true }}, obtenu : {translated:?}"
            );
        }
    }

    // Amendement 2026-12-14 (#130, #131) : les codes `-011` à `-015` sont stables.
    #[test]
    fn new_variant_codes_are_stable() {
        let cases = [
            (MatrixError::SessionRejected, "MRD-MATRIX-011"),
            (MatrixError::InvitePending("!room:x".into()), "MRD-MATRIX-012"),
            (
                MatrixError::StoreMismatch {
                    expected: "@bot:x/A".into(),
                    got: "@bot:x/B".into(),
                },
                "MRD-MATRIX-013",
            ),
            (MatrixError::StoreKeysConflict, "MRD-MATRIX-014"),
            (MatrixError::StorePassphrase, "MRD-MATRIX-015"),
        ];
        for (err, code) in cases {
            let msg = err.to_string();
            assert!(msg.starts_with(code), "attendu préfixe {code}, obtenu : {msg}");
        }
    }

    // Amendement 2026-12-14 : les cinq variantes neuves sont toutes non retryables (`Must`).
    #[test]
    fn new_variants_are_not_retryable() {
        let cases = [
            MatrixError::SessionRejected,
            MatrixError::InvitePending("!room:x".into()),
            MatrixError::StoreMismatch {
                expected: "@bot:x/A".into(),
                got: "@bot:x/B".into(),
            },
            MatrixError::StoreKeysConflict,
            MatrixError::StorePassphrase,
        ];
        for err in cases {
            assert!(!err.retryable(), "variante non retryable : {err}");
        }
    }

    // Amendement 2026-12-23 (issue #150) : les codes `-016` à `-018` sont stables, Display exact
    // au caractère près (égalité stricte, comme pour `-009`/`-010`).
    #[test]
    fn issue_150_variant_codes_and_displays_are_stable() {
        let cases = [
            (
                MatrixError::UnknownUser("@ana:example.org".into()),
                "MRD-MATRIX-016: unknown user on the homeserver: @ana:example.org",
            ),
            (
                MatrixError::InsufficientRights("!room:example.org".into()),
                "MRD-MATRIX-017: insufficient rights in room: !room:example.org",
            ),
            (
                MatrixError::AliasTaken("#alertes:example.org".into()),
                "MRD-MATRIX-018: room alias taken by an unusable room (not a member, or not \
                 encrypted): #alertes:example.org",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "Display de {err:?}");
        }
    }

    // Amendement 2026-12-23 (issue #150) : les trois variantes neuves sont toutes non
    // retryables (`Must`) — décidées par ./client.rs, jamais par `from_sdk`.
    #[test]
    fn issue_150_variants_are_not_retryable() {
        let cases = [
            MatrixError::UnknownUser("@ana:example.org".into()),
            MatrixError::InsufficientRights("!room:example.org".into()),
            MatrixError::AliasTaken("#alertes:example.org".into()),
        ];
        for err in cases {
            assert!(!err.retryable(), "variante non retryable : {err}");
        }
    }

    // Scenario: un jeton refusé n'est pas une salle inaccessible (2026-12-14)
    #[test]
    fn from_sdk_refused_token_is_session_rejected() {
        let cases = [
            (
                401,
                r#"{"errcode":"M_UNKNOWN_TOKEN","error":"Expired access token"}"#,
            ),
            (
                403,
                r#"{"errcode":"M_USER_DEACTIVATED","error":"User has been deactivated"}"#,
            ),
            (401, r#"{"errcode":"M_USER_LOCKED","error":"Account locked"}"#),
        ];
        for (status, body) in cases {
            let err = from_sdk(&sdk_http(status, body));
            assert!(
                matches!(err, MatrixError::SessionRejected),
                "HTTP {status} {body} → SessionRejected, obtenu : {err:?}"
            );
            assert!(!err.retryable(), "SessionRejected n'est pas retryable : {err}");
        }
        // 403 M_FORBIDDEN reste RoomUnavailable.
        let err = from_sdk(&sdk_http(403, r#"{"errcode":"M_FORBIDDEN","error":"Forbidden"}"#));
        assert!(
            matches!(err, MatrixError::RoomUnavailable(_)),
            "403 M_FORBIDDEN → RoomUnavailable, obtenu : {err:?}"
        );
    }

    // Scenario: un rafraîchissement refusé est une session rejetée (2026-12-14)
    #[test]
    fn from_sdk_refused_refresh_is_session_rejected() {
        let err = from_sdk(&sdk_refresh_token(
            matrix_sdk::RefreshTokenError::RefreshTokenRequired,
        ));
        assert!(
            matches!(err, MatrixError::SessionRejected),
            "RefreshTokenRequired → SessionRejected, obtenu : {err:?}"
        );

        let err = from_sdk(&sdk_refresh_token(matrix_sdk::RefreshTokenError::MatrixAuth(
            Arc::new(api_http_error(
                403,
                r#"{"errcode":"M_FORBIDDEN","error":"Forbidden"}"#,
            )),
        )));
        assert!(
            matches!(err, MatrixError::SessionRejected),
            "MatrixAuth 403 → SessionRejected, obtenu : {err:?}"
        );

        // Corps non-JSON, comme le renvoie un reverse proxy : le statut doit tout de même passer.
        let err = from_sdk(&sdk_refresh_token(matrix_sdk::RefreshTokenError::MatrixAuth(
            Arc::new(api_http_error(502, "<html>Bad Gateway</html>")),
        )));
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "MatrixAuth 502 → Network {{ retryable: true }}, obtenu : {err:?}"
        );
    }

    // Scenario: un magasin d'un autre appareil est nommé (2026-12-14)
    #[test]
    fn from_sdk_mismatched_account_names_both_devices() {
        let user = matrix_sdk::ruma::UserId::parse("@bot:x").expect("identifiant valide");
        let device_a: matrix_sdk::ruma::OwnedDeviceId = "A".into();
        let device_b: matrix_sdk::ruma::OwnedDeviceId = "B".into();
        let store_error = matrix_sdk_crypto::store::CryptoStoreError::MismatchedAccount {
            expected: (user.clone(), device_a),
            got: (user, device_b),
        };
        let err = from_sdk(&matrix_sdk::Error::CryptoStoreError(Box::new(store_error)));
        assert!(
            matches!(err, MatrixError::StoreMismatch { .. }),
            "MismatchedAccount → StoreMismatch, obtenu : {err:?}"
        );
        assert_eq!(
            err.to_string(),
            "MRD-MATRIX-013: crypto store belongs to @bot:x/A, session is @bot:x/B: \
             use a new account_key or reset_store",
            "le message cite les deux appareils et reset_store"
        );
    }

    // Scenario: un magasin d'un autre appareil est nommé — chemin réel de la restauration : le SDK
    // emballe le désaccord dans `OlmError::Store` (mesuré au banc, issue #131).
    #[test]
    fn from_sdk_mismatch_wrapped_in_olm_error_is_store_mismatch() {
        let mismatch = matrix_sdk_crypto::store::CryptoStoreError::MismatchedAccount {
            expected: ("@bot:x".try_into().expect("identifiant"), "A".into()),
            got: ("@bot:x".try_into().expect("identifiant"), "B".into()),
        };
        let err = from_sdk(&matrix_sdk::Error::OlmError(Box::new(
            matrix_sdk_crypto::OlmError::Store(mismatch),
        )));
        assert!(
            matches!(&err, MatrixError::StoreMismatch { expected, got } if expected == "@bot:x/A" && got == "@bot:x/B"),
            "obtenu : {err:?}"
        );
    }

    // Must (amendement 2026-12-14) : OAuth — le serveur qui répond `invalid_grant` rejette la
    // session ; toute autre erreur OAuth est retryable. Pas de Scenario dédié : le Must est le
    // contrat.
    #[test]
    fn from_sdk_oauth_rejects_only_invalid_grant() {
        let err = from_sdk(&sdk_oauth_refresh(
            matrix_sdk::authentication::oauth::error::BasicErrorResponseType::InvalidGrant,
        ));
        assert!(
            matches!(err, MatrixError::SessionRejected),
            "invalid_grant → SessionRejected, obtenu : {err:?}"
        );

        let err = from_sdk(&sdk_oauth_refresh(
            matrix_sdk::authentication::oauth::error::BasicErrorResponseType::InvalidRequest,
        ));
        assert!(
            matches!(err, MatrixError::Network { retryable: true, .. }),
            "autre erreur OAuth → Network {{ retryable: true }}, obtenu : {err:?}"
        );
    }
}
