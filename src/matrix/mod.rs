//! Client Matrix de **bot** (feature `matrix`, désactivée par défaut) : se connecter, envoyer, lire
//! (historique et flux) et rejoindre une salle, sans logique de conversation — la couche chatbot
//! consomme [`MatrixEventHandler`](crate::matrix::MatrixEventHandler).
//!
//! Construit sur `matrix-sdk` **`0.19`** : l'ancien pin `0.18` et le conflit annoncé entre
//! `matrix-sdk` et SeaORM ont disparu. Pour `libsqlite3-sys`, cas relevé par un hôte : si la
//! résolution choisit `0.40.0` pour une dépendance sqlite de l'hôte et que la construction échoue,
//! `cargo update -p libsqlite3-sys --precise 0.38.2`. La feature `matrix` elle-même n'impose aucun
//! épinglage. Aucune feature `sqlite` de `matrix-sdk` n'est activée : l'état de chiffrement vit
//! dans la base de l'application ([`store`](crate::matrix::store)). L'API publique n'expose aucun
//! type de `matrix-sdk` ni de `ruma`.
//!
//! # Déploiement requis
//!
//! Une base de données déjà présente, et les migrations de [`store::migrations`](crate::matrix::store::migrations) appliquées par
//! [`crate::migration::Migrator`]. Le homeserver visé est Palpo derrière MAS (authentification
//! déléguée) : connexion interactive par [`MatrixClient::login_with_device_code`](crate::matrix::MatrixClient::login_with_device_code), ou session
//! importée par [`MatrixClient::import_session`](crate::matrix::MatrixClient::import_session) (repli automatisable).
//!
//! # Limite
//!
//! Le sync démarre par un sync initial sans jeton : **les messages reçus pendant une coupure ne sont
//! pas rattrapés** (une trace `info` l'annonce au démarrage). Sous les features `matrix` et `events`,
//! ces messages ne deviennent jamais des événements : la même limite vaut pour le pont d'événements.
//! Un message peut être remis deux fois après une bascule de bail : le handler doit être idempotent.
//! Détails et décisions : `dsd/miryad-core/matrix.md`.

pub mod client;
pub mod config;
mod device_code;
pub mod error;
#[cfg(all(feature = "matrix", feature = "events"))]
pub mod events;
// allow: `session::clear` n'a pas encore d'appelant de production (src/matrix/session.sdd) ; à retirer à son arrivée.
#[allow(dead_code)]
mod session;
pub mod store;
pub mod sync;
// Faux homeserver Matrix public (src/matrix/testing.sdd) : tests de la crate et des hôtes
// (issue #150). Feature `matrix-test` pour les hôtes ; `cfg(test)` pour les tests unitaires.
#[cfg(any(test, feature = "matrix-test"))]
pub mod testing;
// Fournisseur TLS `ring` du client (src/matrix/tls.sdd) : appelé par `build_client`, privé.
mod tls;

pub use client::{MatrixClient, MessageKind, MessageRelation, SessionImport};
pub use config::{MatrixConfig, validate_room_id, validate_user_id};
pub use device_code::DeviceCodePrompt;
pub use error::MatrixError;
#[cfg(all(feature = "matrix", feature = "events"))]
pub use events::{
    MATRIX_BODY_MAX_BYTES, MATRIX_MESSAGE_KIND, MatrixAudienceRule, MatrixEventsBridge, register_matrix_kind,
};
pub use sync::{MatrixEventHandler, MatrixMessage};

#[cfg(test)]
mod tests {
    /// Scenario « les chemins plats existent » : les types ré-exportés à plat résolvent sans
    /// nommer les sous-modules. Compilation seule. Sous `matrix` et `events`, les cinq chemins du
    /// pont d'événements sont nommés à plat en plus des neuf types de base.
    #[test]
    fn chemins_plats_resolvent_sans_structure_interne() {
        fn witness_client(
            _: Option<crate::matrix::MatrixConfig>,
            _: Option<crate::matrix::MatrixClient>,
            _: Option<crate::matrix::MessageKind>,
            _: Option<crate::matrix::MessageRelation>,
            _: Option<crate::matrix::SessionImport>,
        ) {
        }
        fn witness_events(
            _: Option<crate::matrix::DeviceCodePrompt>,
            _: Option<crate::matrix::MatrixError>,
            _: Option<Box<dyn crate::matrix::MatrixEventHandler>>,
            _: Option<crate::matrix::MatrixMessage>,
        ) {
        }
        #[cfg(all(feature = "matrix", feature = "events"))]
        fn witness_bridge(
            _: Option<crate::matrix::MatrixEventsBridge>,
            _: Option<Box<dyn crate::matrix::MatrixAudienceRule>>,
        ) {
            // Les deux constantes et la fonction sont nommées par leur chemin plat.
            let _: &'static str = crate::matrix::MATRIX_MESSAGE_KIND;
            let _: usize = crate::matrix::MATRIX_BODY_MAX_BYTES;
            let _ = crate::matrix::register_matrix_kind;
        }
        witness_client(None, None, None, None, None);
        witness_events(None, None, None, None);
        #[cfg(all(feature = "matrix", feature = "events"))]
        witness_bridge(None, None);
        // Amendement 2026-12-12 (issues #132, #135) : les deux analyseurs d'identifiants sont
        // ré-exportés à plat — le test nomme leurs chemins plats.
        let _: fn(&str) -> Result<(), crate::matrix::MatrixError> = crate::matrix::validate_user_id;
        let _: fn(&str) -> Result<(), crate::matrix::MatrixError> = crate::matrix::validate_room_id;
    }
}
