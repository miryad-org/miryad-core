//! `SeaImageStore` — les octets des images des conversations sur la base de l'hôte
//! (`src/lymaille/interactive/images.sdd`) : le port `ImageStore` de `lymaille` 0.8.0, rangé
//! sous `miryad_lymaille_images` (`../migration.sdd`, amendement du 2026-12-28, tâche 0.11.0).
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm::DatabaseConnection;
use ::lymaille::ImageData;
use ::lymaille::ImageRef;
use ::lymaille::ImageStore;
use ::lymaille::SessionId;
use ::lymaille::SessionResult;

/// Port des octets des images, cloisonné par session (`./images.sdd` `Must`).
pub(crate) struct SeaImageStore {
    db: DatabaseConnection,
}

impl SeaImageStore {
    pub(crate) fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    /// Une session supprimée perd ses images (`./images.sdd` `Must`) : appelé par `./manager.sdd`
    /// (tâche distincte).
    pub(crate) async fn delete_session(&self, _session: &SessionId) -> SessionResult<()> {
        Err(::lymaille::SessionError::Store(
            "image store unavailable".to_owned(),
        ))
    }
}

impl ImageStore for SeaImageStore {
    async fn put(&self, _session: &SessionId, _image: &ImageData) -> SessionResult<ImageRef> {
        Err(::lymaille::SessionError::Store(
            "image store unavailable".to_owned(),
        ))
    }

    async fn get(&self, _session: &SessionId, _image: &ImageRef) -> SessionResult<Vec<u8>> {
        Err(::lymaille::SessionError::Store(
            "image store unavailable".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::SeaImageStore;
    use crate::lymaille::store::test_support::test_db;
    use ::lymaille::ImageData;
    use ::lymaille::ImageMediaType;
    use ::lymaille::ImageRef;
    use ::lymaille::ImageStore as _;
    use ::lymaille::SessionError;
    use ::lymaille::SessionId;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::{DbBackend, Statement, Value};

    fn session(text: &str) -> SessionId {
        SessionId::new(text).expect("un texte non vide fait un identifiant de session")
    }

    /// Le message fixe d'une erreur de rangement, sans octet (`./images.sdd` `Must`).
    fn message(erreur: &SessionError) -> String {
        erreur.to_string()
    }

    /// Scenario (`./images.sdd`) : « les octets reviennent à leur seule session » — une image
    /// rangée pour la session `a` est relue par `a`, puis par `b`, puis après la suppression de
    /// `a` : les octets ; puis deux erreurs — et l'erreur d'une autre session est la même que
    /// celle d'un identifiant inconnu. Aucune erreur ne porte d'octet.
    #[tokio::test]
    async fn les_octets_revienent_a_leur_seule_session() {
        let db = test_db().await;
        let store = SeaImageStore::new(db);
        let a = session("session-a");
        let b = session("session-b");
        // Des octets arbitraires suffisent au port : la magie du type n'est exigée que par la
        // soumission d'un tour (`ImageData::check_submission`, niveau coureur).
        let octets = b"octets-confidentiels-du-port".to_vec();
        let reference = store
            .put(&a, &ImageData::new(ImageMediaType::Png, octets.clone()))
            .await
            .expect("le rangement pour la session a réussit");

        // Relu par la session qui l'a rangé : les octets.
        let relus = store
            .get(&a, &reference)
            .await
            .expect("la session qui a rangé relit ses octets");
        assert_eq!(relus, octets, "les octets relus sont les octets rangés");

        // Relu par une autre session : une erreur, sans octet.
        let erreur_b = store.get(&b, &reference).await.expect_err(
            "une autre session ne relit pas les octets d'une image rangée ailleurs",
        );
        assert!(
            !message(&erreur_b).contains("octets-confidentiels"),
            "aucune erreur ne porte d'octet : {}",
            message(&erreur_b)
        );

        // Identifiant inconnu : la même erreur fixe.
        let inconnu = ImageRef::new("identifiant-inconnu", ImageMediaType::Png, 0);
        let erreur_inconnu = store
            .get(&a, &inconnu)
            .await
            .expect_err("un identifiant inconnu ne rend aucun octet");
        assert_eq!(
            message(&erreur_inconnu),
            message(&erreur_b),
            "autre session et identifiant inconnu portent la même erreur"
        );

        // Après la suppression de la session `a` : plus d'octets — la même erreur.
        store
            .delete_session(&a)
            .await
            .expect("la suppression de la session réussit");
        let erreur_apres = store
            .get(&a, &reference)
            .await
            .expect_err("une session supprimée perd ses images");
        assert_eq!(
            message(&erreur_apres),
            message(&erreur_b),
            "la lecture après suppression porte la même erreur fixe"
        );
    }

    /// `put` range sous un identifiant aléatoire avec le type et la taille (`./images.sdd`
    /// `Must`) : deux rangements de la même image portent des identifiants différents ; la
    /// référence rend le type déclaré et la taille en octets ; la colonne `media_type` porte le
    /// nom MIME sérialisé (`image/png`).
    #[tokio::test]
    async fn put_range_sous_un_identifiant_aleatoire_avec_le_type_et_la_taille() {
        let db = test_db().await;
        let store = SeaImageStore::new(db.clone());
        let a = session("session-put");
        let octets = vec![1u8, 2, 3, 4, 5];
        let premier = store
            .put(&a, &ImageData::new(ImageMediaType::Png, octets.clone()))
            .await
            .expect("le premier rangement réussit");
        let second = store
            .put(&a, &ImageData::new(ImageMediaType::Png, octets))
            .await
            .expect("le second rangement réussit");
        assert_ne!(
            premier.id(),
            second.id(),
            "deux rangements portent des identifiants aléatoires différents"
        );
        assert_eq!(premier.media_type(), ImageMediaType::Png);
        assert_eq!(
            premier.bytes(),
            5,
            "la référence porte la taille en octets"
        );
        // La colonne `media_type` porte le nom MIME sérialisé du type.
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                "SELECT media_type FROM miryad_lymaille_images".to_owned(),
                Vec::<Value>::new(),
            ))
            .await
            .expect("la table des images est relue");
        assert_eq!(rows.len(), 2, "les deux rangements sont couchés");
        for row in &rows {
            let media_type = row
                .try_get::<String>("", "media_type")
                .expect("la colonne media_type se lit en texte");
            assert_eq!(media_type, "image/png", "le type se range sous son nom MIME");
        }
    }
}