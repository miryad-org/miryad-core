//! `SeaImageStore` — les octets des images des conversations sur la base de l'hôte
//! (`src/lymaille/interactive/images.sdd`) : le port `ImageStore` de `lymaille` 0.8.0, rangé
//! sous `miryad_lymaille_images` (`../migration.sdd`, amendement du 2026-12-28, tâche 0.11.0).
//!
//! Requêtes `sea_query` paramétrées, comme `../store/events.rs`. `id` est un uuid v4 généré à
//! l'écriture ; `get` ne rend les octets qu'à la session qui les a rangés — autre session ou
//! identifiant inconnu portent la même erreur fixe, sans octet (`Must`).

use ::lymaille::ImageData;
use ::lymaille::ImageMediaType;
use ::lymaille::ImageRef;
use ::lymaille::ImageStore;
use ::lymaille::SessionError;
use ::lymaille::SessionId;
use ::lymaille::SessionResult;
use sea_orm::ConnectionTrait as _;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;

use crate::lymaille::store::db_text;

/// Table des images, nom complet (`../migration.sdd`, amendement du 2026-12-28).
const TABLE: &str = "miryad_lymaille_images";

/// Erreur fixe d'une relecture impossible — autre session ou identifiant inconnu portent le même
/// message (`./images.sdd` `Must`) ; jamais d'octet (`Must not`).
const NOT_FOUND: &str = "image not found for this session";

/// Port des octets des images, cloisonné par session (`./images.sdd` `Must`).
pub(crate) struct SeaImageStore {
    db: DatabaseConnection,
}

impl SeaImageStore {
    pub(crate) fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

/// Le nom MIME sérialisé du type déclaré (`image/png`, …) — la colonne `media_type` porte ce nom
/// (`./images.sdd`), sérialisé par serde du type amont, jamais un discriminant interne.
fn media_type_name(media_type: ImageMediaType) -> SessionResult<String> {
    serde_json::to_value(media_type)
        .map_err(|error| SessionError::Store(db_text(&DbErr::Custom(error.to_string()))))?
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| SessionError::Store("image media type unsupported".to_owned()))
}

impl ImageStore for SeaImageStore {
    /// Range les octets sous un identifiant aléatoire (uuid v4) avec la session, le type déclaré
    /// et la taille en octets (`./images.sdd` `Must`) ; rend la référence.
    async fn put(&self, session: &SessionId, image: &ImageData) -> SessionResult<ImageRef> {
        let id = uuid::Uuid::new_v4().to_string();
        let media_type = media_type_name(image.media_type())?;
        let taille = u64::try_from(image.bytes().len())
            .map_err(|_| SessionError::Store("image size out of range".to_owned()))?;
        let mut statement = Query::insert();
        statement.into_table(Alias::new(TABLE));
        statement.columns(["id", "session_id", "media_type", "bytes", "created_at"]);
        statement
            .values(vec![
                Expr::val(&id),
                Expr::val(session.as_str()),
                Expr::val(media_type),
                Expr::val(image.bytes().to_vec()),
                Expr::val(chrono::Utc::now()),
            ])
            .map_err(|error| SessionError::Store(db_text(&DbErr::Custom(error.to_string()))))?;
        self.db
            .execute(&statement)
            .await
            .map_err(|error| SessionError::Store(db_text(&error)))?;
        Ok(ImageRef::new(id, image.media_type(), taille))
    }

    /// Rend les octets **seulement** pour la session qui les a rangés (`./images.sdd` `Must`) :
    /// autre session ou identifiant inconnu portent la même erreur fixe [`NOT_FOUND`], sans
    /// octet.
    async fn get(&self, session: &SessionId, image: &ImageRef) -> SessionResult<Vec<u8>> {
        let mut select = Query::select();
        select
            .columns([Alias::new("bytes")])
            .from(Alias::new(TABLE))
            .and_where(Expr::col(Alias::new("id")).eq(image.id()))
            .and_where(Expr::col(Alias::new("session_id")).eq(session.as_str()));
        let row = self
            .db
            .query_one(&select)
            .await
            .map_err(|error| SessionError::Store(db_text(&error)))?;
        match row {
            Some(row) => row
                .try_get::<Vec<u8>>("", "bytes")
                .map_err(|error| SessionError::Store(db_text(&error))),
            None => Err(SessionError::Store(NOT_FOUND.to_owned())),
        }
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
    /// rangée pour la session `a` est relue par `a`, puis par `b`, puis sous un identifiant
    /// inconnu : les octets ; puis deux erreurs — et l'erreur d'une autre session est la même que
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
        let erreur_b = store
            .get(&b, &reference)
            .await
            .expect_err("une autre session ne relit pas les octets d'une image rangée ailleurs");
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
        assert_eq!(premier.bytes(), 5, "la référence porte la taille en octets");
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
