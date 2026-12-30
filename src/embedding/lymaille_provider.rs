//! Adaptateur du port d'embedding vers `lymaille::Embedder` (`./lymaille_provider.sdd`,
//! DSD `miryad-core/embedding`, `DEC-5`) : le seul point de contact entre les deux ports.
//!
//! `model_id` et `dimensions` délèguent ; `embed` délègue et rend, pour chaque entrée, le vecteur
//! et son signal de troncature. La classe `Rejected` de l'amont donne [`ProviderError::Rejected`] ;
//! **toute autre** classe, présente ou future, donne [`ProviderError::Unavailable`]. Le message
//! d'origine est tracé en `tracing::debug!` — l'amont garantit qu'il ne porte ni adresse, ni clé,
//! ni texte vectorisé. Ni retentée, ni troncature, ni réordonnancement ici : l'adaptateur est nu.

use crate::embedding::provider::Embedding;
use crate::embedding::provider::EmbeddingProvider;
use crate::embedding::provider::ProviderError;
use async_trait::async_trait;
use lymaille::Embedded;
use lymaille::EmbedderError;

/// Rend les vecteurs de l'amont (`./lymaille_provider.sdd`) : pour chaque entrée, le vecteur et
/// son signal de troncature. `truncated()` emprunte, `into_vector()` consomme : lire le signal
/// avant.
fn rendre(embedded: Vec<Embedded>) -> Vec<Embedding> {
    embedded
        .into_iter()
        .map(|one| {
            let truncated = one.truncated();
            Embedding {
                vector: one.into_vector(),
                truncated,
            }
        })
        .collect()
}

/// Carte des erreurs de l'amont (`./lymaille_provider.sdd`, `Must`) : la classe `Rejected` de
/// [`lymaille::EmbedderErrorKind`] devient [`ProviderError::Rejected`], toute autre classe
/// (présente ou future) devient [`ProviderError::Unavailable`]. Le message de l'amont — sans
/// adresse, clé ni texte, contrat du port amont — est tracé en `debug`.
fn carte(error: &EmbedderError) -> ProviderError {
    tracing::debug!("embedding embedder error: {}", error.message());
    match error.kind() {
        lymaille::EmbedderErrorKind::Rejected => ProviderError::Rejected,
        _ => ProviderError::Unavailable,
    }
}

/// Adaptateur d'un `lymaille::Embedder` au port [`EmbeddingProvider`]
/// (`./lymaille_provider.sdd`, `Exposes`).
#[derive(Debug)]
pub struct LymailleProvider<E> {
    embedder: E,
}

impl<E> LymailleProvider<E> {
    /// Encapsule l'embedder amont `embedder` (`./lymaille_provider.sdd`, `Exposes`) : c'est le
    /// seul point où un type de `lymaille` apparait.
    #[must_use]
    pub const fn new(embedder: E) -> Self {
        Self { embedder }
    }
}

#[async_trait]
impl<E> EmbeddingProvider for LymailleProvider<E>
where
    E: lymaille::Embedder + 'static,
{
    fn model_id(&self) -> &str {
        lymaille::Embedder::model_id(&self.embedder)
    }

    fn dimensions(&self) -> usize {
        lymaille::Embedder::dimensions(&self.embedder)
    }

    /// Déléguée à l'amont ; la classe `Rejected` de [`lymaille::EmbedderErrorKind`] devient
    /// [`ProviderError::Rejected`], toute autre classe (présente ou future) devient
    /// [`ProviderError::Unavailable`]. Le message de l'amont — sans adresse, clé ni texte, contrat
    /// du port amont — est tracé en `debug`.
    ///
    /// # Errors
    ///
    /// [`ProviderError::Unavailable`] pour toute classe autre que `Rejected`,
    /// [`ProviderError::Rejected`] pour la classe `Rejected`.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        lymaille::Embedder::embed(&self.embedder, texts)
            .await
            .map(rendre)
            .map_err(|error| carte(&error))
    }

    /// Déléguée à l'amont, voie **requête** (`./lymaille_provider.sdd`, tâche 0.13.0) : la même
    /// carte d'erreurs que [`EmbeddingProvider::embed`], le même rendu — l'amont reçoit
    /// `embed_query`, pas `embed`.
    ///
    /// # Errors
    ///
    /// [`ProviderError::Unavailable`] pour toute classe autre que `Rejected`,
    /// [`ProviderError::Rejected`] pour la classe `Rejected`.
    async fn embed_query(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        lymaille::Embedder::embed_query(&self.embedder, texts)
            .await
            .map(rendre)
            .map_err(|error| carte(&error))
    }
}

#[cfg(test)]
mod tests {
    use super::LymailleProvider;
    use crate::embedding::provider::EmbeddingProvider;
    use crate::embedding::provider::ProviderError;
    use lymaille::Embedded;
    use lymaille::EmbedderError;
    use lymaille::EmbedderErrorKind;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    fn taille(valeur: usize) -> NonZeroUsize {
        NonZeroUsize::new(valeur).expect("une taille de test n'est pas nulle")
    }

    /// Scenario « l'adaptateur délègue » : un `TestEmbedder` de dimension 8 et de limite courte ;
    /// un texte court et un texte trop long vectorisés rendent le modèle et la dimension de
    /// l'amont, deux vecteurs égaux à ceux de l'amont, `truncated` faux puis vrai.
    #[tokio::test]
    async fn scenario_l_adaptateur_delegate() {
        let texte_court = "texte court".to_string();
        let texte_long = "a".repeat(30);
        let amont = lymaille::TestEmbedder::new(taille(8), taille(16));
        let provider = LymailleProvider::new(lymaille::TestEmbedder::new(taille(8), taille(16)));
        assert_eq!(
            provider.model_id(),
            lymaille::Embedder::model_id(&amont),
            "le modele est celui de l'amont"
        );
        assert_eq!(
            provider.dimensions(),
            lymaille::Embedder::dimensions(&amont),
            "la dimension est celle de l'amont"
        );
        let attendu = lymaille::Embedder::embed(&amont, &[texte_court.clone(), texte_long.clone()])
            .await
            .expect("le TestEmbedder de l'amont ne rend jamais d'erreur");
        let rendu = provider
            .embed(&[texte_court, texte_long])
            .await
            .expect("la delegation ne recode jamais un succes");
        assert_eq!(rendu.len(), 2, "un vecteur par entree, dans l'ordre");
        assert_eq!(rendu.len(), attendu.len());
        for (index, (obtenu, attendue)) in rendu.iter().zip(&attendu).enumerate() {
            assert_eq!(
                obtenu.vector,
                attendue.vector().to_vec(),
                "le vecteur {index} est celui de l'amont"
            );
            assert_eq!(
                obtenu.truncated,
                attendue.truncated(),
                "le signal truncated de l'entree {index} est celui de l'amont"
            );
        }
        assert!(!rendu[0].truncated, "le texte court n'est pas tronque");
        assert!(rendu[1].truncated, "le texte trop long est signale tronque");
    }

    /// Embedder factice local qui rend l'erreur amont de la classe fixee a la construction, et
    /// compte ses appels a `embed` sur un compteur partage (preuve de l'absence de retentee,
    /// `Must not`).
    struct Factice {
        classe: EmbedderErrorKind,
        appels: Arc<AtomicUsize>,
    }

    impl Factice {
        fn nouveau(classe: EmbedderErrorKind) -> (Self, Arc<AtomicUsize>) {
            let appels = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    classe,
                    appels: Arc::clone(&appels),
                },
                appels,
            )
        }
    }

    impl lymaille::Embedder for Factice {
        fn model_id(&self) -> &'static str {
            "factice"
        }

        fn dimensions(&self) -> usize {
            2
        }

        fn embed(
            &self,
            _texts: &[String],
        ) -> impl std::future::Future<Output = Result<Vec<Embedded>, EmbedderError>> + Send {
            self.appels.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(EmbedderError::new(self.classe, "erreur factice".to_string())))
        }
    }

    /// Journal partagé du fournisseur factice [`Distingue`] : nom de la méthode appelée et
    /// textes reçus.
    type Journal = Arc<std::sync::Mutex<Vec<(String, Vec<String>)>>>;

    /// Embedder factice local qui **distingue** `embed_query` de `embed` (Scenario « la requête
    /// suit l'amont », tâche 0.13.0) : chaque méthode enregistre son nom et les textes reçus sur
    /// un journal partagé, puis rend le vecteur fixé — `vec![1.0, 2.0]` par `embed`,
    /// `vec![3.0, 4.0]` par `embed_query`.
    struct Distingue {
        appels: Journal,
    }

    impl Distingue {
        fn nouveau() -> (Self, Journal) {
            let appels = Arc::new(std::sync::Mutex::new(Vec::new()));
            (
                Self {
                    appels: Arc::clone(&appels),
                },
                appels,
            )
        }
    }

    impl lymaille::Embedder for Distingue {
        fn model_id(&self) -> &'static str {
            "distingue"
        }

        fn dimensions(&self) -> usize {
            2
        }

        fn embed(
            &self,
            texts: &[String],
        ) -> impl std::future::Future<Output = Result<Vec<Embedded>, EmbedderError>> + Send {
            self.appels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(("embed".to_owned(), texts.to_vec()));
            std::future::ready(Ok(texts
                .iter()
                .map(|_| Embedded::new(vec![1.0, 2.0], false))
                .collect()))
        }

        fn embed_query(
            &self,
            texts: &[String],
        ) -> impl std::future::Future<Output = Result<Vec<Embedded>, EmbedderError>> + Send {
            self.appels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(("embed_query".to_owned(), texts.to_vec()));
            std::future::ready(Ok(texts
                .iter()
                .map(|_| Embedded::new(vec![3.0, 4.0], false))
                .collect()))
        }
    }

    /// Scenario « la requête suit l'amont » (tâche 0.13.0) : sur un embedder amont qui distingue
    /// `embed_query`, l'`embed_query` du port envoie la question à l'amont `embed_query` —
    /// l'amont ne la reçoit jamais par `embed`, et le vecteur rendu est celui de la voie requête.
    #[tokio::test]
    async fn scenario_la_requete_suit_l_amont() {
        let (embedder, appels) = Distingue::nouveau();
        let provider = LymailleProvider::new(embedder);
        let question = vec!["une question".to_string()];
        let rendu = provider
            .embed_query(&question)
            .await
            .expect("la requête est vectorisée");
        assert_eq!(
            rendu.iter().map(|un| un.vector.clone()).collect::<Vec<_>>(),
            vec![vec![3.0, 4.0]],
            "le vecteur rendu est celui de l'amont, voie requête"
        );
        let journal = appels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(
            journal,
            vec![("embed_query".to_owned(), question)],
            "l'amont reçoit embed_query, jamais embed"
        );
    }

    /// Scenario « seule la classe rejetée est un rejet » : un embedder factice rendant chaque
    /// classe d'erreur amont une a une — `Rejected` vaut `ProviderError::Rejected`, `Unavailable`,
    /// `Malformed`, `UnexpectedDimension` et `WrongCount` valent `Unavailable` ; un seul appel par
    /// classe (aucune retentee).
    #[tokio::test]
    async fn scenario_seule_la_classe_rejetee_est_un_rejet() {
        let classes: Vec<(EmbedderErrorKind, ProviderError)> = vec![
            (EmbedderErrorKind::Unavailable, ProviderError::Unavailable),
            (EmbedderErrorKind::Rejected, ProviderError::Rejected),
            (EmbedderErrorKind::Malformed, ProviderError::Unavailable),
            (
                EmbedderErrorKind::UnexpectedDimension {
                    received: 3,
                    expected: 8,
                },
                ProviderError::Unavailable,
            ),
            (
                EmbedderErrorKind::WrongCount {
                    received: 1,
                    expected: 2,
                },
                ProviderError::Unavailable,
            ),
        ];
        for (classe, attendu) in classes {
            let (embedder, appels) = Factice::nouveau(classe);
            let provider = LymailleProvider::new(embedder);
            let rendu = provider.embed(&["un texte".to_string()]).await;
            assert_eq!(
                rendu.map(|_| ()),
                Err(attendu),
                "la classe {classe:?} doit rendre {attendu:?}"
            );
            assert_eq!(
                appels.load(Ordering::SeqCst),
                1,
                "l'adaptateur ne retente pas : un seul appel pour la classe {classe:?}"
            );
        }
    }
}
