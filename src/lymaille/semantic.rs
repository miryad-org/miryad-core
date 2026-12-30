//! Index sémantiques des Memory (features `lymaille` et `embedding`) — contrat porté par
//! `./semantic.sdd` (DSD `miryad-core/memoire-semantique`, `FR-3`, `FR-4`, `FR-6`, `OI-12`).
//!
//! Phase test-first de la case S4 : squelette de `MemoryIndex` et tests du banc d'abord.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::time::Duration;

use ::lymaille::MemoryLevel;
use ::lymaille::SemanticSearch;
use ::lymaille::SemanticSearchError;
use sea_orm::Condition;
use sea_orm::ConnectionTrait as _;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::BinOper;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;
use sha2::Digest as _;
use sha2::Sha256;
use tokio::time::timeout;
use vynil_core::rt::block_on;

use crate::embedding::config::EmbeddingService;
use crate::embedding::provider::Embedding;
use crate::embedding::provider::EmbeddingProvider;
use crate::embedding::provider::ProviderError;
use crate::embedding::provider::embed_checked;
use crate::embedding::provider::embed_query_checked;
use crate::embedding::reconcile::reconcile_scope;
use crate::embedding::search::MAX_SEARCH_LIMIT;
use crate::embedding::search::SearchParams;
use crate::embedding::search::echapper_ilike;
use crate::embedding::search::validate;
use crate::embedding::search::vector_ids;
use crate::lymaille::store::vector::MEMORIES_TABLE;

/// Texte fixe de l'erreur de recherche sémantique indisponible (`./semantic.sdd`, `Exposes`).
pub(crate) const SEARCH_UNAVAILABLE: &str = "semantic search unavailable";

/// Texte fixe de l'erreur d'une requête invalide (`./semantic.sdd`, `Raises`).
const REQUETE_INVALIDE: &str = "invalid query";

/// Longueur minimale, en caractères, d'un mot de requête pour déclencher la recherche par
/// les mots (`./semantic.sdd`, étape 5) : « de », « la » seuls feraient passer des notes
/// sans rapport.
const MIN_MOT_CARACTERES: usize = 3;

/// Plafond de lignes réconciliées par une recherche (`./semantic.sdd`, `Exposes`, `OI-12`).
pub(crate) const SCOPE_RECONCILE_MAX: u64 = 50;

/// Index sémantique d'une portée de Memory (`./semantic.sdd`, `Exposes`).
pub(crate) struct MemoryIndex {
    service: EmbeddingService,
    subject: String,
    level: MemoryLevel,
    reference: String,
}

impl MemoryIndex {
    /// Index de la portée (`subject`, `level`, `reference`) sur le service d'embedding.
    pub(crate) fn new(
        service: EmbeddingService,
        subject: String,
        level: MemoryLevel,
        reference: String,
    ) -> Self {
        Self {
            service,
            subject,
            level,
            reference,
        }
    }
}

impl MemoryIndex {
    /// Condition de la portée : égalités sur `subject`, `level` et `reference`.
    fn condition(&self) -> Condition {
        Condition::all()
            .add(Expr::col(Alias::new("subject")).eq(self.subject.as_str()))
            .add(Expr::col(Alias::new("level")).eq(self.level.as_str()))
            .add(Expr::col(Alias::new("reference")).eq(self.reference.as_str()))
    }

    /// Portée de la réconciliation : les mêmes égalités, en noms de colonnes statiques.
    fn portee(&self) -> Vec<(&'static str, String)> {
        vec![
            ("subject", self.subject.clone()),
            ("level", self.level.as_str().to_owned()),
            ("reference", self.reference.clone()),
        ]
    }
}

impl SemanticSearch for MemoryIndex {
    /// Recherche de la portée, dans cet ordre (`./semantic.sdd`, `Must`) : validation de la
    /// requête, réconciliation de la portée (une panne ne l'empêche pas), voie vectorielle
    /// seule sous la même portée (aucun repli par mot-clé), relecture des `memory_id` sous la
    /// même portée, score `1 − distance / 2`, puis recherche par les mots sous la même portée
    /// (`DEC-6`, sautée si aucun mot n'a au moins trois caractères) et fusion : les Memory au
    /// mot d'abord au score 1.0, puis les autres résultats vectoriels à leur score, sans
    /// doublon, `limit` au total.
    fn search(&self, query: &str, limit: NonZeroUsize) -> Result<Vec<(f64, String)>, SemanticSearchError> {
        let limite = Ord::min(
            u64::try_from(limit.get()).unwrap_or(MAX_SEARCH_LIMIT),
            MAX_SEARCH_LIMIT,
        );
        let valide = validate(SearchParams {
            query: query.to_owned(),
            limit: Some(limite),
            max_distance: None,
        })
        .map_err(|_| SemanticSearchError::new(REQUETE_INVALIDE))?;
        let Some(cible) = self.service.target(MEMORIES_TABLE) else {
            tracing::warn!(
                table = MEMORIES_TABLE,
                categorie = "cible_absente",
                "recherche des Memory indisponible"
            );
            return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
        };

        // Réconciliation de la portée (`DEC-14`, `OI-12`) : une panne est tracée sans contenu et
        // la recherche continue.
        match block_on(reconcile_scope(
            &self.service,
            MEMORIES_TABLE,
            &self.portee(),
            SCOPE_RECONCILE_MAX,
        )) {
            Ok(Ok(rapport)) if rapport.claimed >= SCOPE_RECONCILE_MAX => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "reste_en_attente",
                    "portée : des lignes restent à vectoriser, le step planifié les rattrape"
                );
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "reconciliation_en_echec",
                    "portée : réconciliation en échec, la recherche continue"
                );
            }
        }

        let trouves = match block_on(vector_ids::<i64>(&self.service, cible, self.condition(), &valide)) {
            Ok(Ok(Some(trouves))) => trouves,
            Ok(Ok(None)) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "voie_vectorielle_indisponible",
                    "recherche des Memory indisponible"
                );
                return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
            }
            Ok(Err(_)) | Err(_) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "base",
                    "recherche des Memory en échec"
                );
                return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
            }
        };
        let Ok(Ok(vectoriels)) = block_on(relire(self.service.db(), self.condition(), &trouves)) else {
            tracing::warn!(
                table = MEMORIES_TABLE,
                categorie = "relecture",
                "recherche des Memory en échec"
            );
            return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
        };

        // Étape 5 (`DEC-6`) : recherche par les mots sous la même portée. Ce n'est pas un
        // repli : le fournisseur absent ou en panne a déjà fait échouer la recherche (étape 3).
        // L'étape est sautée quand aucun mot n'a au moins `MIN_MOT_CARACTERES` caractères :
        // « de », « la » seuls feraient passer des notes sans rapport. La longueur se compte
        // en caractères, pas en octets.
        let mots: Vec<String> = valide.query.split_whitespace().map(ToOwned::to_owned).collect();
        let au_mot = if mots.iter().any(|mot| mot.chars().count() >= MIN_MOT_CARACTERES) {
            let Ok(Ok(trouves)) = block_on(mots_trouves(self.service.db(), self.condition(), &mots)) else {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "recherche_par_mots",
                    "recherche des Memory en échec"
                );
                return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
            };
            trouves
        } else {
            Vec::new()
        };

        // Étape 6 : les Memory au mot d'abord, puis les autres résultats vectoriels.
        Ok(fusionner(vectoriels, au_mot, limite))
    }
}

/// Relit le `memory_id` des `vector_id` trouvés, sous la même `condition`, et rend
/// `(score, memory_id)` dans l'ordre des distances ; une Memory disparue est omise.
async fn relire(
    db: &DatabaseConnection,
    condition: Condition,
    trouves: &[(i64, f64)],
) -> Result<Vec<(f64, String)>, DbErr> {
    if trouves.is_empty() {
        return Ok(Vec::new());
    }
    let select = Query::select()
        .columns([Alias::new("vector_id"), Alias::new("memory_id")])
        .from(Alias::new(MEMORIES_TABLE))
        .cond_where(condition)
        .and_where(Expr::col(Alias::new("vector_id")).is_in(trouves.iter().map(|(id, _)| *id)))
        .to_owned();
    let mut par_id = HashMap::new();
    for ligne in db.query_all(&select).await? {
        let id: i64 = ligne.try_get("", "vector_id")?;
        let memory_id: String = ligne.try_get("", "memory_id")?;
        par_id.insert(id, memory_id);
    }
    Ok(trouves
        .iter()
        .filter_map(|(id, distance)| {
            par_id
                .get(id)
                .map(|memory_id| (1.0 - distance / 2.0, memory_id.clone()))
        })
        .collect())
}

/// Recherche par les mots (`./semantic.sdd`, étape 5, `DEC-6`) : sous la même `condition`,
/// les Memory dont le titre et le corps réunis contiennent TOUS les `mots`, insensible à la
/// casse (`ILIKE`), `%`, `_` et `\` pris littéralement (échappement de `./search.sdd`) ;
/// leurs `memory_id`. Un mot, découpe aux blancs, ne contient pas d'espace : il tient tout
/// entier dans le titre ou dans le corps — la disjonction des deux champs équivaut au texte
/// réuni. Les valeurs (motifs) sont des paramètres liés ; seuls des noms contrôlés de la
/// table sont interpolés.
async fn mots_trouves(
    db: &DatabaseConnection,
    condition: Condition,
    mots: &[String],
) -> Result<Vec<String>, DbErr> {
    if mots.is_empty() {
        return Ok(Vec::new());
    }
    let mut par_mot = Condition::all();
    for mot in mots {
        let motif = format!("%{}%", echapper_ilike(mot));
        let titre = Expr::col(Alias::new("memory"))
            .binary(BinOper::Custom("->>"), Expr::val("title"))
            .binary(BinOper::Custom("ILIKE"), Expr::val(motif.clone()));
        let corps = Expr::col(Alias::new("memory"))
            .binary(BinOper::Custom("->>"), Expr::val("body"))
            .binary(BinOper::Custom("ILIKE"), Expr::val(motif));
        par_mot = par_mot.add(Condition::any().add(titre).add(corps));
    }
    let select = Query::select()
        .column(Alias::new("memory_id"))
        .from(Alias::new(MEMORIES_TABLE))
        .cond_where(condition)
        .cond_where(par_mot)
        .to_owned();
    let mut rendus = Vec::new();
    for ligne in db.query_all(&select).await? {
        rendus.push(ligne.try_get("", "memory_id")?);
    }
    Ok(rendus)
}

/// Fusion des deux voies (`./semantic.sdd`, étape 6) : d'abord les Memory au mot, au score
/// 1.0, ordonnées entre elles par leur rang vectoriel puis par `memory_id` pour celles que
/// la voie vectorielle n'a pas rendues ; puis les autres résultats vectoriels à leur score ;
/// sans doublon, `limite` au total.
fn fusionner(vectoriels: Vec<(f64, String)>, au_mot: Vec<String>, limite: u64) -> Vec<(f64, String)> {
    let rangs: HashMap<&str, usize> = vectoriels
        .iter()
        .enumerate()
        .map(|(rang, (_, id))| (id.as_str(), rang))
        .collect();
    let mut au_mot: Vec<(usize, String)> = au_mot
        .into_iter()
        .map(|id| (rangs.get(id.as_str()).copied().unwrap_or(usize::MAX), id))
        .collect();
    au_mot.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut resultats: Vec<(f64, String)> = Vec::with_capacity(au_mot.len());
    let mut vus = HashSet::new();
    for (_, id) in au_mot {
        vus.insert(id.clone());
        resultats.push((1.0, id));
    }
    for (score, id) in vectoriels {
        if !vus.contains(&id) {
            resultats.push((score, id));
        }
    }
    resultats.truncate(usize::try_from(limite).unwrap_or(usize::MAX));
    resultats
}

/// Plafond du cache des vecteurs de skills, par processus (`./semantic.sdd`, `Exposes`, `OI-12`).
pub(crate) const SKILL_CACHE_MAX: usize = 1_024;

/// Clé du cache : empreinte `sha256` du texte, modèle, dimension (`./semantic.sdd`, `Must`).
pub(crate) type ClefSkill = (String, String, i32);

/// Cache LRU des vecteurs de skills (`./semantic.sdd`, `Must`) : la moins récemment lue est
/// évincée au-delà de `capacite` entrées.
pub(crate) struct CacheVecteurs {
    capacite: usize,
    vecteurs: HashMap<ClefSkill, Vec<f64>>,
    /// Clés de la moins récemment lue (devant) à la plus récente (derrière).
    ordre: VecDeque<ClefSkill>,
}

impl CacheVecteurs {
    pub(crate) fn new(capacite: usize) -> Self {
        Self {
            capacite,
            vecteurs: HashMap::new(),
            ordre: VecDeque::new(),
        }
    }

    /// Le vecteur de `clef`, s'il est en cache ; la lecture le rend le plus récent.
    pub(crate) fn get(&mut self, clef: &ClefSkill) -> Option<Vec<f64>> {
        let vecteur = self.vecteurs.get(clef)?.clone();
        self.toucher(clef);
        Some(vecteur)
    }

    /// Range `vecteur` sous `clef` ; au-delà de la capacité, la plus ancienne part.
    pub(crate) fn put(&mut self, clef: ClefSkill, vecteur: Vec<f64>) {
        if self.vecteurs.insert(clef.clone(), vecteur).is_some() {
            self.toucher(&clef);
            return;
        }
        self.ordre.push_back(clef);
        while self.ordre.len() > self.capacite {
            if let Some(ancienne) = self.ordre.pop_front() {
                self.vecteurs.remove(&ancienne);
            }
        }
    }

    /// Déplace `clef` en queue de l'ordre d'usage.
    fn toucher(&mut self, clef: &ClefSkill) {
        let position = self.ordre.iter().position(|cle| cle == clef);
        if let Some(cle) = position.and_then(|position| self.ordre.remove(position)) {
            self.ordre.push_back(cle);
        }
    }
}

/// Cache global au processus des vecteurs de skills (`./semantic.sdd`, `OI-12` : 1 024 entrées).
static CACHE_SKILLS: OnceLock<Mutex<CacheVecteurs>> = OnceLock::new();

fn cache_skills() -> &'static Mutex<CacheVecteurs> {
    CACHE_SKILLS.get_or_init(|| Mutex::new(CacheVecteurs::new(SKILL_CACHE_MAX)))
}

/// Index sémantique des skills présentés à une session (`./semantic.sdd`, `Exposes`).
pub(crate) struct SkillIndex {
    service: EmbeddingService,
    skills: Vec<(String, String)>,
}

impl SkillIndex {
    /// Index des skills (nom, texte `skill_embedding_text`) sur le service d'embedding.
    pub(crate) fn new(service: EmbeddingService, skills: Vec<(String, String)>) -> Self {
        Self { service, skills }
    }
}

impl SemanticSearch for SkillIndex {
    /// Recherche des skills par similarité cosinus (`./semantic.sdd`, `Must`) : la requête est
    /// vectorisée, les textes absents du cache aussi (un seul lot), puis les `limit` meilleurs
    /// couples `(score, nom)`, `score = 1 − distance / 2` avec `distance = 1 − cos`.
    fn search(&self, query: &str, limit: NonZeroUsize) -> Result<Vec<(f64, String)>, SemanticSearchError> {
        let limite = Ord::min(
            u64::try_from(limit.get()).unwrap_or(MAX_SEARCH_LIMIT),
            MAX_SEARCH_LIMIT,
        );
        validate(SearchParams {
            query: query.to_owned(),
            limit: Some(limite),
            max_distance: None,
        })
        .map_err(|_| SemanticSearchError::new(REQUETE_INVALIDE))?;
        if self.skills.is_empty() {
            return Ok(Vec::new());
        }
        let Some(fournisseur) = self.service.provider() else {
            tracing::warn!(
                categorie = "fournisseur_absent",
                "recherche des skills indisponible"
            );
            return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
        };
        let delai = Duration::from_secs(self.service.limits().query_timeout_secs);
        let classement = block_on(classer(
            &*fournisseur,
            delai,
            &self.skills,
            query,
            usize::try_from(limite).unwrap_or(usize::MAX),
        ));
        match classement {
            Ok(Ok(resultats)) => Ok(resultats),
            Ok(Err(categorie)) => {
                tracing::warn!(categorie, "recherche des skills indisponible");
                Err(SemanticSearchError::new(SEARCH_UNAVAILABLE))
            }
            Err(_) => {
                tracing::warn!(categorie = "runtime", "recherche des skills indisponible");
                Err(SemanticSearchError::new(SEARCH_UNAVAILABLE))
            }
        }
    }
}

/// Classement des skills (`SkillIndex::search`) : `Err(catégorie)` fixe quand la voie vectorielle
/// échoue, sans rien de la requête ni des textes.
async fn classer(
    fournisseur: &dyn EmbeddingProvider,
    delai: Duration,
    skills: &[(String, String)],
    query: &str,
    limit: usize,
) -> Result<Vec<(f64, String)>, &'static str> {
    let modele = fournisseur.model_id().to_owned();
    let dimensions = i32::try_from(fournisseur.dimensions()).map_err(|_| "dimensions")?;
    // La question est une requête (`./semantic.sdd`, tâche 0.13.0) : voie `embed_query` ; les
    // textes des skills restent la voie document `embed`.
    let requete = vectoriser_requete(fournisseur, delai, &[query.to_owned()])
        .await?
        .pop()
        .ok_or("vecteur_invalide")?;

    // Cache : une entrée par texte de skill, clé `(sha256 du texte, modèle, dimension)`.
    let mut vecteurs: Vec<Option<Vec<f64>>> = Vec::with_capacity(skills.len());
    let mut manquants: Vec<(usize, String, ClefSkill)> = Vec::new();
    {
        let mut cache = cache_skills().lock().unwrap_or_else(PoisonError::into_inner);
        for (index, (_, texte)) in skills.iter().enumerate() {
            let clef = (
                hex::encode(Sha256::digest(texte.as_bytes())),
                modele.clone(),
                dimensions,
            );
            if let Some(vecteur) = cache.get(&clef) {
                vecteurs.push(Some(vecteur));
            } else {
                vecteurs.push(None);
                manquants.push((index, texte.clone(), clef));
            }
        }
    }
    if !manquants.is_empty() {
        let textes: Vec<String> = manquants.iter().map(|(_, texte, _)| texte.clone()).collect();
        let rendus = vectoriser(fournisseur, delai, &textes).await?;
        if rendus.len() != manquants.len() {
            return Err("vecteur_invalide");
        }
        let mut cache = cache_skills().lock().unwrap_or_else(PoisonError::into_inner);
        for ((index, _, clef), vecteur) in manquants.into_iter().zip(rendus) {
            cache.put(clef, vecteur.clone());
            if let Some(emplacement) = vecteurs.get_mut(index) {
                *emplacement = Some(vecteur);
            }
        }
    }

    let mut classes = Vec::with_capacity(skills.len());
    for ((nom, _), vecteur) in skills.iter().zip(vecteurs) {
        let vecteur = vecteur.ok_or("vecteur_invalide")?;
        classes.push((score(&requete, &vecteur)?, nom.clone()));
    }
    classes.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    classes.truncate(limit);
    Ok(classes)
}

/// Vectorise `textes` sous l'échéance `delai`, par `embed_checked` (voie **document**) ;
/// catégorie fixe en cas d'échec, de délai ou de vecteur refusé.
async fn vectoriser(
    fournisseur: &dyn EmbeddingProvider,
    delai: Duration,
    textes: &[String],
) -> Result<Vec<Vec<f64>>, &'static str> {
    sous_echeance(delai, embed_checked(fournisseur, textes)).await
}

/// Vectorise `textes` comme **requête** sous l'échéance `delai`, par
/// `embed_query_checked` (tâche 0.13.0, `./semantic.sdd`) ; même catégorie fixe en cas
/// d'échec, de délai ou de vecteur refusé.
async fn vectoriser_requete(
    fournisseur: &dyn EmbeddingProvider,
    delai: Duration,
    textes: &[String],
) -> Result<Vec<Vec<f64>>, &'static str> {
    sous_echeance(delai, embed_query_checked(fournisseur, textes)).await
}

/// L'échéance partagée des deux voies : délai dépassé, panne du fournisseur et vecteur
/// refusé donnent la même catégorie fixe, jamais la requête ni les textes.
async fn sous_echeance(
    delai: Duration,
    rendu: impl std::future::Future<Output = Result<Vec<Embedding>, ProviderError>>,
) -> Result<Vec<Vec<f64>>, &'static str> {
    match timeout(delai, rendu).await {
        Err(_elapsed) => Err("delai_depasse"),
        Ok(Err(_)) => Err("fournisseur_defaillant"),
        Ok(Ok(rendus)) => Ok(rendus.into_iter().map(|rendu| rendu.vector).collect()),
    }
}

/// Score `(1 + cos) / 2` de deux vecteurs de même dimension, dans `[0, 1]`
/// (`1 − distance / 2` avec `distance = 1 − cos`).
fn score(requete: &[f64], vecteur: &[f64]) -> Result<f64, &'static str> {
    if requete.len() != vecteur.len() {
        return Err("vecteur_invalide");
    }
    let produit: f64 = requete.iter().zip(vecteur).map(|(a, b)| a * b).sum();
    let normes =
        requete.iter().map(|a| a * a).sum::<f64>().sqrt() * vecteur.iter().map(|b| b * b).sum::<f64>().sqrt();
    let cos = if normes > 0.0 { produit / normes } else { 0.0 };
    Ok(f64::midpoint(1.0, cos).clamp(0.0, 1.0))
}

#[cfg(test)]
mod tests {
    use crate::embedding::provider::Embedding;
    use crate::embedding::provider::EmbeddingProvider;
    use crate::embedding::provider::ProviderError;
    use async_trait::async_trait;
    use std::sync::Arc;
    use std::sync::Mutex;

    /// Journal partagé du fournisseur factice [`Distingue`] : nom de la méthode appelée et
    /// textes reçus.
    type Journal = Arc<Mutex<Vec<(String, Vec<String>)>>>;

    /// Fournisseur factice local qui distingue `embed_query` de `embed` (tâche 0.13.0,
    /// `./semantic.sdd`, Scenario « la recherche de mémoire distingue la question ») : chaque
    /// méthode enregistre son nom et les textes reçus sur un journal partagé, puis rend un
    /// vecteur valide de [`DISTINCT_DIMENSIONS`] composantes — `vec![1.0, 0.0, 0.0]` par
    /// `embed`, `vec![0.0, 1.0, 0.0]` par `embed_query`. Le nom de modèle est fixé à la
    /// construction : la clé du cache global des skills `(sha256, modèle, dimension)` doit
    /// rester propre aux tests qui l'empilent.
    struct Distingue {
        modele: String,
        journal: Journal,
    }

    /// Dimension des vecteurs du fournisseur factice [`Distingue`].
    const DISTINCT_DIMENSIONS: usize = 3;

    impl Distingue {
        fn nouveau(modele: &str) -> (Self, Journal) {
            let journal = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    modele: modele.to_owned(),
                    journal: Arc::clone(&journal),
                },
                journal,
            )
        }
    }

    #[async_trait]
    impl EmbeddingProvider for Distingue {
        fn model_id(&self) -> &str {
            &self.modele
        }

        fn dimensions(&self) -> usize {
            DISTINCT_DIMENSIONS
        }

        async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
            self.journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(("embed".to_owned(), texts.to_vec()));
            Ok(texts
                .iter()
                .map(|_| Embedding {
                    vector: vec![1.0, 0.0, 0.0],
                    truncated: false,
                })
                .collect())
        }

        async fn embed_query(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
            self.journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(("embed_query".to_owned(), texts.to_vec()));
            Ok(texts
                .iter()
                .map(|_| Embedding {
                    vector: vec![0.0, 1.0, 0.0],
                    truncated: false,
                })
                .collect())
        }
    }

    /// `Must` étape 6 : hors du résultat vectoriel, les Memory au mot sortent par `memory_id`
    /// croissant, quel que soit l'ordre rendu par la base.
    #[test]
    fn les_memory_au_mot_sans_rang_sortent_par_identifiant() {
        let rendu = super::fusionner(Vec::new(), vec!["d".to_string(), "c".to_string()], 10);
        let ids: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
        assert_eq!(ids, ["c", "d"]);
    }

    /// Tests sans base : le fournisseur de test suffit (`SkillIndex`, `Scenario` de S5).
    mod sans_base {
        use super::super::CacheVecteurs;
        use super::super::ClefSkill;
        use super::super::SEARCH_UNAVAILABLE;
        use super::super::SKILL_CACHE_MAX;
        use super::super::SkillIndex;
        use super::Distingue;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::provider::EmbeddingProvider;
        use crate::embedding::provider::ProviderError;
        use crate::embedding::test_support::ScriptedProvider;
        use ::lymaille::SemanticSearch as _;
        use ::lymaille::skill_embedding_text;
        use sea_orm::DbBackend;
        use sea_orm::MockDatabase;
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        /// Requête commune : son vecteur est fixé par le fournisseur de test.
        const REQUETE: &str = "requête de tri";

        /// Service sans base (aucune requête) avec le fournisseur `fournisseur`.
        fn service<E: EmbeddingProvider>(fournisseur: Arc<E>) -> EmbeddingService {
            EmbeddingService::new(MockDatabase::new(DbBackend::Postgres).into_connection())
                .expect("le service d'embedding se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
        }

        /// Trois skills (nom, texte `skill_embedding_text`), dans cet ordre : `alpha`, `beta`, `gamma`.
        fn trois_skills() -> Vec<(String, String)> {
            [
                ("alpha", "trie les listes", "corps alpha"),
                ("beta", "cherche le tri", "corps beta"),
                ("gamma", "compte les mots", "corps gamma"),
            ]
            .into_iter()
            .map(|(nom, description, corps)| (nom.to_string(), skill_embedding_text(nom, description, corps)))
            .collect()
        }

        /// Fournisseur de test de modèle `modele` : la requête est proche de `beta`, chaque skill
        /// a son vecteur de base (`alpha` en x, `beta` en y, `gamma` en z).
        fn fournisseur_tri(modele: &str, skills: &[(String, String)]) -> ScriptedProvider {
            let vecteurs = [vec![1.0, 0.0, 0.0], vec![0.0, 1.0, 0.0], vec![0.0, 0.0, 1.0]];
            let mut fournisseur =
                ScriptedProvider::nouveau(modele, 3).avec_vecteur(REQUETE, vec![0.1, 0.9, 0.0]);
            for ((_, texte), vecteur) in skills.iter().zip(vecteurs) {
                fournisseur = fournisseur.avec_vecteur(texte, vecteur);
            }
            fournisseur
        }

        /// Scenario « les skills se cherchent par le sens » : trois skills et un fournisseur de
        /// test ; une requête proche du deuxième, limite 2 : le deuxième vient en tête, deux
        /// couples au plus, scores dans `[0, 1]` décroissants, aucun corps (seuls des noms sortent).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn les_skills_se_cherchent_par_le_sens() {
            let skills = trois_skills();
            let fournisseur = Arc::new(fournisseur_tri("skills-sens", &skills));
            let index = SkillIndex::new(service(fournisseur), skills);
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(2).expect("une limite non nulle"))
                .expect("la recherche de skills réussit");
            let noms: Vec<&str> = rendu.iter().map(|(_, nom)| nom.as_str()).collect();
            assert_eq!(
                noms,
                vec!["beta", "alpha"],
                "le deuxième en tête, deux couples au plus"
            );
            assert!(
                rendu.iter().all(|(score, _)| (0.0..=1.0).contains(score)),
                "scores dans [0, 1] : {rendu:?}"
            );
            assert!(
                rendu.windows(2).all(|paire| paire[0].0 >= paire[1].0),
                "scores décroissants : {rendu:?}"
            );
        }

        /// Scenario « le cache évite de revectoriser » : le même index cherché deux fois ; la
        /// seconde recherche ne fait parvenir au fournisseur que la requête.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn le_cache_evite_de_revectoriser() {
            let skills = trois_skills();
            let fournisseur = Arc::new(fournisseur_tri("skills-cache", &skills));
            let index = SkillIndex::new(service(Arc::clone(&fournisseur)), skills);
            let limite = NonZeroUsize::new(2).expect("une limite non nulle");
            index
                .search(REQUETE, limite)
                .expect("la première recherche réussit");
            let avant = fournisseur.appels().len();
            index
                .search(REQUETE, limite)
                .expect("la seconde recherche réussit");
            let appels = fournisseur.appels();
            assert_eq!(
                appels[avant..].to_vec(),
                vec![vec![REQUETE.to_string()]],
                "la seconde recherche n'envoie que la requête"
            );
        }

        /// Tâche 0.13.0 (`./semantic.sdd`) : dans `SkillIndex`, la question est une requête —
        /// elle passe par `embed_query`, les textes des skills par `embed`. Première recherche :
        /// la question puis les textes absents du cache ; seconde recherche : la question seule,
        /// toujours par `embed_query` (le cache évite de revectoriser les documents, Scenario
        /// « le cache évite de revectoriser »). Modèle propre au test : la clé du cache global
        /// `(sha256, modèle, dimension)` ne croise aucun autre test.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn la_question_des_skills_est_une_requete() {
            let skills = trois_skills();
            let textes: Vec<String> = skills.iter().map(|(_, texte)| texte.clone()).collect();
            let (fournisseur, journal) = Distingue::nouveau("skills-distinct-013");
            let fournisseur = Arc::new(fournisseur);
            let index = SkillIndex::new(service(Arc::clone(&fournisseur)), skills);
            let limite = limite(2);
            index
                .search(REQUETE, limite)
                .expect("la première recherche réussit");
            let premier: Vec<(String, Vec<String>)> = journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            assert_eq!(
                premier,
                vec![
                    ("embed_query".to_owned(), vec![REQUETE.to_string()]),
                    ("embed".to_owned(), textes),
                ],
                "la question par embed_query, les textes des skills par embed"
            );
            index
                .search(REQUETE, limite)
                .expect("la seconde recherche réussit");
            let total: Vec<(String, Vec<String>)> = journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            assert_eq!(
                &total[premier.len()..],
                &[("embed_query".to_owned(), vec![REQUETE.to_string()])],
                "la seconde recherche n'envoie que la requête, par embed_query"
            );
        }

        /// Le cache est propre au modèle : le même texte de skill, sous un autre modèle, est
        /// revectorisé (`./semantic.sdd`, clé `(sha256, modèle, dimension)`).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn le_cache_distingue_le_modele() {
            let skills = trois_skills();
            let limite = NonZeroUsize::new(2).expect("une limite non nulle");
            let premier = Arc::new(fournisseur_tri("skills-modele-a", &skills));
            SkillIndex::new(service(premier), skills.clone())
                .search(REQUETE, limite)
                .expect("la recherche sous le premier modèle réussit");
            let second = Arc::new(fournisseur_tri("skills-modele-b", &skills));
            SkillIndex::new(service(Arc::clone(&second)), skills)
                .search(REQUETE, limite)
                .expect("la recherche sous le second modèle réussit");
            assert!(
                second.appels().iter().any(|lot| lot.len() == 3),
                "les textes des skills sont revectorisés sous le nouveau modèle"
            );
        }

        /// Le cache LRU borne ses entrées à `SKILL_CACHE_MAX` et évince la moins récemment lue.
        #[test]
        fn le_cache_lru_evince_la_moins_recente() {
            fn clef(i: usize) -> ClefSkill {
                (format!("texte-{i}"), "modele".to_string(), 3)
            }
            let mut cache = CacheVecteurs::new(SKILL_CACHE_MAX);
            for i in 0..SKILL_CACHE_MAX {
                cache.put(clef(i), vec![1.0]);
            }
            assert!(
                cache.get(&clef(0)).is_some(),
                "la plus ancienne est là avant l'éviction"
            );
            cache.put(clef(SKILL_CACHE_MAX), vec![1.0]);
            assert!(
                cache.get(&clef(0)).is_some(),
                "la plus ancienne, lue récemment, reste"
            );
            assert!(
                cache.get(&clef(1)).is_none(),
                "la moins récemment lue est évincée"
            );
            assert!(
                cache.get(&clef(SKILL_CACHE_MAX)).is_some(),
                "la nouvelle entrée est là"
            );
        }

        /// Limite de test : `n` résultats au plus.
        fn limite(n: usize) -> NonZeroUsize {
            NonZeroUsize::new(n).expect("une limite non nulle")
        }

        /// Fournisseur de test de modèle `modele` et de dimension `dimensions`, aux vecteurs
        /// fixés par `vecteurs` (texte, vecteur).
        fn scripte(modele: &str, dimensions: usize, vecteurs: &[(&str, Vec<f64>)]) -> ScriptedProvider {
            vecteurs.iter().fold(
                ScriptedProvider::nouveau(modele, dimensions),
                |fournisseur, (texte, vecteur)| fournisseur.avec_vecteur(texte, vecteur.clone()),
            )
        }

        /// Fournisseur en panne : la recherche échoue par `SEARCH_UNAVAILABLE`, sans la requête,
        /// et jamais par un `Ok` vide (aucun repli silencieux).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn un_fournisseur_en_panne_echoue_sans_la_requete() {
            let fournisseur =
                Arc::new(ScriptedProvider::nouveau("skills-panne", 3).en_panne(ProviderError::Unavailable));
            let index = SkillIndex::new(service(fournisseur), trois_skills());
            let erreur = index
                .search("requête secrète", limite(2))
                .expect_err("fournisseur en panne : la recherche échoue");
            assert_eq!(erreur.to_string(), SEARCH_UNAVAILABLE);
            assert!(
                !erreur.to_string().contains("secrète"),
                "l'erreur ne porte pas la requête"
            );
        }

        /// Score `(1 + cos) / 2` à 1e-9 près, avec `cos = 1/√2` (requête `[1, 1, 0]`, skill
        /// `[1, 0, 0]`) : ni `0` ni `1`, donc distinct du cosinus brut.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn le_score_est_la_moitie_du_cosinus_decale() {
            let fournisseur = Arc::new(scripte(
                "skills-score",
                3,
                &[
                    ("requête score", vec![1.0, 1.0, 0.0]),
                    ("texte score", vec![1.0, 0.0, 0.0]),
                ],
            ));
            let index = SkillIndex::new(
                service(fournisseur),
                vec![("beta".to_string(), "texte score".to_string())],
            );
            let rendu = index
                .search("requête score", limite(3))
                .expect("la recherche réussit");
            let (score, nom) = rendu.first().expect("un résultat");
            assert_eq!(nom, "beta");
            let attendu = f64::midpoint(1.0, std::f64::consts::FRAC_1_SQRT_2);
            assert!((score - attendu).abs() < 1e-9, "score {score} attendu {attendu}");
        }

        /// Même nom de skill, texte différent : le texte nouveau est revectorisé (la clé porte
        /// l'empreinte du texte, pas le nom).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn un_texte_change_est_revectorise() {
            let modele = "skills-texte";
            let premier = Arc::new(scripte(
                modele,
                3,
                &[
                    ("requête texte", vec![1.0, 0.0, 0.0]),
                    ("texte ancien", vec![1.0, 0.0, 0.0]),
                ],
            ));
            SkillIndex::new(
                service(premier),
                vec![("gamma".to_string(), "texte ancien".to_string())],
            )
            .search("requête texte", limite(2))
            .expect("la première recherche réussit");

            let second = Arc::new(scripte(
                modele,
                3,
                &[
                    ("requête texte", vec![1.0, 0.0, 0.0]),
                    ("texte nouveau", vec![0.0, 1.0, 0.0]),
                ],
            ));
            SkillIndex::new(
                service(Arc::clone(&second)),
                vec![("gamma".to_string(), "texte nouveau".to_string())],
            )
            .search("requête texte", limite(2))
            .expect("la seconde recherche réussit");
            assert!(
                second
                    .appels()
                    .iter()
                    .any(|lot| lot.contains(&"texte nouveau".to_string())),
                "le texte nouveau du même skill est revectorisé"
            );
        }

        /// Même nom de modèle, dimension différente : revectorisation (la dimension fait partie
        /// de la clé du cache).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn une_dimension_differente_est_revectorisee() {
            let modele = "skills-dimension";
            let premier = scripte(
                modele,
                3,
                &[
                    ("requête dim", vec![1.0, 0.0, 0.0]),
                    ("texte dim", vec![1.0, 0.0, 0.0]),
                ],
            );
            SkillIndex::new(
                service(Arc::new(premier)),
                vec![("delta".to_string(), "texte dim".to_string())],
            )
            .search("requête dim", limite(2))
            .expect("la recherche en dimension 3 réussit");

            let second = Arc::new(scripte(
                modele,
                4,
                &[
                    ("requête dim", vec![1.0, 0.0, 0.0, 0.0]),
                    ("texte dim", vec![0.0, 1.0, 0.0, 0.0]),
                ],
            ));
            SkillIndex::new(
                service(Arc::clone(&second)),
                vec![("delta".to_string(), "texte dim".to_string())],
            )
            .search("requête dim", limite(2))
            .expect("la recherche en dimension 4 réussit");
            assert!(
                second
                    .appels()
                    .iter()
                    .any(|lot| lot.contains(&"texte dim".to_string())),
                "le texte est revectorisé sous la nouvelle dimension"
            );
        }

        /// Requête vide : `invalid query`, et aucun appel au fournisseur.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn une_requete_vide_est_refusee_sans_appel() {
            let fournisseur = Arc::new(scripte("skills-vide", 3, &[]));
            let index = SkillIndex::new(service(Arc::clone(&fournisseur)), trois_skills());
            let erreur = index
                .search("", limite(2))
                .expect_err("une requête vide est refusée");
            assert_eq!(erreur.to_string(), "invalid query");
            assert!(
                fournisseur.appels().is_empty(),
                "aucun appel au fournisseur pour une requête invalide"
            );
        }

        /// Index sans skill, fournisseur présent : `Ok` vide, aucun appel au fournisseur.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn un_index_sans_skill_ne_consulte_pas_le_fournisseur() {
            let fournisseur = Arc::new(scripte("skills-sans", 3, &[]));
            let index = SkillIndex::new(service(Arc::clone(&fournisseur)), Vec::new());
            let rendu = index
                .search("requête sans skill", limite(2))
                .expect("un index sans skill rend une liste vide");
            assert!(rendu.is_empty(), "liste vide");
            assert!(
                fournisseur.appels().is_empty(),
                "aucun appel au fournisseur sans skill"
            );
        }

        /// Index sans skill et service sans fournisseur : `Ok` vide, même absent du fournisseur
        /// (`./semantic.sdd`, `Must`, arbitrage du développeur principal).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn un_index_sans_skill_ni_fournisseur_rend_une_liste_vide() {
            let service = EmbeddingService::new(MockDatabase::new(DbBackend::Postgres).into_connection())
                .expect("le service d'embedding se monte");
            let index = SkillIndex::new(service, Vec::new());
            let rendu = index
                .search("requête sans skill", limite(2))
                .expect("un index sans skill rend une liste vide, même sans fournisseur");
            assert!(rendu.is_empty(), "liste vide");
        }
    }

    /// Tests exigeant PostgreSQL + pgvector : `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::super::MemoryIndex;
        use super::super::SEARCH_UNAVAILABLE;
        use super::Distingue;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::provider::ProviderError;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::Comportement;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::lymaille::store::memory::SeaMemoryStore;
        use crate::lymaille::store::vector::register_lymaille_memories;
        use crate::migration::Migrator;
        use ::lymaille::Memory;
        use ::lymaille::MemoryLevel;
        use ::lymaille::MemoryScope;
        use ::lymaille::MemoryStore as _;
        use ::lymaille::SemanticSearch as _;
        use ::lymaille::SessionId;
        use ::lymaille::memory_embedding_text;
        use sea_orm::ConnectionTrait as _;
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        /// Base du banc : les tables de la crate, migrées par le migrateur central.
        async fn base() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db
        }

        /// Service d'embedding sur `db` avec le fournisseur `fournisseur` et les Memory inscrites.
        fn service(db: &DatabaseConnection, fournisseur: Arc<ScriptedProvider>) -> EmbeddingService {
            register_lymaille_memories(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(fournisseur)
                    .expect("le fournisseur se monte"),
            )
            .expect("les Memory s'inscrivent")
        }

        /// Requête commune des scénarios : son vecteur est fixé par le fournisseur scripté.
        const REQUETE: &str = "requête";

        /// Scenario « la recherche reste dans sa portée » : des Memory d'`alice` (utilisateur
        /// `alpha`, niveau session `s1`) et de `bob` (utilisateur `alpha`) ; la plus proche de
        /// la requête est celle de `bob`. L'index utilisateur d'`alice` ne rend que ses Memory
        /// utilisateur, par score décroissant.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_recherche_reste_dans_sa_portee() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let bob = SeaMemoryStore::new(db.clone(), "bob".to_string());
            let session = SessionId::new("s1").expect("un identifiant de session non vide");
            let a_proche =
                Memory::new("a-proche", "titre a proche", "corps a proche").expect("une Memory valide");
            let a_loin = Memory::new("a-loin", "titre a loin", "corps a loin").expect("une Memory valide");
            let a_session =
                Memory::new("a-session", "titre a session", "corps a session").expect("une Memory valide");
            let b_proche =
                Memory::new("b-proche", "titre b proche", "corps b proche").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &a_proche)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &a_loin)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::session(&session), &a_session)
                .await
                .expect("la Memory de session d'alice s'écrit");
            bob.put(&MemoryScope::user("alpha"), &b_proche)
                .await
                .expect("la Memory de bob s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_proche), vec![1.0, 0.2, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_loin), vec![0.0, 1.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_session), vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&b_proche), vec![1.0, 0.05, 0.0]),
            );
            let service = service(&db, fournisseur);
            // Toutes les Memory sont vectorisées : seule la portée décide de ce qui revient.
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 4, "les quatre Memory sont vectorisées");

            let index = MemoryIndex::new(
                service.clone(),
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche de la portée réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-proche", "a-loin"],
                "seules les Memory utilisateur d'alice, par score décroissant"
            );
            assert!(
                rendu.windows(2).all(|pair| pair[0].0 >= pair[1].0),
                "scores décroissants : {rendu:?}"
            );
        }

        /// Scenario « une Memory écrite est trouvée aussitôt » : une Memory utilisateur d'`alice`
        /// écrite à l'instant, non vectorisée, aucun step n'a tourné ; la recherche de sa portée
        /// la trouve.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn une_memory_ecrite_est_trouvee_aussitot() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let neuve = Memory::new("neuve", "sujet neuf", "corps neuf").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &neuve)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&neuve), vec![1.0, 0.0, 0.0]),
            );
            let service = service(&db, Arc::clone(&fournisseur));
            assert!(
                fournisseur.appels().is_empty(),
                "aucun step n'a tourné : le fournisseur n'a rien reçu"
            );

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["neuve"],
                "la Memory écrite à l'instant est trouvée"
            );
        }

        /// Scenario « la recherche de mémoire distingue la question » (tâche 0.13.0) : un
        /// fournisseur qui distingue `embed_query` et des Memory dont les vecteurs manquent ;
        /// la recherche de l'index passe la question par `embed_query` (voie `vector_ids`,
        /// `./search.sdd`) et les Memory à vectoriser par `embed` (réconciliation de la portée,
        /// `./reconcile.sdd`).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_recherche_de_memoire_distingue_la_question() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let une = Memory::new("une", "titre une", "corps une").expect("une Memory valide");
            let deux = Memory::new("deux", "titre deux", "corps deux").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &une)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &deux)
                .await
                .expect("la Memory d'alice s'écrit");

            let (fournisseur, journal) = Distingue::nouveau("memoire-distinct-013");
            let fournisseur = Arc::new(fournisseur);
            let service = register_lymaille_memories(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(fournisseur)
                    .expect("le fournisseur se monte"),
            )
            .expect("les Memory s'inscrivent");
            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let mut identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            identifiants.sort_unstable();
            assert_eq!(identifiants, vec!["deux", "une"], "les deux Memory reviennent");

            let appels: Vec<(String, Vec<String>)> = journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let questions: Vec<&Vec<String>> = appels
                .iter()
                .filter(|(methode, _)| methode == "embed_query")
                .map(|(_, textes)| textes)
                .collect();
            assert_eq!(
                questions,
                vec![&vec![REQUETE.to_string()]],
                "la question est vectorisée une seule fois, par embed_query : {appels:?}"
            );
            let texte_un = memory_embedding_text(&une);
            let texte_deux = memory_embedding_text(&deux);
            let documents: Vec<&Vec<String>> = appels
                .iter()
                .filter(|(methode, _)| methode == "embed")
                .map(|(_, textes)| textes)
                .collect();
            assert!(
                !documents.is_empty(),
                "les Memory manquantes sont vectorisées par embed : {appels:?}"
            );
            let vus: std::collections::HashSet<&str> = documents
                .iter()
                .flat_map(|lot| lot.iter())
                .map(String::as_str)
                .collect();
            assert_eq!(
                vus.len(),
                2,
                "les deux Memory sont vectorisées, jamais un autre texte : {appels:?}"
            );
            assert!(
                vus.contains(texte_un.as_str()) && vus.contains(texte_deux.as_str()),
                "les textes vectorisés sont ceux des Memory : {appels:?}"
            );
        }

        /// Must « une panne de réconciliation n'empêche pas la recherche » : une Memory d'`alice`
        /// est vectorisée par une réconciliation complète, une seconde est écrite ensuite (non
        /// vectorisée). La réconciliation de la portée échoue : la colonne `embedding_claimed_until`
        /// que sa réservation lit est retirée (une erreur de base, seule voie où `reconcile_scope`
        /// rend `Err`). La recherche rend quand même la Memory déjà indexée.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn une_panne_de_reconciliation_n_empeche_pas_la_recherche() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let indexee =
                Memory::new("indexee", "titre indexee", "corps indexee").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &indexee)
                .await
                .expect("la Memory indexée s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&indexee), vec![1.0, 0.0, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation initiale réussit");
            assert_eq!(rapport.embedded, 1, "la Memory indexée est vectorisée");

            let ajoutee =
                Memory::new("ajoutee", "titre ajoutee", "corps ajoutee").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &ajoutee)
                .await
                .expect("la Memory ajoutée s'écrit");
            db.execute_unprepared("ALTER TABLE miryad_lymaille_memories DROP COLUMN embedding_claimed_until")
                .await
                .expect("la colonne de bail se retire pour provoquer la panne");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la panne de réconciliation n'empêche pas la recherche");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(identifiants, vec!["indexee"], "la Memory déjà indexée est rendue");
        }

        /// Scenario « un fournisseur en panne échoue sans repli » : fournisseur en panne, une
        /// Memory contient le mot de la requête ; l'erreur est `SEARCH_UNAVAILABLE`, sans la
        /// requête, et aucun résultat par mot-clé n'est rendu.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn un_fournisseur_en_panne_echoue_sans_repli() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let memoire = Memory::new("canard", "titre canard", "corps canard").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &memoire)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur =
                Arc::new(ScriptedProvider::nouveau("m1", 3).en_panne(ProviderError::Unavailable));
            let service = service(&db, fournisseur);
            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let erreur = index
                .search("canard", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect_err("fournisseur en panne : la recherche échoue");
            assert_eq!(
                erreur.to_string(),
                SEARCH_UNAVAILABLE,
                "le texte fixe, sans repli"
            );
            assert!(
                !erreur.to_string().contains("canard"),
                "l'erreur ne porte pas la requête"
            );
        }

        /// Scenario « un mot exact passe devant » (`DEC-6`, étapes 5 et 6 du `Must`) : trois
        /// Memory d'`alice` dont la plus éloignée de la requête contient « Tailwind » dans son
        /// corps, et une Memory de `bob` qui le contient aussi ; l'index d'`alice` cherche
        /// « tailwind » (casse différente) avec une limite de 2 : la Memory d'`alice` qui contient
        /// le mot revient en premier au score 1, suivie de la plus proche ; rien de `bob`.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn un_mot_exact_passe_devant() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let bob = SeaMemoryStore::new(db.clone(), "bob".to_string());
            let a_proche =
                Memory::new("a-proche", "titre a proche", "corps a proche").expect("une Memory valide");
            let a_milieu =
                Memory::new("a-milieu", "titre a milieu", "corps a milieu").expect("une Memory valide");
            let a_loin = Memory::new("a-loin", "titre a loin", "le corps parle de Tailwind")
                .expect("une Memory valide");
            let b_loin = Memory::new("b-loin", "titre b loin", "corps b loin avec Tailwind")
                .expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &a_proche)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &a_milieu)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &a_loin)
                .await
                .expect("la Memory d'alice s'écrit");
            bob.put(&MemoryScope::user("alpha"), &b_loin)
                .await
                .expect("la Memory de bob s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("tailwind", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_proche), vec![1.0, 0.1, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_milieu), vec![0.9, 0.3, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_loin), vec![0.0, 1.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&b_loin), vec![1.0, 0.05, 0.0]),
            );
            let service = service(&db, fournisseur);
            // Toutes les Memory sont vectorisées : seule la voie des mots doit faire passer
            // `a-loin` (la plus éloignée) devant.
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 4, "les quatre Memory sont vectorisées");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search("tailwind", NonZeroUsize::new(2).expect("une limite non nulle"))
                .expect("la recherche réussit");
            assert_eq!(rendu.len(), 2, "la limite de 2 est respectée : {rendu:?}");
            assert_eq!(
                rendu.first(),
                Some(&(1.0, "a-loin".to_string())),
                "la Memory au mot exact passe devant au score 1 : {rendu:?}"
            );
            assert_eq!(
                rendu.get(1).map(|(_, id)| id.as_str()),
                Some("a-proche"),
                "suivie de la plus proche : {rendu:?}"
            );
            assert!(
                rendu.get(1).is_some_and(|(score, _)| *score < 1.0),
                "la plus proche garde son score vectoriel : {rendu:?}"
            );
            assert!(
                rendu.iter().all(|(_, id)| id != "b-loin"),
                "rien de bob : {rendu:?}"
            );
        }

        /// `Must` de l'étape 5 (`DEC-6`) : `%`, `_` et `\` sont pris littéralement
        /// (échappement de `/src/embedding/search.sdd`), la casse est ignorée. Une Memory au
        /// texte littéral passe devant au score 1 ; une Memory que les jokers non échappés
        /// feraient matcher (« 100x », « aXb ») ne passe pas devant.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn les_metacaracteres_sont_pris_litteralement() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let memoire =
                Memory::new("memoire", "titre memoire", "corps 100% et a_b").expect("une Memory valide");
            let leurre =
                Memory::new("leurre", "titre leurre", "corps 100x et aXb").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &memoire)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &leurre)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("100% A_B", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&memoire), vec![0.5, 0.8, 0.0])
                    .avec_vecteur(&memory_embedding_text(&leurre), vec![0.99, 0.1, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 2, "les deux Memory sont vectorisées");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            // Requête en casse différente du corps (« A_B » contre « a_b »).
            let rendu = index
                .search("100% A_B", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            assert_eq!(rendu.len(), 2, "les deux Memory reviennent : {rendu:?}");
            assert_eq!(
                rendu.first(),
                Some(&(1.0, "memoire".to_string())),
                "le texte littéral passe devant au score 1, la casse ignorée : {rendu:?}"
            );
            assert!(
                rendu.get(1).is_some_and(|(score, _)| *score < 1.0),
                "le leurre aux jokers n'est pas un résultat par mot-clé : {rendu:?}"
            );
        }

        /// Scenario « les mots ne sortent pas de la portée » : des Memory d'`alice` au niveau
        /// utilisateur, au niveau session `s1` et au niveau partagé, et de `bob`, toutes
        /// contenant le mot cherché ; l'index utilisateur d'`alice` ne rend que sa Memory de
        /// niveau utilisateur. Les trois autres vivent hors de la portée de l'index (un autre
        /// niveau, un autre `subject`) : elles sont bien dans la table, la voie des mots comme
        /// la voie vectorielle doivent les laisser dehors.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn les_mots_ne_sortent_pas_de_la_portee() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let bob = SeaMemoryStore::new(db.clone(), "bob".to_string());
            let session = SessionId::new("s1").expect("un identifiant de session non vide");
            let a_utilisateur = Memory::new("a-utilisateur", "titre a utilisateur", "corps canari")
                .expect("une Memory valide");
            let a_session =
                Memory::new("a-session", "titre a session", "corps canari").expect("une Memory valide");
            let a_partage =
                Memory::new("a-partage", "titre a partage", "corps canari").expect("une Memory valide");
            let b_utilisateur = Memory::new("b-utilisateur", "titre b utilisateur", "corps canari")
                .expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &a_utilisateur)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::session(&session), &a_session)
                .await
                .expect("la Memory de session d'alice s'écrit");
            alice
                .put(&MemoryScope::shared("alpha"), &a_partage)
                .await
                .expect("la Memory partagée d'alice s'écrit");
            bob.put(&MemoryScope::user("alpha"), &b_utilisateur)
                .await
                .expect("la Memory de bob s'écrit");
            let a_autre = Memory::new("a-autre-reference", "titre a autre reference", "corps canari")
                .expect("une Memory valide");
            alice
                .put(&MemoryScope::user("beta"), &a_autre)
                .await
                .expect("la Memory d'une autre référence s'écrit");

            let fournisseur =
                Arc::new(ScriptedProvider::nouveau("m1", 3).avec_vecteur("canari", vec![1.0, 0.0, 0.0]));
            let service = service(&db, fournisseur);
            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search("canari", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-utilisateur"],
                "seule la Memory de niveau utilisateur d'alice revient, ni sa session, ni son partagé, ni celle de bob : {rendu:?}"
            );
        }

        /// Scenario « tous les mots, dans le titre ou le corps » (`DEC-6`, étape 5) : une Memory
        /// avec les deux mots répartis entre titre et corps, une avec un seul des deux, une dont
        /// seul le titre contient les deux ; l'index cherche les deux mots : la première et la
        /// troisième sont au score 1, celle qui n'a qu'un mot garde son score vectoriel.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn tous_les_mots_dans_le_titre_ou_le_corps() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let repartis =
                Memory::new("a-repartis", "alpha", "le corps dit beta").expect("une Memory valide");
            let seul = Memory::new("a-seul", "titre seul", "seulement alpha").expect("une Memory valide");
            let au_titre = Memory::new("a-titre", "alpha beta", "corps sans mot").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &repartis)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &seul)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &au_titre)
                .await
                .expect("la Memory d'alice s'écrit");

            // Rang vectoriel : `a-repartis` la plus proche, puis `a-seul`, puis `a-titre` — les
            // deux mots réunis passent devant quelle que soit leur position vectorielle.
            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("alpha beta", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&repartis), vec![1.0, 0.1, 0.0])
                    .avec_vecteur(&memory_embedding_text(&seul), vec![0.9, 0.2, 0.0])
                    .avec_vecteur(&memory_embedding_text(&au_titre), vec![0.7, 0.5, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 3, "les trois Memory sont vectorisées");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search("alpha beta", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            // Le score de la voie des mots est exactement 1 ; comparé à une marge près (lint
            // `float_cmp` du harnais `pedantic`).
            let marge = 1e-9;
            let au_score_un: Vec<&str> = rendu
                .iter()
                .filter(|(score, _)| (score - 1.0).abs() < marge)
                .map(|(_, id)| id.as_str())
                .collect();
            assert_eq!(
                au_score_un,
                vec!["a-repartis", "a-titre"],
                "les deux mots réunis, dans le titre ou le corps, passent au score 1 : {rendu:?}"
            );
            assert_eq!(rendu.len(), 3, "les trois Memory reviennent : {rendu:?}");
            assert!(
                rendu
                    .iter()
                    .find(|(_, id)| id == "a-seul")
                    .is_some_and(|(score, _)| *score < 1.0),
                "celle qui n'a qu'un mot garde son score vectoriel : {rendu:?}"
            );
        }

        /// Scenario « ordre entre les Memory au mot » (`DEC-6`, étape 6) : quatre Memory
        /// contenant le mot, deux dans le résultat vectoriel **dans l'ordre inverse de leurs
        /// identifiants** (`b-canari` puis `a-canari`), deux hors de ce résultat — le fournisseur
        /// refuse leurs textes, elles ne sont donc jamais vectorisées —, une limite qui les rend
        /// toutes : d'abord celles du résultat vectoriel dans leur rang, puis les autres par
        /// `memory_id` croissant. Les deux hors du résultat vectoriel sont **écrites** dans
        /// l'ordre inverse de leurs identifiants, pour que l'ordre naturel de la base ne puisse
        /// pas passer pour l'attendu.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn ordre_entre_les_memory_au_mot() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let b_canari =
                Memory::new("b-canari", "titre b canari", "corps canari").expect("une Memory valide");
            let a_canari =
                Memory::new("a-canari", "titre a canari", "corps canari").expect("une Memory valide");
            let d_canari =
                Memory::new("d-canari", "titre d canari", "corps canari").expect("une Memory valide");
            let c_canari =
                Memory::new("c-canari", "titre c canari", "corps canari").expect("une Memory valide");
            for (scope, memoire) in [
                (&MemoryScope::user("alpha"), &b_canari),
                (&MemoryScope::user("alpha"), &a_canari),
                (&MemoryScope::user("alpha"), &d_canari),
                (&MemoryScope::user("alpha"), &c_canari),
            ] {
                alice
                    .put(scope, memoire)
                    .await
                    .expect("la Memory d'alice s'écrit");
            }

            // `b-canari` et `a-canari` sont vectorisées (la plus proche d'abord) ; les textes des
            // deux autres sont refusés par le fournisseur : elles restent hors du résultat
            // vectoriel, et la réconciliation de la recherche les laisse sous leur bail d'échec.
            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("canari", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&b_canari), vec![1.0, 0.05, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_canari), vec![0.9, 0.15, 0.0])
                    .avec_comportement(&memory_embedding_text(&c_canari), Comportement::Rejected)
                    .avec_comportement(&memory_embedding_text(&d_canari), Comportement::Rejected),
            );
            let service = service(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(
                rapport.embedded, 2,
                "seules les deux Memory acceptées par le fournisseur sont vectorisées"
            );

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search("canari", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["b-canari", "a-canari", "c-canari", "d-canari"],
                "les deux du résultat vectoriel dans leur rang (l'inverse de leurs identifiants), puis les autres par memory_id croissant : {rendu:?}"
            );
        }

        /// Scenario « la requête par mots en échec » (étape 5 du `Must`) : une requête par mots
        /// que la base refuse — un octet NUL, que PostgreSQL refuse dans un motif — alors que la
        /// voie vectorielle a réussi ; la recherche échoue par `SEARCH_UNAVAILABLE`, sans rendre
        /// un résultat partiel : la Memory qui contient « canard » n'est pas rendue seule.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_requete_par_mots_en_echec() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let memoire = Memory::new("canard", "titre canard", "corps canard").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &memoire)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("canard", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&memoire), vec![1.0, 0.0, 0.0]),
            );
            let service = service(&db, fournisseur);
            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            // « canard » matcherait la Memory ; l'octet NUL du second mot fait échouer la seule
            // requête par mots, la voie vectorielle ayant réussi.
            let erreur = index
                .search("canard \0", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect_err("la requête par mots en échec fait échouer la recherche");
            assert_eq!(
                erreur.to_string(),
                SEARCH_UNAVAILABLE,
                "le texte fixe, sans résultat partiel"
            );
            assert!(
                !erreur.to_string().contains("canard"),
                "l'erreur ne porte pas la requête"
            );
        }

        /// Scenario « des mots courts seuls ne passent pas devant » (`./semantic.sdd`, étape 5) :
        /// la plus éloignée de la requête contient « de ». La recherche « de » saute l'étape 5
        /// (aucun mot d'au moins trois caractères) et rend l'ordre vectoriel seul ; « de
        /// CSS » l'applique avec ses deux mots et fait passer la Memory au score 1.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn des_mots_courts_seuls_ne_passent_pas_devant() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let a_proche =
                Memory::new("a-proche", "titre a proche", "corps a proche").expect("une Memory valide");
            let a_milieu =
                Memory::new("a-milieu", "titre a milieu", "corps a milieu CSS").expect("une Memory valide");
            let a_loin =
                Memory::new("a-loin", "titre a loin", "le corps parle de CSS").expect("une Memory valide");
            for memoire in [&a_proche, &a_milieu, &a_loin] {
                alice
                    .put(&MemoryScope::user("alpha"), memoire)
                    .await
                    .expect("la Memory d'alice s'écrit");
            }

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("de", vec![1.0, 0.0, 0.0])
                    .avec_vecteur("de CSS", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_proche), vec![1.0, 0.1, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_milieu), vec![0.9, 0.3, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_loin), vec![0.0, 1.0, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 3, "les trois Memory sont vectorisées");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let limite = NonZeroUsize::new(10).expect("une limite non nulle");

            // « de » seul : l'étape 5 est sautée, l'ordre vectoriel seul revient.
            let rendu = index.search("de", limite).expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-proche", "a-milieu", "a-loin"],
                "l'ordre vectoriel seul, sans passage au score 1 : {rendu:?}"
            );
            assert!(
                rendu.iter().all(|(score, _)| *score < 1.0),
                "aucun résultat par mot-clé pour un mot court seul : {rendu:?}"
            );

            // « de CSS » : « CSS » a au moins trois caractères, l'étape 5 s'applique
            // avec ses deux mots.
            let rendu = index.search("de CSS", limite).expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-loin", "a-proche", "a-milieu"],
                "la Memory aux deux mots passe devant au score 1 : {rendu:?}"
            );
            assert_eq!(
                rendu.first(),
                Some(&(1.0, "a-loin".to_string())),
                "la recherche par les mots s'applique avec ses deux mots : {rendu:?}"
            );
        }

        /// La longueur d'un mot se compte en **caractères**, pas en octets (`./semantic.sdd`,
        /// étape 5 : « au moins trois caractères ») : « éé » fait deux caractères pour quatre
        /// octets et ne déclenche pas la recherche par les mots.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_longueur_des_mots_compte_en_caracteres() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let a_proche =
                Memory::new("a-proche", "titre a proche", "corps a proche").expect("une Memory valide");
            let a_accent = Memory::new("a-accent", "titre a accent", "note éé").expect("une Memory valide");
            for memoire in [&a_proche, &a_accent] {
                alice
                    .put(&MemoryScope::user("alpha"), memoire)
                    .await
                    .expect("la Memory d'alice s'écrit");
            }

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur("éé", vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_proche), vec![1.0, 0.1, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_accent), vec![0.0, 1.0, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 2, "les deux Memory sont vectorisées");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search("éé", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-proche", "a-accent"],
                "l'ordre vectoriel seul : « éé » vaut deux caractères, pas trois octets : {rendu:?}"
            );
            assert!(
                rendu.iter().all(|(score, _)| *score < 1.0),
                "aucun résultat par mot-clé : {rendu:?}"
            );
        }
    }
}
