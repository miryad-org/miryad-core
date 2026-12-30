//! Recherche sémantique sous la politique de lecture (`./search.sdd`, DSD
//! `miryad-core/embedding`, `FR-6`, `DEC-1`, `DEC-4`, `DEC-10`, `DEC-11`) : la seule recherche
//! de la crate — exacte, par distance cosinus, filtre d'accès dans la **même** requête, repli
//! par mot-clé signalé. REST, MCP, module d'agents et flux la reprennent.

use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue;
use sea_orm::ColumnTrait;
use sea_orm::Condition;
use sea_orm::ConnectionTrait as _;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::IntoActiveModel;
use sea_orm::Iterable;
use sea_orm::PrimaryKeyToColumn;
use sea_orm::QueryFilter as _;
use sea_orm::TryGetable;
use sea_orm::Value;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Asterisk;
use sea_orm::sea_query::BinOper;
use sea_orm::sea_query::CaseStatement;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::Func;
use sea_orm::sea_query::Order;
use sea_orm::sea_query::Query;
use std::collections::HashMap;
use std::fmt;
use std::time::Duration;
use tracing::warn;

use crate::auth::principal::AuthPrincipal;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::error::EmbeddingFailure;
use crate::embedding::migration::colonnes_crate_posees;
use crate::embedding::provider::embed_query_checked;
use crate::embedding::provider::vector_literal;
use crate::embedding::source::EmbeddableResource;
use crate::embedding::source::declaration;
use crate::embedding::target::Target;
use crate::rbac::ListAccess;
use crate::rbac::list_access;
use crate::users::resolve_user;

/// Limite de recherche par défaut quand le paramètre est absent (`./search.sdd`, `Exposes`).
pub const DEFAULT_SEARCH_LIMIT: u64 = 10;
/// Limite maximale acceptée — toute limite plus haute est ramenée à cette borne
/// (`./search.sdd`, `Exposes`).
pub const MAX_SEARCH_LIMIT: u64 = 50;
/// Longueur maximale de la requête, en octets (`./search.sdd`, `Exposes`).
pub const MAX_QUERY_BYTES: usize = 2_048;
/// Seuil maximal accepté pour `max_distance` — la distance cosinus ne dépasse pas 2
/// (`./search.sdd`, `Accepts`).
const MAX_DISTANCE: f64 = 2.0;
/// Colonne de vecteur posée par `./migration.sdd` — nom fixe de la crate, jamais une valeur
/// d'appelant.
const COLONNE_VECTEUR: &str = "embedding";
/// Colonne de modèle posée par `./migration.sdd`.
const COLONNE_MODELE: &str = "embedding_model";
/// Colonne de péremption posée par `./migration.sdd` — nom fixe de la crate ; son prédicat
/// est celui de `needs_work_sql` de `./reconcile.rs`, que `./search.sdd` reprend pour son
/// compte.
const COLONNE_PERIMEE: &str = "embedding_stale";
/// Catégorie fixe tracée quand le repli sert sur une base sans les colonnes vectorielles
/// (`./search.sdd`, `Must`, base sans les colonnes vectorielles, Amendement 2026-12-26,
/// `FR-10`) : jamais la requête.
const COLONNES_ABSENTES: &str = "colonnes_absentes";

/// Le mode du compte « à traiter » (`./search.sdd`, `Must`, base sans les colonnes
/// vectorielles) : `Preditat` porte le prédicat « à traiter » complet — ou, sans fournisseur,
/// `embedding_stale` seul ; `Condition` compte toutes les lignes de la condition, car sur une
/// base sans les colonnes vectorielles aucune n'est vectorisée.
enum CompteMode {
    /// Le prédicat « à traiter » de `needs_work_sql` (`./reconcile.rs`).
    Preditat,
    /// Toutes les lignes de la condition : base sans les colonnes vectorielles (`FR-10`).
    Condition,
}

/// Les paramètres d'une recherche, tels que reçus d'une surface (`./search.sdd`, `Exposes`).
#[derive(Clone, Default)]
pub struct SearchParams {
    /// Texte cherché ; les espaces de bord sont retirés par `validate`.
    pub query: String,
    /// Nombre de résultats voulus ; absent = `DEFAULT_SEARCH_LIMIT`, ramené dans
    /// `1..=MAX_SEARCH_LIMIT`.
    pub limit: Option<u64>,
    /// Distance cosinus maximale acceptée ; absent = aucun seuil.
    pub max_distance: Option<f64>,
}

/// Le `Debug` ne montre jamais la requête (`./search.sdd`, `Exposes`) : seul son volume.
impl fmt::Debug for SearchParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchParams")
            .field("query", &format_args!("<{} octets>", self.query.len()))
            .field("limit", &self.limit)
            .field("max_distance", &self.max_distance)
            .finish()
    }
}

/// Un résultat de recherche : le modèle (ou la clé, côté `search_ids`) et sa distance cosinus ;
/// `None` dans le repli par mot-clé (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct SearchHit<T> {
    /// L'élément rendu.
    pub item: T,
    /// Distance cosinus de la requête, `None` quand la recherche est en repli.
    pub distance: Option<f64>,
}

/// Les résultats d'une recherche (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct SearchResults<T> {
    /// Les résultats, dans l'ordre rendu par la recherche.
    pub items: Vec<SearchHit<T>>,
    /// Vrai quand le repli par mot-clé a servi — jamais un repli silencieux.
    pub degraded: bool,
    /// Nombre de lignes **de la condition d'accès** non à jour (`DEC-10`).
    pub not_up_to_date: u64,
}

/// Les paramètres après `validate` (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug)]
pub(crate) struct ValidParams {
    pub(crate) query: String,
    pub(crate) limit: u64,
    pub(crate) max_distance: Option<f64>,
}

/// Contrôle des paramètres avant toute requête (`./search.sdd`, `Must`).
///
/// # Errors
///
/// [`EmbeddingError::InvalidQuery`] : `"query"` si la requête, espaces de bord retirés, est
/// vide ou de plus de [`MAX_QUERY_BYTES`] ; `"max_distance"` si le seuil est non fini,
/// négatif ou supérieur à 2.
pub(crate) fn validate(params: SearchParams) -> Result<ValidParams, EmbeddingError> {
    let SearchParams {
        query,
        limit,
        max_distance,
    } = params;
    let query = query.trim().to_string();
    if query.is_empty() || query.len() > MAX_QUERY_BYTES {
        return Err(EmbeddingError::InvalidQuery("query"));
    }
    let limit = match limit {
        None => DEFAULT_SEARCH_LIMIT,
        Some(0) => 1,
        Some(n) if n > MAX_SEARCH_LIMIT => MAX_SEARCH_LIMIT,
        Some(n) => n,
    };
    if max_distance.is_some_and(|seuil| !seuil.is_finite() || seuil < 0.0 || seuil > MAX_DISTANCE) {
        return Err(EmbeddingError::InvalidQuery("max_distance"));
    }
    Ok(ValidParams {
        query,
        limit,
        max_distance,
    })
}

/// Échappement LIKE du motif de repli (`./search.sdd`, `Must`) : `\`, `%` et `_` échappés par
/// `\` — PostgreSQL est appelé sans `ESCAPE`, sa convention d'échappement est donc le
/// backslash dans le motif. Le backslash est traité en premier, sinon il échapperait les
/// échappements produits ensuite. Partagé avec la recherche mixte des Memory
/// (`../lymaille/semantic.sdd`, étape 5), qui impose le même échappement.
pub(crate) fn echapper_ilike(texte: &str) -> String {
    let mut motif = String::with_capacity(texte.len());
    for caractere in texte.chars() {
        match caractere {
            '\\' => motif.push_str(r"\\"),
            '%' => motif.push_str(r"\%"),
            '_' => motif.push_str(r"\_"),
            autre => motif.push(autre),
        }
    }
    motif
}

/// Le compte des lignes **de `condition`** non à jour (`./search.sdd`, `Must`) : le prédicat
/// « à traiter » de `needs_work_sql` (`./reconcile.rs`) — périmée, ou modèle différent du
/// courant (`IS DISTINCT FROM`, donc le modèle absent compte), ou vecteur présent hors de la
/// dimension courante — ou, sans fournisseur, `embedding_stale` seul. `CompteMode::Condition`
/// (base sans les colonnes vectorielles, Amendement 2026-12-26) ne pose aucun prédicat :
/// toutes les lignes de la condition comptent, aucune n'étant vectorisée. Valeurs liées ;
/// seuls les noms contrôlés de la cible sont interpolés.
async fn compter_a_traiter(
    db: &DatabaseConnection,
    target: &dyn Target,
    condition: Condition,
    fournisseur: Option<(&str, i32)>,
    mode: CompteMode,
) -> Result<u64, EmbeddingFailure> {
    let table = Alias::new(target.table());
    let predicat = match mode {
        CompteMode::Condition => Condition::all(),
        CompteMode::Preditat => match fournisseur {
            None => Condition::all().add(Expr::col((table.clone(), COLONNE_PERIMEE))),
            Some((modele, dimensions)) => Condition::any()
                .add(Expr::col((table.clone(), COLONNE_PERIMEE)))
                .add(
                    Expr::col((table.clone(), COLONNE_MODELE))
                        .binary(BinOper::Custom("IS DISTINCT FROM"), Expr::val(modele)),
                )
                .add(
                    Condition::all()
                        .add(Expr::col((table.clone(), COLONNE_VECTEUR)).is_not_null())
                        .add(
                            Func::cust(Alias::new("vector_dims"))
                                .arg(Expr::col((table.clone(), COLONNE_VECTEUR)))
                                .ne(Expr::val(dimensions)),
                        ),
                ),
        },
    };
    let mut select = Query::select();
    select
        .expr_as(Func::count(Expr::col(Asterisk)), Alias::new("nombre"))
        .from(Alias::new(target.table()))
        .cond_where(condition)
        .cond_where(predicat);
    let ligne = db.query_one(&select).await.map_err(EmbeddingFailure::Db)?;
    let Some(ligne) = ligne else {
        // Un COUNT rend toujours une ligne ; une base qui n'en rend aucune compte zéro.
        return Ok(0);
    };
    let nombre: i64 = ligne.try_get("", "nombre").map_err(EmbeddingFailure::Db)?;
    Ok(u64::try_from(nombre).unwrap_or(0))
}

/// Le repli par mot-clé (`./search.sdd`, `Must`, case E13) : les lignes de `condition` dont
/// **une** colonne source contient la requête, insensible à la casse (`ILIKE`, `\`, `%` et `_`
/// échappés), par clé croissante, au plus `limit`, sans distance — `max_distance` est ignoré.
/// La catégorie est tracée en `warn!`, jamais la requête : le repli ne doit jamais être
/// silencieux. `fournisseur` porte modèle et dimension courants pour le compte « à traiter »
/// (`None` sans fournisseur : le compte se réduit à `embedding_stale`) ; `mode` choisit le
/// mode du compte (`CompteMode::Condition` sur une base sans les colonnes vectorielles,
/// Amendement 2026-12-26).
async fn repli_par_mot_cle<I>(
    service: &EmbeddingService,
    target: &dyn Target,
    categorie: &str,
    condition: Condition,
    params: &ValidParams,
    fournisseur: Option<(&str, i32)>,
    mode: CompteMode,
) -> Result<SearchResults<I>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    warn!(
        categorie = %categorie,
        "recherche sémantique en repli : voie vectorielle indisponible"
    );
    let db = service.db();
    let table = Alias::new(target.table());
    let cle = Expr::col((table.clone(), Alias::new(target.id_column())));
    let motif = format!("%{}%", echapper_ilike(&params.query));
    // Une disjonction d'`ILIKE` sur les colonnes sources, bornée par la même condition
    // d'accès que la voie vectorielle : jamais une ligne d'autrui.
    let mut source = Condition::any();
    for colonne in target.source_columns() {
        source = source.add(
            Expr::col((table.clone(), Alias::new(colonne)))
                .binary(BinOper::Custom("ILIKE"), Expr::val(motif.clone())),
        );
    }
    let mut select = Query::select();
    select
        .expr_as(cle.clone(), Alias::new("cle"))
        .from(Alias::new(target.table()))
        .cond_where(condition.clone())
        .cond_where(source)
        .order_by_expr(cle, Order::Asc)
        .limit(params.limit);
    let lignes = db.query_all(&select).await.map_err(EmbeddingFailure::Db)?;
    let mut items = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        let cle: I = ligne.try_get("", "cle").map_err(EmbeddingFailure::Db)?;
        items.push(SearchHit {
            item: cle,
            distance: None,
        });
    }
    let not_up_to_date = compter_a_traiter(db, target, condition, fournisseur, mode).await?;
    Ok(SearchResults {
        items,
        degraded: true,
        not_up_to_date,
    })
}

/// Les sept colonnes vectorielles sont-elles posées sur la table de `target` ? Sonde de
/// `./migration.sdd` (`colonnes_crate_posees`), qui n'a lieu **qu'APRÈS** un `DbErr` de la
/// voie vectorielle ou du compte (`./search.sdd`, `Must`, base sans les colonnes
/// vectorielles) : aucune requête de plus sur une base montée. Une sonde en échec remonte
/// son `DbErr`.
async fn colonnes_sont_posees(
    db: &DatabaseConnection,
    target: &dyn Target,
) -> Result<bool, EmbeddingFailure> {
    colonnes_crate_posees(db, target.table())
        .await
        .map_err(EmbeddingFailure::Db)
}

/// Le repli par mot-clé sondant les colonnes après un `DbErr` de son compte « à traiter »
/// (`./search.sdd`, `Must`, base sans les colonnes vectorielles, Amendement 2026-12-26,
/// `FR-10`) : colonnes présentes, l'erreur remonte comme avant ; colonnes absentes, le
/// repli reprend avec le compte des lignes de la condition — aucune n'est vectorisée.
async fn repli_avec_sonde<I>(
    service: &EmbeddingService,
    target: &dyn Target,
    categorie: &str,
    condition: Condition,
    params: &ValidParams,
    fournisseur: Option<(&str, i32)>,
) -> Result<SearchResults<I>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    let db = service.db();
    match repli_par_mot_cle(
        service,
        target,
        categorie,
        condition.clone(),
        params,
        fournisseur,
        CompteMode::Preditat,
    )
    .await
    {
        Err(EmbeddingFailure::Db(db_err)) => {
            if colonnes_sont_posees(db, target).await? {
                return Err(EmbeddingFailure::Db(db_err));
            }
            repli_par_mot_cle(
                service,
                target,
                categorie,
                condition,
                params,
                fournisseur,
                CompteMode::Condition,
            )
            .await
        }
        rendu => rendu,
    }
}

/// La recherche sous la politique de lecture de `E` (`./search.sdd`, `Exposes`).
///
/// # Errors
///
/// [`EmbeddingFailure::Invalid`] : refus de `validate`, table non enregistrée
/// (`InvalidDeclaration("not_registered")`), ou politique de lecture refusant l'appelant
/// ([`EmbeddingError::Forbidden`], avant tout appel au fournisseur). [`EmbeddingFailure::Db`] :
/// toute erreur de la base sur `resolve_user`, `list_access`, la recherche ou la relecture.
pub async fn search<E: EmbeddableResource>(
    service: &EmbeddingService,
    principal: &AuthPrincipal,
    params: SearchParams,
) -> Result<SearchResults<E::Model>, EmbeddingFailure> {
    let valide = validate(params)?;
    let declaration = declaration::<E>()?;
    let Some(cible) = service.target(&declaration.table) else {
        return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
            "not_registered",
        )));
    };
    let db = service.db();
    let user = resolve_user(db, &principal.subject, principal.email.as_deref())
        .await
        .map_err(EmbeddingFailure::Db)?;
    let condition = match list_access::<E>(db, &user).await.map_err(EmbeddingFailure::Db)? {
        ListAccess::Forbidden => {
            return Err(EmbeddingFailure::Invalid(EmbeddingError::Forbidden));
        }
        ListAccess::Unrestricted => Condition::all(),
        ListAccess::FilterByOwner(filtre) => filtre,
    };
    let rendu = search_ids::<E, i32>(service, cible, condition.clone(), &valide).await?;
    let cles: Vec<i32> = rendu.items.iter().map(|hit| hit.item).collect();
    let modeles: HashMap<i32, E::Model> = if cles.is_empty() {
        HashMap::new()
    } else {
        // La clé de la ressource est un `i32` (`RestEntity`) ; `declaration` a validé au
        // montage qu'une variante de clé primaire existe ; repli conservateur : sans colonne
        // lisible, aucune ligne ne peut être appariée, comme dans `./target.sdd`.
        let Some(colonne) = <E::PrimaryKey as Iterable>::iter()
            .next()
            .map(PrimaryKeyToColumn::into_column)
        else {
            return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
                "columns",
            )));
        };
        E::find()
            .filter(condition)
            .filter(colonne.is_in(cles))
            .all(db)
            .await
            .map_err(EmbeddingFailure::Db)?
            .into_iter()
            .filter_map(|modele| {
                let (ActiveValue::Set(Value::Int(Some(cle)))
                | ActiveValue::Unchanged(Value::Int(Some(cle)))) =
                    modele.clone().into_active_model().get(colonne)
                else {
                    // Une ligne lue par l'entité porte sa clé ; toute autre valeur est un
                    // appariement impossible, le modèle est omis.
                    return None;
                };
                Some((cle, modele))
            })
            .collect::<HashMap<i32, E::Model>>()
    };
    let items = rendu
        .items
        .iter()
        .filter_map(|hit| {
            par_cle(&modeles, hit.item).map(|item| SearchHit {
                item,
                distance: hit.distance,
            })
        })
        .collect();
    Ok(SearchResults {
        items,
        degraded: rendu.degraded,
        not_up_to_date: rendu.not_up_to_date,
    })
}

/// Lecture d'une clé dans la table des modèles relus ; l'absence est un modèle disparu, omis
/// (`./search.sdd`, `Must`), jamais une erreur.
fn par_cle<T>(modeles: &HashMap<i32, T>, cle: i32) -> Option<T>
where
    T: Clone,
{
    modeles.get(&cle).cloned()
}

/// Voie vectorielle seule (`./search.sdd`, `voie_vectorielle`, S4a) : vectorisation sous
/// échéance puis une requête. Rend `Ok(Err(catégorie))` là où la recherche replie (fournisseur
/// absent, en erreur, hors délai, vecteur refusé) sans rien exécuter d'autre que la
/// vectorisation. `I` est le type de la clé de la cible (`i32` ou `i64`).
async fn voie_vectorielle<I>(
    service: &EmbeddingService,
    target: &dyn Target,
    condition: Condition,
    params: &ValidParams,
) -> Result<Result<Vec<SearchHit<I>>, &'static str>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    let Some(fournisseur) = service.provider() else {
        return Ok(Err("fournisseur_absent"));
    };
    let modele = fournisseur.model_id().to_string();
    let dimensions = i32::try_from(fournisseur.dimensions())
        .map_err(|_| EmbeddingFailure::Invalid(EmbeddingError::InvalidConfig("dimensions")))?;
    // L'échéance de la requête et le contrôle du vecteur rendent la cause du repli plutôt
    // qu'une erreur : trois catégories fixes, jamais la requête ni le vecteur.
    let vecteur: Result<Vec<f64>, &'static str> = match tokio::time::timeout(
        Duration::from_secs(service.limits().query_timeout_secs),
        embed_query_checked(&*fournisseur, std::slice::from_ref(&params.query)),
    )
    .await
    {
        Err(_elapsed) => Err("delai_depasse"),
        Ok(Err(_)) => Err("fournisseur_defaillant"),
        Ok(Ok(mut embeddings)) => match embeddings.pop() {
            Some(embedding) => Ok(embedding.vector),
            None => Err("vecteur_invalide"),
        },
    };
    let vecteur = match vecteur {
        Ok(vecteur) => vecteur,
        Err(categorie) => return Ok(Err(categorie)),
    };
    let db = service.db();
    let table = Alias::new(target.table());
    // Le nom de la clé vient de la déclaration validée au montage (`./target.sdd`) : Aliases
    // portés, jamais un nom d'appelant non contrôlé.
    let cle = Expr::col((table.clone(), Alias::new(target.id_column())));
    let vecteur_col = Expr::col((table.clone(), COLONNE_VECTEUR));
    let modele_col = Expr::col((table, COLONNE_MODELE));
    // `vector_dims(embedding) = d` : le garde du `CASE` comme filtre — une distance entre
    // dimensions différentes est une erreur PostgreSQL (`./search.sdd`, `Must`).
    let garde = Func::cust(Alias::new("vector_dims"))
        .arg(vecteur_col.clone())
        .eq(Expr::val(dimensions));
    let distance = Expr::Case(Box::new(CaseStatement::new().case(
        garde.clone(),
        vecteur_col.clone().binary(
            BinOper::Custom("<=>"),
            Expr::val(vector_literal(&vecteur)).cast_as(Alias::new("vector")),
        ),
    )));
    let mut select = Query::select();
    select
        .expr_as(cle.clone(), Alias::new("cle"))
        .expr_as(distance.clone(), Alias::new("distance"))
        .from(Alias::new(target.table()))
        .cond_where(condition)
        .and_where(vecteur_col.is_not_null())
        .and_where(modele_col.eq(Expr::val(modele.as_str())))
        .and_where(garde);
    if let Some(seuil) = params.max_distance {
        select.and_where(distance.clone().lte(Expr::val(seuil)));
    }
    select
        .order_by_expr(distance, Order::Asc)
        .order_by_expr(cle, Order::Asc)
        .limit(params.limit);
    let lignes = db.query_all(&select).await.map_err(EmbeddingFailure::Db)?;
    let mut items = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        let cle: I = ligne.try_get("", "cle").map_err(EmbeddingFailure::Db)?;
        let distance: Option<f64> = ligne.try_get("", "distance").map_err(EmbeddingFailure::Db)?;
        items.push(SearchHit { item: cle, distance });
    }
    Ok(Ok(items))
}

/// Le modèle et la dimension du fournisseur courant, pour le compte et le repli ; `None` sans
/// fournisseur. Une dimension hors `i32` est une erreur de configuration.
fn fournisseur_courant(service: &EmbeddingService) -> Result<Option<(String, i32)>, EmbeddingFailure> {
    let Some(fournisseur) = service.provider() else {
        return Ok(None);
    };
    let dimensions = i32::try_from(fournisseur.dimensions())
        .map_err(|_| EmbeddingFailure::Invalid(EmbeddingError::InvalidConfig("dimensions")))?;
    Ok(Some((fournisseur.model_id().to_string(), dimensions)))
}

/// Voie vectorielle seule (`./search.sdd`, `vector_ids`, S4a) : `None` là où la recherche
/// replie, sans aucun repli. Une ligne de la voie vectorielle porte toujours sa distance (le
/// garde `vector_dims` du `CASE` exclut les autres), d'où le `filter_map`.
#[cfg_attr(not(feature = "lymaille"), allow(dead_code))] // ../lymaille/semantic.sdd, S4 : consommé par `MemoryIndex` sous `lymaille` seulement ; sans `lymaille`, aucun consommateur.
pub(crate) async fn vector_ids<I>(
    service: &EmbeddingService,
    target: &dyn Target,
    condition: Condition,
    params: &ValidParams,
) -> Result<Option<Vec<(I, f64)>>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    match voie_vectorielle::<I>(service, target, condition, params).await? {
        Ok(items) => Ok(Some(
            items
                .into_iter()
                .filter_map(|hit| hit.distance.map(|distance| (hit.item, distance)))
                .collect(),
        )),
        Err(_categorie) => Ok(None),
    }
}

/// Le moteur commun, borné par `condition` (`./search.sdd`, `Exposes`) : la voie vectorielle
/// (`voie_vectorielle`), puis, sur repli, le repli par mot-clé. `I` est le type de la clé de la
/// cible (`i32` ou `i64`). Sur une base sans les colonnes vectorielles (Amendement 2026-12-26,
/// `FR-10`, `AC-12`), un `DbErr` de la voie vectorielle ou du compte sonde `./migration.sdd`
/// (`colonnes_sont_posees`, après l'erreur seulement) : colonnes absentes, repli par mot-clé
/// `degraded` dont le compte est celui des lignes de la condition ; colonnes présentes, le
/// `DbErr` remonte comme avant.
pub(crate) async fn search_ids<E: EntityTrait, I>(
    service: &EmbeddingService,
    target: &dyn Target,
    condition: Condition,
    params: &ValidParams,
) -> Result<SearchResults<I>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    let _ = core::marker::PhantomData::<E>;
    let fournisseur = fournisseur_courant(service)?;
    let fournisseur_repli = fournisseur
        .as_ref()
        .map(|(modele, dimensions)| (modele.as_str(), *dimensions));
    // Le compte « à traiter » porte la même condition d'accès que la recherche : clonée avant
    // que la voie vectorielle ne la consomme.
    let condition_repli = condition.clone();
    let condition_compte = condition.clone();
    let db = service.db();
    let items = match voie_vectorielle::<I>(service, target, condition, params).await {
        Ok(Ok(items)) => items,
        Ok(Err(categorie)) => {
            return repli_avec_sonde(
                service,
                target,
                categorie,
                condition_repli,
                params,
                fournisseur_repli,
            )
            .await;
        }
        Err(EmbeddingFailure::Db(db_err)) => {
            // La sonde des colonnes n'a lieu qu'après l'erreur (`Must`, base sans les
            // colonnes vectorielles) : aucune requête de plus sur une base montée.
            if !colonnes_sont_posees(db, target).await? {
                return repli_par_mot_cle(
                    service,
                    target,
                    COLONNES_ABSENTES,
                    condition_repli,
                    params,
                    fournisseur_repli,
                    CompteMode::Condition,
                )
                .await;
            }
            return Err(EmbeddingFailure::Db(db_err));
        }
        Err(autre) => return Err(autre),
    };
    match compter_a_traiter(
        db,
        target,
        condition_compte,
        fournisseur_repli,
        CompteMode::Preditat,
    )
    .await
    {
        Ok(not_up_to_date) => Ok(SearchResults {
            items,
            degraded: false,
            not_up_to_date,
        }),
        Err(EmbeddingFailure::Db(db_err)) => {
            // Même sonde après l'erreur du compte (`Must`, base sans les colonnes
            // vectorielles).
            if !colonnes_sont_posees(db, target).await? {
                return repli_par_mot_cle(
                    service,
                    target,
                    COLONNES_ABSENTES,
                    condition_repli,
                    params,
                    fournisseur_repli,
                    CompteMode::Condition,
                )
                .await;
            }
            Err(EmbeddingFailure::Db(db_err))
        }
        Err(autre) => Err(autre),
    }
}

#[cfg(test)]
mod tests {
    use super::MAX_QUERY_BYTES;
    use super::SearchHit;
    use super::SearchParams;
    use super::echapper_ilike;
    use super::search;
    use super::search_ids;
    use super::validate;
    use super::vector_ids;
    use crate::auth::principal::AuthPrincipal;
    use crate::auth::principal::PrincipalSource;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::error::EmbeddingFailure;
    use crate::embedding::provider::Embedding;
    use crate::embedding::provider::EmbeddingProvider;
    use crate::embedding::provider::ProviderError;
    use crate::embedding::target::ResourceTarget;
    use crate::embedding::test_support::ScriptedProvider;
    use async_trait::async_trait;
    use sea_orm::Condition;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm::Value;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// Entité des voies vectorielles : table `search_notes(id, title)`, lecture `Public`,
    /// colonne source `title`.
    mod notes {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "search_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Ressource `OwnerOnly` (Scenario « l'accès borne la recherche ») : table
    /// `search_owned_notes(id, title, owner_id)`.
    mod owned {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_owned_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
            pub owner_id: i32,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "search_owned_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn owner_column() -> Option<Column> {
                Some(Column::OwnerId)
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Ressource `AdminOnly` (Scenario « l'accès borne la recherche ») : table
    /// `search_admin_notes(id, title)`.
    mod adminres {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_admin_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "search_admin_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Principal d'appel, sans charge utile utile ici.
    fn principal(sujet: &str) -> AuthPrincipal {
        AuthPrincipal {
            subject: sujet.to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// Extrait la borne nommée par un refus en `InvalidQuery` ; tout autre rendu est un échec.
    fn regle_refus(rendu: Result<impl std::fmt::Debug, EmbeddingFailure>) -> &'static str {
        match rendu {
            Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidQuery(regle))) => regle,
            other => panic!("un InvalidQuery nommant la borne fautive était attendu, rendu : {other:?}"),
        }
    }

    /// Scenario « les paramètres invalides sont refusés avant tout » : sur un `MockDatabase`
    /// sans attente, une requête vide, blanche, de 2049 octets, puis le seuil `-0.1`, `2.1`,
    /// `NaN` — six `InvalidQuery` nommant le paramètre, sans qu'aucune requête n'atteigne la
    /// base et sans aucun appel au fournisseur.
    #[tokio::test]
    async fn scenario_les_parametres_invalides_sont_refuses_avant_tout() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(fournisseur.clone())
            .expect("le fournisseur se monte")
            .register::<notes::Entity>()
            .expect("la table s'enregistre");
        let valide = SearchParams {
            query: "recherche".to_string(),
            limit: None,
            max_distance: None,
        };
        let cas: Vec<(SearchParams, &str)> = vec![
            (
                SearchParams {
                    query: String::new(),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "   ".to_string(),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "a".repeat(MAX_QUERY_BYTES + 1),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(-0.1),
                },
                "max_distance",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(2.1),
                },
                "max_distance",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(f64::NAN),
                },
                "max_distance",
            ),
        ];
        assert_eq!(cas.len(), 6, "les six refus du Scenario sont couverts");
        for (params, regle) in cas {
            let rendu = search::<notes::Entity>(&service, &principal("alice"), params).await;
            assert_eq!(regle_refus(rendu), regle, "la borne fautive doit être nommée");
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
        assert!(
            fournisseur.appels().is_empty(),
            "aucun appel au fournisseur n'est fait"
        );
    }

    /// Échappement LIKE du motif de repli (`./search.sdd`, `Must`) : `\`, `%` et `_` échappés
    /// par `\`, le reste intact ; le backslash est traité en premier, sinon il échapperait les
    /// échappements produits ensuite.
    #[test]
    fn echappement_du_motif_du_repli() {
        assert_eq!(
            echapper_ilike("canard"),
            "canard",
            "sans joker, le texte est le motif"
        );
        assert_eq!(
            echapper_ilike(r"a%\_b"),
            r"a\%\\\_b",
            "les trois meta-caracteres echappes"
        );
        assert_eq!(
            echapper_ilike(r"\%"),
            r"\\\%",
            "le backslash premier, pas double echape"
        );
        assert_eq!(echapper_ilike(""), "", "le texte vide ne devient rien de plus");
    }

    /// Ligne brute `(cle)` telle que la rend la recherche textuelle du repli (`MockDatabase`).
    fn ligne_cle(cle: i32) -> BTreeMap<String, Value> {
        let mut ligne = BTreeMap::new();
        ligne.insert("cle".to_string(), Value::Int(Some(cle)));
        ligne
    }

    /// Ligne brute `nombre` rendue par la requête de compte (`MockDatabase`).
    fn ligne_compte(nombre: i64) -> BTreeMap<String, Value> {
        let mut ligne = BTreeMap::new();
        ligne.insert("nombre".to_string(), Value::BigInt(Some(nombre)));
        ligne
    }

    /// SQL rendu d'une instruction de la journalisée.
    fn instruction(transaction: &sea_orm::Transaction) -> String {
        transaction
            .statements()
            .first()
            .expect("une instruction par requete")
            .to_string()
    }

    /// Scenarios « sans fournisseur ou fournisseur en échec, le repli se dit » et « le compte
    /// des lignes non à jour est celui de l'appelant » — leur partie non-SQL, sur
    /// `MockDatabase` (case E13) : les branches dégradées rendent les lignes trouvées, jamais
    /// une liste vide, sans distance, et le compte réel, jamais 0. Deux requêtes sortent de
    /// `search_ids` : la recherche textuelle (`ILIKE` sur la colonne source, seuil ignoré) sous
    /// la condition, puis le compte « à traiter » — prédicat complet avec fournisseur
    /// (`embedding_stale`, modèle `IS DISTINCT FROM`, `vector_dims`), `embedding_stale` seul
    /// sans fournisseur. La sémantique SQL du repli (échappement, accès) est mordue sur le
    /// banc ; la panne du fournisseur est ici un `ScriptedProvider` `Unavailable`.
    #[tokio::test]
    async fn scenario_le_repli_degrade_rend_lignes_et_compte_reels() {
        let cible = ResourceTarget::<notes::Entity>::new().expect("la cible de la ressource se construit");
        let valide = validate(SearchParams {
            query: "canard".to_string(),
            limit: None,
            max_distance: Some(0.5),
        })
        .expect("des parametres valides");

        // Variante fournisseur en panne : la panne rend le repli, jamais une erreur.
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![ligne_cle(1), ligne_cle(2)], vec![ligne_compte(2)]])
            .into_connection();
        let temoin = db.clone();
        let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4).en_panne(ProviderError::Unavailable));
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(fournisseur.clone())
            .expect("le fournisseur se monte");
        let rendu = search_ids::<notes::Entity, i32>(&service, &cible, Condition::all(), &valide)
            .await
            .expect("la panne du fournisseur rend le repli, pas une erreur");
        assert!(rendu.degraded, "fournisseur en panne : le repli se dit");
        let cles: Vec<i32> = rendu.items.iter().map(|hit| hit.item).collect();
        assert_eq!(
            cles,
            vec![1, 2],
            "le repli rend les lignes trouvees, pas une liste vide"
        );
        assert!(
            rendu.items.iter().all(|hit| hit.distance.is_none()),
            "le repli rend sans distance"
        );
        assert_eq!(rendu.not_up_to_date, 2, "le repli rend le compte reel, pas 0");
        assert_eq!(
            fournisseur.appels().len(),
            1,
            "la voie vectorielle a ete tente une fois avant le repli"
        );
        let journal = temoin.into_transaction_log();
        assert_eq!(journal.len(), 2, "la recherche textuelle puis le compte");
        let texte = instruction(journal.first().expect("une premiere requete"));
        assert!(
            texte.contains("ILIKE"),
            "la recherche textuelle passe par ILIKE : {texte}"
        );
        assert!(
            texte.contains("search_notes") && texte.contains("title"),
            "sur la table et la colonne source de la cible : {texte}"
        );
        let compte = instruction(journal.get(1).expect("une seconde requete"));
        assert!(compte.contains("COUNT"), "le compte est un COUNT : {compte}");
        assert!(
            compte.contains("embedding_stale"),
            "le compte porte la peremption : {compte}"
        );
        assert!(
            compte.contains("IS DISTINCT FROM"),
            "avec fournisseur, le compte porte le modele courant : {compte}"
        );
        assert!(
            compte.contains("vector_dims"),
            "avec fournisseur, le compte porte la dimension courante : {compte}"
        );

        // Variante sans fournisseur : memes exigences, predicat de compte reduit a
        // `embedding_stale`.
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![ligne_cle(1)], vec![ligne_compte(7)]])
            .into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte");
        let rendu = search_ids::<notes::Entity, i32>(&service, &cible, Condition::all(), &valide)
            .await
            .expect("sans fournisseur, le repli rend une recherche reussie");
        assert!(rendu.degraded, "sans fournisseur : le repli se dit");
        let cles: Vec<i32> = rendu.items.iter().map(|hit| hit.item).collect();
        assert_eq!(cles, vec![1], "les lignes trouvees, pas une liste vide");
        assert!(
            rendu.items.iter().all(|hit| hit.distance.is_none()),
            "sans distance"
        );
        assert_eq!(rendu.not_up_to_date, 7, "le compte reel, pas 0");
        let journal = temoin.into_transaction_log();
        assert_eq!(journal.len(), 2, "la recherche textuelle puis le compte");
        let compte = instruction(journal.get(1).expect("une seconde requete"));
        assert!(
            compte.contains("embedding_stale"),
            "sans fournisseur, le compte porte embedding_stale : {compte}"
        );
        assert!(
            !compte.contains("IS DISTINCT FROM"),
            "sans fournisseur, le compte ignore modele et dimension : {compte}"
        );
    }

    /// Scenario « la voie vectorielle seule ne replie jamais » (`./search.sdd`, S4a) : sans
    /// fournisseur, puis avec un fournisseur en panne, `vector_ids` rend `None` et le journal de
    /// la base reste vide — aucune requête de repli.
    #[tokio::test]
    async fn scenario_la_voie_vectorielle_seule_ne_replie_jamais() {
        let cible = ResourceTarget::<notes::Entity>::new().expect("la cible de la ressource se construit");
        let valide = validate(SearchParams {
            query: "canard".to_string(),
            limit: None,
            max_distance: None,
        })
        .expect("des parametres valides");

        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte");
        let rendu = vector_ids::<i32>(&service, &cible, Condition::all(), &valide)
            .await
            .expect("sans fournisseur, la voie rend None sans erreur");
        assert!(
            rendu.is_none(),
            "sans fournisseur, la voie vectorielle seule rend None"
        );
        assert!(
            temoin.into_transaction_log().is_empty(),
            "sans fournisseur, aucune requête"
        );

        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4).en_panne(ProviderError::Unavailable));
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(fournisseur)
            .expect("le fournisseur se monte");
        let rendu = vector_ids::<i32>(&service, &cible, Condition::all(), &valide)
            .await
            .expect("fournisseur en panne, la voie rend None sans erreur");
        assert!(
            rendu.is_none(),
            "fournisseur en panne, la voie vectorielle seule rend None"
        );
        assert!(
            temoin.into_transaction_log().is_empty(),
            "fournisseur en panne, aucune requête de repli"
        );
    }

    /// Journal partagé du fournisseur factice [`Distingue`] : nom de la méthode appelée et
    /// textes reçus.
    type Journal = Arc<std::sync::Mutex<Vec<(String, Vec<String>)>>>;

    /// Fournisseur factice local qui distingue `embed_query` de `embed` (Scenario « la question
    /// est une requête », tâche 0.13.0) : chaque méthode enregistre son nom et les textes reçus
    /// sur un journal partagé, puis rend un vecteur valide de [`DISTINCT_DIMENSIONS`] composantes
    /// — `vec![0.25; …]` par `embed`, `vec![0.5; …]` par `embed_query`.
    struct Distingue {
        journal: Journal,
    }

    /// Nom du modèle et dimension du fournisseur factice [`Distingue`].
    const NOM_DISTINGUE: &str = "distingue";
    const DISTINCT_DIMENSIONS: usize = 4;

    impl Distingue {
        fn nouveau() -> (Self, Journal) {
            let journal = Arc::new(std::sync::Mutex::new(Vec::new()));
            (
                Self {
                    journal: Arc::clone(&journal),
                },
                journal,
            )
        }
    }

    #[async_trait]
    impl EmbeddingProvider for Distingue {
        fn model_id(&self) -> &str {
            NOM_DISTINGUE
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
                    vector: vec![0.25; DISTINCT_DIMENSIONS],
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
                    vector: vec![0.5; DISTINCT_DIMENSIONS],
                    truncated: false,
                })
                .collect())
        }
    }

    /// Scenario « la question est une requête » (tâche 0.13.0) : sur un fournisseur qui distingue
    /// `embed_query` de `embed`, une recherche lancée via `search_ids` vectorise la question par
    /// `embed_query` — jamais par `embed`. Sur `MockDatabase` : la voie vectorielle rend zéro
    /// ligne (requête sans résultat), puis le compte.
    #[tokio::test]
    async fn scenario_la_question_est_une_requete() {
        let cible = ResourceTarget::<notes::Entity>::new().expect("la cible de la ressource se construit");
        let valide = validate(SearchParams {
            query: "canard".to_string(),
            limit: None,
            max_distance: None,
        })
        .expect("des parametres valides");

        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![], vec![ligne_compte(0)]])
            .into_connection();
        let (fournisseur, journal) = Distingue::nouveau();
        let fournisseur = Arc::new(fournisseur);
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(fournisseur.clone())
            .expect("le fournisseur se monte");
        let rendu = search_ids::<notes::Entity, i32>(&service, &cible, Condition::all(), &valide)
            .await
            .expect("la voie vectorielle reussit, jamais une erreur");
        assert!(!rendu.degraded, "la voie vectorielle reussit, pas de repli");
        assert!(rendu.items.is_empty(), "la voie vectorielle ne rend aucune ligne");
        assert_eq!(
            rendu.not_up_to_date, 0,
            "le compte des lignes non a jour est rendu"
        );
        assert_eq!(
            journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            vec![("embed_query".to_owned(), vec!["canard".to_string()])],
            "la question est vectorisee par embed_query, jamais par embed"
        );
    }

    /// Tests exigeant PostgreSQL + pgvector : convention de `./test_support.sdd`, banc
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::SearchHit;
        use super::SearchParams;
        use super::adminres;
        use super::notes;
        use super::owned;
        use super::principal;
        use super::search;
        use super::search_ids;
        use super::validate;
        use super::vector_ids;
        use crate::embedding::config::EmbeddingLimits;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::error::EmbeddingError;
        use crate::embedding::error::EmbeddingFailure;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::migration::ensure_embedding_columns;
        use crate::embedding::provider::ProviderError;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::target::ResourceTarget;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use crate::users::sync_group_memberships;
        use sea_orm::Condition;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use sea_orm_migration::MigratorTrait;
        use std::sync::Arc;

        /// Schéma neuf : les tables de la crate (`Migrator::up` — comptes, groupes, groupe
        /// `admin` seedé), puis `search_notes` avec ses colonnes d'embedding.
        async fn base_recherche() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared("CREATE TABLE search_notes (id integer PRIMARY KEY, title text NOT NULL)")
                .await
                .expect("la table search_notes se pose");
            add_embedding_columns(&db, "search_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");
            db
        }

        /// Pose la ligne `(id, titre)` de `search_notes`.
        async fn inserer(db: &DatabaseConnection, cle: i32, titre: &str) {
            let titre_sql = titre.replace('\'', "''");
            db.execute_unprepared(&format!(
                "INSERT INTO search_notes (id, title) VALUES ({cle}, '{titre_sql}')"
            ))
            .await
            .expect("la ligne se pose");
        }

        /// Le service sur `db` avec le fournisseur `fournisseur` et `search_notes` enregistree.
        fn service_notes(db: &DatabaseConnection, fournisseur: Arc<ScriptedProvider>) -> EmbeddingService {
            EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre")
        }

        /// Les clés rendues, dans l'ordre.
        fn cles<T: Clone>(resultats: &[SearchHit<T>], cle: impl Fn(&T) -> i32) -> Vec<i32> {
            resultats.iter().map(|hit| cle(&hit.item)).collect()
        }

        /// Scenario « la voie vectorielle seule ne replie jamais », sous le banc : `vector_ids`
        /// rend `None` sans fournisseur et avec un fournisseur en panne, alors que `search_ids`
        /// sur la même entrée rend toujours le repli `degraded`, la ligne au mot trouvée.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_la_voie_vectorielle_seule_ne_replie_jamais_sous_le_banc() {
            let db = base_recherche().await;
            inserer(&db, 1, "canard sauvage").await;
            let cible =
                ResourceTarget::<notes::Entity>::new().expect("la cible de la ressource se construit");
            let valide = validate(SearchParams {
                query: "canard".to_string(),
                limit: None,
                max_distance: None,
            })
            .expect("des parametres valides");

            let sans_fournisseur = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre");
            let vectoriel = vector_ids::<i32>(&sans_fournisseur, &cible, Condition::all(), &valide)
                .await
                .expect("sans fournisseur, la voie rend None sans erreur");
            assert!(
                vectoriel.is_none(),
                "sans fournisseur, la voie vectorielle seule rend None"
            );
            let rendu =
                search_ids::<notes::Entity, i32>(&sans_fournisseur, &cible, Condition::all(), &valide)
                    .await
                    .expect("sans fournisseur, le repli est une recherche réussie");
            assert!(rendu.degraded, "sans fournisseur, search_ids replie");
            assert_eq!(
                cles(&rendu.items, |cle| *cle),
                vec![1],
                "le repli rend la ligne au mot"
            );

            let en_panne = Arc::new(ScriptedProvider::nouveau("m1", 4).en_panne(ProviderError::Unavailable));
            let panne = service_notes(&db, en_panne);
            let vectoriel = vector_ids::<i32>(&panne, &cible, Condition::all(), &valide)
                .await
                .expect("fournisseur en panne, la voie rend None sans erreur");
            assert!(
                vectoriel.is_none(),
                "fournisseur en panne, la voie vectorielle seule rend None"
            );
            let rendu = search_ids::<notes::Entity, i32>(&panne, &cible, Condition::all(), &valide)
                .await
                .expect("fournisseur en panne, le repli est une recherche réussie");
            assert!(rendu.degraded, "fournisseur en panne, search_ids replie");
            assert_eq!(
                cles(&rendu.items, |cle| *cle),
                vec![1],
                "le repli rend la ligne au mot"
            );
        }

        /// Scenario « les plus proches d'abord, bornés » : soixante lignes vectorisées sous
        /// `m1` (dimension 3), la plus proche la clé 1 ; une recherche sans limite rend 10
        /// résultats, puis `0` en rend 1, `3` en rend 3, `1000` en rend 50 — distances
        /// croissantes et `degraded` faux à chaque fois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_les_plus_proches_d_abord_bornes() {
            let db = base_recherche().await;
            let mut script =
                ScriptedProvider::nouveau("m1", 3).avec_vecteur("recherche", vec![1.0, 0.0, 0.0]);
            for numero in 1..=60_i32 {
                script = script.avec_vecteur(
                    &format!("note {numero}"),
                    vec![1.0, f64::from(numero) * 0.01, 0.0],
                );
            }
            let fournisseur = Arc::new(script);
            for numero in 1..=60_i32 {
                inserer(&db, numero, &format!("note {numero}")).await;
            }
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation des 60 lignes reussit");
            assert_eq!(rapport.embedded, 60, "les soixante lignes sont vectorisees");

            for (limite, attendu) in [(None, 10_usize), (Some(0), 1), (Some(3), 3), (Some(1000), 50)] {
                let rendu = search::<notes::Entity>(
                    &service,
                    &principal("alice"),
                    SearchParams {
                        query: "recherche".to_string(),
                        limit: limite,
                        max_distance: None,
                    },
                )
                .await
                .expect("la recherche reussit");
                assert_eq!(
                    rendu.items.len(),
                    attendu,
                    "limite {limite:?} : {attendu} résultats"
                );
                assert!(!rendu.degraded, "voie vectorielle : pas de repli");
                let distances: Vec<f64> = rendu
                    .items
                    .iter()
                    .map(|hit| hit.distance.expect("la voie vectorielle rend une distance"))
                    .collect();
                assert!(
                    distances.windows(2).all(|pair| pair[0] < pair[1]),
                    "les distances sont croissantes : {distances:?}"
                );
                let attendu_cles: Vec<i32> =
                    (1..=i32::try_from(attendu).expect("dans la plage i32")).collect();
                assert_eq!(
                    cles(&rendu.items, |modele| modele.id),
                    attendu_cles,
                    "les {attendu} plus proches, par clé croissante ici"
                );
            }
        }

        /// Scenario « l'accès borne la recherche » : deux comptes, la ligne d'autrui est la
        /// plus proche ; un non-admin ne voit que les siennes, l'`AdminOnly` rend `003` sans
        /// appel au fournisseur ; un admin (groupe `admin`) voit tout.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_l_acces_borne_la_recherche() {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared(
                "CREATE TABLE search_owned_notes (id integer PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table OwnerOnly se pose");
            add_embedding_columns(&db, "search_owned_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent");
            db.execute_unprepared(
                "CREATE TABLE search_admin_notes (id integer PRIMARY KEY, title text NOT NULL)",
            )
            .await
            .expect("la table AdminOnly se pose");
            add_embedding_columns(&db, "search_admin_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent");

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("a moi", vec![1.0, 0.5, 0.0])
                .avec_vecteur("a autrui", vec![1.0, 0.05, 0.0])
                .avec_vecteur("sous administration", vec![1.0, 0.2, 0.0]);
            let fournisseur = Arc::new(script);
            let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
            let bob = resolve_user(&db, "bob", None).await.expect("bob existe");
            db.execute_unprepared(&format!(
                "INSERT INTO search_owned_notes (id, title, owner_id) VALUES (1, 'a moi', {}), (2, 'a autrui', {})",
                alice.id, bob.id
            ))
            .await
            .expect("les lignes des deux comptes se posent");
            db.execute_unprepared(
                "INSERT INTO search_admin_notes (id, title) VALUES (1, 'sous administration')",
            )
            .await
            .expect("la ligne admin se pose");
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur.clone())
                .expect("le fournisseur se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre")
                .register::<adminres::Entity>()
                .expect("la table AdminOnly s'enregistre");
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois lignes sont vectorisees");
            let params = || SearchParams {
                query: "recherche".to_string(),
                limit: None,
                max_distance: None,
            };

            let rendu = search::<owned::Entity>(&service, &principal("alice"), params())
                .await
                .expect("la recherche OwnerOnly reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1],
                "seules les lignes de l'appelant, jamais la plus proche d'autrui"
            );
            assert!(!rendu.degraded, "voie vectorielle");

            let appels_avant = fournisseur.appels().len();
            let rendu = search::<adminres::Entity>(&service, &principal("alice"), params()).await;
            match rendu {
                Err(EmbeddingFailure::Invalid(EmbeddingError::Forbidden)) => {}
                other => panic!("un refus Forbidden était attendu, rendu : {other:?}"),
            }
            assert_eq!(
                fournisseur.appels().len(),
                appels_avant,
                "le refus precede tout appel au fournisseur"
            );

            sync_group_memberships(&db, alice.id, &["admin".to_string()])
                .await
                .expect("alice devient admin du groupe admin");
            let rendu = search::<owned::Entity>(&service, &principal("alice"), params())
                .await
                .expect("la recherche de l'admin reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![2, 1],
                "l'admin voit tout, la plus proche (celle d'autrui) d'abord"
            );
            let rendu = search::<adminres::Entity>(&service, &principal("alice"), params())
                .await
                .expect("l'admin accède à l'AdminOnly");
            assert_eq!(rendu.items.len(), 1, "la ligne admin est visible");
        }

        /// Scenario « le seuil écarte les lointains » : trois lignes aux distances 0, 0.3 et 1
        /// ; un seuil de 0.5 en rend deux, aucun seuil les rend toutes les trois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_le_seuil_ecarte_les_lointains() {
            let db = base_recherche().await;
            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("identique", vec![1.0, 0.0, 0.0])
                // `0.7² + 0.51 = 1` : vecteur unitaire à distance cosinus 0.3 de la requête.
                .avec_vecteur("medio", vec![0.7, (0.51_f64).sqrt(), 0.0])
                .avec_vecteur("lointain", vec![0.0, 1.0, 0.0]);
            let fournisseur = Arc::new(script);
            inserer(&db, 1, "identique").await;
            inserer(&db, 2, "medio").await;
            inserer(&db, 3, "lointain").await;
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois lignes sont vectorisees");

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(0.5),
                },
            )
            .await
            .expect("la recherche avec seuil reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2],
                "les deux lignes <= 0.5"
            );
            let distances: Vec<f64> = rendu
                .items
                .iter()
                .map(|hit| hit.distance.expect("une distance"))
                .collect();
            assert!(
                distances.first().is_some_and(|d| d.abs() < 1e-6),
                "la distance de la ligne identique vaut 0"
            );
            assert!(
                distances.get(1).is_some_and(|d| (d - 0.3).abs() < 1e-3),
                "la distance de la ligne medio vaut 0.3 : {distances:?}"
            );
            assert!(!rendu.degraded);

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: None,
                },
            )
            .await
            .expect("la recherche sans seuil reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2, 3],
                "sans seuil, les trois"
            );
        }

        /// Scenario « modèles et dimensions étrangers sont ignorés, une ligne périmée reste »
        /// : sous seuil, seules les lignes du modèle et de la dimension courants reviennent,
        /// la `stale` comprise, et aucune erreur de dimension ne fuite.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_modeles_et_dimensions_etrangers_sont_ignores_une_ligne_perimee_reste() {
            let db = base_recherche().await;
            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("courant", vec![1.0, 0.2, 0.0])
                .avec_vecteur("perimee", vec![1.0, 0.4, 0.0])
                .avec_vecteur("autre modele", vec![1.0, 0.01, 0.0])
                .avec_vecteur("autre dimension", vec![1.0, 0.01, 0.0]);
            let fournisseur = Arc::new(script);
            inserer(&db, 1, "courant").await;
            inserer(&db, 2, "perimee").await;
            inserer(&db, 3, "autre modele").await;
            inserer(&db, 4, "autre dimension").await;
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 4, "les quatre lignes sont vectorisees par m1");
            db.execute_unprepared("UPDATE search_notes SET embedding_stale = true WHERE id = 2")
                .await
                .expect("la ligne 2 est marquee perimee");
            db.execute_unprepared("UPDATE search_notes SET embedding_model = 'm2' WHERE id = 3")
                .await
                .expect("la ligne 3 passe sous un autre modele");
            db.execute_unprepared("UPDATE search_notes SET embedding = '[1,0]'::vector WHERE id = 4")
                .await
                .expect("la ligne 4 passe en dimension 2");

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(0.5),
                },
            )
            .await
            .expect("aucune erreur : le CASE garde la distance des dimensions étrangères");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2],
                "seules les lignes du modele et de la dimension courants, la perimee comprise"
            );
            assert!(!rendu.degraded, "voie vectorielle : pas de repli");
        }

        /// Schéma `OwnerOnly` neuf : les tables de la crate, puis `search_owned_notes` avec ses
        /// colonnes d'embedding.
        async fn base_propriete() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared(
                "CREATE TABLE search_owned_notes (id integer PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table OwnerOnly se pose");
            add_embedding_columns(&db, "search_owned_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");
            db
        }

        /// Scenario « sans fournisseur ou fournisseur en échec, le repli se dit » : la même
        /// recherche (avec un seuil, que le repli doit ignorer) sous un service sans
        /// fournisseur, un fournisseur en panne (`Unavailable`), un fournisseur hors délai
        /// (`query_timeout_secs` 1, porte jamais ouverte) et un fournisseur rendant un vecteur
        /// nul ; à chaque fois `degraded` vrai, les lignes dont le titre contient le mot —
        /// insensible à la casse — sans distance, par clé croissante quelle que soit l'ordre
        /// d'insertion.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_sans_fournisseur_ou_fournisseur_en_echec_le_repli_se_dit() {
            let db = base_recherche().await;
            // Pose désordonné : l'ordre rendu doit celui de la clé, pas celui de l'insertion.
            inserer(&db, 7, "CANARD en majuscules").await;
            inserer(&db, 3, "Un canard").await;
            inserer(&db, 1, "canard sauvage").await;
            inserer(&db, 5, "un poulet").await;

            let sans_fournisseur = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre");
            let en_panne = Arc::new(ScriptedProvider::nouveau("m1", 4).en_panne(ProviderError::Unavailable));
            let service_en_panne = service_notes(&db, Arc::clone(&en_panne));
            let (lent, porte) = ScriptedProvider::nouveau("m1", 4).avec_porte();
            let service_hors_delai = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(Arc::new(lent))
                .expect("le fournisseur se monte")
                .with_limits(EmbeddingLimits {
                    query_timeout_secs: 1,
                    ..EmbeddingLimits::default()
                })
                .expect("les bornes se posent")
                .register::<notes::Entity>()
                .expect("la table s'enregistre");
            let vecteur_nul =
                Arc::new(ScriptedProvider::nouveau("m1", 4).avec_vecteur("canard", vec![0.0, 0.0, 0.0, 0.0]));
            let service_vecteur_nul = service_notes(&db, Arc::clone(&vecteur_nul));

            let cas: [(&str, &EmbeddingService); 4] = [
                ("sans fournisseur", &sans_fournisseur),
                ("fournisseur en panne", &service_en_panne),
                ("fournisseur hors delai", &service_hors_delai),
                ("vecteur nul", &service_vecteur_nul),
            ];
            for (nom, service) in cas {
                let rendu = search::<notes::Entity>(
                    service,
                    &principal("alice"),
                    SearchParams {
                        query: "canard".to_string(),
                        limit: None,
                        // Seuil pose : le repli doit l'ignorer sans rien ecarter.
                        max_distance: Some(0.5),
                    },
                )
                .await
                .expect("le repli est une recherche reussie, jamais une erreur");
                assert!(rendu.degraded, "{nom} : le repli doit se dire");
                assert_eq!(
                    cles(&rendu.items, |modele| modele.id),
                    vec![1, 3, 7],
                    "{nom} : les lignes contenant le mot, sans distance, par clé croissante"
                );
                assert!(
                    rendu.items.iter().all(|hit| hit.distance.is_none()),
                    "{nom} : le repli rend sans distance"
                );
            }
            porte.ouvre();
        }

        /// Scenario « le repli ne traite pas les jokers et respecte l'accès » : un seul texte
        /// de l'appelante contient littéralement `50%_` ; la ligne d'autrui le contenant aussi
        /// reste invisible, et le leurre `note 5025` ne doit rien à `%` ou `_` compris comme
        /// jokers. La recherche de `50%_`, puis de `%`, rend deux fois la seule ligne 1.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_le_repli_ne_traite_pas_les_jokers_et_respecte_l_acces() {
            let db = base_propriete().await;
            let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
            let bob = resolve_user(&db, "bob", None).await.expect("bob existe");
            let (alice_id, bob_id) = (alice.id, bob.id);
            db.execute_unprepared(&format!(
                "INSERT INTO search_owned_notes (id, title, owner_id) VALUES \
                 (1, 'note 50%_', {alice_id}), (3, 'note 5025', {alice_id}), (4, 'pour cent', {alice_id}), \
                 (2, 'aussi 50%_', {bob_id})"
            ))
            .await
            .expect("les lignes se posent");
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre");
            for requete in ["50%_", "%"] {
                let rendu = search::<owned::Entity>(
                    &service,
                    &principal("alice"),
                    SearchParams {
                        query: requete.to_string(),
                        limit: None,
                        max_distance: None,
                    },
                )
                .await
                .expect("le repli est une recherche reussie");
                assert!(rendu.degraded, "sans fournisseur, le repli se dit");
                assert_eq!(
                    cles(&rendu.items, |modele| modele.id),
                    vec![1],
                    "« {requete} » : seule la ligne de l'appelante au texte litteral — \
                     jokers echappes, ligne d'autrui exclue"
                );
            }
        }

        /// Scenario « le compte des lignes non à jour est celui de l'appelant » : chez
        /// l'appelante une ligne à jour (vecteur du modèle courant, `stale` faux), une neuve
        /// (aucun vecteur, `stale` vrai par défaut), une périmée (`stale` vrai) ; chez autrui
        /// cinq neuves. Le compte vaut 2 avec fournisseur (prédicat « à traiter » sous la
        /// condition d'accès), 2 aussi sans fournisseur (les seules `stale`).
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_le_compte_des_lignes_non_a_jour_est_celui_de_l_appelant() {
            let db = base_propriete().await;
            let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
            let bob = resolve_user(&db, "bob", None).await.expect("bob existe");
            let (alice_id, bob_id) = (alice.id, bob.id);
            db.execute_unprepared(&format!(
                "INSERT INTO search_owned_notes (id, title, owner_id) VALUES \
                 (1, 'a jour', {alice_id}), (2, 'neuve', {alice_id}), (3, 'perimee', {alice_id}), \
                 (4, 'neuve de bob', {bob_id}), (5, 'neuve de bob', {bob_id}), (6, 'neuve de bob', {bob_id}), \
                 (7, 'neuve de bob', {bob_id}), (8, 'neuve de bob', {bob_id})"
            ))
            .await
            .expect("les huit lignes se posent");
            db.execute_unprepared(
                "UPDATE search_owned_notes SET embedding = '[1,0,0]'::vector, \
                 embedding_model = 'm1', embedding_stale = false WHERE id = 1",
            )
            .await
            .expect("la ligne 1 est a jour du modele m1");
            db.execute_unprepared(
                "UPDATE search_owned_notes SET embedding = '[0,1,0]'::vector, \
                 embedding_model = 'm1', embedding_stale = true WHERE id = 3",
            )
            .await
            .expect("la ligne 3 est perimee");
            let params = || SearchParams {
                query: "recherche".to_string(),
                limit: None,
                max_distance: None,
            };

            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 3));
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre");
            let rendu = search::<owned::Entity>(&service, &principal("alice"), params())
                .await
                .expect("la recherche avec fournisseur reussit");
            assert!(!rendu.degraded, "voie vectorielle");
            assert_eq!(
                rendu.not_up_to_date, 2,
                "la neuve et la perimee de l'appelante, jamais les cinq de bob"
            );

            let sans_fournisseur = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre");
            let rendu = search::<owned::Entity>(&sans_fournisseur, &principal("alice"), params())
                .await
                .expect("la recherche sans fournisseur rend le repli");
            assert!(rendu.degraded, "sans fournisseur, le repli se dit");
            assert_eq!(
                rendu.not_up_to_date, 2,
                "sans fournisseur, les deux lignes perimees de l'appelante"
            );
        }

        /// Connexion au banc SANS l'extension `vector` (`MIRYAD_TEST_PG_NOVECTOR_URL`), schéma
        /// jetable, `search_path` « &lt;schéma&gt;,public » (patron de `etape_sans_extension` de
        /// `./migration.rs` et de `base_sans_extension` de `../../feeds/vector_migration.rs`).
        /// Prémise vérifiée : l'extension `vector` n'y est pas installée. Aucun message d'échec
        /// ne contient d'URL (elles portent un mot de passe) : l'URL sans extension prolonge
        /// l'URL du banc (même hôte, `miryad_novector` contre `miryad`) — on remplace la plus
        /// longue d'abord, puis la plus courte, pour qu'aucun fragment de mot de passe ne
        /// survive.
        async fn base_sans_extension() -> DatabaseConnection {
            let novector_url = std::env::var("MIRYAD_TEST_PG_NOVECTOR_URL")
                .expect("MIRYAD_TEST_PG_NOVECTOR_URL posée pour ce test");
            let scrub = {
                let novector = novector_url.clone();
                let banc =
                    std::env::var("MIRYAD_TEST_PG_URL").expect("MIRYAD_TEST_PG_URL posée pour ce test");
                move |text: &str| {
                    text.replace(novector.as_str(), "<url>")
                        .replace(banc.as_str(), "<url>")
                }
            };
            let boot = Database::connect(novector_url.as_str())
                .await
                .unwrap_or_else(|err| {
                    panic!("connexion d'amorçage impossible : {}", scrub(&err.to_string()))
                });
            let schema = crate::test_pg::fresh_schema(&boot)
                .await
                .unwrap_or_else(|err| panic!("création du schéma impossible : {}", scrub(&err.to_string())));
            boot.close().await.unwrap_or_else(|err| {
                panic!("fermeture de l'amorçage impossible : {}", scrub(&err.to_string()))
            });
            let mut opts = ConnectOptions::new(novector_url);
            opts.set_schema_search_path(format!("{schema},public"));
            let db = Database::connect(opts).await.unwrap_or_else(|err| {
                panic!(
                    "pool sur la base sans extension impossible : {}",
                    scrub(&err.to_string())
                )
            });
            // Prémise du scénario : cette base ne porte pas l'extension `vector`.
            let extension = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT extname FROM pg_extension WHERE extname = 'vector'".to_owned(),
                ))
                .await
                .expect("la sonde pg_extension réussit");
            assert!(
                extension.is_none(),
                "la base MIRYAD_TEST_PG_NOVECTOR_URL ne doit pas porter l'extension vector"
            );
            db
        }

        /// Scenario « sans colonnes vectorielles la recherche replie » (Amendement 2026-12-26,
        /// `FR-10`, `AC-12`) : sur la base sans l'extension `vector`, dont le rattrapage a
        /// rendu `false`, deux lignes dont une contient le mot ; la recherche sans fournisseur,
        /// puis avec un fournisseur — à chaque fois `degraded` vrai, la ligne qui contient le
        /// mot sans distance, `not_up_to_date` = 2 (le nombre de lignes de la condition :
        /// aucune n'est vectorisée) et aucune erreur.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL et MIRYAD_TEST_PG_NOVECTOR_URL)"]
        async fn scenario_sans_colonnes_vectorielles_la_recherche_replie() {
            let db = base_sans_extension().await;
            db.execute_unprepared("CREATE TABLE search_notes (id integer PRIMARY KEY, title text NOT NULL)")
                .await
                .expect("la table search_notes se pose");
            assert!(
                !ensure_embedding_columns(&db, "search_notes", &["title"])
                    .await
                    .expect("le rattrapage réussit sans l'extension"),
                "le rattrapage rend false sans l'extension"
            );
            inserer(&db, 1, "canard sauvage").await;
            inserer(&db, 2, "un poulet").await;
            let cible =
                ResourceTarget::<notes::Entity>::new().expect("la cible de la ressource se construit");
            let valide = validate(SearchParams {
                query: "canard".to_string(),
                limit: None,
                max_distance: None,
            })
            .expect("des parametres valides");

            // Sans fournisseur : la voie vectorielle court-circuite sans requête, c'est le
            // compte du repli qui heurte les colonnes manquantes — la sonde rend absent, le
            // compte est celui des lignes de la condition.
            let sans_fournisseur = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre");
            let rendu =
                search_ids::<notes::Entity, i32>(&sans_fournisseur, &cible, Condition::all(), &valide)
                    .await
                    .expect("sans fournisseur, la recherche reussit en repli, jamais une erreur");
            assert!(rendu.degraded, "sans fournisseur : le repli se dit");
            assert_eq!(
                cles(&rendu.items, |cle| *cle),
                vec![1],
                "la ligne qui contient le mot, par clé croissante"
            );
            assert!(
                rendu.items.iter().all(|hit| hit.distance.is_none()),
                "le repli rend sans distance"
            );
            assert_eq!(
                rendu.not_up_to_date, 2,
                "toutes les lignes de la condition comptent : aucune n'est vectorisee"
            );

            // Avec fournisseur : c'est la requête de la voie vectorielle qui heurte les
            // colonnes manquantes — la sonde rend absent, le repli par mot-clé sert.
            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
            let avec_fournisseur = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre");
            let rendu =
                search_ids::<notes::Entity, i32>(&avec_fournisseur, &cible, Condition::all(), &valide)
                    .await
                    .expect("avec fournisseur, la recherche reussit en repli, jamais une erreur");
            assert!(rendu.degraded, "avec fournisseur : le repli se dit");
            assert_eq!(
                cles(&rendu.items, |cle| *cle),
                vec![1],
                "la ligne qui contient le mot, par clé croissante"
            );
            assert!(
                rendu.items.iter().all(|hit| hit.distance.is_none()),
                "le repli rend sans distance"
            );
            assert_eq!(
                rendu.not_up_to_date, 2,
                "toutes les lignes de la condition comptent : aucune n'est vectorisee"
            );
        }
    }
}
