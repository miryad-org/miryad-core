//! Corps idempotent de la réconciliation (`./reconcile.sdd`, DSD `miryad-core/embedding`,
//! `FR-4`, `FR-5`, `FR-9`, `DEC-7`).
//!
//! Pour chaque cible enregistrée, par table croissante et au plus `max_batches_per_run` lots :
//! une **seule instruction** réserve les lignes à traiter par un bail (`FOR UPDATE SKIP LOCKED`,
//! clé triée par essais puis clé), les textes sont lus hors verrou puis vectorisés **hors de
//! toute transaction** par un seul appel `embed_checked` par lot, et chaque écriture est
//! conditionnée à la clé et à la révision réservées — une ligne modifiée pendant l'appel est
//! comptée `superseded`, jamais écrasée. Un texte vide ou blanc est soldé `NULL` sans fournisseur.
//! `./step.sdd` en fait un step. Cases E9 et E10 : réservation, succès, texte vide, révision et
//! concurrence, puis l'espacement après échec, le repli unitaire sur `Rejected` et l'arrêt du run
//! sur `Unavailable` (`Tasks` de `./reconcile.sdd`).

use std::collections::HashMap;

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::Statement;
use sea_orm::Value;
use sea_orm::entity::prelude::DateTimeUtc;

use crate::embedding::config::EmbeddingLimits;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::error::EmbeddingFailure;
use crate::embedding::migration::colonnes_crate_posees;
use crate::embedding::provider::Embedding;
use crate::embedding::provider::EmbeddingProvider;
use crate::embedding::provider::ProviderError;
use crate::embedding::provider::embed_checked;
use crate::embedding::provider::vector_literal;
use crate::embedding::target::Target;

/// Identifiant cité entre guillemets doubles : `table` et colonne de clé viennent de la
/// `declaration` validée au montage (`./source.sdd`, `./target.sdd`), donc interpolables.
fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

/// Le prédicat SQL « à traiter » d'une ligne (`./reconcile.sdd`, `Must`) — **écriture unique**,
/// repris par `./search.sdd` pour son compte : `embedding_stale` OU le modèle enregistré diffère
/// de `modele` OU un vecteur présent n'est pas de `dimensions`.
///
/// Le modèle porte le numéro de paramètre `premier_param`, la dimension `premier_param + 1` ;
/// les valeurs rendues se lient dans cet ordre aux emplacements produits.
pub(crate) fn needs_work_sql(modele: &str, dimensions: i32, premier_param: usize) -> (String, Vec<Value>) {
    let param_dimensions = premier_param.saturating_add(1);
    (
        format!(
            "(\"embedding_stale\" OR \"embedding_model\" IS DISTINCT FROM ${premier_param} \
             OR (\"embedding\" IS NOT NULL AND vector_dims(\"embedding\") <> ${param_dimensions}))"
        ),
        vec![Value::from(modele.to_owned()), Value::Int(Some(dimensions))],
    )
}

/// Le recul avant la prochaine tentative d'une ligne (`./reconcile.sdd`, `Must`) :
/// `retry_base_secs × 2^min(max(attempts, 1) − 1, 16)`, saturé, plafonné à `retry_max_secs`.
pub(crate) fn backoff_secs(limits: &EmbeddingLimits, attempts: i32) -> u64 {
    let exposure = u32::try_from(attempts.max(1).saturating_sub(1))
        .unwrap_or(16)
        .min(16);
    let facteur = 2u64.checked_pow(exposure).unwrap_or(u64::MAX);
    limits
        .retry_base_secs
        .saturating_mul(facteur)
        .min(limits.retry_max_secs)
}

/// Une ligne réservée : la clé rendue par la réservation, la révision que doit porter l'écriture,
/// et les essais vus à la réservation.
#[derive(Clone, Copy)]
struct Reservation {
    cle: i64,
    revision: i64,
    /// Essais vus à la réservation ; l'espacement pose `tentatives + 1` et le recul correspondant.
    tentatives: i32,
}

/// La réservation d'un lot (`./reconcile.sdd`, `Must`) : **une seule instruction** qui pose le
/// bail sur les lignes à traiter dont le bail courant est absent ou échu, dans la conjonction des
/// égalités `portee` (vide pour le run global), au plus `limite`, `FOR UPDATE SKIP LOCKED`, par
/// essais croissants puis clé croissante, et rend clé, révision et essais. Les valeurs de la
/// portée sont liées ; les noms de colonnes sont statiques (fixés par le code appelant).
/// `maintenant` et l'échéance du bail viennent de l'horloge, relus à chaque lot.
///
/// Amendement 2026-12-26 (`FR-10`) : si la réservation échoue, la sonde
/// [`colonnes_crate_posees`] (`./migration.sdd`) a lieu **après** l'échec — une cible dont la
/// table n'a pas les colonnes vectorielles (base sans `vector`) est sautée sans erreur
/// (réservation vide, tracée en `tracing::debug!`) ; colonnes posées, l'erreur d'origine remonte.
async fn reserver(
    decor: &Decor<'_>,
    cible: &dyn Target,
    limite: i64,
    portee: &[(&'static str, String)],
    maintenant: DateTimeUtc,
) -> Result<Vec<Reservation>, DbErr> {
    let table = quote(cible.table());
    let cle = quote(cible.id_column());
    // La dimension est validée à 1..=16_000 par ./config.sdd : la conversion est sans échec
    // atteignable ; hors plage, un modèle impossible ne réserverait rien d'erroné.
    let dimensions = i32::try_from(decor.dimensions).unwrap_or(i32::MAX);
    let (a_traiter, mut valeurs) = needs_work_sql(decor.modele, dimensions, 1);
    // Paramètres : 1 modèle et 2 dimension (prédicat) ; 3 et suivants, une valeur par égalité de
    // la portée ; puis la borne inférieure du bail, la taille du lot et l'échéance du bail posé.
    let mut egalites: Vec<String> = Vec::with_capacity(portee.len());
    for (index, (colonne, valeur)) in portee.iter().enumerate() {
        let parametre = 3usize.saturating_add(index);
        egalites.push(format!(" AND {} = ${parametre}", quote(colonne)));
        valeurs.push(Value::from(valeur.clone()));
    }
    let clause_portee = egalites.concat();
    let p_bail = 3usize.saturating_add(portee.len());
    let p_limite = p_bail.saturating_add(1);
    let p_echeance = p_bail.saturating_add(2);
    let secondes = i64::try_from(decor.limites.lease_secs).unwrap_or(i64::MAX); // borne 60..=86_400
    let duree = chrono::TimeDelta::try_seconds(secondes).unwrap_or_default();
    let echeance = maintenant.checked_add_signed(duree).unwrap_or(maintenant);
    valeurs.push(Value::from(maintenant));
    valeurs.push(Value::BigInt(Some(limite)));
    valeurs.push(Value::from(echeance));
    let sql = format!(
        "UPDATE {table} SET \"embedding_claimed_until\" = ${p_echeance} \
         WHERE {cle} IN (SELECT {cle} FROM {table} \
         WHERE {a_traiter}{clause_portee} \
         AND (\"embedding_claimed_until\" IS NULL OR \"embedding_claimed_until\" <= ${p_bail}) \
         ORDER BY \"embedding_attempts\", {cle} LIMIT ${p_limite} \
         FOR UPDATE SKIP LOCKED) \
         RETURNING {cle}::bigint AS cle, \"embedding_revision\" AS revision, \
         \"embedding_attempts\" AS tentatives"
    );
    let lignes = match decor
        .db
        .query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres, sql, valeurs))
        .await
    {
        Ok(lignes) => lignes,
        // Amendement 2026-12-26 (`FR-10`) : la sonde des colonnes de la crate n'a lieu
        // qu'APRÈS l'échec de la réservation. Colonnes absentes (base sans `vector`) : la
        // cible est sautée sans erreur — réservation vide, tracée en `tracing::debug!` ;
        // un échec de la sonde elle-même remonte. Colonnes posées : l'erreur d'origine remonte.
        Err(erreur) => {
            if !colonnes_crate_posees(decor.db, cible.table()).await? {
                tracing::debug!(
                    table = cible.table(),
                    "embedding cible sautee : colonnes vectorielles absentes"
                );
                return Ok(Vec::new());
            }
            return Err(erreur);
        }
    };
    let mut reservations = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        reservations.push(Reservation {
            cle: ligne.try_get::<i64>("", "cle")?,
            revision: ligne.try_get::<i64>("", "revision")?,
            tentatives: ligne.try_get::<i32>("", "tentatives")?,
        });
    }
    Ok(reservations)
}

/// L'écriture conditionnée d'une ligne (`./reconcile.sdd`, `Must`) : vecteur (ou `NULL` pour un
/// texte vide), modèle, horodatage, péremption et essais soldés, bail libéré — seulement si la
/// ligne porte encore la révision réservée. Rend le nombre de lignes touchées : zéro est un
/// `superseded`, pas une erreur.
async fn ecrire_ligne(
    db: &DatabaseConnection,
    cible: &dyn Target,
    reservation: Reservation,
    vecteur: Option<&str>,
    modele: &str,
    maintenant: DateTimeUtc,
) -> Result<u64, DbErr> {
    let table = quote(cible.table());
    let cle = quote(cible.id_column());
    let solde = "\"embedding_stale\" = false, \"embedding_attempts\" = 0, \
                 \"embedding_claimed_until\" = NULL";
    let (sql, valeurs) = match vecteur {
        Some(litteral) => (
            format!(
                "UPDATE {table} SET \"embedding\" = $1::vector, \"embedding_model\" = $2, \
                 \"embedded_at\" = $3, {solde} \
                 WHERE {cle} = $4::bigint AND \"embedding_revision\" = $5"
            ),
            vec![
                Value::from(litteral.to_owned()),
                Value::from(modele.to_owned()),
                Value::from(maintenant),
                Value::BigInt(Some(reservation.cle)),
                Value::BigInt(Some(reservation.revision)),
            ],
        ),
        None => (
            format!(
                "UPDATE {table} SET \"embedding\" = NULL, \"embedding_model\" = $1, \
                 \"embedded_at\" = $2, {solde} \
                 WHERE {cle} = $3::bigint AND \"embedding_revision\" = $4"
            ),
            vec![
                Value::from(modele.to_owned()),
                Value::from(maintenant),
                Value::BigInt(Some(reservation.cle)),
                Value::BigInt(Some(reservation.revision)),
            ],
        ),
    };
    let execute = db
        .execute_raw(Statement::from_sql_and_values(DbBackend::Postgres, sql, valeurs))
        .await?;
    Ok(execute.rows_affected())
}

/// Espacer une ligne (`./reconcile.sdd`, `Must`) : un essai de plus à la réservation, bail posé
/// pour le recul `backoff_secs(tentatives + 1)` — sous la même condition de révision. `stale` et
/// le vecteur restent : un échec n'efface rien. Les lignes dont la révision a changé ne sont pas
/// touchées par l'`UPDATE` ; le compteur `failed` suit l'échec du fournisseur, pas l'écriture.
async fn espacer(
    db: &DatabaseConnection,
    cible: &dyn Target,
    reservation: Reservation,
    limites: &EmbeddingLimits,
    maintenant: DateTimeUtc,
) -> Result<(), DbErr> {
    let table = quote(cible.table());
    let cle = quote(cible.id_column());
    let suivantes = reservation.tentatives.saturating_add(1);
    let recul = backoff_secs(limites, suivantes);
    let secondes = i64::try_from(recul).unwrap_or(i64::MAX); // borne <= u64 (./config.sdd)
    let duree = chrono::TimeDelta::try_seconds(secondes).unwrap_or_default();
    let echeance = maintenant.checked_add_signed(duree).unwrap_or(maintenant);
    let sql = format!(
        "UPDATE {table} SET \"embedding_attempts\" = $1, \"embedding_claimed_until\" = $2 \
         WHERE {cle} = $3::bigint AND \"embedding_revision\" = $4"
    );
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        vec![
            Value::Int(Some(suivantes)),
            Value::from(echeance),
            Value::BigInt(Some(reservation.cle)),
            Value::BigInt(Some(reservation.revision)),
        ],
    ))
    .await?;
    Ok(())
}

/// Tracer un espacement (`./reconcile.sdd`, `Must`) : table, identifiant et catégorie fixe
/// seulement — jamais un texte ni un vecteur.
fn tracer_espacement(table: &str, cle: i64, categorie: &str) {
    tracing::warn!(table, cle, categorie, "embedding ligne espacee");
}

/// Le décor d'un run, fixe entre la réservation et l'écriture : base, modèle annoncé par le
/// fournisseur et bornes (`./reconcile.sdd`).
struct Decor<'a> {
    db: &'a DatabaseConnection,
    modele: &'a str,
    dimensions: usize,
    limites: &'a EmbeddingLimits,
    provider: &'a dyn EmbeddingProvider,
}

/// Écrire le rendu d'un texte sur sa ligne (`./reconcile.sdd`, `Must`) : vecteur conditionné à la
/// révision, compteurs `embedded` / `superseded` / `truncated`. Un `DbErr` à l'écriture tente
/// d'espacer la ligne (échec de cette tentative tracé et ignoré) puis remonte nu.
async fn ecrire_rendu(
    decor: &Decor<'_>,
    cible: &dyn Target,
    reservation: Reservation,
    rendu: Embedding,
    maintenant: DateTimeUtc,
    rapport: &mut ReconcileReport,
) -> Result<(), EmbeddingFailure> {
    let litteral = vector_literal(&rendu.vector);
    let touche = match ecrire_ligne(
        decor.db,
        cible,
        reservation,
        Some(&litteral),
        decor.modele,
        maintenant,
    )
    .await
    {
        Ok(touche) => touche,
        Err(erreur) => {
            // Un DbErr à l'écriture : tenter d'espacer la ligne, échec tracé et ignoré, puis
            // rendre l'erreur d'origine (`./reconcile.sdd`, `Must`).
            if espacer(decor.db, cible, reservation, decor.limites, maintenant)
                .await
                .is_err()
            {
                tracing::warn!(
                    table = cible.table(),
                    cle = reservation.cle,
                    categorie = "erreur de base",
                    "embedding espacement apres erreur de base"
                );
            }
            return Err(EmbeddingFailure::Db(erreur));
        }
    };
    if touche == 0 {
        rapport.superseded = rapport.superseded.saturating_add(1);
        return Ok(());
    }
    rapport.embedded = rapport.embedded.saturating_add(1);
    if rendu.truncated {
        rapport.truncated = rapport.truncated.saturating_add(1);
        // La troncature se signale sans le texte (`./reconcile.sdd`, `Must`, FR-9).
        tracing::warn!(
            table = cible.table(),
            cle = reservation.cle,
            "embedding texte tronque"
        );
    }
    Ok(())
}

/// Ce que le sort d'un lot impose au run (`./reconcile.sdd`, `Must`) : poursuivre le tour des
/// lots, ou s'arrêter (Unavailable), le rapport partant en `Ok`.
enum Suite {
    Poursuite,
    ArretDuRun,
}

/// Le sort d'un lot réservé face au fournisseur (`./reconcile.sdd`, `Must`) : un seul appel
/// `embed_checked` pour tous les textes, hors de toute transaction. Succès : chaque rendu s'écrit.
/// `Rejected` sur un lot de plus d'une ligne : renvoi des textes un par un — chaque succès
/// s'écrit, chaque `Rejected` s'espace, le run continue ; sur un lot d'une ligne : espacement, le
/// run continue. `Unavailable` : espacement de toutes les lignes réservées non encore écrites,
/// arrêt du run.
async fn vectoriser_lot(
    decor: &Decor<'_>,
    provider: &dyn EmbeddingProvider,
    cible: &dyn Target,
    maintenant: DateTimeUtc,
    lignes: &[(Reservation, String)],
    rapport: &mut ReconcileReport,
) -> Result<Suite, EmbeddingFailure> {
    let textes: Vec<String> = lignes.iter().map(|(_, texte)| texte.clone()).collect();
    match embed_checked(provider, &textes).await {
        Ok(rendus) => {
            for ((reservation, _), rendu) in lignes.iter().zip(rendus) {
                ecrire_rendu(decor, cible, *reservation, rendu, maintenant, rapport).await?;
            }
            Ok(Suite::Poursuite)
        }
        Err(ProviderError::Unavailable) => {
            // Panne : espacer toutes les lignes réservées non encore écrites, arrêter le run,
            // rendre le rapport en `Ok` (`./reconcile.sdd`, `Must`).
            for (reservation, _) in lignes {
                espacer(decor.db, cible, *reservation, decor.limites, maintenant).await?;
                tracer_espacement(cible.table(), reservation.cle, "indisponible");
                rapport.failed = rapport.failed.saturating_add(1);
            }
            Ok(Suite::ArretDuRun)
        }
        Err(ProviderError::Rejected) => {
            if lignes.len() == 1 {
                // Un `Rejected` sur un lot d'une ligne l'espace ; le run continue.
                if let Some((reservation, _)) = lignes.first() {
                    espacer(decor.db, cible, *reservation, decor.limites, maintenant).await?;
                    tracer_espacement(cible.table(), reservation.cle, "refuse");
                    rapport.failed = rapport.failed.saturating_add(1);
                }
                return Ok(Suite::Poursuite);
            }
            // Rejected sur un lot de plus d'une ligne : renvoyer les textes un par un.
            let mut position: usize = 0;
            while let Some((reservation, texte)) = lignes.get(position) {
                let reservation = *reservation;
                let texte = texte.clone();
                position = position.saturating_add(1);
                match embed_checked(provider, &[texte]).await {
                    Ok(rendus) => {
                        // embed_checked garantit un rendu par texte : le repli d'un texte porte
                        // exactement un rendu ; un lot vide n'arrive pas ici.
                        if let Some(rendu) = rendus.into_iter().next() {
                            ecrire_rendu(decor, cible, reservation, rendu, maintenant, rapport).await?;
                        }
                    }
                    Err(ProviderError::Rejected) => {
                        espacer(decor.db, cible, reservation, decor.limites, maintenant).await?;
                        tracer_espacement(cible.table(), reservation.cle, "refuse");
                        rapport.failed = rapport.failed.saturating_add(1);
                    }
                    Err(ProviderError::Unavailable) => {
                        // La ligne en cours et celles non encore retentées n'ont rien écrit :
                        // toutes sont espacées, le run s'arrête.
                        espacer(decor.db, cible, reservation, decor.limites, maintenant).await?;
                        tracer_espacement(cible.table(), reservation.cle, "indisponible");
                        rapport.failed = rapport.failed.saturating_add(1);
                        for (restante, _) in lignes.get(position..).unwrap_or(&[]) {
                            espacer(decor.db, cible, *restante, decor.limites, maintenant).await?;
                            tracer_espacement(cible.table(), restante.cle, "indisponible");
                            rapport.failed = rapport.failed.saturating_add(1);
                        }
                        return Ok(Suite::ArretDuRun);
                    }
                }
            }
            Ok(Suite::Poursuite)
        }
    }
}

/// Le résultat d'un run de réconciliation (`./reconcile.sdd`, `Exposes`) : compteurs par issue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ReconcileReport {
    /// Lignes réservées par une réservation.
    pub claimed: u64,
    /// Lignes dont le vecteur a été écrit.
    pub embedded: u64,
    /// Lignes au texte vide ou blanc, écrites sans fournisseur.
    pub empty: u64,
    /// Lignes espacées après échec.
    pub failed: u64,
    /// Lignes dont la révision avait changé depuis la réservation, non écrites.
    pub superseded: u64,
    /// Lignes dont le texte a été tronqué par le fournisseur.
    pub truncated: u64,
}

/// Un run de réconciliation à l'horloge système (`./reconcile.sdd`, `Exposes`).
///
/// # Errors
///
/// [`EmbeddingFailure::Db`] pour tout `DbErr` nu levé par la base.
pub async fn reconcile(service: &EmbeddingService) -> Result<ReconcileReport, EmbeddingFailure> {
    reconcile_with(service, &chrono::Utc::now).await
}

/// Le traitement d'un lot réservé (`./reconcile.sdd`, `Must`) : textes lus par la cible, identifiant
/// disparu ignoré, texte vide soldé sans fournisseur, les autres vectorisés par un seul appel.
/// Rend la suite du run imposée par le sort du lot.
async fn traiter_reservations(
    decor: &Decor<'_>,
    cible: &dyn Target,
    maintenant: DateTimeUtc,
    reservees: Vec<Reservation>,
    rapport: &mut ReconcileReport,
) -> Result<Suite, EmbeddingFailure> {
    let db = decor.db;
    let cles: Vec<i64> = reservees.iter().map(|reservation| reservation.cle).collect();
    let par_cle: HashMap<i64, String> = cible.texts(db, &cles).await?.into_iter().collect();
    let mut a_vectoriser: Vec<(Reservation, String)> = Vec::new();
    for reservation in reservees {
        match par_cle.get(&reservation.cle) {
            // Un identifiant disparu est ignoré (`./reconcile.sdd`, `Must`).
            None => {}
            Some(texte) if texte.trim().is_empty() => {
                let ecriture = ecrire_ligne(db, cible, reservation, None, decor.modele, maintenant).await;
                match ecriture {
                    Ok(touche) => {
                        if touche == 0 {
                            rapport.superseded = rapport.superseded.saturating_add(1);
                        } else {
                            rapport.empty = rapport.empty.saturating_add(1);
                        }
                    }
                    // Un `DbErr` à l'écriture : espacer la ligne (échec tracé et ignoré), puis
                    // rendre l'erreur d'origine (`./reconcile.sdd`, `Must`).
                    Err(erreur) => {
                        if espacer(db, cible, reservation, decor.limites, maintenant)
                            .await
                            .is_err()
                        {
                            tracing::warn!(
                                table = cible.table(),
                                cle = reservation.cle,
                                categorie = "erreur de base",
                                "embedding espacement apres erreur de base"
                            );
                        }
                        return Err(EmbeddingFailure::Db(erreur));
                    }
                }
            }
            Some(texte) => a_vectoriser.push((reservation, texte.clone())),
        }
    }
    if a_vectoriser.is_empty() {
        return Ok(Suite::Poursuite);
    }
    // Les textes du lot partent en un seul appel, hors de toute transaction.
    vectoriser_lot(decor, decor.provider, cible, maintenant, &a_vectoriser, rapport).await
}

/// Le corps du run avec une horloge injectée (`./reconcile.sdd`, `Exposes`) : `maintenant` est
/// relu à l'horloge **à chaque lot**, le bail court depuis la réservation et non depuis le début
/// du run. Aucune transaction n'est ouverte pendant un appel au fournisseur.
///
/// # Errors
///
/// [`EmbeddingFailure::Db`] pour tout `DbErr` nu levé par la base — y compris une erreur de base
/// survenue à l'écriture d'une ligne, après une tentative d'espacement de cette ligne. Un échec du
/// fournisseur ne remonte jamais : `Rejected` s'espace (avec repli unitaire sur un lot de plus
/// d'une ligne), `Unavailable` espace les lignes réservées non écrites puis arrête le run, le
/// rapport partant en `Ok` (`./reconcile.sdd`, `Must`).
pub(crate) async fn reconcile_with(
    service: &EmbeddingService,
    clock: &(dyn Fn() -> DateTimeUtc + Send + Sync),
) -> Result<ReconcileReport, EmbeddingFailure> {
    let Some(provider) = service.provider() else {
        // Sans fournisseur : rapport nul, aucune requête (`./reconcile.sdd`, `Must`).
        return Ok(ReconcileReport::default());
    };
    let modele = provider.model_id().to_owned();
    let limites = service.limits();
    let decor = Decor {
        db: service.db(),
        modele: &modele,
        dimensions: provider.dimensions(),
        limites: &limites,
        provider: &*provider,
    };
    let limite = i64::try_from(limites.batch_size).unwrap_or(0); // borne 1..=1_000 (./config.sdd)
    let mut rapport = ReconcileReport::default();
    // Un `Unavailable` espace puis arrête tout le run (`./reconcile.sdd`, `Must`) : plus de
    // réservation, plus de table, le rapport part en `Ok`.
    let mut arret_du_run = false;
    for cible in service.targets() {
        if arret_du_run {
            break;
        }
        for _ in 0..limites.max_batches_per_run {
            let maintenant = clock();
            let reservees = reserver(&decor, cible, limite, &[], maintenant).await?;
            if reservees.is_empty() {
                break; // réservation vide : passer à la table suivante
            }
            rapport.claimed = rapport
                .claimed
                .saturating_add(u64::try_from(reservees.len()).unwrap_or(u64::MAX));
            if let Suite::ArretDuRun =
                traiter_reservations(&decor, cible, maintenant, reservees, &mut rapport).await?
            {
                arret_du_run = true;
                break;
            }
        }
    }
    tracing::debug!(
        claimed = rapport.claimed,
        embedded = rapport.embedded,
        empty = rapport.empty,
        failed = rapport.failed,
        superseded = rapport.superseded,
        truncated = rapport.truncated,
        "embedding reconcile run"
    );
    Ok(rapport)
}

/// La réconciliation d'une portée (`./reconcile.sdd`, `Must`, DEC-14) : le corps de `reconcile`
/// sur la seule cible `table`, la réservation restreinte à la conjonction des égalités `scope` et
/// à au plus `max_rows` lignes, en **un** lot. Sans fournisseur : rapport nul, aucune requête.
/// Cible non enregistrée : `InvalidDeclaration("not_registered")`.
///
/// # Errors
///
/// [`EmbeddingFailure::Db`] pour tout `DbErr` nu levé par la base ;
/// [`EmbeddingFailure::Invalid`] nommant `not_registered` si la table n'est pas enregistrée.
#[cfg_attr(not(feature = "lymaille"), allow(dead_code))] // ../lymaille/semantic.sdd, S4 : consommé par `MemoryIndex` sous `lymaille` seulement ; sans `lymaille`, aucun consommateur.
pub(crate) async fn reconcile_scope(
    service: &EmbeddingService,
    table: &str,
    scope: &[(&'static str, String)],
    max_rows: u64,
) -> Result<ReconcileReport, EmbeddingFailure> {
    let Some(provider) = service.provider() else {
        // Sans fournisseur : rapport nul, aucune requête (`./reconcile.sdd`, `Must`).
        return Ok(ReconcileReport::default());
    };
    let Some(cible) = service.target(table) else {
        return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
            "not_registered",
        )));
    };
    let modele = provider.model_id().to_owned();
    let limites = service.limits();
    let decor = Decor {
        db: service.db(),
        modele: &modele,
        dimensions: provider.dimensions(),
        limites: &limites,
        provider: &*provider,
    };
    let maintenant = chrono::Utc::now();
    let limite = i64::try_from(max_rows).unwrap_or(i64::MAX);
    let reservees = reserver(&decor, cible, limite, scope, maintenant).await?;
    let mut rapport = ReconcileReport::default();
    if reservees.is_empty() {
        return Ok(rapport);
    }
    rapport.claimed = u64::try_from(reservees.len()).unwrap_or(u64::MAX);
    traiter_reservations(&decor, cible, maintenant, reservees, &mut rapport).await?;
    Ok(rapport)
}

#[cfg(test)]
mod tests {
    use super::ReconcileReport;
    use super::reconcile;
    use super::reconcile_scope;
    use super::reconcile_with;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::error::EmbeddingFailure;
    use crate::embedding::test_support::ScriptedProvider;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use std::sync::Arc;

    /// Scenario « sans fournisseur rien n'est fait » : un service sans fournisseur sur un
    /// `MockDatabase` sans attente rend un rapport nul et **aucune requête** n'atteint la base
    /// (journal vide).
    #[tokio::test]
    async fn scenario_sans_fournisseur_rien_n_est_fait() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte");
        let rapport = reconcile(&service)
            .await
            .expect("sans fournisseur le rapport est nul");
        assert_eq!(rapport, ReconcileReport::default(), "rapport nul");
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
    }

    /// Scenario « la réconciliation d'une portée sans fournisseur ne fait rien » : rapport nul,
    /// aucune requête n'atteint la base (journal vide).
    #[tokio::test]
    async fn scenario_portee_sans_fournisseur_rien_n_est_fait() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte");
        let rapport = reconcile_scope(&service, "reconcile_notes", &[], 2)
            .await
            .expect("sans fournisseur la portee rend un rapport nul");
        assert_eq!(rapport, ReconcileReport::default(), "rapport nul");
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
    }

    /// Scenario « une portée sur une cible non enregistrée est refusée » : avec fournisseur, la
    /// table absente de `EmbeddingService` rend `InvalidDeclaration("not_registered")` avant
    /// toute requête.
    #[tokio::test]
    async fn scenario_portee_cible_non_enregistree_refusee() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(Arc::new(ScriptedProvider::nouveau("m1", 4)))
            .expect("le fournisseur se monte");
        let erreur = reconcile_scope(&service, "absente", &[], 2)
            .await
            .expect_err("une table non enregistree est refusee");
        assert!(
            matches!(
                erreur,
                EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration("not_registered"))
            ),
            "la regle nommee est not_registered : {erreur:?}"
        );
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
    }

    /// Scenario « le recul croît et plafonne » : sur les bornes par défaut, `backoff_secs` reçoit
    /// 1, 2, 3 puis `i32::MAX` et rend 60, 120, 240, 3 600 — la formule est mordue ligne à ligne.
    #[test]
    fn scenario_le_recul_croit_et_plafonne() {
        use super::backoff_secs;
        use crate::embedding::config::EmbeddingLimits;
        let limites = EmbeddingLimits::default();
        assert_eq!(backoff_secs(&limites, 1), 60, "base a la premiere tentative");
        assert_eq!(backoff_secs(&limites, 2), 120, "doublement a la seconde");
        assert_eq!(backoff_secs(&limites, 3), 240, "doublement a la troisieme");
        assert_eq!(
            backoff_secs(&limites, i32::MAX),
            3_600,
            "l'exposant borne et le plafond arrestent la croissance"
        );
    }

    /// Tests exigeant PostgreSQL : convention de `./test_support.sdd`, chaque test son propre
    /// schéma (`pg_db`), filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::ReconcileReport;
        use super::reconcile;
        use super::reconcile_scope;
        use super::reconcile_with;
        use crate::embedding::config::EmbeddingLimits;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::provider::ProviderError;
        use crate::embedding::test_support::Comportement;
        use crate::embedding::test_support::ScriptedProvider;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::timeout;

        /// Entité de test : table `reconcile_notes(id, title)`, une colonne source `title`.
        mod notes {
            use crate::embedding::source::EmbeddableResource;
            use crate::resource::{AccessPolicy, MiryadResource};
            use sea_orm::entity::prelude::*;
            use serde::{Deserialize, Serialize};

            #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
            #[sea_orm(table_name = "reconcile_notes")]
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
                    "reconcile_notes"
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

        /// Schéma neuf, table posée par SQL direct, colonnes de la crate posées par le helper de
        /// `./migration.rs`, une ligne par titre dans l'ordre (`id` de 1 à `n`).
        async fn table_posee(titres: &[&str]) -> DatabaseConnection {
            let db = crate::embedding::test_support::pg_db().await;
            db.execute_unprepared(
                "CREATE TABLE reconcile_notes (id integer PRIMARY KEY, title text NOT NULL, owner text NOT NULL DEFAULT 'a')",
            )
            .await
            .expect("la table reconcile_notes se pose");
            add_embedding_columns(&db, "reconcile_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");
            for (index, titre) in titres.iter().enumerate() {
                let cle = i32::try_from(index + 1).expect("identifiant dans la plage i32");
                let titre_sql = titre.replace('\'', "''");
                db.execute_unprepared(&format!(
                    "INSERT INTO reconcile_notes (id, title) VALUES ({cle}, '{titre_sql}')"
                ))
                .await
                .expect("la ligne se pose");
            }
            db
        }

        /// Le service sur `db`, le fournisseur `fournisseur`, les bornes `limites`, la table
        /// `reconcile_notes` enregistree.
        fn service_sur(
            db: &DatabaseConnection,
            fournisseur: Arc<ScriptedProvider>,
            limites: EmbeddingLimits,
        ) -> EmbeddingService {
            EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .with_limits(limites)
                .expect("les bornes se posent")
                .register::<notes::Entity>()
                .expect("la table s'enregistre")
        }

        /// État de suivi de la ligne `id` : `(vecteur_nul, dimensions_ou_nul, modele,
        /// embedded_at_pose, stale, attempts, bail_non_nul)`.
        async fn etat_crate(
            db: &DatabaseConnection,
            id: i32,
        ) -> (bool, Option<i32>, Option<String>, bool, bool, i32, bool) {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT embedding IS NULL AS vecteur_nul, \
                         CASE WHEN embedding IS NULL THEN NULL ELSE vector_dims(embedding) END AS dims, \
                         embedding_model AS modele, \
                         embedded_at IS NOT NULL AS embedded, \
                         embedding_stale AS stale, embedding_attempts AS attempts, \
                         embedding_claimed_until IS NOT NULL AS bail \
                         FROM reconcile_notes WHERE id = {id}"
                    ),
                ))
                .await
                .expect("la sonde d'etat reussit")
                .expect("la ligne existe");
            (
                row.try_get::<bool>("", "vecteur_nul")
                    .expect("vecteur_nul est un booleen"),
                row.try_get::<Option<i32>>("", "dims").expect("dims"),
                row.try_get::<Option<String>>("", "modele")
                    .expect("modele est une chaine"),
                row.try_get::<bool>("", "embedded")
                    .expect("embedded est un booleen"),
                row.try_get::<bool>("", "stale").expect("stale est un booleen"),
                row.try_get::<i32>("", "attempts").expect("attempts"),
                row.try_get::<bool>("", "bail").expect("bail est un booleen"),
            )
        }

        /// Scenario « les lignes neuves sont vectorisées par lots » : cinq lignes dont une au
        /// texte blanc, lot de 2 → quatre `embedded`, un `empty`, les colonnes du contrat, aucun
        /// lot de plus de deux textes, et un second run rend un rapport nul.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_les_lignes_neuves_sont_vectorisees_par_lots() {
            let db = table_posee(&["texte un", "texte deux", "texte trois", "texte quatre", "   "]).await;
            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
            let service = service_sur(
                &db,
                Arc::clone(&fournisseur),
                EmbeddingLimits {
                    batch_size: 2,
                    ..EmbeddingLimits::default()
                },
            );
            let rapport = reconcile_with(&service, &chrono::Utc::now)
                .await
                .expect("le run reussit");
            assert_eq!(rapport.claimed, 5, "les cinq lignes sont reservees");
            assert_eq!(rapport.embedded, 4, "quatre lignes vectorisees");
            assert_eq!(rapport.empty, 1, "la ligne au texte blanc compte empty");
            assert_eq!(rapport.failed, 0);
            assert_eq!(rapport.superseded, 0);
            assert_eq!(rapport.truncated, 0);

            let appels = fournisseur.appels();
            assert!(!appels.is_empty(), "le fournisseur a ete appele");
            for lot in &appels {
                assert!(lot.len() <= 2, "aucun lot de plus de deux textes : {lot:?}");
                assert!(
                    !lot.iter().any(|texte| texte.trim().is_empty()),
                    "un texte vide ne part jamais au fournisseur : {lot:?}"
                );
            }
            let envoyes: usize = appels.iter().map(Vec::len).sum();
            assert_eq!(envoyes, 4, "quatre textes envoyes au total");

            for id in 1..=4 {
                let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} a son vecteur");
                assert_eq!(dims, Some(4), "la dimension du modele courant est ecrite");
                assert_eq!(modele.as_deref(), Some("m1"), "le modele est ecrit");
                assert!(embedded, "embedded_at est pose");
                assert!(!stale, "la ligne n'est plus perimee");
                assert_eq!(attempts, 0, "les essais sont remis a zero");
                assert!(!bail, "le bail est libere");
            }
            let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, 5).await;
            assert!(nul, "le texte blanc laisse le vecteur a NULL");
            assert_eq!(dims, None, "aucun vecteur pour le texte blanc");
            assert_eq!(modele.as_deref(), Some("m1"), "le modele est quand meme ecrit");
            assert!(embedded, "embedded_at est pose pour le texte blanc");
            assert!(!stale, "le texte blanc n'est plus a traiter");
            assert_eq!(attempts, 0);
            assert!(!bail);

            let second = reconcile_with(&service, &chrono::Utc::now)
                .await
                .expect("le second run reussit");
            assert_eq!(
                second,
                ReconcileReport::default(),
                "un second run rend un rapport nul"
            );
        }

        /// Scenario « un changement de modèle ou de dimension réindexe tout » : vectorisées par
        /// `m1` en dimension 3, le run sous `m2` (même dimension) puis sous `m2` en dimension 5
        /// revectorise toutes les lignes, sans migration ; un run de plus ne fait rien.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_changement_de_modele_ou_de_dimension_reindexe_tout() {
            let db = table_posee(&["pomme", "poire", "prune"]).await;
            let service = service_sur(
                &db,
                Arc::new(ScriptedProvider::nouveau("m1", 3)),
                EmbeddingLimits::default(),
            );
            let premier = reconcile(&service).await.expect("le premier run reussit");
            assert_eq!(premier.embedded, 3, "les trois lignes sont vectorisees par m1");

            let service_m2 = service
                .clone()
                .with_provider(Arc::new(ScriptedProvider::nouveau("m2", 3)))
                .expect("le second fournisseur se monte");
            let second = reconcile(&service_m2).await.expect("le run sous m2 reussit");
            assert_eq!(second.embedded, 3, "le changement de modele revectorise tout");
            for id in 1..=3 {
                let (nul, dims, modele, ..) = etat_crate(&db, id).await;
                assert!(!nul);
                assert_eq!(dims, Some(3), "la dimension du modele courant est écrite");
                assert_eq!(modele.as_deref(), Some("m2"), "le nouveau modele est ecrit");
            }

            let service_m2_d5 = service_m2
                .clone()
                .with_provider(Arc::new(ScriptedProvider::nouveau("m2", 5)))
                .expect("le fournisseur de dimension 5 se monte");
            let troisieme = reconcile(&service_m2_d5)
                .await
                .expect("le run en dimension 5 reussit");
            assert_eq!(troisieme.embedded, 3, "le changement de dimension reindexe tout");
            for id in 1..=3 {
                let (_, dims, modele, ..) = etat_crate(&db, id).await;
                assert_eq!(dims, Some(5), "les vecteurs sont en dimension 5");
                assert_eq!(modele.as_deref(), Some("m2"));
            }

            let quatrieme = reconcile(&service_m2_d5)
                .await
                .expect("le run de controle reussit");
            assert_eq!(
                quatrieme,
                ReconcileReport::default(),
                "plus rien a traiter apres la reindexation"
            );
        }

        /// Scenario « une écriture pendant l'appel n'est ni bloquée ni écrasée » : fournisseur à
        /// porte fermée, un `UPDATE` ordinaire du texte pendant l'appel aboutit avant l'ouverture
        /// (délai de garde), aucun vecteur n'est écrit, `superseded` vaut 1, et le run suivant
        /// vectorise le nouveau texte.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_ecriture_pendant_l_appel_n_est_ni_bloquee_ni_ecrasee() {
            let db = table_posee(&["texte original"]).await;
            let (fournisseur, porte) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            // Choix de test ( `[?]` du rapport, sans effet sur le contrat) : `max_batches_per_run`
            // vaut 1 pour borner le premier run à un lot — avec les defauts, la boucle re-reserverait
            // la ligne modifiee dans le meme run et la vectoriserait avant l'assertion « run suivant ».
            let service = service_sur(
                &db,
                Arc::new(fournisseur),
                EmbeddingLimits {
                    max_batches_per_run: 1,
                    ..EmbeddingLimits::default()
                },
            );

            let tache = {
                let service = service.clone();
                tokio::spawn(async move { reconcile_with(&service, &chrono::Utc::now).await })
            };
            timeout(Duration::from_secs(5), porte.attend_entree())
                .await
                .expect("l'entree dans l'appel au fournisseur doit arriver");

            // L'ecriture ordinaire aboutit pendant l'appel : aucun verrou n'est tenu (garde de 5 s).
            timeout(
                Duration::from_secs(5),
                db.execute_unprepared("UPDATE reconcile_notes SET title = 'texte modifie' WHERE id = 1"),
            )
            .await
            .expect("l'UPDATE ordinaire doit aboutir avant l'ouverture de la porte")
            .expect("l'UPDATE ordinaire reussit");
            assert!(
                !tache.is_finished(),
                "le run attend toujours le fournisseur quand l'UPDATE aboutit"
            );

            porte.ouvre();
            let rapport = timeout(Duration::from_secs(10), tache)
                .await
                .expect("le run rend apres l'ouverture")
                .expect("la tâche ne panique pas")
                .expect("le run reussit");
            assert_eq!(rapport.claimed, 1, "la ligne etait reservee");
            assert_eq!(rapport.superseded, 1, "la revision avait change");
            assert_eq!(
                rapport.embedded, 0,
                "aucun vecteur n'est ecrit sur une revision changee"
            );
            let (nul, dims, ..) = etat_crate(&db, 1).await;
            assert!(nul, "le vecteur calcule sur l'ancien texte n'est pas ecrit");
            assert_eq!(dims, None);

            let second = reconcile(&service).await.expect("le run suivant reussit");
            assert_eq!(
                second.embedded, 1,
                "le nouveau texte est vectorise au run suivant"
            );
            let (nul, dims, modele, ..) = etat_crate(&db, 1).await;
            assert!(!nul);
            assert_eq!(dims, Some(3));
            assert_eq!(modele.as_deref(), Some("m1"));
        }

        /// Scenario « deux réplicas ne réservent pas la même ligne » : vingt lignes, deux services
        /// sur deux connexions, lot de 20, portes fermées ; les deux runs lancés ensemble puis
        /// les portes ouvertes, chaque ligne est envoyée au fournisseur exactement une fois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_deux_replicas_ne_reservent_pas_la_meme_ligne() {
            let titres: Vec<String> = (1..=20).map(|numero| format!("ligne {numero}")).collect();
            let titres_refer: Vec<&str> = titres.iter().map(String::as_str).collect();
            let db = table_posee(&titres_refer).await;

            // Seconde connexion sur le meme schema : une session propre, pool distinct.
            let url = std::env::var("MIRYAD_TEST_PG_URL").expect("MIRYAD_TEST_PG_URL posee pour ce test");
            let schema: String = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT current_schema() AS nom".to_owned(),
                ))
                .await
                .expect("la sonde current_schema reussit")
                .expect("un schema courant")
                .try_get("", "nom")
                .expect("current_schema est une chaine");
            let mut options = ConnectOptions::new(url);
            options.set_schema_search_path(format!("{schema},public"));
            let db_second = Database::connect(options)
                .await
                .expect("la seconde connexion sur le meme schema se monte");

            let (premier, porte_un) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let premier = Arc::new(premier);
            let (second, porte_deux) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let second = Arc::new(second);
            let limites = EmbeddingLimits {
                batch_size: 20,
                ..EmbeddingLimits::default()
            };
            let service_un = service_sur(&db, Arc::clone(&premier), limites);
            let service_deux = service_sur(&db_second, Arc::clone(&second), limites);

            let tache_un = tokio::spawn(async move { reconcile(&service_un).await });
            let tache_deux = tokio::spawn(async move { reconcile(&service_deux).await });
            // Les deux reservations sont emises presque ensemble ; les portes restent fermees.
            tokio::time::sleep(Duration::from_millis(300)).await;
            porte_un.ouvre();
            porte_deux.ouvre();
            let rapport_un = timeout(Duration::from_secs(10), tache_un)
                .await
                .expect("le premier run rend")
                .expect("la tache ne panique pas")
                .expect("le premier run reussit");
            let rapport_deux = timeout(Duration::from_secs(10), tache_deux)
                .await
                .expect("le second run rend")
                .expect("la tache ne panique pas")
                .expect("le second run reussit");

            assert_eq!(
                rapport_un.claimed + rapport_deux.claimed,
                20,
                "chaque ligne est reservee une fois"
            );
            assert_eq!(
                rapport_un.embedded + rapport_deux.embedded,
                20,
                "chaque ligne est vectorisee une fois"
            );
            let mut envoyes: Vec<String> = premier
                .appels()
                .into_iter()
                .flatten()
                .chain(second.appels().into_iter().flatten())
                .collect();
            envoyes.sort();
            let mut attendu = titres;
            attendu.sort();
            assert_eq!(envoyes, attendu, "chaque texte part exactement une fois");
        }

        /// Scenario « un bail expiré est repris » : des lignes réservées par un run abandonné
        /// pendant l'appel ; un run avant l'expiration (horloge injectée) ne fait rien, un run
        /// après l'expiration les vectorise.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_bail_expire_est_repris() {
            let db = table_posee(&["une ligne", "deux lignes"]).await;
            let (fournisseur, porte) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let service = service_sur(&db, Arc::new(fournisseur), EmbeddingLimits::default());

            let t0 = chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
                .expect("instant fixe")
                .with_timezone(&chrono::Utc);
            let run_abandonne = {
                let service = service.clone();
                tokio::spawn(async move {
                    let horloge = move || t0;
                    reconcile_with(&service, &horloge).await
                })
            };
            timeout(Duration::from_secs(5), porte.attend_entree())
                .await
                .expect("l'entree dans l'appel du run abandonne doit arriver");
            run_abandonne.abort(); // le run est abandonne pendant l'appel fournisseur
            porte.ouvre();

            let horloge_t0 = {
                let instants = t0;
                move || instants
            };
            let avant = reconcile_with(&service, &horloge_t0)
                .await
                .expect("le run avant l'expiration reussit");
            assert_eq!(
                avant,
                ReconcileReport::default(),
                "rien ne doit etre reserve avant l'expiration du bail"
            );

            let t1 = t0 + chrono::Duration::try_seconds(601).expect("601 secondes");
            let horloge_t1 = move || t1;
            let apres = reconcile_with(&service, &horloge_t1)
                .await
                .expect("le run apres l'expiration reussit");
            assert_eq!(apres.claimed, 2, "les deux lignes sont reservees a l'expiration");
            assert_eq!(apres.embedded, 2, "les deux lignes sont vectorisees");
            for id in 1..=2 {
                let (nul, dims, modele, ..) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} a son vecteur");
                assert_eq!(dims, Some(3));
                assert_eq!(modele.as_deref(), Some("m1"));
            }
        }

        /// Scenario « une panne arrête le run et ne perd rien » : cinq lignes, lot de 2,
        /// fournisseur indisponible puis rétabli. Premier run : un seul appel, `failed` 2, rien
        /// d'écrit ni d'effacé, les trois lignes non réservées intactes. Second run à l'échéance
        /// du recul (base par défaut, 60 s) : les cinq lignes vectorisées, `attempts` revenu à 0,
        /// et la composition des lots — les lignes jamais réservées (attempts 0) avant les lignes
        /// espacees (attempts 1) — mord le tri de réservation essais-puis-clé.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_panne_arrete_le_run_et_ne_perd_rien() {
            let db = table_posee(&[
                "texte un",
                "texte deux",
                "texte trois",
                "texte quatre",
                "texte cinq",
            ])
            .await;
            let t0 = chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
                .expect("instant fixe")
                .with_timezone(&chrono::Utc);
            let panne = Arc::new(ScriptedProvider::nouveau("m1", 3).en_panne(ProviderError::Unavailable));
            let limites = EmbeddingLimits {
                batch_size: 2,
                ..EmbeddingLimits::default()
            };
            let service = service_sur(&db, Arc::clone(&panne), limites);

            let horloge_t0 = move || t0;
            let premier = reconcile_with(&service, &horloge_t0)
                .await
                .expect("l'indisponibilite rend le rapport en Ok, jamais une erreur");
            assert_eq!(premier.claimed, 2, "un seul lot de deux lignes est reserve");
            assert_eq!(premier.failed, 2, "les deux lignes reservees sont espacees");
            assert_eq!(premier.embedded, 0);
            assert_eq!(premier.empty, 0);
            assert_eq!(premier.superseded, 0);
            assert_eq!(premier.truncated, 0);
            assert_eq!(
                panne.appels().len(),
                1,
                "un seul appel : Unavailable arrete le run"
            );
            for id in 1..=5 {
                let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, id).await;
                assert!(nul, "aucun vecteur n'est ecrit ni efface (ligne {id})");
                assert_eq!(dims, None);
                assert_eq!(modele, None, "aucune autre colonne n'est ecrite (ligne {id})");
                assert!(!embedded);
                assert!(
                    stale,
                    "l'echec ne change pas stale : la ligne reste a traiter ({id})"
                );
                if id <= 2 {
                    assert_eq!(attempts, 1, "la ligne reservee {id} compte un essai");
                    assert!(bail, "la ligne reservee {id} porte le recul");
                } else {
                    assert_eq!(attempts, 0, "la ligne {id} n'a pas ete reservee");
                    assert!(!bail, "le run arrete ne reserve pas la ligne {id}");
                }
            }

            // Le fournisseur « retabli » : un second service sain sur la meme base, meme modele.
            // Ses lots sont captures pour mordre le tri de reservation (essais puis cle, `Must` de
            // ./reconcile.sdd) : a l'echeance, les lignes jamais reservees (attempts 0) passent
            // avant les lignes espacees (attempts 1).
            let retabli_arc = Arc::new(ScriptedProvider::nouveau("m1", 3));
            let retabli = service_sur(&db, Arc::clone(&retabli_arc), limites);
            let t1 = t0 + chrono::Duration::try_seconds(61).expect("61 secondes");
            let horloge_t1 = move || t1;
            let second = reconcile_with(&retabli, &horloge_t1)
                .await
                .expect("le run a l'echeance du recul reussit");
            assert_eq!(second.claimed, 5, "les cinq lignes sont reservees a l'echeance");
            assert_eq!(second.embedded, 5, "les cinq lignes sont vectorisees");
            assert_eq!(second.failed, 0);
            // Composition determinee par `ORDER BY embedding_attempts, cle` et un lot de 2 :
            // premier lot = les deux premieres lignes a attempts 0, SANS les lignes espacees ;
            // les attempts 1 n'arrivent qu'ensuite, melees aux tentatives restantes. Chaque lot
            // est trie avant comparaison : le `RETURNING` de l'UPDATE ne porte que l'ensemble
            // reserve, la morsure du tri est dans la composition des lots, pas dans l'ordre
            // interieur des textes d'un lot.
            let mut lots: Vec<Vec<String>> = retabli_arc.appels();
            for lot in &mut lots {
                lot.sort();
            }
            assert_eq!(
                lots,
                vec![
                    vec!["texte quatre".to_string(), "texte trois".to_string()],
                    vec!["texte cinq".to_string(), "texte un".to_string()],
                    vec!["texte deux".to_string()],
                ],
                "le premier lot du run 2 est compose des lignes jamais reservees (attempts 0) et \
                 exclut les lignes espacees (attempts 1) : le tri essais-puis-cle est mordu"
            );
            for id in 1..=5 {
                let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} a son vecteur");
                assert_eq!(dims, Some(3));
                assert_eq!(modele.as_deref(), Some("m1"));
                assert!(embedded);
                assert!(!stale);
                assert_eq!(attempts, 0, "les essais reviennent a zero (ligne {id})");
                assert!(!bail, "le bail est libere (ligne {id})");
            }
        }

        /// Scenario « un texte refusé n'empêche pas les autres » : un lot de trois lignes dont une
        /// au texte `Rejected`. Un appel groupé puis trois unitaires, deux `embedded`, un `failed`,
        /// la ligne refusée à `attempts` 1 avec son échéance, servie après les autres au run
        /// suivant. Morsure : ce run 2 la reserve à l'échéance et l'envoie seule (les autres
        /// n'ayant rien à traiter) — le « au run suivant » ; le « après les autres » — le tri de
        /// réservation essais-puis-clé qui place une ligne espacée derrière les lignes neuves —
        /// est mordu par la composition des lots du run 2 du scenario 7.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_texte_refuse_n_empeche_pas_les_autres() {
            let db = table_posee(&["texte alpha", "texte beta", "texte refuse"]).await;
            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3).avec_comportement("texte refuse", Comportement::Rejected),
            );
            let service = service_sur(&db, Arc::clone(&fournisseur), EmbeddingLimits::default());
            let t0 = chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
                .expect("instant fixe")
                .with_timezone(&chrono::Utc);

            let horloge_t0 = move || t0;
            let premier = reconcile_with(&service, &horloge_t0)
                .await
                .expect("un Rejected ne remonte pas : le run rend son rapport");
            assert_eq!(premier.claimed, 3, "les trois lignes sont reservees");
            assert_eq!(premier.embedded, 2, "les deux textes acceptes sont vectorises");
            assert_eq!(premier.failed, 1, "le texte refuse est espace");
            assert_eq!(premier.superseded, 0);
            let attendu = vec![
                vec![
                    "texte alpha".to_string(),
                    "texte beta".to_string(),
                    "texte refuse".to_string(),
                ],
                vec!["texte alpha".to_string()],
                vec!["texte beta".to_string()],
                vec!["texte refuse".to_string()],
            ];
            assert_eq!(
                fournisseur.appels(),
                attendu,
                "un appel groupe puis trois unitaires, le refuse en dernier"
            );
            for id in 1..=2 {
                let (nul, dims, ..) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} acceptee a son vecteur");
                assert_eq!(dims, Some(3));
            }
            let (nul, dims, modele, _, stale, attempts, bail) = etat_crate(&db, 3).await;
            assert!(nul, "le texte refuse n'a pas de vecteur");
            assert_eq!(dims, None);
            assert_eq!(modele, None, "le refus n'ecrit aucune autre colonne");
            assert!(
                stale,
                "l'espacement ne change pas stale : la ligne reste a traiter"
            );
            assert_eq!(attempts, 1, "le refus compte un essai");
            assert!(bail, "le refus est espace jusqu'a l'echeance du recul");

            let t1 = t0 + chrono::Duration::try_seconds(61).expect("61 secondes");
            let horloge_t1 = move || t1;
            let second = reconcile_with(&service, &horloge_t1)
                .await
                .expect("le run suivant reussit");
            assert_eq!(second.claimed, 1, "seule la ligne espacee est reprise");
            assert_eq!(
                second.embedded, 0,
                "le texte est toujours refuse, rien de nouveau ecrit"
            );
            assert_eq!(
                second.failed, 1,
                "rejete sur un lot d'une ligne, la ligne est espacee et le run continue"
            );
            let appels = fournisseur.appels();
            assert_eq!(appels.len(), 5, "le run suivant n'appelle qu'une fois");
            assert_eq!(
                appels.last().expect("un cinquieme appel").clone(),
                vec!["texte refuse".to_string()],
                "la ligne refusee est servie au run suivant, seule (les autres n'ont rien a \
                 traiter) : c'est le « au run suivant » du Then ; le « apres les autres » — le tri \
                 de reservation essais-puis-cle — est mordu par la composition des lots du run 2 \
                 du scenario 7"
            );
            let (nul, dims, modele, _, stale, attempts, bail) = etat_crate(&db, 3).await;
            assert!(nul, "le texte refuse n'a toujours pas de vecteur");
            assert_eq!(dims, None);
            assert_eq!(modele, None, "le refus reitere n'ecrit aucune autre colonne");
            assert!(stale, "la ligne reste a traiter");
            assert_eq!(attempts, 2, "le second refus compte un deuxieme essai");
            assert!(bail, "le second refus est espace avec un recul plus long");
        }

        /// Scenario « une panne pendant le renvoi un par un arrête le run » : cinq lignes
        /// insérées dans cet ordre — ordinaire, texte `Rejected`, texte `Unavailable`, deux
        /// ordinaires — et un lot de 4. Un appel groupé puis trois unitaires dans l'ordre
        /// d'insertion et aucun autre ; la première ligne est écrite ; la deuxième, la troisième
        /// et la quatrième, jamais renvoyée, sont à `attempts` 1 avec leur échéance et sans
        /// vecteur ; le rapport compte `claimed` 4, `embedded` 1, `failed` 3 ; la cinquième
        /// n'est ni réservée ni touchée.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_panne_pendant_le_renvoi_un_par_un_arrete_le_run() {
            let db = table_posee(&[
                "texte ordinaire un",
                "texte refuse",
                "texte panne",
                "texte ordinaire deux",
                "texte ordinaire trois",
            ])
            .await;
            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_comportement("texte refuse", Comportement::Rejected)
                    .avec_comportement("texte panne", Comportement::Unavailable),
            );
            let service = service_sur(
                &db,
                Arc::clone(&fournisseur),
                EmbeddingLimits {
                    batch_size: 4,
                    ..EmbeddingLimits::default()
                },
            );

            let rapport = reconcile(&service).await.expect("le run reussit");
            assert_eq!(rapport.claimed, 4, "quatre lignes reservees");
            assert_eq!(rapport.embedded, 1, "la premiere ligne est ecrite");
            assert_eq!(rapport.failed, 3, "refuse, panne et ordinaire restant");
            assert_eq!(rapport.empty, 0);
            assert_eq!(rapport.superseded, 0);
            assert_eq!(rapport.truncated, 0);

            let appels = fournisseur.appels();
            assert_eq!(
                appels,
                vec![
                    vec![
                        "texte ordinaire un".to_string(),
                        "texte refuse".to_string(),
                        "texte panne".to_string(),
                        "texte ordinaire deux".to_string(),
                    ],
                    vec!["texte ordinaire un".to_string()],
                    vec!["texte refuse".to_string()],
                    vec!["texte panne".to_string()],
                ],
                "un appel groupe puis trois unitaires dans l'ordre d'insertion, aucun autre"
            );

            let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, 1).await;
            assert!(!nul, "la premiere ligne a son vecteur");
            assert_eq!(dims, Some(3));
            assert_eq!(modele.as_deref(), Some("m1"));
            assert!(embedded);
            assert!(!stale);
            assert_eq!(attempts, 0);
            assert!(!bail);

            for id in 2..=4 {
                let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, id).await;
                assert!(nul, "la ligne {id} n'a pas de vecteur");
                assert_eq!(dims, None);
                assert_eq!(modele, None, "la ligne {id} n'a aucune autre colonne ecrite");
                assert!(!embedded);
                assert!(stale, "la ligne {id} reste a traiter");
                assert_eq!(attempts, 1, "la ligne {id} compte un essai");
                assert!(bail, "la ligne {id} porte le recul");
            }

            let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, 5).await;
            assert!(nul, "la cinquieme ligne n'est pas reservee");
            assert_eq!(dims, None);
            assert_eq!(modele, None);
            assert!(!embedded);
            assert!(stale, "la cinquieme ligne n'est pas touchee");
            assert_eq!(attempts, 0);
            assert!(!bail);
        }

        /// Scenario « la réconciliation d'une portée ne touche qu'elle » : cinq lignes dont les
        /// ids 1 et 2 ont `owner` `b` et les ids 3, 4, 5 `owner` `a`. `reconcile_scope` sur
        /// `owner = a` avec `max_rows` 2 : les ids 3 et 4 sont vectorisées ; la ligne 5 de la
        /// portée et les lignes de l'autre portée restent à traiter (vecteur NULL, aucun modèle
        /// écrit, rien envoyé pour elles).
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_la_reconciliation_d_une_portee_ne_touche_qu_elle() {
            let db = table_posee(&["un", "deux", "trois", "quatre", "cinq"]).await;
            db.execute_unprepared("UPDATE reconcile_notes SET owner = 'b' WHERE id IN (1, 2)")
                .await
                .expect("les proprietaires se posent");
            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
            let service = service_sur(&db, Arc::clone(&fournisseur), EmbeddingLimits::default());
            let portee = [("owner", "a".to_owned())];
            let rapport = reconcile_scope(&service, "reconcile_notes", &portee, 2)
                .await
                .expect("la portee se reconcilie");
            assert_eq!(rapport.claimed, 2, "deux lignes reservees dans la portee");
            assert_eq!(rapport.embedded, 2, "deux lignes vectorisees");

            for id in [3, 4] {
                let (nul, _, modele, embedded, _, _, _) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} de la portee a son vecteur");
                assert_eq!(modele.as_deref(), Some("m1"), "le modele est ecrit sur {id}");
                assert!(embedded, "embedded_at est pose sur {id}");
            }
            for id in [1, 2, 5] {
                let (nul, _, modele, embedded, _, attempts, bail) = etat_crate(&db, id).await;
                assert!(nul, "la ligne {id} reste sans vecteur");
                assert_eq!(modele, None, "aucun modele n'est ecrit sur {id}");
                assert!(!embedded, "embedded_at reste nul sur {id}");
                assert_eq!(attempts, 0, "aucun essai sur {id}");
                assert!(!bail, "aucun bail sur {id}");
            }
            let mut envoyes: Vec<String> = fournisseur.appels().into_iter().flatten().collect();
            envoyes.sort();
            assert_eq!(
                envoyes,
                vec!["quatre".to_owned(), "trois".to_owned()],
                "seuls les textes des deux lignes reservees partent au fournisseur"
            );
        }

        /// Connexion au banc SANS l'extension `vector` (`MIRYAD_TEST_PG_NOVECTOR_URL`), schéma
        /// jetable, `search_path` « <schéma>,public » (patron de `base_sans_extension` de
        /// `../../feeds/vector_migration.rs`). Prémise vérifiée : l'extension `vector` n'y est
        /// pas installée. Aucun message d'échec ne contient d'URL (elles portent un mot de
        /// passe) : on remplace la plus longue d'abord, puis la plus courte, pour qu'aucun
        /// fragment de mot de passe ne survive.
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

        /// Scenario « sans colonnes vectorielles rien à réconcilier » (Amendement 2026-12-26,
        /// `FR-10`) : sur la base sans l'extension `vector`, une table posée SANS les colonnes
        /// de la crate et des lignes à traiter, un fournisseur présent — `reconcile` puis
        /// `reconcile_scope` rendent un rapport nul en `Ok` (la cible est sautée après l'échec
        /// de la réservation, la sonde des colonnes rendant absent) et aucun appel au
        /// fournisseur n'a lieu.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL et MIRYAD_TEST_PG_NOVECTOR_URL)"]
        async fn scenario_sans_colonnes_vectorielles_rien_a_reconcilier() {
            let db = base_sans_extension().await;
            db.execute_unprepared(
                "CREATE TABLE reconcile_notes (id integer PRIMARY KEY, title text NOT NULL, owner text NOT NULL DEFAULT 'a')",
            )
            .await
            .expect("la table reconcile_notes se pose");
            db.execute_unprepared(
                "INSERT INTO reconcile_notes (id, title) VALUES (1, 'texte un'), (2, 'texte deux')",
            )
            .await
            .expect("les lignes se posent");
            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 3));
            let service = service_sur(&db, Arc::clone(&fournisseur), EmbeddingLimits::default());

            let rapport = reconcile(&service)
                .await
                .expect("sans colonnes vectorielles, la cible est sautee : rapport nul en Ok");
            assert_eq!(rapport, ReconcileReport::default(), "rapport nul");

            let portee = [("owner", "a".to_owned())];
            let rapport = reconcile_scope(&service, "reconcile_notes", &portee, 2)
                .await
                .expect("sans colonnes vectorielles, la portee rend un rapport nul en Ok");
            assert_eq!(rapport, ReconcileReport::default(), "rapport nul");

            assert!(
                fournisseur.appels().is_empty(),
                "aucun appel au fournisseur : {:?}",
                fournisseur.appels()
            );
        }

        /// Scenario « une troncature se signale sans le texte » : un fournisseur qui tronque un
        /// texte contenant `secret`. `truncated` vaut 1, une trace warn porte la table et
        /// l'identifiant, et `secret` ne parait dans aucune trace.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_troncation_se_signale_sans_le_texte() {
            let texte = "ce texte contient secret et doit etre tronque par le fournisseur";
            let db = table_posee(&[texte]).await;
            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3).avec_comportement(texte, Comportement::Truncated),
            );
            let service = service_sur(&db, fournisseur, EmbeddingLimits::default());

            let (_garde, traces) = capturer_traces();
            let rapport = reconcile_with(&service, &chrono::Utc::now)
                .await
                .expect("la troncature n'empeche pas l'ecriture");
            assert_eq!(rapport.embedded, 1, "le vecteur tronque est ecrit");
            assert_eq!(rapport.truncated, 1, "la troncature est comptee");
            let lignes = traces.lignes();
            assert!(
                lignes.iter().any(|(niveau, ligne)| {
                    *niveau == tracing::Level::WARN
                        && ligne.contains("reconcile_notes")
                        && ligne.contains("cle")
                }),
                "une trace warn porte la table et l'identifiant : {lignes:?}"
            );
            for (niveau, ligne) in &lignes {
                assert!(
                    !ligne.contains("secret"),
                    "aucune trace ne doit porter le texte : [{niveau}] {ligne}"
                );
            }
        }

        // ─── Capture des traces (patron de `src/notifications/purge.rs`) ───

        #[derive(Clone, Default)]
        struct TracesCapturees(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

        impl TracesCapturees {
            fn lignes(&self) -> Vec<(tracing::Level, String)> {
                self.0.lock().expect("mutex de test").clone()
            }
        }

        struct CoucheCapture(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CoucheCapture {
            fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
                if !event.metadata().target().starts_with("miryad_core") {
                    return;
                }
                let mut visiteur = VisiteurMessage::default();
                event.record(&mut visiteur);
                self.0
                    .lock()
                    .expect("mutex de test")
                    .push((*event.metadata().level(), visiteur.finir()));
            }
        }

        #[derive(Default)]
        struct VisiteurMessage {
            rendu: String,
        }

        impl VisiteurMessage {
            fn finir(&self) -> String {
                self.rendu.clone()
            }
        }

        impl tracing::field::Visit for VisiteurMessage {
            fn record_debug(&mut self, field: &tracing::field::Field, valeur: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;

                if !self.rendu.is_empty() {
                    self.rendu.push(' ');
                }
                let _ = write!(&mut self.rendu, "{} = {valeur:?}", field.name());
            }
        }

        fn capturer_traces() -> (tracing::subscriber::DefaultGuard, TracesCapturees) {
            use tracing_subscriber::layer::SubscriberExt as _;

            let captured = TracesCapturees::default();
            let subscriber = tracing_subscriber::registry::Registry::default()
                .with(CoucheCapture(std::sync::Arc::clone(&captured.0)));
            let garde = crate::test_trace::set_default(subscriber);
            (garde, captured)
        }
    }
}
