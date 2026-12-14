//! Schémas jetables du banc PostgreSQL de test (`./test_pg.sdd`, case Q4) : un seul point de création
//! (`fresh_schema`), une purge unique par processus des schémas périmés. Code de test seulement.
//!
//! Défense en profondeur (second amendement du 2026-12-04) : le listage ne rend que les `t_…` (`LIKE`), et
//! la reconnaissance des noms est une fonction pure, testée sans base. Aucune mutation du filtre de noms ne
//! se joue contre le banc.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};

use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend, DbErr, Statement};
use sea_orm_migration::MigratorTrait as _;
use tokio::sync::OnceCell;

/// Âge (secondes) au-delà duquel un schéma horodaté est périmé : quinze minutes. Le seuil protège les schémas
/// d'une exécution de test en cours, bien au-delà de sa durée.
pub(crate) const STALE_AFTER_SECS: u64 = 900;

/// Longueur d'un nom historique : `t_` puis 16 hex minuscules.
const HISTORIQUE_LEN: usize = 2 + 16;

/// Schémas exclus en dur, avant tout filtre de format (`./test_pg.sdd`, `Must`).
const EXCLUS_EN_DUR: [&str; 2] = ["public", "information_schema"];

/// Préfixe réservé du catalogue PostgreSQL, exclu en dur.
const PREFIXE_SYSTEME: &str = "pg_";

/// Purges exécutées par `purge_stale`, tous appels confondus (compté par la purge elle-même).
static PURGES_EXECUTEES: AtomicUsize = AtomicUsize::new(0);

/// Résultat de la purge de `fresh_schema`, acquis une fois par processus (les appels concurrents attendent).
static PURGE_UNIQUE: OnceCell<Result<(), String>> = OnceCell::const_new();

/// Horloge de production : secondes Unix.
pub(crate) fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duree| duree.as_secs())
}

/// Nom neuf d'un schéma : `t_<secondes Unix, 10 chiffres>_<8 hex minuscules>`.
pub(crate) fn nom_neuf(maintenant: u64) -> String {
    format!("t_{maintenant:010}_{:08x}", rand::random::<u32>())
}

/// Crée un schéma neuf et le rend (`./test_pg.sdd`, `Must`). Purge d'abord les schémas périmés, une seule
/// fois par processus. Le `search_path` reste posé par l'appelant.
///
/// # Errors
///
/// `DbErr` si la création du schéma neuf échoue ; l'échec de la purge est tracé, jamais propagé.
pub(crate) async fn fresh_schema(boot: &DatabaseConnection) -> Result<String, DbErr> {
    fresh_schema_avec(boot, || async move {
        PURGE_UNIQUE
            .get_or_init(|| async move {
                purge_stale(boot, now_secs())
                    .await
                    .map(|_| ())
                    .map_err(|erreur| erreur.to_string())
            })
            .await
            .clone()
    })
    .await
}

/// `fresh_schema` avec une purge injectable (`./test_pg.sdd`, second amendement). Un échec de la purge est
/// tracé et n'empêche pas la création du schéma neuf.
///
/// # Errors
///
/// `DbErr` si la création du schéma neuf échoue.
pub(crate) async fn fresh_schema_avec<F, Fut>(boot: &DatabaseConnection, purge: F) -> Result<String, DbErr>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let resultat = purge().await;
    creer_apres(boot, &resultat).await
}

/// Crée le schéma neuf une fois la purge acquise. Un échec de purge est tracé sans l'URL, jamais propagé.
async fn creer_apres(boot: &DatabaseConnection, purge: &Result<(), String>) -> Result<String, DbErr> {
    if let Err(message) = purge {
        tracing::warn!(erreur = %message, "purge des schémas de test en échec : création du schéma neuf quand même");
    }
    let schema = nom_neuf(now_secs());
    boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await?;
    Ok(schema)
}

/// Requête de listage : seuls les noms `t_…` sont rendus. Le `_` est échappé par `\` (échappement `LIKE`
/// par défaut de PostgreSQL).
pub(crate) fn requete_listage() -> &'static str {
    "SELECT schema_name FROM information_schema.schemata WHERE schema_name LIKE 't\\_%'"
}

/// Exclus en dur, quel que soit le format : `public`, `information_schema`, tout `pg_*`.
pub(crate) fn exclu_en_dur(nom: &str) -> bool {
    EXCLUS_EN_DUR.contains(&nom) || nom.starts_with(PREFIXE_SYSTEME)
}

/// Chiffre hexadécimal minuscule (`0`-`9`, `a`-`f`) : seul alphabet accepté par les deux formats.
fn hex_minuscule(c: char) -> bool {
    c.is_ascii_digit() || ('a'..='f').contains(&c)
}

/// Format reconnu d'un nom de schéma de test.
#[derive(Debug, PartialEq, Eq)]
enum Forme {
    /// `t_<16 hex minuscules>` : sans horodatage, toujours périmé.
    Historique,
    /// `t_<10 chiffres>_<8 hex minuscules>` : porte son horodatage (secondes Unix).
    Horodate(u64),
}

/// Reconnaît un des deux formats ; hors des deux : `None`.
fn forme_du_nom(nom: &str) -> Option<Forme> {
    let reste = nom.strip_prefix("t_")?;
    if nom.len() == HISTORIQUE_LEN && reste.chars().all(hex_minuscule) {
        return Some(Forme::Historique);
    }
    let (secondes, aleatoire) = reste.split_once('_')?;
    let format_ok = secondes.len() == 10
        && secondes.chars().all(|c| c.is_ascii_digit())
        && aleatoire.len() == 8
        && aleatoire.chars().all(hex_minuscule);
    if !format_ok {
        return None;
    }
    secondes.parse::<u64>().ok().map(Forme::Horodate)
}

/// Un nom est-il périmé à `maintenant` (`./test_pg.sdd`, `Must`) ? Les exclusions en dur passent d'abord ;
/// un nom historique l'est toujours ; un nom horodaté l'est au-delà de `STALE_AFTER_SECS`. Hors des deux
/// formats : jamais.
pub(crate) fn perime(nom: &str, maintenant: u64) -> bool {
    perime_avec(nom, maintenant, forme_du_nom)
}

/// Même décision que `perime`, avec la reconnaissance des formats injectée (tests : une reconnaissance
/// qui accepte tout montre que les exclusions en dur passent avant elle).
fn perime_avec(nom: &str, maintenant: u64, reconnaissance: fn(&str) -> Option<Forme>) -> bool {
    if exclu_en_dur(nom) {
        return false;
    }
    match reconnaissance(nom) {
        Some(Forme::Historique) => true,
        Some(Forme::Horodate(instant)) => maintenant.saturating_sub(instant) > STALE_AFTER_SECS,
        None => false,
    }
}

/// Sous-ensemble d'un listage à purger à `maintenant` (fonction pure).
pub(crate) fn a_purger(noms: &[String], maintenant: u64) -> Vec<String> {
    noms.iter()
        .filter(|nom| perime(nom, maintenant))
        .cloned()
        .collect()
}

/// Supprime un schéma et son contenu (`DROP SCHEMA … CASCADE`).
async fn supprimer(boot: &DatabaseConnection, nom: &str) -> Result<(), DbErr> {
    boot.execute_unprepared(&format!("DROP SCHEMA \"{nom}\" CASCADE"))
        .await
        .map(|_| ())
}

/// Supprime les noms donnés, un par requête ; un échec est tracé sans l'URL et n'arrête pas la purge.
/// Rend les noms effectivement supprimés.
pub(crate) async fn purge_names(boot: &DatabaseConnection, noms: &[String]) -> Vec<String> {
    let mut supprimes = Vec::new();
    for nom in noms {
        match supprimer(boot, nom).await {
            Ok(()) => supprimes.push(nom.clone()),
            Err(erreur) => {
                tracing::warn!(schema = %nom, erreur = %erreur, "purge d'un schéma de test en échec");
            }
        }
    }
    supprimes
}

/// Purge des schémas périmés à `maintenant` (`./test_pg.sdd`). Rend les noms supprimés. Compte son exécution.
pub(crate) async fn purge_stale(boot: &DatabaseConnection, maintenant: u64) -> Result<Vec<String>, DbErr> {
    PURGES_EXECUTEES.fetch_add(1, Ordering::SeqCst);
    let lignes = boot
        .query_all_raw(Statement::from_string(
            DbBackend::Postgres,
            requete_listage().to_owned(),
        ))
        .await?;
    let noms: Vec<String> = lignes
        .iter()
        .filter_map(|ligne| ligne.try_get::<String>("", "schema_name").ok())
        .collect();
    Ok(purge_names(boot, &a_purger(&noms, maintenant)).await)
}

/// Variable d'environnement qui porte l'URL PostgreSQL du banc de test (jamais affichée : elle
/// porte un mot de passe).
const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

/// URL PostgreSQL du banc, si la variable est posée et non vide.
fn pg_url() -> Option<String> {
    std::env::var(PG_URL_VAR).ok().filter(|url| !url.is_empty())
}

/// Message d'échec du montage PostgreSQL, épuré : l'URL du banc (qui porte un mot de passe) y
/// est remplacée par `<url>`. Fonction pure — l'épuration se prouve sans base, jamais contre le
/// banc (`./test_pg.sdd`, amendement 2026-12-05).
fn message_epure(url: &str, etape: &str, message: &str) -> String {
    format!("PostgreSQL de test : {etape} : {}", message.replace(url, "<url>"))
}

/// Base neuve et migrée (`./test_pg.sdd`, amendement 2026-12-05, vague 1 de `DEC-4`) : sans
/// `MIRYAD_TEST_PG_URL` (absente ou vide), SQLite mémoire à une seule connexion ; avec, un
/// schéma neuf par [`fresh_schema`] et un pool dont le `search_path` est ce schéma **puis
/// `public`** (l'extension `vector` du banc vit dans `public`), puis les migrations de l'hôte
/// (`crate::migration::Migrator::up`). Logique de `pg_schema_db` de `./lymaille/store/mod.rs`,
/// déplacée ici (case W1 ; W5 y a branché `test_support::test_db`).
///
/// # Panics
///
/// Si la connexion ou les migrations échouent. Aucun message ne cite l'URL du banc (elle porte
/// un mot de passe) : les messages du montage PostgreSQL passent par [`message_epure`].
pub(crate) async fn test_db() -> DatabaseConnection {
    let db = base_test().await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("migrations de l'hôte appliquées sur la base de test");
    db
}

/// Même bascule que [`test_db`], **sans** migration (tests « table absente »,
/// `./test_pg.sdd`, amendement 2026-12-05).
///
/// # Panics
///
/// Si la connexion échoue. Aucun message ne cite l'URL du banc (voir [`test_db`]).
pub(crate) async fn test_db_bare() -> DatabaseConnection {
    base_test().await
}

/// Même bascule que [`test_db_bare`], migrée, mais dont le pool n'a qu'**une** connexion
/// (`hub.sdd`, case Q2, `DEC-4` : le sémaphore FIFO d'un pool à une connexion sert de recette
/// déterministe). Pas de repli : sans `MIRYAD_TEST_PG_URL`, échec en nommant la variable.
///
/// # Panics
///
/// Si la variable est absente, si la connexion ou les migrations échouent. Aucun message ne cite
/// l'URL du banc (elle porte un mot de passe) : les messages du montage PostgreSQL passent par
/// [`message_epure`].
#[cfg(feature = "lymaille")]
pub(crate) async fn test_db_une_connexion() -> DatabaseConnection {
    let url = pg_url().expect("exige PostgreSQL (MIRYAD_TEST_PG_URL)");
    let db = schema_pg(url, true).await;
    crate::migration::Migrator::up(&db, None)
        .await
        .expect("migrations de l'hôte appliquées sur la base de test");
    db
}

/// La base de test selon la variable d'environnement : SQLite mémoire à une seule connexion
/// (sinon chaque connexion du pool verrait sa propre base), ou schéma neuf du banc.
async fn base_test() -> DatabaseConnection {
    match pg_url() {
        None => {
            let mut opts = ConnectOptions::new("sqlite::memory:");
            opts.max_connections(1).min_connections(1);
            Database::connect(opts)
                .await
                .expect("base SQLite mémoire de test : connexion impossible")
        }
        Some(url) => schema_pg(url, false).await,
    }
}

/// Schéma neuf `t_<10 chiffres>_<8 hex>` sur le banc via une connexion d'amorçage, puis pool
/// dont le `search_path` est ce schéma **puis `public`** (sans `public`, le type `vector` de
/// l'extension `pgvector` du banc est introuvable). La virgule est sans espace : `sea-orm`
/// découpe sur la virgule et cite chaque nom tel quel. `une_connexion` borne le pool à une
/// connexion (`test_db_une_connexion`). Aucun message ne cite l'URL.
async fn schema_pg(url: String, une_connexion: bool) -> DatabaseConnection {
    let boot = Database::connect(url.as_str()).await.unwrap_or_else(|err| {
        panic!(
            "{}",
            message_epure(&url, "connexion d'amorçage impossible", &err.to_string())
        )
    });
    let schema = fresh_schema(&boot).await.unwrap_or_else(|err| {
        panic!(
            "{}",
            message_epure(&url, "création du schéma de test impossible", &err.to_string())
        )
    });
    boot.close().await.unwrap_or_else(|err| {
        panic!(
            "{}",
            message_epure(&url, "fermeture de l'amorçage impossible", &err.to_string())
        )
    });
    let mut opts = ConnectOptions::new(url.clone());
    opts.set_schema_search_path(format!("{schema},public"));
    if une_connexion {
        opts.max_connections(1).min_connections(1);
    }
    Database::connect(opts).await.unwrap_or_else(|err| {
        panic!(
            "{}",
            message_epure(&url, "pool sur le schéma de test impossible", &err.to_string())
        )
    })
}

#[cfg(test)]
mod tests {
    use super::{
        Forme, PURGES_EXECUTEES, STALE_AFTER_SECS, a_purger, exclu_en_dur, forme_du_nom, fresh_schema,
        fresh_schema_avec, message_epure, now_secs, perime, perime_avec, pg_url, purge_names, purge_stale,
        requete_listage, test_db, test_db_bare,
    };
    use std::sync::{Arc, Mutex};

    /// Traces capturées du crate (cible `miryad_core…`), une ligne par événement, champs rendus.
    #[derive(Clone, Default)]
    struct TracesCapturees(Arc<Mutex<Vec<String>>>);

    impl TracesCapturees {
        fn lignes(&self) -> Vec<String> {
            self.0
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .clone()
        }
    }

    /// Couche qui range chaque événement du crate dans `TracesCapturees`.
    struct CoucheCapture(TracesCapturees);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CoucheCapture {
        fn on_event(&self, event: &tracing::Event<'_>, _contexte: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut rendu = Rendu::default();
            event.record(&mut rendu);
            let niveau = event.metadata().level();
            self.0
                .0
                .lock()
                .expect("le mutex de test n'est pas empoisonné")
                .push(format!("{niveau} {}", rendu.0));
        }
    }

    #[derive(Default)]
    struct Rendu(String);

    impl tracing::field::Visit for Rendu {
        fn record_debug(&mut self, champ: &tracing::field::Field, valeur: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            if !self.0.is_empty() {
                self.0.push(' ');
            }
            let _ = write!(&mut self.0, "{}={valeur:?}", champ.name());
        }
    }

    /// Abonné local au thread du test (le test tourne en `current_thread`) : garde et traces capturées.
    fn capturer() -> (tracing::subscriber::DefaultGuard, TracesCapturees) {
        use tracing_subscriber::layer::SubscriberExt as _;
        let traces = TracesCapturees::default();
        let abonne = tracing_subscriber::registry::Registry::default().with(CoucheCapture(traces.clone()));
        (crate::test_trace::set_default(abonne), traces)
    }
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, DbErr, Statement};
    use std::sync::atomic::Ordering;

    /// Sérialise les tests de banc de ce module : les compteurs de purge sont partagés par le processus.
    static SERIE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Instant de référence des tests purs.
    const MAINTENANT: u64 = 2_000_000_000;

    /// Un nom horodaté à `age` secondes de `MAINTENANT`.
    fn horodate_a(age: u64) -> String {
        format!("t_{:010}_0a1b2c3d", MAINTENANT - age)
    }

    // ── Tests purs (sans base) : reconnaissance des noms ───────────────────────────────────────────

    #[test]
    fn les_deux_formats_sont_reconnus() {
        assert_eq!(
            forme_du_nom("t_0123456789_0a1b2c3d"),
            Some(Forme::Horodate(123_456_789)),
            "le format horodaté porte ses secondes"
        );
        assert_eq!(
            forme_du_nom("t_00c0ffee00c0ffee"),
            Some(Forme::Historique),
            "le format historique t_<16 hex minuscules> est reconnu"
        );
    }

    #[test]
    fn les_majuscules_sont_refusees_dans_chaque_format() {
        assert_eq!(
            forme_du_nom("t_DEADBEEF00C0FFEE"),
            None,
            "historique en majuscules refusé"
        );
        assert_eq!(
            forme_du_nom("t_00c0ffee00C0FFEE"),
            None,
            "historique partiellement en majuscules refusé"
        );
        assert_eq!(
            forme_du_nom("t_0123456789_0A1B2C3D"),
            None,
            "partie aléatoire en majuscules refusée"
        );
        assert_eq!(
            forme_du_nom("t_0123456789_0a1b2c3D"),
            None,
            "un seul caractère majuscule refusé"
        );
        assert!(
            forme_du_nom("t_0123456789_0a1b2c3d").is_some(),
            "témoin : minuscules acceptées"
        );
    }

    #[test]
    fn les_noms_hors_des_formats_ne_sont_jamais_perimes() {
        let lointain = MAINTENANT + 10 * 365 * 24 * 3_600;
        for nom in [
            "public",
            "pg_toast",
            "pg_catalog",
            "information_schema",
            "autre_schema",
            "t_123_abc",
            "t_0123456789_0a1b2c3",
            "t_0123456789-0a1b2c3d",
            "t_0000000001",
        ] {
            assert!(
                !perime(nom, lointain),
                "{nom} hors des formats n'est jamais périmé"
            );
        }
    }

    #[test]
    fn les_exclusions_en_dur_passent_avant_le_format() {
        for nom in ["public", "information_schema", "pg_toast", "pg_catalog"] {
            assert!(exclu_en_dur(nom), "{nom} est exclu en dur");
        }
        assert!(
            !exclu_en_dur("t_0123456789_0a1b2c3d"),
            "un schéma de test n'est pas exclu en dur"
        );
        // Faux listage : le listage pourrait rendre ces noms, la purge ne doit en retenir aucun.
        let listage: Vec<String> = [
            "public",
            "pg_toast",
            "information_schema",
            "autre_schema",
            "t_0000000001_0a0a0a0a",
            "t_0000000001_0a0a0a0a",
        ]
        .iter()
        .map(|nom| (*nom).to_owned())
        .collect();
        let retenus = a_purger(&listage, MAINTENANT);
        assert_eq!(
            retenus,
            vec![
                "t_0000000001_0a0a0a0a".to_owned(),
                "t_0000000001_0a0a0a0a".to_owned()
            ],
            "seuls les t_… périmés sont retenus"
        );
    }

    #[test]
    fn le_seuil_de_quinze_minutes_est_strict() {
        assert_eq!(STALE_AFTER_SECS, 900, "le seuil est de quinze minutes");
        assert!(
            !perime(&horodate_a(STALE_AFTER_SECS), MAINTENANT),
            "exactement quinze minutes : épargné"
        );
        assert!(
            perime(&horodate_a(STALE_AFTER_SECS + 1), MAINTENANT),
            "quinze minutes et une seconde : périmé"
        );
        assert!(!perime(&horodate_a(120), MAINTENANT), "deux minutes : épargné");
        assert!(!perime(&horodate_a(0), MAINTENANT), "maintenant : épargné");
    }

    #[test]
    fn le_listage_ne_rend_que_les_t_avec_un_underscore_echappe() {
        let requete = requete_listage();
        assert!(
            requete.contains("LIKE 't\\_%'"),
            "le listage est restreint à t_ avec `_` échappé : {requete}"
        );
        assert!(!requete.contains("LIKE '%'"), "pas de listage sans restriction");
    }

    /// Reconnaissance qui accepte tout nom non vide comme historique (périmé à tout instant).
    fn tout_est_reconnu(nom: &str) -> Option<Forme> {
        (!nom.is_empty()).then_some(Forme::Historique)
    }

    #[test]
    fn les_exclusions_en_dur_protegent_meme_si_le_format_accepte_tout() {
        for nom in ["public", "information_schema", "pg_toast", "pg_catalog"] {
            assert!(
                !perime_avec(nom, MAINTENANT, tout_est_reconnu),
                "{nom} reste non périmé même si la reconnaissance accepte tout"
            );
        }
        assert!(
            perime_avec("t_0123456789_0a1b2c3d", MAINTENANT, tout_est_reconnu),
            "un t_ reconnu est périmé"
        );
    }

    #[test]
    fn un_historique_est_toujours_perime() {
        assert!(
            perime("t_00c0ffee00c0ffee", MAINTENANT),
            "historique périmé quel que soit l'âge"
        );
    }

    // ── Tests de banc (PostgreSQL) : création, purge réelle, échec ─────────────────────────────────

    /// Connexion d'amorçage au banc. Refus explicite de toute base qui n'est pas PostgreSQL.
    async fn banc() -> DatabaseConnection {
        let url = std::env::var("MIRYAD_TEST_PG_URL")
            .ok()
            .filter(|valeur| !valeur.is_empty())
            .expect("exige PostgreSQL (MIRYAD_TEST_PG_URL)");
        let boot = Database::connect(url.as_str())
            .await
            .expect("connexion d'amorçage au banc PostgreSQL");
        assert!(
            boot.get_database_backend() == DbBackend::Postgres,
            "exige PostgreSQL (MIRYAD_TEST_PG_URL)"
        );
        boot
    }

    /// Crée un schéma nommé `nom` (sans erreur s'il existe déjà).
    async fn creer(boot: &DatabaseConnection, nom: &str) {
        boot.execute_unprepared(&format!("CREATE SCHEMA IF NOT EXISTS \"{nom}\""))
            .await
            .expect("création du schéma de fixture");
    }

    /// Le schéma `nom` existe-t-il sur le banc ?
    async fn existe(boot: &DatabaseConnection, nom: &str) -> bool {
        boot.query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            format!("SELECT 1 AS present FROM information_schema.schemata WHERE schema_name = '{nom}'"),
        ))
        .await
        .expect("sonde information_schema")
        .is_some()
    }

    /// Scenario « un schéma périmé est purgé, un schéma récent est épargné » (banc réel). Le périmé porte une
    /// table (`CASCADE` doit la retirer) ; le récent, `autre_schema` et un nom en majuscules sont épargnés.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn un_schema_perime_est_purge_un_schema_recent_est_epargne() {
        let _garde = SERIE.lock().await;
        let boot = banc().await;
        let maintenant = now_secs();
        let vieux = format!("t_{:010}_{:08x}", maintenant - 7_200, 0x00c0_ffee_u32);
        let recent = format!("t_{:010}_{:08x}", maintenant - 120, 0x0000_beef_u32);
        let historique = "t_00c0ffee00c0ffee".to_owned();
        let majuscules = "t_DEADBEEF00C0FFEE".to_owned();
        let autre = "autre_schema".to_owned();
        for nom in [&vieux, &recent, &historique, &majuscules, &autre] {
            creer(&boot, nom).await;
        }
        boot.execute_unprepared(&format!("CREATE TABLE \"{vieux}\".fixture (x integer)"))
            .await
            .expect("le schéma périmé de fixture porte une table");

        purge_stale(&boot, maintenant).await.expect("la purge réussit");

        assert!(
            !existe(&boot, &vieux).await,
            "le schéma horodaté vieux de deux heures est purgé, table comprise"
        );
        assert!(
            !existe(&boot, &historique).await,
            "le schéma historique t_<16 hex> est purgé"
        );
        assert!(
            existe(&boot, &recent).await,
            "le schéma récent de deux minutes est épargné"
        );
        assert!(
            existe(&boot, &majuscules).await,
            "un nom en majuscules hors du format est épargné"
        );
        assert!(
            existe(&boot, &autre).await,
            "autre_schema, hors des formats, est épargné"
        );
        purge_names(&boot, &[recent, majuscules, autre]).await;
    }

    /// Scenario « la purge n'a lieu qu'une fois par processus ». Le compte est celui des purges réellement
    /// exécutées par `purge_stale` : un appel de plus à la purge dans `fresh_schema` le ferait changer.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn la_purge_nest_faite_quune_fois_par_processus() {
        let _garde = SERIE.lock().await;
        let boot = banc().await;
        let premier = fresh_schema(&boot).await.expect("le premier schéma se crée");
        let purges_apres_premier = PURGES_EXECUTEES.load(Ordering::SeqCst);
        let second = fresh_schema(&boot).await.expect("le second schéma se crée");

        assert_eq!(
            PURGES_EXECUTEES.load(Ordering::SeqCst),
            purges_apres_premier,
            "le second appel n'exécute aucune nouvelle purge"
        );
        assert_ne!(premier, second, "les deux schémas rendus sont distincts");
        assert!(
            existe(&boot, &premier).await && existe(&boot, &second).await,
            "les deux schémas existent"
        );
        purge_names(&boot, &[premier, second]).await;
    }

    /// Scenario « une purge en échec n'empêche pas le test » : une purge injectée en échec ne fait pas échouer
    /// `fresh_schema_avec` ; la création du schéma neuf a lieu ; un schéma disparu ne fait pas échouer la purge.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn une_purge_injectee_en_echec_nempeche_pas_le_test() {
        let _garde = SERIE.lock().await;
        let boot = banc().await;
        let (_abonne, traces) = capturer();
        let disparu = format!("t_{:010}_{:08x}", now_secs() - 7_200, 0x0000_0bad_u32);
        let supprimes = purge_names(&boot, &[disparu]).await;
        assert!(
            supprimes.is_empty(),
            "une suppression en échec ne compte pas comme supprimée"
        );
        let url = std::env::var("MIRYAD_TEST_PG_URL").ok();
        let avertissement_disparu = traces.lignes();
        assert!(
            avertissement_disparu
                .iter()
                .any(|ligne| ligne.starts_with("WARN ")
                    && ligne.contains("purge d'un schéma de test en échec")),
            "la suppression d'un schéma disparu est tracée en WARN : {avertissement_disparu:?}"
        );
        if let Some(url) = &url {
            assert!(
                avertissement_disparu
                    .iter()
                    .all(|ligne| !ligne.contains(url.as_str())),
                "la trace de suppression ne porte pas l'URL du banc"
            );
        }

        let neuf = fresh_schema_avec(&boot, || async { Err("purge refusée".to_owned()) })
            .await
            .expect("fresh_schema_avec réussit malgré la purge injectée en échec");
        assert!(existe(&boot, &neuf).await, "le schéma neuf existe");
        purge_names(&boot, &[neuf]).await;

        let lignes = traces.lignes();
        assert!(
            lignes.iter().any(|ligne| {
                ligne.starts_with("WARN ")
                    && ligne.contains("purge refusée")
                    && ligne.contains("création du schéma neuf")
            }),
            "l'échec de purge injecté est tracé en WARN : {lignes:?}"
        );
        if let Some(url) = &url {
            assert!(
                lignes.iter().all(|ligne| !ligne.contains(url.as_str())),
                "aucune trace ne porte l'URL du banc"
            );
        }
    }

    // ── test_db / test_db_bare (amendement 2026-12-05, vague 1 de `DEC-4`) ──────────────────────

    /// Versions de la table de tracking des migrations (`seaql_migrations_miryad_core`) ; échoue
    /// en `DbErr` quand la table est absente (base non migrée).
    async fn versions_tracking(db: &DatabaseConnection) -> Result<Vec<String>, DbErr> {
        let lignes = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT version FROM seaql_migrations_miryad_core ORDER BY version ASC".to_owned(),
            ))
            .await?;
        lignes
            .iter()
            .map(|ligne| ligne.try_get::<String>("", "version"))
            .collect()
    }

    /// Scenario « `test_db` sans banc ouvre une base SQLite migrée » : sans `MIRYAD_TEST_PG_URL`
    /// (absente ou vide), `test_db` rend une base SQLite où les tables des migrations existent
    /// (la table de tracking dédiée porte des versions) ; `test_db_bare` rend une base SQLite
    /// vide (la table de tracking est absente). Le `Given` du scenario exige l'absence de la
    /// variable : si elle est posée, le test s'abstente — la bascule PostgreSQL se prouve sous
    /// le banc, scenario ci-dessous.
    #[tokio::test]
    async fn test_db_sans_banc_ouvre_une_base_sqlite_migree() {
        if pg_url().is_some() {
            return;
        }
        let db = test_db().await;
        assert_eq!(
            db.get_database_backend(),
            DbBackend::Sqlite,
            "sans MIRYAD_TEST_PG_URL, test_db ouvre SQLite mémoire"
        );
        assert!(
            !versions_tracking(&db)
                .await
                .expect("test_db applique les migrations")
                .is_empty(),
            "la base de test_db porte les versions des migrations appliquées"
        );
        let nue = test_db_bare().await;
        assert_eq!(
            nue.get_database_backend(),
            DbBackend::Sqlite,
            "sans MIRYAD_TEST_PG_URL, test_db_bare ouvre SQLite mémoire"
        );
        assert!(
            versions_tracking(&nue).await.is_err(),
            "test_db_bare rend une base vide : la table de tracking des migrations est absente"
        );
    }

    /// Sonde : le schéma courant de cette base (`current_schema()`).
    async fn schema_courant(db: &DatabaseConnection) -> String {
        db.query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "SELECT current_schema() AS nom".to_owned(),
        ))
        .await
        .expect("la sonde current_schema() réussit")
        .expect("current_schema() rend une valeur")
        .try_get::<String>("", "nom")
        .expect("current_schema() est une chaîne")
    }

    /// Sonde : le type `vector` de l'extension `pgvector` (qui vit dans `public` du banc) se
    /// résout-il dans le `search_path` de cette base ?
    async fn type_vector_resolu(db: &DatabaseConnection) -> bool {
        let ligne = db
            .query_one_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT (to_regtype('vector') IS NOT NULL)::text AS connu".to_owned(),
            ))
            .await
            .expect("la sonde to_regtype réussit")
            .expect("la sonde to_regtype rend une ligne");
        let connu: String = ligne
            .try_get::<String>("", "connu")
            .expect("la sonde to_regtype est une chaîne");
        connu == "true"
    }

    /// La table de tracking des migrations vit-elle dans le schéma courant ?
    async fn tracking_dans_le_schema_courant(db: &DatabaseConnection) -> bool {
        db.query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "SELECT 1 AS present FROM pg_tables \
             WHERE schemaname = current_schema() \
               AND tablename = 'seaql_migrations_miryad_core'"
                .to_owned(),
        ))
        .await
        .expect("la sonde pg_tables réussit")
        .is_some()
    }

    /// Scenario « `test_db` sous le banc ouvre un schéma neuf migré » : deux appels à `test_db`
    /// créent deux schémas distincts au format horodaté, migrés (tracking dédié peuplé, table
    /// créée dans le schéma neuf), dont le pool a le `search_path` « schéma, public » (le type
    /// `vector` du banc, qui vit dans `public`, se résout) ; aucun message ne cite l'URL.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn test_db_sous_le_banc_ouvre_un_schema_neuf_migre() {
        let _garde = SERIE.lock().await;
        let url = pg_url().expect("exige PostgreSQL (MIRYAD_TEST_PG_URL)");
        let (_abonne, traces) = capturer();
        let premier = test_db().await;
        let second = test_db().await;

        let schema_premier = schema_courant(&premier).await;
        let schema_second = schema_courant(&second).await;
        assert!(
            matches!(forme_du_nom(&schema_premier), Some(Forme::Horodate(_))),
            "le schéma courant du premier pool est au format horodaté : {schema_premier}"
        );
        assert!(
            matches!(forme_du_nom(&schema_second), Some(Forme::Horodate(_))),
            "le schéma courant du second pool est au format horodaté : {schema_second}"
        );
        assert_ne!(
            schema_premier, schema_second,
            "les deux appels à test_db créent deux schémas distincts"
        );

        for db in [&premier, &second] {
            assert!(
                tracking_dans_le_schema_courant(db).await,
                "les migrations sont créées dans le schéma neuf, pas dans public"
            );
            assert!(
                !versions_tracking(db)
                    .await
                    .expect("la base est migrée")
                    .is_empty(),
                "la table de tracking du schéma neuf porte les versions appliquées"
            );
            assert!(
                type_vector_resolu(db).await,
                "le type vector se résout : le search_path porte public après le schéma de test"
            );
        }

        let lignes = traces.lignes();
        assert!(
            lignes.iter().all(|ligne| !ligne.contains(url.as_str())),
            "aucun message tracé pendant les appels à test_db ne cite l'URL du banc : {lignes:?}"
        );

        drop(premier);
        drop(second);
        let boot = banc().await;
        purge_names(&boot, &[schema_premier, schema_second]).await;
    }

    /// « Aucun message d'échec ne cite l'URL » (amendement 2026-12-05) : l'URL du banc porte un
    /// mot de passe ; tout message d'échec du montage PostgreSQL passe par `message_epure`, qui
    /// la remplace par `<url>`. Fonction pure, testée sans base — même règle que le filtre des
    /// noms de schéma : les mutations de ce filtre se prouvent ici, jamais contre le banc.
    #[test]
    fn aucun_message_deche_ne_cite_l_url_du_banc() {
        let url = "postgresql://miryad:mot-de-passe@banc.example:5432/miryad";
        let brut = format!("connexion refusée à {url} (authentication failed)");
        let epure = message_epure(url, "connexion d'amorçage impossible", &brut);
        assert!(
            !epure.contains("mot-de-passe"),
            "le mot de passe porté par l'URL ne survit pas à l'épuration : {epure}"
        );
        assert!(
            !epure.contains(url),
            "l'URL ne survit pas à l'épuration : {epure}"
        );
        assert!(
            epure.contains("<url>"),
            "l'URL épurée est marquée par <url> : {epure}"
        );
        assert!(
            epure.contains("connexion d'amorçage impossible"),
            "l'étape d'échec reste nommée : {epure}"
        );
    }
}
