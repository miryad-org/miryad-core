//! Crate d'intégration rattachée à `src/events/config.sdd` : le `Scenario` « une configuration
//! se pose une fois (processus dédié) » pose la cellule `OnceLock` de `./src/events/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/workflow_policy.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la
//! preuve de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le « avant tout appel, `current()` rendait `NotConfigured` »
//! du même `Scenario` est verrouillé inline dans `./src/events/config.rs`, où aucune pose n'a
//! lieu (les `configure` de ces tests-là sont tous fautifs et ne posent rien).
//!
//! Protocole des scénarios à pose de cellule (consigné, comme dans `tests/dashboards_config.rs`) :
//! les `Scenario` de `./dispatch.sdd` et de `./emit.sdd` qui exigeront la cellule posée
//! s'ajouteront ici en **fonctions nommées d'après leur Scenario**, appelées en séquence depuis
//! l'unique `#[test]`, après le contrôle `AlreadyConfigured` — pas de second `#[test]`, pas de
//! `#[serial]`. Ceux de `./emit.sdd` y sont depuis ce cycle : « un événement déclaré s'écrit »,
//! « un type non déclaré est refusé avant toute écriture », « les validations rendent un seul
//! code dans l'ordre » et « une charge utile trop grosse ou non objet est refusée » sur
//! `MockDatabase` (backend `Postgres` — `events` porte `db`, seul le graphe PostgreSQL compte),
//! l'intégrité transactionnelle du scénario « une transaction annulée ne laisse aucun événement »
//! exigeant PostgreSQL réel : sa fonction saute avec une trace `stderr` explicite quand
//! `MIRYAD_TEST_PG_URL` est absente, et s'exécute sinon (pas de `#[ignore]` possible : la
//! séquence de l'unique `#[test]` porte la pose de cellule). La configuration posée porte le
//! type `feeds.entry.created` et `max_payload_bytes = 1_024`, bornes des scénarios d'émission.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(feature = "events")]

// Inclusion du module `test_trace` (issue #117) : les tests d'intégration le compilent par
// `#[path]` — crates séparées, mêmes tests parallèles (`./src/test_trace.sdd`, `Must` : le
// fichier ne dépend que de `std` et de `tracing`).
#[path = "../src/test_trace.rs"]
mod test_trace;

use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use miryad_core::events::config::EventKinds;
use miryad_core::events::config::EventLimits;
use miryad_core::events::config::EventsConfig;
use miryad_core::events::config::configure;
use miryad_core::events::dispatch::Delivery;
use miryad_core::events::dispatch::EventConsumer;
use miryad_core::events::emit::emit;
use miryad_core::events::emit::emit_once;
use miryad_core::events::entity::Model;
use miryad_core::events::error::EventsError;
use miryad_core::events::error::EventsFailure;
use miryad_core::events::model::NewEvent;
use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbBackend;
use sea_orm::MockDatabase;
use sea_orm::TransactionTrait;
use serde_json::Value;
use serde_json::json;

/// Consommateur factice portant un nom statique donné : seul `name()` compte pour la
/// configuration ; `handle` n'est jamais appelé par les scénarios de cette spec.
struct ConsommateurNomme {
    nom: &'static str,
}

#[async_trait]
impl EventConsumer for ConsommateurNomme {
    fn name(&self) -> &'static str {
        self.nom
    }

    async fn handle(&self, _db: &DatabaseConnection, _event: &Model) -> Result<Delivery, String> {
        Ok(Delivery::Done)
    }
}

/// Une configuration complète du journal : un type d'événement enregistré, un consommateur
/// au nom donné, les bornes données.
fn config_avec(nom_consommateur: &'static str, limits: EventLimits) -> EventsConfig {
    let mut kinds = EventKinds::default();
    kinds
        .register("feeds.entry.created", "Une entrée de flux a été créée.")
        .expect("le type de test est dans la grammaire de ./model.sdd");
    EventsConfig::new(kinds)
        .with_consumer(Arc::new(ConsommateurNomme {
            nom: nom_consommateur,
        }))
        .expect("le consommateur de test est bien nommé")
        .with_limits(limits)
}

/// Scenario « une configuration se pose une fois (processus dédié) » : dans ce processus, le
/// premier `configure` rend `Ok` ; un second appel, avec une configuration distincte (autre
/// consommateur, autres bornes), rend `AlreadyConfigured` (`MRD-EVENTS-006`) et ne change
/// rien — la première pose reste la seule effective (`current()`, `pub(crate)`, n'est pas
/// nommable depuis cette crate : voir l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    configure(config_avec(
        "premier",
        EventLimits {
            max_payload_bytes: 1_024,
            batch_size: 10,
            retention_secs: 60,
            tick_secs: 1,
            max_attempts: 48,
            retry_base_secs: 5,
            retry_max_secs: 3_600,
        },
    ))
    .expect("première pose du processus : ne peut pas échouer");
    let err = configure(config_avec(
        "second",
        EventLimits {
            max_payload_bytes: 4_096,
            batch_size: 5,
            retention_secs: 3_600,
            tick_secs: 30,
            max_attempts: 48,
            retry_base_secs: 5,
            retry_max_secs: 3_600,
        },
    ))
    .expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        EventsError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-EVENTS-006");

    // Scénarios de `./emit.sdd` qui exigent la cellule posée (protocole de l'en-tête).
    un_evenement_declare_secrit();
    un_type_non_declare_est_refuse_avant_toute_ecriture();
    les_validations_rendent_un_seul_code_dans_l_ordre();
    une_charge_utile_trop_grosse_ou_non_objet_est_refusee();
    une_transaction_annulee_ne_laisse_aucun_evenement();
    une_cle_de_deduplication_rejouee_n_ecrit_qu_une_fois();
}

// ——— Scénarios `./emit.sdd` : cellule posée, `MockDatabase` (backend Postgres, seul graphe
// que `events` compile — `events` implique `workflow`, donc `db` et `sqlx-postgres`) ———

/// Les énoncés effectivement émis par une connexion `MockDatabase`, rendus par `Display`
/// (valeurs injectées dans le SQL) — la preuve des écritures et de leurs filtres, la file ne
/// sélectionnant rien elle-même (`MockDatabase` 2.0.4 ne panique pas sur une requête non
/// attendue, c'est le journal qui prouve).
fn statements_du_log(db: DatabaseConnection) -> Vec<String> {
    db.into_transaction_log()
        .iter()
        .flat_map(sea_orm::Transaction::statements)
        .map(ToString::to_string)
        .collect()
}

/// Asserte qu'un échec d'`emit` est `Invalid` au code `MRD-EVENTS-NNN` attendu, et qu'aucune
/// écriture n'a précédé le rejet.
fn assert_refus_sans_ecriture(failure: EventsFailure, mrd: &str, db: DatabaseConnection, contexte: &str) {
    match failure {
        EventsFailure::Invalid(err) => assert_eq!(err.code(), mrd, "{contexte} : {err}"),
        EventsFailure::Db(err) => panic!("une écriture en base est surprenante : {contexte} : {err}"),
    }
    assert!(
        statements_du_log(db).is_empty(),
        "{contexte} : aucune écriture avant le rejet"
    );
}

/// L'événement des scénarios d'émission.
fn event(kind: &str, scope: &str, payload: Value) -> NewEvent {
    NewEvent {
        kind: kind.to_string(),
        scope: scope.to_string(),
        payload,
    }
}

/// Attendre un futur dans ce binaire synchrone (protocole de l'en-tête : un seul `#[test]`,
/// des fonctions en séquence).
fn block<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime de test pour attendre le futur d'emit")
        .block_on(future)
}

// ——— Capture des traces (patron de `tests/dashboards_config.rs`, niveau ajouté) ———

#[derive(Clone, Default)]
struct CapturedTraces(Arc<Mutex<Vec<(tracing::Level, String)>>>);

impl CapturedTraces {
    fn lines(&self) -> Vec<(tracing::Level, String)> {
        self.0.lock().expect("test mutex is not poisoned").clone()
    }
}

struct CaptureLayer(Arc<Mutex<Vec<(tracing::Level, String)>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        if !event.metadata().target().starts_with("miryad_core") {
            return;
        }
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        self.0
            .lock()
            .expect("test mutex is not poisoned")
            .push((*event.metadata().level(), visitor.finish()));
    }
}

#[derive(Default)]
struct MessageVisitor {
    rendered: String,
}

impl MessageVisitor {
    fn finish(&self) -> String {
        self.rendered.clone()
    }
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;

        if !self.rendered.is_empty() {
            self.rendered.push(' ');
        }
        let _ = write!(&mut self.rendered, "{}={value:?}", field.name());
    }
}

fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let captured = CapturedTraces::default();
    let subscriber =
        tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
    let guard = test_trace::set_default(subscriber);
    (guard, captured)
}

/// Scenario « un événement déclaré s'écrit » (`./emit.sdd`) : sous la cellule posée (type
/// `feeds.entry.created`, `max_payload_bytes = 1_024`), `emit` rend l'identifiant de la ligne
/// insérée — ici `7`, lu par la voie `INSERT … RETURNING` que le graphe PostgreSQL emprunte —
/// et le seul énoncé consigné porte les trois valeurs et un `created_at` à l'instant courant.
/// Aucun `BEGIN`/`COMMIT` : `emit` n'ouvre jamais de transaction (`Must`). La trace est `debug`,
/// ne porte que le type et la portée, jamais la charge utile (`Must`).
fn un_evenement_declare_secrit() {
    let ligne = Model {
        id: 7,
        kind: "feeds.entry.created".to_string(),
        scope: "feed/42".to_string(),
        payload: json!({"entry": 7}),
        created_at: chrono::Utc::now(),
        dedup_key: None,
    };
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([[ligne]])
        .into_connection();
    let (_garde, captured) = capture_traces();
    let rendu = block(emit(
        &db,
        event("feeds.entry.created", "feed/42", json!({"entry": 7})),
    ))
    .expect("un type déclaré, une portée et un objet bornés doivent s'écrire");
    assert_eq!(rendu, 7, "l'identifiant de la ligne insérée est rendu");
    let statements = statements_du_log(db);
    assert_eq!(statements.len(), 1, "une seule écriture : {statements:?}");
    let sql = match statements.first() {
        Some(sql) => sql.as_str(),
        None => unreachable!("un énoncé est présent"),
    };
    assert!(sql.starts_with("INSERT INTO \"miryad_events\""), "{sql}");
    assert!(
        sql.contains("'feeds.entry.created'") && sql.contains("'feed/42'") && sql.contains("{\"entry\":7}"),
        "la ligne porte le type, la portée et la charge utile : {sql}"
    );
    let aujourdhui = chrono::Utc::now().format("%Y-%m-%d").to_string();
    assert!(
        sql.contains(&aujourdhui),
        "`created_at` est posé à l'instant courant : {sql}"
    );
    assert!(
        sql.contains("RETURNING"),
        "l'identité vient de la ligne insérée : {sql}"
    );
    assert!(
        !sql.contains("BEGIN") && !sql.contains("COMMIT"),
        "emit n'ouvre ni ne valide aucune transaction : {sql}"
    );
    let traces = captured.lines();
    assert!(
        traces.iter().any(|(level, line)| *level == tracing::Level::DEBUG
            && line.contains("feeds.entry.created")
            && line.contains("feed/42")),
        "une trace `debug` porte le type et la portée : {traces:?}"
    );
    assert!(
        traces
            .iter()
            .all(|(_, line)| !line.contains('7') && !line.contains('{') && !line.contains('}')),
        "aucune trace ne journalise la charge utile : {traces:?}"
    );
}

/// Scenario « un type non déclaré est refusé avant toute écriture » (`./emit.sdd`) : un type
/// bien formé mais absent du registre posé rend `UnknownKind` (`001`) et aucune ligne n'est
/// écrite — le journal des énoncés reste vide.
fn un_type_non_declare_est_refuse_avant_toute_ecriture() {
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit(
        &db,
        event("autre.type.declare", "feed/42", json!({"entry": 7})),
    ))
    .expect_err("un type absent d'EventKinds ne doit jamais être accepté « par tolérance »");
    match echec {
        EventsFailure::Invalid(err @ EventsError::UnknownKind { .. }) => {
            assert_eq!(err.code(), "MRD-EVENTS-001", "{err}");
        }
        other => panic!("attendu `Invalid(UnknownKind)`, rendu : {other}"),
    }
    assert!(
        statements_du_log(db).is_empty(),
        "aucune écriture avant la déclaration du type"
    );
}

/// Scenario « les validations rendent un seul code dans l'ordre » (`./emit.sdd`) : un type
/// inconnu cumulant une portée vide rend `001` (le type prime sur la portée) ; un type connu
/// cumulant une portée vide et une charge utile non objet rend `004` (la portée prime sur la
/// charge utile). Aucun des deux n'écrit.
fn les_validations_rendent_un_seul_code_dans_l_ordre() {
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit(&db, event("autre.type.declare", "", json!({}))))
        .expect_err("type inconnu et portée vide : un seul code");
    assert_refus_sans_ecriture(echec, "MRD-EVENTS-001", db, "001 prime sur 004");

    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit(&db, event("feeds.entry.created", "", json!([1]))))
        .expect_err("portée vide et charge utile non objet : un seul code");
    assert_refus_sans_ecriture(echec, "MRD-EVENTS-004", db, "004 prime sur 003");
}

/// Scenario « une charge utile trop grosse ou non objet est refusée » (`./emit.sdd`) : `[1]`,
/// puis un objet dépassant `max_payload_bytes` (1 024 sous la cellule posée) — les deux rendent
/// `PayloadInvalid` (`003`) sans écrire.
fn une_charge_utile_trop_grosse_ou_non_objet_est_refusee() {
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit(&db, event("feeds.entry.created", "feed/42", json!([1]))))
        .expect_err("[1] n'est pas un objet JSON");
    assert_refus_sans_ecriture(echec, "MRD-EVENTS-003", db, "charge utile non objet");

    let gros = json!({"k": "a".repeat(1_100)});
    let taille = serde_json::to_vec(&gros).map_or(usize::MAX, |v| v.len());
    assert!(
        taille > 1_024,
        "un objet au-delà de max_payload_bytes : {taille} octets"
    );
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit(&db, event("feeds.entry.created", "feed/42", gros)))
        .expect_err("une charge utile au-delà de la borne doit être refusée");
    assert_refus_sans_ecriture(echec, "MRD-EVENTS-003", db, "charge utile trop grosse");
}

// ——— Scénario `./emit.sdd` (amendement 2026-11-26) : clé de déduplication ———

/// Scenario « une clé de déduplication rejouée n'écrit qu'une fois » (`./emit.sdd`,
/// amendement 2026-11-26, DSD `events#FR-8`) : sous la cellule posée, `emit_once` rend
/// `true` à la première écriture — le miroir renvoie la ligne par la voie `INSERT …
/// RETURNING` du graphe PostgreSQL — puis `false` au rejeu : le second énoncé reçoit un jeu
/// de résultats vide, la clause `ON CONFLICT (\"dedup_key\") DO NOTHING` neutralise le
/// conflit et `DbErr::RecordNotInserted` est cartographié en `false`, jamais en erreur —
/// c'est le journal des énoncés qui prouve la clause. La clé vide est refusée par `004`
/// **avant écriture** (`Exposes` amendé) : journal vide.
fn une_cle_de_deduplication_rejouee_n_ecrit_qu_une_fois() {
    let ligne = Model {
        id: 7,
        kind: "feeds.entry.created".to_string(),
        scope: "feed/42".to_string(),
        payload: json!({"entry": 7}),
        created_at: chrono::Utc::now(),
        dedup_key: Some("run-finished:k1".to_string()),
    };
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([vec![ligne], Vec::new()])
        .into_connection();
    let premier = block(emit_once(
        &db,
        event("feeds.entry.created", "feed/42", json!({"entry": 7})),
        "run-finished:k1",
    ))
    .expect("la première écriture d'une clé nouvelle doit réussir");
    assert!(premier, "la ligne écrite rend true");
    let rejouee = block(emit_once(
        &db,
        event("feeds.entry.created", "feed/42", json!({"entry": 7})),
        "run-finished:k1",
    ))
    .expect("un conflit de déduplication est un false, jamais une erreur");
    assert!(!rejouee, "la clé rejouée rend false");
    let statements = statements_du_log(db);
    assert_eq!(statements.len(), 2, "deux énoncés sont émis : {statements:?}");
    for sql in &statements {
        assert!(
            sql.contains("ON CONFLICT") && sql.contains("\"dedup_key\"") && sql.contains("DO NOTHING"),
            "l'énoncé porte la clause de conflit sur `dedup_key` : {sql}"
        );
    }
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let echec = block(emit_once(
        &db,
        event("feeds.entry.created", "feed/42", json!({"entry": 7})),
        "",
    ))
    .expect_err("une clé vide doit être refusée avant écriture");
    assert_refus_sans_ecriture(echec, "MRD-EVENTS-004", db, "clé de déduplication vide");
}

// ——— Scénario `./emit.sdd` sur PostgreSQL réel : `MIRYAD_TEST_PG_URL` ———

/// Variable d'environnement portant l'URL PostgreSQL de test (jamais affichée).
const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

fn pg_url() -> Option<String> {
    std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
}

/// Les messages d'échec ne contiennent jamais l'URL (elle porte un mot de passe).
fn scrub_url(text: &str, url: &str) -> String {
    text.replace(url, "<url>")
}

/// Scenario « une transaction annulée ne laisse aucun événement (PostgreSQL) »
/// (`./emit.sdd`) — la propriété est transactionnelle, hors de portée de `MockDatabase` ;
/// elle exige la cellule posée, donc vit dans la séquence de ce processus plutôt qu'en test
/// `#[ignore]` inline : sans `MIRYAD_TEST_PG_URL` la fonction saute avec une trace `stderr`
/// explicite, avec elle le scénario s'exécute vraiment. Le schéma neuf monte par le `Migrator`
/// public de la crate (retouche du lot 1, arbitrée le 2026-11-26 : le DDL nu miroir du `Must`
/// « up pose » de `./migration.sdd` est retiré) — sous la feature `events` de ce binaire,
/// `Migrator::migrations()` assemble `events::migrations()`, dont `m20261124_000002` à sa forme
/// amendée du 2026-11-26 (six colonnes dont `dedup_key`, index `ix_miryad_events_created_at`
/// et index unique `uq_miryad_events_dedup_key`). Le `Migrator` pose aussi
/// `miryad_event_deliveries` et les tables des autres modules — les migrations montent comme
/// toile de fond ; `emit` n'écrit jamais hors de `miryad_events` (`Must not`) et le corps du
/// scénario — transaction de l'émetteur, annulation, comptage à zéro — n'éprouve que la
/// transaction.
fn une_transaction_annulee_ne_laisse_aucun_evenement() {
    let Some(url) = pg_url() else {
        eprintln!(
            "scénario « une transaction annulée ne laisse aucun événement » sauté : \
             {PG_URL_VAR} absente, PostgreSQL réel requis"
        );
        return;
    };
    block(async move {
        let boot = sea_orm::Database::connect(url.as_str())
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "connexion PostgreSQL impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        let maintenant = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duree| duree.as_secs());
        let schema = format!("t_{maintenant:010}_{:08x}", rand::random::<u32>());
        boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "création du schéma de test impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        boot.close().await.unwrap_or_else(|err| {
            panic!(
                "fermeture de l'amorçage impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let mut opts = sea_orm::ConnectOptions::new(url.clone());
        opts.set_schema_search_path(format!("{schema},public"));
        let db = sea_orm::Database::connect(opts).await.unwrap_or_else(|err| {
            panic!(
                "pool sur le schéma de test impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        {
            use sea_orm_migration::MigratorTrait as _;
            miryad_core::migration::Migrator::up(&db, None)
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "le `Migrator` public de la crate ne monte pas le schéma de test : {}",
                        scrub_url(&err.to_string(), &url)
                    )
                });
        }
        // Case V1 (/src/feeds/vector_migration.sdd, suite ici par ../src/events/config.sdd) :
        // le search_path doit porter le schéma neuf PUIS public — sans quoi le type `vector`
        // serait introuvable dès que la liste centrale des migrations créera des colonnes
        // `vector`. La sonde le prouve avant même d'entrer dans le scénario.
        let sonde = db
            .query_one_raw(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT current_schema() AS sch, (to_regtype('vector') IS NOT NULL)::text AS connu"
                    .to_string(),
            ))
            .await
            .expect("la sonde de search_path réussit")
            .expect("la sonde rend une ligne");
        let schema: String = sonde
            .try_get::<String>("", "sch")
            .expect("current_schema() est une chaîne");
        assert!(
            schema.starts_with("t_"),
            "le schéma courant est un schéma de test neuf : {schema}"
        );
        let connu: String = sonde
            .try_get::<String>("", "connu")
            .expect("la sonde to_regtype est une chaîne");
        assert_eq!(
            connu, "true",
            "le type vector se résout dans le search_path : celui-ci doit porter public après le schéma de test"
        );
        let tx = db.begin().await.expect("la transaction de l'émetteur s'ouvre");
        let id = emit(&tx, event("feeds.entry.created", "feed/42", json!({"entry": 7})))
            .await
            .expect("emit réussit dans la transaction de l'émetteur");
        assert!(id >= 1, "l'identifiant de la ligne insérée est rendu : {id}");
        tx.rollback().await.expect("l'annulation réussit");
        let lignes = db
            .query_all_raw(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT COUNT(*) AS n FROM miryad_events".to_string(),
            ))
            .await
            .expect("le comptage réussit");
        let n = match lignes.first() {
            Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
            None => panic!("COUNT rend exactement une ligne"),
        };
        assert_eq!(
            n, 0,
            "une transaction annulée par l'émetteur ne laisse aucun événement"
        );
        let _ = db.close().await;
    });
}
