//! L'émetteur `workflow.run.finished` de la crate (`./run_finished.sdd`).
//!
//! À la fin d'un run de workflow de premier niveau, en succès comme en échec, un événement
//! **unique par run** (DSD `miryad-core/events`, `FR-8`) destiné à la seule personne qui l'a
//! déclenché : la clé de déduplication `run-finished:{run_key}` neutralise tout rejeu, et
//! l'audience [`RunAudience`] ne retient que l'utilisateur dont le `subject` est le `trigger`
//! de la charge utile — personne sinon, et jamais un compte créé (`Must not`). La couture
//! [`emit_run_finished_avec`] et [`emit_run_finished_with_context_avec`] prennent la configuration
//! en paramètre, comme les modules à cellule du crate : leur comportement est une fonction de leurs
//! paramètres seuls, la cellule `OnceLock` de `./config.rs` n'intervient que dans
//! [`emit_run_finished`] et [`emit_run_finished_with_context`].

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;

use super::audience::Audience;
use super::config::EventsConfig;
use super::config::current;
use super::emit::emit_once_avec;
use super::entity::Model as Event;
use super::error::EventsFailure;
use super::model::NewEvent;
use crate::users::user;
use crate::users::user::SYSTEM_SUBJECT;

/// Type d'événement émis à la fin de chaque run de premier niveau (`./run_finished.sdd`,
/// `Exposes`, DSD `events#FR-8`).
pub const RUN_FINISHED_KIND: &str = "workflow.run.finished";

/// La règle d'audience de [`RUN_FINISHED_KIND`] (`./run_finished.sdd`, `Must`) : l'utilisateur
/// dont le `subject` vaut le `trigger` de la charge utile ; personne si le `trigger` est
/// absent, nul, vaut [`SYSTEM_SUBJECT`] ou ne désigne aucun compte. Ne crée jamais
/// d'utilisateur, ne journalise aucune charge utile (`Must not`).
pub(crate) struct RunAudience;

#[async_trait]
impl Audience for RunAudience {
    async fn members(&self, db: &DatabaseConnection, event: &Event) -> Result<Vec<i32>, DbErr> {
        // Le `trigger` de la charge utile : absent ou nul → personne, sans requête.
        let Some(declencheur) = event.payload.get("trigger").and_then(serde_json::Value::as_str) else {
            return Ok(Vec::new());
        };
        // Le `subject` réservé des runs internes ne désigne aucun utilisateur : personne,
        // sans requête — un run de liaison interne n'a pas de déclencheur humain.
        if declencheur == SYSTEM_SUBJECT {
            return Ok(Vec::new());
        }
        // Une simple lecture : un compte trouvé, ou aucun. Jamais de get-or-create
        // (`Must not` de ./run_finished.sdd).
        let compte = user::Entity::find()
            .filter(user::Column::Subject.eq(declencheur))
            .one(db)
            .await?;
        Ok(compte.into_iter().map(|utilisateur| utilisateur.id).collect())
    }
}

/// Émet l'événement de fin de run sous la configuration posée (`./run_finished.sdd`,
/// `Exposes`) : sans configuration posée, `Ok(())` sans écriture, trace `debug` (`Must`) —
/// l'émission des runs est un supplément optionnel du journal, pas une surface obligatoire.
pub(crate) async fn emit_run_finished(
    run_key: &str,
    workflow: Option<&str>,
    succeeded: bool,
    trigger: Option<&str>,
) -> Result<(), EventsFailure> {
    emit_run_finished_with_context(run_key, workflow, succeeded, trigger, None).await
}

/// Émet l'événement sous une configuration en paramètre, sans context (`Exposes` de
/// `./run_finished.sdd`). La charge utile de base et les rejets de validation restent inchangés.
///
/// # Errors
///
/// [`EventsFailure::Db`] seulement : les rejets de validation du journal sont absorbés ici.
// ./run_finished.sdd Exposes : couture de test à configuration en paramètre, sans appelant de production après #148.
#[allow(dead_code)]
pub(crate) async fn emit_run_finished_avec(
    config: Option<&EventsConfig>,
    run_key: &str,
    workflow: Option<&str>,
    succeeded: bool,
    trigger: Option<&str>,
) -> Result<(), EventsFailure> {
    emit_run_finished_with_context_avec(config, run_key, workflow, succeeded, trigger, None).await
}

/// Émet l'événement sous la configuration posée avec un context JSON facultatif
/// (`./run_finished.sdd`, `Exposes` et `Must`) : `Some`, y compris `Value::Null`, ajoute la clé
/// `context`; `None` omet la clé. Le context ne change ni la portée ni l'audience et n'est jamais
/// tracé.
///
/// # Errors
///
/// [`EventsFailure::Db`] seulement : les rejets de validation du journal sont absorbés ici.
pub(crate) async fn emit_run_finished_with_context(
    run_key: &str,
    workflow: Option<&str>,
    succeeded: bool,
    trigger: Option<&str>,
    context: Option<&serde_json::Value>,
) -> Result<(), EventsFailure> {
    emit_run_finished_with_context_avec(current().ok(), run_key, workflow, succeeded, trigger, context).await
}

/// Le corps d'[`emit_run_finished_with_context`], configuration en paramètre (couture interne, même
/// patron que `lancer_pour_evenement` de `/src/triggers/consumer.rs`) : `None` (configuration
/// absente ou non posée) ou configuration sans `with_run_events` → `Ok(())` sans écriture,
/// trace `debug` (`Must`). Sinon, une écriture à la clé `run-finished:{run_key}` (une seule
/// par run, rejeu neutralisé), type [`RUN_FINISHED_KIND`], portée
/// `workflow/{nom}/{succeeded|failed}` et charge utile du `Must` — ni sortie, ni variable,
/// ni message d'erreur du run — par [`emit_once_avec`] : l'unique écriture dédupliquée de la
/// crate (`./emit.sdd`, arbitrage du 2026-11-27), validations (2) à (4) comprises.
///
/// Un rejet de validation (`EventsFailure::Invalid`) est déterministe : `tracing::warn!`
/// (clé du run et code seulement, jamais la charge utile) puis `Ok(())` — l'appelant le
/// retenterait indéfiniment (`Must` de ./`run_finished.sdd`). Un `EventsFailure::Db` est rendu
/// tel quel, pour être retenté.
///
/// # Errors
///
/// [`EventsFailure::Db`] seulement : les rejets de validation du journal sont absorbés ici.
pub(crate) async fn emit_run_finished_with_context_avec(
    config: Option<&EventsConfig>,
    run_key: &str,
    workflow: Option<&str>,
    succeeded: bool,
    trigger: Option<&str>,
    context: Option<&serde_json::Value>,
) -> Result<(), EventsFailure> {
    // La porte du `Must` : pas de configuration, ou configuration sans `with_run_events` →
    // `Ok(())` sans écriture, trace `debug`. Les deux cas se ressemblent, la trace aussi.
    let Some(config) = config else {
        tracing::debug!(run_key, "run finished event emission disabled");
        return Ok(());
    };
    let Some(db) = config.run_db() else {
        tracing::debug!(run_key, "run finished event emission disabled");
        return Ok(());
    };
    let outcome = if succeeded { "succeeded" } else { "failed" };
    let scope = format!("workflow/{}/{outcome}", workflow.unwrap_or("-"));
    // La charge utile de base du `Must` : aucune sortie, aucune variable, aucun message
    // d'erreur du run. Le context est ajouté seulement pour `Some`, y compris `Value::Null`;
    // `None` laisse exactement les quatre champs de base (`Must not` : rien à journaliser).
    let mut payload = serde_json::json!({
        "run_key": run_key,
        "workflow": workflow,
        "outcome": outcome,
        "trigger": trigger,
    });
    if let (Some(context), serde_json::Value::Object(object)) = (context, &mut payload) {
        object.insert("context".to_owned(), (*context).clone());
    }
    let event = NewEvent {
        kind: RUN_FINISHED_KIND.to_owned(),
        scope,
        payload,
    };
    match emit_once_avec(config, db, event, &format!("run-finished:{run_key}")).await {
        // Écrit, ou clé déjà présente (`RecordNotInserted` cartographié `false` par
        // `emit_once_avec`) : dans les deux cas le run a son unique événement.
        Ok(_written) => Ok(()),
        Err(EventsFailure::Invalid(err)) => {
            // Rejet déterministe : le propager priverait le run de son résultat (`Must`).
            // Clé du run et code seulement, jamais la charge utile (`Must not`).
            tracing::warn!(
                run_key,
                code = err.code(),
                "run finished event rejected by validation"
            );
            Ok(())
        }
        Err(failure @ EventsFailure::Db(_)) => Err(failure),
    }
}

#[cfg(test)]
mod tests {
    use super::RUN_FINISHED_KIND;
    use super::RunAudience;
    use super::emit_run_finished_avec;
    use super::emit_run_finished_with_context_avec;
    use crate::events::audience::Audience;
    use crate::events::config::EventKinds;
    use crate::events::config::EventLimits;
    use crate::events::config::EventsConfig;
    use crate::events::entity::Model as Event;
    use crate::events::error::EventsFailure;
    use crate::users::user;
    use crate::users::user::SYSTEM_SUBJECT;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::MockDatabase;
    use sea_orm::Transaction;
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::Mutex;

    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_763_942_400, 0).expect("instant de fixture valide")
    }

    /// Ligne rendue par `MockDatabase` sur la voie `INSERT … RETURNING` du graphe PostgreSQL
    /// (patron de `/tests/events_config.rs`, case 11) : son contenu n'est pas asserté, seul le
    /// journal des énoncés prouve l'écriture.
    fn ligne_mock(cle: &str, scope: &str) -> Event {
        Event {
            id: 7,
            kind: RUN_FINISHED_KIND.to_string(),
            scope: scope.to_string(),
            payload: json!({}),
            created_at: instant_fixe(),
            dedup_key: Some(cle.to_string()),
        }
    }

    /// La configuration à événements de run : `with_run_events` sur un registre neuf, avec la
    /// connexion `MockDatabase` retenue (patron des modules à cellule : la couture reçoit la
    /// configuration en paramètre, la cellule du processus n'est jamais posée ici).
    fn config_runs(db: DatabaseConnection) -> EventsConfig {
        EventsConfig::new(EventKinds::default())
            .with_run_events(db)
            .expect("la configuration à événements de run est licite")
    }

    /// Les énoncés effectivement émis (patron de `src/triggers/consumer.rs`).
    fn enonces(db: DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    /// L'unique énoncé d'écriture d'un scénario, pour assert la charge utile exacte.
    fn une_ecriture(db: DatabaseConnection) -> String {
        let statements = enonces(db);
        assert_eq!(statements.len(), 1, "une seule écriture : {statements:?}");
        statements.into_iter().next().expect("une écriture attendue")
    }

    /// La charge utile sérialisée doit apparaître comme un objet JSON complet, sans champ
    /// supplémentaire (`Scenario` #148).
    fn assert_charge_utile_exacte(sql: &str, attendue: &serde_json::Value) {
        let sérialisée =
            serde_json::to_string(attendue).expect("la charge utile de fixture est sérialisable");
        assert!(
            sql.contains(&sérialisée),
            "la charge utile doit être exactement {sérialisée} : {sql}"
        );
    }

    // ── Capture des traces (patron de `src/triggers/consumer.rs`) ──

    #[derive(Clone, Default)]
    struct TracesCapturees(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl TracesCapturees {
        fn lignes(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().expect("mutex de test").clone()
        }
    }

    struct CoucheCapture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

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
            let _ = write!(&mut self.rendu, "{}={valeur:?}", field.name());
        }
    }

    fn capturer_traces() -> (tracing::subscriber::DefaultGuard, TracesCapturees) {
        use tracing_subscriber::layer::SubscriberExt as _;

        let captured = TracesCapturees::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CoucheCapture(Arc::clone(&captured.0)));
        let garde = crate::test_trace::set_default(subscriber);
        (garde, captured)
    }

    // ── Scénarios ──

    /// Scenario « un run nommé en échec s'émet avec sa portée » : configuration à événements
    /// de run (`with_run_events` sur `MockDatabase`), run `k1` du workflow `deploy` déclenché
    /// par `s-ana`, en échec — une seule écriture, de type `workflow.run.finished`, de portée
    /// `workflow/deploy/failed`, de clé `run-finished:k1` avec sa clause de conflit, à la
    /// charge utile exacte du `Must`.
    #[tokio::test]
    async fn scenario_un_run_nomme_en_echec_se_met_avec_sa_portee() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("run-finished:k1", "workflow/deploy/failed")]])
            .into_connection();
        let config = config_runs(db.clone());
        let rendu = emit_run_finished_avec(Some(&config), "k1", Some("deploy"), false, Some("s-ana")).await;
        rendu.expect("une configuration à événements de run écrit l'événement");
        let statements = enonces(db);
        assert_eq!(statements.len(), 1, "une seule écriture : {statements:?}");
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(sql.starts_with("INSERT INTO \"miryad_events\""), "{sql}");
        assert!(
            sql.contains("'workflow.run.finished'") && sql.contains("'workflow/deploy/failed'"),
            "le type et la portée sont ceux du `Must` : {sql}"
        );
        assert!(
            sql.contains("'run-finished:k1'")
                && sql.contains("ON CONFLICT")
                && sql.contains("\"dedup_key\"")
                && sql.contains("DO NOTHING"),
            "la clé unique du run est écrite avec sa clause de conflit : {sql}"
        );
        assert!(
            sql.contains("\"run_key\":\"k1\"")
                && sql.contains("\"workflow\":\"deploy\"")
                && sql.contains("\"outcome\":\"failed\"")
                && sql.contains("\"trigger\":\"s-ana\""),
            "la charge utile est celle du `Must`, rien d'autre : {sql}"
        );
    }

    /// Scenario « un run sans nom garde une portée » : run réussi sans nom, sans déclencheur —
    /// la portée vaut `workflow/-/succeeded` et la charge utile porte les deux `null`.
    #[tokio::test]
    async fn scenario_un_run_sans_nom_garde_une_portee() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("run-finished:k2", "workflow/-/succeeded")]])
            .into_connection();
        let config = config_runs(db.clone());
        let rendu = emit_run_finished_avec(Some(&config), "k2", None, true, None).await;
        rendu.expect("une configuration à événements de run écrit l'événement");
        let statements = enonces(db);
        assert_eq!(statements.len(), 1, "une seule écriture : {statements:?}");
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(
            sql.contains("'workflow/-/succeeded'"),
            "la portée d'un run sans nom réussi est `workflow/-/succeeded` : {sql}"
        );
        assert!(
            sql.contains("\"run_key\":\"k2\"")
                && sql.contains("\"workflow\":null")
                && sql.contains("\"outcome\":\"succeeded\"")
                && sql.contains("\"trigger\":null"),
            "la charge utile porte les deux `null` du `Must`, rien d'autre : {sql}"
        );
    }

    /// Scenario « sans événements de run, rien ne s'écrit » : une configuration `EventsConfig`
    /// neuve, sans `with_run_events` — `Ok` et rien n'est écrit. La connexion de la base
    /// n'étant atteignable que par `with_run_events` (la couture ne reçoit que la
    /// configuration), la preuve du « journal vide » est structurelle : `run_db()` est `None`
    /// et la trace `debug` du `Must` est émise ; la configuration absente (`None`) suit le
    /// même chemin.
    #[tokio::test]
    async fn scenario_sans_evenements_de_run_rien_ne_s_ecrit() {
        let config = EventsConfig::new(EventKinds::default());
        assert!(
            config.run_db().is_none(),
            "sans `with_run_events`, aucune connexion n'est tenue"
        );
        assert!(
            !config.kinds().contains(RUN_FINISHED_KIND),
            "sans `with_run_events`, le type n'est pas déclaré"
        );
        let (_garde, traces) = capturer_traces();
        emit_run_finished_avec(Some(&config), "k1", Some("deploy"), true, Some("s-ana"))
            .await
            .expect("une configuration sans événements de run rend Ok");
        emit_run_finished_avec(None, "k1", None, true, None)
            .await
            .expect("aucune configuration rend Ok");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::DEBUG && ligne.contains("disabled")),
            "la porte sans écriture est tracée en `debug` : {:?}",
            traces.lignes()
        );
    }

    /// Le `trigger` d'une charge utile de fin de run.
    fn evenement_declencheur(declencheur: &serde_json::Value) -> Event {
        Event {
            id: 1,
            kind: RUN_FINISHED_KIND.to_string(),
            scope: "workflow/deploy/succeeded".to_string(),
            payload: json!({"run_key": "k1", "workflow": "deploy", "outcome": "succeeded", "trigger": declencheur}),
            created_at: instant_fixe(),
            dedup_key: Some("run-finished:k1".to_string()),
        }
    }

    fn utilisateur(id: i32, subject: &str) -> user::Model {
        user::Model {
            id,
            subject: subject.to_string(),
            email: None,
            display_name: None,
            created_at: instant_fixe(),
        }
    }

    /// Scenario « seul le déclencheur est dans l'audience » : les comptes `ana` (`s-ana`,
    /// `id` 11) et `ben` en fixture de lecture ; sur les charges utiles de `trigger` `s-ana`,
    /// `null`, `miryad:system` et `s-inconnu`, `RunAudience::members` rend `[11]` puis trois
    /// listes vides. Le journal prouve qu'**aucun compte n'est créé** : aucune écriture
    /// `INSERT` sur `miryad_users`, deux `SELECT` seulement (le `null` et `miryad:system` ne
    /// consultent personne).
    #[tokio::test]
    async fn scenario_seul_le_declencheur_est_dans_l_audience() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![utilisateur(11, "s-ana")], Vec::<user::Model>::new()])
            .into_connection();
        let rendus = [
            RunAudience
                .members(&db, &evenement_declencheur(&json!("s-ana")))
                .await
                .expect("la lecture d'ana ne rend pas d'erreur"),
            RunAudience
                .members(&db, &evenement_declencheur(&serde_json::Value::Null))
                .await
                .expect("un trigger nul ne consulte personne"),
            RunAudience
                .members(&db, &evenement_declencheur(&json!(SYSTEM_SUBJECT)))
                .await
                .expect("le subject réservé ne consulte personne"),
            RunAudience
                .members(&db, &evenement_declencheur(&json!("s-inconnu")))
                .await
                .expect("un subject inconnu est une lecture vide, pas une erreur"),
        ];
        assert_eq!(rendus[0], vec![11], "ana est la seule destinataire");
        assert!(rendus[1].is_empty(), "trigger nul : personne");
        assert!(rendus[2].is_empty(), "miryad:system : personne");
        assert!(rendus[3].is_empty(), "subject inconnu : personne");
        let statements = enonces(db);
        assert_eq!(
            statements.len(),
            2,
            "deux lectures, aucune autre requête : {statements:?}"
        );
        for sql in &statements {
            assert!(
                !sql.contains("INSERT") && !sql.contains("UPDATE"),
                "aucun compte n'est créé : {sql}"
            );
        }
        let premiere = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("la lecture d'ana est émise"),
        };
        assert!(
            premiere.contains("miryad_users") && premiere.contains("'s-ana'"),
            "la première lecture cherche le subject du déclencheur : {premiere}"
        );
    }

    /// Une ligne `warn` porte la clé du run et le code donnés (couture de la case C2-1,
    /// `Must` : « `tracing::warn!` (clé du run et code seulement) »).
    fn warn_porte_cle_et_code(captured: &TracesCapturees, cle: &str, code: &str) -> String {
        let trouvee = captured.lignes().into_iter().find(|(niveau, ligne)| {
            *niveau == tracing::Level::WARN && ligne.contains(cle) && ligne.contains(code)
        });
        match trouvee {
            Some((_, ligne)) => ligne,
            None => panic!(
                "un avertissement doit porter la clé du run {cle:?} et le code {code:?} : {:?}",
                captured.lignes()
            ),
        }
    }

    /// L'avertissement ne porte pas la charge utile : aucune de ses clés, aucun de ses
    /// délimiteurs JSON (`Must not` : « Journaliser la charge utile »).
    fn avertissement_sans_charge_utile(ligne: &str) {
        assert!(
            !ligne.contains("outcome") && !ligne.contains('{') && !ligne.contains('}'),
            "l'avertissement ne doit pas porter la charge utile : {ligne}"
        );
    }

    /// Scenario « un rejet de validation ne bloque pas le run » (case C2-1) : dans la
    /// configuration à événements de run, successivement (a) une borne `max_payload_bytes` de
    /// 16 — la charge utile du `Must` déborde, `003` ; (b) un `workflow` de 300 octets — la
    /// portée dépasse les 255 octets de `validate_scope`, `004` ; (c) une `run_key` de 250
    /// octets — la clé `run-finished:…` fait 263 octets, plus de 255, `004`. À chaque fois
    /// `Ok(())`, **aucune écriture**, et un `warn` porte la clé du run et le code, sans la
    /// charge utile.
    #[tokio::test]
    async fn scenario_un_rejet_de_validation_ne_bloque_pas_le_run() {
        let (_garde, traces) = capturer_traces();

        // (a) borne `max_payload_bytes` à 16 : `PayloadInvalid` (`003`), portée et clé licites.
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let config = config_runs(db.clone()).with_limits(EventLimits {
            max_payload_bytes: 16,
            ..EventLimits::default()
        });
        let rendu = emit_run_finished_avec(
            Some(&config),
            "k-trop-grosse",
            Some("deploy"),
            true,
            Some("s-ana"),
        )
        .await;
        rendu.expect("(a) un rejet de validation ne bloque pas le run : `Ok(())` attendu");
        drop(config);
        let statements = enonces(db);
        assert!(
            statements.is_empty(),
            "(a) aucune écriture sur un rejet : {statements:?}"
        );
        avertissement_sans_charge_utile(&warn_porte_cle_et_code(
            &traces,
            "k-trop-grosse",
            "MRD-EVENTS-003",
        ));

        // (b) `workflow` de 300 octets : la portée franchit `SCOPE_MAX_BYTES` → `004`.
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let config = config_runs(db.clone());
        let workflow_long = "w".repeat(300);
        let rendu =
            emit_run_finished_avec(Some(&config), "k-workflow-long", Some(&workflow_long), true, None).await;
        rendu.expect("(b) un rejet de validation ne bloque pas le run : `Ok(())` attendu");
        drop(config);
        let statements = enonces(db);
        assert!(
            statements.is_empty(),
            "(b) aucune écriture sur un rejet : {statements:?}"
        );
        let ligne = warn_porte_cle_et_code(&traces, "k-workflow-long", "MRD-EVENTS-004");
        avertissement_sans_charge_utile(ligne.as_str());
        assert!(
            !ligne.contains(&workflow_long),
            "la portée rejetée n'est pas journalisée : {ligne}"
        );

        // (c) `run_key` de 250 octets : la clé de déduplication fait 263 octets → `004`.
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let config = config_runs(db.clone());
        let run_key_long = "r".repeat(250);
        let rendu =
            emit_run_finished_avec(Some(&config), &run_key_long, Some("deploy"), false, Some("s-ana")).await;
        rendu.expect("(c) un rejet de validation ne bloque pas le run : `Ok(())` attendu");
        drop(config);
        let statements = enonces(db);
        assert!(
            statements.is_empty(),
            "(c) aucune écriture sur un rejet : {statements:?}"
        );
        avertissement_sans_charge_utile(&warn_porte_cle_et_code(&traces, &run_key_long, "MRD-EVENTS-004"));
    }

    /// Scenario « une panne de base est rendue » (case C2-1) : `MockDatabase` dont l'écriture
    /// `INSERT … RETURNING` échoue — la couture rend `EventsFailure::Db` tel quel, pour être
    /// retentée par l'appelant (`Must`), sans le convertir en `Ok` ni le recoder.
    #[tokio::test]
    async fn scenario_une_panne_de_base_est_rendue() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors([DbErr::Custom("écriture du journal simulée en échec".to_string())])
            .into_connection();
        let config = config_runs(db.clone());
        let rendu =
            emit_run_finished_avec(Some(&config), "k-panne", Some("deploy"), true, Some("s-ana")).await;
        match rendu {
            Err(EventsFailure::Db(_)) => {}
            other => {
                panic!("une panne d'écriture doit être rendue par `EventsFailure::Db`, rendu : {other:?}")
            }
        }
    }

    /// Scenario « le context JSON est ajouté à la charge utile (issue #148) » : la couture à
    /// configuration en paramètre reçoit `Some({"project": "p1"})`; les quatre champs de base
    /// et le context forment l'objet JSON exact, sans autre champ.
    #[tokio::test]
    async fn scenario_le_context_json_est_ajoute_a_la_charge_utile() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("run-finished:k1", "workflow/deploy/succeeded")]])
            .into_connection();
        let config = config_runs(db.clone());
        let context = json!({"project": "p1"});
        let rendu = emit_run_finished_with_context_avec(
            Some(&config),
            "k1",
            Some("deploy"),
            true,
            Some("s-ana"),
            Some(&context),
        )
        .await;
        rendu.expect("le context JSON doit être accepté par l'émission");
        let sql = une_ecriture(db);
        assert_charge_utile_exacte(
            &sql,
            &json!({
                "run_key": "k1",
                "workflow": "deploy",
                "outcome": "succeeded",
                "trigger": "s-ana",
                "context": {"project": "p1"},
            }),
        );
        assert!(
            sql.contains("'workflow/deploy/succeeded'"),
            "le context ne change pas la portée : {sql}"
        );
    }

    /// Scenario « l'absence de context omet la clé (issue #148) » : `None` conserve exactement
    /// les quatre champs de base et n'introduit aucune clé `context`.
    #[tokio::test]
    async fn scenario_l_absence_de_context_omet_la_cle() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("run-finished:k2", "workflow/deploy/succeeded")]])
            .into_connection();
        let config = config_runs(db.clone());
        let rendu = emit_run_finished_with_context_avec(
            Some(&config),
            "k2",
            Some("deploy"),
            true,
            Some("s-ana"),
            None,
        )
        .await;
        rendu.expect("l'absence de context doit être acceptée par l'émission");
        let sql = une_ecriture(db);
        assert_charge_utile_exacte(
            &sql,
            &json!({
                "run_key": "k2",
                "workflow": "deploy",
                "outcome": "succeeded",
                "trigger": "s-ana",
            }),
        );
        assert!(!sql.contains("\"context\""), "None omet la clé context : {sql}");
    }

    /// Scenario « un context JSON null est distingué de l'absence (issue #148) » : `Some(null)`
    /// ajoute la clé `context` avec la valeur JSON `null`, contrairement à `None`.
    #[tokio::test]
    async fn scenario_un_context_json_null_est_distingue_de_l_absence() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("run-finished:k3", "workflow/deploy/succeeded")]])
            .into_connection();
        let config = config_runs(db.clone());
        let context = serde_json::Value::Null;
        let rendu = emit_run_finished_with_context_avec(
            Some(&config),
            "k3",
            Some("deploy"),
            true,
            Some("s-ana"),
            Some(&context),
        )
        .await;
        rendu.expect("un context JSON null doit être accepté par l'émission");
        let sql = une_ecriture(db);
        assert_charge_utile_exacte(
            &sql,
            &json!({
                "run_key": "k3",
                "workflow": "deploy",
                "outcome": "succeeded",
                "trigger": "s-ana",
                "context": serde_json::Value::Null,
            }),
        );
        assert!(
            sql.contains("\"context\":null"),
            "Some(Value::Null) doit être écrit comme `\"context\":null` : {sql}"
        );
    }
}
