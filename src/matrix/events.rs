//! Pont d'un message Matrix entrant vers le journal d'événements (`src/matrix/events.sdd`).
//!
//! DSD `miryad-core/matrix` (`FR-14` à `FR-16`) et `miryad-core/events` (`FR-1`, `FR-4`, `FR-6`) :
//! un message remis par `run_sync` (`./sync.sdd`, `FR-7`) devient un événement
//! `matrix.message.received` du journal — portée `matrix/{room_id}`, clé de déduplication
//! `matrix:{event_id}` — pour qu'un hôte événementiel déclenche un workflow par une liaison de
//! `triggers` et réponde par le kind `matrix_send`.
//!
//! **Aucune logique de conversation** : le pont ne lit pas le texte, ne résout aucun compte
//! Matrix en utilisateur miryad (`matrix#OI-5` : la règle de l'hôte [`MatrixAudienceRule`] seule
//! décide) et ne décide rien. Compilé seulement sous les features `matrix` **et** `events`
//! (déclaration dans `./mod.rs`) ; sans l'une des deux, le module n'existe pas. La charge utile
//! ne porte que des références, jamais le contenu d'un message par défaut (`events#FR-4`) : le
//! corps n'entre que sur option de l'hôte ([`MatrixEventsBridge::with_body`]),
//! tronqué à [`MATRIX_BODY_MAX_BYTES`] à la frontière d'un caractère.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;

use crate::events::audience::Audience;
use crate::events::config::EventKinds;
use crate::events::config::EventsConfig;
use crate::events::config::current;
use crate::events::emit::emit_once_avec;
use crate::events::entity::Model as Event;
use crate::events::error::EventsError;
use crate::events::error::EventsFailure;
use crate::events::model::NewEvent;
use crate::matrix::sync::MatrixEventHandler;
use crate::matrix::sync::MatrixMessage;

/// Type d'événement du pont (`src/matrix/events.sdd`, `Exposes`, DSD `matrix#FR-14`).
pub const MATRIX_MESSAGE_KIND: &str = "matrix.message.received";

/// Borne du corps porté par la charge utile sur option, en octets, coupe à la frontière d'un
/// caractère (`src/matrix/events.sdd`, `Exposes`).
pub const MATRIX_BODY_MAX_BYTES: usize = 4096;

/// Règle d'audience fournie par l'hôte au montage du pont (`src/matrix/events.sdd`, `Exposes`,
/// DSD `matrix#FR-16`) : les identifiants `miryad_users.id` qui peuvent déclencher une liaison
/// sur ce message, sous les droits courants. La crate n'associe jamais un compte Matrix à un
/// utilisateur miryad (`matrix#OI-5`) : seule cette règle décide.
#[async_trait]
pub trait MatrixAudienceRule: Send + Sync + 'static {
    /// Les identifiants des utilisateurs qui peuvent déclencher une liaison sur le message
    /// (`room_id`, `sender`), sous les droits courants.
    ///
    /// # Errors
    ///
    /// Tout `sea_orm::DbErr` rencontré, propagé nu.
    async fn members(&self, db: &DatabaseConnection, room_id: &str, sender: &str) -> Result<Vec<i32>, DbErr>;
}

/// Adaptateur privé : l'audience du type [`MATRIX_MESSAGE_KIND`] (`src/matrix/events.sdd`,
/// `Must`) — lit `room_id` et `sender` de la charge utile de l'événement et rend ce que rend la
/// règle ; une charge utile sans l'une des deux clés textuelles rend une liste vide, sans
/// appeler la règle ; le `DbErr` de la règle traverse nu.
struct MatrixAudience {
    rule: Arc<dyn MatrixAudienceRule>,
}

#[async_trait]
impl Audience for MatrixAudience {
    async fn members(&self, db: &DatabaseConnection, event: &Event) -> Result<Vec<i32>, DbErr> {
        // La charge utile ne porte que des références : une clé `room_id` ou `sender` absente
        // (ou non textuelle) rend personne, sans appeler la règle (`Must`). Le `DbErr` de la
        // règle traverse nu.
        let Some(room_id) = event.payload.get("room_id").and_then(serde_json::Value::as_str) else {
            return Ok(Vec::new());
        };
        let Some(sender) = event.payload.get("sender").and_then(serde_json::Value::as_str) else {
            return Ok(Vec::new());
        };
        self.rule.members(db, room_id, sender).await
    }
}

/// Déclare [`MATRIX_MESSAGE_KIND`] avec la description `matrix message received`
/// (`src/matrix/events.sdd`, `Exposes`) : avec une règle, par `register_with_audience` (l'audience
/// du type est celle de la règle) ; sans règle, par `register` : le type n'a pour audience
/// personne (`events#FR-6`).
///
/// # Errors
///
/// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si le type est déjà déclaré.
pub fn register_matrix_kind(
    kinds: &mut EventKinds,
    rule: Option<Arc<dyn MatrixAudienceRule>>,
) -> Result<(), EventsError> {
    match rule {
        Some(rule) => kinds.register_with_audience(
            MATRIX_MESSAGE_KIND,
            "matrix message received",
            Arc::new(MatrixAudience { rule }) as Arc<dyn Audience>,
        ),
        // Sans règle : `register` — le type n'a pour audience personne (`events#FR-6`).
        None => kinds.register(MATRIX_MESSAGE_KIND, "matrix message received"),
    }
}

/// Écrit l'événement du message sous la configuration donnée (`src/matrix/events.sdd`, `Exposes`)
/// — couture sans cellule globale (même protocole que `emit_run_finished`) ;
/// [`MatrixEventsBridge::on_message`](crate::matrix::events::MatrixEventsBridge) est la lecture de
/// `current()` suivie de cet appel.
///
/// Sans configuration (`None`), ou si [`MATRIX_MESSAGE_KIND`] n'est pas déclaré, rien n'est
/// écrit : `Ok(())` et trace `debug` (`Must`). Sinon, une seule écriture par
/// [`emit_once_avec`](crate::events::emit), type [`MATRIX_MESSAGE_KIND`], portée
/// `matrix/{room_id}`, clé de déduplication `matrix:{event_id}` et charge utile des références
/// seules (`Must`) ; une clé déjà vue (`false`) est un succès — rejeu après bascule de bail ou
/// reprise du sync (`./sync.sdd`, contrainte 2). Un rejet de validation (`003`, `004`) est
/// déterministe : `tracing::warn!` (identifiant d'événement et code seulement, jamais le corps
/// ni l'expéditeur) puis `Ok(())`, comme `run_finished.sdd`.
///
/// # Errors
///
/// [`EventsFailure::Db`] seulement : les rejets de validation du journal sont absorbés ici.
pub(crate) async fn publish_message(
    config: Option<&EventsConfig>,
    db: &DatabaseConnection,
    message: &MatrixMessage,
    with_body: bool,
) -> Result<(), EventsFailure> {
    // La porte du `Must` : pas de configuration, ou type non déclaré → `Ok(())` sans écriture,
    // trace `debug` — l'émission du pont est un supplément optionnel du journal.
    let Some(config) = config else {
        tracing::debug!(
            event_id = %message.event_id,
            "matrix event bridge disabled"
        );
        return Ok(());
    };
    if !config.kinds().contains(MATRIX_MESSAGE_KIND) {
        tracing::debug!(
            event_id = %message.event_id,
            "matrix.message.received is not declared"
        );
        return Ok(());
    }
    let event = NewEvent {
        kind: MATRIX_MESSAGE_KIND.to_owned(),
        scope: format!("matrix/{}", message.room_id),
        payload: charge_utilite(message, with_body),
    };
    match emit_once_avec(config, db, event, &format!("matrix:{}", message.event_id)).await {
        // Écrit, ou clé déjà présente (`RecordNotInserted` cartographié `false` par
        // `emit_once_avec`) : dans les deux cas le message a son unique événement.
        Ok(_written) => Ok(()),
        Err(EventsFailure::Invalid(err)) => {
            // Rejet déterministe : `003` (charge utile trop grosse pour la borne de l'hôte),
            // `004` (portée ou clé de plus de 255 octets). Identifiant d'événement et code
            // seulement, jamais le corps ni l'expéditeur (`Must`).
            tracing::warn!(
                event_id = %message.event_id,
                code = err.code(),
                "matrix event rejected by validation"
            );
            Ok(())
        }
        Err(failure @ EventsFailure::Db(_)) => Err(failure),
    }
}

/// Tronque `body` à [`MATRIX_BODY_MAX_BYTES`] octets, en reculant à la frontière de caractère
/// précédente (`Must`) ; rend le corps gardé et si la coupe a été nécessaire.
fn tronquer_corps(body: &str) -> (String, bool) {
    if body.len() <= MATRIX_BODY_MAX_BYTES {
        return (body.to_string(), false);
    }
    // Un caractère UTF-8 fait au plus 4 octets : la boucle recule d'au plus 3 octets.
    let mut end = MATRIX_BODY_MAX_BYTES;
    while !body.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    match body.get(..end) {
        Some(coupe) => (coupe.to_string(), true),
        None => (String::new(), true),
    }
}

/// La charge utile de l'événement (`Must`) : que des références, jamais le contenu d'un message
/// par défaut (`events#FR-4`, `matrix#FR-15`) ; le corps n'entre que sur `with_body`, tronqué à
/// la frontière d'un caractère, avec son drapeau de troncature. `formatted_body` n'y figure
/// jamais.
fn charge_utilite(message: &MatrixMessage, with_body: bool) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert("room_id".to_string(), serde_json::json!(message.room_id));
    payload.insert("event_id".to_string(), serde_json::json!(message.event_id));
    payload.insert("sender".to_string(), serde_json::json!(message.sender));
    payload.insert("msgtype".to_string(), serde_json::json!(message.msgtype));
    payload.insert("thread_root".to_string(), serde_json::json!(message.thread_root));
    payload.insert("in_reply_to".to_string(), serde_json::json!(message.in_reply_to));
    payload.insert("encrypted".to_string(), serde_json::json!(message.encrypted));
    payload.insert(
        "timestamp_ms".to_string(),
        serde_json::json!(message.timestamp_ms),
    );
    if with_body {
        let (body, tronque) = tronquer_corps(&message.body);
        payload.insert("body".to_string(), serde_json::json!(body));
        payload.insert("body_truncated".to_string(), serde_json::json!(tronque));
    }
    serde_json::Value::Object(payload)
}

/// Le pont passé à `run_sync` (`src/matrix/events.sdd`, `Exposes`) : écrit l'événement puis rend
/// la main au handler suivant s'il y en a un.
#[derive(Clone)]
pub struct MatrixEventsBridge {
    db: DatabaseConnection,
    with_body: bool,
    next: Option<Arc<dyn MatrixEventHandler>>,
}

impl MatrixEventsBridge {
    /// Le pont sur la connexion `db` (`src/matrix/events.sdd`, `Exposes`).
    #[must_use]
    pub fn new(db: DatabaseConnection) -> Self {
        Self {
            db,
            with_body: false,
            next: None,
        }
    }

    /// Ajoute le corps à la charge utile (`src/matrix/events.sdd`, `Must`) : le corps est tronqué
    /// à [`MATRIX_BODY_MAX_BYTES`] octets, à la frontière d'un caractère.
    #[must_use]
    pub fn with_body(self) -> Self {
        Self {
            with_body: true,
            ..self
        }
    }

    /// Le handler appelé ensuite avec le même message (`src/matrix/events.sdd`, `Exposes`) :
    /// appelé dans tous les cas, y compris quand l'événement n'a pas été écrit (`Must`).
    #[must_use]
    pub fn with_next(self, next: Arc<dyn MatrixEventHandler>) -> Self {
        Self {
            next: Some(next),
            ..self
        }
    }
}

#[allow(clippy::missing_fields_in_debug)] // src/matrix/events.sdd Exposes : Debug manuel — `with_body` et la présence d'un handler suivant seulement, jamais la connexion ni le handler.
impl fmt::Debug for MatrixEventsBridge {
    /// `with_body` et la présence d'un handler suivant seulement (`Exposes`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MatrixEventsBridge")
            .field("with_body", &self.with_body)
            .field("has_next", &self.next.is_some())
            .finish()
    }
}

#[async_trait]
impl MatrixEventHandler for MatrixEventsBridge {
    async fn on_message(&self, message: MatrixMessage) {
        // La lecture de `current()` suivie de `publish_message` (`Exposes`). Le trait n'a pas
        // d'erreur : une panne de base est tracée (`error`, salle et `event_id`) **sans** arrêter
        // le traitement — le message n'est pas rattrapé par le sync (`./sync.sdd`, contrainte 2 :
        // au plus une remise, sans rattrapage) ; le handler suivant reçoit le message dans tous
        // les cas, y compris quand l'événement n'a pas été écrit (`Must`).
        let config = current().ok();
        if publish_message(config, &self.db, &message, self.with_body)
            .await
            .is_err()
        {
            tracing::error!(
                room_id = %message.room_id,
                event_id = %message.event_id,
                "matrix event write failed; processing continues"
            );
        }
        if let Some(next) = &self.next {
            next.on_message(message).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::MATRIX_BODY_MAX_BYTES;
    use super::MATRIX_MESSAGE_KIND;
    use super::MatrixAudienceRule;
    use super::MatrixEventsBridge;
    use super::publish_message;
    use super::register_matrix_kind;
    use crate::events::audience::audience_of;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use crate::events::config::configure;
    use crate::events::entity::Column as EventColumn;
    use crate::events::entity::Entity as EventEntity;
    use crate::events::entity::Model as Event;
    use crate::events::error::EventsError;
    use crate::matrix::sync::MatrixEventHandler;
    use crate::matrix::sync::MatrixMessage;
    use async_trait::async_trait;
    use sea_orm::ColumnTrait;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::EntityTrait;
    use sea_orm::MockDatabase;
    use sea_orm::QueryFilter;
    use sea_orm::Transaction;
    use serde_json::Value;
    use serde_json::json;
    use std::process::Command;
    use std::process::Output;
    use std::sync::Arc;
    use std::sync::Mutex;

    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_763_942_400, 0).expect("instant de fixture valide")
    }

    /// Ligne rendue par `MockDatabase` sur la voie `INSERT … RETURNING` du graphe PostgreSQL
    /// (patron de `src/events/run_finished.rs`) : son contenu n'est pas asserté, seul le journal
    /// des énoncés prouve l'écriture.
    fn ligne_mock(cle: &str, scope: &str) -> Event {
        Event {
            id: 7,
            kind: MATRIX_MESSAGE_KIND.to_string(),
            scope: scope.to_string(),
            payload: json!({}),
            created_at: instant_fixe(),
            dedup_key: Some(cle.to_string()),
        }
    }

    /// Le message du `Scenario` de référence : `$e1` de la salle `!r:hs` de `@ana:hs`, `m.text`,
    /// sans fil, horodatage 1 700 000 000 000.
    fn message_fixture(event_id: &str) -> MatrixMessage {
        MatrixMessage {
            room_id: "!r:hs".to_string(),
            event_id: event_id.to_string(),
            sender: "@ana:hs".to_string(),
            body: "salut".to_string(),
            formatted_body: Some("<b>salut</b>".to_string()),
            msgtype: "m.text".to_string(),
            timestamp_ms: 1_700_000_000_000,
            encrypted: false,
            thread_root: None,
            in_reply_to: None,
        }
    }

    /// Une configuration déclarant [`MATRIX_MESSAGE_KIND`] (sans règle d'audience : les
    /// scénarios de charge utile n'en dépendent pas).
    fn config_declaree() -> EventsConfig {
        let mut kinds = EventKinds::default();
        register_matrix_kind(&mut kinds, None).expect("la première déclaration sur un registre neuf réussit");
        EventsConfig::new(kinds)
    }

    /// Les énoncés effectivement émis (patron de `src/events/run_finished.rs`).
    fn enonces(db: DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    /// Un événement du journal de type [`MATRIX_MESSAGE_KIND`], pour les lectures d'audience.
    fn evenement_matriciel(payload: Value) -> Event {
        Event {
            id: 1,
            kind: MATRIX_MESSAGE_KIND.to_string(),
            scope: "matrix/!r:hs".to_string(),
            payload,
            created_at: instant_fixe(),
            dedup_key: Some("matrix:$e1".to_string()),
        }
    }

    // ── Capture des traces (patron de `src/events/run_finished.rs`) ──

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

    // ── Processus fils dédiés (patron de `src/events/dispatch.rs`, case 14) ──
    //
    // `on_message` lit la cellule `OnceLock` de `../events/config.rs`, une par processus ; les
    // deux scénarios qui la posent se rejouent donc dans un processus fils dédié, filtré sur
    // lui-même — la cellule du processus de test de la libraire ne doit jamais être posée (les
    // tests de `../events/config.rs` et `../events/emit.rs` l'exigent vide).

    const MODE: &str = "MRD_TEST_MATRIX_EVENTS_MODE";
    const MODE_PANNE: &str = "panne_de_base";
    const MODE_ECRIT: &str = "suivant_recit_meme_ecrit";

    fn mode() -> Option<String> {
        std::env::var(MODE).ok()
    }

    fn relance(mode_valeur: &str, nom_test: &str) -> Output {
        let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
        Command::new(exe)
            .arg(nom_test)
            .env(MODE, mode_valeur)
            .output()
            .expect("relance du binaire de test impossible")
    }

    fn fils_vert(sortie: &Output, quoi: &str) {
        let stdout = String::from_utf8_lossy(&sortie.stdout);
        let stderr = String::from_utf8_lossy(&sortie.stderr);
        assert!(
            sortie.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{quoi} : fils en échec, statut {:?}, stdout :\n{stdout}\nstderr :\n{stderr}",
            sortie.status.code(),
        );
    }

    /// Attendre un futur dans un courant synchrone dédié (corps de processus fils).
    fn block<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime de test pour le corps du processus fils")
            .block_on(future)
    }

    /// Handler suivant témoin : enregistre l'`event_id` de chaque message reçu.
    #[derive(Default)]
    struct SuivantTemoignage {
        recus: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl MatrixEventHandler for SuivantTemoignage {
        async fn on_message(&self, message: MatrixMessage) {
            self.recus.lock().expect("mutex de test").push(message.event_id);
        }
    }

    impl SuivantTemoignage {
        fn recus(&self) -> Vec<String> {
            self.recus.lock().expect("mutex de test").clone()
        }
    }

    /// Règle d'hôte des scénarios d'audience : `[7]` pour (`!r:hs`, `@ana:hs`), `[]` sinon ;
    /// compte ses appels (preuve « la règle n'est pas appelée »).
    #[derive(Default)]
    struct RegleHote {
        appels: Mutex<usize>,
    }

    #[async_trait]
    impl MatrixAudienceRule for RegleHote {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            room_id: &str,
            sender: &str,
        ) -> Result<Vec<i32>, DbErr> {
            *self.appels.lock().expect("mutex de test") += 1;
            if room_id == "!r:hs" && sender == "@ana:hs" {
                return Ok(vec![7]);
            }
            Ok(Vec::new())
        }
    }

    // ── Scénarios ──

    /// Scenario « un message écrit un événement de références avec sa portée et sa clé » : une
    /// configuration qui déclare [`MATRIX_MESSAGE_KIND`], le message `$e1` de `!r:hs` de
    /// `@ana:hs`, `m.text`, sans fil — une seule écriture, de type `matrix.message.received`, de
    /// portée `matrix/!r:hs`, de clé `matrix:$e1`, à la charge utile des huit clés du `Must`
    /// (`thread_root` et `in_reply_to` à `null`) et aucune clé `body`.
    #[tokio::test]
    async fn scenario_un_message_ecrit_un_evenement_de_references() {
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("matrix:$e1", "matrix/!r:hs")]])
            .into_connection();
        let config = config_declaree();
        let message = message_fixture("$e1");
        publish_message(Some(&config), &db, &message, false)
            .await
            .expect("une configuration déclarée écrit l'événement");
        let statements = enonces(db);
        assert_eq!(statements.len(), 1, "une seule écriture : {statements:?}");
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(sql.starts_with("INSERT INTO \"miryad_events\""), "{sql}");
        assert!(
            sql.contains("'matrix.message.received'") && sql.contains("'matrix/!r:hs'"),
            "le type et la portée sont ceux du `Must` : {sql}"
        );
        assert!(
            sql.contains("'matrix:$e1'") && sql.contains("ON CONFLICT") && sql.contains("DO NOTHING"),
            "la clé de déduplication est écrite avec sa clause de conflit : {sql}"
        );
        for cle in [
            "room_id",
            "event_id",
            "sender",
            "msgtype",
            "thread_root",
            "in_reply_to",
            "encrypted",
            "timestamp_ms",
        ] {
            assert!(sql.contains(cle), "la charge utile porte la clé {cle} : {sql}");
        }
        assert!(
            sql.contains("\"thread_root\":null") && sql.contains("\"in_reply_to\":null"),
            "un message à plat porte les deux `null` du `Must` : {sql}"
        );
        assert!(
            sql.contains("\"room_id\":\"!r:hs\"")
                && sql.contains("\"event_id\":\"$e1\"")
                && sql.contains("\"sender\":\"@ana:hs\"")
                && sql.contains("\"msgtype\":\"m.text\"")
                && sql.contains("\"encrypted\":false")
                && sql.contains("\"timestamp_ms\":1700000000000"),
            "les références sont celles du message : {sql}"
        );
        assert!(
            !sql.contains("body"),
            "sans `with_body`, aucune clé `body` : {sql}"
        );
    }

    /// Scenario « le corps n'entre que sur option, tronqué à la frontière d'un caractère » : un
    /// corps de 5 000 octets dont le 4 096ᵉ octet coupe un caractère de plusieurs octets,
    /// `with_body` — `body` au plus 4 096 octets sur une frontière valide, `body_truncated` vrai,
    /// `formatted_body` absent.
    #[tokio::test]
    async fn scenario_le_corps_ne_rentre_que_sur_option_tronque() {
        assert_eq!(MATRIX_BODY_MAX_BYTES, 4_096, "la borne est celle de l'`Exposes`");
        // 5 000 octets : 4 095 × 'a', puis 'é' (2 octets, dont le second est l'octet 4 096),
        // puis le padding — la coupe à 4 096 octets tombe au milieu de 'é'.
        let corps = format!("{}é{}", "a".repeat(4_095), "x".repeat(5_000 - 4_097));
        assert_eq!(corps.len(), 5_000, "la fixture fait 5 000 octets");
        let mut message = message_fixture("$e-tronc");
        message.body = corps.clone();
        message.formatted_body = Some("<b>le corps</b>".to_string());
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("matrix:$e-tronc", "matrix/!r:hs")]])
            .into_connection();
        let config = config_declaree();
        publish_message(Some(&config), &db, &message, true)
            .await
            .expect("l'écriture passe");
        let statements = enonces(db);
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        // La frontière valide ≤ 4 096 est l'octet 4 095 : 'é' est exclu intégralement.
        assert!(
            sql.contains(&format!("\"body\":\"{}\"", "a".repeat(4_095))),
            "le corps est tronqué à la frontière d'un caractère : {sql}"
        );
        assert!(
            sql.contains("\"body_truncated\":true"),
            "la troncature est signalée : {sql}"
        );
        assert!(
            !sql.contains("formatted_body") && !sql.contains("<b>le corps</b>"),
            "`formatted_body` n'y figure jamais : {sql}"
        );
    }

    /// Scenario « un corps court n'est pas marqué tronqué » : un message de 20 octets et
    /// `with_body` — `body` est le corps entier, `body_truncated` faux.
    #[tokio::test]
    async fn scenario_un_corps_court_n_est_pas_marque_tronque() {
        let mut message = message_fixture("$e-cour");
        message.body = "y".repeat(20);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("matrix:$e-cour", "matrix/!r:hs")]])
            .into_connection();
        let config = config_declaree();
        publish_message(Some(&config), &db, &message, true)
            .await
            .expect("l'écriture passe");
        let statements = enonces(db);
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(
            sql.contains(&format!("\"body\":\"{}\"", "y".repeat(20))),
            "le corps entier entre dans la charge utile : {sql}"
        );
        assert!(
            sql.contains("\"body_truncated\":false"),
            "un corps court n'est pas marqué tronqué : {sql}"
        );
    }

    /// Scenario « un message de fil porte sa racine et sa cible » : `thread_root = "$root"` et
    /// `in_reply_to = "$prev"` — la charge utile porte ces deux identifiants.
    #[tokio::test]
    async fn scenario_un_message_de_fil_porte_sa_racine_et_sa_cible() {
        let mut message = message_fixture("$e-fil");
        message.thread_root = Some("$root".to_string());
        message.in_reply_to = Some("$prev".to_string());
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("matrix:$e-fil", "matrix/!r:hs")]])
            .into_connection();
        let config = config_declaree();
        publish_message(Some(&config), &db, &message, false)
            .await
            .expect("l'écriture passe");
        let statements = enonces(db);
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(
            sql.contains("\"thread_root\":\"$root\"") && sql.contains("\"in_reply_to\":\"$prev\""),
            "la charge utile porte la racine et la cible du fil : {sql}"
        );
    }

    /// Scenario « un message rejoué n'écrit pas deux événements » (banc PostgreSQL réel,
    /// `MIRYAD_TEST_PG_URL`) : bascule de bail — le même message remis deux fois ; une seule
    /// ligne existe pour la clé `matrix:$e1` et les deux appels rendent `Ok(())`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn scenario_un_message_rejoue_n_ecrit_pas_deux_evenements() {
        let db = crate::test_pg::test_db().await;
        let config = config_declaree();
        let message = message_fixture("$e1");
        publish_message(Some(&config), &db, &message, false)
            .await
            .expect("la première remise écrit l'événement");
        publish_message(Some(&config), &db, &message, false)
            .await
            .expect("le rejeu est absorbé par la clé : Ok(())");
        let lignes = EventEntity::find()
            .filter(EventColumn::DedupKey.eq("matrix:$e1"))
            .all(&db)
            .await
            .expect("la lecture du journal réussit");
        assert_eq!(lignes.len(), 1, "une seule ligne pour la clé matrix:$e1");
    }

    /// Scenario « sans configuration ou sans type déclaré, rien n'est écrit » : aucune
    /// configuration (`None`), puis une configuration qui ne déclare pas
    /// [`MATRIX_MESSAGE_KIND`] — `Ok(())` dans les deux cas et aucune écriture.
    #[tokio::test]
    async fn scenario_sans_configuration_ou_sans_type_rien_n_est_ecrit() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let message = message_fixture("$e1");
        publish_message(None, &db, &message, false)
            .await
            .expect("sans configuration, Ok(())");
        let config_sans_type = EventsConfig::new(EventKinds::default());
        publish_message(Some(&config_sans_type), &db, &message, false)
            .await
            .expect("sans type déclaré, Ok(())");
        let statements = enonces(db);
        assert!(statements.is_empty(), "rien n'est écrit : {statements:?}");
    }

    /// Scenario « une portée trop longue est absorbée » : un `room_id` de 255 octets (la portée
    /// `matrix/{room_id}` dépasse 255) — `Ok(())`, rien d'écrit, une trace `warn` qui ne
    /// contient ni le corps ni l'expéditeur.
    #[tokio::test]
    async fn scenario_une_portee_trop_longue_est_absorbee() {
        let (_garde, traces) = capturer_traces();
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let config = config_declaree();
        let mut message = message_fixture("$e-long");
        message.room_id = "r".repeat(255);
        message.body = "corps-secret".to_string();
        message.sender = "@expediteur-secret:hs".to_string();
        publish_message(Some(&config), &db, &message, false)
            .await
            .expect("un rejet de validation est absorbé : Ok(())");
        let statements = enonces(db);
        assert!(statements.is_empty(), "rien n'est écrit : {statements:?}");
        let Some((_, avertissement)) = traces.lignes().into_iter().find(|(niveau, ligne)| {
            *niveau == tracing::Level::WARN && ligne.contains("$e-long") && ligne.contains("MRD-EVENTS-004")
        }) else {
            panic!(
                "un avertissement porte l'identifiant d'événement et le code : {:?}",
                traces.lignes()
            );
        };
        assert!(
            !avertissement.contains("corps-secret") && !avertissement.contains("@expediteur-secret:hs"),
            "la trace ne contient ni le corps ni l'expéditeur : {avertissement}"
        );
    }

    /// Scenario « une panne de base ne perd pas le handler suivant » : un pont avec un handler
    /// suivant et une base dont l'écriture échoue — une trace `error` (salle et `event_id`) est
    /// émise et le handler suivant reçoit quand même le message. La cellule posée exige un
    /// processus fils dédié (patron ci-dessus).
    #[test]
    fn scenario_une_panne_de_base_ne_perd_pas_le_handler_suivant() {
        if mode().as_deref() == Some(MODE_PANNE) {
            corps_panne_de_base();
            return;
        }
        fils_vert(
            &relance(
                MODE_PANNE,
                "matrix::events::tests::scenario_une_panne_de_base_ne_perd_pas_le_handler_suivant",
            ),
            "scenario une panne de base ne perd pas le handler suivant",
        );
    }

    fn corps_panne_de_base() {
        let mut kinds = EventKinds::default();
        register_matrix_kind(&mut kinds, None).expect("le type se déclare");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors([DbErr::Custom("écriture du journal simulée en échec".to_string())])
            .into_connection();
        configure(EventsConfig::new(kinds)).expect("première pose du processus fils : ne peut pas échouer");
        let (_garde, traces) = capturer_traces();
        let suivant = Arc::new(SuivantTemoignage::default());
        let suivant_objet: Arc<dyn MatrixEventHandler> = suivant.clone();
        let pont = MatrixEventsBridge::new(db).with_next(suivant_objet);
        block(pont.on_message(message_fixture("$e-panne")));
        assert!(
            traces.lignes().iter().any(|(niveau, ligne)| {
                *niveau == tracing::Level::ERROR && ligne.contains("!r:hs") && ligne.contains("$e-panne")
            }),
            "une trace `error` (salle et `event_id`) est émise : {:?}",
            traces.lignes()
        );
        assert_eq!(
            suivant.recus(),
            vec!["$e-panne".to_string()],
            "le handler suivant reçoit le message quand même"
        );
    }

    /// Scenario « le handler suivant reçoit le message même quand l'événement est écrit » : un
    /// pont avec un handler suivant — l'événement est écrit puis le handler suivant reçoit le
    /// même `MatrixMessage`. La cellule posée exige un processus fils dédié.
    #[test]
    fn scenario_le_handler_suivant_recoit_le_message_meme_ecrit() {
        if mode().as_deref() == Some(MODE_ECRIT) {
            corps_suivant_recit_meme_ecrit();
            return;
        }
        fils_vert(
            &relance(
                MODE_ECRIT,
                "matrix::events::tests::scenario_le_handler_suivant_recoit_le_message_meme_ecrit",
            ),
            "scenario le handler suivant reçoit le message même écrit",
        );
    }

    fn corps_suivant_recit_meme_ecrit() {
        let mut kinds = EventKinds::default();
        register_matrix_kind(&mut kinds, None).expect("le type se déclare");
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ligne_mock("matrix:$e-ok", "matrix/!r:hs")]])
            .into_connection();
        configure(EventsConfig::new(kinds)).expect("première pose du processus fils : ne peut pas échouer");
        let suivant = Arc::new(SuivantTemoignage::default());
        let suivant_objet: Arc<dyn MatrixEventHandler> = suivant.clone();
        let pont = MatrixEventsBridge::new(db.clone()).with_next(suivant_objet);
        block(pont.on_message(message_fixture("$e-ok")));
        let statements = enonces(db);
        assert_eq!(statements.len(), 1, "l'événement est écrit : {statements:?}");
        let sql = match statements.first() {
            Some(sql) => sql.as_str(),
            None => panic!("l'écriture est émise"),
        };
        assert!(
            sql.contains("'matrix.message.received'"),
            "l'événement écrit est celui du pont : {sql}"
        );
        assert_eq!(
            suivant.recus(),
            vec!["$e-ok".to_string()],
            "le handler suivant reçoit le même message"
        );
    }

    /// Scenario « sans règle d'audience, personne ne reçoit » :
    /// `register_matrix_kind(&mut kinds, None)` et un événement écrit — l'audience du type est
    /// vide, sans aucune requête.
    #[tokio::test]
    async fn scenario_sans_regle_d_audience_personne_ne_recoit() {
        let mut kinds = EventKinds::default();
        register_matrix_kind(&mut kinds, None).expect("la déclaration sans règle réussit");
        assert!(
            kinds.contains(MATRIX_MESSAGE_KIND),
            "le type est déclaré (sans règle)"
        );
        let config = EventsConfig::new(kinds);
        let evenement = evenement_matriciel(json!({
            "room_id": "!r:hs",
            "event_id": "$e1",
            "sender": "@ana:hs",
        }));
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendus = audience_of(&config, &db, &evenement)
            .await
            .expect("un type sans règle ne consulte personne");
        assert!(rendus.is_empty(), "sans règle, l'audience est personne");
        assert!(
            db.into_transaction_log().is_empty(),
            "aucune requête pour un type sans règle"
        );
    }

    /// Scenario « avec une règle, l'audience est celle de la règle » : la règle rend `[7]` pour
    /// (`!r:hs`, `@ana:hs`) et `[]` sinon — l'audience de la salle et de cet expéditeur est
    /// `[7]`, puis celle d'un autre expéditeur `[]`.
    #[tokio::test]
    async fn scenario_avec_une_regle_l_audience_est_celle_de_la_regle() {
        let regle = Arc::new(RegleHote::default());
        let mut kinds = EventKinds::default();
        register_matrix_kind(
            &mut kinds,
            Some(Arc::clone(&regle) as Arc<dyn MatrixAudienceRule>),
        )
        .expect("la déclaration avec règle réussit");
        let config = EventsConfig::new(kinds);
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let ana = audience_of(
            &config,
            &db,
            &evenement_matriciel(json!({"room_id": "!r:hs", "sender": "@ana:hs"})),
        )
        .await
        .expect("la règle ne rend pas d'erreur");
        assert_eq!(ana, vec![7], "l'audience est celle de la règle");
        let autre = audience_of(
            &config,
            &db,
            &evenement_matriciel(json!({"room_id": "!r:hs", "sender": "@ben:hs"})),
        )
        .await
        .expect("la règle ne rend pas d'erreur");
        assert!(autre.is_empty(), "un autre expéditeur : la règle rend []");
    }

    /// Scenario « une charge utile sans salle ou sans expéditeur n'a pour audience personne » :
    /// une charge utile sans `room_id` (puis sans `sender`) — la liste est vide et la règle
    /// n'est pas appelée.
    #[tokio::test]
    async fn scenario_une_charge_utile_sans_salle_ou_sans_expediteur_na_personne() {
        let regle = Arc::new(RegleHote::default());
        let mut kinds = EventKinds::default();
        register_matrix_kind(
            &mut kinds,
            Some(Arc::clone(&regle) as Arc<dyn MatrixAudienceRule>),
        )
        .expect("la déclaration avec règle réussit");
        assert!(
            kinds.contains(MATRIX_MESSAGE_KIND),
            "le type est déclaré avec la règle"
        );
        let config = EventsConfig::new(kinds);
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let sans_salle = audience_of(&config, &db, &evenement_matriciel(json!({"sender": "@ana:hs"})))
            .await
            .expect("une charge utile sans salle ne rend pas d'erreur");
        let sans_expediteur = audience_of(&config, &db, &evenement_matriciel(json!({"room_id": "!r:hs"})))
            .await
            .expect("une charge utile sans expéditeur ne rend pas d'erreur");
        assert!(sans_salle.is_empty(), "sans `room_id` : personne");
        assert!(sans_expediteur.is_empty(), "sans `sender` : personne");
        let appels = regle.appels.lock().expect("mutex de test");
        assert_eq!(*appels, 0, "la règle n'est pas appelée");
    }

    /// Scenario « le type ne se déclare qu'une fois » : [`MATRIX_MESSAGE_KIND`] déjà déclaré —
    /// `EventsError::InvalidRegistration` (`007`).
    #[test]
    fn scenario_le_type_ne_se_declare_qu_une_fois() {
        let mut kinds = EventKinds::default();
        register_matrix_kind(&mut kinds, None).expect("la première déclaration réussit");
        let err = register_matrix_kind(&mut kinds, None)
            .expect_err("un type déjà déclaré ne peut pas être redéclaré");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
    }

    /// Témoin de l'`Exposes` (pas un `Scenario`) : [`MatrixEventsBridge`] est `Clone`, et son
    /// `Debug` manuel ne montre que `with_body` et la présence d'un handler suivant — ni la
    /// connexion, ni le handler.
    #[test]
    fn temoin_debug_et_clone_du_pont() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let pont = MatrixEventsBridge::new(db).with_next(Arc::new(SuivantTemoignage::default()));
        let rendu = format!("{pont:?}");
        assert!(rendu.contains("with_body: false"), "{rendu}");
        assert!(rendu.contains("has_next: true"), "{rendu}");
        assert!(
            !rendu.contains("DatabaseConnection") && !rendu.contains("SuivantTemoignage"),
            "ni la connexion ni le handler ne transparaissent : {rendu}"
        );
        let cloned = std::clone::Clone::clone(&pont);
        assert_eq!(format!("{cloned:?}"), rendu, "le clone rend à l'identique");
    }
}
