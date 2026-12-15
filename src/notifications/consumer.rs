//! Consommateur `notifications` du journal d'événements (`./consumer.sdd`).
//!
//! Pour chaque événement remis par `../events/dispatch.rs` (DSD
//! `miryad-core/notifications`, `FR-1`, `FR-2`, `FR-3`, `DEC-1`), une notification par
//! utilisateur de son audience qui n'a pas coupé ce fait. L'`INSERT` porte
//! `ON CONFLICT (user_id, event_id) DO NOTHING` : une remise rejouée ne crée rien et ne
//! rouvre pas une notification lue.

use async_trait::async_trait;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;
use sea_orm::sea_query::OnConflict;
use std::collections::HashSet;

use super::entity;
use super::mute;
use crate::events::config::EventsConfig;
use crate::events::dispatch::Delivery;
use crate::events::dispatch::EventConsumer;
use crate::events::entity::Model as Event;

/// Message fixe rendu sur tout `DbErr` — la remise sera retentée par le dispatcher
/// (`./consumer.sdd`, `Must`) ; ni le `DbErr` nu ni la charge utile ne transitent.
const ERREUR_REMISE: &str = "notification delivery failed";

/// Taille maximale d'un lot d'insertion (`./consumer.sdd`, `Must`) : les grandes audiences
/// sont écrites par lots de 500 comptes au plus.
const LOT_INSERTION: usize = 500;

/// Le consommateur `notifications` du journal (`./consumer.sdd`, `Exposes`) : sans état
/// propre — la configuration et la base viennent de l'appel.
#[derive(Default)]
pub struct NotificationsConsumer;

impl NotificationsConsumer {
    /// Construit le consommateur ; `name()` est `"notifications"`, à enregistrer dans les
    /// consommateurs de la configuration `../events/config.rs`.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl EventConsumer for NotificationsConsumer {
    fn name(&self) -> &'static str {
        "notifications"
    }

    /// `Exposes` : lecture de la configuration d'`events` (absente : audience vide) suivie de
    /// [`notify_for_event`] — la cellule du processus n'est lue qu'ici.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<Delivery, String> {
        notify_for_event(db, crate::events::config::current().ok(), event).await
    }
}

/// Le corps de [`NotificationsConsumer::handle`], configuration en paramètre (couture
/// interne, patron de `lancer_pour_evenement` de `/src/triggers/consumer.rs`) : `handle`
/// n'est que la lecture de la cellule suivi de cet appel.
///
/// `Must` de ./consumer.sdd : calculer **une fois** l'audience à la remise (`audience_of`
/// sous la configuration passée en paramètre ; `None` vaut « aucune règle déclarée », donc
/// audience vide) — sans configuration ou audience vide : `Ok(Done)` **sans autre requête**.
/// Écarter les utilisateurs qu'une coupure du type couvre ([`mute::covers`], re-filtre
/// défensif identique au `WHERE`), puis insérer une ligne par utilisateur restant — chaque
/// utilisateur une seule fois même si l'audience le répète —, copie de `kind`, `scope`,
/// `payload` et `created_at` de l'événement, `read_at` absent, par lots de [`LOT_INSERTION`]
/// au plus, `ON CONFLICT (user_id, event_id) DO NOTHING` : une remise rejouée ne crée rien
/// et ne rouvre pas une notification lue ([`DbErr::RecordNotInserted`] est un succès).
/// Jamais [`Delivery::Deferred`] : tout succès rend `Done`.
///
/// # Errors
///
/// Message fixe [`ERREUR_REMISE`] sur tout autre `DbErr` (audience, coupures, insertion),
/// journalisé avec l'identifiant de l'événement et l'erreur — jamais la charge utile — pour
/// que le dispatcher retente.
pub(crate) async fn notify_for_event(
    db: &DatabaseConnection,
    events: Option<&EventsConfig>,
    event: &Event,
) -> Result<Delivery, String> {
    // `Must` : l'audience est calculée UNE fois, à la remise.
    let audience = match events {
        Some(configuration) => match crate::events::audience::audience_of(configuration, db, event).await {
            Ok(membres) => membres,
            Err(err) => {
                tracing::error!(event_id = event.id, %err, "notification audience query failed");
                return Err(ERREUR_REMISE.to_string());
            }
        },
        // Pas de configuration d'`events` : aucune règle déclarée, donc personne pour audience.
        None => Vec::new(),
    };
    if audience.is_empty() {
        return Ok(Delivery::Done);
    }
    let coupures = match mute::Entity::find()
        .filter(mute::Column::Kind.eq(event.kind.as_str()))
        .all(db)
        .await
    {
        Ok(coupures) => coupures,
        Err(err) => {
            tracing::error!(event_id = event.id, %err, "notification mutes query failed");
            return Err(ERREUR_REMISE.to_string());
        }
    };
    let coupes: HashSet<i32> = coupures
        .iter()
        // Re-filtre défensif, identique au `WHERE` ci-dessus : seule la règle `covers` tranche.
        .filter(|coupure| mute::covers(&coupure.kind, &coupure.scope, &event.kind, &event.scope))
        .map(|coupure| coupure.user_id)
        .collect();
    let mut vus: HashSet<i32> = HashSet::new();
    let comptes: Vec<i32> = audience
        .into_iter()
        .filter(|user_id| !coupes.contains(user_id))
        // Chaque utilisateur une seule fois, même si l'audience le répète.
        .filter(|user_id| vus.insert(*user_id))
        .collect();
    for lot in comptes.chunks(LOT_INSERTION) {
        let lignes = lot.iter().map(|user_id| entity::ActiveModel {
            id: NotSet,
            user_id: Set(*user_id),
            event_id: Set(event.id),
            kind: Set(event.kind.clone()),
            scope: Set(event.scope.clone()),
            payload: Set(event.payload.clone()),
            created_at: Set(event.created_at),
            read_at: NotSet,
        });
        match entity::Entity::insert_many(lignes)
            .on_conflict(
                OnConflict::columns([entity::Column::UserId, entity::Column::EventId])
                    .do_nothing()
                    .to_owned(),
            )
            .exec(db)
            .await
        {
            // `RecordNotInserted` : toutes les lignes du lot existaient déjà (`DO NOTHING`)
            // — un succès, la remise rejouée est sans effet.
            Ok(_) | Err(DbErr::RecordNotInserted) => {}
            Err(err) => {
                tracing::error!(event_id = event.id, %err, "notification delivery insert failed");
                return Err(ERREUR_REMISE.to_string());
            }
        }
    }
    Ok(Delivery::Done)
}

#[cfg(test)]
mod tests {
    use super::NotificationsConsumer;
    use super::notify_for_event;
    use crate::events::audience::Audience;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use crate::events::dispatch::Delivery;
    use crate::events::dispatch::EventConsumer;
    use crate::notifications::entity;
    use crate::notifications::mute;
    use crate::test_pg::test_db;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::QueryFilter as _;
    use sea_orm::QueryOrder as _;
    use sea_orm::sea_query::Expr;
    use std::sync::Arc;
    use std::sync::Mutex;

    // ── Banc ──
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (les tables `miryad_notifications`
    // et `miryad_notification_mutes` y sont posées depuis la case N3), une seule connexion —
    // patron de ./entity.rs et ./mute.rs. L'audience est une règle factice rendant une liste
    // fixe ; la configuration d'`events` arrive en paramètre de la couture (la cellule
    // `OnceLock` du processus reste vierge, patron de `/src/triggers/consumer.rs`).

    /// Base migrée dont les deux tables du module ont été retirées : toute requête de la
    /// couture vers elles échoue — c'est la preuve « sans autre requête » de l'`audience vide`
    /// (le `Must` de ./consumer.sdd rend `Ok(Done)` avant toute requête).
    async fn db_sans_tables() -> DatabaseConnection {
        let db = test_db().await;
        db.execute_unprepared("DROP TABLE miryad_notifications")
            .await
            .expect("la table des notifications est retirée");
        db.execute_unprepared("DROP TABLE miryad_notification_mutes")
            .await
            .expect("la table des coupures est retirée");
        db
    }

    /// Instant fixe de fixture : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-28T00:00:00Z")
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    fn evenement(id: i64, kind: &str, scope: &str, payload: serde_json::Value) -> crate::events::Event {
        crate::events::Event {
            id,
            kind: kind.to_string(),
            scope: scope.to_string(),
            payload,
            created_at: instant_fixe(),
            dedup_key: None,
        }
    }

    /// Règle d'audience factice rendant toujours la même liste, sans lire la base — patron de
    /// `crate::events::audience::tests` et de `/src/triggers/consumer.rs`.
    struct RegleFixe(Vec<i32>);

    #[async_trait::async_trait]
    impl Audience for RegleFixe {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            _event: &crate::events::Event,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Ok(self.0.clone())
        }
    }

    /// Configuration d'`events` déclarant `kind` avec une règle rendant `audience`, la cellule
    /// du processus restant vierge (la couture la reçoit en paramètre).
    fn config_avec_audience(kind: &str, audience: Vec<i32>) -> EventsConfig {
        let mut kinds = EventKinds::default();
        kinds
            .register_with_audience(kind, "…", Arc::new(RegleFixe(audience)) as Arc<dyn Audience>)
            .expect("le type de test est dans la grammaire de ../events/model.sdd");
        EventsConfig::new(kinds)
    }

    /// Configuration d'`events` déclarant `kind` sans règle d'audience.
    fn config_sans_regle(kind: &str) -> EventsConfig {
        let mut kinds = EventKinds::default();
        kinds
            .register(kind, "…")
            .expect("le type de test est dans la grammaire de ../events/model.sdd");
        EventsConfig::new(kinds)
    }

    /// Coupure insérée dans `miryad_notification_mutes`.
    async fn inserer_coupure(db: &DatabaseConnection, user_id: i32, kind: &str, scope: &str) {
        mute::ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            kind: Set(kind.to_string()),
            scope: Set(scope.to_string()),
        }
        .insert(db)
        .await
        .expect("la coupure s'insère");
    }

    /// Les notifications existantes, triées par destinataire.
    async fn notifications(db: &DatabaseConnection) -> Vec<entity::Model> {
        let mut lignes = entity::Entity::find()
            .order_by(entity::Column::UserId, sea_orm::Order::Asc)
            .all(db)
            .await
            .expect("la lecture des notifications réussit");
        lignes.sort_by_key(|ligne| ligne.user_id);
        lignes
    }

    // ── Capture des traces (patron de `/src/triggers/consumer.rs`) ──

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

    /// Scenario « chaque membre de l'audience reçoit sa notification » : la règle rend `ana`
    /// (11) et `ben` (12) et `ana` une seconde fois — une notification non lue par compte,
    /// portant le type, la portée, la charge utile et la date de l'événement, et `Ok(Done)`.
    #[tokio::test]
    async fn scenario_chaque_membre_de_laudience_recoit_sa_notification() {
        let db = test_db().await;
        let event = evenement(
            42,
            "feeds.entry.created",
            "feed/42",
            serde_json::json!({"entry": 7}),
        );
        let rendu = notify_for_event(
            &db,
            Some(&config_avec_audience("feeds.entry.created", vec![11, 12, 11])),
            &event,
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "la remise réussit");
        let lignes = notifications(&db).await;
        assert_eq!(
            lignes.len(),
            2,
            "une notification par compte, `ana` une seule fois"
        );
        let ana = lignes.first().expect("la ligne d'ana");
        let ben = lignes.get(1).expect("la ligne de ben");
        for ligne in [ana, ben] {
            assert_eq!(ligne.event_id, 42, "`event_id` copié de l'événement");
            assert_eq!(ligne.kind, "feeds.entry.created", "`kind` copié de l'événement");
            assert_eq!(ligne.scope, "feed/42", "`scope` copié de l'événement");
            assert_eq!(ligne.payload, event.payload, "la charge utile est copiée");
            assert_eq!(
                ligne.created_at,
                instant_fixe(),
                "`created_at` est celui de l'événement"
            );
            assert_eq!(ligne.read_at, None, "la notification est non lue");
        }
        assert_eq!(ana.user_id, 11, "première ligne : ana");
        assert_eq!(ben.user_id, 12, "seconde ligne : ben");
    }

    /// Scenario « une remise rejouée ne crée ni ne rouvre rien » : après la notification d'`ana`
    /// marquée lue, `notify_for_event` est rappelée sur le même événement — `Ok(Done)`, toujours
    /// deux lignes, celle d'`ana` toujours lue (`ON CONFLICT DO NOTHING`, pas de réouverture).
    #[tokio::test]
    async fn scenario_une_remise_rejouee_ne_cree_ni_ne_rouvre_rien() {
        let db = test_db().await;
        let event = evenement(
            42,
            "feeds.entry.created",
            "feed/42",
            serde_json::json!({"entry": 7}),
        );
        let config = config_avec_audience("feeds.entry.created", vec![11, 12, 11]);
        notify_for_event(&db, Some(&config), &event)
            .await
            .expect("la première remise réussit");
        let lu = chrono::DateTime::parse_from_rfc3339("2026-11-28T10:00:00Z")
            .expect("instant de lecture RFC 3339 valide")
            .with_timezone(&chrono::Utc);
        entity::Entity::update_many()
            .col_expr(entity::Column::ReadAt, Expr::value(Some(lu)))
            .filter(entity::Column::UserId.eq(11))
            .filter(entity::Column::EventId.eq(42))
            .exec(&db)
            .await
            .expect("la notification d'ana est marquée lue");
        let rendu = notify_for_event(&db, Some(&config), &event).await;
        assert_eq!(rendu, Ok(Delivery::Done), "la remise rejouée réussit");
        let lignes = notifications(&db).await;
        assert_eq!(lignes.len(), 2, "toujours deux lignes, rien de créé");
        let ana = lignes.first().expect("la ligne d'ana");
        assert_eq!(ana.user_id, 11, "première ligne : ana");
        assert_eq!(
            ana.read_at,
            Some(lu),
            "la notification d'ana est toujours lue, pas rouverte"
        );
    }

    /// Scenario « une coupure ne prive que son auteur » : `ana` (11) a coupé le type sur la
    /// portée de l'événement, `ben` (12) l'a coupé sur une autre portée — seul `ben` reçoit une
    /// notification.
    #[tokio::test]
    async fn scenario_une_coupure_ne_prive_que_son_auteur() {
        let db = test_db().await;
        inserer_coupure(&db, 11, "feeds.entry.created", "feed/42").await;
        inserer_coupure(&db, 12, "feeds.entry.created", "autre/portee").await;
        let rendu = notify_for_event(
            &db,
            Some(&config_avec_audience("feeds.entry.created", vec![11, 12])),
            &evenement(
                42,
                "feeds.entry.created",
                "feed/42",
                serde_json::json!({"entry": 7}),
            ),
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "la remise réussit");
        let lignes = notifications(&db).await;
        assert_eq!(lignes.len(), 1, "seul ben est notifié : {lignes:?}");
        assert!(
            lignes.first().is_some_and(|ligne| ligne.user_id == 12),
            "la seule ligne est celle de ben : {lignes:?}"
        );
    }

    /// Scenario « hors de l'audience, personne ne reçoit » : une règle qui ne rend plus `ana`,
    /// puis un type sans règle, puis aucune configuration — les trois rendent `Ok(Done)` sans
    /// aucune ligne. La variante « tables retirées » prouve de plus qu'aucune autre requête
    /// n'est émise (sinon chacune échouerait sur table absente).
    #[tokio::test]
    async fn scenario_hors_de_laudience_personne_ne_recoit() {
        let event = evenement(42, "feeds.entry.created", "feed/42", serde_json::json!({}));
        for (i, config) in [
            Some(&config_avec_audience("feeds.entry.created", vec![])),
            Some(&config_sans_regle("feeds.entry.created")),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let db = test_db().await;
            let rendu = notify_for_event(&db, config, &event).await;
            assert_eq!(rendu, Ok(Delivery::Done), "cas {i} : la remise rend `Done`");
            assert!(
                notifications(&db).await.is_empty(),
                "cas {i} : aucune ligne pour qui que ce soit"
            );
            let db_vide = db_sans_tables().await;
            let rendu = notify_for_event(&db_vide, config, &event).await;
            assert_eq!(
                rendu,
                Ok(Delivery::Done),
                "cas {i} : audience vide, aucune autre requête n'est émise"
            );
        }
    }

    /// Scenario « une grande audience est écrite en entier » : une règle rendant 1 201 comptes —
    /// 1 201 notifications existent (écriture par lots de 500 au plus).
    #[tokio::test]
    async fn scenario_une_grande_audience_est_ecrite_en_entier() {
        let db = test_db().await;
        let comptes: Vec<i32> = (1..=1_201).collect();
        let rendu = notify_for_event(
            &db,
            Some(&config_avec_audience("feeds.entry.created", comptes.clone())),
            &evenement(42, "feeds.entry.created", "feed/42", serde_json::json!({})),
        )
        .await;
        assert_eq!(rendu, Ok(Delivery::Done), "la remise réussit");
        let lignes = notifications(&db).await;
        assert_eq!(lignes.len(), 1_201, "les 1 201 notifications existent");
        let attendus: Vec<i32> = lignes.iter().map(|ligne| ligne.user_id).collect();
        assert_eq!(attendus, comptes, "un compte, une notification");
    }

    /// Scenario « une panne de base fait réessayer sans fuite » : table des notifications
    /// absente, charge utile portant `secret` — `Err` au message fixe, et ni l'erreur rendue ni
    /// le journal ne contiennent `secret`.
    #[tokio::test]
    async fn scenario_une_panne_de_base_fait_reessayer_sans_fuite() {
        let db = test_db().await;
        db.execute_unprepared("DROP TABLE miryad_notifications")
            .await
            .expect("la table des notifications est retirée");
        let (_garde, traces) = capturer_traces();
        let rendu = notify_for_event(
            &db,
            Some(&config_avec_audience("feeds.entry.created", vec![11])),
            &evenement(
                42,
                "feeds.entry.created",
                "feed/42",
                serde_json::json!({"token": "secret"}),
            ),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some("notification delivery failed"),
            "le message fixe rend la remise rejouable"
        );
        for (niveau, ligne) in traces.lignes() {
            assert!(
                !ligne.contains("secret"),
                "aucune trace ne porte la charge utile ({niveau:?}) : {ligne}"
            );
        }
    }

    /// `Exposes` sur la surface publique réelle : le nom est `"notifications"` ; hors pose de
    /// cellule — ce processus de test n'en pose jamais — `handle` vaut audience vide et rend
    /// `Ok(Done)` sans autre requête.
    #[tokio::test]
    async fn nom_et_handle_sans_configuration() {
        let consommateur = NotificationsConsumer::new();
        assert_eq!(consommateur.name(), "notifications", "le nom de remise");
        let db = db_sans_tables().await;
        let rendu = consommateur
            .handle(
                &db,
                &evenement(42, "feeds.entry.created", "feed/42", serde_json::json!({})),
            )
            .await;
        assert_eq!(
            rendu,
            Ok(Delivery::Done),
            "sans configuration d'events, audience vide : `Done` sans autre requête"
        );
    }
}
