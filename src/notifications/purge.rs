//! Purge de rétention des notifications (feature `notifications`, `./purge.sdd`) — la table
//! `miryad_notifications` est bornée dans le temps (DSD `miryad-core/notifications`, `FR-5`,
//! `DEC-4`) par une tâche périodique Restate : une [`PeriodicJob`] de préfixe `"notifications"`,
//! clé `notifications:purge`, branchée sur l'horloge `/src/workflow/periodic.sdd`.
//!
//! Deux bornes, une par état : les notifications **lues** (`read_at` posé) plus anciennes que
//! `read_retention_secs`, les **non lues** plus anciennes que `unread_retention_secs`. Le tick
//! journalise et rend toujours `Ok` : le tick suivant réessaie, la chaîne n'est jamais rompue.

use std::time::Duration;

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;
use sea_orm::entity::prelude::DateTimeUtc;

use super::entity;
use super::error::NotificationsError;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::error::WorkflowError;
use crate::workflow::periodic::JobUnavailable;
use crate::workflow::periodic::PeriodicJob;
use crate::workflow::periodic::start_periodic;

/// La clé d'objet de la chaîne de purge (`./purge.sdd`, `Exposes`) : préfixe `"notifications"`,
/// identifiant `purge` — la seule clé que [`NotificationsJob`] reconnaît.
const CLE_PURGE: &str = "notifications:purge";

/// Les bornes de rétention de la purge (`./purge.sdd`, `Exposes`) : les lues vivent
/// `read_retention_secs`, les non lues `unread_retention_secs` (toujours au moins autant), et la
/// chaîne se réarme toutes les `purge_interval_secs` secondes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotificationsLimits {
    /// Âge au-delà duquel une notification **lue** est purgée, en secondes.
    pub read_retention_secs: i64,
    /// Âge au-delà duquel une notification **non lue** est purgée, en secondes ; au moins
    /// `read_retention_secs` (`Must` de `new`).
    pub unread_retention_secs: i64,
    /// Période du tick de purge, en secondes.
    pub purge_interval_secs: u64,
}

impl Default for NotificationsLimits {
    /// Les bornes du DSD (`miryad-core/notifications`, `FR-5`, `DEC-4`) : 30 jours pour les lues,
    /// 90 jours pour les non lues, tick horaire.
    fn default() -> Self {
        Self {
            read_retention_secs: 2_592_000,
            unread_retention_secs: 7_776_000,
            purge_interval_secs: 3_600,
        }
    }
}

/// La purge vue par l'horloge des tâches récurrentes (`./purge.sdd`, `Exposes`) : une
/// [`PeriodicJob`] de préfixe `"notifications"` dont le tick de la clé `notifications:purge`
/// exécute [`purge_notifications`] à l'instant courant et en journalise le résultat.
pub struct NotificationsJob {
    db: DatabaseConnection,
    limits: NotificationsLimits,
}

impl NotificationsJob {
    /// Attache la connexion et les bornes à la tâche.
    ///
    /// # Errors
    ///
    /// [`NotificationsError::InvalidRegistration`] (`MRD-NOTIFICATIONS-004`) si l'une des trois
    /// valeurs est nulle ou négative, ou si `unread_retention_secs < read_retention_secs`.
    pub fn new(db: DatabaseConnection, limits: NotificationsLimits) -> Result<Self, NotificationsError> {
        if limits.read_retention_secs <= 0
            || limits.unread_retention_secs <= 0
            || limits.purge_interval_secs == 0
            || limits.unread_retention_secs < limits.read_retention_secs
        {
            return Err(NotificationsError::InvalidRegistration);
        }
        Ok(Self { db, limits })
    }
}

#[async_trait]
impl PeriodicJob for NotificationsJob {
    fn prefix(&self) -> &'static str {
        "notifications"
    }

    /// `notifications:purge` → le tick porté par les bornes ; toute autre clé → `Ok(None)` (la
    /// chaîne s'arrête).
    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable> {
        if key == CLE_PURGE {
            return Ok(Some(Duration::from_secs(self.limits.purge_interval_secs)));
        }
        Ok(None)
    }

    /// Une purge à l'instant courant, journalisée : le nombre en `debug`, l'erreur en `error`.
    /// Le `tick` rend toujours `Ok` : le tick suivant réessaie, la chaîne n'est jamais rompue
    /// (`Must` de `./purge.sdd`).
    async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
        match purge_notifications(&self.db, self.limits, chrono::Utc::now()).await {
            Ok(purgees) => {
                tracing::debug!(key, purged = purgees, "notifications purge cycle");
            }
            Err(erreur) => {
                tracing::error!(key, %erreur, "notifications purge cycle failed");
            }
        }
        Ok(())
    }
}

/// Arme la chaîne de purge (`./purge.sdd`, `Exposes`) : [`start_periodic`] sur la clé
/// `notifications:purge`, idempotent, à appeler au démarrage de chaque réplique.
///
/// # Errors
///
/// Les codes de `start_periodic` (`/src/workflow/periodic.sdd`) : `MRD-WORKFLOW-001` (ingress
/// injoignable), `MRD-WORKFLOW-002` (ingress hors `2xx`), `MRD-WORKFLOW-007` (configuration ou
/// clé invalides — la clé de cette fonction est par construction valide).
pub async fn start_notifications(
    config: &WorkflowConfig,
    http: &reqwest::Client,
) -> Result<(), WorkflowError> {
    start_periodic(config, http, CLE_PURGE).await
}

/// La purge elle-même (`./purge.sdd`, `Exposes`) : supprime les lues dont
/// `created_at < now - read_retention_secs` et les non lues dont
/// `created_at < now - unread_retention_secs` ; rend le nombre total de lignes supprimées. Une
/// échéance non calculable (seconde hors de portée d'un `TimeDelta`, soustraction hors de la
/// plage horodatable) ne supprime rien.
pub(crate) async fn purge_notifications(
    db: &DatabaseConnection,
    limits: NotificationsLimits,
    now: DateTimeUtc,
) -> Result<u64, sea_orm::DbErr> {
    // Arithmétique vérifiée (`checked_sub_signed`) : une borne non horodatable vaut aucune purge,
    // jamais un débordement silencieux.
    let Some(delta_lues) = chrono::TimeDelta::try_seconds(limits.read_retention_secs) else {
        return Ok(0);
    };
    let Some(delta_non_lues) = chrono::TimeDelta::try_seconds(limits.unread_retention_secs) else {
        return Ok(0);
    };
    let Some(coupe_lues) = now.checked_sub_signed(delta_lues) else {
        return Ok(0);
    };
    let Some(coupe_non_lues) = now.checked_sub_signed(delta_non_lues) else {
        return Ok(0);
    };
    let lues = entity::Entity::delete_many()
        .filter(entity::Column::ReadAt.is_not_null())
        .filter(entity::Column::CreatedAt.lt(coupe_lues))
        .exec(db)
        .await?;
    let non_lues = entity::Entity::delete_many()
        .filter(entity::Column::ReadAt.is_null())
        .filter(entity::Column::CreatedAt.lt(coupe_non_lues))
        .exec(db)
        .await?;
    Ok(lues.rows_affected.saturating_add(non_lues.rows_affected))
}

#[cfg(test)]
mod tests {
    use super::NotificationsJob;
    use super::NotificationsLimits;
    use super::purge_notifications;
    use super::start_notifications;
    use crate::notifications::entity;
    use crate::notifications::error::NotificationsError;
    use crate::test_pg::{test_db, test_db_bare};
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::periodic::PeriodicJob as _;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::Set;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::EntityTrait as _;
    use sea_orm::MockDatabase;
    use std::io::Read as _;
    use std::io::Write as _;

    /// Instant fixe de fixture : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-28T00:00:00Z")
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// `n` jours avant l'instant fixe.
    fn il_y_a_jours(n: i64) -> chrono::DateTime<chrono::Utc> {
        instant_fixe() - chrono::TimeDelta::try_days(n).expect("un âge de fixture tient dans un TimeDelta")
    }

    /// Insère une notification de fixture : créée à `created_at`, lue (`read_at = Some`) ou non.
    async fn inserer(
        db: &DatabaseConnection,
        event_id: i64,
        created_at: chrono::DateTime<chrono::Utc>,
        lue: bool,
    ) {
        entity::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            user_id: Set(1),
            event_id: Set(event_id),
            kind: Set("feeds.entry.created".to_string()),
            scope: Set(format!("feed/{event_id}")),
            payload: Set(serde_json::json!({})),
            created_at: Set(created_at),
            read_at: Set(lue.then_some(created_at)),
        }
        .insert(db)
        .await
        .expect("l'insertion de la notification de fixture réussit");
    }

    /// Les identifiants restant en base, triés.
    async fn ids_restants(db: &DatabaseConnection) -> Vec<i64> {
        let mut ids: Vec<i64> = entity::Entity::find()
            .all(db)
            .await
            .expect("le comptage des notifications restantes réussit")
            .into_iter()
            .map(|ligne| ligne.event_id)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Scenario « des bornes invalides sont refusées » : chaque valeur mise à zéro, une rétention
    /// négative, puis une rétention des non lues plus courte que celle des lues rendent
    /// `InvalidRegistration` (`MRD-NOTIFICATIONS-004`) ; les valeurs par défaut rendent `Ok`.
    #[test]
    fn des_bornes_invalides_sont_refusees() {
        let db = MockDatabase::new(DbBackend::Sqlite).into_connection();
        let defaut = NotificationsLimits::default();
        let invalides = [
            NotificationsLimits {
                read_retention_secs: 0,
                ..defaut
            },
            NotificationsLimits {
                unread_retention_secs: 0,
                ..defaut
            },
            NotificationsLimits {
                purge_interval_secs: 0,
                ..defaut
            },
            NotificationsLimits {
                read_retention_secs: -1,
                ..defaut
            },
            NotificationsLimits {
                unread_retention_secs: -1,
                ..defaut
            },
            NotificationsLimits {
                read_retention_secs: 2_592_000,
                unread_retention_secs: 2_592_000 - 1,
                purge_interval_secs: 3_600,
            },
        ];
        for limites in invalides {
            let rendu = NotificationsJob::new(db.clone(), limites);
            match rendu {
                Err(err) => {
                    assert_eq!(err, NotificationsError::InvalidRegistration, "{err}");
                    assert_eq!(err.code(), "MRD-NOTIFICATIONS-004");
                }
                Ok(_) => panic!("les bornes {limites:?} devaient être refusées"),
            }
        }
        assert!(
            NotificationsJob::new(db, defaut).is_ok(),
            "les valeurs par défaut doivent être acceptées"
        );
    }

    /// Scenario « chaque état a sa rétention » : à l'instant fixe, une lue et une non lue de
    /// 31 jours, une lue et une non lue de 91 jours, une lue de 29 jours ; la purge aux valeurs
    /// par défaut supprime la lue de 31 jours et les deux de 91 jours — 3 —, laisse la non lue
    /// de 31 jours et la lue de 29 jours. Une échéance non calculable (`i64::MAX` secondes) ne
    /// supprime rien de plus.
    #[tokio::test]
    async fn chaque_etat_a_sa_retention() {
        let db = test_db().await;
        inserer(&db, 1, il_y_a_jours(31), true).await; // lue de 31 j → supprimée
        inserer(&db, 2, il_y_a_jours(31), false).await; // non lue de 31 j → laissée
        inserer(&db, 3, il_y_a_jours(91), true).await; // lue de 91 j → supprimée
        inserer(&db, 4, il_y_a_jours(91), false).await; // non lue de 91 j → supprimée
        inserer(&db, 5, il_y_a_jours(29), true).await; // lue de 29 j → laissée
        let supprimees = purge_notifications(&db, NotificationsLimits::default(), instant_fixe())
            .await
            .expect("la purge sur la base migrée réussit");
        assert_eq!(
            supprimees, 3,
            "la lue de 31 j et les deux de 91 j sont supprimées"
        );
        assert_eq!(
            ids_restants(&db).await,
            vec![2, 5],
            "restent la non lue de 31 j et la lue de 29 j"
        );
        let enormes = NotificationsLimits {
            read_retention_secs: i64::MAX,
            unread_retention_secs: i64::MAX,
            purge_interval_secs: 1,
        };
        let rendu = purge_notifications(&db, enormes, instant_fixe())
            .await
            .expect("une échéance non calculable n'est pas une erreur");
        assert_eq!(rendu, 0, "une échéance non calculable ne supprime rien");
        assert_eq!(ids_restants(&db).await, vec![2, 5], "la base est inchangée");
    }

    /// Scenario « la purge est une tâche périodique » : préfixe `"notifications"`,
    /// `interval("notifications:purge")` = `Some(3 600 s)` aux valeurs par défaut,
    /// `interval("notifications:autre")` = `None`.
    #[tokio::test]
    async fn la_purge_est_une_tache_periodique() {
        let db = MockDatabase::new(DbBackend::Sqlite).into_connection();
        let job = NotificationsJob::new(db, NotificationsLimits::default())
            .expect("les bornes par défaut sont acceptées");
        assert_eq!(job.prefix(), "notifications");
        assert_eq!(
            job.interval("notifications:purge").await,
            Ok(Some(std::time::Duration::from_secs(3_600))),
            "la clé de la chaîne rend le tick horaire"
        );
        assert_eq!(
            job.interval("notifications:autre").await,
            Ok(None),
            "toute autre clé arrête la chaîne"
        );
    }

    /// Scenario « un tick en panne ne rompt rien » : table absente, `tick` rend `Ok` et journalise
    /// l'erreur en `error`.
    #[tokio::test]
    async fn un_tick_en_panne_ne_rompt_rien() {
        let db = test_db_bare().await;
        let job = NotificationsJob::new(db, NotificationsLimits::default())
            .expect("les bornes par défaut sont acceptées");
        let (_garde, traces) = capturer_traces();
        job.tick("notifications:purge", 0)
            .await
            .expect("un tick en panne rend Ok : le tick suivant réessaie");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, _)| *niveau == tracing::Level::ERROR),
            "la panne de la purge est journalisée en `error` : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « le démarrage poste sur la chaîne de purge » : un ingress factice capte la ligne
    /// de requête `POST /Periodic/notifications:purge/start/send` (patron des mini-serveurs de
    /// `src/events/dispatch.rs`).
    #[tokio::test]
    async fn le_demarrage_poste_sur_la_chaine_de_purge() {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let Ok(lu) = stream.read(&mut chunk) else {
                    return;
                };
                if lu == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..lu]);
                if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                    break;
                }
            }
            let requete = String::from_utf8_lossy(&buf).into_owned();
            let tete = "HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n";
            let _ = stream.write_all(tete.as_bytes());
            let _ = stream.flush();
            let _ = tx.send(requete);
        });
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", addr.port()),
            ingress_url: format!("http://127.0.0.1:{}", addr.port()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
        else {
            panic!("le client reqwest de test doit se construire");
        };
        start_notifications(&config, &client)
            .await
            .expect("le start de la chaîne de purge doit être accepté (204)");
        let Ok(requete) = rx.recv_timeout(std::time::Duration::from_secs(10)) else {
            panic!("aucune requête n'a été reçue par le mini-serveur");
        };
        assert!(
            requete
                .lines()
                .next()
                .is_some_and(|l| l.starts_with("POST /Periodic/notifications:purge/start/send")),
            "la clé armée doit être « notifications:purge », requête reçue : {requete}"
        );
    }

    // ─── Capture des traces (patron de `src/events/dispatch.rs`) ───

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
