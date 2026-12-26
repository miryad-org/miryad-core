//! Step de workflow `embedding_reconcile` et sa liaison interne (`./step.sdd`, DSD
//! `miryad-core/embedding` `FR-3`, `FR-5`, `DEC-3` ; DSD `miryad-core/triggers` `DEC-3`) : la
//! réconciliation ([`reconcile`](super::reconcile::reconcile)) enveloppée dans un kind de step,
//! plus le constructeur de la liaison interne `embedding-reconcile` qui la réveille à intervalle
//! fixe sous `SYSTEM_SUBJECT`.
//!
//! Pour l'hôte :
//!
//! - enregistrer le step dans le `StepRegistry` de l'application :
//!   `registry.register(EmbeddingReconcileStep::new(service))?` — kind `"embedding_reconcile"` ;
//! - déclarer la liaison par `TriggersConfig::with_internal(embedding_reconcile_binding(300)?)` :
//!   son DAG d'un step `reconcile` est lancé à chaque tir, toujours sous le sujet réservé. La
//!   liaison est déclarée au montage **même sans fournisseur** (amendement 2026-12-26, DSD
//!   `FR-11`) : sans fournisseur, un run ne fait aucune requête de réservation et réussit ; un
//!   `set_provider` ultérieur suffit — le step lit le fournisseur courant à chaque run ;
//! - un run dure au plus `max_batches_per_run` lots par table : c'est à l'hôte de dimensionner
//!   ses timeouts de run en conséquence.
//!
//! Le step ne boucle, ne dort et ne se replanifie jamais : l'horloge est la liaison.

use std::collections::BTreeMap;
use std::collections::HashMap;

use super::config::EmbeddingService;
use super::error::EmbeddingFailure;
use super::reconcile::reconcile;
use crate::triggers::config::InternalBinding;
use crate::triggers::error::TriggersError;
use crate::users::user::SYSTEM_SUBJECT;
use crate::workflow::definition::DagSteps;
use crate::workflow::definition::OnFailure;
use crate::workflow::definition::StepDefinition;
use crate::workflow::step::MiryadWorkflowStep;
use crate::workflow::step::RunInfo;
use crate::workflow::step::StepError;

/// `kind` du step : la clé du `StepRegistry` et la valeur du champ `kind` du step `reconcile` de
/// la liaison (`./step.sdd`, `Exposes`).
const KIND: &str = "embedding_reconcile";

/// Nom de la liaison interne : dans la grammaire `[a-z0-9-]` d'`InternalBinding`, donc une clé
/// de run valide (`../triggers/config.sdd`).
const LIAISON: &str = "embedding-reconcile";

/// Step de workflow de kind `"embedding_reconcile"` (`./step.sdd`) : lance un run de
/// [`reconcile`](super::reconcile::reconcile) et rend son
/// [`ReconcileReport`](super::reconcile::ReconcileReport) sérialisé. Réservé aux runs des
/// liaisons internes : un run porté par un autre `trigger` qu'un `Some(SYSTEM_SUBJECT)` est
/// refusé sans lecture ni requête. `config` et `inputs` sont ignorés — le step n'a ni
/// configuration ni dépendance.
pub struct EmbeddingReconcileStep {
    service: EmbeddingService,
}

impl EmbeddingReconcileStep {
    /// Construit le step autour du service d'embedding que l'hôte construit une fois
    /// (`./config.sdd`).
    #[must_use]
    pub fn new(service: EmbeddingService) -> Self {
        Self { service }
    }
}

#[async_trait::async_trait]
impl MiryadWorkflowStep for EmbeddingReconcileStep {
    fn kind(&self) -> &'static str {
        KIND
    }

    async fn run(
        &self,
        run: &RunInfo,
        config: serde_json::Value,
        inputs: HashMap<String, serde_json::Value>,
    ) -> Result<serde_json::Value, StepError> {
        let _ = (config, inputs);
        if run.trigger.as_deref() != Some(SYSTEM_SUBJECT) {
            return Err(StepError {
                message: "embedding_reconcile is reserved to internal bindings".to_string(),
                retryable: false,
            });
        }
        match reconcile(&self.service).await {
            Ok(rapport) => serde_json::to_value(rapport).map_err(|defaut| StepError {
                message: format!("embedding reconcile report serialization failed: {defaut}"),
                retryable: false,
            }),
            Err(EmbeddingFailure::Db(defaut)) => {
                tracing::warn!("embedding reconcile step: database error : {defaut}");
                Err(StepError {
                    message: "embedding reconcile database error".to_string(),
                    retryable: true,
                })
            }
            Err(EmbeddingFailure::Invalid(defaut)) => Err(StepError {
                message: defaut.to_string(),
                retryable: false,
            }),
        }
    }
}

/// Construit la liaison interne `embedding-reconcile` (`./step.sdd`, `Exposes`) : un réveil tous
/// les `interval_secs` secondes sur un DAG d'un step `reconcile` du kind [`KIND`], sans
/// dépendance, `config` objet vide, sans condition. Déclarée au montage **même sans fournisseur**
/// (amendement 2026-12-26, DSD `FR-11`) : sans fournisseur, un run ne fait aucune requête de
/// réservation et réussit, et un `set_provider` ultérieur suffit. À poser sur la configuration des
/// déclencheurs par `TriggersConfig::with_internal` (`../triggers/config.sdd`).
///
/// # Errors
///
/// [`TriggersError::InvalidRegistration`] (`MRD-TRIGGERS-006`) si `interval_secs` sort des bornes
/// contractuelles `MIN_INTERVAL_SECS`..=`MAX_INTERVAL_SECS` (`../triggers/model.sdd`).
pub fn embedding_reconcile_binding(interval_secs: i64) -> Result<InternalBinding, TriggersError> {
    let dag = DagSteps(vec![StepDefinition {
        id: "reconcile".to_string(),
        depends_on: Vec::new(),
        kind: KIND.to_string(),
        config: serde_json::Value::Object(serde_json::Map::new()),
        when: None,
        run_if_skipped: false,
        exports: BTreeMap::new(),
        on_failure: OnFailure::default(),
    }]);
    InternalBinding::new(LIAISON, interval_secs, dag)
}

#[cfg(test)]
mod tests {
    use super::EmbeddingReconcileStep;
    use super::embedding_reconcile_binding;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::test_support::ScriptedProvider;
    use crate::triggers::error::TriggersError;
    use crate::users::user::SYSTEM_SUBJECT;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::step::MiryadWorkflowStep;
    use crate::workflow::step::RunInfo;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::MockDatabase;
    use std::collections::HashMap;
    use std::sync::Arc;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // Patron des modules embedding (../config.rs) : `MockDatabase` PostgreSQL. À zéro
    // attente pour les runs refusés et le rapport nul (la moindre requête rendrait une
    // `DbErr` au message et au `retryable` différents de ceux attendus) ; avec file
    // d'erreurs pour la base en panne.

    /// Base PostgreSQL factice à zéro attente : la moindre requête rend une `DbErr`.
    fn base_pg() -> sea_orm::DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    /// Entité de test : table `step_notes(id, title)`, une colonne source `title`
    /// (patron de ../reconcile.rs).
    mod notes {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "step_notes")]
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
                "step_notes"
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

    /// `RunInfo` de Scenario : seul le `trigger` varie, identité de run fixe sinon.
    fn run_info(trigger: Option<&str>) -> RunInfo {
        RunInfo {
            run_key: "run-test".to_string(),
            step_id: "reconcile".to_string(),
            depth: 0,
            vars: serde_json::Value::Object(serde_json::Map::new()),
            trigger: trigger.map(str::to_string),
        }
    }

    /// Les six compteurs du `ReconcileReport` sérialisé, par leurs clés JSON exactes.
    const COMPTEURS: [&str; 6] = [
        "claimed",
        "embedded",
        "empty",
        "failed",
        "superseded",
        "truncated",
    ];

    // ── Scenario « un run d'utilisateur est refusé » ──────────────────────────────────

    /// Runs de `trigger` absent puis `ana` : erreur non retentable au message fixe, et
    /// **aucune requête** — la base est un `MockDatabase` à zéro attente et son journal est
    /// vérifié vide après les deux runs.
    #[tokio::test]
    async fn scenario_un_run_d_utilisateur_est_refuse() {
        let db = base_pg();
        let temoin = db.clone();
        let step = EmbeddingReconcileStep::new(
            EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte"),
        );
        for trigger in [None, Some("ana")] {
            let run = run_info(trigger);
            let refus = step
                .run(&run, serde_json::json!({}), HashMap::new())
                .await
                .expect_err("un run dont le trigger n'est pas le sujet système doit être refusé");
            assert!(
                !refus.retryable,
                "un refus de trigger est définitif, jamais retentable : {refus}"
            );
            assert_eq!(
                refus.message, "embedding_reconcile is reserved to internal bindings",
                "message fixe attendu, sans détail"
            );
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "le refus précède toute lecture : aucune requête n'a atteint la base"
        );
    }

    // ── Scenario « le step rend le rapport » ──────────────────────────────────────────

    /// Service sans fournisseur mais avec une cible enregistrée, run de `trigger`
    /// `SYSTEM_SUBJECT` : le résultat JSON porte les six compteurs du rapport, tous à zéro, et
    /// **aucune requête de réservation** n'atteint la base (amendement 2026-12-26, `FR-11` :
    /// sans fournisseur, une exécution ne fait aucune requête et réussit — `reconcile` sans
    /// fournisseur ne query jamais, ../reconcile.sdd, `Must`).
    #[tokio::test]
    async fn scenario_le_step_rend_le_rapport() {
        let db = base_pg();
        let temoin = db.clone();
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .register::<notes::Entity>()
            .expect("la table s'enregistre");
        let step = EmbeddingReconcileStep::new(service);
        let run = run_info(Some(SYSTEM_SUBJECT));
        let sortie = step
            .run(&run, serde_json::json!({}), HashMap::new())
            .await
            .expect("un run sous le sujet système rend le rapport sérialisé");
        for cle in COMPTEURS {
            assert_eq!(
                sortie.get(cle).and_then(serde_json::Value::as_u64),
                Some(0),
                "le JSON porte le compteur {cle} à zéro : {sortie}"
            );
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "sans fournisseur, aucune requête de réservation : le journal doit être vide"
        );
    }

    // ── Scenario « une panne de base se retente sans détail » ─────────────────────────

    /// Base en panne (`MockDatabase` dont la file rend une `DbErr`), fournisseur posé et
    /// cible enregistrée pour que la réservation atteigne la base : retentable, message
    /// fixe, et le texte du `DbErr` ne remonte **pas** dans le message.
    #[tokio::test]
    async fn scenario_une_panne_de_base_se_retente_sans_detail() {
        let mock = MockDatabase::new(DbBackend::Postgres)
            .append_query_errors(vec![DbErr::Custom("détail de base jamais repris".to_string())]);
        let service = EmbeddingService::new(mock.into_connection())
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(Arc::new(ScriptedProvider::nouveau("m1", 4)))
            .expect("le fournisseur se monte")
            .register::<notes::Entity>()
            .expect("la table s'enregistre");
        let step = EmbeddingReconcileStep::new(service);
        let run = run_info(Some(SYSTEM_SUBJECT));

        let refus = step
            .run(&run, serde_json::json!({}), HashMap::new())
            .await
            .expect_err("une base en panne doit faire échouer le step");
        assert!(refus.retryable, "une panne de base est transitoire : {refus}");
        assert_eq!(
            refus.message, "embedding reconcile database error",
            "message fixe, sans le détail de la base"
        );
        assert!(
            !refus.message.contains("détail de base jamais repris"),
            "le détail de la panne ne doit jamais remonter dans le message : {}",
            refus.message
        );
    }

    // ── Scenario « la liaison est déclarée même sans fournisseur » ─────────────────────

    /// Amendement 2026-12-26 (`FR-11`) : la liaison est déclarée au montage **même sans
    /// fournisseur** — le constructeur ne consulte aucun service ; un `set_provider` ultérieur
    /// suffit. Son DAG est un step `reconcile` de kind `embedding_reconcile`, sans dépendance,
    /// `config` objet vide, sans condition. À 5 s : sous `MIN_INTERVAL_SECS` (10),
    /// `InvalidRegistration`.
    #[test]
    fn scenario_la_liaison_est_declaree_meme_sans_fournisseur() {
        let liaison = embedding_reconcile_binding(300).expect("300 s est dans les bornes de l'intervalle");
        assert_eq!(liaison.name(), "embedding-reconcile", "le nom de la liaison");
        assert_eq!(liaison.interval_secs(), 300);
        let DagSteps(steps) = liaison.dag();
        assert_eq!(steps.len(), 1, "le DAG est d'un step");
        let etape = steps.first().expect("le DAG a un step");
        assert_eq!(etape.id, "reconcile");
        assert_eq!(etape.kind, "embedding_reconcile");
        assert!(etape.depends_on.is_empty(), "sans dépendance");
        assert_eq!(
            etape.config,
            serde_json::json!({}),
            "config objet vide : le step n'interprète rien"
        );
        assert!(etape.when.is_none(), "sans condition");

        let refus = embedding_reconcile_binding(5);
        assert!(
            matches!(refus, Err(TriggersError::InvalidRegistration)),
            "5 s est sous la borne inférieure (10 s) : {refus:?}"
        );
    }
}
