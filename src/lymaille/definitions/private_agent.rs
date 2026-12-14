//! Entité `lymaille_agents` (feature `lymaille`) — contrat porté par `./private_agent.sdd`.
//!
//! Table `miryad_lymaille_agents` : les définitions d'agent **privées** d'un utilisateur (seconde
//! ressource de la paire `DEC-19`), qu'il crée, lit, modifie et supprime par REST et MCP hors
//! session de configuration. `OwnerOnly` : le moteur d'accès pose `owner_id` et cloisonne les
//! lignes ; l'identifiant est un identifiant `Private` au sens de `crate::lymaille::identity`
//! (jamais `G_`/`g_`, DSD `DEC-9`). Mêmes colonnes dérivées que `./agent.rs` : la colonne JSON
//! `definition` (une `lymaille::AgentDefinition` complète) est la source de vérité (DSD
//! `DEC-17`), `agent_id`, `kind` et `profile` en sont des copies posées par les hooks.
//!
//! **Aucun contrôle de droit à la sauvegarde** (amendement du 2026-11-22, DSD
//! `miryad-core/lymaille#DEC-32`, qui retire l'amendement du 2026-11-11) : depuis `lymaille`
//! 0.4.0 la définition d'agent **ne porte plus aucun droit** — ni liste de modules, ni droit de
//! Memory, ni toolsets hors restriction de sous-agent. Les hooks ne lisent donc ni le principal
//! de l'appelant (`caller_of`) ni l'état admin, et ne consultent aucune liste de modules réservés
//! (`ADMIN_ONLY_MODULES`) : le contrôle des droits d'accord vit sur les **dépendances des
//! toolsets** (`./private_toolset.sdd`, `../interactive/assemble.sdd`). Une clé `modules` ou
//! `toolsets` d'un JSON hérité est ignorée à la lecture (l'amont n'a pas de
//! `deny_unknown_fields`) et disparaît à la réécriture de la colonne par le hook ; la restriction
//! de toolsets (`toolset_restriction`) d'un sous-agent n'étend jamais la liste du contexte
//! (amont, `Selection`), et `AgentDefinition::validate` l'amont la refuse sur un agent de
//! travail ou de configuration — ce refus remonte en `HookError` sans code, sans citer le prompt.

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::auth::AuthPrincipal;
use crate::lymaille::identity;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;

/// Définition d'agent privée persistée — la table `miryad_lymaille_agents` posée par
/// `../migration.rs`, colonnes du contrat `Must` de `./private_agent.sdd`.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize, utoipa::ToSchema, ts_rs::TS)]
#[ts(rename = "PrivateAgentModel")]
#[sea_orm(table_name = "miryad_lymaille_agents")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate). Facultative
    /// dans le corps (issue #128, ./mod.sdd).
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Propriétaire de la ligne (`miryad_users.id`), posé par l'injection du propriétaire du
    /// moteur d'accès — jamais par le hook. Unicité `(owner_id, agent_id)` par la migration.
    /// Facultative dans le corps (issue #128) : aucun contrôle de droit ne la lit.
    #[serde(default)]
    pub owner_id: i32,
    /// Identifiant de l'agent (privé, jamais `G_`/`g_`), copie dérivée de `definition.id` par les
    /// hooks — libellé de la ressource, unique par propriétaire (contrainte de la migration).
    /// Facultative dans le corps (issue #128).
    #[serde(default)]
    pub agent_id: String,
    /// Nature de l'agent (`work`, `config` ou `sub`), copie dérivée de `definition` par les
    /// hooks — colonne de filtre de la ressource. Facultative dans le corps (issue #128).
    #[serde(default)]
    pub kind: String,
    /// Nom du profil de modèle désigné, copie dérivée de `definition` par les hooks. Facultative
    /// dans le corps (issue #128).
    #[serde(default)]
    pub profile: String,
    /// L'`lymaille::AgentDefinition` complète, colonne JSON : la source de vérité (DSD
    /// `DEC-17`), validée par `before_create` et `before_update`.
    #[schema(value_type = Object)]
    #[ts(as = "::lymaille::AgentDefinition")]
    pub definition: serde_json::Value,
    /// Horodatage de création, posé par le hook de création (aucune entité de la crate ne porte
    /// d'`updated_at`). Facultative dans le corps : la valeur du client est ignorée, l'instant de
    /// création est celui du serveur (issue #128).
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    #[ts(type = "string")]
    pub created_at: DateTimeUtc,
}

/// Aucune relation : la référence au profil est un nom, résolu à l'exécution, sans clé étrangère
/// (couplage lâche, comme `owner_id` des lignes privées).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

impl Entity {
    /// Étape 4 du `Must` de `./private_agent.sdd` : l'identifiant doit être `Private` au sens de
    /// `identity::classify` (DSD `DEC-9`). Distinction par préfixe alignée sur
    /// `./user_context.rs` (arbitrage du 2026-11-06) : `G_`/`g_` → « agent id cannot use the
    /// catalog prefix » ; `H_`/`h_` (dont la casse réservée `h_` rend `ReservedPrefix` au sens de
    /// `classify`, DSD `DEC-27`) → « agent id cannot use the host prefix » ; identifiant invalide
    /// au sens Rhai → « invalid agent id ».
    fn verifier_identifiant(id: &str) -> Result<(), HookError> {
        match identity::classify(id) {
            Ok(identity::IdKind::Private) => Ok(()),
            Ok(identity::IdKind::Catalog) => Err(HookError::new("agent id cannot use the catalog prefix")),
            Ok(identity::IdKind::Host) => Err(HookError::new("agent id cannot use the host prefix")),
            Err(crate::lymaille::error::LymailleError::ReservedPrefix(identifiant)) => {
                if identifiant
                    .get(..2)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("g_"))
                {
                    Err(HookError::new("agent id cannot use the catalog prefix"))
                } else {
                    Err(HookError::new("agent id cannot use the host prefix"))
                }
            }
            Err(_) => Err(HookError::new("invalid agent id")),
        }
    }

    /// Validation des étapes de ./agent.rs, puis dérivation des colonnes — porte commune de
    /// `before_create` (`existing` absent) et `before_update` : les étapes 1 à 5 de ./agent.rs dans
    /// le même ordre, interrompues au premier échec — `definition` objet JSON
    /// présent, désérialisable en `lymaille::AgentDefinition` et validée par sa `validate` (la
    /// cause traverse, jamais le prompt), puis ici `classify = Private`
    /// (`Self::verifier_identifiant`, à la place de l'étape `G_` du catalogue) ; sur une mise à jour
    /// l'identifiant ne change pas et `created_at` reste celui de la ligne existante. Les colonnes
    /// dérivées sont toujours réécrites ; `owner_id` n'est jamais touché (injection du moteur
    /// d'accès). Aucun contrôle de droit ensuite (`Must not` de `./private_agent.sdd`, DEC-32 du
    /// 2026-11-22) : la définition ne porte plus aucun droit, `caller_of` et `check_grants` ne sont
    /// plus appelés ici. La colonne JSON `definition` est resérialisée depuis la définition chargée
    /// (forme canonique amont) : une clé héritée inconnue de `lymaille` 0.4.0 — `modules` en
    /// particulier — est ignorée à la lecture (`deny_unknown_fields` absent amont) et disparaît
    /// ainsi à la réécriture (`Must`, DEC-32 du 2026-11-22).
    fn valider_et_deriver(
        mut active: ActiveModel,
        existing: Option<&Model>,
    ) -> Result<ActiveModel, HookError> {
        let brute = match &active.definition {
            ActiveValue::Set(valeur) | ActiveValue::Unchanged(valeur) if valeur.is_object() => Some(valeur),
            ActiveValue::Set(_) | ActiveValue::Unchanged(_) | ActiveValue::NotSet => None,
        };
        let Some(brute) = brute else {
            return Err(HookError::new("agent definition is required"));
        };
        let definition: ::lymaille::AgentDefinition = serde_json::from_value(brute.clone())
            .map_err(|cause| HookError::new(format!("invalid agent definition: {cause}")))?;
        definition
            .validate()
            .map_err(|cause| HookError::new(format!("invalid agent definition: {cause}")))?;
        // Amendement du 2026-12-03 (DSD `lymaille` `OI-17`) : le prompt est un gabarit, contrôlé
        // à l'écriture (syntaxe seulement). Refus à texte fixe : la cause de lymaille n'est pas citée.
        ::lymaille::check_template("system prompt", definition.prompt())
            .map_err(|_| HookError::new("invalid agent: system prompt template invalid"))?;
        Self::verifier_identifiant(definition.id())?;
        if let Some(ligne) = existing
            && definition.id() != ligne.agent_id.as_str()
        {
            return Err(HookError::new("agent id cannot change"));
        }
        let Ok(serde_json::Value::String(nature)) = serde_json::to_value(definition.kind()) else {
            return Err(HookError::new("invalid agent definition"));
        };
        active.agent_id = ActiveValue::Set(definition.id().to_owned());
        active.kind = ActiveValue::Set(nature);
        // Issue #75 (./private_agent.sdd, amendement du 2026-11-13) : même règle que
        // `../agent.rs` — une définition sans profil explicite pose la chaîne vide dans cette
        // colonne (« suit le profil par défaut de l'hôte », `../interactive/assemble.rs`) ; un
        // profil désigné est copié inchangé. Aucune migration : la colonne reste `String` NOT NULL.
        active.profile = ActiveValue::Set(definition.profile().unwrap_or_default().to_owned());
        match existing {
            Some(ligne) => active.created_at = ActiveValue::Set(ligne.created_at),
            // Issue #128 (./mod.sdd) : `created_at` appartient au serveur — instant courant à la
            // création, quelle que soit la valeur reçue du client.
            None => active.created_at = ActiveValue::Set(chrono::Utc::now()),
        }
        // DEC-32 (2026-11-22) : la colonne est resérialisée depuis la définition chargée — forme
        // canonique amont, d'où toute clé héritée inconnue (`modules`) est absente. Une définition
        // produite par l'amont se resérialise à l'identique : la source de vérité n'est pas
        // altérée pour elle.
        let canonique = serde_json::to_value(&definition)
            .map_err(|cause| HookError::new(format!("invalid agent definition: {cause}")))?;
        active.definition = ActiveValue::Set(canonique);
        Ok(active)
    }
}

/// Métadonnées et hooks de la ressource `lymaille_agents`, lue à l'identique par REST et MCP.
/// Privé (DSD `DEC-19`) : lecture et écriture par le propriétaire seul, l'admin voyant tout par la
/// règle du moteur d'accès.
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "lymaille_agents"
    }

    fn read_policy() -> AccessPolicy {
        AccessPolicy::OwnerOnly
    }

    fn write_policy() -> AccessPolicy {
        AccessPolicy::OwnerOnly
    }

    fn owner_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::OwnerId)
    }

    fn filter_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Kind)
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::AgentId)
    }

    /// Valide la définition et réécrit les colonnes dérivées — voir `Entity::valider_et_deriver`.
    /// Aucun contrôle de droit, aucune lecture en base (`Must not` de `./private_agent.sdd`,
    /// DEC-32) : la validation est pure et le futur rendu est déjà résolu.
    fn before_create<C>(
        _db: &C,
        active: Self::ActiveModel,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        std::future::ready(Entity::valider_et_deriver(active, None))
    }

    /// Mêmes étapes que [`Self::before_create`] sur la nouvelle définition, plus l'identité :
    /// renommer un agent change son identité et est refusé ; `created_at` reste celui de la ligne
    /// existante.
    fn before_update<C>(
        _db: &C,
        active: Self::ActiveModel,
        existing: &Self::Model,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        std::future::ready(Entity::valider_et_deriver(active, Some(existing)))
    }

    // `before_delete` volontairement non surdéclaré : aucun contrôle d'usage, le défaut identité
    // du trait s'applique (./private_agent.sdd).
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;

    /// Connexion simulée pour appeler les hooks depuis les tests : la validation de ce module
    /// est pure et n'émet aucune requête ; une connexion à file vide suffit.
    fn hook_db() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
    }
    use super::Column;
    use super::Entity;
    use super::Model;
    use crate::auth::AuthPrincipal;
    use crate::auth::PrincipalSource;
    use crate::resource::AccessPolicy;
    use crate::resource::MiryadResource;
    use crate::test_pg::test_db;
    use crate::users::resolve_user;
    use ::lymaille::AgentDefinition;
    use ::lymaille::AgentKind;
    use chrono::TimeZone as _;
    use chrono::Utc;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::EntityTrait as _;
    use serde_json::json;

    // ── Fixtures — purement mémoire pour les hooks purs : aucune connexion (position contractuelle
    // après `rest::core::mark_all_set`, avant toute écriture). Les définitions sont sérialisées
    // depuis un `lymaille::AgentDefinition` construit par la bibliothèque elle-même, comme dans
    // `./agent.rs`, pour que le test prouve l'aller-retour de sa forme réelle.

    fn principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: "sujet-de-test".to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    fn principal_sujet(subject: &str) -> AuthPrincipal {
        AuthPrincipal {
            subject: subject.to_string(),
            ..principal()
        }
    }

    /// `AgentDefinition` sérialisée — la colonne `definition` est construite par la bibliothèque
    /// elle-même, jamais à la main.
    fn definition(id: &str, kind: AgentKind, prompt: &str, profile: &str) -> serde_json::Value {
        serde_json::to_value(
            AgentDefinition::new(id.to_string(), kind, prompt.to_string()).with_profile(profile.to_string()),
        )
        .expect("la fixture se sérialise")
    }

    /// `ActiveModel` dans la forme qui atteint le hook : colonnes dérivées fausses (le hook doit
    /// les réécrire), `definition` posée, clé, propriétaire et horodatage non posés. `owner_id`
    /// n'est jamais posé par le hook : c'est l'injection du propriétaire du moteur d'accès.
    fn active_avec(definition: serde_json::Value) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            owner_id: NotSet,
            agent_id: Set("faux-agent".to_string()),
            kind: Set("faux-kind".to_string()),
            profile: Set("faux-profil".to_string()),
            definition: Set(definition),
            created_at: NotSet,
        }
    }

    /// `AgentDefinition` **sans profil explicite** (`lymaille` 0.3.0 : `new` sans `with_profile`),
    /// sérialisée par la bibliothèque elle-même — fixture du Scenario « une définition privée sans
    /// profil donne une colonne profile vide » (issue #75).
    fn definition_sans_profil(id: &str, kind: AgentKind, prompt: &str) -> serde_json::Value {
        serde_json::to_value(AgentDefinition::new(id.to_string(), kind, prompt.to_string()))
            .expect("la fixture se sérialise")
    }

    /// Ligne existante des hooks `before_update`.
    fn modele(owner_id: i32, agent_id: &str) -> Model {
        Model {
            id: 1,
            owner_id,
            agent_id: agent_id.to_string(),
            kind: "sub".to_string(),
            profile: "qwen".to_string(),
            definition: definition(agent_id, AgentKind::Sub, "prompt d'origine", "qwen"),
            created_at: Utc.with_ymd_and_hms(2026, 11, 1, 12, 0, 0).unwrap(),
        }
    }

    /// Métadonnées `Must` : `OwnerOnly` en lecture comme en écriture, colonne propriétaire
    /// `owner_id`, filtre sur `kind`, libellé `agent_id`.
    #[test]
    fn politiques_de_la_ressource_privee() {
        assert_eq!(Entity::resource_name(), "lymaille_agents");
        assert_eq!(Entity::read_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::OwnerOnly);
        assert!(matches!(Entity::owner_column(), Some(Column::OwnerId)));
        assert!(matches!(Entity::filter_column(), Some(Column::Kind)));
        assert!(matches!(Entity::label_column(), Some(Column::AgentId)));
    }

    /// Scenario « un agent privé valide est accepté » : la définition `triage` (id privé) passe,
    /// les colonnes fausses de l'entrée sont réécrites depuis la définition, et `created_at` est
    /// posé quand il manque.
    #[tokio::test]
    async fn before_create_accepte_un_agent_prive_valide_et_derive_les_colonnes() {
        // Depuis DEC-32 (`lymaille` 0.4.0) le hook ne lit plus rien en base : `hook_db()` (file
        // de requêtes vide) prouve qu'aucune lecture n'est émise ici.
        let db = hook_db();
        let rendu = Entity::before_create(
            &db,
            active_avec(definition("triage", AgentKind::Sub, "trie", "qwen")),
            &principal(),
        )
        .await
        .expect("une définition `triage` à l'identifiant privé est acceptée");
        assert_eq!(
            rendu.agent_id,
            Set("triage".to_string()),
            "`agent_id` est la copie dérivée de `definition.id`"
        );
        assert_eq!(
            rendu.kind,
            Set("sub".to_string()),
            "`kind` est la copie dérivée de la nature de la définition"
        );
        assert_eq!(
            rendu.profile,
            Set("qwen".to_string()),
            "`profile` est la copie dérivée du profil désigné"
        );
        assert!(
            matches!(rendu.owner_id, NotSet),
            "`owner_id` n'est jamais touché par le hook : {:?}",
            rendu.owner_id
        );
        assert!(
            matches!(rendu.created_at, Set(_)),
            "`created_at` est posé par le hook de création quand il est absent"
        );
    }

    /// Scenario « une définition privée sans profil donne une colonne profile vide » (issue #75,
    /// amendement du 2026-11-13 de `./private_agent.sdd`) : une définition `triage` sans profil
    /// explicite rend `profile = ""` (« suit le profil par défaut de l'hôte ») ; la moitié
    /// « avec un profil `qwen`, `profile = "qwen"` » est verrouillée par
    /// `before_create_accepte_un_agent_prive_valide_et_derive_les_colonnes`.
    #[tokio::test]
    async fn une_definition_privee_sans_profil_donne_une_colonne_profile_vide() {
        // Depuis DEC-32 (`lymaille` 0.4.0) le hook ne lit plus rien en base : `hook_db()` (file
        // de requêtes vide) prouve qu'aucune lecture n'est émise ici.
        let db = hook_db();
        let brute = definition_sans_profil("triage", AgentKind::Sub, "trie");
        let rendu = Entity::before_create(&db, active_avec(brute.clone()), &principal())
            .await
            .expect("une définition privée sans profil est acceptée");
        assert_eq!(
            rendu.agent_id,
            Set("triage".to_string()),
            "`agent_id` reste la copie dérivée de `definition.id`"
        );
        assert_eq!(
            rendu.profile,
            Set(String::new()),
            "sans profil explicite, la colonne dérivée est la chaîne vide (suit le défaut de l'hôte)"
        );
        assert_eq!(
            rendu.definition,
            Set(brute),
            "la colonne JSON `definition`, source de vérité, n'est pas modifiée"
        );
    }

    /// Scenario « le préfixe catalogue est refusé » : `G_triage` (`Catalog`) puis `g_triage`
    /// (`ReservedPrefix`) sont refusés par le même message, sans code `MRD-*` (`Must` étape 4 :
    /// `classify` doit rendre `Private`).
    #[tokio::test]
    async fn before_create_refuse_le_prefixe_catalogue() {
        for id in ["G_triage", "g_triage"] {
            let rendu = Entity::before_create(
                &hook_db(),
                active_avec(definition(id, AgentKind::Sub, "trie", "qwen")),
                &principal(),
            )
            .await;
            match rendu {
                Err(erreur) => {
                    assert!(
                        erreur.code.is_none(),
                        "un `HookError` de la crate ne porte aucun code : {erreur:?}"
                    );
                    assert_eq!(
                        erreur.message, "agent id cannot use the catalog prefix",
                        "l'identifiant {id} n'est pas privé"
                    );
                }
                Ok(_) => panic!("la définition d'id {id} devait être refusée"),
            }
        }
    }

    /// Scenario « le préfixe hôte est refusé » (moitié majuscule, arbitré le 2026-11-06) :
    /// `H_triage` (`classify` = `Host`, DSD `DEC-27`) est refusé sous le message contractualisé
    /// « agent id cannot use the host prefix », sans code `MRD-*` (`Must` étape 4).
    #[tokio::test]
    async fn before_create_refuse_un_identifiant_hote() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(definition("H_triage", AgentKind::Sub, "trie", "qwen")),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(
                    erreur.code.is_none(),
                    "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                );
                assert_eq!(
                    erreur.message, "agent id cannot use the host prefix",
                    "`H_triage` porte le préfixe hôte"
                );
            }
            Ok(_) => panic!("`H_triage` est un identifiant résolu par l'hôte, jamais écrit ici"),
        }
    }

    /// Scenario « le préfixe hôte est refusé » (moitié minuscule, alignement arbitré le
    /// 2026-11-06 sur `./user_context.sdd`) : `h_triage` — `ReservedPrefix` au sens de `classify`,
    /// préfixe `h_` — est refusé sous le **même** message que `H_triage`, « agent id cannot use
    /// the host prefix », et non sous « catalog prefix ».
    #[tokio::test]
    async fn before_create_refuse_le_prefixe_hote_minuscule() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(definition("h_triage", AgentKind::Sub, "trie", "qwen")),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(
                    erreur.code.is_none(),
                    "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                );
                assert_eq!(
                    erreur.message, "agent id cannot use the host prefix",
                    "`h_triage` porte le préfixe hôte sous casse réservée, pas le préfixe \
                     catalogue"
                );
            }
            Ok(_) => panic!("`h_triage` porte le préfixe hôte réservé, jamais écrit ici"),
        }
    }

    /// `Must` (étape 1 des étapes de ./agent.sdd) : `definition` absente ou non objet est refusée
    /// avant toute désérialisation.
    #[tokio::test]
    async fn before_create_refuse_une_definition_absente_ou_non_objet() {
        let sans = ActiveModel {
            definition: NotSet,
            ..active_avec(serde_json::Value::Null)
        };
        match Entity::before_create(&hook_db(), sans, &principal()).await {
            Err(erreur) => assert_eq!(erreur.message, "agent definition is required"),
            Ok(_) => panic!("une `definition` `NotSet` doit être refusée"),
        }
        match Entity::before_create(
            &hook_db(),
            active_avec(json!(["pas", "un", "objet"])),
            &principal(),
        )
        .await
        {
            Err(erreur) => assert_eq!(erreur.message, "agent definition is required"),
            Ok(_) => panic!("une `definition` non objet doit être refusée"),
        }
    }

    /// `Must` (étape 3 des étapes de ./agent.sdd) / `Must not` : une définition que
    /// `AgentDefinition::validate` refuse est rejetée avec la cause de lymaille, et le prompt ne
    /// traverse jamais le message.
    #[tokio::test]
    async fn before_create_refuse_une_definition_invalide_sans_citer_le_prompt() {
        let prompt = "prompt-a-ne-jamais-citer-9f3c";
        let refusee = AgentDefinition::new("triage".to_string(), AgentKind::Sub, prompt.to_string())
            .with_profile("qwen".to_string())
            .with_delegable(vec!["sous".to_string()]);
        // `validate` refuse : un sous-agent ne peut déclarer de sous-agent délégable.
        assert!(
            refusee.validate().is_err(),
            "précondition : la fixture est bien refusée par `AgentDefinition::validate`"
        );
        let valeur = serde_json::to_value(refusee).expect("la fixture se sérialise");
        match Entity::before_create(&hook_db(), active_avec(valeur), &principal()).await {
            Err(erreur) => {
                assert!(
                    erreur.message.starts_with("invalid agent definition:"),
                    "la cause de lymaille est citée : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains(prompt),
                    "le prompt ne traverse jamais un `HookError` : {erreur:?}"
                );
            }
            Ok(_) => panic!("la définition refusée par `validate` devait être rejetée"),
        }
    }

    /// Scenario « un prompt au gabarit invalide est refusé à l'écriture » (création) : le refus
    /// rend le texte fixe, sans aucune ligne du gabarit.
    #[tokio::test]
    async fn before_create_refuse_un_prompt_au_gabarit_invalide() {
        let valeur = definition(
            "triage",
            AgentKind::Sub,
            "Bonjour {{#if cluster}} sans fin",
            "qwen",
        );
        match Entity::before_create(&hook_db(), active_avec(valeur), &principal()).await {
            Err(erreur) => {
                assert_eq!(erreur.message, "invalid agent: system prompt template invalid");
                assert!(
                    !erreur.message.contains("{{"),
                    "aucune ligne du gabarit : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains("sans fin"),
                    "aucune ligne du gabarit : {erreur:?}"
                );
            }
            Ok(_) => panic!("un prompt au gabarit invalide doit être refusé à la création"),
        }
    }

    /// Scenario « un prompt au gabarit invalide est refusé à l'écriture » (mise à jour).
    #[tokio::test]
    async fn before_update_refuse_un_prompt_au_gabarit_invalide() {
        let valeur = definition(
            "triage",
            AgentKind::Sub,
            "Bonjour {{#if cluster}} sans fin",
            "qwen",
        );
        match Entity::before_update(
            &hook_db(),
            active_avec(valeur),
            &modele(1, "triage"),
            &principal(),
        )
        .await
        {
            Err(erreur) => {
                assert_eq!(erreur.message, "invalid agent: system prompt template invalid");
                assert!(
                    !erreur.message.contains("{{"),
                    "aucune ligne du gabarit : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains("sans fin"),
                    "aucune ligne du gabarit : {erreur:?}"
                );
            }
            Ok(_) => panic!("un prompt au gabarit invalide doit être refusé à la mise à jour"),
        }
    }

    /// Scenario « un prompt sans `{{` est accepté » : création et mise à jour.
    #[tokio::test]
    async fn prompt_sans_accolades_est_accepte() {
        let creation = definition("triage", AgentKind::Sub, "trie les tickets", "qwen");
        if let Err(erreur) = Entity::before_create(&hook_db(), active_avec(creation), &principal()).await {
            panic!("un prompt sans `{{` doit être accepté à la création : {erreur:?}");
        }
        let maj = definition("triage", AgentKind::Sub, "trie les tickets", "qwen");
        if let Err(erreur) =
            Entity::before_update(&hook_db(), active_avec(maj), &modele(1, "triage"), &principal()).await
        {
            panic!("un prompt sans `{{` doit être accepté à la mise à jour : {erreur:?}");
        }
    }

    /// Scenario « un prompt au gabarit valide est accepté » : création et mise à jour.
    #[tokio::test]
    async fn prompt_au_gabarit_valide_est_accepte() {
        let prompt = "Bonjour {{context.params.cluster}}";
        let creation = definition("triage", AgentKind::Sub, prompt, "qwen");
        if let Err(erreur) = Entity::before_create(&hook_db(), active_avec(creation), &principal()).await {
            panic!("un gabarit valide doit être accepté à la création : {erreur:?}");
        }
        let maj = definition("triage", AgentKind::Sub, prompt, "qwen");
        if let Err(erreur) =
            Entity::before_update(&hook_db(), active_avec(maj), &modele(1, "triage"), &principal()).await
        {
            panic!("un gabarit valide doit être accepté à la mise à jour : {erreur:?}");
        }
    }

    /// Scenario « renommer est refusé » : la nouvelle définition d'id `y` ne doit pas être
    /// acceptée sur la ligne `x`.
    #[tokio::test]
    async fn before_update_refuse_un_renommage() {
        let rendu = Entity::before_update(
            &hook_db(),
            active_avec(definition("y", AgentKind::Sub, "trie", "qwen")),
            &modele(1, "x"),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code `MRD-*` sur un `HookError`");
                assert_eq!(erreur.message, "agent id cannot change");
            }
            Ok(_) => panic!("renommer un agent change son identité : la mise à jour est refusée"),
        }
    }

    /// `Must` (`before_update`, étapes de ./agent.sdd) : une mise à jour qui garde l'id derive
    /// les colonnes et laisse `created_at` à celui de la ligne existante.
    #[tokio::test]
    async fn before_update_derive_les_colonnes_et_conserve_la_date_de_creation() {
        // Depuis DEC-32 (`lymaille` 0.4.0) le hook ne lit plus rien en base : `hook_db()` (file
        // de requêtes vide) prouve qu'aucune lecture n'est émise ici.
        let db = hook_db();
        let existing = modele(1, "x");
        let rendu = Entity::before_update(
            &db,
            active_avec(definition("x", AgentKind::Sub, "trie affiné", "qwen")),
            &existing,
            &principal(),
        )
        .await
        .expect("une mise à jour qui garde l'id est acceptée");
        assert_eq!(rendu.agent_id, Set("x".to_string()));
        assert_eq!(rendu.kind, Set("sub".to_string()));
        assert_eq!(rendu.profile, Set("qwen".to_string()));
        assert_eq!(
            rendu.created_at,
            Set(existing.created_at),
            "`created_at` reste celui de la ligne existante"
        );
    }

    /// Scenario « une définition héritée avec une clé `modules` est acceptée et la clé ignorée »
    /// (amendement du 2026-11-22, DEC-32 de `./private_agent.sdd`) : un JSON de définition valide
    /// portant en plus `"modules": ["secrets"]` est accepté — `lymaille` 0.4.0 ignore la clé
    /// inconnue à la désérialisation (aucun `deny_unknown_fields` amont) et la définition ne porte
    /// plus aucun droit. `hook_db` (file de requêtes vide) prouve « aucune lecture de groupe » :
    /// toute lecture du hook — `caller_of` ou autre — échouerait sur la connexion simulée. La clé
    /// disparaît à la réécriture : la colonne rendue, resérialisée depuis la définition chargée,
    /// ne la porte plus.
    #[tokio::test]
    async fn une_definition_heritee_avec_une_cle_modules_est_acceptee_et_la_cle_ignoree() {
        let mut heritage = definition("triage", AgentKind::Sub, "trie", "qwen");
        heritage
            .as_object_mut()
            .expect("la fixture est un objet JSON")
            .insert("modules".to_string(), json!(["secrets"]));
        let rendu = Entity::before_create(&hook_db(), active_avec(heritage), &principal())
            .await
            .expect("la clé héritée `modules` est ignorée : le hook ne lit aucun groupe et accepte");
        let brute = match rendu.definition {
            Set(valeur) => valeur,
            autre => panic!("la colonne `definition` est posée par le hook : {autre:?}"),
        };
        assert!(
            brute.get("modules").is_none(),
            "la clé `modules` héritée disparaît à la réécriture : {brute}"
        );
        assert_eq!(
            rendu.agent_id,
            Set("triage".to_string()),
            "les colonnes dérivées sont posées comme pour toute définition valide"
        );
    }

    /// Scenario « une restriction de toolsets sur un agent de travail est refusée » (amendement
    /// du 2026-11-22, DEC-32 de `./private_agent.sdd`) : `toolset_restriction` est réservée au
    /// sous-agent — `AgentDefinition::validate` amont la refuse sur une nature `work` (les
    /// toolsets d'un agent de travail sont ceux du `ToolsetContext`), et ce refus traverse en
    /// `HookError` sans code `MRD-*`, sans citer le prompt.
    #[tokio::test]
    async fn une_restriction_de_toolsets_sur_un_agent_de_travail_est_refusee() {
        let prompt = "prompt-a-ne-jamais-citer-7e55";
        let restreinte = AgentDefinition::new("opera".to_string(), AgentKind::Work, prompt.to_string())
            .with_toolset_restriction(vec!["git".to_string()]);
        assert!(
            restreinte.validate().is_err(),
            "précondition : `AgentDefinition::validate` refuse la restriction sur un agent de travail"
        );
        let valeur = serde_json::to_value(restreinte).expect("la fixture se sérialise");
        match Entity::before_create(&hook_db(), active_avec(valeur), &principal()).await {
            Err(erreur) => {
                assert!(
                    erreur.code.is_none(),
                    "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                );
                assert!(
                    erreur.message.starts_with("invalid agent definition:"),
                    "la cause amont de refus traverse : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains(prompt),
                    "le prompt ne traverse jamais un `HookError` : {erreur:?}"
                );
            }
            Ok(_) => panic!("un agent de travail portant une restriction de toolsets doit être refusé"),
        }
    }

    /// Scenario « chacun ne voit que ses agents » : `alice` et `bob` ont chacun un agent `x`, et
    /// la liste de chacun ne rend que sa ligne (`OwnerOnly` + colonne propriétaire, tranchés par
    /// le moteur d'accès, pas par le hook — même motif que `./user_context.rs`).
    #[tokio::test]
    async fn chacun_ne_liste_que_ses_agents() {
        let db = test_db().await;
        let alice = resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice");
        let bob = resolve_user(&db, "bob", None).await.expect("compte local de bob");
        for compte in [&alice, &bob] {
            Entity::insert(ActiveModel {
                id: NotSet,
                owner_id: Set(compte.id),
                agent_id: Set("x".to_string()),
                kind: Set("sub".to_string()),
                profile: Set("qwen".to_string()),
                definition: Set(definition("x", AgentKind::Sub, "trie", "qwen")),
                created_at: Set(Utc::now()),
            })
            .exec(&db)
            .await
            .expect("l'agent `x` est inséré pour chaque propriétaire");
        }
        for (appelee, proprietaire) in [("alice", alice.id), ("bob", bob.id)] {
            let vue = crate::rest::core::list::<Entity>(
                &db,
                &principal_sujet(appelee),
                Some(1),
                Some(50),
                None,
                crate::query::ListQuery::default(),
            )
            .await
            .expect("la liste de l'appelante aboutit");
            assert_eq!(vue.total_items, 1, "`{appelee}` ne voit qu'une ligne");
            assert!(
                vue.items.iter().all(|ligne| ligne.owner_id == proprietaire),
                "`{appelee}` ne voit que ses lignes"
            );
        }
    }

    /// Scenario « `resource_openapi` compile et décrit la ressource » (issue #79, amendement du
    /// 2026-11-13 de `./private_agent.sdd`) : l'appel compile (le `Model` dérive `utoipa::ToSchema`),
    /// le schéma porte toutes les colonnes, `created_at` est un `string`/`date-time` et
    /// `definition` est un objet libre sans propriétés.
    #[test]
    fn resource_openapi_compile_et_decrit_ressource() {
        let fragment = crate::rest::openapi::resource_openapi::<Entity>();
        let json = serde_json::to_value(&fragment).expect("le fragment OpenAPI se sérialise");
        let schema = json
            .get("components")
            .and_then(|c| c.get("schemas"))
            .and_then(|s| s.get("LymailleAgents"))
            .unwrap_or_else(|| panic!("le schéma du `Model` figure dans les composants : {json}"));
        let proprietes = schema["properties"]
            .as_object()
            .expect("le schéma du `Model` porte ses propriétés");
        for colonne in [
            "id",
            "owner_id",
            "agent_id",
            "kind",
            "profile",
            "definition",
            "created_at",
        ] {
            assert!(
                proprietes.contains_key(colonne),
                "colonne {colonne} absente du schéma : {schema}"
            );
        }
        assert_eq!(proprietes["created_at"]["type"], "string");
        assert_eq!(proprietes["created_at"]["format"], "date-time");
        assert_eq!(
            proprietes["definition"]["type"], "object",
            "`definition` est décrite en objet libre"
        );
        assert!(
            proprietes["definition"].get("properties").is_none(),
            "l'objet libre de `definition` ne détaille aucune propriété : {}",
            proprietes["definition"]
        );
    }

    /// Scenario « l'export TypeScript du Model correspond à la sérialisation » (issue #72,
    /// `./private_agent.sdd`) : la déclaration `private_agent.ts` écrite par `export_typescript` de
    /// `../interactive/event.sdd` porte exactement les colonnes du `Model` — chaque clé du JSON
    /// du `Model` sérialisé est une propriété, et aucune propriété n'est en trop — avec `number`
    /// pour les entiers, `string` pour la date et la colonne JSON typée par le type de
    /// `lymaille` correspondant. La sérialisation du `Model` n'a pas changé (mêmes clés, mêmes
    /// valeurs : le JSON est celui des colonnes, vérifié par l'égalité des ensembles).
    #[test]
    fn lexport_typescript_du_modele_correspond_a_la_serialisation() {
        let dir = crate::lymaille::interactive::event::tests::scratch_dir("export-private_agent");
        let rendu = crate::lymaille::interactive::event::export_typescript(&dir)
            .expect("l'export TypeScript réussit");
        let chemin = dir.join("PrivateAgentModel.ts");
        assert!(
            rendu.contains(&chemin),
            "`private_agent.ts` est dans les chemins rendus"
        );
        let texte = std::fs::read_to_string(&chemin).expect("`private_agent.ts` s'écrit et se relit");
        assert!(
            texte.contains("export type PrivateAgentModel = {"),
            "la déclaration porte le nom distinct `PrivateAgentModel`, pas le simple `Model` : {texte}"
        );
        let modele = modele(1, "prive");
        let json = serde_json::to_value(&modele).expect("le Model sérialise");
        let champs = crate::lymaille::interactive::event::tests::decl_fields(&texte);
        let noms: std::collections::BTreeSet<&str> = champs.iter().map(|(nom, ..)| nom.as_str()).collect();
        let cles: std::collections::BTreeSet<&str> = json
            .as_object()
            .expect("le Model sérialise en objet")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            noms, cles,
            "les propriétés de la déclaration sont exactement les clés du JSON sérialisé"
        );
        let type_de = |nom: &str| -> &str {
            champs
                .iter()
                .find(|(champ, ..)| champ == nom)
                .map_or_else(|| panic!("la colonne {nom} est déclarée"), |(.., ty)| ty.as_str())
        };
        assert_eq!(type_de("id"), "number", "l'entier `id` est un number");
        assert_eq!(
            type_de("created_at"),
            "string",
            "la date `created_at` (`DateTimeUtc`) est une string RFC 3339"
        );
        assert_eq!(
            type_de("definition"),
            "AgentDefinition",
            "colonne definition typée AgentDefinition dans la déclaration"
        );
        assert_eq!(
            type_de("owner_id"),
            "number",
            "colonne owner_id typée number dans la déclaration"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Issue #128 — Scenario « le corps minimal suffit et les dates sont celles du serveur »
    /// (`./private_agent.sdd`) : un corps sans `id`, `created_at`, `owner_id` ni colonnes dérivées
    /// (`agent_id`, `kind`, `profile`) se désérialise en `Model` et crée ; le même corps portant un
    /// `created_at` du passé met à jour sans que la date bouge — l'instant de création est celui
    /// du hook, la valeur du client est ignorée, les colonnes dérivées sont remplies. Aucun
    /// contrôle de droit ne lit `owner_id` dans le corps.
    #[tokio::test]
    async fn le_corps_minimal_suffit_et_les_dates_sont_celles_du_serveur() {
        use sea_orm::IntoActiveModel as _;
        let definition = definition("triage", AgentKind::Sub, "trie", "qwen");
        let corps = json!({ "definition": definition.clone() });
        let modelee: Model = serde_json::from_value(corps.clone()).expect("le corps minimal se désérialise");
        let rendu = Entity::before_create(&hook_db(), modelee.into_active_model(), &principal())
            .await
            .expect("le corps minimal crée");
        let cree = match rendu.created_at {
            Set(at) => at,
            autre => panic!("`created_at` est posé par le serveur : {autre:?}"),
        };
        let maintenant = Utc::now();
        assert!(
            cree <= maintenant,
            "`created_at` ne dépasse pas l'instant : {cree}"
        );
        assert!(
            maintenant.signed_duration_since(cree).num_seconds() < 60,
            "`created_at` est l'instant de création : {cree}"
        );
        assert_eq!(
            rendu.agent_id,
            Set("triage".to_string()),
            "colonne dérivée remplie"
        );
        assert_eq!(rendu.kind, Set("sub".to_string()), "colonne dérivée remplie");
        assert_eq!(rendu.profile, Set("qwen".to_string()), "colonne dérivée remplie");
        let mut corps_avec_date = corps;
        corps_avec_date["created_at"] = json!("2020-01-01T00:00:00Z");
        let modelee_avec_date: Model =
            serde_json::from_value(corps_avec_date).expect("le corps avec une date du passé se désérialise");
        let existing = Model {
            id: 1,
            owner_id: 7,
            agent_id: "triage".to_string(),
            kind: "sub".to_string(),
            profile: "qwen".to_string(),
            definition,
            created_at: cree,
        };
        let rendu_maj = Entity::before_update(
            &hook_db(),
            modelee_avec_date.into_active_model(),
            &existing,
            &principal(),
        )
        .await
        .expect("la mise à jour avec le même corps réussit");
        assert_eq!(
            rendu_maj.created_at,
            Set(cree),
            "`created_at` reste l'instant de création, la valeur du client est ignorée"
        );
    }
}
