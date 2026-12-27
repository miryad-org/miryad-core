//! Entité `lymaille_context_types` (feature `lymaille`) — contrat porté par
//! `./private_context_type.sdd`.
//!
//! Table `miryad_lymaille_user_context_types` : les types de contexte **personnels** d'un
//! utilisateur (seconde ressource de la paire des types de contexte, DSD
//! `miryad-core/lymaille#DEC-39`), qu'il crée, lit, modifie et supprime par REST et MCP.
//! `OwnerOnly` : le moteur d'accès pose `owner_id` et cloisonne les lignes ; le nom suit la
//! grammaire de `lymaille` 0.2.0 (`[A-Za-z0-9_-]+`) et refuse les préfixes `G_`/`H_` au sens de
//! `crate::lymaille::identity` (portes `./private_agent.sdd`, `./user_context.rs`). Mêmes hooks
//! que `./context_type.rs` — la colonne JSON `active`/`draft` (un `lymaille::ContextType`) est la
//! source de vérité (DSD `DEC-18`), `name` et `version` en sont des copies dérivées par les hooks
//! — sauf deux choses : `classify(name)` doit rendre `Private`, et il n'y a **aucune** colonne
//! `script_grants` : un type privé n'accorde aucun droit de script. `allowed_agents` accepte des
//! agents privés comme de catalogue (aucun contrôle de classe ici, comme au catalogue).
//!
//! L'unicité `(owner_id, name)` est posée par la migration
//! (`../migration.rs`, amendement du 2026-12-27, tâche 0.11.0 de `../migration.sdd`).

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::auth::AuthPrincipal;
use crate::lymaille::identity;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;

/// Type de contexte privé persisté — la table `miryad_lymaille_user_context_types` posée par
/// `../migration.rs` (amendement du 2026-12-27, DSD `DEC-39`), colonnes du contrat `Must` de
/// `./private_context_type.sdd`. Aucune colonne `script_grants` : un type privé n'accorde aucun
/// droit de script.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize, utoipa::ToSchema, ts_rs::TS)]
#[ts(rename = "PrivateContextTypeModel")]
#[sea_orm(table_name = "miryad_lymaille_user_context_types")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate). Facultative
    /// dans le corps (issue #128, ./mod.sdd).
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Propriétaire de la ligne (`miryad_users.id`), posé par l'injection du propriétaire du
    /// moteur d'accès — jamais par le hook. Unicité `(owner_id, name)` par la migration.
    /// Facultative dans le corps (issue #128).
    #[serde(default)]
    pub owner_id: i32,
    /// Nom du type de contexte (grammaire `lymaille` 0.2.0 `[A-Za-z0-9_-]+`, préfixes `G_`/`H_`
    /// refusés — porte `Private` de `./private_agent.sdd`), copie dérivée du `name` de ses
    /// versions par les hooks — libellé de la ressource, unique par propriétaire (contrainte de la
    /// migration). Facultative dans le corps (issue #128).
    #[serde(default)]
    pub name: String,
    /// Version sémantique de la version active (à défaut du brouillon), copie dérivée par les
    /// hooks. Facultative dans le corps (issue #128).
    #[serde(default)]
    pub version: String,
    /// Ensemble des agents autorisés à l'ouverture, tableau JSON d'identifiants (DSD `DEC-28`) :
    /// comme au catalogue, des agents privés comme de catalogue — aucun contrôle de classe ici.
    /// L'agent par défaut doit être membre de cet ensemble ; un agent explicite hors de l'ensemble
    /// est refusé à l'ouverture (`mcp_access`/`assemble`, hors de cette entité).
    #[schema(value_type = Object)]
    #[ts(type = "string[]")]
    pub allowed_agents: serde_json::Value,
    /// Le `lymaille::ContextType` actif, colonne JSON nullable — `None` tant qu'aucune version
    /// n'est activée (DSD `DEC-18`).
    #[schema(value_type = Object)]
    #[ts(as = "Option<::lymaille::ContextType>")]
    pub active: Option<serde_json::Value>,
    /// Le `lymaille::ContextType` en brouillon, colonne JSON nullable — jamais lu comme version
    /// active (DSD `DEC-18`).
    #[schema(value_type = Object)]
    #[ts(as = "Option<::lymaille::ContextType>")]
    pub draft: Option<serde_json::Value>,
    /// Horodatage de création, posé par le hook de création. Facultative dans le corps : la valeur
    /// du client est ignorée, l'instant de création est celui du serveur (issue #128).
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    #[ts(type = "string")]
    pub created_at: DateTimeUtc,
}

/// Aucune relation : les versions vivent dans la même ligne, l'inclusion d'un autre type est un
/// nom porté par le JSON, sans clé étrangère (couplage lâche, comme `owner_id` des lignes
/// privées).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

impl Entity {
    /// Version réellement présente d'une colonne `Option<Json>` : posée (ou inchangée), non
    /// `None`, non `null` JSON — `Must` hérité de `./context_type.sdd`.
    fn version_presents(valeur: &ActiveValue<Option<serde_json::Value>>) -> Option<&serde_json::Value> {
        match valeur {
            ActiveValue::Set(alhee) | ActiveValue::Unchanged(alhee) => {
                alhee.as_ref().filter(|version| !version.is_null())
            }
            ActiveValue::NotSet => None,
        }
    }

    /// La version se désérialise en `lymaille::ContextType` — le constructeur compile le schéma
    /// et vérifie la grammaire du nom (`[A-Za-z0-9_-]+` de `lymaille` 0.2.0), un schéma invalide
    /// est donc refusé ici. La cause est la variante typée de `lymaille` rendue par ses affichages
    /// fixes, qui ne citent jamais le schéma (`Must not`).
    fn charger(brute: &serde_json::Value) -> Result<::lymaille::ContextType, HookError> {
        serde_json::from_value(brute.clone())
            .map_err(|cause| HookError::new(format!("invalid context type: {cause}")))
    }

    /// Champ texte lu dans la forme sérialisée : `ContextType` ne rend `name` et `version` que
    /// partiellement (accesseurs `default_agent`/`session_kind` depuis `lymaille` 0.2.0) — la
    /// colonne `name` est la copie de la clé de l'objet JSON, source de vérité. Le refus n'est
    /// qu'un garde-fou sans `unwrap`.
    fn champ_texte(brute: &serde_json::Value, champ: &str) -> Result<String, HookError> {
        brute
            .get(champ)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| HookError::new(format!("invalid context type: no `{champ}` in the stored form")))
    }

    /// Porte `DEC-28` héritée de la colonne restante : `allowed_agents` posé
    /// (`ActiveValue::NotSet` compte comme absent et refuse) et tableau JSON de chaînes — les
    /// identifiants nus, jamais un objet ni un mixte avec des nombres. Comme au catalogue, des
    /// agents privés comme de catalogue (`Must` de `./private_context_type.sdd`) : aucun contrôle
    /// de classe ici. Rend la liste pour le contrôle d'appartenance de l'agent par défaut.
    fn liste_autorisee(active: &ActiveModel) -> Result<Vec<String>, HookError> {
        let brute = match &active.allowed_agents {
            ActiveValue::Set(agents) | ActiveValue::Unchanged(agents) => agents,
            ActiveValue::NotSet => {
                return Err(HookError::new(
                    "context type allowed agents must be an array of agent names",
                ));
            }
        };
        brute
            .as_array()
            .filter(|agents| agents.iter().all(serde_json::Value::is_string))
            .map(|agents| {
                agents
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .ok_or_else(|| HookError::new("context type allowed agents must be an array of agent names"))
    }

    /// Porte `Private` de `./private_agent.sdd` adaptée (arbitrage du 2026-11-06 sur
    /// `./user_context.rs`) : le nom doit être `Private` au sens de `identity::classify` (DSD
    /// `DEC-9`). Distinction par préfixe : `G_`/`g_` → « context type name cannot use the catalog
    /// prefix » ; `H_`/`h_` (dont la casse réservée `h_` rend `ReservedPrefix` au sens de
    /// `classify`, DSD `DEC-27`) → « context type name cannot use the host prefix » ; nom invalide
    /// au sens Rhai → « invalid context type name ».
    fn verifier_nom(nom: &str) -> Result<(), HookError> {
        match identity::classify(nom) {
            Ok(identity::IdKind::Private) => Ok(()),
            Ok(identity::IdKind::Catalog) => {
                Err(HookError::new("context type name cannot use the catalog prefix"))
            }
            Ok(identity::IdKind::Host) => {
                Err(HookError::new("context type name cannot use the host prefix"))
            }
            Err(crate::lymaille::error::LymailleError::ReservedPrefix(identifiant)) => {
                if identifiant
                    .get(..2)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("g_"))
                {
                    Err(HookError::new("context type name cannot use the catalog prefix"))
                } else {
                    Err(HookError::new("context type name cannot use the host prefix"))
                }
            }
            Err(_) => Err(HookError::new("invalid context type name")),
        }
    }

    /// Porte commune de `before_create` (`existing` absent) et `before_update`, dans l'ordre du
    /// `Must` hérité de `./context_type.sdd`, interrompue au premier échec : au moins une version ;
    /// la porte `DEC-28` (`allowed_agents` posé et tableau de chaînes) ; `classify(name) ==
    /// Private` (`Self::verifier_nom`, à la place de la porte `G_` du catalogue — préfixes `G_` et
    /// `H_` refusés, `Must` de `./private_context_type.sdd`) ; chaque version non nulle
    /// désérialisée en `lymaille::ContextType` (le constructeur compile le schéma et vérifie la
    /// grammaire du nom) et, si le type porte un `default_agent`, appartenance à l'ensemble
    /// autorisé par comparaison de chaînes exacte ; sur une mise à jour `name` ne change pas.
    /// `name` et `version` (celle de l'active, à défaut du brouillon) sont toujours réécrits ;
    /// `allowed_agents` traverse l'`ActiveModel` inchangé. **Aucune** colonne `script_grants` :
    /// aucune relecture de toolset, aucune porte de droits — la validation est pure et le futur
    /// rendu est déjà résolu (motif de `./private_agent.rs`, DEC-32). L'existence de l'agent dans
    /// le catalogue et la cohérence de la nature sont contrôlées à l'ouverture par
    /// `lymaille::resolve_start` (`../interactive/manager.sdd`), pas ici.
    fn valider_et_deriver(
        mut active: ActiveModel,
        existing: Option<&Model>,
    ) -> Result<ActiveModel, HookError> {
        let brute_active = Self::version_presents(&active.active);
        let brute_draft = Self::version_presents(&active.draft);
        if brute_active.is_none() && brute_draft.is_none() {
            return Err(HookError::new(
                "a context type needs an active version or a draft",
            ));
        }
        let autorises = Self::liste_autorisee(&active)?;
        let brute = brute_active
            .or(brute_draft)
            .ok_or_else(|| HookError::new("a context type needs an active version or a draft"))?;
        let name = Self::champ_texte(brute, "name")?;
        Self::verifier_nom(&name)?;
        for brute_version in brute_active.into_iter().chain(brute_draft) {
            let type_valide = Self::charger(brute_version)?;
            if type_valide
                .default_agent()
                .is_some_and(|defaut| !autorises.iter().any(|agent| agent == defaut))
            {
                return Err(HookError::new(
                    "context type default agent must be in the allowed agents",
                ));
            }
        }
        let version = Self::champ_texte(brute, "version")?;
        if let Some(ligne) = existing
            && name != ligne.name
        {
            return Err(HookError::new("context type name cannot change"));
        }
        active.name = ActiveValue::Set(name);
        active.version = ActiveValue::Set(version);
        // Issue #128 (./mod.sdd) : `created_at` appartient au serveur — instant courant à la
        // création, valeur de la ligne existante à la mise à jour, quelle que soit la valeur
        // reçue du client.
        match existing {
            Some(ligne) => active.created_at = ActiveValue::Set(ligne.created_at),
            None => active.created_at = ActiveValue::Set(chrono::Utc::now()),
        }
        Ok(active)
    }
}

/// Métadonnées et hooks de la ressource `lymaille_context_types`, lue à l'identique par REST et
/// MCP. Privé (DSD `DEC-39`) : lecture et écriture par le propriétaire seul, l'admin voyant tout
/// par la règle du moteur d'accès.
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "lymaille_context_types"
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
        // Aucune colonne de filtre : la spec ne liste pas de colonne `kind` (contrairement à
        // `./private_agent.rs`, où `kind` est la nature dérivée de la définition).
        None
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Name)
    }

    /// Valide les versions présentes et dérive `name` et `version` — voir
    /// `Entity::valider_et_deriver`. Aucune lecture en base (pas de colonne `script_grants`,
    /// aucun toolset à relire) : la validation est pure et le futur rendu est déjà résolu.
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

    /// Mêmes étapes que [`Self::before_create`], plus l'identité : un `name` qui change est
    /// refusé (`Must` hérité de `./context_type.sdd`, précédent `./context_type.rs`).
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
    // du trait s'applique (`./private_context_type.sdd`).
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;

    /// Connexion simulée à file vide : les hooks de ce module ne lisent rien en base (aucune
    /// colonne `script_grants`, aucun toolset à relire) — une connexion à file vide suffit, et
    /// toute lecture inattendue bute sur un `DbErr` de file vide.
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
    use ::lymaille::ContextType;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::EntityTrait as _;
    use serde_json::json;
    use vynil_core::Semver;

    // ── Fixtures — purement mémoire pour les hooks : la forme sérialisée de base est produite
    // par la bibliothèque elle-même (`ContextType::new` puis `to_value`), seule la clé `name` est
    // corrigée au nom voulu — la grammaire du constructeur (`lymaille` 0.2.0) accepte lettres
    // ASCII, chiffres, tirets et underscores : un nom `G_…` se désérialise, la porte `classify`
    // du privé est faisable (même motif que `./context_type.rs`).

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

    fn semver(text: &str) -> Semver {
        Semver::parse(text).expect("la fixture porte une version valide")
    }

    /// Forme sérialisée d'un type de contexte nommé `name`, version `version`, schéma `schema`.
    fn type_json(name: &str, version: &str, schema: serde_json::Value) -> serde_json::Value {
        let built = ContextType::new(
            "cluster".to_string(),
            semver("1.0.0"),
            json!({ "type": "object" }),
        )
        .expect("la fixture de base se construit");
        let mut value = serde_json::to_value(built).expect("la fixture se sérialise");
        let Some(map) = value.as_object_mut() else {
            panic!("la forme sérialisée d'un `ContextType` est un objet");
        };
        map.insert("name".to_string(), json!(name));
        map.insert("version".to_string(), json!(version));
        map.insert("schema".to_string(), schema);
        value
    }

    /// Forme sérialisée d'un type nommant un agent par défaut `defaut` (champ du `ContextType`
    /// amont depuis `lymaille` 0.2.0).
    fn type_json_avec_defaut(name: &str, defaut: &str) -> serde_json::Value {
        let mut value = type_json(name, "1.0.0", json!({ "type": "object" }));
        let Some(map) = value.as_object_mut() else {
            panic!("la forme sérialisée d'un `ContextType` est un objet");
        };
        map.insert("default_agent".to_string(), json!(defaut));
        value
    }

    /// `ActiveModel` dans la forme qui atteint le hook : colonnes dérivées fausses (le hook doit
    /// les réécrire), `allowed_agents` et versions voulus, clé, propriétaire et horodatage non
    /// posés. `owner_id` n'est jamais posé par le hook : c'est l'injection du propriétaire du
    /// moteur d'accès.
    fn active_avec_agents(
        allowed_agents: serde_json::Value,
        active: Option<serde_json::Value>,
        draft: Option<serde_json::Value>,
    ) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            owner_id: NotSet,
            name: Set("faux-nom".to_string()),
            version: Set("0.0.0".to_string()),
            allowed_agents: Set(allowed_agents),
            active: Set(active),
            draft: Set(draft),
            created_at: NotSet,
        }
    }

    /// `ActiveModel` avec un ensemble autorisé ordinaire non vide, pour que les Scenarios
    /// atteignent leurs propres portes.
    fn active_avec(active: Option<serde_json::Value>, draft: Option<serde_json::Value>) -> ActiveModel {
        active_avec_agents(json!(["forge-agent"]), active, draft)
    }

    /// Ligne existante des hooks `before_update` : la forme standard d'un type `forge`.
    fn modele(name: &str) -> Model {
        Model {
            id: 1,
            owner_id: 1,
            name: name.to_string(),
            version: "1.0.0".to_string(),
            allowed_agents: json!(["forge-agent"]),
            active: Some(type_json(name, "1.0.0", json!({"type": "object"}))),
            draft: None,
            created_at: chrono::DateTime::parse_from_rfc3339("2026-12-27T12:00:00+00:00")
                .expect("la date de fixture est de l'RFC 3339")
                .with_timezone(&chrono::Utc),
        }
    }

    /// Métadonnées `Must` : `OwnerOnly` en lecture comme en écriture, colonne propriétaire
    /// `owner_id`, libellé `name`, aucune colonne de filtre (la spec ne liste pas de colonne
    /// `kind`).
    #[test]
    fn politiques_de_la_ressource_privee() {
        assert_eq!(Entity::resource_name(), "lymaille_context_types");
        assert_eq!(Entity::read_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::OwnerOnly);
        assert!(matches!(Entity::owner_column(), Some(Column::OwnerId)));
        assert!(Entity::filter_column().is_none());
        assert!(matches!(Entity::label_column(), Some(Column::Name)));
    }

    /// Scenario « un utilisateur ordinaire crée son type » (volet hook) : le type `forge` avec un
    /// agent par défaut membre de l'ensemble passe, les colonnes fausses de l'entrée sont
    /// réécrites depuis la version, `owner_id` n'est jamais touché et `created_at` est posé.
    #[tokio::test]
    async fn avant_creation_accepte_un_type_prive_valide_et_derive_les_colonnes() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(
                Some(type_json_avec_defaut("forge", "forge-agent")),
                None,
            ),
            &principal(),
        )
        .await
        .expect("un type `forge` à l'identifiant privé est accepté");
        assert_eq!(
            rendu.name,
            Set("forge".to_string()),
            "`name` est dérivé de `active`"
        );
        assert_eq!(
            rendu.version,
            Set("1.0.0".to_string()),
            "`version` est dérivée de `active`"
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

    /// `Must` : « `allowed_agents` accepte des agents privés comme de catalogue » — aucun contrôle
    /// de classe sur les identifiants de l'ensemble (comme au catalogue, `./context_type.rs`).
    #[tokio::test]
    async fn avant_creation_accepte_des_agents_prives_comme_de_catalogue() {
        Entity::before_create(
            &hook_db(),
            active_avec_agents(
                json!(["agent-prive", "G_alpha"]),
                Some(type_json_avec_defaut("forge", "agent-prive")),
                None,
            ),
            &principal(),
        )
        .await
        .expect("des agents privés comme de catalogue sont acceptés dans l'ensemble");
    }

    /// `Must` hérité de `./context_type.sdd` : « un type sans version active ni brouillon est
    /// refusé » — les deux colonnes absentes (`None`) ou JSON `null`.
    #[tokio::test]
    async fn avant_creation_refuse_un_type_sans_version() {
        let rendus = vec![
            Entity::before_create(&hook_db(), active_avec(None, None), &principal()).await,
            Entity::before_create(
                &hook_db(),
                active_avec(Some(serde_json::Value::Null), Some(serde_json::Value::Null)),
                &principal(),
            )
            .await,
        ];
        for rendu in rendus {
            match rendu {
                Err(erreur) => {
                    assert!(
                        erreur.code.is_none(),
                        "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                    );
                    assert!(!erreur.message.is_empty(), "le refus motive la règle manquante");
                }
                Ok(_) => panic!("un type de contexte sans aucune version doit être refusé"),
            }
        }
    }

    /// `Must` hérité : « un schéma invalide est refusé sans être cité » — la cause de `lymaille`
    /// traverse, le message ne cite jamais le schéma (marque plantée dans le schéma pour le
    /// prouver).
    #[tokio::test]
    async fn avant_creation_refuse_un_schema_invalide_sans_le_citer() {
        let marque = "SCHEMA-A-NE-JAMAIS-CITER-7c21";
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(
                Some(type_json("forge", "1.0.0", json!({"type": marque}))),
                None,
            ),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(
                    erreur.message.starts_with("invalid context type:"),
                    "la cause de lymaille est citée : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains(marque),
                    "le schéma ne traverse jamais un `HookError` : {erreur:?}"
                );
            }
            Ok(_) => panic!("un schéma qui ne compile pas doit être refusé"),
        }
    }

    /// `Must` hérité : « `allowed_agents` absent ou mal formé est refusé » — `ActiveValue::NotSet`
    /// compte comme absent et refuse ; un objet, ou un tableau contenant un nombre, ne sont pas un
    /// tableau de chaînes.
    #[tokio::test]
    async fn avant_creation_refuse_allowed_agents_absent_ou_mal_forme() {
        let valide = type_json("forge", "1.0.0", json!({"type": "object"}));
        let mut mal_formes = vec![
            (NotSet, "absent (`NotSet`)"),
            (Set(json!({"0": "forge-agent"})), "objet"),
            (Set(json!(["forge-agent", 1])), "tableau contenant un nombre"),
        ];
        for (valeur, cause) in mal_formes.drain(..) {
            let mut active = active_avec(Some(valide.clone()), None);
            active.allowed_agents = valeur;
            let rendu = Entity::before_create(&hook_db(), active, &principal()).await;
            match rendu {
                Err(erreur) => {
                    assert!(
                        erreur.code.is_none(),
                        "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                    );
                    assert!(
                        erreur.message.contains("allowed agents"),
                        "le refus motive l'ensemble mal formé ({cause}) : {erreur:?}"
                    );
                }
                Ok(_) => panic!("un `allowed_agents` {cause} doit être refusé"),
            }
        }
    }

    /// `Must` hérité : « un agent par défaut hors de l'ensemble autorisé est refusé », lu **dans
    /// le JSON** : c'est le `ContextType` amont qui porte l'agent, comparé par chaînes exactes à
    /// `allowed_agents`.
    #[tokio::test]
    async fn avant_creation_refuse_un_agent_par_defaut_hors_ensemble() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec_agents(
                json!(["autre-agent"]),
                Some(type_json_avec_defaut("forge", "forge-agent")),
                None,
            ),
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
                    erreur.message,
                    "context type default agent must be in the allowed agents",
                    "l'agent par défaut du JSON doit être membre de l'ensemble autorisé"
                );
            }
            Ok(_) => panic!("un `default_agent` du JSON hors de l'ensemble autorisé doit être refusé"),
        }
    }

    /// Scenario « les préfixes réservés sont refusés » (volet hook) : `G_forge` et `H_forge` —
    /// casse exacte — puis les casse réservées `g_forge` et `h_forge` (`ReservedPrefix` au sens de
    /// `classify`, DSD `DEC-27`) sont refusés par les messages adaptés de `./private_agent.sdd`,
    /// sans code `MRD-*` (`Must` : `classify(name)` doit rendre `Private`).
    #[tokio::test]
    async fn avant_creation_refuse_les_prefixes_reserves() {
        let cas: [(&str, &str); 4] = [
            ("G_forge", "context type name cannot use the catalog prefix"),
            ("g_forge", "context type name cannot use the catalog prefix"),
            ("H_forge", "context type name cannot use the host prefix"),
            ("h_forge", "context type name cannot use the host prefix"),
        ];
        for (nom, message_attendu) in cas {
            let rendu = Entity::before_create(
                &hook_db(),
                active_avec(
                    Some(type_json(nom, "1.0.0", json!({"type": "object"}))),
                    None,
                ),
                &principal(),
            )
            .await;
            match rendu {
                Err(erreur) => {
                    assert!(
                        erreur.code.is_none(),
                        "un `HookError` de la crate ne porte aucun code ({nom}) : {erreur:?}"
                    );
                    assert_eq!(
                        erreur.message, message_attendu,
                        "le nom {nom} porte le préfixe réservé attendu"
                    );
                }
                Ok(_) => panic!("le type de contexte {nom} devait être refusé"),
            }
        }
    }

    /// `Must` hérité : « le nom ne change pas à la mise à jour » : une ligne `forge`, un
    /// `ActiveModel` dont le JSON porte `forge2` — `before_update` refuse, le message cite la
    /// règle ; aucun code `MRD-*` sur un `HookError`.
    #[tokio::test]
    async fn avant_mise_a_jour_refuse_un_changement_de_nom() {
        let existing = modele("forge");
        let rendu = Entity::before_update(
            &hook_db(),
            active_avec(
                Some(type_json("forge2", "1.1.0", json!({"type": "object"}))),
                None,
            ),
            &existing,
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(
                    erreur.code.is_none(),
                    "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
                );
                assert!(
                    erreur.message.contains("name cannot change"),
                    "le refus cite la règle : {erreur:?}"
                );
            }
            Ok(_) => panic!("un changement de nom à la mise à jour doit être refusé"),
        }
    }

    /// `Must` hérité (issue #128) : une mise à jour qui garde le nom dérive les colonnes et
    /// laisse `created_at` à celui de la ligne existante, quelle que soit la valeur reçue.
    #[tokio::test]
    async fn avant_mise_a_jour_conserve_la_date_de_creation() {
        let existing = modele("forge");
        let rendu = Entity::before_update(
            &hook_db(),
            active_avec(
                Some(type_json("forge", "1.1.0", json!({"type": "object"}))),
                None,
            ),
            &existing,
            &principal(),
        )
        .await
        .expect("une mise à jour qui garde le nom est acceptée");
        assert_eq!(
            rendu.created_at,
            Set(existing.created_at),
            "`created_at` reste celui de la ligne existante"
        );
        assert_eq!(
            rendu.version,
            Set("1.1.0".to_string()),
            "`version` suit la nouvelle définition"
        );
    }

    /// Scenario « un utilisateur ordinaire crée son type » (volet moteur) : `alice`, non
    /// administratrice, crée le type `forge` avec un agent par défaut via le moteur générique
    /// (`rest::core::create`, chemin REST et MCP) — la ligne est à son nom (`owner_id` injecté,
    /// un `owner_id` forgé dans le corps est ignoré) et un autre utilisateur ne la voit pas
    /// (`OwnerOnly` + colonne propriétaire, tranchés par le moteur d'accès, même motif que
    /// `./private_agent.rs`).
    #[tokio::test]
    async fn un_utilisateur_ordinaire_cree_son_type_et_ne_le_partage_pas() {
        let db = test_db().await;
        let alice_compte = resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice");
        resolve_user(&db, "bob", None).await.expect("compte local de bob");
        let alice = principal_sujet("alice");
        let bob = principal_sujet("bob");
        let corps = json!({
            "allowed_agents": ["forge-agent"],
            "active": type_json_avec_defaut("forge", "forge-agent"),
            "owner_id": 999_999,
        });
        let modelee: Model = serde_json::from_value(corps).expect("le corps se désérialise");
        let cree = crate::rest::core::create::<Entity>(&db, &alice, modelee)
            .await
            .expect("un utilisateur ordinaire crée son type privé via le moteur générique");
        assert_eq!(
            cree.owner_id, alice_compte.id,
            "la ligne est à son nom même si le corps en forge un autre"
        );
        assert_eq!(cree.name, "forge", "`name` est dérivée de la version");
        let vue_alice = crate::rest::core::list::<Entity>(
            &db,
            &alice,
            Some(1),
            Some(50),
            None,
            crate::query::ListQuery::default(),
        )
        .await
        .expect("la liste d'alice aboutit");
        assert_eq!(vue_alice.total_items, 1, "alice voit sa ligne");
        let vue_bob = crate::rest::core::list::<Entity>(
            &db,
            &bob,
            Some(1),
            Some(50),
            None,
            crate::query::ListQuery::default(),
        )
        .await
        .expect("la liste de bob aboutit");
        assert_eq!(
            vue_bob.total_items, 0,
            "un autre utilisateur ne voit pas la ligne d'alice"
        );
    }

    /// Scenario « les préfixes réservés sont refusés » (volet moteur) : `G_forge` et `H_forge`
    /// chacun créé via le moteur générique est refusé (`RestError` du hook), et **rien n'est
    /// écrit** — la table reste vide.
    #[tokio::test]
    async fn les_prefixes_reserves_ne_s_ecrivent_pas() {
        let db = test_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice");
        let alice = principal_sujet("alice");
        for nom in ["G_forge", "H_forge"] {
            let corps = json!({
                "allowed_agents": ["forge-agent"],
                "active": type_json_avec_defaut(nom, "forge-agent"),
            });
            let modelee: Model = serde_json::from_value(corps).expect("le corps se désérialise");
            let rendu = crate::rest::core::create::<Entity>(&db, &alice, modelee).await;
            assert!(
                rendu.is_err(),
                "le nom {nom} porte un préfixe réservé : la création est refusée"
            );
        }
        let lignes = Entity::find().all(&db).await.expect("la table se lit");
        assert!(
            lignes.is_empty(),
            "rien n'est écrit après les refus : {:?}",
            lignes.iter().map(|ligne| &ligne.name).collect::<Vec<_>>()
        );
    }

    /// Scenario « `resource_openapi` compile et décrit la ressource » (issue #79, amendement du
    /// 2026-11-13 de `./context_type.sdd`) : l'appel compile (le `Model` dérive `utoipa::ToSchema`),
    /// le schéma porte toutes les colonnes, `created_at` est un `string`/`date-time` et les
    /// colonnes JSON (`allowed_agents`, `active`, `draft`) sont des objets libres sans propriétés.
    #[test]
    fn resource_openapi_compile_et_decrit_ressource() {
        let fragment = crate::rest::openapi::resource_openapi::<Entity>();
        let json = serde_json::to_value(&fragment).expect("le fragment OpenAPI se sérialise");
        let schema = json
            .get("components")
            .and_then(|c| c.get("schemas"))
            .and_then(|s| s.get("LymailleContextTypes"))
            .unwrap_or_else(|| panic!("le schéma du `Model` figure dans les composants : {json}"));
        let proprietes = schema["properties"]
            .as_object()
            .expect("le schéma du `Model` porte ses propriétés");
        for colonne in [
            "id",
            "owner_id",
            "name",
            "version",
            "allowed_agents",
            "active",
            "draft",
            "created_at",
        ] {
            assert!(
                proprietes.contains_key(colonne),
                "colonne {colonne} absente du schéma : {schema}"
            );
        }
        assert_eq!(proprietes["created_at"]["type"], "string");
        assert_eq!(proprietes["created_at"]["format"], "date-time");
        for colonne in ["allowed_agents", "active", "draft"] {
            assert_eq!(
                proprietes[colonne]["type"], "object",
                "`{colonne}` est décrite en objet libre"
            );
            assert!(
                proprietes[colonne].get("properties").is_none(),
                "l'objet libre de `{colonne}` ne détaille aucune propriété : {}",
                proprietes[colonne]
            );
        }
    }

    /// Issue #128 — Scenario « le corps minimal suffit et les dates sont celles du serveur »
    /// (`./private_context_type.sdd`) : un corps sans `id`, `created_at`, `owner_id` ni colonnes
    /// dérivées (`name`, `version`) se désérialise en `Model` et crée ; le même corps portant un
    /// `created_at` du passé met à jour sans que la date bouge — l'instant de création est celui
    /// du hook, la valeur du client est ignorée, les colonnes dérivées sont remplies.
    #[tokio::test]
    async fn le_corps_minimal_suffit_et_les_dates_sont_celles_du_serveur() {
        use sea_orm::IntoActiveModel as _;
        let corps = json!({
            "allowed_agents": ["forge-agent"],
            "draft": type_json("forge", "1.0.0", json!({"type": "object"})),
        });
        let modelee: Model = serde_json::from_value(corps.clone()).expect("le corps minimal se désérialise");
        let rendu = Entity::before_create(&hook_db(), modelee.into_active_model(), &principal())
            .await
            .expect("le corps minimal crée");
        let cree = match rendu.created_at {
            Set(at) => at,
            autre => panic!("`created_at` est posé par le serveur : {autre:?}"),
        };
        let maintenant = chrono::Utc::now();
        assert!(
            cree <= maintenant,
            "`created_at` ne dépasse pas l'instant : {cree}"
        );
        assert!(
            maintenant.signed_duration_since(cree).num_seconds() < 60,
            "`created_at` est l'instant de création : {cree}"
        );
        assert_eq!(
            rendu.name,
            Set("forge".to_string()),
            "colonne dérivée remplie"
        );
        assert_eq!(
            rendu.version,
            Set("1.0.0".to_string()),
            "colonne dérivée remplie"
        );
        let mut corps_avec_date = corps;
        corps_avec_date["created_at"] = json!("2020-01-01T00:00:00Z");
        let modelee_avec_date: Model =
            serde_json::from_value(corps_avec_date).expect("le corps avec une date du passé se désérialise");
        let existing = Model {
            id: 1,
            owner_id: 7,
            name: "forge".to_string(),
            version: "1.0.0".to_string(),
            allowed_agents: json!(["forge-agent"]),
            active: None,
            draft: Some(type_json("forge", "1.0.0", json!({"type": "object"}))),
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