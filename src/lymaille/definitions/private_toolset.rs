//! Entité `lymaille_toolsets` (feature `lymaille`) — contrat porté par `./private_toolset.sdd`.
//!
//! Table `miryad_lymaille_toolsets` : les toolsets **privés** d'un utilisateur (seconde ressource
//! de la paire `DEC-19`). Comme au catalogue (`./toolset.rs`), chaque ligne porte la version
//! **active** et le **brouillon** d'un toolset (DSD `DEC-18`) ; l'**activation self-service**
//! (DSD `FR-9`, `DEC-8`) est l'écriture de `active` par le propriétaire — par l'entité ici, ou par
//! l'action d'activation de la session de configuration (`../interactive/activation.sdd`).
//! `OwnerOnly` : le moteur d'accès pose `owner_id` et cloisonne les lignes ; le `name` doit être
//! un identifiant `Private` au sens de `crate::lymaille::identity` (jamais `G_`/`g_`, DSD
//! `DEC-9`). Les contrôles de version sont le `check_toolset` partagé de ./toolset.rs.
//!
//! **Contrôle à la sauvegarde** (comme `./private_agent.rs`, amendement du 2026-11-11, DSD
//! `hooks-async` `DEC-7`) : les droits d'accord de modules du propriétaire, relu en base par la
//! connexion du hook, sont vérifiés ici pour chacune des versions posées — puis à l'activation
//! (`../interactive/activation.sdd`) et à l'appel, en défense en profondeur.

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::auth::AuthPrincipal;
use crate::lymaille::identity;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;

use super::toolset::check_toolset;

/// Toolset privé persisté — la table `miryad_lymaille_toolsets` posée par `../migration.rs`,
/// colonnes du contrat `Must` de `./private_toolset.sdd`.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize, utoipa::ToSchema, ts_rs::TS)]
#[ts(rename = "PrivateToolsetModel")]
#[sea_orm(table_name = "miryad_lymaille_toolsets")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate). Facultative
    /// dans le corps (issue #128, ./mod.sdd).
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Propriétaire de la ligne (`miryad_users.id`), posé par l'injection du propriétaire du
    /// moteur d'accès — jamais par le hook. Unicité `(owner_id, toolset_id)` par la migration.
    /// Facultative dans le corps (issue #128) : aucun contrôle de droit ne la lit.
    #[serde(default)]
    pub owner_id: i32,
    /// Identifiant du toolset (privé, jamais `G_`/`g_`), copie dérivée du `name` de ses versions
    /// par les hooks — libellé de la ressource, unique par propriétaire (contrainte de la
    /// migration). Facultative dans le corps (issue #128).
    #[serde(default)]
    pub toolset_id: String,
    /// Version sémantique de la version active (à défaut du brouillon), copie dérivée par les
    /// hooks. Facultative dans le corps (issue #128).
    #[serde(default)]
    pub version: String,
    /// La `lymaille::Toolset` active, colonne JSON nullable — son écriture par le propriétaire
    /// est l'activation self-service (DSD `FR-9`, `DEC-8`).
    #[schema(value_type = Object)]
    #[ts(as = "Option<::lymaille::Toolset>")]
    pub active: Option<serde_json::Value>,
    /// La `lymaille::Toolset` en brouillon, colonne JSON nullable — jamais lue comme version
    /// active (DSD `DEC-18`).
    #[schema(value_type = Object)]
    #[ts(as = "Option<::lymaille::Toolset>")]
    pub draft: Option<serde_json::Value>,
    /// Horodatage de création, posé par le hook de création. Facultative dans le corps : la valeur
    /// du client est ignorée, l'instant de création est celui du serveur (issue #128) ; `before_update`
    /// le reprend de la ligne existante.
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    #[ts(type = "string")]
    pub created_at: DateTimeUtc,
}

/// Aucune relation : les versions vivent dans la même ligne, la référence entre toolsets est un
/// nom, sans clé étrangère.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

impl Entity {
    /// Étape d'identifiant du `Must` de `./private_toolset.sdd` : le `name` doit être `Private`
    /// au sens de `identity::classify` (DSD `DEC-9`). Distinction par préfixe alignée sur
    /// `./user_context.rs` (arbitrage du 2026-11-06) : `G_`/`g_` → « toolset id cannot use the
    /// catalog prefix » ; `H_`/`h_` (dont la casse réservée `h_` rend `ReservedPrefix` au sens de
    /// `classify`, DSD `DEC-27`) → « toolset id cannot use the host prefix » ; identifiant invalide
    /// au sens Rhai → « invalid toolset id ».
    fn verifier_identifiant(name: &str) -> Result<(), HookError> {
        match identity::classify(name) {
            Ok(identity::IdKind::Private) => Ok(()),
            Ok(identity::IdKind::Catalog) => Err(HookError::new("toolset id cannot use the catalog prefix")),
            Ok(identity::IdKind::Host) => Err(HookError::new("toolset id cannot use the host prefix")),
            Err(crate::lymaille::error::LymailleError::ReservedPrefix(identifiant)) => {
                if identifiant
                    .get(..2)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("g_"))
                {
                    Err(HookError::new("toolset id cannot use the catalog prefix"))
                } else {
                    Err(HookError::new("toolset id cannot use the host prefix"))
                }
            }
            Err(_) => Err(HookError::new("invalid toolset id")),
        }
    }

    /// Texte fixe du refus fermé : panne de lecture (`DbErr`) ou `subject` sans compte lors du
    /// contrôle d'autorité à la sauvegarde (`Must`, amendement du 2026-11-11, DSD `hooks-async`
    /// `DEC-7`) — aucun détail de l'erreur ne traverse.
    const PANNE_AUTORISATION: &'static str = "authorization check unavailable";

    /// Porte commune de `before_create` (`existing` absent) et `before_update`, `after` : les étapes
    /// de ./toolset.sdd dans le même ordre — au moins une version, chacune valide via le
    /// `check_toolset` partagé, les deux présentes portent le même `name` — sauf l'étape
    /// d'identifiant : ici `classify(name) = Private` (`Self::verifier_identifiant`, à la place
    /// de l'étape `G_` du catalogue). Sur une mise à jour le `name` ne change pas. `toolset_id`
    /// et `version` (celle de l'active, à défaut du brouillon) sont toujours réécrits ; `owner_id`
    /// n'est jamais touché (injection du moteur d'accès). **Après** `check_toolset` (`Must not` de
    /// `./private_toolset.sdd`), le contrôle des droits d'accord de modules (`FR-9`, amendement du
    /// 2026-11-11, DSD `hooks-async` `DEC-7`) : le principal de l'appelant est reconstruit par
    /// [`identity::caller_of`] sur la **connexion du hook** — état admin relu, jamais mis en
    /// cache —, puis [`identity::check_grants`] tranche, pour **chacune des versions posées**
    /// (`active` et `draft`), les **dépendances** lues sur le `Toolset` désérialisé par la fonction
    /// partagée avec l'activation (`crate::lymaille::interactive::activation::toolset_json_dependencies`
    /// — amendement du 2026-12-12, issue #118 : la forme tableau positionnelle se lit comme la
    /// forme objet), contre
    /// la liste `reserved` injectée (le hook passe `identity::raw_admin_only_modules()`, le test
    /// une liste non vide — précédent `activate_with`). Un module réservé refusé rend un
    /// `HookError` sans code nommant le module, jamais le source ; une panne de lecture ou un
    /// `subject` inconnu rendent le texte fixe `Self::PANNE_AUTORISATION` (échec fermé).
    async fn sauvegarde_avec<C: sea_orm::ConnectionTrait>(
        db: &C,
        active: ActiveModel,
        existing: Option<&Model>,
        principal: &AuthPrincipal,
        reserved: &[&str],
    ) -> Result<ActiveModel, HookError> {
        let active = Self::valider_et_deriver(active, existing)?;
        let caller = identity::caller_of(db, &principal.subject)
            .await
            .map_err(|_| HookError::new(Self::PANNE_AUTORISATION))?;
        for brute in [
            Self::version_presents(&active.active),
            Self::version_presents(&active.draft),
        ]
        .into_iter()
        .flatten()
        {
            let dependances = crate::lymaille::interactive::activation::toolset_json_dependencies(brute)
                .map_err(|_cause| HookError::new(Self::PANNE_AUTORISATION))?;
            identity::check_grants(&caller, &dependances, reserved).map_err(|cause| match cause {
                // Le message interne de `Forbidden` nomme le module ; son affichage porterait un
                // code `MRD-*` (`Must not`), seule la charge utile traverse.
                crate::lymaille::error::LymailleError::Forbidden(message) => HookError::new(message),
                _ => HookError::new(Self::PANNE_AUTORISATION),
            })?;
        }
        Ok(active)
    }

    /// Version réellement présente d'une colonne `Option<Json>` : posée (ou inchangée), non `None`,
    /// non `null` JSON — étape 1 des étapes de ./toolset.sdd.
    fn version_presents(valeur: &ActiveValue<Option<serde_json::Value>>) -> Option<&serde_json::Value> {
        match valeur {
            ActiveValue::Set(alhee) | ActiveValue::Unchanged(alhee) => {
                alhee.as_ref().filter(|version| !version.is_null())
            }
            ActiveValue::NotSet => None,
        }
    }

    /// Étape 2 des étapes de ./toolset.sdd : la version se désérialise en `lymaille::Toolset` et
    /// passe le `check_toolset` partagé de ./toolset.rs ; l'échec cite la cause, que la
    /// bibliothèque n'établit jamais depuis un fragment de source (`Must not`).
    fn charger(brute: &serde_json::Value) -> Result<::lymaille::Toolset, HookError> {
        let toolset: ::lymaille::Toolset = serde_json::from_value(brute.clone())
            .map_err(|cause| HookError::new(format!("invalid toolset: {cause}")))?;
        check_toolset(&toolset).map_err(|cause| HookError::new(format!("invalid toolset: {cause}")))?;
        Ok(toolset)
    }

    /// Porte commune de `before_create` (`existing` absent) et `before_update` : les étapes de
    /// ./toolset.sdd dans le même ordre — au moins une version, chacune valide via le
    /// `check_toolset` partagé, les deux présentes portent le même `name` — sauf l'étape
    /// d'identifiant : ici `classify(name) = Private` (`Self::verifier_identifiant`, à la place
    /// de l'étape `G_` du catalogue). Sur une mise à jour le `name` ne change pas. `toolset_id`
    /// et `version` (celle de l'active, à défaut du brouillon) sont toujours réécrits ; `owner_id`
    /// n'est jamais touché (injection du moteur d'accès). Aucun `check_grants` : hook synchrone
    /// sans connexion (limite du `Purpose`), le contrôle est à l'activation et à l'appel.
    fn valider_et_deriver(
        mut active: ActiveModel,
        existing: Option<&Model>,
    ) -> Result<ActiveModel, HookError> {
        let brute_active = Self::version_presents(&active.active);
        let brute_draft = Self::version_presents(&active.draft);
        if brute_active.is_none() && brute_draft.is_none() {
            return Err(HookError::new("a toolset needs an active version or a draft"));
        }
        let active_chargee = brute_active.map(Self::charger).transpose()?;
        let draft_charge = brute_draft.map(Self::charger).transpose()?;
        if let (Some(version_active), Some(version_brouillon)) = (&active_chargee, &draft_charge)
            && version_active.name() != version_brouillon.name()
        {
            return Err(HookError::new(
                "the active and draft versions must carry the same name",
            ));
        }
        let reference = active_chargee
            .as_ref()
            .or(draft_charge.as_ref())
            .ok_or_else(|| HookError::new("a toolset needs an active version or a draft"))?;
        Self::verifier_identifiant(reference.name())?;
        if let Some(ligne) = existing
            && reference.name() != ligne.toolset_id.as_str()
        {
            return Err(HookError::new("toolset id cannot change"));
        }
        active.toolset_id = ActiveValue::Set(reference.name().to_owned());
        active.version = ActiveValue::Set(reference.version().to_string());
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

/// Métadonnées et hooks de la ressource `lymaille_toolsets`, lue à l'identique par REST et MCP.
/// Privé (DSD `DEC-19`) : lecture et écriture par le propriétaire seul, l'admin voyant tout par la
/// règle du moteur d'accès.
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "lymaille_toolsets"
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
        None
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::ToolsetId)
    }

    /// Valide les versions, contrôle les dépendances réservées déclarées et dérive `toolset_id` et
    /// `version` — voir `Entity::sauvegarde_avec`.
    async fn before_create<C>(
        db: &C,
        active: Self::ActiveModel,
        principal: &AuthPrincipal,
    ) -> Result<Self::ActiveModel, HookError>
    where
        C: sea_orm::ConnectionTrait,
    {
        // Amendement du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste brute est
        // lue à la sauvegarde — `identity::raw_admin_only_modules()`, seule source de la
        // crate, jamais une copie.
        let brut = identity::raw_admin_only_modules();
        let reserved: Vec<&str> = brut.iter().map(String::as_str).collect();
        Entity::sauvegarde_avec(db, active, None, principal, &reserved).await
    }

    /// Mêmes étapes que [`Self::before_create`], plus l'identité : un `toolset_id` qui change est
    /// refusé.
    async fn before_update<C>(
        db: &C,
        active: Self::ActiveModel,
        existing: &Self::Model,
        principal: &AuthPrincipal,
    ) -> Result<Self::ActiveModel, HookError>
    where
        C: sea_orm::ConnectionTrait,
    {
        // Amendement du 2026-12-12 (issue #118, DSD `lymaille#DEC-35`) : la liste brute est
        // lue à la sauvegarde — `identity::raw_admin_only_modules()`, seule source de la
        // crate, jamais une copie.
        let brut = identity::raw_admin_only_modules();
        let reserved: Vec<&str> = brut.iter().map(String::as_str).collect();
        Entity::sauvegarde_avec(db, active, Some(existing), principal, &reserved).await
    }

    // `before_delete` volontairement non surdéclaré : aucun contrôle d'usage, le défaut identité
    // du trait s'applique (./private_toolset.sdd).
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
    use ::lymaille::Toolset;
    use chrono::TimeZone as _;
    use chrono::Utc;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::ColumnTrait as _;
    use sea_orm::EntityTrait as _;
    use sea_orm::QueryFilter as _;
    use serde_json::json;
    use vynil_core::Semver;

    // ── Fixtures — purement mémoire pour les hooks purs : aucune connexion, comme dans ./toolset.rs.
    // Les versions sont sérialisées depuis un `lymaille::Toolset` construit par la bibliothèque
    // elle-même, pour exercer la forme JSON réelle. `check_toolset` est celui de ./toolset.rs,
    // partagé (`Depends on` de ./private_toolset.sdd).

    /// Source Rhai de fixture : un module qui compile (le contrat est alors la fonction `ping`).
    const SOURCE_VALIDE: &str = "fn ping() { 1 }";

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

    fn toolset(name: &str, version: &str, source: &str) -> Toolset {
        Toolset::new(
            name.to_string(),
            "toolset de test".to_string(),
            Semver::parse(version).expect("la fixture porte une version valide"),
            source.to_string(),
        )
        .expect("la fixture est un toolset de forme valide")
    }

    fn version_json(name: &str, version: &str) -> serde_json::Value {
        serde_json::to_value(toolset(name, version, SOURCE_VALIDE)).expect("la fixture se sérialise")
    }

    /// `ActiveModel` dans la forme qui atteint le hook : colonnes dérivées fausses, versions
    /// voulues, clé, propriétaire et horodatage non posés. `owner_id` n'est jamais posé par le
    /// hook : c'est l'injection du propriétaire du moteur d'accès.
    fn active_avec(active: Option<serde_json::Value>, draft: Option<serde_json::Value>) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            owner_id: NotSet,
            toolset_id: Set("fauc".to_string()),
            version: Set("0.0.0".to_string()),
            active: Set(active),
            draft: Set(draft),
            created_at: NotSet,
        }
    }

    /// Base migrée **sans aucun compte**.
    async fn db_migree_sans_compte() -> sea_orm::DatabaseConnection {
        test_db().await
    }

    /// Base migrée portant un compte local pour `subject` : les hooks qui reconstruisent le
    /// principal par `caller_of` (amendement du 2026-11-11, DSD `hooks-async` `DEC-7`) exigent
    /// la ligne réelle — motif des tests de `../identity.rs`.
    async fn db_avec_compte(subject: &str) -> sea_orm::DatabaseConnection {
        let db = db_migree_sans_compte().await;
        resolve_user(&db, subject, None)
            .await
            .expect("compte local de test");
        db
    }

    /// Retrait de toute appartenance de l'utilisateur (fixture de test — même motif que
    /// `../identity.rs`).
    async fn retirer_appartenances(db: &sea_orm::DatabaseConnection, user_id: i32) {
        crate::users::membership::Entity::delete_many()
            .filter(crate::users::membership::Column::UserId.eq(user_id))
            .exec(db)
            .await
            .expect("retrait des appartenances de fixture");
    }

    /// Version de `git` en `version` déclarant les dépendances `dependances` — la clé
    /// `dependencies` est posée à la main sur la forme sérialisée (amendement du 2026-11-22,
    /// DEC-32 : c'est bien la clé que lit l'extraction partagée, `../interactive/activation.rs`) ;
    /// sa contrepartie réellement sérialisée par la crate est verrouillée par
    /// `sauvegarde_controle_la_dependance_d_un_vrai_toolset`.
    fn version_avec_dependances(version: &str, dependances: &[&str]) -> serde_json::Value {
        let mut valeur = version_json("git", version);
        valeur["dependencies"] = serde_json::Value::Array(
            dependances
                .iter()
                .map(|module| serde_json::Value::String((*module).to_string()))
                .collect(),
        );
        valeur
    }

    /// Forme JSON **réellement sérialisée par la crate** (amendement du 2026-11-22, DEC-32) : un
    /// `Toolset` construit par `with_dependency`, jamais une injection de clé à la main. La clé
    /// portée est `dependencies` (`BTreeSet` sérialisé en tableau de chaînes), en 0.3.0 comme en
    /// 0.4.0 — motif du Scenario « la dépendance d'un vrai `Toolset` est contrôlée ».
    fn toolset_avec_dependance(name: &str, version: &str, dependance: &str) -> serde_json::Value {
        serde_json::to_value(
            toolset(name, version, SOURCE_VALIDE)
                .with_dependency(dependance.to_string())
                .expect("la dependance de fixture se declare"),
        )
        .expect("le toolset de fixture se serialise")
    }

    /// Version **tableau positionnel** de `name` en `version` déclarant la dépendance
    /// `dependance` — l'autre forme que `lymaille::Toolset` se désérialise depuis :
    /// `[name, description, version, source, skills, requirements, params, roles, dependencies]`,
    /// l'ordre des champs du `Record` de sa derive `Deserialize` (source lymaille 0.7.0,
    /// `toolsets/toolset.rs`). Défaut du 2026-12-12 (issue #118) : l'extraction partagée des
    /// dépendances lisait la clé `dependencies` sur la forme brute — absente d'un tableau — et
    /// rendait une liste vide, ouvrant la sauvegarde d'un toolset privé dépendant d'un module
    /// brut à un non-admin.
    fn version_tableau_avec_dependance(name: &str, version: &str, dependance: &str) -> serde_json::Value {
        serde_json::json!([
            name,
            "toolset de test",
            version,
            SOURCE_VALIDE,
            {},
            {},
            {},
            {},
            [dependance],
        ])
    }

    /// Verrou d'un refus de module réservé : `HookError` sans code, nommant le module, ne citant
    /// jamais le source des modules.
    fn assert_refus_module_reserve(erreur: &crate::resource::HookError) {
        assert!(
            erreur.code.is_none(),
            "aucun code `MRD-*` sur un `HookError` : {erreur:?}"
        );
        assert!(
            erreur.message.contains("secrets"),
            "le refus nomme le module réservé : {erreur:?}"
        );
        assert!(
            !erreur.message.contains("fn ping"),
            "le source des modules ne traverse jamais un `HookError` : {erreur:?}"
        );
    }

    /// Connexion simulée dont **toute lecture** échoue d'un `DbErr` porteur d'une marque — le
    /// test verrouille que cette marque ne traverse jamais le `HookError` (motif des pannes de
    /// `src/users/group.rs`).
    fn db_lecture_en_echec() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
            .append_query_errors([sea_orm::DbErr::Query(sea_orm::RuntimeErr::Internal(
                "PANNE-DE-LECTURE-marquee-4e1a".to_string(),
            ))])
            .into_connection()
    }

    /// Ligne existante des hooks `before_update`.
    fn modele(owner_id: i32, toolset_id: &str) -> Model {
        Model {
            id: 1,
            owner_id,
            toolset_id: toolset_id.to_string(),
            version: "1.0.0".to_string(),
            active: Some(version_json(toolset_id, "1.0.0")),
            draft: None,
            created_at: Utc.with_ymd_and_hms(2026, 11, 1, 12, 0, 0).unwrap(),
        }
    }

    /// Métadonnées `Must` : `OwnerOnly` en lecture comme en écriture, colonne propriétaire
    /// `owner_id`, aucun filtre, libellé `toolset_id`.
    #[test]
    fn politiques_de_la_ressource_privee() {
        assert_eq!(Entity::resource_name(), "lymaille_toolsets");
        assert_eq!(Entity::read_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::OwnerOnly);
        assert!(matches!(Entity::owner_column(), Some(Column::OwnerId)));
        assert!(Entity::filter_column().is_none(), "aucune colonne de filtre");
        assert!(matches!(Entity::label_column(), Some(Column::ToolsetId)));
    }

    /// Scenario « un toolset privé avec brouillon seul est accepté » : `git` en `draft`, `active`
    /// nul, passe ; `toolset_id` et `version` sont dérivés du brouillon, `created_at` est posé.
    #[tokio::test]
    async fn before_create_accepte_un_brouillon_prive_seul_et_derive_les_colonnes() {
        let db = db_avec_compte("sujet-de-test").await;
        let rendu = Entity::before_create(
            &db,
            active_avec(None, Some(version_json("git", "1.0.0"))),
            &principal(),
        )
        .await
        .expect("un brouillon `git` à l'identifiant privé est accepté");
        assert_eq!(
            rendu.toolset_id,
            Set("git".to_string()),
            "`toolset_id` est la copie dérivée du `name` de la version"
        );
        assert_eq!(
            rendu.version,
            Set("1.0.0".to_string()),
            "`version` vient du brouillon faute d'active"
        );
        assert_eq!(rendu.active, Set(None), "`active` reste vide");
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

    /// `Must` (étape 1 des étapes de ./toolset.sdd) : `active` et `draft` tous deux absents ou
    /// `null` sont refusés avant toute désérialisation.
    #[tokio::test]
    async fn before_create_refuse_un_toolset_sans_version() {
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
                    assert!(erreur.code.is_none(), "aucun code sur un `HookError` de la crate");
                    assert_eq!(erreur.message, "a toolset needs an active version or a draft");
                }
                Ok(_) => panic!("un toolset sans aucune version doit être refusé"),
            }
        }
    }

    /// Scenario « le préfixe catalogue est refusé » : `G_git` (`Catalog`) puis `g_git`
    /// (`ReservedPrefix`) sont refusés par le même message, sans code `MRD-*` (`Must` :
    /// `classify(name)` doit rendre `Private`).
    #[tokio::test]
    async fn before_create_refuse_le_prefixe_catalogue() {
        for name in ["G_git", "g_git"] {
            let rendu = Entity::before_create(
                &hook_db(),
                active_avec(Some(version_json(name, "1.0.0")), None),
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
                        erreur.message, "toolset id cannot use the catalog prefix",
                        "le nom {name} n'est pas privé"
                    );
                }
                Ok(_) => panic!("le toolset `{name}` devait être refusé"),
            }
        }
    }

    /// Scenario « le préfixe hôte est refusé » (moitié majuscule, arbitré le 2026-11-06) :
    /// `H_git` (`classify` = `Host`, DSD `DEC-27`) est refusé sous le message contractualisé
    /// « toolset id cannot use the host prefix », sans code `MRD-*` (`Must`).
    #[tokio::test]
    async fn before_create_refuse_un_identifiant_hote() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(Some(version_json("H_git", "1.0.0")), None),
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
                    erreur.message, "toolset id cannot use the host prefix",
                    "`H_git` porte le préfixe hôte"
                );
            }
            Ok(_) => panic!("`H_git` est un identifiant résolu par l'hôte, jamais écrit ici"),
        }
    }

    /// Scenario « le préfixe hôte est refusé » (moitié minuscule, alignement arbitré le
    /// 2026-11-06 sur `./user_context.sdd`) : `h_git` — `ReservedPrefix` au sens de `classify`,
    /// préfixe `h_` — est refusé sous le **même** message que `H_git`, « toolset id cannot use
    /// the host prefix », et non sous « catalog prefix ».
    #[tokio::test]
    async fn before_create_refuse_le_prefixe_hote_minuscule() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(Some(version_json("h_git", "1.0.0")), None),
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
                    erreur.message, "toolset id cannot use the host prefix",
                    "`h_git` porte le préfixe hôte sous casse réservée, pas le préfixe \
                     catalogue"
                );
            }
            Ok(_) => panic!("`h_git` porte le préfixe hôte réservé, jamais écrit ici"),
        }
    }

    /// Scenario « un toolset invalide est refusé sans fuite de source » (`Must not` de
    /// `./private_toolset.sdd`) : un module qui ne compile pas est refusé via le `check_toolset`
    /// partagé, et le texte de la source ne traverse pas.
    #[tokio::test]
    async fn before_create_refuse_un_toolset_invalide_sans_fuir_le_source() {
        let marque = "SOURCE-A-NE-JAMAIS-CITER-7c21";
        let valeur = serde_json::to_value(toolset("git", "1.0.0", &format!("let x = {marque}(((")))
            .expect("la fixture se sérialise");
        match Entity::before_create(&hook_db(), active_avec(Some(valeur), None), &principal()).await {
            Err(erreur) => {
                assert!(
                    erreur.message.starts_with("invalid toolset:"),
                    "la cause est citée : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains(marque),
                    "le source Rhai ne traverse jamais un `HookError` : {erreur:?}"
                );
            }
            Ok(_) => panic!("un module qui ne compile pas doit être refusé"),
        }
    }

    /// `Must` (`before_update`) : `toolset_id` ne change pas — la nouvelle version nommée `autre`
    /// est refusée sur la ligne `git`.
    #[tokio::test]
    async fn before_update_refuse_un_changement_d_identifiant() {
        let rendu = Entity::before_update(
            &hook_db(),
            active_avec(Some(version_json("autre", "2.0.0")), None),
            &modele(1, "git"),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code sur un `HookError` de la crate");
                assert_eq!(erreur.message, "toolset id cannot change");
            }
            Ok(_) => panic!("renommer un toolset est refusé, comme pour les agents"),
        }
    }

    /// `Must` (`before_update`, étapes de ./toolset.sdd) : une mise à jour qui garde le nom
    /// dérive `version` depuis la nouvelle version. Amendement 2026-12-13 (issue #128) : le hook
    /// reprend `created_at` de `existing` — la valeur de la ligne existante est posée par le hook,
    /// quelle que soit la valeur reçue (l'asymétrie assumée avec `./private_agent.rs` est remplacée
    /// par la règle commune des dix ressources).
    #[tokio::test]
    async fn before_update_derive_les_colonnes_et_reprend_la_date_de_creation() {
        let db = db_avec_compte("sujet-de-test").await;
        let existing = modele(1, "git");
        let rendu = Entity::before_update(
            &db,
            active_avec(Some(version_json("git", "2.0.0")), None),
            &existing,
            &principal(),
        )
        .await
        .expect("une mise à jour qui garde le nom est acceptée");
        assert_eq!(rendu.toolset_id, Set("git".to_string()));
        assert_eq!(rendu.version, Set("2.0.0".to_string()));
        assert_eq!(
            rendu.created_at,
            Set(existing.created_at),
            "`created_at` reprend la date de la ligne existante (issue #128) : {:?}",
            rendu.created_at
        );
    }

    /// Scenario « un module réservé à l'admin, dans le brouillon ou la version active, est refusé
    /// à la sauvegarde » (amendement du 2026-11-11) : la fonction interne avec la liste
    /// `["secrets"]`, un propriétaire non-admin — chaque appel (création puis mise à jour, `draft`
    /// qui accorde `secrets`, puis `active` qui l'accorde) rend un `HookError` sans code nommant
    /// le module et ne citant pas le source.
    #[tokio::test]
    async fn sauvegarde_refuse_un_module_reserve_du_brouillon_ou_de_la_version_active() {
        let db = db_avec_compte("alice").await;
        let principal = principal_sujet("alice");
        for version_reservee in ["draft", "active"] {
            let accordee = version_avec_dependances("2.0.0", &["secrets"]);
            let (active, draft) = if version_reservee == "active" {
                (Some(accordee.clone()), None)
            } else {
                (None, Some(accordee.clone()))
            };
            let rendu_creation = Entity::sauvegarde_avec(
                &db,
                active_avec(active.clone(), draft.clone()),
                None,
                &principal,
                &["secrets"],
            )
            .await;
            match rendu_creation {
                Err(erreur) => assert_refus_module_reserve(&erreur),
                Ok(_) => panic!("`secrets` réservé, posé en {version_reservee}, est refusé à la création"),
            }
            let rendu_mise_a_jour = Entity::sauvegarde_avec(
                &db,
                active_avec(active, draft),
                Some(&modele(1, "git")),
                &principal,
                &["secrets"],
            )
            .await;
            match rendu_mise_a_jour {
                Err(erreur) => assert_refus_module_reserve(&erreur),
                Ok(_) => panic!("`secrets` réservé, posé en {version_reservee}, est refusé à la mise à jour"),
            }
        }
    }

    /// Seconde moitié du Scenario « un module réservé à l'admin … est refusé à la sauvegarde » :
    /// un admin passe avec la même définition, et le droit est relu à chaque sauvegarde — retiré
    /// du groupe admin, le même appel est refusé.
    #[tokio::test]
    async fn sauvegarde_accepte_un_admin_et_relit_son_droit_a_chaque_salvegarde() {
        let db = db_migree_sans_compte().await;
        let alice = resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice");
        crate::users::membership::sync_group_memberships(&db, alice.id, &["admin".to_string()])
            .await
            .expect("alice membre du groupe admin");
        let accordee = version_avec_dependances("1.0.0", &["secrets"]);
        let principal = principal_sujet("alice");
        Entity::sauvegarde_avec(
            &db,
            active_avec(Some(accordee.clone()), None),
            None,
            &principal,
            &["secrets"],
        )
        .await
        .expect("la première sauvegarde, par un admin, est acceptée");
        retirer_appartenances(&db, alice.id).await;
        match Entity::sauvegarde_avec(
            &db,
            active_avec(Some(accordee), None),
            None,
            &principal,
            &["secrets"],
        )
        .await
        {
            Err(erreur) => assert_refus_module_reserve(&erreur),
            Ok(_) => panic!("retirée du groupe admin, alice doit être bridée : le droit est relu"),
        }
    }

    /// Scenario « la dépendance d'un vrai `Toolset` est contrôlée » (amendement du 2026-11-22,
    /// DEC-32/OI-14) : un `lymaille::Toolset` construit par `with_dependency("secrets")` et
    /// sérialisé par `serde_json` — plus un JSON écrit à la main — est refusé à la création puis à
    /// la mise à jour pour un non-admin (`HookError` sans code nommant `secrets`) ; un admin passe
    /// avec la même définition ; un toolset sans dépendance réservée passe.
    #[tokio::test]
    async fn sauvegarde_controle_la_dependance_d_un_vrai_toolset() {
        let db = db_avec_compte("alice").await;
        let principal = principal_sujet("alice");
        let dependante = toolset_avec_dependance("git", "2.0.0", "secrets");
        for colonne in ["draft", "active"] {
            let (active, draft) = if colonne == "active" {
                (Some(dependante.clone()), None)
            } else {
                (None, Some(dependante.clone()))
            };
            match Entity::sauvegarde_avec(
                &db,
                active_avec(active.clone(), draft.clone()),
                None,
                &principal,
                &["secrets"],
            )
            .await
            {
                Err(erreur) => assert_refus_module_reserve(&erreur),
                Ok(_) => panic!(
                    "la dependance `secrets` d'un toolset serialise par la crate, posee en \
                     {colonne}, est refusee a la creation"
                ),
            }
            match Entity::sauvegarde_avec(
                &db,
                active_avec(active, draft),
                Some(&modele(1, "git")),
                &principal,
                &["secrets"],
            )
            .await
            {
                Err(erreur) => assert_refus_module_reserve(&erreur),
                Ok(_) => panic!(
                    "la dependance `secrets` d'un toolset serialise par la crate, posee en \
                     {colonne}, est refusee a la mise a jour"
                ),
            }
        }
        let db_admin = db_migree_sans_compte().await;
        let admin = resolve_user(&db_admin, "root", None)
            .await
            .expect("compte local de root");
        crate::users::membership::sync_group_memberships(&db_admin, admin.id, &["admin".to_string()])
            .await
            .expect("root membre du groupe admin");
        Entity::sauvegarde_avec(
            &db_admin,
            active_avec(Some(dependante), None),
            None,
            &principal_sujet("root"),
            &["secrets"],
        )
        .await
        .expect("un admin passe avec la meme dependance");
        Entity::sauvegarde_avec(
            &db,
            active_avec(Some(version_json("git", "3.0.0")), None),
            None,
            &principal,
            &["secrets"],
        )
        .await
        .expect("un toolset sans dependance reservee passe pour un non-admin");
    }

    /// Scenario « un non-admin ne sauvegarde pas un toolset privé qui dépend de host »
    /// (amendement du 2026-12-12, issue #118, DSD `lymaille#DEC-35`) : par la **fonction
    /// publique** du hook, une création puis une mise à jour dont une version déclare `host` en
    /// dépendance refusent un non-admin (`HookError` sans code nommant `host`, jamais la
    /// source), et rien n'est écrit ; un administrateur réussit avec la même définition.
    #[tokio::test]
    async fn sauvegarde_refuse_a_un_non_admin_un_toolset_prive_dependant_de_host() {
        let db = db_avec_compte("alice").await;
        let principal = principal_sujet("alice");
        let dependant = toolset_avec_dependance("git", "2.0.0", "host");
        let refus_creation =
            Entity::before_create(&db, active_avec(Some(dependant.clone()), None), &principal).await;
        match refus_creation {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code `MRD-*` : {erreur:?}");
                assert!(
                    erreur.message.contains("host"),
                    "le refus nomme le module brut : {erreur:?}"
                );
                assert!(
                    !erreur.message.contains("fn ping"),
                    "le source des modules ne traverse jamais : {erreur:?}"
                );
            }
            Ok(_) => panic!(
                "un non-admin ne sauvegarde pas un toolset privé dépendant de `host` : la \
                 liste brute est fermée aux toolsets privés d'un non-admin (DEC-35)"
            ),
        }
        let refus_mise_a_jour = Entity::before_update(
            &db,
            active_avec(Some(dependant.clone()), None),
            &modele(1, "git"),
            &principal,
        )
        .await;
        match refus_mise_a_jour {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code `MRD-*` : {erreur:?}");
                assert!(
                    erreur.message.contains("host"),
                    "le refus nomme le module brut : {erreur:?}"
                );
            }
            Ok(_) => panic!("la mise à jour par un non-admin est refusée comme la création"),
        }
        let lignes = Entity::find()
            .all(&db)
            .await
            .expect("relecture de la table privée");
        assert!(
            lignes.is_empty(),
            "le hook refuse avant toute écriture, rien n'est écrit : {lignes:?}"
        );
        // Un administrateur réussit avec la même définition.
        let db_admin = db_migree_sans_compte().await;
        let root = resolve_user(&db_admin, "root", None)
            .await
            .expect("compte local de root");
        crate::users::membership::sync_group_memberships(&db_admin, root.id, &["admin".to_string()])
            .await
            .expect("root membre du groupe admin");
        Entity::before_create(
            &db_admin,
            active_avec(Some(dependant), None),
            &principal_sujet("root"),
        )
        .await
        .expect("un administrateur sauvegarde un toolset dépendant de `host`");
    }

    /// Scenario « un non-admin ne sauvegarde pas un toolset privé en forme tableau qui dépend de
    /// host » (amendement du 2026-12-12, issue #118, défaut de lecture des dépendances) :
    /// `lymaille::Toolset` se désérialise aussi depuis un tableau positionnel ; les dépendances
    /// doivent se lire sur le `Toolset` désérialisé, pas sur la clé `dependencies` de la forme
    /// brute. Par le **hook public**, la forme tableau d'un toolset dépendant de `host` est
    /// refusée à un non-admin — en `draft` comme en `active` (`HookError` sans code nommant
    /// `host`, jamais la source), et rien n'est écrit ; un administrateur réussit avec la même
    /// définition.
    #[tokio::test]
    async fn sauvegarde_refuse_a_un_non_admin_un_toolset_prive_en_forme_tableau_dependant_de_host() {
        let db = db_avec_compte("alice").await;
        let principal = principal_sujet("alice");
        for colonne in ["draft", "active"] {
            let dependant = version_tableau_avec_dependance("git", "2.0.0", "host");
            let (active, draft) = if colonne == "active" {
                (Some(dependant.clone()), None)
            } else {
                (None, Some(dependant.clone()))
            };
            let refus_creation =
                Entity::before_create(&db, active_avec(active.clone(), draft.clone()), &principal).await;
            match refus_creation {
                Err(erreur) => {
                    assert!(erreur.code.is_none(), "aucun code `MRD-*` : {erreur:?}");
                    assert!(
                        erreur.message.contains("host"),
                        "le refus nomme le module brut : {erreur:?}"
                    );
                    assert!(
                        !erreur.message.contains("fn ping"),
                        "le source des modules ne traverse jamais : {erreur:?}"
                    );
                }
                Ok(_) => panic!(
                    "un non-admin ne sauvegarde pas un toolset privé en forme tableau dépendant \
                     de `host` (colonne {colonne}) : la dépendance se lit sur le Toolset \
                     désérialisé (issue #118)"
                ),
            }
        }
        let lignes = Entity::find()
            .all(&db)
            .await
            .expect("relecture de la table privée");
        assert!(
            lignes.is_empty(),
            "le hook refuse avant toute écriture, rien n'est écrit : {lignes:?}"
        );
        // Un administrateur réussit avec la même définition.
        let db_admin = db_migree_sans_compte().await;
        let root = resolve_user(&db_admin, "root", None)
            .await
            .expect("compte local de root");
        crate::users::membership::sync_group_memberships(&db_admin, root.id, &["admin".to_string()])
            .await
            .expect("root membre du groupe admin");
        Entity::before_create(
            &db_admin,
            active_avec(
                Some(version_tableau_avec_dependance("git", "2.0.0", "host")),
                None,
            ),
            &principal_sujet("root"),
        )
        .await
        .expect("un administrateur sauvegarde un toolset en forme tableau dépendant de `host`");
    }

    /// Scenario « une panne de lecture est un refus fermé sans détail » (amendement du
    /// 2026-11-11, DSD `hooks-async` `DEC-7`) : la lecture du compte échoue d'un `DbErr`
    /// détaillée — le `HookError` rendu, sans code, a pour message **exactement**
    /// `authorization check unavailable`, sans texte de la `DbErr` ni source des modules.
    #[tokio::test]
    async fn sauvegarde_refuse_en_ferme_sur_panne_de_lecture() {
        let rendu = Entity::before_create(
            &db_lecture_en_echec(),
            active_avec(None, Some(version_json("git", "1.0.0"))),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code `MRD-*` : {erreur:?}");
                assert_eq!(
                    erreur.message, "authorization check unavailable",
                    "la panne de lecture rend le texte fixe du `Must`"
                );
                assert!(
                    !erreur.message.contains("PANNE-DE-LECTURE-marquee-4e1a"),
                    "le texte de la `DbErr` ne traverse jamais : {erreur:?}"
                );
            }
            Ok(_) => panic!("une panne de lecture du compte devait refuser la sauvegarde"),
        }
    }

    /// Scenario « cloisonnement par propriétaire » : `alice` et `bob` ont chacun un toolset `git`,
    /// et la liste de chacun ne rend que sa ligne (`OwnerOnly` + colonne propriétaire, tranchés
    /// par le moteur d'accès, pas par le hook — même motif que `./user_context.rs`).
    #[tokio::test]
    async fn chacun_ne_liste_que_ses_toolsets() {
        let db = test_db().await;
        let alice = resolve_user(&db, "alice", None)
            .await
            .expect("compte local d'alice");
        let bob = resolve_user(&db, "bob", None).await.expect("compte local de bob");
        for compte in [&alice, &bob] {
            Entity::insert(ActiveModel {
                id: NotSet,
                owner_id: Set(compte.id),
                toolset_id: Set("git".to_string()),
                version: Set("1.0.0".to_string()),
                active: Set(Some(version_json("git", "1.0.0"))),
                draft: Set(None),
                created_at: Set(Utc::now()),
            })
            .exec(&db)
            .await
            .expect("le toolset `git` est inséré pour chaque propriétaire");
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
    /// 2026-11-13 de `./private_toolset.sdd`) : l'appel compile (le `Model` dérive
    /// `utoipa::ToSchema`), le schéma porte toutes les colonnes, `created_at` est un
    /// `string`/`date-time` et `active` comme `draft` sont des objets libres sans propriétés.
    #[test]
    fn resource_openapi_compile_et_decrit_ressource() {
        let fragment = crate::rest::openapi::resource_openapi::<Entity>();
        let json = serde_json::to_value(&fragment).expect("le fragment OpenAPI se sérialise");
        let schema = json
            .get("components")
            .and_then(|c| c.get("schemas"))
            .and_then(|s| s.get("LymailleToolsets"))
            .unwrap_or_else(|| panic!("le schéma du `Model` figure dans les composants : {json}"));
        let proprietes = schema["properties"]
            .as_object()
            .expect("le schéma du `Model` porte ses propriétés");
        for colonne in [
            "id",
            "owner_id",
            "toolset_id",
            "version",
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
        for colonne in ["active", "draft"] {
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

    /// Scenario « l'export TypeScript du Model correspond à la sérialisation » (issue #72,
    /// `./private_toolset.sdd`) : la déclaration `private_toolset.ts` écrite par `export_typescript` de
    /// `../interactive/event.sdd` porte exactement les colonnes du `Model` — chaque clé du JSON
    /// du `Model` sérialisé est une propriété, et aucune propriété n'est en trop — avec `number`
    /// pour les entiers, `string` pour la date et la colonne JSON typée par le type de
    /// `lymaille` correspondant. La sérialisation du `Model` n'a pas changé (mêmes clés, mêmes
    /// valeurs : le JSON est celui des colonnes, vérifié par l'égalité des ensembles).
    #[test]
    fn lexport_typescript_du_modele_correspond_a_la_serialisation() {
        let dir = crate::lymaille::interactive::event::tests::scratch_dir("export-private_toolset");
        let rendu = crate::lymaille::interactive::event::export_typescript(&dir)
            .expect("l'export TypeScript réussit");
        let chemin = dir.join("PrivateToolsetModel.ts");
        assert!(
            rendu.contains(&chemin),
            "`private_toolset.ts` est dans les chemins rendus"
        );
        let texte = std::fs::read_to_string(&chemin).expect("`private_toolset.ts` s'écrit et se relit");
        assert!(
            texte.contains("export type PrivateToolsetModel = {"),
            "la déclaration porte le nom distinct `PrivateToolsetModel`, pas le simple `Model` : {texte}"
        );
        let modele = modele(1, "ts_prive");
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
            type_de("active"),
            "Toolset | null",
            "colonne active typée Toolset | null dans la déclaration"
        );
        assert_eq!(
            type_de("draft"),
            "Toolset | null",
            "colonne draft typée Toolset | null dans la déclaration"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Issue #128 — Scenario « le corps minimal suffit et les dates sont celles du serveur »
    /// (`./private_toolset.sdd`) : un corps sans `id`, `created_at`, `owner_id` ni colonnes dérivées
    /// (`toolset_id`, `version`) se désérialise en `Model` et crée ; le même corps portant un
    /// `created_at` du passé met à jour sans que la date bouge — l'instant de création est celui du
    /// hook, la valeur du client est ignorée, les colonnes dérivées sont remplies. Aucun contrôle
    /// de droit ne lit `owner_id` dans le corps.
    #[tokio::test]
    async fn le_corps_minimal_suffit_et_les_dates_sont_celles_du_serveur() {
        use sea_orm::IntoActiveModel as _;
        let db = db_avec_compte("sujet-de-test").await;
        let corps = json!({ "draft": version_json("git", "1.0.0") });
        let modelee: Model = serde_json::from_value(corps.clone()).expect("le corps minimal se désérialise");
        let rendu = Entity::before_create(&db, modelee.into_active_model(), &principal())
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
            rendu.toolset_id,
            Set("git".to_string()),
            "colonne dérivée remplie"
        );
        assert_eq!(rendu.version, Set("1.0.0".to_string()), "colonne dérivée remplie");
        let mut corps_avec_date = corps;
        corps_avec_date["created_at"] = json!("2020-01-01T00:00:00Z");
        let modelee_avec_date: Model =
            serde_json::from_value(corps_avec_date).expect("le corps avec une date du passé se désérialise");
        let existing = Model {
            id: 1,
            owner_id: 7,
            toolset_id: "git".to_string(),
            version: "1.0.0".to_string(),
            active: None,
            draft: Some(version_json("git", "1.0.0")),
            created_at: cree,
        };
        let rendu_maj = Entity::before_update(
            &db,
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
