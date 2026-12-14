//! Entité `lymaille_profiles` (feature `lymaille`) — contrat porté par `./profile.sdd`.
//!
//! Table `miryad_lymaille_profiles` : les profils de modèle, configuration globale administrée
//! par l'admin — un profil nomme un provider et un modèle (une `lymaille::ModelProfile`), et une
//! définition d'agent le désigne par son nom. Ni propriétaire ni préfixe `G_` (DSD `DEC-14`).

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::auth::AuthPrincipal;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;

/// Profil de modèle persisté — la table `miryad_lymaille_profiles` posée par `../migration.rs`,
/// colonnes du contrat `Must` de ./profile.sdd.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize, utoipa::ToSchema, ts_rs::TS)]
#[ts(rename = "ProfileModel")]
#[sea_orm(table_name = "miryad_lymaille_profiles")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate). Facultative
    /// dans le corps (issue #128, ./mod.sdd).
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Nom du profil, copie dérivée de `profile.name` par les hooks — libellé de la ressource,
    /// unique (contrainte de la migration). Facultative dans le corps (issue #128).
    #[serde(default)]
    pub name: String,
    /// L'`lymaille::ModelProfile` complète, colonne JSON : la source de vérité, désérialisée et
    /// validée par les hooks.
    #[schema(value_type = Object)]
    #[ts(as = "::lymaille::ModelProfile")]
    pub profile: serde_json::Value,
    /// Horodatage de création, posé par le hook de création. Facultative dans le corps : la valeur
    /// du client est ignorée, l'instant de création est celui du serveur (issue #128) ; `before_update`
    /// le reprend de la ligne existante.
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    #[ts(type = "string")]
    pub created_at: DateTimeUtc,
}

/// Aucune relation : la référence au provider est un nom, résolu à l'exécution, sans clé
/// étrangère.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

impl Entity {
    /// Porte commune de `before_create` et `before_update`, dans l'ordre du `Must` de
    /// ./profile.sdd : `profile` est un objet JSON, se désérialise en `lymaille::ModelProfile`
    /// (la cause traverse), porte un nom non vide, et ce nom ne change pas sur une mise à jour.
    /// `name` est toujours la copie dérivée du profil. L'existence du provider nommé n'est pas
    /// vérifiée en base : résolue à l'exécution (`Must not`).
    fn valider_et_deriver(
        mut active: ActiveModel,
        existing: Option<&Model>,
    ) -> Result<ActiveModel, HookError> {
        let brute = match &active.profile {
            ActiveValue::Set(valeur) | ActiveValue::Unchanged(valeur) if valeur.is_object() => Some(valeur),
            ActiveValue::Set(_) | ActiveValue::Unchanged(_) | ActiveValue::NotSet => None,
        };
        let Some(brute) = brute else {
            return Err(HookError::new("profile is required"));
        };
        let profil: ::lymaille::ModelProfile = serde_json::from_value(brute.clone())
            .map_err(|cause| HookError::new(format!("invalid profile: {cause}")))?;
        if profil.name().trim().is_empty() {
            return Err(HookError::new("invalid profile: the name is empty"));
        }
        if let Some(ligne) = existing
            && profil.name() != ligne.name.as_str()
        {
            return Err(HookError::new("profile name cannot change"));
        }
        active.name = ActiveValue::Set(profil.name().to_owned());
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

/// Métadonnées et hooks de la ressource `lymaille_profiles`, lue à l'identique par REST et MCP :
/// lecture par tout authentifié, écriture par l'admin seul, sans propriétaire.
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "lymaille_profiles"
    }

    fn read_policy() -> AccessPolicy {
        AccessPolicy::Public
    }

    fn write_policy() -> AccessPolicy {
        AccessPolicy::AdminOnly
    }

    fn owner_column() -> Option<<Self as EntityTrait>::Column> {
        None
    }

    fn filter_column() -> Option<<Self as EntityTrait>::Column> {
        None
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Name)
    }

    /// Valide le profil et dérive `name` — voir `Entity::valider_et_deriver`.
    fn before_create<C>(
        db: &C,
        active: Self::ActiveModel,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move { Entity::valider_et_deriver(active, None) }
    }

    /// Mêmes étapes que [`Self::before_create`], plus le nom : renommer un profil est refusé.
    fn before_update<C>(
        db: &C,
        active: Self::ActiveModel,
        existing: &Self::Model,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move { Entity::valider_et_deriver(active, Some(existing)) }
    }

    // `before_delete` volontairement non surdéclaré : le défaut identité du trait s'applique
    // (./profile.sdd).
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
    use ::lymaille::ModelProfile;
    use chrono::TimeZone as _;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use serde_json::json;

    // ── Fixtures — purement mémoire : hooks purs, aucune connexion.

    fn principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: "sujet-de-test".to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    fn profil_json(nom: &str, fournisseur: &str, modele: &str) -> serde_json::Value {
        serde_json::to_value(ModelProfile::new(
            nom.to_string(),
            fournisseur.to_string(),
            modele.to_string(),
        ))
        .expect("la fixture se sérialise")
    }

    /// `ActiveModel` dans la forme qui atteint le hook : `name` faux (le hook doit le réécrire).
    fn active_avec(profil: serde_json::Value) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            name: Set("faux-nom".to_string()),
            profile: Set(profil),
            created_at: NotSet,
        }
    }

    fn modele(nom: &str) -> Model {
        Model {
            id: 1,
            name: nom.to_string(),
            profile: profil_json(nom, "local", "qwen3"),
            created_at: chrono::Utc.with_ymd_and_hms(2026, 11, 1, 12, 0, 0).unwrap(),
        }
    }

    /// Scenario « un profil valide dérive son nom » : le `name` faux de l'entrée est réécrit
    /// depuis le profil, l'horodatage de création est posé.
    #[tokio::test]
    async fn before_create_accepte_un_profil_valide_et_derive_son_nom() {
        let rendu = Entity::before_create(
            &hook_db(),
            active_avec(profil_json("qwen", "local", "qwen3")),
            &principal(),
        )
        .await
        .expect("un profil valide est accepté");
        assert_eq!(rendu.name, Set("qwen".to_string()), "`name` est dérivé du profil");
        assert!(
            matches!(rendu.created_at, Set(_)),
            "`created_at` est posé par le hook de création"
        );
    }

    /// Scenario « un profil invalide est refusé » : sans `provider`, la désérialisation échoue et
    /// sa cause est citée.
    #[tokio::test]
    async fn before_create_refuse_un_profil_invalide() {
        let sans_fournisseur = json!({ "name": "x", "model": "qwen3" });
        match Entity::before_create(&hook_db(), active_avec(sans_fournisseur), &principal()).await {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code sur un `HookError` de la crate");
                assert!(
                    erreur.message.starts_with("invalid profile:"),
                    "la cause de la désérialisation est citée : {erreur:?}"
                );
            }
            Ok(_) => panic!("un profil sans fournisseur devait être refusé"),
        }
    }

    /// `Must` : `profile` absent (`NotSet`) ou non objet est refusé avant toute désérialisation.
    #[tokio::test]
    async fn before_create_refuse_un_profil_absent_ou_non_objet() {
        let sans = ActiveModel {
            profile: NotSet,
            ..active_avec(serde_json::Value::Null)
        };
        match Entity::before_create(&hook_db(), sans, &principal()).await {
            Err(erreur) => assert_eq!(erreur.message, "profile is required"),
            Ok(_) => panic!("un profil `NotSet` doit être refusé"),
        }
        match Entity::before_create(&hook_db(), active_avec(json!("qwen")), &principal()).await {
            Err(erreur) => assert_eq!(erreur.message, "profile is required"),
            Ok(_) => panic!("un profil non objet doit être refusé"),
        }
    }

    /// `Must` : un profil au nom vide est refusé (le nom dérivé serait inutilisable).
    #[tokio::test]
    async fn before_create_refuse_un_profil_sans_nom() {
        let sans_nom = json!({ "name": " ", "provider": "local", "model": "qwen3" });
        match Entity::before_create(&hook_db(), active_avec(sans_nom), &principal()).await {
            Err(erreur) => assert!(
                erreur.message.starts_with("invalid profile:"),
                "le refus cite sa cause : {erreur:?}"
            ),
            Ok(_) => panic!("un profil au nom vide ne peut être nommé"),
        }
    }

    /// Scenario « renommer est refusé » : le nouveau profil nommé `autre` ne doit pas être
    /// accepté sur la ligne `qwen`.
    #[tokio::test]
    async fn before_update_refuse_un_renommage() {
        let rendu = Entity::before_update(
            &hook_db(),
            active_avec(profil_json("autre", "local", "qwen3")),
            &modele("qwen"),
            &principal(),
        )
        .await;
        match rendu {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "aucun code sur un `HookError` de la crate");
                assert_eq!(erreur.message, "profile name cannot change");
            }
            Ok(_) => panic!("renommer un profil est refusé"),
        }
    }

    /// Scenario « politiques » : les métadonnées du `Must`, exactes.
    #[test]
    fn politiques() {
        assert_eq!(Entity::resource_name(), "lymaille_profiles");
        assert_eq!(Entity::read_policy(), AccessPolicy::Public);
        assert_eq!(Entity::write_policy(), AccessPolicy::AdminOnly);
        assert!(Entity::owner_column().is_none(), "aucun propriétaire");
        assert!(Entity::filter_column().is_none());
        assert!(matches!(Entity::label_column(), Some(Column::Name)));
    }

    /// Scenario « `resource_openapi` compile et décrit la ressource » (issue #79, amendement du
    /// 2026-11-13 de ./profile.sdd) : l'appel compile (le `Model` dérive `utoipa::ToSchema`), le
    /// schéma porte toutes les colonnes, `created_at` est un `string`/`date-time` et `profile`
    /// est un objet libre sans propriétés.
    #[test]
    fn resource_openapi_compile_et_decrit_ressource() {
        let fragment = crate::rest::openapi::resource_openapi::<Entity>();
        let json = serde_json::to_value(&fragment).expect("le fragment OpenAPI se sérialise");
        let schema = json
            .get("components")
            .and_then(|c| c.get("schemas"))
            .and_then(|s| s.get("LymailleProfiles"))
            .unwrap_or_else(|| panic!("le schéma du `Model` figure dans les composants : {json}"));
        let proprietes = schema["properties"]
            .as_object()
            .expect("le schéma du `Model` porte ses propriétés");
        for colonne in ["id", "name", "profile", "created_at"] {
            assert!(
                proprietes.contains_key(colonne),
                "colonne {colonne} absente du schéma : {schema}"
            );
        }
        assert_eq!(proprietes["created_at"]["type"], "string");
        assert_eq!(proprietes["created_at"]["format"], "date-time");
        assert_eq!(
            proprietes["profile"]["type"], "object",
            "`profile` est décrit en objet libre"
        );
        assert!(
            proprietes["profile"].get("properties").is_none(),
            "l'objet libre de `profile` ne détaille aucune propriété : {}",
            proprietes["profile"]
        );
    }

    /// Scenario « l'export TypeScript du Model correspond à la sérialisation » (issue #72,
    /// `./profile.sdd`) : la déclaration `profile.ts` écrite par `export_typescript` de
    /// `../interactive/event.sdd` porte exactement les colonnes du `Model` — chaque clé du JSON
    /// du `Model` sérialisé est une propriété, et aucune propriété n'est en trop — avec `number`
    /// pour les entiers, `string` pour la date et la colonne JSON typée par le type de
    /// `lymaille` correspondant. La sérialisation du `Model` n'a pas changé (mêmes clés, mêmes
    /// valeurs : le JSON est celui des colonnes, vérifié par l'égalité des ensembles).
    #[test]
    fn lexport_typescript_du_modele_correspond_a_la_serialisation() {
        let dir = crate::lymaille::interactive::event::tests::scratch_dir("export-profile");
        let rendu = crate::lymaille::interactive::event::export_typescript(&dir)
            .expect("l'export TypeScript réussit");
        let chemin = dir.join("ProfileModel.ts");
        assert!(
            rendu.contains(&chemin),
            "`profile.ts` est dans les chemins rendus"
        );
        let texte = std::fs::read_to_string(&chemin).expect("`profile.ts` s'écrit et se relit");
        assert!(
            texte.contains("export type ProfileModel = {"),
            "la déclaration porte le nom distinct `ProfileModel`, pas le simple `Model` : {texte}"
        );
        let modele = modele("rapide");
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
            type_de("profile"),
            "ModelProfile",
            "colonne profile typée ModelProfile dans la déclaration"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Issue #128 — Scenario « le corps minimal suffit et les dates sont celles du serveur »
    /// (`./profile.sdd`) : un corps sans `id`, `created_at` ni `name` se désérialise en `Model` et
    /// crée ; le même corps portant un `created_at` du passé met à jour sans que la date bouge —
    /// l'instant de création est celui du hook, la valeur du client est ignorée, la colonne
    /// dérivée `name` est remplie.
    #[tokio::test]
    async fn le_corps_minimal_suffit_et_les_dates_sont_celles_du_serveur() {
        use sea_orm::IntoActiveModel as _;
        let profil = profil_json("rapide", "local", "qwen3");
        let corps = json!({ "profile": profil.clone() });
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
        assert_eq!(rendu.name, Set("rapide".to_string()), "colonne dérivée remplie");
        let mut corps_avec_date = corps;
        corps_avec_date["created_at"] = json!("2020-01-01T00:00:00Z");
        let modelee_avec_date: Model =
            serde_json::from_value(corps_avec_date).expect("le corps avec une date du passé se désérialise");
        let existing = Model {
            id: 1,
            name: "rapide".to_string(),
            profile: profil,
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
