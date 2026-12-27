//! Ressources de définition de l'hôte `lymaille` (feature `lymaille`) — contrat porté par
//! `./mod.sdd`, amendé lot 2 (DSD `DEC-19`, `DEC-20`).
//!
//! Onze entités `MiryadResource`, deux familles, administrées par le CRUD REST et MCP générique de
//! la crate — le montage applicatif (`rest::resource_router`) n'est pas de ce module, et aucune
//! ressource n'est enregistrée par défaut :
//!
//! Famille catalogue (tables `catalog_*`, écriture `AdminOnly`, `owner_column() = None`) :
//!
//! - [`agent::Entity`](crate::lymaille::definitions::agent::Entity) — `lymaille_catalog_agents` : définitions d'agent, lecture `Public`, filtre
//!   et libellé sur les colonnes dérivées ;
//! - [`toolset::Entity`](crate::lymaille::definitions::toolset::Entity) — `lymaille_catalog_toolsets` : toolsets, version active et brouillon sur
//!   la même ligne (DSD `DEC-18`), mêmes politiques ;
//! - [`profile::Entity`](crate::lymaille::definitions::profile::Entity) — `lymaille_profiles` : profils de modèle, mêmes politiques ;
//! - [`provider::Entity`](crate::lymaille::definitions::provider::Entity) — `lymaille_providers` : moteurs d'inférence, `AdminOnly` en lecture
//!   comme en écriture (DSD `DEC-16`) ;
//! - [`context_type::Entity`](crate::lymaille::definitions::context_type::Entity) — `lymaille_catalog_context_types` : types de contexte, lecture
//!   `Public`, écriture `AdminOnly` ;
//! - [`catalog_context::Entity`](crate::lymaille::definitions::catalog_context::Entity) — `lymaille_catalog_contexts` : contextes de toolset du
//!   catalogue, mêmes politiques ;
//! - [`mcp_server::Entity`](crate::lymaille::definitions::mcp_server::Entity) — `lymaille_mcp_servers` : serveurs MCP déclarés par l'admin,
//!   références seules, `AdminOnly` en lecture comme en écriture.
//!
//! Famille privée (tables distinctes, `owner_id` non nul, `OwnerOnly` en lecture comme en
//! écriture) :
//!
//! - [`private_agent::Entity`](crate::lymaille::definitions::private_agent::Entity) — `lymaille_agents` : définitions d'agent privées de leur
//!   propriétaire, écrites par les stores ;
//! - [`private_toolset::Entity`](crate::lymaille::definitions::private_toolset::Entity) — `lymaille_toolsets` : toolsets privés, version active et
//!   brouillon sur la même ligne ;
//! - [`user_context::Entity`](crate::lymaille::definitions::user_context::Entity) — `lymaille_contexts` : contextes de toolset personnels ;
//! - [`private_context_type::Entity`](crate::lymaille::definitions::private_context_type::Entity) — `lymaille_context_types` : types de contexte
//!   personnels (seconde ressource de la paire des types de contexte, DSD
//!   `miryad-core/lymaille#DEC-39`), sans aucun droit de script.
//!
//! Agents et toolsets du catalogue portent un identifiant préfixé `G_` (DSD `DEC-9`), refusé sur
//! les lignes privées (DSD `DEC-19`). Les tables internes (sessions, mémoires) n'ont pas d'entité
//! ici (DSD `DEC-14`).
//!
//! Aucun ré-export à plat : les noms `Entity`, `Model` et `ActiveModel` collisionnent ; chaque
//! entité s'atteint par son chemin, par exemple
//! `rest::resource_router::<definitions::agent::Entity>()` (même motif que
//! `workflow::definition::Entity`). Les secrets n'y figurent jamais : un `provider` ni un
//! `mcp_server` ne portent que des références, validées comme telles à l'écriture.
//!
//! Dérives de schéma (amendement du 2026-11-13, issues #79 et #72) : chacun des onze `Model`
//! dérive `utoipa::ToSchema` sous la feature `lymaille` — qui implique `db` — pour que
//! `rest::openapi::resource_openapi::<Entity>()` compile sur chaque ressource ; la dérive
//! `ts_rs::TS` (issue #72, exportée par ../interactive/event.sdd, typage des colonnes JSON par
//! les types amont de `lymaille`) s'y ajoute sans rien changer d'autre. Ces dérives n'ajoutent aucun
//! attribut `serde` et ne changent aucune sérialisation ; le contrat de chaque colonne
//! (`DateTimeUtc` en `string`/`date-time`, colonnes JSON en objets libres ou tableaux de
//! chaînes selon la spec de l'entité) est dans la spec de l'entité.

/// Définitions d'agent du catalogue (`src/lymaille/definitions/agent.sdd`).
pub mod agent;

/// Toolsets du catalogue, version active et brouillon (`src/lymaille/definitions/toolset.sdd`).
pub mod toolset;

/// Définitions d'agent privées de leur propriétaire, `OwnerOnly`
/// (`src/lymaille/definitions/private_agent.sdd`).
pub mod private_agent;

/// Toolsets privés de leur propriétaire, version active et brouillon sur la même ligne,
/// `OwnerOnly` (`src/lymaille/definitions/private_toolset.sdd`).
pub mod private_toolset;

/// Profils de modèle (`src/lymaille/definitions/profile.sdd`).
pub mod profile;

/// Moteurs d'inférence, références seules (`src/lymaille/definitions/provider.sdd`).
pub mod provider;

/// Types de contexte du catalogue (`src/lymaille/definitions/context_type.sdd`).
pub mod context_type;

/// Contextes de toolset du catalogue (`src/lymaille/definitions/catalog_context.sdd`).
pub mod catalog_context;

/// Contextes de toolset personnels, `OwnerOnly` (`src/lymaille/definitions/user_context.sdd`).
pub mod user_context;

/// Types de contexte personnels de leur propriétaire, seconde ressource de la paire des types de
/// contexte, sans aucun droit de script, `OwnerOnly`
/// (`src/lymaille/definitions/private_context_type.sdd`, DSD `miryad-core/lymaille#DEC-39`).
pub mod private_context_type;

/// Serveurs MCP déclarés par l'admin, références seules, `AdminOnly` en lecture comme en écriture
/// (`src/lymaille/definitions/mcp_server.sdd`).
pub mod mcp_server;

#[cfg(test)]
mod tests {
    use super::agent;
    use super::catalog_context;
    use super::context_type;
    use super::mcp_server;
    use super::private_agent;
    use super::private_context_type;
    use super::private_toolset;
    use super::profile;
    use super::provider;
    use super::toolset;
    use super::user_context;
    use crate::resource::MiryadResource as _;

    /// Scenario « les quatre entités sont atteignables », étendu par l'amendement lot 2 puis par
    /// la paire des types de contexte (DSD `miryad-core/lymaille#DEC-39`) : les onze chemins
    /// (`definitions::<module>::Entity`) résolvent et leurs `resource_name()` sont distincts deux
    /// à deux (le montage du moteur refuserait un doublon).
    #[test]
    fn les_onze_ressources_sont_atteignables_et_leurs_noms_distincts() {
        let noms = [
            agent::Entity::resource_name(),
            toolset::Entity::resource_name(),
            profile::Entity::resource_name(),
            provider::Entity::resource_name(),
            private_agent::Entity::resource_name(),
            private_toolset::Entity::resource_name(),
            context_type::Entity::resource_name(),
            catalog_context::Entity::resource_name(),
            user_context::Entity::resource_name(),
            private_context_type::Entity::resource_name(),
            mcp_server::Entity::resource_name(),
        ];
        assert_eq!(
            noms,
            [
                "lymaille_catalog_agents",
                "lymaille_catalog_toolsets",
                "lymaille_profiles",
                "lymaille_providers",
                "lymaille_agents",
                "lymaille_toolsets",
                "lymaille_catalog_context_types",
                "lymaille_catalog_contexts",
                "lymaille_contexts",
                "lymaille_context_types",
                "lymaille_mcp_servers",
            ],
            "les noms documentés dans le bloc `//!` sont ceux des ressources"
        );
        for (premiere, premiere_nom) in noms.iter().enumerate() {
            for seconde_nom in noms.iter().skip(premiere + 1) {
                assert_ne!(
                    premiere_nom, seconde_nom,
                    "deux ressources ne peuvent partager un nom"
                );
            }
        }
    }

    // ── Issue #128 (`./mod.sdd`, amendement du 2026-12-13) — le moteur générique ─────────
    // Les tests ci-dessus et les tests-hooks des onze enfants prouvent les hooks en direct ;
    // ceux-ci passent par le moteur utilisé par REST et MCP (`rest::core::create` puis
    // `rest::core::update`) : un corps qui omet `id`, `created_at`, `owner_id` et les colonnes
    // recalculées par les hooks est accepté, `id` et `created_at` sont posés par le serveur,
    // `owner_id` vient de l'appelant même si le corps en forge un autre, et la mise à jour garde
    // `created_at` et `owner_id`.

    use crate::auth::AuthPrincipal;
    use crate::auth::PrincipalSource;
    use crate::lymaille::store::test_support::test_db;
    use crate::rest::RestEntity;
    use crate::rest::openapi::OpenApiEntity;
    use crate::users::group;
    use crate::users::membership::sync_group_memberships;
    use crate::users::resolve_user;
    use ::lymaille::{
        AgentDefinition, AgentKind, ContextLevel, ContextType, ModelProfile, Provider, ProviderLevel,
        Toolset, ToolsetContext,
    };
    use sea_orm::DatabaseConnection;
    use serde_json::Value;
    use serde_json::json;
    use vynil_core::Semver;

    /// Principal administrateur — écriture des ressources du catalogue (`AdminOnly`). Le compte
    /// local est résolu puis membre du groupe `admin`.
    async fn admin(db: &DatabaseConnection, sujet: &str) -> AuthPrincipal {
        let compte = resolve_user(db, sujet, None).await.expect("compte local de test");
        sync_group_memberships(db, compte.id, &[group::ADMIN_GROUP_NAME.to_owned()])
            .await
            .expect("appartenance au groupe admin");
        principal(&compte.subject)
    }

    /// Principal lambda — ressources privées (`OwnerOnly`) : le compte local est résolu, sans
    /// groupe ; il devient le propriétaire des lignes qu'il crée.
    async fn simple(db: &DatabaseConnection, sujet: &str) -> AuthPrincipal {
        resolve_user(db, sujet, None).await.expect("compte local de test");
        principal(sujet)
    }

    fn principal(sujet: &str) -> AuthPrincipal {
        AuthPrincipal {
            subject: sujet.to_owned(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// `DateTimeUtc` rendu par la sérialisation d'un `Model` — un RFC 3339.
    fn instant(texte: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(texte)
            .unwrap_or_else(|cause| panic!("`created_at` est un RFC 3339 : {cause}"))
            .with_timezone(&chrono::Utc)
    }

    /// Aller-retour complet du moteur générique REST/MCP ([`create`](crate::rest::core::create)
    /// puis [`update`](crate::rest::core::update)) avec `corps` minimal : le corps (un `owner_id`
    /// forgé en plus, ignoré par les entités sans colonne) crée, puis le même corps portant un
    /// `created_at` et un `owner_id` forgés met à jour. Rend le JSON de la ligne créée puis de la
    /// ligne mise à jour, pour les assertions propres à chaque ressource.
    async fn moteur_corps_minimal<E>(
        db: &DatabaseConnection,
        principal_appelant: &AuthPrincipal,
        corps: Value,
    ) -> (Value, Value)
    where
        E: RestEntity,
    {
        let mut corps_forge = corps.clone();
        corps_forge["owner_id"] = json!(999_999);
        let cree_modele: E::Model =
            serde_json::from_value(corps_forge).expect("le corps minimal forgé se désérialise");
        let cree = crate::rest::core::create::<E>(db, principal_appelant, cree_modele)
            .await
            .expect("le corps minimal crée via le moteur générique");
        let cree = serde_json::to_value(&cree).expect("la ligne créée se sérialise");
        assert!(
            cree["id"].as_i64().is_some_and(|identifiant| identifiant > 0),
            "`id` est posé par le serveur, jamais choisi par le client : {cree}"
        );
        let cree_instant = instant(cree["created_at"].as_str().expect("`created_at` est une date"));
        let maintenant = chrono::Utc::now();
        assert!(
            cree_instant <= maintenant,
            "`created_at` ne dépasse pas l'instant : {cree_instant}"
        );
        assert!(
            maintenant.signed_duration_since(cree_instant).num_seconds() < 60,
            "`created_at` est l'instant de création : {cree_instant}"
        );
        if E::owner_column().is_some() {
            let appelant = resolve_user(
                db,
                principal_appelant.subject.as_str(),
                principal_appelant.email.as_deref(),
            )
            .await
            .expect("l'appelant est résolu");
            assert_eq!(
                cree["owner_id"],
                json!(appelant.id),
                "`owner_id` vient de l'appelant même si le corps en forge un autre : {cree}"
            );
        }

        let mut maj_corps = corps;
        maj_corps["created_at"] = json!("2020-01-01T00:00:00Z");
        maj_corps["owner_id"] = json!(999_999);
        let maj_modele: E::Model =
            serde_json::from_value(maj_corps).expect("le corps de mise à jour forgé se désérialise");
        let identifiant = i32::try_from(cree["id"].as_i64().expect("`id` est un entier"))
            .expect("`id` tient dans un entier i32");
        let maj = crate::rest::core::update::<E>(db, principal_appelant, identifiant, maj_modele)
            .await
            .expect("la mise à jour au corps minimal réussit via le moteur générique");
        let maj = serde_json::to_value(&maj).expect("la ligne mise à jour se sérialise");
        assert_eq!(
            maj["created_at"], cree["created_at"],
            "`created_at` reste l'instant de création, la valeur forgée du client est ignorée : {maj}"
        );
        if E::owner_column().is_some() {
            assert_eq!(
                maj["owner_id"], cree["owner_id"],
                "`owner_id` reste celui de la ligne, la valeur forgée du client est ignorée : {maj}"
            );
        }
        (cree, maj)
    }

    // ── Fixtures — les mêmes formes que les tests-hooks des enfants ───────────────────────

    fn definition_agent(id: &str, nature: AgentKind) -> Value {
        serde_json::to_value(AgentDefinition::new(
            id.to_owned(),
            nature,
            "le prompt".to_owned(),
        ))
        .expect("la fixture se sérialise")
    }

    fn version_toolset(nom: &str) -> Value {
        let construit = Toolset::new(
            nom.to_owned(),
            "toolset de test".to_owned(),
            Semver::parse("1.0.0").expect("la version est valide"),
            "fn ping() { 1 }".to_owned(),
        )
        .expect("le toolset est de forme valide");
        serde_json::to_value(construit).expect("la fixture se sérialise")
    }

    fn profil_modele(nom: &str) -> Value {
        serde_json::to_value(ModelProfile::new(
            nom.to_owned(),
            "local".to_owned(),
            "qwen3".to_owned(),
        ))
        .expect("la fixture se sérialise")
    }

    fn provider_local() -> Value {
        let construit = Provider::new(
            "local".to_owned(),
            "openai".to_owned(),
            "http://llm:8080/v1".to_owned(),
            Some("LLM_API_KEY".to_owned()),
            ProviderLevel::User,
        )
        .expect("le provider est de forme valide");
        serde_json::to_value(construit).expect("la fixture se sérialise")
    }

    fn type_contexte(nom: &str) -> Value {
        let construit = ContextType::new(
            "cluster".to_owned(),
            Semver::parse("1.0.0").expect("la version est valide"),
            json!({ "type": "object" }),
        )
        .expect("le type de contexte est de forme valide");
        let mut valeur = serde_json::to_value(construit).expect("la fixture se sérialise");
        valeur
            .as_object_mut()
            .expect("la forme sérialisée d'un `ContextType` est un objet")
            .insert("name".to_owned(), json!(nom));
        valeur
    }

    fn contexte_toolset(nom: &str, niveau: ContextLevel) -> Value {
        let construit = ToolsetContext::new(nom.to_owned(), niveau).expect("le contexte se construit");
        let mut valeur = serde_json::to_value(construit).expect("la fixture se sérialise");
        valeur
            .as_object_mut()
            .expect("la forme sérialisée d'un `ToolsetContext` est un objet")
            .insert("parameters".to_owned(), json!({ "namespace": nom }));
        valeur
    }

    // ── Un test moteur par ressource — Issue #128 ─────────────────────────────────────────

    /// Issue #128 — `lymaille_catalog_agents` : le corps minimal (la seule `definition`) crée et
    /// met à jour ; les colonnes dérivées sont remplies par les hooks.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_agents() {
        let db = test_db().await;
        let admin = admin(&db, "admin-agents").await;
        let (cree, _maj) = moteur_corps_minimal::<agent::Entity>(
            &db,
            &admin,
            json!({ "definition": definition_agent("G_dev", AgentKind::Work) }),
        )
        .await;
        assert_eq!(cree["agent_id"], json!("G_dev"), "colonne dérivée remplie");
        assert_eq!(cree["kind"], json!("work"), "colonne dérivée remplie");
        assert_eq!(cree["profile"], json!(String::new()), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_catalog_toolsets` : le corps minimal (le seul `draft`) crée et met
    /// à jour ; `toolset_id` et `version` sont dérivées de la version.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_toolsets() {
        let db = test_db().await;
        let admin = admin(&db, "admin-toolsets").await;
        let (cree, _maj) = moteur_corps_minimal::<toolset::Entity>(
            &db,
            &admin,
            json!({ "draft": version_toolset("G_git") }),
        )
        .await;
        assert_eq!(cree["toolset_id"], json!("G_git"), "colonne dérivée remplie");
        assert_eq!(cree["version"], json!("1.0.0"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_profiles` : le corps minimal (le seul `profile`) crée et met à jour ;
    /// `name` est dérivée du profil.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_profils() {
        let db = test_db().await;
        let admin = admin(&db, "admin-profils").await;
        let (cree, _maj) = moteur_corps_minimal::<profile::Entity>(
            &db,
            &admin,
            json!({ "profile": profil_modele("rapide") }),
        )
        .await;
        assert_eq!(cree["name"], json!("rapide"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_providers` : le corps minimal (le seul `provider`) crée et met à
    /// jour ; `name`, `kind` et `level` sont dérivées du provider.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_providers() {
        let db = test_db().await;
        let admin = admin(&db, "admin-providers").await;
        let (cree, _maj) =
            moteur_corps_minimal::<provider::Entity>(&db, &admin, json!({ "provider": provider_local() }))
                .await;
        assert_eq!(cree["name"], json!("local"), "colonne dérivée remplie");
        assert_eq!(cree["kind"], json!("openai"), "colonne dérivée remplie");
        assert_eq!(cree["level"], json!("user"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_agents` (privé) : le corps minimal (la seule `definition`, d'un
    /// identifiant privé) crée et met à jour pour son propriétaire ; `owner_id` vient de
    /// l'appelant même si le corps en forge un autre.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_agents_prives() {
        let db = test_db().await;
        let alice = simple(&db, "alice").await;
        let (cree, _maj) = moteur_corps_minimal::<private_agent::Entity>(
            &db,
            &alice,
            json!({ "definition": definition_agent("triage", AgentKind::Sub) }),
        )
        .await;
        assert_eq!(cree["agent_id"], json!("triage"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_toolsets` (privé) : le corps minimal (le seul `draft`, d'un
    /// identifiant privé) crée et met à jour pour son propriétaire.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_toolsets_prives() {
        let db = test_db().await;
        let alice = simple(&db, "alice").await;
        let (cree, _maj) = moteur_corps_minimal::<private_toolset::Entity>(
            &db,
            &alice,
            json!({ "draft": version_toolset("git") }),
        )
        .await;
        assert_eq!(cree["toolset_id"], json!("git"), "colonne dérivée remplie");
        assert_eq!(cree["version"], json!("1.0.0"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_catalog_context_types` : le corps minimal (`allowed_agents` et
    /// `draft`) crée et met à jour ; `name` et `version` sont dérivées du type.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_types_de_contexte() {
        let db = test_db().await;
        let admin = admin(&db, "admin-types").await;
        let (cree, _maj) = moteur_corps_minimal::<context_type::Entity>(
            &db,
            &admin,
            json!({ "allowed_agents": ["G_triage"], "draft": type_contexte("G_cluster") }),
        )
        .await;
        assert_eq!(cree["name"], json!("G_cluster"), "colonne dérivée remplie");
        assert_eq!(cree["version"], json!("1.0.0"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_catalog_contexts` : le corps minimal (le seul `context`) crée et met
    /// à jour ; `name` est dérivée du contexte.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_contextes_du_catalogue() {
        let db = test_db().await;
        let admin = admin(&db, "admin-contextes").await;
        let (cree, _maj) = moteur_corps_minimal::<catalog_context::Entity>(
            &db,
            &admin,
            json!({ "context": contexte_toolset("G_prod", ContextLevel::Shared) }),
        )
        .await;
        assert_eq!(cree["name"], json!("G_prod"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_contexts` (privé) : le corps minimal (le seul `context`) crée et met
    /// à jour pour son propriétaire.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_contextes_personnels() {
        let db = test_db().await;
        let alice = simple(&db, "alice").await;
        let (cree, _maj) = moteur_corps_minimal::<user_context::Entity>(
            &db,
            &alice,
            json!({ "context": contexte_toolset("dev", ContextLevel::User) }),
        )
        .await;
        assert_eq!(cree["name"], json!("dev"), "colonne dérivée remplie");
    }

    /// Issue #128 — `lymaille_mcp_servers` : le corps minimal (sans `id` ni `created_at`,
    /// aucune autre colonne facultative) crée et met à jour.
    #[tokio::test]
    async fn le_corps_minimal_passe_le_moteur_des_serveurs_mcp() {
        let db = test_db().await;
        let admin = admin(&db, "admin-serveurs").await;
        let (cree, _maj) = moteur_corps_minimal::<mcp_server::Entity>(
            &db,
            &admin,
            json!({
                "name": "serveur1",
                "url": "https://mcp.example/",
                "request_timeout_secs": 30,
                "connect_timeout_secs": 5,
                "auth_mode": "none",
                "allowed_groups": ["all"],
            }),
        )
        .await;
        assert_eq!(cree["name"], json!("serveur1"), "la ligne porte son nom");
    }

    /// Issue #128 (`./mod.sdd`, amendement du 2026-12-13) : le schéma d'entrée généré pour une
    /// ressource — le corps des `POST`/`PUT` du document `OpenAPI`, dérivé du `Model` par `utoipa`
    /// — ne requiert ni `id`, ni `created_at`, ni `owner_id` : ces colonnes portent
    /// `#[serde(default)]` et sont facultatives dans le corps. Côté MCP, l'`inputSchema` de
    /// `{ressource}_create` est le littéral `{"type": "object"}` du handler (aucun `required`,
    /// pour toute entité) et `{ressource}_update` ne requiert que le chemin `id` : aucune de ces
    /// colonnes n'y est requise non plus.
    #[test]
    fn les_schema_d_entree_ne_requisent_ni_id_ni_created_at_ni_owner_id() {
        schema_entre_sans_requis::<agent::Entity>("LymailleCatalogAgents");
        schema_entre_sans_requis::<toolset::Entity>("LymailleCatalogToolsets");
        schema_entre_sans_requis::<profile::Entity>("LymailleProfiles");
        schema_entre_sans_requis::<provider::Entity>("LymailleProviders");
        schema_entre_sans_requis::<private_agent::Entity>("LymailleAgents");
        schema_entre_sans_requis::<private_toolset::Entity>("LymailleToolsets");
        schema_entre_sans_requis::<context_type::Entity>("LymailleCatalogContextTypes");
        schema_entre_sans_requis::<catalog_context::Entity>("LymailleCatalogContexts");
        schema_entre_sans_requis::<user_context::Entity>("LymailleContexts");
        schema_entre_sans_requis::<private_context_type::Entity>("LymailleContextTypes");
        schema_entre_sans_requis::<mcp_server::Entity>("LymailleMcpServers");
    }

    /// Le schéma du `Model` d'une ressource, dans les composants du fragment `OpenAPI`, ne liste ni
    /// `id`, ni `created_at`, ni `owner_id` parmi ses champs requis.
    fn schema_entre_sans_requis<E>(nom_schema: &str)
    where
        E: OpenApiEntity,
    {
        let fragment = crate::rest::openapi::resource_openapi::<E>();
        let json = serde_json::to_value(&fragment).expect("le fragment OpenAPI se sérialise");
        let schema = &json["components"]["schemas"][nom_schema];
        assert!(
            !schema.is_null(),
            "le schéma {nom_schema} figure dans les composants : {json}"
        );
        let Some(requis) = schema.get("required").and_then(Value::as_array) else {
            // Aucun champ requis du tout : la règle est satisfaite.
            return;
        };
        for interdit in ["id", "created_at", "owner_id"] {
            assert!(
                !requis.iter().any(|valeur| valeur.as_str() == Some(interdit)),
                "le schéma {nom_schema} ne doit pas requérir `{interdit}` : {schema}"
            );
        }
    }
}
