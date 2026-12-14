//! Ressource `dashboards` (feature `dashboards`) — contrat porté par `./entity.sdd`.
//!
//! Table `miryad_dashboards` posée par `./migration.rs` : une ligne = un tableau **porté par un
//! utilisateur** — la personnalisation `custom` d'un écran, ou un tableau `complementary` (DSD
//! `miryad-core/dashboards`, `FR-1`, `FR-3`, `FR-5`, `DEC-2`, `DEC-5`). Aucune ligne `default` ni
//! `ephemeral` n'est stockée : le `kind` est contrôlé à chaque écriture par les hooks. Le CRUD est
//! celui de la crate (REST, MCP, module `resources` de `lymaille`) ; la garde d'écriture est ici :
//! toute définition invalide est refusée par `./validate.sdd`, jamais corrigée. L'entité est celle
//! de la crate : l'hôte ne peut pas fournir son propre `impl` (règle des orphelins), il configure
//! par `./config.sdd`. Portage de `app/src/db/entities/dashboards.rs` de `vanyline`,
//! `project_id`/`sandbox_id` remplacés par l'écran opaque.

use sea_orm::ActiveValue;
use sea_orm::ActiveValue::Set;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use chrono::Utc;

use super::error::DashboardsError;
use super::error::to_hook_error;
use super::model::DashboardBody;
use super::model::DashboardDef;
use super::model::Layout;
use super::validate::validate_definition;
use crate::auth::AuthPrincipal;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;

/// Ligne de tableau de bord persistée — la table `miryad_dashboards`, huit colonnes du contrat
/// `Exposes` de ./entity.sdd, mappées un-à-un sur ./migration.rs.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize, utoipa::ToSchema)]
#[sea_orm(table_name = "miryad_dashboards")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate).
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Propriétaire de la ligne — colonne injectée par la crate **après** les hooks
    /// (`owner_column` de `AccessPolicy::OwnerOnly`), sans clé étrangère vers `miryad_users`.
    #[serde(default)]
    pub owner_id: i32,
    /// L'écran, chaîne opaque choisie par l'hôte (DSD `DEC-1`) ; validée par ./validate.sdd à
    /// l'écriture, immuable après création.
    pub screen: String,
    /// Genre de la ligne : `"custom"` (personnalisation d'un écran) ou `"complementary"` à
    /// l'écriture — tout autre genre, `default` et `ephemeral` compris, est refusé ; immuable après
    /// création.
    pub kind: String,
    /// Titre affiché du tableau, non vide et de 200 octets au plus (colonne `String(200)` de la
    /// migration), contrôlé par le hook avant toute validation de définition.
    pub title: String,
    /// Le corps du tableau, colonne JSON : grille et widgets ; jamais corrigé par les hooks — une
    /// définition invalide est refusée (`./validate.sdd`).
    #[schema(value_type = Object)]
    pub body: DashboardBody,
    /// Horodatage de création, posé par `before_create` (aucun défaut serveur) ; `before_update`
    /// le garde à la valeur de la ligne existante.
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTimeUtc,
    /// Horodatage de la dernière écriture, posé à l'instant courant par les deux hooks.
    #[serde(default)]
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTimeUtc,
}

/// Aucune relation : `owner_id` n'est pas une clé étrangère et un tableau ne référence aucune autre
/// table (`Must not` de ./entity.sdd).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// Les deux seuls genres stockables (DSD `FR-1`/`FR-3`, `Must` de ./entity.sdd) : `default` et
/// `ephemeral` sont des notions de résolution, jamais des lignes.
const STORABLE_KINDS: [&str; 2] = ["custom", "complementary"];

/// Taille maximale d'un titre, en octets — la colonne `String(200)` de ./migration.rs.
const MAX_TITLE_BYTES: usize = 200;

/// Contrôle (2) du `Must` de ./entity.sdd, avec le contrôle (1) du genre : `kind` exactement
/// `"custom"` ou `"complementary"`, puis titre non vide et de 200 octets au plus. Le premier échec
/// interrompt et décide seul du code rendu ; ces deux contrôles **précèdent** `validate_definition`
/// (et donc la lecture de la cellule de ./config.sdd), d'où leurs codes propres (`015`, `028`) même
/// sans configuration posée. Aucune règle de ./validate.sdd n'est recopiée ici.
fn refuser_genre_et_titre(kind: &str, title: &str) -> Result<(), HookError> {
    if !STORABLE_KINDS.contains(&kind) {
        return Err(to_hook_error(&DashboardsError::InvalidKind));
    }
    if title.is_empty() || title.len() > MAX_TITLE_BYTES {
        return Err(to_hook_error(&DashboardsError::InvalidTitle));
    }
    Ok(())
}

/// Contrôle (3) du `Must` de ./entity.sdd : la définition `{title, body}` sur l'écran `screen`,
/// rendue intégralement par `validate_definition` — le hook ne corrige rien, il refuse et propage
/// le code par `to_hook_error`.
fn refuser_definition_invalide(title: &str, body: &DashboardBody, screen: &str) -> Result<(), HookError> {
    let def = DashboardDef {
        title: title.to_string(),
        layout: body.layout.clone(),
        widgets: body.widgets.clone(),
    };
    validate_definition(&def, screen).map_err(|err| to_hook_error(&err))
}

/// Chaîne effective d'une colonne d'`ActiveModel` : la valeur posée (`Set`/`Unchanged`, la forme
/// qu'écrit `rest::core::mark_all_set`), sinon le repli donné — `existing` à la mise à jour (fusion
/// contractuelle), `""` à la création où `NotSet` est hors contrat et refusé par le contrôle du
/// genre. La branche `NotSet` n'est jamais une panic (précédent `workflow/definition.rs`).
fn chaine_posee<'a>(value: &'a ActiveValue<String>, repli: &'a str) -> &'a str {
    match value {
        ActiveValue::Set(text) | ActiveValue::Unchanged(text) => text.as_str(),
        ActiveValue::NotSet => repli,
    }
}

/// Corps effectif de la colonne `body`, même règle de fusion que [`chaine_posee`].
fn corps_pose<'a>(value: &'a ActiveValue<DashboardBody>, repli: &'a DashboardBody) -> &'a DashboardBody {
    match value {
        ActiveValue::Set(body) | ActiveValue::Unchanged(body) => body,
        ActiveValue::NotSet => repli,
    }
}

/// Métadonnées et hooks de la ressource `dashboards`, lus à l'identique par REST et MCP
/// (`miryad-core#FR-1`).
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "dashboards"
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

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Title)
    }

    fn filterable_columns() -> Vec<<Self as EntityTrait>::Column> {
        vec![Column::Screen, Column::Kind]
    }

    fn sortable_columns() -> Vec<<Self as EntityTrait>::Column> {
        vec![
            Column::Id,
            Column::Title,
            Column::Screen,
            Column::Kind,
            Column::CreatedAt,
        ]
    }

    /// Garde d'écriture de la création, dans l'ordre du `Must` de ./entity.sdd : (1) genre,
    /// (2) titre, (3) `validate_definition` sur le corps et l'écran, (4) le contrôle d'écriture de
    /// l'hôte s'il est posé (issue #115, DSD `dashboards#DEC-6`) — premier échec interrompu,
    /// erreur convertie par `to_hook_error` ; puis pose de `created_at` et `updated_at` à l'instant
    /// courant. Ne pose jamais `owner_id` : l'injection de la crate le fait **après** les hooks. Ne
    /// touche jamais la base.
    fn before_create<C>(
        db: &C,
        mut active: Self::ActiveModel,
        principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move {
            let kind = chaine_posee(&active.kind, "");
            let title = chaine_posee(&active.title, "");
            let screen = chaine_posee(&active.screen, "");
            refuser_genre_et_titre(kind, title)?;
            let corps_vide = DashboardBody {
                layout: Layout::default(),
                widgets: Vec::new(),
            };
            refuser_definition_invalide(title, corps_pose(&active.body, &corps_vide), screen)?;
            // Issue #115 (DSD `dashboards#DEC-6`) : après les contrôles et avant de poser les
            // dates, le contrôle d'écriture de la configuration s'il existe — un refus est
            // `WriteRefused` (`029`), message fixe, jamais l'écran ni l'identité. Sans contrôle
            // posé, rien ne change. `before_update` ne l'appelle pas : `screen` et `kind` sont
            // immuables après création.
            if let Some(write_check) = super::config::current()
                .ok()
                .and_then(|config| config.write_check())
                && write_check.check_create(principal, screen, kind).await.is_err()
            {
                return Err(to_hook_error(&DashboardsError::WriteRefused));
            }
            let now = Utc::now();
            active.created_at = Set(now);
            active.updated_at = Set(now);
            Ok(active)
        }
    }

    /// Garde d'écriture de la mise à jour : les mêmes contrôles sur la **valeur fusionnée**
    /// (colonne posée, sinon celle d'`existing`) — genre et titre, puis immuabilité de `screen` et
    /// `kind` (`ImmutableField`, `027`), puis `validate_definition`. `created_at` reste celui de la
    /// ligne existante, `updated_at` est l'instant courant ; `owner_id` n'est pas touché.
    fn before_update<C>(
        db: &C,
        mut active: Self::ActiveModel,
        existing: &Self::Model,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move {
            let kind = chaine_posee(&active.kind, &existing.kind);
            let title = chaine_posee(&active.title, &existing.title);
            let screen = chaine_posee(&active.screen, &existing.screen);
            let body = corps_pose(&active.body, &existing.body);
            refuser_genre_et_titre(kind, title)?;
            if screen != existing.screen {
                return Err(to_hook_error(&DashboardsError::ImmutableField {
                    field: "screen",
                }));
            }
            if kind != existing.kind {
                return Err(to_hook_error(&DashboardsError::ImmutableField { field: "kind" }));
            }
            refuser_definition_invalide(title, body, screen)?;
            active.created_at = Set(existing.created_at);
            active.updated_at = Set(Utc::now());
            Ok(active)
        }
    }

    // `before_delete` volontairement non surdéclaré : aucune règle ne garde la suppression d'un
    // tableau (`Must` de ./entity.sdd) — le défaut `Ok(())` du trait s'applique.
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;

    /// Connexion simulée pour appeler les hooks depuis les tests : les contrôles de ce module ne
    /// touchent jamais la base ; une connexion à file vide suffit (précédent
    /// `workflow/definition.rs`).
    fn hook_db() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
    }
    use super::Column;
    use super::Entity;
    use crate::auth::AuthPrincipal;
    use crate::auth::PrincipalSource;
    use crate::dashboards::model::DashboardBody;
    use crate::dashboards::model::Layout;
    use crate::dashboards::model::Widget;
    use crate::resource::AccessPolicy;
    use crate::resource::MiryadResource;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use serde_json::json;

    /// Un principal de test sans signification pour les hooks (aucun hook de cette ressource ne le
    /// lit).
    fn principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: "sujet-de-test".to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// Un corps valide hors configuration : grille par défaut, un widget `kpi` de grille `x=0 w=4
    /// h=4` — sous la cellule posée (`tests/dashboards_config.rs`) il passe `validate_definition`,
    /// sans elle il n'atteint jamais le registre (le `kind` et le titre sont contrôlés avant).
    fn body_valide() -> DashboardBody {
        DashboardBody {
            layout: Layout::default(),
            widgets: vec![Widget {
                id: "w1".to_string(),
                widget_type: "kpi".to_string(),
                config: json!({"value": 1}),
                x: 0,
                y: 0,
                w: 4,
                h: 4,
            }],
        }
    }

    /// L'`ActiveModel` d'une écriture dans la forme que produit `rest::core::mark_all_set` juste
    /// avant un hook : `owner_id` posé à `7` (le hook ne doit jamais le toucher), écran `"home"`,
    /// clé non posée.
    fn active_avec(kind: &str, title: &str, body: DashboardBody) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            owner_id: Set(7),
            screen: Set("home".to_string()),
            kind: Set(kind.to_string()),
            title: Set(title.to_string()),
            body: Set(body),
            created_at: NotSet,
            updated_at: NotSet,
        }
    }

    /// Le refus attendu d'un hook : `HookError` de code applicatif constant `"dashboard_invalid"`
    /// (jamais un code `MRD-*` dans le champ `code`) dont le message commence par l'identifiant
    /// `MRD-DASHBOARDS-NNN` attendu (`to_hook_error` de ./error.sdd).
    fn assert_refus(err: &crate::resource::HookError, mrd: &str, context: &str) {
        assert_eq!(
            err.code.as_deref(),
            Some("dashboard_invalid"),
            "{context} : le code du HookError est la constante applicative : {err:?}"
        );
        assert!(
            err.message.starts_with(mrd),
            "{context} : le message doit porter l'identifiant {mrd} : {}",
            err.message
        );
    }

    /// Scenario « seuls custom et complementary se stockent » : `"default"`, `"ephemeral"`,
    /// `"Custom"` et `""` sont chacun refusés `InvalidKind` (`MRD-DASHBOARDS-015`). Le contrôle du
    /// genre **précède** `validate_definition` : le refus est le même avec ou sans configuration
    /// posée, d'où l'exercice ici, dans le processus de test de la librairie où la cellule n'est
    /// jamais posée.
    #[tokio::test]
    async fn scenario_seuls_custom_et_complementary_se_stockent() {
        for kind in ["default", "ephemeral", "Custom", ""] {
            let outcome = Entity::before_create(
                &hook_db(),
                active_avec(kind, "titre", body_valide()),
                &principal(),
            )
            .await;
            match outcome {
                Err(err) => assert_refus(&err, "MRD-DASHBOARDS-015", &format!("le genre {kind:?}")),
                Ok(_) => panic!("le genre {kind:?} ne doit jamais être accepté à l'écriture"),
            }
        }
    }

    /// Scenario « un titre vide ou trop long est refusé » : un titre vide et un titre de 201 octets
    /// sont refusés `InvalidTitle` (`MRD-DASHBOARDS-028`) ; un titre de 200 octets **passe le
    /// contrôle du titre** — le contrôle titre précède `validate_definition`, donc ici, sans cellule
    /// posée, il atteint la règle 0 et rend `012`, jamais `028` : c'est la preuve que le contrôle
    /// titre est passé (l'écriture complète sous configuration est prouvée dans le binaire
    /// `tests/dashboards_config.rs`).
    #[tokio::test]
    async fn scenario_un_titre_vide_ou_trop_long_est_refuse() {
        let vide = String::new();
        let trop_long = "a".repeat(201);
        for title in [vide.as_str(), trop_long.as_str()] {
            let outcome = Entity::before_create(
                &hook_db(),
                active_avec("custom", title, body_valide()),
                &principal(),
            )
            .await;
            match outcome {
                Err(err) => assert_refus(
                    &err,
                    "MRD-DASHBOARDS-028",
                    &format!("le titre de {} octets", title.len()),
                ),
                Ok(_) => panic!("un titre de {} octets doit être refusé", title.len()),
            }
        }
        let titre_200 = "a".repeat(200);
        let outcome = Entity::before_create(
            &hook_db(),
            active_avec("custom", &titre_200, body_valide()),
            &principal(),
        )
        .await;
        match outcome {
            Err(err) => {
                assert_refus(
                    &err,
                    "MRD-DASHBOARDS-012",
                    "le titre de 200 octets passe le contrôle titre",
                );
                assert!(
                    !err.message.starts_with("MRD-DASHBOARDS-028"),
                    "200 octets au plus passe le contrôle du titre : {}",
                    err.message
                );
            }
            Ok(_) => panic!(
                "sans configuration posée dans ce processus, l'écriture est refusée 012 : \
                 une acceptation ici contredit la règle 0 de ./validate.sdd"
            ),
        }
    }

    /// Scenario « avant configuration l'écriture est refusée » : dans ce processus de test de la
    /// librairie la cellule de ./config.sdd n'est jamais posée (les poses vivent dans le binaire
    /// dédié `tests/dashboards_config.rs`) ; un `kind` et un titre valides atteignent
    /// `validate_definition`, qui rend `NotConfigured` (`MRD-DASHBOARDS-012`) — jamais une
    /// acceptation sans validation.
    #[tokio::test]
    async fn scenario_avant_configuration_lecriture_est_refusee() {
        let outcome = Entity::before_create(
            &hook_db(),
            active_avec("custom", "titre", body_valide()),
            &principal(),
        )
        .await;
        match outcome {
            Err(err) => assert_refus(&err, "MRD-DASHBOARDS-012", "écriture avant configuration"),
            Ok(_) => panic!(
                "aucune écriture ne doit être acceptée sans configuration posée : pas de validation \
                 implicite, pas de registre implicite"
            ),
        }
    }

    /// Scenario « la ressource est `OwnerOnly` et filtrable » : `read_policy` et `write_policy`
    /// valent `OwnerOnly`, `owner_column` vaut `Column::OwnerId`, `filterable_columns` vaut
    /// `[Screen, Kind]` — plus les déclarations jumelles du contrat `Exposes` : `label_column` est
    /// `Title` et le tri est `[Id, Title, Screen, Kind, CreatedAt]`.
    #[test]
    fn scenario_la_ressource_est_owneronly_et_filtrable() {
        assert_eq!(Entity::read_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::OwnerOnly);
        assert!(
            matches!(Entity::owner_column(), Some(Column::OwnerId)),
            "`owner_column` est Column::OwnerId"
        );
        let filterable = Entity::filterable_columns();
        assert!(
            matches!(filterable.as_slice(), &[Column::Screen, Column::Kind]),
            "`filterable_columns` est [Screen, Kind] : {filterable:?}"
        );
        assert!(
            matches!(Entity::label_column(), Some(Column::Title)),
            "`label_column` est Column::Title"
        );
        let sortable = Entity::sortable_columns();
        assert!(
            matches!(
                sortable.as_slice(),
                &[
                    Column::Id,
                    Column::Title,
                    Column::Screen,
                    Column::Kind,
                    Column::CreatedAt
                ]
            ),
            "`sortable_columns` est [Id, Title, Screen, Kind, CreatedAt] : {sortable:?}"
        );
    }

    /// Scenario « la clé de la ressource est dashboards » : `resource_name()` vaut exactement
    /// `"dashboards"` — le nom des chemins REST et du tool MCP.
    #[test]
    fn scenario_la_cle_de_la_ressource_est_dashboards() {
        assert_eq!(Entity::resource_name(), "dashboards");
    }
}
