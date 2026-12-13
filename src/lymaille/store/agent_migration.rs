//! Relecture des définitions d'agents écrites par `lymaille` 0.3
//! (`./agent_migration.sdd`, issue #119) :
//! `m20261212_000001_lymaille_legacy_agent_definitions`.
//!
//! `lymaille` 0.3 sérialisait toujours `modules` et `toolsets`, `[]` compris ; depuis 0.7,
//! `toolsets: []` signifie « aucun toolset » et un agent `work` ou `config` qui porte la clé est
//! refusé à la réécriture. La clé `modules`, que seule l'ancienne forme porte, est le
//! discriminant : un `toolsets: []` écrit depuis 0.5 (restriction voulue) n'est jamais touché.

use sea_orm::ConnectionTrait;
use sea_orm::DbErr;
use sea_orm::QueryResult;
use sea_orm_migration::prelude::*;

use crate::lymaille::store::publish::empreinte;

/// Nom de migration `SeaORM` du contrat (`./agent_migration.sdd` `Must`).
const NAME: &str = "m20261212_000001_lymaille_legacy_agent_definitions";

/// Table des agents privés (`../migration.rs`).
const PRIVATE_TABLE: &str = "miryad_lymaille_agents";

/// Table des agents du catalogue (`../migration.rs`), colonnes `managed_*` comprises.
const CATALOG_TABLE: &str = "miryad_lymaille_catalog_agents";

/// Migration du module à chaîner en toute fin de la liste centrale
/// (`/src/migration/mod.sdd`, amendement du 2026-12-12) : une seule entrée, après
/// `crate::lymaille::store::draft_migrations`.
#[must_use]
pub(crate) fn agent_migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    /// Parcourt les deux tables d'agents et réécrit, pour chaque ligne dont `definition` est un
    /// objet JSON portant la clé `modules`, la définition à la forme actuelle ; sur le catalogue,
    /// recalcule `managed_digest` seulement s'il égalait l'empreinte du contenu avant
    /// réécriture. Chaque réécriture vise **la seule ligne lue**, par sa clé primaire `id` : sur
    /// la table privée, `agent_id` n'est unique que par propriétaire. Portable SQLite et
    /// PostgreSQL ; rejouable sans effet — une ligne réécrite ne porte plus le discriminant.
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        reecrir_table(db, PRIVATE_TABLE, false).await?;
        reecrir_table(db, CATALOG_TABLE, true).await?;
        Ok(())
    }

    /// Les clés retirées ne portent plus de sens : ne fait rien et réussit (`Must`).
    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

/// Parcourt `table` et réécrit ses lignes d'agents. `catalogue` : la table porte les colonnes
/// `managed_*` et le digest n'est recalculé que sur une ligne gérée non modifiée. La clé
/// primaire `id` est lue avec chaque ligne : c'est elle que la réécriture vise (`Must`), jamais
/// la colonne `agent_id` — sur la table privée elle n'est unique que par propriétaire.
async fn reecrir_table<C: ConnectionTrait>(db: &C, table: &str, catalogue: bool) -> Result<(), DbErr> {
    let mut select = Query::select();
    select.columns([Alias::new("id"), Alias::new("definition")]);
    if catalogue {
        select.column(Alias::new("managed_digest"));
    }
    select.from(Alias::new(table));
    let rows = db.query_all(&select).await?;
    for row in rows {
        reecrir_ligne(db, table, catalogue, &row).await?;
    }
    Ok(())
}

/// Réécrit une ligne lue, visée par sa clé primaire `id`. Une ligne que ce fichier ne sait pas
/// lire (colonne indécodable, `definition` absente ou non objet, sans clé `modules`) est
/// ignorée, jamais un échec (`Must not`) ; aucune trace ne cite le contenu d'une définition.
async fn reecrir_ligne<C: ConnectionTrait>(
    db: &C,
    table: &str,
    catalogue: bool,
    row: &QueryResult,
) -> Result<(), DbErr> {
    let Ok(ligne_id) = row.try_get::<i32>("", "id") else {
        tracing::warn!("lymaille agent migration: ligne illisible, ignorée");
        return Ok(());
    };
    let Ok(definition) = row.try_get::<Option<serde_json::Value>>("", "definition") else {
        tracing::warn!("lymaille agent migration: ligne illisible, ignorée");
        return Ok(());
    };
    let Some(ancien) = definition else {
        return Ok(());
    };
    let Some(mut carte) = ancien.as_object().cloned() else {
        return Ok(());
    };
    if !carte.contains_key("modules") {
        return Ok(());
    }
    // Digest stocké (catalogue seulement) : la comparaison se fait sur le contenu **avant**
    // réécriture ; une lecture échouée vaut « non gérée », le digest reste tel quel.
    let digest_stocke = if catalogue {
        row.try_get::<Option<String>>("", "managed_digest").ok().flatten()
    } else {
        None
    };
    let a_recycler = digest_stocke
        .as_deref()
        .is_some_and(|stocke| stocke == empreinte(&[("definition", Some(ancien.clone()))]));
    // La restriction d'un sous-agent non vide est conservée ; `[]` et toute nature autre que
    // `sub` perdent la clé (`Must`).
    let sous_agent = carte.get("kind").and_then(serde_json::Value::as_str) == Some("sub");
    let toolsets_vide = carte
        .get("toolsets")
        .is_some_and(|valeur| valeur.as_array().is_some_and(Vec::is_empty));
    carte.remove("modules");
    if !sous_agent || toolsets_vide {
        carte.remove("toolsets");
    }
    let nouveau = serde_json::Value::Object(carte);
    let mut update = Query::update();
    update.table(Alias::new(table));
    update.value(Alias::new("definition"), Expr::val(nouveau.clone()));
    if a_recycler {
        update.value(
            Alias::new("managed_digest"),
            Expr::val(empreinte(&[("definition", Some(nouveau))])),
        );
    }
    update.and_where(Expr::col(Alias::new("id")).eq(ligne_id));
    db.execute(&update).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::NAME;
    use crate::lymaille::store::publish::Provenance;
    use crate::lymaille::store::publish::PublishOutcome;
    use crate::lymaille::store::publish::empreinte;
    use crate::lymaille::store::publish::ensure_agent;
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::Query;
    use sea_orm_migration::prelude::*;
    use serde_json::json;

    /// Entrée de migration inscrite au registre du module, par son nom.
    fn entree_du_registre() -> Box<dyn MigrationTrait> {
        super::agent_migrations()
            .into_iter()
            .find(|entree| entree.name() == NAME)
            .expect("la migration des définitions 0.3 est inscrite à son registre")
    }

    /// Base SQLite en mémoire, une seule connexion, migrée par les migrations du module `lymaille`
    /// (motif de `./draft_migration.rs`) : le schéma des tables d'agents, provenance comprise.
    async fn base_sqlite_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        let manager = SchemaManager::new(&db);
        for migration in crate::lymaille::migration::migrations() {
            migration
                .up(&manager)
                .await
                .expect("les migrations lymaille s'appliquent sur SQLite");
        }
        db
    }

    /// Définition d'agent de la forme `lymaille` 0.3 : `modules` et `toolsets` toujours présents.
    fn definition_03(
        id: &str,
        kind: &str,
        modules: &serde_json::Value,
        toolsets: &serde_json::Value,
    ) -> serde_json::Value {
        json!({
            "id": id,
            "kind": kind,
            "prompt": "le prompt",
            "modules": modules,
            "toolsets": toolsets,
            "delegable": [],
        })
    }

    /// Ligne privée posée brutalement dans `miryad_lymaille_agents` pour le propriétaire
    /// `owner_id` (`owner_id` sans comptes : la migration ne joint rien). La table privée n'est
    /// unique que par `(owner_id, agent_id)`.
    async fn inserer_prive(
        db: &DatabaseConnection,
        owner_id: i32,
        agent_id: &str,
        definition: serde_json::Value,
    ) {
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_agents"))
            .columns([
                Alias::new("owner_id"),
                Alias::new("agent_id"),
                Alias::new("kind"),
                Alias::new("profile"),
                Alias::new("definition"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(agent_id),
                Expr::val(""),
                Expr::val(""),
                Expr::val(definition),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne d'agent privé insérée");
    }

    /// Ligne du catalogue posée brutalement dans `miryad_lymaille_catalog_agents`, gérée par
    /// `source` à la version `version` avec le digest `digest`.
    async fn inserer_catalogue(
        db: &DatabaseConnection,
        agent_id: &str,
        definition: serde_json::Value,
        source: &str,
        version: &str,
        digest: &str,
    ) {
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_agents"))
            .columns([
                Alias::new("agent_id"),
                Alias::new("kind"),
                Alias::new("profile"),
                Alias::new("definition"),
                Alias::new("created_at"),
                Alias::new("managed_by"),
                Alias::new("managed_version"),
                Alias::new("managed_digest"),
            ])
            .values(vec![
                Expr::val(agent_id),
                Expr::val(""),
                Expr::val(""),
                Expr::val(definition),
                Expr::val(chrono::Utc::now()),
                Expr::val(source),
                Expr::val(version),
                Expr::val(digest),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne d'agent catalogue insérée");
    }

    /// `definition` de la ligne privée de `owner_id` et `agent_id`, relue en brut. La table
    /// privée n'est unique que par `(owner_id, agent_id)` : la lecture porte les deux colonnes.
    async fn lire_definition_privee(
        db: &DatabaseConnection,
        owner_id: i32,
        agent_id: &str,
    ) -> serde_json::Value {
        let mut select = Query::select();
        select
            .column(Alias::new("definition"))
            .from(Alias::new("miryad_lymaille_agents"))
            .and_where(Expr::col(Alias::new("owner_id")).eq(owner_id))
            .and_where(Expr::col(Alias::new("agent_id")).eq(agent_id));
        let row = db
            .query_one(&select)
            .await
            .expect("relecture de la ligne")
            .expect("la ligne existe");
        row.try_get::<Option<serde_json::Value>>("", "definition")
            .expect("definition lue en JSON")
            .expect("la définition est posée")
    }

    /// `(definition, managed_digest)` d'une ligne du catalogue, relus en brut.
    async fn lire_catalogue(db: &DatabaseConnection, agent_id: &str) -> (serde_json::Value, Option<String>) {
        let mut select = Query::select();
        select
            .columns([Alias::new("definition"), Alias::new("managed_digest")])
            .from(Alias::new("miryad_lymaille_catalog_agents"))
            .and_where(Expr::col(Alias::new("agent_id")).eq(agent_id));
        let row = db
            .query_one(&select)
            .await
            .expect("relecture de la ligne")
            .expect("la ligne existe");
        let definition = row
            .try_get::<Option<serde_json::Value>>("", "definition")
            .expect("definition lue en JSON")
            .expect("la définition est posée");
        let digest = row
            .try_get::<Option<String>>("", "managed_digest")
            .expect("managed_digest lu");
        (definition, digest)
    }

    /// Applique l'entrée du registre sur `db`.
    async fn appliquer(db: &DatabaseConnection) {
        let manager = SchemaManager::new(db);
        entree_du_registre()
            .up(&manager)
            .await
            .expect("up réussit sur SQLite");
    }

    /// Scenario « un sous-agent de la forme 0.3 retrouve la liste du contexte » : stocké avec
    /// `"modules": []` et `"toolsets": []`, la définition relue ne porte plus ces deux clés.
    #[tokio::test]
    async fn un_sous_agent_de_la_forme_03_retrouve_la_liste_du_contexte() {
        let db = base_sqlite_migree().await;
        inserer_prive(
            &db,
            1,
            "sub_un",
            definition_03("sub_un", "sub", &json!([]), &json!([])),
        )
        .await;
        appliquer(&db).await;
        let definition = lire_definition_privee(&db, 1, "sub_un").await;
        assert!(
            definition.get("modules").is_none(),
            "la clé modules est retirée : {definition}"
        );
        assert!(
            definition.get("toolsets").is_none(),
            "la clé toolsets vide est retirée : {definition}"
        );
        assert_eq!(
            definition.get("kind").and_then(serde_json::Value::as_str),
            Some("sub"),
            "le reste de la définition est intact"
        );
    }

    /// Scenario « un agent de travail de la forme 0.3 se réenregistre » : stocké avec
    /// `"modules": ["x"]` et `"toolsets": ["git"]`, la définition relue passe la validation
    /// `lymaille` 0.7 (un `work` qui porte `toolsets` est refusé à la réécriture).
    #[tokio::test]
    async fn un_agent_de_travail_de_la_forme_03_se_reenregistre() {
        let db = base_sqlite_migree().await;
        inserer_prive(
            &db,
            1,
            "work_un",
            definition_03("work_un", "work", &json!(["x"]), &json!(["git"])),
        )
        .await;
        appliquer(&db).await;
        let definition = lire_definition_privee(&db, 1, "work_un").await;
        let relu: ::lymaille::AgentDefinition =
            serde_json::from_value(definition.clone()).expect("la définition relue se désérialise");
        relu.validate()
            .expect("la définition relue passe la validation 0.7");
        assert!(
            definition.get("modules").is_none() && definition.get("toolsets").is_none(),
            "les deux clés sont retirées d'un agent de travail : {definition}"
        );
    }

    /// Scenario « la restriction d'un sous-agent est conservée » : un sous-agent de la forme 0.3
    /// avec `"toolsets": ["git"]` garde sa restriction après la migration.
    #[tokio::test]
    async fn la_restriction_d_un_sous_agent_est_conservee() {
        let db = base_sqlite_migree().await;
        inserer_prive(
            &db,
            1,
            "sub_deux",
            definition_03("sub_deux", "sub", &json!([]), &json!(["git"])),
        )
        .await;
        appliquer(&db).await;
        let definition = lire_definition_privee(&db, 1, "sub_deux").await;
        assert_eq!(
            definition.get("toolsets"),
            Some(&json!(["git"])),
            "la restriction non vide d'un sous-agent est conservée"
        );
        assert!(
            definition.get("modules").is_none(),
            "la clé modules est retirée : {definition}"
        );
    }

    /// Scenario « un « aucun toolset » écrit depuis 0.5 n'est pas élargi » : stocké avec
    /// `"toolsets": []` **sans** clé `modules`, la définition est inchangée — le discriminant
    /// `modules` manque, la migration ne touche pas.
    #[tokio::test]
    async fn un_aucun_toolset_ecrit_depuis_05_n_est_pas_elargi() {
        let db = base_sqlite_migree().await;
        let posée = json!({
            "id": "sub_trois",
            "kind": "sub",
            "prompt": "le prompt",
            "toolsets": [],
            "delegable": [],
        });
        inserer_prive(&db, 1, "sub_trois", posée.clone()).await;
        appliquer(&db).await;
        assert_eq!(
            lire_definition_privee(&db, 1, "sub_trois").await,
            posée,
            "la définition sans clé modules est inchangée"
        );
    }

    /// Scenario « une ligne gérée reste publiable » : ligne du catalogue gérée, non modifiée, à
    /// la forme 0.3 ; après la migration l'hôte publie une version supérieure — la publication
    /// est acceptée (`Updated`, pas `Skipped(Modified)`).
    #[tokio::test]
    async fn une_ligne_geree_reste_publiable() {
        let db = base_sqlite_migree().await;
        let ancien = definition_03("G_triage", "work", &json!(["x"]), &json!(["git"]));
        let digest_avant = empreinte(&[("definition", Some(ancien.clone()))]);
        inserer_catalogue(&db, "G_triage", ancien, "hote-test", "1.0.0", &digest_avant).await;
        appliquer(&db).await;

        let provenance = Provenance {
            source: "hote-test".to_owned(),
            version: "2.0.0".to_owned(),
        };
        let definition = ::lymaille::AgentDefinition::new(
            "G_triage".to_owned(),
            ::lymaille::AgentKind::Work,
            "le prompt".to_owned(),
        );
        let issue = ensure_agent(&db, &provenance, &definition)
            .await
            .expect("la publication réussit");
        assert_eq!(
            issue,
            PublishOutcome::Updated,
            "la ligne gérée non modifiée reste publiable après la migration"
        );
    }

    /// Scenario « une ligne modifiée à la main reste modifiée » : ligne gérée dont le contenu
    /// diverge de `managed_digest`, à la forme 0.3 ; après la migration `managed_digest` est
    /// inchangé (la ligne demeure « modifiée » pour l'hôte).
    #[tokio::test]
    async fn une_ligne_modifiee_a_la_main_reste_modifiee() {
        let db = base_sqlite_migree().await;
        let ancien = definition_03("G_modifiee", "work", &json!(["x"]), &json!(["git"]));
        let digest_invente = "empreinte-qui-ne-correspond-pas-au-contenu";
        inserer_catalogue(&db, "G_modifiee", ancien, "hote-test", "1.0.0", digest_invente).await;
        appliquer(&db).await;
        let (_, digest_apres) = lire_catalogue(&db, "G_modifiee").await;
        assert_eq!(
            digest_apres.as_deref(),
            Some(digest_invente),
            "managed_digest est inchangé sur une ligne divergente"
        );
    }

    /// Scenario « deux propriétaires d'un même identifiant d'agent gardent chacun le leur » :
    /// `miryad_lymaille_agents` n'est unique que par `(owner_id, agent_id)` — alice et bob ont
    /// chacun un agent privé `helper` à la forme 0.3, de prompts différents ; après la
    /// réécriture, chaque ligne garde son prompt et son `kind` : l'UPDATE vise la clé primaire
    /// `id` de la ligne lue, jamais toute la colonne `agent_id`.
    #[tokio::test]
    async fn deux_proprietaires_d_un_meme_identifiant_gardent_chacun_le_leur() {
        let db = base_sqlite_migree().await;
        inserer_prive(
            &db,
            1,
            "helper",
            json!({
                "id": "helper",
                "kind": "work",
                "prompt": "prompt d'alice",
                "modules": ["x"],
                "toolsets": ["git"],
                "delegable": [],
            }),
        )
        .await;
        inserer_prive(
            &db,
            2,
            "helper",
            json!({
                "id": "helper",
                "kind": "sub",
                "prompt": "prompt de bob",
                "modules": [],
                "toolsets": [],
                "delegable": [],
            }),
        )
        .await;
        appliquer(&db).await;
        let alice = lire_definition_privee(&db, 1, "helper").await;
        assert_eq!(
            alice.get("prompt").and_then(serde_json::Value::as_str),
            Some("prompt d'alice"),
            "alice garde son prompt : {alice}"
        );
        assert_eq!(
            alice.get("kind").and_then(serde_json::Value::as_str),
            Some("work"),
            "alice garde son kind : {alice}"
        );
        let bob = lire_definition_privee(&db, 2, "helper").await;
        assert_eq!(
            bob.get("prompt").and_then(serde_json::Value::as_str),
            Some("prompt de bob"),
            "bob garde son prompt : {bob}"
        );
        assert_eq!(
            bob.get("kind").and_then(serde_json::Value::as_str),
            Some("sub"),
            "bob garde son kind : {bob}"
        );
    }
}
