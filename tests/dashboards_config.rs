//! Crate d'intégration rattachée à `src/dashboards/config.sdd` : le `Scenario`
//! « une configuration se pose une fois » pose la cellule `OnceLock` de `./src/dashboards/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/workflow_policy.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la preuve
//! de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le reste du `Scenario` (« `current()` rend la config posée »)
//! est hors de portée de la surface publique d'une crate d'intégration.
//!
//! Protocole des scénarios à pose de cellule (consigné) : les `Scenario` de `./validate.sdd`, de
//! `./output.sdd`, de `./entity.sdd`, de `./resolve.sdd` et de `./src/dashboards/scripted/service.sdd`
//! (ceux-ci sous la feature `lymaille` seule) qui
//! exigent la cellule posée s'ajoutent ici en **fonctions nommées d'après leur Scenario**,
//! appelées en séquence depuis l'unique `#[test]`, après la pose et le contrôle
//! `AlreadyConfigured` existants — pas de second `#[test]`, pas de `#[serial]`. Les deux
//! scénarios du contrôle d'écriture de l'hôte (issue #115, `./entity.sdd`) s'ajoutent ici aussi :
//! la configuration unique du processus porte le `DashboardWriteCheck` `ControleEcriture`, deux
//! règles d'hôte neutres aux scénarios existants. La config posée
//! porte un registre unique couvrant tous les types que ces scénarios exigent : les six types
//! génériques (dont `scripted`) plus les types d'hôte `kpi` (déclaré `scriptable` pour les
//! scénarios de `./output.sdd`, aucun scénario de `./validate.sdd` ne lisant l'indicateur),
//! `ctx` et `gauge` (non scriptable).
//!
//! La source de défauts posée est `HomeDefaults` (un tableau à 3 widgets pour `"home"`, aucun
//! défaut ailleurs) : les scénarios de `./resolve.sdd` — résolution, `NoDefault`, corruption —
//! exigent un défaut pour `"home"` et son absence pour `"inconnu"` ; les scénarios de
//! `./validate.sdd`, `./output.sdd` et `./entity.sdd` ne lisent jamais `default_for` et ne sont
//! pas affectés. Les scénarios 6 (« `reset` rend les défauts ») et 7 (« `delete_by_screen` … »)
//! ont une **voie double** : ici, `MockDatabase` avec `exec` consigné prouve le filtre de chaque
//! `DELETE` (borné propriétaire+écran+`custom` pour `reset`, jamais borné pour
//! `delete_by_screen`) ; l'intégrité des lignes des autres (le données de « la ligne du
//! propriétaire 2 est intacte », « celle de `project/q` reste ») est de la sémantique SQL réelle,
//! prouvée par les tests `#[ignore]` contre PostgreSQL (`MIRYAD_TEST_PG_URL`) de
//! `src/dashboards/resolve.rs`, modèle de `src/dashboards/migration.rs`.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(feature = "dashboards")]

// Inclusion du module `test_trace` (issue #117) : les tests d'intégration le compilent par
// `#[path]` — crates séparées, mêmes tests parallèles (`./src/test_trace.sdd`, `Must` : le
// fichier ne dépend que de `std` et de `tracing`).
#[path = "../src/test_trace.rs"]
mod test_trace;

use std::sync::Arc;

use chrono::TimeZone;
use chrono::Utc;
use miryad_core::auth::AuthPrincipal;
use miryad_core::auth::PrincipalSource;
use miryad_core::dashboards::DashboardWriteCheck;
use miryad_core::dashboards::config::DashboardBounds;
use miryad_core::dashboards::config::DashboardDefaults;
use miryad_core::dashboards::config::DashboardsConfig;
use miryad_core::dashboards::config::configure;
use miryad_core::dashboards::entity::ActiveModel;
use miryad_core::dashboards::entity::Entity;
use miryad_core::dashboards::entity::Model;
use miryad_core::dashboards::error::DashboardsError;
use miryad_core::dashboards::error::DashboardsFailure;
use miryad_core::dashboards::model::DashboardBody;
use miryad_core::dashboards::model::DashboardDef;
use miryad_core::dashboards::model::Kind;
use miryad_core::dashboards::model::Layout;
use miryad_core::dashboards::model::Origin;
use miryad_core::dashboards::model::Widget;
use miryad_core::dashboards::output::validate_output;
use miryad_core::dashboards::registry::ContextCheck;
use miryad_core::dashboards::registry::TimeseriesLimits;
use miryad_core::dashboards::registry::WidgetRegistry;
use miryad_core::dashboards::registry::WidgetTypeDef;
use miryad_core::dashboards::resolve::delete_by_screen;
use miryad_core::dashboards::resolve::reset;
use miryad_core::dashboards::resolve::resolve;
use miryad_core::dashboards::validate::validate_definition;
use miryad_core::dashboards::validate::validate_ephemeral;
use miryad_core::resource::MiryadResource;
use sea_orm::ActiveValue;
use sea_orm::IntoActiveModel;
use sea_orm::MockExecResult;
use serde_json::Value;
use serde_json::json;
use std::sync::Mutex;

/// Source de défauts nulle : aucun écran n'a de tableau par défaut.
struct NoDefaults;

impl DashboardDefaults for NoDefaults {
    fn default_for(&self, _screen: &str) -> Option<DashboardDef> {
        None
    }
}

/// Source de défauts posée pour les scénarios de `./resolve.sdd` : un tableau à 3 widgets
/// `kpi` conformes pour l'écran `"home"`, aucun défaut pour tout autre écran (`"inconnu"`
/// compris, `Scenario` « un écran sans défaut est une erreur du serveur »).
struct HomeDefaults;

impl DashboardDefaults for HomeDefaults {
    fn default_for(&self, screen: &str) -> Option<DashboardDef> {
        if screen == "home" {
            Some(def_with(
                (1..=3)
                    .map(|index| kpi_widget(&format!("d{index}"), json!({"value": 1})))
                    .collect(),
            ))
        } else {
            None
        }
    }
}

/// Le registre posé par la config unique du processus : les six types génériques (dont
/// `scripted`, pour le scénario éphémère), le type d'hôte `kpi` de schéma `{value: number}`
/// fermé, **déclaré scriptable** pour les scénarios de `./output.sdd` (l'indicateur n'est lu
/// par aucune règle de `./validate.sdd`), le type d'hôte `gauge` non scriptable, et le type
/// d'hôte `ctx` dont le `ContextCheck` refuse tout écran hors `project/`.
fn host_registry() -> WidgetRegistry {
    let mut registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
    registry
        .register(
            WidgetTypeDef::new(
                "kpi",
                json!({
                    "type": "object",
                    "properties": { "value": { "type": "number" } },
                    "required": ["value"],
                    "additionalProperties": false
                }),
            )
            .scriptable(true),
        )
        .expect("le type d'hôte kpi s'enregistre");
    registry
        .register(WidgetTypeDef::new(
            "gauge",
            json!({"type": "object", "additionalProperties": false}),
        ))
        .expect("le type d'hôte gauge s'enregistre");
    let context_check: ContextCheck = Arc::new(|screen: &str, _config: &Value| {
        if screen.starts_with("project/") {
            Ok(())
        } else {
            Err("screen must start with project/")
        }
    });
    registry
        .register(WidgetTypeDef::new("ctx", json!({"type": "object"})).with_context_check(context_check))
        .expect("le type d'hôte ctx s'enregistre");
    registry
}

/// Une configuration distincte pour la seconde tentative : bornes différentes.
fn other_config() -> DashboardsConfig {
    DashboardsConfig::new(WidgetRegistry::default(), Arc::new(NoDefaults)).with_bounds(DashboardBounds {
        max_widgets: 3,
        max_bytes: 1024,
    })
}

/// Un widget `kpi` de grille `x=0 w=4 h=4`, à la `config` donnée.
fn kpi_widget(id: &str, config: Value) -> Widget {
    Widget {
        id: id.to_string(),
        widget_type: "kpi".to_string(),
        config,
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }
}

/// Une définition de titre « tableau », grille par défaut, portant `widgets`.
fn def_with(widgets: Vec<Widget>) -> DashboardDef {
    DashboardDef {
        title: "tableau".to_string(),
        layout: Layout::default(),
        widgets,
    }
}

/// Scenario « la première règle manquée est celle rendue » (`./validate.sdd`) : quatre
/// définitions fautives rendent chacune un code unique — 25 widgets de type connu → `001` ;
/// 25 widgets dont un de type inconnu → `001` (la borne de nombre prime sur le type) ; un
/// widget `x=11 w=4` → `004` ; un widget à config scalaire `3` → `006`.
fn la_premiere_regle_manquee_est_celle_rendue() {
    let bornes_depassees: Vec<Widget> = (1..=25)
        .map(|index| kpi_widget(&format!("w{index}"), json!({"value": 1})))
        .collect();
    let err = validate_definition(&def_with(bornes_depassees.clone()), "home")
        .expect_err("25 widgets dépassent la borne par défaut de 24");
    assert_eq!(err.code(), "MRD-DASHBOARDS-001", "{err}");
    let mut type_inconnu = bornes_depassees;
    if let Some(first) = type_inconnu.first_mut() {
        first.widget_type = "inconnu".to_string();
    }
    let err = validate_definition(&def_with(type_inconnu), "home")
        .expect_err("un type inconnu parmi 25 widgets ne doit rien changer au code rendu");
    assert_eq!(
        err.code(),
        "MRD-DASHBOARDS-001",
        "la borne de nombre prime : {err}"
    );
    let mut hors_grille = kpi_widget("w1", json!({"value": 1}));
    hors_grille.x = 11;
    hors_grille.w = 4;
    let err = validate_definition(&def_with(vec![hors_grille]), "home")
        .expect_err("x + w = 15 > 12 est une grille invalide");
    assert_eq!(err.code(), "MRD-DASHBOARDS-004", "{err}");
    let err = validate_definition(&def_with(vec![kpi_widget("w1", json!(3))]), "home")
        .expect_err("une config scalaire n'est pas un objet");
    assert_eq!(err.code(), "MRD-DASHBOARDS-006", "{err}");
}

/// Scenario « un type inconnu et un identifiant dupliqué ont leur code » (`./validate.sdd`) :
/// sous la configuration posée, une définition **sous la borne de nombre** portant un widget de
/// type inconnu rend `UnknownWidgetType` (`MRD-DASHBOARDS-003`) — la règle 5 atteinte faute de
/// règle antérieure fautive ; une définition portant deux widgets de même identifiant (types
/// connus, sous la borne) rend `DuplicateWidgetId` (`MRD-DASHBOARDS-005`) — la règle 4 prime sur
/// la règle 5. Ces deux codes n'étaient exercés de bout en bout par `validate_definition` nulle
/// part : le `003` ne l'était que par les hooks d'`./entity.sdd` et la lecture défensive de
/// `./resolve.sdd`, le `005` que par la table des codes d'`./error.sdd` (constat validator hors
/// contrat, retouche du lot 1 arbitrée le 2026-11-26).
fn un_type_inconnu_et_un_identifiant_duplique_ont_leur_code() {
    let type_inconnu = def_with(vec![Widget {
        id: "w1".to_string(),
        widget_type: "inconnu".to_string(),
        config: json!({"value": 1}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let err = validate_definition(&type_inconnu, "home")
        .expect_err("un widget de type absent du registre posé, sous la borne de nombre, est refusé");
    assert_eq!(err.code(), "MRD-DASHBOARDS-003", "{err}");
    let id_duplique = def_with(vec![
        kpi_widget("w1", json!({"value": 1})),
        kpi_widget("w1", json!({"value": 2})),
    ]);
    let err = validate_definition(&id_duplique, "home")
        .expect_err("deux widgets de même identifiant sont refusés, sous la borne de nombre");
    assert_eq!(err.code(), "MRD-DASHBOARDS-005", "{err}");
}

/// Scenario « la config est contrôlée par le type d'hôte » (`./validate.sdd`) : sous le type
/// `kpi` de schéma `{value: number}` fermé, `{value: "x"}` rend `ConfigInvalid` (`007`) — sans
/// citer la valeur ni le message du registre — et `{value: 3}` rend `Ok`.
fn la_config_est_controlee_par_le_type_d_hote() {
    let err = validate_definition(&def_with(vec![kpi_widget("w1", json!({"value": "x"}))]), "home")
        .expect_err("une config hors schéma du type d'hôte doit être refusée");
    assert_eq!(err.code(), "MRD-DASHBOARDS-007", "{err}");
    let rendered = err.to_string();
    assert!(
        !rendered.contains("schema") && !rendered.contains('x'),
        "le message du registre n'est jamais cité : {rendered}"
    );
    validate_definition(&def_with(vec![kpi_widget("w1", json!({"value": 3}))]), "home")
        .expect("une config conforme au schéma du type d'hôte passe");
}

/// Scenario « le validateur de contexte de l'hôte refuse » (`./validate.sdd`) : le type `ctx`
/// refuse l'écran `"home"` par `ContextRejected` (`008`) et accepte `"project/p"`.
fn le_validateur_de_contexte_de_l_hote_refuse() {
    let def = def_with(vec![Widget {
        id: "w1".to_string(),
        widget_type: "ctx".to_string(),
        config: json!({}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let err = validate_definition(&def, "home").expect_err("le ContextCheck de l'hôte doit refuser home");
    assert_eq!(err.code(), "MRD-DASHBOARDS-008", "{err}");
    validate_definition(&def, "project/p").expect("le même widget passe sur un écran project/");
}

/// Scenario « un écran invalide est refusé avant le reste » (`./validate.sdd`) : écran vide,
/// écran de 256 octets et écran contenant un saut de ligne rendent `InvalidScreen` (`014`) sur
/// une définition valide ; sur une définition dépassant aussi le nombre de widgets, `014`
/// prime sur `001` — la règle 1 est avant la règle 3.
fn un_ecran_invalide_est_refuse_avant_le_reste() {
    let def = def_with(vec![kpi_widget("w1", json!({"value": 1}))]);
    for screen in ["", &"a".repeat(256), "accueil\n"] {
        let err = validate_definition(&def, screen)
            .expect_err("un écran vide, trop long ou de contrôle est refusé");
        assert_eq!(err.code(), "MRD-DASHBOARDS-014", "écran {screen:?}");
    }
    let beaucoup: Vec<Widget> = (1..=25)
        .map(|index| kpi_widget(&format!("w{index}"), json!({"value": 1})))
        .collect();
    let err = validate_definition(&def_with(beaucoup), "").expect_err("la règle 1 prime sur la règle 3");
    assert_eq!(err.code(), "MRD-DASHBOARDS-014", "{err}");
}

/// Scenario « la taille sérialisée est bornée » (`./validate.sdd`) : un corps
/// `{layout, widgets}` sérialisé dépassant `max_bytes` (65 536 par défaut) rend
/// `DefinitionTooLarge` (`002`) avant toute règle de contenu — ici avant la grille, fautive
/// aussi ; le titre de la définition n'entre pas dans la mesure.
fn la_taille_serialisee_est_bornee() {
    let mut gros = kpi_widget("w1", json!({"text": "x".repeat(70_000)}));
    gros.widget_type = "markdown".to_string();
    gros.x = 11;
    gros.w = 4;
    let err = validate_definition(&def_with(vec![gros]), "home")
        .expect_err("un corps au-delà de max_bytes doit être refusé");
    assert_eq!(
        err.code(),
        "MRD-DASHBOARDS-002",
        "la taille prime sur la grille : {err}"
    );
    let mut titre_gros = def_with(vec![kpi_widget("w1", json!({"value": 1}))]);
    titre_gros.title = "t".repeat(70_000);
    validate_definition(&titre_gros, "home").expect(
        "le titre n'entre pas dans la mesure de la taille : seul le corps {layout, widgets} est borné",
    );
}

/// Scenario « un tableau éphémère refuse un widget scripté » (`./validate.sdd`) : une définition
/// valide portant un widget `scripted` à config valide rend `EphemeralScripted` (`009`) par
/// `validate_ephemeral` et `Ok` par `validate_definition` ; sans widget `scripted`, la voie
/// éphémère passe.
fn un_tableau_ephemere_refuse_un_widget_scripte() {
    let def = def_with(vec![Widget {
        id: "w1".to_string(),
        widget_type: "scripted".to_string(),
        config: json!({"script": "1 + 1", "ttl_secs": 60}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let err = validate_ephemeral(&def, "home")
        .expect_err("un widget scripted ne peut pas venir d'un contenu éphémère");
    assert_eq!(err.code(), "MRD-DASHBOARDS-009", "{err}");
    validate_definition(&def, "home")
        .expect("validate_definition accepte le widget scripted d'un tableau non éphémère");
    validate_ephemeral(&def_with(vec![kpi_widget("w1", json!({"value": 1}))]), "home")
        .expect("un éphémère sans widget scripted passe");
}

/// Asserte le refus `OutputInvalid` (`MRD-DASHBOARDS-021`) d'une sortie (`./output.sdd`) :
/// variante attendue, message fixe — celui de la variante, jamais la valeur ni un texte d'hôte —
/// et aucun des fragments `forbidden`, propres à la valeur soumise, dans le rendu.
fn assert_output_invalid(value: Value, forbidden: &[&str]) {
    let err = validate_output(value).expect_err("hors contrat : la sortie doit être refusée");
    assert_eq!(err, DashboardsError::OutputInvalid, "{err}");
    assert_eq!(err.code(), "MRD-DASHBOARDS-021");
    let rendered = err.to_string();
    assert_eq!(
        rendered,
        format!("MRD-DASHBOARDS-021: {}", DashboardsError::OutputInvalid.message()),
        "le message est fixe, jamais la valeur"
    );
    for fragment in forbidden {
        assert!(
            !rendered.contains(fragment),
            "le message ne cite jamais la valeur : {rendered}"
        );
    }
}

/// La série temporelle conforme du Scenario de `./builtin.sdd` : trois points dont un `null`
/// (trou conservé), `name` et `labels` donnés.
fn serie(name: &str) -> Value {
    json!({
        "name": name,
        "labels": {"pod": "a"},
        "points": [[1000, 0.4], [2000, null], [3000, 0.6]]
    })
}

/// Scenario « un diagramme en barres conforme passe inchangé » (`./output.sdd`) :
/// `{type: "bar", config: {title, data: [{label, value}]}}` rend `Ok` et la sortie est
/// identique à l'entrée — `WidgetOutput` mappé sans normalisation.
fn un_diagramme_en_barres_conforme_passe_inchange() {
    let input = json!({"type": "bar", "config": {"title": "t", "data": [{"label": "ok", "value": 0.93}]}});
    let output = validate_output(input.clone()).expect("une sortie bar conforme doit passer");
    assert_eq!(output.widget_type, "bar");
    assert_eq!(
        serde_json::to_value(&output).expect("WidgetOutput est sérialisable"),
        input,
        "la sortie rendue est identique à l'entrée, sans normalisation"
    );
}

/// Scenario « les sorties hors contrat sont refusées sans fuite » (`./output.sdd`) : les sept
/// Givens — une chaîne, un type non scriptable, deux configs hors schéma, un type inconnu, une
/// clé de trop, un `type` non chaîne — rendent chacune `OutputInvalid` au message fixe, sans
/// citer la valeur.
fn les_sorties_hors_contrat_sont_refusees_sans_fuite() {
    let refusals: Vec<(Value, &[&str])> = vec![
        (json!("sortie scalaire"), &["scalaire"]),
        (
            json!({"type": "markdown", "config": {"text": "du markdown"}}),
            &["markdown"],
        ),
        (json!({"type": "bar", "config": {"data": 3}}), &[]),
        (
            json!({"type": "pie", "config": {"data": [{"label": "a", "value": "b"}]}}),
            &[],
        ),
        (json!({"type": "inconnu", "config": {}}), &["inconnu"]),
        (
            json!({"type": "bar", "config": {"data": []}, "extra": 1}),
            &["extra"],
        ),
        (json!({"type": 5, "config": {}}), &["5"]),
    ];
    for (value, forbidden) in refusals {
        assert_output_invalid(value, forbidden);
    }
}

/// Scenario « une série temporelle conforme passe, une non conforme est refusée »
/// (`./output.sdd`) : la série conforme de `./builtin.sdd` passe inchangée — le `null` du second
/// point est un trou conservé — et la même config portée à 21 séries (`max_series` par défaut)
/// est refusée, sans troncature ni fuite.
fn une_serie_temporelle_conforme_passe_une_non_conforme_est_refusee() {
    let conforme = json!({
        "type": "timeseries",
        "config": {
            "unit": "%",
            "series": [serie("cpu")],
            "markers": [{"at": 2000, "label": "incident"}],
            "thresholds": [{"value": 0.9, "label": "seuil"}]
        }
    });
    let output = validate_output(conforme.clone()).expect("la série temporelle conforme doit passer");
    let rendered = serde_json::to_value(&output).expect("WidgetOutput est sérialisable");
    assert_eq!(rendered, conforme, "la sortie est rendue inchangée");
    assert!(
        rendered
            .pointer("/config/series/0/points/1/1")
            .is_some_and(Value::is_null),
        "le null est un trou conservé, jamais interpolé"
    );
    let trop_de_series = json!({
        "type": "timeseries",
        "config": {
            "unit": "%",
            "series": (0..21).map(|index| serie(&format!("s{index}"))).collect::<Vec<Value>>(),
            "markers": [{"at": 2000, "label": "incident"}],
            "thresholds": [{"value": 0.9, "label": "seuil"}]
        }
    });
    assert_output_invalid(trop_de_series, &["s0"]);
}

/// Scenario « un type d'hôte scriptable est accepté sans modifier la crate » (`./output.sdd`) :
/// `kpi`, déclaré scriptable au registre posé, passe avec sa config conforme et rend la sortie
/// inchangée ; `gauge`, non scriptable, est refusé.
fn un_type_d_hote_scriptable_est_accepte_sans_modifier_la_crate() {
    let input = json!({"type": "kpi", "config": {"value": 3}});
    let output = validate_output(input.clone()).expect("un type d'hôte scriptable doit passer");
    assert_eq!(output.widget_type, "kpi");
    assert_eq!(
        serde_json::to_value(&output).expect("WidgetOutput est sérialisable"),
        input,
        "la sortie du type d'hôte est rendue inchangée"
    );
    assert_output_invalid(json!({"type": "gauge", "config": {}}), &["gauge"]);
}

/// Connexion simulée pour appeler les hooks de `./entity.sdd` depuis ce binaire : les hooks ne
/// touchent jamais la base ; une connexion à file vide suffit — et le prouve, toute requête émise
/// paniquerait faute de requête attendue.
fn hook_db() -> sea_orm::DatabaseConnection {
    sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
}

/// Attendre le futur d'un hook dans ce binaire synchrone (protocole de l'en-tête : un seul
/// `#[test]`, des fonctions en séquence) : les futurs des hooks n'ont aucun point d'attente et ne
/// touchent jamais la base, un runtime mono-thread les mûrit instantanément.
fn block<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime de test pour attendre le futur d'un hook")
        .block_on(future)
}

/// Un principal de test : les hooks de `./entity.sdd` ne le lisent pas.
fn principal() -> AuthPrincipal {
    AuthPrincipal {
        subject: "sujet-de-test".to_string(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::ApiToken { token_id: 1 },
    }
}

/// Un principal portant le sujet donné — les scénarios du contrôle d'écriture (issue #115)
/// exigent un sujet nominal : le contrôle de l'hôte décide avec l'identité de l'appelant.
fn principal_de(subject: &str) -> AuthPrincipal {
    AuthPrincipal {
        subject: subject.to_string(),
        email: None,
        preferred_username: None,
        source: PrincipalSource::ApiToken { token_id: 1 },
    }
}

/// Contrôle d'écriture posé par la configuration unique du processus (issue #115, DSD
/// `dashboards#DEC-6`) : deux règles d'hôte, **neutres aux scénarios existants de ce binaire** —
/// `project/b` est refusé à `alice` seule ; le genre `complementary` est refusé hors des écrans
/// `project/…`. Tout autre couple passe.
struct ControleEcriture;

#[async_trait::async_trait]
impl DashboardWriteCheck for ControleEcriture {
    async fn check_create(&self, principal: &AuthPrincipal, screen: &str, kind: &str) -> Result<(), ()> {
        if screen == "project/b" && principal.subject == "alice" {
            return Err(());
        }
        if kind == "complementary" && !screen.starts_with("project/") {
            return Err(());
        }
        Ok(())
    }
}

/// Un corps de définition sous la config posée : grille par défaut, les widgets donnés.
fn body_avec(widgets: Vec<Widget>) -> DashboardBody {
    DashboardBody {
        layout: Layout::default(),
        widgets,
    }
}

/// Le corps valide des scénarios d'entité : un seul widget `kpi` conforme.
fn body_valide() -> DashboardBody {
    body_avec(vec![kpi_widget("w1", json!({"value": 1}))])
}

/// L'`ActiveModel` d'une écriture dans la forme que produit `rest::core::mark_all_set` : tout
/// `Set`, clé non posée, `owner_id` posé à la valeur donnée (le hook ne doit jamais le toucher).
fn active_ligne(kind: &str, screen: &str, title: &str, body: DashboardBody, owner_id: i32) -> ActiveModel {
    ActiveModel {
        id: ActiveValue::NotSet,
        owner_id: ActiveValue::Set(owner_id),
        screen: ActiveValue::Set(screen.to_string()),
        kind: ActiveValue::Set(kind.to_string()),
        title: ActiveValue::Set(title.to_string()),
        body: ActiveValue::Set(body),
        created_at: ActiveValue::NotSet,
        updated_at: ActiveValue::NotSet,
    }
}

/// Ligne existante des scénarios `before_update` : `custom` sur l'écran `"home"`, corps valide,
/// horodatages figés (toute écriture doit conserver `created_at`).
fn existing_custom_home() -> Model {
    let fige = Utc
        .timestamp_opt(1_700_000_000, 0)
        .single()
        .expect("horodatage figé de test");
    Model {
        id: 3,
        owner_id: 7,
        screen: "home".to_string(),
        kind: "custom".to_string(),
        title: "tableau".to_string(),
        body: body_valide(),
        created_at: fige,
        updated_at: fige,
    }
}

/// Le refus attendu d'un hook de `./entity.sdd` : `HookError` de code `"dashboard_invalid"` dont le
/// message commence par l'identifiant `MRD-DASHBOARDS-NNN` attendu.
fn assert_refus(err: &miryad_core::resource::HookError, mrd: &str, context: &str) {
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

/// La valeur posée d'un champ horodaté par un hook ; `NotSet` est un échec du hook.
fn set_datetime(value: &ActiveValue<sea_orm::prelude::DateTimeUtc>) -> sea_orm::prelude::DateTimeUtc {
    match value {
        ActiveValue::Set(at) | ActiveValue::Unchanged(at) => *at,
        ActiveValue::NotSet => panic!("l'horodatage doit être posé par le hook, pas laissé `NotSet`"),
    }
}

/// La valeur posée d'un champ chaîne par un hook.
fn set_str(value: &ActiveValue<String>) -> &str {
    match value {
        ActiveValue::Set(text) | ActiveValue::Unchanged(text) => text,
        ActiveValue::NotSet => panic!("le champ doit être posé, pas laissé `NotSet`"),
    }
}

/// Scenario « une définition valide s'écrit » (`./entity.sdd`) : `kind = "custom"`, écran et titre
/// valides, corps valide, sous la configuration posée par ce processus — `before_create` rend
/// `Ok`, `created_at` et `updated_at` sont posés à l'instant courant, `owner_id` n'est pas touché
/// (l'injection de la crate le pose après les hooks), et le `kind`/le titre/le corps traversent
/// intacts — le hook ne corrige rien. Un titre de 200 octets, frontière haute du contrôle titre
/// (`028`), s'écrit de bout en bout sous configuration posée : `Ok`, titre intact (arbitrage
/// 2026-11-26 de `./entity.sdd`, la preuve unitaire ne s'arrêtait qu'au `012`).
fn une_definition_valide_secrit() {
    let rendu = block(Entity::before_create(
        &hook_db(),
        active_ligne("custom", "home", "tableau", body_valide(), 7),
        &principal(),
    ))
    .expect("une définition valide sous configuration posée doit s'écrire");
    let now = Utc::now();
    let created = set_datetime(&rendu.created_at);
    assert!(
        created <= now,
        "`created_at` posé à l'instant courant : {created}"
    );
    assert!(
        now.signed_duration_since(created).num_seconds() < 60,
        "`created_at` est posé à l'instant courant, pas à une valeur fixe : {created}"
    );
    let updated = set_datetime(&rendu.updated_at);
    assert!(
        updated >= created,
        "`updated_at` est posé avec `created_at` : {updated}"
    );
    assert!(
        matches!(rendu.owner_id, ActiveValue::Set(7)),
        "`owner_id` n'est pas touché par le hook : {:?}",
        rendu.owner_id
    );
    assert_eq!(
        set_str(&rendu.title),
        "tableau",
        "le titre traverse sans correction"
    );
    assert_eq!(
        set_str(&rendu.kind),
        "custom",
        "le genre traverse sans correction"
    );
    assert_eq!(
        *set_body(&rendu.body),
        body_valide(),
        "le corps traverse sans correction ni troncature"
    );
    // Frontière haute du contrôle titre (`028` de ./entity.sdd) : un titre de 200 octets passe
    // `before_create` de bout en bout — création refusée nulle part, titre rendu intact, sous la
    // configuration posée plus haut dans ce processus.
    let titre_200 = "a".repeat(200);
    let rendu_frontiere = block(Entity::before_create(
        &hook_db(),
        active_ligne("custom", "home", &titre_200, body_valide(), 7),
        &principal(),
    ))
    .expect("un titre de 200 octets s'écrit de bout en bout sous configuration posée");
    assert_eq!(
        set_str(&rendu_frontiere.title),
        titre_200.as_str(),
        "le titre de 200 octets traverse sans troncature"
    );
}

/// La valeur posée d'un champ corps par un hook.
fn set_body(value: &ActiveValue<DashboardBody>) -> &DashboardBody {
    match value {
        ActiveValue::Set(body) | ActiveValue::Unchanged(body) => body,
        ActiveValue::NotSet => panic!("le corps doit être posé, pas laissé `NotSet`"),
    }
}

/// Scenario « une définition invalide est refusée, jamais corrigée » (`./entity.sdd`) : un corps de
/// 25 widgets, un widget de type inconnu, une config hors schéma du type d'hôte — chacun rend un
/// `HookError` de code `"dashboard_invalid"` dont le message commence par `MRD-DASHBOARDS-001`,
/// `003`, `007` respectivement. L'`ActiveModel` n'est pas modifié : sur le chemin `Err` le trait ne
/// rend que le `HookError` (le modèle de l'appelant ne peut pas avoir été muté) et la connexion
/// factice sans requête attendue paniquerait à la moindre requête — le hook ne corrige ni ne sonde
/// la base.
fn une_definition_invalide_est_refusee_jamais_corrigee() {
    let beaucoup: Vec<Widget> = (1..=25)
        .map(|index| kpi_widget(&format!("w{index}"), json!({"value": 1})))
        .collect();
    let refusals: Vec<(DashboardBody, &str, &str)> = vec![
        (body_avec(beaucoup), "MRD-DASHBOARDS-001", "25 widgets"),
        (
            body_avec(vec![Widget {
                id: "w1".to_string(),
                widget_type: "inconnu".to_string(),
                config: json!({"value": 1}),
                x: 0,
                y: 0,
                w: 4,
                h: 4,
            }]),
            "MRD-DASHBOARDS-003",
            "un type inconnu",
        ),
        (
            body_avec(vec![kpi_widget("w1", json!({"value": "x"}))]),
            "MRD-DASHBOARDS-007",
            "une config hors schéma",
        ),
    ];
    for (body, mrd, context) in refusals {
        let outcome = block(Entity::before_create(
            &hook_db(),
            active_ligne("custom", "home", "tableau", body, 7),
            &principal(),
        ));
        match outcome {
            Err(err) => assert_refus(&err, mrd, context),
            Ok(_) => panic!("{context} : une définition invalide ne doit jamais être acceptée"),
        }
    }
}

/// Scenario « l'écran et le genre sont immuables » (`./entity.sdd`) : sur la ligne existante
/// `custom` de l'écran `"home"`, `before_update` recevant `screen = "project/p"` puis
/// `kind = "complementary"` rend `ImmutableField` (`MRD-DASHBOARDS-027`) dans les deux cas ; un
/// titre seul modifié passe, `created_at` reste celui de la ligne existante, `updated_at` est
/// l'instant courant et `owner_id` n'est pas touché.
fn lecran_et_le_genre_sont_immuables() {
    let existing = existing_custom_home();
    let created_fige = existing.created_at;

    let mut active = existing.clone().into_active_model();
    active.screen = ActiveValue::Set("project/p".to_string());
    match block(Entity::before_update(&hook_db(), active, &existing, &principal())) {
        Err(err) => {
            assert_refus(&err, "MRD-DASHBOARDS-027", "le champ screen");
            assert!(
                err.message.contains("screen"),
                "le message nomme le champ immuable : {}",
                err.message
            );
        }
        Ok(_) => panic!("changer l'écran après création doit être refusé"),
    }

    let mut active = existing.clone().into_active_model();
    active.kind = ActiveValue::Set("complementary".to_string());
    match block(Entity::before_update(&hook_db(), active, &existing, &principal())) {
        Err(err) => {
            assert_refus(&err, "MRD-DASHBOARDS-027", "le champ kind");
            assert!(
                err.message.contains("kind"),
                "le message nomme le champ immuable : {}",
                err.message
            );
        }
        Ok(_) => panic!("changer le genre après création doit être refusé"),
    }

    let mut active = existing.clone().into_active_model();
    active.title = ActiveValue::Set("nouveau titre".to_string());
    let rendu = block(Entity::before_update(&hook_db(), active, &existing, &principal()))
        .expect("un titre seul modifié passe, la définition fusionnée restant valide");
    assert_eq!(
        set_datetime(&rendu.created_at),
        created_fige,
        "`created_at` reste celui de la ligne existante"
    );
    let now = Utc::now();
    let updated = set_datetime(&rendu.updated_at);
    assert!(
        updated > created_fige,
        "`updated_at` est l'instant courant : {updated}"
    );
    assert!(updated <= now, "`updated_at` est récent : {updated}");
    assert!(
        matches!(rendu.owner_id, ActiveValue::Unchanged(7)),
        "`owner_id` n'est pas touché par le hook : {:?}",
        rendu.owner_id
    );
}

/// Scenario « l'hôte refuse un écran que l'appelant n'a pas le droit d'utiliser » (`./entity.sdd`,
/// issue #115) : le contrôle posé refuse `project/b` à `alice` seule ; la création sur
/// `project/b` échoue `WriteRefused` (`MRD-DASHBOARDS-029`) au message fixe — sans l'écran ni
/// l'identité — et n'émet **aucune requête** ; la création suivante sur `project/a` réussit et
/// pose ses dates.
fn l_hote_refuse_un_ecran_que_l_appelant_n_a_pas_le_droit() {
    let alice = principal_de("alice");
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection();
    let outcome = block(Entity::before_create(
        &db,
        active_ligne("custom", "project/b", "tableau", body_valide(), 7),
        &alice,
    ));
    match outcome {
        Err(err) => {
            assert_refus(&err, "MRD-DASHBOARDS-029", "la création sur project/b de alice");
            assert!(
                !err.message.contains("project/b") && !err.message.contains("alice"),
                "le message fixe ne porte ni l'écran ni l'identité : {}",
                err.message
            );
        }
        Ok(_) => panic!("un écran refusé à l'appelant doit être refusé à la création"),
    }
    assert!(
        statements_du_log(db).is_empty(),
        "le refus n'émet aucune requête : le hook ne sonde pas la base"
    );

    let rendu = block(Entity::before_create(
        &hook_db(),
        active_ligne("custom", "project/a", "tableau", body_valide(), 7),
        &alice,
    ))
    .expect("`project/a` n'est refusé à personne : la création réussit");
    assert!(
        matches!(rendu.created_at, ActiveValue::Set(_)),
        "la création réussie pose `created_at` : {:?}",
        rendu.created_at
    );
}

/// Scenario « un tableau vide sur un écran refusé est refusé aussi » (`./entity.sdd`, issue
/// #115) : le contrôle posé refuse le genre `complementary` hors des écrans `project/…` ; un
/// tableau `complementary` **sans widget** sur `"home"` — un corps vide qui passe
/// `validate_definition` — est refusé `MRD-DASHBOARDS-029` par le contrôle d'écriture, après la
/// validation et avant les dates.
fn un_tableau_vide_sur_un_ecran_refuse_est_refuse_aussi() {
    let outcome = block(Entity::before_create(
        &hook_db(),
        active_ligne("complementary", "home", "tableau", body_avec(Vec::new()), 7),
        &principal(),
    ));
    match outcome {
        Err(err) => assert_refus(&err, "MRD-DASHBOARDS-029", "le complementary vide sur home"),
        Ok(_) => panic!("un complementary hors project/ doit être refusé par le contrôle posé"),
    }
}

/// Scenario « une configuration se pose une fois » : le premier `configure` du processus rend
/// `Ok` ; un second appel avec une autre configuration rend `AlreadyConfigured`
/// (`MRD-DASHBOARDS-013`) et ne change rien — la première pose reste la seule effective
/// (`current()`, `pub(crate)`, n'est pas nommable depuis cette crate : voir l'en-tête).
///
/// Les fonctions des scénarios à pose de cellule de `./validate.sdd`, puis de `./output.sdd`,
/// puis de `./entity.sdd`, puis de `./resolve.sdd`, s'exécutent ensuite, en séquence, dans ce
/// même processus (protocole consigné dans l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    let first = DashboardsConfig::new(host_registry(), Arc::new(HomeDefaults))
        .with_write_check(Arc::new(ControleEcriture));
    configure(first).expect("première pose du processus : ne peut pas échouer");
    let err =
        configure(other_config()).expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        DashboardsError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-DASHBOARDS-013");
    la_premiere_regle_manquee_est_celle_rendue();
    un_type_inconnu_et_un_identifiant_duplique_ont_leur_code();
    la_config_est_controlee_par_le_type_d_hote();
    le_validateur_de_contexte_de_l_hote_refuse();
    un_ecran_invalide_est_refuse_avant_le_reste();
    la_taille_serialisee_est_bornee();
    un_tableau_ephemere_refuse_un_widget_scripte();
    un_diagramme_en_barres_conforme_passe_inchange();
    les_sorties_hors_contrat_sont_refusees_sans_fuite();
    une_serie_temporelle_conforme_passe_une_non_conforme_est_refusee();
    un_type_d_hote_scriptable_est_accepte_sans_modifier_la_crate();
    une_definition_valide_secrit();
    une_definition_invalide_est_refusee_jamais_corrigee();
    lecran_et_le_genre_sont_immuables();
    l_hote_refuse_un_ecran_que_l_appelant_n_a_pas_le_droit();
    un_tableau_vide_sur_un_ecran_refuse_est_refuse_aussi();
    sans_personnalisation_le_defaut_est_rendu();
    une_personnalisation_prime_tout_ou_rien();
    la_ligne_d_un_autre_proprietaire_n_est_jamais_rendue();
    un_ecran_sans_defaut_est_une_erreur_du_serveur();
    une_ligne_corrompue_se_voit();
    reset_rend_les_defauts();
    delete_by_screen_retire_tous_les_proprietaires_et_tous_les_genres_et_eux_seuls();
    un_ecran_invalide_est_refuse_par_resolve_reset_et_delete_by_screen();
    #[cfg(feature = "lymaille")]
    service_scenarios::un_widget_scripte_secute_et_rend_sa_sortie();
    #[cfg(feature = "lymaille")]
    service_scenarios::une_sortie_hors_contrat_est_refusee_et_jamais_mise_en_cache();
    #[cfg(feature = "lymaille")]
    service_scenarios::labandon_d_un_demandeur_ne_laisse_pas_d_entree();
}

// ——— Scénarios `./resolve.sdd` : `MockDatabase` + cellule posée (voie binaire) ———

/// Ligne `custom` factice de la résolution : la forme que la `SELECT` de `resolve` doit rendre,
/// aux horodatages figés.
fn ligne_custom(id: i32, owner_id: i32, screen: &str, body: DashboardBody) -> Model {
    let fige = Utc
        .timestamp_opt(1_700_000_000, 0)
        .single()
        .expect("horodatage figé de test");
    Model {
        id,
        owner_id,
        screen: screen.to_string(),
        kind: "custom".to_string(),
        title: "tableau".to_string(),
        body,
        created_at: fige,
        updated_at: fige,
    }
}

/// Les énoncés effectivement émis par une connexion `MockDatabase`, rendus par `Display`
/// (valeurs injectées dans le SQL) — la preuve du filtre de chaque requête, la file ne
/// sélectionnant rien elle-même.
fn statements_du_log(db: sea_orm::DatabaseConnection) -> Vec<String> {
    db.into_transaction_log()
        .iter()
        .flat_map(sea_orm::Transaction::statements)
        .map(ToString::to_string)
        .collect()
}

/// Asserte qu'un échec est `Invalid` au code `MRD-DASHBOARDS-NNN` attendu.
fn assert_echec_invalid(echec: DashboardsFailure, mrd: &str, contexte: &str) {
    match echec {
        DashboardsFailure::Invalid(err) => assert_eq!(err.code(), mrd, "{contexte} : {err}"),
        DashboardsFailure::Db(err) => panic!("une écriture en base est surprenante : {contexte} : {err}"),
    }
}

/// La ligne d'un `SELECT` unique et lecture seule dans un journal d'énoncés.
fn assert_une_seule_lecture(statements: &[String], contexte: &str) {
    assert_eq!(
        statements.len(),
        1,
        "{contexte} : un seul énoncé attendu : {statements:?}"
    );
    assert!(
        statements[0].starts_with("SELECT"),
        "{contexte} : la résolution est en lecture seule : {}",
        statements[0]
    );
}

// ——— Capture des traces (patron des tests de `src/auth/mod.rs`) ———

#[derive(Clone, Default)]
struct CapturedTraces(Arc<Mutex<Vec<String>>>);

impl CapturedTraces {
    fn lines(&self) -> Vec<String> {
        self.0.lock().expect("test mutex is not poisoned").clone()
    }
}

struct CaptureLayer(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        if !event.metadata().target().starts_with("miryad_core") {
            return;
        }
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        self.0
            .lock()
            .expect("test mutex is not poisoned")
            .push(visitor.finish());
    }
}

#[derive(Default)]
struct MessageVisitor {
    rendered: String,
}

impl MessageVisitor {
    fn finish(&self) -> String {
        self.rendered.clone()
    }
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;

        if !self.rendered.is_empty() {
            self.rendered.push(' ');
        }
        let _ = write!(&mut self.rendered, "{}={value:?}", field.name());
    }
}

fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let captured = CapturedTraces::default();
    let subscriber =
        tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
    let guard = test_trace::set_default(subscriber);
    (guard, captured)
}

/// Scenario « sans personnalisation le défaut est rendu » (`./resolve.sdd`) : `SELECT` sans
/// ligne, défaut posé pour `"home"` par `HomeDefaults` — `resolve` rend `origin` `Default`,
/// `id` `None`, `kind` `Default`, et **rien n'a été écrit** : le seul énoncé consigné par la
/// file est le `SELECT` (toute écriture eût été consignée là aussi — `MockDatabase` 2.0.4 ne
/// panique pas sur une requête non attendue, c'est le journal qui prouve).
fn sans_personnalisation_le_defaut_est_rendu() {
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results::<Model, _, _>([[]])
        .into_connection();
    let rendu = block(resolve(&db, 1, "home")).expect("le défaut de l'hôte est rendu, pas une erreur");
    assert_eq!(rendu.origin, Origin::Default, "origine du chemin normal");
    assert_eq!(
        rendu.dashboard.id, None,
        "le défaut n'a pas d'identifiant de ligne"
    );
    assert_eq!(rendu.dashboard.kind, Kind::Default);
    assert_eq!(rendu.dashboard.screen, "home");
    assert_eq!(rendu.dashboard.widgets.len(), 3, "les 3 widgets du défaut posé");
    assert_une_seule_lecture(&statements_du_log(db), "aucune écriture au premier passage");
}

/// Scenario « une personnalisation prime, tout ou rien » (`./resolve.sdd`) : une ligne `custom`
/// du propriétaire 1 à 1 widget dans la file, le défaut posé en a 3 — `resolve` rend `Custom`,
/// l'`id` de la ligne, et les widgets de la ligne **seule** : rien du défaut n'est fusionné.
fn une_personnalisation_prime_tout_ou_rien() {
    let corps_ligne = body_avec(vec![kpi_widget("w1", json!({"value": 1}))]);
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results([[ligne_custom(11, 1, "home", corps_ligne.clone())]])
        .into_connection();
    let rendu = block(resolve(&db, 1, "home")).expect("la personnalisation du propriétaire est rendue");
    assert_eq!(rendu.origin, Origin::Custom);
    assert_eq!(rendu.dashboard.id, Some(11), "`id` est celui de la ligne");
    assert_eq!(rendu.dashboard.kind, Kind::Custom);
    assert_eq!(
        rendu.dashboard.widgets, corps_ligne.widgets,
        "les widgets de la ligne seule"
    );
    assert_eq!(
        rendu.dashboard.widgets.len(),
        1,
        "aucun des 3 widgets du défaut n'est fusionné"
    );
    assert_une_seule_lecture(
        &statements_du_log(db),
        "la personnalisation se lit, ne s'écrit pas",
    );
}

/// Scenario « la ligne d'un autre propriétaire n'est jamais rendue » (`./resolve.sdd`) :
/// `MockDatabase` n'évalue pas les `WHERE` — la file rend la ligne absente, exactement ce que la
/// base rendrait pour le propriétaire 1 face à une ligne du propriétaire 2 ; la preuve du
/// cloisonnement est l'énoncé émis : le `SELECT` filtre bien `owner_id = 1 AND screen = 'home'
/// AND kind = 'custom'`. Le résultat rendu est alors le défaut.
fn la_ligne_d_un_autre_proprietaire_n_est_jamais_rendue() {
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results::<Model, _, _>([[]])
        .into_connection();
    let rendu = block(resolve(&db, 1, "home")).expect("à défaut de ligne du propriétaire, le défaut");
    assert_eq!(
        rendu.origin,
        Origin::Default,
        "une ligne d'un autre propriétaire n'est pas la sienne"
    );
    let statements = statements_du_log(db);
    assert_une_seule_lecture(&statements, "résolution cloisonnée par propriétaire");
    assert!(
        statements[0].contains("\"owner_id\" = 1")
            && statements[0].contains("\"screen\" = 'home'")
            && statements[0].contains("\"kind\" = 'custom'"),
        "le SELECT filtre owner_id + screen + kind = 'custom' : {}",
        statements[0]
    );
}

/// Scenario « un écran sans défaut est une erreur du serveur » (`./resolve.sdd`) : `SELECT`
/// sans ligne et `HomeDefaults` muet sur `"inconnu"` — `NoDefault` (`MRD-DASHBOARDS-010`) est
/// rendu et journalisé en `tracing::error!` (capture de la trace, patron `src/auth/mod.rs`).
fn un_ecran_sans_defaut_est_une_erreur_du_serveur() {
    let (_garde, captured) = capture_traces();
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results::<Model, _, _>([[]])
        .into_connection();
    let echec = block(resolve(&db, 1, "inconnu")).expect_err("`inconnu` n'a aucun défaut posé");
    match echec {
        DashboardsFailure::Invalid(err @ DashboardsError::NoDefault) => {
            assert_eq!(err.code(), "MRD-DASHBOARDS-010", "{err}");
        }
        other => panic!("attendu `NoDefault`, rendu : {other}"),
    }
    assert!(
        captured
            .lines()
            .iter()
            .any(|line| line.contains("MRD-DASHBOARDS-010")),
        "l'absence de défaut est journalisée en erreur : {:?}",
        captured.lines()
    );
}

/// Scenario « une ligne corrompue se voit » (`./resolve.sdd`) : la ligne `custom` rendue par la
/// file porte un widget d'un type absent du registre posé — `Invalid(UnknownWidgetType)`
/// (`MRD-DASHBOARDS-003`) est rendu et journalisé en `tracing::error!`, et **jamais le défaut** :
/// aucun repli silencieux n'est possible, le résultat est un `Err`.
fn une_ligne_corrompue_se_voit() {
    let (_garde, captured) = capture_traces();
    let corrompu = body_avec(vec![Widget {
        id: "w1".to_string(),
        widget_type: "inconnu".to_string(),
        config: json!({"value": 1}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results([[ligne_custom(12, 1, "home", corrompu)]])
        .into_connection();
    let echec =
        block(resolve(&db, 1, "home")).expect_err("une ligne corrompue est une erreur, jamais un défaut");
    match echec {
        DashboardsFailure::Invalid(err @ DashboardsError::UnknownWidgetType { .. }) => {
            assert_eq!(err.code(), "MRD-DASHBOARDS-003", "{err}");
        }
        other => panic!("attendu `Invalid(UnknownWidgetType)`, rendu : {other}"),
    }
    assert!(
        captured
            .lines()
            .iter()
            .any(|line| line.contains("MRD-DASHBOARDS-003")),
        "la corruption est journalisée en erreur, elle se voit : {:?}",
        captured.lines()
    );
    assert_une_seule_lecture(
        &statements_du_log(db),
        "ni repli ni correction : seule la lecture a eu lieu",
    );
}

/// Scenario « `reset` rend les défauts » (`./resolve.sdd`) — voie `MockDatabase` : l'`exec` du
/// `DELETE` rendu à 1 ligne affectée, et l'énoncé consigné prouve le filtre **borné**
/// `owner_id = 1 AND screen = 'home' AND kind = 'custom'` — le seul filtre qui laisse intacte la
/// ligne du propriétaire 2 (l'intégrité elle-même, en données, est prouvée par le test
/// `#[ignore]` PostgreSQL de `src/dashboards/resolve.rs`) ; le `resolve` qui suit, sur une file
/// sans ligne (la sienne est supprimée), rend `Default`.
fn reset_rend_les_defauts() {
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_exec_results([MockExecResult {
            last_insert_id: 0,
            rows_affected: 1,
        }])
        .into_connection();
    let supprimees = block(reset(&db, 1, "home")).expect("`reset` rend le nombre de lignes supprimées");
    assert_eq!(supprimees, 1, "`reset` rend `1`");
    let statements = statements_du_log(db);
    assert_eq!(statements.len(), 1, "un seul `DELETE` : {statements:?}");
    assert!(
        statements[0].starts_with("DELETE"),
        "`reset` supprime : {}",
        statements[0]
    );
    assert!(
        statements[0].contains("\"owner_id\" = 1")
            && statements[0].contains("\"screen\" = 'home'")
            && statements[0].contains("\"kind\" = 'custom'"),
        "le DELETE est borné propriétaire + écran + custom : {}",
        statements[0]
    );
    let apres = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_query_results::<Model, _, _>([[]])
        .into_connection();
    let rendu = block(resolve(&apres, 1, "home")).expect("après reset, plus de ligne : le défaut");
    assert_eq!(rendu.origin, Origin::Default, "reset rend les défauts");
}

/// Scenario « `delete_by_screen` retire tous les propriétaires et tous les genres, et eux
/// seuls » (`./resolve.sdd`) — voie `MockDatabase` : l'`exec` rendu à 2 lignes affectées, et
/// l'énoncé consigné prouve le filtre **jamais borné** : `screen` seul, sans `owner_id` ni
/// `kind` — c'est ce qui retire le `custom` du 1 et le `complementary` du 2 de `"project/p"`,
/// et rien d'autre ; la conservation de la ligne de `"project/q"`, en données, est prouvée par
/// le test `#[ignore]` PostgreSQL de `src/dashboards/resolve.rs`.
fn delete_by_screen_retire_tous_les_proprietaires_et_tous_les_genres_et_eux_seuls() {
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
        .append_exec_results([MockExecResult {
            last_insert_id: 0,
            rows_affected: 2,
        }])
        .into_connection();
    let supprimees = block(delete_by_screen(&db, "project/p"))
        .expect("`delete_by_screen` rend le nombre de lignes supprimées");
    assert_eq!(
        supprimees, 2,
        "le custom du 1 et le complementary du 2 de project/p"
    );
    let statements = statements_du_log(db);
    assert_eq!(statements.len(), 1, "un seul `DELETE` : {statements:?}");
    assert!(
        statements[0].starts_with("DELETE FROM \"miryad_dashboards\""),
        "le DELETE porte sur la table des tableaux : {}",
        statements[0]
    );
    assert!(
        statements[0].contains("\"screen\" = 'project/p'"),
        "le filtre est l'écran : {}",
        statements[0]
    );
    assert!(
        !statements[0].contains("owner_id") && !statements[0].contains("\"kind\""),
        "jamais restreinte à un propriétaire ni à un genre : {}",
        statements[0]
    );
}

/// Scenario « un écran invalide est refusé » (`./resolve.sdd`) : l'écran vide est refusé
/// `InvalidScreen` (`MRD-DASHBOARDS-014`) par `resolve`, `reset` et `delete_by_screen` — et
/// **avant la base** : la file est vide et le journal des énoncés reste vide (dans ce processus
/// la cellule est posée, l'ordre 014-avant-cellule est verrouillé par le test inline de
/// `src/dashboards/resolve.rs` qui tourne sans configuration).
fn un_ecran_invalide_est_refuse_par_resolve_reset_et_delete_by_screen() {
    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection();
    let echec = block(resolve(&db, 1, "")).expect_err("un écran vide n'est pas un écran");
    assert_echec_invalid(echec, "MRD-DASHBOARDS-014", "resolve avec écran vide");
    assert!(
        statements_du_log(db).is_empty(),
        "aucune requête avant la validation de l'écran"
    );

    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection();
    let echec = block(reset(&db, 1, "")).expect_err("un écran vide n'est pas un écran");
    assert_echec_invalid(echec, "MRD-DASHBOARDS-014", "reset avec écran vide");
    assert!(
        statements_du_log(db).is_empty(),
        "aucun DELETE avant la validation de l'écran"
    );

    let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection();
    let echec = block(delete_by_screen(&db, "")).expect_err("un écran vide n'est pas un écran");
    assert_echec_invalid(echec, "MRD-DASHBOARDS-014", "delete_by_screen avec écran vide");
    assert!(
        statements_du_log(db).is_empty(),
        "aucun DELETE avant la validation de l'écran"
    );
}

// ——— Scénarios `./src/dashboards/scripted/service.sdd` : cellule posée + exécuteur factice ———
// Sous `cfg(feature = "lymaille")` seul : le module `scripted` n'existe pas sans elle. La
// validation de sortie du service lit la cellule posée par ce processus — le Given conforme
// (`bar`) passe, le Given hors contrat (`markdown`, générique non scriptable) est refusé `021`.

#[cfg(feature = "lymaille")]
mod service_scenarios {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use chrono::{TimeZone as _, Utc};
    use miryad_core::dashboards::error::DashboardsError;
    use miryad_core::dashboards::error::DashboardsFailure;
    use miryad_core::dashboards::scripted::cache::Clock;
    use miryad_core::dashboards::scripted::cache::MemoryWidgetCache;
    use miryad_core::dashboards::scripted::executor::ScriptExecutor;
    use miryad_core::dashboards::scripted::service::ScreenContext;
    use miryad_core::dashboards::scripted::service::WidgetService;
    use miryad_core::dashboards::scripted::service::WidgetServiceOptions;
    use miryad_core::dashboards::scripted::service::WidgetViewer;
    use sea_orm::MockDatabase;
    use serde_json::json;
    use tokio::sync::Notify;
    use tokio::sync::oneshot;
    use vynil_core::cancel::CancelToken;

    use super::Widget;
    use super::body_avec;

    /// L'horloge fixe des scénarios : un instant figé, `computed_at` déterministe.
    fn horloge() -> Clock {
        let fige = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("horodatage figé de test");
        Arc::new(move || fige)
    }

    /// La résolution d'écran de l'hôte factice : `"home"` a le contexte `G_home`, aucun autre
    /// écran n'a de contexte.
    struct ContexteHome;

    impl ScreenContext for ContexteHome {
        fn context_for(&self, screen: &str) -> Option<String> {
            if screen == "home" {
                Some("G_home".to_string())
            } else {
                None
            }
        }
    }

    /// Le spectateur des scénarios : propriétaire 1, sujet « ana ».
    fn spectateur() -> WidgetViewer {
        WidgetViewer {
            owner_id: 1,
            subject: "ana".to_string(),
        }
    }

    /// La ligne `custom` de l'écran `"home"` portant un unique widget `scripted` `w1` de config
    /// donnée.
    fn ligne_scriptee(config: serde_json::Value) -> super::Model {
        super::Model {
            id: 5,
            owner_id: 1,
            screen: "home".to_string(),
            kind: "custom".to_string(),
            title: "tableau".to_string(),
            body: body_avec(vec![Widget {
                id: "w1".to_string(),
                widget_type: "scripted".to_string(),
                config,
                x: 0,
                y: 0,
                w: 4,
                h: 4,
            }]),
            created_at: Utc
                .timestamp_opt(1_700_000_000, 0)
                .single()
                .expect("horodatage figé de test"),
            updated_at: Utc
                .timestamp_opt(1_700_000_000, 0)
                .single()
                .expect("horodatage figé de test"),
        }
    }

    /// La base factice : un `SELECT` de la file par appel d'`execute`.
    fn db_lignes(lignes: Vec<Vec<super::Model>>) -> sea_orm::DatabaseConnection {
        MockDatabase::new(sea_orm::DbBackend::Sqlite)
            .append_query_results(lignes)
            .into_connection()
    }

    /// L'exécuteur factice : enregistre (contexte, sujet, script) et rend la sortie choisie.
    struct ExecMock {
        sortie: serde_json::Value,
        appels: Arc<Mutex<Vec<(String, String, String)>>>,
    }

    #[async_trait]
    impl ScriptExecutor for ExecMock {
        async fn execute(
            &self,
            context: &str,
            subject: &str,
            source: &str,
            _cancel: &CancelToken,
        ) -> Result<serde_json::Value, DashboardsError> {
            {
                let mut gardes = self.appels.lock().expect("verrou de test non poisonné");
                gardes.push((context.to_string(), subject.to_string(), source.to_string()));
            }
            Ok(self.sortie.clone())
        }
    }

    /// L'exécuteur lent du Scenario d'abandon : signale son démarrage, attend la barrière, rend
    /// la sortie conforme — le cache seul décide d'en garder une entrée.
    struct ExecLent {
        appels: Arc<AtomicUsize>,
        demarre: Mutex<Option<oneshot::Sender<()>>>,
        fin: Mutex<Option<oneshot::Sender<()>>>,
        barriere: Arc<Notify>,
    }

    #[async_trait]
    impl ScriptExecutor for ExecLent {
        async fn execute(
            &self,
            _context: &str,
            _subject: &str,
            _source: &str,
            _cancel: &CancelToken,
        ) -> Result<serde_json::Value, DashboardsError> {
            // Seule la première exécution est lente (celle qui sera abandonnée) : la barrière ne
            // porte qu'un permis et le second appel doit s'achever sans attente.
            let numero = self.appels.fetch_add(1, Ordering::SeqCst);
            if let Some(signal) = self.demarre.lock().expect("verrou de test non poisonné").take() {
                let _ = signal.send(());
            }
            if numero == 0 {
                self.barriere.notified().await;
            }
            if let Some(signal) = self.fin.lock().expect("verrou de test non poisonné").take() {
                let _ = signal.send(());
            }
            Ok(json!({"type": "bar", "config": {"data": []}}))
        }
    }

    /// Le service sous cache mémoire réel et horloge figée, politique par défaut (`3600`).
    fn service(executeur: Arc<dyn ScriptExecutor>) -> WidgetService {
        WidgetService::new(
            executeur,
            Arc::new(MemoryWidgetCache::new(horloge())),
            Arc::new(ContexteHome),
            WidgetServiceOptions::default(),
            horloge(),
        )
    }

    /// Runtime multi-thread du service : le cache partage les exécutions par `tokio::spawn`.
    fn course<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime multi-thread des scénarios du service")
            .block_on(future)
    }

    /// Garde-fou des scénarios à attente : durée au-delà de laquelle le test échoue plutôt que
    /// de pendre — jamais atteint quand le comportement est correct.
    const GARDE_FOU: std::time::Duration = std::time::Duration::from_secs(30);

    /// Scenario « un widget scripté s'exécute et rend sa sortie » : tableau du spectateur avec
    /// un widget `scripted`, exécuteur factice conforme, contexte `G_home` — le `WidgetRun` porte
    /// `output.type` `bar`, `cached` faux, `computed_at` RFC 3339 ; l'exécuteur a reçu le sujet du
    /// spectateur, le contexte et le script de la ligne.
    pub(super) fn un_widget_scripte_secute_et_rend_sa_sortie() {
        let db = db_lignes(vec![vec![ligne_scriptee(json!({"script": "42"}))]]);
        let appels = Arc::new(Mutex::new(Vec::new()));
        let executeur = Arc::new(ExecMock {
            sortie: json!({"type": "bar", "config": {"data": []}}),
            appels: Arc::clone(&appels),
        });
        let rendu = course(service(executeur).execute(&db, &spectateur(), 5, "w1", false))
            .expect("le widget scripté du spectateur s'exécute");
        assert_eq!(rendu.output.widget_type, "bar", "la sortie validée est rendue");
        assert_eq!(rendu.output.config, json!({"data": []}));
        assert!(!rendu.cached, "le premier appel calcule, ne sert pas du cache");
        chrono::DateTime::parse_from_rfc3339(&rendu.computed_at)
            .expect("computed_at est une chaîne RFC 3339");
        let vues = appels.lock().expect("verrou de test non poisonné").clone();
        assert_eq!(
            vues.as_slice(),
            [("G_home".to_string(), "ana".to_string(), "42".to_string())],
            "l'exécuteur a reçu le contexte G_home, le sujet du spectateur et le script de la ligne"
        );
    }

    /// Scenario « une sortie hors contrat est refusée et jamais mise en cache » : l'exécuteur rend
    /// `{type: "markdown", …}` — type enregistré mais non scriptable — les deux appels rendent
    /// `OutputInvalid` (`021`) et l'exécuteur est appelé deux fois.
    pub(super) fn une_sortie_hors_contrat_est_refusee_et_jamais_mise_en_cache() {
        let db = db_lignes(vec![
            vec![ligne_scriptee(json!({"script": "1"}))],
            vec![ligne_scriptee(json!({"script": "1"}))],
        ]);
        let appels = Arc::new(Mutex::new(Vec::new()));
        let executeur = Arc::new(ExecMock {
            sortie: json!({"type": "markdown", "config": {"text": "x"}}),
            appels: Arc::clone(&appels),
        });
        let service = service(executeur);
        for appel in [1, 2] {
            let echec = course(service.execute(&db, &spectateur(), 5, "w1", false))
                .expect_err("une sortie hors contrat est refusée");
            match echec {
                DashboardsFailure::Invalid(DashboardsError::OutputInvalid) => {}
                autre => panic!("attendu OutputInvalid (021) au {appel}ᵉ appel : {autre}"),
            }
        }
        assert_eq!(
            appels.lock().expect("verrou de test non poisonné").len(),
            2,
            "une sortie invalide n'est jamais mise en cache : l'exécuteur est rappelé"
        );
    }

    /// Scenario « l'abandon d'un demandeur ne laisse pas d'entrée » : exécuteur lent, unique
    /// demandeur qui lâche le futur d'`execute` ; quand l'exécuteur s'achève, aucune entrée n'est
    /// en cache et l'appel suivant rappelle l'exécuteur.
    pub(super) fn labandon_d_un_demandeur_ne_laisse_pas_d_entree() {
        let db = db_lignes(vec![
            vec![ligne_scriptee(json!({"script": "1"}))],
            vec![ligne_scriptee(json!({"script": "1"}))],
        ]);
        let appels = Arc::new(AtomicUsize::new(0));
        let barriere = Arc::new(Notify::new());
        let (demarre_tx, demarre_rx) = oneshot::channel();
        let (fin_tx, fin_rx) = oneshot::channel();
        let executeur = Arc::new(ExecLent {
            appels: Arc::clone(&appels),
            demarre: Mutex::new(Some(demarre_tx)),
            fin: Mutex::new(Some(fin_tx)),
            barriere: Arc::clone(&barriere),
        });
        let service = service(executeur);
        let spectateur = spectateur();
        course(async {
            {
                let appel = service.execute(&db, &spectateur, 5, "w1", false);
                tokio::pin!(appel);
                tokio::select! {
                    rendu = &mut appel => {
                        panic!("l'exécuteur est lent : le premier appel ne doit pas s'achever avant la barrière : {rendu:?}")
                    }
                    _ = demarre_rx => {}
                    () = tokio::time::sleep(GARDE_FOU) => {
                        panic!("garde-fou : l'exécuteur lent n'a jamais démarré sous {GARDE_FOU:?}")
                    }
                }
            }
            barriere.notify_one();
            tokio::time::timeout(GARDE_FOU, fin_rx)
                .await
                .expect("garde-fou : l'exécuteur lent s'achève après la barrière")
                .expect("le signal d'achèvement est émis");
            let second = tokio::time::timeout(GARDE_FOU, service.execute(&db, &spectateur, 5, "w1", false))
                .await
                .expect("garde-fou : l'appel suivant recalcule (aucune attente quand le cache est correct)")
                .expect("le second appel réussit");
            assert!(!second.cached, "l'abandon n'a laissé aucune entrée en cache");
            assert_eq!(second.output.widget_type, "bar");
        });
        assert_eq!(
            appels.load(Ordering::SeqCst),
            2,
            "le second appel recalcule : l'exécution abandonnée n'a rien conservé"
        );
    }
}
