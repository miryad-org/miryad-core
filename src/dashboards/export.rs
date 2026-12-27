//! Export TypeScript des types publiés (`./export.sdd`).
//!
//! La crate ne commite ni ne publie aucun fichier `.ts` : elle fournit l'outillage
//! (DSD `miryad-core/dashboards`, `FR-10`, `AC-8`). L'hôte appelle
//! [`export_typescript`] depuis son `build.rs`, un test ou un binaire d'outillage,
//! choisit où versionner le résultat et vérifie sa fraîcheur dans sa propre CI.
//! Suit le mécanisme et la gestion des imports de
//! `crate::lymaille::interactive::event::export_typescript`.

use std::path::Path;
use std::path::PathBuf;

use ts_rs::TS;

use super::error::DashboardsError;
use super::model;

/// Écrit dans `dir` (créé au besoin) un fichier `.ts` par type exporté et rend la liste
/// des chemins écrits, qui inclut la fermeture complète des types importés par ces
/// fichiers : [`model::Layout`], [`model::Widget`], [`model::DashboardBody`],
/// [`model::DashboardDef`], [`model::Kind`], [`model::Origin`], [`model::DashboardView`],
/// [`model::Resolved`], [`model::WidgetOutput`] ; sous `#[cfg(feature = "lymaille")]`,
/// aussi `super::scripted::WidgetRun`, `super::routes::RunRequest`,
/// `super::routes::RunResponse` et `super::routes::RunError` (la fermeture de l'import de
/// `RunResponse`). L'ordre de la liste est stable et sans doublon.
/// L'export se fait **côté application** : la crate ne commite ni ne publie aucun `.ts`,
/// les types ne portent pas `#[ts(export)]` et `cargo test` n'en écrit jamais hors d'un
/// répertoire temporaire.
///
/// # Errors
///
/// [`DashboardsError::ExportFailed`] (`MRD-DASHBOARDS-026`) : panne d'entrée-sortie
/// (création du répertoire, écriture d'un fichier) ou panne de génération ; le message
/// fixe ne cite aucun chemin hors de `dir`.
pub fn export_typescript(dir: &Path) -> Result<Vec<PathBuf>, DashboardsError> {
    std::fs::create_dir_all(dir).map_err(|_| DashboardsError::ExportFailed)?;
    let files = [
        export_one::<model::Layout>(dir, "Layout"),
        export_one::<model::Widget>(dir, "Widget"),
        export_one::<model::DashboardBody>(dir, "DashboardBody"),
        export_one::<model::DashboardDef>(dir, "DashboardDef"),
        export_one::<model::Kind>(dir, "Kind"),
        export_one::<model::Origin>(dir, "Origin"),
        export_one::<model::DashboardView>(dir, "DashboardView"),
        export_one::<model::Resolved>(dir, "Resolved"),
        export_one::<model::WidgetOutput>(dir, "WidgetOutput"),
        #[cfg(feature = "lymaille")]
        export_one::<crate::dashboards::scripted::WidgetRun>(dir, "WidgetRun"),
        #[cfg(feature = "lymaille")]
        export_one::<crate::dashboards::RunRequest>(dir, "RunRequest"),
        #[cfg(feature = "lymaille")]
        export_one::<crate::dashboards::RunResponse>(dir, "RunResponse"),
        #[cfg(feature = "lymaille")]
        export_one::<crate::dashboards::RunError>(dir, "RunError"),
    ];
    let mut written = Vec::with_capacity(files.len());
    for file in files {
        written.push(file?);
    }
    Ok(written)
}

/// Génère le texte TypeScript d'un type et l'écrit dans `dir/{name}.ts` ; rend le chemin
/// écrit. Les types référencés par les déclarations rendues (`Layout`, `Widget`, …) sont
/// tous dans la liste d'`export_typescript` : la fermeture des imports est couverte.
fn export_one<T>(dir: &Path, name: &str) -> Result<PathBuf, DashboardsError>
where
    T: TS + 'static,
{
    let text = T::export_to_string(&ts_rs::Config::new()).map_err(|_| DashboardsError::ExportFailed)?;
    let path = dir.join(format!("{name}.ts"));
    std::fs::write(&path, text).map_err(|_| DashboardsError::ExportFailed)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use super::export_typescript;

    /// Les neuf fichiers publiés sous `dashboards` seul (`Exposes` de `./export.sdd`).
    const PUBLISHED: [&str; 9] = [
        "Layout.ts",
        "Widget.ts",
        "DashboardBody.ts",
        "DashboardDef.ts",
        "Kind.ts",
        "Origin.ts",
        "DashboardView.ts",
        "Resolved.ts",
        "WidgetOutput.ts",
    ];

    /// Chemin unique sous le répertoire temporaire, sans dépendance `tempfile`
    /// (absente des dev-dependencies de la crate) ; motif des tests d'export de
    /// `../lymaille/interactive/event.rs`.
    fn scratch_dir(tag: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.subsec_nanos());
        std::env::temp_dir().join(format!(
            "miryad-dashboards-export-{tag}-{}-{unique:x}",
            std::process::id()
        ))
    }

    /// Lit le contenu de chaque chemin rendu, pour la comparaison d'idempotence.
    fn contents_of(written: &[PathBuf]) -> HashMap<PathBuf, String> {
        written
            .iter()
            .map(|path| {
                let text = std::fs::read_to_string(path).expect("le fichier exporté s'écrit et se relit");
                (path.clone(), text)
            })
            .collect()
    }

    /// Scenario « un fichier par type publié » : les neuf fichiers existent et la liste
    /// rendue les contient ; la liste est sans doublon et tout import `./…` d'un fichier
    /// rendu désigne un chemin rendu (fermeture complète).
    #[test]
    fn scenario_un_fichier_par_type_publie() {
        let dir = scratch_dir("fichiers");
        assert!(!dir.exists(), "le répertoire de test est inexistant");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let mut sorted = written.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), written.len(), "la liste rendue est sans doublon");
        for name in PUBLISHED {
            let path = dir.join(name);
            assert!(
                written.contains(&path) && path.is_file(),
                "{name} est écrit et cité dans la liste : {written:?}"
            );
        }
        for path in &written {
            let text = std::fs::read_to_string(path).expect("le fichier exporté se relit");
            for line in text.lines().filter(|line| line.starts_with("import type")) {
                let Some(cible) = line.split('"').nth(1) else {
                    panic!("un import cite sa cible entre guillemets : {line}");
                };
                let relative = cible.trim_start_matches("./");
                let imported = dir.join(format!("{relative}.ts"));
                assert!(
                    written.contains(&imported),
                    "{} importe {cible} : hors des chemins rendus",
                    path.display()
                );
            }
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « la clé du type d'un widget est type » : `Widget.ts` déclare `type`,
    /// jamais `widget_type`, et `config` y est `unknown`.
    #[test]
    fn scenario_la_cle_du_type_dun_widget_est_type() {
        let dir = scratch_dir("cle-type");
        let written = export_typescript(&dir).expect("l'export réussit");
        assert!(
            written.contains(&dir.join("Widget.ts")),
            "Widget.ts est écrit : {written:?}"
        );
        let text = std::fs::read_to_string(dir.join("Widget.ts")).expect("Widget.ts est écrit");
        assert!(
            !text.contains("widget_type"),
            "la clé du type est `type`, jamais `widget_type` : {text}"
        );
        assert!(
            text.contains("type: string"),
            "`type` est déclaré en string : {text}"
        );
        assert!(text.contains("config: unknown"), "`config` est unknown : {text}");
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « l'export est idempotent » : deux appels successifs sur le même
    /// répertoire rendent les mêmes chemins et les mêmes octets.
    #[test]
    fn scenario_lexport_est_idempotent() {
        let dir = scratch_dir("idempotent");
        let written = export_typescript(&dir).expect("le premier appel réussit");
        let contents = contents_of(&written);
        let second = export_typescript(&dir).expect("le second appel réussit");
        assert_eq!(second, written, "les deux listes sont égales");
        for path in &written {
            let again = std::fs::read_to_string(path).expect("le fichier exporté se relit");
            assert_eq!(
                again,
                *contents.get(path).expect("chemin connu"),
                "le second appel réécrit les mêmes octets : {path:?}"
            );
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « `WidgetRun` n'existe que sous `lymaille` » : `WidgetRun.ts` est écrit sous
    /// `dashboards,lymaille` ; sous `dashboards` seul il n'existe pas.
    #[test]
    fn scenario_widgetrun_nexiste_que_sous_lymaille() {
        let dir = scratch_dir("widgetrun");
        let written = export_typescript(&dir).expect("l'export réussit");
        let run = dir.join("WidgetRun.ts");
        if cfg!(feature = "lymaille") {
            assert!(
                written.contains(&run) && run.is_file(),
                "sous `dashboards,lymaille`, WidgetRun.ts est écrit : {written:?}"
            );
        } else {
            assert!(!run.exists(), "sous `dashboards` seul, WidgetRun.ts n'existe pas");
            assert!(
                !written.contains(&run),
                "sous `dashboards` seul, WidgetRun.ts n'est pas dans la liste"
            );
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Amendement 2026-12-26 (#156, `./routes.sdd`) : `RunRequest.ts`, `RunResponse.ts` et
    /// `RunError.ts` (la fermeture de l'import de `RunResponse`) sont écrits sous
    /// `dashboards,lymaille` ; sous `dashboards` seul ils n'existent pas.
    #[test]
    fn scenario_les_types_de_run_nexistent_que_sous_lymaille() {
        let dir = scratch_dir("run-types");
        let written = export_typescript(&dir).expect("l'export réussit");
        let attends = ["RunRequest.ts", "RunResponse.ts", "RunError.ts"];
        if cfg!(feature = "lymaille") {
            for name in attends {
                let path = dir.join(name);
                assert!(
                    written.contains(&path) && path.is_file(),
                    "sous `dashboards,lymaille`, {name} est écrit : {written:?}"
                );
            }
        } else {
            for name in attends {
                let path = dir.join(name);
                assert!(!path.exists(), "sous `dashboards` seul, {name} n'existe pas");
                assert!(
                    !written.contains(&path),
                    "sous `dashboards` seul, {name} n'est pas dans la liste"
                );
            }
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Amendement 2026-12-26 (issue #156, ./export.sdd) : `RunRequest.ts` écrit la forme à plat
    /// `{ dashboard: number, widget: string, refresh?: boolean, [param: string]: string | number | boolean | undefined }` — l'intersection
    /// produite par `flatten` (`{ … } & { … }`) refuse tout littéral sous `tsc --strict`.
    #[cfg(feature = "lymaille")]
    #[test]
    fn scenario_run_request_ecrit_sa_forme_a_plat() {
        let dir = scratch_dir("run-request-forme");
        let written = export_typescript(&dir).expect("l'export réussit");
        let path = dir.join("RunRequest.ts");
        assert!(
            written.contains(&path) && path.is_file(),
            "RunRequest.ts est écrit : {written:?}"
        );
        let text = std::fs::read_to_string(&path).expect("RunRequest.ts se relit");
        assert!(
            text.contains(
                "export type RunRequest = { dashboard: number, widget: string, refresh?: boolean, [param: string]: string | number | boolean | undefined };"
            ),
            "RunRequest est écrit en forme à plat, pas en intersection : {text}"
        );
        assert!(
            !text.contains('&'),
            "pas d'intersection dans la forme publiée : {text}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « un répertoire impossible rend une erreur typée » : `dir` est un fichier
    /// ordinaire, `ExportFailed` (`026`), sans chemin hors de `dir` dans le message.
    #[test]
    fn scenario_un_repertoire_impossible_rend_une_erreur_typee() {
        let path = scratch_dir("est-un-fichier");
        std::fs::write(&path, b"pas un repertoire").expect("le fichier-témoin s'écrit");
        let error = export_typescript(&path).expect_err("un fichier n'est pas un répertoire d'export");
        assert!(
            matches!(error, super::super::error::DashboardsError::ExportFailed),
            "l'échec d'entrée-sortie est `ExportFailed` : {error}"
        );
        assert_eq!(error.code(), "MRD-DASHBOARDS-026", "code de l'échec d'export");
        let shown = path.display().to_string();
        assert!(
            !error.to_string().contains(&shown),
            "le message ne cite aucun chemin hors de dir : {error}"
        );
        std::fs::remove_file(&path).expect("le fichier-témoin se nettoie");
    }
}
