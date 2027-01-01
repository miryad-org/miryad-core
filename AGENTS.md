# AGENTS.md — miryad-core

Before working on this project, read `.specdd/bootstrap.md`, then `.specdd/bootstrap.project.md`.

Assume the role, rules, workflow and implementation constraints described in SpecDD. Treat the
SpecDD specs as source-adjacent development contracts, not optional documentation.

## Projet

Crate Rust **opinionated** (axum + SeaORM) publiée sur crates.io, moteur générique
derrière le template d'application `miryad`. Une application consommatrice déclare ses
entités via le trait @MiryadResource et obtient auth OIDC, RBAC/ownership, REST, MCP,
OpenAPI, IR frontend et migrations. Sans la feature `db` (absente de la combinaison `--no-default-features` ; le défaut
`static-frontend` + `db` l'inclut), la crate est un socle
d'authentification (OIDC, cookie, JWT Bearer) et de publication d'API sans entités ni comptes
locaux ; `sea-orm` n'est alors pas dans le graphe. Le moteur de workflow (Restate + step Rhai, feature `workflow`)
est livré ; ses évolutions sont arbitrées dans `dsd/miryad-core/workflow.md` (Open Issues). BSD-3-Clause, API instable avant `1.0`.

Le contexte durable vit ici et n'est pas à re-déduire du code :

- `miryad-core.sdd` : spec racine — périmètre, frontières, interdits de la crate, checklist de
  production des specs
- `src/**/*.sdd` : le **contrat** d'un fichier source — une spec par fichier de `src/`, même
  basename dans le même répertoire (`src/auth/oidc.rs` ↔ `src/auth/oidc.sdd`)
- `tooling.sdd` : le harnais clippy/rustfmt/lints et sa batterie de vérification
- `.github/workflows/workflows.sdd` : ce que la CI doit prouver
- `dsd/` : la bibliothèque DSD (plugin SpecDD) — un Domain `dsd/miryad-core.md` et une Solution par surface
  dans `dsd/miryad-core/*.md`. Elle porte le *pourquoi* : exigences tracées, décisions (`DEC-`), pièges constatés
  dans le source des dépendances amont, et le reste à arbitrer (Open Issues, `TBD`) — une feature n'entre pas en
  spec sans arbitrage

## Flux de travail : SpecDD + test-first (TTD)

`Spec approuvée → tests depuis les Scenario (rouges) → implémentation minimale → validation → [x]`

- **Aucun fichier de `src/` sans spec approuvée par Sébastien.** Le code ne précède jamais la spec.
- Une spec décrit **tout** le comportement observable de son fichier (`Exposes`, `Accepts`,
  `Returns`, `Raises`, `Handles`, `Must`, `Must not`, `Scenario`) — une description partielle
  n'est pas une spec.
- Les `Scenario` sont la matière première des tests : l'agent `implementer` les convertit d'abord
  en tests qui échouent, puis écrit le minimum de code de production qui les fait passer.
- Aucune tâche `Tasks` ne passe à `[x]` sans synthèse `validator` au vert.
- Le détail du flux, la règle de regroupement de fichiers et les contrats transverses
  (`MRD-*`, `tracing`, gating de features, parité REST/MCP) sont dans
  `.specdd/bootstrap.project.md`.

## Agents (`.opencode/agents/`)

| Agent | Mode | Rôle |
|---|---|---|
| `spec-dd` | primary | Rédige les specs avec Sébastien et orchestre les sous-agents. Ne code jamais. |
| `spec-reverse` | subagent | Reverse-engineering : produit la spec la plus complète possible d'un fichier existant, sans jamais toucher le code. |
| `implementer` | subagent | Réalise une spec précise : tests d'abord depuis les `Scenario`, puis implémentation minimale dans `Owns`/`Can modify`. |
| `implementer-primary` | primary | Variante lançable par `opencode run --agent` de `implementer` : mêmes règles, mais ne commite jamais et ne touche pas aux `.sdd` (exécution non interactive par un modèle local). |
| `validator` | subagent | Lecture seule : confronte spec ↔ code ↔ tests, lance la batterie, produit une synthèse d'écarts. |

## Harnais clippy

La table `[lints]` de `Cargo.toml` porte le harnais (contractualisé par `tooling.sdd`) :
`unsafe_code` interdit, `missing_docs` warn, `pedantic` et `cargo` en `deny`, famille stricte en
`deny` (`unwrap_used`, `expect_used`, `panic`, `unreachable`, `dbg_macro`, `todo`,
`unimplemented`, `print_stdout`, `print_stderr`, `arithmetic_side_effects`, `indexing_slicing`,
`unwrap_in_result`, `panic_in_result_fn`). Seul `multiple_crate_versions` est `allow`
(doublons imposés par les dépendances amont).

En production : aucun `unwrap` / `expect` / `panic!` / `todo!` / `unimplemented!` / `dbg!` /
`println!` ; pas d'indexation `[]` non gardée. La dette préexistante est tracée dans
`tooling.sdd` : elle ne doit pas grossir, et **zéro warning sur les fichiers touchés par une
tâche**. La purge se fait module par module, avec Sébastien.

## Commandes

La batterie (définie par `tooling.sdd`, amendement « 2026-11-27 (profils supportés) », reprise
par `validator`) teste **cinq profils**, chacun en `cargo test` et en
`cargo clippy --all-targets -- -D warnings` : `socle` (`--no-default-features`), `defaut` (sans
option), `vanyline` (`--no-default-features --features swagger-ui,workflow,mcp,lymaille,matrix,dashboards,events,triggers,notifications,feeds,embedding,lymaille-feeds`)
`monitoring-bot` (`--no-default-features --features static-frontend,db,workflow,mcp,matrix,prometheus,loki,diag`) et `complet` (`--all-features`). Les autres combinaisons ne sont plus testées ; chaque feature
reste **compilée et lintée seule**, bibliothèque seule et donc sans features de
dev-dependencies : `cargo hack --each-feature clippy -- -D warnings`. Sont conservés :
`cargo fmt --check`, tous les contrôles `cargo tree` en vigueur et `specdd lint`.
**Politique de batterie par lot (amendée le 2026-11-27)** : pendant un lot, à la clôture d'une
case, `cargo fmt --check`, tests et clippy sur `complet`, `defaut` et tout autre profil que les
fichiers touchés font compiler différemment, plus `cargo clippy --no-default-features --features <f> -- -D warnings`
sur chaque feature touchée ; la batterie **complète** (cinq profils, passe `cargo hack`,
`cargo tree`, `specdd lint`) est exigée à la clôture d'un lot par `validator`, avant la tâche R de
`miryad-core.sdd`, et par la CI. La CI n'est pas concernée par cette politique : elle exécute
toujours la batterie complète.

La batterie complète :

```bash
# tests — cinq profils
cargo test --no-default-features          # socle
cargo test                               # defaut
cargo test --no-default-features --features swagger-ui,workflow,mcp,lymaille,matrix,dashboards,events,triggers,notifications,feeds,embedding,lymaille-feeds   # vanyline
cargo test --no-default-features --features static-frontend,db,workflow,mcp,matrix,prometheus,loki,diag   # monitoring-bot
cargo test --all-features                # complet
# clippy — cinq profils
cargo clippy --no-default-features --all-targets -- -D warnings                 # socle
cargo clippy --all-targets -- -D warnings                                        # defaut
cargo clippy --no-default-features --features swagger-ui,workflow,mcp,lymaille,matrix,dashboards,events,triggers,notifications,feeds,embedding,lymaille-feeds --all-targets -- -D warnings   # vanyline
cargo clippy --no-default-features --features static-frontend,db,workflow,mcp,matrix,prometheus,loki,diag --all-targets -- -D warnings   # monitoring-bot
cargo clippy --all-features --all-targets -- -D warnings                         # complet
# chaque feature seule, bibliothèque seule (sans features de dev-dependencies)
cargo hack --each-feature clippy -- -D warnings
cargo fmt --check
cargo tree --no-default-features -e normal -i sea-orm
cargo tree --no-default-features --features swagger-ui -e normal -i sea-orm
cargo tree --no-default-features --features static-frontend,swagger-ui -e normal -i sea-orm
cargo tree --no-default-features -e normal -i lymaille
cargo tree --no-default-features --features lymaille -e normal -i sea-orm
cargo tree --no-default-features -e normal -i ts-rs
cargo tree --no-default-features --features lymaille -e normal -i sqlx-postgres
cargo tree --no-default-features --features lymaille-pg -e normal -i sqlx-postgres
cargo tree --no-default-features -e normal -i jsonschema
cargo tree --no-default-features --features mcp -e normal -i jsonschema
cargo tree --no-default-features --features events -e normal -i sqlx-postgres
cargo tree --no-default-features --features embedding -e normal -i sqlx-postgres
cargo tree --no-default-features --features dashboards -e normal -i ts-rs
cargo tree --no-default-features -e normal -i feed-rs
cargo tree --no-default-features --features feeds -e normal -i feed-rs
cargo tree --no-default-features --features lymaille -e normal -i feed-rs
cargo tree --no-default-features --features lymaille-feeds -e normal -i feed-rs
cargo tree --no-default-features --features lymaille -e features -i vynil-core
cargo tree --no-default-features --features lymaille,prometheus -e features -i miryad-connectors
cargo tree --no-default-features --features lymaille,loki -e features -i miryad-connectors
cargo tree --no-default-features --features lymaille,diag -e features -i vynil-core
cargo tree --no-default-features --features prometheus -e normal -i lymaille
cargo tree --no-default-features --features loki -e normal -i lymaille
cargo tree --no-default-features --features diag -e normal -i lymaille
npx specdd lint
```

Les cinq profils et la passe `cargo hack` sont ceux de `tooling.sdd` (amendement « 2026-11-27
(profils supportés) », qui prévaut sur les listes et décomptes des amendements 2026-10-19
(`db`), 2026-11-02 (`lymaille`), 2026-11-06 (`lymaille,matrix`), 2026-11-14 (`lymaille-pg`) et
2026-11-24 (six features `events`, `triggers`, `notifications`, `feeds`, `embedding`,
`dashboards`)). Les profils `vanyline` et `monitoring-bot` suivent les features que ces hôtes activent ou doivent activer (amendement du 2026-12-14 pour `monitoring-bot`) ; le
changer est un amendement de `tooling.sdd`. Les trois `cargo tree … -e normal -i sea-orm` prouvent que `sea-orm` n'est plus dans
le graphe sans `db` : sans `db` leur sortie standard doit être vide (cargo imprime « nothing to
print » et rend 0) ; une ligne `sea-orm v…` en sortie fait échouer la vérification. Deux contrôles de plus pour `lymaille` : `cargo tree --no-default-features -e normal -i lymaille` doit rendre une **sortie stdout vide** — selon la version de cargo, soit « nothing to print » (rc 0), soit une erreur « did not match any packages » (rc≠0) puisque le paquet est alors absent du graphe : le test est la stdout vide, pas le code de sortie (mesuré cargo 1.99, 2026-11-04) — et `cargo tree --no-default-features --features lymaille -e normal -i sea-orm` doit imprimer une ligne (la feature implique `db`). Même convention pour `ts-rs` (amendement DEC-27/DEC-30 du 2026-11-04) : `cargo tree --no-default-features -e normal -i ts-rs` doit rendre une **sortie stdout vide** — selon la version de cargo, soit « nothing to print » (rc 0), soit une erreur « did not match any packages » (rc≠0) puisque le paquet est alors absent du graphe : le test est la stdout vide, pas le code de sortie — la dépendance n'existe que sous `lymaille` ou `dashboards` (amendement 2026-11-24 : `dashboards = ["db", "dep:jsonschema", "dep:ts-rs"]` ; `mcp` ne l'active pas).

Même convention pour `sqlx-postgres` (amendement du 2026-11-14, feature `lymaille-pg`) : `cargo tree --no-default-features --features lymaille -e normal -i sqlx-postgres` doit rendre une **sortie stdout vide** (le test est la stdout vide, pas le code de sortie) ; `cargo tree --no-default-features --features lymaille-pg -e normal -i sqlx-postgres` doit imprimer une ligne.

Même convention pour `jsonschema` (amendement du 2026-11-16, feature `mcp`, issue #86, DSD `mcp#DEC-3`) : `cargo tree --no-default-features -e normal -i jsonschema` doit rendre une **sortie stdout vide** (le test est la stdout vide, pas le code de sortie) ; `cargo tree --no-default-features --features mcp -e normal -i jsonschema` doit imprimer une ligne. Sous `lymaille` la crate est présente par le graphe de `lymaille`, sans rapport avec ce contrôle. Le contrôle sans feature reste vide sous l'amendement 2026-11-24 : parmi les six features neuves, seule `dashboards` ajoute `jsonschema` au graphe (`dep:jsonschema`), jamais en l'absence de toute feature.

Même convention encore pour les non-fuites des six features neuves (amendement 2026-11-24, DSD `miryad-core` `DEC-2`) : `cargo tree --no-default-features --features events -e normal -i sqlx-postgres` doit rendre une **sortie stdout vide** (`sqlx-postgres` n'entre dans le graphe que par `embedding`, jamais par la chaîne `events`/`triggers`/`notifications`/`feeds`) ; `cargo tree --no-default-features --features embedding -e normal -i sqlx-postgres` doit imprimer une ligne (`embedding` porte `sea-orm/sqlx-postgres`) ; `cargo tree --no-default-features --features dashboards -e normal -i ts-rs` doit imprimer une ligne (`dashboards` porte `dep:ts-rs`).

Même convention pour `feed-rs` (amendement 2026-11-27 `feeds` de `tooling.sdd`, DSD `miryad-core/feeds` `DEC-8`) : `cargo tree --no-default-features -e normal -i feed-rs` doit rendre une **sortie stdout vide** (le test est la stdout vide, pas le code de sortie) — la crate n'entre dans le graphe que par la feature `feeds` (`feeds = ["triggers", "dep:feed-rs", "dep:ipnet", "tokio/net"]`, livrée par la case F1 de `src/feeds/error.sdd`) ; `cargo tree --no-default-features --features feeds -e normal -i feed-rs` doit imprimer une ligne.

Même convention pour les relais amont de `lymaille` (amendement 2026-12-06 de `tooling.sdd`, DSD `lymaille` `DEC-33`, `DEC-34`) : `cargo tree --no-default-features --features lymaille -e normal -i feed-rs` doit rendre une **sortie stdout vide** et `cargo tree --no-default-features --features lymaille-feeds -e normal -i feed-rs` doit imprimer une ligne (`feed-rs` n'entre que par `feeds` ou `lymaille-feeds`) . Amendement 2026-12-16 (`lymaille#DEC-38`) : `prometheus`, `loki` et `diag` n'ayant pas de crate témoin propre, le contrôle porte sur les features résolues de `vynil-core` : `cargo tree --no-default-features --features lymaille -e features -i vynil-core` ne liste ni `feature "prometheus"`, ni `feature "loki"`, ni `feature "diag"`, et la même commande avec `--features lymaille,<f>` liste `feature "<f>"` (pour `prometheus` et `loki`, la crate inspectée est `miryad-connectors` depuis 0.14.0) ; `cargo tree --no-default-features --features <f> -e normal -i lymaille` rend une sortie stdout vide (`<f>` seule n'active pas `lymaille`). Le profil `vanyline` ajoute `lymaille-feeds` (amendement du profil du 2026-12-06 : l'hôte requiert le relais `feeds`).

Le harnais doit tourner sur **les cinq profils comme sur la passe `cargo hack`** : des lints
`pedantic` (`must_use_candidate`, `missing_errors_doc`) dépendent du graphe de features et peuvent
ne se déclencher que sur l'un d'eux. Les `deny` de `[lints]` font déjà échouer clippy sans `-D
warnings` ; le `-D warnings` n'est là que pour les avertissements hors harnais.

Outils SpecDD disponibles via `npx specdd` (`lint`, `resolve`, `inspect`) — `specdd lint` valide
la syntaxe `.sdd`, `specdd resolve <cible>` vérifie la chaîne de specs avant de travailler.

## Conventions de code

- `tracing` pour toute trace ; jamais `println!` / `eprintln!` / `dbg!`.
- Erreurs internes à la crate : code unique `MRD-<DOMAINE>-NNN`. @HookError reste une erreur
  applicative de l'application consommatrice, sans code `MRD-*`.
- Une tâche = un périmètre de fichiers limité, défini par le `Owns`/`Can modify` de la spec.
- Modification d'une migration committée interdite : on ajoute la migration suivante.
  Exception actée le 2026-10-04 (aucune production à ce jour) : `m20260923_000001` est modifiée en
  place pour #28 ; la règle reprend dès la première mise en production.
  Exception actée le 2026-10-17 (feature `matrix` jamais déployée) : `m20261006_000001` est modifiée en
  place (`payload` sur `tracked_users`, table `rooms_pending_key_bundle`) ; même clause de sortie.
  Exception actée le 2026-11-03 (feature `lymaille` jamais déployée) : `m20261104_000001` est modifiée en
  place (nature, agent par défaut et agents autorisés sur la table des types de contexte, DSD `lymaille#DEC-28`) ; même
  clause de sortie.
  Exception actée le 2026-11-04 (feature `lymaille` jamais déployée) : `m20261103_000001` est modifiée en
  place (ne crée plus `context_types` ni `contexts`, remplacées par les tables du lot 2 — chaîne `down` cohérente, DSD
  `lymaille#DEC-20`) ; même clause de sortie.
  Exception actée le 2026-11-05 (feature `lymaille` jamais déployée) : `m20261104_000001` est modifiée en
  place une seconde fois (colonne `context_type` sur les deux tables de contextes, arbitrage `DEC-28` du 2026-11-05) ; la colonne
  `context` de `sessions` est ajoutée par le lot 2 lui-même (`ALTER TABLE`), pas par retouche de `m20261103_000001` ; même clause de sortie.
  Exception actée le 2026-11-05 (feature `lymaille` jamais déployée) : `m20261104_000001` est modifiée en
  place une troisième fois (retrait des colonnes `kind` et `default_agent` de la table des types de contexte, portées par le `ContextType` de `lymaille` 0.2.0 ; DSD `lymaille#DEC-28` révisé) ; même clause de sortie.
  Exception actée le 2026-11-11 (feature `lymaille` jamais déployée) : `m20261104_000001` est modifiée en
  place une quatrième fois (colonne `script_grants` sur `catalog_context_types`, DSD `scripts-hote#DEC-2`) ; même clause de sortie.
  Exception actée le 2026-11-26 (0.5.0 non publiée) : `m20261124_000002` est modifiée en place (suivi des essais sur
  `miryad_event_deliveries`, DSD `events#DEC-3` ; colonne `dedup_key` unique sur `miryad_events`, `events#FR-8`) ; même clause
  de sortie.
  Ratifié le 2026-11-26 : aligner le seul test inline d'ordre d'enregistrement de `m20260930_000001` quand une migration
  est ajoutée en fin de liste (précédents `matrix`, `lymaille`, `dashboards`, `events`, `triggers`) n'est pas une
  modification de la migration ; `up` et `down` restent intouchables.

## Git

- Pas de `Co-Authored-By` dans les messages de commit.
- Spec, code et tests dans la même modification ; tâche `[x]` seulement après vérification verte.
- `git push` uniquement sur demande explicite de Sébastien — il n'est jamais une étape de clôture.

## Doc détaillée

- `.specdd/bootstrap.project.md` — le flux, la règle une-spec-par-fichier, les contrats transverses
- `dsd/miryad-core.md` — le Domain : périmètre, contraintes, paysage des Solutions, correspondance avec l'ancienne
  numérotation de la roadmap
- `dsd/miryad-core/*.md` — une Solution par surface : exigences, décisions, pièges, critères d'acceptation, Open Issues
- `.specdd/plugins/**/dsd/plugin.md` — les règles DSD (lire avant d'éditer `dsd/`)
