# Domain Definition: Miryad Core

## Purpose

`miryad-core` est la bibliothèque Rust opinionated (axum + SeaORM) qui sert de socle à toutes les applications
`miryad` : une application consommatrice déclare ses entités et obtient authentification OIDC, autorisation, API REST
et MCP, publication OpenAPI, représentation intermédiaire pour le frontend, migrations et exécution de workflows, sans
réécrire ce socle. Publiée sur crates.io sous licence BSD-3-Clause ; l'API est instable avant `1.0`.

## Scope and Boundary

Le Domain couvre ce que la crate fournit **comme bibliothèque** à une application consommatrice.

Hors Domain : tout ce qui se déploie (Dockerfile, chart Helm, doc de déploiement CNPG ou Authentik) et la génération du
frontend (composants Vue, générateur TypeScript). Cela appartient au template `miryad` et à son propre roadmap.

Source : `roadmap@c62a184`, section « Hors périmètre » ; `arch@c62a184`, « Support frontend ».

## Source Aliases

Les documents `docs/architecture.md` et `docs/roadmap.md` ont été remplacés par cette bibliothèque DSD. Leurs
contenus d'origine restent consultables par Git :

- `arch@c62a184` : `git show c62a184:docs/architecture.md`
- `roadmap@c62a184` : `git show c62a184:docs/roadmap.md`

## Terminology

- **Application consommatrice** (ou app fille) : le binaire qui dépend de `miryad-core`, par exemple `vanyline`. Elle
  possède son `main()`, son routeur et son infrastructure.
- **Entité** : une table SeaORM que l'app déclare comme `MiryadResource` pour obtenir REST, MCP, IR et RBAC.
- **Principal** (`AuthPrincipal`) : l'identité authentifiée d'une requête, issue d'une session, d'un token API ou d'un
  JWT Bearer.
- **Surface** : une façon d'exposer les entités (REST, MCP).
- **Profil sans base** : la crate compilée sans la feature `db`.
- **Kind, DAG, run, `vars`** : voir `miryad-core/workflow`. Les `vars` sont les variables constantes d'un run.

## Business Objectives

- **BO-1:** Une application consommatrice n'écrit que ses entités et ses spécificités métier ; l'authentification,
  l'autorisation, les API et l'exécution de workflows sont fournis.
    - **Source:** `AGENTS.md`, section « Projet »

- **BO-2:** Une application qui n'a besoin que d'authentification et de publication d'API (par exemple une API écrite à
  la main qui relaie l'`id_token` à l'API server Kubernetes) peut utiliser la crate sans base de données.
    - **Source:** `arch@c62a184`, « Profil sans base de données »

## Domain Constraints

- **CON-1 - MUST:** La crate est une bibliothèque : elle ne gère jamais l'infrastructure qu'elle consomme (base,
  cluster Restate, homeserver Matrix, ingress) et n'impose pas la forme du déploiement.
    - **Source:** `roadmap@c62a184`, « Hors périmètre »

- **CON-2 - MUST NOT:** Le code de production n'utilise ni `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!`,
  `dbg!`, `println!`, ni indexation `[]` non gardée ; toute trace passe par `tracing`. La dette préexistante ne grossit
  pas et les fichiers touchés par une tâche n'ont aucun warning.
    - **Source:** `AGENTS.md`, « Harnais clippy » ; `SpecDD /tooling.sdd`

- **CON-3 - MUST:** Toute erreur interne à la crate porte un code unique `MRD-<DOMAINE>-NNN`. Un `DbErr` de passage
  n'est pas une erreur de la crate : il traverse nu jusqu'à la surface qui le traduit.
    - **Source:** `AGENTS.md`, « Conventions de code » ; `SpecDD /.specdd/bootstrap.project.md`

- **CON-4 - MUST:** Une capacité optionnelle vit derrière une feature Cargo. La batterie de tests et de clippy couvre
  chaque combinaison de features déclarée par `SpecDD /tooling.sdd`.
    - **Source:** `SpecDD /tooling.sdd`

- **CON-5 - MUST NOT:** Une migration committée n'est pas modifiée ; on ajoute la suivante. Exceptions datées dans
  `AGENTS.md` (2026-10-04 pour `m20260923_000001`, 2026-10-17 pour `m20261006_000001`, 2026-11-03 et 2026-11-05 pour `m20261104_000001`, 2026-11-04 pour
  `m20261103_000001`), valables tant qu'aucune production n'existe.
    - **Source:** `AGENTS.md`, « Conventions de code »

- **CON-6 - MUST:** Toute table interne est préfixée `miryad_` (`miryad_matrix_`, `miryad_workflow_` et `miryad_lymaille_` pour les
  features correspondantes), pour ne jamais collisionner avec le schéma de l'application.
    - **Source:** `arch@c62a184`, « Migrations », « Conventions transverses »

- **CON-7 - MUST:** Toute fonction qui doit pouvoir être appelée depuis une migration est générique sur
  `C: ConnectionTrait`, car une migration fournit un `SchemaManagerConnection` et non une `DatabaseConnection`.
    - **Source:** `arch@c62a184`, « Conventions transverses »

- **CON-8 - MUST NOT:** Aucun fichier de `src/` n'existe sans spec `.sdd` approuvée ; le code ne précède pas la spec.
    - **Source:** `SpecDD /.specdd/bootstrap.project.md`

## Domain Requirements

- **FR-1 - MUST:** Tout comportement qui touche `MiryadResource` est honoré à l'identique en REST et en MCP. Un écart de
  surface est une erreur de contrat, pas une dette. Les exemptions sont explicites (routes de compte, REST-only).
    - **Source:** `SpecDD /.specdd/bootstrap.project.md`, « Contrats transverses »
    - **Realized by:** SpecDD /src/rest/core.sdd, SpecDD /src/mcp/mod.sdd
    - **Verified by:** `AC-1`

- **NFR-1 - MUST:** Sans la feature `db`, `sea-orm` n'est pas dans le graphe de dépendances normales de la crate.
    - **Source:** `AGENTS.md`, « Commandes » ; `SpecDD /tooling.sdd`
    - **Verified by:** `AC-2`

## Domain Decisions

- **DEC-1 - GraphQL supprimé (2026-10-19)**
    - **Context:** prototype sans consommateur en production, avec une désynchronisation de clé de politique en
      fail-open, des hooks update et delete non pilotés par Seaography `2.0.0-rc.9`, et une dette coûteuse (carve-out
      clippy, feature `sea-orm/seaography`, dépendance figée en release candidate).
    - **Decision:** la surface applicative est REST et MCP.
    - **Consequences:** aucune mention de GraphQL ou de Seaography ne subsiste hors historique.
    - **Source:** `arch@c62a184`, « Décisions retirées »

- **DEC-2 - La 0.5.0 contient tout ce dont `vanyline` a besoin (2026-11-24)**
    - **Context:** `vanyline`, seul hôte actuel, dépend à la fois des tableaux de bord, des flux, de la recherche sémantique, des événements, des déclencheurs et des notifications pour avancer. Une découpe 0.5.0 / 0.6.0 a été proposée et écartée par le développeur principal.
    - **Decision:** la 0.5.0 réunit les cases déjà énumérées par `SpecDD /miryad-core.sdd` (tâche R) et les Solutions `dashboards`, `events`, `triggers`, `notifications`, `feeds` et `embedding`. La tâche R reste la dernière.
    - **Consequences:** la 0.5.0 est une très grosse version ; ordre de dépendance : `events` → `triggers` → `feeds` → `embedding` (et `notifications` après `events`) ; `dashboards` est indépendant. Les modules amont `prometheus` et `loki` (tâche L1) ne sont pas un besoin de `vanyline` : leur maintien dans la 0.5.0 est à confirmer.
    - **Source:** user instruction, 2026-11-24

- **DEC-3 - La 0.5.0 attend la mémoire et les skills des agents (2026-12-01, amende `DEC-2`)**
    - **Context:** les sessions interactives ne montent ni mémoire ni outil `skill` ; la Solution `memoire-semantique` était prévue hors de la 0.5.0.
    - **Decision:** `miryad-core/memoire-semantique` entre dans la 0.5.0, en deux lots avant la release.
    - **Alternatives:** après la 0.5.0.
    - **Consequences:** la release recule d'au moins deux lots.
    - **Source:** user instruction, 2026-12-01

- **DEC-4 - PostgreSQL est le seul moteur ; SQLite sort du produit et des tests (2026-12-04)**
    - **Context:** SQLite n'a jamais été une cible de production. Il est entré par les tests (`test_support::test_db`, base mémoire), proposé pour les simplifier et accepté alors ; à l'usage, il dessert le projet. Il a caché pendant un mois un bug de production sous PostgreSQL (garde d'activation des toolsets, `json = jsonb`, depuis ff4177e), et il fait dépendre au moins un test d'une propriété propre à SQLite (pool à une connexion, test du hub).
    - **Decision:** PostgreSQL est le seul moteur supporté. La production étant sous PostgreSQL, c'est sous PostgreSQL que le SQL se prouve. Partout où SQLite peut cacher un bug — dès que les moteurs diffèrent : types `json`/`jsonb`, vectorisation, `NOTIFY`, comportement du pool, SQL brut —, les tests passent à des mocks pour la logique et à PostgreSQL réel (banc local, job `banc-pg`, e2e en CI) pour le SQL. La migration est **progressive** (précision du 2026-12-04) : ces tests-là migrent maintenant ; ceux qui restent a priori valides sous SQLite, comme le CRUD portable de `MiryadResource` par SeaORM, peuvent rester jusqu'à ce qu'on les reprenne. SQLite sort du code de production (branches « hors PostgreSQL » des migrations, feature `sqlx-sqlite` des dépendances normales) quand plus aucun test n'en dépend. Ce retrait n'est pas tenu pour une rupture d'API : le support n'a jamais été voulu ni utilisé.
    - **Alternatives:** garder SQLite comme boucle locale et jouer toute la bibliothèque sur PostgreSQL en CI (écartée : la double cible reste, et la boucle locale continue de mentir) ; retrait en 0.6 comme rupture (écartée : il n'y a rien à rompre).
    - **Consequences:** une première vague, juste après le lot 7 et avant la tâche R, migre les tests des zones où les moteurs diffèrent (`OI-2`) ; le reste suit au fil des reprises. Aucun test neuf de ces zones ne s'appuie sur SQLite.
    - **Source:** user instruction, 2026-12-04

- **DEC-5 - Les enums de la crate sont exhaustifs ; pas de `#[non_exhaustive]` (2026-12-05)**
    - **Context:** dix-huit enums d'erreur publics (`*Error`, `*Failure` des Solutions `dashboards`, `events`, `triggers`, `notifications`, `feeds`, `embedding`, plus `McpError`, `MatrixError`, `StoreError`, `SystemOneError`, `LymailleError`, `ProviderError`) portent `#[non_exhaustive]`, posé pour qu'une variante ajoutée ne casse pas les `match` des hôtes (`mcp#DEC-4` pour `McpError`). Cela casse un principe de Rust : un hôte doit traiter chaque cas d'erreur, et une variante neuve doit l'y obliger à la compilation au lieu de tomber silencieusement dans un bras `_`.
    - **Decision:** aucun enum de la crate ne porte `#[non_exhaustive]`. Une variante ajoutée est une rupture assumée, groupée dans une version mineure (API instable avant `1.0`). Les dix-huit attributs existants sont retirés dans la 0.5.0, qui compte déjà des ruptures : on ne la paie qu'une fois. Remplace la partie « `McpError` devient `#[non_exhaustive]` » de `mcp#DEC-4` et la mention de `MatrixError` à l'`OI-7` (c) de `matrix`.
    - **Alternatives:** garder les attributs (écartée : principe) ; purger après la 0.5.0 (écartée : une rupture de plus le moment venu).
    - **Consequences:** hors périmètre : les structs (`HostCall`, `MatrixMessage`, où l'attribut interdit le littéral sans toucher l'exhaustivité d'un `match`) et les enums amont (`ColumnType`, `TableRef`, types de `lymaille`), qui imposent leurs bras `_` à la crate. Case P de `SpecDD /miryad-core.sdd`, avant la tâche R.
    - **Source:** user instruction, 2026-12-05

- **DEC-6 - La publication attend un E2E sur les profils des hôtes (2026-12-14)**
    - **Context:** la CI ne jouait ni Restate (32 tests `#[ignore]`) ni Matrix (homeserver réel), et `publish` ne vérifiait que le profil par défaut : une version pouvait sortir avec l'un ou l'autre cassé.
    - **Decision:** un E2E réutilisable, sur les profils `vanyline` et `monitoring-bot`, contre Restate, Palpo + MAS et PostgreSQL + `pgvector`, bloque la publication dès la 0.6.0. Il joue les tests existants ; il est lancé sur tag et à la demande. Le test de 40 minutes des bornes du handler est joué une fois, à part. Essai concluant le 2026-12-14 sur un runner GitHub : bot créé par `mas-cli` sans clic humain, Matrix 8/8, Restate 32/32.
    - **Alternatives:** à chaque push (écartée : trop long) ; scénarios imitant le parcours d'un hôte (différée, tant qu'aucun bug ne passe au travers) ; livrer ce banc aux hôtes (écartée, issue #136).
    - **Consequences:** publier prend environ 45 minutes ; `matrix_live` passe sur PostgreSQL (`DEC-4`).

## Solution Landscape

- `miryad-core/resource-model` : le trait `MiryadResource`, les migrations internes et les hooks CRUD.
- `miryad-core/auth` : authentification OIDC, session, Bearer JWT, tokens API, comptes de service.
- `miryad-core/access-control` : utilisateurs, groupes, synchronisation depuis l'IdP et RBAC.
- `miryad-core/rest-api` : REST générique, pagination, filtre, OpenAPI et Swagger UI.
- `miryad-core/mcp` : serveur MCP et rendu des sorties.
- `miryad-core/workflow` : moteur de workflow à DAG-donnée sur Restate.
- `miryad-core/systemone` : client System One et son kind de workflow.
- `miryad-core/matrix` : client Matrix de bot, chiffrement de bout en bout et son kind de workflow.
- `miryad-core/frontend` : IR du frontend et service statique.

- `miryad-core/lymaille` : hôte de la bibliothèque `lymaille` — modules LLM sur les ressources, pad de workflow,
  sous-agents. Ouverte le 2026-11-01, rien d'implémenté ; `lymaille` 0.1.0 publiée, lot 1 arbitré le 2026-11-02. La réserve de
  `miryad-core/workflow#OI-8` y est rattachée.
- `miryad-core/hooks-async` : hooks de ressource asynchrones avec connexion (ouverte le 2026-11-03, réalisée le 2026-11-11).
- `miryad-core/scripts-hote` : modules Rhai fournis par l'application hôte et exécution de script sans LLM (ouverte le 2026-11-03, réalisée le 2026-11-11).
- `miryad-core/embedding` : champ texte vectorisé d'une `MiryadResource` (colonne `pgvector`, réconciliation en tâche de fond, recherche k-NN sous la politique d'accès) — ouverte le 2026-11-24, décisions de stockage, déclaration, exécuteur et dégradation arbitrées, **rien de spécifié**.
- `miryad-core/feeds` : abonnements, entrées et état par utilisateur de flux Atom/RSS, récupération sous garde réseau, interrogation par step de workflow — ouverte le 2026-11-24, **conception en cours**, rien de spécifié.
- `miryad-core/dashboards` : backend générique de tableaux de bord déclaratifs (définition bornée, registre de types à schéma JSON, ressource par utilisateur, widget scripté et cache) — ouverte le 2026-11-24, **conception arbitrée, rien de spécifié** ; backend seul, aucun frontend.
- `miryad-core/events` : journal d'événements unique (boîte d'envoi transactionnelle, dispatcher durable) — ouverte le 2026-11-24, **conception en cours**, rien de spécifié.
- `miryad-core/triggers` : liaisons horaire ou événement vers un run de workflow, exactement un run par événement — ouverte le 2026-11-24, **conception en cours**.
- `miryad-core/notifications` : liste de notifications par utilisateur, audience fixée par l'émetteur, coupure par l'utilisateur, surfaces REST et MCP — ouverte le 2026-11-24, **conception arbitrée le 2026-11-27**.
- `miryad-core/memoire-semantique` : mémoire et outil `skill` dans les sessions des agents, puis leur recherche par le sens sur le service d'embedding — ouverte le 2026-11-23, **conception arbitrée le 2026-12-01**, rien de spécifié.
- `miryad-core/delegation-sessions` : délégation à des sous-agents, watchers, minuteurs et `todo` dans les sessions interactives `Work` (`lymaille` `agent-sessions/delegation` monté par l'hôte) — ouverte le 2026-12-06 à la demande de `vanyline`, dans la 0.5.0, **conception en cours** (Open Issues `OI-1` à `OI-5`), rien de spécifié.

Relations : `rest-api`, `mcp` et `frontend` consomment `resource-model` et `access-control` ; `auth` produit le principal
que `rest-api` et `mcp` consomment ; `systemone` et `matrix` fournissent des kinds à `workflow` ; `lymaille` (cible)
consomme `resource-model`, `access-control` et `auth`, et fournit moteur LLM et pad à `workflow` et au glue `matrix`. `hooks-async` amende `resource-model` ; `scripts-hote` étend `lymaille`.

## Acceptance Criteria

- **AC-1:** Pour chaque comportement de `MiryadResource` (RBAC, hooks, pagination, filtre), un `Scenario` existe côté
  REST et côté MCP, ou l'exemption est écrite.
- **AC-2:** Les trois commandes `cargo tree … -e normal -i sea-orm` de `AGENTS.md` n'impriment rien sur stdout.

## Legacy Roadmap References

Les anciennes références « roadmap N » encore présentes dans des lignes d'historique de specs se résolvent ainsi :

| Ancienne référence | Document actuel |
| --- | --- |
| roadmap 2a (OIDC, cookie) | `miryad-core/auth` |
| roadmap 2b (tokens API) | `miryad-core/auth` |
| roadmap 2c (comptes de service) | `miryad-core/auth` |
| roadmap 4b (OpenAPI) | `miryad-core/rest-api` |
| roadmap 7, 9 (moteur de workflow) | `miryad-core/workflow` |
| roadmap 7b (hooks CRUD) | `miryad-core/resource-model` |
| roadmap 8 (support frontend) | `miryad-core/frontend` |
| roadmap 10 (filtrage étendu) | `miryad-core/rest-api` |
| roadmap 11 (System One) | `miryad-core/systemone` |
| roadmap 12 (Matrix) | `miryad-core/matrix` |

## Open Issues

- **OI-1:** Une feature n'entre pas en spec sans arbitrage explicite. Le registre de ces arbitrages vit désormais dans
  les Open Issues et les `TBD` de chaque Solution, et non plus dans une page de roadmap unique. **TBD :** décider si une
  vue transverse des Open Issues est utile. Elle s'obtient aujourd'hui par `grep -rn "Open Issues" dsd/`.

- **OI-2:** Première vague de `DEC-4`, après le lot 7 et avant la tâche R : inventaire des tests sur SQLite des zones où les moteurs diffèrent (au moins `lymaille` interactif et stores, `embedding`, `events`, `feeds`, tout SQL brut), puis découpe en lots. Déjà relevé (2026-12-04) : `tests/events_dispatch.rs`, helper `block()` (un runtime neuf par appel, pool sqlx partagé) — `scenario_la_purge_respecte_la_retention_et_la_remise_a_tous` échoue parfois sous PostgreSQL (« Tokio context … being shutdown »), local seulement (la CI ne pose pas `MIRYAD_TEST_PG_URL` hors des courses `--ignored`). **Inventaire et forme arbitrés le 2026-12-05** : précédent `lymaille` (bascule PostgreSQL/SQLite par `MIRYAD_TEST_PG_URL`, helper commun `test_db` de `SpecDD /src/test_pg.sdd`, courses ajoutées au job `banc-pg`) ; liste et cases W1-W8 dans `SpecDD /src/test_pg.sdd`. Hors vague : les tests SQLite qui prouvent la branche « hors PostgreSQL » du code (partiront avec elle) et le CRUD portable.
