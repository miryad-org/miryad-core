# Solution Design: Tableaux de bord (backend)

## Objective

Fournir à une application hôte le backend générique d'un tableau de bord déclaratif : modèle borné et validé d'une définition, registre de types de widget, stockage par utilisateur avec résolution défaut/personnalisation, et service de widget scripté (exécution sous l'identité du spectateur, états, cache). Le rendu n'en fait pas partie.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception arbitrée sur le périmètre, l'écran, la table et la validation ; **rien n'est spécifié ni implémenté**. Reprise du noyau isolé par l'application `vanyline` (son `app/dashboards#CON-5`).
- Couvre : le contrat d'une définition et d'une sortie de widget, le registre, la ressource `dashboards` et sa résolution, le service de widget scripté et son cache (mécanisme).
- **Non-goal :** tout rendu ou composant frontend, y compris un paquet npm ; la crate reste strictement backend (`miryad-core/frontend`, décision du développeur principal du 2026-11-24 : un pendant frontend ouvrirait toutes les features à couvrir).
- **Non-goal :** les widgets de domaine (projets, sandboxes, workflows, runs, santé du code, chat), le contenu des tableaux par défaut, la route HTTP de résolution, la production d'un tableau éphémère par un LLM et son transport (`DEC-4`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-2`, `CON-3`, `CON-4` (feature `dashboards`), `CON-6` (`miryad_dashboards`), `CON-7`, `FR-1` (parité REST/MCP) ; `miryad-core/scripts-hote#FR-4`, `FR-5`, `FR-7` (exécution de script) ; `miryad-core/lymaille#FR-4`.

## Current State and Target State

- **État :** aucune notion de tableau de bord dans la crate ; `scripts-hote` excluait explicitement les widgets (non-goal du 2026-11-03) et tout cache (`OI-4`). `vanyline` porte aujourd'hui le noyau (`app/src/dashboards/{model,registry,resolve}.rs`, `app/src/widgets/{output,run,runtime,cache,model}.rs`, environ 3 500 lignes) et en a isolé la frontière (`app/dashboards#CON-5`).
  Source : brief de reprise du 2026-11-24 et lecture de `app/dashboards` (DSD) le même jour ; le **code** n'a pas été relu : à confirmer à la spec.
- **Cible :** feature `dashboards` (implique `db`, `jsonschema`, hors `default`) ; le widget `scripted` n'existe que sous `lymaille` (`cfg`, pas de sous-feature). Table `miryad_dashboards`.

## Functional Requirements

- **FR-1 - MUST:** Une définition est `{screen, kind, title, layout, widgets[]}` ; `kind` ∈ `default`, `custom`, `complementary`, `ephemeral` ; un widget est `{id, type, config, x, y, w, h}` sur une grille dont le nombre de colonnes est fixe par la crate (12). `screen` est une chaîne **opaque** construite par l'hôte (`DEC-1`). Une définition est bornée à l'écriture : 24 widgets et 64 Kio sérialisée par défaut, bornes réglables par l'hôte au montage ; coordonnées entières dans la grille, identifiants de widget uniques. Une définition invalide est refusée par une erreur `MRD-DASHBOARDS-*`, jamais corrigée en silence.
    - **Source:** `app/dashboards#FR-1`, `FR-3` (vanyline) ; user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** **L'hôte définit ses propres types de widget** : un type est enregistré par l'hôte au montage avec son nom, un **schéma JSON** de `config`, un indicateur `scriptable` (le type peut être produit par la sortie d'un script, `FR-7`), un contrôle Rust optionnel pour ce qu'un schéma JSON ne dit pas (par exemple l'ordre des points d'une série, `DEC-3`) et, éventuellement, un validateur de contexte (les « besoins » du type, `DEC-1`). La crate ne connaît aucun type d'hôte, et n'a pas besoin d'être modifiée pour en ajouter un ; seul le rendu, hors crate, doit le reconnaître. Les six types génériques — `bar`, `pie`, `timeseries`, `markdown`, `mermaid`, `scripted` — sont livrés par la crate avec leurs schémas ; un nom réservé ou déjà pris fait échouer l'enregistrement au démarrage. La config est validée à l'écriture contre le schéma du type.
    - **Source:** user instruction, 2026-11-24 (schéma JSON par type) ; précédent `miryad-core/scripts-hote#FR-1` (registre)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** `kind: default` n'est jamais stocké : l'hôte fournit les tableaux par défaut par un trait (`screen` → définition, versionnés dans son code). Les tableaux `custom` et `complementary` sont des lignes de `miryad_dashboards`. Un tableau `ephemeral` n'est jamais stocké : la crate n'offre que la fonction de validation de `FR-1`, qui **refuse** en plus tout widget `scripted` (un script agit sous tous les droits de son spectateur : il ne peut pas venir d'un contenu produit par un LLM sans passer par une définition écrite par l'utilisateur ou son agent de configuration).
    - **Source:** `app/dashboards#DEC-2`, `FR-9` (vanyline) ; user instruction, 2026-11-24
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** La résolution rend, pour un `screen` et un utilisateur, le **tableau effectif** et son origine : la personnalisation de l'utilisateur si elle existe, sinon le défaut fourni par l'hôte ; rendre les défauts supprime la personnalisation. Un écran sans défaut est une erreur typée.
    - **Source:** `app/dashboards#FR-2` (vanyline)
    - **Verified by:** `AC-3`

- **FR-5 - MUST:** `dashboards` est une `MiryadResource` d'un propriétaire, lecture et écriture `OwnerOnly`, exposée à l'identique en REST et en MCP (`miryad-core#FR-1`) ; l'hôte garde la route de résolution (la crate offre la fonction). Colonnes : propriétaire, `screen`, `kind`, titre, définition JSON. Le hook de validation de `FR-1` et `FR-2` s'exécute à chaque écriture, y compris par le module `resources` de `lymaille`.
    - **Source:** user instruction, 2026-11-24 (table `miryad_dashboards`, OwnerOnly) ; `app/dashboards#DEC-3`
    - **Verified by:** `AC-4`

- **FR-6 - MUST:** La crate offre la suppression des tableaux d'un `screen` (tous propriétaires) : la cascade « supprimer un projet supprime ses tableaux » est un appel de l'hôte, la crate ne pose aucune clé étrangère vers une table d'application.
    - **Source:** user instruction, 2026-11-24 (limite de la table de la crate)
    - **Verified by:** `AC-5`

- **FR-7 - MUST:** Sous `lymaille`, un service de widget scripté désigne un widget par (tableau, identifiant de widget), **relit le script dans la définition stockée** du spectateur (jamais fourni par l'appelant), l'exécute par `ScriptRunner::run_cancellable` sous l'identité du **spectateur** (`miryad-core/scripts-hote#FR-5`) dans le contexte que l'hôte résout depuis le `screen` (`DEC-1`), valide la sortie `{type, config}` contre le schéma du type (le type produit doit être déclaré `scriptable` à l'enregistrement : au départ `bar`, `pie`, `timeseries` côté crate, plus tout type d'hôte qui le déclare) et rend un résultat prêt (sortie, ancienneté, durée du dernier calcul, `cached`) ou une erreur (`FR-11`) ; l'état « en cours » est celui d'un appel en attente, que l'appelant interrompt par le jeton d'annulation. L'interruption par l'utilisateur passe par le jeton d'annulation et ne laisse ni résultat partiel ni entrée de cache. Le schéma de `config` du type `scripted` est `{script, ttl_secs?}` (`script` non vide, `ttl_secs` entier positif ou nul).
    - **Source:** `app/widgets#FR-*`, `DEC-1`, `DEC-2`, `DEC-6` (vanyline) ; `miryad-core/scripts-hote#FR-4`
    - **Verified by:** `AC-6`

- **FR-8 - MUST:** Le résultat d'un widget scripté est mémoïsé par un cache derrière un trait de la crate, clé (utilisateur, tableau, widget) : un résultat ne passe jamais d'un spectateur à un autre. La durée de vie est `config.ttl_secs` (défaut 1 heure, `0` désactive) ; modifier le script invalide l'entrée ; une exécution déjà en cours pour la même clé est partagée, pas doublée ; une exécution interrompue ne laisse aucune entrée. La crate fournit une implémentation en mémoire mono-réplique et une horloge injectable ; la **politique** (valeur du défaut, plafonds) reste à l'hôte. Un dépassement de plafond est une erreur typée, jamais une troncature silencieuse (`miryad-core/scripts-hote#FR-7`).
    - **Source:** user instruction, 2026-11-24 (cache = trait + implémentation mémoire) ; amende `miryad-core/scripts-hote#OI-4`
    - **Verified by:** `AC-7`

- **FR-11 - MUST:** Une erreur du service de widget (syntaxe, exécution, outil MCP, plafond, sortie invalide, droits) est rendue sous une forme structurée : identifiant `MRD-DASHBOARDS-NNN`, message borné, **sans contenu interne, source de script ni jeton**. Elle n'empêche pas le rendu des autres widgets (propriété de la forme : une erreur par widget, jamais une erreur de tableau).
    - **Source:** `app/widgets#FR-7` (vanyline)
    - **Verified by:** `AC-6`

- **FR-9 - MUST:** Le contrat du type `timeseries` borne par défaut 20 séries, 2 000 points par série, 50 repères ; ces bornes sont réglables par l'hôte.
    - **Source:** `app/widgets#DEC-7` (vanyline, « à valider ») ; **TBD** : validation par le second consommateur (`OI-3`)
    - **Verified by:** `AC-6`

- **FR-10 - MUST:** Les types de la définition, de la résolution et de la sortie d'un widget sont exportés en TypeScript par une fonction `export_typescript(dir)` que l'hôte appelle (même mécanisme que `lymaille`, `interactive/event.sdd`, #72) : la crate ne commite ni ne publie aucun fichier `.ts`, l'hôte versionne le résultat et vérifie sa fraîcheur dans sa propre CI.
    - **Source:** brief de reprise (Q7) ; précédent `lymaille` (`export_typescript`)
    - **Verified by:** `AC-8`

## Non-Functional Requirements

- **NFR-1 - MUST:** Sans la feature `dashboards`, ni `jsonschema` ni les types de tableaux n'entrent dans le graphe de dépendances normales ; `cargo tree -i` de non-fuite dans `tooling.sdd` (pour `jsonschema`, la combinaison `mcp` le contient déjà : le contrôle de `dashboards` se fait hors `mcp`).
    - **Source:** `miryad-core#CON-4`
    - **Verified by:** `AC-9`

## Design Decisions

- **DEC-1 - Clé d'écran opaque et validateur d'hôte** (2026-11-24)
    - **Context:** le contexte d'écran est typé domaine chez `vanyline` (`home`, `project`, `sandbox`) ; le généraliser en table nommée impose un format et une clé canonique à tout hôte.
    - **Decision:** la crate ne connaît qu'une chaîne `screen` construite par l'hôte ; les défauts viennent d'un trait de l'hôte ; les « besoins » d'un type de widget sont vérifiés par un validateur de l'hôte à l'écriture.
    - **Consequences:** la crate n'a aucune notion de projet ni de sandbox ; le validateur et un résolveur `screen` → contexte de script (identité du contexte `lymaille`, droits `script_grants`) sont les seuls points où le domaine entre.
    - **Source:** user instruction, 2026-11-24

- **DEC-2 - Table de la crate, cascade par l'hôte** (2026-11-24)
    - **Decision:** `miryad_dashboards` est livrée par la crate (`miryad-core#CON-6`) ; l'hôte appelle `FR-6` à la suppression d'un projet.
    - **Consequences:** `vanyline` n'a aucune base de production : son entité `dashboards` et sa migration disparaissent au bump.
    - **Source:** user instruction, 2026-11-24

- **DEC-3 - Validation par schéma JSON, complétée d'un contrôle Rust optionnel** (2026-11-24)
    - **Context:** les types d'hôte sont enregistrés à l'exécution : une validation Rust par type est impossible pour eux et ne publie aucun schéma pour l'agent de configuration ni pour OpenAPI.
    - **Decision:** un schéma JSON par type, validé par `jsonschema`, plus un contrôle Rust optionnel par type pour les règles qu'un schéma n'exprime pas : `timeseries` exige des temps strictement croissants et des bornes de comptage réglables (`FR-9`). `app/widgets/output.sdd` de `vanyline` avait choisi la validation Rust seule pour ses types intégrés (2026-11-13) ; les types d'hôte rendent le schéma nécessaire, le contrôle Rust reste pour les cas fins. Solde `app/widgets#OI-7`.
    - **Consequences:** `dashboards` implique `jsonschema` ; le contrôle Rust est une fonction fournie à l'enregistrement du type.
    - **Source:** user instruction, 2026-11-24

- **DEC-5 - Configuration par cellule de processus** (2026-11-24)
    - **Context:** les hooks de `MiryadResource` sont des fonctions associées sans état, et la règle des orphelins interdit à l'hôte de fournir son propre `impl` pour une entité de la crate ; la crate a déjà tranché ce cas pour `workflow` (`configure_policy`, `OnceLock`).
    - **Decision:** l'hôte appelle `dashboards::configure(config)` une fois au démarrage : registre des types, trait des défauts, bornes, limites de `timeseries`. Un second appel est une erreur ; une validation avant `configure` est une erreur typée, jamais un défaut implicite. Les fonctions de validation et de résolution lisent cette cellule.
    - **Consequences:** une cellule par processus ; les tests qui la configurent s'isolent dans un processus dédié, comme ceux de `configure_policy`.
    - **Source:** `miryad-core/workflow#DEC-*` (`configure_policy`) ; user instruction, 2026-11-24 (précédent suivi)

- **DEC-4 - Frontière avec l'hôte** (2026-11-24)
    - **Decision:** restent à l'hôte : les `script_grants` des types de contexte et les modules d'hôte (`scripts-hote`), le registre des ressources visibles aux scripts, le jeton `forward` des serveurs MCP, la politique du cache (durée, plafonds), les widgets d'action, les widgets et défauts de domaine, la route de résolution, et la production et le transport d'un tableau éphémère (la crate n'offre que la validation).
    - **Source:** brief de reprise, Q8 et Q9 ; user instruction, 2026-11-24 (frontière confirmée par le périmètre backend seul)

- **DEC-7 - Routes optionnelles de résolution et d'exécution** (2026-12-26 ; issue #156 ; amende `DEC-4` pour les routes seulement)
    - **Decision:** la crate offre deux routes que l'hôte monte s'il le veut ; la traduction requête → `screen` et le contexte d'un widget passent par un
      crochet de l'hôte, qui porte le contrôle d'accès à ses objets. Contenu des défauts, types de domaine et droits restent à l'hôte.
    - **Alternatives:** élargir `ScreenContext` avec l'appelant et la requête (écarté : casse le trait, et le service sert aussi hors HTTP).
    - **Source:** issue #156 ; user instruction, 2026-12-26

- **DEC-6 - Contrôle d'écriture de l'hôte sur l'écran, avec l'identité** (2026-12-13 ; issue #115)
    - **Context:** `with_context_check` reçoit `(screen, config)` : il ignore l'appelant et ne joue que pour les types de domaine.
    - **Decision:** la configuration accepte un contrôle d'écriture asynchrone de l'hôte, recevant l'appelant, `screen` et `kind`, joué à la création d'un tableau (les deux sont immuables ensuite). Un refus est une erreur 4xx à message fixe. Sans contrôle, rien ne change.
    - **Alternatives:** contrôle synchrone (écarté : l'hôte doit lire sa base pour décider d'un droit).
    - **Consequences:** la forme de `screen` reste opaque à la crate (`DEC-1`) ; c'est l'hôte qui refuse une chaîne mal formée.
    - **Source:** user instruction, 2026-12-13 (issue #115)

- **DEC-7 - `prometheus`, `loki` et `diag` dans les widgets scriptés** (2026-12-16 ; `miryad-core/lymaille#DEC-38`)
    - **Context:** ces features se branchent selon la combinaison demandée ; un widget scripté s'exécute par `ScriptRunner`, sous `lymaille`.
    - **Decision:** avec `dashboards`, `lymaille` et `<f>`, le script d'un widget reçoit le module `<f>` si les `script_grants` du type de contexte le nomment et que l'hôte a fourni un client ; la politique `AdminOnly` s'applique au spectateur.
    - **Consequences:** sans `lymaille` il n'y a pas de widget scripté, donc pas de croisement. Le client garde l'identité de l'application ; une entrée de cache reste propre à son spectateur (`FR-8`).
    - **Source:** user instruction, 2026-12-16

## Acceptance Criteria

- **AC-1:** Une définition valide s'écrit, se relit et se sérialise de façon stable ; une définition de plus de 24 widgets, de plus de 64 Kio, à coordonnées hors grille ou à identifiants dupliqués est refusée par une erreur `MRD-DASHBOARDS-*`.
- **AC-2:** Une config qui viole le schéma de son type, ou un type inconnu, est refusée ; un nom de type réservé ou dupliqué fait échouer le montage ; un type défini par l'hôte (schéma, `scriptable`) est validé, résolu et, s'il est `scriptable`, accepté en sortie de script sans modification de la crate.
- **AC-3:** Sans personnalisation, la résolution rend le défaut de l'hôte avec l'origine `default` ; avec elle, la personnalisation avec l'origine `custom` ; rendre les défauts supprime la ligne.
- **AC-4:** Un utilisateur ne lit ni n'écrit le tableau d'un autre ; REST et MCP rendent le même résultat ; une écriture par `resources` passe par la même validation.
- **AC-5:** La suppression par `screen` retire les tableaux de tous les propriétaires de cet écran et d'eux seuls.
- **AC-6:** Un script produit un graphique valide pour un type scriptable ; une sortie hors contrat (type non scriptable, `timeseries` au-delà des bornes) est refusée par une erreur typée.
- **AC-7:** Deux spectateurs d'un même widget ne partagent jamais une entrée de cache ; un plafond dépassé est une erreur, pas une troncature.
- **AC-8:** `export_typescript` écrit un fichier par type publié et rend la liste des chemins ; la clé du type d'un widget est `type`.
- **AC-9:** Sans la feature `dashboards`, les `cargo tree -i` de non-fuite pour `jsonschema` (hors `mcp`) et les types de tableaux n'impriment rien sur stdout.

## Open Issues

- **OI-1:** **Forme du trait de cache.** Les exigences de `FR-8` sont arrêtées (clé, durée de vie, partage d'exécution, annulation) ; reste la signature du trait (calquée sur `get_or_compute` de `app/src/widgets/cache.rs` de `vanyline`) et le comportement en multi-réplique (le cache mémoire est mono-réplique, `app/sessions#DEC-1`). **TBD.**
- **OI-2:** **Soldé le 2026-11-24 : export TypeScript** par `export_typescript(dir)`, précédent `lymaille` ; `ts-rs` devient une dépendance de `dashboards` autant que de `lymaille` (contrôle de non-fuite de `tooling.sdd` déjà amendé).
- **OI-3:** **Validation des bornes de `timeseries`** avec le second consommateur (bot de supervision de clusters, `app/widgets#DEC-7`). **TBD.**
- **OI-4:** **Besoins d'un type de widget** : forme du validateur d'hôte (fonction `(type, config, screen) → Result`) et liste de ce qu'il peut refuser. **TBD :** à la spec de `registry.rs`.
- **OI-5:** **Soldé le 2026-11-24 : relecture de `vanyline`.** Le DSD (`app/dashboards`, `app/widgets`) a été lu en entier et les signatures du code backend (commits `22d0fe5`, `9dc1d63`, déjà en place ; aucun frontend) confirment le classement : remontent `validate_definition`, `validate_ephemeral`, le modèle (sans `Scope`), le registre (sans les 13 types de domaine), `validate_output`, le service, l'exécuteur et le cache ; restent à l'hôte `defaults.rs`, la route de résolution (`resolve.rs`), la route d'exécution (`run.rs`) et les plafonds `VNL_WIDGET_*`. Le port des sources est une tâche de lot, pas une réécriture.
- **OI-7:** **Soldé le 2026-11-24 (user instruction)** : `Needs` et `DataSource` restent entièrement à l'hôte ; la crate ne connaît d'un type que son nom, son schéma, `scriptable` et son validateur de contexte (`FR-2`).
- **OI-6:** **Widgets d'action** (`app/widgets#OI-5`) : un script qui agit via un bouton. Reste à l'hôte tant qu'aucun contrat d'effet n'est arbitré. **TBD.**
