# Solution Design: Embedding des ressources

## Objective

Permettre à toute ressource `MiryadResource` de déclarer un champ texte vectorisé à l'écriture, de le retrouver par le sens (recherche k-NN) sous les mêmes règles de propriété et de RBAC que ses lectures ordinaires, sans que la crate construise ni héberge le fournisseur d'embedding.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception arbitrée sur le stockage, la déclaration, l'exécuteur et la dégradation ; conception révisée le 2026-11-29 après confrontation au code et aux dépendances (`DEC-4` à `DEC-9`) ; specs rédigées et approuvées le 2026-11-29 (`SpecDD Realization`) ; **rien n'est implémenté**. Remplace le cadrage « mémoire sémantique de `lymaille` » du 2026-11-23 : l'embedding est un axe de `MiryadResource`, distinct de `lymaille` (moteur d'inférence). `miryad-core/memoire-semantique` en devient un consommateur.
- Couvre : la déclaration sur le trait de ressource, la colonne vecteur et ses colonnes de réconciliation, la fourniture de l'`Embedder` au montage, la tâche de fond de réconciliation, la recherche k-NN, sa dégradation et ses surfaces REST, MCP et Rhai, et les entrées de flux stockées comme premier consommateur (`FR-8`, arbitré 2026-11-29).
- **Non-goal :** un fournisseur d'embedding (le port de la crate, `DEC-5`, est fourni au montage ; jamais construit par la crate, `miryad-core#CON-1`) ; une table de vecteurs centrale ; tout repli hors PostgreSQL.
- **Non-goal :** la recherche sémantique sur les `Memory` et les skills de `lymaille` (`miryad-core/memoire-semantique`), consommateur ultérieur de cette Solution.
- **Non-goal :** le découpage d'un texte en passages et les vecteurs multiples par ligne (`DEC-8`) ; un index vectoriel approché (`DEC-4`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-3`, `CON-4` (feature dédiée, hors `default`), `CON-6` (préfixe `miryad_` pour toute table interne : ici, aucune table nouvelle, seulement des colonnes sur la table de l'application), `CON-7` (helper de migration générique sur `ConnectionTrait`), `FR-1` (parité REST/MCP de la recherche).

## Current State and Target State

- **État :** aucun vecteur n'est stocké. `lymaille` 0.4.0 offre le port `Embedder` (`model_id`, `dimensions`, `embed`), utilisable en paramètre générique seulement (`embed` rend un `impl Future`) et placé derrière la feature `lymaille/embedder`, qui tire `rig-core` ; il ne stocke rien. `sea-orm` 2.0.4 offre la feature `postgres-vector`. La feature Cargo `embedding` existe déjà, sans module. La CI n'a aucun service PostgreSQL.
  Source : `lymaille` 0.4.0, `src/agents/embedder.rs` ; `sea-orm` 2.0.4, `Cargo.toml` ; `Cargo.toml` et `.github/workflows/ci.yml` du dépôt (lus le 2026-11-29).
- **Cible :** feature Cargo `embedding` (implique `triggers`, donc `db` et `workflow`, et `sea-orm/sqlx-postgres`, hors `default`). Une ressource déclare ses colonnes sources ; un helper de migration ajoute les colonnes et le déclencheur PostgreSQL ; une tâche de fond maintient les vecteurs ; la recherche exacte et son filtre de propriété partagent une requête.

## Functional Requirements

- **FR-1 - MUST:** Une ressource déclare, par un contrat optionnel attaché à `MiryadResource`, les colonnes sources de son texte à vectoriser. Le texte d'une ligne est par défaut leur concaténation ; la ressource peut le calculer elle-même (nettoyage HTML, mise en forme), à partir des seules colonnes déclarées (`DEC-6`). Sans déclaration, la ressource n'a ni colonne ni tâche d'embedding. Signature exacte : à la spec.
    - **Source:** user instruction, 2026-11-24 (« un champ texte vectorisable à l'écriture ») ; user instruction, 2026-11-29 (« colonnes + texte libre »)
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** La colonne vecteur vit sur la table de la ressource, de type `vector` **sans dimension fixée ni index** (`DEC-4`), ajoutée par un helper de migration fourni par la crate (générique sur `ConnectionTrait`, `miryad-core#CON-7`) avec ses colonnes compagnes — au minimum l'identifiant du modèle, la date de vectorisation, une révision et l'échéance d'une réservation — et un déclencheur PostgreSQL qui, à toute modification d'une colonne source, quel que soit le chemin d'écriture, avance la révision et marque la ligne à revectoriser. La crate lit et écrit ces colonnes en SQL brut ; l'entité SeaORM de l'application ne les déclare pas.
    - **Source:** user instruction, 2026-11-24 (colonne sur la table, gérée par la crate) ; user instruction, 2026-11-29 (déclencheur, recherche exacte)
    - **Verified by:** `AC-2`, `AC-10`

- **FR-3 - MUST:** La crate expose son propre port d'embedding, utilisable en objet dynamique, que l'application fournit au **montage** (comme `UpstreamModules`, `miryad-core/lymaille#DEC-34`), jamais par une méthode de `LymailleHost`. Quand `lymaille` est activée, la crate offre un adaptateur depuis `lymaille::Embedder` (`DEC-5`). Sans fournisseur, la feature est inerte : la recherche répond par la dégradation de `FR-6`, la tâche de fond est déclarée mais ne fait rien (`FR-11`).
    - **Source:** user instruction, 2026-11-24 (fourniture au montage) ; user instruction, 2026-11-29 (port propre et adaptateur)
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** L'écriture d'une ressource ne dépend jamais du fournisseur d'embedding : elle réussit sans attendre aucun appel au fournisseur, y compris pendant la vectorisation de la même ligne ; la ligne reste sans vecteur ou à revectoriser, et la réconciliation (`FR-5`) la rattrape.
    - **Source:** user instruction, 2026-11-24 (« écriture réussit, vecteur différé ») ; user instruction, 2026-11-29 (aucun verrou pendant l'appel)
    - **Verified by:** `AC-4`, `AC-9`

- **FR-5 - MUST:** Une réconciliation fournie par la crate, exécutée par un step de workflow planifié (`DEC-3`), sélectionne les lignes sans vecteur, marquées à revectoriser, ou dont le modèle ou la dimension diffèrent du fournisseur courant. Elle les **réserve** par une transaction courte (`FOR UPDATE SKIP LOCKED`, bail), appelle le fournisseur **hors de toute transaction**, puis écrit le vecteur **seulement si la révision de la ligne n'a pas changé** (`DEC-7`). Elle est idempotente, sûre en multi-réplique et reprend seule après un crash, à l'expiration du bail ; son corps est indépendant de l'exécuteur. Un changement de modèle ou de dimension déclenche la réindexation complète sans code dédié ni migration. Erreur du fournisseur : retentative avec recul, jamais de perte (`DEC-13`).
    - **Source:** user instruction, 2026-11-24 (réconciliation idempotente) ; user instruction, 2026-11-29 (bail et révision)
    - **Verified by:** `AC-4`, `AC-5`, `AC-9`

- **FR-6 - MUST:** La recherche k-NN d'une ressource est **exacte** (`DEC-4`), porte sur les lignes vectorisées par le modèle et à la dimension du fournisseur courant, **et** applique la politique d'accès de la ressource (`OwnerOnly`, RBAC) dans la même requête SQL : un vecteur ne rend jamais une ligne que `GET` refuserait. Si le fournisseur est absent ou en erreur au moment de la requête, la recherche se replie sur un filtre par mot-clé sur les colonnes sources et la réponse porte un indicateur explicite `degraded` ; elle signale aussi, parmi les seules lignes que l'appelant peut lire, le nombre de lignes non à jour (jamais traitées par le modèle et la dimension courants, ou à revectoriser ; une ligne au texte vide, une fois traitée, n'y compte pas). Une ligne à revectoriser reste cherchable sur son ancien vecteur tant que celui-ci est du modèle courant (`DEC-10`). La distance est la distance cosinus. Jamais de repli silencieux.
    - **Source:** user instruction, 2026-11-24 (dégradation signalée) ; user instruction, 2026-11-29 (recherche exacte) ; `miryad-core/access-control`
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** La recherche sémantique est exposée à l'identique par un point d'entrée REST dédié (`GET /api/v1/{ressource}/search`, paramètres `q`, `limit` — 10 par défaut, 50 au plus — et une distance maximale facultative, sans seuil par défaut ; chaque résultat porte sa distance, `DEC-11`), un outil MCP `{ressource}_search` et le module de ressources des agents Rhai ; la liste existante ne change pas (`DEC-9`).
    - **Source:** `miryad-core#FR-1` ; user instruction, 2026-11-29 (« REST + MCP + Rhai »)
    - **Verified by:** `AC-6`

- **FR-8 - MUST:** Les entrées de flux stockées (`miryad-core/feeds`) sont cherchables par le sens, restreintes aux flux auxquels l'appelant est abonné. Le texte vectorisé d'une entrée est son titre puis son contenu, ou son résumé à défaut, balisage retiré. La recherche est exposée par `GET /api/v1/feeds/entries/search`, un outil MCP et le module hôte `feed_reader`, avec les paramètres, la dégradation et les résultats de `FR-6` et `FR-7` (`DEC-12`).
    - **Source:** user instruction, 2026-11-29 (« socle + entrées de flux », texte et surfaces)
    - **Verified by:** `AC-8`

- **FR-9 - MUST:** Une ligne porte un seul vecteur ; un texte dépassant la fenêtre du modèle est tronqué par le fournisseur, qui le signale, et la crate le journalise sans le texte.
    - **Source:** user instruction, 2026-11-29
    - **Verified by:** `AC-11`

- **FR-10 - MUST:** Activer la feature ne rend jamais une base sans `pgvector` inutilisable : quand l'extension n'est pas installée et que le rôle ne
  peut pas la créer, les migrations réussissent sans les colonnes vectorielles, l'hôte démarre et la recherche répond dégradée. L'extension installée plus
  tard, un appel de l'hôte au démarrage ajoute les colonnes manquantes, sans perte.
    - **Source:** user instruction, 2026-12-26 (vanyline : une mise à jour préserve l'existant ; l'administrateur installe l'extension)
    - **Verified by:** `AC-12`

- **FR-11 - MUST:** Le fournisseur se pose, se remplace et se retire sur un service déjà monté, pour tous ses clones, sans redémarrage ; un changement de
  modèle revectorise l'existant (`FR-5`). Le service rend, par table, le nombre d'éléments restant à vectoriser.
    - **Source:** user instruction, 2026-12-26
    - **Verified by:** `AC-13`

## Non-Functional Requirements

- **NFR-1 - MUST:** Sans la feature `embedding`, ni `pgvector`, ni `sea-orm/sqlx-postgres` n'entrent dans le graphe de dépendances normales issu de l'application consommatrice qui ne l'active pas ; la batterie de `tooling.sdd` gagne les combinaisons correspondantes et un `cargo tree -i` de non-fuite.
    - **Source:** `miryad-core#CON-4`, `AGENTS.md` (« Commandes »)
    - **Verified by:** `AC-7`

## Design Decisions

- **DEC-1 - Le vecteur suit la ligne, pas un index central** (2026-11-24)
    - **Context:** une table de vecteurs unique pour toutes les ressources centralise le stockage, force des jointures de propriété et passe mal à l'échelle ; elle rendait `OI-5` de `memoire-semantique` (cloisonnement) difficile.
    - **Decision:** le vecteur est une colonne de la table de la ressource (`FR-2`). Le filtre de propriété et la recherche k-NN sont une seule requête.
    - **Consequences:** le cloisonnement par niveau ou par propriétaire devient la politique d'accès existante, sans modèle dédié ; l'application doit appeler le helper de migration pour chaque ressource vectorisée.
    - **Source:** user instruction, 2026-11-24

- **DEC-2 - PostgreSQL et `pgvector` uniquement ; SQLite n'est pas un hôte supporté** (2026-11-24, banc précisé le 2026-11-29)
    - **Context:** le support de SQLite n'a jamais été un besoin ; la production de `vanyline` est PostgreSQL (CNPG). Un repli en `BLOB` avec force brute doublerait la surface testée pour un chemin qui n'existe pas en production.
    - **Decision:** l'embedding exige PostgreSQL avec l'extension `vector`. Les tests unitaires utilisent des mocks ; les tests d'intégration s'exécutent contre un PostgreSQL + `pgvector` réel désigné par `MIRYAD_TEST_PG_URL` : un service dans la CI, et pour le poste de travail un cluster CNPG dédié dans le namespace du poste, disponible pendant le lot. Le retrait de SQLite du reste de la crate est ouvert en `OI-4`.
    - **Consequences:** la migration crée l'extension (`CREATE EXTENSION IF NOT EXISTS vector`) et échoue par une erreur `MRD-EMBEDDING-*` explicite si l'extension est indisponible ou si le rôle ne peut pas la créer : `vector` n'est pas « trusted », un rôle non super-utilisateur ne la crée pas (constaté sur PostgreSQL 17.10, pgvector 0.8.6, le 2026-11-29). L'extension vit dans un schéma qui doit figurer au `search_path` de la connexion (constaté le même jour). La distribution Kydah doit fournir une image PostgreSQL qui l'embarque et la créer à l'amorçage (hors crate).
    - **Source:** user instruction, 2026-11-24 ; user instruction, 2026-11-29 (CNPG et CI)

- **DEC-3 - La réconciliation est un step de workflow planifié ; `embedding` implique `workflow`** (2026-11-24, révisé le jour même)
    - **Context:** première décision du jour : boucle `tokio` sans Restate. Révisée : les hôtes visés ont tous `workflow`, plus fiable qu'une boucle de fond ; un hook asynchrone seul ne reprend ni après crash ni après changement de modèle. Un run par ligne serait lourd : le step traite un lot.
    - **Decision:** le step de réconciliation (lot borné, `DEC-7`) est lancé par un déclencheur temporel de `miryad-core/triggers`, déclaré par la crate au montage. `embedding` implique `workflow`. Une boucle `tokio` pour un hôte sans `workflow` reste `TBD` (`OI-7`).
    - **Consequences:** `miryad-core/triggers` est un prérequis ; même choix pour `miryad-core/feeds#DEC-3`.
    - **Source:** user instruction, 2026-11-24

- **DEC-4 - Recherche exacte, sans index vectoriel** (2026-11-29)
    - **Context:** un index HNSW fige la dimension de la colonne, la limite (2000 pour `vector`, 4000 pour `halfvec`, sources secondaires) et filtre après le parcours approché, ce qui peut rendre moins de `k` résultats sous un filtre de propriété. L'ordre de grandeur visé est 10⁴ lignes.
    - **Decision:** colonne `vector` sans dimension, aucun index ; tri exact par distance.
    - **Alternatives:** index HNSW avec dimension fixée par migration et parcours itératifs.
    - **Consequences:** rappel complet sous filtre, tout modèle accepté, changement de dimension sans migration ; coût linéaire, **ASSUMPTION** tenable à 10⁴ lignes, non mesuré. Les distances n'étant définies qu'à dimension égale, toute requête filtre sur le modèle et la dimension courants. Un index viendra par une migration ultérieure.
    - **Source:** user instruction, 2026-11-29

- **DEC-5 - Port propre à la crate, adaptateur vers `lymaille`** (2026-11-29)
    - **Context:** `lymaille::Embedder` n'est pas utilisable en objet dynamique et sa feature tire `rig-core` ; l'embedding est indépendant du moteur d'inférence (`Scope`).
    - **Decision:** la crate déclare son port ; un adaptateur depuis `lymaille::Embedder` n'existe que si `lymaille` est activée.
    - **Alternatives:** `embedding` implique `lymaille/embedder`.
    - **Consequences:** un trait et un type d'erreur en plus ; aucun hôte ne tire `lymaille` pour avoir des vecteurs.
    - **Source:** user instruction, 2026-11-29

- **DEC-6 - Colonnes déclarées, déclencheur en base, texte surchargeable** (2026-11-29)
    - **Context:** un texte produit par une méthode Rust seule ne permet pas à la base de savoir qu'une ligne a changé ; les entités n'ont aucune colonne de modification imposée et l'application écrit aussi directement via SeaORM.
    - **Decision:** la ressource déclare ses colonnes sources ; un déclencheur PostgreSQL détecte leur modification ; le texte les concatène par défaut et peut être calculé par la ressource.
    - **Alternatives:** concaténation imposée ; invalidation par les écritures de la crate et par un appel de l'application.
    - **Consequences:** détection sur tout chemin d'écriture ; une surcharge lisant une colonne non déclarée laisse un vecteur périmé sans signal ; ajouter une colonne source demande une migration.
    - **Source:** user instruction, 2026-11-29

- **DEC-7 - Réservation par bail, écriture conditionnée à la révision** (2026-11-29)
    - **Context:** tenir un verrou de ligne pendant l'appel au fournisseur bloquerait les écritures de l'application, contre `FR-4`.
    - **Decision:** transaction courte de réservation, appel hors transaction, écriture conditionnée à la révision lue à la réservation.
    - **Consequences:** une ligne modifiée pendant son calcul est recalculée au cycle suivant ; un bail expiré peut faire calculer deux fois la même ligne, sans écrire de vecteur périmé.
    - **Source:** user instruction, 2026-11-29

- **DEC-8 - Un vecteur par ligne, texte tronqué** (2026-11-29)
    - **Context:** découper en passages imposerait une table annexe et contredirait `DEC-1`.
    - **Decision:** un seul vecteur ; troncature signalée par le fournisseur.
    - **Consequences:** la fin d'un long texte n'est pas cherchable.
    - **Source:** user instruction, 2026-11-29

- **DEC-9 - Surfaces dédiées, REST, MCP et Rhai** (2026-11-29)
    - **Context:** greffer la recherche sur la liste mêlerait pagination, tri et classement par distance ; les agents en ont besoin dès la 0.5.0.
    - **Decision:** point d'entrée REST dédié, outil MCP par ressource, et recherche dans le module de ressources des agents.
    - **Alternatives:** paramètre `q` sur la liste ; REST et MCP seuls.
    - **Source:** user instruction, 2026-11-29

- **DEC-10 - Une ligne à revectoriser reste cherchable** (2026-11-29)
    - **Context:** entre une écriture et la réconciliation, le vecteur décrit l'ancien contenu.
    - **Decision:** la ligne reste dans les résultats sur son ancien vecteur et compte parmi les lignes non à jour.
    - **Alternatives:** la masquer jusqu'au recalcul.
    - **Consequences:** aucune disparition après une édition ni pendant une panne du fournisseur ; classement parfois en retard sur le contenu. Un vecteur d'un autre modèle reste exclu.
    - **Source:** user instruction, 2026-11-29

- **DEC-11 - Cosinus, résultats bornés, seuil au choix de l'appelant** (2026-11-29)
    - **Context:** un seuil pertinent dépend du modèle ; des agents ont besoin d'en poser un.
    - **Decision:** distance cosinus, 10 résultats par défaut et 50 au plus, distance rendue avec chaque résultat, paramètre facultatif de distance maximale, aucun seuil par défaut.
    - **Alternatives:** aucun paramètre de seuil.
    - **Source:** user instruction, 2026-11-29

- **DEC-12 - Les entrées de flux : titre et contenu, mêmes surfaces** (2026-11-29)
    - **Context:** une entrée n'est pas une ressource à propriétaire ; son accès passe par l'abonnement. Beaucoup de flux n'ont pas de résumé.
    - **Decision:** texte vectorisé de `FR-8` ; surfaces REST, MCP et `feed_reader`.
    - **Alternatives:** titre et résumé ; REST et MCP seuls.
    - **Consequences:** le service d'embedding sert deux politiques d'accès, celle d'une ressource et l'abonnement. La migration qui rend les entrées vectorisables est obligatoire sous les deux features : sans effet sur SQLite, elle échoue sur un PostgreSQL sans `pgvector`, même sans fournisseur (arbitré le 2026-11-29 ; une migration à la demande de l'hôte est écartée).
    - **Source:** user instruction, 2026-11-29

- **DEC-13 - Un échec s'espace par ligne et ne bloque pas les autres** (2026-11-29)
    - **Context:** un lot échoue en entier ; un texte que le fournisseur refuse, retenté en tête, bloquerait toute la réconciliation (même défaut que l'octet nul des flux, `miryad-core/feeds#OI-9`).
    - **Decision:** deux classes d'erreur. Indisponibilité : les lignes réservées reculent et le cycle s'arrête. Rejet : les textes sont renvoyés un par un et seul le refusé recule. Les lignes jamais en échec passent d'abord.
    - **Consequences:** une colonne compagne compte les essais ; une écriture de l'application la remet à zéro.
    - **Alternatives:** faire reculer le lot entier.
    - **Source:** user instruction, 2026-11-29

- **DEC-14 - Réconciliation à la demande d'une portée** (2026-12-01, complète `DEC-3`)
    - **Context:** un agent cherche ce qu'il vient d'écrire (`miryad-core/memoire-semantique#FR-4`) ; le step planifié arrive trop tard.
    - **Decision:** avant la recherche des `Memory`, la crate exécute le corps de `FR-5` sur les seules lignes en attente de la portée interrogée, avec la même réservation et la même écriture conditionnée, borné en nombre et en durée. Les autres consommateurs gardent le seul step planifié.
    - **Alternatives:** accepter le délai du step planifié.
    - **Consequences:** la réservation accepte un filtre de portée ; une recherche peut appeler le fournisseur au-delà de la requête et durer plus longtemps.
    - **Source:** user instruction, 2026-12-01

## SpecDD Realization

- `SpecDD /src/embedding/mod.sdd` et ses enfants : le module (`FR-1` à `FR-7`, `FR-9`).
- `SpecDD /src/lymaille/resource_module.sdd` : la recherche des agents (`FR-7`).
- `SpecDD /src/feeds/vector.sdd`, `/src/feeds/vector_migration.sdd`, `/src/feeds/search.sdd`, et les amendements de `entries`, `rest`, `mcp`, `host` : les entrées de flux (`FR-8`).
- `SpecDD /src/migration/mod.sdd`, `/src/lib.sdd`, `/tooling.sdd`, `/.github/workflows/workflows.sdd` : assemblage, dépendances et banc.
- `SpecDD /miryad-core.sdd` : le lot 3.

## Acceptance Criteria

- **AC-1:** Une ressource sans déclaration d'embedding ne reçoit ni colonne ni tâche ; une ressource déclarée voit son texte lu par la méthode du trait.
- **AC-2:** Le helper de migration ajoute colonnes et déclencheur sur une table existante, sans index vectoriel, et la chaîne `down` les retire (contre un PostgreSQL + `pgvector` réel).
- **AC-3:** Sans `Embedder` fourni, la tâche ne réserve rien et la recherche répond avec `degraded` ; avec un `Embedder`, la tâche vectorise.
- **AC-4:** Une écriture réussit avec un `Embedder` en erreur ; la ligne reçoit son vecteur après rétablissement, sans intervention.
- **AC-5:** Le changement de modèle ou de dimension du fournisseur réindexe toutes les lignes sans migration ; pendant la réindexation la recherche ne compare que des vecteurs du modèle courant ; deux réplicas ne réservent jamais la même ligne simultanément.
- **AC-6:** Un utilisateur ne retrouve jamais par recherche sémantique une ligne qu'il ne peut pas lire ; REST, MCP et le module des agents rendent le même résultat ; un fournisseur en erreur donne une réponse `degraded`.
- **AC-7:** Les `cargo tree -i` de non-fuite de `AGENTS.md` pour `pgvector` et `sqlx-postgres` sans la feature `embedding` n'impriment rien sur stdout.
- **AC-8:** Une recherche dans les entrées de flux ne rend aucune entrée d'un flux auquel l'appelant n'est pas abonné ; REST, MCP et `feed_reader` rendent le même résultat.
- **AC-12:** Une ligne modifiée et pas encore recalculée figure toujours dans les résultats et dans le compte des lignes non à jour.
- **AC-13:** Une distance maximale écarte les résultats plus lointains ; sans elle, aucun n'est écarté pour sa distance.
- **AC-9:** Pendant un appel au fournisseur qui ne répond pas, la mise à jour de la ligne concernée aboutit, et le vecteur calculé sur l'ancien texte n'est pas écrit.
- **AC-10:** Une modification d'une colonne source faite directement via SeaORM fait recalculer le vecteur ; la modification d'une autre colonne ne le fait pas.
- **AC-11:** Un texte trop long est vectorisé tronqué et la troncature est journalisée sans son contenu.

## Open Issues

- **OI-1:** **Soldé le 2026-11-29 (user instruction)** : déclaration par colonnes sources et texte surchargeable (`DEC-6`), un vecteur tronqué par ligne (`DEC-8`). La signature exacte relève de la spec.
- **OI-2:** **Soldé le 2026-11-29 (user instruction)** : aucun index (`DEC-4`), distance cosinus (`DEC-11`). Coût à mesurer sur un volume réaliste : **TBD**.
- **OI-3:** **Soldé le 2026-11-29 (user instruction)** : `FR-7`, `DEC-9`, `DEC-11`. La forme exacte de la réponse relève de la spec.
- **OI-4:** **Retrait de SQLite du reste de la crate.** Décision de principe du 2026-11-24 : mocks pour les tests unitaires, PostgreSQL temporaire pour l'intégration. Reste à chiffrer (une quarantaine de fichiers `src/` et `src/migration/` mentionnent SQLite ; `sea-orm`/`sea-orm-migration` activent `sqlx-sqlite` en dev-deps) et à calendrier (avant ou après la 0.5.0). **TBD :** DSD ou Open Issue dédiée.
- **OI-5:** **Disponibilité de `pgvector` dans la distribution Kydah.** L'image `ghcr.io/cloudnative-pg/postgresql:17.10` embarque pgvector 0.8.6 (constaté le 2026-11-29) ; l'extension exige un super-utilisateur (`DEC-2`). **TBD :** image utilisée par `vanyline` et création de l'extension à l'amorçage, côté distribution.
- **OI-6:** **Coût et débit du fournisseur.** Limites de débit, taille de lot, plafond de lignes réindexées par cycle lors d'un changement de modèle. **TBD.**
- **OI-7:** **Chemin sans `workflow`** (boucle `tokio` partageant le corps de `FR-5`) : retiré de la 0.5.0 par l'arbitrage du 2026-11-24. **TBD :** à construire ou jamais.
- **OI-8:** **Soldé le 2026-11-29 (user instruction)** : `FR-8`, `DEC-12`.
- **OI-9:** **Soldé le 2026-11-29 (user instruction)** : `DEC-10`.
- **OI-10:** **Panne répétée sur un même texte** (relecture du lot 3, 2026-11-30 ; déduit par lecture, non reproduit). `DEC-13` fait reculer tout le lot sur une indisponibilité. Un texte qui la provoque à chaque fois (vecteur nul, réponse inexploitable, erreur serveur sur un texte trop long) donne à ses voisins le même nombre d'essais et la même échéance : ils tendent à être réservés ensemble et peuvent n'être jamais vectorisés. **TBD :** à trancher après essai avec un fournisseur réel, hors 0.5.0 (user instruction, 2026-11-30).

## Amendement 2026-12-26 — critères

- **AC-12:** sur une base sans `pgvector` avec un rôle ordinaire, le migrateur central réussit ; après création de l'extension et l'appel de rattrapage,
  la recherche fonctionne sur les lignes préexistantes.
- **AC-13:** un service monté sans fournisseur en reçoit un : la réconciliation suivante vectorise ; un autre modèle posé ensuite revectorise tout.
