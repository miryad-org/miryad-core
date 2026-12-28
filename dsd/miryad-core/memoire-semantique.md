# Solution Design: Mémoire sémantique de lymaille

## Objective

Donner aux agents des sessions assemblées par la crate une mémoire qu'ils peuvent lire et écrire, l'accès au texte de leurs skills, et la recherche des deux par le sens, en s'appuyant sur le service d'embedding de la crate.

## Scope and Non-goals

- **Ouverte le 2026-11-23, recadrée le 2026-11-24, conception arbitrée le 2026-12-01** (user instruction) ; dans la 0.5.0 (`DEC-1`) ; rien n'est spécifié ni implémenté.
- Couvre : le montage des modules `memory_session` et `memory_user`, de l'outil `skill` et de `session_context()` ; la recherche sémantique des `Memory` (adaptateur de l'index que `lymaille` attend, stockage des vecteurs) ; la recherche sémantique des skills présentés à une session.
- **Non-goal :** une mémoire partagée **entre utilisateurs** (`DEC-2`) ; le niveau `memory_shared` par utilisateur et par référence de projet est monté depuis le 2026-12-21 (`DEC-2`, issue #146).
- **Non-goal :** les autres modules et outils natifs de `lymaille` que les sessions ne montent pas aujourd'hui (`todo`, délégation, outil d'inspection) : voir `OI-9`.
- **Non-goal :** une surface humaine hors de la lecture et de la suppression REST de ses propres `Memory` (`OI-8`, révisé le 2026-12-21).
- **Non-goal :** le port d'embedding, le fournisseur et la réconciliation en général : `miryad-core/embedding`.

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-4`, `CON-5`, `CON-6` ; `miryad-core/lymaille#DEC-7`, `DEC-33` ; `miryad-core/embedding#FR-3`, `FR-5`, `DEC-2`, `DEC-14`.

## Current State and Target State

- **Mémoire :** le store `SeaMemoryStore` existe, cloisonné par `subject`. Seul le sous-agent de workflow monte des modules de mémoire (`memory_session`, et `memory_user` en lecture seule) ; les sessions interactives n'en montent aucun. Aucun chemin d'agent n'écrit donc la mémoire utilisateur.
  Observed in: `src/lymaille/interactive/assemble.rs`, `src/workflow/subagent_step.rs`, 2026-12-01.
- **Skills :** `lymaille` offre l'outil natif `skill` (liste, texte, annexes ; requête sémantique avec un index), à enregistrer par l'hôte sur le coureur de tour. La crate n'en enregistre aucun : le texte d'un skill n'est lisible dans aucune session, alors que le skill intégré de `lymaille` renvoie l'agent vers cet outil.
  Observed in: `src/` (aucun appel à `with_native_tool`), `lymaille` 0.4.0, `src/toolsets/native.rs`, 2026-12-01.
- **Recherche :** `lymaille` 0.5.0 (`sebt3/lymaille#25`) interroge le port `SemanticSearch` que l'hôte implémente (une requête et une limite donnent des couples (score, identifiant), score croissant avec la proximité ; erreur `SemanticSearchError` sans la requête), enveloppé par `SemanticIndex::new` et posé par niveau (`MemoryScopes::with_index`) et sur l'outil `skill` (`with_semantic_index`) ; aucun type de `rig` n'est requis (`SemanticIndex::from_rig` reste l'adaptateur). Le port est **synchrone** (appelé depuis les fonctions Rhai) : l'implémentation de l'hôte fait son `vynil_core::rt::block_on` (embedding de la requête, puis SQL), ce qui exige un runtime `multi_thread`, tests compris. La bibliothèque ne construit ni ne maintient aucun index, et son résultat ne porte aucun indicateur de dégradation. Un niveau ou un outil sans index répond par une erreur explicite.
  Source : `lymaille` 0.4.0, `src/modules/semantic.rs`, `src/modules/memory_module.rs`, `src/toolsets/native.rs`, `src/lib.rs`, lus le 2026-12-01.
- **Stockage :** la table `miryad_lymaille_memories` a une clé composite textuelle (`subject`, `level`, `reference`, `memory_id`) et le contenu dans une colonne `json`. Elle n'est pas une `MiryadResource`, n'a pas la clé entière qu'attend la réconciliation, et `json` n'a pas d'opérateur d'égalité en PostgreSQL pour le déclencheur de `miryad-core/embedding#FR-2`.
  Observed in: `src/lymaille/migration.rs`, `src/embedding/target.rs`, `src/embedding/migration.sdd`, 2026-12-01.
- **Cible :** les sessions montent la mémoire et l'outil `skill` sous la seule feature `lymaille` ; sous `lymaille` et `embedding` avec un fournisseur monté, les deux se cherchent par le sens. La feature `embedding` active déjà `lymaille?/embedder` (`Cargo.toml`).

## Functional Requirements

- **FR-1 - MUST:** Toute session interactive (`Work` ou `Config`) et tout sous-agent de workflow dispose de `memory_session` en lecture et écriture et de `memory_user`, en lecture seule pour les agents `Work` et `Sub`, en lecture et écriture pour une session `Config`. La référence du niveau utilisateur est le `subject` du principal de la session : ce qu'une session `Config` écrit, les agents du même utilisateur le lisent.
    - **Source:** user instruction, 2026-12-01 ; `lymaille` `native_modules` (droits par nature)
    - **Verified by:** `AC-1`, `AC-2`

- **FR-2 - MUST:** Les mêmes sessions disposent de l'outil `skill` sur les skills que leur présentation expose, avec le masquage des secrets et le plafond de rendu de `lymaille`.
    - **Source:** user instruction, 2026-12-01 (skills inclus)
    - **Verified by:** `AC-3`

- **FR-3 - MUST:** Avec un fournisseur d'embedding monté, la recherche d'un niveau de mémoire rend les `Memory` de la seule portée de ce niveau (`subject`, niveau, référence), classées par proximité de sens, le score croissant avec la proximité ; les `Memory` contenant tous les mots de la requête passent devant (`DEC-6`). Le filtre de portée s'applique à chaque requête.
    - **Source:** `miryad-core/lymaille#DEC-7` ; `miryad-core/embedding#DEC-1` ; user instruction, 2026-11-24
    - **Verified by:** `AC-4`

- **FR-4 - MUST:** Une `Memory` créée ou modifiée est trouvable par la recherche suivante de sa portée, sans attendre la réconciliation planifiée, dans les bornes de `miryad-core/embedding#DEC-14` ; son écriture ne dépend pas du fournisseur.
    - **Source:** user instruction, 2026-12-01 (« réconcilier à la recherche ») ; `miryad-core/embedding#FR-4`
    - **Verified by:** `AC-5`

- **FR-5 - MUST:** Avec un fournisseur d'embedding monté, l'outil `skill` cherche par le sens parmi les seuls skills présentés à la session et rend nom, description et score, jamais le corps.
    - **Source:** user instruction, 2026-12-01 ; `lymaille` `agent-sessions/modules#FR-15`
    - **Verified by:** `AC-6`

- **FR-6 - MUST:** Quand le fournisseur échoue ou dépasse son délai, la recherche de `Memory` ou de skills échoue par une erreur à message fixe, sans la requête ; aucun repli par mot-clé. Sans fournisseur ou sans la feature `embedding`, la recherche répond par l'erreur d'index absent de `lymaille`. Lecture et écriture ne sont pas affectées.
    - **Source:** user instruction, 2026-12-01 (« erreur explicite »)
    - **Verified by:** `AC-7`

- **FR-7 - MUST:** La purge des sessions supprime les `Memory` de niveau session des sessions qu'elle purge, et elles seules ; les `Memory` utilisateur et celles des sessions conservées restent.
    - **Source:** user instruction, 2026-12-01
    - **Verified by:** `AC-9`

- **FR-8 - MUST:** Les mêmes sessions disposent de `session_context()`, la copie masquée des paramètres résolus et des noms des rôles liés, que le skill intégré de `lymaille` enseigne.
    - **Source:** user instruction, 2026-12-01
    - **Verified by:** `AC-10`

## Non-Functional Requirements

- **NFR-1 - MUST:** Sans la feature `embedding`, le montage de `FR-1` et `FR-2` n'exige ni `pgvector` ni PostgreSQL.
    - **Source:** `miryad-core#CON-4` ; `miryad-core/embedding#NFR-1`
    - **Verified by:** `AC-8`

## Design Decisions

- **DEC-1 - Dans la 0.5.0, en deux lots** (2026-12-01)
    - **Context:** la recherche sémantique porte sur du vide tant que rien n'écrit la mémoire, et l'outil `skill` n'est pas monté.
    - **Decision:** la Solution couvre le montage puis la recherche, dans cet ordre, et les deux lots précèdent la release 0.5.0.
    - **Alternatives:** après la 0.5.0 (recommandé, écarté) ; montage seul ; recherche seule sur le sous-agent.
    - **Consequences:** la release est repoussée d'au moins deux lots, avec relecture et bancs à rejouer ; amende `miryad-core#DEC-2`.
    - **Source:** user instruction, 2026-12-01

- **DEC-2 - Niveaux session et utilisateur** (2026-12-01)
    - **Context:** `lymaille` ne restreint pas l'écriture du niveau partagé par les agents ; une mémoire commune permettrait à la session d'un utilisateur d'écrire ce que lisent les autres.
    - **Decision:** `memory_shared` n'est pas monté ; les droits des deux autres niveaux sont ceux de `lymaille`.
    - **Alternatives:** niveau partagé avec règle d'écriture propre.
    - **Source:** user instruction, 2026-12-01
    - **Révisé le 2026-12-21 (user instruction, issue #146) :** `memory_shared` est monté, **par utilisateur** : la portée du store reste (`subject`, `shared`, référence), jamais commune à deux sujets ; la référence (chez l'hôte : l'identifiant de projet) vient de `LymailleHost::shared_memory_reference`. Les droits par nature sont ceux de la table de `lymaille` (`Work` et `Sub`, jamais `Config`). Aucune notion de projet partagé entre utilisateurs dans `lymaille`.

- **DEC-3 - La table des `Memory` est vectorisée par une cible propre à la crate** (2026-12-01)
    - **Context:** la table n'est pas une `MiryadResource` et sa forme ne convient pas au helper de migration (`Current State`).
    - **Decision:** comme les entrées de flux (`miryad-core/embedding#DEC-12`) : une cible dédiée, une **nouvelle** migration interne (`miryad-core#CON-5`) et un enregistrement central sous `lymaille` et `embedding`. La clé entière, le texte vectorisé (titre puis corps, `memory_embedding_text`) et la détection des changements se fixent à la spec.
    - **Consequences:** la politique d'accès est la portée du store, troisième politique servie par le service d'embedding. **ASSUMPTION** (précédent `miryad-core/embedding#DEC-12`, à confirmer à la spec) : la migration est sans effet sur SQLite et échoue sur un PostgreSQL sans `pgvector`.
    - **Source:** `miryad-core/embedding#DEC-1`, `DEC-12` ; user instruction, 2026-11-24 (colonne sur la table)
    - **Précisé le 2026-12-03 (user instruction) :** une nouvelle migration interne ajoute à la table une colonne entière `vector_id` (`BIGSERIAL`, unique), les colonnes d'embedding et le déclencheur, sur le modèle des entrées de flux ; la clé composite reste la clé primaire et le store de `lymaille` est inchangé.

- **DEC-4 - Les vecteurs de skills vivent en mémoire** (2026-12-01)
    - **Context:** une session présente quelques dizaines de skills, tirés des toolsets actifs de son contexte ; ils ne sont pas des lignes.
    - **Decision:** calculés à la première requête, gardés dans le processus par empreinte du texte, du modèle et de la dimension ; l'index d'une session ne contient que ses skills présentés. Le texte est `skill_embedding_text`.
    - **Alternatives:** table dédiée réconciliée depuis les toolsets actifs.
    - **Consequences:** ni migration, ni PostgreSQL, ni règle d'accès propre ; première requête plus lente, recalcul au redémarrage et par réplica ; le cache doit être borné (`OI-12`).
    - **Source:** user instruction, 2026-12-01

- **DEC-5 - La mémoire de session vit autant que sa session** (2026-12-01)
    - **Context:** la table des `Memory` n'a aucune date, seule `purge_sessions` supprime des sessions, et sa spec exclut les mémoires de la rétention.
    - **Decision:** la purge supprime les `Memory` de session liées aux sessions qu'elle retire, rapprochées par (`subject`, identifiant de session), avant de retirer celles-ci, et les compte dans son rapport.
    - **Alternatives:** les conserver ; leur donner une rétention propre (nouvelle migration).
    - **Consequences:** aucune migration ; l'interdit de `SpecDD /src/lymaille/store/purge.sdd` se restreint aux mémoires utilisateur ; une purge interrompue entre les deux suppressions se complète au passage suivant. Limite assumée (relevée à la validation du lot 4 M8, 2026-12-03) : sans transaction englobante, une session reprise pile entre les deux suppressions garde sa ligne mais a perdu sa mémoire ; il faut une session inactive au-delà de la rétention et reprise dans cette fenêtre de quelques millisecondes.
    - **Source:** user instruction, 2026-12-01

- **DEC-6 - La recherche de Memory est mixte : les mots complètent le sens** (2026-12-27)
    - **Context:** sur des notes longues à plusieurs sujets, une requête d'un mot (« Tailwind ») classait la seule note qui le contient avant-dernière.
    - **Decision:** les Memory contenant tous les mots de la requête passent devant les résultats vectoriels. Ce n'est pas un repli : sans fournisseur,
      la recherche échoue toujours (`FR-6`). Les skills restent purement vectoriels.
    - **Alternatives:** fusion de rangs pondérée (écartée : moins lisible) ; changer de modèle seulement (insuffisant pour un terme exact).
    - **Source:** user instruction, 2026-12-27

## SpecDD Realization

- Premier lot (montage, specs rédigées le 2026-12-01) : `SpecDD /src/lymaille/natives.sdd` (`FR-1`, `FR-2`), `/src/lymaille/interactive/assemble.sdd` et `/src/workflow/subagent_step.sdd` (`FR-1`, `FR-2`, `FR-8`), `/src/lymaille/host_module.sdd` (noms réservés), `/src/lymaille/store/purge.sdd` (`FR-7`), `/src/lymaille/mod.sdd`, `/miryad-core.sdd` (lot 4).
- Second lot (recherche) : à produire — stores et migration de `/src/lymaille/`, `/src/embedding/reconcile.sdd`, `/src/migration/mod.sdd`, `/tooling.sdd`.

## Acceptance Criteria

- **AC-1:** Une session `Config` crée une `Memory` utilisateur ; une session `Work` et un sous-agent du même utilisateur la lisent et se voient refuser son écriture ; un autre utilisateur ne la voit pas.
- **AC-2:** Une session `Work` écrit puis relit une `Memory` de session ; une autre session ne la voit pas.
- **AC-3:** Une session dont un toolset porte un skill le liste et en lit le texte par l'outil `skill`.
- **AC-4:** La recherche d'un niveau ne rend jamais une `Memory` d'un autre `subject`, d'un autre niveau ou d'une autre référence, même plus proche.
- **AC-5:** Une `Memory` écrite puis cherchée dans la même session figure dans les résultats sans qu'aucun step planifié ait tourné.
- **AC-6:** La recherche de skills d'une session ne rend aucun skill qu'elle ne présente pas, et aucun corps.
- **AC-7:** Un fournisseur en panne fait échouer les deux recherches par une erreur explicite ; liste, lecture et écriture réussissent.
- **AC-8:** Sous `lymaille` sans `embedding`, sur SQLite, `AC-1` à `AC-3` sont vérifiés.
- **AC-9:** Après une purge, les `Memory` d'une session purgée ont disparu ; celles d'une session conservée, y compris de même identifiant chez un autre `subject`, et les `Memory` utilisateur sont intactes.
- **AC-10:** Un script appelle `session_context()` en session interactive et en sous-agent ; aucun secret de la session n'y figure.

## Open Issues

- **OI-1:** **Soldé le 2026-11-24 (user instruction)** : stockage des vecteurs = colonne `pgvector` sur la table, PostgreSQL seul (`miryad-core/embedding#DEC-1`, `DEC-2`) ; forme pour les `Memory` : `DEC-3`.
- **OI-2:** **Soldé le 2026-11-24 (user instruction)** : réindexation par tâche de fond idempotente, sans dépendre de `MemoryChanged` (`miryad-core/embedding#FR-5`, `DEC-3`), complétée par `FR-4`.
- **OI-3:** **Soldé le 2026-12-01 (user instruction)** : `FR-6`.
- **OI-4:** **Soldé le 2026-11-24 (user instruction)** : `Embedder` fourni au montage (`miryad-core/embedding#FR-3`).
- **OI-5:** **Soldé le 2026-12-01 (user instruction)** : pas de niveau partagé (`DEC-2`) ; le cloisonnement est la portée du store (`FR-3`).
- **OI-6:** **Soldé le 2026-12-01 (user instruction)** : les skills sont inclus (`FR-2`, `FR-5`, `DEC-4`).
- **OI-7:** **Soldé le 2026-12-01 (user instruction)** : `FR-7`, `DEC-5`.
- **OI-8:** **Surface humaine** : aucun utilisateur ne consulte ni n'efface ses `Memory` hors d'une session `Config`. Hors périmètre en routes (user instruction, 2026-12-01). **Arbitré le 2026-12-06 (user instruction) :** la crate offre l'**API Rust** qu'un hôte utilise pour fournir cette surface, sans route REST : lister, lire et supprimer les `Memory` d'un utilisateur, et purger toutes ses `Memory` (utilisateur et de session) ; l'API prend une identité déjà résolue et ne sert que les `Memory` de **cette** identité (la mémoire d'autrui reste fermée, `OI-10`). Elle fournit aussi la brique que l'hôte appelle à la suppression d'un compte (la crate, elle, ne supprime jamais de compte, `OI-10`). **TBD :** forme précise (signatures, pagination, erreurs), à la spec ; pas de route ni de rôle MCP. **Révisé le 2026-12-21 (user instruction, issue #146) :** des routes REST `GET /memories`, `GET /memories/{id}` et `DELETE /memories/{id}` servent la mémoire utilisateur et le niveau partagé de l'utilisateur authentifié (`src/lymaille/http/memories.sdd`) ; toujours pas de rôle MCP ni d'accès à la mémoire d'autrui.
- **OI-9:** **Soldé le 2026-12-06 (user instruction)** : `todo` et délégation par `miryad-core/delegation-sessions` (`FR-8`, `FR-1` à `FR-7`, `DEC-1`) ; inspection non montée pour les sessions `Work` (`delegation-sessions#DEC-4`, la session `Config` la garde). Énoncé d'origine : **Autres natifs non montés** (`todo`, délégation, inspection) dans les sessions interactives, défaut ou choix sans arbitrage écrit.
- **OI-10:** **Mémoire utilisateur d'autrui** (2026-12-02, relevé à la validation du lot 4 M4). Une session `Config` ouvre la mémoire utilisateur de **son** principal (`FR-1`) : un administrateur n'a aucun moyen de lire, corriger ou purger la mémoire utilisateur d'un autre compte depuis une session ni depuis l'API. Cohérent avec `FR-1` et avec le cloisonnement par la portée du store, mais écrit nulle part comme un choix. **TBD :** besoin d'administration (lecture, purge à la suppression du compte, export) et sa surface. **Arbitré le 2026-12-03 (user instruction) :** aucune surface d'administration de lecture (la mémoire reste privée, admin compris) ; la **suppression d'un compte retire toutes ses Memory** (utilisateur et de session), case du second lot. Lecture et export par un admin : hors 0.5.0, à rouvrir sur besoin. **Revu le 2026-12-03 (user instruction) : dette assumée.** La crate ne supprime jamais de compte (`miryad_users` n'est ni une ressource ni exposée à la suppression) : le retrait des données d'un utilisateur qui disparaît **n'est pas traité** ; ses Memory restent en base. Documenté au CHANGELOG (Limites connues) ; à rouvrir avec une suppression de compte.
- **OI-11:** **`MemoryChanged` sans identifiant côté hôte** (2026-12-02, relevé au lot 4 M4). `lymaille` émet `EventKind::MemoryChanged { level, id }`, mais le hub des sessions interactives (`src/lymaille/interactive/event.rs`) le relaie en `SessionEventKind::Other { name }` : le niveau et l'identifiant sont perdus. La réindexation immédiate de `FR-4` (second lot) a besoin de les lire, soit en interceptant l'événement amont avant la projection, soit par une variante typée du hub. **TBD :** à trancher à la spec du second lot ; ne bloque pas le lot 4. ~~Arbitré le 2026-12-03 : sink en té~~ — **revu le 2026-12-03 (user instruction) : soldé sans besoin.** Le déclencheur PostgreSQL marque la ligne à revectoriser à toute écriture et la recherche réconcilie sa portée avant de chercher (`OI-2`, `miryad-core/embedding#DEC-14`) : aucun chemin ne dépend de `MemoryChanged` ; rien ne change dans `natives`.
- **OI-12:** **Bornes** (numérotée OI-10 à l'origine, renumérotée le 2026-12-03 : doublon). Nombre et durée de la vectorisation à la recherche, comportement quand des lignes restent en attente après la borne (le résultat ne peut pas le signaler), taille du cache de skills. **TBD :** à la spec du second lot. **Arbitré le 2026-12-03 (user instruction) :** la réconciliation lancée par une recherche vectorise au plus **50** lignes en attente de la portée, dans le délai du fournisseur, puis la recherche porte sur ce qui est indexé ; s'il en reste, une trace serveur le dit et le step planifié les rattrape. Cache des vecteurs de skills : LRU de **1 024** entrées par processus.
