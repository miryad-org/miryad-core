# Solution Design: Délégation dans les sessions interactives

## Objective

Permettre à l'agent principal d'une session interactive `Work` de déléguer des tâches à des sous-agents batch et de se faire notifier par des watchers et des minuteurs, en montant dans l'hôte les mécanismes de `lymaille` (`agent-sessions/delegation`) que les sessions n'assemblent pas aujourd'hui.

## Scope and Non-goals

- **Ouverte le 2026-12-06** (user instruction), à la demande de l'hôte `vanyline` : des sessions interactives avec des LLM, hors Matrix, qui ne peuvent pas fonctionner sans délégation. Dans la 0.5.0 (`DEC-1`) ; **rien n'est spécifié ni implémenté**. Solde la part « délégation » de `miryad-core/memoire-semantique#OI-9`.
- Couvre : le module `delegate` de l'agent principal et le module `result` du sous-agent ; le lanceur de sous-agents de l'hôte ; le limiteur de requêtes simultanées par profil de modèle ; le registre des runs et sa persistance avec la session ; les watchers, les minuteurs et les sources d'événements fournies par `lymaille` ; l'avance périodique (`tick`) ; le relais des événements de délégation vers les flux de la session ; le module `todo` qui nourrit une source d'événements et que les sous-agents portent déjà ; l'épinglage d'une session armée et ses bornes ; le tour lancé par un watcher ; la pompe des notifications MCP.
- **Non-goal :** l'outil d'inspection `rhai_prod_inspect` pour les sessions `Work` (`DEC-4`). Les sessions `Config` le gardent, inchangé.
- **Non-goal :** un compteur de requêtes partagé entre réplicas (`DEC-3`, `CON-3`).
- **Non-goal :** le MessageBoard de `lymaille` (idée réservée sans cas d'usage) ; le montage de modules amont dans un script.
- Inclus (arbitré le 2026-12-06) : le lancement automatique d'un tour par un watcher (`FR-9`, `DEC-5`) et le relais des notifications des serveurs MCP du contexte vers les watchers (`FR-10`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-4`, `CON-5` ; `miryad-core/lymaille#FR-4`, `FR-9`, `FR-11`, `DEC-24` ; `miryad-core/workflow` (l'assemblage batch du pas `subagent`, réutilisé). Côté `lymaille` : `agent-sessions#BR-2`, `BR-6`, `BR-8`, `DEC-4`, `DEC-8` et `agent-sessions/delegation#FR-1` à `FR-15`.

## Current State and Target State

- **État :** les sessions interactives n'enregistrent ni `delegate`, ni watchers, ni minuteurs, ni `todo`. Seul le pas de workflow `subagent` exécute un sous-agent, en run batch autonome ; une session `Config` ne délègue pas (`agent-sessions#BR-8`).
  Observed in: `src/lymaille/interactive/assemble.sdd`, `src/workflow/subagent_step.sdd`, 2026-12-06.
- **`lymaille` 0.6.0 livre tout le domaine** (publiée le 2026-12-06, #31 et #32) : `delegate_module`, `result_module`, `RunRegistry` (handles, annulation propagée, restauration), `InferenceLimiter` (`tick`, compteur local ou trait `RequestCounter`), `EventHub`, `TimerSource`, `WatcherSet`, `UserInbox`, `run_batch`, `SessionState` qui persiste watchers, minuteurs et handles de runs, `McpConnector::try_next_notification` (non bloquant). Elle n'exécute rien seule : l'hôte fournit le `SubagentLauncher`, appelle l'avance périodique, persiste l'état de session et branche les sources. La façade `SessionHost` offre ce pilotage (`with_events`, `with_mcp_pump`, `tick` → `TickReport`/`TurnLaunch`, `restore_delegation`) mais **n'est pas utilisable par miryad aujourd'hui** (`OI-6`, `DEC-7`).
  Source : `lymaille` 0.6.0 (tag `v0.6.0`), `src/delegation/*.rs`, `src/host.rs`, `src/host.sdd`, `src/session/state.rs`, `dsd/agent-sessions/delegation.md`, lus le 2026-12-06.
- **Cible :** une session `Work` dont l'agent principal déclare des sous-agents délègue, attend ou lit un résultat, annule, arme un watcher ou un minuteur ; tout est persisté avec la session et repris à la restauration.

## Functional Requirements

- **FR-1 - MUST:** Une session `Work` monte `delegate` pour son agent principal quand la définition de l'agent déclare des sous-agents ; ce module n'existe jamais dans le moteur d'un sous-agent ni dans une session `Config`.
    - **Source:** `agent-sessions/delegation#FR-1`, `FR-2` ; `agent-sessions#BR-8` ; user instruction, 2026-12-06
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Un sous-agent lancé depuis une session s'exécute sous le **principal de la session** : il n'a jamais de droit que l'utilisateur n'a pas. Son assemblage réutilise celui du pas `subagent`, sans le dupliquer.
    - **Source:** `miryad-core#CON-4` ; `miryad-core/workflow` ; **ASSUMPTION** : l'assemblage batch est réutilisable tel quel par un lanceur, à confirmer à la spec
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** Le nombre de requêtes simultanées vers un moteur d'inférence est limité par le profil de modèle de la session, avec un compteur **local au processus** ; l'agent principal reçoit la capacité réelle de sous-agents parallélisables. La limite est un plafond par processus, pas par déploiement (`CON-3`).
    - **Source:** `agent-sessions/delegation#FR-11`, `FR-13` ; user instruction, 2026-12-06 (`replicas = 1`)
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Les handles de runs en cours, les watchers et les minuteurs sont persistés avec la session. À la restauration, un run non terminé produit un événement de fin « interrompu » qui porte la référence de sa session, et une échéance manquée se déclenche une fois.
    - **Source:** `agent-sessions/delegation#FR-12`, `FR-14`
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Un watcher ou un minuteur arme une notification injectée dans le tour suivant de la session. Les sources fournies par `lymaille` (fin d'un sous-agent, changements de `todo` et de `Memory`, minuteurs ; les notifications des serveurs MCP si le montage les relaie) sont branchées ; le prédicat reste évalué dans le moteur isolé de `lymaille`.
    - **Source:** `agent-sessions/delegation#FR-8`, `FR-10` ; user instruction, 2026-12-06 (délégation complète)
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** Une session qui porte un run de sous-agent en cours, un watcher ou un minuteur armé n'est pas déchargée par l'expiration d'inactivité (`idle_ttl`) tant que cet état dure ; ce délai ne fait jamais perdre un run actif. Le nombre de sessions épinglées par processus et la durée d'un épinglage sont bornés, par des valeurs que l'hôte règle (`DEC-2`) ; au-delà, la session retombe sur le rattrapage de `FR-4` et une trace le dit.
    - **Source:** user instruction, 2026-12-06 (`DEC-2`)
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** Les événements de délégation (démarrage et fin de run, notification de watcher) sont relayés sur le flux de la session sous une forme **typée**, dans la limite de taille des événements de session ; la tâche confiée au sous-agent et son résultat n'y figurent jamais, comme dans `LaunchRequest`.
    - **Source:** `agent-sessions/delegation#FR-6` ; `src/lymaille/interactive/event.sdd` (aujourd'hui `SessionEventKind::Other { name }`)
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** Le module `todo` est monté dans les sessions `Work` : les sous-agents en portent déjà un (`agent-sessions/delegation#FR-3`) et ses changements sont une source d'événements par défaut.
    - **Source:** `agent-sessions/delegation#FR-3`, `FR-10` ; **ASSUMPTION** : `todo` n'ajoute pas de surface hors de la session, à confirmer à la spec
    - **Verified by:** `AC-5`

- **FR-9 - MUST:** Un watcher dont l'action est `LaunchTurn` fait lancer un tour de l'agent principal de sa session avec le message fixe posé à sa création, **sous le `subject` de la session** (le principal est reconstruit, `CON-2`), par le même `SessionManager` que le tour d'un humain. Les garde-fous de `DEC-5` s'appliquent.
    - **Source:** `agent-sessions/delegation#FR-8` (« demander à l'hôte d'en lancer un ») ; user instruction, 2026-12-06
    - **Verified by:** `AC-8`

- **FR-10 - MUST:** Les notifications que les serveurs MCP du contexte de la session émettent alimentent la source d'événements des watchers de cette session : le pilote de l'hôte (`DEC-7`) draine à chaque avance périodique, **sans attendre** (`McpConnector::try_next_notification`), les connecteurs des clients montés et notifie chacun de leurs événements au concentrateur sous la source `mcp`, après masquage des paramètres par le `Redactor` de la session ; le contenu d'une notification n'entre jamais dans une trace, un événement de session ni le prompt (un watcher n'injecte que son texte fixe).
    - **Source:** user instruction, 2026-12-06 ; `lymaille` 0.6.0, `src/modules/mcp.rs` (`McpNotification`, `try_next_notification`), `src/modules/mcp_client.rs`, `src/host.sdd` (`with_mcp_pump`, règle de masquage)
    - **Verified by:** `AC-9`

## Design Decisions

- **DEC-1 - Dans la 0.5.0, avant le tag** (2026-12-06)
    - **Context:** monter la délégation ajoute des dépendances à `AssembleDeps` et à `SubagentDeps` ; or `miryad-core/lymaille#OI-15` (modules amont, tâche L1) casse déjà ces littéraux pour la 0.5.0 non publiée.
    - **Decision:** la délégation rejoint la 0.5.0, avec L1 et le pont Matrix (`miryad-core/matrix`). Les nouvelles dépendances forment **un seul** champ (`Option` ; `None` laisse le comportement actuel), pour que la suite n'en casse plus.
    - **Consequences:** rupture de littéral notée au CHANGELOG ; le tag attend ce lot ; la tâche R est rouverte.
    - **Source:** user instruction, 2026-12-06

- **DEC-2 - L'état armé épingle la session en mémoire, avec des bornes** (2026-12-06)
    - **Context:** un minuteur ou un run ne s'exécute que dans un processus qui a la session chargée ; `idle_ttl` (30 min) la déchargerait.
    - **Decision:** `FR-6`. Sans état armé, le déchargement reste inchangé ; avec, la session reste chargée et le rattrapage de `FR-4` ne sert qu'au redémarrage ou au dépassement d'une borne. Plafond de sessions épinglées par processus et durée maximale d'épinglage : valeurs par défaut conservatrices, réglées par l'hôte (valeurs fixées à la spec).
    - **Consequences:** la mémoire d'un processus croît avec le nombre de sessions armées, dans la limite du plafond ; au-delà, retour au rattrapage, sans perte (le run non terminé devient « interrompu »).
    - **Source:** user instruction, 2026-12-06

- **DEC-3 - Compteur local, un réplica** (2026-12-06)
    - **Decision:** `LocalCounter`, `replicas = 1` pour la prochaine livraison, documenté (`CON-3`) ; le trait `RequestCounter` de `lymaille` reste la couture d'un compteur partagé, additif.
    - **Source:** user instruction, 2026-12-06

- **DEC-5 - Garde-fous du tour lancé par un watcher** (2026-12-06)
    - **Context:** un tour automatique est un chemin d'exécution sans appelant humain : il consomme des jetons d'inférence, peut armer d'autres watchers (boucle) et se déclenche en rafale si la source émet vite.
    - **Decision:** (a) un tour déjà actif sur la session (`TurnGate`) ne s'interrompt pas : le lancement est **différé**, et les lancements en attente se **fusionnent** en un seul ; (b) un **intervalle minimal** entre deux tours automatiques d'une session et un **plafond horaire** par session, valeurs par défaut conservatrices réglées par l'hôte ; (c) un tour automatique est **marqué** comme tel dans les événements de session, avec le watcher qui l'a lancé ; (d) le plafond atteint désarme le watcher et émet un événement, sans retentative muette.
    - **Consequences:** un agent qui s'arme en boucle est borné par (b) ; l'utilisateur voit pourquoi un tour a eu lieu ; un watcher désarmé doit être réarmé par l'utilisateur ou l'agent.
    (e) **Rôles MCP en auth `forward` d'un tour automatique** (précisé le 2026-12-06 après lecture de `mcp_mount.rs`, user instruction) : un tour sans humain n'a **pas de jeton d'utilisateur** (`token = None` à l'assemblage) ; un rôle `forward` ne monte que si l'**hôte** fournit lui-même un jeton (`LymailleHost::forward_token`, issue #82 : un hôte comme `vanyline` émet ainsi le jeton de son Owner), sinon il est retiré, avec une trace à **message fixe** qui signale un rôle retiré sans le nommer (aucun rôle, serveur, sujet ni tâche dans une trace) ; un toolset qui dépend d'un rôle retiré fait échouer le run par « unknown module » (échec fermé, avant tout tour : dégrader en retirant aussi ce toolset est un point ouvert). La crate ne conserve ni ne rejoue jamais un jeton d'utilisateur ; ce que l'hôte émet est sa décision.
    - **Source:** user instruction, 2026-12-06

- **DEC-6 - Les clients MCP s'ouvrent au chargement de la session épinglée** (2026-12-06)
    - **Context:** une notification MCP ne sort d'un client qu'une fois la connexion ouverte (premier appel ou listage) ; sans ouverture, un watcher sur la sandbox ne verrait rien avant le premier usage.
    - **Decision:** à l'épinglage d'une session, le pilote (`DEC-7`) ouvre les clients MCP de ses rôles (`FR-10`). Pour un rôle en auth `forward`, l'ouverture exige le jeton d'un tour humain : elle se fait quand la session est chargée par un humain (ouverture, message) ; une session restaurée **sans** humain (redémarrage du processus) n'ouvre que les rôles `static`, et les rôles `forward` s'ouvrent au tour humain suivant. Aucun jeton n'est conservé (`DEC-5` (e)).
    - **Consequences:** une connexion MCP par rôle et par session épinglée, bornée par le plafond de `DEC-2` (20 par défaut) ; après un redémarrage, un watcher sur une source `forward` reste muet jusqu'au retour de l'utilisateur ; à documenter dans le CHANGELOG.
    - **Source:** user instruction, 2026-12-06, retenue contre la recommandation « au mieux, rôles déjà connectés » ; lecture `forward` (jeton d'un tour humain) de l'assistant, **tranchée le 2026-12-07** : voir l'amendement ci-dessous
    - **Amendement du 2026-12-07 (user instruction, après la validation du lot 9)** : le connecteur d'un rôle `forward` monté avec le jeton **interactif de l'utilisateur** n'est jamais gardé pour la pompe : le jeton ne survit pas au tour (`DEC-5` (e)). Les notifications de ce serveur ne sont donc pas relayées aux watchers ; elles le sont en tour automatique ou avec un jeton émis par l'hôte (cas prévu pour `vanyline`). Remplace, pour ces rôles, « ils s'ouvrent au tour humain suivant » ; le masqueur de la pompe ne reçoit aucun jeton. À documenter au CHANGELOG

- **DEC-7 - Un pilote d'avance périodique propre à miryad, assemblage à la main** (2026-12-06, solde `OI-6`)
    - **Context:** `lymaille` 0.6.0 offre le pilotage de la délégation par la façade `SessionHost` (`tick`, `restore_delegation`, `with_events`, `with_mcp_pump`), mais pas sans elle, et la façade ne convient pas à l'assemblage par tour de miryad (`OI-6`).
    - **Decision:** miryad assemble à la main et porte un **pilote** par session épinglée (`DEC-2`) : il tient l'`EventHub`, le `WatcherSet`, le `TimerSource`, le `RunRegistry`, l'`InferenceLimiter` et l'`UserInbox` de la session entre les tours, et refait dans l'ordre de la façade une avance périodique (`FR-5`, `FR-10`) : limiteur, minuteurs, pompe MCP, puis évaluation des watchers, dont les `Inject` vont à la boîte de la session et les `LaunchTurn` au gestionnaire de sessions (`DEC-5`). `lymaille` 0.6.0 n'offre aucun crochet de fin de tour (seule la façade copie les watchers et minuteurs dans l'état, et seulement au montage) : le pilote est donc livré avec un **`SessionStore` décorateur** de miryad qui, avant chaque sauvegarde de l'état, y écrit les watchers, les minuteurs et les handles de runs du pilote (`SessionState::set_watchers`, `set_timers`, `set_run_handles`) puis délègue à `SeaSessionStore` : aucun watcher n'attend le montage suivant pour être persisté, et le pilote reste seul propriétaire de ces valeurs. La restauration relit watchers, minuteurs et runs **tout ou rien** : validation complète des trois avant tout remplacement (les minuteurs sur une source jetable), puis les runs d'abord — le registre refuse un sous-agent qui n'est plus déclaré, ce que miryad ne peut pas valider d'avance —, puis minuteurs et watchers, dont le remplacement ne peut plus échouer. Un registre de runs illisible n'écrit jamais une liste de handles vide à la sauvegarde.
    - **Consequences:** ~100 lignes qui reprennent la logique de `SessionHost::tick`, à retirer quand la façade deviendra utilisable (`sebt3/lymaille#29`, 0.7) ; la limite de capacité reste locale au processus (`DEC-3`).
    - **Source:** user instruction, 2026-12-06

- **DEC-4 - L'inspection reste propre à la session `Config`** (2026-12-06, solde la part « inspection » d'`memoire-semantique#OI-9`)
    - **Decision:** `rhai_prod_inspect` n'est pas monté dans les sessions `Work` : leur action passe par le serveur MCP du contexte, et la séparation des rôles (`agent-sessions#BR-8`) tient.
    - **Source:** user instruction, 2026-12-06

- **DEC-8 - Table des pilotes, boucle d'avance unique, registre reconstruit à l'inactivité** (2026-12-07, lot 9, user instruction)
    - **Context:** l'assemblage (`assemble.rs`) est refait à chaque tour alors que le pilote (`DEC-7`) doit survivre entre les tours ; le gestionnaire (`manager.rs`) n'a ni minuteur ni boucle (`sweep` ne tourne qu'au prochain accès) ; le `RunRegistry` reçoit ses sous-agents déclarés à sa construction.
    - **Decision:** (a) une **table des pilotes** (`DelegationSessions`, `src/lymaille/driver/sessions.sdd`) est l'**unique** champ ajouté à `AssembleDeps` (`DEC-1`) : l'assemblage y crée le pilote de la session au premier tour, le retrouve ensuite, et y tient l'épinglage (`DEC-2`) ; (b) **une seule tâche `tokio` par processus**, lancée par `SessionManager::new`, avance tous les pilotes épinglés toutes les `tick_interval` (5 s) et s'arrête quand le dernier clone du gestionnaire disparaît ; elle est testable pas à pas par `tick_once` sans attente réelle ; (c) le **registre de runs est figé** pour la vie du pilote (amendé le 2026-12-07, user instruction : la reconstruction à l'inactivité, d'abord retenue, perdait des résultats de runs, la numérotation, les événements en attente et le plafond des tours automatiques, faute d'API amont) : une définition modifiée s'applique au pilote suivant, avec un avis tant que les listes diffèrent ; chaque pilote construit son registre sur un parent unique `<session>-<uuid>` (`lymaille` renumérote `run-N` après redémarrage), de sorte que les sessions de runs sont uniques **et connues du registre**, les événements gardant l'identifiant de la session par un adaptateur (user instruction, 2026-12-08 ; un suffixe posé par le lanceur, d'abord retenu, faisait désigner à `RunInterrupted` une autre session) ; (d) les connecteurs MCP des rôles montés au dernier tour restent tenus par la session (pompe, `FR-10`) jusqu'au tour suivant, **sauf** ceux qui portent le jeton interactif de l'utilisateur (amendement de `DEC-6`) ; la todo de la session est écrite dans l'état à chaque sauvegarde (`lymaille` 0.6.0 ne le fait pas ; user instruction, 2026-12-07) ; un état que la restauration refuse n'est **jamais écrasé** : les runs d'un sous-agent retiré sont écartés seuls, tout autre refus préserve l'état persisté tant que le pilote vit (user instruction, 2026-12-07) ; (e) un tour automatique se monte par `assemble_auto_session` (jeton `None`, `DEC-5` (e)) : un rôle `forward` sans jeton fourni par l'hôte est **retiré avec une trace fixe**, même s'il est requis (la dégradation d'un toolset qui en dépend reste échec fermé).
    - **Consequences:** une tâche de fond par processus (arrêt propre à tester) ; l'expiration d'un épinglage (4 h) ou son refus (plafond) laisse la session déchargeable : l'état écrit à la **dernière sauvegarde** est celui que la restauration relit (`FR-4`) ; un tour automatique d'une session de salle Matrix répond dans le flux de la session, pas en salle (limite consignée, `chat/bridge.sdd`) ; une demande de tour automatique perdue par une course avec un tour humain (`Conflict`) est abandonnée avec une trace fixe (la source se redéclenchera).
    - **Source:** user instruction, 2026-12-07 (tâche tokio unique ; découpage en runs de 2 à 5 cases ; registre figé et identifiant de sous-session unique après la validation de G-d ; todo illisible remplacée par la première tâche neuve)
- **DEC-9 - L'armement passe par le module `watch` de `lymaille`** (2026-12-08)
    - **Context:** à la réalisation du lot 9, rien ne permettait d'armer un watcher ni un minuteur : `lymaille` 0.6.0 n'avait aucun module pour l'agent et miryad aucune surface pour l'hôte. `FR-5` et `FR-9` tournaient à vide.
    - **Decision:** `lymaille` 0.7.0 livre le module `watch` (`agent-sessions/delegation#FR-16` à `FR-18`) ; miryad le monte avec `delegate` et `todo`. L'hôte règle les bornes et l'autorisation des tours automatiques par `DelegationSessions::with_watch` ; refusés par défaut. Les garde-fous de `DEC-5` s'appliquent à ce que l'agent arme. L'agent peut retirer tout watcher de sa session.
    - **Amendement du 2026-12-09 (user instruction, après la validation du run W)** : (a) la source `workspace` (todo et Memory, `FR-5`) est branchée par un doublon du `EventSink` des modules `todo` et Memory vers le concentrateur du pilote ; (b) l'état de délégation refusé ne monte pas `watch` (l'armement serait perdu sans avertissement) ; (c) les sources déclarées par l'hôte sont refusées tant que miryad n'offre aucune voie de notification ; (d) l'interrupteur des tours automatiques de l'hôte révoque aussi les watchers de tour persistés ; (e) les noms natifs de `lymaille` sont tous réservés aux modules d'hôte.
    - **Consequences:** `watch` est un nom réservé (toolset et rôle MCP) ; la 0.5.0 exige `lymaille` 0.7.0.
    - **Source:** user instruction, 2026-12-08

## Constraints and Pitfalls

- **CON-1:** Le module de délégation n'existe pas dans le moteur d'un sous-agent : garanti par le type de session (`lymaille`), jamais par une vérification à l'exécution. Le lanceur ne doit pas l'y réintroduire.
- **CON-2:** Une session ne persiste que le `subject` de son utilisateur ; le principal est reconstruit à chaque appel (`miryad-core/lymaille#DEC-24`). Un run restauré et un watcher rejoué se relisent donc sous les **droits courants**, pas ceux d'avant.
- **CON-3:** `replicas = 1` : `lymaille` ne détecte aucun conflit entre processus (dernier `save` gagne) et le compteur de requêtes est local ; deux réplicas doubleraient la limite du profil et pourraient écraser l'état d'une session. À documenter dans le CHANGELOG et le README.
- **CON-4:** La tâche confiée à un sous-agent est une entrée : elle ne va dans aucun événement, erreur ni trace (`LaunchRequest`). Exception (issue #125, arbitrée le 2026-12-14) : le source d'un événement `script`, rendu au seul propriétaire de la session, peut contenir la tâche que l'agent y a écrite.

## Acceptance Criteria

- **AC-1:** Une session `Work` dont l'agent déclare des sous-agents expose `delegate` ; une session `Config` et un sous-agent ne l'exposent pas.
- **AC-2:** Un sous-agent lancé depuis une session ne lit que ce que le principal de la session lit.
- **AC-3:** Avec un profil à 8 requêtes dont 2 consommées au démarrage, l'agent principal annonce 5 sous-agents ; une neuvième requête simultanée est mise en file.
- **AC-4:** Une session sauvegardée avec un run en cours puis restaurée reçoit un événement « interrompu » ; une échéance de minuteur manquée se déclenche une fois, avec son retard.
- **AC-5:** Un watcher dont le filtre accepte un événement injecte une notification au tour suivant ; un filtre qui refuse n'injecte rien ; un changement de `todo` alimente la source correspondante.
- **AC-6:** Une session avec un run en cours n'est pas déchargée par l'inactivité ; sans état armé, elle l'est.
- **AC-7:** Les événements de délégation d'une session sont typés sur son flux ; ni la tâche ni le résultat n'y figurent.
- **AC-8:** Un watcher `LaunchTurn` lance un tour sous le `subject` de la session ; un tour déjà actif le diffère, des lancements en attente se fusionnent, et le plafond atteint désarme le watcher avec un événement.
- **AC-9:** Une notification émise par un serveur MCP du contexte atteint les watchers de la session ; son contenu n'apparaît dans aucune trace.

- **CON-5:** **Un tour actif au plus par identifiant de session et par processus** (`lymaille`, verrou de tour par défaut, `agent-sessions/session#FR-4`). Le registre de runs dérive l'identifiant de session d'un run de `<parent de registre>-<run>`, le parent étant unique par pilote (`DEC-8`) : deux lancements concurrents sous le même parent et le même run (possible seulement en reprise ou dans un test) se heurtent à `TurnActive` et le lancement échoue (fail closed, `Err(Launch)`). En production, une reprise d'un run dont la session aurait encore un tour actif échoue de même. Dans les tests, un identifiant de session **unique par test** est obligatoire (fixture `parent(tag)` de `src/lymaille/driver/launcher.rs`).
- **CON-6:** **Aucun test ne doit installer un subscriber `tracing`** (global ou local) : le test global de `src/workflow/rhai_step.rs` rend le test voisin qui capte des traces par `set_default` bloquant dans la suite `workflow::` complète (cause non élucidée, reproduite le 2026-12-06 sur deux tests). Un message de trace fixe se prouve par une fonction pure à part (`warn_role_dropped` de `subagent_step.rs`).

## Open Issues

- **OI-1:** **Soldé le 2026-12-06 (user instruction)** : garde-fous du tour automatique (`DEC-5`) par défaut à **10 s** d'intervalle minimal et **60 tours par heure** et par session, réglables par l'hôte. Risque connu : une boucle fait jusqu'à 60 appels d'inférence avant d'être coupée ; la valeur est celle du développeur principal, retenue contre la recommandation de 60 s et 10 tours par heure.
- **OI-2:** **Soldé le 2026-12-06 (user instruction)** : épinglage (`DEC-2`) par défaut à **20 sessions** par processus et **4 h** par épinglage, réglables par l'hôte. **TBD :** mesurer à la spec l'empreinte d'une session chargée avec ses connexions MCP (`DEC-6`) pour confirmer que 20 tient dans la mémoire du pod.
- **OI-3:** **Soldé le 2026-12-06** par `lymaille` 0.6.0 (`sebt3/lymaille#31`) : `SessionState` porte les minuteurs (`timers()`, `set_timers`) et `TimerSource::to_values` / `restore_values` les écrivent et les relisent ; une échéance manquée se déclenche une fois, avec son retard. Énoncé d'origine : aucun emplacement pour les minuteurs dans l'état de session de `lymaille` 0.5.2.
- **OI-4:** **Soldé le 2026-12-06 (`lymaille` 0.6.0)** : la pompe MCP n'est pas une tâche qui attend. `McpConnector::try_next_notification` est synchrone et non bloquant (`None` quand rien n'est prêt, y compris par défaut) ; c'est l'avance périodique de l'hôte qui l'interroge (`FR-10`, `DEC-7`) : elle ne peut ni tourner à vide ni bloquer. La file des notifications d'un `RmcpConnector` est bornée (256) et jette les plus récentes quand elle est pleine ; une notification peut aussi être seulement retardée quand une autre tâche tient le verrou de la file. `mount_role` (`src/lymaille/mcp_mount.rs`) construit le connecteur avant de le donner à `mcp_module` : l'amendement de `src/lymaille/mcp_mount.sdd` fait garder un `Arc` du connecteur au pilote. La connexion s'ouvre au premier appel ou listage, d'où `DEC-6`.
- **OI-6:** **Soldé le 2026-12-06 (user instruction) par `DEC-7`** : assemblage à la main et pilote d'avance périodique propre à miryad. Constat à la lecture de `lymaille` 0.6.0 : la façade `SessionHost` monte une seule fois (un second `runner` sur la même façade rend `InvalidToolset`, alors que miryad assemble à chaque tour), tient un limiteur par façade, ne récolte les watchers et minuteurs qu'au montage (un watcher posé en cours de tour n'est persisté qu'au montage suivant), et sa mémoire passe par `with_memory_store` à portées implicites que `sebt3/lymaille#29` ne corrige qu'en 0.7 ; son `tick` n'est pas appelable sans elle.
- **OI-5:** **Soldé le 2026-12-07 (user instruction, lot 9)** : forme typée des événements (`FR-7`). `lymaille` 0.6.0 n'émet que `RunEnded` (déjà typée) et `RunInterrupted` (jusqu'ici `Other`) pour la délégation : le lot 9 type `RunInterrupted { run, session }` (miroir) et ajoute deux variantes **propres à miryad**, publiées par le gestionnaire : `AutoTurnStarted { watchers }` (`DEC-5` (c)) et `WatcherDisarmed { watcher }` (`DEC-5` (d)), toutes exportées en TypeScript par `export_typescript`. **Écart assumé avec la lettre de `FR-7`** : aucun événement de *démarrage* de run ni de *déclenchement* de watcher n'existe en amont, et l'hôte n'en invente pas ; le démarrage se lit dans l'appel `delegate` du tour, l'injection dans le tour suivant. Si l'hôte `vanyline` les réclame, ce sera une demande amont (`lymaille` 0.7) et une variante additive. Spec : `src/lymaille/interactive/event.sdd`.

## References

- `miryad-core/lymaille` ; `miryad-core/memoire-semantique#OI-9` ; `miryad-core/workflow` (pas `subagent`).
- `lymaille` 0.6.0, `dsd/agent-sessions/delegation.md`, `dsd/agent-sessions/session.md`.
- `vanyline`, `dsd/app/sessions.md` (hôte consommateur ; la délégation n'y est pas encore écrite).
