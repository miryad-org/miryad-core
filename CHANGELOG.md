# Changelog

Format inspiré de [Keep a Changelog](https://keepachangelog.com/fr/1.1.0/). L'API reste
instable avant `1.0` : un changement de version mineure peut être cassant.

## [0.15.0] — 2027-01-01

Liste des tâches dans l'événement `todo_changed` et dans l'historique, todo masquée au stockage,
durée du raisonnement à la relecture.

### Ruptures

- **`SessionEventKind::TodoChanged`** porte la liste COMPLÈTE des tâches après le changement
  (`items: Vec<TodoEntry>`, dans l'ordre de la liste) — la variante sans champ est remplacée : un
  `match` exhaustif ou une construction littérale est à compléter. `TodoEntry`
  (`{ id, text, status }`) est exporté en TypeScript ; le texte des tâches est masqué comme le
  reste des événements. L'événement amont `EventKind::TodoChanged` n'a pas de champ : la conversion
  `From<&Event>` ne rend qu'une liste vide, la liste étant injectée à l'assemblage.
- **`SessionEventKind::ReasoningDelta`** gagne le champ optionnel `duration_ms` (omis du JSON quand
  il est absent ; un `match` exhaustif ou une construction littérale est à compléter). Seule la
  relecture de l'historique le porte, repris du raisonnement persisté par `lymaille` 0.12.0 ; le
  flux direct ne l'a jamais.
- **`lymaille`** 0.12.0.
- **Journal** : les événements `todo_changed` enregistrés par une version antérieure, sans `items`, ne se relisent
  plus (comptés dans `missed`).
- **`McpGrant`** (hôte applicatif, `LymailleHost`) gagne le champ optionnel `request_timeout`
  (`Option<Duration>`) — le délai de requête voulu par l'hôte pour ce serveur MCP ; toute
  construction littérale du type est à compléter. Le délai de requête du connecteur monté est la
  valeur du grant si elle est posée, sinon le défaut de 30 s ; le champ n'est ni secret ni tracé
  (`Debug` du grant toujours opaque).

### Ajouts

- **Conversations** : le corps d'historique porte `todo` — la liste persistée des tâches de la
  session (`TodoEntry`, masquées comme le reste de l'historique), vide quand il n'y en a pas ou
  qu'elle est illisible.
- **Conversations** : le `reasoning_delta` rendu par l'historique porte `duration_ms` quand le
  raisonnement persisté porte une durée (`lymaille` 0.12.0) ; la clé est absente quand la durée est
  inconnue (états antérieurs au format qui la porte).

### Corrections

- **Todo** : le texte des tâches est masqué par le redactor de la session **avant** d'être écrit
  dans l'état persisté — la relecture de l'historique ne rend jamais un secret que le direct
  masquait.

## [0.14.0] — 2027-01-01

Connecteurs fournis par `miryad-connectors` 0.1 : System One, Prometheus, Loki et flux ne passent plus par `vynil-core`.

### Ruptures

- **`QueryClient`** et les connecteurs `prometheus`, `loki`, `feeds` viennent de `miryad-connectors` 0.1 et non plus de
  `vynil-core`, qui passe en 0.11. Les noms de features `prometheus`, `loki`, `lymaille-feeds` ne changent pas ; en
  revanche le type reçu par l'hôte change de crate : `RhaiStep::with_prometheus`, `RhaiStep::with_loki`,
  `UpstreamModules::with_prometheus` et `UpstreamModules::with_loki` prennent un
  `miryad_connectors::query_client::QueryClient` au lieu du `vynil_core::query_client::QueryClient`. L'identité client
  globale se pose toujours avant toute requête réelle — `miryad_connectors::set_client_name` est la même fonction que
  `vynil_core::set_client_name` (ré-export).
- **`systemone`** : le module devient le ré-export de `miryad_connectors::systemone`. Les chemins
  `miryad_core::systemone::{SystemOneClient, SystemOneConfig, SystemOneRequest, SystemOneResponse, SystemOneError}`
  ne changent pas, mais les types sont ceux de `miryad-connectors` ; les modules `systemone::client` et
  `systemone::error` sont supprimés.
- **`lymaille`** 0.11.0 (tant qu'il n'est pas publiée, la dépendance porte aussi `path = "../lymaille"` et `path = "../miryad-connectors"`, retiré avant
  toute publication).
- **`McpRequest`** (hôte applicatif, `LymailleHost`) gagne le champ `session` — l'identifiant de la session qui assemble ;
  toute construction littérale du type est à compléter. Les fonctions qui portaient le contexte et le rôle prennent la
  session entre l'appelant et le contexte : `mcp_access::resolve_role`, `mcp_access::forward_token` et
  `SeaHostMcpAuth::new` ont un paramètre `session` de plus ; `LymailleHost::resolve_mcp` et `forward_token` reçoivent un
  `McpRequest` déjà porteur.

### Ajouts

- **Instructions de l'hôte** : `LymailleHost::session_instructions(sujet, contexte)` rend le texte que l'application hôte
  donne à la session ; il rejoint le prompt système après le gabarit de la définition, sous le titre
  `## Instructions du projet`, masqué par le redactor de la session et borné à 32 Kio (coupe sur une frontière de
  caractère, marquée), jamais interprété comme gabarit. Défaut `None` : les hôtes existants compilent sans changement et
  leur prompt est inchangé. Une panne de l'hôte fait échouer le tour, avec un message fixe.
- **Session d'un rôle MCP** : chaque requête posée à l'hôte (`resolve_mcp`, `forward_token`) porte l'identifiant de la
  session qui assemble. La décision est relue à chaque assemblage de tour : un rôle pourvu en cours de session est
  utilisable au tour suivant, sans rouvrir la session.
- **Conversations** : `GET /conversations?q=<requête>` restreint la liste aux sessions dont le titre ou un message d'utilisateur ou d'assistant contient la requête — casse ignorée, appliquée avec les autres filtres avant la limite ; 256 caractères au plus, `q` vide ne filtre pas.
- **Conversations** : `POST /conversations/delete` supprime une sélection (`{ "ids": [..] }`, 500 identifiants au plus) ou par âge (`{ "older_than_days": n }`, `n ≥ 1`) — sous-sessions comprises ; la réponse rend le nombre supprimé et les identifiants des sessions dont un tour est actif, qui ne sont pas supprimées.
- **Conversations** : `GET /conversations/{id}/history` rend en plus `subagents` — la carte (`{ session, agent }`) de chaque session de sous-agent de la conversation (identifiants `<id>-…` du même sujet), dans l'ordre de création ; liste vide sans sous-agent. L'historique d'une de ces sessions se relit par son propriétaire.
- **Sous-agents délégués** : un run délégué depuis une conversation dispose de 200 inférences par tour (8 auparavant) et d'une heure — 3600 s (8 minutes auparavant) ; le défaut d'un step de workflow reste inchangé.
- **Sous-agents délégués** : leur sous-conversation se lit dans le magasin pendant qu'ils travaillent — le runner sauvegarde à chaque étape (`lymaille` 0.11.0) ; le pas de workflow ne change pas.
- **Agent externe** : un hôte conduit lui-même une conversation (`lymaille` 0.11.0) — `SessionManager::open_external(sujet, contexte, agent)` ouvre une session marquée externe (lue par `SessionState::is_external`, jamais par une étiquette ni un titre), `external_record` y range une transcription masquée par le redactor de la session, `external_pad` rend la définition `rhai_pad` et `external_run_pad` exécute un script Rhai hors tour (`TurnRunner::run_pad` : mêmes toolsets, mêmes droits, mêmes rôles MCP, sans appel au modèle ; une clé de fournisseur que le résolveur refuse n'interrompt pas l'assemblage sur ce seul chemin). Un tour ordinaire (`send`, `send_with_images`, reprise) est refusé sur une session externe à message fixe ; une session non externe est refusée aux fonctions `external_*` comme une session inconnue. `external_record` et `external_run_pad` d'une même session sont sérialisés par le gestionnaire (verrou par session, chargement compris) : un enregistrement demandé pendant un pad attend sa fin, aucune entrée n'est perdue ; chacune tient le permis de session d'un tour ordinaire (porte et `turn_lock`) — la session est vue « en tour » (suppression refusée) et ne peut pas réapparaître après suppression, un permis refusé répond `Conflict("turn active")`. Le `call_id` et le nom d'outil d'une entrée sont masqués par le même `redactor` que les textes. L'assemblage externe ne monte aucune surveillance — aucun pilote, donc ni pompe, ni inbox, ni modules : rien ne pourrait réveiller la session — et une session fermée est refusée aux fonctions `external_*` comme à `send`.
- **Agent externe — verrous** : la propriété, la marque externe et la fermeture sont contrôlées avant tout verrou, puis l'état est rechargé après le verrou et les permis. La table des verrous ne conserve que des références faibles aux verrous tenus ou attendus. Le signal de perte du bail partagé est transmis à l'assemblage du pad ; un bail perdu pendant un pad n'entraîne aucune sauvegarde.

## [0.13.0] — 2026-12-30

Session renouvelée sans rechargement, sous-agents visibles, images des outils, préfixes d'embedding.

### Ruptures

- **`SessionEventKind`** gagne la variante `SubagentStarted`, et `Script` le champ `inspection` (un `match` exhaustif ou une construction littérale sont à compléter).
- **`OidcLoginResult`** gagne `refresh_token` (structure littérale à compléter).
- **Serveurs MCP** : ajouter à `allowed_groups` un groupe inexistant est refusé à l'écriture. Une ligne qui en porte déjà un se relit et se met à jour.
- **`lymaille`** 0.10.0.

### Ajouts

- **Renouvellement de session** : `POST /auth/refresh` rend un cookie de session neuf à partir du cookie chiffré `miryad_refresh`, posé au callback. Il faut que le fournisseur rende un jeton de rafraîchissement : ajouter `offline_access` aux scopes demandés et au provider OIDC.
- **Sous-agents** : le démarrage d'un run est publié (`subagent_started`), et sa session se relit par son propriétaire.
- **Images des outils** : une image rendue par un outil MCP atteint un modèle qui voit ; sinon le résultat le dit. Les sous-agents délégués et les pas d'agent de workflow ne les voient pas. Une réponse MCP peut désormais peser 6 Mio (1 Mio auparavant).
- **Embeddings** : `EmbeddingProvider::embed_query` vectorise une question autrement qu'un document (corps par défaut : `embed`).
- **Inspection** : ses scripts sont marqués (`inspection: true`) en direct, et relus ainsi par `history?scripts=true`.

### Corrections

- **Sous-agent non délégable** : il n'est plus annoncé au modèle, et l'avis le nomme avec sa raison.
- **Renouvellement de session** : se connecter retire le cookie de rafraîchissement d'un précédent utilisateur quand le fournisseur n'en rend pas ; un fournisseur injoignable rend `502` sans déconnecter.
- **Inspection d'un serveur refusé** : le message nomme le serveur demandé et dit de le signaler au lieu de réessayer.

## [0.12.0] — 2026-12-29

### Ruptures

- **`matrix-sdk`** 0.20 (feature `matrix`) : corrige des alertes RustSec (messages envoyés en clair dans un salon chiffré neuf).
- **`lymaille`** 0.9.0.

### Ajouts

- **Inspection d'un serveur MCP** : `inspect::open_mcp(<serveur>)` décrit les outils d'un serveur sans le lier à un contexte et sans rien exécuter.

### Corrections

- **Notes de release** : la release GitHub reprend la section du changelog.

## [0.11.1] — 2026-12-28

### Corrections

- **Sous-agents délégués** : un toolset dont un module n'existe pas dans le sous-agent (`delegate`, module d'hôte) est omis avec un avis en tête de tâche, au lieu de faire échouer le lancement ; de même pour un rôle MCP retiré faute de jeton ou un module amont non configuré. Les droits ne changent pas. Le pas de workflow reste strict.

## [0.11.0] — 2026-12-28

Images dans les conversations, sous-agents réglés par l'hôte, types de contexte privés, recherche mixte des mémoires.

### Ruptures

- **`PurgeReport`** gagne `session_images` (structure littérale à compléter).
- **`lymaille`** 0.8.0.

### Ajouts

- **Images** : la route des messages accepte `images` (corps borné à 32 Mio sur cette route) ; elles sont rangées dans une table dédiée, relues par le modèle sur deux tours, et purgées avec leur session. Un modèle sans vision ou une image invalide est refusé avant le tour.
- **Délégation** : l'hôte fournit la liste des sous-agents et les cibles désignables ; un sous-agent peut travailler sur une cible désignée.
- **Types de contexte privés** : chacun crée les siens.
- **Mémoire** : recherche mixte, les mots exacts passent devant le sens ; les mots de moins de trois lettres ne déclenchent pas seuls la recherche par mots.

### Corrections

- **Types de contexte** : un type du catalogue se désigne par `G_<nom>`, le nom seul désigne un type privé, comme prévu à la conception. Un contexte personnel qui désignait un type du catalogue par son nom seul ne s'ouvre plus : écrire `G_<nom>`. Un type privé ne donne aucun droit de script.

## [0.10.0] — 2026-12-27

Embedding sans `pgvector` et modèle remplaçable à chaud, cross-signing du bot Matrix, agents personnels, routes de tableaux de bord.

### Ruptures

- **`embedding_reconcile_binding`** ne prend plus le service et rend toujours une liaison : le step est déclaré même sans fournisseur.
- **`DashboardsError`** gagne `ScreenRefused` (`MRD-DASHBOARDS-030`) et `ContextRefused` (`031`).

### Ajouts

- **Embedding** : une base sans l'extension `vector` migre et démarre ; `ensure_vector_schema` pose les colonnes une fois l'extension installée ; `EmbeddingService::set_provider` et `pending`. Seul un super-utilisateur fait créer `vector` par la crate : tout autre rôle, même autorisé (services managés), crée l'extension à la main, puis l'hôte appelle `ensure_vector_schema`.
- **#155** : le bot crée son identité de cross-signing et signe son appareil, sans jamais remplacer une identité existante (`MRD-MATRIX-019` si ses clés manquent).
- **#156** : `dashboard_routes` et `dashboard_widget_routes`, montées par l'hôte ; `WidgetService::execute_in`.
- `LymailleHost::allows_agent` : l'hôte peut accorder un agent personnel à l'ouverture d'une session.

## [0.9.0] — 2026-12-24

Skills visibles, inspection en session de configuration, jeton d'inférence par utilisateur, connexion OIDC plus robuste.

### Ruptures

- **`SessionEventKind::Skill`** : variante neuve ; un `match` sans bras `_` doit la traiter.
- **`RelayBody::Event`** porte un `Box<SessionEvent>` (forme JSON inchangée).
- **`build_auth`** et **`SeaMcpAuth::new_static`** prennent le sujet de l'utilisateur.
- **`lymaille`** 0.7.5.

### Ajouts

- **#151** : événement `skill` (recherche, liste, chargement), en direct et dans l'historique avec `?scripts=true`.
- **#152** : l'historique rend la durée et l'échec de chaque script.
- Sessions de configuration : outil `rhai_prod_inspect` (inspecter sans exécuter).
- `SecretResolver::resolve_for(reference, sujet)`, par défaut identique à `resolve`.

### Corrections

- **#153** : connexion OIDC — plus de connexion inactive réutilisée, une reprise sur échec de connexion, cause journalisée, page « Recommencer la connexion ».

## [0.8.0] — 2026-12-23

Thinking en direct et au rechargement, écriture des mémoires, salons privés et faux homeserver Matrix (issue #150).

### Ruptures

- **`matrix`, `MatrixError`** : trois variantes neuves non retryables — `UnknownUser`
  (`MRD-MATRIX-016`), `InsufficientRights` (`MRD-MATRIX-017`), `AliasTaken`
  (`MRD-MATRIX-018`). Un `match` sans bras `_` doit les traiter.

### Ajouts

- **#150** : `MatrixClient::ensure_room`, `MatrixClient::invite` et `MatrixClient::remove`
  (feature `matrix`) : salon privé chiffré, invitations et retraits, interrogés contre le serveur.
  `ensure_room` refuse (`AliasTaken`) un salon déjà rejoint sous l'alias s'il n'est pas chiffré.
  Limite connue : un salon où le processus a déjà envoyé en clair, puis chiffré après coup sans
  synchronisation, reste envoyé en clair jusqu'au redémarrage.
- **#150** : feature `matrix-test` (implique `matrix`) : `matrix::testing::FakeHomeserver`, un
  faux homeserver Matrix en mémoire qui écoute sur `127.0.0.1`, pour éprouver les hôtes sans
  homeserver ; destinée aux `dev-dependencies`, jamais dans un binaire de production.
- **Mémoires** : `POST /memories` (`201`, `409` si l'identifiant est pris) et
  `PUT /memories/{id}` (`200`, `404` si absente), types `MemoryCreate` et `MemoryUpdate`.

### Corrections

- `lymaille` 0.7.4 : le masqueur de secrets ne retient plus le flux, le texte arrive au fil de l'eau.
- Le raisonnement n'arrive plus après le texte de la réponse : le flux typé du fournisseur est
  transmis par les conversations et par les pas de sous-agent.
- L'historique rend le raisonnement persisté, borné au plafond effectif du processus.
- L'historique ferme chaque tour par `turn_ended`, après les appels d'outil de ce tour.

## [0.7.0] — 2026-12-22

Verrou de migration, lanceur de runs, mémoire lymaille par utilisateur, événements de raisonnement (`lymaille` 0.7.3) et durcissement issu de l'audit.

### Ruptures

- **`lymaille`, `SessionEventKind`** : quatre variantes neuves (`ReasoningDelta`, `TurnStats`, `ContextUsage`, `ContextCompacted`). Un `match` sans bras `_` doit les traiter.
- **`WorkflowError::ResponseTooLarge`** (`MRD-WORKFLOW-010`) et **`MRD-AUTH-014`** (jeton ou sujet vide) : variantes neuves d'enums exhaustifs.
- **`LymailleHost::shared_memory_reference`** : méthode neuve, avec une implémentation par défaut (`Ok(None)`), sans effet pour un hôte existant.
- Le raisonnement est activé par défaut (plafond `262 144` caractères, configurable par l'hôte).

### Ajouts

- **#142** : `up_locked`, la montée de migration prend un verrou consultatif PostgreSQL (délai 300 s) ; deux réplicas sur une base vierge ne se disputent plus la table de suivi.
- **#145** : trait `RunLauncher` (`triggers`), couture par laquelle l'hôte lance les runs déclenchés (événement ou créneau planifié), avec `LaunchOutcome` et `LaunchError::{Retryable, Permanent}`.
- **#144** : source et résultat expurgés des scripts dans l'historique (`?scripts=true`).
- **#146** : mémoire lymaille par utilisateur ; le niveau partagé est monté par la référence que fournit l'hôte, lecture et suppression REST (`/api/v1/lymaille/memories`) et fonctions Rust. Aucune mémoire n'est partagée entre utilisateurs.
- **#148** : `context` JSON opaque porté de `RunInput` à `workflow.run.finished`.

### Sécurité

- Jetons et sujets vides refusés ; verrou par utilisateur lors de la réconciliation des groupes ; `Debug` expurgés des types portant des secrets.
- Corps HTTP bornés (OIDC, SystemOne, Matrix, Restate) ; découverte Matrix durcie ; secrets des bancs e2e en permissions restreintes.

## [0.6.0] — 2026-12-16

Correctifs et ouvertures demandés par les hôtes, durcissement des steps `rhai`, erreurs Matrix exploitables, montée des dépendances, et les
connecteurs `prometheus`, `loki` et `diag` branchés selon les features demandées. Le dépôt passe à `github.com/miryad-org/miryad-core`.

### Ruptures

- **Features `lymaille-prometheus` et `lymaille-loki` supprimées, sans alias** : demander `prometheus` / `loki` avec `lymaille`.
  `lymaille-feeds` ne change pas.
- **`utoipa` 6 et `utoipa-swagger-ui` 10** (#34, #104) : une application qui dérive `ToSchema` doit monter avec la crate (MSRV 1.88).
- **`lymaille`, `Limits::max_open_per_user` retiré**, avec le refus `403 too many open sessions` (#126, #127, DSD `lymaille#DEC-37`).
  `idle_ttl` reste.
- **Enums d'erreur exhaustifs, variantes neuves** : `MatrixError` (`MRD-MATRIX-011` à `015`) et `DashboardsError` (`WriteRefused`). Un `match`
  sans bras `_` doit les traiter.
- **`lymaille`, `SessionEventKind`** : `TurnEnded` gagne le champ `code` (#124), `Script` les champs `script` et `script_truncated` (#125). Un
  hôte qui construit ces variantes, ou les filtre sans `..`, doit les ajouter.

### `prometheus`, `loki`, `diag`

Une feature par capacité, nommée comme dans `vynil-core` et `lymaille`, hors `default`. Seule, elle n'active que `vynil-core` (ni `lymaille`
ni `workflow`). `diag` est neuve : lecture de l'API de diagnostic des instances vynil.

- avec `workflow` : `RhaiStep::with_prometheus`, `with_loki`, `with_diag` montent le module dans les scripts de workflow. **Aucune politique
  d'accès** : tout auteur d'un script de workflow lit avec l'identité du client fourni.
- avec `lymaille` : `UpstreamModules::with_prometheus`, `with_loki`, `with_diag` (politique `HostAccess` obligatoire) pour les sessions et le step
  `subagent`, et `ScriptDeps::with_upstream` pour les scripts de `ScriptRunner`, widgets scriptés compris (module monté si les `script_grants`
  du type de contexte le nomment).

Le client est toujours fourni par l'application, unique pour elle : le RBAC de l'apiserver ne distingue pas les utilisateurs d'un client
`diag`. `diag` tire `k8s-openapi` avec la feature `latest` (comme la feature `k8s` de `vynil-core`) : un hôte qui fige une version
antérieure de Kubernetes ne compilerait pas.

### Ajouts

- `lymaille` : la liste des conversations rend `context` et `updated_at` et se filtre par `?context=` (#114) ; l'historique rend un seul
  `turn_ended` par tour (#122) ; un échec d'assemblage porte un `code` (#124) ; l'événement `script` porte le source exécuté, masqué et borné
  (#125) ; `LymailleHost::context_toolsets` ajoute des toolsets à un contexte stocké selon l'appelant (#116, défaut : aucun) ; la création
  d'une ressource n'exige plus `id`, `created_at` ni les colonnes dérivées (#128).
- `dashboards` : `DashboardsConfig::with_write_check`, contrôle de l'écran à la création avec l'identité de l'appelant (#115).
- `matrix` : `MatrixClient::reset_store` ; `validate_user_id` et `validate_room_id` (#132) ; renouvellement de la session importée (#133).

### Corrections

- Les agents enregistrés par `lymaille` 0.3 ne restent plus sans toolset après migration (#119).
- Les tableaux de bord d'un utilisateur supprimé sont supprimés avec lui, les orphelins existants purgés (#121).
- La liste de conversations d'un administrateur filtre par sujet avant d'appliquer la limite (#123).
- `matrix` : les erreurs transitoires du SDK sont rejouables (#129) ; jeton refusé, salon inaccessible ou seulement invité et magasin de
  chiffrement désaccordé sont distingués (#130, #131).
- `auth` : `ensure_token` rattrape la collision entre réplicas qui démarrent ensemble (#134).

### Sécurité et durcissement

- Steps `rhai` (#137) : `print` et `debug` partent dans les traces, bornés ; les imports sont confinés au `resolver_path` (ni chemin absolu
  sortant, ni lien symbolique sortant) ; un cycle ou une chaîne trop profonde d'imports rend une erreur au lieu d'abattre le processus.

### Dépendances

`lymaille` 0.7.2 (qui épingle `rmcp` 3.12.1), `vynil-core` 0.10.3, `openidconnect` 4.1, `jsonschema` 0.65, `rand` 0.10, `hmac` 0.13,
`sha2` 0.11 (les empreintes de tokens déjà en base restent valides), `zip` 9.

## [0.5.1] — 2026-12-12

Correctif de sécurité. Les hôtes en 0.5.0 sont invités à monter.

### Sécurité

- `lymaille` : un utilisateur non administrateur pouvait lire l'environnement du processus hôte (secrets compris) au moyen d'un
  toolset privé dépendant du module `host` (#118). Toutes les capacités brutes compilées de `lymaille` sont désormais fermées aux
  toolsets privés d'un non-administrateur.
- `lymaille` : un script exécuté par `ScriptRunner` (dont les widgets scriptés des tableaux de bord) pouvait importer des fichiers
  `.rhai` du serveur (#120). Tout `import` est refusé ; `print` et `debug` n'écrivent plus rien.

### Changements de comportement

- Un non-administrateur ne peut plus enregistrer, activer ni utiliser un toolset privé qui dépend d'un module brut (`host`, y compris
  ses fonctions de journal, `http`, `oci`, etc.). Une session dont le contexte nomme un tel toolset, déjà enregistré, est refusée.
- Les toolsets du catalogue (`G_…`) et de l'hôte (`H_…`) gardent leurs dépendances ; les modules d'hôte et les modules amont gardent
  la politique d'accès choisie par l'application.
- Les scripts d'hôte appellent les modules montés par leur nom qualifié (`resources::…`), sans `import`.

## [0.5.0] — 2026-12-10

Migration sur `lymaille` 0.7.0 et `vynil-core` 0.10.1 (DSD `miryad-core/lymaille#DEC-32`, `OI-19`), la mémoire et l'outil `skill` des
sessions d'agents et leur recherche sémantique (DSD `miryad-core/memoire-semantique`, deux lots), la délégation dans les sessions
interactives (DSD `miryad-core/delegation-sessions`), le fil Matrix vérifié et son pont vers le journal d'événements, et les Solutions
neuves `dashboards`, `events`, `triggers` (lot 1, corrigées par les lots correctifs C1 et C2), `notifications` et `feeds` (lot 2),
`embedding` (lot 3, avec ses correctifs pour `feeds`), la politique d'échec `on_failure` des steps de workflow (#26) et des enums d'erreur
exhaustifs.

### Ruptures

- **`workflow`, `StepDefinition`** : gagne le champ public `on_failure: OnFailure` (#26, DSD `miryad-core/workflow` `FR-22`, `DEC-16`). Un
  littéral de struct doit l'initialiser (`on_failure: OnFailure::default()`, soit `Fail`, le comportement d'avant). Le JSON des DAG ne
  change pas : un DAG sans ce champ se relit et se réécrit à l'identique.
- **Enums d'erreur exhaustifs** (DSD `miryad-core` `DEC-5`) : les dix-huit enums d'erreur publics sont exhaustifs — cinq étaient publiés avec
  `#[non_exhaustive]` (`LymailleError`, `MatrixError`, `StoreError`, `McpError`, `SystemOneError`), les treize autres sont nouveaux dans cette version —
  `DashboardsError`, `DashboardsFailure`, `EventsError`, `EventsFailure`, `TriggersError`, `TriggersFailure`, `NotificationsError`,
  `NotificationsFailure`, `FeedsError`, `FeedsFailure`, `EmbeddingError`, `EmbeddingFailure`, `ProviderError`, `McpError`, `MatrixError`,
  `StoreError`, `SystemOneError`, `LymailleError`. Un `match` de l'hôte sur l'un d'eux n'a plus besoin de bras `_` (un bras `_` devenu
  inutile est signalé par `unreachable_patterns`) ; en contrepartie, une variante ajoutée par une version future cassera la compilation de
  ce `match`, volontairement. Les structs `HostCall` et `MatrixMessage` gardent l'attribut.
- **`lymaille` 0.7.0** (au lieu de 0.3, feature `ts-rs` conservée) et **`vynil-core` 0.10.1** (au lieu de 0.9.1). Les types de `lymaille`
  vus par l'hôte changent : une définition d'agent ne porte plus aucun droit (`AgentDefinition::modules`, `Grants` et leurs dérivés
  disparaissent, `toolsets` devient `toolset_restriction` pour un sous-agent). Les lignes d'agents qui portaient un champ `modules`
  l'ignorent en lecture ; aucune reprise de données (feature `lymaille` jamais déployée).
- **Capacités brutes et toolsets de présentation** : `resources`, les `HostModule` de l'application et les modules MCP montés
  entrent dans un registre `Capabilities` construit à l'assemblage ; un LLM n'y accède que par un toolset qui les nomme en
  dépendance. Le droit d'accorder une capacité (`check_grants`) se contrôle désormais sur les **dépendances d'un toolset** (à la sauvegarde
  d'un toolset privé, puis à l'assemblage) et non plus sur la définition d'un agent. `ScriptGrants` garde sa forme `{ toolsets, modules }`.
- **Migrations `miryad_lymaille_*`** : une cinquième migration, `m20261122_000001_lymaille_toolset_provenance` (colonnes `managed_by`,
  `managed_version`, `managed_digest` sur `catalog_toolsets`), est ajoutée en fin de liste (`lymaille` : de quatre à onze entrées selon les features).
- **Matrix `send` en fil** : une racine de fil introuvable rend `EventNotFound` avant l'envoi (au lieu d'un envoi sans vérification).
- **`HookError`** (`resource`) : non constructible par littéral hors de la crate — le champ qui conserve la panne de base d'origine est
  privé, les constructeurs sont `HookError::new` et `HookError::with_code` ; `From<sea_orm::DbErr>` porte la panne nue et la conversion
  REST branche sur `into_database_error` (rupture assumée de la 0.5.0).
- **`workflow`** : `RunInput` (item `pub(crate)` du handler `run`, jamais exposé aux appelants) gagne le champ `workflow`
  (`Option<String>`, absent du corps JSON quand il est `None`) ; `client::trigger_run_named` est neuve, `trigger_run_keyed`
  (interne, née non publiée) reçoit `workflow` en 7ᵉ paramètre — sans impact pour un appelant venant de 0.4.x.
- **`workflow`** (`PeriodicJob`, neuf de la 0.5.0, sans impact pour un appelant venant de 0.4.x) : `interval` rend
  `Result<Option<Duration>, JobUnavailable>` et `tick` prend `due_ms` (`i64`) et rend `Result<(), JobUnavailable>` — signatures
  amendées en cycle de développement non publié.
- **`events`** (module neuf de la 0.5.0, sans impact pour un appelant venant de 0.4.x) : `EventConsumer::handle` rend
  `Result<Delivery, String>` (`Delivery::Done`, `Delivery::Deferred { until }`) ; le message d'erreur est journalisé par le dispatcher,
  jamais rendu ailleurs.
- **Migrations** : sept entrées ajoutées en fin de liste selon les features — `m20261124_000001_create_dashboards`
  (`miryad_dashboards`), `m20261124_000002_create_events` (`miryad_events`, `miryad_event_deliveries`),
  `m20261124_000003_create_triggers` (`miryad_workflow_triggers`), `m20261127_000001_create_trigger_firings`
  (`miryad_trigger_firings`), `m20261128_000001_create_notifications` (`miryad_notifications`,
  `miryad_notification_mutes`) et `m20261129_000001_create_feeds` (`miryad_feeds`, `miryad_feeds_subscriptions`,
  `miryad_feeds_entries`, `miryad_feeds_entry_states`) et `m20261130_000001_add_feed_entry_embedding` (colonnes
  d'embedding de `miryad_feeds_entries`, sous `feeds` et `embedding` combinés). `m20261124_000002` est modifiée en place (exception
  actée le 2026-11-26 dans `AGENTS.md` : suivi des essais sur les remises, colonne `dedup_key` unique du journal).

- **`lymaille`, état des sessions** : `lymaille` 0.5 horodate chaque message (format d'état 1.2, illisible par `lymaille` 0.4) et
  journalise `ToolsetOmitted` ; une fois déployée, la montée ne se défait pas. Un état antérieur se relit, ses messages sans date.
- **`lymaille`, noms réservés** : `memory_session` et `memory_user` rejoignent `RESERVED_MODULE_NAMES` — un `HostModule` d'application
  ou un rôle MCP de ce nom est refusé.
- **`lymaille`, catalogue** : un toolset portant un skill nommé `rhai-pad` (le skill intégré de `lymaille`) est refusé à l'écriture
  (`check_toolset`, hooks et `put_draft`) ; une ligne déjà en base est omise à l'assemblage avec un avis.
- **`PurgeReport`** gagne le champ `session_memories` : un littéral hors de la crate ne compile plus.
- **Sous-agent de workflow** : un tour de batch dispose de huit itérations au lieu d'une, et s'arrête dès que le résultat est conclu
  (`lymaille` 0.5.2) — le sous-agent peut lire un skill, son contexte ou sa mémoire avant de soumettre.
- **`lymaille`, modules d'hôte** : `HostModule::functions(&self, subject: &str)` devient `functions(&self, call: &HostCall)` et
  `mount_host_modules(…, subject, …)` prend `call: &HostCall` ; un module lit `call.subject()` comme il lisait `subject`.

- **`lymaille`, prompt système** : le prompt d'un agent est désormais un **gabarit Handlebars rendu** à chaque assemblage (contexte résolu et
  métadonnée de session). Un prompt à la syntaxe de gabarit invalide est refusé à l'écriture (hooks des agents du catalogue et privés,
  `SeaAgentStore::put_agent`). Un gabarit qui cite une variable absente du contexte se découvre à l'assemblage : la session s'ouvre, mais
  chaque tour se termine en échec visible (`TurnEnded` d'issue `failed`, réponse `session assembly failed`), une reprise échoue par
  `InvalidDefinition("system prompt template invalid")`, et un step `subagent` échoue sans reprise (détail en trace serveur seulement).
  Un `{{` littéral doit être échappé.
- **`lymaille` et `embedding`, dépendances d'assemblage** : `AssembleDeps` et `SubagentDeps` gagnent le champ public `embedding:
  Option<EmbeddingService>` (sous la feature `embedding`) ; un littéral de struct doit l'initialiser (`None` : pas de recherche
  sémantique ; `AssembleDeps::new` le pose à `None`).
- **`lymaille`, modules amont** (L1, DSD `lymaille` `DEC-33`, `DEC-34`) : `AssembleDeps` et `SubagentDeps` gagnent le champ public
  `upstream: Arc<UpstreamModules>` ; un littéral de struct doit l'initialiser (`Arc::default()` : aucun client, rien ne change ;
  `AssembleDeps::new` le pose ainsi). Sans la feature `lymaille`, la struct n'existe pas.
- **Migrations, fin de liste centrale** : `m20261204_000001_add_lymaille_memory_embedding` (sous `lymaille` et `embedding`
  combinés ; PostgreSQL seulement : colonne `memory` de `miryad_lymaille_memories` en `jsonb`, clé `vector_id BIGSERIAL UNIQUE`,
  colonnes d'embedding) et `m20261205_000001_lymaille_toolset_draft_jsonb` (sous `lymaille` ; PostgreSQL seulement : colonne `draft`
  des deux tables de toolsets en `jsonb`). Hors PostgreSQL, les deux ne font rien.

- **`lymaille` et `workflow`, délégation** : sous ces deux features, `AssembleDeps` gagne le champ public `delegation:
  Option<Arc<DelegationSessions>>` ; un littéral de struct doit l'initialiser (`None` : rien ne change ; `AssembleDeps::new` le pose
  ainsi).
- **`lymaille`, `SessionEventKind`** : gagne les variantes `RunInterrupted { run, session }` (auparavant rendue par `Other`),
  `AutoTurnStarted { watchers }` et `WatcherDisarmed { watcher }` ; un `match` exhaustif de l'hôte doit les traiter.
- **`lymaille`, noms réservés (délégation)** : `memory_shared`, `todo`, `delegate`, `watch`, `session` et `toolset_builder` rejoignent
  aussi `RESERVED_MODULE_NAMES`.

### Ajouts

- **Délégation dans les sessions interactives** (features `lymaille` et `workflow`, DSD `miryad-core/delegation-sessions`) : avec une table
  `DelegationSessions` dans les dépendances d'assemblage, l'agent principal d'une session `Work` qui déclare des sous-agents leur délègue
  des tâches (module `delegate`), tient une `todo`, et arme des watchers et des minuteurs (module `watch`). Un sous-agent s'exécute sous le
  principal de la session. L'état (runs, watchers, minuteurs, todo) est persisté avec la session et repris à la restauration ; un run
  interrompu est signalé. Une session armée reste chargée malgré l'expiration d'inactivité, dans les bornes de `DelegationLimits`
  (par défaut 20 sessions par processus, 4 h par épinglage), et une seule tâche par processus les fait avancer toutes les 5 s.
- **Tours lancés par un watcher** : **refusés par défaut** ; l'hôte les autorise par `DelegationSessions::with_watch`. Le tour s'exécute
  sans jeton d'utilisateur, sous le `subject` de la session ; il est différé si un tour est actif, espacé d'au moins 10 s et plafonné à
  60 par heure et par session (réglables) ; au plafond, le watcher est désarmé et un événement le dit. Chaque conversation listée par
  `GET /conversations` porte `armed: boolean`.
- **Pont Matrix vers le journal d'événements** (features `matrix` et `events`, DSD `miryad-core/matrix` `FR-14` à `FR-16`) :
  `MatrixEventsBridge` publie chaque message reçu comme événement `matrix.message.received`, de références seulement (le corps, tronqué à
  4 096 octets, n'y entre que sur option) ; la règle d'audience est fournie par l'hôte (`MatrixAudienceRule`), et un message rejoué
  n'écrit qu'un événement.
- **`lymaille`, API Rust de la mémoire d'un utilisateur** (DSD `miryad-core/memoire-semantique` `OI-8`, `OI-10`) : `store::memory_scopes(db, &caller)`
  énumère les portées (niveau, référence, nombre de `Memory`) que l'appelant porte, et `store::purge_subject_memories(db, subject)` supprime
  toutes les `Memory` d'un sujet (tous niveaux ; idempotente ; retire aussi leurs colonnes d'embedding, portées par la même ligne). Lister,
  lire et supprimer une portée reste `LymailleStores::new(db, subject).memories()` (`SeaMemoryStore`). **La crate ne monte aucune route, aucun
  outil MCP ni module de script** : c'est l'hôte qui construit la surface (écran, export) et qui appelle la purge quand il supprime un compte.
  Aucun accès à la mémoire d'autrui : un administrateur ne lit rien de plus que les autres.
- **`lymaille`, modules amont `prometheus`, `loki` et `feeds`** (L1) : trois features hors `default`, `lymaille-prometheus`,
  `lymaille-loki` et `lymaille-feeds`, relais des modules de `vynil-core` 0.10.1 que `lymaille` expose sous feature. L'application fournit
  les clients au montage (`UpstreamModules::with_prometheus(client, HostAccess)`, `with_loki(client, HostAccess)`, `with_feeds_access(HostAccess)`) :
  la crate ne construit aucun client et ne lit aucun environnement. La politique d'accès est un paramètre **obligatoire** pour `prometheus` et
  `loki`, et `AdminOnly` par défaut pour `feeds` (le serveur récupère des URL fournies par un script). Un module d'hôte du nom d'un module
  amont échoue fermé. Le profil `vanyline` des batteries inclut `lymaille-feeds`. `vynil-core` passe à 0.10.1 au minimum : la 0.10.0 ne
  compilait pas sa feature `feeds` sous `feed-rs` 3.1.
- **`workflow`, politique d'échec d'un step** (#26) : `on_failure: "continue"` absorbe un échec terminal du step (échec du kind, d'un run
  enfant `subworkflow`, profondeur maximale, `config` invalide, annulation du step isolé) : le step se termine avec la sortie
  `{"error": {"message": …}}` et ses dépendants s'exécutent ; un repli se déclare par un `when` `exists` sur `/error`. Un échec transitoire
  reste rejoué par Restate ; `OnFailure` est ré-exporté à plat (`workflow::OnFailure`).
- **`lymaille`, contexte d'appel des modules d'hôte** (DSD `miryad-core/scripts-hote` `FR-8`, `DEC-7`) : `HostCall` (`subject`, session
  facultative, extensible) et `HostSession`, émetteur lié à **sa** session, construit par `EventHub::host_session` ; `emit(kind, payload)`
  publie un événement `host` (rendu en SSE sous le type `host`) dans la seule session qui appelle — jamais dans une autre. Toute session du
  gestionnaire (web ou pont Matrix) fournit la session ; les scripts (`ScriptRunner`, widgets) n'en fournissent jamais.
- **`lymaille`, mémoire des sessions** : les sessions interactives et les sous-agents de workflow montent `memory_session` (Memory
  de la session) et `memory_user` (Memory de l'utilisateur, portée par son `subject`), avec les droits de la table de `lymaille` selon la
  nature de session — écriture utilisateur en `Config` seulement, lecture partout ; montage commun (`natives`) aux deux chemins.
- **`lymaille`, outil `skill` et `session_context()`** : la requête annonce `rhai_pad` puis `skill`, qui liste et lit les skills des
  seuls toolsets présentés (rendus avec le contexte et la session, masqués par le redactor de la session) ; `session_context()` rend le
  contexte résolu, masqué. Une session reprise reçoit le prompt et les outils courants dans un segment `Restore`.
- **`lymaille`, recherche sémantique des Memory et des skills** (DSD `miryad-core/memoire-semantique`, second lot) : avec un
  `EmbeddingService` dans les dépendances d'assemblage, l'outil `skill` (paramètre `query`, `limit` facultatif) cherche par le sens parmi
  les skills des seuls toolsets présentés ; quand l'hôte a de plus enregistré les Memory sur ce service
  (`lymaille::store::register_lymaille_memories`), `memory_session::search` et `memory_user::search` cherchent dans la seule portée de
  l'appelant (sujet, niveau et référence : la session, ou le sujet pour la mémoire utilisateur). Les Memory de la portée sont vectorisées à
  la demande (au plus 50 lignes par recherche, le reste par le step `embedding_reconcile`) ; les vecteurs des skills sont gardés dans un
  cache LRU de 1 024 entrées par processus. Fournisseur absent ou en panne : erreur `semantic search unavailable`, jamais de repli par
  mot-clé ; sans service (ou, pour les Memory, sans cet enregistrement), l'index est absent et la recherche est refusée.
- **`lymaille`, historique** : chaque événement de l'historique d'une session est daté de l'instant de son message (repli sur la
  création de la session pour un état antérieur).
- **`lymaille`, purge** : la purge des sessions retire les Memory de session de chaque session retirée, avant elle, et les compte
  (`PurgeReport::session_memories`) ; les Memory utilisateur ne sont jamais purgées.
- **`lymaille`** : `ensure_toolset` — publication par l'hôte des toolsets du catalogue (création, rejeu sans effet, mise à jour sur version
  supérieure, lignes modifiées ou non gérées préservées), sur le modèle de `ensure_agent`.
- Sous-agents du workflow (`subagent_step`) assemblés sur `Capabilities` et `Presentation`.
- **Feature `dashboards`** (hors défaut, implique `db`, tire `jsonschema` et `ts-rs`) : backend de tableaux de bord — définitions
  datées par écran, registre de types de widget à schémas JSON fermés (six types génériques), widget `scripted` exécutant un script
  Rhai sous `lymaille` avec cache anti-stampede, ressource `MiryadResource` portée par un utilisateur et gardée par ses hooks,
  résolution du tableau effectif par écran, export TypeScript des définitions. Backend seul : aucune route, aucun rendu (à l'hôte).
- **Feature `events`** (hors défaut, implique `workflow`) : journal d'événements `miryad_events` à émission transactionnelle
  (`NewEvent`) et déduplication par clé `dedup_key` unique ; dispatcher de remises par consommateur (`miryad_event_deliveries`)
  en remise au moins une fois, retry exponentiel, abandon au plafond et purge ; audience par type d'événement ; événement de fin
  de run (`run_finished`) émis par l'interpréteur de workflow à l'issue terminale des runs de profondeur 0. Erreurs `MRD-EVENTS-*`.
- **Feature `triggers`** (hors défaut, implique `events`) : liaisons de déclenchement de workflows par source d'événement
  (consommateur du journal) ou horaire (`PeriodicJob` sur l'horloge Restate commune), cadence bornée (`MIN_INTERVAL_SECS` à
  `MAX_INTERVAL_SECS`) ; liaisons persistées dans `miryad_workflow_triggers`, suivi des tirs dans `miryad_trigger_firings` et
  purge des tirs orphelins. Erreurs `MRD-TRIGGERS-*`.
- **Feature `notifications`** (hors défaut, implique `events`, donc `workflow` et `db`) : boîte de réception par utilisateur
  (`miryad_notifications`) alimentée par un consommateur `notifications` du journal — une notification par membre de l'audience
  de l'événement qui n'a pas coupé ce fait, coupures par type et portée propres à chaque compte (`miryad_notification_mutes`),
  règle de portée partagée avec les déclencheurs ; purge périodique Restate `notifications:purge` (par défaut 30 jours de rétention
  des lues, 90 jours des non lues, intervalle d'une heure). Surface REST `notifications_router` sous `/api/v1/notifications`
  (dix routes de compte, préfixe réservé quand l'application fusionne le routeur ; sans fragment OpenAPI ni IR) et surface MCP
  à parité par `register_notification_tools` (dix outils). Câblage hôte : `NotificationsConsumer` dans la configuration d'`events`,
  `NotificationsJob` lié à l'objet périodique et `start_notifications` pour la chaîne de purge. Erreurs `MRD-NOTIFICATIONS-001` à `-005`.
- **Feature `feeds`** (hors défaut, implique `triggers`, donc `events`, `workflow` et `db`, tire `feed-rs` et `ipnet`) : agrégation
  Atom/RSS — abonnements par utilisateur plafonnés (200 par défaut, réglables, vérification double qui tient sous la concurrence),
  récupération gardée contre les adresses non publiques après résolution (loopback, privées, métadonnées cloud ; la garde est revue
  à chaque redirection, trois par défaut) avec revalidation conditionnelle `304` par `etag` et `last_modified` ; événement
  `feeds.entry.created` d'audience « abonnés courants du flux » (portée `feeds/{id}`) émis quand une entrée nouvelle est retenue ;
  step de workflow `feeds_poll` réservé aux runs du sujet système et sa liaison interne `feeds-poll` (interrogation des flux dus,
  recul borné en cas d'échec). Surface REST `feeds_router` sous `/api/v1/feeds` (sept routes de compte, préfixe réservé quand
  l'application fusionne le routeur ; sans fragment OpenAPI ni IR) et surface MCP à parité par `register_feed_tools` (sept outils) ;
  module d'hôte Rhai `feed_reader`, en lecture seule, sous `lymaille`. Quatre tables posées en fin de liste par
  `m20261129_000001_create_feeds` : `miryad_feeds`, `miryad_feeds_subscriptions`, `miryad_feeds_entries`,
  `miryad_feeds_entry_states`. Module neuf de la 0.5.0, sans impact pour un appelant venant de 0.4.x. Câblage hôte :
  `register_feed_events` sur son `EventKinds` (dans la configuration d'`events`), `FeedsService` construit une fois et passé
  à toutes les surfaces — sa politique réseau lit les variables `MIRYAD_FEEDS_ALLOWED_CIDRS`, `MIRYAD_FEEDS_ALLOWED_HOSTS`,
  `MIRYAD_FEEDS_DENIED_CIDRS`, `MIRYAD_FEEDS_MAX_BYTES`, `MIRYAD_FEEDS_TIMEOUT_SECS` et `MIRYAD_FEEDS_MAX_REDIRECTS`, qui
  remplacent les valeurs montées (par défaut : listes vides, corps 2 MiB, 10 s, 3 redirections) et dont une valeur illisible
  fait échouer la construction —, `FeedsPollStep` enregistré et `feeds_poll_binding` lié par `TriggersConfig::with_internal`,
  fusion de `feeds_router`, `register_feed_tools` (avec `mcp`) et `FeedsHostModule` (avec `lymaille`). Erreurs
  `MRD-FEEDS-001` à `-006`.
- **Feature `embedding`** (hors défaut, implique `triggers`, donc `events`, `workflow` et `db`, tire `sea-orm/sqlx-postgres`
  et active sous `lymaille` la feature `embedder` de celui-ci) : plongaisons sémantiques — une ressource déclare ses colonnes
  sources du texte à vectoriser (`EmbeddableResource`, texte par défaut leur concaténation, surchargeable) ; le helper de
  migration `add_embedding_columns` pose sur sa table une colonne `vector` sans dimension ni index, ses colonnes compagnes
  (modèle, date de vectorisation, révision, échéance de réservation) et un déclencheur PostgreSQL qui marque la ligne à
  revectoriser sur tout chemin d'écriture ; `drop_embedding_columns` les retire, l'extension jamais. L'`EmbeddingService`
  construit une fois par l'hôte (base, fournisseur, bornes, entités enregistrées par `register`) est **inerte sans
  fournisseur** : aucune tâche de fond et recherche en repli mot-clé. Le fournisseur est l'objet dynamique du port
  `EmbeddingProvider` fourni au montage ; sous `lymaille`, `LymailleProvider` l'adapte de `lymaille::Embedder`. Réconciliation
  par le step `embedding_reconcile` (`EmbeddingReconcileStep`) et sa liaison interne `embedding_reconcile_binding` (par
  `TriggersConfig::with_internal`, au rythme du fournisseur) : lignes réservées par bail (`FOR UPDATE SKIP LOCKED`), appel au
  fournisseur hors de toute transaction, vecteur écrit seulement si la révision n'a pas changé ; un changement de modèle ou de
  dimension réindexe tout sans migration. Recherche exacte par distance cosinus, **sans index vectoriel**, portant la condition
  d'accès de la ressource dans la même requête ; paramètres `q`, `limit` (10 par défaut, 50 au plus) et distance maximale
  `max_distance` facultative ; sans fournisseur ou fournisseur en panne, repli mot-clé à jokers échappés explicitement
  signalé (`degraded`, seuil ignoré) avec compte des lignes non à jour ; jamais de repli silencieux. Surfaces : REST
  `search_router` montant `GET /api/v1/{resource_name}/search` **à fusionner à côté de** `resource_router` (composant séparé,
  sans fragment OpenAPI ni IR), outil MCP `{resource_name}_search` par `register_search_tool` (avec `mcp`) et recherche des
  agents par `register_search` du module de ressources — fonctions Rhai `search/2` et `search/3`, `searchable` dans `describe`
  (avec `lymaille`). Sous `feeds`, les entrées de flux stockées sont cherchables dans les seuls flux suivis — texte titre puis
  contenu (résumé à défaut) retiré de son balisage — par `feeds_search_router` sur `GET /api/v1/feeds/entries/search`, outil
  MCP `feeds_entries_search` (`register_feed_search_tool`, les sept outils flux intacts) et `FeedsHostModule::with_search` ;
  colonnes posées sur `miryad_feeds_entries` par `m20261130_000001_add_feed_entry_embedding`. Exige PostgreSQL et l'extension
  `vector` (créée par un super-utilisateur, son schéma dans le `search_path`) ; aucune nouvelle crate sous la seule feature.
  Module neuf de la 0.5.0, sans impact pour un appelant venant de 0.4.x. Erreurs `MRD-EMBEDDING-001` à `-005`.

### Corrections

- **`notifications`, liste groupée sous PostgreSQL** : `GET /api/v1/notifications` (et l'outil MCP correspondant) rendait une erreur 500 —
  le nombre de non lues d'un groupe était un `SUM`, que PostgreSQL rend en `NUMERIC` ; c'est désormais un `COUNT`. Trouvé par les tests
  de `notifications` passés sur PostgreSQL (vague 1 de DSD `miryad-core` `DEC-4`).
- **`workflow`, chaînes périodiques** (`Periodic`, horloges d'`events` et de `triggers`) : après une coupure du service, une chaîne
  reprenait jusqu'à 60 s plus tard (le `run` en attente est rejoué par Restate, intervalle d'essai plafonné) ; le plafond passe à 10 s
  (DSD `miryad-core/triggers` `DEC-9`), sous le plus petit intervalle permis aux liaisons. Ni doublon ni rafale, mesuré sur un vrai
  `restate-server`.
- **`lymaille`, activation d'un brouillon de toolset sous PostgreSQL** : impossible depuis le lot 2 interactif (« operator does not exist:
  json = jsonb », réponse 500) — la garde comparait une colonne `json`, sans opérateur d'égalité sous PostgreSQL ; corrigée par
  `m20261205_000001`. Les tests de `lymaille` tournent désormais sur PostgreSQL dans le job CI `banc-pg`.
- **`lymaille`, prompt système** : le gabarit du prompt était envoyé brut au modèle ; il est rendu, puis masqué par le redactor de la
  session (sessions interactives et sous-agents de workflow). Le rendu est déterministe : une reprise sans changement n'ouvre aucun segment.
- **`lymaille`, compaction** : les deux assemblages branchaient un résumeur qui échouait toujours, de sorte qu'une session atteignant le
  seuil de contexte échouait à chaque tour ; la compaction passe par le fournisseur et le profil de la session (`ProviderSummarizer`), avec
  le mode de rejeu du profil.
- **`lymaille`, tours** : un échec d'assemblage au début d'un tour (gabarit invalide, contexte incompatible…) n'était que tracé ; il publie
  désormais un `TurnEnded` d'issue `failed` (réponse `session assembly failed`) que le client SSE et le pont Matrix voient, et libère le tour.
- **`lymaille`, modules d'hôte** : une fonction d'hôte sans argument faisait paniquer l'évaluation Rhai (accès non gardé au premier
  argument d'une fonction déclarée non pure, Rhai 1.27) ; l'enrobage est désormais pur et volatile, et clone ses arguments.
- **Sous-agent de workflow** : à une itération par tour, tout appel d'outil autre que la soumission faisait échouer le run ; corrigé
  avec `lymaille` 0.5.2 (huit itérations, arrêt à la conclusion, sans requête de clôture).
- **`lymaille`** : une session reprise envoyait le prompt et les définitions d'outils de sa création (`lymaille` 0.4) ; elle reçoit les
  courants.
- **`lymaille`** : le contrôle des droits lit la clé `dependencies` d'un toolset ; un préfixe de mauvaise casse (`g_…`/`h_…`) rend
  `InvalidDefinition` ; les hooks des agents privés ne contrôlent plus de droits.
- **`auth`** : le test du callback de login bornait `Max-Age` à l'envers (course de frontière de seconde, intermittent) ; test seul, aucun changement de comportement.
- **`triggers`** : `tick` n'est passé qu'à échéance reçue (et non rejoué en avance) ; les tirs orphelins d'une liaison supprimée sont purgés.
- **`triggers`** (arbitré 2026-11-27) : le filtre de portée `scope_prefix` compare par segments (`scope_covers` d'`events`, règle
  unique partagée avec les coupures des notifications) — un préfixe ne couvre plus que la portée égale ou ses sous-chemins :
  `feeds/1` ne couvre plus `feeds/12`, `feeds/` ne couvre plus `feeds/1`.
- **`dashboards`** : les schémas d'hôte sont compilés en mode hors ligne (`jsonschema` `offline`, aucune résolution de `$ref` externe) ;
  la borne du nom de type de widget (64 octets) est verrouillée au registre.
- **`feeds`** (correctifs du lot 3) : l'hôte littéral IPv6 est reconnu typé — `host_str()` le rendait entre crochets, la
  littérale passait par la résolution de nom et la garde réseau était contournée sur une redirection ; les octets nuls
  (`U+0000`, que PostgreSQL refuse) sont retirés de tout champ rendu avant le calcul des bornes et de l'identité, et un titre
  n'est jamais échappé — il s'affiche comme texte ; un `DbErr` de la transaction de succès espace son flux : rollback puis recul
  hors transaction, et l'erreur d'émission `005` n'espace rien.
- **`feeds`** (tests des correctifs du lot 3) : les tests d'intégration MCP vérifient d'abord les six variables
  `MIRYAD_FEEDS_*` (échec les nommant, jamais leurs valeurs) ; les sondes de catalogue des tests de migration sont restreintes
  au schéma courant ; le miroir DDL des bases de test PostgreSQL est aligné sur les migrations d'`events` (`dedup_key`, index
  des échéances).

### Documentation

- Les liens rustdoc vers des items privés sont convertis en texte (cycle I8, `workflow` et `lymaille`) ; limite documentée du rafraîchissement
  de jeton dans `matrix::import_session`.
- Les six Solutions neuves sont documentées par leur DSD (`miryad-core/dashboards`, `miryad-core/events`,
  `miryad-core/triggers`, `miryad-core/notifications`, `miryad-core/feeds`, `miryad-core/embedding`) et leurs specs de module ; la batterie passe à vingt-quatre combinaisons de test et de clippy
  (amendement 2026-11-24 de `tooling.sdd`) ; la case P0 du 2026-11-27 ramène la batterie aux quatre profils (socle,
  defaut, vanyline, complet) et à la passe `cargo hack --each-feature` (amendement « profils supportés » de `tooling.sdd`).

### Limites connues

- **Délégation : un seul réplica.** Rien ne détecte un conflit entre deux processus (la dernière sauvegarde d'une session gagne) et la
  limite de requêtes simultanées vers un moteur d'inférence est comptée par processus : déployer avec `replicas = 1`.
- **Délégation et MCP en authentification `forward`** : un connecteur monté avec le jeton interactif de l'utilisateur n'est pas conservé
  après le tour, ses notifications n'atteignent donc pas les watchers ; elles les atteignent pendant un tour automatique ou avec un jeton
  émis par l'hôte. Un tour automatique retire un rôle `forward` pour lequel l'hôte ne fournit pas de jeton, et échoue si un toolset en
  dépend.
- **Délégation et Matrix** : un tour automatique répond dans le flux de la session, jamais dans la salle ; la délégation interactive
  passe par REST et SSE.
- **Délégation, événements** : aucun événement ne signale le démarrage d'un run ni le déclenchement d'un watcher.
- **Pont Matrix vers les événements** : un message reçu pendant une coupure, ou dont l'écriture échoue, n'est jamais transformé en
  événement (aucun rattrapage, DSD `miryad-core/matrix` `OI-4`).
- **Mémoire des sessions** : la recherche sémantique exige PostgreSQL (avec `pgvector`) et un fournisseur d'embedding ; aucune surface d'administration ne lit ni ne purge la mémoire utilisateur d'un autre compte, et les données d'un utilisateur qui disparaît (ses Memory) ne sont pas retirées — la crate ne supprime aucun compte (DSD `OI-10`, dette assumée) ; une
  session reprise pile entre les deux suppressions d'une purge garde sa ligne mais perd sa mémoire (`DEC-5`).
- **Modules amont** (`prometheus`, `loki`, `feeds`) : pas de revalidation d'accès par appel (la politique se contrôle à l'assemblage, `OI-16`) ;
  un script sans LLM (`ScriptRunner`) ne monte pas les modules amont (un `ScriptGrants::modules` qui les nomme reste sans effet) ;
  `lymaille-embedder` reste reporté à une version suivante.
- Les tests d'intégration Restate `#[ignore]` (conditions `when` et exports #84/#85, `on_failure` #26, chaînes périodiques) ont été joués
  le 2026-12-05 contre un vrai `restate-server` (banc podman) ; ils ne tournent pas en CI. Le banc Matrix (`tests/matrix_live.rs`) a été
  rejoué contre Palpo/MAS pour la vérification de la racine d'un fil (statut `404 M_NOT_FOUND` de Palpo) ; il ne tourne pas en CI non plus.
- **Tests sur PostgreSQL** : les tests de `lymaille`, `feeds`, `notifications`, `embedding` et `triggers` choisissent PostgreSQL quand
  `MIRYAD_TEST_PG_URL` est posée (job CI `banc-pg`) et SQLite sinon ; SQLite sort des tests puis du produit progressivement (DSD
  `miryad-core` `DEC-4`), sans être une cible supportée.
- **`feeds`** : les entrées (`miryad_feeds_entries`) ne sont jamais purgées dans cette version — la table ne connait aucune
  rétention (règle reportée après la 0.5.0, DSD `miryad-core/feeds` `OI-5`).
- **`feeds`** : les scénarios de concurrence PostgreSQL — abonnement/désabonnement simultanés sur une même URL, plafond tenu
  sous des abonnements simultanés, deux interrogations simultanées qui ne partagent aucun flux — et les bancs d'`embedding`
  (migration, réconciliation, recherche, parités REST/MCP et module d'agents) ont été **joués** sur le banc `pgvector` du poste
  pendant le lot 3 ; ils restent `#[ignore]` hors des courses ciblées et sont rejoués par le job CI `banc-pg` (service
  `pgvector/pgvector:pg17` jetable, extension `vector` créée en `public` avant les tests, garde « aucun test exécuté »).
- **`embedding`** : la recherche est exacte, sans index vectoriel — coût linéaire, tenable à l'ordre de grandeur visé
  (10⁴ lignes), **non mesuré** (mesure ouverte en DSD `miryad-core/embedding` `OI-2`).
- **`embedding`** : un vecteur d'une ressource dont le texte surchargé lit une colonne **non déclarée** comme source reste
  périmé, sans signal (DSD `miryad-core/embedding` `DEC-6`) ; ajouter une colonne source demande une migration.

## [0.4.1] — 2026-11-18

Livraison de #84 à #87 et solde des reliquats de #86, #91 et #105.

### Ruptures

- **`matrix-sdk` 0.19** (au lieu de 0.18, feature `matrix`) : la feature `matrix` implique `rustls` (provider `ring`) ; `McpError` est `#[non_exhaustive]`
  (un `match` exhaustif côté appelant doit prévoir un bras par défaut ; attribut retiré en 0.5.0).
- **`workflow`, `StepDefinition`** (constat rétroactif du 2026-12-05) : gagne trois champs publics, `when`, `run_if_skipped` et `exports` (#84,
  #85) ; un littéral de struct ne compile plus sans eux. Rupture livrée dans une version corrective par erreur — non signalée à la
  publication ; le JSON des DAG, lui, ne change pas.
- **`matrix::Sender`** : `send` prend un paramètre `relation: Option<&MessageRelation>` et le trait gagne `edit` ; toute implémentation et tout appelant sont à adapter.

### Ajouts

- **`workflow`** : condition d'exécution `when` d'un step (prédicat structuré, propagation aux dépendants, `run_if_skipped`, #84) ;
  exports nommés des steps, lisibles dans `when` au-delà des dépendances directes (#85) ; `matrix_edit` (`MatrixEditStep`) et relation de `matrix_send`
  (`thread_root`, `thread_latest`, `reply_to`, #87).
- **`mcp`** : outils applicatifs de l'hôte (`AppTool`, `register_tool`, collisions de noms, `tools/list` et dispatch, #86) ; refus au `register` des colonnes
  filtrables hors types (#105) ; dépendance `jsonschema` sous la feature `mcp`.
- **`matrix`** : fil, réponse et édition (`MessageRelation`, `send`, `edit`, `recent_messages` avec `thread_root` et `in_reply_to`, variantes `EventNotFound` et `NotAuthor`).
- **`lymaille`** : dérives TypeScript des quatre corps de session et agent optionnel ; les quatre `.ts` des corps entrent dans `export_typescript` (#72).

### Corrections

- **`lymaille`** : les fichiers `.ts` des `Model` sont nommés `<Entité>Model` (plus de collision de casse, #93) ; `!new` sans contexte résolvable ne ferme plus la session.
- **`openapi`** : schéma nommé d'après `resource_name` quand le `Model` garde le nom par défaut (#92).
- **Dépendances** : `quinn-udp` 0.5.16 et `rustix` 1.1.6 (RUSTSEC-2026-0538, RUSTSEC-2026-0486) ; trois ignores d'audit retirés.

## [0.4.0] — 2026-11-16

Livraison des besoins de l'intégration vanyline (cadrage #83 : #26, #70 à #82).

### Ruptures

- **`lymaille` 0.3** (au lieu de 0.2.1) avec sa feature `ts-rs` ; `zeroize` exige `1.9.1` (le `Debug` de 1.9.0 affichait le secret).
- **`RestError`** (enum non `#[non_exhaustive]`) : deux variantes — `UniqueViolation` (`MRD-REST-007`, `409`) et
  `InvalidQuery` (`MRD-REST-008`, `400`) ; un `match` exhaustif côté appelant doit être complété.
- **`SessionEventKind`** (enum non `#[non_exhaustive]`, feature `lymaille`) : variante `TurnLeaseLost { turn }` ;
  la perte du bail de tour n'est plus rendue en `Other`.
- **CRUD générique** : sous une lecture `OwnerOnly`, la ligne d'un autre propriétaire rend le même `404` qu'une ligne
  absente (plus de `403` qui révèle l'existence) ; une violation de contrainte unique en `create`/`update` rend `409`
  au lieu de `500` (REST et MCP).
- **`EntityIr`** expose `filterable_columns` et `sortable_columns` (nouveaux champs).
- **Migrations `miryad_lymaille_*`** : modifiées en place (feature `lymaille` jamais déployée), conformément aux
  exceptions actées dans `AGENTS.md`.

### Ajouts

- **Liste REST et MCP** : critères d'égalité sur plusieurs colonnes déclarées (`MiryadResource::filterable_columns`),
  tri (`sort`, `order`, `MiryadResource::sortable_columns`), `ListQuery` ; une colonne non déclarée est refusée (`400`,
  `-32602`), jamais ignorée ; `?filter=` reste accepté. L'`inputSchema` de `{name}_list` décrit ces propriétés
  (`McpEntity::declared_columns`, relue en direct) ; OpenAPI porte les paramètres de filtre et de tri.
- **`lymaille`** :
  - export TypeScript (`ts-rs`) des définitions, des lignes de ressource et des corps de la surface de session ;
    `ToSchema` (OpenAPI) sur les dix `Model` de `definitions` ;
  - publication du catalogue par l'hôte (chemin système create-only, lignes gérées et versionnées, provenance) ;
  - profil par défaut fourni par l'hôte (`LymailleHost`) ;
  - `ScriptRunner` : `script_grants` des contextes `H_…` fournis par l'hôte, annulation du script, jeton `forward`
    fourni par l'hôte hors session interactive (`LymailleHost::forward_token`) ;
  - identifiants `H_…` : le tiret est accepté ;
  - **haute disponibilité des sessions** (#81) : porte de tour PostgreSQL partagée avec lease, relais d'événements et de
    commandes entre répliques (`EventRelay`, `pg_relay`), journal d'événements avec curseurs et reprise SSE
    (`subscribe_from`), feature `lymaille-pg`.
- **`workflow`** : awakeables (`StepContext`, `resolve_awakeable`, `reject_awakeable`), nommage des `ctx.run` du
  `StepDispatcher` et client d'administration Restate.

### Corrections

- **`lymaille`** : le hook du catalogue et celui des contextes privés acceptent une référence `context_type` de forme
  `G_…` ; le relais `Cursor` ne rejoue plus l'historique sur une réplique neuve ; `cursor_since` est purgé au départ du
  dernier abonné et ne retient plus de curseur pour une session sans abonné ; `Missed` nommatif au relais sur file du
  journal pleine ou panne d'écriture.

### Limites connues

- Au-delà d'une file du journal pleine, l'ordre de diffusion à une même session n'est plus garanti : le client qui voit
  `Lagged` ou un curseur manquant relit l'historique.
- Reliquats non bloquants suivis dans #91.

## [0.3.1] — 2026-11-12

### Corrections

- **`vynil-core` 0.9.1** : la dépendance exige désormais `0.9.1` au minimum. La 0.9.1 a fusionné les registrars Rhai
  `core_pure`, `chrono`, `glob`, `yaml` dans `core_rhai_register` et déplacé `sha256` vers `crypto_rhai_register` ;
  `miryad-core` 0.3.0 ne compilait plus (feature `workflow`) dès que le lock résolvait vers la 0.9.1.
- **`workflow`** : `RhaiStep` enregistre `core`, `crypto` et `semver` (liste blanche inchangée pour l'hôte, `fs` et `shell`).
  `sleep(INT)` est désormais interrompu par l'annulation (timeout) ; `sleep(FLOAT)` reste non coopératif.
- **`lymaille`** : la dépendance passe à `0.2.1` (aligné sur `vynil-core` 0.9.1 ; la 0.2.0 ne compilait plus avec lui) ;
  `rmcp` monte de 3.8.0 à 3.9.0 dans le lock.

## [0.3.0] — 2026-11-12

### Ruptures

- **`PrincipalSource::Agent`** : nouvelle variante (enum non `#[non_exhaustive]`) — un `match` exhaustif
  côté appelant doit être complété.
- **`workflow`** :
  - `RunInfo` gagne `vars` et `trigger` (un littéral de struct doit les renseigner) et perd `Eq` ;
  - `trigger_run` prend les `vars` du run, et le handler `run` reçoit un `RunInput` ;
  - nouvelle variante `ScriptTimeout` (`MRD-WORKFLOW-009`).
- **`MiryadResource`** : `before_create`, `before_update` et `before_delete` deviennent asynchrones et reçoivent la
  connexion de l'appel (`db: &C`, `C: sea_orm::ConnectionTrait`, connexion ou transaction) ; ils rendent un futur
  `Send`. Aucun trait de compatibilité : tout hook surchargé doit être réécrit (`async`, paramètre `db`).
  Corollaires : `server_for` et `caller_of` deviennent génériques sur `ConnectionTrait`.
- **Migrations** : les migrations `miryad_lymaille_*` (feature `lymaille`) s'ajoutent au `Migrator` ; elles
  n'existent pas en 0.2.0, aucune base existante n'est touchée sans la feature.

### Ajouts

- **Feature `lymaille`** (hors défaut, implique `db`) : hôte de la bibliothèque d'agents LLM `lymaille` 0.2.0.
  - Définitions (agents, toolsets, profils, providers, serveurs MCP, types de contexte, contextes) exposées en
    `MiryadResource` : REST, MCP et OpenAPI, avec leurs politiques de lecture et d'écriture. Providers réservés
    aux admins, références de secret seules (jamais de valeur).
  - Stores SeaORM cloisonnés par propriétaire (sessions, mémoires, brouillons, index de sessions, audit, journal
    d'écritures), SQLite et PostgreSQL ; rétention configurable et `purge_sessions`.
  - Définitions privées (agents et toolsets d'un utilisateur) et sessions de configuration : un non-admin
    écrit et active un sous-agent, sans pouvoir s'accorder un module réservé à l'admin.
  - Sessions interactives (nature `Work` ou `Config`) : hub d'événements, reprise après redémarrage, tour
    concurrent refusé, ouverture par contexte.
  - Surface REST + SSE de conversation, événements typés exportés en TypeScript (`ts-rs`).
  - Pont Matrix (`lymaille,matrix`) : salle ↔ session, annuaire mxid → principal, dédoublonnage, mise en forme des
    sorties longues.
  - `LymailleHost` : l'application fournit URL et jeton frais des serveurs MCP par rôle (identifiants `H_…`),
    repli sur la table `mcp_servers`.
  - Module Rhai `resources` (lecture et écritures idempotentes) avec parité sur les politiques REST et MCP.
  - `HostModule` et registre `HostModules` : l'application accorde ses propres modules Rhai à une session, sous une
    politique d'accès relue avant chaque appel ; un module réservé à l'admin ne peut être accordé par un non-admin.
  - `ScriptRunner` : exécution d'un script Rhai à droits bornés (`script_grants` du type de contexte), sans boucle
    d'inférence, sous l'identité du principal donné.
  - Contrôles d'autorité à la sauvegarde (agents privés, toolsets privés, contextes) par les hooks asynchrones.
  - Codes d'erreur `MRD-LYMAILLE-001` à `-012` ; variantes `ScriptTimeout`, `ScriptOperationLimit`, `ScriptResultTooLarge`, `ScriptFailed`.
- **`workflow`** :
  - step `subagent` (session déterministe reprise au rejeu, plafond d'application de durée, clients MCP du contexte
    lié montés en batch, clé masquée par le `Redactor`) ;
  - `SUBAGENT_CONTEXT_TYPE` (`"workflow_subagent"`) : type de contexte sous lequel l'utilisateur lie les serveurs MCP du step ;
  - handler `execute_long` aux options de durée relevées ;
  - `vars` de run lisibles et modifiables en Rhai, héritage du `trigger` par les runs enfants ;
  - moteur de gabarits et Rhai par liste blanche, `timeout_secs` et annulation coopérative, évaluation sur fil
    dédié à pile de 256 Mio.
- **CI** : seize combinaisons de test et de clippy (croisements `workflow,lymaille`, `lymaille,matrix`),
  contrôles `cargo tree` prouvant que `lymaille` et `ts-rs` sont absents du graphe par défaut.

### Limites connues

- Le step `subagent` ne masque la clé d'API que sur les échecs d'outil MCP (limite amont de `lymaille` 0.2.0).
- La preuve de reprise du step `subagent` après kill du service (`#[ignore]`, hors CI) valide le mécanisme Restate avec un journal de fixture,
  pas le `SubagentStep` réel.
- Le kind `pad` de workflow attend une release de `lymaille` (nature `Workflow`).
- `matrix` : la persistance des rotations de session contre un MAS réel n'a jamais été éprouvée.

## [0.2.0] — 2026-10-20

### Ruptures

- **GraphQL supprimé** : le module `graphql` et les dépendances `seaography` / `async-graphql`
  disparaissent. La surface d'API reste REST, MCP et OpenAPI.
- **Feature `db` optionnelle** : `sea-orm` et ses satellites sortent du graphe sans `db`. Le
  défaut (`static-frontend` + `db`) est inchangé, mais `--no-default-features` n'inclut plus la
  base. Les modules d'entités, l'état d'auth à comptes locaux et `rest` sont soumis à `db`.
  Les features `mcp`, `workflow` et `matrix` impliquent `db`.
- **Nouvelles variantes publiques** (enums non `#[non_exhaustive]`) : codes d'erreur d'auth
  `019` et `020`, `PrincipalSource::Bearer`. Un `match` exhaustif côté appelant doit être complété.
- **Migrations modifiées en place** (aucune production à ce jour) : `m20260923_000001` et
  `m20261006_000001` (`payload` sur `tracked_users`, table `rooms_pending_key_bundle`).
  Une base créée avec une version antérieure doit être recréée.

### Ajouts

- **Auth** : validation du JWT OIDC présenté en `Authorization: Bearer` (`verify_bearer`), avec
  dispatch JWT / token d'API. Sans `db`, la crate est un socle d'authentification et de
  publication d'API.
- **Templating central** et **client System One** (feature `systemone`), steps de workflow
  `systemone` (un gate refuse les clés inconnues).
- **Client Matrix de bot** (feature `matrix`) :
  - store de chiffrement E2EE SeaORM (`CryptoStore`, suite de conformité officielle, SQLite et
    PostgreSQL), attribution Apache-2.0 du code dérivé de `matrix-sdk-sqlite` ;
  - `MatrixClient` (connexion, import de session, `send`, `join_room`, `recent_messages`,
    `run_sync` avec auto-join) ;
  - login `device code` (RFC 8628) contre MAS, CA interne configurable (`ca_cert`),
    rafraîchissement automatique du jeton ;
  - step de workflow `matrix_send` (envoi idempotent par `txn_id` déterministe).
- **CI** : treize combinaisons de test et de clippy, job `no-db-graph` (prouve que `sea-orm`
  est absent du graphe sans `db`), audit RustSec informatif (`audit.yml`).

### Corrections

- `workflow` : un gate `systemone` refuse les clés inconnues.
- `matrix` : le device code retente ses requêtes hors interrogation (jetons déjà émis jamais perdus).

[0.2.0]: https://crates.io/crates/miryad-core/0.2.0
