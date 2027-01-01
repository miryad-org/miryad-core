//! Miroir typé des événements de session (`src/lymaille/interactive/event.sdd`).
//!
//! Contrat de fil (DSD `FR-15`, `DEC-30`) : un enum `SessionEvent` diffusé par le hub
//! (./hub.sdd), sérialisé par le flux SSE (../http/sse.sdd), rendu en texte par le pont Matrix
//! (../chat/render.sdd) et exporté vers TypeScript par [`export_typescript`](crate::lymaille::interactive::event::export_typescript) pour remplacer un
//! `ChatEvent` écrit à la main. Les types amont (`Event`, `EventKind`, `ScriptRecord`,
//! `McpRecord`) sont `#[non_exhaustive]` et ne peuvent pas porter `ts-rs` (règle des traits
//! étrangers) : ce fichier est le miroir de la partie utile à un client, plus la variante
//! d'extension `Host` que l'hôte type de son côté et que la crate n'interprète jamais.
//!
//! Les enregistrements `Script` et `McpCall` sont réduits à un **résumé** (arbitré le
//! 2026-11-03) : les arguments MCP ne sont jamais portés ; le source d'un script est porté
//! **déjà masqué** par `lymaille` et borné à 16 384 caractères (amendement du 2026-12-13,
//! issue #125 — la règle « ni texte de script » est levée pour le propriétaire de la
//! session). Le détail reste lisible par la route d'historique (../http/routes.sdd) sous le
//! droit du propriétaire.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use ts_rs::TS;

use ::lymaille::Event;
use ::lymaille::EventKind;
use ::lymaille::Outcome;
use ::lymaille::Timestamp;

use crate::lymaille::error::LymailleError;

/// Événement de session tel que le hub le diffuse et le client le consomme : la session,
/// l'instant en RFC 3339 UTC et ce qui s'est passé.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct SessionEvent {
    /// Identifiant de la session.
    pub session: String,
    /// Instant de l'événement, RFC 3339 UTC (conversion de l'instant amont).
    pub at: String,
    /// Ce qui s'est passé.
    pub kind: SessionEventKind,
}

/// Ce qui s'est passé dans une session, en variantes typées et sérialisées avec un discriminant
/// `type` en `snake_case`. Les variantes non reflétées de l'enum amont tombent dans [`Other`](Self::Other) ;
/// les événements émis par l'hôte seul tombent dans [`Host`](Self::Host).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEventKind {
    /// Un tour a commencé.
    TurnStarted {
        /// Rang du tour dans sa session.
        #[ts(type = "number")]
        turn: u64,
    },
    /// Fragment du texte streamé d'un tour.
    TextDelta {
        /// Rang du tour auquel appartient le fragment.
        #[ts(type = "number")]
        turn: u64,
        /// Texte du fragment.
        text: String,
    },
    /// Un tour s'est terminé avec son résultat et sa réponse complète.
    TurnEnded {
        /// Rang du tour dans sa session.
        #[ts(type = "number")]
        turn: u64,
        /// Résultat du tour.
        outcome: SessionOutcome,
        /// Réponse complète du tour.
        response: String,
        /// L'étape de l'échec d'assemblage (issue #124 ; publiée par le hub et lue par la
        /// gestionnaire) : présente uniquement pour un échec d'assemblage, **absente du JSON
        /// sinon**, et à la relecture d'un événement journalisé sans ce champ.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
    },
    /// Un run s'est terminé avec son résultat.
    RunEnded {
        /// Identifiant du run.
        run: String,
        /// Résultat du run.
        outcome: SessionOutcome,
    },
    /// Jetons utilisés par un appel d'inférence.
    TokenUsage {
        /// Jetons du prompt.
        #[ts(type = "number")]
        prompt: u64,
        /// Jetons de la complétion.
        #[ts(type = "number")]
        completion: u64,
    },
    /// La liste des tâches a changé : la liste COMPLÈTE après le changement, dans l'ordre de
    /// la liste (amendement 0.15.0, rupture — remplace la variante sans champ). Le texte des
    /// tâches est masqué comme le reste des événements. L'événement amont
    /// `EventKind::TodoChanged` n'a pas de champ : la liste est injectée à l'assemblage par le
    /// sink du module `todo` (../interactive/assemble.rs, `publish_todo` de ./hub.sdd) ; la
    /// conversion `From<&Event>` ne peut produire qu'une liste vide.
    TodoChanged {
        /// La liste complète des tâches après le changement.
        items: Vec<TodoEntry>,
    },
    /// Le titre de la session a changé.
    TitleChanged {
        /// Le nouveau titre, normalisé et masqué par l'amont.
        title: String,
    },
    /// La session a été signalée pour analyse.
    ReviewRequested {
        /// Raison courte du signalement, bornée et masquée par l'amont.
        reason: String,
    },
    /// Un script a tourné — résumé : la `result` est celle, déjà tronquée, de
    /// `ScriptRecord::result` ; le `script` est le source exécuté, **déjà masqué** par
    /// `lymaille`, borné à 16 384 caractères à une frontière de caractère (amendement du
    /// 2026-12-13, issue #125) ; `script_truncated` dit s'il a été coupé. Un événement
    /// journalisé avant ces champs se relit avec `""` et `false`. `inspection` dit si le
    /// script a tourné dans une inspection (tâche 0.13.0) : omis du JSON quand faux, relu
    /// `false` pour un événement journalisé avant cet amendement.
    Script {
        /// Agent qui a exécuté le script.
        agent: String,
        /// Source exécuté, déjà masqué par l'amont, borné à 16 384 caractères.
        #[serde(default)]
        script: String,
        /// Le source a perdu des caractères à la borne de 16 384.
        #[serde(default)]
        script_truncated: bool,
        /// Durée du script en millisecondes.
        #[ts(type = "number")]
        duration_ms: u64,
        /// Résultat du script, déjà masqué et tronqué par l'amont.
        result: String,
        /// Le résultat a perdu des caractères à la troncature.
        truncated: bool,
        /// Erreur levée par le script, masquée par l'amont, le cas échéant.
        error: Option<String>,
        /// Le script a tourné dans une inspection (`./event.sdd`, tâche 0.13.0) : omis du
        /// JSON quand faux.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        inspection: bool,
    },
    /// Un appel MCP a été fait — résumé uniquement : les arguments ne sont jamais portés ici.
    McpCall {
        /// Rôle du serveur MCP dans la session.
        role: String,
        /// Nom de la fonction MCP appelée.
        function: String,
        /// Statut de l'appel, masqué par l'amont.
        status: String,
        /// Durée de l'appel en millisecondes.
        #[ts(type = "number")]
        duration_ms: u64,
    },
    /// Une reconnexion à un serveur MCP est tentée.
    McpReconnect {
        /// Rôle du serveur MCP dans la définition d'agent.
        role: String,
        /// Numéro de la tentative, à partir de 1.
        attempt: u32,
        /// Délai avant la tentative, en millisecondes.
        #[ts(type = "number")]
        delay_ms: u64,
    },
    /// Un appel d'inférence est rejoué après une erreur transitoire.
    InferenceRetry {
        /// Numéro du rejouage, à partir de 1.
        attempt: u32,
        /// Délai avant le rejouage, en millisecondes.
        #[ts(type = "number")]
        delay_ms: u64,
        /// Classe de l'erreur qui a motivé le rejouage.
        error_class: String,
    },
    /// Un tour a dépassé son délai configuré, sans être interrompu.
    Overrun {
        /// Temps écoulé depuis le début du tour, en millisecondes.
        #[ts(type = "number")]
        elapsed_ms: u64,
    },
    /// Une réponse a été coupée par la limite de sortie du modèle.
    ResponseTruncated {
        /// La réponse coupée porte du texte.
        has_text: bool,
        /// La réponse coupée porte des appels d'outils.
        has_tool_calls: bool,
    },
    /// Le message d'un utilisateur — **propre à l'historique** (DSD `DEC-30`, arbitrage du
    /// 2026-11-05) : seule la route d'historique (../http/routes.sdd) l'émet, aucune conversion
    /// `From<&Event>` ne la produit ; `text` est déjà expurgé par l'appelant.
    UserMessage {
        /// Rang du tour auquel appartient le message.
        #[ts(type = "number")]
        turn: u64,
        /// Texte du message, déjà expurgé par l'appelant.
        text: String,
    },
    /// Résumé d'un appel d'outil — **propre à l'historique** (DSD `DEC-30`, arbitrage du
    /// 2026-11-05) : seule la route d'historique (../http/routes.sdd) l'émet, aucune conversion
    /// `From<&Event>` ne la produit ; **sans arguments** ni résultat.
    ToolCallSummary {
        /// Rang du tour auquel appartient l'appel.
        #[ts(type = "number")]
        turn: u64,
        /// Nom de l'outil appelé.
        tool: String,
        /// Identifiant de l'appel.
        call_id: String,
        /// L'appel a un résultat, sans que son contenu soit porté ici.
        has_result: bool,
    },
    /// Une réponse vide a été écartée (`EventKind::EmptyResponse`, `lymaille` 0.2.0) :
    /// `will_retry` dit si le modèle est relancé, aucun contenu.
    EmptyResponse {
        /// Le modèle est relancé après la réponse vide.
        will_retry: bool,
    },
    /// Le bail de la porte de tour a été perdu (`EventKind::TurnLeaseLost`, `lymaille` 0.3.0) :
    /// le tour est abandonné sans sauvegarde ; `turn` est son rang, aucun contenu.
    TurnLeaseLost {
        /// Rang du tour abandonné.
        #[ts(type = "number")]
        turn: u64,
    },
    /// Un run de sous-agent a été interrompu à la restauration (`EventKind::RunInterrupted`,
    /// `lymaille` 0.6.0, `agent-sessions/delegation#FR-14`) : un run non terminé relu à la
    /// restauration est interrompu, pas repris. `run` et `session` sont des **identifiants** —
    /// jamais la tâche confiée ni son résultat (`CON-4`).
    RunInterrupted {
        /// Identifiant du run interrompu.
        run: String,
        /// Identifiant de la session du sous-agent qui portait le run.
        session: String,
    },
    /// Un tour automatique va être lancé par des watchers (`DEC-5` (c)) : **propre à miryad**,
    /// aucune conversion `From<&Event>` ne la produit, seul le gestionnaire la publie
    /// (./hub.sdd, `publish_delegation`). Les identifiants des watchers demandeurs, jamais leur
    /// texte.
    AutoTurnStarted {
        /// Identifiants des watchers qui ont demandé le tour automatique.
        watchers: Vec<String>,
    },
    /// Le plafond horaire a désarmé ce watcher (`DEC-5` (d)) : **propre à miryad**, publié par le
    /// gestionnaire (./hub.sdd, `publish_delegation`), sans retentative muette. L'identifiant du
    /// watcher, jamais son texte.
    WatcherDisarmed {
        /// Identifiant du watcher désarmé par le plafond horaire.
        watcher: String,
    },
    /// Un sous-agent a été lancé par un tour (tâche 0.13.0, ./../driver/launcher.sdd,
    /// `Scenario` « un lancement publie son démarrage et sa session se relit ») : **propre à
    /// miryad**, aucune conversion `From<&Event>` ne la produit, seul le lanceur la publie
    /// (./hub.sdd, `publish_delegation`). Des identifiants seulement — jamais la tâche confiée ni
    /// son résultat (`CON-4`).
    SubagentStarted {
        /// Identifiant du run lancé.
        run: String,
        /// Identifiant de la session du sous-agent (dérivée par le registre).
        session: String,
        /// Nom du sous-agent lancé.
        agent: String,
    },
    /// Un fragment du texte de raisonnement d'un tour (`EventKind::ReasoningDelta`,
    /// `lymaille` 0.7.3, `agent-sessions/session#FR-21`) : il suit les fragments de texte dans
    /// l'ordre d'émission ; le texte est déjà masqué avant troncature et plafonné par le profil
    /// amont. Le mappage le recopie sans transformation.
    ReasoningDelta {
        /// Rang du tour auquel appartient le fragment.
        #[ts(type = "number")]
        turn: u64,
        /// Texte du fragment de raisonnement, déjà masqué et plafonné par l'amont.
        text: String,
        /// Durée du raisonnement en millisecondes, quand elle est connue (tâche 0.15.0
        /// « durée du raisonnement dans l'historique », `./http/routes.sdd`, `lymaille` 0.12.0) :
        /// seule la relecture de l'historique la porte, reprise du raisonnement persisté ; le
        /// flux direct ne l'a pas (`None`). Omise du JSON quand absente.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(type = "number")]
        duration_ms: Option<u64>,
    },
    /// Statistiques d'un tour terminé (`EventKind::TurnStats`, `lymaille` 0.7.3,
    /// `agent-sessions/session#FR-22`) : une par tour ayant émis `TurnStarted`, avant
    /// `TurnEnded`. Les trois `Option` sont omis du JSON quand absents ; `ttft_ms` porte une
    /// entrée par tentative d'inférence, `null` pour une tentative sans fragment de texte.
    TurnStats {
        /// Rang du tour dans sa session.
        #[ts(type = "number")]
        turn: u64,
        /// Durée totale du tour, en millisecondes.
        #[ts(type = "number")]
        elapsed_ms: u64,
        /// Somme des durées des tentatives d'inférence du tour, en millisecondes.
        #[ts(type = "number")]
        inference_ms: u64,
        /// Temps passé des appels d'outils du tour, en millisecondes, sans double-comptage des
        /// appels imbriqués.
        #[ts(type = "number")]
        tools_ms: u64,
        /// Nombre de tentatives d'inférence du runner principal, rejouages compris, sans les
        /// appels du résumeur de compaction.
        #[ts(type = "number")]
        steps: u64,
        /// Jetons des prompts, accumulés sur les événements [`TokenUsage`](Self::TokenUsage) du
        /// tour.
        #[ts(type = "number")]
        prompt_tokens: u64,
        /// Jetons des complétions, accumulés sur les événements [`TokenUsage`](Self::TokenUsage)
        /// du tour.
        #[ts(type = "number")]
        completion_tokens: u64,
        /// Jetons de raisonnement, accumulés sur les valeurs reportées seulement ; absent du
        /// JSON quand le serveur n'en a reporté aucun.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(type = "number")]
        reasoning_tokens: Option<u64>,
        /// Temps jusqu'au premier jeton de chaque tentative, en millisecondes ; `null` pour une
        /// tentative qui n'a reçu aucun fragment de texte.
        #[ts(type = "Array<number | null>")]
        ttft_ms: Vec<Option<u64>>,
        /// Moyenne des valeurs présentes de `ttft_ms`, arrondie vers le bas ; absente du JSON
        /// quand aucune tentative n'a reçu de fragment de texte.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(type = "number")]
        mean_ttft_ms: Option<u64>,
        /// Jetons par seconde en millièmes (`completion_tokens * 1000 / inference_ms`, arrondi
        /// vers le bas) ; absent du JSON quand `inference_ms` est nul.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(type = "number")]
        tokens_per_second_milli: Option<u64>,
    },
    /// Jetons utilisés dans la fenêtre de contexte de la session (`EventKind::ContextUsage`,
    /// `lymaille` 0.7.3, `agent-sessions/context-window#FR-12`) : des comptages seulement, aucun
    /// contenu de session.
    ContextUsage {
        /// Jetons utilisés dans la fenêtre de contexte.
        #[ts(type = "number")]
        used: u64,
        /// Nombre maximal de jetons de la fenêtre de contexte.
        #[ts(type = "number")]
        max: u64,
        /// L'usage est une estimation plutôt qu'un comptage exact.
        estimated: bool,
    },
    /// La fenêtre de contexte de la session a été compactée (`EventKind::ContextCompacted`,
    /// `lymaille` 0.7.3, `agent-sessions/context-window#FR-12`) : des comptages de jetons
    /// seulement, aucun contenu de session.
    ContextCompacted {
        /// Jetons avant la compaction.
        #[ts(type = "number")]
        before: u64,
        /// Jetons après la compaction.
        #[ts(type = "number")]
        after: u64,
    },
    /// Un appel de l'outil `skill` (`EventKind::SkillCall`, `lymaille` 0.7.5, tâche #151) : la
    /// forme réellement exécutée (`list`, `search` ou `load`), ses arguments et son résultat —
    /// le texte rendu d'une liste ou d'une recherche, **rien** pour un chargement, ou le texte
    /// d'une erreur. Tous les textes sont déjà masqués et bornés par `lymaille`, comme ceux
    /// d'un `ScriptRecord`. Identique en direct (miroir de l'événement amont) et à la relecture
    /// d'historique (`../http/routes.sdd`, qui y reconstruit l'agent).
    Skill {
        /// Agent qui a exécuté l'appel : **vide** pour un événement en direct (la variante
        /// amont ne porte pas d'agent), nom de l'agent de la session à la relecture.
        agent: String,
        /// Forme réellement exécutée : `list`, `search` ou `load`.
        form: String,
        /// Texte de la recherche d'une forme `search`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        /// Nom du skill d'une forme `load`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Nom du document annexé d'une forme `load`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        document: Option<String>,
        /// Texte rendu d'un appel `list` ou `search`. Absent pour un `load` et pour un appel
        /// en échec.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<String>,
        /// Texte de l'erreur d'un appel en échec.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    /// Événement amont non reflété (`MemoryChanged`, `TargetOpened` et toute variante future) :
    /// le nom de variante tel que `lymaille` le sérialise, aucun contenu.
    Other {
        /// Nom de la variante amont.
        name: String,
    },
    /// Événement émis par l'hôte seul (./hub.sdd, `publish_host`) : la crate transporte `kind`
    /// et `payload` sans jamais interpréter ce dernier.
    Host {
        /// Nature de l'événement, choisie par l'hôte.
        kind: String,
        /// Contenu libre typé par l'hôte, jamais interprété ni journalisé par la crate.
        #[ts(type = "unknown")]
        payload: Value,
    },
}

/// Une tâche de la todo d'une session (`./event.sdd`, amendement 0.15.0) : la liste COMPLÈTE
/// voyage avec l'événement [`TodoChanged`](SessionEventKind::TodoChanged). Le texte est masqué
/// comme le reste des événements.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct TodoEntry {
    /// Identifiant de la tâche : un entier croissant dans la liste, jamais réutilisé.
    #[ts(type = "number")]
    pub id: u64,
    /// Texte de la tâche, déjà masqué.
    pub text: String,
    /// État de la tâche : `pending`, `in_progress` ou `done`.
    #[ts(type = "\"pending\" | \"in_progress\" | \"done\"")]
    pub status: String,
}

/// Résultat d'un tour ou d'un run — miroir de `lymaille::Outcome` en `snake_case`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum SessionOutcome {
    /// Le résultat est valide.
    Valid,
    /// Le tour ou le run a échoué.
    Failed,
    /// L'hôte a annulé le tour ou le run.
    Cancelled,
}

/// Conversion infaillible de l'événement amont vers son miroir typé : variante reflétée →
/// variante typée équivalente, toute autre variante → [`Other`](SessionEventKind::Other) avec le
/// nom de variante. Les champs textuels sont recopiés tels quels (déjà masqués par `lymaille`,
/// jamais un secret) ; le texte d'un script et les arguments d'un appel MCP sont laissés derrière.
impl From<&Event> for SessionEvent {
    fn from(event: &Event) -> Self {
        Self {
            session: event.session.as_str().to_owned(),
            at: timestamp_rfc3339(event.at),
            kind: kind_of(&event.kind),
        }
    }
}

/// Écrit dans `dir` un fichier `.ts` par type exporté et rend les chemins écrits ; `dir` est
/// créé au besoin. L'ensemble (amendement du 2026-11-13, issue #72) : les événements de session
/// (`SessionEvent`, `SessionEventKind`, `SessionOutcome`, `TodoEntry` — amendement 0.15.0), les
/// types de définition de `lymaille`
/// (`AgentDefinition`, `ModelProfile`, `Provider`, `Toolset` avec `Skill`/`TypeRequirement`/
/// `ParamDecl`/`RoleDecl`, `ContextType` avec `RoleSpec`, `ToolsetContext` avec `ContextLevel`)
/// et les types dont leurs déclarations importent les déclarations (`AgentKind`, `SandboxLimits`,
/// `SamplingParams`, `ReasoningEventsConfig` — amendement lymaille 0.7.3, importée par
/// `ModelProfile` —, `ReplayMode`, `ProviderLevel`, `SessionKind`, et `JsonValue` pour les champs
/// `serde_json::Value` de la bibliothèque amont), les `Model` des dix ressources de
/// `../definitions/` (un fichier nommé d'après l'entité : `agent.ts`, `private_agent.ts`, …), et
/// les corps de requête et de réponse de la surface de session de `../http/routes.sdd`
/// (`CreateBody`, `TextBody`, `SessionBody`, `ResumeBody`, `HistoryBody`).
///
/// Un seul appel, un seul répertoire, la liste rendue contient tous les chemins écrits ; les
/// fichiers importables entre eux (mêmes noms que les imports `ts-rs`, répertoire plat à
/// l'exception de `serde_json/JsonValue.ts`). L'ensemble est déterministe : mêmes chemins et
/// mêmes octets à chaque appel, sans horodatage. L'export TypeScript se fait **côté application**
/// (arbitré le 2026-11-03) : la crate ne commite ni ne publie aucun fichier `.ts`, les types ne
/// portent pas `#[ts(export)]` et `cargo test` n'en écrit jamais.
///
/// # Errors
///
/// [`LymailleError::Store`] (`MRD-LYMAILLE-009`) : panne d'entrée-sortie (création du répertoire,
/// écriture d'un fichier) ou panne de génération ; le texte rendu ne cite aucun chemin hors de
/// `dir`.
pub fn export_typescript(dir: &Path) -> Result<Vec<PathBuf>, LymailleError> {
    std::fs::create_dir_all(dir)
        .map_err(|error| LymailleError::Store(format!("export directory unavailable: {error}")))?;
    let files = [
        export_one::<SessionEvent>(dir, "SessionEvent"),
        export_one::<SessionEventKind>(dir, "SessionEventKind"),
        export_one::<SessionOutcome>(dir, "SessionOutcome"),
        // Amendement 0.15.0 (`./event.sdd`) : l'entrée de todo que porte l'événement
        // `TodoChanged` — importée par `SessionEventKind.ts`, donc rendue (fermeture complète).
        export_one::<TodoEntry>(dir, "TodoEntry"),
        // Le type des champs JSON de la bibliothèque amont, cité par ses imports.
        export_one::<serde_json::Value>(dir, "serde_json/JsonValue"),
        // Les types que les définitions ci-dessous importent, rendus avant elles (ordre stable).
        export_one::<::lymaille::AgentKind>(dir, "AgentKind"),
        export_one::<::lymaille::SandboxLimits>(dir, "SandboxLimits"),
        export_one::<::lymaille::SamplingParams>(dir, "SamplingParams"),
        // Amendement lymaille 0.7.3 : `ModelProfile` importe sa configuration d'événements de
        // raisonnement (`reasoning_events`) — fermeture complète des imports, `Must` de
        // ./event.sdd (arbitrage du 2026-11-16).
        export_one::<::lymaille::ReasoningEventsConfig>(dir, "ReasoningEventsConfig"),
        export_one::<::lymaille::ReplayMode>(dir, "ReplayMode"),
        export_one::<::lymaille::ProviderLevel>(dir, "ProviderLevel"),
        export_one::<::lymaille::ParamDecl>(dir, "ParamDecl"),
        export_one::<::lymaille::RoleDecl>(dir, "RoleDecl"),
        export_one::<::lymaille::Skill>(dir, "Skill"),
        export_one::<::lymaille::TypeRequirement>(dir, "TypeRequirement"),
        export_one::<::lymaille::RoleSpec>(dir, "RoleSpec"),
        export_one::<::lymaille::SessionKind>(dir, "SessionKind"),
        export_one::<::lymaille::ContextLevel>(dir, "ContextLevel"),
        // Les types de définition de `lymaille`.
        export_one::<::lymaille::AgentDefinition>(dir, "AgentDefinition"),
        export_one::<::lymaille::ModelProfile>(dir, "ModelProfile"),
        export_one::<::lymaille::Provider>(dir, "Provider"),
        export_one::<::lymaille::Toolset>(dir, "Toolset"),
        export_one::<::lymaille::ContextType>(dir, "ContextType"),
        export_one::<::lymaille::ToolsetContext>(dir, "ToolsetContext"),
        // Les `Model` des onze ressources, un fichier par entité (nom du `Scenario` de chaque
        // spec de `../definitions/`).
        export_one::<crate::lymaille::definitions::agent::Model>(dir, "AgentModel"),
        export_one::<crate::lymaille::definitions::private_agent::Model>(dir, "PrivateAgentModel"),
        export_one::<crate::lymaille::definitions::profile::Model>(dir, "ProfileModel"),
        export_one::<crate::lymaille::definitions::provider::Model>(dir, "ProviderModel"),
        export_one::<crate::lymaille::definitions::toolset::Model>(dir, "ToolsetModel"),
        export_one::<crate::lymaille::definitions::private_toolset::Model>(dir, "PrivateToolsetModel"),
        export_one::<crate::lymaille::definitions::context_type::Model>(dir, "ContextTypeModel"),
        export_one::<crate::lymaille::definitions::mcp_server::Model>(dir, "McpServerModel"),
        export_one::<crate::lymaille::definitions::catalog_context::Model>(dir, "CatalogContextModel"),
        export_one::<crate::lymaille::definitions::user_context::Model>(dir, "UserContextModel"),
        // Case 0.11.0 de ./event.sdd : le `Model` des types de contexte personnels, exporté
        // comme les dix autres (`#[ts(rename = "PrivateContextTypeModel")]`).
        export_one::<crate::lymaille::definitions::private_context_type::Model>(
            dir,
            "PrivateContextTypeModel",
        ),
        // Les corps de la surface de session (../http/routes.sdd).
        export_one::<crate::lymaille::http::routes::CreateBody>(dir, "CreateBody"),
        export_one::<crate::lymaille::http::routes::TextBody>(dir, "TextBody"),
        export_one::<crate::lymaille::http::routes::SessionBody>(dir, "SessionBody"),
        export_one::<crate::lymaille::http::routes::ResumeBody>(dir, "ResumeBody"),
        export_one::<crate::lymaille::http::routes::HistoryBody>(dir, "HistoryBody"),
        export_one::<crate::lymaille::http::routes::CancelledBody>(dir, "CancelledBody"),
        export_one::<crate::lymaille::http::routes::ListBody>(dir, "ListBody"),
        export_one::<crate::lymaille::http::routes::SessionItem>(dir, "SessionItem"),
        export_one::<crate::lymaille::http::routes::ActivationBody>(dir, "ActivationBody"),
    ];
    let mut written = Vec::with_capacity(files.len());
    for file in files {
        written.push(file?);
    }
    Ok(written)
}

/// Génère le texte TypeScript d'un type et l'écrit dans `dir/{name}.ts` (les sous-répertoires
/// de `name` sont créés au besoin, pour `serde_json/JsonValue`) ; rend le chemin écrit.
fn export_one<T>(dir: &Path, name: &str) -> Result<PathBuf, LymailleError>
where
    T: TS + 'static,
{
    let text = T::export_to_string(&ts_rs::Config::new())
        .map_err(|error| LymailleError::Store(format!("typescript generation failed: {error}")))?;
    let path = dir.join(format!("{name}.ts"));
    if let Some(parent) = path.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        return Err(LymailleError::Store(format!(
            "export directory unavailable: {error}"
        )));
    }
    std::fs::write(&path, text)
        .map_err(|error| LymailleError::Store(format!("typescript export write failed: {error}")))?;
    Ok(path)
}

/// Variante amont vers sa variante typée : les 22 variantes reflétées champ à champ (la moitié
/// « détails » — script, MCP, inférence, dépassement, réponse, bail, run interrompu, skill —
/// est mappée par [`kind_of_suite`], scindée pour la limite de lignes du harnais), toute autre
/// variante (connue ou future) en `Other { name }` — conversion infaillible, `Must` de
/// ./event.sdd.
fn kind_of(kind: &EventKind) -> SessionEventKind {
    match kind {
        EventKind::TurnStarted { turn } => SessionEventKind::TurnStarted { turn: turn.get() },
        EventKind::TextDelta { turn, text } => SessionEventKind::TextDelta {
            turn: turn.get(),
            text: text.clone(),
        },
        // Amendement lymaille 0.7.3 (issues lymaille#48, #49) : le fragment de raisonnement est
        // recopié tel quel — déjà masqué et plafonné par l'amont, sans nouveau masquage.
        // Tâche 0.15.0 « durée du raisonnement dans l'historique » (`./http/routes.sdd`) :
        // **absent en direct** — la durée mesurée par la boucle amont ne voyage pas dans
        // l'événement streamé ; seule la relecture de l'historique la reprend du raisonnement
        // persisté (`./http/routes.rs`, `reasoning_event`).
        EventKind::ReasoningDelta { turn, text } => SessionEventKind::ReasoningDelta {
            turn: turn.get(),
            text: text.clone(),
            duration_ms: None,
        },
        EventKind::TurnEnded {
            turn,
            outcome,
            response,
        } => SessionEventKind::TurnEnded {
            turn: turn.get(),
            outcome: outcome_of(*outcome),
            response: response.clone(),
            // Le code d'échec d'assemblage (issue #124) n'existe pas côté amont : il est
            // porté par le hub via `publish_assembly_failure`, jamais par un miroir.
            code: None,
        },
        // Amendement lymaille 0.7.3 (issue lymaille#49) : les statistiques du tour sont recopiées
        // sans transformation ; les trois `Option` restent absentes du JSON quand elles le sont.
        EventKind::TurnStats {
            turn,
            elapsed_ms,
            inference_ms,
            tools_ms,
            steps,
            prompt_tokens,
            completion_tokens,
            reasoning_tokens,
            ttft_ms,
            mean_ttft_ms,
            tokens_per_second_milli,
        } => SessionEventKind::TurnStats {
            turn: turn.get(),
            elapsed_ms: *elapsed_ms,
            inference_ms: *inference_ms,
            tools_ms: *tools_ms,
            steps: *steps,
            prompt_tokens: *prompt_tokens,
            completion_tokens: *completion_tokens,
            reasoning_tokens: *reasoning_tokens,
            ttft_ms: ttft_ms.clone(),
            mean_ttft_ms: *mean_ttft_ms,
            tokens_per_second_milli: *tokens_per_second_milli,
        },
        EventKind::RunEnded { run, outcome } => SessionEventKind::RunEnded {
            run: run.as_str().to_owned(),
            outcome: outcome_of(*outcome),
        },
        EventKind::TokenUsage { prompt, completion } => SessionEventKind::TokenUsage {
            prompt: *prompt,
            completion: *completion,
        },
        // L'événement amont n'a pas de champ : la liste complète est injectée à l'assemblage
        // (../interactive/assemble.rs, `publish_todo`) — la conversion ne rend qu'une liste vide.
        EventKind::TodoChanged => SessionEventKind::TodoChanged { items: Vec::new() },
        EventKind::TitleChanged { title } => SessionEventKind::TitleChanged { title: title.clone() },
        EventKind::ReviewRequested { reason } => SessionEventKind::ReviewRequested {
            reason: reason.clone(),
        },
        // Amendement lymaille 0.7.3 (issue lymaille#49) : la fenêtre de contexte, comptages
        // seulement, jamais un contenu de session.
        EventKind::ContextUsage { used, max, estimated } => SessionEventKind::ContextUsage {
            used: *used,
            max: *max,
            estimated: *estimated,
        },
        EventKind::ContextCompacted { before, after } => SessionEventKind::ContextCompacted {
            before: *before,
            after: *after,
        },
        // La moitié « détails » est mappée par `kind_of_suite` : `kind_of` dépasserait la limite
        // de lignes du harnais (`clippy::too_many_lines`, pedantic en `deny` — convention de ce
        // fichier, aucun `#[allow]`). Toute variante inconnue de part et d'autre reste en
        // `Other { name }` — conversion infaillible.
        other => kind_of_suite(other),
    }
}

/// La moitié « détails » du mappage amont, scindée hors de [`kind_of`] pour la limite de lignes
/// du harnais (`clippy::too_many_lines`, pedantic en `deny` — convention de ce fichier, aucun
/// `#[allow]`) : le résumé du record de script, l'appel MCP, la reconnexion MCP, le rejouage
/// d'inférence, le dépassement de délai, la réponse coupée, la réponse vide, la perte du bail de
/// tour, le run interrompu, l'appel de skill et le repli [`Other`](SessionEventKind::Other).
/// Conversion infaillible, `Must` de ./event.sdd.
fn kind_of_suite(kind: &EventKind) -> SessionEventKind {
    match kind {
        // Résumé du record de script : agent, durée, résultat déjà tronqué, troncature et
        // erreur ; le source **déjà masqué** par `lymaille` est porté et borné à 16 384
        // caractères à une frontière de caractère (issue #125, amendement du 2026-12-13).
        EventKind::Script(record) => {
            let (script, script_truncated) = borne_script(&record.script);
            SessionEventKind::Script {
                agent: record.agent.clone(),
                script,
                script_truncated,
                duration_ms: record.duration_ms,
                result: record.result.clone(),
                truncated: record.truncated,
                error: record.error.clone(),
                inspection: record.inspection,
            }
        }
        // Résumé de l'appel MCP : rôle, fonction, statut, durée — jamais les arguments.
        EventKind::McpCall(record) => SessionEventKind::McpCall {
            role: record.role.clone(),
            function: record.function.clone(),
            status: record.status.clone(),
            duration_ms: record.duration_ms,
        },
        EventKind::McpReconnect {
            role,
            attempt,
            delay_ms,
        } => SessionEventKind::McpReconnect {
            role: role.clone(),
            attempt: *attempt,
            delay_ms: *delay_ms,
        },
        EventKind::InferenceRetry {
            attempt,
            delay_ms,
            error_class,
        } => SessionEventKind::InferenceRetry {
            attempt: *attempt,
            delay_ms: *delay_ms,
            error_class: error_class.clone(),
        },
        EventKind::Overrun { elapsed_ms } => SessionEventKind::Overrun {
            elapsed_ms: *elapsed_ms,
        },
        EventKind::ResponseTruncated {
            has_text,
            has_tool_calls,
        } => SessionEventKind::ResponseTruncated {
            has_text: *has_text,
            has_tool_calls: *has_tool_calls,
        },
        EventKind::EmptyResponse { will_retry } => SessionEventKind::EmptyResponse {
            will_retry: *will_retry,
        },
        EventKind::TurnLeaseLost { turn } => SessionEventKind::TurnLeaseLost { turn: turn.get() },
        // Run interrompu à la restauration : les identifiants du run et de la session du
        // sous-agent, jamais la tâche confiée ni son résultat (`CON-4`).
        EventKind::RunInterrupted { run, session } => SessionEventKind::RunInterrupted {
            run: run.as_str().to_owned(),
            session: session.as_str().to_owned(),
        },
        // Appel de l'outil `skill` (lymaille 0.7.5, tâche #151) : forme, arguments et
        // résultat recopiés tels quels — déjà masqués et bornés par l'amont, comme ceux d'un
        // script. La variante amont ne porte pas d'agent : valeur neutre en direct ; la
        // relecture d'historique (`../http/routes.sdd`) reconstruit l'événement avec le nom
        // de l'agent de la session.
        EventKind::SkillCall {
            form,
            query,
            name,
            document,
            result,
            error,
        } => SessionEventKind::Skill {
            agent: String::new(),
            form: form.clone(),
            query: query.clone(),
            name: name.clone(),
            document: document.clone(),
            result: result.clone(),
            error: error.clone(),
        },
        other => SessionEventKind::Other {
            name: other_name(other),
        },
    }
}

/// Borne du source d'un script porté par le résumé (issue #125, amendement du 2026-12-13) :
/// 16 384 **caractères**, coupés à une frontière de caractère.
const SCRIPT_BORNE: usize = 16_384;

/// Borne le source `script` à [`SCRIPT_BORNE`] caractères à une frontière de caractère : rend le
/// source borné et un drapeau disant s'il a perdu des caractères à la borne. Le source porté est
/// déjà masqué par `lymaille` (jamais un secret) ; cette borne est la seule coupe appliquée ici.
/// Partagée avec la route d'historique (`../http/routes.sdd`, issue #144) : le source relu de
/// l'état persisté est borné comme le source du direct.
pub(crate) fn borne_script(script: &str) -> (String, bool) {
    if script.chars().count() <= SCRIPT_BORNE {
        return (script.to_owned(), false);
    }
    let coupe: String = script.chars().take(SCRIPT_BORNE).collect();
    (coupe, true)
}

/// Instant amont (millisecondes depuis l'époque) en RFC 3339 UTC. Un instant hors de portée de
/// `chrono` est ramené à l'heure courante, comme dans `../store/audit.rs` : la conversion ne
/// peut pas échouer et une horodatage approximatif vaut mieux qu'un événement perdu. Partagée
/// avec le hub (`publish_assembly_failure`, issue #124) — même conversion RFC 3339 UTC.
pub(crate) fn timestamp_rfc3339(at: Timestamp) -> String {
    let millis = i64::try_from(at.as_millis()).unwrap_or(i64::MAX);
    let moment = chrono::DateTime::from_timestamp_millis(millis).unwrap_or_else(chrono::Utc::now);
    moment.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Résultat amont vers son miroir. `Outcome` est `#[non_exhaustive]` : un résultat futur,
/// inconnu de ce miroir, tombe dans `Failed` — seul `Valid` affirme un résultat valide.
fn outcome_of(outcome: Outcome) -> SessionOutcome {
    match outcome {
        Outcome::Valid => SessionOutcome::Valid,
        Outcome::Cancelled => SessionOutcome::Cancelled,
        _ => SessionOutcome::Failed,
    }
}

/// Nom de la variante amont telle que `lymaille` la sérialise : une variante unitaire rend un
/// texte, une variante à données un objet à une seule clé. Repli prudent `"Unknown"` si la
/// sérialisation surprenait (inatteignable sur ces types en pratique).
fn other_name(kind: &EventKind) -> String {
    match serde_json::to_value(kind) {
        Ok(Value::String(name)) => name,
        Ok(Value::Object(map)) => map
            .into_iter()
            .next()
            .map_or_else(|| String::from("Unknown"), |(name, _)| name),
        Ok(_) | Err(_) => String::from("Unknown"),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::SessionEvent;
    use super::SessionEventKind;
    use super::SessionOutcome;
    use super::TodoEntry;
    use super::export_typescript;
    use ::lymaille::Event;
    use ::lymaille::EventKind;
    use ::lymaille::McpInput;
    use ::lymaille::McpRecord;
    use ::lymaille::Outcome;
    use ::lymaille::Redactor;
    use ::lymaille::RunId;
    use ::lymaille::ScriptInput;
    use ::lymaille::ScriptRecord;
    use ::lymaille::SessionId;
    use ::lymaille::Timestamp;
    use ::lymaille::TurnId;

    /// Instant fixe de fixture.
    const AT: u64 = 1_730_000_000_000;

    fn session(id: &str) -> SessionId {
        SessionId::new(id).expect("un texte non vide fait un identifiant de session")
    }

    fn event(session_id: &str, kind: EventKind) -> Event {
        Event::new(session(session_id), Timestamp::from_millis(AT), kind)
    }

    /// Marqueur de texte de script qui ne doit jamais sortir d'un résumé.
    const SCRIPT_MARKER: &str = "SK-marque-du-texte-du-script";

    fn secret_looking_script() -> String {
        format!("let cle = \"{SCRIPT_MARKER}\";")
    }

    /// Scenario « un événement de tour est typé » : `TextDelta` devient le JSON typé attendu,
    /// `turn` un nombre, `at` l'RFC 3339 UTC de l'instant amont.
    #[test]
    fn un_evenement_de_tour_est_type() {
        let upstream = event(
            "s1",
            EventKind::TextDelta {
                turn: TurnId::new(3),
                text: "bon".to_owned(),
            },
        );
        let value = serde_json::to_value(SessionEvent::from(&upstream)).expect("un miroir sérialise");
        assert_eq!(value["session"], json!("s1"));
        assert_eq!(
            value["kind"],
            json!({"type": "text_delta", "turn": 3, "text": "bon"})
        );
        assert!(
            value["kind"]["turn"].is_number(),
            "`turn` est un nombre JSON : {value}"
        );
        let at = value["at"].as_str().expect("at est un texte");
        let parsed = chrono::DateTime::parse_from_rfc3339(at)
            .unwrap_or_else(|error| panic!("`at` est de l'RFC 3339 : {at} : {error}"));
        assert_eq!(
            u64::try_from(parsed.timestamp_millis()).expect("un instant d'époque en portée u64"),
            AT
        );
    }

    /// Amendement 2026-12-13 (issue #125) : le résumé d'un script porte le source **déjà
    /// masqué** par `lymaille` — la règle « ni texte de script » est levée pour le
    /// propriétaire de la session ; les autres champs du résumé sont inchangés.
    #[test]
    fn un_script_est_resume_avec_son_source_masque() {
        let mut redactor = Redactor::new();
        redactor
            .add_secret(SCRIPT_MARKER)
            .expect("le marqueur de fixture est assez long pour être un secret");
        let script = secret_looking_script();
        let input = ScriptInput::new("agent-a", &script, "42", Duration::from_millis(4))
            .with_error("runtime error: boom");
        let record = ScriptRecord::new(&redactor, 2000, input);
        let upstream = event("s1", EventKind::Script(record));
        let mirrored = SessionEvent::from(&upstream);
        let SessionEventKind::Script {
            agent,
            script,
            script_truncated,
            duration_ms,
            result,
            truncated,
            error,
            inspection,
        } = &mirrored.kind
        else {
            panic!("un Script se miroite en Script : {:?}", mirrored.kind)
        };
        assert_eq!(agent, "agent-a");
        assert_eq!(*duration_ms, 4);
        assert_eq!(result, "42");
        assert!(!truncated);
        assert!(!inspection, "un script ordinaire n'est pas une inspection");
        assert_eq!(error.as_deref(), Some("runtime error: boom"));
        assert!(!script_truncated, "un source court n'est pas tronqué : {script}");
        assert!(
            !script.contains(SCRIPT_MARKER),
            "le source porté est le source masqué par l'amont : {script}"
        );
        assert!(
            script.contains("*redacted secret*"),
            "le masque de l'amont traverse le miroir : {script}"
        );
    }

    /// Scenario « le script exécuté est porté, borné et masqué » (issue #125) : un
    /// `ScriptRecord` au script masqué de 20 000 caractères se convertit en un événement
    /// dont `script` en porte 16 384 (frontière de caractère) et `script_truncated` vaut
    /// `true`.
    #[test]
    fn le_script_execute_est_porte_borne_et_masque() {
        let mut redactor = Redactor::new();
        redactor
            .add_secret(SCRIPT_MARKER)
            .expect("le marqueur de fixture est assez long pour être un secret");
        let script = format!("let cle = \"{SCRIPT_MARKER}\"; {}\u{e9}", "x".repeat(20_000));
        let input = ScriptInput::new("agent-a", &script, "42", Duration::from_millis(4));
        let record = ScriptRecord::new(&redactor, 2000, input);
        let upstream = event("s1", EventKind::Script(record));
        let mirrored = SessionEvent::from(&upstream);
        let SessionEventKind::Script {
            script,
            script_truncated,
            ..
        } = &mirrored.kind
        else {
            panic!("un Script se miroite en Script : {:?}", mirrored.kind)
        };
        assert_eq!(
            script.chars().count(),
            16_384,
            "le source est borné à 16 384 caractères"
        );
        assert!(
            script_truncated,
            "la coupure à la borne est signalée : {script_truncated}"
        );
        assert!(
            !script.contains(SCRIPT_MARKER),
            "le source porté reste masqué par l'amont"
        );
    }

    /// Scenario « un événement journalisé avant ces champs se relit » (issue #125) : le
    /// JSON d'un `script` sans les champs neufs se désérialise avec `script` vide et
    /// `script_truncated` faux.
    #[test]
    fn un_script_journalise_avant_les_champs_neufs_se_relit() {
        let brut = json!({
            "session": "s1",
            "at": "2026-12-01T00:00:00.000Z",
            "kind": {
                "type": "script",
                "agent": "agent-a",
                "duration_ms": 4,
                "result": "42",
                "truncated": false,
                "error": null
            }
        });
        let event: SessionEvent =
            serde_json::from_value(brut).expect("un script journalisé sans les champs neufs se relit");
        let SessionEventKind::Script {
            script,
            script_truncated,
            agent,
            result,
            ..
        } = event.kind
        else {
            panic!("un script se relit en Script : {:?}", event.kind)
        };
        assert_eq!(script, "", "le source absent se relit vide");
        assert!(!script_truncated, "la troncature absente se relit fausse");
        assert_eq!(agent, "agent-a");
        assert_eq!(result, "42");
    }

    /// Scenario « un script d'inspection est marqué » (tâche 0.13.0) : un événement `Script`
    /// amont marqué par `ScriptInput::with_inspection` se projette avec `inspection: true`, le
    /// JSON le porte ; un ordinaire (sans marque) n'a pas la clé.
    #[test]
    fn un_script_d_inspection_est_marque() {
        let redactor = Redactor::new();
        let inspecte = ScriptRecord::new(
            &redactor,
            2000,
            ScriptInput::new("agent-a", "let x = 1;", "42", Duration::from_millis(4)).with_inspection(),
        );
        let ordinaire = ScriptRecord::new(
            &redactor,
            2000,
            ScriptInput::new("agent-a", "let x = 1;", "42", Duration::from_millis(4)),
        );
        assert!(inspecte.inspection, "la marque traverse le record amont");
        assert!(!ordinaire.inspection, "sans marque, l'amont est ordinaire");

        let miroir = SessionEvent::from(&event("s1", EventKind::Script(inspecte)));
        let SessionEventKind::Script { inspection, .. } = &miroir.kind else {
            panic!("un Script se miroite en Script : {:?}", miroir.kind)
        };
        assert!(*inspection, "la marque est reprise de l'amont");
        let value = serde_json::to_value(&miroir).expect("un miroir sérialise");
        assert_eq!(
            value["kind"]["inspection"],
            json!(true),
            "le JSON porte la marque : {value}"
        );

        let miroir = SessionEvent::from(&event("s1", EventKind::Script(ordinaire)));
        let value = serde_json::to_value(&miroir).expect("un miroir sérialise");
        assert!(
            value["kind"].get("inspection").is_none(),
            "un script ordinaire n'a pas la clé : {value}"
        );
    }

    /// Scenario « un script d'inspection est marqué » — « journalisé puis relu » : l'aller-retour
    /// serde d'un `Script` marqué conserve la marque ; un JSON journalisé avant l'amendement
    /// (sans la clé) se relit avec `inspection` faux.
    #[test]
    fn la_marque_d_inspection_survit_au_journal() {
        let inspecte = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-12-01T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::Script {
                agent: "agent-a".to_owned(),
                script: "let x = 1;".to_owned(),
                script_truncated: false,
                duration_ms: 4,
                result: "42".to_owned(),
                truncated: false,
                error: None,
                inspection: true,
            },
        };
        let text = serde_json::to_string(&inspecte).expect("un miroir sérialise");
        let back: SessionEvent = serde_json::from_str(&text).expect("un miroir journalisé se relit");
        assert_eq!(back, inspecte, "l'aller-retour serde conserve la marque");

        let brut = json!({
            "session": "s1",
            "at": "2026-12-01T00:00:00.000Z",
            "kind": {
                "type": "script",
                "agent": "agent-a",
                "duration_ms": 4,
                "result": "42",
                "truncated": false,
                "error": null
            }
        });
        let event: SessionEvent =
            serde_json::from_value(brut).expect("un script journalisé sans la marque se relit");
        let SessionEventKind::Script { inspection, .. } = event.kind else {
            panic!("un script se relit en Script : {:?}", event.kind)
        };
        assert!(!inspection, "sans la clé, la marque se relit fausse");
    }

    /// Scenario « un événement journalisé avant ces champs se relit » (issue #124) : le JSON
    /// d'un `turn_ended` sans le champ `code` se relit avec `code` absent ; un `turn_ended`
    /// porteur du code (échec d'assemblage) fait un aller-retour serde identique, et la
    /// sérialisation d'un `turn_ended` sans code ne porte pas la clé (verrouillé par les
    /// assertions JSON exactes de l'historique et du flux).
    #[test]
    fn un_turn_ended_journalise_sans_le_code_se_relit() {
        let brut = json!({
            "session": "s1",
            "at": "2026-12-01T00:00:00.000Z",
            "kind": {
                "type": "turn_ended",
                "turn": 1,
                "outcome": "valid",
                "response": "fin"
            }
        });
        let event: SessionEvent =
            serde_json::from_value(brut).expect("un turn_ended journalisé sans le code se relit");
        let SessionEventKind::TurnEnded { code, .. } = event.kind else {
            panic!("un turn_ended se relit en turn_ended : {:?}", event.kind)
        };
        assert_eq!(code, None, "le code absent se relit absent");
        let avec_code = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-12-01T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::TurnEnded {
                turn: 1,
                outcome: SessionOutcome::Failed,
                response: "session assembly failed".to_owned(),
                code: Some("profile_missing".to_owned()),
            },
        };
        let texte = serde_json::to_string(&avec_code).expect("un miroir sérialise");
        let back: SessionEvent = serde_json::from_str(&texte).expect("un miroir sérialisé se désérialise");
        assert_eq!(back, avec_code, "l'aller-retour serde est identique");
        assert!(
            texte.contains("profile_missing"),
            "le code d'un échec d'assemblage est porté : {texte}"
        );
    }

    /// Scenario « un appel MCP est résumé sans ses arguments » : `role`, `function`, `status`,
    /// `duration_ms` passent, les arguments jamais.
    #[test]
    fn un_appel_mcp_est_resume_sans_ses_arguments() {
        let record = McpRecord::new(
            &Redactor::default(),
            McpInput::new(
                "monitoring",
                "query",
                &json!({"token_like": "x"}),
                "ok",
                Duration::from_millis(9),
            ),
        );
        let upstream = event("s1", EventKind::McpCall(record));
        let mirrored = SessionEvent::from(&upstream);
        let SessionEventKind::McpCall {
            role,
            function,
            status,
            duration_ms,
        } = &mirrored.kind
        else {
            panic!("un McpCall se miroite en McpCall : {:?}", mirrored.kind)
        };
        assert_eq!(role, "monitoring");
        assert_eq!(function, "query");
        assert_eq!(status, "ok");
        assert_eq!(*duration_ms, 9);
        let text = serde_json::to_string(&mirrored).expect("un miroir sérialise");
        assert!(
            !text.contains("token_like"),
            "les arguments d'un appel MCP ne traversent jamais le miroir : {text}"
        );
    }

    /// Tâche « Alignement `lymaille` 0.2.0 » (`../interactive/event.sdd`) : `EmptyResponse` est
    /// un événement **typé** (miroir de la variante amont 0.2.0), pas un `Other` — sérialisé
    /// sous `type` = `empty_response` avec le booléen `will_retry` et aucun autre contenu.
    #[test]
    fn une_reponse_vide_est_miroitee_en_empty_response() {
        for will_retry in [true, false] {
            let upstream = event("s1", EventKind::EmptyResponse { will_retry });
            let value = serde_json::to_value(SessionEvent::from(&upstream)).expect("un miroir sérialise");
            assert_eq!(
                value["kind"],
                json!({"type": "empty_response", "will_retry": will_retry}),
                "`EmptyResponse` est une variante typée, pas un `Other`"
            );
        }
    }

    /// Tâche « Alignement `lymaille` 0.3.0 » (`../interactive/event.sdd`) : `TurnLeaseLost` est
    /// un événement **typé** (miroir de la variante amont 0.3.0), jamais un `Other` — sérialisé
    /// sous `type` = `turn_lease_lost` avec `turn` numérique et aucun autre contenu.
    #[test]
    fn une_perte_de_bail_est_miroitee_en_turn_lease_lost() {
        let upstream = event("s1", EventKind::TurnLeaseLost { turn: TurnId::new(3) });
        let value = serde_json::to_value(SessionEvent::from(&upstream)).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "turn_lease_lost", "turn": 3}),
            "`TurnLeaseLost` est une variante typée, pas un `Other`"
        );
        assert!(
            value["kind"]["turn"].is_number(),
            "`turn` est un nombre JSON : {value}"
        );
    }

    /// Tâche « Alignement `lymaille` 0.3.0 » : l'export TypeScript de `SessionEventKind` porte la
    /// variante `turn_lease_lost`, dont `turn` est typé `number` (jamais `bigint`).
    #[test]
    fn la_perte_de_bail_est_exportee_avec_turn_en_number() {
        let dir = scratch_dir("export-turn-lease-lost");
        export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        let debut = kinds
            .find("turn_lease_lost")
            .expect("la variante turn_lease_lost figure dans l'export");
        let variante = kinds
            .get(debut..)
            .and_then(|reste| reste.find('}').and_then(|fin| reste.get(..fin)))
            .expect("la variante se termine par une accolade");
        assert!(
            variante.contains("turn: number"),
            "`turn` de la variante turn_lease_lost est typé number : {variante}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « un run interrompu est typé » (2026-12-07, lot 9, DSD `FR-7`, `OI-5`) : la
    /// variante amont `RunInterrupted` de `lymaille` 0.6.0 se miroite en variante **typée**
    /// portée par ses identifiants, jamais en `Other` ; le JSON porte `"type":
    /// "run_interrupted"` et seulement les clés `run` et `session` (jamais la tâche ni le
    /// résultat, `CON-4`) ; l'aller-retour serde est identique.
    #[test]
    fn un_run_interrompu_est_miroite_en_run_interrupted() {
        let upstream = event(
            "s1",
            EventKind::RunInterrupted {
                run: RunId::new("r1").expect("un texte non vide fait un identifiant de run"),
                session: session("s1-r1"),
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert_eq!(
            mirrored.kind,
            SessionEventKind::RunInterrupted {
                run: "r1".to_owned(),
                session: "s1-r1".to_owned(),
            },
            "un run interrompu se miroite en variante typée, pas en `Other`"
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "run_interrupted", "run": "r1", "session": "s1-r1"})
        );
        let kind = value["kind"].as_object().expect("kind est un objet");
        let mut keys: Vec<&str> = kind.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["run", "session", "type"],
            "seulement les identifiants du run et de sa session : {value}"
        );
        let text = serde_json::to_string(&mirrored).expect("un miroir sérialise");
        let back: SessionEvent = serde_json::from_str(&text).expect("un miroir sérialisé se désérialise");
        assert_eq!(back, mirrored, "l'aller-retour serde est identique");
    }

    /// Scenario « les variantes propres à miryad se sérialisent sous leur nom » (2026-12-07,
    /// lot 9, DSD `DEC-5` (c), (d), `OI-5`) : `AutoTurnStarted` et `WatcherDisarmed` se
    /// sérialisent sous `type` = `auto_turn_started` / `watcher_disarmed`, l'aller-retour serde
    /// est identique, aucune clé de texte (`text`, `message`, `task`) n'existe, et **aucune
    /// conversion `From<&Event>` ne les produit** : le gestionnaire les publie seul
    /// (./hub.sdd, `publish_delegation`).
    #[test]
    fn les_variantes_propres_a_miryad_se_serialisent_sous_leur_nom() {
        let auto = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-12-07T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::AutoTurnStarted {
                watchers: vec!["w1".to_owned(), "w2".to_owned()],
            },
        };
        let value = serde_json::to_value(&auto).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "auto_turn_started", "watchers": ["w1", "w2"]})
        );
        let disarmed = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-12-07T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::WatcherDisarmed {
                watcher: "w1".to_owned(),
            },
        };
        let value_disarmed = serde_json::to_value(&disarmed).expect("un miroir sérialise");
        assert_eq!(
            value_disarmed["kind"],
            json!({"type": "watcher_disarmed", "watcher": "w1"})
        );
        for forbidden in ["text", "message", "task"] {
            for value in [&value, &value_disarmed] {
                let kind = value["kind"].as_object().expect("kind est un objet");
                assert!(
                    !kind.contains_key(forbidden),
                    "aucune clé `{forbidden}` dans un événement de délégation : {value}"
                );
            }
        }
        for mirrored in [auto, disarmed] {
            let text = serde_json::to_string(&mirrored).expect("un miroir sérialise");
            let back: SessionEvent = serde_json::from_str(&text).expect("un miroir sérialisé se désérialise");
            assert_eq!(back, mirrored, "l'aller-retour serde est identique");
        }
        let upstream_kinds = vec![
            EventKind::RunInterrupted {
                run: RunId::new("r1").expect("un texte non vide fait un identifiant de run"),
                session: session("s1-r1"),
            },
            EventKind::MemoryChanged {
                level: "user".to_owned(),
                id: "m1".to_owned(),
            },
            EventKind::TargetOpened {
                kind: "definition".to_owned(),
                name: "agent/ctx".to_owned(),
            },
            EventKind::TurnStarted { turn: TurnId::new(1) },
        ];
        for upstream in upstream_kinds {
            let converted = SessionEvent::from(&event("s1", upstream));
            assert!(
                !matches!(
                    converted.kind,
                    SessionEventKind::AutoTurnStarted { .. } | SessionEventKind::WatcherDisarmed { .. }
                ),
                "aucune conversion `From<&Event>` ne produit une variante du gestionnaire : {:?}",
                converted.kind
            );
        }
    }

    /// Tâche 0.13.0 (`./event.sdd`, Scenario « le démarrage d'un sous-agent est un événement ») :
    /// `SubagentStarted` se sérialise sous `"type":"subagent_started"` avec les seules clés
    /// `run`, `session` et `agent` — des identifiants, jamais la tâche ni le résultat (`CON-4`) ;
    /// l'aller-retour serde est identique, et **aucune conversion `From<&Event>` ne la produit** :
    /// le lanceur la publie seul (./../driver/launcher.sdd, `publish_delegation`), comme
    /// `AutoTurnStarted` et `WatcherDisarmed`.
    #[test]
    fn le_demarrage_d_un_sous_agent_est_un_evenement() {
        let started = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-12-30T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::SubagentStarted {
                run: "run-1".to_owned(),
                session: "s1-x-run-1".to_owned(),
                agent: "sub_validation".to_owned(),
            },
        };
        let value = serde_json::to_value(&started).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "subagent_started", "run": "run-1", "session": "s1-x-run-1", "agent": "sub_validation"})
        );
        let kind = value["kind"].as_object().expect("kind est un objet");
        let mut keys: Vec<&str> = kind.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["agent", "run", "session", "type"],
            "seulement les identifiants du run, de sa session et de l'agent : {value}"
        );
        for forbidden in ["task", "result"] {
            assert!(
                !kind.contains_key(forbidden),
                "aucune clé `{forbidden}` — ni tâche ni résultat (`CON-4`) : {value}"
            );
        }
        let text = serde_json::to_string(&started).expect("un miroir sérialise");
        let back: SessionEvent = serde_json::from_str(&text).expect("un miroir sérialisé se désérialise");
        assert_eq!(back, started, "l'aller-retour serde est identique");
        let upstream_kinds = vec![
            EventKind::RunInterrupted {
                run: RunId::new("run-1").expect("un texte non vide fait un identifiant de run"),
                session: session("s1-x-run-1"),
            },
            EventKind::RunEnded {
                run: RunId::new("run-1").expect("un texte non vide fait un identifiant de run"),
                outcome: Outcome::Valid,
            },
            EventKind::TurnStarted { turn: TurnId::new(1) },
        ];
        for upstream in upstream_kinds {
            let converted = SessionEvent::from(&event("s1", upstream));
            assert!(
                !matches!(converted.kind, SessionEventKind::SubagentStarted { .. }),
                "aucune conversion `From<&Event>` ne produit `SubagentStarted` : {:?}",
                converted.kind
            );
        }
    }

    /// Scenario « un message utilisateur et un appel d'outil se sérialisent sous des noms
    /// distincts » (amendement historique complet, DSD `DEC-30`) : `UserMessage` et
    /// `ToolCallSummary` portent `type` = `user_message` / `tool_call_summary`, `turn` est un
    /// nombre, aucun champ d'arguments n'existe, et l'aller-retour serde est identique.
    #[test]
    fn un_message_utilisateur_et_un_appel_d_outil_se_serialisent_sous_des_noms_distincts() {
        let user = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-11-05T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::UserMessage {
                turn: 1,
                text: "bonjour".to_owned(),
            },
        };
        let value = serde_json::to_value(&user).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "user_message", "turn": 1, "text": "bonjour"})
        );
        assert!(
            value["kind"]["turn"].is_number(),
            "`turn` est un nombre JSON : {value}"
        );

        let call = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-11-05T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::ToolCallSummary {
                turn: 1,
                tool: "rhai_pad".to_owned(),
                call_id: "c1".to_owned(),
                has_result: true,
            },
        };
        let value = serde_json::to_value(&call).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "tool_call_summary", "turn": 1, "tool": "rhai_pad", "call_id": "c1", "has_result": true})
        );
        assert!(
            value["kind"]["turn"].is_number(),
            "`turn` est un nombre JSON : {value}"
        );
        let kind = value["kind"].as_object().expect("kind est un objet");
        let mut keys: Vec<&str> = kind.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["call_id", "has_result", "tool", "turn", "type"],
            "`ToolCallSummary` ne porte aucun champ d'arguments : {value}"
        );

        for mirrored in [user, call] {
            let text = serde_json::to_string(&mirrored).expect("un miroir sérialise");
            let back: SessionEvent = serde_json::from_str(&text).expect("un miroir sérialisé se désérialise");
            assert_eq!(back, mirrored, "l'aller-retour serde est identique");
        }
    }

    /// Amendement historique complet (DSD `DEC-30`) : `UserMessage` et `ToolCallSummary` sont
    /// **propres à l'historique** — seule la route d'historique les émet. Aucun événement amont
    /// connu, reflété ou non, ne produit ces variantes par `From<&Event>` : `kind_of` ne porte
    /// aucun bras nouveau vers elles.
    #[test]
    fn from_event_ne_produit_jamais_les_variantes_propres_a_l_historique() {
        let record = ScriptRecord::new(
            &Redactor::default(),
            2000,
            ScriptInput::new("agent-a", "let x = 1;", "1", Duration::from_millis(1)),
        );
        let mcp = McpRecord::new(
            &Redactor::default(),
            McpInput::new("monitoring", "query", &json!({}), "ok", Duration::from_millis(1)),
        );
        let upstream_kinds = vec![
            EventKind::TurnStarted { turn: TurnId::new(1) },
            EventKind::TextDelta {
                turn: TurnId::new(1),
                text: "bon".to_owned(),
            },
            EventKind::TurnEnded {
                turn: TurnId::new(1),
                outcome: Outcome::Valid,
                response: "fin".to_owned(),
            },
            EventKind::RunEnded {
                run: RunId::new("run-7").expect("un texte non vide fait un identifiant de run"),
                outcome: Outcome::Valid,
            },
            EventKind::TokenUsage {
                prompt: 1,
                completion: 1,
            },
            EventKind::TodoChanged,
            EventKind::TitleChanged {
                title: "t".to_owned(),
            },
            EventKind::ReviewRequested {
                reason: "r".to_owned(),
            },
            EventKind::Script(record),
            EventKind::McpCall(mcp),
            EventKind::McpReconnect {
                role: "monitoring".to_owned(),
                attempt: 1,
                delay_ms: 1,
            },
            EventKind::InferenceRetry {
                attempt: 1,
                delay_ms: 1,
                error_class: "timeout".to_owned(),
            },
            EventKind::Overrun { elapsed_ms: 1 },
            EventKind::ResponseTruncated {
                has_text: true,
                has_tool_calls: false,
            },
            EventKind::EmptyResponse { will_retry: true },
            EventKind::MemoryChanged {
                level: "user".to_owned(),
                id: "m1".to_owned(),
            },
            EventKind::TargetOpened {
                kind: "definition".to_owned(),
                name: "agent/ctx".to_owned(),
            },
            EventKind::RunInterrupted {
                run: RunId::new("run-7").expect("un texte non vide fait un identifiant de run"),
                session: session("sub-7"),
            },
        ];
        for upstream in upstream_kinds {
            let mirrored = SessionEvent::from(&event("s1", upstream));
            assert!(
                !matches!(
                    mirrored.kind,
                    SessionEventKind::UserMessage { .. } | SessionEventKind::ToolCallSummary { .. }
                ),
                "aucun événement amont ne produit une variante propre à l'historique : {:?}",
                mirrored.kind
            );
        }
    }

    /// Scenario « une variante non reflétée devient Other » : `MemoryChanged` ne passe que par
    /// son nom, sans `level` ni `id`.
    #[test]
    fn une_variante_non_refletee_devient_other() {
        let upstream = event(
            "s1",
            EventKind::MemoryChanged {
                level: "user".to_owned(),
                id: "m1".to_owned(),
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert_eq!(
            mirrored.kind,
            SessionEventKind::Other {
                name: "MemoryChanged".to_owned()
            }
        );
        assert_eq!(
            serde_json::to_value(&mirrored.kind).expect("un kind sérialise"),
            json!({"type": "other", "name": "MemoryChanged"})
        );
    }

    /// Scenario « un événement Host traverse tel quel » : aller-retour JSON à l'identique.
    #[test]
    fn un_evenement_host_traverse_tel_quel() {
        let mirrored = SessionEvent {
            session: "s1".to_owned(),
            at: "2026-11-04T00:00:00.000Z".to_owned(),
            kind: SessionEventKind::Host {
                kind: "dashboard.show".to_owned(),
                payload: json!({"a": [1, 2]}),
            },
        };
        let text = serde_json::to_string(&mirrored).expect("un miroir sérialise");
        let back: SessionEvent = serde_json::from_str(&text).expect("un miroir sérialisé se désérialise");
        assert_eq!(back, mirrored);
    }

    /// Chemin d'un répertoire temporaire unique, sans dépendance `tempfile` (absente des
    /// dev-dependencies de la crate). Partagé par les tests d'export des `Scenario` de
    /// `../definitions/*.sdd` et de `../http/routes.sdd` (issue #72).
    #[must_use]
    pub(crate) fn scratch_dir(tag: &str) -> std::path::PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.subsec_nanos());
        std::env::temp_dir().join(format!("miryad-event-{tag}-{}-{unique:x}", std::process::id()))
    }

    /// Scenario « l'export TypeScript est produit par l'outillage de la crate » : trois fichiers
    /// dans un répertoire inexistant, un second appel identique, `number` jamais `bigint`,
    /// `payload` inconnu, aucun texte de script ni d'arguments.
    #[test]
    fn lexport_typescript_est_produit_par_loutillage_de_la_crate() {
        let dir = scratch_dir("export");
        assert!(!dir.exists(), "le répertoire de test est inexistant");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        for name in ["SessionEvent.ts", "SessionEventKind.ts", "SessionOutcome.ts"] {
            assert!(
                written.contains(&dir.join(name)),
                "les trois fichiers des événements sont écrits : {name} : {written:?}"
            );
        }
        let contents: std::collections::HashMap<_, _> = written
            .iter()
            .map(|path| {
                let text = std::fs::read_to_string(path).expect("le fichier exporté s'écrit et se relit");
                (path.clone(), text)
            })
            .collect();
        let second = export_typescript(&dir).expect("le second appel réussit");
        assert_eq!(second, written, "le second appel rend les mêmes chemins");
        for path in &written {
            let again = std::fs::read_to_string(path).expect("le fichier exporté se relit");
            assert_eq!(
                again,
                *contents.get(path).expect("chemin connu"),
                "le second appel rend le même contenu"
            );
            assert!(
                !again.contains(SCRIPT_MARKER) && !again.contains("token_like"),
                "aucun texte de script ni d'arguments dans {}",
                path.display()
            );
        }
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        for field in ["turn", "duration_ms", "delay_ms"] {
            assert!(
                kinds.contains(&format!("{field}: number")),
                "`{field}` est typé number : {kinds}"
            );
        }
        assert!(
            kinds.contains("payload: unknown"),
            "`payload` est inconnu : {kinds}"
        );
        assert!(!kinds.contains("bigint"), "jamais de bigint : {kinds}");
        for name in ["user_message", "tool_call_summary"] {
            assert!(
                kinds.contains(name),
                "les variantes propres à l'historique apparaissent dans l'export : {name} : {kinds}"
            );
        }
        let outcome =
            std::fs::read_to_string(dir.join("SessionOutcome.ts")).expect("SessionOutcome.ts est écrit");
        for name in ["valid", "failed", "cancelled"] {
            assert!(outcome.contains(name), "`{name}` est en snake_case : {outcome}");
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « un répertoire d'export inutilisable est une erreur » : `dir` est un fichier,
    /// `Store` et rien d'écrit.
    #[test]
    fn un_repertoire_export_inutilisable_est_une_erreur() {
        let path = scratch_dir("export-est-un-fichier");
        std::fs::write(&path, b"pas un repertoire").expect("le fichier-témoin s'écrit");
        let outcome = export_typescript(&path);
        let error = outcome.expect_err("un fichier n'est pas un répertoire d'export");
        assert!(
            matches!(error, crate::lymaille::LymailleError::Store(_)),
            "l'échec d'entrée-sortie est un `Store` : {error}"
        );
        let shown = path.display().to_string();
        assert!(
            !error.to_string().contains(&shown),
            "le texte de l'erreur ne cite pas le chemin : {error}"
        );
        std::fs::remove_file(&path).expect("le fichier-témoin se nettoie");
    }

    /// Les chemins attendus de `export_typescript` — le contrat de l'amendement du 2026-11-13
    /// (issue #72) : trois fichiers d'événements, le helper `JsonValue` des déclarations amont,
    /// les types que les définitions de `lymaille` importent, les six types de définition, les
    /// onze `Model` (fichiers nommés d'après l'entité, comme les `Scenario` de
    /// `../definitions/*.sdd`, case 0.11.0 de ./event.sdd) et les neuf corps de la surface de
    /// session (`../http/routes.sdd`).
    const EXPECTED_EXPORTS: [&str; 44] = [
        "SessionEvent.ts",
        "SessionEventKind.ts",
        "SessionOutcome.ts",
        "TodoEntry.ts",
        "serde_json/JsonValue.ts",
        "AgentKind.ts",
        "SandboxLimits.ts",
        "SamplingParams.ts",
        "ReasoningEventsConfig.ts",
        "ReplayMode.ts",
        "ProviderLevel.ts",
        "ParamDecl.ts",
        "RoleDecl.ts",
        "Skill.ts",
        "TypeRequirement.ts",
        "RoleSpec.ts",
        "SessionKind.ts",
        "ContextLevel.ts",
        "AgentDefinition.ts",
        "ModelProfile.ts",
        "Provider.ts",
        "Toolset.ts",
        "ContextType.ts",
        "ToolsetContext.ts",
        "AgentModel.ts",
        "PrivateAgentModel.ts",
        "ProfileModel.ts",
        "ProviderModel.ts",
        "ToolsetModel.ts",
        "PrivateToolsetModel.ts",
        "ContextTypeModel.ts",
        "McpServerModel.ts",
        "CatalogContextModel.ts",
        "UserContextModel.ts",
        "PrivateContextTypeModel.ts",
        "CreateBody.ts",
        "TextBody.ts",
        "SessionBody.ts",
        "ResumeBody.ts",
        "HistoryBody.ts",
        "CancelledBody.ts",
        "ListBody.ts",
        "SessionItem.ts",
        "ActivationBody.ts",
    ];

    /// Scenario « l'export couvre les définitions, les lignes et les corps de session »
    /// (amendement du 2026-11-13, issue #72) : un fichier pour chacun des types attendus, la
    /// liste rendue les contient tous et rien d'autre ; chaque import `./…` d'un fichier rendu
    /// désigne un chemin rendu (un seul répertoire) ; le second appel rend les mêmes chemins et
    /// les mêmes octets.
    #[test]
    fn lexport_couvre_les_definitions_les_lignes_et_les_corps() {
        let dir = scratch_dir("export-couvre");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue est exactement celle des fichiers attendus"
        );
        for path in &written {
            assert!(
                path.is_file(),
                "chaque chemin rendu est un fichier écrit : {path:?}"
            );
        }
        for path in &written {
            let text = std::fs::read_to_string(path).expect("le fichier exporté se relit");
            for line in text.lines().filter(|line| line.starts_with("import type")) {
                let cible = line
                    .split('"')
                    .nth(1)
                    .unwrap_or_else(|| panic!("un import cite sa cible entre guillemets : {line}"));
                let relative = cible.trim_start_matches("./");
                let imported = dir.join(format!("{relative}.ts"));
                assert!(
                    written.contains(&imported),
                    "{} importe {} : hors des chemins rendus",
                    path.display(),
                    cible
                );
            }
        }
        let contents: std::collections::HashMap<_, _> = written
            .iter()
            .map(|path| {
                let text = std::fs::read_to_string(path).expect("le fichier exporté se relit");
                (path.clone(), text)
            })
            .collect();
        let second = export_typescript(&dir).expect("le second appel réussit");
        assert_eq!(second, written, "le second appel rend les mêmes chemins");
        for path in &written {
            let again = std::fs::read_to_string(path).expect("le fichier exporté se relit");
            assert_eq!(
                again,
                *contents.get(path).expect("chemin connu"),
                "le second appel rend les mêmes octets (déterminisme sans horodatage)"
            );
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « aucun nom exporté ne se confond à la casse près » (issue #93) : deux fichiers
    /// rendus dont les noms ne diffèrent que par la casse seraient un seul fichier sur un système
    /// de fichiers insensible à la casse ; la liste rendue n'en contient donc aucun.
    #[test]
    fn aucun_nom_exporte_ne_se_confond_a_la_casse_pres() {
        let dir = scratch_dir("export-casse");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let mut seen = std::collections::HashSet::new();
        for path in &written {
            let relative = path
                .strip_prefix(&dir)
                .expect("chemin rendu sous le répertoire d'export")
                .display()
                .to_string();
            assert!(
                seen.insert(relative.to_lowercase()),
                "{relative} se confond à la casse près avec un autre nom exporté"
            );
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « l'export TypeScript couvre les variantes de délégation » (2026-12-07, lot 9,
    /// DSD `FR-7`, `OI-5`) : `SessionEventKind.ts` porte les trois variantes de délégation,
    /// `watchers` y est typé `Array<string>`, et la liste rendue ne compte **aucun fichier de
    /// plus** que la liste attendue (`EXPECTED_EXPORTS` inchangée).
    #[test]
    fn lexport_type_couvre_les_variantes_de_delegation() {
        let dir = scratch_dir("export-delegation");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        for name in ["run_interrupted", "auto_turn_started", "watcher_disarmed"] {
            assert!(
                kinds.contains(name),
                "la variante de délégation `{name}` figure dans l'export : {kinds}"
            );
        }
        assert!(
            kinds.contains("watchers: Array<string>"),
            "`watchers` est typé `Array<string>` : {kinds}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Amendement du 2026-12-13 (issues #124 et #125, `./event.sdd`) : `SessionEventKind.ts`
    /// porte le `code` optionnel du `TurnEnded` d'échec d'assemblage et les deux champs du
    /// résumé de script (`script` — le source masqué, `script_truncated` — le drapeau de
    /// coupure à la borne).
    #[test]
    fn lexport_type_couvre_le_code_et_les_champs_de_script() {
        let dir = scratch_dir("export-code-script");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("code"),
            "le `code` du turn_ended figure dans l'export : {kinds}"
        );
        assert!(
            kinds.contains("code?: string | null"),
            "le `code` est optionnel dans l'export : {kinds}"
        );
        assert!(
            kinds.contains("script: string"),
            "le `script` du résumé est typé `string` : {kinds}"
        );
        assert!(
            kinds.contains("script_truncated: boolean"),
            "`script_truncated` est typé `boolean` : {kinds}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Scenario « chaque déclaration exportée correspond à la sérialisation serde »
    /// (amendement du 2026-11-13, issue #72) : pour chaque type de définition de `lymaille`, une
    /// valeur construite par la bibliothèque est sérialisée en JSON ; toutes les clés du JSON
    /// sont des propriétés de la déclaration exportée et toute propriété non optionnelle de la
    /// déclaration est une clé du JSON ; le JSON de la valeur d'exemple est accepté par la
    /// désérialisation de `lymaille`.
    #[test]
    fn chaque_declaration_exportee_correspond_a_la_serialisation_serde() {
        let dir = scratch_dir("export-serde");
        export_typescript(&dir).expect("l'export réussit");
        let agent = ::lymaille::AgentDefinition::new(
            "G_contrat".to_owned(),
            ::lymaille::AgentKind::Sub,
            "prompt de contrat".to_owned(),
        )
        .with_profile("qwen".to_owned());
        let profil =
            ::lymaille::ModelProfile::new("rapide".to_owned(), "fournisseur".to_owned(), "modele".to_owned());
        let fournisseur = ::lymaille::Provider::new(
            "interne".to_owned(),
            "openai".to_owned(),
            "https://api.example/v1".to_owned(),
            None,
            ::lymaille::ProviderLevel::User,
        )
        .expect("le provider de fixture se construit");
        let toolset = ::lymaille::Toolset::new(
            "ts_contrat".to_owned(),
            "toolset de contrat".to_owned(),
            vynil_core::Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "catalogue".to_owned(),
        )
        .expect("le toolset de fixture se construit");
        let type_contexte = ::lymaille::ContextType::new(
            "G_type".to_owned(),
            vynil_core::Semver::parse("1.0.0").expect("la version de fixture se parse"),
            json!({ "type": "object" }),
        )
        .expect("le type de contexte de fixture se construit");
        let contexte =
            ::lymaille::ToolsetContext::new("c_contrat".to_owned(), ::lymaille::ContextLevel::User)
                .expect("le contexte de fixture se construit");
        let cas: Vec<(&str, serde_json::Value)> = vec![
            (
                "AgentDefinition",
                serde_json::to_value(&agent).expect("la fixture sérialise"),
            ),
            (
                "ModelProfile",
                serde_json::to_value(&profil).expect("la fixture sérialise"),
            ),
            (
                "Provider",
                serde_json::to_value(&fournisseur).expect("la fixture sérialise"),
            ),
            (
                "Toolset",
                serde_json::to_value(&toolset).expect("la fixture sérialise"),
            ),
            (
                "ContextType",
                serde_json::to_value(&type_contexte).expect("la fixture sérialise"),
            ),
            (
                "ToolsetContext",
                serde_json::to_value(&contexte).expect("la fixture sérialise"),
            ),
        ];
        for (name, value) in cas {
            let texte = std::fs::read_to_string(dir.join(format!("{name}.ts")))
                .unwrap_or_else(|error| panic!("{name}.ts est écrit : {error}"));
            let champs = decl_fields(&texte);
            let noms: std::collections::BTreeSet<&str> =
                champs.iter().map(|(nom, ..)| nom.as_str()).collect();
            let cles: std::collections::BTreeSet<&String> = value
                .as_object()
                .unwrap_or_else(|| panic!("la fixture {name} sérialise en objet"))
                .keys()
                .collect();
            for cle in &cles {
                assert!(
                    noms.contains(cle.as_str()),
                    "toute clé du JSON de {name} est propriété de la déclaration : {cle} dans {cles:?} vs {noms:?}"
                );
            }
            for (champ, optionnel, _) in &champs {
                assert!(
                    *optionnel || cles.contains(champ),
                    "aucune propriété obligatoire de {name} n'est en trop : {champ} absent de {cles:?}"
                );
            }
        }
        // Le JSON de la valeur d'exemple est accepté par la désérialisation de `lymaille`.
        let aller_retour: ::lymaille::AgentDefinition =
            serde_json::from_value(serde_json::to_value(&agent).expect("la fixture sérialise"))
                .expect("le JSON exportable se redésérialise en AgentDefinition");
        assert_eq!(aller_retour, agent);
        let aller_retour: ::lymaille::ModelProfile =
            serde_json::from_value(serde_json::to_value(&profil).expect("la fixture sérialise"))
                .expect("le JSON exportable se redésérialise en ModelProfile");
        assert_eq!(aller_retour, profil);
        let aller_retour: ::lymaille::ToolsetContext =
            serde_json::from_value(serde_json::to_value(&contexte).expect("la fixture sérialise"))
                .expect("le JSON exportable se redésérialise en ToolsetContext");
        assert_eq!(aller_retour, contexte);
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Propriétés de premier niveau de la première déclaration objet `export type … = { … };`
    /// d'un fichier exporté : `(nom, optionnel, type)`. Les commentaires de bloc sont retirés
    /// avant découpage (la documentation porte des virgules), accolades et chevrons protègent la
    /// profondeur. Partagé par les tests d'export des `Scenario` de `../definitions/*.sdd` et de
    /// `../http/routes.sdd` (issue #72).
    #[must_use]
    pub(crate) fn decl_fields(texte: &str) -> Vec<(String, bool, String)> {
        let sans_commentaires = retirer_commentaires(texte);
        let apres_type = sans_commentaires
            .find("export type")
            .expect("une déclaration export type");
        let debut = apres_type
            + sans_commentaires[apres_type..]
                .find('{')
                .expect("un objet déclaré");
        let mut profondeur = 1_i32;
        let mut chevron = 0_i32;
        let mut courant = String::new();
        let mut champs = Vec::new();
        for caractere in sans_commentaires[debut + 1..].chars() {
            match caractere {
                '{' => profondeur += 1,
                '}' => {
                    profondeur -= 1;
                    if profondeur == 0 {
                        if let Some(champ) = champ_de_propriete(&courant) {
                            champs.push(champ);
                        }
                        break;
                    }
                }
                '<' => chevron += 1,
                '>' => chevron -= 1,
                ',' if profondeur == 1 && chevron == 0 => {
                    if let Some(champ) = champ_de_propriete(&courant) {
                        champs.push(champ);
                    }
                    courant = String::new();
                    continue;
                }
                _ => {}
            }
            courant.push(caractere);
        }
        champs
    }

    /// Une propriété `nom?: type` découpée ; `None` pour un segment vide.
    fn champ_de_propriete(segment: &str) -> Option<(String, bool, String)> {
        let segment = segment.trim();
        if segment.is_empty() {
            return None;
        }
        let (nom, type_) = segment.split_once(':')?;
        let nom = nom.trim();
        let optionnel = nom.ends_with('?');
        Some((
            nom.trim_end_matches('?').to_owned(),
            optionnel,
            type_.trim().to_owned(),
        ))
    }

    /// Retire les commentaires `/* … */` et `// …` d'un texte TypeScript.
    fn retirer_commentaires(texte: &str) -> String {
        let mut sans = String::with_capacity(texte.len());
        let mut reste = texte;
        while let Some(index) = reste.find("/*") {
            let Some(fin) = reste[index..].find("*/") else {
                break;
            };
            sans.push_str(&reste[..index]);
            reste = &reste[index + fin + 2..];
        }
        for ligne in reste.lines() {
            if let Some(debut_commentaire) = ligne.find("//") {
                sans.push_str(&ligne[..debut_commentaire]);
            } else {
                sans.push_str(ligne);
            }
            sans.push('\n');
        }
        sans
    }

    /// Contrôle de cohérence des miroirs : `TurnEnded` et `RunEnded` portent le résultat amont
    /// en `snake_case`, `TokenUsage`/`Overrun`/`ResponseTruncated`/`McpReconnect`/
    /// `InferenceRetry`/`TitleChanged`/`ReviewRequested`/`TodoChanged`/`TurnStarted`/`RunEnded`/
    /// `RunInterrupted` se miroitent champ à champ (le Scenario « un événement de tour est typé »
    /// ne couvre pas la moitié des variantes typées). La table est séparée en deux fonctions pour
    /// la limite `too_many_lines` du harnais, comportement inchangé.
    #[test]
    fn chaque_variante_refletee_se_miroite_champ_a_champ() {
        let mut cases = cas_miroites_tour();
        cases.extend(cas_miroites_delegation());
        miroite_chacun(cases);
    }

    /// Première moitié de la table du contrôle de cohérence des miroirs : les variantes de tour
    /// et de run.
    fn cas_miroites_tour() -> Vec<(EventKind, SessionEventKind)> {
        vec![
            (
                EventKind::TurnStarted { turn: TurnId::new(1) },
                SessionEventKind::TurnStarted { turn: 1 },
            ),
            (
                EventKind::TurnEnded {
                    turn: TurnId::new(2),
                    outcome: Outcome::Cancelled,
                    response: "stop".to_owned(),
                },
                SessionEventKind::TurnEnded {
                    turn: 2,
                    outcome: SessionOutcome::Cancelled,
                    response: "stop".to_owned(),
                    code: None,
                },
            ),
            (
                EventKind::RunEnded {
                    run: RunId::new("run-7").expect("un texte non vide fait un identifiant de run"),
                    outcome: Outcome::Valid,
                },
                SessionEventKind::RunEnded {
                    run: "run-7".to_owned(),
                    outcome: SessionOutcome::Valid,
                },
            ),
            (
                EventKind::TokenUsage {
                    prompt: 120,
                    completion: 45,
                },
                SessionEventKind::TokenUsage {
                    prompt: 120,
                    completion: 45,
                },
            ),
            // Amendement 0.15.0 : l'événement amont n'a pas de champ — la conversion ne rend
            // qu'une liste vide (la liste complète est injectée à l'assemblage).
            (
                EventKind::TodoChanged,
                SessionEventKind::TodoChanged { items: Vec::new() },
            ),
            (
                EventKind::TitleChanged {
                    title: "Loki migration".to_owned(),
                },
                SessionEventKind::TitleChanged {
                    title: "Loki migration".to_owned(),
                },
            ),
            (
                EventKind::ReviewRequested {
                    reason: "wrong answer".to_owned(),
                },
                SessionEventKind::ReviewRequested {
                    reason: "wrong answer".to_owned(),
                },
            ),
        ]
    }

    /// Seconde moitié de la table du contrôle de cohérence des miroirs : MCP, inférence, dépassement,
    /// réponse vide et run interrompu (miroir typé, amendement du 2026-12-07, lot 9).
    fn cas_miroites_delegation() -> Vec<(EventKind, SessionEventKind)> {
        vec![
            (
                EventKind::McpReconnect {
                    role: "monitoring".to_owned(),
                    attempt: 1,
                    delay_ms: 500,
                },
                SessionEventKind::McpReconnect {
                    role: "monitoring".to_owned(),
                    attempt: 1,
                    delay_ms: 500,
                },
            ),
            (
                EventKind::InferenceRetry {
                    attempt: 2,
                    delay_ms: 2000,
                    error_class: "timeout".to_owned(),
                },
                SessionEventKind::InferenceRetry {
                    attempt: 2,
                    delay_ms: 2000,
                    error_class: "timeout".to_owned(),
                },
            ),
            (
                EventKind::Overrun { elapsed_ms: 90_000 },
                SessionEventKind::Overrun { elapsed_ms: 90_000 },
            ),
            (
                EventKind::ResponseTruncated {
                    has_text: true,
                    has_tool_calls: false,
                },
                SessionEventKind::ResponseTruncated {
                    has_text: true,
                    has_tool_calls: false,
                },
            ),
            (
                EventKind::EmptyResponse { will_retry: true },
                SessionEventKind::EmptyResponse { will_retry: true },
            ),
            (
                EventKind::RunInterrupted {
                    run: RunId::new("r1").expect("un texte non vide fait un identifiant de run"),
                    session: session("s1-r1"),
                },
                SessionEventKind::RunInterrupted {
                    run: "r1".to_owned(),
                    session: "s1-r1".to_owned(),
                },
            ),
        ]
    }

    /// Contrôle de cohérence des miroirs (2/2) : la variante amont connue non reflétée restante
    /// (`TargetOpened`) tombe en `Other` avec son nom de variante, contenu laissé derrière ;
    /// `RunInterrupted` est désormais typée (amendement du 2026-12-07, lot 9) et n'entre plus
    /// ici.
    #[test]
    fn les_autres_variants_connues_tombent_en_other() {
        let cases: Vec<(EventKind, SessionEventKind)> = vec![(
            EventKind::TargetOpened {
                kind: "definition".to_owned(),
                name: "agent/ctx".to_owned(),
            },
            SessionEventKind::Other {
                name: "TargetOpened".to_owned(),
            },
        )];
        miroite_chacun(cases);
    }

    /// Miroite chaque événement et vérifie le `kind` attendu et la session portee.
    fn miroite_chacun(cases: Vec<(EventKind, SessionEventKind)>) {
        for (upstream, expected) in cases {
            let mirrored = SessionEvent::from(&event("s1", upstream));
            assert_eq!(mirrored.kind, expected);
            assert_eq!(mirrored.session, "s1");
        }
    }

    /// Scenario « `reasoning_delta` est reflété sans transformation » (lymaille 0.7.3, issues
    /// lymaille#48) : la variante amont `ReasoningDelta` se miroite en variante typée sous
    /// `type` = `reasoning_delta`, champs recopiés tels quels, jamais `Other`.
    #[test]
    fn un_reasoning_delta_est_reflete_sans_transformation() {
        let upstream = event(
            "s1",
            EventKind::ReasoningDelta {
                turn: TurnId::new(3),
                text: "pense".to_owned(),
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert!(
            !matches!(mirrored.kind, SessionEventKind::Other { .. }),
            "`ReasoningDelta` est une variante typée, pas un `Other` : {:?}",
            mirrored.kind
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "reasoning_delta", "turn": 3, "text": "pense"}),
            "le JSON du miroir est exactement celui du Scenario : {value}"
        );
        assert!(
            value["kind"]["turn"].is_number(),
            "`turn` est un nombre JSON : {value}"
        );
    }

    /// Tâche 0.15.0 « durée du raisonnement dans l'historique » (`./http/routes.sdd`,
    /// `lymaille` 0.12.0) : le champ optionnel `duration_ms` de `ReasoningDelta` se sérialise
    /// quand il est présent et est omis du JSON quand il est absent ; un JSON antérieur, sans la
    /// clé, se relit (identité direct / relecture, comme les événements journalisés avant
    /// l'amendement).
    #[test]
    fn le_reasoning_delta_porte_sa_duree_quand_elle_est_connue() {
        let avec = serde_json::from_value::<SessionEventKind>(json!({
            "type": "reasoning_delta",
            "turn": 2,
            "text": "pense",
            "duration_ms": 1500,
        }))
        .expect("un reasoning_delta avec durée se relit");
        let value = serde_json::to_value(&avec).expect("un reasoning_delta sérialise");
        assert_eq!(
            value["duration_ms"],
            json!(1500),
            "la durée connue est sérialisée : {value}"
        );
        assert!(
            value["duration_ms"].is_number(),
            "`duration_ms` est un nombre JSON : {value}"
        );
        let sans = serde_json::from_value::<SessionEventKind>(json!({
            "type": "reasoning_delta",
            "turn": 2,
            "text": "pense",
        }))
        .expect("un reasoning_delta sans durée se relit");
        let value_sans = serde_json::to_value(&sans).expect("un reasoning_delta sérialise");
        assert!(
            value_sans.get("duration_ms").is_none(),
            "la durée inconnue n'écrit pas la clé : {value_sans}"
        );
    }

    /// Scenario « `turn_stats` omet les optionnels absents et garde les tentatives sans texte »
    /// (lymaille 0.7.3, issue lymaille#49) : les trois `Option` absents sont omis du JSON,
    /// `ttft_ms` rend `null` pour une tentative sans texte ; présents, les trois apparaissent.
    #[test]
    fn un_turn_stats_omet_les_optionnels_absents_et_garde_les_ttft_nuls() {
        let sans_optionnels = EventKind::TurnStats {
            turn: TurnId::new(1),
            elapsed_ms: 900,
            inference_ms: 0,
            tools_ms: 0,
            steps: 1,
            prompt_tokens: 10,
            completion_tokens: 5,
            reasoning_tokens: None,
            ttft_ms: vec![Some(120), None],
            mean_ttft_ms: None,
            tokens_per_second_milli: None,
        };
        let mirrored = SessionEvent::from(&event("s1", sans_optionnels));
        assert!(
            !matches!(mirrored.kind, SessionEventKind::Other { .. }),
            "`TurnStats` est une variante typée, pas un `Other` : {:?}",
            mirrored.kind
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(value["kind"]["type"], json!("turn_stats"));
        assert_eq!(
            value["kind"]["ttft_ms"],
            json!([120, null]),
            "une tentative sans texte est une entrée `null` de `ttft_ms` : {value}"
        );
        for absente in ["reasoning_tokens", "mean_ttft_ms", "tokens_per_second_milli"] {
            assert!(
                value["kind"].get(absente).is_none(),
                "l'optionnel absent `{absente}` est omis du JSON : {value}"
            );
        }
        let avec_optionnels = EventKind::TurnStats {
            turn: TurnId::new(1),
            elapsed_ms: 4_200,
            inference_ms: 3_600,
            tools_ms: 450,
            steps: 2,
            prompt_tokens: 1_200,
            completion_tokens: 340,
            reasoning_tokens: Some(80),
            ttft_ms: vec![Some(210), None],
            mean_ttft_ms: Some(210),
            tokens_per_second_milli: Some(94),
        };
        let complet = serde_json::to_value(SessionEvent::from(&event("s1", avec_optionnels)))
            .expect("un miroir sérialise");
        assert_eq!(complet["kind"]["type"], json!("turn_stats"));
        assert_eq!(complet["kind"]["reasoning_tokens"], json!(80));
        assert_eq!(complet["kind"]["ttft_ms"], json!([210, null]));
        assert_eq!(complet["kind"]["mean_ttft_ms"], json!(210));
        assert_eq!(complet["kind"]["tokens_per_second_milli"], json!(94));
        for champ in [
            "elapsed_ms",
            "inference_ms",
            "tools_ms",
            "steps",
            "prompt_tokens",
            "completion_tokens",
        ] {
            assert!(
                complet["kind"][champ].is_number(),
                "`{champ}` est un nombre JSON : {complet}"
            );
        }
    }

    /// Scenario « `context_usage` et `context_compacted` sont reflétés » (lymaille 0.7.3, issue
    /// lymaille#49) : les deux variantes de la fenêtre de contexte se miroitent en variantes
    /// typées, jamais `Other`.
    #[test]
    fn un_context_usage_et_un_context_compacted_sont_refletes() {
        let usage = SessionEvent::from(&event(
            "s1",
            EventKind::ContextUsage {
                used: 900,
                max: 4096,
                estimated: true,
            },
        ));
        assert!(
            !matches!(usage.kind, SessionEventKind::Other { .. }),
            "`ContextUsage` est une variante typée, pas un `Other` : {:?}",
            usage.kind
        );
        let value = serde_json::to_value(&usage).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "context_usage", "used": 900, "max": 4096, "estimated": true}),
            "le JSON du miroir est exactement celui du Scenario : {value}"
        );
        let compacted = SessionEvent::from(&event(
            "s1",
            EventKind::ContextCompacted {
                before: 3900,
                after: 800,
            },
        ));
        assert!(
            !matches!(compacted.kind, SessionEventKind::Other { .. }),
            "`ContextCompacted` est une variante typée, pas un `Other` : {:?}",
            compacted.kind
        );
        let value_compacted = serde_json::to_value(&compacted).expect("un miroir sérialise");
        assert_eq!(
            value_compacted["kind"],
            json!({"type": "context_compacted", "before": 3900, "after": 800}),
            "le JSON du miroir est exactement celui du Scenario : {value_compacted}"
        );
    }

    /// Scenario « les quatre types sont connus de la liste des types d'événements »
    /// (lymaille 0.7.3) : `KNOWN_EVENT_TYPES` (`../http/routes/fix.rs`) porte les quatre noms
    /// `snake_case` des nouvelles variantes.
    #[test]
    fn les_quatre_nouveaux_types_sont_connus_de_la_liste_des_types() {
        let connus = crate::lymaille::http::routes::fix::KNOWN_EVENT_TYPES;
        for name in [
            "reasoning_delta",
            "turn_stats",
            "context_usage",
            "context_compacted",
        ] {
            assert!(
                connus.contains(&name),
                "`{name}` figure dans `KNOWN_EVENT_TYPES` : {connus:?}"
            );
        }
    }

    /// Amendement lymaille 0.7.3 : `SessionEventKind.ts` porte les quatre nouvelles variantes —
    /// noms `snake_case`, entiers typés `number` (jamais `bigint`), `ttft_ms` en
    /// `Array<number | null>`, les trois optionnels en propriétés optionnelles ; la liste
    /// rendue d'`export_typescript` ne compte aucun fichier de plus (`EXPECTED_EXPORTS`
    /// inchangée : les variantes vivent dans l'enum déjà exporté, seule leur déclaration suit).
    #[test]
    fn lexport_type_couvre_les_variantes_lymaille_0_7_3() {
        let dir = scratch_dir("export-lymaille-0-7-3");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        for name in [
            "reasoning_delta",
            "turn_stats",
            "context_usage",
            "context_compacted",
        ] {
            assert!(
                kinds.contains(name),
                "la variante `{name}` figure dans l'export : {kinds}"
            );
        }
        for champ in [
            "turn: number",
            "elapsed_ms: number",
            "inference_ms: number",
            "tools_ms: number",
            "steps: number",
            "prompt_tokens: number",
            "completion_tokens: number",
            "used: number",
            "max: number",
            "before: number",
            "after: number",
        ] {
            assert!(
                kinds.contains(champ),
                "`{champ}` est typé number (jamais bigint) : {kinds}"
            );
        }
        assert!(
            kinds.contains("ttft_ms: Array<number | null>"),
            "`ttft_ms` est un tableau de nombres ou null : {kinds}"
        );
        for champ in [
            "reasoning_tokens?: number",
            "mean_ttft_ms?: number",
            "tokens_per_second_milli?: number",
        ] {
            assert!(
                kinds.contains(champ),
                "`{champ}` est une propriété optionnelle typée number : {kinds}"
            );
        }
        assert!(!kinds.contains("bigint"), "jamais de bigint : {kinds}");
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Amendement 0.15.0 (`./event.sdd`) : l'entrée de todo `TodoEntry` est **exportée** —
    /// `TodoEntry.ts` figure dans la liste rendue (un fichier de plus), `id` y est typé
    /// `number` (jamais `bigint`) et `SessionEventKind.ts` porte `todo_changed` avec sa liste
    /// (la variante référence `TodoEntry`).
    #[test]
    fn lexport_type_couvre_todo_entry() {
        let dir = scratch_dir("export-todo-entry");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        assert!(
            written.contains(&dir.join("TodoEntry.ts")),
            "`TodoEntry.ts` est dans les chemins rendus : {written:?}"
        );
        let entry = std::fs::read_to_string(dir.join("TodoEntry.ts")).expect("TodoEntry.ts est écrit");
        assert!(
            entry.contains("id: number"),
            "`id` est typé `number` (jamais bigint) : {entry}"
        );
        assert!(!entry.contains("bigint"), "jamais de bigint : {entry}");
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("todo_changed"),
            "la variante `todo_changed` figure dans l'export : {kinds}"
        );
        assert!(
            kinds.contains("TodoEntry"),
            "`todo_changed` référence l'entrée de todo : {kinds}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Tâche 0.15.0 « durée du raisonnement dans l'historique » (`./http/routes.sdd`) :
    /// `SessionEventKind.ts` porte la durée optionnelle du `reasoning_delta`
    /// (`duration_ms?: number`, jamais `bigint`) ; la liste rendue d'`export_typescript` ne
    /// compte aucun fichier de plus (`EXPECTED_EXPORTS` inchangée : le champ vit dans la variante
    /// déjà exportée, seule sa déclaration suit).
    #[test]
    fn lexport_type_couvre_la_duree_du_raisonnement() {
        let dir = scratch_dir("export-duree-raisonnement");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("duration_ms?: number"),
            "la durée optionnelle du reasoning_delta est typée number : {kinds}"
        );
        assert!(!kinds.contains("bigint"), "jamais de bigint : {kinds}");
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Tâche #151 (2026-12-24, `lymaille` 0.7.5) : `EventKind::SkillCall` se miroite en la
    /// variante typée `Skill` — `type` vaut `skill`, `agent` une valeur neutre (la variante
    /// amont ne porte pas d'agent), les cinq optionnels absents sont omis du JSON ; jamais
    /// `Other`. Le JSON se relit dans la même variante (identité direct / relecture).
    #[test]
    fn un_skill_call_search_est_miroite_sous_skill() {
        let upstream = event(
            "s1",
            EventKind::SkillCall {
                form: "search".to_owned(),
                query: Some("sauvegarde".to_owned()),
                name: None,
                document: None,
                result: Some("skills: deploy, backup".to_owned()),
                error: None,
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert!(
            !matches!(mirrored.kind, SessionEventKind::Other { .. }),
            "`SkillCall` est une variante typée, pas un `Other` : {:?}",
            mirrored.kind
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({
                "type": "skill",
                "agent": "",
                "form": "search",
                "query": "sauvegarde",
                "result": "skills: deploy, backup"
            }),
            "le JSON du miroir est exactement celui du `SkillCall` amont : {value}"
        );
        let relu: SessionEventKind =
            serde_json::from_value(value["kind"].clone()).expect("le JSON du skill se relit");
        assert_eq!(relu, mirrored.kind, "la relecture rend la même variante");
    }

    /// Tâche #151 (2026-12-24, `lymaille` 0.7.5) : un `SkillCall` en échec porte `error` et
    /// pas de `result` — les champs présents (`form`, `name`, `document`) sont recopiés, les
    /// optionnels absents (`query`, `result`, et ici `error` présent) suivent la sérialisation
    /// amont (`skip_serializing_if`).
    #[test]
    fn un_skill_call_en_echec_porte_une_erreur_sans_resultat() {
        let upstream = event(
            "s1",
            EventKind::SkillCall {
                form: "load".to_owned(),
                query: None,
                name: Some("deploy".to_owned()),
                document: Some("runbook".to_owned()),
                result: None,
                error: Some("échec de chargement".to_owned()),
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert!(
            !matches!(mirrored.kind, SessionEventKind::Other { .. }),
            "`SkillCall` est une variante typée, pas un `Other` : {:?}",
            mirrored.kind
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({
                "type": "skill",
                "agent": "",
                "form": "load",
                "name": "deploy",
                "document": "runbook",
                "error": "échec de chargement"
            }),
            "le JSON du miroir porte l'erreur sans résultat : {value}"
        );
    }

    /// Tâche #151 (2026-12-24, `lymaille` 0.7.5) : un `SkillCall` de forme `list` sans aucun
    /// optionnel ne sérialise que `type`, `agent` et `form` — les cinq optionnels absents sont
    /// omis du JSON.
    #[test]
    fn un_skill_call_list_ne_porte_que_sa_forme_quand_tout_est_absent() {
        let upstream = event(
            "s1",
            EventKind::SkillCall {
                form: "list".to_owned(),
                query: None,
                name: None,
                document: None,
                result: None,
                error: None,
            },
        );
        let mirrored = SessionEvent::from(&upstream);
        assert!(
            !matches!(mirrored.kind, SessionEventKind::Other { .. }),
            "`SkillCall` est une variante typée, pas un `Other` : {:?}",
            mirrored.kind
        );
        let value = serde_json::to_value(&mirrored).expect("un miroir sérialise");
        assert_eq!(
            value["kind"],
            json!({"type": "skill", "agent": "", "form": "list"}),
            "les cinq optionnels absents sont omis du JSON : {value}"
        );
    }

    /// Amendement 0.15.0 (`./event.sdd`) : `TodoChanged` porte la liste COMPLÈTE après le
    /// changement — `type` vaut `todo_changed`, `items` est le tableau des [`TodoEntry`] dans
    /// l'ordre de la liste (`id` en nombre, jamais `bigint`), et le JSON se relit dans la même
    /// variante. La conversion amont, elle, ne peut produire qu'une liste vide :
    /// `EventKind::TodoChanged` n'a pas de champ.
    #[test]
    fn todo_changed_porte_sa_liste_complete() {
        let kind = SessionEventKind::TodoChanged {
            items: vec![
                TodoEntry {
                    id: 1,
                    text: "première".to_owned(),
                    status: "pending".to_owned(),
                },
                TodoEntry {
                    id: 2,
                    text: "seconde".to_owned(),
                    status: "done".to_owned(),
                },
            ],
        };
        let value = serde_json::to_value(&kind).expect("la variante sérialise");
        assert_eq!(
            value,
            json!({
                "type": "todo_changed",
                "items": [
                    { "id": 1, "text": "première", "status": "pending" },
                    { "id": 2, "text": "seconde", "status": "done" }
                ]
            }),
            "le JSON porte la liste complète : {value}"
        );
        assert!(
            value["items"][0]["id"].is_number(),
            "`id` est un nombre JSON : {value}"
        );
        let relu: SessionEventKind = serde_json::from_value(value).expect("la variante se relit");
        assert_eq!(relu, kind, "l'aller-retour serde rend la même variante");
        let miroir = SessionEvent::from(&event("s1", EventKind::TodoChanged));
        assert_eq!(
            miroir.kind,
            SessionEventKind::TodoChanged { items: Vec::new() },
            "la conversion amont ne rend qu'une liste vide"
        );
    }

    /// Tâche #151 (2026-12-24, `lymaille` 0.7.5) : `KNOWN_EVENT_TYPES`
    /// (`../http/routes/fix.rs`) porte le nom `skill` — tout type rendu par la route
    /// d'historique reste un type connu.
    #[test]
    fn le_type_skill_figure_dans_la_liste_des_types_connus() {
        let connus = crate::lymaille::http::routes::fix::KNOWN_EVENT_TYPES;
        assert!(
            connus.contains(&"skill"),
            "`skill` figure dans `KNOWN_EVENT_TYPES` : {connus:?}"
        );
    }

    /// Tâche #151 (2026-12-24, `lymaille` 0.7.5) : `SessionEventKind.ts` porte la variante
    /// `skill` et ses champs (`form`, `query`, `name`, `document`, `result`, `error`) ; la
    /// liste rendue d'`export_typescript` ne compte aucun fichier de plus
    /// (`EXPECTED_EXPORTS` inchangée : la variante vit dans l'enum déjà exporté).
    #[test]
    fn lexport_type_couvre_la_variante_skill() {
        let dir = scratch_dir("export-skill");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("\"type\": \"skill\""),
            "la variante `skill` figure dans l'export : {kinds}"
        );
        for champ in [
            "agent: string",
            "form: string",
            "query?: string | null",
            "name?: string | null",
            "document?: string | null",
            "result?: string | null",
            "error?: string | null",
        ] {
            assert!(
                kinds.contains(champ),
                "le champ `{champ}` de la variante `skill` est typé dans l'export : {kinds}"
            );
        }
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Tâche 0.13.0 (`./event.sdd`, Scenario « un script d'inspection est marqué ») :
    /// `SessionEventKind.ts` porte la marque d'inspection en booléen optionnel (omis du JSON
    /// quand fausse) ; la liste rendue d'`export_typescript` ne compte aucun fichier de plus
    /// (`EXPECTED_EXPORTS` inchangée : la marque vit dans la variante déjà exportée).
    #[test]
    fn lexport_type_couvre_la_marque_d_inspection() {
        let dir = scratch_dir("export-inspection");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("inspection?: boolean"),
            "la marque d'inspection est typée en booléen optionnel : {kinds}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }

    /// Tâche 0.13.0 (`./event.sdd`, Scenario « le démarrage d'un sous-agent est un événement ») :
    /// `SessionEventKind.ts` porte `subagent_started` avec ses trois identifiants ; la liste
    /// rendue d'`export_typescript` ne compte aucun fichier de plus (`EXPECTED_EXPORTS`
    /// inchangée : la variante vit dans l'enum déjà exporté).
    #[test]
    fn lexport_type_couvre_le_demarrage_d_un_sous_agent() {
        let dir = scratch_dir("export-subagent-started");
        let written = export_typescript(&dir).expect("l'export réussit dans un répertoire créé");
        let expected: Vec<std::path::PathBuf> = EXPECTED_EXPORTS.iter().map(|name| dir.join(name)).collect();
        assert_eq!(
            written, expected,
            "la liste rendue n'a aucun fichier de plus que la liste attendue"
        );
        let kinds =
            std::fs::read_to_string(dir.join("SessionEventKind.ts")).expect("SessionEventKind.ts est écrit");
        assert!(
            kinds.contains("\"type\": \"subagent_started\""),
            "la variante `subagent_started` figure dans l'export : {kinds}"
        );
        std::fs::remove_dir_all(&dir).expect("le répertoire de test se nettoie");
    }
}
