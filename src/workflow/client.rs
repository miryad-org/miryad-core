//! Porte sortante HTTP nu vers un cluster Restate self-hosté : enregistrement idempotent du
//! déploiement auprès de l'admin API (`register_deployment`) et déclenchement asynchrone d'un run
//! via l'ingress (`trigger_run`, suffixe `/send` — jamais bloquant sur la complétion). Aucune
//! autre partie de la crate ne parle HTTP sortant à Restate : les fichiers service parlent
//! exclusivement le protocole `restate-sdk`. Compile seulement sous la feature `workflow`.

use crate::http_body::BodyError;
use crate::http_body::buffer_capped;
use crate::http_body::read_text_truncated;
use crate::workflow::definition::DagSteps;
use crate::workflow::error::WorkflowError;
use crate::workflow::error::classify_transport_error;
use crate::workflow::interpreter::RunInput;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

/// Plafond de lecture des corps d'**erreur** Restate (`RestateRejected.body`) — amendement
/// audit 2026-12-18 constat 5 (arbitré 2026-12-21, ./client.sdd) : 4 096 octets. Le corps est
/// tronqué **avant stockage** dans la variante par `read_text_truncated`, pas seulement au rendu
/// `Display` (./error.sdd garde sa troncature d'affichage à 1 KiB, indépendante). Aucun contenu
/// au-delà du plafond n'entre en mémoire ni dans l'erreur.
pub(crate) const RESTATE_ERROR_BODY_BYTES: usize = 4_096;

/// Plafond de lecture des corps de **succès** Restate (amendement audit 2026-12-18 constat 5,
/// arbitré 2026-12-21, ./client.sdd) : 8 Mio. Au-delà, `buffer_capped` refuse le corps et
/// [`WorkflowError::ResponseTooLarge`] (`MRD-WORKFLOW-010`, message fixe) est rendu **avant**
/// tout décodage — le décodage existant (`.json()` etc.) et ses erreurs `reqwest::Error`
/// inchangées ne voient que des corps bornés.
pub(crate) const RESTATE_MAX_BODY_BYTES: usize = 8_388_608;

/// Plafonne un corps de **succès** avant décodage (amendement audit 2026-12-18 constat 5,
/// ./client.sdd) : [`buffer_capped`] avec [`RESTATE_MAX_BODY_BYTES`], puis la réponse
/// reconstruite est décodée par l'appelant comme avant (`.json()` etc. — erreurs
/// `reqwest::Error` inchangées, `Serialization` pour un décodage raté).
///
/// # Errors
///
/// - `MRD-WORKFLOW-010` (`WorkflowError::ResponseTooLarge`) : corps au-delà du plafond
///   (`BodyError::TooLarge`), ou corps impossible à reconstruire (`BodyError::Invalid`,
///   inatteignable avec [`buffer_capped`] — bras sans panique, voir le commentaire du match).
/// - Erreurs de lecture (`BodyError::Transport`) classifiées par
///   [`classify_transport_error`], comme les `.send()`/`.json()` existants.
async fn borner_corps_succes(response: reqwest::Response) -> Result<reqwest::Response, WorkflowError> {
    buffer_capped(response, RESTATE_MAX_BODY_BYTES)
        .await
        .map_err(|erreur| match erreur {
            BodyError::Transport(reqwest_error) => classify_transport_error(reqwest_error),
            // `TooLarge` : corps au-delà du plafond (`MRD-WORKFLOW-010`, message fixe).
            // `Invalid` : `buffer_capped` reconstruit une réponse à partir des octets
            // qu'il vient de lire — inatteignable ici (./http_body.sdd). Bras combinés
            // (pas de `match_same_arms`, pas d'`#[allow]`) : même verdict déterministe
            // `ResponseTooLarge` pour les deux, sans panique ni `unreachable` (harnais).
            BodyError::TooLarge | BodyError::Invalid => WorkflowError::ResponseTooLarge,
        })
}

/// Corps exact de `POST /deployments` : `uri` puis `force`, compact — l'ordre des champs porte
/// sur le fil (spike ./client.sdd, `Must`), d'où un struct dédié plutôt qu'une valeur `json!`
/// (dont la Map trierait les clés alphabétiquement : `force` avant `uri`).
#[derive(Serialize)]
struct DeploymentRequest<'a> {
    uri: &'a str,
    force: bool,
}

/// Corps `2xx` observé de l'ingress sur `/send` : seul `invocationId` est consommé, `status`
/// est ignoré (./client.sdd, `Must` — lecture du corps, jamais de l'en-tête `x-restate-id`).
#[derive(Deserialize)]
struct IngressSendResponse {
    #[serde(rename = "invocationId")]
    invocation_id: String,
    /// `status` renvoyé par l'ingress (`Accepted` à la première émission sur une clé,
    /// `PreviouslyAccepted` au rejouage — mesuré sur Restate 1.8.1 le 2026-11-24, ./client.sdd
    /// `Exposes`, amendement 2026-11-24). Lu seulement par [`trigger_run_keyed`].
    // Lu par trigger_run_keyed, consommé sous feature `triggers` (./client.sdd, amendement
    // 2026-11-24, DSD triggers#DEC-4 ; retrait des allows superflus, ../triggers/mod.sdd).
    #[serde(default)]
    status: Option<String>,
}

/// Emplacement des trois URL Restate d'une application consommatrice — construit par elle,
/// aucune lecture d'environnement ici (même convention que `auth::OidcConfig`).
pub struct WorkflowConfig {
    /// URL de base de l'admin API Restate (`POST {admin_url}/deployments`).
    pub admin_url: String,
    /// URL de base de l'ingress Restate (`POST {ingress_url}/DagInterpreter/{run_key}/run/send`).
    pub ingress_url: String,
    /// URL que Restate doit pouvoir rappeler pour joindre ce processus (endpoint `restate-sdk`
    /// servi par l'app) ; forme non restreinte ni validée par ce fichier.
    pub deployment_url: String,
}

impl WorkflowConfig {
    /// Vérifie les deux URL que ce fichier emprunte pour son propre compte : `admin_url` et
    /// `ingress_url` doivent chacune se parser en URL absolue de schéma `http` ou `https`.
    /// Pure, sans I/O : aucune connexion réseau n'est tentée ici — le contrôle est un verdict
    /// rendu avant tout appel (`./client.sdd`, arbitré 2026-09-29). `deployment_url` n'est ni
    /// validée ni inspectée : sa forme reste à la charge de l'application consommatrice
    /// (décision conservée du 2026-09-23).
    ///
    /// # Errors
    ///
    /// `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `admin_url` ou `ingress_url` vide,
    /// non parsable en URL absolue, ou de schéma hors `http`/`https` ; le message nomme le
    /// champ fautif.
    pub fn validate(&self) -> Result<(), WorkflowError> {
        validate_http_url("admin_url", &self.admin_url)?;
        validate_http_url("ingress_url", &self.ingress_url)?;
        Ok(())
    }
}

/// Garde d'une seule URL de service : vide, non parsable ou de schéma autre que
/// `http`/`https` → `InvalidConfig` nommant `field`. `reqwest::Url` est le ré-export public de
/// `url` par `reqwest` (aucune dépendance ajoutée) ; le parse est syntaxique, jamais résolutif.
fn validate_http_url(field: &str, value: &str) -> Result<(), WorkflowError> {
    if value.is_empty() {
        return Err(WorkflowError::InvalidConfig(format!(
            "{field} is empty, expected an absolute http or https URL"
        )));
    }
    match reqwest::Url::parse(value) {
        Ok(url) if matches!(url.scheme(), "http" | "https") => Ok(()),
        _ => Err(WorkflowError::InvalidConfig(format!(
            "{field} is not an absolute http or https URL: {value}"
        ))),
    }
}

/// Poignée rendue par `trigger_run` : les deux identifiants du run déclenché, à l'appelant de
/// décider lesquels il expose (signal, statut — lectures hors du périmètre de ce fichier).
pub struct RunHandle {
    /// Clé de run générée (`uuid::Uuid::new_v4`, hyphéné), nécessaire à tout appel ultérieur
    /// ciblant ce workflow.
    pub run_key: String,
    /// `invocationId` du corps de réponse de l'ingress, identifiant Restate global de
    /// l'invocation.
    pub invocation_id: String,
}

/// Enregistre (ou ré-enregistre, `force: true` explicite à chaque appel) le déploiement auprès de
/// l'admin API : `POST {admin_url}/deployments`, corps `{"uri": deployment_url, "force": true}`,
/// `content-type: application/json`. Tout statut `2xx` rend `Ok(())` sans inspecter le corps —
/// idempotent, à appeler au démarrage de chaque réplica.
///
/// La configuration est validée en tête (`WorkflowConfig::validate`), avant toute ouverture de
/// connexion.
///
/// # Errors
///
/// - `MRD-WORKFLOW-001` (`WorkflowError::RestateUnreachable`) : admin API injoignable
///   (connexion refusée, DNS, timeout).
/// - `MRD-WORKFLOW-002` (`WorkflowError::RestateRejected`) : l'admin API répond hors `2xx` —
///   `status` observé, `body` verbatim.
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `admin_url` (ou `ingress_url`) vide,
///   non parsable ou de schéma hors `http`/`https` — refusée avant tout appel réseau.
pub async fn register_deployment(
    config: &WorkflowConfig,
    http: &reqwest::Client,
) -> Result<(), WorkflowError> {
    config.validate()?;
    let response = http
        .post(format!("{}/deployments", config.admin_url))
        .json(&DeploymentRequest {
            uri: &config.deployment_url,
            force: true,
        })
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    Ok(())
}

/// Déclenche une exécution de `DagInterpreter` sans attendre sa complétion : clé de run neuve
/// (`uuid::Uuid::new_v4`) à chaque appel — jamais réutilisée, jamais d'`Idempotency-Key` — puis
/// `POST {ingress_url}/DagInterpreter/{run_key}/run/send`, corps = `RunInput { dag, vars, trigger }`
/// sérialisé (./interpreter.sdd « Entrée du run », amendement 2026-10-30 lot B, 2026-11-02 lot 0
/// lymaille) — `{"dag": [..steps..], "vars": {..}}`, plus `"trigger": "<subject>"` quand le run a
/// un déclencheur, le DAG sous sa forme de tableau nu, sans autre enveloppe ni champ ajouté. Un
/// `202` (tout `2xx` en pratique) rend un `RunHandle` dont `invocation_id` est lu dans le **corps**
/// de réponse, pas dans un en-tête.
///
/// `vars` : variables constantes du run, un objet JSON (passez `&serde_json::Map::new()` si
/// l'appelant n'en a pas), transmis dans le corps avec le DAG sans transformation ni validation
/// de contenu. **Elles sont journalisées par Restate avec l'entrée du run et visibles dans son
/// interface : n'y mettez aucun secret** (`dsd/miryad-core/workflow.md` `CON-6`).
///
/// `trigger` : le `subject` de la personne qui déclenche le run, ou `None` pour un déclenchement
/// sans identité (tâche planifiée, appel interne). Transmis dans le corps (`RunInput.trigger`,
/// ./interpreter.sdd), jamais en en-tête ; `None` n'y écrit pas la clé. Chaîne opaque que ce
/// fichier ne valide pas, que le moteur **n'authentifie pas** : sa confiance repose entièrement
/// sur l'accès à l'ingress Restate, à ne rendre joignable que de l'application (« ingress privé »,
/// `dsd/miryad-core/lymaille.md` `DEC-12`).
///
/// La cible contractuelle est `&DagSteps` (./definition.rs, ./client.sdd `Exposes`) — rive
/// effectuée le 2026-09-23 au batch de ./definition.rs : le paramètre est le type réel de la
/// colonne `steps`, plus un générique lié par `serde::Serialize`. ./client.rs ne valide pas le
/// DAG, il le sérialise tel quel (sa validation relève de ./definition.rs).
///
/// La configuration est validée en tête (`WorkflowConfig::validate`), avant toute ouverture de
/// connexion — une `admin_url` invalide est donc refusée ici aussi, bien que seul l'`ingress_url`
/// soit emprunté par cette fonction.
///
/// # Errors
///
/// - `MRD-WORKFLOW-001` (`WorkflowError::RestateUnreachable`) : ingress injoignable.
/// - `MRD-WORKFLOW-002` (`WorkflowError::RestateRejected`) : l'ingress répond hors `2xx` (par
///   ex. service `DagInterpreter` non enregistré, `404`) — `body` verbatim.
/// - `MRD-WORKFLOW-003` (`WorkflowError::Serialization`) : corps `2xx` qui ne se décode pas en
///   la forme attendue (`invocationId` manquant par ex.).
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `admin_url` ou `ingress_url` vide,
///   non parsable ou de schéma hors `http`/`https` — refusée avant tout appel réseau.
pub async fn trigger_run(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
) -> Result<RunHandle, WorkflowError> {
    // Amendement #148 : la requête vit dans `trigger_run_with_context` ; `trigger_run` est cet
    // appel sans context — signature et comportement inchangés.
    trigger_run_with_context(config, http, dag, vars, trigger, None).await
}

/// [`trigger_run`] dont le corps `RunInput` transporte en plus un **context JSON opaque**
/// (./client.sdd `Exposes`, amendement #148) : une valeur transportée telle quelle pour tout le
/// run (lue seulement à l'émission de fin de run, ./interpreter.rs étape 4), jamais lue par un
/// step. `None` omet la clé `context` du corps ; `Some(serde_json::Value::Null)` l'écrit `null`
/// (`skip_serializing_if` de `RunInput` ne saute que `None`). La requête, la clé (UUID v4 neuf),
/// les validations et le traitement de réponse sont ceux de [`trigger_run`] — elle-même est cet
/// appel avec `context = None`.
///
/// # Errors
///
/// Les mêmes que [`trigger_run`] (`001`/`002`/`003`/`007`).
pub async fn trigger_run_with_context(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
    context: Option<serde_json::Value>,
) -> Result<RunHandle, WorkflowError> {
    config.validate()?;
    let run_key = Uuid::new_v4().to_string();
    let response = http
        .post(format!(
            "{}/DagInterpreter/{}/run/send",
            config.ingress_url, run_key
        ))
        .json(&RunInput {
            dag: dag.clone(),
            vars: vars.clone(),
            trigger: trigger.map(str::to_string),
            // Le nom de la définition n'entre jamais ici (amendement `trigger_run_named` du
            // 2026-11-26, ./client.sdd `Exposes`) : `None`, non écrit, portée `-` de l'événement
            // de fin de run (./interpreter.rs, étape 4).
            workflow: None,
            // Amendement #148 : le context est transporté tel quel — `None` omet la clé,
            // `Some(Value::Null)` l'écrit `null` (`skip_serializing_if` de `RunInput` ne saute
            // que `None`).
            context,
        })
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    // Amendement audit-5d : le corps de succès est plafonné avant décodage ; le `.json()`
    // existant et ses erreurs `reqwest::Error` inchangées (./client.sdd, `Must`).
    let response = borner_corps_succes(response).await?;
    let decoded: IngressSendResponse = response.json().await.map_err(classify_transport_error)?;
    Ok(RunHandle {
        run_key,
        invocation_id: decoded.invocation_id,
    })
}

/// Grammaire d'un nom de workflow (./client.sdd `Exposes`, amendement 2026-11-26, DSD
/// `events#FR-8`) : 1 à 128 octets, sans caractère de contrôle **au sens Unicode**
/// (`char::is_control` — la règle de portée de ../events/model.rs, arbitré 2026-11-27, lot
/// correctif C2 case 4 : C1 U+0080–U+009F inclus, au-delà du seul ASCII 0x00–0x1F + 0x7F)
/// ni `/` — vérifiée avant toute requête.
fn nom_workflow_valide(nom: &str) -> bool {
    !nom.is_empty() && nom.len() <= 128 && nom.chars().all(|c| !c.is_control() && c != '/')
}

/// [`trigger_run`] dont le corps `RunInput` porte le **nom de la définition** lancée (./client.sdd
/// `Exposes`, amendement 2026-11-26, DSD `events#FR-8`) : lu par la seule étape de fin de run de
/// ./interpreter.rs (portée de l'événement `workflow.run.finished`), jamais par un step. Le nom
/// est validé **avant toute requête** : 1 à 128 octets, sans caractère de contrôle ni `/`. La
/// requête, la clé (UUID v4 neuf) et le traitement de réponse sont ceux de [`trigger_run`].
///
/// # Errors
///
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `workflow` hors de la grammaire
///   (1 à 128 octets, sans caractère de contrôle ni `/`) — refusé **avant toute requête** ; ou
///   `admin_url` (ou `ingress_url`) invalide par [`WorkflowConfig::validate`].
/// - Les mêmes que [`trigger_run`] ensuite (`001`/`002`/`003`).
pub async fn trigger_run_named(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
    workflow: &str,
) -> Result<RunHandle, WorkflowError> {
    // Amendement #148 : la requête vit dans `trigger_run_named_with_context` ; `trigger_run_named`
    // est cet appel sans context — signature et comportement inchangés.
    trigger_run_named_with_context(config, http, dag, vars, trigger, workflow, None).await
}

/// [`trigger_run_named`] dont le corps `RunInput` transporte en plus un **context JSON opaque**
/// (./client.sdd `Exposes`, amendement #148) — mêmes requêtes, mêmes validations (nom de la
/// définition en tête, puis config) et mêmes réponses que [`trigger_run_named`], qui est cet
/// appel avec `context = None`. Le `context` : `None` omet la clé, `Some(serde_json::Value::Null)`
/// l'écrit `null` (`skip_serializing_if` de `RunInput` ne saute que `None`).
///
/// # Errors
///
/// Les mêmes que [`trigger_run_named`] (`001`/`002`/`003`/`007`).
pub async fn trigger_run_named_with_context(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
    workflow: &str,
    context: Option<serde_json::Value>,
) -> Result<RunHandle, WorkflowError> {
    let correct = nom_workflow_valide(workflow);
    if !correct {
        return Err(WorkflowError::InvalidConfig(format!(
            "workflow {workflow:?} invalide : 1 à 128 octets, sans caractère de contrôle ni `/`"
        )));
    }
    config.validate()?;
    let run_key = Uuid::new_v4().to_string();
    let response = http
        .post(format!(
            "{}/DagInterpreter/{}/run/send",
            config.ingress_url, run_key
        ))
        .json(&RunInput {
            dag: dag.clone(),
            vars: vars.clone(),
            trigger: trigger.map(str::to_string),
            workflow: Some(workflow.to_string()),
            // Amendement #148 : le context est transporté tel quel — `None` omet la clé,
            // `Some(Value::Null)` l'écrit `null` (`skip_serializing_if` de `RunInput` ne saute
            // que `None`).
            context,
        })
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    // Amendement audit-5d : le corps de succès est plafonné avant décodage ; le `.json()`
    // existant et ses erreurs `reqwest::Error` inchangées (./client.sdd, `Must`).
    let response = borner_corps_succes(response).await?;
    let decoded: IngressSendResponse = response.json().await.map_err(classify_transport_error)?;
    Ok(RunHandle {
        run_key,
        invocation_id: decoded.invocation_id,
    })
}

/// Le nom s'il est valide au sens de la grammaire des noms de workflow (mêmes règles que
/// [`trigger_run_named`]), `None` sinon (./client.sdd `Exposes`, amendement 2026-11-26, DSD
/// `events#FR-8`) : les tirages de liaisons de données passent le nom de leur définition ainsi
/// filtré, les liaisons internes passent `None`.
// Consommé par les tirages de src/triggers/ (consumer.rs, schedule.rs), sous feature `triggers`
// seulement (./client.sdd, amendement 2026-11-26, DSD `events#FR-8`) : vif sous `triggers`,
// allow sous les graphes `workflow`/`events` sans `triggers`.
#[cfg_attr(not(feature = "triggers"), allow(dead_code))]
pub(crate) fn workflow_name_or_none(nom: &str) -> Option<&str> {
    if nom_workflow_valide(nom) { Some(nom) } else { None }
}

/// Résultat de [`trigger_run_keyed`] : la poignée du run (nouveau ou retrouvé) et le signal de
/// rejouage — `already_accepted` est vrai quand l'ingress a répondu `status:
/// "PreviouslyAccepted"` (mesuré Restate 1.8.1 le 2026-11-24 : même `invocationId`, un seul run
/// exécuté, y compris après sa fin). `pub` avec ré-export plat (./client.sdd `Exposes`,
/// amendement #145) : l'hôte qui lance lui-même les runs d'une liaison de données reçoit la clé
/// déterministe et son signal de rejouage.
pub struct KeyedRun {
    /// La poignée du run déclenché (clé fournie rendue, `invocationId` de l'ingress).
    pub handle: RunHandle,
    /// Vrai quand l'ingress a répondu `PreviouslyAccepted` : rejouage d'une clé déjà émise, un
    /// seul run exécuté (contrat Restate, ./client.sdd `Exposes`, amendement 2026-11-24).
    pub already_accepted: bool,
}

impl std::fmt::Debug for KeyedRun {
    /// `RunHandle` (surface publique) ne derive pas `Debug` ; ce `Debug` manuel est conservé
    /// (./client.sdd `Exposes`, amendement #145) — il sert aux messages d'assertion des tests
    /// (amendement 2026-11-24).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedRun")
            .field("run_key", &self.handle.run_key)
            .field("invocation_id", &self.handle.invocation_id)
            .field("already_accepted", &self.already_accepted)
            .finish()
    }
}

/// Grammaire d'une `run_key` : `[A-Za-z0-9_-]`, 1 à 128 octets (./client.sdd `Exposes`,
/// amendement 2026-11-24) — vérifiée avant toute requête.
// Appelée par trigger_run_keyed_with_context (pub, amendement #145) : vivante sous `workflow`
// seul comme sous `triggers`, plus d'allow nécessaire.
fn valider_cle_run(cle: &str) -> Result<(), WorkflowError> {
    let correcte = !cle.is_empty()
        && cle.len() <= 128
        && cle
            .bytes()
            .all(|octet| octet.is_ascii_alphanumeric() || octet == b'_' || octet == b'-');
    if correcte {
        Ok(())
    } else {
        Err(WorkflowError::InvalidConfig(format!(
            "run_key {cle:?} invalide : [A-Za-z0-9_-] sur 1 à 128 octets"
        )))
    }
}

/// [`trigger_run`] avec la clé de run **fournie** par l'appelant au lieu d'un UUID neuf : la
/// même requête (`POST {ingress_url}/DagInterpreter/{run_key}/run/send`, même corps `RunInput`),
/// la garantie Restate d'un seul run exécuté par clé, et le signal [`KeyedRun::already_accepted`]
/// qui distingue la première émission du rejouage (./client.sdd `Exposes`, amendement 2026-11-24,
/// DSD `triggers#DEC-4`). Réservée aux modules de la crate (`triggers`) ; la fenêtre de la
/// garantie est la rétention des clés terminées de Restate (1 jour par défaut).
///
/// # Errors
///
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `run_key` hors de la grammaire
///   `[A-Za-z0-9_-]` sur 1 à 128 octets — refusée **avant toute requête** ; ou `admin_url`
///   (ou `ingress_url`) invalide par [`WorkflowConfig::validate`].
/// - Les mêmes que [`trigger_run`] ensuite (`001`/`002`/`003`).
///
/// `workflow` (amendement 2026-11-26 de ./client.sdd, DSD `events#FR-8`) : le nom de la définition
/// écrit dans `RunInput` — les tirages de liaisons de données passent `workflow_name_or_none` de
/// leur définition, les liaisons internes `None`. Déjà filtré par ses appelants, non revalidé ici.
// Consommée par src/triggers/ (./client.sdd, amendement 2026-11-24, DSD triggers#DEC-4) : vif
// sous `triggers`, allow sous les graphes `workflow`/`events` sans `triggers`.
#[cfg_attr(not(feature = "triggers"), allow(dead_code))]
pub(crate) async fn trigger_run_keyed(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
    run_key: &str,
    workflow: Option<&str>,
) -> Result<KeyedRun, WorkflowError> {
    // Amendement #148 : la requête vit dans `trigger_run_keyed_with_context` ; `trigger_run_keyed`
    // est cet appel sans context — signature et comportement inchangés.
    trigger_run_keyed_with_context(config, http, dag, vars, trigger, run_key, workflow, None).await
}

/// [`trigger_run_keyed`] dont le corps `RunInput` transporte en plus un **context JSON opaque**
/// (./client.sdd `Exposes`, amendement #148) — même contrat que [`trigger_run_keyed`] (clé
/// fournie validée avant requête, `KeyedRun` avec `already_accepted`), le `context` en dernier
/// paramètre : `None` omet la clé, `Some(serde_json::Value::Null)` l'écrit `null`
/// (`skip_serializing_if` de `RunInput` ne saute que `None`). `pub` avec ré-export plat
/// (amendement #145) : l'hôte qui lance lui-même les runs d'une liaison de données par
/// `RunLauncher` transmet la clé de run déterministe telle quelle à l'ingress.
///
/// # Errors
///
/// Les mêmes que [`trigger_run_keyed`] (`001`/`002`/`003`/`007`).
#[allow(clippy::too_many_arguments)] // Signature fixée par ./client.sdd (amendement #148, `context` en dernier paramètre).
pub async fn trigger_run_keyed_with_context(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    dag: &DagSteps,
    vars: &serde_json::Map<String, serde_json::Value>,
    trigger: Option<&str>,
    run_key: &str,
    workflow: Option<&str>,
    context: Option<serde_json::Value>,
) -> Result<KeyedRun, WorkflowError> {
    valider_cle_run(run_key)?;
    config.validate()?;
    let response = http
        .post(format!(
            "{}/DagInterpreter/{}/run/send",
            config.ingress_url, run_key
        ))
        .json(&RunInput {
            dag: dag.clone(),
            vars: vars.clone(),
            trigger: trigger.map(str::to_string),
            // Amendement 2026-11-26 : le nom fourni est écrit dans RunInput ; `None` n'est pas
            // écrit (`skip_serializing_if`, case 16).
            workflow: workflow.map(str::to_string),
            // Amendement #148 : le context est transporté tel quel — `None` omet la clé,
            // `Some(Value::Null)` l'écrit `null` (`skip_serializing_if` de `RunInput` ne saute
            // que `None`).
            context,
        })
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    // Amendement audit-5d : le corps de succès est plafonné avant décodage ; le `.json()`
    // existant et ses erreurs `reqwest::Error` inchangées (./client.sdd, `Must`).
    let response = borner_corps_succes(response).await?;
    let decoded: IngressSendResponse = response.json().await.map_err(classify_transport_error)?;
    Ok(KeyedRun {
        handle: RunHandle {
            run_key: run_key.to_string(),
            invocation_id: decoded.invocation_id,
        },
        already_accepted: decoded.status.as_deref() == Some("PreviouslyAccepted"),
    })
}

// ───────────────── Client d'administration Restate (issue #80 (2), amendement du 2026-11-13) ──
//
// Formes **mesurées contre `restate-server` 1.8.1** (image
// `docker.restate.dev/restatedev/restate:latest`, podman, 2026-11-15) :
// - `POST {admin_url}/query`, corps `{"query": "<SQL>"}`, en-tête `Accept: application/json`
//   (sinon le serveur rend du Arrow IPC binaire) ; réponse `2xx` `{"rows":[…]}` ; erreur de
//   requête (table ou colonne inconnue, identifiant non décodable, tables pas encore servies)
//   → `500` `{"message": "Datafusion error: …"}` — notamment « expecting a partition store »
//   pendant le démarrage (sur 1.8.1 le `/query` répond dès `/health`, le message reste observé
//   sur 1.7.x : c'est une attente retryable, jamais un résultat vide).
// - `sys_invocation` : colonnes `id`, `status`, `target_service_name`, `target_handler_name`,
//   `target_service_key`, `created_at`, `completed_at`, `retry_count`, `completion_failure`
//   (liste complète des colonnes valides obtenue par sonde `SELECT <col>` — les tables système
//   1.8.1 ne portent PAS `instance`/`code`/`message`/`attempt`, noms à écarter).
// - `sys_journal` : colonnes `id`, `index`, `entry_type`, `name` (pas `type`/`command`/`time`).
// - `PATCH {admin_url}/invocations/{id}/cancel` : identifiable par la grammaire stricte mais
//   inconnu/terminé → la forme exacte des codes est mesurée par le test d'intégration
//   `#[ignore]` de ../../tests/workflow_restate.rs (restate 1.8.1, DevStation).
// Les erreurs restent dans la taxonomie existante (arbitré « réutilisation ») : `Transport` au
// sens de l'amendement = `RestateUnreachable`/`Serialization` via `classify_transport_error`,
// et une réponse d'administration inattendue est rendue `RestateRejected` (variante `Transport`
// proprement dite inexistante dans ./error.rs — aucune variante nouvelle, décidé à l'amendement).

/// Colonnes de `sys_invocation` sélectionnées par toute requête de statut (mesurées 1.8.1, voir
/// le bloc ci-dessus) — lecture par colonnes nommées, jamais `SELECT *` (la forme de `rows` reste
/// bornée à ce que ce fichier consomme).
const COLONNES_STATUT: &str = "id, status, target_service_name, target_handler_name, \
                               target_service_key, created_at, completed_at, retry_count, \
                               completion_failure";

/// Nombre maximal d'identifiants dans la clause `IN (…)` d'une seule requête (arbitré : une
/// requête jusqu'à 50 ids, découpage au-delà).
const IDS_PAR_REQUETE: usize = 50;

/// `LIMIT` par défaut de `list_invocations` quand le filtre n'en pose pas.
const LIMITE_DEFAUT: u32 = 100;

/// Plafond absolu du `LIMIT` de `list_invocations` (garde de taille de réponse).
const LIMITE_MAXIMALE: u32 = 1_000;

/// Statut d'une invocation lu dans `sys_invocation` — forme **minimale** (arbitré 2026-11-13 :
/// état, dates, service/handler, erreur terminale, tentatives ; le reste des colonnes mesurées
/// reste côté Restate). `failure` porte le texte de Restate `completion_failure` **tel que lu**,
/// non expurgé par la crate : c'est à l'hôte de décider de l'afficher.
#[derive(Debug, Clone, PartialEq)]
pub struct InvocationStatus {
    /// Identifiant Restate de l'invocation (`inv_…`).
    pub id: String,
    /// État Restate tel que lu (`pending`, `scheduled`, `ready`, `running`, `suspended`,
    /// `backoff`, `paused`, `completed` — orthographe du serveur, non normalisée ici).
    pub status: String,
    /// Nom du service cible (`target_service_name`).
    pub service: String,
    /// Nom du handler cible (`target_handler_name`).
    pub handler: String,
    /// Clé d'instance de l'invocation (`target_service_key`), `None` pour une invocation non
    /// keyée.
    pub key: Option<String>,
    /// Horodatage de création (`created_at`), texte de Restate tel que lu.
    pub created_at: String,
    /// Horodatage de complétion (`completed_at`), `None` tant que l'invocation court.
    pub completed_at: Option<String>,
    /// Nombre de tentatives déjà consommées (`retry_count`).
    pub retry_count: u64,
    /// Erreur terminale (`completion_failure`), texte de Restate tel que lu, non expurgé.
    pub failure: Option<String>,
}

/// Filtre de `list_invocations` : seuls les champs posés deviennent des conditions ; valeurs
/// validées par la grammaire stricte `[A-Za-z0-9._:-]` avant toute requête (`/query` n'a pas de
/// paramètres liés).
#[derive(Debug, Clone, Default)]
pub struct InvocationFilter {
    /// Filtrer sur `target_service_name`.
    pub service: Option<String>,
    /// Filtrer sur `target_handler_name`.
    pub handler: Option<String>,
    /// Filtrer sur `status`.
    pub status: Option<String>,
    /// Plafond du nombre de lignes (`LIMIT`), défaut 100, plafonné à 1000.
    pub limit: Option<u32>,
}

/// Entrée de journal d'une invocation (`sys_journal`), ordonnée par `index` — le canal de lecture
/// des noms d'étapes posés par ./dispatcher.rs (`step:<id>`, `render:<id>`).
#[derive(Debug, Clone, PartialEq)]
pub struct JournalEntry {
    /// Position dans le journal (`index`).
    pub index: u32,
    /// Nature de l'entrée (`entry_type` : `InvocationStart`, `Run`, …).
    pub kind: String,
    /// Nom porté par l'entrée (`name`), `None` quand l'entrée n'en porte pas — la chaîne vide
    /// mesurée sur `restate-server` 1.8.1 pour les entrées anonymes est normalisée en `None`.
    pub name: Option<String>,
}

/// Grammaire stricte d'un identifiant d'invocation : `inv_` suivi d'au moins un caractère
/// alphanumérique ASCII (`[A-Za-z0-9]`). `/query` n'a pas de paramètres liés — aucun texte libre
/// n'y est interpolé ; tout ce qui passe par un chemin (`cancel`) ou une clause (`IN (…)`) est
/// d'abord passé au crible ici (injection : `[!]` de la tâche, verrouillé par un test à zéro
/// requête).
fn identifiant_invocation_valide(id: &str) -> bool {
    id.strip_prefix("inv_")
        .is_some_and(|corps| !corps.is_empty() && corps.chars().all(|c| c.is_ascii_alphanumeric()))
}

/// Grammaire stricte d'une valeur de filtre : alphanumérique ASCII étendue à `.` `_` `:` `-`
/// (`[A-Za-z0-9._:-]`), non vide — mêmes motifs que [`identifiant_invocation_valide`].
fn valeur_filtre_valide(valeur: &str) -> bool {
    !valeur.is_empty()
        && valeur
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-'))
}

/// Vérifie `config` puis un lot d'identifiants — tous avant la moindre requête : un seul fautif
/// dans le lot refuse tout l'appel (`InvalidConfig`, zéro octet envoyé).
fn kontroler_ids_avant_requête(config: &WorkflowConfig, ids: &[String]) -> Result<(), WorkflowError> {
    config.validate()?;
    for id in ids {
        if !identifiant_invocation_valide(id) {
            return Err(WorkflowError::InvalidConfig(format!(
                "invalid invocation id (expected inv_ followed by alphanumeric characters): {id}"
            )));
        }
    }
    Ok(())
}

/// Une requête `POST {admin_url}/query` (`{"query": …}`, `Accept: application/json`) et son lot
/// de lignes : erreurs classifiées par `classify_transport_error` sur `.send()`/`.json()`, hors
/// `2xx` → `RestateRejected` verbatim (dont le « expecting a partition store » du démarrage —
/// erreur retryable typée, jamais un lot vide), `2xx` sans tableau `rows` → forme
/// d'administration inattendue (`RestateRejected`, statut observé et corps verbatim, see le bloc
/// de commentaire en tête de section).
async fn requete_admin(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    sql: &str,
) -> Result<Vec<Value>, WorkflowError> {
    let response = http
        .post(format!("{}/query", config.admin_url))
        .header("accept", "application/json")
        .json(&serde_json::json!({ "query": sql }))
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    // Amendement audit-5d : le corps de succès est plafonné avant décodage ; le `.json()`
    // existant et ses erreurs `reqwest::Error` inchangées (./client.sdd, `Must`).
    let response = borner_corps_succes(response).await?;
    let corps: Value = response.json().await.map_err(classify_transport_error)?;
    match corps.get("rows").and_then(Value::as_array) {
        Some(lignes) => Ok(lignes.clone()),
        None => Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body: corps.to_string(),
        }),
    }
}

/// Texte d'une colonne : chaîne telle quelle, valeur non nulle rendue par son `Display` JSON
/// (jamais `null` → `None`). Absente ou `null` → `None`.
fn texte_de_ligne(ligne: &Value, colonne: &str) -> Option<String> {
    ligne.get(colonne).and_then(|valeur| match valeur {
        Value::Null => None,
        Value::String(texte) => Some(texte.clone()),
        autre => Some(autre.to_string()),
    })
}

/// Colonne obligatoire d'une ligne de statut : absente ou `null` = forme d'administration
/// inattendue (erreur typée avec la ligne verbatim, jamais un champ inventé).
fn colonne_obligatoire(ligne: &Value, colonne: &str, status: u16) -> Result<String, WorkflowError> {
    texte_de_ligne(ligne, colonne).ok_or_else(|| WorkflowError::RestateRejected {
        status,
        body: format!("colonne obligatoire absente: {colonne}: {ligne}"),
    })
}

/// Ligne `sys_invocation` → `InvocationStatus` (mapping mesuré 1.8.1, voir le bloc en tête de
/// section). `status` est le code HTTP observé, reporté dans l'erreur de colonne absente.
fn statut_de_ligne(ligne: &Value, status: u16) -> Result<InvocationStatus, WorkflowError> {
    Ok(InvocationStatus {
        id: colonne_obligatoire(ligne, "id", status)?,
        status: colonne_obligatoire(ligne, "status", status)?,
        service: colonne_obligatoire(ligne, "target_service_name", status)?,
        handler: colonne_obligatoire(ligne, "target_handler_name", status)?,
        key: texte_de_ligne(ligne, "target_service_key"),
        created_at: colonne_obligatoire(ligne, "created_at", status)?,
        completed_at: texte_de_ligne(ligne, "completed_at"),
        retry_count: ligne.get("retry_count").and_then(Value::as_u64).unwrap_or(0),
        failure: texte_de_ligne(ligne, "completion_failure"),
    })
}

/// Lit le statut de N invocations en **une** requête `POST /query` sur `sys_invocation` par lot
/// de 50 identifiants au plus (`WHERE id IN (…)` — une requête par lot au-delà). Un identifiant
/// inconnu est **absent** du résultat (Restate ne rend pas de ligne) ; liste vide → `Ok(vec![])`
/// sans requête.
///
/// Le nom de colonnes est celui mesuré sur `restate-server` 1.8.1 (bloc en tête de module de
/// section ; preuve live au test `#[ignore]` de `../../tests/workflow_restate.rs`).
///
/// # Errors
///
/// - `MRD-WORKFLOW-001` (`WorkflowError::RestateUnreachable`) : admin API injoignable.
/// - `MRD-WORKFLOW-002` (`WorkflowError::RestateRejected`) : réponse hors `2xx` — y compris le
///   « expecting a partition store » du démarrage (attente **retryable**, jamais un `Vec` vide) —
///   ou `2xx` de forme inattendue (tableau `rows` absent, colonne obligatoire absente).
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : `admin_url`/`ingress_url` invalide, ou
///   un identifiant hors de la grammaire `inv_` + alphanumérique — refusé **sans requête**
///   (`/query` n'a pas de paramètres liés).
pub async fn invocation_statuses(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    ids: &[String],
) -> Result<Vec<InvocationStatus>, WorkflowError> {
    kontroler_ids_avant_requête(config, ids)?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut statuts = Vec::new();
    for lot in ids.chunks(IDS_PAR_REQUETE) {
        let liste = lot
            .iter()
            .map(|id| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT {COLONNES_STATUT} FROM sys_invocation WHERE id IN ({liste})");
        let lignes = requete_admin(config, http, &sql).await?;
        for ligne in lignes {
            // Les lignes proviennent d'une réponse `2xx` (le statut non 2xx a déjà rendu une
            // erreur) : une colonne obligatoire absente y est une forme inattendue, reportée en
            // `RestateRejected` avec le statut 2xx observé.
            statuts.push(statut_de_ligne(&ligne, 200)?);
        }
    }
    Ok(statuts)
}

/// Liste les invocations de `sys_invocation` selon un filtre : seules les conditions posées sont
/// ajoutées (valeurs passées par la grammaire `[A-Za-z0-9._:-]` avant toute requête), tri par
/// `created_at` décroissant, `LIMIT` à 100 par défaut, plafonné à 1000.
///
/// # Errors
///
/// Comme [`invocation_statuses`] : transport/rejet/forme (`001`/`002`) et `InvalidConfig`
/// (`007`) pour une URL invalide ou une valeur de filtre hors grammaire, refusée sans requête.
pub async fn list_invocations(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    filter: &InvocationFilter,
) -> Result<Vec<InvocationStatus>, WorkflowError> {
    config.validate()?;
    let mut conditions = Vec::new();
    for (colonne, valeur) in [
        ("target_service_name", filter.service.as_deref()),
        ("target_handler_name", filter.handler.as_deref()),
        ("status", filter.status.as_deref()),
    ] {
        let Some(valeur) = valeur else {
            continue;
        };
        if !valeur_filtre_valide(valeur) {
            return Err(WorkflowError::InvalidConfig(format!(
                "invalid invocation filter value for {colonne} (expected [A-Za-z0-9._:-]+): {valeur}"
            )));
        }
        conditions.push(format!("{colonne} = '{valeur}'"));
    }
    let where_ = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    let limit = filter.limit.unwrap_or(LIMITE_DEFAUT).min(LIMITE_MAXIMALE);
    let sql = format!(
        "SELECT {COLONNES_STATUT} FROM sys_invocation{where_} ORDER BY created_at DESC LIMIT {limit}"
    );
    let lignes = requete_admin(config, http, &sql).await?;
    let mut statuts = Vec::with_capacity(lignes.len());
    for ligne in lignes {
        statuts.push(statut_de_ligne(&ligne, 200)?);
    }
    Ok(statuts)
}

/// Annule proprement une invocation (`PATCH {admin_url}/invocations/{id}/cancel` — `cancel`, pas
/// `kill` : la compensation s'exécute ; `kill` hors de cette livraison, arbitré 2026-11-13).
/// Idempotent par contrat : invocation inconnue (`404` « does not exist » mesuré) ou déjà
/// terminée (`409` « already completed » mesuré) → `Ok(())` — formes observées le 2026-11-15
/// contre `restate-server` 1.8.1 au test `#[ignore]` de
/// `../../tests/workflow_restate.rs` et au test unitaire `cancel_invocation_idempotence_*`.
///
/// # Errors
///
/// - `MRD-WORKFLOW-001` (`WorkflowError::RestateUnreachable`) : admin API injoignable.
/// - `MRD-WORKFLOW-002` (`WorkflowError::RestateRejected`) : tout autre statut que `2xx` et que
///   les codes d'idempotence mesurés (`404`/`409`) — corps verbatim.
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : URL invalide ou identifiant hors de la
///   grammaire `inv_` + alphanumérique — refusé **sans requête** (l'identifiant entre nu dans un
///   chemin d'URL).
pub async fn cancel_invocation(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    id: &str,
) -> Result<(), WorkflowError> {
    config.validate()?;
    if !identifiant_invocation_valide(id) {
        return Err(WorkflowError::InvalidConfig(format!(
            "invalid invocation id (expected inv_ followed by alphanumeric characters): {id}"
        )));
    }
    let response = http
        .patch(format!("{}/invocations/{id}/cancel", config.admin_url))
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    // Branches idempotentes du contrat (./client.sdd, amendement du 2026-11-13), formes mesurées
    // contre `restate-server` 1.8.1 le 2026-11-15 : invocation inconnue → `404` « does not
    // exist », invocation déjà terminée → `409` « already completed ». Les deux → `Ok(())`.
    if matches!(status.as_u16(), 404 | 409) {
        return Ok(());
    }
    let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
    Err(WorkflowError::RestateRejected {
        status: status.as_u16(),
        body,
    })
}

/// Lit le journal d'une invocation (`sys_journal`), ordonné par `index` — canal de lecture des
/// noms d'étapes posés par ./dispatcher.rs (`step:<id>`, `render:<id>` ; preuve live au test
/// `#[ignore]` de `../../tests/workflow_restate.rs`).
///
/// # Errors
///
/// Comme [`invocation_statuses`] : transport/rejet/forme (`001`/`002`) et `InvalidConfig`
/// (`007`) pour une URL invalide ou un identifiant hors grammaire, refusé sans requête.
pub async fn invocation_journal(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    id: &str,
) -> Result<Vec<JournalEntry>, WorkflowError> {
    config.validate()?;
    if !identifiant_invocation_valide(id) {
        return Err(WorkflowError::InvalidConfig(format!(
            "invalid invocation id (expected inv_ followed by alphanumeric characters): {id}"
        )));
    }
    let sql = format!("SELECT index, entry_type, name FROM sys_journal WHERE id = '{id}' ORDER BY index");
    let lignes = requete_admin(config, http, &sql).await?;
    let mut entrees = Vec::with_capacity(lignes.len());
    for ligne in lignes {
        let index = ligne
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| WorkflowError::RestateRejected {
                status: 200,
                body: format!("colonne obligatoire absente: index: {ligne}"),
            })?;
        entrees.push(JournalEntry {
            index,
            kind: colonne_obligatoire(&ligne, "entry_type", 200)?,
            // Forme mesurée (restate 1.8.1) : les entrées sans nom portent la chaîne vide —
            // normalisée en `None`, l'absence de nom du contrat ./client.sdd.
            name: texte_de_ligne(&ligne, "name").filter(|nom| !nom.is_empty()),
        });
    }
    Ok(entrees)
}

/// Grammaire stricte d'un identifiant d'awakeable : préfixe `prom_1` (forme historique documentée
/// par `restate-sdk` 0.12.1) **ou** `sign_1` (forme mesurée sur `restate-server` **1.8.1** le
/// 2026-11-15 — `[!]` du rapport de tâche #26 : le serveur émet `sign_1…`, pas `prom_1…`), suivi
/// d'au moins un caractère base64url (`[A-Za-z0-9_-]`, alphabet URL-safe sans padding).
/// L'identifiant entre nu dans un chemin d'URL : aucun texte libre ne doit y passer (mêmes motifs
/// que [`identifiant_invocation_valide`]).
fn identifiant_awakeable_valide(id: &str) -> bool {
    let corps = id.strip_prefix("prom_1").or_else(|| id.strip_prefix("sign_1"));
    corps.is_some_and(|corps| !corps.is_empty() && corps.chars().all(base64url))
}

/// Caractère base64url : alphanumérique ASCII, `-` ou `_` (aucun padding `=` dans un identifiant
/// Restate).
fn base64url(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '-' | '_')
}

/// Poste `value` nue en JSON sur `POST {ingress_url}/restate/awakeables/{id}/resolve`
/// (`content-type: application/json` — forme issue de la doc `restate-sdk` 0.12.1, confirmée par
/// les tests `#[ignore]` de `../../tests/workflow_restate.rs` contre le `restate-server` de la
/// `DevStation`, statuts consignés au rapport de tâche #26 avec la version de Restate). Toute
/// réponse `2xx` rend `Ok(())`.
///
/// L'identifiant est un **secret porteur** : quiconque le détient peut résoudre l'awakeable. Ce
/// fichier ne le trace pas (aucune trace ici, contrat du module) et ne le cite dans une erreur
/// que pour un refus de grammaire, avant requête.
///
/// # Errors
///
/// - `MRD-WORKFLOW-001` (`WorkflowError::RestateUnreachable`) : ingress injoignable.
/// - `MRD-WORKFLOW-002` (`WorkflowError::RestateRejected`) : l'ingress répond hors `2xx` — corps
///   verbatim. La résolution d'un awakeable **déjà complet** (résolution tardive ou double) n'est
///   pas un cas d'erreur documenté ici : son comportement est MESURÉ par l'intégration et consigné
///   (./durable.sdd `Tasks`).
/// - `MRD-WORKFLOW-007` (`WorkflowError::InvalidConfig`) : URL invalide, ou identifiant hors de la
///   grammaire `prom_1` + base64url — refusé **sans requête**.
pub async fn resolve_awakeable(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    id: &str,
    value: &serde_json::Value,
) -> Result<(), WorkflowError> {
    awakeable_par_ingress(config, http, id, "resolve", value.to_string(), "application/json").await
}

/// Rejette un awakeable en attente par l'ingress — `POST {ingress_url}/restate/awakeables/{id}/reject`,
/// `content-type: text/plain`, message nu (forme issue de la doc `restate-sdk` 0.12.1, confirmée
/// par les tests `#[ignore]` de `../../tests/workflow_restate.rs` ; le message transite verbatim
/// jusqu'au step en attente, ./durable.sdd).
///
/// # Errors
///
/// Comme [`resolve_awakeable`] (`001`/`002`/`007`) : le message n'entre dans aucune erreur de ce
/// fichier.
pub async fn reject_awakeable(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    id: &str,
    message: &str,
) -> Result<(), WorkflowError> {
    awakeable_par_ingress(config, http, id, "reject", message.to_string(), "text/plain").await
}

/// Corps commun des deux opérations d'awakeable sur l'ingress : validation config + grammaire de
/// l'identifiant avant toute requête, `POST {ingress}/restate/awakeables/{id}/{action}`, corps nu
/// au `content-type` donné, tout `2xx` → `Ok(())`, hors `2xx` → `RestateRejected` verbatim.
async fn awakeable_par_ingress(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    id: &str,
    action: &str,
    corps: String,
    content_type: &str,
) -> Result<(), WorkflowError> {
    config.validate()?;
    if !identifiant_awakeable_valide(id) {
        return Err(WorkflowError::InvalidConfig(format!(
            "invalid awakeable id (expected prom_1 followed by base64url characters): {id}"
        )));
    }
    let response = http
        .post(format!("{}/restate/awakeables/{id}/{action}", config.ingress_url))
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(corps)
        .send()
        .await
        .map_err(classify_transport_error)?;
    let status = response.status();
    if !status.is_success() {
        let body = read_text_truncated(response, RESTATE_ERROR_BODY_BYTES).await;
        return Err(WorkflowError::RestateRejected {
            status: status.as_u16(),
            body,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
