use super::InvocationFilter;
use super::JournalEntry;
use super::RunHandle;
use super::WorkflowConfig;
use super::cancel_invocation;
use super::invocation_journal;
use super::invocation_statuses;
use super::list_invocations;
use super::register_deployment;
use super::reject_awakeable;
use super::resolve_awakeable;
use super::trigger_run;
use crate::workflow::definition::DagSteps;
use crate::workflow::definition::OnFailure;
use crate::workflow::definition::StepDefinition;
use crate::workflow::error::WorkflowError;
use serde_json::Value;
use std::io::Read as _;
use std::io::Write as _;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use uuid::Uuid;
use uuid::Version;

/// `deployment_url` de fixture — une forme de `Service` Kubernetes stable, aucune validation
/// de forme n'étant attendue de ./client.rs (./client.sdd, `Accepts`).
const DEPLOYMENT_URL: &str = "http://miryad-app.restate-callback.svc.cluster.local:9080";

/// Corps de réponse `202` observé au spike Restate.
const SEND_ACCEPTED_BODY: &str = "{\"invocationId\":\"inv_test123\",\"status\":\"Accepted\"}";

// ---------------------------------------------------------------------------
// Fixture : un vrai @DagSteps (./definition.rs). Le `Scenario` « le corps envoyé à
// `trigger_run` est le `DagSteps` tel quel, sans enveloppe » l'exige dans son type réel —
// la rive de la signature (./client.sdd `Tasks`) a retiré le générique. ./client.rs ne
// valide pas le DAG, il le sérialise seulement ; la fixture reste structurellement valide
// (aucune arête pendante, aucun cycle) pour refléter l'`Accepts` contractuel.
// ---------------------------------------------------------------------------

fn dag_fixture() -> DagSteps {
    DagSteps(vec![
        StepDefinition {
            id: "deploy".to_string(),
            depends_on: vec![],
            kind: "rhai".to_string(),
            config: serde_json::json!({ "script": "1 + 1" }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
            on_failure: OnFailure::default(),
        },
        StepDefinition {
            id: "notify".to_string(),
            depends_on: vec!["deploy".to_string()],
            kind: "rhai".to_string(),
            config: serde_json::json!({ "channel": "ops" }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
            on_failure: OnFailure::default(),
        },
    ])
}

/// DAG d'**un step** du Scenario « `trigger_run` envoie le DAG et les vars » (lot B) — le plus
/// petit DAG structurellement valide, pour lire le corps capturé sans bruit.
fn dag_fixture_un_step() -> DagSteps {
    DagSteps(vec![StepDefinition {
        id: "deploy".to_string(),
        depends_on: vec![],
        kind: "rhai".to_string(),
        config: serde_json::json!({ "script": "1 + 1" }),
        when: None,
        run_if_skipped: false,
        exports: std::collections::BTreeMap::new(),
        on_failure: OnFailure::default(),
    }])
}

// ---------------------------------------------------------------------------
// Serveur HTTP de test : purs threads + TcpListener (même sobriété que ./error.rs,
// pas de wiremock). Capture méthode, URI, en-têtes (clé en minuscules) et corps de
// chaque requête reçue ; répond un statut et un corps programmés, une requête par
// connexion (`connection: close`), en boucle d'acceptation pour les suites de deux
// appels.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct CapturedRequest {
    method: String,
    uri: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

struct StubServer {
    port: u16,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
}

impl StubServer {
    fn spawn(status: u16, body: String) -> StubServer {
        let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        let port = addr.port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let shared = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Ok(()) = stream.set_read_timeout(Some(Duration::from_secs(10))) else {
                    continue;
                };
                let Some(request) = read_one_request(&mut stream) else {
                    continue;
                };
                shared.lock().unwrap().push(request);
                let response = format!(
                    "HTTP/1.1 {status} OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                if stream.write_all(response.as_bytes()).is_err() {
                    return;
                }
                let _ = stream.flush();
            }
        });
        StubServer { port, requests }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// `WorkflowConfig` pointant ce stub comme admin API **et** comme ingress ; les deux
    /// fonctions n'exercent chacune qu'un seul de ces deux champs par scenario.
    fn config(&self) -> WorkflowConfig {
        WorkflowConfig {
            admin_url: self.url(),
            ingress_url: self.url(),
            deployment_url: DEPLOYMENT_URL.to_string(),
        }
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

/// Lit exactement une requête HTTP (head jusqu'à `\r\n\r\n`, corps selon
/// `content-length`) ; `None` si le flux se coupe avant la fin de la requête.
fn read_one_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if buffer.len() > 1024 * 1024 {
            return None;
        }
        let Ok(read) = stream.read(&mut chunk) else {
            return None;
        };
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
    };
    let head = std::str::from_utf8(&buffer[..head_end]).ok()?;
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next()?.split(' ');
    let method = request_line.next()?.to_string();
    let uri = request_line.next()?.to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_lowercase();
        if name == "content-length" {
            content_length = value.trim().parse().ok()?;
        }
        headers.push((name, value.trim().to_string()));
    }
    let total = head_end + 4 + content_length;
    while buffer.len() < total {
        let Ok(read) = stream.read(&mut chunk) else {
            return None;
        };
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    Some(CapturedRequest {
        method,
        uri,
        headers,
        body: buffer[head_end + 4..total].to_vec(),
    })
}

/// Se lie à un port libre puis le relâche : toute connexion suivante est refusée — le
/// « serveur Restate down » des scenarios (même helper que ./error.rs, modules de tests
/// séparés donc redéclaration locale).
fn closed_port() -> u16 {
    let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
        panic!("impossible de binder un port libre sur 127.0.0.1");
    };
    let Ok(addr) = listener.local_addr() else {
        panic!("adresse locale indisponible");
    };
    drop(listener);
    addr.port()
}

/// Client reqwest sortant borné par un timeout, pour qu'aucun test ne suspende la suite.
fn test_http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("le client reqwest de test doit se construire")
}

/// Extrait la clé de run d'une URI capturée sous la forme contractée
/// `/DagInterpreter/{run_key}/run/send`, `None` sinon.
fn captured_run_key(request: &CapturedRequest) -> Option<&str> {
    request
        .uri
        .strip_prefix("/DagInterpreter/")?
        .strip_suffix("/run/send")
}

// ---------------------------------------------------------------------------
// register_deployment
// ---------------------------------------------------------------------------

/// Scenario « enregistrement réussi » : `200` → `Ok(())`, et la requête capturée est
/// exactement `POST /deployments`, corps `{"uri":"<deployment_url>","force":true}` octet
/// pour octet, `content-type: application/json`.
#[tokio::test]
async fn register_deployment_reussi_corps_force_true() {
    let stub = StubServer::spawn(200, "{\"deploymentId\":\"dp_ZQ6q0J\"}".to_string());
    let config = stub.config();
    let result = register_deployment(&config, &test_http()).await;
    assert!(
        matches!(result, Ok(())),
        "le 200 devait rendre Ok(()) : {result:?}"
    );

    let requests = stub.requests();
    assert_eq!(
        requests.len(),
        1,
        "une seule requête POST /deployments était attendue"
    );
    let request = requests.first().expect("la requête capturée doit exister");
    assert_eq!(request.method, "POST");
    assert_eq!(request.uri, "/deployments");
    assert_eq!(request.header("content-type"), Some("application/json"));
    let expected_body = format!("{{\"uri\":\"{DEPLOYMENT_URL}\",\"force\":true}}");
    assert_eq!(
        String::from_utf8_lossy(&request.body),
        expected_body,
        "le corps doit être exactement uri puis force, compact"
    );
    assert!(
        request.header("idempotency-key").is_none(),
        "./client.rs ne pose jamais d'Idempotency-Key"
    );
}

/// Scenario « le schéma changé n'est repris qu'avec force: true » : le champ `force: true`
/// est posé explicitement à chaque appel, dans tous les corps capturés — aucune branche
/// d'omission n'existe.
#[tokio::test]
async fn register_deployment_force_toujours_pose() {
    let stub = StubServer::spawn(200, "{\"deploymentId\":\"dp_1\",\"revision\":2}".to_string());
    let config = stub.config();
    let http = test_http();
    register_deployment(&config, &http)
        .await
        .expect("le premier 200 devait rendre Ok(())");
    register_deployment(&config, &http)
        .await
        .expect("le second 200 devait rendre Ok(())");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    for request in &requests {
        let value: serde_json::Value =
            serde_json::from_slice(&request.body).expect("le corps doit être un JSON objet");
        assert_eq!(
            value.get("force"),
            Some(&serde_json::Value::Bool(true)),
            "force doit être posé explicitement à true sur chaque POST /deployments"
        );
        assert_eq!(
            value.get("uri"),
            Some(&serde_json::Value::String(DEPLOYMENT_URL.to_string()))
        );
    }
}

/// Scenario « enregistrement rejeté par l'admin API » : `400` avec corps
/// `{"message":"invalid uri"}` → `RestateRejected { status: 400, body verbatim }`.
#[tokio::test]
async fn register_deployment_rejet_400() {
    let stub = StubServer::spawn(400, "{\"message\":\"invalid uri\"}".to_string());
    let Err(err) = register_deployment(&stub.config(), &test_http()).await else {
        panic!("le statut 400 devait rendre un Err");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 400);
    assert_eq!(body, "{\"message\":\"invalid uri\"}");
}

/// Scenario « enregistrement sur serveur injoignable » : connexion refusée sur
/// `admin_url` → `RestateUnreachable` (`MRD-WORKFLOW-001`).
#[tokio::test]
async fn register_deployment_injoignable() {
    let config = WorkflowConfig {
        admin_url: format!("http://127.0.0.1:{}", closed_port()),
        ingress_url: "http://127.0.0.1:80".to_string(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = register_deployment(&config, &test_http()).await else {
        panic!("un port refusant la connexion devait rendre un Err");
    };
    assert!(
        matches!(err, WorkflowError::RestateUnreachable(_)),
        "variante attendue RestateUnreachable : {err:?}"
    );
    assert!(
        err.to_string()
            .starts_with("MRD-WORKFLOW-001: restate unreachable: "),
        "rendu inattendu : {err}"
    );
}

// ---------------------------------------------------------------------------
// trigger_run
// ---------------------------------------------------------------------------

/// Scenario « déclenchement réussi génère une clé neuve et poste sur /send » : deux appels
/// avec la même fixture produisent deux URIs `/DagInterpreter/{run_key}/run/send` aux clés
/// distinctes (UUID v4 hyphéné), et chaque `RunHandle` porte la clé de SON appel et
/// l'`invocationId` du CORPS de réponse — sans jamais poser d'`Idempotency-Key`.
#[tokio::test]
async fn trigger_run_cle_neuve_et_send() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture();
    let first = trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le 202 devait rendre Ok(RunHandle)");
    let second = trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le second 202 devait rendre Ok(RunHandle)");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    let mut keys = Vec::new();
    for request in &requests {
        assert_eq!(request.method, "POST");
        let key = captured_run_key(request).expect(
            "l'URI doit être /DagInterpreter/{run_key}/run/send — jamais la forme bloquante sans /send",
        );
        keys.push(key.to_string());
        assert!(
            request.header("idempotency-key").is_none(),
            "./client.rs ne pose jamais d'Idempotency-Key (clé de run neuve à chaque appel)"
        );
    }
    assert_ne!(
        keys.first().expect("première clé"),
        keys.get(1).expect("seconde clé"),
        "deux appels ne doivent jamais partager la même clé"
    );
    for (handle, key) in [(first, &keys[0]), (second, &keys[1])] {
        assert_eq!(
            handle.run_key, *key,
            "le run_key rendu doit être la clé générée pour CET appel"
        );
        assert_eq!(
            handle.invocation_id, "inv_test123",
            "invocation_id doit être lu dans le CORPS de réponse (pas d'en-tête émis par le stub)"
        );
        let parsed = Uuid::parse_str(key).expect("run_key doit être un UUID v4");
        assert_eq!(&parsed.to_string(), key, "format hyphéné standard attendu");
        assert!(
            matches!(parsed.get_version(), Some(Version::Random)),
            "UUID v4 (Random) attendu"
        );
    }
}

/// Scenario « déclenchement sur service non enregistré » : `404` avec le corps exact
/// observé au spike → `RestateRejected { status: 404, body verbatim }`.
#[tokio::test]
async fn trigger_run_service_inconnu_404() {
    let spike_body = "{\"code\":404,\"message\":\"service 'DagInterpreter' not found, \
                          make sure to register the service before calling it.\",\"source\":\"ingress\"}";
    let stub = StubServer::spawn(404, spike_body.to_string());
    let Err(err) = trigger_run(
        &stub.config(),
        &test_http(),
        &dag_fixture(),
        &serde_json::Map::new(),
        None,
    )
    .await
    else {
        panic!("le statut 404 devait rendre un Err");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 404);
    assert_eq!(body, spike_body);
}

/// Scenario « déclenchement avec réponse au format inattendu » : `202` avec
/// `{"status":"Accepted"}` seul (pas d'`invocationId`) → `Serialization`
/// (`MRD-WORKFLOW-003`), jamais un `RunHandle` fabricqué.
#[tokio::test]
async fn trigger_run_reponse_sans_invocation_id() {
    let stub = StubServer::spawn(202, "{\"status\":\"Accepted\"}".to_string());
    let Err(err) = trigger_run(
        &stub.config(),
        &test_http(),
        &dag_fixture(),
        &serde_json::Map::new(),
        None,
    )
    .await
    else {
        panic!("un 202 sans invocationId devait rendre un Err");
    };
    assert!(
        matches!(err, WorkflowError::Serialization(_)),
        "variante attendue Serialization : {err:?}"
    );
    assert!(
        err.to_string()
            .starts_with("MRD-WORKFLOW-003: could not decode restate response: "),
        "rendu inattendu : {err}"
    );
}

/// Scenario « le corps envoyé à `trigger_run` est le `DagSteps` tel quel, sans enveloppe »,
/// passé à la forme `RunInput` (amendement 2026-10-30, lot B, tâche B5 — ./interpreter.sdd
/// « Entrée du run ») : le corps capturé est l'objet `{"dag": [..steps..], "vars": {}}` —
/// régression verrouillée : **plus** le tableau nu des steps — et le champ `dag` est la
/// fixture telle quelle, re-désérialisable octet pour octet en elle : rien d'ajouté au
/// tableau de steps (pas de `run_key`, il ne vit que dans l'URI), rien de retiré.
#[tokio::test]
async fn corps_envoye_sans_enveloppe() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let dag = dag_fixture();
    let handle: RunHandle = trigger_run(&stub.config(), &test_http(), &dag, &serde_json::Map::new(), None)
        .await
        .expect("le 202 devait rendre Ok(RunHandle)");

    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "une seule requête était attendue");
    let request = requests.first().expect("la requête capturée doit exister");
    assert!(
        request.uri.ends_with("/run/send"),
        "URI capturée : {}",
        request.uri
    );

    let value: serde_json::Value = serde_json::from_slice(&request.body).expect("le corps doit être un JSON");
    assert!(
        value.as_array().is_none(),
        "régression lot B : le corps n'est plus un tableau nu de steps, c'est l'objet RunInput {{dag, vars}}"
    );
    let mut top_keys: Vec<&str> = value
        .as_object()
        .expect("le corps est un objet JSON RunInput")
        .keys()
        .map(String::as_str)
        .collect();
    top_keys.sort_unstable();
    assert_eq!(
        top_keys,
        vec!["dag", "vars"],
        "le corps porte exactement dag puis vars — aucun champ ajouté (pas de run_key, il ne vit que dans l'URI)"
    );
    assert_eq!(
        value.get("vars"),
        Some(&serde_json::json!({})),
        "vars vide sérialisé en objet JSON vide"
    );

    let dag_value = value.get("dag").expect("le corps porte le champ dag");
    let round_trip: DagSteps = serde_json::from_value(dag_value.clone())
        .expect("le champ dag doit se re-désérialiser en la fixture");
    assert_eq!(round_trip, dag, "aucun champ retiré du DAG");
    let steps = dag_value
        .as_array()
        .expect("le champ dag est le tableau nu des steps, sans enveloppe interne");
    assert_eq!(steps.len(), 2, "la fixture a deux steps");
    for step in steps {
        let object = step.as_object().expect("un step est un objet JSON");
        assert!(
            object.get("run_key").is_none(),
            "aucun run_key dans le corps — la clé ne vit que dans l'URI"
        );
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["config", "depends_on", "id", "kind"],
            "aucun champ ajouté aux quatre champs du step"
        );
    }
    assert!(
        !handle.run_key.is_empty(),
        "une clé neuve est générée et rendue, elle ne passe pas par le corps"
    );
}

/// Scenario « `trigger_run` envoie le DAG et les vars (2026-10-30, lot B) » : le corps capturé
/// est exactement `{"dag": [<le step>], "vars": {"project": "p1"}}` — le DAG et les `vars`
/// côte à côte dans l'objet `RunInput`, le DAG sous sa forme de tableau nu tel que
/// `DagSteps` le sérialise, les `vars` transmises sans transformation (./client.sdd `Must`,
/// amendement lot B) — et avec `vars` vide le corps porte `"vars": {}`, jamais un champ omis.
#[tokio::test]
async fn trigger_run_envoie_dag_et_vars() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let mut vars = serde_json::Map::new();
    vars.insert("project".to_string(), serde_json::json!("p1"));
    trigger_run(&config, &http, &dag, &vars, None)
        .await
        .expect("le 202 devait rendre Ok(RunHandle)");
    trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le second 202 devait rendre Ok(RunHandle)");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    let dag_bytes = serde_json::to_vec(&dag).expect("le DAG de fixture doit être sérialisable");
    let corps_attendu = |vars_json: &str| -> String {
        format!(
            "{{\"dag\":{},\"vars\":{vars_json}}}",
            String::from_utf8_lossy(&dag_bytes)
        )
    };
    let avec_vars = String::from_utf8_lossy(
        &requests
            .first()
            .expect("la première requête capturée doit exister")
            .body,
    )
    .to_string();
    assert_eq!(
        avec_vars,
        corps_attendu("{\"project\":\"p1\"}"),
        "le corps doit être exactement dag puis vars, compacts — les vars transmises sans transformation"
    );
    let sans_vars = String::from_utf8_lossy(
        &requests
            .get(1)
            .expect("la seconde requête capturée doit exister")
            .body,
    )
    .to_string();
    assert_eq!(
        sans_vars,
        corps_attendu("{}"),
        "vars vide : le corps porte \"vars\": {{}}, jamais le champ retiré"
    );
}

/// Scenario « `trigger_run` pose le trigger dans le corps, et l'omet sans déclencheur
/// (2026-11-02, lot 0 lymaille) » : avec `trigger = Some("sub-42")` et `vars` vides le corps
/// capturé est exactement `{"dag": [<le step>], "vars": {}, "trigger": "sub-42"}` — l'ordre
/// des clés porté par la sérialisation serde de `RunInput` : dag, vars, trigger
/// (./interpreter.sdd) ; avec `trigger = None` le corps est `{"dag": [<le step>], "vars": {}}`
/// **sans clé `trigger`** (`skip_serializing_if` de `RunInput`, T4). La chaîne est transmise
/// telle quelle dans le corps, jamais en en-tête.
#[tokio::test]
async fn trigger_run_pose_trigger_dans_corps_et_l_omet_sans_declencheur() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    trigger_run(&config, &http, &dag, &serde_json::Map::new(), Some("sub-42"))
        .await
        .expect("le 202 devait rendre Ok(RunHandle)");
    trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le second 202 devait rendre Ok(RunHandle)");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    let dag_bytes = serde_json::to_vec(&dag).expect("le DAG de fixture doit être sérialisable");
    let avec_trigger = String::from_utf8_lossy(
        &requests
            .first()
            .expect("la première requête capturée doit exister")
            .body,
    )
    .to_string();
    assert_eq!(
        avec_trigger,
        format!(
            "{{\"dag\":{},\"vars\":{{}},\"trigger\":\"sub-42\"}}",
            String::from_utf8_lossy(&dag_bytes)
        ),
        "le corps doit être exactement dag, vars puis trigger, compacts — l'ordre serde de RunInput"
    );
    let premier: serde_json::Value =
        serde_json::from_str(&avec_trigger).expect("le premier corps capturé doit être un JSON");
    assert_eq!(
        premier.get("trigger"),
        Some(&serde_json::json!("sub-42")),
        "le trigger est transmis intact dans le corps, jamais en en-tête"
    );
    assert!(
        requests
            .first()
            .expect("la première requête capturée doit exister")
            .headers
            .iter()
            .all(|(_, value)| !value.contains("sub-42")),
        "le trigger voyage dans le corps, jamais dans un en-tête (./client.sdd, amendement T5)"
    );

    let sans_trigger = String::from_utf8_lossy(
        &requests
            .get(1)
            .expect("la seconde requête capturée doit exister")
            .body,
    )
    .to_string();
    assert_eq!(
        sans_trigger,
        format!(
            "{{\"dag\":{},\"vars\":{{}}}}",
            String::from_utf8_lossy(&dag_bytes)
        ),
        "trigger None : le corps porte \"vars\": {{}} et aucune clé trigger (skip_serializing_if)"
    );
    let second: serde_json::Value =
        serde_json::from_str(&sans_trigger).expect("le second corps capturé doit être un JSON");
    assert!(
        second.get("trigger").is_none(),
        "aucune clé trigger, pas même nulle, quand le déclencheur est None"
    );
}

// ---------------------------------------------------------------------------
// trigger_run_keyed (amendement 2026-11-24, DSD `triggers#DEC-4`)
// ---------------------------------------------------------------------------

/// Corps `202` d'une **première** émission sur une clé : `status: "Accepted"` (mesuré sur
/// Restate 1.8.1, ./client.sdd `Exposes`, amendement 2026-11-24).
const SEND_PREVIOUSLY_ACCEPTED_BODY: &str =
    "{\"invocationId\":\"inv_test123\",\"status\":\"PreviouslyAccepted\"}";

/// Amendement 2026-11-24 : « clé valide rejouée → `already_accepted` vrai ». Le corps de
/// rejouage mesuré sur Restate 1.8.1 porte le **même** `invocationId` et
/// `status: "PreviouslyAccepted"` ; `trigger_run_keyed` le signale et rend la clé **fournie**
/// dans `handle.run_key` (jamais un UUID généré).
#[tokio::test]
async fn trigger_run_keyed_rejoue_signale_already_accepted() {
    let stub = StubServer::spawn(202, SEND_PREVIOUSLY_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let keyed = super::trigger_run_keyed(
        &config,
        &test_http(),
        &dag_fixture_un_step(),
        &serde_json::Map::new(),
        None,
        "sync-binding-7",
        None,
    )
    .await
    .expect("le 202 de rejouage devait rendre Ok(KeyedRun)");
    assert!(
        keyed.already_accepted,
        "un corps status PreviouslyAccepted doit rendre already_accepted vrai : {keyed:?}"
    );
    assert_eq!(
        keyed.handle.run_key, "sync-binding-7",
        "la clé rendue est celle fournie, jamais un UUID généré"
    );
    assert_eq!(
        keyed.handle.invocation_id, "inv_test123",
        "l'invocationId lu dans le corps est restitué (le même qu'à la première émission)"
    );
    let requests = stub.requests();
    let premiere = requests
        .first()
        .expect("la requête de rejouage doit avoir été capturée");
    assert_eq!(
        captured_run_key(premiere),
        Some("sync-binding-7"),
        "l'URI porte la clé fournie sous la forme /DagInterpreter/{{run_key}}/run/send : {}",
        premiere.uri
    );
}

/// Amendement 2026-11-24 : « première émission → faux ». Un corps `status: "Accepted"` rend
/// `already_accepted` faux, même `RunHandle` que `trigger_run` (mêmes requête et corps
/// `RunInput`), avec la clé fournie dans l'URI.
#[tokio::test]
async fn trigger_run_keyed_premiere_emission_already_accepted_faux() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let keyed = super::trigger_run_keyed(
        &config,
        &test_http(),
        &dag_fixture_un_step(),
        &serde_json::Map::new(),
        Some("sub-42"),
        "liaison-42",
        None,
    )
    .await
    .expect("le 202 de première émission devait rendre Ok(KeyedRun)");
    assert!(
        !keyed.already_accepted,
        "un corps status Accepted doit rendre already_accepted faux : {keyed:?}"
    );
    assert_eq!(keyed.handle.run_key, "liaison-42");
    assert_eq!(keyed.handle.invocation_id, "inv_test123");
    let requests = stub.requests();
    let requete = requests
        .first()
        .expect("la première émission doit avoir été capturée");
    assert_eq!(captured_run_key(requete), Some("liaison-42"));
    let corps: serde_json::Value =
        serde_json::from_slice(&requete.body).expect("le corps capturé doit être un JSON");
    assert!(
        corps.get("dag").is_some() && corps.get("vars").is_some() && corps.get("trigger").is_some(),
        "même corps RunInput que trigger_run : dag, vars et trigger, rien d'autre"
    );
}

/// Amendement 2026-11-24 : « clé invalide refusée AVANT requête ». Toute clé hors de la
/// grammaire `[A-Za-z0-9_-]` sur 1 à 128 octets rend `InvalidConfig` (`MRD-WORKFLOW-007`)
/// sans octet envoyé — preuve par le serveur témoin : le listener vivant n'a capté
/// **aucune** requête (un appel réseau partiel eût été `001`/`002`, jamais `007`).
#[tokio::test]
async fn trigger_run_keyed_cle_invalide_refusee_avant_requete() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    // Hors grammaire : vide, trop longue (129 octets), espace, deux-points, point, ASCII non
    // autorisé.
    let trop_longue = "a".repeat(129);
    let cles_incorrectes = ["", &trop_longue, "deux mots", "a:b", "a.b", "aé"];
    for cle in cles_incorrectes {
        let resultat =
            super::trigger_run_keyed(&config, &http, &dag, &serde_json::Map::new(), None, cle, None).await;
        assert!(
            matches!(resultat, Err(WorkflowError::InvalidConfig(_))),
            "la clé {cle:?} devait être refusée par InvalidConfig (007) : {resultat:?}"
        );
    }
    assert!(
        stub.requests().is_empty(),
        "aucune requête ne doit avoir atteint l'ingress pour une clé invalide"
    );
}

/// Amendement 2026-11-24 : « la fonction publique `trigger_run` refuse toujours une clé »
/// (`workflow#AC-4` inchangé) — sa signature n'offre aucun passage de clé et chaque appel
/// génère un UUID v4 neuf : deux appels aux mêmes entrées ne peuvent jamais résoudre vers la
/// même exécution.
#[tokio::test]
async fn trigger_run_generera_toujours_une_cle_neuve() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let premier = trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le premier 202 devait rendre Ok(RunHandle)");
    let second = trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le second 202 devait rendre Ok(RunHandle)");
    assert_ne!(
        premier.run_key, second.run_key,
        "deux appels trigger_run ne partagent jamais une clé : la réutilisation est réservée \
             à trigger_run_keyed (pub(crate)), la surface publique refuse toute clé fournie"
    );
    for handle in [&premier, &second] {
        let cle = Uuid::parse_str(&handle.run_key).expect("la clé de trigger_run est un UUID v4");
        assert_eq!(
            cle.get_version(),
            Some(Version::Random),
            "la clé générée est un UUID v4 aléatoire, jamais une clé déduite de l'entrée"
        );
    }
}

// ---------------------------------------------------------------------------
// trigger_run_named et workflow_name_or_none (lot correctif C1, case 17,
// amendement 2026-11-26 de ./client.sdd, DSD `events#FR-8`)
// ---------------------------------------------------------------------------

/// Scenario « un run nommé porte son nom » : le premier corps capturé, celui de
/// `trigger_run_named` avec `deploy`, porte `"workflow":"deploy"` ; le corps du `trigger_run`
/// appelé ensuite n'a **pas** la clé `workflow` (`trigger_run` inchangée).
#[tokio::test]
async fn trigger_run_named_porte_son_nom_dans_le_corps() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let named = super::trigger_run_named(&config, &http, &dag, &serde_json::Map::new(), None, "deploy")
        .await
        .expect("le 202 du run nommé devait rendre Ok(RunHandle)");
    assert_eq!(
        named.invocation_id, "inv_test123",
        "l'invocationId lu dans le corps est restitué, comme dans trigger_run"
    );
    trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le trigger_run de contraste devait rendre Ok(RunHandle)");
    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    let avec_nom = requests
        .first()
        .expect("la requête du run nommé doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&avec_nom.body).expect("le corps capturé doit être un JSON");
    assert_eq!(
        corps.get("workflow"),
        Some(&serde_json::Value::String("deploy".to_string())),
        "le corps de trigger_run_named porte le nom de la définition : {corps}"
    );
    let sans_nom = requests
        .get(1)
        .expect("la requête de trigger_run doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&sans_nom.body).expect("le corps capturé doit être un JSON");
    assert!(
        corps.get("workflow").is_none(),
        "trigger_run est inchangée : aucune clé workflow dans son corps : {corps}"
    );
}

/// Scenario « un nom de workflow invalide est refusé avant requête » (amendé 2026-11-27,
/// lot correctif C2 case 4 : U+0085 et U+009F) : vide, `a/b`, un caractère de contrôle ASCII,
/// U+0085 (NEL), U+009F (APC) et 129 octets rendent `InvalidConfig` (`MRD-WORKFLOW-007`) sans
/// octet envoyé — preuve par le serveur témoin : le listener vivant n'a capté **aucune**
/// requête (un appel réseau partiel eût été `001`/`002`, jamais `007`). Les contrôles
/// s'entendent **au sens Unicode** (`char::is_control`, règle alignée sur ../events/model.rs,
/// arbitré 2026-11-27) : U+0085 et U+009F, encodés en UTF-8 sur deux octets hors de la plage
/// ASCII 0x00–0x1F + 0x7F, sont refusés eux aussi. Volet positif : un nom non ASCII sans
/// caractère de contrôle, `déploiement`, reste accepté et part à l'ingress.
#[tokio::test]
async fn trigger_run_named_nom_invalide_refuse_avant_requete() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let trop_long = "a".repeat(129);
    let noms_incorrects = ["", "a/b", "a\u{7}b", "a\u{85}b", "a\u{9F}b", &trop_long];
    for nom in noms_incorrects {
        let resultat =
            super::trigger_run_named(&config, &http, &dag, &serde_json::Map::new(), None, nom).await;
        assert!(
            matches!(resultat, Err(WorkflowError::InvalidConfig(_))),
            "le nom {nom:?} devait être refusé par InvalidConfig (007) : {:?}",
            resultat.as_ref().err()
        );
    }
    assert!(
        stub.requests().is_empty(),
        "aucune requête ne doit avoir atteint l'ingress pour un nom invalide"
    );
    // Volet positif (C2-4) : non ASCII sans contrôle n'est pas un critère de refus —
    // `déploiement` (é = U+00E9, lettre, pas un contrôle) passe et part à l'ingress.
    super::trigger_run_named(&config, &http, &dag, &serde_json::Map::new(), None, "déploiement")
        .await
        .expect("`déploiement`, non ASCII sans caractère de contrôle, doit être accepté");
    assert_eq!(
        stub.requests().len(),
        1,
        "le nom non ASCII valide a bien atteint l'ingress"
    );
}

/// Scenario « la borne d'un nom de workflow est en octets » (amendé 2026-11-27, arbitrage
/// `on_failure` issue #26, case `client.sdd`) : la borne se mesure en **octets**, pas en
/// caractères. 64 × `é` font exactement 128 octets (2 octets par caractère) — la borne haute
/// incluse, acceptée et envoyée en une requête ; le même nom suivi de `a` fait 129 octets
/// (65 caractères) — refusé `007` (`InvalidConfig`) sans aucune requête. Ce test verrouille
/// la sémantique octets contre une future réécriture en `chars().count()` (constat validator
/// 2026-11-27, option (a) retenue).
#[tokio::test]
async fn la_borne_d_un_nom_de_workflow_est_en_octets() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let juste_128 = "é".repeat(64);
    assert_eq!(
        juste_128.len(),
        128,
        "64 × `é` font exactement 128 octets (2 octets par caractère)"
    );
    super::trigger_run_named(&config, &http, &dag, &serde_json::Map::new(), None, &juste_128)
        .await
        .expect("64 × `é` (128 octets) est la borne haute incluse : le nom doit partir");
    assert_eq!(
        stub.requests().len(),
        1,
        "le nom de 128 octets a bien atteint l'ingress en une requête"
    );
    let trop = format!("{juste_128}a");
    assert_eq!(
        trop.len(),
        129,
        "129 octets pour 65 caractères : la borne est en octets"
    );
    let resultat = super::trigger_run_named(&config, &http, &dag, &serde_json::Map::new(), None, &trop).await;
    assert!(
        matches!(resultat, Err(WorkflowError::InvalidConfig(_))),
        "le nom de 129 octets devait être refusé par InvalidConfig (007) : {:?}",
        resultat.as_ref().err()
    );
    assert_eq!(
        stub.requests().len(),
        1,
        "le refus de 129 octets n'ajoute aucune requête : la borne reste à 1"
    );
}

/// Amendement 2026-11-26 : `workflow_name_or_none` rend le nom s'il est valide (mêmes règles
/// que `trigger_run_named` : 1 à 128 octets, sans caractère de contrôle ni `/`), `None` sinon.
#[test]
fn workflow_name_or_none_rend_le_nom_seulement_valide() {
    assert_eq!(super::workflow_name_or_none("deploy"), Some("deploy"));
    let juste_128 = "a".repeat(128);
    assert_eq!(
        super::workflow_name_or_none(&juste_128),
        Some(juste_128.as_str()),
        "128 octets est la borne haute incluse"
    );
    assert_eq!(super::workflow_name_or_none(""), None, "le nom vide est invalide");
    assert_eq!(
        super::workflow_name_or_none("a/b"),
        None,
        "un `/` est un séparateur de chemin, jamais un nom"
    );
    assert_eq!(
        super::workflow_name_or_none("a\u{7}b"),
        None,
        "un caractère de contrôle rend le nom invalide"
    );
    // Amendé 2026-11-27 (lot correctif C2 case 4) : contrôles au sens Unicode
    // (`char::is_control`, ../events/model.rs) — C1 U+0085 et U+009F refusés.
    assert_eq!(
        super::workflow_name_or_none("a\u{85}b"),
        None,
        "U+0085 (NEL) est un contrôle Unicode, il rend le nom invalide"
    );
    assert_eq!(
        super::workflow_name_or_none("a\u{9F}b"),
        None,
        "U+009F (APC) est un contrôle Unicode, il rend le nom invalide"
    );
    assert_eq!(
        super::workflow_name_or_none("déploiement"),
        Some("déploiement"),
        "non ASCII sans caractère de contrôle : accepté (la borne est en octets, 11 ici)"
    );
    let trop_long = "a".repeat(129);
    assert_eq!(
        super::workflow_name_or_none(&trop_long),
        None,
        "129 octets dépasse la borne haute"
    );
}

/// Amendement 2026-11-26 : `trigger_run_keyed` écrit `workflow` dans le corps `RunInput` quand
/// il en reçoit un (`Some("deploy")` → clé présente), et n'en écrit pas la clé avec `None`
/// (`skip_serializing_if` de `RunInput`, case 16).
#[tokio::test]
async fn trigger_run_keyed_ecrit_workflow_dans_le_corps() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    super::trigger_run_keyed(
        &config,
        &http,
        &dag,
        &serde_json::Map::new(),
        None,
        "binding-7",
        Some("deploy"),
    )
    .await
    .expect("le 202 avec nom devait rendre Ok(KeyedRun)");
    super::trigger_run_keyed(
        &config,
        &http,
        &dag,
        &serde_json::Map::new(),
        None,
        "binding-8",
        None,
    )
    .await
    .expect("le 202 sans nom devait rendre Ok(KeyedRun)");
    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux émissions = deux requêtes capturées");
    let avec_nom = requests
        .first()
        .expect("la requête avec nom doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&avec_nom.body).expect("le corps capturé doit être un JSON");
    assert_eq!(
        corps.get("workflow"),
        Some(&serde_json::Value::String("deploy".to_string())),
        "le nom fourni à trigger_run_keyed est écrit dans RunInput : {corps}"
    );
    let sans_nom = requests
        .get(1)
        .expect("la requête sans nom doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&sans_nom.body).expect("le corps capturé doit être un JSON");
    assert!(
        corps.get("workflow").is_none(),
        "workflow None n'est pas écrit (skip_serializing_if de RunInput) : {corps}"
    );
}

// ---------------------------------------------------------------------------
// Amendement #148 (issue #148) : les fonctions additives avec `context`
// ---------------------------------------------------------------------------

/// Scenario « `trigger_run_with_context` transporte le JSON (issue #148) » : avec
/// `context = Some({"project": "p1"})` le corps capturé porte `"context":{"project":"p1"}` ;
/// le `trigger_run` appelé ensuite, avec les mêmes entrées sauf le context, n'a **pas** la clé
/// `context` dans son corps — les fonctions existantes ne changent pas la requête.
#[tokio::test]
async fn trigger_run_with_context_transport_le_json() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    super::trigger_run_with_context(
        &config,
        &http,
        &dag,
        &serde_json::Map::new(),
        None,
        Some(serde_json::json!({ "project": "p1" })),
    )
    .await
    .expect("le 202 du run avec context devait rendre Ok(RunHandle)");
    trigger_run(&config, &http, &dag, &serde_json::Map::new(), None)
        .await
        .expect("le trigger_run de contraste devait rendre Ok(RunHandle)");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "deux appels = deux requêtes capturées");
    let avec_context = requests
        .first()
        .expect("la requête avec context doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&avec_context.body).expect("le corps capturé doit être un JSON");
    assert_eq!(
        corps.get("context"),
        Some(&serde_json::json!({ "project": "p1" })),
        "le corps de trigger_run_with_context porte le context transporté : {corps}"
    );
    let sans_context = requests
        .get(1)
        .expect("la requête de trigger_run doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&sans_context.body).expect("le corps capturé doit être un JSON");
    assert!(
        corps.get("context").is_none(),
        "trigger_run est inchangée : aucune clé context dans son corps : {corps}"
    );
}

/// Scenario « `trigger_run_named_with_context` conserve le nom et le context (issue #148) » :
/// le corps porte `"workflow":"deploy"` **et** `"context":{"project":"p1"}` — le nom de la
/// définition et le context cohabitent dans le même `RunInput`, validés comme dans
/// `trigger_run_named`.
#[tokio::test]
async fn trigger_run_named_with_context_conserve_le_nom_et_le_context() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    super::trigger_run_named_with_context(
        &config,
        &http,
        &dag,
        &serde_json::Map::new(),
        None,
        "deploy",
        Some(serde_json::json!({ "project": "p1" })),
    )
    .await
    .expect("le 202 du run nommé avec context devait rendre Ok(RunHandle)");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "un appel = une requête capturée");
    let requete = requests.first().expect("la requête doit avoir été capturée");
    let corps: serde_json::Value =
        serde_json::from_slice(&requete.body).expect("le corps capturé doit être un JSON");
    assert_eq!(
        corps.get("workflow"),
        Some(&serde_json::Value::String("deploy".to_string())),
        "le nom de la définition est conservé dans le corps : {corps}"
    );
    assert_eq!(
        corps.get("context"),
        Some(&serde_json::json!({ "project": "p1" })),
        "le context est transporté à côté du nom : {corps}"
    );
}

/// Scenario « `trigger_run_keyed_with_context` conserve la clé et le context (issue #148) » :
/// l'URL porte la clé fournie `liaison-42` et le corps porte `"workflow":"deploy"` et
/// `"context":null` — `Some(serde_json::Value::Null)` **écrit** la clé à `null`
/// (`skip_serializing_if` de `RunInput` ne saute que `None`, ./interpreter.rs).
#[tokio::test]
async fn trigger_run_keyed_with_context_conserve_la_cle_et_le_context() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = stub.config();
    let http = test_http();
    let dag = dag_fixture_un_step();
    let keyed = super::trigger_run_keyed_with_context(
        &config,
        &http,
        &dag,
        &serde_json::Map::new(),
        None,
        "liaison-42",
        Some("deploy"),
        Some(Value::Null),
    )
    .await
    .expect("le 202 devait rendre Ok(KeyedRun)");
    assert_eq!(
        keyed.handle.run_key, "liaison-42",
        "la clé rendue est celle fournie, jamais un UUID généré"
    );
    assert_eq!(keyed.handle.invocation_id, "inv_test123");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "un appel = une requête capturée");
    let requete = requests.first().expect("la requête doit avoir été capturée");
    assert_eq!(
        captured_run_key(requete),
        Some("liaison-42"),
        "l'URL porte la clé fournie sous la forme /DagInterpreter/{{run_key}}/run/send : {}",
        requete.uri
    );
    let corps: serde_json::Value =
        serde_json::from_slice(&requete.body).expect("le corps capturé doit être un JSON");
    assert_eq!(
        corps.get("workflow"),
        Some(&serde_json::Value::String("deploy".to_string())),
        "le nom fourni est écrit dans RunInput : {corps}"
    );
    assert_eq!(
        corps.get("context"),
        Some(&Value::Null),
        "Some(Value::Null) écrit la clé context à null (seul None omet la clé) : {corps}"
    );
}

// ---------------------------------------------------------------------------
// Validation de WorkflowConfig (arbitré 2026-09-29)
// ---------------------------------------------------------------------------

/// Scenario « URL d'admin vide refusée avant tout appel réseau » : `admin_url` vide →
/// `InvalidConfig` (`MRD-WORKFLOW-007`) nommant `admin_url`. Preuve de l'absence d'appel
/// réseau : la seule adresse joignable de cette config (l'`ingress_url` pointant sur un
/// listener vivant) n'enregistre **aucune** connexion, et la variante `InvalidConfig` est
/// la seule que `validate` construit — le chemin HTTP n'a donc jamais été entré (il n'en
/// sort que `RestateUnreachable`/`Rejected`/`Serialization`, aucun `reqwest::Error` étant
/// impliqué ici, ./error.sdd `Raises`).
#[tokio::test]
async fn register_deployment_url_admin_vide_refusee_sans_appel_reseau() {
    let stub = StubServer::spawn(200, "{\"deploymentId\":\"dp_unused\"}".to_string());
    let config = WorkflowConfig {
        admin_url: String::new(),
        ingress_url: stub.url(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = register_deployment(&config, &test_http()).await else {
        panic!("un admin_url vide devait rendre Err(InvalidConfig)");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    let rendered = err.to_string();
    assert!(
        rendered.starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
        "rendu inattendu : {rendered}"
    );
    assert!(
        rendered.contains("admin_url"),
        "le message doit nommer le champ fautif : {rendered}"
    );
    assert!(
        stub.requests().is_empty(),
        "le listener vivant sur le port n'aurait dû voir aucune connexion"
    );
}

/// Scenario « URL non parsable ou de schéma inattendu refusée », second volet :
/// `admin_url` vaut `ftp://restate:9070` et `ingress_url` est parfaitement valide (elle
/// pointe un stub vivant) — `trigger_run` doit refuser la config **sans appel réseau**.
/// Sans validation en tête, `trigger_run` ne lit aujourd'hui que `ingress_url` et posterait
/// sur le stub : le test échoue dès qu'une connexion est capturée.
#[tokio::test]
async fn trigger_run_url_admin_ftp_refusee_sans_appel_reseau() {
    let stub = StubServer::spawn(202, SEND_ACCEPTED_BODY.to_string());
    let config = WorkflowConfig {
        admin_url: "ftp://restate:9070".to_string(),
        ingress_url: stub.url(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = trigger_run(
        &config,
        &test_http(),
        &dag_fixture(),
        &serde_json::Map::new(),
        None,
    )
    .await
    else {
        panic!("un admin_url de schéma ftp devait rendre Err(InvalidConfig), ingress valide ou non");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    let rendered = err.to_string();
    assert!(
        rendered.starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
        "rendu inattendu : {rendered}"
    );
    assert!(
        rendered.contains("admin_url"),
        "le message doit nommer le champ fautif : {rendered}"
    );
    assert!(
        stub.requests().is_empty(),
        "aucun appel réseau : le stub ingresseur sur le port n'aurait rien dû capturer"
    );
}

/// Scenario « URL non parsable ou de schéma inattendu refusée », premier volet :
/// `WorkflowConfig::validate` appelée sur `ingress_url` = `pas une url`, puis sur
/// `admin_url` = `ftp://restate:9070` — chacune rend `Err(InvalidConfig)` (`MRD-WORKFLOW-007`)
/// nommant le champ fautif. Aucune de ces deux configs n'est jamais jointe (`validate` est
/// pure, sans I/O) : les hôtes `restate-admin`/`restate-ingress` ne sont jamais résolus.
#[test]
fn validate_refuse_url_non_parsable_et_schema_ftp() {
    let non_parsable = WorkflowConfig {
        admin_url: "https://restate-admin:9070".to_string(),
        ingress_url: "pas une url".to_string(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = non_parsable.validate() else {
        panic!("`pas une url` en ingress_url devait rendre Err(InvalidConfig)");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    let rendered = err.to_string();
    assert!(
        rendered.starts_with("MRD-WORKFLOW-007: invalid workflow configuration: ")
            && rendered.contains("ingress_url"),
        "le message doit porter le code et nommer ingress_url : {rendered}"
    );

    let schema_ftp = WorkflowConfig {
        admin_url: "ftp://restate:9070".to_string(),
        ingress_url: "https://restate-ingress:9071".to_string(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = schema_ftp.validate() else {
        panic!("`ftp://restate:9070` en admin_url devait rendre Err(InvalidConfig)");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    let rendered = err.to_string();
    assert!(
        rendered.starts_with("MRD-WORKFLOW-007: invalid workflow configuration: ")
            && rendered.contains("admin_url"),
        "le message doit porter le code et nommer admin_url : {rendered}"
    );
}

/// Scenario « `deployment_url` n'est pas validée » : une config valide dont
/// `deployment_url` vaut `n'importe quoi` passe `validate` (`Ok`), et le contrat existant
/// de 2026-09-23 tient côté appel — l'URL absurde traverse la validation et va au réseau :
/// `register_deployment` atteint le stub, dont le corps capturé porte l'uri verbatim.
#[tokio::test]
async fn validate_ignore_totalement_deployment_url() {
    let stub = StubServer::spawn(200, "{\"deploymentId\":\"dp_X\"}".to_string());
    let config = WorkflowConfig {
        admin_url: stub.url(),
        ingress_url: stub.url(),
        deployment_url: "n'importe quoi".to_string(),
    };
    config
        .validate()
        .expect("la forme de deployment_url reste à la charge de l'application");

    register_deployment(&config, &test_http())
        .await
        .expect("une deployment_url absurde avec une config valide passe et va au réseau");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "la requête a bien été postée au stub");
    let request = requests.first().expect("une requête capturée");
    assert_eq!(
        String::from_utf8_lossy(&request.body),
        "{\"uri\":\"n'importe quoi\",\"force\":true}",
        "le stub reçoit l'uri absurde verbatim — ./client.rs ne la restreint pas"
    );
}

// ---------------------------------------------------------------------------
// Client d'administration Restate (issue #80 (2), amendement du 2026-11-13)
//
// Les formes de la requête et des colonnes (`POST /query` corps `{"query": …}`,
// `Accept: application/json`, réponse `{"rows": […]}`, colonnes `sys_invocation`
// `id / status / target_service_name / target_handler_name / target_service_key /
// created_at / completed_at / retry_count / completion_failure`, colonnes `sys_journal`
// `index / entry_type / name`) sont mesurées contre un `restate-server` **1.8.1** (podman,
// 2026-11-15) ; la preuve en live est le test `#[ignore]` de
// `../../tests/workflow_restate.rs`.
// ---------------------------------------------------------------------------

/// Ligne `sys_invocation` de fixture, dans la forme JSON mesurée sur `restate-server` 1.8.1
/// (une clé par colonne sélectionnée, valeurs nulles littérales `null`).
fn ligne_invocation(id: &str, statut: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "status": statut,
        "target_service_name": "DagInterpreter",
        "target_handler_name": "run",
        "target_service_key": null,
        "created_at": "2026-11-15T07:00:00.000Z",
        "completed_at": null,
        "retry_count": 0,
        "completion_failure": null,
    })
}

/// Réponse `{"rows": […]}` de l'admin API, sérialisée pour le stub.
fn corps_rows(lignes: &[serde_json::Value]) -> String {
    serde_json::json!({ "rows": lignes }).to_string()
}

/// Scenario « le statut de cinquante invocations se lit en une requête » : cinquante
/// identifiants → **une seule** `POST /query` dont le corps les porte tous ; un cinquante-
/// unième déclenche une seconde requête (lot de 50 au plus). Vérification de la requête :
/// méthode `POST`, URI `/query`, en-tête `accept: application/json`, corps `{"query": …}`
/// avec les identifiants cités entre quotes simples.
#[tokio::test]
async fn invocation_statuses_cinquante_ids_une_seule_requête() {
    let stub = StubServer::spawn(200, corps_rows(&[]));
    let config = stub.config();
    let http = test_http();
    let ids: Vec<String> = (0..50).map(|i| format!("inv_a{i:02}")).collect();
    invocation_statuses(&config, &http, &ids)
        .await
        .expect("le 200 `rows` vide devait rendre un Vec vide");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "cinquante ids = une seule requête");
    let request = requests.first().expect("une requête capturée");
    assert_eq!(request.method, "POST");
    assert_eq!(request.uri, "/query");
    assert_eq!(request.header("accept"), Some("application/json"));
    let corps: serde_json::Value = serde_json::from_slice(&request.body).expect("le corps est un JSON");
    let requete = corps.get("query").and_then(Value::as_str).expect("`query`");
    assert!(requete.contains("sys_invocation"), "{requete}");
    assert!(requete.contains("WHERE id IN ("), "{requete}");
    for id in &ids {
        assert!(
            requete.contains(&format!("'{id}'")),
            "l'identifiant {id} doit figurer dans l'IN de la requête unique"
        );
    }

    // Soixante-et-onze appels plus tard… ici l'unique branche de découpage : 51 ids → deux
    // requêtes (50 puis 1).
    let ids51: Vec<String> = (0..51).map(|i| format!("inv_b{i:02}")).collect();
    invocation_statuses(&config, &http, &ids51)
        .await
        .expect("le 200 `rows` vide devait rendre un Vec vide");
    let requests = stub.requests();
    assert_eq!(requests.len(), 3, "51 ids = deux requêtes de plus (50 puis 1)");
    let secondes: Vec<String> = requests[1..]
        .iter()
        .map(|r| {
            let corps: serde_json::Value = serde_json::from_slice(&r.body).expect("le corps est un JSON");
            corps
                .get("query")
                .and_then(Value::as_str)
                .expect("`query`")
                .to_string()
        })
        .collect();
    assert_eq!(
        secondes.iter().filter(|q| q.contains("inv_b00")).count()
            + secondes.iter().filter(|q| q.contains("inv_b50")).count(),
        2,
        "les deux lots ensemble couvrent les deux extrémités, une fois chacun : {secondes:?}"
    );
    assert!(
        secondes[0].contains("inv_b49") && !secondes[0].contains("inv_b50"),
        "le premier lot s'arrête à 50 ids : {secondes:?}"
    );
}

/// Scenario « le statut de cinquante invocations se lit en une requête », second volet : un
/// identifiant absent de la réponse est **absent** du résultat (aucun `InvocationStatus`
/// inventé pour les ids non cités par Restate).
#[tokio::test]
async fn invocation_statut_inconnu_absent_du_resultat() {
    let stub = StubServer::spawn(200, corps_rows(&[ligne_invocation("inv_presente", "Running")]));
    let rendu = invocation_statuses(
        &stub.config(),
        &test_http(),
        &["inv_presente".to_string(), "inv_absente".to_string()],
    )
    .await
    .expect("le 200 avec une ligne devait rendre un Vec");
    assert_eq!(rendu.len(), 1, "une seule ligne rendue");
    let premier = rendu.first().expect("la ligne rendue");
    assert_eq!(premier.id, "inv_presente");
    assert_eq!(premier.status, "Running");
    assert_eq!(premier.service, "DagInterpreter");
    assert_eq!(premier.handler, "run");
    assert_eq!(premier.key, None);
    assert_eq!(premier.created_at, "2026-11-15T07:00:00.000Z");
    assert_eq!(premier.completed_at, None);
    assert_eq!(premier.retry_count, 0);
    assert_eq!(premier.failure, None);
}

/// `Must` : liste vide → `Ok(vec![])` **sans requête**.
#[tokio::test]
async fn invocation_statuses_liste_vide_sans_requête() {
    let stub = StubServer::spawn(200, corps_rows(&[]));
    let rendu = invocation_statuses(&stub.config(), &test_http(), &[])
        .await
        .expect("la liste vide doit rendre Ok sans appel");
    assert_eq!(rendu.len(), 0, "la liste vide doit rendre un Vec vide");
    assert!(stub.requests().is_empty(), "aucune requête pour une liste vide");
}

/// Scenario « un identifiant mal formé n'atteint jamais le réseau » : la grammaire stricte
/// (`inv_` + alphanumérique) filtre `inv_a'; DROP TABLE x; --` et `a b` **avant** toute
/// requête — `InvalidConfig` (`MRD-WORKFLOW-007`) et zéro requête capturée, y compris quand
/// un identifiant valide précède le fautif (validation de TOUS les ids avant le premier
/// octet envoyé). Même verdict pour un `service` mal formé passé à `list_invocations` et
/// pour un identifiant passé à `cancel_invocation`.
#[tokio::test]
async fn identifiant_mal_formé_n_atteint_jamais_le_réseau() {
    let injectés = ["inv_a'; DROP TABLE x; --", "a b"];
    let http = test_http();

    for id in injectés {
        let stub = StubServer::spawn(200, corps_rows(&[]));
        let Err(err) = invocation_statuses(
            &stub.config(),
            &http,
            &["inv_valide1".to_string(), id.to_string()],
        )
        .await
        else {
            panic!("l'identifiant {id:?} devait être refusé avant requête");
        };
        assert!(
            matches!(err, WorkflowError::InvalidConfig(_)),
            "variante attendue InvalidConfig : {err:?}"
        );
        assert!(
            err.to_string()
                .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
            "rendu inattendu : {err}"
        );
        assert!(stub.requests().is_empty(), "aucune requête pour {id:?}");
    }

    let stub = StubServer::spawn(200, corps_rows(&[]));
    let filtre = InvocationFilter {
        service: Some("svc' OR 1=1 --".to_string()),
        ..InvocationFilter::default()
    };
    let Err(err) = list_invocations(&stub.config(), &http, &filtre).await else {
        panic!("un service mal formé devait être refusé avant requête");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    assert!(
        stub.requests().is_empty(),
        "aucune requête pour un service fautif"
    );

    let stub = StubServer::spawn(202, String::new());
    let Err(err) = cancel_invocation(&stub.config(), &http, "inv_x'; DELETE FROM y;--").await else {
        panic!("un identifiant d'annulation mal formé devait être refusé avant requête");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    assert!(stub.requests().is_empty(), "aucune requête d'annulation");
}

/// `Must` `cancel_invocation` (volet stub) : `PATCH {admin_url}/invocations/{id}/cancel`,
/// `2xx` → `Ok(())`. La branche idempotente (`404`/`409` mesurés) est verrouillée par
/// [`cancel_invocation_idempotence_404_et_409_mesurés`] et prouvée live au test `#[ignore]`
/// de [`../../tests/workflow_restate.rs`].
#[tokio::test]
async fn cancel_invocation_poste_patch_cancel() {
    let stub = StubServer::spawn(202, String::new());
    cancel_invocation(&stub.config(), &test_http(), "inv_a1")
        .await
        .expect("le 202 devait rendre Ok(())");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1);
    let request = requests.first().expect("une requête capturée");
    assert_eq!(request.method, "PATCH");
    assert_eq!(request.uri, "/invocations/inv_a1/cancel");
}

/// Branche idempotente du `Must` `cancel_invocation` (./client.sdd, amendement du 2026-11-13 :
/// « invocation inconnue ou terminée → `Ok(())`, la forme exacte des codes est vérifiée contre
/// Restate ») — codes mesurés contre `restate-server` **1.8.1** le 2026-11-15 (rapport de
/// tâche #80) : invocation inconnue (id décodable, jamais vue) → `404` « does not exist » ;
/// invocation déjà terminée → `409` « already completed ». Les deux rendent `Ok(())`. Tout
/// autre statut (ici `503`) reste `RestateRejected` avec corps verbatim.
#[tokio::test]
async fn cancel_invocation_idempotence_404_et_409_mesurés() {
    for statut in [404_u16, 409] {
        let stub = StubServer::spawn(statut, "{\"message\":\"forme mesurée 1.8.1\"}".to_string());
        cancel_invocation(&stub.config(), &test_http(), "inv_a1")
            .await
            .unwrap_or_else(|erreur| {
                panic!("le {statut} mesuré (idempotence) devait rendre Ok(()) : {erreur:?}")
            });
    }
    let stub = StubServer::spawn(503, "{\"message\":\"boom\"}".to_string());
    let Err(err) = cancel_invocation(&stub.config(), &test_http(), "inv_a1").await else {
        panic!("le 503 devait rendre RestateRejected, jamais Ok");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 503);
    assert!(body.contains("boom"), "corps verbatim : {body}");
}

/// Scenario « les tables système pas encore prêtes sont une attente retryable » : le stub
/// répond comme Restate au démarrage (`500`, message « expecting a partition store ») — le
/// résultat est une erreur typée de la taxonomie existante (statut + corps verbatim, que
/// l'appelant peut re-tenter), **jamais** un `Vec` vide qui masquerait l'attente.
#[tokio::test]
async fn tables_pas_prêtes_erreur_retryable_jamais_vec_vide() {
    let corps = "{\"message\":\"Datafusion error: expecting a partition store\"}";
    let stub = StubServer::spawn(500, corps.to_string());
    let Err(err) = invocation_statuses(&stub.config(), &test_http(), &["inv_a1".to_string()]).await else {
        panic!("le 500 « partition store » devait rendre une erreur, jamais un Vec");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 500);
    assert!(
        body.contains("expecting a partition store"),
        "le corps doit rester verbatim : {body}"
    );
}

/// `Must` `list_invocations` : requête unique sur `sys_invocation`, filtres traduits en
/// conditions sur `target_service_name` / `target_handler_name` / `status` (valeurs déjà
/// passées par la grammaire stricte), tri `created_at` décroissant, `LIMIT` à 100 par
/// défaut et plafonné à 1000.
#[tokio::test]
async fn list_invocations_filtres_tri_et_plafond() {
    let stub = StubServer::spawn(200, corps_rows(&[]));
    let config = stub.config();
    let http = test_http();
    list_invocations(&config, &http, &InvocationFilter::default())
        .await
        .expect("le 200 `rows` vide devait rendre un Vec vide");
    list_invocations(
        &config,
        &http,
        &InvocationFilter {
            service: Some("DagInterpreter".to_string()),
            handler: Some("run".to_string()),
            status: Some("Completed".to_string()),
            limit: Some(5000),
        },
    )
    .await
    .expect("le second 200 devait rendre un Vec vide");

    let requests = stub.requests();
    assert_eq!(requests.len(), 2, "une requête par appel");
    let requetes: Vec<String> = requests
        .iter()
        .map(|r| {
            let corps: serde_json::Value = serde_json::from_slice(&r.body).expect("le corps est un JSON");
            corps
                .get("query")
                .and_then(Value::as_str)
                .expect("`query`")
                .to_string()
        })
        .collect();
    assert!(
        requetes[0].contains("LIMIT 100"),
        "défaut de limit = 100 : {}",
        requetes[0]
    );
    assert!(
        !requetes[0].contains("WHERE"),
        "aucun filtre posé = aucune condition WHERE : {}",
        requetes[0]
    );
    assert!(
        requetes[0].contains("ORDER BY created_at DESC"),
        "tri created_at décroissant : {}",
        requetes[0]
    );
    assert!(
        requetes[1].contains("LIMIT 1000"),
        "plafond 1000 : {}",
        requetes[1]
    );
    assert!(
        requetes[1].contains("target_service_name = 'DagInterpreter'")
            && requetes[1].contains("target_handler_name = 'run'")
            && requetes[1].contains("status = 'Completed'"),
        "les trois filtres posés en conditions AND : {}",
        requetes[1]
    );
}

/// Scenario « le journal nomme les étapes » (volet stub) : lecture de `sys_journal`
/// ordonnée par `index`, entrées `{ index, kind: entry_type, name }` — les noms posés par
/// ./dispatcher.rs (`render:<id>`, `step:<id>`) remontent ; un nom absent (`null`) rend
/// `None`. La preuve live est le test `#[ignore]` de [`../../tests/workflow_restate.rs`].
#[tokio::test]
async fn invocation_journal_ordonne_par_index() {
    let lignes = serde_json::json!([
        {"index": 0, "entry_type": "InvocationStart", "name": null},
        {"index": 1, "entry_type": "Run", "name": "render:A"},
        {"index": 2, "entry_type": "Run", "name": "step:A"}
    ]);
    let stub = StubServer::spawn(200, corps_rows(lignes.as_array().expect("table")));
    let rendu = invocation_journal(&stub.config(), &test_http(), "inv_a1")
        .await
        .expect("le 200 avec lignes devait rendre le journal");
    assert_eq!(rendu.len(), 3);
    assert_eq!(
        rendu,
        vec![
            JournalEntry {
                index: 0,
                kind: "InvocationStart".to_string(),
                name: None,
            },
            JournalEntry {
                index: 1,
                kind: "Run".to_string(),
                name: Some("render:A".to_string()),
            },
            JournalEntry {
                index: 2,
                kind: "Run".to_string(),
                name: Some("step:A".to_string()),
            },
        ]
    );
    let requete_corps: serde_json::Value =
        serde_json::from_slice(&stub.requests().first().expect("une requête capturée").body)
            .expect("le corps est un JSON");
    let requete = requete_corps
        .get("query")
        .and_then(Value::as_str)
        .expect("`query`");
    assert!(
        requete.contains("FROM sys_journal WHERE id = 'inv_a1' ORDER BY index"),
        "requête sys_journal filtrée par id et triée par index : {requete}"
    );
}

/// Forme mesurée le 2026-11-15 contre `restate-server` **1.8.1** : les entrées **sans nom**
/// remontent de `sys_journal` avec `name` à la chaîne **vide** (Jamais `null`, Jamais absent) —
/// le champ `name` de [`JournalEntry`] doit rendre `None` pour ces entrées, seule forme sous
/// laquelle le
/// contrat « le journal nomme les runs » est lisible (sinon toute entrée anonyme porterait un
/// nom fictif `""`).
#[tokio::test]
async fn invocation_journal_nom_vide_est_absence() {
    let lignes = serde_json::json!([
        {"index": 0, "entry_type": "InvocationStart", "name": ""},
        {"index": 1, "entry_type": "Run", "name": "step:A"},
        {"index": 2, "entry_type": "Sleep", "name": ""}
    ]);
    let stub = StubServer::spawn(200, corps_rows(lignes.as_array().expect("table")));
    let rendu = invocation_journal(&stub.config(), &test_http(), "inv_a1")
        .await
        .expect("le 200 avec lignes devait rendre le journal");
    assert_eq!(
        rendu.iter().map(|entree| entree.name.clone()).collect::<Vec<_>>(),
        vec![None, Some("step:A".to_string()), None],
        "le nom vide mesuré (restate 1.8.1) est l'absence de nom"
    );
}

// ---------------------------------------------------------------------------
// Résolution et rejet d'awakeables par l'ingress (issue #26, amendement du 2026-11-14)
//
// Formes : `POST {ingress_url}/restate/awakeables/{id}/resolve` (`content-type:
// application/json`, corps = valeur JSON nue) et `POST …/reject` (`content-type:
// text/plain`, message nu en corps) — formes documentées par `restate-sdk` 0.12.1 et
// confirmées mesurées contre `restate-server` **1.8.1** par les tests `#[ignore]` de
// [`../../tests/workflow_restate.rs`] (rapport de tâche #26).
// ---------------------------------------------------------------------------

/// Scenario « un identifiant d'awakeable mal formé n'atteint jamais le réseau » : la grammaire
/// stricte (`prom_1` + base64url `[A-Za-z0-9_-]` non vide) refuse préfixe absent, queue vide,
/// espaces, injection et accents — `InvalidConfig` (`MRD-WORKFLOW-007`) et **zéro requête**,
/// sur `resolve_awakeable` comme sur `reject_awakeable` (l'identifiant entre nu dans un
/// chemin d'URL, aucun texte libre n'y passe).
#[tokio::test]
async fn identifiant_awakeable_mal_formé_sans_requête() {
    let injectés = [
        "awake_1abc",                // préfixe `prom_1` absent
        "prom_1",                    // préfixe seul, base64url vide
        "prom_1 a",                  // espace dans le chemin
        "prom_1'; DELETE FROM x;--", // injection
        "prom_1é",                   // hors base64url
        "",                          // vide
    ];
    let http = test_http();
    for id in injectés {
        let stub = StubServer::spawn(204, String::new());
        let Err(err) = resolve_awakeable(&stub.config(), &http, id, &serde_json::json!({"ok": 1})).await
        else {
            panic!("l'identifiant {id:?} devait être refusé avant requête (resolve)");
        };
        assert!(
            matches!(err, WorkflowError::InvalidConfig(_)),
            "variante attendue InvalidConfig : {err:?}"
        );
        assert!(
            err.to_string()
                .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
            "rendu inattendu : {err}"
        );
        assert!(stub.requests().is_empty(), "aucune requête resolve pour {id:?}");

        let stub = StubServer::spawn(204, String::new());
        let Err(err) = reject_awakeable(&stub.config(), &http, id, "refus").await else {
            panic!("l'identifiant {id:?} devait être refusé avant requête (reject)");
        };
        assert!(
            matches!(err, WorkflowError::InvalidConfig(_)),
            "variante attendue InvalidConfig : {err:?}"
        );
        assert!(stub.requests().is_empty(), "aucune requête reject pour {id:?}");
    }
}

/// Scenario « `resolve_awakeable` poste la valeur en JSON » : `POST
/// /restate/awakeables/{id}/resolve`, `content-type: application/json`, corps = la valeur nue
/// compacte ; tout `2xx` (le stub pose `204`, statut nominal confirmé en live) rend `Ok(())`.
#[tokio::test]
async fn resolve_awakeable_poste_valeur_json() {
    let stub = StubServer::spawn(204, String::new());
    resolve_awakeable(
        &stub.config(),
        &test_http(),
        "prom_1PePOqp",
        &serde_json::json!({"ok": 42}),
    )
    .await
    .expect("le 204 mesuré devait rendre Ok(())");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1);
    let request = requests.first().expect("une requête capturée");
    assert_eq!(request.method, "POST");
    assert_eq!(request.uri, "/restate/awakeables/prom_1PePOqp/resolve");
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(
        String::from_utf8_lossy(&request.body),
        "{\"ok\":42}",
        "le corps est la valeur JSON nue, compacte"
    );
}

/// Scenario « `reject_awakeable` poste le message en texte brut » : `POST
/// /restate/awakeables/{id}/reject`, `content-type: text/plain`, corps = le message verbatim
/// (forme mesurée : le texte du rejet transite nu jusqu'au step en attente).
#[tokio::test]
async fn reject_awakeable_poste_message_texte_brut() {
    let stub = StubServer::spawn(204, String::new());
    reject_awakeable(&stub.config(), &test_http(), "prom_1PePOqp", "refus externe")
        .await
        .expect("le 204 mesuré devait rendre Ok(())");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1);
    let request = requests.first().expect("une requête capturée");
    assert_eq!(request.method, "POST");
    assert_eq!(request.uri, "/restate/awakeables/prom_1PePOqp/reject");
    assert_eq!(request.header("content-type"), Some("text/plain"));
    assert_eq!(
        String::from_utf8_lossy(&request.body),
        "refus externe",
        "le message voyage nu dans le corps"
    );
}

/// Erreurs : statut hors `2xx` de l'ingress → `RestateRejected` (`MRD-WORKFLOW-002`) corps
/// verbatim, variante existante (aucune nouveauté, ./error.sdd) ; un port refusant →
/// `RestateUnreachable` (`MRD-WORKFLOW-001`) par `classify_transport_error`.
#[tokio::test]
async fn resolve_awakeable_erreurs_taxonomie_existante() {
    let stub = StubServer::spawn(404, "{\"message\":\"awakeable not found\"}".to_string());
    let Err(err) = resolve_awakeable(
        &stub.config(),
        &test_http(),
        "prom_1inconnu",
        &serde_json::json!(null),
    )
    .await
    else {
        panic!("le 404 devait rendre RestateRejected");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 404);
    assert_eq!(body, "{\"message\":\"awakeable not found\"}");

    let config = WorkflowConfig {
        admin_url: "http://127.0.0.1:80".to_string(),
        ingress_url: format!("http://127.0.0.1:{}", closed_port()),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = reject_awakeable(&config, &test_http(), "prom_1abc", "x").await else {
        panic!("un port refusant devait rendre RestateUnreachable");
    };
    assert!(
        matches!(err, WorkflowError::RestateUnreachable(_)),
        "variante attendue RestateUnreachable : {err:?}"
    );
}

/// `Must` : la config est validée avant la moindre requête — `ingress_url` vide →
/// `InvalidConfig` nommant le champ, zéro octet envoyé (mêmes motifs que
/// `register_deployment_url_admin_vide_refusee_sans_appel_reseau`).
#[tokio::test]
async fn resolve_awakeable_config_invalide_sans_requête() {
    let stub = StubServer::spawn(204, String::new());
    let config = WorkflowConfig {
        admin_url: stub.url(),
        ingress_url: String::new(),
        deployment_url: DEPLOYMENT_URL.to_string(),
    };
    let Err(err) = resolve_awakeable(&config, &test_http(), "prom_1abc", &serde_json::json!({})).await else {
        panic!("un ingress_url vide devait rendre Err(InvalidConfig)");
    };
    assert!(
        matches!(err, WorkflowError::InvalidConfig(_)),
        "variante attendue InvalidConfig : {err:?}"
    );
    assert!(err.to_string().contains("ingress_url"), "{err}");
    assert!(stub.requests().is_empty(), "aucune requête");
}

/// `Must` : un `2xx` sans le tableau `rows` attendu est une forme d'administration
/// inattendue — une erreur typée, jamais un résultat vide qui la confondrait avec « aucune
/// invocation » (variante existante la plus proche : `RestateRejected`, statut observé et
/// corps verbatim — la variante `Transport` citée par l'amendement n'existe pas dans
/// ./error.rs, arbitré « réutilisation »).
#[tokio::test]
async fn réponse_admin_sans_rows_est_une_erreur() {
    let stub = StubServer::spawn(200, "{\"trousers\":\"on fire\"}".to_string());
    let Err(err) = invocation_statuses(&stub.config(), &test_http(), &["inv_a1".to_string()]).await else {
        panic!("un 200 sans `rows` devait rendre une erreur, jamais un Vec");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 200);
    assert!(body.contains("trousers"), "corps verbatim : {body}");
}

/// Scenario « le corps d'erreur Restate est tronqué avant stockage » (audit-5d) : un ingress
/// factice répond `500` avec un corps de 100 Kio → `RestateRejected { body }` porte au plus
/// 4 096 octets. La troncature est **avant stockage** dans la variante (amendement audit
/// 2026-12-21, ./client.sdd `RESTATE_ERROR_BODY_BYTES`), pas seulement au rendu `Display`
/// (./error.sdd garde sa troncature d'affichage à 1 KiB, indépendante).
#[tokio::test]
async fn corps_erreur_restate_tronque_avant_stockage() {
    let stub = StubServer::spawn(500, "x".repeat(100_000));
    let Err(err) = trigger_run(
        &stub.config(),
        &test_http(),
        &dag_fixture(),
        &serde_json::Map::new(),
        None,
    )
    .await
    else {
        panic!("le 500 avec corps d'erreur devait rendre un Err");
    };
    let WorkflowError::RestateRejected { status, body } = err else {
        panic!("variante attendue RestateRejected : {err:?}");
    };
    assert_eq!(status, 500, "statut observé");
    assert!(
        body.len() <= 4_096,
        "le corps stocké porte au plus 4 096 octets (tronqué avant stockage) : {}",
        body.len()
    );
}

/// Scenario « un corps de succès Restate trop gros est refusé (audit-5d) » : un ingress
/// factice répond `200` avec un corps de 9 Mio (au-delà de `RESTATE_MAX_BODY_BYTES`,
/// 8 Mio) → `WorkflowError::ResponseTooLarge` (`MRD-WORKFLOW-010`, ./error.sdd, message
/// fixe sans contenu de la réponse), jamais un `RunHandle` décodé d'un corps non borné.
#[tokio::test]
async fn corps_succes_restate_trop_gros_refuse() {
    let neuf_mio = 9 * 1024 * 1024;
    assert!(
        neuf_mio > 8_388_608,
        "le corps de test (9 Mio) dépasse le plafond contractuel de 8 Mio"
    );
    let stub = StubServer::spawn(200, "x".repeat(neuf_mio));
    let Err(err) = trigger_run(
        &stub.config(),
        &test_http(),
        &dag_fixture(),
        &serde_json::Map::new(),
        None,
    )
    .await
    else {
        panic!("un corps de succès de 9 Mio devait rendre un Err");
    };
    assert!(
        matches!(err, WorkflowError::ResponseTooLarge),
        "variante attendue ResponseTooLarge : {err:?}"
    );
    assert_eq!(
        err.to_string(),
        "MRD-WORKFLOW-010: restate response too large",
        "message fixe, aucun contenu de la réponse (./error.sdd)"
    );
}
