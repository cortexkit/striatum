//! Requests and catalog refreshes while Model Catalog's trust record changes,
//! driven through the frame handler and the production refresh loop.

use super::first_release_pending_tests::{
    account_request, prepare_pick, release_models, select_request, KEY, PROVIDER, RUNNER,
};
use super::*;
use crate::catalog_trust::{
    tests::{sample, verified, RECOVERED, RESTORED, UPGRADED, VERIFIED},
    CatalogTrust,
};
use crate::fusiform_catalog::catalog_refresh_loop;
use std::collections::HashMap;
use std::time::Duration;
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

mod refresh_tests;
mod request_tests;

const OLDER_STATUS: &[u8] =
    include_bytes!("../../../fixtures/catalog-status-first-release-pending.json");

fn install_trust(harness: &Harness) -> Arc<CatalogTrust> {
    let data = harness.dir.join("data/cortexkit");
    let trust = CatalogTrust::in_test_folder(&data);
    harness.credentials().lock().unwrap().catalog_trust = trust.clone();
    trust
}

fn older_status() -> Vec<u8> {
    let case: Value = serde_json::from_slice(OLDER_STATUS).unwrap();
    serde_json::to_vec(&case["response"]).unwrap()
}

/// What the fake Model Catalog serves. Parts default to `id`.
#[derive(Default)]
struct Served {
    id: Option<String>,
    /// Another id for one reply, by call name.
    parts: HashMap<&'static str, Option<String>>,
    /// Whole replies, by call name.
    raw: HashMap<&'static str, (FrameType, Vec<u8>)>,
    models: Value,
    calls: Vec<&'static str>,
    closed: usize,
    hold: Option<(&'static str, Arc<Semaphore>, Arc<Semaphore>)>,
}

const VERSION: i64 = 123;

impl Served {
    fn answer(&mut self, name: &'static str) -> (FrameType, Vec<u8>) {
        if let Some(raw) = self.raw.get(name) {
            return raw.clone();
        }
        let id = self.parts.get(name).unwrap_or(&self.id).clone();
        let mut body = match name {
            "status" => {
                let mut status = json!({"catalog_version":VERSION});
                if let Some(id) = &self.id {
                    status["trust"] =
                        serde_json::from_slice(&verified(id, 1_797_886_658_449)).unwrap();
                }
                status
            }
            "page 1" | "page 2" => {
                let (key, row) = self
                    .models
                    .as_object()
                    .unwrap()
                    .iter()
                    .nth(usize::from(name == "page 2"))
                    .unwrap();
                let mut page = json!({"source":"models.dev","catalog_version":VERSION,
                    "resolved_at_ms":1000,"models":{key:row},
                    "quality_scores":{"graded_by":"operator","graded_at_ms":1000}});
                if name == "page 1" {
                    page["next_page_token"] = json!("2");
                }
                page
            }
            "plane" => {
                json!({"plane":{"provider_id":PROVIDER,"auth_method":"apikey","kind":"metered"},
                "models":self.models})
            }
            "grades" => json!({"grades":[]}),
            "prices" => json!({"prices":[{"provider_id":PROVIDER,"tier":"plus",
                "price":{"currency":"USD","exponent":2,"minor_units":2000,"period":"month"}}]}),
            _ => unreachable!(),
        };
        if let (Some(id), true) = (id, name != "status") {
            body["trust_id"] = json!(id);
        }
        (
            FrameType::Response,
            serde_json::to_vec(&json!({"result":body})).unwrap(),
        )
    }
}

struct Producer {
    served: Arc<Mutex<Served>>,
    path: PathBuf,
    task: JoinHandle<()>,
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Producer {
    /// Listen as the daemon in front of Model Catalog, and give the harness the
    /// connection file for it.
    async fn start(harness: &Harness, id: Option<&str>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = harness.dir.join("catalog-connection.json");
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":vec![7_u8;32],"daemon_id":vec![0_u8;16],"pid":std::process::id(),"daemon_ver":"0.40.0"
        })).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        harness.credentials().lock().unwrap().connection_file_path = Some(path.clone());
        let served = Arc::new(Mutex::new(Served {
            id: id.map(str::to_owned),
            models: release_models(),
            ..Default::default()
        }));
        let shared = served.clone();
        let task = tokio::spawn(async move {
            let mut peers = tokio::task::JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                peers.spawn(serve(stream, shared.clone()));
            }
        });
        Self { served, path, task }
    }

    fn set(&self, change: impl FnOnce(&mut Served)) {
        change(&mut self.served.lock().unwrap());
    }

    fn count(&self, name: &str) -> usize {
        let served = self.served.lock().unwrap();
        served.calls.iter().filter(|call| **call == name).count()
    }

    fn run_loop(&self, harness: &Harness) -> Loop {
        self.run_loop_with_supply(harness, Default::default())
    }

    fn run_loop_with_supply(
        &self,
        harness: &Harness,
        wake: crate::preferences_changed::Wake,
    ) -> Loop {
        let config = harness.config_path_for_test();
        Loop(tokio::spawn(catalog_refresh_loop(
            self.path.clone(),
            harness.store().clone(),
            harness.catalog_health.clone(),
            config,
            harness.credentials(),
            wake,
        )))
    }
}

struct Loop(JoinHandle<()>);

impl Drop for Loop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn serve(mut stream: TcpStream, served: Arc<Mutex<Served>>) {
    if authenticate_server(
        &mut stream,
        &[7; 32],
        &[0; 16],
        "0.40.0",
        Duration::from_secs(2),
    )
    .await
    .is_err()
    {
        return;
    }
    while let Ok(Some(call)) = crate::test_daemon::read_application_frame(&mut stream).await {
        if call.header.ty == FrameType::Goodbye {
            served.lock().unwrap().closed += 1;
            return;
        }
        let request: Value = serde_json::from_slice(&call.body).unwrap();
        let arguments = &request["arguments"];
        let name = match request["name"].as_str() {
            Some("catalog.status") => "status",
            Some("catalog.get") if arguments["page_token"] == "2" => "page 2",
            Some("catalog.get") if arguments["paged"] == true => "page 1",
            Some("catalog.get") => "plane",
            Some("quality.grades") => "grades",
            Some("plan.prices") => "prices",
            _ => {
                let (ty, body) = if request["target"]["module_id"] == "fusiform" {
                    (
                        FrameType::Response,
                        json!({"op":"route.open","route_channel":7,"route_epoch":3}),
                    )
                } else {
                    (FrameType::Error, json!({"code":"target_unavailable"}))
                };
                send(&mut stream, &call, ty, serde_json::to_vec(&body).unwrap()).await;
                continue;
            }
        };
        let (answer, hold) = {
            let mut served = served.lock().unwrap();
            served.calls.push(name);
            let hold = served
                .hold
                .as_ref()
                .filter(|(held, ..)| *held == name)
                .map(|(_, reached, release)| (reached.clone(), release.clone()));
            (served.answer(name), hold)
        };
        if let Some((reached, release)) = hold {
            reached.add_permits(1);
            release.acquire().await.unwrap().forget();
        }
        send(&mut stream, &call, answer.0, answer.1).await;
    }
}

async fn send(stream: &mut TcpStream, call: &Frame, ty: FrameType, body: Vec<u8>) {
    let frame = Frame::build(
        ty,
        crate::control_flags(),
        call.header.channel,
        call.header.epoch,
        call.header.corr,
        body,
    )
    .unwrap();
    let _ = write_frame(stream, &frame).await;
}

async fn eventually(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn ids(harness: &Harness) -> Vec<Option<String>> {
    let credentials = harness.credentials();
    let guard = credentials.lock().unwrap();
    guard.loaded_trust().0
}

/// The model list, login-page rates and plan prices are all loaded under `id`.
fn all_loaded(harness: &Harness, id: &str) -> bool {
    ids(harness) == vec![Some(id.to_owned()); 3]
}

/// Restart: new in-process state over the same store and data folder.
fn restart(harness: &Harness) -> Arc<CatalogTrust> {
    prepare_pick(harness);
    let trust = install_trust(harness);
    harness
        .credentials()
        .lock()
        .unwrap()
        .restore_catalog_cursor(harness.store())
        .unwrap();
    trust
}

fn admission(id: &str) -> Value {
    let mut request = account_request();
    request["admission_id"] = json!(id);
    request["conversation_key"] = json!(id);
    request
}

async fn select(harness: &Arc<Harness>) -> (FrameType, Value) {
    let caller = harness.bind(reserved("release-owner"), None).await;
    caller.call("route.select", &select_request()).await
}

async fn admit(harness: &Arc<Harness>, id: &str) -> (FrameType, Value) {
    let runner = harness.bind(reserved(RUNNER), None).await;
    runner.call("route.account_for", &admission(id)).await
}

fn assert_withdrawn(reply: &(FrameType, Value), state: &str, has_cause: bool) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    let before = if has_cause {
        let expected = if state == "withdrawn" {
            ("catalog_withdrawn", "wait")
        } else {
            ("catalog_unreadable", "defect")
        };
        paired_catalog(&reply.1, expected)
    } else {
        reply.1.clone()
    };
    // The whole body, so that no price or estimate can hide beside the code.
    assert_eq!(
        before,
        json!({"code":"catalog_withdrawn",
            "message":"The model list on this computer is no longer trusted, so routing chose nothing. New requests work again when Model Catalog has a verified list.",
            "detail":{"state":state}})
    );
}

fn assert_not_ready(reply: &(FrameType, Value), expected: Option<(&str, &str)>) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "routing_not_ready", "{}", reply.1);
    let before = expected.map_or_else(
        || reply.1.clone(),
        |expected| paired_catalog(&reply.1, expected),
    );
    assert_eq!(
        before["detail"],
        json!({"retryable":true,"retry_after_ms":1000})
    );
}

fn paired_catalog(reply: &Value, (code, group): (&str, &str)) -> Value {
    use crate::causes::common::tests::{entry, paired};
    paired(code, reply.clone(), json!([entry(code, group)]), false)
}

/// The same for an operation of [`Ready::choose`]. A runner's account question
/// gets the code that it gets for every other passing cause.
fn assert_choice_not_ready(op: &str, reply: &(FrameType, Value), cause: &str) {
    let expected = match cause {
        "catalog_changed" => ("catalog_reloading", "wait"),
        "first_catalog_pending" => ("catalog_not_confirmed", "wait"),
        "catalog_unchecked" => ("catalog_unreachable", "connection"),
        _ => panic!("unexpected catalog cause {cause}"),
    };
    if !op.starts_with("route.account_for") {
        return assert_not_ready(reply, (op == "route.select").then_some(expected));
    }
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    let before = if op == "route.account_for" {
        paired_catalog(&reply.1, expected)
    } else {
        assert!(reply.1["detail"].get("causes").is_none());
        reply.1.clone()
    };
    assert_eq!(
        before["code"], "account_selection_unavailable",
        "{}",
        reply.1
    );
    assert_eq!(before["detail"]["cause"], cause, "{}", reply.1);
    assert_eq!(before["detail"]["retry_after_s"], 3, "{}", reply.1);
}
