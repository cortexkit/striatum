use super::*;
use crate::fusiform_catalog::catalog_refresh_loop;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::time::Duration;
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{advance, Instant};

const STATUS: &[u8] = include_bytes!("../../../fixtures/catalog-status-first-release-pending.json");
pub(super) const PROVIDER: &str = "release-vendor";
const MODEL: &str = "first-model";
pub(super) const KEY: &str = "release-vendor/first-model";
pub(super) const RUNNER: &str = "release-runner";
const VERSION: i64 = 123;

#[derive(serde::Deserialize)]
struct StatusCase<'a> {
    request: Value,
    #[serde(borrow)]
    response: &'a RawValue,
}

pub(super) fn release_models() -> Value {
    json!({
        KEY: {
            "existence":"present", "limit.context":32000, "limit.output":4096,
            "model.type":"chat", "capability.tool_call":true, "wire.api":"openai.chat_completions",
            "wire.family":"openai.chat_completions",
            "quality.elo":1300, "quality.eq":1350,
            "rate.input":{"state":"priced","currency":"USD","units":2,"exponent":0},
            "rate.output":{"state":"priced","currency":"USD","units":5,"exponent":0}
        },
        "release-vendor/second-model": {
            "existence":"present", "model.type":"chat", "limit.context":16000,
            "quality.elo":1100, "quality.eq":1150
        }
    })
}

fn unavailable() -> (FrameType, Value) {
    (
        FrameType::Error,
        json!({"code":"unavailable", "message":"first catalog release pending", "retryable":true}),
    )
}

async fn reply(stream: &mut TcpStream, call: &Frame, kind: FrameType, body: Vec<u8>) {
    let frame = Frame::build(
        kind,
        crate::control_flags(),
        call.header.channel,
        call.header.epoch,
        call.header.corr,
        body,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

#[derive(Clone, Copy)]
struct PeerSchedule {
    start: Instant,
    release_at: Duration,
    serve_empty_version_zero: bool,
    delay_grades: bool,
}

type Calls = Vec<(&'static str, Duration)>;

impl PeerSchedule {
    async fn serve(self, mut stream: TcpStream) -> Calls {
        authenticate_server(
            &mut stream,
            &[7; 32],
            &[0; 16],
            "0.40.0",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let mut calls = Vec::new();
        while let Some(call) = crate::test_daemon::read_application_frame(&mut stream)
            .await
            .unwrap()
        {
            if call.header.ty == FrameType::Goodbye {
                break;
            }
            let request: Value = serde_json::from_slice(&call.body).unwrap();
            let elapsed = self.start.elapsed();
            let released = elapsed >= self.release_at;
            let arguments = &request["arguments"];
            let (method, (kind, body)) = match request["name"].as_str() {
                Some("catalog.status") => {
                    assert_eq!(*arguments, json!({"polls":1}));
                    calls.push(("status", elapsed));
                    let case: StatusCase<'_> = serde_json::from_slice(STATUS).unwrap();
                    let body = if released {
                        let mut status: Value = serde_json::from_str(case.response.get()).unwrap();
                        status["catalog_version"] = json!(VERSION);
                        status["rates_version"] = json!(VERSION);
                        json!({"result":status}).to_string()
                    } else {
                        format!(r#"{{"result":{}}}"#, case.response.get())
                    };
                    reply(&mut stream, &call, FrameType::Response, body.into_bytes()).await;
                    continue;
                }
                Some("catalog.get") if arguments["paged"] == true => {
                    assert_eq!(*arguments, json!({"include_retired":true,"paged":true}));
                    let body = if released {
                        (
                            FrameType::Response,
                            json!({"source":"models.dev","catalog_version":VERSION,"resolved_at_ms":1000,
                            "quality_scores":{"graded_by":"operator","graded_at_ms":1000},
                            "models":release_models()}),
                        )
                    } else if self.serve_empty_version_zero {
                        (
                            FrameType::Response,
                            json!({"source":"models.dev","catalog_version":0,"resolved_at_ms":0,"models":{}}),
                        )
                    } else {
                        unavailable()
                    };
                    ("get", body)
                }
                Some("catalog.get") => {
                    assert_eq!(
                        *arguments,
                        json!({"include_retired":true,"provider_id":PROVIDER,"auth_method":"apikey"})
                    );
                    let body = if released {
                        let mut models = release_models();
                        models[KEY]["rate.output"]["units"] = json!(7);
                        (
                            FrameType::Response,
                            json!({
                                "plane":{"provider_id":PROVIDER,"auth_method":"apikey","kind":"metered"},
                                "models":models
                            }),
                        )
                    } else {
                        assert!(self.serve_empty_version_zero);
                        (FrameType::Error, json!({"code":"no_coverage"}))
                    };
                    ("plane", body)
                }
                Some("quality.grades") => {
                    assert_eq!(*arguments, json!({"prefix":"local:"}));
                    let body = if !self.serve_empty_version_zero
                        && (!released
                            || self.delay_grades
                                && elapsed < self.release_at + Duration::from_secs(10))
                    {
                        unavailable()
                    } else {
                        (
                            FrameType::Response,
                            json!({"grades":[{
                                "model":format!("local:{KEY}"), "kind":"transcription",
                                "grade":63.0,"graded_by":"operator"
                            }]}),
                        )
                    };
                    ("grades", body)
                }
                Some("plan.prices") => {
                    assert_eq!(*arguments, json!({}));
                    let body = if released {
                        (
                            FrameType::Response,
                            json!({"prices":[{"provider_id":PROVIDER,"tier":"plus",
                                "price":{"currency":"USD","exponent":2,"minor_units":2000,"period":"month"}}]}),
                        )
                    } else {
                        unavailable()
                    };
                    ("prices", body)
                }
                _ if request["op"] == "route.open" => {
                    if request["target"]["module_id"] == "astrocyte" {
                        reply(
                            &mut stream,
                            &call,
                            FrameType::Error,
                            br#"{"code":"target_unavailable"}"#.to_vec(),
                        )
                        .await;
                        continue;
                    }
                    assert_eq!(
                        request["target"],
                        json!({"kind":"tool_provider","module_id":"fusiform"})
                    );
                    assert_eq!(request["identity"].get("project_root"), None, "{request}");
                    reply(
                        &mut stream,
                        &call,
                        FrameType::Response,
                        br#"{"op":"route.open","route_channel":7,"route_epoch":3}"#.to_vec(),
                    )
                    .await;
                    continue;
                }
                _ if request["op"] == "route.close" => break,
                _ => panic!("unexpected Fusiform peer request: {request}"),
            };
            calls.push((method, elapsed));
            let bytes = if kind == FrameType::Error {
                body
            } else {
                json!({"result":body})
            };
            reply(
                &mut stream,
                &call,
                kind,
                serde_json::to_vec(&bytes).unwrap(),
            )
            .await;
        }
        calls
    }
}

struct Peer {
    loop_task: JoinHandle<()>,
    daemon: JoinHandle<()>,
    sessions: tokio::sync::mpsc::UnboundedReceiver<Calls>,
    path: PathBuf,
}

impl Peer {
    async fn start(harness: &Harness, schedule: PeerSchedule) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = harness.dir.join("connection.json");
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":vec![7_u8;32],"daemon_id":vec![0_u8;16],"pid":std::process::id(),"daemon_ver":"0.40.0"
        })).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let (send, sessions) = tokio::sync::mpsc::unbounded_channel();
        let daemon = tokio::spawn(async move {
            let mut peers = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        peers.spawn(schedule.serve(stream));
                    }
                    done = peers.join_next(), if !peers.is_empty() => {
                        let calls = done.unwrap().unwrap();
                        if !calls.is_empty() {
                            send.send(calls).unwrap();
                        }
                    }
                }
            }
        });
        let config = harness.config_path_for_test();
        let ladder = crate::winner_ladder::LadderSources::live(&config, &config);
        let credentials = harness.credentials();
        // The vault listing is already in place, and loading it woke the
        // catalog loop's non-forcing channel. Measure the timer without a
        // concurrent listing change or Fusiform publication waking the loop.
        let wake = credentials.lock().unwrap().catalog_rebind_wake.clone();
        tokio::time::timeout(Duration::ZERO, wake.notified())
            .await
            .unwrap();
        let loop_task = tokio::spawn(catalog_refresh_loop(
            path.clone(),
            harness.store().clone(),
            harness.catalog_health.clone(),
            config,
            ladder,
            credentials,
            Default::default(),
        ));
        Self {
            loop_task,
            daemon,
            sessions,
            path,
        }
    }

    async fn expect(&mut self, time: u64, methods: &[&str]) {
        // A socket close marks the end of the production cycle.
        let stage = format!("cycle {methods:?} at {time}s");
        let calls = with_wall_watchdog(&stage, self.sessions.recv())
            .await
            .unwrap();
        assert_eq!(
            calls,
            methods
                .iter()
                .map(|method| (*method, Duration::from_secs(time)))
                .collect::<Vec<_>>()
        );
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.loop_task.abort();
        self.daemon.abort();
    }
}

fn hold_clock() -> (std::sync::mpsc::Sender<()>, JoinHandle<()>) {
    // A Tokio blocking task prevents auto-advance while the loopback socket or
    // SQLite worker is between polls. Only the test advances elapsed time.
    let (release, hold) = std::sync::mpsc::channel();
    let task = tokio::task::spawn_blocking(move || {
        let _ = hold.recv();
    });
    (release, task)
}

pub(super) fn prepare_pick(harness: &Harness) {
    harness.set_credentials(BrocaCredentials::default());
    harness.edit_config(|cfg| {
        cfg["runners"] = json!([{"module":RUNNER,"routes":[KEY]}]);
        cfg["consumers"] = json!({"release-pick":{"owner":"release-owner"}});
        cfg["catalog"] = json!({"poll_ms":600000});
        cfg["providers"][PROVIDER] = json!({"pin_only":false});
    });
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    publish_fixture_providers(&mut credentials, RUNNER, &[PROVIDER], true);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "release-vault-view".into(),
            credentials: vec![ListedCredential {
                id: "release-key".into(),
                account_id: Some("release-account".into()),
                credential_type: "apikey".into(),
                auth_method: Some("apikey".into()),
                provider_ids: vec![PROVIDER.into()],
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                ..Default::default()
            }],
            ..Default::default()
        },
        crate::now_ms(),
    );
}

fn assert_release_installed(harness: &Harness) {
    let store = harness.store();
    let cursor = store.fusiform_catalog_cursor().unwrap().unwrap();
    assert_eq!(
        (cursor.catalog_version, cursor.resolved_at_ms),
        (VERSION, 1000)
    );
    let fact = store.get_fact_by_route_key(KEY).unwrap().unwrap();
    assert_eq!(fact.cost_per_m_tok_out, Some(5.0));
    assert_eq!(fact.context_window, Some(32000.0));
    assert!(store
        .get_fact_by_route_key("release-vendor/second-model")
        .unwrap()
        .is_some());
    let grades = store.operator_quality().unwrap();
    assert_eq!(grades.get(KEY).unwrap().elo, 1300.0);
    assert_eq!(
        grades.get("release-vendor/second-model").unwrap().eq,
        1150.0
    );
    let shared = harness.credentials();
    let credentials = shared.lock().unwrap();
    assert_eq!(
        credentials.catalog_snapshot.as_ref().unwrap().version(),
        VERSION
    );
    let serving = crate::broca_credentials::ServingMethod {
        auth_method: Some("apikey".into()),
        reason: "fixture key".into(),
    };
    assert_eq!(
        credentials
            .billing_catalog
            .for_route(KEY, &serving, false)
            .rate("rate.output"),
        Some(7.0)
    );
    let health = harness
        .catalog_health
        .lock()
        .unwrap()
        .snapshot(crate::now_ms());
    assert_eq!(health["reach"], "reached");
    assert!(health["lastError"].is_null(), "{health}");
}

async fn refresh_prices(harness: &Harness, path: &std::path::Path) -> Value {
    let state = Default::default();
    let credentials = harness.credentials();
    crate::subscription_economics::refresh(path, &state, None, &credentials).await;
    let prices = credentials.lock().unwrap().plan_prices.clone();
    prices
}

async fn with_wall_watchdog<T>(stage: &str, work: impl std::future::Future<Output = T>) -> T {
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let (timed_out, deadline) = tokio::sync::oneshot::channel();
    // A real-time watchdog cannot accidentally advance the paused clock.
    std::thread::spawn(move || {
        if matches!(
            wait.recv_timeout(Duration::from_secs(8)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            let _ = timed_out.send(());
        }
    });
    let result = tokio::select! {
        result = work => result,
        _ = deadline => panic!("timed out waiting for {stage}"),
    };
    drop(done);
    result
}

pub(super) fn select_request() -> Value {
    json!({"consumer":"release-pick", "requirements":{"iq":0}})
}

#[tokio::test]
async fn first_release_pending_selection_refuses_with_retry_hint() {
    let harness = Harness::new("catalog-first-release-select");
    prepare_pick(&harness);
    let mut peer = Peer::start(
        &harness,
        PeerSchedule {
            start: Instant::now(),
            release_at: Duration::from_secs(89),
            serve_empty_version_zero: false,
            delay_grades: false,
        },
    )
    .await;
    let calls = with_wall_watchdog("first catalog refusal", peer.sessions.recv())
        .await
        .unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "get");
    // The blocking selection handler waits on a Tokio deadline. Use real time
    // for that deadline; a blocking task prevents Tokio from auto-advancing.
    let caller = harness.bind(reserved("release-owner"), None).await;
    let (kind, answer) = with_wall_watchdog(
        "cold selection",
        caller.call("route.select", &select_request()),
    )
    .await;
    assert_eq!(kind, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "routing_not_ready", "{answer}");
    assert_eq!(
        answer["detail"],
        json!({"retryable":true,"retry_after_ms":1000})
    );
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_retries_and_picks_on_the_first_good_cycle() {
    let harness = Harness::new("catalog-first-release-pending");
    prepare_pick(&harness);
    assert!(harness.store().get_facts().unwrap().is_empty());
    assert!(harness.store().operator_quality().unwrap().is_empty());
    assert!(harness.store().fusiform_catalog_cursor().unwrap().is_none());

    let (_release_clock, _clock_task) = hold_clock();
    let start = Instant::now();
    let release_at = Duration::from_secs(89);
    let mut peer = Peer::start(
        &harness,
        PeerSchedule {
            start,
            release_at,
            serve_empty_version_zero: false,
            delay_grades: true,
        },
    )
    .await;
    peer.expect(0, &["get"]).await;
    let health = harness
        .catalog_health
        .lock()
        .unwrap()
        .snapshot(crate::now_ms());
    assert_eq!(health["reach"], "never-reached");
    assert!(health["lastError"]
        .as_str()
        .unwrap()
        .starts_with("unavailable:"));
    assert_eq!(
        with_wall_watchdog(
            "cold plan-price refresh",
            refresh_prices(&harness, &peer.path)
        )
        .await,
        Value::Null
    );

    peer.expect(0, &["prices"]).await;

    for secs in (3..=87).step_by(3) {
        advance(Duration::from_secs(secs) - start.elapsed()).await;
        peer.expect(secs, &["get"]).await;
    }
    assert!(harness.store().fusiform_catalog_cursor().unwrap().is_none());
    advance(release_at - start.elapsed()).await;
    assert!(harness.store().get_facts().unwrap().is_empty());
    advance(Duration::from_secs(1)).await;
    peer.expect(90, &["get", "grades", "plane"]).await;
    assert_release_installed(&harness);
    let caller = harness.bind(reserved("release-owner"), None).await;
    let (kind, answer) = with_wall_watchdog(
        "selection after release",
        caller.call("route.select", &select_request()),
    )
    .await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["route"]["provider"], PROVIDER, "{answer}");
    assert_eq!(answer["result"]["route"]["model"], MODEL, "{answer}");
    assert_eq!(start.elapsed() - release_at, Duration::from_secs(1));

    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, answer) = with_wall_watchdog(
        "account admission after release",
        runner.call("route.account_for", &account_request()),
    )
    .await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert_eq!(
        answer["result"]["account"]["credential_id"], "release-key",
        "{answer}"
    );
    assert_eq!(start.elapsed() - release_at, Duration::from_secs(1));

    let prices = with_wall_watchdog(
        "plan-price refresh after release",
        refresh_prices(&harness, &peer.path),
    )
    .await;
    assert_eq!(prices["prices"][0]["tier"], "plus");
    peer.expect(90, &["prices"]).await;
    advance(Duration::from_secs(30)).await;
    peer.expect(120, &["status", "grades"]).await;
    let credentials = harness.credentials();
    let guard = credentials.lock().unwrap();
    assert_eq!(
        guard
            .catalog_snapshot
            .as_ref()
            .unwrap()
            .local_media_grade("transcribe", KEY),
        Some(63.0)
    );
}

pub(super) fn account_request() -> Value {
    json!({"provider":PROVIDER,"model":MODEL,"service_tier":"standard",
        "conversation_key":"release-test","admission_id":"release-test"})
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_account_admission_is_retryable_with_a_loaded_listing() {
    let harness = Harness::new("catalog-first-release-account");
    prepare_pick(&harness);
    let (_release_clock, _clock_task) = hold_clock();
    let mut peer = Peer::start(
        &harness,
        PeerSchedule {
            start: Instant::now(),
            release_at: Duration::from_secs(3),
            serve_empty_version_zero: false,
            delay_grades: false,
        },
    )
    .await;
    peer.expect(0, &["get"]).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = account_request();
    let (kind, answer) = runner.call("route.account_for", &request).await;
    assert_eq!(
        kind,
        FrameType::Error,
        "first-release account admission: {answer}"
    );
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert_eq!(answer["detail"]["retry_after_s"], 3, "{answer}");
    advance(Duration::from_secs(3)).await;
    peer.expect(3, &["get", "grades", "plane"]).await;
    let (kind, answer) = runner.call("route.account_for", &request).await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert_eq!(
        answer["result"]["account"]["credential_id"], "release-key",
        "{answer}"
    );
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_status_zero_leaves_cursor_eligible_for_first_release() {
    let case: StatusCase<'_> = serde_json::from_slice(STATUS).unwrap();
    assert_eq!(
        case.request,
        json!({"name":"catalog.status","arguments":{"polls":0}})
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(STATUS)),
        "ad1b5755148c7b3476b08b7f51994a41e270212989f56609ad9d394f2ee5d5fd"
    );

    let harness = Harness::new("catalog-first-release-status");
    prepare_pick(&harness);
    let (_release_clock, _clock_task) = hold_clock();
    let mut peer = Peer::start(
        &harness,
        PeerSchedule {
            start: Instant::now(),
            release_at: Duration::from_secs(601),
            serve_empty_version_zero: true,
            delay_grades: false,
        },
    )
    .await;
    // Bootstrap an empty version-zero snapshot so the next cycle takes the
    // production status-first poll path; cold boot only calls catalog.get.
    peer.expect(0, &["get", "grades", "plane"]).await;
    assert_eq!(
        harness
            .store()
            .fusiform_catalog_cursor()
            .unwrap()
            .unwrap()
            .catalog_version,
        0
    );
    advance(Duration::from_secs(600)).await;
    peer.expect(600, &["status"]).await;
    assert!(harness.store().get_facts().unwrap().is_empty());
    advance(Duration::from_secs(600)).await;
    peer.expect(1200, &["status", "get", "grades", "plane"])
        .await;
    assert_release_installed(&harness);
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_restart_with_zero_keeps_missing_model_classification() {
    let harness = Harness::new("catalog-first-release-restart");
    prepare_pick(&harness);
    let (_release_clock, _clock_task) = hold_clock();
    let mut peer = Peer::start(
        &harness,
        PeerSchedule {
            start: Instant::now(),
            release_at: Duration::from_secs(600),
            serve_empty_version_zero: true,
            delay_grades: false,
        },
    )
    .await;
    peer.expect(0, &["get", "grades", "plane"]).await;
    drop(peer);

    // Discard the process-local snapshot, then run the same cursor restore
    // as startup. A version-zero cursor means a catalog has already loaded.
    prepare_pick(&harness);
    let credentials = harness.credentials();
    let mut guard = credentials.lock().unwrap();
    assert!(guard.catalog_snapshot.is_none());
    guard.restore_catalog_cursor(harness.store()).unwrap();
    drop(guard);

    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, answer) = runner.call("route.account_for", &account_request()).await;
    assert_eq!(kind, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "auth_required", "{answer}");
    assert!(answer["detail"].get("retry_after_s").is_none(), "{answer}");
}
