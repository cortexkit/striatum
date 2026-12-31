//! Captured `budget/v1` owner traffic for the Spending Tracker.
//!
//! The Spending Tracker replays the exact `budget.verdict`, `budget.release`,
//! and `budget.withdraw` bodies routing sends. This test captures those bodies
//! from real routing handlers and compares them byte for byte with
//! `test-vectors/route-budget-requests-v1.1/`. The fake owner answers with
//! synthetic holds and cards; the request bytes come from the transport,
//! not a re-encoded copy. The first set, `test-vectors/route-budget-requests-v1/`,
//! stays as published. Its questions about runs that move to another key are out
//! of date; every other file in it is the same.

use super::*;
use cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::time::Duration;
use subc_client_rs::SubcConsumer;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};

enum RawReply {
    Now(Value),
    Wait(tokio::sync::oneshot::Receiver<Value>),
}

struct RawOwner {
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
    received: Arc<tokio::sync::Notify>,
    consumer: Arc<SubcConsumer>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RawOwner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn raw_respond(stream: &mut TcpStream, request: &Frame, body: Value) {
    let frame = Frame::build(
        FrameType::Response,
        Flags::new(false, Priority::Interactive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

impl RawOwner {
    async fn register(harness: &Harness, modules: Value, answers: Vec<Option<Value>>) -> Self {
        Self::script(
            harness,
            modules,
            answers
                .into_iter()
                .map(|reply| {
                    reply.map_or(
                        RawReply::Wait(tokio::sync::oneshot::channel().1),
                        RawReply::Now,
                    )
                })
                .collect(),
        )
        .await
    }

    async fn script(harness: &Harness, modules: Value, answers: Vec<RawReply>) -> Self {
        crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = harness.dir.join("budget-connection.json");
        let key = [7_u8; 32];
        let daemon = [0_u8; 16];
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":key.to_vec(),"daemon_id":daemon.to_vec(),"pid":std::process::id(),"daemon_ver":"0.40.0"
        })).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let received = Arc::new(tokio::sync::Notify::new());
        let notify = received.clone();
        let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    result = connections.join_next(), if !connections.is_empty() => {
                        result.unwrap().unwrap();
                    }
                    incoming = listener.accept() => {
                        let (mut stream, _) = incoming.unwrap();
                        let captured = captured.clone();
                        let answers = answers.clone();
                        let notify = notify.clone();
                        connections.spawn(async move {
                            authenticate_server(&mut stream, &key, &daemon, "0.40.0", Duration::from_secs(2))
                                .await.unwrap();
                            while let Ok(Some(frame)) = crate::test_daemon::read_application_frame(&mut stream).await {
                                if frame.header.ty == FrameType::Goodbye {
                                    break;
                                }
                                if frame.header.ty != FrameType::Request {
                                    continue;
                                }
                                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                                match body["op"].as_str() {
                                    Some("route.open") => {
                                        assert_eq!(body["target"]["module_id"], BUDGET_MODULE, "{body}");
                                        raw_respond(&mut stream, &frame, json!({
                                            "op":"route.open","route_channel":7,"route_epoch":3
                                        })).await;
                                    }
                                    Some("route.close") => raw_respond(&mut stream, &frame, json!({"op":"route.close"})).await,
                                    _ => {
                                        assert_eq!(frame.header.channel, 7);
                                        // Warm-up isn't a verdict or release request in the captured samples.
                                        if body["method"] == "spend.limits.status" {
                                            raw_respond(&mut stream, &frame, json!({"result":{}})).await;
                                            continue;
                                        }
                                        captured.lock().unwrap().push(frame.body.clone());
                                        notify.notify_one();
                                        let answer = answers.lock().unwrap().pop_front().expect("unexpected budget call");
                                        let answer = match answer {
                                            RawReply::Now(value) => Some(value),
                                            RawReply::Wait(reply) => reply.await.ok(),
                                        };
                                        if let Some(answer) = answer {
                                            raw_respond(&mut stream, &frame, json!({"result":answer})).await;
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });
        let consumer = Arc::new(
            SubcConsumer::connect(&path, Default::default())
                .await
                .unwrap(),
        );
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.connection_file_path = Some(path);
        credentials
            .spending_tracker
            .replace_catalog(&modules, &consumer);
        Self {
            requests,
            received,
            consumer,
            task,
        }
    }
}

const NOW: u64 = 1_800_000_000_000;
const SAMPLE_HOLD_ALLOW: &str = "sample-hold-allow";
const SAMPLE_HOLD_PENDING: &str = "sample-hold-pending";
const SAMPLE_HOLD_EXTEND: &str = "sample-hold-extend";
const SAMPLE_HOLD_FOUND: &str = "sample-hold-found";
const SAMPLE_HOLD_MOVED: &str = "sample-hold-moved";
const SAMPLE_CARD_PENDING: &str = "sample-card-pending";
const SAMPLE_CARD_FRESH: &str = "sample-card-fresh";

fn sample_allow(hold: &str) -> Value {
    json!({"decision":"allow","hold_id":hold,"hold_expires_at_ms":EXPIRES})
}

fn sample_pending(card: &str) -> Value {
    json!({"decision":"pending","limit":limit(),"card_id":card})
}

fn sample_refuse() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

pub(super) async fn bind_sample_head(harness: &Arc<Harness>) -> Route {
    bind_sample_reader(harness, None).await
}

pub(super) async fn bind_sample_reader(
    harness: &Arc<Harness>,
    consumer_capabilities: Option<Vec<String>>,
) -> Route {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::session::ModuleControlRequest;
    use subc_protocol::{BindIdentity, Principal, RouteTarget};
    let principal = |module_id: &str| Principal::Reserved {
        module_id: module_id.into(),
    };
    let mut attributes = ScopeAttributes::default();
    attributes.agent_id = Some("fixture-head-agent".into());
    let scope = ScopeStamp::new(principal("prefrontal"), "fixture-head", 1, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(attributes);
    let channel = harness.reserve_channel();
    let bind = ModuleControlRequest::RouteBind {
        route_channel: channel,
        epoch: 1,
        target: RouteTarget::ManagementSurface {
            module_id: DEFAULT_MODULE_ID.into(),
        },
        identity: BindIdentity::new("fixture-project", "fixture-session"),
        principal: Some(principal(fixture::RUNNER_ONE)),
        consumer_capabilities,
        role_versions: None,
        admission_facts: None,
        scope: Some(scope),
        call_mode: None,
    };
    let mut bind = serde_json::to_value(bind).unwrap();
    bind["scope"]["project_id"] = json!("fixture-project");
    harness.bind_frame(bind, channel, 1).await
}

pub(super) struct ClearProfileSnapshot;

impl Drop for ClearProfileSnapshot {
    fn drop(&mut self) {
        crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
    }
}

pub(super) fn install_deterministic_clocks() -> (
    crate::InjectedClock,
    striatum_store::replay::Guard,
    ClearProfileSnapshot,
) {
    let clock = crate::InjectedClock::set(NOW);
    let ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
    (clock, ids, ClearProfileSnapshot)
}

fn reply_bytes(answer: &Value) -> Vec<u8> {
    serde_json::to_vec(answer).unwrap()
}

fn parsed(requests: &[Vec<u8>]) -> Vec<Value> {
    requests
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).unwrap())
        .collect()
}

fn assert_stamped(ask: &Value, request_id: &str) {
    assert_eq!(ask["request_id"], request_id);
    assert_eq!(ask["kind"], "model");
    assert_eq!(ask["agent_id"], "fixture-head-agent");
    assert_eq!(ask["project_id"], "fixture-project");
    assert!(ask["credential_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    assert!(ask["decision_id"].as_str().is_some_and(|id| !id.is_empty()));
    assert!(ask["est_cost_nanos"].as_u64().unwrap() > 0);
}

async fn capture_admission_allow(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let answer = sample_allow(SAMPLE_HOLD_ALLOW);
    let owner = RawOwner::register(
        &subject.harness(),
        running_owner(),
        vec![Some(answer.clone())],
    )
    .await;
    let id = "sample-admission-allow";
    let (ty, admitted) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["budget_hold"],
        json!({"hold_id":SAMPLE_HOLD_ALLOW,"expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    let ask = &calls[0]["params"];
    assert_stamped(ask, id);
    assert_eq!(
        ask["credential_id"],
        admitted["result"]["account"]["credential_id"]
    );
    assert_eq!(
        ask["decision_id"],
        admitted["result"]["reason"]["decision_id"]
    );
    assert!(ask.get("hold_id").is_none());
    samples.insert(
        "01-admission-allow.request.json".into(),
        requests[0].clone(),
    );
    samples.insert("01-admission-allow.reply.json".into(), reply_bytes(&answer));
}

async fn capture_admission_refuse(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let answer = sample_refuse();
    let owner = RawOwner::register(
        &subject.harness(),
        running_owner(),
        vec![Some(answer.clone())],
    )
    .await;
    let id = "sample-admission-refuse";
    let (ty, refused) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_stamped(&calls[0]["params"], id);
    samples.insert(
        "02-admission-refuse.request.json".into(),
        requests[0].clone(),
    );
    samples.insert(
        "02-admission-refuse.reply.json".into(),
        reply_bytes(&answer),
    );
}

async fn capture_pending_recheck(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let pending = sample_pending(SAMPLE_CARD_PENDING);
    let admitted = sample_allow(SAMPLE_HOLD_PENDING);
    let owner = RawOwner::register(
        &subject.harness(),
        running_owner(),
        vec![Some(pending.clone()), Some(admitted.clone())],
    )
    .await;
    let id = "sample-admission-pending";
    let params = request(id);
    let (ty, first) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{first}");
    assert_eq!(first["detail"]["card_id"], SAMPLE_CARD_PENDING);
    let (ty, second) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{second}");
    assert_eq!(
        second["result"]["budget_hold"]["hold_id"],
        SAMPLE_HOLD_PENDING
    );
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0], calls[1], "the re-ask repeats the card question");
    assert_stamped(&calls[0]["params"], id);
    samples.insert(
        "03-admission-pending.request.json".into(),
        requests[0].clone(),
    );
    samples.insert(
        "03-admission-pending.reply.json".into(),
        reply_bytes(&pending),
    );
    samples.insert(
        "04-admission-pending-recheck.request.json".into(),
        requests[1].clone(),
    );
    samples.insert(
        "04-admission-pending-recheck.reply.json".into(),
        reply_bytes(&admitted),
    );
}

async fn start_sample_continuation(runner: &Route, id: &str, selection: &str) -> (Value, Value) {
    let (ty, offered) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{offered}");
    let original = offered["result"].clone();
    let (ty, started) = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started","event_id":"sample-started",
                "admission_id":id,"run_id":id}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{started}");
    let continued = json!({"mode":"continue","admission_id":id,"run_id":id,
        "conversation_key":id,
        "previous_decision_id":original["reason"]["decision_id"],
        "selection_id":selection,
        "exhausted":{"credential_id":original["account"]["credential_id"],
            "account":original["account"]["account_id"],
            "limit_window":"signed_out","observed_at_ms":crate::now_ms()}});
    (original, continued)
}

async fn capture_continuation_extend(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, false).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let first = sample_allow(SAMPLE_HOLD_EXTEND);
    let refused = sample_refuse();
    let owner = RawOwner::register(
        &subject.harness(),
        running_owner(),
        vec![Some(first), Some(refused.clone())],
    )
    .await;
    let id = "sample-run-extend";
    let (original, continued) = start_sample_continuation(&runner, id, "sample-move-extend").await;
    assert_eq!(original["budget_hold"]["hold_id"], SAMPLE_HOLD_EXTEND);
    let (ty, held) = runner.call("route.account_for", &continued).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(held["result"]["routing_code"], "spend_limit_reached");
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 2, "{calls:?}");
    let proposed = &calls[1]["params"];
    assert_eq!(proposed["method"], Value::Null);
    assert_eq!(calls[1]["method"], "budget.verdict");
    assert_eq!(proposed["hold_id"], SAMPLE_HOLD_EXTEND);
    assert_stamped(
        proposed,
        &move_id(id, "continuation", "sample-move-extend", proposed),
    );
    samples.insert(
        "05-continuation-extend.request.json".into(),
        requests[1].clone(),
    );
    samples.insert(
        "05-continuation-extend.reply.json".into(),
        reply_bytes(&refused),
    );
}

fn move_id(run: &str, kind: &str, step: &str, ask: &Value) -> String {
    super::paid_move_tests::extension_id(run, kind, step, ask, Some(STEP_PRICE_NANOS))
}

/// The question that looks for the hold of a run that moves.
fn assert_looks_for_hold(call: &Value, run: &str) {
    assert_eq!(call["method"], "budget.verdict");
    let ask = &call["params"];
    assert!(ask["decision_id"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(
        *ask,
        json!({"request_id":run,"kind":"model","est_cost_nanos":0,"card":"never",
            "agent_id":"fixture-head-agent","project_id":"fixture-project",
            "decision_id":ask["decision_id"]})
    );
}

/// Routing forgot the run's hold, so it looks for it before it asks about the
/// key that the run moves to, whose limit refuses.
async fn capture_found_hold(samples: &mut BTreeMap<String, Vec<u8>>, reassign: bool) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, false).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let found = sample_allow(SAMPLE_HOLD_FOUND);
    let refused = sample_refuse();
    let owner = RawOwner::register(
        &subject.harness(),
        searching_owner(),
        vec![
            Some(found.clone()),
            Some(found.clone()),
            Some(refused.clone()),
        ],
    )
    .await;
    let (id, kind, step, names) = if reassign {
        (
            "sample-run-reassigned",
            "reassignment",
            "sample-reassignment",
            ["10-reassignment-find-hold", "11-reassignment-extend"],
        )
    } else {
        (
            "sample-run-restarted",
            "continuation",
            "sample-move-restarted",
            [
                "08-continuation-find-hold",
                "09-continuation-extend-found-hold",
            ],
        )
    };
    let (original, mut moved) = start_sample_continuation(&runner, id, step).await;
    if reassign {
        let refused_key = json!({"kind":"credential_refused","event_id":"sample-key-refused",
            "admission_id":id,"provider_code":"billing_exhausted",
            "credential_id":original["account"]["credential_id"]});
        let (ty, answer) = runner.call("route.account_observe", &refused_key).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        moved = request(step);
        moved["conversation_key"] = json!(id);
        moved["mode"] = json!("reassign");
        moved["expected_pin"] = json!({"id":original["pin"]["id"],
            "generation":original["pin"]["generation"]});
    }
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .forget_holds_for_test();
    let (_, answer) = runner.call("route.account_for", &moved).await;
    let code = if reassign {
        &answer["code"]
    } else {
        &answer["result"]["routing_code"]
    };
    assert_eq!(code, "spend_limit_reached", "{answer}");
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_looks_for_hold(&calls[1], id);
    let ask = &calls[2]["params"];
    assert_eq!(ask["hold_id"], SAMPLE_HOLD_FOUND);
    assert_stamped(ask, &move_id(id, kind, step, ask));
    assert_ne!(ask["credential_id"], original["account"]["credential_id"]);
    for (name, request, reply) in [
        (names[0], &requests[1], &found),
        (names[1], &requests[2], &refused),
    ] {
        samples.insert(format!("{name}.request.json"), request.clone());
        samples.insert(format!("{name}.reply.json"), reply_bytes(reply));
    }
}

async fn capture_continuation_fresh(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, false).await;
    let runner = bind_sample_reader(&subject.harness(), Some(vec![FINAL_ON_RESUME.into()])).await;
    let open = json!({"decision":"allow"});
    let card = sample_pending(SAMPLE_CARD_FRESH);
    let owner = RawOwner::register(
        &subject.harness(),
        strict_owner(),
        vec![Some(open.clone()), Some(open.clone()), Some(card.clone())],
    )
    .await;
    let id = "sample-run-fresh";
    let (original, continued) = start_sample_continuation(&runner, id, "sample-move-fresh").await;
    assert!(original.get("budget_hold").is_none());
    let (ty, held) = runner.call("route.account_for", &continued).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(held["result"]["detail"]["card_id"], SAMPLE_CARD_FRESH);
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_looks_for_hold(&calls[1], id);
    let proposed = &calls[2]["params"];
    assert_eq!(calls[2]["method"], "budget.verdict");
    assert_eq!(proposed["request_id"], id);
    assert!(proposed.get("hold_id").is_none());
    assert_eq!(proposed["strict_placement"], true);
    assert_stamped(proposed, id);
    samples.insert(
        "06-continuation-find-no-hold.request.json".into(),
        requests[1].clone(),
    );
    samples.insert(
        "06-continuation-find-no-hold.reply.json".into(),
        reply_bytes(&open),
    );
    samples.insert(
        "07-continuation-fresh.request.json".into(),
        requests[2].clone(),
    );
    samples.insert(
        "07-continuation-fresh.reply.json".into(),
        reply_bytes(&card),
    );
}

async fn capture_release_moved_login(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _held_replies = HeldReplyTimeout::extend();
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, false).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let owner = RawOwner::script(
        &subject.harness(),
        running_owner(),
        vec![
            RawReply::Wait(waiting),
            RawReply::Now(json!({"released": true})),
        ],
    )
    .await;
    let id = "sample-admission-moved";
    let params = request(id);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        let chosen = parsed(&owner.requests.lock().unwrap())[0]["params"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned();
        no_admission(&subject, id);
        let shared = subject.harness().credentials();
        let mut credentials = shared.lock().unwrap();
        let rows: Vec<_> = credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.id != chosen)
            .cloned()
            .collect();
        assert!(rows
            .iter()
            .any(|row| row.auth_method.as_deref() == Some("apikey")));
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "sample-changed-credentials".into(),
                credentials: rows,
                ..Default::default()
            },
            crate::now_ms(),
        );
        verdict.send(sample_allow(SAMPLE_HOLD_MOVED)).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    wait_for_release_dispatch(&owner.received, &owner.requests).await;
    let requests = owner.requests.lock().unwrap().clone();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_stamped(&calls[0]["params"], id);
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":SAMPLE_HOLD_MOVED}})
    );
    let released = json!({"released": true});
    samples.insert(
        "12-release-moved-login.request.json".into(),
        requests[1].clone(),
    );
    samples.insert(
        "12-release-moved-login.reply.json".into(),
        reply_bytes(&released),
    );
}

async fn capture_withdraw_pending_admission(samples: &mut BTreeMap<String, Vec<u8>>) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let runner = bind_sample_head(&subject.harness()).await;
    let withdrawn = json!({"withdrawn":true});
    let owner = RawOwner::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(sample_pending(SAMPLE_CARD_PENDING)),
            Some(withdrawn.clone()),
        ],
    )
    .await;
    let id = "sample-admission-withdraw";
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["card_id"], SAMPLE_CARD_PENDING);
    let (ty, answer) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let requests = owner.requests.lock().unwrap();
    let calls = parsed(&requests);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(
        calls[1],
        json!({"method":"budget.withdraw","params":{"request_id":id}})
    );
    samples.insert(
        "13-withdraw-pending-admission.request.json".into(),
        requests[1].clone(),
    );
    samples.insert(
        "13-withdraw-pending-admission.reply.json".into(),
        reply_bytes(&withdrawn),
    );
}

async fn capture_all() -> BTreeMap<String, Vec<u8>> {
    let mut samples = BTreeMap::new();
    capture_admission_allow(&mut samples).await;
    capture_admission_refuse(&mut samples).await;
    capture_pending_recheck(&mut samples).await;
    capture_continuation_extend(&mut samples).await;
    capture_continuation_fresh(&mut samples).await;
    capture_found_hold(&mut samples, false).await;
    capture_found_hold(&mut samples, true).await;
    capture_release_moved_login(&mut samples).await;
    capture_withdraw_pending_admission(&mut samples).await;
    samples
}

fn vector_set(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(name)
}

fn verify(samples: BTreeMap<String, Vec<u8>>, set: &str, update_var: &str) {
    let directory = vector_set(set);
    let update = std::env::var_os(update_var).is_some();
    let mut expected: BTreeSet<_> = samples.keys().cloned().collect();
    expected.extend(["README.md".into(), "SHA256SUMS".into()]);
    for entry in std::fs::read_dir(&directory).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(expected.contains(&name), "unlisted sample file: {name}");
    }
    for (name, bytes) in &samples {
        let path = directory.join(name);
        if update {
            std::fs::write(&path, bytes).unwrap();
        }
        let actual = std::fs::read(&path).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(&actual, bytes, "sample byte difference: {name}");
    }
    let mut files = samples;
    files.insert(
        "README.md".into(),
        std::fs::read(directory.join("README.md")).unwrap(),
    );
    let sums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    let path = directory.join("SHA256SUMS");
    if update {
        std::fs::write(&path, &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(&path).expect("SHA256SUMS must exist"),
        sums,
        "SHA256SUMS: byte or digest difference"
    );
}

#[tokio::test]
async fn serving_bytes_match_tagged_vectors() {
    let samples = capture_all().await;
    assert_eq!(samples.len(), 26);
    // Whatever isn't about a move is still what the first set published.
    let published = vector_set("route-budget-requests-v1");
    for (then, now) in [
        ("01-admission-allow", "01-admission-allow"),
        ("02-admission-refuse", "02-admission-refuse"),
        ("03-admission-pending", "03-admission-pending"),
        (
            "04-admission-pending-recheck",
            "04-admission-pending-recheck",
        ),
        ("07-release-moved-login", "12-release-moved-login"),
        (
            "08-withdraw-pending-admission",
            "13-withdraw-pending-admission",
        ),
    ] {
        for part in ["request", "reply"] {
            assert_eq!(
                std::fs::read(published.join(format!("{then}.{part}.json"))).unwrap(),
                samples[&format!("{now}.{part}.json")],
                "{then}.{part}"
            );
        }
    }
    verify(
        samples,
        "route-budget-requests-v1.1",
        "UPDATE_ROUTE_BUDGET_REQUESTS_VECTORS",
    );
}

/// The Spending Tracker's tests replay `route-budget-requests-v1`, so its files
/// stay what they were.
#[test]
fn the_published_first_set_is_unchanged() {
    let directory = vector_set("route-budget-requests-v1");
    let sums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "6fa9f285d4d920c01292f20f307e1227787bd08c31cdf11b90f6915b89932bff"
    );
    let listed: BTreeSet<_> = sums
        .lines()
        .map(|line| {
            let (sum, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(directory.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), sum, "{name}");
            name.to_owned()
        })
        .collect();
    let present: BTreeSet<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    assert_eq!(listed, present);
}

async fn capture_decision_admission(
    samples: &mut BTreeMap<String, Vec<u8>>,
    case: &str,
    caller_bearing: bool,
    pause: bool,
) -> (Value, Value) {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let harness = subject.harness();
    let runner = bind_sample_head(&harness).await;
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (ty, selected) = consumer
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY,"pin":fixture::HOLD_FIRST,
                "requirements":{"iq":50},"task_ref":case}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let decision_id = selected["result"]["decision_id"].as_str().unwrap();
    let decision = harness.store().v1_decision(decision_id).unwrap().unwrap();
    let id = format!("sample-{case}");
    let mut params = request(&id);
    assert_eq!(decision.runner_module, fixture::RUNNER_ONE);
    assert_eq!(decision.provider, params["provider"]);
    assert_eq!(decision.model, params["model"]);
    params["decision_id"] = json!(decision_id);
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    let allow = Some(sample_allow(SAMPLE_HOLD_ALLOW));
    let answers = if pause {
        vec![Some(sample_pending(SAMPLE_CARD_PENDING)), allow]
    } else {
        vec![allow]
    };
    let owner = RawOwner::register(&harness, running_owner(), answers).await;

    let admitted_case = if pause {
        let frame = runner.request_frame("route.account_for", &params);
        samples.insert(format!("{case}.pending.request.json"), frame.body.clone());
        let pending = harness.handle(frame).await;
        assert_eq!(pending.header.ty, FrameType::Error, "{case}");
        let error: Value = serde_json::from_slice(&pending.body).unwrap();
        assert_eq!(error["code"], "spend_limit_reached");
        assert_eq!(error["detail"]["card_id"], SAMPLE_CARD_PENDING);
        no_admission(&subject, &id);
        samples.insert(format!("{case}.pending.reply.json"), pending.body);
        format!("{case}.approved")
    } else {
        case.to_owned()
    };

    let frame = runner.request_frame("route.account_for", &params);
    if pause {
        assert_eq!(frame.body, samples[&format!("{case}.pending.request.json")]);
    }
    samples.insert(format!("{admitted_case}.request.json"), frame.body.clone());
    let admitted = harness.handle(frame).await;
    let reply: Value = serde_json::from_slice(&admitted.body).unwrap();
    assert_eq!(admitted.header.ty, FrameType::Response, "{case}: {reply}");
    let result = &reply["result"];
    assert_eq!(result["admission"]["id"], params["admission_id"]);
    assert_eq!(result["account"]["provider"], params["provider"]);
    assert_eq!(result["account"]["method"], "apikey");
    assert_eq!(
        result["budget_hold"],
        json!({"hold_id":SAMPLE_HOLD_ALLOW,"expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    if caller_bearing {
        let decoded: cortexkit_role_routing::account::AccountForAnswer =
            serde_json::from_value(result.clone())
                .unwrap_or_else(|error| panic!("{admitted_case}: {error}: {result}"));
        assert_eq!(
            serde_json::to_value(decoded).unwrap(),
            *result,
            "{admitted_case}"
        );
    }
    // The historical vectors predate issuer names. Check the live encoding
    // first, then compare the old bytes after removing just the new member.
    assert_eq!(serde_json::to_vec(&reply).unwrap(), admitted.body);
    let mut historical = reply.clone();
    assert_eq!(
        historical["result"]["budget_hold"]
            .as_object_mut()
            .unwrap()
            .remove("owner"),
        Some(json!(BUDGET_MODULE))
    );
    samples.insert(
        format!("{admitted_case}.reply.json"),
        serde_json::to_vec(&historical).unwrap(),
    );
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 1 + usize::from(pause));
    if pause {
        assert_eq!(requests[0], requests[1]);
    }
    (
        params["decision_id"].clone(),
        result["reason"]["decision_id"].clone(),
    )
}

#[tokio::test]
async fn decision_admission_wire_matches_vectors() {
    let mut samples = BTreeMap::new();
    let mut sent = Vec::new();
    let mut echoed = Vec::new();
    for (case, caller_bearing, pause) in [
        ("with-decision-allow", false, false),
        ("with-decision-pause-then-approve", false, true),
        ("caller-bearing-with-decision-allow", true, false),
        (
            "caller-bearing-with-decision-pause-then-approve",
            true,
            true,
        ),
    ] {
        let (decision_id, reason_id) =
            capture_decision_admission(&mut samples, case, caller_bearing, pause).await;
        sent.push((case, decision_id));
        echoed.push((case, reason_id));
    }
    assert_eq!(
        echoed, sent,
        "each success must echo its request's decision_id"
    );
    assert_eq!(samples.len(), 12);
    const UPDATE: &str = "UPDATE_ROUTE_SPEND_LIMIT_DECISION_VECTORS";
    assert!(
        std::env::var_os(UPDATE).is_none(),
        "the published decision vectors are immutable"
    );
    verify(samples, "route-spend-limit-v1.1", UPDATE);
}

pub(super) const RUN_PRICE_NANOS: u64 = 3_000_000;
pub(super) const STEP_PRICE_NANOS: u64 = 195_072_000;

fn run_estimate_owner() -> Value {
    super::unpriced_tests::owner_with(&[BUDGET_RUN_ESTIMATE_CAPABILITY])
}

pub(super) async fn linked_run_request(harness: &Arc<Harness>, id: &str) -> Value {
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (frame, selected) = consumer
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY,"pin":fixture::HOLD_FIRST,
                "requirements":{"iq":50},"task_ref":id}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    let mut answer = selected["result"].clone();
    let selection_id = answer["decision_id"].as_str().unwrap();
    let mut decision = harness.store().v1_decision(selection_id).unwrap().unwrap();
    // Record a selection with a synthetic per-task quote and a stable id.
    decision.decision_id = format!("priced-{id}");
    answer["decision_id"] = json!(decision.decision_id);
    answer["price"] = json!({"basis":"metered","estimated_task_usd":0.003});
    harness
        .store()
        .v1_record_older_selection_for_test(&decision, Some(&answer.to_string()))
        .unwrap();
    let mut params = request(id);
    params["decision_id"] = json!(decision.decision_id);
    params
}

#[tokio::test]
async fn whole_run_estimate_wire_matches_vector_and_pending_repeat() {
    let _guards = install_deterministic_clocks();
    let (subject, _) = setup(true, true).await;
    let harness = subject.harness();
    let runner = bind_sample_head(&harness).await;
    let owner = RawOwner::register(
        &harness,
        run_estimate_owner(),
        vec![Some(sample_pending(SAMPLE_CARD_PENDING)), Some(allow())],
    )
    .await;
    let id = "sample-whole-run";
    let params = linked_run_request(&harness, id).await;
    let (frame, paused) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{paused}");
    assert_eq!(paused["detail"]["card_id"], SAMPLE_CARD_PENDING);

    let shared = harness.credentials();
    shared
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&running_owner(), &owner.consumer);
    assert_eq!(
        runner.call("route.account_for", &params).await,
        (frame, paused)
    );
    assert_eq!(owner.requests.lock().unwrap().len(), 1);
    shared
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&run_estimate_owner(), &owner.consumer);

    let (frame, admitted) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD);

    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    let call: Value = serde_json::from_slice(&requests[0]).unwrap();
    assert_eq!(call["method"], "budget.verdict");
    let ask = &call["params"];
    assert_stamped(ask, id);
    assert_eq!(ask["est_cost_nanos"], RUN_PRICE_NANOS);
    assert_eq!(ask["est_covers"], "run");
    assert!(ask.get("hold_id").is_none());
    verify(
        BTreeMap::from([("whole-run.request.json".into(), requests[0].clone())]),
        "route-budget-run-estimate-v1",
        "UPDATE_ROUTE_BUDGET_RUN_ESTIMATE_VECTORS",
    );
}

pub(super) async fn start_linked_run(runner: &Route, id: &str) {
    let (frame, started) = runner
        .call(
            "route.account_observe",
            &json!({
                "kind":"admission_started", "event_id":"started", "admission_id":id,"run_id":id,
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{started}");
    assert_eq!(started["result"]["observation"]["bound"], true);
}

#[tokio::test]
async fn after_a_refusal_a_fresh_check_uses_the_current_price_and_scope() {
    let _guards = install_deterministic_clocks();
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![
            Some(json!({"decision":"refuse", "limit":limit()})),
            Some(allow()),
        ],
    )
    .await;
    let id = "fixture-repriced";
    let params = linked_run_request(&harness, id).await;
    let (frame, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    no_admission(&subject, id);
    harness
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&run_estimate_owner(), &owner.consumer);
    let (frame, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let first = &calls[0]["params"];
    let retry = &calls[1]["params"];
    assert_eq!(first["request_id"], id);
    assert_eq!(retry["request_id"], id);
    assert_eq!(first["est_cost_nanos"], STEP_PRICE_NANOS);
    assert!(first.get("est_covers").is_none());
    assert_eq!(retry["est_cost_nanos"], RUN_PRICE_NANOS);
    assert_eq!(retry["est_covers"], "run");
}

#[tokio::test]
async fn no_hold_renewal_prices_the_current_step_even_after_an_owner_upgrade() {
    let _guards = install_deterministic_clocks();
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(json!({"decision":"allow"})), Some(allow())],
    )
    .await;
    let id = "fixture-run";
    let params = linked_run_request(&harness, id).await;
    let (frame, admitted) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert!(admitted["result"].get("budget_hold").is_none());
    start_linked_run(&runner, id).await;
    harness
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&run_estimate_owner(), &owner.consumer);
    let mut renewed =
        super::account_change_tests::under_pin("fixture-renew", "renew", &admitted["result"]);
    renewed["decision_id"] = params["decision_id"].clone();
    renewed["initial_input_bytes"] = json!(8192);
    let (frame, answer) = runner.call("route.account_for", &renewed).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    for call in &*calls {
        let ask = &call["params"];
        assert_eq!(ask["request_id"], id);
        assert!(ask.get("est_covers").is_none(), "{ask}");
    }
    assert_eq!(calls[0]["params"]["est_cost_nanos"], STEP_PRICE_NANOS);
    // The second prompt adds 1,024 tokens at the fixture's $3 per million.
    assert_eq!(
        calls[1]["params"]["est_cost_nanos"],
        STEP_PRICE_NANOS + 3_072_000
    );
}

#[tokio::test]
async fn renewal_after_a_lost_whole_run_reply_sends_the_current_step_under_the_run_id() {
    let _guards = install_deterministic_clocks();
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    let owner = Provider::script(
        &harness,
        run_estimate_owner(),
        vec![Reply::Never, Reply::Now(allow())],
    )
    .await;
    let id = "fixture-run";
    let params = linked_run_request(&harness, id).await;
    let ((frame, admitted), ()) = tokio::join!(
        runner.call("route.account_for", &params),
        owner.expire_verdict(),
    );
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert!(admitted["result"].get("budget_hold").is_none());
    start_linked_run(&runner, id).await;
    let renewed =
        super::account_change_tests::under_pin("fixture-renew", "renew", &admitted["result"]);
    let (frame, answer) = runner.call("route.account_for", &renewed).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    // If the original question reached the tracker it returns that hold.
    // Otherwise this is the first reservation, for the step now being sent.
    assert_eq!(calls[0]["params"]["est_cost_nanos"], RUN_PRICE_NANOS);
    assert_eq!(calls[0]["params"]["est_covers"], "run");
    assert_eq!(calls[1]["params"]["est_cost_nanos"], STEP_PRICE_NANOS);
    assert!(calls[1]["params"].get("est_covers").is_none());
    for call in &*calls {
        let ask = &call["params"];
        assert_eq!(ask["request_id"], id);
        assert!(ask.get("hold_id").is_none(), "{ask}");
    }
}
