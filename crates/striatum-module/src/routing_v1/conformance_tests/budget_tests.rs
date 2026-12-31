use super::*;
use crate::test_thread_state::HeldReplyTimeout;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;
use subc_client_rs::SubcConsumer;
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};

mod account_change_tests;
mod approval_save_tests;
mod arrival_order_tests;
mod billing_validation_tests;
mod budget_request_vectors_tests;
mod caller_bearing_tests;
mod card_policy_tests;
mod catalog_trust_tests;
mod cause_tests;
mod charge_basis_tests;
mod choice_boundary_tests;
mod choice_commit_tests;
mod choice_send_tests;
pub(super) use choice_send_tests::guarded_admission_replay;
mod credit_conversation_tests;
mod first_step_tests;
mod first_wait_tests;
mod kept_question_tests;
mod owner_reply_fixtures_tests;
mod paid_move_tests;
mod paired_wait_tests;
mod prepaid_key_tests;
mod pricing_tests;
mod project_payment_admission_tests;
mod project_payment_select_tests;
mod purchased_credit_tests;
mod second_admission_tests;
pub(super) mod serial_search_tests;
mod service_level_tests;
mod settings_change_tests;
mod silent_tracker_tests;
pub(super) mod spend_kit_tests;
mod time_window_tests;
mod tracker_damage_tests;
mod transport_tests;
mod unpriced_tests;
mod unused_grant_tests;
mod wait_answer_tests;
mod wait_terms_tests;
mod withdrawal_tests;

const BUDGET_MODULE: &str = "fixture-spending-owner";
const HOLD: &str = "fixture-budget-hold";
const EXPIRES: u64 = 1_900_000_000_000;

type BindingTrace = Arc<Mutex<Vec<(String, (u16, u32), Value)>>>;
type OpenGate =
    tokio::sync::mpsc::UnboundedSender<(Value, (u16, u32), tokio::sync::oneshot::Sender<()>)>;

pub(in crate::routing_v1) struct Provider {
    pub(super) calls: Arc<Mutex<Vec<Value>>>,
    call_targets: Arc<Mutex<Vec<String>>>,
    received: Arc<tokio::sync::Notify>,
    warm_ups: Arc<Mutex<Vec<Value>>>,
    warm_received: Arc<tokio::sync::Notify>,
    consumer: Arc<SubcConsumer>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn respond(stream: &mut TcpStream, request: &Frame, body: Value) {
    send_reply(stream, request, FrameType::Response, body).await;
}

async fn send_reply(stream: &mut TcpStream, request: &Frame, ty: FrameType, body: Value) {
    send_reply_bytes(stream, request, ty, serde_json::to_vec(&body).unwrap()).await;
}

async fn send_reply_bytes(stream: &mut TcpStream, request: &Frame, ty: FrameType, body: Vec<u8>) {
    let frame = Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        body,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

impl Provider {
    pub(in crate::routing_v1) async fn register(
        harness: &Harness,
        modules: Value,
        answers: Vec<Option<Value>>,
    ) -> Self {
        Self::script(
            harness,
            modules,
            answers
                .into_iter()
                .map(|reply| reply.map_or(Reply::Never, Reply::Now))
                .collect(),
        )
        .await
    }

    pub(in crate::routing_v1) async fn wait_for_startup_status(&self) {
        transport_tests::wait_for_warm_ups(self, 1).await;
        self.assert_only_startup_status();
    }

    pub(in crate::routing_v1) fn assert_only_startup_status(&self) {
        let calls = self.calls.lock().unwrap();
        let warm_ups = self.warm_ups.lock().unwrap();
        assert!(calls.is_empty(), "{calls:?}");
        assert_eq!(
            *warm_ups,
            [json!({"method":"spend.limits.status","params":{}})]
        );
    }

    async fn script(harness: &Harness, modules: Value, answers: Vec<Reply>) -> Self {
        Self::script_with_binding_trace(harness, modules, answers, None).await
    }

    async fn script_tracking_bindings(
        harness: &Harness,
        modules: Value,
        answers: Vec<Reply>,
    ) -> Self {
        Self::script_with_binding_trace(harness, modules, answers, Some(BindingTrace::default()))
            .await
    }

    async fn script_with_binding_trace(
        harness: &Harness,
        modules: Value,
        answers: Vec<Reply>,
        binding_trace: Option<BindingTrace>,
    ) -> Self {
        Self::script_with_open_gate(harness, modules, answers, binding_trace, None).await
    }

    async fn script_with_open_gate(
        harness: &Harness,
        modules: Value,
        answers: Vec<Reply>,
        binding_trace: Option<BindingTrace>,
        open_gate: Option<OpenGate>,
    ) -> Self {
        crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let module = modules[0]["module_id"]
            .as_str()
            .unwrap_or(BUDGET_MODULE)
            .to_owned();
        let targets = modules
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row["module_id"].as_str().map(str::to_owned))
            .collect::<Vec<_>>();
        let path = harness.dir.join(format!("{module}-connection.json"));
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
        let calls = Arc::new(Mutex::new(Vec::new()));
        let captured = calls.clone();
        let call_targets = Arc::new(Mutex::new(Vec::new()));
        let captured_targets = call_targets.clone();
        let received = Arc::new(tokio::sync::Notify::new());
        let notify = received.clone();
        let warm_ups = Arc::new(Mutex::new(Vec::new()));
        let warm_captured = warm_ups.clone();
        let warm_received = Arc::new(tokio::sync::Notify::new());
        let warm_notify = warm_received.clone();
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
                        let captured_targets = captured_targets.clone();
                        let answers = answers.clone();
                        let notify = notify.clone();
                        let warm_captured = warm_captured.clone();
                        let warm_notify = warm_notify.clone();
                        let binding_trace = binding_trace.clone();
                        let open_gate = open_gate.clone();
                        let module = module.clone();
                        let targets = targets.clone();
                        connections.spawn(async move {
                            authenticate_server(&mut stream, &key, &daemon, "0.40.0", Duration::from_secs(2))
                                .await.unwrap();
                            let mut route_epoch = 2;
                            let mut bindings = BTreeMap::new();
                            let mut deferred = Vec::new();
                            while let Ok(Some(frame)) = crate::test_daemon::read_application_frame(&mut stream).await {
                                match frame.header.ty {
                                    FrameType::Goodbye if frame.header.channel == 0 => break,
                                    // A timed-out call may retire its route without closing the daemon connection.
                                    FrameType::Goodbye => continue,
                                    FrameType::Ping if frame.header.channel == 0 => {
                                        send_reply_bytes(&mut stream, &frame, FrameType::Pong, frame.body.clone()).await;
                                        continue;
                                    }
                                    FrameType::Request => {}
                                    _ => continue,
                                }
                                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                                match body["op"].as_str() {
                                    Some("route.open") => {
                                        let target = body["target"]["module_id"].as_str().unwrap();
                                        assert!(targets.iter().any(|id| id == target), "{body}");
                                        assert_eq!(body["identity"]["harness"], DEFAULT_MODULE_ID, "{body}");
                                        assert_eq!(body["identity"]["session"], "spending-limit", "{body}");
                                        if binding_trace.is_none() {
                                            assert_eq!(body["consumer_capabilities"], json!(["open-spend-limit/v1"]), "{body}");
                                        }
                                        route_epoch += 1;
                                        // Distinct live bindings cannot share a channel, even with different epochs.
                                        let channel = if binding_trace.is_some() {
                                            let channel = u16::try_from(route_epoch).unwrap() + 4;
                                            bindings.insert((channel, route_epoch), (body["consumer_capabilities"].clone(), target.to_owned()));
                                            channel
                                        } else {
                                            7
                                        };
                                        if let Some(gate) = &open_gate {
                                            if body["consumer_capabilities"].as_array().is_some_and(|caps| caps.iter().any(|cap| cap == cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER)) {
                                                let (resume, paused) = tokio::sync::oneshot::channel();
                                                gate.send((body, (channel, route_epoch), resume)).unwrap();
                                                paused.await.unwrap();
                                            }
                                        }
                                        respond(&mut stream, &frame, json!({
                                            "op":"route.open","route_channel":channel,"route_epoch":route_epoch
                                        })).await;
                                    }
                                    Some("route.close") => respond(&mut stream, &frame, json!({"op":"route.close"})).await,
                                    _ => {
                                        let (capabilities, target) = if let Some(trace) = &binding_trace {
                                            let key = (frame.header.channel, frame.header.epoch);
                                            let (capabilities, target) = &bindings[&key];
                                            trace.lock().unwrap().push((
                                                body["method"].as_str().unwrap().to_owned(),
                                                key,
                                                capabilities.clone(),
                                            ));
                                            (Some(capabilities), target.clone())
                                        } else {
                                            assert_eq!(frame.header.channel, 7);
                                            assert_eq!(frame.header.epoch, route_epoch);
                                            (None, module.clone())
                                        };
                                        if body["method"] == "spend.limits.status" {
                                            warm_captured.lock().unwrap().push(body);
                                            respond(&mut stream, &frame, json!({"result":{}})).await;
                                            warm_notify.notify_one();
                                            continue;
                                        }
                                        captured_targets.lock().unwrap().push(target);
                                        captured.lock().unwrap().push(body.clone());
                                        notify.notify_one();
                                        let mut answer = {
                                            let mut answers = answers.lock().unwrap();
                                            match answers.front() {
                                                Some(Reply::Repeat(respond)) => Reply::Repeat(respond.clone()),
                                                _ => answers.pop_front().unwrap_or_else(|| panic!("unexpected budget call: {body}")),
                                            }
                                        };
                                        if let Reply::Repeat(respond) = answer {
                                            answer = respond(&body, capabilities.expect("a repeating responder needs binding tracking"));
                                        }
                                        while let Reply::Apply(apply) = answer {
                                            answer = apply(&body);
                                        }
                                        let answer = match answer {
                                            Reply::Now(value) => Some(value),
                                            Reply::Lookup { previous, hit, miss } => {
                                                let calls = captured.lock().unwrap();
                                                let id = |call: &Value| call["params"]["request_id"].clone();
                                                Some(if id(&calls[previous]) == id(calls.last().unwrap()) {
                                                    hit
                                                } else {
                                                    miss
                                                })
                                            }
                                            Reply::StrictRepeat { previous, covered } => {
                                                let calls = captured.lock().unwrap();
                                                let read = |call: &Value| cortexkit_role_budget::decode_verdict_ask(&call["params"]).unwrap();
                                                let current = read(calls.last().unwrap());
                                                let previous = previous.map(|index| read(&calls[index]));
                                                Some(if previous.as_ref().is_none_or(|previous| current.strict_placement_is_covered_by(Some(previous))) {
                                                    covered
                                                } else {
                                                    json!({"decision":"placement_mismatch"})
                                                })
                                            }
                                            Reply::Wait(reply) => reply.await.ok(),
                                            Reply::Never => None,
                                            Reply::Deferred(value) => {
                                                deferred.push((frame.clone(), value));
                                                None
                                            }
                                            Reply::FlushDeferred(value) => {
                                                assert!(!deferred.is_empty(), "no delayed replies on this connection");
                                                for (request, reply) in deferred.drain(..) {
                                                    respond(&mut stream, &request, json!({"result":reply})).await;
                                                }
                                                Some(value)
                                            }
                                            Reply::Apply(_) | Reply::Repeat(_) => unreachable!("resolved scripted action"),
                                            Reply::Wire(bytes) => {
                                                send_reply_bytes(&mut stream, &frame, FrameType::Response, bytes.to_vec()).await;
                                                None
                                            }
                                            Reply::WaitWire(ready, bytes) => {
                                                ready.await.unwrap();
                                                send_reply_bytes(&mut stream, &frame, FrameType::Response, bytes.to_vec()).await;
                                                None
                                            }
                                            Reply::Refuse(code) => {
                                                send_reply(&mut stream, &frame, FrameType::Error,
                                                    json!({"code":code,"message":"Owner refused the request"})).await;
                                                None
                                            }
                                            Reply::RefuseWire(bytes) => {
                                                send_reply_bytes(&mut stream, &frame, FrameType::Error, bytes.to_vec()).await;
                                                None
                                            }
                                        };
                                        if let Some(answer) = answer {
                                            respond(&mut stream, &frame, json!({"result":answer})).await;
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
            calls,
            call_targets,
            received,
            warm_ups,
            warm_received,
            consumer,
            task,
        }
    }

    async fn expire_verdict(&self) {
        self.received.notified().await;
        Self::advance_past_deadline().await;
    }

    async fn expire_call(&self, count: usize) {
        while self.calls.lock().unwrap().len() < count {
            self.received.notified().await;
        }
        Self::advance_past_deadline().await;
    }

    async fn advance_past_deadline() {
        // A pending blocking task prevents Tokio from advancing past the verdict deadline
        // while the fake daemon and client are waiting on real socket I/O.
        let (resume, paused) = tokio::sync::oneshot::channel::<()>();
        let keep_clock_paused = tokio::task::spawn_blocking(move || {
            let _ = paused.blocking_recv();
        });
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(300)).await;
        tokio::time::resume();
        drop(resume);
        keep_clock_paused.await.unwrap();
    }
}

type BudgetResponder = Arc<dyn Fn(&Value, &Value) -> Reply + Send + Sync>;

enum Reply {
    Now(Value),
    Apply(Box<dyn FnOnce(&Value) -> Reply + Send>),
    Repeat(BudgetResponder),
    Lookup {
        previous: usize,
        hit: Value,
        miss: Value,
    },
    StrictRepeat {
        previous: Option<usize>,
        covered: Value,
    },
    Wait(tokio::sync::oneshot::Receiver<Value>),
    Never,
    Deferred(Value),
    FlushDeferred(Value),
    Wire(&'static [u8]),
    WaitWire(tokio::sync::oneshot::Receiver<()>, &'static [u8]),
    Refuse(&'static str),
    RefuseWire(&'static [u8]),
}

pub(in crate::routing_v1) fn running_owner() -> Value {
    json!([{"module_id":BUDGET_MODULE,"state":"running","capabilities":{"provides":["budget/v1"]},"roles":[],"control_ops":[]}])
}

/// A Spending Tracker that can look for the hold of a run that moves.
fn searching_owner() -> Value {
    unpriced_tests::owner_with(&[cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY])
}

/// A Spending Tracker that also compares a placement with an earlier one.
fn strict_owner() -> Value {
    unpriced_tests::owner_with(&[
        cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
    ])
}

fn unused_release_owner(mut modules: Value) -> Value {
    modules[0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!(
            cortexkit_role_budget::BUDGET_RELEASE_UNUSED_CAPABILITY
        ));
    modules
}

fn unused_release_body(marked: bool) -> Value {
    let mut body = json!({"method":"budget.release", "params":{"hold_id":HOLD}});
    if marked {
        body["params"]["nothing_sent"] = json!(true);
    }
    body
}

const FINAL_ON_RESUME: &str = "account-final-on-resume/v1";

/// A route of `module` whose program says what it can read when it opens it.
async fn bind_reader(harness: &Arc<Harness>, module: &str, capabilities: &[&str]) -> Route {
    let channel = harness.reserve_channel();
    let bind = json!({
        "op":"route.bind", "route_channel":channel, "epoch":1,
        "target":{"kind":"management_surface","module_id":DEFAULT_MODULE_ID},
        "identity":{"project_root":cortexkit_test_support::scratch_root(),
            "harness":"strict-spending","session":format!("session-{channel}")},
        "principal":reserved(module),
        "consumer_capabilities":capabilities,
    });
    harness.bind_frame(bind, channel, 1).await
}

pub(in super::super) async fn bind_with_unsettled_tracker(
    harness: &Arc<Harness>,
    module: &str,
) -> (Route, impl Fn() -> usize) {
    let owner = Provider::script_tracking_bindings(
        harness,
        wait_answer_tests::capable(),
        vec![Reply::Now(first_wait_tests::wait(json!(450)))],
    )
    .await;
    let runner = bind_reader(harness, module, &first_wait_tests::DECLARATIONS).await;
    (runner, move || owner.calls.lock().unwrap().len())
}

/// The runner of [`setup`] on a route that can carry a strict placement.
async fn strict_runner(subject: &KitSubject) -> Route {
    bind_reader(&subject.harness(), fixture::RUNNER_ONE, &[FINAL_ON_RESUME]).await
}

async fn setup(paid: bool, one: bool) -> (KitSubject, Route) {
    setup_with_harness(Harness::new("spend-limit"), paid, one).await
}

async fn setup_with_harness(harness: Arc<Harness>, paid: bool, one: bool) -> (KitSubject, Route) {
    let subject = KitSubject {
        observe_blocks: Mutex::new(false),
        media: Mutex::new(Default::default()),
        harness: Mutex::new(harness),
    };
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    let mut catalog = fixture::continue_catalog();
    if one {
        catalog
            .accounts
            .retain(|account| account.account_id == "account-1");
    }
    if paid {
        // The route must be pay-per-use for the spending check to apply to its API keys.
        catalog
            .models
            .iter_mut()
            .find(|model| model.route_key() == fixture::HOLD_FIRST)
            .unwrap()
            .priced_per_token = true;
        for account in &mut catalog.accounts {
            account.method = "apikey".into();
        }
    }
    subject.configure_catalog(&catalog).await.unwrap();
    let runner = subject
        .harness()
        .bind(reserved(fixture::RUNNER_ONE), None)
        .await;
    (subject, runner)
}

fn request(id: &str) -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
        "conversation_key":id,"admission_id":id,"initial_input_bytes":4096})
}

fn on_account_surface(mut params: Value, caller_bearing: bool) -> Value {
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    params
}

/// A side question shares the parent's key, not its spending reservation.
#[tokio::test]
async fn a_paid_side_question_gets_its_own_hold_and_replays_it() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(allow()),
            Some(json!({
                "decision":"allow", "hold_id":"example-child", "hold_expires_at_ms":EXPIRES
            })),
        ],
    )
    .await;
    let (parent, _) = start_continuation(&runner, "fixture-parent").await;
    assert_eq!(parent["budget_hold"]["hold_id"], HOLD);
    let mut child = request("fixture-child");
    child["fork_of"] = json!({"admission_id":"fixture-parent"});
    child["hold_wait_max_s"] = json!(0);
    let (ty, answer) = runner.call("route.account_for", &child).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        answer["result"]["account"]["credential_id"],
        parent["account"]["credential_id"]
    );
    assert_eq!(
        answer["result"]["budget_hold"],
        json!({"hold_id":"example-child","expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    assert_eq!(runner.call("route.account_for", &child).await.1, answer);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    for (call, id) in calls.iter().zip(["fixture-parent", "fixture-child"]) {
        assert_eq!(call["method"], "budget.verdict");
        assert_eq!(call["params"]["request_id"], id);
        assert_eq!(
            call["params"]["credential_id"],
            parent["account"]["credential_id"]
        );
        assert!(call["params"].get("hold_id").is_none());
    }
}

#[tokio::test]
async fn paid_admission_returns_budget_hold_and_replays() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({
            "decision":"allow","hold_id":HOLD,"hold_expires_at_ms":EXPIRES
        }))],
    )
    .await;
    let request = request("fixture-paid-admission");
    let (ty, answer) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["method"], "apikey", "{answer}");
    assert_eq!(
        answer["result"]["budget_hold"],
        json!({"hold_id":HOLD,"expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    let (_, replay) = runner.call("route.account_for", &request).await;
    assert_eq!(replay, answer);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    let ask = &calls[0]["params"];
    assert_eq!(ask["request_id"], request["admission_id"]);
    assert_eq!(
        ask["decision_id"],
        answer["result"]["reason"]["decision_id"]
    );
    assert_eq!(
        ask["credential_id"],
        answer["result"]["account"]["credential_id"]
    );
    assert_eq!(ask["kind"], "model");
    assert!(ask["est_cost_nanos"].as_u64().unwrap() > 0);
}

fn limit() -> Value {
    json!({"scope":"overall","period":"day","limit_nanos":1_000_000,"spent_nanos":1_000_000,"resets_at_ms":EXPIRES})
}

pub(super) fn allow() -> Value {
    json!({"decision":"allow","hold_id":HOLD,"hold_expires_at_ms":EXPIRES})
}

fn no_admission(subject: &KitSubject, id: &str) {
    let harness = subject.harness();
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    assert!(harness
        .store()
        .v1_admission(&principal, id)
        .unwrap()
        .is_none());
    assert!(harness
        .store()
        .account_read(|tx| tx.admission(&principal, id))
        .unwrap()
        .is_none());
    assert!(harness
        .store()
        .account_decisions("serve", 20)
        .unwrap()
        .into_iter()
        .all(|row| row.admission_id.as_deref() != Some(id)));
}

#[tokio::test]
async fn paid_admission_omits_hold_when_budget_allows_without_one() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"allow"}))],
    )
    .await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-unreserved"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn paid_admission_refusal_does_not_leave_a_reservation() {
    let (subject, runner) = setup(true, true).await;
    subject
        .configure_account_concurrency("account-1", 1)
        .await
        .unwrap();
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(json!({"decision":"refuse","limit":limit()})),
            Some(json!({"decision":"refuse","limit":limit()})),
            Some(allow()),
        ],
    )
    .await;
    let refused = request("fixture-refused");
    let (ty, answer) = runner.call("route.account_for", &refused).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached");
    assert_eq!(answer["detail"], json!({"limit":limit()}));
    no_admission(&subject, "fixture-refused");
    assert_eq!(runner.call("route.account_for", &refused).await.1, answer);
    let (ty, after) = runner
        .call("route.account_for", &request("fixture-after-refusal"))
        .await;
    assert_eq!(
        ty,
        FrameType::Response,
        "the refused admission did not keep the only slot: {after}"
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

// cortexkit-role-budget 0.1.1 decodes a scope or period this build doesn't know
// instead of failing the whole verdict, so a refusal from a later Spending
// Tracker still refuses, with its limit passed through unchanged.
#[tokio::test]
async fn refusal_with_an_unknown_scope_and_period_still_refuses_verbatim() {
    let (subject, runner) = setup(true, true).await;
    let later = json!({"scope":"team","id":"fixture-team","period":"fortnight",
        "limit_nanos":1_000_000,"spent_nanos":1_000_000,"resets_at_ms":EXPIRES});
    let _owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"refuse","limit":later}))],
    )
    .await;
    let (ty, refused) = runner
        .call("route.account_for", &request("fixture-later-scope"))
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    assert_eq!(refused["detail"], json!({"limit":later}));
    no_admission(&subject, "fixture-later-scope");
}

// budget/v1's repeat rule checks a refused request again, so a run paused at
// admission resumes once the person raises the limit, without a new admission id.
#[tokio::test]
async fn refused_admission_asks_the_owner_again_under_the_same_request_id() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(json!({"decision":"refuse","limit":limit()})),
            Some(allow()),
        ],
    )
    .await;
    let request = request("fixture-raised-limit");
    let (ty, refused) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    let (ty, admitted) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[1]["method"], "budget.verdict");
    assert_eq!(calls[0]["params"]["request_id"], request["admission_id"]);
    assert_eq!(calls[1]["params"]["request_id"], request["admission_id"]);
}

#[tokio::test]
async fn pending_card_rechecks_the_exact_same_budget_request() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(json!({
                "decision":"pending","limit":limit(),"card_id":"fixture-card"
            })),
            Some(allow()),
        ],
    )
    .await;
    let request = request("fixture-pending");
    let (ty, pending) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Error, "{pending}");
    assert_eq!(pending["code"], "spend_limit_reached");
    assert_eq!(
        pending["detail"],
        json!({"limit":limit(),"card_id":"fixture-card"})
    );
    no_admission(&subject, "fixture-pending");
    let (ty, admitted) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
}

/// The id under which the move of [`start_continuation`] extends the run's hold.
fn continuation_extension(run: &str, ask: &Value) -> String {
    paid_move_tests::extension_id(
        run,
        "continuation",
        "fixture-move",
        ask,
        ask["est_cost_nanos"].as_u64(),
    )
}

async fn start_continuation(runner: &Route, id: &str) -> (Value, Value) {
    start_continuation_from(runner, id, &request(id)).await
}

async fn start_continuation_from(runner: &Route, id: &str, admission: &Value) -> (Value, Value) {
    let (ty, offered) = runner.call("route.account_for", admission).await;
    assert_eq!(ty, FrameType::Response, "{offered}");
    let original = &offered["result"];
    let (ty, started) = runner.call("route.account_observe", &json!({"kind":"admission_started","event_id":"fixture-started","admission_id":id,"run_id":id})).await;
    assert_eq!(ty, FrameType::Response, "{started}");
    let request = json!({"mode":"continue", "admission_id":id,"run_id":id,"conversation_key":id,
        "previous_decision_id":original["reason"]["decision_id"],"selection_id":"fixture-move",
        "exhausted":{"credential_id":original["account"]["credential_id"],"account":original["account"]["account_id"],
            "limit_window":"signed_out","observed_at_ms":crate::now_ms()}});
    (original.clone(), request)
}

#[tokio::test]
async fn reserved_amount_is_read_but_not_forwarded_to_older_runners() {
    let (subject, runner) = setup(true, false).await;
    let mut total = limit();
    total["spent_nanos"] = json!(800_000);
    let mut detailed = total.clone();
    detailed["held_nanos"] = json!(600_000);
    detailed["later_member"] = json!(1);
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(json!({"decision":"refuse", "limit":detailed})),
            Some(allow()),
            Some(json!({"decision":"pending", "limit":detailed, "card_id":"fixture-card"})),
        ],
    )
    .await;
    let (ty, refused) = runner
        .call("route.account_for", &request("fixture-held"))
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    assert_eq!(refused["detail"], json!({"limit":total}));
    let (_, continuation) = start_continuation(&runner, "fixture-held-move").await;
    let (ty, held) = runner.call("route.account_for", &continuation).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(
        held["result"],
        json!({"kind":"hold", "routing_code":"spend_limit_reached",
        "detail":{"limit":total, "card_id":"fixture-card"}, "until_ms":EXPIRES})
    );
    assert_eq!(
        runner.call("route.account_for", &continuation).await.1,
        held
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn paid_continuation_extends_original_hold_and_caches_a_refused_move() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(allow()),
            Some(json!({"decision":"refuse","limit":limit()})),
        ],
    )
    .await;
    let id = "fixture-continued";
    let (original, request) = start_continuation(&runner, id).await;
    assert_eq!(original["budget_hold"]["hold_id"], HOLD);
    let (ty, held) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(
        held["result"],
        json!({"kind":"hold","routing_code":"spend_limit_reached",
        "detail":{"limit":limit()},"until_ms":EXPIRES})
    );
    assert_eq!(runner.call("route.account_for", &request).await.1, held);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    let proposed = &calls[1]["params"];
    assert_eq!(proposed["hold_id"], HOLD);
    assert_ne!(
        proposed["credential_id"],
        original["account"]["credential_id"]
    );
    assert_ne!(proposed["decision_id"], original["reason"]["decision_id"]);
    assert_eq!(proposed["request_id"], continuation_extension(id, proposed));
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    no_admission(
        &subject,
        &super::super::budget::continuation_id(&principal, "fixture-move"),
    );
}

#[tokio::test]
async fn carded_continuation_does_not_change_the_original_admission_replay() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(allow()),
            Some(json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})),
        ],
    )
    .await;
    let id = "fixture-carded-continuation-replay";
    let (original, continuation) = start_continuation(&runner, id).await;
    let (ty, held) = runner.call("route.account_for", &continuation).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(held["result"]["detail"]["card_id"], "fixture-card");

    let (ty, replay) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{replay}");
    assert_eq!(replay["result"], original);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        2,
        "the replay asked for another verdict: {calls:?}"
    );
    let ask = &calls[1]["params"];
    assert_eq!(ask["request_id"], continuation_extension(id, ask));
}

#[tokio::test]
async fn fresh_continuation_selection_rechecks_the_existing_card_under_the_run_id() {
    let (subject, _) = setup(true, false).await;
    let runner = strict_runner(&subject).await;
    let card = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
    let owner = Provider::register(
        &subject.harness(),
        strict_owner(),
        vec![
            Some(json!({"decision":"allow"})),
            // Nothing is held for the run yet.
            Some(json!({"decision":"allow"})),
            Some(card),
            Some(allow()),
        ],
    )
    .await;
    let id = "fixture-awaiting-move";
    let (original, first) = start_continuation(&runner, id).await;
    assert!(original.get("budget_hold").is_none());
    let (ty, held) = runner.call("route.account_for", &first).await;
    assert_eq!(ty, FrameType::Response, "{held}");
    assert_eq!(held["result"]["detail"]["card_id"], "fixture-card");
    assert_eq!(held["result"]["routing_code"], "spend_limit_reached");
    let mut second = first.clone();
    second["selection_id"] = json!("fixture-recheck-move");
    let (ty, offered) = runner.call("route.account_for", &second).await;
    assert_eq!(ty, FrameType::Response, "{offered}");
    assert_eq!(offered["result"]["kind"], "offer", "{offered}");
    assert_eq!(runner.call("route.account_for", &first).await.1, held);
    assert_eq!(runner.call("route.account_for", &second).await.1, offered);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_eq!(
        calls[2], calls[3],
        "recheck asks the existing card's exact question"
    );
    assert_eq!(calls[3]["params"]["request_id"], id);
    assert_eq!(
        calls[3]["params"]["decision_id"],
        offered["result"]["decision_id"]
    );
    assert!(calls[3]["params"].get("hold_id").is_none());
}

#[tokio::test]
async fn subscription_admission_does_not_call_the_budget_provider() {
    let (subject, runner) = setup(false, true).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![]).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-subscription"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["method"], "oauth");
    assert!(answer["result"].get("budget_hold").is_none());
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn absent_budget_owner_proceeds_and_warns_once() {
    let (subject, runner) = setup(true, true).await;
    let mut modules = running_owner();
    modules[0]["state"] = json!("stopped");
    let owner = Provider::register(&subject.harness(), modules, vec![]).await;
    for id in ["fixture-outage-first", "fixture-outage-second"] {
        let (ty, answer) = runner.call("route.account_for", &request(id)).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"].get("budget_hold").is_none());
    }
    assert!(owner.calls.lock().unwrap().is_empty());
    let warnings = crate::logging::take_operator_warnings();
    assert!(
        warnings
            .iter()
            .all(|line| !line.starts_with("routing refused an account call:")),
        "a rolled-back proposal is not a refusal: {warnings:?}"
    );
    assert_eq!(
        warnings
            .iter()
            .filter(|line| line.contains("WARN: budget/v1 owner unavailable"))
            .count(),
        1,
        "{warnings:?}"
    );
}

#[tokio::test]
async fn paid_admission_proceeds_before_the_catalog_consumer_is_available() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    harness.credentials().lock().unwrap().connection_file_path =
        Some(harness.dir.join("not-yet-connected.json"));
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-before-catalog"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    let warnings = crate::logging::take_operator_warnings();
    assert_eq!(
        warnings
            .iter()
            .filter(|line| line.contains("WARN: budget/v1 owner unavailable"))
            .count(),
        1,
        "{warnings:?}"
    );
}

#[tokio::test]
async fn non_answering_budget_owner_proceeds_at_the_deadline_and_logs_recovery() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![None, Some(json!({"decision":"allow"}))],
    )
    .await;
    let params = request("fixture-timeout");
    let ((ty, answer), ()) = tokio::join!(
        runner.call("route.account_for", &params),
        owner.expire_verdict(),
    );
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    let warnings = crate::logging::take_operator_warnings();
    assert_eq!(
        warnings
            .iter()
            .filter(|line| line.contains("WARN: budget/v1 owner unavailable"))
            .count(),
        1,
        "{warnings:?}"
    );
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-recovered"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    let infos = crate::logging::take_operator_infos();
    assert_eq!(
        infos
            .iter()
            .filter(|line| line.contains("INFO: budget/v1 owner is answering again"))
            .count(),
        1,
        "{infos:?}"
    );
}

#[tokio::test]
async fn changed_paid_login_releases_the_first_hold_and_does_not_admit() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = setup(true, false).await;
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![Reply::Wait(waiting), Reply::Now(json!({"released":true}))],
    )
    .await;
    let id = "fixture-changed-placement";
    let params = request(id);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        let chosen = owner.calls.lock().unwrap()[0]["params"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned();
        no_admission(&subject, id);
        withdraw_credential(&subject, &chosen);
        verdict.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .unwrap()
            .contains("login changed"),
        "{answer}"
    );
    no_admission(&subject, id);
    wait_for_release_dispatch(&owner.received, &owner.calls).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
}

async fn wait_for_release_dispatch<T>(received: &tokio::sync::Notify, calls: &Mutex<Vec<T>>) {
    // The refusal waits for the exclusion to commit, not for the release RPC.
    tokio::time::timeout(Duration::from_secs(30), async {
        while calls.lock().unwrap().len() < 2 {
            received.notified().await;
        }
    })
    .await
    .expect("the spending owner did not receive the release");
}

fn withdraw_credential(subject: &KitSubject, chosen: &str) {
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
            view: "fixture-changed-credentials".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
}
