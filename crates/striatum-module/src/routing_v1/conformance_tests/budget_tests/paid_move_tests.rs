//! A run moves to another key that is paid by use while routing doesn't know the
//! run's hold: routing was restarted, or an answer of the Spending Tracker got
//! lost. The tracker answers a repeated request id with the hold it has, whatever
//! login the question names, so only a question of its own checks the new key.

use super::account_change_tests::{key_refused, started, under_pin};
use super::*;
use sha2::{Digest, Sha256};

mod approval_bound_tests;
mod approval_index_tests;
mod approval_resolution_tests;
mod bound_hold_tests;
mod choice_card_tests;
mod first_wait_tests;
mod generation_tests;
mod issuer_tests;
mod recovered_hold_tests;
mod run_return_tests;
mod scoped_move_tests;
mod spending_retention_tests;
mod strict_placement_tests;
mod superseded_lookup_tests;
mod unsettled_replay_tests;

const RUN: &str = "fixture-run";
const SILENT: Reply = Reply::Refuse("internal");

#[derive(Clone, Copy, Debug, PartialEq)]
enum Form {
    Continue,
    Reassign,
    /// A reassignment that names its caller goes to another handler.
    CallerBearing,
}
use Form::*;

const FORMS: [Form; 3] = [Continue, Reassign, CallerBearing];

fn no_hold() -> Value {
    json!({"decision":"allow"})
}

fn refuse() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

fn card() -> Value {
    json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})
}

fn has_released() -> Value {
    json!({"released":true})
}

fn principal() -> String {
    format!("reserved:{}", fixture::RUNNER_ONE)
}

/// The form that `test-vectors/route-budget-requests-v1.1/README.md` gives the id
/// under which a move extends the run's hold,
/// written out here so that a change of it fails.
pub(super) fn extension_id(
    run: &str,
    kind: &str,
    step: &str,
    ask: &Value,
    nanos: Option<u64>,
) -> String {
    let mut parts: Vec<_> = [
        "striatum/budget-move/v1",
        &principal(),
        run,
        kind,
        step,
        ask["credential_id"].as_str().unwrap(),
        ask["hold_id"].as_str().unwrap(),
    ]
    .map(|part| part.as_bytes().to_vec())
    .into_iter()
    .collect();
    for optional in [
        ask["agent_id"].as_str().map(|id| id.as_bytes().to_vec()),
        ask["project_id"].as_str().map(|id| id.as_bytes().to_vec()),
        nanos.map(|cost| cost.to_le_bytes().to_vec()),
    ] {
        match optional {
            None => parts.push(vec![0]),
            Some(bytes) => parts.extend([vec![1], bytes]),
        }
    }
    // These fixtures use standard speed, on a key that pays per call.
    parts.extend([b"standard".to_vec(), vec![0]]);
    let bytes: Vec<_> = parts
        .into_iter()
        .flat_map(|part| (part.len() as u64).to_le_bytes().into_iter().chain(part))
        .collect();
    format!("move-{:x}", Sha256::digest(bytes))
}

async fn three_keys() -> (KitSubject, Route) {
    let (subject, _) = setup(true, false).await;
    let mut catalog = fixture::continue_catalog();
    catalog
        .models
        .iter_mut()
        .find(|model| model.route_key() == fixture::HOLD_FIRST)
        .unwrap()
        .priced_per_token = true;
    for account in &mut catalog.accounts {
        account.method = "apikey".into();
    }
    let mut third = catalog.accounts[0].clone();
    third.account_id = "account-3".into();
    third.credential_id = "credential-3".into();
    catalog.accounts.push(third);
    subject.configure_catalog(&catalog).await.unwrap();
    let runner = subject
        .harness()
        .bind(reserved(fixture::RUNNER_ONE), None)
        .await;
    (subject, runner)
}

async fn tracker(subject: &KitSubject, answers: Vec<Reply>) -> Provider {
    Provider::script(&subject.harness(), searching_owner(), answers).await
}

/// A tracker and a route of the runner that both know strict placements. Only
/// they may place money for a move whose run has no hold.
async fn strict_pair(subject: &KitSubject, answers: Vec<Reply>) -> (Route, Provider) {
    let owner = Provider::script(&subject.harness(), strict_owner(), answers).await;
    (strict_runner(subject).await, owner)
}

/// Nothing that the spending checks keep in memory outlives a restart.
fn restart(subject: &KitSubject, owner: &Provider) {
    restart_with(subject, owner, &searching_owner());
}

fn restart_with(subject: &KitSubject, owner: &Provider, modules: &Value) {
    let shared = subject.harness().credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.spending_tracker = Default::default();
    credentials
        .spending_tracker
        .replace_catalog(modules, &owner.consumer);
}

/// Start the run on its first key, and return the request that moves it away.
async fn start(runner: &Route, form: Form) -> (Value, Value) {
    if form == Continue {
        return start_continuation(runner, RUN).await;
    }
    let first = started(runner).await;
    key_refused(runner, &first).await;
    let mut moved = under_pin("fixture-moved", "reassign", &first);
    if form == CallerBearing {
        moved["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    (first, moved)
}

/// The next attempt at the move. A continuation that got an answer is asked
/// again under a new selection; a refused reassignment keeps its admission id.
fn again(form: Form, params: &Value, attempt: usize) -> Value {
    let mut params = params.clone();
    if form == Continue {
        params["selection_id"] = json!(format!("fixture-move-{attempt}"));
    }
    params
}

fn extension(form: Form, params: &Value, ask: &Value) -> String {
    let (kind, step) = match form {
        Continue => ("continuation", &params["selection_id"]),
        _ => ("reassignment", &params["admission_id"]),
    };
    extension_id(
        RUN,
        kind,
        step.as_str().unwrap(),
        ask,
        Some(ask["est_cost_nanos"].as_u64().unwrap()),
    )
}

async fn refused(runner: &Route, form: Form, params: &Value) -> Value {
    let (ty, answer) = runner.call("route.account_for", params).await;
    if form == Continue {
        assert_eq!(ty, FrameType::Response, "{form:?}: {answer}");
        assert_eq!(answer["result"]["kind"], "hold", "{form:?}: {answer}");
        assert_eq!(
            answer["result"]["routing_code"], "spend_limit_reached",
            "{answer}"
        );
        return answer["result"]["detail"].clone();
    }
    assert_eq!(ty, FrameType::Error, "{form:?}: {answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{form:?}: {answer}");
    answer["detail"].clone()
}

async fn granted(runner: &Route, form: Form, params: &Value) -> Value {
    let (ty, answer) = runner.call("route.account_for", params).await;
    assert_eq!(ty, FrameType::Response, "{form:?}: {answer}");
    if form == Continue {
        assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    }
    answer["result"].clone()
}

pub(super) async fn grant_after_recovering_unrecorded_hold() {
    let (subject, runner) = setup(true, false).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(allow()),
            Reply::Now(allow()),
        ],
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    assert!(recovered_hold_tests::records(&subject).is_empty());
    granted(&runner, Continue, &params).await;
    let questions = calls(&owner);
    assert_eq!(questions.len(), 3, "{questions:?}");
    looks_for_hold(&questions[1]);
    assert_eq!(questions[2]["params"]["hold_id"], HOLD);
    let recovered = recovered_hold_tests::records(&subject);
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].hold_id.as_deref(), Some(HOLD));
}

fn login_changed((ty, answer): &(FrameType, Value)) {
    assert_eq!(*ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
}

fn calls(owner: &Provider) -> Vec<Value> {
    owner.calls.lock().unwrap().clone()
}

fn releases(owner: &Provider) -> usize {
    let released = json!({"method":"budget.release","params":{"hold_id":HOLD}});
    let calls = calls(owner);
    let of_any = calls
        .iter()
        .filter(|call| call["method"] == "budget.release");
    assert!(of_any.clone().all(|call| *call == released), "{calls:?}");
    of_any.count()
}

async fn finish(runner: &Route, id: &str, event: &str) {
    let (ty, answer) = runner
        .call(
            "route.account_observe",
            &json!({"kind":"run_finished","event_id":event,"admission_id":id}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

/// The question that looks for the run's hold names nothing that the tracker
/// could check or reserve for a key.
fn looks_for_hold(call: &Value) {
    assert_eq!(call["method"], "budget.verdict", "{call}");
    let ask = &call["params"];
    assert_eq!(ask["request_id"], RUN, "{ask}");
    assert_eq!(ask["kind"], "model", "{ask}");
    assert_eq!(ask["est_cost_nanos"], 0, "{ask}");
    assert_eq!(ask["card"], "never", "{ask}");
    for left_out in [
        "credential_id",
        "hold_id",
        "max_cost_nanos",
        "media",
        "est_covers",
    ] {
        assert!(ask.get(left_out).is_none(), "{left_out}: {ask}");
    }
}

fn checks_new_key(call: &Value, first: &Value) {
    let ask = &call["params"];
    assert!(ask["credential_id"].is_string(), "{ask}");
    assert_ne!(
        ask["credential_id"], first["account"]["credential_id"],
        "{ask}"
    );
    assert!(ask["est_cost_nanos"].as_u64().unwrap() > 0, "{ask}");
    assert!(ask.get("card").is_none(), "its own card policy: {ask}");
}

/// The tracker returns the old key's hold for the run's id. That is no answer
/// about the new key, whose limit refuses the move.
#[tokio::test]
async fn a_hold_found_after_a_restart_doesnt_hide_the_new_keys_limit() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = tracker(
            &subject,
            vec![
                Reply::Now(allow()),
                Reply::Now(allow()),
                Reply::Now(refuse()),
                Reply::Now(allow()),
            ],
        )
        .await;
        let (first, params) = start(&runner, form).await;
        restart(&subject, &owner);
        let detail = refused(&runner, form, &params).await;
        assert_eq!(detail, json!({"limit":limit()}), "{form:?}");
        if form != Continue {
            no_admission(&subject, "fixture-moved");
        }
        let asked = calls(&owner);
        assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
        looks_for_hold(&asked[1]);
        checks_new_key(&asked[2], &first);
        let ask = &asked[2]["params"];
        assert_eq!(ask["hold_id"], HOLD);
        assert_eq!(ask["request_id"], extension(form, &params, ask));

        // The hold is known again, so the next attempt only asks about the key.
        let params = again(form, &params, 2);
        let answer = granted(&runner, form, &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 4, "{form:?}: {asked:?}");
        assert_eq!(asked[3]["params"]["hold_id"], HOLD);
        if form == Continue {
            assert_eq!(answer["credential_id"], asked[3]["params"]["credential_id"]);
        } else {
            assert_eq!(answer["budget_hold"], first["budget_hold"]);
            assert_eq!(
                asked[3]["params"]["request_id"], asked[2]["params"]["request_id"],
                "the same move onto the same key"
            );
        }
    }
}

/// A limit can stand on the new key alone. Without a hold to extend, that key
/// is asked about under the run's id, where the run's cost is matched.
#[tokio::test]
async fn a_move_without_a_hold_asks_about_the_new_key_under_the_runs_id() {
    for form in FORMS {
        for limited in [false, true] {
            let (subject, _) = setup(true, false).await;
            let (runner, owner) = strict_pair(
                &subject,
                vec![
                    Reply::Now(no_hold()),
                    Reply::Now(no_hold()),
                    Reply::Now(if limited { refuse() } else { allow() }),
                ],
            )
            .await;
            let (first, params) = start(&runner, form).await;
            if limited {
                refused(&runner, form, &params).await;
            } else {
                let answer = granted(&runner, form, &params).await;
                if form != Continue {
                    assert_eq!(answer["budget_hold"]["hold_id"], HOLD);
                }
            }
            let asked = calls(&owner);
            assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
            looks_for_hold(&asked[1]);
            checks_new_key(&asked[2], &first);
            assert_eq!(asked[2]["params"]["request_id"], RUN);
            assert!(asked[2]["params"].get("hold_id").is_none());
        }
    }
}

const INHERITED: &str = "fixture-inherited";

async fn scoped_head(subject: &KitSubject, reference: &str) -> Route {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    super::super::super::consumers::replace_catalog(&json!([{
        "module_id":"fixture-head-host","nonce_verified":true,"provides":["agent-host/v1"]
    }]));
    let mut attributes = ScopeAttributes::default();
    attributes.agent_id = Some(format!("{reference}-agent"));
    let owner = serde_json::from_value(reserved("fixture-head-host")).unwrap();
    let mut scope = json!(ScopeStamp::new(owner, reference, 1, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(attributes));
    scope["project_id"] = json!("fixture-head-project");
    let harness = subject.harness();
    let channel = harness.reserve_channel();
    harness.bind_frame(json!({
        "op":"route.bind","route_channel":channel,"epoch":1,
        "target":{"kind":"management_surface","module_id":DEFAULT_MODULE_ID},
        "identity":{"project_root":cortexkit_test_support::scratch_root(),"harness":"inherited-spending","session":"fixture-session"},
        "principal":reserved("fixture-head-relay"),
        "scope":scope
    }), channel, 1).await
}

async fn start_inherited_hold(runner: &Route, renew: bool) -> (Value, Value) {
    let first = started(runner).await;
    if !renew {
        key_refused(runner, &first).await;
    }
    let mode = if renew { "renew" } else { "reassign" };
    let inherited = granted(runner, Reassign, &under_pin(INHERITED, mode, &first)).await;
    assert_eq!(inherited["budget_hold"], first["budget_hold"]);
    assert_eq!(inherited["account"] == first["account"], renew);
    let (frame, started) = runner.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"fixture-inherited-start","admission_id":INHERITED,
        "run_id":INHERITED
    })).await;
    assert_eq!(frame, FrameType::Response, "{started}");
    assert_eq!(started["result"]["observation"]["bound"], true, "{started}");
    (first, inherited)
}

async fn move_from_inherited(runner: &Route, inherited: &Value, form: Form) -> Value {
    if form == Continue {
        return json!({"mode":"continue", "admission_id":INHERITED, "run_id":INHERITED,
        "conversation_key":RUN, "previous_decision_id":inherited["reason"]["decision_id"],
        "selection_id":"fixture-inherited-move", "exhausted":{
            "credential_id":inherited["account"]["credential_id"], "account":inherited["account"]["account_id"],
            "limit_window":"signed_out", "observed_at_ms":crate::now_ms()
        }});
    }
    let (frame, answer) = runner
        .call(
            "route.account_observe",
            &json!({
                "kind":"credential_refused","event_id":"fixture-inherited-key-refused",
                "admission_id":INHERITED,"provider_code":"billing_exhausted",
                "credential_id":inherited["account"]["credential_id"]
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    let mut params = under_pin("fixture-inherited-move", "reassign", inherited);
    if form == CallerBearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    params
}

async fn shared_hold_after_restart(form: Form, renew: bool, expired: bool) {
    let _held_replies = HeldReplyTimeout::extend();
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = if renew {
        setup(true, false).await
    } else {
        three_keys().await
    };
    let runner = if renew {
        scoped_head(&subject, "fixture-head").await
    } else {
        runner
    };
    let mut initial = allow();
    initial["hold_expires_at_ms"] = json!(now + 1_000);
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let mut replies = Vec::new();
    let decoy_hold = "fixture-other-hold";
    if renew {
        let mut decoy = initial.clone();
        decoy["hold_id"] = json!(decoy_hold);
        replies.extend([Reply::Now(decoy.clone()), Reply::Now(decoy)]);
    }
    replies.extend([
        Reply::Now(initial.clone()),
        Reply::Now(initial.clone()),
        Reply::Wait(waiting),
        Reply::Now(refuse()),
    ]);
    if !expired {
        replies.push(Reply::Now(refuse()));
    }
    // Without the expired hold the move has to place one.
    let (runner, owner, modules) = if expired {
        let (runner, owner) = strict_pair(&subject, replies).await;
        (runner, owner, strict_owner())
    } else {
        (runner, tracker(&subject, replies).await, searching_owner())
    };
    if renew {
        // A different open renewal of the same scoped conversation is not
        // the predecessor and must not supply its saved hold.
        let decoy = granted(&runner, Reassign, &request("fixture-decoy")).await;
        let renewal = granted(
            &runner,
            Reassign,
            &under_pin("fixture-decoy-renewed", "renew", &decoy),
        )
        .await;
        assert_eq!(renewal["budget_hold"]["hold_id"], decoy_hold);
    }
    let (_, inherited) = start_inherited_hold(&runner, renew).await;
    assert_eq!(inherited["budget_hold"]["hold_id"], HOLD);
    let prior = if renew { 4 } else { 2 };
    restart_with(&subject, &owner, &modules);
    let _later = expired.then(|| crate::InjectedClock::set(now + 1_000));
    let params = move_from_inherited(&runner, &inherited, form).await;
    let (detail, ()) = tokio::join!(refused(&runner, form, &params), async {
        while owner.calls.lock().unwrap().len() <= prior {
            owner.received.notified().await;
        }
        let ask = &calls(&owner)[prior]["params"];
        assert_eq!(ask["request_id"], INHERITED);
        assert!(ask.get("hold_id").is_none(), "{ask}");
        // The issuer can affirm the shared hold under the new admission, or
        // report that there is no longer a hold to extend.
        verdict
            .send(if expired { no_hold() } else { initial })
            .unwrap();
    });
    assert_eq!(detail, json!({"limit":limit()}));
    let asked = calls(&owner);
    assert_eq!(asked.len(), prior + 2, "{asked:?}");
    assert_eq!(releases(&owner), 0);
    let ask = asked.last().unwrap();
    checks_new_key(ask, &inherited);
    let ask = &ask["params"];
    assert!(ask.get("est_covers").is_none(), "{ask}");
    if expired {
        assert_eq!(ask["request_id"], INHERITED);
        assert!(ask.get("hold_id").is_none(), "{ask}");
    } else {
        assert_eq!(ask["hold_id"], HOLD);
        assert_ne!(ask["request_id"], INHERITED, "{ask}");
        assert_ne!(ask["request_id"], "fixture-inherited-move", "{ask}");
        assert_ne!(ask["request_id"], RUN, "{ask}");
        if renew {
            assert_eq!(ask["agent_id"], "fixture-head-agent", "{ask}");
            assert_eq!(ask["project_id"], "fixture-head-project", "{ask}");
        }
    }
    if form != Continue {
        no_admission(&subject, "fixture-inherited-move");
    }
    if !expired {
        // The hold remains known, but its id still does not allow the move.
        // The scripted second verdict must refuse it again for the new key.
        let retry = again(form, &params, 2);
        assert_eq!(refused(&runner, form, &retry).await, detail);
        let asked = calls(&owner);
        assert_eq!(asked.len(), prior + 3, "{asked:?}");
        assert_eq!(asked[prior + 2]["params"]["hold_id"], HOLD);
        finish(&runner, INHERITED, "fixture-inherited-finished").await;
        assert_eq!(
            calls(&owner).len(),
            prior + 3,
            "the original stored grant was not replaced or released"
        );
        if form == Continue {
            let (_, closed) = runner
                .call("route.account_for", &again(form, &params, 3))
                .await;
            assert_ne!(closed["result"]["kind"], "offer", "{closed}");
            assert_eq!(
                calls(&owner).len(),
                prior + 3,
                "a closed run must not check spending"
            );
        }
    }
}

#[tokio::test]
async fn a_move_recovers_a_scoped_renewals_inherited_hold() {
    shared_hold_after_restart(Continue, true, false).await;
}

#[tokio::test]
async fn a_move_recovers_a_reassignments_inherited_hold() {
    for form in FORMS {
        shared_hold_after_restart(form, false, false).await;
    }
}

#[tokio::test]
async fn a_move_does_not_recover_an_expired_inherited_hold() {
    for form in FORMS {
        shared_hold_after_restart(form, false, true).await;
    }
}

#[tokio::test]
async fn a_late_extension_does_not_revive_a_run_with_an_inherited_hold() {
    let (subject, runner) = three_keys().await;
    check_late_extension(&subject, &runner).await;
    no_admission(&subject, "fixture-inherited-move");
}

async fn check_late_extension(subject: &KitSubject, runner: &Route) {
    let _held_replies = HeldReplyTimeout::extend();
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let owner = tracker(
        subject,
        vec![
            Reply::Now(allow()),
            Reply::Now(allow()),
            Reply::Now(allow()),
            Reply::Wait(waiting),
        ],
    )
    .await;
    let (_, inherited) = start_inherited_hold(runner, false).await;
    restart(subject, &owner);
    let params = move_from_inherited(runner, &inherited, Reassign).await;
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        while owner.calls.lock().unwrap().len() < 4 {
            owner.received.notified().await;
        }
        let asked = calls(&owner);
        assert_eq!(asked[2]["params"]["request_id"], INHERITED);
        assert!(asked[2]["params"].get("hold_id").is_none());
        assert_eq!(asked[3]["params"]["hold_id"], HOLD);
        finish(runner, INHERITED, "fixture-inherited-finished-during-move").await;
        verdict.send(allow()).unwrap();
    });
    login_changed(&answer);
    assert_eq!(
        calls(&owner).len(),
        4,
        "a late reply must not release the shared hold"
    );
}

fn list(subject: &KitSubject, view: &str, rows: Vec<cortexkit_claustrum_client::ListedCredential>) {
    let shared = subject.harness().credentials();
    shared.lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

/// Routing got the tracker's answer but couldn't record the move, so the runner
/// repeats it. Whoever repeats it for the same key must reserve nothing twice, and
/// for another key must not get the first one's answer.
#[tokio::test]
async fn a_repeated_move_keeps_its_id_for_the_same_key_only() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in FORMS {
        for same_key in [true, false] {
            let (subject, runner) = three_keys().await;
            let (verdict, waiting) = tokio::sync::oneshot::channel();
            let owner = tracker(
                &subject,
                vec![
                    Reply::Now(allow()),
                    Reply::Now(allow()),
                    Reply::Wait(waiting),
                    Reply::Now(allow()),
                    Reply::Now(if same_key { allow() } else { refuse() }),
                ],
            )
            .await;
            let (_, params) = start(&runner, form).await;
            restart(&subject, &owner);
            let rows = {
                let shared = subject.harness().credentials();
                let credentials = shared.lock().unwrap();
                credentials.listed_credentials().to_vec()
            };
            let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                while owner.calls.lock().unwrap().len() < 3 {
                    owner.received.notified().await;
                }
                let chosen = calls(&owner)[2]["params"]["credential_id"].clone();
                withdraw_credential(&subject, chosen.as_str().unwrap());
                verdict.send(allow()).unwrap();
            });
            login_changed(&answer);
            assert_eq!(releases(&owner), 0, "{form:?}: the run still needs it");

            restart(&subject, &owner);
            if same_key {
                list(&subject, "fixture-key-is-back", rows);
                granted(&runner, form, &params).await;
            } else {
                refused(&runner, form, &params).await;
            }
            let asked = calls(&owner);
            assert_eq!(asked.len(), 5, "{form:?}: {asked:?}");
            looks_for_hold(&asked[3]);
            let ids = [2, 4].map(|call: usize| {
                let ask = &asked[call]["params"];
                assert_eq!(ask["hold_id"], HOLD);
                let id = extension(form, &params, ask);
                assert_eq!(ask["request_id"], json!(id), "{form:?}");
                id
            });
            assert_eq!(ids[0] == ids[1], same_key, "{form:?}: {asked:?}");
        }
    }
}

fn set_input_rate(subject: &KitSubject, rate: f64) {
    super::pricing_tests::set_rates(
        subject,
        [Some(rate), Some(0.0)],
        &[("rate.input", rate), ("rate.output", 0.0)],
    );
}

/// A lost placement can leave the tracker with a grant that routing never used.
/// The tracker looks up the old grant by id regardless of the amount re-asked.
#[tokio::test]
async fn a_repeated_move_checks_a_changed_price_even_for_the_same_key() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in FORMS {
        for recover_first in [false, true] {
            for retry_rate in [2.0, 3.0, 1.0] {
                let (subject, runner) = three_keys().await;
                set_input_rate(&subject, 2.0);
                let (grant, waiting) = tokio::sync::oneshot::channel();
                let mut answers = vec![Reply::Now(allow())];
                if recover_first {
                    answers.push(Reply::Now(allow()));
                }
                let first = answers.len();
                answers.extend([
                    Reply::Wait(waiting),
                    Reply::Now(allow()),
                    Reply::Lookup {
                        previous: first,
                        hit: allow(),
                        miss: refuse(),
                    },
                ]);
                let owner = tracker(&subject, answers).await;
                let (_, params) = start(&runner, form).await;
                if recover_first {
                    restart(&subject, &owner);
                }
                let rows = subject
                    .harness()
                    .credentials()
                    .lock()
                    .unwrap()
                    .listed_credentials()
                    .to_vec();
                let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                    while owner.calls.lock().unwrap().len() <= first {
                        owner.received.notified().await;
                    }
                    let asked = calls(&owner);
                    let target = asked[first]["params"]["credential_id"].as_str().unwrap();
                    withdraw_credential(&subject, target);
                    grant.send(allow()).unwrap();
                });
                login_changed(&answer);

                restart(&subject, &owner);
                list(&subject, "fixture-restored-login", rows);
                set_input_rate(&subject, retry_rate);
                let answer = runner.call("route.account_for", &params).await;
                let asked = calls(&owner);
                assert_eq!(asked.len(), first + 3, "{form:?}: {asked:?}");
                if recover_first {
                    looks_for_hold(&asked[first - 1]);
                }
                looks_for_hold(&asked[first + 1]);
                let original = &asked[first]["params"];
                let repeated = &asked[first + 2]["params"];
                assert_eq!(original["credential_id"], repeated["credential_id"]);
                assert_eq!(original["hold_id"], HOLD);
                assert_eq!(repeated["hold_id"], HOLD);
                assert_eq!(original["est_cost_nanos"], 2_048_000);
                let unchanged = retry_rate == 2.0;
                assert_eq!(repeated["est_cost_nanos"], (retry_rate as u64) * 1_024_000);
                assert_eq!(
                    original["request_id"] == repeated["request_id"],
                    unchanged,
                    "{form:?}, recovered first={recover_first}: the old grant must not answer a changed price: {answer:?}"
                );
                let (ty, answer) = answer;
                if unchanged {
                    assert_eq!(ty, FrameType::Response, "{answer}");
                    if form == Continue {
                        assert_eq!(answer["result"]["kind"], "offer");
                        assert_eq!(answer["result"]["credential_id"], repeated["credential_id"]);
                    } else {
                        assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
                    }
                } else if form == Continue {
                    assert_eq!(ty, FrameType::Response, "{answer}");
                    assert_eq!(answer["result"]["routing_code"], "spend_limit_reached");
                } else {
                    assert_eq!(ty, FrameType::Error, "{answer}");
                    assert_eq!(answer["code"], "spend_limit_reached");
                    no_admission(&subject, "fixture-moved");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_pending_extension_can_resume_after_the_target_login_returns() {
    let (subject, runner) = setup(true, false).await;
    set_input_rate(&subject, 2.0);
    let owner = tracker(&subject, [allow(), card(), allow()].map(Reply::Now).into()).await;
    let (_, params) = start(&runner, Continue).await;
    refused(&runner, Continue, &params).await;
    let first = calls(&owner);
    assert_eq!(first.len(), 2);
    assert_eq!(first[1]["params"]["hold_id"], HOLD);
    let listed = subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .to_vec();
    let target = first[1]["params"]["credential_id"].as_str().unwrap();
    let original = &first[0]["params"]["credential_id"];
    assert_ne!(original, target);
    let mut left = listed.clone();
    left.retain(|row| *original == json!(row.id));
    assert_eq!(left.len(), 1);
    list(&subject, "fixture-no-alternate", left);
    for attempt in [2, 3] {
        let retry = again(Continue, &params, attempt);
        let (ty, answer) = runner.call("route.account_for", &retry).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["kind"], "hold", "{answer}");
        assert_eq!(runner.call("route.account_for", &retry).await, (ty, answer));
        assert_eq!(calls(&owner), first);
    }
    list(&subject, "fixture-restored-login", listed);
    let restored = again(Continue, &params, 4);
    let offer = granted(&runner, Continue, &restored).await;
    assert_eq!(offer["credential_id"], target);
    assert_eq!(offer["decision_id"], first[1]["params"]["decision_id"]);
    assert_eq!(granted(&runner, Continue, &restored).await, offer);
    let asked = calls(&owner);
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[2], first[1]);
}

#[tokio::test]
async fn a_known_extension_card_replays_exactly_but_cannot_approve_a_changed_price() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        set_input_rate(&subject, 2.0);
        let owner = tracker(
            &subject,
            vec![allow(), card(), allow(), refuse()]
                .into_iter()
                .map(Reply::Now)
                .collect(),
        )
        .await;
        let (_, params) = start(&runner, form).await;
        refused(&runner, form, &params).await;

        set_input_rate(&subject, 3.0);
        let params = again(form, &params, 2);
        let answer = runner.call("route.account_for", &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
        assert_eq!(asked[2], asked[1], "{form:?}: the card's exact question");
        login_changed(&answer);
        assert!(answer.1["message"].as_str().unwrap().contains("price"));
        if form != Continue {
            no_admission(&subject, "fixture-moved");
        }

        refused(&runner, form, &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 4, "{form:?}: {asked:?}");
        let original = &asked[1]["params"];
        let fresh = &asked[3]["params"];
        assert_eq!(fresh["credential_id"], original["credential_id"]);
        assert_eq!(fresh["hold_id"], HOLD);
        assert_eq!(fresh["est_cost_nanos"], 3_072_000);
        assert_ne!(fresh["request_id"], original["request_id"]);
    }
}

#[tokio::test]
async fn a_known_extension_card_cannot_approve_a_move_under_another_scope() {
    let (subject, runner) = setup(true, false).await;
    let owner = tracker(
        &subject,
        [allow(), card(), allow(), refuse()]
            .into_iter()
            .map(Reply::Now)
            .collect(),
    )
    .await;
    let (_, params) = start(&runner, Reassign).await;
    refused(&runner, Reassign, &params).await;

    // The agent and project change, but the same runner still owns the run.
    let scoped = super::budget_request_vectors_tests::bind_sample_head(&subject.harness()).await;
    login_changed(&scoped.call("route.account_for", &params).await);
    no_admission(&subject, "fixture-moved");
    refused(&scoped, Reassign, &params).await;

    let asked = calls(&owner);
    assert_eq!(asked.len(), 4, "{asked:?}");
    assert_eq!(asked[2], asked[1]);
    let original = &asked[1]["params"];
    let fresh = &asked[3]["params"];
    assert!(original.get("agent_id").is_none());
    assert!(original.get("project_id").is_none());
    assert_eq!(fresh["agent_id"], "fixture-head-agent");
    assert_eq!(fresh["project_id"], "fixture-project");
    for same in ["credential_id", "hold_id", "est_cost_nanos"] {
        assert_eq!(fresh[same], original[same], "{same}: {asked:?}");
    }
    assert_ne!(fresh["request_id"], original["request_id"]);
}

/// A card can be open for the run, or a limit reached, when routing looks for the
/// hold. The tracker refuses the search then and leaves the card alone. Routing
/// asks nothing more, so it neither takes that card for its own nor closes it.
#[tokio::test]
async fn a_refused_search_ends_the_move_and_leaves_an_open_card_alone() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = tracker(
            &subject,
            vec![
                Reply::Now(no_hold()),
                Reply::Now(refuse()),
                Reply::Now(refuse()),
            ],
        )
        .await;
        let (_, params) = start(&runner, form).await;
        restart(&subject, &owner);
        for attempt in [1, 2] {
            let detail = refused(&runner, form, &again(form, &params, attempt)).await;
            assert_eq!(detail, json!({"limit":limit()}), "{form:?}");
            let asked = calls(&owner);
            assert_eq!(asked.len(), 1 + attempt, "{form:?}: {asked:?}");
            looks_for_hold(&asked[attempt]);
        }
        finish(&runner, RUN, "end").await;
        assert_eq!(calls(&owner).len(), 3, "{form:?}: nothing to take back");
    }
}

/// The card was open before this move asked, for whatever key the run's id named
/// first. Its approval finds the hold and doesn't check the key of this move.
#[tokio::test]
async fn an_older_card_of_the_run_doesnt_approve_the_new_key() {
    for form in FORMS {
        // Only a card that the tracker has filed before has these members.
        for filed in [
            json!({"approval":{"elicitation_id":"el_1"}}),
            json!({"card_expires_at_ms":EXPIRES}),
        ] {
            let mut older = card();
            older
                .as_object_mut()
                .unwrap()
                .extend(filed.as_object().unwrap().clone());
            let (subject, _) = setup(true, false).await;
            let (runner, owner) = strict_pair(
                &subject,
                vec![
                    Reply::Now(no_hold()),
                    Reply::Now(no_hold()),
                    Reply::Now(older.clone()),
                    Reply::Now(older),
                    Reply::Now(allow()),
                    Reply::Now(refuse()),
                ],
            )
            .await;
            let (first, params) = start(&runner, form).await;
            restart_with(&subject, &owner, &strict_owner());
            for attempt in [1, 2] {
                let detail = refused(&runner, form, &again(form, &params, attempt)).await;
                assert_eq!(detail["card_id"], "fixture-card", "{form:?}");
            }
            let params = again(form, &params, 3);
            let detail = refused(&runner, form, &params).await;
            assert_eq!(detail, json!({"limit":limit()}), "{form:?}");
            let asked = calls(&owner);
            assert_eq!(asked.len(), 6, "{form:?}: {asked:?}");
            looks_for_hold(&asked[1]);
            checks_new_key(&asked[2], &first);
            assert_eq!(asked[2]["params"]["request_id"], RUN);
            assert_eq!(asked[3], asked[2], "the open card's own question");
            assert_eq!(asked[4], asked[2], "the open card's own question");
            checks_new_key(&asked[5], &first);
            let ask = &asked[5]["params"];
            assert_eq!(ask["hold_id"], HOLD);
            assert_eq!(ask["request_id"], extension(form, &params, ask));
        }
    }
}

/// A different card already filed under the run ID may have been opened
/// for another key. Its approval cannot replace the new key's own check.
#[tokio::test]
async fn a_card_of_one_reassignment_doesnt_approve_the_key_of_the_next() {
    let (subject, _) = three_keys().await;
    // The second lookup resolves the earlier approval. The next pending
    // question must therefore have its own card, even under the same run ID.
    let mut next_card = card();
    next_card["card_id"] = json!("fixture-next-card");
    next_card["card_expires_at_ms"] = json!(EXPIRES);
    let (runner, owner) = strict_pair(
        &subject,
        [
            no_hold(),
            no_hold(),
            card(),
            no_hold(),
            next_card,
            allow(),
            refuse(),
        ]
        .map(Reply::Now)
        .into(),
    )
    .await;
    let (first, params) = start(&runner, Reassign).await;
    refused(&runner, Reassign, &params).await;
    let carded = calls(&owner)[2]["params"]["credential_id"].clone();
    withdraw_credential(&subject, carded.as_str().unwrap());

    let next = under_pin("fixture-moved-again", "reassign", &first);
    for _ in 0..2 {
        refused(&runner, Reassign, &next).await;
    }
    let asked = calls(&owner);
    assert_eq!(asked.len(), 7, "{asked:?}");
    assert_eq!(asked[5], asked[4], "the open card's own question");
    let ask = &asked[6]["params"];
    assert_ne!(ask["credential_id"], carded, "{asked:?}");
    assert_eq!(ask["hold_id"], HOLD);
    assert_eq!(ask["request_id"], extension(Reassign, &next, ask));
}

/// An old tracker could take the search for a changed question and close the run's
/// card, and could answer the question about the new key with the old key's hold.
/// So routing sends it neither, and the move waits for the update.
#[tokio::test]
async fn a_move_without_a_known_hold_waits_until_an_old_tracker_is_updated() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(allow()), Some(allow())],
        )
        .await;
        let (first, params) = start(&runner, form).await;
        let modules = |modules: Value| {
            let shared = subject.harness().credentials();
            let credentials = shared.lock().unwrap();
            credentials
                .spending_tracker
                .replace_catalog(&modules, &owner.consumer);
        };
        restart(&subject, &owner);
        modules(running_owner());
        for attempt in [1, 2] {
            let params = again(form, &params, attempt);
            let (ty, answer) = runner.call("route.account_for", &params).await;
            let detail = if form == Continue {
                assert_eq!(ty, FrameType::Response, "{answer}");
                let hold = &answer["result"];
                assert_eq!(hold["kind"], "hold", "{answer}");
                assert_eq!(hold["routing_code"], "account_selection_unavailable");
                assert!(hold["until_ms"].as_u64().unwrap() > crate::now_ms());
                assert!(hold["detail"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("Spending Tracker needs an update"));
                hold["detail"].clone()
            } else {
                assert_eq!(ty, FrameType::Error, "{form:?}: {answer}");
                assert_eq!(answer["code"], "account_selection_unavailable");
                assert!(answer["message"]
                    .as_str()
                    .unwrap()
                    .contains("Spending Tracker needs an update"));
                no_admission(&subject, "fixture-moved");
                answer["detail"].clone()
            };
            assert_eq!(detail["cause"], "spending_tracker_update_needed");
            assert_eq!(detail["retry_after_ms"], 60_000, "{form:?}: {detail}");
            assert!(!matches!(
                cortexkit_role_routing::refusals::retry_class(
                    "account_selection_unavailable",
                    &detail
                ),
                cortexkit_role_routing::refusals::RetryClass::Permanent
            ));
            assert_eq!(calls(&owner).len(), 1, "{form:?}: no verdict was asked");
        }

        modules(searching_owner());
        granted(&runner, form, &again(form, &params, 3)).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
        looks_for_hold(&asked[1]);
        checks_new_key(&asked[2], &first);
        assert_eq!(asked[2]["params"]["hold_id"], HOLD);
    }
}

/// The update is needed for the search alone. An old tracker still extends a hold
/// that routing knows, and without any tracker a move goes on as before.
#[tokio::test]
async fn an_old_or_absent_tracker_changes_nothing_else_about_a_move() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(allow())],
        )
        .await;
        let (_, params) = start(&runner, form).await;
        granted(&runner, form, &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 2, "{form:?}: {asked:?}");
        assert_eq!(asked[1]["params"]["hold_id"], HOLD, "{form:?}");

        let (subject, runner) = setup(true, false).await;
        let owner = tracker(&subject, vec![Reply::Now(allow())]).await;
        let (_, params) = start(&runner, form).await;
        restart(&subject, &owner);
        subject
            .harness()
            .credentials()
            .lock()
            .unwrap()
            .spending_tracker
            .replace_catalog(&json!([]), &owner.consumer);
        granted(&runner, form, &params).await;
        assert_eq!(calls(&owner).len(), 1, "{form:?}");
    }
}

/// The person approved a key that is gone by now. The next key has its own limit.
#[tokio::test]
async fn an_approval_for_one_key_isnt_used_for_another() {
    for form in FORMS {
        for held in [false, true] {
            let (subject, old_runner) = three_keys().await;
            let mut answers = if held {
                vec![Reply::Now(allow())]
            } else {
                vec![Reply::Now(no_hold()), Reply::Now(no_hold())]
            };
            answers.extend([card(), allow(), refuse()].map(Reply::Now));
            let card_call = answers.len() - 3;
            let (runner, owner) = if held {
                (old_runner, tracker(&subject, answers).await)
            } else {
                strict_pair(&subject, answers).await
            };
            let (_, params) = start(&runner, form).await;
            refused(&runner, form, &again(form, &params, 1)).await;
            let approved = calls(&owner)[card_call]["params"]["credential_id"].clone();
            withdraw_credential(&subject, approved.as_str().unwrap());

            let params = again(form, &params, 2);
            if !held {
                // The strict card names the key that is gone, so the run doesn't
                // go on with another one, and nobody uses or closes the card.
                let answer = runner.call("route.account_for", &params).await;
                strict_placement_tests::stops_for_good(form, &answer);
                if form != Continue {
                    no_admission(&subject, "fixture-moved");
                }
                finish(&runner, RUN, "end").await;
                assert_eq!(calls(&owner).len(), card_call + 1, "{form:?}");
                continue;
            }
            login_changed(&runner.call("route.account_for", &params).await);
            refused(&runner, form, &params).await;
            let asked = calls(&owner);
            assert_eq!(asked.len(), card_call + 3, "{form:?}: {asked:?}");
            assert_eq!(asked[card_call + 1], asked[card_call], "{form:?}");
            let ask = &asked[card_call + 2]["params"];
            assert_ne!(ask["credential_id"], approved, "{form:?}: {asked:?}");
            assert_eq!(ask["hold_id"], HOLD, "{form:?}: {asked:?}");
            assert_eq!(ask["request_id"], extension(form, &params, ask));
        }
    }
}

/// An open hold counts as spent when it expires. A runner whose answer named the
/// hold gives it back itself; one that never heard of it can't.
#[tokio::test]
async fn the_end_of_a_run_gives_back_a_found_hold_only_if_no_answer_named_it() {
    for form in FORMS {
        for named in [false, true] {
            let (subject, runner) = setup(true, false).await;
            let owner = tracker(
                &subject,
                vec![
                    if named { Reply::Now(allow()) } else { SILENT },
                    Reply::Now(allow()),
                    Reply::Now(refuse()),
                    Reply::Now(has_released()),
                ],
            )
            .await;
            let (first, params) = start(&runner, form).await;
            assert_eq!(first.get("budget_hold").is_some(), named);
            restart(&subject, &owner);
            refused(&runner, form, &params).await;
            assert_eq!(releases(&owner), 0, "{form:?}: the run goes on");
            finish(&runner, RUN, "end-1").await;
            finish(&runner, RUN, "end-2").await;
            assert_eq!(releases(&owner), usize::from(!named), "{form:?}");
        }
    }
}

/// Without an answer about the new key the move goes on, as with any first
/// question. Nobody was told of the hold, so routing gives it back at the end of
/// the last admission that uses it.
#[tokio::test]
async fn a_found_hold_outlives_a_silent_extension_until_the_moved_run_ends() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = tracker(
            &subject,
            vec![
                SILENT,
                Reply::Now(allow()),
                SILENT,
                Reply::Now(has_released()),
            ],
        )
        .await;
        let (_, params) = start(&runner, form).await;
        let answer = granted(&runner, form, &params).await;
        assert!(answer.get("budget_hold").is_none(), "{form:?}: {answer}");
        finish(&runner, RUN, "end-1").await;
        if form != Continue {
            assert_eq!(releases(&owner), 0, "{form:?}: the moved run needs it");
            finish(&runner, "fixture-moved", "end-2").await;
        }
        assert_eq!(releases(&owner), 1, "{form:?}");
    }
}

/// A tracker that can't be asked for the hold is like one that isn't there.
#[tokio::test]
async fn a_move_goes_on_when_the_tracker_doesnt_answer_the_search() {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let owner = tracker(&subject, vec![Reply::Now(allow()), SILENT]).await;
        let (_, params) = start(&runner, form).await;
        restart(&subject, &owner);
        granted(&runner, form, &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 2, "{form:?}: {asked:?}");
        looks_for_hold(&asked[1]);
    }
}

/// The reassignment waits under its own admission id, so the end of the run
/// doesn't wait for it. The lookup cannot place a hold, and a late answer does
/// not establish that the hold it found was unused.
#[tokio::test]
async fn a_hold_found_after_the_run_ended_is_left_to_its_issuer() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in [Reassign, CallerBearing] {
        for named in [false, true] {
            let (subject, runner) = setup(true, false).await;
            let (verdict, waiting) = tokio::sync::oneshot::channel();
            let owner = tracker(
                &subject,
                vec![
                    if named { Reply::Now(allow()) } else { SILENT },
                    Reply::Wait(waiting),
                ],
            )
            .await;
            let (first, params) = start(&runner, form).await;
            assert_eq!(
                first["budget_hold"]["hold_id"].as_str(),
                named.then_some(HOLD)
            );
            restart(&subject, &owner);
            let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                while owner.calls.lock().unwrap().len() < 2 {
                    owner.received.notified().await;
                }
                finish(&runner, RUN, "end").await;
                verdict.send(allow()).unwrap();
            });
            login_changed(&answer);
            no_admission(&subject, "fixture-moved");
            let asked = calls(&owner);
            assert_eq!(asked.len(), 2, "{form:?} named={named}: {asked:?}");
            looks_for_hold(&asked[1]);
            assert_eq!(releases(&owner), 0, "{form:?} named={named}");
            let records = subject
                .harness()
                .store()
                .account_read(|tx| tx.load_spending_records())
                .unwrap();
            assert!(records.exclusions().is_empty(), "{form:?} named={named}");
        }
    }
}

/// Settings that change during the second question don't lead to a second search
/// or a second reservation.
#[tokio::test]
async fn a_settings_change_keeps_the_answer_about_an_unchanged_move() {
    let _held_replies = HeldReplyTimeout::extend();
    let output_limit = |config: &mut Value, tokens: u64| {
        config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":tokens});
    };
    for form in FORMS {
        for held in [false, true] {
            let (subject, old_runner) = setup(true, false).await;
            subject
                .harness()
                .edit_config(|config| output_limit(config, 8_000));
            let (verdict, waiting) = tokio::sync::oneshot::channel();
            let found = || Reply::Now(if held { allow() } else { no_hold() });
            let answers = vec![found(), found(), Reply::Wait(waiting)];
            let (runner, owner, modules) = if held {
                let owner = tracker(&subject, answers).await;
                (old_runner, owner, searching_owner())
            } else {
                let (runner, owner) = strict_pair(&subject, answers).await;
                (runner, owner, strict_owner())
            };
            let (_, params) = start(&runner, form).await;
            restart_with(&subject, &owner, &modules);
            let (answer, ()) = tokio::join!(granted(&runner, form, &params), async {
                while owner.calls.lock().unwrap().len() < 3 {
                    owner.received.notified().await;
                }
                subject
                    .harness()
                    .replace_settings(|config| output_limit(config, 4_000));
                verdict.send(allow()).unwrap();
            });
            assert_eq!(
                answer["limits"]["output_tokens"], 4_000,
                "{form:?}: {answer}"
            );
            assert_eq!(calls(&owner).len(), 3, "{form:?} held={held}");
        }
    }
}

/// Both questions share the 300 ms that a request may wait. The clock stands
/// still except where the test moves it, so a second full wait would never end.
#[tokio::test]
async fn both_questions_of_a_move_share_one_wait() {
    for saved_in_grant in [false, true] {
        check_shared_wait(saved_in_grant).await;
    }
}

async fn check_shared_wait(saved_in_grant: bool) {
    let (subject, runner) = setup(true, false).await;
    let (found, waiting) = tokio::sync::oneshot::channel();
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(if saved_in_grant { allow() } else { no_hold() }),
            Reply::Wait(waiting),
            Reply::Never,
        ],
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    restart(&subject, &owner);
    // A blocking task that is still at work keeps Tokio from moving the clock
    // by itself. It ends after a real while, so a hanging request fails here.
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let watchdog =
        tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(20)).is_ok());
    let asked = |count: usize| {
        let owner = &owner;
        async move {
            while owner.calls.lock().unwrap().len() < count {
                owner.received.notified().await;
            }
        }
    };
    tokio::time::pause();
    let answer = async {
        let answer = runner.call("route.account_for", &params).await;
        done.send(()).unwrap();
        answer
    };
    let ((), (ty, answer), in_time) = tokio::join!(
        async {
            asked(2).await;
            tokio::time::advance(Duration::from_millis(200)).await;
            found.send(allow()).unwrap();
            asked(3).await;
            tokio::time::advance(Duration::from_millis(101)).await;
        },
        answer,
        watchdog,
    );
    tokio::time::resume();
    assert!(in_time.unwrap(), "the second question waited longer");
    assert_eq!(calls(&owner).len(), 3);
    let recovered = recovered_hold_tests::records(&subject);
    if saved_in_grant {
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["kind"], "offer", "{answer}");
        assert!(recovered.is_empty());
    } else {
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        assert!(
            answer["message"]
                .as_str()
                .unwrap()
                .contains("route-state store"),
            "{answer}"
        );
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].hold_id.as_deref(), Some(HOLD));
    }
}
