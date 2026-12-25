//! Model Runner's recording of runs that were admitted twice, played through
//! the real handlers with a stand-in for the Spending Tracker.
//!
//! The recorded replies come from Model Runner's own stand-in for routing. So
//! each test lists what routing must answer to every request and what it then
//! asks the Spending Tracker. The key of a grant is compared with the recording.
//!
//! Two recorded replies differ from routing's:
//! - `conflict` has the second question refused, because the runner's list of
//!   keys has changed since the first. For requests that name their `caller`,
//!   routing leaves that list out of the comparison, because it may change
//!   between two attempts. It repeats the first grant.
//! - `moved` has routing move the run from a plan's key to a paid one. Routing
//!   never does: a run that started on a plan must not go on with money by itself.
//!
//! Beside each of the two, a changed copy of the requests reaches the situation
//! that the recording is about.
//!
//! The clock stands at the recording's time, 1800000000000, so most times fit.
//! [`play`] changes these members of the requests before it sends them:
//! - `resets_at_ms`, also inside `exhausted`, is an hour later. The recorder
//!   writes every time as the same number, and a limit that has reset by now
//!   would keep nobody from the key.
//! - `previous_decision_id` is the id that routing gave the latest grant here,
//!   because the recorded one is made up.

use super::*;
use cortexkit_claustrum_client::ChargeBasis;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

const RUNNER: &str = "broca";
const FIRST: &str = "example-run";
const SECOND: &str = "example-run:00000000000000a1";
const RECORDED_AT: u64 = 1_800_000_000_000;

fn recording() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/broca-second-admission-v1-pretag")
}

/// The recorded requests and replies of one scenario, in order.
fn exchanges(scenario: &str) -> Vec<Value> {
    std::fs::read_to_string(recording().join(format!("{scenario}.routing.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn the_recording_is_unchanged() {
    let mut names: Vec<_> = std::fs::read_dir(recording())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(names.len(), 10);
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(recording().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(recording().join("SHA256SUMS")).unwrap(),
        sums
    );
}

/// A computer with the recording's model and keys. A plan pays for the keys in
/// `plans`; the others are paid by use.
async fn computer(provider: &str, keys: &[&str], plans: &[&str]) -> (KitSubject, Route) {
    let (subject, _) = setup(true, true).await;
    let mut catalog = fixture::continue_catalog();
    let mut model = catalog.models[0].clone();
    model.provider = provider.into();
    model.model = "listed".into();
    model.priced_per_token = true;
    catalog.runners.truncate(1);
    catalog.runners[0].module = RUNNER.into();
    catalog.runners[0].route_keys = vec![model.route_key()];
    catalog.models = vec![model];
    let account = catalog.accounts[0].clone();
    catalog.accounts = keys
        .iter()
        .map(|key| {
            let mut account = account.clone();
            account.provider = provider.into();
            account.serves = vec![provider.into()];
            account.account_id = (*key).into();
            account.credential_id = (*key).into();
            account.method = "apikey".into();
            account
        })
        .collect();
    subject.configure_catalog(&catalog).await.unwrap();
    let harness = subject.harness();
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        for row in &mut rows {
            row.charge_basis = if plans.contains(&row.id.as_str()) {
                ChargeBasis::SubscriptionIncluded
            } else {
                ChargeBasis::MeteredApi
            };
        }
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "fixture".into(),
                credentials: rows,
                ..Default::default()
            },
            crate::now_ms(),
        );
    }
    let runner = harness.bind(reserved(RUNNER), None).await;
    (subject, runner)
}

fn allows(hold: &str) -> Option<Value> {
    Some(json!({"decision":"allow","hold_id":hold,"hold_expires_at_ms":EXPIRES}))
}

fn allows_without_hold() -> Option<Value> {
    Some(json!({"decision":"allow"}))
}

fn has_released() -> Option<Value> {
    Some(json!({"released":true}))
}

/// What routing must answer to one request.
enum Answer {
    /// The admission that was asked for, on the recorded key, with this hold.
    Grant(Option<&'static str>),
    Refused(&'static str),
    /// `continue` moves the run to another key.
    Moved,
    /// `continue` has the run wait, for this reason.
    Wait(&'static str),
    Noted,
}
use Answer::*;

/// What a request makes routing send to the Spending Tracker: the method, and
/// the request or hold that it is about.
type Sent = &'static [(&'static str, &'static str)];

const VERDICT: &str = "budget.verdict";
const RELEASE: &str = "budget.release";
const NOTHING: Sent = &[];

/// Send every request, and check its answer and what it made routing send.
async fn play(
    runner: &Route,
    owner: &Provider,
    exchanges: Vec<Value>,
    expected: &[(Answer, Sent)],
) {
    assert_eq!(exchanges.len(), expected.len());
    let mut grant = Value::Null;
    let mut sent_before = 0;
    for (exchange, (answer, sent)) in exchanges.iter().zip(expected) {
        let method = exchange["request"]["method"].as_str().unwrap();
        let mut params = exchange["request"]["params"].clone();
        for pointer in ["/resets_at_ms", "/exhausted/resets_at_ms"] {
            if let Some(at) = params.pointer_mut(pointer) {
                *at = json!(RECORDED_AT + 3_600_000);
            }
        }
        if params.get("previous_decision_id").is_some() {
            params["previous_decision_id"] = grant["reason"]["decision_id"].clone();
        }
        let (ty, reply) = runner.call(method, &params).await;
        let about = format!("{method} {params}: {reply}");
        let succeeded = !matches!(answer, Refused(_));
        assert_eq!(ty == FrameType::Response, succeeded, "{about}");
        let result = &reply["result"];
        match answer {
            Grant(hold) => {
                assert_eq!(result["admission"]["id"], params["admission_id"], "{about}");
                let granted = result.pointer("/budget_hold/hold_id");
                assert_eq!(granted.and_then(Value::as_str), *hold, "{about}");
                if let Some(key) = exchange.pointer("/reply/result/account") {
                    assert_eq!(result["account"], *key, "{about}");
                }
                grant = result.clone();
            }
            Refused(code) => assert_eq!(reply["code"], *code, "{about}"),
            Moved => {
                assert_eq!(result["kind"], "offer", "{about}");
                let left = &params["exhausted"]["credential_id"];
                assert_ne!(result["credential_id"], *left, "{about}");
            }
            Wait(code) => {
                assert_eq!(result["kind"], "hold", "{about}");
                assert_eq!(result["routing_code"], *code, "{about}");
            }
            Noted => assert_eq!(method, "route.account_observe"),
        }
        let calls = owner.calls.lock().unwrap();
        let now_sent: Vec<_> = calls[sent_before..]
            .iter()
            .map(|call| {
                let params = &call["params"];
                let subject = params.get("request_id").unwrap_or(&params["hold_id"]);
                (call["method"].as_str().unwrap(), subject.as_str().unwrap())
            })
            .collect();
        assert_eq!(now_sent, *sent, "{about}");
        sent_before = calls.len();
    }
}

async fn tracker(subject: &KitSubject, answers: Vec<Option<Value>>) -> Provider {
    Provider::register(&subject.harness(), running_owner(), answers).await
}

#[tokio::test]
async fn a_run_that_was_asked_again_gives_the_first_hold_back() {
    let _clock = crate::InjectedClock::set(RECORDED_AT);
    let (subject, runner) = computer("deepseek", &["apikey:example-paid"], &[]).await;
    let answers = vec![
        allows("example-hold-1"),
        has_released(),
        allows("example-hold-2"),
    ];
    let owner = tracker(&subject, answers).await;
    let expected = [
        (Grant(Some("example-hold-1")), &[(VERDICT, FIRST)] as Sent),
        (Noted, &[(RELEASE, "example-hold-1")]),
        (Grant(Some("example-hold-2")), &[(VERDICT, SECOND)]),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
    ];
    play(&runner, &owner, exchanges("asked-again"), &expected).await;
}

/// The runner never read the first answer, so only routing can give its hold back.
async fn lost_answer(exchanges: Vec<Value>, second_ask: Answer) {
    let _clock = crate::InjectedClock::set(RECORDED_AT);
    let (subject, runner) = computer("deepseek", &["apikey:deepseek"], &[]).await;
    let answers = vec![
        allows("example-hold-1"),
        has_released(),
        allows("example-hold-2"),
    ];
    let owner = tracker(&subject, answers).await;
    let expected = [
        (Grant(Some("example-hold-1")), &[(VERDICT, FIRST)] as Sent),
        (second_ask, NOTHING),
        (Noted, &[(RELEASE, "example-hold-1")]),
        (Grant(Some("example-hold-2")), &[(VERDICT, SECOND)]),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
    ];
    play(&runner, &owner, exchanges, &expected).await;
}

#[tokio::test]
async fn a_run_that_lost_its_answer_gives_the_first_hold_back() {
    lost_answer(exchanges("conflict"), Grant(Some("example-hold-1"))).await;
}

/// Without `caller`, a request counts as another one when its list of keys has
/// changed. That form has no `terminal_reason`, either.
#[tokio::test]
async fn a_run_whose_second_question_conflicts_gives_the_first_hold_back() {
    let mut exchanges = exchanges("conflict");
    for exchange in &mut exchanges {
        let params = exchange["request"]["params"].as_object_mut().unwrap();
        params.remove("caller");
        params.remove("terminal_reason");
    }
    lost_answer(exchanges, Refused("admission_conflict")).await;
}

const PAID_KEY: &str = "apikey:example-paid";
const PLAN_KEY: &str = "apikey:example-plan";

#[tokio::test]
async fn a_run_on_a_plan_waits_for_it_and_never_asks_about_money() {
    let _clock = crate::InjectedClock::set(RECORDED_AT);
    let (subject, runner) = computer("anthropic", &[PAID_KEY, PLAN_KEY], &[PLAN_KEY]).await;
    let owner = tracker(&subject, vec![]).await;
    let expected = [
        (Grant(None), NOTHING),
        (Noted, NOTHING),
        (Grant(None), NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Wait("account_pool_exhausted"), NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
    ];
    play(&runner, &owner, exchanges("moved"), &expected).await;
}

/// Both keys are paid by use here, and no limit applied when the run was
/// admitted. So the move is the first time that money is held for the run.
/// Between equal keys routing starts with the other one, so they trade names.
#[tokio::test]
async fn a_move_places_its_first_hold_under_the_second_admission() {
    let _clock = crate::InjectedClock::set(RECORDED_AT);
    let (subject, runner) = computer("anthropic", &[PAID_KEY, PLAN_KEY], &[]).await;
    let answers = vec![
        allows_without_hold(),
        allows_without_hold(),
        allows("example-hold-1"),
    ];
    let owner = tracker(&subject, answers).await;
    let expected = [
        (Grant(None), &[(VERDICT, FIRST)] as Sent),
        (Noted, NOTHING),
        (Grant(None), &[(VERDICT, SECOND)]),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Moved, &[(VERDICT, SECOND)]),
        (Noted, NOTHING),
        (Noted, NOTHING),
        (Noted, NOTHING),
    ];
    let swapped = exchanges("moved")
        .iter()
        .map(|exchange| {
            let text = exchange
                .to_string()
                .replace(PLAN_KEY, "swapped")
                .replace(PAID_KEY, PLAN_KEY)
                .replace("swapped", PAID_KEY);
            serde_json::from_str(&text).unwrap()
        })
        .collect();
    play(&runner, &owner, swapped, &expected).await;
    let calls = owner.calls.lock().unwrap();
    assert!(calls[2]["params"].get("hold_id").is_none(), "{calls:?}");
}
