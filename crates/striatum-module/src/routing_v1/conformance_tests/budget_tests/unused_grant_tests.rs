//! A grant that no run ever used gives its spending hold back. Only routing may
//! know that hold: the answer that named it can get lost on its way to the runner.

use super::account_change_tests::{started, under_pin};
use super::*;

const LATER_HOLD: &str = "fixture-later-hold";

/// Requests that name their `caller` go to another handler than those without it.
fn on(caller_bearing: bool, mut params: Value) -> Value {
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    params
}

async fn granted(runner: &Route, params: &Value) -> Value {
    let (ty, answer) = runner.call("route.account_for", params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    answer["result"].clone()
}

async fn observe(runner: &Route, caller_bearing: bool, kind: &str, id: &str, event: &str) -> Value {
    let mut params = json!({"kind":kind,"event_id":event,"admission_id":id});
    if kind == "admission_started" {
        params["run_id"] = json!(id);
    }
    let params = on(caller_bearing, params);
    let (ty, answer) = runner.call("route.account_observe", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    answer["result"]["observation"].clone()
}

fn released(hold: &str) -> Value {
    json!({"method":"budget.release","params":{"hold_id":hold}})
}

fn releases(owner: &Provider) -> Vec<Value> {
    let calls = owner.calls.lock().unwrap();
    calls
        .iter()
        .filter(|call| call["method"] == "budget.release")
        .cloned()
        .collect()
}

fn excluded_holds(subject: &KitSubject) -> Vec<String> {
    let records = subject
        .harness()
        .store()
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    records
        .exclusions()
        .values()
        .map(|row| {
            assert_eq!(row.issuer, BUDGET_MODULE);
            row.hold_id.clone()
        })
        .collect()
}

#[tokio::test]
async fn unused_release_marks_a_strict_grant_that_could_not_commit() {
    for caller_bearing in [false, true] {
        let (subject, _) = setup(true, true).await;
        let runner = strict_runner(&subject).await;
        let harness = subject.harness();
        let owner = Provider::register(
            &harness,
            unused_release_owner(strict_owner()),
            vec![Some(allow()), Some(json!({"released":true}))],
        )
        .await;
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_test_grant BEFORE INSERT ON account_admission
                BEGIN SELECT RAISE(FAIL, 'fixture grant failure'); END;",
                )
            })
            .unwrap();
        let id = "fixture-grant-write-fails";
        let params = on(caller_bearing, request(id));
        let (ty, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        no_admission(&subject, id);
        serial_search_tests::wait_for_calls(&owner, 2).await;
        assert_eq!(releases(&owner), [unused_release_body(true)]);
        assert_eq!(excluded_holds(&subject), [HOLD]);
    }
}

#[tokio::test]
async fn an_admission_that_ends_unstarted_gives_its_hold_back_once() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let owner = Provider::register(
            &subject.harness(),
            unused_release_owner(running_owner()),
            vec![Some(allow()), Some(json!({"released":true}))],
        )
        .await;
        let id = "fixture-lost-answer";
        granted(&runner, &on(caller_bearing, request(id))).await;
        let first = observe(&runner, caller_bearing, "run_finished", id, "end").await;
        observe(&runner, caller_bearing, "run_finished", id, "end").await;
        observe(&runner, caller_bearing, "run_finished", id, "end-again").await;

        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "caller={caller_bearing}: {calls:?}");
        assert_eq!(calls[1], released(HOLD));
        // What the runner reads is the same as without the hold's return.
        let members: Vec<_> = first.as_object().unwrap().keys().cloned().collect();
        assert_eq!(members, ["bound", "duplicate", "effects", "id"], "{first}");
        let effects = [
            json!({"effect":"admission_finished"}),
            json!({"effect":"lease_ended","lease_ended":true}),
        ];
        let expected = if caller_bearing {
            json!(effects)
        } else {
            json!(effects.map(|effect| effect.to_string()))
        };
        assert_eq!(first["effects"], expected);
    }
}

#[tokio::test]
async fn retention_keeps_a_release_exclusion_while_the_committed_request_can_replay() {
    use crate::retention::{run_retention_pass, PassBudget, RetentionWindows};

    // Keep the hold valid at placement without depending on the wall clock.
    let start = crate::now_ms();
    let _clock = crate::InjectedClock::set(start);
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![
            Reply::Now(
                json!({"decision":"allow", "hold_id":HOLD, "hold_expires_at_ms":start + 60_000}),
            ),
            Reply::Now(json!({"released":true})),
        ],
    )
    .await;
    let id = "fixture-retained-release";
    let saved = granted(&runner, &request(id)).await;
    observe(&runner, false, "run_finished", id, "retention-end").await;
    assert_eq!(excluded_holds(&subject), [HOLD]);
    let h = subject.harness();
    let store = h.store();
    let budget = PassBudget {
        pause: Duration::ZERO,
        ..PassBudget::default()
    };
    let windows = RetentionWindows::default();
    run_retention_pass(store, &windows, start as i64 + 31 * 60_000, &budget);
    assert_eq!(excluded_holds(&subject), [HOLD]);
    assert_eq!(granted(&runner, &request(id)).await, saved);
    assert_eq!(releases(&owner), [released(HOLD)]);
    run_retention_pass(store, &windows, start as i64 + 31 * 86_400_000, &budget);
    assert!(
        excluded_holds(&subject).is_empty(),
        "the last replay was pruned"
    );
    crate::account_state::assert_published_equals_fresh_load(store, "release exclusion retention");
}

#[tokio::test]
async fn the_hold_of_a_started_run_is_left_to_its_runner() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
        let id = "fixture-started";
        granted(&runner, &on(caller_bearing, request(id))).await;
        observe(&runner, caller_bearing, "admission_started", id, "start").await;
        // Releasing a started admission changes nothing, either.
        let (ty, answer) = runner
            .call("route.account_release", &json!({"admission_id":id}))
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["release"]["released"], false);
        assert_eq!(answer["result"]["release"]["lease_ended"], false);
        observe(&runner, caller_bearing, "run_finished", id, "end").await;
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "caller={caller_bearing}: {calls:?}");
    }
}

#[tokio::test]
async fn release_exclusion_order_does_not_retry_reserved_reply_codes() {
    use subc_protocol::error_codes::{
        MODULE_RELOADING, ROUTE_BUSY, STALE_ROUTE_EPOCH, UNKNOWN_CHANNEL,
    };
    for code in [
        UNKNOWN_CHANNEL,
        STALE_ROUTE_EPOCH,
        MODULE_RELOADING,
        ROUTE_BUSY,
    ] {
        let (subject, runner) = setup(true, true).await;
        let owner = Provider::script(
            &subject.harness(),
            running_owner(),
            vec![
                Reply::Now(allow()),
                Reply::Refuse(code),
                Reply::Now(allow()),
            ],
        )
        .await;
        let id = "fixture-release-refused";
        granted(&runner, &request(id)).await;
        observe(&runner, false, "run_finished", id, "finish").await;
        assert_eq!(excluded_holds(&subject), [HOLD], "{code}");
        assert_eq!(releases(&owner), [released(HOLD)], "{code}");
        let another = "fixture-repeated-id-from-the-owner";
        let (ty, answer) = runner.call("route.account_for", &request(another)).await;
        assert_eq!(ty, FrameType::Error, "{code}: {answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{code}");
        no_admission(&subject, another);
        assert_eq!(releases(&owner), [released(HOLD)], "{code}");
    }
}

#[tokio::test]
async fn release_exclusion_order_preserves_an_end_if_the_exclusion_cannot_commit() {
    for report in [true, false] {
        let (subject, runner) = setup(true, true).await;
        let owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
        let id = "fixture-failed-exclusion";
        granted(&runner, &request(id)).await;
        let harness = subject.harness();
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_exclusion BEFORE INSERT ON spending_release_exclusion
             BEGIN SELECT RAISE(FAIL, 'fixture exclusion failure'); END;",
                )
            })
            .unwrap();
        if report {
            let result = observe(&runner, false, "run_finished", id, "finish").await;
            assert_eq!(result["bound"], true);
        } else {
            let (ty, result) = runner
                .call("route.account_release", &json!({"admission_id":id}))
                .await;
            assert_eq!(ty, FrameType::Response, "{result}");
            assert_eq!(result["result"]["release"]["state"], "released");
        }
        harness
            .store()
            .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_exclusion"))
            .unwrap();
        observe(&runner, false, "run_finished", id, "finish-again").await;
        assert!(excluded_holds(&subject).is_empty());
        assert!(releases(&owner).is_empty());
    }
}

/// The runner's report waits for the Spending Tracker at most 300 ms, and doesn't
/// fail with it.
#[tokio::test]
async fn an_unanswered_release_is_not_repeated_and_does_not_fail_the_report() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), None],
    )
    .await;
    let id = "fixture-unanswered-release";
    granted(&runner, &request(id)).await;
    let answer = observe(&runner, false, "run_finished", id, "end").await;
    assert_eq!(answer["bound"], true);
    observe(&runner, false, "run_finished", id, "end").await;
    assert_eq!(releases(&owner), [released(HOLD)]);
}

/// A renewal and a reassignment share the hold of the run that they are for.
#[tokio::test]
async fn an_unused_renewal_or_reassignment_leaves_the_runs_hold_open() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow()), Some(allow())],
    )
    .await;
    let first = started(&runner).await;
    let renewed = granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
    assert_eq!(renewed["budget_hold"], first["budget_hold"]);
    observe(&runner, false, "run_finished", "fixture-renewed", "end-1").await;
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    // The run's own key is refused, so its next question is about another one.
    let refused = json!({"kind":"credential_refused","event_id":"key-refused",
        "admission_id":"fixture-run","provider_code":"billing_exhausted",
        "credential_id":first["account"]["credential_id"]});
    let (ty, answer) = runner.call("route.account_observe", &refused).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    granted(&runner, &under_pin("fixture-moved", "reassign", &first)).await;
    observe(&runner, false, "run_finished", "fixture-moved", "end-2").await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(
        calls[2]["params"]["request_id"],
        super::account_change_tests::reassignment_extension(&calls[2]["params"])
    );
    assert_eq!(calls[2]["params"]["hold_id"], HOLD);
}

/// A run can move to a renewed admission before it starts. The first admission
/// placed the hold, but the renewed one needs it.
#[tokio::test]
async fn a_hold_that_a_renewed_admission_shares_outlives_the_first_one() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let first = granted(&runner, &request("fixture-run")).await;
    let renewed = granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
    assert_eq!(renewed["budget_hold"], first["budget_hold"]);
    observe(&runner, false, "run_finished", "fixture-run", "end").await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
}

/// The report about the first admission can overtake or follow the question
/// for the second one, and both are about the same conversation.
#[tokio::test]
async fn a_late_end_of_the_first_admission_releases_only_its_own_hold() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let later = json!({"decision":"allow","hold_id":LATER_HOLD,"hold_expires_at_ms":EXPIRES});
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(later), Some(json!({"released":true}))],
        )
        .await;
        let again = "fixture-run:00000000000000a1";
        granted(&runner, &on(caller_bearing, request("fixture-run"))).await;
        let mut second = on(caller_bearing, request(again));
        second["conversation_key"] = json!("fixture-run");
        let second = granted(&runner, &second).await;
        assert_eq!(second["budget_hold"]["hold_id"], LATER_HOLD);
        observe(
            &runner,
            caller_bearing,
            "run_finished",
            "fixture-run",
            "end-1",
        )
        .await;
        assert_eq!(releases(&owner), [released(HOLD)]);
        observe(&runner, caller_bearing, "admission_started", again, "start").await;
        observe(&runner, caller_bearing, "run_finished", again, "end-2").await;
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn an_unused_grant_without_a_hold_calls_nobody() {
    for paid in [true, false] {
        let (subject, runner) = setup(paid, true).await;
        let answers = paid.then(|| Some(json!({"decision":"allow"})));
        let asked = usize::from(paid);
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            answers.into_iter().collect(),
        )
        .await;
        let id = "fixture-no-hold";
        let grant = granted(&runner, &request(id)).await;
        assert!(grant.get("budget_hold").is_none(), "{grant}");
        observe(&runner, false, "run_finished", id, "end").await;
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), asked, "{calls:?}");
    }
}

fn restart(subject: &KitSubject) {
    let shared = subject.harness().credentials();
    let credentials = shared.lock().unwrap();
    credentials.spending_tracker.forget_holds_for_test();
}

/// The runner gives up while routing still waits for the verdict. That end
/// can't give back a hold of an admission that hasn't been granted yet.
#[tokio::test]
async fn a_concurrent_grant_survives_cancellation_until_its_own_end() {
    let _held_replies = HeldReplyTimeout::extend();
    for (caller_bearing, release) in [(false, false), (true, false), (false, true)] {
        let (subject, runner) = setup(true, true).await;
        let (verdict, waiting) = tokio::sync::oneshot::channel();
        let owner = Provider::script(
            &subject.harness(),
            running_owner(),
            vec![Reply::Wait(waiting), Reply::Now(json!({"released":true}))],
        )
        .await;
        let id = "fixture-overtaken";
        let params = on(caller_bearing, request(id));
        let budget = subject
            .harness()
            .credentials()
            .lock()
            .unwrap()
            .spending_tracker
            .clone();
        let key = (format!("reserved:{}", fixture::RUNNER_ONE), id.to_owned());
        // A new connection does not share the old one's frame queue. The
        // spending check must still serialize these calls by admission id.
        let routes = BoundRoutes::for_test(runner.channel, runner.epoch, &key.0);
        let admit = async {
            let frame = runner.request_frame("route.account_for", &params);
            let mut replies = runner.harness.dispatch_on(frame, &routes).await;
            let frame = replies.recv().await.unwrap();
            assert_no_pending_refusal(&frame, || runner.harness.enforced());
            let answer: Value = serde_json::from_slice(&frame.body).unwrap();
            (frame.header.ty, answer)
        };
        let end = async {
            // The handler runs on a separate thread. Starting the futures in
            // order doesn't prove that the spending question reached the owner.
            owner.received.notified().await;
            if release {
                let (ty, answer) = runner
                    .call("route.account_release", &json!({"admission_id":id}))
                    .await;
                assert_eq!(ty, FrameType::Response, "{answer}");
                let members: Vec<_> = answer["result"].as_object().unwrap().keys().collect();
                assert_eq!(members, ["release"]);
                assert_eq!(answer["result"]["release"]["released"], false);
            } else {
                let answer = observe(&runner, caller_bearing, "run_finished", id, "end").await;
                assert_eq!(answer["bound"], false);
            }
        };
        let ((ty, answer), (), ()) = tokio::join!(admit, end, async {
            while !budget.has_waiter_for_test(&key) {
                assert!(
                    !verdict.is_closed(),
                    "the spending check ended before cancellation reached it"
                );
                tokio::task::yield_now().await;
            }
            verdict.send(allow()).unwrap();
        });
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
        assert!(releases(&owner).is_empty());
        assert!(excluded_holds(&subject).is_empty());
        assert_eq!(
            runner.call("route.account_for", &params).await,
            (ty, answer)
        );
        assert!(releases(&owner).is_empty());
        observe(&runner, caller_bearing, "run_finished", id, "actual-end").await;
        assert_eq!(
            releases(&owner),
            [released(HOLD)],
            "caller={caller_bearing} release={release}"
        );
        assert_eq!(excluded_holds(&subject), [HOLD]);
    }
}

/// A release before the question must not poison a later admission with the
/// same id. A runner that gave up repeats the release after its own timeout.
#[tokio::test]
async fn a_release_before_the_question_can_be_repeated_after_the_grant() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        unused_release_owner(running_owner()),
        vec![Some(allow()), Some(json!({"released":true}))],
    )
    .await;
    let id = "fixture-early-release";
    let release = json!({"admission_id":id});
    let (ty, first) = runner.call("route.account_release", &release).await;
    assert_eq!(ty, FrameType::Response, "{first}");
    assert_eq!(first["result"]["release"]["released"], false);
    assert_eq!(first["result"]["release"]["state"], Value::Null);
    assert!(owner.calls.lock().unwrap().is_empty());
    let answer = granted(&runner, &request(id)).await;
    assert_eq!(answer["budget_hold"]["hold_id"], HOLD);
    let (ty, second) = runner.call("route.account_release", &release).await;
    assert_eq!(ty, FrameType::Response, "{second}");
    assert_eq!(second["result"]["release"]["released"], true);
    assert_eq!(releases(&owner), [released(HOLD)]);
}

/// Holds are remembered in memory only. The stored answer names them, too.
#[tokio::test]
async fn an_admission_that_ends_unstarted_after_a_restart_gives_its_hold_back() {
    for release in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(json!({"released":true}))],
        )
        .await;
        let id = "fixture-before-restart";
        granted(&runner, &request(id)).await;
        restart(&subject);
        if release {
            let params = json!({"admission_id":id});
            let (ty, answer) = runner.call("route.account_release", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
        } else {
            observe(&runner, false, "run_finished", id, "end").await;
            observe(&runner, false, "run_finished", id, "end-again").await;
        }
        assert_eq!(releases(&owner), [released(HOLD)], "release={release}");
    }
}

/// Once its run has ended, a renewal or a reassignment asks its own question and
/// gets a hold of its own. After a restart only its stored answer says so.
#[tokio::test]
async fn a_later_admissions_own_hold_is_given_back_after_a_restart() {
    for (mode, caller_bearing, release) in [
        ("renew", false, false),
        ("renew", true, false),
        ("renew", false, true),
        ("reassign", false, false),
    ] {
        let (subject, runner) = setup(true, true).await;
        let later = json!({"decision":"allow","hold_id":LATER_HOLD,"hold_expires_at_ms":EXPIRES});
        let owner = Provider::register(
            &subject.harness(),
            unused_release_owner(running_owner()),
            vec![Some(allow()), Some(later), Some(json!({"released":true}))],
        )
        .await;
        let first = started(&runner).await;
        observe(&runner, false, "run_finished", "fixture-run", "end-1").await;
        let id = "fixture-later";
        let again = granted(&runner, &on(caller_bearing, under_pin(id, mode, &first))).await;
        assert_eq!(again["budget_hold"]["hold_id"], LATER_HOLD);
        assert!(again.get("budget_hold_placed").is_none(), "{again}");
        restart(&subject);
        if release {
            let params = json!({"admission_id":id});
            let (ty, answer) = runner.call("route.account_release", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
        } else {
            observe(&runner, caller_bearing, "run_finished", id, "end-2").await;
        }
        observe(&runner, caller_bearing, "run_finished", id, "end-again").await;
        assert_eq!(
            releases(&owner),
            [released(LATER_HOLD)],
            "{mode} caller={caller_bearing} release={release}"
        );
        assert_eq!(owner.calls.lock().unwrap()[1]["params"]["request_id"], id);
    }
}

#[tokio::test]
async fn a_restart_doesnt_release_a_hold_that_something_still_needs() {
    // A renewal that is still open shares the hold.
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let first = granted(&runner, &request("fixture-run")).await;
    let renewed = granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
    assert_eq!(renewed["budget_hold"], first["budget_hold"]);
    restart(&subject);
    observe(&runner, false, "run_finished", "fixture-run", "end").await;
    assert_eq!(releases(&owner), [] as [Value; 0]);

    // A renewal ends, but the run that it was for goes on.
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let first = started(&runner).await;
    granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
    restart(&subject);
    observe(&runner, false, "run_finished", "fixture-renewed", "end-1").await;
    observe(&runner, false, "run_finished", "fixture-run", "end-2").await;
    assert_eq!(releases(&owner), [] as [Value; 0]);
}

/// Whoever of two admissions that share a hold ends last gives it back.
#[tokio::test]
async fn the_last_unused_admission_on_a_shared_hold_gives_it_back() {
    for order in [
        ["fixture-run", "fixture-renewed"],
        ["fixture-renewed", "fixture-run"],
    ] {
        let (subject, runner) = setup(true, true).await;
        let owner = Provider::register(
            &subject.harness(),
            unused_release_owner(running_owner()),
            vec![Some(allow()), Some(allow()), Some(json!({"released":true}))],
        )
        .await;
        let first = granted(&runner, &request("fixture-run")).await;
        granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
        observe(&runner, false, "run_finished", order[0], "end-1").await;
        assert_eq!(releases(&owner), [] as [Value; 0], "{order:?}");
        observe(&runner, false, "run_finished", order[1], "end-2").await;
        assert_eq!(releases(&owner), [released(HOLD)], "{order:?}");
    }
}

/// A run that moved to its renewed admission and started there needs the hold
/// that the first admission placed.
#[tokio::test]
async fn a_run_on_a_renewed_admission_keeps_the_shared_hold() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let first = granted(&runner, &request("fixture-run")).await;
    granted(&runner, &under_pin("fixture-renewed", "renew", &first)).await;
    observe(&runner, false, "run_finished", "fixture-run", "end-1").await;
    observe(
        &runner,
        false,
        "admission_started",
        "fixture-renewed",
        "start",
    )
    .await;
    observe(&runner, false, "run_finished", "fixture-renewed", "end-2").await;
    assert_eq!(releases(&owner), [] as [Value; 0]);
}

/// The start report can get lost. An attempt shows that the run was there.
#[tokio::test]
async fn an_attempt_without_a_start_report_leaves_the_hold_to_the_runner() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
    let id = "fixture-lost-start";
    granted(&runner, &request(id)).await;
    observe(&runner, false, "attempt", id, "attempt").await;
    observe(&runner, false, "run_finished", id, "end").await;
    assert_eq!(releases(&owner), [] as [Value; 0]);
}

/// Without a start report a run counts as one in flight for a minute only. Its
/// renewals still ask the run's own question, or each would place a hold.
#[tokio::test]
async fn renewals_of_a_run_without_a_start_report_share_one_hold() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow()), Some(allow())],
    )
    .await;
    let at = crate::now_ms();
    let first = granted(&runner, &request("fixture-run")).await;
    for (n, later) in [61_000, 20 * 60_000].into_iter().enumerate() {
        let _clock = crate::InjectedClock::set(at + later);
        let id = format!("fixture-run/renew/{n}");
        let renewed = granted(&runner, &under_pin(&id, "renew", &first)).await;
        assert_eq!(renewed["budget_hold"], first["budget_hold"]);
    }
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    for call in calls.iter() {
        assert_eq!(call["method"], "budget.verdict");
        assert_eq!(call["params"]["request_id"], "fixture-run");
        assert!(call["params"].get("hold_id").is_none(), "{call}");
    }
}

/// Ends the run after the renewal's verdict, just before its turn in the writer.
/// Only the second pass over the logins has the verdict.
fn end_run_before_the_grant(subject: &KitSubject, renewal: &'static str, used: bool) {
    use crate::account_selection::admission::after_roster_prepared;
    let harness = subject.harness();
    after_roster_prepared(renewal, move || {
        after_roster_prepared(renewal, move || {
            let now = crate::now_ms() as i64;
            crate::account_writer::execute(
                harness.store(),
                striatum_store::AccountCommandKind::Repair,
                move |tx| {
                    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
                    let run = tx.admission(&principal, "fixture-run")?.unwrap();
                    let reported = used.then_some("fixture-run");
                    assert!(tx.finish_run(&principal, &run, reported, now)?.is_some());
                    Ok(())
                },
            )
            .unwrap();
        });
    });
}

/// The verdict was about the run, and so is the hold. Whoever ends the run gives
/// that hold back, so a renewal that outlives the run has to ask for itself.
#[tokio::test]
async fn a_renewal_isnt_granted_on_the_hold_of_a_run_that_ended_meanwhile() {
    for (caller_bearing, used) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("caller={caller_bearing} used={used}");
        let (subject, runner) = setup(true, true).await;
        let later = json!({"decision":"allow","hold_id":LATER_HOLD,"hold_expires_at_ms":EXPIRES});
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(allow()), Some(later)],
        )
        .await;
        let first = if used {
            started(&runner).await
        } else {
            granted(&runner, &request("fixture-run")).await
        };
        end_run_before_the_grant(&subject, "fixture-renewed", used);
        let renewal = on(
            caller_bearing,
            under_pin("fixture-renewed", "renew", &first),
        );
        let (ty, refused) = runner.call("route.account_for", &renewal).await;
        assert_eq!(ty, FrameType::Error, "{case}: {refused}");
        assert_eq!(refused["code"], "account_selection_unavailable", "{case}");
        no_admission(&subject, "fixture-renewed");

        let renewed = granted(&runner, &renewal).await;
        assert_eq!(renewed["budget_hold"]["hold_id"], LATER_HOLD, "{case}");
        let calls = owner.calls.lock().unwrap();
        let asked: Vec<_> = calls
            .iter()
            .map(|call| call["params"]["request_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            asked,
            ["fixture-run", "fixture-run", "fixture-renewed"],
            "{case}"
        );
    }
}

/// A late allow under the predecessor's ID doesn't tell us whether the owner
/// matched usage to its hold. Even an unused end can't give that hold back.
#[tokio::test]
async fn a_hold_named_after_the_run_ended_is_left_to_its_issuer() {
    let _held_replies = HeldReplyTimeout::extend();
    const NEW_HOLD: &str = "fixture-hold-after-the-end";
    let allowed =
        |hold: &str| json!({"decision":"allow","hold_id":hold,"hold_expires_at_ms":EXPIRES});
    // New settings that are saved meanwhile make the renewal start again with the
    // answer that it has.
    for (used, new_settings) in [(false, false), (true, false), (false, true), (true, true)] {
        let case = format!("used={used} new_settings={new_settings}");
        let (subject, runner) = setup(true, true).await;
        let harness = subject.harness();
        let running = || {
            crate::account_state::snapshot(harness.store())
                .unwrap()
                .admissions
                .open_admission(&format!("reserved:{}", fixture::RUNNER_ONE), "fixture-run")
                .is_some()
        };
        let (verdict, waiting) = tokio::sync::oneshot::channel();
        let mut answers = vec![Reply::Now(allow()), Reply::Wait(waiting)];
        if !used {
            answers.push(Reply::Now(json!({"released":true})));
        }
        answers.push(Reply::Now(allowed(LATER_HOLD)));
        let owner = Provider::script(&subject.harness(), running_owner(), answers).await;
        let first = if used {
            started(&runner).await
        } else {
            granted(&runner, &request("fixture-run")).await
        };
        owner.received.notified().await;
        let renewal = under_pin("fixture-renewed", "renew", &first);
        let ((ty, refused), (), ()) = tokio::join!(
            runner.call("route.account_for", &renewal),
            async {
                owner.received.notified().await;
                observe(&runner, false, "run_finished", "fixture-run", "end").await;
            },
            async {
                while running() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                if new_settings {
                    harness.replace_settings(|config| {
                        config["model_limits"][fixture::HOLD_FIRST] =
                            json!({"output_tokens":4_000});
                    });
                }
                verdict
                    .send(allowed(if used { HOLD } else { NEW_HOLD }))
                    .unwrap();
            }
        );
        assert_eq!(ty, FrameType::Error, "{case}: {refused}");
        assert_eq!(refused["code"], "account_selection_unavailable", "{case}");
        no_admission(&subject, "fixture-renewed");
        let given_back = || {
            // The two ends don't wait for each other.
            let mut holds: Vec<_> = releases(&owner)
                .iter()
                .map(|call| call["params"]["hold_id"].as_str().unwrap().to_owned())
                .collect();
            holds.sort();
            holds
        };
        let expected: &[&str] = if used { &[] } else { &[HOLD] };
        assert_eq!(given_back(), expected, "{case}");
        assert_eq!(excluded_holds(&subject), expected, "{case}");

        let renewed = granted(&runner, &renewal).await;
        assert_eq!(renewed["budget_hold"]["hold_id"], LATER_HOLD);
        assert_eq!(given_back(), expected, "{case}");
    }
}
