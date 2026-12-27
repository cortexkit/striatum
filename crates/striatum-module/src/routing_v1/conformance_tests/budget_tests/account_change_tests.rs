use super::*;

pub(super) fn under_pin(id: &str, mode: &str, admitted: &Value) -> Value {
    let mut params = request(id);
    params["conversation_key"] = json!("fixture-run");
    params["mode"] = json!(mode);
    params["expected_pin"] = json!({
        "id": admitted["pin"]["id"], "generation": admitted["pin"]["generation"]
    });
    params
}

pub(super) async fn started(runner: &Route) -> Value {
    let (ty, admitted) = runner
        .call("route.account_for", &request("fixture-run"))
        .await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    observed(
        runner,
        json!({"kind":"admission_started","event_id":"started",
            "admission_id":"fixture-run","run_id":"fixture-run"}),
    )
    .await;
    admitted["result"].clone()
}

async fn observed(runner: &Route, observation: Value) {
    let (ty, answer) = runner.call("route.account_observe", &observation).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

pub(super) async fn key_refused(runner: &Route, admitted: &Value) {
    observed(
        runner,
        json!({"kind":"credential_refused","event_id":"key-refused",
            "admission_id":"fixture-run","provider_code":"billing_exhausted",
            "credential_id":admitted["account"]["credential_id"]}),
    )
    .await;
}

/// The id under which `fixture-moved` extends the hold of `fixture-run`.
pub(super) fn reassignment_extension(ask: &Value) -> String {
    super::paid_move_tests::extension_id(
        "fixture-run",
        "reassignment",
        "fixture-moved",
        ask,
        ask["est_cost_nanos"].as_u64(),
    )
}

fn refuse() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

/// Moving a run to another pay-per-use key spends on that key, so its limit
/// decides, on both forms of the request.
#[tokio::test]
async fn reassigning_onto_a_paid_key_at_its_limit_is_refused() {
    for legacy in [false, true] {
        let (subject, runner) = setup(true, false).await;
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(refuse())],
        )
        .await;
        let first = started(&runner).await;
        key_refused(&runner, &first).await;
        let mut moved = under_pin("fixture-moved", "reassign", &first);
        if legacy {
            moved["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let (ty, answer) = runner.call("route.account_for", &moved).await;
        assert_eq!(ty, FrameType::Error, "legacy={legacy}: {answer}");
        assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
        assert_eq!(answer["detail"], json!({"limit":limit()}), "{answer}");
        no_admission(&subject, "fixture-moved");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_ne!(
            calls[1]["params"]["credential_id"], first["account"]["credential_id"],
            "the limit of the new key decides"
        );
    }
}

/// The run's spend is matched to the id it was admitted under. A second hold
/// under the reassignment's id would never be matched and count again.
#[tokio::test]
async fn reassigning_extends_the_hold_of_the_run_it_moves() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let first = started(&runner).await;
    key_refused(&runner, &first).await;
    let (ty, moved) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-moved", "reassign", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{moved}");
    assert_ne!(
        moved["result"]["account"]["credential_id"],
        first["account"]["credential_id"]
    );
    assert_eq!(moved["result"]["budget_hold"], first["budget_hold"]);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let ask = &calls[1]["params"];
    assert_eq!(ask["request_id"], reassignment_extension(ask));
    assert_eq!(calls[1]["params"]["hold_id"], HOLD);
}

/// The Spending Tracker answers a repeated request id with the same hold and
/// adds nothing, so a renewal asks under the id its run was admitted with.
#[tokio::test]
async fn renewing_repeats_the_question_of_the_run_it_renews() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(allow()), Some(refuse())],
    )
    .await;
    let first = started(&runner).await;
    let (ty, renewed) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-renewed", "renew", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{renewed}");
    assert_eq!(renewed["result"]["account"], first["account"]);
    assert_eq!(renewed["result"]["budget_hold"], first["budget_hold"]);
    {
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[1]["params"]["request_id"], "fixture-run");
        assert!(calls[1]["params"].get("hold_id").is_none(), "{calls:?}");
        assert_eq!(
            calls[1]["params"]["est_cost_nanos"],
            calls[0]["params"]["est_cost_nanos"]
        );
    }
    // A run that was allowed without a hold is checked as things stand now.
    let (ty, refused) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-renewed-later", "renew", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
}

/// The hold's id lives in memory only. After a restart the run's own id gets
/// it back; another id would place a second one.
#[tokio::test]
async fn reassigning_after_a_restart_asks_under_the_runs_own_id() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        searching_owner(),
        vec![Some(allow()), Some(allow()), Some(allow())],
    )
    .await;
    let first = started(&runner).await;
    key_refused(&runner, &first).await;
    {
        let shared = subject.harness().credentials();
        let credentials = shared.lock().unwrap();
        credentials.spending_tracker.forget_holds_for_test();
    }
    let (ty, moved) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-moved", "reassign", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{moved}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[1]["params"]["request_id"], "fixture-run");
    assert!(calls[1]["params"].get("hold_id").is_none(), "{calls:?}");
    assert_eq!(calls[2]["params"]["hold_id"], HOLD);
}

/// The tracker may still have the hold after routing has lost its id. A limit
/// that refuses even the search for that hold refuses the move as well.
#[tokio::test]
async fn a_move_after_restart_respects_the_new_keys_limit_without_releasing_the_runs_hold() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        searching_owner(),
        vec![Some(allow()), Some(refuse())],
    )
    .await;
    let first = started(&runner).await;
    key_refused(&runner, &first).await;
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .forget_holds_for_test();
    let moved = under_pin("fixture-moved", "reassign", &first);
    let (ty, answer) = runner.call("route.account_for", &moved).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"], json!({"limit":limit()}));
    no_admission(&subject, "fixture-moved");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[1]["method"], "budget.verdict");
    let retry = &calls[1]["params"];
    assert_eq!(retry["request_id"], "fixture-run");
    assert!(retry.get("hold_id").is_none());
    // The search names no key, so its refusal is about all of them.
    // `paid_move_tests` has the refusal of the new key alone.
    assert_eq!(retry["est_cost_nanos"], 0);
    assert!(retry.get("credential_id").is_none());
}

/// A card for a move nobody waits for any more must not stay open once the
/// run has ended.
#[tokio::test]
async fn the_end_of_a_run_withdraws_the_card_of_its_reassignment() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(allow()),
            Some(json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})),
            Some(json!({"released":true})),
            Some(json!({"withdrawn":true})),
        ],
    )
    .await;
    let first = started(&runner).await;
    key_refused(&runner, &first).await;
    let (ty, paused) = runner
        .call(
            "route.account_for",
            &under_pin("fixture-moved", "reassign", &first),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{paused}");
    assert_eq!(paused["detail"]["card_id"], "fixture-card", "{paused}");
    observed(
        &runner,
        json!({"kind":"run_finished","event_id":"finished",
            "admission_id":"fixture-run","run_id":"fixture-run"}),
    )
    .await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_eq!(
        calls[3],
        json!({"method":"budget.withdraw","params":{
            "request_id":reassignment_extension(&calls[1]["params"])}})
    );
}

/// A person may answer a card after an hour. The run that waits for it is silent
/// meanwhile, and after half an hour it no longer counts as running.
#[tokio::test]
async fn a_card_that_is_approved_late_admits_the_move_and_the_renewal_it_was_for() {
    let at = crate::now_ms();
    for mode in ["reassign", "renew"] {
        let (subject, runner) = setup(true, false).await;
        let pending = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(allow()), Some(pending), Some(allow())],
        )
        .await;
        let first = started(&runner).await;
        if mode == "reassign" {
            key_refused(&runner, &first).await;
        }
        let asked = under_pin("fixture-later", mode, &first);
        let (ty, paused) = runner.call("route.account_for", &asked).await;
        assert_eq!(ty, FrameType::Error, "{mode}: {paused}");
        assert_eq!(paused["detail"]["card_id"], "fixture-card", "{paused}");

        let _clock = crate::InjectedClock::set(at + 45 * 60_000);
        let (ty, granted) = runner.call("route.account_for", &asked).await;
        assert_eq!(ty, FrameType::Response, "{mode}: {granted}");
        assert_eq!(granted["result"]["budget_hold"], first["budget_hold"]);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3, "{mode}: {calls:?}");
        assert_eq!(
            calls[2]["params"]["request_id"], calls[1]["params"]["request_id"],
            "{mode}: the card's own question is asked again"
        );
    }
}
