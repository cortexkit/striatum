use super::super::budget_request_vectors_tests::{linked_run_request, RUN_PRICE_NANOS};
use super::*;
use crate::task_profile_refresh::{
    build_snapshot, cache, publish_snapshot_for_test, reset_snapshot_for_test,
};

fn set_input_rate(subject: &KitSubject, rate: f64) {
    pricing_tests::set_rates(
        subject,
        [Some(rate), Some(1.0)],
        &[("rate.input", rate), ("rate.output", 1.0)],
    );
}

fn publish_output(harness: &Harness, output: f64) {
    let fact = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| {
            fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
        })
        .unwrap();
    let rows = (0..20)
        .map(|index| striatum_store::ClosedTaskUsage {
            workload: fixture::SUMMARY.into(),
            task_ref: format!("fixture-search-output-{index}"),
            provider_id: Some(fact.provider_id.clone()),
            selected_model_id: Some(fact.model_id.clone()),
            selected_variant: None,
            iq_bucket: Some(5),
            multi_model: false,
            multi_provider: false,
            totals: striatum_store::TaskTokenTotals {
                fresh_input: Some(2_000.0),
                cached_read: Some(0.0),
                cache_write: None,
                output_excluding_reasoning: Some(output),
                reasoning: Some(0.0),
            },
            closed_at_ms: 1_800_000_000_000,
        })
        .collect::<Vec<_>>();
    publish_snapshot_for_test(build_snapshot(&rows, std::slice::from_ref(&fact)));
    assert_eq!(cache().snapshot().typical_output(&fact), Some(output));
}

struct ClearProfiles;

impl Drop for ClearProfiles {
    fn drop(&mut self) {
        reset_snapshot_for_test();
    }
}

#[tokio::test]
async fn final_search_card_keeps_its_output_quote_but_rechecks_live_rates() {
    let _profiles = ClearProfiles;
    for caller_bearing in [false, true] {
        for (restart, raise_rate) in [(false, false), (true, false), (false, true)] {
            final_card_after_output_refresh(caller_bearing, restart, raise_rate).await;
        }
    }
}

async fn final_card_after_output_refresh(caller_bearing: bool, restart: bool, raise_rate: bool) {
    // At $2 per million input and $1 per million output, 300,000 input and
    // 64,000 usual output tokens cost 664,000,000 nanodollars.
    const ASKED_NANOS: u64 = 664_000_000;
    let (subject, _) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    set_input_rate(&subject, 2.0);
    publish_output(&harness, 64_000.0);
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Now(own_limit(B)),
            Reply::Now(json!({"decision":"pending", "limit":own_limit(A)["limit"], "card_id":"fixture-output-card"})),
            Reply::Now(allow()),
            Reply::Now(json!({"released":true})),
        ],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["request_input_tokens"] = json!(300_000);
    let (frame, pending) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{pending}");
    assert_eq!(pending["detail"]["card_id"], "fixture-output-card");
    let initial = owner.calls.lock().unwrap().clone();
    assert_eq!(initial.len(), 3);
    verify_question(&initial[0]["params"], ID, A);
    verify_question(&initial[1]["params"], ID, B);
    let final_ask = &initial[2];
    assert_eq!(final_ask["params"]["credential_id"], A);
    assert_eq!(final_ask["params"]["strict_placement"], true);
    assert_eq!(final_ask["params"]["est_cost_nanos"], ASKED_NANOS);
    assert!(final_ask["params"].get("card").is_none());
    let saved = record(&harness, ID).unwrap();
    assert_eq!(saved.record.outstanding.asked_output(), Some(64_000.0));

    let (subject, runner, owner, answered) = if restart {
        let (fresh, _) = final_question_tests::reopen(&harness).await;
        let harness = fresh.harness();
        assert_eq!(record(&harness, ID), Some(saved));
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
        let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
        (fresh, runner, owner, 0)
    } else {
        (subject, runner, owner, initial.len())
    };
    set_input_rate(&subject, if raise_rate { 3.0 } else { 2.0 });
    publish_output(&subject.harness(), 65_000.0);
    let (frame, answer) = runner.call("route.account_for", &params).await;
    if raise_rate {
        assert_eq!(frame, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        no_admission(&subject, ID);
        wait_for_release_dispatch(&owner.received, &owner.calls).await;
        assert_eq!(
            owner.calls.lock().unwrap()[answered + 1],
            json!({
                "method":"budget.release", "params":{"hold_id":HOLD}
            })
        );
    } else {
        assert_eq!(frame, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["account"]["credential_id"], A);
        assert_eq!(
            answer["result"]["budget_hold"]["first_step_nanos"],
            ASKED_NANOS
        );
    }
    assert_eq!(&owner.calls.lock().unwrap()[answered], final_ask);
}

async fn assert_rate_rise_vetoes(granted_key: &str, caller_bearing: bool) {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    set_input_rate(&subject, 2.0);
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let mut replies = Vec::new();
    if granted_key == B {
        replies.push(Reply::Now(own_limit(A)));
    }
    replies.extend([Reply::Wait(waiting), Reply::Now(json!({"released":true}))]);
    let owner = Provider::script(&harness, strict_owner(), replies).await;
    let params = on_account_surface(linked_run_request(&harness, ID).await, caller_bearing);
    let ask_count = if granted_key == A { 1 } else { 2 };
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, ask_count).await;
        let ask = owner.calls.lock().unwrap()[ask_count - 1].clone();
        verify_question(&ask["params"], ID, granted_key);
        assert_eq!(ask["params"]["est_covers"], "run");
        assert_eq!(ask["params"]["est_cost_nanos"], RUN_PRICE_NANOS);
        set_input_rate(&subject, 3.0);
        verdict.send(allow()).unwrap();
    });
    assert_eq!(
        ty,
        FrameType::Error,
        "a rate rise must veto the grant: {answer}"
    );
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    if granted_key == A {
        assert!(
            answer["message"]
                .as_str()
                .unwrap()
                .contains("price changed"),
            "{answer}"
        );
    }
    no_admission(&subject, ID);
    wait_for_release_dispatch(&owner.received, &owner.calls).await;
    assert_eq!(
        owner.calls.lock().unwrap()[ask_count],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
}

#[tokio::test]
async fn first_search_key_whole_run_grant_rechecks_asked_rates() {
    for caller_bearing in [false, true] {
        assert_rate_rise_vetoes(A, caller_bearing).await;
    }
}

#[tokio::test]
async fn alternate_search_key_whole_run_grant_rechecks_asked_rates() {
    for caller_bearing in [false, true] {
        assert_rate_rise_vetoes(B, caller_bearing).await;
    }
}

#[tokio::test]
async fn restarted_search_whole_run_grant_rechecks_asked_rates() {
    for caller_bearing in [false, true] {
        recheck_restarted_run_rates(caller_bearing).await;
    }
}

async fn recheck_restarted_run_rates(caller_bearing: bool) {
    let (subject, _) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    set_input_rate(&subject, 2.0);
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Now(own_limit(A)), Reply::Never],
    )
    .await;
    let params = on_account_surface(linked_run_request(&harness, ID).await, caller_bearing);
    let (ty, waiting) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{waiting}");
    assert_eq!(waiting["code"], "spend_check_unavailable", "{waiting}");
    let ask = owner.calls.lock().unwrap()[1].clone();
    verify_question(&ask["params"], ID, B);
    assert_eq!(ask["params"]["est_covers"], "run");

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    set_input_rate(&fresh, 3.0);
    let owner = Provider::register(
        &fresh.harness(),
        strict_owner(),
        vec![Some(allow()), Some(json!({"released":true}))],
    )
    .await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(
        ty,
        FrameType::Error,
        "a rate rise must veto the restarted grant: {answer}"
    );
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    no_admission(&fresh, ID);
    wait_for_release_dispatch(&owner.received, &owner.calls).await;
    assert_eq!(
        owner.calls.lock().unwrap().as_slice(),
        [
            ask,
            json!({"method":"budget.release","params":{"hold_id":HOLD}})
        ]
    );
}
