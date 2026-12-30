use super::super::budget_request_vectors_tests::{linked_run_request, RUN_PRICE_NANOS};
use super::*;

fn set_input_rate(subject: &KitSubject, rate: f64) {
    pricing_tests::set_rates(
        subject,
        [Some(rate), Some(1.0)],
        &[("rate.input", rate), ("rate.output", 1.0)],
    );
}

async fn assert_rate_rise_vetoes(granted_key: &str, caller_bearing: bool) {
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
