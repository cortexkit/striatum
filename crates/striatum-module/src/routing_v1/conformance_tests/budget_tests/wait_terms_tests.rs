use super::first_wait_tests::{choice, opted_in, wait};
use super::pricing_tests::{set_rates, setup_with_rates};
use super::wait_answer_tests::assert_wait;
use super::*;

const UNANSWERED: Reply = Reply::Refuse("unavailable");

fn price(subject: &KitSubject, input: f64) {
    set_rates(
        subject,
        [Some(input), Some(5.0)],
        &[("rate.input", input), ("rate.output", 5.0)],
    );
}

#[tokio::test]
async fn a_paid_wait_binds_the_alternate_estimate_form_actually_sent() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let modules = unpriced_tests::owner_with(&[
        cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
    ]);
    let trace = BindingTrace::default();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        modules,
        vec![
            Reply::Now(wait(json!(1731))),
            Reply::RefuseWire(include_bytes!(
                "../../../../fixtures/budget-unpriced-v1/refusal-malformed.json"
            )),
            Reply::Now(wait(json!(1731))),
        ],
        Some(trace.clone()),
    )
    .await;
    let params = request("fixture-alternate-wait-form");
    let priced = choice(runner.call("route.account_for", &params).await, Some(1731));
    let omitted = choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_ne!(
        priced, omitted,
        "the choice includes the sent form as well as the price"
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(
        calls[0]["params"]["est_cost_nanos"],
        calls[1]["params"]["est_cost_nanos"]
    );
    assert!(calls[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 1);
    assert!(calls[2]["params"].get("est_cost_nanos").is_none());
    let trace = trace.lock().unwrap();
    let checks: Vec<_> = trace
        .iter()
        .filter(|(method, _, _)| method == "budget.verdict")
        .collect();
    assert_eq!(checks.len(), 3);
    assert!(checks.iter().all(|check| check.1 == checks[0].1
        && check
            .2
            .as_array()
            .unwrap()
            .contains(&json!(cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER))));
}

#[tokio::test]
async fn a_kept_extension_wait_names_the_terms_from_before_repricing() {
    let (subject, _) = setup(true, false).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(wait(json!(1731))),
            UNANSWERED,
            Reply::Now(wait(json!(1731))),
            Reply::Now(wait(json!(1731))),
        ],
    )
    .await;
    let (_, params) = start_continuation(&runner, "fixture-kept-wait").await;
    let former = choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 30.0);
    let kept = choice(runner.call("route.account_for", &params).await, Some(1731));
    let new = choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_eq!(kept, former);
    assert_ne!(kept, new);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[2], calls[3]);
    assert_ne!(
        calls[3]["params"]["est_cost_nanos"],
        calls[4]["params"]["est_cost_nanos"]
    );
}

#[tokio::test]
async fn a_covering_strict_question_uses_live_rates_but_an_uncovered_one_is_refused() {
    let (subject, _) = setup(true, true).await;
    price(&subject, 2.000_000_1);
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(wait(json!(1731))),
            UNANSWERED,
            Reply::Now(wait(json!(1731))),
            Reply::Now(wait(json!(1731))),
            UNANSWERED,
        ],
    )
    .await;
    let id = "fixture-covering-wait";
    let params = request(id);
    let former = choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 2.000_000_2);
    let covered = choice(runner.call("route.account_for", &params).await, Some(1731));
    let current = choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_ne!(
        covered, former,
        "equal rounded amounts need not have equal rates"
    );
    assert_eq!(covered, current);
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 30.0);
    let (frame, refusal) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "account_unservable", "{refusal}");
    assert_eq!(
        refusal["detail"]["reason"], "spending_placement_changed",
        "{refusal}"
    );
    assert!(refusal["detail"].get("choice").is_none());
    no_admission(&subject, id);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5, "{calls:?}");
    assert_eq!(calls[1], calls[2]);
    assert_eq!(
        calls[2]["params"]["est_cost_nanos"],
        calls[3]["params"]["est_cost_nanos"]
    );
}
