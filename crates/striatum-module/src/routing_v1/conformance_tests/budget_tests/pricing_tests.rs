use super::*;
use crate::fusiform_catalog::PlaneCatalog;
use striatum_core::billing::{BillingPlane, BillingRate};

const ZERO_RATES: &[(&str, f64)] = &[("rate.input", 0.0), ("rate.output", 0.0)];

pub(super) async fn setup_with_rates(
    single_account: bool,
    fact_rates: [Option<f64>; 2],
    plane_rates: &[(&str, f64)],
) -> (KitSubject, Route) {
    let (subject, runner) = setup(true, single_account).await;
    set_rates(&subject, fact_rates, plane_rates);
    (subject, runner)
}

pub(super) fn set_rates(
    subject: &KitSubject,
    fact_rates: [Option<f64>; 2],
    plane_rates: &[(&str, f64)],
) {
    let catalog = fixture::continue_catalog();
    let (rank, model) = catalog
        .models
        .iter()
        .enumerate()
        .find(|(_, model)| {
            model.provider == fixture::SUBSCRIPTION_PROVIDER && model.model == "model-c"
        })
        .unwrap();
    let mut fact = catalog_fact(model, rank);
    fact.family = model.family.clone();
    [fact.input_rate, fact.cost_per_m_tok_out] = fact_rates;
    let harness = subject.harness();
    harness
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
    publish_plane_rates(subject, fact, plane_rates);
}

pub(super) fn publish_plane_rates(
    subject: &KitSubject,
    mut fact: striatum_core::ModelFact,
    plane_rates: &[(&str, f64)],
) {
    fact.billing_plane = Some(BillingPlane {
        provider_id: fact.provider_id.clone(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "fixture API key".into(),
        rates: plane_rates
            .iter()
            .map(|&(key, rate)| (key.into(), BillingRate::Priced { rate }))
            .collect(),
    });
    let shared = subject.harness().credentials();
    let mut credentials = shared.lock().unwrap();
    let catalog =
        PlaneCatalog::ordinary_test_catalog(&[fact]).with_wire_apis(&credentials.wire_apis);
    credentials.publish_billing_catalog(catalog);
}

fn zero_limit() -> Value {
    json!({"scope":"overall","period":"day","limit_nanos":0,"spent_nanos":99480,"resets_at_ms":EXPIRES})
}

async fn refusing_owner(subject: &KitSubject) -> Provider {
    Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"refuse","limit":zero_limit()}))],
    )
    .await
}

#[tokio::test]
async fn free_metered_admission_skips_the_zero_spend_limit() {
    let (subject, runner) = setup_with_rates(true, [Some(0.0); 2], ZERO_RATES).await;
    let owner = refusing_owner(&subject).await;
    let params = request("fixture-free-model");
    let (ty, answer) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{answer}; budget calls: {calls:?}");
    assert_eq!(answer["result"]["account"]["method"], "apikey");
    assert_eq!(answer["result"]["account"]["credential_id"], "credential-1");
    assert!(answer["result"].get("budget_hold").is_none());
    assert!(calls.is_empty(), "{calls:?}");
}

async fn assert_spend_refused(
    fact_rates: [Option<f64>; 2],
    plane_rates: &[(&str, f64)],
    expected_nanos: u64,
) {
    let (subject, runner) = setup_with_rates(true, fact_rates, plane_rates).await;
    let owner = refusing_owner(&subject).await;
    let params = request("fixture-metered-model");
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached");
    assert_eq!(answer["detail"]["limit"], zero_limit());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(calls[0]["params"]["credential_id"], "credential-1");
    assert_eq!(calls[0]["params"]["est_cost_nanos"], expected_nanos);
}

#[tokio::test]
async fn positive_input_rate_still_checks_the_zero_spend_limit() {
    assert_spend_refused(
        [Some(0.0); 2],
        &[("rate.input", 2.0), ("rate.output", 0.0)],
        2_048_000,
    )
    .await;
}

#[tokio::test]
async fn positive_cache_rate_keeps_the_spending_check() {
    assert_spend_refused(
        [Some(0.0); 2],
        &[
            ("rate.input", 0.0),
            ("rate.output", 0.0),
            ("rate.cache_read", 2.0),
        ],
        1,
    )
    .await;
}

#[tokio::test]
async fn positive_fact_rate_keeps_the_spending_check() {
    assert_spend_refused([Some(2.0), Some(0.0)], ZERO_RATES, 1).await;
}

#[tokio::test]
async fn unpriced_metered_admission_checks_the_one_nanodollar_minimum() {
    assert_spend_refused([None; 2], &[], 1).await;
}

#[tokio::test]
async fn free_metered_continuation_skips_the_zero_spend_limit() {
    let (subject, runner) = setup_with_rates(false, [Some(0.0); 2], ZERO_RATES).await;
    // Install the tracker after starting the run so this test isolates the continuation check.
    let (original, params) = start_continuation(&runner, "fixture-free-model-continued").await;
    assert_eq!(original["account"]["method"], "apikey");
    let owner = refusing_owner(&subject).await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{answer}");
    let offer = &answer["result"];
    assert_eq!(offer["kind"], "offer", "{answer}; budget calls: {calls:?}");
    assert_ne!(
        offer["credential_id"].as_str().unwrap(),
        original["account"]["credential_id"].as_str().unwrap()
    );
    assert!(calls.is_empty(), "{calls:?}");
}

async fn setup_key_with_plan(covered: bool, single_account: bool) -> (KitSubject, Route) {
    let (subject, runner) = setup_with_rates(
        single_account,
        [Some(2.0), Some(3.0)],
        &[("rate.input", 2.0), ("rate.output", 3.0)],
    )
    .await;
    subject.harness().edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(covered);
    });
    (subject, runner)
}

#[tokio::test]
async fn plan_covered_api_key_admission_skips_the_spending_check() {
    let (subject, runner) = setup_key_with_plan(true, true).await;
    let owner = refusing_owner(&subject).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-plan-key"))
        .await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{answer}; budget calls: {calls:?}");
    assert_eq!(answer["result"]["account"]["method"], "apikey");
    assert_eq!(answer["result"]["account"]["credential_id"], "credential-1");
    assert!(answer["result"].get("budget_hold").is_none());
    assert!(calls.is_empty(), "{calls:?}");
}

#[tokio::test]
async fn pay_per_use_api_key_on_the_same_model_still_checks_spending() {
    let (subject, runner) = setup_key_with_plan(false, true).await;
    let owner = refusing_owner(&subject).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-pay-per-use-key"))
        .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(calls[0]["params"]["credential_id"], "credential-1");
}

#[tokio::test]
async fn plan_covered_api_key_continuation_skips_the_spending_check() {
    let (subject, runner) = setup_key_with_plan(true, false).await;
    let (original, params) = start_continuation(&runner, "fixture-plan-key-continued").await;
    assert_eq!(original["account"]["method"], "apikey");
    let owner = refusing_owner(&subject).await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{answer}");
    let offer = &answer["result"];
    assert_eq!(offer["kind"], "offer", "{answer}; budget calls: {calls:?}");
    let credential = offer["credential_id"].as_str().unwrap();
    assert_ne!(
        Some(credential),
        original["account"]["credential_id"].as_str()
    );
    assert!(matches!(credential, "credential-1" | "credential-2"));
    assert!(calls.is_empty(), "{calls:?}");
}

#[tokio::test]
async fn spending_outage_checks_a_renewal_only_when_the_same_key_is_not_covered() {
    use super::account_change_tests::{started, under_pin};
    use super::wait_answer_tests::{assert_wait, capable, opted_in};

    let (subject, _) = setup_key_with_plan(true, true).await;
    let runner = opted_in(&subject, true).await;
    let mut stopped = capable();
    stopped[0]["state"] = json!("stopped");
    let owner = Provider::script(&subject.harness(), stopped, vec![]).await;
    let first = started(&runner).await;
    assert_eq!(first["account"]["credential_id"], "credential-1", "{first}");
    assert!(first.get("budget_hold").is_none(), "{first}");

    let harness = subject.harness();
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    let renewed = under_pin("fixture-key-renewed", "renew", &first);
    assert_wait(runner.call("route.account_for", &renewed).await);
    no_admission(&subject, "fixture-key-renewed");
    let picker = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (ty, selected) = picker.call("route.select", &json!({
        "consumer": fixture::SUMMARY, "requirements": {"iq": 50}, "pin": fixture::HOLD_FIRST,
        "task_ref": "fixture-picker-during-spending-outage",
    })).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert_eq!(
        selected["result"]["route"]["provider"],
        fixture::SUBSCRIPTION_PROVIDER
    );

    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(true);
    });
    let (ty, answer) = runner.call("route.account_for", &renewed).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"], first["account"], "{answer}");
    assert!(owner.calls.lock().unwrap().is_empty());
}
