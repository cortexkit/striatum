//! A provider that charges a multiple of its base rates during peak hours must
//! be held at that multiple by the Spending Tracker estimate. The schedule is
//! Fusiform's real DeepSeek `time_windows` reply (both eras, with the Chinese
//! public-holiday exceptions), copied from its served-payloads golden at
//! commit 62368b98 into striatum-core's
//! `tests/fixtures/fusiform-time-windows-62368b98.json`. The fixture route
//! stands in for DeepSeek: each schedule is re-keyed to the fixture provider,
//! with its spans, exceptions and eras unchanged.

use super::*;
use crate::fusiform_catalog::PlaneCatalog;
use cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY;
use striatum_core::billing::{BillingPlane, BillingRate};

const GOLDEN: &str =
    include_str!("../../../../../striatum-core/tests/fixtures/fusiform-time-windows-62368b98.json");
const BOTH_SCHEDULES: &str = "catalog.get — time windows: DeepSeek peak rates and both schedules";

/// Monday 2026-09-14 02:00Z, inside the weekday 01:00-04:00 UTC peak.
pub(super) const WEEKDAY_PEAK: u64 = 1_789_351_200_000;
/// Monday 2026-09-14 05:00Z, between the two peaks.
const WEEKDAY_OFF_PEAK: u64 = 1_789_362_000_000;
/// Thursday 2026-10-01 02:00Z: peak hours, but National Day in China.
const NATIONAL_DAY_PEAK_HOUR: u64 = 1_790_820_000_000;

const INPUT_RATE: f64 = 2.0;
/// `request` sends 4096 initial input bytes, which routing counts as 1024
/// tokens; the output rate is zero, so the output reserve adds nothing.
const BASE_CATALOG_NANOS: u64 = 2_048_000;
const LINKED_PRICE_USD: f64 = 0.003;
const BASE_LINKED_NANOS: u64 = 3_000_000;

/// A served whole-catalog reply carrying only the DeepSeek schedules,
/// re-keyed to `provider`.
pub(super) fn schedules_reply(provider: &str) -> Vec<u8> {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let mut windows = golden["cases"][BOTH_SCHEDULES]["time_windows"].clone();
    let entries = windows.as_array_mut().unwrap();
    assert_eq!(entries.len(), 2, "both DeepSeek eras");
    for entry in entries {
        assert_eq!(entry["provider"], "deepseek");
        entry["provider"] = json!(provider);
    }
    serde_json::to_vec(&json!({
        "catalog_version": 1, "resolved_at_ms": 0, "models": {}, "time_windows": windows
    }))
    .unwrap()
}

/// Admit one paid API-key run at `at_ms` and return the estimate the Spending
/// Tracker was asked to hold. With `linked`, the admission names a selection
/// whose answer carries a per-task price.
async fn verdict_estimate(at_ms: u64, linked: bool) -> u64 {
    let _clock = crate::InjectedClock::set(at_ms);
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    let catalog = fixture::continue_catalog();
    let (rank, model) = catalog
        .models
        .iter()
        .enumerate()
        .find(|(_, model)| model.route_key() == fixture::HOLD_FIRST)
        .unwrap();
    let mut fact = catalog_fact(model, rank);
    fact.family = model.family.clone();
    fact.input_rate = Some(INPUT_RATE);
    fact.cost_per_m_tok_out = Some(0.0);
    harness
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
    fact.billing_plane = Some(BillingPlane {
        provider_id: fact.provider_id.clone(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "fixture API key".into(),
        rates: [("rate.input", INPUT_RATE), ("rate.output", 0.0)]
            .into_iter()
            .map(|(key, rate)| (key.into(), BillingRate::Priced { rate }))
            .collect(),
    });
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let plane = PlaneCatalog::ordinary_test_catalog(std::slice::from_ref(&fact))
            .with_wire_apis(&credentials.wire_apis)
            .with_test_catalog(&schedules_reply(&fact.provider_id));
        credentials.publish_billing_catalog(plane);
    }
    let owner = Provider::register(
        &harness,
        super::unpriced_tests::owner_with(&[BUDGET_RUN_ESTIMATE_CAPABILITY]),
        vec![Some(allow())],
    )
    .await;
    let mut params = request(&format!("time-window-{at_ms}-{linked}"));
    if linked {
        let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
        let (ty, selected) = caller
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY, "requirements":{"iq":50},
                    "task_ref":"time-window", "pin":fixture::HOLD_FIRST}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{selected}");
        // Link a copy of the selection whose answer carries a per-task price,
        // as a selection made with a task profile would.
        let mut decision = harness
            .store()
            .v1_decision(selected["result"]["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        decision.decision_id = format!("priced-{}", decision.decision_id);
        let mut answer = selected["result"].clone();
        answer["decision_id"] = json!(decision.decision_id);
        answer["price"] = json!({"basis":"metered",
            "rates_per_mtok":{"input":INPUT_RATE,"output":0},
            "estimated_task_usd":LINKED_PRICE_USD});
        harness
            .store()
            .v1_record_older_selection_for_test(&decision, Some(&answer.to_string()))
            .unwrap();
        params["decision_id"] = json!(decision.decision_id);
    }
    let (ty, admitted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["account"]["method"], "apikey");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(
        calls[0]["params"].get("est_covers"),
        linked.then(|| json!("run")).as_ref()
    );
    calls[0]["params"]["est_cost_nanos"].as_u64().unwrap()
}

#[tokio::test]
async fn catalog_rate_estimate_doubles_in_deepseek_peak_hours_only() {
    assert_eq!(
        verdict_estimate(WEEKDAY_PEAK, false).await,
        2 * BASE_CATALOG_NANOS,
        "weekday peak"
    );
    assert_eq!(
        verdict_estimate(WEEKDAY_OFF_PEAK, false).await,
        BASE_CATALOG_NANOS,
        "weekday off-peak"
    );
    assert_eq!(
        verdict_estimate(NATIONAL_DAY_PEAK_HOUR, false).await,
        BASE_CATALOG_NANOS,
        "public holiday"
    );
}

#[tokio::test]
async fn linked_selection_price_doubles_in_deepseek_peak_hours_only() {
    assert_eq!(
        verdict_estimate(WEEKDAY_PEAK, true).await,
        2 * BASE_LINKED_NANOS,
        "weekday peak"
    );
    assert_eq!(
        verdict_estimate(WEEKDAY_OFF_PEAK, true).await,
        BASE_LINKED_NANOS,
        "weekday off-peak"
    );
    assert_eq!(
        verdict_estimate(NATIONAL_DAY_PEAK_HOUR, true).await,
        BASE_LINKED_NANOS,
        "public holiday"
    );
}
