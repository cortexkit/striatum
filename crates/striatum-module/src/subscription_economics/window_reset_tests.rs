//! What a plan has for background work around a reset, without a stated reset,
//! and before or long after its last reading.

use super::*;
use crate::account_quota::StoredReading;
use crate::account_selection::rfc3339;
use striatum_core::model_router::{select_model_route, SelectModelRouteInput};

const NOW: i64 = 1_800_000_000_000;
const MINUTE: i64 = 60_000;
const PLAN: &str = "acme/large_plan";
const ACCOUNT: &str = "example-account";

/// One account of the plan, read at `NOW`.
fn read(used: f64, resets_at: Option<i64>) -> AccountQuotaState {
    let mut state = AccountQuotaState::default();
    state.readings.readings.insert(
        ("acme-source".into(), ACCOUNT.into()),
        StoredReading {
            provider: "acme-source".into(),
            account_id: ACCOUNT.into(),
            received_at_ms: NOW,
            tombstoned_at_ms: None,
            entry: json!({"provider":"acme-source", "apiProvider":"acme", "account":ACCOUNT,
                "fetchedAt":rfc3339(NOW),
                "usage":{"secondary":{"usedPercent":used, "windowKind":"weekly",
                    "windowMinutes":10_080, "resetsAt":resets_at.map(rfc3339)}}}),
        },
    );
    state
}

/// The plan gives eighteen times its cost.
fn report() -> Value {
    json!({"latest":[{"quota_provider":"acme-source", "plan":PLAN, "routing_eligible":true,
        "multiplier":18.0, "interval_end_ms":NOW - MINUTE, "observation_day":"2027-01-15",
        "plan_prices":[{"account_ref":ACCOUNT, "plan":PLAN,
            "monthly_nanos":200_000_000_000_i64}]}]})
}

fn fact(provider: &str, dollars: f64) -> ModelFact {
    serde_json::from_value(json!({
        "providerID":provider, "modelID":"large", "confidence":"curated",
        "scores":{"elo":1900.0,"eq":1900.0,"speed":0.0}, "costPerMTokOut":dollars
    }))
    .unwrap()
}

/// The snapshot that a selection at `now` gets from pools built earlier.
fn snapshot(economics: &EconomicsCache, now: i64, keep_free: f64) -> ModelRouteStateSnapshot {
    let mut snapshot = ModelRouteStateSnapshot {
        now: now as f64,
        ..Default::default()
    };
    let pricing = RoutePricing {
        keep_free_percent: HashMap::from([("acme".into(), keep_free)]),
        ..Default::default()
    };
    let facts = [fact("acme", 20.0), fact("tolled", 60.0)];
    overlay_economics(economics, &mut snapshot, &facts, now, &pricing);
    snapshot
}

fn pool(economics: &EconomicsCache, now: i64, keep_free: f64) -> Arc<SubscriptionPool> {
    let snapshot = snapshot(economics, now, keep_free);
    let state = &snapshot.by_capacity
        [&striatum_core::CapacityId::from_parts("acme", "large").to_owned_id()];
    Arc::clone(state.subscription_pool.as_ref().unwrap())
}

/// The model that a background job gets, from the plan or with a paid key.
fn picked(economics: &EconomicsCache, now: i64) -> String {
    let facts = vec![fact("acme", 20.0), fact("tolled", 60.0)];
    select_model_route(SelectModelRouteInput {
        target_agent: "prefrontal.mason".into(),
        target_is_head: false,
        requirements: striatum_core::model_facts::ModelRequirements { iq: 50.0, eq: 0.0 },
        available_models: facts
            .iter()
            .map(|fact| fact.route_id().capacity().legacy_capacity_key())
            .collect(),
        facts,
        runtime_snapshot: Some(snapshot(economics, now, 20.0)),
        exclude_route_keys: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: Some(Box::new(|route| route.id().capacity().provider() == "acme")),
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: Default::default(),
        providers_without_cache_write_reports: Default::default(),
    })
    .unwrap()
    .route_key
}

/// The dearer paid key only gets the job when the plan counts as held back.
#[test]
fn a_plan_with_a_new_week_gets_the_job_before_a_paid_key() {
    let after = NOW + 2 * MINUTE;
    let spent = read(100.0, Some(NOW + MINUTE));
    let before_reset = build(&spent, &report(), &Value::Null, NOW);
    assert_eq!(
        picked(&before_reset, NOW),
        "tolled/large",
        "the week is used up"
    );
    assert_eq!(picked(&before_reset, after), "acme/large", "a cached pool");
    let rebuilt = build(&spent, &report(), &Value::Null, after);
    assert_eq!(
        picked(&rebuilt, after),
        "acme/large",
        "a pool built after the reset"
    );
    assert_eq!(
        pool(&before_reset, after, 20.0),
        pool(&rebuilt, after, 20.0),
        "a cached pool says the same as a new one"
    );
    let account = pool(&rebuilt, after, 20.0).plans[0].accounts[0].clone();
    assert_eq!(
        (account.weekly_used, account.weekly_remaining_fraction),
        (0.0, 1.0)
    );

    let unused = build(&read(0.0, None), &report(), &Value::Null, NOW);
    assert_eq!(picked(&unused, NOW), "acme/large", "no reset is stated yet");
}

#[test]
fn a_use_without_a_stated_reset_counts_with_the_whole_window_ahead() {
    for (used, available) in [(50.0, true), (81.0, false)] {
        let economics = build(&read(used, None), &report(), &Value::Null, NOW);
        let pool = pool(&economics, NOW + 5 * MINUTE, 20.0);
        let account = &pool.plans[0].accounts[0];
        assert_eq!(account.weekly_used, used);
        assert_eq!(account.weekly_remaining_fraction, 1.0);
        assert_eq!(pool.available(20.0, false), available, "{used}");
    }
}

#[test]
fn a_plan_keeps_its_measured_value_over_the_reset() {
    let state = read(97.0, Some(NOW + MINUTE));
    for (built_at, now) in [
        (NOW, NOW),
        (NOW, NOW + 2 * MINUTE),
        (NOW + 2 * MINUTE, NOW + 2 * MINUTE),
    ] {
        let economics = build(&state, &report(), &Value::Null, built_at);
        let price = pool(&economics, now, 0.0)
            .price(1.0, None, 0.0, false)
            .unwrap();
        assert_eq!(price.value_multiplier, 18.0, "{built_at} {now}");
    }
}

/// The pool is as old as its last refresh, which after a sleep can be long ago.
#[test]
fn a_reading_counts_for_twenty_minutes_as_for_the_account_allocator() {
    let state = read(30.0, Some(NOW + 60 * MINUTE));
    let cached = build(&state, &report(), &Value::Null, NOW);
    for (minutes, known) in [(19, true), (20, false)] {
        let now = NOW + minutes * MINUTE;
        let rebuilt = build(&state, &report(), &Value::Null, now);
        for economics in [&cached, &rebuilt] {
            assert_eq!(
                pool(economics, now, 20.0).available(20.0, false),
                known,
                "{minutes}"
            );
        }
    }
}

/// A login is there before Usage Limits has read it once. Without a share kept
/// free, the plan serves from the first request on.
#[test]
fn a_new_login_serves_before_its_first_reading_and_takes_its_value_from_it() {
    let quote = |state: &AccountQuotaState| {
        let economics = build(state, &report(), &Value::Null, NOW);
        let pool = pool(&economics, NOW, 0.0);
        assert!(pool.available(0.0, false));
        let price = pool.price(1.0, None, 0.0, false).unwrap();
        (price.value_multiplier, price.value_source)
    };
    let unread = AccountQuotaState::default();
    assert!(!quota_was_read(&unread, "acme"));
    assert_eq!(quote(&unread), (1.0, "unmeasured".to_owned()));
    let read = read(0.0, None);
    assert!(quota_was_read(&read, "acme"));
    assert_eq!(quote(&read), (18.0, "astrocyte 2027-01-15".to_owned()));
}
