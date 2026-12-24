//! With a list under `purchased_credit_for`, a provider's bought API credit is
//! spent only for a consumer on it, and only on a request that pins that
//! provider's route. Such a run stops hard at the spending limit.

use super::*;

const PROVIDER: &str = fixture::SUBSCRIPTION_PROVIDER;

/// A consumer the listing doesn't name: a dotted child of the listed one,
/// which shares its owner and routing policy but not the spending permission.
fn child() -> String {
    format!("{}.lab", fixture::SUMMARY)
}

/// A reading like DeepSeek's: an API key whose granted balance is used up
/// while a bought balance remains. The bought pool's balance and its
/// `spendable` flag vary, so a test can empty or close it.
fn publish_spend_pools(harness: &Harness, purchased_minor: i64, purchased_spendable: Option<bool>) {
    let mut purchased = json!({
        "id":"purchased", "label":"Purchased credits", "funding":"purchased", "basis":"reported",
        "remaining":{"minor":purchased_minor, "exponent":2, "unit":"USD"}
    });
    if let Some(spendable) = purchased_spendable {
        purchased["spendable"] = json!(spendable);
    }
    let now = crate::now_ms();
    let entry = json!({
        "provider":"test-source", "apiProvider":PROVIDER, "source":"apikey",
        "fetchedAt":crate::account_selection::rfc3339(now as i64),
        "spend":[
            {"id":"granted", "label":"Granted balance", "funding":"granted", "basis":"reported",
             "remaining":{"minor":0, "exponent":2, "unit":"USD"}},
            purchased
        ]
    });
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(entry).unwrap()],
        refreshed_at_ms: now,
        available: true,
        ..Default::default()
    });
}

fn allow_listed(harness: &Harness, consumers: &[&str]) {
    harness.edit_config(|config| {
        config["purchased_credit_for"][PROVIDER] = json!(consumers);
    });
}

async fn select(
    harness: &Arc<Harness>,
    consumer: &str,
    pinned: bool,
    task: &str,
) -> (FrameType, Value) {
    let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
    let mut request = json!({"consumer":consumer, "requirements":{"iq":50}, "task_ref":task});
    if pinned {
        request["pin"] = json!(fixture::HOLD_FIRST);
    }
    caller.call("route.select", &request).await
}

/// The pinned route is refused on its quota wall, not on some other rule.
fn assert_walled(case: &str, ty: FrameType, answer: &Value) {
    assert_eq!(ty, FrameType::Error, "{case}: {answer}");
    assert_eq!(answer["code"], "pin_unavailable", "{case}: {answer}");
    assert_eq!(
        answer["detail"]["reason"], "quota_exhausted",
        "{case}: {answer}"
    );
}

fn selected_provider(answer: &Value) -> Option<&str> {
    answer["result"]["route"]["provider"].as_str()
}

async fn admit(runner: &Route, selected: &Value, id: &str) -> (FrameType, Value) {
    let mut params = request(id);
    params["decision_id"] = selected["result"]["decision_id"].clone();
    runner.call("route.account_for", &params).await
}

#[tokio::test]
async fn listed_consumer_pinned_request_spends_purchased_credit_with_a_hard_stop() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    allow_listed(&harness, &[fixture::SUMMARY]);
    publish_spend_pools(&harness, 1_300, None);

    let (ty, selected) = select(&harness, fixture::SUMMARY, true, "listed-pinned").await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert_eq!(selected_provider(&selected), Some(PROVIDER), "{selected}");

    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (ty, admitted) = admit(&runner, &selected, "listed-pinned-admission").await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["method"], "apikey",
        "{admitted}"
    );
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    // Priced as pay-per-use on the key, and refused at the limit, not carded.
    assert_eq!(calls[0]["params"]["card"], "never", "{calls:?}");
    assert!(
        calls[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 1,
        "{calls:?}"
    );

    // The allowance belongs to that one request: another consumer pinning the
    // same route still meets the wall.
    let (ty, other) = select(&harness, &child(), true, "other-after-listed").await;
    assert_walled("other after listed", ty, &other);
}

#[tokio::test]
async fn listed_consumer_refused_verdict_is_the_spend_limit_refusal() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    allow_listed(&harness, &[fixture::SUMMARY]);
    publish_spend_pools(&harness, 1_300, None);
    let (ty, selected) = select(&harness, fixture::SUMMARY, true, "listed-refused").await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let limit = json!({"scope":"overall","period":"day","limit_nanos":13_000_000_000_u64,
        "spent_nanos":13_000_000_000_u64,"resets_at_ms":EXPIRES});
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(json!({"decision":"refuse","limit":limit}))],
    )
    .await;
    let (ty, refused) = admit(&runner, &selected, "listed-refused-admission").await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
    assert_eq!(refused["detail"]["limit"], limit, "{refused}");
    assert!(refused["detail"].get("card_id").is_none(), "{refused}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["params"]["card"], "never", "{calls:?}");
}

#[tokio::test]
async fn unlisted_consumer_keeps_the_wall_and_the_ordinary_verdict() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    // Without a wall the same pinned request is served, so the refusal below
    // is the purchased-credit wall and not some other rule.
    let (ty, open) = select(&harness, &child(), true, "unlisted-open").await;
    assert_eq!(ty, FrameType::Response, "{open}");
    assert_eq!(selected_provider(&open), Some(PROVIDER), "{open}");
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (ty, admitted) = admit(&runner, &open, "unlisted-open-admission").await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0]["params"].get("card").is_none(), "{calls:?}");

    // Listing its parent gives this consumer nothing: names match exactly.
    allow_listed(&harness, &[fixture::SUMMARY]);
    publish_spend_pools(&harness, 1_300, None);
    let (ty, walled) = select(&harness, &child(), true, "unlisted-walled").await;
    assert_walled("unlisted", ty, &walled);
    // Waiting doesn't help here, so the setting is named instead of a time.
    assert!(walled["detail"].get("reset_at_ms").is_none(), "{walled}");
    let setting = format!("purchased_credit_for.{PROVIDER}");
    assert!(
        walled["message"].as_str().unwrap().contains(&setting),
        "{walled}"
    );
}

#[tokio::test]
async fn listed_consumer_unpinned_request_does_not_spend_purchased_credit() {
    let (subject, _runner) = setup(true, true).await;
    let harness = subject.harness();
    allow_listed(&harness, &[fixture::SUMMARY]);
    publish_spend_pools(&harness, 1_300, None);
    let (ty, unpinned) = select(&harness, fixture::SUMMARY, false, "listed-unpinned").await;
    assert_ne!(
        selected_provider(&unpinned),
        Some(PROVIDER),
        "{ty:?} {unpinned}"
    );
}

#[tokio::test]
async fn listed_consumer_is_walled_when_the_purchased_pool_is_empty_or_closed() {
    for (case, minor, spendable) in [("empty", 0, None), ("closed", 1_300, Some(false))] {
        let (subject, _runner) = setup(true, true).await;
        let harness = subject.harness();
        allow_listed(&harness, &[fixture::SUMMARY]);
        publish_spend_pools(&harness, minor, spendable);
        let (ty, walled) = select(&harness, fixture::SUMMARY, true, case).await;
        assert_walled(case, ty, &walled);
    }
}

/// The Spending Tracker counts routing's per-call estimate against the limit,
/// because it doesn't price these tokens itself. At cold start (no task
/// profile, so no price linked from the selection) the estimate must still be
/// the key's published per-token rates times the request's input and the
/// output reserve: never zero, and never a cheaper rate than the key states.
#[tokio::test]
async fn listed_cold_start_estimate_uses_the_keys_published_rates() {
    use crate::fusiform_catalog::PlaneCatalog;
    use striatum_core::billing::{BillingPlane, BillingRate};
    use striatum_core::package_ceiling::{
        BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS, PACKAGE_OUTPUT_RESERVE_TOKENS,
    };
    const INPUT_RATE: f64 = 0.28;
    const OUTPUT_RATE: f64 = 0.42;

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
    fact.cost_per_m_tok_out = Some(OUTPUT_RATE);
    harness
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
    fact.billing_plane = Some(BillingPlane {
        provider_id: fact.provider_id.clone(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "fixture API key".into(),
        rates: [("rate.input", INPUT_RATE), ("rate.output", OUTPUT_RATE)]
            .into_iter()
            .map(|(key, rate)| (key.into(), BillingRate::Priced { rate }))
            .collect(),
    });
    let reserve = fact
        .max_output_tokens
        .filter(|maximum| {
            *maximum != 0
                && !fact
                    .context_window
                    .is_some_and(|window| *maximum >= window as u64)
        })
        .unwrap_or(BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS)
        .min(PACKAGE_OUTPUT_RESERVE_TOKENS) as f64;
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let plane =
            PlaneCatalog::ordinary_test_catalog(&[fact]).with_wire_apis(&credentials.wire_apis);
        credentials.publish_billing_catalog(plane);
    }
    allow_listed(&harness, &[fixture::SUMMARY]);
    publish_spend_pools(&harness, 1_300, None);

    let (ty, selected) = select(&harness, fixture::SUMMARY, true, "cold-start").await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert!(
        selected["result"]["price"]
            .get("estimated_task_usd")
            .is_none(),
        "cold start links no selection price: {selected}"
    );
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    // `request` sends 4096 initial input bytes, which routing counts as 1024 tokens.
    let (ty, admitted) = admit(&runner, &selected, "cold-start-admission").await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    let expected = ((INPUT_RATE * 1024.0 + OUTPUT_RATE * reserve) / 1_000_000.0 * 1e9).ceil();
    assert!(expected > 1.0);
    assert_eq!(
        calls[0]["params"]["est_cost_nanos"].as_f64(),
        Some(expected),
        "{calls:?}"
    );
    assert_eq!(calls[0]["params"]["card"], "never", "{calls:?}");
}
