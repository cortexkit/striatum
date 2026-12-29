use super::*;
use cortexkit_role_routing::service_tier::ServiceTier;

const PROBE_TIME: u64 = NOW + 3_600_001;
const EXCLUDED_PROBE: u64 = PROBE_TIME + 120_000;
const REPORT_TIME: u64 = PROBE_TIME + 30_000;
const OWN_RESET: u64 = REPORT_TIME + 7_200_000;

async fn fast_accounts(subject: &KitSubject, count: usize) {
    subject
        .configure_service_tiers(
            &(1..=count)
                .map(|number| (format!("account-{number}"), vec![ServiceTier::Fast]))
                .collect(),
        )
        .await
        .unwrap();
}

async fn moved_fast_run(count: usize) -> (KitSubject, Route, Value) {
    let subject = subject();
    install(&subject, count, false).await;
    fast_accounts(&subject, count).await;
    let (runner, mut request) = start(&subject, Some("fast"), None).await;
    request["exhausted"]["limit_window"] = json!("signed_out");
    let offer = result(runner.call("route.account_for", &request).await);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], "account-2", "{offer}");
    result(
        runner
            .call(
                "route.account_observe",
                &offer_observation(&offer, "attempt", "use-alternate"),
            )
            .await,
    );
    request["selection_id"] = json!("quota-after-sign-out");
    request["previous_decision_id"] = offer["decision_id"].clone();
    request["exhausted"] = json!({
        "account":offer["account"], "credential_id":offer["credential_id"],
        "limit_window":"seven_day", "observed_at_ms":REPORT_TIME,"resets_at_ms":OWN_RESET,
    });
    (subject, runner, request)
}

fn reserve_probes(harness: &Harness, at: u64) -> account_selection::ClassContext {
    let credentials = harness.credentials();
    let mut probes = account_selection::ClassContext::load(
        harness.store(),
        &credentials,
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        at as i64,
    )
    .unwrap();
    probes
        .reserve_selection_probes(harness.store(), &credentials)
        .unwrap();
    probes
}

fn refresh_runner_view(harness: &Harness) {
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    // Keep the advertised tier fresh while the sign-out fence ages into a probe.
    for observed_at in credentials.runner_describe_observed.values_mut() {
        *observed_at = REPORT_TIME as i64;
    }
}

async fn quota_hold(runner: &Route, request: &Value) -> Value {
    let answer = result(runner.call("route.account_for", request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
    answer
}

#[tokio::test]
async fn bound_preparation_ignores_a_probe_the_run_cannot_use() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner, request) = moved_fast_run(2).await;
    let harness = subject.harness();
    let _probe_clock = crate::InjectedClock::set(PROBE_TIME);
    let _excluded_probe = reserve_probes(&harness, PROBE_TIME);

    let _report_clock = crate::InjectedClock::set(REPORT_TIME);
    fast_accounts(&subject, 2).await;
    refresh_runner_view(&harness);
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: PROVIDER.into(),
            credential_id: "credential-2".into(),
            model: "model-c".into(),
            until_ms: OWN_RESET as i64,
            recorded_at: REPORT_TIME as i64,
            decision_id: request["previous_decision_id"].as_str().unwrap().into(),
        })
        .unwrap();

    let answer = quota_hold(&runner, &request).await;
    let next_check = REPORT_TIME + 900_000;
    assert!(EXCLUDED_PROBE < next_check);
    assert_eq!(answer["detail"]["exclusions"], json!([]), "{answer}");
    assert_eq!(answer["detail"]["retry_after_s"], 900, "{answer}");
    assert_eq!(answer["detail"]["reset_at_ms"], next_check, "{answer}");
    assert_eq!(answer["until_ms"], next_check, "{answer}");
    assert_eq!(answer["pool_reset"], json!({"accounts":1}), "{answer}");
}

#[tokio::test]
async fn bound_allocator_ignores_a_probe_the_run_cannot_use() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner, request) = moved_fast_run(4).await;
    let harness = subject.harness();
    let _probe_clock = crate::InjectedClock::set(PROBE_TIME);
    let _excluded_probe = reserve_probes(&harness, PROBE_TIME);

    let _report_clock = crate::InjectedClock::set(REPORT_TIME);
    refresh_runner_view(&harness);
    credential_fence(
        &subject,
        3,
        "ENTITLEMENT_ERROR",
        REPORT_TIME as i64 - 3_600_001,
    );
    reading(4, 100.0, FRIDAY);

    // Let another selection reserve the due probe after this continuation
    // has prepared its roster. The quota-held account remains in the allocator's
    // roster, so the lost probe isn't its only account and the allocator must
    // recheck the full class for the refusal's retry time.
    let weak = Arc::downgrade(&harness);
    account_selection::admission::after_roster_prepared("quota-after-sign-out", move || {
        let harness = weak.upgrade().unwrap();
        *harness.kit_selection_probes.lock().unwrap() = Some(reserve_probes(&harness, REPORT_TIME));
    });

    let answer = quota_hold(&runner, &request).await;
    let next_check = REPORT_TIME + 120_000;
    assert!(EXCLUDED_PROBE < next_check);
    assert_eq!(answer["until_ms"], next_check, "{answer}");
    assert!(answer.get("pool_reset").is_none(), "{answer}");
}
