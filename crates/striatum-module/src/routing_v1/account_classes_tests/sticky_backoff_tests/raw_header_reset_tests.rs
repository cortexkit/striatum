use super::*;
use striatum_core::accounts::{Fence, ResetTime};

const FIRST_RESET: u64 = NOW + 21 * 3_600_000;
const LATER_RESET: u64 = FIRST_RESET + 3_600_000;

async fn observe_header(broca: &Route, kind: &str, id: &str, admission_id: &str, headers: Value) {
    response(broca.call("route.account_observe", &json!({
        "kind":kind,"event_id":id,"admission_id":admission_id,
        "served_account_id":ACCOUNT_A,"credential_id":LOGIN_A,"upstream_origin":"upstream",
        "headers":headers,
    })).await);
}

#[tokio::test]
async fn resetless_raw_header_keeps_the_latest_same_admission_pool_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture().await;
    start_broca_run(&broca).await;
    let mut other = admission("other-chat", "other-admission");
    other["warm_credential"] = json!(LOGIN_A);
    let other = response(broca.call("route.account_for", &other).await);
    assert_eq!(other["account"]["credential_id"], LOGIN_A);
    response(broca.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"other-started","admission_id":"other-admission",
        "run_id":"other-run"
    })).await);

    report_limit_window(&broca, "seven_day", FIRST_RESET).await;
    let _first_header_clock = crate::InjectedClock::set(NOW + 34);
    observe_header(
        &broca,
        "attempt",
        "first-resetless-header",
        "broca-admission",
        json!({
            "anthropic-ratelimit-unified-5h-utilization":"1.0",
            "anthropic-ratelimit-unified-7d-utilization":"1.0",
        }),
    )
    .await;
    let _explicit_header_clock = crate::InjectedClock::set(NOW + 68);
    observe_header(
        &broca,
        "attempt",
        "later-explicit-reset",
        "broca-admission",
        json!({
            "anthropic-ratelimit-unified-7d-utilization":"1.0",
            "anthropic-ratelimit-unified-7d-reset":(LATER_RESET / 1_000).to_string(),
        }),
    )
    .await;
    let _finished_clock = crate::InjectedClock::set(NOW + 102);
    observe_header(
        &broca,
        "run_finished",
        "finished-with-resetless-header",
        "broca-admission",
        json!({
            "anthropic-ratelimit-unified-7d-utilization":"1.0",
        }),
    )
    .await;
    let _other_clock = crate::InjectedClock::set(NOW + 136);
    observe_header(
        &broca,
        "attempt",
        "other-resetless-header",
        "other-admission",
        json!({
            "anthropic-ratelimit-unified-7d-utilization":"1.0",
        }),
    )
    .await;

    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    let resets = |admission_id: &str, minutes: u32| {
        let mut fences: Vec<Fence> = rows
            .iter()
            .filter(|row| {
                row.evidence.admission_id.as_deref() == Some(admission_id)
                    && row.pool_key.as_ref().and_then(|pool| pool.window_minutes) == Some(minutes)
            })
            .map(|row| serde_json::from_str(&row.evidence.fence_json).unwrap())
            .collect();
        fences.sort_by_key(|fence| fence.observed_at_ms);
        fences
            .into_iter()
            .map(|fence| fence.reset)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        resets("broca-admission", 10_080),
        [
            ResetTime::At(FIRST_RESET as i64),
            ResetTime::At(FIRST_RESET as i64),
            ResetTime::At(LATER_RESET as i64),
            ResetTime::At(LATER_RESET as i64),
        ]
    );
    assert_eq!(resets("broca-admission", 300), [ResetTime::Missing]);
    assert_eq!(resets("other-admission", 10_080), [ResetTime::Missing]);
}
