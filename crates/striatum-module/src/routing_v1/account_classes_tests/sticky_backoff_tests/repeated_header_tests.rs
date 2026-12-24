//! An account can go on serving at its limit, for example on bought usage.
//! Every one of its responses then says that the window is used up.

use super::*;

const RESET: u64 = NOW + 4 * 3_600_000;

async fn full_response(broca: &Route, id: &str) {
    response(broca.call("route.account_observe", &json!({
        "kind":"attempt","event_id":id,"admission_id":"broca-admission",
        "served_account_id":ACCOUNT_A,"credential_id":LOGIN_A,"upstream_origin":"upstream",
        "headers":{
            "anthropic-ratelimit-unified-5h-utilization":"1.0",
            "anthropic-ratelimit-unified-5h-reset":(RESET / 1_000).to_string(),
        },
    })).await);
}

fn standing(harness: &Harness) -> Vec<striatum_store::AccountPoolFenceRow> {
    harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap()
}

fn stored(harness: &Harness) -> i64 {
    rusqlite::Connection::open(harness.store_path())
        .unwrap()
        .query_row(
            "SELECT count(*) FROM block WHERE kind='account'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn responses_at_the_limit_leave_one_block_and_little_history() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) =
        fixture_with_logins(&[(LOGIN_A, ACCOUNT_A), (LOGIN_B, ACCOUNT_B)]).await;
    start_broca_run(&broca).await;
    // Ten minutes of work, a response every six seconds.
    for step in 0..100_u64 {
        let _at = crate::InjectedClock::set(NOW + step * 6_000);
        full_response(&broca, &format!("step-{step}")).await;
    }
    let blocks = standing(&harness);
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert!(
        blocks[0].evidence.observed_at >= (NOW + 9 * 60_000) as i64,
        "the block follows the responses, so an older reading can't end it: {blocks:?}"
    );
    assert!(
        stored(&harness) <= 10,
        "one row a minute at most: {}",
        stored(&harness)
    );

    let _later = crate::InjectedClock::set(NOW + 10 * 60_000);
    let elsewhere = response(
        broca
            .call("route.account_for", &admission("new-chat", "new-admission"))
            .await,
    );
    assert_eq!(elsewhere["account"]["credential_id"], LOGIN_B);
}

/// A served test of an account ends the blocks from before it began. A full
/// response of that very run is newer evidence and must outlive its success.
#[tokio::test]
async fn a_full_response_of_a_new_run_is_not_a_repeat_of_an_older_block() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture_with_logins(&[(LOGIN_A, ACCOUNT_A)]).await;
    start_broca_run(&broca).await;
    let mut other = admission("other-chat", "other-admission");
    other["warm_credential"] = json!(LOGIN_A);
    response(broca.call("route.account_for", &other).await);
    full_response(&broca, "earlier-run").await;
    let _started = crate::InjectedClock::set(NOW + 1_000);
    response(broca.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"other-started","admission_id":"other-admission",
        "run_id":"other-run"
    })).await);
    let _answered = crate::InjectedClock::set(NOW + 2_000);
    response(broca.call("route.account_observe", &json!({
        "kind":"attempt","event_id":"new-run","admission_id":"other-admission",
        "served_account_id":ACCOUNT_A,"credential_id":LOGIN_A,"upstream_origin":"upstream",
        "headers":{
            "anthropic-ratelimit-unified-5h-utilization":"1.0",
            "anthropic-ratelimit-unified-5h-reset":(RESET / 1_000).to_string(),
        },
    })).await);
    let blocks = standing(&harness);
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0].evidence.observed_at, (NOW + 2_000) as i64);
}

/// Earlier versions stored a new block for every response that showed a full
/// window, so a store can hold hundreds for one window. They cost every
/// request, so the background refresh reduces them to one without waiting for
/// new work on the account.
#[tokio::test]
async fn blocks_piled_up_in_a_store_shrink_to_the_newest_one() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) =
        fixture_with_logins(&[(LOGIN_A, ACCOUNT_A), (LOGIN_B, ACCOUNT_B)]).await;
    start_broca_run(&broca).await;
    full_response(&broca, "first").await;
    let first = standing(&harness).remove(0);
    crate::account_writer::repair(harness.store(), move |tx| {
        for step in 1..=40_i64 {
            let mut block = first.clone();
            let at = NOW as i64 + step * 1_000;
            let mut evidence: Value = serde_json::from_str(&block.evidence.fence_json).unwrap();
            evidence["observed_at_ms"] = json!(at);
            if step == 40 {
                // The newest response named no reset; the others still do.
                evidence["reset"] = json!({"kind":"missing"});
            }
            block.evidence.fence_json = evidence.to_string();
            block.evidence.fence_id = format!("piled-{step}");
            block.evidence.observed_at = at;
            block.evidence.created_at = at;
            tx.insert_pool_fence(&block)?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(standing(&harness).len(), 41);
    let _later = crate::InjectedClock::set(NOW + 60_000);
    let state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().clone();
    crate::account_selection::block_recovery::refresh_all_blocks(
        harness.store(),
        &state,
        &harness.operator_config(),
        (NOW + 60_000) as i64,
    )
    .unwrap();
    let blocks = standing(&harness);
    assert_eq!(blocks.len(), 1, "{blocks:?}");
    assert_eq!(blocks[0].evidence.fence_id, "piled-39");
    crate::account_state::assert_published_equals_fresh_load(harness.store(), "piled blocks");
    let elsewhere = response(
        broca
            .call("route.account_for", &admission("new-chat", "new-admission"))
            .await,
    );
    assert_eq!(elsewhere["account"]["credential_id"], LOGIN_B);
}
