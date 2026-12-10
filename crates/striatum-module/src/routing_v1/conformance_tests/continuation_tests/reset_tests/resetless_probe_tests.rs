use super::*;

const PAUSED: (&str, &str) = ("paused", "oauth:anthropic:paused");
const SPARE: (&str, &str) = ("spare", "oauth:anthropic:spare");
const PAUSED_RESET: u64 = NOW + 21 * 3_600_000;

async fn pause_with_spare_fences(spare_limit_at: u64, spare_reset: u64) -> (Arc<Harness>, Value) {
    let spare_header_at = spare_limit_at + 34;
    let _clock = crate::InjectedClock::set(spare_limit_at);
    let harness = Harness::new("continue-resetless-spare");
    let catalog = haiku_catalog([PAUSED, SPARE].into_iter());
    install_catalog_with(&harness, &catalog, Harness::install_facts, false);
    let runner = harness.bind(reserved("broca"), None).await;
    // Both admissions served the spare before it was fenced. A header from
    // a different admission cannot borrow the first one's reset.
    for (id, run) in [
        ("spare-history", "spare-run"),
        ("spare-headers", "spare-header-run"),
    ] {
        result(runner.call("route.account_for", &json!({
            "provider":PROVIDER,"model":MODEL,"admission_id":id,"conversation_key":id,
            "candidates":{"view_digest":"spare-only","accounts":[candidate(SPARE.0, SPARE.1)]}
        })).await);
        result(runner.call("route.account_observe", &json!({
            "kind":"admission_started","event_id":format!("{id}-started"),"admission_id":id,"run_id":run
        })).await);
    }
    result(runner.call("route.account_observe", &json!({
        "kind":"account_limit_exhausted","event_id":"spare-limit","admission_id":"spare-history",
        "run_id":"spare-run","served_account_id":SPARE.0,"credential_id":SPARE.1,
        "limit_window":"seven_day","observed_at_ms":spare_limit_at,
        "resets_at_ms":spare_reset,"resets_at_source":"header"
    })).await);
    let _at_spare_header = crate::InjectedClock::set(spare_header_at);
    result(runner.call("route.account_observe", &json!({
        "kind":"attempt","event_id":"spare-resetless-header","admission_id":"spare-headers",
        "served_account_id":SPARE.0,"credential_id":SPARE.1,"upstream_origin":"upstream",
        "headers":{"anthropic-ratelimit-unified-7d-utilization":"1.0"},"observed_at_ms":spare_header_at
    })).await);

    let _at_pause = crate::InjectedClock::set(NOW);
    let admitted = result(runner.call("route.account_for", &json!({
        "provider":PROVIDER,"model":MODEL,"admission_id":"paused-run",
        "conversation_key":CONVERSATION,"warm_credential":PAUSED.1,
        "candidates":{"view_digest":"both","accounts":[candidate(PAUSED.0, PAUSED.1),candidate(SPARE.0, SPARE.1)]}
    })).await);
    assert_eq!(admitted["account"]["credential_id"], PAUSED.1, "{admitted}");
    result(runner.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"paused-start","admission_id":"paused-run","run_id":"paused-run"
    })).await);
    let siblings: Vec<_> = harness
        .store()
        .account_read(|tx| tx.active_pool_fences(PROVIDER))
        .unwrap()
        .into_iter()
        .filter(|row| row.evidence.account_id == SPARE.0)
        .collect();
    assert_eq!(
        siblings.len(),
        2,
        "expected two uncleared fences on the spare"
    );
    assert_eq!(siblings[0].pool_key, siblings[1].pool_key);
    let resets: Vec<_> = siblings
        .iter()
        .map(|row| {
            serde_json::from_str::<Value>(&row.evidence.fence_json).unwrap()["reset"].clone()
        })
        .collect();
    assert!(
        resets.contains(&json!({"kind":"at","at_ms":spare_reset})),
        "{resets:?}"
    );
    assert!(resets.contains(&json!({"kind":"missing"})), "{resets:?}");

    let answer = result(runner.call("route.account_for", &json!({
        "mode":"continue","head_turn":true,"run_id":"paused-run","admission_id":"paused-run",
        "conversation_key":CONVERSATION,"previous_decision_id":admitted["reason"]["decision_id"],
        "selection_id":"continue-past-weekly-wall","exhausted":{"account":PAUSED.0,"credential_id":PAUSED.1,
            "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":PAUSED_RESET}
    })).await);
    (harness, answer)
}

#[tokio::test]
async fn continuation_offers_spare_with_overdue_resetless_quota_recheck() {
    let spare_limit_at = NOW - 9 * 3_600_000;
    let (harness, answer) = pause_with_spare_fences(spare_limit_at, NOW - 3_600_000).await;
    assert_eq!(answer["kind"], "offer", "{answer}");
    assert_eq!(answer["account"], SPARE.0);
    assert_eq!(answer["credential_id"], SPARE.1);
    let row = harness
        .store()
        .account_decision(answer["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let decision: Value = serde_json::from_str(&row.decision_json).unwrap();
    assert_eq!(
        decision["outcome"]["reason"], "credential_fence_probe",
        "{decision}"
    );
}

#[tokio::test]
async fn continuation_waits_when_resetless_spare_recheck_is_not_due() {
    let spare_limit_at = NOW - 60_000;
    let (_, answer) = pause_with_spare_fences(spare_limit_at, spare_limit_at + 20).await;
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
    assert_eq!(answer["until_ms"], PAUSED_RESET, "{answer}");
}
