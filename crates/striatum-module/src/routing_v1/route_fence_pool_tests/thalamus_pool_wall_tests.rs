use super::super::conformance_tests::Route;
use super::*;
use striatum_core::accounts::{Fence, ResetTime};
use striatum_store::AccountPoolFenceRow;
use subc_protocol::FrameType;

const RUNNER: &str = "thalamus-harness";
const NEON: &str = "antigravity-gemini-4-neon";
const RESET: i64 = 1_797_718_500_000;
const REPORTED_AT: i64 = RESET - 5 * 60_000;
const GEMINI: Wall = Wall {
    model: NEON,
    pool: "gemini-weekly",
    stored_pool: "gemini",
    body: include_str!(
        "../../../fixtures/thalamus-antigravity-pool-walls-v1/gemini-weekly-wall.json"
    ),
};
const THIRD_PARTY: Wall = Wall {
    model: CLAUDE,
    pool: "3p-weekly",
    stored_pool: "3p",
    body: include_str!("../../../fixtures/thalamus-antigravity-pool-walls-v1/3p-weekly-wall.json"),
};

struct Wall {
    model: &'static str,
    pool: &'static str,
    stored_pool: &'static str,
    body: &'static str,
}

async fn setup_relay() -> (Arc<Harness>, Route) {
    let harness = setup_models_at(&[NEON, CLAUDE], RUNNER, REPORTED_AT);
    let runner = harness.bind(reserved(RUNNER), None).await;
    (harness, runner)
}

fn publish_usage(at: i64, login_windows: &[(&str, f64)]) {
    let other_login =
        [GEMINI.pool, THIRD_PARTY.pool].map(|pool| window(pool, 100.0, 10080, RESET + 60 * 60_000));
    let login = login_windows
        .iter()
        .map(|&(pool, used)| window(pool, used, 10080, RESET))
        // Without any window for a model's family, routing won't consider this
        // sign-in for that model. Keep the short windows in partial readings.
        .chain(["gemini-5h", "3p-5h"].map(|pool| window(pool, 0.0, 300, RESET + 60 * 60_000)))
        .collect();
    publish_readings(&readings(at, other_login.into(), login));
}

async fn account_for(runner: &Route, wall: &Wall, admission: &str) -> (FrameType, Value) {
    runner
        .call(
            "route.account_for",
            &json!({"provider":"google", "model":wall.model, "admission_id":admission,
                "conversation_key":admission, "hold_wait_max_s":0,
                "candidates":{"view_digest":"two-google-sign-ins", "accounts":[
                    {"account_id":SPENT_ACCOUNT,"credential_id":SPENT}]}}),
        )
        .await
}

fn assert_admitted((kind, body): (FrameType, Value)) {
    assert_eq!(kind, FrameType::Response, "{body}");
    assert_eq!(
        body["result"]["account"]["account_id"], SPENT_ACCOUNT,
        "{body}"
    );
    assert_eq!(body["result"]["account"]["credential_id"], SPENT, "{body}");
}

fn assert_exhausted((kind, body): (FrameType, Value)) {
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], "account_pool_exhausted", "{body}");
    assert_eq!(body["detail"]["reset_at_ms"], RESET, "{body}");
}

async fn observe(runner: &Route, wall: &Wall, admission: &str) {
    let original: Value = serde_json::from_str(wall.body).unwrap();
    let mut body = wall.body.to_owned();
    // Replace the quoted ID tokens so the captured fields and whitespace go over the wire unchanged.
    for (field, replacement) in [
        ("admission_id", admission.to_owned()),
        ("event_id", format!("{admission}:1:account_limit_exhausted")),
    ] {
        let token = original[field].to_string();
        assert_eq!(body.matches(&token).count(), 1, "{field}: {body}");
        body = body.replacen(&token, &json!(replacement).to_string(), 1);
    }
    let (kind, reply) = runner
        .call_raw_params("route.account_observe", body.as_bytes())
        .await;
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(kind, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["observation"]["bound"], true, "{reply}");
    assert_eq!(
        reply["result"]["observation"]["duplicate"], false,
        "{reply}"
    );
}

fn blocks(harness: &Harness) -> Vec<AccountPoolFenceRow> {
    harness
        .store()
        .account_read(|tx| tx.active_pool_fences("google"))
        .unwrap()
}

fn assert_block(block: &AccountPoolFenceRow, wall: &Wall, admission: &str) {
    assert_eq!(block.evidence.account_id, SPENT_ACCOUNT);
    assert_eq!(block.evidence.admission_id.as_deref(), Some(admission));
    let key = block.pool_key.as_ref().expect("not a whole-account block");
    assert_eq!(key.name.as_deref(), Some(wall.stored_pool));
    assert_eq!(key.window_minutes, Some(10080));
    let fence: Fence = serde_json::from_str(&block.evidence.fence_json).unwrap();
    assert_eq!(fence.reset, ResetTime::At(RESET));
}

async fn assert_pool_wall_until_reset(wall: &Wall, sibling: &Wall) {
    let _clock = crate::InjectedClock::set(REPORTED_AT as u64);
    let (harness, runner) = setup_relay().await;
    publish_usage(
        REPORTED_AT - 60_000,
        &[(wall.pool, 0.0), (sibling.pool, 0.0)],
    );
    assert_admitted(account_for(&runner, wall, "reported-admission").await);

    // The reading omits the affected weekly pool but still has short-window
    // headroom. The refusal must come from the relay's wall, not the reading.
    publish_usage(REPORTED_AT - 30_000, &[(sibling.pool, 0.0)]);
    observe(&runner, wall, "reported-admission").await;
    let standing = blocks(&harness);
    assert_eq!(standing.len(), 1, "{standing:?}");
    assert_block(&standing[0], wall, "reported-admission");
    assert_exhausted(account_for(&runner, wall, "walled-pool").await);
    assert_admitted(account_for(&runner, sibling, "sibling-open").await);

    let _before = crate::InjectedClock::set(RESET as u64 - 1);
    assert_exhausted(account_for(&runner, wall, "before-reset").await);

    // The body reset permits admission again without a refill reading.
    let _reset = crate::InjectedClock::set(RESET as u64);
    assert_admitted(account_for(&runner, wall, "at-reset").await);
}

async fn assert_selective_refill(wall: &Wall, sibling: &Wall) {
    let _clock = crate::InjectedClock::set(REPORTED_AT as u64);
    let (harness, runner) = setup_relay().await;
    publish_usage(
        REPORTED_AT - 60_000,
        &[(wall.pool, 0.0), (sibling.pool, 0.0)],
    );
    assert_admitted(account_for(&runner, wall, "refill-target").await);
    assert_admitted(account_for(&runner, sibling, "refill-sibling").await);

    publish_usage(
        REPORTED_AT - 30_000,
        &[(wall.pool, 100.0), (sibling.pool, 100.0)],
    );
    observe(&runner, wall, "refill-target").await;
    observe(&runner, sibling, "refill-sibling").await;
    let standing = blocks(&harness);
    assert_eq!(standing.len(), 2, "{standing:?}");
    let find = |pool: &str| {
        standing
            .iter()
            .find(|block| block.pool_key.as_ref().and_then(|key| key.name.as_deref()) == Some(pool))
            .unwrap()
    };
    assert_block(find(wall.stored_pool), wall, "refill-target");
    assert_block(find(sibling.stored_pool), sibling, "refill-sibling");

    // A partial reading refills just the exact named pool. The other weekly
    // block on the same account has the same reset and window length, but no refill.
    let refilled_at = REPORTED_AT + 60_000;
    let _refilled = crate::InjectedClock::set(refilled_at as u64);
    publish_usage(refilled_at, &[(wall.pool, 0.0)]);
    assert_admitted(account_for(&runner, wall, "after-refill").await);
    assert_exhausted(account_for(&runner, sibling, "sibling-still-walled").await);
    let standing = blocks(&harness);
    assert_eq!(standing.len(), 1, "{standing:?}");
    assert_block(&standing[0], sibling, "refill-sibling");
}

#[tokio::test]
async fn gemini_weekly_wall_is_local_to_gemini_and_only_exact_refill_heals_it() {
    assert_pool_wall_until_reset(&GEMINI, &THIRD_PARTY).await;
    assert_selective_refill(&GEMINI, &THIRD_PARTY).await;
}

#[tokio::test]
async fn third_party_weekly_wall_is_local_to_third_party_and_only_exact_refill_heals_it() {
    assert_pool_wall_until_reset(&THIRD_PARTY, &GEMINI).await;
    assert_selective_refill(&THIRD_PARTY, &GEMINI).await;
}
