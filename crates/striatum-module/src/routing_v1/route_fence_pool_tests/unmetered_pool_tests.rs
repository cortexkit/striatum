//! Usage Limits' unmetered pools, replayed from its samples through the quota
//! consumer and `route.account_for`.
//!
//! A Workspace sign-in reports no usage, only that Gemini draws on a pool the
//! plan covers and third-party models on a pool billed per request. Routing
//! uses the covered pool as if it had room, at the neutral weight of an
//! account with no reading, until its own exhaustion record says otherwise.
//! It never offers the billed pool, because nothing would check the spend.
//!
//! The samples' synthetic sign-ins are swapped for this harness's two Google
//! sign-ins: the Workspace login (`member@example.com`) becomes the second
//! sign-in and the personal login the first. Only those quoted tokens and,
//! where a test needs a later reading, the quoted `fetchedAt` change.

use super::super::conformance_tests::Route;
use super::*;
use striatum_core::accounts::{
    AffinityNote, ApplicableWindow, Decision, ExclusionReason, InvalidationReason,
};
use subc_protocol::FrameType;

const UNMETERED_SAMPLE: &str =
    include_str!("../../../fixtures/insula-unmetered-pools-v1/usage-get-unmetered.json");
const UNKNOWN_CHARGE_SAMPLE: &str =
    include_str!("../../../fixtures/insula-unmetered-pools-v1/usage-get-unknown-charge.json");
/// Both samples' `fetchedAt`, 2026-12-19T16:00:00Z.
const SAMPLE_FETCHED_AT: i64 = 1_797_696_000_000;
const SAMPLE_FETCHED_AT_TOKEN: &str = "\"2026-12-19T16:00:00.000000000+00:00\"";
/// One minute after the samples were fetched: their readings are fresh.
const T0: i64 = SAMPLE_FETCHED_AT + 60_000;

const GEMINI_MODEL: &str = "antigravity-gemini-4-neon";
/// The Workspace sign-in with unmetered pools.
const MEMBER: &str = SPENT;
const MEMBER_ACCOUNT: &str = SPENT_ACCOUNT;
/// The personal sign-in with a measured Gemini weekly window.
const PERSONAL: &str = OPEN;
const PERSONAL_ACCOUNT: &str = OPEN_ACCOUNT;

/// The recorded Gemini weekly wall and its reset (2026-12-19T22:15:00Z).
const GEMINI_WALL: &str =
    include_str!("../../../fixtures/thalamus-antigravity-pool-walls-v1/gemini-weekly-wall.json");
const WALL_RESET: i64 = 1_797_718_500_000;

/// Apply `sample` as Usage Limits' reply fetched at `fetched_at`, and make
/// it the readings the routing ops read.
fn replay(sample: &str, fetched_at: i64) -> crate::account_quota::SharedAccountQuota {
    let quota = Arc::new(std::sync::Mutex::new(
        crate::account_quota::AccountQuotaState::default(),
    ));
    replay_onto(&quota, sample, fetched_at, fetched_at);
    quota
}

/// Apply `sample` over the readings already in `quota`, as a reply fetched
/// at `fetched_at` and received at `received_at`, and publish the result.
fn replay_onto(
    quota: &crate::account_quota::SharedAccountQuota,
    sample: &str,
    fetched_at: i64,
    received_at: i64,
) {
    let mut body = sample.to_owned();
    for (token, replacement) in [
        ("\"member@example.com\"", MEMBER_ACCOUNT.to_owned()),
        ("\"antigravity:google:example\"", MEMBER.to_owned()),
        ("\"personal@example.com\"", PERSONAL_ACCOUNT.to_owned()),
        ("\"antigravity:google:personal\"", PERSONAL.to_owned()),
        (
            SAMPLE_FETCHED_AT_TOKEN,
            crate::account_selection::rfc3339(fetched_at),
        ),
    ] {
        body = body.replace(token, &json!(replacement).to_string());
    }
    crate::account_quota::apply_provider_reply(
        &mut quota.lock().unwrap(),
        "antigravity",
        body.as_bytes(),
        received_at,
    )
    .unwrap();
    publish_readings(quota);
}

/// The unmetered sample with the Workspace row replaced by a Usage Limits
/// error of `class`: no usage, as an error row carries none.
fn workspace_error(class: &str) -> String {
    let mut sample: Value = serde_json::from_str(UNMETERED_SAMPLE).unwrap();
    let member = &mut sample["result"][0];
    assert_eq!(member["account"], "member@example.com");
    member["usage"] = Value::Null;
    member["errorClass"] = json!(class);
    sample.to_string()
}

async fn setup_runner() -> (Arc<Harness>, Route) {
    let harness = setup_models_at(&[GEMINI_MODEL, CLAUDE], RUNNER, T0);
    let runner = harness.bind(reserved(RUNNER), None).await;
    (harness, runner)
}

/// Ask for an account for `model` among the listed sign-ins.
async fn account_for(
    runner: &Route,
    model: &str,
    conversation: &str,
    admission: &str,
    accounts: &[(&str, &str)],
) -> (FrameType, Value) {
    let accounts: Vec<_> = accounts
        .iter()
        .map(|(credential, account)| json!({"account_id":account, "credential_id":credential}))
        .collect();
    runner
        .call(
            "route.account_for",
            &json!({"provider":"google", "model":model, "admission_id":admission,
                "conversation_key":conversation, "hold_wait_max_s":0,
                "candidates":{"view_digest":"two-google-sign-ins", "accounts":accounts}}),
        )
        .await
}

const ONLY_MEMBER: &[(&str, &str)] = &[(MEMBER, MEMBER_ACCOUNT)];
const BOTH: &[(&str, &str)] = &[(MEMBER, MEMBER_ACCOUNT), (PERSONAL, PERSONAL_ACCOUNT)];

fn decision(harness: &Harness, decision_id: &Value) -> Decision {
    let row = harness
        .store()
        .account_decision(decision_id.as_str().unwrap())
        .unwrap()
        .unwrap();
    serde_json::from_str(&row.decision_json).unwrap()
}

/// The recorded decision for `admission`. A plain `auth_required` reply
/// carries no detail on the wire, so refusals are read from the store.
fn decision_for(harness: &Harness, admission: &str) -> Decision {
    let row = harness
        .store()
        .account_decisions(striatum_store::DECISION_MODE_SERVE, 1000)
        .unwrap()
        .into_iter()
        .find(|row| row.admission_id.as_deref() == Some(admission))
        .unwrap_or_else(|| panic!("no decision recorded for {admission}"));
    serde_json::from_str(&row.decision_json).unwrap()
}

fn assert_admitted_to((kind, body): &(FrameType, Value), account: &str) {
    assert_eq!(*kind, FrameType::Response, "{body}");
    assert_eq!(body["result"]["account"]["account_id"], account, "{body}");
}

/// Refused with `code` and no retry time, the recorded decision excluding the
/// Workspace account by the unmetered pool that rules it out.
fn assert_pay_as_you_go_refusal(
    harness: &Harness,
    (kind, body): &(FrameType, Value),
    admission: &str,
    code: &str,
    pool: &str,
) -> Decision {
    assert_eq!(*kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    assert!(body["detail"]["retry_after_s"].is_null(), "{body}");
    let recorded = decision_for(harness, admission);
    let note = recorded.account_note(MEMBER_ACCOUNT).unwrap();
    assert_eq!(
        note.exclusions,
        [ExclusionReason::UnmeteredPayAsYouGo { pool: pool.into() }],
        "{note:?}"
    );
    recorded
}

/// Rule: a model drawing on a plan-covered unmetered pool is admitted with
/// the neutral weight of an account with no reading: no window weights, no
/// invented percentage.
#[tokio::test]
async fn an_included_unmetered_pool_admits_gemini_at_a_neutral_weight() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);

    let both = account_for(&runner, GEMINI_MODEL, "gemini-both", "gemini-both", BOTH).await;
    assert_eq!(both.0, FrameType::Response, "{}", both.1);
    let recorded = decision(&harness, &both.1["result"]["reason"]["decision_id"]);
    let member = recorded.account_note(MEMBER_ACCOUNT).unwrap();
    assert_eq!(
        member.exclusions,
        [ExclusionReason::QuotaMissing],
        "{member:?}"
    );
    assert!(member.window_weights.is_empty(), "{member:?}");
    assert_eq!(member.weight, Some(1.0), "{member:?}");
    let personal = recorded.account_note(PERSONAL_ACCOUNT).unwrap();
    assert!(personal.exclusions.is_empty(), "{personal:?}");
    let windows: Vec<_> = personal
        .window_weights
        .iter()
        .map(|window| (window.window, window.used_percent))
        .collect();
    assert_eq!(
        windows,
        [(ApplicableWindow::SevenDay, 42.0)],
        "{personal:?}"
    );

    let only = account_for(
        &runner,
        GEMINI_MODEL,
        "gemini-only",
        "gemini-only",
        ONLY_MEMBER,
    )
    .await;
    assert_admitted_to(&only, MEMBER_ACCOUNT);
    // The admission rests on the unmetered reading itself, not on the
    // absence of one.
    let recorded = decision(&harness, &only.1["result"]["reason"]["decision_id"]);
    assert_eq!(
        recorded.admission().unwrap().quota_observed_at_ms,
        Some(SAMPLE_FETCHED_AT)
    );
    assert_eq!(
        recorded.account_note(MEMBER_ACCOUNT).unwrap().weight,
        Some(1.0)
    );
}

/// Rule: a model drawing on a pay-as-you-go unmetered pool is never offered
/// on that account, even when it is the only one, and the untimed refusal
/// names the pool.
#[tokio::test]
async fn a_pay_as_you_go_unmetered_pool_never_serves_claude() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);
    // No offered or listed account can serve it: the untimed sign-in code,
    // never a timed retry.
    let refused = account_for(&runner, CLAUDE, "claude-only", "claude-only", ONLY_MEMBER).await;
    assert_pay_as_you_go_refusal(&harness, &refused, "claude-only", "auth_required", "3p");
}

/// Rule: a conversation already on the account leaves it once a reading says
/// its model's pool is billed per request; it is not kept for its cache.
#[tokio::test]
async fn a_sticky_claude_conversation_leaves_a_pay_as_you_go_unmetered_pool() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    // With no reading yet, the account is admitted at a neutral weight.
    let first = account_for(&runner, CLAUDE, "sticky-claude", "sticky-1", ONLY_MEMBER).await;
    assert_admitted_to(&first, MEMBER_ACCOUNT);

    replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);
    let next = account_for(&runner, CLAUDE, "sticky-claude", "sticky-2", ONLY_MEMBER).await;
    let recorded = assert_pay_as_you_go_refusal(&harness, &next, "sticky-2", "auth_required", "3p");
    assert_eq!(
        recorded.explanation.affinity,
        AffinityNote::Invalidated {
            account_id: MEMBER_ACCOUNT.into(),
            reason: InvalidationReason::UnmeteredPayAsYouGo { pool: "3p".into() },
        }
    );
}

/// Rule: a `charge` routing does not know is treated as pay-as-you-go.
#[tokio::test]
async fn an_unknown_unmetered_charge_is_treated_as_pay_as_you_go() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    replay(UNKNOWN_CHARGE_SAMPLE, SAMPLE_FETCHED_AT);
    let refused = account_for(&runner, GEMINI_MODEL, "gemini", "gemini", ONLY_MEMBER).await;
    // The personal sign-in has no reading in this sample and could serve
    // Gemini, so the code is the retryable re-list one; that reply carries
    // its exclusions on the wire.
    assert_pay_as_you_go_refusal(
        &harness,
        &refused,
        "gemini",
        "account_selection_unavailable",
        "gemini",
    );
    assert!(
        refused.1["detail"]["exclusions"]
            .as_array()
            .unwrap()
            .contains(&json!({"account_id":MEMBER_ACCOUNT,
                "reason":"unmetered_pay_as_you_go", "pool":"gemini"})),
        "{}",
        refused.1
    );
}

/// Report the recorded Gemini weekly wall for `admission`.
async fn observe_gemini_wall(runner: &Route, admission: &str) {
    let original: Value = serde_json::from_str(GEMINI_WALL).unwrap();
    let mut body = GEMINI_WALL.to_owned();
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
}

fn gemini_blocks(harness: &Harness) -> Vec<striatum_store::AccountPoolFenceRow> {
    let blocks = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("google"))
        .unwrap();
    for block in &blocks {
        assert_eq!(block.evidence.account_id, MEMBER_ACCOUNT);
        let key = block.pool_key.as_ref().expect("not a whole-account block");
        assert_eq!(key.name.as_deref(), Some("gemini"));
        // The wall keeps the reset its report gave.
        let fence: striatum_core::accounts::Fence =
            serde_json::from_str(&block.evidence.fence_json).unwrap();
        assert_eq!(
            fence.reset,
            striatum_core::accounts::ResetTime::At(WALL_RESET)
        );
    }
    blocks
}

/// Refused for the walled pool, with a retry time no later than the wall's
/// reset. No reading can show this pool spent, so routing's existing retry
/// hint for a pool block, 15 minutes ahead, comes before that reset.
fn assert_walled((kind, body): &(FrameType, Value), now: i64) {
    assert_eq!(*kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], "account_pool_exhausted", "{body}");
    let retry_at = body["detail"]["reset_at_ms"].as_i64().unwrap();
    assert!(now < retry_at && retry_at <= WALL_RESET, "{body}");
}

/// Rule: an exhaustion report walls the unmetered Gemini pool. A later
/// unmetered reading is no evidence of room: it neither lifts the block nor
/// lets the account be offered.
#[tokio::test]
async fn a_later_unmetered_reading_never_lifts_a_gemini_pool_wall() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);
    let admitted = account_for(&runner, GEMINI_MODEL, "walled", "walled", ONLY_MEMBER).await;
    assert_admitted_to(&admitted, MEMBER_ACCOUNT);
    observe_gemini_wall(&runner, "walled").await;
    assert_eq!(gemini_blocks(&harness).len(), 1);
    assert_walled(
        &account_for(
            &runner,
            GEMINI_MODEL,
            "after-wall",
            "after-wall",
            ONLY_MEMBER,
        )
        .await,
        T0,
    );

    // A newer unmetered reading arrives and the account loop runs block
    // recovery over it.
    let later = T0 + 5 * 60_000;
    let _later = crate::InjectedClock::set((later + 30_000) as u64);
    let quota = replay(UNMETERED_SAMPLE, later);
    refresh_blocks(&harness, &quota, later + 30_000);
    assert_eq!(
        gemini_blocks(&harness).len(),
        1,
        "an unmetered reading is no evidence of room"
    );
    assert_walled(
        &account_for(
            &runner,
            GEMINI_MODEL,
            "after-reading",
            "after-reading",
            ONLY_MEMBER,
        )
        .await,
        later + 30_000,
    );
}

/// Rule: a model that draws on none of a reading's unmetered pools gets no
/// neutral weight from them: with no window either, its quota is unknown.
#[tokio::test]
async fn a_model_outside_every_unmetered_pool_stays_quota_unknown() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    // The unknown-charge sample lists only a Gemini pool: Claude draws on none.
    replay(UNKNOWN_CHARGE_SAMPLE, SAMPLE_FETCHED_AT);
    let (kind, body) = account_for(&runner, CLAUDE, "claude", "claude", ONLY_MEMBER).await;
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], "account_quota_unknown", "{body}");
    let recorded = decision_for(&harness, "claude");
    let note = recorded.account_note(MEMBER_ACCOUNT).unwrap();
    assert_eq!(note.exclusions, [ExclusionReason::QuotaMissing], "{note:?}");
    assert_eq!(note.weight, None, "{note:?}");
}

/// Unchanged: a row with neither windows nor unmetered pools is no quota
/// signal, so the account is placed as one with no reading at all.
#[tokio::test]
async fn a_row_without_windows_or_unmetered_pools_is_still_no_reading() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    let mut sample: Value = serde_json::from_str(UNMETERED_SAMPLE).unwrap();
    let member = &mut sample["result"][0];
    assert_eq!(member["account"], "member@example.com");
    member["usage"] = json!({});
    replay(&sample.to_string(), SAMPLE_FETCHED_AT);
    for model in [GEMINI_MODEL, CLAUDE] {
        let admitted = account_for(&runner, model, model, model, ONLY_MEMBER).await;
        assert_admitted_to(&admitted, MEMBER_ACCOUNT);
        let recorded = decision(&harness, &admitted.1["result"]["reason"]["decision_id"]);
        assert_eq!(recorded.admission().unwrap().quota_observed_at_ms, None);
        let note = recorded.account_note(MEMBER_ACCOUNT).unwrap();
        assert_eq!(note.exclusions, [ExclusionReason::QuotaMissing], "{note:?}");
        assert_eq!(note.weight, Some(1.0), "{note:?}");
    }
}

/// Rule: a short Usage Limits outage keeps the last unmetered reading, so
/// routing still knows which pool is billed per request: Gemini is admitted
/// and Claude refused, as before the error.
#[tokio::test]
async fn a_transient_error_keeps_the_last_unmetered_reading() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    let quota = replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);
    let failed_at = SAMPLE_FETCHED_AT + 10 * 60_000;
    let _failed = crate::InjectedClock::set(failed_at as u64);
    replay_onto(
        &quota,
        &workspace_error("upstream_failed"),
        failed_at,
        failed_at,
    );

    let gemini = account_for(&runner, GEMINI_MODEL, "gemini", "gemini", ONLY_MEMBER).await;
    assert_admitted_to(&gemini, MEMBER_ACCOUNT);
    let recorded = decision(&harness, &gemini.1["result"]["reason"]["decision_id"]);
    assert_eq!(
        recorded.admission().unwrap().quota_observed_at_ms,
        Some(SAMPLE_FETCHED_AT),
        "the kept reading, not the error, decided"
    );
    let claude = account_for(&runner, CLAUDE, "claude", "claude", ONLY_MEMBER).await;
    assert_pay_as_you_go_refusal(&harness, &claude, "claude", "auth_required", "3p");
}

/// Rule: an errored reading on a signed-in account is unknown quota, never
/// the neutral weight of an account with no reading: a fresh error, or one
/// arriving after the last good reading is too old to keep, refuses both
/// Gemini and Claude.
#[tokio::test]
async fn an_errored_workspace_reading_refuses_cold_work_as_quota_unknown() {
    let _clock = crate::InjectedClock::set(T0 as u64);
    let (harness, runner) = setup_runner().await;
    let assert_unknown = |reply: &(FrameType, Value), admission: &str, class: &str| {
        let (kind, body) = reply;
        assert_eq!(*kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "account_quota_unknown", "{body}");
        let recorded = decision_for(&harness, admission);
        let note = recorded.account_note(MEMBER_ACCOUNT).unwrap();
        assert!(
            note.exclusions.contains(&ExclusionReason::EntryErrorClass {
                error_class: class.into(),
            }),
            "{note:?}"
        );
        assert_eq!(note.weight, None, "{note:?}");
    };

    // Usage Limits reports this login as undecodable before it publishes
    // unmetered pools: there is no earlier reading to keep.
    replay(&workspace_error("decode_failed"), SAMPLE_FETCHED_AT);
    for model in [GEMINI_MODEL, CLAUDE] {
        let admission = format!("decode-{model}");
        let reply = account_for(&runner, model, &admission, &admission, ONLY_MEMBER).await;
        assert_unknown(&reply, &admission, "decode_failed");
    }

    // A good unmetered reading, then an outage longer than routing keeps
    // last-good readings for.
    let quota = replay(UNMETERED_SAMPLE, SAMPLE_FETCHED_AT);
    let failed_at = SAMPLE_FETCHED_AT + 31 * 60_000;
    let _failed = crate::InjectedClock::set(failed_at as u64);
    replay_onto(
        &quota,
        &workspace_error("upstream_failed"),
        failed_at,
        failed_at,
    );
    for model in [GEMINI_MODEL, CLAUDE] {
        let admission = format!("outage-{model}");
        let reply = account_for(&runner, model, &admission, &admission, ONLY_MEMBER).await;
        assert_unknown(&reply, &admission, "upstream_failed");
    }
}
