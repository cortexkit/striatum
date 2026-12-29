use super::*;
use crate::routing_v1::conformance_tests::Route;
use cortexkit_role_routing::errors::{
    AccountHoldDetail, AccountUnservableDetail, AccountUnservableReason, FieldDetail,
    NoRouteDetail, NoRouteReason, Refusal, ResetDetail,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn request(provider: &str, id: &str) -> Value {
    legacy_request(provider, id, &format!("conversation-{id}"))
}

fn refusal(body: &[u8], code: RefusalCode) -> Refusal {
    let refusal: Refusal = serde_json::from_slice(body).unwrap();
    assert_eq!(refusal.code, code, "{refusal:?}");
    refusal
}

fn assert_no_legacy_detail(refusal: &Refusal) {
    for key in ["code", "reset_at", "exclusions", "current_pin"] {
        assert!(!refusal.detail.contains_key(key), "{refusal:?}");
    }
    assert!(
        refusal.detail.values().all(|value| !value.is_null()),
        "{refusal:?}"
    );
}

fn assert_decision_id(refusal: &Refusal) {
    assert!(
        refusal
            .detail
            .get("decision_id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty()),
        "{refusal:?}"
    );
}

async fn refused(runner: &Route, request: &Value) -> Vec<u8> {
    let (frame, body) = runner.call_raw("route.account_for", request).await;
    assert_eq!(
        frame,
        FrameType::Error,
        "{}",
        String::from_utf8_lossy(&body)
    );
    body
}

async fn admitted(runner: &Route, request: &Value) -> Value {
    let (frame, answer) = runner.call("route.account_for", request).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    answer
}

async fn capture_invalid_request() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let body = refused(&runner, &request("", "invalid")).await;
    let refusal = refusal(&body, RefusalCode::InvalidRequest);
    assert_eq!(refusal.detail_as::<FieldDetail>().unwrap().field, "params");
    assert_eq!(refusal.wait_until_ms(), None);
    assert_no_legacy_detail(&refusal);
    body
}

async fn capture_unknown_decision() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("synthetic", "unknown");
    params["model_decision_id"] = json!("missing-decision");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::UnknownDecision);
    assert!(refusal.detail.is_empty(), "{refusal:?}");
    assert_eq!(refusal.wait_until_ms(), None);
    body
}

async fn capture_admission_conflict() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("synthetic", "conflict");
    let first = admitted(&runner, &params).await;
    params["conversation_key"] = json!("different-conversation");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::AdmissionConflict);
    assert_decision_id(&refusal);
    assert_eq!(
        refusal.detail["decision_id"],
        first["result"]["reason"]["decision_id"]
    );
    assert_no_legacy_detail(&refusal);
    assert!(!refusal.detail.contains_key("retry_after_s"), "{refusal:?}");
    assert_eq!(refusal.wait_until_ms(), None);
    body
}

fn offer(params: &mut Value, account: &str, credential: &str) {
    params["candidates"] = json!({"view_digest":"one-login", "accounts":[
        {"account_id":account, "credential_id":credential}
    ]});
}

async fn capture_unservable() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("synthetic", "disjoint");
    offer(&mut params, "other-account", "oauth:other");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::AccountUnservable);
    let detail = refusal.detail_as::<AccountUnservableDetail>().unwrap();
    assert_eq!(detail.reason, AccountUnservableReason::CandidatesDisjoint);
    assert_eq!(
        detail.offered_credential_ids,
        Some(vec!["oauth:other".into()])
    );
    assert_eq!(detail.offered_credential_count, Some(1));
    assert!(detail
        .eligible_credential_count
        .is_some_and(|count| count > 0));
    assert_eq!(refusal.wait_until_ms(), None);
    assert_no_legacy_detail(&refusal);
    body
}

async fn capture_concurrency_full() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("synthetic", false);
    harness.edit_config(|config| {
        config["providers"]["synthetic"]["subscription"] = json!(true);
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"synthetic":{"limit":1}}});
    });
    quota_reading(&harness, "synthetic", NOW, 10.0);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("synthetic", "occupying");
    offer(&mut params, "oauth-account", "oauth:test");
    admitted(&runner, &params).await;
    params["admission_id"] = json!("at-cap");
    params["conversation_key"] = json!("other-conversation");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::NoRoute);
    let detail = refusal.detail_as::<NoRouteDetail>().unwrap();
    assert_eq!(detail.reason, NoRouteReason::ConcurrencyFull);
    assert_eq!(detail.reset_at_ms, Some(NOW + 30_000));
    assert_decision_id(&refusal);
    assert_no_legacy_detail(&refusal);
    body
}

async fn observe(runner: &Route, params: Value) {
    let (frame, answer) = runner.call("route.account_observe", &params).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
}

async fn capture_hold() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("anthropic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("anthropic", "before-backoff");
    offer(&mut params, "oauth-account", "oauth:test");
    admitted(&runner, &params).await;
    observe(
        &runner,
        json!({"kind":"admission_started", "event_id":"started",
        "admission_id":"before-backoff", "run_id":"in-flight"}),
    )
    .await;
    let retry_at = NOW + 4_987;
    observe(
        &runner,
        json!({"kind":"transient_backoff", "event_id":"backoff",
        "admission_id":"before-backoff", "served_account_id":"oauth-account",
        "retry_at_ms":retry_at}),
    )
    .await;
    params["admission_id"] = json!("held");
    params["hold_wait_max_s"] = json!(0);
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::AccountHold);
    assert_eq!(
        refusal.detail_as::<AccountHoldDetail>().unwrap().until_ms,
        retry_at
    );
    assert_eq!(refusal.detail["retry_after_s"].as_u64(), Some(5));
    assert_decision_id(&refusal);
    assert_no_legacy_detail(&refusal);
    body
}

async fn capture_pool_exhausted() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("anthropic", false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("anthropic", "before-weekly-limit");
    offer(&mut params, "oauth-account", "oauth:test");
    admitted(&runner, &params).await;
    observe(
        &runner,
        json!({"kind":"account_limit_exhausted", "event_id":"weekly-limit",
        "admission_id":"before-weekly-limit", "served_account_id":"oauth-account",
        "limit_window":"seven_day", "resets_at_ms":NOW + 86_400_000}),
    )
    .await;
    params["admission_id"] = json!("weekly-refusal");
    params["conversation_key"] = json!("new-weekly-conversation");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::AccountPoolExhausted);
    assert_eq!(refusal.limit_window(), Some("seven_day"));
    assert_eq!(
        refusal.detail_as::<ResetDetail>().unwrap().reset_at_ms,
        Some(NOW + 300_000)
    );
    assert_eq!(refusal.detail["retry_after_s"].as_u64(), Some(300));
    assert_decision_id(&refusal);
    assert_no_legacy_detail(&refusal);
    assert_eq!(refusal.detail["pool_reset"], json!({"accounts":1}));
    // pool_exhausted.json records the reply before the optional display field.
    let raw = String::from_utf8(body).unwrap();
    let member = r#""pool_reset":{"accounts":1},"#;
    assert_eq!(raw.matches(member).count(), 1, "{raw}");
    raw.replacen(member, "", 1).into_bytes()
}

async fn capture_quota_unknown() -> Vec<u8> {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("anthropic", false);
    quota_reading(&harness, "anthropic", NOW - 5 * 86_400_000, 100.0);
    harness.set_quota_cache_for_test(crate::QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(true)),
        last_error: Some("poll failed".into()),
        ..Default::default()
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut params = request("anthropic", "missing-quota");
    offer(&mut params, "oauth-account", "oauth:test");
    let body = refused(&runner, &params).await;
    let refusal = refusal(&body, RefusalCode::AccountQuotaUnknown);
    assert_eq!(refusal.wait_until_ms(), None);
    assert!(!refusal.detail.contains_key("retry_after_s"), "{refusal:?}");
    assert!(!refusal.detail.contains_key("reset_at_ms"), "{refusal:?}");
    assert_decision_id(&refusal);
    assert_no_legacy_detail(&refusal);
    body
}

fn quota_reading(harness: &Harness, provider: &str, fetched: u64, used: f64) {
    let (rows, completeness) = crate::account_quota::apply_provider_reply(
        &mut Default::default(),
        "test-source",
        &serde_json::to_vec(&json!({"result":[{
            "provider":"test-source", "apiProvider":provider, "account":"oauth-account", "source":"vault",
            "fetchedAt":account_selection::rfc3339(fetched as i64),
            "usage":{"primary":{"usedPercent":used, "windowMinutes":10_080,
                "resetsAt":account_selection::rfc3339((fetched + 7 * 86_400_000) as i64)}}
        }], "completeProviders":["test-source"]})).unwrap(),
        fetched as i64,
    ).unwrap();
    harness
        .store()
        .put_account_quota_poll(&rows, &completeness)
        .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() =
        crate::account_quota::restore_account_state(harness.store());
}

fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-account-refusals-v1")
}

fn updating_vectors() -> bool {
    std::env::var_os("UPDATE_ROUTE_ACCOUNT_REFUSAL_VECTORS").is_some()
}

fn verify_vector(name: &str, body: Vec<u8>) {
    let expected = match name {
        "admission_conflict.json" => Some(json!([{"code":"admission_conflict","group":"defect"}])),
        "unservable.json" => Some(json!([{"code":"account_lists_differ","group":"settings"}])),
        "concurrency_full.json" => {
            Some(json!([{"code":"concurrent_limit","group":"limit","values":{"delay":30_000}}]))
        }
        "hold.json" => {
            Some(json!([{"code":"account_paused","group":"wait","values":{"delay":4_987}}]))
        }
        "pool_exhausted.json" => Some(
            json!([{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":"anthropic"}}}]),
        ),
        "quota_unknown.json" => Some(json!([{"code":"quota_unknown","group":"connection"}])),
        _ => None,
    };
    let body = if let Some(expected) = expected {
        crate::causes::common::tests::paired(
            name,
            serde_json::from_slice(&body).unwrap(),
            expected.clone(),
            false,
        );
        let raw = String::from_utf8(body).unwrap();
        let extension = format!("\"causes\":{expected},");
        assert_eq!(raw.matches(&extension).count(), 1, "{raw}");
        raw.replacen(&extension, "", 1).into_bytes()
    } else {
        body
    };
    let path = vectors().join(name);
    let body = if name == "concurrency_full.json" {
        // Decision IDs are opaque and depend on the order in which routing
        // allocates IDs. Keep the published ID, but compare all other bytes.
        let sample: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let actual: Value = serde_json::from_slice(&body).unwrap();
        let id = actual["detail"]["decision_id"].as_str().unwrap();
        let suffix = id
            .strip_prefix("acd_")
            .expect("allocator decision ID prefix");
        assert_eq!(suffix.len(), 24, "{id}");
        assert!(
            suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "{id}"
        );
        let sample_id = sample["detail"]["decision_id"].as_str().unwrap();
        let raw = String::from_utf8(body).unwrap();
        let member = format!("\"decision_id\":\"{id}\"");
        assert_eq!(raw.matches(&member).count(), 1, "{raw}");
        raw.replacen(&member, &format!("\"decision_id\":\"{sample_id}\""), 1)
            .into_bytes()
    } else {
        body
    };
    if updating_vectors() {
        std::fs::write(&path, &body).unwrap();
    }
    let recorded = std::fs::read(&path).unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(
        std::str::from_utf8(&recorded).unwrap(),
        std::str::from_utf8(&body).unwrap(),
        "{name}: response bytes changed"
    );
}

macro_rules! refusal_cases {
    ($($name:ident => $capture:ident),+ $(,)?) => {
        const SAMPLES: &[&str] = &[$(concat!(stringify!($name), ".json")),+];

        $(
            #[tokio::test]
            async fn $name() {
                verify_vector(concat!(stringify!($name), ".json"), $capture().await);
            }
        )+
    };
}

refusal_cases! {
    invalid_request => capture_invalid_request,
    unknown_decision => capture_unknown_decision,
    admission_conflict => capture_admission_conflict,
    unservable => capture_unservable,
    concurrency_full => capture_concurrency_full,
    hold => capture_hold,
    pool_exhausted => capture_pool_exhausted,
    quota_unknown => capture_quota_unknown,
}

#[test]
fn selection_unavailable_diagnostics_decode_with_contract() {
    let detail = json!({
        "code":"account_selection_unavailable",
        "decision_id":"decision-1",
        "retry_after_s":3,
        "reset_at_ms":null,
        "exclusions":[{"account_id":"account-1","reason":"runner_service_tiers_unobserved"}]
    });
    let reply = crate::routing_v1::accounts::caller_bearing_refusal(
        "account_selection_unavailable",
        "waiting for runner service tiers".into(),
        Some(detail),
    );
    let body = serde_json::to_vec(&reply).unwrap();
    let decoded = refusal(&body, RefusalCode::AccountSelectionUnavailable);
    assert_eq!(decoded.detail["code"], "account_selection_unavailable");
    assert_eq!(decoded.detail["decision_id"], "decision-1");
    assert_eq!(decoded.detail["retry_after_s"].as_u64(), Some(3));
    assert_eq!(
        decoded.detail["exclusions"],
        json!([
            {"account_id":"account-1","reason":"runner_service_tiers_unobserved"}
        ])
    );
    assert!(!decoded.detail.contains_key("reset_at_ms"));
    assert_eq!(decoded.wait_until_ms(), None);
}

#[test]
fn refusal_vector_manifest_matches() {
    if updating_vectors() {
        // The case tests write concurrently. Regenerate the manifest after they finish.
        return;
    }
    let directory = vectors();
    let files: BTreeSet<_> = SAMPLES.iter().copied().chain(["README.md"]).collect();
    let recorded: BTreeSet<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        recorded,
        files
            .iter()
            .copied()
            .chain(["SHA256SUMS"])
            .map(str::to_owned)
            .collect()
    );
    let sums: String = files
        .into_iter()
        .map(|name| {
            let body = std::fs::read(directory.join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(body))
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        sums
    );
}
