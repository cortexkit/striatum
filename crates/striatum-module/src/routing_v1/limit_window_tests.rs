use std::collections::BTreeMap;

use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::account_classes_tests::setup;
use super::concurrency_samples_tests::verify_samples;
use super::conformance_tests::{reserved, Harness, Route};

const NOW: u64 = 1_800_000_000_000;
const EARLIER: u64 = NOW + 60_000;
const LATER: u64 = NOW + 120_000;

struct Sample {
    request: Vec<u8>,
    reply: Vec<u8>,
}

async fn capture(
    harness: &Harness,
    route: &Route,
    method: &str,
    params: Value,
    expected: (&str, Option<&str>, Option<&str>),
) -> Sample {
    let frame = route.request_frame(method, &params);
    let request = frame.body.clone();
    let reply = harness.handle(frame).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Error, "{body}");
    let (code, reason, window) = expected;
    assert_eq!(body["code"], code, "{body}");
    if let Some(reason) = reason {
        assert_eq!(body["detail"]["reason"], reason, "{body}");
    }
    assert_eq!(body["detail"]["limit_window"].as_str(), window, "{body}");
    if window.is_none() {
        assert!(body["detail"].get("limit_window").is_none(), "{body}");
    }
    Sample {
        request,
        reply: reply.body,
    }
}

fn admission(id: &str, account: &str, credential: &str) -> Value {
    json!({"provider":"synthetic", "model":"model", "conversation_key":id, "admission_id":id,
        "candidates":{"view_digest":"sample-listing", "accounts":[{"account_id":account, "credential_id":credential}]}})
}

async fn result(route: &Route, method: &str, request: Value) -> Value {
    let reply = route.call(method, &request).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn publish_weekly(used: f64, reset: u64) {
    let mut state = crate::account_quota::AccountQuotaState::default();
    let rfc = |ms| crate::account_selection::rfc3339(ms as i64);
    let body = json!({"result":[{"provider":"sample-source", "apiProvider":"synthetic", "account":"oauth-account",
        "source":"vault", "fetchedAt":rfc(NOW), "usage":{"primary":{
            "usedPercent":used, "windowMinutes":10080, "resetsAt":rfc(reset)}}}],
        "completeProviders":["sample-source"]});
    crate::account_quota::apply_provider_reply(
        &mut state,
        "sample-source",
        &serde_json::to_vec(&body).unwrap(),
        NOW as i64,
    )
    .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
}

fn select() -> Value {
    json!({"consumer":"mason", "requirements":{"iq":30}, "hold_wait_max_s":0,
        "eligible_routes":[{"provider":"synthetic", "model":"model"}]})
}

async fn observed_limits(pin: bool) -> Sample {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, mut credentials) = setup("synthetic", false);
    let oauth = credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .clone();
    let accounts = if pin {
        vec![oauth]
    } else {
        let mut second = oauth.clone();
        second.id = "oauth:weekly".into();
        second.account_id = Some("weekly-account".into());
        vec![oauth, second]
    };
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "sample-listing".into(),
            credentials: accounts.clone(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(
        &Default::default(),
        &[super::account_classes_tests::account_fact("synthetic")],
        NOW as i64,
        &[],
    );
    harness.set_credentials(credentials);
    let runner = harness.bind(reserved("class-runner"), None).await;
    let owner = harness.bind(reserved("class-owner"), None).await;
    for (row, (window, reset)) in accounts
        .iter()
        .zip([("five_hour", LATER), ("seven_day", EARLIER)])
    {
        result(
            &runner,
            "route.account_for",
            admission(window, row.account_id.as_deref().unwrap(), &row.id),
        )
        .await;
        result(
            &runner,
            "route.account_observe",
            json!({"event_id":format!("limit-{window}"),
            "kind":"account_limit_exhausted", "admission_id":window, "limit_window":window,
            "observed_at_ms":NOW, "resets_at_ms":reset, "resets_at_source":"body"}),
        )
        .await;
    }
    let mut request = select();
    let expected = if pin {
        request["pin"] = json!("synthetic/model");
        (
            "pin_unavailable",
            Some("quota_exhausted"),
            Some("five_hour"),
        )
    } else {
        ("no_route", Some("accounts_blocked"), Some("seven_day"))
    };
    let sample = capture(&harness, &owner, "route.select", request, expected).await;
    let body: Value = serde_json::from_slice(&sample.reply).unwrap();
    assert_eq!(
        body["detail"]["reset_at_ms"],
        if pin { LATER } else { EARLIER },
        "{body}"
    );
    if pin {
        let blocks = harness
            .store()
            .account_transaction(|tx| tx.active_pool_fences("synthetic"))
            .unwrap();
        let evidence = &blocks[0].evidence.fence_json;
        assert_eq!(
            serde_json::from_str::<Value>(evidence).unwrap()["limit_window"],
            "five_hour"
        );
        // The previous binary decodes the evidence as a Fence with no window member.
        let decoded: striatum_core::accounts::Fence = serde_json::from_str(evidence).unwrap();
        assert_eq!(decoded.account_id, "oauth-account");
        assert_eq!(decoded.reset.at_ms(), Some(LATER as i64));
    }
    sample
}

async fn weekly_reading() -> Sample {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("synthetic", false);
    let owner = harness.bind(reserved("class-owner"), None).await;
    let runner = harness.bind(reserved("class-runner"), None).await;
    let reset = NOW + 7 * 24 * 60 * 60_000;
    publish_weekly(10.0, reset);
    let selected = result(&owner, "route.select", select()).await;
    publish_weekly(100.0, reset);
    result(
        &owner,
        "route.report",
        json!({"decision_id":selected["decision_id"],
        "outcome":"refused", "credential_id":"oauth:test", "runner_code":"billing_exhausted"}),
    )
    .await;
    let sample = capture(
        &harness,
        &runner,
        "route.account_for",
        admission("weekly-held", "oauth-account", "oauth:test"),
        ("account_pool_exhausted", None, Some("seven_day")),
    )
    .await;
    let body: Value = serde_json::from_slice(&sample.reply).unwrap();
    assert_eq!(body["detail"]["reset_at_ms"], NOW + 900_000, "{body}");
    sample
}

async fn credit_exhausted() -> Sample {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("synthetic", false);
    harness.edit_config(|config| config["providers"]["synthetic"]["subscription"] = json!(false));
    let owner = harness.bind(reserved("class-owner"), None).await;
    let runner = harness.bind(reserved("class-runner"), None).await;
    let mut request = select();
    request["consumer"] = json!("codemode");
    let selected = result(&owner, "route.select", request).await;
    result(
        &owner,
        "route.report",
        json!({"decision_id":selected["decision_id"],
        "outcome":"refused", "credential_id":"apikey:test", "runner_code":"billing_exhausted"}),
    )
    .await;
    let mut request = admission("key-held", "apikey-account", "apikey:test");
    request["decision_id"] = selected["decision_id"].clone();
    capture(
        &harness,
        &runner,
        "route.account_for",
        request,
        ("account_pool_exhausted", None, Some("credit")),
    )
    .await
}

async fn concurrency() -> Sample {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let (harness, _) = setup("synthetic", false);
    harness.edit_config(|config| {
        config["providers"]["synthetic"]["subscription"] = json!(true);
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"synthetic":{"limit":1}}});
    });
    publish_weekly(10.0, LATER);
    let runner = harness.bind(reserved("class-runner"), None).await;
    for (account, key) in [
        ("oauth-account", "oauth:test"),
        ("apikey-account", "apikey:test"),
    ] {
        result(
            &runner,
            "route.account_for",
            admission(account, account, key),
        )
        .await;
    }
    let _later = crate::InjectedClock::set(NOW + 48_000);
    capture(&harness, &runner, "route.account_for",
        json!({"provider":"synthetic", "model":"model", "conversation_key":"slots-full", "admission_id":"slots-full"}),
        ("no_route", Some("concurrency_full"), None)).await
}

#[tokio::test]
async fn pinned_runner_report_names_five_hour() {
    observed_limits(true).await;
}

#[tokio::test]
async fn blocked_routes_name_the_earliest_reset_window() {
    observed_limits(false).await;
}

#[tokio::test]
async fn account_quota_hold_names_a_fresh_full_weekly_reading() {
    weekly_reading().await;
}

#[tokio::test]
async fn exhausted_key_names_credit() {
    credit_exhausted().await;
}

#[tokio::test]
async fn concurrency_does_not_name_a_window() {
    concurrency().await;
}

#[tokio::test]
async fn reported_key_credit_names_credit_and_decodes_on_rollback() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    harness.edit_config(|config| config["providers"]["synthetic"]["subscription"] = json!(false));
    let runner = harness.bind(reserved("class-runner"), None).await;
    result(
        &runner,
        "route.account_for",
        admission("key", "apikey-account", "apikey:test"),
    )
    .await;
    result(
        &runner,
        "route.account_observe",
        json!({"event_id":"credit", "kind":"account_limit_exhausted",
        "admission_id":"key", "limit_window":"credit", "observed_at_ms":NOW}),
    )
    .await;
    capture(
        &harness,
        &runner,
        "route.account_for",
        admission("key-held", "apikey-account", "apikey:test"),
        ("account_pool_exhausted", None, Some("credit")),
    )
    .await;
    let rechecks = harness.store().fence_rechecks().unwrap();
    let origin = rechecks
        .iter()
        .find(|row| row.kind == "non_quota_route")
        .unwrap();
    let evidence: Value = serde_json::from_str(&origin.evidence).unwrap();
    assert_eq!(evidence[2], "credit");
    // The pre-window decoder still reads the fence from its typed columns.
    let fences = harness
        .store()
        .non_quota_account_route_fences(NOW as i64)
        .unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].credential_id, "apikey:test");
    assert_eq!(json!(fences[0].until_ms), evidence[0]);
}

#[tokio::test]
async fn handler_samples_regenerate_byte_for_byte() {
    let mut samples = BTreeMap::new();
    for (stem, sample) in [
        ("pin-five-hour", observed_limits(true).await),
        ("accounts-blocked", observed_limits(false).await),
        ("weekly-reading", weekly_reading().await),
        ("credit-exhausted", credit_exhausted().await),
        ("concurrency", concurrency().await),
    ] {
        let expected = match stem {
            "pin-five-hour" => json!([{"code":"quota_exhausted","group":"limit",
                "values":{"provider":{"id":"synthetic"},"when":LATER}}]),
            "accounts-blocked" => json!([{"code":"quota_exhausted","group":"limit",
                "values":{"provider":{"id":"synthetic"},"when":EARLIER}}]),
            "weekly-reading" => json!([{"code":"quota_exhausted","group":"limit",
                "values":{"provider":{"id":"synthetic"}}}]),
            "credit-exhausted" => json!([{"code":"credit_exhausted","group":"limit",
                "values":{"provider":{"id":"synthetic"}}}]),
            "concurrency" => json!([{"code":"concurrent_limit","group":"limit",
                "values":{"delay":12_000}}]),
            _ => unreachable!("unknown limit-window sample {stem}"),
        };
        crate::causes::common::tests::paired(
            stem,
            serde_json::from_slice(&sample.reply).unwrap(),
            expected.clone(),
            false,
        );
        // Compare the original packet bytes after removing exactly the
        // checked member, without reserializing the legacy body.
        let wire = String::from_utf8(sample.reply).unwrap();
        let extension = format!("\"causes\":{expected},");
        assert_eq!(wire.matches(&extension).count(), 1, "{wire}");
        let legacy = wire.replacen(&extension, "", 1).into_bytes();
        samples.insert(format!("{stem}.request.json"), sample.request);
        samples.insert(format!("{stem}.reply.json"), legacy);
    }
    verify_samples(
        samples,
        "route-limit-window-v1",
        "UPDATE_ROUTE_LIMIT_WINDOW_VECTORS",
    );
}
