use std::sync::Arc;

use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::account_classes_tests::{setup, NOW, OWNER, RUNNER};
use super::conformance_tests::{reserved, Harness, Route};
use crate::account_selection::rfc3339;

const PROVIDER: &str = "synthetic";
const OTHER_PROVIDER: &str = "synthetic-other";
const RESET: u64 = NOW + 86_400_000;
const RECHECK: u64 = NOW + 900_000;

fn weekly_quota_fixture(provider: &str) -> Arc<Harness> {
    let (harness, mut credentials) = setup(provider, false);
    let listing = ScopedCredentialListing {
        view: "sign-in-only".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.id == "oauth:test")
            .cloned()
            .map(|mut row| {
                row.refresh_adapter = Some("test-source".into());
                row
            })
            .collect(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    harness.set_credentials(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    publish_reading(&harness, provider, 99.7);
    harness
}

fn publish_reading(harness: &Harness, provider: &str, used: f64) {
    let entry = json!({
        "provider":"test-source", "apiProvider":provider,
        "account":"oauth-account", "source":"vault", "fetchedAt":rfc3339(NOW as i64),
        "usage":{
            "primary":{"usedPercent":10.0, "windowMinutes":300,
                "resetsAt":rfc3339((NOW + 60_000) as i64)},
            "secondary":{"usedPercent":used, "windowMinutes":10080,
                "resetsAt":rfc3339(RESET as i64)}
        }
    });
    // Both the account allocator and the model quota overlay receive the poll.
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(entry.clone()).unwrap()],
        refreshed_at_ms: NOW,
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "test-source",
        &serde_json::to_vec(&json!({"result":[entry], "completeProviders":["test-source"]}))
            .unwrap(),
        NOW as i64,
    )
    .unwrap();
}

async fn select(caller: &Route, provider: &str) -> (FrameType, Value) {
    caller
        .call(
            "route.select",
            &json!({"consumer":"mason", "pin":format!("{provider}/model"),
                "requirements":{"iq":0}, "hold_wait_max_s":0}),
        )
        .await
}

fn assert_select_refused(reply: (FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "pin_unavailable", "{reply:?}");
    assert_eq!(reply.1["detail"]["reason"], "quota_exhausted", "{reply:?}");
    assert_eq!(reply.1["detail"]["reset_at_ms"], RECHECK, "{reply:?}");
}

async fn account_for(
    runner: &Route,
    provider: &str,
    id: &str,
    decision_id: Option<&Value>,
) -> (FrameType, Value) {
    let mut request = json!({"provider":provider, "model":"model",
        "conversation_key":format!("weekly-{id}"), "admission_id":id});
    if let Some(decision_id) = decision_id {
        request["decision_id"] = decision_id.clone();
    }
    runner.call("route.account_for", &request).await
}

fn assert_account_refused(reply: (FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "account_pool_reserve_limited", "{reply:?}");
    assert_eq!(
        reply.1["detail"]["exclusions"][0]["reason"], "below_reserve",
        "{reply:?}"
    );
    assert_eq!(reply.1["detail"]["reset_at_ms"], RECHECK, "{reply:?}");
}

fn assert_sign_in_admitted(reply: (FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert_eq!(
        reply.1["result"]["account"]["credential_id"], "oauth:test",
        "{reply:?}"
    );
}

fn turn_off_provider_reserve(harness: &Harness) {
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["weekly_reserve_percent"] = json!(0);
    });
}

#[tokio::test]
async fn weekly_reserve_blocks_a_model_pin_by_default_and_the_provider_can_override_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    let caller = harness.bind(reserved(OWNER), None).await;
    assert_select_refused(select(&caller, PROVIDER).await);

    turn_off_provider_reserve(&harness);
    let selected = select(&caller, PROVIDER).await;
    assert_eq!(selected.0, FrameType::Response, "{selected:?}");
    assert_eq!(
        selected.1["result"]["route"]["provider"], PROVIDER,
        "{selected:?}"
    );
    let runner = harness.bind(reserved(RUNNER), None).await;
    assert_sign_in_admitted(
        account_for(
            &runner,
            PROVIDER,
            "pinned",
            Some(&selected.1["result"]["decision_id"]),
        )
        .await,
    );
}

#[tokio::test]
async fn weekly_reserve_blocks_account_admission_by_default_and_the_provider_can_override_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    let runner = harness.bind(reserved(RUNNER), None).await;
    assert_account_refused(account_for(&runner, PROVIDER, "default", None).await);
    turn_off_provider_reserve(&harness);
    assert_sign_in_admitted(account_for(&runner, PROVIDER, "override", None).await);
}

#[tokio::test]
async fn weekly_reserve_sets_warming_status() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let status = json!({"provider":PROVIDER,"account_id":"oauth-account"});
    let before = runner.call("route.account_status", &status).await;
    assert_eq!(before.0, FrameType::Response, "{before:?}");
    assert_eq!(
        before.1["result"]["reason"],
        json!({"code":"within_reserve","window":"weekly"}),
        "{before:?}"
    );
    turn_off_provider_reserve(&harness);
    let after = runner.call("route.account_status", &status).await;
    assert_eq!(after.0, FrameType::Response, "{after:?}");
    assert_eq!(after.1["result"]["warm_ok"], true, "{after:?}");
}

#[tokio::test]
async fn weekly_reserve_inherits_the_default_but_not_another_providers_override() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(OTHER_PROVIDER);
    turn_off_provider_reserve(&harness);
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    assert_select_refused(select(&caller, OTHER_PROVIDER).await);
    assert_account_refused(account_for(&runner, OTHER_PROVIDER, "other", None).await);

    harness.edit_config(|config| {
        config["accounts"]["weekly_reserve_percent"] = json!(0.25);
    });
    let selected = select(&caller, OTHER_PROVIDER).await;
    assert_eq!(selected.0, FrameType::Response, "{selected:?}");
    assert_sign_in_admitted(account_for(&runner, OTHER_PROVIDER, "inherited", None).await);
}

#[tokio::test]
async fn zero_weekly_reserve_does_not_admit_a_fully_used_window() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    turn_off_provider_reserve(&harness);
    publish_reading(&harness, PROVIDER, 100.0);
    let caller = harness.bind(reserved(OWNER), None).await;
    assert_select_refused(select(&caller, PROVIDER).await);
    let runner = harness.bind(reserved(RUNNER), None).await;
    assert_account_refused(account_for(&runner, PROVIDER, "exhausted", None).await);
}

/// One sign-in with these uses, read at `NOW`. Its five-hour window resets a
/// minute later and its weekly one after a day.
fn publish_uses(harness: &Harness, five_hour: f64, weekly: f64, weekly_reset: u64) {
    let entry = json!({
        "provider":"test-source", "apiProvider":PROVIDER,
        "account":"oauth-account", "source":"vault", "fetchedAt":rfc3339(NOW as i64),
        "usage":{
            "primary":{"usedPercent":five_hour, "windowMinutes":300,
                "resetsAt":rfc3339((NOW + 60_000) as i64)},
            "secondary":{"usedPercent":weekly, "windowMinutes":10080,
                "resetsAt":rfc3339(weekly_reset as i64)}
        }
    });
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(entry.clone()).unwrap()],
        refreshed_at_ms: NOW,
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "test-source",
        &serde_json::to_vec(&json!({"result":[entry], "completeProviders":["test-source"]}))
            .unwrap(),
        NOW as i64,
    )
    .unwrap();
}

fn pools_built_at(at: u64) -> impl Drop {
    let state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().clone();
    crate::subscription_economics::test_pools_with_recent_pace(
        &state,
        Default::default(),
        at as i64,
    )
}

async fn select_any(caller: &Route) -> (FrameType, Value) {
    caller
        .call(
            "route.select",
            &json!({"consumer":"mason", "requirements":{"iq":0}, "hold_wait_max_s":0}),
        )
        .await
}

const AFTER_RESET: u64 = NOW + 61_000;

#[tokio::test]
async fn the_only_sign_in_serves_right_after_its_window_resets() {
    // The five-hour window resets a minute after the reading, or the weekly one.
    for weekly_reset in [RESET, NOW + 60_000] {
        for built_at in [NOW, NOW + 60_500] {
            let clock = crate::InjectedClock::set(NOW);
            let harness = weekly_quota_fixture(PROVIDER);
            harness.edit_config(|config| config["providers"][PROVIDER]["pin_only"] = json!(false));
            publish_uses(&harness, 10.0, 20.0, weekly_reset);
            drop(clock);
            let _clock = crate::InjectedClock::set(AFTER_RESET);
            // The first pool still holds the window that ended a second ago.
            let _pools = pools_built_at(built_at);
            let caller = harness.bind(reserved(OWNER), None).await;
            for reply in [select_any(&caller).await, select(&caller, PROVIDER).await] {
                assert_eq!(
                    reply.0,
                    FrameType::Response,
                    "{weekly_reset} {built_at}: {}",
                    reply.1
                );
            }
        }
    }
}

/// A share kept free is a share of the new week as soon as the old one ends.
#[tokio::test]
async fn a_used_up_week_serves_background_work_from_its_reset_on() {
    let clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["pin_only"] = json!(false);
        config["providers"][PROVIDER]["keep_free_percent"] = json!(20);
    });
    publish_uses(&harness, 10.0, 100.0, NOW + 60_000);
    drop(clock);
    let _clock = crate::InjectedClock::set(AFTER_RESET);
    let caller = harness.bind(reserved(OWNER), None).await;
    for built_at in [NOW, NOW + 60_500] {
        let _pools = pools_built_at(built_at);
        let reply = select_any(&caller).await;
        assert_eq!(reply.0, FrameType::Response, "{built_at}: {}", reply.1);
    }
}

#[tokio::test]
async fn a_kept_free_share_still_holds_after_the_five_hour_reset() {
    let clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["pin_only"] = json!(false);
        config["providers"][PROVIDER]["keep_free_percent"] = json!(30);
    });
    publish_uses(&harness, 10.0, 80.0, RESET);
    drop(clock);
    let _clock = crate::InjectedClock::set(AFTER_RESET);
    let _pools = pools_built_at(NOW);
    let caller = harness.bind(reserved(OWNER), None).await;
    let reply = select_any(&caller).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(
        reply.1["detail"]["rejected"][0]["reason"], "subscription_reserve",
        "{}",
        reply.1
    );
    crate::causes::common::tests::paired(
        "quota_reserved",
        reply.1,
        json!([
            {"code":"quota_reserved","group":"settings","values":{"provider":{"id":PROVIDER}}}
        ]),
        false,
    );
}

/// The caller was told to come back at the reset. It is served then, although
/// the first reading after the reset arrives a little later.
#[tokio::test]
async fn a_used_up_window_serves_from_its_announced_reset_on() {
    let clock = crate::InjectedClock::set(NOW);
    let harness = weekly_quota_fixture(PROVIDER);
    harness.edit_config(|config| config["providers"][PROVIDER]["pin_only"] = json!(false));
    publish_uses(&harness, 100.0, 20.0, RESET);
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    for reply in [select_any(&caller).await, select(&caller, PROVIDER).await] {
        assert_eq!(reply.1["detail"]["reset_at_ms"], NOW + 60_000, "{reply:?}");
    }
    drop(clock);
    let _clock = crate::InjectedClock::set(AFTER_RESET);
    for built_at in [NOW, NOW + 60_500] {
        let _pools = pools_built_at(built_at);
        for reply in [select_any(&caller).await, select(&caller, PROVIDER).await] {
            assert_eq!(reply.0, FrameType::Response, "{built_at}: {reply:?}");
        }
    }
    assert_sign_in_admitted(account_for(&runner, PROVIDER, "early", None).await);
}
