//! What a choice answers while routing still misses the logins or the runners.

use std::sync::Arc;

use cortexkit_claustrum_client::{decode_list_scoped_reply, ScopedCredentialListing};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::account_classes_tests::{setup, NOW, OWNER, RUNNER};
use super::conformance_tests::{reserved, Harness, Route};
use crate::BrocaCredentials;

const PROVIDER: &str = "synthetic";
const MINUTE: u64 = 60_000;
const DAY: u64 = 24 * 60 * MINUTE;

fn listing(credentials: &BrocaCredentials) -> ScopedCredentialListing {
    ScopedCredentialListing {
        view: "mixed-vault".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    }
}

fn fixture() -> (Arc<Harness>, BrocaCredentials) {
    let (harness, credentials) = setup(PROVIDER, false);
    harness.edit_config(|config| config["providers"][PROVIDER]["pin_only"] = json!(false));
    (harness, credentials)
}

/// The same installation before the vault answered for the first time.
fn never_listed(credentials: &BrocaCredentials) -> BrocaCredentials {
    let mut fresh = BrocaCredentials::default();
    fresh.runner_declarations = credentials.runner_declarations.clone();
    fresh.runner_serves = credentials.runner_serves.clone();
    fresh.publish_billing_catalog(credentials.billing_catalog.clone());
    fresh
}

fn before_the_runners_answered(mut credentials: BrocaCredentials) -> BrocaCredentials {
    credentials.awaiting_runners = true;
    credentials.runner_declarations.clear();
    credentials.runner_serves.clear();
    credentials.runner_declarations_seen.clear();
    credentials.catalog_enrolled_runners.clear();
    credentials
}

async fn select(caller: &Route, pin: bool) -> (FrameType, Value) {
    let mut request = json!({"consumer":"mason", "requirements":{"iq":30}, "hold_wait_max_s":0});
    if pin {
        request["pin"] = json!(format!("{PROVIDER}/model"));
    }
    caller.call("route.select", &request).await
}

async fn panel(caller: &Route, estimate: bool) -> (FrameType, Value) {
    let mut request = json!({"consumer":"mason", "class":"audit"});
    if estimate {
        request["estimate"] = json!(true);
    }
    caller.call("route.select_panel", &request).await
}

fn assert_asks_again(case: &str, reply: &(FrameType, Value), expected_detail: &Value) {
    assert_eq!(reply.0, FrameType::Error, "{case}: {}", reply.1);
    assert_eq!(reply.1["code"], "routing_not_ready", "{case}: {}", reply.1);
    assert_eq!(&reply.1["detail"], expected_detail, "{case}");
}

fn assert_stale_logins(reply: &(FrameType, Value)) {
    assert_asks_again(
        "old list",
        reply,
        &json!({
            "retryable":true, "retry_after_ms":MINUTE,
            "causes":[{"code":"logins_stale", "group":"connection"}]
        }),
    );
}

#[tokio::test]
async fn a_choice_before_logins_or_runners_are_read_asks_to_come_back() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, ready) = fixture();
    let caller = harness.bind(reserved(OWNER), None).await;
    for (case, credentials, detail) in [
        (
            "logins",
            never_listed(&ready),
            json!({
                "retryable":true, "retry_after_ms":1000,
                "causes":[{"code":"logins_loading", "group":"wait"}]
            }),
        ),
        (
            "runners",
            before_the_runners_answered(ready.clone()),
            json!({"retryable":true, "retry_after_ms":1000}),
        ),
    ] {
        harness.set_credentials(credentials);
        for pin in [false, true] {
            assert_asks_again(case, &select(&caller, pin).await, &detail);
        }
        for estimate in [false, true] {
            assert_asks_again(case, &panel(&caller, estimate).await, &detail);
        }
    }
    harness.set_credentials(ready);
    for pin in [false, true] {
        let reply = select(&caller, pin).await;
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    }
}

#[tokio::test]
async fn a_refusal_that_more_reading_cannot_change_stays_final() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, ready) = fixture();
    let caller = harness.bind(reserved(OWNER), None).await;
    let request = |pin: &str| json!({"consumer":"mason", "requirements":{"iq":30}, "pin":pin});

    // Everything is read, and no runner serves anything.
    let mut idle = before_the_runners_answered(ready.clone());
    idle.awaiting_runners = false;
    harness.set_credentials(idle);
    let reply = select(&caller, false).await;
    assert_eq!(reply.1["code"], "no_route", "{}", reply.1);

    // The model doesn't exist, whatever the other runners will answer.
    let mut credentials = ready;
    credentials.awaiting_runners = true;
    harness.set_credentials(credentials);
    let reply = caller
        .call("route.select", &request("synthetic/no-such-model"))
        .await;
    assert_eq!(reply.1["code"], "pin_unavailable", "{}", reply.1);
    assert_eq!(reply.1["detail"]["reason"], "unknown_model", "{}", reply.1);
}

#[tokio::test]
async fn the_last_list_of_logins_serves_choices_for_a_day() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = fixture();
    let listing = listing(&credentials);
    let caller = harness.bind(reserved(OWNER), None).await;
    for (age, served) in [
        (15 * MINUTE + 1, true),
        (DAY - 1, true),
        (DAY, false),
        (3 * DAY, false),
    ] {
        credentials.apply_listing(&listing, NOW - age);
        credentials.note_failure("vault unreachable");
        harness.set_credentials(credentials.clone());
        for pin in [false, true] {
            let reply = select(&caller, pin).await;
            if served {
                assert_eq!(reply.0, FrameType::Response, "{age}: {}", reply.1);
            } else {
                assert_stale_logins(&reply);
            }
        }
    }
}

#[tokio::test]
async fn an_sdk_transient_does_not_prove_the_vault_is_locked() {
    use crate::causes::common::tests::{entry, paired};
    use crate::health_report::tests::assert_paired;

    let _clock = crate::InjectedClock::set(NOW);
    let (harness, ready) = fixture();
    harness.set_credentials(never_listed(&ready));
    let caller = harness.bind(reserved(OWNER), None).await;
    let credentials = harness.credentials();
    let roster = Default::default();
    let persisted = Default::default();
    let latest = Default::default();
    let config = harness.config_path_for_test();
    let logins = std::sync::Mutex::new(crate::supply_changed::Logins::new(Default::default()));
    let failure = |code| {
        decode_list_scoped_reply(json!({"result":{"error":{
            "class":"transient","code":code,"message":"vault_locked"
        }}}))
    };
    let health = || async {
        let frame = crate::Frame::build(
            FrameType::Request,
            crate::control_flags(),
            0,
            0,
            1,
            br#"{"op":"health.check"}"#.to_vec(),
        )
        .unwrap();
        serde_json::from_slice::<Value>(&harness.handle(frame).await.body).unwrap()
    };

    let loading = select(&caller, false).await;
    assert_eq!(loading.0, FrameType::Error, "{}", loading.1);
    let legacy_loading = paired(
        "select-loading-control",
        loading.1,
        json!([entry("logins_loading", "wait")]),
        false,
    );
    for (wire_code, label) in [
        ("vault_locked", "health-transient-with-lock-code"),
        ("different_transient", "health-transient-with-other-code"),
    ] {
        let reply = failure(wire_code);
        assert_eq!(reply.as_ref().unwrap_err().code(), "credential_transient");
        assert_eq!(
            crate::account_quota::apply_live_listing_and_refresh(
                reply,
                &roster,
                harness.store(),
                &credentials,
                &persisted,
                &latest,
                &config,
                &logins,
            )
            .await,
            None,
        );
        let refused = select(&caller, false).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(
            paired(
                &format!("select-{label}"),
                refused.1,
                json!([entry("logins_loading", "wait")]),
                false
            ),
            legacy_loading,
        );
        assert_paired(
            label,
            &health().await,
            r#"[{"code":"logins_loading","group":"wait"}]"#,
        );
    }
}

/// An unchanged list isn't saved again, so after a restart its saved time says
/// only when the logins last changed.
#[tokio::test]
async fn a_restart_chooses_from_the_saved_list_however_old_its_last_change_is() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = fixture();
    let listing = listing(&credentials);
    let row = crate::account_quota::apply_roster_listing(
        &mut Default::default(),
        &listing,
        (NOW - 30 * DAY) as i64,
    )
    .unwrap();
    harness.store().put_account_vault_roster(&row).unwrap();

    let mut restored = never_listed(&credentials);
    crate::account_quota::restore_credential_listing(harness.store(), &mut restored);
    assert_eq!(
        restored.listing_version(),
        Some(("mixed-vault", NOW - 30 * DAY))
    );
    harness.set_credentials(restored);
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let reply = select(&caller, true).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    let admitted = runner
        .call(
            "route.account_for",
            &json!({"provider":PROVIDER, "model":"model", "conversation_key":"restored",
                "admission_id":"restored", "decision_id":reply.1["result"]["decision_id"]}),
        )
        .await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);

    // The same list without a restart is too old for new work.
    credentials.apply_listing(&listing, NOW - 30 * DAY);
    credentials.note_failure("vault unreachable");
    harness.set_credentials(credentials);
    assert_stale_logins(&select(&caller, true).await);
}
