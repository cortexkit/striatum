//! The first requests after a sleep. The loops that read the lists are played by the
//! tests: they wait for the wake and give the lists new times. The computer's sleep
//! is an old wall-clock time on a list, and Tokio's own clock is paused.

use std::sync::Arc;

use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::json;
use subc_protocol::FrameType;
use tokio::sync::Notify;

use super::*;
use crate::routing_v1::account_classes_tests::{setup, NOW, OWNER, RUNNER};
use crate::routing_v1::conformance_tests::{publish_fixture_providers, reserved, Harness, Route};
use crate::routing_v1::runners::DescribeCache;
use crate::InjectedClock;

const PROVIDER: &str = "synthetic";
const HOUR: u64 = 60 * 60_000;

/// One running runner that serves the only model.
fn fixture() -> (Arc<Harness>, SharedBrocaCredentials) {
    let (harness, mut credentials) = setup(PROVIDER, false);
    harness.edit_config(|config| config["providers"][PROVIDER]["pin_only"] = json!(false));
    credentials.runner_declarations.remove("broca");
    credentials.runner_serves.remove("broca");
    credentials.runner_describe_connected.insert(RUNNER.into());
    harness.set_credentials(credentials);
    let credentials = harness.credentials();
    (harness, credentials)
}

fn publish_runner_list(credentials: &SharedBrocaCredentials, at: u64) {
    let _then = InjectedClock::set(at);
    publish_fixture_providers(&mut credentials.lock().unwrap(), RUNNER, &[PROVIDER], true);
}

fn publish_vault_list(credentials: &SharedBrocaCredentials, at: u64) {
    let mut credentials = credentials.lock().unwrap();
    let listing = ScopedCredentialListing {
        view: "mixed-vault".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, at);
}

fn runner_wake(credentials: &SharedBrocaCredentials) -> Arc<Notify> {
    credentials.lock().unwrap().runner_catalog_wake.clone()
}

fn vault_wake(credentials: &SharedBrocaCredentials) -> Arc<Notify> {
    credentials.lock().unwrap().vault_list_wake.clone()
}

/// Wait until a request woke the loop and `requests` of them wait for it, then
/// `read`. Returns whether that happened. Tokio's paused clock stands still while
/// a request runs, so this gives up only after every request was answered.
async fn once_asked(
    wake: &Notify,
    credentials: &SharedBrocaCredentials,
    requests: usize,
    read: impl FnOnce(),
) -> bool {
    if tokio::time::timeout(Duration::from_secs(60), wake.notified())
        .await
        .is_err()
    {
        return false;
    }
    while credentials.lock().unwrap().list_reads.receiver_count() < requests {
        tokio::task::yield_now().await;
    }
    read();
    true
}

async fn was_woken(wake: &Notify) -> bool {
    tokio::time::timeout(Duration::ZERO, wake.notified())
        .await
        .is_ok()
}

async fn select(caller: &Route, pin: bool) -> (FrameType, Value) {
    let mut request = json!({"consumer":"mason", "requirements":{"iq":30}, "hold_wait_max_s":0});
    if pin {
        request["pin"] = json!(format!("{PROVIDER}/model"));
    }
    caller.call("route.select", &request).await
}

#[tokio::test(start_paused = true)]
async fn selections_after_a_sleep_wait_for_one_read_of_the_runners_list() {
    let _clock = InjectedClock::set(NOW);
    let (harness, credentials) = fixture();
    publish_runner_list(&credentials, NOW - HOUR);
    let wake = runner_wake(&credentials);
    let caller = harness.bind(reserved(OWNER), None).await;
    let (first, second, third, _) = tokio::join!(
        select(&caller, false),
        select(&caller, true),
        select(&caller, false),
        once_asked(&wake, &credentials, 3, || publish_runner_list(
            &credentials,
            NOW
        )),
    );
    for reply in [first, second, third] {
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    }
    assert!(
        !was_woken(&wake).await,
        "requests that arrive together share one read"
    );
}

#[tokio::test(start_paused = true)]
async fn a_new_conversation_after_a_long_sleep_waits_for_the_vaults_list() {
    let _clock = InjectedClock::set(NOW);
    let (harness, credentials) = fixture();
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let selected = select(&caller, true).await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    let request = json!({"provider":PROVIDER, "model":"model", "conversation_key":"slept",
        "admission_id":"slept", "decision_id":selected.1["result"]["decision_id"]});

    publish_vault_list(&credentials, NOW - 30 * HOUR);
    let wake = vault_wake(&credentials);
    let (admitted, _) = tokio::join!(
        runner.call("route.account_for", &request),
        once_asked(&wake, &credentials, 1, || publish_vault_list(
            &credentials,
            NOW
        )),
    );
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
}

#[tokio::test(start_paused = true)]
async fn the_settings_page_and_its_preview_have_the_lists_read_too() {
    let _clock = InjectedClock::set(NOW);
    for method in [
        crate::ROUTE_SETTINGS_PAGE_OP,
        crate::ROUTE_SETTINGS_SIMULATE_OP,
    ] {
        let (harness, credentials) = fixture();
        publish_vault_list(&credentials, NOW - 30 * HOUR);
        let wake = vault_wake(&credentials);
        let person = harness.bind(json!({"kind":"direct"}), None).await;
        let params = json!({});
        let (_, asked) = tokio::join!(
            person.call(method, &params),
            once_asked(&wake, &credentials, 1, || publish_vault_list(
                &credentials,
                NOW
            )),
        );
        assert!(asked, "{method}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_list_that_is_not_read_in_time_lets_the_caller_ask_again() {
    let _clock = InjectedClock::set(NOW);
    for vault in [false, true] {
        let (harness, credentials) = fixture();
        let wake = if vault {
            publish_vault_list(&credentials, NOW - 30 * HOUR);
            vault_wake(&credentials)
        } else {
            publish_runner_list(&credentials, NOW - HOUR);
            runner_wake(&credentials)
        };
        let caller = harness.bind(reserved(OWNER), None).await;
        for pin in [false, true] {
            let (reply, ()) = tokio::join!(select(&caller, pin), async {
                once_asked(&wake, &credentials, 1, || {}).await;
                tokio::time::advance(WAIT + Duration::from_millis(1)).await;
            });
            let case = format!("vault {vault}, pin {pin}: {}", reply.1);
            assert_eq!(reply.0, FrameType::Error, "{case}");
            assert_eq!(reply.1["code"], "routing_not_ready", "{case}");
            assert_eq!(
                reply.1["detail"],
                json!({"retryable":true, "retry_after_ms":1_000}),
                "{case}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_ends_the_wait_and_leaves_the_answer_as_it_was() {
    let _clock = InjectedClock::set(NOW);
    let (harness, credentials) = fixture();
    publish_runner_list(&credentials, NOW - HOUR);
    let wake = runner_wake(&credentials);
    let caller = harness.bind(reserved(OWNER), None).await;
    let (reply, _) = tokio::join!(
        select(&caller, false),
        once_asked(&wake, &credentials, 1, || {
            DescribeCache::default().reply(
                RUNNER,
                None,
                &mut credentials.lock().unwrap(),
                NOW as i64,
            );
        }),
    );
    // The loop asks again by itself. A request that asked as well would only wait.
    for reply in [reply, select(&caller, false).await] {
        assert_eq!(reply.1["code"], "no_route", "{}", reply.1);
        assert_eq!(
            reply.1["detail"]["reason"], "missing_capability",
            "{}",
            reply.1
        );
        assert!(
            reply.1["detail"].get("reset_at_ms").is_none(),
            "{}",
            reply.1
        );
    }
    assert!(!was_woken(&wake).await);

    let (harness, credentials) = fixture();
    publish_vault_list(&credentials, NOW - 30 * HOUR);
    let wake = vault_wake(&credentials);
    let caller = harness.bind(reserved(OWNER), None).await;
    let (reply, _) = tokio::join!(
        select(&caller, false),
        once_asked(&wake, &credentials, 1, || {
            credentials
                .lock()
                .unwrap()
                .note_failure("vault unreachable");
        }),
    );
    assert_eq!(reply.1["code"], "routing_not_ready", "{}", reply.1);
    assert_eq!(reply.1["detail"]["retry_after_ms"], 60_000, "{}", reply.1);
}

#[tokio::test(start_paused = true)]
async fn nothing_waits_for_fresh_lists() {
    let _clock = InjectedClock::set(NOW);
    let (harness, credentials) = fixture();
    let caller = harness.bind(reserved(OWNER), None).await;
    let reply = select(&caller, false).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert!(!was_woken(&runner_wake(&credentials)).await);
    assert!(!was_woken(&vault_wake(&credentials)).await);
}

/// Tokio's paused clock never moves here, so a call that waited would hang.
#[tokio::test(start_paused = true)]
async fn calls_that_choose_nothing_never_wait() {
    let _clock = InjectedClock::set(NOW);
    let (harness, credentials) = fixture();
    publish_runner_list(&credentials, NOW - HOUR);
    publish_vault_list(&credentials, NOW - 30 * HOUR);
    let runner = harness.bind(reserved(RUNNER), None).await;
    for (method, params) in [
        ("route.account_for", json!({"mode":"renew"})),
        ("route.account_observe", json!({})),
        ("route.account_release", json!({})),
        ("route.account_status", json!({})),
        ("route.report", json!({})),
        ("role.describe", json!({})),
    ] {
        runner.call(method, &params).await;
        assert!(!was_woken(&runner_wake(&credentials)).await, "{method}");
        assert!(!was_woken(&vault_wake(&credentials)).await, "{method}");
    }
}
