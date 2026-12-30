use super::*;
use crate::routing_v1::account_classes_tests::{oauth_reading, setup, OWNER};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};
use subc_protocol::FrameType;

const NOW: u64 = 1_800_000_000_000;
const PROVIDER: &str = "synthetic";
const PIN: &str = "synthetic/model";

fn route_id() -> RouteId<&'static str> {
    RouteId::from_parts(PROVIDER, "model", None)
}

async fn real_select(route: &Route) -> (FrameType, Value) {
    route
        .call(
            "route.select",
            &json!({"consumer":"mason", "requirements":{"iq":0}, "pin":PIN}),
        )
        .await
}

async fn trial(harness: &Harness, route: &Route) -> Result<UsablePin, BlockedPin> {
    trial_for(harness, route, "mason", route_id()).await
}

pub(in crate::routing_v1) async fn trial_for(
    harness: &Harness,
    route: &Route,
    consumer: &str,
    pin: RouteId<&str>,
) -> Result<UsablePin, BlockedPin> {
    let quota = Default::default();
    let creds = harness.credentials();
    let deps = Deps {
        store: harness.store(),
        quota_cache: &quota,
        broca_credentials: &creds,
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
    };
    let caller = route.caller_for_test();
    let layers = Default::default();
    let before = crate::account_state::snapshot(deps.store).unwrap();
    let commits = deps.store.writer_commit_count_for_test();
    let trace = striatum_store::writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let mut trials = PreparedPinTrials::prepare(consumer, &caller, &deps, &layers)
        .await
        .unwrap();
    let result = trials.trial(pin, None).unwrap();
    assert_eq!(deps.store.writer_commit_count_for_test(), commits);
    assert!(trace.entries().is_empty(), "{:?}", trace.entries());
    assert_eq!(
        *crate::account_state::snapshot(deps.store).unwrap(),
        *before
    );
    result
}

#[tokio::test]
async fn saturated_pin_uses_the_live_retry_rule_without_recording_concurrency() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    oauth_reading(10.0);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["subscription"] = json!(true);
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers": {PROVIDER:{"limit":1}}});
    });
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved("class-runner"), None).await;
    for (account, credential) in [
        ("oauth-account", "oauth:test"),
        ("apikey-account", "apikey:test"),
    ] {
        let filled = runner
            .call(
                "route.account_for",
                &json!({"provider":PROVIDER,"model":"model",
            "conversation_key":account,"admission_id":format!("fill-{account}"),
            "candidates":{"view_digest":format!("{account}-only"),
                "accounts":[{"account_id":account,"credential_id":credential}]}}),
            )
            .await;
        assert_eq!(filled.0, FrameType::Response, "{}", filled.1);
    }
    let refusal = trial(&harness, &caller).await.unwrap_err().refusal;
    let live = real_select(&caller).await;
    assert_eq!(refusal.code.as_str(), "no_route");
    assert_eq!(refusal.detail["reason"], "concurrency_full");
    assert_eq!(refusal.detail["causes"][0]["code"], "concurrent_limit");
    assert_eq!(json!(refusal.detail), live.1["detail"]);
    harness.edit_config(|config| config["concurrency"]["enforcement_enabled"] = json!(false));
    assert_eq!(
        trial(&harness, &caller).await.unwrap().route.as_view(),
        route_id()
    );
    assert_eq!(real_select(&caller).await.0, FrameType::Response);
}

fn fence(harness: &Harness, observed: i64) {
    crate::credential_fences::record(
        harness.store(),
        &harness.credentials(),
        &striatum_core::route_state_store::CredentialRefusal {
            provider_id: PROVIDER.into(),
            credential_id: "oauth:test".into(),
            code: "ENTITLEMENT_ERROR".into(),
        },
        observed,
    )
    .unwrap();
}

fn hold_probe(harness: &Harness) -> account_selection::ClassContext {
    let credentials = harness.credentials();
    let mut owner = account_selection::ClassContext::load(
        harness.store(),
        &credentials,
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        NOW as i64,
    )
    .unwrap();
    owner
        .reserve_selection_probes(harness.store(), &credentials)
        .unwrap();
    owner
}

#[tokio::test]
async fn pin_trial_agrees_with_a_live_pin_without_recording_a_choice() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    oauth_reading(10.0);
    let caller = harness.bind(reserved(OWNER), None).await;
    let actual = trial(&harness, &caller).await.unwrap();
    assert_eq!(actual.route.as_view(), route_id());
    assert_eq!(actual.billing, RouteBilling::Subscription);
    assert!(!actual.account_held);
    let selected = real_select(&caller).await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    assert_eq!(
        selected.1["result"]["route"],
        json!({"provider":PROVIDER,"model":"model"})
    );
}

#[tokio::test]
async fn due_credential_stays_blocked_without_a_probe_deadline() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    fence(&harness, NOW as i64 - 7_200_000);
    let caller = harness.bind(reserved(OWNER), None).await;
    let refused = trial(&harness, &caller).await.unwrap_err();
    assert_eq!(refused.refusal.code.as_str(), "pin_unavailable");
    assert_eq!(
        json!(refused.refusal.detail),
        json!({"pin":PIN,"reason":"credential_unentitled"})
    );

    let _owner = hold_probe(&harness);
    let held = real_select(&caller).await;
    assert_eq!(held.0, FrameType::Error, "{}", held.1);
    assert_eq!(held.1["code"], "pin_unavailable");
    assert_eq!(held.1["detail"]["reason"], refused.refusal.detail["reason"]);
    assert_eq!(held.1["detail"]["causes"], Value::Null);
}

#[tokio::test]
async fn a_due_probe_does_not_change_an_unrelated_pin_or_its_policy_refusal() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    let caller = harness.bind(reserved(OWNER), None).await;
    oauth_reading(10.0);
    let key = trial(&harness, &caller).await.unwrap().route;
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: PROVIDER.into(),
            credential_id: "oauth:test".into(),
            model: "other-model".into(),
            until_ms: NOW as i64 - 1,
            decision_id: "unrelated-report".into(),
            recorded_at: NOW as i64 - 7_200_000,
        })
        .unwrap();
    assert_eq!(trial(&harness, &caller).await.unwrap().route, key);

    fence(&harness, NOW as i64 - 7_200_000);
    harness.edit_config(|config| config["models"][PIN]["not_for"] = json!(["mason"]));
    let blocked = trial(&harness, &caller).await.unwrap_err();
    let live = real_select(&caller).await;
    assert_eq!(blocked.refusal.code.as_str(), "pin_unavailable");
    assert_eq!(blocked.refusal.detail["reason"], "excluded");
    assert_eq!(json!(blocked.refusal.detail), live.1["detail"]);
}

#[tokio::test]
async fn account_clock_correction_in_pin_trials_never_reaches_the_writer() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    fence(&harness, NOW as i64 + 7_200_000);
    let caller = harness.bind(reserved(OWNER), None).await;
    let refused = trial(&harness, &caller).await.unwrap_err();
    assert_eq!(refused.refusal.code.as_str(), "pin_unavailable");
    assert_eq!(
        json!(refused.refusal.detail),
        json!({"pin":PIN,"reason":"credential_unentitled"})
    );
    assert!(crate::account_state::snapshot(harness.store())
        .unwrap()
        .blocks
        .has_future_times(NOW as i64));
    let (reference, _) = setup(PROVIDER, false);
    fence(&reference, NOW as i64 + 7_200_000);
    crate::account_writer::pull_back_future_times(reference.store(), NOW as i64).unwrap();
    let _owner = hold_probe(&reference);
    let reference_caller = reference.bind(reserved(OWNER), None).await;
    let corrected = real_select(&reference_caller).await;
    assert_eq!(corrected.0, FrameType::Error, "{}", corrected.1);
    assert_eq!(corrected.1["code"], "pin_unavailable");
    assert_eq!(
        corrected.1["detail"]["reason"],
        refused.refusal.detail["reason"]
    );
    assert_eq!(
        corrected.1["detail"].get("causes"),
        refused.refusal.detail.get("causes")
    );
    assert!(!crate::account_state::snapshot(reference.store())
        .unwrap()
        .blocks
        .has_future_times(NOW as i64));
}
