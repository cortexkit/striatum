use super::super::account_classes_tests::{account_fact, catalog_fact, setup, NOW, RUNNER};
use super::{publish_fixture_models, reserved, Route};
use serde_json::{json, Value};
use subc_protocol::FrameType;

async fn admit(runner: &Route, provider: &str, model: &str, id: &str) -> (FrameType, Value) {
    runner
        .call(
            "route.account_for",
            &json!({"provider":provider, "model":model, "admission_id":id,
                "conversation_key":id, "hold_wait_max_s":0}),
        )
        .await
}

#[tokio::test]
async fn named_pool_floor_outside_the_draw_still_closes_the_account() {
    const PROVIDER: &str = "google";
    const MODEL: &str = "antigravity-gemini-3.8-flash";
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    let mut fact = account_fact(PROVIDER);
    fact.model_id = MODEL.into();
    fact.auth_methods = Some(vec!["oauth".into()]);
    fact.billing_plane = None;
    harness.install_facts(&[fact.clone()]);
    catalog_fact(&harness, &fact);
    publish_fixture_models(&mut credentials, RUNNER, &[fact], true);
    harness.set_credentials(credentials);

    let gemini_reset = NOW + 3_600_000;
    let third_party_reset = NOW + 7_200_000;
    let window = |id, used, reset| {
        json!({"id":id, "windowKind":"five_hour", "window":{"usedPercent":used,
            "windowMinutes":300, "resetsAt":crate::account_selection::rfc3339(reset)}})
    };
    let entry = json!({"provider":"antigravity", "apiProvider":PROVIDER,
        "account":"oauth-account", "credentialRef":"oauth:test", "source":"vault",
        "fetchedAt":crate::account_selection::rfc3339(NOW as i64),
        "usage":{"extraRateWindows":[window("gemini-5h", 80.0, gemini_reset as i64),
            window("3p-5h", 90.0, third_party_reset as i64)]}});
    crate::account_quota::apply_usage_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &serde_json::to_vec(&json!({"result":[entry]})).unwrap(),
        NOW as i64,
    )
    .unwrap();

    let runner = harness.bind(reserved(RUNNER), None).await;
    // Neither reading is exhausted; only an operator floor closes the login.
    let (frame, open) = admit(&runner, PROVIDER, MODEL, "no-floor").await;
    assert_eq!(frame, FrameType::Response, "{open}");
    assert_eq!(open["result"]["account"]["credential_id"], "oauth:test");

    let mut details = Vec::new();
    for (pool, id) in [("gemini", "own-floor"), ("3p", "other-floor")] {
        harness.edit_config(|config| {
            config["providers"][PROVIDER]["accounts"]["floors"] =
                json!([{"pool":pool, "window_minutes":300, "remaining_percent":30}]);
        });
        let (frame, refused) = admit(&runner, PROVIDER, MODEL, id).await;
        assert_eq!(frame, FrameType::Error, "{id}: {refused}");
        assert_eq!(
            refused["code"], "account_pool_reserve_limited",
            "{id}: {refused}"
        );
        assert!(
            refused["detail"]["exclusions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| {
                    entry["account_id"] == "oauth-account" && entry["reason"] == "policy_floor"
                }),
            "{id}: {refused}"
        );
        details.push(refused["detail"].clone());
    }
    assert_eq!(
        details[0]["pool_reset"],
        json!({"accounts":1, "limit_window":"five_hour",
        "resets_at_ms":gemini_reset}),
        "own pool: {}",
        details[0]
    );
    assert_eq!(
        details[1]["pool_reset"]["accounts"], 1,
        "other pool: {}",
        details[1]
    );
}
