use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::super::account_classes_tests::{setup, RUNNER};
use super::super::conformance_tests::{reserved, Route};
use crate::causes::common::tests::{entry, paired};

const NOW: u64 = 1_800_000_000_000;
const PROVIDER: &str = "synthetic";

fn request(id: &str) -> Value {
    json!({"provider":PROVIDER,"model":"model","admission_id":id,"conversation_key":id})
}

async fn account(runner: &Route, request: &Value, frame: FrameType) -> Value {
    let reply = runner.call("route.account_for", request).await;
    assert_eq!(reply.0, frame, "{reply:?}");
    reply.1
}

// Old Voice and Media versions copy each detail value into a length-limited
// failure report. Check the actual account reply, not just the array helper.
#[tokio::test]
async fn long_account_advice_is_complete_even_without_opt_in() {
    let _clock = crate::InjectedClock::set(NOW);
    // Both reasons name the provider. Adding one letter takes the compact
    // array from 255 to 257 bytes without exceeding the provider name limit.
    for (width, size) in [(49, 255), (50, 257)] {
        let provider = "v".repeat(width);
        let (harness, credentials) = setup(&provider, false);
        harness.edit_config(|config| config["providers"][&provider]["subscription"] = json!(true));
        let shared = std::sync::Arc::new(std::sync::Mutex::new(credentials));
        for (id, code) in [
            ("oauth:test", "ENTITLEMENT_ERROR"),
            ("apikey:test", "billing_exhausted"),
        ] {
            crate::credential_fences::record(
                harness.store(),
                &shared,
                &striatum_core::route_state_store::CredentialRefusal {
                    provider_id: provider.clone(),
                    credential_id: id.into(),
                    code: code.into(),
                },
                NOW as i64,
            )
            .unwrap();
        }
        let legacy = harness.bind(reserved(RUNNER), None).await;
        let channel = harness.reserve_channel();
        let reader = harness
            .bind_frame(
                json!({
                    "op":"route.bind", "route_channel":channel, "epoch":1,
                    "target":{"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID},
                    "identity":{"project_root":cortexkit_test_support::scratch_root(),
                        "harness":"account-advice","session":format!("session-{channel}")},
                    "principal":reserved(RUNNER), "consumer_capabilities":["causes/v1"]
                }),
                channel,
                1,
            )
            .await;
        let mut params = request("length-limit");
        params["provider"] = json!(provider);
        let values = json!({"provider":{"id":provider}});
        let expected = json!([{"code":"model_not_in_plan","group":"provider","values":values},
            {"code":"credit_exhausted","group":"limit","values":values}]);
        assert_eq!(expected.to_string().len(), size);
        for (binding, route) in [("new", &reader), ("old", &legacy)] {
            let answer = account(route, &params, FrameType::Error).await;
            assert_eq!(answer["code"], "account_pool_exhausted", "{answer}");
            assert_eq!(answer["detail"]["reset_at_ms"], NOW + 3_600_000);
            println!("account-length {size} {binding} {answer}");
            assert_eq!(answer["detail"]["causes"], expected, "{binding} {size}");
        }
    }
}

#[tokio::test]
async fn conflicts_keep_the_legacy_error_and_admission_replays() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let original = request("first");
    let admitted = account(&runner, &original, FrameType::Response).await;
    assert_eq!(
        admitted["result"]["admission"],
        json!({"id":"first","state":"reserved"})
    );
    assert_eq!(
        admitted,
        account(&runner, &original, FrameType::Response).await
    );

    let mut different = original.clone();
    different["conversation_key"] = json!("different");
    let conflict = paired(
        "account-admission-conflict",
        account(&runner, &different, FrameType::Error).await,
        json!([entry("admission_conflict", "defect")]),
        false,
    );
    assert_eq!(
        conflict,
        json!({"code":"admission_conflict", "detail":{},
        "message":"this admission_id was already used with a different body"})
    );

    let pin = &admitted["result"]["pin"]["id"];
    let renew = json!({"provider":PROVIDER,"model":"model","admission_id":"renew",
        "conversation_key":"first","mode":"renew","expected_pin":{"id":pin,"generation":9999}});
    let changed = paired(
        "account-pin-conflict",
        account(&runner, &renew, FrameType::Error).await,
        json!([entry("account_choice_changed", "wait")]),
        false,
    );
    assert_eq!(
        changed,
        json!({
            "code":"pin_generation_conflict", "detail":{},
            "message":format!("expected pin {} generation 9999 is not the conversation's current pin", pin.as_str().unwrap()),
        })
    );
}

#[tokio::test]
async fn continuation_with_a_scalar_detail_and_its_replay_stay_exact() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = json!({"mode":"continue", "run_id":"missing-run", "admission_id":"missing-admission",
        "conversation_key":"unknown-conversation", "selection_id":"missing-selection",
        "previous_decision_id":"missing-decision", "exhausted":{"credential_id":"oauth:test",
            "account":"oauth-account", "limit_window":"seven_day", "observed_at_ms":NOW}});
    for _ in 0..2 {
        assert_eq!(
            account(&runner, &request, FrameType::Response).await,
            json!({"result":{"kind":"refuse", "routing_code":"unknown_decision", "detail":"admission is unknown"}})
        );
    }
}

#[tokio::test]
async fn no_login_and_invalid_input_are_different_refusals() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "empty".into(),
            ..Default::default()
        },
        NOW,
    );
    harness.set_credentials(credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut bad = request("malformed");
    bad["pool"] = json!("bad/name");
    let invalid = account(&runner, &bad, FrameType::Error).await;
    assert_eq!(
        invalid,
        json!({"code":"invalid_request", "detail":{"field":"pool"},
        "message":"pool must use only [a-z0-9._-]"})
    );
    let empty = paired(
        "account-login-needed",
        account(&runner, &request("no-login"), FrameType::Error).await,
        json!([entry("login_needed", "sign_in")]),
        false,
    );
    assert_eq!(
        empty,
        json!({"code":"auth_required", "detail":{},
        "message":"routing selects no accounts for provider `synthetic`"})
    );
}

#[tokio::test]
async fn both_withheld_categories_keep_their_own_permission_entry() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    let grants = crate::broca_credentials::every_permission();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "before-withdrawal".into(),
            grant_tuples: grants.clone(),
            ..Default::default()
        },
        NOW,
    );
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "two-withheld".into(),
            grant_tuples: grants
                .into_iter()
                .filter(|grant| grant.selector == "media-provider")
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    harness.set_credentials(credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let legacy = paired(
        "account-permissions",
        account(&runner, &request("withheld"), FrameType::Error).await,
        json!([
            {"code":"keys_withheld", "group":"permission", "values":{"category":"llm-provider"}},
            {"code":"keys_withheld", "group":"permission", "values":{"category":"llm-gateway"}}
        ]),
        false,
    );
    assert_eq!(
        legacy,
        json!({"code":"auth_required",
        "message":"routing selects no accounts for provider `synthetic` Routing may not list the vault's keys of the group llm-provider and llm-gateway, so it can't tell whether a fitting one is there. A person can allow it on the permissions page.",
        "detail":{"cause":"keys_withheld","categories":["llm-provider","llm-gateway"]}})
    );
}

#[tokio::test]
async fn capacity_wait_is_not_a_saved_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    usage(10.0, Some(NOW + 60_000));
    harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"synthetic":{"limit":1}}});
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    account(&runner, &request("takes-slot"), FrameType::Response).await;
    let until = NOW + 30_000;
    let denied = paired(
        "account-concurrency",
        account(&runner, &request("waits-for-slot"), FrameType::Error).await,
        json!([{"code":"concurrent_limit","group":"limit","values":{"delay":until - NOW}}]),
        false,
    );
    assert_eq!(denied["code"], "no_route");
    assert_eq!(
        denied["detail"],
        json!({"reason":"concurrency_full","reset_at_ms":until})
    );
}

fn usage(used: f64, reset: Option<u64>) {
    read_usage(PROVIDER, "test-limits", used, reset, 0);
}

fn read_usage(provider: &str, source: &str, used: f64, reset: Option<u64>, saved: u32) {
    let rfc = |ms| crate::account_selection::rfc3339(ms as i64);
    let mut reading = json!({"provider":source, "apiProvider":provider,
    "account":"oauth-account", "credentialRef":"oauth:test", "source":"vault",
    "savedResets":{"availableCount":saved},
    "fetchedAt":rfc(NOW), "usage":{
        "primary":{"usedPercent":10.0, "windowMinutes":300, "resetsAt":rfc(NOW + 60_000)},
        "secondary":{"usedPercent":used, "windowMinutes":10080}
    }});
    if let Some(at) = reset {
        reading["usage"]["secondary"]["resetsAt"] = json!(rfc(at));
    }
    publish_usage(source, reading);
}

fn publish_usage(source: &str, reading: Value) {
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        source,
        &serde_json::to_vec(&json!({"result":[reading],"completeProviders":[source]})).unwrap(),
        NOW as i64,
    )
    .unwrap();
}

#[tokio::test]
async fn waiting_for_saved_reset_uses_the_old_no_route_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("anthropic", false);
    let saved = crate::ACCOUNT_QUOTA
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .saved_resets
        .clone();
    saved.observe_usage(&json!({"savedResetUse":{"claude":"when_work_stops"}}));
    let mut questions = saved.asker().unwrap();
    read_usage("anthropic", "claude", 100.0, Some(NOW + 86_400_000), 1);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut requested = request("saved-reset");
    requested["provider"] = json!("anthropic");
    requested["candidates"] = json!({"view_digest":"one-login", "accounts":[
        {"account_id":"oauth-account", "credential_id":"oauth:test"}
    ]});
    let old = paired(
        "account-saved-reset-wait",
        account(&runner, &requested, FrameType::Error).await,
        json!([entry("reset_in_progress", "wait")]),
        false,
    );
    assert_eq!(
        questions.try_recv().unwrap().question.credential_refs,
        ["oauth:test"]
    );
    assert_eq!(
        old,
        json!({"code":"no_route",
        "message":"Every account that this request may use is at its limit, and a saved reset is being used. Ask again at reset_at_ms.",
        "detail":{"reason":"concurrency_full","reset_at_ms":NOW + 5_000,"waiting_for":"saved_reset"}})
    );
}

fn only_oauth(
    harness: &super::super::conformance_tests::Harness,
    mut credentials: crate::broca_credentials::BrocaCredentials,
) {
    let listing = ScopedCredentialListing {
        view: "test-oauth-only".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.id == "oauth:test")
            .cloned()
            .map(|mut row| {
                row.refresh_adapter = Some("test-limits".into());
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
}

fn assert_and_remove_pool_reset(fields: &mut Value, expected: &Value) {
    let actual = fields
        .as_object_mut()
        .unwrap()
        .remove("pool_reset")
        .expect("missing pool_reset");
    assert_eq!(&actual, expected);
}

fn assert_legacy_pool_refusal(mut reply: Value, pool_reset: Value, legacy: Value) {
    assert_and_remove_pool_reset(&mut reply["detail"], &pool_reset);
    assert_eq!(reply.to_string(), legacy.to_string());
}

#[tokio::test]
async fn reserved_quota_keeps_the_capped_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    let provider_reset = NOW + 86_400_000;
    usage(99.7, Some(provider_reset));
    let runner = harness.bind(reserved(RUNNER), None).await;
    let reply = paired(
        "account-quota-reserved",
        account(&runner, &request("reserve"), FrameType::Error).await,
        json!([entry("quota_reserved", "settings")]),
        false,
    );
    let decision = reply["detail"]["decision_id"].as_str().unwrap().to_owned();
    assert!(decision.starts_with("acd_"));
    assert_legacy_pool_refusal(
        reply,
        json!({"accounts":1,"limit_window":"seven_day","resets_at_ms":provider_reset}),
        json!({"code":"account_pool_reserve_limited",
        "message":"no account admitted: account_pool_reserve_limited",
        "detail":{"code":"account_pool_reserve_limited","decision_id":decision,
            "exclusions":[{"account_id":"oauth-account","reason":"below_reserve","window":"seven_day"}],
            "reset_at_ms":NOW + 900_000,"retry_after_s":900}}),
    );
}

#[tokio::test]
async fn mixed_quota_advice_uses_the_earliest_complete_exhausted_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    let ids = ["account-a", "account-b", "account-c"];
    let template = credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .clone();
    let listing = ScopedCredentialListing {
        view: "mixed-quota".into(),
        credentials: ids
            .map(|id| {
                let mut row = template.clone();
                row.id = format!("oauth:{id}");
                row.account_id = Some(id.into());
                row.refresh_adapter = Some("test-limits".into());
                row
            })
            .to_vec(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    harness.set_credentials(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    let runner = harness.bind(reserved(RUNNER), None).await;

    let rfc = |ms| crate::account_selection::rfc3339(ms as i64);
    let reserve_reset = NOW + 600_000;
    let earliest = NOW + 2_400_000;
    let early = (100.0, earliest, 100.0);
    let late = (100.0, NOW + 3_000_000, 10.0);
    let held = (99.7, reserve_reset, 10.0);
    let exhausted = json!({"code":"quota_exhausted","group":"limit",
        "values":{"provider":{"id":PROVIDER},"when":earliest}});
    let reserved = entry("quota_reserved", "settings");
    for (name, profiles, causes) in [
        (
            "late-first",
            [late, held, early],
            json!([exhausted, reserved]),
        ),
        (
            "early-first",
            [early, held, late],
            json!([exhausted, reserved]),
        ),
        (
            "reserved-first",
            [held, late, early],
            json!([reserved, exhausted]),
        ),
    ] {
        let readings: Vec<_> = ids
            .into_iter()
            .zip(profiles)
            .map(|(id, (week_used, week_reset, short_used))| {
                json!({"provider":"test-limits","apiProvider":PROVIDER,"account":id,
                    "credentialRef":format!("oauth:{id}"),"source":"vault","fetchedAt":rfc(NOW),
                    "usage":{
                        "primary":{"usedPercent":short_used,"windowMinutes":300,"resetsAt":rfc(NOW + 1_200_000)},
                        "secondary":{"usedPercent":week_used,"windowMinutes":10080,"resetsAt":rfc(week_reset)}
                    }})
            })
            .collect();
        crate::account_quota::apply_provider_reply(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            "test-limits",
            &serde_json::to_vec(&json!({"result":readings,"completeProviders":["test-limits"]}))
                .unwrap(),
            NOW as i64,
        )
        .unwrap();
        let mut asked = request(name);
        asked["hold_wait_max_s"] = json!(0);
        let reply = paired(
            name,
            account(&runner, &asked, FrameType::Error).await,
            causes,
            false,
        );
        let decision = reply["detail"]["decision_id"].as_str().unwrap().to_owned();
        let mut exclusions = Vec::new();
        for (id, (_, _, short_used)) in ids.into_iter().zip(profiles) {
            if short_used == 100.0 {
                exclusions
                    .push(json!({"account_id":id,"reason":"below_reserve","window":"five_hour"}));
            }
            exclusions.push(json!({"account_id":id,"reason":"below_reserve","window":"seven_day"}));
        }
        assert_legacy_pool_refusal(
            reply,
            json!({"accounts":3,"limit_window":"seven_day","resets_at_ms":reserve_reset}),
            json!({"code":"account_pool_reserve_limited",
            "message":"no account admitted: account_pool_reserve_limited",
            "detail":{"code":"account_pool_reserve_limited","decision_id":decision,
                "exclusions":exclusions,"reset_at_ms":reserve_reset,"retry_after_s":660}}),
        );
    }
}

#[tokio::test]
async fn full_week_and_family_keep_the_old_reserve_limited_reply() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let weekly_reset = NOW + 86_400_000;
    usage(100.0, Some(weekly_reset));
    let week = paired(
        "account-week-fully-used",
        account(&runner, &request("full-week"), FrameType::Error).await,
        json!([{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":PROVIDER},"when":weekly_reset}}]),
        false,
    );
    let decision = week["detail"]["decision_id"].as_str().unwrap().to_owned();
    assert_legacy_pool_refusal(
        week,
        json!({"accounts":1,"limit_window":"seven_day","resets_at_ms":weekly_reset}),
        json!({"code":"account_pool_reserve_limited",
        "message":"no account admitted: account_pool_reserve_limited",
        "detail":{"code":"account_pool_reserve_limited","decision_id":decision,
            "exclusions":[{"account_id":"oauth-account","reason":"below_reserve","window":"seven_day"}],
            "reset_at_ms":NOW + 900_000,"retry_after_s":900}}),
    );

    let family_reset = NOW + 31_000;
    let rfc = |ms| crate::account_selection::rfc3339(ms as i64);
    publish_usage(
        "test-limits",
        json!({"provider":"test-limits","apiProvider":PROVIDER,
        "account":"oauth-account","credentialRef":"oauth:test","source":"vault","fetchedAt":rfc(NOW),
        "usage":{
            "primary":{"usedPercent":10.0,"windowMinutes":300,"resetsAt":rfc(NOW + 60_000)},
            "secondary":{"usedPercent":10.0,"windowMinutes":10080,"resetsAt":rfc(weekly_reset)},
            "extraRateWindows":[{"id":"model","window":{"usedPercent":100.0,"windowMinutes":10080,"resetsAt":rfc(family_reset)}}]
        }}),
    );
    let mut scoped = request("full-family");
    scoped["hold_wait_max_s"] = json!(0);
    let family = paired(
        "account-family-fully-used",
        account(&runner, &scoped, FrameType::Error).await,
        json!([{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":PROVIDER},"when":family_reset}}]),
        false,
    );
    assert_eq!(family["code"], "account_pool_reserve_limited");
    assert_eq!(
        family["message"],
        "no account admitted: account_pool_reserve_limited"
    );
    assert_eq!(
        family["detail"]["exclusions"][0]["reason"],
        "scope_exhausted"
    );
    assert_eq!(family["detail"]["reset_at_ms"], family_reset);
    assert_eq!(family["detail"]["retry_after_s"], 91);
}

#[tokio::test]
async fn credit_is_not_a_valid_reported_continuation_window() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let admitted = account(&runner, &request("credit-run"), FrameType::Response).await;
    let started = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started",
        "event_id":"started", "admission_id":"credit-run", "run_id":"credit-run"}),
        )
        .await;
    assert_eq!(started.0, FrameType::Response, "{started:?}");
    let retry = NOW + 62_000;
    let next = json!({"mode":"continue", "run_id":"credit-run", "admission_id":"credit-run",
        "conversation_key":"credit-run", "selection_id":"credit-hold",
        "previous_decision_id":admitted["result"]["reason"]["decision_id"],
        "exhausted":{"credential_id":"oauth:test", "account":"oauth-account",
            "limit_window":"credit", "observed_at_ms":NOW, "resets_at_ms":retry}});
    let reply = account(&runner, &next, FrameType::Error).await;
    assert_eq!(
        reply,
        json!({"code":"invalid_request", "detail":{"field":"exhausted.limit_window"},
        "message":"expected a declared continuation window"})
    );
}

#[tokio::test]
async fn exhausted_quota_distinguishes_provider_reset_from_recheck() {
    let _clock = crate::InjectedClock::set(NOW);
    for (name, provider_reset) in [("dated", Some(NOW + 86_400_000)), ("recheck", None)] {
        let (harness, _) = setup("anthropic", false);
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut asked = request("before-limit");
        asked["provider"] = json!("anthropic");
        asked["candidates"] = json!({"view_digest":"one-login", "accounts":[
            {"account_id":"oauth-account", "credential_id":"oauth:test"}
        ]});
        account(&runner, &asked, FrameType::Response).await;
        let mut report = json!({"kind":"account_limit_exhausted", "event_id":"use-up",
            "admission_id":"before-limit", "served_account_id":"oauth-account",
            "limit_window":"seven_day", "observed_at_ms":NOW});
        if let Some(at) = provider_reset {
            report["resets_at_ms"] = json!(at);
            report["resets_at_source"] = json!("body");
        }
        let observed = runner.call("route.account_observe", &report).await;
        assert_eq!(observed.0, FrameType::Response, "{observed:?}");
        asked["admission_id"] = json!(name);
        asked["conversation_key"] = json!(name);
        asked["hold_wait_max_s"] = json!(0);
        let mut values = json!({"provider":{"id":"anthropic"}});
        if let Some(when) = provider_reset {
            values["when"] = json!(when);
        }
        let legacy = paired(
            name,
            account(&runner, &asked, FrameType::Error).await,
            json!([{"code":"quota_exhausted","group":"limit","values":values}]),
            false,
        );
        assert_eq!(legacy["code"], "account_pool_exhausted");
        assert_eq!(
            legacy["message"],
            "no account admitted: account_pool_exhausted"
        );
        assert_eq!(legacy["detail"]["limit_window"], "seven_day");
        let (retry, reset) = if provider_reset.is_some() {
            (900, json!(NOW + 900_000))
        } else {
            (300, Value::Null)
        };
        assert_eq!(legacy["detail"]["reset_at_ms"], reset, "{legacy}");
        assert_eq!(legacy["detail"]["retry_after_s"], retry, "{legacy}");
    }
}

#[tokio::test]
async fn short_hold_keeps_the_allocator_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    account(&runner, &request("start"), FrameType::Response).await;
    let started = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started",
        "event_id":"started", "admission_id":"start", "run_id":"running"}),
        )
        .await;
    assert_eq!(started.0, FrameType::Response, "{started:?}");
    let retry = NOW + 17_321;
    let observed = runner.call("route.account_observe", &json!({"kind":"transient_backoff",
        "event_id":"pause", "admission_id":"start", "served_account_id":"oauth-account", "retry_at_ms":retry})).await;
    assert_eq!(observed.0, FrameType::Response, "{observed:?}");
    let mut again = request("again");
    again["conversation_key"] = json!("start");
    let reply = paired(
        "account-short-hold",
        account(&runner, &again, FrameType::Error).await,
        json!([{"code":"account_paused","group":"wait","values":{"delay":17_321}}]),
        false,
    );
    assert_eq!(
        reply,
        json!({"code":"account_hold", "detail":{"until_ms":retry},
        "message":"account oauth-account is in a short hold; retry after 18 s"})
    );
}

#[tokio::test]
async fn continuation_with_reported_quota_keeps_its_window_and_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, credentials) = setup(PROVIDER, false);
    only_oauth(&harness, credentials);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let admitted = account(&runner, &request("continued"), FrameType::Response).await;
    let started = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started",
        "event_id":"started", "admission_id":"continued", "run_id":"run"}),
        )
        .await;
    assert_eq!(started.0, FrameType::Response, "{started:?}");
    let reset = NOW + 60_000;
    let next = json!({"mode":"continue", "run_id":"run", "admission_id":"continued",
        "conversation_key":"continued", "selection_id":"quota-hold",
        "previous_decision_id":admitted["result"]["reason"]["decision_id"],
        "exhausted":{"credential_id":"oauth:test", "account":"oauth-account",
            "limit_window":"five_hour", "observed_at_ms":NOW, "resets_at_ms":reset}});
    let before = json!({"kind":"hold","routing_code":"account_pool_exhausted",
        "detail":{"message":"no compatible account is available","limit_window":"five_hour"},"until_ms":reset});
    let expected = json!([{"code":"quota_exhausted","group":"limit","values":{"when":reset}}]);
    let pool_reset = json!({"accounts":1,"limit_window":"five_hour","resets_at_ms":reset});
    let held = account(&runner, &next, FrameType::Response).await;
    paired_hold(held["result"].clone(), &before, &expected, &pool_reset);
    let record = harness
        .store()
        .account_read(|tx| tx.continuation(&format!("reserved:{RUNNER}"), "quota-hold"))
        .unwrap()
        .unwrap();
    let mut stored: Value = serde_json::from_str(&record.answer_json).unwrap();
    assert_and_remove_pool_reset(&mut stored, &pool_reset);
    assert_eq!(stored.to_string(), before.to_string());
    let decoded: cortexkit_role_routing::account_continue::ContinueRequest =
        serde_json::from_str(&record.body_json).unwrap();
    assert_eq!(decoded.selection_id, "quota-hold");
    assert_eq!(account(&runner, &next, FrameType::Response).await, held);
    let mut invalid = next.clone();
    invalid["routing_quota_wait"] = json!({"provider_reset_at_ms": 1});
    let refused = account(&runner, &invalid, FrameType::Error).await;
    assert_eq!(refused["code"], "invalid_request");
    assert!(refused["detail"].get("causes").is_none());

    let mut decoded = decoded;
    decoded.selection_id = "legacy-hold".into();
    let legacy_row = striatum_store::V1Recorded {
        body_json: serde_json::to_string(&decoded).unwrap(),
        answer_json: stored.to_string(),
    };
    harness
        .store()
        .account_transaction(|tx| {
            tx.record_continuation(
                &format!("reserved:{RUNNER}"),
                "legacy-hold",
                &legacy_row,
                "run",
                "continued",
                &decoded.previous_decision_id,
                None,
            )
        })
        .unwrap();
    drop(runner);
    let harness = super::super::conformance_tests::upgrade_harness(harness);
    let rebound = harness.bind(reserved(RUNNER), None).await;
    assert_eq!(account(&rebound, &next, FrameType::Response).await, held);
    let mut legacy = next;
    legacy["selection_id"] = json!("legacy-hold");
    assert_eq!(
        account(&rebound, &legacy, FrameType::Response).await,
        json!({"result":before})
    );
}

fn paired_hold(mut after: Value, before: &Value, expected: &Value, pool_reset: &Value) {
    use cortexkit_role_routing::account_continue::ContinueAnswer;
    let ContinueAnswer::Hold(new_reader) = serde_json::from_value(after.clone()).unwrap() else {
        panic!("{after}")
    };
    let ContinueAnswer::Hold(old_reader) = serde_json::from_value(before.clone()).unwrap() else {
        panic!("{before}")
    };
    let full_reply = after.clone();
    let entries = after["detail"]
        .as_object_mut()
        .unwrap()
        .remove("causes")
        .expect("missing causes");
    assert_eq!(&entries, expected);
    assert_and_remove_pool_reset(&mut after, pool_reset);
    assert_eq!(after.to_string(), before.to_string());
    assert_eq!(new_reader.routing_code, old_reader.routing_code);
    assert_eq!(new_reader.until_ms, old_reader.until_ms);
    let entries: cortexkit_causes::Causes = serde_json::from_value(entries).unwrap();
    for cause in entries {
        cause.check().unwrap();
        crate::causes::registered_list().allows(&cause).unwrap();
        assert!(cause.started.is_none());
    }
    println!("sample continuation before={before} after={full_reply}");
}

#[test]
fn account_definitions_have_canonical_entries() {
    use crate::causes::{accounts, local_cause, registered_list};
    assert_eq!(accounts::DEFINITIONS.len(), 13);
    for (definition, (code, group)) in accounts::DEFINITIONS.iter().zip([
        ("login_needed", "sign_in"),
        ("caller_not_allowed", "permission"),
        ("quota_unknown", "connection"),
        ("account_paused", "wait"),
        ("credit_exhausted", "limit"),
        ("model_not_in_plan", "provider"),
        ("account_lists_differ", "settings"),
        ("current_speed_unavailable", "limit"),
        ("requested_speed_unavailable", "input"),
        ("account_check_pending", "wait"),
        ("account_unavailable", "other"),
        ("admission_conflict", "defect"),
        ("account_choice_changed", "wait"),
    ]) {
        let cause = local_cause(definition, []).unwrap();
        cause.check().unwrap();
        registered_list().allows(&cause).unwrap();
        assert_eq!(
            serde_json::to_string(&cause).unwrap(),
            format!(r#"{{"code":"{code}","group":"{group}"}}"#)
        );
    }
    let safe = cortexkit_causes::MAX_SAFE_INTEGER;
    let wait = |ms| {
        serde_json::to_value(accounts::wait(&accounts::ACCOUNT_PAUSED, Some(ms)).unwrap()).unwrap()
    };
    assert_eq!(wait(safe)["values"]["delay"], safe);
    assert_eq!(wait(safe + 1), entry("account_paused", "wait"));
}

#[test]
fn an_ambiguous_usage_error_never_diagnoses_a_key_or_session() {
    let detail = json!({"exclusions":[{"credential_id":"apikey:synthetic-session",
        "reason":"entry_error_class","error_class":"credential_rejected"}]});
    let refusal = super::account_refusal(
        "account_quota_unknown",
        "unknown allowance".into(),
        Some(&detail),
    );
    assert_eq!(
        refusal.detail["causes"],
        json!([entry("quota_unknown", "connection")])
    );
}

#[test]
fn a_bad_relay_entry_does_not_remove_its_valid_sibling() {
    let raw = json!({"causes":[
        {"code":"keys_withheld", "group":"permission"},
        {"code":"keys_withheld", "group":"permission", "values":{"category":"llm-provider"}},
        {"code":"keys_withheld", "group":"permission", "values":{"category":"llm-gateway"}}
    ]});
    let causes =
        crate::causes::accounts::allocator("auth_required", Some(&raw), None, NOW).unwrap();
    assert_eq!(
        serde_json::to_value(causes).unwrap(),
        json!([raw["causes"][1], raw["causes"][2]])
    );
}
