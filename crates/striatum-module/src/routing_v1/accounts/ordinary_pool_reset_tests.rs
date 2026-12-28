use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::accounts::{ConfirmationSource, Fence, FenceScope, GeneralWindow, ResetTime};
use striatum_store::AccountFenceRow;
use subc_protocol::FrameType;

use crate::account_selection::rfc3339;
use crate::routing_v1::account_classes_tests::{setup, NOW, RUNNER};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};

const PROVIDER: &str = "synthetic";
const M: u64 = 1_800_259_200_000;
const F: u64 = 1_800_604_800_000;
const RECHECK: u64 = NOW + 900_000;
const NAMES: &[&str] = &["a", "b", "c", "d", "e", "f", "g"];

fn roster(names: &[&str]) -> Arc<Harness> {
    let (harness, mut credentials) = setup(PROVIDER, false);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["weekly_reserve_percent"] = json!(1.0);
    });
    let template = credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .clone();
    let listing = ScopedCredentialListing {
        view: "pool-reset-vault".into(),
        credentials: names
            .iter()
            .map(|&name| ListedCredential {
                id: format!("oauth:{name}"),
                account_id: Some(name.into()),
                refresh_adapter: Some("pool-fixture".into()),
                ..template.clone()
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
    harness
}

fn readings(harness: &Harness, rows: &[(&str, f64, Option<u64>)]) {
    let entries: Vec<_> = rows
        .iter()
        .map(|&(name, used, reset)| {
            let mut week = json!({"usedPercent":used, "windowMinutes":10080});
            if let Some(reset) = reset {
                week["resetsAt"] = json!(rfc3339(reset as i64));
            }
            json!({
                "provider":"pool-fixture", "apiProvider":PROVIDER,
                "account":name, "credentialRef":format!("oauth:{name}"), "source":"vault",
                "fetchedAt":rfc3339(crate::now_ms() as i64),
                "usage":{
                    "primary":{"usedPercent":10.0, "windowMinutes":300,
                        "resetsAt":rfc3339((NOW + 60_000) as i64)},
                    "secondary":week
                }
            })
        })
        .collect();
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: entries
            .iter()
            .cloned()
            .map(|entry| serde_json::from_value(entry).unwrap())
            .collect(),
        refreshed_at_ms: crate::now_ms(),
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "pool-fixture",
        &serde_json::to_vec(&json!({"result":entries, "completeProviders":["pool-fixture"]}))
            .unwrap(),
        crate::now_ms() as i64,
    )
    .unwrap();
}

fn request(id: &str, names: &[&str], caller: bool) -> Value {
    let mut request = json!({"provider":PROVIDER, "model":"model", "admission_id":id,
        "conversation_key":format!("conversation-{id}")});
    request["candidates"] = json!({"view_digest":"pool-reset-candidates", "accounts":names
        .iter().map(|name| json!({"account_id":name,"credential_id":format!("oauth:{name}")}))
        .collect::<Vec<_>>()});
    if caller {
        request["caller"] = json!({"runner":RUNNER});
    }
    request
}

fn assert_credential(reply: &(FrameType, Value), credential: &str) {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert_eq!(
        reply.1["result"]["account"]["credential_id"], credential,
        "{reply:?}"
    );
}

async fn refused(runner: &Route, request: &Value, want: Value) -> Value {
    let reply = runner.call("route.account_for", request).await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert!(
        matches!(
            reply.1["code"].as_str(),
            Some("account_pool_exhausted" | "account_pool_reserve_limited")
        ),
        "{reply:?}"
    );
    assert_eq!(reply.1["detail"]["pool_reset"], want, "{reply:?}");
    reply.1
}

fn dated(accounts: u64, reset: u64) -> Value {
    json!({"accounts":accounts, "resets_at_ms":reset, "limit_window":"seven_day"})
}

#[tokio::test]
async fn six_full_weeks_and_a_reserve_report_the_earliest_provider_date_not_the_recheck() {
    let _clock = crate::InjectedClock::set(NOW);
    for monday in ["b", "g"] {
        for reversed in [false, true] {
            let mut names = NAMES.to_vec();
            if reversed {
                names.reverse();
            }
            let harness = roster(&names);
            let rows: Vec<_> = names
                .iter()
                .map(|&name| {
                    let used = if name == "g" { 99.0 } else { 100.0 };
                    (name, used, Some(if name == monday { M } else { F }))
                })
                .collect();
            readings(&harness, &rows);
            let runner = harness.bind(reserved(RUNNER), None).await;
            for caller in [false, true] {
                let reply =
                    refused(&runner, &request("stopped", &names, caller), dated(7, M)).await;
                assert_eq!(reply["detail"]["reset_at_ms"], RECHECK, "{reply}");
            }
        }
    }
}

#[tokio::test]
async fn dated_and_undated_reserve_windows_count_without_inventing_a_date() {
    let _clock = crate::InjectedClock::set(NOW);
    for (rows, want) in [
        (
            vec![("a", 99.0, Some(M)), ("b", 100.0, Some(F))],
            dated(2, M),
        ),
        (vec![("a", 99.0, None)], json!({"accounts":1})),
        (vec![("a", 99.0, None), ("b", 100.0, Some(F))], dated(2, F)),
    ] {
        for reversed in [false, true] {
            let mut rows = rows.clone();
            if reversed {
                rows.reverse();
            }
            let names: Vec<_> = rows.iter().map(|row| row.0).collect();
            let harness = roster(&names);
            readings(&harness, &rows);
            let runner = harness.bind(reserved(RUNNER), None).await;
            for caller in [false, true] {
                refused(&runner, &request("reserve", &names, caller), want.clone()).await;
            }
        }
    }
}

fn saved_fence(harness: &Harness) {
    let fence = Fence {
        account_id: "b".into(),
        pool: Some(FenceScope::General(GeneralWindow::SevenDay).into()),
        recovery_set: Vec::new(),
        observed_at_ms: NOW as i64,
        reset: ResetTime::Missing,
        retry_hint_ms: Some((NOW + 20_000) as i64),
        source: ConfirmationSource::BrocaAccountLimit,
    };
    harness
        .store()
        .account_transaction(|tx| {
            tx.insert_pool_fence(&striatum_store::AccountPoolFenceRow {
                evidence: AccountFenceRow {
                    fence_id: "saved-week-without-provider-reset".into(),
                    provider: PROVIDER.into(),
                    account_id: fence.account_id.clone(),
                    scope_json: "null".into(),
                    fence_json: serde_json::to_string(&fence).unwrap(),
                    source: "broca_limit_exhausted".into(),
                    observed_at: NOW as i64,
                    principal: "test".into(),
                    admission_id: None,
                    observation_id: None,
                    created_at: NOW as i64,
                    cleared_at: None,
                    cleared_reason: None,
                },
                pool_key: fence.pool,
                recovery_set: Vec::new(),
            })
        })
        .unwrap();
}

async fn observe(runner: &Route, mut event: Value, caller: bool) {
    if caller {
        event["caller"] = json!({"runner":RUNNER});
    }
    let reply = runner.call("route.account_observe", &event).await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
}

#[tokio::test]
async fn a_standing_block_without_a_reading_counts_beside_a_dated_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for (names, saved) in [
        (["a", "b"], false),
        (["b", "a"], false),
        (["a", "b"], true),
        (["b", "a"], true),
    ] {
        let harness = roster(&names);
        let runner = harness.bind(reserved(RUNNER), None).await;
        if saved {
            saved_fence(&harness);
        } else {
            let first = runner
                .call("route.account_for", &request("observe-b", &["b"], false))
                .await;
            assert_credential(&first, "oauth:b");
            observe(
                &runner,
                json!({"event_id":"b-blocked", "kind":"account_limit_exhausted",
                "admission_id":"observe-b", "served_account_id":"b", "limit_window":"seven_day",
                "resets_at_ms":F, "resets_at_source":"body"}),
                false,
            )
            .await;
        }
        readings(&harness, &[("a", 100.0, Some(M))]);
        for caller in [false, true] {
            refused(&runner, &request("blocked", &names, caller), dated(2, M)).await;
        }
    }
}

#[tokio::test]
async fn a_hard_pin_narrows_the_count_but_a_sticky_preference_does_not() {
    let _clock = crate::InjectedClock::set(NOW);
    for names in [["a", "b"], ["b", "a"]] {
        for caller in [false, true] {
            let harness = roster(&names);
            let runner = harness.bind(reserved(RUNNER), None).await;
            let existing = request("before-sticky", &["b"], caller);
            let granted = runner.call("route.account_for", &existing).await;
            assert_credential(&granted, "oauth:b");
            // A rounded reading alone never dislodges an existing pin.
            observe(
                &runner,
                json!({"event_id":"sticky-block", "kind":"account_limit_exhausted",
                "admission_id":"before-sticky", "served_account_id":"b", "limit_window":"seven_day",
                "resets_at_ms":F, "resets_at_source":"body"}),
                caller,
            )
            .await;
            readings(&harness, &[("a", 100.0, Some(M))]);
            let pinned = request("hard-pin", &["b"], caller);
            refused(&runner, &pinned, dated(1, F)).await;
            let mut hint = request("preference", &names, caller);
            hint["requested_account"] = json!({"account_id":"b"});
            refused(&runner, &hint, dated(2, M)).await;
            let mut sticky = request("sticky-preference", &names, caller);
            sticky["conversation_key"] = existing["conversation_key"].clone();
            sticky["hold_wait_max_s"] = json!(0);
            refused(&runner, &sticky, dated(2, M)).await;
        }
    }
}

#[tokio::test]
async fn pool_reset_ignored_request_keeps_the_same_count_and_date_as_no_request() {
    let _clock = crate::InjectedClock::set(NOW);
    let names = ["a", "b"];
    let harness = roster(&names);
    let runner = harness.bind(reserved(RUNNER), None).await;
    assert!(harness
        .operator_config()
        .allocator_policy(PROVIDER)
        .account_request_principals
        .is_empty());

    let first = runner
        .call("route.account_for", &request("pin-origin", &["b"], false))
        .await;
    assert_credential(&first, "oauth:b");
    observe(
        &runner,
        json!({"event_id":"pin-origin-limit", "kind":"account_limit_exhausted",
            "admission_id":"pin-origin", "served_account_id":"b", "limit_window":"seven_day",
            "resets_at_ms":F, "resets_at_source":"body"}),
        false,
    )
    .await;

    // The requested account has reached its limit, but the allocator can
    // admit its sibling. Offering only the limited account stops admission.
    let mut hinted = request("ignored-while-open", &names, false);
    hinted["requested_account"] = json!({"account_id":"b"});
    assert_credential(&runner.call("route.account_for", &hinted).await, "oauth:a");
    let hard = request("only-b", &["b"], false);
    refused(&runner, &hard, dated(1, F)).await;

    readings(&harness, &[("a", 100.0, Some(M))]);
    let absent = refused(&runner, &request("absent", &names, false), dated(2, M)).await;
    hinted["admission_id"] = json!("ignored-while-full");
    hinted["conversation_key"] = json!("ignored-while-full");
    let ignored = runner.call("route.account_for", &hinted).await;
    assert_eq!(ignored.0, FrameType::Error, "{ignored:?}");
    assert_eq!(ignored.1["code"], absent["code"], "{ignored:?}");
    assert_eq!(
        ignored.1["detail"]["pool_reset"], absent["detail"]["pool_reset"],
        "{ignored:?}"
    );
}

#[tokio::test]
async fn a_grant_without_a_reading_replays_and_a_refusal_is_decided_again() {
    let _clock = crate::InjectedClock::set(NOW);
    for caller in [false, true] {
        let harness = roster(&["a"]);
        let runner = harness.bind(reserved(RUNNER), None).await;
        let active = request("grant", &["a"], caller);
        let first = runner.call("route.account_for", &active).await;
        assert_credential(&first, "oauth:a");
        assert!(first.1["result"].get("pool_reset").is_none());

        readings(&harness, &[("a", 100.0, Some(M))]);
        let replay = runner.call("route.account_for", &active).await;
        assert_eq!(replay, first);
        let refused_request = request("repeat-refusal", &["a"], caller);
        refused(&runner, &refused_request, dated(1, M)).await;
        let _later = crate::InjectedClock::set(NOW + 1_000);
        readings(&harness, &[("a", 100.0, Some(F))]);
        refused(&runner, &refused_request, dated(1, F)).await;
    }
}

#[tokio::test]
async fn renew_and_reassign_keep_their_own_pin_and_failover_rules() {
    let _clock = crate::InjectedClock::set(NOW);
    for (names, caller, fenced) in [
        (["a", "b"], false, false),
        (["b", "a"], false, false),
        (["a", "b"], true, false),
        (["b", "a"], true, false),
        (["a", "b"], false, true),
        (["b", "a"], false, true),
        (["a", "b"], true, true),
        (["b", "a"], true, true),
    ] {
        let harness = roster(&names);
        harness.edit_config(|config| {
            config["providers"][PROVIDER]["accounts"]["strategy"] = json!("round_robin");
        });
        let runner = harness.bind(reserved(RUNNER), None).await;
        let start = request("run", &["a"], caller);
        let first = runner.call("route.account_for", &start).await;
        assert_credential(&first, "oauth:a");
        observe(
            &runner,
            json!({"kind":"admission_started", "event_id":"started",
            "admission_id":"run", "run_id":"run"}),
            caller,
        )
        .await;
        if fenced {
            observe(
                &runner,
                json!({"kind":"account_limit_exhausted", "event_id":"account-exhausted",
                "admission_id":"run", "run_id":"run", "served_account_id":"a",
                "limit_window":"seven_day", "resets_at_ms":F, "resets_at_source":"body"}),
                caller,
            )
            .await;
            readings(&harness, &[("b", 99.0, Some(M))]);
        } else {
            readings(&harness, &[("a", 99.0, Some(F)), ("b", 99.0, Some(M))]);
        }
        let under_pin = |id, mode| {
            let mut next = request(id, &names, caller);
            next["conversation_key"] = start["conversation_key"].clone();
            let pin = &first.1["result"]["pin"];
            next["expected_pin"] = json!({"id":pin["id"], "generation":pin["generation"]});
            next["mode"] = json!(mode);
            next
        };
        let renewal = runner
            .call("route.account_for", &under_pin("active-renew", "renew"))
            .await;
        assert_credential(&renewal, "oauth:a");
        assert!(renewal.1["result"].get("pool_reset").is_none());

        observe(
            &runner,
            json!({"kind":"run_finished", "event_id":"finished",
            "admission_id":"run", "run_id":"run"}),
            caller,
        )
        .await;
        let stopped = refused(&runner, &under_pin("stopped-renew", "renew"), dated(1, F)).await;
        assert_eq!(
            stopped["code"],
            if fenced {
                "account_pool_exhausted"
            } else {
                "account_pool_reserve_limited"
            }
        );
        let moved = refused(&runner, &under_pin("reassign", "reassign"), dated(2, M)).await;
        assert_eq!(moved["code"], "account_pool_reserve_limited");
        let mut stale_pin = under_pin("old-pin", "reassign");
        stale_pin["expected_pin"]["generation"] = json!(999);
        let stale_pin = runner.call("route.account_for", &stale_pin).await;
        assert_eq!(stale_pin.0, FrameType::Error, "{stale_pin:?}");
        assert_eq!(
            stale_pin.1["code"], "pin_generation_conflict",
            "{stale_pin:?}"
        );
        assert!(
            stale_pin.1["detail"].get("pool_reset").is_none(),
            "{stale_pin:?}"
        );
    }
}

#[tokio::test]
async fn bound_and_stepped_down_tiers_count_their_own_accounts() {
    let _clock = crate::InjectedClock::set(NOW);
    const MODEL: &str = "gpt-6.1-sol";
    const TIER_RUNNER: &str = "tier-runner";
    let (harness, _) =
        crate::routing_v1::service_tier_tests::setup(&["pro_200", "unknown"], true, true);
    let runner = harness.bind(reserved(TIER_RUNNER), None).await;
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let selected = owner
        .call(
            "route.select",
            &json!({"pin":format!("openai/{MODEL}"),
        "consumer":"mason", "requirements":{"iq":30}, "service_tier":"fast"}),
        )
        .await;
    assert_eq!(selected.0, FrameType::Response, "{selected:?}");
    assert_eq!(
        selected.1["result"]["service_tier_chosen"], "fast",
        "{selected:?}"
    );
    let candidate = |index: usize| {
        json!({"account_id":format!("account-{index}"),
        "credential_id":format!("oauth:{index}")})
    };
    for (index, reset) in [(0, F), (1, M)] {
        let id = format!("tier-observation-{index}");
        let given = runner
            .call(
                "route.account_for",
                &json!({"provider":"openai", "model":MODEL,
            "admission_id":id, "conversation_key":id, "candidates":{"view_digest":"tier-fixture",
                "accounts":[candidate(index)]}}),
            )
            .await;
        assert_credential(&given, &format!("oauth:{index}"));
        observe(
            &runner,
            json!({"event_id":id, "kind":"account_limit_exhausted",
            "admission_id":id, "served_account_id":format!("account-{index}"),
            "limit_window":"seven_day", "resets_at_ms":reset, "resets_at_source":"body"}),
            false,
        )
        .await;
    }
    for caller in [false, true] {
        for order in [[0, 1], [1, 0]] {
            let mut next = json!({"provider":"openai", "model":MODEL,
                "admission_id":"tier-declined", "conversation_key":"tier-declined", "service_tier":"fast",
                "candidates":{"view_digest":"tier-fixture", "accounts":order.map(candidate)}});
            if caller {
                next["caller"] = json!({"runner":TIER_RUNNER});
            }
            refused(&runner, &next, dated(2, M)).await;
            next["decision_id"] = selected.1["result"]["decision_id"].clone();
            refused(&runner, &next, dated(1, F)).await;
        }
    }
}

#[tokio::test]
async fn the_direct_account_error_frame_keeps_its_legacy_bytes() {
    let (writer, mut frames) = tokio::sync::mpsc::channel(1);
    crate::route_transport::send_account_reply(
        &writer,
        crate::PROTOCOL_VERSION,
        7,
        1,
        42,
        crate::account_selection::OpReply::typed(
            "account_pool_exhausted",
            "no account admitted",
            json!({"code":"account_pool_exhausted", "reset_at_ms":RECHECK,
                "limit_window":"seven_day", "pool_reset":dated(2, M)}),
        ),
    )
    .await
    .unwrap();
    let frame = frames.recv().await.unwrap();
    assert_eq!(frame.header.ty, FrameType::Error);
    assert_eq!(&frame.body[..], br#"{"code":"account_pool_exhausted","message":"no account admitted","detail":{"code":"account_pool_exhausted","reset_at_ms":1800000900000}}"#);
}
