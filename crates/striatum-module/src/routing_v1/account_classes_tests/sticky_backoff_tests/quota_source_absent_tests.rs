use super::*;

mod carried_blocks_tests;

const DAY: u64 = 86_400_000;
const SPARE_RESET: u64 = NOW + 5 * DAY;
const LATER: u64 = SPARE_RESET + 8 * DAY;
const FULL_RESET: u64 = LATER + 2 * DAY;
const ACCOUNT_C: &str = "subscription-c";
const LOGIN_C: &str = "oauth:anthropic:c";
const TWO: &[(&str, &str)] = &[(LOGIN_A, ACCOUNT_A), (LOGIN_B, ACCOUNT_B)];
const THREE: &[(&str, &str)] = &[
    (LOGIN_A, ACCOUNT_A),
    (LOGIN_B, ACCOUNT_B),
    (LOGIN_C, ACCOUNT_C),
];

fn refresh_logins(harness: &Harness, logins: &[(&str, &str)]) {
    set_logins_at(harness, "subscription-logins", logins, crate::now_ms());
}

fn quota_source(harness: &Harness, present: bool) {
    harness.set_quota_cache_for_test(crate::QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(present)),
        last_error: Some(if present { "poll failed" } else { "no module" }.into()),
        ..Default::default()
    });
}

fn restore_weekly_reading(harness: &Harness, account: &str, fetched: u64, used: f64) {
    let (rows, completeness) = crate::account_quota::apply_provider_reply(
        &mut Default::default(),
        "test-source",
        &serde_json::to_vec(&json!({"result":[{
            "provider":"test-source","apiProvider":"anthropic","account":account,"source":"vault",
            "fetchedAt":crate::account_selection::rfc3339(fetched as i64),
            "usage":{"primary":{"usedPercent":used,"windowMinutes":10080,
                "resetsAt":crate::account_selection::rfc3339((fetched + 7 * DAY) as i64)}}
        }],"completeProviders":["test-source"]}))
        .unwrap(),
        fetched as i64,
    )
    .unwrap();
    harness
        .store()
        .put_account_quota_poll(&rows, &completeness)
        .unwrap();
    let mut restored = crate::account_quota::restore_account_state(harness.store());
    let mut live = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    restored.source = Arc::clone(&live.source);
    *live = restored;
}

fn spare_request(id: &str) -> Value {
    let mut request = admission(id, id);
    request["candidates"] = json!({"view_digest":"spare-only","accounts":[
        {"account_id":ACCOUNT_B,"credential_id":LOGIN_B}
    ]});
    request
}

async fn report_limit_at(
    broca: &Route,
    event: &str,
    id: &str,
    account: &str,
    at: u64,
    reset: u64,
    source: &str,
) {
    response(
        broca
            .call(
                "route.account_observe",
                &json!({
                    "kind":"account_limit_exhausted","event_id":event,"admission_id":id,
                    "served_account_id":account,"limit_window":"seven_day","observed_at_ms":at,
                    "resets_at_ms":reset,"resets_at_source":source
                }),
            )
            .await,
    );
}

async fn mark_spare_exhausted(harness: &Harness, broca: &Route) {
    let admitted = response(
        broca
            .call("route.account_for", &spare_request("old-spare"))
            .await,
    );
    assert_eq!(admitted["account"]["credential_id"], LOGIN_B);
    response(broca.call("route.account_observe", &json!({
        "kind":"admission_started","event_id":"old-spare-start","admission_id":"old-spare",
        "run_id":"old-spare-run"
    })).await);
    // Same refusal observed with a provider reset and with only a retry hint.
    for (event, source) in [("spare-limit", "header"), ("spare-retry", "retry_after")] {
        report_limit_at(
            broca,
            event,
            "old-spare",
            ACCOUNT_B,
            NOW,
            SPARE_RESET,
            source,
        )
        .await;
    }
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    let fences: Vec<Value> = rows
        .iter()
        .map(|row| serde_json::from_str(&row.evidence.fence_json).unwrap())
        .collect();
    assert_eq!(fences.len(), 1, "{fences:?}");
    assert_eq!(
        fences[0]["reset"],
        json!({"kind":"at","at_ms":SPARE_RESET}),
        "the retry-only repeat must not displace the provider reset: {fences:?}"
    );
}

async fn request_spare_without_running(broca: &Route, id: &str) {
    let admitted = response(broca.call("route.account_for", &spare_request(id)).await);
    assert_eq!(admitted["account"]["credential_id"], LOGIN_B);
    response(
        broca
            .call("route.account_release", &json!({"admission_id":id}))
            .await,
    );
}

#[tokio::test]
async fn continuation_reuses_an_expired_spare_after_unanswered_probes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture().await;
    quota_source(&harness, false);
    mark_spare_exhausted(&harness, &broca).await;
    {
        let _before_reset = crate::InjectedClock::set(SPARE_RESET - 3_600_000);
        refresh_logins(&harness, TWO);
        request_spare_without_running(&broca, "unanswered-before-reset").await;
    }
    {
        let _long_after_reset = crate::InjectedClock::set(LATER - 60_000);
        refresh_logins(&harness, TWO);
        request_spare_without_running(&broca, "unanswered-after-reset").await;
    }
    let _later = crate::InjectedClock::set(LATER);
    refresh_logins(&harness, TWO);
    let old = start_broca_run(&broca).await;
    let continued = response(broca.call("route.account_for", &json!({
        "mode":"continue","head_turn":true,"run_id":"broca-run","admission_id":"broca-admission",
        "conversation_key":CONVERSATION,"previous_decision_id":old["reason"]["decision_id"],
        "selection_id":"continue-to-expired-spare","exhausted":{"account":ACCOUNT_A,"credential_id":LOGIN_A,
            "limit_window":"seven_day","observed_at_ms":LATER,"resets_at_ms":FULL_RESET}
    })).await);
    assert_eq!(continued["kind"], "offer", "{continued}");
    assert_eq!(continued["credential_id"], LOGIN_B, "{continued}");
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "only the newly reported fence should remain: {rows:?}"
    );
    assert_eq!(rows[0].evidence.account_id, ACCOUNT_A);
}

#[tokio::test]
async fn a_leftover_reading_without_the_quota_source_is_missing() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture_with_logins(&[(LOGIN_A, ACCOUNT_A)]).await;
    restore_weekly_reading(&harness, ACCOUNT_A, NOW - 5 * DAY, 100.0);
    quota_source(&harness, true);
    let blocked = broca
        .call(
            "route.account_for",
            &admission("new-head", "source-failing"),
        )
        .await;
    assert_eq!(blocked.0, FrameType::Error, "{}", blocked.1);
    assert_eq!(blocked.1["code"], "account_quota_unknown", "{}", blocked.1);

    quota_source(&harness, false);
    let admitted = response(
        broca
            .call(
                "route.account_for",
                &admission("new-head", "source-removed"),
            )
            .await,
    );
    assert_eq!(admitted["account"]["credential_id"], LOGIN_A);
    let picked = decision(&harness, &admitted);
    assert_eq!(picked["outcome"]["reason"], "cold_scored", "{picked}");
    assert_eq!(
        picked["explanation"]["accounts"][0]["exclusions"],
        json!([{"reason":"quota_missing"}]),
        "{picked}"
    );
}

#[tokio::test]
async fn sticky_head_does_not_probe_its_full_login_when_a_spare_can_serve() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture_with_logins(THREE).await;
    quota_source(&harness, false);
    mark_spare_exhausted(&harness, &broca).await;
    {
        let _head_started = crate::InjectedClock::set(LATER - 3_600_000);
        refresh_logins(&harness, THREE);
        head_and_broca_run(&thalamus, &broca).await;
        report_limit_at(
            &broca,
            "full-limit",
            "broca-admission",
            ACCOUNT_A,
            LATER - 3_600_000,
            FULL_RESET,
            "header",
        )
        .await;
    }
    {
        let _long_after_reset = crate::InjectedClock::set(LATER - 60_000);
        refresh_logins(&harness, THREE);
        request_spare_without_running(&broca, "unanswered-spare").await;
    }
    restore_weekly_reading(&harness, ACCOUNT_C, LATER - 5 * DAY, 100.0);
    let _later = crate::InjectedClock::set(LATER);
    refresh_logins(&harness, THREE);
    let mut next = admission(CONVERSATION, "stuck-head");
    next["head_turn"] = json!(true);
    let admitted = response(thalamus.call("route.account_for", &next).await);
    let picked = decision(&harness, &admitted);
    assert!(
        matches!(
            admitted["account"]["credential_id"].as_str(),
            Some(LOGIN_B | LOGIN_C)
        ),
        "{picked}"
    );
    assert_eq!(picked["outcome"]["reason"], "cold_scored", "{picked}");
}

#[tokio::test]
async fn expired_spare_with_failing_quota_source_still_needs_a_probe_or_reading() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture().await;
    quota_source(&harness, true);
    mark_spare_exhausted(&harness, &broca).await;
    let _later = crate::InjectedClock::set(LATER);
    refresh_logins(&harness, TWO);
    request_spare_without_running(&broca, "unanswered-spare").await;
    let blocked = broca
        .call("route.account_for", &spare_request("no-reading-yet"))
        .await;
    assert_eq!(blocked.0, FrameType::Error, "{}", blocked.1);
    assert_eq!(blocked.1["code"], "account_pool_exhausted", "{}", blocked.1);

    restore_weekly_reading(&harness, ACCOUNT_B, LATER, 0.0);
    let admitted = response(
        broca
            .call("route.account_for", &spare_request("fresh-headroom"))
            .await,
    );
    let picked = decision(&harness, &admitted);
    assert_eq!(picked["outcome"]["reason"], "cold_scored", "{picked}");
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    assert!(
        rows.is_empty(),
        "the fresh reading heals the fence: {rows:?}"
    );
}

#[tokio::test]
async fn expired_reset_clears_only_its_matching_legacy_twin() {
    let _clock = crate::InjectedClock::set(NOW);
    let other_hint = SPARE_RESET + DAY;
    let legacy = cortexkit_test_support::ScratchDir::new("legacy-account-fence-twins");
    let path = legacy.join("store.db");
    let descriptor =
        striatum_store::dev_descriptor(crate::DEFAULT_MODULE_ID, path.to_string_lossy());
    drop(striatum_store::SqliteRouteStateStore::open_at_version_for_test(&descriptor, 95).unwrap());
    {
        // Routing now coalesces these reports. Load the rows into the
        // old schema while the store is closed, then lift them through the
        // registered migration rather than adding a live write path for tests.
        let conn = rusqlite::Connection::open(&path).unwrap();
        let pool = json!({"window_minutes":10080,"scope":{"kind":"every_model"},"name":null});
        for (id, reset, hint) in [
            (
                "legacy-dated",
                json!({"kind":"at","at_ms":SPARE_RESET}),
                None,
            ),
            ("legacy-twin", json!({"kind":"missing"}), Some(SPARE_RESET)),
            ("legacy-other", json!({"kind":"missing"}), Some(other_hint)),
        ] {
            let evidence = json!({"account_id":ACCOUNT_B,"pool":pool,"observed_at_ms":NOW,
                "reset":reset,"retry_hint_ms":hint,"source":"broca_account_limit",
                "limit_window":"seven_day"});
            conn.execute(
                "INSERT INTO account_fence (fence_id,provider,account_id,scope_json,fence_json,source,
                    observed_at,principal,admission_id,created_at,pool_key_json)
                 VALUES (?1,'anthropic',?2,?3,?4,'broca_account_limit',?5,'reserved:broca','old-spare',?5,?3)",
                rusqlite::params![id, ACCOUNT_B, pool.to_string(), evidence.to_string(), NOW as i64],
            ).unwrap();
        }
    }
    drop(striatum_store::SqliteRouteStateStore::open_at_version_for_test(&descriptor, 96).unwrap());
    // Production open rejects a populated pre-split history table. Version 96
    // copied the active fences into `block`, so remove only the legacy copies.
    let legacy_rows = rusqlite::Connection::open(&path)
        .unwrap()
        .execute("DELETE FROM account_fence", [])
        .unwrap();
    assert_eq!(legacy_rows, 3);
    drop(striatum_store::SqliteRouteStateStore::open(&descriptor).unwrap());
    let (harness, _, broca) =
        fixture_with_harness(Harness::from_template("legacy-fence-twins", &path), TWO).await;
    quota_source(&harness, false);
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    assert_eq!(
        rows.len(),
        3,
        "all three legacy fences must reach admission: {rows:?}"
    );

    let _later = crate::InjectedClock::set(LATER);
    refresh_logins(&harness, TWO);
    let admitted = response(
        broca
            .call("route.account_for", &spare_request("only-resetless-left"))
            .await,
    );
    let picked = decision(&harness, &admitted);
    assert_eq!(
        picked["outcome"]["reason"], "credential_fence_probe",
        "{picked}"
    );
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "the independent resetless fence must remain: {rows:?}"
    );
    assert_eq!(rows[0].evidence.fence_id, "legacy-other");
    let fence: Value = serde_json::from_str(&rows[0].evidence.fence_json).unwrap();
    assert_eq!(fence["reset"], json!({"kind":"missing"}), "{fence}");
    assert_eq!(fence["retry_hint_ms"], other_hint, "{fence}");
}
