use super::*;

const OLD_ACCOUNT: &str = "legacy-person";
const CARRIED_ACCOUNT: &str = "legacy-person:current-org";
const FENCE: &str = "carried-weekly";
const LOGINS: &[(&str, &str)] = &[(LOGIN_A, CARRIED_ACCOUNT)];
const RECHECK: u64 = NOW + 15 * 60_000;

async fn carried_weekly_block() -> (Arc<Harness>, Route) {
    let legacy = cortexkit_test_support::ScratchDir::new("carried-weekly-block");
    let path = legacy.join("store.db");
    let descriptor =
        striatum_store::dev_descriptor(crate::DEFAULT_MODULE_ID, path.to_string_lossy());
    drop(
        striatum_store::SqliteRouteStateStore::open_at_version_for_test(&descriptor, 105).unwrap(),
    );
    {
        // Account carry preserves the refusal for the existing probe clock and
        // changes the projection that the allocator uses to route requests.
        let conn = rusqlite::Connection::open(&path).unwrap();
        let pool = striatum_core::accounts::PoolKey {
            window_minutes: Some(10080),
            scope: striatum_core::accounts::PoolScope::EveryModel,
            name: None,
        };
        let pool = serde_json::to_string(&pool).unwrap();
        let raw = json!({"account_id":OLD_ACCOUNT,"observed_at_ms":NOW,
            "pool":serde_json::from_str::<Value>(&pool).unwrap(),
            "reset":{"kind":"at","at_ms":SPARE_RESET},"retry_hint_ms":null,
            "source":"broca_account_limit"});
        let mut projection = raw.clone();
        projection["account_id"] = json!(CARRIED_ACCOUNT);
        let metadata = json!({"scope_json":pool,"fence_json":projection.to_string(),
            "source":"broca_account_limit","principal":"reserved:broca","admission_id":"old-run"});
        conn.execute(
            "INSERT INTO block (kind,origin_key,provider,account_id,pool_key_json,recovery_set_json,
                evidence,evidence_at,quota,reset_at,next_recheck_at,managed,
                observed_at,created_at,source_metadata_json)
             VALUES ('account',json_array(?1),'anthropic',?2,?3,'[]',?4,?5,1,?6,?7,1,?5,?5,?8)",
            rusqlite::params![FENCE, CARRIED_ACCOUNT, pool, raw.to_string(), NOW as i64,
                SPARE_RESET as i64, RECHECK as i64, metadata.to_string()],
        )
        .unwrap();
    }
    let (harness, _, broca) =
        fixture_with_harness(Harness::from_template("carried-weekly", &path), LOGINS).await;
    let rows = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].evidence.account_id, CARRIED_ACCOUNT);
    let projection: Value = serde_json::from_str(&rows[0].evidence.fence_json).unwrap();
    assert_eq!(projection["account_id"], CARRIED_ACCOUNT);
    (harness, broca)
}

fn assert_cleared(harness: &Harness, reason: &str, proofs: u32) {
    let conn = rusqlite::Connection::open_with_flags(
        harness.store_path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let row: (bool, Option<String>, String, u32) = conn
        .query_row(
            "SELECT source_present,cleared_reason,json_extract(evidence,'$.account_id'),
                (SELECT count(*) FROM success_proof WHERE fence_id=?1 AND evidence_at=block.evidence_at)
             FROM block WHERE kind='account' AND origin_key=json_array(?1)",
            [FENCE],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        row,
        (
            false,
            Some(reason.to_owned()),
            OLD_ACCOUNT.to_owned(),
            proofs
        )
    );
}

async fn observe_probe_success(harness: &Harness, broca: &Route, finish_first: bool) {
    let _clock = crate::InjectedClock::set(RECHECK + 1);
    refresh_logins(harness, LOGINS);
    let admitted = response(
        broca
            .call("route.account_for", &admission("probe-chat", "probe"))
            .await,
    );
    assert_eq!(admitted["account"]["account_id"], CARRIED_ACCOUNT);
    assert_eq!(admitted["reason"]["code"], "credential_fence_probe");
    response(
        broca
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
        "event_id":"probe-start","admission_id":"probe","run_id":"probe-run"}),
            )
            .await,
    );
    let _next_recheck = if finish_first {
        response(
            broca
                .call(
                    "route.account_observe",
                    &json!({"kind":"run_finished",
            "event_id":"probe-finished","admission_id":"probe","run_id":"probe-run"}),
                )
                .await,
        );
        // A later probe owns the next claim. The first run's late served fact
        // is still useful as ordinary serving proof, not as that probe's result.
        let clock = crate::InjectedClock::set(RECHECK + (RECHECK - NOW) + 2);
        refresh_logins(harness, LOGINS);
        let next = response(
            broca
                .call(
                    "route.account_for",
                    &admission("next-probe-chat", "next-probe"),
                )
                .await,
        );
        assert_eq!(next["reason"]["code"], "credential_fence_probe");
        Some(clock)
    } else {
        None
    };
    let fact = json!({"op":"route.account_observe","params":{"kind":"attempt",
        "event_id":"probe-served","admission_id":"probe","run_id":"probe-run",
        "served_account_id":CARRIED_ACCOUNT,"credential_id":LOGIN_A,"attempt_outcome":{"status":"served"}}});
    let applied = harness
        .fact_handler()
        .dispatch("broca", &serde_json::to_vec(&fact).unwrap())
        .await;
    assert_eq!(applied, Ok(false), "the served fact must apply, not retry");
}

#[tokio::test]
async fn probe_success_clears_a_carried_pool_block() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, broca) = carried_weekly_block().await;
    quota_source(&harness, true);
    observe_probe_success(&harness, &broca, false).await;
    assert_cleared(&harness, "probe_succeeded", 0);
}

#[tokio::test]
async fn late_served_fact_clears_a_carried_pool_block() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, broca) = carried_weekly_block().await;
    quota_source(&harness, true);
    observe_probe_success(&harness, &broca, true).await;
    assert_cleared(&harness, "run_succeeded", 1);
}

#[tokio::test]
async fn fresh_reading_clears_a_carried_pool_block() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, broca) = carried_weekly_block().await;
    quota_source(&harness, true);

    let _later = crate::InjectedClock::set(NOW + 60_000);
    restore_weekly_reading(&harness, CARRIED_ACCOUNT, crate::now_ms(), 0.0);
    response(
        broca
            .call(
                "route.account_for",
                &admission("fresh-quota", "fresh-quota"),
            )
            .await,
    );
    assert_cleared(&harness, "fresh_headroom", 0);
}

#[tokio::test]
async fn elapsed_provider_reset_retires_a_carried_pool_block_without_quota_source() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, broca) = carried_weekly_block().await;
    quota_source(&harness, false);

    let _later = crate::InjectedClock::set(LATER);
    refresh_logins(&harness, LOGINS);
    response(
        broca
            .call("route.account_for", &admission("past-reset", "past-reset"))
            .await,
    );
    assert_cleared(&harness, "reset_passed", 0);
}
