use super::*;

// The fixture starts before block consolidation, but observation writes and
// cleanup use the current run evidence column and indexes.
fn install_retention_schema(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    block_storage::install_migration_function(conn)?;
    conn.execute_batch(block_storage::MIGRATION)?;
    conn.execute_batch(include_str!(
        "../../../../migrations/119_run_evidence_retention.sql"
    ))?;
    conn.execute_batch(include_str!(
        "../../../../migrations/120_run_only_billing_refusal.sql"
    ))
}

#[test]
fn retirement_prune_keeps_young_and_nonretirement_tombstones() {
    let rig = super::credential::native_rig("native-retirement-prune");
    let now = crate::now_ms();
    let day = 86_400_000;
    rig.store.account_command(crate::AccountCommandKind::Maintenance,move |tx|tx.pool_sql(move |conn| {
        for (key,at) in [("retention/old",now-31*day),("retention/young",now-29*day)] {
            conn.execute("INSERT INTO block(kind,origin_key,provider,model,evidence,evidence_at,quota,next_recheck_at,deadline,observed_at,cooldown_until)
                VALUES ('route',json_array(?1),'retention',?1,json_array(?2,NULL,?2),?2,0,?2,?2,?2,?2)",rusqlite::params![key,at])?;
            conn.execute("INSERT INTO retirement_tombstone SELECT kind,origin_key,evidence,evidence_at,?2 FROM block WHERE kind='route' AND origin_key=json_array(?1)",rusqlite::params![key,at])?;
        }
        conn.execute("INSERT INTO block(kind,origin_key,provider,model,evidence,evidence_at,quota,next_recheck_at,cleared_at,cleared_by,managed)
            VALUES ('route','[\"retention/kept\"]','retention','kept','kept',?1,0,?1,?1,'kept',1)",[now-40*day])?;
        Ok(())
    })).unwrap();
    let outside = rig.store.block_writes_outside_command();
    // The count includes both the retired block and its retirement archive row.
    assert_eq!(
        rig.store
            .prune_retired_fence_origins(now - 30 * day, 10)
            .unwrap(),
        2
    );
    assert_eq!(rig.store.block_writes_outside_command(), outside);
    assert_eq!(rig.published(), rig.fresh());
    rig.store.with_reader_for_test(|conn| {
        let keys=conn.prepare("SELECT origin_key FROM block ORDER BY origin_key")?.query_map([],|row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(keys,vec!["[\"retention/kept\"]","[\"retention/young\"]"]);
        assert_eq!(conn.query_row("SELECT count(*) FROM retirement_tombstone WHERE origin_key='[\"retention/old\"]'",[],|row|row.get::<_,i64>(0))?,0);
        assert_eq!(conn.query_row("SELECT count(*) FROM retirement_tombstone WHERE origin_key='[\"retention/young\"]'",[],|row|row.get::<_,i64>(0))?,1);
        Ok(())
    }).unwrap();
}

#[test]
fn cleared_fence_releases_its_observation_to_the_prune() {
    let rig = crate::block_state::tests::rig_before_block_migration("native-observation-retention");
    let now = crate::now_ms();
    rig.store.seed_block_parity_fixture_for_test(now);
    rig.store.with_writer_for_test(|conn| {
        conn.execute("UPDATE account_fence SET observation_id='protected-observation' WHERE fence_id='parity-fence'",[])?;
        install_retention_schema(conn)
    }).unwrap();
    rig.reload();
    let fence = rig
        .published()
        .active_fences("cpu-provider-0")
        .into_iter()
        .find(|row| row.fence_id == "parity-fence")
        .unwrap();
    assert_eq!(
        fence.observation_id.as_deref(),
        Some("protected-observation")
    );
    rig.store
        .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            for id in ["protected-observation", "unreferenced-observation"] {
                tx.insert_observation(&crate::AccountObservationRow {
                    observation_id: id.into(),
                    principal: "principal".into(),
                    runner: "runner".into(),
                    event_id: id.into(),
                    kind: "account_limit_exhausted".into(),
                    admission_id: None,
                    bound: false,
                    observation_json: "{}".into(),
                    effects_json: "[]".into(),
                    received_at: now - 40 * 86_400_000,
                })?;
            }
            tx.clear_held_fence(&fence, now, "recovered")
        })
        .unwrap();
    assert!(rig.published().account_fence("parity-fence").is_none());
    assert_eq!(
        rig.store
            .prune_account_observations(now - 1000, 10)
            .unwrap(),
        2
    );
    assert_eq!(rig.published(), rig.fresh());
    rig.store.with_reader_for_test(|conn| {
        // The cleared fence's kept block row guards replay; its observation
        // ages out like any other.
        assert_eq!(conn.query_row("SELECT count(*) FROM account_observation WHERE observation_id='protected-observation'",[],|row|row.get::<_,i64>(0))?,0);
        assert_eq!(conn.query_row("SELECT count(*) FROM account_observation WHERE observation_id='unreferenced-observation'",[],|row|row.get::<_,i64>(0))?,0);
        assert_eq!(conn.query_row("SELECT source_present,cleared_at IS NOT NULL FROM block WHERE kind='account' AND origin_key='[\"parity-fence\"]'",[],|row|Ok((row.get::<_,bool>(0)?,row.get::<_,bool>(1)?)))?,(false,true));
        Ok(())
    }).unwrap();
}

/// A held account fence keeps the observation it names. A healed fence keeps
/// only its block row, which guards replay, so its observation ages out with
/// the rest of the log.
#[test]
fn only_a_held_fence_keeps_its_observation_through_the_prune() {
    let rig = crate::block_state::tests::rig_before_block_migration("native-observation-held");
    let now = crate::now_ms();
    let day = 86_400_000;
    rig.store.seed_block_parity_fixture_for_test(now);
    rig.store.with_writer_for_test(|conn| {
        conn.execute("UPDATE account_fence SET observation_id='held-observation' WHERE fence_id='parity-fence'",[])?;
        install_retention_schema(conn)
    }).unwrap();
    rig.reload();
    assert!(rig.published().account_fence("parity-fence").is_some());
    rig.store
        .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.pool_sql(move |conn| {
                conn.execute(
                    "INSERT INTO block(kind,origin_key,provider,account_id,observation_id,evidence,
                       evidence_at,quota,next_recheck_at,cleared_at,cleared_by,source_present)
                     VALUES ('account','[\"healed-fence\"]','cpu-provider-0','healed-account',
                       'healed-observation','healed',?1,1,?1,?1,'kept',0)",
                    [now - 40 * day],
                )?;
                Ok(())
            })?;
            for id in ["held-observation", "healed-observation"] {
                tx.insert_observation(&crate::AccountObservationRow {
                    observation_id: id.into(),
                    principal: "principal".into(),
                    runner: "runner".into(),
                    event_id: id.into(),
                    kind: "account_limit_exhausted".into(),
                    admission_id: None,
                    bound: true,
                    observation_json: "{}".into(),
                    effects_json: "[]".into(),
                    received_at: now - 40 * day,
                })?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rig.store
            .prune_account_observations(now - 1000, 10)
            .unwrap(),
        1
    );
    assert_eq!(rig.published(), rig.fresh());
    rig.store
        .with_reader_for_test(|conn| {
            let kept = conn
                .prepare("SELECT observation_id FROM account_observation ORDER BY observation_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(kept, ["held-observation"]);
            Ok(())
        })
        .unwrap();
}
