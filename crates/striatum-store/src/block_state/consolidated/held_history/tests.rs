use super::*;
use crate::block_storage::keyed_updates;

fn fixture(
    label: &str,
) -> (
    cortexkit_test_support::ScratchDir,
    crate::SqliteRouteStateStore,
    i64,
) {
    let scratch = cortexkit_test_support::ScratchDir::new(label);
    let now = crate::now_ms();
    let store =
        crate::legacy_fixture_inputs::migrated_parity_store(&scratch.path().join("state.db"), now);
    (scratch, store, now)
}

/// The parity fixture after every registered migration. The provider check
/// reads route identity columns that the version 96 fixture lacks.
fn latest_fixture(label: &str) -> (crate::block_state::tests::Rig, i64) {
    let now = crate::now_ms();
    let rig = crate::block_state::tests::rig_before_block_migration(label);
    rig.store.seed_block_parity_fixture_for_test(now);
    rig.store.assert_block_parity_fixture_coverage_for_test(now);
    let effective = |rig: &crate::block_state::tests::Rig| {
        let mut rows = rig.store.effective_blocks_oracle_for_test(now).unwrap();
        for row in &mut rows {
            row.cleared_models.sort();
        }
        rows.sort_by(|a, b| (&a.kind, &a.origin_key).cmp(&(&b.kind, &b.origin_key)));
        rows
    };
    let expected = effective(&rig);
    let rig = crate::block_state::tests::upgrade_sync_rig(rig, label);
    assert_eq!(
        effective(&rig),
        expected,
        "version 96 keeps the legacy effective rows"
    );
    let kinds = rig
        .store
        .with_reader_for_test(|conn| {
            conn.prepare("SELECT DISTINCT kind FROM block")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()
        })
        .unwrap();
    assert_eq!(
        kinds,
        striatum_core::blocks::SOURCE_KINDS
            .into_iter()
            .map(str::to_string)
            .collect()
    );
    (upgraded_active_copy(&rig, label), now)
}

fn columns(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare("PRAGMA table_xinfo(block)")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, i64>(6)?))
        })?
        .filter_map(|row| match row {
            Ok((name, 0)) => Some(Ok(name)),
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        })
        .collect()
}

fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let values = vec![rusqlite::types::Value::Text("plan-key".into()); statement.parameter_count()];
    statement
        .query_map(rusqlite::params_from_iter(values), |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn keyed_plan(conn: &Connection, sql: &str, index: &str) {
    let steps = plan(conn, sql);
    let key = match index {
        "block_held_owner" => "claim_owner=?",
        "block_held_credential" => "credential_id=?",
        "block_held_provider" => "provider=?",
        _ => panic!("unreviewed keyed plan index {index}"),
    };
    assert!(
        steps.iter().any(|step| step.contains("SEARCH block")
            && step.contains(index)
            && step.contains(key)),
        "writer must seek its held-row key through {index}: {steps:?}; SQL={sql}"
    );
    assert!(
        steps.iter().all(|step| !step.contains("SCAN block")),
        "writer must not scan block history: {steps:?}"
    );
}

fn seed_account_history(conn: &Connection, now: i64) -> rusqlite::Result<()> {
    let names = columns(conn)?;
    let values = names
        .iter()
        .map(|name| match name.as_str() {
            "origin_key" => "json_array('history-'||seq.n)".into(),
            "source_present" | "managed" | "claim_generation" => "0".into(),
            "claim_owner" | "last_claimed_at" => "NULL".into(),
            "cleared_by" => "'kept'".into(),
            "cleared_at" => "?1".into(),
            _ => format!("t.\"{name}\""),
        })
        .collect::<Vec<String>>();
    conn.execute(&format!("INSERT INTO block({}) WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<10000)
        SELECT {} FROM block t CROSS JOIN seq WHERE t.kind='account' AND t.origin_key=json_array('parity-fence')",names.join(","),values.join(",")),[now-31*86400000])?;
    Ok(())
}

#[test]
fn owner_rebinds_and_credential_updates_seek_held_partial_indexes() {
    let (_scratch, store, _now) = fixture("held-writer-plans");
    store
        .with_reader_for_test(|conn| {
            for sql in [
                keyed_updates::rebind_claim_owner_sql(),
                keyed_updates::bind_claim_owner_sql(),
            ] {
                keyed_plan(conn, &sql, "block_held_owner");
            }
            for sql in [
                keyed_updates::clear_matching_credential_sql(),
                keyed_updates::adopt_credential_fingerprint_sql(),
            ] {
                keyed_plan(conn, &sql, "block_held_credential");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn provider_verification_and_reload_do_not_visit_ten_thousand_cleared_accounts() {
    let (_scratch, store, now) = fixture("held-provider-history");
    store
        .with_writer_for_test(|conn| {
            seed_account_history(conn, now)?;
            copy_residue(
                conn,
                "observation",
                &serde_json::json!(["cpu-provider-0", "history-removed-observation"]).to_string(),
                Some("removed"),
                Some(now - 1),
                false,
                true,
            )
        })
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            let state = BlockState::load(conn)?;
            let sql = provider_check_sql(0, "provider");
            let keys = conn
                .prepare(&sql)?
                .query_map(["cpu-provider-0"], |row| row.get::<_, String>("origin_key"))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                keys.iter().all(|key| !key.contains("history-")),
                "the SQL read must exclude history before Rust decoding"
            );
            assert_eq!(
                keys.len(),
                state.tables[0]
                    .scoped(&provider_scope("cpu-provider-0"))
                    .count()
            );
            keyed_plan(conn, &sql, "block_held_provider");
            keyed_plan(conn, &principal_clock_check_sql(), "block_held_provider");
            let load = load_select(0);
            let loaded = conn
                .prepare(&load)?
                .query_map([], |row| row.get::<_, String>("origin_key"))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                loaded.iter().all(|key| !key.contains("history-")),
                "startup and full reconciliation must not decode cleared history either"
            );
            assert_eq!(loaded.len(), state.tables[0].rows.len);
            Ok(())
        })
        .unwrap();
}

#[test]
fn periodic_fingerprint_scans_only_the_held_index_not_permanent_account_history() {
    let (_scratch, store, now) = fixture("held-fingerprint-history");
    store
        .with_writer_for_test(|conn| seed_account_history(conn, now))
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            let sql = crate::block_state::fingerprint_sql(0, "block");
            let steps = plan(conn, &sql);
            assert!(
                steps.iter().any(|step| step.contains("USING")
                    && ["block_held_provider", "block_held_credential"]
                        .iter()
                        .any(|index| step.contains(index))),
                "the aggregate may scan held entries, never permanent history: {steps:?}"
            );
            let actual = conn.query_row(&sql, [], |row| {
                Ok((
                    row.get::<_, i64>(0)? as usize,
                    row.get::<_, Option<i64>>(1)?,
                ))
            })?;
            let expected = BlockState::load(conn)?.fingerprints()[0];
            assert_eq!(actual, expected);
            assert!(
                actual.0 < 100,
                "ten thousand discarded records cannot grow the periodic active-row scan"
            );
            Ok(())
        })
        .unwrap();
}

fn copy_residue(
    conn: &Connection,
    kind: &str,
    key: &str,
    by: Option<&str>,
    at: Option<i64>,
    present: bool,
    managed: bool,
) -> rusqlite::Result<()> {
    let names = columns(conn)?;
    let values = names
        .iter()
        .map(|name| match name.as_str() {
            "origin_key" => "?1".into(),
            "source_present" => "?2".into(),
            "cleared_by" => "?3".into(),
            "cleared_at" => "?4".into(),
            "managed" => "?5".into(),
            "claim_owner" | "last_claimed_at" => "NULL".into(),
            "claim_generation" => "0".into(),
            "provider" if matches!(kind, "credential" | "observation") => {
                "json_extract(?1,'$[0]')".into()
            }
            "credential_id" if kind == "credential" => "json_extract(?1,'$[1]')".into(),
            "account_id" if kind == "observation" => "json_extract(?1,'$[1]')".into(),
            _ => format!("t.\"{name}\""),
        })
        .collect::<Vec<String>>();
    let inserted=conn.execute(&format!("INSERT INTO block({}) SELECT {} FROM block t WHERE t.kind=?6 AND t.source_present=1 ORDER BY t.rowid LIMIT 1",
        names.join(","),values.join(",")),rusqlite::params![key,i64::from(present),by,at,i64::from(managed),kind])?;
    assert_eq!(
        inserted, 1,
        "each residue has a real decoded source template"
    );
    Ok(())
}

#[test]
fn inactive_residue_retention_is_bounded_without_losing_account_replay_barriers() {
    let (_scratch, store, now) = fixture("held-history-retention");
    let before = now - 30 * 86400000;
    let account_kept = serde_json::json!(["retention-account-kept"]).to_string();
    let account_retired = serde_json::json!(["retention-account-retired"]).to_string();
    let credential = |name: &str| serde_json::json!(["cpu-provider-0", name]).to_string();
    let removed = credential("retention-old-removed");
    let kept = credential("retention-old-kept");
    let young = credential("retention-young");
    let boundary = credential("retention-boundary");
    let held = credential("retention-held-source");
    let sparse = serde_json::json!(["cpu-provider-0", "retention-sparse-observation"]).to_string();
    let kept_sparse =
        serde_json::json!(["cpu-provider-0", "retention-kept-observation"]).to_string();
    let removed_observation =
        serde_json::json!(["cpu-provider-0", "retention-removed-observation"]).to_string();
    store
        .with_writer_for_test(|conn| {
            copy_residue(
                conn,
                "account",
                &account_kept,
                Some("kept"),
                Some(before - 1),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "account",
                &account_retired,
                Some("retired"),
                Some(before - 1),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "credential",
                &removed,
                Some("removed"),
                Some(before - 1),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "credential",
                &kept,
                Some("kept"),
                Some(before - 1),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "credential",
                &young,
                Some("removed"),
                Some(before + 1),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "credential",
                &boundary,
                Some("removed"),
                Some(before),
                false,
                false,
            )?;
            copy_residue(
                conn,
                "credential",
                &held,
                Some("kept"),
                Some(before - 1),
                true,
                true,
            )?;
            copy_residue(conn, "observation", &sparse, None, None, false, true)?;
            copy_residue(
                conn,
                "observation",
                &kept_sparse,
                Some("kept"),
                Some(before - 1),
                false,
                true,
            )?;
            copy_residue(
                conn,
                "observation",
                &removed_observation,
                Some("removed"),
                Some(before - 1),
                false,
                false,
            )?;
            Ok(())
        })
        .unwrap();
    for _ in 0..5 {
        let count = || {
            store
                .with_reader_for_test(|conn| {
                    conn.query_row("SELECT count(*) FROM block", [], |row| row.get::<_, i64>(0))
                })
                .unwrap()
        };
        let prior = count();
        store.prune_retired_fence_origins(before, 1).unwrap();
        assert!(
            prior - count() <= 2,
            "each of the retired and absent-source relations has its own short batch limit"
        );
    }
    store
        .with_reader_for_test(|conn| {
            for key in [&removed, &kept, &removed_observation] {
                assert_eq!(
                    conn.query_row(
                        "SELECT count(*) FROM block WHERE origin_key=?1",
                        [key],
                        |r| r.get::<_, i64>(0)
                    )?,
                    0,
                    "old non-held residue is collected: {key}"
                );
            }
            for key in [
                &account_kept,
                &account_retired,
                &young,
                &boundary,
                &held,
                &sparse,
                &kept_sparse,
            ] {
                assert_eq!(
                    conn.query_row(
                        "SELECT count(*) FROM block WHERE origin_key=?1",
                        [key],
                        |r| r.get::<_, i64>(0)
                    )?,
                    1,
                    "permanent ids, cutoff boundary and held records survive: {key}"
                );
            }
            Ok(())
        })
        .unwrap();
    let template = store
        .account_read(|tx| Ok(tx.load_block_state()?.active_fences("cpu-provider-0")[0].clone()))
        .unwrap();
    for id in ["retention-account-kept", "retention-account-retired"] {
        let mut replay = template.clone();
        replay.fence_id = id.into();
        replay.cleared_at = None;
        replay.cleared_reason = None;
        let error = store
            .account_transaction(|tx| tx.insert_fence(&replay))
            .unwrap_err();
        assert!(
            error.to_string().contains("UNIQUE constraint failed"),
            "main rejects a duplicate fence id rather than resurrecting it: {error}"
        );
        store.with_reader_for_test(|conn| {
            assert_eq!(conn.query_row("SELECT source_present FROM block WHERE kind='account' AND origin_key=json_array(?1)",[id],|r|r.get::<_,i64>(0))?,0,"a cleared permanent fence id cannot be replayed after retention");
            Ok(())
        }).unwrap();
    }
}

#[test]
fn residue_and_retirement_batches_seek_only_their_age_indexes() {
    let (_scratch, store, _now) = fixture("held-retention-plans");
    store
        .with_reader_for_test(|conn| {
            for (sql, index) in [
                (
                    keyed_updates::inactive_block_prune_sql(),
                    "block_absent_time",
                ),
                (
                    keyed_updates::retired_block_prune_sql(),
                    "block_retired_time",
                ),
            ] {
                let steps = plan(conn, &sql);
                assert!(
                    steps
                        .iter()
                        .any(|step| step.contains("SEARCH block") && step.contains(index)),
                    "short retention batches must seek eligible ages: {steps:?}"
                );
                assert!(
                    steps.iter().all(|step| !step.contains("SCAN block")),
                    "retention must not walk permanent account ids: {steps:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn source_order_allocation_uses_covering_max_seeks_even_with_account_history() {
    let (_scratch, store, now) = fixture("held-source-order-plan");
    store
        .with_writer_for_test(|conn| seed_account_history(conn, now))
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            let steps = plan(conn, crate::block_storage::NEXT_SOURCE_ORDER);
            assert!(
                steps.iter().any(|step| step.contains("SEARCH block")
                    && step.contains("COVERING INDEX block_source_order")),
                "the existing monotonic allocator must seek each kind's indexed maximum: {steps:?}"
            );
            assert!(steps.iter().filter(|step|step.contains("SEARCH block")).all(|step|step.contains("COVERING INDEX block_source_order") && step.contains("kind=?")),"every allocator branch must keep its kind key: {steps:?}");
            assert!(steps.iter().all(|step|!step.contains("SCAN block")),"preserving a global source-order maximum must not walk historical records: {steps:?}");
            Ok(())
        })
        .unwrap();
}

fn provider_check_vm_steps(conn: &mut Connection, provider: &str) -> rusqlite::Result<usize> {
    let state = BlockState::load(conn)?;
    let steps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = steps.clone();
    conn.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            false
        }),
    )?;
    let result = state.check_provider_rows(conn, provider);
    conn.progress_handler(0, None::<fn() -> bool>)?;
    result?;
    Ok(steps.load(std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn full_provider_check_does_not_materialize_permanent_history_with_zero_or_one_success_proof() {
    let (rig, now) = latest_fixture("whole-provider-history-check");
    let store = &rig.store;
    let path = store
        .with_reader_for_test(|conn| Ok(conn.path().unwrap().to_owned()))
        .unwrap();
    let mut reader =
        Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let proof = store
        .with_writer_for_test(|conn| {
            let proof = conn.query_row(
                "SELECT fence_id,pool_key_json,evidence_at,healed_at FROM success_proof LIMIT 1",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )?;
            conn.execute("DELETE FROM success_proof", [])?;
            Ok(proof)
        })
        .unwrap();
    let before = provider_check_vm_steps(&mut reader, "cpu-provider-0").unwrap();
    store
        .with_writer_for_test(|conn| seed_account_history(conn, now))
        .unwrap();
    for restore in [false, true] {
        if restore {
            store
                .with_writer_for_test(|conn| {
                    conn.execute(
                        "INSERT INTO success_proof VALUES (?1,?2,?3,?4)",
                        rusqlite::params![proof.0, proof.1, proof.2, proof.3],
                    )
                })
                .unwrap();
        }
        let after = provider_check_vm_steps(&mut reader, "cpu-provider-0").unwrap();
        eprintln!("full provider check baseline_vm_steps={before} history10000_vm_steps={after} success_proof={}",usize::from(restore));
        assert!(after<before+1000,"every SQL statement in the real provider check must stay independent of permanent history, including empty proof sets: before={before}, after={after}, proof={restore}");
    }
    store
        .with_reader_for_test(|conn| {
            keyed_plan(conn, &success_provider_check_sql(), "block_held_provider");
            Ok(())
        })
        .unwrap();
}

#[test]
fn operator_route_clear_seeks_only_held_provider_rows_not_permanent_account_history() {
    let (_scratch, store, now) = fixture("operator-history-plan");
    store
        .with_writer_for_test(|conn| seed_account_history(conn, now))
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            keyed_plan(
                conn,
                &keyed_updates::operator_account_routes_sql(),
                "block_held_provider",
            );
            Ok(())
        })
        .unwrap();
}

fn statement_steps(conn: &Connection, sql: &str) -> rusqlite::Result<(usize, i32)> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query([])?;
    let mut count = 0;
    while rows.next()?.is_some() {
        count += 1;
    }
    drop(rows);
    Ok((
        count,
        statement.get_status(rusqlite::StatementStatus::VmStep),
    ))
}

#[test]
fn diagnostic_account_query_visits_only_held_accounts_after_history_growth() {
    let (_scratch, store, now) = fixture("diagnostic-account-history-plan");
    let sql = crate::diagnostics::account_blocks_sql();
    let before = store
        .with_reader_for_test(|conn| statement_steps(conn, &sql))
        .unwrap();
    store
        .with_writer_for_test(|conn| seed_account_history(conn, now))
        .unwrap();
    let after = store
        .with_reader_for_test(|conn| statement_steps(conn, &sql))
        .unwrap();
    eprintln!(
        "diagnostic account query baseline_vm_steps={} history10000_vm_steps={}",
        before.1, after.1
    );
    assert_eq!(after.0, before.0);
    assert!(after.1<before.1+1000,"diagnostic routing state must not walk permanently cleared ids: before={before:?},after={after:?}");
    store
        .with_reader_for_test(|conn| {
            let steps = plan(conn, &sql);
            assert!(
                steps
                    .iter()
                    .any(|step| step.contains("SEARCH block")
                        && step.contains("block_held_identity")),
                "active account diagnosis must search the held-kind index: {steps:?}"
            );
            Ok(())
        })
        .unwrap();
}

fn credential_check_vm_steps(conn: &mut Connection, key: &str) -> rusqlite::Result<usize> {
    let state = BlockState::load(conn)?;
    let steps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = steps.clone();
    conn.progress_handler(
        1,
        Some(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            false
        }),
    )?;
    let result = state.check_source(conn, "credential", key, "cpu-provider-0");
    conn.progress_handler(0, None::<fn() -> bool>)?;
    result?;
    Ok(steps.load(std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn credential_quota_prefix_check_does_not_walk_its_own_permanent_history() {
    let (scratch, store, now) = fixture("credential-prefix-history-plan");
    let mut reader = Connection::open_with_flags(
        scratch.join("state.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let key = serde_json::json!(["cpu-provider-0", "oauth:cpu-0"]).to_string();
    let before = credential_check_vm_steps(&mut reader, &key).unwrap();
    store.with_writer_for_test(|conn| {
        seed_account_history(conn,now)?;
        let prefix=format!("credential-quota:{key}:");
        conn.execute("UPDATE block SET origin_key=json_array(?1||json_extract(origin_key,'$[0]')) WHERE kind='account' AND source_present=0 AND cleared_by='kept' AND json_extract(origin_key,'$[0]') LIKE 'history-%'",[prefix])?;
        Ok(())
    }).unwrap();
    let after = credential_check_vm_steps(&mut reader, &key).unwrap();
    eprintln!(
        "credential prefix whole check baseline_vm_steps={before} history10000_vm_steps={after}"
    );
    assert!(after<before+1000,"a credential's own cleared quota ids are permanent history too: before={before},after={after}");
    store
        .with_reader_for_test(|conn| {
            let steps = plan(conn, &credential_quota_check_sql());
            assert!(
                steps.iter().any(|step| step.contains("SEARCH block")
                    && step.contains("block_held_identity")
                    && step.contains("origin_key>?")
                    && step.contains("origin_key<?")),
                "the credential prefix must keep both bounds on a held-row range seek: {steps:?}"
            );
            Ok(())
        })
        .unwrap();
}
