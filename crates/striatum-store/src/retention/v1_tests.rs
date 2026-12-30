use super::{Replay, SqliteRouteStateStore};
use rusqlite::{params, types::Value, Connection};
use std::{collections::BTreeMap, path::Path};

const FIXTURE: &str = "
    WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<42)
    INSERT INTO routing_v1_decision
      (decision_id,principal,consumer,provider,model,runner_module,created_at_ms,expires_at_ms)
      SELECT 'd'||i,'owner','consumer','provider','model','runner',
             i, i+CASE WHEN i%7=0 THEN 20 ELSE 1 END FROM n;
    INSERT INTO routing_v1_report
      SELECT decision_id,'report','{}','{}',created_at_ms FROM routing_v1_decision;
    INSERT INTO routing_v1_report VALUES ('orphan','report','{}','{}',1),
      (NULL,'report','{}','{}',2);
    INSERT INTO routing_v1_report_delivery
      SELECT decision_id,'outcome','report','{}','{}',created_at_ms FROM routing_v1_decision;
    INSERT INTO account_pin VALUES
      ('pin','owner','conv','provider',1,'model','account','credential','run_frozen',NULL,'dec',1);
    INSERT INTO account_admission (principal,admission_id,request_fingerprint,request_mode,
        decision_id,conversation_hash,provider,model,account_id,credential_id,pin_id,
        pin_generation,state,charged,request_bytes,request_bytes_estimated,committed_at,
        admission_valid_until,lease_valid_until,reply_json,model_decision_id,last_observed_at)
      VALUES ('owner','live','req','admit','dec','conv','provider','model','account','credential',
          'pin',1,'started',0,0,0,1,2,3,'{}','d2',100);
    INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,
        admission_id,previous_decision_id,decision_id,valid_until_ms)
      VALUES ('owner','continue','{}','{}','run','live','d3','d4',12);
    INSERT INTO routing_v1_admission
      SELECT 'owner',decision_id,'{}','{}',created_at_ms FROM routing_v1_decision;
    INSERT INTO routing_v1_admission VALUES ('owner','live','{}','{}',0),
      ('owner','alias','{\"decision_id\":\"d2\"}','{}',-1), ('owner','invalid','{','{}',-2);";

// The original pass finds eligible rows and deletes them on the same writer
// connection. Keep its predicates independent of the reader-plan implementation.
fn original_replay_pass(db: &mut Connection, before: i64, limit: i64) -> rusqlite::Result<()> {
    let tx = crate::write_transaction(db)?;
    let decisions = {
        let mut stmt = tx.prepare(
            "SELECT decision_id FROM routing_v1_decision INDEXED BY routing_v1_decision_by_created
             WHERE created_at_ms < ?1 AND expires_at_ms < ?1
               AND NOT EXISTS (SELECT 1 FROM account_admission a
                 WHERE a.model_decision_id = routing_v1_decision.decision_id AND a.state IN ('reserved','started'))
               AND NOT EXISTS (SELECT 1 FROM account_continue c WHERE c.decision_id = routing_v1_decision.decision_id)
               AND NOT EXISTS (SELECT 1 FROM account_continue c WHERE c.previous_decision_id = routing_v1_decision.decision_id)
             ORDER BY created_at_ms LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![before, limit], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    for id in decisions {
        for table in [
            "routing_v1_report_delivery",
            "routing_v1_report",
            "routing_v1_decision",
        ] {
            tx.execute(&format!("DELETE FROM {table} WHERE decision_id=?1"), [&id])?;
        }
    }
    for table in ["routing_v1_report", "routing_v1_report_delivery"] {
        tx.execute(
            &format!(
                "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table}
              INDEXED BY {table}_by_created WHERE created_at_ms<?1 AND NOT EXISTS (
                SELECT 1 FROM routing_v1_decision d WHERE d.decision_id={table}.decision_id)
              ORDER BY created_at_ms LIMIT ?2)"
            ),
            params![before, limit],
        )?;
    }
    tx.execute(
        "DELETE FROM routing_v1_admission WHERE rowid IN (
           SELECT v.rowid FROM routing_v1_admission v INDEXED BY routing_v1_admission_by_created
           WHERE v.created_at_ms<?1 AND NOT EXISTS (SELECT 1 FROM account_admission a
               WHERE a.principal=v.principal AND a.admission_id=v.admission_id AND a.state IN ('reserved','started'))
             AND NOT EXISTS (SELECT 1 FROM account_admission a
               WHERE a.model_decision_id=CASE WHEN json_valid(v.body_json) THEN json_extract(v.body_json,'$.decision_id') END
                 AND a.state IN ('reserved','started')) ORDER BY v.created_at_ms LIMIT ?2)",
        params![before, limit],
    )?;
    tx.commit()
}

fn snapshot(db: &Connection) -> rusqlite::Result<BTreeMap<String, Vec<Vec<Value>>>> {
    let mut list = db.prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?;
    let tables = list.query_map([], |row| row.get::<_, String>(0))?;
    let mut snapshot = BTreeMap::new();
    for table in tables {
        let table = table?;
        let quoted = table.replace('"', "\"\"");
        let columns = db
            .prepare(&format!("SELECT * FROM \"{quoted}\""))?
            .column_count();
        let order = (1..=columns)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mut stmt = db.prepare(&format!("SELECT * FROM \"{quoted}\" ORDER BY {order}"))?;
        let rows = stmt.query_map([], |row| (0..columns).map(|i| row.get(i)).collect())?;
        snapshot.insert(table, rows.collect::<rusqlite::Result<_>>()?);
    }
    Ok(snapshot)
}

fn open(path: &Path) -> SqliteRouteStateStore {
    SqliteRouteStateStore::open(&crate::dev_descriptor(
        "v1-retention",
        path.to_string_lossy(),
    ))
    .unwrap()
}

#[test]
fn reader_planned_v1_replays_leave_the_same_rows_after_each_pass() {
    let scratch = cortexkit_test_support::ScratchDir::new("v1-retention-parity");
    let old = scratch.path().join("old/store.db");
    let new = scratch.path().join("new/store.db");
    std::fs::create_dir(old.parent().unwrap()).unwrap();
    std::fs::create_dir(new.parent().unwrap()).unwrap();
    let old_archive = old.with_file_name("history.db");
    let new_archive = new.with_file_name("history.db");
    {
        let seed = open(&old);
        seed.store
            .with_conn(|db| db.execute_batch(FIXTURE))
            .unwrap();
        seed.checkpoint_wal().unwrap();
        seed.checkpoint_history_wal().unwrap();
    }
    std::fs::copy(&old, &new).unwrap();
    std::fs::copy(&old_archive, &new_archive).unwrap();
    let (old, new) = (open(&old), open(&new));
    for before in (5..90).step_by(4) {
        old.store
            .with_conn_mut(|db| original_replay_pass(db, before, 3))
            .unwrap();
        new.prune_v1_decisions(before, 3).unwrap();
        new.prune_orphan_v1_reports(before, 3).unwrap();
        new.prune_orphan_v1_report_deliveries(before, 3).unwrap();
        new.prune_v1_admissions(before, 3).unwrap();
        let expected = old.store.with_read(snapshot).unwrap();
        let actual = new.store.with_read(snapshot).unwrap();
        for (table, rows) in &expected {
            assert_eq!(actual[table], *rows, "{table}, cutoff {before}");
        }
        assert_eq!(actual.len(), expected.len());
    }
    assert_eq!(
        snapshot(&Connection::open(old_archive).unwrap()).unwrap(),
        snapshot(&Connection::open(new_archive).unwrap()).unwrap()
    );
}

#[test]
fn session_admission_retention_pairs_rows_without_crossing_sessions() {
    let scratch = cortexkit_test_support::ScratchDir::new("session-admission-retention");
    let store = open(&scratch.path().join("store.db"));
    let owner = "reserved:example-owner";
    let principal = format!("session-owner:{}", serde_json::to_string(owner).unwrap());
    let id = "shared-\"request\"";
    let before = 21 * 86_400_000_i64;
    let now = before + 60_000;
    let sessions = [
        ("session-\"observed\"", "started", 3, Some(now - 1)),
        ("session-renewed", "started", now, None),
        ("session-finished", "finished", 3, None),
        ("session-abandoned", "started", 3, None),
    ];
    let keys = sessions.map(|(reference, ..)| {
        (
            format!(
                "session:{}",
                serde_json::to_string(&(owner, reference)).unwrap()
            ),
            serde_json::to_string(&(reference, id)).unwrap(),
        )
    });
    store
        .store
        .with_conn(|db| {
            db.execute(
                "INSERT INTO account_pin VALUES
                 ('pin',?1,'conv','provider',1,'model','account','credential','run_frozen',NULL,'dec',1)",
                [&principal],
            )?;
            for ((recorded, allocator_id), (_, state, lease, observed)) in keys.iter().zip(sessions)
            {
                db.execute(
                    "INSERT INTO routing_v1_admission VALUES (?1,?2,'{}','{}',1)",
                    params![recorded, id],
                )?;
                db.execute(
                    "INSERT INTO account_admission (principal,admission_id,request_fingerprint,
                 request_mode,decision_id,conversation_hash,provider,model,account_id,
                 credential_id,pin_id,pin_generation,state,charged,request_bytes,
                 request_bytes_estimated,committed_at,admission_valid_until,lease_valid_until,
                  reply_json,started_at,last_observed_at) VALUES
                 (?1,?2,'req','admit','dec','conv','provider','model','account','credential',
                   'pin',1,?3,0,0,0,1,2,?4,'{}',2,?5)",
                    params![principal, allocator_id, state, lease, observed],
                )?;
            }
            Ok(())
        })
        .unwrap();

    assert!(store
        .plan_account_admissions(before, 1, now)
        .unwrap()
        .is_empty());
    for _ in 0..2 {
        assert_eq!(store.prune_v1_admissions(before, 1).unwrap(), 1);
        assert_eq!(store.prune_account_admissions(before, 1, now).unwrap(), 1);
    }
    for ((recorded, allocator_id), kept) in keys.iter().zip([true, true, false, false]) {
        assert_eq!(
            store.v1_admission(recorded, id).unwrap().is_some(),
            kept,
            "{recorded}"
        );
        assert_eq!(
            store
                .account_read(|tx| tx.admission(&principal, allocator_id))
                .unwrap()
                .is_some(),
            kept,
            "{allocator_id}"
        );
    }
}

#[test]
fn writer_v1_replay_rechecks_only_planned_rowids() {
    let scratch = cortexkit_test_support::ScratchDir::new("v1-retention-keyed");
    let store = open(&scratch.path().join("store.db"));
    store
        .store
        .with_conn(|db| db.execute_batch(FIXTURE))
        .unwrap();
    for replay in [
        Replay::Decision,
        Replay::Admission,
        Replay::Report,
        Replay::Delivery,
    ] {
        store
            .store
            .with_read(|db| {
                let action = if matches!(replay, Replay::Decision) {
                    "SELECT v.decision_id"
                } else {
                    "DELETE"
                };
                let sql = format!("EXPLAIN QUERY PLAN {}", replay.recheck_sql(action));
                let mut stmt = db.prepare(&sql)?;
                let rows = stmt.query_map(params![100, "[1,2]"], |row| row.get::<_, String>(3))?;
                let plan = rows.collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(
                        |line| line.starts_with("SEARCH v USING INTEGER PRIMARY KEY (rowid=?)")
                    ),
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|line| line.contains("_by_created")),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }
    let decisions = store.plan_v1_retention(Replay::Decision, 100, 2).unwrap();
    let admissions = store.plan_v1_retention(Replay::Admission, 100, 2).unwrap();
    let reports = store.plan_v1_retention(Replay::Report, 100, 2).unwrap();
    assert_eq!(
        (decisions.len(), admissions.len(), reports.len()),
        (2, 2, 2)
    );
    store.store.with_conn(|db| {
        db.execute("UPDATE account_admission SET model_decision_id=(SELECT decision_id FROM routing_v1_decision WHERE rowid=?1) WHERE admission_id='live'", [decisions[0]])?;
        db.execute("UPDATE routing_v1_admission SET body_json=json_object('decision_id', (SELECT model_decision_id FROM account_admission WHERE admission_id='live')) WHERE rowid=?1", [admissions[0]])?;
        db.execute_batch("INSERT INTO routing_v1_decision
          (decision_id,principal,consumer,provider,model,runner_module,created_at_ms,expires_at_ms)
          VALUES ('orphan','owner','consumer','provider','model','runner',0,0)")
    }).unwrap();
    let (deleted, admissions) = store
        .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            Ok((
                tx.prune_v1_decisions(100, &decisions)?,
                tx.prune_v1_admissions(100, &admissions)?,
            ))
        })
        .unwrap();
    assert_eq!(
        (
            deleted.decisions,
            deleted.reports,
            deleted.deliveries,
            admissions
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(
        store
            .retention_write(|tx| Replay::Report.delete_keys(tx, 100, &reports))
            .unwrap(),
        1
    );
    assert!(
        store
            .plan_v1_retention(Replay::Decision, 100, 2)
            .unwrap()
            .len()
            >= 2
    );
    assert!(
        store
            .plan_v1_retention(Replay::Admission, 100, 2)
            .unwrap()
            .len()
            >= 2
    );
}
