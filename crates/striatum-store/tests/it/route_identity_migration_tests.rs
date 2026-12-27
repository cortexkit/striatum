use super::*;
use rusqlite::Connection;

#[test]
fn route_identity_migration_preserves_sources_and_rekeys_only_current_references() {
    let rig = Rig::new("route-identity-117");
    let descriptor = dev_descriptor("striatum", rig.db_path());
    let store = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
    store.with_writer_for_test(|conn| conn.execute_batch(
        "INSERT INTO model_route_state(rowid,route_key,capacity_key,provider_id,model_id,variant,quota_pressure,latency_ema_ms,success_ema,failure_count,
           quota_error_count,consecutive_terminal_failures,last_error,last_error_at,updated_at,wall_observed_at,failure_observed_at)
         VALUES (41,'p/team/small','p/team','wrong','team/small','old',0.75,18.0,0.8,4,3,2,'telemetry',16,17,14,15),
           (42,'p/mismatch','p/mismatch','p','mismatch','reported',0.2,NULL,NULL,5,0,0,NULL,NULL,17,NULL,NULL),
           (43,'p/opaque','q/other','q','other','old',0.6,NULL,NULL,6,0,0,NULL,NULL,17,NULL,NULL),
           (44,'p/cleared','p/cleared','p','cleared',NULL,NULL,NULL,NULL,1,0,0,NULL,NULL,17,NULL,NULL);
         INSERT INTO block(rowid,kind,origin_key,provider,model,evidence,evidence_at,quota,deadline,next_recheck_at,cooldown_until,
           claim_owner,claim_generation,managed,cleared_at,cleared_by,source_present,source_order)
         VALUES (41,'route',json_array('p/team/small'),'p','team','live-route',10,0,5000,4500,5000,'current',4,1,NULL,NULL,1,61),
           (42,'failure',json_array('p/team/small'),'p','team','live-failure',11,0,5100,5100,NULL,NULL,0,0,NULL,NULL,1,62),
           (43,'route',json_array('p/mismatch'),'p','other','wrong-model',12,0,5200,5200,5200,NULL,0,0,NULL,NULL,1,63),
           (44,'route',json_array('p/opaque'),'q','other','opaque',13,0,5300,5300,5300,NULL,0,0,NULL,NULL,1,64),
           (45,'route',json_array('p/orphan'),'q','elsewhere','orphan',14,0,5400,5400,5400,NULL,0,0,NULL,NULL,1,65),
           (46,'route',json_array('p/cleared'),'p','cleared','retired',15,0,5500,5500,5500,NULL,0,0,16,'retired',0,66);
         INSERT INTO probe_authorization VALUES
           ('current','route',json_array('p/team/small'),'live-route',10,12,4),
           ('stale-generation','route',json_array('p/team/small'),'live-route',10,12,3),
           ('stale-time','route',json_array('p/team/small'),'live-route',9,12,4),
           ('none','failure',json_array('p/ghost'),'gone',8,12,1);
         INSERT INTO retirement_tombstone VALUES
           ('route',json_array('p/cleared'),'retired',15,16),
           ('route',json_array('p/team/small'),'old-retired',7,8),
           ('failure',json_array('p/ghost'),'gone',8,9);"
    )).unwrap();
    drop(store);

    for _ in 0..2 {
        let store = rig.open();
        store.with_reader_for_test(|conn| {
            let rows = |sql: &str| -> rusqlite::Result<Vec<String>> {
                conn.prepare(sql)?.query_map([], |row| row.get::<_,String>(0))?.collect()
            };
            assert_eq!(rows("SELECT json_array(rowid,identity_key,provider_id,model_id,variant) FROM model_route_state WHERE rowid BETWEEN 41 AND 44 ORDER BY rowid")?, [
                r#"[41,"[\"p\",\"team\",\"small\"]","p","team","small"]"#,
                r#"[42,"[\"p\",\"mismatch\",null]","p","mismatch",null]"#,
                r#"[43,"[\"p/opaque\"]","q","other","old"]"#,
                r#"[44,"[\"p\",\"cleared\",null]","p","cleared",null]"#,
            ]);
            assert_eq!(rows("SELECT json_array(rowid,origin_key,source_order,claim_owner,claim_generation,source_present,cleared_at,cleared_by) FROM block WHERE rowid BETWEEN 41 AND 46 ORDER BY rowid")?, [
                r#"[41,"[\"p\",\"team\",\"small\"]",61,"current",4,1,null,null]"#,
                r#"[42,"[\"p\",\"team\",\"small\"]",62,null,0,1,null,null]"#,
                r#"[43,"[\"p/mismatch\"]",63,null,0,1,null,null]"#,
                r#"[44,"[\"p/opaque\"]",64,null,0,1,null,null]"#,
                r#"[45,"[\"p/orphan\"]",65,null,0,1,null,null]"#,
                r#"[46,"[\"p\",\"cleared\",null]",66,null,0,0,16,"retired"]"#,
            ]);
            assert_eq!(rows("SELECT json_array(owner,origin_key,evidence,evidence_at,claim_generation) FROM probe_authorization ORDER BY owner")?, [
                r#"["current","[\"p\",\"team\",\"small\"]","live-route",10,4]"#,
                r#"["none","[\"p/ghost\"]","gone",8,1]"#,
                r#"["stale-generation","[\"p/team/small\"]","live-route",10,3]"#,
                r#"["stale-time","[\"p/team/small\"]","live-route",9,4]"#,
            ]);
            assert_eq!(rows("SELECT json_array(kind,origin_key,evidence,evidence_at,retired_at) FROM retirement_tombstone WHERE evidence IN ('retired','old-retired','gone') ORDER BY kind,evidence")?, [
                r#"["failure","[\"p/ghost\"]","gone",8,9]"#,
                r#"["route","[\"p/team/small\"]","old-retired",7,8]"#,
                r#"["route","[\"p\",\"cleared\",null]","retired",15,16]"#,
            ]);
            assert_eq!(rows("SELECT json_array(quota_pressure,latency_ema_ms,success_ema,failure_count,quota_error_count,consecutive_terminal_failures,last_error_at,updated_at,wall_observed_at,failure_observed_at) FROM model_route_state WHERE rowid=41")?, ["[0.75,18.0,0.8,4,3,2,16,17,14,15]"]);
            assert_eq!(conn.query_row("SELECT count(*) FROM probe_authorization a JOIN block b USING (kind,origin_key) WHERE b.evidence=a.evidence AND b.evidence_at=a.evidence_at AND b.claim_generation=a.claim_generation AND b.claim_owner=a.owner", [], |row| row.get::<_,i64>(0))?, 1);
            assert_eq!(conn.query_row("SELECT sum(failure_count) FROM model_route_state WHERE route_key='p/mismatch'", [], |row| row.get::<_,i64>(0))?, 5);
            Ok(())
        }).unwrap();
        assert_snapshots(&store, NOW, |snapshot| {
            use striatum_core::route_state_store::route_cooled;
            for model in ["mismatch", "opaque", "orphan"] {
                let route = RouteId::from_parts("p", model, None);
                assert!(route_cooled(None, snapshot, route, NOW as f64), "{model}");
                assert!(
                    !route_cooled(
                        None,
                        snapshot,
                        RouteId::from_parts("p", model, Some("small")),
                        NOW as f64
                    ),
                    "{model}"
                );
            }
            assert!(!route_cooled(
                None,
                snapshot,
                RouteId::from_parts("q", "other", None),
                NOW as f64
            ));
            assert!(!route_cooled(
                None,
                snapshot,
                RouteId::from_parts("p", "other", None),
                NOW as f64
            ));
        });
    }
}

#[test]
fn route_identity_migration_rejects_malformed_and_collapsing_origins_atomically() {
    for (table, key, extra) in [
        ("block", r#"["p","m",null]"#, ""),
        ("probe_authorization", r#"[7]"#, ""),
        ("retirement_tombstone", "not json", ""),
        ("block", r#"[ "p/m" ]"#, r#"["p/m"]"#),
        ("probe_authorization", r#"[ "p/m" ]"#, r#"["p/m"]"#),
        ("retirement_tombstone", r#"[ "p/m" ]"#, r#"["p/m"]"#),
    ] {
        let rig = Rig::new("route-identity-rollback");
        let descriptor = dev_descriptor("striatum", rig.db_path());
        let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
        let insert = match table {
            "block" => "INSERT INTO block(kind,origin_key,provider,model,evidence,evidence_at,quota,next_recheck_at) VALUES ('route',?1,'p','m','fixture',10,0,5000)",
            "probe_authorization" => "INSERT INTO probe_authorization VALUES ('owner','route',?1,'fixture',10,11,1)",
            "retirement_tombstone" => "INSERT INTO retirement_tombstone VALUES ('failure',?1,'fixture',10,11)",
            _ => unreachable!(),
        };
        old.with_writer_for_test(|conn| {
            conn.execute("INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,updated_at) VALUES ('p/m','p/m','p','m',10)", [])?;
            conn.execute(insert, [key])?;
            if !extra.is_empty() {
                conn.execute(insert, [extra])?;
            }
            Ok(())
        }).unwrap();
        drop(old);
        assert!(
            SqliteRouteStateStore::open(&descriptor).is_err(),
            "{table}: {key}"
        );
        let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
        old.with_reader_for_test(|conn| {
            assert!(conn
                .prepare("SELECT identity_key FROM model_route_state")
                .is_err());
            assert_eq!(
                conn.query_row(
                    "SELECT capacity_key FROM model_route_state WHERE route_key='p/m'",
                    [],
                    |row| row.get::<_, String>(0)
                )?,
                "p/m"
            );
            let sql = format!(
                "SELECT count(*) FROM {table} WHERE origin_key IN (?1,?2) AND evidence='fixture'"
            );
            assert_eq!(
                conn.query_row(&sql, [key, extra], |row| row.get::<_, i64>(0))?,
                1 + i64::from(!extra.is_empty())
            );
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='block_retirement_update')",
                [],
                |row| row.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn route_identity_empty_upgrade_matches_fresh_schema_and_rejects_the_older_chain() {
    let upgraded = Rig::new("empty-v116-upgrade");
    let descriptor = dev_descriptor("striatum", upgraded.db_path());
    drop(SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap());
    drop(SqliteRouteStateStore::open_at_version_for_test(&descriptor, 117).unwrap());
    let fresh = Rig::new("fresh-v117");
    let fresh_descriptor = dev_descriptor("striatum", fresh.db_path());
    drop(SqliteRouteStateStore::open_at_version_for_test(&fresh_descriptor, 117).unwrap());
    let read = |rig: &Rig| {
        let conn =
            Connection::open_with_flags(rig.db_path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let mut statement = conn.prepare("SELECT sql FROM sqlite_schema WHERE tbl_name IN ('model_route_state','block','probe_authorization','retirement_tombstone') OR name LIKE 'model_facts_inherit_%' ORDER BY name").unwrap();
        statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert_eq!(read(&upgraded), read(&fresh));
    let error = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116)
        .err()
        .expect("old chain must not open the new store");
    assert_eq!(
        error.kind,
        striatum_core::route_state_store::StoreErrorKind::NewerSchema
    );
    assert!(error.text.contains("store_ahead"), "{error}");
    assert!(error.text.contains("at version 117"), "{error}");
    assert!(error.text.contains("chain ends at 116"), "{error}");
}
