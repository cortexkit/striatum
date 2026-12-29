use std::collections::BTreeMap;

use rusqlite::{types::Value, Connection, OpenFlags};
use serde_json::json;
use subc_protocol::FrameType;

use super::equivalence_tests::{catalog_fixture, deps, select};
use super::*;
use crate::routing_v1::conformance_tests::{reserved, Harness};
use crate::routing_v1::pin_search_trace::{Event, Trace};

fn durable_rows(harness: &Harness) -> BTreeMap<String, Vec<Vec<String>>> {
    let conn = Connection::open_with_flags(harness.store_path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    let mut list = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap();
    let tables = list.query_map([], |row| row.get::<_, String>(0)).unwrap();
    let mut snapshot = BTreeMap::new();
    for table in tables {
        let table = table.unwrap();
        let mut read = conn
            .prepare(&format!("SELECT * FROM \"{}\"", table.replace('"', "\"\"")))
            .unwrap();
        let n = read.column_count();
        let mut rows = read
            .query_map([], |row| {
                (0..n)
                    .map(|i| row.get::<_, Value>(i).map(|value| format!("{value:?}")))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows.sort_unstable();
        snapshot.insert(table, rows);
    }
    snapshot
}

#[tokio::test]
async fn search_success_refusal_lookahead_and_failed_preparation_do_not_issue_effects() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = catalog_fixture();
    let daemon = harness.project_daemon().await;
    let mut reset_requests = crate::ACCOUNT_QUOTA
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .saved_resets
        .asker()
        .unwrap();
    let caller = harness
        .bind(reserved("pin-owner"), Some("effects-project"))
        .await
        .caller_for_test();
    let credentials = harness.credentials();
    let quota = Default::default();
    let sql = harness.store().trace_sql_statements_for_test().unwrap();
    for (query, limit, candidate_count, succeeds) in [
        ("quartz neon mini high", 25, 1, true),
        ("quartz retired", 25, 1, true),
        ("quartz", 1, 8, true),
        ("quartz", 1, 0, false),
    ] {
        if !succeeds {
            harness.edit_config(|config| config["runners"] = json!([]));
        }
        let deps = deps(&harness, &quota, &credentials);
        let before = durable_rows(&harness);
        let allocator = crate::account_state::snapshot(deps.store).unwrap();
        let commits = deps.store.writer_commit_count_for_test();
        sql.take_statement_counts();
        let writer = striatum_store::writer_entry_trace::Trace::default();
        let trace = Trace::start();
        let answer = {
            let _guard = writer.install();
            search(
                Request {
                    consumer: "mason",
                    query,
                    limit: Some(limit),
                    cursor: None,
                },
                &caller,
                &deps,
            )
            .await
        };
        assert_eq!(trace.counts()[Event::BaseTrial as usize], candidate_count);
        for event in [
            Event::ProbeReservation,
            Event::ProbeBinding,
            Event::PoolLease,
            Event::SavedReset,
            Event::ConcurrencyRecord,
            Event::SpendingCall,
        ] {
            assert_eq!(trace.counts()[event as usize], 0, "{query}: {event:?}");
        }
        assert_eq!(sql.take_statement_counts().unwrap().writes, 0, "{query}");
        assert_eq!(deps.store.writer_commit_count_for_test(), commits);
        assert!(
            writer.entries().is_empty(),
            "{query}: {:?}",
            writer.entries()
        );
        assert_eq!(
            *crate::account_state::snapshot(deps.store).unwrap(),
            *allocator
        );
        assert_eq!(durable_rows(&harness), before);
        // The first search reads the project's settings from the service, and
        // the later ones use that view.
        assert_eq!(daemon.gets("effects-project"), 1, "{query}");
        assert!(matches!(
            reset_requests.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        if succeeds {
            let page = answer.unwrap();
            assert_eq!(page.rows.len(), 1);
            assert_eq!(page.next_cursor.is_some(), limit == 1);
            assert_eq!(
                matches!(
                    page.rows[0].disposition,
                    row_details::Disposition::Blocked { .. }
                ),
                query == "quartz retired"
            );
        } else {
            assert_eq!(answer.unwrap_err().code.as_str(), "no_route");
        }
    }

    let reference = catalog_fixture();
    let live = reference.bind(reserved("pin-owner"), None).await;
    let before = durable_rows(&reference);
    let commits = reference.store().writer_commit_count_for_test();
    let sql = reference.store().trace_sql_statements_for_test().unwrap();
    for (model, expected, writer_calls) in [
        ("Neon/mini:high", FrameType::Response, 2),
        ("retired", FrameType::Error, 0),
    ] {
        let writer = striatum_store::writer_entry_trace::Trace::default();
        sql.take_statement_counts();
        let _guard = writer.install();
        let (frame, answer) = select(
            &live,
            RouteId::from_parts("quartz", model, None),
            None,
            false,
        )
        .await;
        assert_eq!(frame, expected, "{answer}");
        assert_eq!(
            writer.entries().len(),
            writer_calls,
            "{model}: {:?}",
            writer.entries()
        );
        let statements = sql.take_statement_counts().unwrap();
        assert!(
            statements.writes > 0,
            "{model}: reference did not record its answer"
        );
        println!("reference {model}: {statements:?} {:?}", writer.entries());
    }
    assert!(reference.store().writer_commit_count_for_test() > commits);
    assert_ne!(durable_rows(&reference), before);
}
