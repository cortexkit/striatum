//! A kept decision answers later requests from its binding. The ledger is
//! history: it may have been pruned, or a restore may have left it out.

use rusqlite::Connection;
use serde_json::{json, Value};
use striatum_store::SqliteRouteStateStore;
use subc_protocol::FrameType;

use super::account_classes_tests::{setup, NOW, OWNER, RUNNER};
use super::conformance_tests::reserved;

type Keep = fn(&SqliteRouteStateStore, &str);

/// What can have become of a decision before a request names it.
pub(super) const KEPT: [(&str, Keep); 3] = [
    ("complete", |_, _| ()),
    ("from-an-older-version", |store, id| {
        store.forget_decision_facts_for_test(id).unwrap();
    }),
    ("without-its-ledger-row", |store, id| {
        store.forget_ledger_row_for_test(id).unwrap();
    }),
];

#[tokio::test]
async fn a_selection_that_cannot_be_bound_leaves_nothing_behind() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let owner = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = json!({"consumer":"mason","requirements":{"iq":30}});
    let sql = Connection::open(harness.store_path()).unwrap();
    // The days count up to the time that is asked, so ask at the row's own.
    let counted = || -> (i64, u64) {
        let (rows, at) = sql
            .query_row(
                "SELECT count(*), COALESCE(max(created_at), 0) FROM model_route_decisions",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let jobs = harness.store().recorded_demands(at, 14).unwrap();
        (rows, jobs.iter().map(|job| job.requests).sum())
    };

    sql.execute_batch(
        "CREATE TRIGGER fail_binding BEFORE INSERT ON routing_v1_decision
         BEGIN SELECT RAISE(ABORT, 'binding insert failed'); END;",
    )
    .unwrap();
    let failed = owner.call("route.select", &request).await;
    assert_eq!(failed.0, FrameType::Error, "{}", failed.1);
    assert!(
        failed.1.to_string().contains("binding insert failed"),
        "{}",
        failed.1
    );
    assert_eq!(counted(), (0, 0));

    sql.execute_batch("DROP TRIGGER fail_binding").unwrap();
    let selected = owner.call("route.select", &request).await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    let selected: &Value = &selected.1["result"];
    assert_eq!(counted(), (1, 1));
    let admitted = runner
        .call(
            "route.account_for",
            &json!({"provider":selected["route"]["provider"], "model":selected["route"]["model"],
                "decision_id":selected["decision_id"], "conversation_key":"retried",
                "admission_id":"retried"}),
        )
        .await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
}
