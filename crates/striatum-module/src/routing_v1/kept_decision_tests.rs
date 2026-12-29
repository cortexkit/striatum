//! A kept decision answers later requests from its binding. The ledger is
//! history: it may have been pruned, or a restore may have left it out.

use rusqlite::Connection;
use serde_json::{json, Value};
use striatum_store::{CostRestriction, SqliteRouteStateStore};
use subc_protocol::FrameType;

use super::account_classes_tests::{setup, NOW, OWNER, RUNNER};
use super::conformance_tests::reserved;
use crate::account_selection::{RequestDecision, ACCOUNT_FOR_OP};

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

#[tokio::test]
async fn request_decision_reads_the_restriction_from_the_existing_binding_or_ledger() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let owner = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (ty, selected) = owner
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":30}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let selected = &selected["result"];
    let id = selected["decision_id"].as_str().unwrap();
    let store = harness.store();
    let request = json!({"model_decision_id": id, "decision_id": "unused-decision"});
    let read = || RequestDecision::of_request(ACCOUNT_FOR_OP, &request, store);
    assert_eq!(
        read().get().unwrap().unwrap().facts().cost_restriction,
        None
    );

    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE routing_v1_decision SET facts_json =
               json_set(facts_json, '$.cost_restriction', 'nothing_extra') WHERE decision_id = ?1",
                [id],
            )?;
            conn.execute(
                "UPDATE model_route_decisions SET requirements_json =
               json_set(requirements_json, '$.cost_restriction', 'nothing_extra') WHERE id = ?1",
                [id],
            )
        })
        .unwrap();
    let bound = read();
    assert!(bound.get().unwrap().unwrap().binding().is_some());

    store.prune_v1_decisions(i64::MAX, 10).unwrap();
    let unbound = read();
    assert!(unbound.get().unwrap().unwrap().binding().is_none());
    store.forget_ledger_row_for_test(id).unwrap();
    assert!(read().get().unwrap().is_none());
    for read in [bound, unbound] {
        assert_eq!(
            read.get().unwrap().unwrap().facts().cost_restriction,
            Some(CostRestriction::NothingExtra)
        );
    }

    let (ty, refused) = runner
        .call(
            ACCOUNT_FOR_OP,
            &json!({
                "provider":selected["route"]["provider"], "model":selected["route"]["model"],
                "decision_id":id, "conversation_key":"choice", "admission_id":"choice",
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "unknown_decision", "{refused}");
}

#[tokio::test]
async fn neither_explain_form_exposes_the_stored_cost_restriction() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let owner = harness.bind(reserved(OWNER), None).await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let (ty, selected) = owner
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":30}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let id = selected["result"]["decision_id"].as_str().unwrap();
    let explain = || async {
        let current = owner
            .call_raw("route.explain", &json!({"decision_id":id}))
            .await;
        let legacy = operator
            .call_raw("route.explain", &json!({"decisionID":id}))
            .await;
        assert_eq!(current.0, FrameType::Response);
        assert_eq!(legacy.0, FrameType::Response);
        [current.1, legacy.1]
    };
    let ordinary = explain().await;
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE routing_v1_decision SET facts_json =
               json_set(facts_json, '$.cost_restriction', 'nothing_extra') WHERE decision_id = ?1",
                [id],
            )?;
            conn.execute(
                "UPDATE model_route_decisions SET requirements_json =
               json_set(requirements_json, '$.cost_restriction', 'nothing_extra') WHERE id = ?1",
                [id],
            )
        })
        .unwrap();
    assert_eq!(explain().await, ordinary);
}
