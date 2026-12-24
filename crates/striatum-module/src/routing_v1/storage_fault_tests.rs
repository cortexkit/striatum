//! Requests while the store can't be written for a while. The same requests
//! must work once it can.

use std::time::Duration;

use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::account_classes_tests::setup;
use super::conformance_tests::{reserved, Harness, Route};

const DISK_FULL: &str = "The disk is full, so routing can't save its decision.";
const LOCKED: &str =
    "Routing's database is locked or busy, so routing can't read or save its data.";

/// Another program holds the write lock.
fn lock(harness: &Harness) -> rusqlite::Connection {
    harness
        .store()
        .with_writer_for_test(|conn| conn.busy_timeout(Duration::from_millis(20)))
        .unwrap();
    let other = rusqlite::Connection::open(harness.store_path()).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
}

/// SQLite reports a file that may not grow like a full disk. Fill the free
/// pages, so that the next write needs a new one.
fn fill_disk(harness: &Harness) {
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch("CREATE TABLE filler(a)")?;
            let pages: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
            conn.execute_batch(&format!("PRAGMA max_page_count={pages}"))?;
            for size in [3000, 300, 30, 1] {
                while conn
                    .execute("INSERT INTO filler VALUES (randomblob(?1))", [size])
                    .is_ok()
                {}
            }
            Ok(())
        })
        .unwrap();
}

fn free_disk(harness: &Harness) {
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.query_row("PRAGMA max_page_count=1000000", [], |_| Ok(()))
        })
        .unwrap();
}

fn select() -> Value {
    json!({"consumer":"mason", "requirements":{"iq":30}})
}

fn account(id: &str) -> Value {
    json!({"provider":"synthetic", "model":"model", "conversation_key":id, "admission_id":id})
}

fn started(id: &str) -> Value {
    json!({"event_id":id, "kind":"admission_started", "admission_id":id, "run_id":id})
}

async fn ok(route: &Route, op: &str, params: &Value) -> Value {
    let reply = route.call(op, params).await;
    assert_eq!(reply.0, FrameType::Response, "{op}: {}", reply.1);
    reply.1["result"].clone()
}

async fn refused(route: &Route, op: &str, params: &Value, code: &str, message: &str) {
    let (kind, reply) = route.call(op, params).await;
    assert_eq!(kind, FrameType::Error, "{op}: {reply}");
    assert_eq!(reply["code"], code, "{op}: {reply}");
    assert_eq!(reply["message"], message, "{op}");
    assert_eq!(
        reply["detail"]["cause"], "store_unavailable",
        "{op}: {reply}"
    );
    assert_eq!(reply["detail"]["retry_after_ms"], 5000, "{op}: {reply}");
    assert_eq!(
        retry_class(code, &reply["detail"]),
        RetryClass::Transient,
        "{op}: callers give up on a permanent refusal"
    );
}

#[tokio::test]
async fn requests_and_reports_work_again_after_a_lock() {
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved("class-runner"), None).await;
    let consumer = harness.bind(reserved("class-owner"), None).await;
    let decision = ok(&consumer, "route.select", &select()).await["decision_id"].clone();
    ok(&runner, "route.account_for", &account("before")).await;
    let report = json!({"decision_id":decision, "outcome":"failed"});

    let other = lock(&harness);
    for (route, op, params, code) in [
        (&consumer, "route.select", select(), "routing_not_ready"),
        (
            &consumer,
            "route.report",
            report.clone(),
            "routing_not_ready",
        ),
        (
            &runner,
            "route.account_for",
            account("during"),
            "account_selection_unavailable",
        ),
        (
            &runner,
            "route.account_observe",
            started("before"),
            "account_selection_unavailable",
        ),
    ] {
        refused(route, op, &params, code, LOCKED).await;
    }
    drop(other);

    ok(&consumer, "route.select", &select()).await;
    ok(&consumer, "route.report", &report).await;
    ok(&runner, "route.account_for", &account("during")).await;
    let observed = ok(&runner, "route.account_observe", &started("before")).await;
    assert_eq!(
        observed["observation"]["duplicate"], false,
        "the refused report left nothing behind"
    );
}

/// Runners also report over the message bus, which drops a report for good
/// unless the code says that it can be applied later.
#[tokio::test]
async fn a_report_over_the_bus_is_delivered_again_after_a_lock() {
    let (harness, _) = setup("synthetic", false);
    let consumer = harness.bind(reserved("class-owner"), None).await;
    let decision = ok(&consumer, "route.select", &select()).await["decision_id"].clone();
    let fact = serde_json::to_vec(&json!({
        "op":"route.report", "params":{"decision_id":decision, "outcome":"failed"}
    }))
    .unwrap();
    let handler = harness.fact_handler();

    let other = lock(&harness);
    let code = handler.dispatch("class-owner", &fact).await.unwrap_err();
    assert!(crate::route_facts::transient(&code), "{code}");
    drop(other);
    assert_eq!(handler.dispatch("class-owner", &fact).await, Ok(false));
    assert_eq!(
        handler.dispatch("class-owner", &fact).await,
        Ok(true),
        "a duplicate"
    );
}

#[tokio::test]
async fn a_choice_works_again_after_a_full_disk() {
    let (harness, _) = setup("synthetic", false);
    let consumer = harness.bind(reserved("class-owner"), None).await;
    ok(&consumer, "route.select", &select()).await;
    fill_disk(&harness);
    refused(
        &consumer,
        "route.select",
        &select(),
        "routing_not_ready",
        DISK_FULL,
    )
    .await;
    free_disk(&harness);
    ok(&consumer, "route.select", &select()).await;
}
