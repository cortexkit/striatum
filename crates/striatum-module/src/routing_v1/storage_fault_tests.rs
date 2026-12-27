//! Requests while the store can't be written for a while. The same requests
//! must work once it can.

use std::time::Duration;

use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::account_classes_tests::setup;
use super::conformance_tests::{reserved, Harness, Route};
use crate::causes::common::tests::paired;

const DISK_FULL: &str = "The disk is full, so routing can't save its decision.";
const LOCKED: &str =
    "Routing's database is locked or busy, so routing can't read or save its data.";

fn database_cause(code: &str, group: &str) -> Value {
    json!({"code":code,"group":group,"module":"cortexkit-store","values":{"module":{"id":"striatum"}}})
}

#[tokio::test]
async fn legacy_store_error_extends_only_a_proven_sqlite_fault() {
    let (harness, _) = setup("synthetic", false);
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    harness
        .store()
        .with_writer_for_test(|conn| conn.execute_batch("DROP TABLE model_route_decisions"))
        .unwrap();
    let (ty, reply) = operator
        .call("route.explain", &json!({"decisionID":"fixture-choice"}))
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    let old = paired(
        "legacy-store-error",
        reply,
        json!([database_cause("database_unavailable", "disk")]),
        true,
    );
    assert_eq!(
        old,
        json!({"code":"store_error",
        "message":"route.explain decisionID lookup: route-state store: storage backend: no such table: model_route_decisions"})
    );
}

#[test]
fn identical_storage_text_is_not_evidence_of_a_sqlite_fault() {
    use crate::storage_answers::StoreFailure;
    let (harness, _) = setup("synthetic", false);
    let typed = harness
        .store()
        .with_writer_for_test(|_| {
            Err::<(), _>(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                Some("synthetic damage".into()),
            ))
        })
        .unwrap_err();
    let bare = striatum_core::RouteStateStoreError::new(typed.kind, typed.text.clone());
    assert_eq!(typed, bare);
    assert!(typed.cause.is_some());
    assert!(bare.cause.is_none());
    let typed = StoreFailure::from(typed);
    let bare = StoreFailure::from(bare);
    assert_eq!(typed, bare);
    let bare = serde_json::to_value(bare.body()).unwrap();
    assert!(bare.get("detail").is_none());
    let shared = typed.cause().unwrap();
    assert_eq!(
        serde_json::to_string(shared).unwrap(),
        r#"{"code":"database_damaged","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}"#
    );
    let checked = paired(
        "typed-damage",
        serde_json::to_value(typed.body()).unwrap(),
        json!([database_cause("database_damaged", "disk")]),
        true,
    );
    assert_eq!(checked, bare);
}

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

async fn health(harness: &Harness) -> Value {
    let frame = subc_protocol::Frame::build(
        FrameType::Request,
        crate::control_flags(),
        0,
        0,
        1,
        serde_json::to_vec(&json!({"op":"health.check"})).unwrap(),
    )
    .unwrap();
    serde_json::from_slice(&harness.handle(frame).await.body).unwrap()
}

#[tokio::test]
async fn health_relays_the_shared_cause_of_the_latest_typed_write_failure() {
    let _clock = crate::InjectedClock::set(super::account_classes_tests::NOW);
    let (harness, _) = setup("synthetic", false);
    for (sqlite_code, label, expected, note) in [
        (
            rusqlite::ffi::SQLITE_CORRUPT,
            "health-write-damaged",
            r#"[{"code":"database_damaged","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}]"#,
            "its database is damaged",
        ),
        (
            rusqlite::ffi::SQLITE_READONLY,
            "health-write-unavailable",
            r#"[{"code":"database_unavailable","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}]"#,
            "its database files can't be opened or changed",
        ),
    ] {
        harness
            .store()
            .with_writer_for_test(|_| {
                Err::<(), _>(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(sqlite_code),
                    Some("synthetic driver detail".into()),
                ))
            })
            .unwrap_err();
        let report = health(&harness).await;
        assert!(
            report["detail"].as_str().unwrap().contains(note),
            "{report}"
        );
        crate::health_report::tests::assert_paired(label, &report, expected);
    }
}

#[tokio::test]
async fn health_names_the_last_failed_write_until_one_succeeds() {
    let (harness, _) = setup("synthetic", false);
    let consumer = harness.bind(reserved("class-owner"), None).await;
    let runner = harness.bind(reserved("class-runner"), None).await;
    let healthy = health(&harness).await;
    assert!(!healthy["detail"].to_string().contains("can't save"));

    fill_disk(&harness);
    // The first decisions still fit into the free space of existing pages.
    let refused = loop {
        let reply = consumer.call("route.select", &select()).await;
        if reply.0 == FrameType::Error {
            break reply.1;
        }
    };
    let full = health(&harness).await;
    assert_eq!(full["status"], "degraded", "{refused}: {full}");
    let detail = full["detail"].as_str().unwrap();
    assert!(
        detail.contains("routing can't save its data, because the disk is full"),
        "{detail}"
    );
    let summary = full["summary"].as_str().unwrap();
    assert!(summary.starts_with("The disk is full"), "{summary}");
    crate::health_report::tests::assert_paired(
        "health-serving-disk-full",
        &full,
        r#"[{"code":"disk_full","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}]"#,
    );
    free_disk(&harness);
    ok(&consumer, "route.select", &select()).await;
    let freed = health(&harness).await;
    assert_eq!(freed["detail"], healthy["detail"]);
    assert_eq!(freed["summary"], healthy["summary"]);
    assert!(freed.get("causes").is_none(), "{freed}");

    // The account writer commits on its own thread.
    let other = lock(&harness);
    runner.call("route.account_for", &account("locked")).await;
    let locked = health(&harness).await;
    assert!(
        locked["detail"]
            .to_string()
            .contains("because its database is locked or busy"),
        "{locked}"
    );
    crate::health_report::tests::assert_paired(
        "health-serving-database-in-use",
        &locked,
        r#"[{"code":"database_in_use","group":"wait","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}]"#,
    );
    drop(other);
    // Nobody asks for anything, so only the background check can notice.
    harness.store().retry_failed_write().unwrap();
    assert_eq!(health(&harness).await["detail"], healthy["detail"]);
}

#[tokio::test]
async fn a_refused_statement_is_not_a_storage_fault() {
    let (harness, _) = setup("synthetic", false);
    harness
        .store()
        .with_writer_for_test(|conn| conn.execute("INSERT INTO no_such_table VALUES (1)", []))
        .unwrap_err();
    assert_eq!(harness.store().failed_write(), None);
}

/// The state holds every admission and affinity. Loading it takes seconds on a
/// large store, and a full disk fails every request.
#[tokio::test]
async fn failed_account_requests_do_not_load_the_account_state_again() {
    let (harness, _) = setup("synthetic", false);
    let runner = harness.bind(reserved("class-runner"), None).await;
    ok(&runner, "route.account_for", &account("before")).await;
    let loads = harness.store().account_state_loads();

    fill_disk(&harness);
    let mut failed = 0;
    for request in 0..200 {
        let id = format!("full-{request}");
        let (kind, reply) = runner.call("route.account_for", &account(&id)).await;
        if kind == FrameType::Error {
            assert_eq!(reply["message"], DISK_FULL, "{reply}");
            assert_eq!(reply["detail"]["cause"], "store_unavailable");
            failed += 1;
        }
        if failed == 5 {
            break;
        }
    }
    assert_eq!(failed, 5, "the file must run out of free pages");
    free_disk(&harness);

    let other = lock(&harness);
    for request in 0..3 {
        let id = format!("locked-{request}");
        let (_, reply) = runner.call("route.account_for", &account(&id)).await;
        assert_eq!(reply["message"], LOCKED, "{reply}");
    }
    drop(other);

    ok(&runner, "route.account_for", &account("after")).await;
    crate::account_state::assert_published_equals_fresh_load(harness.store(), "after the faults");
    assert_eq!(harness.store().account_state_loads(), loads);
}
