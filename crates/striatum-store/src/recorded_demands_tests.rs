use serde_json::json;
use striatum_core::{DecisionInput, RouteStateStore};

use super::*;

/// The start of a UTC day.
const TODAY: i64 = 20_000 * DAY_MS;

struct Ledger {
    _scratch: cortexkit_test_support::ScratchDir,
    store: SqliteRouteStateStore,
}

fn ledger(label: &str) -> Ledger {
    let scratch = cortexkit_test_support::ScratchDir::new(label);
    let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
        label,
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    Ledger {
        _scratch: scratch,
        store,
    }
}

impl Ledger {
    /// Record one request at `at`, with an explanation as selection writes it.
    fn record(&self, id: &str, at: i64, requirements: &str, explanation: &str) {
        self.store
            .record_decision(&DecisionInput {
                decision_id: Some(id.into()),
                decision_kind: "single".into(),
                consumer: Some("tasks.build".into()),
                target_agent: "tasks.build".into(),
                requirements_json: requirements.into(),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                explanation_json: Some(explanation.into()),
                ..Default::default()
            })
            .unwrap();
        self.set("created_at", id, at);
    }

    fn set(&self, column: &str, id: &str, value: impl rusqlite::ToSql) {
        self.store
            .with_writer_for_test(|conn| {
                conn.execute(
                    &format!("UPDATE model_route_decisions SET {column} = ?1 WHERE id = ?2"),
                    params![value, id],
                )
            })
            .unwrap();
    }

    fn counts(&self, now: i64, days: u32) -> Vec<(u8, u8, u64)> {
        self.store
            .recorded_demands(now, days)
            .unwrap()
            .into_iter()
            .map(|demand| {
                assert_eq!(demand.consumer, "tasks.build");
                (demand.iq, demand.eq, demand.requests)
            })
            .collect()
    }
}

const CHOSEN: &str = r#"["cost-primary"]"#;

#[test]
fn only_rows_in_which_routing_chose_the_model_count() {
    let ledger = ledger("demand-rows");
    let demand = r#"{"iq":49.6,"eq":20.4,"hold_wait_max_s":30}"#;
    ledger.record("chosen", TODAY, demand, CHOSEN);
    ledger.record("chosen-again", TODAY, r#"{"iq":50,"eq":20}"#, CHOSEN);
    ledger.record(
        "refused",
        TODAY,
        r#"{"iq":90}"#,
        r#"{"failureReason":"no_adequate_route","message":"none"}"#,
    );
    let named = json!([format!("{NAMED_MODEL_EXPLANATION}a/b; hard admission only")]);
    ledger.record("named", TODAY, demand, &named.to_string());
    let refusal =
        json!({"failureReason": "excluded", "refusal": {"code": "pin_unavailable"}, "pin": null});
    ledger.record("named-and-refused", TODAY, demand, &refusal.to_string());
    ledger.record("panel", TODAY, demand, CHOSEN);
    ledger.set("decision_kind", "panel", "panel");
    ledger.record("switched-account", TODAY, demand, CHOSEN);
    ledger.set("previous_decision_id", "switched-account", "chosen");
    ledger.record("no-demand", TODAY, "null", CHOSEN);
    ledger.record("not-json", TODAY, "iq 5", "nor this");
    assert_eq!(ledger.counts(TODAY, 14), [(50, 20, 2), (90, 0, 1)]);
}

/// The explanation is text for people. Where the row itself says who chose the
/// model, neither its words nor their order count.
#[test]
fn the_mark_of_who_chose_the_model_counts_not_the_explanation() {
    let ledger = ledger("demand-chosen-by");
    let named = format!("{NAMED_MODEL_EXPLANATION}a/b; hard admission only");
    let warning = "the route has no price";
    for (id, iq, chosen_by) in [
        ("picked", 10, "routing"),
        ("asked", 20, "request"),
        ("set", 30, "settings"),
        ("seat", 40, "panel"),
    ] {
        for (at, explanation) in [
            json!([named, warning]),
            json!([warning, named]),
            json!([warning]),
        ]
        .iter()
        .enumerate()
        {
            let id = format!("{id}-{at}");
            ledger.record(
                &id,
                TODAY,
                &json!({"iq": iq, "model_chosen_by": chosen_by}).to_string(),
                &explanation.to_string(),
            );
        }
    }
    assert_eq!(ledger.counts(TODAY, 14), [(10, 0, 3)]);
}

/// Decisions for classification were once recorded with difficulty 0, whatever
/// was asked. Only their rows can lack the mark; for other tasks it says nothing.
#[test]
fn classification_rows_count_only_with_the_difficulty_that_was_asked() {
    let ledger = ledger("demand-classification");
    let old = r#"{"iq":0.0,"eq":0.0,"hold_wait_max_s":30}"#;
    let mut asked = json!({"iq": 0.0, "eq": 10.0});
    crate::mark_asked_difficulty(&mut asked, None);
    let mut with_questions = json!({"iq": 60.0, "eq": 10.0});
    crate::mark_asked_difficulty(&mut with_questions, Some(3));
    let mut expected = Vec::new();
    for (consumer, marked) in [
        ("broca.classifier", true),
        ("broca.classifier.mail", true),
        ("broca.classifierish", false),
    ] {
        for (at, requirements) in [old, &asked.to_string(), &with_questions.to_string()]
            .into_iter()
            .enumerate()
        {
            let id = format!("{consumer}-{at}");
            ledger.record(&id, TODAY, requirements, CHOSEN);
            ledger.set("consumer", &id, consumer);
        }
        let row = |iq, eq| (consumer.to_owned(), iq, eq, 1);
        expected.extend((!marked).then(|| row(0, 0)));
        expected.extend([row(0, 10), row(60, 10)]);
    }
    let counts: Vec<_> = ledger
        .store
        .recorded_demands(TODAY, 14)
        .unwrap()
        .into_iter()
        .map(|demand| (demand.consumer, demand.iq, demand.eq, demand.requests))
        .collect();
    assert_eq!(counts, expected);
}

#[test]
fn later_reads_add_new_rows_and_forget_days_that_fall_out() {
    let ledger = ledger("demand-window");
    ledger.record("too-old", TODAY - 14 * DAY_MS, r#"{"iq":1}"#, CHOSEN);
    ledger.record("oldest", TODAY - 13 * DAY_MS, r#"{"iq":10}"#, CHOSEN);
    ledger.record("recent", TODAY - 1, r#"{"iq":20}"#, CHOSEN);
    assert_eq!(ledger.counts(TODAY, 14), [(10, 0, 1), (20, 0, 1)]);
    assert_eq!(ledger.counts(TODAY, 1), []);
    assert_eq!(ledger.counts(TODAY, 2), [(20, 0, 1)]);
    let read = ledger.store.recorded_demand_rows_read_for_test();
    assert_eq!(read, 2);

    // A request can commit after one that started later. It carries the older
    // time and must still be counted.
    ledger.record("late", TODAY - 2, r#"{"iq":20}"#, CHOSEN);
    assert_eq!(ledger.counts(TODAY, 14), [(10, 0, 1), (20, 0, 2)]);
    assert_eq!(ledger.store.recorded_demand_rows_read_for_test(), read + 1);

    // The next day the oldest one falls out, also after its row is gone.
    ledger
        .store
        .with_writer_for_test(|conn| {
            conn.execute("DELETE FROM model_route_decisions WHERE id = 'oldest'", [])
        })
        .unwrap();
    assert_eq!(ledger.counts(TODAY, 14), [(10, 0, 1), (20, 0, 2)]);
    assert_eq!(ledger.counts(TODAY + DAY_MS, 14), [(20, 0, 2)]);
    assert_eq!(ledger.store.recorded_demand_rows_read_for_test(), read + 1);
}

#[test]
fn a_clock_correction_refills_days_the_warmer_dropped() {
    let warmed = ledger("demand-clock-correction");
    let fresh = ledger("demand-clock-fresh");
    for source in [&warmed, &fresh] {
        source.record("oldest", TODAY - 13 * DAY_MS, r#"{"iq":10}"#, CHOSEN);
        source.record("recent", TODAY, r#"{"iq":20}"#, CHOSEN);
    }
    assert_eq!(warmed.counts(TODAY, 14), [(10, 0, 1), (20, 0, 1)]);
    warmed
        .store
        .warm_recorded_demands(TODAY + 20 * DAY_MS)
        .unwrap();
    assert_eq!(warmed.counts(TODAY, 14), fresh.counts(TODAY, 14));
}

#[test]
fn future_rows_stay_cached_without_counting_before_their_day() {
    let ledger = ledger("demand-future");
    ledger.record("today", TODAY, r#"{"iq":10}"#, CHOSEN);
    ledger.record("tomorrow", TODAY + DAY_MS, r#"{"iq":20}"#, CHOSEN);
    assert_eq!(ledger.counts(TODAY, 1), [(10, 0, 1)]);
    assert_eq!(ledger.counts(TODAY, 0), []);
    assert_eq!(ledger.store.recorded_demand_rows_read_for_test(), 2);
    assert_eq!(ledger.counts(TODAY + DAY_MS, 1), [(20, 0, 1)]);
    assert_eq!(ledger.store.recorded_demand_rows_read_for_test(), 2);
}

#[test]
fn shutdown_stops_a_cold_demand_read_between_days() {
    let ledger = ledger("demand-stop");
    ledger.record("first-day", TODAY - 13 * DAY_MS, r#"{"iq":10}"#, CHOSEN);
    ledger.record("second-day", TODAY - 12 * DAY_MS, r#"{"iq":20}"#, CHOSEN);
    let store = &ledger.store;
    let mut counts = store.demand_counts();
    let mut checkpoints = 0;
    let result = counts.refresh(store, day(TODAY), false, || {
        checkpoints += 1;
        if checkpoints == 3 {
            // Metadata and the first day have been read. Stop before taking
            // another reader from the pool, without relying on scan speed.
            store.stop_recorded_demand_reads();
        }
        store.recorded_demand_reads_stopped()
    });
    assert_eq!(result.unwrap_err().text, "recorded demand reads stopped");
    assert_eq!(checkpoints, 3);
    assert!(counts.last_row.is_none());
    assert!(counts.days.is_empty());
}

#[test]
fn warmup_skips_a_store_without_a_decision_ledger() {
    let ledger = ledger("demand-no-ledger");
    ledger
        .store
        .with_writer_for_test(|conn| {
            conn.execute_batch("ALTER TABLE model_route_decisions RENAME TO unavailable_ledger")
        })
        .unwrap();
    ledger.store.warm_recorded_demands(TODAY).unwrap();
    assert!(ledger.store.demand_counts().last_row.is_none());
    assert!(ledger.store.recorded_demands(TODAY, 14).is_err());
}

/// SQLite reads through a row's compressed scoring detail to reach a column
/// behind it, which for every counted row would cost most of a cold read.
#[test]
fn no_read_reaches_behind_the_compressed_detail() {
    let ledger = ledger("demand-columns");
    let store = &ledger.store;
    let detail: i64 = store
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT cid FROM pragma_table_info('model_route_decisions') WHERE name='detail_z'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    for sql in [WINDOW_SQL, NEWER_SQL] {
        let columns: Vec<i64> = store
            .with_reader_for_test(|conn| {
                let mut statement = conn.prepare(&format!("EXPLAIN {sql}"))?;
                let slots = statement.parameter_count();
                let rows = statement.query_map(
                    rusqlite::params_from_iter(vec![rusqlite::types::Null; slots]),
                    |row| Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?)),
                )?;
                rows.filter_map(|row| match row {
                    Ok((opcode, column)) => (opcode == "Column").then_some(Ok(column)),
                    Err(error) => Some(Err(error)),
                })
                .collect()
            })
            .unwrap();
        assert!(!columns.is_empty());
        assert!(
            columns.iter().all(|column| *column < detail),
            "{columns:?} reach {detail}"
        );
    }
}

#[test]
fn neither_read_scans_the_ledger() {
    let ledger = ledger("demand-plan");
    for (sql, expected) in [
        (
            WINDOW_SQL,
            "SEARCH model_route_decisions USING INDEX model_route_decisions_created_at_idx",
        ),
        (
            NEWER_SQL,
            "SEARCH model_route_decisions USING INTEGER PRIMARY KEY",
        ),
    ] {
        let plan: String = ledger
            .store
            .with_reader_for_test(|conn| {
                let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let binding = [
                    1.into(),
                    2.into(),
                    rusqlite::types::Value::from(NAMED_MODEL_EXPLANATION.to_owned()),
                    3.into(),
                ];
                let slots = statement.parameter_count();
                statement.query_row(rusqlite::params_from_iter(&binding[..slots]), |row| {
                    row.get(3)
                })
            })
            .unwrap();
        assert!(plan.starts_with(expected), "{plan}");
    }
}
