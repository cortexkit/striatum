//! How a decision's full detail is stored beside its compact row, read back,
//! dropped by retention and carried through an upgrade and a continuation.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use serde_json::json;
use striatum_core::{DecisionInput, RouteStateStore};

use super::tests::live_sized_decision;
use super::*;

struct Rig {
    store: SqliteRouteStateStore,
    scratch: cortexkit_test_support::ScratchDir,
}

fn descriptor(scratch: &cortexkit_test_support::ScratchDir) -> crate::StorageDescriptor {
    crate::dev_descriptor(
        "decision-detail",
        scratch.path().join("store.db").to_string_lossy(),
    )
}

fn rig(name: &str) -> Rig {
    let scratch = cortexkit_test_support::ScratchDir::new(name);
    let store = SqliteRouteStateStore::open(&descriptor(&scratch)).unwrap();
    Rig { store, scratch }
}

/// The large decision with a policy's excluded models in its requirements.
fn decision(id: &str) -> DecisionInput {
    let excluded: Vec<Value> = (0..90)
        .map(|index| {
            json!({"route": format!("provider-00/model-family-name-{index:03}"),
                "reason": "workload_excluded", "workload": "lookup"})
        })
        .collect();
    DecisionInput {
        requirements_json: json!({"eq": 0.1, "hold_wait_max_s": 900, "iq": 70,
            "workload_exclusions": excluded, "workload_source": "consumer"})
        .to_string(),
        ..live_sized_decision(id)
    }
}

/// The columns of a stored row that this module splits or stamps.
#[derive(Debug, Clone, PartialEq)]
struct Columns {
    requirements: String,
    score: String,
    quota: Option<String>,
    detail_z: Option<Vec<u8>>,
    stripped_at: Option<i64>,
    text_bytes: i64,
}

fn columns(store: &SqliteRouteStateStore, id: &str) -> Columns {
    store
        .with_writer_for_test(|conn| {
            conn.query_row(
                "SELECT requirements_json, score_json, quota_signal_json, detail_z,
                        detail_stripped_at,
                        length(requirements_json) + length(score_json) + length(rejected_json)
                          + ifnull(length(quota_signal_json), 0)
                          + ifnull(length(explanation_json), 0)
                 FROM model_route_decisions WHERE id = ?1",
                [id],
                |row| {
                    Ok(Columns {
                        requirements: row.get(0)?,
                        score: row.get(1)?,
                        quota: row.get(2)?,
                        detail_z: row.get(3)?,
                        stripped_at: row.get(4)?,
                        text_bytes: row.get(5)?,
                    })
                },
            )
        })
        .unwrap()
}

/// Turn a recorded row into the form written before details were compressed.
pub(super) fn store_in_old_form(store: &SqliteRouteStateStore, input: &DecisionInput) {
    let changed = store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_route_decisions SET requirements_json = ?2, score_json = ?3,
                   quota_signal_json = ?4, detail_z = NULL WHERE id = ?1",
                params![
                    input.decision_id,
                    input.requirements_json,
                    input.score_json,
                    input.quota_signal_json
                ],
            )
        })
        .unwrap();
    assert_eq!(changed, 1);
}

fn assert_full(store: &SqliteRouteStateStore, input: &DecisionInput) {
    let row = store
        .get_decision_with_detail(input.decision_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(row.requirements_json, input.requirements_json);
    assert_eq!(row.score_json, input.score_json);
    assert_eq!(row.quota_signal_json, input.quota_signal_json);
    assert!(!row.detail_unreadable);
}

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

/// Ids in and out of the 1-in-20 sample.
fn sampled_and_plain() -> (String, String) {
    let first = |wanted| {
        (0..)
            .map(|index| format!("dec-{index}"))
            .find(|id| in_full_detail_sample(id, 20) == wanted)
            .unwrap()
    };
    (first(true), first(false))
}

#[test]
fn a_recorded_decision_has_a_small_row_and_reads_back_in_full() {
    let rig = rig("decision-detail-insert");
    let input = decision("dec-large");
    rig.store.record_decision(&input).unwrap();

    let stored = columns(&rig.store, "dec-large");
    assert!(stored.text_bytes < 40_000, "{} bytes", stored.text_bytes);
    assert!(stored.detail_z.unwrap().len() < 40_000);
    assert_full(&rig.store, &input);

    let plain = rig.store.get_decision_by_id("dec-large").unwrap().unwrap();
    let score = parsed(&plain.score_json);
    assert_eq!(score["candidates"].as_array().unwrap().len(), 15);
    assert_eq!(score["candidatesOmitted"], 885);
    let quota = parsed(plain.quota_signal_json.as_deref().unwrap());
    assert_eq!(quota, json!({"state": "present", "signalsOmitted": 160}));
    assert_eq!(
        plain.requirements_json,
        r#"{"eq":0.1,"hold_wait_max_s":900,"iq":70,"workload_source":"consumer"}"#
    );
}

#[test]
fn a_decision_with_nothing_to_leave_out_has_no_detail() {
    let rig = rig("decision-detail-none");
    let input = DecisionInput {
        decision_id: Some("dec-small".into()),
        requirements_json: r#"{"kind":"search"}"#.into(),
        score_json: r#"{"accuracy":0.9,"cost":1.0}"#.into(),
        rejected_json: "[]".into(),
        quota_signal_json: Some(r#"{"state":"none"}"#.into()),
        ..Default::default()
    };
    rig.store.record_decision(&input).unwrap();
    assert_eq!(columns(&rig.store, "dec-small").detail_z, None);
    assert_full(&rig.store, &input);
}

#[test]
fn a_detail_too_large_to_read_back_is_stored_uncompressed() {
    let score = json!({"candidates": [{"routeKey": "a/b", "note": "x".repeat(MAX_DETAIL_BYTES)}]})
        .to_string();
    let stored = split_detail(FullScoring {
        requirements_json: "{}",
        score_json: &score,
        quota_signal_json: None,
        selected_route_key: None,
        explanation_json: None,
    });
    assert_eq!(stored.detail_z, None);
    assert!(stored.score_json == score);
}

#[test]
fn numbers_keep_the_digits_they_were_recorded_with() {
    let rig = rig("decision-detail-digits");
    let input = DecisionInput {
        decision_id: Some("dec-digits".into()),
        requirements_json: r#"{"iq":70.10,"workload_exclusions":[{"route":"a/b","bar":1.50}]}"#
            .into(),
        score_json: r#"{"candidates":[{"routeKey":"a/b","elo":1300.000}],"adequacy":1.0}"#.into(),
        rejected_json: "[]".into(),
        ..Default::default()
    };
    rig.store.record_decision(&input).unwrap();
    assert_full(&rig.store, &input);
}

#[test]
fn retention_drops_the_detail_outside_the_sample_and_leaves_the_compact_row() {
    let rig = rig("decision-detail-retention");
    let (sampled, plain) = sampled_and_plain();
    for id in [&sampled, &plain] {
        rig.store.record_decision(&decision(id)).unwrap();
    }
    let kept = columns(&rig.store, &sampled);
    let before = columns(&rig.store, &plain);
    let batch = rig.store.strip_decision_detail(i64::MAX, 20, 8, 7).unwrap();
    assert_eq!((batch.stripped, batch.sampled), (1, 1));

    assert_eq!(columns(&rig.store, &sampled), kept);
    assert_full(&rig.store, &decision(&sampled));
    // Compacting the row a second time would reset its count of omitted
    // candidates, so equal text also shows that its JSON wasn't rewritten.
    assert_eq!(
        columns(&rig.store, &plain),
        Columns {
            detail_z: None,
            stripped_at: Some(7),
            ..before
        }
    );
    let full = rig.store.get_decision_with_detail(&plain).unwrap();
    assert_eq!(full, rig.store.get_decision_by_id(&plain).unwrap());
    assert!(!full.unwrap().requirements_json.contains(EXCLUSIONS_MEMBER));
}

#[test]
fn retention_compacts_an_old_row_and_compresses_a_sampled_one_once() {
    let rig = rig("decision-detail-old-form");
    let (sampled, plain) = sampled_and_plain();
    for id in [&sampled, &plain] {
        rig.store.record_decision(&decision(id)).unwrap();
    }
    let new_form = columns(&rig.store, &sampled);
    for id in [&sampled, &plain] {
        store_in_old_form(&rig.store, &decision(id));
        assert_full(&rig.store, &decision(id));
    }
    let batch = rig.store.strip_decision_detail(i64::MAX, 20, 8, 7).unwrap();
    assert_eq!((batch.stripped, batch.sampled), (1, 1));

    let input = decision(&plain);
    let compacted = columns(&rig.store, &plain);
    assert_eq!(compacted.stripped_at, Some(7));
    assert_eq!(compacted.detail_z, None);
    assert_eq!(compacted.requirements, input.requirements_json);
    assert_eq!(
        compacted.score,
        compact_score_json(
            &input.score_json,
            input.selected_route_key.as_deref(),
            input.explanation_json.as_deref()
        )
    );
    assert_eq!(
        compacted.quota.as_deref(),
        Some(compact_quota_signal_json(input.quota_signal_json.as_deref().unwrap()).as_str())
    );

    // The sampled row now looks as if it had been recorded in the new form.
    assert_eq!(columns(&rig.store, &sampled), new_form);
    assert_full(&rig.store, &decision(&sampled));
    // Visiting it again changes nothing.
    rig.store
        .with_writer_for_test(|conn| {
            conn.execute("DELETE FROM model_route_decision_detail_cursor", [])
        })
        .unwrap();
    rig.store.strip_decision_detail(i64::MAX, 20, 8, 9).unwrap();
    assert_eq!(columns(&rig.store, &sampled), new_form);
    assert_eq!(columns(&rig.store, &plain), compacted);
}

/// The `model_route_decisions` columns SQLite is asked to read while `f` runs.
fn columns_read(store: &SqliteRouteStateStore, f: impl FnOnce()) -> BTreeSet<String> {
    let read: Arc<Mutex<BTreeSet<String>>> = Arc::default();
    let seen = Arc::clone(&read);
    store
        .store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                if let AuthAction::Read {
                    table_name: "model_route_decisions",
                    column_name,
                } = context.action
                {
                    seen.lock().unwrap().insert(column_name.to_owned());
                }
                Authorization::Allow
            }))
        })
        .unwrap();
    f();
    store
        .store
        .with_conn_mut(|conn| conn.authorizer(Some(crate::connection_store::writer_authorization)))
        .unwrap();
    let read = read.lock().unwrap().clone();
    read
}

#[test]
fn the_plain_lookups_never_read_the_compressed_detail() {
    let rig = rig("decision-detail-columns");
    let mut input = decision("dec-columns");
    input.send_id = Some("send-columns".into());
    rig.store.record_decision(&input).unwrap();
    let by_id = columns_read(&rig.store, || {
        rig.store
            .get_decision_by_id("dec-columns")
            .unwrap()
            .unwrap();
    });
    let by_send = columns_read(&rig.store, || {
        rig.store
            .get_decision_by_send_id("send-columns")
            .unwrap()
            .unwrap();
    });
    let full = columns_read(&rig.store, || assert_full(&rig.store, &input));
    for plain in [&by_id, &by_send] {
        assert!(plain.contains("score_json"), "{plain:?}");
        assert!(!plain.contains("detail_z"), "{plain:?}");
    }
    assert!(full.contains("detail_z"), "{full:?}");
}

/// Counts the warnings logged on this thread while it is the default.
struct Warnings(Arc<AtomicUsize>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn a_detail_that_cannot_be_read_answers_compactly_with_one_warning() {
    let rig = rig("decision-detail-damaged");
    rig.store.record_decision(&decision("dec-damaged")).unwrap();
    let plain = rig
        .store
        .get_decision_by_id("dec-damaged")
        .unwrap()
        .unwrap();
    let good = columns(&rig.store, "dec-damaged").detail_z.unwrap();
    let mut flipped = good.clone();
    let middle = flipped.len() / 2;
    flipped[middle] ^= 0xff;
    let zlib = |json: &[u8]| miniz_oxide::deflate::compress_to_vec_zlib(json, 6);
    // Valid JSON that is one byte over the bound: only its size is wrong.
    let shell = br#"{"score":""}"#.len();
    let too_large = format!(
        r#"{{"score":"{}"}}"#,
        "x".repeat(MAX_DETAIL_BYTES + 1 - shell)
    );
    assert_eq!(too_large.len(), MAX_DETAIL_BYTES + 1);
    let at_the_bound = format!(r#"{{"score":"{}"}}"#, "x".repeat(MAX_DETAIL_BYTES - shell));
    let store_detail = |detail_z: &[u8]| {
        rig.store
            .with_writer_for_test(|conn| {
                conn.execute(
                    "UPDATE model_route_decisions SET detail_z = ?1 WHERE id = 'dec-damaged'",
                    [detail_z],
                )
            })
            .unwrap();
    };
    for (case, detail_z) in [
        ("flipped byte", flipped),
        ("cut short", good[..middle].to_vec()),
        ("empty", Vec::new()),
        ("not JSON", zlib(b"{\"score\":")),
        ("over the bound", zlib(too_large.as_bytes())),
    ] {
        store_detail(&detail_z);
        let warnings = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing::subscriber::set_default(Warnings(Arc::clone(&warnings)));
        let answer = rig
            .store
            .get_decision_with_detail("dec-damaged")
            .unwrap()
            .unwrap();
        drop(subscriber);
        assert_eq!(warnings.load(Ordering::SeqCst), 1, "{case}");
        assert!(answer.detail_unreadable, "{case}");
        assert_eq!(
            DecisionExplainRow {
                detail_unreadable: false,
                ..answer
            },
            plain,
            "{case}"
        );
    }
    store_detail(&zlib(at_the_bound.as_bytes()));
    let answer = rig
        .store
        .get_decision_with_detail("dec-damaged")
        .unwrap()
        .unwrap();
    assert!(!answer.detail_unreadable);
}

#[test]
fn a_continued_decision_carries_the_detail_and_its_retention_stamp() {
    let rig = rig("decision-detail-continued");
    let input = decision("dec-original");
    rig.store.record_decision(&input).unwrap();
    let facts = rig
        .store
        .unbound_decision("dec-original")
        .unwrap()
        .unwrap()
        .facts;
    let link = |previous: &'static str, next: &'static str| {
        let facts = facts.clone();
        rig.store
            .account_transaction(move |tx| {
                tx.link_continued_decision(previous, next, 50, 60, &facts)
            })
            .unwrap();
    };
    link("dec-original", "dec-continued");
    assert_eq!(
        columns(&rig.store, "dec-continued"),
        columns(&rig.store, "dec-original")
    );
    assert_full(
        &rig.store,
        &DecisionInput {
            decision_id: Some("dec-continued".into()),
            ..input
        },
    );

    rig.store.strip_decision_detail(i64::MAX, 0, 8, 7).unwrap();
    link("dec-original", "dec-late");
    let late = columns(&rig.store, "dec-late");
    assert_eq!((late.stripped_at, &late.detail_z), (Some(7), &None));
    assert_eq!(late, columns(&rig.store, "dec-original"));
}

#[test]
fn rows_written_before_the_detail_column_survive_the_upgrade() {
    let scratch = cortexkit_test_support::ScratchDir::new("decision-detail-upgrade");
    let descriptor = descriptor(&scratch);
    let input = decision("dec-before");
    // The real migration chain up to 111, without the column tests add early.
    let chain: Vec<_> = crate::route_state_migrations()
        .into_iter()
        .filter(|migration| migration.version <= 111)
        .collect();
    let old = SqliteRouteStateStore::open_with_migrations(&descriptor, &chain).unwrap();
    old.with_writer_for_test(|conn| {
        assert!(conn
            .prepare("SELECT detail_z FROM model_route_decisions")
            .is_err());
        conn.execute(
            "INSERT INTO model_route_decisions (id, target_agent, requirements_json,
               selected_route_key, score_json, rejected_json, explanation_json,
               quota_signal_json, anchor_version, created_at)
             VALUES (?1, 'mason', ?2, ?3, ?4, '[]', ?5, ?6, 1, 5)",
            params![
                "dec-before",
                input.requirements_json,
                input.selected_route_key,
                input.score_json,
                input.explanation_json,
                input.quota_signal_json
            ],
        )
    })
    .unwrap();
    drop(old);

    let rig = Rig {
        store: SqliteRouteStateStore::open(&descriptor).unwrap(),
        scratch,
    };
    assert_full(&rig.store, &input);
    assert_eq!(
        rig.store.get_decision_by_id("dec-before").unwrap(),
        rig.store.get_decision_with_detail("dec-before").unwrap()
    );
    let version: u32 = rusqlite::Connection::open(rig.scratch.path().join("store.db"))
        .unwrap()
        .query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace = ?1",
            [crate::ROUTE_STATE_NAMESPACE],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        version,
        SqliteRouteStateStore::latest_migration_version_for_test()
    );
}

/// Time to split and compress one large decision, and the size of its detail,
/// at the levels `DETAIL_LEVEL` was chosen from:
/// `cargo test --release -p striatum-store --lib -- --ignored --nocapture
/// measure_detail_compression`.
#[test]
#[ignore = "measurement, not a check"]
fn measure_detail_compression() {
    let input = decision("dec-measured");
    let full = FullScoring {
        requirements_json: &input.requirements_json,
        score_json: &input.score_json,
        quota_signal_json: input.quota_signal_json.as_deref(),
        selected_route_key: input.selected_route_key.as_deref(),
        explanation_json: input.explanation_json.as_deref(),
    };
    println!(
        "recorded JSON: score {} quota {} requirements {} bytes",
        full.score_json.len(),
        full.quota_signal_json.unwrap().len(),
        full.requirements_json.len()
    );
    let levels = [1_u8, 2, 3, 4, 6];
    let mut times = vec![Vec::new(); levels.len()];
    let mut sizes = vec![0; levels.len()];
    // Alternate the levels, so that they share whatever else the machine does.
    for _ in 0..200 {
        for (index, level) in levels.into_iter().enumerate() {
            let started = std::time::Instant::now();
            let stored = split_detail_at_level(full, level);
            times[index].push(started.elapsed().as_secs_f64() * 1000.0);
            sizes[index] = stored.detail_z.unwrap().len();
        }
    }
    for (index, level) in levels.into_iter().enumerate() {
        times[index].sort_by(f64::total_cmp);
        println!(
            "level {level}: {} bytes, median {:.2} ms, p95 {:.2} ms",
            sizes[index], times[index][100], times[index][190]
        );
    }
}
