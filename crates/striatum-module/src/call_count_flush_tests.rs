use std::sync::Arc;
use std::time::Duration;

use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

use super::{flush_call_counts, flush_call_counts_loop};

#[tokio::test(start_paused = true)]
async fn quiet_call_counts_are_already_persisted_at_shutdown() {
    let scratch = ScratchDir::new("quiet-call-counts");
    let path = scratch.path().join("store.db");
    let wal = scratch.path().join("store.db-wal");
    let descriptor = dev_descriptor("quiet-call-counts", path.to_str().unwrap());
    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    let commits = store.writer_commit_count_for_test();
    let observer = Connection::open(&path).unwrap();
    let persisted = |conn: &Connection| {
        conn.query_row(
            "SELECT COALESCE(sum(calls),0) FROM routing_call_count",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    let worker = tokio::spawn(flush_call_counts_loop(
        Arc::clone(&store),
        Duration::from_secs(30),
    ));
    tokio::task::yield_now().await;
    for _ in 0..3 {
        store
            .record_routing_call("route.explain", "legacy", "test")
            .unwrap();
    }
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(persisted(&observer), 0);
    tokio::time::timeout(Duration::from_secs(2), async {
        while persisted(&observer) != 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the idle counts must reach SQLite before the retry timer or shutdown");
    worker.abort();
    let _ = worker.await;
    // The observer can see the commit before the flusher releases the writer.
    // Take the flush guard before sampling its counters.
    assert_eq!(store.routing_call_counts().unwrap().counts[0].calls, 3);

    let wal_bytes = std::fs::metadata(&wal).unwrap().len();
    let acquisitions = store.writer_acquisition_count_for_test();
    assert_eq!(
        store.writer_commit_count_for_test(),
        commits + 1,
        "one commit for all three calls"
    );
    flush_call_counts(Arc::clone(&store)).await;
    assert_eq!(
        store.writer_commit_count_for_test(),
        commits + 1,
        "no extra commit at shutdown"
    );
    assert_eq!(store.writer_acquisition_count_for_test(), acquisitions);
    assert_eq!(std::fs::metadata(wal).unwrap().len(), wal_bytes);

    store
        .record_routing_call("route.explain", "legacy", "test")
        .unwrap();
    assert_eq!(persisted(&observer), 3);
    flush_call_counts(Arc::clone(&store)).await;
    assert_eq!(store.writer_commit_count_for_test(), commits + 2);
    drop(observer);
    drop(store);
    assert_eq!(persisted(&Connection::open(path).unwrap()), 4);
}
