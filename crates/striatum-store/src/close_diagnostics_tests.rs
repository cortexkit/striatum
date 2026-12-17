use super::{SqliteRouteStateStore, StoreCloseProgress};
use cortexkit_test_support::ScratchDir;
use rusqlite::{Connection, OpenFlags};

#[test]
fn split_store_close_reports_checkpoints_and_handle_drop_order() {
    let scratch = ScratchDir::new("store-close-steps");
    let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
        "test",
        scratch.path().join("store.db").to_str().unwrap(),
    ))
    .unwrap();
    let progress = StoreCloseProgress::default();
    store.close_with_progress(&progress);

    let progress = progress.0.lock().unwrap();
    assert!(progress.current.is_none());
    let steps: Vec<_> = progress.finished.iter().map(|step| step.name).collect();
    assert_eq!(
        steps,
        [
            "flush routing call counts",
            "join account writer",
            "close attached history reader",
            "checkpoint history through history writer",
            "checkpoint state through maintenance connection",
            "close state writer and reader pool",
            "release account state",
            "close maintenance connection",
            "close history writer and reader pool",
            "release remaining store fields",
        ]
    );
    let reader = progress.finished[2].to_string();
    assert!(
        reader.contains("[archive detach=") && reader.contains(", main close="),
        "{reader}"
    );
    assert_eq!(progress.finished[3].checkpoint.unwrap().busy, 0);
    assert_eq!(progress.finished[4].checkpoint.unwrap().busy, 0);
}

#[test]
fn state_close_reports_incoming_wal_size_and_checkpoint_result() {
    let scratch = ScratchDir::new("state-close-wal-size");
    let path = scratch.path().join("store.db");
    let store = SqliteRouteStateStore::open(&crate::dev_descriptor("test", path.to_str().unwrap()))
        .unwrap();
    let page_bytes: u64 = store
        .store
        .with_conn(|conn| {
            conn.pragma_query_value(None, "page_size", |row| crate::sql_integer::get_u64(row, 0))
        })
        .unwrap();

    // Pin the empty WAL snapshot so TRUNCATE reports the pending frames instead
    // of resetting the counters to zero after a successful checkpoint.
    let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM sqlite_schema;")
        .unwrap();
    store
        .record_routing_call("route.explain", "test", "test")
        .unwrap();
    assert_eq!(store.flush_routing_calls().unwrap(), 1);
    let wal_bytes = scratch
        .path()
        .join("store.db-wal")
        .metadata()
        .unwrap()
        .len();
    let (header_bytes, frame_bytes) = (32, 24 + page_bytes);
    assert!(wal_bytes >= header_bytes + frame_bytes);
    assert_eq!((wal_bytes - header_bytes) % frame_bytes, 0);
    let wal_frames = (wal_bytes - header_bytes) / frame_bytes;

    let progress = StoreCloseProgress::default();
    store.close_with_progress(&progress);
    reader.execute_batch("COMMIT").unwrap();
    let snapshot = progress.snapshot().unwrap();
    let state_step = snapshot
        .split("; ")
        .find(|step| step.starts_with("finished: checkpoint state through maintenance connection"))
        .expect(&snapshot);
    assert!(
        state_step.contains(&format!(
            "[WAL bytes before checkpoint={wal_bytes}] [busy=1, WAL frames={wal_frames}, backfilled=0]"
        )),
        "{state_step}"
    );
}
