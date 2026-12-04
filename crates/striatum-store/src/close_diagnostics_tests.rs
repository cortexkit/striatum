use super::{SqliteRouteStateStore, StoreCloseProgress};
use cortexkit_test_support::ScratchDir;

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
    assert_eq!(progress.finished[3].checkpoint.unwrap().busy, 0);
    assert_eq!(progress.finished[4].checkpoint.unwrap().busy, 0);
}
