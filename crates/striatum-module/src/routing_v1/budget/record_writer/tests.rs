use super::*;
use cortexkit_test_support::ScratchDir;
use std::{sync::Mutex, time::Duration};
use tokio::{sync::oneshot, time::timeout};

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Check enqueue while the writer is blocked on this lock.
async fn budget_record_enqueue_returns_while_writer_needs_state_lock() {
    let scratch = ScratchDir::new("budget-record-writer");
    let desc =
        striatum_store::dev_descriptor("routing", scratch.path().join("db").to_string_lossy());
    let store = Arc::new(SqliteRouteStateStore::open(&desc).unwrap());
    crate::account_state::initialize(&store).unwrap();
    let state = Arc::new(Mutex::new(super::super::State::default()));
    let guard = state.lock().unwrap();
    let writer_state = state.clone();
    let (entered, waiting) = oneshot::channel();
    let mut entered = Some(entered);
    let blocked = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            if let Some(entered) = entered.take() {
                let _ = entered.send(());
            }
            drop(writer_state.lock().unwrap());
            Ok(())
        })
        .unwrap();

    let deadline = Duration::from_secs(2);
    timeout(deadline, waiting)
        .await
        .expect("account writer did not enter the command")
        .unwrap();
    let flight = Arc::new(Arc::new(tokio::sync::Mutex::new(())).lock_owned().await);
    let queue_store = store.clone();
    let queued = timeout(
        deadline,
        tokio::task::spawn_blocking(move || {
            queue(
                &queue_store,
                AccountCommandKind::Repair,
                &flight,
                |_| Ok(42),
                |_| {},
            )
        }),
    )
    .await;
    // Release the writer even on timeout so shutting down the runtime cannot hang.
    drop(guard);
    let job = queued
        .expect("enqueue waited for the account writer")
        .unwrap()
        .unwrap();
    assert_eq!(timeout(deadline, job).await.unwrap().unwrap().unwrap(), 42);
    blocked.wait().unwrap();
}
