use super::{spawn_blocking, ActiveWork, WorkName, WORK};

#[tokio::test]
async fn watchdog_tracks_running_work_until_it_ends() {
    let task = ActiveWork::task("held watchdog test task");
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let job = spawn_blocking(move || {
        started_tx.send(()).unwrap();
        let _ = release_rx.recv();
    });
    started_rx.await.unwrap();
    job.abort();

    fn active() -> (bool, bool) {
        let work = WORK.lock().unwrap();
        let task = work
            .active
            .iter()
            .any(|entry| matches!(entry.1, WorkName::Task("held watchdog test task")));
        let job = work.active.iter().any(
            |entry| matches!(entry.1, WorkName::Blocking(location) if location.file() == file!()),
        );
        (task, job)
    }

    assert_eq!(active(), (true, true));
    drop(task);
    assert_eq!(active(), (false, true));
    release_tx.send(()).unwrap();
    job.await.unwrap();
    assert_eq!(active(), (false, false));
}
