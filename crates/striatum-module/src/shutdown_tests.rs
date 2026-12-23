use super::{spawn_blocking, ActiveWork, Shutdown, WorkName, WORK};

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

/// Only a load that still runs may be left behind at exit. Any later exit must
/// join the runtime, so that the store is closed.
#[tokio::test]
async fn the_load_counts_as_running_until_it_returns_or_panics() {
    for panics in [false, true] {
        let shutdown = Shutdown::default();
        assert!(!shutdown.is_loading());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let load = shutdown.spawn_load(move || {
            let _ = released.recv();
            assert!(!panics, "the load failed");
        });
        assert!(shutdown.is_loading());
        release.send(()).unwrap();
        assert_eq!(load.await.is_err(), panics);
        assert!(!shutdown.is_loading());
    }
}
