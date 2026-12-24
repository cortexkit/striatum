//! Drive the real module over its authenticated supervisor connection.

use std::{
    io,
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};
use rusqlite::{Connection, OpenFlags};
use serde_json::json;
use striatum_core::{route_state_store::QuotaReadingLogRow, RouteStateStore};
use striatum_store::SqliteRouteStateStore;
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::{io::AsyncWriteExt, net::TcpListener, process::Command, time::timeout};

use super::managed_settings::wait_until_serving;
use super::routing_child_tests::{trace_child_startup, RoutingChild, StartupTrace};

#[tokio::test]
async fn clean_shutdown_on_goodbye_leaves_no_sqlite_sidecars() {
    assert_store_closed(Stop::Goodbye).await;
}

#[tokio::test]
async fn clean_shutdown_on_eof_leaves_no_sqlite_sidecars() {
    assert_store_closed(Stop::Eof).await;
}

#[tokio::test]
async fn clean_shutdown_on_read_error_leaves_no_sqlite_sidecars() {
    assert_store_closed(Stop::ReadError).await;
}

#[derive(Debug)]
enum Stop {
    Goodbye,
    Eof,
    ReadError,
}

async fn assert_store_closed(stop: Stop) {
    let mut startup = StartupTrace::new();
    let scratch = ScratchDir::new("routing-clean-shutdown");
    startup.mark("scratch ready");
    let root = scratch.path();
    let state = root.join("store.db");
    let archive = root.join("history.db");
    let wal_readers = seed_dirty_wals(&state, &archive);
    let connection_file = root.join("connection.json");
    let key = [7_u8; 32];
    let daemon = [0_u8; 16];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    super::connection_file::write_private(
        &connection_file,
        &serde_json::to_vec(&json!({
            "schema": 1,
            "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
            "key": key,
            "daemon_id": daemon,
            "pid": std::process::id(),
            "daemon_ver": "0.40.0",
        }))
        .unwrap(),
    );

    let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    startup.mark("executable staged");
    let mut command = fenced_command(&binary, root);
    trace_child_startup(&mut command);
    let mut module = RoutingChild::spawn(
        Command::from(command)
            .current_dir(root)
            .arg("--subc")
            .arg(&connection_file),
    )
    .expect("start ck-striatum");
    startup.mark("spawn returned");
    let stderr = module.stderr();

    let ready = timeout(Duration::from_secs(10), async {
        let (mut peer, _) = listener.accept().await?;
        startup.mark("TCP accepted");
        authenticate_server(&mut peer, &key, &daemon, "0.40.0", Duration::from_secs(2))
            .await
            .map_err(io::Error::other)?;
        startup.mark("authenticated");
        let hello = read_frame(&mut peer)
            .await
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("expected module HELLO"))?;
        startup.mark("HELLO received");
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ver = hello.header.ver;
        write_frame(
            &mut peer,
            &control_frame(
                ver,
                FrameType::HelloAck,
                serde_json::to_vec(&ModuleHelloAckBody {
                    negotiated_ver: ver,
                    subc_ops: vec![],
                    subc_capabilities: vec![],
                    storage: Some(
                        serde_json::to_value(striatum_store::dev_descriptor(
                            "striatum",
                            state.to_str().unwrap(),
                        ))
                        .unwrap(),
                    ),
                    machine_id: None,
                    resume_token: None,
                })
                .unwrap(),
            ),
        )
        .await
        .map_err(io::Error::other)?;
        startup.mark("HELLO_ACK sent");
        write_frame(&mut peer, &control_frame(ver, FrameType::Ping, vec![]))
            .await
            .map_err(io::Error::other)?;
        startup.mark("PING sent");
        let pong = read_frame(&mut peer)
            .await
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("expected module PONG"))?;
        assert_eq!(pong.header.ty, FrameType::Pong);
        // A goodbye before this point ends the process without closing the store.
        wait_until_serving(&mut peer, ver).await;
        Ok::<_, io::Error>((peer, ver))
    });
    let result = tokio::select! {
        status = module.wait() => Err(format!("ck-striatum exited before serving: {status:?}")),
        ready = ready => match ready {
            Ok(result) => result.map_err(|error| error.to_string()),
            Err(_) => Err("ck-striatum startup timed out".into()),
        },
    };
    let (mut peer, ver) = result.unwrap_or_else(|error| panic!("{error}\n{startup}{stderr}"));
    drop(wal_readers);

    let sidecars = [
        "store.db-wal",
        "store.db-shm",
        "history.db-wal",
        "history.db-shm",
    ];
    assert!(
        state.is_file() && archive.is_file(),
        "expected a split store"
    );
    for name in sidecars {
        assert!(
            root.join(name).metadata().is_ok_and(|file| file.len() > 0),
            "expected non-empty {name} before stop"
        );
    }

    if matches!(stop, Stop::Goodbye) {
        let deadline_ms = (SystemTime::now().duration_since(UNIX_EPOCH).unwrap()
            + Duration::from_secs(30))
        .as_millis();
        let notice = json!({"op": "module.draining", "reason": "stop", "deadline_ms": deadline_ms});
        let frame = control_frame(ver, FrameType::Push, serde_json::to_vec(&notice).unwrap());
        write_frame(&mut peer, &frame).await.unwrap();
    }
    let stop_started = Instant::now();
    match stop {
        Stop::Goodbye => write_frame(&mut peer, &control_frame(ver, FrameType::Goodbye, vec![]))
            .await
            .unwrap(),
        Stop::ReadError => peer.write_all(&[0]).await.unwrap(),
        Stop::Eof => {}
    }
    peer.shutdown().await.unwrap();
    let output = timeout(Duration::from_secs(8), module.wait_with_output())
        .await
        .expect("ck-striatum did not stop")
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    match stop {
        Stop::ReadError => {
            assert!(!output.status.success());
            assert!(stderr.contains("unexpected EOF"), "{stderr}");
        }
        // The service would leave routing stopped after a successful exit.
        Stop::Eof => {
            assert_eq!(output.status.code(), Some(1), "{stderr}");
            assert!(stderr.contains("without a goodbye"), "{stderr}");
        }
        Stop::Goodbye => {
            assert!(output.status.success(), "{}: {stderr}", output.status);
        }
    }
    eprintln!("{stop:?} to process exit: {:?}", stop_started.elapsed());

    // Do not open either database after reaping: SQLite could remove sidecars
    // during recovery and conceal a shutdown that never closed the store.
    let remaining: Vec<_> = sidecars
        .into_iter()
        .filter(|name| root.join(name).exists())
        .collect();
    assert!(remaining.is_empty(), "clean shutdown left {remaining:?}");
}

fn seed_dirty_wals(state: &Path, archive: &Path) -> [Connection; 2] {
    // The store now empties the migration WAL at open, so seed writer frames before launch.
    let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "striatum",
        state.to_str().unwrap(),
    ))
    .unwrap();
    let readers = [state, archive].map(|path| {
        let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM sqlite_schema;")
            .unwrap();
        reader
    });
    assert_eq!(
        store
            .append_quota_readings(&[QuotaReadingLogRow {
                account_key: "fixture/account".into(),
                window_key: "window".into(),
                observed_at: 1,
                used_percent: 15.0,
                raw_used_percent: None,
                resets_at: None,
                window_minutes: Some(60),
                banked_credit_count: None,
                fetched_at: None,
                stale: None,
            }])
            .unwrap(),
        1
    );
    assert_eq!(store.move_history_batch(2 * 60 * 60 * 1000).unwrap(), 1);
    drop(store);
    readers
}

fn control_frame(ver: u8, ty: FrameType, body: Vec<u8>) -> Frame {
    Frame::build_with_version(
        ver,
        ty,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        0,
        body,
    )
    .unwrap()
}
