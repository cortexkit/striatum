use super::{fixture, snapshot, Insula, LiveQuota};
use crate::routing_v1::runners::observe_quota_module;
use crate::tests::{health_report_for_with_credentials, mapped_broca_credentials};
use crate::{HealthStatus, ModuleControlResponse, QUOTA_STALE_AFTER_MS};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::{Frame, FrameType};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};

const KEY: [u8; 32] = [7; 32];
const DAEMON: [u8; 16] = [0; 16];

#[derive(Clone, Copy)]
enum Mode {
    Healthy,
    Removed,
    UnknownModule,
    RefreshFailure,
}

fn error(code: &str, message: &str) -> (FrameType, Value) {
    (FrameType::Error, json!({"code": code, "message": message}))
}

async fn serve(mut stream: TcpStream, mode: Arc<Mutex<Mode>>) {
    authenticate_server(&mut stream, &KEY, &DAEMON, "0.40.0", Duration::from_secs(2))
        .await
        .unwrap();
    while let Some(request) = crate::test_daemon::read_application_frame(&mut stream)
        .await
        .unwrap()
    {
        if request.header.ty == FrameType::Goodbye {
            return;
        }
        assert_eq!(request.header.ty, FrameType::Request);
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let mode = *mode.lock().unwrap();
        let (ty, body) = match body["op"].as_str().or_else(|| body["method"].as_str()) {
            Some("route.open") => {
                assert_eq!(body["target"]["module_id"], "insula");
                match mode {
                    Mode::Removed => error(
                        "module_removed",
                        "module insula was removed 19228333 ms ago",
                    ),
                    Mode::UnknownModule => error("unknown_module", "unknown module insula"),
                    Mode::Healthy | Mode::RefreshFailure => (
                        FrameType::Response,
                        json!({
                            "op": "route.open", "route_channel": 7, "route_epoch": 3,
                        }),
                    ),
                }
            }
            Some("usage.get") => match mode {
                Mode::Healthy => (
                    FrameType::Response,
                    json!({"result": [{
                        "provider": "fixture", "usage": {"primary": {"usedPercent": 10.0}},
                    }]}),
                ),
                Mode::RefreshFailure => error("unavailable", "quota backend unavailable"),
                _ => error("route_not_found", "quota route is no longer open"),
            },
            other => panic!("unexpected request {other:?}: {body}"),
        };
        let reply = Frame::build_with_version(
            request.header.ver,
            ty,
            request.header.flags,
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(&mut stream, &reply).await.unwrap();
    }
}

async fn run(mode: Mode, check: impl AsyncFnOnce(&mut Insula, &LiveQuota, &Mutex<Mode>)) {
    let (scratch, live) = fixture();
    let daemon = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = scratch.path().join("connection.json");
    std::fs::write(
        &path,
        json!({
            "schema": 1,
            "endpoints": [{"host": "127.0.0.1", "port": daemon.local_addr().unwrap().port()}],
            "key": KEY, "daemon_id": DAEMON, "pid": std::process::id(), "daemon_ver": "0.40.0",
        })
        .to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mode = Arc::new(Mutex::new(mode));
    let clients = async {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                result = daemon.accept() => {
                    tasks.spawn(serve(result.unwrap().0, mode.clone()));
                }
                Some(result) = tasks.join_next() => result.unwrap(),
            }
        }
    };
    let mut source = Insula::new(path, scratch.path().to_owned());
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(30), check(&mut source, &live, &mode)) => {
            result.expect("quota health fixture did not finish");
        }
        () = clients => unreachable!(),
    }
}

async fn health(live: &LiveQuota) -> (HealthStatus, Option<String>) {
    let cache = live.cache.lock().unwrap().clone();
    let ModuleControlResponse::HealthCheck { status, detail, .. } =
        health_report_for_with_credentials(cache, &mapped_broca_credentials("anthropic")).await
    else {
        panic!("expected a health.check response");
    };
    (status, detail)
}

async fn was_present_then_absent(end: Mode) {
    run(Mode::Healthy, async |source, live, mode| {
        // A catalog read can still say running just before route.open is refused.
        observe_quota_module(
            &json!([{"module_id": "insula", "state": "running"}]),
            &live.cache,
        );
        assert!(snapshot(source, live).await);
        assert_eq!(live.cache.lock().unwrap().windows.len(), 1);
        assert_eq!(health(live).await, (HealthStatus::Ok, None));

        *mode.lock().unwrap() = end;
        // The reused route fails first; the next poll must open a new route.
        assert!(!snapshot(source, live).await);
        assert!(!snapshot(source, live).await);
        {
            let mut cache = live.cache.lock().unwrap();
            assert_eq!(cache.windows.len(), 1);
            cache.refreshed_at_ms -= QUOTA_STALE_AFTER_MS + 60_000;
        }

        assert_eq!(
            health(live).await,
            (HealthStatus::Ok, Some("no quota module".into()))
        );

        *mode.lock().unwrap() = Mode::RefreshFailure;
        assert!(!snapshot(source, live).await);
        assert_eq!(health(live).await.0, HealthStatus::Degraded);
    })
    .await;
}

#[tokio::test]
async fn quota_health_stays_ok_after_route_open_reports_module_removed() {
    was_present_then_absent(Mode::Removed).await;
}

#[tokio::test]
async fn quota_health_stays_ok_after_route_open_reports_unknown_module() {
    was_present_then_absent(Mode::UnknownModule).await;
}

#[tokio::test]
async fn quota_health_stays_ok_when_catalog_entry_disappears_or_stops() {
    run(Mode::Healthy, async |source, live, _| {
        assert!(snapshot(source, live).await);
        live.cache.lock().unwrap().refreshed_at_ms -= QUOTA_STALE_AFTER_MS + 60_000;
        for modules in [
            json!([]),
            json!([{"module_id": "insula", "state": "stopped"}]),
        ] {
            observe_quota_module(&modules, &live.cache);
            assert_eq!(
                health(live).await,
                (HealthStatus::Ok, Some("no quota module".into())),
                "{modules}"
            );
        }
        // Older daemons only list running modules and omit the state field.
        observe_quota_module(&json!([{"module_id": "insula"}]), &live.cache);
        assert_eq!(health(live).await.0, HealthStatus::Degraded);
    })
    .await;
}

#[tokio::test]
async fn quota_health_stays_ok_when_module_was_never_installed() {
    run(Mode::UnknownModule, async |source, live, _| {
        observe_quota_module(&json!([]), &live.cache);
        assert!(!snapshot(source, live).await);
        assert_eq!(
            health(live).await,
            (HealthStatus::Ok, Some("no quota module".into()))
        );
    })
    .await;
}

#[tokio::test]
async fn quota_health_degrades_when_running_module_refresh_fails() {
    run(Mode::Healthy, async |source, live, mode| {
        observe_quota_module(
            &json!([{"module_id": "insula", "state": "running"}]),
            &live.cache,
        );
        assert!(snapshot(source, live).await);
        *mode.lock().unwrap() = Mode::RefreshFailure;
        assert!(!snapshot(source, live).await);

        let (status, detail) = health(live).await;
        assert_eq!(status, HealthStatus::Degraded);
        assert!(detail.unwrap().contains("quota backend unavailable"));

        live.cache.lock().unwrap().refreshed_at_ms -= QUOTA_STALE_AFTER_MS + 60_000;
        let (status, detail) = health(live).await;
        assert_eq!(status, HealthStatus::Degraded);
        assert!(detail.unwrap().starts_with("quota snapshot stale:"));
    })
    .await;
}
