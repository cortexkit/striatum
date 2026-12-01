use super::{catalog_handler, delivery_loop, fact_stream_advertised, fixture};
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subc_protocol::{Frame, FrameType};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::time::{pause, resume, timeout, timeout_at, Instant};

const KEY: [u8; 32] = [7; 32];
const DAEMON: [u8; 16] = [0; 16];

async fn reply(stream: &mut TcpStream, request: &Frame, body: Value) {
    let response = Frame::build_with_version(
        request.header.ver,
        FrameType::Response,
        request.header.flags,
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &response).await.unwrap();
}

async fn read_request(stream: &mut TcpStream, channel: u16) -> Frame {
    let request = crate::test_daemon::read_application_frame(stream)
        .await
        .unwrap()
        .expect("module request");
    assert_eq!(request.header.ty, FrameType::Request);
    assert_eq!(request.header.channel, channel);
    request
}

async fn accept_route(daemon: &TcpListener, module: &str) -> TcpStream {
    let (stream, _) = daemon.accept().await.unwrap();
    open_route(stream, module).await
}

async fn open_route(mut stream: TcpStream, module: &str) -> TcpStream {
    authenticate_server(&mut stream, &KEY, &DAEMON, "0.40.0", Duration::from_secs(2))
        .await
        .unwrap();
    let open = read_request(&mut stream, 0).await;
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(body["target"]["module_id"], module);
    reply(
        &mut stream,
        &open,
        json!({"op":"route.open","route_channel":7,"route_epoch":3}),
    )
    .await;
    stream
}

#[tokio::test]
async fn unreachable_bus_at_start_polls_insula_after_the_first_dial() {
    let (scratch, live) = fixture();
    let daemon = TcpListener::bind("127.0.0.1:0").await.unwrap();
    // Reserve a port without listening so the kernel refuses every dial and
    // another test cannot start a server at the address.
    let bus = TcpSocket::new_v4().unwrap();
    bus.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let path = scratch.path().join("connection.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({
            "schema": 1,
            "endpoints": [{"host": "127.0.0.1", "port": daemon.local_addr().unwrap().port()}],
            "key": KEY,
            "daemon_id": DAEMON,
            "pid": std::process::id(),
            "daemon_ver": "0.40.0",
        }))
        .unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    assert!(!fact_stream_advertised(&live).await);
    let verify = async {
        let (mut issuer, issue) = timeout(Duration::from_secs(5), async {
            let mut issuer = accept_route(&daemon, "ckbus").await;
            let issue = read_request(&mut issuer, 7).await;
            (issuer, issue)
        })
        .await
        .unwrap_or_else(|_| {
            let cache = live.cache.lock().unwrap();
            panic!(
                "did not receive the credential request: {:?}",
                cache.consumer.last_error
            );
        });
        let body: Value = serde_json::from_slice(&issue.body).unwrap();
        assert_eq!(body["method"], "ckbus.credential");
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 900;
        // Keep the mock daemon's IPC handshakes on the running clock so socket
        // readiness cannot race a timer that Tokio advances while idle.
        pause();
        let issued = Instant::now();
        reply(
            &mut issuer,
            &issue,
            json!({"result": {
                "jwt": "fixture-jwt", "exp": expires, "acct": "box_test",
                "credential_public": "UKEY0", "inbox_prefix": "_INBOX.UKEY0",
                "server_url": format!("nats://{}", bus.local_addr().unwrap()),
            }}),
        )
        .await;
        // Allow a single attempt and the start of the direct connection, not
        // the fifteen-second attach timeout that would mask the SDK's retries.
        let (direct, _) = timeout_at(issued + Duration::from_secs(6), daemon.accept())
            .await
            .expect(
                "Insula usage.get must start after one failed dial, without SDK startup retries",
            )
            .unwrap();
        let error = live.cache.lock().unwrap().consumer.last_error.clone();
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains("IO error")),
            "the issued credential must reach the NATS dial: {error:?}"
        );
        assert!(!fact_stream_advertised(&live).await);
        resume();
        timeout(Duration::from_secs(5), async {
            let mut insula = open_route(direct, "insula").await;
            let poll = read_request(&mut insula, 7).await;
            let body: Value = serde_json::from_slice(&poll.body).unwrap();
            assert_eq!(body["method"], "usage.get");
            reply(&mut insula, &poll, json!({"result": []})).await;
        })
        .await
        .expect("receive the direct Insula usage.get call");
        assert!(!fact_stream_advertised(&live).await);
    };
    tokio::select! {
        () = verify => {},
        () = delivery_loop(path, &live, scratch.path().to_owned(), catalog_handler(&live)) => {
            panic!("quota delivery loop stopped during startup");
        }
    }
}
