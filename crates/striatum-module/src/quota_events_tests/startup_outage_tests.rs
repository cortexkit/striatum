use super::{catalog_handler, delivery_loop, fact_stream_advertised, fixture};
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subc_protocol::{Frame, FrameType};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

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
    let bus = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
        let mut issuer = accept_route(&daemon, "ckbus").await;
        let issue = read_request(&mut issuer, 7).await;
        let body: Value = serde_json::from_slice(&issue.body).unwrap();
        assert_eq!(body["method"], "ckbus.credential");
        let expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 900;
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
        let (dial, _) = tokio::select! {
            biased;
            result = daemon.accept() => {
                result.unwrap();
                panic!("direct route opened before the first NATS dial failed");
            }
            result = bus.accept() => result.unwrap(),
        };
        // Reset the first connection before any NATS greeting. Unlike dialing
        // an unlistened port, the test controls when the connection fails.
        dial.set_zero_linger().unwrap();
        drop(dial);

        let direct = async {
            let mut insula = accept_route(&daemon, "insula").await;
            let poll = read_request(&mut insula, 7).await;
            (insula, poll)
        };
        // Routing's reconnect loop can't redial while the first usage.get is
        // in flight. A second connection before that call is a bus client retry.
        let (mut insula, poll) = tokio::select! {
            biased;
            result = bus.accept() => {
                result.unwrap();
                panic!("SDK retried the NATS dial before Insula usage.get");
            }
            result = direct => result,
        };
        let body: Value = serde_json::from_slice(&poll.body).unwrap();
        assert_eq!(body["method"], "usage.get");
        let error = live.cache.lock().unwrap().consumer.last_error.clone();
        assert!(
            error
                .as_deref()
                .is_some_and(|error| error.contains("IO error")),
            "the NATS dial must fail with a transport error: {error:?}"
        );
        assert!(!fact_stream_advertised(&live).await);
        reply(&mut insula, &poll, json!({"result": []})).await;
    };
    let (_wake, _publisher, bus_slot) = crate::preferences_changed::channel();
    tokio::select! {
        result = timeout(Duration::from_secs(30), verify) => {
            result.expect("startup outage fixture did not finish");
        }
        () = delivery_loop(path, &live, scratch.path().to_owned(), catalog_handler(&live), bus_slot) => {
            panic!("quota delivery loop stopped during startup");
        }
    }
}
