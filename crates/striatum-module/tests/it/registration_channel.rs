//! Exercise the real module's private registration channel with a fake daemon.

use std::{
    collections::HashSet,
    path::Path,
    sync::{Arc, Mutex},
};

use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};
use serde::Serialize;
use serde_json::{json, Value};
use subc_os::registration_channel::DAEMON_PID_ENV;
#[cfg(unix)]
use subc_os::registration_channel::{
    registration_socketpair, ChildDescriptorSlots, REGISTRATION_FD_ENV as HANDOFF_ENV,
};
#[cfg(windows)]
use subc_os::registration_channel::{RegistrationPipe, REGISTRATION_PIPE_ENV as HANDOFF_ENV};
use subc_protocol::{
    claim::{
        Claim, ClaimMintReply, ClaimMintRequest, ClaimPresentReply, ClaimPresentRequest,
        ClaimPurpose,
    },
    Flags, Frame, FrameType, ModuleHelloAckBody, Priority,
};
use subc_transport::{authenticate_server, read_frame, write_frame, AuthError, FrameIoError};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    process::Command,
    task::JoinSet,
    time::{timeout, timeout_at, Duration, Instant},
};

use super::routing_child_tests::RoutingChild;
use super::store_template_tests::copy_migrated_store;

const KEY: [u8; 32] = [7; 32];
const DAEMON: [u8; 16] = [0; 16];
const DAEMON_VERSION: &str = "0.50.17";
const NONCE: &str = "legacy-test-nonce";
const LAUNCH_NONCE_ENV: &str = "SUBC_LAUNCH_NONCE";
// A hang detector for a spawned `ck-striatum`, not a speed bound.
const DEADLINE: Duration = Duration::from_secs(60);

struct Rig {
    scratch: ScratchDir,
    tcp: TcpListener,
}

impl Rig {
    async fn new() -> Self {
        let scratch = ScratchDir::new("routing-registration-channel");
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection = scratch.path().join("connection.json");
        super::connection_file::write_private(
            &connection,
            json!({
                "schema": 1,
                "endpoints": [{"host": "127.0.0.1", "port": tcp.local_addr().unwrap().port()}],
                "key": KEY,
                "daemon_id": DAEMON,
                "pid": std::process::id(),
                "daemon_ver": DAEMON_VERSION,
            })
            .to_string()
            .as_bytes(),
        );
        Self { scratch, tcp }
    }

    async fn with_store() -> Self {
        let rig = Self::new().await;
        copy_migrated_store(&rig.scratch);
        rig
    }

    fn command(&self) -> std::process::Command {
        let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        self.command_for(&binary)
    }

    fn command_for(&self, binary: &Path) -> std::process::Command {
        let root = self.scratch.path();
        let mut command = fenced_command(binary, root);
        command
            .current_dir(root)
            .arg("--subc")
            .arg(root.join("connection.json"))
            .env(LAUNCH_NONCE_ENV, NONCE)
            .env(DAEMON_PID_ENV, std::process::id().to_string());
        command
    }

    async fn launch(&self) -> (RoutingChild, impl Stream) {
        self.launch_with_channel(self.command()).await
    }

    #[cfg(unix)]
    async fn launch_with_channel(
        &self,
        mut command: std::process::Command,
    ) -> (RoutingChild, impl Stream) {
        let (peer, inherited, descriptor) = registration_socketpair().unwrap();
        let mut slots = ChildDescriptorSlots::default();
        slots.channel(inherited).unwrap();
        command.env(HANDOFF_ENV, descriptor);
        slots.install(&mut command);
        peer.set_nonblocking(true).unwrap();
        (
            spawn(command),
            tokio::net::UnixStream::from_std(peer).unwrap(),
        )
    }

    #[cfg(windows)]
    async fn launch_with_channel(
        &self,
        mut command: std::process::Command,
    ) -> (RoutingChild, impl Stream) {
        let pipe = RegistrationPipe::new().unwrap();
        command.env(HANDOFF_ENV, pipe.name());
        let child = spawn(command);
        let pid = child.id().unwrap();
        let peer = tokio::task::spawn_blocking(move || {
            pipe.accept_tokio_pipe_server(pid, std::time::Instant::now() + DEADLINE)
        })
        .await
        .unwrap()
        .unwrap_or_else(|error| {
            panic!(
                "routing registration pipe did not connect: {error}\n{}",
                child.stderr()
            )
        });
        (child, peer)
    }

    async fn ack(&self, peer: &mut (impl AsyncWrite + Unpin), hello: &Frame) {
        let storage = striatum_store::dev_descriptor(
            "striatum",
            self.scratch.path().join("store.db").to_str().unwrap(),
        );
        self.ack_storage(peer, hello, Some(serde_json::to_value(storage).unwrap()))
            .await;
    }

    async fn ack_storage(
        &self,
        peer: &mut (impl AsyncWrite + Unpin),
        hello: &Frame,
        storage: Option<Value>,
    ) {
        let ack = ModuleHelloAckBody {
            negotiated_ver: hello.header.ver,
            subc_ops: vec![],
            subc_capabilities: vec![],
            storage,
            machine_id: None,
            resume_token: None,
        };
        reply(peer, hello, FrameType::HelloAck, ack).await;
    }
}

fn spawn(command: std::process::Command) -> RoutingChild {
    RoutingChild::spawn(&mut Command::from(command)).unwrap()
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

async fn auth(peer: &mut (impl Stream + ?Sized)) {
    // The transport takes a sized stream type; the mutable reference is sized.
    let mut peer = peer;
    authenticate(&mut peer).await.unwrap();
}

async fn authenticate(peer: &mut impl Stream) -> Result<(), AuthError> {
    authenticate_server(peer, &KEY, &DAEMON, DAEMON_VERSION, Duration::from_secs(2))
        .await
        .map(|_| ())
}

async fn recv(peer: &mut (impl AsyncRead + Unpin)) -> Frame {
    read_frame(peer).await.unwrap().expect("module frame")
}

async fn reply(
    peer: &mut (impl AsyncWrite + Unpin),
    req: &Frame,
    kind: FrameType,
    body: impl Serialize,
) {
    let h = req.header;
    let frame = Frame::build_with_version(
        h.ver,
        kind,
        h.flags,
        h.channel,
        h.epoch,
        h.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(peer, &frame).await.unwrap();
}

async fn stop(mut child: RoutingChild, peer: &mut (impl AsyncWrite + Unpin), ver: u8) {
    let goodbye = Frame::build_with_version(
        ver,
        FrameType::Goodbye,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        0,
        vec![],
    )
    .unwrap();
    write_frame(peer, &goodbye).await.unwrap();
    let output = timeout(DEADLINE, child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn hello_uses_socketpair_without_launch_nonce_or_tcp_dial() {
    assert_hello_uses_private_channel().await;
}

/// A launch through /proc/self/fd/N gives the process a numeric name. Use
/// a numeric symlink to exercise the same Linux behavior without passing an
/// extra file descriptor through the registration channel.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_process_name_is_restored_before_hello() {
    use std::os::unix::process::CommandExt;

    let rig = Rig::with_store().await;
    let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let link = rig.scratch.path().join("385");
    std::os::unix::fs::symlink(binary.canonicalize().unwrap(), &link).unwrap();
    let mut command = rig.command_for(&link);
    // The service preserves the installed path as argv[0] even when it
    // starts the executable through a numeric file descriptor.
    command.arg0("/example/bin/ck-striatum");
    command.env(subc_protocol::SUBC_MODULE_ID_ENV, "striatum");
    let (child, mut socket) = rig.launch_with_channel(command).await;
    let hello = timeout(DEADLINE, async {
        auth(&mut socket).await;
        recv(&mut socket).await
    })
    .await
    .unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let pid = child.id().unwrap();
    let name = std::fs::read_to_string(format!("/proc/{pid}/comm")).unwrap();
    rig.ack(&mut socket, &hello).await;
    stop(child, &mut socket, hello.header.ver).await;
    assert_eq!(name.trim_end(), "ck-striatum");
}

#[cfg(windows)]
#[tokio::test]
async fn hello_uses_named_pipe_without_launch_nonce_or_tcp_dial() {
    assert_hello_uses_private_channel().await;
}

/// Some versions of the service also set a launch nonce for a module that gets a
/// channel, and others don't. Routing must register through the channel either way.
async fn assert_hello_uses_private_channel() {
    for nonce_is_set in [true, false] {
        let rig = Rig::with_store().await;
        let mut command = rig.command();
        if !nonce_is_set {
            command.env_remove(LAUNCH_NONCE_ENV);
        }
        let (child, mut socket) = rig.launch_with_channel(command).await;
        let hello = timeout(DEADLINE, async {
            tokio::select! {
                _ = rig.tcp.accept() => panic!("module dialed the connection-file endpoint for registration"),
                hello = async { auth(&mut socket).await; recv(&mut socket).await } => hello,
            }
        }).await.unwrap_or_else(|_| panic!("routing did not send private HELLO (nonce set: {nonce_is_set})\n{}", child.stderr()));
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body = serde_json::from_slice::<Value>(&hello.body).unwrap();
        assert_eq!(body["manifest"]["module_id"], "striatum");
        assert!(body.get("launch_nonce").is_none());
        rig.ack(&mut socket, &hello).await;
        stop(child, &mut socket, hello.header.ver).await;
    }
}

#[tokio::test]
async fn broken_channel_fails_instead_of_dialing_tcp() {
    let rig = Rig::new().await;
    let mut command = rig.command();
    command.env(HANDOFF_ENV, "broken");
    let deadline = Instant::now() + DEADLINE;
    let mut child = spawn(command);
    let output = timeout_at(deadline, async {
        tokio::select! {
            _ = rig.tcp.accept() => panic!("module fell back to the TCP endpoint after a broken handoff"),
            output = child.wait_with_output() => output.unwrap(),
        }
    }).await.unwrap_or_else(|_| panic!("routing did not reject broken handoff\n{}", child.stderr()));
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    #[cfg(unix)]
    let reason = "invalid registration metadata";
    #[cfg(windows)]
    let reason = "registration channel is not open";
    assert!(
        stderr.contains(&format!("adopt registration channel: {reason}")),
        "{stderr}"
    );
}

#[tokio::test]
async fn stops_when_the_service_names_no_database() {
    let rig = Rig::new().await;
    let (mut child, mut socket) = rig.launch().await;
    let output = timeout(DEADLINE, async {
        auth(&mut socket).await;
        let hello = recv(&mut socket).await;
        rig.ack_storage(&mut socket, &hello, None).await;
        child.wait_with_output().await.unwrap()
    })
    .await
    .expect("routing kept running without a database");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("the CortexKit service named no place for routing's database"),
        "{stderr}"
    );
    // The child's home, temp and data folders are all below the scratch folder.
    assert_eq!(
        find_stores(rig.scratch.path()),
        Vec::<std::path::PathBuf>::new()
    );
}

fn find_stores(folder: &Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(find_stores(&path));
        } else if path.extension().is_some_and(|extension| extension == "db") {
            found.push(path);
        }
    }
    found
}

#[tokio::test]
async fn legacy_hello_still_dials_tcp_and_presents_launch_nonce() {
    let rig = Rig::with_store().await;
    let mut command = rig.command();
    command.env_remove(HANDOFF_ENV);
    let child = spawn(command);
    let (mut peer, hello) = timeout(DEADLINE, async {
        let (mut peer, _) = rig.tcp.accept().await.unwrap();
        auth(&mut peer).await;
        let hello = recv(&mut peer).await;
        (peer, hello)
    })
    .await
    .unwrap_or_else(|_| panic!("routing did not send legacy HELLO\n{}", child.stderr()));
    assert_eq!(hello.header.ty, FrameType::Hello);
    assert_eq!(
        serde_json::from_slice::<Value>(&hello.body).unwrap()["launch_nonce"],
        NONCE
    );
    rig.ack(&mut peer, &hello).await;
    stop(child, &mut peer, hello.header.ver).await;
}

type Issued = Arc<Mutex<HashSet<String>>>;

async fn mint_claims(peer: &mut Box<dyn Stream>, issued: Issued) {
    let mut next_claim = 0_u128;
    loop {
        let req = recv(peer).await;
        assert_eq!(req.header.ty, FrameType::Request);
        assert_eq!((req.header.channel, req.header.epoch), (0, 0));
        let mint: ClaimMintRequest = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(mint.purpose, ClaimPurpose::SelfConnection);
        next_claim += 1;
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        let token = URL_SAFE_NO_PAD.encode(next_claim.to_be_bytes());
        assert!(issued.lock().unwrap().insert(token.clone()));
        let response = ClaimMintReply::new(Claim::new(token), 0);
        reply(peer, &req, FrameType::Response, response).await;
    }
}

async fn accept_claimed(mut peer: TcpStream, issued: Issued) -> Option<Value> {
    match authenticate(&mut peer).await {
        // An SDK attempt may be cancelled immediately after dial; no framed
        // request used that socket's authority. Windows reports the peer's
        // abort of such a socket as ConnectionAborted (WSAECONNABORTED).
        Err(AuthError::UnexpectedEof { actual: 0, .. }) => return None,
        Err(AuthError::Io { source, .. })
            if matches!(
                source.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            ) =>
        {
            return None
        }
        result => result.unwrap(),
    }
    let first = next_consumer_frame(&mut peer).await?;
    assert_eq!(first.header.ty, FrameType::Request);
    assert_eq!((first.header.channel, first.header.epoch), (0, 0));
    let body: Value = serde_json::from_slice(&first.body).unwrap();
    assert_eq!(
        body["op"], "claim.present",
        "first consumer frame was not claim.present"
    );
    let present: ClaimPresentRequest = serde_json::from_value(body).unwrap();
    assert!(
        issued.lock().unwrap().remove(present.claim.expose_secret()),
        "claim was not minted for this connection or was reused"
    );
    reply(
        &mut peer,
        &first,
        FrameType::Response,
        ClaimPresentReply::new(),
    )
    .await;
    let (req, body) = loop {
        let req = next_consumer_frame(&mut peer).await?;
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        match body["op"].as_str() {
            Some("server.describe") => {
                reply(
                    &mut peer,
                    &req,
                    FrameType::Response,
                    json!({"op":"server.describe", "protocol_ver":req.header.ver,
                    "subc_ops":[],"capabilities":[],"connected_clients":1}),
                )
                .await
            }
            Some("catalog.list") => {
                reply(
                    &mut peer,
                    &req,
                    FrameType::Response,
                    json!({"op":"catalog.list", "generation":1,"modules":[],"subc_ops":[]}),
                )
                .await
            }
            _ => break (req, body),
        }
    };
    if body["op"] == "route.open" && body["target"]["module_id"] == "ckbus" {
        reply(
            &mut peer,
            &req,
            FrameType::Response,
            json!({"op":"route.open", "route_channel":7, "route_epoch":3}),
        )
        .await;
        let call = recv(&mut peer).await;
        let call_body: Value = serde_json::from_slice(&call.body).unwrap();
        assert_eq!(call_body["method"], "ckbus.credential");
        // A terminal refusal moves quota to its Insula fallback without a NATS server.
        reply(
            &mut peer,
            &call,
            FrameType::Error,
            json!({"code":"forbidden", "message":"fixture"}),
        )
        .await;
    } else {
        reply(
            &mut peer,
            &req,
            FrameType::Error,
            json!({"code":"forbidden", "message":"fixture"}),
        )
        .await;
    }
    Some(body)
}

/// Reads the next frame a consumer sends before its route traffic, or `None`
/// once that consumer has gone. A consumer may give up an attempt after
/// presenting its claim. If it closes with one of our replies still unread, the
/// OS resets the connection instead of ending it cleanly (Windows reports an
/// abort), so those mean the same as a clean close here.
async fn next_consumer_frame(peer: &mut TcpStream) -> Option<Frame> {
    match read_frame(peer).await {
        Ok(frame) => frame,
        Err(FrameIoError::Io(source))
            if matches!(
                source.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            ) =>
        {
            None
        }
        Err(error) => panic!("reading a consumer frame: {error:?}"),
    }
}

#[tokio::test]
async fn quota_and_sdk_present_minted_claims_before_route_traffic() {
    let rig = Rig::with_store().await;
    let (child, mut socket) = rig.launch().await;
    let (mut primary, hello): (Box<dyn Stream>, _) = timeout(DEADLINE, async {
        tokio::select! {
            // Let a TCP-registering implementation start so this test fails on
            // its missing consumer claim, not on which transport carried HELLO.
            accepted = rig.tcp.accept() => {
                let (mut peer, _) = accepted.unwrap();
                auth(&mut peer).await;
                let hello = recv(&mut peer).await;
                (Box::new(peer) as Box<dyn Stream>, hello)
            },
            hello = async { auth(&mut socket).await; recv(&mut socket).await } => {
                (Box::new(socket) as Box<dyn Stream>, hello)
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "routing did not send HELLO before claim traffic\n{}",
            child.stderr()
        )
    });
    assert_eq!(hello.header.ty, FrameType::Hello);
    rig.ack(&mut primary, &hello).await;
    let issued: Issued = Arc::default();
    let mut consumers = JoinSet::new();
    let mint = mint_claims(&mut primary, Arc::clone(&issued));
    tokio::pin!(mint);
    let (mut quota, mut sdk) = (false, false);
    let result = timeout(DEADLINE, async {
        while !quota || !sdk {
            tokio::select! {
                () = &mut mint => unreachable!(),
                accepted = rig.tcp.accept() => {
                    consumers.spawn(accept_claimed(accepted.unwrap().0, Arc::clone(&issued)));
                }
                Some(body) = consumers.join_next() => {
                    let Some(body) = body.unwrap() else { continue };
                    if body["op"] == "route.open" {
                        // Quota, catalog and prices belong to the computer, so
                        // these routes need no project folder. One in the shared
                        // temp directory could belong to another user.
                        assert_eq!(body["identity"].get("project_root"), None, "{body}");
                    }
                    quota |= body["op"] == "route.open" && body["target"]["module_id"] == "insula";
                    sdk |= body["op"] == "route.open" && body["target"]["module_id"] == "ckbus";
                }
            }
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "observed claims and route traffic: Insula={quota}, SDK bus={sdk}\n{}",
        child.stderr()
    );
}
