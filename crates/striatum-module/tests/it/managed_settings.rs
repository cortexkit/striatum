//! Drive the routing binary with the daemon's channel-0 settings exchanges.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};
use serde_json::{json, Value};
use subc_client_rs::config::{ConfigLayer, ConfigLayerSnapshot, CONFIG_GATE_CAPABILITY};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::{
    net::{TcpListener, TcpStream},
    process::Command,
    time::timeout,
};

use super::routing_child_tests::{trace_child_startup, RoutingChild, StartupTrace};
use super::store_template_tests::copy_migrated_store;

// A hang detector for a spawned `ck-striatum`, not a speed bound.
pub(super) const DEADLINE: Duration = Duration::from_secs(60);
const CHANNEL: u16 = 317;
const EPOCH: u32 = 42;

struct Rig {
    peer: TcpStream,
    child: RoutingChild,
    hello_control_ops: Value,
    ver: u8,
    config: PathBuf,
    startup: StartupTrace,
    _scratch: ScratchDir,
}

impl Rig {
    async fn start(cap: bool, file: &str) -> Self {
        Self::start_with(cap, file, |_| {}).await
    }

    async fn start_with(cap: bool, file: &str, prepare: impl FnOnce(&Path)) -> Self {
        let mut startup = StartupTrace::new();
        let scratch = ScratchDir::new("routing-settings-wire");
        startup.mark("scratch ready");
        let root = scratch.path();
        copy_migrated_store(root);
        prepare(root);
        let xdg = root.join("conf");
        let config = xdg.join("cortexkit").join("striatum.jsonc");
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        std::fs::write(&config, file).unwrap();
        let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        Self::launch(scratch, cap, &binary, startup).await
    }

    async fn launch(scratch: ScratchDir, cap: bool, binary: &Path, startup: StartupTrace) -> Self {
        Self::launch_at(scratch, cap, binary, startup, Path::new("")).await
    }

    async fn launch_at(
        scratch: ScratchDir,
        cap: bool,
        binary: &Path,
        mut startup: StartupTrace,
        data_dir: &Path,
    ) -> Self {
        let root = scratch.path();
        let xdg = root.join("conf");
        let config = xdg.join("cortexkit").join("striatum.jsonc");
        startup.mark("executable staged");
        let mut command = fenced_command(binary, root);
        command
            .env("XDG_CONFIG_HOME", &xdg)
            .env_remove("SUBC_MODULE_ID");
        if let Some(log) = std::env::var_os("STRIATUM_LOG") {
            command.env("STRIATUM_LOG", log);
        }
        let capabilities = if cap {
            vec![CONFIG_GATE_CAPABILITY.into()]
        } else {
            vec![]
        };
        let (child, peer, hello) =
            launch_with_ack(&root.join(data_dir), command, capabilities, &mut startup).await;
        Self {
            peer,
            child,
            hello_control_ops: body(&hello)["control_ops"].clone(),
            ver: hello.header.ver,
            config,
            startup,
            _scratch: scratch,
        }
    }

    async fn send(&mut self, kind: FrameType, corr: u64, body: Value) {
        self.send_on(kind, 0, 0, corr, body).await;
    }

    async fn send_on(&mut self, kind: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) {
        let bytes = if body.is_null() {
            vec![]
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let frame = Frame::build_with_version(
            self.ver,
            kind,
            Flags::new(false, Priority::Passive, false),
            channel,
            epoch,
            corr,
            bytes,
        )
        .unwrap();
        write_frame(&mut self.peer, &frame).await.unwrap();
    }

    async fn ping(&mut self) {
        self.send(FrameType::Ping, 800, Value::Null).await;
        let frame = self.receive(DEADLINE, "module did not reply to PING").await;
        assert_eq!((frame.header.ty, frame.header.corr), (FrameType::Pong, 800));
    }

    async fn receive(&mut self, deadline: Duration, on_timeout: &str) -> Frame {
        let result = timeout(deadline, read_frame(&mut self.peer)).await;
        expect_frame(result, on_timeout, &self.startup, &self.child)
    }

    async fn request(&mut self, op: &str) -> Frame {
        self.request_within(op, DEADLINE).await
    }

    async fn request_within(&mut self, op: &str, deadline: Duration) -> Frame {
        let frame = self
            .receive(deadline, &format!("module did not send {op}"))
            .await;
        assert_eq!(
            (frame.header.ty, frame.header.channel, frame.header.epoch),
            (FrameType::Request, 0, 0)
        );
        assert_eq!(body(&frame)["op"], op);
        frame
    }

    async fn declare(&mut self) -> Frame {
        let declare = self.request("config.declare").await;
        self.assert_review_advertised();
        let declaration = body(&declare);
        let schema: Value =
            serde_json::from_str(include_str!("../../routing-config.schema.json")).unwrap();
        assert_eq!(declaration["user_file"], self.config.to_str().unwrap());
        assert_eq!(declaration["schema"], schema);
        assert_eq!(declaration["project_dirs"], json!([]));
        declare
    }

    fn assert_review_advertised(&self) {
        assert_eq!(
            self.hello_control_ops,
            json!(["health.check", "config.review"]),
            "HELLO advertised the wrong control ops"
        );
    }

    /// Bind as the person, who may ask about any decision.
    async fn bind(&mut self) {
        self.bind_as(json!({"kind":"direct"})).await;
    }

    async fn bind_as(&mut self, principal: Value) {
        let bind = json!({
            "op": "route.bind", "route_channel": CHANNEL, "epoch": EPOCH,
            "target": {"kind": "management_surface", "module_id": "striatum"},
            "identity": {"project_root": self._scratch.path(), "harness": "test", "session": "settings"},
            "principal": principal
        });
        self.send(FrameType::Request, 81, bind).await;
        let frame = self.receive(DEADLINE, "module did not reply to bind").await;
        assert_eq!(
            (frame.header.ty, frame.header.corr),
            (FrameType::Response, 81)
        );
    }

    async fn explain_missing(&mut self) -> Value {
        self.send_on(
            FrameType::Request,
            CHANNEL,
            EPOCH,
            82,
            json!({
                "method": "route.explain", "params": {"decisionID": "absent"}
            }),
        )
        .await;
        let frame = self
            .receive(DEADLINE, "module did not reply to explain")
            .await;
        assert_eq!((frame.header.ty, frame.header.corr), (FrameType::Error, 82));
        body(&frame)
    }

    async fn finish(self) -> String {
        self.stop().await.1
    }

    async fn stop(mut self) -> (ScratchDir, String) {
        self.send(FrameType::Goodbye, 0, Value::Null).await;
        let output = timeout(DEADLINE, self.child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{stderr}");
        // Set STRIATUM_LOG=striatum::shutdown=debug to also time successful exits.
        for line in stderr.lines().filter(|line| {
            line.starts_with("DEBUG shutdown phase completed ")
                || line.starts_with("DEBUG SQLite close step completed: ")
        }) {
            eprintln!("{line}");
        }
        (self._scratch, stderr)
    }
}

mod damaged_store_startup_tests;
mod release_upgrade_tests;

pub(super) const KEY: [u8; 32] = [7; 32];
pub(super) const DAEMON_ID: [u8; 16] = [0; 16];

pub(super) async fn launch_with_ack(
    root: &Path,
    command: std::process::Command,
    capabilities: Vec<String>,
    startup: &mut StartupTrace,
) -> (RoutingChild, TcpStream, Frame) {
    let (child, peer, hello, _) = launch_with_listener(root, command, capabilities, startup).await;
    (child, peer, hello)
}

/// Like [`launch_with_ack`], and keeps the daemon's listener for the
/// connections the module opens to reach other modules.
pub(super) async fn launch_with_listener(
    root: &Path,
    mut command: std::process::Command,
    capabilities: Vec<String>,
    startup: &mut StartupTrace,
) -> (RoutingChild, TcpStream, Frame, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (key, daemon) = (KEY, DAEMON_ID);
    static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(0);
    let seq = NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed);
    let connection = root.join(format!("connection-{seq}.json"));
    let metadata = json!({
        "schema": 1,
        "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
        "key": key,
        "daemon_id": daemon,
        "pid": std::process::id(),
        "daemon_ver": "0.50.17"
    })
    .to_string();
    super::connection_file::write_private(&connection, metadata.as_bytes());
    trace_child_startup(&mut command);
    let mut child = RoutingChild::spawn(
        Command::from(command)
            .current_dir(root)
            .arg("--subc")
            .arg(&connection),
    )
    .unwrap();
    startup.mark("spawn returned");
    let (mut peer, _) = tokio::select! {
        accepted = timeout(DEADLINE, listener.accept()) => accepted
            .unwrap_or_else(|_| panic!("routing did not connect\n{startup}{}", child.stderr()))
            .unwrap(),
        stopped = child.wait() => {
            let output = child.wait_with_output().await.unwrap();
            panic!("routing stopped before connecting: {stopped:?}\n{startup}{}", String::from_utf8_lossy(&output.stderr));
        },
    };
    startup.mark("TCP accepted");
    authenticate_server(&mut peer, &key, &daemon, "0.50.17", Duration::from_secs(2))
        .await
        .unwrap_or_else(|error| {
            panic!(
                "routing authentication failed: {error}\n{startup}{}",
                child.stderr()
            )
        });
    startup.mark("authenticated");
    let hello = expect_frame(
        timeout(DEADLINE, read_frame(&mut peer)).await,
        "module did not send HELLO",
        startup,
        &child,
    );
    startup.mark("HELLO received");
    assert_eq!(hello.header.ty, FrameType::Hello);
    let ver = hello.header.ver;
    let ack = ModuleHelloAckBody {
        negotiated_ver: ver,
        subc_ops: vec![],
        subc_capabilities: capabilities,
        storage: Some(
            serde_json::to_value(striatum_store::dev_descriptor(
                "striatum",
                root.join("store.db").to_str().unwrap(),
            ))
            .unwrap(),
        ),
        machine_id: None,
        resume_token: None,
    };
    let ack = Frame::build_with_version(
        ver,
        FrameType::HelloAck,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        hello.header.corr,
        serde_json::to_vec(&ack).unwrap(),
    )
    .unwrap();
    write_frame(&mut peer, &ack).await.unwrap();
    startup.mark("HELLO_ACK sent");
    (child, peer, hello, listener)
}

fn expect_frame<E: std::fmt::Display>(
    result: Result<Result<Option<Frame>, E>, tokio::time::error::Elapsed>,
    on_timeout: &str,
    startup: &StartupTrace,
    child: &RoutingChild,
) -> Frame {
    let message = match result {
        Ok(Ok(Some(frame))) => return frame,
        Ok(Ok(None)) => "module closed connection".into(),
        Ok(Err(error)) => error.to_string(),
        Err(_) => on_timeout.into(),
    };
    panic!("{message}\n{startup}{}", child.stderr());
}

/// Wait until routing handles requests. It answers PING and binds much earlier,
/// while it still loads its saved state.
pub(super) async fn wait_until_serving(peer: &mut TcpStream, ver: u8) {
    timeout(DEADLINE, async {
        loop {
            let health = health(peer, ver).await;
            match health["metrics"]["serving"].as_bool() {
                Some(true) => return,
                Some(false) => tokio::time::sleep(Duration::from_millis(20)).await,
                None => panic!("the health report doesn't say whether routing serves: {health}"),
            }
        }
    })
    .await
    .expect("routing did not start serving");
}

pub(super) async fn health(peer: &mut TcpStream, ver: u8) -> Value {
    let request = Frame::build_with_version(
        ver,
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        80,
        br#"{"op":"health.check"}"#.to_vec(),
    )
    .unwrap();
    write_frame(peer, &request).await.unwrap();
    let reply = recv(peer).await;
    assert_eq!(
        (reply.header.ty, reply.header.corr),
        (FrameType::Response, 80)
    );
    body(&reply)
}

async fn recv(peer: &mut TcpStream) -> Frame {
    timeout(DEADLINE, read_frame(peer))
        .await
        .expect("module did not reply")
        .unwrap()
        .expect("module closed connection")
}

fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.body).unwrap()
}

fn assert_settings_source(logs: &str, expected: &str) {
    let sources: Vec<_> = logs
        .lines()
        .filter_map(|line| line.strip_prefix("[striatum] settings source: "))
        .collect();
    assert_eq!(sources, [expected], "{logs}");
}

macro_rules! vector {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/config_gate/",
            $name,
            ".json"
        )))
        .unwrap()
    };
}

mod fleet_layer_tests;

#[tokio::test]
async fn capable_daemon_gets_a_declaration_without_a_startup_flag() {
    let mut rig = Rig::start(true, "{}").await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Response,
        declare.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    rig.request("config.get").await;
    rig.ping().await;
    assert_settings_source(
        &rig.finish().await,
        "managed (daemon advertised config.gate)",
    );
}

/// Repeat a granted admission that was sent before the settings arrived.
/// Returns its answer, the recorded one, and whether it came too early.
async fn repeat_admission_before_settings(trust: Option<&[u8]>) -> (Frame, Value, bool) {
    use cortexkit_role_routing::account::{
        parse_account_for_request_serving, Account, AccountForAnswer, AccountPin, AccountReason,
        AccountReasonCode, Admission,
    };
    use sha2::{Digest, Sha256};
    use striatum_store::{
        dev_descriptor, AccountAdmissionRow, AccountAffinityRow, AccountPinRow,
        SqliteRouteStateStore, V1Recorded,
    };

    const RUNNER: &str = "settings-test-runner";
    const ACCOUNT: &str = "account";
    const CREDENTIAL: &str = "apikey:deepseek";
    const PIN: &str = "pin";
    const DECISION: &str = "decision";
    let params = json!({"provider":"deepseek", "model":"model", "conversation_key":"conversation",
        "admission_id":"admission", "decision_id":DECISION});
    let request = parse_account_for_request_serving::<&str>(&params, &[]).unwrap();
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let admission_valid_until = now + 60_000;
    let lease_valid_until = now + 120_000;
    let expected = serde_json::to_value(AccountForAnswer::new(
        Admission {
            id: request.admission_id.clone(),
            state: "reserved".into(),
        },
        Account {
            provider: request.provider.clone(),
            account_id: ACCOUNT.into(),
            credential_id: CREDENTIAL.into(),
            method: "apikey".into(),
        },
        AccountPin::new(
            PIN,
            1,
            lease_valid_until,
            admission_valid_until,
            lease_valid_until,
            request.mode(),
        ),
        AccountReason {
            code: AccountReasonCode::parse("cold_scored"),
            decision_id: DECISION.into(),
            policy_version: "2".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "unknown".into(),
        },
    ))
    .unwrap();
    // Replay a previously granted admission so the ordinary account handler can
    // return a successful answer without requiring a live vault or catalog.
    let mut rig = Rig::start_with(true, "{}", |root| {
        let store = SqliteRouteStateStore::open(&dev_descriptor(
            "striatum",
            root.join("store.db").to_str().unwrap(),
        ))
        .unwrap();
        let principal = format!("reserved:{RUNNER}");
        store
            .account_transaction(|tx| {
                let now = now as i64;
                let salt = tx.salt(now, || "managed-settings-test-salt".into())?;
                let conversation_hash = format!(
                    "{:x}",
                    Sha256::digest(format!("{salt}\0{principal}\0{}\0", request.conversation_key))
                );
                // The allocator hashes the request identity in a fixed field order.
                let identity = concat!(
                    r#"{"provider":"deepseek","model":"model","affinity_model":"model","conversation_key":"conversation","#,
                    r#""caller":"plugin","mode":"admit","expected_pin":null,"requested_account":null,"preferred_existing_account":null}"#,
                );
                tx.insert_pin(&AccountPinRow {
                    pin_id: PIN.into(),
                    principal: principal.clone(),
                    conversation_hash: conversation_hash.clone(),
                    provider: request.provider.clone(),
                    pin_generation: 1,
                    affinity_model: request.model.clone(),
                    account_id: ACCOUNT.into(),
                    credential_id: CREDENTIAL.into(),
                    pin_mode: "conversation_lease".into(),
                    previous_pin_id: None,
                    decision_id: DECISION.into(),
                    created_at: now,
                })?;
                assert!(tx.put_affinity(
                    &AccountAffinityRow {
                        principal: principal.clone(),
                        conversation_hash: conversation_hash.clone(),
                        provider: request.provider.clone(),
                        affinity_model: request.model.clone(),
                        pin_id: PIN.into(),
                        pin_generation: 1,
                        account_id: ACCOUNT.into(),
                        credential_id: CREDENTIAL.into(),
                        credential_binding_revision: 1,
                        policy_version: 2,
                        initial_demand_bytes: 0,
                        created_at: now,
                        last_used_at: now,
                        expires_at: lease_valid_until as i64,
                        lease_valid_until: Some(lease_valid_until as i64),
                    },
                    None,
                )?);
                let answer_json = expected.to_string();
                // A named replay needs its original allocation as well as the wire reply.
                tx.insert_admission(&AccountAdmissionRow {
                    principal: principal.clone(),
                    admission_id: request.admission_id.clone(),
                    request_fingerprint: format!("{:x}", Sha256::digest(identity)),
                    request_mode: request.mode().as_str().into(),
                    decision_id: DECISION.into(),
                    conversation_hash,
                    provider: request.provider.clone(),
                    model: request.model.clone(),
                    account_id: ACCOUNT.into(),
                    credential_id: CREDENTIAL.into(),
                    pin_id: PIN.into(),
                    pin_generation: 1,
                    state: "reserved".into(),
                    charged: true,
                    request_bytes: 0,
                    request_bytes_estimated: false,
                    committed_at: now,
                    admission_valid_until: admission_valid_until as i64,
                    lease_valid_until: lease_valid_until as i64,
                    reply_json: answer_json.clone(),
                    replay_cost_fact: None,
                    run_id: None,
                    started_at: None,
                    started_late: false,
                    released_at: None,
                    finished_at: None,
                    last_observed_at: None,
                })?;
                tx.v1_record_admission(
                    &principal,
                    &request.admission_id,
                    &V1Recorded {
                        body_json: serde_json::to_string(&request.normalized()).unwrap(),
                        answer_json,
                    },
                    now,
                )?;
                Ok(())
            })
            .unwrap();
        if let Some(trust) = trust {
            let folder = root.join("data/cortexkit/fusiform");
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("catalog-trust.json"), trust).unwrap();
        }
    })
    .await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Response,
        declare.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    let get = rig.request("config.get").await;
    rig.bind_as(json!({"kind":"reserved", "module_id":RUNNER}))
        .await;
    rig.send_on(
        FrameType::Request,
        CHANNEL,
        EPOCH,
        82,
        json!({"method":"route.account_for", "params":params}),
    )
    .await;
    // PONG proves routing has read the request while the settings view is missing.
    rig.send(FrameType::Ping, 800, Value::Null).await;
    let first = recv(&mut rig.peer).await;
    let answered_early = first.header.corr == 82;
    if !answered_early {
        assert_eq!((first.header.ty, first.header.corr), (FrameType::Pong, 800));
    }
    rig.send(
        FrameType::Response,
        get.header.corr,
        json!({"op":"config.get", "active":{
            "generation":4, "effective":{"runners":[{"module":RUNNER,"via_vault":true}]},
            "sources":{}, "layers":[], "status":"active"
        }, "pending":null}),
    )
    .await;
    let answer = if answered_early {
        first
    } else {
        recv(&mut rig.peer).await
    };
    rig.finish().await;
    (answer, expected, answered_early)
}

#[tokio::test]
async fn account_request_before_settings_reaches_account_handler_after_startup() {
    // No Model Catalog runs here, so only its trust file can say that the
    // catalog may be used.
    let (answer, expected, answered_early) = repeat_admission_before_settings(Some(
        include_bytes!("../../fixtures/fusiform-catalog-trust-v1/upgraded-file.json"),
    ))
    .await;
    let reply = body(&answer);
    assert_eq!(
        (answer.header.ty, answer.header.corr),
        (FrameType::Response, 82),
        "{reply}"
    );
    assert_eq!(reply["result"], expected);
    assert!(!answered_early, "routing answered before settings arrived");
}

#[tokio::test]
async fn a_repeated_admission_waits_for_a_trust_file_or_a_model_catalog_answer() {
    let (answer, _, _) = repeat_admission_before_settings(None).await;
    let reply = body(&answer);
    assert_eq!(
        (answer.header.ty, answer.header.corr),
        (FrameType::Error, 82),
        "{reply}"
    );
    assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
    assert_eq!(reply["detail"]["cause"], "catalog_unchecked", "{reply}");
}

#[tokio::test]
async fn unanswered_initial_get_recovers_without_a_settings_change() {
    let mut rig = Rig::start(true, "not a valid routing file").await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Response,
        declare.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    let first = rig.request("config.get").await;
    rig.ping().await;
    rig.bind().await;
    assert_eq!(rig.explain_missing().await["code"], "routing_not_ready");

    let second = request_after_timeout(&mut rig, &first, "config.get").await;
    serve_approved_view(&mut rig, &second).await;
    rig.finish().await;
}

#[tokio::test]
async fn timed_out_declaration_probes_and_applies_an_approved_view() {
    let mut rig = Rig::start(true, "not a valid routing file").await;
    let declare = rig.declare().await;
    rig.bind().await;
    let probe = request_after_timeout(&mut rig, &declare, "config.get").await;
    serve_approved_view(&mut rig, &probe).await;
    rig.finish().await;
}

#[tokio::test]
async fn timed_out_declaration_stays_push_driven_if_probe_is_gated() {
    let mut rig = Rig::start(true, "not a valid routing file").await;
    let declare = rig.declare().await;
    rig.bind().await;
    let probe = request_after_timeout(&mut rig, &declare, "config.get").await;
    rig.send(
        FrameType::Error,
        probe.header.corr,
        vector!("config_get_error_gated"),
    )
    .await;
    assert_eq!(rig.explain_missing().await["code"], "routing_not_ready");
    assert!(
        timeout(Duration::from_secs(3), rig.peer.peek(&mut [0]))
            .await
            .is_err(),
        "a gated probe must not trigger another settings request"
    );
    let approved = deliver(
        &mut rig,
        4,
        8,
        json!({"retention":{"model_route_decisions_days":37}}),
    )
    .await;
    assert_eq!(body(&approved), vector!("config_applied_request_ack"));
    rig.send(
        FrameType::Response,
        approved.header.corr,
        vector!("config_applied_reply"),
    )
    .await;
    assert_serves_approved_view(&mut rig).await;
    rig.finish().await;
}

#[tokio::test]
async fn timed_out_declaration_is_resent_if_probe_requires_declaration() {
    let mut rig = Rig::start(true, "not a valid routing file").await;
    let first = rig.declare().await;
    rig.bind().await;
    let probe = request_after_timeout(&mut rig, &first, "config.get").await;
    rig.send(
        FrameType::Error,
        probe.header.corr,
        json!({"code": "declaration_order", "message": "config.declare must precede get or applied on this connection"}),
    )
    .await;
    let second = rig.declare().await;
    assert_ne!(first.header.corr, second.header.corr);
    assert_eq!(first.body, second.body);
    rig.send(
        FrameType::Response,
        second.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    let get = rig.request("config.get").await;
    serve_approved_view(&mut rig, &get).await;
    rig.finish().await;
}

async fn request_after_timeout(rig: &mut Rig, unanswered: &Frame, op: &str) -> Frame {
    // The module uses a real clock. Check the socket halfway through the
    // request's 10-second deadline, then wait for recovery without a push.
    tokio::time::sleep(Duration::from_secs(5)).await;
    rig.ping().await;
    let next = rig.request_within(op, DEADLINE).await;
    assert_ne!(next.header.corr, unanswered.header.corr);
    rig.ping().await;
    next
}

async fn serve_approved_view(rig: &mut Rig, get: &Frame) {
    rig.send(
        FrameType::Response,
        get.header.corr,
        json!({
            "op": "config.get",
            "active": {
                "generation": 4,
                "effective": {"retention": {"model_route_decisions_days": 37}},
                "sources": {},
                "layers": [],
                "status": "active"
            },
            "pending": null
        }),
    )
    .await;
    assert_serves_approved_view(rig).await;
}

async fn assert_serves_approved_view(rig: &mut Rig) {
    timeout(DEADLINE, async {
        loop {
            let missing = rig.explain_missing().await;
            if missing["code"] == "not_found" {
                assert!(missing["message"]
                    .as_str()
                    .unwrap()
                    .contains("retention is 37 days"));
                break;
            }
            assert_eq!(missing["code"], "routing_not_ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("approved settings did not become ready");
}

#[tokio::test]
async fn old_daemon_uses_the_file_without_sending_a_declaration() {
    let mut rig = Rig::start(false, r#"{"retention":{"model_route_decisions_days":31}}"#).await;
    rig.ping().await;
    wait_until_serving(&mut rig.peer, rig.ver).await;
    rig.bind().await;
    let missing = rig.explain_missing().await;
    assert_eq!(missing["code"], "not_found");
    assert!(missing["message"]
        .as_str()
        .unwrap()
        .contains("retention is 31 days"));
    std::fs::write(
        &rig.config,
        r#"{"retention":{"model_route_decisions_days":37}}"#,
    )
    .unwrap();
    timeout(DEADLINE, async {
        loop {
            let missing = rig.explain_missing().await;
            assert_eq!(missing["code"], "not_found");
            if missing["message"]
                .as_str()
                .unwrap()
                .contains("retention is 37 days")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("updated routing settings file was not reloaded");
    rig.assert_review_advertised();
    assert_settings_source(
        &rig.finish().await,
        "file (daemon did not advertise config.gate)",
    );
}

#[tokio::test]
async fn file_settings_with_many_warnings_still_answer_ping() {
    // Routing warns for every retired per-route multiplier before it starts
    // serving. The warnings together are larger than a subprocess pipe buffer.
    let multipliers: serde_json::Map<String, Value> = (0..2048)
        .map(|index| (format!("fixture/model-{index}"), json!(1)))
        .collect();
    let document = json!({"subscription_multipliers": multipliers});
    let mut rig = Rig::start(false, &document.to_string()).await;
    rig.ping().await;
    let stderr = rig.finish().await;
    assert_eq!(stderr.matches("ignored per-route multiplier").count(), 2048);
    assert!(stderr.len() > 64 * 1024);
}

#[tokio::test]
async fn refused_declaration_loads_the_file_and_keeps_serving() {
    let mut rig = Rig::start(true, r#"{"retention":{"model_route_decisions_days":31}}"#).await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Error,
        declare.header.corr,
        vector!("config_get_error_gated"),
    )
    .await;
    timeout(DEADLINE, async {
        loop {
            rig.send(FrameType::Request, 80, json!({"op":"health.check"}))
                .await;
            let health = body(&recv(&mut rig.peer).await);
            assert_eq!(health["op"], "health.check");
            if !health["detail"]
                .as_str()
                .unwrap_or("")
                .contains("waiting for the daemon's settings view")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("file fallback did not become ready");
    rig.bind().await;
    let missing = rig.explain_missing().await;
    assert_eq!(missing["code"], "not_found");
    assert!(missing["message"]
        .as_str()
        .unwrap()
        .contains("retention is 31 days"));
    let logs = rig.finish().await;
    assert_settings_source(&logs, "file (daemon refused config.declare)");
    assert_eq!(logs.matches("config.declare refused").count(), 1, "{logs}");
    assert_eq!(
        logs.matches("waiting for the daemon's settings view")
            .count(),
        1,
        "{logs}"
    );
    assert_eq!(
        logs.matches("routing settings are ready").count(),
        1,
        "{logs}"
    );
}

#[tokio::test]
async fn module_delivery_vectors_drive_review_wait_ack_and_nack() {
    let mut rig = Rig::start(true, "not a valid routing file").await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Response,
        declare.header.corr,
        vector!("config_declare_reply"),
    )
    .await;
    let get = rig.request("config.get").await;
    rig.send(
        FrameType::Error,
        get.header.corr,
        vector!("config_get_error_gated"),
    )
    .await;

    rig.ping().await;
    rig.send(FrameType::Request, 80, json!({"op":"health.check"}))
        .await;
    let health = body(&recv(&mut rig.peer).await);
    assert_eq!(health["status"], "degraded");
    assert!(health["detail"]
        .as_str()
        .unwrap()
        .contains("waiting for the daemon's settings view"));
    rig.bind().await;
    let waiting = rig.explain_missing().await;
    assert_eq!(waiting["code"], "routing_not_ready");
    assert_eq!(waiting["detail"]["retryable"], true);

    let mut review_request = vector!("config_review_request");
    review_request["base"] = Value::Null;
    review_request["layers"] = json!([ConfigLayerSnapshot::file(
        "striatum",
        ConfigLayer::User,
        rig.config.to_str().unwrap(),
        Some(br#"{"retention":{"model_route_decisions_days":37}}"#.to_vec()),
    )]);
    rig.send(FrameType::Request, 83, review_request).await;
    let review = recv(&mut rig.peer).await;
    assert_eq!(
        (
            review.header.ty,
            review.header.channel,
            review.header.epoch,
            review.header.corr
        ),
        (FrameType::Response, 0, 0, 83)
    );
    let review = body(&review);
    assert_eq!(review["op"], "config.review");
    assert_eq!(review["refusals"], json!([]));
    let user_changes: Vec<_> = review["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|field| field["new_source"] == "user")
        .collect();
    assert_eq!(user_changes.len(), 1, "{review}");
    let change = user_changes[0];
    assert_eq!(change["path"], "/retention/model_route_decisions_days");
    assert_eq!(change["new"], json!({"kind":"value","value":37}));
    assert_eq!(change["apply"], "live");

    let valid = json!({"retention":{"model_route_decisions_days":37}});
    let pending = deliver(&mut rig, 4, 8, valid).await;
    assert_eq!(body(&pending), vector!("config_applied_request_ack"));
    rig.send(
        FrameType::Response,
        pending.header.corr,
        vector!("config_applied_reply"),
    )
    .await;
    let missing = rig.explain_missing().await;
    assert_eq!(missing["code"], "not_found");
    assert!(missing["message"]
        .as_str()
        .unwrap()
        .contains("retention is 37 days"));

    let rejected = deliver(&mut rig, 5, 9, json!({"catalog":{"poll_ms":0}})).await;
    let nack = body(&rejected);
    assert_eq!(nack["result"], "nack");
    assert_eq!(
        (nack["generation"].as_u64(), nack["attempt"].as_u64()),
        (Some(5), Some(9))
    );
    assert!(nack["reasons"][0]
        .as_str()
        .unwrap()
        .contains("catalog.poll_ms"));
    rig.send(
        FrameType::Response,
        rejected.header.corr,
        vector!("config_applied_reply"),
    )
    .await;
    assert_eq!(rig.explain_missing().await, missing);
    let logs = rig.finish().await;
    assert!(!logs.contains("config.declare refused"), "{logs}");
    assert_eq!(
        logs.matches("routing settings are ready").count(),
        1,
        "{logs}"
    );
}

async fn deliver(rig: &mut Rig, generation: u64, attempt: u64, effective: Value) -> Frame {
    let mut hint = vector!("config_changed");
    hint.as_object_mut().unwrap().remove("project_id");
    hint["generation"] = json!(generation);
    hint["fields"] = json!(["/retention/model_route_decisions_days"]);
    rig.send(FrameType::Push, 0, hint).await;
    let request = rig.request("config.get").await;
    // Use the published first-delivery envelope with routing's single user
    // snapshot instead of the sample module's settings and project layer.
    let mut reply = vector!("config_get_reply_first_delivery");
    let pending = &mut reply["pending"];
    pending["generation"] = json!(generation);
    pending["attempt"] = json!(attempt);
    let snapshot = ConfigLayerSnapshot::file(
        "striatum",
        ConfigLayer::User,
        rig.config.to_str().unwrap(),
        Some(serde_json::to_vec(&effective).unwrap()),
    );
    pending["effective"] = effective;
    pending["layers"] = json!([snapshot]);
    pending["sources"] = json!({});
    rig.send(FrameType::Response, request.header.corr, reply)
        .await;
    rig.request("config.applied").await
}

/// Announce a change and answer the request for it with an unstamped view, as
/// the service does for a file that nobody has to approve.
async fn serve_user_file(rig: &mut Rig, effective: &Value) {
    let hint = json!({"op":"config.changed", "generation":0, "fields":[]});
    rig.send(FrameType::Push, 0, hint).await;
    let get = rig.request("config.get").await;
    let view = json!({"op":"config.get", "active":{
        "generation":0, "effective":effective, "sources":{}, "layers":[], "status":"unstamped"
    }, "pending":null});
    rig.send(FrameType::Response, get.header.corr, view).await;
}

async fn wait_for_health(rig: &mut Rig, what: &str, wanted: impl Fn(&Value) -> bool) -> Value {
    timeout(DEADLINE, async {
        loop {
            let health = health(&mut rig.peer, rig.ver).await;
            if wanted(&health) {
                return health;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("health never showed {what}"))
}

#[tokio::test]
async fn settings_that_routing_cannot_use_are_named_everywhere_until_they_are_corrected() {
    const REASON: &str = "overqualification.mode cost_scaled uses a fixed curve";
    let detail = |health: &Value| health["detail"].as_str().unwrap_or("").to_owned();
    // The settings schema allows both fields, so the service hands this out.
    let bad = json!({"overqualification":{"mode":"cost_scaled","threshold":10}});
    let good = json!({"retention":{"model_route_decisions_days":37}});
    let mut rig = Rig::start(true, &bad.to_string()).await;
    let declare = rig.declare().await;
    rig.send(
        FrameType::Response,
        declare.header.corr,
        vector!("config_declare_reply"),
    )
    .await;

    // The service can also withhold the settings, and then its reason counts.
    let get = rig.request("config.get").await;
    rig.send(
        FrameType::Error,
        get.header.corr,
        vector!("config_get_error_gated"),
    )
    .await;
    let health = wait_for_health(&mut rig, "the service's reason", |health| {
        detail(health).contains("No approved configuration is available")
    })
    .await;
    assert!(
        detail(&health).contains("waiting for the daemon's settings view"),
        "{health}"
    );

    serve_user_file(&mut rig, &bad).await;
    let health = wait_for_health(&mut rig, "the rejected setting", |health| {
        detail(health).contains(REASON)
    })
    .await;
    assert_eq!(health["status"], "degraded", "{health}");
    assert_eq!(health["metrics"]["serving"], false, "{health}");
    assert!(
        !detail(&health).contains("waiting for the daemon's settings view"),
        "{health}"
    );
    rig.bind().await;
    let mut requests = 90..;
    for (method, code) in [
        ("route.explain", "routing_not_ready"),
        ("route.settings_page", "routing_not_ready"),
        ("route.account_for", "account_selection_unavailable"),
    ] {
        let corr = requests.next().unwrap();
        rig.send_on(
            FrameType::Request,
            CHANNEL,
            EPOCH,
            corr,
            json!({"method":method, "params":{}}),
        )
        .await;
        let refused = rig.receive(DEADLINE, "no refusal").await;
        assert_eq!(
            (refused.header.ty, refused.header.corr),
            (FrameType::Error, corr)
        );
        let refused = body(&refused);
        assert_eq!(refused["code"], code, "{refused}");
        assert_eq!(refused["detail"]["cause"], "settings_not_usable");
        assert_eq!(refused["detail"]["retry_after_ms"], 5000);
        let message = refused["message"].as_str().unwrap();
        assert!(
            message.contains(REASON) && message.contains("striatum.jsonc"),
            "{message}"
        );
        assert!(
            !message.contains("retry shortly") && !message.contains("second"),
            "{message}"
        );
    }

    serve_user_file(&mut rig, &good).await;
    assert_serves_approved_view(&mut rig).await;
    let settled = wait_for_health(&mut rig, "routing at work", |health| {
        health["metrics"]["serving"] == true
    })
    .await;
    assert!(!detail(&settled).contains("settings"), "{settled}");

    // A bad edit while routing works: the last good settings stay in use.
    serve_user_file(&mut rig, &bad).await;
    let health = wait_for_health(&mut rig, "the rejected edit", |health| {
        detail(health).contains(REASON)
    })
    .await;
    assert_eq!(health["metrics"]["serving"], true, "{health}");
    assert!(
        detail(&health).contains("keeps the last good ones"),
        "{health}"
    );
    assert_serves_approved_view(&mut rig).await;

    // Taking the edit back delivers the settings that are already in use.
    serve_user_file(&mut rig, &good).await;
    let health = wait_for_health(&mut rig, "the end of the problem", |health| {
        !detail(health).contains(REASON)
    })
    .await;
    assert_eq!(detail(&health), detail(&settled));
    rig.finish().await;
}

/// The service would start an exiting process again three times within a second
/// or two and then leave routing off for ten minutes, so the same process has to
/// wait.
#[tokio::test]
async fn a_start_waits_for_a_locked_store_and_for_a_routing_process_that_is_closing() {
    let descriptor = |root: &Path| {
        striatum_store::dev_descriptor("striatum", root.join("store.db").to_string_lossy())
    };
    type Hold = Box<dyn Fn(&Path) -> Box<dyn std::any::Any>>;
    let cases: [(&str, Hold); 2] = [
        (
            "its database is locked or busy",
            Box::new(|root| {
                let conn = rusqlite::Connection::open(root.join("store.db")).unwrap();
                conn.execute_batch(
                    "PRAGMA locking_mode=EXCLUSIVE; BEGIN IMMEDIATE; PRAGMA user_version=0; COMMIT",
                )
                .unwrap();
                Box::new(conn)
            }),
        ),
        (
            "another routing process still uses its database",
            Box::new(move |root| {
                Box::new(striatum_store::SqliteRouteStateStore::open(&descriptor(root)).unwrap())
            }),
        ),
    ];
    for (reason, hold) in cases {
        let mut holder = None;
        let mut rig = Rig::start_with(false, "{}", |root| holder = Some(hold(root))).await;
        let health = wait_for_health(&mut rig, reason, |health| {
            health["detail"].as_str().unwrap_or("").contains(reason)
        })
        .await;
        assert_eq!(health["metrics"]["serving"], false, "{health}");
        drop(holder);
        wait_until_serving(&mut rig.peer, rig.ver).await;
        rig.finish().await;
    }
}
