//! Routing answers the service while another connection keeps it from reading
//! its database.

use std::path::{Path, PathBuf};

use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};
use rusqlite::Connection;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::{net::TcpStream, time::timeout};

use super::managed_settings::{health, launch_with_ack, wait_until_serving, DEADLINE};
use super::routing_child_tests::{RoutingChild, StartupTrace};
use super::store_template_tests::copy_migrated_store;

const CHANNEL: u16 = 21;
const EPOCH: u32 = 4;

/// Keeps every other connection out of the routing database until dropped.
/// Routing waits some seconds for the lock and then gives up, so a test drops
/// this as soon as it has the answers it wants.
struct BlockedStore(#[allow(dead_code)] Connection);

impl BlockedStore {
    fn new(store: &Path) -> Self {
        let connection = Connection::open(store).unwrap();
        // In WAL mode an ordinary write transaction leaves readers alone. This
        // mode takes the file lock that readers need too.
        connection
            .execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;")
            .unwrap();
        Self(connection)
    }
}

struct Rig {
    scratch: ScratchDir,
    store: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let scratch = ScratchDir::new("routing-slow-start");
        copy_migrated_store(&scratch);
        let store = scratch.join("store.db");
        Self { scratch, store }
    }

    async fn launch(&self) -> (RoutingChild, TcpStream, u8) {
        let root = self.scratch.path();
        let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        let mut command = fenced_command(&binary, root);
        command
            .env("XDG_CONFIG_HOME", root.join("conf"))
            .env_remove("SUBC_MODULE_ID");
        let (child, peer, hello) =
            launch_with_ack(root, command, vec![], &mut StartupTrace::new()).await;
        (child, peer, hello.header.ver)
    }
}

async fn send(
    peer: &mut TcpStream,
    ver: u8,
    kind: FrameType,
    (channel, epoch): (u16, u32),
    corr: u64,
    body: Value,
) {
    let body = if body.is_null() {
        vec![]
    } else {
        serde_json::to_vec(&body).unwrap()
    };
    let flags = Flags::new(false, Priority::Passive, false);
    let frame = Frame::build_with_version(ver, kind, flags, channel, epoch, corr, body).unwrap();
    write_frame(peer, &frame).await.unwrap();
}

async fn receive(peer: &mut TcpStream, child: &RoutingChild) -> Frame {
    match timeout(DEADLINE, read_frame(peer)).await {
        Ok(Ok(Some(frame))) => frame,
        other => panic!("no frame from routing: {other:?}\n{}", child.stderr()),
    }
}

#[tokio::test]
async fn binds_pings_and_health_are_answered_while_the_database_is_blocked() {
    check_blocked_start(&Rig::new()).await;
}

#[tokio::test]
async fn a_binding_made_before_the_first_public_schema_upgrade_survives_it() {
    use striatum_store::{dev_descriptor, SqliteRouteStateStore};

    let scratch = ScratchDir::new("routing-upgrade-start");
    let store = scratch.join("store.db");
    let descriptor = dev_descriptor("striatum", store.to_str().unwrap());
    drop(SqliteRouteStateStore::open_at_version_for_test(&descriptor, 112).unwrap());
    // The test opener adds this column for callers that write new decisions
    // into an old store. The first public version has no such column.
    Connection::open(&store)
        .unwrap()
        .execute_batch("ALTER TABLE routing_v1_decision DROP COLUMN facts_json")
        .unwrap();
    let rig = Rig { scratch, store };
    let version = |path: &Path| {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='route_state'",
                [],
                |row| row.get::<_, u32>(0),
            )
            .unwrap()
    };
    assert_eq!(version(&rig.store), 112);
    check_blocked_start(&rig).await;
    assert_eq!(
        version(&rig.store),
        SqliteRouteStateStore::latest_migration_version_for_test()
    );
}

async fn check_blocked_start(rig: &Rig) {
    let blocked = BlockedStore::new(&rig.store);
    let (child, mut peer, ver) = rig.launch().await;

    let bind = json!({
        "op": "route.bind", "route_channel": CHANNEL, "epoch": EPOCH,
        "target": {"kind": "management_surface", "module_id": "striatum"},
        "identity": {"project_root": rig.scratch.path(), "harness": "test", "session": "slow-start"},
        // Only the person may ask about any decision.
        "principal": {"kind": "direct"}
    });
    send(&mut peer, ver, FrameType::Request, (0, 0), 81, bind).await;
    let ack = receive(&mut peer, &child).await;
    assert_eq!((ack.header.ty, ack.header.corr), (FrameType::Response, 81));
    send(&mut peer, ver, FrameType::Ping, (0, 0), 82, Value::Null).await;
    let pong = receive(&mut peer, &child).await;
    assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 82));
    let loading = health(&mut peer, ver).await;
    assert_eq!(loading["metrics"]["serving"], false, "{loading}");
    assert_eq!(loading["status"], "degraded", "{loading}");

    drop(blocked);
    wait_until_serving(&mut peer, ver).await;
    // The bind from before the load still holds.
    let explain = json!({"method": "route.explain", "params": {"decisionID": "absent"}});
    send(
        &mut peer,
        ver,
        FrameType::Request,
        (CHANNEL, EPOCH),
        83,
        explain,
    )
    .await;
    let answer = receive(&mut peer, &child).await;
    assert_eq!((answer.header.channel, answer.header.corr), (CHANNEL, 83));
    let answer: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(answer["code"], "not_found", "{answer}");
    goodbye(child, &mut peer, ver).await;
}

#[tokio::test]
async fn a_goodbye_ends_a_blocked_start_and_the_next_start_serves() {
    let rig = Rig::new();
    let blocked = BlockedStore::new(&rig.store);
    let (child, mut peer, ver) = rig.launch().await;
    let loading = health(&mut peer, ver).await;
    assert_eq!(loading["metrics"]["serving"], false, "{loading}");
    let stderr = goodbye(child, &mut peer, ver).await;
    assert!(
        stderr.contains("stopped before the saved state was loaded"),
        "{stderr}"
    );
    drop(blocked);

    // The first process left neither its lease nor a broken store behind.
    let (child, mut peer, ver) = rig.launch().await;
    wait_until_serving(&mut peer, ver).await;
    let stderr = goodbye(child, &mut peer, ver).await;
    assert!(!stderr.contains("stopped before"), "{stderr}");
}

async fn goodbye(mut child: RoutingChild, peer: &mut TcpStream, ver: u8) -> String {
    send(peer, ver, FrameType::Goodbye, (0, 0), 0, Value::Null).await;
    let output = timeout(DEADLINE, child.wait_with_output())
        .await
        .expect("routing did not stop")
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    stderr
}
