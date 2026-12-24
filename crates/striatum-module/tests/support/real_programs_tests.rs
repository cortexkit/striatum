//! Fixtures shared by the tests under a real Subconscious daemon.

#[path = "broca_stand_in_tests.rs"]
pub(super) mod broca_stand_in;
#[path = "../common/mod.rs"]
pub(super) mod common;
mod daemon_fixtures;

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use cortexkit_test_support::{build_sibling_binary, SubcDaemonBinary};
use serde_json::{json, Value};
use subc_protocol::FrameType;
use tokio::net::TcpStream;

use common::{connect_consumer, control_rpc, raw_route_frame, wait_for_catalog, TestRoute};
use common::{MODULE_ID, SETUP_TIMEOUT};
pub(super) use daemon_fixtures::{
    api_key_listing, routing_health_reached_fixtures, write_operator_routing_config,
    FusiformCatalog, RoutingFixtures,
};

pub(super) const OPUS: &str = "anthropic/claude-opus-4-8";
pub(super) const GPT: &str = "openai/gpt-5.5";

pub(super) fn build_subc() -> SubcDaemonBinary {
    SubcDaemonBinary::build(&["commons"])
}

pub(super) fn build_insula(repo: &Path) -> PathBuf {
    build_sibling_binary(repo, "insula", "ck-insula", &["commons", "subconscious"])
}

#[test]
#[ignore = "build step for scripts/real-programs-test.sh"]
fn build_siblings() {
    // Prime the same sibling cache the daemon tests use, so a cold dependency
    // build cannot consume a test's time limit.
    build_subc();
    if let Some(repo) = std::env::var_os("AI_PROVIDER_QUOTA_REPO") {
        build_insula(&Path::new(&repo).canonicalize().unwrap());
    }
}

/// Give the stand-in runner's two metered models the same ability scores, so
/// either can serve and a cheaper route can win without a quality trade-off.
pub(super) fn score_models(settings: &Path) {
    let mut written: Value =
        serde_json::from_str(&std::fs::read_to_string(settings).unwrap()).unwrap();
    for model in [OPUS, GPT] {
        written["models"][model] = json!({ "elo": 1400, "eq": 120, "pin_only": false });
    }
    std::fs::write(settings, written.to_string()).unwrap();
}

/// Send a selection once routing has read the runner's trusted serves list.
/// Return all other refusals so tests can check the actual outcome.
pub(super) async fn select_with_runner(
    consumer: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    params: Value,
) -> (FrameType, Value) {
    let request = json!({ "method": "route.select", "params": params });
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    loop {
        let frame = raw_route_frame(consumer, route, corr, request.clone()).await;
        let reply: Value = serde_json::from_slice(&frame.body).unwrap();
        if reply["detail"]["reason"] != "missing_capability" && reply["code"] != "routing_not_ready"
        {
            return (frame.header.ty, reply);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "routing never got ready to select: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What the service and its modules logged last. A failed test deletes the folder
/// that holds these logs, and which place in it depends on the service's version.
fn service_logs(connection_file: &Path) -> String {
    let mut folders = vec![connection_file.ancestors().nth(2).unwrap().to_owned()];
    let mut text = String::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                folders.push(path);
            } else if path.extension().is_some_and(|extension| extension == "log") {
                let log = std::fs::read(&path).unwrap_or_default();
                let log = String::from_utf8_lossy(&log);
                let lines: Vec<_> = log.lines().collect();
                let last = &lines[lines.len().saturating_sub(60)..];
                text += &format!("--- {}\n{}\n", path.display(), last.join("\n"));
            }
        }
    }
    text
}

/// Register Claustrum and Fusiform before restarting routing, so its first
/// credential and catalog reads can reach the stand-ins rather than retry.
pub(super) async fn start_routing_fixtures(
    connection_file: &Path,
    listing: Vec<Value>,
) -> RoutingFixtures {
    let fixtures = daemon_fixtures::serve_routing_fixtures_listing(connection_file, listing).await;
    let mut consumer = connect_consumer(connection_file).await;
    wait_for_catalog(&mut consumer, "claustrum", SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, "fusiform", SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let restarted = control_rpc(
        &mut consumer,
        5899,
        json!({ "op": "supervisor.restart", "module_id": MODULE_ID }),
    )
    .await;
    assert_eq!(restarted.header.ty, FrameType::Response);
    let restarted: Value = serde_json::from_slice(&restarted.body).unwrap();
    assert_eq!(restarted["op"], "supervisor.ack");
    assert_eq!(restarted["applied"], true, "{restarted}");
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    // Catalog presence proves registration, not that the independent refresh
    // tasks have loaded both the credentials and the catalog.
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    loop {
        let frame = control_rpc(
            &mut consumer,
            5900,
            json!({ "op": "supervisor.health_probe", "module_id": MODULE_ID }),
        )
        .await;
        let health: Value = serde_json::from_slice(&frame.body).unwrap();
        if routing_health_reached_fixtures(&health) {
            return fixtures;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "routing did not reach the fixture credential listing and catalog: {health}\n{}",
            service_logs(connection_file)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
