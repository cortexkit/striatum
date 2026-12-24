#![forbid(unsafe_code)]

//! The module-to-module quota-consumption proof: a real subc-core daemon
//! supervises BOTH insula AND striatum, and striatum
//! holds TWO independent authenticated connections to the daemon at once: its
//! INBOUND provider connection (serving route.select) and its OUTBOUND consumer
//! connection (calling insula's usage.get): without the daemon
//! conflating or rejecting either.
//!
//! This exercises the three concerns flagged before the wire path was built:
//!   (a) a second outbound consumer connection from a process that is also a
//!       provider: independent, not a self-reference the daemon rejects;
//!   (b) module->module route.open (striatum -> insula) works
//!       identically to an external consumer;
//!   (c) no deadlock when the serve loop's selection path consults quota.
//!
//! `#[ignore]` by default: builds subc-core AND insula (the quota module) from sibling
//! repos and binds real loopback ports. Run:
//!   cargo test -p striatum-module --test it both_modules_e2e:: -- --ignored --nocapture
//! `scripts/real-programs-test.sh` also fetches the sibling repos.

#[path = "../common/mod.rs"]
mod common;

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use cortexkit_test_support::TestDaemon as Child;
use subc_protocol::FrameType;

use common::{
    catalog_list, connect_consumer, raw_route_frame, route_open, route_quota_status,
    unique_temp_dir, wait_for_catalog, TestRoute, MODULE_ID, SETUP_TIMEOUT,
};

mod broca_stand_in;
mod saved_reset_tests;

const QUOTA_REPO_REL: &str = "../../../insula";
const QUOTA_MODULE_ID: &str = "insula";

struct RealDaemon {
    #[allow(dead_code)]
    child: Child,
    rig: PathBuf,
    connection_file: PathBuf,
    fixtures: Option<crate::real_daemon_e2e::RoutingFixtures>,
}

impl RealDaemon {
    /// What a module printed. The service keeps it across the module's restarts.
    fn log_of(&self, module: &str) -> std::io::Result<String> {
        let name = format!("{module}.stderr.log");
        std::fs::read_to_string(self.rig.join("data/cortexkit/run/logs").join(name))
    }

    fn print_log_of(&self, module: &str) {
        let log = self
            .log_of(module)
            .unwrap_or_else(|error| format!("no log: {error}"));
        for line in log.lines() {
            eprintln!("[{module}] {line}");
        }
    }
}

impl Drop for RealDaemon {
    fn drop(&mut self) {
        self.child.stop();
        // The folder with the logs is gone afterwards.
        if std::thread::panicking() {
            self.print_log_of(QUOTA_MODULE_ID);
            self.print_log_of(MODULE_ID);
            self.print_log_of(broca_stand_in::MODULE);
        }
        let _ = std::fs::remove_dir_all(&self.rig);
    }
}

fn sibling(rel: &str) -> PathBuf {
    let manifest_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let direct = manifest_root.join(rel);
    let configured = (rel == QUOTA_REPO_REL)
        .then(|| std::env::var_os("AI_PROVIDER_QUOTA_REPO"))
        .flatten()
        .map(PathBuf::from);
    let primary_checkout_sibling = || {
        let worktree_root = manifest_root.parent()?.parent()?;
        let marker = std::fs::read_to_string(worktree_root.join(".git")).ok()?;
        let git_dir = PathBuf::from(marker.trim().strip_prefix("gitdir: ")?);
        let primary_checkout = git_dir
            .ancestors()
            .find(|path| path.file_name().is_some_and(|name| name == ".git"))?
            .parent()?;
        Some(primary_checkout.parent()?.join(Path::new(rel).file_name()?))
    };

    configured
        .into_iter()
        .chain([direct])
        .chain(primary_checkout_sibling())
        .find(|path| path.exists())
        .and_then(|path| path.canonicalize().ok())
        .unwrap_or_else(|| panic!("sibling repo {rel} must exist for the both-modules test"))
}

fn build_bin(repo: &Path, bin: &str) -> PathBuf {
    cortexkit_test_support::build_sibling_binary(repo, "insula", bin, &["commons", "subconscious"])
}

/// What a test changes before the service starts.
struct Setup {
    /// Environment variables for insula alone.
    quota_env: serde_json::Value,
    /// The stand-in Claustrum's credential listing.
    listing: Vec<serde_json::Value>,
    /// Gets the folder with the modules' settings files and the data folder,
    /// after routing's own settings file is written.
    prepare: fn(config_dir: &Path, data_home: &Path),
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            quota_env: serde_json::json!({}),
            listing: crate::real_daemon_e2e::api_key_listing(),
            prepare: |_, _| (),
        }
    }
}

/// Routing picks only models with a score, and the stand-in catalog has none.
/// A model that costs money per use also needs a person's permission.
fn score_models(settings: &Path) {
    let mut written: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(settings).unwrap()).unwrap();
    for model in ["anthropic/claude-opus-4-8", "openai/gpt-5.5"] {
        written["models"][model] = serde_json::json!({ "elo": 1400, "eq": 120, "pin_only": false });
    }
    std::fs::write(settings, written.to_string()).unwrap();
}

/// Stand up a real subc-core daemon supervising BOTH modules from one subc.jsonc.
async fn start_both_modules_daemon(setup: Setup) -> RealDaemon {
    let subc_core = cortexkit_test_support::SubcDaemonBinary::build(&["commons"]);
    let quota_module = build_bin(&sibling(QUOTA_REPO_REL), "ck-insula");
    let routing_module =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    cortexkit_test_support::warm_exec_fenced(&routing_module);
    assert!(routing_module.exists());

    let rig = unique_temp_dir("both-modules-real-daemon");
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(&data_home).unwrap();

    // Central storage config so routing's store opens at a rig-isolated delivered
    // path (not the global dev fallback): keeps parallel daemons from contending
    // on one lease.
    let subc_jsonc = serde_json::json!({
        "version": 1,
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": {
            QUOTA_MODULE_ID: { "program": quota_module, "args": [], "env": setup.quota_env },
            MODULE_ID: { "program": routing_module, "args": [], "env": {} },
            broca_stand_in::MODULE: broca_stand_in::settings()
        }
    });
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();
    crate::real_daemon_e2e::write_operator_routing_config(&routing_module, &config_dir);
    score_models(&config_dir.join("striatum.jsonc"));
    (setup.prepare)(&config_dir, &data_home);

    let child = subc_core
        .command(&rig)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn real subc-core daemon");

    let connection_file = runtime_dir.join("subc-connection.json");
    let mut daemon = RealDaemon {
        child,
        rig,
        connection_file: connection_file.clone(),
        fixtures: None,
    };
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon did not publish a connection file"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Routing selects only after its first billing-plane load, which needs the
    // Claustrum credential listing and the Fusiform catalog every production daemon runs.
    daemon.fixtures = Some(
        crate::real_daemon_e2e::start_routing_fixtures_listing(&connection_file, setup.listing)
            .await,
    );
    daemon
}

/// Send a selection as soon as routing has read what the runner serves and
/// whether the model list is trusted. Until then its refusal says what's missing.
async fn select_with_runner(
    consumer: &mut tokio::net::TcpStream,
    route: TestRoute,
    corr: u64,
    params: serde_json::Value,
) -> (FrameType, serde_json::Value) {
    let request = serde_json::json!({ "method": "route.select", "params": params });
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    loop {
        let frame = raw_route_frame(consumer, route, corr, request.clone()).await;
        let reply: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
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

/// Both modules register; striatum serves route.select on its INBOUND
/// provider connection WHILE its OUTBOUND consumer connection calls quota: the
/// two coexist on one process. We drive an external consumer to confirm both
/// modules are routable, and assert routing's selection still works (which it can
/// only do if its inbound provider connection is healthy concurrently with its
/// outbound quota connection running in the background refresh task).
#[tokio::test]
#[ignore = "builds subc-core + insula in sibling repos and binds loopback ports"]
async fn routing_consumes_quota_module_to_module_while_serving() {
    let daemon = start_both_modules_daemon(Setup::default()).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;

    // Both modules land in the catalog (each is a routable management_surface).
    wait_for_catalog(&mut consumer, QUOTA_MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let modules = catalog_list(&mut consumer, 5000).await;
    let ids: Vec<&str> = modules
        .iter()
        .filter_map(|m| m["module_id"].as_str())
        .collect();
    eprintln!("[both-modules] catalog: {ids:?}");
    assert!(ids.contains(&QUOTA_MODULE_ID) && ids.contains(&MODULE_ID));

    let project_root = unique_temp_dir("both-modules-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let route_channel = route_open(&mut consumer, &project_root, 1).await;

    // THE DISTINGUISHING ASSERTION (a)+(b): poll route.quota_status until routing's
    // OUTBOUND consumer connection has actually round-tripped a usage.get against
    // insula. `available: true` means: the second outbound connection
    // authenticated, route.open(insula) succeeded, and usage.get
    // returned a ProviderUsage[]: module->module consumption proven on the wire,
    // not merely "didn't hang". (In a credless shell every provider silent-degrades,
    // so healthyCount may be 0, but availability + providerCount>0 prove the round
    // trip: the quota module always returns its full provider array.)
    let mut quota_live = false;
    let mut last_status = serde_json::Value::Null;
    for i in 0..40 {
        let status = route_quota_status(&mut consumer, route_channel, 1000 + i).await;
        let r = &status["result"];
        last_status = r.clone();
        if r["available"].as_bool() == Some(true) && r["providerCount"].as_u64().unwrap_or(0) > 0 {
            eprintln!(
                "[both-modules] quota_status: {}",
                serde_json::to_string(r).unwrap()
            );
            quota_live = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(
        quota_live,
        "routing's outbound quota-consumer connection must round-trip usage.get against insula; last status: {}",
        serde_json::to_string(&last_status).unwrap()
    );

    // Drive route.select on routing's INBOUND provider connection. This succeeding
    // (while the outbound quota connection is concurrently live, just proven above)
    // is (c): two connections, one process, no conflation, no deadlock.

    let available = vec![
        "anthropic/claude-opus-4-8",
        "openai/gpt-5.5",
        "xai/grok-4.3",
        "ollama-cloud/minimax-m2.5",
    ];
    let select = |iq: u32, eq: u32| {
        serde_json::json!({
            "consumer": "mason",
            "requirements": { "iq": iq, "eq": eq },
            "available_routes": available,
        })
    };
    let (_, response) = select_with_runner(&mut consumer, route_channel, 2, select(80, 20)).await;
    let model_id = response["result"]["route"]["model"]
        .as_str()
        .unwrap_or_else(|| panic!("no selection: {response}"));
    eprintln!("[both-modules] route.select (quota live in background) -> {model_id}");
    assert!(
        !model_id.is_empty(),
        "selection must succeed while quota-consumer runs concurrently"
    );

    // Repeat several selections back-to-back: if the outbound quota call could
    // deadlock the serve path, a selection here would hang (the test would time out
    // on read). Completing them proves (c) no-deadlock by observation.
    for i in 0..5 {
        let (_, r) = select_with_runner(&mut consumer, route_channel, 10 + i, select(60, 10)).await;
        assert!(
            r["result"]["route"]["model"].as_str().is_some(),
            "selection {i} must not hang"
        );
    }
    eprintln!("[both-modules] 6 selections completed with no deadlock while quota-consumer ran");

    let _ = std::fs::remove_dir_all(&project_root);
}
