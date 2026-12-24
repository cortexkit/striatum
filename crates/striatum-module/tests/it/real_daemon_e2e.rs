#![forbid(unsafe_code)]

//! Real-daemon supervision proof: the standalone `subc-core` binary reads a
//! `subc.jsonc`, spawns + supervises `striatum-module` as a child process
//! it owns, and routes `route.select` end-to-end.
//!
//! This is the "is it actually a subc module" gate: a real `subc-core` process,
//! launched exactly as a user would, spawns the module from config, injects
//! `SUBC_MODULE_ID`, and supervises the child. We only drive the consumer.
//!
//! Ignored by default because they build `subc-core` from a sibling repo and
//! bind loopback ports. On Linux, run:
//!   scripts/real-programs-test.sh 'test(/^real_daemon_e2e::/)'

use std::{path::PathBuf, process::Stdio, time::Duration};

use cortexkit_test_support::TestDaemon as Child;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use crate::real_programs::{
    api_key_listing, broca_stand_in, build_subc, common, score_models, select_with_runner,
    start_routing_fixtures, write_operator_routing_config, FusiformCatalog, RoutingFixtures, GPT,
    OPUS,
};
use common::{
    connect_consumer, control_rpc, raw_route_frame, route_close, route_open, unique_temp_dir,
    wait_for_catalog, MODULE_ID, SETUP_TIMEOUT,
};

/// A real `subc-core` daemon process plus its isolated rig dir; killed on drop.
struct RealDaemon {
    #[allow(dead_code)]
    child: Child,
    rig: PathBuf,
    connection_file: PathBuf,
    /// The central storage data_home; the module's store opens under
    /// `<data_home>/cortexkit/<module_id>/store.db`.
    data_home: PathBuf,
    _fixtures: RoutingFixtures,
}

#[test]
fn fusiform_fixture_serves_pinned_first_page_and_terminal_continuation() {
    let golden: serde_json::Value =
        serde_json::from_str(include_str!("../../fixtures/catalog-paged.json")).unwrap();
    let mut request =
        serde_json::json!({"name":"catalog.get","arguments":{"include_retired":true,"paged":true}});
    let first = FusiformCatalog::reply(&request);
    assert_eq!(first["result"], golden["response"]);
    request["arguments"]["page_token"] = first["result"]["next_page_token"].clone();
    let last = FusiformCatalog::reply(&request);
    let mut seeded = serde_json::Map::new();
    for fact in striatum_core::model_facts_seed() {
        let mut model = serde_json::json!({"existence":"present","limit.context":fact.context_window.map(|n|n as u64),"limit.output":fact.max_output_tokens,"capability.attachment":fact.supports_vision,"capability.tool_call":fact.supports_tool_use});
        if let Some(cost) = fact.cost_per_m_tok_out {
            model["rate.output"] = serde_json::json!({"state":"priced","currency":"USD","units":(cost*1_000_000_000.0).round() as i64,"exponent":9});
        }
        seeded.insert(format!("{}/{}", fact.provider_id, fact.model_id), model);
    }
    assert_eq!(last["result"]["models"], serde_json::Value::Object(seeded));
    assert!(last["result"].get("next_page_token").is_none());
    assert!(last["result"]["models"].get("000-page/m").is_none());
    assert_eq!(
        last["result"]["models"]["anthropic/claude-opus-4-8"]["rate.output"]["units"],
        25_000_000_000_i64
    );
    assert_eq!(
        last["result"]["resolved_at_ms"],
        first["result"]["resolved_at_ms"]
    );
    assert_eq!(
        FusiformCatalog::reply(
            &serde_json::json!({"name":"catalog.status","arguments":{"polls":1}})
        )["result"]["catalog_version"],
        first["result"]["catalog_version"]
    );
    assert_eq!(
        FusiformCatalog::reply(
            &serde_json::json!({"name":"catalog.get","arguments":{"include_retired":true,"provider_id":"anthropic","auth_method":"apikey"}})
        )["code"],
        "no_coverage"
    );
    let prices = FusiformCatalog::reply(&serde_json::json!({"name":"plan.prices","arguments":{}}));
    assert!(prices["result"]["prices"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty()));
}

impl RealDaemon {
    /// The path the module's route-state store should be created at, per the
    /// central storage config + the database-per-module path convention.
    fn expected_store_db(&self, module_id: &str) -> PathBuf {
        self.data_home
            .join("cortexkit")
            .join(module_id)
            .join("store.db")
    }
}

impl Drop for RealDaemon {
    fn drop(&mut self) {
        self.child.stop();
        let _ = std::fs::remove_dir_all(&self.rig);
    }
}

async fn start_real_daemon() -> RealDaemon {
    let subc_core = build_subc();
    let module_bin = cortexkit_test_support::stage_test_binary(std::path::Path::new(env!(
        "CARGO_BIN_EXE_ck-striatum"
    )));
    // Warm-exec the freshly built module binary too (same assessment stall).
    cortexkit_test_support::warm_exec_fenced(&module_bin);
    assert!(module_bin.exists());

    let rig = unique_temp_dir("striatum-real-daemon");
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(&data_home).unwrap();

    // Central storage config: subc resolves a per-module sqlite descriptor under
    // data_home and delivers it in HELLO_ACK.storage. The module opens its
    // route-state store at <data_home>/cortexkit/<module_id>/store.db.
    let subc_jsonc = json!({
        "version": 1,
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": {
            MODULE_ID: { "program": module_bin, "args": [], "env": {} },
            broca_stand_in::MODULE: broca_stand_in::settings()
        }
    });
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();
    write_operator_routing_config(&module_bin, &config_dir);
    score_models(&config_dir.join("striatum.jsonc"));

    let child = subc_core
        .command(&rig)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn real subc-core daemon");

    let connection_file = runtime_dir.join("subc-connection.json");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon did not publish a connection file within {SETUP_TIMEOUT:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let fixtures = start_routing_fixtures(&connection_file, api_key_listing()).await;
    RealDaemon {
        child,
        rig,
        connection_file,
        data_home,
        _fixtures: fixtures,
    }
}

fn assert_selected(reply: (FrameType, Value), expected: &str) {
    let (kind, body) = reply;
    assert_eq!(kind, FrameType::Response, "selection refused: {body}");
    let (provider, model) = expected.split_once('/').unwrap();
    assert_eq!(body["result"]["route"]["provider"], provider, "{body}");
    assert_eq!(body["result"]["route"]["model"], model, "{body}");
}

fn cheaper_route(routes: [&'static str; 2]) -> &'static str {
    let mut get = json!({"name":"catalog.get","arguments":{"include_retired":true,"paged":true}});
    get["arguments"]["page_token"] =
        FusiformCatalog::reply(&get)["result"]["next_page_token"].clone();
    let page = FusiformCatalog::reply(&get);
    let [a, b] = routes.map(|route| &page["result"]["models"][route]["rate.output"]);
    assert_eq!(
        a["currency"], b["currency"],
        "output prices must share a currency"
    );
    assert_eq!(
        a["exponent"], b["exponent"],
        "output prices must share a scale"
    );
    let (a, b) = (a["units"].as_i64().unwrap(), b["units"].as_i64().unwrap());
    assert_ne!(a, b, "the fixture prices must differ");
    if a < b {
        routes[0]
    } else {
        routes[1]
    }
}

/// A real subc-core spawns routing with its storage descriptor. The module
/// advertises `route.select` and serves selections against the stand-in catalog.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_subc_core_supervises_routing_module_and_routes_select() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;

    // Registration is asynchronous (the daemon spawns the module); poll the catalog.
    let entry = wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    assert_eq!(
        entry["nonce_verified"], true,
        "routing did not register as a service child: {entry}"
    );
    let exposes_select = entry["roles"].as_array().is_some_and(|roles| {
        roles.iter().any(|role| {
            role["role"] == "management_surface"
                && role["operations"]
                    .as_array()
                    .is_some_and(|ops| ops.iter().any(|op| op["name"] == "route.select"))
        })
    });
    assert!(
        exposes_select,
        "module must expose route.select in its catalog roles: {entry}"
    );

    let health = control_rpc(
        &mut consumer,
        6000,
        serde_json::json!({ "op": "supervisor.health_probe", "module_id": MODULE_ID }),
    )
    .await;
    assert_eq!(health.header.ty, subc_protocol::FrameType::Response);
    let health_body: serde_json::Value = serde_json::from_slice(&health.body).unwrap();
    assert_eq!(health_body["status"], "ok");

    let route_channel = route_open(&mut consumer, &daemon.rig, 1).await;

    // A maximum-demand request may still choose a cheaper near-frontier route,
    // but its request-relative fit must clear the normal adequacy floor.
    let available = [OPUS, GPT];
    let params = json!({
        "consumer": "mason",
        "requirements": { "iq": 100, "eq": 20 },
        "available_routes": available,
        "detail": true,
    });
    let (kind, response) = select_with_runner(&mut consumer, route_channel, 2, params).await;
    assert_eq!(kind, FrameType::Response, "selection refused: {response}");
    let selected = &response["result"];
    let route = &selected["route"];
    assert!(
        available.iter().any(|route_key| {
            let (provider, model) = route_key.split_once('/').unwrap();
            route["provider"] == provider && route["model"] == model
        }),
        "selection must return an offered model: {response}"
    );
    let adequacy = selected["detail"]["score"]["adequacy"]
        .as_f64()
        .unwrap_or_else(|| panic!("selection did not include adequacy: {response}"));
    assert!(
        adequacy >= 0.9,
        "iq:100 must clear the adequacy floor, got {route} at {adequacy}"
    );
    assert!(
        selected["decision_id"]
            .as_str()
            .is_some_and(|s| s.starts_with("dec_")),
        "route.select must return a recorded decision_id, got {response}"
    );

    // Both models clear the floor for an easy request, so its pick must be the
    // cheaper one at the prices the stand-in catalog publishes.
    let params_low = json!({
        "consumer": "mason",
        "requirements": { "iq": 20, "eq": 0 },
        "available_routes": available,
    });
    let low = select_with_runner(&mut consumer, route_channel, 3, params_low).await;
    assert_selected(low, cheaper_route(available));

    // Selection success alone would not reveal a fallback to the wrong store
    // path. Check the path derived from the service's central storage config.
    let store_db = daemon.expected_store_db(MODULE_ID);
    eprintln!(
        "[real-daemon] route-state store db at delivered path: {}",
        store_db.display()
    );
    assert!(
        store_db.is_file(),
        "route-state store must open at the daemon-delivered path {}",
        store_db.display()
    );
}

/// After a close, the daemon returns a fresh channel/epoch identity, and routing
/// serves the same selection request on the replacement binding.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_rebinds_after_route_close_with_fresh_epoch() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let first = route_open(&mut consumer, &daemon.rig, 1).await;
    let params = json!({
        "consumer": "mason",
        "requirements": { "iq": 20, "eq": 0 },
        "available_routes": [OPUS],
    });
    let before = select_with_runner(&mut consumer, first, 2, params.clone()).await;
    assert_selected(before, OPUS);

    route_close(&mut consumer, first).await;
    let rebound = route_open(&mut consumer, &daemon.rig, 3).await;
    assert_ne!(
        (first.channel, first.epoch),
        (rebound.channel, rebound.epoch),
        "a replacement binding must receive a fresh wire identity"
    );
    let after = select_with_runner(&mut consumer, rebound, 4, params).await;
    assert_selected(after, OPUS);
}

/// The module-level error contract holds through a real daemon: an unknown method
/// on the route channel returns a canonical Error frame, not a Response.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_unknown_method_returns_error_frame() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let route_channel = route_open(&mut consumer, &daemon.rig, 1).await;

    let frame = raw_route_frame(
        &mut consumer,
        route_channel,
        2,
        json!({ "method": "does.not.exist", "params": {} }),
    )
    .await;
    assert_eq!(
        frame.header.ty,
        FrameType::Error,
        "unknown method must return an Error frame: {}",
        String::from_utf8_lossy(&frame.body)
    );
    let body: subc_protocol::ErrorBody = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body.code, "unknown_method", "{body:?}");
}

/// With no available routes, a consumer receives a `no_route` Error frame
/// with `no_available_model` as its machine-readable reason.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_no_available_model_returns_typed_error() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let route_channel = route_open(&mut consumer, &daemon.rig, 1).await;

    let mut params = json!({
        "consumer": "mason",
        "requirements": { "iq": 50, "eq": 10 },
        "available_routes": [OPUS],
    });
    // Prove the route works and the runner is ready before taking away the
    // only candidate, so a startup refusal cannot stand in for exhaustion.
    let ready = select_with_runner(&mut consumer, route_channel, 2, params.clone()).await;
    assert_selected(ready, OPUS);
    // The availability inventory must be nonempty. An empty eligibility
    // subset instead says explicitly that none of those routes may be used.
    params["eligible_routes"] = json!([]);
    let (kind, body) = select_with_runner(&mut consumer, route_channel, 3, params).await;
    assert_eq!(
        kind,
        FrameType::Error,
        "empty availability should fail: {body}"
    );
    assert_eq!(body["code"], "no_route", "{body}");
    assert_eq!(
        body["detail"]["reason"], "no_available_model",
        "typed reason must cross the wire: {body}"
    );
}

/// The real daemon carries a `routing/v1` selection and the consumer's report
/// of the returned decision. The report can be retried on the same binding.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_serves_routing_v1_select_then_report() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    let entry = wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    assert!(
        entry["capabilities"]["provides"]
            .as_array()
            .is_some_and(|provided| provided.iter().any(|capability| capability == "routing/v1")),
        "the catalog entry must list routing/v1: {entry}"
    );

    let route_channel = route_open(&mut consumer, &daemon.rig, 1).await;

    let (kind, body) = select_with_runner(
        &mut consumer,
        route_channel,
        2,
        json!({ "consumer": "mason", "requirements": { "iq": 20 } }),
    )
    .await;
    assert_eq!(
        kind,
        FrameType::Response,
        "v1 route.select was refused: {body}"
    );
    let answer = &body["result"];
    let decision_id = answer["decision_id"]
        .as_str()
        .unwrap_or_else(|| panic!("v1 answer has no decision_id: {body}"));
    assert_eq!(answer["runner"]["module"], broca_stand_in::MODULE, "{body}");
    assert!(answer["expires_at_ms"].is_u64(), "{body}");
    eprintln!(
        "[real-daemon] v1 route.select -> {} on {}",
        answer["route"], answer["runner"]["module"]
    );

    let report = json!({
        "method": "route.report",
        "params": { "decision_id": decision_id, "outcome": "completed" }
    });
    let frame = raw_route_frame(&mut consumer, route_channel, 3, report.clone()).await;
    let body: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "route.report was refused: {body}"
    );
    assert_eq!(body["result"]["decision_id"], decision_id, "{body}");
    assert_eq!(body["result"]["outcome"], "completed", "{body}");
    let again = raw_route_frame(&mut consumer, route_channel, 4, report).await;
    assert_eq!(
        again.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&again.body)
    );
    let again: serde_json::Value = serde_json::from_slice(&again.body).unwrap();
    assert_eq!(again, body, "a repeated report returns the first answer");
}
