//! The caller remains `reserved:colliculus`, while the account decision records
//! the agent named by the daemon's scope stamp.

use std::collections::BTreeMap;

use subc_protocol::{
    call_mode::CallMode,
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    session::ModuleControlRequest,
    BindIdentity, Frame, Principal, RouteTarget,
};

use super::{key, media_credentials, Arc, FrameType, Harness, Route};
use crate::routing_v1::concurrency_samples_tests::verify_samples;
use serde_json::{json, Value};

const AGENT: &str = "agent_example";
const RUN: &str = "run_example";
const CARRIER: &str = "colliculus";
const NOW: u64 = 1_800_000_000_000;

fn principal(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn head_stamp() -> ScopeStamp {
    let mut attributes = ScopeAttributes::default();
    attributes.agent_id = Some(AGENT.into());
    ScopeStamp::new(principal("prefrontal"), "scope-head", 1, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(attributes)
}

fn head_run_stamp() -> ScopeStamp {
    let mut stamp = head_stamp();
    stamp.attributes.run_id = Some(RUN.into());
    stamp
}

fn worker_stamp() -> ScopeStamp {
    let mut attributes = ScopeAttributes::default();
    attributes.run_id = Some(RUN.into());
    attributes.on_behalf_of_agent = Some(AGENT.into());
    ScopeStamp::new(
        principal("prefrontal"),
        "scope-worker",
        1,
        ScopeKind::Ephemeral,
    )
    .with_owner_authorized(true)
    .with_attributes(attributes)
}

fn bind_body(
    channel: u16,
    epoch: u32,
    module: &str,
    scope: Option<ScopeStamp>,
    call_mode: Option<CallMode>,
) -> Value {
    serde_json::to_value(ModuleControlRequest::RouteBind {
        route_channel: channel,
        epoch,
        target: RouteTarget::ManagementSurface {
            module_id: crate::DEFAULT_MODULE_ID.into(),
        },
        identity: BindIdentity::new("attributed-agent-example", "session-example"),
        principal: Some(principal(module)),
        consumer_capabilities: None,
        role_versions: None,
        admission_facts: None,
        scope,
        call_mode,
    })
    .unwrap()
}

async fn bind_codemode(harness: &Arc<Harness>, module: &str, scope: Option<ScopeStamp>) -> Route {
    let channel = harness.reserve_channel();
    harness
        .bind_frame(
            bind_body(channel, 1, module, scope, Some(CallMode::Codemode)),
            channel,
            1,
        )
        .await
}

fn harness() -> Arc<Harness> {
    let harness = Harness::new("attributed-agent");
    crate::routing_v1::consumers::replace_catalog(&json!([
        {"module_id": CARRIER, "nonce_verified": true, "role_declarations": {
            "routing/v1": {"consumers": [{"name": "colliculus.image", "kind": "image"}]},
            "media-provider/v1": {"engines": [{"kind": "image", "provider": "media-vendor",
                "model": "synthetic-image", "local": false, "formats": ["image/png"],
                "latency_class": "interactive"}]}
        }}
    ]));
    harness.set_credentials(media_credentials(vec![key("synthetic-media-key")]));
    harness
}

fn select_params() -> Value {
    json!({"consumer": "colliculus.image", "kind": "image", "requirements": {}, "privacy": "remote_allowed"})
}

fn account_params(select: &Value, id: &str) -> Value {
    json!({"admission_id": id, "conversation_key": id, "hold_wait_max_s": 0,
        "decision_id": select["decision_id"], "provider": select["engine"]["provider"],
        "model": select["engine"]["model"]})
}

async fn selected(route: &Route) -> Value {
    let (frame, reply) = route.call("route.select", &select_params()).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let result = reply["result"].clone();
    assert_eq!(result["engine"]["model"], "synthetic-image");
    assert!(result.get("attributed_agent").is_none(), "{result}");
    result
}

async fn admit(harness: &Harness, route: &Route, select: &Value, id: &str) -> String {
    let (frame, reply) = route
        .call("route.account_for", &account_params(select, id))
        .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let result = &reply["result"];
    assert_eq!(result["admission"]["state"], "reserved", "{result}");
    assert!(result.get("attributed_agent").is_none(), "{result}");
    let row = harness
        .store()
        .account_decisions("serve", 10)
        .unwrap()
        .into_iter()
        .find(|row| row.admission_id.as_deref() == Some(id))
        .expect("stored account decision");
    assert_eq!(row.principal, "reserved:colliculus");
    row.decision_json
}

#[tokio::test]
async fn scoped_image_calls_attribute_account_decisions() {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let harness = harness();
    let mut samples = BTreeMap::new();
    let epoch = 1;

    for (name, stamp, mode, field) in [
        ("head", head_stamp(), None, "agent_id"),
        (
            "worker",
            worker_stamp(),
            Some(CallMode::Codemode),
            "on_behalf_of_agent",
        ),
    ] {
        let channel = harness.reserve_channel();
        let bind = bind_body(channel, epoch, CARRIER, Some(stamp), mode);
        samples.insert(
            format!("{name}.bind.json"),
            serde_json::to_vec(&bind).unwrap(),
        );
        let route = harness.bind_frame(bind, channel, epoch).await;
        let caller = crate::routing_v1::Caller::for_route(channel, epoch);
        assert_eq!(caller.principal, "reserved:colliculus");
        assert_eq!(
            caller.scope_authority.unwrap().run_id.as_deref(),
            (name == "worker").then_some(RUN)
        );

        let request = route.request_frame("route.select", &select_params());
        samples.insert("select-media.request.json".into(), request.body);
        let select = selected(&route).await;
        let json = admit(&harness, &route, &select, name).await;
        let decision: Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            decision["attributed_agent"],
            json!({(field): AGENT}),
            "{name} scope"
        );
        samples.insert(format!("{name}.account-decision.json"), json.into_bytes());

        // A delegation change closes the old route with an ordinary Goodbye.
        let goodbye = Frame::build(
            FrameType::Goodbye,
            crate::control_flags(),
            channel,
            epoch,
            0,
            vec![],
        )
        .unwrap();
        assert!(harness.dispatch(goodbye).await.recv().await.is_none());
        assert!(crate::route_scope(channel, epoch).is_none());
        let stale = route.request_frame("route.select", &select_params());
        assert!(harness.dispatch(stale).await.recv().await.is_none());

        if name == "worker" {
            let bind = bind_body(channel, epoch + 1, CARRIER, None, None);
            let unscoped = harness.bind_frame(bind, channel, epoch + 1).await;
            let select = selected(&unscoped).await;
            let recorded = admit(&harness, &unscoped, &select, "unscoped").await;
            let decision: Value = serde_json::from_str(&recorded).unwrap();
            assert!(decision.get("attributed_agent").is_none(), "{decision}");
        }
    }
    verify_samples(
        samples,
        "route-attributed-agent-v1",
        "UPDATE_ROUTE_ATTRIBUTED_AGENT_VECTORS",
    );
}

#[tokio::test]
async fn caller_bearing_admission_records_the_agent_from_its_head_stamp() {
    let harness = Harness::new("attributed-caller-bearing");
    harness.install_facts(&[crate::tests::fact("fixture-vendor", "fixture-model")]);
    let channel = harness.reserve_channel();
    let runner = harness
        .bind_frame(
            bind_body(channel, 1, "broca", Some(head_stamp()), None),
            channel,
            1,
        )
        .await;
    let (frame, reply) = runner.call("route.account_for", &json!({
        "provider":"fixture-vendor", "model":"fixture-model", "admission_id":"fixture-head-admit",
        "conversation_key":"fixture-thread", "caller":{"runner":"broca"}
    })).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let decision = harness
        .store()
        .account_decision(reply["result"]["reason"]["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(decision.principal, "reserved:broca");
    assert_eq!(
        serde_json::from_str::<Value>(&decision.decision_json).unwrap()["attributed_agent"],
        json!({"agent_id":AGENT})
    );
}

fn unbound_account_params(id: &str) -> Value {
    json!({"provider":"fixture-vendor", "model":"fixture-model", "admission_id":id,
        "conversation_key":id, "hold_wait_max_s":0})
}

#[tokio::test]
async fn run_scope_does_not_grant_session_owner_admission() {
    let harness = Harness::new("run-scope-session-authority");
    harness.install_facts(&[crate::tests::fact("fixture-vendor", "fixture-model")]);
    crate::routing_v1::consumers::replace_catalog(&json!([{
        "module_id":"prefrontal", "nonce_verified":true, "provides":["agent-host/v1"]
    }]));

    let head = bind_codemode(&harness, "stranger", Some(head_stamp())).await;
    let (frame, reply) = head
        .call("route.account_for", &unbound_account_params("head"))
        .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["admission"]["state"], "reserved", "{reply}");
    assert!(harness
        .store()
        .v1_admission(r#"session:["reserved:prefrontal","scope-head"]"#, "head")
        .unwrap()
        .is_some());

    let params = unbound_account_params("not-a-head");
    let unscoped = bind_codemode(&harness, "stranger", None).await;
    let (frame, refusal) = unscoped.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "account_not_authorized", "{refusal}");

    let run = bind_codemode(&harness, "stranger", Some(head_run_stamp())).await;
    let (frame, reply) = run.call("route.account_for", &params).await;
    assert_eq!(
        frame,
        FrameType::Error,
        "run scope must not grant session owner admission"
    );
    assert_eq!(reply["code"], refusal["code"], "{reply}");
    assert_eq!(reply["detail"], refusal["detail"], "{reply}");
}

#[tokio::test]
async fn run_scope_attributes_runner_admission_without_marking_it_a_head_call() {
    let harness = Harness::new("run-scope-runner-admission");
    harness.install_facts(&[crate::tests::fact("fixture-vendor", "fixture-model")]);

    for (id, stamp, head_call_source) in [
        ("head", head_stamp(), json!("scope")),
        ("run", head_run_stamp(), Value::Null),
    ] {
        let runner = bind_codemode(&harness, "broca", Some(stamp)).await;
        crate::take_operator_infos();
        let (frame, reply) = runner
            .call("route.account_for", &unbound_account_params(id))
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["admission"]["state"], "reserved", "{reply}");
        let decision = harness
            .store()
            .account_decision(reply["result"]["reason"]["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(decision.principal, "reserved:broca");
        assert_eq!(
            serde_json::from_str::<Value>(&decision.decision_json).unwrap()["attributed_agent"],
            json!({"agent_id":AGENT})
        );

        let calls: Vec<Value> = crate::take_operator_infos()
            .iter()
            .filter_map(|line| line.strip_prefix("routing account call "))
            .map(|body| serde_json::from_str(body).unwrap())
            .collect();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(
            calls[0].get("head_call_source"),
            Some(&head_call_source),
            "{id} scope"
        );
        assert_eq!(calls[0]["head_call"], id == "head", "{id} scope");
    }
}

#[tokio::test]
async fn run_scope_does_not_grant_consumer_ownership() {
    let harness = Harness::new("run-scope-consumer-ownership");
    harness.edit_config(|config| {
        config["consumers"]["codemode"] = json!({"owner":"prefrontal", "pay_per_token":true});
    });
    crate::routing_v1::conformance_tests::install_catalog(
        &harness,
        &cortexkit_role_routing_conformance::fixture::catalog(),
    );
    let params = json!({"consumer":"codemode", "requirements":{"iq":30}});

    let head = bind_codemode(&harness, "broca", Some(head_stamp())).await;
    let (frame, reply) = head.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");

    let run = bind_codemode(&harness, "broca", Some(head_run_stamp())).await;
    let (frame, reply) = run.call("route.select", &params).await;
    assert_eq!(
        frame,
        FrameType::Error,
        "run scope must not grant consumer ownership"
    );
    assert_eq!(reply["code"], "consumer_not_owned", "{reply}");
    assert_eq!(reply["detail"]["consumer"], "codemode", "{reply}");
}

#[tokio::test]
async fn attribution_grants_nothing_and_a_request_cannot_supply_it() {
    let harness = harness();
    let channel = harness.reserve_channel();
    let carrier = harness
        .bind_frame(
            bind_body(channel, 1, CARRIER, Some(head_stamp()), None),
            channel,
            1,
        )
        .await;
    let mut fake_select = select_params();
    fake_select["attributed_agent"] = json!({"agent_id": "agent_fake"});
    let select = selected(&carrier).await;
    let mut fake_account = account_params(&select, "forged");
    fake_account["attributed_agent"] = json!({"on_behalf_of_agent": "agent_fake"});
    for (method, params) in [
        ("route.select", fake_select),
        ("route.account_for", fake_account),
    ] {
        let (frame, refusal) = carrier.call(method, &params).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], "invalid_request", "{refusal}");
        assert_eq!(refusal["detail"]["field"], "attributed_agent", "{refusal}");
    }

    let channel = harness.reserve_channel();
    let stranger = harness
        .bind_frame(
            bind_body(channel, 1, "stranger", Some(head_stamp()), None),
            channel,
            1,
        )
        .await;
    let (frame, refusal) = stranger.call("route.select", &select_params()).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "consumer_not_owned", "{refusal}");
    let (frame, refusal) = stranger
        .call("route.account_for", &account_params(&select, "stranger"))
        .await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "account_not_authorized", "{refusal}");
    assert!(harness
        .store()
        .account_decisions("serve", 10)
        .unwrap()
        .is_empty());
}

#[test]
fn manifest_accepts_delegated_attribution_and_worker_runs() {
    let capabilities = crate::manifest(crate::DEFAULT_MODULE_ID)
        .capabilities
        .unwrap();
    for id in [
        "scope-on-behalf-of/v1",
        "worker-runs/v1",
        "agent-run-scopes/v1",
    ] {
        assert!(
            capabilities.provides.iter().any(|provided| provided == id),
            "{id}"
        );
    }
}
