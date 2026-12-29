use std::{collections::BTreeMap, fmt::Write as _, path::Path, sync::Arc, time::Duration};

use cortexkit_role_routing::{
    capabilities::PINNABLE_MODELS,
    ops::{ROLE_DESCRIBE, ROUTE_PINNABLE_MODELS},
    pinnable_models::{check_pinnable_models, parse_pinnable_models_request, PinnableModelsAnswer},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{FactSource, RouteStateStore};
use subc_protocol::FrameType;

use crate::routing_v1::{
    account_classes_tests::{account_fact, oauth_reading, setup, NOW, OWNER, RUNNER},
    conformance_tests::{publish_fixture_models, reserved, Harness, Route},
    consumers, efforts,
};

const PROVIDER: &str = "synthetic";
const CONSUMER: &str = "mason";

fn fixture() -> Arc<Harness> {
    let (harness, mut credentials) = setup(PROVIDER, false);
    crate::account_state::initialize(harness.store()).unwrap();
    oauth_reading(10.0);

    let mut base = account_fact(PROVIDER);
    base.prompt_defaults
        .get_or_insert_with(Default::default)
        .variant = Some("low".into());
    let mut low = base.clone();
    low.variant = Some("low".into());
    let mut blocked = account_fact(PROVIDER);
    blocked.model_id = "model-blocked".into();
    blocked.scores.elo = 12_345.0;
    for row in [&base, &low, &blocked] {
        harness
            .store()
            .upsert_fact(row, FactSource::Override)
            .unwrap();
    }
    efforts::seed_for_test(
        harness.store_path(),
        "synthetic/model",
        efforts::test_graded("low", &["low"]),
    );
    publish_fixture_models(&mut credentials, RUNNER, &[base], true);
    credentials.catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(&json!({"catalog_version":42,"resolved_at_ms":NOW,"models":{
                "synthetic/model":{"existence":"present","model.name":"Birch Model"},
                "synthetic/model-blocked":{"existence":"present"}
            }}))
            .unwrap(),
        )
        .unwrap(),
    );
    harness.set_credentials(credentials);
    harness
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn checked_answer(params: &Value, answer: &Value) -> PinnableModelsAnswer {
    let request = parse_pinnable_models_request(params).unwrap();
    let answer = serde_json::from_value(answer.clone()).unwrap();
    check_pinnable_models(&request, &answer).unwrap();
    answer
}

async fn invalid(route: &Route, params: Value, field: &str) {
    let (ty, reply) = route.call(ROUTE_PINNABLE_MODELS, &params).await;
    assert_eq!(ty, FrameType::Error, "{params}: {reply}");
    assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
    assert_eq!(reply["detail"]["field"], field, "{params}: {reply}");
}

#[tokio::test]
async fn pinnable_models_validates_and_admits_before_loading_project() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    let project = "lookup-project";
    daemon.no_overrides(project);
    consumers::replace_catalog(&json!([{
        "module_id":"example-task", "nonce_verified":true,
        "role_declarations":{"routing/v1":{"consumers":[
            {"name":"example-task.lookup","kind":"search"}
        ]}}
    }]));
    let owner = harness.bind(reserved(OWNER), Some(project)).await;
    let kind_owner = harness.bind(reserved("example-task"), Some(project)).await;
    let foreign = harness
        .bind(reserved("unrelated-module"), Some(project))
        .await;
    let counts = harness.store().routing_call_counts().unwrap();
    let before = harness.store().writer_acquisition_count_for_test();
    for (consumer, code) in [
        ("unknown-task", "unknown_consumer"),
        (CONSUMER, "consumer_not_owned"),
        ("example-task.lookup", "consumer_not_owned"),
    ] {
        let (ty, reply) = foreign
            .call(
                ROUTE_PINNABLE_MODELS,
                &json!({
                    "consumer":consumer, "cursor":"bad-token"
                }),
            )
            .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], code, "{reply}");
        assert_eq!(reply["detail"]["consumer"], consumer, "{reply}");
    }
    invalid(
        &kind_owner,
        json!({"consumer":"example-task.lookup"}),
        "consumer",
    )
    .await;
    for (params, field) in [
        (json!([]), "params"),
        (json!({"consumer":""}), "consumer"),
        (json!({"consumer":CONSUMER,"project_id":null}), "project_id"),
        (json!({"consumer":CONSUMER,"query":false}), "query"),
        (
            json!({"consumer":CONSUMER,"query":"é".repeat(129)}),
            "query",
        ),
        (
            json!({"consumer":CONSUMER,"query":"/-_.:\u{2003}"}),
            "query",
        ),
        (json!({"consumer":CONSUMER,"limit":0}), "limit"),
        (json!({"consumer":CONSUMER,"limit":101}), "limit"),
        (json!({"consumer":CONSUMER,"limit":1.5}), "limit"),
        (json!({"consumer":CONSUMER,"cursor":[]}), "cursor"),
        (json!({"consumer":CONSUMER,"cursor":"bad-token"}), "cursor"),
    ] {
        invalid(&owner, params, field).await;
    }
    assert_eq!(daemon.gets(project), 0);
    assert!(daemon.reports().is_empty());
    assert_eq!(harness.store().writer_acquisition_count_for_test(), before);
    assert_eq!(harness.store().routing_call_counts().unwrap(), counts);
}

#[tokio::test]
async fn pinnable_models_advertises_and_pages_exact_select_rows() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let owner = harness.bind(reserved(OWNER), None).await;
    let describe = result(owner.call(ROLE_DESCRIBE, &json!({})).await);
    assert!(describe["ops"]
        .as_array()
        .unwrap()
        .contains(&json!(ROUTE_PINNABLE_MODELS)));
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!(PINNABLE_MODELS)));
    assert_eq!(
        crate::served_operations()
            .into_iter()
            .find(|op| op.name == ROUTE_PINNABLE_MODELS)
            .unwrap()
            .kind,
        crate::ManagementOperationKind::Query
    );

    let first = json!({"consumer":CONSUMER,"query":"MODEL","limit":1});
    let first_wire = result(owner.call(ROUTE_PINNABLE_MODELS, &first).await);
    let answer = checked_answer(&first, &first_wire);
    assert_eq!(
        answer.catalog_version,
        harness.store().catalog_fingerprint().unwrap()
    );
    assert_eq!(
        first_wire["models"],
        json!([{
            "provider": PROVIDER, "model":"model", "display_name":"Birch Model",
            "pinnable":true,"billing":"subscription","variants":["low"],
            "default_variant":"low","service_tiers":["standard"]
        }])
    );
    let cursor = answer.next_cursor.unwrap();
    let rest = json!({"consumer":CONSUMER,"query":"model","limit":3,"cursor":cursor});
    let rest_wire = result(owner.call(ROUTE_PINNABLE_MODELS, &rest).await);
    let rest_answer = checked_answer(&rest, &rest_wire);
    assert_eq!(rest_answer.catalog_version, answer.catalog_version);
    assert!(rest_wire.get("next_cursor").is_none());

    let (ty, selected) = owner
        .call(
            "route.select",
            &json!({
                "consumer":CONSUMER,"requirements":{"iq":0},"pin":"synthetic/model-blocked"
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{selected}");
    assert_eq!(
        rest_wire["models"],
        json!([{
            "provider":PROVIDER,"model":"model-blocked","pinnable":false,
            "billing":"subscription","variants":[],"service_tiers":[],
            "cause":{"code":selected["code"],"detail":selected["detail"]}
        }])
    );

    for params in [
        json!({"consumer":CONSUMER}),
        json!({"consumer":CONSUMER,"query":" \u{2003}\t"}),
    ] {
        let wire = result(owner.call(ROUTE_PINNABLE_MODELS, &params).await);
        checked_answer(&params, &wire);
        assert_eq!(wire["models"], first_wire["models"]);
        assert!(wire.get("next_cursor").is_none());
    }
    invalid(
        &owner,
        json!({"consumer":CONSUMER,"query":"birch","cursor":cursor}),
        "cursor",
    )
    .await;
    harness
        .edit_config(|config| config["models"]["synthetic/model"]["not_for"] = json!([CONSUMER]));
    invalid(&owner, rest, "cursor").await;
}

#[tokio::test]
async fn pinnable_models_keeps_nested_select_causes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    oauth_reading(10.0);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["subscription"] = json!(true);
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{PROVIDER:{"limit":1}}});
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    for (account, credential) in [
        ("oauth-account", "oauth:test"),
        ("apikey-account", "apikey:test"),
    ] {
        result(runner.call("route.account_for", &json!({
            "provider":PROVIDER,"model":"model","admission_id":format!("fill-{account}"),
            "conversation_key":account,"candidates":{"view_digest":format!("{account}-only"),
                "accounts":[{"account_id":account,"credential_id":credential}]}
        })).await);
    }
    let owner = harness.bind(reserved(OWNER), None).await;
    let wire = result(
        owner
            .call(
                ROUTE_PINNABLE_MODELS,
                &json!({"consumer":CONSUMER,"query":"model"}),
            )
            .await,
    );
    let (ty, selected) = owner
        .call(
            "route.select",
            &json!({
                "consumer":CONSUMER,"requirements":{"iq":0},"pin":"synthetic/model"
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{selected}");
    assert_eq!(
        selected["detail"]["causes"][0]["code"], "concurrent_limit",
        "{selected}"
    );
    assert_eq!(wire["models"][0]["pinnable"], false);
    assert_eq!(
        wire["models"][0]["cause"],
        json!({"code":selected["code"],"detail":selected["detail"]})
    );
}

#[tokio::test]
async fn pinnable_models_reads_stamped_settings_without_counting_or_reserving() {
    use crate::managed_settings::test_daemon;
    use subc_protocol::config::{ConfigApplyResult, ConfigGetReply, ConfigStatus};

    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    let project = "restricted-project";
    let user = json!({"consumers":{"mason":{"owner":OWNER,"mode":"demand"}}});
    let layer = json!({"consumers":{"mason":{"runners":[{
        "module":RUNNER,"routes":["synthetic/model-blocked"]
    }]}}});
    assert!(daemon.reports().is_empty());
    let mut view = test_daemon::project_view(&user, project, &layer);
    view.generation = 3;
    view.attempt = Some(5);
    view.status = ConfigStatus::Pending;
    daemon.deliver(project, ConfigGetReply::new(None, Some(view)));

    let owner = harness.bind(reserved(OWNER), None).await;
    let scoped = harness.bind(reserved(OWNER), Some(project)).await;
    let before_rows = crate::routing_v1::what_if_tests::rows(&harness);
    let before_accounts = crate::account_state::snapshot(harness.store()).unwrap();
    let before_counts = harness.store().routing_call_counts().unwrap();
    let before_commits = harness.store().writer_commit_count_for_test();
    let trace = striatum_store::writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let params = json!({"consumer":CONSUMER});
    let ((unscoped, scoped), catalog_calls) = crate::fusiform_catalog::count_calls(async {
        let unscoped = result(owner.call(ROUTE_PINNABLE_MODELS, &params).await);
        let scoped = result(scoped.call(ROUTE_PINNABLE_MODELS, &params).await);
        (unscoped, scoped)
    })
    .await;
    assert_eq!(unscoped["models"][0]["model"], "model");
    assert_eq!(scoped["models"], json!([]));
    assert_eq!(catalog_calls, 0);
    assert_eq!(
        harness.store().routing_call_counts().unwrap(),
        before_counts,
        "pinnable model lookups must not count calls"
    );
    // The catalog reads its generation on the writer connection. That does not
    // enter a write transaction or commit any pages.
    assert!(trace.entries().is_empty(), "{:?}", trace.entries());
    assert_eq!(
        harness.store().writer_commit_count_for_test(),
        before_commits
    );
    assert_eq!(
        crate::routing_v1::what_if_tests::rows(&harness),
        before_rows
    );
    assert_eq!(
        *crate::account_state::snapshot(harness.store()).unwrap(),
        *before_accounts
    );
    assert_eq!(daemon.gets(project), 1);
    let reports = daemon.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].project_id.as_deref(), Some(project));
    assert_eq!(reports[0].result, ConfigApplyResult::Ack);
}

#[tokio::test]
async fn pinnable_models_does_not_refresh_lapsed_inputs() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let owner = harness.bind(reserved(OWNER), None).await;
    let now = NOW + 2 * 24 * 60 * 60_000;
    let _later = crate::InjectedClock::set(now);
    let (vault_wake, runner_wake) = {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        credentials.runner_describe_connected.insert(RUNNER.into());
        assert!(credentials.vault_list_lapsed(now));
        assert!(credentials.runner_list_lapsed(now));
        (
            credentials.vault_list_wake.clone(),
            credentials.runner_catalog_wake.clone(),
        )
    };
    let (ty, reply) = owner
        .call(ROUTE_PINNABLE_MODELS, &json!({"consumer":CONSUMER}))
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "routing_not_ready", "{reply}");
    for wake in [vault_wake, runner_wake] {
        assert!(tokio::time::timeout(Duration::ZERO, wake.notified())
            .await
            .is_err());
    }
}

#[tokio::test]
async fn pinnable_models_vectors_match_served_frames() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let owner = harness.bind(reserved(OWNER), None).await;
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-pinnable-models-v1");
    let update = std::env::var_os("UPDATE_ROUTE_PINNABLE_MODELS_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut samples = BTreeMap::new();
    let mut cursor = Value::Null;
    for (name, ty) in [
        ("first-page.json", FrameType::Response),
        ("last-page.json", FrameType::Response),
        ("wrong-query-cursor.json", FrameType::Error),
    ] {
        let params = match name {
            "first-page.json" => json!({"consumer":CONSUMER,"query":"model","limit":1}),
            "last-page.json" => json!({"consumer":CONSUMER,"query":"model","cursor":cursor}),
            _ => json!({"consumer":CONSUMER,"query":"birch","cursor":cursor}),
        };
        let frame = owner.request_frame(ROUTE_PINNABLE_MODELS, &params);
        let mut sample = b"{\"request\":".to_vec();
        sample.extend_from_slice(&frame.body);
        let reply = harness.handle(frame).await;
        assert_eq!(
            reply.header.ty,
            ty,
            "{name}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        if name == "first-page.json" {
            let reply: Value = serde_json::from_slice(&reply.body).unwrap();
            cursor = reply["result"]["next_cursor"].clone();
            assert!(cursor.is_string(), "{reply}");
        }
        sample.extend_from_slice(b",\"reply\":");
        sample.extend_from_slice(&reply.body);
        sample.push(b'}');
        samples.insert(name, sample);
    }

    let mut sums = String::new();
    for (name, sample) in samples {
        writeln!(sums, "{:x}  {name}", Sha256::digest(&sample)).unwrap();
        if update {
            std::fs::write(dir.join(name), &sample).unwrap();
        }
        assert_eq!(std::fs::read(dir.join(name)).unwrap(), sample, "{name}");
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
}
