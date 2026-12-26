use cortexkit_claustrum_client::{
    ChargeBasis, ChargeBasisSource, ListedCredential, ScopedCredentialListing,
};

use super::budget_tests::{allow, running_owner, Provider};
use super::*;
use crate::routing_v1::{consumers, runners::DescribeCache};

const MODEL: &str = "gpt-6-luna";
const PLATFORM: &str = "openai-platform";
const KEY: &str = "apikey:openai";

#[tokio::test]
async fn covered_platform_key_is_automatic_and_admitted_without_a_spending_ask() {
    let harness = bench_fixture_with_keys("covered-platform-key", vec![covered_key()]);
    assert!(harness.store().get_facts().unwrap().is_empty());
    publish_openai_plane(&harness, &catalog());
    load_catalog(&harness, &catalog());

    let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let user = harness.bind(json!({"kind":"direct"}), None).await;
    let request = json!({"consumer":"prefrontal.mason", "requirements":{"iq":0}, "detail":true});
    let (frame, selected) = mason.call("route.select", &request).await;
    assert_eq!(
        frame,
        FrameType::Response,
        "automatic covered alias: {selected}"
    );
    assert_eq!(
        selected["result"]["route"]["provider"], PLATFORM,
        "{selected}"
    );
    assert_eq!(selected["result"]["route"]["model"], MODEL, "{selected}");
    let (frame, admitted) = broca
        .call(
            "route.account_for",
            &json!({
                "provider":PLATFORM, "model":MODEL, "conversation_key":"plan-conversation",
                "admission_id":"plan-admission", "initial_input_bytes":4096,
                "decision_id":selected["result"]["decision_id"],
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], KEY,
        "{admitted}"
    );
    assert!(tracker.calls.lock().unwrap().is_empty());

    let (frame, picker) = user
        .call("route.head_choices", &json!({"runner_module":"broca"}))
        .await;
    assert_eq!(frame, FrameType::Response, "{picker}");
    let models = picker["result"]["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{picker}");
    assert_eq!(models[0]["provider"], PLATFORM, "{picker}");
    assert_eq!(models[0]["billing"], "subscription", "{picker}");
    assert_eq!(models[0]["pin_only"], false, "{picker}");
    for consumer in [
        "prefrontal.mason",
        "prefrontal.sidekick",
        "magic-context.summary",
    ] {
        let (frame, preview) = user
            .call("route.what_if", &json!({"consumer":consumer,"iqs":[0]}))
            .await;
        assert_eq!(frame, FrameType::Response, "{consumer}: {preview}");
        let pick = &preview["result"]["results"][0]["pick"];
        assert_eq!(
            pick["route"],
            format!("{PLATFORM}/{MODEL}"),
            "{consumer}: {preview}"
        );
        assert_eq!(pick["billing"], "subscription", "{consumer}: {preview}");
    }
    let (frame, page) = user.call("route.settings_page", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{page}");
    let plan = page["result"]["plans"]
        .as_array()
        .unwrap()
        .iter()
        .find(|plan| plan["id"] == PLATFORM)
        .unwrap();
    assert_eq!(plan["billing"], "subscription", "{plan}");
    assert!(plan["paid_automatic"].is_null(), "{plan}");
    assert!(!harness.config_path_for_test().exists());

    harness.edit_config(|config| config["providers"][PLATFORM] = json!({"subscription":false}));
    let (frame, refused) = mason.call("route.select", &request).await;
    assert_eq!(
        frame,
        FrameType::Error,
        "subscription=false must restore pin-only: {refused}"
    );
    let (frame, preview) = user
        .call(
            "route.what_if",
            &json!({"consumer":"prefrontal.mason","iqs":[0]}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{preview}");
    let point = &preview["result"]["results"][0];
    assert!(point["pick"].is_null(), "{preview}");
    assert!(
        point["excluded"].as_array().unwrap().iter().any(|entry| {
            entry["route"] == format!("{PLATFORM}/{MODEL}") && entry["setting"] == "built_in"
        }),
        "{preview}"
    );
    let (frame, admitted) = broca
        .call(
            "route.account_for",
            &json!({
                "provider":PLATFORM, "model":MODEL, "conversation_key":"paid-conversation",
                "admission_id":"paid-admission", "initial_input_bytes":4096,
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    let calls = tracker.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
}

#[tokio::test]
async fn mixed_platform_keys_admit_only_the_covered_key_for_automatic_work() {
    let metered = ListedCredential {
        id: "apikey:openai:metered-sibling".into(),
        charge_basis: ChargeBasis::MeteredApi,
        ..platform_key()
    };
    let harness = bench_fixture_with_keys("mixed-platform-keys", vec![metered, covered_key()]);
    publish_openai_plane(&harness, &catalog());
    load_catalog(&harness, &catalog());

    let tracker = Provider::register(&harness, running_owner(), vec![]).await;
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let (frame, selected) = mason
        .call(
            "route.select",
            &json!({
                "consumer":"prefrontal.mason", "requirements":{"iq":0},
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    assert_eq!(
        selected["result"]["route"]["provider"], PLATFORM,
        "{selected}"
    );
    assert!(
        selected["result"]["runner"]["auth"]["credential_id"].is_null(),
        "{selected}"
    );
    let (frame, admitted) = broca
        .call(
            "route.account_for",
            &json!({
                "provider":PLATFORM, "model":MODEL, "conversation_key":"fixture-mixed",
                "admission_id":"fixture-mixed", "initial_input_bytes":4096,
                "decision_id":selected["result"]["decision_id"],
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], KEY,
        "{admitted}"
    );
    assert!(tracker.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_gateway_borrowing_platform_models_stays_metered() {
    let gateway = ListedCredential {
        id: "gateway:example".into(),
        auth_method: Some("gateway".into()),
        categories: vec!["llm-gateway".into()],
        ..covered_key()
    };
    let harness = bench_fixture_with_keys("gateway-platform-models", vec![gateway]);
    let mut snapshot = catalog();
    snapshot["login_methods"][0]["auth_methods"] = json!(["gateway"]);
    publish_plane(&harness, &snapshot, "gateway");
    load_catalog(&harness, &snapshot);
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let (frame, refused) = mason
        .call(
            "route.select",
            &json!({
                "consumer":"prefrontal.mason", "requirements":{"iq":0}, "detail":true,
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    let user = harness.bind(json!({"kind":"direct"}), None).await;
    let (frame, picker) = user
        .call("route.head_choices", &json!({"runner_module":"broca"}))
        .await;
    assert_eq!(frame, FrameType::Response, "{picker}");
    let models = picker["result"]["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{picker}");
    assert_eq!(models[0]["provider"], PLATFORM, "{picker}");
    assert_eq!(models[0]["billing"], "per_token", "{picker}");
    assert_eq!(models[0]["pin_only"], true, "{picker}");
}

#[tokio::test]
async fn absent_settings_selects_and_admits_pinned_openai_platform_key() {
    let harness = bench_fixture("pinned-platform-key");
    assert!(harness.store().get_facts().unwrap().is_empty());
    publish_openai_plane(&harness, &catalog());
    load_catalog(&harness, &catalog());

    let bench = harness.bind(reserved("ck-bench"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let (type_bare, bare) = broca
        .call(
            "route.account_for",
            &json!({
                "provider":PLATFORM, "model":MODEL,
                "conversation_key":"bench-direct", "admission_id":"bench-direct",
            }),
        )
        .await;
    println!("model runner direct admission ({type_bare:?}): {bare}");

    let (ty, reply) = bench.call("route.select", &select_pin()).await;
    println!("benchmark platform pin ({ty:?}): {reply}");
    assert_eq!(ty, FrameType::Response, "{reply}");
    let selected = &reply["result"];
    assert_eq!(
        selected["route"],
        json!({"provider":PLATFORM,"model":MODEL})
    );
    assert_eq!(selected["runner"]["module"], "broca");
    assert_eq!(selected["runner"]["harness"], "broca");
    assert!(selected["decision_id"].is_string(), "{reply}");
    assert_eq!(type_bare, FrameType::Response, "{bare}");
    assert_eq!(bare["result"]["account"]["credential_id"], KEY);

    let (ty, admitted) = broca
        .call(
            "route.account_for",
            &json!({
                "provider":PLATFORM, "model":MODEL, "decision_id":selected["decision_id"],
                "conversation_key":"bench", "admission_id":"bench-admission",
            }),
        )
        .await;
    println!("model runner selected admission ({ty:?}): {admitted}");
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["account"]["credential_id"], KEY);

    let (ty, unpinned) = bench
        .call(
            "route.select",
            &json!({
                "consumer":"ck-bench", "requirements":{"iq":0}, "detail":true,
            }),
        )
        .await;
    assert_eq!(
        ty,
        FrameType::Error,
        "an unpinned request must not spend API credits: {unpinned}"
    );
    assert!(
        !harness.config_path_for_test().exists(),
        "routing must not create settings for a pin"
    );
}

/// The key's provider has no catalog rows and borrows those of `openai`, so a cap
/// is checked with the price stated there.
#[tokio::test]
async fn a_dollar_cap_reads_the_price_of_a_borrowed_model() {
    let harness = bench_fixture("capped-platform-key");
    publish_openai_plane(&harness, &catalog());
    load_catalog(&harness, &catalog());
    let bench = harness.bind(reserved("ck-bench"), None).await;
    let mut request = select_pin();
    // A thousand tokens cost half a cent.
    request["requirements"]["input_tokens"] = json!(1_000);
    request["requirements"]["max_cost_usd"] = json!(0.005);
    let (ty, reply) = bench.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["route"]["provider"], PLATFORM, "{reply}");
    assert_eq!(
        reply["result"]["price"],
        json!({"basis":"metered", "rates_per_mtok":{"input":5, "output":30}}),
        "{reply}"
    );
    request["requirements"]["max_cost_usd"] = json!(0.004);
    let (ty, reply) = bench.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert!(
        reply["message"].as_str().unwrap().contains("max_cost_usd"),
        "{reply}"
    );
}

/// The price in the answer goes up with the prompt's size, and the cap is
/// checked with that same price.
#[tokio::test]
async fn a_dollar_cap_reads_the_price_of_the_requests_own_size() {
    let harness = bench_fixture("capped-long-prompt");
    let mut stepped = catalog();
    let model = &mut stepped["models"][format!("openai/{MODEL}")];
    for (step, dollars) in [(1_000, 20), (2_000, 40)] {
        model[format!("rate.input.above_context.{step}")] =
            json!({"state":"priced","currency":"USD","units":dollars,"exponent":0});
    }
    publish_openai_plane(&harness, &stepped);
    load_catalog(&harness, &stepped);
    let bench = harness.bind(reserved("ck-bench"), None).await;
    for (input_tokens, rate, fits, too_low) in [
        (1_000, 5, 0.005, 0.004),
        (1_001, 20, 0.0201, 0.02),
        (2_000, 20, 0.0401, 0.039),
        (2_001, 40, 0.0801, 0.08),
    ] {
        let mut request = select_pin();
        request["requirements"]["input_tokens"] = json!(input_tokens);
        request["requirements"]["max_cost_usd"] = json!(fits);
        let (ty, reply) = bench.call("route.select", &request).await;
        assert_eq!(ty, FrameType::Response, "{input_tokens}: {reply}");
        assert_eq!(
            reply["result"]["price"]["rates_per_mtok"]["input"], rate,
            "{input_tokens}: {reply}"
        );
        request["requirements"]["max_cost_usd"] = json!(too_low);
        let (ty, reply) = bench.call("route.select", &request).await;
        assert_eq!(ty, FrameType::Error, "{input_tokens}: {reply}");
        assert!(
            reply["message"].as_str().unwrap().contains("max_cost_usd"),
            "{input_tokens}: {reply}"
        );
    }
}

#[tokio::test]
async fn absent_settings_pin_refusal_names_missing_catalog_row() {
    let harness = bench_fixture("pinned-platform-key-no-model");
    let mut empty = catalog();
    empty["models"] = json!({});
    empty["login_methods"] = json!([]);
    load_catalog(&harness, &empty);
    let bench = harness.bind(reserved("ck-bench"), None).await;
    let (ty, reply) = bench.call("route.select", &select_pin()).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "missing_capability", "{reply}");
    let message = reply["message"].as_str().unwrap();
    assert!(
        message.contains(&format!("no usable model `{PLATFORM}/{MODEL}`")),
        "{message}"
    );
    assert_eq!(
        reply["detail"]["catalog"],
        json!({
            "pin":format!("{PLATFORM}/{MODEL}"), "reason":"no_eligible_catalog_row",
        })
    );
}

#[test]
fn platform_key_catalog_refresh_preserves_existing_provider_discovery() {
    let harness = bench_fixture("existing-platform-key-catalog");
    let mut snapshot = catalog();
    let original = format!("openai/{MODEL}");
    let initial =
        crate::fusiform_catalog::decode_catalog_get(snapshot.to_string().as_bytes()).unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(harness.store(), &initial, None, Some("openai"))
        .unwrap();

    snapshot["catalog_version"] = json!(2);
    snapshot["models"]["openai/next-model"] = snapshot["models"][&original].clone();
    snapshot["models"]["unrelated/next-model"] = snapshot["models"][&original].clone();
    load_catalog(&harness, &snapshot);
    let stored: BTreeSet<_> = harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .map(|fact| striatum_core::fact_to_route(fact).route_key)
        .collect();
    assert_eq!(stored, [original, "openai/next-model".into()].into());
}

#[test]
fn platform_key_uses_catalog_target_for_first_billing_plane() {
    let harness = bench_fixture("first-platform-key-billing-plane");
    assert!(harness.store().get_facts().unwrap().is_empty());
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(catalog().to_string().as_bytes()).unwrap();
    let shared = harness.credentials();
    let credentials = shared.lock().unwrap();
    assert_eq!(
        credentials.plane_keys_for_catalog(&snapshot),
        [("openai".into(), "apikey".into())].into(),
    );
}

fn select_pin() -> Value {
    json!({
        "consumer":"ck-bench", "requirements":{"iq":0},
        "pin":format!("{PLATFORM}/{MODEL}"), "detail":true,
    })
}

fn bench_fixture(label: &str) -> Arc<Harness> {
    bench_fixture_with_keys(label, vec![platform_key()])
}

fn platform_key() -> ListedCredential {
    ListedCredential {
        id: KEY.into(),
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        categories: vec!["llm-provider".into(), "media-provider".into()],
        provider_ids: vec![PLATFORM.into()],
        serves: vec!["openai".into()],
        state: "active".into(),
        ..Default::default()
    }
}

fn covered_key() -> ListedCredential {
    ListedCredential {
        charge_basis: ChargeBasis::SubscriptionIncluded,
        charge_basis_source: ChargeBasisSource::Override,
        ..platform_key()
    }
}

fn bench_fixture_with_keys(label: &str, keys: Vec<ListedCredential>) -> Arc<Harness> {
    let harness = Harness::without_settings(label);
    assert!(!harness.config_path_for_test().exists());
    let config = harness.operator_config();
    assert!(config.v1_runners().is_empty());
    assert!(config.v1_consumers().is_empty());
    let listing = ScopedCredentialListing {
        view: "bench-vault".into(),
        credentials: keys,
        ..Default::default()
    };
    let now = crate::now_ms();
    let quota = crate::ACCOUNT_QUOTA.get().unwrap();
    crate::account_quota::apply_roster_listing(&mut quota.lock().unwrap(), &listing, now as i64);
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.apply_listing(&listing, now);
    install_broca(&mut credentials, now);
    harness
}

fn catalog() -> Value {
    let model_key = format!("openai/{MODEL}");
    let input = json!({"state":"priced","currency":"USD","units":5,"exponent":0});
    let output = json!({"state":"priced","currency":"USD","units":30,"exponent":0});
    json!({
        "catalog_version":1, "resolved_at_ms":crate::now_ms(),
        "quality_scores":{"graded_by":"operator", "graded_at_ms":crate::now_ms()},
        "login_methods":[{"model":model_key,"auth_methods":["apikey","chatgpt"]}],
        "models":{(&model_key):{
            "existence":"present", "model.type":"chat",
            "quality.elo":1800, "quality.eq":1700,
            "capability.tool_call":true, "capability.structured_output":true,
            "capability.reasoning_options":[{"type":"effort","values":["low","high"]}],
            "limit.context":1_050_000, "limit.output":128_000,
            "wire.family":"openai.responses", "wire.api":"https://api.openai.com/v1/responses",
            "rate.input":input, "rate.output":output,
        }},
    })
}

fn load_catalog(harness: &Harness, catalog: &Value) {
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(catalog.to_string().as_bytes()).unwrap();
    let shared = harness.credentials();
    crate::fusiform_catalog::apply_mapped_catalog(harness.store(), &snapshot, Some(&shared), None)
        .unwrap();
    crate::account_quota::refresh_serving_methods(
        crate::ACCOUNT_QUOTA.get().unwrap(),
        harness.store(),
        &shared,
        &harness.config_path_for_test(),
    );
}

fn publish_openai_plane(harness: &Harness, catalog: &Value) {
    publish_plane(harness, catalog, "apikey");
}

fn publish_plane(harness: &Harness, catalog: &Value, method: &str) {
    let model_key = format!("openai/{MODEL}");
    let plane = json!({
        "plane":{"provider_id":"openai", "auth_method":method, "kind":"upstream"},
        "models":{(&model_key):catalog["models"][&model_key]},
    });
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let billing = credentials
        .billing_catalog
        .clone()
        .with_test_plane(plane.to_string().as_bytes());
    credentials.publish_billing_catalog(billing);
}

fn install_broca(credentials: &mut BrocaCredentials, now: u64) {
    let hello: Value = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-one-harness-1203/hello-routing-slot.json"
    ))
    .unwrap();
    let modules = json!([
        {"module_id":"broca", "nonce_verified":true, "incarnation":"daemon-a", "spawn":7,
            "role_declarations":{"routing/v1":hello}},
        {"module_id":"ck-bench", "nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":[{"name":"ck-bench"}]}}},
        {"module_id":"prefrontal", "nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":[
                {"name":"prefrontal.mason"}, {"name":"prefrontal.sidekick"}
            ]}}},
        {"module_id":"magic-context", "nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":[{"name":"magic-context.summary"}]}}}
    ]);
    consumers::replace_catalog(&modules);
    let mut cache = DescribeCache::default();
    let connected = cache.catalog(&modules, &[], credentials, now as i64);
    assert!(connected.contains("broca"), "{connected:?}");
    let describe = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-one-harness-1203/role-describe.json"
    ))
    .unwrap();
    let serves = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-one-harness-1203/role-describe-serves.json"
    ))
    .unwrap();
    assert!(!cache.reply("broca", Some(&describe), credentials, now as i64));
    assert!(cache.reply("broca", Some(&serves), credentials, now as i64));
}
