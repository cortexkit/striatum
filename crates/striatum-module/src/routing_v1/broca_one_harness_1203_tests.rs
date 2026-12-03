use std::collections::BTreeSet;
use std::sync::Arc;

use cortexkit_role_routing::placement::HarnessCapability;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;

use super::broca_output_cap_harness_1124_tests::{model, setup_with_models, BASAL};
use super::conformance_tests::{reserved, Harness, Route};
use super::{consumers, runners::DescribeCache};

const NOW: u64 = 1_800_000_000_000;
const CHATGPT: &str = "gpt-6.1-sol";
const CHATGPT_ALT: &str = "gpt-5.4-mini";
const EXCEPTED: &str = "decision-fixture";
const ANTHROPIC: &str = "claude-sonnet-4-5";

#[derive(Clone, Copy)]
struct Samples {
    hello: &'static [u8],
    describe: &'static [u8],
    serves: &'static [u8],
}

const SPLIT: Samples = Samples {
    hello: include_bytes!("../../fixtures/broca-runner-serves-1126/hello-routing-slot.json"),
    describe: include_bytes!(
        "../../fixtures/broca-runner-serves-1126/role-describe-default-after.json"
    ),
    serves: include_bytes!("../../fixtures/broca-runner-serves-1126/role-describe-serves.json"),
};
const SINGLE: Samples = Samples {
    hello: include_bytes!("../../fixtures/broca-one-harness-1203/hello-routing-slot.json"),
    describe: include_bytes!("../../fixtures/broca-one-harness-1203/role-describe.json"),
    serves: include_bytes!("../../fixtures/broca-one-harness-1203/role-describe-serves.json"),
};

fn fixture() -> Arc<Harness> {
    let harness = setup_with_models(
        "broca-single-harness",
        &[
            model("openai", CHATGPT, "chatgpt", "subscription"),
            model("openai", CHATGPT_ALT, "chatgpt", "subscription"),
            // Make the exception selectable in the catalog so only Broca's serves list removes it.
            model("openai", EXCEPTED, "chatgpt", "subscription"),
            model("anthropic", ANTHROPIC, "apikey", "upstream"),
        ],
    );
    harness.edit_config(|config| {
        // Keep both models available for explicit choices, without tying the automatic pick.
        for model in [CHATGPT_ALT, EXCEPTED] {
            config["models"][format!("openai/{model}")]["pin_only"] = json!(true);
        }
    });
    harness
}

fn chatgpt_placement_fixture() -> Arc<Harness> {
    let harness = fixture();
    // Keep the mixed catalog but make ChatGPT the automatic pick when eligible.
    // A competing model winning on cost would not tell us whether ChatGPT can run.
    harness.edit_config(|config| {
        config["models"][format!("anthropic/{ANTHROPIC}")]["pin_only"] = json!(true);
    });
    harness
}

fn install_samples(harness: &Harness, cache: &mut DescribeCache, samples: Samples) {
    let hello: Value = serde_json::from_slice(samples.hello).unwrap();
    let catalog: subc_client_rs::CatalogList = serde_json::from_value(json!({
        "op":"catalog.list", "generation":1, "subc_ops":[], "modules":[{
            "module_id":"broca", "nonce_verified":true, "roles":[], "control_ops":[],
            "role_declarations":{"routing/v1":hello}
        }]
    }))
    .unwrap();
    let modules = serde_json::to_value(catalog.modules).unwrap();
    let credentials = harness.credentials();
    let mut credentials = credentials.lock().unwrap();
    crate::take_operator_warnings();

    consumers::replace_catalog(&modules);
    let connected = cache.catalog(
        &modules,
        &harness.operator_config().v1_runners(),
        &mut credentials,
        NOW as i64,
    );
    assert!(connected.contains("broca"), "{connected:?}");
    assert!(credentials.runner_declarations["broca"]
        .harness_supports("broca", &HarnessCapability::OutputCap));
    assert_eq!(consumers::health()["issues"], json!([]));

    let default: Value = serde_json::from_slice(samples.describe).unwrap();
    let serves: Value = serde_json::from_slice(samples.serves).unwrap();
    // The default reply advertises the capability but cannot publish a list.
    let default_at = NOW as i64 - 1;
    assert!(!cache.reply("broca", Some(&default), &mut credentials, default_at));
    assert_eq!(credentials.runner_describe_observed["broca"], default_at);
    assert!(cache.reply("broca", Some(&serves), &mut credentials, NOW as i64));
    let warnings = crate::take_operator_warnings();
    // Discovery logs the first service-tier observation even when Broca advertises no tiers.
    assert!(
        warnings.iter().all(|warning| warning.starts_with(
            "runner service-tier view changed: module=\"broca\" cause=observed_describe_without_tiers "
        )),
        "unexpected declaration or describe warnings: {warnings:?}"
    );
}

async fn picker(route: &Route, harness: Option<&str>) -> BTreeSet<(String, String)> {
    let mut request = json!({"runner_module":"broca"});
    if let Some(harness) = harness {
        request["harness"] = json!(harness);
    }
    let (ty, reply) = route.call("route.head_choices", &request).await;
    assert_eq!(ty, FrameType::Response, "{request}: {reply}");
    reply["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["provider"].as_str().unwrap().to_owned(),
                row["model"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn offered(routes: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    routes
        .iter()
        .map(|(provider, model)| (provider.to_string(), model.to_string()))
        .collect()
}

#[tokio::test]
async fn single_broca_harness_picker_matches_runner_wide_choices() {
    let _clock = crate::InjectedClock::set(NOW);
    for (bytes, hash) in [
        (
            SINGLE.hello,
            "2a69b3d6af26c4f44dbb83b23eecdde6c1b3f532cb0c6ae5a34b18b7a61fe2be",
        ),
        (
            SINGLE.describe,
            "d2c218553bb518c1809e3669ec502e732701b1ae9be9c324c74ae32bebf1c399",
        ),
        (
            SINGLE.serves,
            "894e330b334e5405c64f989c50df9cc9620ba78f98b67a7c5d56de01428b3b81",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
    }
    let harness = fixture();
    let route = harness.bind(reserved("broca"), None).await;
    let mut cache = DescribeCache::default();
    install_samples(&harness, &mut cache, SPLIT);

    let non_openai = ("anthropic", ANTHROPIC);
    let chatgpt = ("openai", CHATGPT);
    let alternate = ("openai", CHATGPT_ALT);
    assert_eq!(picker(&route, Some("broca")).await, offered(&[non_openai]));
    assert_eq!(
        picker(&route, None).await,
        offered(&[non_openai, chatgpt, alternate, ("openai", EXCEPTED)])
    );

    install_samples(&harness, &mut cache, SINGLE);
    let scoped = picker(&route, Some("broca")).await;
    assert_eq!(
        scoped,
        offered(&[non_openai, chatgpt, alternate]),
        "the broca harness picker must include both ChatGPT models but not the excepted model"
    );
    assert_eq!(scoped, picker(&route, None).await);
    println!("single broca harness and runner-wide choices: {scoped:?}");
}

fn result((ty, reply): (FrameType, Value)) -> Value {
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

#[tokio::test]
async fn capped_broca_completion_can_now_select_chatgpt() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = chatgpt_placement_fixture();
    // The request also has a dollar ceiling, so even a subscription needs a quote.
    harness.edit_config(|config| {
        config["providers"]["openai"]["subscription_multiplier"] = json!(22);
    });
    let plane = json!({
        "plane":{"provider_id":"openai", "auth_method":"chatgpt", "kind":"quota_proxy"},
        "models":{(format!("openai/{CHATGPT}")):{
            "rate.input":{"state":"priced","currency":"USD","units":4,"exponent":0},
            "rate.output":{"state":"priced","currency":"USD","units":20,"exponent":0}
        }}
    });
    {
        // The shared fixture generates single-model pages. Publish the plane
        // for the model under test so the other OpenAI rows cannot replace its quote.
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let catalog = credentials
            .billing_catalog
            .clone()
            .with_test_plane(plane.to_string().as_bytes());
        credentials.publish_billing_catalog(catalog);
    }
    let route = harness.bind(reserved("broca"), None).await;
    let mut cache = DescribeCache::default();
    install_samples(&harness, &mut cache, SPLIT);
    let (ty, bytes) = route.call_raw_params("route.select", BASAL).await;
    let refused: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "no_route", "{refused}");
    assert!(
        refused["detail"]["rejected"]
            .as_array()
            .unwrap()
            .contains(&json!({"routeKey":format!("openai/{CHATGPT}"), "reason":"not_available"})),
        "{refused}"
    );
    println!("capped broca.complete with split: {refused}");

    install_samples(&harness, &mut cache, SINGLE);
    let (ty, bytes) = route.call_raw_params("route.select", BASAL).await;
    let answer = result((ty, serde_json::from_slice(&bytes).unwrap()));
    assert_eq!(
        answer["route"],
        json!({"provider":"openai","model":CHATGPT}),
        "{answer}"
    );
    assert_eq!(answer["runner"]["module"], "broca", "{answer}");
    assert_eq!(answer["runner"]["harness"], "broca", "{answer}");
    assert_eq!(
        answer["price"]["basis"], "subscription_equivalent",
        "{answer}"
    );
    println!("capped broca.complete with one harness: {answer}");
}

#[tokio::test]
async fn single_broca_harness_excludes_the_serves_exception_and_refuses_the_old_name() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    harness.edit_config(|config| {
        config["consumers"]["broca.complete"]["runners"] = json!([{"module":"broca"}]);
    });
    let route = harness.bind(reserved("broca"), None).await;
    let mut cache = DescribeCache::default();
    let excepted = json!({
        "consumer":"broca.complete.basal.run", "requirements":{"iq":0},
        "runners":["broca"], "pin":format!("openai/{EXCEPTED}")
    });
    let mut old_name = json!({
        "consumer":"broca.complete.basal.run", "requirements":{"iq":30},
        "runners":["broca"], "harness":"broca-uncapped"
    });

    install_samples(&harness, &mut cache, SPLIT);
    let available = result(route.call("route.select", &excepted).await);
    assert_eq!(
        available["route"],
        json!({"provider":"openai","model":EXCEPTED})
    );
    let available = result(route.call("route.select", &old_name).await);
    assert_eq!(available["runner"]["harness"], "broca-uncapped");

    install_samples(&harness, &mut cache, SINGLE);
    let (ty, reply) = route.call("route.select", &excepted).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "pin_unavailable", "{reply}");
    assert_eq!(reply["detail"]["reason"], "not_available", "{reply}");
    println!("excepted OpenAI pin: {reply}");

    let (ty, reply) = route.call("route.select", &old_name).await;
    assert_removed_harness(ty, &reply);
    println!("request naming broca-uncapped: {reply}");

    let (ty, reply) = route
        .call(
            "route.head_choices",
            &json!({"runner_module":"broca", "harness":"broca-uncapped"}),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "harness_unavailable", "{reply}");
    println!("picker naming broca-uncapped: {reply}");

    let request = old_name.as_object_mut().unwrap();
    request.remove("harness");
    request.remove("runners");
    harness.edit_config(|config| {
        config["consumers"]["broca.complete"]["runners"][0]["harness"] = json!("broca-uncapped");
    });
    let (ty, reply) = route.call("route.select", &old_name).await;
    assert_removed_harness(ty, &reply);
    println!("consumer setting naming broca-uncapped: {reply}");
}

fn assert_removed_harness(ty: FrameType, reply: &Value) {
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "harness_unavailable", "{reply}");
    assert_eq!(
        reply["detail"]["runners"],
        json!([{
            "module":"broca", "harness":"broca-uncapped", "reason":"harness_not_declared",
            "declared":["broca"]
        }]),
        "{reply}"
    );
}

async fn admit(route: &Route, id: &str, model: &Value, decision_id: Option<&Value>) -> Value {
    let mut request = json!({
        "provider":model["provider"], "model":model["model"], "mode":"admit",
        "conversation_key":id, "admission_id":id,
        "candidates":{
            "view_digest":"broca-split-harness-accounts",
            "accounts":[{"account_id":"chatgpt-account","credential_id":"chatgpt:test"}]
        }
    });
    if let Some(decision_id) = decision_id {
        request["decision_id"] = decision_id.clone();
    }
    let reply = result(route.call("route.account_for", &request).await);
    let account = &reply["account"];
    assert_eq!(account["account_id"], "chatgpt-account", "{reply}");
    assert_eq!(account["credential_id"], "chatgpt:test", "{reply}");
    account.clone()
}

async fn uncapped_picks(samples: Samples, harness_name: &str) -> Vec<Value> {
    // Start with no outstanding admissions so the first set of picks cannot affect the second.
    let harness = chatgpt_placement_fixture();
    install_samples(&harness, &mut DescribeCache::default(), samples);
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved("broca"), None).await;
    let chatgpt = json!({"provider":"openai","model":CHATGPT});
    let mut picks = Vec::new();

    for (consumer, needs) in [
        ("prefrontal.mason", ["submit_tool", "plans"]),
        ("prefrontal.sidekick.review", ["final_text", "plans"]),
    ] {
        let request =
            json!({"consumer":consumer,"requirements":{"iq":30,"harness_capabilities":needs}});
        let mut pick = result(owner.call("route.select", &request).await);
        assert_eq!(pick["route"], chatgpt, "{consumer}: {pick}");
        assert_eq!(
            pick["runner"]["harness"], harness_name,
            "{consumer}: {pick}"
        );
        let account = admit(
            &runner,
            consumer,
            &pick["route"],
            Some(&pick["decision_id"]),
        )
        .await;
        println!(
            "{consumer}: {} on {harness_name}, account {account}",
            pick["route"]
        );
        pick["runner"].as_object_mut().unwrap().remove("harness");
        picks.push(json!({
            "consumer":consumer, "route":pick["route"], "runner":pick["runner"],
            "service_tier":pick["service_tier_chosen"], "account":account
        }));
    }

    // The operator picks the head model; routing only supplies the choices
    // and admits the account for the model that was picked.
    let head = harness.bind(reserved("broca"), Some("head-picker")).await;
    assert!(picker(&head, Some(harness_name))
        .await
        .contains(&("openai".into(), CHATGPT.into())));
    let account = admit(&head, "head", &chatgpt, None).await;
    println!("head: {chatgpt} on {harness_name}, account {account}");
    picks.push(json!({"consumer":"head", "route":chatgpt, "account":account}));
    picks
}

#[tokio::test]
async fn uncapped_worker_sidekick_and_head_keep_their_models_and_accounts() {
    let _clock = crate::InjectedClock::set(NOW);
    let before = uncapped_picks(SPLIT, "broca-uncapped").await;
    let after = uncapped_picks(SINGLE, "broca").await;
    assert_eq!(before, after);
}
