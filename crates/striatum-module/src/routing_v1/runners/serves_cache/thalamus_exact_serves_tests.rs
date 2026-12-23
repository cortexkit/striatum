use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{FactSource, RouteStateStore};
use subc_protocol::FrameType;

use super::super::DescribeCache;
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};

const MODULE: &str = "thalamus-harness";
const OTHER_MODULE: &str = "thalamus-other";
const NOW: u64 = 1_800_000_000_000;
const VIEW: &str = "thalamus-exact-serves";
const MASON: &str = "prefrontal.mason";
const CLAUDE: &str = "oauth:anthropic:fixture";
const CLAUDE_SPARE: &str = "oauth:anthropic:spare";
const OPUS: &str = "claude-opus-5-5";
const OPUS_56: &str = "claude-opus-5-6";
const SONNET_56: &str = "claude-sonnet-5-6";
const FABLE: &str = "claude-fable-5-2";
const HAIKU: &str = "claude-haiku-5-5";
const MODELS: &[&str] = &[OPUS, OPUS_56, SONNET_56, FABLE, HAIKU];

const OLD_BOUND: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-platform-062-v1/alone/pi.reply.json");
const OLD_HARNESS_LESS: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-platform-062-v1/alone/harness-less.pi.reply.json"
);
const EXACT_BOUND: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-pi-exact-serves-1221-v1/pi.reply.json");
const EXACT_HARNESS_LESS: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-pi-exact-serves-1221-v1/harness-less.reply.json");
const CLAUDE_EXCEPT: &[u8] = include_bytes!(
    "../../../../fixtures/thalamus-claude-except-serves-1221-v1/harness-less.reply.json"
);

fn runner_declaration() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
    ))
    .unwrap()
}

fn catalog_rows() -> Value {
    let runner = runner_declaration();
    json!([MODULE, OTHER_MODULE]
        .into_iter()
        .map(|module| json!({
            "module_id":module, "state":"running", "nonce_verified":true,
            "incarnation":"fixture-thalamus", "spawn":1,
            "role_declarations":{"routing/v1":{"runner":runner.clone()}}
        }))
        .collect::<Vec<_>>())
}

fn connected_describe_cache(credentials: &mut BrocaCredentials) -> DescribeCache {
    let mut cache = DescribeCache::default();
    let connected = cache.catalog(&catalog_rows(), &[], credentials, NOW as i64);
    assert_eq!(connected, [MODULE.into(), OTHER_MODULE.into()].into());
    cache
}

fn read_describe(
    cache: &mut DescribeCache,
    credentials: &mut BrocaCredentials,
    module: &str,
    reply: &Value,
) {
    crate::take_operator_warnings();
    assert!(
        cache.reply(module, Some(reply), credentials, NOW as i64),
        "{module}: describe reply refused"
    );
    let warnings = crate::take_operator_warnings();
    // A changed view is announced even when the reply decodes cleanly.
    let view_event = format!("runner service-tier view changed: module={module:?} cause=");
    assert!(
        warnings
            .iter()
            .all(|warning| warning.starts_with(&view_event)),
        "{warnings:?}"
    );
}

fn replace_describe(cache: &mut DescribeCache, harness: &Harness, bytes: &[u8]) {
    let reply = serde_json::from_slice(bytes).unwrap();
    let shared = harness.credentials();
    read_describe(cache, &mut shared.lock().unwrap(), MODULE, &reply);
}

fn listing() -> ScopedCredentialListing {
    ScopedCredentialListing {
        view: VIEW.into(),
        credentials: [CLAUDE, CLAUDE_SPARE]
            .into_iter()
            .map(|id| ListedCredential {
                id: id.into(),
                account_id: Some(format!("fixture-{id}")),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["anthropic".into()],
                serves: vec!["anthropic".into()],
                auth_method: Some("oauth".into()),
                credential_type: "oauth".into(),
                plan_tier: Some("pro".into()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn all_anthropic_reply(harnesses: &[&str]) -> Value {
    json!({"result":{
        "capabilities":["serves"],
        "serves":{"generation":"all-anthropic", "harnesses":harnesses.iter().map(|harness| {
            ((*harness).to_owned(), json!([{"provider":"anthropic","models":"all"}]))
        }).collect::<serde_json::Map<_, _>>()}
    }})
}

fn rig_value(reply: &Value) -> (Arc<Harness>, DescribeCache) {
    let harness = Harness::new("thalamus-exact-serves");
    harness.edit_config(|config| {
        *config = json!({
            "runners":[
                {"module":MODULE,"via_vault":true},
                {"module":OTHER_MODULE,"harness":"claude-code","via_vault":true}
            ],
            "consumers":{MASON:{"owner":"prefrontal"}},
        });
    });

    let mut facts = Vec::new();
    let mut wire_apis = BTreeMap::new();
    let mut models = serde_json::Map::new();
    for &id in MODELS {
        let fact = crate::tests::fact("anthropic", id);
        harness
            .store()
            .upsert_fact(&fact, FactSource::Override)
            .unwrap();
        facts.push(fact);
        let key = format!("anthropic/{id}");
        wire_apis.insert(key.clone(), "anthropic.messages".into());
        models.insert(
            key,
            json!({
                "existence":"present", "capability.tool_call":true,
                "rate.input":{"state":"priced","currency":"USD","units":1,"exponent":0},
                "rate.output":{"state":"priced","currency":"USD","units":4,"exponent":0}
            }),
        );
    }
    let catalog_bytes = serde_json::to_vec(&json!({
        "catalog_version":1, "resolved_at_ms":NOW, "models":models
    }))
    .unwrap();
    let snapshot = decode_catalog_get(&catalog_bytes).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();

    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(&listing(), NOW);
    credentials.catalog_snapshot = Some(snapshot);
    credentials.wire_api_models = wire_apis.keys().cloned().collect();
    credentials.wire_apis = wire_apis.clone().into();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&catalog_bytes)
            .with_wire_apis(&credentials.wire_apis),
    );
    let mut cache = connected_describe_cache(&mut credentials);
    read_describe(&mut cache, &mut credentials, MODULE, reply);
    read_describe(
        &mut cache,
        &mut credentials,
        OTHER_MODULE,
        &all_anthropic_reply(&["claude-code"]),
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    harness.set_credentials(credentials);
    (harness, cache)
}

fn rig(reply: &[u8]) -> (Arc<Harness>, DescribeCache) {
    rig_value(&serde_json::from_slice(reply).unwrap())
}

fn response(reply: &(FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

async fn head_choices(harness: &Arc<Harness>, module: &str, name: &str) -> BTreeSet<String> {
    let caller = harness.bind(reserved("occipital"), None).await;
    let reply = caller
        .call(
            "route.head_choices",
            &json!({"runner_module":module,"harness":name}),
        )
        .await;
    let result = response(&reply);
    assert_eq!(result["runner_module"], module, "{result}");
    result["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            format!(
                "{}/{}",
                row["provider"].as_str().unwrap(),
                row["model"].as_str().unwrap()
            )
        })
        .collect()
}

fn select_request(model: &str, module: &str, harness: &str) -> Value {
    json!({
        "consumer":MASON, "requirements":{"iq":0},
        "pin":format!("anthropic/{model}"), "runners":[module], "harness":harness
    })
}

fn unrestricted_select_request(model: &str) -> Value {
    let mut request = select_request(model, MODULE, "pi");
    let object = request.as_object_mut().unwrap();
    object.remove("runners");
    object.remove("harness");
    request
}

fn assert_selected_model(reply: &(FrameType, Value), model: &str, module: &str, harness: &str) {
    let result = response(reply);
    assert_eq!(result["route"]["provider"], "anthropic", "{result}");
    assert_eq!(result["route"]["model"], model, "{result}");
    assert_eq!(result["runner"]["module"], module, "{result}");
    assert_eq!(result["runner"]["harness"], harness, "{result}");
    assert_eq!(result["pin_outcome"], "pinned", "{result}");
}

fn decoded_lists(credentials: &BrocaCredentials) -> Value {
    let lists: serde_json::Map<_, _> = credentials.runner_serves[MODULE]
        .lists(NOW as i64)
        .map(|(harness, entries)| {
            let entries: Vec<_> = entries
                .iter()
                .map(|entry| {
                    assert!(!entry.keyless, "{harness:?}: {entry:?}");
                    let mut ids: Vec<_> = entry.ids.iter().collect();
                    ids.sort_unstable();
                    let mut row = json!({
                        "provider":entry.provider,
                        "models":if entry.all { json!("all") } else { json!(&ids) }
                    });
                    if entry.all && !ids.is_empty() {
                        row["except"] = json!(ids);
                    }
                    row
                })
                .collect();
            (harness.unwrap().into(), json!(entries))
        })
        .collect();
    json!(lists)
}

fn expected_pi_serves() -> Value {
    json!([
        {"provider":"anthropic","models":[
            "claude-fable-5", "claude-fable-5-1", "claude-fable-5-2",
            "claude-haiku-5-5", "claude-mythos-5", "claude-mythos-5-1",
            "claude-mythos-5-2", "claude-opus-4-5", "claude-opus-4-8",
            "claude-opus-5", "claude-opus-5-5", "claude-sonnet-4-5",
            "claude-sonnet-5", "claude-sonnet-5-5"
        ]},
        {"provider":"deepseek","models":["deepseek-flash","deepseek-v4-pro"]},
        {"provider":"google","models":[
            "antigravity-claude-opus-5-5", "antigravity-claude-sonnet-5-5",
            "antigravity-gemini-4-carbon", "antigravity-gemini-4-hydrogen",
            "antigravity-gemini-4-neon"
        ]},
        {"provider":"openai","models":[
            "gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-6-astra",
            "gpt-6-luna", "gpt-6-sol", "gpt-6.1-sol", "gpt-6.1-terra",
            "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.3-astra"
        ]}
    ])
}

fn assert_describe_contract(old_bytes: &[u8], new_bytes: &[u8], bound: bool) {
    let old: Value = serde_json::from_slice(old_bytes).unwrap();
    let new: Value = serde_json::from_slice(new_bytes).unwrap();
    let mut capabilities: Vec<String> = old["result"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    if bound {
        let serves = capabilities
            .iter()
            .position(|capability| capability == "serves")
            .unwrap();
        capabilities.insert(serves, "reply_method".into());
    }
    let tiers = capabilities
        .iter()
        .position(|capability| capability == "service_tier")
        .unwrap();
    capabilities.insert(tiers, "harness_move".into());
    assert_eq!(new["result"]["capabilities"], json!(capabilities));
    assert_eq!(
        new["result"]["harness_move"],
        json!({
            "exports":[], "format":"harness-move/v1", "imports":[],
            "within":[
                {"from":"opencode2","to":"claude-code"},
                {"from":"claude-code","to":"opencode2"},
                {"from":"opencode2","to":"antigravity"},
                {"from":"claude-code","to":"antigravity"}
            ]
        })
    );
    let mut old_other = old["result"].as_object().unwrap().clone();
    let mut new_other = new["result"].as_object().unwrap().clone();
    for field in ["capabilities", "serves", "harness_move"] {
        old_other.remove(field);
        new_other.remove(field);
    }
    assert_eq!(new_other, old_other);
    for field in ["service_tiers", "max_bytes", "retention"] {
        assert_eq!(new["result"][field], old["result"][field], "{field}");
    }

    let mut previous = BrocaCredentials::default();
    let mut previous_cache = connected_describe_cache(&mut previous);
    read_describe(&mut previous_cache, &mut previous, MODULE, &old);
    let mut credentials = BrocaCredentials::default();
    let mut cache = connected_describe_cache(&mut credentials);
    read_describe(&mut cache, &mut credentials, MODULE, &new);
    assert_eq!(
        credentials.runner_service_tiers[MODULE],
        previous.runner_service_tiers[MODULE]
    );
    let lists = decoded_lists(&credentials);
    assert_eq!(lists, new["result"]["serves"]["harnesses"]);
    assert_eq!(lists["pi"], expected_pi_serves());
    assert_eq!(lists["claude-code"], json!([]));
    assert_eq!(lists["opencode2"], json!([]));
}

#[test]
fn exact_serves_replies_decode_completely_without_changing_tiers_or_limits() {
    for (bytes, digest) in [
        (
            EXACT_BOUND,
            "5c32b70587e6116758e8835c55c2c6c5df4ad59d083d1754f43e6cb40d374d5a",
        ),
        (
            EXACT_HARNESS_LESS,
            "88b12f581124d9bebfce64db702562bdfd76f4cbf77da8ce2e67107cae56b8f6",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest);
    }
    assert_describe_contract(OLD_BOUND, EXACT_BOUND, true);
    assert_describe_contract(OLD_HARNESS_LESS, EXACT_HARNESS_LESS, false);
}

#[test]
fn claude_except_decodes_both_all_model_rows_and_their_exclusions() {
    assert_eq!(
        format!("{:x}", Sha256::digest(CLAUDE_EXCEPT)),
        "5479869a497433e29b0f31bc0ceb39e99ac5cf608ae41312305f57a64a7b73b2"
    );
    let reply: Value = serde_json::from_slice(CLAUDE_EXCEPT).unwrap();
    let mut credentials = BrocaCredentials::default();
    let mut cache = connected_describe_cache(&mut credentials);
    read_describe(&mut cache, &mut credentials, MODULE, &reply);
    let lists = decoded_lists(&credentials);
    assert_eq!(lists, reply["result"]["serves"]["harnesses"]);
    assert_eq!(
        lists["claude-code"],
        json!([
            {"provider":"anthropic","models":"all","except":[OPUS_56,SONNET_56]},
            {"provider":"anthropic-gw-acme","models":"all","except":[OPUS_56,SONNET_56]}
        ])
    );
}

#[tokio::test]
async fn exact_lists_offer_and_place_a_listed_model_but_not_the_5_6_ids() {
    for bytes in [EXACT_BOUND, EXACT_HARNESS_LESS] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, _) = rig(bytes);
        let pi = head_choices(&harness, MODULE, "pi").await;
        for model in [OPUS, FABLE, HAIKU] {
            assert!(pi.contains(&format!("anthropic/{model}")), "{pi:?}");
        }
        for model in [OPUS_56, SONNET_56] {
            assert!(!pi.contains(&format!("anthropic/{model}")), "{pi:?}");
        }
        let other = head_choices(&harness, OTHER_MODULE, "claude-code").await;
        for model in [OPUS_56, SONNET_56] {
            assert!(other.contains(&format!("anthropic/{model}")), "{other:?}");
        }
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let selected = caller
            .call("route.select", &select_request(OPUS, MODULE, "pi"))
            .await;
        assert_selected_model(&selected, OPUS, MODULE, "pi");
    }
}

fn assert_pin_not_served(reply: &(FrameType, Value), model: &str) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "pin_unavailable", "{}", reply.1);
    assert_eq!(
        reply.1["detail"],
        json!({
            "pin":format!("anthropic/{model}"),
            "reason":"not_available"
        }),
        "{}",
        reply.1
    );
}

#[tokio::test]
async fn replacement_refuses_the_old_runner_pin_but_keeps_the_model_on_another_runner() {
    for (old, new) in [
        (OLD_BOUND, EXACT_BOUND),
        (OLD_HARNESS_LESS, EXACT_HARNESS_LESS),
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, mut cache) = rig(old);
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let request = select_request(OPUS_56, MODULE, "pi");
        let saved = caller.call("route.select", &request).await;
        assert_selected_model(&saved, OPUS_56, MODULE, "pi");

        replace_describe(&mut cache, &harness, new);
        let refused = caller.call("route.select", &request).await;
        assert_pin_not_served(&refused, OPUS_56);

        let elsewhere = caller
            .call("route.select", &unrestricted_select_request(OPUS_56))
            .await;
        assert_selected_model(&elsewhere, OPUS_56, OTHER_MODULE, "claude-code");
        assert!(
            response(&elsewhere).get("detail").is_none(),
            "{elsewhere:?}"
        );
    }
}

#[tokio::test]
async fn claude_except_keeps_every_unexcluded_choice_and_refuses_both_excluded_pins() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut cache) = rig_value(&all_anthropic_reply(&["pi", "claude-code"]));
    let before = head_choices(&harness, MODULE, "claude-code").await;
    let expected: BTreeSet<_> = [OPUS, FABLE, HAIKU]
        .into_iter()
        .map(|model| format!("anthropic/{model}"))
        .collect();
    assert_eq!(
        before,
        MODELS
            .iter()
            .map(|model| format!("anthropic/{model}"))
            .collect()
    );

    let caller = harness.bind(reserved("prefrontal"), None).await;
    for model in [OPUS_56, SONNET_56] {
        let saved = caller
            .call(
                "route.select",
                &select_request(model, MODULE, "claude-code"),
            )
            .await;
        assert_selected_model(&saved, model, MODULE, "claude-code");
    }

    replace_describe(&mut cache, &harness, CLAUDE_EXCEPT);
    let after = head_choices(&harness, MODULE, "claude-code").await;
    assert_eq!(after, expected);
    let selected = caller
        .call("route.select", &select_request(OPUS, MODULE, "claude-code"))
        .await;
    assert_selected_model(&selected, OPUS, MODULE, "claude-code");
    for model in [OPUS_56, SONNET_56] {
        let refused = caller
            .call(
                "route.select",
                &select_request(model, MODULE, "claude-code"),
            )
            .await;
        assert_pin_not_served(&refused, model);
    }
}

fn admission_request(admission: &str, conversation: &str) -> Value {
    let accounts = [CLAUDE, CLAUDE_SPARE].map(|credential| {
        json!({"credential_id":credential,"account_id":format!("fixture-{credential}")})
    });
    json!({
        "provider":"anthropic", "model":OPUS_56,
        "conversation_key":conversation, "admission_id":admission,
        "hold_wait_max_s":0,
        "candidates":{"view_digest":VIEW, "accounts":accounts}
    })
}

fn assert_account_decision_model(harness: &Harness, id: &Value) {
    let id = id
        .as_str()
        .expect("the reply must name an account decision");
    let decision = harness.store().account_decision(id).unwrap().unwrap();
    assert_eq!(decision.provider, "anthropic");
    assert_eq!(decision.model, OPUS_56);
}

fn assert_account_reservation(harness: &Harness, answer: &Value, admission: &str, reason: &str) {
    assert_eq!(
        answer["admission"],
        json!({"id":admission,"state":"reserved"}),
        "{answer}"
    );
    assert_eq!(answer["reason"]["code"], reason, "{answer}");
    assert_eq!(answer["account"]["provider"], "anthropic", "{answer}");
    let credential = answer["account"]["credential_id"].as_str().unwrap();
    assert!([CLAUDE, CLAUDE_SPARE].contains(&credential), "{answer}");
    assert_eq!(
        answer["account"]["account_id"],
        format!("fixture-{credential}"),
        "{answer}"
    );
    assert_account_decision_model(harness, &answer["reason"]["decision_id"]);
}

async fn start_admission(runner: &Route, admission: &str) {
    let started = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id":format!("start-{admission}"), "kind":"admission_started",
                "admission_id":admission, "run_id":format!("run-{admission}")
            }),
        )
        .await;
    assert_eq!(response(&started)["observation"]["bound"], true);
}

fn continuation_request(admission: &str, conversation: &str, admitted: &Value) -> Value {
    json!({
        "mode":"continue", "run_id":format!("run-{admission}"),
        "admission_id":admission, "conversation_key":conversation,
        "previous_decision_id":admitted["reason"]["decision_id"],
        "selection_id":format!("continue-{admission}"),
        "exhausted":{
            "credential_id":admitted["account"]["credential_id"],
            "account":admitted["account"]["account_id"],
            "limit_window":"five_hour", "observed_at_ms":NOW,
            "resets_at_ms":NOW+300_000
        }
    })
}

#[tokio::test]
async fn account_answers_after_replacement_keep_the_admitted_model() {
    for (old, new) in [
        (OLD_BOUND, EXACT_BOUND),
        (OLD_HARNESS_LESS, EXACT_HARNESS_LESS),
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, mut cache) = rig(old);
        let runner = harness.bind(reserved(MODULE), None).await;
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let selected = caller
            .call("route.select", &select_request(OPUS_56, MODULE, "pi"))
            .await;
        assert_selected_model(&selected, OPUS_56, MODULE, "pi");
        let selected = response(&selected);
        let mut before = admission_request("before-replacement", "existing-conversation");
        before["decision_id"] = selected["decision_id"].clone();
        let admitted = response(&runner.call("route.account_for", &before).await);
        assert_eq!(admitted["reason"]["decision_id"], selected["decision_id"]);
        start_admission(&runner, "before-replacement").await;

        replace_describe(&mut cache, &harness, new);
        let pi = head_choices(&harness, MODULE, "pi").await;
        assert!(!pi.contains(&format!("anthropic/{OPUS_56}")), "{pi:?}");
        let existing = runner
            .call(
                "route.account_for",
                &admission_request("after-existing", "existing-conversation"),
            )
            .await;
        let existing_result = response(&existing);
        assert_account_reservation(&harness, &existing_result, "after-existing", "sticky_hit");
        assert_eq!(
            existing_result["account"], admitted["account"],
            "the existing conversation keeps its account: {existing_result}"
        );
        assert_eq!(
            existing_result["pin"]["id"], admitted["pin"]["id"],
            "{existing_result}"
        );

        let fresh = runner
            .call(
                "route.account_for",
                &admission_request("after-new", "new-conversation"),
            )
            .await;
        let fresh_result = response(&fresh);
        assert_account_reservation(&harness, &fresh_result, "after-new", "cold_scored");
        assert_ne!(
            fresh_result["pin"]["id"], admitted["pin"]["id"],
            "{fresh_result}"
        );

        let continued = runner
            .call(
                "route.account_for",
                &continuation_request("before-replacement", "existing-conversation", &admitted),
            )
            .await;
        let continued_result = response(&continued);
        assert_eq!(continued_result["kind"], "offer", "{continued_result}");
        assert_account_decision_model(&harness, &continued_result["decision_id"]);
        let spare = [CLAUDE, CLAUDE_SPARE]
            .into_iter()
            .find(|&credential| admitted["account"]["credential_id"] != credential)
            .unwrap();
        assert_eq!(
            continued_result["credential_id"], spare,
            "{continued_result}"
        );
        assert_eq!(
            continued_result["account"],
            format!("fixture-{spare}"),
            "{continued_result}"
        );
        assert!(
            continued_result["valid_until_ms"].as_u64().unwrap() > NOW,
            "{continued_result}"
        );
    }
}
