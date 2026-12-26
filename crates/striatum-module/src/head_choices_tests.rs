use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::{make_route_key, RouteStateStore};
use subc_protocol::FrameType;

use super::conformance_tests::{publish_runner_serves, reserved, Harness, Route};
use crate::{broca_credentials::BrocaCredentials, fusiform_catalog, tests::fact};

#[path = "head_choices_empty_tests.rs"]
mod empty_tests;

const RUNNER: &str = "thalamus-harness";
const LEGACY: &str = "legacy-runner";
const NO_TIERS: &str = "no-tiers-runner";
const API_KEY_RUNNER: &str = "api-key-runner";
const WIRE: &str = "openai.responses";
const OPENAI_KEY_ALIAS: &str = "openai-platform";

fn declare_picker_runner(credentials: &mut BrocaCredentials, module: &str, providers: &[&str]) {
    credentials.runner_declarations.insert(
        module.into(),
        super::runners::parse_declaration(&json!({"runner":{"follows_account_choice":true}}))
            .unwrap()
            .unwrap(),
    );
    publish_runner_serves(
        credentials,
        module,
        &json!({
            "generation":"picker-fixture",
            "entries": providers.iter().map(|provider| json!({"provider":provider,"models":"all"})).collect::<Vec<_>>()
        }),
    );
}

fn fixture() -> (Arc<Harness>, BrocaCredentials) {
    let harness = Harness::new("head-choices");
    for fact in harness.store().get_facts().unwrap() {
        harness
            .store()
            .delete_fact(&make_route_key(
                &fact.provider_id,
                &fact.model_id,
                fact.variant.as_deref(),
            ))
            .unwrap();
    }
    let mut facts: Vec<_> = [
        "a-head",
        "pinned",
        "blocked",
        "only-mason",
        "no-tools",
        "deprecated",
        "unscored",
        "unlisted",
    ]
    .into_iter()
    .map(|model| fact("openai", model))
    .chain([
        fact("anthropic", "claude"),
        fact("unmapped", "absent-account"),
        fact("xai", "metered"),
    ])
    .collect();
    facts
        .iter_mut()
        .find(|fact| fact.model_id == "unscored")
        .unwrap()
        .score_provenance = striatum_core::ScoreProvenance::Unscored;
    harness.install_facts(&facts);
    harness
        .store()
        .upsert_fact(
            facts
                .iter()
                .find(|fact| fact.model_id == "unscored")
                .unwrap(),
            striatum_core::FactSource::Unscored,
        )
        .unwrap();
    let models: serde_json::Map<_, _> = facts.iter().map(|fact| {
        (format!("{}/{}", fact.provider_id, fact.model_id), json!({
            "existence": "present", "capability.tool_call": fact.model_id != "no-tools",
            "capability.reasoning_options": [{"type":"effort", "values":["low","medium","high","xhigh"]}],
            "quality.graded_effort": (fact.model_id == "a-head").then_some("high"),
            "workload.code.effort_default": (fact.model_id == "a-head").then_some("low"),
            "model.status": if fact.model_id == "deprecated" { json!("deprecated") } else { Value::Null },
            "rate.output.mode.fast": {"state":"priced", "currency":"USD", "units":10, "exponent":0},
            "rate.output.mode.ultrafast": {"state":"priced", "currency":"USD", "units":20, "exponent":0},
        }))
    }).collect();
    let catalog = json!({"catalog_version":41,"resolved_at_ms":123,"models":models});
    let snapshot =
        fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "head-choices-accounts".into(),
            credentials: ["openai", "anthropic"]
                .into_iter()
                .map(|provider| ListedCredential {
                    id: format!("{provider}-account"),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec![provider.into()],
                    serves: vec![provider.into()],
                    credential_type: "oauth".into(),
                    auth_method: Some("oauth".into()),
                    plan_tier: Some("pro".into()),
                    ..Default::default()
                })
                .chain([ListedCredential {
                    id: "xai-key".into(),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["xai".into()],
                    serves: vec!["xai".into()],
                    credential_type: "apikey".into(),
                    auth_method: Some("apikey".into()),
                    ..Default::default()
                }])
                .collect(),
            ..Default::default()
        },
        crate::now_ms(),
    );
    credentials.catalog_snapshot = Some(snapshot);
    credentials.wire_apis = facts
        .iter()
        .map(|fact| {
            (
                format!("{}/{}", fact.provider_id, fact.model_id),
                if fact.provider_id == "openai" {
                    WIRE
                } else {
                    "anthropic.messages"
                }
                .into(),
            )
        })
        .collect();
    credentials.publish_billing_catalog(
        fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap())
            .with_wire_apis(&credentials.wire_apis),
    );
    credentials.publish_plan_prices(&json!({"prices":[{
        "provider_id":"openai", "tier":"pro", "service_tiers":{
            "state":"established", "tiers":[
                {"tier":"fast", "included_usage_rate":{"units":25,"exponent":1}, "credit_rate":{"units":2,"exponent":0}},
                {"tier":"ultrafast", "included_usage_rate":{"units":8,"exponent":0}, "credit_rate":{"units":6,"exponent":0}}
            ]
        }
    }]}));
    for runner in [RUNNER, NO_TIERS, "policy-runner", "pin-runner"] {
        declare_picker_runner(&mut credentials, runner, &["openai"]);
    }
    declare_picker_runner(&mut credentials, API_KEY_RUNNER, &["xai"]);
    declare_picker_runner(&mut credentials, LEGACY, &["openai", "anthropic"]);
    declare_picker_runner(&mut credentials, "anthropic-wire-support", &["anthropic"]);
    credentials.runner_service_tiers.insert(RUNNER.into(), super::runners::service_tiers_from_describe(
        &json!({"capabilities":["service_tier"],"service_tiers":{WIRE:{"levels":["fast"],"served":"reported"}}})
    ).unwrap());
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":RUNNER,"via_vault":true}, {"module":NO_TIERS,"via_vault":true},
            {"module":LEGACY,"via_vault":true},
            {"module":"policy-runner","routes":["openai/a-head","openai/blocked"]},
            {"module":"pin-runner","routes":["openai/pinned"]},
            {"module":API_KEY_RUNNER,"via_vault":true,"routes":["xai/metered"]}
        ]);
        config["providers"] = json!({"openai":{"models":["a-head","pinned","blocked","only-mason","no-tools","deprecated","unscored"]}});
        config["models"] = json!({"openai/pinned":{"pin_only":true},
            "openai/blocked":{"not_for":["head"]}, "openai/only-mason":{"only_for":["mason"]}});
        config["consumers"]["head"] = json!({"workload":"code"});
    });
    harness.set_credentials(credentials.clone());
    (harness, credentials)
}

fn broca_catalog_fixture(mark_speed_twin: bool, antigravity_login_methods: bool) -> Arc<Harness> {
    let input: Value = serde_json::from_str(include_str!(
        "../fixtures/synthetic-head-choices-broca-inputs.json"
    ))
    .unwrap();
    let harness = Harness::new("broca-head-choices");
    for existing in harness.store().get_facts().unwrap() {
        harness
            .store()
            .delete_fact(&make_route_key(
                &existing.provider_id,
                &existing.model_id,
                existing.variant.as_deref(),
            ))
            .unwrap();
    }
    let mut facts = Vec::new();
    for row in input["model_facts"].as_array().unwrap() {
        let mut model = fact(
            row["provider_id"].as_str().unwrap(),
            row["model_id"].as_str().unwrap(),
        );
        model.scores = serde_json::from_str(row["scores_json"].as_str().unwrap()).unwrap();
        model.family = row["family"].as_str().map(str::to_owned);
        model.context_window = row["context_window"].as_f64();
        model.max_output_tokens = row["max_output_tokens"].as_u64();
        model.cost_tier = row["cost_tier"].as_f64();
        model.cost_per_m_tok_out = row["cost_per_mtok_out"].as_f64();
        model.supports_vision = row["supports_vision"].as_i64().map(|v| v != 0);
        model.supports_tool_use = row["supports_tool_use"].as_i64().map(|v| v != 0);
        model.prompt_defaults = row["prompt_defaults_json"]
            .as_str()
            .map(|v| serde_json::from_str(v).unwrap());
        model.auth_methods = row["auth_methods_json"]
            .as_str()
            .map(|v| serde_json::from_str(v).unwrap());
        model.login_methods_documented = row["login_methods_documented"].as_i64() == Some(1);
        model.upstream_status = row["upstream_status"].as_str().map(str::to_owned);
        let source = striatum_core::FactSource::parse(row["source"].as_str().unwrap());
        harness.store().upsert_fact(&model, source).unwrap();
        facts.push(model);
    }
    let mut catalog = json!({
        "catalog_version": input["catalog_version"], "resolved_at_ms": 1_800_000_000_000_i64,
        "quality_scores": {"graded_by":"operator", "graded_at_ms":1_799_900_000_000_i64},
        "models": input["catalog_models"]
    });
    if antigravity_login_methods {
        let current: Value =
            serde_json::from_slice(include_bytes!("../fixtures/served-payloads-dd928ca5.json"))
                .unwrap();
        let aliases: std::collections::BTreeSet<_> = current
            .as_object()
            .unwrap()
            .values()
            .filter_map(|case| case["response"]["login_methods"].as_array())
            .flatten()
            .filter_map(|row| {
                row["model"]
                    .as_str()
                    .filter(|model| model.starts_with("google/antigravity-"))
                    .map(|model| {
                        assert_eq!(row["auth_methods"], json!(["antigravity"]));
                        model
                    })
            })
            .collect();
        assert_eq!(aliases.len(), 7);
        catalog["login_methods"] = json!(aliases
            .into_iter()
            .map(|model| { json!({"model":model,"auth_methods":["antigravity"]}) })
            .collect::<Vec<_>>());
    }
    if mark_speed_twin {
        let served: Value = serde_json::from_str(include_str!(
            "../fixtures/service-tier-v1/kimi-served-payloads.json"
        ))
        .unwrap();
        let base = "kimi-code-plan-global/k3.1-pro";
        catalog["models"][base]["rate.output.mode.fast"] = served
            ["catalog.get — speed twin k3.1-pro plain"]["response"]["models"][base]
            ["rate.output.mode.fast"]
            .clone();
        catalog["models"]["kimi-code-plan-global/k3.1-pro-highspeed"]["model.mode_of"] =
            json!({"mode":"fast", "model_id":"k3.1-pro"});
    }
    // Explicit effort grades let the picker distinguish models with a default
    // variant from models that only advertise a list of allowed variants.
    for (route, effort) in [
        ("anthropic/claude-opus-5-5", "high"),
        ("google/antigravity-gemini-3.8-flash", "high"),
        ("openai/gpt-6-astra", "xhigh"),
        ("openai/gpt-6-luna", "xhigh"),
        ("openai/gpt-6.1-sol", "xhigh"),
        ("xai/grok-4.7", "xhigh"),
    ] {
        catalog["models"][route]["quality.graded_effort"] = json!(effort);
    }
    let snapshot =
        fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    fusiform_catalog::apply_mapped_catalog(harness.store(), &snapshot, None, None).unwrap();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "broca-synthetic-roster".into(),
            credentials: input["credentials"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    let strings = |key: &str| {
                        row[key]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v.as_str().unwrap().to_owned())
                            .collect()
                    };
                    ListedCredential {
                        id: row["id"].as_str().unwrap().into(),
                        account_id: row["account_id"].as_str().map(str::to_owned),
                        state: row["state"].as_str().unwrap().into(),
                        categories: strings("categories"),
                        provider_ids: strings("provider_ids"),
                        serves: strings("serves"),
                        credential_type: row["type"].as_str().unwrap().into(),
                        auth_method: row["auth_method"].as_str().map(str::to_owned),
                        plan_tier: row["plan_tier"].as_str().map(str::to_owned),
                        ..Default::default()
                    }
                })
                .collect(),
            ..Default::default()
        },
        crate::now_ms(),
    );
    credentials.catalog_snapshot = Some(snapshot);
    credentials.wire_apis = input["catalog_models"]
        .as_object()
        .unwrap()
        .iter()
        .filter_map(|(key, row)| {
            row["wire.family"]
                .as_str()
                .map(|wire| (key.clone(), wire.to_owned()))
        })
        .collect();
    credentials.wire_api_models = input["catalog_models"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, row)| {
            let api = &row["wire.api"];
            api.get("value")
                .unwrap_or(api)
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
        })
        .map(|(key, _)| key.clone())
        .collect();
    let mut billing = fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
        .with_test_catalog(&serde_json::to_vec(&catalog).unwrap());
    for plane in input["billing_planes"].as_array().unwrap() {
        billing = billing.with_test_plane(&serde_json::to_vec(plane).unwrap());
    }
    credentials.publish_billing_catalog(billing);
    let served: Value = serde_json::from_str(include_str!(
        "../fixtures/service-tier-v1/fusiform-served-payloads.json"
    ))
    .unwrap();
    let mut plan_prices = served["plan.prices — every curated row"]["response"].clone();
    if mark_speed_twin {
        // The captured Allegro plan predates fast-tier pricing. Give the
        // picker a plan that already admits fast so only the twin is hidden.
        let allegro = plan_prices["prices"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["provider_id"] == "kimi-code-plan-global" && row["tier"] == "allegro")
            .unwrap();
        allegro["service_tiers"] = json!({"state":"established", "tiers":[{
            "tier":"fast", "included_usage_rate":{"units":25, "exponent":1}
        }]});
    }
    credentials.publish_plan_prices(&plan_prices);
    credentials.runner_declarations.insert(
        "broca".into(),
        super::runners::parse_declaration(&json!({"runner": {
            "follows_account_choice":true, "harnesses":["broca"],
            "harness_limits":{"broca":{"capabilities":["one_off","fork_answer"]}}
        }}))
        .unwrap()
        .unwrap(),
    );
    // The fixture providers all have a compatible runner transport and login.
    // The picker still filters speed twins independently of the serves list.
    publish_runner_serves(
        &mut credentials,
        "broca",
        &json!({
            "generation":"test-broca-picker", "harnesses":{"broca":[
                {"provider":"anthropic","models":"all"}, {"provider":"deepseek","models":"all"},
                {"provider":"google","models":"all"}, {"provider":"kimi-code-plan-global","models":"all"},
                {"provider":"openai","models":"all"}, {"provider":"opencode","models":"all"},
                {"provider":"xai","models":"all"}
            ]}
        }),
    );
    credentials.runner_service_tiers.insert(
        "broca".into(),
        super::runners::service_tiers_from_describe(&json!({
            "capabilities":["service_tier"], "service_tiers":input["runner_service_tiers"]
        }))
        .unwrap(),
    );
    harness.edit_config(|config| {
        config["consumers"] = json!({"head": {"owner": "occipital"}});
        for key in [
            "providers",
            "models",
            "runners",
            "head_agents",
            "overqualification",
        ] {
            config[key] = input["policy"][key].clone();
        }
    });
    harness.set_credentials(credentials);
    harness
}

fn picker_params(runner: &str, harness: Option<&str>) -> Value {
    let mut params = json!({"runner_module":runner});
    if let Some(harness) = harness {
        params["harness"] = json!(harness);
    }
    params
}

async fn query(harness: &Arc<Harness>, runner: &str) -> Value {
    query_harness(harness, runner, None).await
}

async fn query_harness(harness: &Arc<Harness>, runner: &str, selected: Option<&str>) -> Value {
    let route = harness.bind(reserved("occipital"), None).await;
    let (ty, reply) = route
        .call("route.head_choices", &picker_params(runner, selected))
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    check_contract(runner, &reply["result"]);
    reply["result"].clone()
}

fn check_contract(runner: &str, reply: &Value) {
    use cortexkit_role_routing::head_choices::{
        check_head_choices, HeadChoicesAnswer, HeadChoicesRequest,
    };
    let answer: HeadChoicesAnswer = serde_json::from_value(reply.clone()).unwrap();
    check_head_choices(&HeadChoicesRequest::new(runner), &answer).unwrap();
}

fn ids(reply: &Value) -> Vec<String> {
    reply["models"]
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

fn api_key_alias_fixture(alias: &str, with_sign_in: bool) -> Arc<Harness> {
    let (harness, mut credentials) = fixture();
    let mut rows = vec![ListedCredential {
        id: "picker-fixture-api-key".into(),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![alias.into()],
        serves: vec!["openai".into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    }];
    if with_sign_in {
        let mut sign_in = credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == "openai-account")
            .unwrap()
            .clone();
        sign_in.account_id = Some("picker-fixture-sign-in-account".into());
        rows.push(sign_in);
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "picker-fixture-alias-logins".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    let facts = harness.store().get_facts().unwrap();
    credentials.refresh_serving_methods(&Default::default(), &facts, crate::now_ms() as i64, &[]);
    assert_eq!(
        credentials
            .catalog_targets(&facts)
            .get(alias)
            .map(String::as_str),
        Some("openai")
    );
    for (runner, harnesses) in [("broca", vec!["broca"]), (RUNNER, vec!["opencode2", "pi"])] {
        credentials.runner_declarations.insert(
            runner.into(),
            super::runners::parse_declaration(&json!({"runner":{
                "follows_account_choice":true, "harnesses":harnesses
            }}))
            .unwrap()
            .unwrap(),
        );
        let serves: serde_json::Map<_, _> = harnesses
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    json!([
                        {"provider":"openai","models":["a-head"]},
                        {"provider":alias,"models":["a-head"]}
                    ]),
                )
            })
            .collect();
        publish_runner_serves(
            &mut credentials,
            runner,
            &json!({"generation":"picker-alias-fixture", "harnesses":serves}),
        );
    }
    harness.edit_config(|config| {
        config["runners"]
            .as_array_mut()
            .unwrap()
            .push(json!({"module":"broca","via_vault":true}));
    });
    harness.set_credentials(credentials);
    harness
}

#[tokio::test]
async fn broca_lists_the_metered_alias_with_only_an_api_key() {
    let harness = api_key_alias_fixture(OPENAI_KEY_ALIAS, false);
    let reply = query(&harness, "broca").await;
    assert_eq!(ids(&reply), ["openai-platform/a-head"], "{reply}");
    let choice = &reply["models"][0];
    assert_eq!(choice["billing"], "per_token");
    assert_eq!(choice["pin_only"], true);
    assert_eq!(
        choice["variants"],
        json!(["high", "low", "medium", "xhigh"])
    );
    assert_eq!(choice["default_variant"], "high");
    assert_eq!(choice["service_tiers"], json!(["standard"]));
}

#[tokio::test]
async fn api_key_and_sign_in_are_separate_choices_on_broca_and_thalamus() {
    let harness = api_key_alias_fixture(OPENAI_KEY_ALIAS, true);
    for (runner, selected) in [
        ("broca", None),
        (RUNNER, Some("opencode2")),
        (RUNNER, Some("pi")),
    ] {
        let reply = query_harness(&harness, runner, selected).await;
        assert_eq!(
            ids(&reply),
            ["openai/a-head", "openai-platform/a-head"],
            "{selected:?}: {reply}"
        );
        assert_eq!(reply["models"][0]["billing"], "subscription");
        assert_eq!(reply["models"][1]["billing"], "per_token");
    }
}

#[tokio::test]
async fn api_key_alias_needs_a_runner_serves_entry() {
    let harness = api_key_alias_fixture(OPENAI_KEY_ALIAS, true);
    let reply = query(&harness, NO_TIERS).await;
    assert_eq!(ids(&reply), ["openai/a-head", "openai/pinned"], "{reply}");
    assert_eq!(reply["models"][0]["billing"], "subscription");
}

#[tokio::test]
async fn borrowed_api_key_alias_marked_as_subscription_stays_separate() {
    let alias = "example-coding-plan";
    let harness = api_key_alias_fixture(alias, true);
    harness.edit_config(|config| {
        config["providers"][alias] = json!({"subscription":true});
    });
    let reply = query(&harness, "broca").await;
    assert_eq!(
        ids(&reply),
        ["example-coding-plan/a-head", "openai/a-head"],
        "{reply}"
    );
    for model in reply["models"].as_array().unwrap() {
        assert_eq!(model["billing"], "subscription");
    }
}

#[tokio::test]
async fn broca_head_choices_lists_speed_twin_only_as_base_fast_tier() {
    let harness = broca_catalog_fixture(true, true);
    let reply = query(&harness, "broca").await;
    assert!(
        !ids(&reply).contains(&"kimi-code-plan-global/k3.1-pro-highspeed".into()),
        "the speed twin appeared as a separate picker model"
    );
    let base = reply["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["provider"] == "kimi-code-plan-global" && row["model"] == "k3.1-pro")
        .expect("Broca should list the base model");
    assert_eq!(base["service_tiers"], json!(["fast", "standard"]));
}

#[tokio::test]
async fn decommissioned_models_are_absent_from_head_choices() {
    let (harness, _) = fixture();
    assert!(ids(&query(&harness, RUNNER).await).contains(&"openai/a-head".into()));
    let snapshot = fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&json!({
        "catalog_version":92,"resolved_at_ms":123,"models":{
            "openai/a-head":{"existence":"present","quality.decommissioned":true,"capability.tool_call":true}
        }
    })).unwrap()).unwrap();
    fusiform_catalog::apply_mapped_catalog(&harness.store(), &snapshot, None, Some("openai"))
        .unwrap();
    assert!(!ids(&query(&harness, RUNNER).await).contains(&"openai/a-head".into()));
}

fn declare_harness_lists(credentials: &mut BrocaCredentials, limits: Value, lists: Value) {
    credentials.runner_declarations.insert(
        RUNNER.into(),
        super::runners::parse_declaration(&json!({"runner": {
            "follows_account_choice":true,
            "harnesses":["claude-code","codex"],
            "default_harness":"claude-code",
            "harness_limits":limits
        }}))
        .unwrap()
        .unwrap(),
    );
    publish_runner_serves(
        credentials,
        RUNNER,
        &json!({"generation":"harness-lists","harnesses":lists}),
    );
}

#[tokio::test]
async fn harness_choices_keep_routes_only_if_a_serving_harness_allows_them() {
    let (harness, mut credentials) = fixture();
    declare_harness_lists(
        &mut credentials,
        json!({}),
        json!({
            "claude-code":[{"provider":"openai","models":"all","except":["a-head"]}],
            "codex":[{"provider":"openai","models":"all"}]
        }),
    );
    harness.set_credentials(credentials);

    let offered = ids(&query(&harness, RUNNER).await);
    assert!(
        offered.iter().any(|id| id == "openai/a-head"),
        "{offered:?}"
    );
    assert!(
        !offered.iter().any(|id| id == "anthropic/claude"),
        "{offered:?}"
    );
}

fn program_picker_fixture() -> Arc<Harness> {
    let (harness, mut credentials) = fixture();
    credentials.runner_declarations.insert(
        RUNNER.into(),
        super::runners::parse_declaration(&json!({"runner": {
            "follows_account_choice":true,
            "harnesses":["alpha","beta","attach"],
            "harness_limits":{"attach":{"starts_sessions":false}}
        }}))
        .unwrap()
        .unwrap(),
    );
    harness.set_credentials(credentials);
    harness
}

#[tokio::test]
async fn program_absence_takes_precedence_and_collapses_only_when_all_starters_are_absent() {
    let harness = program_picker_fixture();
    assert!(harness.credentials().lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: "program-picker-no-logins".into(),
            grant_tuples: crate::broca_credentials::every_permission(),
            ..Default::default()
        },
        crate::now_ms(),
    ));

    let missing = Some("program_not_installed");
    let off = Some("program_switched_off");
    let no_login = Some("no_login_fits");
    for (generation, (absent, expected)) in [
        (
            json!({"alpha":"not_installed","beta":"switched_off"}),
            [missing, missing, off],
        ),
        (
            json!({"alpha":"switched_off","beta":"not_installed"}),
            [missing, off, missing],
        ),
        (
            json!({"alpha":"switched_off","beta":"switched_off"}),
            [off, off, off],
        ),
        (
            json!({"alpha":"not_installed"}),
            [no_login, missing, no_login],
        ),
        (
            json!({"alpha":"broken","beta":"switched_off"}),
            [None, None, off],
        ),
        (Value::Null, [no_login, no_login, no_login]),
    ]
    .into_iter()
    .enumerate()
    {
        let mut snapshot = json!({
            "generation": generation.to_string(),
            "harnesses": {"alpha":[],"beta":[],"attach":[]}
        });
        if !absent.is_null() {
            snapshot["absent"] = absent;
        }
        harness.publish_runner_serves(RUNNER, &snapshot);
        for (selected, reason) in [None, Some("alpha"), Some("beta")]
            .into_iter()
            .zip(expected)
        {
            let reply = query_harness(&harness, RUNNER, selected).await;
            assert_eq!(reply["models"], json!([]), "{selected:?}: {reply}");
            assert_eq!(
                reply.get("empty").cloned(),
                reason.map(|reason| json!({"reason":reason})),
                "{snapshot}, {selected:?}: {reply}"
            );
        }
    }
}

#[tokio::test]
async fn program_absence_does_not_hide_a_working_sibling_or_a_recovered_program() {
    let harness = program_picker_fixture();
    let wake = harness
        .credentials()
        .lock()
        .unwrap()
        .runner_logins_wake
        .clone();
    let woken = || async {
        tokio::time::timeout(std::time::Duration::ZERO, wake.notified())
            .await
            .is_ok()
    };
    harness.publish_runner_serves(
        RUNNER,
        &json!({
            "generation":"missing",
            "harnesses":{"alpha":[],"beta":[{"provider":"openai","models":["pinned"]}]},
            "absent":{"alpha":"not_installed"}
        }),
    );
    let _ = woken().await;

    let alpha = query_harness(&harness, RUNNER, Some("alpha")).await;
    assert_eq!(alpha["models"], json!([]));
    assert_eq!(alpha["empty"], json!({"reason":"program_not_installed"}));
    assert!(woken().await, "an absent program may have come back");
    for selected in [None, Some("beta")] {
        let reply = query_harness(&harness, RUNNER, selected).await;
        assert_eq!(ids(&reply), ["openai/pinned"], "{reply}");
        assert!(reply.get("empty").is_none(), "{reply}");
    }

    harness.publish_runner_serves(
        RUNNER,
        &json!({
            "generation":"installed",
            "harnesses":{
                "alpha":[{"provider":"openai","models":["a-head"]}],
                "beta":[{"provider":"openai","models":["pinned"]}]
            },
            "absent":{}
        }),
    );
    let alpha = query_harness(&harness, RUNNER, Some("alpha")).await;
    assert_eq!(ids(&alpha), ["openai/a-head"], "{alpha}");
    assert!(alpha.get("empty").is_none(), "{alpha}");
    let union = query(&harness, RUNNER).await;
    assert_eq!(ids(&union), ["openai/a-head", "openai/pinned"], "{union}");
    assert!(union.get("empty").is_none(), "{union}");
}

#[tokio::test]
async fn harness_choices_use_only_the_requested_harness_list() {
    let (harness, mut credentials) = fixture();
    declare_harness_lists(
        &mut credentials,
        json!({}),
        json!({
            "claude-code":[{"provider":"anthropic","models":"all"},{"provider":"openai","models":"all","except":["a-head"]}],
            "codex":[{"provider":"anthropic","models":"all"},{"provider":"openai","models":"all"}]
        }),
    );
    harness.set_credentials(credentials);
    let route = harness.bind(reserved("occipital"), None).await;

    for (harness_name, lists_a_head) in [("codex", true), ("claude-code", false)] {
        let (ty, reply) = route
            .call(
                "route.head_choices",
                &json!({"runner_module":RUNNER,"harness":harness_name}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        let offered = ids(&reply["result"]);
        assert!(
            offered.iter().any(|id| id == "anthropic/claude"),
            "{offered:?}"
        );
        assert_eq!(
            offered.iter().any(|id| id == "openai/a-head"),
            lists_a_head,
            "{harness_name}: {offered:?}"
        );
    }
}

#[tokio::test]
async fn harness_choices_use_the_runner_union_when_no_harness_is_requested() {
    let (harness, mut credentials) = fixture();
    declare_harness_lists(
        &mut credentials,
        json!({}),
        json!({
            "claude-code":[{"provider":"anthropic","models":"all"}],
            "codex":[{"provider":"anthropic","models":"all"},{"provider":"openai","models":"all"}]
        }),
    );
    harness.set_credentials(credentials);
    let route = harness.bind(reserved("occipital"), None).await;
    let (ty, reply) = route
        .call(
            "route.head_choices",
            &json!({
                "runner_module":RUNNER,"harness":"claude-code"
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(ids(&reply["result"]), vec!["anthropic/claude"]);
    let union = query(&harness, RUNNER).await;
    assert!(ids(&union).contains(&"openai/a-head".into()), "{union}");
    assert!(ids(&union).contains(&"anthropic/claude".into()), "{union}");
    let (ty, reply) = route
        .call(
            "route.head_choices",
            &json!({
                "runner_module":RUNNER,"harness":"unhosted"
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "harness_unavailable", "{reply}");
    for malformed in [json!(42), json!("not a token"), json!("Claude-Code")] {
        let (ty, reply) = route
            .call(
                "route.head_choices",
                &json!({
                    "runner_module":RUNNER,"harness":malformed
                }),
            )
            .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "invalid_request", "{reply}");
    }
}

#[tokio::test]
async fn harness_choices_keep_serves_lists_when_capability_map_is_malformed() {
    let (harness, mut credentials) = fixture();
    declare_harness_lists(
        &mut credentials,
        json!({}),
        json!({
            "claude-code":[{"provider":"anthropic","models":"all"}],
            "codex":[{"provider":"anthropic","models":"all"},{"provider":"openai","models":"all"}]
        }),
    );
    let narrowed = crate::head_choices::choices_for_harness(
        harness.store(),
        &harness.operator_config(),
        &credentials,
        RUNNER,
        Some("claude-code"),
    )
    .unwrap();
    assert_eq!(ids(&narrowed), vec!["anthropic/claude"]);
    let entries =
        json!([{"provider":"anthropic","models":"all"},{"provider":"openai","models":"all"}]);
    declare_harness_lists(
        &mut credentials,
        json!({"codex":{"capabilities":["not a token"]}}),
        json!({
            "claude-code":entries,"codex":entries
        }),
    );
    crate::take_operator_warnings();
    for hosted in ["claude-code", "codex"] {
        let fallback = crate::head_choices::choices_for_harness(
            harness.store(),
            &harness.operator_config(),
            &credentials,
            RUNNER,
            Some(hosted),
        )
        .unwrap();
        assert!(
            ids(&fallback).contains(&"openai/a-head".into()),
            "{fallback}"
        );
        assert!(
            ids(&fallback).contains(&"anthropic/claude".into()),
            "{fallback}"
        );
    }
    let warnings = crate::take_operator_warnings();
    assert!(
        warnings.iter().any(
            |warning| warning.contains("runner.harness_limits.codex.capabilities")
                && warning.contains("using runner-level limits")
        ),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn reachability_uses_declared_lists() {
    let (harness, _) = fixture();
    assert_eq!(
        ids(&query(&harness, RUNNER).await),
        ["openai/a-head", "openai/pinned"]
    );
    assert_eq!(
        ids(&query(&harness, LEGACY).await),
        ["anthropic/claude", "openai/a-head", "openai/pinned"]
    );
}

#[tokio::test]
async fn head_choices_hide_api_key_aliases_omitted_from_runner_serves_lists() {
    let (harness, mut credentials) = fixture();
    let facts = harness.store().get_facts().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    for row in &mut rows {
        row.account_id = Some(format!("{}-provider-account", row.id));
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "head-choices-provider-accounts".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    declare_picker_runner(&mut credentials, "broca", &["openai", "anthropic"]);
    harness.edit_config(|config| {
        config["runners"].as_array_mut().unwrap().push(json!({
            "module":"broca", "via_vault":true
        }));
    });
    credentials.refresh_serving_methods(&Default::default(), &facts, crate::now_ms() as i64, &[]);
    harness.set_credentials(credentials.clone());
    let mut before = Vec::new();
    for runner in [
        "broca",
        LEGACY,
        RUNNER,
        NO_TIERS,
        API_KEY_RUNNER,
        "policy-runner",
        "pin-runner",
        "anthropic-wire-support",
    ] {
        before.push((runner, query(&harness, runner).await));
    }
    assert_eq!(
        ids(&before[0].1),
        ["anthropic/claude", "openai/a-head", "openai/pinned"]
    );

    let mut rows = credentials.listed_credentials().to_vec();
    rows.push(ListedCredential {
        id: "anthropic-platform-key".into(),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec!["anthropic-platform".into()],
        serves: vec!["anthropic".into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    });
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "head-choices-with-api-pool".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, crate::now_ms() as i64, &[]);
    let aliases = credentials.catalog_targets(&facts);
    assert_eq!(
        aliases.get("anthropic-platform").map(String::as_str),
        Some("anthropic")
    );
    assert!(!aliases.contains_key("anthropic"));
    assert!(!aliases.contains_key("openai"));
    harness.set_credentials(credentials);

    for (runner, expected) in before {
        let reply = query(&harness, runner).await;
        assert!(
            ids(&reply)
                .iter()
                .all(|id| !id.starts_with("anthropic-platform/")),
            "{runner}: {reply}"
        );
        assert_eq!(reply, expected, "non-pool choices changed for {runner}");
    }
}

#[tokio::test]
async fn unknown_and_non_starting_runners_have_no_choices() {
    let (harness, mut credentials) = fixture();
    credentials
        .runner_declarations
        .get_mut(RUNNER)
        .unwrap()
        .starts_sessions = false;
    harness.set_credentials(credentials);
    for runner in [RUNNER, "missing", "two words"] {
        let reply = query(&harness, runner).await;
        assert_eq!(reply["models"], json!([]), "{reply}");
    }
}

#[tokio::test]
async fn policy_and_standing_pin_refusals_filter_but_pin_only_is_listed() {
    let (harness, _) = fixture();
    let reply = query(&harness, RUNNER).await;
    assert_eq!(ids(&reply), ["openai/a-head", "openai/pinned"]);
    assert_eq!(reply["models"][0]["default_variant"], "high");
    assert_eq!(
        reply["models"][0]["variants"],
        json!(["high", "low", "medium", "xhigh"])
    );
    assert!(reply["models"][1].get("default_variant").is_none());
}

#[tokio::test]
async fn pin_only_distinguishes_pins_from_automatic_head_routes() {
    let (harness, _) = fixture();
    let reply = query(&harness, RUNNER).await;
    assert_eq!(ids(&reply), ["openai/a-head", "openai/pinned"]);
    assert_eq!(reply["models"][0]["pin_only"], false);
    assert_eq!(reply["models"][1]["pin_only"], true);
}

#[tokio::test]
async fn pin_only_follows_automatic_for_when_it_names_heads() {
    let (harness, _) = fixture();
    // The key-backed model is pin-only by the built-in rule, the other by its
    // own setting. A list for another consumer changes neither.
    for (names, pin_only) in [(json!(["mason"]), true), (json!(["head"]), false)] {
        harness.edit_config(|config| {
            config["models"]["openai/pinned"] = json!({"pin_only":true, "automatic_for":names});
            config["models"]["xai/metered"] = json!({"automatic_for":names});
        });
        let reply = query(&harness, RUNNER).await;
        assert_eq!(ids(&reply), ["openai/a-head", "openai/pinned"]);
        assert_eq!(reply["models"][1]["pin_only"], pin_only, "{reply}");
        let reply = query(&harness, API_KEY_RUNNER).await;
        assert_eq!(ids(&reply), ["xai/metered"]);
        assert_eq!(reply["models"][0]["pin_only"], pin_only, "{reply}");
    }
}

#[tokio::test]
async fn pin_only_uses_automatic_variants_reachable_on_the_runner() {
    let (harness, _) = fixture();
    harness.edit_config(|config| {
        config["models"]["openai/a-head"] = json!({"pin_only_for":["head"]});
        config["models"]["openai/a-head/high"] = json!({"pin_only_for":[]});
        config["runners"][0]["routes"] = json!(["openai/a-head/low"]);
    });
    let reply = query(&harness, RUNNER).await;
    assert_eq!(ids(&reply), ["openai/a-head"]);
    assert_eq!(reply["models"][0]["pin_only"], true);
    harness.edit_config(|config| {
        config["runners"][0]["routes"] = json!(["openai/a-head/low", "openai/a-head/high"]);
    });
    assert_eq!(
        query(&harness, RUNNER).await["models"][0]["pin_only"],
        false
    );
}

#[tokio::test]
async fn billing_distinguishes_reachable_subscriptions_from_per_token_keys() {
    let (harness, _) = fixture();
    let subscription = query(&harness, RUNNER).await;
    assert_eq!(ids(&subscription), ["openai/a-head", "openai/pinned"]);
    assert_eq!(subscription["models"][0]["billing"], "subscription");
    assert_eq!(subscription["models"][1]["billing"], "subscription");

    let metered = query(&harness, API_KEY_RUNNER).await;
    assert_eq!(ids(&metered), ["xai/metered"]);
    assert_eq!(metered["models"][0]["billing"], "per_token");
    assert_eq!(metered["models"][0]["pin_only"], true);

    let mixed = query(&harness, LEGACY).await;
    assert_eq!(
        ids(&mixed),
        ["anthropic/claude", "openai/a-head", "openai/pinned"]
    );
    assert!(mixed["models"]
        .as_array()
        .unwrap()
        .iter()
        .all(|model| model["billing"] == "subscription"));
}

#[tokio::test]
async fn billing_uses_account_selection_subscription_settings() {
    let (harness, mut credentials) = fixture();
    let mut rows = credentials.listed_credentials().to_vec();
    rows.iter_mut()
        .find(|row| row.id == "xai-key")
        .unwrap()
        .plan_tier = Some("go".into());
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "head-choices-named-plan".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["providers"]["xai"]["subscription"] = json!(true);
    });
    assert_eq!(
        query(&harness, API_KEY_RUNNER).await["models"][0]["billing"],
        "subscription"
    );
    harness.edit_config(|config| {
        config["models"]["xai/metered"]["subscription"] = json!(false);
    });
    assert_eq!(
        query(&harness, API_KEY_RUNNER).await["models"][0]["billing"],
        "per_token"
    );
    harness.edit_config(|config| {
        config["providers"]["xai"]["subscription"] = json!(false);
        config["models"]["xai/metered"]["subscription"] = json!(true);
    });
    assert_eq!(
        query(&harness, API_KEY_RUNNER).await["models"][0]["billing"],
        "subscription"
    );
}

#[tokio::test]
async fn tier_choices_use_the_eligible_credentials_plane_when_base_has_no_mode() {
    let (harness, mut credentials) = fixture();
    let facts = harness.store().get_facts().unwrap();
    let model = "openai/a-head";
    let catalog = fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
        .with_test_catalog(
            &serde_json::to_vec(&json!({
                "catalog_version":41, "resolved_at_ms":123, "models":{}
            }))
            .unwrap(),
        )
        .with_test_plane(
            &serde_json::to_vec(&json!({
                "plane":{"provider_id":"openai","auth_method":"oauth","kind":"quota_proxy"},
                "models":{model:{"rate.output.mode.fast":{"state":"unpriced"}}}
            }))
            .unwrap(),
        )
        .with_wire_apis(&credentials.wire_apis)
        .with_wire_api_models(&[model.into()].into());
    credentials.publish_billing_catalog(catalog);
    harness.set_credentials(credentials);
    assert_eq!(
        query(&harness, RUNNER).await["models"][0]["service_tiers"],
        json!(["fast", "standard"])
    );
    assert_eq!(
        query(&harness, NO_TIERS).await["models"][0]["service_tiers"],
        json!(["standard"])
    );
}

#[tokio::test]
async fn tiers_require_model_plan_and_runner_wire_support() {
    let (harness, mut credentials) = fixture();
    assert_eq!(
        query(&harness, RUNNER).await["models"][0]["service_tiers"],
        json!(["fast", "standard"])
    );
    assert_eq!(
        query(&harness, NO_TIERS).await["models"][0]["service_tiers"],
        json!(["standard"])
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    harness.set_credentials(credentials.clone());
    assert_eq!(
        query(&harness, RUNNER).await["models"][0]["service_tiers"],
        json!(["standard"])
    );
    let (other, mut credentials) = fixture();
    credentials.publish_billing_catalog(
        fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&other.store().get_facts().unwrap())
            .with_wire_apis(&credentials.wire_apis),
    );
    other.set_credentials(credentials);
    assert_eq!(
        query(&other, RUNNER).await["models"][0]["service_tiers"],
        json!(["standard"])
    );
}

#[tokio::test]
async fn read_writes_no_decisions_leases_reservations_or_other_rows() {
    let (harness, _) = fixture();
    let observer = rusqlite::Connection::open(harness.store_path()).unwrap();
    let version = || {
        observer
            .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let counts = || {
        let tables: Vec<String> = observer
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        tables
            .into_iter()
            .map(|table| {
                let count: i64 = observer
                    .query_row(&format!("SELECT count(*) FROM \"{table}\""), [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                (table, count)
            })
            .collect::<Vec<_>>()
    };
    let before = (version(), counts());
    assert!(!query(&harness, RUNNER).await["models"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(
        (version(), counts()),
        before,
        "a read must not commit any database write"
    );
}

async fn bind_operator(
    harness: &Arc<Harness>,
    principal: Value,
    harness_id: &str,
    session: &str,
    scoped: bool,
) -> Route {
    let channel = harness.reserve_channel();
    let mut bind = json!({
        "op":"route.bind", "route_channel":channel, "epoch":1,
        "target":{"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID},
        "identity":{"project_root":cortexkit_test_support::scratch_root(),"harness":harness_id,"session":session},
        "principal":principal,
    });
    if scoped {
        bind["scope"] = json!({"owner":reserved("prefrontal"),"ref":"head-scope", "scope_epoch":1,"kind":"head","owner_authorized":true});
    }
    harness.bind_frame(bind, channel, 1).await
}

#[tokio::test]
async fn recorded_callosum_phone_and_app_routes_can_read_head_choices() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../fixtures/callosum-provider-route-binds-v1.1/cases.json"
    ))
    .unwrap();
    let recorded_bind = |name: &str| {
        let case = vectors["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["case"] == name)
            .unwrap_or_else(|| panic!("missing recorded case {name}"));
        let [bind] = case["binds"].as_array().unwrap().as_slice() else {
            panic!("expected one recorded bind for {name}");
        };
        bind.clone()
    };
    let app = recorded_bind("app");
    // A direct caller can send the app's `fed-app:` harness without Connected
    // Devices' attested principal or federated scope; it isn't an operator.
    let mut direct = app.clone();
    direct["principal"] = json!({"kind":"direct"});
    direct.as_object_mut().unwrap().remove("scope");

    let (harness, _) = fixture();
    let params = json!({"runner_module":RUNNER});
    for (name, mut bind, operator) in [
        ("phone_production", recorded_bind("phone_production"), true),
        ("app", app, true),
        ("unscoped direct", direct, false),
    ] {
        bind["target"] = json!({"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID});
        let channel = bind["route_channel"].as_u64().unwrap().try_into().unwrap();
        let epoch = bind["epoch"].as_u64().unwrap().try_into().unwrap();
        let route = harness.bind_frame(bind, channel, epoch).await;
        assert_eq!(
            route.caller_for_test().is_person(),
            operator,
            "{name} operator status"
        );
        let (ty, reply) = route.call("route.head_choices", &params).await;
        assert_eq!(ty, FrameType::Response, "{name}: {reply}");
        check_contract(RUNNER, &reply["result"]);
    }
}

#[tokio::test]
async fn every_caller_can_read_choices_regardless_of_operator_claims() {
    let (harness, _) = fixture();
    let params = json!({"runner_module":RUNNER});
    for (principal, host, session) in [
        (reserved("callosum"), "fed-phone:fingerprint", "ckios"),
        (reserved("callosum"), "fed-desktop:fingerprint", "ckmac"),
        (json!({"kind":"direct"}), "ck-desktop", "install"),
        (reserved("occipital"), "observer", "catalog"),
    ] {
        let route = bind_operator(&harness, principal, host, session, false).await;
        let (ty, reply) = route.call("route.head_choices", &params).await;
        assert_eq!(ty, FrameType::Response, "{host}: {reply}");
    }
    for (principal, host, session, scoped) in [
        (reserved("broca"), "ck-desktop", "install", false),
        (json!({"kind":"unverified"}), "ck-desktop", "install", false),
        (json!({"kind":"direct"}), "fed-phone:forged", "ckios", false),
        (json!({"kind":"direct"}), "ck-desktop", "install", true),
    ] {
        let route = bind_operator(&harness, principal, host, session, scoped).await;
        let mut frame = route.request_frame("route.head_choices", &params);
        let mut forged: Value = serde_json::from_slice(&frame.body).unwrap();
        forged["principal"] = reserved("callosum");
        forged["harness"] = json!("fed-phone:forged");
        frame.body = serde_json::to_vec(&forged).unwrap();
        let frame = harness.handle(frame).await;
        let reply: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(frame.header.ty, FrameType::Response, "{host}: {reply}");
        check_contract(RUNNER, &reply["result"]);
    }
}

#[tokio::test]
async fn warming_unknown_runner_and_invalid_params_are_typed() {
    let (harness, credentials) = fixture();
    let route = harness.bind(reserved("occipital"), None).await;
    for params in [
        json!({}),
        json!({"runner_module":""}),
        json!({"runner_module":RUNNER,"extra":true}),
        json!(null),
    ] {
        let (ty, reply) = route.call("route.head_choices", &params).await;
        assert_eq!(ty, FrameType::Error);
        assert_eq!(reply["code"], "invalid_request", "{reply}");
    }
    let (ty, reply) = route
        .call("route.head_choices", &json!({"runner_module":"unknown"}))
        .await;
    assert_eq!(ty, FrameType::Response);
    assert_eq!(reply["result"]["models"], json!([]));
    check_contract("unknown", &reply["result"]);
    for missing in ["listing", "snapshot"] {
        let mut warming = if missing == "listing" {
            BrocaCredentials::default()
        } else {
            credentials.clone()
        };
        warming.catalog_snapshot = if missing == "listing" {
            credentials.catalog_snapshot.clone()
        } else {
            None
        };
        harness.set_credentials(warming);
        let (ty, reply) = route
            .call("route.head_choices", &json!({"runner_module":RUNNER}))
            .await;
        assert_eq!(ty, FrameType::Error);
        assert_eq!(reply["code"], "routing_not_ready");
        assert_eq!(
            reply["detail"],
            json!({"retryable":true,"retry_after_ms":1000})
        );
    }
}

#[tokio::test]
async fn variants_obey_exact_head_policy_and_runner_routes() {
    let (harness, _) = fixture();
    harness.edit_config(|config| {
        config["models"]["openai/a-head/xhigh"] = json!({"not_for":["head"]});
        config["runners"][0]["routes"] = json!([
            "openai/a-head/low",
            "openai/a-head/high",
            "openai/a-head/xhigh"
        ]);
    });
    let reply = query(&harness, RUNNER).await;
    assert_eq!(ids(&reply), ["openai/a-head"]);
    assert_eq!(reply["models"][0]["variants"], json!(["high", "low"]));
    assert_eq!(reply["models"][0]["default_variant"], "high");
}

#[test]
fn registered_query_is_handled_and_in_the_manifest() {
    let ops = crate::served_operations();
    let op = ops
        .iter()
        .find(|op| op.name == "route.head_choices")
        .unwrap();
    assert_eq!(
        op.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(crate::handles(&op.name));
}

#[tokio::test]
async fn serving_bytes_match_tagged_vectors() {
    use sha2::{Digest, Sha256};
    let (harness, mut credentials) = fixture();
    let non_starting_runner = "non-starting-runner";
    let harness_runner = "harness-runner";
    let mut declaration = credentials.runner_declarations[RUNNER].clone();
    declaration.starts_sessions = false;
    credentials
        .runner_declarations
        .insert(non_starting_runner.into(), declaration);
    credentials.runner_declarations.insert(harness_runner.into(), super::runners::parse_declaration(&json!({"runner":{
        "follows_account_choice":true,"harnesses":["opencode2","claude-code"],"default_harness":"opencode2"
    }})).unwrap().unwrap());
    let anthropic = json!({"provider":"anthropic","models":"all"});
    publish_runner_serves(
        &mut credentials,
        harness_runner,
        &json!({
            "generation":"picker-vectors","harnesses":{
                "opencode2":[anthropic,{"provider":"openai","models":"all"}], "claude-code":[anthropic]
            }
        }),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"].as_array_mut().unwrap().extend([
            json!({"module":non_starting_runner,"via_vault":true}),
            json!({"module":harness_runner,"via_vault":true}),
        ]);
    });
    let route = harness.bind(reserved("occipital"), None).await;
    let broca_harness = broca_catalog_fixture(false, true);
    let broca_route = broca_harness.bind(reserved("occipital"), None).await;
    let alias_only_harness = api_key_alias_fixture(OPENAI_KEY_ALIAS, false);
    let alias_only_route = alias_only_harness.bind(reserved("occipital"), None).await;
    let alias_and_sign_in_harness = api_key_alias_fixture(OPENAI_KEY_ALIAS, true);
    let alias_and_sign_in_route = alias_and_sign_in_harness
        .bind(reserved("occipital"), None)
        .await;
    let gateway_harness = super::gateway_tests::fixture();
    let gateway_route = gateway_harness.bind(reserved("occipital"), None).await;
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-head-choices-v1");
    let output = std::env::var_os("UPDATE_ROUTE_HEAD_CHOICES_VECTORS").map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            std::path::PathBuf::from(path)
        }
    });
    if let Some(output) = &output {
        std::fs::create_dir_all(output).unwrap();
    }
    let mut sums = String::new();
    let existing = [
        ("with-tiers.json", RUNNER, None),
        ("without-tiers.json", NO_TIERS, None),
        ("policy-excluded.json", "policy-runner", None),
        ("pin-only.json", "pin-runner", None),
        (
            "pin-only-direct-metered-provider.json",
            API_KEY_RUNNER,
            None,
        ),
        ("unknown-runner.json", "missing", None),
        ("non-starting-runner.json", non_starting_runner, None),
        ("harness-narrowed.json", harness_runner, Some("claude-code")),
        (
            "harness-runner-wide.json",
            harness_runner,
            Some("opencode2"),
        ),
        ("harness-unavailable.json", harness_runner, Some("pi")),
        ("broca-live-catalog.json", "broca", None),
    ];
    let alias_samples = [
        ("api-key-alias-only.json", "broca", None, &alias_only_route),
        (
            "api-key-alias-and-sign-in.json",
            RUNNER,
            Some("opencode2"),
            &alias_and_sign_in_route,
        ),
        (
            "company-gateway.json",
            super::gateway_tests::RUNNER,
            Some("claude-code"),
            &gateway_route,
        ),
    ];
    let cases = existing.into_iter().map(|(name, runner, selected)| {
        let route = if runner == "broca" {
            &broca_route
        } else {
            &route
        };
        (name, runner, selected, route)
    });
    for (name, runner, selected_harness, selected_route) in cases.chain(alias_samples) {
        let request =
            json!({"method":"route.head_choices","params":picker_params(runner, selected_harness)});
        let (ty, bytes) = selected_route
            .call_raw("route.head_choices", &request["params"])
            .await;
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let bytes = if name == "harness-unavailable.json" {
            assert_eq!(ty, FrameType::Error, "{body}");
            assert_eq!(body["code"], "no_route", "{name}");
            assert_eq!(body["detail"]["reason"], "harness_unavailable", "{name}");
            // Preserve the refusal body bytes, including the handler's field order.
            let mut pair = b"{\"refusal\":".to_vec();
            pair.extend_from_slice(&bytes);
            pair.extend_from_slice(b",\"request\":");
            serde_json::to_writer(&mut pair, &request).unwrap();
            pair.push(b'}');
            pair
        } else {
            assert_eq!(ty, FrameType::Response, "{body}");
            check_contract(runner, &body["result"]);
            if ["missing", non_starting_runner].contains(&runner) {
                assert_eq!(body["result"]["models"], json!([]), "{name}");
            }
            if name == "broca-live-catalog.json" {
                let models = body["result"]["models"].as_array().unwrap();
                assert_eq!(models.len(), 25, "{body}");
                assert!(models.iter().any(|model| model["pin_only"] == true));
                assert!(models.iter().any(|model| model["billing"] == "per_token"));
                assert!(models.iter().any(|model| model["service_tiers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tier| tier == "fast")));
            }
            match name {
                "harness-narrowed.json" => {
                    assert_eq!(ids(&body["result"]), vec!["anthropic/claude"], "{name}");
                }
                "harness-runner-wide.json" => {
                    assert_eq!(
                        ids(&body["result"]),
                        vec!["anthropic/claude", "openai/a-head", "openai/pinned"],
                        "{name}"
                    );
                }
                _ => {}
            }
            serde_json::to_vec(&json!({"request":request,"reply":body})).unwrap()
        };
        if name == "pin-only-direct-metered-provider.json" {
            let historical = "pin-only-pay-per-token.json";
            let bytes = std::fs::read(directory.join(historical)).unwrap();
            sums.push_str(&format!("{:x}  {historical}\n", Sha256::digest(bytes)));
        }
        if let Some(output) = &output {
            std::fs::write(output.join(name), &bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read(directory.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if let Some(output) = &output {
        std::fs::write(output.join("SHA256SUMS"), &sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            sums
        );
    }

    let no_login_facts = broca_catalog_fixture(false, false);
    let mut control = query(&no_login_facts, "broca").await;
    let mut affected = Vec::new();
    for model in control["models"].as_array_mut().unwrap() {
        if model["provider"] == "google" && model["model"].as_str().unwrap().starts_with("gemini-")
        {
            assert_eq!(model["billing"], "subscription");
            affected.push(model["model"].as_str().unwrap().to_owned());
            model["billing"] = json!("per_token");
        }
    }
    assert_eq!(
        affected,
        ["gemini-3.8-flash", "gemini-4-carbon", "gemini-4-hydrogen"]
    );
    assert_eq!(control, query(&broca_harness, "broca").await);
}

#[tokio::test]
async fn golden_login_policy_narrows_picks_panels_picker_and_account_admission() {
    use std::collections::BTreeSet;
    let harness = Harness::new("golden-login-funnel");
    for row in harness.store().get_facts().unwrap() {
        harness
            .store()
            .delete_fact(&make_route_key(
                &row.provider_id,
                &row.model_id,
                row.variant.as_deref(),
            ))
            .unwrap();
    }
    let golden: Value =
        serde_json::from_slice(include_bytes!("../fixtures/served-payloads.json")).unwrap();
    let mut catalog =
        json!({"catalog_version":1,"resolved_at_ms":123,"models":{},"login_methods":[]});
    for name in [
        "catalog.get — upstream ChatGPT login allowlist",
        "catalog.get — upstream API-key-only login allowlist",
        "catalog.get — upstream login availability not established",
    ] {
        let response = &golden[name]["response"];
        catalog["models"]
            .as_object_mut()
            .unwrap()
            .extend(response["models"].as_object().unwrap().clone());
        if let Some(rows) = response["login_methods"].as_array() {
            catalog["login_methods"]
                .as_array_mut()
                .unwrap()
                .extend(rows.clone());
        }
    }
    for key in ["anthropic/claude-control", "google/gemini-control"] {
        catalog["models"][key] = json!({"rate.input":{"state":"priced","currency":"USD","units":100,"exponent":0},
            "rate.output":{"state":"priced","currency":"USD","units":100,"exponent":0}});
    }
    let muse: Value =
        serde_json::from_slice(include_bytes!("../fixtures/muse-curated.json")).unwrap();
    catalog["curated"] = muse["curated"].clone();
    for model in [
        "muse-wonder-full-1.0",
        "muse-spark-1.3-contributor",
        "muse-spark-1.3",
        "muse-wonder-1.0",
        "muse-ember-1.0",
    ] {
        catalog["models"][format!("meta/{model}")] = json!({
            "rate.input":{"state":"priced","currency":"USD","units":100,"exponent":0},
            "rate.output":{"state":"priced","currency":"USD","units":100,"exponent":0}});
    }
    let facts: Vec<_> = catalog["models"]
        .as_object_mut()
        .unwrap()
        .iter_mut()
        .map(|(key, entry)| {
            // The golden's rate-filtered reads omit existence and capabilities.
            // Scores and capabilities here are fixture inputs, not model claims.
            entry["existence"] = json!("present");
            entry["capability.tool_call"] = json!(true);
            entry["limit.context"] = json!(200000);
            let (provider, model) = key.split_once('/').unwrap();
            entry["model.lineage"] = json!(provider);
            let mut row = fact(provider, model);
            row.family = Some(provider.into());
            row
        })
        .collect();
    harness.install_facts(&facts);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca","via_vault":true}]);
        config["consumers"]["athena"] = json!({"owner":"prefrontal"});
        config["consumers"]["head"] = json!({"owner":"prefrontal"});
        config["panels"]["audit"] = json!({"top_k":3,"by":"iq","extra":0,"floor":0});
    });
    let now = crate::now_ms();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "golden-login-funnel".into(),
            credentials: [
                ("openai", "chatgpt"),
                ("anthropic", "oauth"),
                ("google", "antigravity"),
                ("meta", "oauth"),
            ]
            .into_iter()
            .map(|(provider, method)| ListedCredential {
                id: format!("{method}:{provider}"),
                account_id: Some(format!("account-{provider}")),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![provider.into()],
                serves: vec![provider.into()],
                credential_type: "oauth".into(),
                auth_method: Some(method.into()),
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        },
        now,
    );
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let owner = harness.bind(reserved("prefrontal"), None).await;
    declare_picker_runner(
        &mut credentials,
        "broca",
        &["openai", "anthropic", "google", "meta"],
    );
    let policy = catalog["login_methods"].clone();
    let mut measurements = Vec::new();
    for (version, policies) in [(1, json!([])), (2, policy), (3, json!([]))] {
        catalog["catalog_version"] = json!(version);
        catalog["login_methods"] = policies;
        let snapshot =
            fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        let (updates, cursor) = snapshot.parts();
        harness
            .store()
            .apply_fusiform_catalog(updates, cursor)
            .unwrap();
        let current = harness.store().get_facts().unwrap();
        credentials.catalog_snapshot = Some(snapshot);
        credentials.publish_billing_catalog(
            fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&current)
                .with_test_catalog(&serde_json::to_vec(&catalog).unwrap()),
        );
        credentials.refresh_serving_methods(&Default::default(), &current, now as i64, &[]);
        harness.set_credentials(credentials.clone());
        let picker = ids(&query(&harness, "broca").await)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let (ty, dry) = operator
            .call(
                "route.what_if",
                &json!({"consumer":"athena","iqs":[0],"panel":{"class":"audit"}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{dry}");
        let (ty, live) = owner
            .call(
                "route.select",
                &json!({"consumer":"athena","requirements":{"iq":0},"detail":true}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{live}");
        let pick = format!(
            "{}/{}",
            live["result"]["route"]["provider"].as_str().unwrap(),
            live["result"]["route"]["model"].as_str().unwrap()
        );
        assert_eq!(dry["result"]["results"][0]["pick"]["route"], pick, "{dry}");
        let candidates: BTreeSet<_> = dry["result"]["results"][0]["adequate"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["route"].as_str().unwrap().to_string())
            .collect();
        let funnel = dry["result"]["panels"][0]["funnel"].clone();
        let (ty,pinned) = owner.call("route.select", &json!({"consumer":"athena","pin":"openai/gpt-4o","requirements":{"iq":0},"hold_wait_max_s":0})).await;
        assert_eq!(
            ty,
            if version == 2 {
                FrameType::Error
            } else {
                FrameType::Response
            },
            "{pinned}"
        );
        if version == 2 {
            assert_eq!(pinned["code"], "pin_unavailable", "{pinned}");
        }
        measurements.push((picker, candidates, pick, funnel));
    }
    let removed = BTreeSet::from(["openai/gpt-4o".to_string(), "openai/gpt-5.5".to_string()]);
    assert_eq!(measurements[0].0.len(), 10);
    assert_eq!(measurements[1].0.len(), 8);
    assert_eq!(
        measurements[0]
            .0
            .difference(&measurements[1].0)
            .cloned()
            .collect::<BTreeSet<_>>(),
        removed
    );
    assert_eq!(
        measurements[0]
            .1
            .difference(&measurements[1].1)
            .cloned()
            .collect::<BTreeSet<_>>(),
        removed
    );
    assert!(measurements[1].0.is_subset(&measurements[0].0));
    assert!(measurements[1].1.is_subset(&measurements[0].1));
    assert_eq!(measurements[0].3["reachable"], 10);
    assert_eq!(measurements[1].3["reachable"], 8);
    for model in [
        "muse-wonder-full-1.0",
        "muse-spark-1.3-contributor",
        "muse-spark-1.3",
        "muse-wonder-1.0",
        "muse-ember-1.0",
    ] {
        assert!(measurements[1].0.contains(&format!("meta/{model}")));
        assert!(measurements[1].1.contains(&format!("meta/{model}")));
    }
    assert_eq!(
        measurements[0], measurements[2],
        "dropping the listing restores every surface, even after the serving index was warmed"
    );
    println!("golden-derived fixture before/after/restored: {measurements:#?}");
}

#[path = "head_choices_charge_basis_tests.rs"]
mod charge_basis_tests;
