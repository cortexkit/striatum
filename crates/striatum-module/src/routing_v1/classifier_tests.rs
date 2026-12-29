//! Classifier routing through the ordinary role handler and account allocator.

use std::sync::Arc;

use cortexkit_role_classifier::describe::{check_describe, RoleDescribe};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{Confidence, RouteStateStore, ScoreProvenance};
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};
use crate::broca_credentials::BrocaCredentials;

#[path = "classifier_difficulty_tests.rs"]
mod difficulty;
#[path = "media_batch2_classifier_tests.rs"]
mod media_batch2;

pub(super) const JEV: &str = "typesafe/jev-1.13.0";
pub(super) const CLEF: &str = "cloudflare-workers-ai/@cf/cloudflare/clef";
pub(super) const FLASH: &str = "cloudflare-workers-ai/@cf/cloudflare/clef-flash";
pub(super) const CONSUMER: &str = "broca.classifier";
const LIVE: &[u8] = include_bytes!("../../tests/fixtures/classifier-describe.reply.json");

fn describe() -> Value {
    serde_json::from_slice(LIVE).unwrap()
}

fn catalog() -> Value {
    let mut models = serde_json::Map::new();
    for entry in describe()["result"]["models"].as_array().unwrap() {
        let rate = entry["price"]["input_per_mtok_usd"].as_f64().unwrap();
        let mut row = json!({
            "existence":"present", "model.kind":"decision",
            "capability.tool_call": false,
            "capability.input_modalities": if entry["images"].is_null() { vec!["text"] } else { vec!["text", "image"] },
            "rate.input":{"state":"priced","currency":"USD","units":(rate * 1e9).round() as i64,"exponent":9},
            "rate.output":{"state":"stated_zero"}
        });
        if let Some(context) = entry.get("context_tokens") {
            row["limit.context"] = context.clone();
        }
        models.insert(entry["model"].as_str().unwrap().into(), row);
    }
    json!({"source":"models.dev", "catalog_version":1, "resolved_at_ms":1, "models":models})
}

pub(super) fn rig(
    edit_catalog: impl FnOnce(&mut Value),
    edit_describe: impl FnOnce(&mut Value),
) -> Arc<Harness> {
    let harness = Harness::new("classifier");
    let mut catalog = catalog();
    edit_catalog(&mut catalog);
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap())
            .unwrap();
    let (rows, cursor) = snapshot.parts();
    let providers = rows.iter().map(|row| row.provider_id.clone()).collect();
    // Import first-sight rows just as a credential-backed live refresh does.
    // A synthetic override would give the decision rows a chat score source.
    harness
        .store()
        .apply_fusiform_catalog_for_providers(rows, cursor, &providers)
        .unwrap();
    let facts: Vec<_> = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .filter(|fact| {
            snapshot
                .model(&format!("{}/{}", fact.provider_id, fact.model_id))
                .is_some()
        })
        .collect();
    assert_eq!(facts.len(), rows.len());
    for fact in &facts {
        let row = &catalog["models"][format!("{}/{}", fact.provider_id, fact.model_id)];
        assert_eq!(fact.model_kind.as_deref(), row["model.kind"].as_str());
        assert_eq!(fact.model_type.as_deref(), row["model.type"].as_str());
        assert_eq!(fact.score_provenance, ScoreProvenance::Unscored);
        assert_eq!(fact.scores.elo, 0.0);
        assert_eq!(fact.scores.eq, 0.0);
        assert_eq!(fact.confidence, Confidence::Unknown);
        assert_eq!(fact.supports_tool_use, Some(false));
    }
    let mut credentials = BrocaCredentials::api_test_credentials(&facts);
    credentials.publish_plan_prices(&json!({"prices":[]}));
    credentials.catalog_snapshot = Some(snapshot);
    let mut description = describe();
    edit_describe(&mut description);
    let mut cache = super::classifier::DescribeCache::default();
    cache.catalog(&json!([{"module_id":"broca", "nonce_verified":true,"capabilities":{"provides":["classifier/v1"]}}]), &mut credentials, crate::now_ms() as i64);
    cache.reply(
        "broca",
        Some(&description),
        &mut credentials,
        crate::now_ms() as i64,
    );
    super::conformance_tests::publish_fixture_models(
        &mut credentials,
        "chat-runner",
        &facts,
        false,
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] = json!({"owner":"broca"});
        config["runners"] = json!([{"module":"chat-runner"}]);
        for provider in &providers {
            config["providers"][provider]["pin_only"] = json!(false);
        }
    });
    harness
}

fn request(requirements: Value) -> Value {
    json!({"consumer":CONSUMER,"requirements":requirements})
}
fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}
async fn selected(route: &Route, requirements: Value) -> Value {
    result(route.call("route.select", &request(requirements)).await)
}
fn route_key(answer: &Value) -> String {
    format!(
        "{}/{}",
        answer["route"]["provider"].as_str().unwrap(),
        answer["route"]["model"].as_str().unwrap()
    )
}
async fn refused(route: &Route, requirements: Value) {
    let reply = route.call("route.select", &request(requirements)).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "no_route", "{}", reply.1);
}

#[test]
fn live_describe_bytes_are_checksum_pinned_and_contract_valid() {
    assert_eq!(
        super::classifier::describe_options().role_versions,
        Some(std::collections::BTreeMap::from([(
            "classifier".into(),
            "v1".into()
        )]))
    );
    assert_eq!(
        serde_json::from_slice::<Value>(super::classifier::DESCRIBE_REQUEST).unwrap(),
        json!({"method":"role.describe","params":{}})
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(LIVE)),
        "7e8ec45b7b431d2f04d5fdc6aa74120caf8737fcfbab242783e44ce724886f2f"
    );
    let describe: RoleDescribe = serde_json::from_value(describe()["result"].clone()).unwrap();
    check_describe(&describe).unwrap();
    assert_eq!(describe.models.len(), 3);
    assert_eq!(describe.model(JEV).unwrap().context_tokens, None);
    assert_eq!(describe.model(JEV).unwrap().images, None);
    assert_eq!(describe.model(CLEF).unwrap().images.unwrap().max, 4);
    assert_eq!(
        describe
            .model(FLASH)
            .unwrap()
            .price
            .as_ref()
            .unwrap()
            .output_per_mtok_usd
            .as_ref()
            .unwrap()
            .as_u64(),
        Some(0)
    );
    assert_eq!(
        super::classifier::models_from_describe(&json!({"result":{"role":"llm-runner/v1"}}))
            .is_none(),
        true
    );
}

#[test]
fn an_ordered_model_stands_for_its_variants_and_no_longer_model_id() {
    let mut facts =
        ["team", "team", "team/small"].map(|model| crate::tests::fact("example", model));
    facts[1].variant = Some("high".into());
    let ladder = [crate::select_policy::LadderEntry::resolve(
        "example/team",
        &facts,
        false,
        true,
    )];
    let routes = super::classifier::OrderableRoutes::new(None, Vec::new(), &ladder, |_| true);
    let order = routes.at(50.0);
    for (fact, route, named) in [
        (&facts[0], "example/team", true),
        (&facts[1], "example/team/high", true),
        (&facts[2], "example/team/small", false),
    ] {
        assert_eq!(routes.reach(fact.route_id()), named.then_some(100));
        assert_eq!(order.named(fact.route_id()), named, "{route}");
        assert_eq!(order.tries(fact.route_id()), named, "{route}");
    }
}

#[tokio::test]
async fn nothing_extra_classifier_does_not_append_automatic_models_to_the_settings_order() {
    use cortexkit_claustrum_client::{ChargeBasis, ListedCredential, ScopedCredentialListing};
    use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

    const NOW: u64 = 1_800_000_000_000;
    const PAID: &str = "apikey:typesafe:fixture-paid-key";
    const PLAN: &str = "apikey:cloudflare-workers-ai:fixture-plan-key";
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(|_| {}, |_| {});
    super::conformance_tests::declare_fixture_decision_accounts(
        &mut harness.credentials().lock().unwrap(),
        "broca",
    );
    let listing = ScopedCredentialListing {
        view: "fixture-classifier-order-cost".into(),
        credentials: [
            ("typesafe", PAID, ChargeBasis::MeteredApi),
            (
                "cloudflare-workers-ai",
                PLAN,
                ChargeBasis::SubscriptionIncluded,
            ),
        ]
        .into_iter()
        .map(|(provider, id, charge_basis)| ListedCredential {
            id: id.into(),
            account_id: Some(id.into()),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            credential_type: "apikey".into(),
            auth_method: Some("apikey".into()),
            provider_ids: vec![provider.into()],
            serves: vec![provider.into()],
            charge_basis,
            ..Default::default()
        })
        .collect(),
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    harness
        .credentials()
        .lock()
        .unwrap()
        .apply_listing(&listing, NOW);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    super::select::key_readings(
        &harness,
        "cloudflare-workers-ai",
        &[(PLAN, NOW, 20, Some(NOW + 600_000))],
    );
    let caller = harness.bind(reserved("broca"), None).await;
    let mut restricted = request(json!({"iq":0,"questions":1}));
    restricted["cost"] = json!("nothing_extra");
    super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        assert_eq!(
            route_key(&result(caller.call("route.select", &restricted).await)),
            FLASH
        );
        harness.edit_config(|config| {
            config["consumers"][CONSUMER]["mode"] = json!("ladder");
            config["consumers"][CONSUMER]["ladder"] = json!([JEV]);
        });
        assert_eq!(
            route_key(&selected(&caller, json!({"iq":0,"questions":1})).await),
            JEV
        );
        let (kind, body) = caller.call("route.select", &restricted).await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "no_route", "{body}");
        assert_eq!(
            body["detail"]["reason"], "none_without_extra_cost",
            "{body}"
        );
    })
    .await;
}

#[tokio::test]
async fn native_listing_routes_without_chat_wire_families_and_input_price_ignores_iq() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let answer = selected(&route, json!({"iq":100,"questions":64})).await;
    assert_eq!(route_key(&answer), FLASH);
    assert_eq!(answer["runner"]["module"], "broca");
    let describe = result(route.call("role.describe", &json!({})).await);
    for field in ["questions", "input_tokens", "max_cost_usd"] {
        assert!(describe["requirement_fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|value| value == field));
    }
}

#[tokio::test]
async fn only_the_broca_classifier_consumer_tree_uses_the_classifiers_listing() {
    let harness = rig(|_| {}, |_| {});
    harness.edit_config(|config| {
        for consumer in ["classifier", "broca.classifierish"] {
            config["consumers"][consumer] = json!({"owner":"broca"});
        }
    });
    let route = harness.bind(reserved("broca"), None).await;
    for consumer in [
        CONSUMER,
        "broca.classifier.basal",
        "classifier",
        "broca.classifierish",
    ] {
        let reply = route
            .call(
                "route.select",
                &json!({"consumer":consumer,"requirements":{"iq":0}}),
            )
            .await;
        if matches!(consumer, CONSUMER | "broca.classifier.basal") {
            let answer = result(reply);
            assert_eq!(route_key(&answer), FLASH);
            assert_eq!(answer["runner"]["module"], "broca");
        } else {
            assert_eq!(reply.0, FrameType::Error, "{consumer}: {}", reply.1);
            assert_eq!(reply.1["code"], "no_route", "{consumer}: {}", reply.1);
            assert!(reply.1.to_string().contains("not_chat_kind:decision"));
        }
    }
}

#[tokio::test]
async fn automatic_for_opens_a_pin_only_decision_model_to_the_classifier() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    for provider in ["cloudflare-workers-ai", "typesafe"] {
        harness.edit_config(|config| config["providers"][provider]["pin_only"] = json!(true));
    }
    refused(&route, json!({"iq":0})).await;
    harness.edit_config(|config| {
        config["models"][CLEF] = json!({"automatic_for":["broca.classifierish"]});
    });
    refused(&route, json!({"iq":0})).await;
    harness.edit_config(|config| {
        config["models"][CLEF] = json!({"automatic_for":[CONSUMER]});
    });
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), CLEF);
}

#[tokio::test]
async fn slashed_model_settings_enable_clef_only_for_classifier() {
    let harness = rig(|_| {}, |_| {});
    let other_consumer = "broca.classifierish";
    harness.edit_config(|config| {
        config["consumers"][other_consumer] = json!({"owner":"broca"});
        config["providers"]["cloudflare-workers-ai"]["pin_only"] = json!(true);
        config["providers"]["typesafe"]["pin_only"] = json!(true);
    });
    let route = harness.bind(reserved("broca"), None).await;
    refused(&route, json!({"iq":0})).await;

    harness.edit_config(|config| {
        config["models"][CLEF] = json!({"pin_only":false,"only_for":[CONSUMER]});
    });
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), CLEF);

    for consumer in [CONSUMER, other_consumer] {
        let inventory = result(
            route
                .call("route.consumer_models", &json!({"consumer":consumer}))
                .await,
        );
        let excluded = |model: &str| {
            inventory["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| {
                    entry["provider"] == "cloudflare-workers-ai" && entry["model"] == model
                })
                .unwrap()["excluded"]
                .as_bool()
                .unwrap()
        };
        assert_eq!(excluded("@cf/cloudflare/clef"), consumer != CONSUMER);
        assert!(excluded("@cf/cloudflare/clef-flash"));
    }
}

#[tokio::test]
async fn unscored_chat_does_not_inherit_classifier_admission() {
    let harness = rig(
        |catalog| {
            catalog["models"][FLASH]
                .as_object_mut()
                .unwrap()
                .remove("model.kind");
        },
        |_| {},
    );
    harness.edit_config(|config| config["consumers"]["broca.chat"] = json!({"owner":"broca"}));
    let route = harness.bind(reserved("broca"), None).await;
    // The cheapest model is in the listing but is a chat row, not a decision row.
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), JEV);
    let (frame, reply) = route
        .call(
            "route.select",
            &json!({"consumer":"broca.chat","requirements":{"iq":50}}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert!(
        reply["detail"]["rejected"]
            .as_array()
            .is_some_and(|rows| rows
                .iter()
                .any(|row| row["routeKey"] == FLASH
                    && row["reason"] == "unscored_awaiting_placement")),
        "{reply}"
    );
}

pub(super) fn decision_grades(catalog: &mut Value) {
    catalog["quality_scores"] = json!({"graded_by":"operator", "graded_at_ms":1});
    catalog["models"][JEV]["quality.grade.decision"] = json!(40);
    catalog["models"][CLEF]["quality.grade.decision"] = json!(100);
}

const CLASSIFIER_CHILD: &str = "broca.classifier.basal.flow";

async fn classifier_preview(operator: &Route, consumer: &str, iqs: &[u8]) -> Value {
    result(
        operator
            .call("route.what_if", &json!({"consumer":consumer, "iqs":iqs}))
            .await,
    )
}

async fn classifier_choices(operator: &Route, consumer: &str) -> Value {
    result(
        operator
            .call("route.ladder_choices", &json!({"consumer":consumer}))
            .await,
    )["models"]
        .clone()
}

async fn assert_previews_match_broca(harness: &Arc<Harness>) {
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let outsider = harness.bind(reserved("example-selector"), None).await;
    for consumer in [CONSUMER, CLASSIFIER_CHILD] {
        let mut picks = Vec::new();
        for (iq, model) in [(0, FLASH), (40, JEV), (80, CLEF)] {
            let params = json!({"consumer":consumer,"requirements":{"iq":iq}});
            let answer = result(broca.call("route.select", &params).await);
            assert_eq!(route_key(&answer), model, "{consumer} at iq {iq}");
            assert_eq!(answer["runner"]["module"], "broca");
            picks.push(model);
        }
        let (frame, reply) = outsider
            .call(
                "route.select",
                &json!({"consumer":consumer,"requirements":{"iq":40}}),
            )
            .await;
        assert_eq!(frame, FrameType::Error, "{consumer}: {reply}");
        assert_eq!(reply["code"], "consumer_not_owned", "{consumer}: {reply}");

        let choices = classifier_choices(&operator, consumer).await;
        for model in &picks {
            assert!(
                choices
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["choices"][0]["value"] == *model),
                "{consumer}: {choices}"
            );
        }
        let preview = classifier_preview(&operator, consumer, &[0, 40, 80]).await;
        let rows = preview["results"].as_array().unwrap();
        let previewed: Vec<_> = rows
            .iter()
            .map(|row| row["pick"]["route"].as_str())
            .collect();
        assert_eq!(
            previewed,
            picks.into_iter().map(Some).collect::<Vec<_>>(),
            "{consumer}: {rows:?}"
        );
    }
}

#[tokio::test]
async fn direct_classifier_preview_uses_settings_owner() {
    assert_previews_match_broca(&rig(decision_grades, |_| {})).await;
}

#[tokio::test]
async fn direct_classifier_preview_uses_declared_owner_without_settings() {
    let harness = rig(decision_grades, |_| {});
    harness.edit_config(|config| {
        assert!(config["consumers"]
            .as_object_mut()
            .unwrap()
            .remove(CONSUMER)
            .is_some());
    });
    super::consumers::replace_catalog(&json!([{
        "module_id":"broca", "nonce_verified":true,
        "role_declarations":{"routing/v1":{"consumers":[{"name":CONSUMER}]}}
    }]));
    assert_previews_match_broca(&harness).await;
}

async fn assert_no_classifier_runner(operator: &Route) {
    let preview = classifier_preview(operator, CLASSIFIER_CHILD, &[40]).await;
    let row = &preview["results"][0];
    assert_eq!(row["pick"], Value::Null, "{row}");
    assert_eq!(row["refusal"]["code"], "no_route", "{row}");
    assert_eq!(
        row["refusal"]["detail"]["reason"], "no_available_model",
        "{row}"
    );
    assert_eq!(
        classifier_choices(operator, CLASSIFIER_CHILD).await,
        json!([])
    );
}

#[tokio::test]
async fn direct_classifier_preview_does_not_guess_an_unregistered_owner() {
    let harness = rig(decision_grades, |_| {});
    harness.edit_config(|config| config["consumers"][CONSUMER] = json!({}));
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    assert_no_classifier_runner(&operator).await;
}

#[tokio::test]
async fn direct_classifier_preview_refuses_when_its_owner_has_no_listing() {
    let harness = rig(decision_grades, |_| {});
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    for owner in ["example-offline-module", "chat-runner"] {
        harness.edit_config(|config| config["consumers"][CONSUMER]["owner"] = json!(owner));
        assert_no_classifier_runner(&operator).await;
    }
}

// Captured from Broca's classifier routed path, 24 Nov.
#[tokio::test]
async fn broca_classifier_routed_select_body() {
    let harness = rig(
        |catalog| {
            decision_grades(catalog);
            catalog["models"][FLASH]["quality.grade.decision"] = json!(20);
        },
        |_| {},
    );
    harness.edit_config(|config| config["consumers"]["classifier"] = json!({"owner":"broca"}));
    let route = harness.bind(reserved("broca"), None).await;
    let body = br#"{"consumer":"broca.classifier.basal","requirements":{"context_window":563,"input_tokens":563,"iq":0,"max_cost_usd":1.0,"questions":1},"runners":["broca"]}"#;
    let (frame, bytes) = route.call_raw_params("route.select", body).await;
    println!(
        "Broca case 1 reply: {}",
        std::str::from_utf8(&bytes).unwrap()
    );
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    let answer = result((frame, reply));
    assert_eq!(route_key(&answer), FLASH);
    assert!(answer["decision_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    assert!(!answer["price"].is_null(), "{answer}");

    let mut params: Value = serde_json::from_slice(body).unwrap();
    params["pin"] = json!(JEV);
    assert_eq!(
        route_key(&result(route.call("route.select", &params).await)),
        JEV
    );

    params.as_object_mut().unwrap().remove("pin");
    params["requirements"]["iq"] = json!(50);
    assert_eq!(
        route_key(&result(route.call("route.select", &params).await)),
        CLEF
    );

    params["requirements"]["iq"] = json!(0);
    params["consumer"] = json!("classifier");
    let (frame, reply) = route.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "harness_unavailable", "{reply}");
}

#[tokio::test]
async fn broca_unpinned_llm_classify_select_sample() {
    check_broca_unpinned_llm_classify_select_sample(None).await;
}

#[tokio::test]
async fn broca_unpinned_llm_classify_select_sample_with_v2_decision_type() {
    check_broca_unpinned_llm_classify_select_sample(Some("decision")).await;
}

async fn check_broca_unpinned_llm_classify_select_sample(model_type: Option<&str>) {
    const SAMPLE: &str =
        include_str!("../../fixtures/broca-llm-classify-unpinned-1126/routing-select.json");
    const SLOT: &[u8] =
        include_bytes!("../../fixtures/broca-runner-serves-1126/hello-routing-slot.json");
    const JEV_114: &str = "typesafe/jev-1.14.0";
    const LUNA: &str = "openai/gpt-6-luna-decisions";
    let harness = rig(
        |catalog| {
            catalog["quality_scores"] = json!({"graded_by":"operator", "graded_at_ms":1});
            catalog["models"][CLEF]["quality.grade.decision"] = json!(60);
            for (model, rate, grade) in [(JEV_114, 0.042, 66), (LUNA, 0.1, 60)] {
                let mut row = catalog["models"][JEV].clone();
                row["rate.input"]["units"] = json!((rate * 1e9_f64) as i64);
                if model == LUNA {
                    row["rate.cache_read"] = json!({"state":"priced", "currency":"USD", "units":10_000_000, "exponent":9});
                }
                row["quality.grade.decision"] = json!(grade);
                catalog["models"][model] = row;
            }
            if let Some(model_type) = model_type {
                for row in catalog["models"].as_object_mut().unwrap().values_mut() {
                    row["model.type"] = json!(model_type);
                }
            }
        },
        |description| {
            let models = description["result"]["models"].as_array_mut().unwrap();
            let base = models[0].clone();
            for (model, rate) in [(JEV_114, 0.042), (LUNA, 0.1)] {
                let mut entry = base.clone();
                entry["model"] = json!(model);
                entry["price"]["input_per_mtok_usd"] = json!(rate);
                models.push(entry);
            }
        },
    );
    harness.edit_config(|config| {
        for provider in ["cloudflare-workers-ai", "typesafe"] {
            config["providers"][provider]["pin_only"] = json!(true);
        }
        for model in [CLEF, FLASH, LUNA, JEV, JEV_114] {
            config["models"][model] = json!({"only_for":[CONSUMER], "pin_only":false});
        }
    });
    let slot: Value = serde_json::from_slice(SLOT).unwrap();
    let declarations = super::runners::declarations_from_catalog(&json!([{
        "module_id":"broca", "nonce_verified":true, "role_declarations":{"routing/v1":slot}
    }]));
    assert!(declarations.contains_key("broca"));
    harness.credentials().lock().unwrap().runner_declarations = declarations;
    let registry = super::consumers::effective(&harness.operator_config());
    let matching_names: Vec<_> = registry
        .names()
        .into_iter()
        .filter(|name| crate::config_policy::consumer_matches(name, "broca.classifier.basal.flow"))
        .collect();
    assert_eq!(matching_names, vec![CONSUMER]);
    let route = harness.bind(reserved("broca"), None).await;
    let body = SAMPLE
        .trim_end()
        .strip_prefix("{\"method\":\"route.select\",\"params\":")
        .unwrap()
        .strip_suffix('}')
        .unwrap();
    let (frame, bytes) = route.call_raw_params("route.select", body.as_bytes()).await;
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    println!("Broca unpinned select: {reply}");
    let answer = result((frame, reply));
    assert_eq!(route_key(&answer), JEV_114);
    assert_eq!(answer["runner"]["module"], "broca");
    assert_eq!(answer["price"]["basis"], "metered");
    assert_eq!(answer["price"]["rates_per_mtok"]["input"], 0.042);
    let input_rate = answer["price"]["rates_per_mtok"]["input"].as_f64().unwrap();
    assert!(input_rate * 564.0 / 1_000_000.0 < 1.0);
    let mut params: Value = serde_json::from_str(body).unwrap();
    let outsider = harness.bind(reserved("other"), None).await;
    let (frame, reply) = outsider.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "consumer_not_owned", "{reply}");
    params["requirements"]["max_cost_usd"] = json!(0.000000000001);
    let (frame, reply) = route.call("route.select", &params).await;
    println!("Broca unpinned cost control: {reply}");
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "all_inadequate", "{reply}");
    assert_eq!(
        reply["message"],
        "no route meets the request: all eligible models exceed max_cost_usd"
    );

    harness.edit_config(|config| {
        config["consumers"]["broca.classifierish"] = json!({"owner":"broca"})
    });
    for (consumer, excluded) in [
        ("broca.classifier.basal.flow", false),
        ("broca.classifierish", true),
    ] {
        let inventory = result(
            route
                .call("route.consumer_models", &json!({"consumer":consumer}))
                .await,
        );
        let jev = inventory["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["provider"] == "typesafe" && entry["model"] == "jev-1.14.0")
            .unwrap();
        assert_eq!(jev["excluded"], excluded, "{consumer}: {jev}");
    }
}

#[tokio::test]
async fn decision_grades_filter_automatic_picks_but_not_pins_or_the_settings_ladder() {
    let harness = rig(decision_grades, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    // Flash is cheapest but ungraded; Jev clears 40 exactly and costs less than Clef.
    for (iq, expected) in [(0, FLASH), (40, JEV), (41, CLEF)] {
        assert_eq!(
            route_key(&selected(&route, json!({"iq":iq})).await),
            expected,
            "iq={iq}"
        );
    }
    let mut pinned = request(json!({"iq":100}));
    pinned["pin"] = json!(FLASH);
    assert_eq!(
        route_key(&result(route.call("route.select", &pinned).await)),
        FLASH
    );
    harness.edit_config(|config| config["consumers"][CONSUMER]["ladder"] = json!([FLASH, JEV]));
    assert_eq!(route_key(&selected(&route, json!({"iq":100})).await), FLASH);
    harness.edit_config(|config| config["consumers"][CONSUMER]["mode"] = json!("ladder"));
    harness.edit_config(|config| config["consumers"][CONSUMER]["ladder"] = json!([JEV]));
    assert_eq!(route_key(&selected(&route, json!({"iq":100})).await), JEV);
}

#[tokio::test]
async fn decision_bar_uses_only_eligible_models() {
    let harness = rig(decision_grades, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let mut excluded = request(json!({"iq":100}));
    excluded["exclude"] = json!([CLEF]);
    assert_eq!(
        route_key(&result(route.call("route.select", &excluded).await)),
        JEV
    );
    assert_eq!(
        route_key(
            &selected(
                &route,
                json!({"iq":100,"input_tokens":1000,"max_cost_usd":0.00004})
            )
            .await
        ),
        FLASH
    );
}

#[tokio::test]
async fn decision_bar_stays_put_during_a_route_cooldown() {
    let harness = rig(decision_grades, |_| {});
    crate::record_cooldown_update(
        harness.store(),
        &serde_json::from_value(json!({
            "routeKey":CLEF, "capacityKey":CLEF,
            "cooldownUntil":crate::now_ms()+60_000, "lastError":"HTTP 503"
        }))
        .unwrap(),
    )
    .unwrap();
    let route = harness.bind(reserved("broca"), None).await;
    let (frame, reply) = route
        .call("route.select", &request(json!({"iq":100})))
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "quota_or_cooldown", "{reply}");
    let rejected = reply["detail"]["rejected"].as_array().unwrap();
    assert!(
        rejected
            .iter()
            .any(|row| row["routeKey"] == CLEF && row["reason"] == "cooldown_active"),
        "{reply}"
    );
    assert!(
        rejected
            .iter()
            .all(|row| !row["routeKey"].as_str().unwrap().starts_with("anthropic/")),
        "{reply}"
    );
}

#[tokio::test]
async fn roster_precedes_price_and_silent_or_ineligible_entries_fall_back_to_price() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    harness.edit_config(|config| config["consumers"][CONSUMER]["ladder"] = json!([JEV]));
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), JEV);
    harness.edit_config(|config| config["consumers"][CONSUMER]["mode"] = json!("ladder"));
    assert_eq!(
        route_key(&selected(&route, json!({"iq":0,"modalities":["image"]})).await),
        FLASH
    );
    harness
        .edit_config(|config| config["consumers"][CONSUMER]["ladder"] = json!(["missing/model"]));
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), FLASH);
}

#[tokio::test]
async fn equal_input_prices_have_a_deterministic_route_key_tie_break() {
    let harness = rig(
        |catalog| {
            let rate = catalog["models"][FLASH]["rate.input"].clone();
            for model in [JEV, CLEF] {
                catalog["models"][model]["rate.input"] = rate.clone();
            }
        },
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), CLEF);
}

#[tokio::test]
async fn question_limits_images_and_stated_context_limits_filter_models() {
    let harness = rig(
        |_| {},
        |description| description["result"]["models"][0]["max_questions"] = json!(400),
    );
    let route = harness.bind(reserved("broca"), None).await;
    assert_eq!(
        route_key(&selected(&route, json!({"iq":0,"questions":65})).await),
        JEV
    );
    refused(&route, json!({"iq":0,"questions":401})).await;
    assert_eq!(
        route_key(&selected(&route, json!({"iq":0,"context_window":100_000})).await),
        JEV
    );
    assert_eq!(
        route_key(
            &selected(
                &route,
                json!({"iq":0,"context_window":30_000,"modalities":["image"]})
            )
            .await
        ),
        CLEF
    );
    refused(
        &route,
        json!({"iq":0,"context_window":100_000,"modalities":["image"]}),
    )
    .await;
    refused(
        &route,
        json!({"iq":0,"questions":65,"modalities":["image"]}),
    )
    .await;
}

#[tokio::test]
async fn caps_use_total_input_tokens_catalog_price_and_stated_zero() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    assert_eq!(
        route_key(
            &selected(
                &route,
                json!({"iq":0,"input_tokens":1000,"max_cost_usd":0.000038})
            )
            .await
        ),
        FLASH
    );
    refused(
        &route,
        json!({"iq":0,"input_tokens":2000,"max_cost_usd":0.000038}),
    )
    .await;
    let zero = rig(
        |catalog| catalog["models"][JEV]["rate.input"] = json!({"state":"stated_zero"}),
        |_| {},
    );
    let route = zero.bind(reserved("broca"), None).await;
    assert_eq!(
        route_key(
            &selected(
                &route,
                json!({"iq":0,"input_tokens":1000,"max_cost_usd":0.000001})
            )
            .await
        ),
        JEV
    );
}

#[tokio::test]
async fn cost_and_capability_refusals_are_distinct() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let mut requirements =
        json!({"iq":0,"context_window":30_000,"modalities":["image"],"input_tokens":1000});
    assert_eq!(
        route_key(&selected(&route, requirements.clone()).await),
        CLEF
    );

    // The cheaper models cannot serve an image at this context size.
    requirements["max_cost_usd"] = json!(0.00005);
    let (frame, reply) = route
        .call("route.select", &request(requirements.clone()))
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "all_inadequate", "{reply}");

    requirements["questions"] = json!(65);
    let (frame, reply) = route.call("route.select", &request(requirements)).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "missing_capability", "{reply}");
}

#[tokio::test]
async fn unknown_price_prevents_a_cost_only_refusal() {
    let harness = rig(
        |catalog| catalog["models"][FLASH]["rate.input"] = json!({"state":"unpriced"}),
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    let params = request(json!({"iq":0,"input_tokens":1000,"max_cost_usd":0.00001}));
    let (frame, reply) = route.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "missing_capability", "{reply}");
}

#[tokio::test]
async fn unstated_prices_are_ineligible_under_a_cap_but_allowed_without_one() {
    let harness = rig(
        |catalog| {
            for model in [JEV, CLEF, FLASH] {
                catalog["models"][model]["rate.input"] = json!({"state":"unpriced"});
            }
        },
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    refused(&route, json!({"iq":0,"input_tokens":1000,"max_cost_usd":1})).await;
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), CLEF);
}

#[tokio::test]
async fn extraction_and_missing_catalog_rows_are_never_chosen() {
    for kind in ["extraction", "chat"] {
        let harness = rig(
            |catalog| catalog["models"][FLASH]["model.kind"] = json!(kind),
            |_| {},
        );
        let route = harness.bind(reserved("broca"), None).await;
        assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), JEV);
    }
    let harness = rig(
        |catalog| {
            catalog["models"].as_object_mut().unwrap().remove(FLASH);
        },
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), JEV);
}

#[tokio::test]
async fn missing_question_limit_fails_closed_and_another_modules_listing_is_ignored() {
    let harness = rig(
        |_| {},
        |description| {
            description["result"]["models"][0]
                .as_object_mut()
                .unwrap()
                .remove("max_questions");
        },
    );
    let route = harness.bind(reserved("broca"), None).await;
    refused(&route, json!({"iq":0})).await;
    let harness = rig(|_| {}, |_| {});
    harness.edit_config(|config| config["consumers"][CONSUMER]["owner"] = json!("another-module"));
    let route = harness.bind(reserved("another-module"), None).await;
    refused(&route, json!({"iq":0})).await;
    let route = harness.bind(reserved("example-consumer"), None).await;
    let reply = route
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":50}}),
        )
        .await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "no_route");
    assert!(
        reply.1.to_string().contains("not_chat_kind:decision"),
        "{}",
        reply.1
    );
}

#[tokio::test]
async fn classifier_request_and_settings_pins_admit_v2_decision_type() {
    let harness = rig(
        |catalog| catalog["models"][JEV]["model.type"] = json!("decision"),
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    assert_eq!(route_key(&selected(&route, json!({"iq":100})).await), FLASH);
    let mut pinned = request(json!({"iq":100}));
    pinned["pin"] = json!(JEV);
    assert_eq!(
        route_key(&result(route.call("route.select", &pinned).await)),
        JEV
    );

    harness.edit_config(|config| config["consumers"][CONSUMER]["pin"] = json!({"model":JEV}));
    assert_eq!(route_key(&selected(&route, json!({"iq":100})).await), JEV);
}

#[tokio::test]
async fn mason_select_rejects_v2_decision_type() {
    let harness = rig(
        |catalog| {
            for row in catalog["models"].as_object_mut().unwrap().values_mut() {
                row["model.type"] = json!("decision");
            }
        },
        |_| {},
    );
    let route = harness.bind(reserved("example-consumer"), None).await;
    let (frame, reply) = route
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":50}}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert!(
        reply.to_string().contains("not_chat_model:decision"),
        "{reply}"
    );
}

#[tokio::test]
async fn classifier_pins_choose_only_an_account_and_reports_and_observations_use_existing_ledgers()
{
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let answer = selected(&route, json!({"iq":0})).await;
    assert_eq!(route_key(&answer), FLASH);
    let admission = json!({
        "provider":"cloudflare-workers-ai", "model":"@cf/cloudflare/clef-flash",
        "conversation_key":"classifier-batch", "admission_id":"classifier-admission",
        "decision_id":answer["decision_id"]
    });
    let account = result(route.call("route.account_for", &admission).await);
    assert!(account["account"]["credential_id"]
        .as_str()
        .unwrap()
        .contains("cloudflare-workers-ai"));
    let report = json!({"decision_id":answer["decision_id"], "outcome":"completed",
        "usage":{"run_id":"batch","input_tokens":1000,"output_tokens":0,"cost_usd":0.000038}});
    result(route.call("route.report", &report).await);
    result(route.call("route.report", &report).await);
    let conn = rusqlite::Connection::open(harness.store_path()).unwrap();
    let totals: (i64, i64) = conn
        .query_row(
            "SELECT count(*),sum(input_tokens) FROM model_route_usage",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(totals, (1, 1000));
    let observation = json!({"event_id":"classifier-key-refused", "kind":"credential_refused",
        "admission_id":"classifier-admission", "provider_code":"billing_exhausted"});
    result(route.call("route.account_observe", &observation).await);
    result(route.call("route.account_observe", &json!({"event_id":"classifier-finished", "kind":"run_finished", "admission_id":"classifier-admission"})).await);
    let pin = json!({"provider":"cloudflare-workers-ai", "model":"@cf/cloudflare/clef-flash",
        "conversation_key":"pinned-batch", "admission_id":"pinned-admission"});
    let refused = route.call("route.account_for", &pin).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert!(
        matches!(
            refused.1["code"].as_str(),
            Some("account_pool_exhausted" | "account_unavailable" | "account_walled")
        ),
        "{}",
        refused.1
    );
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), JEV);
    let mut jev = pin;
    jev["provider"] = json!("typesafe");
    jev["model"] = json!("jev-1.13.0");
    jev["admission_id"] = json!("jev-pin");
    let account = result(route.call("route.account_for", &jev).await);
    assert!(account["account"]["credential_id"]
        .as_str()
        .unwrap()
        .contains("typesafe"));
}

#[test]
fn classifier_cache_expires_and_loses_nonce_verified_discovery() {
    let mut credentials = BrocaCredentials::default();
    let mut cache = super::classifier::DescribeCache::default();
    let modules = json!([{"module_id":"broca","nonce_verified":true,"capabilities":{"provides":["classifier/v1"]}}]);
    cache.catalog(&modules, &mut credentials, 1);
    cache.reply("broca", Some(&describe()), &mut credentials, 1);
    assert_eq!(credentials.classifier_models["broca"].len(), 3);
    cache.reply("broca", None, &mut credentials, 1000);
    assert!(credentials.classifier_models.contains_key("broca"));
    cache.expire(&mut credentials, 300_001);
    assert!(!credentials.classifier_models.contains_key("broca"));
    cache.reply("broca", Some(&describe()), &mut credentials, 300_002);
    cache.reply(
        "broca",
        Some(&json!({"result":{"role":"llm-runner/v1"}})),
        &mut credentials,
        300_003,
    );
    assert!(credentials.classifier_models.is_empty());
    cache.reply("broca", Some(&describe()), &mut credentials, 300_004);
    cache.catalog(&json!([]), &mut credentials, 300_003);
    assert!(credentials.classifier_models.is_empty());
}

#[test]
fn selection_requests_and_refusals_match_published_routing_vectors() {
    use cortexkit_role_routing::select::parse_select_request;
    let vectors: Value =
        serde_json::from_str(cortexkit_role_routing::vectors::ROUTE_SELECT_JSON).unwrap();
    for vector in vectors["requests"].as_array().unwrap() {
        assert!(parse_select_request(&vector["params"]).is_ok(), "{vector}");
    }
    for vector in vectors["refused"].as_array().unwrap() {
        let refusal = parse_select_request(&vector["params"]).unwrap_err();
        assert_eq!(refusal.code.as_str(), vector["refusal"]["code"]);
        for (field, value) in vector["refusal"]["detail"].as_object().unwrap() {
            assert_eq!(&refusal.detail[field], value);
        }
    }
    for input in [
        json!({"iq":0,"questions":0}),
        json!({"iq":0,"max_cost_usd":1}),
        json!({"iq":0,"input_tokens":0,"max_cost_usd":1}),
    ] {
        let refusal = parse_select_request(&request(input)).unwrap_err();
        assert_eq!(refusal.code.as_str(), "invalid_requirements");
    }
}

#[tokio::test]
async fn decision_models_marked_as_variants_run_only_when_named() {
    let harness = rig(
        |catalog| {
            decision_grades(catalog);
            // Clef holds the best grade, so it would also set the quality bar.
            for model in [CLEF, FLASH] {
                catalog["models"][model]["model.variant_of"] =
                    json!({"model_id":null, "levels":["spot"], "region":null});
            }
        },
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    for iq in [0, 100] {
        assert_eq!(
            route_key(&selected(&route, json!({"iq":iq})).await),
            JEV,
            "iq={iq}"
        );
    }
    let mut pinned = request(json!({"iq":0}));
    pinned["pin"] = json!(CLEF);
    assert_eq!(
        route_key(&result(route.call("route.select", &pinned).await)),
        CLEF
    );
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["mode"] = json!("ladder");
        config["consumers"][CONSUMER]["ladder"] = json!([CLEF]);
    });
    assert_eq!(route_key(&selected(&route, json!({"iq":0})).await), CLEF);
}

/// On a new computer no settings file names the task, so Model Runner's own
/// declaration must be enough. Where settings name the owner as well, the
/// declaration must not change a pick.
#[tokio::test]
async fn broca_declares_classification_for_computers_without_settings() {
    const SLOT: &[u8] =
        include_bytes!("../../fixtures/broca-consumer-labels-1222/routing-slot.json");
    async fn picks(route: &Route) -> Vec<String> {
        let mut picks = Vec::new();
        for iq in [0, 40, 80] {
            picks.push(route_key(&selected(route, json!({"iq": iq})).await));
        }
        picks
    }
    let harness = rig(decision_grades, |_| {});
    let broca = harness.bind(reserved("broca"), None).await;
    let from_settings = picks(&broca).await;

    harness.edit_config(|config| config["consumers"] = json!({}));
    let (frame, reply) = broca
        .call("route.select", &request(json!({"iq": 40})))
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "unknown_consumer", "{reply}");

    let slot: Value = serde_json::from_slice(SLOT).unwrap();
    super::consumers::replace_catalog(&json!([{
        "module_id": "broca", "nonce_verified": true, "role_declarations": {"routing/v1": slot}
    }]));
    let issues = super::consumers::health()["issues"].clone();
    assert_eq!(issues, json!([]), "{issues}");
    assert_eq!(picks(&broca).await, from_settings);
    let outsider = harness.bind(reserved("other"), None).await;
    let (frame, reply) = outsider
        .call("route.select", &request(json!({"iq": 40})))
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "consumer_not_owned", "{reply}");
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let described = result(operator.call("role.describe", &json!({})).await);
    let row = described["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == CONSUMER)
        .unwrap();
    assert_eq!(row["title"], "Classification");
    assert_eq!(row["description"], "Answers questions about a set of items");

    harness.edit_config(|config| config["consumers"][CONSUMER] = json!({"owner": "broca"}));
    assert_eq!(picks(&broca).await, from_settings);
}

/// Decision models follow the same rule as chat models: one that costs nothing
/// runs by itself only after a person allowed it.
#[tokio::test]
async fn a_free_decision_model_waits_for_a_persons_permission() {
    let harness = rig(
        |catalog| catalog["models"][JEV]["rate.input"] = json!({"state":"stated_zero"}),
        |_| {},
    );
    let route = harness.bind(reserved("broca"), None).await;
    let ask = json!({"iq":0,"input_tokens":1000});
    assert_eq!(route_key(&selected(&route, ask.clone()).await), JEV);

    let provider = JEV.split('/').next().unwrap();
    harness.edit_config(|config| {
        config["providers"][provider] = json!({});
    });
    assert_eq!(route_key(&selected(&route, ask.clone()).await), FLASH);
    let mut pinned = request(ask.clone());
    pinned["pin"] = json!(JEV);
    assert_eq!(
        route_key(&result(route.call("route.select", &pinned).await)),
        JEV
    );
    // An order in the settings names it, too.
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["mode"] = json!("ladder");
        config["consumers"][CONSUMER]["ladder"] = json!([JEV]);
    });
    assert_eq!(route_key(&selected(&route, ask).await), JEV);
}
