//! `route.select` with `pin_fallback` and `prefer`, over the module's frame
//! handler with the conformance kit's consumers and catalog. In that catalog
//! the plain select for [`fixture::SUMMARY`] answers the cheapest model,
//! `example-provider/model-b`, and every model meets the plain demand.

use std::sync::Arc;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};
use super::dispatch_tests::configured;

const MODEL_A: &str = "example-provider/model-a";
const MODEL_B: &str = "example-provider/model-b";
const MODEL_C: &str = "example-subscription/model-c";
const MODEL_D: &str = "example-subscription/model-d";

fn select_body(extra: Value) -> Value {
    let mut body = json!({"consumer": fixture::SUMMARY, "requirements": {"iq": 50}});
    for (key, value) in extra.as_object().unwrap() {
        body[key] = value.clone();
    }
    body
}

fn apply_retirement_catalog(harness: &Harness, version: u64, existence: Option<&str>) {
    let models = existence.map_or_else(
        || json!({}),
        |existence| {
            json!({(MODEL_B): {
                "existence": existence, "capability.tool_call": true,
                "limit.context": 200000, "limit.output": 32000,
                "wire.api": "anthropic.messages",
                "rate.output": {"state":"priced","currency":"USD","units":2,"exponent":0}
            }})
        },
    );
    apply_catalog(harness, version, models);
}

fn apply_catalog(harness: &Harness, version: u64, models: Value) {
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version": version, "resolved_at_ms": version,
            "models": models,
        }))
        .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        Some(&harness.credentials()),
        Some("example-provider"),
    )
    .unwrap();
}

async fn place_override(operator: &Route, key: &str) {
    let (provider, model) = key.split_once('/').unwrap();
    let reply = operator
        .call(
            "route.model_upsert",
            &json!({"providerID":provider,"modelID":model,"elo":1789,"eq":1654,"notes":"operator placement"}),
        )
        .await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
}

async fn head_choices_include(harness: &Arc<Harness>, key: &str) -> bool {
    let runner = fixture::catalog()
        .runners
        .into_iter()
        .find(|runner| runner.starts_sessions && runner.route_keys.iter().any(|route| route == key))
        .expect("a fixture runner hosts the model");
    let (provider, model) = key.split_once('/').unwrap();
    let caller = harness.bind(reserved("occipital"), None).await;
    let reply = caller
        .call(
            "route.head_choices",
            &json!({"runner_module":runner.module}),
        )
        .await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["provider"] == provider && row["model"] == model)
}

#[tokio::test]
async fn catalog_retirement_disables_overridden_route_in_head_choices_selection_and_pins() {
    let (harness, route) = configured().await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    apply_retirement_catalog(&harness, 91, Some("present"));
    place_override(&operator, MODEL_B).await;
    assert!(head_choices_include(&harness, MODEL_B).await);
    assert_eq!(route_key(&answered(&route, json!({})).await), MODEL_B);
    assert_eq!(
        route_key(&answered(&route, json!({"pin":MODEL_B})).await),
        MODEL_B
    );

    apply_retirement_catalog(&harness, 92, Some("absent"));

    let listed = head_choices_include(&harness, MODEL_B).await;
    let auto_pick = route_key(&answered(&route, json!({})).await);
    let pin = route
        .call("route.select", &select_body(json!({"pin":MODEL_B})))
        .await;
    assert!(
        !listed && auto_pick != MODEL_B && pin.0 == FrameType::Error,
        "retired override still offered: picker={listed}, auto pick={auto_pick}, pin={pin:?}"
    );
    assert_eq!(pin.1["code"], "pin_unavailable");
    assert_eq!(
        pin.1["detail"],
        json!({"pin":MODEL_B,"reason":"decommissioned"})
    );
}

#[tokio::test]
async fn announced_model_is_offered_only_when_its_api_opens() {
    let (harness, route) = configured().await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    place_override(&operator, MODEL_B).await;
    let row = |status: Option<&str>| {
        let mut row = json!({
            "existence": "present", "capability.tool_call": true,
            "limit.context": 200000, "limit.output": 32000,
            "rate.output": {"state":"priced","currency":"USD","units":2,"exponent":0}
        });
        if let Some(status) = status {
            row["model.status"] = json!(status);
        }
        row
    };
    let stored = |key: &str| {
        let facts = harness.store().get_facts().unwrap();
        facts
            .into_iter()
            .find(|fact| format!("{}/{}", fact.provider_id, fact.model_id) == key)
    };
    // The second row was never served before, as when a maker announces a model.
    let unseen = "example-provider/model-soon";
    apply_catalog(
        &harness,
        91,
        json!({(MODEL_B): row(Some("announced")), (unseen): row(Some("announced"))}),
    );

    assert!(stored(unseen).is_none());
    assert!(!head_choices_include(&harness, MODEL_B).await);
    assert_ne!(route_key(&answered(&route, json!({})).await), MODEL_B);
    for pin in [MODEL_B, unseen] {
        let refused = route
            .call("route.select", &select_body(json!({"pin":pin})))
            .await;
        assert_eq!(refused.0, FrameType::Error, "{pin}: {}", refused.1);
    }

    // Another status, or none, is an ordinary model.
    for (version, status) in [(92, None), (93, Some("beta"))] {
        apply_catalog(
            &harness,
            version,
            json!({(MODEL_B): row(status), (unseen): row(status)}),
        );
        assert!(stored(unseen).is_some(), "{status:?}");
        assert!(head_choices_include(&harness, MODEL_B).await, "{status:?}");
        assert_eq!(route_key(&answered(&route, json!({})).await), MODEL_B);
    }
}

#[tokio::test]
async fn catalog_does_not_retire_an_override_it_never_served() {
    let (harness, route) = configured().await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    apply_retirement_catalog(&harness, 91, Some("present"));
    place_override(&operator, MODEL_A).await;
    place_override(&operator, MODEL_B).await;
    harness.edit_config(|config| {
        for key in [MODEL_A, MODEL_B] {
            config["models"][key] = json!({"pin_only":false});
        }
    });
    apply_retirement_catalog(&harness, 92, Some("absent"));

    assert!(head_choices_include(&harness, MODEL_A).await);
    let restricted = answered(&route, json!({"available_routes":[MODEL_A, MODEL_B]})).await;
    assert_eq!(route_key(&restricted), MODEL_A);
    assert_eq!(
        route_key(&answered(&route, json!({"pin":MODEL_A})).await),
        MODEL_A
    );
    let presence = harness
        .operator_config()
        .model_config_presence(harness.store(), Some(&harness.credentials()))
        .unwrap();
    assert!(presence.dormant_keys.contains(&MODEL_A.into()));
    assert!(presence.dormant_keys.contains(&MODEL_B.into()));
    assert!(presence.manual_upsert_keys.contains(MODEL_A));
    assert!(!presence.manual_upsert_keys.contains(MODEL_B));
}

#[tokio::test]
async fn catalog_relisting_lifts_retirement_and_preserves_override_scores_and_notes() {
    let (harness, route) = configured().await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    apply_retirement_catalog(&harness, 91, Some("present"));
    place_override(&operator, MODEL_B).await;
    apply_retirement_catalog(&harness, 92, Some("absent"));
    for (version, existence) in [(93, None), (94, Some("unknown"))] {
        apply_retirement_catalog(&harness, version, existence);
        assert!(!head_choices_include(&harness, MODEL_B).await);
        let pin = route
            .call("route.select", &select_body(json!({"pin":MODEL_B})))
            .await;
        assert_eq!(
            pin.1["detail"],
            json!({"pin":MODEL_B,"reason":"decommissioned"})
        );
    }

    apply_retirement_catalog(&harness, 95, Some("present"));

    assert!(head_choices_include(&harness, MODEL_B).await);
    assert_eq!(route_key(&answered(&route, json!({})).await), MODEL_B);
    assert_eq!(
        route_key(&answered(&route, json!({"pin":MODEL_B})).await),
        MODEL_B
    );
    let fact = harness
        .store()
        .get_fact_by_route_key(MODEL_B)
        .unwrap()
        .unwrap();
    assert_eq!((fact.scores.elo, fact.scores.eq), (1789.0, 1654.0));
    assert_eq!(
        fact.score_provenance,
        striatum_core::ScoreProvenance::Override
    );
    assert_eq!(fact.notes.as_deref(), Some("operator placement"));
}

#[tokio::test]
async fn catalog_apply_rebuilds_retirement_after_restore() {
    let (harness, _) = configured().await;
    let restored_credentials = harness.credentials().lock().unwrap().clone();
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    apply_retirement_catalog(&harness, 91, Some("present"));
    place_override(&operator, MODEL_B).await;
    apply_retirement_catalog(&harness, 92, Some("absent"));

    let template = cortexkit_test_support::ScratchDir::new("catalog-retirement-restore");
    for file in ["store.db", "history.db"] {
        rusqlite::Connection::open(harness.store_path().with_file_name(file))
            .unwrap()
            .execute("VACUUM INTO ?1", [template.join(file).to_str().unwrap()])
            .unwrap();
    }
    let config =
        serde_json::from_slice(&std::fs::read(harness.config_path_for_test()).unwrap()).unwrap();
    drop(operator);
    drop(harness);
    let restored = Harness::from_template("catalog-retirement", &template.join("store.db"));
    restored.edit_config(|out| *out = config);
    restored.set_credentials(restored_credentials);
    assert_eq!(
        restored
            .store()
            .get_fact_by_route_key(MODEL_B)
            .unwrap()
            .unwrap()
            .score_provenance,
        striatum_core::ScoreProvenance::Override
    );

    apply_retirement_catalog(&restored, 92, Some("absent"));

    assert!(!head_choices_include(&restored, MODEL_B).await);
    let route = restored.bind(reserved(fixture::CONSUMER), None).await;
    let pin = route
        .call("route.select", &select_body(json!({"pin":MODEL_B})))
        .await;
    assert_eq!(pin.0, FrameType::Error, "{pin:?}");
    assert_eq!(pin.1["code"], "pin_unavailable");
    assert_eq!(
        pin.1["detail"],
        json!({"pin":MODEL_B,"reason":"decommissioned"})
    );
}

#[tokio::test]
async fn decommissioned_pin_uses_contract_refusal_even_when_policy_would_admit_it() {
    let (harness, route) = configured().await;
    let snapshot = crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&json!({
        "catalog_version":91,"resolved_at_ms":123,"models":{
            (MODEL_B):{"existence":"present","quality.decommissioned":true,"capability.tool_call":true}
        }
    })).unwrap()).unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        &harness.store(),
        &snapshot,
        None,
        Some("example-provider"),
    )
    .unwrap();
    let refused = route
        .call("route.select", &select_body(json!({"pin":MODEL_B})))
        .await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["code"], "pin_unavailable");
    assert_eq!(
        refused.1["detail"],
        json!({"pin":MODEL_B,"reason":"decommissioned"})
    );
    let parsed: cortexkit_role_routing::errors::Refusal =
        serde_json::from_value(refused.1).unwrap();
    assert_eq!(parsed.wait_until_ms(), None);
}

async fn answered(route: &Route, extra: Value) -> Value {
    let reply = route.call("route.select", &select_body(extra)).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn route_key(answer: &Value) -> String {
    format!(
        "{}/{}",
        answer["route"]["provider"].as_str().unwrap(),
        answer["route"]["model"].as_str().unwrap()
    )
}

#[tokio::test]
async fn pin_prefers_an_exact_colon_model_id_to_a_variant_of_a_decommissioned_model() {
    const PLAIN: &str = "ollama-cloud/deepseek-v4.1-flash";
    const COLON: &str = "ollama-cloud/deepseek-v4.1-flash:1017";
    let (harness, route) = configured().await;
    let mut catalog = fixture::catalog();
    let template = catalog
        .models
        .iter()
        .find(|m| m.route_key() == MODEL_A)
        .unwrap()
        .clone();
    for key in [PLAIN, COLON] {
        let mut model = template.clone();
        let (provider, id) = key.split_once('/').unwrap();
        model.provider = provider.into();
        model.model = id.into();
        catalog.models.push(model);
    }
    for runner in &mut catalog.runners {
        if runner.route_keys.iter().any(|key| key == MODEL_A) {
            runner.route_keys.extend([PLAIN.into(), COLON.into()]);
        }
    }
    super::conformance_tests::install_catalog(&harness, &catalog);
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version":91, "resolved_at_ms":123, "models": {
                (PLAIN): {"existence":"present", "quality.decommissioned":true, "capability.tool_call":true}
            }
        }))
        .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        &harness.store(),
        &snapshot,
        None,
        Some("ollama-cloud"),
    )
    .unwrap();
    harness.attach_reasoning_catalog(striatum_store::ReasoningCatalog {
        models: [COLON, MODEL_A]
            .into_iter()
            .map(|key| {
                (
                    key.into(),
                    striatum_store::PublishedEfforts::Published(vec!["high".into()]),
                )
            })
            .collect(),
    });

    for (pin, model, variant) in [
        (COLON.to_owned(), COLON, Value::Null),
        (format!("{COLON}:high"), COLON, json!("high")),
        (format!("{MODEL_A}:high"), MODEL_A, json!("high")),
    ] {
        let pinned = answered(&route, json!({"pin": pin})).await;
        assert_eq!(pinned["pin_outcome"], "pinned", "{pin}: {pinned}");
        assert_eq!(route_key(&pinned), model, "{pin}: {pinned}");
        assert_eq!(pinned["route"]["variant"], variant, "{pin}: {pinned}");
    }

    let refused = route
        .call("route.select", &select_body(json!({"pin": PLAIN})))
        .await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["code"], "pin_unavailable");
    assert_eq!(
        refused.1["detail"],
        json!({"pin": PLAIN, "reason": "decommissioned"})
    );

    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1, "by":"iq", "extra":0, "floor":0});
    });
    let exclude: Vec<_> = catalog
        .models
        .iter()
        .filter(|model| model.provider != "ollama-cloud")
        .map(|model| model.route_key())
        .collect();
    let panel = route
        .call(
            "route.select_panel",
            &json!({"class":"audit", "consumer":fixture::SUMMARY, "exclude":exclude}),
        )
        .await;
    assert_eq!(panel.0, FrameType::Response, "{panel:?}");
    let seats = panel.1["result"]["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{panel:?}");
    assert_eq!(route_key(&seats[0]["answer"]), COLON, "{panel:?}");
}

#[tokio::test]
async fn an_unservable_pin_falls_back_only_when_asked_and_says_why() {
    let (_harness, route) = configured().await;
    let plain = answered(&route, json!({})).await;
    assert_eq!(route_key(&plain), MODEL_B, "{plain}");
    assert!(plain.get("pin_outcome").is_none(), "{plain}");

    let missing = "example-provider/model-z";
    let refused = route
        .call("route.select", &select_body(json!({"pin": missing})))
        .await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "pin_unavailable", "{}", refused.1);

    let fell_back = answered(&route, json!({"pin": missing, "pin_fallback": "route"})).await;
    assert_eq!(fell_back["pin_outcome"], "fell_back", "{fell_back}");
    assert_eq!(
        fell_back["detail"],
        json!({"pin_reason": "unknown_model"}),
        "the reason is given even when detail was not asked for: {fell_back}"
    );
    assert_eq!(route_key(&fell_back), route_key(&plain), "{fell_back}");

    let asked = answered(
        &route,
        json!({"pin": missing, "pin_fallback": "route", "detail": true}),
    )
    .await;
    assert_eq!(asked["detail"]["pin_reason"], "unknown_model", "{asked}");
    assert!(asked["detail"]["basis"].is_string(), "{asked}");
}

#[tokio::test]
async fn a_served_pin_is_labelled_pinned_with_or_without_fallback() {
    let (_harness, route) = configured().await;
    for extra in [
        json!({"pin": MODEL_A}),
        json!({"pin": MODEL_A, "pin_fallback": "route"}),
    ] {
        let pinned = answered(&route, extra.clone()).await;
        assert_eq!(route_key(&pinned), MODEL_A, "{extra}: {pinned}");
        assert_eq!(pinned["pin_outcome"], "pinned", "{extra}: {pinned}");
        assert!(pinned.get("detail").is_none(), "{extra}: {pinned}");
    }
}

#[tokio::test]
async fn an_excluded_pin_falls_back_to_a_route_the_request_allows() {
    let (_harness, route) = configured().await;
    let fell_back = answered(
        &route,
        json!({"pin": MODEL_A, "pin_fallback": "route", "exclude": [MODEL_A, MODEL_B]}),
    )
    .await;
    assert_eq!(fell_back["pin_outcome"], "fell_back", "{fell_back}");
    assert_eq!(fell_back["detail"]["pin_reason"], "excluded", "{fell_back}");
    let answered_key = route_key(&fell_back);
    assert!(
        answered_key != MODEL_A && answered_key != MODEL_B,
        "a fallback still honours the request's exclusions: {fell_back}"
    );
}

/// `exclude_providers` keeps every route of a listed provider out of the
/// answer: the plain answer's provider is passed over for another provider,
/// a pin on it is refused as excluded, and listing every provider leaves no
/// route.
#[tokio::test]
async fn an_excluded_provider_is_never_answered_or_pinned() {
    let (_harness, route) = configured().await;
    let other = answered(&route, json!({"exclude_providers": ["example-provider"]})).await;
    assert_eq!(
        other["route"]["provider"], "example-subscription",
        "{other}"
    );

    let pinned = route
        .call(
            "route.select",
            &select_body(json!({"pin": MODEL_A, "exclude_providers": ["example-provider"]})),
        )
        .await;
    assert_eq!(pinned.0, FrameType::Error, "{}", pinned.1);
    assert_eq!(pinned.1["code"], "pin_unavailable", "{}", pinned.1);
    assert_eq!(pinned.1["detail"]["reason"], "excluded", "{}", pinned.1);

    let none = route
        .call(
            "route.select",
            &select_body(
                json!({"exclude_providers": ["example-provider", "example-subscription"]}),
            ),
        )
        .await;
    assert_eq!(none.0, FrameType::Error, "{}", none.1);
    assert_eq!(none.1["code"], "no_route", "{}", none.1);
}

#[tokio::test]
async fn prefer_answers_the_first_listed_adequate_route_in_list_order() {
    let (_harness, route) = configured().await;
    for (prefer, expected) in [
        (json!([MODEL_D, MODEL_C]), MODEL_D),
        (json!([MODEL_C, MODEL_D]), MODEL_C),
        (json!(["example-provider/model-z", MODEL_A]), MODEL_A),
    ] {
        let preferred = answered(&route, json!({"prefer": prefer, "detail": true})).await;
        assert_eq!(route_key(&preferred), expected, "{prefer}: {preferred}");
        assert_eq!(
            preferred["detail"]["basis"], "the request's preference among adequate routes",
            "{preferred}"
        );
    }
}

#[tokio::test]
async fn prefer_never_admits_a_route_the_request_would_not_get() {
    let (_harness, route) = configured().await;
    // Only model-c (64k output) meets a 40k output floor; model-a has 32k.
    let floor = json!({"iq": 50, "context_window": 150_000, "max_output_tokens": 40_000});
    let preferred = answered(&route, json!({"requirements": floor, "prefer": [MODEL_A]})).await;
    assert_eq!(route_key(&preferred), MODEL_C, "{preferred}");

    let excluded = answered(
        &route,
        json!({"prefer": [MODEL_D, MODEL_A], "exclude": [MODEL_D]}),
    )
    .await;
    assert_eq!(
        route_key(&excluded),
        MODEL_A,
        "an excluded listed route is skipped, the next listed one answered: {excluded}"
    );
}

#[tokio::test]
async fn a_pin_decides_before_prefer() {
    let (_harness, route) = configured().await;
    let pinned = answered(&route, json!({"pin": MODEL_A, "prefer": [MODEL_C]})).await;
    assert_eq!(route_key(&pinned), MODEL_A, "{pinned}");
    assert_eq!(pinned["pin_outcome"], "pinned", "{pinned}");
}

#[tokio::test]
async fn slot_pin_answers_pinned_unknown_slot_and_unavailable_fallback() {
    let (harness, route) = configured().await;
    harness.edit_config(|config| {
        config["consumers"]["spec_designer"]["pin"] = json!({"model":MODEL_A,"variant":"high"});
    });
    for fallback in [None, Some("route")] {
        let mut extra = json!({"pin_slot":"spec_designer"});
        if let Some(fallback) = fallback {
            extra["pin_fallback"] = json!(fallback);
        }
        let answer = answered(&route, extra).await;
        assert_eq!(answer["pin_outcome"], "pinned");
        assert_eq!(route_key(&answer), MODEL_A);
        assert_eq!(answer["route"]["variant"], "high");
    }
    let unknown = route
        .call("route.select", &select_body(json!({"pin_slot":"unset"})))
        .await;
    assert_eq!(unknown.1["code"], "pin_unavailable");
    assert_eq!(unknown.1["detail"]["pin"], "unset");
    assert_eq!(unknown.1["detail"]["reason"], "unknown_slot");
    let fallback = answered(&route, json!({"pin_slot":"unset","pin_fallback":"route"})).await;
    assert_eq!(fallback["pin_outcome"], "fell_back");
    assert_eq!(fallback["detail"]["pin_reason"], "unknown_slot");
    harness.edit_config(|config| {
        config["consumers"]["spec_designer"]["pin"] = json!({"model":"example-provider/missing"});
    });
    let fallback = answered(
        &route,
        json!({"pin_slot":"spec_designer","pin_fallback":"route"}),
    )
    .await;
    assert_eq!(fallback["pin_outcome"], "fell_back");
    assert_eq!(fallback["detail"]["pin_reason"], "unknown_model");
    let unavailable = route
        .call(
            "route.select",
            &select_body(json!({"pin_slot":"spec_designer"})),
        )
        .await;
    assert_eq!(unavailable.1["detail"]["pin"], "spec_designer");
}

#[tokio::test]
async fn available_routes_restricts_automatic_pinned_and_preferred_selection() {
    let (_harness, route) = configured().await;
    let answer = answered(
        &route,
        json!({"available_routes":[MODEL_A],"prefer":[MODEL_B]}),
    )
    .await;
    assert_eq!(route_key(&answer), MODEL_A);
    let request = select_body(json!({"pin":MODEL_B,"available_routes":[MODEL_A]}));
    let refused = route.call("route.select", &request).await;
    assert_eq!(refused.0, FrameType::Error);
    let answer = answered(
        &route,
        json!({"pin":MODEL_B,"pin_fallback":"route","available_routes":[MODEL_A]}),
    )
    .await;
    assert_eq!(route_key(&answer), MODEL_A);
    assert_eq!(answer["pin_outcome"], "fell_back");
    let empty = route
        .call("route.select", &select_body(json!({"available_routes":[]})))
        .await;
    assert_eq!(empty.1["detail"]["field"], "available_routes");
}

#[tokio::test]
async fn prompt_cache_preference_reaches_the_adequate_scorer_only() {
    let (harness, route) = configured().await;
    harness.edit_config(|config| {
        config["providers"]["example-provider"]["prompt_cache"] = json!(false);
    });
    assert_eq!(
        route_key(&answered(&route, json!({"prefer_prompt_cache":false})).await),
        MODEL_B
    );
    let cached = answered(&route, json!({"prefer_prompt_cache":true})).await;
    assert_eq!(cached["route"]["provider"], "example-subscription");
    let excluded = answered(
        &route,
        json!({"prefer_prompt_cache":true,"exclude_providers":["example-subscription"]}),
    )
    .await;
    assert_eq!(excluded["route"]["provider"], "example-provider");
}

#[tokio::test]
async fn settings_results_are_answered_and_pass_the_contract_answer_check() {
    use crate::managed_settings::test_daemon::ID;
    use cortexkit_role_routing::select::{
        check_answer, parse_select_request_serving, SelectAnswer,
    };
    for status in ["applied", "none", "unresolved"] {
        let (harness, route) = configured().await;
        let daemon = harness.project_daemon().await;
        match status {
            "applied" => daemon.set(ID, json!({})),
            "none" => daemon.no_overrides(ID),
            _ => daemon.refuse(ID),
        }
        let request = select_body(json!({"settings":{"project_id":ID}}));
        let result = route.call("route.select", &request).await;
        assert_eq!(result.0, FrameType::Response, "{}", result.1);
        assert_eq!(result.1["result"]["project_settings"], status);
        let parsed = parse_select_request_serving(&request, super::describe::CAPABILITIES).unwrap();
        let answer: SelectAnswer = serde_json::from_value(result.1["result"].clone()).unwrap();
        check_answer(&parsed, &answer).unwrap();
        let persisted = harness
            .store()
            .v1_selection_json(&answer.decision_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&persisted).unwrap()["project_settings"],
            status
        );
    }
}

#[tokio::test]
async fn empty_settings_is_global_only_and_a_mismatched_stamp_is_named() {
    use super::conformance_tests::reserved;
    let (harness, _route) = configured().await;
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["projects"]["project-a"] = json!({"pin":MODEL_A});
    });
    let route = harness
        .bind(reserved(fixture::CONSUMER), Some("project-a"))
        .await;
    let answer = answered(&route, json!({"settings":{}})).await;
    assert_eq!(route_key(&answer), MODEL_B);
    assert!(answer.get("project_settings").is_none());
    let refused = route
        .call(
            "route.select",
            &select_body(json!({"settings":{"project_id":"project-b"}})),
        )
        .await;
    assert_eq!(refused.1["code"], "invalid_request");
    assert_eq!(refused.1["detail"]["field"], "settings.project_id");
}
