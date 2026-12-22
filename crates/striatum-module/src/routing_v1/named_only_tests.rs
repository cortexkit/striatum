//! Models the catalog marks with `model.variant_of` run only when named. These
//! tests import the catalog's own sample replies and use the real handlers.

use std::sync::Arc;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::{model_router::NAMED_ONLY_DETAIL, RouteStateStore};
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, upgrade_harness, Harness, Route};
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    fireworks_service_levels_tests::{every_row, BASE, PROVIDER, SPOT, VARIANTS},
    CatalogSnapshot,
};

const RUNNER: &str = "chat-runner";
pub(super) const CONSUMER: &str = "prefrontal.mason";

pub(super) fn key(model: &str) -> String {
    format!("{PROVIDER}/{model}")
}

fn import(harness: &Harness, snapshot: Arc<CatalogSnapshot>) {
    apply_mapped_catalog(harness.store(), &snapshot, None, Some(PROVIDER)).unwrap();
    harness.credentials().lock().unwrap().catalog_snapshot = Some(snapshot);
}

/// The five sample rows, restarted once. Each variant outscores the base so
/// far that the base fails the quality bar if a variant takes part in it.
pub(super) fn harness() -> Arc<Harness> {
    let harness = Harness::new("named-only");
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":RUNNER}]);
        config["consumers"][CONSUMER] = json!({"owner":"example-consumer"});
    });
    let mut facts = vec![
        crate::tests::fact(PROVIDER, BASE),
        crate::tests::fact(PROVIDER, SPOT),
    ];
    facts.extend(VARIANTS.map(|model| crate::tests::fact(PROVIDER, model)));
    for fact in &mut facts {
        let elo = if fact.model_id == BASE {
            1500.0
        } else {
            4000.0
        };
        (fact.scores.elo, fact.scores.eq) = (elo, elo);
    }
    harness.install_facts(&facts);
    import(&harness, every_row(|_| {}));
    let harness = upgrade_harness(harness);
    // No setting may lift the mark, on the provider or on the model itself.
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["pin_only"] = json!(false);
        for model in VARIANTS {
            config["models"][key(model)] = json!({"pin_only":false});
        }
    });
    harness
}

fn request() -> Value {
    json!({"consumer":CONSUMER, "requirements":{"iq":100}})
}

fn with(member: &str, value: Value) -> Value {
    let mut request = request();
    request[member] = value;
    request
}

async fn answer(route: &Route, method: &str, params: &Value) -> Value {
    let (ty, reply) = route.call(method, params).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

async fn picked(route: &Route, params: &Value) -> String {
    answer(route, "route.select", params).await["route"]["model"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn named_only_marks_survive_a_restart_and_clear_with_the_catalog_fact() {
    let harness = harness();
    let marks = |harness: &Harness| {
        let facts = harness.store().get_facts().unwrap();
        [BASE, SPOT, VARIANTS[0], VARIANTS[1], VARIANTS[2]].map(|model| {
            let fact = facts.iter().find(|fact| fact.model_id == model).unwrap();
            (fact.named_only, fact.mode_of.is_some())
        })
    };
    let marked = (true, false);
    assert_eq!(
        marks(&harness),
        [(false, false), (false, true), marked, marked, marked]
    );
    let route = harness.bind(reserved("example-consumer"), None).await;
    assert_eq!(picked(&route, &request()).await, BASE);

    import(
        &harness,
        every_row(|row| {
            row.as_object_mut().unwrap().remove("model.variant_of");
        }),
    );
    let plain = (false, false);
    assert_eq!(marks(&harness), [plain, (false, true), plain, plain, plain]);
    let model = picked(&route, &request()).await;
    assert!(VARIANTS.contains(&model.as_str()), "{model}");
}

#[tokio::test]
async fn named_only_models_never_win_an_automatic_choice() {
    let harness = harness();
    let route = harness.bind(reserved("example-consumer"), None).await;
    assert_eq!(picked(&route, &request()).await, BASE);
    assert_eq!(
        picked(&route, &with("prefer", json!(VARIANTS.map(key)))).await,
        BASE
    );
    let mut fallback = with("pin", json!(key("not-in-the-catalog")));
    fallback["pin_fallback"] = json!("route");
    assert_eq!(picked(&route, &fallback).await, BASE);

    // A pinned conversation doesn't turn later automatic choices into pins.
    let mut pinned = with("affinity", json!("conversation"));
    pinned["pin"] = json!(key(VARIANTS[1]));
    assert_eq!(picked(&route, &pinned).await, VARIANTS[1]);
    assert_eq!(
        picked(&route, &with("affinity", json!("conversation"))).await,
        BASE
    );

    let (ty, refusal) = route
        .call("route.select", &with("exclude", json!([key(BASE)])))
        .await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "no_route", "{refusal}");
    for model in VARIANTS {
        let rejected = refusal["detail"]["rejected"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["routeKey"] == key(model))
            .unwrap_or_else(|| panic!("{model}: {refusal}"));
        assert_eq!(rejected["reason"], "excluded_by_operator");
        assert_eq!(rejected["detail"], NAMED_ONLY_DETAIL);
    }

    let mut routes = VARIANTS.map(key).to_vec();
    routes.push(key(BASE));
    let panel = answer(
        &route,
        "route.select_panel",
        &json!({"consumer":CONSUMER, "class":"audit", "available_routes":routes}),
    )
    .await;
    let seats = panel["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{panel}");
    assert_eq!(seats[0]["answer"]["route"]["model"], BASE, "{panel}");
}

#[tokio::test]
async fn named_only_what_if_gives_the_catalog_reason_without_a_setting() {
    let harness = harness();
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let sweep = json!({"consumer":CONSUMER, "iqs":[100]});
    let excluded = |row: &Value, model: &str| {
        row["excluded"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["route"] == key(model))
            .unwrap_or_else(|| panic!("{model}: {row}"))
            .clone()
    };
    // `pin_only: true` can't be the cause either: clearing it changes nothing.
    for pin_only in [false, true] {
        harness.edit_config(|config| {
            config["models"][key(VARIANTS[0])]["pin_only"] = json!(pin_only);
        });
        let answer = answer(&operator, "route.what_if", &sweep).await;
        let row = &answer["results"][0];
        assert_eq!(row["pick"]["route"], key(BASE), "{row}");
        assert_eq!(row["top_routable"]["elo"], 1500.0, "{row}");
        for model in VARIANTS {
            assert_eq!(
                excluded(row, model),
                json!({"route":key(model), "reason":NAMED_ONLY_DETAIL})
            );
        }
    }
    // A rule that also refuses pins is the cause worth naming.
    harness.edit_config(|config| {
        config["models"][key(VARIANTS[0])]["not_for"] = json!([CONSUMER]);
    });
    let answer = answer(&operator, "route.what_if", &sweep).await;
    let entry = excluded(&answer["results"][0], VARIANTS[0]);
    assert!(
        entry["setting"].as_str().unwrap().ends_with("/not_for"),
        "{entry}"
    );
}

#[tokio::test]
async fn named_only_models_run_for_a_pin_or_the_settings_ladder_that_names_them() {
    let harness = harness();
    let route = harness.bind(reserved("example-consumer"), None).await;
    for model in VARIANTS {
        assert_eq!(picked(&route, &with("pin", json!(key(model)))).await, model);
    }
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["mode"] = json!("ladder");
        config["consumers"][CONSUMER]["ladder"] = json!([key(VARIANTS[2]), key(BASE)]);
    });
    assert_eq!(picked(&route, &request()).await, VARIANTS[2]);
    // The base is judged on its own, not against a variant the ladder omits.
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["ladder"] = json!([key(BASE)]);
    });
    assert_eq!(picked(&route, &request()).await, BASE);
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] =
            json!({"owner":"example-consumer", "pin":{"model":key(VARIANTS[0])}});
    });
    assert_eq!(picked(&route, &request()).await, VARIANTS[0]);
}

#[tokio::test]
async fn named_only_models_are_skipped_in_a_ladder_a_module_declares() {
    super::describe::with_candidate_capabilities(&["consumer_declarations"], async {
        let harness = harness();
        super::consumers::replace_catalog(&json!([{
            "module_id":"magic-context", "nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":[
                {"name":"magic-context.summary", "iq":0,
                 "ladder":[key(VARIANTS[0]), key(BASE)]}
            ]}}
        }]));
        let owner = harness.bind(reserved("magic-context"), None).await;
        let request = json!({"consumer":"magic-context.summary", "requirements":{}});
        assert_eq!(picked(&owner, &request).await, BASE);
        harness.edit_config(|config| {
            config["consumers"]["magic-context.summary"] = json!({
                "owner":"magic-context", "mode":"ladder", "ladder":[key(VARIANTS[0])]
            });
        });
        assert_eq!(picked(&owner, &request).await, VARIANTS[0]);
    })
    .await;
}

#[tokio::test]
async fn named_only_models_stay_in_the_picker_as_their_own_entries() {
    let harness = harness();
    let route = harness
        .bind(
            reserved(fixture::CONSUMER.trim_start_matches("reserved:")),
            None,
        )
        .await;
    let choices = answer(
        &route,
        "route.head_choices",
        &json!({"runner_module":RUNNER}),
    )
    .await;
    let mut listed: Vec<_> = choices["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["model"].as_str().unwrap(),
                row["pin_only"].as_bool().unwrap(),
            )
        })
        .collect();
    listed.sort_unstable();
    let mut expected = vec![(BASE, false)];
    expected.extend(VARIANTS.map(|model| (model, true)));
    expected.sort_unstable();
    assert_eq!(listed, expected, "{choices}");

    let route = harness.bind(reserved("example-consumer"), None).await;
    let models = answer(
        &route,
        "route.consumer_models",
        &json!({"consumer":CONSUMER}),
    )
    .await;
    for (model, excluded) in expected {
        let row = models["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["model"] == model)
            .unwrap_or_else(|| panic!("{model}: {models}"));
        assert_eq!(row["excluded"], excluded, "{row}");
    }
}
