//! `automatic_for` lets named consumers choose a pin-only route automatically
//! while every other consumer, known or not, still has to name it.

use super::*;
use serde_json::{json, Value};
use striatum_core::billing::BillingPlane;
use striatum_core::provider_model_spec::{ExclusionPolicy, ExclusionSpecs};

const ROUTE: &str = "paid/model";

fn config(value: Value) -> LiveConfig {
    LiveConfig::new(parse_config(&value.to_string()).unwrap(), None)
}

fn rules(provider: Value, model: Value) -> LiveConfig {
    config(json!({"providers": {"paid": provider}, "models": {ROUTE: model}}))
}

fn automatic(config: &LiveConfig, consumer: &str) -> bool {
    config.route_allowed(consumer, ROUTE, false)
}

#[test]
fn the_built_in_rule_for_paid_keys_is_lifted_only_for_the_named_consumers() {
    let paid = BillingPlane {
        provider_id: "paid".into(),
        auth_method: "apikey".into(),
        kind: "api".into(),
        selection_reason: "test".into(),
        rates: Default::default(),
    };
    for (provider, model) in [
        (json!({"automatic_for": ["mason"]}), json!({})),
        (json!({}), json!({"automatic_for": ["mason"]})),
    ] {
        let config = rules(provider, model);
        let allowed = |consumer, pinned| {
            config.route_allowed_on_plane(consumer, ROUTE, pinned, Some(&paid), false)
        };
        for consumer in ["mason", "mason.review"] {
            assert!(allowed(consumer, false), "{consumer}");
            assert!(config.route_allowed_with_default(
                consumer,
                ROUTE,
                false,
                RouteCost::PayPerUse
            ));
        }
        // Names match whole dotted segments, and a consumer added later is not
        // in anybody's list.
        for consumer in ["masonry", "installed-later", "head"] {
            assert!(!allowed(consumer, false), "{consumer}");
            assert!(!config.route_allowed_with_default(
                consumer,
                ROUTE,
                false,
                RouteCost::PayPerUse
            ));
            assert!(allowed(consumer, true), "{consumer} may still name it");
            assert_eq!(
                config.exclusion_setting(consumer, ROUTE, Some(&paid), false),
                Some("built_in".into())
            );
        }
    }
}

#[test]
fn a_list_lifts_pin_only_from_its_own_level_or_a_broader_one() {
    let pin = json!({"pin_only": true});
    let list = json!({"automatic_for": ["mason"]});
    let both = json!({"pin_only": true, "automatic_for": ["mason"]});
    for (provider, model, lifted, blocking) in [
        (&both, &json!({}), true, "/providers/paid/pin_only"),
        (&pin, &list, true, "/providers/paid/pin_only"),
        (&json!({}), &both, true, "/models/paid~1model/pin_only"),
        (&list, &pin, false, "/models/paid~1model/pin_only"),
        // The model's rule replaces the provider's, and so does its list.
        (&both, &pin, false, "/models/paid~1model/pin_only"),
        (
            &both,
            &json!({"automatic_for": []}),
            false,
            "/providers/paid/pin_only",
        ),
    ] {
        let config = rules(provider.clone(), model.clone());
        let case = format!("provider {provider}, model {model}");
        assert_eq!(automatic(&config, "mason"), lifted, "{case}");
        assert_eq!(automatic(&config, "mason.review"), lifted, "{case}");
        assert!(!automatic(&config, "installed-later"), "{case}");
        let (_, setting) = config
            .route_policy_refusal_with_pin_and_setting("installed-later", ROUTE, false)
            .unwrap();
        assert_eq!(setting, blocking, "{case}");
    }
    // A model that is not pin-only needs no list, whatever the provider says.
    let open = rules(both, json!({"pin_only": false}));
    assert!(automatic(&open, "installed-later"));
}

#[test]
fn no_other_restriction_is_lifted() {
    for restriction in [
        json!({"not_for": ["mason"]}),
        json!({"only_for": ["other"]}),
        json!({"models": ["different"]}),
    ] {
        let mut provider = json!({"pin_only": true, "automatic_for": ["mason"]});
        provider
            .as_object_mut()
            .unwrap()
            .extend(restriction.as_object().unwrap().clone());
        let config = rules(provider, json!({}));
        for pinned in [false, true] {
            assert!(
                !config.route_allowed("mason", ROUTE, pinned),
                "{restriction}"
            );
        }
    }
    // Named in both lists: a pin is needed, and the refusal says which list.
    let config = rules(
        json!({"pin_only": true, "automatic_for": ["mason"], "pin_only_for": ["mason.review"]}),
        json!({}),
    );
    assert!(automatic(&config, "mason"));
    assert!(!automatic(&config, "mason.review"));
    assert!(config.route_allowed("mason.review", ROUTE, true));
    assert_eq!(
        config
            .route_policy_refusal_with_pin_and_setting("mason.review", ROUTE, false)
            .unwrap()
            .1,
        "/providers/paid/pin_only_for"
    );
}

#[test]
fn media_reads_only_the_model_level_for_both_fields() {
    let list = json!({"automatic_for": ["mason"]});
    let provider_list = rules(list.clone(), json!({"pin_only": true}));
    assert!(!provider_list.media_route_allowed("mason", ROUTE, false));
    let model_list = rules(
        json!({"pin_only": true}),
        json!({"pin_only": true, "automatic_for": ["mason"]}),
    );
    assert!(model_list.media_route_allowed("mason", ROUTE, false));
    assert!(!model_list.media_route_allowed("installed-later", ROUTE, false));
}

/// The shared list has no consumer, so it keeps the route pin-only. The list
/// built for one consumer must exclude exactly what the route rule excludes.
#[test]
fn the_consumer_list_agrees_with_the_route_rule_and_the_shared_list_stays_strict() {
    let config = config(json!({
        "providers": {
            "a": {"pin_only": true, "automatic_for": ["mason"]},
            "b": {"pin_only": true},
            "c": {"automatic_for": ["mason"]},
            "d": {"pin_only": false}
        },
        "models": {
            "a/pinned": {"pin_only": true},
            "a/pinned/high": {"automatic_for": ["mason.review"]},
            "a/none": {"automatic_for": []},
            "b/open": {"automatic_for": ["mason", "head"]},
            "b/open/low": {"pin_only": true},
            "c/pinned": {"pin_only": true},
            "d/pinned": {"pin_only": true, "automatic_for": ["head"]}
        }
    }));
    let shared = [
        "-d",
        "a",
        "b",
        "a/pinned",
        "c/pinned",
        "d/pinned",
        "b/open/low",
    ];
    assert_eq!(config.exclude_groups().all, shared);
    assert_eq!(config.operator_policy_ref().exclude, shared);
    let mut lifted = 0;
    for consumer in ["mason", "mason.review", "head", "installed-later"] {
        let policy = config.routing_policy_for(consumer);
        let specs = ExclusionSpecs::parse(ExclusionPolicy {
            operator: &policy.input.exclude,
            computed_operator: &[],
            caller: &[],
        });
        for route in [
            "a/other",
            "a/pinned",
            "a/pinned/high",
            "a/pinned/low",
            "a/none",
            "b/other",
            "b/open",
            "b/open/high",
            "b/open/low",
            "c/other",
            "c/pinned",
            "d/other",
            "d/pinned",
            "e/other",
        ] {
            assert_eq!(
                specs.operator_excludes(route),
                !config.route_allowed(consumer, route, false),
                "{consumer} {route}: {:?}",
                policy.input.exclude
            );
            lifted += usize::from(!specs.operator_excludes(route));
        }
        assert_eq!(
            policy.input.subscription,
            config.operator_policy_ref().subscription
        );
    }
    assert!(lifted > 20, "the fixture must lift routes: {lifted}");
    // Without the setting every consumer keeps the one shared policy.
    let plain = rules(json!({"pin_only": true}), json!({}));
    assert!(std::ptr::eq(
        &*plain.routing_policy_for("mason"),
        plain.compiled_routing_policy()
    ));
}

#[test]
fn a_policy_patch_replaces_the_list_for_one_evaluation() {
    let original = rules(json!({"pin_only": true}), json!({}));
    let patched = original
        .with_model_policy_patch(
            &serde_json::from_value(json!({ROUTE: {"automatic_for": ["mason"]}})).unwrap(),
        )
        .unwrap();
    assert!(automatic(&patched, "mason"));
    assert_eq!(
        patched.routing_policy_for("mason").input.exclude,
        ["paid", "-paid/model"]
    );
    assert!(!automatic(&patched, "installed-later"));
    assert!(!automatic(&original, "mason"));
}

#[test]
fn both_settings_are_validated_and_belong_to_the_user_layer() {
    for name in ["", "mason.", "two words"] {
        for value in [
            json!({"providers": {"paid": {"automatic_for": [name]}}}),
            json!({"models": {ROUTE: {"automatic_for": [name]}}}),
        ] {
            let error = parse_config(&value.to_string()).unwrap_err();
            assert!(error.contains("invalid consumer pattern"), "{error}");
        }
    }
    for value in ["0", "-1", "1e999", "\"2000\""] {
        assert!(
            validate_document(&format!(r#"{{"quality_at_100":{value}}}"#)).is_err(),
            "{value}"
        );
    }
    validate_document(r#"{"quality_at_100":2189}"#).unwrap();
    let schema: Value = serde_json::from_str(&routing_config_schema()).unwrap();
    let quality = &schema["properties"]["quality_at_100"];
    assert_eq!(quality["x-ck-level"], "advanced");
    assert_eq!(quality["x-ck-fleet"], true);
    for node in [
        quality,
        &schema["$defs"]["ProviderPolicy"]["properties"]["automatic_for"],
        &schema["$defs"]["ModelFactOverride"]["properties"]["automatic_for"],
    ] {
        assert_eq!(node["x-ck-layers"], json!(["user"]), "{node}");
        assert!(node["title"].is_string(), "{node}");
    }
}
