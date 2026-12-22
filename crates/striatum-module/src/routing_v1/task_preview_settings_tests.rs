//! The task preview under the settings and catalog marks that change who may be
//! picked: `quality_at_100`, `automatic_for`, and models that run only when
//! named. Each sweep below compares every row of `route.what_if` with it.

use std::collections::BTreeMap;
use std::sync::Arc;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::conformance_tests::Harness;
use super::dispatch_tests::configured;
use super::named_only_tests::{self as variants, CONSUMER};
use super::task_preview::{Candidate, DemandPoint, Readiness, RefusedBy, TaskPreview};
use super::task_preview_tests::{agree_over_grid, distinct};
use crate::fusiform_catalog::fireworks_service_levels_tests::{BASE, SPOT, VARIANTS};

const PAID: &str = "example-provider";
const STRONG: &str = "example-provider/model-a";
const MIDDLE: &str = "example-subscription/model-c";

const ZERO: DemandPoint = DemandPoint {
    iq: 0.0,
    eq: Some(0.0),
};

async fn preview(harness: &Arc<Harness>, consumer: &str) -> TaskPreview {
    harness
        .bind(json!({"kind": "direct"}), None)
        .await
        .task_preview(consumer, &[ZERO], &[], None)
        .await
}

fn candidate<'a>(answer: &'a TaskPreview, route: &str) -> &'a Candidate {
    answer
        .candidates
        .iter()
        .find(|candidate| candidate.route_key == route)
        .unwrap_or_else(|| panic!("{route} is not listed"))
}

/// The highest demand on one axis at which `route.what_if` calls each route
/// good enough, with no demand on the other axis.
async fn highest_adequate(harness: &Arc<Harness>, axis: &str) -> BTreeMap<String, u8> {
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let mut highest = BTreeMap::new();
    for demand in 0..=100_u8 {
        let (iq, eq) = if axis == "iq" {
            (demand, 0)
        } else {
            (0, demand)
        };
        let (ty, reply) = operator
            .call(
                "route.what_if",
                &json!({"consumer": fixture::SUMMARY, "iqs": [iq], "eq": eq}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        for route in reply["result"]["results"][0]["adequate"]
            .as_array()
            .unwrap()
        {
            highest.insert(route["route"].as_str().unwrap().to_owned(), demand);
        }
    }
    highest
}

#[tokio::test]
async fn quality_at_100_changes_the_picks_and_the_reach() {
    let (harness, _) = configured().await;
    let owner = fixture::CONSUMER.trim_start_matches("reserved:");
    let set = |policy: Value, scale: Value| {
        harness.edit_config(|config| {
            for (route, elo, eq) in [
                (STRONG, 2300, 1900),
                (MIDDLE, 2000, 1700),
                ("example-provider/model-b", 1400, 1800),
                ("example-subscription/model-d", 1100, 1300),
            ] {
                config["models"][route]["elo"] = json!(elo);
                config["models"][route]["eq"] = json!(eq);
            }
            config["consumers"][fixture::SUMMARY] = policy;
            config["consumers"][fixture::SUMMARY]["owner"] = json!(owner);
            config["quality_at_100"] = scale;
            if config["quality_at_100"].is_null() {
                config.as_object_mut().unwrap().remove("quality_at_100");
            }
        });
    };
    let mut reached = Vec::new();
    // Unset, below the strongest model, equal to it, and above it.
    for (scale, in_force) in [
        (Value::Null, 2300.0),
        (json!(1500), 1500.0),
        (json!(2300), 2300.0),
        (json!(3000), 2300.0),
    ] {
        let mut answers = Vec::new();
        for policy in [
            json!({}),
            json!({"below_bar": "refuse"}),
            json!({"mode": "ladder", "below_bar": "refuse",
                "ladder": ["example-subscription/model-d", MIDDLE, STRONG]}),
        ] {
            set(policy.clone(), scale.clone());
            for mode in ["additive", "cost_scaled"] {
                let rows = agree_over_grid(
                    &harness,
                    json!({"consumer": fixture::SUMMARY,
                        "pricing_patch": {"overqualification": mode}}),
                )
                .await;
                for row in &rows {
                    assert_eq!(row.get("quality_scale").is_none(), scale.is_null());
                }
                answers.push(
                    rows.iter()
                        .map(|row| row["pick"]["route"].clone())
                        .collect::<Vec<_>>(),
                );
            }
        }
        set(json!({}), scale.clone());
        let answer = preview(&harness, fixture::SUMMARY).await;
        let quality = answer.quality.unwrap();
        assert_eq!(quality.strongest.elo, 2300.0);
        assert_eq!(quality.scale.elo, in_force, "{scale}");
        assert_eq!(quality.scale.eq, 1900.0);
        let (iq, eq) = (
            highest_adequate(&harness, "iq").await,
            highest_adequate(&harness, "eq").await,
        );
        assert_eq!(iq.len(), 4, "{iq:?}");
        for (route, iq) in iq {
            let reach = candidate(&answer, &route).reach.unwrap();
            assert_eq!((reach.iq, reach.eq), (iq, eq[&route]), "{route} at {scale}");
        }
        reached.push((
            answers,
            candidate(&answer, "example-provider/model-b")
                .reach
                .unwrap(),
        ));
    }
    let [unset, below, equal, above] = &reached[..] else {
        unreachable!()
    };
    assert_ne!(unset.0, below.0, "a lower scale changes some picks");
    assert!(below.1.iq > unset.1.iq, "{below:?} {unset:?}");
    assert_eq!(below.1.eq, unset.1.eq, "the setting leaves EQ alone");
    assert_eq!(unset, equal);
    assert_eq!(unset, above, "the scale never exceeds the strongest model");
}

#[tokio::test]
async fn automatic_for_lifts_pin_only_for_the_named_task() {
    const LATER: &str = "example_later";
    let (harness, _) = configured().await;
    let owner = fixture::CONSUMER.trim_start_matches("reserved:");
    let provider_rule = |rule: &str| RefusedBy::Setting(format!("/providers/{PAID}/{rule}"));
    // `null` leaves the built-in rule for pay-per-use models in charge.
    for pin_only in [Value::Null, json!(true)] {
        for on_model in [false, true] {
            harness.edit_config(|config| {
                for consumer in [fixture::SUMMARY, LATER] {
                    config["consumers"][consumer] = json!({"owner": owner});
                }
                // Only the paid provider is left, so every pick needs the rule.
                config["providers"]["example-subscription"]["not_for"] =
                    json!([fixture::SUMMARY, LATER]);
                let mut rules = json!({});
                if !pin_only.is_null() {
                    rules["pin_only"] = pin_only.clone();
                }
                config["models"] = json!({});
                if on_model {
                    config["models"][STRONG] = json!({"automatic_for": [fixture::SUMMARY]});
                } else {
                    rules["automatic_for"] = json!([fixture::SUMMARY]);
                }
                config["providers"][PAID] = rules;
            });
            let case = format!("pin_only {pin_only}, on the model: {on_model}");
            let rows = agree_over_grid(&harness, json!({"consumer": fixture::SUMMARY})).await;
            assert!(rows.iter().all(|row| !row["pick"].is_null()), "{case}");
            let rows = agree_over_grid(&harness, json!({"consumer": LATER})).await;
            assert!(rows.iter().all(|row| row["pick"].is_null()), "{case}");

            let refused = if pin_only.is_null() {
                RefusedBy::Setting("built_in".into())
            } else {
                provider_rule("pin_only")
            };
            let named = preview(&harness, fixture::SUMMARY).await;
            assert_eq!(candidate(&named, STRONG).refused_by, None, "{case}");
            assert_eq!(
                candidate(&named, "example-provider/model-b").refused_by,
                on_model.then(|| refused.clone()),
                "{case}"
            );
            let later = preview(&harness, LATER).await;
            assert_eq!(
                candidate(&later, STRONG).refused_by,
                Some(refused),
                "{case}"
            );
            assert_eq!(
                candidate(&later, MIDDLE).refused_by,
                Some(RefusedBy::Setting(
                    "/providers/example-subscription/not_for".into()
                )),
            );
        }
    }
}

#[tokio::test]
async fn catalog_variants_are_picked_only_when_named() {
    let harness = variants::harness();
    let key = variants::key;
    for (policy, picked) in [
        (json!({}), BASE),
        (json!({"below_bar": "refuse"}), BASE),
        (json!({"mode": "ladder", "ladder": [key(BASE)]}), BASE),
        (
            json!({"mode": "ladder", "ladder": [key(VARIANTS[2]), key(BASE)]}),
            VARIANTS[2],
        ),
        (json!({"pin": {"model": key(VARIANTS[0])}}), VARIANTS[0]),
    ] {
        // The variants outscore the base, so they would move this bar as well.
        for scale in [Value::Null, json!(1200), json!(3500)] {
            harness.edit_config(|config| {
                config["consumers"][CONSUMER] = policy.clone();
                config["consumers"][CONSUMER]["owner"] = json!("example-consumer");
                config.as_object_mut().unwrap().remove("quality_at_100");
                if !scale.is_null() {
                    config["quality_at_100"] = scale.clone();
                }
            });
            let rows = agree_over_grid(&harness, json!({"consumer": CONSUMER})).await;
            assert!(
                rows.iter().all(|row| row["pick"]["route"] == key(picked)),
                "{policy} at {scale}: {}",
                rows[20]
            );
            assert_eq!(distinct(&rows), 1);
            let answer = preview(&harness, CONSUMER).await;
            let quality = answer.quality.unwrap();
            assert_eq!(quality.strongest.elo, 1500.0, "{policy}");
            assert_eq!(
                quality.scale.elo,
                scale.as_f64().unwrap_or(1500.0).min(1500.0)
            );
            assert_eq!(candidate(&answer, &key(BASE)).refused_by, None);
            for variant in VARIANTS {
                let variant = candidate(&answer, &key(variant));
                assert_eq!(variant.refused_by, Some(RefusedBy::CatalogVariant));
                assert_eq!(variant.readiness, Readiness::Ready);
                assert_eq!(variant.reach.unwrap().iq, 100, "stronger than the scale");
            }
            // `route.what_if` doesn't list a speed mode as a model either.
            assert!(answer.candidates.iter().all(|other| other.model != SPOT));
            for entry in answer.ladder.iter().flatten() {
                assert_eq!(entry.state, Readiness::Ready, "{}", entry.value);
            }
        }
    }
    // Clearing a rule that only asks for a pin would change nothing. A rule
    // that refuses pins too is the reason worth showing.
    for (rule, value, refused) in [
        ("pin_only", json!(true), None),
        ("automatic_for", json!([CONSUMER]), None),
        ("not_for", json!([CONSUMER]), Some("/not_for")),
    ] {
        harness.edit_config(|config| {
            config["consumers"][CONSUMER] = json!({"owner": "example-consumer"});
            config["models"][key(VARIANTS[0])] = json!({rule: value});
        });
        agree_over_grid(&harness, json!({"consumer": CONSUMER})).await;
        let answer = preview(&harness, CONSUMER).await;
        match &candidate(&answer, &key(VARIANTS[0])).refused_by {
            Some(RefusedBy::CatalogVariant) => assert_eq!(refused, None, "{rule}"),
            Some(RefusedBy::Setting(setting)) => {
                assert!(setting.ends_with(refused.unwrap()), "{rule}: {setting}");
            }
            None => panic!("{rule} lifted the catalog's mark"),
        }
    }
}

#[tokio::test]
async fn a_ladder_a_module_declares_skips_catalog_variants() {
    super::describe::with_candidate_capabilities(&["consumer_declarations"], async {
        const DECLARED: &str = "magic-context.summary";
        let harness = variants::harness();
        let key = variants::key;
        super::consumers::replace_catalog(&json!([{
            "module_id": "magic-context", "nonce_verified": true,
            "role_declarations": {"routing/v1": {"consumers": [
                {"name": DECLARED, "iq": 0, "ladder": [key(VARIANTS[0]), key(BASE)]}
            ]}}
        }]));
        let rows = agree_over_grid(&harness, json!({"consumer": DECLARED})).await;
        assert!(rows.iter().all(|row| row["pick"]["route"] == key(BASE)));
        let states: Vec<_> = preview(&harness, DECLARED)
            .await
            .ladder
            .unwrap()
            .into_iter()
            .map(|entry| entry.state)
            .collect();
        assert_eq!(
            states,
            [Readiness::Unavailable("excluded".into()), Readiness::Ready]
        );
    })
    .await;
}
