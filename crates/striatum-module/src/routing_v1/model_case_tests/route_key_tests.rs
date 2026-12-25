//! The route keys in a request's lists, for models that have a `:` in their own
//! name. Only the catalog tells such a name from a model with a variant.

use cortexkit_role_routing_conformance::fixture;

use super::super::select::route_keys::refuse_variants;
use super::reported_limit_tests::panel;
use super::*;

const SIZED: &str = "clef-2:35b";

fn job(field: &str, entry: String) -> Value {
    json!({"consumer":"mason", "requirements":{"iq":30}, field:[entry]})
}

#[tokio::test]
async fn a_model_with_a_colon_can_be_left_out_preferred_and_required() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[SIZED, MODEL], &[PLAN]).await;
    for (field, entry, chosen) in [
        ("exclude", SIZED, MODEL),
        ("exclude", MODEL, SIZED),
        ("prefer", SIZED, SIZED),
        ("prefer", MODEL, MODEL),
        ("available_routes", SIZED, SIZED),
        ("available_routes", MODEL, MODEL),
    ] {
        let ask = job(field, key(entry));
        let answer = result(world.owner.call("route.select", &ask).await);
        assert_eq!(answer["route"]["model"], chosen, "{ask}: {answer}");
    }
}

#[tokio::test]
async fn a_list_refuses_a_variant_and_passes_over_an_unknown_model() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[SIZED, MODEL], &[PLAN]).await;
    for field in ["exclude", "prefer", "available_routes"] {
        for model in [SIZED, MODEL] {
            let ask = job(field, format!("{}:high", key(model)));
            let refusal = refused(world.owner.call("route.select", &ask).await);
            assert_eq!(refusal["code"], "invalid_request", "{ask}: {refusal}");
            assert_eq!(refusal["detail"]["field"], field, "{ask}: {refusal}");
        }
        // `clef-2` alone is no model here, so `:70b` can't be its variant.
        let reply = world
            .owner
            .call("route.select", &job(field, key("clef-2:70b")))
            .await;
        if field == "available_routes" {
            assert_eq!(refused(reply)["code"], "no_route");
        } else {
            result(reply);
        }
    }
}

#[tokio::test]
async fn a_panel_and_its_replacement_read_their_lists_alike() {
    let _clock = crate::InjectedClock::set(NOW);
    let ids = [
        "example/panel-0:35b",
        "example/panel-1:tee",
        "hf:example/panel-2",
    ];
    let (harness, routes) = panel::of_two_seats("panel-route-keys", ids);
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let ask = |field: &str, entry: &str| json!({"class":"audit", "consumer":fixture::SUMMARY, "seed":"fixed", field:[entry]});
    for field in ["exclude", "available_routes"] {
        let variant = ask(field, &format!("{}:high", routes[0]));
        let refusal = refused(owner.call("route.select_panel", &variant).await);
        assert_eq!(refusal["code"], "invalid_request", "{refusal}");
        assert_eq!(refusal["detail"]["field"], field, "{refusal}");
    }
    let without_first = ask("exclude", &routes[0]);
    let seated = result(owner.call("route.select_panel", &without_first).await);
    let models = |answer: &Value| -> Vec<Value> {
        let seats = answer["seats"].as_array().unwrap().iter();
        seats
            .map(|seat| seat["answer"]["route"]["model"].clone())
            .collect()
    };
    assert_eq!(models(&seated), ids[1..]);

    let whole = json!({"class":"audit", "consumer":fixture::SUMMARY, "seed":"fixed"});
    let seated = result(owner.call("route.select_panel", &whole).await);
    assert_eq!(models(&seated), ids[..2]);
    let replace = |entry: &str| json!({"replace":{"panel_id":seated["panel_id"], "slot":0}, "exclude":[entry]});
    let variant = replace(&format!("{}:high", routes[2]));
    let refusal = refused(owner.call("route.select_panel", &variant).await);
    assert_eq!(refusal["detail"]["field"], "exclude", "{refusal}");
    let answer = result(owner.call("route.select_panel", &replace(&routes[2])).await);
    assert_eq!(answer["cause"], "no_candidate", "{answer}");
}

#[test]
fn the_contracts_samples_are_read_as_they_say() {
    let samples: Value =
        serde_json::from_str(cortexkit_role_routing::vectors::ROUTE_KEY_READINGS_JSON).unwrap();
    let models = samples["models"].as_array().unwrap();
    let entries = samples["entries"].as_array().unwrap();
    assert!(!entries.is_empty());
    for sample in entries {
        let entry = sample["entry"].as_str().unwrap().to_owned();
        let read = refuse_variants("prefer", Some(&[entry]), |key| {
            models.iter().any(|model| model == key)
        });
        match read {
            Ok(()) => assert_ne!(sample["reads_as"], "with_variant", "{sample}"),
            Err(refusal) => {
                assert_eq!(sample["reads_as"], "with_variant", "{sample}");
                assert_eq!(refusal.detail["field"], "prefer", "{sample}");
            }
        }
    }
}
