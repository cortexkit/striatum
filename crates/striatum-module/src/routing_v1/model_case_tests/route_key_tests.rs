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

/// Model ids can contain a slash, so the key of one model can be the beginning
/// of another's. An entry names the one, never the other.
#[tokio::test]
async fn an_entry_never_reaches_the_models_below_it() {
    const TEAM: &str = "team";
    const BELOW: &str = "team/small";
    let _clock = crate::InjectedClock::set(NOW);
    let ask = |field: &str, models: &[&str]| {
        let entries: Vec<_> = models.iter().map(|model| key(model)).collect();
        json!({"consumer":"mason", "requirements":{"iq":30}, "detail":true, field:entries})
    };

    // Here `synthetic/team` is no model, so listing it changes nothing.
    let without_team = world(&[BELOW, MODEL], &[PLAN]).await;
    let excluding = ask("exclude", &[TEAM, MODEL]);
    let answer = result(without_team.owner.call("route.select", &excluding).await);
    assert_eq!(answer["route"]["model"], BELOW, "{answer}");
    let preferring = ask("prefer", &[TEAM]);
    let answer = result(without_team.owner.call("route.select", &preferring).await);
    assert_eq!(
        answer["detail"]["basis"], "the lowest-cost route that meets the requirements",
        "{answer}"
    );
    let requiring = ask("available_routes", &[TEAM]);
    let refusal = refused(without_team.owner.call("route.select", &requiring).await);
    assert_eq!(refusal["code"], "no_route", "{refusal}");
    drop(without_team);

    let both = world(&[TEAM, BELOW, MODEL], &[PLAN]).await;
    for (field, listed, chosen) in [
        ("exclude", &[TEAM, MODEL][..], BELOW),
        ("exclude", &[BELOW, MODEL][..], TEAM),
        ("prefer", &[TEAM][..], TEAM),
        ("prefer", &[BELOW][..], BELOW),
        ("available_routes", &[TEAM][..], TEAM),
        ("available_routes", &[BELOW][..], BELOW),
    ] {
        let ask = ask(field, listed);
        let answer = result(both.owner.call("route.select", &ask).await);
        assert_eq!(answer["route"]["model"], chosen, "{ask}: {answer}");
    }

    // A conversation continues on its own model, or is chosen for anew.
    let mut chat = pin("mason", TEAM);
    chat["affinity"] = json!("example-chat");
    result(both.owner.call("route.select", &chat).await);
    chat.as_object_mut().unwrap().remove("pin");
    let answer = result(both.owner.call("route.select", &chat).await);
    assert_eq!(answer["route"]["model"], TEAM, "{answer}");
    chat["exclude"] = json!([key(TEAM)]);
    chat["prefer"] = json!([key(MODEL)]);
    let answer = result(both.owner.call("route.select", &chat).await);
    assert_eq!(answer["route"]["model"], MODEL, "{answer}");
    drop(both);

    // With only a key, every model costs money per use and runs when somebody
    // names it. An order that names `team` doesn't name `team/small`.
    let paid = world(&[TEAM, BELOW, MODEL], &[KEY]).await;
    paid.harness.edit_config(|config| {
        // The shared fixture allows paid keys. The built-in rule doesn't.
        config["providers"][PROVIDER]
            .as_object_mut()
            .unwrap()
            .remove("pin_only");
    });
    let unnamed = ask("available_routes", &[BELOW]);
    let refusal = refused(paid.owner.call("route.select", &unnamed).await);
    assert_eq!(refusal["code"], "no_route", "{refusal}");
    paid.harness.edit_config(|config| {
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] = json!([key(TEAM), key(MODEL)]);
    });
    for (excluded, chosen) in [(MODEL, TEAM), (TEAM, MODEL)] {
        let ask = ask("exclude", &[excluded]);
        let answer = result(paid.owner.call("route.select", &ask).await);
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

#[tokio::test]
async fn a_panel_and_its_replacement_keep_the_models_below_an_excluded_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let ids = ["hub/panel-0", "hub/panel-1", "hub/panel-2"];
    let (harness, routes) = panel::of_two_seats("panel-nested-keys", ids);
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let unknown = routes[0].strip_suffix("/panel-0").unwrap();
    let ask = json!({"class":"audit", "consumer":fixture::SUMMARY, "seed":"fixed",
        "exclude":[unknown]});
    let seated = result(owner.call("route.select_panel", &ask).await);
    let seats = seated["seats"].as_array().unwrap();
    let models: Vec<_> = seats
        .iter()
        .map(|seat| &seat["answer"]["route"]["model"])
        .collect();
    assert_eq!(models, ids[..2], "{seated}");

    let replace = json!({"replace":{"panel_id":seated["panel_id"], "slot":0},
        "exclude":[unknown]});
    let answer = result(owner.call("route.select_panel", &replace).await);
    assert_eq!(
        answer["seat"]["answer"]["route"]["model"], ids[2],
        "{answer}"
    );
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
