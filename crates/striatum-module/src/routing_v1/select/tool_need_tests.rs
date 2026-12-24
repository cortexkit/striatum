//! A named model needs tool support only when the request requires tools, as in
//! the automatic choice.

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::{FactSource, RouteStateStore};
use subc_protocol::FrameType;

use super::super::account_classes_tests::{catalog_fact, setup, NOW, OWNER};
use super::super::conformance_tests::{install_catalog, install_panel_families, reserved, Harness};

const PROVIDER: &str = "synthetic";

#[tokio::test]
async fn a_pin_needs_tool_support_only_when_the_request_requires_tools() {
    let _clock = crate::InjectedClock::set(NOW);
    for support in [Some(true), Some(false), None] {
        let (harness, _) = setup(PROVIDER, false);
        harness.edit_config(|config| config["providers"][PROVIDER]["pin_only"] = json!(false));
        let mut fact = harness
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|fact| fact.provider_id == PROVIDER)
            .unwrap();
        fact.supports_tool_use = support;
        harness
            .store()
            .upsert_fact(&fact, FactSource::Override)
            .unwrap();
        catalog_fact(&harness, &fact);
        let caller = harness.bind(reserved(OWNER), None).await;
        for tools in [None, Some("none"), Some("required")] {
            for pin in [false, true] {
                let mut request = json!({"consumer":"mason", "requirements":{"iq":30}});
                if let Some(tools) = tools {
                    request["requirements"]["tools"] = json!(tools);
                }
                if pin {
                    request["pin"] = json!(format!("{PROVIDER}/model"));
                }
                let (ty, reply) = caller.call("route.select", &request).await;
                let served = support == Some(true) || tools != Some("required");
                assert_eq!(
                    ty == FrameType::Response,
                    served,
                    "support={support:?} tools={tools:?} pin={pin}: {reply}"
                );
            }
        }
    }
}

/// Panel seats read code with tools. A model that doesn't surely take them is
/// left out before the ranking, so its seat goes to the next model.
#[tokio::test]
async fn a_panel_is_full_without_the_models_that_may_not_take_tools() {
    for unconfirmed in [None, Some(false)] {
        let harness = Harness::new("panel-tool-need");
        let mut catalog = fixture::catalog();
        let original = catalog.models[0].clone();
        // The best model is the one without tools.
        catalog.models = [("claude", 95), ("gpt", 90), ("gemini", 85), ("qwen", 80)]
            .iter()
            .enumerate()
            .map(|(index, (family, iq))| {
                let mut model = original.clone();
                model.model = format!("panel-{index}");
                model.family = Some((*family).into());
                model.iq = *iq;
                model
            })
            .collect();
        let routes: Vec<_> = catalog.models.iter().map(|m| m.route_key()).collect();
        for runner in &mut catalog.runners {
            runner.route_keys = routes.clone();
        }
        install_catalog(&harness, &catalog);
        install_panel_families(&harness, &catalog);
        let mut fact = harness
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|fact| fact.model_id == "panel-0")
            .unwrap();
        fact.supports_tool_use = unconfirmed;
        harness
            .store()
            .upsert_fact(&fact, FactSource::Override)
            .unwrap();
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":3,"by":"iq","extra":0,"floor":0});
            config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        });
        let route = harness.bind(reserved("prefrontal"), None).await;
        let (ty, reply) = route
            .call(
                "route.select_panel",
                &json!({"class":"audit", "consumer":fixture::SUMMARY}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        let mut seated: Vec<&Value> = reply["result"]["seats"]
            .as_array()
            .unwrap()
            .iter()
            .map(|seat| &seat["answer"]["route"]["model"])
            .collect();
        seated.sort_by_key(|model| model.as_str());
        assert_eq!(seated, ["panel-1", "panel-2", "panel-3"], "{reply}");
        assert!(reply["result"].get("shortfall").is_none(), "{reply}");
    }
}
