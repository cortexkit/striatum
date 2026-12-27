use super::*;

const INCLUDED: &str = "fixture-gateway-included";
const METERED: &str = "fixture-gateway-metered";
const UNKNOWN: &str = "fixture-gateway-unknown";

fn gateway_fixture(keys: &[(&str, ChargeBasis)]) -> Arc<Harness> {
    let rows = keys
        .iter()
        .map(|(id, basis)| ListedCredential {
            id: (*id).into(),
            auth_method: Some("gateway".into()),
            categories: vec!["llm-gateway".into()],
            charge_basis: *basis,
            charge_basis_source: if *basis == ChargeBasis::Unknown {
                ChargeBasisSource::Unknown
            } else {
                ChargeBasisSource::Override
            },
            ..platform_key()
        })
        .collect();
    let harness = bench_fixture_with_keys("gateway-platform-models", rows);
    let mut snapshot = catalog();
    snapshot["login_methods"][0]["auth_methods"] = json!(["gateway"]);
    publish_plane(&harness, &snapshot, "gateway");
    load_catalog(&harness, &snapshot);
    harness
}

fn auto_request() -> Value {
    json!({"consumer":"prefrontal.mason", "requirements":{"iq":0}, "detail":true})
}

fn account_request(decision: &Value) -> Value {
    json!({
        "provider":PLATFORM, "model":MODEL, "conversation_key":"fixture-gateway-turn",
        "admission_id":"fixture-gateway-admission", "initial_input_bytes":4096,
        "decision_id":decision["result"]["decision_id"],
    })
}

async fn assert_billing(harness: &Arc<Harness>, covered: bool) {
    let user = harness.bind(json!({"kind":"direct"}), None).await;
    let (frame, picker) = user
        .call("route.head_choices", &json!({"runner_module":"broca"}))
        .await;
    assert_eq!(frame, FrameType::Response, "{picker}");
    let models = picker["result"]["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{picker}");
    assert_eq!(models[0]["provider"], PLATFORM, "{picker}");
    assert_eq!(
        models[0]["billing"],
        if covered { "subscription" } else { "per_token" },
        "{picker}"
    );
    assert_eq!(models[0]["pin_only"], !covered, "{picker}");

    hold_settings_view(harness);
    let (frame, page) = user.call("route.settings_page", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{page}");
    let plans = page["result"]["plans"].as_array().unwrap();
    let plan = plans.iter().find(|plan| plan["id"] == PLATFORM).unwrap();
    assert_eq!(
        plan["billing"],
        if covered {
            "subscription"
        } else {
            "pay_per_token"
        },
        "{plan}"
    );

    let (frame, preview) = user
        .call(
            "route.what_if",
            &json!({"consumer":"prefrontal.mason","iqs":[0]}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{preview}");
    let point = &preview["result"]["results"][0];
    if covered {
        assert_eq!(point["pick"]["billing"], "subscription", "{preview}");
        assert_eq!(
            point["pick"]["route"],
            format!("{PLATFORM}/{MODEL}"),
            "{preview}"
        );
    } else {
        assert!(point["pick"].is_null(), "{preview}");
        assert!(
            point["excluded"].as_array().unwrap().iter().any(|entry| {
                entry["route"] == format!("{PLATFORM}/{MODEL}") && entry["setting"] == "built_in"
            }),
            "{preview}"
        );
    }
}

#[tokio::test]
async fn a_covered_gateway_is_automatic_but_does_not_cover_its_siblings() {
    let harness = gateway_fixture(&[
        (METERED, ChargeBasis::MeteredApi),
        (UNKNOWN, ChargeBasis::Unknown),
        (INCLUDED, ChargeBasis::SubscriptionIncluded),
    ]);
    let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let (frame, selected) = mason.call("route.select", &auto_request()).await;
    assert_eq!(
        frame,
        FrameType::Response,
        "automatic included gateway: {selected}"
    );
    assert_eq!(
        selected["result"]["route"]["provider"], PLATFORM,
        "{selected}"
    );
    let (frame, admitted) = broca
        .call("route.account_for", &account_request(&selected))
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], INCLUDED,
        "{admitted}"
    );
    assert!(tracker.calls.lock().unwrap().is_empty());
    assert_billing(&harness, true).await;
}

#[tokio::test]
async fn project_payment_binds_a_covered_gateway_alias_under_its_serving_name() {
    use crate::managed_settings::test_daemon::ID;

    let harness = gateway_fixture(&[(INCLUDED, ChargeBasis::SubscriptionIncluded)]);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLATFORM]}));
    let tracker = Provider::register(&harness, running_owner(), vec![]).await;
    let mason = harness.bind(reserved("prefrontal"), Some(ID)).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let (frame, selected) = mason.call("route.select", &auto_request()).await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    assert_eq!(selected["result"]["route"]["provider"], PLATFORM);
    let id = selected["result"]["decision_id"].as_str().unwrap();
    assert!(
        harness
            .store()
            .bound_decision(id)
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    let (frame, admitted) = broca
        .call("route.account_for", &account_request(&selected))
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["account"]["credential_id"], INCLUDED);

    daemon.set(ID, json!({"delegated_providers":["openai"]}));
    daemon.changed(ID).await;
    let (frame, refused) = mason.call("route.select", &auto_request()).await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["reason"], "project_settings", "{refused}");
    assert!(tracker.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_covered_gateway_skips_the_spending_tracker_when_pinned() {
    let harness = gateway_fixture(&[(INCLUDED, ChargeBasis::SubscriptionIncluded)]);
    let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let mut request = auto_request();
    request["pin"] = json!(format!("{PLATFORM}/{MODEL}"));
    let (frame, selected) = mason.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    let (frame, admitted) = broca
        .call("route.account_for", &account_request(&selected))
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], INCLUDED,
        "{admitted}"
    );
    let calls = tracker.calls.lock().unwrap();
    assert!(
        calls.is_empty(),
        "included gateway requested Spending Tracker: {calls:?}"
    );
}

#[tokio::test]
async fn a_gateway_model_setting_can_cover_a_metered_vault_row() {
    let harness = gateway_fixture(&[(METERED, ChargeBasis::MeteredApi)]);
    harness.edit_config(|config| {
        config["providers"][PLATFORM] = json!({"subscription":false});
        config["models"][format!("{PLATFORM}/{MODEL}")] = json!({"subscription":true});
    });
    let tracker = Provider::register(&harness, running_owner(), vec![]).await;
    let mason = harness.bind(reserved("prefrontal"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    let (frame, selected) = mason.call("route.select", &auto_request()).await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    let (frame, admitted) = broca
        .call("route.account_for", &account_request(&selected))
        .await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], METERED,
        "{admitted}"
    );
    assert!(tracker.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn gateways_without_coverage_need_permission_and_a_spending_ask() {
    for (id, basis, mark) in [
        (METERED, ChargeBasis::MeteredApi, None),
        (UNKNOWN, ChargeBasis::Unknown, None),
        (INCLUDED, ChargeBasis::SubscriptionIncluded, Some(false)),
    ] {
        let harness = gateway_fixture(&[(id, basis)]);
        if let Some(mark) = mark {
            harness.edit_config(|config| {
                config["models"][format!("{PLATFORM}/{MODEL}")] = json!({"subscription":mark})
            });
        }
        let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        let mason = harness.bind(reserved("prefrontal"), None).await;
        let broca = harness.bind(reserved("broca"), None).await;
        let mut request = auto_request();
        let (frame, refused) = mason.call("route.select", &request).await;
        assert_eq!(frame, FrameType::Error, "{id}: {refused}");
        assert_billing(&harness, false).await;
        request["pin"] = json!(format!("{PLATFORM}/{MODEL}"));
        let (frame, selected) = mason.call("route.select", &request).await;
        assert_eq!(frame, FrameType::Response, "{id}: {selected}");
        let (frame, admitted) = broca
            .call("route.account_for", &account_request(&selected))
            .await;
        assert_eq!(frame, FrameType::Response, "{id}: {admitted}");
        assert_eq!(
            admitted["result"]["account"]["credential_id"], id,
            "{admitted}"
        );
        let calls = tracker.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{id}: {calls:?}");
        assert_eq!(calls[0]["method"], "budget.verdict");
    }
}
