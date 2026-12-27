use super::*;

use cortexkit_role_routing::service_tier::{fallback, ServiceTier};

const DIRECT: &str = "example-direct";
const TWINS: &str = "example-twins";
const GATEWAY: &str = "example-gateway";
const WIRE: &str = "openai.responses";

fn provider_description(legacy: Value) -> Value {
    let mut ops = cortexkit_role_llm_runner::REQUIRED_OPS.to_vec();
    ops.push(cortexkit_role_llm_runner::ops::SESSION_SEND);
    json!({
        "majors": [{"version":"llm-runner/v1", "stability":"stable", "ops":ops}],
        "implementation_version":"example", "session_capabilities_from":"baseline",
        "capabilities":["service_tier"], "service_tiers":legacy,
    })
}

#[test]
fn provider_level_contract_replays_permissions_and_fallback() {
    // Load external test vectors when requested without storing a copy in
    // routing. Ordinary test runs still exercise the reader and permission checks.
    let vectors: Value = match std::env::var_os("STRIATUM_PROVIDER_LEVEL_VECTORS") {
        Some(path) => {
            let vectors: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(vectors["admit"].as_array().unwrap().len(), 9);
            vectors
        }
        None => json!({
            "fallback": {
                "standard":["standard"], "fast":["fast", "standard"],
                "ultrafast":["ultrafast", "fast", "standard"],
                "priority":["priority"], "flex":["flex"], "spot":["spot"],
            },
            "service_tiers": {WIRE:{"levels":["fast"], "served":"unknown"}},
            "service_tiers_by_provider": {
                DIRECT:{WIRE:{"levels":["priority"], "served":"reported"}},
                TWINS:{WIRE:{"levels":["ultrafast"], "served":"unknown"}},
            },
            "admit":[
                [DIRECT, WIRE, "priority", true],
                [DIRECT, "openai.chatgpt_responses", "priority", false],
                [GATEWAY, WIRE, "priority", false],
                [GATEWAY, WIRE, "standard", true],
            ],
        }),
    };
    assert_eq!(vectors["fallback"].as_object().unwrap().len(), 6);
    for level in ServiceTier::ALL {
        let actual: Vec<_> = fallback(*level).map(|level| level.as_str()).collect();
        assert_eq!(json!(actual), vectors["fallback"][level.as_str()]);
    }

    let row = |provider: &str| ListedCredential {
        id: format!("login-{provider}"),
        state: "active".into(),
        provider_ids: vec![provider.into()],
        serves: vec![if provider == GATEWAY {
            DIRECT
        } else {
            provider
        }
        .into()],
        categories: vec![if provider == GATEWAY {
            "llm-gateway"
        } else {
            "llm-provider"
        }
        .into()],
        auth_method: Some(
            if provider == GATEWAY {
                "gateway"
            } else {
                "oauth"
            }
            .into(),
        ),
        ..Default::default()
    };
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "provider-levels".into(),
            credentials: [DIRECT, TWINS, GATEWAY].into_iter().map(row).collect(),
            ..Default::default()
        },
        NOW,
    );
    let facts = [
        crate::tests::fact(DIRECT, MODEL),
        crate::tests::fact(TWINS, MODEL),
    ];
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    credentials.runner_declarations.insert(
        RUNNER.into(),
        runners::parse_declaration(&json!({"runner":{"follows_account_choice":true}}))
            .unwrap()
            .unwrap(),
    );
    let mut cache = runners::DescribeCache::default();
    let mut describe = provider_description(vectors["service_tiers"].clone());
    let mut publish = |credentials: &mut BrocaCredentials, describe: &Value| {
        cortexkit_role_llm_runner::describe::check_describe(describe).unwrap();
        assert!(cache.reply(
            RUNNER,
            Some(&json!({"result":describe})),
            credentials,
            NOW as i64
        ));
    };
    let policy = serde_json::from_value(json!({"module":RUNNER,"via_vault":true})).unwrap();
    let registry = runners::Registry::build(vec![policy], &credentials, &facts, NOW);
    let runner = registry.get(RUNNER).unwrap();
    let admits = |credentials: &mut BrocaCredentials, provider: &str, wire: &str, level: &str| {
        let catalog_provider = if provider == GATEWAY {
            DIRECT
        } else {
            provider
        };
        credentials
            .wire_apis
            .insert(format!("{catalog_provider}/{MODEL}"), wire.into());
        let fact = crate::tests::fact(provider, MODEL);
        let row = row(provider);
        assert_eq!(
            credentials.wire_api(&fact, row.auth_method.as_deref().unwrap()),
            Some(wire)
        );
        crate::service_tiers::runner_supports(credentials, runner, &fact, &row, level)
    };

    publish(&mut credentials, &describe);
    assert!(admits(&mut credentials, DIRECT, WIRE, "fast"));
    for level in ServiceTier::ALL
        .iter()
        .filter(|level| level.is_exact_only())
    {
        assert!(!admits(&mut credentials, DIRECT, WIRE, level.as_str()));
    }
    describe["service_tiers_by_provider"] = json!({});
    publish(&mut credentials, &describe);
    assert!(
        !admits(&mut credentials, DIRECT, WIRE, "fast"),
        "an authoritative empty map must not inherit legacy Fast"
    );
    assert!(admits(&mut credentials, DIRECT, WIRE, "standard"));

    describe["service_tiers_by_provider"] = vectors["service_tiers_by_provider"].clone();
    publish(&mut credentials, &describe);
    let rows: Vec<(String, String, String, bool)> =
        serde_json::from_value(vectors["admit"].clone()).unwrap();
    for (provider, wire, level, expected) in rows {
        assert_eq!(
            admits(&mut credentials, &provider, &wire, &level),
            expected,
            "{provider} {wire} {level}"
        );
    }

    describe["service_tiers_by_provider"] = Value::Null;
    assert!(cortexkit_role_llm_runner::describe::check_describe(&describe).is_err());
    assert!(!cache.reply(RUNNER, Some(&describe), &mut credentials, NOW as i64 + 1));
    assert_eq!(credentials.runner_describe_observed[RUNNER], NOW as i64);
    assert!(!admits(&mut credentials, GATEWAY, WIRE, "fast"));

    describe["service_tiers_by_provider"] =
        json!({DIRECT:{WIRE:{"levels":["standard"],"served":"unknown"}}});
    assert!(!cache.reply(RUNNER, Some(&describe), &mut credentials, NOW as i64 + 2));
    assert_eq!(credentials.runner_describe_observed[RUNNER], NOW as i64);
    assert!(admits(&mut credentials, DIRECT, WIRE, "priority"));
}

fn setup_priority() -> Arc<Harness> {
    let (harness, mut credentials) = setup(&["pro_200"], true, true);
    let mut prices = credentials.plan_prices.clone();
    prices["service_tier_models"] = json!([{
        "provider_id":"openai", "tier":"pro_200", "mode":"priority",
        "models":[format!("openai/{MODEL}")], "source_ref":"test", "quote":"priority at twice Standard",
        "established_at_ms":NOW - 1, "review_by_ms":NOW + 1_000_000,
        "included_usage_rate":{"units":2,"exponent":0},
    }]);
    credentials.publish_plan_prices(&prices);
    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    let model = &mut catalog["models"][format!("openai/{MODEL}")];
    model["rate.input.mode.priority"] = model["rate.input.mode.fast"].clone();
    credentials.publish_billing_catalog(
        credentials
            .billing_catalog
            .clone()
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap()),
    );
    let mut describe = provider_description(json!({WIRE:{"levels":["fast"], "served":"unknown"}}));
    describe["service_tiers_by_provider"] = json!({"openai":{
        WIRE:{"levels":["fast", "priority"], "served":"reported"}
    }});
    assert!(runners::DescribeCache::default().reply(
        RUNNER,
        Some(&describe),
        &mut credentials,
        NOW as i64
    ));
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"priority-fixture","entries":[{"provider":"openai","models":[MODEL]}]}),
    );
    harness.set_credentials(credentials);
    harness
}

#[tokio::test]
async fn provider_level_selection_keeps_saved_speed_but_never_auto_chooses_priority() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_priority();
    let route = harness.bind(reserved("tier-owner"), None).await;
    let mut request = json!({"consumer":"mason","requirements":{"iq":30}});
    let automatic = route.call("route.select", &request).await;
    assert_eq!(automatic.0, FrameType::Response, "{}", automatic.1);
    assert!(automatic.1["result"].get("service_tier_chosen").is_none());

    harness.edit_config(|config| config["consumers"]["mason"]["service_tier"] = json!("fast"));
    request["affinity"] = json!("reuse-only-within-the-chain");
    let saved = route.call("route.select", &request).await;
    assert_eq!(saved.0, FrameType::Response, "{}", saved.1);
    assert_eq!(saved.1["result"]["service_tier_chosen"], "fast");

    request["service_tier"] = json!("priority");
    let exact = route.call("route.select", &request).await;
    assert_eq!(exact.0, FrameType::Response, "{}", exact.1);
    assert_eq!(exact.1["result"]["service_tier_chosen"], "priority");
    for level in ["flex", "spot"] {
        request["service_tier"] = json!(level);
        let refused = route.call("route.select", &request).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    }
}

#[tokio::test]
async fn provider_level_panel_does_not_preseed_standard_for_an_exact_request() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_priority();
    harness.edit_config(|config| config["panels"]["audit"] = json!({"top_k":1,"by":"iq"}));
    let route = harness.bind(reserved("tier-owner"), None).await;
    let mut request = json!({
        "class":"audit", "consumer":"mason", "available_routes":[format!("openai/{MODEL}")],
        "service_tier":"priority",
    });
    let supported = route.call("route.select_panel", &request).await;
    assert_eq!(supported.0, FrameType::Response, "{}", supported.1);
    assert_eq!(
        supported.1["result"]["seats"][0]["answer"]["service_tier_chosen"], "priority",
        "{}",
        supported.1,
    );

    request["service_tier"] = json!("flex");
    let unsupported = route.call("route.select_panel", &request).await;
    assert_eq!(unsupported.0, FrameType::Response, "{}", unsupported.1);
    assert_eq!(unsupported.1["result"]["seats"], json!([]));
}

#[tokio::test]
async fn provider_level_admission_refuses_unavailable_exact_tiers_without_downgrade() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_priority();
    let runner = harness.bind(reserved(RUNNER), None).await;
    let admitted = runner
        .call(
            "route.account_for",
            &account_request("priority", Some("priority")),
        )
        .await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    assert_eq!(admitted.1["result"]["service_tier_chosen"], "priority");

    for level in ["flex", "spot"] {
        let refused = runner
            .call("route.account_for", &account_request(level, Some(level)))
            .await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_unservable");
        let refused = (
            refused.0,
            crate::causes::common::tests::paired(
                "requested-speed-absent",
                refused.1,
                json!([{"code":"requested_speed_unavailable","group":"input"}]),
                false,
            ),
        );
        assert_eq!(
            refused.1["detail"],
            json!({"reason":"requested_tier_unavailable"})
        );
    }

    let mut disjoint = account_request("disjoint", Some("priority"));
    disjoint["candidates"] = json!({"view_digest":"disjoint-fixture",
        "accounts":[{"account_id":"unlisted","credential_id":"unlisted"}]});
    let refused = runner.call("route.account_for", &disjoint).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(
        refused.1["detail"]["reason"], "candidates_disjoint",
        "{}",
        refused.1
    );

    let until = NOW as i64 + 30_000;
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "openai".into(),
            credential_id: "oauth:0".into(),
            model: MODEL.into(),
            until_ms: until,
            decision_id: String::new(),
            recorded_at: NOW as i64,
        })
        .unwrap();
    let held = runner
        .call(
            "route.account_for",
            &account_request("held", Some("priority")),
        )
        .await;
    assert_eq!(held.0, FrameType::Error, "{}", held.1);
    assert_eq!(held.1["code"], "account_pool_exhausted");
    assert_eq!(held.1["detail"]["reset_at_ms"], until);
}
