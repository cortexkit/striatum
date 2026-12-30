use super::*;

#[tokio::test]
async fn panel_policy_memo_matches_uncached_verdicts() {
    use crate::routing_v1::request_cpu_bench::{production_fixture, FIXTURE_NOW};
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = production_fixture();
    let original = fixture.operator_config();
    let mut facts = fixture.store().get_facts().unwrap();
    assert_eq!(facts.len(), 800);
    let mut consumers: Vec<_> = crate::select_policy::Consumer::ALL
        .iter()
        .map(|consumer| consumer.exclusion_group())
        .map(str::to_owned)
        .collect();
    consumers.extend(original.config.consumers.keys().cloned());
    consumers.extend(crate::routing_v1::consumers::effective(&original).names());
    consumers.extend(
        [
            "mc.dream",
            "mc.dream.curate",
            "mcx",
            "mason.review",
            "unknown.child",
        ]
        .map(str::to_owned),
    );
    consumers.sort();
    consumers.dedup();
    let memo = SelectionPolicyMemo::default();
    let check = |config: &LiveConfig, facts: &[ModelFact]| {
        for consumer in &consumers {
            for pinned in [false, true] {
                let expected: Vec<_> = facts
                    .iter()
                    .filter_map(|fact| {
                        let route = striatum_core::fact_route_key(fact);
                        config
                            .config
                            .uncached_refusal(
                                consumer,
                                &route,
                                pinned,
                                RouteCost::of(fact, false),
                                false,
                                PinOnlyScope::ProviderAndModel,
                            )
                            .is_some()
                            .then(|| fact.route_id().to_owned_id())
                    })
                    .collect();
                assert_eq!(
                    memo.exclusions(
                        config,
                        consumer,
                        facts,
                        pinned,
                        &Default::default(),
                        &Default::default()
                    ),
                    expected,
                    "{consumer} pinned={pinned}"
                );
                let entries = memo.0.lock().unwrap().len();
                assert_eq!(
                    memo.exclusions(
                        config,
                        consumer,
                        facts,
                        pinned,
                        &Default::default(),
                        &Default::default()
                    ),
                    expected
                );
                assert_eq!(
                    memo.0.lock().unwrap().len(),
                    entries,
                    "identical inputs must hit the memo"
                );
                // The comparison above covers every row. Checking each payment
                // form against all 800 takes minutes on a slow machine, so take
                // the providers that the cases below configure and a spread of
                // the rest.
                let sample = facts
                    .iter()
                    .enumerate()
                    .filter(|(index, fact)| {
                        index % 16 == 0
                            || ["cpu-provider-0", "cpu-provider-1", "cpu-provider-2"]
                                .contains(&fact.provider_id.as_str())
                    })
                    .map(|(_, fact)| fact);
                for fact in sample {
                    let route = striatum_core::fact_route_key(fact);
                    for (cost, covered) in [
                        (RouteCost::Covered, false),
                        (RouteCost::PayPerUse, false),
                        (RouteCost::PayPerUse, true),
                        (RouteCost::Free, true),
                    ] {
                        for scope in [PinOnlyScope::ProviderAndModel, PinOnlyScope::Model] {
                            assert_eq!(
                                config.entity_refusal(
                                    consumer, &route, pinned, cost, covered, scope
                                ),
                                config.config.uncached_refusal(
                                    consumer, &route, pinned, cost, covered, scope
                                ),
                                "{consumer} {route} pinned={pinned} cost={cost:?} covered={covered}"
                            );
                        }
                    }
                }
            }
        }
    };
    check(&original, &facts);
    fixture.edit_config(|config| {
        config["providers"]["cpu-provider-0"] = serde_json::json!({
            "only_for":["mc", "mason"], "not_for":["mc"], "pin_only":true,
            "automatic_for":["mason"], "models":["model-0", "model-1"]
        });
        // Both levels of both fields: a provider list over a pin-only model,
        // a model list over a pin-only provider, and a list with no pin_only,
        // which matters only for metered routes.
        config["providers"]["cpu-provider-1"] = serde_json::json!({
            "pin_only":true, "automatic_for":["mc.dream", "mason"]
        });
        config["models"]["cpu-provider-1/model-0"] = serde_json::json!({"pin_only":true});
        config["models"]["cpu-provider-1/model-1"] = serde_json::json!({"automatic_for":[]});
        config["providers"]["cpu-provider-2"] = serde_json::json!({"automatic_for":["mason"]});
        config["models"]["cpu-provider-0/model-0"] = serde_json::json!({
            "only_for":["mc.dream"], "not_for":[], "pin_only":false,
            "subscription":false, "pin_only_for":["mc.dream"]
        });
        config["models"]["cpu-provider-0/model-0/nested"] = serde_json::json!({
            "only_for":["mason"], "not_for":["mason.review"], "pin_only_for":[], "subscription":true,
            "automatic_for":["mason"]
        });
    });
    let reloaded = fixture.operator_config();
    assert!(!Arc::ptr_eq(&original.compiled, &reloaded.compiled));
    // Reuse one memo across snapshots, routes and billing-plane changes to
    // prove that none of those inputs can inherit an earlier exclusion vector.
    check(&reloaded, &facts);
    let mut nested = facts[0].clone();
    nested.provider_id = "cpu-provider-0".into();
    nested.model_id = "model-0/nested/deep".into();
    facts = vec![nested];
    check(&reloaded, &facts);
    for (auth_method, kind) in [
        ("apikey", "api"),
        ("apikey", "quota_proxy"),
        ("oauth", "subscription"),
    ] {
        facts[0].billing_plane = Some(striatum_core::billing::BillingPlane {
            provider_id: "cpu-provider-0".into(),
            auth_method: auth_method.into(),
            kind: kind.into(),
            selection_reason: "policy differential".into(),
            rates: BTreeMap::new(),
        });
        check(&reloaded, &facts);
    }
    // A route without an explicit subscription or pin-only mark must follow
    // its billing plane, even when the same request memo saw another plane.
    facts[0].provider_id = "cpu-provider-9".into();
    facts[0].model_id = "unconfigured".into();
    for (auth_method, kind) in [
        ("apikey", "api"),
        ("apikey", "quota_proxy"),
        ("oauth", "subscription"),
    ] {
        facts[0].billing_plane.as_mut().unwrap().auth_method = auth_method.into();
        facts[0].billing_plane.as_mut().unwrap().kind = kind.into();
        check(&reloaded, &facts);
    }
    facts[0].provider_id = "cpu-provider-0".into();
    facts[0].model_id = "model-0/nested/deep".into();
    let patched = reloaded
        .with_model_policy_patch(&BTreeMap::from([(
            "cpu-provider-0/model-0/nested".into(),
            super::ModelPolicyPatch {
                not_for: Some(vec!["mc".into()]),
                ..Default::default()
            },
        )]))
        .unwrap();
    check(&patched, &facts);
    check(&original, &facts);
}
