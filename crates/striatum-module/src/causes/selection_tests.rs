use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use subc_protocol::FrameType;

#[test]
fn reserve_cause_uses_the_right_capacity_when_model_and_effort_print_alike() {
    use striatum_core::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};
    let mut variant = crate::tests::fact("example", "multi");
    variant.variant = Some("fast".into());
    let slash_model = crate::tests::fact("example", "multi/fast");
    let single = crate::tests::fact("example", "single");
    let missing = crate::tests::fact("example", "missing");
    let pool = std::sync::Arc::new(SubscriptionPool {
        provider: "example".into(),
        keep_free_percent: 15.0,
        plans: vec![SubscriptionPlan {
            tier: None,
            plan: None,
            measured: None,
            fee_usd: 10.0,
            accounts: vec![QuotaAccount {
                weekly_used: 95.0,
                ..Default::default()
            }],
        }],
        ..Default::default()
    });
    for (held, other) in [(&variant, &slash_model), (&slash_model, &variant)] {
        let mut snapshot = super::ModelRouteStateSnapshot::default();
        for fact in [held, &single] {
            snapshot
                .by_capacity
                .entry(fact.route_id().capacity().to_owned_id())
                .or_default()
                .subscription_pool = Some(pool.clone());
        }
        let reason = |fact: &striatum_core::ModelFact| {
            super::choose::reserve_cause(&snapshot, fact.route_id(), Some("example"))
        };
        assert_eq!(reason(held).unwrap().code, "quota_reserved");
        assert_eq!(reason(&single).unwrap().code, "quota_reserved");
        assert!(reason(other).is_none());
        assert!(reason(&missing).is_none());
    }
}

use super::super::conformance_tests::reserved;
use super::super::dispatch_tests::configured;
use crate::causes::common::tests::paired;

#[tokio::test]
async fn selection_compatibility() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let (harness, route) = configured().await;
    for (scenario, patch, old, causes) in [
        (
            "unknown_slot",
            json!({"pin_slot":"unregistered-slot"}),
            json!({"code":"pin_unavailable","detail":{"pin":"unregistered-slot","reason":"unknown_slot"},"message":"the pin \"unregistered-slot\" cannot be served: unknown_slot"}),
            Some(
                json!([{"code":"model_choice_invalid","group":"settings","values":{"field":"pin_slot"}}]),
            ),
        ),
        (
            "unknown_provider",
            json!({"pin":"example-absent/missing"}),
            json!({"code":"pin_unavailable","detail":{"pin":"example-absent/missing","reason":"unknown_provider"},"message":"the pin \"example-absent/missing\" cannot be served: unknown_provider"}),
            Some(json!([{"code":"model_missing","group":"not_found"}])),
        ),
        (
            "unknown_model",
            json!({"pin":"example-subscription/missing"}),
            json!({"code":"pin_unavailable","detail":{"pin":"example-subscription/missing","reason":"unknown_model"},"message":"the pin \"example-subscription/missing\" cannot be served: unknown_model"}),
            Some(
                json!([{"code":"model_missing","group":"not_found","values":{"provider":{"id":"example-subscription"}}}]),
            ),
        ),
        (
            "invalid_wire",
            json!({"pin_slot":42}),
            json!({"code":"invalid_request","detail":{"field":"pin_slot"},"message":"pin_slot is invalid: invalid type: integer `42`, expected a string"}),
            None,
        ),
        (
            "context",
            json!({"requirements":{"iq":50,"context_window":900_000}}),
            old_context(),
            Some(json!([{"code":"prompt_too_large","group":"limit"}])),
        ),
        (
            "runner_tool_missing",
            json!({"requirements":{"iq":50,"tool_capabilities":["test:absent/v1"]}}),
            json!({"code":"no_route","detail":{"reason":"missing_capability"},"message":"no route meets the request: missing_capability"}),
            Some(json!([{"code":"runner_unavailable","group":"settings"}])),
        ),
        (
            "task_missing",
            json!({"consumer":"unregistered-task"}),
            json!({"code":"unknown_consumer","detail":{"consumer":"unregistered-task"},"message":"no consumer \"unregistered-task\" is configured"}),
            Some(json!([{"code":"task_missing","group":"not_found"}])),
        ),
    ] {
        let mut request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}});
        request
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let (frame, reply) = route.call("route.select", &request).await;
        assert_eq!(frame, FrameType::Error, "{scenario}: {reply}");
        let stripped = match causes {
            Some(expected) => paired(scenario, reply, expected, false),
            None => reply,
        };
        assert_eq!(stripped, old, "{scenario}");
    }
    let foreign = harness.bind(reserved("example-foreign-owner"), None).await;
    let (frame, reply) = foreign
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    let old = paired(
        "task_not_allowed",
        reply,
        json!([{"code":"task_not_allowed","group":"permission"}]),
        false,
    );
    assert_eq!(old["code"], "consumer_not_owned");
    assert_eq!(old["detail"], json!({"consumer":fixture::SUMMARY}));
}

fn old_context() -> Value {
    let routes: Vec<_> = [
        "example-provider/model-a",
        "example-provider/model-b",
        "example-subscription/model-c",
        "example-subscription/model-d",
    ]
    .into_iter()
    .map(|route| json!({"routeKey":route, "reason":"context_too_small"}))
    .collect();
    json!({"code":"no_route","detail":{
        "reason":"context_too_small", "rejected":routes,
        "blockingCauses":[{"adequateRoutes":[],"count":4,"reason":"context_too_small","routes":routes}],
    },"message":"no route meets the request: context_too_small: no admissible model route for requirements"})
}

#[test]
fn media_cause_names_only_translatable_kinds() {
    for kind in [
        "transcribe",
        "stream_transcribe",
        "synthesize",
        "image",
        "video",
        "realtime",
    ] {
        let cause = crate::causes::selection::engine_unavailable(kind).unwrap();
        assert_eq!(json!(cause)["values"], json!({"kind":kind}));
    }
    let unknown = crate::causes::selection::engine_unavailable("future_kind").unwrap();
    assert_eq!(
        json!(unknown),
        json!({"code":"engine_unavailable","group":"other"})
    );
}

#[test]
fn selection_causes_have_canonical_bytes() {
    use crate::causes::{local_cause, registered_list, selection as facts};
    let codes = [
        ("provider_verification_required", "provider"),
        ("quota_exhausted", "limit"),
        ("quota_reserved", "settings"),
        ("concurrent_limit", "limit"),
        ("reset_in_progress", "wait"),
        ("paid_use_not_allowed", "permission"),
        ("quality_unavailable", "other"),
        ("required_feature_missing", "input"),
        ("prompt_too_large", "limit"),
        ("no_suitable_model", "other"),
        ("runner_unavailable", "settings"),
        ("model_missing", "not_found"),
        ("model_retired", "provider"),
        ("effort_unavailable", "input"),
        ("model_choice_invalid", "settings"),
        ("model_paused", "wait"),
        ("engine_unavailable", "other"),
        ("task_missing", "not_found"),
        ("task_not_allowed", "permission"),
        ("project_provider_not_allowed", "settings"),
        ("project_provider_rule_unusable", "settings"),
    ];
    assert_eq!(facts::DEFINITIONS.len(), codes.len());
    for (code, group) in codes {
        let definition = facts::DEFINITIONS
            .iter()
            .find(|def| def.code == code)
            .unwrap();
        let cause = local_cause(definition, []).unwrap();
        cause.check().unwrap();
        registered_list().allows(&cause).unwrap();
        assert_eq!(
            serde_json::to_string(&cause).unwrap(),
            format!(r#"{{"code":"{code}","group":"{group}"}}"#)
        );
    }
    let denied = facts::for_provider(
        &facts::PROJECT_PROVIDER_NOT_ALLOWED,
        Some("example:gateway"),
    )
    .unwrap();
    registered_list().allows(&denied).unwrap();
    assert_eq!(
        serde_json::to_string(&denied).unwrap(),
        r#"{"code":"project_provider_not_allowed","group":"settings","values":{"provider":{"id":"example:gateway"}}}"#
    );
    for (reset, body) in [
        (
            9_007_199_254_740_991,
            r#"{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":"example"},"when":9007199254740991}}"#,
        ),
        (
            9_007_199_254_740_992,
            r#"{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":"example"}}}"#,
        ),
        (
            999,
            r#"{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":"example"}}}"#,
        ),
    ] {
        let cause = facts::quota_exhausted(Some("example"), Some(reset), 1_000).unwrap();
        cause.check().unwrap();
        registered_list().allows(&cause).unwrap();
        assert_eq!(serde_json::to_string(&cause).unwrap(), body);
    }
    let cause = facts::timed(&facts::CONCURRENT_LIMIT, None, Some(1_750), 1_000).unwrap();
    cause.check().unwrap();
    registered_list().allows(&cause).unwrap();
    assert_eq!(
        serde_json::to_string(&cause).unwrap(),
        r#"{"code":"concurrent_limit","group":"limit","values":{"delay":750}}"#
    );
}
