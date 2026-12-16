use std::{collections::BTreeSet, sync::Arc};

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::billing::{BillingPlane, BillingRate};
use subc_protocol::FrameType;

use super::super::{
    conformance_tests::{reserved, Harness, Route},
    runners::DescribeCache,
};
use crate::{
    broca_credentials::BrocaCredentials,
    fusiform_catalog::{decode_catalog_get, PlaneCatalog},
};

const RUNNER: &str = "thalamus-harness";
const SOL: &str = "gpt-6.2-sol";
const OPUS: &str = "claude-opus-5-5";
// Read the plan at the capture's date, before its model rates expire.
const NOW: u64 = 1_795_996_800_000;
const REQUESTED_TIERS: [&str; 2] = ["fast", "ultrafast"];

const DESCRIBES: [(&str, &str, &str); 2] = [
    (
        "opencode2",
        include_str!("../../../fixtures/thalamus-speed-choice-v1/role.describe-opencode2.json"),
        include_str!("../../../fixtures/thalamus-describe-530d6c9f9/role-describe-opencode2.json"),
    ),
    (
        "pi",
        include_str!("../../../fixtures/thalamus-speed-choice-v1/role.describe-pi.json"),
        include_str!("../../../fixtures/thalamus-describe-530d6c9f9/role-describe-pi.json"),
    ),
];

fn setup() -> Arc<Harness> {
    let harness = Harness::new("thalamus-speed");
    let facts = [("openai", SOL, "chatgpt"), ("anthropic", OPUS, "oauth")].map(
        |(provider, model, method)| {
            let mut fact = crate::tests::fact(provider, model);
            fact.auth_methods = Some(vec![method.into()]);
            fact.login_methods_documented = true;
            fact.billing_plane = Some(BillingPlane {
                provider_id: provider.into(),
                auth_method: method.into(),
                kind: "quota_proxy".into(),
                selection_reason: "fixture subscription".into(),
                rates: [("rate.output".into(), BillingRate::Priced { rate: 10.0 })].into(),
            });
            fact
        },
    );
    harness.install_facts(&facts);
    let catalog = json!({"catalog_version": 1, "resolved_at_ms": NOW, "models": {
        (format!("openai/{SOL}")): {"existence": "present", "capability.tool_call": true},
        (format!("anthropic/{OPUS}")): {"existence": "present", "capability.tool_call": true},
    }});
    let snapshot = decode_catalog_get(catalog.to_string()).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();

    let mut credentials = BrocaCredentials::default();
    credentials.wire_apis = [
        (format!("openai/{SOL}"), "openai.chatgpt_responses".into()),
        (format!("anthropic/{OPUS}"), "anthropic.messages".into()),
    ]
    .into();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts).with_wire_apis(&credentials.wire_apis),
    );
    credentials.catalog_snapshot = Some(snapshot);
    let prices: Value = serde_json::from_str(include_str!(
        "../../../fixtures/fusiform-plan-prices-64bce392.json"
    ))
    .unwrap();
    credentials.publish_plan_prices(&prices["plan.prices — current model speed tiers"]["response"]);
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module": RUNNER, "via_vault": true}]);
        for provider in ["openai", "anthropic"] {
            config["providers"][provider]["subscription"] = json!(true);
        }
    });
    harness
}

fn credential_id(provider: &str) -> String {
    format!("thalamus-speed-{provider}")
}

fn publish_inputs(harness: &Harness, plan: &str, describe: &str) {
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: format!("thalamus-speed-{plan}"),
            credentials: [("openai", "chatgpt", plan), ("anthropic", "oauth", "max")]
                .map(|(provider, method, plan)| ListedCredential {
                    id: credential_id(provider),
                    account_id: Some(format!("thalamus-speed-{provider}-account")),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec![provider.into()],
                    serves: vec![provider.into()],
                    credential_type: "oauth".into(),
                    auth_method: Some(method.into()),
                    plan_tier: Some(plan.into()),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        },
        NOW,
    );
    let hello: Value = serde_json::from_str(include_str!(
        "../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
    ))
    .unwrap();
    let modules = json!([{"module_id": RUNNER, "state": "running", "nonce_verified": true,
        "role_declarations": {"routing/v1": {"runner": hello}}}]);
    let mut cache = DescribeCache::default();
    assert_eq!(
        cache.catalog(
            &modules,
            &harness.operator_config().v1_runners(),
            &mut credentials,
            NOW as i64
        ),
        BTreeSet::from([RUNNER.to_owned()])
    );

    let mut reply: Value = serde_json::from_str(describe).unwrap();
    // The Speed captures omit the opt-in serves list. Supply only the fixture
    // models routing would read from a `serves: true` reply, leaving tier facts intact.
    reply["serves"] = json!({"generation": "thalamus-speed-fixture", "harnesses": {
        "opencode2": [{"provider": "openai", "models": [SOL]}],
        "pi": [{"provider": "openai", "models": [SOL]}],
        "claude-code": [{"provider": "anthropic", "models": [OPUS]}],
        "antigravity": [],
    }});
    assert!(cache.reply(RUNNER, Some(&reply), &mut credentials, NOW as i64));
}

#[tokio::test]
async fn head_choices_lists_thalamus_speed_only_on_supported_wires() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup();
    let caller = harness.bind(reserved("occipital"), None).await;
    for (described, enabled, _) in DESCRIBES {
        publish_inputs(&harness, "pro_200", enabled);
        // Either describe body feeds the same module-wide tier cache.
        for (selected, provider, model, levels) in [
            (
                "opencode2",
                "openai",
                SOL,
                json!(["fast", "standard", "ultrafast"]),
            ),
            (
                "pi",
                "openai",
                SOL,
                json!(["fast", "standard", "ultrafast"]),
            ),
            ("claude-code", "anthropic", OPUS, json!(["standard"])),
        ] {
            let (kind, reply) = caller
                .call(
                    "route.head_choices",
                    &json!({
                        "runner_module": RUNNER, "harness": selected,
                    }),
                )
                .await;
            let case = format!("{described} describe / {selected} picker / {provider}/{model}");
            assert_eq!(kind, FrameType::Response, "{case}: {reply}");
            let choice = reply["result"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["provider"] == provider && row["model"] == model)
                .unwrap_or_else(|| panic!("missing {case}: {reply}"));
            assert_eq!(choice["billing"], "subscription", "{case}");
            assert_eq!(choice["service_tiers"], levels, "{case}");
        }
    }
}

async fn assert_admitted_tier(
    runner: &Route,
    case: &str,
    provider: &str,
    model: &str,
    requested: &str,
    expected: &str,
) {
    let id = format!("speed-{case}-{provider}-{requested}");
    let (kind, reply) = runner
        .call(
            "route.account_for",
            &json!({
                "provider": provider, "model": model, "service_tier": requested,
                "conversation_key": id, "admission_id": id,
            }),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{id}: {reply}");
    assert_eq!(
        reply["result"]["account"]["credential_id"],
        credential_id(provider),
        "{id}"
    );
    assert_eq!(reply["result"]["service_tier_chosen"], expected, "{id}");
}

#[tokio::test]
async fn account_for_honors_thalamus_speed_when_the_plan_offers_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup();
    let runner = harness.bind(reserved(RUNNER), None).await;
    for (described, enabled, _) in DESCRIBES {
        // The unresolved `pro` plan key in the capture names neither speed;
        // the specific Pro 200 plan names both for GPT-6.2 Sol.
        for plan in ["pro_200", "pro"] {
            publish_inputs(&harness, plan, enabled);
            let case = format!("{described}-{plan}");
            for requested in REQUESTED_TIERS {
                let expected = if plan == "pro_200" {
                    requested
                } else {
                    "standard"
                };
                assert_admitted_tier(&runner, &case, "openai", SOL, requested, expected).await;
            }
        }
        assert_admitted_tier(&runner, described, "anthropic", OPUS, "fast", "standard").await;
    }
}

#[tokio::test]
async fn account_for_thalamus_steps_down_to_fast_on_plus() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup();
    let runner = harness.bind(reserved(RUNNER), None).await;
    for (described, enabled, _) in DESCRIBES {
        publish_inputs(&harness, "plus", enabled);
        assert_admitted_tier(&runner, described, "openai", SOL, "ultrafast", "fast").await;
    }
}

#[tokio::test]
async fn account_for_thalamus_uses_standard_before_the_speed_declaration() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup();
    let runner = harness.bind(reserved(RUNNER), None).await;
    for (described, _, before) in DESCRIBES {
        publish_inputs(&harness, "pro_200", before);
        for requested in REQUESTED_TIERS {
            assert_admitted_tier(&runner, described, "openai", SOL, requested, "standard").await;
        }
        assert_admitted_tier(&runner, described, "anthropic", OPUS, "fast", "standard").await;
    }
}
