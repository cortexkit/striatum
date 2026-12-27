use std::{collections::BTreeMap, sync::Arc};

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::concurrency_samples_tests::verify_samples;
use super::conformance_tests::{publish_runner_serves, reserved, Harness, Route};
use super::runners;
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    fireworks_service_levels_tests::{
        every_row, metered_catalog, BASE, PROVIDER, SAMPLES, SPOT, VARIANTS,
    },
};

const NOW: u64 = 1_800_000_000_000;
const RUNNER: &str = "tier-runner";
const WIRE: &str = "openai.chat_completions";
const ACCOUNT: &str = "example-account";
const KEY: &str = "apikey:example";
const UNPRICED: &str = "fast";
const PRICED: [&str; 4] = ["flex", "priority", "spot", "ultrafast"];

fn harness() -> Arc<Harness> {
    let harness = Harness::new("service-level-samples");
    harness.edit_config(|config| {
        config["consumers"] = json!({"mason":{"owner":"tier-owner", "mode":"demand"}});
        config["providers"][PROVIDER] = json!({"subscription":false, "pin_only":false});
        config["runners"] = json!([{"module":RUNNER,"via_vault":true}]);
    });
    let models: Vec<_> = [BASE, SPOT].into_iter().chain(VARIANTS).collect();
    // The catalog fixture supplies the model identities, rates and marks, not
    // quality scores. Seed scores so automatic selection can consider the base.
    let facts: Vec<_> = models
        .iter()
        .map(|model| crate::tests::fact(PROVIDER, model))
        .collect();
    harness.install_facts(&facts);
    let shared = harness.credentials();
    let snapshot = every_row(|_| {});
    apply_mapped_catalog(harness.store(), &snapshot, Some(&shared), Some(PROVIDER)).unwrap();
    let imported: Vec<_> = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .filter(|fact| fact.provider_id == PROVIDER)
        .collect();

    let mut credentials = shared.lock().unwrap();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "service-level-samples".into(),
            credentials: vec![ListedCredential {
                id: KEY.into(),
                account_id: Some(ACCOUNT.into()),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![PROVIDER.into()],
                credential_type: "apikey".into(),
                auth_method: Some("apikey".into()),
                ..Default::default()
            }],
            ..Default::default()
        },
        NOW,
    );
    credentials.publish_billing_catalog(metered_catalog(&snapshot, &imported));
    credentials.refresh_serving_methods(&Default::default(), &imported, NOW as i64, &[]);
    let levels: Vec<_> = PRICED.into_iter().chain([UNPRICED]).collect();
    credentials.runner_service_tiers.insert(
        RUNNER.into(),
        runners::service_tiers_from_describe(&json!({
            "capabilities":["service_tier"],
            "service_tiers":{},
            "service_tiers_by_provider":{PROVIDER:{WIRE:{"levels":levels,"served":"reported"}}},
        }))
        .unwrap(),
    );
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"service-level-samples", "entries":[{"provider":PROVIDER,"models":models}]}),
    );
    drop(credentials);
    harness
}

async fn capture(
    samples: &mut BTreeMap<String, Vec<u8>>,
    harness: &Harness,
    caller: &Route,
    stem: &str,
    method: &str,
    params: Value,
    expected_frame: FrameType,
) -> Value {
    let request = caller.request_frame(method, &params);
    samples.insert(format!("{stem}.request.json"), request.body.clone());
    let reply = harness.handle(request).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, expected_frame, "{stem}: {body}");
    if stem == "account-for-level-refused" {
        let expected = json!([{"code":"requested_speed_unavailable","group":"input"}]);
        let legacy = crate::causes::common::tests::paired(stem, body, expected.clone(), false);
        let raw = String::from_utf8(reply.body).unwrap();
        let extension = format!("\"causes\":{expected},");
        assert_eq!(raw.matches(&extension).count(), 1, "{raw}");
        samples.insert(
            format!("{stem}.reply.json"),
            raw.replacen(&extension, "", 1).into_bytes(),
        );
        return legacy;
    }
    samples.insert(format!("{stem}.reply.json"), reply.body);
    body
}

#[tokio::test]
async fn service_level_handler_samples_match_byte_for_byte() {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let harness = harness();
    let picker = harness.bind(reserved("occipital"), None).await;
    let consumer = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut samples = BTreeMap::new();

    let reply = capture(
        &mut samples,
        &harness,
        &picker,
        "head-choices",
        "route.head_choices",
        json!({"runner_module":RUNNER}),
        FrameType::Response,
    )
    .await;
    let models = reply["result"]["models"].as_array().expect("model choices");
    let mut listed: Vec<_> = models
        .iter()
        .map(|row| {
            assert_eq!(row["provider"], PROVIDER, "unexpected provider: {reply}");
            (
                row["model"].as_str().expect("model id"),
                row["pin_only"].as_bool().expect("pin_only flag"),
            )
        })
        .collect();
    listed.sort_unstable();
    let mut expected = vec![(BASE, false)];
    expected.extend(VARIANTS.map(|model| (model, true)));
    expected.sort_unstable();
    assert_eq!(
        listed, expected,
        "list the base once, hide its Spot twin, and list each variant as pin-only: {reply}"
    );
    let base = models.iter().find(|row| row["model"] == BASE).unwrap();
    assert_eq!(
        base["service_tiers"],
        json!(["flex", "priority", "spot", "standard", "ultrafast"]),
        "offer priced and permitted levels plus Standard, not unpriced Fast: {reply}"
    );

    let mut exact = json!({"consumer":"mason", "requirements":{"iq":30}});
    exact["pin"] = json!(format!("{PROVIDER}/{BASE}"));
    exact["service_tier"] = json!("spot");
    let mut paired = json!({"consumer":"mason", "requirements":{"iq":30}});
    paired["pin"] = json!(format!("{PROVIDER}/{SPOT}"));
    for (stem, params, chosen) in [
        ("select-level", exact, Some("spot")),
        ("select-paired-id", paired, Some("spot")),
        (
            "select-automatic",
            json!({"consumer":"mason", "requirements":{"iq":30}}),
            None,
        ),
    ] {
        let reply = capture(
            &mut samples,
            &harness,
            &consumer,
            stem,
            "route.select",
            params,
            FrameType::Response,
        )
        .await;
        let result = &reply["result"];
        assert_eq!(result["route"]["provider"], PROVIDER, "{stem}: {reply}");
        assert_eq!(
            result["route"]["model"], BASE,
            "{stem} should select the base model: {reply}"
        );
        assert_eq!(result.get("service_tier_chosen"), chosen.map(Value::from).as_ref(),
            "{stem} must report Spot for either pin and omit the level for automatic Standard: {reply}");
    }

    let reply = capture(
        &mut samples,
        &harness,
        &runner,
        "account-for-level",
        "route.account_for",
        json!({"provider":PROVIDER, "model":BASE, "service_tier":"spot",
            "conversation_key":"spot-call", "admission_id":"spot-call"}),
        FrameType::Response,
    )
    .await;
    assert_eq!(
        reply["result"]["service_tier_chosen"], "spot",
        "unbound admission keeps exact Spot: {reply}"
    );
    assert_eq!(reply["result"]["account"]["account_id"], ACCOUNT, "{reply}");
    assert_eq!(reply["result"]["account"]["credential_id"], KEY, "{reply}");

    // The variant has its own Standard rates but none for the requested level.
    let reply = capture(
        &mut samples,
        &harness,
        &runner,
        "account-for-level-refused",
        "route.account_for",
        json!({"provider":PROVIDER, "model":VARIANTS[0], "service_tier":"flex",
            "conversation_key":"flex-call", "admission_id":"flex-call"}),
        FrameType::Error,
    )
    .await;
    assert_eq!(
        reply["code"], "account_unservable",
        "exact Flex on the variant is permanently unavailable: {reply}"
    );
    assert_eq!(
        reply["detail"],
        json!({"reason":"requested_tier_unavailable"}),
        "report the unavailable exact level without a retry hint: {reply}"
    );

    let fixture_digest = format!("{:x}", Sha256::digest(SAMPLES.as_bytes()));
    assert!(
        include_str!("../../../../test-vectors/route-service-levels-v1/README.md")
            .contains(&fixture_digest),
        "README must identify the catalog fixture by its SHA-256: {fixture_digest}"
    );
    verify_samples(
        samples,
        "route-service-levels-v1",
        "UPDATE_ROUTE_SERVICE_LEVELS_VECTORS",
    );
}
