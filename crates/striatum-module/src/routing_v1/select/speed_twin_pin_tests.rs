use std::sync::Arc;

use cortexkit_claustrum_client::ScopedCredentialListing;
use cortexkit_role_routing::errors::RefusalCode;
use cortexkit_test_support::ScratchDir;
use serde_json::json;
use striatum_core::{FactSource, RouteStateStore};
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

use super::*;
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    fireworks_service_levels_tests::{snapshot, BASE, PROVIDER, SPOT},
    CatalogSnapshot,
};
use crate::routing_v1::runners::{parse_declaration, DescribeCache};

#[test]
fn fireworks_spot_twin_survives_reload_and_pins_base_with_effort() {
    let scratch = ScratchDir::new("fireworks-spot-twin");
    let descriptor = dev_descriptor(
        "spot-twin",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let snapshot = snapshot();
    {
        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        // Both models need scores to qualify for the picker. Catalog import
        // supplies their actual capabilities and the twin relationship.
        for model in [BASE, SPOT] {
            store
                .upsert_fact(&crate::tests::fact(PROVIDER, model), FactSource::Override)
                .unwrap();
        }
        apply_mapped_catalog(&store, &snapshot, None, Some(PROVIDER)).unwrap();
    }
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    let catalog = store.get_selection_catalog().unwrap();
    let facts = &catalog.facts;
    let row = |model| {
        facts
            .iter()
            .find(|row| row.provider_id == PROVIDER && row.model_id == model)
            .expect("imported model must survive reopening the store")
    };
    assert!(row(BASE).mode_of.is_none());
    let twin = row(SPOT)
        .mode_of
        .as_ref()
        .expect("stored Spot relationship");
    assert_eq!((twin.model_id.as_str(), twin.mode.as_str()), (BASE, "spot"));

    let pin = format!("{PROVIDER}/{SPOT}:max");
    let request: SelectRequest = serde_json::from_value(json!({
        "consumer":"mason", "requirements":{"iq":30}, "pin":pin
    }))
    .unwrap();
    let targets = BTreeMap::new();
    let mut matching = request.clone();
    let tier = resolve(&mut matching, &mut None, facts, &targets).unwrap();
    assert_eq!(tier.as_ref().map(ServiceTier::as_str), Some("spot"));
    assert_eq!(matching.service_tier, tier);
    assert_eq!(matching.pin, Some(format!("{PROVIDER}/{BASE}:max")));

    let mut conflicting = request.with_service_tier(ServiceTier::Standard);
    let refusal = resolve(&mut conflicting, &mut None, facts, &targets).unwrap_err();
    assert_eq!(refusal.code, RefusalCode::InvalidRequest);
    assert_eq!(refusal.detail["field"], "service_tier");
    for text in [pin.as_str(), "spot", "standard"] {
        assert!(refusal.message.contains(text), "{refusal}");
    }
    assert_eq!(conflicting.pin.as_deref(), Some(pin.as_str()));

    assert_only_base_is_listed(&store, snapshot);
}

fn assert_only_base_is_listed(store: &SqliteRouteStateStore, snapshot: Arc<CatalogSnapshot>) {
    const RUNNER: &str = "fixture-runner";
    let scratch = ScratchDir::new("fireworks-model-list");
    let config_path = scratch.path().join("routing.jsonc");
    crate::test_config::write(
        &config_path,
        json!({"runners":[{"module":RUNNER}]}).to_string(),
    )
    .unwrap();
    let config = crate::config_overrides::settle_live_config(&config_path);
    let now = crate::now_ms();
    let mut credentials = BrocaCredentials::default();
    credentials.catalog_snapshot = Some(snapshot);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "fireworks-model-list".into(),
            ..Default::default()
        },
        now,
    );
    credentials.runner_declarations.insert(
        RUNNER.into(),
        parse_declaration(&json!({"runner":{"follows_account_choice":false}}))
            .unwrap()
            .unwrap(),
    );
    assert!(DescribeCache::default().reply(
        RUNNER,
        Some(&json!({"capabilities":["serves"], "serves":{
            "generation":"fireworks-model-list",
            "entries":[{"provider":PROVIDER,"models":[BASE, SPOT],"login":"none"}]
        }})),
        &mut credentials,
        now as i64,
    ));

    let reply =
        crate::head_choices::choices_for_harness(store, &config, &credentials, RUNNER, None)
            .unwrap();
    let models = reply["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{reply}");
    assert_eq!(
        (models[0]["provider"].as_str(), models[0]["model"].as_str()),
        (Some(PROVIDER), Some(BASE))
    );
}
