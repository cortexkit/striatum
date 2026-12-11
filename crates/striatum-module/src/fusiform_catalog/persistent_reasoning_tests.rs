//! Fusiform persistent-reasoning reader check: a `catalog.get` model row may
//! now carry `capability.persistent_reasoning`, a sourced true-only capability
//! for GPT-6.3 Astra. Routing keeps no such fact, so the row must pass through
//! the live intake without changing anything routing derives.
//!
//! The sample is the fact-filtered Astra reply from the producer's
//! `served-payloads.json` capture: the row carries only the new fact and no
//! `existence`, so no fact row decodes and the route waits in `retained`. The
//! comparison below proves the reply parses, the route stays accounted for,
//! and removing the new fact changes nothing. See
//! `fixtures/persistent-reasoning-v1/` and `fixtures/IMPORTED.md`.

use super::decode::CatalogPage;
use super::CatalogSnapshot;
use serde_json::Value;
use std::sync::Arc;

/// The newly added fact under test.
const NEW_FACT: &str = "capability.persistent_reasoning";

const ROUTE: &str = "openai/gpt-6.3-astra";

/// The same per-page read the live catalog refresh runs on every `catalog.get`
/// reply (`FusiformCatalogConsumer::catalog_get`), finished into a snapshot.
fn live_intake(label: &str, bytes: &[u8]) -> Arc<CatalogSnapshot> {
    CatalogPage::read(bytes, true)
        .unwrap_or_else(|error| panic!("{label}: live intake reads the reply: {error}"))
        .finish()
        .unwrap_or_else(|error| panic!("{label}: live intake finishes the snapshot: {error}"))
}

/// Remove the new fact from every model row, returning the stripped reply and
/// how many rows carried it. The `fact_overrides` disclosure list stays as
/// served: routing never consumes disclosures, only model-row facts.
fn strip_new_fact(payload: &Value) -> (Vec<u8>, usize) {
    let mut stripped = payload.clone();
    let mut removed = 0;
    for row in stripped["models"]
        .as_object_mut()
        .expect("reply has model rows")
        .values_mut()
    {
        if row
            .as_object_mut()
            .expect("model row is an object")
            .remove(NEW_FACT)
            .is_some()
        {
            removed += 1;
        }
    }
    (
        serde_json::to_vec(&stripped).expect("stripped reply serializes"),
        removed,
    )
}

/// Every derivation the intake produces must match with and without the fact:
/// loaded model facts, login methods, efforts, rates, input modalities,
/// unreadable-entry warnings, retirements, grades, and wire facts.
#[allow(clippy::too_many_lines)]
fn assert_derivations_equal(
    label: &str,
    with_fact: &CatalogSnapshot,
    without_fact: &CatalogSnapshot,
) {
    assert_eq!(
        with_fact.facts, without_fact.facts,
        "{label}: loaded model facts are identical"
    );
    assert_eq!(
        with_fact
            .facts
            .iter()
            .map(|fact| (
                fact.provider_id.clone(),
                fact.model_id.clone(),
                fact.auth_methods.clone(),
                fact.login_methods_documented
            ))
            .collect::<Vec<_>>(),
        without_fact
            .facts
            .iter()
            .map(|fact| (
                fact.provider_id.clone(),
                fact.model_id.clone(),
                fact.auth_methods.clone(),
                fact.login_methods_documented
            ))
            .collect::<Vec<_>>(),
        "{label}: login methods are identical"
    );
    assert_eq!(
        with_fact
            .facts
            .iter()
            .map(|fact| (
                fact.provider_id.clone(),
                fact.model_id.clone(),
                fact.reasoning_efforts.clone(),
                fact.catalog_efforts.clone(),
            ))
            .collect::<Vec<_>>(),
        without_fact
            .facts
            .iter()
            .map(|fact| (
                fact.provider_id.clone(),
                fact.model_id.clone(),
                fact.reasoning_efforts.clone(),
                fact.catalog_efforts.clone(),
            ))
            .collect::<Vec<_>>(),
        "{label}: published efforts are identical"
    );
    assert_eq!(
        with_fact.input_modalities(ROUTE),
        without_fact.input_modalities(ROUTE),
        "{label}: input modalities are identical"
    );
    assert_eq!(
        with_fact.speed_twin_ids().collect::<Vec<_>>(),
        without_fact.speed_twin_ids().collect::<Vec<_>>(),
        "{label}: speed twins are identical"
    );
    assert_eq!(
        with_fact.rates, without_fact.rates,
        "{label}: rates are identical"
    );
    assert_eq!(
        with_fact.retained, without_fact.retained,
        "{label}: unreadable-entry warnings are identical"
    );
    assert_eq!(
        with_fact.decommissioned, without_fact.decommissioned,
        "{label}: retirements are identical"
    );
    assert_eq!(
        with_fact.grades, without_fact.grades,
        "{label}: operator grades are identical"
    );
    assert_eq!(
        with_fact.media_grades, without_fact.media_grades,
        "{label}: media grades are identical"
    );
    assert_eq!(
        with_fact.media_rates, without_fact.media_rates,
        "{label}: media rates are identical"
    );
    assert_eq!(
        with_fact.audio_input_prices, without_fact.audio_input_prices,
        "{label}: audio input prices are identical"
    );
    assert_eq!(
        with_fact.video_facts, without_fact.video_facts,
        "{label}: video facts are identical"
    );
    assert_eq!(
        with_fact.wire_apis, without_fact.wire_apis,
        "{label}: wire families are identical"
    );
    assert_eq!(
        with_fact.wire_api_models, without_fact.wire_api_models,
        "{label}: wire endpoints are identical"
    );
    assert_eq!(
        with_fact.model_kinds, without_fact.model_kinds,
        "{label}: model kinds are identical"
    );
    assert_eq!(
        with_fact.quality_scores, without_fact.quality_scores,
        "{label}: quality scores are identical"
    );
    assert_eq!(
        with_fact.cursor, without_fact.cursor,
        "{label}: cursor is identical"
    );
    assert_eq!(
        with_fact, without_fact,
        "{label}: whole snapshots are identical"
    );
}

#[test]
fn persistent_reasoning_fact_leaves_astra_intake_unchanged() {
    let bytes = include_bytes!("../../fixtures/persistent-reasoning-v1/openai-gpt-6.3-astra.json");
    let payload: Value = serde_json::from_slice(bytes).expect("astra fixture is JSON");
    let row = payload["models"][ROUTE]
        .as_object()
        .unwrap_or_else(|| panic!("{ROUTE}: fixture names its model row"));
    // The fixture must really carry the new fact under test, or the
    // comparison below would pass on a row that never had it.
    assert_eq!(
        row.get(NEW_FACT),
        Some(&Value::from(true)),
        "{ROUTE}: fixture must carry the new fact under test"
    );
    // The reply documents the row's login methods for both auth methods.
    let login_methods = payload["login_methods"]
        .as_array()
        .expect("astra fixture names login methods");
    assert_eq!(login_methods.len(), 1, "astra fixture names one login row");
    assert_eq!(
        login_methods[0]["model"],
        Value::from(ROUTE),
        "astra login row names the model"
    );
    let mut served: Vec<&str> = login_methods[0]["auth_methods"]
        .as_array()
        .expect("astra login row names auth methods")
        .iter()
        .map(|method| method.as_str().expect("auth method is a string"))
        .collect();
    served.sort_unstable();
    assert_eq!(served, ["apikey", "chatgpt"]);

    let with_fact = live_intake(ROUTE, bytes);
    // The row cannot decode without `existence`, so the refresh keeps it in
    // `retained` instead of treating an unreadable entry as evidence the
    // model is gone.
    assert!(
        with_fact
            .retained
            .contains(&("openai".to_owned(), "gpt-6.3-astra".to_owned())),
        "{ROUTE}: model route is retained after intake"
    );

    let (stripped, removed) = strip_new_fact(&payload);
    assert_eq!(
        removed, 1,
        "{ROUTE}: stripping must remove the fact exactly where the fixture carries it"
    );
    let without_fact = live_intake(ROUTE, &stripped);
    assert_derivations_equal(ROUTE, &with_fact, &without_fact);

    // The non-paged decode path used by the served-payload reader matrix must
    // agree as well: the reply with and without the model-row fact decodes
    // identically. The `fact_overrides` disclosure stays as served in both;
    // routing never consumes disclosures, only model-row facts.
    let direct_with = super::decode_catalog_get(bytes)
        .unwrap_or_else(|error| panic!("{ROUTE}: direct decode reads the reply: {error}"));
    let direct_without = super::decode_catalog_get(&stripped)
        .unwrap_or_else(|error| panic!("{ROUTE}: direct decode reads the stripped reply: {error}"));
    assert_derivations_equal(ROUTE, &direct_with, &direct_without);
    assert_derivations_equal(ROUTE, &with_fact, &direct_with);
}
