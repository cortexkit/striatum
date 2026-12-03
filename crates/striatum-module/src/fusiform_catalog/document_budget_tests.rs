//! Fusiform document-budget reader check: `catalog.get` model rows may now
//! carry `limit.document_bytes_per_request`, the combined size of all file
//! inputs in one request. Routing keeps no such bound, so the fact must pass
//! through the live intake without changing anything routing derives.
//!
//! The three single-model samples only prove a reply carrying the fact parses
//! and its route stays accounted for: those fact-filtered rows carry no
//! `existence`, so no fact row decodes and the route waits in `retained`. The
//! `openai-gpt-6.1-sol` reply is a full row (`existence: present` beside the
//! new fact) and proves the decoded facts themselves are unchanged. See
//! `fixtures/document-budget-v1/` and `fixtures/IMPORTED.md`.

use super::decode::CatalogPage;
use super::CatalogSnapshot;
use serde_json::Value;
use std::sync::Arc;

/// The newly added fact under test.
const NEW_FACT: &str = "limit.document_bytes_per_request";

/// The same per-page read the live catalog refresh runs on every `catalog.get`
/// reply (`FusiformCatalogConsumer::catalog_get`), finished into a snapshot.
fn live_intake(label: &str, bytes: &[u8]) -> Arc<CatalogSnapshot> {
    CatalogPage::read(bytes, true)
        .unwrap_or_else(|error| panic!("{label}: live intake reads the reply: {error}"))
        .finish()
        .unwrap_or_else(|error| panic!("{label}: live intake finishes the snapshot: {error}"))
}

/// Remove the new fact from every model row, returning the stripped reply and
/// how many rows carried it.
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
/// loaded model facts, login methods, speed twins, rates, unreadable-entry
/// warnings, retirements, grades, and wire facts.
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

/// Feed one fact-filtered sample through the live intake, then the same reply
/// with the new fact removed, and require identical snapshots. This only
/// proves the reply parses and the route stays accounted for: without
/// `existence` no fact row decodes, so the route waits in `retained`.
/// `carries_new_fact` names whether the fixture row holds the fact, so the
/// comparison cannot pass on a fixture that never carried it.
fn check_filtered_sample(route: &str, bytes: &[u8], carries_new_fact: bool) {
    let payload: Value = serde_json::from_slice(bytes)
        .unwrap_or_else(|error| panic!("{route}: fixture is JSON: {error}"));
    let row = payload["models"][route]
        .as_object()
        .unwrap_or_else(|| panic!("{route}: fixture names its model row"));
    if carries_new_fact {
        assert_eq!(
            row.get(NEW_FACT),
            Some(&Value::from(50_000_000u64)),
            "{route}: fixture must carry the new fact under test"
        );
    } else {
        assert!(
            !row.contains_key(NEW_FACT),
            "{route}: fixture must pin the shape without the new fact"
        );
    }
    let (provider, model) = route
        .split_once('/')
        .expect("sample route is provider/model");

    let with_fact = live_intake(route, bytes);
    // The route survives intake with the unrecognised fact present: the row
    // cannot decode without `existence`, so the refresh keeps it in `retained`
    // instead of treating an unreadable entry as evidence the model is gone.
    assert!(
        with_fact
            .retained
            .contains(&(provider.to_owned(), model.to_owned())),
        "{route}: model route is retained after intake"
    );

    let (stripped, removed) = strip_new_fact(&payload);
    assert_eq!(
        removed,
        usize::from(carries_new_fact),
        "{route}: stripping must remove the fact exactly where the fixture carries it"
    );
    let without_fact = live_intake(route, &stripped);
    assert_derivations_equal(route, &with_fact, &without_fact);
}

#[test]
fn document_budget_fact_leaves_gpt_6_2_sol_intake_unchanged() {
    check_filtered_sample(
        "openai/gpt-6.2-sol",
        include_bytes!("../../fixtures/document-budget-v1/openai-gpt-6.2-sol.json"),
        true,
    );
}

#[test]
fn replies_without_the_fact_decode_unchanged() {
    check_filtered_sample(
        "openai/gpt-5.4-mini",
        include_bytes!("../../fixtures/document-budget-v1/openai-gpt-5.4-mini.json"),
        false,
    );
    check_filtered_sample(
        "anthropic/claude-opus-5-5",
        include_bytes!("../../fixtures/document-budget-v1/anthropic-claude-opus-5-5.json"),
        false,
    );
}

#[test]
fn document_budget_fact_leaves_full_row_facts_unchanged() {
    let route = "openai/gpt-6.1-sol";
    let bytes = include_bytes!("../../fixtures/document-budget-v1/openai-gpt-6.1-sol.json");
    let payload: Value = serde_json::from_slice(bytes).expect("full-row fixture is JSON");
    let models = payload["models"]
        .as_object()
        .expect("full-row fixture has model rows");
    // The fixture must really exercise the new fact on a decoded row, or the
    // comparison below would pass on rows that never carried it.
    let carriers: Vec<&str> = models
        .iter()
        .filter(|(_, row)| row.get("existence").is_some() && row.get(NEW_FACT).is_some())
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(
        carriers,
        [route],
        "full-row fixture must decode one row carrying the new fact"
    );

    let with_fact = live_intake(route, bytes);
    // Unlike the fact-filtered samples, this row decodes: the model carrying
    // the new fact must be present in the loaded facts, not only retained.
    for carrier in &carriers {
        assert!(
            with_fact.model(carrier).is_some(),
            "{carrier}: row carrying the new fact is present in facts after intake"
        );
    }

    let (stripped, removed) = strip_new_fact(&payload);
    assert_eq!(
        removed,
        carriers.len(),
        "{route}: stripping must remove the fact exactly where the fixture carries it"
    );
    let without_fact = live_intake(route, &stripped);
    assert_derivations_equal(route, &with_fact, &without_fact);
}
