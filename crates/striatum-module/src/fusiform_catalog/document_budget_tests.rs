//! Fusiform document-budget reader check: `catalog.get` model rows may now
//! carry `limit.document_bytes_per_request`, the combined size of all file
//! inputs in one request. Routing keeps no such bound, so the fact must pass
//! through the live intake without changing anything routing derives. The
//! fixtures are single-model replies copied byte for byte from the Fusiform
//! document-budget samples (see `fixtures/document-budget-v1/` and
//! `fixtures/IMPORTED.md`); only the gpt-6.2-sol row carries the new fact.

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

/// Feed one fixture through the live intake, then feed the same reply with the
/// new fact removed from every model row, and require identical derivations.
/// `carries_new_fact` names whether the fixture row holds the fact, so the
/// comparison cannot pass on a fixture that never carried it.
fn check_sample(route: &str, bytes: &[u8], carries_new_fact: bool) {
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
    // The row survives intake with the unrecognised fact present. These
    // fact-filtered rows carry no `existence`, so no fact row decodes; the
    // route then waits in `retained`, which keeps the refresh from treating an
    // unreadable entry as evidence the model is gone.
    assert!(
        with_fact.model(route).is_some()
            || with_fact
                .retained
                .contains(&(provider.to_owned(), model.to_owned())),
        "{route}: model is present after intake"
    );

    let mut stripped = payload.clone();
    let mut removed = 0;
    for row in stripped["models"]
        .as_object_mut()
        .expect("fixture has model rows")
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
    assert_eq!(
        removed,
        usize::from(carries_new_fact),
        "{route}: stripping must remove the fact exactly where the fixture carries it"
    );
    let without_fact = live_intake(
        route,
        &serde_json::to_vec(&stripped).expect("stripped reply serializes"),
    );

    assert_eq!(
        with_fact.facts, without_fact.facts,
        "{route}: loaded model facts are identical"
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
        "{route}: login methods are identical"
    );
    assert_eq!(
        with_fact.speed_twin_ids().collect::<Vec<_>>(),
        without_fact.speed_twin_ids().collect::<Vec<_>>(),
        "{route}: speed twins are identical"
    );
    assert_eq!(
        with_fact.rates, without_fact.rates,
        "{route}: rates are identical"
    );
    assert_eq!(
        with_fact.retained, without_fact.retained,
        "{route}: unreadable-entry warnings are identical"
    );
    assert_eq!(
        with_fact.decommissioned, without_fact.decommissioned,
        "{route}: retirements are identical"
    );
    assert_eq!(
        with_fact.grades, without_fact.grades,
        "{route}: operator grades are identical"
    );
    assert_eq!(
        with_fact.media_grades, without_fact.media_grades,
        "{route}: media grades are identical"
    );
    assert_eq!(
        with_fact.media_rates, without_fact.media_rates,
        "{route}: media rates are identical"
    );
    assert_eq!(
        with_fact.audio_input_prices, without_fact.audio_input_prices,
        "{route}: audio input prices are identical"
    );
    assert_eq!(
        with_fact.video_facts, without_fact.video_facts,
        "{route}: video facts are identical"
    );
    assert_eq!(
        with_fact.wire_apis, without_fact.wire_apis,
        "{route}: wire families are identical"
    );
    assert_eq!(
        with_fact.wire_api_models, without_fact.wire_api_models,
        "{route}: wire endpoints are identical"
    );
    assert_eq!(
        with_fact.model_kinds, without_fact.model_kinds,
        "{route}: model kinds are identical"
    );
    assert_eq!(
        with_fact.quality_scores, without_fact.quality_scores,
        "{route}: quality scores are identical"
    );
    assert_eq!(
        with_fact.cursor, without_fact.cursor,
        "{route}: cursor is identical"
    );
    assert_eq!(
        with_fact, without_fact,
        "{route}: whole snapshots are identical"
    );
}

#[test]
fn document_budget_fact_leaves_gpt_6_2_sol_intake_unchanged() {
    check_sample(
        "openai/gpt-6.2-sol",
        include_bytes!("../../fixtures/document-budget-v1/openai-gpt-6.2-sol.json"),
        true,
    );
}

#[test]
fn replies_without_the_fact_decode_unchanged() {
    check_sample(
        "openai/gpt-5.4-mini",
        include_bytes!("../../fixtures/document-budget-v1/openai-gpt-5.4-mini.json"),
        false,
    );
    check_sample(
        "anthropic/claude-opus-5-5",
        include_bytes!("../../fixtures/document-budget-v1/anthropic-claude-opus-5-5.json"),
        false,
    );
}
