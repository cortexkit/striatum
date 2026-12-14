//! Fusiform charge-basis reader check: `plan.prices` replies may now carry a
//! top-level `charge_basis` list, one entry per (provider, sign-in method)
//! saying whether usage is `metered_api` or `subscription_included` as a
//! dated timeline (superseded entries carry `until_ms`; a missing pair means
//! unknown). Newer replies also carry the value in force at read time on each
//! plan row (an absent row member means unknown) and a top-level
//! `plan_charge_basis` timeline per (provider, tier). Routing derives plan
//! values, speed-tier entitlements, quota pools and concurrency caps from the
//! same reply but keeps no charge-basis fact, so a reply carrying any of these
//! members must decode exactly as it would without them.
//!
//! This test feeds the four imported samples through routing's real
//! `plan.prices` publication path and checks that everything routing derives
//! is identical with and without the members, then repeats the comparison for
//! a plan-row member built from the current read. Fixture provenance is in
//! `fixtures/IMPORTED.md`.

use std::collections::BTreeSet;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::Value;

use super::{build, decimal, price_row, unpriced_tiers};
use crate::account_quota::AccountQuotaState;
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::PlanConcurrencyCatalog;
use crate::{service_tiers, InjectedClock};

const CURRENT: &str = include_str!("../../fixtures/fusiform-charge-basis-0f7c2103/current.json");
const BEFORE_ENTRIES: &str =
    include_str!("../../fixtures/fusiform-charge-basis-0f7c2103/before-entries.json");
const AT_TRANSITION: &str =
    include_str!("../../fixtures/fusiform-charge-basis-0f7c2103/synthetic-at-transition.json");
const BEFORE_TRANSITION: &str =
    include_str!("../../fixtures/fusiform-charge-basis-0f7c2103/synthetic-before-transition.json");

// Inside every sample's review window, so per-model speed-tier review dates
// stay live on both sides of the comparison.
const NOW_MS: u64 = 1_797_300_000_000;

/// The live catalog refresh unwraps the tool envelope and requires a `prices`
/// array; run the recorded reply through that same wire decode first.
fn live_wire_decode(label: &str, bytes: &[u8]) -> Value {
    let reply = crate::quota_consumer::QuotaConsumer::decode_query_reply(bytes)
        .unwrap_or_else(|error| panic!("{label}: live wire decode reads the reply: {error}"));
    assert!(
        reply["prices"].is_array(),
        "{label}: live refresh requires a prices array"
    );
    let enveloped = serde_json::json!({"result": reply});
    let unwrapped = crate::quota_consumer::QuotaConsumer::decode_query_reply(
        &serde_json::to_vec(&enveloped).expect("envelope serializes"),
    )
    .unwrap_or_else(|error| panic!("{label}: live wire decode unwraps the envelope: {error}"));
    assert_eq!(
        unwrapped, reply,
        "{label}: enveloped and bare replies decode identically"
    );
    reply
}

/// Remove the top-level members under test, returning the stripped reply.
fn without_charge_basis(reply: &Value) -> Value {
    let mut stripped = reply.clone();
    let object = stripped
        .as_object_mut()
        .expect("plan.prices reply is an object");
    object.remove("charge_basis");
    object.remove("plan_charge_basis");
    stripped
}

/// Remove every charge-basis member under test: the top-level timelines and
/// any per-row value in force.
fn without_charge_basis_members(reply: &Value) -> Value {
    let mut stripped = without_charge_basis(reply);
    for row in stripped["prices"].as_array_mut().into_iter().flatten() {
        if let Some(object) = row.as_object_mut() {
            object.remove("charge_basis");
        }
    }
    stripped
}

fn published(prices: &Value) -> BrocaCredentials {
    let mut credentials = BrocaCredentials::default();
    credentials.publish_plan_prices(prices);
    credentials
}

fn plans(reply: &Value) -> Vec<(String, String)> {
    reply["prices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            Some((
                row["provider_id"].as_str()?.to_owned(),
                row["tier"].as_str()?.to_owned(),
            ))
        })
        .collect()
}

/// Every speed-tier mode the sample names, plus standard, which needs no row.
fn modes(reply: &Value) -> Vec<String> {
    let mut modes = BTreeSet::new();
    modes.insert("standard".to_owned());
    for entry in reply["service_tier_models"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if let Some(mode) = entry["mode"].as_str() {
            modes.insert(mode.to_owned());
        }
    }
    modes.into_iter().collect()
}

/// Every model the sample names for `provider`, from the per-model
/// speed-tier entries and the quota pools. Providers without a named model
/// fall back to an unlisted model so the plan-wide rate branch still runs.
fn models_for(reply: &Value, provider: &str) -> Vec<String> {
    let mut models = BTreeSet::new();
    for entry in reply["service_tier_models"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if entry["provider_id"] == provider {
            for model in entry["models"].as_array().into_iter().flatten() {
                if let Some(name) = model
                    .as_str()
                    .and_then(|model| model.split_once('/'))
                    .filter(|(prefix, name)| *prefix == provider && !name.trim().is_empty())
                    .map(|(_, name)| name)
                {
                    models.insert(name.to_owned());
                }
            }
        }
    }
    for pool in reply["quota_pools"].as_array().into_iter().flatten() {
        if pool["provider_id"] == provider {
            for model in pool["models"].as_array().into_iter().flatten() {
                if let Some(name) = model
                    .as_str()
                    .and_then(|model| model.split_once('/'))
                    .filter(|(prefix, name)| *prefix == provider && !name.trim().is_empty())
                    .map(|(_, name)| name)
                {
                    models.insert(name.to_owned());
                }
            }
        }
    }
    if models.is_empty() {
        models.insert("unlisted-model".to_owned());
    }
    models.into_iter().collect()
}

fn credential_row(provider: &str, tier: &str, method: &str) -> ListedCredential {
    ListedCredential {
        id: format!("charge-basis-{provider}-{tier}-{method}"),
        account_id: Some(format!("charge-basis-account-{provider}-{tier}-{method}")),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![provider.into()],
        serves: vec![provider.into()],
        credential_type: "oauth".into(),
        auth_method: Some(method.into()),
        plan_tier: Some(tier.into()),
        ..Default::default()
    }
}

/// The subscription fee projection the economics builder reads from a price
/// row: list price in USD, or nothing when the row carries no price.
fn fee_of(prices: &Value, provider: &str, tier: &str) -> Option<f64> {
    price_row(prices, provider, tier).and_then(|row| {
        (row["price"]["currency"] == "USD")
            .then(|| decimal(&row["price"], "minor_units"))
            .flatten()
    })
}

#[test]
fn charge_basis_member_leaves_routing_derivations_unchanged() {
    let _clock = InjectedClock::set(NOW_MS);
    let now = NOW_MS as i64;
    // Expected top-level `charge_basis` entry counts, `plan_charge_basis`
    // entry counts and plan rows carrying the value in force: the dated read
    // carries none yet, the transition reads supersede one entry of each
    // timeline, and the current read carries the full production timelines
    // and eleven curated plans.
    for ((sample, entries, superseded, plan_entries, plan_superseded, row_members), label) in [
        ((CURRENT, 17, false, 11, false, 11), "current"),
        ((BEFORE_ENTRIES, 0, false, 0, false, 0), "before-entries"),
        (
            (AT_TRANSITION, 2, true, 3, true, 1),
            "synthetic-at-transition",
        ),
        (
            (BEFORE_TRANSITION, 1, false, 2, false, 1),
            "synthetic-before-transition",
        ),
    ] {
        let full = live_wire_decode(label, sample.as_bytes());
        let charge_basis = full
            .get("charge_basis")
            .unwrap_or_else(|| panic!("{label}: sample must carry charge_basis"));
        assert_eq!(
            charge_basis.as_array().map(Vec::len),
            Some(entries),
            "{label}: sample must carry its charge_basis timeline or the test proves nothing"
        );
        assert_eq!(
            charge_basis
                .as_array()
                .is_some_and(|entries| entries.iter().any(|entry| entry.get("until_ms").is_some())),
            superseded,
            "{label}: superseded charge_basis entries differ from the recorded timeline"
        );

        let plan_charge_basis = full
            .get("plan_charge_basis")
            .unwrap_or_else(|| panic!("{label}: sample must carry plan_charge_basis"));
        assert_eq!(
            plan_charge_basis.as_array().map(Vec::len),
            Some(plan_entries),
            "{label}: sample must carry its plan_charge_basis timeline or the test proves nothing"
        );
        assert_eq!(
            plan_charge_basis
                .as_array()
                .is_some_and(|entries| entries.iter().any(|entry| entry.get("until_ms").is_some())),
            plan_superseded,
            "{label}: superseded plan_charge_basis entries differ from the recorded timeline"
        );

        assert_eq!(
            full["prices"].as_array().map(|rows| rows
                .iter()
                .filter(|row| row.get("charge_basis").is_some())
                .count()),
            Some(row_members),
            "{label}: plan rows must carry their recorded charge_basis values"
        );

        let stripped = without_charge_basis_members(&full);
        assert_ne!(
            stripped, full,
            "{label}: stripping must remove the new members"
        );
        assert_derivations_equal(label, &full, &stripped, now);
    }

    // Newer replies also carry the value in force on each plan row; an
    // absent row member means unknown. Build that case from the current read
    // and compare it through the same derivations.
    let mut row_case = live_wire_decode("current", CURRENT.as_bytes());
    row_case["prices"]
        .as_array_mut()
        .and_then(|rows| rows.first_mut())
        .expect("current read carries plan rows")
        .as_object_mut()
        .expect("plan row is an object")
        .insert(
            "charge_basis".to_owned(),
            Value::String("subscription_included".to_owned()),
        );
    assert_eq!(
        row_case["prices"][0]["charge_basis"],
        Value::String("subscription_included".to_owned()),
        "row case must carry the plan-row member or the test proves nothing"
    );
    let mut row_stripped = row_case.clone();
    row_stripped["prices"][0]
        .as_object_mut()
        .expect("plan row is an object")
        .remove("charge_basis");
    assert_ne!(
        row_stripped, row_case,
        "row stripping must remove the plan-row member"
    );
    assert_derivations_equal(
        "current plan-row charge_basis",
        &row_case,
        &row_stripped,
        now,
    );
}

/// Everything routing derives from a published `plan.prices` reply must match
/// with and without the charge-basis member under test.
#[allow(clippy::too_many_lines)]
fn assert_derivations_equal(label: &str, full: &Value, stripped: &Value, now: i64) {
    let full_credentials = published(full);
    let stripped_credentials = published(stripped);

    // The stored reply is identical apart from the new members.
    assert_eq!(
        without_charge_basis_members(&full_credentials.plan_prices),
        without_charge_basis_members(&stripped_credentials.plan_prices),
        "{label}: stored plan.prices differs beyond charge_basis"
    );

    // Subscription plan membership counts every published plan row,
    // including unpriced and refused plan rows.
    let full_providers = full_credentials.subscription_plan_providers();
    assert_eq!(
        full_providers,
        stripped_credentials.subscription_plan_providers(),
        "{label}: subscription plan providers differ"
    );
    assert!(
        full_providers.is_some_and(|providers| !providers.is_empty()),
        "{label}: sample must name subscription plan providers or the test proves nothing"
    );

    // The concurrency plan catalog and its warnings ignore the new member.
    let full_catalog = PlanConcurrencyCatalog::load(&full, now);
    let stripped_catalog = PlanConcurrencyCatalog::load(&stripped, now);
    assert_eq!(
        full_catalog.warnings, stripped_catalog.warnings,
        "{label}: concurrency catalog warnings differ"
    );
    for (provider, tier) in plans(full) {
        assert_eq!(
            full_catalog.cap(&provider, &tier),
            stripped_catalog.cap(&provider, &tier),
            "{label}: concurrency cap differs for {provider}/{tier}"
        );
        assert_eq!(
            full_catalog.model_caps(&provider, &tier),
            stripped_catalog.model_caps(&provider, &tier),
            "{label}: per-model concurrency caps differ for {provider}/{tier}"
        );
    }
    assert_eq!(
        full_credentials.concurrency_caps.resolved, stripped_credentials.concurrency_caps.resolved,
        "{label}: resolved concurrency caps differ"
    );

    // Speed-tier answers for every plan, model, sign-in method and mode in
    // the sample. Charge basis is keyed by (provider, sign-in method), so
    // both methods run even though routing never reads the timeline.
    for (provider, tier) in plans(full) {
        for method in ["apikey", "oauth"] {
            let row = credential_row(&provider, &tier, method);
            for model in models_for(full, &provider) {
                let fact = crate::tests::fact(&provider, &model);
                for mode in modes(full) {
                    for credits in [false, true] {
                        assert_eq!(
                                service_tiers::plan_rate(
                                    &full_credentials.plan_prices,
                                    &row,
                                    (&provider, &model),
                                    &mode,
                                    credits,
                                    NOW_MS,
                                ),
                                service_tiers::plan_rate(
                                    &stripped_credentials.plan_prices,
                                    &row,
                                    (&provider, &model),
                                    &mode,
                                    credits,
                                    NOW_MS,
                                ),
                                "{label}: speed-tier rate differs for {provider}/{tier} {model} {method} {mode} credits={credits}"
                            );
                    }
                    assert_eq!(
                            service_tiers::model_offers_for_credential(
                                &full_credentials,
                                &fact,
                                &row,
                                &mode,
                                NOW_MS,
                            ),
                            service_tiers::model_offers_for_credential(
                                &stripped_credentials,
                                &fact,
                                &row,
                                &mode,
                                NOW_MS,
                            ),
                            "{label}: speed-tier offer differs for {provider}/{tier} {model} {method} {mode}"
                        );
                }
            }
        }
        assert_eq!(
            fee_of(full, &provider, &tier),
            fee_of(stripped, &provider, &tier),
            "{label}: subscription fee differs for {provider}/{tier}"
        );
    }

    // The economics join over the stored reply: unpriced-tier health and
    // the pool build read the same rows through the same lookup.
    let listing = ScopedCredentialListing {
        view: "charge-basis".into(),
        credentials: plans(&full)
            .iter()
            .flat_map(|(provider, tier)| {
                ["apikey", "oauth"]
                    .into_iter()
                    .map(move |method| credential_row(provider, tier, method))
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(
        unpriced_tiers(&listing, full),
        unpriced_tiers(&listing, stripped),
        "{label}: unpriced plan tiers differ"
    );
    let state = AccountQuotaState::default();
    let full_economics = build(&state, &Value::Null, full, now);
    let stripped_economics = build(&state, &Value::Null, stripped, now);
    assert_eq!(
        full_economics.pools, stripped_economics.pools,
        "{label}: subscription pools differ"
    );
    assert_eq!(
        full_economics.unpriced_tiers, stripped_economics.unpriced_tiers,
        "{label}: economics unpriced tiers differ"
    );
    assert_eq!(
        full_economics.refreshed_at_ms, stripped_economics.refreshed_at_ms,
        "{label}: economics refresh time differs"
    );

    // Readiness reporting sees a published answer on both sides.
    assert_eq!(
        service_tiers::unobserved_account_input(&full_credentials),
        service_tiers::unobserved_account_input(&stripped_credentials),
        "{label}: plan prices readiness differs"
    );
}
