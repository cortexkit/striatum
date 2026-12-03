//! New `plan.prices` row members must not change routing conclusions.
//!
//! Fusiform added the vendor plan name (`name`) and the catalog display name
//! (`provider_name`) to `plan.prices` rows without changing anything else in
//! the reply. This test feeds the imported samples through routing's real
//! `plan.prices` publication path and checks that everything routing derives
//! is identical with and without the two members.

use std::collections::BTreeSet;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::Value;

use super::{build, decimal, price_row, unpriced_tiers};
use crate::account_quota::AccountQuotaState;
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::PlanConcurrencyCatalog;
use crate::{service_tiers, InjectedClock};

const ALL_PROVIDERS: &str = include_str!("../../fixtures/plan-names-v1/all-providers.json");
const ANTHROPIC: &str = include_str!("../../fixtures/plan-names-v1/anthropic.json");

// Inside every sample's review window, so per-model speed-tier review dates
// stay live on both sides of the comparison.
const NOW_MS: u64 = 1_796_314_168_902;

fn without_names(reply: &Value) -> Value {
    let mut stripped = reply.clone();
    for row in stripped["prices"].as_array_mut().into_iter().flatten() {
        let object = row.as_object_mut().unwrap();
        object.remove("name");
        object.remove("provider_name");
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

fn credential_row(provider: &str, tier: &str) -> ListedCredential {
    ListedCredential {
        id: format!("plan-names-{provider}-{tier}"),
        account_id: Some(format!("plan-names-account-{provider}-{tier}")),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![provider.into()],
        serves: vec![provider.into()],
        credential_type: "oauth".into(),
        auth_method: Some("oauth".into()),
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
fn plan_names_members_leave_routing_derivations_unchanged() {
    let _clock = InjectedClock::set(NOW_MS);
    let now = NOW_MS as i64;
    for (sample, rows, named, provider_named) in [(ALL_PROVIDERS, 14, 10, 14), (ANTHROPIC, 3, 3, 3)]
    {
        let full: Value = serde_json::from_str(sample).unwrap();
        let price_rows = full["prices"].as_array().unwrap();
        assert_eq!(price_rows.len(), rows, "unexpected plan.prices row count");
        assert_eq!(
            price_rows
                .iter()
                .filter(|row| row
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| !name.is_empty()))
                .count(),
            named,
            "sample must carry vendor plan names or the test proves nothing"
        );
        assert_eq!(
            price_rows
                .iter()
                .filter(|row| row
                    .get("provider_name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| !name.is_empty()))
                .count(),
            provider_named,
            "sample must carry catalog provider names or the test proves nothing"
        );

        let stripped = without_names(&full);
        assert_ne!(stripped, full, "stripping must remove the new members");

        let full_credentials = published(&full);
        let stripped_credentials = published(&stripped);

        // The stored reply is identical apart from the two new members.
        assert_eq!(
            without_names(&full_credentials.plan_prices),
            stripped_credentials.plan_prices,
            "stored plan.prices differs beyond name/provider_name"
        );

        // Subscription plan membership counts every published plan row,
        // including unpriced and refused ones.
        let full_providers = full_credentials.subscription_plan_providers();
        assert_eq!(
            full_providers,
            stripped_credentials.subscription_plan_providers(),
            "subscription plan providers differ"
        );
        assert!(full_providers
            .as_ref()
            .is_some_and(|providers| providers.contains("anthropic")));

        // The concurrency plan catalog and its warnings ignore the new members.
        let full_catalog = PlanConcurrencyCatalog::load(&full, now);
        let stripped_catalog = PlanConcurrencyCatalog::load(&stripped, now);
        assert_eq!(
            full_catalog.warnings, stripped_catalog.warnings,
            "concurrency catalog warnings differ"
        );
        for (provider, tier) in plans(&full) {
            assert_eq!(
                full_catalog.cap(&provider, &tier),
                stripped_catalog.cap(&provider, &tier),
                "concurrency cap differs for {provider}/{tier}"
            );
            assert_eq!(
                full_catalog.model_caps(&provider, &tier),
                stripped_catalog.model_caps(&provider, &tier),
                "per-model concurrency caps differ for {provider}/{tier}"
            );
        }
        assert_eq!(
            full_credentials.concurrency_caps.resolved,
            stripped_credentials.concurrency_caps.resolved,
            "resolved concurrency caps differ"
        );

        // Speed-tier answers for every plan and model in the sample.
        for (provider, tier) in plans(&full) {
            let row = credential_row(&provider, &tier);
            for model in models_for(&full, &provider) {
                let fact = crate::tests::fact(&provider, &model);
                for mode in ["standard", "fast", "ultrafast"] {
                    for credits in [false, true] {
                        assert_eq!(
                            service_tiers::plan_rate(
                                &full_credentials.plan_prices,
                                &row,
                                (&provider, &model),
                                mode,
                                credits,
                                NOW_MS,
                            ),
                            service_tiers::plan_rate(
                                &stripped_credentials.plan_prices,
                                &row,
                                (&provider, &model),
                                mode,
                                credits,
                                NOW_MS,
                            ),
                            "speed-tier rate differs for {provider}/{tier} {model} {mode} credits={credits}"
                        );
                    }
                    assert_eq!(
                        service_tiers::model_offers_for_credential(
                            &full_credentials,
                            &fact,
                            &row,
                            mode,
                            NOW_MS,
                        ),
                        service_tiers::model_offers_for_credential(
                            &stripped_credentials,
                            &fact,
                            &row,
                            mode,
                            NOW_MS,
                        ),
                        "speed-tier offer differs for {provider}/{tier} {model} {mode}"
                    );
                }
            }
            assert_eq!(
                fee_of(&full, &provider, &tier),
                fee_of(&stripped, &provider, &tier),
                "subscription fee differs for {provider}/{tier}"
            );
        }

        // The economics join over the stored reply: unpriced-tier health and
        // the pool build read the same rows through the same lookup.
        let listing = ScopedCredentialListing {
            view: "plan-names".into(),
            credentials: plans(&full)
                .iter()
                .map(|(provider, tier)| credential_row(provider, tier))
                .collect(),
            ..Default::default()
        };
        assert_eq!(
            unpriced_tiers(&listing, &full),
            unpriced_tiers(&listing, &stripped),
            "unpriced plan tiers differ"
        );
        let state = AccountQuotaState::default();
        let full_economics = build(&state, &Value::Null, &full, now);
        let stripped_economics = build(&state, &Value::Null, &stripped, now);
        assert_eq!(
            full_economics.pools, stripped_economics.pools,
            "subscription pools differ"
        );
        assert_eq!(
            full_economics.unpriced_tiers, stripped_economics.unpriced_tiers,
            "economics unpriced tiers differ"
        );
        assert_eq!(
            full_economics.refreshed_at_ms, stripped_economics.refreshed_at_ms,
            "economics refresh time differs"
        );

        // Readiness reporting sees a published answer on both sides.
        assert_eq!(
            service_tiers::unobserved_account_input(&full_credentials),
            service_tiers::unobserved_account_input(&stripped_credentials),
            "plan prices readiness differs"
        );
    }
}
