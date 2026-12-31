use std::collections::BTreeMap;

use fusiform_protocol::{CreditBillingWire, CreditUsage};
use striatum_core::BillingRate;

use super::CatalogSnapshot;

#[cfg(test)]
mod credit_billing_tests;

pub(crate) fn step_quote_rates(
    timeline: &[CreditBillingWire],
    catalog: &CatalogSnapshot,
    route: &str,
    method: &str,
    tier: Option<&str>,
    input_tokens: u64,
    at_ms: i64,
) -> Option<(f64, f64, Option<f64>)> {
    let (provider, _) = route.split_once('/')?;
    let rule = CreditBillingWire::in_force(timeline, provider, method, at_ms)?;
    // Login-filtered rates describe included usage, not the cost of extras.
    let rates = catalog.stated_rates(route);
    let price = |class| {
        extra_rate(
            rule,
            &rates,
            CreditUsage {
                class,
                lifetime: None,
                level: tier,
                prompt_tokens: input_tokens,
            },
        )
    };
    Some((
        price("rate.input")?,
        price("rate.output")?,
        price("rate.cache_read"),
    ))
}

#[cfg(test)]
fn step_rates(
    timeline: &[CreditBillingWire],
    catalog: &CatalogSnapshot,
    route: &str,
    method: &str,
    tier: Option<&str>,
    input_tokens: u64,
    at_ms: i64,
) -> Option<(f64, f64)> {
    step_quote_rates(timeline, catalog, route, method, tier, input_tokens, at_ms)
        .map(|(input, output, _)| (input, output))
}

/// A kept quote cannot cross a start or end of the login's dated price rule
/// just because the catalog snapshot has not changed.
pub(crate) fn next_boundary(
    timeline: &[CreditBillingWire],
    route: &str,
    method: &str,
    at_ms: i64,
) -> Option<i64> {
    let (provider, _) = route.split_once('/')?;
    timeline
        .iter()
        .filter(|rule| {
            CreditBillingWire::in_force(
                std::slice::from_ref(*rule),
                provider,
                method,
                rule.established_at_ms,
            )
            .is_some()
        })
        .flat_map(|rule| [Some(rule.established_at_ms), rule.until_ms])
        .flatten()
        .filter(|boundary| *boundary > at_ms)
        .min()
}

fn extra_rate<'a>(
    rule: &CreditBillingWire,
    rates: &'a BTreeMap<String, BillingRate>,
    mut usage: CreditUsage<'a>,
) -> Option<f64> {
    // Resolve the model row's own aliases before the provider's credit rule
    // chooses the exact level, context band, and cache lifetime key.
    let class = row_target(rates, usage.class)?;
    if class != usage.class {
        usage.class = class;
        usage.lifetime = None;
    }
    // The billing rule applies one substitution. A cycle in the rule is not a
    // valid substitution, even if its first target has a numeric list price.
    let mut target = Some(usage.class);
    for _ in 0..=rule.billed_as.len() {
        target = target.and_then(|key| rule.billed_as.get(key).map(String::as_str));
        if target.is_none() {
            let selected = rule.rate_key(usage, rates.keys().map(String::as_str));
            return match rates.get(row_target(rates, &selected.key)?)? {
                BillingRate::Priced { rate } if rate.is_finite() && *rate >= 0.0 => Some(*rate),
                BillingRate::NotBilled => Some(0.0),
                _ => None,
            };
        }
    }
    None
}

fn row_target<'a>(rates: &'a BTreeMap<String, BillingRate>, mut key: &'a str) -> Option<&'a str> {
    for _ in 0..=rates.len() {
        match rates.get(key) {
            Some(BillingRate::BilledAs { key: target }) => key = target,
            _ => return Some(key),
        }
    }
    None
}
