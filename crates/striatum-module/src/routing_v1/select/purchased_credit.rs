//! Which requests may spend the credit that a person bought on an API key.

use std::cell::OnceCell;

use striatum_core::quota::{ProviderUsage, PurchasedCredit};

use super::*;
use crate::broca_credentials::BrocaCredentials;
use crate::select::provider_of;

/// The rule for one selection. Bought credit is ordinary pay-per-use money, so
/// whether a task may use the key at all is decided where it is for every other
/// pay-per-use key. The setting `purchased_credit_for` narrows that.
pub(super) struct Rule<'a> {
    pub config: &'a crate::config_overrides::LiveConfig,
    pub credentials: &'a crate::broca_credentials::SharedBrocaCredentials,
    /// The provider whose model this request names, when the setting lists the
    /// request's task there.
    pub listed: Option<&'a str>,
    pub view: OnceCell<Option<BrocaCredentials>>,
}

impl Rule<'_> {
    pub fn decide(&self, entry: &ProviderUsage, capacity: &str) -> PurchasedCredit {
        let provider = provider_of(capacity);
        if self.listed == Some(provider) {
            PurchasedCredit::Spend
        } else if self.config.limits_purchased_credit(provider) {
            PurchasedCredit::Withhold
        } else if self.plan_covers(entry, provider, capacity) {
            // The spending limit isn't asked about a plan's key, and such a key
            // is chosen without anybody naming its model. Its bought credit would
            // be spent unasked on both counts.
            PurchasedCredit::Ignore
        } else {
            PurchasedCredit::Spend
        }
    }

    /// Whether a plan covers the key that this reading is about. A reading that
    /// names none of the listed keys may be about any key of the provider.
    fn plan_covers(&self, entry: &ProviderUsage, provider: &str, capacity: &str) -> bool {
        let view = self
            .view
            .get_or_init(|| Some(self.credentials.lock().ok()?.snapshot()));
        let Some(credentials) = view else {
            return true;
        };
        if credentials.catalog_target(provider).is_some() {
            return false;
        }
        let specs = &self.config.compiled_routing_policy().subscription;
        let covered = |row| crate::plan_coverage::row_plan_covered(specs, capacity, row);
        let rows = credentials.listed_credentials();
        let named: Vec<_> = rows
            .iter()
            .filter(|row| {
                entry.credential_ref.as_deref() == Some(&row.id)
                    || (entry.account.is_some() && entry.account == row.account_id)
            })
            .collect();
        if named.is_empty() {
            return rows.iter().any(|row| {
                credentials
                    .listed_providers(row)
                    .iter()
                    .any(|listed| listed == provider)
                    && covered(row)
            });
        }
        named.into_iter().any(covered)
    }
}

/// Whether the route's accounts are closed because only bought credit is left,
/// which the settings keep from this request.
pub(in crate::routing_v1) fn is_withheld(
    snapshot: &ModelRouteStateSnapshot,
    capacity_key: &str,
) -> bool {
    snapshot
        .by_capacity
        .get(capacity_key)
        .is_some_and(|state| state.needs_purchased_credit)
}

/// What a refusal says about it. Waiting doesn't open such a key, so the setting
/// that does is named instead of a time.
pub(crate) fn withheld_sentence(provider: &str) -> String {
    format!(
        "Only bought credit is left on the key for \"{provider}\", and the setting \
         purchased_credit_for.{provider} keeps it from this task."
    )
}

/// Add it to a refusal's message.
pub(super) fn name_setting(mut refusal: Refusal, provider: &str) -> Refusal {
    let stop = if refusal.message.ends_with('.') {
        ""
    } else {
        "."
    };
    refusal.message = format!("{}{stop} {}", refusal.message, withheld_sentence(provider));
    refusal
}
