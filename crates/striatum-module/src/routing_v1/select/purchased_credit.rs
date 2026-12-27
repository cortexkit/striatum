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
    /// Whether the settings keep the provider's bought credit from this request.
    pub fn withholds(&self, fact: &ModelFact) -> bool {
        self.listed != Some(fact.provider_id.as_str())
            && self.config.limits_purchased_credit(&fact.provider_id)
    }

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
        let borrowed = credentials.catalog_target(provider).is_some();
        let specs = &self.config.compiled_routing_policy().subscription;
        let covered = |row| crate::plan_coverage::row_plan_covered(specs, capacity, row, borrowed);
        let belongs = |row| {
            credentials
                .listed_providers(row)
                .iter()
                .any(|id| id == provider)
        };
        let rows = credentials.listed_credentials();
        if borrowed {
            // A reading for a specific key must not take coverage from another
            // key on the same account, or from the catalog provider's key.
            if let Some(row) = rows
                .iter()
                .find(|row| entry.credential_ref.as_deref() == Some(&row.id))
            {
                return belongs(row) && covered(row);
            }
        }
        let named: Vec<_> = rows
            .iter()
            .filter(|row| !borrowed || belongs(row))
            .filter(|row| {
                entry.credential_ref.as_deref() == Some(&row.id)
                    || (entry.account.is_some() && entry.account == row.account_id)
            })
            .collect();
        if named.is_empty() {
            return rows.iter().any(|row| belongs(row) && covered(row));
        }
        named.into_iter().any(covered)
    }
}

/// Whether the route's accounts are closed because only bought credit is left,
/// which the settings keep from this request.
pub(in crate::routing_v1) fn is_withheld(
    snapshot: &ModelRouteStateSnapshot,
    capacity: striatum_core::CapacityId<&str>,
) -> bool {
    snapshot
        .capacity_state(capacity)
        .is_some_and(|state| state.needs_purchased_credit)
}

/// Whether [`is_withheld`] holds because no reading says what the keys hold.
pub(in crate::routing_v1) fn is_unread(
    snapshot: &ModelRouteStateSnapshot,
    capacity: striatum_core::CapacityId<&str>,
) -> bool {
    snapshot
        .capacity_state(capacity)
        .is_some_and(|state| state.needs_purchased_credit && state.purchased_credit_unread)
}

/// Close a route whose keys would all spend bought credit that this request may
/// not spend. The keys' own readings decide, as in the account request that
/// follows: the walls of the quota snapshot say nothing about a key without one.
pub(super) fn close_route(
    snapshot: &mut ModelRouteStateSnapshot,
    fact: &ModelFact,
    credit: crate::account_selection::BoughtCredit,
) {
    let until = credit.plan_pays_again_at.map_or(
        snapshot.now + striatum_core::quota::NO_RESET_REPROBE_HORIZON_MS,
        |at| at as f64,
    );
    let state = snapshot
        .by_capacity
        .entry(fact.route_id().capacity().to_owned_id())
        .or_default();
    state.quota_exhausted_until = Some(
        state
            .quota_exhausted_until
            .map_or(until, |at| at.max(until)),
    );
    state.needs_purchased_credit = credit.plan_pays_again_at.is_none();
    state.purchased_credit_unread = credit.unread;
}

/// What a refusal says about it. Waiting doesn't open such a key, so the setting
/// that does is named instead of a time.
pub(crate) fn withheld_sentence(provider: &str, unread: bool) -> String {
    if unread {
        return format!(
            "Usage Limits has no reading of the balances on the key for \"{provider}\", so they \
             count as bought credit, which the setting purchased_credit_for.{provider} keeps from \
             this task. Check Usage Limits, or change the setting."
        );
    }
    format!(
        "Only bought credit is left on the key for \"{provider}\", and the setting \
         purchased_credit_for.{provider} keeps it from this task."
    )
}

/// Add it to a refusal's message, and say in its detail that a reading is
/// missing, as a plan with a kept share does.
pub(super) fn name_setting(mut refusal: Refusal, provider: &str, unread: bool) -> Refusal {
    if unread {
        refusal.detail.insert("quota".into(), json!("unknown"));
    }
    let stop = if refusal.message.ends_with('.') {
        ""
    } else {
        "."
    };
    refusal.message = format!(
        "{}{stop} {}",
        refusal.message,
        withheld_sentence(provider, unread)
    );
    refusal
}
