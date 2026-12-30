//! The money left on API keys, as the latest quota readings state it. The account
//! allocator reads only how much of a plan's time windows is used, so a key
//! without any money left looks usable to it.

use std::collections::BTreeSet;

use cortexkit_claustrum_client::ListedCredential;
use striatum_core::quota::{
    balance_is_used_up, next_request_spends_purchased_credit, plan_pays_again_at,
    purchased_credit_is_unstated, SpendPool, Usage,
};
use striatum_core::ModelFact;

use super::ClassContext;

/// Why a key's next request counts as one that bought credit pays for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BoughtCredit {
    /// No reading says what the key holds, so nobody can tell.
    pub(crate) unread: bool,
    /// When the key's plan pays again, for a request that waits for it.
    pub(crate) plan_pays_again_at: Option<i64>,
}

impl ClassContext {
    /// Leave out the keys whose next request on this model would spend bought
    /// credit, at the providers whose credit this request may not spend.
    pub(crate) fn withhold_credit(&mut self, model: &str, withheld: impl Fn(&str) -> bool) {
        let keys = self
            .credentials
            .listed_credentials()
            .iter()
            .filter_map(|row| {
                let credit = self
                    .credentials
                    .listed_providers(row)
                    .iter()
                    .filter(|provider| withheld(provider))
                    .find_map(|provider| self.bought_credit(row, provider, model))?;
                Some((row.id.clone(), credit))
            })
            .collect();
        self.withheld_credit = keys;
    }

    /// Why each of these keys would spend bought credit on this model. `None`
    /// when one of them wouldn't.
    pub(crate) fn only_bought_credit<'a>(
        &self,
        rows: impl IntoIterator<Item = &'a ListedCredential>,
        provider: &str,
        model: &str,
    ) -> Option<BoughtCredit> {
        rows.into_iter()
            .map(|row| self.bought_credit(row, provider, model))
            .reduce(|one, other| {
                let (one, other) = (one?, other?);
                let again = [one.plan_pays_again_at, other.plan_pays_again_at];
                Some(BoughtCredit {
                    unread: one.unread && other.unread,
                    plan_pays_again_at: again.into_iter().flatten().min(),
                })
            })
            .flatten()
    }

    /// [`Self::only_bought_credit`] for the keys of a media engine.
    pub(crate) fn engine_on_bought_credit(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<BoughtCredit> {
        let rows = self
            .credentials
            .listed_credentials()
            .iter()
            .filter(|row| super::media_credential_serves(row, provider));
        self.only_bought_credit(rows, provider, model)
    }

    /// Whether the next request on this key has to be paid from bought credit,
    /// for the spending limit. A missing reading counts only where the settings
    /// say who may spend the provider's credit.
    pub(crate) fn spends_bought_credit(&self, credential: &str, fact: &ModelFact) -> bool {
        self.credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == credential)
            .and_then(|row| self.payable_bought_credit(row, fact))
            .is_some()
    }

    pub(in crate::account_selection) fn payable_bought_credit(
        &self,
        row: &ListedCredential,
        fact: &ModelFact,
    ) -> Option<BoughtCredit> {
        self.bought_credit(row, &fact.provider_id, &fact.model_id)
            .filter(|credit| {
                !credit.unread || self.config.limits_purchased_credit(&fact.provider_id)
            })
    }

    fn bought_credit(
        &self,
        row: &ListedCredential,
        provider: &str,
        model: &str,
    ) -> Option<BoughtCredit> {
        let capacity = format!("{provider}/{model}");
        let pools = self.config.quota_model_pools_ref();
        let now = self.now_ms as f64;
        let balances = self.latest_balances(row, provider);
        if let Some((spend, usage)) = &balances {
            if next_request_spends_purchased_credit(spend, *usage, &capacity, pools, now) {
                return Some(BoughtCredit {
                    unread: false,
                    plan_pays_again_at: plan_pays_again_at(spend, *usage, &capacity, pools, now)
                        .map(|at| at as i64),
                });
            }
        }
        // Only an API key holds credit bought for it. A sign-in's credit has its
        // own setting, `accounts.paid_credits`.
        let read = balances.is_some_and(|(spend, usage)| {
            (!spend.is_empty() || usage.is_some_and(Usage::names_a_plan))
                && !purchased_credit_is_unstated(&spend, usage, &capacity, pools, now)
        });
        let readable = !self
            .provider_readings(row, provider)
            .max_by_key(|reading| reading.fetched)
            .is_some_and(|reading| self.leftover_reading(reading, provider));
        (row.auth_method.as_deref() == Some("apikey") && !(read && readable)).then_some(
            BoughtCredit {
                unread: true,
                plan_pays_again_at: None,
            },
        )
    }

    /// The keys whose granted or subscription balance is used up.
    pub(crate) fn keys_with_used_up_balance(&self) -> BTreeSet<String> {
        self.credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                self.credentials
                    .listed_providers(row)
                    .iter()
                    .filter_map(|provider| self.latest_balances(row, provider))
                    .any(|(pools, _)| balance_is_used_up(&pools))
            })
            .map(|row| row.id.clone())
            .collect()
    }

    /// Whether the allocator has an account for this route other than `used_up`
    /// keys.
    pub(crate) fn admits_beyond(
        &self,
        fact: &ModelFact,
        rows: &[&ListedCredential],
        used_up: &BTreeSet<String>,
    ) -> bool {
        if !rows.iter().any(|row| used_up.contains(&row.id)) {
            // Then the account that the allocator has is one of the others.
            return true;
        }
        rows.iter()
            .filter(|row| !used_up.contains(&row.id))
            .any(|row| self.admitted_on_credits(row, fact, true).is_some())
    }

    fn latest_balances<'a>(
        &'a self,
        row: &'a ListedCredential,
        provider: &'a str,
    ) -> Option<(Vec<SpendPool>, Option<&'a Usage>)> {
        let entry = self
            .provider_readings(row, provider)
            .max_by_key(|reading| reading.fetched)?
            .decoded
            .as_ref()?;
        let pools = entry
            .spend
            .iter()
            .filter_map(|pool| serde_json::from_value(pool.clone()).ok())
            .collect();
        Some((pools, entry.usage.as_ref()))
    }

    /// A time window can fund work again only when a money balance isn't what
    /// pays for the plan. An exhausted balance does not recover by resetting usage.
    pub(in crate::account_selection) fn plan_can_pay_after_reset(
        &self,
        row: &ListedCredential,
        provider: &str,
    ) -> bool {
        self.latest_balances(row, provider)
            .is_some_and(|(spend, usage)| {
                !spend.iter().any(SpendPool::has_supported_funding)
                    && usage.is_some_and(|usage| {
                        !striatum_core::accounts::unmetered::usage_names_unmetered_pools(usage)
                    })
            })
    }
}
