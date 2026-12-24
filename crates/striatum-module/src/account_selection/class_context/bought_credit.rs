//! The money left on API keys, as the latest quota readings state it. The account
//! allocator reads only how much of a plan's time windows is used, so a key
//! without any money left looks usable to it.

use std::collections::BTreeSet;

use cortexkit_claustrum_client::ListedCredential;
use striatum_core::quota::{
    balance_is_used_up, next_request_spends_purchased_credit, SpendPool, Usage,
};
use striatum_core::ModelFact;

use super::ClassContext;

impl ClassContext {
    /// Leave out the keys whose next request would spend bought credit, at the
    /// providers whose credit this request may not spend.
    pub(crate) fn withhold_credit(&mut self, withheld: impl Fn(&str) -> bool) {
        let keys = self
            .credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                self.credentials
                    .listed_providers(row)
                    .iter()
                    .any(|provider| {
                        withheld(provider) && self.spends_bought_credit(&row.id, provider)
                    })
            })
            .map(|row| row.id.clone())
            .collect();
        self.withheld_credit = keys;
    }

    /// Whether the latest reading says that bought credit pays for the next
    /// request on this key.
    pub(in crate::account_selection) fn spends_bought_credit(
        &self,
        credential: &str,
        provider: &str,
    ) -> bool {
        self.credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == credential)
            .and_then(|row| self.latest_balances(row, provider))
            .is_some_and(|(pools, usage)| next_request_spends_purchased_credit(&pools, usage))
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
}
