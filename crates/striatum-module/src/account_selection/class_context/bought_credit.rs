//! Credit that a person bought on an API key, as account requests see it.

use striatum_core::quota::{next_request_spends_purchased_credit, SpendPool};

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
        let Some(row) = self
            .credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == credential)
        else {
            return false;
        };
        self.provider_readings(row, provider)
            .max_by_key(|reading| reading.fetched)
            .and_then(|reading| reading.decoded.as_ref())
            .is_some_and(|entry| {
                let pools: Vec<SpendPool> = entry
                    .spend
                    .iter()
                    .filter_map(|pool| serde_json::from_value(pool.clone()).ok())
                    .collect();
                next_request_spends_purchased_credit(&pools, entry.usage.as_ref())
            })
    }
}
