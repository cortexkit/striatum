use cortexkit_claustrum_client::ListedCredential;
use serde_json::Value;
use striatum_core::accounts::CreditExpiry;
use striatum_core::quota::{balance_is_used_up, SpendPool};
use striatum_core::quota_extract::parse_rfc3339_ms;
use striatum_core::ModelFact;

use super::ClassContext;

pub(in crate::account_selection) enum Balance {
    Empty,
    Missing,
    Funded(Option<CreditExpiry>),
}

impl ClassContext {
    pub(in crate::account_selection) fn continuation_balance(
        &self,
        row: &ListedCredential,
        fact: &ModelFact,
        listing: &str,
    ) -> Balance {
        if !self
            .credentials
            .listing_version()
            .is_some_and(|(view, _)| view == listing)
            || !self
                .quota
                .roster
                .as_ref()
                .is_some_and(|roster| roster.view == listing)
        {
            return Balance::Missing;
        }
        let console = self.org_credit_reading(&row.id);
        let provider_pools = self.continuation_provider_pools(row, fact, console, None);
        let console = console.and_then(|reading| {
            crate::account_quota::console_credit::continuation_credit(reading, self.now_ms)
        });
        if balance_is_used_up(&provider_pools) || matches!(console, Some((false, _))) {
            return Balance::Empty;
        }
        if let Some((true, expiry)) = console {
            return Balance::Funded(expiry);
        }
        if provider_pools.iter().any(positive_pool) {
            return Balance::Funded(None);
        }
        Balance::Missing
    }

    pub(in crate::account_selection) fn has_newer_positive_balance(
        &self,
        credential: &str,
        provider: &str,
        model: &str,
        observed_at: i64,
    ) -> bool {
        let console = self.org_credit_reading(credential);
        if console.is_some_and(|reading| {
            reading["fetchedAt"]
                .as_str()
                .and_then(parse_rfc3339_ms)
                .is_some_and(|at| at > observed_at)
                && crate::account_quota::console_credit::continuation_credit(reading, self.now_ms)
                    .is_some_and(|(positive, _)| positive)
        }) {
            return true;
        }
        let listing = self.credentials.listing_version().map(|(view, _)| view);
        if !listing.is_some_and(|view| self.quota.roster.as_ref().is_some_and(|r| r.view == view)) {
            return false;
        }
        let row = self
            .credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == credential);
        let fact = self.fact_for(provider, self.catalog_spelling(provider, model));
        row.zip(fact).is_some_and(|(row, fact)| {
            self.continuation_provider_pools(row, fact, console, Some(observed_at))
                .iter()
                .any(positive_pool)
        })
    }

    fn continuation_provider_pools(
        &self,
        row: &ListedCredential,
        fact: &ModelFact,
        console: Option<&Value>,
        after: Option<i64>,
    ) -> Vec<SpendPool> {
        let capacity = fact.route_id().capacity().legacy_capacity_key();
        self.provider_readings(row, &fact.provider_id)
            .filter(|record| {
                // Console supplies a sum across pools, not an individual
                // provider balance. Do not count the same reading both ways.
                console != Some(&record.reading.entry)
                    && self.quota_serves(&record.reading, row, fact, &capacity)
                    && record.reading.entry["credentialRef"]
                        .as_str()
                        .is_none_or(|credential| credential == row.id)
            })
            .max_by_key(|reading| reading.fetched)
            .filter(|reading| {
                after.is_none_or(|after| reading.fetched.is_some_and(|at| at > after))
            })
            .and_then(|reading| reading.decoded.as_ref())
            .filter(|entry| {
                !entry.has_error()
                    && entry.understood_stale()
                    && entry.age(self.now_ms).factor > 0.0
            })
            .into_iter()
            .flat_map(|entry| &entry.spend)
            .filter(|pool| {
                pool.get("expiresAt")
                    .filter(|value| !value.is_null())
                    .is_none_or(|at| {
                        at.as_str()
                            .and_then(parse_rfc3339_ms)
                            .is_some_and(|at| at > self.now_ms)
                    })
            })
            .filter_map(|pool| serde_json::from_value(pool.clone()).ok())
            .collect()
    }
}

fn positive_pool(pool: &SpendPool) -> bool {
    pool.holds_open_purchased_credit()
        || (pool.has_supported_funding()
            && pool.spendable != Some(false)
            && pool
                .remaining
                .as_ref()
                .is_some_and(|balance| !balance.is_non_positive()))
}
