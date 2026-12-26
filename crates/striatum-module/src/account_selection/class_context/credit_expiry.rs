use std::collections::BTreeMap;

use serde_json::Value;
use striatum_core::accounts::{CreditExpiry, Roster};

use super::ClassContext;
use crate::account_quota::console_credit::{
    live_credit, live_reading_total_micros, org_credit_reading,
};
use striatum_core::quota_extract::parse_rfc3339_ms;

impl ClassContext {
    pub(super) fn org_credit_reading(&self, credential: &str) -> Option<&Value> {
        org_credit_reading(&self.quota, credential, |org| {
            self.reading_index()
                .accounts
                .get(org)
                .into_iter()
                .flatten()
                .map(|record| &record.reading)
        })
    }

    fn billing_credit(&self, origin: &striatum_store::FenceRecheck) -> Option<(&Value, i64)> {
        if origin.quota
            || !(origin.kind == "pool_billing"
                || origin.console_credit_micros_at_refusal.is_some()
                || origin
                    .credential_refusal_code()
                    .is_some_and(crate::credential_fences::is_billing_code))
            || !self.credentials.listing_version().is_some_and(|(view, _)| {
                self.quota
                    .roster
                    .as_ref()
                    .is_some_and(|roster| roster.view == view)
            })
        {
            return None;
        }
        let reading = self.org_credit_reading(origin.credential_id.as_deref()?)?;
        Some((reading, live_reading_total_micros(reading, self.now_ms)?))
    }

    fn new_credit_for_legacy_wall(
        &self,
        origin: &striatum_store::FenceRecheck,
        reading: &Value,
    ) -> bool {
        // A positive reading can authorize one test, but cannot clear a provider
        // refusal without a balance to compare. Do not reuse it after a claim.
        origin.is_legacy_billing_wall()
            && reading
                .get("fetchedAt")
                .and_then(Value::as_str)
                .and_then(parse_rfc3339_ms)
                .is_some_and(|at| {
                    at <= self.now_ms
                        && at > origin.evidence_at
                        && origin.last_claimed_at.is_none_or(|claimed| at > claimed)
                })
    }

    pub(super) fn console_credit_binds_origin(
        &self,
        origin: &striatum_store::FenceRecheck,
    ) -> bool {
        self.billing_credit(origin).is_some_and(|(reading, total)| {
            // A captured balance is cleared separately when it rises. For an
            // older wall, keep a probe already granted to this decision usable
            // while there is still credit, but do not grant more timed probes.
            total <= 0
                || origin.console_credit_micros_at_refusal.is_some()
                || !(self.probe_owner.is_some() && self.probe_owner == origin.claim_owner
                    || self.new_credit_for_legacy_wall(origin, reading))
        })
    }

    pub(super) fn legacy_billing_credit_probe(
        &self,
        origin: &striatum_store::FenceRecheck,
    ) -> bool {
        origin.is_legacy_billing_wall()
            && self.billing_credit(origin).is_some_and(|(reading, total)| {
                total > 0 && self.new_credit_for_legacy_wall(origin, reading)
            })
    }

    pub(in crate::account_selection) fn mark_early_billing_probes(
        &self,
        origins: &mut [striatum_store::FenceRecheck],
    ) {
        for origin in origins {
            origin.early_billing_probe =
                origin.due_at() > self.now_ms && self.legacy_billing_credit_probe(origin);
        }
    }

    pub(in crate::account_selection) fn expiring_org_credits(
        &self,
        roster: &Roster,
    ) -> BTreeMap<String, CreditExpiry> {
        // The quota cache and admission roster can be snapshotted on different
        // sides of a re-list. Do not apply links from an older view to new keys.
        if self.quota.credential_orgs.is_empty()
            || !self
                .quota
                .roster
                .as_ref()
                .is_some_and(|listed| listed.view == roster.view_digest)
        {
            return BTreeMap::new();
        }
        roster
            .accounts
            .iter()
            .flat_map(|account| &account.credentials)
            .filter_map(|credential| {
                let id = &credential.credential_id;
                let credit = self
                    .org_credit_reading(id)?
                    .get("spend")?
                    .as_array()?
                    .iter()
                    .filter_map(|pool| live_credit(pool, self.now_ms))
                    .min_by_key(|credit| credit.expires_at_ms)?;
                Some((id.clone(), credit))
            })
            .collect()
    }
}
