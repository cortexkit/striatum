//! Ledger capacity is a subtractive filter on the quality-gated shortlist.

use std::collections::HashMap;

use crate::model_identity::{compare_legacy_route_keys, CapacityLookup};
use crate::{CapacityId, RouteId};

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct AccountConcurrency {
    pub account_id: String,
    pub count: usize,
    pub cap: u64,
    pub reset_at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConcurrencyAvailability {
    pub full_routes: HashMap<CapacityId, Vec<AccountConcurrency>>,
}

impl ConcurrencyAvailability {
    /// Whether no account has room for another request to this model. Asked with
    /// the capacity key, because the text of a route key doesn't tell a variant
    /// of `team` from the model `team/small`.
    pub fn is_full(&self, capacity: &CapacityId<impl AsRef<str>>) -> bool {
        self.accounts(capacity).is_some()
    }

    /// The accounts that fill a route already known to be full.
    fn accounts(&self, capacity: &CapacityId<impl AsRef<str>>) -> Option<&Vec<AccountConcurrency>> {
        self.full_routes.get(capacity as &dyn CapacityLookup)
    }

    pub fn refusal(&self, routes: &[RouteId]) -> crate::model_router::NoRouteError {
        use crate::model_router::{NoRouteError, RejectedRoute, RouteFailureReason};
        let earliest = routes
            .iter()
            .filter_map(|route| {
                self.accounts(route.capacity())?
                    .iter()
                    .map(|account| account.reset_at_ms)
                    .min()
                    .map(|reset| (reset, route))
            })
            .min_by(|a, b| {
                a.0.cmp(&b.0)
                    .then_with(|| compare_legacy_route_keys(a.1, b.1))
            });
        NoRouteError {
            candidates: Vec::new(),
            reason: RouteFailureReason::ConcurrencyFull,
            message: "Every eligible account of the candidate routes is at its concurrency cap."
                .into(),
            rejected: routes
                .iter()
                .map(|route| RejectedRoute {
                    route_id: route.clone(),
                    reason: "concurrency_full".into(),
                    detail: self
                        .accounts(route.capacity())
                        .map(|counts| serde_json::to_string(counts).expect("counts serialize")),
                    credential_ids: Vec::new(),
                })
                .collect(),
            requirements: None,
            best_rejected: None,
            earliest_reset: earliest.as_ref().map(|(reset, _)| *reset as f64),
            earliest_reset_route: earliest.map(|(_, route)| route.clone()),
            adequate_blockers: Default::default(),
            quality_scale: None,
            plans_busy: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_variant_of_a_model_with_slashes_in_its_id_shares_its_capacity() {
        let full = AccountConcurrency {
            account_id: "account".into(),
            count: 1,
            cap: 1,
            reset_at_ms: 1,
        };
        let availability = ConcurrencyAvailability {
            full_routes: [(
                CapacityId::from_parts("synthetic".into(), "hf:zai-org/GLM-5.3".into()),
                vec![full],
            )]
            .into(),
        };
        for route in [
            RouteId::from_parts("synthetic", "hf:zai-org/GLM-5.3", None),
            RouteId::from_parts("synthetic", "hf:zai-org/GLM-5.3", Some("high")),
        ] {
            assert!(
                availability.accounts(route.capacity()).is_some(),
                "{}",
                route.legacy_route_key()
            );
        }
        assert!(availability
            .accounts(&CapacityId::from_parts("synthetic", "hf:zai-org/GLM-5"))
            .is_none());
    }
}
