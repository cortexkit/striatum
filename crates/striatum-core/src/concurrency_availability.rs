//! Ledger capacity is a subtractive filter on the quality-gated shortlist.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct AccountConcurrency {
    pub account_id: String,
    pub count: usize,
    pub cap: u64,
    pub reset_at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct ConcurrencyAvailability {
    pub full_routes: BTreeMap<String, Vec<AccountConcurrency>>,
}

impl ConcurrencyAvailability {
    /// Whether no account has room for another request to this model. Asked with
    /// the capacity key, because the text of a route key doesn't tell a variant
    /// of `team` from the model `team/small`.
    pub fn is_full(&self, capacity_key: &str) -> bool {
        self.full_routes.contains_key(capacity_key)
    }

    /// The accounts that fill a route already known to be full.
    fn accounts(&self, route: &str) -> Option<&Vec<AccountConcurrency>> {
        self.full_routes.get(route).or_else(|| {
            // A variant follows the last slash. The model's own id may hold others.
            self.full_routes.get(route.rsplit_once('/')?.0)
        })
    }

    pub fn refusal(&self, routes: &[String]) -> crate::model_router::NoRouteError {
        use crate::model_router::{NoRouteError, RejectedRoute, RouteFailureReason};
        let earliest = routes
            .iter()
            .filter_map(|route| {
                self.accounts(route)?
                    .iter()
                    .map(|account| account.reset_at_ms)
                    .min()
                    .map(|reset| (reset, route.clone()))
            })
            .min();
        NoRouteError {
            candidates: Vec::new(),
            reason: RouteFailureReason::ConcurrencyFull,
            message: "Every eligible account of the candidate routes is at its concurrency cap."
                .into(),
            rejected: routes
                .iter()
                .map(|route| RejectedRoute {
                    route_key: route.clone(),
                    reason: "concurrency_full".into(),
                    detail: self
                        .accounts(route)
                        .map(|counts| serde_json::to_string(counts).expect("counts serialize")),
                    credential_ids: Vec::new(),
                })
                .collect(),
            requirements: None,
            best_rejected: None,
            earliest_reset: earliest.as_ref().map(|(reset, _)| *reset as f64),
            earliest_reset_route: earliest.map(|(_, route)| route),
            adequate_blockers: Default::default(),
            quality_scale: None,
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
            full_routes: [("synthetic/hf:zai-org/GLM-5.3".to_owned(), vec![full])].into(),
        };
        for route in [
            "synthetic/hf:zai-org/GLM-5.3",
            "synthetic/hf:zai-org/GLM-5.3/high",
        ] {
            assert!(availability.accounts(route).is_some(), "{route}");
        }
        assert!(availability
            .accounts("synthetic/hf:zai-org/GLM-5")
            .is_none());
    }
}
