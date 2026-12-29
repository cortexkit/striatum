use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use striatum_core::{CapacityId, ModelFact};

use super::{describe_cache, Registry};
use crate::broca_credentials::BrocaCredentials;

pub(in crate::routing_v1) const POOL_LOGIN_METHOD: &str = "apikey";

pub(in crate::routing_v1) fn pooled_api_key_route(
    catalog_targets: &BTreeMap<String, String>,
    provider: &str,
    fact: Option<&ModelFact>,
) -> bool {
    crate::key_pool::is_pool_provider(catalog_targets, provider)
        && !fact
            .and_then(|fact| fact.billing_plane.as_ref())
            .is_some_and(|plane| plane.auth_method == "gateway")
}

impl Registry {
    /// Only these placements can wait for admission under a restricted
    /// decision. Tier support, reach and harness choice all use this view.
    pub(in crate::routing_v1) fn for_nothing_extra(
        &self,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        catalog_targets: &BTreeMap<String, String>,
        now: u64,
    ) -> Self {
        let pools: Arc<HashSet<CapacityId>> = Arc::new(
            facts
                .iter()
                .filter(|fact| pooled_api_key_route(catalog_targets, &fact.provider_id, Some(fact)))
                .map(|fact| fact.route_id().capacity().to_owned_id())
                .collect(),
        );
        let entries = self
            .entries
            .iter()
            .filter(|runner| {
                describe_cache::decision_accounts_only(
                    credentials,
                    &runner.policy.module,
                    now as i64,
                )
            })
            .map(|runner| {
                let mut runner = runner.clone();
                if !credentials
                    .runner_declarations
                    .get(&runner.policy.module)
                    .is_some_and(|declaration| declaration.as_contract().follows_account_choice)
                    || !credentials
                        .runner_routed_accounts
                        .get(&runner.policy.module)
                        .is_some_and(|methods| {
                            methods.iter().any(|method| method == POOL_LOGIN_METHOD)
                        })
                {
                    runner.exclude_unrouted_pools(&pools);
                }
                runner
            })
            .collect();
        Self { entries }
    }
}
