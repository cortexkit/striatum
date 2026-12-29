use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use striatum_core::{CapacityId, ModelFact};
use subc_client_rs::{CallOptions, SubcConsumer};
use tokio::task::JoinHandle;

use super::{
    admission::RunnerDescribe,
    describe_cache::LAST_GOOD_MS,
    enrollment::{self, Identity},
    Registry,
};
use crate::broca_credentials::BrocaCredentials;

pub(in crate::routing_v1) const POOL_LOGIN_METHOD: &str = "apikey";
const GROUP: &str = "decision_accounts_only";

#[derive(Debug, Clone)]
pub(crate) struct DecisionAccounts {
    identity: Identity,
    pub(super) observed_at: i64,
    routed_accounts: Vec<String>,
}

pub(super) fn refresh_identities(
    credentials: &mut BrocaCredentials,
    modules: &Value,
    eligible: &BTreeSet<String>,
    present: &BTreeSet<&str>,
) {
    let identities: BTreeMap<_, _> = modules
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Identity::verified_entry)
        .filter(|(module, _)| eligible.contains(*module))
        .map(|(module, identity)| (module.to_owned(), identity))
        .collect();
    credentials
        .runner_decision_accounts_only
        .retain(|module, observed| {
            !present.contains(module.as_str()) || identities.get(module) == Some(&observed.identity)
        });
    credentials.runner_describe_identities = identities;
}

// A reply without a well-formed capability list cannot establish support or withdrawal.
fn opted_in(describe: &Value) -> Option<bool> {
    let groups = describe
        .get("result")
        .unwrap_or(describe)
        .get("capabilities")?
        .as_array()?;
    groups
        .iter()
        .all(Value::is_string)
        .then(|| groups.iter().any(|group| group == GROUP))
}

pub(super) fn observe(
    credentials: &mut BrocaCredentials,
    module: &str,
    identity: &Identity,
    describe: &Value,
    now: i64,
) {
    if credentials.runner_describe_identities.get(module) != Some(identity) {
        return;
    }
    match opted_in(describe) {
        Some(true) => {
            let routed_accounts =
                super::routed_accounts_from_describe(describe).unwrap_or_default();
            credentials.runner_decision_accounts_only.insert(
                module.into(),
                DecisionAccounts {
                    identity: identity.clone(),
                    observed_at: now,
                    routed_accounts,
                },
            );
        }
        Some(false) => {
            credentials.runner_decision_accounts_only.remove(module);
        }
        None => {}
    }
}

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct Confirmations(BTreeMap<String, (Identity, JoinHandle<()>)>);

impl Confirmations {
    /// Configured runners keep their managed describe and retry behavior. Only
    /// an opt-in needs a separate attested read, off the ordinary call path.
    pub(super) fn managed_reply(
        &mut self,
        consumer: &Arc<SubcConsumer>,
        credentials: &crate::SharedBrocaCredentials,
        module: &str,
        reply: RunnerDescribe,
    ) {
        self.0.retain(|_, (_, task)| !task.is_finished());
        let Some(identity) = reply.expected else {
            return;
        };
        match opted_in(&reply.value) {
            None => return,
            Some(false) => {
                if self
                    .0
                    .get(module)
                    .is_some_and(|(pending, _)| pending == &identity)
                {
                    if let Some((_, task)) = self.0.remove(module) {
                        task.abort();
                    }
                }
                if let Ok(mut credentials) = credentials.lock() {
                    // Withdrawal narrows eligibility even without attestation. A reply started
                    // before the current catalog entry cannot withdraw its successor.
                    observe(
                        &mut credentials,
                        module,
                        &identity,
                        &reply.value,
                        crate::now_ms() as i64,
                    );
                }
                return;
            }
            Some(true) => {}
        }
        if self
            .0
            .get(module)
            .is_some_and(|(pending, _)| pending == &identity)
        {
            return;
        }
        if let Some((_, task)) = self.0.remove(module) {
            task.abort();
        }
        let consumer = consumer.clone();
        let credentials = credentials.clone();
        let module = module.to_owned();
        let task = tokio::spawn({
            let module = module.clone();
            let identity = identity.clone();
            async move {
                let result = tokio::time::timeout(
                    CONFIRM_TIMEOUT,
                    enrollment::describe_attested(
                        &consumer,
                        &module,
                        subc_protocol::BindIdentity::new(
                            crate::DEFAULT_MODULE_ID,
                            "runner-decision-accounts",
                        ),
                        br#"{"method":"role.describe","params":{}}"#.to_vec(),
                        CallOptions {
                            timeout: CONFIRM_TIMEOUT,
                            ..Default::default()
                        },
                        &identity,
                        None,
                    ),
                )
                .await;
                if let Ok(Ok(bytes)) = result {
                    if let (Ok(describe), Ok(mut credentials)) =
                        (serde_json::from_slice(&bytes), credentials.lock())
                    {
                        observe(
                            &mut credentials,
                            &module,
                            &identity,
                            &describe,
                            crate::now_ms() as i64,
                        );
                    }
                }
            }
        });
        self.0.insert(module, (identity, task));
    }
}

impl Drop for Confirmations {
    fn drop(&mut self) {
        for (_, task) in self.0.values() {
            task.abort();
        }
    }
}

#[cfg(test)]
pub(crate) fn fixture_role(credentials: &mut BrocaCredentials, module: &str, now: i64) {
    let routed_accounts = credentials
        .runner_routed_accounts
        .get(module)
        .cloned()
        .unwrap_or_default();
    credentials.runner_decision_accounts_only.insert(
        module.into(),
        DecisionAccounts {
            identity: Identity::fixture(),
            observed_at: now,
            routed_accounts,
        },
    );
}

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
            .filter_map(|runner| {
                credentials
                    .runner_decision_accounts_only
                    .get(&runner.policy.module)
                    .filter(|observed| {
                        (now as i64).saturating_sub(observed.observed_at) < LAST_GOOD_MS
                    })
                    .map(|observed| (runner, observed))
            })
            .map(|(runner, observed)| {
                let mut runner = runner.clone();
                runner.routed_accounts.clone_from(&observed.routed_accounts);
                if !credentials
                    .runner_declarations
                    .get(&runner.policy.module)
                    .is_some_and(|declaration| declaration.as_contract().follows_account_choice)
                    || !runner
                        .routed_accounts
                        .iter()
                        .any(|method| method == POOL_LOGIN_METHOD)
                {
                    runner.exclude_unrouted_pools(&pools);
                }
                runner
            })
            .collect();
        Self { entries }
    }
}
