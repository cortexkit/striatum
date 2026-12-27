//! The priced facts and account state a selection starts from.
//!
//! A page evaluates many tasks and panel seats under the same settings, and
//! most of them start from the same inputs. [`Preparations`] keeps what one of
//! them worked out for the others. It belongs to the page's [`RequestInputs`]
//! and is used only with a [`Sweep`] that shares its answers, because only
//! those evaluations judge the accounts at one moment. A live selection always
//! prepares its own.

use std::sync::{Arc, Mutex};

use super::attempt::Attempt;
use super::*;
use crate::account_selection::Sweep;
use crate::account_state::AccountState;
use crate::routing_v1::panels::Field;
use crate::routing_v1::runners::Registry;

/// The inputs of one selection, which it may change.
pub(in crate::routing_v1) struct PricedInputs {
    pub now: f64,
    pub facts: Arc<Vec<ModelFact>>,
    pub snapshot: Arc<ModelRouteStateSnapshot>,
    pub priced: crate::select::PricedSelection,
    /// What the evaluations that start from these inputs share.
    pub(super) common: Option<Arc<Common>>,
}

impl PricedInputs {
    /// What a new panel chooses from. The panels of a task ask for the same
    /// and differ only in their class.
    pub fn panel_field(
        self,
        request: &cortexkit_role_routing::panel::SelectPanelRequest,
        find: impl FnOnce(Self) -> Result<Field, Refusal>,
    ) -> Result<Arc<Field>, Refusal> {
        let Some(common) = self.common.clone() else {
            return find(self).map(Arc::new);
        };
        let mut key = serde_json::to_value(request).map_err(store_refusal)?;
        without(&mut key, "class");
        common.fields.get(key, || find(self))
    }

    /// The registry that `build` makes from these facts. `key` names what else
    /// it depends on.
    fn registry(
        &self,
        key: impl FnOnce() -> RegistryKey,
        build: impl FnOnce() -> Registry,
    ) -> Arc<Registry> {
        match &self.common {
            Some(common) => common
                .registries
                .get(key(), || Ok::<_, std::convert::Infallible>(build()))
                .unwrap_or_else(|never| match never {}),
            None => Arc::new(build()),
        }
    }
}

impl RequestInputs {
    /// The runners that can serve one task, for facts priced from these inputs.
    pub(in crate::routing_v1) fn task_registry(
        &self,
        start: &PricedInputs,
        credentials: &crate::broca_credentials::BrocaCredentials,
        consumer: &crate::config_policy::ConsumerPolicy,
        now_ms: u64,
        harness: Option<&str>,
        requirements: &cortexkit_role_routing::select::Requirements,
    ) -> Arc<Registry> {
        start.registry(
            || RegistryKey {
                runners: consumer.runners.clone(),
                harness: harness.map(str::to_owned),
                needs: crate::routing_v1::runners::TaskNeeds::of(requirements),
            },
            || {
                #[cfg(test)]
                count_page_build(&self.operator_config, 1);
                Registry::build_for_task(
                    crate::routing_v1::runners::RunnerPolicies::for_consumer(
                        &self.operator_config,
                        consumer,
                    ),
                    credentials,
                    &start.facts,
                    now_ms,
                    harness,
                    requirements,
                )
            },
        )
    }
}

/// What tasks under the same settings can differ in when
/// [`Registry::build_for_task`] serves them.
#[derive(PartialEq)]
struct RegistryKey {
    runners: Option<Vec<RunnerPolicy>>,
    harness: Option<String>,
    needs: crate::routing_v1::runners::TaskNeeds,
}

/// Values by key, each worked out once. Whoever asks for a value that another
/// thread is working out waits for it. A failure is not kept.
struct Once<K, V>(Mutex<Vec<(K, Slot<V>)>>);

type Slot<V> = Arc<Mutex<Option<Arc<V>>>>;

impl<K, V> Default for Once<K, V> {
    fn default() -> Self {
        Self(Default::default())
    }
}

impl<K: PartialEq, V> Once<K, V> {
    fn get<E>(&self, key: K, find: impl FnOnce() -> Result<V, E>) -> Result<Arc<V>, E> {
        let slot = {
            let mut entries = self.0.lock().unwrap();
            match entries.iter().find(|(known, _)| *known == key) {
                Some((_, slot)) => slot.clone(),
                None => {
                    let slot = Slot::default();
                    entries.push((key, slot.clone()));
                    slot
                }
            }
        };
        let mut value = slot.lock().unwrap();
        if let Some(value) = &*value {
            return Ok(value.clone());
        }
        let found = Arc::new(find()?);
        *value = Some(found.clone());
        Ok(found)
    }
}

fn without(request: &mut Value, member: &str) {
    if let Some(members) = request.as_object_mut() {
        members.remove(member);
    }
}

/// The state of the accounts and the payment that a preparation starts from.
#[derive(PartialEq)]
struct Start {
    captured: SameState,
    accounts: SameState,
    priced_per_token: bool,
    purchased_credit_provider: Option<String>,
}

/// States compare by their content, which is quick for two that share it.
struct SameState(Arc<AccountState>);

impl PartialEq for SameState {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0 == other.0
    }
}

/// See the module's description.
#[derive(Default)]
pub(super) struct Preparations(Once<Start, Common>);

/// One preparation, and what else follows from it for several evaluations.
pub(super) struct Common {
    now: f64,
    facts: Arc<Vec<ModelFact>>,
    snapshot: Arc<ModelRouteStateSnapshot>,
    priced: crate::select::PricedSelection,
    /// The accounts after the repairs that reading them made.
    accounts: Arc<AccountState>,
    registries: Once<RegistryKey, Registry>,
    /// By the seat's request without its pin.
    attempts: Once<Value, Attempt>,
    /// By the panel's request without its class.
    fields: Once<Value, Field>,
}

impl Common {
    fn inputs(self: Arc<Self>, accounts: &Sweep) -> PricedInputs {
        accounts.adopt(self.accounts.clone());
        PricedInputs {
            now: self.now,
            facts: self.facts.clone(),
            snapshot: self.snapshot.clone(),
            priced: self.priced.for_equal_evaluation(),
            common: Some(self),
        }
    }

    /// The candidates of a panel seat. All seats of a panel ask for the same
    /// ones and differ only in the model they pin.
    pub(super) fn seat_attempt(
        &self,
        params: &Value,
        find: impl FnOnce() -> Result<Attempt, Refusal>,
    ) -> Result<Arc<Attempt>, Refusal> {
        let mut key = params.clone();
        without(&mut key, "pin");
        self.attempts.get(key, find)
    }
}

impl RequestInputs {
    /// Read the accounts and price the facts for one selection. An evaluation
    /// gives its private accounts and grants no probes; a live selection
    /// reserves its probes once it knows its runners.
    pub(in crate::routing_v1) fn priced(
        &self,
        deps: &Deps<'_>,
        accounts: Option<&Sweep>,
        priced_per_token: bool,
        purchased_credit_provider: Option<&str>,
    ) -> Result<PricedInputs, Refusal> {
        let shared = self
            .preparations
            .as_ref()
            .zip(accounts.filter(|accounts| accounts.shares_answers()));
        let Some((preparations, accounts)) = shared else {
            return self.price(deps, accounts, priced_per_token, purchased_credit_provider);
        };
        let before = accounts.state();
        let start = Start {
            captured: SameState(accounts.initial.clone()),
            accounts: SameState(before.clone()),
            priced_per_token,
            purchased_credit_provider: purchased_credit_provider.map(str::to_owned),
        };
        let common = preparations.0.get(start, || {
            let inputs = self.price(
                deps,
                Some(accounts),
                priced_per_token,
                purchased_credit_provider,
            )?;
            if let Some(classes) = &inputs.priced.classes {
                classes.index_for_equal_contexts();
            }
            // Keep the pointer of a state that no repair changed, so that
            // the next seat of a panel starts from a known one.
            let after = accounts.state();
            let after = if *after == *before { before } else { after };
            Ok::<_, Refusal>(Common {
                now: inputs.now,
                facts: inputs.facts,
                snapshot: inputs.snapshot,
                priced: inputs.priced,
                accounts: after,
                registries: Default::default(),
                attempts: Default::default(),
                fields: Default::default(),
            })
        })?;
        Ok(common.inputs(accounts))
    }

    fn price(
        &self,
        deps: &Deps<'_>,
        accounts: Option<&Sweep>,
        priced_per_token: bool,
        purchased_credit_provider: Option<&str>,
    ) -> Result<PricedInputs, Refusal> {
        #[cfg(test)]
        if accounts.is_some() {
            count_page_build(&self.operator_config, 0);
        }
        let crate::PreparedSelectionInputs {
            catalog_snapshot,
            now,
            mut facts,
            mut snapshot,
            quota_signal_json,
        } = self.prepare_for_sweep(deps, accounts, purchased_credit_provider)?;
        let sources = SelectionPolicySources {
            live_config: &self.live_config,
            operator_config: &self.operator_config,
            operator_config_path: deps.settings.path(),
            catalog_targets: &self.catalog_targets,
        };
        let priced = crate::select::price_selection_inputs_for_sweep(
            &mut facts,
            &mut snapshot,
            quota_signal_json,
            &sources,
            &catalog_snapshot,
            deps.store,
            deps.broca_credentials,
            true,
            priced_per_token,
            false,
            accounts,
        )
        .map_err(store_refusal)?;
        Ok(PricedInputs {
            now,
            facts: Arc::new(facts),
            snapshot: Arc::new(snapshot),
            priced,
            common: None,
        })
    }
}

/// How often the evaluations under one configuration priced the facts,
/// built a registry, and worked out what panel seats and panels choose from.
#[cfg(test)]
static PAGE_BUILDS: Mutex<std::collections::BTreeMap<usize, [usize; 4]>> =
    Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(in crate::routing_v1) fn count_page_build(
    config: &Arc<config_overrides::LiveConfig>,
    stage: usize,
) {
    PAGE_BUILDS
        .lock()
        .unwrap()
        .entry(Arc::as_ptr(config) as usize)
        .or_default()[stage] += 1;
}

#[cfg(test)]
pub(in crate::routing_v1) fn take_page_builds(
    config: &Arc<config_overrides::LiveConfig>,
) -> [usize; 4] {
    let key = Arc::as_ptr(config) as usize;
    PAGE_BUILDS.lock().unwrap().remove(&key).unwrap_or_default()
}
