//! What the daemon attested when it bound each route channel of a connection.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    Principal,
};

use crate::account_selection::principal_label;
use crate::request_order::{Arrival, ArrivalOrder};

/// One bound route channel. Every field comes from the bind's control frame,
/// never from a request, and none changes until the channel is bound again.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BoundRoute {
    pub(crate) epoch: u32,
    /// `reserved:<module>`, `direct`, `unverified` or `unattested`. The
    /// account-selection operations namespace admissions and affinity by it and
    /// accept a report only for an admission they issued to the same principal.
    pub(crate) principal: String,
    /// The caller is the module itself. Helpers and relays can have the same
    /// reserved principal as their owner.
    pub(crate) own: bool,
    /// The caller can stop a resumed turn on a permanent account refusal.
    /// Declaring this does not grant permission to use an operation.
    pub(crate) account_final_on_resume: bool,
    /// The caller can retry an unanswered spending check on this route.
    pub(crate) spend_check_wait: bool,
    /// While earlier charges are being added up, the caller can repeat the
    /// same choice without restarting its deadline.
    pub(crate) spending_unsettled: bool,
    /// Older runners discard the whole spending detail if it includes `causes`.
    pub(crate) reads_causes: bool,
    /// Understanding causes does not imply support for new fields inside `limit`.
    pub(crate) reads_open_spend_limit: bool,
    pub(crate) reads_spend_keys_exhausted: bool,
    /// The app id the daemon stamped; it doesn't replace the principal.
    pub(crate) operator_app: Option<String>,
    /// The person at this computer or on one of their paired devices.
    pub(crate) is_person: bool,
    /// `None` for a route opened without a scope.
    pub(crate) scope: Option<DecisionScope>,
    /// Kept apart from the ledger metadata, so that a scope without a project
    /// id still carries its owner and permission.
    pub(crate) scope_authority: Option<ScopeAuthority>,
}

impl BoundRoute {
    pub(crate) fn is_personal(&self) -> bool {
        self.scope_authority
            .as_ref()
            .is_some_and(|scope| scope.personal)
    }

    pub(crate) fn new(
        epoch: u32,
        principal: Option<&Principal>,
        own: bool,
        operator_app: Option<String>,
        scope: Option<&ScopeStamp>,
        harness: &str,
    ) -> Self {
        Self {
            epoch,
            principal: principal_label(principal),
            own,
            account_final_on_resume: false,
            spend_check_wait: false,
            spending_unsettled: false,
            reads_causes: false,
            reads_open_spend_limit: false,
            reads_spend_keys_exhausted: false,
            operator_app,
            is_person: is_person(principal, scope.is_some(), harness),
            scope: scope.map(DecisionScope::from_stamp),
            scope_authority: scope.map(ScopeAuthority::from_stamp),
        }
    }

    /// A caller known by its principal alone, without a route.
    pub(crate) fn without_route(principal: String) -> Self {
        Self {
            epoch: 0,
            principal,
            own: false,
            account_final_on_resume: false,
            spend_check_wait: false,
            spending_unsettled: false,
            reads_causes: false,
            reads_open_spend_limit: false,
            reads_spend_keys_exhausted: false,
            operator_app: None,
            is_person: false,
            scope: None,
            scope_authority: None,
        }
    }
}

/// Connected Devices attests the person's paired devices. A direct route is the
/// person's unless an agent opened it, or it only claims to come from a paired
/// device.
fn is_person(principal: Option<&Principal>, scoped: bool, harness: &str) -> bool {
    match principal {
        Some(Principal::Reserved { module_id }) => module_id == "callosum",
        Some(Principal::Direct) => !scoped && !harness.starts_with("fed-"),
        _ => false,
    }
}

/// The scope a route was bound under, reduced to what the decision ledger
/// keeps: the Entorhinal project id, the session folder and the agent the work
/// is attributed to. It is metadata, not authority. The daemon sends the
/// project id and folder only to a target that provides `scope-workdir/v1`, and
/// a worker's `on_behalf_of_agent` only to one that provides
/// `scope-on-behalf-of/v1` or `worker-runs/v1`; a field the daemon didn't send
/// records nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DecisionScope {
    pub(crate) project_id: Option<String>,
    pub(crate) workdir: Option<String>,
    pub(crate) attributed_agent: Option<AttributedAgent>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AttributedAgent {
    AgentId(String),
    OnBehalfOfAgent(String),
}

impl DecisionScope {
    fn from_stamp(stamp: &ScopeStamp) -> Self {
        Self {
            project_id: stamp.project_id.clone(),
            workdir: stamp.workdir.clone(),
            attributed_agent: stamp
                .attributes
                .agent_id
                .clone()
                .map(AttributedAgent::AgentId)
                .or_else(|| {
                    stamp
                        .attributes
                        .on_behalf_of_agent
                        .clone()
                        .map(AttributedAgent::OnBehalfOfAgent)
                }),
        }
    }
}

/// Retain daemon-stamped authorization for consumer admission even when routing
/// receives no project or workdir metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScopeAuthority {
    pub(crate) owner: String,
    pub(crate) reference: String,
    pub(crate) kind: ScopeKind,
    pub(crate) scope_epoch: u64,
    pub(crate) project_id: Option<String>,
    pub(crate) owner_authorized: bool,
    pub(crate) personal: bool,
    /// The flow the scope belongs to, when the daemon stamped one: the route
    /// carries a flow step, never its owner agent.
    pub(crate) flow_id: Option<String>,
    /// The agent or worker run the scope belongs to, when the daemon stamped one.
    pub(crate) run_id: Option<String>,
}

impl ScopeAuthority {
    fn from_stamp(stamp: &ScopeStamp) -> Self {
        Self {
            owner: principal_label(Some(&stamp.owner)),
            reference: stamp.scope_ref.clone(),
            kind: stamp.kind.clone(),
            scope_epoch: stamp.scope_epoch,
            project_id: stamp.project_id.clone(),
            owner_authorized: stamp.owner_authorized,
            // Only the daemon's bind can mark a scope personal. Older daemons
            // omit the attribute, so their scopes keep managed behavior.
            personal: stamp.attributes.personal == Some(true),
            flow_id: stamp.attributes.flow_id.clone(),
            run_id: stamp.attributes.run_id.clone(),
        }
    }
}

/// The routes bound on one connection, by channel. Clones share the map: a
/// request keeps one to find out later whether its route is still bound.
///
/// The order of the requests is kept here too, because it holds across all
/// routes of the connection.
#[derive(Debug, Clone, Default)]
pub(crate) struct BoundRoutes(
    Arc<Mutex<HashMap<u16, Arc<BoundRoute>>>>,
    ArrivalOrder,
    Arc<std::sync::OnceLock<std::time::Instant>>,
);

impl BoundRoutes {
    pub(crate) fn started_serving(&self) {
        let _ = self.2.set(std::time::Instant::now());
    }

    pub(crate) fn serving_elapsed(&self) -> std::time::Duration {
        self.2
            .get()
            .map_or(std::time::Duration::MAX, |start| start.elapsed())
    }

    #[cfg(test)]
    pub(crate) fn started_ago(&self, elapsed: std::time::Duration) {
        self.2.set(std::time::Instant::now() - elapsed).unwrap();
    }

    /// Replaces whatever the channel was bound to.
    pub(crate) fn bind(&self, channel: u16, route: BoundRoute) {
        self.0.lock().unwrap().insert(channel, Arc::new(route));
    }

    /// End the binding made under `epoch`. A Goodbye that arrives after the
    /// channel was bound again ends nothing.
    pub(crate) fn release(&self, channel: u16, epoch: u32) {
        let mut routes = self.0.lock().unwrap();
        if routes
            .get(&channel)
            .is_some_and(|route| route.epoch == epoch)
        {
            routes.remove(&channel);
        }
    }

    pub(crate) fn get(&self, channel: u16, epoch: u32) -> Option<Arc<BoundRoute>> {
        self.0
            .lock()
            .unwrap()
            .get(&channel)
            .filter(|route| route.epoch == epoch)
            .cloned()
    }

    pub(crate) fn is_bound(&self, channel: u16, epoch: u32) -> bool {
        self.get(channel, epoch).is_some()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }

    /// Note that a request of `principal` arrived. Call this in the order of the
    /// frames, before the request can run.
    pub(crate) fn arrive(&self, principal: &str) -> Arrival {
        self.1.arrive(principal)
    }

    #[cfg(test)]
    pub(crate) fn arrivals(&self) -> &ArrivalOrder {
        &self.1
    }

    /// The bound channels with their epochs, in order.
    #[cfg(test)]
    pub(crate) fn bound(&self) -> Vec<(u16, u32)> {
        let mut bound: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(channel, route)| (*channel, route.epoch))
            .collect();
        bound.sort_unstable();
        bound
    }

    /// Routes with one channel bound without a scope by `principal`, as
    /// [`principal_label`] writes it.
    #[cfg(test)]
    pub(crate) fn for_test(channel: u16, epoch: u32, principal: &str) -> Self {
        let principal = match principal {
            "direct" => Some(Principal::Direct),
            "unverified" => Some(Principal::Unverified),
            "unattested" => None,
            module => Some(Principal::Reserved {
                module_id: module.strip_prefix("reserved:").unwrap().into(),
            }),
        };
        let routes = Self::default();
        routes.bind(
            channel,
            BoundRoute::new(epoch, principal.as_ref(), false, None, None, "shell"),
        );
        routes
    }
}

#[cfg(test)]
#[path = "route_binding_tests.rs"]
mod tests;
