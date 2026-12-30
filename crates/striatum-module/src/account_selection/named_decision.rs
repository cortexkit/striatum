//! The selection that an account request names, read once for the request.
//!
//! The first step that needs it reads it, and every later one is handed this
//! value: limits, the binding check, the roster, the service level, the account
//! class and the spending question. None of these facts changes after the
//! selection. What can change is still read where it is needed: replays, pins,
//! blocks, quota and free places.

use super::*;
use striatum_core::accounts::AllowedAccountClass;
use striatum_store::{BoundDecision, DecisionFacts, UnboundDecision, V1Decision};

#[derive(Debug)]
pub(crate) struct NamedDecision {
    /// Absent for a decision from before decisions were bound to their caller.
    /// Only requests that carry their caller in the body can name one.
    binding: Option<V1Decision>,
    consumer: String,
    allowed_account_class: AllowedAccountClass,
    facts: DecisionFacts,
}

impl NamedDecision {
    pub(crate) fn binding(&self) -> Option<&V1Decision> {
        self.binding.as_ref()
    }

    pub(crate) fn facts(&self) -> &DecisionFacts {
        &self.facts
    }

    pub(super) fn consumer(&self) -> &str {
        &self.consumer
    }

    pub(super) fn allowed_account_class(&self) -> AllowedAccountClass {
        self.allowed_account_class
    }
}

impl From<BoundDecision> for NamedDecision {
    fn from(decision: BoundDecision) -> Self {
        Self {
            consumer: decision.binding.consumer.clone(),
            allowed_account_class: decision.binding.allowed_account_class,
            binding: Some(decision.binding),
            facts: decision.facts,
        }
    }
}

impl From<UnboundDecision> for NamedDecision {
    fn from(decision: UnboundDecision) -> Self {
        Self {
            binding: None,
            consumer: decision.consumer,
            allowed_account_class: decision.allowed_account_class,
            facts: decision.facts,
        }
    }
}

/// What reading the named decision gave. A failed read stays apart from a
/// decision that doesn't exist: it is refused as a store failure, but only
/// where the request comes to need the decision, after its replay and its
/// caller were checked.
#[derive(Clone, Debug)]
pub(crate) struct RequestDecision(
    Result<Option<std::sync::Arc<NamedDecision>>, RouteStateStoreError>,
);

impl Default for RequestDecision {
    /// A request that names none.
    fn default() -> Self {
        Self(Ok(None))
    }
}

impl RequestDecision {
    /// Read the decision that a request names. Only account requests act on one.
    pub(crate) fn of_request(method: &str, params: &Value, store: &SqliteRouteStateStore) -> Self {
        if method != ACCOUNT_FOR_OP {
            return Self::default();
        }
        Self::read(
            store,
            if params["mode"] == "continue" {
                params["previous_decision_id"].as_str()
            } else {
                params["model_decision_id"]
                    .as_str()
                    .or_else(|| params["decision_id"].as_str())
            },
        )
    }

    pub(super) fn read(store: &SqliteRouteStateStore, decision_id: Option<&str>) -> Self {
        let Some(id) = decision_id else {
            return Self::default();
        };
        Self(
            store
                .bound_decision(id)
                .and_then(|bound| match bound {
                    Some(decision) => Ok(Some(NamedDecision::from(decision))),
                    // Retention may leave only the ledger. Old request bodies
                    // that supply their runner may still read a saved rule that
                    // requires plan coverage. They cannot recover a pruned
                    // project's binding or use the ledger as permission to pay.
                    None => Ok(store
                        .unbound_decision(id)?
                        .filter(|decision| {
                            !decision.facts.project_nonpayable
                                && (!decision.recorded_with_binding
                                    || decision.facts.cost_restriction.is_some())
                        })
                        .map(NamedDecision::from)),
                })
                .map(|decision| decision.map(std::sync::Arc::new)),
        )
    }

    pub(crate) fn get(&self) -> Result<Option<&NamedDecision>, RouteStateStoreError> {
        match &self.0 {
            Ok(decision) => Ok(decision.as_deref()),
            Err(error) => Err(error.clone()),
        }
    }

    /// The decision for a step that prepares or logs and refuses nothing. The
    /// step that needs a failed read calls [`Self::get`].
    pub(crate) fn if_read(&self) -> Option<&NamedDecision> {
        self.0.as_ref().ok()?.as_deref()
    }

    pub(crate) fn binding(&self) -> Option<&V1Decision> {
        self.if_read()?.binding()
    }

    pub(super) fn model_was_named(&self) -> bool {
        self.if_read()
            .is_some_and(|decision| decision.facts().chosen_by.is_named())
    }

    pub(super) fn project_nonpayable(&self) -> bool {
        self.if_read()
            .is_some_and(|decision| decision.facts().project_nonpayable)
    }

    pub(super) fn panel_spare_nonpayable(&self) -> bool {
        self.if_read()
            .is_some_and(|decision| decision.facts().panel_spare_nonpayable)
    }
}

#[cfg(test)]
impl RequestDecision {
    pub(crate) fn failed_for_test(error: &str) -> Self {
        Self(Err(RouteStateStoreError::other(error)))
    }
}
