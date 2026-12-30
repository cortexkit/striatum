use super::{cost, AccountForParams, OpReply, RequestDecision};
use crate::{account_state::AccountCommand, routing_v1::budget::AllocationReply};
use cortexkit_role_routing::errors::Refusal;
use striatum_core::RouteStateResult;
use striatum_store::{AdmissionReplayRow, CostRestriction};

pub(super) struct ReplayRequest {
    model_decision_id: Option<String>,
    decision: RequestDecision,
    pub(super) explicit_cost: Option<cortexkit_role_routing::cost::Cost>,
    explicit_or_internal_rule: Option<CostRestriction>,
    expected: Option<super::PinRef>,
    parent: Option<String>,
}

impl ReplayRequest {
    pub(super) fn of(params: &AccountForParams) -> Self {
        Self {
            model_decision_id: params.model_decision_id.clone(),
            decision: params.decision.clone(),
            explicit_cost: params.explicit_cost,
            explicit_or_internal_rule: params
                .explicit_cost
                .map(cost::CostFact::explicit)
                .or_else(|| {
                    params
                        .cost_restriction
                        .clone()
                        .filter(|_| !params.has_derived_cost_source())
                })
                .map(|fact| fact.rule),
            expected: params
                .expected_pin
                .clone()
                .filter(|_| params.depends_on_expected_pin()),
            parent: params
                .fork_of
                .as_ref()
                .map(|fork| fork.admission_id.clone()),
        }
    }

    /// Only run after the fingerprint matches. The fingerprint binds the pin
    /// reference and fork parent, but deliberately omits the named decision.
    pub(super) fn compare(
        &self,
        tx: &AccountCommand<'_>,
        recorded: &AdmissionReplayRow,
        now: i64,
    ) -> RouteStateResult<Comparison> {
        let row = &recorded.row;
        let fact = cost::replay_fact(&row.pin_id, row.replay_cost_fact.as_deref())?;
        let stored = fact.as_ref().map(|fact| fact.rule);
        if let Some(id) = &self.model_decision_id {
            let original_decision = matches!(fact.as_ref().map(|fact| &fact.source),
                Some(cost::CostSource::Decision { id: original }) if original == id);
            return Ok(match self.decision.get()? {
                Some(decision) => {
                    // Legacy callers may rename model provenance on a retry,
                    // but a nonpayable decision cannot adopt an existing grant
                    // that did not have to pass its payment rule.
                    if decision.facts().project_nonpayable
                        && recorded.original_model_decision_id.as_ref() != Some(id)
                    {
                        return Ok(Comparison::Conflict);
                    }
                    let named = decision.facts().cost_restriction;
                    if original_decision {
                        cost::check_decision_rule(stored, named)?;
                    }
                    Comparison::equal(stored, named)
                }
                None if stored.is_some() && !original_decision => Comparison::UnknownDecision,
                None => Comparison::Match,
            });
        }

        if self.explicit_or_internal_rule.is_some() {
            return Ok(Comparison::equal(stored, self.explicit_or_internal_rule));
        }
        if let Some(expected) = &self.expected {
            // The grant itself can authenticate the exact generation even
            // when the conversation later moved on to a different one.
            if expected.id == row.pin_id && expected.generation == row.pin_generation {
                return Ok(Comparison::Match);
            }
            // A move replaces the input pin. The fingerprint still binds its
            // exact generation, but a decision omitted on retry is invisible
            // to the fingerprint. Only use provenance saved with the grant.
            if row.request_mode == "reassign"
                && match fact.as_ref().map(|fact| &fact.source) {
                    Some(cost::CostSource::Pin { id }) => id == &expected.id,
                    None => recorded.original_without_model_decision,
                    _ => false,
                }
            {
                return Ok(Comparison::Match);
            }
            let affinity = tx.affinity_for_replay(row);
            let Some(pin) = affinity.filter(|pin| {
                pin.pin_id == expected.id
                    && pin.pin_generation == expected.generation
                    && (pin.expires_at > now
                        || pin.lease_valid_until.is_some_and(|until| until > now))
            }) else {
                return Ok(Comparison::Conflict);
            };
            return Ok(Comparison::equal(stored, cost::pin_rule(&pin.pin_id)?));
        }
        if let Some(parent) = &self.parent {
            // A restricted parent always makes its fork restricted. The rule
            // on the parent's original grant also holds for any continuation.
            if stored.is_none()
                || matches!(fact.as_ref().map(|fact| &fact.source),
                Some(cost::CostSource::ParentAdmission { id }) if id == parent)
            {
                return Ok(Comparison::Match);
            }
            let Some(pin_id) = tx.open_parent_pin_for_replay(&row.principal, parent, &row.provider)
            else {
                return Ok(Comparison::Conflict);
            };
            return Ok(Comparison::equal(stored, cost::pin_rule(pin_id)?));
        }
        Ok(Comparison::equal(stored, None))
    }
}

pub(super) enum Comparison {
    Match,
    Conflict,
    UnknownDecision,
}

impl Comparison {
    fn equal(stored: Option<CostRestriction>, requested: Option<CostRestriction>) -> Self {
        if stored == requested {
            Self::Match
        } else {
            Self::Conflict
        }
    }

    pub(super) fn refusal(&self) -> Option<OpReply> {
        match self {
            Self::UnknownDecision => Some(OpReply::refused(Refusal::unknown_decision())),
            _ => None,
        }
    }
}
