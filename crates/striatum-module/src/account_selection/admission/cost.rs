use cortexkit_role_routing::{capabilities::COST_NOTHING_EXTRA, cost::Cost, errors::Refusal};
use serde::{de, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use striatum_core::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountAdmissionRow, CostRestriction};

use super::super::new_id;
use super::{pin_conflict, AccountAffinityRow, AccountForParams, OpReply, RequestMode};
use crate::routing_v1::budget::AllocationReply;

pub(crate) fn check_member(params: &Value, capabilities: &[&str]) -> Result<(), Refusal> {
    let Some(value) = params.get("cost") else {
        return Ok(());
    };
    let message = if params["mode"] == "continue" {
        "cost is not a member of continuation requests"
    } else if !capabilities.contains(&COST_NOTHING_EXTRA) {
        "cost_nothing_extra is not declared"
    } else if !value.is_null() && !value.is_string() {
        "cost must be a string or null"
    } else {
        return Ok(());
    };
    Err(Refusal::invalid_request("cost", message))
}

/// The caller-bearing decoder otherwise ignores unknown members. Use the same
/// wire enum as the v1 serving parser, without imposing its other fields.
pub(super) fn caller_cost(params: &Value, capabilities: &[&str]) -> Result<Option<Cost>, Refusal> {
    check_member(params, capabilities)?;
    let Some(value) = params.get("cost").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    if ["decision_id", "model_decision_id"]
        .iter()
        .any(|field| !params[*field].is_null())
        || matches!(params["mode"].as_str(), Some("renew" | "reassign"))
    {
        return Err(Refusal::invalid_request(
            "cost",
            "cost is only valid on admission without a named decision",
        ));
    }
    serde_json::from_value(value.clone())
        .map(Some)
        .map_err(|error| Refusal::invalid_request("cost", error.to_string()))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::account_selection) enum CostSource {
    Cost,
    Decision { id: String },
    Pin { id: String },
    ParentAdmission { id: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::account_selection) struct CostFact {
    pub rule: CostRestriction,
    pub source: CostSource,
}

impl CostFact {
    pub(in crate::account_selection) fn from_admission(
        admission: &AccountAdmissionRow,
    ) -> RouteStateResult<Option<Self>> {
        Ok(pin_rule(&admission.pin_id)?.map(|rule| Self {
            rule,
            source: CostSource::ParentAdmission {
                id: admission.admission_id.clone(),
            },
        }))
    }

    pub(super) fn from_pin(pin: &AccountAffinityRow) -> RouteStateResult<Option<Self>> {
        Ok(pin_rule(&pin.pin_id)?.map(|rule| Self {
            rule,
            source: CostSource::Pin {
                id: pin.pin_id.clone(),
            },
        }))
    }

    pub(in crate::account_selection) fn inherited(id: &str, rule: CostRestriction) -> Self {
        Self {
            rule,
            source: CostSource::Decision { id: id.into() },
        }
    }

    pub(in crate::account_selection) fn explicit(cost: Cost) -> Self {
        let rule = match cost {
            Cost::NothingExtra => CostRestriction::NothingExtra,
            // A new wire value needs a matching allocator rule before this router can serve it.
            _ => unreachable!("unrecognized routing cost"),
        };
        Self {
            rule,
            source: CostSource::Cost,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DerivedCostSlot(Arc<Mutex<Option<CostFact>>>);

impl AccountForParams {
    pub(super) fn depends_on_expected_pin(&self) -> bool {
        self.expected_pin.is_some()
            && (self.mode != RequestMode::Admit
                || (self.fork_of.is_none()
                    && self.explicit_cost.is_none()
                    && self.model_decision_id.is_none()))
    }

    pub(crate) fn has_derived_cost_source(&self) -> bool {
        self.depends_on_expected_pin() || self.fork_of.is_some()
    }

    pub(crate) fn track_derived_cost(&mut self, slot: impl FnOnce() -> DerivedCostSlot) {
        if self.has_derived_cost_source() {
            self.derived_cost = Some(slot());
        }
    }

    pub(crate) fn recover_derived_cost(&mut self) {
        if let Some(fact) = self
            .derived_cost
            .as_ref()
            .and_then(|slot| slot.0.lock().unwrap().clone())
        {
            self.cost_restriction = Some(fact);
        }
    }

    pub(super) fn remember_derived_cost(&self) {
        if let Some(slot) = &self.derived_cost {
            slot.0.lock().unwrap().clone_from(&self.cost_restriction);
        }
    }

    pub(super) fn verified_pin<'a>(
        &self,
        affinity: Option<&'a AccountAffinityRow>,
        now: i64,
    ) -> Result<&'a AccountAffinityRow, OpReply> {
        let expected = self.expected_pin.as_ref().expect("pin-dependent request");
        let Some(pin) = affinity.filter(|pin| {
            pin.pin_id == expected.id
                && pin.pin_generation == expected.generation
                && (pin.expires_at > now || pin.lease_valid_until.is_some_and(|until| until > now))
        }) else {
            return Err(pin_conflict(affinity, expected));
        };
        Ok(pin)
    }

    pub(super) fn with_derived_cost(
        &self,
        source: Option<CostFact>,
    ) -> Result<Option<CostFact>, OpReply> {
        if source.is_some()
            && self.model_decision_id.is_some()
            && self
                .decision
                .if_read()
                .is_some_and(|decision| decision.facts().cost_restriction.is_none())
        {
            return Err(OpReply::refused(Refusal::invalid_request(
                self.named_decision_field.unwrap_or("model_decision_id"),
                "the named decision does not preserve the admission's cost restriction",
            )));
        }
        // A named restricted decision or an explicit cost is the recorded
        // source when the request sends one, even if the pin agrees with it.
        Ok(self
            .cost_restriction
            .as_ref()
            .filter(|fact| matches!(fact.source, CostSource::Cost | CostSource::Decision { .. }))
            .cloned()
            .or(source))
    }

    pub(super) fn keyless_refusal(&self) -> Option<OpReply> {
        self.keyless.then(|| {
            if self.cost_restriction.is_some() {
                super::restricted_allocation::admission_refusal(
                    striatum_core::accounts::CostRefusal::NoCoverage,
                    0,
                )
            } else {
                OpReply::refused(crate::routing_v1::accounts::login_not_required())
            }
        })
    }
}

// Every ordinary pin starts with `pin_`; reserve a disjoint namespace while
// keeping the allocator's usual ID and entropy inside it.
const RESTRICTED_PIN_PREFIX: &str = AccountAdmissionRow::RESTRICTED_PIN_PREFIX;

pub(super) fn mint_pin(rule: Option<CostRestriction>) -> String {
    let id = new_id("pin");
    match rule {
        Some(CostRestriction::NothingExtra) => format!("{RESTRICTED_PIN_PREFIX}{id}"),
        None => id,
    }
}

pub(crate) fn pin_rule(id: &str) -> RouteStateResult<Option<CostRestriction>> {
    let Some(suffix) = id.strip_prefix(RESTRICTED_PIN_PREFIX) else {
        return Ok(None);
    };
    let valid = suffix.strip_prefix("pin_").is_some_and(|digest| {
        digest.len() == 24
            && digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    });
    if !valid {
        return Err(RouteStateStoreError::other("malformed restricted pin ID"));
    }
    Ok(Some(CostRestriction::NothingExtra))
}

/// Validate only where the admission and its recorded decision are already
/// loaded. The pin identifies the rule, never the serialized public answer.
pub(crate) fn validate_recorded_fact(recorded: &str, pin_id: &str) -> RouteStateResult<()> {
    recorded_fact(recorded, pin_id).map(|_| ())
}

fn recorded_fact(recorded: &str, pin_id: &str) -> RouteStateResult<Option<CostFact>> {
    #[derive(Deserialize)]
    struct Recorded {
        #[serde(default, deserialize_with = "present_fact")]
        cost_restriction: Option<CostFact>,
    }
    fn present_fact<'de, D: Deserializer<'de>>(input: D) -> Result<Option<CostFact>, D::Error> {
        decode_fact(input).map(Some)
    }
    if !recorded.trim_start().starts_with('{') {
        return Err(RouteStateStoreError::other(
            "stored account decision is not an object",
        ));
    }
    let decoded: Recorded = serde_json::from_str(recorded).map_err(|error| {
        RouteStateStoreError::other(format!("stored account decision undecodable: {error}"))
    })?;
    check_fact(decoded.cost_restriction, pin_id)
}

fn decode_fact<'de, D: Deserializer<'de>>(input: D) -> Result<CostFact, D::Error> {
    // A stored member is an object, not null or a positional tuple.
    struct FactObject;
    impl<'de> de::Visitor<'de> for FactObject {
        type Value = CostFact;

        fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            out.write_str("a stored admission cost restriction object")
        }

        fn visit_map<M: de::MapAccess<'de>>(self, map: M) -> Result<CostFact, M::Error> {
            CostFact::deserialize(de::value::MapAccessDeserializer::new(map))
        }
    }
    input.deserialize_map(FactObject)
}

pub(super) fn replay_fact(
    pin_id: &str,
    member: Option<&str>,
) -> RouteStateResult<Option<CostFact>> {
    let fact = member
        .map(|member| {
            let mut input = serde_json::Deserializer::from_str(member);
            let fact = decode_fact(&mut input)?;
            input.end()?;
            Ok::<_, serde_json::Error>(fact)
        })
        .transpose()
        .map_err(|error| {
            RouteStateStoreError::other(format!("stored cost fact undecodable: {error}"))
        })?;
    check_fact(fact, pin_id)
}

pub(crate) fn replay_rule(
    pin_id: &str,
    member: Option<&str>,
) -> RouteStateResult<Option<CostRestriction>> {
    Ok(replay_fact(pin_id, member)?.map(|fact| fact.rule))
}

pub(crate) fn check_decision_rule(
    stored: Option<CostRestriction>,
    named: Option<CostRestriction>,
) -> RouteStateResult<()> {
    if stored != named {
        return Err(RouteStateStoreError::other(
            "admission pin disagrees with the cost restriction of its named decision",
        ));
    }
    Ok(())
}

fn check_fact(fact: Option<CostFact>, pin_id: &str) -> RouteStateResult<Option<CostFact>> {
    if fact.as_ref().map(|fact| fact.rule) != pin_rule(pin_id)? {
        return Err(RouteStateStoreError::other(
            "recorded admission cost restriction disagrees with its pin",
        ));
    }
    Ok(fact)
}

#[cfg(test)]
#[path = "cost_tests.rs"]
mod tests;
