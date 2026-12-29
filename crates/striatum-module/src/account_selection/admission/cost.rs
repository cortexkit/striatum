use cortexkit_role_routing::{capabilities::COST_NOTHING_EXTRA, cost::Cost, errors::Refusal};
use serde::{de, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use striatum_core::{RouteStateResult, RouteStateStoreError};
use striatum_store::CostRestriction;

use super::super::new_id;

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

// Every ordinary pin starts with `pin_`; reserve a disjoint namespace while
// keeping the allocator's usual ID and entropy inside it.
const RESTRICTED_PIN_PREFIX: &str = "cost_nothing_extra:";

pub(super) fn mint_pin(rule: Option<CostRestriction>) -> String {
    let id = new_id("pin");
    match rule {
        Some(CostRestriction::NothingExtra) => format!("{RESTRICTED_PIN_PREFIX}{id}"),
        None => id,
    }
}

pub(in crate::account_selection) fn pin_rule(
    id: &str,
) -> RouteStateResult<Option<CostRestriction>> {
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
pub(in crate::account_selection) fn recorded_fact(
    recorded: &str,
    pin_id: &str,
) -> RouteStateResult<Option<CostFact>> {
    #[derive(Deserialize)]
    struct Recorded {
        #[serde(default, deserialize_with = "present_fact")]
        cost_restriction: Option<CostFact>,
    }
    fn present_fact<'de, D: Deserializer<'de>>(input: D) -> Result<Option<CostFact>, D::Error> {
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
        input.deserialize_map(FactObject).map(Some)
    }
    if !recorded.trim_start().starts_with('{') {
        return Err(RouteStateStoreError::other(
            "stored account decision is not an object",
        ));
    }
    let decoded: Recorded = serde_json::from_str(recorded).map_err(|error| {
        RouteStateStoreError::other(format!("stored account decision undecodable: {error}"))
    })?;
    let fact = decoded.cost_restriction;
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
