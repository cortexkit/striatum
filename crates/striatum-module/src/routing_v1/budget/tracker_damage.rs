use cortexkit_causes::{Cause, MAX_CAUSES};
use cortexkit_role_budget::STORE_DAMAGED;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use serde::Deserialize;
use serde_json::Value;

use super::Caller;
use crate::causes::MAX_ENCODED_CAUSE_BYTES;

#[cfg(test)]
#[path = "tracker_damage_tests.rs"]
mod tests;

pub(super) fn causes(code: &str, detail: Option<&Value>) -> Option<Value> {
    if code != STORE_DAMAGED {
        return None;
    }
    let raw = detail?.get("causes")?.as_array()?;
    let mut kept = Vec::new();
    let mut bytes = 2; // JSON brackets.
    for item in raw {
        if kept.len() == MAX_CAUSES {
            break;
        }
        let Ok(parsed) = Cause::deserialize(item) else {
            continue;
        };
        // The shared reader ignores malformed optional members. Reject those
        // entries rather than relaying them as though they passed validation.
        if parsed.check().is_err()
            || item.get("module").is_some_and(|v| !v.is_string())
            || item.get("started").is_some_and(|v| !v.is_string())
            || item.get("values").is_some_and(|v| !v.is_object())
        {
            continue;
        }
        bytes += serde_json::to_vec(item).ok()?.len() + usize::from(!kept.is_empty());
        if bytes > MAX_ENCODED_CAUSE_BYTES {
            break;
        }
        // Preserve the owner's fields and order without adding a local cause.
        kept.push(item.clone());
    }
    (!kept.is_empty()).then_some(Value::Array(kept))
}

pub(super) fn spend_check_unavailable(caller: &Caller, causes: Option<&Value>) -> Refusal {
    with_causes(
        Refusal::new(
            RefusalCode::SpendCheckUnavailable,
            "Routing could not check the spending limit. Retry the same account request.",
        ),
        caller,
        causes,
    )
}

pub(super) fn with_causes(
    mut refusal: Refusal,
    caller: &Caller,
    causes: Option<&Value>,
) -> Refusal {
    if refusal.code == RefusalCode::SpendCheckUnavailable && caller.reads_causes {
        if let Some(causes) = causes {
            refusal.detail.insert("causes".into(), causes.clone());
        }
    }
    refusal
}
