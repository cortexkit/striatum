//! Reads markers that identify holds and paid credit in stored allocator replies.
//! Carries spending outcomes out of the account writer so routing can settle holds.

use cortexkit_role_routing::account::BudgetHold;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::hold_in;

/// What an observation or a release says about the spending of an admission that
/// ends with it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum End {
    /// A run used it, and the run's runner looks after the hold that the stored
    /// answer names. The runner doesn't know any other hold from routing.
    Used { named: Option<BudgetHold> },
    /// No run ever used it. `placed` is the hold that it placed itself and
    /// nobody else needs, for a routing that was started since and remembers
    /// none. `named` is the hold in its stored answer, whoever placed it.
    Unused {
        placed: Option<BudgetHold>,
        named: Option<BudgetHold>,
    },
    /// The runner returns an unused linked grant's hold before releasing its admission.
    RunnerReleased,
    /// There is no such admission. Its request may still wait for a verdict.
    Unknown,
}

const END: &str = "spending_end";

impl End {
    pub(super) fn named(&self) -> Option<&BudgetHold> {
        match self {
            Self::Used { named } | Self::Unused { named, .. } => named.as_ref(),
            Self::Unknown | Self::RunnerReleased => None,
        }
    }

    /// The writer's answer is the only way out of its command. The mark is taken
    /// off again before anybody else reads the answer.
    pub(crate) fn mark(self, result: &mut Value) {
        result[END] = json!(self);
    }

    pub(crate) fn take(result: &mut Value) -> Option<Self> {
        let mark = result.as_object_mut()?.remove(END)?;
        serde_json::from_value(mark).ok()
    }
}

/// The hold that an admission's stored answer names.
pub(crate) fn stored_hold(reply_json: &str) -> serde_json::Result<Option<BudgetHold>> {
    hold_in(&stored_reply(reply_json)?)
}

pub(crate) fn same_hold(left: &BudgetHold, right: &BudgetHold) -> bool {
    left.hold_id == right.hold_id && left.owner() == right.owner()
}

/// Beside `budget_hold` in the stored answer of a renewal or reassignment that
/// placed the hold itself. The answers on the wire don't carry it.
pub(crate) const PLACED_HOLD: &str = "budget_hold_placed";

/// `true` in the stored and the sent answer of a choice that is paid on top of a
/// plan, and absent otherwise.
pub(crate) const PAID_CREDITS: &str = "paid_credits";

/// The hold that a stored answer marked with [`PAID_CREDITS`] names, or `None`
/// for an answer without the mark. A marked one without a hold can come from a
/// tracker that was silent, not only from one without a limit.
pub(crate) fn marked_extra(reply_json: &str) -> Option<Option<BudgetHold>> {
    // Hardly any answer has the mark, and parsing them all would cost more.
    if !reply_json.contains(PAID_CREDITS) {
        return None;
    }
    let reply: Value = serde_json::from_str(reply_json).ok()?;
    (reply[PAID_CREDITS] == true).then_some(hold_in(&reply).ok()?)
}

/// The hold that an admission placed itself, from its stored answer. `None` for
/// a renewal or reassignment that shares the hold of its run: its end must not
/// release money that the run may still need.
pub(crate) fn placed_hold(request_mode: &str, reply_json: &str) -> Option<BudgetHold> {
    // An unreadable hold can only expire at its owner. Never guess where to
    // send a release based on a partial record.
    let reply = stored_reply(reply_json).ok()?;
    // A new admission has no run that it could share a hold with.
    (request_mode == "admit" || reply[PLACED_HOLD] == true)
        .then(|| hold_in(&reply).ok().flatten())
        .flatten()
}

/// A renewal or reassignment can name a hold placed under another admission.
pub(crate) fn saved_hold(
    request_mode: &str,
    reply_json: &str,
) -> serde_json::Result<Option<(BudgetHold, bool)>> {
    let reply = stored_reply(reply_json)?;
    let shared = matches!(request_mode, "renew" | "reassign") && reply[PLACED_HOLD] != true;
    Ok(hold_in(&reply)?.map(|hold| (hold, shared)))
}

fn stored_reply(reply_json: &str) -> serde_json::Result<Value> {
    // Most answers name no hold, and parsing them all would cost more.
    if !reply_json.contains("budget_hold") {
        return Ok(Value::Null);
    }
    serde_json::from_str(reply_json)
}
