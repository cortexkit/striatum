//! Facts that explain a health concern but do not change a routing decision.

use cortexkit_causes::{Cause, Causes, StaticCauseDefinition as Definition, MAX_CAUSES};
use subc_protocol::session::HEALTH_CAUSES_MAX_BYTES;

pub(crate) const LOGINS_UNREADABLE: Definition = Definition::new(
    "logins_unreadable",
    "defect",
    "Routing skipped unreadable entries and can still use the others.",
);
pub(crate) const LOGIN_CHECK_FAILED: Definition = Definition::new(
    "login_check_failed",
    "defect",
    "An internal error prevents reading logins. Restart AI Model Routing.",
);
pub(crate) const USAGE_STALE: Definition = Definition::new(
    "usage_stale",
    "connection",
    "Usage Limits has supplied no new readings for over 15 minutes. Routing still runs.",
);
pub(crate) const USAGE_UNREACHABLE: Definition = Definition::new(
    "usage_unreachable",
    "connection",
    "The latest attempt to read Usage Limits failed. Routing retries.",
);
pub(crate) const USAGE_CHECK_FAILED: Definition = Definition::new(
    "usage_check_failed",
    "defect",
    "An internal error prevents reading limits. Restart AI Model Routing.",
);

pub(super) const DEFINITIONS: &[Definition] = &[
    LOGINS_UNREADABLE,
    LOGIN_CHECK_FAILED,
    USAGE_STALE,
    USAGE_UNREACHABLE,
    USAGE_CHECK_FAILED,
];

/// A reader may use causes instead of the summary. Give it the whole set or
/// let it fall back to that sentence, rather than hiding an unexplained fault.
pub(crate) fn complete(ordered: impl IntoIterator<Item = Option<Cause>>) -> Option<Causes> {
    let mut entries = Vec::new();
    for entry in ordered {
        let entry = entry?;
        if entries.iter().any(|first| super::same_fact(first, &entry)) {
            continue;
        }
        if entries.len() == MAX_CAUSES {
            return None;
        }
        entries.push(entry);
    }
    let causes = Causes::new(entries).ok()?;
    (serde_json::to_vec(&causes).ok()?.len() <= HEALTH_CAUSES_MAX_BYTES).then_some(causes)
}
