use cortexkit_causes::{Cause, StaticCauseDefinition, StaticValueSpec, ValueType};
use cortexkit_role_budget::{RefuseReason, SpendLimitReached};

use super::{exact_time, local_cause};

const UNTIL: StaticValueSpec = StaticValueSpec::new("until", ValueType::Time).optional();

const APPROVAL_PENDING: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_approval_pending",
    "wait",
    "This request needed permission to spend more. Check its status in Approvals.",
);
const CHECK_REFUSED: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_check_refused",
    "other",
    "The spending check refused the request for a reason this version cannot identify. Check the spending settings.",
);
const DECLINED: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_declined",
    "permission",
    "You didn't allow the cost of this request.",
);
const LIMIT: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_limit",
    "limit",
    "A spending limit stopped this request. Money on hold may become available before the next period.",
)
.with_values(&[UNTIL]);
const TOTALS_UNAVAILABLE: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_totals_unavailable",
    "connection",
    "Spending on other computers could not be checked. This does not mean the spending limit has been reached.",
);

pub(super) const DEFINITIONS: &[StaticCauseDefinition] = &[
    APPROVAL_PENDING,
    CHECK_REFUSED,
    DECLINED,
    LIMIT,
    TOTALS_UNAVAILABLE,
];

// Account readers accept extra fields when the spending terms change or a
// program needs an update. Only spend_limit_reached requires an opt-in.
pub(crate) const PLACEMENT_CHANGED: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_placement_changed",
    "input",
    "An earlier spending check does not cover this account or price. A new request needs its own check.",
);
pub(crate) const TRACKER_UPDATE: StaticCauseDefinition = StaticCauseDefinition::new(
    "spending_tracker_update_needed",
    "update",
    "The Spending Tracker needs an update before it can check this request.",
);
pub(crate) const RUNNER_UPDATE: StaticCauseDefinition = StaticCauseDefinition::new(
    "runner_update_needed",
    "update",
    "The program running the model needs an update before the spending check can continue.",
);
pub(super) const PLACEMENT_DEFINITIONS: &[StaticCauseDefinition] =
    &[PLACEMENT_CHANGED, TRACKER_UPDATE, RUNNER_UPDATE];

pub(crate) fn update_cause(code: &str) -> Option<Cause> {
    let update = [TRACKER_UPDATE, RUNNER_UPDATE]
        .into_iter()
        .find(|def| def.code == code)?;
    local_cause(&update, [])
}

pub(crate) fn for_limit(detail: &SpendLimitReached) -> Option<Cause> {
    if detail.card_id.is_some() {
        return local_cause(&APPROVAL_PENDING, []);
    }
    match &detail.limit.reason {
        Some(RefuseReason::TotalsUnsynced) => local_cause(&TOTALS_UNAVAILABLE, []),
        Some(RefuseReason::Declined) => local_cause(&DECLINED, []),
        None | Some(RefuseReason::LimitReached) => {
            // This is the period boundary, not a promise to resume. A hold
            // might end sooner, or a replay might outlive the period.
            let until = detail.limit.resets_at_ms;
            let value = (until > crate::now_ms())
                .then(|| exact_time(until))
                .flatten()
                .map(|value| (UNTIL.name, value));
            local_cause(&LIMIT, value)
        }
        Some(_) => local_cause(&CHECK_REFUSED, []),
    }
}
