//! Account refusals describe what the allocator could not offer, not whether a run started.

use cortexkit_causes::{
    Cause, Causes, StaticCauseDefinition as Definition, StaticValueSpec, Value, ValueType,
    MAX_SAFE_INTEGER,
};
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal};
use serde_json::Value as Json;

use super::{attach_to_detail, attach_to_fields, local_cause, merge, selection};

const PROVIDER: StaticValueSpec = StaticValueSpec::thing("provider", "provider").optional();
const MODEL: StaticValueSpec = StaticValueSpec::thing("model", "model").optional();
const DELAY: StaticValueSpec = StaticValueSpec::new("delay", ValueType::Duration).optional();

pub(crate) const DEFINITIONS: &[Definition] = &[
    LOGIN_NEEDED,
    CALLER_NOT_ALLOWED,
    QUOTA_UNKNOWN,
    ACCOUNT_PAUSED,
    CREDIT_EXHAUSTED,
    MODEL_NOT_IN_PLAN,
    ACCOUNT_LISTS_DIFFER,
    CURRENT_SPEED_UNAVAILABLE,
    REQUESTED_SPEED_UNAVAILABLE,
    ACCOUNT_CHECK_PENDING,
    ACCOUNT_UNAVAILABLE,
    ADMISSION_CONFLICT,
    ACCOUNT_CHOICE_CHANGED,
];

pub(crate) const LOGIN_NEEDED: Definition = Definition::new(
    "login_needed",
    "sign_in",
    "No usable sign-in or key is available. Add one for this service.",
)
.with_values(&[PROVIDER]);
pub(crate) const CALLER_NOT_ALLOWED: Definition = Definition::new(
    "caller_not_allowed",
    "permission",
    "The calling program may not request this account operation. Signing in again will not fix it.",
)
.with_values(&[StaticValueSpec::thing("module", "module").optional()]);
const QUOTA_UNKNOWN: Definition = Definition::new(
    "quota_unknown",
    "connection",
    "The remaining allowance could not be established. Check Usage Limits.",
)
.with_values(&[PROVIDER]);
pub(crate) const ACCOUNT_PAUSED: Definition = Definition::new(
    "account_paused",
    "wait",
    "This account is temporarily paused. The caller can ask again later.",
)
.with_values(&[PROVIDER, DELAY]);
pub(crate) const CREDIT_EXHAUSTED: Definition = Definition::new(
    "credit_exhausted",
    "limit",
    "The key has no usable credit. Check billing with the provider.",
)
.with_values(&[PROVIDER]);
pub(crate) const MODEL_NOT_IN_PLAN: Definition = Definition::new(
    "model_not_in_plan",
    "provider",
    "This login cannot use that model. Check access or select another model.",
)
.with_values(&[MODEL, PROVIDER]);
const ACCOUNT_LISTS_DIFFER: Definition = Definition::new(
    "account_lists_differ",
    "settings",
    "The runner and routing have no eligible login in common. Check the allowed accounts.",
)
.with_values(&[PROVIDER]);
const CURRENT_SPEED_UNAVAILABLE: Definition = Definition::new(
    "current_speed_unavailable",
    "limit",
    "No account can continue at the speed this run requires.",
)
.with_values(&[MODEL]);
const REQUESTED_SPEED_UNAVAILABLE: Definition = Definition::new(
    "requested_speed_unavailable",
    "input",
    "No eligible account offers this speed. Choose another speed.",
)
.with_values(&[MODEL]);
pub(crate) const ACCOUNT_CHECK_PENDING: Definition = Definition::new(
    "account_check_pending",
    "wait",
    "Routing cannot finish the account check yet.",
)
.with_values(&[DELAY]);
pub(crate) const ACCOUNT_UNAVAILABLE: Definition = Definition::new(
    "account_unavailable",
    "other",
    "No eligible account can handle this request as submitted.",
)
.with_values(&[PROVIDER]);
pub(crate) const ADMISSION_CONFLICT: Definition = Definition::new(
    "admission_conflict",
    "defect",
    "The caller reused an account request identifier for different work.",
);
const ACCOUNT_CHOICE_CHANGED: Definition = Definition::new(
    "account_choice_changed", "wait", "The conversation's account changed while the caller was asking. The caller needs a fresh choice.",
);

pub(crate) fn unservable(reason: &AccountUnservableReason) -> Option<Cause> {
    let definition = match reason {
        AccountUnservableReason::CandidatesDisjoint => &ACCOUNT_LISTS_DIFFER,
        AccountUnservableReason::BoundTierUnavailable => &CURRENT_SPEED_UNAVAILABLE,
        AccountUnservableReason::RequestedTierUnavailable => &REQUESTED_SPEED_UNAVAILABLE,
        AccountUnservableReason::NoEligibleAccount => &ACCOUNT_UNAVAILABLE,
        _ => return None,
    };
    local_cause(definition, [])
}

pub(crate) fn wait(definition: &Definition, ms: Option<u64>) -> Option<Cause> {
    local_cause(
        definition,
        ms.filter(|ms| *ms <= MAX_SAFE_INTEGER)
            .map(|ms| ("delay", Value::duration(ms))),
    )
}

pub(crate) fn attach(mut refusal: Refusal, cause: Option<Cause>) -> Refusal {
    attach_to_fields(&mut refusal.detail, merge(cause, None).as_ref());
    refusal
}

pub(crate) fn detail(detail: Json, entries: impl IntoIterator<Item = Cause>) -> Json {
    attach_to_detail(Some(detail), merge(entries, None).as_ref()).unwrap()
}

fn is_local(cause: &Cause) -> bool {
    cause
        .module
        .as_deref()
        .is_none_or(|module| module == crate::DEFAULT_MODULE_ID)
}

pub(crate) fn valid_entries(detail: &Json) -> impl Iterator<Item = Cause> + '_ {
    detail
        .get("causes")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let cause: Cause = serde_json::from_value(entry.clone()).ok()?;
            cause.check().ok()?;
            if is_local(&cause) {
                if cause.started.is_some() {
                    return None;
                }
                super::registered_list().allows(&cause).ok()?;
            }
            Some(cause)
        })
}

pub(crate) fn allocator(
    code: &str,
    detail: Option<&Json>,
    deadline: Option<u64>,
    now: u64,
) -> Option<Causes> {
    // The allocator's codes precede the public adapter, which folds distinct
    // decisions into one refusal. The allocator may have supplied a finer cause.
    let supplied: Vec<_> = detail.into_iter().flat_map(valid_entries).collect();
    let local = if supplied.iter().any(is_local) {
        None
    } else {
        match code {
            "account_selection_unsupported" => local_cause(&LOGIN_NEEDED, []),
            "auth_required" if detail.is_none_or(|d| d.get("cause").is_none()) => {
                local_cause(&LOGIN_NEEDED, [])
            }
            "account_not_authorized" => local_cause(&CALLER_NOT_ALLOWED, []),
            "account_quota_unknown" => local_cause(&QUOTA_UNKNOWN, []),
            "account_pool_reserve_limited" => local_cause(&selection::QUOTA_RESERVED, []),
            "account_hold" => wait(&ACCOUNT_PAUSED, deadline.and_then(|at| at.checked_sub(now))),
            "concurrency_full"
                if detail.is_some_and(|d| d["waiting_for"] == crate::saved_resets::WAITING_FOR) =>
            {
                local_cause(&selection::RESET_IN_PROGRESS, [])
            }
            "concurrency_full" => {
                selection::timed(&selection::CONCURRENT_LIMIT, None, deadline, now)
            }
            "account_selection_unavailable" => detail.and_then(|d| {
                let retry = d["retry_after_ms"]
                    .as_u64()
                    .or_else(|| d["retry_after_s"].as_u64()?.checked_mul(1000))?;
                wait(&ACCOUNT_CHECK_PENDING, Some(retry))
            }),
            "no_eligible_account" => local_cause(&ACCOUNT_UNAVAILABLE, []),
            "admission_conflict" => local_cause(&ADMISSION_CONFLICT, []),
            "pin_generation_conflict" => local_cause(&ACCOUNT_CHOICE_CHANGED, []),
            "account_unservable" => detail.and_then(|d| {
                let reason = serde_json::from_value(d.get("reason")?.clone()).ok()?;
                unservable(&reason)
            }),
            _ => None,
        }
    };
    let (own, relayed): (Vec<_>, Vec<_>) = supplied.into_iter().partition(is_local);
    merge(local.into_iter().chain(own).chain(relayed), None)
}
