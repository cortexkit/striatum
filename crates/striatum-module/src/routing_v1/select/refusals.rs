//! Refusals `route.select` builds for pins, account limits and missing routes.

use super::*;

/// Select exposes account limits as route refusals; account admission's private
/// codes and diagnostic messages are not a retry protocol for select callers.
pub(super) fn account_limit_refusal(pin: Option<&str>, reset: Option<i64>) -> Refusal {
    let reset = reset.and_then(|reset| u64::try_from(reset).ok());
    let mut refusal = match pin {
        Some(pin) => Refusal::pin_unavailable(pin, PinUnavailableReason::QuotaExhausted, reset),
        None => Refusal::no_route(NoRouteReason::parse("accounts_blocked"), reset),
    };
    refusal.message = "Every account that can serve this route has reached its limit. \
        The detail gives the time an account frees up, when routing knows it."
        .into();
    refusal
}

pub(super) fn quota_account_limit_refusal(
    pin: Option<&str>,
    reset: Option<i64>,
    now: u64,
) -> Refusal {
    let real_reset = reset.and_then(|reset| u64::try_from(reset).ok());
    let retry = super::super::quota_retry_hint(real_reset, now);
    let mut refusal = account_limit_refusal(pin, retry.map(|retry| retry as i64));
    if retry != real_reset {
        refusal.message = "Every account that can serve this route has reached its limit. \
            The detail gives the next time to check for account headroom, when routing knows it."
            .into();
    }
    refusal
}

pub(super) fn account_block_pin_reason(block: &AccountBlock) -> PinUnavailableReason {
    if block.out_of_quota() {
        return PinUnavailableReason::QuotaExhausted;
    }
    // A known recovery time does not make a billing refusal quota-caused.
    // Preserve the credential reason instead of overwriting it with quota_exhausted.
    match block.credential_code.as_deref() {
        Some(code) if crate::credential_fences::is_billing_code(code) => {
            PinUnavailableReason::CredentialBillingExhausted
        }
        Some(_) => PinUnavailableReason::CredentialUnentitled,
        None => PinUnavailableReason::Backoff,
    }
}

/// The reason that a request naming the blocked model is told.
#[cfg(test)]
pub(in crate::routing_v1) fn blocked_pin_reason_for_test(block: &AccountBlock) -> String {
    account_block_pin_reason(block).as_str().to_owned()
}

pub(super) fn pool_select_refusal(
    refusal: key_pool::PoolRefusal,
    pin: Option<&str>,
    now: u64,
) -> Refusal {
    if refusal.code == striatum_core::key_pool::EXPLICIT_PROVIDER_POOL_EXHAUSTED {
        let reset = refusal
            .detail
            .as_ref()
            .and_then(|detail| detail["earliestResetAtMs"].as_i64());
        let window = refusal
            .detail
            .as_ref()
            .and_then(|detail| account_selection::limit_window::key_pool_window(detail, reset));
        account_selection::limit_window::attach(
            quota_account_limit_refusal(pin, reset, now),
            window,
        )
    } else {
        provider_refusal(&refusal.code, refusal.message)
    }
}

/// The pin's refusal reason, and when a timed cause ends. A cooldown, a
/// failure backoff and exhausted quota are timed when the route's state
/// names a future deadline for them.
pub(super) fn pin_reason(
    code: &str,
    snapshot: &ModelRouteStateSnapshot,
    route_key: &str,
    capacity_key: &str,
    now: f64,
) -> (PinUnavailableReason, Option<u64>) {
    let states = [
        snapshot.by_route.get(route_key),
        snapshot.by_capacity.get(capacity_key),
    ];
    let deadline = |pick: fn(&striatum_core::RouteRuntimeState) -> Option<f64>| {
        states
            .iter()
            .flatten()
            .filter_map(|state| pick(state))
            .filter(|until| *until > now)
            .max_by(f64::total_cmp)
            .map(|until| until as u64)
    };
    match code {
        "invalid_model_pin" => (PinUnavailableReason::Invalid, None),
        striatum_core::REASON_DEPRECATED_UPSTREAM => {
            (PinUnavailableReason::DeprecatedUpstream, None)
        }
        "decommissioned" => (PinUnavailableReason::parse("decommissioned"), None),
        "unknown_model_provider" => (PinUnavailableReason::UnknownProvider, None),
        "unknown_model" => (PinUnavailableReason::UnknownModel, None),
        "invalid_model_variant" => (PinUnavailableReason::InvalidVariant, None),
        "excluded" | "caller_excluded" | "excluded_by_caller" => {
            (PinUnavailableReason::Excluded, None)
        }
        "credential_unentitled" => (PinUnavailableReason::CredentialUnentitled, None),
        "credential_billing_exhausted" => (PinUnavailableReason::CredentialBillingExhausted, None),
        reason if reason.starts_with("not_chat_model:") || reason.starts_with("not_chat_kind:") => {
            (PinUnavailableReason::parse(reason), None)
        }
        "cooldown_active" => (
            PinUnavailableReason::Cooldown,
            deadline(|state| state.cooldown_until),
        ),
        "backoff_active" => (
            PinUnavailableReason::Backoff,
            deadline(|state| state.failure_backoff_until),
        ),
        "quota_exhausted" | "account_pool_exhausted" => (
            PinUnavailableReason::QuotaExhausted,
            deadline(|state| state.quota_exhausted_until),
        ),
        _ => (PinUnavailableReason::NotAvailable, None),
    }
}

/// Why a pin could not be served, for `detail.pin_reason` on a fell-back
/// answer: a pin or price rejection's own reason, otherwise the refusal code
/// (for example, an account or key-pool refusal of the pinned route).
pub(super) fn refused_pin_reason(refusal: &Refusal) -> String {
    refusal
        .detail
        .get("reason")
        .and_then(Value::as_str)
        .filter(|reason| {
            refusal.code == RefusalCode::PinUnavailable || *reason == price_answer::UNKNOWN
        })
        .map_or_else(|| refusal.code.as_str().to_owned(), str::to_owned)
}

/// The `routing/v1` reason for a scorer failure that leaves a request without a route.
pub(super) fn no_route_reason(no_route: &NoRouteError) -> NoRouteReason {
    match no_route.reason {
        RouteFailureReason::ConcurrencyFull => NoRouteReason::ConcurrencyFull,
        RouteFailureReason::NoAvailableModel
            if no_route
                .rejected
                .iter()
                .any(|row| row.reason == price_answer::UNKNOWN) =>
        {
            NoRouteReason::parse(price_answer::UNKNOWN)
        }
        RouteFailureReason::NoAvailableModel => NoRouteReason::NoAvailableModel,
        RouteFailureReason::MissingRequiredCapability => NoRouteReason::MissingCapability,
        RouteFailureReason::ContextTooSmall => NoRouteReason::ContextTooSmall,
        RouteFailureReason::QuotaOrCooldownExhausted => NoRouteReason::QuotaOrCooldown,
        RouteFailureReason::NoAdequateRoute
        | RouteFailureReason::AllRoutesInadequate
        | RouteFailureReason::InvalidRequirements => NoRouteReason::AllInadequate,
    }
}

pub(super) fn is_quota_blocker(reason: &str) -> bool {
    matches!(
        reason,
        "quota_exhausted" | "subscription_reserve" | "no_eligible_account"
    )
}

/// The scorer's failure as a v1 `no_route`. Retry timing is independent of the
/// reason: even a quality refusal can have an adequate route behind a timed block.
pub(super) fn no_route_refusal(no_route: &NoRouteError, now: f64) -> Refusal {
    let reason = no_route_reason(no_route);
    let mut reset = no_route
        .earliest_reset
        .filter(|reset| *reset > now)
        .map(|reset| reset as u64);
    if no_route.reason != RouteFailureReason::ConcurrencyFull
        && no_route.rejected.iter().any(|route| {
            Some(&route.route_key) == no_route.earliest_reset_route.as_ref()
                && is_quota_blocker(&route.reason)
        })
    {
        reset = super::super::quota_retry_hint(reset, now as u64);
    }
    let mut refusal = Refusal::no_route(reason, reset);
    let mut diagnostic = no_route.clone();
    diagnostic.earliest_reset = no_route.earliest_reset.filter(|reset| *reset > now);
    refusal.message = format!("{}: {}", refusal.message, diagnostic.refusal_message());
    refusal
        .detail
        .insert("rejected".into(), json!(no_route.rejected));
    refusal
        .detail
        .insert("blockingCauses".into(), json!(no_route.blocking_causes()));
    if no_route.reason == RouteFailureReason::NoAdequateRoute {
        refusal.detail.insert(
            "adequacyFloor".into(),
            json!(striatum_core::routing_config::ADEQUACY_FLOOR),
        );
        refusal
            .detail
            .insert("bestRejected".into(), json!(no_route.best_rejected));
    }
    refusal
}

/// One sentence of at most [`EXPLANATION_MAX_CHARS`] characters.
pub(super) fn clamp_sentence(sentence: String) -> String {
    if sentence.chars().count() <= EXPLANATION_MAX_CHARS {
        return sentence;
    }
    let mut clamped: String = sentence.chars().take(EXPLANATION_MAX_CHARS - 1).collect();
    clamped.push('.');
    clamped
}
