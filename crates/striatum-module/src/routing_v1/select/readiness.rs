//! What a failed choice answers while routing still misses what it chooses from.

use super::*;

/// The answer for a choice that found nothing, when routing hasn't read the
/// logins or the runners yet. Such a refusal without a time is final for the
/// caller, who would give up work that can run a moment later. `None` when the
/// refusal stands: it names a time, it doesn't depend on logins and runners, or
/// routing has read everything.
pub(in crate::routing_v1) fn not_ready_instead(
    refusal: &Refusal,
    deps: &Deps<'_>,
) -> Option<Refusal> {
    let depends_on_inputs = match refusal.code {
        RefusalCode::NoRoute => true,
        RefusalCode::PinUnavailable => {
            refusal.detail.get("reason").and_then(Value::as_str)
                == Some(PinUnavailableReason::NotAvailable.as_str())
        }
        _ => false,
    };
    if !depends_on_inputs || refusal.wait_until_ms().is_some() {
        return None;
    }
    not_ready(deps)
}

/// The answer while routing misses what every choice needs.
pub(in crate::routing_v1) fn not_ready(deps: &Deps<'_>) -> Option<Refusal> {
    let (message, retry_after_ms) = deps
        .broca_credentials
        .lock()
        .ok()?
        .unread_for_selection(now_ms())?;
    let mut refusal = provider_refusal("routing_not_ready", message);
    refusal.detail.insert("retryable".into(), json!(true));
    refusal
        .detail
        .insert("retry_after_ms".into(), json!(retry_after_ms));
    Some(refusal)
}
