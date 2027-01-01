//! What a failed choice answers while routing still misses what it chooses from.

use super::*;

pub(super) async fn await_billing(deps: &Deps<'_>) -> Result<(), Refusal> {
    use crate::broca_credentials::BillingReadiness;
    let billing =
        crate::broca_credentials::billing_readiness(deps.broca_credentials, BILLING_WAIT).await;
    if billing == BillingReadiness::Loaded {
        return Ok(());
    }
    let mut refusal = ask_again((
        "routing pricing is awaiting its first billing-plane load; retry shortly",
        1000,
    ));
    if billing == BillingReadiness::Pending {
        use crate::causes::{self, common};
        causes::attach_to_fields(
            &mut refusal.detail,
            common::single(&common::PRICES_PENDING).as_ref(),
        );
    }
    Err(refusal)
}

/// The answer for a choice that found nothing, when routing hasn't read the
/// logins or the runners yet. Such a refusal without a time is final for the
/// caller, who would give up work that can run a moment later. `None` when the
/// refusal stands: it names a time, it doesn't depend on logins and runners, or
/// routing has read everything.
pub(in crate::routing_v1) fn not_ready_instead(
    refusal: &Refusal,
    deps: &Deps<'_>,
) -> Option<Refusal> {
    if depends_on_lists(refusal) {
        not_ready(deps)
    } else {
        None
    }
}

/// The same for a media choice, which depends on the vault's media keys alone.
pub(in crate::routing_v1) fn media_not_ready_instead(
    refusal: &Refusal,
    deps: &Deps<'_>,
) -> Option<Refusal> {
    if !depends_on_lists(refusal) {
        return None;
    }
    let credentials = deps.broca_credentials.lock().ok()?;
    credentials.media_keys_unread(now_ms()).map(ask_again)
}

fn depends_on_lists(refusal: &Refusal) -> bool {
    let depends_on_inputs = match refusal.code {
        RefusalCode::NoRoute => true,
        RefusalCode::PinUnavailable => {
            refusal.detail.get("reason").and_then(Value::as_str)
                == Some(PinUnavailableReason::NotAvailable.as_str())
        }
        _ => false,
    };
    depends_on_inputs && refusal.wait_until_ms().is_none()
}

/// The answer while routing misses what every choice needs.
pub(in crate::routing_v1) fn not_ready(deps: &Deps<'_>) -> Option<Refusal> {
    let credentials = deps.broca_credentials.lock().ok()?;
    not_ready_in(&credentials, now_ms())
}

pub(super) fn not_ready_in(
    credentials: &crate::broca_credentials::BrocaCredentials,
    now: u64,
) -> Option<Refusal> {
    let (message, retry_after_ms, cause) =
        credentials.unread_for_selection(now).or_else(|| {
            credentials
                .catalog_import_coverage
                .awaits_any(credentials)
                .then_some((
                    "Routing is still loading the models of a provider that it can use since a moment ago. Ask again in a moment.",
                    1_000,
                    Some(&crate::causes::common::CATALOG_RELOADING),
                ))
        })?;
    let mut refusal = ask_again((message, retry_after_ms));
    crate::causes::attach_to_fields(
        &mut refusal.detail,
        cause.and_then(crate::causes::common::single).as_ref(),
    );
    Some(refusal)
}

fn ask_again((message, retry_after_ms): (&'static str, u64)) -> Refusal {
    let mut refusal = provider_refusal("routing_not_ready", message);
    refusal.detail.insert("retryable".into(), json!(true));
    refusal
        .detail
        .insert("retry_after_ms".into(), json!(retry_after_ms));
    refusal
}
