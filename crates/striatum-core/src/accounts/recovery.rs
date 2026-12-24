//! When an account that can't serve a request now is worth asking for again.

use super::decision::{ApplicableWindow, ExclusionReason};
use super::types::{
    model_matches_scope, AccountView, AllocatorPolicy, EpochMs, Fence, QuotaReading, ScopedList,
};

/// The latest reset of the windows and blocks that exclude `view`, which can
/// have passed already. A window that excludes nothing doesn't count: its
/// earlier reset would call the caller back for nothing. `None` when a reason
/// names no reset, because nothing promises a recovery then.
pub fn account_reset_at<'a>(
    exclusions: &[ExclusionReason],
    view: &AccountView,
    fences: impl IntoIterator<Item = &'a Fence> + Clone,
    model: &str,
) -> Option<EpochMs> {
    let mut latest = None;
    for reason in exclusions {
        let resets: Vec<Option<EpochMs>> = match reason {
            ExclusionReason::BelowReserve { windows } => windows
                .iter()
                .map(|window| window_reset(view.quota.as_ref()?, *window, model))
                .collect(),
            ExclusionReason::BelowBrocaFloor { window, .. } => {
                vec![window_reset(view.quota.as_ref()?, (*window).into(), model)]
            }
            ExclusionReason::ScopeExhausted { .. } => vec![window_reset(
                view.quota.as_ref()?,
                ApplicableWindow::FamilyScope,
                model,
            )],
            ExclusionReason::ConfirmedFence { pool } => {
                let resets: Vec<_> = fences
                    .clone()
                    .into_iter()
                    .filter(|fence| fence.account_id == view.account_id && fence.pool == *pool)
                    .map(|fence| fence.reset.at_ms())
                    .collect();
                if resets.is_empty() {
                    return None;
                }
                resets
            }
            // Missing evidence and a sign-in that a person has to repair don't
            // promise a recovery time.
            _ => return None,
        };
        for reset in resets {
            latest = latest.max(Some(reset?));
        }
    }
    latest
}

fn window_reset(reading: &QuotaReading, window: ApplicableWindow, model: &str) -> Option<EpochMs> {
    use super::types::GeneralWindow;
    let general = match window {
        ApplicableWindow::FiveHour => GeneralWindow::FiveHour,
        ApplicableWindow::SevenDay => GeneralWindow::SevenDay,
        ApplicableWindow::Reported(minutes) => GeneralWindow::Reported(minutes),
        ApplicableWindow::FamilyScope => {
            let ScopedList::Listed(windows) = &reading.scoped else {
                return None;
            };
            return windows
                .iter()
                .filter(|window| {
                    model_matches_scope(model, &window.scope_id) && window.used_percent >= 100.0
                })
                .map(|window| window.resets_at.at_ms())
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .max();
        }
    };
    reading.window(general)?.resets_at.at_ms()
}

/// When to ask again for an account with this reset. Once the reset has
/// passed, only a newer reading or the end of another request's test is
/// missing, so the caller looks again shortly.
pub fn ask_again_at(reset: EpochMs, now: EpochMs, policy: &AllocatorPolicy) -> EpochMs {
    if reset > now {
        reset
    } else {
        now.saturating_add(policy.quota_unknown_retry_s as EpochMs * 1_000)
    }
}
