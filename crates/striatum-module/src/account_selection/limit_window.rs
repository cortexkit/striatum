//! Display evidence for quota refusals. The allocator still owns retry timing.

use super::*;
use cortexkit_role_routing::errors::Refusal;

pub(super) fn runner_window(window: &str) -> Option<&'static str> {
    match window {
        "five_hour" => Some("five_hour"),
        "seven_day" => Some("seven_day"),
        "monthly" => Some("monthly"),
        "credit" => Some("credit"),
        _ => None,
    }
}

fn reading_window(minutes: u32, kind: Option<&str>, used: f64) -> Option<&'static str> {
    (used == 100.0)
        .then(|| window_name(minutes, kind))
        .flatten()
}

pub(super) fn window_name(minutes: u32, kind: Option<&str>) -> Option<&'static str> {
    match (minutes, kind) {
        (_, Some("monthly")) => Some("monthly"),
        (300, _) => Some("five_hour"),
        (10080, _) => Some("seven_day"),
        _ => None,
    }
}

pub(crate) type Evidence = (Option<i64>, Option<&'static str>);

/// A dated blocker wins over an undated one. Conflicting names with the same
/// reset do not identify a unique limit.
pub(crate) fn earliest(candidates: impl IntoIterator<Item = Evidence>) -> Option<&'static str> {
    earliest_evidence(candidates).and_then(|(_, window)| window)
}

pub(super) fn earliest_evidence(
    candidates: impl IntoIterator<Item = Evidence>,
) -> Option<Evidence> {
    candidates.into_iter().reduce(|left, right| {
        match (left.0.unwrap_or(i64::MAX)).cmp(&right.0.unwrap_or(i64::MAX)) {
            std::cmp::Ordering::Less => left,
            std::cmp::Ordering::Greater => right,
            std::cmp::Ordering::Equal if left.1 == right.1 => left,
            std::cmp::Ordering::Equal => (left.0, None),
        }
    })
}

pub(crate) fn attach(refusal: Refusal, window: Option<&str>) -> Refusal {
    let quota = matches!(
        (
            refusal.code.as_str(),
            refusal.detail.get("reason").and_then(Value::as_str)
        ),
        ("pin_unavailable", Some("quota_exhausted"))
            | ("no_route", Some("accounts_blocked" | "quota_or_cooldown"))
            | ("account_pool_exhausted", _)
    );
    match window.filter(|_| quota) {
        Some(window) => refusal.with_limit_window(window),
        None => refusal,
    }
}

pub(super) fn detail_window(detail: &Value) -> Option<&'static str> {
    runner_window(detail.get("limit_window")?.as_str()?)
}

pub(super) fn origin_window(origin: &striatum_store::FenceRecheck) -> Option<&'static str> {
    let evidence: Value = serde_json::from_str(&origin.evidence).ok()?;
    match origin.kind.as_str() {
        "account" => detail_window(&evidence),
        "non_quota_route" => evidence
            .get(2)
            .and_then(Value::as_str)
            .and_then(runner_window),
        _ => None,
    }
}

pub(super) fn pool_reply(
    mut reply: OpReply,
    window: Option<&str>,
    provider: &str,
    now: i64,
) -> OpReply {
    if let (
        OpReply::Error {
            code,
            detail: Some(detail),
            ..
        },
        Some(window),
    ) = (&mut reply, window)
    {
        if code == "account_pool_exhausted" {
            detail["limit_window"] = json!(window);
            // When another request is testing whether a login works again,
            // the limit can become known after the refusal is built. The
            // retry time says when to check again, not when the limit ends.
            use crate::causes::{accounts, selection};
            let cause = if window == "credit" {
                selection::for_provider(&accounts::CREDIT_EXHAUSTED, Some(provider))
            } else {
                selection::quota_exhausted(Some(provider), None, now.max(0) as u64)
            };
            *detail = accounts::detail(std::mem::take(detail), cause);
        }
    }
    reply
}

pub(crate) fn key_pool_window(detail: &Value, reset: Option<i64>) -> Option<&'static str> {
    earliest(detail["keys"].as_array()?.iter().filter_map(|key| {
        let at = key["resetAtMs"].as_i64();
        (at == reset).then(|| {
            let reason = key["reason"].as_str();
            let credit = matches!(
                reason,
                Some("billing_exhausted" | "credential_billing_exhausted")
            );
            (at, credit.then_some("credit"))
        })
    }))
}

pub(super) fn reading_evidence<'a>(
    reading: &'a QuotaReading,
    model: &str,
    now: i64,
    policy: &'a AllocatorPolicy,
) -> impl Iterator<Item = (ApplicableWindow, Evidence)> + 'a {
    let fresh = striatum_core::accounts::fresh_for_recovery(reading, now, policy);
    let general = reading
        .required_windows()
        .into_iter()
        .filter_map(move |key| {
            let window = reading.window(key)?;
            let name = reading_window(
                window.window_minutes,
                window.window_kind.as_deref(),
                window.used_percent,
            )?;
            let reset = display_reset(&window.resets_at, now)?;
            Some((key.into(), (reset, Some(name))))
        });
    let family = policy.family_for_model(model);
    let scoped = match &reading.scoped {
        ScopedList::Listed(scoped) => scoped.as_slice(),
        ScopedList::Missing => &[],
    };
    let scoped = scoped.iter().filter_map(move |window| {
        if policy.family_for_scope(window) != Some(family) {
            return None;
        }
        let name = reading_window(window.window_minutes, None, window.used_percent)?;
        let reset = display_reset(&window.resets_at, now)?;
        Some((ApplicableWindow::FamilyScope, (reset, Some(name))))
    });
    general.chain(scoped).filter(move |_| fresh)
}

fn display_reset(reset: &ResetTime, now: i64) -> Option<Option<i64>> {
    let at = reset.at_ms();
    at.is_none_or(|at| at > now).then_some(at)
}

pub(super) fn decision_window(
    decision: &Decision,
    roster: Option<&Roster>,
    fences: &[Fence],
    classes: Option<&ClassContext>,
    policy: &AllocatorPolicy,
    model: &str,
    now: i64,
    reset: Option<i64>,
) -> Option<&'static str> {
    use striatum_core::accounts::ExclusionReason;
    let roster = roster?;
    let family = policy.family_for_model(model);
    let mut candidates = Vec::new();
    for note in &decision.explanation.accounts {
        let Some(account) = roster
            .accounts
            .iter()
            .find(|a| a.account_id == note.account_id)
        else {
            continue;
        };
        let mut stored = Vec::new();
        for reason in &note.exclusions {
            let ExclusionReason::ConfirmedFence { pool } = reason else {
                continue;
            };
            for fence in fences.iter().filter(|fence| {
                fence.account_id == account.account_id
                    && fence.pool == *pool
                    && fence.applies_to(
                        model,
                        family,
                        request_pool(None, &account.routing_provider, model).as_deref(),
                        &policy.model_pools,
                    )
            }) {
                if let Some(window) = classes.and_then(|classes| {
                    classes.stored_fence_window(&account.routing_provider, fence)
                }) {
                    stored.push((fence.reset.at_ms().filter(|at| *at > now), Some(window)));
                }
            }
        }
        if !stored.is_empty() {
            candidates.extend(stored);
            continue;
        }
        if let Some(reading) = &account.quota {
            candidates.extend(reading_evidence(reading, model, now, policy).filter_map(
                |(key, evidence)| {
                    note.exclusions
                        .iter()
                        .any(|reason| match reason {
                            ExclusionReason::BelowReserve { windows } => windows.contains(&key),
                            ExclusionReason::BelowBrocaFloor { window, .. } => {
                                ApplicableWindow::from(*window) == key
                            }
                            ExclusionReason::ScopeExhausted { .. } => {
                                key == ApplicableWindow::FamilyScope
                            }
                            ExclusionReason::ConfirmedFence { .. } => true,
                            _ => false,
                        })
                        .then_some(evidence)
                },
            ));
        }
    }
    earliest(
        candidates
            .into_iter()
            .filter(|(at, _)| reset.is_none_or(|reset| *at == Some(reset))),
    )
}

impl ClassContext {
    pub(super) fn fenced_window(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        account: &str,
        until: i64,
        params: Option<&AccountForParams>,
    ) -> Option<&'static str> {
        let fact = self.fact_for(provider, model)?;
        earliest(self.class(fact, priced).rows.into_iter().filter_map(|row| {
            if self.account_id(row) != account
                || !params.is_none_or(|params| params.offers_pair(account, &row.id))
                // This login waits longer than the account's first one.
                || (params.is_none()
                    && self
                        .limited_until(provider, model, account, &row.id)
                        .is_some_and(|own| own > until))
            {
                return None;
            }
            Some((
                Some(until),
                self.held_window(provider, model, account, &row.id, until),
            ))
        }))
    }

    pub(super) fn stored_fence_window(
        &self,
        provider: &str,
        fence: &Fence,
    ) -> Option<&'static str> {
        earliest(
            self.indexed_origins(provider, &fence.account_id, "", "")
                .filter_map(|origin| {
                    if origin.kind != "account"
                        || origin.provider != provider
                        || origin.account_id.as_deref() != Some(&fence.account_id)
                        || origin.evidence_at != fence.observed_at_ms
                    {
                        return None;
                    }
                    let evidence: Value = serde_json::from_str(&origin.evidence).ok()?;
                    let stored: Fence = serde_json::from_value(evidence.clone()).ok()?;
                    (stored.pool == fence.pool && stored.reset == fence.reset)
                        .then(|| (fence.reset.at_ms(), detail_window(&evidence)))
                }),
        )
    }

    /// Only consider origins that actually set this account's retry time.
    /// A shared recheck time can cover several known provider resets.
    pub(super) fn held_window(
        &self,
        provider: &str,
        model: &str,
        account: &str,
        credential: &str,
        until: i64,
    ) -> Option<&'static str> {
        earliest(
            self.indexed_origins(provider, account, credential, model)
                .filter_map(|origin| {
                    if !self.origin_applies(origin, provider, account, credential, model)
                        || self.origin_due(origin, account, model)
                        || self.recheck_hint(origin, account, model) != until
                    {
                        return None;
                    }
                    let stored = origin_window(origin);
                    let reading = || {
                        if !origin.quota {
                            return None;
                        }
                        let fact = self.fact_for(provider, model)?;
                        let row = self
                            .credentials
                            .listed_credentials()
                            .iter()
                            .find(|row| row.id == credential)?;
                        let view = self.view(row, fact);
                        let policy = self.config.allocator_policy(provider);
                        earliest(
                            reading_evidence(view.quota.as_ref()?, model, self.now_ms, &policy)
                                .map(|(_, evidence)| evidence)
                                .filter(|(at, _)| {
                                    origin.reset_check_at.is_none_or(|reset| *at == Some(reset))
                                }),
                        )
                    };
                    let credit = || match origin.kind.as_str() {
                        "credential"
                            if self.method(credential) == "apikey"
                                && self.refusals.iter().any(|refusal| {
                                    refusal.provider_id == provider
                                        && refusal.credential_id == credential
                                        && crate::credential_fences::is_billing_code(&refusal.code)
                                }) =>
                        {
                            Some("credit")
                        }
                        _ => None,
                    };
                    Some((
                        origin.reset_check_at,
                        stored.or_else(reading).or_else(credit),
                    ))
                }),
        )
    }
}
