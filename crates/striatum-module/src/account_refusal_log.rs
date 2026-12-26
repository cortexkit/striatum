//! Bounded, metadata-only diagnostics for refused account operations.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Value};

const INTERVAL_MS: i64 = 60_000;
const MAX_KEYS: usize = 4096;

#[derive(Debug, Clone, Default)]
pub(crate) struct LogLimiter {
    entries: BTreeMap<(String, String), (i64, u64)>,
}

impl LogLimiter {
    pub(crate) fn admit(&mut self, actor: &str, reason: &str, now: i64) -> Option<u64> {
        let key = (actor.to_owned(), reason.to_owned());
        if let Some((last, suppressed)) = self.entries.get_mut(&key) {
            // A last time ahead of this one was taken before the clock was set
            // back. Counting it as recent would keep the log quiet until the
            // clock has caught up with it.
            if (0..INTERVAL_MS).contains(&now.saturating_sub(*last)) {
                *suppressed = suppressed.saturating_add(1);
                return None;
            }
            let count = std::mem::take(suppressed);
            *last = now;
            return Some(count);
        }
        if self.entries.len() >= MAX_KEYS {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (at, _))| at)
                .map(|(key, _)| key.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(key, (now, 0));
        Some(0)
    }
}

#[derive(Default)]
struct Trace {
    reason: &'static str,
    exclusions: Option<String>,
    eligible_accounts_not_offered: Option<Value>,
    unservable_candidates: Option<cortexkit_role_routing::errors::AccountUnservableDetail>,
    pinned_ineligibility: Option<Value>,
}

thread_local! {
    // Account handlers are synchronous, including when dispatched by the
    // blocking-worker bridge. The trace never spans an async suspension.
    static TRACE: RefCell<Option<Trace>> = const { RefCell::new(None) };
}

struct TraceGuard(Option<Trace>);

impl Drop for TraceGuard {
    fn drop(&mut self) {
        TRACE.with(|trace| *trace.borrow_mut() = self.0.take());
    }
}

pub(crate) fn checking(reason: &'static str) {
    TRACE.with(|trace| {
        if let Some(trace) = trace.borrow_mut().as_mut() {
            trace.reason = reason;
        }
    });
}

pub(crate) fn because<T>(reason: &'static str, reply: T) -> T {
    checking(reason);
    reply
}

/// Run `call` and also return the last stage it recorded with `checking`.
/// The trace belongs to one thread, so work moved to another thread must hand
/// its stage back; otherwise the log names a check that had already passed.
pub(crate) fn with_last_stage<T>(call: impl FnOnce() -> T) -> (T, Option<&'static str>) {
    let _guard = TraceGuard(TRACE.with(|trace| trace.replace(Some(Trace::default()))));
    let result = call();
    let stage = TRACE.with(|trace| trace.borrow().as_ref().map_or("", |trace| trace.reason));
    (result, (!stage.is_empty()).then_some(stage))
}

pub(crate) fn pinned_ineligibility(diagnostic: Value) {
    TRACE.with(|trace| {
        if let Some(trace) = trace.borrow_mut().as_mut() {
            trace.pinned_ineligibility = Some(diagnostic);
        }
    });
}

fn exclusions(detail: &Value) -> String {
    detail["exclusions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            // The share kept for a person's own chats and routing's last percent
            // have the same reason code.
            let kept = entry["keep_free_percent"]
                .as_f64()
                .map(|percent| format!("(keep_free_percent={percent})"))
                .unwrap_or_default();
            Some(format!(
                "{}:{}{kept}",
                entry["account_id"].as_str()?,
                entry["reason"].as_str()?
            ))
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn all_offered_accounts_at_limit(params: &Value, detail: &Value) -> bool {
    let (Some(offered), Some(exclusions)) = (
        params["candidates"]["accounts"].as_array(),
        detail["exclusions"].as_array(),
    ) else {
        return false;
    };
    let mut limited = BTreeMap::new();
    for row in exclusions {
        if let Some(account) = row["account_id"].as_str() {
            let is_limit = matches!(
                row["reason"].as_str(),
                Some("below_reserve" | "below_broca_floor" | "scope_exhausted" | "confirmed_fence")
            );
            *limited.entry(account).or_insert(true) &= is_limit;
        }
    }
    !offered.is_empty()
        && offered.iter().all(|candidate| {
            candidate["account_id"]
                .as_str()
                .is_some_and(|id| limited.get(id) == Some(&true))
        })
}

pub(crate) fn allocator_refusal(detail: &Value) {
    let summary = exclusions(detail);
    let candidates = detail["exclusions"].as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|entry| entry["reason"] == "not_in_runner_candidates")
    });
    if candidates {
        checking("candidates_filter");
    }
    TRACE.with(|trace| {
        if let Some(trace) = trace.borrow_mut().as_mut() {
            if let Ok(diagnostic) = serde_json::from_value::<
                cortexkit_role_routing::errors::AccountUnservableDetail,
            >(detail.clone())
            {
                if diagnostic.reason
                    == cortexkit_role_routing::errors::AccountUnservableReason::CandidatesDisjoint
                {
                    trace.unservable_candidates = Some(diagnostic);
                }
            }
            trace.eligible_accounts_not_offered =
                detail.get("eligible_accounts_not_offered").cloned();
            if !summary.is_empty() {
                trace.exclusions = Some(summary);
            }
        }
    });
}

pub(crate) trait RefusalReply {
    fn refusal(&self) -> Option<(&str, Value)>;
}

impl RefusalReply for crate::account_selection::OpReply {
    fn refusal(&self) -> Option<(&str, Value)> {
        match self {
            Self::Error { code, detail, .. } => Some((code, detail.clone().unwrap_or(Value::Null))),
            Self::Result(_) => None,
        }
    }
}

impl RefusalReply for Result<Value, cortexkit_role_routing::errors::Refusal> {
    fn refusal(&self) -> Option<(&str, Value)> {
        self.as_ref()
            .err()
            .map(|refusal| (refusal.code.as_str(), Value::Object(refusal.detail.clone())))
    }
}

pub(crate) fn record<R: RefusalReply>(
    op: &str,
    principal: &str,
    params: &Value,
    call: impl FnOnce() -> R,
) -> R {
    record_if(op, principal, params, call, || true)
}

pub(crate) fn record_if<R: RefusalReply>(
    op: &str,
    principal: &str,
    params: &Value,
    call: impl FnOnce() -> R,
    should_log: impl FnOnce() -> bool,
) -> R {
    let previous = TRACE.with(|trace| {
        trace.replace(Some(Trace {
            reason: "account_context",
            ..Default::default()
        }))
    });
    let _guard = TraceGuard(previous);
    let reply = call();
    if matches!(op, "route.account_for" | "route.account_observe") && should_log() {
        if let Some((code, detail)) = reply.refusal() {
            allocator_refusal(&detail);
            TRACE.with(|trace| {
                let trace = trace.borrow();
                let trace = trace.as_ref().unwrap();
                // The last stage says where the call was refused. Where the
                // reply itself gives a more exact cause, name that instead.
                let cause = if op == "route.account_for"
                    && (detail.get("reason").and_then(Value::as_str) == Some("concurrency_full")
                        || code == "concurrency_full")
                {
                    "concurrency_full"
                } else if op == "route.account_for"
                    && code == "account_pool_exhausted"
                    && matches!(trace.reason, "allocator_filters" | "candidates_filter")
                    && all_offered_accounts_at_limit(params, &detail)
                {
                    "offered_accounts_at_limit"
                } else {
                    trace.reason
                };
                let reason = detail["field"]
                    .as_str()
                    .map(|field| format!("{cause}:{field}"));
                emit(
                    op,
                    principal,
                    params,
                    code,
                    reason.as_deref().unwrap_or(cause),
                    trace.exclusions.as_deref().unwrap_or(&exclusions(&detail)),
                );
            });
        }
    }
    reply
}

pub(crate) fn emit(
    op: &str,
    principal: &str,
    params: &Value,
    code: &str,
    reason: &str,
    exclusions: &str,
) {
    static LIMITER: OnceLock<Mutex<LogLimiter>> = OnceLock::new();
    let suppressed = LIMITER
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .admit(principal, reason, crate::now_ms() as i64);
    let Some(suppressed) = suppressed else { return };
    // Select metadata and credential ids (vault row names, not secrets); never
    // serialize request objects, error messages, headers or credential material.
    let mut fields = json!({
        "op":op, "principal":principal, "code":code, "reason":reason,
        "provider":params["provider"].as_str(), "model":params["model"].as_str(),
        "admission_id":params["admission_id"].as_str(), "mode":params["mode"].as_str(),
        "decision_id_present":params.get("decision_id").is_some(),
        "candidates_present":params.get("candidates").is_some(),
        "requested_account_present":params.get("requested_account").is_some(),
        "conversation_key_present":params.get("conversation_key").is_some(),
        "hold_wait_max_s":params["hold_wait_max_s"].as_u64(),
        "exclusions":exclusions, "suppressed":suppressed,
    });
    if let Some(accounts) = params["candidates"]["accounts"].as_array() {
        fields["offered_candidate_credential_ids"] = json!(accounts
            .iter()
            .filter_map(|account| account["credential_id"].as_str())
            .collect::<Vec<_>>());
    }
    TRACE.with(|trace| {
        if let Some(diagnostic) = trace
            .borrow()
            .as_ref()
            .and_then(|trace| trace.unservable_candidates.as_ref())
        {
            fields["offered_credential_ids"] = json!(diagnostic.offered_credential_ids);
            fields["eligible_credential_ids"] = json!(diagnostic.eligible_credential_ids);
            fields["offered_credential_count"] = json!(diagnostic.offered_credential_count);
            fields["eligible_credential_count"] = json!(diagnostic.eligible_credential_count);
        }
        if let Some(detail) = trace
            .borrow()
            .as_ref()
            .and_then(|trace| trace.eligible_accounts_not_offered.as_ref())
        {
            fields["eligible_accounts_not_offered"] = detail.clone();
        }
        if let Some(diagnostic) = trace
            .borrow()
            .as_ref()
            .and_then(|trace| trace.pinned_ineligibility.as_ref())
        {
            fields["pinned_ineligibility"] = diagnostic.clone();
            // The allocator's exclusion summary uses account IDs; the bound pin
            // diagnostic names the credential instead.
            fields["exclusions"] = json!("");
        }
    });
    crate::warn_operator(format!("routing refused an account call: {fields}"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offered_limit_reason_needs_quota_evidence_for_each_offered_account() {
        let mut params = json!({"candidates":{"accounts":[{"account_id":"limited"}]}});
        let detail = json!({"exclusions":[
            {"account_id":"limited", "reason":"confirmed_fence"},
            {"account_id":"other", "reason":"not_in_runner_candidates"}
        ]});
        assert!(all_offered_accounts_at_limit(&params, &detail));
        params["candidates"]["accounts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"account_id":"other"}));
        assert!(!all_offered_accounts_at_limit(&params, &detail));
    }

    #[test]
    fn the_kept_share_is_told_from_routings_reserve() {
        let detail = json!({"exclusions":[
            {"account_id":"kept", "reason":"below_reserve", "window":"seven_day",
                "keep_free_percent":15.0},
            {"account_id":"last-percent", "reason":"below_reserve", "window":"seven_day"}
        ]});
        assert_eq!(
            exclusions(&detail),
            "kept:below_reserve(keep_free_percent=15),last-percent:below_reserve"
        );
    }

    #[test]
    fn rate_limit_is_per_actor_and_reason_and_reports_suppression() {
        let mut limiter = LogLimiter::default();
        assert_eq!(limiter.admit("runner-a", "candidates_filter", 0), Some(0));
        assert_eq!(limiter.admit("runner-a", "candidates_filter", 1), None);
        assert_eq!(limiter.admit("runner-a", "candidates_filter", 2), None);
        assert_eq!(limiter.admit("runner-b", "candidates_filter", 2), Some(0));
        assert_eq!(limiter.admit("runner-a", "pin_mismatch", 2), Some(0));
        assert_eq!(
            limiter.admit("runner-a", "candidates_filter", 60_000),
            Some(2)
        );
    }

    #[test]
    fn a_clock_that_is_set_back_does_not_silence_a_refusal() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
        let mut limiter = LogLimiter::default();
        assert_eq!(limiter.admit("runner-a", "pin_mismatch", DAY_MS), Some(0));
        assert_eq!(limiter.admit("runner-a", "pin_mismatch", 1_000), Some(0));
        assert_eq!(limiter.admit("runner-a", "pin_mismatch", 1_001), None);
    }
}
