//! `decide`: the pure account allocator. By default, a conversation stays on its
//! account while that account can serve it, and a new one goes to the account
//! with the most headroom. `docs/specs/model-routing.md` ("State") says what is
//! remembered between requests. It performs no I/O: the caller loads
//! [`AllocatorState`] inside its selection transaction and commits the result.

use std::collections::BTreeMap;

use super::decision::{
    AccountNote, Admission, AdmitReason, AffinityNote, AffinityOutcome, ApplicableWindow, Decision,
    ExclusionReason, ExclusionTier, Explanation, Hold, HoldBasis, ImportNote, InvalidationReason,
    Outcome, OverrideNote, PreviousPin, Refusal, RefusalCode, RequestedAccountIgnored,
    RequestedAccountNote, RosterNote,
};
use super::eligibility::{evaluate_quota, fable_freshly_exhausted, QuotaEval};
use super::evidence::{hold_until, retry_after_with_jitter};
use super::policy::{AccountRuns, AccountStrategy, AllocationContext, RECENT_WORK_MS};
use super::pools::{block_end, PoolKey};
use super::quota_now::{age_band, reset_over, StatedWindow};
use super::types::{
    AccountRef, AccountRequest, AccountView, AdmissionState, AllocatorPolicy, AllocatorState,
    ConversationAffinity, CredentialRecord, EpochMs, Fence, GeneralWindow, ModelFamily,
    OperatorOverride, QuotaReading, ResetTime,
};

fn previous_pin(affinity: &ConversationAffinity) -> PreviousPin {
    PreviousPin {
        pin_id: affinity.pin_id.clone(),
        account_id: affinity.account_id.clone(),
        credential_id: affinity.credential_id.clone(),
        pin_generation: affinity.pin_generation,
    }
}

fn normalize_provider(value: &str) -> String {
    value.trim().to_ascii_lowercase()
}

/// Decides which account serves this admission.
pub fn decide(request: &AccountRequest, state: &AllocatorState, now: EpochMs) -> Decision {
    decide_with_context(request, state, now, &AllocationContext::default())
}

pub fn decide_with_context(
    request: &AccountRequest,
    state: &AllocatorState,
    now: EpochMs,
    context: &AllocationContext,
) -> Decision {
    decide_internal(request, state, now, context, None)
}

/// A read-only probe of a single account for a new conversation. Returns
/// `None` if the account is ineligible even without the chat reserve, otherwise
/// reports whether the chat reserve would keep that account from serving.
pub fn probe_cold_account_kept_share(
    request: &AccountRequest,
    state: &AllocatorState,
    now: EpochMs,
    context: &AllocationContext,
    keep_free_percent: f64,
) -> Option<bool> {
    debug_assert!(state.affinity.is_none());
    debug_assert!(state.roster.as_ref().is_some_and(|r| r.accounts.len() == 1));
    let kept = std::cell::Cell::new(false);
    let decision = decide_internal(
        request,
        state,
        now,
        context,
        Some((keep_free_percent, &kept)),
    );
    matches!(decision.outcome, Outcome::Admit(_)).then(|| kept.get())
}

fn decide_internal(
    request: &AccountRequest,
    state: &AllocatorState,
    now: EpochMs,
    context: &AllocationContext,
    kept_share_probe: Option<(f64, &std::cell::Cell<bool>)>,
) -> Decision {
    let policy = &state.policy;
    let provider = normalize_provider(&request.provider);
    // Model names arrive in the catalog's spelling and are compared exactly.
    let model = request.model.clone();
    let affinity_model = request.affinity_model.clone();
    let family = policy.family_for_model(&model);
    let (request_bytes, request_bytes_estimated) = if request.initial_input_estimated {
        (policy.estimated_request_bytes.max(1), true)
    } else {
        (request.initial_input_bytes.max(1), false)
    };
    let roster_note = state.roster.as_ref().map(|roster| RosterNote {
        view_digest: roster.view_digest.clone(),
        fetched_at_ms: roster.fetched_at_ms,
        expired: now - roster.fetched_at_ms >= policy.roster_max_age_ms,
        account_ids: roster
            .accounts
            .iter()
            .map(|view| view.account_id.clone())
            .collect(),
    });
    let explanation = Explanation {
        fork_of: None,
        credential_fence_probe: None,
        credit_expiry: None,
        policy_version: policy.policy_version,
        provider: provider.clone(),
        model: model.clone(),
        affinity_model: affinity_model.clone(),
        family,
        direct_opus: family == ModelFamily::Opus && !request.via_safety_recovery,
        conversation_key_source: request.conversation_key_source,
        request_bytes,
        request_bytes_estimated,
        roster: roster_note,
        runner_view_digest: request.candidates.as_ref().map(|c| c.view_digest.clone()),
        runner_candidates: request.candidates.as_ref().map(|c| c.accounts.clone()),
        affinity: AffinityNote::None,
        previous_pin: state.affinity.as_ref().map(previous_pin),
        import: None,
        operator_override: None,
        requested_account: None,
        accounts: Vec::new(),
        free_again_at_ms: None,
    };
    let views: Vec<_> = state
        .roster
        .iter()
        .flat_map(|roster| roster.accounts.iter())
        .filter(|view| view.routing_provider == provider)
        .collect();
    if context.fork_parent.is_none()
        && !context.renewal
        && !context.renewal_without_run
        && state.roster.is_some()
        && views.is_empty()
    {
        return refuse(explanation, RefusalCode::AccountSelectionUnsupported, None);
    }
    Allocator {
        request,
        state,
        policy,
        context,
        credit_mode: false,
        reserve_credit_mode: false,
        kept_share_probe,
        now,
        model,
        affinity_model,
        family,
        request_bytes,
        views,
        explanation,
    }
    .run()
}

fn refuse(explanation: Explanation, code: RefusalCode, retry_after_s: Option<u64>) -> Decision {
    let retryable = matches!(
        code,
        RefusalCode::AccountSelectionUnavailable
            | RefusalCode::AccountQuotaUnknown
            | RefusalCode::AccountPoolReserveLimited
            | RefusalCode::AccountPoolExhausted
    );
    Decision {
        outcome: Outcome::Refuse(Refusal {
            code,
            retryable,
            retry_after_s,
        }),
        explanation,
    }
}

/// When to ask again while the roster is missing or too old. The vault is asked
/// for it all the time, so the next answer can make it usable. The module says
/// the same while it has no listing yet.
const ROSTER_RETRY_S: u64 = 3;

/// Hard-filter result for one account. Nothing else outweighs these filters.
struct Hard {
    reasons: Vec<ExclusionReason>,
    /// The record this admission binds, when one survives.
    credential_id: Option<String>,
    reaches: bool,
    runner_listed: bool,
}

/// One account's full cold evaluation.
struct ColdEval<'a> {
    view: &'a AccountView,
    hard: Hard,
    quota: Option<QuotaEval>,
    note: AccountNote,
    payable_credit: bool,
}

impl ColdEval<'_> {
    fn reasons(&self) -> impl Iterator<Item = &ExclusionReason> {
        self.note.exclusions.iter()
    }

    fn has_tier(&self, tier: ExclusionTier) -> bool {
        self.reasons().any(|reason| reason.tier() == tier)
    }

    fn eligible(&self) -> bool {
        !self.payable_credit
            && self.hard.reasons.is_empty()
            && self.quota.as_ref().is_some_and(QuotaEval::eligible)
    }

    /// The room that its unusable reading still allows for, when nothing says
    /// that the account is closed.
    fn last_resort(&self) -> Option<f64> {
        self.quota
            .as_ref()
            .filter(|_| !self.payable_credit && self.hard.reasons.is_empty())?
            .last_resort
    }

    fn eligible_below_preference(&self) -> bool {
        !self.payable_credit
            && self.hard.reasons.is_empty()
            && self
                .quota
                .as_ref()
                .is_some_and(QuotaEval::eligible_below_preference)
    }

    /// Cold placement can use this account, if only when no better one can.
    fn may_serve(&self) -> bool {
        self.eligible() || self.eligible_below_preference() || self.last_resort().is_some()
    }
}

/// One thing that blocks a conversation's next request on its account.
struct Blocker {
    reset: ResetTime,
    basis: HoldBasis,
    /// Why the conversation leaves when this blocker decides and cannot hold.
    leave: InvalidationReason,
}

enum AffinityVerdict {
    Retain { degraded: Vec<ExclusionReason> },
    Hold(Hold),
    Leave(InvalidationReason),
}

#[derive(Clone)]
struct Allocator<'a> {
    request: &'a AccountRequest,
    state: &'a AllocatorState,
    policy: &'a AllocatorPolicy,
    context: &'a AllocationContext,
    credit_mode: bool,
    /// Credit mode entered because routing's reserve holds back free quota on
    /// some account, not because every plan is exhausted. Only prepaid credits
    /// count then.
    reserve_credit_mode: bool,
    kept_share_probe: Option<(f64, &'a std::cell::Cell<bool>)>,
    now: EpochMs,
    model: String,
    affinity_model: String,
    family: ModelFamily,
    request_bytes: u64,
    views: Vec<&'a AccountView>,
    explanation: Explanation,
}

impl<'a> Allocator<'a> {
    // Precedence: hard filters always win; then the operator override; then
    // existing affinity; then a one-time import; then `requested_account`;
    // then scoring. Under a fixed order, a valid `requested_account` comes
    // before existing affinity. One that is ignored changes no placement.
    fn run(mut self) -> Decision {
        // Only accounts this request could use if they had free quota decide
        // whether paid credits are needed. An account the runner didn't
        // offer, whose credential is excluded for this principal, that is over
        // its spend budget, or whose credentials the concurrency cap removed
        // has no free quota to give this request, so it must not keep credits
        // switched off for an account that can serve it.
        let usable: Vec<&AccountView> = self
            .views
            .iter()
            .copied()
            .filter(|view| self.usable_apart_from_quota(view))
            .collect();
        let all_exhausted =
            !usable.is_empty() && usable.iter().all(|view| self.free_exhausted(view));
        // Routing's reserve stops new work a few points short of a plan's
        // limit, and a provider draws prepaid credits only once that limit is
        // reached, so an account the reserve holds back would never reach its
        // credits. When every account is exhausted or held by the reserve,
        // prepaid credits carry new work; metered overage still waits for real
        // exhaustion.
        let all_held = !all_exhausted
            && !usable.is_empty()
            && usable
                .iter()
                .all(|view| self.free_exhausted(view) || self.held_by_reserve(view));
        let credit_needed = self.policy.paid_credits
            && !self.context.plans_only
            && !self.context.project_nonpayable
            && (all_exhausted || all_held);
        // An account that is only paused gives its free quota back by itself.
        // Waiting for it costs nothing; credit would.
        let paused: Vec<&AccountView> = self
            .views
            .iter()
            .copied()
            .filter(|view| self.free_after_a_pause(view))
            .collect();
        self.credit_mode = credit_needed && paused.is_empty();
        // Credit could have served this request now, so tell its caller how
        // long the wait for the free account is.
        let credit_held_back = credit_needed
            && usable.iter().any(|view| {
                self.spendable_credit(&view.account_id)
                    .is_some_and(|credit| all_exhausted || credit.prepaid)
            });
        if credit_held_back {
            self.explanation.free_again_at_ms = paused
                .iter()
                .filter_map(|view| self.context.pauses.get(&view.account_id).copied())
                .filter(|at| *at > self.now)
                .min();
        }
        self.reserve_credit_mode = self.credit_mode && !all_exhausted;
        // A fork follows its parent's exact account, including onto paid
        // credits: the same credit rule that admits the parent's own requests
        // applies to its fork, so it is decided before the fork returns.
        if let Some(parent) = &self.context.fork_parent {
            return self.fork(parent);
        }
        if let Some(affinity) = self
            .state
            .affinity
            .as_ref()
            .filter(|_| self.context.renewal)
        {
            return self.renew(affinity);
        }
        if let Some(affinity) = self
            .state
            .affinity
            .as_ref()
            .filter(|_| self.context.renewal_without_run)
        {
            return self.renew_without_run(affinity);
        }
        if let Some(override_) = &self.state.operator_override {
            return self.operator_override(override_);
        }
        let mut previous = None;
        let mut skipped_probe_account = None;
        if let Some(affinity) = &self.state.affinity {
            if self.policy.strategy == AccountStrategy::RoundRobin {
                return self.cold(Some(previous_pin(affinity)), None);
            }
            let mut exact_login = false;
            // A caller without permission cannot change the choice. Avoid
            // ranking the whole roster just to record that its hint was ignored.
            if self.request.requested_account.is_some() && !self.may_request_account() {
                self.explanation.requested_account = Some(RequestedAccountNote::Ignored {
                    reason: RequestedAccountIgnored::NotGranted,
                });
            } else if let Some(requested) = &self.request.requested_account {
                // Check an explicit choice as for a new chat. It needs
                // permission, a usable login, and a score close to the best.
                let placed = self.clone().cold(Some(previous_pin(affinity)), None);
                let note = placed.explanation.requested_account.clone().unwrap_or(
                    RequestedAccountNote::Ignored {
                        reason: RequestedAccountIgnored::NotEligible,
                    },
                );
                if matches!(note, RequestedAccountNote::Ignored { .. }) {
                    self.explanation.requested_account = Some(note);
                } else if self.policy.strategy == AccountStrategy::Ordered {
                    return self.honour_request(affinity, placed);
                } else if match requested {
                    AccountRef::AccountId(id) => *id == affinity.account_id,
                    AccountRef::CredentialId(id) => *id == affinity.credential_id,
                } {
                    // Existing affinity outranks the request, but here both
                    // name the same.
                    exact_login = matches!(requested, AccountRef::CredentialId(_));
                    self.explanation.requested_account = Some(note);
                }
            }
            let reason = match self.evaluate_affinity(affinity, true) {
                AffinityVerdict::Retain { degraded } => {
                    let Some(reason) = self.quota_probe_invalidation(affinity) else {
                        return self.sticky_hit(affinity, degraded, !exact_login);
                    };
                    skipped_probe_account = Some(affinity.account_id.as_str());
                    reason
                }
                AffinityVerdict::Hold(hold) => return self.hold_affinity(affinity, hold),
                AffinityVerdict::Leave(reason) => {
                    if let Some((login, degraded)) = self.replacement_login(affinity, &reason) {
                        return self.retain(affinity, degraded, &login, AdmitReason::StickyHit);
                    }
                    reason
                }
            };
            self.explanation.affinity = AffinityNote::Invalidated {
                account_id: affinity.account_id.clone(),
                reason,
            };
            previous = Some(previous_pin(affinity));
        } else if let Some(preferred) = &self.request.preferred_existing_account {
            match self.import(preferred) {
                Ok(decision) => return decision,
                Err(this) => return this.cold(None, None),
            }
        }
        self.cold(previous, skipped_probe_account)
    }

    fn fork(mut self, parent: &super::policy::ForkParent) -> Decision {
        let view = self.views.iter().copied().find(|view| {
            view.account_id == parent.account_id
                && view
                    .credentials
                    .iter()
                    .any(|record| record.credential_id == parent.credential_id)
        });
        let credential = view.and_then(|view| {
            view.credentials
                .iter()
                .find(|record| record.credential_id == parent.credential_id)
        });
        let credential_unavailable = credential.is_none_or(|record| record.needs_reauth);
        let fences = self.fences_for(&parent.account_id);
        if credential_unavailable || !fences.is_empty() || parent.blocked_until_ms.is_some() {
            let recheck_ceiling = self.now.saturating_add(15 * 60 * 1_000);
            let until = fences
                .iter()
                .map(|fence| {
                    fence
                        .retry_hint_ms
                        .or_else(|| fence.reset.at_ms())
                        .unwrap_or(recheck_ceiling)
                })
                .chain(parent.blocked_until_ms)
                .max()
                .unwrap_or(recheck_ceiling)
                .clamp(self.now, recheck_ceiling);
            self.explanation.fork_of = Some(super::decision::ForkNote::Refused {
                admission_id: parent.admission_id.clone(),
                reason: if credential_unavailable {
                    "credential_unavailable"
                } else {
                    "refusal_backed_block"
                }
                .into(),
            });
            let seconds = (until.saturating_sub(self.now).max(0) as u64).div_ceil(1_000);
            return Decision {
                outcome: Outcome::Hold(Hold {
                    account_id: parent.account_id.clone(),
                    credential_id: parent.credential_id.clone(),
                    pin_id: parent.pin_id.clone(),
                    pin_generation: parent.pin_generation,
                    reset_at_ms: until,
                    base_retry_after_s: seconds,
                    retry_after_s: seconds,
                    basis: HoldBasis::ForkParentUnavailable,
                }),
                explanation: self.explanation,
            };
        }
        self.explanation.fork_of = Some(super::decision::ForkNote::Honoured {
            admission_id: parent.admission_id.clone(),
        });
        let previous = self.state.affinity.as_ref().map(previous_pin);
        let affinity = match self.state.affinity.as_ref() {
            Some(affinity)
                if affinity.account_id == parent.account_id
                    && affinity.credential_id == parent.credential_id =>
            {
                AffinityOutcome::Retained {
                    pin_id: affinity.pin_id.clone(),
                    pin_generation: affinity.pin_generation,
                }
            }
            _ => AffinityOutcome::New {
                pin_generation: previous.as_ref().map_or(1, |pin| pin.pin_generation + 1),
                previous,
            },
        };
        self.admit(
            &parent.account_id,
            &parent.credential_id,
            AdmitReason::ForkParent,
            affinity,
            view.and_then(|view| view.quota.as_ref()),
        )
    }

    /// The work already runs on this login, so nothing is placed. Limits, pauses
    /// and the quota kept in reserve decide about new requests; whether running
    /// work goes on is the provider's to say. An answer that names another
    /// account would count the work where it doesn't run.
    fn renew(mut self, affinity: &ConversationAffinity) -> Decision {
        // Several sign-ins of one account can stand in the list one by one.
        let record = self
            .views
            .iter()
            .filter(|view| view.account_id == affinity.account_id)
            .flat_map(|view| &view.credentials)
            .find(|record| record.credential_id == affinity.credential_id);
        let usable = self.state.roster.is_none() || record.is_some_and(|it| !it.needs_reauth);
        // `plans_only` asks for a plan after the renewal itself was refused for
        // its cost. A renewal has nowhere else to go.
        if usable && !self.context.plans_only {
            return self.sticky_hit(affinity, Vec::new(), false);
        }
        self.explanation.affinity = AffinityNote::Invalidated {
            account_id: affinity.account_id.clone(),
            reason: if record.is_some() {
                InvalidationReason::ReauthRequired
            } else {
                InvalidationReason::IdentityWithdrawn
            },
        };
        refuse(self.explanation, RefusalCode::AccountReauthRequired, None)
    }

    /// Once the run ends, account limits apply again. A renewal can still
    /// neither switch accounts nor change the login on the pin.
    fn renew_without_run(mut self, affinity: &ConversationAffinity) -> Decision {
        if self.policy.strategy != AccountStrategy::RoundRobin {
            match self.evaluate_affinity(affinity, true) {
                AffinityVerdict::Retain { degraded } => {
                    return self.sticky_hit(affinity, degraded, false);
                }
                AffinityVerdict::Hold(hold) => return self.hold_affinity(affinity, hold),
                AffinityVerdict::Leave(reason) => {
                    self.explanation.affinity = AffinityNote::Invalidated {
                        account_id: affinity.account_id.clone(),
                        reason,
                    };
                }
            }
        }
        self.views.retain(|view| {
            view.account_id == affinity.account_id
                && view
                    .credentials
                    .iter()
                    .any(|record| record.credential_id == affinity.credential_id)
        });
        let mut decision = self.cold(Some(previous_pin(affinity)), None);
        if let Outcome::Admit(admission) = &mut decision.outcome {
            if admission.credential_id != affinity.credential_id {
                return refuse(
                    decision.explanation,
                    RefusalCode::AccountSelectionUnavailable,
                    None,
                );
            }
            admission.affinity = AffinityOutcome::Retained {
                pin_id: affinity.pin_id.clone(),
                pin_generation: affinity.pin_generation,
            };
            decision.explanation.affinity = AffinityNote::Retained {
                account_id: affinity.account_id.clone(),
                degraded: Vec::new(),
            };
        }
        decision
    }

    fn hold_affinity(mut self, affinity: &ConversationAffinity, hold: Hold) -> Decision {
        self.explanation.affinity = AffinityNote::Held {
            account_id: affinity.account_id.clone(),
        };
        if let Some(view) = self.view_for(&affinity.account_id) {
            self.explanation.accounts = vec![self.evaluate_cold(view).note];
        }
        Decision {
            outcome: Outcome::Hold(hold),
            explanation: self.explanation,
        }
    }

    // ---- lookups -------------------------------------------------------

    fn view_for(&self, account_id: &str) -> Option<&'a AccountView> {
        self.views
            .iter()
            .copied()
            .find(|view| view.account_id == account_id)
    }

    /// Resolves an account reference to its view and, for a credential id,
    /// the one record it names.
    fn resolve(&self, target: &AccountRef) -> Option<(&'a AccountView, Option<String>)> {
        match target {
            AccountRef::AccountId(id) => self.view_for(id).map(|view| (view, None)),
            AccountRef::CredentialId(credential_id) => self
                .views
                .iter()
                .copied()
                .find(|view| {
                    view.credentials
                        .iter()
                        .any(|record| &record.credential_id == credential_id)
                })
                .map(|view| (view, Some(credential_id.clone()))),
        }
    }

    /// The roster is present and younger than `roster_max_age_ms`, the time a
    /// persisted roster keeps serving cold admissions through a vault outage.
    fn roster_usable(&self) -> bool {
        self.state
            .roster
            .as_ref()
            .is_some_and(|roster| self.now - roster.fetched_at_ms < self.policy.roster_max_age_ms)
    }

    fn runner_lists(&self, account_id: &str, credential_id: &str) -> bool {
        self.request
            .candidates
            .as_ref()
            .is_none_or(|candidates| candidates.contains(account_id, credential_id))
    }

    /// A refusal exclusion lasts until the runner reports a different view
    /// digest, routing's roster digest moves, or its cap passes.
    fn principal_excluded(&self, credential_id: &str) -> bool {
        self.state.principal_exclusions.iter().any(|exclusion| {
            exclusion.principal == self.request.principal
                && exclusion.credential_id == credential_id
                && self.now - exclusion.recorded_at_ms
                    < self
                        .policy
                        .principal_exclusion_max_ms
                        .min(crate::fence_lifetimes::NON_QUOTA_FENCE_MAX_MS)
                && self
                    .state
                    .roster
                    .as_ref()
                    .is_none_or(|roster| roster.view_digest == exclusion.roster_view_digest)
                && self
                    .request
                    .candidates
                    .as_ref()
                    .is_none_or(|c| c.view_digest == exclusion.runner_view_digest)
        })
    }

    /// Blocks on this account that restrict the requested model, newest
    /// first. Only newer fresh headroom retires evidence. For a due probe, the
    /// module omits its own fence from allocation and atomically advances its
    /// recheck clock at admission, leaving the stored evidence in place.
    fn fences_for(&self, account_id: &str) -> Vec<&'a Fence> {
        let reading = self
            .view_for(account_id)
            .and_then(|view| view.quota.as_ref());
        self.fences_for_reading(account_id, reading)
    }

    fn fences_for_reading(
        &self,
        account_id: &str,
        reading: Option<&QuotaReading>,
    ) -> Vec<&'a Fence> {
        if self.using_credits(account_id) {
            return Vec::new();
        }
        let mut fences: Vec<&Fence> = self
            .state
            .fences
            .iter()
            .filter(|fence| {
                fence.account_id == account_id
                    && fence.applies_to(
                        &self.model,
                        self.family,
                        self.request.pool.as_deref(),
                        &self.policy.model_pools,
                    )
            })
            .filter(|fence| block_end(fence, reading, self.now, self.policy).is_none())
            .collect();
        fences.sort_by_key(|fence| std::cmp::Reverse(fence.observed_at_ms));
        fences
    }

    fn fence_reason(fences: &[&Fence]) -> Option<InvalidationReason> {
        fences
            .first()
            .map(|fence| InvalidationReason::ConfirmedExhaustion {
                pool: fence.pool.clone(),
            })
    }

    // ---- hard filters (step 1 and step 3's non-quota exclusions) -------

    /// Deterministic record binding: the default record first, then the
    /// smallest credential id in byte order.
    fn bind_record<'b>(records: impl Iterator<Item = &'b CredentialRecord>) -> Option<&'b str> {
        records
            .min_by(|a, b| {
                (!a.default_record)
                    .cmp(&!b.default_record)
                    .then_with(|| a.credential_id.cmp(&b.credential_id))
            })
            .map(|record| record.credential_id.as_str())
    }

    /// Once the account is chosen, a local login avoids reaching another
    /// vault for a token. Keep the original ranking and any login chosen to
    /// spend expiring credit or to test a block.
    fn prefer_local_record(&self, view: &'a AccountView, credential_id: &str) -> Option<&'a str> {
        let bound = |id: &str| {
            self.context.credential_probe_notes.contains_key(id)
                || self.context.credit_expiry_by_credential.contains_key(id)
        };
        if self.context.mid_run
            || self.context.finishes_work
            || self.context.reassigning
            || self.context.renewal_without_run
            || bound(credential_id)
            || self
                .context
                .due_quota_probe_fences
                .iter()
                .any(|fence| fence.account_id == view.account_id)
            || !view
                .credentials
                .iter()
                .any(|record| record.credential_id == credential_id && record.shared_copy)
        {
            return None;
        }
        Self::bind_record(view.credentials.iter().filter(|record| {
            let id = &record.credential_id;
            !record.shared_copy
                && !record.needs_reauth
                && !bound(id)
                && self.runner_lists(&view.account_id, id)
                && !self.principal_excluded(id)
        }))
    }

    fn hard_filters(&self, view: &AccountView, only_credential: Option<&str>) -> Hard {
        let mut reasons = Vec::new();
        let mut reaches = view.model_reach.reaches(&self.model);
        if !reaches {
            reasons.push(ExclusionReason::UnsupportedModel);
        }
        // A pay-as-you-go pool the provider does not meter would spend money
        // with no check, so for this model the account is as unreachable as
        // one that cannot serve it: no placement, affinity or override uses it.
        if let Some(pool) = super::unmetered::pay_as_you_go_pool(
            view.quota.as_ref(),
            &self.model,
            &self.policy.model_pools,
        ) {
            reaches = false;
            reasons.push(ExclusionReason::UnmeteredPayAsYouGo {
                pool: pool.to_string(),
            });
        }
        let listed: Vec<&CredentialRecord> = view
            .credentials
            .iter()
            .filter(|record| only_credential.is_none_or(|c| record.credential_id == c))
            .filter(|record| self.runner_lists(&view.account_id, &record.credential_id))
            .collect();
        let runner_listed = !listed.is_empty();
        let mut credential_id = None;
        if !runner_listed {
            reasons.push(ExclusionReason::NotInRunnerCandidates);
        } else {
            let (refused, allowed): (Vec<&CredentialRecord>, Vec<&CredentialRecord>) = listed
                .into_iter()
                .partition(|record| self.principal_excluded(&record.credential_id));
            if allowed.is_empty() {
                reasons.push(ExclusionReason::PrincipalExcluded {
                    credential_ids: refused
                        .iter()
                        .map(|record| record.credential_id.clone())
                        .collect(),
                });
            } else {
                let mut usable: Vec<&CredentialRecord> = allowed
                    .into_iter()
                    .filter(|record| !record.needs_reauth)
                    .collect();
                if usable.is_empty() {
                    reasons.push(ExclusionReason::ReauthRequired);
                } else {
                    if usable.iter().any(|record| {
                        !self
                            .context
                            .credential_probe_notes
                            .contains_key(&record.credential_id)
                    }) {
                        usable.retain(|record| {
                            !self
                                .context
                                .credential_probe_notes
                                .contains_key(&record.credential_id)
                        });
                    }
                    credential_id = Self::bind_record(usable.into_iter()).map(str::to_owned);
                }
            }
        }
        let mut pools: Vec<&Option<PoolKey>> = Vec::new();
        if self.context.route_fenced.contains(&view.account_id) {
            reasons.push(ExclusionReason::RouteFenced);
        }
        for fence in self.fences_for(&view.account_id) {
            if !pools.contains(&&fence.pool) {
                pools.push(&fence.pool);
                reasons.push(ExclusionReason::ConfirmedFence {
                    pool: fence.pool.clone(),
                });
            }
        }
        Hard {
            reasons,
            credential_id,
            reaches,
            runner_listed,
        }
    }

    fn evaluate_quota(&self, view: &AccountView) -> QuotaEval {
        let lifted = self
            .context
            .last_percent
            .contains(&view.account_id)
            .then(|| super::limits::without_built_in_reserve(self.policy));
        let mut quota = evaluate_quota(
            if self.using_credits(&view.account_id)
                || self.context.at_limit.contains(&view.account_id)
            {
                None
            } else {
                view.quota.as_ref()
            },
            &self.model,
            self.request.caller,
            self.now,
            lifted.as_ref().unwrap_or(self.policy),
        );
        if !self.using_credits(&view.account_id) {
            if let Some(reading) = view
                .quota
                .as_ref()
                .filter(|reading| super::pools::fresh_for_recovery(reading, self.now, self.policy))
            {
                let soft = self.views.len() > 1
                    && self
                        .policy
                        .soft_quota_remaining_percent
                        .is_some_and(|floor| {
                            reading
                                .required_windows()
                                .iter()
                                .filter_map(|id| reading.window(*id))
                                .any(|window| {
                                    !reset_over(window.resets_at, self.now)
                                        && 100.0 - window.used_percent < floor
                                })
                        });
                let floor = self.pool_floor_failed(view);
                if soft || floor {
                    quota.reserve.push(ExclusionReason::PolicyFloor);
                    quota.soft_floor = !floor;
                }
            }
            // Usage only grows until the reset: a floor that an old reading
            // fails is still failed.
            if quota.last_resort.is_some() && self.reading_fails_floor(view) {
                quota.last_resort = None;
            }
        }
        quota
    }

    fn pool_floor_failed(&self, view: &AccountView) -> bool {
        view.quota
            .as_ref()
            .is_some_and(|reading| super::pools::fresh_for_recovery(reading, self.now, self.policy))
            && self.reading_fails_floor(view)
    }

    fn reading_fails_floor(&self, view: &AccountView) -> bool {
        view.quota.as_ref().is_some_and(|reading| {
            let over = |minutes: u32| {
                reading
                    .observed_at_ms
                    .is_none_or(|at| at.saturating_add(i64::from(minutes) * 60_000) <= self.now)
            };
            self.policy.pool_floors.iter().any(|floor| {
                floor.key.scope.applies_to(&self.model, self.family)
                    && (reading
                        .pool_windows
                        .as_ref()
                        .into_iter()
                        .flatten()
                        .any(|window| {
                            floor.key.name == window.pool
                                && floor
                                    .key
                                    .window_minutes
                                    .is_none_or(|minutes| minutes == window.window_minutes)
                                && !over(window.window_minutes)
                                && 100.0 - window.used_percent < floor.remaining_percent
                        })
                        || (floor.key.name.is_none()
                            && reading
                                .required_windows()
                                .iter()
                                .filter_map(|id| reading.window(*id))
                                .any(|window| {
                                    floor.key.window_minutes == Some(window.window_minutes)
                                        && !reset_over(window.resets_at, self.now)
                                        && 100.0 - window.used_percent < floor.remaining_percent
                                })))
            })
        })
    }

    fn using_credits(&self, account: &str) -> bool {
        self.credit_mode
            && self
                .spendable_credit(account)
                .is_some_and(|credit| !self.reserve_credit_mode || credit.prepaid)
    }

    /// The account's bought credit, when a recent reading says that it can pay.
    fn spendable_credit(&self, account: &str) -> Option<&super::policy::CreditReading> {
        self.context.credits.get(account).filter(|credit| {
            credit.spendable && (0..15 * 60_000).contains(&(self.now - credit.observed_at_ms))
        })
    }

    /// The account passes every hard filter, but its reading keeps it from
    /// serving: the remaining free quota sits inside routing's reserve for
    /// this caller (the kept-back points, the Broca floor, a pool floor, or an
    /// exhausted family scope), or its sign-in can't be read. A soft floor
    /// holds nothing back, and neither does a reading that only got old: that
    /// quota is used before any paid credit. Only evaluated before credit mode is decided, so the quota
    /// evaluation here never sets the reading aside for credits.
    fn held_by_reserve(&self, view: &AccountView) -> bool {
        if !self.hard_filters(view, None).reasons.is_empty() {
            return false;
        }
        let quota = self.evaluate_quota(view);
        !self.has_free_quota(&quota)
    }

    /// Only a pause that ends by itself keeps this account from serving on
    /// free quota.
    fn free_after_a_pause(&self, view: &AccountView) -> bool {
        let only_paused = if self.context.route_fenced.contains(&view.account_id) {
            self.hard_filters(view, None)
                .reasons
                .iter()
                .all(|reason| matches!(reason, ExclusionReason::RouteFenced))
        } else {
            // It passed every filter before it lost its login to the pause.
            self.context.pauses.contains_key(&view.account_id)
        };
        only_paused && self.has_free_quota(&self.evaluate_quota(view))
    }

    fn has_free_quota(&self, quota: &QuotaEval) -> bool {
        quota.eligible() || quota.only_below_soft_floor() || quota.last_resort.is_some()
    }

    /// The provider may pay for this request from bought credit: the plan's own
    /// limit is reached, and the last known reading showed credit to charge. A
    /// used-up window is proof until its reset, and nothing says meanwhile that
    /// the credit beside it is gone. So its age doesn't count here, as it does
    /// for [`Self::spendable_credit`]: a spending question too many costs
    /// nothing, a missing one costs money.
    fn charges_credit(&self, account: &str) -> bool {
        let older = self.context.older_credit.get(account);
        let had_credit = older.is_some()
            || self
                .context
                .credits
                .get(account)
                .is_some_and(|credit| credit.spendable);
        let used_up = || {
            self.views.iter().any(|view| {
                view.account_id == account
                    && if self.context.project_nonpayable {
                        // An exclusion from new work (for example a full
                        // account) doesn't stop a live run from drawing credit.
                        self.quota_exhausted(view)
                    } else {
                        self.free_exhausted(view)
                    }
            }) || older
                .and_then(|left_out| left_out.as_ref())
                .is_some_and(|reading| self.reads_exhausted(reading))
        };
        self.using_credits(account) || (had_credit && used_up())
    }

    /// Another account can serve this conversation from its plan right now.
    fn free_quota_elsewhere(&self, account: &str) -> bool {
        self.views
            .iter()
            .copied()
            .filter(|view| view.account_id != account && !self.using_credits(&view.account_id))
            .map(|view| self.evaluate_cold(view))
            .any(|eval| {
                eval.eligible()
                    || (eval.hard.reasons.is_empty()
                        && eval
                            .quota
                            .as_ref()
                            .is_some_and(QuotaEval::only_below_soft_floor))
            })
    }

    /// Every hard filter passes except a confirmed block: the account would
    /// serve this request if it had free quota (or credits) left.
    fn usable_apart_from_quota(&self, view: &AccountView) -> bool {
        self.hard_filters(view, None)
            .reasons
            .iter()
            .all(|reason| matches!(reason, ExclusionReason::ConfirmedFence { .. }))
    }

    fn free_exhausted(&self, view: &AccountView) -> bool {
        let hard = self.hard_filters(view, None);
        if hard
            .reasons
            .iter()
            .any(|reason| !matches!(reason, ExclusionReason::ConfirmedFence { .. }))
        {
            return false;
        }
        self.quota_exhausted(view)
    }

    fn quota_exhausted(&self, view: &AccountView) -> bool {
        if !self.fences_for(&view.account_id).is_empty() {
            return true;
        }
        view.quota
            .as_ref()
            .is_some_and(|reading| self.reads_exhausted(reading))
    }

    /// A window that counts for this model stands at the provider's limit. That
    /// holds until its reset, so an old reading proves it as well as a fresh
    /// one; only a limit without a reset time has to be recent.
    fn reads_exhausted(&self, reading: &QuotaReading) -> bool {
        let fresh = super::pools::fresh_for_recovery(reading, self.now, self.policy);
        let full = |used: f64, resets_at: ResetTime| {
            used >= 100.0 && resets_at.at_ms().map_or(fresh, |reset| reset > self.now)
        };
        reading
            .required_windows()
            .iter()
            .filter_map(|id| reading.window(*id))
            .any(|window| full(window.used_percent, window.resets_at))
            || matches!(&reading.scoped, super::types::ScopedList::Listed(windows)
            if windows.iter().any(|window| {
                super::types::model_matches_scope(&self.model, &window.scope_id)
                    && full(window.used_percent, window.resets_at)
            }))
    }

    fn evaluate_cold(&self, view: &'a AccountView) -> ColdEval<'a> {
        let hard = self.hard_filters(view, None);
        let mut note = AccountNote::new(&view.account_id);
        note.credential_id = hard.credential_id.clone();
        note.exclusions = hard.reasons.clone();
        // Hard filters always win; quota is evaluated only for accounts that
        // passed them.
        let quota = hard.reasons.is_empty().then(|| {
            let quota = self.evaluate_quota(view);
            quota.write_note(&mut note);
            quota
        });
        ColdEval {
            view,
            hard,
            quota,
            note,
            payable_credit: self.context.project_nonpayable
                && self.charges_credit(&view.account_id),
        }
    }

    /// Whether the account's week leaves no more than the share that a person
    /// keeps for their own chats. Never asked when credit is decided: that the
    /// plan's last part is kept is no reason to pay.
    fn inside_kept_share(&self, view: &AccountView) -> bool {
        self.inside_weekly_share(view, self.context.keep_free_percent)
    }

    fn inside_weekly_share(&self, view: &AccountView, kept: f64) -> bool {
        // A run in progress uses this account already, also under a strategy
        // that places every request anew.
        let runs_here = self.context.mid_run
            && self
                .state
                .affinity
                .as_ref()
                .is_some_and(|affinity| affinity.account_id == view.account_id);
        // On credit, or let through at its limit, the reading doesn't count.
        let reading_counts = !self.using_credits(&view.account_id)
            && !self.context.at_limit.contains(&view.account_id);
        kept > 0.0
            && !runs_here
            && reading_counts
            && view.quota.as_ref().is_some_and(|reading| {
                reading.window(GeneralWindow::SevenDay).is_some_and(|week| {
                    let used = if StatedWindow::from(week).is_over(reading.observed_at_ms, self.now)
                    {
                        0.0
                    } else {
                        // The figure that the choice of the model reads.
                        week.measured()
                    };
                    // Of a week that is used up nothing is left to keep: the
                    // limit itself decides about that account.
                    let left = 100.0 - used;
                    left > 0.0 && left <= kept
                })
            })
    }

    /// [`Self::evaluate_cold`] for work that starts on the account: the share
    /// kept for a person's own chats closes it, too.
    fn evaluate_placement(&self, view: &'a AccountView) -> ColdEval<'a> {
        let mut eval = self.evaluate_cold(view);
        let Some(quota) = &mut eval.quota else {
            return eval;
        };
        let held_by_routing = quota.reserve.iter().any(|reason| {
            matches!(reason, ExclusionReason::BelowReserve { windows }
                if windows.contains(&ApplicableWindow::SevenDay))
        });
        let kept = self
            .kept_share_probe
            .map_or(self.context.keep_free_percent, |(kept, _)| kept);
        if !held_by_routing && self.inside_weekly_share(view, kept) {
            // A probe reports the reserve separately so the same eligibility
            // result also describes a request that is exempt from the reserve.
            if let Some((_, inside_share)) = self.kept_share_probe {
                inside_share.set(true);
                return eval;
            }
            let reason = kept_share_reason();
            quota.reserve.push(reason.clone());
            // Usage only grows until the reset, so an old reading that is
            // inside the share still is.
            quota.last_resort = None;
            eval.note.exclusions.push(reason);
            eval.note.keep_free_percent = Some(self.context.keep_free_percent);
        }
        eval
    }

    // ---- affinity (step 2) ---------------------------------------------

    /// A full-band reading routing can trust: no entry-level error, a valid
    /// timestamp under the full-band age, and a covered `stale.class`.
    fn fresh_full(&self, reading: &QuotaReading) -> bool {
        let stale_ok = reading
            .stale
            .as_ref()
            .and_then(|stale| stale.class.as_deref())
            .is_none_or(|class| class == "upstream_failed");
        reading.error_class.is_none()
            && stale_ok
            && matches!(
                age_band(reading.observed_at_ms, self.now, self.policy),
                Ok((super::decision::AgeBand::Full, _, _))
            )
    }

    /// Step 2: retain the affinity unless an invalidation rule applies. A
    /// better score elsewhere or a quota reading, even at 100%, never moves it
    /// on its own. Explicit policy floors and confirmed blocks still apply.
    fn evaluate_affinity(
        &self,
        affinity: &ConversationAffinity,
        existing_affinity: bool,
    ) -> AffinityVerdict {
        use AffinityVerdict::Leave;
        if affinity.affinity_model != self.affinity_model {
            return Leave(InvalidationReason::UserModelChange);
        }
        if existing_affinity && self.now >= affinity.expires_at_ms && !affinity.lease_active {
            return Leave(InvalidationReason::IdleExpired);
        }
        let view = match &self.state.roster {
            Some(_) => {
                let Some(view) = self.view_for(&affinity.account_id) else {
                    // A continuation cannot reuse the exhausted account, but
                    // leaving it out of placement does not withdraw its login.
                    if let Some(view) =
                        self.context
                            .continuation_pin_view
                            .as_deref()
                            .filter(|view| {
                                view.account_id == affinity.account_id
                                    && view.credentials.iter().any(|record| {
                                        record.credential_id == affinity.credential_id
                                    })
                            })
                    {
                        let fences = self.fences_for_reading(&view.account_id, view.quota.as_ref());
                        if let Some(reason) = Self::fence_reason(&fences) {
                            return Leave(reason);
                        }
                    }
                    return Leave(InvalidationReason::IdentityWithdrawn);
                };
                let bound = view
                    .credentials
                    .iter()
                    .any(|record| record.credential_id == affinity.credential_id);
                if !bound {
                    let rebound = self.views.iter().any(|other| {
                        other.account_id != affinity.account_id
                            && other
                                .credentials
                                .iter()
                                .any(|record| record.credential_id == affinity.credential_id)
                    });
                    return Leave(if rebound {
                        InvalidationReason::CredentialRebound
                    } else {
                        InvalidationReason::IdentityWithdrawn
                    });
                }
                let hard = self.hard_filters(view, Some(&affinity.credential_id));
                for reason in &hard.reasons {
                    let invalidation = match reason {
                        ExclusionReason::UnsupportedModel => InvalidationReason::UnsupportedModel,
                        ExclusionReason::UnmeteredPayAsYouGo { pool } => {
                            InvalidationReason::UnmeteredPayAsYouGo { pool: pool.clone() }
                        }
                        ExclusionReason::NotInRunnerCandidates => {
                            InvalidationReason::NotInRunnerCandidates
                        }
                        ExclusionReason::PrincipalExcluded { .. } => {
                            InvalidationReason::PrincipalExcluded
                        }
                        ExclusionReason::ReauthRequired => InvalidationReason::ReauthRequired,
                        // Fences are weighed below, in the reference's order.
                        _ => continue,
                    };
                    return Leave(invalidation);
                }
                Some(view)
            }
            // At a boot with no persisted roster, existing affinity continues
            // while its runner can still read the credential.
            None => {
                if !self.runner_lists(&affinity.account_id, &affinity.credential_id) {
                    return Leave(InvalidationReason::NotInRunnerCandidates);
                }
                if self.principal_excluded(&affinity.credential_id) {
                    return Leave(InvalidationReason::PrincipalExcluded);
                }
                None
            }
        };

        if existing_affinity
            && self.context.project_nonpayable
            && self.charges_credit(&affinity.account_id)
        {
            // A new admission may move to another covered login even when the
            // existing pin could otherwise keep the conversation waiting here.
            return Leave(InvalidationReason::PaidCreditsOff);
        }
        if view.is_some_and(|view| {
            !self.using_credits(&view.account_id) && self.pool_floor_failed(view)
        }) {
            return Leave(InvalidationReason::PolicyFloor);
        }
        let fences = self.fences_for(&affinity.account_id);
        if self.context.route_fenced.contains(&affinity.account_id) {
            if let Some(reason) = Self::fence_reason(&fences) {
                return Leave(reason);
            }
            if let Some(until) = self
                .context
                .pinned_backoff_until_ms
                .filter(|until| existing_affinity && *until > self.now)
            {
                // A short transient pause is not a limit refusal. Hold the
                // conversation on its existing affinity until the pause ends,
                // rather than rebuilding its prompt cache on another login.
                let seconds = (until.saturating_sub(self.now) as u64).div_ceil(1_000);
                return AffinityVerdict::Hold(Hold {
                    account_id: affinity.account_id.clone(),
                    credential_id: affinity.credential_id.clone(),
                    pin_id: affinity.pin_id.clone(),
                    pin_generation: affinity.pin_generation,
                    reset_at_ms: until,
                    base_retry_after_s: seconds,
                    retry_after_s: seconds,
                    basis: HoldBasis::TransientBackoff,
                });
            }
            return Leave(InvalidationReason::RouteFenced);
        }
        // Rounded quota readings are not refusals: keep an existing session's
        // prompt cache. Synthetic affinities used to compute cold-session
        // holds still obey the reading and the caller and provider wait caps.
        let reading = view
            .filter(|_| !existing_affinity)
            .and_then(|view| view.quota.as_ref())
            .filter(|reading| self.fresh_full(reading));
        let mut blockers: Vec<Blocker> = Vec::new();
        if let Some(reading) = reading.filter(|_| !self.using_credits(&affinity.account_id)) {
            if let super::types::ScopedList::Listed(windows) = &reading.scoped {
                for window in windows.iter().filter(|window| {
                    super::types::model_matches_scope(&self.model, &window.scope_id)
                        && window.used_percent.is_finite()
                        && window.used_percent >= 100.0
                        && !reset_over(window.resets_at, self.now)
                }) {
                    blockers.push(Blocker {
                        reset: window.resets_at,
                        basis: HoldBasis::ProactiveReading,
                        leave: InvalidationReason::FreshFullReading {
                            window: ApplicableWindow::FamilyScope,
                        },
                    });
                }
            }
            for id in reading.required_windows() {
                if let Some(window) = reading.window(id).filter(|window| {
                    window.used_percent.is_finite()
                        && window.used_percent >= 100.0
                        && !reset_over(window.resets_at, self.now)
                }) {
                    blockers.push(Blocker {
                        reset: window.resets_at,
                        basis: HoldBasis::ProactiveReading,
                        leave: InvalidationReason::FreshFullReading { window: id.into() },
                    });
                }
            }
        }
        // Standing blocks last, so that at an equal reset a confirmed block,
        // not a reading, is named as the hold's basis.
        blockers.extend(fences.iter().map(|fence| Blocker {
            reset: fence.reset,
            basis: HoldBasis::ConfirmedFence,
            leave: InvalidationReason::ConfirmedExhaustion {
                pool: fence.pool.clone(),
            },
        }));
        // The hold rule: the window that blocks continuation decides, whatever
        // kind of window it is. With several, the account frees only when the
        // last of them resets, so a blocker with an unknown reset, or the
        // latest known reset, decides.
        let deciding = blockers.iter().max_by_key(|blocker| match blocker.reset {
            ResetTime::At(at) => (1, at),
            // Unknown recovery outranks every known reset.
            ResetTime::Missing | ResetTime::Unparsable => (2, 0),
        });
        if let Some(blocker) = deciding {
            if self.context.hold_ok == Some(false)
                || self.policy.strategy == AccountStrategy::Ordered
            {
                return Leave(blocker.leave.clone());
            }
            let Some((reset_at_ms, base_retry_after_s)) = hold_until(blocker.reset, self.now)
            else {
                return Leave(blocker.leave.clone());
            };
            let retry_after_s =
                retry_after_with_jitter(&self.request.conversation_key, base_retry_after_s as f64);
            // A reset past the provider's ceiling could never be waited out, so
            // the blocking window explains the move. One within the ceiling but
            // past the caller's own cap moves because the caller chose not to wait.
            if retry_after_s > self.policy.max_hold_s {
                return Leave(blocker.leave.clone());
            }
            if retry_after_s > self.request.hold_wait_max_s {
                return Leave(InvalidationReason::HoldExceedsWait { retry_after_s });
            }
            return AffinityVerdict::Hold(Hold {
                account_id: affinity.account_id.clone(),
                credential_id: affinity.credential_id.clone(),
                pin_id: affinity.pin_id.clone(),
                pin_generation: affinity.pin_generation,
                reset_at_ms,
                base_retry_after_s,
                retry_after_s,
                basis: blocker.basis,
            });
        }
        // The prompt cache is worth a stay while the plan pays. On credit every
        // step costs money, so the next run goes back to a plan that has room.
        // With credit switched off it leaves in any case: the provider charges
        // the account instead of refusing, so no refusal would end the stay.
        if existing_affinity && self.charges_credit(&affinity.account_id) {
            let next_run = !self.context.mid_run;
            if next_run && !self.policy.paid_credits {
                return Leave(InvalidationReason::PaidCreditsOff);
            }
            if self.context.plans_only
                || (next_run && self.free_quota_elsewhere(&affinity.account_id))
            {
                return Leave(InvalidationReason::FreeQuotaElsewhere);
            }
        }
        // Existing authorized, non-fenced affinity continues under missing or
        // stale quota, with the degraded reason recorded.
        let degraded = view.map_or_else(
            || vec![ExclusionReason::QuotaMissing],
            |view| self.evaluate_quota(view).unknown,
        );
        AffinityVerdict::Retain { degraded }
    }

    fn quota_probe_invalidation(
        &self,
        affinity: &ConversationAffinity,
    ) -> Option<InvalidationReason> {
        let account = &affinity.account_id;
        let fence = self.context.due_quota_probe_fences.iter().find(|fence| {
            &fence.account_id == account
                && fence.applies_to(
                    &self.model,
                    self.family,
                    self.request.pool.as_deref(),
                    &self.policy.model_pools,
                )
        })?;
        if self.using_credits(account) || !self.roster_usable() {
            return None;
        }
        // A recheck opens a probe, not proof of recovery. Keep the pin only
        // when cold placement among the other accounts would not admit.
        self.views
            .iter()
            .copied()
            .filter(|view| &view.account_id != account)
            .map(|view| self.evaluate_placement(view))
            .any(|eval| eval.eligible() || eval.eligible_below_preference())
            .then(|| InvalidationReason::ConfirmedExhaustion {
                pool: fence.pool.clone(),
            })
    }

    /// Retains the pin. `may_switch_login` lets a new turn move from a shared
    /// copy to a local login of the same account.
    fn sticky_hit(
        self,
        affinity: &ConversationAffinity,
        degraded: Vec<ExclusionReason>,
        may_switch_login: bool,
    ) -> Decision {
        let login = self
            .view_for(&affinity.account_id)
            .filter(|_| may_switch_login)
            .and_then(|view| self.prefer_local_record(view, &affinity.credential_id))
            .unwrap_or(&affinity.credential_id);
        self.retain(affinity, degraded, login, AdmitReason::StickyHit)
    }

    /// Keeps the conversation on its account, on `login`.
    fn retain(
        mut self,
        affinity: &ConversationAffinity,
        degraded: Vec<ExclusionReason>,
        login: &str,
        reason: AdmitReason,
    ) -> Decision {
        self.explanation.affinity = AffinityNote::Retained {
            account_id: affinity.account_id.clone(),
            degraded,
        };
        let view = self.view_for(&affinity.account_id);
        if let Some(view) = view.filter(|_| self.explanation.accounts.is_empty()) {
            self.explanation.accounts = vec![self.evaluate_cold(view).note];
        }
        let pin = if login == affinity.credential_id {
            AffinityOutcome::Retained {
                pin_id: affinity.pin_id.clone(),
                pin_generation: affinity.pin_generation,
            }
        } else {
            // The account stays, but the new credential needs its own pin.
            AffinityOutcome::New {
                previous: Some(previous_pin(affinity)),
                pin_generation: affinity.pin_generation + 1,
            }
        };
        self.admit(
            &affinity.account_id,
            login,
            reason,
            pin,
            view.and_then(|view| view.quota.as_ref()),
        )
    }

    /// Under a fixed order, starting over would move a conversation to an
    /// earlier account and lose its prompt cache, although only its login is
    /// gone. Another login of the same account goes on with it when a new
    /// conversation could start on that login and no other rule makes the
    /// conversation leave. Work that has begun doesn't change its login here.
    fn replacement_login(
        &self,
        affinity: &ConversationAffinity,
        reason: &InvalidationReason,
    ) -> Option<(String, Vec<ExclusionReason>)> {
        let login_lost = matches!(
            reason,
            InvalidationReason::IdentityWithdrawn
                | InvalidationReason::CredentialRebound
                | InvalidationReason::NotInRunnerCandidates
                | InvalidationReason::PrincipalExcluded
                | InvalidationReason::ReauthRequired
        );
        if !login_lost
            || self.policy.strategy != AccountStrategy::Ordered
            || self.context.mid_run
            || self.context.finishes_work
            || self.context.reassigning
            || !self.roster_usable()
        {
            return None;
        }
        let view = self.view_for(&affinity.account_id)?;
        let eval = self.evaluate_placement(view);
        let login = eval.hard.credential_id.as_deref().filter(|login| {
            eval.eligible() && !self.context.credential_probe_notes.contains_key(*login)
        })?;
        let next = ConversationAffinity {
            credential_id: login.to_owned(),
            ..affinity.clone()
        };
        let AffinityVerdict::Retain { degraded } = self.evaluate_affinity(&next, true) else {
            return None;
        };
        if self.quota_probe_invalidation(&next).is_some() {
            return None;
        }
        let login = self.prefer_local_record(view, login).unwrap_or(login);
        Some((login.to_owned(), degraded))
    }

    /// Under a fixed order, a valid request outranks the pin. `placed` is the
    /// placement that honours it as for a new conversation. A request for the
    /// pin's own account moves nothing, so the conversation stays retained:
    /// otherwise a full account would send it to another one.
    fn honour_request(mut self, affinity: &ConversationAffinity, placed: Decision) -> Decision {
        let Some(admission) = placed
            .admission()
            .filter(|admission| admission.account_id == affinity.account_id)
        else {
            return placed;
        };
        let exact = matches!(
            self.request.requested_account,
            Some(AccountRef::CredentialId(_))
        );
        let wanted = if exact {
            ConversationAffinity {
                credential_id: admission.credential_id.clone(),
                ..affinity.clone()
            }
        } else {
            affinity.clone()
        };
        let (login, degraded) = match self.evaluate_affinity(&wanted, true) {
            AffinityVerdict::Retain { degraded } => {
                let local = self
                    .view_for(&affinity.account_id)
                    .filter(|_| !exact)
                    .and_then(|view| self.prefer_local_record(view, &wanted.credential_id))
                    .map(str::to_owned);
                (local.unwrap_or(wanted.credential_id), degraded)
            }
            AffinityVerdict::Leave(reason) => match self.replacement_login(affinity, &reason) {
                Some(replacement) if !exact => replacement,
                _ => return placed,
            },
            AffinityVerdict::Hold(_) => return placed,
        };
        self.explanation = placed.explanation;
        self.retain(affinity, degraded, &login, AdmitReason::RequestedAccount)
    }

    // ---- import --------------------------------------------------------

    /// A `preferred_existing_account` hint is treated as affinity only when the
    /// account passes the cold hard filters and quota checks; otherwise it is
    /// ignored and the rejection recorded. `Err` hands the allocator back for cold work;
    /// it is moved once per decision, so its size does not matter.
    #[allow(clippy::result_large_err)]
    fn import(mut self, preferred: &AccountRef) -> Result<Decision, Self> {
        let resolved = self
            .roster_usable()
            .then(|| self.resolve(preferred))
            .flatten()
            .filter(|(view, _)| !self.context.route_fenced.contains(&view.account_id));
        let Some((view, only_credential)) = resolved else {
            self.explanation.import = Some(ImportNote::Rejected {
                reasons: Vec::new(),
                not_in_roster: true,
            });
            return Err(self);
        };
        let hard = self.hard_filters(view, only_credential.as_deref());
        let mut reasons = hard.reasons.clone();
        if reasons.is_empty() {
            // A caller's local account is only a preference, not an established
            // routing affinity. It must leave the same reserve and cold-session
            // headroom as a fresh placement before it can become a pin.
            let quota = self.evaluate_quota(view);
            if !quota.eligible() {
                reasons.extend(quota.unknown);
                reasons.extend(quota.reserve);
            } else if self.inside_kept_share(view) {
                reasons.push(kept_share_reason());
            }
        }
        let Some(credential_id) = hard.credential_id.filter(|_| reasons.is_empty()) else {
            self.explanation.import = Some(ImportNote::Rejected {
                reasons,
                not_in_roster: false,
            });
            return Err(self);
        };
        self.explanation.import = Some(ImportNote::Accepted {
            account_id: view.account_id.clone(),
        });
        let imported = ConversationAffinity {
            pin_id: String::new(),
            account_id: view.account_id.clone(),
            credential_id: credential_id.clone(),
            affinity_model: self.affinity_model.clone(),
            pin_generation: 0,
            expires_at_ms: EpochMs::MAX,
            lease_active: false,
        };
        match self.evaluate_affinity(&imported, false) {
            AffinityVerdict::Retain { degraded } => {
                self.explanation.affinity = AffinityNote::Retained {
                    account_id: view.account_id.clone(),
                    degraded,
                };
                self.explanation.accounts = vec![self.evaluate_cold(view).note];
                let local = only_credential
                    .is_none()
                    .then(|| self.prefer_local_record(view, &credential_id))
                    .flatten();
                Ok(self.admit(
                    &view.account_id,
                    local.unwrap_or(&credential_id),
                    AdmitReason::ImportedAffinity,
                    AffinityOutcome::New {
                        previous: None,
                        pin_generation: 1,
                    },
                    view.quota.as_ref(),
                ))
            }
            // Import requires passing the hard filters, which include every
            // fence, so an imported pin can only move here, never hold.
            AffinityVerdict::Hold(_) => Err(self),
            AffinityVerdict::Leave(reason) => {
                self.explanation.affinity = AffinityNote::Invalidated {
                    account_id: view.account_id.clone(),
                    reason,
                };
                Err(self)
            }
        }
    }

    // ---- operator override ---------------------------------------------

    /// An authorized operator override beats affinity and scoring, admits even
    /// with unknown quota, and fails visibly on a hard filter with the code
    /// that filter implies; it never silently picks another account.
    fn operator_override(mut self, override_: &OperatorOverride) -> Decision {
        let resolved = self
            .roster_usable()
            .then(|| self.resolve(&override_.target))
            .flatten();
        let Some((view, only_credential)) = resolved else {
            self.explanation.operator_override = Some(OverrideNote::Rejected {
                reasons: Vec::new(),
                not_in_roster: true,
            });
            let retry = (!self.roster_usable()).then_some(ROSTER_RETRY_S);
            return refuse(
                self.explanation,
                RefusalCode::AccountSelectionUnavailable,
                retry,
            );
        };
        let hard = self.hard_filters(view, only_credential.as_deref());
        let mut eval = self.evaluate_cold(view);
        if !hard.reasons.is_empty() {
            eval.note.exclusions = hard.reasons.clone();
            eval.note.credential_id = hard.credential_id.clone();
            let code = hard_filter_code(&hard.reasons);
            let retry = matches!(code, RefusalCode::AccountPoolExhausted)
                .then(|| self.pool_retry_after(&[&eval]));
            self.explanation.operator_override = Some(OverrideNote::Rejected {
                reasons: hard.reasons,
                not_in_roster: false,
            });
            self.explanation.accounts = vec![eval.note];
            return refuse(self.explanation, code, retry);
        }
        let credential_id = hard
            .credential_id
            .expect("no hard reason means a usable record");
        let unknown = self.evaluate_quota(view).unknown;
        let reason = if unknown.is_empty() {
            AdmitReason::OperatorOverride
        } else {
            AdmitReason::OperatorOverrideUnknownQuota
        };
        self.explanation.operator_override = Some(OverrideNote::Applied {
            account_id: view.account_id.clone(),
        });
        self.explanation.accounts = vec![eval.note];
        let local = only_credential
            .is_none()
            .then(|| self.prefer_local_record(view, &credential_id))
            .flatten();
        let credential_id = local.unwrap_or(&credential_id);
        let affinity = match &self.state.affinity {
            Some(affinity)
                if affinity.account_id == view.account_id
                    && affinity.credential_id == credential_id
                    && affinity.affinity_model == self.affinity_model =>
            {
                self.explanation.affinity = AffinityNote::Retained {
                    account_id: affinity.account_id.clone(),
                    degraded: unknown,
                };
                AffinityOutcome::Retained {
                    pin_id: affinity.pin_id.clone(),
                    pin_generation: affinity.pin_generation,
                }
            }
            Some(affinity) => {
                self.explanation.affinity = AffinityNote::Invalidated {
                    account_id: affinity.account_id.clone(),
                    reason: InvalidationReason::OperatorOverride,
                };
                AffinityOutcome::New {
                    previous: Some(previous_pin(affinity)),
                    pin_generation: affinity.pin_generation + 1,
                }
            }
            None => AffinityOutcome::New {
                previous: None,
                pin_generation: 1,
            },
        };
        self.admit(
            &view.account_id,
            credential_id,
            reason,
            affinity,
            view.quota.as_ref(),
        )
    }

    // ---- cold work (steps 3-7) -----------------------------------------

    fn pending_bytes(&self, account_id: &str, observation_point: Option<EpochMs>) -> u64 {
        // An admission counts until a reading taken `reflection_lag` after its
        // commit could reflect it. Released admissions never count; expired
        // ones keep counting so a lost `started` report cannot hide a run.
        // Without a reading, nothing says which work is reflected yet. Charge
        // the recent work, so new conversations still spread.
        let cutoff = observation_point.map_or(self.now - RECENT_WORK_MS, |point| {
            point - self.policy.reflection_lag_ms
        });
        self.state
            .admissions
            .iter()
            .filter(|admission| {
                admission.account_id == account_id
                    && admission.state != AdmissionState::Released
                    && admission.committed_at_ms > cutoff
            })
            .map(|admission| admission.request_bytes)
            .sum()
    }

    fn runs(&self, account_id: &str) -> AccountRuns {
        self.context
            .runs
            .get(account_id)
            .copied()
            .unwrap_or_else(|| {
                let own = || {
                    self.state
                        .admissions
                        .iter()
                        .filter(|admission| admission.account_id == account_id)
                };
                AccountRuns {
                    in_progress: own()
                        .filter(|admission| {
                            matches!(
                                admission.state,
                                AdmissionState::Reserved | AdmissionState::Started
                            )
                        })
                        .count(),
                    last_admitted_ms: own()
                        .map(|admission| admission.committed_at_ms)
                        .filter(|at| *at <= self.now)
                        .max(),
                }
            })
    }

    fn order_index(&self, account_id: &str) -> usize {
        let position = |wanted: &str| self.policy.account_order.iter().position(|id| id == wanted);
        position(account_id)
            .or_else(|| {
                self.policy
                    .account_workspaces
                    .get(account_id)
                    .and_then(|workspace| position(workspace))
            })
            .unwrap_or(usize::MAX)
    }

    fn cold(
        mut self,
        previous: Option<PreviousPin>,
        skipped_probe_account: Option<&str>,
    ) -> Decision {
        if !self.roster_usable() {
            return refuse(
                self.explanation,
                RefusalCode::AccountSelectionUnavailable,
                Some(ROSTER_RETRY_S),
            );
        }
        let open: Vec<&AccountView> = self
            .views
            .iter()
            .copied()
            .filter(|view| !self.context.route_fenced.contains(&view.account_id))
            .filter(|view| skipped_probe_account != Some(view.account_id.as_str()))
            .collect();
        let mut evals: Vec<ColdEval> = open
            .iter()
            .map(|view| self.evaluate_placement(view))
            .collect();
        if self.context.finishes_work && !evals.iter().any(ColdEval::may_serve) {
            // Work that has begun should end, if need be on the kept share.
            evals = open.iter().map(|view| self.evaluate_cold(view)).collect();
        }
        if evals.is_empty() {
            return refuse(
                self.explanation,
                RefusalCode::AccountSelectionUnavailable,
                None,
            );
        }

        // The Broca floor and the soft floor are preferences, not walls:
        // accounts that clear them compete as usual, and only when none does
        // are accounts held back by them alone admitted, most headroom first.
        // A refused run fails for certain; a run on a nearly used account fails
        // only if it reaches the limit. Every other limit still excludes.
        //
        // Accounts that nobody can measure come last. Work must not stop
        // because Usage Limits is away: only a known limit, a confirmed block
        // or a sign-in that needs a person closes an account.
        let floor_fallback = !evals.iter().any(ColdEval::eligible);
        let unmeasured = floor_fallback && !evals.iter().any(ColdEval::eligible_below_preference);
        let admissible = |eval: &ColdEval| {
            eval.eligible()
                || (floor_fallback && eval.eligible_below_preference())
                || (unmeasured && eval.last_resort().is_some())
        };

        // Score every admissible account.
        let direct_opus = self.explanation.direct_opus;
        for eval in evals.iter_mut().filter(|eval| admissible(eval)) {
            let quota = eval.quota.as_ref().expect("admissible has quota");
            // No reading, no score: the last resort is ordered by what its old
            // reading still says.
            let Some(weight) = quota.weight else { continue };
            // An account carried by prepaid credits has its quota reading set
            // aside, so it has no observation point of its own. Its credit
            // reading is one: without it, every admission the account ever had
            // would count as pending, and the account with the shortest history
            // would win every new conversation while the others' credits sat
            // unused.
            let observed = quota.observed_at_ms.or_else(|| {
                self.using_credits(&eval.view.account_id)
                    .then(|| self.context.credits.get(&eval.view.account_id))
                    .flatten()
                    .map(|credit| credit.observed_at_ms)
            });
            let pending = self.pending_bytes(&eval.view.account_id, observed);
            let mut score = (pending + self.request_bytes) as f64 / weight;
            let preserved =
                direct_opus
                    && eval.view.quota.as_ref().is_some_and(|reading| {
                        fable_freshly_exhausted(reading, self.now, self.policy)
                    });
            if preserved {
                score /= self.policy.fable_preservation_factor;
            }
            eval.note.pending_bytes = Some(pending);
            eval.note.score = Some(score);
            eval.note.fable_preserved = preserved;
        }
        self.explanation.accounts = evals.iter().map(|eval| eval.note.clone()).collect();

        // Pools emptied by the two non-quota hard filters. When no account can
        // serve the model at all, that is a configuration or catalog fact, so
        // the reply is `account_selection_unsupported` and retrying changes
        // nothing. When the runner's `candidates` list names none of the
        // accounts routing would pick, routing's roster and the runner's
        // listing disagree, and a re-list or roster refresh resolves it, so the
        // reply is the retryable `account_selection_unavailable`. The codes
        // below apply only to the accounts that survived reach and candidacy.
        if evals.iter().all(|eval| !eval.hard.reaches) {
            return refuse(
                self.explanation,
                RefusalCode::AccountSelectionUnsupported,
                None,
            );
        }
        let survivors: Vec<&ColdEval> = evals
            .iter()
            .filter(|eval| eval.hard.reaches && eval.hard.runner_listed)
            .collect();
        if survivors.is_empty() {
            return refuse(
                self.explanation,
                RefusalCode::AccountSelectionUnavailable,
                None,
            );
        }
        let mut eligible: Vec<&ColdEval> = survivors
            .iter()
            .copied()
            .filter(|eval| admissible(eval))
            .collect();
        if eligible.is_empty() {
            let holds: Option<Vec<Hold>> = survivors
                .iter()
                .map(|eval| {
                    let affinity = ConversationAffinity {
                        account_id: eval.view.account_id.clone(),
                        credential_id: eval.hard.credential_id.clone()?,
                        affinity_model: self.affinity_model.clone(),
                        pin_id: String::new(),
                        pin_generation: 0,
                        expires_at_ms: EpochMs::MAX,
                        lease_active: false,
                    };
                    match self.evaluate_affinity(&affinity, false) {
                        AffinityVerdict::Hold(hold) => Some(hold),
                        _ => None,
                    }
                })
                .collect();
            if let Some(hold) =
                holds.and_then(|holds| holds.into_iter().min_by_key(|hold| hold.reset_at_ms))
            {
                return Decision {
                    outcome: Outcome::Hold(hold),
                    explanation: self.explanation,
                };
            }
            let (code, retry) = self.no_candidate(&survivors);
            return refuse(self.explanation, code, retry);
        }
        // Prefer a healthy offered identity over ordinary probes. A billing
        // probe with live credit can compete in the expiry ranking below.
        if eligible.iter().any(|eval| {
            eval.hard.credential_id.as_ref().is_some_and(|credential| {
                !self.context.credential_probe_notes.contains_key(credential)
            })
        }) {
            eligible.retain(|eval| {
                eval.hard.credential_id.as_ref().is_none_or(|credential| {
                    !self.context.credential_probe_notes.contains_key(credential)
                        || (self
                            .context
                            .credit_backed_billing_probes
                            .contains(credential)
                            && self
                                .context
                                .credit_expiry_by_credential
                                .contains_key(credential))
                })
            });
        }
        if eligible.len() > 1 {
            if let Some(parent) = &self.context.parent_account_id {
                if eligible.iter().any(|eval| &eval.view.account_id != parent) {
                    eligible.retain(|eval| &eval.view.account_id != parent);
                }
            }
        }
        let runs: BTreeMap<String, AccountRuns> = eligible
            .iter()
            .map(|eval| {
                let id = &eval.view.account_id;
                (id.clone(), self.runs(id))
            })
            .collect();
        eligible.sort_by(|a, b| {
            if floor_fallback && !unmeasured {
                // Below the floor, the most spendable points left wins first:
                // that run is the least likely to reach its account's limit.
                let headroom =
                    |eval: &ColdEval| eval.quota.as_ref().map_or(0.0, QuotaEval::headroom);
                let by_headroom = headroom(b).total_cmp(&headroom(a));
                if by_headroom != std::cmp::Ordering::Equal {
                    return by_headroom;
                }
            }
            let order = || {
                let a_index = self.order_index(&a.view.account_id);
                let b_index = self.order_index(&b.view.account_id);
                let both_listed = a_index != usize::MAX && b_index != usize::MAX;
                let positions = if both_listed && self.policy.fallback_first {
                    b_index.cmp(&a_index)
                } else {
                    a_index.cmp(&b_index)
                };
                positions.then_with(|| a.view.account_id.cmp(&b.view.account_id))
            };
            if self.policy.strategy == AccountStrategy::Ordered {
                return order();
            }
            if matches!(
                self.policy.strategy,
                AccountStrategy::RoundRobin | AccountStrategy::Hybrid
            ) {
                // The account with the fewest runs in progress; among equals,
                // the one that was given work longest ago.
                let (a, b) = (&runs[&a.view.account_id], &runs[&b.view.account_id]);
                return (a.in_progress, a.last_admitted_ms)
                    .cmp(&(b.in_progress, b.last_admitted_ms))
                    .then_with(order);
            }
            if unmeasured {
                let room = |eval: &ColdEval| eval.last_resort().unwrap_or(0.0);
                return room(b).total_cmp(&room(a)).then_with(order);
            }
            let score = |eval: &ColdEval| eval.note.score.unwrap_or(f64::INFINITY);
            // A score that is not a number never outranks a numeric one,
            // whatever its sign bit; numbers compare by value. A partial
            // comparison that called NaN equal to everything made the order
            // depend on input position, and could make the sort panic.
            // Known headroom is preferred to an absent reading; absent accounts
            // remain available when no measured account can serve the request.
            a.view
                .quota
                .is_none()
                .cmp(&b.view.quota.is_none())
                .then_with(|| {
                    score(a)
                        .is_nan()
                        .cmp(&score(b).is_nan())
                        .then_with(|| score(a).total_cmp(&score(b)))
                        .then_with(|| {
                            self.order_index(&a.view.account_id)
                                .cmp(&self.order_index(&b.view.account_id))
                        })
                        .then_with(|| a.view.account_id.cmp(&b.view.account_id))
                })
        });
        let usual_best = eligible[0];
        // Among already eligible keys, spend expiring credit first. Taking
        // the first minimum preserves the usual ranking at equal expiries.
        let credit_pick = if self.context.credit_expiry_by_credential.is_empty() {
            None
        } else {
            eligible
                .iter()
                .filter_map(|&eval| {
                    let credential = eval.hard.credential_id.as_ref()?;
                    let credit = self.context.credit_expiry_by_credential.get(credential)?;
                    Some((eval, credit))
                })
                .min_by_key(|(_, credit)| credit.expires_at_ms)
        };
        let best = credit_pick.map_or(usual_best, |(eval, _)| eval);
        let mut chosen = (
            best.view,
            best.hard
                .credential_id
                .clone()
                .expect("eligible has a record"),
            if !floor_fallback {
                AdmitReason::ColdScored
            } else if unmeasured {
                AdmitReason::ColdUnmeasured
            } else if best
                .quota
                .as_ref()
                .is_some_and(QuotaEval::only_below_soft_floor)
            {
                AdmitReason::ColdBelowSoftFloor
            } else {
                AdmitReason::ColdBelowBrocaFloor
            },
        );
        if let Some(requested) = &self.request.requested_account {
            // Credit order does not change how the explicit request's score is judged.
            let best_score = usual_best.note.score.unwrap_or(f64::INFINITY);
            let note = self.requested_account(requested, &eligible, best_score);
            if let RequestedAccountNote::Honoured { .. } = note.0 {
                if let Some(pick) = note.1 {
                    chosen = (pick.0, pick.1, AdmitReason::RequestedAccount);
                }
            }
            self.explanation.requested_account = Some(note.0);
        }
        let pin_generation = previous.as_ref().map_or(1, |p| p.pin_generation + 1);
        let (view, credential_id, reason) = chosen;
        if reason != AdmitReason::RequestedAccount {
            self.explanation.credit_expiry = credit_pick.map(|(_, credit)| credit.clone());
        }
        let exact_request = reason == AdmitReason::RequestedAccount
            && matches!(
                self.request.requested_account,
                Some(AccountRef::CredentialId(_))
            );
        let local = (!exact_request && self.explanation.credit_expiry.is_none())
            .then(|| self.prefer_local_record(view, &credential_id))
            .flatten();
        self.admit(
            &view.account_id,
            local.unwrap_or(&credential_id),
            reason,
            AffinityOutcome::New {
                previous,
                pin_generation,
            },
            view.quota.as_ref(),
        )
    }

    fn may_request_account(&self) -> bool {
        self.policy
            .account_request_principals
            .contains(&self.request.principal)
    }

    /// `requested_account` is honoured only for principals granted
    /// `account_request`, and then only if the account is eligible and scores
    /// within the policy factor of the best.
    #[allow(clippy::type_complexity)]
    fn requested_account(
        &self,
        requested: &AccountRef,
        eligible: &[&ColdEval<'a>],
        best_score: f64,
    ) -> (RequestedAccountNote, Option<(&'a AccountView, String)>) {
        let ignored = |reason| (RequestedAccountNote::Ignored { reason }, None);
        if !self.may_request_account() {
            return ignored(RequestedAccountIgnored::NotGranted);
        }
        let Some((view, only_credential)) = self.resolve(requested) else {
            return ignored(RequestedAccountIgnored::NotEligible);
        };
        let Some(eval) = eligible
            .iter()
            .find(|eval| eval.view.account_id == view.account_id)
        else {
            return ignored(RequestedAccountIgnored::NotEligible);
        };
        let credential_id = match only_credential {
            Some(credential_id) => {
                let hard = self.hard_filters(view, Some(&credential_id));
                if !hard.reasons.is_empty() {
                    return ignored(RequestedAccountIgnored::NotEligible);
                }
                credential_id
            }
            None => eval
                .hard
                .credential_id
                .clone()
                .expect("eligible has a record"),
        };
        let score = eval.note.score.unwrap_or(f64::INFINITY);
        if score > self.policy.requested_account_factor * best_score {
            return ignored(RequestedAccountIgnored::OutsideFactor);
        }
        (
            RequestedAccountNote::Honoured {
                account_id: view.account_id.clone(),
            },
            Some((view, credential_id)),
        )
    }

    /// Step 6 "No candidate" precedence over the accounts that survived model
    /// reach and runner candidacy.
    fn no_candidate(&self, survivors: &[&ColdEval]) -> (RefusalCode, Option<u64>) {
        if survivors
            .iter()
            .all(|eval| eval.has_tier(ExclusionTier::Principal))
        {
            return (RefusalCode::AccountNotAuthorized, None);
        }
        let remaining: Vec<&ColdEval> = survivors
            .iter()
            .copied()
            .filter(|eval| !eval.has_tier(ExclusionTier::Principal))
            .collect();
        if remaining
            .iter()
            .all(|eval| eval.has_tier(ExclusionTier::Reauth))
        {
            return (RefusalCode::AccountReauthRequired, None);
        }
        let only_quota_unknown = |eval: &&ColdEval| {
            let mut reasons = eval.reasons().peekable();
            !eval.payable_credit
                && reasons.peek().is_some()
                && eval
                    .reasons()
                    .all(|reason| reason.tier() == ExclusionTier::QuotaUnknown)
        };
        if remaining.iter().any(only_quota_unknown) {
            let retry = retry_after_with_jitter(
                &self.request.conversation_key,
                self.policy.quota_unknown_retry_s as f64,
            );
            return (RefusalCode::AccountQuotaUnknown, Some(retry));
        }
        let retry = self.pool_retry_after(survivors);
        if remaining
            .iter()
            .any(|eval| eval.has_tier(ExclusionTier::Reserve))
        {
            return (RefusalCode::AccountPoolReserveLimited, Some(retry));
        }
        (RefusalCode::AccountPoolExhausted, Some(retry))
    }

    /// Until the first account can serve again, or the fallback when nothing
    /// says when that is. Only the windows and blocks that exclude an account
    /// count. A Retry-After hint is never a reset.
    fn pool_retry_after(&self, accounts: &[&ColdEval]) -> u64 {
        accounts
            .iter()
            .filter_map(|eval| {
                let fences = self.fences_for(&eval.view.account_id);
                super::recovery::account_reset_at(
                    &eval.note.exclusions,
                    eval.view,
                    fences.iter().copied(),
                    &self.model,
                )
            })
            .map(|reset| {
                let wait = super::recovery::ask_again_at(reset, self.now, self.policy) - self.now;
                if reset > self.now {
                    super::evidence::base_retry_after_s(wait) + self.policy.pool_retry_margin_s
                } else {
                    super::evidence::base_retry_after_s(wait)
                }
            })
            .min()
            .unwrap_or(self.policy.pool_retry_fallback_s)
    }

    fn admit(
        mut self,
        account_id: &str,
        credential_id: &str,
        reason: AdmitReason,
        affinity: AffinityOutcome,
        reading: Option<&QuotaReading>,
    ) -> Decision {
        self.explanation.credential_fence_probe = self
            .context
            .credential_probe_notes
            .get(credential_id)
            .cloned();
        // An account is evaluated with the login a new conversation would get.
        // A pin, an exact request or the preference for a local login can bind
        // another one, and the note names the login that is really used.
        let notes = &mut self.explanation.accounts;
        if !notes.iter().any(|note| {
            note.account_id == account_id && note.credential_id.as_deref() == Some(credential_id)
        }) {
            if let Some(note) = notes.iter_mut().find(|note| note.account_id == account_id) {
                note.credential_id = Some(credential_id.to_owned());
            }
        }
        let uses_paid_credits = self.charges_credit(account_id);
        if self.context.project_nonpayable && uses_paid_credits {
            // Renewal and fork deliberately bypass placement checks. They
            // still cannot keep their exact login once work on it would pay.
            let retry = if let Some(view) = self.view_for(account_id) {
                let eval = self.evaluate_cold(view);
                let retry = self.pool_retry_after(&[&eval]);
                self.explanation.accounts = vec![eval.note];
                Some(retry)
            } else {
                None
            };
            return refuse(self.explanation, RefusalCode::AccountPoolExhausted, retry);
        }
        let reason = if self.explanation.credential_fence_probe.is_some() {
            AdmitReason::CredentialFenceProbe
        } else if self.using_credits(account_id) {
            AdmitReason::PaidCredits
        } else {
            reason
        };
        let observed_at_ms = reading.and_then(|reading| reading.observed_at_ms);
        let band = age_band(observed_at_ms, self.now, self.policy)
            .ok()
            .map(|(band, _, _)| band);
        Decision {
            outcome: Outcome::Admit(Admission {
                account_id: account_id.to_string(),
                credential_id: credential_id.to_string(),
                reason,
                uses_paid_credits,
                affinity,
                request_bytes: self.request_bytes,
                request_bytes_estimated: self.explanation.request_bytes_estimated,
                quota_observed_at_ms: observed_at_ms,
                quota_age_band: band,
            }),
            explanation: self.explanation,
        }
    }
}

/// The share kept for a person's own chats, as callers see it: a reserve on the
/// weekly window. [`AccountNote::keep_free_percent`] tells it from routing's own.
fn kept_share_reason() -> ExclusionReason {
    ExclusionReason::BelowReserve {
        windows: vec![ApplicableWindow::SevenDay],
    }
}

/// The reply code a hard filter implies for a one-account decision (the
/// operator override), in the same order the pool derivation applies them.
fn hard_filter_code(reasons: &[ExclusionReason]) -> RefusalCode {
    let has = |tier| reasons.iter().any(|reason| reason.tier() == tier);
    if has(ExclusionTier::Reach) {
        RefusalCode::AccountSelectionUnsupported
    } else if has(ExclusionTier::Candidacy) {
        RefusalCode::AccountSelectionUnavailable
    } else if has(ExclusionTier::Principal) {
        RefusalCode::AccountNotAuthorized
    } else if has(ExclusionTier::Reauth) {
        RefusalCode::AccountReauthRequired
    } else {
        RefusalCode::AccountPoolExhausted
    }
}
