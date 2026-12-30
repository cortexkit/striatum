use super::super::allowance::AllowanceState;
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostRefusal {
    NoCoverage,
    Allowance { reset_at_ms: Option<EpochMs> },
    AwaitingReading { retry_at_ms: EpochMs },
}

pub struct CoveredDecision {
    pub decision: Decision,
    /// Earliest provider reset among logins removed by the allowance gate.
    /// Ordinary placement computes recovery for the remaining logins.
    pub allowance_reset_at_ms: Option<EpochMs>,
}

/// A missing entry means this exact account and credential are not covered.
/// Use a private roster so every branch of ordinary allocation, including a
/// final switch to a local copy, can only see credentials that passed the gate.
pub fn decide_without_extra_cost(
    request: &AccountRequest,
    state: &AllocatorState,
    now: EpochMs,
    context: &AllocationContext,
    allowance: impl Fn(&str, &str) -> Option<AllowanceState>,
) -> Result<Decision, CostRefusal> {
    decide_without_extra_cost_with_timing(request, state, now, context, allowance)
        .map(|covered| covered.decision)
}

pub fn decide_without_extra_cost_with_timing(
    request: &AccountRequest,
    state: &AllocatorState,
    now: EpochMs,
    context: &AllocationContext,
    allowance: impl Fn(&str, &str) -> Option<AllowanceState>,
) -> Result<CoveredDecision, CostRefusal> {
    let answer = |decision, allowance_reset_at_ms| CoveredDecision {
        decision,
        allowance_reset_at_ms,
    };
    let mut placement = context.clone();
    // At-limit openings otherwise tell ordinary placement to ignore quota.
    // The per-login gate independently checks their recovery.
    placement.at_limit.clear();
    let allocator = allocator(request, state, now, &placement, None);
    if !allocator.roster_usable() {
        let ordinary = decide_with_context(request, state, now, context);
        let decision = if ordinary.admission().is_some() {
            // An ordinary retained pin can outlive the roster. A restricted
            // grant still needs evidence for the login it would bind.
            refuse(
                ordinary.explanation,
                RefusalCode::AccountSelectionUnavailable,
                Some(ROSTER_RETRY_S),
            )
        } else {
            ordinary
        };
        return Ok(answer(decision, None));
    }
    let context = &placement;

    let mut has_covered = false;
    let mut has_eligible = false;
    let mut has_blocked = false;
    let mut has_uncovered = false;
    let mut earliest = None;
    let mut reading_retry = None;
    let kept_login = context
        .fork_parent
        .as_ref()
        .map(|parent| (parent.account_id.as_str(), parent.credential_id.as_str()))
        .or_else(|| {
            state
                .affinity
                .as_ref()
                .filter(|_| context.renewal || context.renewal_without_run)
                .map(|pin| (pin.account_id.as_str(), pin.credential_id.as_str()))
        });
    let in_scope = |account: &str, credential: &str| {
        if let Some(kept) = kept_login {
            return (account, credential) == kept;
        }
        state
            .operator_override
            .as_ref()
            .is_none_or(|target| match &target.target {
                AccountRef::AccountId(id) => account == id,
                AccountRef::CredentialId(id) => credential == id,
            })
    };
    let applicable = |account: &str, credential: &str| {
        in_scope(account, credential) && allocator.runner_lists(account, credential)
    };
    if let Some((account, credential)) = kept_login {
        if let Some(view) = allocator.views.iter().copied().find(|view| {
            view.account_id == account
                && view
                    .credentials
                    .iter()
                    .any(|row| row.credential_id == credential)
        }) {
            // Keeping a grant skips the checks for placing new work, but a
            // login the request cannot use must not be reported as a cost refusal.
            let hard = allocator.hard_filters(view, Some(credential));
            let code = if !hard.reaches {
                Some(RefusalCode::AccountSelectionUnsupported)
            } else if !hard.runner_listed {
                Some(RefusalCode::AccountSelectionUnavailable)
            } else if allocator.principal_excluded(credential) {
                Some(RefusalCode::AccountNotAuthorized)
            } else {
                None
            };
            if let Some(code) = code {
                return Ok(answer(refuse(allocator.explanation, code, None), None));
            }
        }
    }
    for view in &allocator.views {
        if !allocator.hard_filters(view, None).reaches {
            continue;
        }
        for record in &view.credentials {
            let id = record.credential_id.as_str();
            if !applicable(&view.account_id, id) {
                continue;
            }
            let answer = allowance(&view.account_id, id);
            has_covered |= answer.is_some();
            if record.needs_reauth || allocator.principal_excluded(id) {
                continue;
            }
            match answer {
                None => has_uncovered = true,
                Some(AllowanceState::Eligible) => has_eligible = true,
                Some(AllowanceState::Unknown) => has_blocked = true,
                Some(AllowanceState::AwaitingReading { retry_at_ms }) => {
                    has_blocked = true;
                    reading_retry = reading_retry.into_iter().chain(Some(retry_at_ms)).min();
                }
                Some(AllowanceState::Blocked { reset_at_ms }) => {
                    has_blocked = true;
                    earliest = earliest
                        .into_iter()
                        .chain(blocked_login_reset(&allocator, view, reset_at_ms))
                        .min();
                }
            }
        }
    }
    if !has_covered && has_uncovered {
        return Err(CostRefusal::NoCoverage);
    }
    if !has_eligible && has_blocked {
        if let Some(retry_at_ms) =
            reading_retry.filter(|retry| earliest.is_none_or(|at| *retry < at))
        {
            return Err(CostRefusal::AwaitingReading { retry_at_ms });
        }
        return Err(CostRefusal::Allowance {
            reset_at_ms: earliest,
        });
    }

    let mut trial = state.clone();
    if let Some(roster) = &mut trial.roster {
        for view in &mut roster.accounts {
            view.credentials.retain(|record| {
                let id = &record.credential_id;
                let answer = allowance(&view.account_id, id);
                in_scope(&view.account_id, id)
                    && if has_eligible {
                        applicable(&view.account_id, id)
                            && !record.needs_reauth
                            && !allocator.principal_excluded(id)
                            && answer == Some(AllowanceState::Eligible)
                    } else {
                        // Preserve ordinary candidacy, reauth and principal
                        // refusals; dropping the record would hide why it failed.
                        answer.is_some() || !has_covered
                    }
            });
        }
        if has_eligible {
            roster.accounts.retain(|view| !view.credentials.is_empty());
        }
    }
    let mut rejected = false;
    loop {
        let decision = decide_with_context(request, &trial, now, context);
        let Some(grant) = decision.admission() else {
            return if rejected {
                Err(CostRefusal::Allowance {
                    reset_at_ms: earliest,
                })
            } else {
                Ok(answer(decision, earliest))
            };
        };
        if has_eligible
            && !grant.uses_paid_credits
            && applicable(&grant.account_id, &grant.credential_id)
            && allowance(&grant.account_id, &grant.credential_id) == Some(AllowanceState::Eligible)
        {
            return Ok(answer(decision, None));
        }
        // The flag is computed by the allocator, independently of the
        // allowance evidence. When it would charge, try another account.
        let Some(roster) = &mut trial.roster else {
            break;
        };
        let before = roster.accounts.len();
        roster
            .accounts
            .retain(|view| view.account_id != grant.account_id);
        if roster.accounts.len() == before {
            break;
        }
        rejected = true;
    }
    Err(CostRefusal::Allowance {
        reset_at_ms: earliest,
    })
}

fn blocked_login_reset(
    allocator: &Allocator<'_>,
    view: &AccountView,
    allowance_reset_at_ms: Option<EpochMs>,
) -> Option<EpochMs> {
    let allowance_reset = allowance_reset_at_ms.filter(|at| *at > allocator.now)?;
    if allocator.context.route_fenced.contains(&view.account_id) {
        return None;
    }
    if allocator.context.renewal {
        // Live renewal is not new placement and ignores the ordinary reserve.
        return Some(allowance_reset);
    }
    let quota = allocator.evaluate_quota(view);
    let mut blockers = quota.reserve;
    blockers.retain(|reason| match reason {
        ExclusionReason::BelowBrocaFloor { .. } => false,
        ExclusionReason::PolicyFloor => !quota.soft_floor,
        _ => true,
    });
    if !allocator.context.finishes_work && allocator.inside_kept_share(view) {
        blockers.push(kept_share_reason());
    }
    if blockers.is_empty() {
        return Some(allowance_reset);
    }
    let placement_reset = super::super::recovery::account_reset_at(
        &blockers,
        view,
        std::iter::empty(),
        &allocator.model,
    )?;
    Some(allowance_reset.max(placement_reset))
}
