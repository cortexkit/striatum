use super::super::allowance::AllowanceState;
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostRefusal {
    NoCoverage,
    Allowance { reset_at_ms: Option<EpochMs> },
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
    let allocator = allocator(request, state, now, context, None);
    if !allocator.roster_usable() {
        let ordinary = decide_with_context(request, state, now, context);
        return Ok(if ordinary.admission().is_some() {
            // An ordinary retained pin can outlive the roster. A restricted
            // grant still needs evidence for the login it would bind.
            refuse(
                ordinary.explanation,
                RefusalCode::AccountSelectionUnavailable,
                Some(ROSTER_RETRY_S),
            )
        } else {
            ordinary
        });
    }

    let mut has_covered = false;
    let mut has_eligible = false;
    let mut has_blocked = false;
    let mut has_uncovered = false;
    let mut earliest = None;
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
                return Ok(refuse(allocator.explanation, code, None));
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
                Some(AllowanceState::Blocked { reset_at_ms }) => {
                    has_blocked = true;
                    earliest = earliest
                        .into_iter()
                        .chain(reset_at_ms.filter(|at| *at > now))
                        .min();
                }
            }
        }
    }
    if !has_covered && has_uncovered {
        return Err(CostRefusal::NoCoverage);
    }
    if !has_eligible && has_blocked {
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
    let mut placement = context.clone();
    // At-limit openings otherwise tell ordinary placement to ignore quota.
    // The per-login gate above has already checked their recovery.
    placement.at_limit.clear();
    loop {
        let decision = decide_with_context(request, &trial, now, &placement);
        let Some(grant) = decision.admission() else {
            return if rejected {
                Err(CostRefusal::Allowance {
                    reset_at_ms: earliest,
                })
            } else {
                Ok(decision)
            };
        };
        if has_eligible
            && !grant.uses_paid_credits
            && applicable(&grant.account_id, &grant.credential_id)
            && allowance(&grant.account_id, &grant.credential_id) == Some(AllowanceState::Eligible)
        {
            return Ok(decision);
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
