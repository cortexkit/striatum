//! Requests that keep a login instead of scoring a new account: a fork runs on
//! its granted parent's credential, a renewal on the one its work already uses.

use super::*;
use striatum_core::accounts::decision::ForkNote;
use striatum_core::accounts::{policy::ForkParent, Decision, Hold, HoldBasis, Outcome};

pub(super) fn hold_detail(params: &AccountForParams, mut detail: Value) -> Value {
    if params.fork_of.is_some() {
        detail["reason"] = json!("fork_parent_account_unavailable");
    }
    detail
}

/// Why the child's own decision can never use a listed login.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unqualified {
    /// Outside the decision's account class, or not serving the model.
    Class,
    /// The account's plan doesn't reach the requested model.
    ModelReach,
    /// Outside the decision's bound service tier or its allowed logins.
    Tier,
}

/// A request that keeps its login is refused, not held, when that exact login
/// can never serve its decision: waiting would not change the answer, and the
/// request never moves to another login.
pub(super) fn unqualified_refusal(
    params: &AccountForParams,
    credential_id: &str,
) -> Option<OpReply> {
    use cortexkit_role_routing::errors::AccountUnservableReason;
    let why = params.unqualified_logins.get(credential_id)?;
    checking("kept_login_unqualified");
    let reason = match why {
        Unqualified::Tier => AccountUnservableReason::BoundTierUnavailable,
        Unqualified::Class | Unqualified::ModelReach => AccountUnservableReason::NoEligibleAccount,
    };
    Some(unservable_refusal(
        reason,
        vec![credential_id.to_owned()],
        Vec::new(),
    ))
}

/// A kept login cannot switch to another credential when its billing changes.
pub(super) fn project_login_refusal(
    classes: Option<&ClassContext>,
    provider: &str,
    model: &str,
    credential: &str,
    now: i64,
    panel_spare: bool,
) -> Option<OpReply> {
    let classes = classes?;
    let fact = classes.fact_for(provider, model)?;
    let Some(row) = classes
        .credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == credential)
    else {
        return Some(admission::project_payment_unservable());
    };
    let covered = classes.subscription_covers(fact, credential);
    if !covered
        || crate::routing_v1::budget::pays_for_use(row.auth_method.as_deref(), false, || covered)
    {
        return Some(unservable_refusal(
            cortexkit_role_routing::errors::AccountUnservableReason::NoEligibleAccount,
            vec![credential.to_owned()],
            Vec::new(),
        ));
    }
    classes.payable_bought_credit(row, fact).map(|credit| {
        project_credit_refusal(
            [(classes.account_id(row), credential, credit)],
            now,
            panel_spare,
        )
    })
}

/// `None` when the renewed run has ended since `parsed` was judged to extend it.
/// Nothing was decided then, and the request has to be prepared as one without a
/// run: it may use fewer logins, and nothing may get it past a block.
pub(super) fn prepare_and_admit(
    mut parsed: AccountForParams,
    principal: &str,
    ctx: &Ctx<'_>,
    provider: String,
    request_fingerprint: String,
    finish: &mut Option<crate::routing_v1::accounts::AdmissionRecord>,
    limits: Option<&crate::routing_v1::resolved_limits::CallerBearingLimits>,
) -> Result<Option<OpReply>, OpReply> {
    let class = decision_class(&parsed)?;
    let project_nonpayable = parsed.decision.project_nonpayable();
    let priced = class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;
    let bound = BoundTier::prepare(&parsed, ctx, &provider)?;
    let tier = bound
        .as_ref()
        .map(|bound| bound.tier)
        .or(parsed.service_tier);
    refuse_unread_tier_inputs(&parsed, ctx, tier.as_ref().map(|tier| tier.as_str()))?;
    let model = parsed.model.as_str();
    let mut unqualified = BTreeMap::new();
    // Keep unavailable credentials in this roster. The allocator must stay on
    // the exact login, not silently choose a healthy sibling. Logins the
    // request's decision can never use are left out and remembered, so work on
    // one of them is refused instead.
    let mut roster = match &ctx.classes {
        Some(classes) => {
            let mut accounts = Vec::new();
            if let Some(fact) = classes.fact_for(&provider, model) {
                for row in classes.credentials.listed_credentials() {
                    // This roster preserves the exact login for a fork or a
                    // renewal. The writer checks its current billing first.
                    let mut view = classes.view(row, fact);
                    let unavailable = row.state != "active" || row.condition.is_some();
                    // A signed-out or conditioned login isn't in the serving
                    // index at all, so its class can't be judged until it is
                    // usable again; until then the allocator holds on it.
                    let why = if !unavailable && !classes.serves_decision_class(row, fact, priced) {
                        Some(Unqualified::Class)
                    } else if !unavailable && !view.model_reach.reaches(model) {
                        Some(Unqualified::ModelReach)
                    } else if bound.as_ref().is_some_and(|bound| !bound.supports(&row.id)) {
                        Some(Unqualified::Tier)
                    } else {
                        None
                    };
                    if let Some(why) = why {
                        unqualified.insert(row.id.clone(), why);
                        continue;
                    }
                    view.credentials[0].needs_reauth = unavailable;
                    accounts.push(view);
                }
            }
            RosterBuild {
                roster: Some(classes.roster(accounts)),
                context: json!({}),
            }
        }
        None if project_nonpayable => return Err(admission::project_payment_unservable()),
        None => {
            let mut roster = roster_for_model(ctx, &provider, Some(model));
            if let (Some(bound), Some(roster)) = (&bound, &mut roster.roster) {
                for account in &mut roster.accounts {
                    account.credentials.retain(|credential| {
                        let supported = bound.supports(&credential.credential_id);
                        if !supported {
                            unqualified.insert(credential.credential_id.clone(), Unqualified::Tier);
                        }
                        supported
                    });
                }
                roster
                    .accounts
                    .retain(|account| !account.credentials.is_empty());
            }
            roster
        }
    };
    parsed.unqualified_logins = unqualified;
    // The request runs on this login or not at all, so the level is judged for
    // it only. Another one with room must not decide it.
    let own_login = match (&parsed.fork_of, parsed.service_tier) {
        (_, None) => None,
        (Some(fork), Some(_)) => crate::account_state::published(ctx.store, ctx.now_ms)
            .and_then(|state| state.fork_login(ctx.store, principal, &fork.admission_id, &provider))
            .map_err(store_error)?,
        (None, Some(_)) => parsed.renewed_run.own_login().map(str::to_owned),
    };
    parsed.service_tier_chosen = prepare_service_tier(
        &mut parsed,
        ctx,
        &mut roster,
        class,
        None,
        &mut BTreeMap::new(),
        false,
        own_login.as_deref().map_or(OwnLogin::None, OwnLogin::Only),
    )?;
    parsed.continuation_input = Some(continuation::Inputs::prepare(
        &parsed,
        principal,
        ctx.classes.as_ref(),
        class,
    ));
    if let Some(pass) = &parsed.budget {
        pass.prepare_choice_commit(ctx.classes.as_ref());
    }
    let mut command_ctx = ctx.command_context();
    command_ctx.reply_limits =
        limits.and_then(|limits| limits.bind(parsed.decision.binding(), &provider, &parsed.model));
    let principal = principal.to_owned();
    let finish = finish.take();
    #[cfg(test)]
    super::admission::run_after_roster_hook(&parsed.admission_id);
    let budget = parsed.budget.clone();
    let outcome = crate::account_writer::execute_with_error(
        ctx.store,
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            let mut details = ServeDetails::default();
            let choice_probe = parsed
                .budget
                .as_ref()
                .is_some_and(|pass| pass.is_choice_probe());
            if !choice_probe
                && !parsed
                    .budget
                    .as_ref()
                    .is_some_and(|pass| pass.is_choice_commit())
            {
                tx.release_expired(command_ctx.now_ms)?;
                tx.release_expired_continuations(command_ctx.now_ms)?;
            }
            if let Some(pass) = &parsed.budget {
                pass.reset_exclusion_check();
                if !pass.is_choice_commit() {
                    pass.resolve_before_allocation(tx)?;
                }
                if let Some(record) = finish.as_ref().filter(|_| pass.at_choice_dispatch()) {
                    record.choice_dispatch_replay(
                        tx,
                        pass,
                        &principal,
                        &parsed.admission_id,
                        &parsed.decision,
                    )?;
                    details.public_replay_checked = true;
                }
            }
            if renewal::run_has_ended(tx, &parsed, &principal, &provider, command_ctx.now_ms) {
                return Ok(None);
            }
            let result = serve_with_details(
                tx,
                &command_ctx,
                &principal,
                &parsed,
                &provider,
                &roster,
                None,
                None,
                None,
                &request_fingerprint,
                &mut details,
            );
            let reply = match result {
                Err(error)
                    if parsed
                        .budget
                        .as_ref()
                        .is_some_and(|pass| pass.resolved_despite_veto()) =>
                {
                    return Ok(Some(admission_error(error)));
                }
                result => result?,
            };
            super::admission::check_plan_reply(&reply, &parsed)?;
            if parsed.budget.as_ref().is_some_and(|pass| {
                pass.at_choice_dispatch() || (choice_probe && reply.code().is_some())
            }) {
                return Err(crate::routing_v1::accounts::AdmissionError::Preview(
                    echo_requested_decision(
                        reply,
                        parsed.decision_id.as_deref(),
                        details.replayed_move,
                    ),
                ));
            }
            let reply = finish_reply(
                tx,
                reply,
                finish.as_ref(),
                command_ctx.now_ms,
                command_ctx.classes.as_ref(),
            )?;
            Ok(Some(echo_requested_decision(
                reply,
                parsed.decision_id.as_deref(),
                details.replayed_move,
            )))
        },
    );
    if let Some(pass) = &budget {
        pass.settle_resolution(&outcome);
    }
    Ok(outcome.unwrap_or_else(|error| Some(admission_error(error))))
}

pub(super) fn resolve(
    tx: &crate::account_state::AccountCommand<'_>,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
) -> RouteStateResult<Option<ForkParent>> {
    let Some(fork) = &params.fork_of else {
        return Ok(None);
    };
    // Live parents and their latest used continuation are read from memory.
    // Closed parents need one indexed admission lookup, plus one indexed
    // used-binding lookup only when the run moved to another account.
    let Some(parent) = tx.fork_parent(principal, &fork.admission_id, provider)? else {
        return Ok(None);
    };
    Ok(Some(ForkParent {
        admission_id: fork.admission_id.clone(),
        account_id: parent.account_id,
        credential_id: parent.credential_id,
        pin_id: parent.pin_id,
        pin_generation: parent.pin_generation,
        blocked_until_ms: None,
    }))
}

pub(super) fn apply_blocking_origins(
    parent: &mut ForkParent,
    origins: &[striatum_store::FenceRecheck],
    provider: &str,
    params: &AccountForParams,
    now: i64,
) -> Option<i64> {
    let mut claimed = false;
    parent.blocked_until_ms = origins
        .iter()
        .filter(|origin| {
            origin.kind != "account"
                && origin.kind != "principal"
                && origin.applies(
                    provider,
                    &parent.account_id,
                    &parent.credential_id,
                    &params.model,
                )
                && origin.due_at() > now
        })
        .map(|origin| {
            claimed |= origin.last_claimed_at.is_some();
            origin.due_at()
        })
        .max();
    // A fork blocked by an already-claimed origin needs its retry clock,
    // not the generic short retry for an unavailable parent.
    parent.blocked_until_ms.filter(|_| claimed)
}

pub(super) fn hold_after_lost_probe(
    mut decision: Decision,
    parent: &ForkParent,
    until: i64,
    now: i64,
) -> Decision {
    let seconds = (until.saturating_sub(now).max(0) as u64).div_ceil(1_000);
    decision.outcome = Outcome::Hold(Hold {
        account_id: parent.account_id.clone(),
        credential_id: parent.credential_id.clone(),
        pin_id: parent.pin_id.clone(),
        pin_generation: parent.pin_generation,
        reset_at_ms: until,
        base_retry_after_s: seconds,
        retry_after_s: seconds,
        basis: HoldBasis::ForkParentUnavailable,
    });
    if !matches!(decision.explanation.fork_of, Some(ForkNote::Refused { .. })) {
        decision.explanation.fork_of = Some(ForkNote::Refused {
            admission_id: parent.admission_id.clone(),
            reason: "refusal_backed_block".into(),
        });
    }
    decision
}
