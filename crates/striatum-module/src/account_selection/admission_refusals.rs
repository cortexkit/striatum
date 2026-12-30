//! Service-tier validation and admission refusals.
//! The explanations and retry hints use the same roster evidence for preflight and admission.

use super::admission::restricted_allocation;
use super::class_context::BoughtCredit;
use super::*;

pub(super) fn tier_candidate_matches(
    parsed: &AccountForParams,
    account: &AccountView,
    credential: &CredentialRecord,
) -> bool {
    tier_pair_matches(parsed, &account.account_id, &credential.credential_id)
}

pub(super) fn tier_pair_matches(
    parsed: &AccountForParams,
    account_id: &str,
    credential_id: &str,
) -> bool {
    parsed.offers_pair(account_id, credential_id)
        && parsed.requested_account.as_ref().is_none_or(|pin| {
            pin.account_id.as_ref().map_or_else(
                || {
                    pin.credential_id
                        .as_ref()
                        .is_none_or(|id| id == credential_id)
                },
                |id| id == account_id,
            )
        })
}

pub(super) fn service_tier_refusal_detail(
    params: &AccountForParams,
    reason: &str,
    retry_after_ms: Option<u64>,
) -> Value {
    let exclusions: Vec<_> = params
        .candidates
        .iter()
        .flat_map(|candidates| &candidates.accounts)
        .map(|candidate| json!({"account_id": candidate.account_id, "reason": reason}))
        .collect();
    let mut detail = json!({
        "code": "account_selection_unavailable",
        "retry_after_s": retry_after_ms.map(|ms| ms.div_ceil(1_000)),
        "decision_id": params.model_decision_id,
        "exclusions": exclusions,
    });
    if let Some(wait) = retry_after_ms {
        detail["retry_after_ms"] = json!(wait);
    }
    detail
}

pub(super) fn unservable_refusal(
    reason: cortexkit_role_routing::errors::AccountUnservableReason,
    offered: Vec<String>,
    eligible: Vec<String>,
) -> OpReply {
    let refusal =
        cortexkit_role_routing::errors::Refusal::account_unservable(reason, offered, eligible);
    OpReply::typed(
        refusal.code.as_str(),
        refusal.message,
        json!(refusal.detail),
    )
}

pub(super) fn disjoint_candidates_refusal(
    params: &AccountForParams,
    ctx: &Ctx<'_>,
    roster: &RosterBuild,
    class: striatum_core::accounts::AllowedAccountClass,
) -> Option<OpReply> {
    disjoint_candidates_refusal_scoped(params, ctx, roster, class, |_| true)
}

fn disjoint_candidates_refusal_scoped(
    params: &AccountForParams,
    ctx: &Ctx<'_>,
    roster: &RosterBuild,
    class: striatum_core::accounts::AllowedAccountClass,
    in_scope: impl Fn(&str) -> bool,
) -> Option<OpReply> {
    let candidates = params.offered()?;
    if roster
        .roster
        .iter()
        .flat_map(|r| &r.accounts)
        .any(|account| {
            account.credentials.iter().any(|credential| {
                candidates.accounts.iter().any(|candidate| {
                    candidate.account_id == account.account_id
                        && candidate.credential_id == credential.credential_id
                })
            })
        })
    {
        return None;
    }
    let classes = ctx.classes.as_ref()?;
    let eligible_rows: Vec<_> = classes
        .facts()
        .filter(|fact| {
            fact.provider_id == normalize(&params.provider) && fact.model_id == params.model
        })
        .flat_map(|fact| {
            classes.eligible_rows(
                classes
                    .request_class(
                        fact,
                        class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly,
                        params.decision.project_nonpayable(),
                    )
                    .rows,
                fact,
            )
        })
        .filter(|row| in_scope(&row.id))
        .collect();
    let eligible: BTreeSet<_> = eligible_rows.iter().map(|row| row.id.clone()).collect();
    // Temporary exclusions are not a disagreement with the runner's list.
    if eligible.is_empty()
        || candidates
            .accounts
            .iter()
            .any(|candidate| eligible.contains(&candidate.credential_id))
    {
        return None;
    }
    let accounts: BTreeSet<_> = eligible_rows
        .iter()
        .map(|row| classes.account_id(row))
        .collect();
    crate::account_refusal_log::allocator_refusal(&json!({"exclusions":
        accounts.into_iter().map(|account| json!({
            "account_id":account, "reason":"not_in_runner_candidates",
        })).collect::<Vec<_>>()
    }));
    Some(because(
        "candidates_filter",
        unservable_refusal(
            cortexkit_role_routing::errors::AccountUnservableReason::CandidatesDisjoint,
            candidates
                .accounts
                .iter()
                .map(|candidate| candidate.credential_id.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            eligible.into_iter().collect(),
        ),
    ))
}

pub(super) fn bound_service_tier_refusal(_params: &AccountForParams) -> OpReply {
    checking("bound_service_tier");
    let mut refusal = cortexkit_role_routing::errors::Refusal::account_unservable(
        cortexkit_role_routing::errors::AccountUnservableReason::BoundTierUnavailable,
        vec![],
        vec![],
    );
    refusal.message = "No account can serve this routing decision's service tier any more, and a bound decision never steps down to a lower tier. Ask routing for a new decision.".into();
    OpReply::typed(
        refusal.code.as_str(),
        refusal.message,
        json!(refusal.detail),
    )
}

pub(super) fn roster_has_tier_candidate(roster: &RosterBuild, params: &AccountForParams) -> bool {
    roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .any(|account| {
            account
                .credentials
                .iter()
                .any(|credential| tier_candidate_matches(params, account, credential))
        })
}

pub(super) fn prepare_service_tier(
    parsed: &mut AccountForParams,
    ctx: &Ctx<'_>,
    roster: &mut RosterBuild,
    class: striatum_core::accounts::AllowedAccountClass,
    held_until: Option<i64>,
    route_fenced: &mut BTreeMap<String, i64>,
    continuing: bool,
    own_login: OwnLogin<'_>,
) -> Result<Option<cortexkit_role_routing::service_tier::ServiceTier>, OpReply> {
    use cortexkit_role_routing::service_tier::{fallback, ServiceTier};
    let bound = parsed
        .decision
        .get()
        .map_err(store_error)?
        .and_then(|decision| decision.facts().service_tier.as_ref());
    // prepare_roster already revalidated the decision's tier and allowed
    // credentials. Do not step down or re-rank that stored credential set.
    if let Some(bound) = bound {
        let tier = ServiceTier::parse(&bound.tier).ok_or_else(|| {
            unservable_refusal(
                cortexkit_role_routing::errors::AccountUnservableReason::StoredStateInvalid,
                vec![],
                vec![],
            )
        })?;
        if !tier.is_standard() && !roster_has_tier_candidate(roster, parsed) {
            // No account left can serve the tier, but some are only held
            // out for a while: wait for them, as a lost probe does.
            if let Some(until) = held_until {
                return Err(because(
                    "route_fence",
                    lost_probe_refusal(until, ctx.now_ms, Value::Null, json!([])),
                ));
            }
            return Err(bound_service_tier_refusal(parsed));
        }
        return Ok((!tier.is_standard() || parsed.service_tier.is_some()).then_some(tier));
    }
    let Some(requested) = parsed.service_tier else {
        return Ok(None);
    };
    if requested.is_exact_only() {
        if parsed.model_decision_id.is_some() {
            // A decision without a stored non-Standard level cannot start
            // using a new exact level at admission time.
            return Err(bound_service_tier_refusal(parsed));
        }
        return prepare_exact_service_tier(
            parsed,
            ctx,
            roster,
            class,
            route_fenced,
            requested,
            continuing,
        )
        .map(Some);
    }
    let provider = normalize(&parsed.provider);
    let model = parsed.model.as_str();
    let priced = class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;
    let included_logins = ctx
        .classes
        .as_ref()
        .filter(|_| parsed.cost_restriction.is_some() && !requested.is_standard())
        .map(|classes| restricted_tier_logins(classes, parsed, roster, route_fenced, priced));
    for tier in fallback(requested).filter(|tier| !tier.is_standard()) {
        let Some(mut classes) = ctx.classes.clone() else {
            continue;
        };
        if included_logins.is_some() {
            classes.opened.clone_from(&parsed.opened);
        }
        let mut facts: Vec<_> = classes
            .facts()
            .filter(|fact| fact.provider_id == provider && fact.model_id == model)
            .cloned()
            .collect();
        let registry = classes.runner_registry();
        let runners: Vec<_> = registry
            .policies()
            .into_iter()
            .filter(|runner| runner.module == parsed.caller.runner)
            .collect();
        classes.apply_service_tier_for_logins(
            &mut facts,
            tier.as_str(),
            &runners,
            &registry,
            priced,
            own_login,
            // A limit doesn't change the level of a run that goes on.
            parsed.extends_running_work(),
            included_logins.as_ref(),
        );
        let allowed = classes.service_tier_accounts(&provider, model);
        let eligible = |account: &AccountView, credential: &CredentialRecord| {
            !route_fenced.contains_key(&account.account_id)
                && allowed.contains(&credential.credential_id)
                && tier_candidate_matches(parsed, account, credential)
        };
        if roster.roster.as_ref().is_some_and(|roster| {
            roster.accounts.iter().any(|account| {
                account
                    .credentials
                    .iter()
                    .any(|credential| eligible(account, credential))
            })
        }) {
            if let Some(roster) = &mut roster.roster {
                for account in &mut roster.accounts {
                    account
                        .credentials
                        .retain(|credential| allowed.contains(&credential.credential_id));
                }
                roster
                    .accounts
                    .retain(|account| !account.credentials.is_empty());
            }
            return Ok(Some(tier));
        }
    }
    Ok(Some(ServiceTier::Standard))
}

/// A faster tier can narrow the roster only when an offered login has included
/// allowance for it. The writer still checks the chosen roster against live blocks.
fn restricted_tier_logins(
    classes: &ClassContext,
    params: &AccountForParams,
    roster: &RosterBuild,
    fenced: &BTreeMap<String, i64>,
    priced: bool,
) -> BTreeSet<String> {
    use striatum_core::accounts::allowance::AllowanceState;

    let provider = normalize(&params.provider);
    let model = params.model.as_str();
    let Some(fact) = classes.fact_for(&provider, model) else {
        return BTreeSet::new();
    };
    let offered: BTreeSet<_> = roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .filter(|account| !fenced.contains_key(&account.account_id))
        .flat_map(|account| {
            account.credentials.iter().filter_map(|record| {
                (!record.needs_reauth && tier_candidate_matches(params, account, record))
                    .then_some((account.account_id.as_str(), record.credential_id.as_str()))
            })
        })
        .collect();
    let mut inputs = classes.allocation_context(&provider, model);
    inputs.at_limit.clone_from(&params.opened.at_limit);
    let pool = admission::request_pool(params.pool.as_deref(), &provider, model);
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    );
    let blocks = class_context::AllowanceBlocks {
        fences: classes.fences.get(&provider).map_or(&[], Vec::as_slice),
        rechecks: &classes.rechecks,
        principal: None,
        admission_id: Some(&params.admission_id),
        size_class: Some(i64::from(size)),
        at_limit_opened_at: params.opened.at_limit_opened_at,
        continuation_wall: None,
    };
    classes
        .nothing_extra_allocation_class(fact, priced)
        .rows
        .into_iter()
        .filter(|row| {
            offered.contains(&(classes.account_id(row), row.id.as_str()))
                && classes
                    .nothing_extra_allowance_with(row, fact, pool.as_deref(), &inputs, &blocks)
                    .state
                    == AllowanceState::Eligible
        })
        .map(|row| row.id.clone())
        .collect()
}

fn prepare_exact_service_tier(
    params: &AccountForParams,
    ctx: &Ctx<'_>,
    roster: &mut RosterBuild,
    class: striatum_core::accounts::AllowedAccountClass,
    fenced: &mut BTreeMap<String, i64>,
    tier: cortexkit_role_routing::service_tier::ServiceTier,
    continuing: bool,
) -> Result<cortexkit_role_routing::service_tier::ServiceTier, OpReply> {
    use cortexkit_role_routing::errors::AccountUnservableReason;

    let Some(classes) = ctx.classes.as_ref().filter(|classes| {
        crate::service_tiers::unobserved_account_input(&classes.credentials).is_none()
            && !crate::routing_v1::runners::tier_view_unknown(
                &classes.credentials,
                &params.caller.runner,
                ctx.now_ms,
            )
    }) else {
        return Err(because("service_tier_input_unobserved", OpReply::typed(
            "account_selection_unavailable",
            "Routing hasn't loaded the inputs needed to judge this service tier. Retry in 3 seconds.",
            service_tier_refusal_detail(params, "service_tier_inputs_unobserved", Some(3_000)),
        )));
    };
    let provider = normalize(&params.provider);
    let model = params.model.as_str();
    let priced = class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;
    let supported = classes
        .fact_for(&provider, model)
        .map_or_else(BTreeSet::new, |fact| {
            classes.accounts_supporting_tier(fact, tier.as_str(), &params.caller.runner, priced)
        });
    let offered = |account: &AccountView| {
        account
            .credentials
            .iter()
            .any(|credential| tier_candidate_matches(params, account, credential))
    };

    if !supported.is_empty() {
        // Only a supporting credential can justify a retry for an exact tier.
        let offered_supporting_accounts: BTreeSet<_> = classes
            .credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                supported.contains(&row.id)
                    && tier_pair_matches(params, classes.account_id(row), &row.id)
            })
            .map(|row| classes.account_id(row).to_owned())
            .collect();
        fenced.retain(|account, _| offered_supporting_accounts.contains(account));
        if let Some(roster) = &mut roster.roster {
            for account in &mut roster.accounts {
                account
                    .credentials
                    .retain(|credential| supported.contains(&credential.credential_id));
            }
            roster
                .accounts
                .retain(|account| !account.credentials.is_empty());
        }
        if roster
            .roster
            .iter()
            .flat_map(|roster| &roster.accounts)
            .any(offered)
        {
            return Ok(tier);
        }
    } else if roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .any(|account| !fenced.contains_key(&account.account_id) && offered(account))
    {
        if continuing {
            return Err(bound_service_tier_refusal(params));
        }
        return Err(unservable_refusal(
            AccountUnservableReason::RequestedTierUnavailable,
            vec![],
            vec![],
        ));
    }

    let in_scope = |id: &str| supported.is_empty() || supported.contains(id);
    if let Some(reply) = route_fence_refusal(roster, fenced, params, ctx.now_ms, Some(classes)) {
        return Err(because("route_fence", reply));
    }
    if let Some(reply) = empty_roster_refusal_scoped(
        classes,
        &provider,
        model,
        priced,
        fenced,
        ctx.now_ms,
        Some(params),
        in_scope,
    ) {
        return Err(reply);
    }
    if let Some(reply) = disjoint_candidates_refusal_scoped(params, ctx, roster, class, in_scope) {
        return Err(reply);
    }
    Err(unservable_refusal(
        AccountUnservableReason::NoEligibleAccount,
        vec![],
        vec![],
    ))
}

/// The refusal for a request every account it could use is route-fenced on:
/// `account_pool_exhausted`, timed by the earliest next check among them.
/// Only one request may claim that check; the retry time is not an expiry.
pub(super) fn route_fence_refusal(
    roster: &RosterBuild,
    fenced: &BTreeMap<String, i64>,
    params: &AccountForParams,
    now: i64,
    classes: Option<&ClassContext>,
) -> Option<OpReply> {
    let wanted = |account: &str| {
        params.offered().is_none_or(|candidates| {
            candidates
                .accounts
                .iter()
                .any(|candidate| candidate.account_id == account)
        })
    };
    if roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .filter(|view| !fenced.contains_key(&view.account_id))
        .any(|view| {
            params.offered().is_none_or(|candidates| {
                candidates.accounts.iter().any(|candidate| {
                    candidate.account_id == view.account_id
                        && view
                            .credentials
                            .iter()
                            .any(|credential| credential.credential_id == candidate.credential_id)
                })
            })
        })
    {
        return None;
    }
    let wanted_fences = fenced.iter().filter(|(account, _)| wanted(account));
    let until = wanted_fences.clone().map(|(_, until)| *until).min()?;
    let retry_after_s = u64::try_from(until.saturating_sub(now))
        .unwrap_or(0)
        .div_ceil(1000);
    // One entry per account, not per credential: an account's deadline can
    // combine fences on several of its credentials, so no single credential
    // would be the right one to name.
    let exclusions: Vec<_> = wanted_fences
        .map(|(account_id, reset_at_ms)| {
            json!({"account_id": account_id, "reason": "route_fenced", "reset_at_ms": reset_at_ms})
        })
        .collect();
    let mut detail = json!({
        "code": "account_pool_exhausted",
        "retry_after_s": retry_after_s,
        "decision_id": null,
        "exclusions": exclusions,
        "reset_at_ms": until,
    });
    let window = classes.and_then(|classes| {
        limit_window::earliest(
            fenced
                .iter()
                .filter(|(account, at)| wanted(account) && **at == until)
                .map(|(account, _)| {
                    (
                        Some(until),
                        classes.fenced_window(
                            &params.provider,
                            &params.model,
                            roster.context["priced_per_token"]
                                .as_bool()
                                .unwrap_or(false),
                            account,
                            until,
                            Some(params),
                        ),
                    )
                }),
        )
    });
    let unoffered: Vec<_> = roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .filter(|view| !fenced.contains_key(&view.account_id) && !wanted(&view.account_id))
        .collect();
    if !unoffered.is_empty() {
        // The retry belongs to the offered accounts, not the whole route.
        // Credential ids (vault row names, not secrets) identify which eligible
        // accounts the runner left out of its candidates.
        let credentials: BTreeSet<_> = unoffered
            .iter()
            .flat_map(|view| &view.credentials)
            .map(|credential| &credential.credential_id)
            .collect();
        detail["eligible_accounts_not_offered"] = json!({
            "count": unoffered.len(), "credential_ids": credentials,
        });
    }
    let reply = OpReply::typed(
        "account_pool_exhausted",
        format!(
            "a failed report closed {}/{} on every account this request may use until {}",
            params.provider,
            params.model,
            rfc3339(until)
        ),
        detail,
    );
    Some(limit_window::pool_reply(
        reply,
        window,
        &params.provider,
        now,
    ))
}

/// The answer to a request that lost a probe race, or whose accounts are
/// held out for a while, and was admitted nowhere: the timed
/// `account_pool_exhausted`, at `until` (the earliest time one of them may
/// return). Never an untimed code, which a runner would read as a missing
/// login or a decision to replace.
pub(super) fn lost_probe_refusal(
    until: i64,
    now: i64,
    decision_id: Value,
    exclusions: Value,
) -> OpReply {
    let retry_after_s = u64::try_from(until.saturating_sub(now))
        .unwrap_or(0)
        .div_ceil(1000);
    OpReply::typed(
        "account_pool_exhausted",
        format!(
            "no account admitted: the accounts this request needs are held until {}",
            rfc3339(until)
        ),
        json!({
            "code": "account_pool_exhausted",
            "retry_after_s": retry_after_s,
            "decision_id": decision_id,
            "exclusions": exclusions,
            "reset_at_ms": until,
        }),
    )
}

fn bought_credit_exclusion(account: &str, credential: &str, credit: BoughtCredit) -> Value {
    let mut row = json!({"account_id":account, "credential_id":credential,
        "reason":"bought_credit_withheld", "reset_at_ms":credit.plan_pays_again_at});
    if credit.unread {
        row["quota"] = json!("unknown");
    }
    row
}

fn project_credit_evidence(mut credit: BoughtCredit, now: i64) -> BoughtCredit {
    credit.plan_pays_again_at = credit
        .plan_pays_again_at
        .filter(|reset| !credit.unread && *reset > now);
    credit
}

fn project_credit_retry(reset: i64, now: i64) -> i64 {
    // Keep the provider's actual reset on each exclusion. Only the time
    // routing asks the caller to check again is subject to the quota interval.
    reset.min(now.saturating_add(striatum_core::fence_lifetimes::QUOTA_FENCE_RECHECK_MS))
}

fn pool_exhausted_detail(until: Option<i64>, exclusions: &[Value], now: i64) -> Value {
    let retry = until
        .filter(|at| *at > now)
        .map(|at| at.abs_diff(now).div_ceil(1000));
    json!({"code":"account_pool_exhausted", "retry_after_s":retry,
        "decision_id":null, "exclusions":exclusions})
}

fn project_credit_reply(
    exclusions: &[Value],
    unread: bool,
    reset: Option<i64>,
    now: i64,
    panel_spare: bool,
) -> OpReply {
    checking("bought_credit_withheld");
    let until = reset.map(|reset| project_credit_retry(reset, now));
    let mut detail = pool_exhausted_detail(until, exclusions, now);
    if let Some(until) = until {
        detail["reset_at_ms"] = json!(until);
    }
    let message = if panel_spare && unread {
        "Usage Limits has no confirmed reading of the key's included balance. The spare seat cannot use bought credit."
    } else if panel_spare {
        "Bought credit would pay for the next request, but the spare seat cannot use it."
    } else if unread {
        "Usage Limits has no confirmed reading of the key's included balance. This project's routing decision does not permit bought credit."
    } else {
        "Bought credit would pay for the next request, but this project's routing decision does not permit it."
    };
    OpReply::typed("account_pool_exhausted", message, detail)
}

pub(super) fn project_credit_refusal<'a>(
    logins: impl IntoIterator<Item = (&'a str, &'a str, BoughtCredit)>,
    now: i64,
    panel_spare: bool,
) -> OpReply {
    let mut unread = true;
    let mut reset = None;
    let exclusions = logins
        .into_iter()
        .map(|(account, credential, credit)| {
            let credit = project_credit_evidence(credit, now);
            unread &= credit.unread;
            reset = reset.into_iter().chain(credit.plan_pays_again_at).min();
            bought_credit_exclusion(account, credential, credit)
        })
        .collect::<Vec<_>>();
    project_credit_reply(&exclusions, unread, reset, now, panel_spare)
}

pub(super) fn project_credit_roster_refusal(
    classes: &ClassContext,
    provider: &str,
    params: &AccountForParams,
    priced: bool,
    bound: Option<&BoundTier>,
    now: i64,
) -> Option<OpReply> {
    let fact = classes.fact_for(provider, &params.model)?;
    let offered: Vec<_> = classes
        .request_class(fact, priced, true)
        .rows
        .into_iter()
        .filter_map(|row| {
            let account = classes.account_id(row);
            (params.offers_pair(account, &row.id)
                && bound.is_none_or(|bound| bound.supports(&row.id)))
            .then_some((account, row))
        })
        .map(|(account, row)| {
            classes
                .payable_bought_credit(row, fact)
                .map(|credit| (account, row.id.as_str(), credit))
        })
        .collect::<Option<_>>()?;
    (!offered.is_empty())
        .then(|| project_credit_refusal(offered, now, params.decision.panel_spare_nonpayable()))
}

/// The contract code for an empty eligible roster with class-aware routing.
/// A route fence that closed every usable account is already answered as
/// `account_pool_exhausted` by `route_fence_refusal`. What remains is split
/// by cause, because Broca classes `account_not_authorized` as an auth
/// failure and pauses the worker: an account limit must never use it.
/// - An unknown provider is a caller error (`invalid_request`), not a login.
/// - No serving credential for the payment class at all needs a login
///   (`auth_required`).
/// - Every remaining credential excluded by a fence (a billing or
///   entitlement credential fence, a route fence, or quota exhaustion) is an
///   account limit (`account_pool_exhausted`), with `reset_at_ms` when any
///   fence or window names a known reset and without it otherwise.
/// - Every remaining credential excluded by operator policy for this request
///   (model or account eligibility, or the size band) is one the caller may
///   not use (`account_not_authorized`).
/// When causes mix, the most recoverable wins: `account_pool_exhausted`
/// beats `account_not_authorized`.
/// Return `None` when serving credentials exist but the calling model-execution
/// module offers none of them in its candidate list. The allocator preserves
/// that disagreement as permanent `account_unservable`, rather than requiring sign-in.
pub(super) fn empty_roster_refusal(
    classes: &ClassContext,
    provider: &str,
    model: &str,
    priced: bool,
    fenced: &BTreeMap<String, i64>,
    now: i64,
    params: Option<&AccountForParams>,
) -> Option<OpReply> {
    empty_roster_refusal_scoped(
        classes,
        provider,
        model,
        priced,
        fenced,
        now,
        params,
        |_| true,
    )
}

pub(super) fn empty_roster_refusal_scoped(
    classes: &ClassContext,
    provider: &str,
    model: &str,
    priced: bool,
    fenced: &BTreeMap<String, i64>,
    now: i64,
    params: Option<&AccountForParams>,
    in_scope: impl Fn(&str) -> bool,
) -> Option<OpReply> {
    let untimed = |code: &str, message: String, exclusions: &[Value]| {
        Some(OpReply::typed(
            code,
            message,
            json!({
                "code": code,
                "retry_after_s": null,
                "decision_id": null,
                "exclusions": exclusions,
            }),
        ))
    };
    let exhausted = |until: Option<i64>, exclusions: &[Value], window: Option<&str>| {
        let until = until.filter(|until| *until > now);
        let mut detail = pool_exhausted_detail(until, exclusions, now);
        detail["reset_at_ms"] = json!(until);
        if let Some(window) = window {
            detail["limit_window"] = json!(window);
        }
        Some(OpReply::typed(
            "account_pool_exhausted",
            "Routing found no usable account among the offered credentials. Each one is listed in exclusions with its reason and, where it has one, when it can be tried again.",
            detail,
        ))
    };
    // A login may be missing, or the last list from the vault may be too
    // old to use. Only a current list justifies sign-in advice.
    let missing_login = |empty_class: bool, exclusions: &[Value]| {
        use crate::causes::{self, accounts, common};
        let mut reply = untimed(
            "auth_required",
            format!("routing selects no accounts for provider `{provider}`"),
            exclusions,
        )?;
        if let Ok(at) = u64::try_from(now) {
            if classes.credentials.can_confirm_missing_login(at) {
                let definition = if empty_class
                    && params.is_some_and(|p| !p.moves_a_run())
                    && classes.credentials.confirmed_empty_model_listing(at)
                {
                    &common::LOGINS_MISSING
                } else {
                    &accounts::LOGIN_NEEDED
                };
                if let OpReply::Error { detail, .. } = &mut reply {
                    *detail = causes::attach_to_detail(
                        detail.take(),
                        common::single(definition).as_ref(),
                    );
                }
            }
        }
        Some(reply)
    };
    let fact = classes.fact_for(provider, model);
    if params.is_some_and(|params| {
        restricted_allocation::only_metered_offers(classes, provider, params, &in_scope)
    }) {
        return Some(restricted_allocation::admission_refusal(
            striatum_core::accounts::CostRefusal::NoCoverage,
            now,
        ));
    }
    let project_nonpayable = params.is_some_and(|params| params.decision.project_nonpayable());
    let route_class = fact.map(|fact| classes.request_class(fact, priced, project_nonpayable));
    let paid_rows = if params.is_some_and(|params| params.model_decision_id.is_none())
        && route_class.as_ref().is_some_and(|class| class.subscription)
    {
        // Paid pools borrow the catalog model but keep their own provider id.
        // Their keys need the same spending decision as direct provider keys.
        classes
            .facts()
            .filter(|fact| {
                fact.model_id == model
                    && (fact.provider_id == provider
                        || classes
                            .catalog
                            .targets
                            .get(&fact.provider_id)
                            .is_some_and(|target| target == provider))
            })
            .flat_map(|fact| classes.class(fact, true).rows)
            .collect()
    } else {
        Vec::new()
    };
    let class_rows = route_class.map_or_else(Vec::new, |class| class.rows);
    let mut exclusions = Vec::new();
    if let Some(candidates) = params.and_then(AccountForParams::offered) {
        for candidate in &candidates.accounts {
            let row = classes
                .credentials
                .listed_credentials()
                .iter()
                .find(|row| row.id == candidate.credential_id);
            let reason = match row {
                None => Some("unknown_credential"),
                Some(row)
                    if !paid_rows.iter().any(|paid| paid.id == row.id)
                        && !crate::broca_credentials::credential_providers(
                            row,
                            &classes.catalog.auth,
                        )
                        .iter()
                        .any(|mapped| mapped == provider) =>
                {
                    Some("wrong_provider")
                }
                Some(row) if classes.account_id(row) != candidate.account_id => {
                    Some("account_id_mismatch")
                }
                Some(row) if !class_rows.iter().any(|allowed| allowed.id == row.id) => {
                    Some(if paid_rows.iter().any(|paid| paid.id == row.id) {
                        "routing_decision_required"
                    } else {
                        "not_in_account_class"
                    })
                }
                Some(_) => None,
            };
            if let Some(reason) = reason {
                exclusions.push(json!({"account_id":candidate.account_id,
                    "credential_id":candidate.credential_id, "reason":reason}));
            }
        }
        // Waiting or signing in cannot authorize spending. When the runner
        // offers only paid keys outside the subscription class, it must ask
        // for a selection decision before retrying the admission.
        if !candidates.accounts.is_empty()
            && exclusions.len() == candidates.accounts.len()
            && exclusions
                .iter()
                .all(|exclusion| exclusion["reason"] == "routing_decision_required")
        {
            return Some(because("routing_decision_required", OpReply::typed(
                "invalid_request",
                "A paid key on a model a subscription serves needs a routing decision; select with a pin first, then send its decision_id.",
                json!({"field":"decision_id", "exclusions":exclusions}),
            )));
        }
    }
    if fact.is_none() {
        // Missing model credentials only imply sign-in when the provider is
        // known. Credential-provider mappings also name routing-only aliases
        // and gateways without their own catalog model rows.
        let known_provider = classes.catalog.auth.contains(provider)
            || classes.catalog.targets.contains_key(provider)
            || classes.facts().any(|fact| fact.provider_id == provider)
            || classes.credentials.listed_credentials().iter().any(|row| {
                row.categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
                    && crate::broca_credentials::credential_providers(row, &classes.catalog.auth)
                        .iter()
                        .any(|mapped| mapped == provider)
            });
        if !known_provider {
            checking("unknown_provider");
            let providers: BTreeSet<_> = classes
                .facts()
                .filter(|fact| fact.model_id == model)
                .map(|fact| fact.provider_id.as_str())
                .collect();
            let mut message = format!("Routing does not know provider `{provider}`.");
            if providers.len() == 1 {
                let suggested = providers.first().unwrap();
                message.push_str(&format!(
                    " Model `{model}` is served by provider `{suggested}`; use that provider id."
                ));
            }
            return Some(OpReply::typed(
                "invalid_request",
                message,
                json!({"field": "provider"}),
            ));
        }
        checking("missing_model_credentials");
        return missing_login(false, &exclusions);
    }
    let rows = class_rows;
    if rows.is_empty() {
        checking("missing_class_credentials");
        return missing_login(true, &exclusions);
    }
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|row| {
            in_scope(&row.id)
                && params.is_none_or(|params| {
                    params.offers_pair(classes.account_id(row), &row.id)
                        && params
                            .bound_tier
                            .as_ref()
                            .is_none_or(|bound| bound.supports(&row.id))
                })
        })
        .collect();
    if rows.is_empty() {
        return None;
    }
    let tokens = params.map_or(0, |params| {
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4))
    });
    let size_class = striatum_core::accounts::input_size_class(tokens);
    let mut fenced_cause = false;
    let mut withheld_credit = Vec::new();
    let mut row_resets: Vec<Option<i64>> = Vec::new();
    let mut windows = Vec::new();
    let mut credential_causes = Vec::new();
    for row in &rows {
        let credit = fact
            .filter(|_| project_nonpayable)
            .and_then(|fact| classes.payable_bought_credit(row, fact))
            .or_else(|| classes.withheld_credit.get(&row.id).copied());
        if let Some(credit) = credit {
            let credit = if project_nonpayable {
                project_credit_evidence(credit, now)
            } else {
                credit
            };
            exclusions.push(bought_credit_exclusion(
                classes.account_id(row),
                &row.id,
                credit,
            ));
            withheld_credit.push(credit);
            continue;
        }
        if let Some(until) = classes.probe_hold_retry(provider, model, row) {
            fenced_cause = true;
            row_resets.push(until);
            let code = classes
                .refusals
                .iter()
                .find(|fence| fence.provider_id == provider && fence.credential_id == row.id)
                .map(|fence| fence.code.as_str())
                .unwrap_or("probe_reserved");
            exclusions.push(json!({"account_id":classes.account_id(row),
                "credential_id":row.id, "reason":code, "reset_at_ms":until,
                "message":"Another selection holds this credential's one probe attempt for now. Retry after that hold expires, at most two minutes."}));
            continue;
        }
        if classes
            .pool_walls
            .contains(&(provider.to_owned(), row.id.clone()))
        {
            fenced_cause = true;
            row_resets.push(None);
            exclusions.push(json!({"account_id":classes.account_id(row),
                "credential_id":row.id, "reason":"pool_backoff", "reset_at_ms":null}));
            continue;
        }
        let account = classes.account_id(row).to_owned();
        let route_reset = fenced.get(&account).copied();
        if route_reset.is_some() {
            fenced_cause = true;
            // A reset adds a check, never postpones the next quota recheck.
            // Independent non-quota origins still combine by their deadlines.
            let mut row_reset = route_reset;
            if params.is_none() {
                // For the choice of a model, `fenced` has the first time of all
                // logins of an account; this one may have to wait longer.
                row_reset =
                    row_reset.max(classes.limited_until(provider, model, &account, &row.id));
            }
            row_resets.push(row_reset);
            windows.push((
                row_reset,
                row_reset
                    .and_then(|at| classes.held_window(provider, model, &account, &row.id, at)),
            ));
            exclusions.push(json!({"account_id":account, "credential_id":row.id,
                "reason":"route_fenced", "reset_at_ms":row_reset}));
            continue;
        }
        if let Some(refusal) = classes.refusals.iter().find(|fence| {
            fence.provider_id == provider
                && fence.credential_id == row.id
                && classes.rechecks.iter().any(|origin| {
                    origin.kind == "credential"
                        && origin.provider == provider
                        && origin.credential_id.as_deref() == Some(&row.id)
                        && !classes.origin_due(origin, &account, model)
                })
        }) {
            fenced_cause = true;
            if params.is_some_and(|params| !params.moves_a_run()) {
                use crate::causes::{accounts, selection};
                let definition = if refusal.code == "ENTITLEMENT_ERROR" {
                    Some(&accounts::MODEL_NOT_IN_PLAN)
                } else if row.auth_method.as_deref() == Some("apikey")
                    && crate::credential_fences::is_billing_code(&refusal.code)
                {
                    Some(&accounts::CREDIT_EXHAUSTED)
                } else {
                    None
                };
                credential_causes.extend(
                    definition.and_then(|def| selection::for_provider(def, Some(provider))),
                );
            }
            // Only a billing refusal can inherit a quota reset. Entitlement
            // recovery depends on a successful request, not utilization.
            let quota_reset = crate::credential_fences::is_billing_code(&refusal.code)
                .then(|| classes.quota_hold_reset(provider, &row.id))
                .flatten();
            let probe_reset = classes
                .rechecks
                .iter()
                .filter(|origin| {
                    origin.kind == "credential"
                        && origin.provider == provider
                        && origin.credential_id.as_deref() == Some(&row.id)
                })
                .map(|origin| classes.recheck_hint(origin, &account, model))
                .filter(|reset| *reset > now)
                .min();
            let reset = probe_reset.or(quota_reset).filter(|reset| *reset > now);
            row_resets.push(reset);
            if crate::credential_fences::is_billing_code(&refusal.code) {
                let window = reset
                    .and_then(|at| classes.held_window(provider, model, &account, &row.id, at));
                windows.push((
                    reset,
                    window.or_else(|| (classes.method(&row.id) == "apikey").then_some("credit")),
                ));
            } else {
                windows.push((reset, None));
            }
            exclusions.push(json!({"account_id":account, "credential_id":row.id,
                "reason":refusal.code, "reset_at_ms":reset,
                "message":if reset.is_some() {
                    "This credential is blocked until its quota resets or its next single probe window opens; reset_at_ms says when."
                } else if refusal.console_credit_micros_at_refusal.is_some() {
                    "This credential is blocked until its Console credit increases, an operator clears the block, or its vault listing changes."
                } else {
                    "This credential is blocked with no timed reset: an operator must clear it, or its vault listing must change."
                }}));
            continue;
        }
        if classes.eligibility.iter().any(|fact_| {
            fact_.provider == provider
                && fact_.credential_id == row.id
                && (fact_.model.is_empty() || fact_.model == model)
        }) {
            exclusions.push(json!({"account_id":account, "credential_id":row.id,
                "reason":"account_not_authorized"}));
            continue;
        }
        if classes.size_refusals.iter().any(|fact_| {
            fact_.provider == provider
                && fact_.model == model
                && fact_.credential_id == row.id
                && fact_.size_class == size_class
        }) {
            exclusions.push(json!({"account_id":account, "credential_id":row.id,
                "reason":"input_size"}));
            continue;
        }
        // A row none of the filters excludes would have left the roster
        // non-empty; treat an unclassified row as policy-filtered so a new
        // filter cannot silently become a timed pool refusal.
        exclusions.push(json!({"account_id":account, "credential_id":row.id,
            "reason":"account_policy_filter"}));
    }
    if fenced_cause {
        checking("credential_or_quota_block");
        // Retry when the first known hold ends; accounts with unknown
        // resets remain excluded while another account can recover.
        let credit_reset = project_nonpayable
            .then(|| {
                withheld_credit
                    .iter()
                    .filter_map(|credit| credit.plan_pays_again_at)
                    .min()
            })
            .flatten();
        let earliest = row_resets.into_iter().flatten().min();
        let credit_retry = credit_reset.map(|reset| project_credit_retry(reset, now));
        let retry = earliest.into_iter().chain(credit_retry).min();
        let window = limit_window::earliest(windows.into_iter().filter(|(at, _)| *at == retry));
        let mut reply = exhausted(retry, &exclusions, window);
        if let Some(OpReply::Error {
            detail: Some(detail),
            ..
        }) = &mut reply
        {
            if let Some(window) = window {
                use crate::causes::{accounts, selection};
                let first = if window == "credit" {
                    selection::for_provider(&accounts::CREDIT_EXHAUSTED, Some(provider))
                } else {
                    selection::quota_exhausted(Some(provider), None, now.max(0) as u64)
                };
                *detail = accounts::detail(
                    std::mem::take(detail),
                    first.into_iter().chain(credential_causes),
                );
            } else if !credential_causes.is_empty() {
                *detail =
                    crate::causes::accounts::detail(std::mem::take(detail), credential_causes);
            }
        }
        return reply;
    }
    if !withheld_credit.is_empty() {
        checking("bought_credit_withheld");
        let unread = withheld_credit.iter().all(|credit| credit.unread);
        // A full window of the key's plan opens again by itself.
        let again = withheld_credit
            .iter()
            .filter_map(|credit| credit.plan_pays_again_at)
            .min();
        if project_nonpayable {
            return Some(project_credit_reply(
                &exclusions,
                unread,
                again,
                now,
                params.is_some_and(|params| params.decision.panel_spare_nonpayable()),
            ));
        }
        let sentence = crate::routing_v1::withheld_credit_sentence(provider, unread);
        let mut refusal = match again {
            Some(_) => exhausted(again, &exclusions, None)?,
            None => untimed("account_pool_exhausted", String::new(), &exclusions)?,
        };
        if let OpReply::Error { message, .. } = &mut refusal {
            *message = sentence;
        }
        return Some(refusal);
    }
    checking("account_policy_filter");
    let mut reply = untimed(
        "account_not_authorized",
        format!("routing selects no accounts for provider `{provider}`"),
        &exclusions,
    )?;
    // The runner may request an account, but none fits this request (for
    // example, a provider may have refused inputs of this size). The public
    // error code alone would wrongly blame the runner's permissions.
    if let OpReply::Error { detail, .. } = &mut reply {
        use crate::causes::{self, accounts};
        *detail = causes::attach_to_detail(
            detail.take(),
            causes::common::single(&accounts::ACCOUNT_UNAVAILABLE).as_ref(),
        );
    }
    Some(reply)
}

/// When the first of the accounts that a decision excluded is worth asking for
/// again, as the allocator itself works out its retry time.
pub(super) fn pool_recovery_reset(
    decision: &Decision,
    roster: Option<&Roster>,
    fences: &[Fence],
    policy: &AllocatorPolicy,
    model: &str,
    now: i64,
) -> Option<i64> {
    pool_recovery(decision, roster, fences, policy, model, now, false).retry_at
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum QuotaBlock {
    Reserved,
    Exhausted(Option<i64>),
}

#[derive(Default)]
pub(super) struct PoolRecovery {
    pub retry_at: Option<i64>,
    pub future_reset_at: Option<i64>,
    pub blocks: Vec<QuotaBlock>,
}

impl PoolRecovery {
    fn add_block(&mut self, block: QuotaBlock) {
        for first in &mut self.blocks {
            match (first, block) {
                (QuotaBlock::Reserved, QuotaBlock::Reserved) => return,
                (QuotaBlock::Exhausted(earliest), QuotaBlock::Exhausted(reset)) => {
                    // The explanation names the provider, not an account. If
                    // any exhausted account has no date, we cannot say which
                    // account's exhausted windows will reset first.
                    *earliest = earliest.zip(reset).map(|(a, b)| a.min(b));
                    return;
                }
                _ => {}
            }
        }
        self.blocks.push(block);
    }
}

/// Compute the earliest recheck separately from the account-specific quota blockers.
pub(super) fn pool_recovery(
    decision: &Decision,
    roster: Option<&Roster>,
    fences: &[Fence],
    policy: &AllocatorPolicy,
    model: &str,
    now: i64,
    explain_quota: bool,
) -> PoolRecovery {
    use striatum_core::accounts::recovery::{account_reset_at, ask_again_at};
    let family = policy.family_for_model(model);
    let mut recovery = PoolRecovery::default();
    let Some(roster) = roster else {
        return recovery;
    };
    for note in &decision.explanation.accounts {
        let Some(account) = roster
            .accounts
            .iter()
            .find(|account| account.account_id == note.account_id)
        else {
            continue;
        };
        let pool = request_pool(None, &account.routing_provider, model);
        let applicable = fences
            .iter()
            .filter(|fence| fence.applies_to(model, family, pool.as_deref(), &policy.model_pools));
        if let Some(reset) = account_reset_at(&note.exclusions, account, applicable.clone(), model)
        {
            if reset > now {
                recovery.future_reset_at =
                    Some(recovery.future_reset_at.map_or(reset, |at| at.min(reset)));
            }
            let ask = ask_again_at(reset, now, policy);
            recovery.retry_at = Some(recovery.retry_at.map_or(ask, |at| at.min(ask)));
        }
        if explain_quota {
            if let Some(block) = quota_block(note, account, applicable, model, now) {
                recovery.add_block(block);
            }
        }
    }
    recovery
}

fn quota_block<'a>(
    note: &striatum_core::accounts::decision::AccountNote,
    account: &AccountView,
    fences: impl Iterator<Item = &'a Fence> + Clone,
    model: &str,
    now: i64,
) -> Option<QuotaBlock> {
    use striatum_core::accounts::{ApplicableWindow, ExclusionReason};
    let mut reserved = false;
    // Outer None: no exhausted window proven. Inner None: an exhausted
    // window has no known future reset, so the account has no dated remedy.
    let mut exhausted: Option<Option<i64>> = None;
    let mut exhaust = |reset: Option<i64>| {
        let future = reset.filter(|at| *at > now);
        exhausted = Some(match exhausted {
            None => future,
            Some(earlier) => earlier.zip(future).map(|(a, b)| a.max(b)),
        });
    };
    for reason in &note.exclusions {
        match reason {
            ExclusionReason::ConfirmedFence { pool } => {
                // Credit walls enter as non-quota route fences. An old or
                // unnamed quota fence need not identify a provider window.
                if pool.as_ref().and_then(|key| key.name.as_deref()) == Some("credit") {
                    return None;
                }
                for fence in fences
                    .clone()
                    .filter(|fence| fence.account_id == note.account_id && fence.pool == *pool)
                {
                    exhaust(
                        pool.as_ref()
                            .and_then(|key| key.window_minutes)
                            .and_then(|_| fence.reset.at_ms()),
                    );
                }
            }
            ExclusionReason::ScopeExhausted { .. } => {
                let ScopedList::Listed(scoped) = &account.quota.as_ref()?.scoped else {
                    return None;
                };
                for window in scoped.iter().filter(|window| {
                    striatum_core::accounts::types::model_matches_scope(model, &window.scope_id)
                        && window.used_percent.is_finite()
                        && window.used_percent >= 100.0
                        && window.resets_at.at_ms().is_none_or(|at| at > now)
                }) {
                    exhaust(window.resets_at.at_ms());
                }
            }
            ExclusionReason::BelowReserve { windows } => {
                // The allocator uses this reason both for a full window and
                // for a reserved share. Its weights carry the distinction.
                reserved |= note.keep_free_percent.is_some_and(|percent| percent > 0.0)
                    && windows.contains(&ApplicableWindow::SevenDay);
                for weight in note.window_weights.iter().filter(|weight| {
                    windows.contains(&weight.window) && !weight.reset_passed && weight.weight <= 0.0
                }) {
                    if weight.used_percent == 100.0 {
                        exhaust(exhausted_general_reset(account, weight.window));
                    } else if (0.0..100.0).contains(&weight.used_percent)
                        && weight.reserve > 0.0
                        && weight.spendable == 0.0
                    {
                        reserved = true;
                    }
                }
            }
            ExclusionReason::BelowBrocaFloor { window, .. } => {
                let window = ApplicableWindow::from(*window);
                if note.window_weights.iter().any(|weight| {
                    weight.window == window && !weight.reset_passed && weight.used_percent == 100.0
                }) {
                    exhaust(exhausted_general_reset(account, window));
                }
            }
            // An account blocked independently of quota is not a quota remedy.
            _ => return None,
        }
    }
    exhausted
        .map(QuotaBlock::Exhausted)
        .or_else(|| reserved.then_some(QuotaBlock::Reserved))
}

fn exhausted_general_reset(account: &AccountView, key: ApplicableWindow) -> Option<i64> {
    let reading = account.quota.as_ref()?;
    let mut matching = reading
        .required_windows()
        .into_iter()
        .filter(|id| ApplicableWindow::from(*id) == key);
    let window = reading.window(matching.next()?)?;
    // Two windows with the same reported length cannot be distinguished by
    // the explanation's key. Don't name either reset for that witness.
    (matching.next().is_none() && window.used_percent == 100.0)
        .then(|| window.resets_at.at_ms())
        .flatten()
}

#[cfg(test)]
mod quota_cause_tests {
    use super::*;
    use striatum_core::accounts::decision::AccountNote;
    use striatum_core::accounts::{ConfirmationSource, ExclusionReason, GeneralWindow, PoolKey};

    #[test]
    fn an_unknown_or_past_reset_does_not_borrow_a_later_accounts_reset() {
        let now = 1_800_000_000_000;
        let future = now + 86_400_000;
        let policy = AllocatorPolicy::default();
        let pool = Some(PoolKey::general(GeneralWindow::SevenDay));
        let roster = Roster {
            view_digest: "two-accounts".into(),
            fetched_at_ms: now,
            accounts: ["first", "second"]
                .into_iter()
                .map(|name| AccountView {
                    account_id: name.into(),
                    routing_provider: "synthetic".into(),
                    refresh_adapter: "test-limits".into(),
                    credentials: vec![],
                    model_reach: ModelReach::All,
                    quota: None,
                })
                .collect(),
        };
        let request = admission::synthetic_request("synthetic", "model", "request".into());
        let state = AllocatorState {
            roster: Some(roster.clone()),
            affinity: None,
            fences: vec![],
            principal_exclusions: vec![],
            admissions: Default::default(),
            operator_override: None,
            policy: policy.clone(),
        };
        let mut decision = striatum_core::accounts::decide_with_context(
            &request,
            &state,
            now,
            &Default::default(),
        );
        decision.explanation.accounts = roster
            .accounts
            .iter()
            .map(|account| {
                let mut note = AccountNote::new(&account.account_id);
                note.exclusions
                    .push(ExclusionReason::ConfirmedFence { pool: pool.clone() });
                note
            })
            .collect();

        for (first_reset, expected_retry) in [
            (ResetTime::Missing, future),
            (
                ResetTime::At(now - 1),
                now + i64::try_from(policy.quota_unknown_retry_s).unwrap() * 1_000,
            ),
        ] {
            let fences: Vec<_> = [("first", first_reset), ("second", ResetTime::At(future))]
                .into_iter()
                .map(|(name, reset)| Fence {
                    account_id: name.into(),
                    pool: pool.clone(),
                    recovery_set: vec![],
                    observed_at_ms: now - 60_000,
                    reset,
                    retry_hint_ms: None,
                    source: ConfirmationSource::BrocaAccountLimit,
                })
                .collect();
            for unknown_first in [true, false] {
                let recovering = pool_recovery(
                    &decision,
                    Some(&roster),
                    &fences,
                    &policy,
                    "model",
                    now,
                    true,
                );
                assert_eq!(recovering.retry_at, Some(expected_retry));
                assert_eq!(
                    recovering.blocks,
                    [QuotaBlock::Exhausted(None)],
                    "{first_reset:?} with unknown first: {unknown_first}"
                );
                decision.explanation.accounts.reverse();
            }
        }
    }
}
