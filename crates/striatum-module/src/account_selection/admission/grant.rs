use super::{
    cost, media_admission, pin_generation, refresh_adapter_for, AccountForParams, RequestMode,
    STALE_VAULT_ACCOUNT,
};
use crate::account_selection::{
    normalize, other_key::ProvisionalPin, rfc3339, rfc3339_millis, wire, ClassContext,
    CommandContext, OpReply, RosterBuild, ADMISSION_VALID_MS, AFFINITY_IDLE_MS, AFFINITY_TOUCH_MS,
    LEASE_MS,
};
use crate::account_state::AccountCommand;
use crate::routing_v1::{accounts::AdmissionError, budget};
use serde_json::{json, Value};
use striatum_core::accounts::{AffinityOutcome, CallerKind, Decision};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountAdmissionRow, AccountAffinityRow, AccountPinRow};

fn budget_checked(
    tx: &mut crate::account_state::AccountCommand<'_>,
    result: &Value,
    params: &AccountForParams,
    ctx: &CommandContext,
    fingerprint: &str,
    select_id: Option<&str>,
) -> Result<(), crate::routing_v1::accounts::AdmissionError> {
    let Some(pass) = &params.budget else {
        return Ok(());
    };
    // Payment restrictions rule out a paid verdict, but an echoed choice still
    // has to compare the live placement before it can commit an answer.
    let nonpayable = params.may_not_pay();
    let validate_approval = !nonpayable && result["reason"]["decision_id"] == pass.decision_id();
    if validate_approval {
        pass.check_exclusion(tx)?;
        if let Some(refusal) = pass.retry_approval() {
            return Err(crate::routing_v1::accounts::AdmissionError::Refusal(
                refusal,
            ));
        }
    }
    let route = std::cell::LazyCell::new(|| {
        let classes = ctx.classes.as_ref()?;
        let fact = classes.fact_for(&normalize(&params.provider), &params.model)?;
        Some((classes, fact))
    });
    let fact = |ordinary_price: bool| {
        let (classes, fact) = (*route)?;
        let mut fact = fact.clone();
        if let Some(method) = result["account"]["method"]
            .as_str()
            .filter(|_| ordinary_price)
        {
            classes
                .credentials
                .price_for_method(&mut fact, method, classes.config.pricing());
        }
        Some(fact)
    };
    pass.check(
        result,
        fingerprint,
        select_id.or(params.model_decision_id.as_deref()),
        params
            .decision
            .if_read()
            .and_then(|decision| decision.facts().estimated_task_usd),
        (
            &params.provider,
            &params.model,
            params.requested_model.as_deref(),
        ),
        crate::routing_v1::budget::proposal_input_tokens(
            params.request_input_tokens,
            params.initial_input_bytes,
        ),
        nonpayable,
        |credential| {
            route.is_some_and(|(classes, fact)| {
                // A plan pays for its key's usage, but not for bought credit.
                classes.subscription_covers(fact, credential)
                    && !classes.spends_bought_credit(credential, fact)
            })
        },
        |credit_at_ms| {
            if nonpayable {
                return Default::default();
            }
            let credit_rates = credit_at_ms.and_then(|at_ms| {
                let (classes, fact) = (*route)?;
                classes.credentials.paid_extra_rates(
                    fact,
                    result["account"]["method"].as_str()?,
                    result["service_tier_chosen"].as_str(),
                    crate::routing_v1::budget::proposal_input_tokens(
                        params.request_input_tokens,
                        params.initial_input_bytes,
                    ),
                    at_ms,
                )
            });
            crate::routing_v1::budget::PriceInputs {
                fact: fact(credit_at_ms.is_none()),
                time_windows: (*route)
                    .map(|(classes, fact)| classes.credentials.time_windows_for(fact))
                    .unwrap_or_default(),
                catalog: ctx
                    .classes
                    .as_ref()
                    .map(|classes| &classes.credentials.billing_catalog),
                credit_rates,
                first_step: params.first_step.clone(),
            }
        },
    )?;
    if validate_approval {
        pass.check_approvals(tx)?;
    }
    Ok(())
}

pub(in crate::account_selection) fn check_plan_reply(
    reply: &OpReply,
    params: &AccountForParams,
) -> Result<(), crate::routing_v1::accounts::AdmissionError> {
    // Looking for a plan instead must not store a refusal that contradicts
    // the spending limit reply that the caller will actually see.
    if matches!(reply, OpReply::Error { .. })
        && !params.may_not_pay()
        && params.budget.as_ref().is_some_and(|pass| pass.plans_only())
    {
        return Err(crate::routing_v1::accounts::AdmissionError::Budget);
    }
    Ok(())
}

pub(in crate::account_selection) fn finish_reply(
    tx: &AccountCommand<'_>,
    reply: OpReply,
    finish: Option<&crate::routing_v1::accounts::AdmissionRecord>,
    now: i64,
    classes: Option<&ClassContext>,
) -> Result<OpReply, crate::routing_v1::accounts::AdmissionError> {
    match finish {
        Some(finish) => finish.finish(tx, reply, now, classes),
        None => Ok(reply),
    }
}

pub(in crate::account_selection) fn echo_requested_decision(
    mut reply: OpReply,
    decision_id: Option<&str>,
    replayed_move: bool,
) -> OpReply {
    // A resumed run reports the decision for its current login, not the
    // selection that placed it on the original login.
    if let (false, Some(decision_id), OpReply::Result(result)) =
        (replayed_move, decision_id, &mut reply)
    {
        result["reason"]["decision_id"] = json!(decision_id);
    }
    reply
}

fn spending(params: &AccountForParams) -> Option<&budget::Pass> {
    params.budget.as_ref().filter(|_| !params.may_not_pay())
}

pub(super) enum ServingRun<'a> {
    Asked(&'a budget::ServedRun),
    Admission(String),
}

impl ServingRun<'_> {
    pub(super) fn key(&self) -> &str {
        match self {
            Self::Asked(run) => &run.key,
            Self::Admission(key) => key,
        }
    }
}

pub(super) fn serving_run<'a>(
    tx: &crate::account_state::AccountCommand<'_>,
    params: &'a AccountForParams,
    principal: &str,
    hash: &str,
    provider: &str,
    pin: &AccountAffinityRow,
    attached_run: Option<&str>,
) -> RouteStateResult<Option<ServingRun<'a>>> {
    // Approval can pause a run for hours. If that run is still open, neither
    // its billing exclusions nor its hold belong to a newer run on this pin.
    if let Some(run) = spending(params)
        .and_then(budget::Pass::asked_run)
        .filter(|run| attached_run.is_none_or(|owner| owner == run.key))
    {
        if tx.open_admission(principal, &run.key)?.is_some() {
            return Ok(Some(ServingRun::Asked(run)));
        }
    }
    Ok(attached_run
        .map(str::to_owned)
        .or_else(|| tx.live_run_on_pin(principal, hash, provider, &pin.account_id))
        .or_else(|| params.renewed_run.running().map(str::to_owned))
        .map(ServingRun::Admission))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn check_admission(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    hash: &str,
    affinity_row: Option<&AccountAffinityRow>,
    changed_rule_pin: Option<&AccountAffinityRow>,
    decision_id: &str,
    decision: &Decision,
    admission: &striatum_core::accounts::Admission,
    request_fingerprint: &str,
    roster: &RosterBuild,
    select_id: Option<&str>,
    provisional: bool,
    media_renewal: &media_admission::renewal::Renewal,
) -> Result<ProspectiveAdmission, AdmissionError> {
    if let Some(classes) = &ctx.classes {
        if tx.uses_rekeyed_account(
            &admission.credential_id,
            &admission.account_id,
            |incarnation, version| {
                classes.credentials.listed_credentials().iter().any(|row| {
                    row.id == admission.credential_id
                        && row.incarnation.as_deref() == Some(incarnation)
                        && row.record_version <= version
                })
            },
        ) {
            return Err(RouteStateStoreError::other(STALE_VAULT_ACCOUNT).into());
        }
    }
    let method = ctx
        .classes
        .as_ref()
        .map_or("oauth", |classes| classes.method(&admission.credential_id));
    let paid_extra = budget::is_paid_extra(admission.uses_paid_credits, method);
    if let Some(budget) = spending(params) {
        budget.note_paid_credits(admission.uses_paid_credits);
        if let Some(pin) = affinity_row.filter(|_| params.mode != RequestMode::Admit) {
            let attached_run = media_renewal
                .owner
                .as_deref()
                .filter(|_| params.media.is_none());
            let served = serving_run(tx, params, principal, hash, provider, pin, attached_run)?
                .map(|run| match run {
                    ServingRun::Asked(run) => run.clone(),
                    ServingRun::Admission(key) => {
                        let admission_id =
                            crate::routing_v1::accounts::sent_admission_id(principal, key.clone());
                        let stays = pin.credential_id == admission.credential_id
                            && pin.account_id == admission.account_id
                            && (!paid_extra
                                || tx.was_asked_about_paid_extra(pin, &key, |hold| {
                                    budget.is_hold_of_run(&admission_id, hold)
                                }));
                        budget::ServedRun {
                            admission_id,
                            key,
                            stays,
                        }
                    }
                });
            if let Some(run) = &served {
                budget.note_saved_hold(
                    tx,
                    || tx.saved_budget_hold(principal, &run.key),
                    Some(&run.admission_id),
                );
            }
            budget.note_run(served);
        }
    }
    let writer_deadlines = provisional || media_renewal.attached;
    let now = if writer_deadlines {
        tx.now_ms()
    } else {
        ctx.now_ms
    };
    let pin_mode = match params.caller_kind() {
        CallerKind::Broca => "run_frozen",
        CallerKind::Plugin => "conversation_lease",
    };
    let lease_valid_until = now + LEASE_MS;
    let admission_valid_until = now + ADMISSION_VALID_MS;
    // The spending check and any recovery claim must describe the pin that
    // will be committed, even when the allocator kept the previous login.
    let rolled_affinity = pin_generation::rolled_affinity(changed_rule_pin, &admission.affinity)?;
    let (pin_id, pin_generation, affinity_expires_at) = match rolled_affinity
        .as_ref()
        .unwrap_or(&admission.affinity)
    {
        AffinityOutcome::Retained {
            pin_id,
            pin_generation,
        } => {
            if provisional {
                return Err(RouteStateStoreError::other(
                    "the allocator retained a pin for an alternate-key search",
                )
                .into());
            }
            let row = affinity_row.ok_or_else(|| {
                RouteStateStoreError::other("allocator retained an affinity routing does not hold")
            })?;
            // Accepted use renews affinity at most once a minute; the lease
            // moves on every admission.
            let expires_at = if now - row.last_used_at >= AFFINITY_TOUCH_MS {
                now + AFFINITY_IDLE_MS
            } else {
                row.expires_at
            };
            (
                pin_id.clone(),
                *pin_generation,
                if media_renewal.off_pin.is_some() {
                    lease_valid_until
                } else {
                    expires_at
                },
            )
        }
        AffinityOutcome::New { .. } => {
            if media_renewal.off_pin.is_some() {
                return Err(RouteStateStoreError::other(
                    "an off-pin renewal cannot allocate a pin",
                )
                .into());
            }
            (
                if params.search_source().is_some() {
                    format!(
                        "{}{}",
                        striatum_store::RUNNER_PROVISIONAL_PIN_PREFIX,
                        super::new_id("pin")
                    )
                } else {
                    cost::mint_pin(params.cost_restriction.as_ref().map(|fact| fact.rule))
                },
                tx.next_pin_generation(principal, hash, provider)?,
                if provisional {
                    lease_valid_until
                } else {
                    now + AFFINITY_IDLE_MS
                },
            )
        }
    };
    let refresh_adapter = refresh_adapter_for(roster, &admission.account_id);
    let pin_time = if writer_deadlines {
        rfc3339_millis
    } else {
        rfc3339
    };
    let mut reply = json!({
        "admission": { "id": params.admission_id, "state": "reserved" },
        "account": {
            "provider": provider,
            "account_id": admission.account_id,
            "credential_id": admission.credential_id,
            "refresh_adapter": refresh_adapter,
            "method": method,
        },
        "pin": {
            "id": pin_id,
            "generation": pin_generation,
            "affinity_expires_at": pin_time(affinity_expires_at),
            "admission_valid_until": pin_time(admission_valid_until),
            "lease_valid_until": pin_time(lease_valid_until),
            "mode": pin_mode,
        },
        "reason": {
            "code": wire(&admission.reason),
            "decision_id": decision_id,
            "policy_version": decision.explanation.policy_version,
            "quota_fetched_at": admission.quota_observed_at_ms.map(rfc3339),
            "quota_age_band": admission.quota_age_band.map(|band| wire(&band)),
        },
    });
    if let Some(tier) = params.service_tier_chosen {
        reply["service_tier_chosen"] = json!(tier);
    }
    if let Some(cost) = params.explicit_cost {
        reply["cost"] = json!(cost);
    }
    if let Some(limits) = &ctx.reply_limits {
        // An admit that resumes a moved run reuses the reservation's reply.
        // Freeze the admitted account's caps so a replay never uses new rules.
        let method = reply["account"]["method"].as_str().unwrap_or("oauth");
        reply["limits"] =
            json!(limits.resolve(ctx.classes.as_ref(), provider, &params.model, method));
    }
    // Freeze the source of payment before storing either form of the reply.
    if paid_extra {
        reply[crate::routing_v1::budget::PAID_CREDITS] = json!(true);
    }
    if let Some(hold) = params.budget.as_ref().and_then(|pass| pass.hold()) {
        let mut hold = hold.clone();
        if params.first_step.is_none() {
            // Sharing a reservation doesn't make the new grant the first step.
            hold.first_step_nanos = None;
        }
        reply["budget_hold"] = json!(hold);
        if params.mode != RequestMode::Admit
            && params
                .budget
                .as_ref()
                .is_some_and(|pass| pass.places_hold())
        {
            reply[crate::routing_v1::budget::PLACED_HOLD] = json!(true);
        }
    }
    if let Some(note) = &decision.explanation.credential_fence_probe {
        reply["reason"]["fence_probe"] = json!(note);
    }
    if let Err(error) = budget_checked(tx, &reply, params, ctx, request_fingerprint, select_id) {
        if let Some(pass) = &params.budget {
            pass.note_grant_veto(&error);
        }
        return Err(error);
    }
    Ok(ProspectiveAdmission {
        rolled_affinity,
        now,
        reply,
        pin_id,
        pin_mode,
        pin_generation,
        affinity_expires_at,
        admission_valid_until,
        lease_valid_until,
    })
}

pub(super) struct ProspectiveAdmission {
    pub(super) rolled_affinity: Option<AffinityOutcome>,
    now: i64,
    reply: Value,
    pin_id: String,
    pin_mode: &'static str,
    pin_generation: u64,
    affinity_expires_at: i64,
    admission_valid_until: i64,
    lease_valid_until: i64,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn commit_admission(
    tx: &mut crate::account_state::AccountCommand<'_>,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    hash: &str,
    affinity_row: Option<&AccountAffinityRow>,
    decision_id: &str,
    decision: &Decision,
    admission: &striatum_core::accounts::Admission,
    request_fingerprint: &str,
    prospective: ProspectiveAdmission,
    charged: bool,
    provisional: bool,
    media_renewal: &media_admission::renewal::Renewal,
) -> RouteStateResult<OpReply> {
    let ProspectiveAdmission {
        now,
        mut reply,
        pin_id,
        pin_mode,
        pin_generation,
        affinity_expires_at,
        admission_valid_until,
        lease_valid_until,
        ..
    } = prospective;
    let updated = match &admission.affinity {
        AffinityOutcome::Retained { .. } => {
            let row = affinity_row.expect("the checked admission retained an affinity");
            let last_used = if now - row.last_used_at >= AFFINITY_TOUCH_MS {
                now
            } else {
                row.last_used_at
            };
            let lease = if media_renewal.owner.is_some()
                || media_renewal.current_grant_lease_owner.is_some()
            {
                row.lease_valid_until
                    .map_or(lease_valid_until, |old| old.max(lease_valid_until))
            } else {
                lease_valid_until
            };
            media_renewal.off_pin.is_some()
                || tx.touch_affinity(
                    principal,
                    hash,
                    provider,
                    (&pin_id, pin_generation),
                    last_used,
                    affinity_expires_at,
                    Some(lease),
                )?
        }
        AffinityOutcome::New { previous, .. } => {
            tx.insert_new_pin(&AccountPinRow {
                pin_id: pin_id.clone(),
                principal: principal.to_owned(),
                conversation_hash: hash.to_owned(),
                provider: provider.to_owned(),
                pin_generation,
                affinity_model: params.affinity_model().to_owned(),
                account_id: admission.account_id.clone(),
                credential_id: admission.credential_id.clone(),
                pin_mode: pin_mode.to_owned(),
                previous_pin_id: if let Some(source) = params.search_source() {
                    Some(source.baseline.id.clone())
                } else if provisional {
                    affinity_row.map(|row| row.pin_id.clone())
                } else {
                    previous.as_ref().map(|pin| pin.pin_id.clone())
                },
                decision_id: decision_id.to_owned(),
                created_at: now,
            })?;
            let binding_revision = affinity_row.map_or(1, |row| {
                row.credential_binding_revision
                    + u64::from(row.credential_id != admission.credential_id)
            });
            provisional
                || tx.put_affinity(
                    &AccountAffinityRow {
                        principal: principal.to_owned(),
                        conversation_hash: hash.to_owned(),
                        provider: provider.to_owned(),
                        affinity_model: params.affinity_model().to_owned(),
                        pin_id: pin_id.clone(),
                        pin_generation,
                        account_id: admission.account_id.clone(),
                        credential_id: admission.credential_id.clone(),
                        credential_binding_revision: binding_revision,
                        policy_version: decision.explanation.policy_version,
                        initial_demand_bytes: admission.request_bytes,
                        created_at: now,
                        last_used_at: now,
                        expires_at: affinity_expires_at,
                        lease_valid_until: Some(lease_valid_until),
                    },
                    affinity_row.map(|row| (row.pin_id.as_str(), row.pin_generation)),
                )?
        }
    };
    if !updated {
        return Err(RouteStateStoreError::other(
            "conversation pin changed inside the admission transaction",
        ));
    }
    if let Some(model_decision) = params
        .model_decision_id
        .as_ref()
        .filter(|_| !provisional && !media_renewal.keep_decision_binding)
    {
        tx.bind_model_account(
            model_decision,
            provider,
            &params.model,
            &admission.account_id,
            &admission.credential_id,
        )?;
    }
    let row = AccountAdmissionRow {
        principal: principal.to_string(),
        admission_id: params.admission_id.clone(),
        request_fingerprint: request_fingerprint.to_string(),
        request_mode: params.mode.as_str().to_string(),
        decision_id: decision_id.to_string(),
        conversation_hash: hash.to_string(),
        provider: provider.to_string(),
        model: params.model.clone(),
        account_id: admission.account_id.clone(),
        credential_id: admission.credential_id.clone(),
        pin_id,
        pin_generation,
        state: "reserved".into(),
        charged,
        request_bytes: if charged { admission.request_bytes } else { 0 },
        request_bytes_estimated: admission.request_bytes_estimated,
        committed_at: now,
        admission_valid_until,
        lease_valid_until,
        reply_json: if let Some(source) = params.search_source() {
            crate::account_selection::other_key::store_runner_pin(
                &reply,
                source,
                params.affinity_model(),
                decision.explanation.policy_version,
            )
        } else {
            media_admission::stored_reply(
                &reply,
                params,
                provider,
                admission,
                provisional.then(|| {
                    ProvisionalPin::new(
                        affinity_row,
                        params.affinity_model(),
                        decision.explanation.policy_version,
                    )
                }),
                media_renewal
                    .owner
                    .as_deref()
                    .filter(|_| media_renewal.attached),
            )
        },
        replay_cost_fact: params
            .cost_restriction
            .as_ref()
            .map(|fact| json!(fact).to_string()),
        run_id: None,
        started_at: None,
        started_late: false,
        released_at: None,
        finished_at: None,
        last_observed_at: None,
    };
    match params
        .budget
        .as_ref()
        .and_then(|pass| pass.search_allocation())
        .and_then(|search| Some((search.revision()?, search.is_free_commit())))
    {
        Some((revision, free)) => tx.insert_key_search_grant(&row, revision, free)?,
        None => tx.insert_admission(&row)?,
    }
    if let Some(owner) = &media_renewal.owner {
        tx.extend_admission_deadlines(
            principal,
            owner,
            media_renewal.extend_start.then_some(admission_valid_until),
            tx.now_ms() + LEASE_MS,
        )?;
    }
    if let Some(grant) = &media_renewal.current_grant_lease_owner {
        tx.extend_admission_deadlines(principal, grant, None, tx.now_ms() + LEASE_MS)?;
    }
    tx.record_admission_probe_scope(
        principal,
        &params.admission_id,
        striatum_core::accounts::input_size_class(
            params
                .request_input_tokens
                .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
        ),
        params.model_decision_id.as_deref(),
    )?;
    if params.media.is_some() && media_renewal.off_pin.is_some() {
        reply[media_admission::FROZEN_RENEWAL_TIER] = json!(params.service_tier_chosen);
    }
    Ok(OpReply::Result(reply))
}
