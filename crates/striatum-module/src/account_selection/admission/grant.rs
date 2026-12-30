use super::{
    budget_checked, cost, media_admission, refresh_adapter_for, AccountForParams, RequestMode,
    STALE_VAULT_ACCOUNT,
};
use crate::account_selection::{
    other_key::ProvisionalPin, rfc3339, rfc3339_millis, wire, CommandContext, OpReply, RosterBuild,
    ADMISSION_VALID_MS, AFFINITY_IDLE_MS, AFFINITY_TOUCH_MS, LEASE_MS,
};
use crate::routing_v1::accounts::AdmissionError;
use serde_json::{json, Value};
use striatum_core::accounts::{AffinityOutcome, CallerKind, Decision};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountAdmissionRow, AccountAffinityRow, AccountPinRow};

#[allow(clippy::too_many_arguments)]
pub(super) fn check_admission(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    hash: &str,
    affinity_row: Option<&AccountAffinityRow>,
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
    if let Some(budget) = params
        .budget
        .as_ref()
        .filter(|_| params.cost_restriction.is_none())
    {
        budget.note_paid_credits(admission.uses_paid_credits);
        if let Some(pin) = affinity_row.filter(|_| params.mode != RequestMode::Admit) {
            // Waiting for approval can pause a run for hours. While that run
            // is open, keep its hold on it rather than on a later run on this pin.
            let asked = match budget.asked_run() {
                Some(run) if tx.open_admission(principal, &run.key)?.is_some() => Some(run.clone()),
                _ => None,
            };
            let served = asked.or_else(|| {
                tx.live_run_on_pin(principal, hash, provider, &pin.account_id)
                    .or_else(|| params.renewed_run.running().map(str::to_owned))
                    .map(|key| crate::routing_v1::budget::ServedRun {
                        admission_id: crate::routing_v1::accounts::sent_admission_id(
                            principal,
                            key.clone(),
                        ),
                        key,
                        stays: pin.credential_id == admission.credential_id
                            && pin.account_id == admission.account_id,
                    })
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
    let (pin_id, pin_generation, affinity_expires_at) = match &admission.affinity {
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
            "method": ctx.classes.as_ref().map_or("oauth", |classes| classes.method(&admission.credential_id)),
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
    if let Some(hold) = params.budget.as_ref().and_then(|pass| pass.hold()) {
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
        .and_then(|search| search.revision())
    {
        Some(revision) => tx.insert_key_search_grant(&row, revision)?,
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
    if media_renewal.off_pin.is_some() {
        reply[media_admission::FROZEN_RENEWAL_TIER] = json!(params.service_tier_chosen);
    }
    Ok(OpReply::Result(reply))
}
