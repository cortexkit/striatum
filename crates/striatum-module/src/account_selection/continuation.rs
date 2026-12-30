//! Run continuation uses the admission allocator, with the previous selection's boundaries.
use super::*;
use crate::routing_v1::resolved_limits::{recorded_limits, AccountLimits, AdmissionLimits};
use crate::storage_answers::StoreFailure;
use admission::cost::{self, CostFact};
use cortexkit_role_routing::account_continue::{
    ContinueAnswer, ContinueHold, ContinueOffer, ContinueRefusal, ContinueRequest,
    BILLING_EXHAUSTED,
};
use cortexkit_role_routing::errors::{Refusal, RefusalCode as RoutingRefusalCode};
use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use paid_candidates::PaidCandidates;
use striatum_store::{
    BillingContinuationMarker, ContinuationRecord, DecisionFacts, V1Decision, V1Recorded,
};

mod inputs;
pub(crate) use inputs::{ContinuationOrigin, Inputs};
pub(super) mod paid_candidates;

#[cfg(test)]
mod unservable_tests;

#[cfg(test)]
static PREPARATION_FAILURES: std::sync::LazyLock<std::sync::Mutex<BTreeMap<String, OpReply>>> =
    std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) fn inject_continuation_preparation_failure(selection_id: &str, reply: OpReply) {
    assert!(matches!(
        reply.code(),
        Some("unknown_decision" | "account_selection_unavailable" | "account_unservable")
    ));
    assert!(PREPARATION_FAILURES
        .lock()
        .unwrap()
        .insert(selection_id.into(), reply)
        .is_none());
}

#[derive(Clone, Debug)]
struct PreviousDecision {
    provider: String,
    model: String,
    selection: Option<V1Decision>,
    /// Present with `selection`.
    facts: Option<DecisionFacts>,
    /// A continuation offer is recorded under the original admission, but
    /// its decision belongs to the reservation created by the offer.
    recorded_account_decision: Option<String>,
    /// Somebody named the model, so the run has no other one to go to.
    model_was_named: bool,
}

/// Immutable evidence already read for this selection. The writer still
/// checks the current run, predecessor and stored answer.
#[derive(Clone, Debug)]
pub(crate) struct ContinuationChoiceInputs {
    previous: Option<PreviousDecision>,
    original: Option<Value>,
    input: Option<Inputs>,
    original_decision: Option<RequestDecision>,
    cost: Option<CostFact>,
}

fn pool_reset_hold(hold: &ContinueHold) -> bool {
    matches!(
        hold.routing_code.as_str(),
        "account_pool_exhausted" | "account_pool_reserve_limited"
    ) && hold.detail.get("waiting_for").and_then(Value::as_str)
        != Some(crate::saved_resets::WAITING_FOR)
}

fn refuse(code: &str, detail: &str) -> ContinueAnswer {
    ContinueAnswer::Refuse(ContinueRefusal::new(code, json!(detail)))
}

fn unavailable(error: impl Into<StoreFailure>) -> Refusal {
    let failure: StoreFailure = error.into();
    failure.account_refusal(ToString::to_string)
}

fn invalid_stored_state() -> ContinueAnswer {
    let refusal = Refusal::account_unservable(
        cortexkit_role_routing::errors::AccountUnservableReason::StoredStateInvalid,
        vec![],
        vec![],
    );
    ContinueAnswer::Refuse(ContinueRefusal::new(
        refusal.code.as_str(),
        json!(refusal.detail),
    ))
}

fn unknown_pay_per_use() -> ContinueAnswer {
    refuse(
        "unknown_decision",
        "the refused credential is not a known pay-per-use key",
    )
}

fn preparation_answer(reply: &OpReply) -> Option<ContinueAnswer> {
    let OpReply::Error { code, detail, .. } = reply else {
        return None;
    };
    if !RoutingRefusalCode::parse(code).is_known() {
        return None;
    }
    let mut detail = detail.clone().unwrap_or_else(|| json!({}));
    if let Some(fields) = detail.as_object_mut() {
        fields.remove("causes");
        fields.remove("pool_reset");
    }
    // Only a retryable preparation error asks the runner to wake again.
    Some(match retry_class(code, &detail) {
        RetryClass::Permanent => ContinueAnswer::Refuse(ContinueRefusal::new(code, detail)),
        retry => {
            let mut hold = ContinueHold::new(code, detail);
            if let RetryClass::RetryAt(at) = retry {
                hold.until_ms = Some(at);
            }
            ContinueAnswer::Hold(hold)
        }
    })
}

fn retry_candidates<'a>(
    classes: &'a ClassContext,
    class: &IndexedRouteClass,
    params: &AccountForParams,
    compatible: impl Fn(&str) -> bool,
) -> BTreeMap<&'a str, &'a str> {
    let provider = normalize(&params.provider);
    let model = &params.model;
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    );
    // Keep temporarily blocked logins, but not logins the run could never use
    // under its saved terms. Only the former can supply a retry clock.
    class
        .reborrow(classes)
        .rows
        .into_iter()
        .filter_map(|row| {
            let id = row.id.as_str();
            let account = classes.account_id(row);
            (row.state == "active"
                && row.condition.is_none()
                && params.offers_pair(account, id)
                && compatible(id)
                && classes.size_allows(&provider, model, account, id, size)
                && !classes.eligibility.iter().any(|entry| {
                    entry.provider == provider
                        && entry.credential_id == id
                        && (entry.model.is_empty() || entry.model == *model)
                }))
            .then_some((id, account))
        })
        .collect()
}

fn billing_preparation_answer(answer: ContinueAnswer) -> ContinueAnswer {
    match answer {
        ContinueAnswer::Hold(hold)
            if hold.routing_code == "account_selection_unavailable" && hold.until_ms.is_none() =>
        {
            ContinueAnswer::Hold(hold)
        }
        ContinueAnswer::Refuse(refusal) if refusal.routing_code == "account_unservable" => {
            ContinueAnswer::Refuse(refusal)
        }
        // These diagnostics can describe a key outside the paid roster. Only
        // the allocation pass, with verified exclusions, can give a wake time.
        _ => ContinueAnswer::Hold(ContinueHold::new(
            "account_pool_exhausted",
            json!("no compatible account is available"),
        )),
    }
}

fn billing_allocation_hold(
    mut code: String,
    detail: Option<Value>,
    other_at: Option<i64>,
    now: i64,
) -> ContinueAnswer {
    let allocator_at = detail
        .as_ref()
        .and_then(|detail| detail["reset_at_ms"].as_i64())
        .filter(|at| *at > now);
    let until = match (allocator_at, other_at) {
        (Some(at), quota) if quota.is_none_or(|quota| at <= quota) => Some(at),
        (_, quota) => {
            code = "account_pool_exhausted".into();
            quota
        }
    };
    let mut hold = ContinueHold::new(code, json!("no compatible account is available"));
    hold.until_ms = until.map(|at| at as u64);
    ContinueAnswer::Hold(hold)
}

fn billing_evidence(
    tx: &AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    request: &ContinueRequest,
    current: &AccountAdmissionRow,
) -> RouteStateResult<BillingContinuationMarker> {
    let evidence = tx.run_evidence()?;
    let credential = current.credential_id.as_str();
    let already_recorded = evidence.has_billing_marker(
        principal,
        &request.run_id,
        &request.admission_id,
        credential,
    ) || evidence.has_billing_refusal(
        principal,
        &request.run_id,
        &request.admission_id,
        credential,
    );
    let observed_at = i64::try_from(request.exhausted.observed_at_ms).unwrap_or(i64::MAX);
    let block_written = !already_recorded
        && !observations::has_later_billing_evidence(tx, ctx, current, observed_at)?
        && !observations::record_credential_refusal(
            tx,
            ctx,
            Some(credential),
            Some(current),
            BILLING_EXHAUSTED,
            observed_at.min(ctx.now_ms),
        )?
        .is_empty();
    Ok(BillingContinuationMarker {
        credential_id: credential.to_owned(),
        block_written,
    })
}

// After an undo, AI Model Routing 0.1.1 forwards answer_json verbatim but reads
// only known fields in request_json. Keep the optional breakdown alongside the
// normalized question, not in the answer that an older runner has to read.
#[derive(serde::Serialize, serde::Deserialize)]
struct SpendingReplay {
    routing_held_nanos: u64,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct QuotaReplay {
    routing_quota_wait: QuotaWait,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
struct QuotaWait {
    provider_reset_at_ms: Option<i64>,
}

fn record_answer(
    request: &ContinueRequest,
    body_json: &str,
    answer: &ContinueAnswer,
    quota: Option<QuotaReplay>,
    issuer: Option<&str>,
) -> serde_json::Result<V1Recorded> {
    let held = match answer {
        ContinueAnswer::Hold(hold) if hold.routing_code == "spend_limit_reached" => {
            hold.detail["limit"]["held_nanos"].as_u64()
        }
        _ => None,
    };
    let card_owner = issuer.filter(|_| {
        matches!(answer,
        ContinueAnswer::Hold(hold) if hold.detail["card_id"].is_string())
    });
    if held.is_some() || card_owner.is_some() {
        #[derive(serde::Serialize)]
        struct StoredQuestion<'a> {
            #[serde(flatten)]
            request: &'a ContinueRequest,
            #[serde(skip_serializing_if = "Option::is_none")]
            routing_held_nanos: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            routing_card_owner: Option<&'a str>,
        }
        let body_json = serde_json::to_string(&StoredQuestion {
            request,
            routing_held_nanos: held,
            routing_card_owner: card_owner,
        })?;
        let mut stored = serde_json::to_value(answer)?;
        if let Some(limit) = stored["detail"]["limit"].as_object_mut() {
            limit.remove("held_nanos");
        }
        return Ok(V1Recorded {
            body_json,
            answer_json: serde_json::to_string(&stored)?,
        });
    }
    let body_json = if let Some(replay) = quota {
        #[derive(serde::Serialize)]
        struct StoredQuestion<'a> {
            #[serde(flatten)]
            request: &'a ContinueRequest,
            #[serde(flatten)]
            replay: QuotaReplay,
        }
        serde_json::to_string(&StoredQuestion { request, replay })?
    } else {
        body_json.to_owned()
    };
    Ok(V1Recorded {
        body_json,
        answer_json: serde_json::to_string(answer)?,
    })
}

fn project_account_cause(answer: &mut Value, quota: Option<QuotaReplay>, now: u64) {
    use crate::causes::{accounts, local_cause, selection};
    let cause = match (answer["kind"].as_str(), answer["routing_code"].as_str()) {
        (Some("hold"), Some("account_selection_unavailable")) => answer["detail"]
            .get("cause")
            .and_then(Value::as_str)
            .and_then(crate::causes::spending::update_cause),
        (Some("hold"), Some("account_pool_exhausted"))
            if answer["detail"]["waiting_for"] == crate::saved_resets::WAITING_FOR =>
        {
            local_cause(&selection::RESET_IN_PROGRESS, [])
        }
        (Some("hold"), Some("account_pool_exhausted"))
            if limit_window::detail_window(&answer["detail"]) == Some("credit") =>
        {
            local_cause(&accounts::CREDIT_EXHAUSTED, [])
        }
        (Some("hold"), Some("account_pool_exhausted")) => quota.and_then(|quota| {
            selection::quota_exhausted(None, quota.routing_quota_wait.provider_reset_at_ms, now)
        }),
        (Some("refuse"), Some("account_unservable")) => {
            serde_json::from_value(answer["detail"]["reason"].clone())
                .ok()
                .and_then(|reason| accounts::unservable(&reason))
        }
        _ => None,
    };
    if let Some(fields) = answer.get_mut("detail").and_then(Value::as_object_mut) {
        crate::causes::attach_to_fields(fields, crate::causes::merge(cause, None).as_ref());
    }
}

pub(crate) fn standing(record: V1Recorded, request: &ContinueRequest) -> Result<Value, Refusal> {
    let Ok(first) = serde_json::from_str::<ContinueRequest>(&record.body_json) else {
        return Ok(json!(invalid_stored_state()));
    };
    if !first.same_question(request) {
        return Err(Refusal::invalid_request(
            "selection_id",
            "selection_id already names a different request",
        ));
    }
    let Ok(mut answer) = serde_json::from_str::<Value>(&record.answer_json) else {
        return Ok(json!(invalid_stored_state()));
    };
    if serde_json::from_value::<ContinueAnswer>(answer.clone()).is_err() {
        return Ok(json!(invalid_stored_state()));
    }
    if answer["kind"] == "hold" && answer["routing_code"] == "spend_limit_reached" {
        // A missing breakdown is normal for answers from an earlier version.
        if let Ok(replay) = serde_json::from_str::<SpendingReplay>(&record.body_json) {
            let held = replay.routing_held_nanos;
            if answer["detail"]["limit"]["spent_nanos"]
                .as_u64()
                .is_some_and(|spent| held <= spent)
            {
                answer["detail"]["limit"]["held_nanos"] = json!(held);
            }
        }
    }
    if answer.get("detail").is_some_and(Value::is_object) {
        let quota = (answer["kind"] == "hold"
            && answer["routing_code"] == "account_pool_exhausted"
            && answer["detail"]["waiting_for"] != crate::saved_resets::WAITING_FOR)
            .then(|| serde_json::from_str(&record.body_json).ok())
            .flatten();
        project_account_cause(&mut answer, quota, crate::now_ms());
    }
    Ok(answer)
}

#[cfg(test)]
#[test]
fn a_stored_credit_wait_never_projects_a_quota_reset() {
    let now = 1_800_000_000_000;
    let retry = now + 60_000;
    let mut answer = json!({"kind":"hold","routing_code":"account_pool_exhausted","until_ms":retry,
        "detail":{"message":"no compatible account is available","limit_window":"credit"}});
    let unrelated = QuotaReplay {
        routing_quota_wait: QuotaWait {
            provider_reset_at_ms: Some(retry as i64),
        },
    };
    project_account_cause(&mut answer, Some(unrelated), now);
    assert_eq!(
        answer["detail"]["causes"],
        json!([{"code":"credit_exhausted","group":"limit"}])
    );
    assert_eq!(answer["until_ms"], retry);
}

#[cfg(test)]
#[test]
fn a_hold_stored_without_pool_reset_replays_without_it() {
    let request = ContinueRequest::new(
        "run",
        "admission",
        "conversation",
        "decision",
        cortexkit_role_routing::account_continue::ExhaustedAccount::new(
            "credential-1",
            "account-1",
            "seven_day",
            1_800_000_000_000,
        ),
        "selection",
    );
    let legacy = json!({"kind":"hold","routing_code":"account_pool_exhausted",
        "detail":"no compatible account is available","until_ms":1_800_000_060_000_u64});
    let record = V1Recorded {
        body_json: serde_json::to_string(&request).unwrap(),
        answer_json: legacy.to_string(),
    };
    assert_eq!(standing(record, &request).unwrap(), legacy);
}

/// Whether the credential still has a block from a refusal that its reading
/// contradicted.
fn has_contradicted_block(
    classes: Option<&ClassContext>,
    provider: &str,
    model: &str,
    credential: &str,
) -> bool {
    classes.is_some_and(|classes| {
        classes.rechecks.iter().any(|origin| {
            origin.provider == provider
                && origin.model.as_deref() == Some(model)
                && origin.credential_id.as_deref() == Some(credential)
                && contradicted_limit(origin).is_some()
        })
    })
}

fn record_signed_out(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    runner: &str,
    provider: &str,
    request: &ContinueRequest,
    body_json: &str,
) -> RouteStateResult<()> {
    let code = striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE;
    let fingerprint = ctx.classes.as_ref().and_then(|classes| {
        match classes
            .credentials
            .signed_out_fingerprint(&request.exhausted.credential_id)
        {
            crate::broca_credentials::ListingLookup::Listed(value) => Some(value),
            _ => None,
        }
    });
    // Routing's non-quota evidence lasts at most one hour before one probe.
    // Vault usability is separate: needs_reauth never admits even that probe.
    // If the vault stays usable throughout, the hourly probe deliberately
    // departs from 0.7.20 CONTRACT.md lines 1269–1275 and 1311–1313, which
    // otherwise require vault-confirmed recovery from sign-in loss.
    tx.record_credential_refusal(
        &striatum_core::route_state_store::CredentialRefusal {
            provider_id: provider.into(),
            credential_id: request.exhausted.credential_id.clone(),
            code: code.into(),
        },
        fingerprint.as_deref(),
        None,
        (request.exhausted.observed_at_ms as i64).min(ctx.now_ms),
    )?;
    tx.insert_observation(&AccountObservationRow {
        observation_id: new_id("aco"),
        principal: principal.into(),
        runner: runner.into(),
        event_id: new_id("continue-event"),
        kind: code.into(),
        admission_id: Some(request.admission_id.clone()),
        bound: true,
        observation_json: body_json.into(),
        effects_json: json!([{"effect":"signed_out_fence"}]).to_string(),
        received_at: ctx.now_ms,
    })
}

#[cfg(test)]
pub(crate) fn continue_account(
    request: &ContinueRequest,
    principal: &str,
    runner: &str,
    project: Option<&str>,
    ctx: &Ctx<'_>,
) -> Result<Value, Refusal> {
    let decision = RequestDecision::read(ctx.store, Some(&request.previous_decision_id));
    continue_account_with_call(
        request, principal, runner, project, ctx, None, None, None, &decision, None, None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn continue_account_with_call(
    request: &ContinueRequest,
    principal: &str,
    runner: &str,
    project: Option<&str>,
    ctx: &Ctx<'_>,
    call: Option<call_log::AccountCall>,
    budget: Option<crate::routing_v1::budget::Pass>,
    limits: Option<&AccountLimits>,
    // The one that `previous_decision_id` names.
    decision: &RequestDecision,
    choice: Option<cortexkit_role_routing::errors::SpendingChoice>,
    origin: Option<ContinuationOrigin>,
) -> Result<Value, Refusal> {
    let local_choice = choice.clone().filter(|_| budget.is_none());
    let budget = budget.or_else(|| {
        local_choice
            .as_ref()
            .map(|_| crate::routing_v1::budget::Pass::choice_probe())
    });
    // Expired offers are released by the command below before it decides
    // (`AccountCommand::release_expired`); this read sends no command.
    // A recorded selection replays inside the writer command below, where
    // the keyed lookup sees every earlier command, including this batch's.
    for (field, value) in [
        (
            "exhausted.observed_at_ms",
            Some(request.exhausted.observed_at_ms),
        ),
        ("exhausted.resets_at_ms", request.exhausted.resets_at_ms),
    ] {
        if value.is_some_and(|value| value > i64::MAX as u64) {
            return Err(Refusal::invalid_request(
                field,
                "timestamp exceeds the stored range",
            ));
        }
    }
    // A runner reports the vault's workspace id with the seat's credential;
    // routing's admission names that seat's own key.
    let seated;
    let request = match ctx.classes.as_ref().map(|c| &c.credentials.seat_accounts) {
        Some(seats) if !seats.is_empty() => {
            let mut copy = request.clone();
            copy.exhausted.account = seats.incoming_one(
                &request.exhausted.account,
                Some(&request.exhausted.credential_id),
            );
            seated = copy;
            &seated
        }
        _ => request,
    };
    let billing = request.exhausted.limit_window == BILLING_EXHAUSTED;
    let project_nonpayable = decision.project_nonpayable();
    let evidence = budget
        .as_ref()
        .and_then(|pass| pass.choice_continuation_inputs());
    let current = if budget
        .as_ref()
        .is_some_and(|pass| pass.at_choice_dispatch())
    {
        evidence
            .and_then(|cached| cached.get())
            .cloned()
            .ok_or_else(|| {
                unavailable(RouteStateStoreError::other(
                    "continuation is missing its original request evidence",
                ))
            })?
    } else {
        let selection = decision
            .get()
            .map_err(unavailable)?
            .and_then(|decision| Some((decision.binding()?, decision.facts())));
        // Model-pinned runs have an account decision, but no selection ledger.
        // Account decisions are authority only within the admission that made them.
        let previous = match selection {
            Some((selection, facts)) => Some(PreviousDecision {
                provider: selection.provider.clone(),
                model: selection.model.clone(),
                selection: Some(selection.clone()),
                facts: Some(facts.clone()),
                recorded_account_decision: None,
                model_was_named: decision.model_was_named(),
            }),
            None => ctx
                .store
                .account_decision(&request.previous_decision_id)
                .map_err(unavailable)?
                .filter(|decision| {
                    decision.principal == principal
                        && decision.admission_id.as_deref() == Some(&request.admission_id)
                        && decision.mode == DECISION_MODE_SERVE
                        && decision.outcome == "admit"
                })
                .map(|decision| PreviousDecision {
                    provider: decision.provider,
                    model: decision.model,
                    selection: None,
                    facts: None,
                    recorded_account_decision: Some(decision.decision_json),
                    model_was_named: false,
                }),
        };
        let bound = previous
            .as_ref()
            .is_some_and(|previous| previous.selection.is_some());
        let origin = match origin {
            Some(origin) => origin,
            None => ContinuationOrigin::read(
                ctx.store,
                principal,
                &request.admission_id,
                ctx.now_ms,
                false,
            )?,
        };
        let cost = origin
            .admitted
            .as_ref()
            .map(CostFact::from_admission)
            .transpose()
            .map_err(unavailable)?
            .flatten();
        let (original, input) = inputs::original(request, principal, runner, bound, origin, ctx)?;
        let original_decision = evidence.map(|_| {
            let id = original
                .as_ref()
                .and_then(|body| body["decision_id"].as_str());
            if id == Some(&request.previous_decision_id) {
                decision.clone()
            } else {
                RequestDecision::read(ctx.store, id)
            }
        });
        let evidence_value = ContinuationChoiceInputs {
            previous,
            original,
            input,
            original_decision,
            cost,
        };
        if let Some(evidence) = evidence {
            let _ = evidence.set(evidence_value.clone());
        }
        evidence_value
    };
    let ContinuationChoiceInputs {
        previous,
        original,
        input,
        original_decision,
        cost,
    } = current;
    let rule = cost.as_ref().map(|fact| fact.rule);
    let restricted = rule.is_some();
    let parsed = match original
        .as_ref()
        .filter(|body| body.is_object())
        .map(|body| {
            let mut body = body.clone();
            body["caller"] = json!({"runner":runner});
            body["model_decision_id"] = body["decision_id"].clone();
            body["head_turn"] = json!(request.head_turn);
            body["mode"] = json!("admit");
            body["expected_pin"] = Value::Null;
            body["admission_id"] = json!(if budget.is_some() {
                crate::routing_v1::budget::continuation_id(principal, &request.selection_id)
            } else {
                new_id("continue")
            });
            body["pool"] = json!(request.exhausted.pool);
            serde_json::from_value::<AccountForParams>(body).map(|mut params| {
                params.admission_id_generated = true;
                params.call = call.clone();
                params.budget = budget.clone();
                params.continuation_input = input.clone();
                params.cost_restriction.clone_from(&cost);
                // A run that moved before names its first selection here, and
                // the request the copy that the last move made of it.
                params.decision = original_decision.clone().unwrap_or_else(|| {
                    if project_nonpayable
                        || params.model_decision_id.as_ref() == Some(&request.previous_decision_id)
                    {
                        decision.clone()
                    } else {
                        RequestDecision::read(ctx.store, params.model_decision_id.as_deref())
                    }
                });
                params.service_tier_chosen = params.service_tier;
                params.use_catalog_spelling(ctx.classes.as_ref());
                params
            })
        })
        .transpose()
    {
        Ok(parsed) => parsed,
        Err(_) => None,
    };
    let paid_preparation = ctx
        .classes
        .as_ref()
        .filter(|_| billing && !restricted)
        .map(|classes| {
            let mut classes = classes.clone();
            // Check the bound tier against the listing even if every key that
            // supports it is currently blocked. A blocked key is removed before
            // any allocation or wake-time calculation.
            classes.replace_refusals(Vec::new());
            classes.replace_rechecks(
                classes
                    .rechecks
                    .iter()
                    .filter(|origin| !matches!(origin.kind.as_str(), "credential" | "pool_billing"))
                    .cloned()
                    .collect(),
            );
            Ctx {
                classes: Some(classes),
                store: ctx.store,
                accounts: ctx.accounts,
                flags: ctx.flags,
                policy: ctx.policy,
                now_ms: ctx.now_ms,
            }
        });
    let mut original_class = None;
    let mut bound_tier = None;
    let mut bound_retry_preparation = false;
    let quota_continuation = !billing && request.exhausted.limit_window != "signed_out";
    let mut refusal_tier = parsed.as_ref().and_then(|params| params.service_tier);
    let prepared = parsed.as_ref().map(|params| {
        let ctx = paid_preparation.as_ref().unwrap_or(ctx);
        let (prepared, rows) = if billing && !restricted {
            (prepare_billing_roster(params, ctx), None)
        } else {
            admission::prepare_quota_continuation_roster(params, ctx)
        };
        original_class = rows;
        let (mut roster, mut fenced, class, bound) = prepared?;
        refusal_tier = bound.as_ref().map(|bound| bound.tier).or(refusal_tier);
        bound_tier = bound;
        if let (Some(input), Some(classes), Some(roster)) = (&input, &ctx.classes, &mut roster.roster) {
            for account in &mut roster.accounts {
                account.credentials.retain(|credential| input.compatible(classes, &credential.credential_id, restricted));
            }
            roster.accounts.retain(|account| !account.credentials.is_empty());
        }
        let inputs_pending = ctx.classes.as_ref().is_some_and(|classes| {
            crate::service_tiers::unobserved_account_input(&classes.credentials).is_some()
                || crate::routing_v1::runners::tier_view_unknown(
                    &classes.credentials,
                    &params.caller.runner,
                    ctx.now_ms,
                )
        });
        if inputs_pending && input.is_some() && params.service_tier.is_some_and(|tier| !tier.is_standard()) {
            return Err(OpReply::typed("account_selection_unavailable",
                "routing has not observed the inputs needed to preserve the admission's service tier",
                json!({})));
        }
        if (params.model_decision_id.is_some() || input.is_some()) && !inputs_pending {
            if !restricted && quota_continuation
                && bound_tier.as_ref().is_some_and(|bound| !bound.tier.is_standard())
                && !roster_has_tier_candidate(&roster, params)
            {
                // Choose the retry time inside the account command, after it
                // reads this run's sign-out and billing exclusions.
                bound_retry_preparation = true;
                return Ok((roster, fenced, class));
            }
            let mut params = params.clone();
            let held_until = if billing || restricted { None } else { fenced
                .values()
                .copied()
                .chain(ctx.classes.iter().flat_map(|classes| {
                    classes
                        .reserved_probe_accounts(
                            &normalize(&params.provider),
                            &params.model,
                            &params,
                        )
                        .into_iter()
                        .map(|(_, until)| until)
                }))
                .filter(|until| *until > ctx.now_ms)
                .min() };
            let chosen = prepare_service_tier(&mut params, ctx, &mut roster, class, held_until, &mut fenced, input.is_some(), OwnLogin::None)?;
            if input.is_some() && chosen != params.service_tier {
                return Err(bound_service_tier_refusal(&params));
            }
            refusal_tier = chosen;
        }
        // Billing only uses preparation to recognize permanent disjointness.
        // These diagnostics aggregate clocks before payment and run exclusions
        // are known, so a timed diagnostic cannot override that result.
        if (billing && !inputs_pending) || (!billing
            && route_fence_refusal(&roster, &fenced, params, ctx.now_ms, None).is_none()
            && ctx.classes.as_ref().is_some_and(|classes| {
                empty_roster_refusal(
                    classes,
                    &normalize(&params.provider),
                    &params.model,
                    class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly,
                    &fenced,
                    ctx.now_ms,
                    Some(params),
                )
                .is_none()
            }))
        {
            if let Some(reply) = disjoint_candidates_refusal(params, ctx, &roster, class) {
                return Err(reply);
            }
        }
        if billing && inputs_pending && roster.roster.as_ref().is_none_or(|r| r.accounts.is_empty()) {
            return Err(OpReply::typed("account_selection_unavailable",
                "routing has not observed the account inputs needed to offer a replacement", json!({})));
        }
        Ok((roster, fenced, class))
    });
    #[cfg(test)]
    let prepared = PREPARATION_FAILURES
        .lock()
        .unwrap()
        .remove(&request.selection_id)
        .map(|failure| Some(Err(failure)))
        .unwrap_or(prepared);
    // Quota holds and sign-in fences remove credentials before allocation. Keep
    // their compatible roster for wake times, never for allocating an offer.
    let reset_roster = match (&ctx.classes, &parsed, billing) {
        (Some(classes), Some(params), false) if !restricted => {
            let mut classes = classes.clone();
            let sign_in: BTreeSet<_> = classes
                .refusals
                .iter()
                .filter(|fence| {
                    fence.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE
                })
                .map(|fence| (fence.provider_id.clone(), fence.credential_id.clone()))
                .collect();
            let rechecks = classes
                .rechecks
                .iter()
                .filter(|origin| {
                    !(origin.kind == "credential"
                        && origin.credential_id.as_ref().is_some_and(|credential| {
                            sign_in.contains(&(origin.provider.clone(), credential.clone()))
                        }))
                })
                .cloned()
                .collect();
            let refusals = classes
                .refusals
                .iter()
                .filter(|fence| {
                    !crate::credential_fences::is_billing_code(&fence.code)
                        && !sign_in
                            .contains(&(fence.provider_id.clone(), fence.credential_id.clone()))
                })
                .cloned()
                .collect();
            classes.replace_refusals(refusals);
            classes.replace_rechecks(rechecks);
            classes.route_fences.clear();
            let reset_ctx = Ctx {
                store: ctx.store,
                accounts: ctx.accounts,
                flags: ctx.flags,
                policy: ctx.policy,
                now_ms: ctx.now_ms,
                classes: Some(classes),
            };
            admission::prepare_quota_continuation_roster(params, &reset_ctx)
                .0
                .ok()
                .map(|(roster, _, _, _)| roster)
        }
        _ => None,
    };
    // Keep the failed login's current vault binding and quota reading so the
    // allocator can explain a move while the login is out of the offer roster.
    let continuation_pin_view = previous.as_ref().and_then(|previous| {
        let classes = ctx.classes.as_ref()?;
        let fact = classes.fact_for(&previous.provider, &previous.model)?;
        let login = classes
            .credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == request.exhausted.credential_id && row.state == "active")?;
        (classes.account_id(login) == request.exhausted.account)
            .then(|| std::sync::Arc::new(classes.view(login, fact)))
    });
    // Read quota state before taking the store writer lock, as ordinary observations do.
    let roster_facts: BTreeMap<_, _> = previous
        .iter()
        .map(|previous| {
            let roster = roster_for(ctx, &previous.provider).roster;
            (
                previous.provider.clone(),
                ProviderRosterFacts {
                    digest: roster
                        .as_ref()
                        .map(|r| r.view_digest.clone())
                        .unwrap_or_default(),
                    listed: roster
                        .iter()
                        .flat_map(|r| &r.accounts)
                        .flat_map(|a| &a.credentials)
                        .map(|c| c.credential_id.clone())
                        .collect(),
                    readings: roster
                        .iter()
                        .flat_map(|r| &r.accounts)
                        .filter_map(|a| Some((a.account_id.clone(), a.quota.clone()?)))
                        .collect(),
                },
            )
        })
        .collect();
    let body_json = serde_json::to_string(request).map_err(unavailable)?;
    #[cfg(test)]
    admission::run_after_roster_hook(&request.selection_id);
    let store = ctx.store;
    if let Some(pass) = &budget {
        pass.prepare_choice_commit(ctx.classes.as_ref());
    }
    let ctx = ctx.command_context();
    let request = request.clone();
    let principal = principal.to_owned();
    let runner = runner.to_owned();
    let project = project.map(str::to_owned);
    let limits = limits.cloned();
    let pending = budget.as_ref().and_then(|pass| pass.pending_save());
    crate::routing_v1::budget::execute_continuation(store, pending.clone(), budget.clone(), move |tx| {
        let ctx = &ctx;
        let request = &request;
        let principal = principal.as_str();
        let runner = runner.as_str();
        let project = project.as_deref();
        if choice.is_none() {
            tx.release_expired(ctx.now_ms)?;
            tx.release_expired_continuations(ctx.now_ms)?;
        }
        if let Some(first) = tx.continuation(principal, &request.selection_id)? {
            if let Some(pass) = &budget { pass.mark_replay(); }
            return Ok(standing(first, request));
        }
        if let Some(pass) = &budget {
            pass.check_choice_commit(tx)?;
        }
        if let Some(refusal) = pending.as_ref().and_then(|pending| pending.owner_refusal()) {
            return Ok(Err(refusal));
        }
        if let Some(refusal) = budget.as_ref().and_then(|pass| pass.retry_approval()) {
            return Err(crate::routing_v1::accounts::AdmissionError::Refusal(refusal));
        }
        let mut reservation = None;
        let mut quota_replay = None;
        let mut billing_marker = None;
        let answer = (|| -> Result<ContinueAnswer, crate::routing_v1::accounts::AdmissionError> {
            let Some(admitted) = tx.admission(principal, &request.admission_id)? else { return Ok(refuse("unknown_decision", "admission is unknown")); };
            if matches!(admitted.state.as_str(), "finished" | "released") {
                return Ok(refuse("unknown_decision", &format!("admission is {}; it cannot continue", admitted.state)));
            }
            let Some(previous) = &previous else { return Ok(refuse("unknown_decision", "previous decision is unknown")); };
            let Some(original) = &original else {
                return Ok(if input.is_some() { invalid_stored_state() } else if billing { unknown_pay_per_use() } else { refuse("unknown_decision", "admission predates continuation support") });
            };
            if !original.is_object() || parsed.is_none() { return Ok(invalid_stored_state()); }
            let same_model = parsed.as_ref().is_some_and(|params| {
                let spelled = |model| ctx.classes.as_ref().map_or(model, |classes| classes.catalog_spelling(&admitted.provider, model));
                spelled(params.model.as_str()) == spelled(admitted.model.as_str())
            });
            if normalize(original["provider"].as_str().unwrap_or("")) != admitted.provider || !same_model {
                return Ok(invalid_stored_state());
            }
            if previous.selection.is_none() && original["decision_id"].is_string() {
                return Ok(refuse("unknown_decision", "previous decision is not the run's selection"));
            }
            let current_id = if original["decision_id"] == request.previous_decision_id
                || (previous.selection.is_none() && admitted.decision_id == request.previous_decision_id) {
                request.admission_id.clone()
            } else {
                let Some(id) = tx.continued_reservation(principal, &request.admission_id, &request.run_id, &request.previous_decision_id)? else {
                    return Ok(refuse("unknown_decision", "previous decision does not belong to the run"));
                };
                id
            };
            let Some(current) = tx.admission(principal, &current_id)? else {
                return Ok(refuse("unknown_decision", "previous decision does not belong to the run"));
            };
            let salt = tx.salt(ctx.now_ms, fresh_salt)?;
            if previous.selection.as_ref().is_some_and(|selection| selection.runner_module != runner
                || (!billing && project.is_some_and(|project| selection.project_id.as_deref() != Some(project))))
                || admitted.run_id.as_deref() != Some(&request.run_id)
                || admitted.state != "started"
                || admitted.conversation_hash != conversation_hash(&salt, principal, &request.conversation_key)
                || (billing && (current.state != "started" || current.run_id.as_deref() != Some(&request.run_id)))
                || previous.provider != current.provider || previous.model != current.model
                || current.credential_id != request.exhausted.credential_id || current.account_id != request.exhausted.account {
                return Ok(refuse("unknown_decision", "previous decision does not match the run"));
            }
            if let Some(recorded) = &previous.recorded_account_decision {
                cost::validate_recorded_fact(recorded, &current.pin_id)?;
            }
            // The original grant prepares the roster; a later move takes its
            // rule from the authenticated reservation that actually served it.
            cost::check_decision_rule(rule, cost::pin_rule(&admitted.pin_id)?)?;
            let inherited = CostFact::from_admission(&current)?;
            cost::check_decision_rule(rule, inherited.as_ref().map(|fact| fact.rule))?;
            if tx.continuation_has_used_successor(principal,&request.admission_id,&request.run_id,&request.previous_decision_id)? {
                return Ok(refuse("unknown_decision", "previous decision is no longer current"));
            }
            let preparation_refusal = prepared.as_ref().and_then(|result| result.as_ref().err()).and_then(preparation_answer);
            if billing {
                if project_nonpayable || parsed.as_ref().is_some_and(|params| params.decision.project_nonpayable()) {
                    return Ok(unknown_pay_per_use());
                }
                if !input.as_ref().zip(ctx.classes.as_ref()).is_some_and(|(input, classes)| {
                    input.known_pay_per_use(classes, &current.credential_id)
                }) {
                    return Ok(unknown_pay_per_use());
                }
                if !serde_json::from_str::<Value>(&current.reply_json).is_ok_and(|reply| reply["account"]["method"].is_string()) {
                    return Ok(invalid_stored_state());
                }
                if let Some(answer @ ContinueAnswer::Refuse(refusal)) = &preparation_refusal {
                    if refusal.routing_code == "unknown_decision"
                        || (refusal.routing_code == "account_unservable" && refusal.detail["reason"] == "stored_state_invalid") {
                        return Ok(answer.clone());
                    }
                }
            }
            if let Some(budget) = &budget {
                let saved = |row: &striatum_store::AccountAdmissionRow| {
                    crate::routing_v1::budget::saved_hold(&row.request_mode, &row.reply_json)
                };
                budget.note_saved_hold(tx, || match saved(&admitted) {
                    Ok(None) => saved(&current),
                    other => other,
                }, None);
                if let Some(refusal) = budget.owner_refusal() {
                    return Err(crate::routing_v1::accounts::AdmissionError::Refusal(refusal));
                }
            }
            let provider = &previous.provider;
            if billing && !budget.as_ref().is_some_and(|pass| pass.is_choice_probe()) {
                billing_marker = Some(billing_evidence(tx, ctx, principal, request, &current)?);
            }
            if tx.model_is_retired(provider, &previous.model)? {
                return Ok(ContinueAnswer::Refuse(ContinueRefusal::new("account_unservable",
                    json!({"reason":striatum_core::REASON_DEPRECATED_UPSTREAM}))));
            }
            let policy = ctx.provider_policy(provider);
            let scoped = CommandContext {
                policy: policy.clone(),
                reply_limits: limits.clone().map(|settings| AdmissionLimits {
                    limits: settings,
                    consumer: previous.selection.as_ref().map(|selection| selection.consumer.clone()),
                }),
                ..ctx.clone()
            };
            let family = policy.family_for_model(&previous.model);
            let pool = admission::request_pool(request.exhausted.pool.as_deref(), provider, &previous.model);
            let reported_at = request.exhausted.observed_at_ms as i64;
            let reported_reset = request.exhausted.resets_at_ms.map(|at| at as i64).filter(|at| *at > reported_at);
            let same_refusal_at = reported_at.min(ctx.now_ms);
            let report_pool = striatum_core::accounts::PoolKey::for_report(
                Some(&request.exhausted.limit_window), request.exhausted.pool.as_deref(), family,
            );
            let reported_pool = report_pool.clone().filter(|pool| pool.window_minutes.is_some());
            // The runner may have sent the reset in its bound observation even
            // if it does not repeat the timestamp in the continuation request.
            let (observed_reset, same_pool_reset, credit_reset) = if !billing && reported_reset.is_none() && request.exhausted.limit_window != "signed_out" {
                load_fences(tx, provider)?.iter().filter(|fence| {
                    fence.account_id == current.account_id && fence.observed_at_ms == same_refusal_at
                         && fence.applies_to(&previous.model, family, pool.as_deref(), &policy.model_pools)
                }).fold((None, None, None), |(latest, same_pool, credit), fence| {
                    let at = fence.reset.at_ms().filter(|at| *at > reported_at);
                    let matching = (reported_pool.is_some() && reported_pool == fence.pool).then_some(at).flatten();
                    // A reported provider credit window can date a snapshot, but
                    // is not a usage window for scheduling saved resets.
                    let matching_credit = (request.exhausted.limit_window == "credit" && report_pool == fence.pool).then_some(at).flatten();
                    (latest.max(at), same_pool.max(matching), credit.max(matching_credit))
                })
            } else { (None, None, None) };
            let own_reset = reported_reset.or(observed_reset);
            let provider_reset = reported_reset.or(same_pool_reset);
            // A later reading with the window at most half used proves that the
            // limit was set back, by a saved reset or by itself. With a single
            // account it's this one that the run waits for.
            // Where the refusal left a block that readings contradict, the block's
            // own evidence decides (`contradicted_limit_set_back`).
            let contradicted = has_contradicted_block(ctx.classes.as_ref(), provider, &previous.model, &current.credential_id);
            let set_back = !billing && request.exhausted.limit_window != "signed_out" && !contradicted
                && roster_facts.get(provider).and_then(|facts| facts.readings.get(&current.account_id)).is_some_and(|reading| {
                    striatum_core::accounts::pools::shows_reset(reported_pool.as_ref(), same_refusal_at, reading, ctx.now_ms, &policy)
                });
            let still_exhausted = !billing && !set_back && own_reset.is_none_or(|at| at > ctx.now_ms);
            let evidence = tx.run_evidence()?;
            let billing_excluded = evidence.billing_exclusions(principal, &request.run_id);
            let mut signed_out = evidence.trusted_signed_out_exclusions(principal, &request.run_id);
            if !billing {
                signed_out.extend(tx.signed_out_credentials(principal, &request.admission_id, &request.run_id)?);
            }
            // The stored admission authenticates this sign-in signal. It is not
            // quota exhaustion or a provider's refusal of a key for every use.
            if request.exhausted.limit_window == "signed_out" {
                record_signed_out(tx, ctx, principal, runner, provider, request, &body_json)?;
                signed_out.insert(current.credential_id.clone());
            } else if still_exhausted && observed_reset.is_none() {
                // A fresh quota refusal uses the ordinary observation path. A
                // held run reuses its original evidence, so a re-ask after the
                // known reset must not record a new fence for the old refusal.
                let raw = json!({"event_id":new_id("continue-event"), "caller":{"runner":runner},
                    "kind":"account_limit_exhausted", "admission_id":current_id, "run_id":request.run_id,
                    "served_account_id":request.exhausted.account, "credential_id":request.exhausted.credential_id,
                    "limit_window":request.exhausted.limit_window, "pool":request.exhausted.pool,
                    "resets_at_ms":request.exhausted.resets_at_ms, "retry_after_s":request.exhausted.retry_after_s,
                    "resets_at_source":reported_reset.map(|_| "body"),
                    "observed_at_ms":request.exhausted.observed_at_ms});
                let observation: ObserveParams = serde_json::from_value(raw.clone()).map_err(|e|RouteStateStoreError::other(e.to_string()))?;
                record_observation(tx,&scoped,principal,principal,false,false,true,&observation,&raw,&roster_facts)?;
            }
            if !ctx.flags.enabled {
                if project_nonpayable {
                    let refusal = Refusal::account_unservable(
                        cortexkit_role_routing::errors::AccountUnservableReason::NoEligibleAccount, vec![], vec![]);
                    return Ok(ContinueAnswer::Refuse(ContinueRefusal::new(refusal.code.as_str(), json!(refusal.detail))));
                }
                return Ok(refuse("account_selection_disabled", "account selection is disabled"));
            }
            if let Some(answer) = budget.as_ref().and_then(|pass| pass.continuation_answer()) {
                return Ok(answer);
            }
            if original.get("requested_account").is_some_and(|value| !value.is_null()) {
                return Ok(ContinueAnswer::Refuse(ContinueRefusal::new("pin_unavailable", json!({"reason":"caller_pinned"}))));
            }
            let Some(classes) = ctx.classes.as_ref() else { return Ok(refuse("unknown_decision", "previous authentication method is unknown")); };
            let Ok(committed) = serde_json::from_str::<Value>(&current.reply_json) else {
                return Ok(invalid_stored_state());
            };
            if !committed["account"]["method"].is_string() {
                return Ok(invalid_stored_state());
            }
            let Some(method) = committed["account"]["method"].as_str().filter(|method|*method!="unknown") else {
                return Ok(refuse("unknown_decision", "previous authentication method is unknown"));
            };
            let excluded = |id: &str| signed_out.contains(id) || billing_excluded.contains(id);
            let clock_candidates = original_class.as_ref().filter(|_| quota_continuation).map(|class| {
                retry_candidates(classes, class, parsed.as_ref().unwrap(), |id| {
                    !excluded(id)
                        && classes.method(id) == method
                        && input.as_ref().is_none_or(|input| input.compatible(classes, id, restricted))
                        && bound_tier.as_ref().is_none_or(|bound| bound.supports(id))
                })
            });
            let in_retry_scope = |id: &str| {
                clock_candidates.as_ref().map_or_else(|| !excluded(id), |rows| rows.contains_key(id))
            };
            let with_snapshot = |hold: ContinueHold, params: &AccountForParams, blocks: Option<&[(String, Fence)]>, keep_free_percent: Option<f64>| {
                if !pool_reset_hold(&hold) {
                    return hold;
                }
                let Some(route) = original_class.as_ref().map(|class| class.reborrow(classes)) else {
                    return hold;
                };
                let tier_logins = refusal_tier.filter(|tier| !tier.is_standard() && bound_tier.is_none())
                    .map(|tier| pool_reset::unbound_tier_logins(classes, &route, params, tier));
                // Before the writer loads the blocks, use the stored block
                // evidence in the class snapshot. Keep past-reset blocks too.
                let fences = blocks.map(|blocks| blocks.iter().map(|(_, fence)| fence.clone()).collect::<Vec<_>>());
                let snapshot = pool_reset::collect(classes, pool_reset::Request {
                    params,
                    class: Some(&route),
                    policy: &policy,
                    tier: refusal_tier,
                    fences: fences.as_deref(),
                    report: Some(pool_reset::Report {
                        account: &current.account_id,
                        credential: &current.credential_id,
                        window: &request.exhausted.limit_window,
                        pool: report_pool.as_ref(),
                        observed_at_ms: same_refusal_at,
                        provider_reset: provider_reset.or(credit_reset).and_then(|at| u64::try_from(at).ok()),
                        set_back,
                        still_exhausted,
                    }),
                    keep_free_percent: keep_free_percent.unwrap_or_else(|| params.keep_free_percent(Some(classes))),
                    running_account: Some(&current.account_id),
                    // A failed saved-reset attempt does not replace the first
                    // quota refusal or its evidence.
                    at_limit: None,
                    last_percent: None,
                    apply_size: true,
                }, |_, credential| {
                    classes.method(credential) == method
                        && !billing_excluded.contains(credential)
                        && !signed_out.iter().any(|id| id == credential)
                        && input.as_ref().is_none_or(|input| input.compatible(classes, credential, restricted))
                        && bound_tier.as_ref().is_none_or(|bound| bound.supports(credential))
                        && tier_logins.as_ref().is_none_or(|allowed| allowed.contains(credential))
                });
                match snapshot {
                    Some(snapshot) => hold.with_pool_reset(snapshot),
                    None => hold,
                }
            };
            let (mut roster, route_fenced, class) = match prepared.clone() {
                Some(Ok(prepared)) => prepared,
                _ => {
                    let answer = preparation_refusal.unwrap_or_else(|| ContinueAnswer::Hold(ContinueHold::new(
                        "account_selection_unavailable", json!("no compatible account is available"),
                    )));
                    return Ok(match (billing, answer, parsed.as_ref()) {
                        (true, answer, _) => billing_preparation_answer(answer),
                        (false, ContinueAnswer::Hold(hold), Some(params)) => {
                            ContinueAnswer::Hold(with_snapshot(hold, params, None, None))
                        }
                        (_, answer, _) => answer,
                    });
                }
            };
            if bound_retry_preparation {
                let params = parsed.as_ref().unwrap();
                let until = clock_candidates.iter().flat_map(|rows| rows.values())
                    .filter_map(|account| route_fenced.get(*account).copied())
                    .chain(classes.reserved_probe_accounts_scoped(provider, &params.model, params, in_retry_scope)
                        .into_iter().map(|(_, at)| at))
                    .filter(|at| *at > ctx.now_ms)
                    .min();
                let reply = until.map_or_else(|| bound_service_tier_refusal(params), |at| {
                    because("route_fence", lost_probe_refusal(at, ctx.now_ms, Value::Null, json!([])))
                });
                return Ok(match preparation_answer(&reply).expect("bound-tier refusal has a known code") {
                    ContinueAnswer::Hold(hold) => ContinueAnswer::Hold(with_snapshot(hold, params, None, None)),
                    answer => answer,
                });
            }
            // A copy: the writer may run this command again, and each run
            // must start from the request as parsed.
            let mut params = parsed.clone().unwrap();
            let params = &mut params;
            params.cost_restriction = inherited;
            let paid = if billing && !restricted {
                let mut excluded = &signed_out | &billing_excluded;
                // The current refusal does not join the run's exclusions until its answer commits.
                excluded.insert(current.credential_id.clone());
                let candidates = PaidCandidates::for_command(tx, input.as_ref().unwrap(), classes, &roster, excluded)?;
                candidates.retain(&mut roster);
                if let Some(roster) = &mut roster.roster {
                    for account in &mut roster.accounts {
                        account.credentials.retain(|credential| params.offers_pair(&account.account_id, &credential.credential_id));
                    }
                    roster.accounts.retain(|account| !account.credentials.is_empty());
                }
                Some(candidates)
            } else {
                None
            };
            // Restricted allocation needs the reported account in the roster
            // to account for all its blocks and compute its return time.
            if let Some(roster) = &mut roster.roster {
                for account in &mut roster.accounts {
                    account.credentials.retain(|c|classes.method(&c.credential_id)==method && !excluded(&c.credential_id));
                }
                roster.accounts.retain(|a| (restricted || !still_exhausted || a.account_id != current.account_id) && !a.credentials.is_empty());
            }
            if !billing {
                refresh_blocks(tx,provider,roster.roster.as_ref().map_or(&[],|r|r.accounts.as_slice()),ctx.now_ms,&policy,classes.quota_without_source())?;
            }
            let blocks = load_blocks(tx,provider)?;
            let mut account_holds = BTreeMap::<&str, Option<i64>>::new();
            let mut fence_windows = BTreeMap::<&str, Vec<limit_window::Evidence>>::new();
             for (id, fence) in blocks.iter().filter(|(_, fence)| fence.applies_to(&previous.model, family, pool.as_deref(), &policy.model_pools)) {
                let reset = fence.reset.at_ms();
                // Leave past-reset fences to the ordinary admission allocator.
                // It checks for a binding reading and claims any due recovery
                // trial atomically; passing the reset does not clear evidence.
                // Older continuations stored this same report's reset as a
                // retry hint, so recognize it only with the original evidence.
                let old_continuation_fence = !billing && !still_exhausted && fence.account_id == current.account_id
                    && fence.observed_at_ms == same_refusal_at && fence.retry_hint_ms == own_reset;
                if reset.is_some_and(|at| at <= ctx.now_ms) || old_continuation_fence {
                    continue;
                }
                if !billing && reset.is_none() {
                    // Without a known reset, the recheck clock is the only
                    // recovery signal. Admission checks and claims the probe
                    // against the current clocks before offering the account.
                    let origin_key = json!([id]).to_string();
                    if classes.rechecks.iter().any(|origin| {
                        origin.kind == "account" && origin.quota && origin.origin_key == origin_key
                            && classes.origin_due(origin, &fence.account_id, &previous.model)
                    }) {
                        continue;
                    }
                }
                account_holds.entry(&fence.account_id).and_modify(|at| *at = (*at).max(reset)).or_insert(reset);
                fence_windows.entry(&fence.account_id).or_default().push((reset, classes.stored_fence_window(provider, fence)));
            }
            let candidates=params.request(principal,false).candidates;
            let wake_roster = if billing && !restricted { Some(&roster) } else { reset_roster.as_ref() };
            let compatible:Vec<_>=wake_roster.iter().filter_map(|r|r.roster.as_ref()).flat_map(|r|&r.accounts)
                .flat_map(|a|a.credentials.iter().map(move|c|(a,c)))
                .filter(|(a,c)|classes.method(&c.credential_id)==method && input.as_ref().is_none_or(|input|input.compatible(classes,&c.credential_id,restricted)) && !excluded(&c.credential_id) && candidates.as_ref().is_none_or(|candidates|candidates.contains(&a.account_id,&c.credential_id))).collect();
            let mut all_held = !compatible.is_empty();
            let mut until: Option<i64> = None;
            let mut windows = Vec::new();
            let mut reported_wait = None;
            for (account,credential) in compatible {
                let own_held = still_exhausted && account.account_id == current.account_id;
                let account_hold = account_holds.get(account.account_id.as_str());
                let mut wake_at = [
                    own_held.then_some(own_reset).flatten(),
                    (!billing).then(|| route_fenced.get(&account.account_id).copied()).flatten(),
                    classes.quota_hold_reset(provider, &credential.credential_id),
                    account_hold.copied().flatten(),
                ].into_iter().flatten().filter(|at| *at > ctx.now_ms).max();
                if !billing && classes.refusals.iter().any(|fence| fence.provider_id == *provider
                    && fence.credential_id == credential.credential_id
                    && fence.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE) {
                    for at in classes.rechecks.iter().filter(|origin| origin.kind == "credential"
                        && origin.provider == *provider && origin.credential_id.as_deref() == Some(&credential.credential_id))
                        .map(|origin| classes.recheck_hint(origin, &account.account_id, &previous.model))
                        .filter(|at| *at > ctx.now_ms) {
                        wake_at = Some(wake_at.map_or(at, |old| old.max(at)));
                    }
                }
                all_held &= own_held || account_hold.is_some() || wake_at.is_some();
                let window = if own_held && own_reset == wake_at {
                    let window = limit_window::runner_window(&request.exhausted.limit_window);
                    if let Some(window) = window.filter(|_| saved_reset::is_usage_window(
                        Some(&request.exhausted.limit_window), reported_pool.as_ref(),
                    )) {
                        // Keep the witness tied to this eligible account and
                        // window, not any other blocker with the same deadline.
                        reported_wait = Some((wake_at, window));
                    }
                    window
                } else if let Some(at) = wake_at {
                    (account_hold == Some(&Some(at))).then(|| {
                        limit_window::earliest(fence_windows.get(account.account_id.as_str()).into_iter().flatten().copied().filter(|(reset, _)| *reset == Some(at)))
                    }).flatten().or_else(|| classes.held_window(provider, &previous.model, &account.account_id, &credential.credential_id, at))
                } else {
                    limit_window::earliest(fence_windows.get(account.account_id.as_str()).into_iter().flatten().copied())
                };
                if own_held || account_hold.is_some() || wake_at.is_some() {
                    windows.push((wake_at, window));
                }
                if let Some(at) = wake_at {
                    until = Some(until.map_or(at, |old| old.min(at)));
                }
            }
            if let Some(roster) = roster.roster.as_mut().filter(|_| !restricted) {
                roster.accounts.retain(|a| !account_holds.contains_key(a.account_id.as_str()));
            }
            // Class/service-tier restrictions were prepared using the previous decision.
            // Bind the offered account only after creating its model decision, so the
            // previous decision keeps the credential and account that actually served it.
            let mut other_paid_wake = None;
            let mut serve = |tx: &mut crate::account_state::AccountCommand<'_>, params: &mut AccountForParams, opened: saved_reset::Opened| {
                params.opened = opened;
                let select_id = params.model_decision_id.take();
                let mut details = ServeDetails::after_choice_check();
                details.paid_candidates = paid.as_ref();
                details.continuation_retry_scope = Some(&in_retry_scope);
                details.continuation_wall = (restricted && still_exhausted)
                    .then_some((current.account_id.as_str(), own_reset));
                details.budget_select_id = select_id.as_deref();
                let result = serve_with_details(
                    tx, &scoped, principal, params, provider, &roster, None, None,
                    continuation_pin_view.clone(), &fingerprint(params), &mut details,
                );
                other_paid_wake = details.other_paid_wake;
                let keep_free_percent = details.effective_keep_free_percent;
                params.model_decision_id = select_id;
                let result = result?;
                admission::check_plan_reply(&result, params)?;
                Ok::<_, crate::routing_v1::accounts::AdmissionError>((result, keep_free_percent))
            };
            let (mut result, mut keep_free_percent) = serve(tx, params, Default::default())?;
            // A roster that this run's own refusal emptied has another code.
            let used_up = |reply: &OpReply| reply.code().is_some_and(|code| saved_reset::concerns(code)
                || (all_held && matches!(code, "auth_required" | "account_selection_unavailable")));
            if choice.is_none() && !billing && used_up(&result) && classes.quota.saved_resets.can_help() {
                let bound = previous.selection.is_some();
                let head = params.call.as_ref().is_some_and(|call| call.head_call);
                let wanted = !bound || head
                    || params.call.as_ref().is_some_and(|call| call.declares_wanted_work(&classes.config));
                let asker = saved_reset::Asker {
                    owner: Some(&request.admission_id),
                    // Each switch copies the selection with its facts.
                    may_ask: wanted && (!bound || head || previous.model_was_named),
                    may_be_let_through: wanted,
                    refused_account: (still_exhausted
                        && saved_reset::is_usage_window(Some(&request.exhausted.limit_window), reported_pool.as_ref()))
                        .then_some(current.account_id.as_str()),
                };
                let priced = class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;
                loop {
                    let next = saved_reset::next(classes, params, priced, &asker, |row| {
                        classes.method(&row.id) == method && !excluded(&row.id)
                            && input.as_ref().is_none_or(|input| input.compatible(classes, &row.id, restricted))
                            && (!restricted || bound_tier.as_ref().is_none_or(|bound| bound.supports(&row.id)))
                    });
                    match next {
                        saved_reset::Next::Refuse => break,
                        saved_reset::Next::Wait(retry_at_ms) => {
                            let mut hold = ContinueHold::new("account_pool_exhausted", json!({"waiting_for":crate::saved_resets::WAITING_FOR}));
                            hold.until_ms = Some(retry_at_ms.max(0) as u64);
                            return Ok(ContinueAnswer::Hold(hold));
                        }
                        saved_reset::Next::Retry(opened) => {
                            let (again, again_keep_free_percent) = serve(tx, params, opened)?;
                            if !used_up(&again) {
                                result = again;
                                keep_free_percent = again_keep_free_percent;
                                break;
                            }
                        }
                    }
                }
            }
            // Restricted allocation already chose a time from the covered
            // logins' evidence, without metered alternatives or probe clocks.
            if restricted && result.code() != Some("no_eligible_account") {
                if let Some(answer) = preparation_answer(&result) {
                    return Ok(answer);
                }
            }
            match result {
                OpReply::Result(result) => {
                    let id = result["reason"]["decision_id"].as_str().unwrap();
                    let row = tx.admission(principal,&params.admission_id)?.unwrap();
                    if let Some(facts) = &previous.facts {
                        let mut facts = facts.clone();
                        if restricted {
                            facts.cost_restriction = rule;
                        }
                        tx.link_continued_decision(&request.previous_decision_id,id,ctx.now_ms,row.admission_valid_until,&facts)?;
                        tx.bind_model_account(id,provider,&previous.model,&row.account_id,&row.credential_id)?;
                    } else {
                        // The reservation is new, but its account decision remains
                        // under the original admission so the next switch can name it.
                        tx.bind_continued_account_decision(id,&request.admission_id)?;
                    }
                    reservation=Some((id.to_owned(),params.admission_id.clone(),row.admission_valid_until));
                    let mut offer = ContinueOffer::new(row.credential_id,row.account_id,id,row.admission_valid_until.max(0) as u64);
                    if let Some(limits) = recorded_limits(&result).map_err(|error| RouteStateStoreError::other(error.to_string()))? {
                        offer = offer.with_limits(limits);
                    }
                    if result[crate::routing_v1::budget::PAID_CREDITS] == true {
                        offer = offer.with_paid_credits();
                    }
                    Ok(ContinueAnswer::Offer(offer))
                }
                OpReply::Error {code,detail,..} => {
                    if code == "account_unservable" || (!billing && code == "no_eligible_account") {
                        let (code, detail) = if code == "no_eligible_account" {
                            let refusal = Refusal::account_unservable(
                                cortexkit_role_routing::errors::AccountUnservableReason::NoEligibleAccount,
                                vec![], vec![],
                            );
                            (refusal.code.as_str().to_owned(), json!(refusal.detail))
                        } else {
                            (code, detail.unwrap_or_else(|| json!({})))
                        };
                        return Ok(ContinueAnswer::Refuse(ContinueRefusal::new(code, detail)));
                    }
                    if billing {
                        let other_at = until.into_iter().chain(other_paid_wake).min();
                        let queued = code == "concurrency_full";
                        let answer = billing_allocation_hold(code, detail, other_at, ctx.now_ms);
                        if let (true, ContinueAnswer::Hold(hold)) = (queued, &answer) {
                            if let Some(at) = hold.until_ms {
                                tx.retime_waiter(&(principal.to_owned(), admitted.conversation_hash.clone()), at as i64, ctx.now_ms);
                            }
                        }
                        return Ok(answer);
                    }
                    let refusal_reset = detail.as_ref().and_then(|d|d["reset_at_ms"].as_i64()).filter(|at|*at>ctx.now_ms);
                    if let Some(at) = refusal_reset {
                        until=Some(until.map_or(at,|old|old.min(at)));
                    }
                    if code == "account_pool_exhausted" {
                        if let Some(window) = detail.as_ref().and_then(limit_window::detail_window) {
                            windows.push((refusal_reset, Some(window)));
                        }
                    }
                    // A roster emptied by fences or this run's refusals is a
                    // wait for usable capacity, not a request for a new login.
                    let code = if (code == "auth_required" && (!signed_out.is_empty() || !billing_excluded.is_empty()))
                        || (all_held && matches!(code.as_str(), "auth_required" | "account_selection_unavailable")) {
                        "account_pool_exhausted".into()
                    } else { code };
                    // The run's conversation waits until the hold's `until_ms`,
                    // which may come before the refusal's own reset.
                    if code == "concurrency_full" {
                        if let Some(at) = until {
                            tx.retime_waiter(&(principal.to_owned(), admitted.conversation_hash.clone()), at, ctx.now_ms);
                        }
                    }
                    let mut hold_detail = json!("no compatible account is available");
                    if code == "account_pool_exhausted" && signed_out.is_empty() {
                        if let Some(window) = limit_window::earliest(windows.into_iter().filter(|(at, _)| *at == until)) {
                            hold_detail = json!({"message":"no compatible account is available", "limit_window":window});
                            if reported_wait == Some((until, window)) {
                                quota_replay = Some(QuotaReplay { routing_quota_wait: QuotaWait {
                                    provider_reset_at_ms: provider_reset.filter(|at| Some(*at) == until && *at > ctx.now_ms),
                                }});
                            }
                        }
                    }
                    let mut hold=ContinueHold::new(code,hold_detail);
                    hold.until_ms=until.map(|at|at as u64);
                    Ok(ContinueAnswer::Hold(with_snapshot(hold, params, Some(&blocks), keep_free_percent)))
                }
            }
        })()?;
        if budget.as_ref().is_some_and(|pass| pass.is_choice_probe()) {
            // Return eligibility without applying the staged observations or
            // recording a continuation answer.
            return Err(crate::routing_v1::accounts::AdmissionError::Preview(OpReply::Result(
                serde_json::to_value(answer).map_err(|error| RouteStateStoreError::other(error.to_string()))?,
            )));
        }
        let issuer = budget.as_ref().and_then(|pass| pass.card_issuer());
        let recorded = record_answer(request, &body_json, &answer, quota_replay, issuer)
            .map_err(|e| RouteStateStoreError::other(e.to_string()))?;
        let record = billing_marker.as_ref().map_or_else(|| ContinuationRecord::Plain(&recorded), |marker| {
            ContinuationRecord::Billing { record: &recorded, marker }
        });
        tx.record_continuation(principal,&request.selection_id,record,
            &request.run_id,&request.admission_id,&request.previous_decision_id,reservation.as_ref().map(|(id,res,until)|(id.as_str(),res.as_str(),*until)))?;
        Ok::<_, crate::routing_v1::accounts::AdmissionError>(serde_json::to_value(answer).map_err(unavailable).map(|mut reply| {
            project_account_cause(&mut reply, quota_replay, ctx.now_ms.max(0) as u64);
            reply
        }))
    }).or_else(|error| match error {
        crate::routing_v1::accounts::AdmissionError::Preview(OpReply::Result(reply)) => Ok(Ok(reply)),
        crate::routing_v1::accounts::AdmissionError::Budget if local_choice.is_some() =>
            Ok(Err(crate::routing_v1::spending_choice::retry(&local_choice.unwrap()))),
        other => Err(other),
    }).map_err(spending_error)?
}

pub(crate) fn spending_error(error: crate::routing_v1::accounts::AdmissionError) -> Refusal {
    match error {
        crate::routing_v1::accounts::AdmissionError::Store(error) => unavailable(error),
        crate::routing_v1::accounts::AdmissionError::Refusal(refusal) => refusal,
        crate::routing_v1::accounts::AdmissionError::Replay(_) => {
            unavailable("An admission replay cannot answer a continuation.")
        }
        crate::routing_v1::accounts::AdmissionError::Preview(_) => {
            unreachable!("preview handled by the allocator")
        }
        crate::routing_v1::accounts::AdmissionError::Budget => {
            unavailable("The paid login must be checked before it can be offered.")
        }
    }
}
