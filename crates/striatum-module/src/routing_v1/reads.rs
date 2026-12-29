//! Public model inventory and reads of immutable selection-time facts.

use super::{provider_refusal, refuse_unknown_members, store_refusal, Caller, Deps};
use cortexkit_role_routing::{budget, errors::Refusal, explain, select::SelectAnswer};
use serde_json::{json, Value};

#[cfg(test)]
#[path = "../causes/picker_tests.rs"]
mod picker_tests;

pub(super) fn consumer_models(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    use cortexkit_role_routing::consumer_models::{self, ConsumerModel, ConsumerModelsAnswer};
    use striatum_core::RouteStateStore;
    refuse_unknown_members(params, &["consumer"])?;
    let request = consumer_models::parse_consumer_models_request(params)?;
    let config = super::operator_config(deps);
    super::consumers::effective(&config).admit(&request.consumer, caller)?;
    let mut facts = deps.store.get_facts().map_err(store_refusal)?;
    let aliases = {
        let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
        credentials.catalog_targets(&facts)
    };
    striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
    deps.broca_credentials
        .lock()
        .map_err(store_refusal)?
        .price_facts(&mut facts, config.pricing());
    config.apply(&mut facts);
    let subscriptions = striatum_core::launch_policy::catalog_subscription_routes(
        facts.iter().map(striatum_core::ModelFact::route_id),
        &config.routing_policy_for(&request.consumer),
        &crate::provider_auth_types(None),
        &aliases,
    );
    let (key_plan_covered, alias_subscriptions, keyless) = {
        let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
        (
            crate::plan_coverage::key_plan_covered_routes(&credentials, &facts, &aliases, None),
            if aliases.is_empty() {
                Default::default()
            } else {
                crate::plan_coverage::key_plan_covered_routes(
                    &credentials,
                    &facts,
                    &aliases,
                    Some(&config.compiled_routing_policy().subscription),
                )
            },
            super::select::keyless::chat_routes(&config, &credentials, &facts, crate::now_ms()),
        )
    };
    let alias_plan = |route: striatum_core::RouteId<&str>| {
        !keyless.contains(&route as &dyn striatum_core::model_identity::RouteLookup)
            && alias_subscriptions.contains_exact(route)
    };
    let free = crate::plan_coverage::free_routes(&facts, &keyless, |fact| {
        let route = fact.route_id();
        striatum_core::billing::plan_pays(
            fact.billing_plane.as_ref(),
            if aliases.contains_key(&fact.provider_id) {
                alias_plan(route)
            } else {
                subscriptions.contains_exact(route) || key_plan_covered.contains_exact(route)
            },
        )
    });
    // Inventory is model-level, like the available-models list: sibling variants
    // contribute their best score without producing duplicate model rows.
    let mut models = std::collections::BTreeMap::new();
    for fact in &facts {
        let key = (fact.provider_id.clone(), fact.model_id.clone());
        let previous: Option<&&striatum_core::ModelFact> = models.get(&key);
        if previous.is_none_or(|old| fact.scores.elo.total_cmp(&old.scores.elo).is_gt()) {
            models.insert(key, fact);
        }
    }
    let mut answer = ConsumerModelsAnswer::new(
        deps.store.catalog_fingerprint().map_err(store_refusal)?,
        &request.consumer,
    );
    for ((provider, model), fact) in models {
        let capacity = striatum_core::CapacityId::from_parts(provider.as_str(), model.as_str());
        let model_key = capacity.legacy_capacity_key();
        let route = fact.route_id();
        let borrowed = aliases.contains_key(&provider);
        let key_covered = key_plan_covered.contains_exact(route)
            && !(borrowed
                && keyless.contains(&route as &dyn striatum_core::model_identity::RouteLookup));
        let mut entry = ConsumerModel::new(
            &provider,
            &model,
            fact.named_only
                || !config.route_allowed_on_plane(
                    &request.consumer,
                    &model_key,
                    false,
                    crate::config_overrides::RouteCost::of(
                        fact,
                        free.contains(&route as &dyn striatum_core::model_identity::RouteLookup),
                    ),
                    key_covered,
                ),
        );
        entry.elo = fact.scores.elo.is_finite().then_some(fact.scores.elo);
        entry.eq = fact.scores.eq.is_finite().then_some(fact.scores.eq);
        // This read describes standing subscription coverage, not whether an
        // account has quota right now. The settings decide first; a credential's
        // own cost setting covers a model the settings don't mark.
        let covered = if borrowed {
            alias_plan(route)
        } else {
            subscriptions.contains_exact(striatum_core::RouteId::with_capacity(capacity, None))
                || (key_covered
                    && crate::plan_coverage::route_plan_covered(
                        config
                            .compiled_routing_policy()
                            .subscription
                            .override_for(&model_key),
                        true,
                    ))
        };
        entry.billing = Some(if covered {
            consumer_models::Billing::Subscription
        } else {
            consumer_models::Billing::PerToken
        });
        answer.models.push(entry);
    }
    serde_json::to_value(answer).map_err(store_refusal)
}

fn retained(id: &str, caller: &Caller, deps: &Deps<'_>) -> Result<SelectAnswer, Refusal> {
    let unknown = Refusal::unknown_decision;
    deps.store
        .v1_decision(id)
        .map_err(store_refusal)?
        .filter(|decision| decision.principal == caller.principal && caller.binding_is_current())
        .ok_or_else(unknown)?;
    let snapshot = deps
        .store
        .v1_selection_json(id)
        .map_err(store_refusal)?
        .ok_or_else(unknown)?;
    serde_json::from_str(&snapshot).map_err(store_refusal)
}

pub(super) fn budget_quote(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    refuse_unknown_members(params, &["decisions", "prompt_tokens"])?;
    let request = budget::parse_budget_quote_request(params)?;
    let seats = request
        .decisions
        .iter()
        .map(|id| {
            retained(id, caller, deps).map(|answer| budget::BudgetSeat::from_select_answer(&answer))
        })
        .collect::<Result<Vec<_>, _>>()?;
    serde_json::to_value(budget::quote(&seats, request.prompt_tokens)?).map_err(store_refusal)
}

pub(super) fn explain(params: &Value, caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    refuse_unknown_members(params, &["decision_id"])?;
    let request = explain::parse_explain_request(params)?;
    if deps
        .store
        .bound_decision(&request.decision_id)
        .map_err(store_refusal)?
        .is_some_and(|decision| decision.facts.is_engine())
    {
        return Err(Refusal::unknown_decision());
    }
    let selection = retained(&request.decision_id, caller, deps)?;
    let mut serving = explain::Serving::new(&selection.route.provider);
    serving.credential_id = selection
        .runner
        .auth
        .as_ref()
        .and_then(|auth| auth.credential_id.clone());
    let mut credit_expiry = None;
    if let Some(recorded) = deps
        .store
        .v1_selection_admission(&selection.decision_id)
        .map_err(store_refusal)?
    {
        let admission: cortexkit_role_routing::account::AccountForAnswer =
            serde_json::from_str(&recorded.answer_json).map_err(store_refusal)?;
        if admission.account.method == "apikey" {
            if let Some(key) = super::accounts::allocator_admission_key(&recorded) {
                if let Some(decision) = deps
                    .store
                    .v1_bound_account_decision(&selection.decision_id, &admission.pin.id, &key)
                    .map_err(store_refusal)?
                {
                    crate::account_selection::admission::cost::validate_recorded_fact(
                        &decision,
                        &admission.pin.id,
                    )
                    .map_err(store_refusal)?;
                    let decision: Value = serde_json::from_str(&decision).map_err(store_refusal)?;
                    credit_expiry = decision["explanation"].get("credit_expiry").cloned();
                }
            }
        }
        serving.account_id = Some(admission.account.account_id);
        serving.credential_id = Some(admission.account.credential_id);
    }
    let answer = explain::ExplainAnswer::new(
        &request.decision_id,
        selection.route,
        selection.runner,
        serving,
        "routing/v1",
        explain::ReasonCode::parse("selected"),
    );
    let mut answer = serde_json::to_value(answer).map_err(store_refusal)?;
    if let Some(credit_expiry) = credit_expiry {
        answer["credit_expiry"] = credit_expiry;
    }
    if let Some(decision) = deps
        .store
        .get_decision_with_detail(&request.decision_id)
        .map_err(store_refusal)?
    {
        let inputs: Value =
            serde_json::from_str(&decision.requirements_json).map_err(store_refusal)?;
        for key in [
            "effort_source",
            "workload_source",
            "grade",
            "minimum_unverified",
            "workload_exclusions",
        ] {
            if let Some(value) = inputs.get(key) {
                answer[key] = value.clone();
            }
        }
    }
    Ok(answer)
}

/// Whether the caller is the person's settings screen on this computer: not a
/// module, an agent or a paired device.
pub(super) fn local_settings_client(caller: &Caller) -> bool {
    caller.principal == "direct" && caller.is_person()
}

/// A local settings edit names the task being configured, not the caller's own task.
/// This grants no authority to make a selection on that task's behalf.
pub(super) fn ladder_choices(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    if !local_settings_client(caller) {
        return Err(provider_refusal(
            "not_permitted",
            "Only a local settings client can list model preferences.",
        ));
    }
    refuse_unknown_members(params, &["consumer"])?;
    let request = cortexkit_role_routing::consumer_models::parse_consumer_models_request(params)?;
    let config = super::operator_config(deps);
    let registry = super::consumers::effective(&config);
    if !registry.knows(&request.consumer) {
        return Err(Refusal::invalid_request(
            "consumer",
            "consumer is not registered",
        ));
    }
    let credentials = deps
        .broca_credentials
        .lock()
        .map_err(store_refusal)?
        .clone();
    crate::head_choices::ladder_choices(
        deps.store,
        &config,
        &credentials,
        &request.consumer,
        &registry,
    )
    .map_err(choice_error)
}

pub(super) fn head_choices(params: &Value, deps: &Deps<'_>) -> Result<Value, Refusal> {
    let reply = head_choices_answer(
        params,
        deps,
        &super::operator_config(deps),
        PickerSurface::Direct,
    )?;
    if let Ok(credentials) = deps.broca_credentials.lock() {
        crate::head_choices::follow_empty_answer(&reply, &credentials);
    }
    Ok(reply)
}

pub(super) fn head_choices_with_config(
    params: &Value,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
    preview: Option<&striatum_store::BlockState>,
) -> Result<Value, Refusal> {
    head_choices_answer(params, deps, config, PickerSurface::Preview(preview))
}

// The direct picker and the nested operator preview have different readers.
enum PickerSurface<'a> {
    Direct,
    Preview(Option<&'a striatum_store::BlockState>),
}

fn head_choices_answer(
    params: &Value,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
    surface: PickerSurface<'_>,
) -> Result<Value, Refusal> {
    refuse_unknown_members(params, &["runner_module", "harness"])?;
    let request = cortexkit_role_routing::head_choices::parse_head_choices_request(params)?;
    let credentials = deps
        .broca_credentials
        .lock()
        .map_err(store_refusal)?
        .snapshot();
    match surface {
        PickerSurface::Direct => crate::head_choices::choices_for_harness(
            deps.store,
            config,
            &credentials,
            &request.runner_module,
            request.harness.as_deref(),
        ),
        PickerSurface::Preview(preview) => crate::head_choices::choices_with_preview(
            deps.store,
            config,
            &credentials,
            &request.runner_module,
            request.harness.as_deref(),
            preview,
        ),
    }
    .map_err(choice_error)
}

fn choice_error(error: crate::ErrorBody) -> Refusal {
    let mut refusal = provider_refusal(&error.code, error.message);
    if let Some(Value::Object(detail)) = error.detail {
        refusal.detail = detail;
    }
    refusal
}

/// The old status request is identical to the public request. Keep its warming
/// diagnostics and add the public limit state, so neither caller is reclassified.
pub(super) fn account_status(
    params: &Value,
    _caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    refuse_unknown_members(params, &["provider", "account_id"])?;
    let request = cortexkit_role_routing::account_status::parse_account_status_request(params)?;
    let config = super::operator_config(deps);
    let policy = config.allocator_policy(&request.provider);
    let ctx = crate::account_selection::Ctx {
        store: deps.store,
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags: config.account_flags(),
        policy: &policy,
        now_ms: super::now_ms() as i64,
        classes: None,
    };
    let seats = deps
        .broca_credentials
        .lock()
        .map(|credentials| std::sync::Arc::clone(&credentials.seat_accounts))
        .unwrap_or_default();
    let Some(keys) = seats.workspace_seats(&request.account_id) else {
        return account_key_status(params, &request.provider, &request.account_id, &ctx, deps);
    };
    // A runner asks about the vault's workspace id. Each seat is its own
    // account, so the workspace is limited only while every seat is: an
    // available seat answers for it, and otherwise the seat that resets first.
    let mut answers = Vec::new();
    for key in keys {
        let mut seat_params = params.clone();
        seat_params["account_id"] = json!(key);
        answers.push(account_key_status(
            &seat_params,
            &request.provider,
            key,
            &ctx,
            deps,
        )?);
    }
    let state = |answer: &Value| {
        answer["limit_state"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    let mut chosen = answers
        .iter()
        .find(|answer| state(answer) == "available")
        .or_else(|| {
            answers
                .iter()
                .all(|answer| state(answer) == "limited")
                .then(|| {
                    answers
                        .iter()
                        .min_by_key(|answer| answer["reset_at_ms"].as_i64().unwrap_or(i64::MAX))
                })
                .flatten()
        })
        .or_else(|| answers.iter().find(|answer| state(answer) == "unknown"))
        .or(answers.first())
        .cloned()
        .unwrap_or_default();
    let marked: Vec<Value> = answers
        .iter()
        .flat_map(|answer| {
            answer["credentials"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .collect();
    if !marked.is_empty() {
        chosen["credentials"] = json!(marked);
    }
    chosen["account_id"] = json!(request.account_id);
    Ok(chosen)
}

/// `route.account_status` for one routing account key.
pub(super) fn account_key_status(
    params: &Value,
    provider: &str,
    account_id: &str,
    ctx: &crate::account_selection::Ctx<'_>,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let crate::account_selection::OpReply::Result(mut answer) =
        crate::account_selection::status::account_status(params, ctx)
    else {
        return Err(provider_refusal(
            "internal_error",
            "account status could not be read",
        ));
    };
    let limited = answer["reason"]["code"] == "within_reserve";
    answer["limit_state"] = json!(if answer["warm_ok"] == true {
        "available"
    } else if limited {
        "limited"
    } else {
        "unknown"
    });
    if limited {
        if let Some(reset) = answer["windows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|window| window["kind"] == answer["reason"]["window"])
            .filter_map(|window| window["resets_at"].as_str())
            .filter_map(striatum_core::quota_extract::parse_rfc3339_ms)
            .filter(|reset| *reset > ctx.now_ms)
            .max()
        {
            answer["reset_at_ms"] = json!(reset);
        }
    }
    if let Ok(credentials) = deps.broca_credentials.lock() {
        let quota = ctx.accounts.and_then(|state| state.lock().ok());
        let marked = credentials.credential_conditions(
            &crate::account_selection::normalize(provider),
            account_id,
            quota.as_deref(),
        );
        if !marked.is_empty() {
            answer["credentials"] = json!(marked);
        }
    }
    Ok(answer)
}
