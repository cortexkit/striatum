//! Operator-only, call-local evaluation of the live v1 selection pipeline.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use cortexkit_role_routing::errors::Refusal;
use cortexkit_role_routing::panel::{
    parse_select_panel_request_serving, PanelPhase, SelectPanelRequest,
};
use serde::Deserialize;
use serde_json::{json, Value};
use striatum_core::billing::RouteBilling;
use striatum_core::model_identity::RouteLookup;
use striatum_core::model_router::{
    RouteEvaluation, SelectedModelRoute, REASON_AFTER_PLANS, REASON_EXCLUDED_BY_OPERATOR,
};
use striatum_core::panel::{ClassPanelPolicy, PanelExtraOrder};
use striatum_core::{ModelFact, RouteId, RouteSet};

use super::{operator_config, select, store_refusal, Caller, Deps};
use crate::config_overrides::{LiveConfig, RouteCost};

#[path = "concurrency_snapshot.rs"]
mod concurrency;
#[cfg(test)]
#[path = "what_if_identity_tests.rs"]
mod identity_tests;
#[path = "media_preview.rs"]
mod media;

#[derive(Default)]
pub(super) struct SweepEvidence {
    pub scoring: RouteEvaluation,
    settings: HashMap<RouteId, String>,
}

impl SweepEvidence {
    fn minimum_unverified_count(&self, efforts: &super::efforts::Diagnostics) -> usize {
        // The count describes candidates that reached the quality check,
        // including candidates whose grade missed the current floor.
        let blocked = self
            .scoring
            .excluded
            .iter()
            .filter(|rejected| rejected.reason != "below_floor")
            .map(|rejected| &rejected.route_id)
            .collect();
        efforts.unverified_models(&blocked)
    }

    fn exclusion_rows(&self, operator: &LiveConfig, consumer: &str, pinned: bool) -> Vec<Value> {
        self.scoring
            .excluded
            .iter()
            .map(|rejected| {
                // The catalog marked this model as an interruptible or regional
                // variant, and no setting causes or lifts that. Only a rule
                // that also refuses pins is worth naming instead of it.
                let named_only = rejected.is_named_only();
                let route = rejected.route_id.legacy_route_key();
                let refusal = operator.route_policy_refusal_with_pin_and_setting(
                    consumer,
                    &route,
                    pinned || named_only,
                );
                let reason = refusal
                    .as_ref()
                    .map(|(detail, _)| detail.as_str())
                    .unwrap_or_else(|| {
                        rejected
                            .detail
                            .as_deref()
                            .filter(|_| named_only)
                            .unwrap_or(&rejected.reason)
                    });
                // Preserve the wire reason, including its legacy prose, and
                // expose the operator rule independently for clients. When the
                // prose comes from a settings rule, the setting names that
                // same rule; other reasons keep the scorer's own setting, if any.
                let mut entry = json!({"route": route, "reason": reason});
                if let Some((_, setting)) = refusal {
                    entry["setting"] = json!(setting);
                } else if let Some(setting) = self
                    .settings
                    .get(&rejected.route_id)
                    .filter(|_| !named_only)
                {
                    entry["setting"] = json!(setting);
                }
                entry
            })
            .collect()
    }

    pub fn annotate(
        &mut self,
        operator: &LiveConfig,
        consumer: &str,
        facts: &[ModelFact],
        keyless: &HashSet<RouteId>,
        free: &HashSet<RouteId>,
        key_plan_covered: &RouteSet,
    ) {
        for route in &mut self.scoring.adequate {
            if keyless.contains(&route.route_id) {
                route.billing = RouteBilling::Free;
            }
        }
        for entry in &self.scoring.excluded {
            if entry.reason == REASON_AFTER_PLANS {
                self.settings
                    .insert(entry.route_id.clone(), "/paid_keys".into());
            }
        }
        if !self
            .scoring
            .excluded
            .iter()
            .any(|entry| entry.reason == REASON_EXCLUDED_BY_OPERATOR && !entry.is_named_only())
        {
            return;
        }
        // The priced facts carry the billing plane used during admission.
        // The live catalog alone cannot tell whether the metered rule applied.
        let by_route: HashMap<_, _> = facts
            .iter()
            .map(|fact| {
                let route = fact.route_id();
                let cost = RouteCost::of(fact, free.contains(&route as &dyn RouteLookup));
                (route, (cost, key_plan_covered.contains_exact(route)))
            })
            .collect();
        let source = |route: RouteId<&str>| {
            let (cost, covered) = *by_route.get(&route)?;
            operator.exclusion_setting(consumer, &route.legacy_route_key(), cost, covered)
        };
        let mut operator_prefixes = None;
        for rejected in &self.scoring.excluded {
            if rejected.reason != REASON_EXCLUDED_BY_OPERATOR || rejected.is_named_only() {
                continue;
            }
            let route = &rejected.route_id;
            let resolved = source(route.as_view()).or_else(|| {
                // The scorer covers descendants of denied facts by their
                // proper slash prefixes. Keep every identity under the same
                // text so an allowed sibling cannot hide an actual denial.
                let prefixes = operator_prefixes.get_or_insert_with(|| {
                    let mut prefixes: HashMap<_, Vec<_>> = HashMap::new();
                    for (index, fact) in facts.iter().enumerate() {
                        let route = fact.route_id();
                        prefixes
                            .entry(route.legacy_route_key())
                            .or_default()
                            .push((index, route));
                    }
                    prefixes
                });
                let key = route.legacy_route_key();
                key.match_indices('/')
                    .filter_map(|(end, _)| prefixes.get(&key[..end]))
                    .filter_map(|bucket| {
                        bucket.iter().rev().find_map(|&(index, ancestor)| {
                            source(ancestor).map(|setting| (index, setting))
                        })
                    })
                    .max_by_key(|(index, _)| *index)
                    .map(|(_, setting)| setting)
            });
            self.settings
                .insert(route.clone(), resolved.unwrap_or_else(|| "unknown".into()));
        }
    }
}

pub(super) fn pick_billing(
    fact: &ModelFact,
    selected: &SelectedModelRoute,
    keyless: bool,
) -> Value {
    json!(billing_for_priced_fact(
        fact,
        selected.score.objective.subscription_covered,
        keyless
    ))
}

pub(super) fn billing_for_priced_fact(
    fact: &ModelFact,
    subscription: bool,
    keyless: bool,
) -> RouteBilling {
    if keyless {
        RouteBilling::Free
    } else {
        RouteBilling::from_priced_fact(fact, subscription)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    consumer: String,
    iqs: Option<Vec<f64>>,
    eq: Option<f64>,
    runner: Option<String>,
    policy_patch: Option<PolicyPatch>,
    pricing_patch: Option<crate::config_overrides::PricingPatch>,
    runner_declarations: Option<BTreeMap<String, Value>>,
    head_choices: Option<Value>,
    panel: Option<PanelParams>,
    workloads: Option<BTreeMap<String, String>>,
}

/// A dry-run panel. Member values are passed to `route.select_panel`'s own
/// request parser, so they are validated and refused exactly as there.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PanelParams {
    class: PanelClasses,
    package_tokens: Option<Value>,
    runners: Option<Value>,
    seed: Option<Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PanelClasses {
    One(String),
    Many(Vec<String>),
}

/// More would only repeat a class: routing has seven.
const MAX_PANEL_CLASSES: usize = 16;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PolicyPatch {
    models: BTreeMap<String, crate::config_overrides::ModelPolicyPatch>,
}

pub(super) async fn what_if(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    // Keep the sweep's larger future out of the shared routing dispatcher:
    // unrelated operations can dispatch nested routing calls on the same stack.
    Box::pin(what_if_with_profile_lookup(
        params,
        caller,
        deps,
        &select::live_profile_lookup,
    ))
    .await
}

pub(super) async fn what_if_with_profile_lookup(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &select::ProfileLookup,
) -> Result<Value, Refusal> {
    // The absent-kind request keeps its original parser and evaluation path.
    // Media previews accept no policy, price or runner overrides, so they rank
    // only the engines that modules actually declare under the person's rules.
    if params.get("kind").is_some() {
        return media::what_if(params, caller, deps);
    }
    let mut params: Params = serde_json::from_value(params.clone())
        .map_err(|error| Refusal::invalid_request("params", error.to_string()))?;
    // A panel-only call may omit the IQ sweep; a supplied sweep is never empty.
    let iqs = params.iqs.take();
    if iqs.as_ref().map_or(params.panel.is_none(), |iqs| {
        iqs.is_empty()
            || iqs.len() > 101
            || iqs
                .iter()
                .any(|iq| !iq.is_finite() || !(0.0..=100.0).contains(iq))
    }) {
        return Err(Refusal::invalid_request(
            "iqs",
            "iqs must contain 1-101 finite numbers in 0..100 (it may be omitted only with panel)",
        ));
    }
    if params
        .eq
        .is_some_and(|eq| !eq.is_finite() || !(0.0..=100.0).contains(&eq))
    {
        return Err(Refusal::invalid_request(
            "eq",
            "eq must be a finite number in 0..100",
        ));
    }
    if params
        .runner
        .as_deref()
        .is_some_and(|runner| runner != crate::legacy_wire::BROCA)
    {
        return Err(Refusal::invalid_request(
            "runner",
            format!("runner must be {} when supplied", crate::legacy_wire::BROCA),
        ));
    }
    let started = std::time::Instant::now();
    let declarations = params
        .runner_declarations
        .unwrap_or_default()
        .into_iter()
        .map(|(module, slot)| {
            let field = format!("runner_declarations.{module}");
            let declaration = super::runners::parse_declaration(&slot)
                .map_err(|error| Refusal::invalid_request(&field, error))?
                .ok_or_else(|| Refusal::invalid_request(&field, "slot must contain runner"))?;
            Ok((module, declaration))
        })
        .collect::<Result<BTreeMap<_, _>, Refusal>>()?;
    let patch = params.policy_patch.unwrap_or_default();
    let pricing = params.pricing_patch.unwrap_or_default();
    let operator = Arc::new(
        operator_config(deps)
            .with_model_policy_patch(&patch.models)
            .map_err(|error| Refusal::invalid_request("policy_patch", error))?
            .with_pricing_patch(&pricing)
            .map_err(|error| Refusal::invalid_request("pricing_patch", error))?,
    );
    let live = Arc::clone(&operator);
    let registry = super::consumers::effective(&operator);
    if !registry.knows(&params.consumer) {
        return Err(Refusal::invalid_request(
            "consumer",
            "consumer is not registered",
        ));
    }
    // Settings screens show the previewed task's own display text.
    let title = registry.title(&params.consumer).map(str::to_owned);
    let description = registry.description(&params.consumer).map(str::to_owned);
    drop(registry);
    let panels = params
        .panel
        .map(|panel| panel_requests(panel, &params.consumer, params.runner.as_deref(), &operator))
        .transpose()?
        .unwrap_or_default();
    // Keep declaration overlays and all credential reads on a disposable copy.
    // Never publish the proposed slot or copy reconciled state back to the cache.
    let credentials = overlay_runner_declarations(
        &*deps.broca_credentials.lock().map_err(store_refusal)?,
        declarations,
    );
    let credentials = Arc::new(Mutex::new(credentials));
    let deps = Deps {
        broca_credentials: &credentials,
        quota_cache: deps.quota_cache,
        store: deps.store,
        settings: deps.settings.clone(),
    };
    // Retain repairs in a private account-state copy for the whole sweep.
    // Never publish preview classification or healing into the live state.
    let accounts = crate::account_selection::Sweep::capture(deps.store).map_err(store_refusal)?;
    let head_choices = params
        .head_choices
        .as_ref()
        .map(|request| {
            let blocks = Some(&accounts.initial.blocks);
            super::reads::head_choices_with_config(request, &deps, &operator, blocks)
        })
        .transpose()?;
    #[cfg(test)]
    let captured = accounts.fork();
    let mut inputs =
        select::RequestInputs::read_with_config(&deps, live.clone(), operator.clone())?;
    inputs.efforts.workloads = params.workloads.unwrap_or_default();
    let concurrency = concurrency::Snapshot::from_snapshot(
        &deps,
        &live,
        accounts.initial.clone(),
        &inputs.catalog_snapshot.facts,
        super::now_ms() as i64,
    )?;
    let snapshot_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut results = Vec::with_capacity(iqs.as_ref().map_or(0, Vec::len));
    let pinned_ladder = operator
        .consumer_policy(&params.consumer, &Default::default(), &Default::default())
        .operator_ladder();
    for iq in iqs.unwrap_or_default() {
        let mut request =
            json!({"consumer": params.consumer, "requirements": {"iq": iq.round() as u8}});
        if let Some(eq) = params.eq {
            request["requirements"]["eq"] = json!(eq.round() as u8);
        }
        if let Some(runner) = &params.runner {
            request["runners"] = json!([runner]);
        }
        let view = select::Evaluation {
            accounts: &accounts,
            inputs: &inputs,
            iq,
            eq: params.eq,
            evidence: Mutex::new(Default::default()),
            effort_diagnostics: Mutex::new(Default::default()),
            task: None,
        };
        let result = select::evaluate(&request, caller, &deps, &view, profile_lookup).await;
        let evidence = view.evidence.into_inner().unwrap();
        let effort_diagnostics = view.effort_diagnostics.into_inner().unwrap();
        let minimum_unverified_count = evidence.minimum_unverified_count(&effort_diagnostics);
        let mut excluded = evidence.exclusion_rows(&operator, &params.consumer, pinned_ladder);
        excluded.extend(effort_diagnostics.exclusions());
        let mut row = json!({"iq": iq, "bar": evidence.scoring.bar, "top_routable": evidence.scoring.top_routable,
            "adequate": evidence.scoring.adequate, "pick": null, "excluded": excluded});
        if let Some(scale) = evidence.scoring.quality_scale {
            row["quality_scale"] = json!(scale);
        }
        row["minimum_unverified_count"] = json!(minimum_unverified_count);
        match result {
            Ok(pick) => row["pick"] = pick,
            Err(refusal) => {
                row["refusal"] = json!({"code": refusal.code, "detail": refusal.detail})
            }
        }
        results.push(row);
        accounts.after_evaluation(deps.settings.path(), false, results.len());
    }
    // The settings page promises these picks from the task preview, so every
    // sweep a test runs also checks that the two agree.
    #[cfg(test)]
    super::task_preview_tests::assert_agrees(
        super::task_preview::TaskRequest {
            consumer: &params.consumer,
            accounts: &captured,
            inputs: &inputs,
            runner: params.runner.as_deref(),
            points: &[],
            out_of_quota: &Default::default(),
            cost_at: None,
        },
        params.eq,
        &results,
        caller,
        &deps,
        profile_lookup,
    )
    .await;
    let mut result = json!({"consumer": params.consumer, "results": results, "snapshot_ms": snapshot_ms,
            "anchor_version": live.scoring_anchor_version(), "concurrency":concurrency.report()});
    if let Some(title) = title {
        result["title"] = json!(title);
    }
    if let Some(description) = description {
        result["description"] = json!(description);
    }
    if !panels.is_empty() {
        let dry = super::panels::DryRun {
            accounts: &accounts,
            inputs: &inputs,
            profile_lookup,
        };
        let mut rows = Vec::with_capacity(panels.len());
        for panel in panels {
            let evaluated =
                super::panels::evaluate_panel(&panel.request, panel.policy, caller, &deps, &dry)
                    .await;
            rows.push(panel_row(&panel, evaluated));
        }
        result["panels"] = json!(rows);
    }
    result["elapsed_ms"] = json!(started.elapsed().as_secs_f64() * 1000.0);
    if let Some(choices) = head_choices {
        result["head_choices"] = choices;
    }
    Ok(result)
}

pub(super) fn overlay_runner_declarations(
    live: &crate::broca_credentials::BrocaCredentials,
    declarations: BTreeMap<String, super::runners::RunnerDeclaration>,
) -> crate::broca_credentials::BrocaCredentials {
    let mut proposed = live.clone();
    // Copy-on-write rotates the credential generation with the runner declarations.
    // Serving indexes for the live snapshot cannot answer the proposed view.
    proposed.runner_declarations.extend(declarations);
    proposed
}

/// One class's dry-run panel, validated before any snapshot is taken.
struct PanelRequest {
    class: String,
    request: SelectPanelRequest,
    policy: ClassPanelPolicy,
    /// Whether operator settings name this class's policy, rather than the
    /// class's built-in default.
    configured: bool,
}

/// A dry-run panel's request and class policy, as `route.select_panel` reads
/// them.
pub(super) fn panel_request(
    params: &Value,
    operator: &LiveConfig,
) -> Result<(SelectPanelRequest, ClassPanelPolicy), Refusal> {
    let request = parse_select_panel_request_serving(params, &super::describe::capabilities())?;
    let policy = super::panels::request_policy(&request, operator)?;
    Ok((request, policy))
}

/// Build each class's request through `route.select_panel`'s parser and class
/// policy lookup, so malformed members and unknown classes are refused the same way.
fn panel_requests(
    panel: PanelParams,
    consumer: &str,
    runner: Option<&str>,
    operator: &crate::config_overrides::LiveConfig,
) -> Result<Vec<PanelRequest>, Refusal> {
    let classes = match panel.class {
        PanelClasses::One(class) => vec![class],
        PanelClasses::Many(classes) => classes,
    };
    if classes.is_empty() || classes.len() > MAX_PANEL_CLASSES {
        return Err(Refusal::invalid_request(
            "panel.class",
            format!("panel.class must name a class or list 1-{MAX_PANEL_CLASSES} classes"),
        ));
    }
    classes
        .into_iter()
        .map(|class| {
            let mut params = json!({"class": class, "consumer": consumer});
            if let Some(tokens) = &panel.package_tokens {
                params["package_tokens"] = tokens.clone();
            }
            // The panel's own runner list wins; otherwise the sweep's runner applies.
            match (&panel.runners, runner) {
                (Some(runners), _) => params["runners"] = runners.clone(),
                (None, Some(runner)) => params["runners"] = json!([runner]),
                (None, None) => {}
            }
            if let Some(seed) = &panel.seed {
                params["seed"] = seed.clone();
            }
            let (request, policy) = panel_request(&params, operator)?;
            let configured = crate::panel_policy::configured_class_policy(
                operator.panels(),
                super::panels::class(&request)?,
            )
            .is_some();
            Ok(PanelRequest {
                class,
                request,
                policy,
                configured,
            })
        })
        .collect()
}

fn panel_row(
    panel: &PanelRequest,
    evaluated: Result<super::panels::PanelEvaluation, Refusal>,
) -> Value {
    let policy = panel.policy;
    // An unseeded `route.select_panel` draws random extras with the empty seed;
    // the dry run defaults to the same one so the two agree.
    let (seed, seed_source) = match &panel.request.seed {
        Some(seed) => (seed.as_str(), "request"),
        None => ("", "default"),
    };
    let mut row = json!({
        "class": panel.class,
        "policy": {
            "source": if panel.configured { "settings" } else { "default" },
            "top_k": policy.top_k,
            "by": policy.by,
            "extra": policy.extra,
            "extra_by": policy.extra_by,
            "floor": policy.floor,
            "width": policy.width(),
        },
        "seed": seed,
        "seed_source": seed_source,
        "seats": [],
        "shortfall": null,
        "funnel": null,
    });
    match evaluated {
        Ok(evaluated) => {
            row["seats"] = evaluated
                .seats
                .iter()
                .map(|seat| {
                    let mut pick = json!({
                        "slot": seat.slot,
                        "phase": seat.phase,
                        "route": seat.route,
                        "variant": seat.variant,
                        "family": seat.family,
                        "rank": seat.rank,
                        "cost_usd": seat.cost_usd,
                        "chosen_by": chosen_by(seat, policy, seed),
                    });
                    if let Some(choice) = &seat.catalog_choice {
                        choice.append_to(&mut pick);
                    }
                    pick
                })
                .collect();
            row["shortfall"] = json!(evaluated.shortfall);
            row["funnel"] = json!(evaluated.funnel);
            if let Some(diagnostics) = evaluated.effort_diagnostics {
                let exclusions: Vec<_> = diagnostics.exclusions().collect();
                if !exclusions.is_empty() {
                    row["excluded"] = json!(exclusions);
                }
                row["minimum_unverified_count"] =
                    json!(diagnostics.unverified_models(&Default::default()));
            }
        }
        Err(refusal) => {
            row["refusal"] = json!({"code": refusal.code, "detail": refusal.detail});
        }
    }
    row
}

/// Plain-language account of the class-policy rule that seated a route.
fn chosen_by(seat: &super::panels::EvaluatedSeat, policy: ClassPanelPolicy, seed: &str) -> String {
    let name = |order: Value| order.as_str().unwrap_or_default().to_owned();
    let rank = seat
        .rank
        .map_or_else(String::new, |rank| format!(" ranked {rank}"));
    let rule = if seat.phase == PanelPhase::Top {
        format!(
            "top-{} seat{rank} by {}",
            policy.top_k,
            name(json!(policy.by))
        )
    } else if policy.extra_by == Some(PanelExtraOrder::Random) {
        format!("extra seat drawn at random with seed {seed:?} from families not yet seated")
    } else {
        format!(
            "extra seat{rank} by {} among families not yet seated",
            name(json!(policy.extra_by))
        )
    };
    match policy.floor {
        Some(floor) => format!("{rule}; clears class floor {floor}"),
        None => rule,
    }
}
