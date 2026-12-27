//! Provider eligibility for delegated LLM selections whose route was bound
//! to a project by the service, not by a project ID in the request body.

use super::*;
use crate::managed_settings::projects::DelegatedProject;
use crate::project_settings::DelegatedProviders;
use cortexkit_role_routing::select::{ProjectSettings, SelectSettings};

#[derive(Clone, Copy, Default)]
pub(in crate::routing_v1) struct Providers<'a> {
    active: Option<&'a DelegatedProviders>,
    pending: Option<&'a DelegatedProviders>,
}

impl<'a> Providers<'a> {
    fn one(rule: &'a DelegatedProviders) -> Self {
        Self {
            active: Some(rule),
            pending: None,
        }
    }

    pub(super) fn unrestricted(self) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .all(|rule| *rule == DelegatedProviders::Omitted)
    }

    fn unusable(self) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .any(|rule| *rule == DelegatedProviders::Unusable)
    }

    pub(in crate::routing_v1) fn permits(self, provider: &str) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .all(|rule| match rule {
                DelegatedProviders::Omitted => true,
                DelegatedProviders::Allow(ids) => ids.contains(provider),
                DelegatedProviders::Unusable => false,
            })
    }
}

pub(super) fn single_is_delegated(consumer: &str) -> bool {
    consumer
        .strip_prefix("prefrontal.")
        .is_some_and(|child| !child.is_empty())
}

pub(super) fn parse_invalid_pin_fallback(
    mut params: Value,
    caller: &Caller,
    result: Result<SelectRequest, Refusal>,
    parse: impl FnOnce(&Value) -> Result<SelectRequest, Refusal>,
) -> Result<SelectRequest, Refusal> {
    let Err(refusal) = &result else { return result };
    if refusal.code != RefusalCode::PinUnavailable
        || refusal.detail.get("reason").and_then(Value::as_str)
            != Some(PinUnavailableReason::Invalid.as_str())
        || params["pin_fallback"] != "route"
        || caller.stamped_project().is_none()
        || !params["consumer"].as_str().is_some_and(single_is_delegated)
    {
        return result;
    }
    let Some(pin) = params["pin"].as_str().map(str::to_owned) else {
        return result;
    };
    // Let the wire parser check the rest of the request. The selection path
    // needs the original spelling so it can report why the pin fell back.
    params["pin"] = json!("example/model");
    let mut request = parse(&params)?;
    request.pin = Some(pin);
    Ok(request)
}

pub(in crate::routing_v1) async fn lookup(
    settings: Option<&SelectSettings>,
    stamped: &str,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
    request_views: &crate::managed_settings::RequestViews,
) -> Result<
    (
        crate::tier_settings::Layers,
        Option<ProjectSettings>,
        DelegatedProject,
    ),
    Refusal,
> {
    let project = request_views
        .lookup(deps.settings.path(), stamped)
        .await
        .delegated;
    let requested = settings.and_then(|settings| settings.project_id.as_deref());
    let view = match &project {
        DelegatedProject::Current(view) | DelegatedProject::Overlap { active: view, .. } => {
            Some(view.as_ref())
        }
        DelegatedProject::Waiting | DelegatedProject::Absent => None,
    };
    let (layers, mut status) =
        super::super::scoped_layers(view, Some(stamped), requested, deps, config)?;
    if requested.is_some()
        && view.is_some_and(|view| view.delegated_providers != DelegatedProviders::Omitted)
    {
        status = Some(ProjectSettings::Applied);
    }
    Ok((layers, status, project))
}

pub(in crate::routing_v1) const REASON: &str = "project_settings";

pub(in crate::routing_v1) fn waiting() -> Refusal {
    let mut refusal = provider_refusal(
        "routing_not_ready",
        "Routing is waiting for the project's delegated_providers in .cortexkit/striatum.jsonc.",
    );
    refusal.detail.insert("reason".into(), json!(REASON));
    refusal
}

fn unusable() -> Refusal {
    let mut refusal = Refusal::no_route(NoRouteReason::parse(REASON), None);
    refusal.message =
        "The project's delegated_providers in .cortexkit/striatum.jsonc could not be applied."
            .into();
    use crate::causes::{local_cause, selection};
    selection::attach(
        refusal,
        local_cause(&selection::PROJECT_PROVIDER_RULE_UNUSABLE, []),
    )
}

pub(in crate::routing_v1) fn denied(pin: Option<&str>, provider: Option<&str>) -> Refusal {
    let mut refusal = match pin {
        Some(pin) => Refusal::pin_unavailable(pin, PinUnavailableReason::parse(REASON), None),
        None => Refusal::no_route(NoRouteReason::parse(REASON), None),
    };
    refusal.message = "The project's delegated_providers in .cortexkit/striatum.jsonc does not allow this choice.".into();
    use crate::causes::selection;
    selection::attach(
        refusal,
        selection::for_provider(&selection::PROJECT_PROVIDER_NOT_ALLOWED, provider),
    )
}

pub(super) fn is_project_refusal(refusal: &Refusal) -> bool {
    refusal.detail.get("reason").and_then(Value::as_str) == Some(REASON)
}

pub(in crate::routing_v1) fn policies(project: Option<&DelegatedProject>) -> Providers<'_> {
    match project {
        Some(DelegatedProject::Current(view)) => Providers::one(&view.delegated_providers),
        Some(DelegatedProject::Overlap { active, pending }) => Providers {
            active: Some(&active.delegated_providers),
            pending: (active.delegated_providers != pending.delegated_providers)
                .then_some(&pending.delegated_providers),
        },
        _ => Providers::default(),
    }
}

/// A missing or unreadable project view cannot hide a request's own invalid
/// pin. Check hard pin identity without looking at logins, holds or quotas.
pub(super) fn check_view(
    project: &DelegatedProject,
    request: &SelectRequest,
    slot_pin: Option<&str>,
    project_pin: Option<&str>,
    shared: &RequestInputs,
) -> Result<(), Refusal> {
    let providers = policies(Some(project));
    let waiting_for_view = matches!(project, DelegatedProject::Waiting);
    if !waiting_for_view && providers.unrestricted() {
        return Ok(());
    }
    if request.pin_fallback != Some(PinFallback::Route) {
        let pin = request.pin.as_deref().or(slot_pin);
        if let Some(slot) = request.pin_slot.as_deref().filter(|_| pin.is_none()) {
            use crate::causes::{local_cause, selection};
            return Err(selection::attach(
                Refusal::pin_unavailable(slot, PinUnavailableReason::parse("unknown_slot"), None),
                local_cause(
                    &selection::MODEL_CHOICE_INVALID,
                    [("field", cortexkit_causes::Value::choice("pin_slot"))],
                ),
            ));
        }
        if let Some(pin) = pin.or(project_pin) {
            let route = work_model_pin::parse_pin_parts(pin, &shared.facts).ok_or_else(|| {
                use crate::causes::{local_cause, selection};
                selection::attach(
                    Refusal::pin_unavailable(pin, PinUnavailableReason::Invalid, None),
                    local_cause(
                        &selection::MODEL_CHOICE_INVALID,
                        [("field", cortexkit_causes::Value::choice("pin"))],
                    ),
                )
            })?;
            let cap = route.capacity();
            if [&request.exclude, &request.exclude_providers]
                .into_iter()
                .flatten()
                .flatten()
                .any(|entry| RequestEntry::from(entry.as_str()).covers(cap.provider(), cap.model()))
                || !shared.operator_config.route_allowed(
                    &request.consumer,
                    &cap.legacy_capacity_key(),
                    true,
                )
            {
                return Err(Refusal::pin_unavailable(
                    pin,
                    PinUnavailableReason::Excluded,
                    None,
                ));
            }
            check_pin_catalog(
                pin,
                route,
                &shared.facts,
                shared.catalog_snapshot.reasoning.as_deref(),
                &shared.catalog_targets,
            )?;
            if providers.pending.is_none()
                && !providers.unusable()
                && !providers.permits(cap.provider())
            {
                return Err(denied(Some(pin), Some(cap.provider())));
            }
        }
    }
    if waiting_for_view {
        return Err(waiting());
    }
    if providers.pending.is_none() && providers.unusable() {
        return Err(unusable());
    }
    Ok(())
}

pub(super) fn check_pin_catalog(
    pin: &str,
    route: RouteId<&str>,
    facts: &[ModelFact],
    catalog: Option<&striatum_store::ReasoningCatalog>,
    catalog_targets: &std::collections::BTreeMap<String, String>,
) -> Result<(), Refusal> {
    let cap = route.capacity();
    let alias = striatum_core::score_alias::alias_target(catalog_targets, cap.provider());
    let source = work_model_pin::source_row(facts, route).or_else(|| {
        work_model_pin::source_row(
            facts,
            RouteId::from_parts(alias?, cap.model(), route.variant()),
        )
    });
    let Some(source) = source else {
        let known = alias.is_some() || facts.iter().any(|fact| fact.provider_id == cap.provider());
        let reason = if known {
            PinUnavailableReason::UnknownModel
        } else {
            PinUnavailableReason::UnknownProvider
        };
        return Err(Refusal::pin_unavailable(pin, reason, None));
    };
    if source.decommissioned {
        return Err(Refusal::pin_unavailable(
            pin,
            PinUnavailableReason::parse("decommissioned"),
            None,
        ));
    }
    if let (Some(variant), Some(catalog)) = (route.variant(), catalog) {
        if let Some(striatum_store::PublishedEfforts::Published(variants)) =
            crate::variant_policy::published(catalog, catalog_targets, cap.provider(), cap.model())
        {
            if !variants.iter().any(|value| value == variant) {
                return Err(Refusal::pin_unavailable(
                    pin,
                    PinUnavailableReason::InvalidVariant,
                    None,
                ));
            }
        }
    }
    Ok(())
}

pub(super) async fn choose(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    request: &SelectRequest,
    layers: &crate::tier_settings::Layers,
    status: Option<ProjectSettings>,
    panel_seat: bool,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    project: Option<&DelegatedProject>,
) -> Result<Value, Refusal> {
    let providers = policies(project);
    let mut restriction = None;
    if !providers.unrestricted() {
        let accounts = crate::account_state::snapshot(deps.store).map_err(store_refusal)?;
        let overlap = providers.pending.is_some();
        let choice = box_choice(
            params,
            caller,
            deps,
            profile_lookup,
            request,
            layers,
            status.clone(),
            panel_seat,
            shared,
            inputs,
            Run::compare(providers, &accounts),
        )
        .await;
        if let Err(refusal) = choice {
            if overlap {
                for rule in [providers.active, providers.pending].into_iter().flatten() {
                    if *rule != DelegatedProviders::Unusable
                        && box_choice(
                            params,
                            caller,
                            deps,
                            profile_lookup,
                            request,
                            layers,
                            status.clone(),
                            panel_seat,
                            shared,
                            inputs,
                            Run::compare(Providers::one(rule), &accounts),
                        )
                        .await
                        .is_ok()
                    {
                        return Err(waiting());
                    }
                }
                if providers.unusable() {
                    return Err(unusable());
                }
            }
            if can_be_project_restriction(&refusal) {
                let baseline = box_choice(
                    params,
                    caller,
                    deps,
                    profile_lookup,
                    request,
                    layers,
                    status.clone(),
                    panel_seat,
                    shared,
                    inputs,
                    Run::compare(Providers::default(), &accounts),
                )
                .await;
                restriction = match baseline {
                    Ok(Answer::Compared(route)) => Some((refusal, Some(route))),
                    Err(other) if can_compare(&other) && !same_reason(&other, &refusal) => {
                        Some((refusal, None))
                    }
                    Err(_) => None,
                    Ok(Answer::Wire(_)) => unreachable!("an evaluation must not commit a decision"),
                };
            }
        }
    }
    reserve_probes(inputs, deps, providers)?;
    let result = box_choice(
        params,
        caller,
        deps,
        profile_lookup,
        request,
        layers,
        status,
        panel_seat,
        shared,
        inputs,
        Run::live(providers),
    )
    .await;
    match (result, restriction) {
        (Err(live), Some((compared, baseline)))
            if same_reason(&live, &compared) && can_be_project_restriction(&live) =>
        {
            let provider = baseline
                .as_ref()
                .map(|route| route.capacity().provider())
                .filter(|provider| !providers.permits(provider));
            Err(denied(None, provider))
        }
        (result, _) => result.map(Answer::wire),
    }
}

// The choice future holds a catalog and account snapshot across awaits.
async fn box_choice(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    request: &SelectRequest,
    layers: &crate::tier_settings::Layers,
    status: Option<ProjectSettings>,
    panel_seat: bool,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    run: Run<'_, '_>,
) -> Result<Answer, Refusal> {
    Box::pin(select_with_tier_fallback(
        params,
        caller,
        deps,
        profile_lookup,
        request,
        layers,
        status,
        panel_seat,
        shared,
        inputs,
        run,
    ))
    .await
}

fn can_compare(refusal: &Refusal) -> bool {
    matches!(
        refusal.code,
        RefusalCode::NoRoute
            | RefusalCode::AuthRequired
            | RefusalCode::PinUnavailable
            | RefusalCode::AccountHold
    )
}

fn can_be_project_restriction(refusal: &Refusal) -> bool {
    matches!(
        refusal.code,
        RefusalCode::NoRoute | RefusalCode::AuthRequired
    ) && !is_project_refusal(refusal)
        && !is_ordinary_wait(refusal)
}

pub(super) fn is_ordinary_wait(refusal: &Refusal) -> bool {
    refusal.wait_until_ms().is_some()
        || refusal.detail.contains_key("waiting_for")
        || refusal.code == RefusalCode::AccountHold
        || refusal
            .detail
            .get("reason")
            .and_then(Value::as_str)
            .is_some_and(|reason| {
                reason == NoRouteReason::ConcurrencyFull.as_str()
                    || reason == NoRouteReason::QuotaOrCooldown.as_str()
                    || (refusal.code == RefusalCode::PinUnavailable
                        && [
                            PinUnavailableReason::QuotaExhausted,
                            PinUnavailableReason::Cooldown,
                            PinUnavailableReason::Backoff,
                        ]
                        .iter()
                        .any(|ordinary| ordinary.as_str() == reason))
            })
}

fn same_reason(a: &Refusal, b: &Refusal) -> bool {
    a.code == b.code && a.detail.get("reason") == b.detail.get("reason")
}

fn reserve_probes(
    inputs: &mut SelectionInputs,
    deps: &Deps<'_>,
    providers: Providers<'_>,
) -> Result<(), Refusal> {
    if let Some(classes) = inputs.priced.classes.as_mut() {
        let keyless_models =
            keyless::models_without_logins(&inputs.facts, &inputs.registry, &inputs.runners);
        classes
            .reserve_selection_probes_where(deps.store, deps.broca_credentials, |fact| {
                providers.permits(&fact.provider_id)
                    && !keyless_models
                        .contains(&(fact.provider_id.as_str(), fact.model_id.as_str()))
            })
            .map_err(store_refusal)?;
    }
    Ok(())
}
