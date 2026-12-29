//! Exact worker pins share hard admission, but never the quality/cost competition.

use std::collections::BTreeMap;

use cortexkit_role_routing::select::RouteRef;
use striatum_core::model_facts::{fact_route_key, ModelFact, ModelRequirements};
use striatum_core::model_router::{
    admit_routes_with_score_policy, evaluate_model_route_with_concurrency, SelectModelRouteInput,
    SelectedModelRoute,
};
use striatum_core::provider_model_spec::ExclusionPolicy;
use striatum_core::{
    make_capacity_key, AvailabilityRejections, CapacityId, ConcurrencySlots, RouteId, RoutingConfig,
};
use striatum_store::{PublishedEfforts, ReasoningCatalog};

use crate::variant_policy;

pub(crate) struct Refusal {
    pub code: String,
    pub message: String,
    /// The specific admission or scoring rejection behind a summary code.
    pub cause: Option<String>,
}

fn refuse(code: &str, message: String) -> Refusal {
    Refusal {
        code: code.into(),
        message,
        cause: None,
    }
}

/// Split the model part of a pin into the catalog model id and the reasoning
/// tier the caller named, if any. A catalog id that itself contains a colon
/// (for example a model size) is kept whole; only an additional suffix is a tier.
pub(crate) fn split_model_and_variant<'a, 'f>(
    provider: &str,
    requested_model: &'a str,
    facts: impl IntoIterator<Item = &'f ModelFact>,
) -> (&'a str, Option<&'a str>) {
    split_model_and_variant_with(provider, requested_model, |capacity| {
        facts
            .into_iter()
            .any(|fact| matches_capacity(fact, capacity))
    })
}

pub(crate) fn split_model_and_variant_with<'a>(
    provider: &str,
    requested_model: &'a str,
    has_model: impl FnOnce(CapacityId<&str>) -> bool,
) -> (&'a str, Option<&'a str>) {
    let Some((id, tier)) = requested_model.rsplit_once(':') else {
        return (requested_model, None);
    };
    if has_model(CapacityId::from_parts(provider, requested_model)) {
        (requested_model, None)
    } else {
        (id, Some(tier))
    }
}

/// Parse a pin against catalog identities before using it as a route key.
pub(crate) fn parse_pin<'f>(
    pin: &str,
    facts: impl IntoIterator<Item = &'f ModelFact>,
) -> Option<RouteRef> {
    let route = parse_pin_parts(pin, facts)?;
    Some(RouteRef {
        provider: route.capacity().provider().to_owned(),
        model: route.capacity().model().to_owned(),
        variant: route.variant().map(str::to_owned),
    })
}

pub(crate) fn parse_pin_parts<'a, 'f>(
    pin: &'a str,
    facts: impl IntoIterator<Item = &'f ModelFact>,
) -> Option<RouteId<&'a str>> {
    let (provider, requested_model) = pin.split_once('/')?;
    let (model, variant) = split_model_and_variant(provider, requested_model, facts);
    if model == requested_model && model.contains(':') {
        // The string-only parser cannot validate this as a model without
        // treating part of the already-matched identity as a variant.
        if provider.is_empty() || provider.contains(':') || pin.chars().any(char::is_whitespace) {
            return None;
        }
    } else {
        RouteRef::parse_pin(pin)?;
    }
    Some(RouteId::from_parts(provider, model, variant))
}

fn matches_capacity(fact: &ModelFact, capacity: CapacityId<&str>) -> bool {
    *fact.route_id().capacity() == capacity
}

fn matches_route(fact: &ModelFact, route: RouteId<&str>) -> bool {
    fact.route_id() == route
}

/// A pin can synthesize an effort, but catalog checks still judge the row
/// from which it borrows capabilities and lifecycle status.
pub(crate) fn source_row<'a>(
    facts: impl IntoIterator<Item = &'a ModelFact>,
    requested: RouteId<&str>,
) -> Option<&'a ModelFact> {
    let (mut base, mut first) = (None, None);
    for fact in facts
        .into_iter()
        .filter(|fact| matches_capacity(fact, *requested.capacity()))
    {
        if matches_route(fact, requested) {
            return Some(fact);
        }
        if fact.variant.is_none() {
            base.get_or_insert(fact);
        }
        first.get_or_insert(fact);
    }
    base.or(first)
}

pub(crate) fn route_keys<'a>(pin: &'a RouteRef, facts: &'a [ModelFact]) -> RouteId<&'a str> {
    resolve_route_keys(pin_parts(pin), facts)
}

pub(crate) fn pin_parts(pin: &RouteRef) -> RouteId<&str> {
    RouteId::from_parts(
        pin.provider.as_str(),
        pin.model.as_str(),
        pin.variant.as_deref(),
    )
}

pub(crate) fn resolve_route_keys<'a>(
    pin: RouteId<&'a str>,
    facts: impl IntoIterator<Item = &'a ModelFact>,
) -> RouteId<&'a str> {
    if pin.variant().is_some() {
        return pin;
    }
    let capacity = *pin.capacity();
    let variant = facts
        .into_iter()
        .filter(|fact| matches_capacity(fact, capacity))
        .min_by_key(|fact| usize::from(fact.variant.is_some()))
        .and_then(|fact| fact.variant.as_deref());
    RouteId::with_capacity(capacity, variant)
}

/// Select the exact route a caller named. The operator's `exclude` lists (the
/// `all` list and every consumer group) never apply here: they keep a route out
/// of automatic choice only.
///
/// A named variant is checked against the reasoning efforts the catalog
/// publishes for the model (Fusiform's `reasoning_options`, which Broca also
/// admits by), following a provider with no catalog rows to the catalog
/// provider whose rows it borrows (`catalog_targets`, resolved through the
/// vault's `serves`). A variant
/// outside a published list is refused. When the catalog has not been read for
/// the model yet, or no catalog is attached, the pin is admitted with a
/// warning and Broca decides.
#[cfg(test)]
pub(crate) fn select(
    pin: &str,
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    catalog: Option<&ReasoningCatalog>,
    catalog_targets: &BTreeMap<String, String>,
) -> Result<SelectedModelRoute, Refusal> {
    select_with_availability(
        pin,
        input,
        config,
        slots,
        catalog,
        catalog_targets,
        &AvailabilityRejections::default(),
        false,
        false,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn select_with_availability(
    pin: &str,
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    catalog: Option<&ReasoningCatalog>,
    catalog_targets: &BTreeMap<String, String>,
    availability_rejections: &AvailabilityRejections,
    classifier: bool,
    tools_required: bool,
) -> Result<SelectedModelRoute, Refusal> {
    select_with_parts(
        pin,
        None,
        input,
        config,
        slots,
        catalog,
        catalog_targets,
        availability_rejections,
        classifier,
        tools_required,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn select_with_parts(
    pin: &str,
    ranked: Option<RouteId<&str>>,
    mut input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    catalog: Option<&ReasoningCatalog>,
    catalog_targets: &BTreeMap<String, String>,
    availability_rejections: &AvailabilityRejections,
    classifier: bool,
    tools_required: bool,
) -> Result<SelectedModelRoute, Refusal> {
    let invalid = || {
        refuse(
            "invalid_model_pin",
            format!("{pin:?}: expected provider/model or provider/model:variant"),
        )
    };
    let (provider, requested_model) = match ranked.as_ref() {
        Some(route) => (route.capacity().provider(), route.capacity().model()),
        None => pin.split_once('/').ok_or_else(&invalid)?,
    };
    let requested = ranked.unwrap_or_else(|| {
        let (model, variant) = split_model_and_variant(provider, requested_model, &input.facts);
        RouteId::from_parts(provider, model, variant)
    });
    let known_provider = input.facts.iter().any(|fact| fact.provider_id == provider);
    let facts = std::mem::take(&mut input.facts);
    select_resolved(
        pin,
        requested,
        known_provider,
        source_row(&facts, requested),
        input,
        config,
        slots,
        catalog,
        catalog_targets,
        availability_rejections,
        classifier,
        tools_required,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn select_resolved(
    pin: &str,
    requested: RouteId<&str>,
    known_provider: bool,
    source: Option<&ModelFact>,
    mut input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    catalog: Option<&ReasoningCatalog>,
    catalog_targets: &BTreeMap<String, String>,
    availability_rejections: &AvailabilityRejections,
    classifier: bool,
    tools_required: bool,
) -> Result<SelectedModelRoute, Refusal> {
    let capacity = *requested.capacity();
    let provider = capacity.provider();
    let model = capacity.model();
    if provider.is_empty()
        || provider.contains(':')
        || (model.is_empty() && requested.variant().is_none())
        || pin.chars().any(char::is_whitespace)
    {
        return Err(refuse(
            "invalid_model_pin",
            format!("{pin:?}: expected provider/model or provider/model:variant"),
        ));
    }
    if !known_provider {
        return Err(refuse(
            "unknown_model_provider",
            format!(
                "unknown provider {provider:?} in {pin:?}; valid variants: none (unknown provider)"
            ),
        ));
    }
    let variant = requested.variant();
    let identity = capacity.legacy_capacity_key();
    let Some(source) = source else {
        return Err(refuse("unknown_model", format!("unknown model {model:?} for provider {provider:?}; valid variants: none (unknown model)")));
    };
    let variant_warning =
        validate_variant(pin, provider, model, variant, catalog, catalog_targets)?;
    let mut fact = source.clone();
    if fact.decommissioned {
        return Err(refuse(
            "decommissioned",
            format!("{pin}: model is decommissioned"),
        ));
    }
    if let Some(reason) = availability_rejections.chat_classification(fact.route_id()) {
        return Err(refuse(reason, format!("{identity}: {reason}")));
    }
    // A withdrawn model fails at the provider whatever else is true of it, so
    // say so first rather than reporting a capability gap.
    if fact.is_deprecated_upstream() {
        return Err(refuse(
            striatum_core::REASON_DEPRECATED_UPSTREAM,
            format!(
                "{pin}: {} is marked deprecated upstream; the provider no longer serves it",
                fact_route_key(&fact)
            ),
        ));
    }
    // The automatic choice asks for tools only when the request needs them, so
    // naming a model must not ask for more.
    if tools_required && fact.supports_tool_use != Some(true) {
        return Err(refuse(
            "missing_tool_support",
            format!("{identity}: tool support is not admitted by the catalog"),
        ));
    }
    if let Some(variant) = variant {
        fact.variant = Some(variant.into());
        let defaults = fact.prompt_defaults.get_or_insert_with(Default::default);
        defaults.variant = Some(variant.into());
        // A default effort must not override the explicit variant at a host boundary.
        defaults.reasoning_effort = None;
    }
    input.facts = vec![fact];
    // The caller named this exact route (a work run's `model=`). A caller that
    // forwarded the operator's exclude list must not turn the pin into a
    // refusal. Per-attempt caller exclusions, availability, credentials,
    // capability and quota walls still apply.
    input.operator_exclude_keys.clear();
    input.computed_operator_exclusions.clear();
    // The same goes for the catalog's variant mark: it only blocks choices
    // nobody made by name.
    let config = &RoutingConfig {
        admit_named_only: true,
        ..*config
    };
    let admission = admit_routes_with_score_policy(
        &input.facts,
        input.runtime_snapshot.as_ref(),
        ExclusionPolicy::caller_only(&input.exclude_route_keys),
        &[],
        input.required_capabilities,
        &input.available_models,
        &input.requirements,
        config,
        availability_rejections,
        classifier,
    );
    let Some(admitted) = admission.admitted.first() else {
        let rejection = &admission.rejected[0];
        let route = input.facts[0].route_id();
        let until = input
            .runtime_snapshot
            .as_ref()
            .filter(|_| {
                matches!(
                    rejection.reason.as_str(),
                    "quota_exhausted" | "cooldown_active"
                )
            })
            .and_then(|snapshot| {
                [
                    snapshot.route_state(route),
                    snapshot.capacity_state(*route.capacity()),
                ]
                .into_iter()
                .flatten()
                .flat_map(|state| [state.cooldown_until, state.quota_exhausted_until])
                .flatten()
                .filter(|until| *until > snapshot.now)
                .max_by(f64::total_cmp)
            });
        let clearing = until
            .map(|ms| format!(" until {}", crate::account_selection::rfc3339(ms as i64)))
            .unwrap_or_default();
        let mut refusal = refuse(
            &rejection.reason,
            format!(
                "{pin}: {}{clearing}{}",
                rejection.reason,
                rejection
                    .detail
                    .as_ref()
                    .map(|detail| format!(" ({detail})"))
                    .unwrap_or_default()
            ),
        );
        refusal.cause = Some(rejection.reason.clone());
        return Err(refusal);
    };
    let adequacy = admitted.adequacy.clone();
    // The shared renderer prices one already-admitted route. Demand remains in
    // its audit score, but cannot reject or substitute the head's explicit choice.
    input.requirements = ModelRequirements { iq: 0.0, eq: 0.0 };
    // The singular router requires a capability on a zero-demand request. Hard
    // capabilities were already checked above; a zero context bound adds none.
    input
        .required_capabilities
        .get_or_insert_with(Default::default)
        .min_context
        .get_or_insert(0.0);
    let mut selected = evaluate_model_route_with_concurrency(
        input,
        config,
        slots,
        &[],
        availability_rejections,
        &Default::default(),
        None,
        None,
        classifier,
    )
    .map_err(|error| {
        // The scorer can reject an admitted pin for subscription reserve.
        // Its summary code alone cannot tell the caller what must recover.
        let message = error.rejected.first().map_or_else(
            || error.message.clone(),
            |rejected| {
                format!(
                    "{pin}: {}{}",
                    rejected.reason,
                    rejected
                        .detail
                        .as_ref()
                        .map(|detail| format!(" ({detail})"))
                        .unwrap_or_default()
                )
            },
        );
        let mut refusal = refuse(error.reason.as_str(), message);
        refusal.cause = error
            .rejected
            .first()
            .map(|rejected| rejected.reason.clone());
        refusal
    })?;
    selected.score.adequacy = adequacy.adequacy;
    selected.score.raw_adequacy = adequacy.raw_adequacy;
    selected.score.metrics = adequacy.metrics;
    selected.below_floor = None;
    // Ledger rows from before `striatum_store::MODEL_CHOSEN_BY` are known as
    // named requests by this line only.
    selected.explanation = vec![format!(
        "{}{pin}; hard admission only",
        striatum_store::NAMED_MODEL_EXPLANATION
    )];
    selected.explanation.extend(variant_warning);
    Ok(selected)
}

/// Validate an explicit effort without silently substituting a policy default.
pub(crate) fn validate_variant(
    pin: &str,
    provider: &str,
    model: &str,
    variant: Option<&str>,
    catalog: Option<&ReasoningCatalog>,
    catalog_targets: &BTreeMap<String, String>,
) -> Result<Option<String>, Refusal> {
    let Some(variant) = variant else {
        return Ok(None);
    };
    let identity = make_capacity_key(provider, model);
    match catalog
        .and_then(|catalog| variant_policy::published(catalog, catalog_targets, provider, model))
    {
        Some(PublishedEfforts::Published(values)) => {
            if !values.iter().any(|value| value == variant) {
                return Err(refuse(
                    "invalid_model_variant",
                    format!(
                        "unknown variant {variant:?} for {identity}; valid variants: {}",
                        variant_policy::render(values)
                    ),
                ));
            }
            Ok(None)
        }
        unknown => {
            let why = match (catalog, unknown) {
                (None, _) => "no reasoning catalog is attached yet",
                (Some(_), Some(PublishedEfforts::Unread)) => {
                    "the catalog has not been read for this model yet"
                }
                (Some(_), _) => "the catalog has no row for this model",
            };
            let warning = format!("variant {variant} for {identity} not checked: {why}; the runner decides whether it is admitted");
            eprintln!("[striatum] WARN: {pin}: {warning}");
            Ok(Some(warning))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use striatum_core::model_router::RequiredCapabilities;

    const _: fn(&ModelFact, RouteId<&str>) -> bool = matches_route;
    const _: fn(&ModelFact, CapacityId<&str>) -> bool = matches_capacity;

    #[test]
    fn route_keys_keep_a_catalog_colon_before_an_explicit_effort() {
        let facts = [crate::tests::fact("p", "team:size")];
        for (text, effort) in [("p/team:size", None), ("p/team:size:high", Some("high"))] {
            let pin = parse_pin(text, &facts).expect("valid pin");
            assert_eq!(
                route_keys(&pin, &facts),
                RouteId::from_parts("p", "team:size", effort)
            );
        }
    }

    #[test]
    fn route_keys_resolve_omitted_effort_in_fact_order() {
        let row = |variant: Option<&str>| ModelFact {
            variant: variant.map(str::to_owned),
            ..crate::tests::fact("p", "team")
        };
        let facts = [row(Some("zeta")), row(Some("alpha")), row(None)];
        let bare = parse_pin("p/team", &facts).expect("valid pin");
        let explicit = parse_pin("p/team:alpha", &facts).expect("valid pin");
        for (rows, effort) in [(&facts[..2], Some("zeta")), (&facts[..], None)] {
            assert_eq!(
                route_keys(&bare, rows),
                RouteId::from_parts("p", "team", effort)
            );
            assert_eq!(
                route_keys(&explicit, rows),
                RouteId::from_parts("p", "team", Some("alpha"))
            );
        }
        assert_eq!(
            route_keys(&bare, &[]),
            RouteId::from_parts("p", "team", None)
        );
    }

    /// The operator's exclude list is an automatic-selection fence only, so an
    /// excluded route named by the head is admitted; hard admission (context,
    /// tool support, availability) still refuses.
    #[test]
    fn pinned_model_checks_context_and_tools_but_admits_an_operator_excluded_route() {
        // Tool support, tools required, context, excluded, available.
        for (tool_support, tools, context, operator, available, expected) in [
            (true, true, 8192.0, false, true, None),
            (
                true,
                true,
                300_000.0,
                false,
                true,
                Some("context_too_small"),
            ),
            (
                false,
                true,
                8192.0,
                false,
                true,
                Some("missing_tool_support"),
            ),
            (false, false, 8192.0, false, true, None),
            (true, true, 8192.0, true, true, None),
            (true, true, 8192.0, false, false, Some("not_available")),
        ] {
            let mut fact = crate::tests::fact("openai", "gpt-5.5");
            // Even a model with weak judgment is the head's explicit choice.
            fact.scores.eq = 100.0;
            fact.supports_tool_use = Some(tool_support);
            let input = SelectModelRouteInput {
                target_agent: "mason".into(),
                target_is_head: false,
                requirements: ModelRequirements {
                    iq: 100.0,
                    eq: 100.0,
                },
                available_models: if available {
                    striatum_core::RouteSet::from_capacities([CapacityId::from_parts(
                        "openai", "gpt-5.5",
                    )
                    .to_owned_id()])
                } else {
                    striatum_core::RouteSet::default()
                },
                facts: vec![fact],
                runtime_snapshot: None,
                exclude_route_keys: Vec::new(),
                computed_operator_exclusions: Vec::new(),
                operator_exclude_keys: if operator {
                    vec!["openai".into()]
                } else {
                    Vec::new()
                },
                required_capabilities: Some(RequiredCapabilities {
                    vision: None,
                    min_context: Some(context),
                }),
                is_subscription_route: None,
                min_best_effort_adequacy: None,
                prefer_prompt_cache: false,
                providers_without_prompt_cache: HashSet::new(),
                providers_without_cache_write_reports: HashSet::new(),
            };
            match (
                select_with_availability(
                    "openai/gpt-5.5:high",
                    input,
                    &striatum_core::DEFAULT_ROUTING_CONFIG,
                    None,
                    None,
                    &BTreeMap::new(),
                    &AvailabilityRejections::default(),
                    false,
                    tools,
                ),
                expected,
            ) {
                (Ok(selected), None) => assert_eq!(selected.model.model_id, "gpt-5.5"),
                (Err(refusal), Some(code)) => assert_eq!(refusal.code, code, "{}", refusal.message),
                (Ok(_), Some(code)) => panic!("expected {code}, but the pin was admitted"),
                (Err(refusal), None) => panic!("{}: {}", refusal.code, refusal.message),
            }
        }
    }

    fn pin_input(provider: &str, model: &str) -> SelectModelRouteInput<'static> {
        SelectModelRouteInput {
            target_agent: "mason".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 0.0, eq: 0.0 },
            available_models: striatum_core::RouteSet::from_capacities([CapacityId::from_parts(
                provider, model,
            )
            .to_owned_id()]),
            facts: vec![crate::tests::fact(provider, model)],
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        }
    }

    #[test]
    fn computed_base_exclusion_does_not_apply_to_either_spelling_of_a_pin() {
        for (pin, effort) in [("p/m", None), ("p/m:high", Some("high"))] {
            let mut input = pin_input("p", "m");
            input.computed_operator_exclusions =
                vec![RouteId::from_parts("p", "m", None).to_owned_id()];
            let selected = select(
                pin,
                input,
                &striatum_core::DEFAULT_ROUTING_CONFIG,
                None,
                None,
                &BTreeMap::new(),
            )
            .unwrap_or_else(|refused| panic!("{pin}: {}", refused.message));
            assert_eq!(
                selected.route_id.as_view(),
                RouteId::from_parts("p", "m", effort)
            );
        }
    }

    #[test]
    fn availability_identity_pin_uses_the_admitted_effort_and_its_own_veto() {
        let run = |facts: Vec<ModelFact>, reject: Option<RouteId<&str>>, pin: &str| {
            let mut input = pin_input("route-provider", "team");
            input.available_models = facts.iter().map(ModelFact::route_id).collect();
            input.facts = facts;
            let mut rejections = AvailabilityRejections::default();
            if let Some(reject) = reject {
                rejections.insert_row(reject, "fixture veto".into());
            }
            select_with_availability(
                pin,
                input,
                &striatum_core::DEFAULT_ROUTING_CONFIG,
                None,
                None,
                &BTreeMap::new(),
                &rejections,
                false,
                false,
            )
        };
        let base = crate::tests::fact("route-provider", "team");
        let mut small = base.clone();
        small.variant = Some("small".into());
        let mut large = base.clone();
        large.variant = Some("large".into());
        let collision = crate::tests::fact("route-provider", "team/small");

        let synthesized = run(vec![base.clone()], None, "route-provider/team:small")
            .unwrap_or_else(|refused| panic!("{}", refused.message));
        assert_eq!(synthesized.route_id.as_view(), small.route_id());
        let wire = serde_json::to_string(&synthesized).unwrap();
        assert!(
            wire.contains(
                r#""routeKey":"route-provider/team/small","capacityKey":"route-provider/team""#
            ),
            "{wire}"
        );
        assert!(!wire.contains("routeId"));

        let rows = [base, small.clone(), large, collision];
        let veto = run(
            rows.to_vec(),
            Some(small.route_id()),
            "route-provider/team:small",
        )
        .err()
        .expect("an exact veto wins over available capacity");
        assert_eq!(veto.code, "not_available");
        assert!(veto.message.contains("fixture veto"));
        for (pin, model, effort) in [
            ("route-provider/team:large", "team", Some("large")),
            ("route-provider/team/small", "team/small", None),
        ] {
            let selected = run(rows.to_vec(), Some(small.route_id()), pin)
                .unwrap_or_else(|refused| panic!("{}", refused.message));
            assert_eq!(
                selected.route_id.as_view(),
                RouteId::from_parts("route-provider", model, effort)
            );
        }
    }

    #[test]
    fn unavailable_pin_preserves_its_admission_cause() {
        let mut input = pin_input("openai", "gpt-5.5");
        input.available_models.clear();
        let refusal = select(
            "openai/gpt-5.5",
            input,
            &striatum_core::DEFAULT_ROUTING_CONFIG,
            None,
            None,
            &BTreeMap::new(),
        )
        .err()
        .expect("an unavailable pin must be refused");
        assert_eq!(refusal.code, "not_available");
        assert_eq!(refusal.cause.as_deref(), Some("not_available"));
        assert_eq!(refusal.message, "openai/gpt-5.5: not_available");
    }

    fn catalog(entries: &[(&str, Option<&[&str]>)]) -> ReasoningCatalog {
        ReasoningCatalog {
            models: entries
                .iter()
                .map(|(key, values)| {
                    (
                        (*key).to_string(),
                        match values {
                            None => PublishedEfforts::Unread,
                            Some(values) => PublishedEfforts::Published(
                                values.iter().map(|value| (*value).to_string()).collect(),
                            ),
                        },
                    )
                })
                .collect(),
        }
    }

    /// A pinned variant is judged by the reasoning efforts the catalog
    /// publishes, the same list Broca admits by: `xhigh` on an Opus route is
    /// admitted when published, a variant outside the list is refused and the
    /// refusal names the list, a provider resolved to another provider's
    /// catalog rows reads that provider's efforts, and a model the catalog has
    /// not been read for is admitted with a warning.
    #[test]
    fn pinned_variants_are_checked_against_the_published_reasoning_efforts() {
        let published = catalog(&[
            (
                "anthropic/claude-opus-5-5",
                Some(&["low", "medium", "high", "xhigh", "max"]),
            ),
            ("openai/gpt-6.1-sol", Some(&["low", "medium", "high"])),
            ("google/gemini-4-argon", None),
        ]);
        let aliases = BTreeMap::from([("anthropic-platform".to_string(), "anthropic".to_string())]);
        let run = |pin: &str, catalog: Option<&ReasoningCatalog>| {
            let (provider, rest) = pin.split_once('/').unwrap();
            let model = rest.split_once(':').map_or(rest, |(model, _)| model);
            select(
                pin,
                pin_input(provider, model),
                &striatum_core::DEFAULT_ROUTING_CONFIG,
                None,
                catalog,
                &aliases,
            )
        };
        for pin in [
            "anthropic/claude-opus-5-5:xhigh",
            "anthropic-platform/claude-opus-5-5:xhigh",
            "openai/gpt-6.1-sol:low",
        ] {
            let selected = run(pin, Some(&published))
                .unwrap_or_else(|refusal| panic!("{pin}: {}: {}", refusal.code, refusal.message));
            assert_eq!(
                selected.explanation.len(),
                1,
                "{pin}: {:?}",
                selected.explanation
            );
        }
        for (pin, message) in [
            (
                "openai/gpt-6.1-sol:xhigh",
                "unknown variant \"xhigh\" for openai/gpt-6.1-sol; valid variants: low, medium, high",
            ),
            (
                "anthropic-platform/claude-opus-5-5:minimal",
                "valid variants: low, medium, high, xhigh, max",
            ),
        ] {
            let refusal = run(pin, Some(&published)).err().unwrap_or_else(|| panic!("{pin} was admitted"));
            assert_eq!(refusal.code, "invalid_model_variant");
            assert!(refusal.message.contains(message), "{pin}: {}", refusal.message);
        }
        for (pin, catalog, why) in [
            (
                "google/gemini-4-argon:ultra",
                Some(&published),
                "has not been read for this model yet",
            ),
            (
                "openai/gpt-6.1-sol:xhigh",
                None,
                "no reasoning catalog is attached yet",
            ),
        ] {
            let selected = run(pin, catalog)
                .unwrap_or_else(|refusal| panic!("{pin}: {}: {}", refusal.code, refusal.message));
            assert!(
                selected
                    .explanation
                    .iter()
                    .any(|line| line.contains("not checked") && line.contains(why)),
                "{pin}: {:?}",
                selected.explanation
            );
        }
    }
}
