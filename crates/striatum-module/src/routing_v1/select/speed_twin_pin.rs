use std::collections::BTreeMap;

use cortexkit_role_routing::{errors::Refusal, select::SelectRequest, service_tier::ServiceTier};
use striatum_core::model_facts::{ModelFact, SpeedTwin};
use striatum_core::CapacityId;

#[cfg(test)]
#[path = "speed_twin_pin_tests.rs"]
mod tests;

/// Interpret the requested model on the catalog provider, not the serving
/// alias. A literal model ID wins over a colon-delimited effort suffix.
pub(in crate::routing_v1) fn relationship<'p, 'f>(
    provider: &str,
    requested_model: &'p str,
    catalog_targets: &BTreeMap<String, String>,
    has_model: impl FnOnce(CapacityId<&str>) -> bool,
    mode_of: impl FnOnce(CapacityId<&str>) -> Option<&'f SpeedTwin>,
) -> Option<(&'f SpeedTwin, Option<&'p str>)> {
    let provider =
        striatum_core::score_alias::alias_target(catalog_targets, provider).unwrap_or(provider);
    let (model, variant) =
        crate::work_model_pin::split_model_and_variant_with(provider, requested_model, has_model);
    Some((mode_of(CapacityId::from_parts(provider, model))?, variant))
}

pub(super) fn resolve(
    request: &mut SelectRequest,
    slot_pin: &mut Option<String>,
    facts: &[ModelFact],
    catalog_targets: &BTreeMap<String, String>,
) -> Result<Option<ServiceTier>, Refusal> {
    let Some(pin) = request.pin.as_mut().or(slot_pin.as_mut()) else {
        return Ok(None);
    };
    let Some((provider, requested_model)) = pin.split_once('/') else {
        return Ok(None);
    };
    let Some((twin, variant)) = relationship(
        provider,
        requested_model,
        catalog_targets,
        |id| facts.iter().any(|fact| *fact.route_id().capacity() == id),
        |id| {
            facts
                .iter()
                .filter(|fact| *fact.route_id().capacity() == id)
                .find_map(|fact| fact.mode_of.as_ref())
        },
    ) else {
        return Ok(None);
    };
    let mode = twin.mode.as_str();
    let tier = ServiceTier::parse(mode).ok_or_else(|| {
        Refusal::invalid_request(
            "service_tier",
            format!("pin {pin:?} implies unsupported service_tier {mode:?}"),
        )
    })?;
    if let Some(explicit) = request.service_tier.filter(|explicit| *explicit != tier) {
        return Err(Refusal::invalid_request(
            "service_tier",
            format!(
                "pin {pin:?} implies service_tier {:?}, but the request specifies {:?}",
                tier.as_str(),
                explicit.as_str()
            ),
        ));
    }
    let model_id = &twin.model_id;
    *pin = match variant {
        Some(variant) => format!("{provider}/{model_id}:{variant}"),
        None => format!("{provider}/{model_id}"),
    };
    request.service_tier = Some(tier);
    Ok(Some(tier))
}

/// The catalog lists some models a second time, as the same model at a faster
/// service level. [`resolve`] turns a pin on such an entry into the model and its
/// level. This does so for a pin that is tried only after another one failed, and
/// leaves the level out, because the first pin was admitted with the request's.
pub(super) fn resolve_fallback(
    request: &SelectRequest,
    pin: &mut Option<String>,
    facts: &[ModelFact],
    catalog_targets: &BTreeMap<String, String>,
) -> Result<(), Refusal> {
    if pin.is_none() {
        return Ok(());
    }
    let mut unpinned = request.clone();
    unpinned.pin = None;
    unpinned.service_tier = None;
    resolve(&mut unpinned, pin, facts, catalog_targets).map(|_| ())
}
