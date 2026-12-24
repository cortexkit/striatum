use std::collections::BTreeMap;

use cortexkit_role_routing::{errors::Refusal, select::SelectRequest, service_tier::ServiceTier};
use striatum_core::model_facts::ModelFact;

#[cfg(test)]
#[path = "speed_twin_pin_tests.rs"]
mod tests;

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
    let catalog_provider =
        striatum_core::score_alias::alias_target(catalog_targets, provider).unwrap_or(provider);
    let (model, variant) =
        crate::work_model_pin::split_model_and_variant(catalog_provider, requested_model, facts);
    let Some(twin) = facts.iter().find_map(|fact| {
        (fact.provider_id == catalog_provider && fact.model_id == model)
            .then_some(fact.mode_of.as_ref())
            .flatten()
    }) else {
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
