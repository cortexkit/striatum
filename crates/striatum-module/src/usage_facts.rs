//! Attribute usage and speed observations to variants in the stored catalog.

use striatum_core::{NativeUsageFacts, VariantFact};

use crate::SharedStore;

pub(super) fn speed_sample_observation_from_store(
    params: &NativeUsageFacts,
    store: &SharedStore,
) -> Result<Option<striatum_core::usage_facts::SpeedSampleObservation>, String> {
    let variants = if params.explicit_variant().is_some() {
        Vec::new()
    } else {
        usage_variants_from_store(store)?
    };
    Ok(striatum_core::usage_facts::build_speed_sample_observation(
        params, &variants,
    ))
}

pub(super) fn usage_variants_from_store(store: &SharedStore) -> Result<Vec<VariantFact>, String> {
    let catalog = store
        .get_catalog_facts()
        .map_err(|error| format!("record_usage catalog: {error}"))?;
    let variants = catalog
        .into_iter()
        .map(|entry| VariantFact {
            provider_id: entry.fact.provider_id,
            model_id: entry.fact.model_id,
            variant: entry
                .fact
                .prompt_defaults
                .and_then(|defaults| defaults.variant)
                .or(entry.fact.variant),
        })
        .collect::<Vec<_>>();
    Ok(variants)
}
