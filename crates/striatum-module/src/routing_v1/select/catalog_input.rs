use striatum_core::ModelFact;

use super::RequestInputs;

impl RequestInputs {
    /// Whether the catalog lists `modality` (such as "audio" or "pdf") among the
    /// route's input modalities. A route the catalog says nothing about doesn't
    /// qualify. Aliased providers (an API-key provider serving catalog rows)
    /// are looked up under the catalog provider they serve.
    pub(in crate::routing_v1) fn supports_catalog_input(
        &self,
        fact: &ModelFact,
        modality: &str,
    ) -> bool {
        self.fusiform_catalog.as_ref().is_some_and(|catalog| {
            let provider =
                striatum_core::score_alias::alias_target(&self.catalog_targets, &fact.provider_id)
                    .unwrap_or(&fact.provider_id);
            catalog
                .input_modalities(&format!("{provider}/{}", fact.model_id))
                .is_some_and(|modalities| modalities.iter().any(|value| value == modality))
        })
    }
}
