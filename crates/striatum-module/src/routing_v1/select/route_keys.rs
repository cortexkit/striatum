//! What the route keys in a request's lists name.

use cortexkit_role_routing::errors::Refusal;
use cortexkit_role_routing::select::{
    is_plain_route_key, read_route_key, RouteKeyReading, SelectRequest,
};

use super::RequestInputs;

pub(in crate::routing_v1) fn available_capacities(
    entries: &[String],
) -> std::collections::HashSet<striatum_core::CapacityId<&str>> {
    entries
        .iter()
        .filter_map(|entry| striatum_core::CapacityId::from_legacy_key(entry))
        .collect()
}

/// Refuse a list that names one variant of a model. The contract's parser can't:
/// some models have a `:` in their own name, so only `knows` tells the two
/// apart. A model that isn't known matches nothing, and that's no error.
pub(in crate::routing_v1) fn refuse_variants(
    field: &str,
    entries: Option<&[String]>,
    knows: impl Fn(&str) -> bool,
) -> Result<(), Refusal> {
    let entries = entries.unwrap_or_default().iter();
    for entry in entries.filter(|entry| !is_plain_route_key(entry)) {
        if read_route_key(entry, &knows) == RouteKeyReading::WithVariant {
            return Err(Refusal::invalid_request(
                field,
                format!("{entry:?} names a variant; the list takes provider/model"),
            ));
        }
    }
    Ok(())
}

impl RequestInputs {
    /// [`refuse_variants`] with the models of this request's catalog.
    pub(in crate::routing_v1) fn refuse_variants(
        &self,
        field: &str,
        entries: Option<&[String]>,
    ) -> Result<(), Refusal> {
        refuse_variants(field, entries, |key| self.knows_model(key))
    }

    pub(super) fn refuse_listed_variants(&self, request: &SelectRequest) -> Result<(), Refusal> {
        for (field, entries) in [
            ("exclude", &request.exclude),
            ("prefer", &request.prefer),
            ("available_routes", &request.available_routes),
        ] {
            self.refuse_variants(field, entries.as_deref())?;
        }
        Ok(())
    }

    /// A provider without catalog rows of its own is served by another's models.
    fn knows_model(&self, key: &str) -> bool {
        let key = striatum_core::score_alias::catalog_key(&self.catalog_targets, key);
        key.split_once('/').is_some_and(|(provider, model)| {
            self.facts
                .iter()
                .any(|fact| fact.provider_id == provider && fact.model_id == model)
        })
    }
}
