use std::collections::{HashMap, HashSet};

use striatum_core::ModelFact;

use super::CatalogSnapshot;

/// Explicit withdrawals by route, not by canonical model. Catalog omissions
/// don't tell us whether a route was ever served, so only a catalog entry that
/// reports it present or absent changes this set. After restart, an overridden
/// route can be offered until the first catalog apply that reports it absent.
#[derive(Debug, Clone, Default)]
pub(crate) struct CatalogRetirements(HashMap<String, HashSet<String>>);

impl CatalogRetirements {
    pub(super) fn apply(&mut self, snapshot: &CatalogSnapshot) {
        for update in &snapshot.facts {
            if !update.present {
                if !self.contains(&update.provider_id, &update.model_id) {
                    self.0
                        .entry(update.provider_id.clone())
                        .or_default()
                        .insert(update.model_id.clone());
                }
            } else if let Some(models) = self.0.get_mut(&update.provider_id) {
                models.remove(&update.model_id);
                if models.is_empty() {
                    self.0.remove(&update.provider_id);
                }
            }
        }
    }

    pub(crate) fn contains(&self, provider: &str, model: &str) -> bool {
        self.0
            .get(provider)
            .is_some_and(|models| models.contains(model))
    }

    pub(crate) fn overlay(&self, facts: &mut [ModelFact]) {
        if !self.0.is_empty() {
            for fact in facts {
                fact.decommissioned |= self.contains(&fact.provider_id, &fact.model_id);
            }
        }
    }
}
