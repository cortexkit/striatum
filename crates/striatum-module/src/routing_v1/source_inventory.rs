//! The request-local source of exact model identities and pin trial results.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the private search engine will consume this source"
    )
)]

use std::collections::{BTreeMap, HashMap, HashSet};

use cortexkit_role_routing::{errors::Refusal, service_tier::ServiceTier};
use striatum_core::{
    model_facts::{ScoreProvenance, SpeedTwin},
    model_identity::CapacityLookup,
    score_alias::alias_target,
    CapacityId, ModelFact, RouteId,
};
use striatum_store::PublishedEfforts;

use super::select::{
    pin_trials::{BlockedPin, PreparedPinTrials, UsablePin},
    speed_twin_pin,
};
use super::{operator_config, provider_refusal, scoped_settings, Caller, Deps};
use crate::{fusiform_catalog::CatalogSnapshot, tier_settings::Layers};

#[cfg(test)]
#[path = "source_inventory_tests.rs"]
mod tests;

/// Resolve the same tier and runner settings as a select with no settings
/// parameter, using only the project the daemon attached to the caller's route.
pub(super) async fn stamped_layers(caller: &Caller, deps: &Deps<'_>) -> Result<Layers, Refusal> {
    let config = operator_config(deps);
    let (layers, _) = scoped_settings(None, caller, deps, &config, None).await?;
    Ok(layers)
}

#[derive(Clone, Debug)]
pub(super) struct Candidate {
    pub id: CapacityId,
    pub display_name: Option<String>,
    pub quality: Option<f64>,
}

pub(super) struct SourceInventory<'a> {
    trials: PreparedPinTrials<'a>,
    catalog_version: String,
    candidates: Vec<Candidate>,
    literal_models: HashSet<CapacityId>,
}

impl<'a> SourceInventory<'a> {
    pub(super) async fn prepare(
        consumer: &str,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
        project_layers: &'a Layers,
    ) -> Result<Self, Refusal> {
        Self::from_trials(PreparedPinTrials::prepare(consumer, caller, deps, project_layers).await?)
    }

    #[cfg(test)]
    pub(super) async fn prepare_with_pool_reader(
        consumer: &str,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
        project_layers: &'a Layers,
        read_pool: impl FnMut(
            &str,
            &str,
            i64,
            &striatum_store::BlockState,
        ) -> striatum_core::RouteStateResult<striatum_store::PoolKeyView>,
    ) -> Result<Self, Refusal> {
        Self::from_trials(
            PreparedPinTrials::prepare_with_pool_reader(
                consumer,
                caller,
                deps,
                project_layers,
                read_pool,
            )
            .await?,
        )
    }

    fn from_trials(trials: PreparedPinTrials<'a>) -> Result<Self, Refusal> {
        let inputs = trials.request_inputs();
        let catalog_version = inputs.catalog_snapshot.fingerprint.clone().ok_or_else(|| {
            provider_refusal("internal_error", "The selection catalog has no version.")
        })?;
        let (candidates, literal_models) = inventory(
            trials.facts(),
            trials.speed_twin_facts(),
            &inputs.catalog_targets,
            trials.catalog_display_snapshot(),
        );
        Ok(Self {
            trials,
            catalog_version,
            candidates,
            literal_models,
        })
    }

    #[cfg(test)]
    pub(super) fn candidates(&self) -> &[Candidate] {
        &self.candidates
    }

    pub(super) fn take_candidates(&mut self) -> Vec<Candidate> {
        std::mem::take(&mut self.candidates)
    }

    pub(super) fn catalog_version(&self) -> &str {
        &self.catalog_version
    }

    /// Omit published efforts whose pin text instead names a literal model.
    /// Each remaining effort still needs its own trial to check eligibility.
    pub(super) fn effort_candidates(&self, id: CapacityId<&str>) -> Vec<&str> {
        let inputs = self.trials.request_inputs();
        let Some(PublishedEfforts::Published(efforts)) = inputs
            .catalog_snapshot
            .reasoning
            .as_deref()
            .and_then(|catalog| {
                crate::variant_policy::published(
                    catalog,
                    &inputs.catalog_targets,
                    id.provider(),
                    id.model(),
                )
            })
        else {
            return Vec::new();
        };
        let mut efforts: Vec<_> = efforts
            .iter()
            .map(String::as_str)
            .filter(|effort| {
                let model = format!("{}:{effort}", id.model());
                let literal = CapacityId::from_parts(id.provider(), model.as_str());
                !self
                    .literal_models
                    .contains(&literal as &dyn CapacityLookup)
            })
            .collect();
        efforts.sort_unstable();
        efforts.dedup();
        efforts
    }

    pub(super) fn trial(
        &mut self,
        pin: RouteId<&str>,
        tier: Option<ServiceTier>,
    ) -> Result<Result<UsablePin, BlockedPin>, Refusal> {
        self.trials.trial(pin, tier)
    }
}

fn inventory(
    prepared_facts: &[ModelFact],
    catalog_facts: &[ModelFact],
    targets: &BTreeMap<String, String>,
    display: Option<&CatalogSnapshot>,
) -> (Vec<Candidate>, HashSet<CapacityId>) {
    #[cfg(test)]
    use super::pin_search_trace::{count, Event};
    #[cfg(test)]
    count(Event::CandidateIndex);
    // Use select's pre-preparation rows for twin relationships, and the
    // prepared rows for inventory membership and quality.
    let mut catalog: HashMap<&str, HashMap<&str, Option<&SpeedTwin>>> = HashMap::new();
    #[cfg(test)]
    count(Event::FullFactPass);
    for row in catalog_facts {
        let mode = catalog
            .entry(&row.provider_id)
            .or_default()
            .entry(&row.model_id)
            .or_default();
        *mode = mode.or(row.mode_of.as_ref());
    }
    let mut quality: HashMap<CapacityId<&str>, Option<f64>> = HashMap::new();
    #[cfg(test)]
    count(Event::FullFactPass);
    for row in prepared_facts {
        let best = quality.entry(*row.route_id().capacity()).or_default();
        let elo = row.scores.elo;
        if row.score_provenance != ScoreProvenance::Unscored
            && elo.is_finite()
            && best.is_none_or(|best| elo > best)
        {
            *best = Some(elo);
        }
    }

    let mut candidates = Vec::with_capacity(quality.len());
    let mut literal_models = HashSet::new();
    let model_entry = |id: CapacityId<&str>| catalog.get(id.provider())?.get(id.model());
    for (id, quality) in quality {
        let (provider, model) = (id.provider(), id.model());
        // Even a twin omitted from the inventory can shadow an effort pin.
        if model.contains(':') {
            literal_models.insert(id.to_owned_id());
        }
        if speed_twin_pin::relationship(
            provider,
            model,
            targets,
            |id| model_entry(id).is_some(),
            |id| model_entry(id).copied().flatten(),
        )
        .is_some_and(|(twin, _)| twin.model_id != model)
        {
            continue;
        }
        let display_name = display.and_then(|catalog| {
            let target = alias_target(targets, provider).unwrap_or(provider);
            let key = CapacityId::from_parts(target, model).legacy_capacity_key();
            catalog.model_name(&key).map(str::to_owned)
        });
        candidates.push(Candidate {
            id: id.to_owned_id(),
            display_name,
            quality,
        });
    }
    (candidates, literal_models)
}
