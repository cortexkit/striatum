use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use striatum_core::model_facts::llm_classification_rejection;
use striatum_core::route_state_store::{CredentialEntitlementFence, SIGNED_OUT_FENCE_CODE};
use striatum_core::{make_capacity_key, make_route_key, ScoreProvenance};
use striatum_store::{CatalogFactsSnapshot, ReachableModelSighting, SqliteRouteStateStore};

use crate::broca_credentials::SharedBrocaCredentials;
use crate::config_overrides::LiveConfig;
use crate::routing_v1::runners::Registry;

pub(crate) struct ReachableModel {
    pub model: String,
    pub routes: BTreeSet<String>,
    pub sighting: ReachableModelSighting,
}

fn current_routes(
    store: &SqliteRouteStateStore,
    config: &LiveConfig,
    credentials: &SharedBrocaCredentials,
    fences: &[CredentialEntitlementFence],
    now_ms: u64,
) -> Result<
    (
        BTreeMap<String, BTreeSet<String>>,
        Arc<CatalogFactsSnapshot>,
    ),
    String,
> {
    let catalog = store
        .get_selection_catalog()
        .map_err(|error| error.to_string())?;
    let canonical_ids = store
        .canonical_ids_by_route_key()
        .map_err(|error| error.to_string())?;
    let mut facts = catalog.facts.clone();
    let credentials = credentials
        .lock()
        .map_err(|_| "credential cache poisoned")?
        .clone();
    credentials.catalog_retirements.overlay(&mut facts);
    let aliases = credentials.catalog_targets(&facts);
    striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
    config.apply(&mut facts);

    let mut sign_in_required = BTreeMap::<_, BTreeSet<_>>::new();
    for fence in fences
        .iter()
        .filter(|row| row.code == SIGNED_OUT_FENCE_CODE)
    {
        sign_in_required
            .entry(fence.provider_id.clone())
            .or_default()
            .insert(fence.credential_id.clone());
    }
    let registry =
        Registry::for_reachability(config, &credentials, &facts, now_ms, &sign_in_required);
    let runner_routes: BTreeSet<_> = registry
        .entries
        .iter()
        .filter(|runner| runner.starts_sessions)
        .flat_map(|runner| runner.policy.routes.iter().flatten())
        .map(String::as_str)
        .collect();
    let mut reachable = BTreeMap::<_, BTreeSet<_>>::new();
    let mut graded = BTreeSet::new();
    for fact in &facts {
        let route = make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref());
        let catalog_route = striatum_core::score_alias::catalog_key(&aliases, &route);
        let capacity = striatum_core::score_alias::catalog_key(
            &aliases,
            &make_capacity_key(&fact.provider_id, &fact.model_id),
        );
        let model = canonical_ids
            .get(&catalog_route)
            .or_else(|| canonical_ids.get(&capacity))
            .unwrap_or(&capacity);
        if fact.score_provenance != ScoreProvenance::Unscored {
            graded.insert(model.clone());
        } else if llm_classification_rejection(fact, false).is_none()
            && !fact.decommissioned
            && !fact.is_deprecated_upstream()
            && runner_routes.contains(route.as_str())
            && config.route_allowed_for_any_consumer(&route)
        {
            reachable.entry(model.clone()).or_default().insert(route);
        }
    }
    reachable.retain(|model, _| !graded.contains(model));
    Ok((reachable, catalog))
}

pub(crate) fn findings(
    store: &SqliteRouteStateStore,
    config: &LiveConfig,
    credentials: &SharedBrocaCredentials,
    fences: &[CredentialEntitlementFence],
    now_ms: i64,
) -> Result<Vec<ReachableModel>, String> {
    let mut sightings = store
        .unscored_reachable_model_sightings()
        .map_err(|error| error.to_string())?;
    if sightings.is_empty() {
        return Ok(Vec::new());
    }
    Ok(
        current_routes(store, config, credentials, fences, now_ms as u64)?
            .0
            .into_iter()
            .filter_map(|(model, routes)| {
                let sighting = sightings.remove(&model)?;
                Some(ReachableModel {
                    model,
                    routes,
                    sighting,
                })
            })
            .collect(),
    )
}

/// Sample the serving state on catalog refresh, including polls where the
/// upstream version is unchanged: runners, the vault, or settings can change.
pub(crate) fn refresh(
    store: &SqliteRouteStateStore,
    config: &LiveConfig,
    credentials: &SharedBrocaCredentials,
    now_ms: i64,
) -> Result<Arc<CatalogFactsSnapshot>, String> {
    let fences = store
        .credential_entitlement_fences()
        .map_err(|error| error.to_string())?;
    let (reachable, catalog) = current_routes(store, config, credentials, &fences, now_ms as u64)?;
    if reachable.is_empty() {
        return Ok(catalog);
    }
    let sightings = store
        .unscored_reachable_model_sightings()
        .map_err(|error| error.to_string())?;
    let due: Vec<_> = reachable
        .keys()
        .filter(|model| {
            sightings
                .get(*model)
                .is_none_or(|row| row.refresh_due(now_ms))
        })
        .map(String::as_str)
        .collect();
    if due.is_empty() {
        return Ok(catalog);
    }
    crate::account_writer::observe_unscored_reachable_models(store, &due, now_ms)
        .map_err(|error| error.to_string())?;
    Ok(catalog)
}
