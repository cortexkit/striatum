use std::collections::{HashMap, HashSet};

use super::RouteRuntimeState;
use crate::model_identity::{legacy_variant_after_capacity, CapacityLookup, RouteLookup};
use crate::{CapacityId, ModelFact, RouteId};

/// A stored row with no exact identity established by its route/capacity pair.
/// The map key retains the original stored route key.
#[derive(Debug, Clone, PartialEq)]
pub struct LegacyRouteState {
    pub capacity_key: String,
    pub provider_id: String,
    pub model_id: String,
    pub variant: Option<String>,
    pub state: RouteRuntimeState,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ModelRouteStateSnapshot {
    pub now: f64,
    pub by_route: HashMap<RouteId, RouteRuntimeState>,
    pub by_capacity: HashMap<CapacityId, RouteRuntimeState>,
    /// Rows still awaiting corroboration against the request's full fact list.
    pub legacy_routes: HashMap<String, LegacyRouteState>,
    /// Opaque restrictions left after corroboration; never used as capacity state.
    pub unresolved_routes: HashMap<String, LegacyRouteState>,
    /// Capacity signals for literal keys that never named a model's capacity.
    pub legacy_capacities: HashMap<String, RouteRuntimeState>,
    /// Keyless routes sharing a capacity with a login-requiring sibling.
    /// The shared account state remains available for those siblings only.
    pub keyless_mixed_routes: HashSet<RouteId>,
    /// Every route that a runner serves without a login.
    pub keyless_routes: HashSet<RouteId>,
}

/// Keep the old exact-byte match only for records left without an identity.
fn unresolved_route_key(route: RouteId<&str>, has_unresolved: bool) -> Option<String> {
    has_unresolved.then(|| route.legacy_route_key())
}

impl ModelRouteStateSnapshot {
    pub fn route_state(&self, route: RouteId<&str>) -> Option<&RouteRuntimeState> {
        self.by_route
            .get(&route as &dyn RouteLookup)
            .or_else(|| self.unresolved_route_state(route))
    }

    /// An exact-spelling restriction is independent of the typed route's state.
    pub fn unresolved_route_state(&self, route: RouteId<&str>) -> Option<&RouteRuntimeState> {
        let key = unresolved_route_key(route, !self.unresolved_routes.is_empty())?;
        self.unresolved_routes.get(&key).map(|row| &row.state)
    }

    pub fn route_state_mut(&mut self, route: RouteId<&str>) -> Option<&mut RouteRuntimeState> {
        route_state_mut(&mut self.by_route, &mut self.unresolved_routes, route)
    }

    pub fn route_state_or_default(&mut self, route: RouteId<&str>) -> &mut RouteRuntimeState {
        let lookup = &route as &dyn RouteLookup;
        if self.by_route.contains_key(lookup) {
            return self.by_route.get_mut(lookup).unwrap();
        }
        if let Some(key) = unresolved_route_key(route, !self.unresolved_routes.is_empty()) {
            if let Some(row) = self.unresolved_routes.get_mut(&key) {
                return &mut row.state;
            }
        }
        self.by_route.entry(route.to_owned_id()).or_default()
    }

    pub fn capacity_state(&self, capacity: CapacityId<&str>) -> Option<&RouteRuntimeState> {
        self.by_capacity.get(&capacity as &dyn CapacityLookup)
    }

    pub fn capacity_state_mut(
        &mut self,
        capacity: CapacityId<&str>,
    ) -> Option<&mut RouteRuntimeState> {
        self.by_capacity.get_mut(&capacity as &dyn CapacityLookup)
    }

    pub fn route_and_capacity_states_mut(
        &mut self,
        route: RouteId<&str>,
    ) -> [Option<&mut RouteRuntimeState>; 2] {
        [
            route_state_mut(&mut self.by_route, &mut self.unresolved_routes, route),
            self.by_capacity
                .get_mut(route.capacity() as &dyn CapacityLookup),
        ]
    }
}

fn route_state_mut<'a>(
    by_route: &'a mut HashMap<RouteId, RouteRuntimeState>,
    unresolved: &'a mut HashMap<String, LegacyRouteState>,
    route: RouteId<&str>,
) -> Option<&'a mut RouteRuntimeState> {
    by_route.get_mut(&route as &dyn RouteLookup).or_else(|| {
        let key = unresolved_route_key(route, !unresolved.is_empty())?;
        unresolved.get_mut(&key).map(|row| &mut row.state)
    })
}

/// Resolve only undecodable rows, against the unfiltered serving facts. A
/// corroborated pair already filed by the store never takes this path.
pub fn resolve_legacy_route_states(snapshot: &mut ModelRouteStateSnapshot, facts: &[ModelFact]) {
    resolve_legacy_route_ids(snapshot, facts.iter().map(ModelFact::route_id));
}

/// A serving route can be declared by an engine without a row in the chat
/// catalog. Accept both sources without traversing either for ordinary stores.
pub fn resolve_legacy_route_ids<'a>(
    snapshot: &mut ModelRouteStateSnapshot,
    routes: impl Iterator<Item = RouteId<&'a str>>,
) {
    if snapshot.legacy_routes.is_empty() {
        return;
    }

    #[derive(Default)]
    struct Evidence<'a> {
        first: Option<RouteId<&'a str>>,
        several: bool,
        corroborated: bool,
    }

    let rows = std::mem::take(&mut snapshot.legacy_routes);
    let mut evidence: HashMap<_, _> = rows
        .iter()
        .map(|(key, row)| {
            let capacity = CapacityId::from_parts(row.provider_id.as_str(), row.model_id.as_str());
            let corroborated = legacy_variant_after_capacity(key, &capacity.legacy_capacity_key())
                .map(|effort| RouteId::with_capacity(capacity, effort));
            (key.as_str(), (corroborated, Evidence::default()))
        })
        .collect();
    for route in routes {
        if let Some((corroborated, matches)) = evidence.get_mut(route.legacy_route_key().as_str()) {
            if let Some(first) = matches.first {
                // Several modules can declare the same model. Only distinct
                // readings of the stored bytes make its identity ambiguous.
                matches.several |= first != route;
            } else {
                matches.first = Some(route);
            }
            matches.corroborated |= *corroborated == Some(route);
        }
    }
    let mut assignments: HashMap<_, _> = evidence
        .into_iter()
        .filter_map(|(key, (corroborated, matches))| {
            let identity = match corroborated {
                Some(route) if matches.corroborated || matches.first.is_none() => Some(route),
                None if !matches.several => matches.first,
                _ => None,
            }?;
            Some((key.to_owned(), identity.to_owned_id()))
        })
        .collect();
    for (key, row) in rows {
        if let Some(identity) = assignments.remove(&key) {
            snapshot.by_route.entry(identity).or_insert(row.state);
        } else {
            snapshot.unresolved_routes.insert(key, row);
        }
    }
}

#[cfg(test)]
#[path = "runtime_state_tests.rs"]
mod tests;
