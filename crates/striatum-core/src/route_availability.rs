use std::collections::{HashMap, HashSet};

use crate::model_identity::{CapacityLookup, RouteLookup};
use crate::{CapacityId, RouteId};

/// Route coverage may come from a catalog row or an explicitly named capacity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteSet {
    exact: HashSet<RouteId>,
    capacities: HashSet<CapacityId>,
}

impl RouteSet {
    pub fn from_capacities(capacities: impl IntoIterator<Item = CapacityId>) -> Self {
        Self {
            exact: HashSet::new(),
            capacities: capacities.into_iter().collect(),
        }
    }

    pub fn insert_capacity(&mut self, capacity: CapacityId<&str>) {
        self.capacities.insert(capacity.to_owned_id());
    }

    pub fn insert_row(&mut self, route: RouteId<&str>) {
        if route.variant().is_none() {
            self.insert_capacity(*route.capacity());
        }
        self.insert_exact(route);
    }

    pub fn insert_exact(&mut self, route: RouteId<&str>) {
        self.exact.insert(route.to_owned_id());
    }

    pub fn remove_row(&mut self, route: RouteId<&str>) {
        if route.variant().is_none() {
            self.capacities
                .remove(route.capacity() as &dyn CapacityLookup);
        }
        self.exact.remove(&route as &dyn RouteLookup);
    }

    pub fn contains(&self, route: RouteId<&str>) -> bool {
        self.contains_exact(route) || self.contains_capacity(*route.capacity())
    }

    pub fn contains_exact(&self, route: RouteId<&str>) -> bool {
        self.exact.contains(&route as &dyn RouteLookup)
    }

    pub fn contains_capacity(&self, capacity: CapacityId<&str>) -> bool {
        self.capacities.contains(&capacity as &dyn CapacityLookup)
    }

    pub fn exact(&self) -> impl Iterator<Item = &RouteId> {
        self.exact.iter()
    }

    pub fn capacities(&self) -> impl Iterator<Item = &CapacityId> {
        self.capacities.iter()
    }

    pub fn into_exact(self) -> impl Iterator<Item = RouteId> {
        self.exact.into_iter()
    }

    pub fn retain(&mut self, mut retain: impl FnMut(RouteId<&str>) -> bool) {
        self.exact.retain(|route| retain(route.as_view()));
        self.capacities
            .retain(|capacity| retain(RouteId::with_capacity(capacity.as_view(), None)));
    }

    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.capacities.is_empty()
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

impl<'a> FromIterator<RouteId<&'a str>> for RouteSet {
    fn from_iter<T: IntoIterator<Item = RouteId<&'a str>>>(iter: T) -> Self {
        let mut routes = Self::default();
        for route in iter {
            routes.insert_row(route);
        }
        routes
    }
}

/// A veto normally affects just the route whose availability was checked.
/// A catalog row marked for non-chat work can also veto its model's other
/// efforts, because naming a different effort does not make it a chat model.
#[derive(Debug, Clone, Default)]
pub struct AvailabilityRejections {
    exact: HashMap<RouteId, String>,
    capacities: HashMap<CapacityId, String>,
}

impl AvailabilityRejections {
    pub fn is_empty(&self) -> bool {
        self.exact.is_empty()
    }

    pub fn insert_row(&mut self, route: RouteId<&str>, reason: String) {
        if route.variant().is_none() {
            self.capacities
                .insert(route.capacity().to_owned_id(), reason.clone());
        }
        self.insert_exact(route, reason);
    }

    pub fn insert_exact(&mut self, route: RouteId<&str>, reason: String) {
        self.exact.insert(route.to_owned_id(), reason);
    }

    pub fn insert_chat_classification(&mut self, route: RouteId<&str>, reason: String) {
        self.capacities
            .insert(route.capacity().to_owned_id(), reason.clone());
        self.insert_exact(route, reason);
    }

    pub fn exact_reason(&self, route: RouteId<&str>) -> Option<&str> {
        self.exact
            .get(&route as &dyn RouteLookup)
            .map(String::as_str)
    }

    pub fn retain(&mut self, mut retain: impl FnMut(RouteId<&str>, &str) -> bool) {
        self.exact
            .retain(|route, reason| retain(route.as_view(), reason));
        self.capacities.retain(|capacity, reason| {
            retain(RouteId::with_capacity(capacity.as_view(), None), reason)
        });
    }

    pub fn chat_classification(&self, route: RouteId<&str>) -> Option<&str> {
        self.exact_reason(route)
            .or_else(|| {
                self.capacities
                    .get(route.capacity() as &dyn CapacityLookup)
                    .map(String::as_str)
            })
            .filter(|reason| {
                reason.starts_with("not_chat_model:") || reason.starts_with("not_chat_kind:")
            })
    }
}
