//! Structural identities keep a full model name separate from its effort.

use std::cmp::Ordering;

/// A serving provider and its full model ID, shared by every effort.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CapacityId<S = String> {
    provider: S,
    model: S,
}

impl<S: AsRef<str>> CapacityId<S> {
    pub fn from_parts(provider: S, model: S) -> Self {
        Self { provider, model }
    }

    pub fn provider(&self) -> &str {
        self.provider.as_ref()
    }

    pub fn model(&self) -> &str {
        self.model.as_ref()
    }

    pub fn as_view(&self) -> CapacityId<&str> {
        CapacityId::from_parts(self.provider(), self.model())
    }

    pub fn legacy_capacity_key(&self) -> String {
        make_capacity_key(self.provider(), self.model())
    }
}

/// The exact admitted route, independent of any effort chosen later to serve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteId<S = String> {
    capacity: CapacityId<S>,
    variant: Option<S>,
}

impl<S: AsRef<str>> RouteId<S> {
    pub fn from_parts(provider: S, model: S, variant: Option<S>) -> Self {
        Self::with_capacity(CapacityId::from_parts(provider, model), variant)
    }

    pub fn with_capacity(capacity: CapacityId<S>, variant: Option<S>) -> Self {
        Self { capacity, variant }
    }

    pub fn capacity(&self) -> &CapacityId<S> {
        &self.capacity
    }

    pub fn variant(&self) -> Option<&str> {
        self.variant.as_ref().map(AsRef::as_ref)
    }

    pub fn as_view(&self) -> RouteId<&str> {
        RouteId::with_capacity(self.capacity.as_view(), self.variant())
    }

    pub fn to_owned_id(&self) -> RouteId {
        RouteId::from_parts(
            self.capacity.provider().to_owned(),
            self.capacity.model().to_owned(),
            self.variant().map(str::to_owned),
        )
    }

    pub fn legacy_route_key(&self) -> String {
        make_route_key(
            self.capacity.provider(),
            self.capacity.model(),
            self.variant(),
        )
    }

    pub fn legacy_pin(&self) -> String {
        make_pin(
            self.capacity.provider(),
            self.capacity.model(),
            self.variant(),
        )
    }
}

/// Compare historical keys without allocating either rendering.
pub(crate) fn compare_legacy_route_keys(a: &RouteId, b: &RouteId) -> Ordering {
    fn bytes(route: &RouteId) -> impl Iterator<Item = u8> + '_ {
        let capacity = route.capacity();
        capacity
            .provider()
            .bytes()
            .chain(std::iter::once(b'/'))
            .chain(capacity.model().bytes())
            .chain(
                route
                    .variant()
                    .into_iter()
                    .flat_map(|variant| std::iter::once(b'/').chain(variant.bytes())),
            )
    }
    bytes(a).cmp(bytes(b))
}

/// Historical slash-format route key. A slash in a model name is not escaped.
pub fn make_route_key(provider_id: &str, model_id: &str, variant: Option<&str>) -> String {
    match variant {
        Some(variant) => [provider_id, model_id, variant].join("/"),
        None => make_capacity_key(provider_id, model_id),
    }
}

/// Legacy capacity key used on the wire and in storage.
pub fn make_capacity_key(provider_id: &str, model_id: &str) -> String {
    [provider_id, model_id].join("/")
}

/// Legacy request pin; catalog-aware parsing gives the full model name priority.
pub fn make_pin(provider_id: &str, model_id: &str, variant: Option<&str>) -> String {
    let mut pin = make_capacity_key(provider_id, model_id);
    if let Some(variant) = variant {
        pin.push(':');
        pin.push_str(variant);
    }
    pin
}

#[cfg(test)]
#[path = "model_identity_tests.rs"]
mod tests;
