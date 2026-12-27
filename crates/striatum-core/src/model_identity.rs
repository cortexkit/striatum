//! Structural identities keep a full model name separate from its effort.

use std::{
    borrow::Borrow,
    cmp::Ordering,
    hash::{Hash, Hasher},
};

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

    pub fn to_owned_id(&self) -> CapacityId {
        CapacityId::from_parts(self.provider().to_owned(), self.model().to_owned())
    }

    pub fn legacy_capacity_key(&self) -> String {
        make_capacity_key(self.provider(), self.model())
    }
}

impl<'a> CapacityId<&'a str> {
    /// Decode a stored capacity key without splitting the full model name.
    pub fn from_legacy_key(key: &'a str) -> Option<Self> {
        let (provider, model) = key.split_once('/')?;
        Some(Self::from_parts(provider, model))
    }
}

/// The exact admitted route, independent of any effort chosen later to serve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteId<S = String> {
    capacity: CapacityId<S>,
    variant: Option<S>,
}

/// A stored route key names a reasoning effort only when it extends the full
/// capacity key after a slash. An equal key names the base model.
pub fn legacy_variant_after_capacity<'a>(
    route_key: &'a str,
    capacity_key: &str,
) -> Option<Option<&'a str>> {
    let tail = route_key.strip_prefix(capacity_key)?;
    if tail.is_empty() {
        Some(None)
    } else {
        tail.strip_prefix('/').map(Some)
    }
}

// Let standard HashMaps of owned identities look up the same parts borrowed
// from a fact. Hash and equality must agree with the owned structural key.
macro_rules! identity_lookup {
    ($identity:ident, $lookup:ident) => {
        pub trait $lookup {
            fn view(&self) -> $identity<&str>;
        }

        impl<S: AsRef<str>> $lookup for $identity<S> {
            fn view(&self) -> $identity<&str> {
                self.as_view()
            }
        }

        impl<'a> Borrow<dyn $lookup + 'a> for $identity {
            fn borrow(&self) -> &(dyn $lookup + 'a) {
                self
            }
        }

        impl Hash for dyn $lookup + '_ {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.view().hash(state);
            }
        }

        impl PartialEq for dyn $lookup + '_ {
            fn eq(&self, other: &Self) -> bool {
                self.view() == other.view()
            }
        }

        impl Eq for dyn $lookup + '_ {}
    };
}

identity_lookup!(CapacityId, CapacityLookup);
identity_lookup!(RouteId, RouteLookup);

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

/// Compare historical route keys without allocating either rendering. Distinct
/// routes with the same spelling still have a deterministic order.
pub fn compare_legacy_route_keys<A: AsRef<str>, B: AsRef<str>>(
    a: &RouteId<A>,
    b: &RouteId<B>,
) -> Ordering {
    legacy_route_key_bytes(a)
        .cmp(legacy_route_key_bytes(b))
        .then_with(|| a.as_view().cmp(&b.as_view()))
}

pub(crate) fn legacy_route_key_bytes<S: AsRef<str>>(
    route: &RouteId<S>,
) -> impl Iterator<Item = u8> + '_ {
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

/// Preserve the order of rendered capacity keys, even when a model contains slashes.
pub fn compare_legacy_capacity_keys<A: AsRef<str>, B: AsRef<str>>(
    a: &CapacityId<A>,
    b: &CapacityId<B>,
) -> Ordering {
    fn bytes<S: AsRef<str>>(capacity: &CapacityId<S>) -> impl Iterator<Item = u8> + '_ {
        capacity
            .provider()
            .bytes()
            .chain(std::iter::once(b'/'))
            .chain(capacity.model().bytes())
    }
    bytes(a)
        .cmp(bytes(b))
        .then_with(|| a.as_view().cmp(&b.as_view()))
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
