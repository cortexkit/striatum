use super::*;
use std::borrow::Borrow;
use std::collections::{BTreeSet, HashSet};
use std::ops::Deref;

// The inferred marker is ambiguous if the type implements a forbidden trait.
macro_rules! assert_not_impl {
    ($ty:ty, $bound:path) => {
        const _: fn() = || {
            trait Check<Marker> {
                fn check() {}
            }
            struct UnexpectedImpl;
            impl<T: ?Sized> Check<()> for T {}
            impl<T: ?Sized + $bound> Check<UnexpectedImpl> for T {}
            let _ = <$ty as Check<_>>::check;
        };
    };
}

macro_rules! assert_separate {
    ($source:ty, $other:ty) => {
        assert_not_impl!($source, Into<$other>);
        assert_not_impl!($source, Deref<Target = $other>);
        assert_not_impl!($source, AsRef<$other>);
        assert_not_impl!($source, Borrow<$other>);
        assert_not_impl!($source, Into<String>);
        assert_not_impl!($source, Into<&'static str>);
        assert_not_impl!($source, Deref<Target = str>);
        assert_not_impl!($source, AsRef<str>);
        assert_not_impl!($source, Borrow<str>);
    };
}

assert_separate!(RouteId, CapacityId);
assert_separate!(CapacityId, RouteId);
assert_separate!(RouteId<&'static str>, CapacityId<&'static str>);
assert_separate!(CapacityId<&'static str>, RouteId<&'static str>);
assert_separate!(RouteId, CapacityId<&'static str>);
assert_separate!(CapacityId, RouteId<&'static str>);
assert_separate!(RouteId<&'static str>, CapacityId);
assert_separate!(CapacityId<&'static str>, RouteId);

#[test]
fn slash_collisions_are_distinct_structural_keys() {
    let effort = RouteId::from_parts("p", "team", Some("small"));
    let model = RouteId::from_parts("p", "team/small", None);
    assert_eq!(effort.legacy_route_key(), model.legacy_route_key());
    assert_eq!(effort.legacy_pin(), "p/team:small");
    assert_eq!(model.legacy_pin(), "p/team/small");
    assert_eq!(HashSet::from([effort, model]).len(), 2);
    assert_eq!(BTreeSet::from([effort, model]).len(), 2);
    // The wire spelling ties, but a ranked list must not depend on which
    // of the two records the catalog supplied first.
    assert_eq!(
        legacy_route_key_bytes(&effort).cmp(legacy_route_key_bytes(&model)),
        Ordering::Equal
    );
    assert_eq!(
        compare_legacy_route_keys(&effort.to_owned_id(), &model.to_owned_id()),
        Ordering::Less
    );
    assert_eq!(
        compare_legacy_route_keys(&model, &effort),
        Ordering::Greater
    );
    assert_ne!(effort.capacity(), model.capacity());
    assert_eq!(
        effort.capacity(),
        RouteId::from_parts("p", "team", None).capacity()
    );
}

#[test]
fn legacy_key_comparison_compares_the_rendered_separator_bytes() {
    let left = RouteId::from_parts("p", "a-b", None).to_owned_id();
    let right = RouteId::from_parts("p", "a", Some("z")).to_owned_id();
    assert!(left > right);
    assert_eq!(compare_legacy_route_keys(&left, &right), Ordering::Less);
}

#[test]
fn identity_parts_are_preserved_verbatim() {
    let route = RouteId::from_parts(" P ", "Team/Exact:Size", Some(""));
    let owned = route.to_owned_id();
    assert_eq!(owned.as_view(), route);
    assert_eq!(owned.capacity().as_view().provider(), " P ");
    assert_eq!(owned.capacity().model(), "Team/Exact:Size");
    assert_eq!(owned.variant(), Some(""));
    assert_ne!(route, RouteId::with_capacity(*route.capacity(), None));
    assert_eq!(
        route.capacity().legacy_capacity_key(),
        " P /Team/Exact:Size"
    );
    assert_eq!(route.legacy_route_key(), " P /Team/Exact:Size/");
    assert_eq!(route.legacy_pin(), " P /Team/Exact:Size:");
}
