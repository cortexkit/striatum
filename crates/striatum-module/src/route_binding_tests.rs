//! Bindings belong to one connection, and a captured one knows when it ends.

use super::*;
use crate::routing_v1::Caller;

#[test]
fn a_late_goodbye_ends_no_newer_binding() {
    let routes = BoundRoutes::for_test(7, 1, "direct");
    let first = Caller::for_route(&routes, 7, 1).unwrap();
    assert!(first.is_person());

    routes.bind(
        7,
        BoundRoute::new(2, Some(&Principal::Direct), false, None, None, "shell"),
    );
    assert!(!first.binding_is_current(), "the channel was bound again");
    assert!(!first.is_person());

    routes.release(7, 1);
    let second = Caller::for_route(&routes, 7, 2).unwrap();
    assert!(second.is_person());

    routes.release(7, 2);
    assert!(!second.binding_is_current());
    assert_eq!(
        second.principal, "direct",
        "what it captured stays readable"
    );
    assert!(routes.is_empty());
}

#[test]
fn the_person_is_a_local_direct_route_or_a_paired_device() {
    let module = |module_id: &str| Principal::Reserved {
        module_id: module_id.into(),
    };
    for (principal, scoped, harness, expected) in [
        (Some(Principal::Direct), false, "shell", true),
        (Some(Principal::Direct), true, "shell", false),
        (Some(Principal::Direct), false, "fed-phone:forged", false),
        (Some(module("callosum")), false, "fed-phone:one", true),
        (Some(module("callosum")), true, "fed-app:one", true),
        (Some(module("example-module")), false, "shell", false),
        (Some(Principal::Unverified), false, "shell", false),
        (None, false, "shell", false),
    ] {
        assert_eq!(
            is_person(principal.as_ref(), scoped, harness),
            expected,
            "{principal:?} scoped={scoped} {harness}"
        );
    }
}
