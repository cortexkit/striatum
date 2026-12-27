use super::*;

#[test]
fn availability_identity_keyless_effort_alone_bypasses_the_capacity_quota() {
    use striatum_core::model_router::{admit_routes, RouteRuntimeState};
    use striatum_core::provider_model_spec::ExclusionPolicy;
    use striatum_core::{CapacityId, ModelRequirements, DEFAULT_ROUTING_CONFIG};

    let mut keyless = crate::tests::fact("p", "team");
    keyless.variant = Some("small".into());
    let mut credentialed = keyless.clone();
    credentialed.variant = Some("large".into());
    let colliding = crate::tests::fact("p", "team/small");
    let mut facts = [keyless, credentialed, colliding];
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1.0,
        ..Default::default()
    };
    for model in ["team", "team/small"] {
        snapshot.by_capacity.insert(
            CapacityId::from_parts("p", model).to_owned_id(),
            RouteRuntimeState {
                quota_exhausted_until: Some(20.0),
                ..Default::default()
            },
        );
    }
    let routes = HashSet::from([facts[0].route_id().to_owned_id()]);
    clear_account_state(&routes, &mut facts, &mut snapshot);
    let admission = admit_routes(
        &facts,
        Some(&snapshot),
        ExclusionPolicy::none(),
        None,
        &facts.iter().map(ModelFact::route_id).collect(),
        &ModelRequirements { iq: 25.0, eq: 0.0 },
        &DEFAULT_ROUTING_CONFIG,
    );
    assert_eq!(admission.rejected.len(), 2);
    assert!(admission
        .rejected
        .iter()
        .all(|row| row.reason == "quota_exhausted"));
    assert_eq!(admission.admitted.len(), 1);
    assert_eq!(
        admission.admitted[0].route.id().as_view(),
        facts[0].route_id()
    );
}
