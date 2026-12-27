use super::lift_quota_walls;
use striatum_core::model_router::{admit_routes, LegacyRouteState};
use striatum_core::provider_model_spec::ExclusionPolicy;
use striatum_core::{ModelFact, ModelRequirements, ModelRouteStateSnapshot, RouteRuntimeState};

#[test]
fn saved_reset_lifts_account_quota_but_not_the_shared_spelling_restriction() {
    let mut effort = crate::tests::fact("p", "team");
    effort.variant = Some("small".into());
    let nested = crate::tests::fact("p", "team/small");
    let unrelated = crate::tests::fact("p", "unrelated");
    let key = nested.route_id().legacy_route_key();
    assert_eq!(effort.route_id().legacy_route_key(), key);

    let quota = RouteRuntimeState {
        quota_exhausted_until: Some(20.0),
        ..Default::default()
    };
    let original = ModelRouteStateSnapshot {
        now: 10.0,
        by_route: [(unrelated.route_id().to_owned_id(), quota.clone())].into(),
        by_capacity: [(nested.route_id().capacity().to_owned_id(), quota.clone())].into(),
        unresolved_routes: [(
            key.clone(),
            LegacyRouteState {
                capacity_key: "p/other".into(),
                provider_id: "p".into(),
                model_id: "other".into(),
                variant: None,
                state: quota,
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut attempt = original.clone();
    lift_quota_walls(&mut attempt, false, [&nested, &unrelated].into_iter());

    assert_eq!(
        attempt
            .route_state(unrelated.route_id())
            .unwrap()
            .quota_exhausted_until,
        None
    );
    assert_eq!(
        attempt
            .capacity_state(*nested.route_id().capacity())
            .unwrap()
            .quota_exhausted_until,
        None
    );
    let facts = [effort, nested, unrelated];
    let admission = admit_routes(
        &facts,
        Some(&attempt),
        ExclusionPolicy::none(),
        None,
        &facts.iter().map(ModelFact::route_id).collect(),
        &ModelRequirements { iq: 0.0, eq: 0.0 },
        &Default::default(),
    );
    assert_eq!(admission.admitted.len(), 1);
    assert_eq!(
        admission.admitted[0].route.id().as_view(),
        facts[2].route_id()
    );
    assert_eq!(admission.rejected.len(), 2);
    for fact in &facts[..2] {
        assert!(admission.rejected.iter().any(|row| {
            row.route_id.as_view() == fact.route_id() && row.reason == "quota_exhausted"
        }));
    }
    assert_eq!(
        attempt.unresolved_routes[&key],
        original.unresolved_routes[&key]
    );
}
