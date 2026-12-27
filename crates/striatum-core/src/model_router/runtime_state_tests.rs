use super::*;

#[test]
fn snapshot_colliding_routes_keep_distinct_exact_and_capacity_signals() {
    let effort = RouteId::from_parts("p", "team", Some("small"));
    let model = RouteId::from_parts("p", "team/small", None);
    let snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: HashMap::from([
            (
                effort.to_owned_id(),
                RouteRuntimeState {
                    failure_backoff_until: Some(5_000.0),
                    cooldown_until: Some(2_000.0),
                    ..Default::default()
                },
            ),
            (
                model.to_owned_id(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(3_000.0),
                    ..Default::default()
                },
            ),
        ]),
        by_capacity: HashMap::from([
            (
                effort.capacity().to_owned_id(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(4_000.0),
                    quota_pressure: Some(0.75),
                    ..Default::default()
                },
            ),
            (
                model.capacity().to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(1_500.0),
                    quota_pressure: Some(0.25),
                    ..Default::default()
                },
            ),
        ]),
        ..Default::default()
    };
    for (route, cooldown, quota, backoff, pressure) in [
        (effort, Some(2_000.0), 4_000.0, Some(5_000.0), 0.75),
        (model, Some(1_500.0), 3_000.0, None, 0.25),
        (
            RouteId::from_parts("p", "team", Some("large")),
            None,
            4_000.0,
            None,
            0.75,
        ),
    ] {
        let state = super::super::merged_runtime_state(route, Some(&snapshot));
        assert_eq!(state.cooldown_until, cooldown, "{route:?}");
        assert_eq!(state.quota_exhausted_until, Some(quota), "{route:?}");
        assert_eq!(state.failure_backoff_until, backoff, "{route:?}");
        assert_eq!(state.quota_pressure, Some(pressure), "{route:?}");
    }
}
