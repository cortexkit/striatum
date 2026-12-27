use cortexkit_role_routing_conformance::fixture;
use serde_json::json;
use striatum_core::{RouteId, RouteStateStore, RouteStateUpdate};
use striatum_store::CatalogEfforts;
use subc_protocol::FrameType;

use super::super::{conformance_tests::reserved, efforts::seed_for_test, panels_tests};

const NOW: u64 = 1_800_000_000_000;
const UNMARKED: &str = "p/team/small";
const MARKED: &str = "p/team";
const SIBLING: &str = "p/team/small/large";

#[tokio::test]
async fn panel_waits_for_an_exact_spelling_cooldown_even_with_an_empty_typed_row() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = panels_tests::mixed_login_panel_harness();
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["workload"] = json!("reason");
    });
    let mut efforts = CatalogEfforts::default();
    efforts
        .workloads
        .entry("reason".into())
        .or_default()
        .excluded = true;
    seed_for_test(harness.store_path(), MARKED, efforts);

    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"class":"audit","consumer":fixture::SUMMARY,"seed":"fixed"});
    let store = harness.store();
    store
        .update_route_state(UNMARKED, UNMARKED, &RouteStateUpdate::default())
        .unwrap();
    let reset = NOW + 60_000;
    // The capacity disagrees with the route spelling, so the store records the
    // wall under the raw spelling instead of attaching it to a model or effort.
    let write_spelling_wall = |route, cooldown_until, quota_exhausted_until| {
        store
            .update_route_state(
                route,
                "p/previous-name",
                &RouteStateUpdate {
                    cooldown_until,
                    quota_exhausted_until,
                    observed_at_ms: Some(NOW as i64),
                    unscoped_wall: true,
                    ..Default::default()
                },
            )
            .unwrap();
    };
    write_spelling_wall(SIBLING, Some(reset as f64), None);
    let (frame, open) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{open}");
    assert_eq!(
        open["result"]["seats"][0]["answer"]["route"]["model"], "team/small",
        "{open}"
    );

    write_spelling_wall(UNMARKED, Some(reset as f64), None);
    let snapshot = crate::account_state::published(store, NOW as i64)
        .unwrap()
        .route_state_snapshot(NOW as f64)
        .unwrap();
    let unmarked = RouteId::from_parts("p", "team/small", None);
    assert_eq!(
        snapshot.by_route[&unmarked.to_owned_id()].cooldown_until,
        None
    );
    assert_eq!(
        snapshot
            .unresolved_route_state(unmarked)
            .unwrap()
            .cooldown_until,
        Some(reset as f64)
    );

    let (frame, waiting) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{waiting}");
    assert_eq!(waiting["result"]["seats"], json!([]), "{waiting}");
    let causes = waiting["result"]["shortfall"]["detail"]["causes"]
        .as_array()
        .unwrap();
    assert!(
        causes.iter().any(|cause| {
            cause["model"] == UNMARKED
                && cause["reason"] == "quota_exhausted"
                && cause["reset_at_ms"] == reset
        }),
        "{waiting}"
    );
    assert!(
        causes
            .iter()
            .any(|cause| { cause["model"] == MARKED && cause["reason"] == "workload_excluded" }),
        "{waiting}"
    );

    write_spelling_wall(UNMARKED, None, Some((reset + 1_000) as f64));
    let (frame, lifted) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{lifted}");
    assert_eq!(
        lifted["result"]["seats"][0]["answer"]["route"]["model"], "team",
        "{lifted}"
    );
}
