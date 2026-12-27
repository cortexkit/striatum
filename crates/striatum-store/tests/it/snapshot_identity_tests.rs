use super::*;
use striatum_core::model_router::{resolve_legacy_route_states, ModelRouteStateSnapshot};
use striatum_core::RouteId;

const KEY: &str = "p/team/small";
const NOW: i64 = 1_000;
const UNTIL: f64 = 5_000.0;

fn snapshots(rig: &Rig) -> [ModelRouteStateSnapshot; 2] {
    snapshots_at(rig, NOW)
}

fn snapshots_at(rig: &Rig, now: i64) -> [ModelRouteStateSnapshot; 2] {
    let store = rig.open();
    let sql = store.build_snapshot_at_for_test(now as f64, now).unwrap();
    let published = store
        .with_reader_for_test(striatum_store::BlockState::load)
        .unwrap()
        .route_state_snapshot(now as f64, now)
        .unwrap();
    assert_eq!(sql, published);
    [sql, published]
}

#[test]
fn snapshot_restart_keeps_outcome_walls_on_the_decisions_route() {
    let [effort, base] = collision_rows();
    for (recorded, saved) in [(&effort, &base), (&base, &effort)] {
        for retry_after in [true, false] {
            let rig = Rig::new("snapshot-outcome-restart");
            let store = rig.open();
            store.upsert_fact(saved, FactSource::Override).unwrap();
            let route = recorded.route_id();
            let other = saved.route_id();
            for attempt in 1..=if retry_after { 1 } else { 3 } {
                let id = store
                    .record_decision(&DecisionInput {
                        task_id: Some(format!("fixture-attempt-{attempt}")),
                        target_agent: "fixture-worker".into(),
                        requirements_json: "{}".into(),
                        selected_route_key: Some(KEY.into()),
                        selected_provider_id: Some(recorded.provider_id.clone()),
                        selected_model_id: Some(recorded.model_id.clone()),
                        selected_variant: Some("not-the-admitted-effort".into()),
                        score_json: "{}".into(),
                        rejected_json: "[]".into(),
                        ..Default::default()
                    })
                    .unwrap();
                let (outcome, error) = if retry_after {
                    (
                        RouteOutcome::QuotaExhausted {
                            retry_after_secs: 30,
                        },
                        None,
                    )
                } else {
                    (
                        RouteOutcome::SessionError,
                        Some("unclassified fixture failure"),
                    )
                };
                set_outcome(&store, &id, outcome, error, NOW + attempt);
            }
            drop(store);
            let now = NOW + 10;
            let sibling = RouteId::with_capacity(*route.capacity(), Some("large"));
            for snapshot in snapshots_at(&rig, now) {
                use striatum_core::route_state_store::route_cooled;
                assert!(route_cooled(None, &snapshot, route, now as f64));
                assert!(!route_cooled(None, &snapshot, other, now as f64));
                assert_eq!(
                    route_cooled(None, &snapshot, sibling, now as f64),
                    retry_after
                );
                let exact = snapshot.route_state(route).unwrap();
                if retry_after {
                    assert_eq!(exact.quota_exhausted_until, Some((NOW + 30_001) as f64));
                    assert!(exact.failure_backoff_until.is_none());
                } else {
                    assert_eq!(
                        exact.failure_backoff_until,
                        Some((NOW + 3 + FAILURE_BACKOFF_INITIAL_MS) as f64)
                    );
                    assert!(exact.quota_exhausted_until.is_none());
                }
            }
        }
    }
}

fn write_wall(store: &SqliteRouteStateStore, capacity: &str) {
    store
        .update_route_state(
            KEY,
            capacity,
            &RouteStateUpdate {
                cooldown_until: Some(UNTIL),
                quota_exhausted_until: Some(UNTIL + 1_000.0),
                quota_pressure: Some(0.75),
                observed_at_ms: Some(NOW),
                ..Default::default()
            },
        )
        .unwrap();
}

fn collision_rows() -> [ModelFact; 2] {
    let mut effort = fact("p", "team");
    effort.variant = Some("small".into());
    [effort, fact("p", "team/small")]
}

#[test]
fn snapshot_valid_pair_does_not_follow_the_catalog_or_the_variant_column() {
    let [effort, base] = collision_rows();
    for (recorded, saved) in [(&effort, &base), (&base, &effort)] {
        let rig = Rig::new("snapshot-valid-pair");
        let store = rig.open();
        store.upsert_fact(saved, FactSource::Override).unwrap();
        let route = recorded.route_id();
        let other = saved.route_id();
        write_wall(&store, &route.capacity().legacy_capacity_key());
        drop(store);
        let columns = stored_route_columns(&rig, KEY);
        assert_eq!(columns.2, saved.model_id);
        assert_eq!(columns.3, saved.variant);

        for mut snapshot in snapshots(&rig) {
            resolve_legacy_route_states(&mut snapshot, std::slice::from_ref(saved));
            assert!(snapshot.legacy_routes.is_empty());
            assert!(snapshot.unresolved_routes.is_empty());
            let exact = snapshot.route_state(route).unwrap();
            assert_eq!(exact.cooldown_until, Some(UNTIL));
            assert_eq!(exact.quota_exhausted_until, Some(UNTIL + 1_000.0));
            let shared = snapshot.capacity_state(*route.capacity()).unwrap();
            assert_eq!(shared.cooldown_until, exact.cooldown_until);
            assert_eq!(shared.quota_exhausted_until, exact.quota_exhausted_until);
            assert_eq!(shared.quota_pressure, Some(0.75));
            assert!(snapshot.route_state(other).is_none());
            assert!(snapshot.capacity_state(*other.capacity()).is_none());
        }
        assert_eq!(stored_route_columns(&rig, KEY), columns);
    }
}

#[test]
fn snapshot_undecodable_pairs_resolve_only_with_corroborating_evidence() {
    let [effort, base] = collision_rows();
    let uncorroborated = fact("p", "different");
    for (columns, facts, expected) in [
        (&base, vec![&effort, &base], Some(base.route_id())),
        (&base, vec![], Some(base.route_id())),
        (&uncorroborated, vec![&effort], Some(effort.route_id())),
        (&base, vec![&effort], None),
        (&uncorroborated, vec![&effort, &base], None),
        (&uncorroborated, vec![], None),
    ] {
        let rig = Rig::new("snapshot-legacy-pair");
        let store = rig.open();
        write_wall(&store, "p");
        // Historical rows can report columns that do not corroborate their key.
        store
            .with_writer_for_test(|conn| {
                conn.execute(
            "UPDATE model_route_state SET model_id=?1, variant='spurious' WHERE route_key=?2",
            rusqlite::params![columns.model_id, KEY],
        )
            })
            .unwrap();
        drop(store);
        let columns_before = stored_route_columns(&rig, KEY);
        let facts: Vec<_> = facts.into_iter().cloned().collect();
        for mut snapshot in snapshots(&rig) {
            let row = &snapshot.legacy_routes[KEY];
            assert_eq!(row.capacity_key, "p");
            assert_eq!(row.provider_id, "p");
            assert_eq!(row.model_id, columns.model_id);
            assert_eq!(row.variant.as_deref(), Some("spurious"));
            assert_eq!(snapshot.legacy_capacities["p"].quota_pressure, Some(0.75));
            resolve_legacy_route_states(&mut snapshot, &facts);
            assert!(snapshot.legacy_routes.is_empty());
            match expected {
                Some(route) => {
                    assert_eq!(
                        snapshot.route_state(route).unwrap().cooldown_until,
                        Some(UNTIL)
                    );
                    assert!(snapshot.unresolved_routes.is_empty());
                    assert_eq!(snapshot.by_route.len(), 1);
                }
                None => {
                    assert!(snapshot.by_route.is_empty());
                    assert_eq!(
                        snapshot.unresolved_routes[KEY].state.cooldown_until,
                        Some(UNTIL)
                    );
                    assert_eq!(
                        snapshot
                            .route_state(base.route_id())
                            .unwrap()
                            .cooldown_until,
                        Some(UNTIL)
                    );
                    assert_eq!(
                        snapshot
                            .route_state(effort.route_id())
                            .unwrap()
                            .quota_exhausted_until,
                        Some(UNTIL + 1_000.0)
                    );
                }
            }
            let other_effort = RouteId::from_parts("p", "team", Some("large"));
            assert!(snapshot.route_state(other_effort).is_none());
            assert!(snapshot.capacity_state(*other_effort.capacity()).is_none());
            assert!(snapshot
                .capacity_state(*base.route_id().capacity())
                .is_none());
        }
        assert_eq!(stored_route_columns(&rig, KEY), columns_before);
    }
}
