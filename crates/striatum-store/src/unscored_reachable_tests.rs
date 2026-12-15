use super::*;

#[test]
fn migrating_v106_keeps_admissible_sightings_and_starts_reachability_empty() {
    let dir = cortexkit_test_support::ScratchDir::new("reachable-sightings-migration");
    let path = dir.join("route.db");
    let descriptor = crate::dev_descriptor("reachable-sightings", path.to_str().unwrap());
    drop(SqliteRouteStateStore::open_at_version_for_test(&descriptor, 106).unwrap());
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO routing_unscored_admissible_models VALUES ('fixture/model', 10, 20)",
            [],
        )
        .unwrap();

    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert!(store
        .unscored_reachable_model_sightings()
        .unwrap()
        .is_empty());
    let old = Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT model, first_seen_ms, last_seen_ms FROM routing_unscored_admissible_models",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(old, ("fixture/model".into(), 10, 20));
}

#[test]
fn refreshed_sightings_keep_first_seen_until_pruned_or_graded() {
    let dir = cortexkit_test_support::ScratchDir::new("reachable-sightings-retention");
    let path = dir.join("route.db");
    let descriptor = crate::dev_descriptor("reachable-sightings", path.to_str().unwrap());
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    let model = "fixture/model";
    let hour = 3_600_000;
    store
        .observe_unscored_reachable_models(&[model], hour)
        .unwrap();
    store
        .observe_unscored_reachable_models(&[model], 2 * hour - 1)
        .unwrap();
    assert_eq!(
        store.unscored_reachable_model_sightings().unwrap()[model].last_seen_ms,
        hour
    );
    store
        .observe_unscored_reachable_models(&[model], 2 * hour)
        .unwrap();
    drop(store);

    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert_eq!(
        store.unscored_reachable_model_sightings().unwrap()[model],
        ReachableModelSighting {
            first_seen_ms: hour,
            last_seen_ms: 2 * hour,
        }
    );
    assert_eq!(
        store.prune_unscored_reachable_models(2 * hour, 1).unwrap(),
        0
    );
    assert_eq!(
        store
            .prune_unscored_reachable_models(2 * hour + 1, 1)
            .unwrap(),
        1
    );
    store
        .observe_unscored_reachable_models(&[model], 3 * hour)
        .unwrap();
    assert_eq!(
        store.unscored_reachable_model_sightings().unwrap()[model].first_seen_ms,
        3 * hour
    );

    store
        .replace_operator_quality(
            true,
            &BTreeMap::from([(
                "fixture/model-route".into(),
                crate::OperatorQuality {
                    model: model.into(),
                    elo: 1500.0,
                    eq: 1500.0,
                },
            )]),
        )
        .unwrap();
    store
        .observe_unscored_reachable_models(&[model], 4 * hour)
        .unwrap();
    assert!(store
        .unscored_reachable_model_sightings()
        .unwrap()
        .is_empty());
    store
        .replace_operator_quality(false, &BTreeMap::new())
        .unwrap();
    store
        .observe_unscored_reachable_models(&[model], 5 * hour)
        .unwrap();
    assert_eq!(
        store.unscored_reachable_model_sightings().unwrap()[model].first_seen_ms,
        5 * hour
    );
}
