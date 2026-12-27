use super::*;
use striatum_core::model_router::{
    resolve_legacy_route_states, ModelRouteStateSnapshot, RouteRuntimeState,
};
use striatum_core::RouteId;

#[path = "route_identity_migration_tests.rs"]
mod migration;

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
fn an_older_decision_alone_can_disprove_a_text_only_capacity_guess() {
    let [effort, literal] = collision_rows();
    for (old, saved) in [(&effort, &literal), (&literal, &effort)] {
        let rig = Rig::new("ledger-only-ambiguity");
        let store = rig.open();
        store.upsert_fact(saved, FactSource::Override).unwrap();
        let record = |model: Option<&ModelFact>| {
            store
                .record_decision(&DecisionInput {
                    target_agent: "fixture-worker".into(),
                    requirements_json: "{}".into(),
                    selected_route_key: Some(KEY.into()),
                    selected_provider_id: model.map(|m| m.provider_id.clone()),
                    selected_model_id: model.map(|m| m.model_id.clone()),
                    score_json: "{}".into(),
                    rejected_json: "[]".into(),
                    ..Default::default()
                })
                .unwrap()
        };
        record(Some(old));
        let id = record(None);
        set_outcome(
            &store,
            &id,
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 30,
            },
            None,
            NOW,
        );
        drop(store);
        for snapshot in snapshots(&rig) {
            assert_eq!(
                snapshot.unresolved_routes[KEY].state.quota_exhausted_until,
                Some(31_000.0)
            );
            for model in [old, saved] {
                let route = model.route_id();
                let sibling = RouteId::with_capacity(*route.capacity(), Some("large"));
                assert!(striatum_core::route_state_store::route_cooled(
                    None, &snapshot, route, NOW as f64
                ));
                assert!(!striatum_core::route_state_store::route_cooled(
                    None, &snapshot, sibling, NOW as f64
                ));
            }
        }
    }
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

fn record_route_decision(
    store: &SqliteRouteStateStore,
    model: &ModelFact,
    admitted_at: i64,
) -> String {
    let id = store
        .record_decision(&DecisionInput {
            target_agent: "fixture-worker".into(),
            requirements_json: "{}".into(),
            selected_route_key: Some(model.route_id().legacy_route_key()),
            selected_provider_id: Some(model.provider_id.clone()),
            selected_model_id: Some(model.model_id.clone()),
            selected_variant: Some("not-the-admitted-effort".into()),
            score_json: "{}".into(),
            rejected_json: "[]".into(),
            ..Default::default()
        })
        .unwrap();
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_route_decisions SET created_at=?1 WHERE id=?2",
                rusqlite::params![admitted_at, id],
            )
        })
        .unwrap();
    id
}

fn outcome_for(store: &SqliteRouteStateStore, model: &ModelFact, at: i64, outcome: RouteOutcome) {
    let id = record_route_decision(store, model, at);
    set_outcome(store, &id, outcome, None, at);
}

fn assert_snapshots(
    store: &SqliteRouteStateStore,
    now: i64,
    check: impl Fn(&ModelRouteStateSnapshot),
) {
    let sql = store.build_snapshot_at_for_test(now as f64, now).unwrap();
    let loaded = store
        .with_reader_for_test(striatum_store::BlockState::load)
        .unwrap();
    let cached = loaded.route_state_snapshot(now as f64, now).unwrap();
    assert_eq!(sql, cached);
    check(&sql);
    check(&cached);
}

#[test]
fn a_colliding_failure_cannot_move_a_quota_block() {
    let [effort, literal] = collision_rows();
    for (first, second) in [(&effort, &literal), (&literal, &effort)] {
        let rig = Rig::new("collision-quota");
        let store = rig.open();
        store.upsert_fact(&literal, FactSource::Override).unwrap();
        outcome_for(
            &store,
            first,
            NOW,
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 30,
            },
        );
        outcome_for(&store, second, NOW + 1, RouteOutcome::SessionError);
        let check = |second_quota| {
            move |snapshot: &ModelRouteStateSnapshot| {
                let blocked = |fact: &ModelFact| {
                    snapshot
                        .capacity_state(*fact.route_id().capacity())
                        .and_then(|state| state.quota_exhausted_until)
                };
                assert_eq!(
                    (blocked(first), blocked(second)),
                    (Some((NOW + 30_000) as f64), second_quota)
                );
            }
        };
        assert_snapshots(&store, NOW + 2, check(None));
        drop(store);
        let store = rig.open();
        assert_snapshots(&store, NOW + 2, check(None));
        outcome_for(
            &store,
            second,
            NOW + 2,
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 50,
            },
        );
        outcome_for(
            &store,
            first,
            NOW - 1,
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 3,
            },
        );
        let expected = Some((NOW + 50_002) as f64);
        assert_snapshots(&store, NOW + 3, check(expected));
        drop(store);
        assert_snapshots(&rig.open(), NOW + 3, check(expected));
    }
}

#[test]
fn a_colliding_success_cannot_clear_a_failure_streak() {
    let [effort, literal] = collision_rows();
    for (first, second) in [(&effort, &literal), (&literal, &effort)] {
        let rig = Rig::new("collision-success");
        let store = rig.open();
        let old = record_route_decision(&store, first, NOW - 1);
        for attempt in 0..3 {
            outcome_for(&store, first, NOW + attempt, RouteOutcome::SessionError);
        }
        let first_backoff = Some((NOW + 2 + FAILURE_BACKOFF_INITIAL_MS) as f64);
        let second_backoff = Some((NOW + 7 + FAILURE_BACKOFF_INITIAL_MS) as f64);
        let check = |expected| {
            move |snapshot: &ModelRouteStateSnapshot| {
                let backoff = |fact: &ModelFact| {
                    snapshot
                        .route_state(fact.route_id())
                        .and_then(|row| row.failure_backoff_until)
                };
                assert_eq!((backoff(first), backoff(second)), expected);
            }
        };
        assert_snapshots(&store, NOW + 3, check((first_backoff, None)));
        outcome_for(&store, second, NOW + 4, RouteOutcome::Completed);
        set_outcome(&store, &old, RouteOutcome::Completed, None, NOW + 4);
        assert_snapshots(&store, NOW + 5, check((first_backoff, None)));
        drop(store);
        let store = rig.open();
        assert_snapshots(&store, NOW + 5, check((first_backoff, None)));
        for attempt in 5..=7 {
            outcome_for(&store, second, NOW + attempt, RouteOutcome::SessionError);
        }
        outcome_for(&store, first, NOW + 1, RouteOutcome::SessionError);
        assert_snapshots(&store, NOW + 8, check((first_backoff, second_backoff)));
        outcome_for(&store, first, NOW + 9, RouteOutcome::Completed);
        assert_snapshots(&store, NOW + 10, check((None, second_backoff)));
        drop(store);
        assert_snapshots(&rig.open(), NOW + 10, check((None, second_backoff)));
    }
}

#[test]
fn contradictory_reports_have_their_own_streak_watermark_and_exact_wall() {
    let [effort, literal] = collision_rows();
    let rig = Rig::new("contradictory-route-outcomes");
    let store = rig.open();
    store.upsert_fact(&effort, FactSource::Override).unwrap();
    store.upsert_fact(&literal, FactSource::Override).unwrap();
    let report = |provider: Option<&str>, model: Option<&str>, outcome, now| {
        let id = store
            .record_decision(&DecisionInput {
                target_agent: "fixture-worker".into(),
                requirements_json: "{}".into(),
                selected_route_key: Some(KEY.into()),
                selected_provider_id: provider.map(str::to_owned),
                selected_model_id: model.map(str::to_owned),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                ..Default::default()
            })
            .unwrap();
        set_outcome(&store, &id, outcome, None, now);
        assert_eq!(
            store
                .get_decision_by_id(&id)
                .unwrap()
                .unwrap()
                .outcome
                .as_deref(),
            Some(outcome.as_str())
        );
    };
    for (offset, provider, model) in [
        (0, Some("q"), Some("other")),
        (1, Some("p"), None),
        (2, None, Some("team")),
    ] {
        report(provider, model, RouteOutcome::SessionError, NOW + offset);
    }
    report(
        Some("q"),
        Some("other"),
        RouteOutcome::SessionError,
        NOW - 1,
    );
    report(Some("q"), Some("other"), RouteOutcome::Completed, NOW + 3);
    report(
        None,
        None,
        RouteOutcome::QuotaExhausted {
            retry_after_secs: 30,
        },
        NOW + 4,
    );
    report(
        Some("q"),
        Some("other"),
        RouteOutcome::QuotaExhausted {
            retry_after_secs: 5,
        },
        NOW + 3,
    );
    store
        .record_provider_cooldown(
            "q",
            KEY,
            "q/other",
            &RouteStateUpdate {
                observed_at_ms: Some(NOW + 2),
                cooldown_until: Some(UNTIL),
                ..Default::default()
            },
        )
        .unwrap();
    let check = |snapshot: &ModelRouteStateSnapshot| {
        let exact = &snapshot.unresolved_routes[KEY].state;
        assert_eq!(
            exact.failure_backoff_until,
            Some((NOW + 2 + FAILURE_BACKOFF_INITIAL_MS) as f64)
        );
        assert_eq!(exact.quota_exhausted_until, Some((NOW + 30_004) as f64));
        for id in [effort.route_id(), literal.route_id()] {
            let typed = &snapshot.by_route[&id.to_owned_id()];
            assert_eq!(typed, &RouteRuntimeState::default());
            assert!(striatum_core::route_state_store::route_cooled(
                None,
                snapshot,
                id,
                (NOW + 5) as f64
            ));
        }
        for id in [
            RouteId::from_parts("p", "team", Some("large")),
            RouteId::from_parts("q", "other", None),
        ] {
            assert!(!striatum_core::route_state_store::route_cooled(
                None,
                snapshot,
                id,
                (NOW + 5) as f64
            ));
        }
    };
    assert!(store.get_provider_cooldown("q").unwrap().is_none());
    assert_snapshots(&store, NOW + 5, check);
    drop(store);
    assert_snapshots(&rig.open(), NOW + 5, check);
}

#[test]
fn provider_wide_write_and_fact_replacement_inherit_without_overwriting_a_sibling() {
    let [effort, literal] = collision_rows();
    let rig = Rig::new("collision-provider-inheritance");
    let store = rig.open();
    store.upsert_fact(&literal, FactSource::Override).unwrap();
    for at in NOW..NOW + 3 {
        outcome_for(&store, &literal, at, RouteOutcome::SessionError);
    }
    store
        .record_provider_cooldown(
            "p",
            "p/witness",
            "p/witness",
            &RouteStateUpdate {
                cooldown_until: Some(UNTIL),
                quota_pressure: Some(0.25),
                observed_at_ms: Some(NOW + 3),
                ..Default::default()
            },
        )
        .unwrap();
    assert_snapshots(&store, NOW + 4, |snapshot| {
        assert!(snapshot.route_state(effort.route_id()).is_none())
    });
    store.upsert_fact(&effort, FactSource::Override).unwrap();
    assert_snapshots(&store, NOW + 4, |snapshot| {
        assert_eq!(
            snapshot
                .route_state(effort.route_id())
                .unwrap()
                .cooldown_until,
            Some(UNTIL)
        );
        assert_eq!(
            snapshot
                .capacity_state(*effort.route_id().capacity())
                .unwrap()
                .quota_pressure,
            Some(0.25)
        );
        assert_eq!(
            snapshot
                .route_state(literal.route_id())
                .unwrap()
                .failure_backoff_until,
            Some((NOW + 2 + FAILURE_BACKOFF_INITIAL_MS) as f64)
        );
    });
    store.upsert_fact(&literal, FactSource::Override).unwrap();
    store
        .record_provider_cooldown(
            "p",
            KEY,
            "p/team",
            &RouteStateUpdate {
                cooldown_until: Some(UNTIL),
                observed_at_ms: Some(NOW + 4),
                ..Default::default()
            },
        )
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            let mut rows = conn.prepare(
                "SELECT m.identity_key,m.consecutive_terminal_failures,b.provider,b.model
            FROM model_route_state m JOIN block b ON b.origin_key=m.identity_key AND b.kind='route'
            WHERE m.route_key=?1 ORDER BY m.identity_key",
            )?;
            let output = rows
                .query_map([KEY], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                output,
                [
                    (
                        r#"["p","team","small"]"#.into(),
                        0,
                        "p".into(),
                        "team".into()
                    ),
                    (
                        r#"["p","team/small",null]"#.into(),
                        3,
                        "p".into(),
                        "team/small".into()
                    )
                ]
            );
            Ok(())
        })
        .unwrap();
    assert_snapshots(&store, NOW + 5, |snapshot| {
        assert_eq!(
            snapshot
                .route_state(effort.route_id())
                .unwrap()
                .cooldown_until,
            Some(UNTIL)
        );
        assert_eq!(
            snapshot
                .route_state(literal.route_id())
                .unwrap()
                .failure_backoff_until,
            Some((NOW + 2 + FAILURE_BACKOFF_INITIAL_MS) as f64)
        );
    });
}

#[test]
fn pruning_same_rendered_fact_removes_its_own_and_spelling_walls_only() {
    let [effort, literal] = collision_rows();
    let rig = Rig::new("collision-prune");
    let store = rig.open();
    store.upsert_fact(&literal, FactSource::Seed).unwrap();
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_facts SET fusiform_present=0 WHERE route_key=?1",
                [KEY],
            )
        })
        .unwrap();
    for capacity in ["p/team", "p/team/small", "q/different"] {
        write_wall(&store, capacity);
    }
    assert!(store
        .prune_unserved_unpicked_facts()
        .unwrap()
        .iter()
        .any(|key| key == KEY));
    assert_snapshots(&store, NOW, |snapshot| {
        assert_eq!(
            snapshot
                .route_state(effort.route_id())
                .unwrap()
                .cooldown_until,
            Some(UNTIL)
        );
        assert!(snapshot.route_state(literal.route_id()).is_none());
        assert!(!snapshot.unresolved_routes.contains_key(KEY));
    });
    store.upsert_fact(&literal, FactSource::Override).unwrap();
    drop(store);
    assert_snapshots(&rig.open(), NOW, |snapshot| {
        assert_eq!(
            snapshot
                .route_state(effort.route_id())
                .unwrap()
                .cooldown_until,
            Some(UNTIL)
        );
        assert_eq!(
            snapshot
                .route_state(literal.route_id())
                .unwrap()
                .cooldown_until,
            None
        );
        assert!(!snapshot.unresolved_routes.contains_key(KEY));
    });
}

#[test]
fn clear_cooldown_drops_singleton_failure_but_keeps_typed_failure() {
    let [effort, _] = collision_rows();
    let rig = Rig::new("clear-singleton-keep-typed-failure");
    let store = rig.open();
    let mut contradictory = effort.clone();
    contradictory.model_id = "other".into();
    for now in NOW..NOW + 3 {
        outcome_for(&store, &effort, now, RouteOutcome::SessionError);
        let id = store
            .record_decision(&DecisionInput {
                target_agent: "fixture-worker".into(),
                requirements_json: "{}".into(),
                selected_route_key: Some(KEY.into()),
                selected_provider_id: Some(contradictory.provider_id.clone()),
                selected_model_id: Some(contradictory.model_id.clone()),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                ..Default::default()
            })
            .unwrap();
        set_outcome(&store, &id, RouteOutcome::SessionError, None, now);
    }
    write_wall(&store, "p/team");
    write_wall(&store, "q/other");
    let backoff = Some((NOW + 2 + FAILURE_BACKOFF_INITIAL_MS) as f64);
    assert_snapshots(&store, NOW + 3, |snapshot| {
        assert_eq!(
            snapshot.unresolved_routes[KEY].state.failure_backoff_until,
            backoff
        );
        assert_eq!(
            snapshot
                .route_state(effort.route_id())
                .unwrap()
                .failure_backoff_until,
            backoff
        );
    });
    let cleared = store.clear_route_cooldowns(KEY).unwrap().unwrap();
    assert_eq!(cleared.route_key, KEY);
    assert_eq!(cleared.routes.len(), 2);
    let check = |snapshot: &ModelRouteStateSnapshot| {
        let typed = snapshot.route_state(effort.route_id()).unwrap();
        assert_eq!(typed.failure_backoff_until, backoff);
        assert_eq!(typed.cooldown_until, None);
        let spelling = &snapshot.unresolved_routes[KEY].state;
        assert_eq!(spelling.cooldown_until, None);
        assert_eq!(spelling.failure_backoff_until, None);
    };
    assert_snapshots(&store, NOW + 3, check);
    drop(store);
    assert_snapshots(&rig.open(), NOW + 3, check);
}

#[test]
fn probe_applicability_distinguishes_capacity_quota_from_exact_failure_and_spelling() {
    let [effort, literal] = collision_rows();
    let rig = Rig::new("route-probe-scope");
    let store = rig.open();
    outcome_for(
        &store,
        &effort,
        NOW,
        RouteOutcome::QuotaExhausted {
            retry_after_secs: 30,
        },
    );
    for now in NOW..NOW + 3 {
        outcome_for(&store, &effort, now, RouteOutcome::SessionError);
    }
    write_wall(&store, "q/other");
    let clocks = store.fence_rechecks().unwrap();
    let sibling = RouteId::from_parts("p", "team", Some("large"));
    let quota = clocks
        .iter()
        .find(|row| row.kind == "route" && row.model.as_deref() == Some("team"))
        .unwrap();
    let failure = clocks.iter().find(|row| row.kind == "failure").unwrap();
    let spelling = clocks
        .iter()
        .find(|row| row.kind == "route" && row.model.is_none())
        .unwrap();
    assert!(quota.holds_capacity_quota(*effort.route_id().capacity(), NOW + 29_999));
    assert!(!quota.holds_capacity_quota(*effort.route_id().capacity(), NOW + 30_000));
    assert!(!quota.holds_capacity_quota(*literal.route_id().capacity(), NOW + 5));
    assert!(quota.applies_to_probe_route(Some(sibling)));
    assert!(!quota.applies_to_probe_route(Some(literal.route_id())));
    assert!(failure.applies_to_probe_route(Some(effort.route_id())));
    assert!(!failure.applies_to_probe_route(Some(sibling)));
    assert!(!failure.applies_to_probe_route(Some(literal.route_id())));
    assert!(spelling.applies_to_probe_route(Some(effort.route_id())));
    assert!(spelling.applies_to_probe_route(Some(literal.route_id())));
    assert!(!spelling.applies_to_probe_route(Some(sibling)));
    assert!(!spelling.holds_capacity_quota(*effort.route_id().capacity(), NOW + 5));
    assert!([quota, failure, spelling]
        .iter()
        .all(|row| !row.applies_to_probe_route(None)));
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
        let columns_for = |id: RouteId<&str>| {
            let conn = rusqlite::Connection::open_with_flags(
                rig.db_path(),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            conn.query_row("SELECT capacity_key,provider_id,model_id,variant FROM model_route_state WHERE identity_key=json_array(?1,?2,?3)",
                rusqlite::params![id.capacity().provider(),id.capacity().model(),id.variant()],
                |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_,String>(2)?,row.get::<_, Option<String>>(3)?))).unwrap()
        };
        let columns = columns_for(route);
        let displaced = columns_for(other);
        assert_eq!(columns.2, recorded.model_id);
        assert_eq!(columns.3, recorded.variant);
        assert_eq!(displaced.2, saved.model_id);
        assert_eq!(displaced.3, saved.variant);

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
            // The catalog's empty inherited row survives the unrelated write.
            assert_eq!(
                snapshot.route_state(other),
                Some(&RouteRuntimeState::default())
            );
            assert_eq!(
                snapshot.capacity_state(*other.capacity()),
                Some(&RouteRuntimeState::default())
            );
        }
        assert_eq!(columns_for(route), columns);
        assert_eq!(columns_for(other), displaced);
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
        let descriptor = dev_descriptor("striatum", rig.db_path());
        let store = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
        // Historical rows can report columns that do not corroborate their key.
        store
            .with_writer_for_test(|conn| {
                conn.execute(
                    "INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,variant,quota_pressure,updated_at)
                     VALUES (?1,'p','p',?2,'spurious',0.75,?3)",
                    rusqlite::params![KEY, columns.model_id, NOW],
                )?;
                conn.execute(
                    "INSERT INTO block(kind,origin_key,provider,model,evidence,evidence_at,quota,deadline,next_recheck_at,cooldown_until,quota_exhausted_until)
                     VALUES ('route',json_array(?1),'p',?2,'fixture',?3,0,?5,?5,?4,?5)",
                    rusqlite::params![KEY,columns.model_id,NOW,UNTIL,UNTIL+1000.0],
                )?;
                Ok(())
            })
            .unwrap();
        drop(store);
        let columns_before = stored_route_columns(&rig, KEY);
        let facts: Vec<_> = facts.into_iter().cloned().collect();
        let store = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
        assert_snapshots(&store, NOW, |snapshot| {
            let mut snapshot = snapshot.clone();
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
        });
        drop(store);
        assert_eq!(stored_route_columns(&rig, KEY), columns_before);
        for mut snapshot in snapshots(&rig) {
            resolve_legacy_route_states(&mut snapshot, &facts);
            assert!(snapshot.legacy_routes.is_empty());
            assert!(snapshot.by_route.is_empty());
            assert!(snapshot.by_capacity.is_empty());
            let spelling = &snapshot.unresolved_routes[KEY];
            assert_eq!(spelling.capacity_key, "p");
            assert_eq!(spelling.provider_id, "p");
            assert_eq!(spelling.model_id, columns.model_id);
            assert_eq!(spelling.variant.as_deref(), Some("spurious"));
            assert_eq!(spelling.state.cooldown_until, Some(UNTIL));
            assert_eq!(spelling.state.quota_exhausted_until, Some(UNTIL + 1_000.0));
            for route in [base.route_id(), effort.route_id()] {
                assert!(striatum_core::route_state_store::route_cooled(
                    None, &snapshot, route, NOW as f64
                ));
            }
            let other = RouteId::from_parts("p", "team", Some("large"));
            assert!(!striatum_core::route_state_store::route_cooled(
                None, &snapshot, other, NOW as f64
            ));
        }
        assert_eq!(stored_route_columns(&rig, KEY), columns_before);
    }
}
