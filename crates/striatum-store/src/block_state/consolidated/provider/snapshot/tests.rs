use super::*;
use striatum_core::RouteStateStore;

/// Keep the real pre-migration insert trigger and frozen SQL reader separate
/// from the native store. Only the native store runs the block migration.
struct Pair {
    legacy: crate::SqliteRouteStateStore,
    native: crate::SqliteRouteStateStore,
    now: i64,
    deadline: i64,
    _scratch: cortexkit_test_support::ScratchDir,
}

impl Pair {
    fn new(expired: bool) -> Self {
        Self::with_prior_catalogue_route(expired, false)
    }

    fn with_prior_catalogue_route(expired: bool, prior_route: bool) -> Self {
        let scratch = cortexkit_test_support::ScratchDir::new("derived-provider-snapshot");
        let old = crate::dev_descriptor(
            "old-provider-snapshot",
            scratch.path().join("old.db").to_string_lossy(),
        );
        let new = crate::dev_descriptor(
            "native-provider-snapshot",
            scratch.path().join("new.db").to_string_lossy(),
        );
        let migrations = crate::route_state_migrations();
        let block = migrations
            .iter()
            .position(|migration| migration.statements == block_storage::MIGRATION)
            .unwrap();
        let previous = migrations[..block].last().unwrap().version;
        let legacy =
            crate::SqliteRouteStateStore::open_at_version_for_test(&old, previous).unwrap();
        let staged =
            crate::SqliteRouteStateStore::open_at_version_for_test(&new, previous).unwrap();
        let now = crate::now_ms();
        let evidence_at = if expired { now - 120_000 } else { now - 100 };
        let deadline = if expired { now - 60_000 } else { now + 60_000 };
        for store in [&legacy, &staged] {
            store.with_writer_for_test(|conn| {
                if prior_route {
                    conn.execute("INSERT INTO model_facts(route_key,capacity_key,provider_id,model_id,scores_json,confidence,updated_at)
                        VALUES ('derived/before','derived/before','derived','before','{}','curated',?1)", [now-200])?;
                }
                conn.execute("INSERT INTO provider_cooldown_state(provider_key,cooldown_until,quota_exhausted_until,wall_class,wall_unscoped,wall_observed_at,last_error,last_error_at,updated_at)
                    VALUES ('derived',?1,?2,'billing',1,?3,'provider-capacity',?3,?3)", rusqlite::params![deadline, deadline + 10_000, evidence_at])?;
                conn.execute("INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,cooldown_until,wall_unscoped,wall_observed_at,last_error,last_error_at,updated_at)
                    VALUES ('derived/independent','derived/independent','derived','independent',?1,1,?2,'independent-capacity',?2,?2)", rusqlite::params![now+120_000, now-50])?;
                // Create the probe retry before the refusal's deadline passes;
                // inserting already-expired evidence would just archive it instead.
                fence_rechecks::legacy::sync_at(conn, if expired { evidence_at + 1 } else { now })
            }).unwrap();
        }
        drop(staged);
        let native = crate::SqliteRouteStateStore::open_at_version_for_test(&new, 96).unwrap();
        Self {
            legacy,
            native,
            now,
            deadline,
            _scratch: scratch,
        }
    }

    fn insert_catalogue(&self) {
        let insert = |conn: &rusqlite::Connection| {
            conn.execute("INSERT INTO model_facts(route_key,capacity_key,provider_id,model_id,scores_json,confidence,updated_at)
                VALUES ('derived/new','derived/new','derived','new','{}','curated',?1)", [self.now]).map(|_| ())
        };
        self.legacy.with_writer_for_test(insert).unwrap();
        let now = self.now;
        self.native.account_command(crate::AccountCommandKind::Maintenance, move |tx| tx.pool_sql(|conn| {
            conn.execute("INSERT INTO model_facts(route_key,capacity_key,provider_id,model_id,scores_json,confidence,updated_at)
                VALUES ('derived/new','derived/new','derived','new','{}','curated',?1)", [now]).map(|_| ())
        })).unwrap();
    }

    fn native_snapshot(&self, now: i64) -> striatum_core::model_router::ModelRouteStateSnapshot {
        let sql = self
            .native
            .build_snapshot_at_for_test(now as f64, now)
            .unwrap();
        let memory = self
            .native
            .with_reader_for_test(BlockState::load)
            .unwrap()
            .route_state_snapshot(now as f64, now)
            .unwrap();
        assert_eq!(
            memory, sql,
            "native memory and native SQL use the same public view"
        );
        sql
    }

    fn frozen_snapshot(&self, now: i64) -> striatum_core::model_router::ModelRouteStateSnapshot {
        self.legacy
            .with_reader_for_test(|conn| {
                Ok(crate::route_snapshot::legacy_read_snapshot(
                    conn, now as f64, now,
                ))
            })
            .unwrap()
            .unwrap()
    }

    fn compare_frozen(&self, now: i64) -> striatum_core::model_router::ModelRouteStateSnapshot {
        let expected = self.frozen_snapshot(now);
        let actual = self.native_snapshot(now);
        assert_eq!(actual, expected, "the native public snapshot matches the untouched frozen SQL reader and old insert trigger");
        actual
    }

    fn assert_no_stored_inheritance(&self) {
        self.native.with_reader_for_test(|conn| {
            let frozen: (Option<f64>, Option<f64>, Option<String>, bool) = conn.query_row(
                "SELECT cooldown_until,quota_exhausted_until,wall_class,wall_unscoped FROM model_route_state WHERE route_key='derived/new'", [],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?;
            assert_eq!(frozen, (None,None,None,false));
            assert_eq!(conn.query_row("SELECT count(*) FROM block WHERE kind='route' AND origin_key=json_array('derived/new')", [], |row| row.get::<_,i64>(0))?, 0);
            Ok(())
        }).unwrap();
    }
}

#[test]
fn native_catalogue_snapshot_matches_frozen_fields_after_registered_migration() {
    let pair = Pair::new(false);
    pair.insert_catalogue();
    let snapshot = pair.compare_frozen(pair.now);
    let new = &snapshot.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)];
    assert_eq!(new.cooldown_until, Some(pair.deadline as f64));
    assert_eq!(
        new.quota_exhausted_until,
        Some((pair.deadline + 10_000) as f64)
    );
    assert_eq!(new.wall_class, Some(striatum_core::RouteWallClass::Billing));
    pair.assert_no_stored_inheritance();
}

#[test]
fn native_catalogue_provider_projection_preserves_longer_independent_evidence() {
    let pair = Pair::new(false);
    pair.insert_catalogue();
    let snapshot = pair.compare_frozen(pair.now);
    let independent = &snapshot.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "independent".to_owned(), None)];
    assert_eq!(
        independent.cooldown_until,
        Some((pair.now + 120_000) as f64)
    );
    assert_eq!(independent.quota_exhausted_until, None);
    assert_eq!(independent.wall_class, None);
    pair.assert_no_stored_inheritance();
}

#[test]
fn native_catalogue_provider_projection_disappears_on_a_real_heal() {
    let pair = Pair::new(false);
    pair.insert_catalogue();
    let before = pair.compare_frozen(pair.now);
    assert_eq!(
        before.by_route
            [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)]
            .cooldown_until,
        Some(pair.deadline as f64)
    );
    pair.native
        .account_transaction(|tx| {
            tx.heal_serving_fences(
                "derived",
                "account",
                "credential",
                "new",
                None,
                pair.now + 1,
                pair.now + 2,
            )
        })
        .unwrap();
    let after = pair.native_snapshot(pair.now + 2);
    let new = &after.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)];
    assert_eq!(new.cooldown_until, None);
    assert_eq!(new.quota_exhausted_until, None);
    assert_eq!(new.wall_class, None);
    assert_eq!(
        after.by_route[&striatum_core::RouteId::from_parts(
            "derived".to_owned(),
            "independent".to_owned(),
            None
        )]
            .cooldown_until,
        Some((pair.now + 120_000) as f64)
    );
    pair.assert_no_stored_inheritance();
}

#[test]
fn native_catalogue_provider_projection_keeps_the_claimed_provider_term_raw() {
    let pair = Pair::new(false);
    pair.insert_catalogue();
    pair.compare_frozen(pair.now);
    let provider = pair
        .native
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|row| row.kind == "provider" && row.provider == "derived")
        .unwrap();
    let claimed_at = pair.deadline + 10_001;
    let query = claimed_at + 1;
    assert!(pair
        .native
        .account_transaction(|tx| tx.grant_fence_rechecks(
            std::slice::from_ref(&provider),
            claimed_at,
            Some("derived-probe"),
        ))
        .unwrap());
    let raw = pair
        .native
        .get_provider_cooldown("derived")
        .unwrap()
        .unwrap();
    assert_eq!(raw.cooldown_until, Some(pair.deadline as f64));
    assert_eq!(
        raw.quota_exhausted_until,
        Some((pair.deadline + 10_000) as f64)
    );
    let empty = striatum_core::model_router::ModelRouteStateSnapshot::default();
    assert!(!striatum_core::route_state_store::route_cooled(
        Some(&raw),
        &empty,
        striatum_core::RouteId::from_parts("derived", "new", None),
        query as f64
    ));
    let snapshot = pair.native_snapshot(query);
    assert!(snapshot.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)]
        .cooldown_until
        .is_some_and(|until| until > query as f64));
    assert!(striatum_core::route_state_store::route_cooled(
        Some(&raw),
        &snapshot,
        striatum_core::RouteId::from_parts("derived", "new", None),
        query as f64
    ));
    pair.assert_no_stored_inheritance();
}

#[test]
fn route_minted_after_provider_expiry_is_not_blocked() {
    let pair = Pair::new(true);
    let provider = pair
        .native
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|row| row.kind == "provider")
        .expect("the previously registered provider clock still exists");
    assert!(provider.due_at() < pair.now);
    let raw = pair
        .native
        .get_provider_cooldown("derived")
        .unwrap()
        .unwrap();
    assert!(raw
        .cooldown_until
        .is_some_and(|until| until < pair.now as f64));
    pair.insert_catalogue();
    let snapshot = pair.compare_frozen(pair.now);
    let new = &snapshot.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)];
    // The old SQL snapshot keeps expired deadlines and the billing class.
    // Preserve those fields exactly; without a later probe claim they must
    // not cool this newly minted route.
    assert_eq!(new.cooldown_until, Some(pair.deadline as f64));
    assert_eq!(
        new.quota_exhausted_until,
        Some((pair.deadline + 10_000) as f64)
    );
    assert_eq!(new.wall_class, Some(striatum_core::RouteWallClass::Billing));
    let empty = striatum_core::model_router::ModelRouteStateSnapshot::default();
    assert!(!striatum_core::route_state_store::route_cooled(
        Some(&raw),
        &empty,
        striatum_core::RouteId::from_parts("derived", "new", None),
        pair.now as f64
    ));
    assert!(!striatum_core::route_state_store::route_cooled(
        Some(&raw),
        &snapshot,
        striatum_core::RouteId::from_parts("derived", "new", None),
        pair.now as f64
    ));
    pair.assert_no_stored_inheritance();
}

#[test]
fn preexisting_route_is_blocked_only_while_the_provider_is_active() {
    let pair = Pair::with_prior_catalogue_route(false, true);
    pair.insert_catalogue();
    // The old insert trigger left this earlier row empty. That stored-data
    // artifact must not bypass an active provider block after migration.
    let frozen = pair.frozen_snapshot(pair.now);
    let before = &frozen.by_route
        [&striatum_core::RouteId::from_parts("derived".to_owned(), "before".to_owned(), None)];
    assert_eq!(before.cooldown_until, None);
    assert_eq!(before.quota_exhausted_until, None);
    assert_eq!(before.wall_class, None);
    assert_eq!(
        frozen.by_route
            [&striatum_core::RouteId::from_parts("derived".to_owned(), "new".to_owned(), None)]
            .cooldown_until,
        Some(pair.deadline as f64)
    );
    let snapshot = pair.native_snapshot(pair.now);
    for route in ["derived/before", "derived/new"] {
        assert!(striatum_core::route_state_store::route_cooled(
            None,
            &snapshot,
            striatum_core::RouteId::with_capacity(
                striatum_core::CapacityId::from_legacy_key(route).unwrap(),
                None
            ),
            pair.now as f64
        ));
    }
    pair.native
        .account_transaction(|tx| {
            tx.heal_serving_fences(
                "derived",
                "account",
                "credential",
                "before",
                None,
                pair.now + 1,
                pair.now + 2,
            )
        })
        .unwrap();
    let healed = pair.native_snapshot(pair.now + 2);
    for route in ["derived/before", "derived/new"] {
        assert!(!striatum_core::route_state_store::route_cooled(
            None,
            &healed,
            striatum_core::RouteId::with_capacity(
                striatum_core::CapacityId::from_legacy_key(route).unwrap(),
                None
            ),
            (pair.now + 2) as f64
        ));
    }
    pair.assert_no_stored_inheritance();
}

#[test]
fn real_older_model_success_can_leave_a_newer_provider_without_a_route_source() {
    let scratch = cortexkit_test_support::ScratchDir::new("real-provider-source-reachability");
    let store = crate::SqliteRouteStateStore::open(&crate::dev_descriptor(
        "real-provider-source-reachability",
        scratch.path().join("state.db").to_string_lossy(),
    ))
    .unwrap();
    let now = crate::now_ms();
    let fact: striatum_core::ModelFact = serde_json::from_value(serde_json::json!({
        "providerID":"reach", "modelID":"before", "scores":{"elo":1000,"eq":50,"speed":50}, "confidence":"unknown"
    })).unwrap();
    store
        .upsert_fact(&fact, striatum_core::FactSource::Override)
        .unwrap();
    store
        .update_route_state(
            "reach/before",
            "reach/before",
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some((now + 120_000) as f64),
                observed_at_ms: Some(now - 200),
                last_error: Some("independent-capacity".into()),
                unscoped_wall: true,
                ..Default::default()
            },
        )
        .unwrap();
    store
        .record_provider_cooldown(
            "reach",
            "reach/other",
            "reach/other",
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some((now + 90_000) as f64),
                observed_at_ms: Some(now - 100),
                last_error: Some("provider-capacity".into()),
                unscoped_wall: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        store.build_snapshot(now as f64).unwrap().by_route
            [&striatum_core::RouteId::from_parts("reach".to_owned(), "before".to_owned(), None)]
            .cooldown_until,
        Some((now + 120_000) as f64)
    );
    // This successful run started after the model refusal, but before the
    // provider's newer evidence. It can heal only the older refusal.
    store
        .account_transaction(|tx| {
            tx.heal_serving_fences(
                "reach",
                "account",
                "credential",
                "before",
                None,
                now - 150,
                now,
            )
        })
        .unwrap();
    // That call names the provider and model but not the route, so it cannot
    // clear evidence held by one exact route.
    let route_source = || {
        store
            .with_reader_for_test(|conn| {
                conn.query_row(
                    "SELECT source_present FROM block WHERE kind='route' AND origin_key=json_array('reach','before',NULL)",
                    [],
                    |row| row.get::<_, bool>(0),
                )
            })
            .unwrap()
    };
    assert!(route_source());
    // The run's completed report names the route its decision selected.
    store
        .seed_preupgrade_decision_for_test(
            &crate::V1Decision {
                decision_id: "older-run".into(),
                principal: "principal".into(),
                consumer: "consumer".into(),
                allowed_account_class: striatum_core::accounts::AllowedAccountClass::NotPayPerToken,
                project_id: None,
                provider: "reach".into(),
                model: "before".into(),
                variant: None,
                runner_module: "runner".into(),
                affinity: None,
                created_at_ms: now - 150,
                expires_at_ms: now + 600_000,
            },
            true,
        )
        .unwrap();
    store
        .v1_commit_report(
            "older-run",
            "outcome",
            "report:older-run",
            &crate::V1Recorded {
                body_json: "{}".into(),
                answer_json: "{}".into(),
            },
            striatum_core::RouteOutcome::Completed,
            None,
            false,
            &crate::V1ReportEffects {
                lift_credential: Some(("reach".into(), "credential".into())),
                ..Default::default()
            },
            None,
            |_| Ok(()),
            now,
        )
        .unwrap()
        .unwrap();
    assert!(!route_source());
    store.with_reader_for_test(|conn| {
        let state: (bool,bool,Option<i64>,String) = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM block WHERE kind='provider' AND provider='reach' AND source_present=1),
             EXISTS(SELECT 1 FROM block WHERE kind='route' AND origin_key=json_array('reach','before',NULL) AND source_present=1),
             (SELECT wall_observed_at FROM model_route_state WHERE route_key='reach/before'),
             (SELECT cleared_models FROM block WHERE kind='provider' AND provider='reach')", [],
            |row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?;
        assert_eq!(state,(true,false,Some(now-200),"[]".into()));
        Ok(())
    }).unwrap();
    assert!(store
        .load_blocks(now)
        .unwrap()
        .blocks
        .iter()
        .any(|row| row.kind == "provider" && row.scope.provider == "reach"));
    assert_eq!(
        store
            .get_provider_cooldown("reach")
            .unwrap()
            .unwrap()
            .cooldown_until,
        Some((now + 90_000) as f64)
    );
    let mut after = fact.clone();
    after.model_id = "after".into();
    store
        .upsert_fact(&after, striatum_core::FactSource::Override)
        .unwrap();
    let snapshot = store.build_snapshot(now as f64).unwrap();
    for route in ["reach/before", "reach/after"] {
        assert!(
            striatum_core::route_state_store::route_cooled(
                None,
                &snapshot,
                striatum_core::RouteId::with_capacity(
                    striatum_core::CapacityId::from_legacy_key(route).unwrap(),
                    None
                ),
                now as f64
            ),
            "the shared snapshot must still enforce the newer provider wall: {route}"
        );
    }
    store
        .account_transaction(|tx| {
            tx.heal_serving_fences(
                "reach",
                "account",
                "credential",
                "before",
                None,
                now + 1,
                now + 2,
            )
        })
        .unwrap();
    let healed = store.build_snapshot((now + 2) as f64).unwrap();
    for route in ["reach/before", "reach/after"] {
        assert!(!striatum_core::route_state_store::route_cooled(
            None,
            &healed,
            striatum_core::RouteId::with_capacity(
                striatum_core::CapacityId::from_legacy_key(route).unwrap(),
                None
            ),
            (now + 2) as f64
        ));
    }
}

#[test]
fn migration_can_keep_newer_provider_above_a_model_healed_by_older_success() {
    let scratch = cortexkit_test_support::ScratchDir::new("migrated-provider-reachability");
    let descriptor = crate::dev_descriptor(
        "migrated-provider-reachability",
        scratch.path().join("state.db").to_string_lossy(),
    );
    let migrations = crate::route_state_migrations();
    let block = migrations
        .iter()
        .position(|migration| migration.statements == block_storage::MIGRATION)
        .unwrap();
    let previous = migrations[..block].last().unwrap().version;
    let old =
        crate::SqliteRouteStateStore::open_at_version_for_test(&descriptor, previous).unwrap();
    let now = crate::now_ms();
    old.with_writer_for_test(|conn| {
        conn.execute("INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,cooldown_until,wall_unscoped,wall_observed_at,last_error,last_error_at,updated_at)
            VALUES ('migrated-reach/before','migrated-reach/before','migrated-reach','before',?1,1,?2,'independent-capacity',?2,?2)", rusqlite::params![now+120_000,now-200])?;
        conn.execute("INSERT INTO provider_cooldown_state(provider_key,cooldown_until,wall_unscoped,wall_observed_at,last_error,last_error_at,updated_at)
            VALUES ('migrated-reach',?1,1,?2,'provider-capacity',?2,?2)", rusqlite::params![now+90_000,now-100])?;
        fence_rechecks::legacy::sync_at(conn,now)?;
        // Reproduce legacy heal_origins' route writes: clear the model's wall
        // fields and set fence_recheck.cleared_at. A run admitted at now-150
        // follows the now-200 model evidence but predates the now-100 provider
        // evidence, so provider_cooldown_state must retain the provider refusal.
        conn.execute("UPDATE model_route_state SET cooldown_until=NULL,quota_exhausted_until=NULL,wall_class=NULL WHERE route_key='migrated-reach/before'", [])?;
        conn.execute("UPDATE fence_recheck SET cleared_at=?1,claim_owner=NULL WHERE kind='route' AND origin_key=json_array('migrated-reach/before')", [now])?;
        let active = fence_rechecks::legacy::read_effective_at(conn,now)?;
        assert!(active.iter().any(|row|row.kind=="provider" && row.provider=="migrated-reach"));
        assert!(!active.iter().any(|row|row.kind=="route" && row.provider=="migrated-reach"));
        let frozen = crate::route_snapshot::legacy_read_snapshot(conn,now as f64,now).unwrap();
        assert_eq!(frozen.by_route[&striatum_core::RouteId::from_parts("migrated-reach".to_owned(), "before".to_owned(), None)].cooldown_until,None);
        Ok(())
    }).unwrap();
    drop(old);
    let store = crate::SqliteRouteStateStore::open_at_version_for_test(&descriptor, 96).unwrap();
    store.with_reader_for_test(|conn| {
        let sources: (bool,bool,bool) = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM block WHERE kind='provider' AND provider='migrated-reach' AND source_present=1),
             EXISTS(SELECT 1 FROM block WHERE kind='route' AND origin_key=json_array('migrated-reach/before') AND source_present=1),
             EXISTS(SELECT 1 FROM block WHERE kind='route' AND origin_key=json_array('migrated-reach/before') AND cleared_at IS NOT NULL)", [],
            |row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?;
        assert_eq!(sources,(true,false,true));
        Ok(())
    }).unwrap();
    let snapshot = store.build_snapshot(now as f64).unwrap();
    assert!(
        striatum_core::route_state_store::route_cooled(
            None,
            &snapshot,
            striatum_core::RouteId::from_parts("migrated-reach", "before", None),
            now as f64
        ),
        "migration must not make a route usable beneath the still-active provider wall"
    );
    store
        .account_transaction(|tx| {
            tx.heal_serving_fences(
                "migrated-reach",
                "account",
                "credential",
                "before",
                None,
                now + 1,
                now + 2,
            )
        })
        .unwrap();
    let healed = store.build_snapshot((now + 2) as f64).unwrap();
    assert!(!striatum_core::route_state_store::route_cooled(
        None,
        &healed,
        striatum_core::RouteId::from_parts("migrated-reach", "before", None),
        (now + 2) as f64
    ));
}
