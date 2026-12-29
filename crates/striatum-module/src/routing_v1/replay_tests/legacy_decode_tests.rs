use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cortexkit_test_support::ScratchDir;
use striatum_core::model_router::{ModelRouteStateSnapshot, SelectedModelRoute};
use striatum_core::{ModelFact, RouteId, RouteSet, RouteStateStore, RouteStateUpdate};
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

use super::super::panels_tests::in_memory_fact;
use super::NOW;
use crate::config_overrides::LiveConfig;
use crate::select::{price_selection_inputs_for_sweep, SelectionPolicySources};
use crate::work_model_pin;

pub(super) const KEY: &str = "p/team/small";
pub(super) const COOLDOWN: f64 = (NOW + 4_000) as f64;
pub(super) const QUOTA: f64 = (NOW + 5_000) as f64;

pub(super) fn open_store(path: &Path) -> SqliteRouteStateStore {
    let descriptor = dev_descriptor(crate::DEFAULT_MODULE_ID, path.to_string_lossy());
    SqliteRouteStateStore::open(&descriptor).unwrap()
}

pub(super) fn after_restart(
    seed: impl FnOnce(&SqliteRouteStateStore),
    check: impl FnMut(&crate::SharedStore, ModelRouteStateSnapshot),
) {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let scratch = ScratchDir::new("legacy-decode");
    let path = scratch.path().join("store.db");
    seed(&open_store(&path));
    check_restarted(&path, check);
}

pub(super) fn check_restarted(
    path: &Path,
    check: impl FnMut(&crate::SharedStore, ModelRouteStateSnapshot),
) {
    check_restarted_store(path, open_store(path), check);
}

fn after_legacy_restart(
    seed: impl FnOnce(&SqliteRouteStateStore),
    check: impl FnMut(&crate::SharedStore, ModelRouteStateSnapshot),
) {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let scratch = ScratchDir::new("legacy-decode-v116");
    let path = scratch.path().join("store.db");
    let descriptor = dev_descriptor(crate::DEFAULT_MODULE_ID, path.to_string_lossy());
    let open = || SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
    {
        let store = open();
        // Replay the old route rows with today's reader. Supply its SQL
        // prerequisites without running the upgrade that changes those rows.
        store
            .add_fixture_index_for_test(119, "account_continue_billing_by_run")
            .unwrap();
        store
            .with_writer_for_test(|conn| {
                conn.execute_batch(include_str!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../striatum-store/migrations/120_run_only_billing_refusal.sql"
                )))
            })
            .unwrap();
        seed(&store);
    }
    check_restarted_store(&path, open(), check);
}

fn check_restarted_store(
    path: &Path,
    store: SqliteRouteStateStore,
    mut check: impl FnMut(&crate::SharedStore, ModelRouteStateSnapshot),
) {
    let store = Arc::new(store);
    // A separate read-only connection detects writes by either reader, even if
    // the reader later restores the original values in a second transaction.
    let observer =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let data_version = || {
        observer
            .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let before = data_version();
    crate::account_state::initialize_at(&store, NOW).unwrap();
    let published = crate::account_state::published(&store, NOW).unwrap();
    assert!(
        published.block_state().is_some(),
        "must not fall back to SQL"
    );
    let published = published.route_state_snapshot(NOW as f64).unwrap();
    let sql = store.build_snapshot_at_for_test(NOW as f64, NOW).unwrap();
    assert_eq!(published, sql);
    for snapshot in [published, sql] {
        check(&store, snapshot);
        assert_eq!(
            data_version(),
            before,
            "loading and selection must not write"
        );
    }
}

fn store_wall(store: &SqliteRouteStateStore, route_key: &str, capacity_key: &str) {
    store
        .update_route_state(
            route_key,
            capacity_key,
            &RouteStateUpdate {
                cooldown_until: Some(COOLDOWN),
                quota_exhausted_until: Some(QUOTA),
                quota_pressure: Some(0.75),
                observed_at_ms: Some(NOW),
                ..Default::default()
            },
        )
        .unwrap();
}

pub(super) fn store_legacy_wall(store: &SqliteRouteStateStore, model_column: &'static str) {
    store_wall(store, KEY, "p");
    // Existing stores can have guessed identity columns. The state should use
    // them as evidence only when the stored route key corroborates them.
    let rows = store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_route_state SET model_id=?1, variant='spurious' WHERE route_key=?2 AND spelling_only=1",
                rusqlite::params![model_column, KEY],
            )
        })
        .unwrap();
    assert_eq!(rows, 1);
}

fn store_legacy_wall_v116(store: &SqliteRouteStateStore, model: &str) {
    store.with_writer_for_test(|conn| {
        conn.execute("INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,variant,quota_pressure,updated_at)
            VALUES (?1,'p','p',?2,'spurious',0.75,?3)", rusqlite::params![KEY,model,NOW])?;
        conn.execute("INSERT INTO block(kind,origin_key,provider,model,evidence,evidence_at,quota,deadline,next_recheck_at,cooldown_until,quota_exhausted_until)
            VALUES ('route',json_array(?1),'p',?2,'fixture',?3,0,?5,?5,?4,?5)", rusqlite::params![KEY,model,NOW,COOLDOWN,QUOTA])?;
        Ok(())
    }).unwrap();
}

pub(super) fn price(
    store: &crate::SharedStore,
    snapshot: &mut ModelRouteStateSnapshot,
    facts: &mut Vec<ModelFact>,
    catalog_targets: BTreeMap<String, String>,
) {
    let config = Arc::new(LiveConfig::default());
    let sources = SelectionPolicySources {
        live_config: &config,
        operator_config: &config,
        operator_config_path: std::path::Path::new(""),
        catalog_targets: &catalog_targets,
    };
    price_selection_inputs_for_sweep(
        facts,
        snapshot,
        String::new(),
        &sources,
        &store.get_selection_catalog().unwrap(),
        store,
        &Default::default(),
        false,
        false,
        false,
        None,
    )
    .unwrap();
}

pub(super) fn selection_input(
    facts: &[ModelFact],
    snapshot: &ModelRouteStateSnapshot,
) -> striatum_core::SelectModelRouteInput<'static> {
    let mut available_models = RouteSet::default();
    for fact in facts {
        available_models.insert_row(fact.route_id());
    }
    striatum_core::SelectModelRouteInput {
        target_agent: "fixture-worker".into(),
        target_is_head: false,
        requirements: striatum_core::ModelRequirements { iq: 0.0, eq: 0.0 },
        available_models,
        facts: facts.to_vec(),
        runtime_snapshot: Some(snapshot.clone()),
        exclude_route_keys: vec![],
        operator_exclude_keys: vec![],
        computed_operator_exclusions: vec![],
        required_capabilities: None,
        is_subscription_route: None,
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: Default::default(),
        providers_without_cache_write_reports: Default::default(),
    }
}

pub(super) fn pin(
    name: &str,
    facts: &[ModelFact],
    snapshot: &ModelRouteStateSnapshot,
) -> Result<SelectedModelRoute, work_model_pin::Refusal> {
    work_model_pin::select(
        name,
        selection_input(facts, snapshot),
        &Default::default(),
        None,
        None,
        &BTreeMap::new(),
    )
}

pub(super) fn assert_open(
    name: &str,
    route: RouteId<&str>,
    facts: &[ModelFact],
    snapshot: &ModelRouteStateSnapshot,
) {
    let selected = pin(name, facts, snapshot)
        .unwrap_or_else(|refused| panic!("{name} should be open: {}", refused.message));
    assert_eq!(selected.route_id, route.to_owned_id());
}

pub(super) fn assert_cooled(name: &str, facts: &[ModelFact], snapshot: &ModelRouteStateSnapshot) {
    let refused = pin(name, facts, snapshot).expect_err("pin should hit the stored cooldown");
    assert_eq!(
        refused.code, "cooldown_active",
        "{name}: {}",
        refused.message
    );
}

#[test]
fn valid_pair_blocks_only_its_capacity_after_pricing_and_pin_narrowing() {
    let effort = RouteId::from_parts("p", "team", Some("small"));
    let nested = RouteId::from_parts("p", "team/small", None);
    after_restart(
        |store| store_wall(store, KEY, "p/team"),
        |store, snapshot| {
            for catalog_effort in [Some("small"), None] {
                let mut facts = vec![
                    in_memory_fact("p", "team", catalog_effort),
                    in_memory_fact("p", "team/small", None),
                ];
                if catalog_effort.is_some() {
                    facts.push(in_memory_fact("p", "team", Some("large")));
                }
                let mut snapshot = snapshot.clone();
                price(store, &mut snapshot, &mut facts, BTreeMap::new());
                let state = snapshot.route_state(effort).expect("state of named effort");
                assert_eq!(state.cooldown_until, Some(COOLDOWN));
                assert_eq!(state.quota_exhausted_until, Some(QUOTA));
                let capacity = snapshot.capacity_state(*effort.capacity()).unwrap();
                assert_eq!(capacity.cooldown_until, Some(COOLDOWN));
                assert_eq!(capacity.quota_exhausted_until, Some(QUOTA));
                assert_eq!(capacity.quota_pressure, Some(0.75));
                assert!(snapshot.capacity_state(*nested.capacity()).is_none());

                assert_cooled("p/team:small", &facts, &snapshot);
                assert_cooled("p/team:large", &facts, &snapshot);
                assert_open("p/team/small", nested, &facts, &snapshot);
                assert_open(
                    "p/team/small:fast",
                    RouteId::from_parts("p", "team/small", Some("fast")),
                    &facts,
                    &snapshot,
                );
            }
        },
    );
}

#[test]
fn cooldown_of_selected_effort_survives_without_any_render_matching_fact() {
    let base = in_memory_fact("p", "team", None);
    let effort = RouteId::from_parts("p", "team", Some("small"));
    after_restart(
        |store| {
            let selected = pin(
                "p/team:small",
                std::slice::from_ref(&base),
                &Default::default(),
            )
            .unwrap_or_else(|refused| panic!("initial pin failed: {}", refused.message));
            assert_eq!(selected.route_id, effort.to_owned_id());
            assert!(store
                .get_selection_catalog()
                .unwrap()
                .facts
                .iter()
                .all(|fact| fact.route_id().legacy_route_key() != KEY));
            store_wall(
                store,
                &selected.route_id.legacy_route_key(),
                &selected.route_id.capacity().legacy_capacity_key(),
            );
        },
        |store, mut snapshot| {
            let mut facts = vec![base.clone()];
            price(store, &mut snapshot, &mut facts, BTreeMap::new());
            assert!(facts
                .iter()
                .all(|fact| fact.route_id().legacy_route_key() != KEY));
            assert_eq!(
                snapshot.route_state(effort).unwrap().cooldown_until,
                Some(COOLDOWN)
            );
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_cooled("p/team:large", &facts, &snapshot);
        },
    );
}

#[test]
fn legacy_corroborated_columns_win_before_pin_narrowing() {
    let effort = RouteId::from_parts("p", "team", Some("small"));
    let nested = RouteId::from_parts("p", "team/small", None);
    after_legacy_restart(
        |store| store_legacy_wall_v116(store, "team/small"),
        |store, mut snapshot| {
            let mut facts = vec![
                in_memory_fact("p", "team", Some("small")),
                in_memory_fact("p", "team/small", None),
            ];
            price(store, &mut snapshot, &mut facts, BTreeMap::new());
            let state = snapshot.route_state(nested).unwrap();
            assert_eq!(state.cooldown_until, Some(COOLDOWN));
            assert_eq!(state.quota_exhausted_until, Some(QUOTA));
            assert_cooled("p/team/small", &facts, &snapshot);
            assert_open("p/team:small", effort, &facts, &snapshot);
        },
    );
}

#[test]
fn legacy_speed_twin_is_bound_before_pricing_drops_it() {
    use striatum_core::model_facts::{SpeedTwin, SpeedTwinMode};

    after_legacy_restart(
        |store| store_legacy_wall_v116(store, "team/small"),
        |store, mut snapshot| {
            let effort = in_memory_fact("p", "team", Some("small"));
            let mut twin = in_memory_fact("p", "team/small", None);
            twin.mode_of = Some(SpeedTwin {
                mode: SpeedTwinMode::Fast,
                model_id: "team".into(),
            });
            let mut facts = vec![effort.clone(), twin.clone()];
            price(store, &mut snapshot, &mut facts, BTreeMap::new());
            assert_eq!(facts.len(), 1);
            assert_eq!(facts[0].route_id(), effort.route_id());
            assert!(snapshot.unresolved_routes.is_empty());
            assert_eq!(
                snapshot
                    .route_state(twin.route_id())
                    .unwrap()
                    .cooldown_until,
                Some(COOLDOWN)
            );
            assert_open("p/team:small", effort.route_id(), &facts, &snapshot);
        },
    );
}

#[test]
fn legacy_unique_borrowed_row_is_bound_to_the_serving_provider() {
    after_legacy_restart(
        |store| store_legacy_wall_v116(store, "different"),
        |store, mut snapshot| {
            let catalog = in_memory_fact("fixture-catalog", "team/small", None);
            let mut facts = vec![catalog.clone()];
            price(
                store,
                &mut snapshot,
                &mut facts,
                BTreeMap::from([("p".into(), "fixture-catalog".into())]),
            );
            assert_eq!(facts.len(), 2);
            assert!(snapshot.unresolved_routes.is_empty());
            assert_cooled("p/team/small", &facts, &snapshot);
            assert_open(
                "fixture-catalog/team/small",
                catalog.route_id(),
                &facts,
                &snapshot,
            );
        },
    );
}

#[test]
fn legacy_single_matching_fact_does_not_override_contradictory_columns() {
    after_restart(
        |store| store_legacy_wall(store, "team"),
        |store, mut snapshot| {
            let mut facts = vec![in_memory_fact("p", "team/small", None)];
            price(store, &mut snapshot, &mut facts, BTreeMap::new());
            assert!(snapshot.by_route.is_empty());
            let unresolved = &snapshot.unresolved_routes[KEY];
            assert_eq!(unresolved.state.cooldown_until, Some(COOLDOWN));
            assert_eq!(unresolved.state.quota_exhausted_until, Some(QUOTA));
            assert_cooled("p/team/small", &facts, &snapshot);
        },
    );
}

#[test]
fn legacy_provider_only_capacity_keeps_raw_quota_signal_bytes_after_restart() {
    use striatum_core::quota::{ProviderUsage, PurchasedCredit};

    after_legacy_restart(
        |store| {
            store.with_writer_for_test(|conn| {
                conn.execute("INSERT INTO provider_cooldown_state(provider_key,quota_pressure,updated_at) VALUES ('p',0.25,?1)", [NOW])?;
                conn.execute("INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,quota_pressure,updated_at) VALUES ('p/m','p/m','p','m',0.6,?1)", [NOW])?;
                Ok(())
            }).unwrap();
            store_legacy_wall_v116(store, "team/small");
        },
        |store, mut snapshot| {
            let provider = store.get_provider_cooldown("p").unwrap().unwrap();
            let published = crate::account_state::published(store, NOW).unwrap();
            assert_eq!(
                published
                    .block_state()
                    .unwrap()
                    .provider_cooldown("p")
                    .unwrap(),
                Some(provider.clone())
            );
            assert_eq!(provider.quota_pressure, Some(0.25));
            assert_eq!(provider.cooldown_until, None);
            assert_eq!(provider.quota_exhausted_until, None);

            let mut facts = vec![
                in_memory_fact("p", "m", None),
                in_memory_fact("p", "team", None),
                in_memory_fact("p", "team/small", None),
            ];
            let literal = &snapshot.legacy_capacities["p"];
            assert_eq!(literal.cooldown_until, Some(COOLDOWN));
            assert_eq!(literal.quota_exhausted_until, Some(QUOTA));
            assert_eq!(literal.quota_pressure, Some(0.75));
            assert_eq!(snapshot.by_capacity.len(), 1);

            let reading = |api_provider: &str| -> ProviderUsage {
                serde_json::from_value(serde_json::json!({
                    "provider":"fixture-quota", "apiProvider":api_provider,
                    "usage":{"primary":{"usedPercent":25.0}}
                }))
                .unwrap()
            };
            let audit = |snapshot: &ModelRouteStateSnapshot, windows: &[ProviderUsage]| {
                crate::select::quota_signal_json(
                    snapshot,
                    &crate::select::QuotaSignalView {
                        windows,
                        available: true,
                        refreshed_at_ms: NOW as u64,
                        retained_degraded_count: 0,
                        last_error: None,
                        restored_from_ms: None,
                        stale_age_ms: None,
                    },
                )
            };
            // A healthy reading for another provider exposes the stored
            // signals without replacing either of the two pressures.
            assert_eq!(
                audit(&snapshot, &[reading("other-provider")]),
                concat!(
                    r#"{"available":true,"healthyProviderCount":1,"refreshedAtMs":1800000000000,"retainedDegradedCount":0,"signals":["#,
                    r#"{"capacityKey":"p","exhaustedUntil":1800000005000.0,"pressure":0.75,"windowModel":null},"#,
                    r#"{"capacityKey":"p/m","exhaustedUntil":null,"pressure":0.6,"windowModel":null}],"state":"present"}"#,
                )
            );
            let windows = [reading("p")];
            crate::select::merge_live_quota_overlay(
                &mut snapshot,
                &windows,
                &facts[..1],
                &LiveConfig::default(),
                |_, _| PurchasedCredit::Ignore,
            );
            assert_eq!(
                audit(&snapshot, &windows),
                concat!(
                    r#"{"available":true,"healthyProviderCount":1,"refreshedAtMs":1800000000000,"retainedDegradedCount":0,"signals":["#,
                    r#"{"capacityKey":"p","exhaustedUntil":1800000005000.0,"pressure":0.75,"windowModel":null},"#,
                    r#"{"capacityKey":"p/m","exhaustedUntil":null,"pressure":0.0,"windowModel":"utilization_fallback"}],"state":"present"}"#,
                )
            );
            price(store, &mut snapshot, &mut facts, BTreeMap::new());
            assert_cooled("p/team/small", &facts, &snapshot);
            for (name, model, effort) in [
                ("p/m", "m", None),
                ("p/team:small", "team", Some("small")),
                ("p/team/small:fast", "team/small", Some("fast")),
            ] {
                let route = RouteId::from_parts("p", model, effort);
                assert_open(name, route, &facts, &snapshot);
            }
        },
    );
}
