use std::sync::Arc;

use cortexkit_test_support::ScratchDir;
use serde_json::{json, Value};
use striatum_core::model_router::{
    admit_routes, earliest_admissible_recovery, AdmissionResult, RouteRuntimeState,
};
use striatum_core::{
    DecisionInput, DecisionOutcomeUpdate, FactSource, ModelFact, ModelRouteStateSnapshot, RouteId,
    RouteOutcome, RouteStateStore, FAILURE_BACKOFF_INITIAL_MS,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};

use super::super::panels_tests::in_memory_fact;
use super::legacy_decode::{
    after_restart, assert_cooled, assert_open, check_restarted, open_store, pin, price,
    selection_input, store_legacy_wall, COOLDOWN, KEY, QUOTA,
};
use super::NOW;
use crate::config_overrides::LiveConfig;
use crate::select_policy::{prepare_candidates, CandidateSource};

fn admit(facts: &[ModelFact], snapshot: &ModelRouteStateSnapshot) -> AdmissionResult {
    let input = selection_input(facts, snapshot);
    admit_routes(
        facts,
        Some(snapshot),
        striatum_core::provider_model_spec::ExclusionPolicy::caller_only(&[]),
        None,
        &input.available_models,
        &input.requirements,
        &Default::default(),
    )
}

fn assert_unresolved_only(snapshot: &ModelRouteStateSnapshot) {
    assert!(snapshot.legacy_routes.is_empty());
    assert!(snapshot.by_route.is_empty());
    assert!(snapshot.by_capacity.is_empty());
    assert_eq!(snapshot.unresolved_routes.len(), 1);
    let state = &snapshot.unresolved_routes[KEY].state;
    assert_eq!(state.cooldown_until, Some(COOLDOWN));
    assert_eq!(state.quota_exhausted_until, Some(QUOTA));
}

#[test]
fn one_contradictory_rendering_leaves_its_sibling_open_and_expires() {
    after_restart(
        |store| store_legacy_wall(store, "team"),
        |store, mut snapshot| {
            let nested = in_memory_fact("p", "team/small", None);
            let sibling = in_memory_fact("p", "team/small", Some("large"));
            let mut facts = vec![nested.clone(), sibling.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_unresolved_only(&snapshot);
            assert_open("p/team/small:large", sibling.route_id(), &facts, &snapshot);

            snapshot.now = QUOTA;
            assert_open("p/team/small", nested.route_id(), &facts, &snapshot);
            assert_open("p/team/small:large", sibling.route_id(), &facts, &snapshot);
        },
    );
}

#[test]
fn one_unresolved_record_blocks_both_renderings_even_under_pin_narrowing() {
    after_restart(
        |store| store_legacy_wall(store, "other"),
        |store, mut snapshot| {
            let effort = in_memory_fact("p", "team", Some("small"));
            let nested = in_memory_fact("p", "team/small", None);
            let sibling = in_memory_fact("p", "team", Some("large"));
            let mut facts = vec![effort.clone(), nested.clone(), sibling.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_unresolved_only(&snapshot);
            let admission = admit(&facts, &snapshot);
            assert_eq!(admission.admitted.len(), 1);
            assert_eq!(
                admission.admitted[0].route.id().as_view(),
                sibling.route_id()
            );
            assert_eq!(admission.rejected.len(), 2);
            for (name, fact) in [("p/team:small", &effort), ("p/team/small", &nested)] {
                assert!(admission.rejected.iter().any(|rejected| {
                    rejected.route_id.as_view() == fact.route_id()
                        && rejected.reason == "cooldown_active"
                }));
                assert_cooled(name, &facts, &snapshot);
            }
            assert_open("p/team:large", sibling.route_id(), &facts, &snapshot);

            snapshot.now = QUOTA;
            for (name, fact) in [
                ("p/team:small", &effort),
                ("p/team/small", &nested),
                ("p/team:large", &sibling),
            ] {
                assert_open(name, fact.route_id(), &facts, &snapshot);
            }
        },
    );
}

#[test]
fn only_a_byte_equal_synthetic_pin_hits_an_unmatched_unresolved_record() {
    after_restart(
        |store| store_legacy_wall(store, "other"),
        |store, mut snapshot| {
            let base = in_memory_fact("p", "team", None);
            let mut facts = vec![base.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_unresolved_only(&snapshot);
            assert_eq!(admit(&facts, &snapshot).admitted.len(), 1);

            let small = RouteId::from_parts("p", "team", Some("small"));
            let large = RouteId::from_parts("p", "team", Some("large"));
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_open("p/team:large", large, &facts, &snapshot);

            snapshot.now = QUOTA;
            assert_open("p/team:small", small, &facts, &snapshot);
            assert_open("p/team:large", large, &facts, &snapshot);
            assert_open("p/team", base.route_id(), &facts, &snapshot);
        },
    );
}

#[test]
fn recovery_simulates_unresolved_deadlines_without_changing_the_published_record() {
    after_restart(
        |store| store_legacy_wall(store, "other"),
        |store, mut snapshot| {
            let original = snapshot.unresolved_routes[KEY].clone();
            let effort = in_memory_fact("p", "team", Some("small"));
            let nested = in_memory_fact("p", "team/small", None);
            let mut facts = vec![effort.clone(), nested.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_cooled("p/team:small", &facts, &snapshot);

            let input = selection_input(&facts, &snapshot);
            let (reset, recovered) = earliest_admissible_recovery(
                &input,
                &Default::default(),
                &[],
                &Default::default(),
                &Default::default(),
                false,
            );
            assert_eq!(reset, Some(QUOTA));
            assert_eq!(recovered, Some(effort.route_id().to_owned_id()));
            assert_eq!(
                input.runtime_snapshot.unwrap().unresolved_routes[KEY],
                original
            );

            let reread = crate::account_state::published(store, NOW)
                .unwrap()
                .block_state()
                .unwrap()
                .route_state_snapshot(NOW as f64, NOW)
                .unwrap();
            assert_eq!(reread.unresolved_routes[KEY], original);

            snapshot.by_route.insert(
                effort.route_id().to_owned_id(),
                RouteRuntimeState {
                    statically_routable: Some(true),
                    cooldown_until: Some(COOLDOWN),
                    ..Default::default()
                },
            );
            snapshot.by_route.insert(
                nested.route_id().to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(COOLDOWN),
                    ..Default::default()
                },
            );
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_cooled("p/team/small", &facts, &snapshot);
            assert_eq!(snapshot.unresolved_routes[KEY], original);
            let both_typed = selection_input(&facts, &snapshot);
            let (reset, _) = earliest_admissible_recovery(
                &both_typed,
                &Default::default(),
                &[],
                &Default::default(),
                &Default::default(),
                false,
            );
            assert_eq!(reset, Some(QUOTA));
            assert_eq!(both_typed.runtime_snapshot.unwrap(), snapshot);
            snapshot.now = QUOTA;
            assert_open("p/team:small", effort.route_id(), &facts, &snapshot);
            assert_open("p/team/small", nested.route_id(), &facts, &snapshot);
        },
    );
}

const FAILURE: &str = "fixture terminal session failure";
const BACKOFF: f64 = (NOW - 1 + FAILURE_BACKOFF_INITIAL_MS) as f64;

fn decision(store: &impl RouteStateStore, model: &str) -> String {
    store
        .record_decision(&DecisionInput {
            target_agent: "fixture-worker".into(),
            selected_route_key: Some(KEY.into()),
            selected_provider_id: Some("p".into()),
            selected_model_id: Some(model.into()),
            selected_variant: Some("different-sent-effort".into()),
            requirements_json: "{}".into(),
            score_json: "{}".into(),
            rejected_json: "[]".into(),
            ..Default::default()
        })
        .unwrap()
}

fn terminal_failures(store: &impl RouteStateStore, model: &str) {
    for observed_at_ms in (NOW - 3)..NOW {
        store
            .set_decision_outcome(
                &decision(store, model),
                &DecisionOutcomeUpdate {
                    outcome: RouteOutcome::SessionError,
                    last_error: Some(FAILURE.into()),
                    observed_at_ms,
                    provider_outcome: None,
                    failure_backoff: Default::default(),
                },
            )
            .unwrap();
    }
}

#[test]
fn prepare_candidates_overlays_only_the_typed_route_and_preserves_exact_walls() {
    after_restart(
        |store| {
            terminal_failures(store, "other");
            store_legacy_wall(store, "team");
        },
        |store, mut snapshot| {
            let mut facts = vec![
                in_memory_fact("p", "team/small", None),
                in_memory_fact("p", "team", Some("small")),
                in_memory_fact("p", "team/small", Some("large")),
                in_memory_fact("p", "team", Some("large")),
                in_memory_fact("p", "unrelated", None),
            ];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_unresolved_only(&snapshot);
            let fact = &facts[0];
            let sibling = &facts[1];
            assert_ne!(fact.route_id(), sibling.route_id());
            assert_eq!(fact.route_id().legacy_route_key(), KEY);
            assert_eq!(sibling.route_id().legacy_route_key(), KEY);
            let original = snapshot.unresolved_routes[KEY].clone();
            assert_eq!(original.state.failure_backoff_until, Some(BACKOFF));
            assert!(original.state.failure_backoff_reason.is_some());
            assert_eq!(original.state.statically_routable, None);

            prepare_candidates(
                std::slice::from_ref(fact),
                &mut snapshot,
                Default::default(),
                Default::default(),
                CandidateSource::Vault {
                    credentials: &Default::default(),
                    fences: &[],
                    stale: &[],
                    defer_pool_pin: false,
                    keyless_routes: None,
                },
                false,
                None,
                false,
                None,
                None,
                &LiveConfig::default(),
                &Default::default(),
                None,
            );
            // Remove the separate credential refusal so admission checks the
            // cooldown and backoff. After expiry it exposes the merged state.
            snapshot
                .capacity_state_mut(*fact.route_id().capacity())
                .unwrap()
                .credential_refusal
                .take()
                .expect("empty vault must refuse the credential");
            assert_cooled("p/team/small", &facts, &snapshot);
            assert_cooled("p/team:small", &facts, &snapshot);
            for (name, other) in [
                ("p/team/small:large", &facts[2]),
                ("p/team:large", &facts[3]),
                ("p/unrelated", &facts[4]),
            ] {
                assert_open(name, other.route_id(), &facts, &snapshot);
                assert!(snapshot.route_state(other.route_id()).is_none());
            }
            let input = selection_input(std::slice::from_ref(fact), &snapshot);
            let (reset, recovered) = earliest_admissible_recovery(
                &input,
                &Default::default(),
                &[],
                &Default::default(),
                &Default::default(),
                false,
            );
            assert_eq!(reset, Some(BACKOFF));
            assert_eq!(recovered, Some(fact.route_id().to_owned_id()));
            assert_eq!(input.runtime_snapshot.as_ref().unwrap(), &snapshot);
            assert_cooled("p/team/small", &facts, &snapshot);
            snapshot.now = QUOTA;
            assert_pin_refusal("p/team/small", &facts, &snapshot, "backoff_active");
            assert_pin_refusal("p/team:small", &facts, &snapshot, "backoff_active");
            snapshot.now = BACKOFF;
            let admission = admit(std::slice::from_ref(fact), &snapshot);
            assert_eq!(admission.admitted.len(), 1, "{:?}", admission.rejected);
            let merged = &admission.admitted[0].runtime;
            assert_eq!(merged.statically_routable, Some(false));
            assert_eq!(merged.cooldown_until, Some(COOLDOWN));
            assert_eq!(merged.quota_exhausted_until, Some(QUOTA));
            assert_eq!(merged.failure_backoff_until, Some(BACKOFF));
            assert_eq!(
                merged.failure_backoff_reason,
                original.state.failure_backoff_reason
            );

            let sibling_admission = admit(std::slice::from_ref(sibling), &snapshot);
            assert_eq!(sibling_admission.admitted.len(), 1);
            assert_eq!(
                sibling_admission.admitted[0].runtime.statically_routable,
                None
            );
            assert_eq!(snapshot.unresolved_routes[KEY], original);
            assert_eq!(
                snapshot.route_state(sibling.route_id()),
                Some(&original.state)
            );
            assert_eq!(snapshot.by_route.len(), 1);
            assert_eq!(
                snapshot.route_state(fact.route_id()),
                Some(&RouteRuntimeState {
                    statically_routable: Some(false),
                    ..Default::default()
                })
            );
        },
    );
}

#[test]
fn keyless_account_overlay_keeps_the_shared_spelling_quota() {
    after_restart(
        |store| store_legacy_wall(store, "other"),
        |store, mut snapshot| {
            let mut facts = vec![
                in_memory_fact("p", "team", Some("small")),
                in_memory_fact("p", "team/small", None),
            ];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_unresolved_only(&snapshot);
            let original = snapshot.unresolved_routes[KEY].clone();
            let typed_until = COOLDOWN + 250.0;
            let capacity_until = COOLDOWN + 500.0;
            snapshot.by_route.insert(
                facts[1].route_id().to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(typed_until),
                    ..Default::default()
                },
            );
            snapshot.by_capacity.insert(
                facts[0].route_id().capacity().to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(capacity_until),
                    ..Default::default()
                },
            );
            let keyless = [facts[0].route_id().to_owned_id()].into_iter().collect();
            super::super::select::keyless::clear_account_state(&keyless, &mut facts, &mut snapshot);

            // After the spelling-only cooldown, each route still observes its
            // own cooldown, then the quota deadline they share by spelling.
            snapshot.now = COOLDOWN;
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_cooled("p/team/small", &facts, &snapshot);
            snapshot.now = typed_until;
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_pin_refusal("p/team/small", &facts, &snapshot, "quota_exhausted");
            snapshot.now = capacity_until;
            assert_pin_refusal("p/team:small", &facts, &snapshot, "quota_exhausted");
            assert_eq!(snapshot.unresolved_routes[KEY], original);

            snapshot.now = QUOTA;
            assert_open("p/team:small", facts[0].route_id(), &facts, &snapshot);
            assert_open("p/team/small", facts[1].route_id(), &facts, &snapshot);
        },
    );
}

fn assert_pin_refusal(
    name: &str,
    facts: &[ModelFact],
    snapshot: &ModelRouteStateSnapshot,
    code: &str,
) {
    let refused = pin(name, facts, snapshot).expect_err("pin should hit the persisted wall");
    assert_eq!(refused.code, code, "{name}: {}", refused.message);
}

fn save_catalog_fact(store: &impl RouteStateStore, fact: &ModelFact) {
    // The in-memory fixture names its family after the model. Reopening the
    // store validates persisted family names, which this test does not need.
    let mut saved = fact.clone();
    saved.family = None;
    store.upsert_fact(&saved, FactSource::Override).unwrap();
}

#[test]
fn retry_after_outcome_reads_back_under_the_corroborated_decision_or_saved_fact() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let effort = in_memory_fact("p", "team", Some("small"));
    let nested = in_memory_fact("p", "team/small", None);

    for (saved, recorded_model, blocked_fact, blocked_pin, open_fact, open_pin, expected_columns) in [
        (
            &nested,
            "team",
            &effort,
            "p/team:small",
            &nested,
            "p/team/small",
            ("p/team", "team", Some("small")),
        ),
        (
            &effort,
            "team/small",
            &nested,
            "p/team/small",
            &effort,
            "p/team:small",
            ("p/team/small", "team/small", None),
        ),
        (
            &effort,
            "team",
            &effort,
            "p/team:small",
            &nested,
            "p/team/small",
            ("p/team", "team", Some("small")),
        ),
        (
            &effort,
            "other",
            &effort,
            "p/team:small",
            &nested,
            "p/team/small",
            ("p/other", "other", None),
        ),
    ] {
        let scratch = ScratchDir::new("outcome-retry-after");
        let path = scratch.path().join("store.db");
        {
            let store = open_store(&path);
            save_catalog_fact(&store, saved);
            store
                .set_decision_outcome(
                    &decision(&store, recorded_model),
                    &DecisionOutcomeUpdate {
                        outcome: RouteOutcome::QuotaExhausted {
                            retry_after_secs: 30,
                        },
                        observed_at_ms: NOW,
                        provider_outcome: None,
                        last_error: None,
                        failure_backoff: Default::default(),
                    },
                )
                .unwrap();
        }

        check_restarted(&path, |store, mut snapshot| {
            let spelling_only = recorded_model == "other";
            let (capacity, provider, model, variant): (String, String, String, Option<String>) =
                store.with_reader_for_test(|conn| {
                    conn.query_row(
                        "SELECT capacity_key,provider_id,model_id,variant FROM model_route_state
                         WHERE identity_key=CASE WHEN ?4 THEN json_array(?1) ELSE json_array('p',?2,?3) END",
                        rusqlite::params![KEY, expected_columns.1, expected_columns.2, spelling_only],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                }).unwrap();
            assert_eq!(provider, "p");
            assert_eq!(
                (capacity.as_str(), model.as_str(), variant.as_deref()),
                expected_columns
            );

            let mut facts = vec![effort.clone(), nested.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            let blocked = blocked_fact.route_id();
            let other = open_fact.route_id();
            assert!(snapshot.legacy_routes.is_empty());
            let deadline = Some((NOW + 30_000) as f64);
            if spelling_only {
                assert_eq!(
                    snapshot.unresolved_routes[KEY].state.quota_exhausted_until,
                    deadline
                );
                for (route, pin) in [(blocked, blocked_pin), (other, open_pin)] {
                    assert!(snapshot
                        .capacity_state(*route.capacity())
                        .and_then(|state| state.quota_exhausted_until)
                        .is_none());
                    assert_pin_refusal(pin, &facts, &snapshot, "quota_exhausted");
                }
                let sibling = RouteId::from_parts("p", "team", Some("large"));
                facts.push(in_memory_fact("p", "team", Some("large")));
                assert_open("p/team:large", sibling, &facts, &snapshot);
                return;
            }
            assert!(snapshot.unresolved_routes.is_empty());
            assert_eq!(
                snapshot.route_state(blocked).unwrap().quota_exhausted_until,
                deadline
            );
            assert_eq!(
                snapshot
                    .capacity_state(*blocked.capacity())
                    .unwrap()
                    .quota_exhausted_until,
                deadline
            );
            assert!(snapshot
                .route_state(other)
                .and_then(|state| state.quota_exhausted_until)
                .is_none());
            assert!(snapshot
                .capacity_state(*other.capacity())
                .and_then(|state| state.quota_exhausted_until)
                .is_none());
            assert_pin_refusal(blocked_pin, &facts, &snapshot, "quota_exhausted");
            assert_open(open_pin, other, &facts, &snapshot);
        });
    }
}

#[test]
fn terminal_outcomes_leave_the_same_capacity_sibling_open_after_restart() {
    let effort = in_memory_fact("p", "team", Some("small"));
    let nested = in_memory_fact("p", "team/small", None);
    let sibling = in_memory_fact("p", "team", Some("large"));
    after_restart(
        |store| {
            save_catalog_fact(store, &nested);
            terminal_failures(store, "team");
        },
        |store, mut snapshot| {
            let mut facts = vec![effort.clone(), nested.clone(), sibling.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            let route = effort.route_id();
            let exact = snapshot.route_state(route).unwrap();
            assert_eq!(exact.failure_backoff_until, Some(BACKOFF));
            assert_eq!(exact.quota_exhausted_until, None);
            let capacity = snapshot.capacity_state(*route.capacity()).unwrap();
            assert_eq!(capacity.failure_backoff_until, None);
            assert_eq!(capacity.cooldown_until, None);
            assert_eq!(capacity.quota_exhausted_until, None);
            assert_pin_refusal("p/team:small", &facts, &snapshot, "backoff_active");
            assert_open("p/team/small", nested.route_id(), &facts, &snapshot);
            assert_open("p/team:large", sibling.route_id(), &facts, &snapshot);
        },
    );
}

#[test]
fn typed_failure_and_unresolved_quota_keep_separate_deadlines_after_restart() {
    let effort = in_memory_fact("p", "team", Some("small"));
    let nested = in_memory_fact("p", "team/small", None);
    after_restart(
        |store| {
            terminal_failures(store, "team");
            store_legacy_wall(store, "other");
        },
        |store, mut snapshot| {
            let mut facts = vec![effort.clone(), nested.clone()];
            price(store, &mut snapshot, &mut facts, Default::default());
            assert_eq!(
                snapshot.by_route[&effort.route_id().to_owned_id()].failure_backoff_until,
                Some(BACKOFF)
            );
            let shared = &snapshot.unresolved_routes[KEY].state;
            assert_eq!(shared.failure_backoff_until, None);
            assert_eq!(shared.quota_exhausted_until, Some(QUOTA));
            assert_cooled("p/team:small", &facts, &snapshot);
            assert_cooled("p/team/small", &facts, &snapshot);
            snapshot.now = QUOTA;
            assert_pin_refusal("p/team:small", &facts, &snapshot, "backoff_active");
            assert_open("p/team/small", nested.route_id(), &facts, &snapshot);
        },
    );
}

#[test]
fn failed_colliding_route_write_does_not_publish_partial_state() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let scratch = ScratchDir::new("route-identity-rollback");
    let path = scratch.path().join("store.db");
    let store = Arc::new(open_store(&path));
    crate::account_state::initialize_at(&store, NOW).unwrap();
    let write = |capacity, until| {
        store.update_route_state(
            KEY,
            capacity,
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some(until),
                observed_at_ms: Some(NOW),
                ..Default::default()
            },
        )
    };
    write("p/team", COOLDOWN).unwrap();
    write("p/team/small", QUOTA).unwrap();
    write("q/other", QUOTA + 1.0).unwrap();
    let read = || {
        let live = crate::account_state::published(&store, NOW)
            .unwrap()
            .route_state_snapshot(NOW as f64)
            .unwrap();
        assert_eq!(
            live,
            store.build_snapshot_at_for_test(NOW as f64, NOW).unwrap()
        );
        live
    };
    let before = read();
    store
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_fixture_wall BEFORE INSERT ON block
        WHEN NEW.kind='route' AND NEW.origin_key=json_array('p','team','small')
        BEGIN SELECT RAISE(ABORT,'fixture wall write rejected'); END;",
            )
        })
        .unwrap();
    assert!(write("p/team", QUOTA + 3.0)
        .unwrap_err()
        .text
        .contains("fixture wall write rejected"));
    assert_eq!(read(), before);
    drop(store);
    check_restarted(&path, |_, snapshot| assert_eq!(snapshot, before));
}

#[tokio::test]
async fn selection_claims_only_its_exact_failure_even_when_another_effort_is_due() {
    use super::super::account_classes_tests::{oauth_reading, setup, OWNER, RUNNER};
    use super::super::conformance_tests::reserved;

    let _clock = crate::InjectedClock::set(NOW as u64);
    let (harness, _) = setup("synthetic", false);
    oauth_reading(10.0);
    for route in ["synthetic/model", "synthetic/model/low"] {
        for observed_at_ms in
            NOW - FAILURE_BACKOFF_INITIAL_MS - 2..=NOW - FAILURE_BACKOFF_INITIAL_MS
        {
            let id = harness
                .store()
                .record_decision(&DecisionInput {
                    target_agent: "fixture-worker".into(),
                    selected_route_key: Some(route.into()),
                    selected_provider_id: Some("synthetic".into()),
                    selected_model_id: Some("model".into()),
                    selected_variant: Some("sent-effort".into()),
                    requirements_json: "{}".into(),
                    score_json: "{}".into(),
                    rejected_json: "[]".into(),
                    ..Default::default()
                })
                .unwrap();
            harness
                .store()
                .set_decision_outcome(
                    &id,
                    &DecisionOutcomeUpdate {
                        outcome: RouteOutcome::SessionError,
                        observed_at_ms,
                        provider_outcome: None,
                        last_error: Some(FAILURE.into()),
                        failure_backoff: Default::default(),
                    },
                )
                .unwrap();
        }
    }
    let claims = || {
        harness.store().with_reader_for_test(|conn| {
        conn.prepare("SELECT origin_key,claim_owner FROM block WHERE kind='failure' AND provider='synthetic' ORDER BY origin_key")?
            .query_map([],|row|Ok((row.get::<_,String>(0)?,row.get::<_,Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap()
    };
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, answer) = runner
        .call(
            "route.account_for",
            &json!({"provider":"synthetic","model":"model",
        "conversation_key":"fixture-unqualified", "admission_id":"fixture-unqualified"}),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert_eq!(claims().len(), 2);
    assert!(claims().iter().all(|(_, owner)| owner.is_none()));

    let caller = harness.bind(reserved(OWNER), None).await;
    let (kind, answer) = caller
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":30,"eq":0}}),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    let decision = answer["result"]["decision_id"].as_str().unwrap();
    assert_eq!(
        claims(),
        [
            (r#"["synthetic","model","low"]"#.into(), None),
            (
                r#"["synthetic","model",null]"#.into(),
                Some(decision.into())
            ),
        ]
    );
    let (kind, answer) = runner
        .call(
            "route.account_for",
            &json!({"provider":"synthetic","model":"model",
        "decision_id":decision,"conversation_key":"fixture-owned", "admission_id":"fixture-owned"}),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{answer}");
    assert!(claims().iter().all(|(_, owner)| owner.is_none()));
    let grants = harness
        .store()
        .with_reader_for_test(|conn| {
            conn.prepare(
                "SELECT owner,origin_key,claim_generation FROM probe_authorization
           WHERE kind='failure' ORDER BY owner",
            )?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(grants.len(), 2, "{grants:?}");
    assert!(grants.iter().any(|(owner, _, _)| owner == decision));
    assert!(grants
        .iter()
        .any(|(owner, _, _)| owner.contains("fixture-owned")));
    assert!(grants
        .iter()
        .all(|(_, key, generation)| key == r#"["synthetic","model",null]"# && *generation == 1));
}

#[tokio::test]
async fn plain_wire_outcomes_record_audit_without_model_health_backoff() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let scratch = ScratchDir::new("outcome-audit");
    let path = scratch.path().join("store.db");
    let fact = in_memory_fact("p", "team", Some("small"));
    let mut decisions = Vec::new();
    let before = {
        let store = Arc::new(open_store(&path));
        save_catalog_fact(store.as_ref(), &fact);
        // The catalog insert creates a route-state row even without a report.
        let before = store.build_snapshot_at_for_test(NOW as f64, NOW).unwrap();
        for _ in 0..3 {
            let id = decision(store.as_ref(), "team");
            let body = json!({
                "method": "route.set_decision_outcome",
                "params": {"decisionID": id, "outcome": "session_error", "lastError": FAILURE}
            });
            let request = Frame::build(
                FrameType::Request,
                Flags::new(false, Priority::Interactive, false),
                7,
                1,
                99,
                serde_json::to_vec(&body).unwrap(),
            )
            .unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            crate::route_outcomes::handle_set_decision_outcome(
                request,
                &tx,
                &store,
                &LiveConfig::default(),
                &Default::default(),
            )
            .await
            .unwrap();
            let reply: Value = serde_json::from_slice(&rx.recv().await.unwrap().body).unwrap();
            assert_eq!(reply["result"]["ok"], true, "{reply}");
            decisions.push(id);
        }
        before
    };

    check_restarted(&path, |store, snapshot| {
        for id in &decisions {
            let record = store.get_decision_by_id(id).unwrap().unwrap();
            assert_eq!(record.outcome.as_deref(), Some("session_error"));
        }
        let state = snapshot.route_state(fact.route_id()).unwrap();
        assert_eq!(Some(state), before.route_state(fact.route_id()));
        assert_eq!(state.failure_backoff_until, None);
        assert_open(
            "p/team:small",
            fact.route_id(),
            std::slice::from_ref(&fact),
            &snapshot,
        );
    });
}
