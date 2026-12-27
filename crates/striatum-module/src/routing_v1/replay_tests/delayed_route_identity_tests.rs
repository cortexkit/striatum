use cortexkit_role_routing_conformance::fixture;
use cortexkit_test_support::ScratchDir;
use serde_json::{json, Value};
use striatum_core::{
    DecisionOutcomeUpdate, ModelFact, ModelRouteStateSnapshot, RouteOutcome, RouteStateStore,
    FAILURE_BACKOFF_INITIAL_MS,
};
use striatum_store::SqliteRouteStateStore;
use subc_protocol::FrameType;

use super::{configured, Harness, Route, NOW};

const PROVIDER: &str = "example-provider";
const KEY: &str = "example-provider/proof-team/small";
const EFFORT_PIN: &str = "example-provider/proof-team:small";

async fn call(route: &Route, method: &str, params: Value) -> Value {
    let (frame, body) = route.call(method, &params).await;
    assert_eq!(frame, FrameType::Response, "{method} {params}: {body}");
    body["result"].clone()
}

async fn select(harness: &Harness, route: &Route, fact: &ModelFact) -> String {
    let literal = fact.variant.is_none();
    let reply = call(
        route,
        "route.select",
        json!({
            "consumer": fixture::SUMMARY, "requirements": {"iq": 50},
            "pin": if literal { KEY } else { EFFORT_PIN },
        }),
    )
    .await;
    let id = reply["decision_id"].as_str().unwrap();
    let decision = harness.store().get_decision_by_id(id).unwrap().unwrap();
    assert_eq!(decision.selected_provider_id.as_deref(), Some(PROVIDER));
    assert_eq!(
        decision.selected_model_id.as_deref(),
        Some(fact.model_id.as_str())
    );
    assert_eq!(decision.selected_route_key.as_deref(), Some(KEY));
    // The literal model has no catalog variant but the runner sends "large".
    assert_eq!(
        decision.selected_variant.as_deref(),
        Some(if literal { "large" } else { "small" })
    );
    id.into()
}

fn install(harness: &Harness, fact: &ModelFact) {
    harness.install_facts(std::slice::from_ref(fact));
    let graded = fact.variant.as_deref().unwrap_or("large");
    super::super::efforts::seed_for_test(
        harness.store_path(),
        &fact.route_id().capacity().legacy_capacity_key(),
        super::super::efforts::test_graded(graded, &[graded]),
    );
    let saved = harness.store().get_fact_by_route_key(KEY).unwrap().unwrap();
    assert_eq!(saved.route_id(), fact.route_id());
}

fn deliver_outcome(store: &SqliteRouteStateStore, id: &str, error: &str) {
    // route.report logs generic failures without starting a model backoff.
    // The store's outcome writer is what applies that restriction.
    store
        .set_decision_outcome(
            id,
            &DecisionOutcomeUpdate {
                outcome: RouteOutcome::SessionError,
                observed_at_ms: NOW,
                provider_outcome: None,
                last_error: Some(error.into()),
                failure_backoff: Default::default(),
            },
        )
        .unwrap();
    let decision = store.get_decision_by_id(id).unwrap().unwrap();
    assert_eq!(decision.outcome.as_deref(), Some("session_error"));
}

fn live(store: &SqliteRouteStateStore) -> ModelRouteStateSnapshot {
    let snapshot = crate::account_state::published(store, NOW)
        .unwrap()
        .route_state_snapshot(NOW as f64)
        .unwrap();
    assert_eq!(
        snapshot,
        store.build_snapshot_at_for_test(NOW as f64, NOW).unwrap()
    );
    snapshot
}

fn assert_backoff(snapshot: &ModelRouteStateSnapshot, fact: &ModelFact, error: &str) {
    let state = snapshot
        .by_route
        .get(&fact.route_id().to_owned_id())
        .unwrap();
    assert_eq!(
        state.failure_backoff_until,
        Some((NOW + FAILURE_BACKOFF_INITIAL_MS) as f64),
        "{}: {state:?}",
        fact.route_id().legacy_pin(),
    );
    assert!(
        state
            .failure_backoff_reason
            .as_deref()
            .unwrap()
            .contains(error),
        "{state:?}"
    );
    assert_eq!(state.quota_exhausted_until, None);
    assert!(!snapshot.unresolved_routes.contains_key(KEY));
}

async fn delayed_outcome_after_replacement(literal_first: bool) {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let _inputs = striatum_store::replay::Inputs::new(NOW).install();
    let (harness, route) = configured().await;
    harness.edit_config(|config| {
        config["runners"] = json!([{
            "module":"proof-runner", "routes":["example-provider/proof-team", KEY],
        }]);
    });
    let mut effort = harness
        .store()
        .get_fact_by_route_key("example-provider/model-a")
        .unwrap()
        .unwrap();
    effort.model_id = "proof-team".into();
    effort.variant = Some("small".into());
    let mut literal = effort.clone();
    literal.model_id = "proof-team/small".into();
    literal.variant = None;
    let (a, b) = if literal_first {
        (&literal, &effort)
    } else {
        (&effort, &literal)
    };
    assert_ne!(a.route_id(), b.route_id());
    assert_eq!(a.route_id().legacy_route_key(), KEY);
    assert_eq!(b.route_id().legacy_route_key(), KEY);

    install(&harness, a);
    let error_a = "fixture A: upstream closed the stream";
    let error_b = "fixture B: upstream returned HTTP 503";
    for _ in 0..2 {
        let id = select(&harness, &route, a).await;
        deliver_outcome(harness.store(), &id, error_a);
    }
    let delayed = select(&harness, &route, a).await;
    install(&harness, b);
    let before = live(harness.store());
    let b_before = before.by_route.get(&b.route_id().to_owned_id());

    deliver_outcome(harness.store(), &delayed, error_a);
    let after_a = live(harness.store());
    assert_backoff(&after_a, a, error_a);
    assert_eq!(after_a.by_route.get(&b.route_id().to_owned_id()), b_before);

    for _ in 0..3 {
        let id = select(&harness, &route, b).await;
        deliver_outcome(harness.store(), &id, error_b);
    }
    let after_b = live(harness.store());
    assert_backoff(&after_b, b, error_b);
    assert_eq!(
        after_b.by_route.get(&a.route_id().to_owned_id()),
        after_a.by_route.get(&a.route_id().to_owned_id())
    );

    // Include committed WAL frames in the copy before closing the original store.
    let scratch = ScratchDir::new("delayed-identity-reopened");
    for file in ["store.db", "history.db"] {
        rusqlite::Connection::open(harness.store_path().with_file_name(file))
            .unwrap()
            .execute("VACUUM INTO ?1", [scratch.join(file).to_str().unwrap()])
            .unwrap();
    }
    drop(route);
    drop(harness);
    let descriptor = striatum_store::dev_descriptor(
        crate::DEFAULT_MODULE_ID,
        scratch.join("store.db").to_string_lossy(),
    );
    let reopened = SqliteRouteStateStore::open(&descriptor).unwrap();
    crate::account_state::initialize_at(&reopened, NOW).unwrap();
    assert_eq!(live(&reopened), after_b);
}

#[tokio::test]
async fn delayed_effort_outcome_survives_literal_replacement() {
    delayed_outcome_after_replacement(false).await;
}

#[tokio::test]
async fn delayed_literal_outcome_survives_effort_replacement() {
    delayed_outcome_after_replacement(true).await;
}
