use super::fork_continue_tests::continue_run;
use super::*;
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

fn declare_account_choice(harness: &Harness) {
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .get_mut(fixture::RUNNER_ONE)
        .unwrap()
        .follows_account_choice = true;
}

#[tokio::test]
async fn project_payment_moved_run_restart_rejects_admit_without_the_original_decision() {
    use crate::managed_settings::test_daemon::ID;

    const CONSUMER: &str = "prefrontal.example";
    let (subject, runner) = setup(false, true).await;
    let harness = subject.harness();
    declare_account_choice(&harness);
    subject
        .configure_usage_reading("account-1", "five_hour", 10, crate::now_ms())
        .await
        .unwrap();
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] = json!({
            "owner":fixture::CONSUMER.trim_start_matches("reserved:"), "mode":"demand"
        });
    });
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        json!({"delegated_providers":[fixture::SUBSCRIPTION_PROVIDER]}),
    );
    let consumer = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let (ty, selected) = consumer
        .call(
            "route.select",
            &json!({"consumer":CONSUMER,
        "pin":fixture::HOLD_FIRST,"requirements":{"iq":50}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let decision = &selected["result"]["decision_id"];
    let bound = harness
        .store()
        .bound_decision(decision.as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(bound.facts.project_nonpayable, "{selected}");
    assert_eq!(bound.binding.project_id.as_deref(), Some(ID));

    let mut original = kit_admission("original", false);
    original["mode"] = json!("admit");
    original["decision_id"] = decision.clone();
    let first = start_kit_run(&runner, &original).await;
    assert_eq!(first["account"]["credential_id"], "credential-1", "{first}");
    assert!(first["budget_hold"].is_null(), "{first}");
    subject
        .configure_continue_credentials(&fixture::continue_credentials()[..2])
        .await
        .unwrap();
    declare_account_choice(&harness);
    subject
        .configure_usage_reading("account-2", "five_hour", 10, crate::now_ms())
        .await
        .unwrap();
    let moving = continue_run(
        &original,
        "fixture-run",
        decision,
        &first["account"],
        "quota-wall",
    );
    let (ty, moved) = runner.call("route.account_for", &moving).await;
    assert_eq!(ty, FrameType::Response, "{moved}");
    let offer = &moved["result"];
    assert_eq!(offer["kind"], "offer", "{moved}");
    assert_ne!(
        offer["credential_id"], first["account"]["credential_id"],
        "{moved}"
    );
    let moved_id = offer["decision_id"].as_str().unwrap();
    assert!(
        harness
            .store()
            .bound_decision(moved_id)
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    let started = json!({"kind":"admission_started", "event_id":"used-move",
        "admission_id":"original", "run_id":"fixture-run", "served_account_id":offer["account"],
        "credential_id":offer["credential_id"]});
    let (ty, observed) = runner.call("route.account_observe", &started).await;
    assert_eq!(ty, FrameType::Response, "{observed}");

    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let before_restart = harness
        .store()
        .v1_admission(&principal, "original")
        .unwrap()
        .unwrap();
    drop(consumer);
    drop(runner);
    drop(harness);
    let mut state = Arc::try_unwrap(subject.harness.into_inner().unwrap())
        .ok()
        .unwrap();
    let descriptor = dev_descriptor(
        DEFAULT_MODULE_ID,
        state.dir.join("store.db").to_string_lossy(),
    );
    // Drop the old store, which holds the exclusive writer lease on this file.
    let placeholder = Arc::new(
        SqliteRouteStateStore::open(&dev_descriptor(
            "project-restart-placeholder",
            state.dir.join("placeholder.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    drop(std::mem::replace(&mut state.store, placeholder));
    state.store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    state.routes = BoundRoutes::default();
    let harness = Arc::new(state);
    let credentials = {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.spending_tracker = Default::default();
        credentials.clone()
    };
    let moved_credential = offer["credential_id"].as_str().unwrap();
    listing(&harness, &credentials, |id| id == moved_credential);
    let now = crate::account_selection::now_ms();
    let paid_reading = json!({"provider":QUOTA_SOURCE, "apiProvider":fixture::SUBSCRIPTION_PROVIDER,
        "account":offer["account"], "source":"vault", "usage":{
            "secondary":{"usedPercent":100.0,"windowMinutes":10_080,
                "resetsAt":crate::account_selection::rfc3339(now+259_200_000)}},
        "spend":[{"id":"credits","spendable":true,
            "remaining":{"minor":5_000,"exponent":2,"unit":"USD"}}]});
    publish_kit_credit_readings(now, &[paid_reading]);
    let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;

    let mut restart = original.clone();
    restart
        .as_object_mut()
        .unwrap()
        .remove("decision_id")
        .unwrap();
    let (ty, conflict) = runner.call("route.account_for", &restart).await;
    assert_eq!(ty, FrameType::Error, "{conflict}");
    assert_eq!(conflict["code"], "admission_conflict", "{conflict}");
    assert_eq!(
        harness
            .store()
            .v1_admission(&principal, "original")
            .unwrap(),
        Some(before_restart)
    );
    assert!(tracker.calls.lock().unwrap().is_empty());

    let (ty, replay) = runner.call("route.account_for", &original).await;
    assert_eq!(ty, FrameType::Response, "{replay}");
    let replay = &replay["result"];
    assert_eq!(replay["admission"]["id"], "original", "{replay}");
    assert_eq!(replay["admission"]["state"], "started", "{replay}");
    assert_eq!(replay["reason"]["decision_id"], moved_id, "{replay}");
    assert_eq!(
        replay["account"]["credential_id"], moved_credential,
        "{replay}"
    );
    assert!(replay["budget_hold"].is_null(), "{replay}");
    assert!(tracker.calls.lock().unwrap().is_empty());

    restart["admission_id"] = json!("fresh");
    let (ty, fresh) = runner.call("route.account_for", &restart).await;
    assert_eq!(ty, FrameType::Response, "{fresh}");
    assert_eq!(
        fresh["result"]["account"]["credential_id"], moved_credential,
        "{fresh}"
    );
    assert_eq!(fresh["result"]["budget_hold"]["hold_id"], HOLD, "{fresh}");
    let calls = tracker.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(calls[0]["params"]["request_id"], "fresh");
    assert_eq!(calls[0]["params"]["credential_id"], moved_credential);
}
