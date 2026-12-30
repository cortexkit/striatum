use super::*;

#[tokio::test]
async fn v1_bound_admission_replays_after_finished_admission_retention() {
    let (harness, _) = classes::setup("synthetic", false);
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let now = classes::NOW;
    let _clock = crate::InjectedClock::set(now);
    let decision = "fixture-shared-selection";
    bind(
        &harness,
        decision,
        "synthetic",
        "model",
        classes::RUNNER,
        false,
    );
    let request = admission("fixture-finished", decision, false);
    let grant = runner.call("route.account_for", &request).await;
    assert_eq!(grant.0, FrameType::Response, "{grant:?}");
    for (kind, event_id) in [("admission_started", "start"), ("run_finished", "finish")] {
        let observed = runner
            .call(
                "route.account_observe",
                &json!({"kind":kind,
            "admission_id":"fixture-finished", "run_id":"fixture-finished", "event_id":event_id}),
            )
            .await;
        assert_eq!(observed.0, FrameType::Response, "{observed:?}");
    }
    let live = admission("fixture-live", decision, false);
    let later = now + 120_000;
    let _clock = crate::InjectedClock::set(later);
    let active = runner.call("route.account_for", &live).await;
    assert_eq!(active.0, FrameType::Response, "{active:?}");
    let principal = format!("reserved:{}", classes::RUNNER);
    let store = harness.store();
    let finished = store
        .account_read(|tx| tx.admission(&principal, "fixture-finished"))
        .unwrap()
        .unwrap();
    assert_eq!(finished.state, "finished");
    assert_eq!(
        store
            .account_read(|tx| tx.admission(&principal, "fixture-live"))
            .unwrap()
            .unwrap()
            .state,
        "reserved"
    );

    let cutoff = finished
        .lease_valid_until
        .max(finished.admission_valid_until)
        + 1;
    crate::account_writer::prune_account_admissions(store, cutoff, 128, cutoff).unwrap();
    crate::account_writer::prune_v1_admissions(store, cutoff, 128).unwrap();
    assert!(store
        .v1_admission(&principal, "fixture-finished")
        .unwrap()
        .is_some());
    assert_eq!(runner.call("route.account_for", &request).await, grant);
    assert_eq!(
        store
            .account_read(|tx| tx.admission(&principal, "fixture-finished"))
            .unwrap()
            .unwrap()
            .state,
        "finished"
    );
}
