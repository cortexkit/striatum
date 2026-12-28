use super::*;

pub(super) fn continue_run(
    admission: &Value,
    run: &str,
    previous: &Value,
    account: &Value,
    selection: &str,
) -> Value {
    let now = crate::now_ms();
    json!({"mode":"continue", "run_id":run, "admission_id":admission["admission_id"],
        "conversation_key":admission["conversation_key"], "previous_decision_id":previous,
        "selection_id":selection, "exhausted":{"credential_id":account["credential_id"],
            "account":account["account_id"], "limit_window":"five_hour",
            "observed_at_ms":now, "resets_at_ms":now+300_000}})
}

#[tokio::test]
async fn project_payment_unbound_fork_and_its_continuation_can_request_paid_keys() {
    use cortexkit_claustrum_client::ChargeBasis;

    for legacy in [false, true] {
        let (subject, runner) = setup(true, false).await;
        let harness = subject.harness();
        kit_bind(&harness);
        kit_charge_basis(&harness, ChargeBasis::SubscriptionIncluded);
        let parent = start_kit_run(&runner, &kit_admission("original", true)).await;
        assert_eq!(
            parent["account"]["credential_id"], "credential-1",
            "{parent}"
        );
        assert!(parent["budget_hold"].is_null(), "{parent}");
        kit_charge_basis(&harness, ChargeBasis::Unknown);

        let owner = Provider::register(
            &harness,
            running_owner(),
            vec![Some(allow()), Some(allow())],
        )
        .await;
        let mut bound = request("bound-child");
        bound["fork_of"] = json!({"admission_id":"original"});
        name_decision(&mut bound, legacy, Some("restricted"));
        assert_no_eligible(&runner.call("route.account_for", &bound).await);
        assert_no_kit_grant(&harness, "bound-child");
        assert!(owner.calls.lock().unwrap().is_empty());

        let mut unbound = request("unbound-child");
        unbound["fork_of"] = bound["fork_of"].clone();
        name_decision(&mut unbound, legacy, None);
        let (ty, granted) = runner.call("route.account_for", &unbound).await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {granted}");
        let child = &granted["result"];
        assert_eq!(
            child["account"], parent["account"],
            "legacy={legacy}: {child}"
        );
        assert_eq!(child["budget_hold"]["hold_id"], HOLD, "{child}");
        let child_id = &child["reason"]["decision_id"];
        let store = harness.store();
        assert!(store
            .bound_decision(child_id.as_str().unwrap())
            .unwrap()
            .is_none());
        let (ty, started) = runner
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
            "admission_id":"unbound-child", "run_id":"child-run", "event_id":"child-started"}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {started}");

        let swapped = continue_run(
            &unbound,
            "child-run",
            &json!("restricted"),
            &child["account"],
            "parent-id",
        );
        let (ty, answer) = runner.call("route.account_for", &swapped).await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {answer}");
        assert_eq!(answer["result"]["kind"], "refuse", "{answer}");
        assert_eq!(
            answer["result"]["routing_code"], "unknown_decision",
            "{answer}"
        );

        let continuation = continue_run(
            &unbound,
            "child-run",
            child_id,
            &child["account"],
            "child-move",
        );
        let mut unsupported = continuation.clone();
        unsupported["decision_id"] = json!("restricted");
        let (ty, invalid) = runner.call("route.account_for", &unsupported).await;
        assert_eq!(ty, FrameType::Error, "{invalid}");
        assert_eq!(invalid["code"], "invalid_request", "{invalid}");
        assert_eq!(invalid["detail"]["field"], "decision_id", "{invalid}");
        assert_eq!(owner.calls.lock().unwrap().len(), 1);

        let (ty, moved) = runner.call("route.account_for", &continuation).await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {moved}");
        let offer = &moved["result"];
        assert_eq!(offer["kind"], "offer", "{moved}");
        assert_ne!(
            offer["credential_id"], child["account"]["credential_id"],
            "{moved}"
        );
        assert!(store
            .bound_decision(offer["decision_id"].as_str().unwrap())
            .unwrap()
            .is_none());
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0]["params"]["request_id"], "unbound-child");
        assert_eq!(
            calls[0]["params"]["credential_id"],
            child["account"]["credential_id"]
        );
        assert_eq!(calls[1]["method"], "budget.verdict");
        assert_eq!(calls[1]["params"]["hold_id"], HOLD);
        assert_eq!(calls[1]["params"]["credential_id"], offer["credential_id"]);
    }
}

#[tokio::test]
async fn project_payment_bound_continuation_retains_the_fact_after_a_used_move() {
    let (subject, runner) = setup(false, true).await;
    let harness = subject.harness();
    kit_bind(&harness);
    let original = kit_admission("original", true);
    let admitted = start_kit_run(&runner, &original).await;
    subject
        .configure_continue_credentials(&fixture::continue_credentials())
        .await
        .unwrap();
    let owner = Provider::register(&harness, running_owner(), vec![]).await;

    let first = continue_run(
        &original,
        "fixture-run",
        &original["decision_id"],
        &admitted["account"],
        "first-move",
    );
    let (ty, moved) = runner.call("route.account_for", &first).await;
    assert_eq!(ty, FrameType::Response, "{moved}");
    let offer = &moved["result"];
    assert_eq!(offer["kind"], "offer", "{moved}");
    let bound = |offer: &Value| {
        harness
            .store()
            .bound_decision(offer["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap()
    };
    assert!(bound(offer).facts.project_nonpayable, "{offer}");

    let used = json!({"kind":"admission_started", "event_id":"used-move",
        "admission_id":"original", "run_id":"fixture-run", "served_account_id":offer["account"],
        "credential_id":offer["credential_id"]});
    let (ty, observed) = runner.call("route.account_observe", &used).await;
    assert_eq!(ty, FrameType::Response, "{observed}");
    let (ty, replayed) = runner.call("route.account_for", &original).await;
    assert_eq!(ty, FrameType::Response, "{replayed}");
    assert_eq!(
        replayed["result"]["reason"]["decision_id"],
        offer["decision_id"]
    );
    assert_eq!(
        replayed["result"]["account"]["credential_id"],
        offer["credential_id"]
    );

    let mut switched = original.clone();
    switched["decision_id"] = offer["decision_id"].clone();
    let (ty, conflict) = runner.call("route.account_for", &switched).await;
    assert_eq!(ty, FrameType::Error, "{conflict}");
    assert_eq!(conflict["code"], "admission_conflict", "{conflict}");

    let mut stale = first.clone();
    stale["selection_id"] = json!("stale-move");
    let (ty, refused) = runner.call("route.account_for", &stale).await;
    assert_eq!(ty, FrameType::Response, "{refused}");
    assert_eq!(refused["result"]["kind"], "refuse", "{refused}");
    assert_eq!(
        refused["result"]["routing_code"], "unknown_decision",
        "{refused}"
    );

    let current = json!({"credential_id":offer["credential_id"], "account_id":offer["account"]});
    let next = continue_run(
        &original,
        "fixture-run",
        &offer["decision_id"],
        &current,
        "second-move",
    );
    let (ty, moved_again) = runner.call("route.account_for", &next).await;
    assert_eq!(ty, FrameType::Response, "{moved_again}");
    let next_offer = &moved_again["result"];
    assert_eq!(next_offer["kind"], "offer", "{moved_again}");
    assert_ne!(next_offer["credential_id"], offer["credential_id"]);
    assert!(bound(next_offer).facts.project_nonpayable, "{next_offer}");
    assert_eq!(
        bound(next_offer).binding.project_id.as_deref(),
        Some("project-one")
    );
    assert!(owner.calls.lock().unwrap().is_empty());
}
