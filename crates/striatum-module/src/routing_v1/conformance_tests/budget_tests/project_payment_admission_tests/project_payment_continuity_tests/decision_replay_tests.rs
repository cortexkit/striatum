use super::fork_continue_tests::continue_run;
use super::*;

#[tokio::test]
async fn project_payment_switched_decision_on_reused_id_conflicts_or_replays_without_allocating() {
    use cortexkit_claustrum_client::ChargeBasis;

    for (legacy, first_restricted) in [(false, true), (true, true), (false, false), (true, false)] {
        let (subject, runner) = setup(true, true).await;
        let harness = subject.harness();
        kit_bind(&harness);
        bind(
            &harness,
            "ordinary",
            fixture::SUBSCRIPTION_PROVIDER,
            "model-c",
            fixture::RUNNER_ONE,
            false,
        );
        if first_restricted {
            kit_charge_basis(&harness, ChargeBasis::SubscriptionIncluded);
        }
        let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        let mut initial = kit_admission("reused", false);
        name_decision(&mut initial, legacy, None);
        let (first_decision, second_decision) = if first_restricted {
            ("restricted", "ordinary")
        } else {
            ("ordinary", "restricted")
        };
        initial["decision_id"] = json!(first_decision);
        let initial_result = runner.call("route.account_for", &initial).await;
        assert_eq!(
            initial_result.0,
            FrameType::Response,
            "{}",
            initial_result.1
        );
        let granted = &initial_result.1["result"];
        assert_eq!(
            granted["account"]["credential_id"], "credential-1",
            "{granted}"
        );
        assert_eq!(
            granted["budget_hold"]["hold_id"].as_str(),
            (!first_restricted).then_some(HOLD)
        );

        let started = json!({"kind":"admission_started", "admission_id":"reused",
            "run_id":"fixture-run", "event_id":"started"});
        let (ty, observed) = runner.call("route.account_observe", &started).await;
        assert_eq!(ty, FrameType::Response, "{observed}");
        let exact_replay = runner.call("route.account_for", &initial).await;
        assert_eq!(exact_replay.0, FrameType::Response, "{}", exact_replay.1);

        kit_charge_basis(&harness, ChargeBasis::Unknown);
        let principal = format!("reserved:{}", fixture::RUNNER_ONE);
        let stored_reply = || {
            harness
                .store()
                .account_read(|tx| tx.admission(&principal, "reused"))
                .unwrap()
                .unwrap()
                .reply_json
        };
        let original = stored_reply();
        let calls_before = owner.calls.lock().unwrap().len();
        assert_eq!(calls_before, usize::from(!first_restricted));

        let mut switched = initial.clone();
        switched["decision_id"] = json!(second_decision);
        let (ty, answer) = runner.call("route.account_for", &switched).await;
        if legacy && first_restricted {
            assert_eq!(ty, FrameType::Response, "{answer}");
            let replayed = &answer["result"];
            assert_eq!(
                replayed["reason"]["decision_id"], second_decision,
                "{answer}"
            );
            assert_eq!(replayed["account"], granted["account"], "{answer}");
            assert_eq!(replayed["pin"], granted["pin"], "{answer}");
            assert_eq!(replayed["budget_hold"], granted["budget_hold"], "{answer}");

            let wrong_predecessor = continue_run(
                &initial,
                "fixture-run",
                &replayed["reason"]["decision_id"],
                &replayed["account"],
                "echoed-decision",
            );
            let (ty, refused) = runner.call("route.account_for", &wrong_predecessor).await;
            assert_eq!(ty, FrameType::Response, "{refused}");
            assert_eq!(refused["result"]["kind"], "refuse", "{refused}");
            assert_eq!(
                refused["result"]["routing_code"], "unknown_decision",
                "{refused}"
            );
        } else {
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "admission_conflict", "{answer}");
        }
        assert_eq!(stored_reply(), original);
        assert_eq!(
            runner.call("route.account_for", &initial).await,
            exact_replay
        );
        assert_eq!(owner.calls.lock().unwrap().len(), calls_before);

        switched["admission_id"] = json!("fresh");
        let fresh = runner.call("route.account_for", &switched).await;
        if first_restricted {
            assert_eq!(fresh.0, FrameType::Response, "{}", fresh.1);
            assert_eq!(
                fresh.1["result"]["budget_hold"]["hold_id"], HOLD,
                "{}",
                fresh.1
            );
            assert_eq!(owner.calls.lock().unwrap().len(), calls_before + 1);
        } else {
            assert_no_eligible(&fresh);
            assert_no_kit_grant(&harness, "fresh");
            assert_eq!(owner.calls.lock().unwrap().len(), calls_before);

            let finished = json!({"kind":"run_finished", "admission_id":"reused",
                "run_id":"fixture-run", "event_id":"finished"});
            let (ty, observed) = runner.call("route.account_observe", &finished).await;
            assert_eq!(ty, FrameType::Response, "{observed}");
            assert_eq!(
                observed["result"]["observation"]["bound"], true,
                "{observed}"
            );
            switched["admission_id"] = json!("reused");
            let (ty, answer) = runner.call("route.account_for", &switched).await;
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "admission_conflict", "{answer}");
        }
    }
}
