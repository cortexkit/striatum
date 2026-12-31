use super::*;
use cortexkit_role_budget::{
    BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY,
};

#[tokio::test]
async fn first_step_open_card_without_run_survives_a_new_alternate_after_restart() {
    let modules =
        unpriced_tests::owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY]);
    for caller_bearing in [false, true] {
        let (subject, _) = setup(true, true).await;
        let harness = subject.harness();
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
        let owner = Provider::script_tracking_bindings(
            &harness,
            modules.clone(),
            vec![Reply::Now(json!({"decision":"pending", "limit":own_limit(A)["limit"], "card_id":"fixture-ordinary-card"}))],
        ).await;
        let mut params = on_account_surface(request(ID), caller_bearing);
        params["request_input_tokens"] = json!(300_000);
        let (frame, pending) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Error, "{pending}");
        assert_eq!(pending["detail"]["card_id"], "fixture-ordinary-card");
        let sent = owner.calls.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0]["params"].get("card").is_none());

        let (fresh, _) = final_question_tests::reopen(&harness).await;
        let runner = bind_reader(
            &fresh.harness(),
            fixture::RUNNER_ONE,
            &[WAIT, FINAL_ON_RESUME],
        )
        .await;
        let owner = Provider::script_tracking_bindings(
            &fresh.harness(),
            modules.clone(),
            vec![Reply::Now(allow())],
        )
        .await;
        let (frame, grant) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{grant}");
        assert_eq!(grant["result"]["account"]["credential_id"], A);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0]["params"].get("card").is_none(), "{calls:?}");
        assert!(calls[0]["params"].get("run").is_none());
    }
}

#[tokio::test]
async fn first_step_move_to_another_key_covers_the_alternates_question() {
    let modules = unpriced_tests::owner_with(&[
        BUDGET_STRICT_PLACEMENT_CAPABILITY,
        BUDGET_RUN_APPROVAL_CAPABILITY,
        BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
        LIMITS_KNOWN_CAPABILITY,
    ]);
    for caller_bearing in [false, true] {
        let (subject, _) = final_question_tests::computer_pair().await;
        let harness = subject.harness();
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
        pricing_tests::set_rates(
            &subject,
            [Some(5.0), Some(0.0)],
            &[
                ("rate.input", 5.0),
                ("rate.cache_read", 1.0),
                ("rate.output", 0.0),
            ],
        );
        let owner = Provider::script_tracking_bindings(
            &harness,
            modules.clone(),
            vec![Reply::Now(own_limit(A)), Reply::Now(allow())],
        )
        .await;
        let mut params = on_account_surface(request(ID), caller_bearing);
        params["request_input_tokens"] = json!(300_000);
        params["expected_cache_read_tokens"] = json!(290_000);
        params["run_id"] = json!("fixture-alternate-run");
        let (frame, grant) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{grant}");
        assert_eq!(grant["result"]["account"]["credential_id"], B);
        assert_eq!(
            grant["result"]["budget_hold"]["first_step_nanos"],
            340_000_000
        );
        assert_eq!(
            runner.call("route.account_for", &params).await,
            (frame, grant)
        );
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (call, key) in calls.iter().zip([A, B]) {
            verify_question(&call["params"], ID, key);
            assert_eq!(call["params"]["est_cost_nanos"], 340_000_000);
            assert_eq!(call["params"]["run"]["run_id"], "fixture-alternate-run");
        }
    }
}

#[tokio::test]
async fn first_step_search_keeps_one_run_form_across_keys_and_never_grants_on_malformed() {
    let older =
        unpriced_tests::owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY]);
    let newer = unpriced_tests::owner_with(&[
        BUDGET_STRICT_PLACEMENT_CAPABILITY,
        LIMITS_KNOWN_CAPABILITY,
        BUDGET_RUN_APPROVAL_CAPABILITY,
        BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    ]);
    for caller_bearing in [false, true] {
        for starts_with_run in [false, true] {
            let (subject, _) = final_question_tests::computer_pair().await;
            let harness = subject.harness();
            let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
            pricing_tests::set_rates(
                &subject,
                [Some(0.5), Some(0.0)],
                &[("rate.input", 0.5), ("rate.output", 0.0)],
            );
            let budget = wait_answer_tests::tracked(&subject);
            let connected = Arc::new(std::sync::OnceLock::new());
            let change = connected.clone();
            let (initial, changed) = if starts_with_run {
                (&newer, &older)
            } else {
                (&older, &newer)
            };
            let changed = changed.clone();
            let owner = Provider::script_tracking_bindings(
                &harness,
                initial.clone(),
                vec![
                    Reply::Apply(Box::new(move |_| {
                        budget.observe_catalog(&changed, Some(false), change.get().unwrap());
                        Reply::Now(own_limit(A))
                    })),
                    if starts_with_run {
                        Reply::RefuseWire(br#"{"code":"malformed","detail":{"field":"run"},"message":"Malformed budget request"}"#)
                    } else {
                        Reply::Now(allow())
                    },
                ],
            )
            .await;
            assert!(connected.set(owner.consumer.clone()).is_ok());
            let mut params = on_account_surface(request(ID), caller_bearing);
            params["request_input_tokens"] = json!(300_000);
            params["run_id"] = json!("fixture-search-step");
            let (frame, answer) = runner.call("route.account_for", &params).await;
            if starts_with_run {
                assert_eq!(frame, FrameType::Error, "{answer}");
                assert_eq!(answer["code"], "spend_check_unavailable", "{answer}");
                no_admission(&subject, ID);
            } else {
                assert_eq!(frame, FrameType::Response, "{answer}");
                assert_eq!(answer["result"]["account"]["credential_id"], B);
            }
            let calls = owner.calls.lock().unwrap();
            let expected = starts_with_run.then(|| {
                json!({
                    "runner":fixture::RUNNER_ONE,"run_id":"fixture-search-step",
                })
            });
            assert_eq!(calls.len(), 2);
            for (call, key) in calls.iter().zip([A, B]) {
                verify_question(&call["params"], ID, key);
                assert_eq!(call["params"].get("run"), expected.as_ref());
            }
        }
    }
}

#[tokio::test]
async fn first_step_search_replays_the_saved_alternate_after_restart_on_both_surfaces() {
    const NANOS: u64 = 150_000_000;
    let modules = unpriced_tests::owner_with(&[
        BUDGET_RUN_APPROVAL_CAPABILITY,
        BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
        BUDGET_STRICT_PLACEMENT_CAPABILITY,
        LIMITS_KNOWN_CAPABILITY,
    ]);
    for caller_bearing in [false, true] {
        let (subject, _) = final_question_tests::computer_pair().await;
        let harness = subject.harness();
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
        // 10,000 fresh input tokens at $0.50 and 290,000 cache reads at $0.50
        // per million, with no output charge.
        pricing_tests::set_rates(
            &subject,
            [Some(0.5), Some(0.0)],
            &[
                ("rate.input", 0.5),
                ("rate.cache_read", 0.5),
                ("rate.output", 0.0),
            ],
        );
        let witness = harness.clone();
        let owner = Provider::script_tracking_bindings(
            &harness,
            modules.clone(),
            vec![
                Reply::Now(own_limit(A)),
                Reply::Apply(Box::new(move |call| {
                    let entry =
                        record(&witness, ID).expect("the alternate was sent before it was saved");
                    assert_eq!(entry.record.outstanding.first_step_nanos, Some(NANOS));
                    assert_eq!(
                        serde_json::to_value(&entry.record.outstanding.body).unwrap(),
                        call["params"]
                    );
                    Reply::Refuse("unavailable")
                })),
            ],
        )
        .await;
        let mut params = on_account_surface(request(ID), caller_bearing);
        params["request_input_tokens"] = json!(300_000);
        params["expected_cache_read_tokens"] = json!(290_000);
        params["run_id"] = json!("fixture-search-step");
        let (frame, unavailable) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Error, "{unavailable}");
        assert_eq!(unavailable["code"], "spend_check_unavailable");
        let sent = owner.calls.lock().unwrap().clone();
        assert_eq!(sent.len(), 2);
        for (call, key) in sent.iter().zip([A, B]) {
            let ask = &call["params"];
            verify_question(ask, ID, key);
            assert_eq!(
                ask["run"],
                json!({"runner":fixture::RUNNER_ONE,"run_id":"fixture-search-step"})
            );
            assert_eq!(ask["est_cost_nanos"], NANOS);
        }

        let (fresh, _) = final_question_tests::reopen(&harness).await;
        let runner = bind_reader(
            &fresh.harness(),
            fixture::RUNNER_ONE,
            &[WAIT, FINAL_ON_RESUME],
        )
        .await;
        // A lower published price can still use the hold whose exact question
        // and amount were saved before the router lost the owner's answer.
        pricing_tests::set_rates(
            &fresh,
            [Some(0.1), Some(0.0)],
            &[("rate.input", 0.1), ("rate.output", 0.0)],
        );
        let owner = Provider::script_tracking_bindings(
            &fresh.harness(),
            unpriced_tests::owner_with(&[
                BUDGET_STRICT_PLACEMENT_CAPABILITY,
                LIMITS_KNOWN_CAPABILITY,
            ]),
            vec![Reply::Now(allow())],
        )
        .await;
        let (frame, granted) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{granted}");
        assert_eq!(granted["result"]["account"]["credential_id"], B);
        assert_eq!(granted["result"]["budget_hold"]["first_step_nanos"], NANOS);
        assert_eq!(*owner.calls.lock().unwrap(), [sent[1].clone()]);
    }
}
