use super::*;

fn next_question(prior: &Value) -> Value {
    let mut next = prior.clone();
    next["selection_id"] = json!("fixture-unanswered-selection");
    next
}

fn allocations(harness: &Harness) -> (i64, i64) {
    harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM account_continue), (SELECT count(*) FROM account_admission)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap()
}

async fn silent(
    owner: &Provider,
    call: usize,
    runner: &Route,
    question: &Value,
) -> (FrameType, Value) {
    let mut pending = std::pin::pin!(ask(runner, question));
    tokio::select! {
        reply = pending.as_mut() => reply,
        () = owner.expire_call(call) => pending.await,
    }
}

#[tokio::test]
async fn billing_silence_never_reuses_an_earlier_denial() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    for key in [B, C] {
        let (subject, _) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let runner = bind_reader(
            &harness,
            fixture::RUNNER_ONE,
            &[
                cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER,
                FINAL_ON_RESUME,
            ],
        )
        .await;
        let owner = Provider::script_tracking_bindings(
            &harness,
            owner_capabilities(),
            vec![
                Reply::Now(allow_with_limits()),
                Reply::Now(json!({"decision":"refuse", "limit":limit()})),
                Reply::Never,
                Reply::Now(allow_with_limits()),
            ],
        )
        .await;
        let first = start(&subject, &runner).await;
        let denied = assert_limit(ask(&runner, &first).await, None);
        assert_extension(&trace(&owner)[1], &first, B);
        let first_marker = saved_question(&harness, &first).unwrap();
        let expected_exclusions = exclusions(&harness);
        let before = allocations(&harness);
        let expected_block = block(&harness, &first);
        publish(&subject, &[FIRST, key], Some(2.0)).await;

        let second = next_question(&first);
        assert_wait(silent(&owner, 3, &runner, &second).await);
        let calls = trace(&owner);
        assert_eq!(calls.len(), 3);
        assert_extension(&calls[2], &second, key);
        assert!(saved_question(&harness, &second).is_none());
        assert_eq!(allocations(&harness), before);
        assert_eq!(exclusions(&harness), expected_exclusions);
        assert_eq!(block(&harness, &first), expected_block);
        assert_eq!(saved_question(&harness, &first), Some(first_marker));
        assert_eq!(assert_limit(ask(&runner, &first).await, None), denied);
        assert_eq!(trace(&owner), calls);

        assert_offer(ask(&runner, &second).await, key);
        let retried = trace(&owner);
        assert_eq!(retried.len(), 4);
        assert_extension(&retried[3], &second, key);
        assert_eq!(
            retried[3]["params"]["request_id"],
            calls[2]["params"]["request_id"]
        );
    }
}

#[tokio::test]
async fn billing_silence_neither_answers_for_nor_withdraws_an_open_card() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(json!({"decision":"pending", "limit":limit(), "card_id":"fixture-card"})),
            Reply::Never,
            Reply::Now(allow_with_limits()),
            Reply::Now(json!({"released":true})),
            Reply::Now(json!({"withdrawn":true})),
        ],
    )
    .await;
    let first = start(&subject, &runner).await;
    let card = assert_limit(ask(&runner, &first).await, Some("fixture-card"));
    let before = allocations(&harness);
    publish(&subject, &[FIRST, C], Some(7.0)).await;
    let second = next_question(&first);
    assert_wait(silent(&owner, 3, &runner, &second).await);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 3);
    assert_extension(&calls[1], &first, B);
    assert_extension(&calls[2], &second, C);
    assert!(saved_question(&harness, &second).is_none());
    assert_eq!(allocations(&harness), before);
    assert_eq!(
        assert_limit(ask(&runner, &first).await, Some("fixture-card")),
        card
    );

    let mut different_issuer = owner_capabilities();
    different_issuer[0]["module_id"] = json!("fixture-other-tracker");
    let stranger = Provider::script_tracking_bindings(&harness, different_issuer, vec![]).await;
    assert_wait(ask(&runner, &second).await);
    assert!(trace(&stranger).is_empty());
    assert_eq!(
        trace(&owner),
        calls,
        "no card withdrawal or run hold release"
    );
    wait_answer_tests::tracked(&subject).replace_catalog(&owner_capabilities(), &owner.consumer);

    assert_offer(ask(&runner, &second).await, C);
    let retried = trace(&owner);
    assert_eq!(retried.len(), 4);
    assert_extension(&retried[3], &second, C);
    assert_eq!(
        retried[3]["params"]["request_id"],
        calls[2]["params"]["request_id"]
    );
    let finished = answer(
        runner
            .call(
                "route.account_observe",
                &json!({"kind":"run_finished",
            "event_id":"fixture-finished-after-silence", "run_id":RUN, "admission_id":RUN}),
            )
            .await,
    );
    assert_eq!(finished["observation"]["bound"], true);
    assert_eq!(
        trace(&owner)[5],
        json!({"method":"budget.withdraw",
        "params":{"request_id":calls[1]["params"]["request_id"]}})
    );
}

#[tokio::test]
async fn billing_silence_does_not_offer_an_unchecked_key_to_a_legacy_route() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[FINAL_ON_RESUME]).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Never,
            Reply::Now(allow_with_limits()),
        ],
    )
    .await;
    let question = start(&subject, &runner).await;
    let before = allocations(&harness);
    let (ty, error) = silent(&owner, 2, &runner, &question).await;
    assert_eq!(ty, FrameType::Error, "{error}");
    assert_eq!(error["code"], "account_selection_unavailable", "{error}");
    assert_uncommitted(&harness, &question);
    assert_eq!(allocations(&harness), before);
    let first = &trace(&owner)[1];
    assert_extension(first, &question, B);

    assert_offer(ask(&runner, &question).await, B);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 3);
    assert_extension(&calls[2], &question, B);
    assert_eq!(
        calls[2]["params"]["request_id"],
        first["params"]["request_id"]
    );
}

#[tokio::test]
async fn billing_silence_preserves_the_independent_refusal_through_pruning_and_reopen() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![Reply::Now(allow_with_limits()), Reply::Never],
    )
    .await;
    let mut question = start(&subject, &runner).await;
    replacement_tests::credit(FIRST, NOW, NOW + 60_000, 30);
    independent_refusal(&runner, &question).await;
    let recorded = block(&harness, &question).unwrap();
    assert_eq!(recorded.observed_at_ms, NOW as i64);
    assert_eq!(recorded.console_credit_micros_at_refusal, Some(300_000));

    let _after_report = crate::InjectedClock::set(NOW + 1_000);
    // The block predates the question: only the stored refusal, not newer
    // evidence, can prevent the retry from writing a fresh block.
    question["exhausted"]["observed_at_ms"] = json!(NOW + 1_000);
    let before = allocations(&harness);
    assert_wait(silent(&owner, 2, &runner, &question).await);
    let lost = trace(&owner);
    assert_extension(&lost[1], &question, B);
    assert!(saved_question(&harness, &question).is_none());
    assert_eq!(allocations(&harness), before);
    assert!(exclusions(&harness).is_empty());
    assert_eq!(block(&harness, &question), Some(recorded.clone()));

    let lapsed = NOW + 40 * 86_400_000;
    run_continuity_tests::sweep(&harness, lapsed).await;
    let _lapsed = crate::InjectedClock::set(lapsed);
    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "billing-silent-after-prune");
    let (subject, _) = setup_with_harness(reopened.clone(), true, true).await;
    reopened.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    reopened.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    publish(&subject, &[FIRST, B], Some(2.0)).await;
    assert_eq!(block(&reopened, &question), Some(recorded.clone()));
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &reopened,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(allow_with_limits()),
        ],
    )
    .await;
    assert_offer(ask(&runner, &question).await, B);
    let retried = trace(&owner);
    assert_eq!(retried.len(), 2);
    assert_eq!(retried[0]["params"]["request_id"], RUN);
    assert!(retried[0]["params"].get("credential_id").is_none());
    assert_extension(&retried[1], &question, B);
    assert_eq!(
        retried[1]["params"]["request_id"],
        lost[1]["params"]["request_id"]
    );
    marker(&reopened, &question, false);
    assert_eq!(block(&reopened, &question), Some(recorded));
}

fn assert_update(result: &Value, cause: &str, timed: bool) {
    assert_eq!(result["kind"], "hold", "{result}");
    assert_eq!(
        result["routing_code"], "account_selection_unavailable",
        "{result}"
    );
    let detail = &result["detail"];
    assert_eq!(detail["cause"], cause, "{result}");
    let message = detail["message"].as_str().unwrap();
    assert!(
        message.contains("Update it on the Modules page"),
        "{message}"
    );
    assert_eq!(message.contains("the run then goes on by itself"), timed);
    if timed {
        assert_eq!(result["until_ms"], NOW + 60_000);
        assert_eq!(detail["retry_after_s"], 60);
        assert_eq!(detail["retry_after_ms"], 60_000);
    } else {
        assert!(result.get("until_ms").is_none(), "{result}");
        assert!(detail.get("retry_after_s").is_none(), "{result}");
        assert!(detail.get("retry_after_ms").is_none(), "{result}");
    }
}

#[tokio::test]
async fn billing_tracker_update_is_untimed_but_other_updates_still_wait() {
    let _clock = crate::InjectedClock::set(NOW);
    for (window, older_tracker, cause, timed) in [
        (
            BILLING_EXHAUSTED,
            true,
            "spending_tracker_update_needed",
            false,
        ),
        ("signed_out", true, "spending_tracker_update_needed", true),
        (BILLING_EXHAUSTED, false, "runner_update_needed", true),
    ] {
        let (subject, _) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let runner = opted_in(&subject, older_tracker).await;
        let mut question = start(&subject, &runner).await;
        question["exhausted"]["limit_window"] = json!(window);
        let (modules, replies) = if older_tracker {
            (running_owner(), vec![])
        } else {
            // This Tracker can look for the run's hold, but it doesn't have
            // one to extend. A first placement requires a capable runner.
            (
                owner_capabilities(),
                vec![Reply::Now(json!({"decision":"allow","limits":"set"}))],
            )
        };
        let owner = Provider::script_tracking_bindings(&harness, modules, replies).await;
        assert_update(&answer(ask(&runner, &question).await), cause, timed);
        let calls = trace(&owner);
        if older_tracker {
            assert!(calls.is_empty());
        } else {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["params"]["request_id"], RUN);
            assert!(calls[0]["params"].get("credential_id").is_none());
        }
        if window == BILLING_EXHAUSTED {
            marker(&harness, &question, true);
        }
    }
}

#[tokio::test]
async fn billing_tracker_that_rejects_strict_placement_also_gets_an_untimed_hold() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let question = start(&subject, &runner).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(json!({"decision":"allow","limits":"set"})),
            Reply::RefuseWire(br#"{"code":"malformed","message":"Malformed budget request","detail":{"field":"strict_placement"}}"#),
        ],
    )
    .await;
    assert_update(
        &answer(ask(&runner, &question).await),
        "spending_tracker_update_needed",
        false,
    );
    let calls = trace(&owner);
    assert_eq!(calls.len(), 2);
    assert!(calls[0]["params"].get("credential_id").is_none());
    assert_eq!(calls[1]["params"]["credential_id"], B);
    assert_eq!(calls[1]["params"]["strict_placement"], true);
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_legacy_tracker_can_still_check_an_extension_of_a_known_hold() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        running_owner(),
        vec![Reply::Now(allow()), Reply::Now(allow())],
    )
    .await;
    let question = start(&subject, &runner).await;
    assert_offer(ask(&runner, &question).await, B);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 2);
    assert_extension(&calls[1], &question, B);
}
