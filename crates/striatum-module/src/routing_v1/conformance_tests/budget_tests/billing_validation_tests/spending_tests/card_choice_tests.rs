use super::*;
use cortexkit_role_routing::{capabilities::ACCOUNT_FOR_CARD, SPEND_CHECK_WAIT_CONSUMER};

fn set_card(params: &mut Value, never: bool) {
    if never {
        params["card"] = json!("never");
    } else {
        params.as_object_mut().unwrap().remove("card");
    }
}

#[tokio::test]
async fn continuation_card_is_valid_only_with_both_capabilities() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let mut question = started_billing(&runner).await;
    set_card(&mut question, true);
    let no_card = describe::without_capability(ACCOUNT_FOR_CARD, ask(&runner, &question)).await;
    invalid(no_card, "card");

    let mut normal = question.clone();
    normal["exhausted"]["limit_window"] = json!("signed_out");
    let no_billing = describe::without_capability(
        ACCOUNT_CONTINUE_BILLING,
        runner.call("route.account_for", &normal),
    )
    .await;
    invalid(no_billing, "card");

    for bad in [json!("always"), json!(false), json!({"never": true})] {
        let mut malformed = question.clone();
        malformed["card"] = bad;
        invalid(ask(&runner, &malformed).await, "card");
    }
    let mut unknown = question.clone();
    unknown["extra_member"] = Value::Null;
    invalid(ask(&runner, &unknown).await, "extra_member");
    assert_uncommitted(&subject.harness(), &question);

    let held = answer(ask(&runner, &question).await);
    assert_eq!(held["kind"], "hold", "{held}");
    assert_eq!(held["routing_code"], "account_pool_exhausted", "{held}");
    set_card(&mut question, false);
    assert_eq!(answer(ask(&runner, &question).await), held);
}

#[tokio::test]
async fn continuation_card_on_kept_priced_and_unpriced_extensions_uses_the_current_request() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    for window in [BILLING_EXHAUSTED, "signed_out"] {
        for rate in [Some(2.0), None] {
            let (subject, _) = setup_billing(true, false, true).await;
            let harness = subject.harness();
            let runner = opted_in(&subject, true).await;
            let book = Book::default();
            let owner = Provider::script_tracking_bindings(
                &harness,
                owner_capabilities(),
                vec![
                    Reply::Now(allow_with_limits()),
                    reserve(&book, Reply::Never),
                    reserve(&book, Reply::Now(allow_with_limits())),
                ],
            )
            .await;
            publish(&subject, &[FIRST], Some(2.0)).await;
            let mut admission = request(RUN);
            let initial_never = rate.is_none();
            set_card(&mut admission, initial_never);
            let (original, mut question) = start_continuation_from(&runner, RUN, &admission).await;
            assert_eq!(original["account"]["credential_id"], FIRST);
            assert_eq!(original["budget_hold"]["hold_id"], HOLD);
            let mut replay_admission = admission.clone();
            set_card(&mut replay_admission, !initial_never);
            let admission_replay =
                answer(runner.call("route.account_for", &replay_admission).await);
            assert_eq!(admission_replay, original);

            publish(&subject, &[FIRST, B], rate).await;
            question["exhausted"]["limit_window"] = json!(window);
            set_card(&mut question, !initial_never);
            let lost = {
                let mut pending = std::pin::pin!(ask(&runner, &question));
                tokio::select! {
                    reply = pending.as_mut() => reply,
                    () = owner.expire_call(2) => pending.await,
                }
            };
            assert_wait(lost);
            assert!(saved_question(&harness, &question).is_none());

            set_card(&mut question, initial_never);
            assert_offer(ask(&runner, &question).await, B);
            let calls = trace(&owner);
            assert_eq!(calls.len(), 3, "{calls:?}");
            let expected_card = |never: bool| never.then(|| json!("never"));
            assert_eq!(
                calls[0]["params"].get("card").cloned(),
                expected_card(initial_never)
            );
            assert_eq!(
                calls[1]["params"].get("card").cloned(),
                expected_card(!initial_never)
            );
            assert_eq!(
                calls[2]["params"].get("card").cloned(),
                expected_card(initial_never)
            );
            assert_eq!(
                calls[1]["params"].get("est_cost_nanos").is_some(),
                rate.is_some()
            );
            assert_extension(&calls[1], &question, B);
            let mut expected = calls[1].clone();
            set_card(&mut expected["params"], initial_never);
            assert_eq!(calls[2], expected, "only the card word may change");
            assert_eq!(book.lock().unwrap().held.len(), 1);
        }
    }
}

#[tokio::test]
async fn continuation_card_change_replays_the_saved_hold_and_protects_its_issuer_after_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner_words = [
        SPEND_CHECK_WAIT_CONSUMER,
        FINAL_ON_RESUME,
        "causes/v1",
        "open-spend-limit/v1",
    ];
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &runner_words).await;
    let modules = owner_capabilities();
    let issuer = modules[0]["module_id"].as_str().unwrap();
    let mut total = limit();
    total["held_nanos"] = json!(600_000);
    let pending = json!({"decision":"pending", "limit":total, "card_id":"fixture-card"});
    let owner = Provider::script_tracking_bindings(
        &harness,
        modules.clone(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(pending.clone()),
            Reply::Now(pending),
        ],
    )
    .await;
    let mut question = start(&subject, &runner).await;
    let held = answer(ask(&runner, &question).await);
    assert_eq!(held["kind"], "hold", "{held}");
    assert_eq!(held["routing_code"], "spend_limit_reached", "{held}");
    assert_eq!(held["detail"]["card_id"], "fixture-card");
    assert_eq!(held["detail"]["limit"], total);
    let before = trace(&owner);
    assert_eq!(before.len(), 2);
    assert!(before[1]["params"].get("card").is_none());
    let saved = saved_question(&harness, &question).unwrap();
    assert_eq!(saved["routing_card_owner"], issuer);
    assert_eq!(saved["routing_held_nanos"], 600_000);

    set_card(&mut question, true);
    assert_eq!(answer(ask(&runner, &question).await), held);
    assert_eq!(saved_question(&harness, &question).unwrap(), saved);
    assert_eq!(
        trace(&owner),
        before,
        "replay must not check or withdraw the card"
    );

    let mut same_card = question.clone();
    same_card["selection_id"] = json!("fixture-card-same-terms");
    assert_eq!(answer(ask(&runner, &same_card).await), held);
    let sent = trace(&owner);
    assert_eq!(sent.len(), 3);
    assert_eq!(
        sent[2], before[1],
        "an open card keeps its original question"
    );

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "continuation-card-choice");
    let (subject, _) = setup_with_harness(reopened.clone(), true, true).await;
    reopened.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    subject.harness().edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    publish(&subject, &[FIRST, B], Some(2.0)).await;
    let runner = bind_reader(&reopened, fixture::RUNNER_ONE, &runner_words).await;
    let mut other = modules.clone();
    other[0]["module_id"] = json!("fixture-other-tracker");
    let stranger = Provider::script_tracking_bindings(&reopened, other, vec![]).await;
    assert_eq!(answer(ask(&runner, &question).await), held);
    assert_eq!(saved_question(&reopened, &question).unwrap(), saved);

    let mut changed = question.clone();
    changed["exhausted"]["observed_at_ms"] = json!(NOW - 1);
    invalid(ask(&runner, &changed).await, "selection_id");

    let mut fresh = question.clone();
    fresh["selection_id"] = json!("fixture-card-new-selection");
    assert_wait(ask(&runner, &fresh).await);
    assert!(
        trace(&stranger).is_empty(),
        "the open card still belongs to its issuer"
    );
    assert_eq!(saved_question(&reopened, &question).unwrap(), saved);
}
