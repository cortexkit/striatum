use super::*;
use crate::routing_v1::conformance_tests::budget_tests::first_wait_tests as unsettled;

fn match_balance_view(harness: &Harness) {
    let view = harness
        .credentials()
        .lock()
        .unwrap()
        .listing_version()
        .unwrap()
        .0
        .to_owned();
    crate::ACCOUNT_QUOTA
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .roster
        .as_mut()
        .unwrap()
        .view = view;
}

#[tokio::test]
async fn billing_choice_grants_the_live_second_key_once_and_replays_its_used_offer() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = unsettled::opted_in(&subject).await;
    let book = Book::default();
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(unsettled::wait(json!(450))),
            reserve(&book, Reply::Now(allow_with_limits())),
        ],
    )
    .await;
    let mut question = start(&subject, &runner).await;
    question["choice"] = unsettled::choice(ask(&runner, &question).await, Some(450));
    assert_uncommitted(&harness, &question);
    assert_extension(&trace(&owner)[1], &question, B);

    // Refunding the key the runner reported must not transfer the choice to it.
    // The request still names that refusal, even before Striatum records the
    // exclusion for this run.
    replacement_tests::credit(FIRST, NOW, NOW + 60_000, 500);
    let offer = assert_offer(ask(&runner, &question).await, B);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_extension(&calls[2], &question, B);
    assert_eq!(
        calls[1]["params"]["request_id"],
        calls[2]["params"]["request_id"]
    );
    assert_eq!(book.lock().unwrap().held.len(), 1);
    assert_eq!(exclusions(&harness), BTreeSet::from([FIRST.to_owned()]));

    let observed = answer(
        runner
            .call(
                "route.account_observe",
                &json!({
                    "event_id":"fixture-choice-offer-used", "kind":"admission_started",
                    "admission_id":RUN, "run_id":RUN, "served_account_id":offer["account"],
                    "credential_id":offer["credential_id"],
                }),
            )
            .await,
    );
    assert_eq!(observed["observation"]["bound"], true, "{observed}");
    let current = answer(runner.call("route.account_for", &request(RUN)).await);
    assert_eq!(current["account"]["credential_id"], B, "{current}");

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "used-billing-choice");
    let (active, _) = setup_with_harness(reopened, true, true).await;
    let runner = unsettled::opted_in(&active).await;
    let after =
        Provider::script_tracking_bindings(&active.harness(), owner_capabilities(), vec![]).await;
    assert_eq!(assert_offer(ask(&runner, &question).await, B), offer);
    assert_eq!(
        answer(runner.call("route.account_for", &request(RUN)).await),
        current
    );
    assert!(trace(&after).is_empty());
}

#[tokio::test]
async fn billing_choice_does_not_authorize_a_replacement_that_got_credit_later() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = unsettled::opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(unsettled::wait(json!(450))),
            Reply::Now(unsettled::wait(json!(550))),
        ],
    )
    .await;
    let mut question = start(&subject, &runner).await;
    publish(&subject, &[FIRST, B, C], Some(2.0)).await;
    match_balance_view(&harness);
    replacement_tests::credit(C, NOW, NOW + 60_000, 0);
    let old = unsettled::choice(ask(&runner, &question).await, Some(450));
    assert_extension(&trace(&owner)[1], &question, B);

    replacement_tests::credit(C, NOW + 1_000, NOW + 60_000, 500);
    let _later = crate::InjectedClock::set(NOW + 1_000);
    question["choice"] = old.clone();
    assert_eq!(
        unsettled::choice(ask(&runner, &question).await, Some(1000)),
        old
    );
    assert_eq!(trace(&owner).len(), 2);
    assert_uncommitted(&harness, &question);

    question.as_object_mut().unwrap().remove("choice");
    assert_ne!(
        unsettled::choice(ask(&runner, &question).await, Some(550)),
        old
    );
    assert_extension(&trace(&owner)[2], &question, C);
    assert_uncommitted(&harness, &question);
}
