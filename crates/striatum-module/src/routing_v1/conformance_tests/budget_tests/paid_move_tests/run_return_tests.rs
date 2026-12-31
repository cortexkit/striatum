use super::recovered_hold_tests::{records, reopen, sees};
use super::*;

#[tokio::test]
async fn a_used_offer_leaves_the_reservation_to_settle_even_after_restart() {
    let (subject, _) = setup(true, false).await;
    let (runner, owner) = strict_pair(
        &subject,
        [no_hold(), no_hold(), allow()].map(Reply::Now).into(),
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    let offer = granted(&runner, Continue, &params).await;
    assert_eq!(calls(&owner).len(), 3);
    let (ty, answer) = runner
        .call(
            "route.account_observe",
            &json!({
                "kind":"admission_started", "event_id":"fixture-started-using-offer",
                "admission_id":RUN, "run_id":RUN, "served_account_id":offer["account"],
                "credential_id":offer["credential_id"],
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(
        answer["result"]["observation"]["effects"]
            .as_array()
            .unwrap()
            .iter()
            .any(|effect| effect
                .as_str()
                .is_some_and(|effect| effect.contains("continuation_used"))),
        "{answer}"
    );

    let (fresh, route) = reopen(&subject, false).await;
    let owner = recovered_hold_tests::owner(&fresh, BUDGET_MODULE, vec![]).await;
    finish(&route, RUN, "fixture-finished-after-taking-offer").await;
    assert!(calls(&owner).is_empty());
}

async fn vetoed_offer(
    subject: &KitSubject,
    runner: &Route,
    owner: &Provider,
    allow_paid: tokio::sync::oneshot::Sender<Value>,
) {
    let (first, params) = start(runner, Continue).await;
    assert!(first.get("budget_hold").is_none(), "{first}");
    let harness = subject.harness();
    // Let the paid question reach its issuer, but make the offer's grant write fail.
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_paid_offer BEFORE INSERT ON account_admission
         BEGIN SELECT RAISE(FAIL, 'fixture offer write failure'); END;",
            )
        })
        .unwrap();
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        sees(owner, 3).await;
        let asked = calls(owner);
        looks_for_hold(&asked[1]);
        checks_new_key(&asked[2], &first);
        allow_paid.send(allow()).unwrap();
    });
    assert_eq!(answer.0, FrameType::Error, "{answer:?}");
    harness
        .store()
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_paid_offer"))
        .unwrap();
    assert_eq!(records(subject).len(), 1);
    assert_eq!(records(subject)[0].hold_id.as_deref(), Some(HOLD));
    assert_eq!(releases(owner), 0);
}

#[tokio::test]
async fn ending_a_restored_run_does_not_return_its_recovered_paid_allow() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, false).await;
    let (allow_paid, waiting) = tokio::sync::oneshot::channel();
    let (runner, owner) = strict_pair(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
            Reply::Wait(waiting),
        ],
    )
    .await;
    vetoed_offer(&subject, &runner, &owner, allow_paid).await;

    let (fresh, route) = reopen(&subject, false).await;
    let wrong = recovered_hold_tests::owner(&fresh, "fixture-different-owner", vec![]).await;
    let owner =
        recovered_hold_tests::owner(&fresh, BUDGET_MODULE, vec![Reply::Now(has_released())]).await;
    assert_eq!(records(&fresh)[0].hold_id.as_deref(), Some(HOLD));
    finish(&route, RUN, "fixture-finished-after-veto-and-restart").await;
    finish(&route, RUN, "fixture-second-finish").await;
    assert!(calls(&owner).is_empty(), "{:?}", calls(&owner));
    assert!(calls(&wrong).is_empty());
}

#[tokio::test]
async fn returning_a_run_hold_blocks_a_reoffer_to_another_runner() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, false).await;
    let (allow_paid, waiting) = tokio::sync::oneshot::channel();
    let (reoffer, asked_again) = tokio::sync::oneshot::channel();
    let (release, releasing) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        unused_release_owner(strict_owner()),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
            Reply::Wait(waiting),
            Reply::Wait(asked_again),
            Reply::Wait(releasing),
        ],
    )
    .await;
    let runner = strict_runner(&subject).await;
    vetoed_offer(&subject, &runner, &owner, allow_paid).await;

    // Admission IDs are scoped to a runner in Routing, but the Tracker
    // matches the bare request ID. Its old hold can still be in the reply.
    let other = subject
        .harness()
        .bind(reserved(fixture::RUNNER_TWO), None)
        .await;
    let (checked, check) = tokio::sync::oneshot::channel();
    crate::account_selection::admission::after_roster_prepared(
        &format!("return-run-hold:{HOLD}"),
        move || checked.send(()).unwrap(),
    );
    let request = request(RUN);
    let mut second = std::pin::pin!(other.call("route.account_for", &request));
    tokio::select! {
        early = second.as_mut() => panic!("expected a pending verdict: {early:?}"),
        () = sees(&owner, 4) => {}
    }
    let asked = calls(&owner);
    assert_eq!(asked[2]["params"]["request_id"], RUN);
    assert_eq!(asked[3]["params"]["request_id"], RUN);
    let (answer, ()) = tokio::join!(
        async {
            check.await.unwrap();
            reoffer.send(allow()).unwrap();
            let answer = second.await;
            release.send(has_released()).unwrap();
            answer
        },
        finish(&runner, RUN, "fixture-finished-during-verdict"),
    );
    assert_eq!(releases(&owner), 1);
    assert_eq!(answer.0, FrameType::Error, "{}", answer.1);
    assert_eq!(
        answer.1["detail"]["cause"], "spending_owner_changed",
        "{}",
        answer.1
    );
}
