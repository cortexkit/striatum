use super::recovered_hold_tests::{records, reopen, sees};
use super::*;

#[tokio::test]
async fn an_unused_offer_with_no_hold_in_its_reply_leaves_the_return_to_routing() {
    for restart in [false, true] {
        let (subject, _) = setup(true, false).await;
        let (runner, owner) = strict_pair(
            &subject,
            [no_hold(), no_hold(), allow(), has_released()]
                .map(Reply::Now)
                .into(),
        )
        .await;
        let (first, params) = start(&runner, Continue).await;
        let offer = granted(&runner, Continue, &params).await;
        assert!(first.get("budget_hold").is_none(), "{first}");
        assert!(offer.get("budget_hold").is_none(), "{offer}");
        let asked = calls(&owner);
        assert_eq!(asked.len(), 3, "{asked:?}");
        looks_for_hold(&asked[1]);
        checks_new_key(&asked[2], &first);
        let (_subject, runner, owner) = if restart {
            let (fresh, route) = reopen(&subject, false).await;
            let owner = recovered_hold_tests::owner(
                &fresh,
                BUDGET_MODULE,
                vec![Reply::Now(has_released())],
            )
            .await;
            (fresh, route, owner)
        } else {
            (subject, runner, owner)
        };
        let prior = calls(&owner);
        assert_eq!(granted(&runner, Continue, &params).await, offer);
        assert_eq!(
            calls(&owner),
            prior,
            "replaying an offer must not spend again"
        );
        finish(&runner, RUN, "fixture-finished-without-taking-offer").await;
        assert_eq!(releases(&owner), 1, "restart={restart}");
    }
}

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
async fn an_unannounced_paid_allow_survives_restart_until_the_run_ends() {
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
    finish(&route, RUN, "fixture-finished-after-veto-and-restart").await;
    finish(&route, RUN, "fixture-second-finish").await;
    assert_eq!(releases(&owner), 1);
    assert!(calls(&wrong).is_empty());
}
