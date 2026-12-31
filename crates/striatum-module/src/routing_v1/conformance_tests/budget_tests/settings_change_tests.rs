//! New settings that are saved while an admission waits for its spending
//! answer. The proposal it asked about came from the old ones.

use super::*;

const PROVIDER: &str = fixture::SUBSCRIPTION_PROVIDER;

fn output_limit(config: &mut Value, tokens: u64) {
    config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":tokens});
}

/// Ask for an admission and replace the settings before the Spending Tracker
/// answers with `verdict`. Any later call gets one of `then`.
async fn admit_across_a_change(
    subject: &KitSubject,
    runner: &Route,
    params: &Value,
    change: impl FnOnce(&mut Value),
    verdict: Value,
    then: Vec<Value>,
) -> ((FrameType, Value), Vec<Value>) {
    let _held_replies = HeldReplyTimeout::extend();
    let harness = subject.harness();
    let expects_release = then.iter().any(|answer| answer.get("released").is_some());
    let (answer, waiting) = tokio::sync::oneshot::channel();
    let mut replies = vec![Reply::Wait(waiting)];
    replies.extend(then.into_iter().map(Reply::Now));
    let owner = Provider::script(&harness, running_owner(), replies).await;
    let (reply, ()) = tokio::join!(runner.call("route.account_for", params), async {
        owner.received.notified().await;
        harness.replace_settings(change);
        answer.send(verdict).unwrap();
    });
    if expects_release {
        let records = harness
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        assert!(records.release_is_excluded(BUDGET_MODULE, HOLD));
        tokio::time::timeout(Duration::from_secs(30), async {
            while owner.calls.lock().unwrap().len() < 2 {
                owner.received.notified().await;
            }
        })
        .await
        .expect("committed cleanup did not send its release");
    }
    let calls = owner.calls.lock().unwrap().clone();
    (reply, calls)
}

#[tokio::test]
async fn an_admission_starts_again_and_keeps_the_hold_of_an_unchanged_question() {
    for legacy in [false, true] {
        let (subject, runner) = setup(true, true).await;
        subject
            .harness()
            .edit_config(|config| output_limit(config, 8_000));
        let mut params = request("fixture-same-question");
        if legacy {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let ((ty, answer), calls) = admit_across_a_change(
            &subject,
            &runner,
            &params,
            |config| output_limit(config, 4_000),
            allow(),
            vec![],
        )
        .await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {answer}");
        let result = &answer["result"];
        assert_eq!(result["limits"]["output_tokens"], 4_000, "{answer}");
        assert_eq!(result["budget_hold"]["hold_id"], HOLD, "{answer}");
        // The Spending Tracker answers a repeated request id with the same
        // hold, so asking twice would add nothing.
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(
            calls[0]["params"]["decision_id"], result["reason"]["decision_id"],
            "the Spending Tracker was told the decision that was made"
        );
    }
}

#[tokio::test]
async fn new_settings_that_cover_the_login_by_a_plan_give_the_hold_back() {
    let (subject, runner) = setup(true, true).await;
    let ((ty, answer), calls) = admit_across_a_change(
        &subject,
        &runner,
        &request("fixture-now-covered"),
        |config| config["providers"][PROVIDER]["subscription"] = json!(true),
        allow(),
        vec![json!({"released":true})],
    )
    .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["method"], "apikey");
    assert!(answer["result"].get("budget_hold").is_none(), "{answer}");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
}

/// The answer was about a login that the new settings no longer charge for.
#[tokio::test]
async fn a_refusal_from_before_the_new_settings_does_not_end_the_admission() {
    for (decision, then) in [
        (json!({"decision":"refuse","limit":limit()}), vec![]),
        (
            json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"}),
            vec![json!({"withdrawn":true})],
        ),
    ] {
        let (subject, runner) = setup(true, true).await;
        let id = "fixture-refused-then-covered";
        let withdrawn = then.len();
        let ((ty, answer), calls) = admit_across_a_change(
            &subject,
            &runner,
            &request(id),
            |config| config["providers"][PROVIDER]["subscription"] = json!(true),
            decision,
            then,
        )
        .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"].get("budget_hold").is_none(), "{answer}");
        assert_eq!(calls.len(), 1 + withdrawn, "{calls:?}");
        if withdrawn > 0 {
            assert_eq!(
                calls[1],
                json!({"method":"budget.withdraw","params":{"request_id":id}})
            );
        }
    }
}

/// The Spending Tracker would answer a second question under the same request
/// id with the first hold, without a look at the other login's limit.
#[tokio::test]
async fn new_settings_that_choose_another_login_end_the_admission() {
    let (subject, runner) = setup(true, false).await;
    let order = |config: &mut Value, accounts: [&str; 2]| {
        config["providers"][PROVIDER]["accounts"] = json!({"strategy":"ordered", "order":accounts});
    };
    subject
        .harness()
        .edit_config(|config| order(config, ["account-1", "account-2"]));
    let id = "fixture-other-login";
    let ((ty, answer), calls) = admit_across_a_change(
        &subject,
        &runner,
        &request(id),
        |config| order(config, ["account-2", "account-1"]),
        allow(),
        vec![json!({"released":true})],
    )
    .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .unwrap()
            .contains("login changed"),
        "{answer}"
    );
    no_admission(&subject, id);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["params"]["credential_id"], "credential-1");
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
}

#[tokio::test]
async fn a_reoffered_unused_hold_retries_its_lost_return() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = setup(true, false).await;
    let order = |config: &mut Value, accounts: [&str; 2]| {
        config["providers"][PROVIDER]["accounts"] = json!({"strategy":"ordered", "order":accounts});
    };
    let harness = subject.harness();
    harness.edit_config(|config| order(config, ["account-1", "account-2"]));
    let (verdict, waiting) = tokio::sync::oneshot::channel();
    let fresh = "fixture-fresh-after-return";
    let owner = Provider::script(
        &harness,
        running_owner(),
        vec![
            Reply::Wait(waiting),
            Reply::Refuse(subc_protocol::error_codes::ROUTE_BUSY),
            Reply::Now(allow()),
            Reply::Now(json!({"released":true})),
            Reply::Now(json!({"decision":"allow","hold_id":fresh,"hold_expires_at_ms":EXPIRES})),
        ],
    )
    .await;
    let id = "fixture-retry-lost-return";
    let params = request(id);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        harness.replace_settings(|config| order(config, ["account-2", "account-1"]));
        verdict.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    no_admission(&subject, id);
    let returned = json!({"method":"budget.release","params":{"hold_id":HOLD}});
    let calls = || owner.calls.lock().unwrap().clone();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let wake = owner.received.notified();
            if calls().len() >= 2 {
                break;
            }
            wake.await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls().get(1), Some(&returned), "initial cleanup");

    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    no_admission(&subject, id);
    assert_eq!(calls()[2]["params"]["request_id"], id);
    assert_eq!(calls().get(3), Some(&returned), "cleanup on reoffer");

    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], fresh);
    assert_eq!(calls().len(), 5);
}

#[tokio::test]
async fn an_admission_without_a_hold_asks_again_under_the_new_settings() {
    let (subject, runner) = setup(true, true).await;
    subject
        .harness()
        .edit_config(|config| output_limit(config, 8_000));
    let ((ty, answer), calls) = admit_across_a_change(
        &subject,
        &runner,
        &request("fixture-asked-again"),
        |config| output_limit(config, 4_000),
        json!({"decision":"allow"}),
        vec![allow()],
    )
    .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["limits"]["output_tokens"], 4_000);
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[0]["params"]["request_id"],
        calls[1]["params"]["request_id"]
    );
    assert_eq!(
        calls[1]["params"]["decision_id"],
        answer["result"]["reason"]["decision_id"]
    );
}

#[tokio::test]
async fn unused_release_marks_discarded_strict_allows_but_not_plain_reoffers() {
    let _held_replies = HeldReplyTimeout::extend();
    for caller_bearing in [false, true] {
        for strict in [true, false] {
            let (subject, _) = setup(true, false).await;
            let runner = strict_runner(&subject).await;
            let harness = subject.harness();
            let order = |config: &mut Value, accounts: [&str; 2]| {
                config["providers"][PROVIDER]["accounts"] =
                    json!({"strategy":"ordered", "order":accounts});
            };
            harness.edit_config(|config| order(config, ["account-1", "account-2"]));
            let (verdict, waiting) = tokio::sync::oneshot::channel();
            let mut replies = vec![Reply::Wait(waiting), Reply::Now(json!({"released":strict}))];
            if !strict {
                replies.extend([Reply::Now(allow()), Reply::Now(json!({"released":true}))]);
            }
            let owner = Provider::script(
                &harness,
                unused_release_owner(if strict {
                    strict_owner()
                } else {
                    running_owner()
                }),
                replies,
            )
            .await;
            let id = "fixture-discarded-placement";
            let params = on_account_surface(request(id), caller_bearing);
            let ((ty, answer), ()) =
                tokio::join!(runner.call("route.account_for", &params), async {
                    serial_search_tests::wait_for_calls(&owner, 1).await;
                    harness.replace_settings(|config| order(config, ["account-2", "account-1"]));
                    verdict.send(allow()).unwrap();
                });
            assert_eq!(ty, FrameType::Error, "{answer}");
            no_admission(&subject, id);
            serial_search_tests::wait_for_calls(&owner, 2).await;
            if !strict {
                let (ty, answer) = runner.call("route.account_for", &params).await;
                assert_eq!(ty, FrameType::Error, "{answer}");
                no_admission(&subject, id);
            }
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), if strict { 2 } else { 4 }, "{calls:?}");
            assert_eq!(
                calls[0]["params"].get("strict_placement"),
                strict.then_some(&Value::Bool(true))
            );
            assert_eq!(calls[0]["params"]["credential_id"], "credential-1");
            assert_eq!(calls[1], unused_release_body(strict));
            if !strict {
                assert_eq!(calls[2]["params"]["credential_id"], "credential-2");
                assert_eq!(calls[2]["params"]["request_id"], id);
                assert_eq!(calls[3], unused_release_body(false));
            }
        }
    }
}
