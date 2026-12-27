//! A run that the spending limit stopped asks again while the Spending Tracker
//! doesn't answer. Its last answer holds until there is a new one, the run ends
//! or the limit's period is over.

use super::*;

const SILENT: Reply = Reply::Refuse("internal");

fn card() -> Value {
    json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})
}

fn refusal() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

async fn owner(subject: &KitSubject, answers: Vec<Reply>) -> Provider {
    Provider::script(&subject.harness(), running_owner(), answers).await
}

fn kept_answers() -> Vec<String> {
    crate::logging::take_operator_warnings()
        .into_iter()
        .filter(|line| line.contains("its last answer stays"))
        .collect()
}

#[tokio::test]
async fn no_answer_keeps_a_refusal_until_the_owner_allows_the_run() {
    for (case, before) in [
        ("an open card", vec![card()]),
        ("a declined card", vec![card(), refusal()]),
        ("a refusal without a card", vec![refusal()]),
    ] {
        let (subject, runner) = setup(true, true).await;
        let asked = before.len();
        let owner = owner(
            &subject,
            before
                .into_iter()
                .map(Reply::Now)
                .chain([SILENT, Reply::Never, Reply::Now(allow())])
                .collect(),
        )
        .await;
        let params = request("fixture-silent-owner");
        let mut last = Value::Null;
        for _ in 0..asked {
            last = runner.call("route.account_for", &params).await.1;
            owner.received.notified().await;
        }
        assert_eq!(last["code"], "spend_limit_reached", "{case}: {last}");
        assert!(kept_answers().is_empty(), "{case}");

        let unreadable = runner.call("route.account_for", &params).await;
        owner.received.notified().await;
        assert_eq!(unreadable, (FrameType::Error, last.clone()), "{case}");
        let (late, ()) = tokio::join!(
            runner.call("route.account_for", &params),
            owner.expire_verdict(),
        );
        assert_eq!(late, (FrameType::Error, last), "{case}");
        no_admission(&subject, "fixture-silent-owner");
        let logged = kept_answers();
        assert_eq!(logged.len(), 1, "{case}: once per run: {logged:?}");

        let (ty, admitted) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{case}: {admitted}");
        assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD, "{case}");
        assert_eq!(owner.calls.lock().unwrap().len(), asked + 3, "{case}");
    }
}

#[tokio::test]
async fn no_answer_projects_the_remembered_refusal_for_the_current_binding() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for first_reads in [false, true] {
        let (subject, old) = setup(true, true).await;
        let reader = bind_reader(
            &subject.harness(),
            fixture::RUNNER_ONE,
            &["causes/v1", "open-spend-limit/v1"],
        )
        .await;
        let mut total = limit();
        total["held_nanos"] = json!(600_000);
        let owner = owner(
            &subject,
            vec![
                Reply::Now(json!({"decision":"refuse", "limit":total})),
                Reply::Never,
            ],
        )
        .await;
        let id = "fixture-binding-silent-owner";
        let params = request(id);
        let expected = |reads| {
            let detail = if reads {
                json!({"limit":total,"causes":[{"code":"spending_limit","group":"limit",
                    "values":{"until":EXPIRES}}]})
            } else {
                json!({"limit":limit()})
            };
            (
                FrameType::Error,
                json!({"code":"spend_limit_reached",
                "message":"The configured spending limit was reached.", "detail":detail}),
            )
        };
        let (first, second) = if first_reads {
            (&reader, &old)
        } else {
            (&old, &reader)
        };
        assert_eq!(
            first.call("route.account_for", &params).await,
            expected(first_reads)
        );
        owner.received.notified().await;
        let (remembered, ()) = tokio::join!(
            second.call("route.account_for", &params),
            owner.expire_verdict(),
        );
        assert_eq!(remembered, expected(!first_reads));
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
        no_admission(&subject, id);
    }
}

#[tokio::test]
async fn no_answer_keeps_a_run_in_progress_waiting_for_its_paid_account() {
    for before in [card(), refusal()] {
        let (subject, runner) = setup(true, false).await;
        let _owner = owner(
            &subject,
            vec![
                Reply::Now(allow()),
                Reply::Now(before),
                SILENT,
                Reply::Now(allow()),
            ],
        )
        .await;
        let (_, mut params) = start_continuation(&runner, "fixture-silent-move").await;
        let mut answers = Vec::new();
        for selection in ["fixture-move-1", "fixture-move-2", "fixture-move-3"] {
            params["selection_id"] = json!(selection);
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            answers.push(answer["result"].clone());
        }
        assert_eq!(answers[0]["routing_code"], "spend_limit_reached");
        assert_eq!(answers[1], answers[0]);
        assert_eq!(answers[2]["kind"], "offer", "{}", answers[2]);
    }
}

#[tokio::test]
async fn a_refusal_doesnt_outlive_the_period_of_its_limit() {
    for carded in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let now = crate::now_ms();
        let mut before = if carded { card() } else { refusal() };
        before["limit"]["resets_at_ms"] = json!(now + 60_000);
        let _owner = owner(&subject, vec![Reply::Now(before), SILENT, SILENT]).await;
        let params = request("fixture-new-period");
        let (_, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
        let waiting = runner.call("route.account_for", &params).await;
        assert_eq!(waiting, (FrameType::Error, refused));

        let _later = crate::InjectedClock::set(now + 60_001);
        let (ty, admitted) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "carded {carded}: {admitted}");
        assert!(admitted["result"].get("budget_hold").is_none());
    }
}

/// The person said no to this run. That another key took over from the one they
/// were asked about doesn't change it.
#[tokio::test]
async fn no_answer_keeps_the_refusal_for_another_login() {
    let (subject, runner) = setup(true, false).await;
    let owner = owner(&subject, vec![Reply::Now(refusal()), SILENT]).await;
    let params = request("fixture-refused-then-moved");
    let refused = runner.call("route.account_for", &params).await;
    let asked = |index: usize| {
        owner.calls.lock().unwrap()[index]["params"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    withdraw_credential(&subject, &asked(0));
    assert_eq!(runner.call("route.account_for", &params).await, refused);
    assert_ne!(asked(0), asked(1));
}

#[tokio::test]
async fn the_end_of_a_run_forgets_its_refusal() {
    let (subject, runner) = setup(true, true).await;
    let _owner = owner(&subject, vec![Reply::Now(refusal()), SILENT]).await;
    let id = "fixture-ended-refusal";
    let (ty, _) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error);
    let (ty, released) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{released}");
    let (ty, first_again) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{first_again}");
}
