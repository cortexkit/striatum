//! A conversation can run on an account's bought credit, after its plan's
//! limit. Each of its requests is paid, so each one is checked, and it goes
//! back to a plan as soon as that costs no running work.

use super::*;

const CREDIT_ACCOUNT: &str = "account-1";
const FREE_ACCOUNT: &str = "account-2";

/// Other accounts of the fixture that can serve the model.
const USED_UP: [&str; 3] = ["account-4", "account-5", "account-6"];

/// The first account is used up and has credit, the second has used `other`,
/// and the rest are used up without credit.
fn readings(other: f64) {
    let now = crate::account_selection::now_ms();
    let stamp = |ms: i64| crate::account_selection::rfc3339(now + ms);
    let reading = |account: &str, used: f64| {
        json!({"provider":QUOTA_SOURCE,"apiProvider":fixture::SUBSCRIPTION_PROVIDER,
            "account":account,"source":"vault","fetchedAt":stamp(0),
            "usage":{"secondary":{"usedPercent":used,"windowMinutes":10_080,
                "resetsAt":stamp(259_200_000)}}})
    };
    let mut paid = reading(CREDIT_ACCOUNT, 100.0);
    paid["spend"] = json!([{"id":"credits","spendable":true,
        "remaining":{"minor":5_000,"exponent":2,"unit":"USD"}}]);
    let mut rows = vec![paid, reading(FREE_ACCOUNT, other)];
    rows.extend(USED_UP.map(|account| reading(account, 100.0)));
    account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        QUOTA_SOURCE,
        &serde_json::to_vec(&json!({"result":rows})).unwrap(),
        now,
    )
    .unwrap();
}

fn step(id: &str) -> Value {
    let mut params = request(id);
    params["conversation_key"] = json!("paid-chat");
    params
}

async fn placed(runner: &Route, id: &str) -> Value {
    let (ty, answer) = runner.call("route.account_for", &step(id)).await;
    assert_eq!(ty, FrameType::Response, "{id}: {answer}");
    answer["result"].clone()
}

async fn observe(runner: &Route, kind: &str, id: &str) {
    let (ty, answer) = runner
        .call(
            "route.account_observe",
            &json!({"kind":kind,"event_id":format!("{kind}-{id}"),"admission_id":id,"run_id":id}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

/// Both plans are used up, so a new conversation starts on credit.
async fn on_credit(answers: Vec<Option<Value>>) -> (KitSubject, Route, Provider) {
    let (subject, runner) = setup(false, false).await;
    let owner = Provider::register(&subject.harness(), running_owner(), answers).await;
    readings(100.0);
    let first = placed(&runner, "first-run").await;
    assert_eq!(first["account"]["account_id"], CREDIT_ACCOUNT, "{first}");
    assert_eq!(first["budget_hold"]["hold_id"], HOLD, "{first}");
    observe(&runner, "admission_started", "first-run").await;
    (subject, runner, owner)
}

#[tokio::test]
async fn every_request_of_a_running_conversation_on_credit_is_checked() {
    let (_subject, runner, owner) = on_credit(vec![Some(allow()), Some(allow())]).await;
    readings(10.0);
    let second = placed(&runner, "same-run").await;
    assert_eq!(second["account"]["account_id"], CREDIT_ACCOUNT, "{second}");
    assert_eq!(second["budget_hold"]["hold_id"], HOLD, "{second}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn the_next_run_leaves_credit_for_a_plan_with_room() {
    let (_subject, runner, owner) = on_credit(vec![Some(allow())]).await;
    readings(10.0);
    observe(&runner, "run_finished", "first-run").await;
    let next = placed(&runner, "next-run").await;
    assert_eq!(next["account"]["account_id"], FREE_ACCOUNT, "{next}");
    assert!(next.get("budget_hold").is_none(), "{next}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1, "a plan costs nothing");
}

/// The limit is reached in the middle of a run. A plan with room takes over;
/// without one the run stops at the limit.
#[tokio::test]
async fn a_refused_credit_moves_the_run_to_a_plan_before_it_stops() {
    let refuse = json!({"decision":"refuse","limit":limit()});
    let card = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
    for (answer, withdrawn) in [(refuse.clone(), false), (card, true)] {
        let mut answers = vec![Some(allow()), Some(answer)];
        if withdrawn {
            answers.push(Some(json!({"withdrawn":true})));
        }
        let (_subject, runner, owner) = on_credit(answers).await;
        readings(10.0);
        let moved = placed(&runner, "over-the-limit").await;
        assert_eq!(moved["account"]["account_id"], FREE_ACCOUNT, "{moved}");
        assert!(moved.get("budget_hold").is_none(), "{moved}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), if withdrawn { 3 } else { 2 }, "{calls:?}");
        if withdrawn {
            assert_eq!(calls[2]["method"], "budget.withdraw", "{calls:?}");
        }
    }
    let (subject, runner, _owner) = on_credit(vec![Some(allow()), Some(refuse)]).await;
    let (ty, stopped) = runner
        .call("route.account_for", &step("over-the-limit"))
        .await;
    assert_eq!(ty, FrameType::Error, "{stopped}");
    assert_eq!(stopped["code"], "spend_limit_reached", "{stopped}");
    no_admission(&subject, "over-the-limit");
}
