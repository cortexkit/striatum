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
pub(super) fn readings(other: f64) {
    readings_from(other, 0, false);
}

/// The same from an earlier time, or marked as a value from before a failure.
fn readings_from(other: f64, age_ms: i64, stale: bool) {
    readings_with_plan(other, age_ms, stale, None);
}

fn readings_with_plan(other: f64, age_ms: i64, stale: bool, plan_with_room: Option<&str>) {
    let now = crate::account_selection::now_ms();
    let stamp = |ms: i64| crate::account_selection::rfc3339(now + ms);
    let reading = |account: &str, used: f64| {
        let mut reading = json!({"provider":QUOTA_SOURCE,"apiProvider":fixture::SUBSCRIPTION_PROVIDER,
            "account":account,"source":"vault","fetchedAt":stamp(-age_ms),
            "usage":{"secondary":{"usedPercent":used,"windowMinutes":10_080,
                "resetsAt":stamp(259_200_000)}}});
        if stale {
            reading["stale"] = json!({"since":stamp(-age_ms), "class":"upstream_failed"});
        }
        reading
    };
    let used = |account, default| {
        if plan_with_room == Some(account) {
            10.0
        } else {
            default
        }
    };
    let mut paid = reading(CREDIT_ACCOUNT, used(CREDIT_ACCOUNT, 100.0));
    paid["spend"] = json!([{"id":"credits","spendable":true,
        "remaining":{"minor":5_000,"exponent":2,"unit":"USD"}}]);
    let mut rows = vec![paid, reading(FREE_ACCOUNT, other)];
    rows.extend(USED_UP.map(|account| reading(account, used(account, 100.0))));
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

/// How old the balance is says nothing about whether the provider still
/// charges it: the used-up window beside it is proof until its reset.
#[tokio::test]
async fn a_conversation_on_credit_is_checked_also_on_an_older_reading() {
    for (case, age_ms, stale, module_absent) in [
        ("16 minutes old", 16 * 60_000, false, false),
        ("marked as an older value", 0, true, false),
        ("Usage Limits is gone", 60 * 60_000, false, true),
    ] {
        let (_subject, runner, owner) = on_credit(vec![Some(allow()), Some(allow())]).await;
        readings_from(100.0, age_ms, stale);
        if module_absent {
            let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
            quota.source.observe_catalog(false);
        }
        let second = placed(&runner, "same-run").await;
        assert_eq!(second["account"]["account_id"], CREDIT_ACCOUNT, "{case}");
        assert_eq!(second["budget_hold"]["hold_id"], HOLD, "{case}: {second}");
        assert_eq!(owner.calls.lock().unwrap().len(), 2, "{case}");
    }
}

/// The provider doesn't refuse such a conversation, it charges it. So the
/// setting has to end it, but never in the middle of a run.
#[tokio::test]
async fn without_paid_credits_the_next_run_leaves_the_account_or_waits_for_the_plan() {
    let credit_off = |subject: &KitSubject| {
        subject
            .harness()
            .edit_config(|config| config["accounts"]["paid_credits"] = json!(false));
    };
    let (subject, runner, owner) = on_credit(vec![Some(allow()), Some(allow())]).await;
    credit_off(&subject);
    let same = placed(&runner, "same-run").await;
    assert_eq!(same["account"]["account_id"], CREDIT_ACCOUNT, "{same}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    observe(&runner, "run_finished", "first-run").await;
    observe(&runner, "run_finished", "same-run").await;
    let (ty, refused) = runner.call("route.account_for", &step("next-run")).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    let (_, new_work) = runner.call("route.account_for", &request("new-work")).await;
    assert_eq!(refused["code"], "account_pool_reserve_limited", "{refused}");
    assert_eq!(refused["code"], new_work["code"], "{new_work}");
    assert_eq!(
        refused["detail"]["retry_after_s"], new_work["detail"]["retry_after_s"],
        "{refused} {new_work}"
    );
    assert!(refused["detail"]["reset_at_ms"].is_u64(), "{refused}");

    readings(10.0);
    let moved = placed(&runner, "moved-run").await;
    assert_eq!(moved["account"]["account_id"], FREE_ACCOUNT, "{moved}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2, "a plan costs nothing");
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

#[tokio::test]
async fn a_credit_wait_does_not_move_to_a_plan_with_room() {
    use super::first_wait_tests::{choice, opted_in, wait};

    let (subject, _) = setup(false, false).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![Reply::Now(allow()), Reply::Now(wait(json!(1731)))],
    )
    .await;
    readings(100.0);
    let first = placed(&runner, "first-run").await;
    assert_eq!(first["account"]["account_id"], CREDIT_ACCOUNT, "{first}");
    observe(&runner, "admission_started", "first-run").await;
    readings(10.0);
    let id = "fixture-credit-deferred";
    choice(
        runner.call("route.account_for", &step(id)).await,
        Some(1731),
    );
    no_admission(&subject, id);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[1]["params"]["credential_id"],
        first["account"]["credential_id"]
    );
}

#[tokio::test]
async fn credit_outage_tries_plans_even_after_the_verdict_deadline() {
    use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};

    #[derive(Clone, Copy)]
    enum Outage {
        Disconnected,
        Stopped,
        Timeout,
    }
    use Outage::*;
    for (outage, plan_room) in [Disconnected, Stopped, Timeout]
        .into_iter()
        .flat_map(|outage| [false, true].map(|room| (outage, room)))
    {
        let (subject, _) = setup(false, false).await;
        let runner = opted_in(&subject, true).await;
        let owner = Provider::script_with_binding_trace(
            &subject.harness(),
            capable(),
            vec![Reply::Now(allow()), Reply::Never],
            Some(BindingTrace::default()),
        )
        .await;
        readings(100.0);
        let first = placed(&runner, "first-run").await;
        assert_eq!(first["account"]["account_id"], CREDIT_ACCOUNT, "{first}");
        observe(&runner, "admission_started", "first-run").await;
        readings(if plan_room { 10.0 } else { 100.0 });

        let params = step("after-credit-wait");
        let answer = if matches!(outage, Timeout) {
            // Consume the notification for the first, already answered call.
            owner.received.notified().await;
            let (answer, ()) = tokio::join!(
                runner.call("route.account_for", &params),
                owner.expire_verdict()
            );
            answer
        } else {
            if matches!(outage, Stopped) {
                let mut stopped = capable();
                stopped[0]["state"] = json!("stopped");
                tracked(&subject).observe_catalog(&stopped, Some(true), &owner.consumer);
            } else {
                tracked(&subject).clear_consumer();
            }
            runner.call("route.account_for", &params).await
        };
        if plan_room {
            assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
            assert_eq!(
                answer.1["result"]["account"]["account_id"], FREE_ACCOUNT,
                "{}",
                answer.1
            );
            assert!(
                answer.1["result"].get("budget_hold").is_none(),
                "{}",
                answer.1
            );
        } else {
            assert_wait(answer);
            no_admission(&subject, "after-credit-wait");
        }
        assert_eq!(
            owner.calls.lock().unwrap().len(),
            if matches!(outage, Timeout) { 2 } else { 1 }
        );
    }
}

#[tokio::test]
async fn credit_outage_does_not_try_plans_during_a_continuation() {
    use super::wait_answer_tests::{assert_wait, capable, opted_in};

    let (subject, _) = setup(false, false).await;
    let runner = opted_in(&subject, true).await;
    let (owner_replies, pending) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Wait(pending)],
    )
    .await;
    readings(10.0);
    let (first, params) = start_continuation(&runner, "fixture-credit-continuation").await;
    assert_eq!(first["account"]["account_id"], FREE_ACCOUNT, "{first}");
    assert!(first.get("budget_hold").is_none());

    // The only alternative uses credit until another plan becomes available
    // during the spending check.
    readings(100.0);
    let plan_account = CREDIT_ACCOUNT;
    let checking = runner.call("route.account_for", &params);
    tokio::pin!(checking);
    tokio::select! {
        answer = &mut checking => panic!("continuation did not ask about credit: {answer:?}"),
        () = owner.received.notified() => {}
    }
    readings_with_plan(100.0, 0, false, Some(plan_account));
    owner_replies.send(json!({"invalid":"verdict"})).unwrap();
    assert_wait(checking.await);

    // The runner can ask again with the same selection; no second owner call
    // is needed now that the ordinary allocation finds a plan.
    let (ty, offered) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{offered}");
    assert_eq!(offered["result"]["kind"], "offer", "{offered}");
    assert_eq!(offered["result"]["account"], plan_account, "{offered}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}
