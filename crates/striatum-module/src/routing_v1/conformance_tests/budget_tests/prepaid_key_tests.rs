//! An API key whose granted balance is used up and that still holds credit a
//! person bought, on a computer without settings and with each form of
//! `purchased_credit_for`.

use super::super::new_customer_tests::{
    computer_with, customer, Customer, METERED, NOW, PLAN_BY_METHOD, RUNNER, WORKER,
};
use super::*;
use crate::settings_page::test_support_tests::{view, MODULE};
use cortexkit_role_routing::errors::Refusal;

const PROVIDER: &str = "deepseek";
const MODEL: &str = "deepseek-v4.1";
const KEY: &str = "apikey:deepseek";
const OTHER_TASK: &str = "prefrontal.sidekick";
const METERED_KEY: Customer = customer("DeepSeek key", PROVIDER, "apikey", PROVIDER, METERED);
const PLAN_KEY: Customer = customer(
    "DeepSeek key marked as covered by a plan",
    PROVIDER,
    "apikey",
    PROVIDER,
    PLAN_BY_METHOD,
);

fn pool(funding: &str, minor: i64) -> Value {
    json!({"id":funding, "label":funding, "funding":funding, "basis":"reported",
        "remaining":{"minor":minor, "exponent":2, "unit":"USD"}})
}

/// A computer with this key, whose latest reading names these balances.
fn computer(customer: &Customer, settings: Value, spend: Value) -> Arc<Harness> {
    let harness = unread_computer(customer, settings);
    publish(&harness, json!({"spend":spend}));
    harness
}

/// A computer with this key and no reading about it.
fn unread_computer(customer: &Customer, settings: Value) -> Arc<Harness> {
    let harness = computer_with(customer, |_| {});
    if !settings.is_null() {
        harness.edit_config(|config| *config = settings);
        let path = harness.config_path_for_test();
        let text = std::fs::read_to_string(&path).unwrap();
        crate::settings_page::hold(&path, MODULE, &view(1, Some(&text), None));
    }
    harness
}

/// The latest reading about the key, with these members.
fn publish(harness: &Harness, members: Value) {
    let mut entry = json!({"provider":PROVIDER, "apiProvider":PROVIDER, "credentialRef":KEY,
        "source":"apikey", "fetchedAt":crate::account_selection::rfc3339(NOW as i64)});
    entry
        .as_object_mut()
        .unwrap()
        .extend(members.as_object().unwrap().clone());
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(entry.clone()).unwrap()],
        refreshed_at_ms: NOW,
        available: true,
        ..Default::default()
    });
    answer(entry, NOW as i64);
}

/// What Usage Limits says about the key at this time.
fn answer(entry: Value, received_at_ms: i64) {
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        PROVIDER,
        &serde_json::to_vec(&json!({"result":[entry], "completeProviders":[PROVIDER]})).unwrap(),
        received_at_ms,
    )
    .unwrap();
}

async fn select(harness: &Arc<Harness>, task: &str, named: bool) -> (FrameType, Value) {
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let mut request = json!({"consumer":task, "requirements":{"iq":30}});
    if named {
        request["pin"] = json!(format!("{PROVIDER}/{MODEL}"));
    }
    caller.call("route.select", &request).await
}

/// The model that the settings page's simulation gives a job of this task.
async fn simulated(harness: &Arc<Harness>, task: &str) -> Value {
    let person = harness.bind(json!({"kind":"direct"}), None).await;
    let (_, page) = person.call("route.settings_page", &json!({})).await;
    let request = json!({"base":page["result"]["base"], "edits":[], "task":task, "iq":30, "eq":0});
    let (ty, reply) = person.call("route.settings_simulate", &request).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"]["pick"]["model"].clone()
}

async fn admit(harness: &Arc<Harness>, id: &str, selected: Option<&Value>) -> (FrameType, Value) {
    admit_on_surface(harness, id, selected, false).await
}

async fn admit_on_surface(
    harness: &Arc<Harness>,
    id: &str,
    selected: Option<&Value>,
    caller_bearing: bool,
) -> (FrameType, Value) {
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut request = json!({"provider":PROVIDER, "model":MODEL, "conversation_key":id,
        "admission_id":id, "initial_input_bytes":4096});
    if let Some(selected) = selected {
        request["decision_id"] = selected["result"]["decision_id"].clone();
    }
    if caller_bearing {
        request["caller"] = json!({"runner":RUNNER});
    }
    runner.call("route.account_for", &request).await
}

/// Select the named model and admit the run, and return what the Spending
/// Tracker was asked.
async fn run(harness: &Arc<Harness>, task: &str) -> Value {
    let owner = Provider::register(harness, running_owner(), vec![Some(allow())]).await;
    let (ty, selected) = select(harness, task, true).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert_eq!(
        selected["result"]["price"]["basis"], "metered",
        "{selected}"
    );
    let (ty, admitted) = admit(harness, "prepaid-run", Some(&selected)).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    assert_eq!(
        admitted["result"]["account"]["credential_id"], KEY,
        "{admitted}"
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        calls[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 0,
        "{calls:?}"
    );
    calls[0]["params"].clone()
}

/// Waiting doesn't help, so the refusal has no time and names the setting.
fn assert_withheld(case: &str, reply: &(FrameType, Value)) {
    let (ty, answer) = reply;
    assert_eq!(*ty, FrameType::Error, "{case}: {answer}");
    let refusal: Refusal = serde_json::from_value(answer.clone()).unwrap();
    assert_eq!(refusal.wait_until_ms(), None, "{case}: {answer}");
    assert!(
        refusal.message.contains("purchased_credit_for.deepseek"),
        "{case}: {answer}"
    );
    assert!(
        answer["detail"].get("paid_choice").is_none(),
        "{case}: {answer}"
    );
}

fn assert_exhausted(case: &str, reply: &(FrameType, Value)) {
    let (ty, answer) = reply;
    assert_eq!(*ty, FrameType::Error, "{case}: {answer}");
    assert_eq!(
        answer["detail"]["reason"], "quota_exhausted",
        "{case}: {answer}"
    );
    assert!(answer["detail"]["reset_at_ms"].is_u64(), "{case}: {answer}");
    assert!(
        !answer["message"]
            .as_str()
            .unwrap()
            .contains("purchased_credit_for"),
        "{case}: {answer}"
    );
}

#[tokio::test]
async fn bought_credit_is_ordinary_pay_per_use_money() {
    let _clock = crate::InjectedClock::set(NOW);
    for spend in [
        json!([pool("granted", 0), pool("purchased", 1_300)]),
        json!([pool("purchased", 1_300)]),
    ] {
        let harness = computer(&METERED_KEY, Value::Null, spend.clone());
        assert!(run(&harness, WORKER).await.get("card").is_none());

        // Without a name the person is asked first, as for every paid key.
        let (ty, unnamed) = select(&harness, WORKER, false).await;
        assert_eq!(ty, FrameType::Error, "{unnamed}");
        assert_eq!(
            unnamed["detail"]["paid_choice"],
            json!({"plans":[PROVIDER]}),
            "{unnamed}"
        );
        let person = harness.bind(json!({"kind":"direct"}), None).await;
        let (_, page) = person.call("route.settings_page", &json!({})).await;
        assert_eq!(
            page["result"]["paid_choice"]["plans"][0]["id"], PROVIDER,
            "{page}"
        );

        let allowed = json!({"providers":{PROVIDER:{"pin_only":false}}});
        let harness = computer(&METERED_KEY, allowed, spend);
        let (ty, unnamed) = select(&harness, WORKER, false).await;
        assert_eq!(ty, FrameType::Response, "{unnamed}");
        assert_eq!(
            simulated(&harness, WORKER).await,
            format!("{PROVIDER}/{MODEL}")
        );
        assert_eq!(
            unnamed["result"]["route"]["provider"], PROVIDER,
            "{unnamed}"
        );
    }
}

#[tokio::test]
async fn an_empty_list_keeps_bought_credit_from_everybody() {
    let _clock = crate::InjectedClock::set(NOW);
    for spend in [
        json!([pool("granted", 0), pool("purchased", 1_300)]),
        json!([pool("purchased", 1_300)]),
    ] {
        for automatic in [false, true] {
            let mut settings = json!({"purchased_credit_for":{PROVIDER:[]}});
            if automatic {
                settings["providers"] = json!({PROVIDER:{"pin_only":false}});
            }
            let harness = computer(&METERED_KEY, settings, spend.clone());
            assert_withheld("named", &select(&harness, WORKER, true).await);
            assert_withheld("unnamed", &select(&harness, WORKER, false).await);
            assert_eq!(simulated(&harness, WORKER).await, Value::Null);
            let bare = admit(&harness, "prepaid-bare", None).await;
            assert_withheld("a run without a decision", &bare);
            assert_eq!(bare.1["code"], "account_pool_exhausted", "{}", bare.1);
        }
    }
    // What was granted is still there for everybody.
    let harness = computer(
        &METERED_KEY,
        json!({"purchased_credit_for":{PROVIDER:[]}}),
        json!([pool("granted", 500), pool("purchased", 1_300)]),
    );
    run(&harness, WORKER).await;
}

#[tokio::test]
async fn a_list_lets_only_its_tasks_spend_bought_credit_and_only_by_name() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = computer(
        &METERED_KEY,
        json!({"purchased_credit_for":{PROVIDER:[WORKER]}, "providers":{PROVIDER:{"pin_only":false}}}),
        json!([pool("granted", 0), pool("purchased", 1_300)]),
    );
    assert_eq!(run(&harness, WORKER).await["card"], "never");
    assert_withheld("listed, unnamed", &select(&harness, WORKER, false).await);
    assert_withheld("unlisted", &select(&harness, OTHER_TASK, true).await);
    assert_withheld("no task", &admit(&harness, "prepaid-bare", None).await);
}

#[tokio::test]
async fn a_key_without_any_balance_is_used_up_whatever_the_setting() {
    let _clock = crate::InjectedClock::set(NOW);
    for settings in [
        Value::Null,
        json!({"purchased_credit_for":{PROVIDER:[]}}),
        json!({"purchased_credit_for":{PROVIDER:[WORKER]}}),
    ] {
        let spend = json!([pool("granted", 0), pool("purchased", 0)]);
        let harness = computer(&METERED_KEY, settings.clone(), spend);
        assert_exhausted(&settings.to_string(), &select(&harness, WORKER, true).await);
    }
}

/// Nobody asks the Spending Tracker about a plan's key, and tasks pick it by
/// themselves. So its bought credit stays closed, and whoever may still spend it
/// asks first.
#[tokio::test]
async fn a_plans_key_never_spends_bought_credit_unasked() {
    let _clock = crate::InjectedClock::set(NOW);
    let spend = || json!([pool("granted", 0), pool("purchased", 1_300)]);
    let harness = computer(&PLAN_KEY, Value::Null, spend());
    assert_exhausted("named", &select(&harness, WORKER, true).await);
    let (ty, unnamed) = select(&harness, WORKER, false).await;
    assert_eq!(ty, FrameType::Error, "{unnamed}");
    // A direct run is admitted as before, but not without the question.
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (ty, direct) = admit(&harness, "prepaid-direct", None).await;
    assert_eq!(ty, FrameType::Response, "{direct}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);

    let listed = json!({"purchased_credit_for":{PROVIDER:[WORKER]}});
    let harness = computer(&PLAN_KEY, listed, spend());
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (ty, selected) = select(&harness, WORKER, true).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let (ty, admitted) = admit(&harness, "prepaid-listed", Some(&selected)).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["params"]["card"], "never", "{calls:?}");

    // While the plan pays, nobody is asked.
    let harness = computer(
        &PLAN_KEY,
        Value::Null,
        json!([pool("granted", 500), pool("purchased", 1_300)]),
    );
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    let (ty, direct) = admit(&harness, "prepaid-granted", None).await;
    assert_eq!(ty, FrameType::Response, "{direct}");
    assert!(owner.calls.lock().unwrap().is_empty());
}

/// The balance is how a key pays, not an extra on top of a plan. So its answer
/// has no such mark, also where a plan pays for the key's other work.
#[tokio::test]
async fn a_keys_bought_credit_is_not_marked_as_an_extra() {
    for caller_bearing in [false, true] {
        check_bought_credit(caller_bearing).await;
    }
}

async fn check_bought_credit(caller_bearing: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    for customer in [&METERED_KEY, &PLAN_KEY] {
        let harness = computer(
            customer,
            Value::Null,
            json!([pool("granted", 0), pool("purchased", 1_300)]),
        );
        let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        let (ty, admitted) =
            admit_on_surface(&harness, "prepaid-unmarked", None, caller_bearing).await;
        assert_eq!(ty, FrameType::Response, "{admitted}");
        assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD);
        assert!(
            admitted["result"].get("paid_credits").is_none(),
            "{admitted}"
        );
        assert_eq!(owner.calls.lock().unwrap().len(), 1);
    }
}

/// A plan's window beside a bought balance pays first, but only while it has
/// room. Without a look at that, the bought balance pays unasked.
#[tokio::test]
async fn a_plans_full_window_leaves_the_bill_to_bought_credit() {
    let _clock = crate::InjectedClock::set(NOW);
    let reset = NOW + 3_600_000;
    let reading = |used: f64| {
        json!({"spend":[pool("purchased", 1_300)],
            "usage":{"primary":{"usedPercent":used, "windowMinutes":300,
                "resetsAt":crate::account_selection::rfc3339(reset as i64)}}})
    };
    let step = |id: &str| {
        json!({"provider":PROVIDER, "model":MODEL, "conversation_key":"plan-chat",
            "admission_id":id, "initial_input_bytes":4096})
    };
    for closed in [false, true] {
        let settings = if closed {
            json!({"purchased_credit_for":{PROVIDER:[]}})
        } else {
            Value::Null
        };
        let harness = unread_computer(&PLAN_KEY, settings);
        let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        publish(&harness, reading(10.0));
        let (ty, first) = runner.call("route.account_for", &step("chat-1")).await;
        assert_eq!(ty, FrameType::Response, "{first}");
        assert!(owner.calls.lock().unwrap().is_empty(), "the plan pays");

        publish(&harness, reading(100.0));
        let (ty, next) = runner.call("route.account_for", &step("chat-2")).await;
        if closed {
            assert_eq!(ty, FrameType::Error, "{next}");
            assert_eq!(next["code"], "account_pool_exhausted", "{next}");
            assert_eq!(next["detail"]["reset_at_ms"], reset, "{next}");
            assert!(
                next["message"]
                    .as_str()
                    .unwrap()
                    .contains("purchased_credit_for.deepseek"),
                "{next}"
            );
            assert_exhausted("named", &select(&harness, WORKER, true).await);
        } else {
            assert_eq!(ty, FrameType::Response, "{next}");
            assert_eq!(next["result"]["budget_hold"]["hold_id"], HOLD, "{next}");
        }
        assert_eq!(owner.calls.lock().unwrap().len(), usize::from(!closed));
    }
}

#[tokio::test]
async fn withheld_credit_plan_reset_does_not_end_a_standing_quota_fence() {
    let _clock = crate::InjectedClock::set(NOW);
    let plan_reset = NOW + 120_000;
    let fence_reset = NOW + 3_600_000;
    let settings = json!({"purchased_credit_for":{PROVIDER:[]}});
    let reading = |used| {
        json!({"spend":[pool("purchased", 1_300)],
            "usage":{"primary":{"usedPercent":used, "windowMinutes":300,
                "resetsAt":crate::account_selection::rfc3339(plan_reset as i64)}}})
    };
    for standing_fence in [false, true] {
        let harness = unread_computer(&PLAN_KEY, settings.clone());
        let runner = harness.bind(reserved(RUNNER), None).await;
        publish(&harness, reading(10.0));
        let (ty, open) = admit(&harness, "plan-before-limit", None).await;
        assert_eq!(ty, FrameType::Response, "{open}");
        assert_eq!(open["result"]["account"]["credential_id"], KEY);

        if standing_fence {
            // The provider independently closes a window absent from the poll.
            let (ty, observed) = runner.call("route.account_observe", &json!({
                "event_id":"weekly-limit", "kind":"account_limit_exhausted",
                "admission_id":"plan-before-limit", "limit_window":"seven_day",
                "observed_at_ms":NOW, "resets_at_ms":fence_reset, "resets_at_source":"header"
            })).await;
            assert_eq!(ty, FrameType::Response, "{observed}");
            assert_eq!(
                observed["result"]["observation"]["bound"], true,
                "{observed}"
            );
            let fences = harness
                .store()
                .account_read(|tx| tx.active_fences(PROVIDER))
                .unwrap();
            assert_eq!(fences.len(), 1, "{observed}");
        }

        publish(&harness, reading(100.0));
        let (ty, withheld) = admit(&harness, "plan-full", None).await;
        assert_eq!(ty, FrameType::Error, "{withheld}");
        assert_eq!(withheld["code"], "account_pool_exhausted", "{withheld}");
        assert_eq!(
            withheld["detail"]["exclusions"][0]["reason"], "bought_credit_withheld",
            "{withheld}"
        );
        assert_eq!(withheld["detail"]["reset_at_ms"], plan_reset, "{withheld}");

        let _later = crate::InjectedClock::set(plan_reset + 1);
        let (ty, after_plan_reset) = admit(&harness, "plan-reset", None).await;
        let display = &withheld["detail"]["pool_reset"];
        if !standing_fence {
            assert_eq!(ty, FrameType::Response, "{after_plan_reset}");
            assert_eq!(after_plan_reset["result"]["account"]["credential_id"], KEY);
            assert_eq!(
                display,
                &json!({"accounts":1, "limit_window":"five_hour",
                "resets_at_ms":plan_reset}),
                "{withheld}"
            );
            continue;
        }
        assert_eq!(ty, FrameType::Error, "{after_plan_reset}");
        assert_eq!(
            after_plan_reset["code"], "account_pool_exhausted",
            "{after_plan_reset}"
        );
        assert_eq!(
            after_plan_reset["detail"]["exclusions"][0]["reason"], "confirmed_fence",
            "{after_plan_reset}"
        );
        let weekly = json!({"accounts":1, "limit_window":"seven_day", "resets_at_ms":fence_reset});
        assert_eq!(
            display, &weekly,
            "before: {withheld}; after plan reset: {after_plan_reset}"
        );
        assert_eq!(
            after_plan_reset["detail"]["pool_reset"], weekly,
            "{after_plan_reset}"
        );
    }
}

fn assert_unread(case: &str, reply: &(FrameType, Value)) {
    assert_withheld(case, reply);
    let message = reply.1["message"].as_str().unwrap();
    assert!(message.contains("has no reading"), "{case}: {}", reply.1);
    let detail = &reply.1["detail"];
    let named = if detail["exclusions"].is_array() {
        &detail["exclusions"][0]
    } else {
        detail
    };
    assert_eq!(named["quota"], "unknown", "{case}: {}", reply.1);
}

/// Nobody can tell whether bought credit would pay, so the setting that keeps
/// it closes the key, and the refusal says what is missing.
#[tokio::test]
async fn balances_that_nobody_read_count_as_bought_where_a_setting_keeps_them() {
    let _clock = crate::InjectedClock::set(NOW);
    let unstated = json!({"id":"purchased", "label":"purchased", "funding":"purchased",
        "basis":"unstated"});
    for spend in [None, Some(json!([unstated]))] {
        let computer = |customer: &Customer, settings: Value| {
            let harness = unread_computer(customer, settings);
            if let Some(spend) = &spend {
                publish(&harness, json!({"spend":spend}));
            }
            harness
        };
        for customer in [&METERED_KEY, &PLAN_KEY] {
            let settings = json!({"purchased_credit_for":{PROVIDER:[]},
                "providers":{PROVIDER:{"pin_only":false}}});
            let harness = computer(customer, settings);
            assert_unread("named", &select(&harness, WORKER, true).await);
            assert_unread("unnamed", &select(&harness, WORKER, false).await);
            assert_eq!(simulated(&harness, WORKER).await, Value::Null);
            let bare = admit(&harness, "prepaid-bare", None).await;
            assert_unread("a run without a decision", &bare);
        }
        let listed = json!({"purchased_credit_for":{PROVIDER:[WORKER]}});
        let harness = computer(&METERED_KEY, listed.clone());
        assert_eq!(run(&harness, WORKER).await["card"], "never");
        // A plan pays for this key, but perhaps not for this run.
        let harness = computer(&PLAN_KEY, listed);
        let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        let (ty, selected) = select(&harness, WORKER, true).await;
        assert_eq!(ty, FrameType::Response, "{selected}");
        let (ty, admitted) = admit(&harness, "prepaid-listed", Some(&selected)).await;
        assert_eq!(ty, FrameType::Response, "{admitted}");
        assert_eq!(owner.calls.lock().unwrap().len(), 1);

        // Without the setting a missing reading changes nothing.
        run(&computer(&METERED_KEY, Value::Null), WORKER).await;
        let harness = computer(&PLAN_KEY, Value::Null);
        let owner = Provider::register(&harness, running_owner(), vec![]).await;
        let (ty, direct) = admit(&harness, "prepaid-direct", None).await;
        assert_eq!(ty, FrameType::Response, "{direct}");
        assert!(owner.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_failed_reading_keeps_the_last_balances_as_long_as_windows() {
    let _clock = crate::InjectedClock::set(NOW);
    let failed = || {
        json!({"provider":PROVIDER, "apiProvider":PROVIDER, "credentialRef":KEY,
            "source":"apikey", "error":"the answer can't be read", "errorClass":"decode_failed"})
    };
    let minutes = |minutes: i64| NOW as i64 + minutes * 60_000;
    let settings = json!({"purchased_credit_for":{PROVIDER:[]}});
    let harness = computer(
        &METERED_KEY,
        settings.clone(),
        json!([pool("granted", 500), pool("purchased", 1_300)]),
    );
    answer(failed(), minutes(1));
    run(&harness, WORKER).await;
    answer(failed(), minutes(31));
    assert_unread("later", &admit(&harness, "prepaid-late", None).await);

    let harness = computer(&METERED_KEY, settings, json!([pool("purchased", 1_300)]));
    answer(failed(), minutes(1));
    let bare = admit(&harness, "prepaid-bare", None).await;
    assert_withheld("only bought credit", &bare);
    let exclusion = &bare.1["detail"]["exclusions"][0];
    assert_eq!(exclusion["reason"], "bought_credit_withheld", "{}", bare.1);
    assert!(exclusion.get("quota").is_none(), "{}", bare.1);
}

/// A panel picks its models itself, so it follows the rule for requests that
/// name none. A model it leaves out for its bought credit is explained like a
/// refused request.
#[tokio::test]
async fn a_panel_spends_bought_credit_only_where_tasks_may_pick_the_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let allowed = json!({PROVIDER:{"pin_only":false}});
    for (settings, seated) in [
        (Value::Null, false),
        (json!({"providers":allowed}), true),
        (
            json!({"providers":allowed, "purchased_credit_for":{PROVIDER:[]}}),
            false,
        ),
        (
            json!({"providers":allowed, "purchased_credit_for":{PROVIDER:[WORKER]}}),
            false,
        ),
    ] {
        let harness = computer(
            &METERED_KEY,
            settings.clone(),
            json!([pool("granted", 0), pool("purchased", 1_300)]),
        );
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let (_, reply) = caller
            .call(
                "route.select_panel",
                &json!({"class":"audit", "consumer":WORKER}),
            )
            .await;
        let seats = reply["result"]["seats"].as_array().unwrap();
        assert_eq!(!seats.is_empty(), seated, "{settings}: {reply}");
        if settings.get("purchased_credit_for").is_some() {
            let cause = reply["result"]["shortfall"]["detail"]["causes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|cause| cause["model"] == format!("{PROVIDER}/{MODEL}"))
                .unwrap();
            assert_eq!(cause["reason"], "quota_exhausted", "{reply}");
            assert!(cause.get("reset_at_ms").is_none(), "{reply}");
            assert!(
                cause["detail"]
                    .as_str()
                    .unwrap()
                    .contains("purchased_credit_for.deepseek"),
                "{reply}"
            );
        }
    }
}
