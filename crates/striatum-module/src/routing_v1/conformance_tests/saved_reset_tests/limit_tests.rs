//! The last percent, limits of single windows, and a provider that confirms a
//! limit only by refusing a request.

use super::*;

/// Accounts at `used` in one window, none of them refused.
async fn standing_at(accounts: &[&'static str], window: &str, used: f64) -> Rig {
    let rig = Rig::new(accounts).await;
    for account in accounts {
        rig.read(at(account, window, used));
    }
    rig
}

fn at(account: &'static str, window: &str, used: f64) -> Reading {
    let mut reading = Reading::new(account, NOW - 1_000, 20.0);
    let value = json!({"usedPercent":used});
    match window {
        "seven_day" => reading.week = value,
        "five_hour" => reading.five_hours = value,
        "model" => reading.model_week = Some(value),
        other => panic!("{other}"),
    }
    reading
}

#[tokio::test]
async fn work_uses_up_the_built_in_last_percent_first() {
    let _clock = crate::InjectedClock::set(NOW);
    for window in ["seven_day", "five_hour", "model"] {
        let mut rig = standing_at(&[FIRST], window, 99.4).await;
        if window != "model" {
            rig.switch("by_hand");
            refused(&rig.ask_id("by-hand").await);
            rig.switch("when_work_stops");
        }
        given(&rig.ask_id("work").await, FIRST);
        rig.no_question();
    }
}

#[tokio::test]
async fn a_set_weekly_reserve_keeps_its_percent_and_only_that() {
    let _clock = crate::InjectedClock::set(NOW);
    for (window, opens) in [("seven_day", false), ("five_hour", true), ("model", true)] {
        let mut rig = standing_at(&[FIRST], window, 99.4).await;
        // The same number as the built-in one, but a person wrote it down.
        rig.harness.edit_config(|config| {
            config["providers"][PROVIDER]["accounts"] = json!({"weekly_reserve_percent":1});
        });
        let reply = rig.ask_id("work").await;
        if opens {
            given(&reply, FIRST);
        } else {
            refused(&reply);
        }
        rig.no_question();
    }
}

#[tokio::test]
async fn without_a_saved_reset_the_last_percent_stays() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = standing_at(&[FIRST], "seven_day", 99.4).await;
    rig.read(Reading {
        saved: 0,
        ..at(FIRST, "seven_day", 99.4)
    });
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn a_five_hour_limit_and_a_models_week_are_asked_about() {
    let _clock = crate::InjectedClock::set(NOW);
    for (window, names) in [("five_hour", vec![]), ("model", vec!["haiku".to_owned()])] {
        let mut rig = Rig::new(&[FIRST]).await;
        if window == "five_hour" {
            rig.read(at(FIRST, window, 97.0));
            rig.use_up(FIRST, window).await;
        }
        rig.read(at(FIRST, window, 100.0));
        waits(&rig.ask_id("work").await);
        let asked = rig.question();
        assert_eq!(asked.question.model_window_ids, names);
        rig.answer(&asked, USED());
        let _reset = crate::InjectedClock::set(NOW + 10_000);
        rig.read(Reading {
            at: NOW + 9_000,
            ..at(FIRST, window, 0.0)
        });
        given(&rig.ask_id("work").await, FIRST);
    }
}

#[tokio::test]
async fn after_account_has_room_requests_find_out_and_the_next_question_helps() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = standing_at(&[FIRST, SECOND], "seven_day", 100.0).await;
    waits(&rig.ask_id("one").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));

    let let_through = rig.ask_id("one").await;
    assert_eq!(let_through.0, FrameType::Response, "{let_through:?}");
    let account = let_through.1["result"]["account"]["account_id"].clone();
    assert_eq!(account, FIRST);
    // One request per account; the others wait for what it finds out.
    given(&rig.ask_id("two").await, SECOND);
    waits(&rig.ask_id("three").await);
    rig.no_question();

    for (id, account) in [("one", FIRST), ("two", SECOND)] {
        rig.start(id).await;
        rig.refuse(id, account, "seven_day").await;
    }
    waits(&rig.ask_id("three").await);
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(FIRST, NOW + 9_000, 0.0));
    given(&rig.ask_id("three").await, FIRST);
}

#[tokio::test]
async fn at_limit_hard_floor_retry_returns_the_original_pool_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = standing_at(&[FIRST], "seven_day", 100.0).await;
    rig.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["floors"] =
            json!([{"window_minutes":10080,"remaining_percent":8.0}]);
    });
    let snapshot = json!({"accounts":1,"resets_at_ms":RESET,"limit_window":"seven_day"});

    rig.switch("by_hand");
    let baseline = rig.ask_id("without-retry").await;
    assert_eq!(baseline.0, FrameType::Error, "{baseline:?}");
    assert_eq!(baseline.1["detail"]["pool_reset"], snapshot, "{baseline:?}");
    rig.no_question();

    rig.switch("when_work_stops");
    waits(&rig.ask_id("with-retry").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    let reply = rig.ask_id("with-retry").await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "account_pool_reserve_limited", "{reply:?}");
    assert_eq!(reply.1["detail"]["pool_reset"], snapshot, "{reply:?}");
    assert_eq!(
        reply.1["detail"]["retry_after_s"], baseline.1["detail"]["retry_after_s"],
        "baseline: {baseline:?}; with retry: {reply:?}"
    );

    // The test must distinguish a rejected retry from never trying the account.
    let rows = rig.harness.store().account_decisions("serve", 10).unwrap();
    let returned_id = reply.1["detail"]["decision_id"].as_str().unwrap();
    let [retry, first, ..] = rows.as_slice() else {
        panic!("expected both allocator attempts: {rows:?}");
    };
    assert_eq!(first.decision_id, returned_id, "{rows:?}");
    assert_ne!(retry.decision_id, returned_id, "{rows:?}");
    assert_eq!(retry.admission_id.as_deref(), Some("with-retry"));
    assert_eq!(retry.code, "account_pool_reserve_limited", "{retry:?}");
    let decision: Value = serde_json::from_str(&retry.decision_json).unwrap();
    assert_eq!(
        decision["explanation"]["accounts"][0]["exclusions"],
        json!([{"reason":"quota_missing"},{"reason":"policy_floor"}]),
        "{decision}"
    );
    rig.no_question();
}

#[tokio::test]
async fn at_limit_retry_without_a_hard_floor_grants_the_account() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = standing_at(&[FIRST], "seven_day", 100.0).await;
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    given(&rig.ask_id("work").await, FIRST);
    rig.no_question();
}

#[tokio::test]
async fn a_hard_floor_on_a_second_window_stops_the_at_limit_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.read(Reading {
        five_hours: json!({"usedPercent":95.0}),
        ..at(FIRST, "seven_day", 100.0)
    });
    rig.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["floors"] =
            json!([{"window_minutes":300,"remaining_percent":8.0}]);
    });
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn an_account_that_was_refused_already_isnt_tried_again() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

/// Beside an account that was refused already, the request goes to the one that
/// nobody has tried.
#[tokio::test]
async fn a_request_is_let_through_past_an_account_that_was_refused() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST, SECOND]).await;
    rig.use_up_as_read(FIRST).await;
    rig.read(Reading::new(SECOND, NOW - 1_000, 100.0));
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    given(&rig.ask_id("work").await, SECOND);
    rig.no_question();
}

/// Such an account goes on at its limit and charges the bought credit.
#[tokio::test]
async fn an_account_with_open_credit_is_never_opened() {
    let _clock = crate::InjectedClock::set(NOW);
    for pool in ["credits", "extra_usage"] {
        for used in [99.5, 100.0] {
            let mut rig = Rig::new(&[FIRST]).await;
            rig.harness.edit_config(|config| {
                config["accounts"] = json!({"paid_credits":false});
            });
            rig.read(Reading {
                spend: json!([{"id":pool, "label":pool, "funding":"purchased",
                    "basis":"reported", "spendable":true,
                    "remaining":{"minor":2_500,"exponent":2,"unit":"USD"}}]),
                ..Reading::new(FIRST, NOW - 1_000, used)
            });
            let first = rig.ask_id("work").await;
            if used < 100.0 {
                refused(&first);
                rig.no_question();
                continue;
            }
            waits(&first);
            let asked = rig.question();
            rig.answer(&asked, NONE("account_has_room"));
            refused(&rig.ask_id("work").await);
            rig.no_question();
        }
    }
}
