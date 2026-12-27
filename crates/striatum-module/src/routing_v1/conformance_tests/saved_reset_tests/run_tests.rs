//! In the middle of a run: `route.account_for` with `mode: continue`, and with
//! it `route.account_continue`, including the run's own account.

use super::*;

/// A run on the first account whose provider has just reported its limit.
async fn paused(accounts: &[&'static str], window: &str) -> (Rig, Value) {
    let rig = Rig::new(accounts).await;
    for account in &accounts[1..] {
        rig.use_up_as_read(account).await;
    }
    let admitted = rig.ask_id("run").await;
    given(&admitted, FIRST);
    rig.start("run").await;
    rig.read(match window {
        "five_hour" => Reading {
            five_hours: json!({"usedPercent":97.0}),
            ..Reading::new(FIRST, NOW - 1_000, 20.0)
        },
        _ => Reading::new(FIRST, NOW - 1_000, 97.0),
    });
    let request = json!({"mode":"continue","run_id":"run","admission_id":"run",
        "conversation_key":"run","selection_id":"selection-0",
        "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],
        "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
            "limit_window":window,"observed_at_ms":NOW,"resets_at_ms":RESET}});
    (rig, request)
}

async fn next(rig: &Rig, request: &mut Value, number: u32) -> Value {
    request["selection_id"] = json!(format!("selection-{number}"));
    result(rig.ask(request).await)
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

fn holds_for_a_reset(answer: &Value) {
    let mut legacy = answer.clone();
    let entries = legacy["detail"]
        .as_object_mut()
        .unwrap()
        .remove("causes")
        .unwrap();
    assert_eq!(
        entries,
        json!([{"code":"reset_in_progress","group":"wait"}])
    );
    let parsed: cortexkit_causes::Causes = serde_json::from_value(entries).unwrap();
    parsed.first().check().unwrap();
    crate::causes::registered_list()
        .allows(parsed.first())
        .unwrap();
    assert!(parsed.first().started.is_none());
    assert_eq!(
        legacy,
        json!({"kind":"hold", "routing_code":"account_pool_exhausted",
            "detail":{"waiting_for":"saved_reset"}, "until_ms":crate::now_ms() + 5_000})
    );
}

fn holds_long(answer: &Value) {
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
    assert!(
        answer["until_ms"].as_u64().unwrap() >= NOW + HOUR,
        "{answer}"
    );
    assert_eq!(answer["detail"]["limit_window"], "seven_day", "{answer}");
}

fn offers(answer: &Value, account: &str) {
    assert_eq!(answer["kind"], "offer", "{answer}");
    assert_eq!(answer["account"], account, "{answer}");
}

#[tokio::test]
async fn a_run_waits_for_its_only_account_and_goes_on_there() {
    let _clock = crate::InjectedClock::set(NOW);
    for (window, five_hours) in [("seven_day", 10.0), ("five_hour", 0.0)] {
        let (mut rig, mut request) = paused(&[FIRST], window).await;
        holds_for_a_reset(&next(&rig, &mut request, 1).await);
        let asked = rig.question();
        assert_eq!(asked.question.credential_refs, [credential(FIRST)]);
        rig.answer(&asked, USED());
        let _later = crate::InjectedClock::set(NOW + 5_000);
        holds_for_a_reset(&next(&rig, &mut request, 2).await);
        rig.no_question();
        let _reset = crate::InjectedClock::set(NOW + 10_000);
        rig.read(Reading {
            five_hours: json!({"usedPercent":five_hours}),
            ..Reading::new(FIRST, NOW + 9_000, 0.0)
        });
        offers(&next(&rig, &mut request, 3).await, FIRST);
    }
}

#[tokio::test]
async fn a_run_goes_on_with_another_account_that_got_the_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (mut rig, mut request) = paused(&[FIRST, SECOND], "seven_day").await;
    holds_for_a_reset(&next(&rig, &mut request, 1).await);
    let asked = rig.question();
    assert_eq!(
        asked.question.credential_refs,
        [credential(FIRST), credential(SECOND)]
    );
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(SECOND, NOW + 9_000, 0.0));
    offers(&next(&rig, &mut request, 2).await, SECOND);
}

/// Nobody asked routing for this one: a person used the reset by hand.
#[tokio::test]
async fn a_reset_by_hand_opens_the_runs_own_account_too() {
    let _clock = crate::InjectedClock::set(NOW);
    let (mut rig, mut request) = paused(&[FIRST], "seven_day").await;
    rig.switch("by_hand");
    holds_long(&next(&rig, &mut request, 1).await);
    rig.no_question();
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(FIRST, NOW + 9_000, 50.0));
    offers(&next(&rig, &mut request, 2).await, FIRST);
}

/// Readings lag behind the provider's refusal, and ChatGPT's can show 0 with
/// the real number beside it.
#[tokio::test]
async fn a_reading_below_the_limit_doesnt_open_the_runs_own_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for week in [
        json!({"usedPercent":98.0}),
        json!({"usedPercent":51.0}),
        json!({"usedPercent":0.0,"rawUsedPercent":99.4}),
    ] {
        let (rig, mut request) = paused(&[FIRST], "seven_day").await;
        rig.switch("by_hand");
        holds_long(&next(&rig, &mut request, 1).await);
        let _later = crate::InjectedClock::set(NOW + 10_000);
        rig.read(Reading {
            week: week.clone(),
            ..Reading::new(FIRST, NOW + 9_000, 0.0)
        });
        let answer = next(&rig, &mut request, 2).await;
        assert_eq!(answer["kind"], "hold", "{week}: {answer}");
    }
    // A reading from before the refusal proves nothing at all.
    let (rig, mut request) = paused(&[FIRST], "seven_day").await;
    rig.switch("by_hand");
    rig.read(Reading::new(FIRST, NOW, 0.0));
    holds_long(&next(&rig, &mut request, 1).await);
}

/// A provider refuses while the last reading still shows room: a poll lags
/// behind. The next readings lift the refusal only when they show that the
/// limit was set back, whatever the setting is.
#[tokio::test]
async fn a_refusal_that_a_reading_contradicts_ends_with_the_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    for (before, after, opens) in [
        (
            json!({"usedPercent":97.0}),
            json!({"usedPercent":0.0}),
            true,
        ),
        (
            json!({"usedPercent":97.0}),
            json!({"usedPercent":50.0}),
            true,
        ),
        (
            json!({"usedPercent":97.0}),
            json!({"usedPercent":51.0}),
            false,
        ),
        (
            json!({"usedPercent":97.0}),
            json!({"usedPercent":0.0,"rawUsedPercent":97.5}),
            false,
        ),
        (
            json!({"usedPercent":0.0,"rawUsedPercent":97.0}),
            json!({"usedPercent":0.0}),
            true,
        ),
        // Readings contradict this refusal for ever.
        (
            json!({"usedPercent":20.0}),
            json!({"usedPercent":20.0}),
            false,
        ),
        (
            json!({"usedPercent":20.0}),
            json!({"usedPercent":0.0}),
            false,
        ),
    ] {
        let rig = Rig::new(&[FIRST]).await;
        rig.switch("by_hand");
        rig.read(Reading {
            week: before.clone(),
            ..Reading::new(FIRST, NOW - 1_000, 0.0)
        });
        rig.use_up(FIRST, "seven_day").await;
        refused(&rig.ask_id("before").await);
        let _later = crate::InjectedClock::set(NOW + 10_000);
        rig.read(Reading {
            week: after.clone(),
            ..Reading::new(FIRST, NOW + 9_000, 0.0)
        });
        let reply = rig.ask_id("work").await;
        if opens {
            given(&reply, FIRST);
        } else {
            refused(&reply);
        }
    }
}

/// An ordinary block of a refusal stands while the real number is near the
/// limit, although the published one was zeroed.
#[tokio::test]
async fn a_zeroed_reading_doesnt_lift_a_refusal() {
    let _clock = crate::InjectedClock::set(NOW);
    let rig = Rig::new(&[FIRST]).await;
    rig.switch("by_hand");
    rig.use_up_all().await;
    let _later = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading {
        week: json!({"usedPercent":0.0,"rawUsedPercent":99.4}),
        ..Reading::new(FIRST, NOW + 9_000, 0.0)
    });
    refused(&rig.ask_id("work").await);
    rig.read(Reading::new(FIRST, NOW + 9_500, 0.0));
    given(&rig.ask_id("work").await, FIRST);
}

#[tokio::test]
async fn after_none_a_run_gets_its_long_hold() {
    let _clock = crate::InjectedClock::set(NOW);
    let (mut rig, mut request) = paused(&[FIRST], "seven_day").await;
    holds_for_a_reset(&next(&rig, &mut request, 1).await);
    let asked = rig.question();
    rig.answer(&asked, NONE("no_fitting_reset"));
    holds_long(&next(&rig, &mut request, 2).await);
    rig.no_question();
}

/// The same question gets the same answer, also when the world has moved on.
#[tokio::test]
async fn a_repeated_selection_gets_its_recorded_hold() {
    let _clock = crate::InjectedClock::set(NOW);
    let (mut rig, mut request) = paused(&[FIRST], "seven_day").await;
    let first = next(&rig, &mut request, 1).await;
    rig.question();
    let _later = crate::InjectedClock::set(NOW + 2_000);
    assert_eq!(next(&rig, &mut request, 1).await, first);
    rig.no_question();
}

#[tokio::test]
async fn a_lost_sign_in_is_no_reason_to_ask() {
    let _clock = crate::InjectedClock::set(NOW);
    let (mut rig, mut request) = paused(&[FIRST], "signed_out").await;
    request["exhausted"]
        .as_object_mut()
        .unwrap()
        .remove("resets_at_ms");
    let answer = next(&rig, &mut request, 1).await;
    assert_ne!(answer["detail"]["waiting_for"], "saved_reset", "{answer}");
    rig.no_question();
}

/// The request that was let through after "an account has room" is refused in
/// its run, and that refusal is what the next question needs.
#[tokio::test]
async fn the_run_that_was_let_through_asks_again() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
    waits(&rig.ask_id("run").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    let admitted = rig.ask_id("run").await;
    given(&admitted, FIRST);
    rig.start("run").await;
    let mut request = json!({"mode":"continue","run_id":"run","admission_id":"run",
        "conversation_key":"run","selection_id":"selection",
        "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],
        "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
            "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":RESET}});
    holds_for_a_reset(&next(&rig, &mut request, 1).await);
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(FIRST, NOW + 9_000, 0.0));
    offers(&next(&rig, &mut request, 2).await, FIRST);
}
