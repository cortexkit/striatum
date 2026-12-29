//! The share of the week that a person keeps for their own chats
//! (`keep_free_percent`) holds on each account, for automatic work that starts.

use super::*;

const CONSUMER: &str = "prefrontal.sidekick.map";
const THIRD_LOGIN: (&str, &str) = ("account-c", "oauth:codex:c");

fn keep(harness: &Harness, percent: u32) {
    harness.edit_config(|config| {
        config["providers"]["openai"]["keep_free_percent"] = json!(percent);
    });
}

/// Accounts tried in the order of their names.
async fn ordered(count: usize) -> Fixture {
    let logins = [LOGINS[0], LOGINS[1], THIRD_LOGIN];
    ordered_logins(&logins[..count], &logins.map(|(account, _)| account)).await
}

async fn ordered_logins(logins: &[(&str, &str)], order: &[&str]) -> Fixture {
    let harness = accounts_with_models(logins, &MODELS);
    harness.edit_config(|config| {
        config["providers"]["openai"]["accounts"] = json!({
            "strategy":"ordered", "order":order
        });
    });
    Fixture {
        owner: harness.bind(reserved("prefrontal"), None).await,
        runner: harness.bind(reserved("broca"), None).await,
        harness,
    }
}

impl Fixture {
    /// Every account's use of the week, in the order of their names.
    fn weeks(&self, weeks: &[f64]) -> impl Drop + use<> {
        let readings: Vec<_> = [LOGINS[0].0, LOGINS[1].0, THIRD_LOGIN.0]
            .iter()
            .zip(weeks)
            .map(|(account, week)| Some(entry(account, &used(*week))))
            .collect();
        publish(&self.harness, &readings, true)
    }

    async fn selected(&self) -> Value {
        let (ty, answer) = self.owner.call("route.select", &select()).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        answer["result"].clone()
    }

    async fn ask(&self, selected: &Value, id: &str) -> (FrameType, Value) {
        let mut request = request(id);
        request["decision_id"] = selected["decision_id"].clone();
        request["model"] = selected["route"]["model"].clone();
        self.runner.call("route.account_for", &request).await
    }

    async fn served(&self, selected: &Value, id: &str) -> String {
        let (ty, answer) = self.ask(selected, id).await;
        assert_eq!(ty, FrameType::Response, "{id}: {answer}");
        answer["result"]["account"]["account_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn observe(&self, body: Value) {
        let (ty, answer) = self.runner.call("route.account_observe", &body).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }

    async fn start(&self, id: &str) {
        self.observe(
            json!({"kind":"admission_started","event_id":format!("{id}-started"),
            "admission_id":id,"run_id":id}),
        )
        .await;
    }
}

/// Only work that routing starts by itself leaves the share alone.
#[tokio::test]
async fn new_work_passes_over_an_account_inside_the_share() {
    let _clock = crate::InjectedClock::set(NOW);
    for (case, account) in [
        ("worker", "account-b"),
        ("chat", "account-a"),
        ("named in the settings", "account-a"),
    ] {
        let fixture = ordered(2).await;
        keep(&fixture.harness, 15);
        fixture.harness.edit_config(|config| match case {
            "chat" => config["head_agents"] = json!([CONSUMER]),
            "worker" => {}
            _ => {
                config["consumers"][CONSUMER]["pin"] =
                    json!({"model":format!("openai/{}", MODELS[0])})
            }
        });
        let _pools = fixture.weeks(&[91.0, 40.0]);
        let selected = fixture.selected().await;
        assert_eq!(fixture.served(&selected, "run").await, account, "{case}");
    }
}

#[tokio::test]
async fn automatic_selection_waits_when_the_only_unreserved_account_is_busy() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    let route = format!("openai/{}", MODELS[0]);
    let mut body = select();
    body["available_routes"] = json!([route]);
    body["hold_wait_max_s"] = json!(0);
    fixture.harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"openai":{"limit":1}}});
    });
    keep(&fixture.harness, 15);
    let pools = fixture.weeks(&[40.0, 91.0]);
    let (ty, selected) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let selected = &selected["result"];
    assert_eq!(fixture.served(selected, "holder").await, LOGINS[0].0);
    fixture.start("holder").await;

    let (ty, admission) = fixture.ask(selected, "next").await;
    assert_eq!(ty, FrameType::Error, "{admission}");
    assert_eq!(
        admission["detail"]["reason"], "concurrency_full",
        "{admission}"
    );

    let (ty, refused) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["reason"], "concurrency_full", "{refused}");
    assert_eq!(refused["detail"]["reset_at_ms"], NOW + 30_000);

    drop(pools);
    let _all_reserved = fixture.weeks(&[90.0, 91.0]);
    let (ty, refused) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_ne!(refused["detail"]["reason"], "concurrency_full", "{refused}");
    assert!(
        refused.to_string().contains("subscription_reserve"),
        "{refused}"
    );
}

#[tokio::test]
async fn concurrency_views_keep_the_reserved_account_in_the_general_listing() {
    use crate::account_selection::class_context::SELECT_ELIGIBILITY_PROBES;
    use std::sync::atomic::Ordering::Relaxed;

    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    fixture.harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"openai":{"limit":1}}});
    });
    keep(&fixture.harness, 15);
    let _pools = fixture.weeks(&[40.0, 91.0]);
    let selected = fixture.selected().await;
    assert_eq!(fixture.served(&selected, "holder").await, LOGINS[0].0);
    let model = selected["route"]["model"].as_str().unwrap();
    let capacity = striatum_core::CapacityId::from_parts("openai", model).to_owned_id();
    let harness = &fixture.harness;
    let classes = crate::account_selection::ClassContext::load(
        harness.store(),
        &harness.credentials(),
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        NOW as i64,
    )
    .unwrap();
    let listed = classes.select_eligible_accounts("openai", model, false);
    assert!(listed.iter().any(|id| id == LOGINS[1].0), "{listed:?}");

    let mut facts = harness.store().get_facts().unwrap();
    let mut variant = facts
        .iter()
        .find(|fact| fact.model_id == model)
        .unwrap()
        .clone();
    variant.variant = Some("high".into());
    facts.push(variant);
    let before = SELECT_ELIGIBILITY_PROBES.load(Relaxed);
    let views = crate::select_concurrency::capture_views_with_snapshot(
        harness.store(),
        Some(&classes),
        &facts,
        false,
        NOW as i64,
        None,
        |fact| fact.model_id == model,
        |_| None,
    )
    .unwrap();
    assert_eq!(SELECT_ELIGIBILITY_PROBES.load(Relaxed) - before, 1);
    assert!(!views.for_attempt(false).is_full(&capacity));
    let busy = &views.for_attempt(true).full_routes[&capacity];
    assert_eq!(busy.len(), 1);
    assert_eq!(busy[0].account_id, LOGINS[0].0);
}

#[tokio::test]
async fn exempt_pin_and_automatic_fallback_see_different_room_on_the_same_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered_logins(
        &[LOGINS[0], LOGINS[1], ("key-account", "apikey:openai:k")],
        &[LOGINS[0].0, LOGINS[1].0],
    )
    .await;
    let first = format!("openai/{}", MODELS[0]);
    let second = format!("openai/{}", MODELS[1]);
    fixture.harness.edit_config(|config| {
        config["pin_origin_callers"] = json!(["reserved:prefrontal"]);
        config["providers"]["openai"]["accounts"]["metered_fallback"] = json!(true);
        config["concurrency"] = json!({"enforcement_enabled":true,
            "providers":{"openai":{"limit":1,"scope":"account_model"}}});
    });
    keep(&fixture.harness, 15);
    fixture
        .harness
        .attach_reasoning_catalog(striatum_store::ReasoningCatalog {
            models: [(
                first.clone(),
                striatum_store::PublishedEfforts::Published(vec!["medium".into()]),
            )]
            .into_iter()
            .collect(),
        });
    let _pools = fixture.weeks(&[40.0, 91.0]);
    let mut body = select();
    body["available_routes"] = json!([first]);
    body["hold_wait_max_s"] = json!(0);
    let (ty, selected) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert_eq!(
        fixture.served(&selected["result"], "holder").await,
        LOGINS[0].0
    );
    fixture.start("holder").await;

    body["pin"] = json!(first);
    body["pin_origin"] = json!("user");
    let (ty, pinned) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Response, "{pinned}");

    body["pin"] = json!(format!("{first}:unsupported"));
    let (ty, refused) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["reason"], "invalid_variant", "{refused}");
    body["pin_fallback"] = json!("route");
    let (ty, refused) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["reason"], "concurrency_full", "{refused}");

    body["available_routes"] = json!([first, second]);
    body["prefer"] = json!([first]);
    let (ty, selected) = fixture.owner.call("route.select", &body).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    assert_eq!(
        selected["result"]["route"]["model"], MODELS[1],
        "{selected}"
    );
    assert_eq!(
        fixture.served(&selected["result"], "fallback").await,
        LOGINS[0].0
    );
    assert_eq!(
        fixture.served(&pinned["result"], "pinned").await,
        LOGINS[1].0
    );
}

#[tokio::test]
async fn fixed_order_keeps_only_weekly_quota_without_lifting_the_short_limit() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    keep(&fixture.harness, 15);
    for (id, short, week, expected) in [
        ("short-near-limit", 90.0, 40.0, LOGINS[0].0),
        ("week-in-kept-share", 10.0, 90.0, LOGINS[1].0),
        ("short-at-limit", 100.0, 40.0, LOGINS[1].0),
    ] {
        let first = Reading {
            five_hours: (short, 4 * 60 * MINUTE),
            ..used(week)
        };
        let _pools = publish(
            &fixture.harness,
            &[
                Some(entry(LOGINS[0].0, &first)),
                Some(entry(LOGINS[1].0, &used(40.0))),
            ],
            true,
        );
        let selected = fixture.selected().await;
        assert_eq!(fixture.served(&selected, id).await, expected, "{id}");
    }
}

#[tokio::test]
async fn a_changed_share_counts_for_a_decision_made_before() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    let _pools = fixture.weeks(&[91.0, 40.0]);
    let selected = fixture.selected().await;
    for (percent, account) in [(0, "account-a"), (15, "account-b"), (5, "account-a")] {
        keep(&fixture.harness, percent);
        let id = format!("kept-{percent}");
        assert_eq!(fixture.served(&selected, &id).await, account, "{percent}");
    }
}

#[tokio::test]
async fn an_older_decision_does_not_know_the_share() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    keep(&fixture.harness, 15);
    let _pools = fixture.weeks(&[91.0, 40.0]);
    let selected = fixture.selected().await;
    fixture
        .harness
        .store()
        .forget_decision_facts_for_test(selected["decision_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(fixture.served(&selected, "older").await, "account-a");
}

#[tokio::test]
async fn an_established_conversation_stays_inside_the_share() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(2).await;
    keep(&fixture.harness, 15);
    let before = fixture.weeks(&[30.0, 60.0]);
    let selected = fixture.selected().await;
    assert_eq!(fixture.served(&selected, "first").await, "account-a");
    fixture.start("first").await;
    fixture
        .observe(json!({"kind":"run_finished","event_id":"first-finished",
            "admission_id":"first","run_id":"first"}))
        .await;
    drop(before);
    let _after = fixture.weeks(&[91.0, 40.0]);
    let mut again = request("second");
    again["conversation_key"] = json!("first");
    again["decision_id"] = selected["decision_id"].clone();
    again["model"] = selected["route"]["model"].clone();
    let (_, answer) = fixture.runner.call("route.account_for", &again).await;
    assert_eq!(
        answer["result"]["account"]["account_id"], "account-a",
        "{answer}"
    );
    assert_eq!(fixture.served(&selected, "new").await, "account-b");
}

/// A run whose account is used up in the middle of its work.
#[tokio::test]
async fn a_move_in_the_middle_of_a_run_uses_the_share_last() {
    let _clock = crate::InjectedClock::set(NOW);
    for (weeks, account) in [
        ([99.9, 91.0, 40.0], "account-c"),
        ([99.9, 91.0, 100.0], "account-b"),
    ] {
        let fixture = ordered(3).await;
        keep(&fixture.harness, 15);
        let before = fixture.weeks(&[20.0, 20.0, 20.0]);
        let selected = fixture.selected().await;
        assert_eq!(fixture.served(&selected, "run").await, "account-a");
        fixture.start("run").await;
        drop(before);
        let _after = fixture.weeks(&weeks);
        let (ty, answer) = fixture
            .runner
            .call(
                "route.account_for",
                &json!({"mode":"continue","run_id":"run","admission_id":"run",
                    "conversation_key":"run","selection_id":"move",
                    "previous_decision_id":selected["decision_id"],
                    "exhausted":{"credential_id":LOGINS[0].1,"account":LOGINS[0].0,
                        "limit_window":"seven_day","observed_at_ms":NOW,
                        "resets_at_ms":NOW as i64 + 4 * DAY}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["kind"], "offer", "{answer}");
        assert_eq!(answer["result"]["account"], account, "{answer}");
    }
}

async fn run_needing_another_account() -> (Fixture, Value, Value) {
    let fixture = ordered(3).await;
    keep(&fixture.harness, 15);
    let before = fixture.weeks(&[20.0, 20.0, 20.0]);
    let selected = fixture.selected().await;
    assert_eq!(fixture.served(&selected, "run").await, LOGINS[0].0);
    fixture.start("run").await;
    drop(before);
    let continuation = json!({"mode":"continue","run_id":"run","admission_id":"run",
        "conversation_key":"run","selection_id":"move",
        "previous_decision_id":selected["decision_id"],
        "exhausted":{"credential_id":LOGINS[0].1,"account":LOGINS[0].0,
            "limit_window":"seven_day","observed_at_ms":NOW,
            "resets_at_ms":NOW as i64 + 4 * DAY}});
    (fixture, selected, continuation)
}

fn alternatives_inside_the_share(first_short_usage: f64) -> [Option<Value>; 3] {
    let alternative = |account, short_used, short_minutes, week_days| {
        Some(entry(
            account,
            &Reading {
                five_hours: (short_used, short_minutes * MINUTE),
                week: (91.0, week_days * DAY),
                ..used(91.0)
            },
        ))
    };
    [
        Some(entry(LOGINS[0].0, &used(100.0))),
        alternative(LOGINS[1].0, first_short_usage, 120, 3),
        alternative(THIRD_LOGIN.0, 100.0, 180, 5),
    ]
}

#[tokio::test]
async fn a_move_inside_the_kept_share_can_use_the_short_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (fixture, _, continuation) = run_needing_another_account().await;
    let _after = publish(
        &fixture.harness,
        &alternatives_inside_the_share(100.0),
        true,
    );
    let (ty, answer) = fixture
        .runner
        .call("route.account_for", &continuation)
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "hold", "{answer}");
    assert_eq!(
        answer["result"]["routing_code"], "account_pool_reserve_limited",
        "{answer}"
    );
    assert_eq!(answer["result"]["until_ms"], NOW as i64 + 120 * MINUTE);
    assert_eq!(
        answer["result"]["pool_reset"],
        json!({"accounts":3,"resets_at_ms":NOW as i64 + 120 * MINUTE,"limit_window":"five_hour"}),
        "{answer}"
    );
}

#[tokio::test]
async fn the_same_kept_share_blocks_new_work_but_not_a_move_with_short_headroom() {
    let _clock = crate::InjectedClock::set(NOW);
    let (fixture, selected, continuation) = run_needing_another_account().await;
    let _after = publish(&fixture.harness, &alternatives_inside_the_share(10.0), true);
    let (ty, answer) = fixture.ask(&selected, "new").await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_pool_reserve_limited", "{answer}");
    assert_eq!(
        answer["detail"]["pool_reset"],
        json!({"accounts":3,"resets_at_ms":NOW as i64 + 3 * DAY,"limit_window":"seven_day"}),
        "{answer}"
    );
    let (ty, answer) = fixture
        .runner
        .call("route.account_for", &continuation)
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    assert_eq!(answer["result"]["account"], LOGINS[1].0, "{answer}");
}

#[tokio::test]
async fn ordinary_admission_uses_the_short_reset_only_while_the_pin_has_a_live_run() {
    let _clock = crate::InjectedClock::set(NOW);
    for (live, reset_at, window) in [
        (false, 3 * DAY, "seven_day"),
        (true, 120 * MINUTE, "five_hour"),
    ] {
        let (fixture, selected, _) = run_needing_another_account().await;
        fixture.harness.edit_config(|config| {
            config["providers"]["openai"]["accounts"]["strategy"] = json!("round_robin");
        });
        if !live {
            fixture
                .observe(json!({"kind":"run_finished","event_id":"finished",
                    "admission_id":"run","run_id":"run"}))
                .await;
        }
        let _after = publish(
            &fixture.harness,
            &alternatives_inside_the_share(100.0),
            true,
        );
        let mut next = request("another-admission");
        next["conversation_key"] = json!("run");
        next["decision_id"] = selected["decision_id"].clone();
        next["model"] = selected["route"]["model"].clone();
        let (ty, answer) = fixture.runner.call("route.account_for", &next).await;
        assert_eq!(ty, FrameType::Error, "live={live}: {answer}");
        assert_eq!(answer["code"], "account_pool_reserve_limited", "{answer}");
        assert_eq!(
            answer["detail"]["pool_reset"],
            json!({"accounts":3,"resets_at_ms":NOW as i64 + reset_at,"limit_window":window}),
            "live={live}: {answer}"
        );
    }
}

/// The plan has quota left. That a part of it is kept is no reason to pay.
#[tokio::test]
async fn a_request_with_every_account_inside_the_share_is_refused_and_never_paid() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    let before = fixture.weeks(&[20.0, 20.0]);
    let selected = fixture.selected().await;
    drop(before);
    keep(&fixture.harness, 15);
    let mut paid = used(91.0);
    paid.credit = true;
    let _pools = publish(
        &fixture.harness,
        &[
            Some(entry(LOGINS[0].0, &paid)),
            Some(entry(LOGINS[1].0, &used(88.0))),
        ],
        true,
    );
    let (ty, answer) = fixture.ask(&selected, "run").await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_pool_reserve_limited", "{answer}");
    let excluded = |account: &str| {
        json!({"account_id":account,"reason":"below_reserve","window":"seven_day",
            "keep_free_percent":15.0})
    };
    assert_eq!(
        answer["detail"]["exclusions"],
        json!([excluded(LOGINS[0].0), excluded(LOGINS[1].0)]),
        "{answer}"
    );
    // The choice of a model says no, too, and when to ask again.
    let (ty, refused) = fixture.owner.call("route.select", &select()).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert!(refused["detail"]["reset_at_ms"].is_u64(), "{refused}");
}

/// A model that is offered although every account request for it is refused
/// stops the work: its caller selects the same one again.
#[tokio::test]
async fn an_offered_model_always_has_an_account_outside_the_share() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = ordered(2).await;
    let before = fixture.weeks(&[20.0, 20.0]);
    let selected = fixture.selected().await;
    drop(before);
    let states: Vec<_> = [(10.0, 40.0), (10.0, 91.0), (10.0, 100.0), (100.0, 40.0)]
        .into_iter()
        .flat_map(|(five_hours, week)| {
            [false, true].map(|credit| Reading {
                five_hours: (five_hours, 4 * 60 * MINUTE),
                credit,
                ..used(week)
            })
        })
        .collect();
    let mut wrong = Vec::new();
    let mut asked = 0;
    for paid_credits in [true, false] {
        fixture.harness.edit_config(|config| {
            config["providers"]["openai"]["keep_free_percent"] = json!(15);
            config["providers"]["openai"]["accounts"]["paid_credits"] = json!(paid_credits);
        });
        for a in &states {
            for b in &states {
                let readings = [entry(LOGINS[0].0, a), entry(LOGINS[1].0, b)].map(Some);
                let _pools = publish(&fixture.harness, &readings, true);
                let case = format!("credit allowed {paid_credits}: {a:?} + {b:?}");
                let offered = fixture.selects().await;
                asked += 1;
                let (ty, answer) = fixture.ask(&selected, &format!("run-{asked}")).await;
                let served = ty == FrameType::Response;
                // The choice of a model doesn't count on credit behind a used-up
                // short window, though the account request would spend it.
                let behind_short_window = [a, b]
                    .iter()
                    .any(|reading| reading.credit && reading.five_hours.0 >= 100.0);
                if offered && !served || served && !offered && !behind_short_window {
                    wrong.push(format!("{case}: offered {offered}, {answer}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
