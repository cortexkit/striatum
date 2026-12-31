use super::{replacement_tests::catalog, *};
use crate::routing_v1::conformance_tests::budget_tests::{
    pricing_tests::set_rates,
    wait_answer_tests::{assert_wait, capable, opted_in},
};

mod attribution_tests;
mod card_choice_tests;
mod choice_merge_tests;
mod delegated_billing_tests;
mod unanswered_tests;

const FIRST: &str = "fixture-spending-first";
const B: &str = "fixture-spending-b";
const C: &str = "fixture-spending-c";
const NOW: u64 = 1_800_000_000_000;

// The fake Tracker reserves each request ID once under the original hold,
// including when the allowance never reaches Routing. A verdict is not a debit.
#[derive(Default)]
struct TrackerBook {
    held: BTreeMap<String, Value>,
    charged: u64,
}

type Book = Arc<Mutex<TrackerBook>>;

impl TrackerBook {
    fn settle(&mut self, used_nanos: u64) {
        self.held.clear();
        self.charged += used_nanos;
    }
}

fn allow_with_limits() -> Value {
    let mut reply = allow();
    reply["limits"] = json!("set");
    reply
}

fn reserve(book: &Book, reply: Reply) -> Reply {
    let book = book.clone();
    Reply::Apply(Box::new(move |call| {
        assert_eq!(call["method"], "budget.verdict", "{call}");
        let asked = &call["params"];
        assert_eq!(asked["hold_id"], HOLD, "{asked}");
        let id = asked["request_id"].as_str().unwrap().to_owned();
        let terms = json!([asked["credential_id"], asked["est_cost_nanos"]]);
        let mut book = book.lock().unwrap();
        assert_eq!(book.held.entry(id).or_insert_with(|| terms.clone()), &terms);
        reply
    }))
}

fn owner_capabilities() -> Value {
    let mut owner = capable();
    owner[0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .extend([
            json!("budget-unpriced/v1"),
            json!("budget-unpriced-extend/v1"),
        ]);
    owner
}

fn quote(subject: &KitSubject, rate: Option<f64>) {
    let plane = rate.map(|rate| [("rate.input", rate), ("rate.output", rate)]);
    set_rates(
        subject,
        [rate; 2],
        plane.as_ref().map_or(&[], |rates| rates),
    );
}

async fn publish(subject: &KitSubject, ids: &[&str], rate: Option<f64>) {
    publish_roster(subject, &catalog(ids)).await;
    quote(subject, rate);
}

async fn publish_roster(subject: &KitSubject, roster: &Catalog) {
    let harness = subject.harness();
    let (budget, path) = {
        let shared = harness.credentials();
        let credentials = shared.lock().unwrap();
        (
            credentials.spending_tracker.clone(),
            credentials.connection_file_path.clone(),
        )
    };
    subject.configure_catalog(roster).await.unwrap();
    // Installing a fixture catalog replaces Broca's whole state. A real roster
    // refresh doesn't replace the Tracker connection or forget open holds.
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.spending_tracker = budget;
    credentials.connection_file_path = path;
}

async fn start(subject: &KitSubject, runner: &Route) -> Value {
    publish(subject, &[FIRST], Some(2.0)).await;
    let (original, mut question) = start_continuation(runner, RUN).await;
    assert_eq!(original["account"]["credential_id"], FIRST);
    question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
    publish(subject, &[FIRST, B], Some(2.0)).await;
    question
}

fn trace(owner: &Provider) -> Vec<Value> {
    owner.calls.lock().unwrap().clone()
}

fn assert_extension(call: &Value, question: &Value, key: &str) {
    assert_eq!(call["method"], "budget.verdict", "{call}");
    let params = &call["params"];
    assert_eq!(params["hold_id"], HOLD, "{params}");
    assert_eq!(params["credential_id"], key, "{params}");
    assert_eq!(
        params["request_id"],
        paid_move_tests::extension_id(
            RUN,
            "continuation",
            question["selection_id"].as_str().unwrap(),
            params,
            params["est_cost_nanos"].as_u64(),
        )
    );
}

fn assert_uncommitted(harness: &Harness, question: &Value) {
    assert!(saved_question(harness, question).is_none());
    assert_no_evidence(harness, question);
}

fn assert_offer(reply: (FrameType, Value), key: &str) -> Value {
    let offer = answer(reply);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["credential_id"], key, "{offer}");
    offer
}

#[tokio::test]
async fn billing_lost_reply_rechecks_the_current_credential() {
    let _clock = crate::InjectedClock::set(NOW);
    for (reopen, change_key, change_price) in [
        (false, false, false),
        (false, true, true),
        (false, false, true),
        (true, false, false),
        (true, true, true),
    ] {
        let (subject, _) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let runner = opted_in(&subject, true).await;
        let book = Book::default();
        let mut replies = vec![
            Reply::Now(allow_with_limits()),
            reserve(&book, Reply::Never),
        ];
        if !reopen {
            replies.push(reserve(&book, Reply::Now(allow_with_limits())));
        }
        let owner =
            Provider::script_tracking_bindings(&harness, owner_capabilities(), replies).await;
        let question = start(&subject, &runner).await;
        let lost = {
            let mut pending = std::pin::pin!(ask(&runner, &question));
            tokio::select! {
                reply = pending.as_mut() => reply,
                () = owner.expire_call(2) => pending.await,
            }
        };
        assert_wait(lost);
        assert_uncommitted(&harness, &question);
        let first = &trace(&owner)[1];
        assert_extension(first, &question, B);
        assert_eq!(book.lock().unwrap().held.len(), 1);

        let (active, replay_runner, retry_owner) = if reopen {
            let reopened =
                spend_kit_tests::reopen_checkpoint(&harness, "billing-lost-spending-reply");
            let (active, _) = setup_with_harness(reopened.clone(), true, true).await;
            reopened.credentials().lock().unwrap().spending_tracker =
                crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
            active.harness().edit_config(|config| {
                config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
            });
            let retry_runner = opted_in(&active, true).await;
            let retry_owner = Provider::script_tracking_bindings(
                &active.harness(),
                owner_capabilities(),
                vec![
                    Reply::Now(allow_with_limits()),
                    reserve(&book, Reply::Now(allow_with_limits())),
                ],
            )
            .await;
            (active, retry_runner, retry_owner)
        } else {
            (subject, runner, owner)
        };
        let key = if change_key { C } else { B };
        publish(
            &active,
            &[FIRST, key],
            Some(if change_price { 7.0 } else { 2.0 }),
        )
        .await;
        let offered = assert_offer(ask(&replay_runner, &question).await, key);
        let calls = trace(&retry_owner);
        if reopen {
            assert_eq!(calls.len(), 2, "{calls:?}");
            assert_eq!(calls[0]["method"], "budget.verdict");
            assert_eq!(calls[0]["params"]["request_id"], RUN);
            assert_eq!(calls[0]["params"]["est_cost_nanos"], 0);
            assert!(calls[0]["params"].get("credential_id").is_none());
        } else {
            assert_eq!(calls.len(), 3, "{calls:?}");
        }
        let second = calls.last().unwrap();
        assert_extension(second, &question, key);
        for (field, changed) in [
            ("request_id", change_key || change_price),
            ("credential_id", change_key),
            ("est_cost_nanos", change_price),
        ] {
            assert_eq!(
                first["params"][field] != second["params"][field],
                changed,
                "{field}"
            );
        }
        assert_eq!(
            assert_offer(ask(&replay_runner, &question).await, key),
            offered
        );
        assert_eq!(
            trace(&retry_owner),
            calls,
            "a lost committed answer must just replay"
        );
        let tracker = book.lock().unwrap();
        assert_eq!(
            tracker.held.len(),
            if change_key || change_price { 2 } else { 1 }
        );
        assert_eq!(
            tracker.charged, 0,
            "even the abandoned reservation isn't a charge"
        );
    }
}

#[tokio::test]
async fn billing_grant_uses_the_price_at_commit_time() {
    let _held_replies = HeldReplyTimeout::extend();
    use super::super::time_window_tests::{schedules_reply, WEEKDAY_PEAK};

    // The weekday peak starts at 01:00 UTC, an hour before this fixture's peak timestamp.
    let boundary = WEEKDAY_PEAK - 3_600_000;
    let _clock = crate::InjectedClock::set(boundary - 1);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let book = Book::default();
    let (allow_first, pending) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            reserve(&book, Reply::Wait(pending)),
            reserve(&book, Reply::Now(allow_with_limits())),
        ],
    )
    .await;
    let question = start(&subject, &runner).await;
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let priced = credentials
            .billing_catalog
            .clone()
            .with_test_catalog(&schedules_reply(fixture::SUBSCRIPTION_PROVIDER));
        credentials.publish_billing_catalog(priced);
    }
    let update = async {
        while owner.calls.lock().unwrap().len() < 2 {
            owner.received.notified().await;
        }
        crate::routing_clock::INJECTED_NOW_MS.set(Some(boundary));
        allow_first.send(allow_with_limits()).unwrap();
    };
    let decision = crate::account_selection::RequestDecision::of_request(
        "route.account_for",
        &question,
        harness.store(),
    );
    // The frame dispatcher copies the test thread's clock. Enter the handler
    // directly so the pending verdict and the clock advance share a thread.
    let mut pending = std::pin::pin!(runner.account_for_with_decision(&question, &decision));
    let refused = tokio::select! {
        early = pending.as_mut() => panic!("expected a pending off-peak check: {early:?}"),
        () = update => pending.await,
    }
    .expect_err("the off-peak allowance cannot commit a peak-price offer");
    assert_eq!(refused.code.as_str(), "account_selection_unavailable");
    assert_uncommitted(&harness, &question);
    assert_eq!(trace(&owner).len(), 2, "don't release the run's hold");

    assert_offer(ask(&runner, &question).await, B);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_extension(&calls[1], &question, B);
    assert_extension(&calls[2], &question, B);
    let (old, new) = (&calls[1]["params"], &calls[2]["params"]);
    assert_ne!(old["request_id"], new["request_id"]);
    assert_eq!(
        new["est_cost_nanos"].as_u64().unwrap(),
        2 * old["est_cost_nanos"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn first_billing_grant_rechecks_live_price_even_when_unpriced() {
    let _held_replies = HeldReplyTimeout::extend();
    let _clock = crate::InjectedClock::set(NOW);
    for (before, after) in [(Some(2.0), Some(5.0)), (Some(2.0), None), (None, Some(2.0))] {
        let (subject, _) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let runner = opted_in(&subject, true).await;
        let book = Book::default();
        let (allow_first, pending) = tokio::sync::oneshot::channel();
        let owner = Provider::script_tracking_bindings(
            &harness,
            owner_capabilities(),
            vec![
                Reply::Now(allow_with_limits()),
                reserve(&book, Reply::Wait(pending)),
                reserve(&book, Reply::Now(allow_with_limits())),
            ],
        )
        .await;
        let question = start(&subject, &runner).await;
        quote(&subject, before);
        let update = async {
            while owner.calls.lock().unwrap().len() < 2 {
                owner.received.notified().await;
            }
            quote(&subject, after);
            allow_first.send(allow_with_limits()).unwrap();
        };
        let mut pending = std::pin::pin!(ask(&runner, &question));
        let (ty, refused) = tokio::select! {
            early = pending.as_mut() => panic!("expected a pending check for {before:?}: {early:?}"),
            () = update => pending.await,
        };
        assert_eq!(ty, FrameType::Error, "{refused}");
        assert_eq!(
            refused["code"], "account_selection_unavailable",
            "{refused}"
        );
        assert_uncommitted(&harness, &question);
        assert_eq!(
            book.lock().unwrap().held.len(),
            1,
            "don't release the run's hold"
        );
        assert_eq!(
            trace(&owner).len(),
            2,
            "no release after the grant is rejected"
        );

        assert_offer(ask(&runner, &question).await, B);
        let calls = trace(&owner);
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert_extension(&calls[1], &question, B);
        assert_extension(&calls[2], &question, B);
        let (old, new) = (&calls[1]["params"], &calls[2]["params"]);
        assert_ne!(old["request_id"], new["request_id"]);
        assert_ne!(old["est_cost_nanos"], new["est_cost_nanos"]);
        assert_eq!(old.get("est_cost_nanos").is_some(), before.is_some());
        assert_eq!(new.get("est_cost_nanos").is_some(), after.is_some());
        let mut tracker = book.lock().unwrap();
        assert_eq!(
            tracker.held.len(),
            2,
            "the abandoned grant is still reserved"
        );
        assert_eq!(tracker.charged, 0);
        // The runner, not Routing, settles usage with the Tracker. Neither the
        // discarded grant nor the replay represents another use of the model.
        tracker.settle(19);
        assert!(tracker.held.is_empty());
        assert_eq!(tracker.charged, 19);
    }
}

fn assert_limit(reply: (FrameType, Value), card: Option<&str>) -> Value {
    let result = answer(reply);
    let mut detail = json!({"limit": limit()});
    if let Some(card) = card {
        detail["card_id"] = json!(card);
        detail["causes"] = json!([{"code":"spending_approval_pending", "group":"wait"}]);
    }
    assert_eq!(
        result,
        json!({"kind":"hold", "routing_code":"spend_limit_reached",
        "detail":detail, "until_ms":EXPIRES})
    );
    result
}

#[tokio::test]
async fn billing_open_card_cannot_answer_for_a_different_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let runner = opted_in(&subject, true).await;
    let card = json!({"decision":"pending", "limit":limit(), "card_id":"fixture-card"});
    let owner = Provider::script_tracking_bindings(
        &harness,
        unused_release_owner(owner_capabilities()),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(card.clone()),
            Reply::Now(card),
            // Repeating the question for B would not check C's limit.
            Reply::Apply(Box::new(|call| {
                assert_eq!(
                    call["params"]["credential_id"], C,
                    "stale card question: {call}"
                );
                Reply::Now(allow_with_limits())
            })),
            Reply::Now(json!({"released":true})),
            Reply::Now(json!({"withdrawn":true})),
        ],
    )
    .await;
    let first = start(&subject, &runner).await;
    let held = assert_limit(ask(&runner, &first).await, Some("fixture-card"));
    let mut second = first.clone();
    second["selection_id"] = json!("fixture-reask-same-key");
    assert_eq!(
        assert_limit(ask(&runner, &second).await, Some("fixture-card")),
        held
    );
    let old = trace(&owner);
    assert_extension(&old[1], &first, B);
    assert_eq!(
        old[1], old[2],
        "unchanged terms still ask the open card's question"
    );
    let old_id = &old[1]["params"]["request_id"];

    publish(&subject, &[FIRST, C], Some(7.0)).await;
    let mut third = first.clone();
    third["selection_id"] = json!("fixture-move-from-card");
    let mut different_issuer = owner_capabilities();
    different_issuer[0]["module_id"] = json!("fixture-other-tracker");
    let stranger = Provider::script_tracking_bindings(&harness, different_issuer, vec![]).await;
    assert_wait(ask(&runner, &third).await);
    assert!(trace(&stranger).is_empty());
    wait_answer_tests::tracked(&subject)
        .replace_catalog(&unused_release_owner(owner_capabilities()), &owner.consumer);

    assert_offer(ask(&runner, &third).await, C);
    assert_eq!(
        assert_limit(ask(&runner, &first).await, Some("fixture-card")),
        held
    );
    let calls = trace(&owner);
    assert_eq!(
        calls.len(),
        4,
        "no card withdrawal or hold release during the move"
    );
    assert_extension(&calls[3], &third, C);
    assert_ne!(&calls[3]["params"]["request_id"], old_id);
    assert_ne!(
        calls[3]["params"]["est_cost_nanos"],
        old[1]["params"]["est_cost_nanos"]
    );

    let finished = answer(
        runner
            .call(
                "route.account_observe",
                &json!({"kind":"run_finished",
        "event_id":"fixture-finished-spending-run", "run_id":RUN, "admission_id":RUN}),
            )
            .await,
    );
    assert_eq!(finished["observation"]["bound"], true);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 6, "{calls:?}");
    assert_eq!(
        calls[4],
        json!({"method":"budget.release", "params":{"hold_id":HOLD}})
    );
    assert_eq!(
        calls[5],
        json!({"method":"budget.withdraw", "params":{"request_id":old_id}})
    );
    assert!(trace(&stranger).is_empty());
}

#[tokio::test]
async fn billing_replacement_respects_denial_absence_and_explicitly_free_quotes() {
    let _clock = crate::InjectedClock::set(NOW);
    // An installed Tracker checks the replacement, but an explicitly free
    // standard quote does not need a verdict. A missing Tracker doesn't block.
    for (tracker, rate) in [(false, 2.0), (true, 0.0), (true, 2.0)] {
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let mut replies = vec![Reply::Now(allow())];
        if rate > 0.0 {
            replies.push(Reply::Now(json!({"decision":"refuse", "limit":limit()})));
        }
        let owner = if tracker {
            Some(Provider::script(&harness, running_owner(), replies).await)
        } else {
            None
        };
        let question = start(&subject, &runner).await;
        quote(&subject, Some(rate));
        let reply = ask(&runner, &question).await;
        if let (Some(owner), true) = (&owner, rate > 0.0) {
            assert_limit(reply, None);
            let calls = trace(owner);
            assert_eq!(calls.len(), 2, "{calls:?}");
            assert_extension(&calls[1], &question, B);
        } else {
            assert_offer(reply, B);
            if let Some(owner) = &owner {
                assert_eq!(
                    trace(owner).len(),
                    1,
                    "a free replacement needs no Tracker call"
                );
            }
        }
    }
}

#[tokio::test]
async fn billing_denial_does_not_fall_back_to_a_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    publish(&subject, &[FIRST], Some(2.0)).await;
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["pay_per_token"] = json!(true);
    });
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let selected = answer(
        consumer
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,
        "pin":fixture::HOLD_FIRST,"requirements":{"iq":50},"task_ref":"fixture-spending-denial"}),
            )
            .await,
    );
    let decision = &selected["decision_id"];
    assert!(decision.is_string(), "{selected}");
    let owner = Provider::script(
        &harness,
        running_owner(),
        vec![
            Reply::Now(allow()),
            Reply::Now(json!({"decision":"refuse", "limit":limit()})),
        ],
    )
    .await;
    let mut admission = request(RUN);
    admission["decision_id"] = decision.clone();
    let served = answer(runner.call("route.account_for", &admission).await);
    assert_eq!(served["account"]["credential_id"], FIRST);
    answer(
        runner
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
        "event_id":"fixture-start-paid-selection","admission_id":RUN,"run_id":RUN}),
            )
            .await,
    );
    let question = json!({"mode":"continue", "admission_id":RUN,"run_id":RUN,"conversation_key":RUN,
        "previous_decision_id":decision,"selection_id":"fixture-plan-denial","exhausted":{
            "credential_id":FIRST,"account":FIRST,"limit_window":BILLING_EXHAUSTED,"observed_at_ms":NOW}});

    // Removing the override puts the OAuth login on the provider's subscription
    // plan; the two API keys still pay per use. The original decision keeps
    // the continuation on the pay-per-use route.
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]
            .as_object_mut()
            .unwrap()
            .remove("subscription");
    });
    let mut roster = catalog(&[FIRST, B, C]);
    roster.accounts[2].method = "oauth".into();
    publish_roster(&subject, &roster).await;
    assert_limit(ask(&runner, &question).await, None);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_extension(&calls[1], &question, B);
}
