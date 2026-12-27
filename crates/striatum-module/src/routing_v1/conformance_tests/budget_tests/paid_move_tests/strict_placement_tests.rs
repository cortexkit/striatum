//! A strict placement asks the Spending Tracker to compare its terms with an
//! earlier question under the same id. Routing sends it only when the tracker
//! and the program on the very route of the request both know it.

use super::super::budget_request_vectors_tests::{
    bind_sample_reader, linked_run_request, start_linked_run, RUN_PRICE_NANOS, STEP_PRICE_NANOS,
};
use super::super::pricing_tests::{set_rates, setup_with_rates};
use super::super::unpriced_tests::owner_with;
use super::*;
use cortexkit_role_budget::{
    decode_verdict_ask, BUDGET_RUN_ESTIMATE_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY,
    BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use cortexkit_role_routing::refusals::{retry_class, RetryClass};

fn mismatch() -> Value {
    json!({"decision":"placement_mismatch"})
}

/// A strict tracker that also takes a question without an estimate.
fn unpriced_strict_owner() -> Value {
    owner_with(&[
        BUDGET_RUN_ESTIMATE_CAPABILITY,
        BUDGET_STRICT_PLACEMENT_CAPABILITY,
        BUDGET_UNPRICED_CAPABILITY,
        BUDGET_UNPRICED_EXTEND_CAPABILITY,
    ])
}

fn strict_owner_for(priced: bool) -> Value {
    if priced {
        strict_owner()
    } else {
        unpriced_strict_owner()
    }
}

async fn setup_priced(priced: bool, one: bool) -> KitSubject {
    if priced {
        setup(true, one).await.0
    } else {
        setup_with_rates(one, [None; 2], &[]).await.0
    }
}

fn replace_modules(subject: &KitSubject, owner: &Provider, modules: &Value) {
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(modules, &owner.consumer);
}

fn admission(id: &str, form: Form) -> Value {
    let mut params = request(id);
    if form == CallerBearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    params
}

fn is_strict(call: &Value) -> bool {
    let ask = &call["params"];
    decode_verdict_ask(ask).unwrap();
    match ask.get("strict_placement") {
        None => false,
        Some(strict) => {
            assert_eq!(*strict, true, "{ask}");
            true
        }
    }
}

#[tokio::test]
async fn strict_placement_waits_for_the_first_login_prices_before_repeating_a_quote() {
    let prices = [("rate.input", 5.0), ("rate.output", 25.0)];
    for form in [Reassign, CallerBearing] {
        let subject = setup_with_rates(true, [Some(5.0), Some(25.0)], &prices)
            .await
            .0;
        let harness = subject.harness();
        let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
        let runner = strict_runner(&subject).await;
        let params = admission("restart-quote", form);
        // A restart can restore the model row before per-login prices arrive.
        // The fallback would price the prompt at the higher output rate.
        harness
            .credentials()
            .lock()
            .unwrap()
            .publish_billing_catalog(Default::default());
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert!(calls(&owner).is_empty(), "cold quote: {:?}", calls(&owner));
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        assert_eq!(answer["detail"]["retry_after_ms"], 3000, "{answer}");
        set_rates(&subject, [Some(5.0), Some(25.0)], &prices);
        granted(&runner, form, &params).await;
        let asks = calls(&owner);
        assert_eq!(asks.len(), 1);
        assert!(is_strict(&asks[0]));
        assert_eq!(asks[0]["params"]["request_id"], "restart-quote");
        // The fixture reserves 64,000 output tokens and prices 1,024 input tokens.
        assert_eq!(asks[0]["params"]["est_cost_nanos"], 1_605_120_000);
    }
}

/// The final refusal. It names no time, so nobody waits for it or repeats it.
pub(super) fn stops_for_good(form: Form, (ty, answer): &(FrameType, Value)) {
    let (code, detail) = if form == Continue {
        assert_eq!(*ty, FrameType::Response, "{answer}");
        let result = &answer["result"];
        assert_eq!(result["kind"], "refuse", "{answer}");
        assert!(result.get("until_ms").is_none(), "{answer}");
        (&result["routing_code"], &result["detail"])
    } else {
        assert_eq!(*ty, FrameType::Error, "{answer}");
        (&answer["code"], &answer["detail"])
    };
    assert_eq!(code, "account_unservable", "{answer}");
    assert_eq!(
        *detail,
        json!({"reason":"spending_placement_changed", "causes":[{"code":"spending_placement_changed","group":"input"}]})
    );
    assert!(matches!(
        retry_class("account_unservable", detail),
        RetryClass::Permanent
    ));
}

fn waits_for(cause: &str, form: Form, (ty, answer): &(FrameType, Value)) {
    let detail = if form == Continue {
        assert_eq!(*ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["kind"], "hold", "{answer}");
        assert_eq!(
            answer["result"]["routing_code"],
            "account_selection_unavailable"
        );
        assert!(answer["result"]["until_ms"].is_u64(), "{answer}");
        &answer["result"]["detail"]
    } else {
        assert_eq!(*ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        &answer["detail"]
    };
    assert_eq!(detail["cause"], cause, "{answer}");
    assert_eq!(detail["retry_after_ms"], 60_000, "{answer}");
    assert_eq!(detail["causes"], json!([{"code":cause,"group":"update"}]));
}

const OLD_TRACKER: &str = "spending_tracker_update_needed";
const OLD_RUNNER: &str = "runner_update_needed";

fn assert_undo_answer(subject: &KitSubject, params: &Value, response: &Value) {
    // The prior router returns the saved answer verbatim after an undo.
    // Only the reply to the current reader should contain the explanation.
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let selection = params["selection_id"].as_str().unwrap();
    let stored = subject
        .harness()
        .store()
        .account_read(|tx| tx.continuation(&principal, selection))
        .unwrap()
        .unwrap();
    let mut previous = response["result"].clone();
    assert!(previous["detail"]
        .as_object_mut()
        .unwrap()
        .remove("causes")
        .is_some());
    assert_eq!(
        serde_json::from_str::<Value>(&stored.answer_json).unwrap(),
        previous
    );
    serde_json::from_str::<cortexkit_role_routing::account_continue::ContinueAnswer>(
        &stored.answer_json,
    )
    .unwrap();
}

async fn cancel(runner: &Route, id: &str) {
    let (ty, answer) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

/// Newer disputes than routing keeps, so the earlier ones have to justify their
/// place.
fn overfill_disputes(subject: &KitSubject) {
    let shared = subject.harness().credentials();
    let credentials = shared.lock().unwrap();
    let kept = credentials.spending_tracker.overfill_disputes_for_test();
    assert_eq!(kept, 4_096);
}

/// No hold was given back and no card withdrawn.
fn took_nothing_back(owner: &Provider) {
    let calls = calls(owner);
    assert!(
        calls.iter().all(|call| call["method"] == "budget.verdict"),
        "{calls:?}"
    );
}

#[tokio::test]
async fn an_admission_is_strict_only_when_both_ends_of_its_own_route_opt_in() {
    for priced in [true, false] {
        for form in [Reassign, CallerBearing] {
            let subject = setup_priced(priced, true).await;
            let harness = subject.harness();
            // All of them belong to the same module, and stay open together.
            let new = bind_reader(
                &harness,
                fixture::RUNNER_ONE,
                &["other/v1", FINAL_ON_RESUME],
            )
            .await;
            let old = bind_reader(&harness, fixture::RUNNER_ONE, &[]).await;
            let unknown = bind_reader(
                &harness,
                fixture::RUNNER_ONE,
                &["account-final-on-resume/v10"],
            )
            .await;
            let silent = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
            let owner =
                Provider::register(&harness, strict_owner_for(priced), vec![Some(allow()); 5])
                    .await;
            let routes = [
                (&new, true),
                (&old, false),
                (&unknown, false),
                (&silent, false),
            ];
            for (at, (route, expected)) in routes.into_iter().enumerate() {
                let params = admission(&format!("fixture-route-{at}"), form);
                granted(route, form, &params).await;
                let call = calls(&owner).pop().unwrap();
                assert_eq!(is_strict(&call), expected, "route {at}: {call}");
                assert_eq!(
                    call["params"].get("est_cost_nanos").is_some(),
                    priced,
                    "{call}"
                );
            }
            // A new runner doesn't make up for an old tracker.
            replace_modules(&subject, &owner, &searching_owner());
            granted(&new, form, &admission("fixture-old-tracker", form)).await;
            assert!(!is_strict(&calls(&owner)[4]));
        }
    }
}

#[tokio::test]
async fn a_move_places_its_first_money_strictly_but_never_searches_or_extends_strictly() {
    for priced in [true, false] {
        for form in FORMS {
            for held in [false, true] {
                let subject = setup_priced(priced, false).await;
                let owner = Provider::register(
                    &subject.harness(),
                    strict_owner_for(priced),
                    vec![
                        Some(no_hold()),
                        Some(if held { allow() } else { no_hold() }),
                        Some(allow()),
                    ],
                )
                .await;
                let runner = strict_runner(&subject).await;
                let (_, params) = start(&runner, form).await;
                granted(&runner, form, &params).await;
                let asked = calls(&owner);
                assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
                looks_for_hold(&asked[1]);
                assert_eq!(
                    [0, 1, 2].map(|call: usize| is_strict(&asked[call])),
                    [true, false, !held],
                    "{form:?} priced={priced} held={held}: {asked:?}"
                );
                let ask = &asked[2]["params"];
                assert_eq!(ask.get("hold_id").is_some(), held, "{ask}");
                assert_eq!(ask.get("est_cost_nanos").is_some(), priced, "{ask}");
                assert_eq!(ask["request_id"] == RUN, !held, "{ask}");
            }
        }
    }
}

/// The search may find nothing on an old pair, but the question after it could
/// be answered with a hold that another decision placed meanwhile.
#[tokio::test]
async fn a_move_without_a_hold_waits_until_tracker_and_runner_are_updated() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    for form in FORMS {
        for old_tracker in [true, false] {
            let (subject, old_runner) = setup(true, false).await;
            let new_runner = strict_runner(&subject).await;
            let (route, modules, cause) = if old_tracker {
                (&new_runner, searching_owner(), OLD_TRACKER)
            } else {
                (&old_runner, strict_owner(), OLD_RUNNER)
            };
            let owner = Provider::register(
                &subject.harness(),
                modules,
                vec![
                    Some(no_hold()),
                    Some(no_hold()),
                    Some(no_hold()),
                    Some(allow()),
                ],
            )
            .await;
            let (first, params) = start(route, form).await;
            let answer = route.call("route.account_for", &params).await;
            waits_for(cause, form, &answer);
            if form == Continue {
                assert_eq!(answer.1["result"]["until_ms"], 1_800_000_060_000_u64);
                assert_undo_answer(&subject, &params, &answer.1);
                assert_eq!(route.call("route.account_for", &params).await, answer);
            }
            let asked = calls(&owner);
            assert_eq!(asked.len(), 2, "{form:?}: {asked:?}");
            looks_for_hold(&asked[1]);
            if form != Continue {
                no_admission(&subject, "fixture-moved");
            }

            replace_modules(&subject, &owner, &strict_owner());
            granted(&new_runner, form, &again(form, &params, 2)).await;
            let asked = calls(&owner);
            assert_eq!(asked.len(), 4, "{form:?}: {asked:?}");
            looks_for_hold(&asked[2]);
            checks_new_key(&asked[3], &first);
            assert!(is_strict(&asked[3]));
        }
    }
}

/// The tracker compares strictly but can't be asked for the hold.
#[tokio::test]
async fn a_strict_tracker_without_the_search_makes_a_move_wait() {
    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let owner = Provider::register(
            &subject.harness(),
            owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY]),
            vec![Some(no_hold())],
        )
        .await;
        let runner = strict_runner(&subject).await;
        let (_, params) = start(&runner, form).await;
        let answer = runner.call("route.account_for", &params).await;
        waits_for(OLD_TRACKER, form, &answer);
        assert_eq!(calls(&owner).len(), 1, "{form:?}");
    }
}

/// The card stands for the exact strict question. An old side gets no weaker
/// form of it, and the same question goes on once both are new again.
#[tokio::test]
async fn an_open_strict_card_waits_out_a_downgrade_and_keeps_its_question() {
    for priced in [true, false] {
        for form in [Reassign, CallerBearing] {
            let subject = setup_priced(priced, true).await;
            let old_runner = subject
                .harness()
                .bind(reserved(fixture::RUNNER_ONE), None)
                .await;
            let modules = strict_owner_for(priced);
            let owner = Provider::register(
                &subject.harness(),
                modules.clone(),
                vec![Some(card()), Some(allow())],
            )
            .await;
            let runner = strict_runner(&subject).await;
            let id = "fixture-strict-card";
            let params = admission(id, form);
            refused(&runner, form, &params).await;

            waits_for(
                OLD_RUNNER,
                form,
                &old_runner.call("route.account_for", &params).await,
            );
            replace_modules(&subject, &owner, &searching_owner());
            for route in [&runner, &old_runner] {
                let answer = route.call("route.account_for", &params).await;
                waits_for(OLD_TRACKER, form, &answer);
            }
            if !priced {
                // It still compares, but not a question without an estimate.
                replace_modules(&subject, &owner, &strict_owner());
                let answer = runner.call("route.account_for", &params).await;
                waits_for(OLD_TRACKER, form, &answer);
            }
            // An absent tracker takes back neither the card nor the refusal.
            replace_modules(&subject, &owner, &json!([]));
            let detail = refused(&runner, form, &params).await;
            assert_eq!(detail["card_id"], "fixture-card");
            assert_eq!(calls(&owner).len(), 1);
            no_admission(&subject, id);

            replace_modules(&subject, &owner, &modules);
            let answer = granted(&runner, form, &params).await;
            assert_eq!(answer["budget_hold"]["hold_id"], HOLD);
            let asked = calls(&owner);
            assert_eq!(asked.len(), 2, "{asked:?}");
            assert!(is_strict(&asked[0]));
            assert_eq!(asked[1], asked[0]);
        }
    }
}

#[tokio::test]
async fn restart_finds_the_open_card_until_the_move_is_answered() {
    let (subject, old_runner) = setup(true, false).await;
    let (runner, owner) = strict_pair(
        &subject,
        [no_hold(), no_hold(), card(), allow()]
            .map(Reply::Now)
            .into(),
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    let harness = subject.harness();
    let pending = || harness.store().pending_continuation_cards().unwrap();
    assert!(pending().is_empty());
    let detail = refused(&runner, Continue, &params).await;
    assert_eq!(detail["card_id"], "fixture-card");
    let rows = pending();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, (principal(), RUN.to_owned()));
    let recorded: Value = serde_json::from_str(&rows[0].1.answer_json).unwrap();
    assert_eq!(recorded["detail"]["card_id"], detail["card_id"]);
    let wait = old_runner
        .call("route.account_for", &again(Continue, &params, 2))
        .await;
    waits_for(OLD_RUNNER, Continue, &wait);
    assert_eq!(pending().len(), 1, "a program update is not a card answer");
    granted(&runner, Continue, &again(Continue, &params, 3)).await;
    assert_eq!(calls(&owner).len(), 4);
    assert!(pending().is_empty(), "the move now has an offer");
}

#[tokio::test]
async fn an_open_strict_card_of_a_move_waits_out_a_downgrade() {
    for form in FORMS {
        let (subject, old_runner) = setup(true, false).await;
        let (runner, owner) = strict_pair(
            &subject,
            [no_hold(), no_hold(), card(), allow()]
                .map(Reply::Now)
                .into(),
        )
        .await;
        let (_, params) = start(&runner, form).await;
        refused(&runner, form, &params).await;
        let answer = old_runner
            .call("route.account_for", &again(form, &params, 2))
            .await;
        waits_for(OLD_RUNNER, form, &answer);
        replace_modules(&subject, &owner, &searching_owner());
        let answer = runner
            .call("route.account_for", &again(form, &params, 3))
            .await;
        waits_for(OLD_TRACKER, form, &answer);
        assert_eq!(calls(&owner).len(), 3, "{form:?}");

        replace_modules(&subject, &owner, &strict_owner());
        granted(&runner, form, &again(form, &params, 4)).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 4, "{form:?}: {asked:?}");
        assert!(is_strict(&asked[2]));
        assert_eq!(asked[3], asked[2], "{form:?}");
    }
}

/// A card that an old pair opened stays an ordinary question after the update.
#[tokio::test]
async fn an_ordinary_card_keeps_its_question_after_the_update() {
    for form in [Reassign, CallerBearing] {
        let (subject, old_runner) = setup(true, true).await;
        let owner = Provider::register(
            &subject.harness(),
            searching_owner(),
            vec![Some(card()), Some(allow())],
        )
        .await;
        let params = admission("fixture-old-card", form);
        refused(&old_runner, form, &params).await;
        replace_modules(&subject, &owner, &strict_owner());
        granted(&strict_runner(&subject).await, form, &params).await;
        let asked = calls(&owner);
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert!(!is_strict(&asked[0]));
        assert_eq!(asked[1], asked[0]);
    }
}

/// Another process of routing asked first, for other terms, and its answer got
/// lost. Neither a repeat, silence nor an old side may turn that into a grant.
#[tokio::test]
async fn a_mismatch_ends_an_admission_and_leaves_the_earlier_placement_alone() {
    for priced in [true, false] {
        for form in [Reassign, CallerBearing] {
            let subject = setup_priced(priced, false).await;
            let old_runner = subject
                .harness()
                .bind(reserved(fixture::RUNNER_ONE), None)
                .await;
            let owner = Provider::script(
                &subject.harness(),
                strict_owner_for(priced),
                vec![
                    Reply::Now(mismatch()),
                    Reply::Now(mismatch()),
                    SILENT,
                    Reply::Now(allow()),
                    Reply::Now(allow()),
                ],
            )
            .await;
            let runner = strict_runner(&subject).await;
            let id = "fixture-changed-terms";
            let params = admission(id, form);
            for attempt in 1..=3 {
                let answer = runner.call("route.account_for", &params).await;
                stops_for_good(form, &answer);
                assert_eq!(calls(&owner).len(), attempt, "no second login or id");
                no_admission(&subject, id);
                cancel(&runner, id).await;
            }
            let answer = old_runner.call("route.account_for", &params).await;
            waits_for(OLD_RUNNER, form, &answer);
            replace_modules(&subject, &owner, &json!([]));
            stops_for_good(form, &runner.call("route.account_for", &params).await);
            no_admission(&subject, id);
            finish(&runner, id, "fixture-late-end").await;
            took_nothing_back(&owner);

            // A new request is checked afresh.
            replace_modules(&subject, &owner, &strict_owner_for(priced));
            granted(&runner, form, &admission("fixture-new-request", form)).await;
            // The tracker may settle the old one later. What it returns can
            // still be the earlier hold, so a late cancellation leaves it.
            granted(&runner, form, &params).await;
            cancel(&runner, id).await;
            took_nothing_back(&owner);
            let asked = calls(&owner);
            assert_eq!(asked.len(), 5, "{asked:?}");
            assert!(asked.iter().all(is_strict));
        }
    }
}

#[tokio::test]
async fn an_open_dispute_requires_final_refusal_support_on_an_opted_in_binding() {
    use super::super::wait_answer_tests::{capable, opted_in, tracked};

    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let strict = opted_in(&subject, true).await;
        let wait_only = opted_in(&subject, false).await;
        let legacy = bind_reader(&subject.harness(), fixture::RUNNER_ONE, &["causes/v1"]).await;
        let modules = capable();
        let mut replies = Vec::new();
        if form == Continue {
            replies.extend([Reply::Now(no_hold()), Reply::Now(no_hold())]);
        }
        replies.extend([Reply::Now(mismatch()), SILENT]);
        if form == Continue {
            replies.extend([SILENT, Reply::Now(no_hold())]);
        }
        let owner =
            Provider::script_tracking_bindings(&subject.harness(), modules.clone(), replies).await;
        let id = "fixture-outage-dispute";
        let params = if form == Continue {
            start_continuation(&strict, id).await.1
        } else {
            admission(id, form)
        };
        let recorded = strict.call("route.account_for", &params).await;
        stops_for_good(form, &recorded);
        let asked = calls(&owner).len();
        let answer = wait_only
            .call("route.account_for", &again(form, &params, 1))
            .await;
        waits_for(OLD_RUNNER, form, &answer);
        assert_eq!(
            calls(&owner).len(),
            asked,
            "{form:?}: cannot settle a dispute on this binding"
        );

        stops_for_good(
            form,
            &strict
                .call("route.account_for", &again(form, &params, 2))
                .await,
        );
        let answer = legacy
            .call("route.account_for", &again(form, &params, 3))
            .await;
        let expected_calls = if form == Continue {
            // Legacy continuations first look for the hold. A silent lookup
            // repeats the mismatch, but an answered lookup can require an update.
            stops_for_good(form, &answer);
            let no_hold = legacy
                .call("route.account_for", &again(form, &params, 4))
                .await;
            waits_for(OLD_RUNNER, form, &no_hold);
            asked + 3
        } else {
            waits_for(OLD_RUNNER, form, &answer);
            asked + 1
        };
        assert_eq!(calls(&owner).len(), expected_calls);

        let mut disabled = modules;
        disabled[0]["state"] = json!("stopped");
        disabled[0]["configured_enabled"] = json!(false);
        for (i, catalog) in [disabled, json!([])].into_iter().enumerate() {
            let budget = tracked(&subject);
            budget.observe_catalog(&catalog, Some(true), &owner.consumer);
            assert!(budget.may_go_on_without_verdict());
            let retry = again(form, &params, 5 + i * 3);
            waits_for(
                OLD_RUNNER,
                form,
                &wait_only.call("route.account_for", &retry).await,
            );
            let retry = again(form, &params, 6 + i * 3);
            stops_for_good(form, &legacy.call("route.account_for", &retry).await);
            let retry = again(form, &params, 7 + i * 3);
            stops_for_good(form, &strict.call("route.account_for", &retry).await);
        }
        if form == Continue {
            assert_eq!(strict.call("route.account_for", &params).await, recorded);
        } else {
            no_admission(&subject, id);
        }
        assert_eq!(calls(&owner).len(), expected_calls);
        took_nothing_back(&owner);
    }
}

#[tokio::test]
async fn a_mismatch_on_an_open_card_doesnt_withdraw_it() {
    for form in [Reassign, CallerBearing] {
        let (subject, _) = setup(true, true).await;
        let (runner, owner) =
            strict_pair(&subject, [card(), mismatch()].map(Reply::Now).into()).await;
        let id = "fixture-card-changed";
        let params = admission(id, form);
        refused(&runner, form, &params).await;
        stops_for_good(form, &runner.call("route.account_for", &params).await);
        no_admission(&subject, id);
        for _ in 0..2 {
            cancel(&runner, id).await;
        }
        let asked = calls(&owner);
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert_eq!(asked[1], asked[0]);
    }
}

/// The search finds nothing, and another decision places a hold before the move
/// asks about its own key.
#[tokio::test]
async fn a_mismatch_ends_a_move_for_good() {
    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let (runner, owner) = strict_pair(
            &subject,
            vec![
                Reply::Now(no_hold()),
                Reply::Now(no_hold()),
                Reply::Now(mismatch()),
                Reply::Now(no_hold()),
                Reply::Now(mismatch()),
                SILENT,
            ],
        )
        .await;
        let (first, params) = start(&runner, form).await;
        let answer = runner.call("route.account_for", &params).await;
        stops_for_good(form, &answer);
        let asked = calls(&owner);
        assert_eq!(asked.len(), 3, "{form:?}: {asked:?}");
        looks_for_hold(&asked[1]);
        checks_new_key(&asked[2], &first);
        assert!(is_strict(&asked[2]));
        if form == Continue {
            // The selection has its answer, also after a restart.
            assert_undo_answer(&subject, &params, &answer.1);
            assert_eq!(runner.call("route.account_for", &params).await, answer);
            restart_with(&subject, &owner, &strict_owner());
            assert_eq!(runner.call("route.account_for", &params).await, answer);
            assert_eq!(calls(&owner).len(), 3);
        } else {
            no_admission(&subject, "fixture-moved");
        }
        for (attempt, asked) in [(2, 5), (3, 6)] {
            let params = again(form, &params, attempt);
            stops_for_good(form, &runner.call("route.account_for", &params).await);
            assert_eq!(calls(&owner).len(), asked, "{form:?}");
        }
        if form != Continue {
            cancel(&runner, "fixture-moved").await;
        }
        finish(&runner, RUN, "end-1").await;
        finish(&runner, RUN, "end-2").await;
        took_nothing_back(&owner);
    }
}

#[tokio::test]
async fn a_mismatch_on_the_card_of_a_move_doesnt_withdraw_it() {
    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let (runner, owner) = strict_pair(
            &subject,
            [no_hold(), no_hold(), card(), mismatch()]
                .map(Reply::Now)
                .into(),
        )
        .await;
        let (_, params) = start(&runner, form).await;
        refused(&runner, form, &params).await;
        let params = again(form, &params, 2);
        let answer = runner.call("route.account_for", &params).await;
        stops_for_good(form, &answer);
        finish(&runner, RUN, "end").await;
        took_nothing_back(&owner);
        assert_eq!(calls(&owner).len(), 4, "{form:?}");
    }
}

/// The second reassignment of a run is told that the card under the run's id is
/// about another key. The end of the run then leaves that card alone, although
/// it withdraws the cards of its moves otherwise.
#[tokio::test]
async fn a_disputed_card_of_another_move_stays_open() {
    for disputed in [true, false] {
        let (subject, _) = three_keys().await;
        let last = if disputed {
            mismatch()
        } else {
            json!({"withdrawn":true})
        };
        let mut answers = vec![no_hold(), no_hold(), card()];
        if disputed {
            answers.push(no_hold());
        }
        answers.push(last);
        let (runner, owner) =
            strict_pair(&subject, answers.into_iter().map(Reply::Now).collect()).await;
        let (first, params) = start(&runner, Reassign).await;
        refused(&runner, Reassign, &params).await;
        if disputed {
            let next = under_pin("fixture-moved-again", "reassign", &first);
            stops_for_good(Reassign, &runner.call("route.account_for", &next).await);
            overfill_disputes(&subject);
        }
        finish(&runner, RUN, "end").await;
        cancel(&runner, "fixture-moved").await;
        let withdrawn = calls(&owner)
            .iter()
            .filter(|call| call["method"] == "budget.withdraw")
            .count();
        assert_eq!(withdrawn, usize::from(!disputed));
    }
}

/// A hold that routing gets for a disputed id is given back by nobody, although
/// no answer named it.
#[tokio::test]
async fn a_disputed_hold_of_a_run_isnt_given_back_at_its_end() {
    for disputed in [true, false] {
        let (subject, _) = three_keys().await;
        let (verdict, waiting) = tokio::sync::oneshot::channel();
        let mut answers = vec![Reply::Now(no_hold())];
        if disputed {
            answers.extend([no_hold(), mismatch()].map(Reply::Now));
        }
        let waits_at = answers.len() + 2;
        answers.extend([Reply::Now(no_hold()), Reply::Wait(waiting)]);
        if !disputed {
            answers.push(Reply::Now(has_released()));
        }
        let (runner, owner) = strict_pair(&subject, answers).await;
        let (first, params) = start(&runner, Reassign).await;
        if disputed {
            let other = under_pin("fixture-moved-again", "reassign", &first);
            stops_for_good(Reassign, &runner.call("route.account_for", &other).await);
            overfill_disputes(&subject);
        }
        let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            while owner.calls.lock().unwrap().len() < waits_at {
                owner.received.notified().await;
            }
            let chosen = calls(&owner)[waits_at - 1]["params"]["credential_id"].clone();
            withdraw_credential(&subject, chosen.as_str().unwrap());
            verdict.send(allow()).unwrap();
        });
        login_changed(&answer);
        finish(&runner, RUN, "end").await;
        assert_eq!(releases(&owner), usize::from(!disputed));
    }
}

/// The module list can still promise what the running tracker doesn't know. It
/// refuses the question then, which is no permission.
#[tokio::test]
async fn a_tracker_that_turns_the_strict_form_down_makes_the_work_wait() {
    // Recorded by the Spending Tracker with budget 0.1.15 after a hold lookup.
    // See test-vectors/route-budget-requests-v1.1/07-continuation-fresh.request.json.
    const TURNED_DOWN: &[u8] = br#"{"code":"malformed","message":"Malformed budget request","detail":{"field":"strict_placement"}}"#;
    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let (runner, owner) = strict_pair(
            &subject,
            vec![
                Reply::Now(no_hold()),
                Reply::Now(no_hold()),
                Reply::RefuseWire(TURNED_DOWN),
                Reply::Now(no_hold()),
            ],
        )
        .await;
        let (_, params) = start(&runner, form).await;
        for (attempt, asked) in [(1, 3), (2, 4)] {
            let params = again(form, &params, attempt);
            let answer = runner.call("route.account_for", &params).await;
            waits_for(OLD_TRACKER, form, &answer);
            assert_eq!(calls(&owner).len(), asked, "{form:?}");
        }
    }
}

/// A renewal gets the run's own hold back. Its question names the price of the
/// next step instead of the whole run, which a strict tracker would turn down.
#[tokio::test]
async fn a_renewal_on_the_same_login_is_no_strict_placement() {
    let (subject, _) = setup(true, true).await;
    let (runner, owner) =
        strict_pair(&subject, vec![Reply::Now(allow()), Reply::Now(allow())]).await;
    let params = linked_run_request(&subject.harness(), RUN).await;
    let first = granted(&runner, Reassign, &params).await;
    start_linked_run(&runner, RUN).await;
    restart_with(&subject, &owner, &strict_owner());
    let renewed = under_pin("fixture-renewed", "renew", &first);
    let answer = granted(&runner, Reassign, &renewed).await;
    assert_eq!(answer["budget_hold"], first["budget_hold"]);
    let asked = calls(&owner);
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!([0, 1].map(|at: usize| is_strict(&asked[at])), [true, false]);
    assert_eq!(asked[0]["params"]["est_covers"], "run");
    assert_eq!(asked[0]["params"]["est_cost_nanos"], RUN_PRICE_NANOS);
    assert_eq!(asked[1]["params"]["request_id"], RUN);
    assert!(asked[1]["params"].get("est_covers").is_none());
    assert_eq!(asked[1]["params"]["est_cost_nanos"], STEP_PRICE_NANOS);
}

/// The mode alone says nothing: without a live run there is no hold to get back,
/// so the same request places money of its own.
#[tokio::test]
async fn a_renewal_without_a_live_run_is_a_strict_placement() {
    let (subject, _) = setup(true, true).await;
    let (runner, owner) = strict_pair(&subject, [no_hold(), allow()].map(Reply::Now).into()).await;
    let first = started(&runner).await;
    finish(&runner, RUN, "end").await;
    let renewed = under_pin("fixture-renewed", "renew", &first);
    granted(&runner, Reassign, &renewed).await;
    let asked = calls(&owner);
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!(asked[1]["params"]["request_id"], "fixture-renewed");
    assert!(is_strict(&asked[1]));
}

/// Neither an absent tracker nor a hold that routing knows needs a new pair.
#[tokio::test]
async fn an_absent_tracker_or_a_known_hold_needs_no_strict_pair() {
    for form in FORMS {
        for final_on_resume in [false, true] {
            for old_tracker in [false, true] {
                let (subject, mut runner) = setup(true, false).await;
                if final_on_resume {
                    runner = strict_runner(&subject).await;
                }
                let modules = if old_tracker {
                    running_owner()
                } else {
                    strict_owner()
                };
                let owner = Provider::register(
                    &subject.harness(),
                    modules,
                    vec![Some(allow()), Some(allow())],
                )
                .await;
                let (_, params) = start(&runner, form).await;
                granted(&runner, form, &params).await;
                let asked = calls(&owner);
                assert_eq!(asked.len(), 2, "{form:?}: {asked:?}");
                assert_eq!(asked[1]["params"]["hold_id"], HOLD);
                assert!(!is_strict(&asked[1]), "{form:?}: {asked:?}");
            }
            let (subject, mut runner) = setup(true, false).await;
            if final_on_resume {
                runner = strict_runner(&subject).await;
            }
            let owner = Provider::register(&subject.harness(), json!([]), vec![]).await;
            let (_, params) = start(&runner, form).await;
            granted(&runner, form, &params).await;
            assert!(calls(&owner).is_empty(), "{form:?}");
        }
    }
}

/// Only what a dispute is about is left alone. Other admissions still give
/// their holds back, and the end of the rejected request takes back nothing,
/// also when routing no longer remembers the dispute.
#[tokio::test]
async fn disputes_dont_stop_the_cleanup_of_other_admissions() {
    let (subject, _) = setup(true, true).await;
    let (runner, owner) = strict_pair(
        &subject,
        [mismatch(), allow(), has_released()].map(Reply::Now).into(),
    )
    .await;
    let rejected = "fixture-rejected";
    let answer = runner.call("route.account_for", &request(rejected)).await;
    stops_for_good(Reassign, &answer);
    overfill_disputes(&subject);
    granted(&runner, Reassign, &request("fixture-unrelated")).await;
    cancel(&runner, "fixture-unrelated").await;
    assert_eq!(releases(&owner), 1);

    for restarted in [false, true] {
        if restarted {
            restart_with(&subject, &owner, &strict_owner());
        }
        cancel(&runner, rejected).await;
        finish(&runner, rejected, &format!("end-{restarted}")).await;
        assert_eq!(calls(&owner).len(), 3, "restarted={restarted}");
    }
}

const CARDED: &str = "fixture-carded";

/// Work of any form whose strict question opened a card. The tracker would
/// allow the next question, whatever it is about.
struct Carded {
    subject: KitSubject,
    runner: Route,
    owner: Provider,
    form: Form,
    /// The same work asks again with it.
    params: Value,
    question: Value,
}

/// An admission, or a move of a run that has no hold.
#[derive(Clone, Copy, Debug)]
enum Work {
    Admission(Form),
    Move(Form),
}

const WORK: [Work; 5] = [
    Work::Admission(Reassign),
    Work::Admission(CallerBearing),
    Work::Move(Continue),
    Work::Move(Reassign),
    Work::Move(CallerBearing),
];

impl Carded {
    async fn open(subject: KitSubject, modules: Value, work: Work) -> Self {
        let (mut answers, form) = match work {
            Work::Admission(form) => (vec![], form),
            Work::Move(form) => (vec![Some(no_hold()), Some(no_hold())], form),
        };
        answers.extend([Some(card()), Some(allow())]);
        let owner = Provider::register(&subject.harness(), modules, answers).await;
        let runner = strict_runner(&subject).await;
        let params = match work {
            Work::Admission(_) => admission(CARDED, form),
            Work::Move(_) => start(&runner, form).await.1,
        };
        refused(&runner, form, &params).await;
        let question = calls(&owner).pop().unwrap();
        assert!(is_strict(&question), "{question}");
        Self {
            params: again(form, &params, 2),
            subject,
            runner,
            owner,
            form,
            question,
        }
    }

    /// The card's exact question is asked again, and its approval is used.
    async fn goes_on(&self) {
        let before = calls(&self.owner).len();
        let answer = granted(&self.runner, self.form, &self.params).await;
        if self.form != Continue {
            assert_eq!(answer["budget_hold"]["hold_id"], HOLD, "{answer}");
        }
        let asked = calls(&self.owner);
        assert_eq!(asked.len(), before + 1, "{asked:?}");
        assert_eq!(asked[before], self.question);
    }

    /// The approval isn't asked for, nothing is admitted, and neither the card
    /// nor what it approved is taken back later.
    async fn ends_on(&self, route: &Route) {
        let before = calls(&self.owner).len();
        let answer = route.call("route.account_for", &self.params).await;
        stops_for_good(self.form, &answer);
        if self.form == Continue {
            // The selection keeps this answer.
            let again = route.call("route.account_for", &self.params).await;
            assert_eq!(again, answer);
        } else {
            let id = self.params["admission_id"].as_str().unwrap();
            no_admission(&self.subject, id);
            cancel(&self.runner, id).await;
        }
        if self.params["admission_id"] != CARDED {
            finish(&self.runner, RUN, "fixture-end").await;
        }
        assert_eq!(calls(&self.owner).len(), before, "{:?}", self.form);
    }
}

async fn priced_at_two(one: bool) -> KitSubject {
    let (subject, _) = setup(true, one).await;
    set_input_rate(&subject, 2.0);
    subject
}

#[tokio::test]
async fn an_open_strict_card_covers_the_same_and_a_lower_price() {
    for rate in [2.0, 1.0] {
        for work in WORK {
            let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
            set_input_rate(&carded.subject, rate);
            carded.goes_on().await;
        }
    }
}

#[tokio::test]
async fn an_open_strict_card_doesnt_cover_a_higher_price() {
    for work in WORK {
        let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
        set_input_rate(&carded.subject, 3.0);
        carded.ends_on(&carded.runner).await;
    }
}

#[tokio::test]
async fn an_open_strict_card_doesnt_cover_another_agent_or_project() {
    for work in WORK {
        let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
        // The same runner and the same id, but for another agent and project.
        let scoped = bind_sample_reader(
            &carded.subject.harness(),
            Some(vec![FINAL_ON_RESUME.into()]),
        )
        .await;
        carded.ends_on(&scoped).await;
    }
}

fn rows(subject: &KitSubject) -> Vec<cortexkit_claustrum_client::ListedCredential> {
    let shared = subject.harness().credentials();
    let credentials = shared.lock().unwrap();
    credentials.listed_credentials().to_vec()
}

/// A plan that has room again pays for the other login. Looking at what would
/// be placed now must not place it, although it needs no money.
#[tokio::test]
async fn an_open_strict_card_doesnt_cover_another_login() {
    use cortexkit_claustrum_client::ChargeBasis;
    for plan in [false, true] {
        for work in WORK {
            let (subject, _) = three_keys().await;
            let carded = Carded::open(subject, strict_owner(), work).await;
            let asked = &carded.question["params"]["credential_id"];
            let mut others = rows(&carded.subject);
            others.retain(|row| *asked != json!(row.id));
            for row in &mut others {
                if plan {
                    row.charge_basis = ChargeBasis::SubscriptionIncluded;
                }
            }
            list(&carded.subject, "fixture-other-logins", others);
            if let (Work::Admission(_), true) = (work, plan) {
                // Without a card the plan would take the work at once.
                granted(&carded.runner, Reassign, &request("fixture-control")).await;
                assert_eq!(calls(&carded.owner).len(), 1);
            }
            if let (Work::Move(Continue), true) = (work, plan) {
                // `continue` never moves a paid run to a plan, so there is no
                // login to compare with.
                let before = calls(&carded.owner).len();
                let (_, answer) = carded
                    .runner
                    .call("route.account_for", &carded.params)
                    .await;
                assert_eq!(answer["result"]["kind"], "hold", "{answer}");
                assert_eq!(calls(&carded.owner).len(), before);
                continue;
            }
            carded.ends_on(&carded.runner).await;
        }
    }
}

/// The login costs nothing by now. That is still the card's login and no higher
/// price, so the work goes on, but only with the answer to the card.
#[tokio::test]
async fn an_open_strict_card_isnt_bypassed_when_its_login_becomes_free() {
    for work in WORK {
        let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
        set_rates(
            &carded.subject,
            [Some(0.0), Some(0.0)],
            &[("rate.input", 0.0), ("rate.output", 0.0)],
        );
        carded.goes_on().await;
    }
}

/// Without any login there are no terms to compare. The work gets the
/// allocator's answer, and the card can still be used once the login is back.
#[tokio::test]
async fn an_open_strict_card_waits_for_a_login() {
    for work in WORK {
        let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
        let before = calls(&carded.owner).len();
        let listed = rows(&carded.subject);
        // A run that moves has left its first login already. That one has to stay
        // listed, or routing would forget why it can't be used.
        let mut left = listed.clone();
        let first = calls(&carded.owner)[0]["params"]["credential_id"].clone();
        left.retain(|row| matches!(work, Work::Move(_)) && first == json!(row.id));
        list(&carded.subject, "fixture-no-logins", left);
        let (ty, answer) = carded
            .runner
            .call("route.account_for", &carded.params)
            .await;
        let code = if carded.form == Continue {
            assert_eq!(answer["result"]["kind"], "hold", "{work:?}: {answer}");
            &answer["result"]["routing_code"]
        } else {
            assert_eq!(ty, FrameType::Error, "{work:?}: {answer}");
            &answer["code"]
        };
        assert_ne!(code, "account_unservable", "{work:?}: {answer}");
        assert_eq!(calls(&carded.owner).len(), before, "{work:?}");
        list(&carded.subject, "fixture-login-is-back", listed);
        let carded = Carded {
            params: again(carded.form, &carded.params, 3),
            ..carded
        };
        carded.goes_on().await;
    }
}

/// A price that became known, or unknown, isn't the one the card was about.
#[tokio::test]
async fn an_open_strict_card_keeps_a_known_and_an_unknown_price_apart() {
    for work in WORK {
        // What the tracker is told of an unknown price depends on its version.
        for modules in [unpriced_strict_owner(), strict_owner()] {
            let unpriced = || async { setup_priced(false, false).await };
            let carded = Carded::open(unpriced().await, modules.clone(), work).await;
            replace_modules(&carded.subject, &carded.owner, &unpriced_strict_owner());
            carded.goes_on().await;

            let carded = Carded::open(unpriced().await, modules.clone(), work).await;
            set_input_rate(&carded.subject, 2.0);
            carded.ends_on(&carded.runner).await;

            let carded = Carded::open(priced_at_two(false).await, modules, work).await;
            set_rates(&carded.subject, [None; 2], &[]);
            carded.ends_on(&carded.runner).await;
        }
    }
}

/// A card for a whole run is compared with the price of a whole run, and one for
/// a step with the price of a step, although the tracker learned the other form
/// meanwhile.
#[tokio::test]
async fn an_open_strict_card_is_compared_in_its_own_form() {
    for whole_run in [true, false] {
        for dearer_step in [false, true] {
            let subject = priced_at_two(true).await;
            let modules = if whole_run {
                strict_owner()
            } else {
                owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY])
            };
            let owner = Provider::register(
                &subject.harness(),
                modules,
                vec![Some(card()), Some(allow())],
            )
            .await;
            let runner = strict_runner(&subject).await;
            let params = linked_run_request(&subject.harness(), CARDED).await;
            refused(&runner, Reassign, &params).await;
            replace_modules(&subject, &owner, &strict_owner());
            if dearer_step {
                set_input_rate(&subject, 3.0);
            }
            // The selection's quote for the whole run didn't change.
            let covered = whole_run || !dearer_step;
            let answer = runner.call("route.account_for", &params).await;
            let asked = calls(&owner);
            assert_eq!(asked[0]["params"]["est_covers"] == "run", whole_run);
            if covered {
                assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
                assert_eq!(asked.len(), 2);
                assert_eq!(asked[1], asked[0]);
            } else {
                stops_for_good(Reassign, &answer);
                assert_eq!(asked.len(), 1);
                no_admission(&subject, CARDED);
            }
        }
    }
}

/// The final refusal of changed terms needs a runner that can stop on it. An
/// older one is told to wait instead.
#[tokio::test]
async fn changed_terms_under_a_strict_card_wait_on_an_old_pair() {
    for work in WORK {
        let carded = Carded::open(priced_at_two(false).await, strict_owner(), work).await;
        let before = calls(&carded.owner).len();
        set_input_rate(&carded.subject, 3.0);
        let old = carded
            .subject
            .harness()
            .bind(reserved(fixture::RUNNER_ONE), None)
            .await;
        let answer = old.call("route.account_for", &carded.params).await;
        waits_for(OLD_RUNNER, carded.form, &answer);
        assert_eq!(calls(&carded.owner).len(), before, "{work:?}");
    }
}
