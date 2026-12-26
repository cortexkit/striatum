//! A strict placement asks the Spending Tracker to compare its terms with an
//! earlier question under the same id. Routing sends it only when the tracker
//! and the program on the very route of the request both know it.

use super::super::budget_request_vectors_tests::{
    linked_run_request, start_linked_run, RUN_PRICE_NANOS, STEP_PRICE_NANOS,
};
use super::super::pricing_tests::setup_with_rates;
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

/// The final refusal. It names no time, so nobody waits for it or repeats it.
fn stops_for_good(form: Form, (ty, answer): &(FrameType, Value)) {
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
    assert_eq!(*detail, json!({"reason":"spending_placement_changed"}));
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
}

const OLD_TRACKER: &str = "spending_tracker_update_needed";
const OLD_RUNNER: &str = "runner_update_needed";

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
    const TURNED_DOWN: &[u8] = br#"{"code":"malformed","message":"Strict placement must be true.","detail":{"field":"strict_placement"}}"#;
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
