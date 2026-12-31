//! An answer says whether its work is paid on top of a plan. Each choice has its
//! own mark, which every repeat gives back. A plan that starts to charge extra in
//! the middle of a run needs an answer of the Spending Tracker about that.

use super::super::account_change_tests::under_pin;
use super::*;
use cortexkit_role_routing::account::AccountForAnswer;
use cortexkit_role_routing::account_continue::ContinueAnswer;

const RUN: &str = "fixture-run";

/// What the two accounts with room or credit have used of their plans.
pub(super) fn plans(first: f64, second: f64) {
    readings_of(first, second, 0, false);
}

fn no_hold() -> Value {
    json!({"decision":"allow"})
}

fn refuse() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

/// The same request in the form that names its caller, which goes to another
/// handler.
pub(super) fn naming_caller(mut params: Value) -> Value {
    params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    params
}

fn in_form(caller_bearing: bool, params: Value) -> Value {
    if caller_bearing {
        naming_caller(params)
    } else {
        params
    }
}

async fn granted(runner: &Route, params: &Value) -> Value {
    let (ty, answer) = runner.call("route.account_for", params).await;
    assert_eq!(ty, FrameType::Response, "{params}: {answer}");
    answer["result"].clone()
}

/// Whether the answer is marked, read as a runner reads it. The member is `true`
/// or absent, never `false`.
pub(super) fn is_marked(answer: &Value) -> bool {
    let read = if answer.get("kind").is_some() {
        match serde_json::from_value(answer.clone()).unwrap() {
            ContinueAnswer::Offer(offer) => offer.paid_credits,
            other => panic!("no offer: {other:?}"),
        }
    } else {
        serde_json::from_value::<AccountForAnswer>(answer.clone())
            .unwrap()
            .paid_credits
    };
    let expected = read.then(|| json!(true));
    assert_eq!(answer.get("paid_credits"), expected.as_ref(), "{answer}");
    read
}

fn asked(owner: &Provider) -> Vec<Value> {
    owner.calls.lock().unwrap().clone()
}

async fn strict_pair(subject: &KitSubject, answers: Vec<Value>) -> (Route, Provider) {
    let answers = answers.into_iter().map(Some).collect();
    let owner = Provider::register(&subject.harness(), strict_owner(), answers).await;
    (strict_runner(subject).await, owner)
}

/// Routing keeps what it knows about holds and cards in memory only.
fn restart(subject: &KitSubject, owner: &Provider) {
    let shared = subject.harness().credentials();
    let mut credentials = shared.lock().unwrap();
    credentials.spending_tracker = Default::default();
    credentials
        .spending_tracker
        .replace_catalog(&strict_owner(), &owner.consumer);
}

/// Admit and start [`RUN`].
pub(super) async fn started(runner: &Route) -> Value {
    let first = granted(runner, &request(RUN)).await;
    observe(runner, "admission_started", RUN).await;
    first
}

fn unavailable(cause: &str, (ty, answer): &(FrameType, Value)) {
    assert_eq!(*ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert_eq!(answer["detail"]["cause"], cause, "{answer}");
}

fn price_changed((ty, answer): &(FrameType, Value)) {
    assert_eq!(*ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    let message = answer["message"].as_str().unwrap();
    assert!(message.contains("expected price changed"), "{answer}");
}

fn looks_for_hold(call: &Value) {
    let ask = &call["params"];
    assert_eq!(ask["request_id"], RUN, "{ask}");
    assert_eq!(ask["est_cost_nanos"], 0, "{ask}");
    assert!(ask.get("credential_id").is_none(), "{ask}");
}

#[tokio::test]
async fn both_forms_mark_a_paid_extra_whatever_the_tracker_says() {
    for caller_bearing in [false, true] {
        for (tracker, verdict) in [
            ("a limit", Some(allow())),
            ("no limit", Some(no_hold())),
            ("offline", None),
        ] {
            let case = format!("{tracker}, caller bearing: {caller_bearing}");
            let (subject, runner) = setup(false, false).await;
            let mut modules = running_owner();
            if verdict.is_none() {
                modules[0]["state"] = json!("stopped");
            }
            let questions = usize::from(verdict.is_some());
            let owner = Provider::register(
                &subject.harness(),
                modules,
                verdict.into_iter().map(Some).collect(),
            )
            .await;
            plans(100.0, 100.0);
            let params = in_form(caller_bearing, request("fixture-extra"));
            let first = granted(&runner, &params).await;
            assert_eq!(first["account"]["account_id"], CREDIT_ACCOUNT, "{case}");
            assert!(is_marked(&first), "{case}: {first}");
            assert_eq!(
                first.get("budget_hold").is_some(),
                tracker == "a limit",
                "{case}: {first}"
            );

            // A repeat gives back what was chosen, not what is true now.
            plans(10.0, 100.0);
            assert_eq!(granted(&runner, &params).await, first, "{case}");
            let covered = in_form(caller_bearing, request("fixture-covered"));
            let plan = granted(&runner, &covered).await;
            assert_eq!(plan["account"]["account_id"], CREDIT_ACCOUNT, "{case}");
            assert!(!is_marked(&plan), "{case}: {plan}");
            plans(100.0, 100.0);
            assert_eq!(granted(&runner, &covered).await, plan, "{case}");
            assert_eq!(asked(&owner).len(), questions, "{case}");
        }
    }
}

#[tokio::test]
async fn a_side_question_has_a_mark_of_its_own() {
    for parent_pays_extra in [false, true] {
        let (subject, runner) = setup(false, false).await;
        let owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
        let used = |extra: bool| plans(if extra { 100.0 } else { 10.0 }, 100.0);
        used(parent_pays_extra);
        let parent = started(&runner).await;
        used(!parent_pays_extra);
        let mut side = request("fixture-side-question");
        side["fork_of"] = json!({"admission_id":RUN});
        side["hold_wait_max_s"] = json!(0);
        let child = granted(&runner, &side).await;
        assert_eq!(child["account"], parent["account"]);
        assert_eq!(is_marked(&parent), parent_pays_extra, "{parent}");
        assert_eq!(is_marked(&child), !parent_pays_extra, "{child}");
        assert_eq!(granted(&runner, &request(RUN)).await, parent);
        assert_eq!(granted(&runner, &side).await, child);
        let asked = asked(&owner);
        assert_eq!(asked.len(), 1, "{asked:?}");
        let payer = if parent_pays_extra {
            RUN
        } else {
            "fixture-side-question"
        };
        assert_eq!(asked[0]["params"]["request_id"], payer);
    }
}

/// Nothing was held while the plan paid. So routing looks for a hold under the
/// run's id, and then asks for the first one there.
#[tokio::test]
async fn a_plan_that_starts_to_charge_a_run_gets_a_question_of_its_own() {
    for mode in ["renew", "reassign"] {
        for caller_bearing in [false, true] {
            let (subject, _) = setup(false, false).await;
            let (runner, owner) = strict_pair(&subject, vec![no_hold(), allow(), allow()]).await;
            plans(10.0, 100.0);
            let first = started(&runner).await;
            assert!(!is_marked(&first), "{first}");
            assert!(asked(&owner).is_empty());

            plans(100.0, 100.0);
            let params = in_form(caller_bearing, under_pin("fixture-extra", mode, &first));
            let extra = granted(&runner, &params).await;
            assert_eq!(extra["account"], first["account"], "{mode}");
            assert!(is_marked(&extra), "{mode}: {extra}");
            assert_eq!(extra["budget_hold"]["hold_id"], HOLD, "{extra}");
            assert_eq!(granted(&runner, &params).await, extra, "{mode}");
            assert_eq!(granted(&runner, &request(RUN)).await, first, "{mode}");
            {
                let asked = asked(&owner);
                assert_eq!(asked.len(), 2, "{asked:?}");
                looks_for_hold(&asked[0]);
                let ask = &asked[1]["params"];
                assert_eq!(ask["request_id"], RUN, "{ask}");
                assert_eq!(ask["strict_placement"], true, "{ask}");
                assert_eq!(ask["credential_id"], first["account"]["credential_id"]);
                assert!(ask["est_cost_nanos"].as_u64().unwrap() > 0, "{ask}");
            }

            // The next renewal goes on with an extra that was asked about.
            let next = in_form(caller_bearing, under_pin("fixture-next", "renew", &extra));
            let next = granted(&runner, &next).await;
            assert!(is_marked(&next), "{next}");
            assert_eq!(next["budget_hold"], extra["budget_hold"], "{next}");
            let asked = asked(&owner);
            assert_eq!(asked.len(), 3, "{asked:?}");
            let ask = &asked[2]["params"];
            assert_eq!(ask["request_id"], RUN, "{ask}");
            assert!(ask.get("strict_placement").is_none(), "{ask}");
            assert!(ask.get("hold_id").is_none(), "{ask}");
        }
    }
}

/// The plan was reset and used up again. The run still has its hold, and the new
/// extra is checked as an extension of it, under one id also after a restart.
#[tokio::test]
async fn a_new_extra_extends_the_hold_that_the_run_has() {
    let (subject, _) = setup(false, false).await;
    let (runner, owner) = strict_pair(
        &subject,
        vec![
            allow(),
            refuse(),
            // The restart: first the hold is found, then the extra is checked.
            allow(),
            allow(),
        ],
    )
    .await;
    plans(100.0, 100.0);
    let first = started(&runner).await;
    assert!(is_marked(&first), "{first}");

    plans(10.0, 100.0);
    let covered = granted(&runner, &under_pin("fixture-covered", "renew", &first)).await;
    assert!(!is_marked(&covered), "{covered}");
    assert_eq!(asked(&owner).len(), 1, "a plan costs nothing");

    plans(100.0, 100.0);
    let again = under_pin("fixture-again", "renew", &covered);
    let (ty, stopped) = runner.call("route.account_for", &again).await;
    assert_eq!(ty, FrameType::Error, "{stopped}");
    assert_eq!(stopped["code"], "spend_limit_reached", "{stopped}");
    no_admission(&subject, "fixture-again");

    restart(&subject, &owner);
    let extra = granted(&runner, &again).await;
    assert!(is_marked(&extra), "{extra}");
    assert_eq!(extra["budget_hold"], first["budget_hold"], "{extra}");
    let asked = asked(&owner);
    assert_eq!(asked.len(), 4, "{asked:?}");
    looks_for_hold(&asked[2]);
    let [refused, checked] = [1, 3].map(|call: usize| &asked[call]["params"]);
    assert_eq!(refused["hold_id"], HOLD, "{refused}");
    assert_eq!(checked["hold_id"], HOLD, "{checked}");
    let id = refused["request_id"].as_str().unwrap();
    assert!(id.starts_with("move-"), "{refused}");
    assert_eq!(refused["request_id"], checked["request_id"]);
    assert!(granted(&runner, &request(RUN)).await == first);
}

#[tokio::test]
async fn a_lower_credit_price_at_grant_still_covers_a_run_hold_extension() {
    let (subject, _) = setup(false, false).await;
    let shared = subject.harness().credentials();
    let provider = fixture::SUBSCRIPTION_PROVIDER;
    let list_at = |units: u64| {
        let price = |units| json!({"state":"priced","currency":"USD","units":units,"exponent":0});
        let list = json!({"catalog_version":1,"resolved_at_ms":1,"models":{
            (fixture::HOLD_FIRST):{"existence":"present","rate.input":price(units),"rate.output":price(0)}
        }});
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&list).unwrap()).unwrap()
    };
    {
        let mut credentials = shared.lock().unwrap();
        credentials.catalog_snapshot = Some(list_at(3));
        credentials.publish_plan_prices(
            &json!({"prices":[{"provider_id":provider}],"credit_billing":[{
                "provider_id":provider,"auth_method":"oauth","basis":"list_price",
                "established_at_ms":1,"source":{"ref":"fixture","quote":"Uses list prices."}
            }]}),
        );
    }
    let owner = Provider::script(
        &subject.harness(),
        strict_owner(),
        vec![
            Reply::Now(allow()),
            Reply::Apply(Box::new(move |_| {
                shared.lock().unwrap().catalog_snapshot = Some(list_at(2));
                Reply::Now(allow())
            })),
        ],
    )
    .await;
    let runner = strict_runner(&subject).await;
    plans(100.0, 100.0);
    let first = started(&runner).await;
    assert!(is_marked(&first), "{first}");
    plans(10.0, 100.0);
    let covered = granted(&runner, &under_pin("fixture-covered", "renew", &first)).await;
    assert!(!is_marked(&covered), "{covered}");

    plans(100.0, 100.0);
    let extra = granted(&runner, &under_pin("fixture-cheaper", "renew", &covered)).await;
    assert!(is_marked(&extra), "{extra}");
    assert_eq!(extra["budget_hold"], first["budget_hold"], "{extra}");
    let asked = asked(&owner);
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!(asked[1]["params"]["hold_id"], HOLD);
    assert!(asked[1]["params"]["est_cost_nanos"].as_u64().unwrap() > 0);
}

/// A tracker that was silent when the plan started to charge has checked nothing,
/// and the run's own hold is about something else.
#[tokio::test]
async fn an_extra_that_the_tracker_never_answered_is_asked_about_again() {
    let (subject, _) = setup(false, false).await;
    let (runner, owner) = strict_pair(&subject, vec![allow(), allow()]).await;
    plans(100.0, 100.0);
    let first = started(&runner).await;
    plans(10.0, 100.0);
    let covered = granted(&runner, &under_pin("fixture-covered", "renew", &first)).await;
    plans(100.0, 100.0);

    let modules = |state: &str| {
        let mut modules = strict_owner();
        modules[0]["state"] = json!(state);
        let shared = subject.harness().credentials();
        let credentials = shared.lock().unwrap();
        credentials
            .spending_tracker
            .replace_catalog(&modules, &owner.consumer);
    };
    modules("stopped");
    let unchecked = granted(&runner, &under_pin("fixture-silent", "renew", &covered)).await;
    assert!(is_marked(&unchecked), "{unchecked}");
    assert!(unchecked.get("budget_hold").is_none(), "{unchecked}");
    assert_eq!(asked(&owner).len(), 1);

    modules("running");
    let checked = granted(&runner, &under_pin("fixture-checked", "renew", &unchecked)).await;
    assert!(is_marked(&checked), "{checked}");
    let asked = asked(&owner);
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!(asked[1]["params"]["hold_id"], HOLD, "{asked:?}");
}

/// Two runs of one conversation share its pin, and a renewal doesn't say whose it
/// is. The newest run got an answer about its extra. The other one may not go on
/// with that answer, nor with the hold that it has for something else.
#[tokio::test]
async fn a_run_cannot_borrow_the_checked_extra_of_another_run() {
    const OTHER: &str = "fixture-second-run";
    let other_hold = "fixture-second-hold";
    let gives_other =
        || json!({"decision":"allow","hold_id":other_hold,"hold_expires_at_ms":EXPIRES});
    // The run has no hold yet, or one from before its plan was reset. The other
    // run is on credit by a renewal, or since its own admission.
    for has_hold in [false, true] {
        for by_renewal in [true, false] {
            let case = format!("has a hold: {has_hold}, other by renewal: {by_renewal}");
            let (subject, _) = setup(false, false).await;
            let mut answers = Vec::new();
            if has_hold {
                answers.push(allow());
            }
            if by_renewal {
                answers.push(no_hold());
            }
            answers.push(gives_other());
            if by_renewal {
                // The other run's next renewal goes on with what was checked.
                answers.push(gives_other());
            }
            let before = answers.len();
            if !has_hold {
                answers.push(no_hold());
            }
            answers.push(refuse());
            let (runner, owner) = strict_pair(&subject, answers).await;

            plans(if has_hold { 100.0 } else { 10.0 }, 100.0);
            let mut pinned = started(&runner).await;
            assert_eq!(is_marked(&pinned), has_hold, "{case}");
            plans(10.0, 100.0);
            if has_hold {
                let covered = under_pin("fixture-covered", "renew", &pinned);
                pinned = granted(&runner, &covered).await;
                assert!(!is_marked(&pinned), "{case}");
            }

            if !by_renewal {
                plans(100.0, 100.0);
            }
            let mut second = request(OTHER);
            second["conversation_key"] = json!(RUN);
            let second = granted(&runner, &second).await;
            assert_eq!(second["pin"]["id"], pinned["pin"]["id"], "{case}");
            assert_eq!(second["pin"]["generation"], pinned["pin"]["generation"]);
            observe(&runner, "admission_started", OTHER).await;
            plans(100.0, 100.0);
            if by_renewal {
                for id in ["fixture-other-extra", "fixture-other-next"] {
                    let extra = granted(&runner, &under_pin(id, "renew", &second)).await;
                    assert!(is_marked(&extra), "{case}: {extra}");
                    assert_eq!(extra["budget_hold"]["hold_id"], other_hold, "{case}");
                }
                let asked = asked(&owner);
                let last = &asked.last().unwrap()["params"];
                assert_eq!(last["request_id"], OTHER, "{case}: {last}");
                assert!(last.get("strict_placement").is_none(), "{case}: {last}");
                assert!(last.get("hold_id").is_none(), "{case}: {last}");
            } else {
                assert!(is_marked(&second), "{case}: {second}");
                assert_eq!(second["budget_hold"]["hold_id"], other_hold, "{case}");
            }
            observe(&runner, "run_finished", OTHER).await;
            assert_eq!(asked(&owner).len(), before, "{case}");

            let params = under_pin("fixture-extra", "renew", &pinned);
            let (ty, stopped) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{case}: {stopped}");
            assert_eq!(stopped["code"], "spend_limit_reached", "{case}: {stopped}");
            no_admission(&subject, "fixture-extra");
            let asked = asked(&owner);
            assert_eq!(asked.len(), before + 1 + usize::from(!has_hold), "{case}");
            let ask = &asked.last().unwrap()["params"];
            if has_hold {
                assert_eq!(ask["hold_id"], HOLD, "{case}: {ask}");
                assert!(ask["request_id"].as_str().unwrap().starts_with("move-"));
            } else {
                looks_for_hold(&asked[before]);
                assert_eq!(ask["request_id"], RUN, "{case}: {ask}");
                assert_eq!(ask["strict_placement"], true, "{case}: {ask}");
            }
        }
    }
}

/// A renewal is never reported as started, so it counts as expired after a
/// minute. The Spending Tracker's answer about the run's extra still stands.
#[tokio::test]
async fn a_checked_extra_needs_no_new_question_after_the_answer_expired() {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, _) = setup(false, false).await;
    let (runner, owner) = strict_pair(&subject, vec![no_hold(), allow(), allow()]).await;
    plans(10.0, 100.0);
    let first = started(&runner).await;
    plans(100.0, 100.0);
    let extra = granted(&runner, &under_pin("fixture-extra", "renew", &first)).await;
    assert!(is_marked(&extra), "{extra}");

    let _later = crate::InjectedClock::set(now + 90_000);
    let next = granted(&runner, &under_pin("fixture-next", "renew", &extra)).await;
    assert!(is_marked(&next), "{next}");
    let asked = asked(&owner);
    assert_eq!(asked.len(), 3, "{asked:?}");
    let ask = &asked[2]["params"];
    assert_eq!(ask["request_id"], RUN, "{ask}");
    assert!(ask.get("strict_placement").is_none(), "{ask}");
    assert!(ask.get("hold_id").is_none(), "{ask}");
}

/// Without the strict form nobody would notice that the answer is about an
/// earlier question of the run.
#[tokio::test]
async fn a_new_extra_waits_for_modules_that_can_check_it() {
    for (owner, answers, cause) in [
        (running_owner(), vec![], "spending_tracker_update_needed"),
        (
            strict_owner(),
            vec![Some(no_hold())],
            "runner_update_needed",
        ),
    ] {
        // This runner's route doesn't say that it stops on a final refusal.
        let (subject, runner) = setup(false, false).await;
        let lookups = answers.len();
        let owner = Provider::register(&subject.harness(), owner, answers).await;
        plans(10.0, 100.0);
        let first = started(&runner).await;
        plans(100.0, 100.0);
        let params = under_pin("fixture-extra", "renew", &first);
        unavailable(cause, &runner.call("route.account_for", &params).await);
        no_admission(&subject, "fixture-extra");
        assert_eq!(asked(&owner).len(), lookups);

        plans(10.0, 100.0);
        assert!(!is_marked(&granted(&runner, &params).await));
        assert_eq!(asked(&owner).len(), lookups);
    }
}

/// The plan is reset while the question is out. The answer was about credit, so
/// it admits nothing, and the next attempt costs nothing.
#[tokio::test]
async fn an_answer_about_an_extra_does_not_admit_work_that_the_plan_covers() {
    let _held_replies = HeldReplyTimeout::extend();
    for caller_bearing in [false, true] {
        for (verdict, holds) in [(allow(), true), (no_hold(), false)] {
            let (subject, runner) = setup(false, false).await;
            let (answer, waiting) = tokio::sync::oneshot::channel();
            let mut answers = vec![Reply::Wait(waiting)];
            if holds {
                answers.push(Reply::Now(json!({"released":true})));
            }
            let owner = Provider::script(&subject.harness(), running_owner(), answers).await;
            plans(100.0, 100.0);
            let id = "fixture-reset-meanwhile";
            let params = in_form(caller_bearing, request(id));
            let (stopped, ()) = tokio::join!(runner.call("route.account_for", &params), async {
                owner.received.notified().await;
                plans(10.0, 100.0);
                answer.send(verdict).unwrap();
            });
            price_changed(&stopped);
            no_admission(&subject, id);
            let plan = granted(&runner, &params).await;
            assert_eq!(plan["account"]["account_id"], CREDIT_ACCOUNT, "{plan}");
            assert!(!is_marked(&plan), "{plan}");
            assert!(plan.get("budget_hold").is_none(), "{plan}");
            let asked = asked(&owner);
            assert_eq!(asked.len(), 1 + usize::from(holds), "{asked:?}");
            if holds {
                let release = json!({"method":"budget.release","params":{"hold_id":HOLD}});
                assert_eq!(asked[1], release);
            }
        }
    }
}

/// The same with an approval that came after the reset.
#[tokio::test]
async fn an_approved_extra_does_not_admit_work_that_the_plan_covers() {
    let (subject, runner) = setup(false, false).await;
    let card = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(card), Some(allow()), Some(json!({"released":true}))],
    )
    .await;
    plans(100.0, 100.0);
    let id = "fixture-approved-late";
    let params = request(id);
    let (ty, paused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{paused}");
    assert_eq!(paused["detail"]["card_id"], "fixture-card", "{paused}");
    plans(10.0, 100.0);
    price_changed(&runner.call("route.account_for", &params).await);
    no_admission(&subject, id);
    // The card is answered, so the next attempt starts afresh.
    let plan = granted(&runner, &params).await;
    assert!(!is_marked(&plan), "{plan}");
    assert!(plan.get("budget_hold").is_none(), "{plan}");
    assert_eq!(asked(&owner).len(), 3);
}

/// A strict question is compared before it is repeated. The card is about credit,
/// so nobody asks about it again once the plan pays, and it stays as it is:
/// routing neither withdraws it nor gives anything back.
#[tokio::test]
async fn a_strict_card_about_an_extra_ends_when_the_plan_is_reset() {
    for (caller_bearing, reads_causes) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let (subject, _) = setup(false, false).await;
        let card = json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"});
        // The plan costs less than the card allows, so the price alone would let
        // the card's question be asked again. The stand-in has no second answer.
        let free = [("rate.input", 0.0), ("rate.output", 0.0)];
        super::super::pricing_tests::set_rates(&subject, [Some(0.0), Some(0.0)], &free);
        let harness = subject.harness();
        let owner = Provider::register(&harness, strict_owner(), vec![Some(card)]).await;
        let mut capabilities = vec![FINAL_ON_RESUME];
        if reads_causes {
            capabilities.push("causes/v1");
        }
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &capabilities).await;
        plans(100.0, 100.0);
        let id = "fixture-strict-card";
        let params = in_form(caller_bearing, request(id));
        let (ty, paused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{paused}");
        assert_eq!(paused["detail"]["card_id"], "fixture-card", "{paused}");
        assert_eq!(asked(&owner)[0]["params"]["strict_placement"], true);

        plans(10.0, 100.0);
        let (ty, stopped) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{stopped}");
        assert_eq!(stopped["code"], "account_unservable", "{stopped}");
        let reason = json!({"reason":"spending_placement_changed",
            "causes":[{"code":"spending_placement_changed","group":"input"}]});
        assert_eq!(stopped["detail"], reason, "{stopped}");
        no_admission(&subject, id);
        for _ in 0..2 {
            let (ty, ended) = runner
                .call("route.account_release", &json!({"admission_id":id}))
                .await;
            assert_eq!(ty, FrameType::Response, "{ended}");
        }

        let fresh = in_form(caller_bearing, request("fixture-after-the-reset"));
        let plan = granted(&runner, &fresh).await;
        assert_eq!(plan["account"]["account_id"], CREDIT_ACCOUNT, "{plan}");
        assert!(!is_marked(&plan), "{plan}");
        assert!(plan.get("budget_hold").is_none(), "{plan}");
        assert_eq!(asked(&owner).len(), 1);
    }
}

/// The request that moves [`RUN`] away from the login of `from`, which it was
/// given under `decision`.
pub(super) fn moves_on(from: &Value) -> Value {
    json!({"mode":"continue","admission_id":RUN,"run_id":RUN,"conversation_key":RUN,
        "previous_decision_id":from["reason"]["decision_id"],"selection_id":"fixture-move",
        "exhausted":{"credential_id":from["account"]["credential_id"],
            "account":from["account"]["account_id"],
            "limit_window":"signed_out","observed_at_ms":crate::now_ms()}})
}

pub(super) async fn uses(runner: &Route, offer: &Value) {
    let (ty, answer) = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started","event_id":"fixture-moved",
                "admission_id":RUN,"run_id":RUN,"served_account_id":offer["account"],
                "credential_id":offer["credential_id"]}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

#[tokio::test]
async fn an_offer_has_a_mark_of_its_own_that_counts_once_it_is_used() {
    for caller_bearing in [false, true] {
        for onto_credit in [true, false] {
            let case = format!("onto credit: {onto_credit}, caller bearing: {caller_bearing}");
            let (subject, _) = setup(false, false).await;
            let verdicts = if onto_credit {
                vec![no_hold(), allow()]
            } else {
                vec![allow()]
            };
            let questions = verdicts.len();
            let (runner, owner) = strict_pair(&subject, verdicts).await;
            // Start on the free account if the move will be onto bought credit.
            plans(100.0, if onto_credit { 10.0 } else { 100.0 });
            let params = in_form(caller_bearing, request(RUN));
            granted(&runner, &params).await;
            observe(&runner, "admission_started", RUN).await;
            // Read again, because one form says that the run has started.
            let first = granted(&runner, &params).await;
            assert_eq!(is_marked(&first), !onto_credit, "{case}: {first}");
            plans(100.0, 10.0);

            let continued = moves_on(&first);
            let offer = granted(&runner, &continued).await;
            let target = if onto_credit {
                CREDIT_ACCOUNT
            } else {
                FREE_ACCOUNT
            };
            assert_eq!(offer["account"], target, "{case}: {offer}");
            assert_eq!(is_marked(&offer), onto_credit, "{case}: {offer}");
            assert_eq!(granted(&runner, &continued).await, offer, "{case}");
            assert_eq!(granted(&runner, &params).await, first, "{case}: unused");

            uses(&runner, &offer).await;
            // What the readings say now changes no choice that was made.
            plans(10.0, 100.0);
            let resumed = granted(&runner, &params).await;
            assert_eq!(
                resumed["account"]["account_id"], target,
                "{case}: {resumed}"
            );
            assert_eq!(resumed["admission"]["id"], RUN, "{case}");
            assert_eq!(is_marked(&resumed), onto_credit, "{case}: {resumed}");
            assert_eq!(granted(&runner, &continued).await, offer, "{case}");
            assert_eq!(asked(&owner).len(), questions, "{case}");
        }
    }
}
