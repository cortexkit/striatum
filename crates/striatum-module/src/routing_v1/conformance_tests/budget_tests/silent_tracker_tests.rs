//! A run that the spending limit stopped asks again while the Spending Tracker
//! doesn't answer. Its last answer holds until there is a new one, the run ends
//! or the limit's period is over.

use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

const SILENT: Reply = Reply::Refuse("internal");

fn card() -> Value {
    json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})
}

fn refusal() -> Value {
    json!({"decision":"refuse","limit":limit()})
}

async fn owner(subject: &KitSubject, answers: Vec<Reply>) -> Provider {
    Provider::script(&subject.harness(), running_owner(), answers).await
}

fn kept_answers() -> Vec<String> {
    crate::logging::take_operator_warnings()
        .into_iter()
        .filter(|line| line.contains("its last answer stays"))
        .collect()
}

#[tokio::test]
async fn no_answer_keeps_a_refusal_until_the_owner_allows_the_run() {
    let _deadline = RealVerdictDeadline::keep();
    for (case, before) in [
        ("an open card", vec![card()]),
        ("a declined card", vec![card(), refusal()]),
        ("a refusal without a card", vec![refusal()]),
    ] {
        let (subject, runner) = setup(true, true).await;
        let asked = before.len();
        let owner = owner(
            &subject,
            before
                .into_iter()
                .map(Reply::Now)
                .chain([SILENT, Reply::Never, Reply::Now(allow())])
                .collect(),
        )
        .await;
        let params = request("fixture-silent-owner");
        let mut last = Value::Null;
        for _ in 0..asked {
            last = runner.call("route.account_for", &params).await.1;
            owner.received.notified().await;
        }
        assert_eq!(last["code"], "spend_limit_reached", "{case}: {last}");
        assert!(kept_answers().is_empty(), "{case}");

        let unreadable = runner.call("route.account_for", &params).await;
        owner.received.notified().await;
        assert_eq!(unreadable, (FrameType::Error, last.clone()), "{case}");
        let (late, ()) = tokio::join!(
            runner.call("route.account_for", &params),
            owner.expire_verdict(),
        );
        assert_eq!(late, (FrameType::Error, last), "{case}");
        no_admission(&subject, "fixture-silent-owner");
        let logged = kept_answers();
        assert_eq!(logged.len(), 1, "{case}: once per run: {logged:?}");

        let (ty, admitted) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{case}: {admitted}");
        assert_eq!(admitted["result"]["budget_hold"]["hold_id"], HOLD, "{case}");
        assert_eq!(owner.calls.lock().unwrap().len(), asked + 3, "{case}");
    }
}

#[tokio::test]
async fn no_answer_projects_the_remembered_refusal_for_the_current_binding() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for first_reads in [false, true] {
        let (subject, old) = setup(true, true).await;
        let reader = bind_reader(
            &subject.harness(),
            fixture::RUNNER_ONE,
            &["causes/v1", "open-spend-limit/v1"],
        )
        .await;
        let mut total = limit();
        total["held_nanos"] = json!(600_000);
        let owner = owner(
            &subject,
            vec![
                Reply::Now(json!({"decision":"refuse", "limit":total})),
                Reply::Never,
            ],
        )
        .await;
        let id = "fixture-binding-silent-owner";
        let params = request(id);
        let expected = |reads| {
            let detail = if reads {
                json!({"limit":total,"causes":[{"code":"spending_limit","group":"limit",
                    "values":{"until":EXPIRES}}]})
            } else {
                json!({"limit":limit()})
            };
            (
                FrameType::Error,
                json!({"code":"spend_limit_reached",
                "message":"The configured spending limit was reached.", "detail":detail}),
            )
        };
        let (first, second) = if first_reads {
            (&reader, &old)
        } else {
            (&old, &reader)
        };
        assert_eq!(
            first.call("route.account_for", &params).await,
            expected(first_reads)
        );
        owner.received.notified().await;
        let (remembered, ()) = tokio::join!(
            second.call("route.account_for", &params),
            owner.expire_verdict(),
        );
        assert_eq!(remembered, expected(!first_reads));
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
        no_admission(&subject, id);
    }
}

#[tokio::test]
async fn no_answer_keeps_a_run_in_progress_waiting_for_its_paid_account() {
    for before in [card(), refusal()] {
        let (subject, runner) = setup(true, false).await;
        let _owner = owner(
            &subject,
            vec![
                Reply::Now(allow()),
                Reply::Now(before),
                SILENT,
                Reply::Now(allow()),
            ],
        )
        .await;
        let (_, mut params) = start_continuation(&runner, "fixture-silent-move").await;
        let mut answers = Vec::new();
        for selection in ["fixture-move-1", "fixture-move-2", "fixture-move-3"] {
            params["selection_id"] = json!(selection);
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            answers.push(answer["result"].clone());
        }
        assert_eq!(answers[0]["routing_code"], "spend_limit_reached");
        assert_eq!(answers[1], answers[0]);
        assert_eq!(answers[2]["kind"], "offer", "{}", answers[2]);
    }
}

#[tokio::test]
async fn a_limit_period_ends_the_refusal_but_does_not_resolve_a_card() {
    for carded in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let now = crate::now_ms();
        let mut before = if carded { card() } else { refusal() };
        before["limit"]["resets_at_ms"] = json!(now + 60_000);
        let owner = owner(&subject, vec![Reply::Now(before), SILENT, SILENT]).await;
        let params = request("fixture-new-period");
        let (_, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
        let waiting = runner.call("route.account_for", &params).await;
        assert_eq!(waiting, (FrameType::Error, refused));

        let _later = crate::InjectedClock::set(now + 60_001);
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
        if carded {
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
            no_admission(&subject, "fixture-new-period");

            let reopened =
                spend_kit_tests::reopen_checkpoint(&subject.harness(), "expired-approval");
            let (fresh, runner) = setup_with_harness(reopened.clone(), true, true).await;
            reopened.credentials().lock().unwrap().spending_tracker =
                crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
            let mut catalog = running_owner();
            catalog[0]["module_id"] = json!("replacement-expired-approval-owner");
            let other = Provider::script(&reopened, catalog, vec![Reply::Now(allow())]).await;
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
            assert!(other.calls.lock().unwrap().is_empty());
            no_admission(&fresh, "fixture-new-period");
        } else {
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert!(answer["result"].get("budget_hold").is_none());
        }
    }
}

/// The person said no to this run. That another key took over from the one they
/// were asked about doesn't change it.
#[tokio::test]
async fn no_answer_keeps_the_refusal_for_another_login() {
    let (subject, runner) = setup(true, false).await;
    let owner = owner(&subject, vec![Reply::Now(refusal()), SILENT]).await;
    let params = request("fixture-refused-then-moved");
    let refused = runner.call("route.account_for", &params).await;
    let asked = |index: usize| {
        owner.calls.lock().unwrap()[index]["params"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    withdraw_credential(&subject, &asked(0));
    assert_eq!(runner.call("route.account_for", &params).await, refused);
    assert_ne!(asked(0), asked(1));
}

#[tokio::test]
async fn the_end_of_a_run_forgets_its_refusal() {
    let (subject, runner) = setup(true, true).await;
    let _owner = owner(&subject, vec![Reply::Now(refusal()), SILENT]).await;
    let id = "fixture-ended-refusal";
    let (ty, _) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error);
    let (ty, released) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{released}");
    let (ty, first_again) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{first_again}");
}

#[tokio::test]
async fn prior_spending_answers_stand_through_silence_disable_and_removal() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for continuation in [false, true] {
        for (carded, final_reader) in [(false, false), (true, false), (false, true), (true, true)] {
            let (subject, _) = setup(true, !continuation).await;
            // Both initial requests and continuations must retain the refusal.
            // Keep FINAL_ON_RESUME support constant across the two bindings:
            // a reader without it cannot reopen a strict approval.
            let mut capabilities = vec!["causes/v1"];
            if final_reader {
                capabilities.push(FINAL_ON_RESUME);
            }
            let readers = [
                opted_in(&subject, final_reader).await,
                bind_reader(&subject.harness(), fixture::RUNNER_ONE, &capabilities).await,
            ];
            let modules = capable();
            let verdict = if carded { card() } else { refusal() };
            let mut replies = Vec::new();
            if continuation {
                replies.push(Reply::Now(allow()));
            }
            replies.extend([Reply::Now(verdict), SILENT, SILENT]);
            let owner =
                Provider::script_tracking_bindings(&subject.harness(), modules.clone(), replies)
                    .await;
            let budget = tracked(&subject);
            let id = "fixture-prior-spending-answer";
            let mut params = if continuation {
                start_continuation(&readers[0], id).await.1
            } else {
                request(id)
            };
            let (ty, answer) = readers[0].call("route.account_for", &params).await;
            let detail = if continuation {
                assert_eq!(ty, FrameType::Response, "{answer}");
                assert_eq!(answer["result"]["kind"], "hold", "{answer}");
                assert_eq!(answer["result"]["routing_code"], "spend_limit_reached");
                &answer["result"]["detail"]
            } else {
                assert_eq!(ty, FrameType::Error, "{answer}");
                assert_eq!(answer["code"], "spend_limit_reached");
                &answer["detail"]
            };
            assert_eq!(detail["limit"], limit());
            assert_eq!(
                detail.get("card_id"),
                carded.then(|| json!("fixture-card")).as_ref()
            );

            let mut disabled = modules.clone();
            disabled[0]["configured_enabled"] = json!(false);
            disabled[0]["state"] = json!("stopped");
            for (outage, modules, go_on) in [
                ("silent", modules, false),
                ("disabled", disabled, true),
                ("removed", json!([]), true),
            ] {
                budget.observe_catalog(&modules, Some(true), &owner.consumer);
                assert_eq!(budget.may_go_on_without_verdict(), go_on, "{outage}");
                for (i, reader) in readers.iter().enumerate() {
                    if continuation {
                        // A new selection cannot be answered by the first selection's ledger row.
                        params["selection_id"] = json!(format!("fixture-{outage}-{i}"));
                    }
                    assert_eq!(
                        reader.call("route.account_for", &params).await,
                        (ty, answer.clone()),
                        "{outage}, continuation={continuation}, carded={carded}, final_reader={final_reader}, binding={i}"
                    );
                }
            }
            assert_eq!(
                owner.calls.lock().unwrap().len(),
                if continuation { 4 } else { 3 }
            );
            if !continuation {
                no_admission(&subject, id);
            }
        }
    }
}

#[tokio::test]
async fn a_reader_without_final_answers_cannot_reopen_an_earlier_strict_card() {
    let (subject, _) = setup(true, true).await;
    let paired = opted_in(&subject, true).await;
    let older = bind_reader(&subject.harness(), fixture::RUNNER_ONE, &["causes/v1"]).await;
    let wait_only = opted_in(&subject, false).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Now(card()), SILENT],
    )
    .await;
    let id = "fixture-older-reader-strict-card";
    let params = request(id);
    let first = paired.call("route.account_for", &params).await;
    assert_eq!(first.1["detail"]["card_id"], "fixture-card");
    for reader in [&older, &wait_only] {
        let (ty, answer) = reader.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["detail"]["cause"], "runner_update_needed");
        assert_eq!(owner.calls.lock().unwrap().len(), 1);
    }
    assert_eq!(paired.call("route.account_for", &params).await, first);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    no_admission(&subject, id);
}

#[tokio::test]
async fn a_period_ending_during_the_verdict_makes_the_outage_rule_apply() {
    check_period_ending_during_the_verdict().await;
}

async fn check_period_ending_during_the_verdict() {
    let clock = crate::InjectedClock::set(EXPIRES - 1);
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (owner_replies, pending) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Now(refusal()), Reply::Wait(pending)],
    )
    .await;
    let id = "fixture-period-crossed";
    let params = request(id);
    let (ty, stopped) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{stopped}");
    assert_eq!(stopped["code"], "spend_limit_reached");
    owner.received.notified().await;
    let harness = subject.harness();
    let frame = runner.request_frame("route.account_for", &params);
    let (answer, later) = tokio::join!(harness.finish_dispatched(frame), async {
        owner.received.notified().await;
        let later = crate::InjectedClock::set(EXPIRES);
        owner_replies.send(json!({"invalid":"verdict"})).unwrap();
        later
    });
    assert_wait(answer);
    no_admission(&subject, id);

    tracked(&subject).observe_catalog(&json!([]), Some(true), &owner.consumer);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    drop(later);
    drop(clock);
}

#[test]
fn spending_admission_and_recovered_continuation_fit_on_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    Box::pin(check_period_ending_during_the_verdict()).await;
                    Box::pin(super::paid_move_tests::grant_after_recovering_unrecorded_hold())
                        .await;
                });
        })
        .unwrap()
        .join()
        .unwrap();
}

#[tokio::test]
async fn an_expired_card_does_not_make_an_inconsistent_owner_safe() {
    let _clock = crate::InjectedClock::set(EXPIRES - 1);
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let modules = capable();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        modules,
        vec![Reply::Now(card()), SILENT],
    )
    .await;
    let params = request("fixture-prior-strict-card");
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["card_id"], "fixture-card");
    let older = unpriced_tests::owner_with(&[cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY]);
    tracked(&subject).observe_catalog(&older, Some(true), &owner.consumer);

    let _later = crate::InjectedClock::set(EXPIRES);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["cause"], "spending_tracker_update_needed");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    // The same issuer can still answer an ordinary placement. Its silence
    // cannot grant a run while the approval is unresolved.
    tracked(&subject).observe_catalog(&running_owner(), Some(true), &owner.consumer);
    assert_wait(runner.call("route.account_for", &params).await);
    no_admission(&subject, "fixture-prior-strict-card");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["params"]["strict_placement"], true);
    assert!(calls[1]["params"].get("strict_placement").is_none());
}

#[tokio::test]
async fn a_recorded_spending_hold_replays_after_expiry_and_reopening_but_an_outage_does_not() {
    let reset = EXPIRES - 3_000;
    let _clock = crate::InjectedClock::set(reset - 1);
    let (subject, _) = setup(true, false).await;
    let harness = subject.harness();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    let runner = opted_in(&subject, true).await;
    let mut before = card();
    before["limit"]["resets_at_ms"] = json!(reset);
    let owner = Provider::script_tracking_bindings(
        &harness,
        capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(before.clone()),
            Reply::Now(before),
        ],
    )
    .await;
    let (_, params) = start_continuation(&runner, "fixture-reopen-hold").await;
    let held = runner.call("route.account_for", &params).await;
    assert_eq!(held.0, FrameType::Response, "{}", held.1);
    assert_eq!(held.1["result"]["routing_code"], "spend_limit_reached");
    assert_eq!(held.1["result"]["detail"]["card_id"], "fixture-card");

    let admission = request("fixture-unrecorded-prior");
    assert_eq!(
        runner.call("route.account_for", &admission).await.1["code"],
        "spend_limit_reached"
    );
    tracked(&subject).clear_consumer();
    assert_eq!(
        runner.call("route.account_for", &admission).await.1["code"],
        "spend_limit_reached"
    );

    let mut fresh = params.clone();
    fresh["selection_id"] = json!("fixture-fresh-after-period");
    {
        let _expired = crate::InjectedClock::set(reset);
        assert_eq!(runner.call("route.account_for", &params).await, held);
        assert_wait(runner.call("route.account_for", &fresh).await);
    }
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let selection = fresh["selection_id"].as_str().unwrap();
    assert!(harness
        .store()
        .account_read(|tx| tx.continuation(&principal, selection))
        .unwrap()
        .is_none());

    let copy = cortexkit_test_support::ScratchDir::new("spending-continuation-reopen");
    let state = harness.store_path();
    for (source, name) in [
        (state.clone(), "store.db"),
        (state.with_file_name("history.db"), "history.db"),
    ] {
        rusqlite::Connection::open(source)
            .unwrap()
            .execute("VACUUM INTO ?1", [copy.join(name).to_str().unwrap()])
            .unwrap();
    }
    // The catalog fixture uses invented family names; startup validates stored
    // names against the real catalog. Republish the fixture after opening the copy.
    rusqlite::Connection::open(copy.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE model_facts SET family=NULL WHERE provider_id LIKE 'example-%'",
            [],
        )
        .unwrap();
    let reopened = Harness::from_template("spending-continuation-reopen", &copy.join("store.db"));
    let (subject, _) = setup_with_harness(reopened.clone(), true, false).await;
    let path = harness
        .credentials()
        .lock()
        .unwrap()
        .connection_file_path
        .clone();
    {
        // The module still expects a service connection, but the reopened
        // spending transport has not seen a catalog reply yet.
        let shared = reopened.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.connection_file_path = path;
        credentials.spending_tracker =
            crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    }
    let runner = opted_in(&subject, true).await;
    assert_wait(runner.call("route.account_for", &admission).await);
    let _expired = crate::InjectedClock::set(reset);
    assert_eq!(runner.call("route.account_for", &params).await, held);
    assert_wait(runner.call("route.account_for", &fresh).await);
    assert!(reopened
        .store()
        .account_read(|tx| tx.continuation(&principal, selection))
        .unwrap()
        .is_none());

    let returned = Provider::script_tracking_bindings(
        &reopened,
        capable(),
        vec![Reply::Now(allow()), Reply::Now(allow())],
    )
    .await;
    let (ty, offered) = runner.call("route.account_for", &fresh).await;
    assert_eq!(ty, FrameType::Response, "{offered}");
    assert_eq!(offered["result"]["kind"], "offer", "{offered}");
    assert_eq!(
        runner.call("route.account_for", &fresh).await,
        (ty, offered)
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
    let calls = returned.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0]["params"].get("hold_id").is_none());
    assert_eq!(calls[1]["params"]["hold_id"], HOLD);
}
