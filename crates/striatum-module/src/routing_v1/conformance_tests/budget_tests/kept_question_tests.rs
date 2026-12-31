use super::pricing_tests::{set_rates, setup_with_rates};
use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

const UNANSWERED: Reply = Reply::Refuse("unavailable");

fn price(subject: &KitSubject, input: f64) {
    set_rates(
        subject,
        [Some(input), Some(5.0)],
        &[("rate.input", input), ("rate.output", 5.0)],
    );
}

async fn tracker(subject: &KitSubject, replies: Vec<Reply>) -> Provider {
    Provider::script_tracking_bindings(&subject.harness(), capable(), replies).await
}

// The service last reported an installed limits owner. An incomplete list
// can show an older program without confirming removal of that installation.
async fn older_tracker(subject: &KitSubject, replies: Vec<Reply>) -> Provider {
    let owner = tracker(subject, replies).await;
    let budget = tracked(subject);
    budget.observe_catalog(&capable(), Some(true), &owner.consumer);
    budget.observe_catalog(&searching_owner(), Some(false), &owner.consumer);
    owner
}

#[tokio::test]
async fn an_unsent_attempt_in_between_keeps_the_unpriced_placement() {
    let (subject, _) = setup_with_rates(true, [None; 2], &[]).await;
    let runner = opted_in(&subject, true).await;
    let modules = unpriced_tests::owner_with(&[
        cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
        cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY,
    ]);
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![UNANSWERED, Reply::Now(allow())],
    )
    .await;
    let budget = tracked(&subject);
    let params = request("fixture-unanswered-unpriced");
    assert_wait(runner.call("route.account_for", &params).await);
    budget.clear_consumer();
    assert_wait(runner.call("route.account_for", &params).await);
    assert_eq!(owner.calls.lock().unwrap().len(), 1);

    budget.observe_catalog(&modules, Some(true), &owner.consumer);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0]["params"].get("est_cost_nanos").is_none());
    assert_eq!(calls[0], calls[1]);
}

#[tokio::test]
async fn an_unsent_attempt_in_between_keeps_the_extension() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = tracker(
        &subject,
        vec![Reply::Now(allow()), UNANSWERED, Reply::Now(allow())],
    )
    .await;
    let budget = tracked(&subject);
    let (_, params) = start_continuation(&runner, "fixture-unanswered-extension").await;
    assert_wait(runner.call("route.account_for", &params).await);
    budget.clear_consumer();
    assert_wait(runner.call("route.account_for", &params).await);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    budget.observe_catalog(&capable(), Some(true), &owner.consumer);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[1]["params"]["hold_id"], HOLD);
    assert_eq!(calls[1], calls[2]);
}

#[tokio::test]
async fn a_repriced_extension_checks_the_old_question_then_retries_on_its_own_terms() {
    let (subject, _) = setup(true, false).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, true).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(allow()),
            UNANSWERED,
            Reply::Now(allow()),
            Reply::Now(allow()),
        ],
    )
    .await;
    let (_, params) = start_continuation(&runner, "fixture-unanswered-repriced-extension").await;
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 3.0);
    let (ty, moved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{moved}");
    assert_eq!(moved["code"], "account_selection_unavailable", "{moved}");
    assert!(
        moved["message"].as_str().unwrap().contains("price changed"),
        "{moved}"
    );
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_eq!(calls[1], calls[2]);
    assert_eq!(calls[3]["method"], "budget.verdict");
    assert_eq!(calls[3]["params"]["hold_id"], HOLD);
    assert_ne!(
        calls[3]["params"]["request_id"],
        calls[1]["params"]["request_id"]
    );
}

#[tokio::test]
async fn a_new_selection_neither_repeats_nor_retires_an_unanswered_extension() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(allow()),
            UNANSWERED,
            UNANSWERED,
            Reply::Now(allow()),
        ],
    )
    .await;
    let (_, first) = start_continuation(&runner, "fixture-unanswered-two-moves").await;
    assert_wait(runner.call("route.account_for", &first).await);
    let mut second = first.clone();
    second["selection_id"] = json!("fixture-second-move");
    assert_wait(runner.call("route.account_for", &second).await);

    let (ty, answer) = runner.call("route.account_for", &first).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_ne!(
        calls[1]["params"]["request_id"],
        calls[2]["params"]["request_id"]
    );
    assert_eq!(calls[1], calls[3]);
}

#[tokio::test]
async fn a_lost_placement_releases_the_old_hold_before_asking_with_a_new_login_or_price() {
    let _deadline = RealVerdictDeadline::keep();
    for changed_login in [true, false] {
        let (subject, _) = setup(true, !changed_login).await;
        let runner = opted_in(&subject, true).await;
        price(&subject, 2.0);
        let mut fresh_hold = allow();
        fresh_hold["hold_id"] = json!("fixture-new-placement-hold");
        let owner = older_tracker(
            &subject,
            vec![
                Reply::Never,
                Reply::Lookup {
                    previous: 0,
                    hit: allow(),
                    miss: json!({"decision":"refuse", "limit":limit()}),
                },
                Reply::Now(json!({"released":true})),
                Reply::Now(fresh_hold.clone()),
            ],
        )
        .await;
        let id = "fixture-unanswered-then-moved";
        let params = request(id);
        let (first, ()) = tokio::join!(
            runner.call("route.account_for", &params),
            owner.expire_verdict()
        );
        assert_wait(first);
        let original = owner.calls.lock().unwrap()[0].clone();
        assert!(original["params"].get("strict_placement").is_none());
        if changed_login {
            withdraw_credential(
                &subject,
                original["params"]["credential_id"].as_str().unwrap(),
            );
        } else {
            price(&subject, 3.0);
        }

        let (ty, moved) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{moved}");
        assert_eq!(moved["code"], "account_selection_unavailable", "{moved}");
        assert!(
            moved["message"]
                .as_str()
                .unwrap()
                .contains(if changed_login {
                    "login changed"
                } else {
                    "price changed"
                }),
            "{moved}"
        );
        no_admission(&subject, id);
        wait_for_owner_calls(&owner, 3).await;
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(
            answer["result"]["budget_hold"]["hold_id"],
            fresh_hold["hold_id"]
        );
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert_eq!(calls[1], original);
        assert_eq!(
            calls[2],
            json!({"method":"budget.release", "params":{"hold_id":HOLD}})
        );
        assert_eq!(
            calls[3]["params"]["request_id"],
            original["params"]["request_id"]
        );
        if changed_login {
            assert_ne!(
                calls[3]["params"]["credential_id"],
                original["params"]["credential_id"]
            );
            assert_eq!(
                calls[3]["params"]["credential_id"],
                answer["result"]["account"]["credential_id"]
            );
        } else {
            assert!(
                calls[3]["params"]["est_cost_nanos"].as_u64().unwrap()
                    > original["params"]["est_cost_nanos"].as_u64().unwrap()
            );
        }
    }
}

#[derive(Clone, Copy)]
enum FirstRelease {
    Confirmed,
    Unconfirmed,
    Timeout,
}

async fn wait_for_owner_calls(owner: &Provider, count: usize) {
    while owner.calls.lock().unwrap().len() < count {
        owner.received.notified().await;
    }
}

fn assert_excluded(harness: &Harness) {
    let records = harness
        .store()
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    assert_eq!(records.exclusions().len(), 1);
    assert!(records.release_is_excluded(BUDGET_MODULE, HOLD));
}

async fn obsolete_hold_does_not_authorize_changed_terms(
    changed_login: bool,
    first_release: FirstRelease,
) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, _) = setup(true, !changed_login).await;
    let runner = opted_in(&subject, true).await;
    price(&subject, 2.0);
    let mut fresh_hold = allow();
    fresh_hold["hold_id"] = json!("fixture-fresh-after-release");
    let mut replies = vec![Reply::Never, Reply::Now(allow())];
    replies.push(match first_release {
        FirstRelease::Confirmed => Reply::Now(json!({"released":true})),
        FirstRelease::Unconfirmed => Reply::Now(json!({"released":false})),
        FirstRelease::Timeout => Reply::Never,
    });
    replies.extend([
        Reply::Now(allow()),
        Reply::Now(json!({"released":true})),
        Reply::Now(fresh_hold.clone()),
    ]);
    let owner = older_tracker(&subject, replies).await;
    let id = "fixture-obsolete-placement";
    let params = request(id);
    let (first, ()) = tokio::join!(
        runner.call("route.account_for", &params),
        owner.expire_call(1)
    );
    assert_wait(first);
    let original = owner.calls.lock().unwrap()[0].clone();
    assert!(original["params"].get("strict_placement").is_none());
    if changed_login {
        withdraw_credential(
            &subject,
            original["params"]["credential_id"].as_str().unwrap(),
        );
    } else {
        price(&subject, 3.0);
    }
    let release = json!({"method":"budget.release", "params":{"hold_id":HOLD}});
    let (ty, moved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{moved}");
    assert_eq!(moved["code"], "account_selection_unavailable", "{moved}");
    assert!(
        moved["message"]
            .as_str()
            .unwrap()
            .contains(if changed_login {
                "login changed"
            } else {
                "price changed"
            }),
        "{moved}"
    );
    if matches!(first_release, FirstRelease::Timeout) {
        owner.expire_call(3).await;
    } else {
        wait_for_owner_calls(&owner, 3).await;
    }
    assert_excluded(&subject.harness());
    assert_eq!(
        *owner.calls.lock().unwrap(),
        [original.clone(), original.clone(), release.clone()]
    );
    no_admission(&subject, id);
    let harness = subject.harness();
    let connection = harness
        .credentials()
        .lock()
        .unwrap()
        .connection_file_path
        .clone();
    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "release-exclusion-reopen");
    let (subject, _) = setup_with_harness(reopened.clone(), true, false).await;
    let budget = crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    {
        let shared = reopened.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.spending_tracker = budget.clone();
        credentials.connection_file_path = connection;
    }
    budget.observe_catalog(&capable(), Some(true), &owner.consumer);
    assert_excluded(&reopened);
    let runner = opted_in(&subject, true).await;
    if changed_login {
        withdraw_credential(
            &subject,
            original["params"]["credential_id"].as_str().unwrap(),
        );
    }
    price(&subject, if changed_login { 2.0 } else { 3.0 });

    let changed_terms = |question: &Value| {
        assert_eq!(question["method"], "budget.verdict");
        assert_eq!(question["params"]["request_id"], id);
        assert!(question["params"].get("hold_id").is_none());
        if changed_login {
            assert_ne!(
                question["params"]["credential_id"],
                original["params"]["credential_id"]
            );
        } else {
            assert!(
                question["params"]["est_cost_nanos"].as_u64().unwrap()
                    > original["params"]["est_cost_nanos"].as_u64().unwrap()
            );
        }
    };

    assert_wait(runner.call("route.account_for", &params).await);
    no_admission(&subject, id);
    {
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 5, "{calls:?}");
        changed_terms(&calls[3]);
        assert_eq!(calls[4], release);
    }

    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        answer["result"]["budget_hold"]["hold_id"],
        fresh_hold["hold_id"]
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 6, "{calls:?}");
    let last = calls.last().unwrap();
    changed_terms(last);
    if changed_login {
        assert_eq!(
            answer["result"]["account"]["credential_id"],
            last["params"]["credential_id"]
        );
    }
}

#[tokio::test]
async fn unconfirmed_release_does_not_let_another_login_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(true, FirstRelease::Unconfirmed).await;
}

#[tokio::test]
async fn unconfirmed_release_does_not_let_a_higher_price_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(false, FirstRelease::Unconfirmed).await;
}

#[tokio::test]
async fn a_timed_out_release_retries_only_after_the_hold_is_reoffered() {
    obsolete_hold_does_not_authorize_changed_terms(false, FirstRelease::Timeout).await;
}

#[tokio::test]
async fn release_exclusion_order_failed_save_keeps_the_approved_terms_without_strict_placement() {
    for wait_capable in [true, false] {
        let (subject, legacy) = setup(true, true).await;
        let waiter = opted_in(&subject, true).await;
        price(&subject, 2.0);
        let owner = older_tracker(
            &subject,
            vec![
                UNANSWERED,
                Reply::Now(allow()),
                Reply::Now(allow()),
                Reply::Now(allow()),
            ],
        )
        .await;
        let id = "fixture-obsolete-unsaved";
        let params = request(id);
        assert_wait(waiter.call("route.account_for", &params).await);
        let harness = subject.harness();
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_exclusion BEFORE INSERT ON spending_release_exclusion
             BEGIN SELECT RAISE(FAIL, 'fixture exclusion failure'); END;",
                )
            })
            .unwrap();
        price(&subject, 3.0);
        assert_wait(waiter.call("route.account_for", &params).await);
        no_admission(&subject, id);
        assert_eq!(owner.calls.lock().unwrap().len(), 2);

        let runner = if wait_capable { &waiter } else { &legacy };
        let (ty, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{refused}");
        assert_eq!(
            refused["code"],
            if wait_capable {
                "spend_check_unavailable"
            } else {
                "account_selection_unavailable"
            }
        );
        no_admission(&subject, id);
        assert_eq!(owner.calls.lock().unwrap().len(), 3);

        price(&subject, 2.0);
        let (ty, grant) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{grant}");
        assert_eq!(grant["result"]["budget_hold"]["hold_id"], HOLD);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
        assert_eq!(
            calls[0]["params"]["est_cost_nanos"],
            calls[3]["params"]["est_cost_nanos"]
        );
        assert_ne!(
            calls[0]["params"]["est_cost_nanos"],
            calls[2]["params"]["est_cost_nanos"]
        );
        let records = harness
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        assert!(records.exclusions().is_empty());
    }
}

#[tokio::test]
async fn release_claiming_success_does_not_let_another_login_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(true, FirstRelease::Confirmed).await;
}

#[tokio::test]
async fn release_claiming_success_does_not_let_a_higher_price_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(false, FirstRelease::Confirmed).await;
}

#[tokio::test]
async fn a_legacy_grant_replays_without_releasing_an_excluded_hold_again() {
    for caller_bearing in [false, true] {
        let (subject, legacy) = setup(true, true).await;
        let opted = opted_in(&subject, true).await;
        price(&subject, 2.0);
        let mut fresh = allow();
        fresh["hold_id"] = json!("fixture-fresh-legacy-hold");
        let owner = older_tracker(
            &subject,
            vec![
                UNANSWERED,
                Reply::Now(allow()),
                Reply::Now(json!({"released":false})),
                Reply::Now(allow()),
                Reply::Now(json!({"released":true})),
                Reply::Now(fresh.clone()),
            ],
        )
        .await;
        let mut params = request("fixture-prior-legacy-grant");
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        assert_wait(opted.call("route.account_for", &params).await);
        price(&subject, 3.0);
        let (ty, moved) = opted.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{moved}");
        assert!(
            moved["message"].as_str().unwrap().contains("price changed"),
            "{moved}"
        );
        wait_for_owner_calls(&owner, 3).await;
        assert_excluded(&subject.harness());

        let (ty, excluded) = legacy.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{excluded}");
        assert_eq!(excluded["code"], "account_selection_unavailable");
        no_admission(&subject, "fixture-prior-legacy-grant");

        let (ty, committed) = legacy.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{committed}");
        assert_eq!(
            committed["result"]["budget_hold"]["hold_id"],
            fresh["hold_id"]
        );
        let through_commit = owner.calls.lock().unwrap().clone();
        assert_eq!(through_commit.len(), 6);
        assert_eq!(
            through_commit[4],
            json!({"method":"budget.release","params":{"hold_id":HOLD}})
        );
        let (ty, replay) = opted.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{replay}");
        assert_eq!(
            replay["result"]["budget_hold"],
            committed["result"]["budget_hold"]
        );
        assert_eq!(
            replay["result"]["reason"]["decision_id"],
            committed["result"]["reason"]["decision_id"]
        );
        let mut changed_body = params;
        changed_body["conversation_key"] = json!("fixture-different-question");
        let (ty, changed) = opted.call("route.account_for", &changed_body).await;
        assert_eq!(ty, FrameType::Error, "{changed}");
        assert_eq!(changed["code"], "admission_conflict", "{changed}");
        assert_eq!(
            *owner.calls.lock().unwrap(),
            through_commit,
            "committed replay and body conflict must not contact the owner"
        );
    }
}

#[tokio::test]
async fn a_replacement_owner_is_not_given_an_unresolved_hold_with_the_same_id() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    price(&subject, 2.0);
    let issuer = older_tracker(
        &subject,
        vec![
            UNANSWERED,
            Reply::Now(allow()),
            Reply::Now(json!({"released":false})),
        ],
    )
    .await;
    let params = request("fixture-obsolete-other-issuer");
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 3.0);
    let (ty, moved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{moved}");
    assert!(
        moved["message"].as_str().unwrap().contains("price changed"),
        "{moved}"
    );
    wait_for_owner_calls(&issuer, 3).await;
    assert_excluded(&subject.harness());
    let mut modules = capable();
    modules[0]["module_id"] = json!("fixture-other-spending-owner");
    let replacement = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(allow())],
    )
    .await;
    tracked(&subject).observe_catalog(&modules, Some(true), &replacement.consumer);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = issuer.calls.lock().unwrap();
    let release = json!({"method":"budget.release", "params":{"hold_id":HOLD}});
    assert_eq!(&calls[2..], [release]);
    let calls = replacement.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert!(calls[0]["params"].get("hold_id").is_none());
}

#[tokio::test]
async fn expiry_lets_routing_ask_again_but_does_not_make_an_obsolete_id_usable() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    price(&subject, 2.0);
    let mut fresh = allow();
    fresh["hold_id"] = json!("fixture-fresh-after-expiry");
    fresh["hold_expires_at_ms"] = json!(EXPIRES + 60_000);
    let owner = older_tracker(
        &subject,
        vec![
            UNANSWERED,
            Reply::Now(allow()),
            Reply::Now(json!({"released":false})),
            Reply::Now(allow()),
            Reply::Now(fresh.clone()),
        ],
    )
    .await;
    let id = "fixture-obsolete-expired";
    let params = request(id);
    assert_wait(runner.call("route.account_for", &params).await);
    price(&subject, 3.0);
    let (ty, moved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{moved}");
    assert_eq!(moved["code"], "account_selection_unavailable");
    assert!(
        moved["message"].as_str().unwrap().contains("price changed"),
        "{moved}"
    );
    wait_for_owner_calls(&owner, 3).await;
    assert_excluded(&subject.harness());
    no_admission(&subject, id);
    let _later = crate::InjectedClock::set(EXPIRES + 1);
    assert_wait(runner.call("route.account_for", &params).await);
    no_admission(&subject, id);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], fresh["hold_id"]);
    assert_eq!(owner.calls.lock().unwrap()[3]["method"], "budget.verdict");
    assert_eq!(owner.calls.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn a_legacy_binding_does_not_inherit_the_unanswered_strict_question() {
    let (subject, legacy) = setup(true, true).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, true).await;
    let owner = tracker(&subject, vec![UNANSWERED, Reply::Now(allow())]).await;
    let params = request("fixture-unanswered-strict-legacy");
    assert_wait(runner.call("route.account_for", &params).await);
    let (ty, answer) = legacy.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["params"]["strict_placement"], true);
    assert!(calls[1]["params"].get("strict_placement").is_none());
}

#[tokio::test]
async fn ending_an_unanswered_admission_does_not_withdraw_an_unseen_card() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let mut modules = capable();
    modules[0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!(cortexkit_role_budget::BUDGET_CARD_WAIT_CAPABILITY));
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        modules,
        vec![UNANSWERED, Reply::Now(allow())],
    )
    .await;
    let id = "fixture-ended-unanswered";
    let params = request(id);
    assert_wait(runner.call("route.account_for", &params).await);
    let (ty, body) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{body}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["method"], "budget.verdict");
    assert_ne!(
        calls[0]["params"]["decision_id"],
        calls[1]["params"]["decision_id"]
    );
}

fn reopen_spending(subject: &KitSubject, owner: &Provider) {
    let harness = subject.harness();
    let budget = crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    budget.observe_catalog(&capable(), Some(true), &owner.consumer);
    harness.credentials().lock().unwrap().spending_tracker = budget;
}

#[tokio::test]
async fn strict_retries_compare_live_terms_before_and_after_reopening() {
    for (change, reopen) in [
        ("lower", false),
        ("lower", true),
        ("higher", true),
        ("login", true),
        ("none", true),
    ] {
        let (subject, _) = setup(true, change != "login").await;
        let runner = opted_in(&subject, true).await;
        price(&subject, 2.0);
        let owner = tracker(
            &subject,
            vec![
                UNANSWERED,
                Reply::StrictRepeat {
                    previous: (change != "none").then_some(0),
                    covered: allow(),
                },
            ],
        )
        .await;
        let params = request("fixture-unanswered-strict-terms");
        assert_wait(runner.call("route.account_for", &params).await);
        let prior = owner.calls.lock().unwrap()[0].clone();
        if reopen {
            reopen_spending(&subject, &owner);
        }
        match change {
            "lower" => price(&subject, 1.0),
            "higher" | "none" => price(&subject, 3.0),
            "login" => {
                withdraw_credential(&subject, prior["params"]["credential_id"].as_str().unwrap())
            }
            _ => unreachable!(),
        }
        let (ty, answer) = runner.call("route.account_for", &params).await;
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{change}: {answer}; {calls:?}");
        if change == "lower" || change == "none" {
            assert_eq!(ty, FrameType::Response, "{change}: {answer}");
            assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
        } else {
            assert_eq!(ty, FrameType::Error, "{change}: {answer}");
            assert_eq!(
                answer["detail"]["reason"], "spending_placement_changed",
                "{answer}"
            );
        }
        assert_eq!(calls[1]["params"]["strict_placement"], true);
        if reopen {
            assert_ne!(calls[1], prior, "after reopening, send the live terms");
            assert_eq!(
                calls[1]["params"]["request_id"],
                prior["params"]["request_id"]
            );
            match change {
                "lower" => assert!(
                    calls[1]["params"]["est_cost_nanos"].as_u64()
                        < prior["params"]["est_cost_nanos"].as_u64()
                ),
                "higher" | "none" => assert!(
                    calls[1]["params"]["est_cost_nanos"].as_u64()
                        > prior["params"]["est_cost_nanos"].as_u64()
                ),
                "login" => assert_ne!(
                    calls[1]["params"]["credential_id"],
                    prior["params"]["credential_id"]
                ),
                _ => unreachable!(),
            }
        } else {
            assert_eq!(
                calls[1], prior,
                "the earlier amount covers the lower amount"
            );
        }
    }
}

#[tokio::test]
async fn reopening_after_a_legacy_check_asks_for_strict_current_terms() {
    let (subject, _) = setup(true, true).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, true).await;
    let owner = older_tracker(&subject, vec![UNANSWERED, Reply::Now(allow())]).await;
    let params = request("fixture-unanswered-reopened-placement");
    assert_wait(runner.call("route.account_for", &params).await);
    reopen_spending(&subject, &owner);
    price(&subject, 3.0);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[1]["params"]["request_id"],
        calls[0]["params"]["request_id"]
    );
    assert!(
        calls[1]["params"]["est_cost_nanos"].as_u64()
            > calls[0]["params"]["est_cost_nanos"].as_u64()
    );
}

#[tokio::test]
async fn durable_reopen_checks_a_different_login_and_price_on_both_surfaces() {
    use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

    for (has_prior, caller_bearing) in [(true, false), (true, true), (false, false), (false, true)]
    {
        let (subject, _) = setup(true, false).await;
        let harness = subject.harness();
        let expected = ModelSpendState {
            catalog: Some(ModelSpendCatalog::LimitsKnown),
            owner_module_id: Some(BUDGET_MODULE.into()),
            limits: ModelSpendLimits::Set,
            multiple_owners: false,
        };
        harness.store().put_model_spend_state(&expected).unwrap();
        price(&subject, 2.0);
        let runner = opted_in(&subject, true).await;
        let mut current = allow();
        current["hold_id"] = json!("fixture-current-terms");
        let owner = tracker(
            &subject,
            vec![
                UNANSWERED,
                if has_prior {
                    Reply::StrictRepeat {
                        previous: Some(0),
                        covered: allow(),
                    }
                } else {
                    Reply::Now(current)
                },
            ],
        )
        .await;
        reopen_spending(&subject, &owner);
        let id = "fixture-durable-reopen-terms";
        let mut params = request(id);
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        assert_wait(runner.call("route.account_for", &params).await);
        let prior = owner.calls.lock().unwrap()[0].clone();
        let connection = harness
            .credentials()
            .lock()
            .unwrap()
            .connection_file_path
            .clone();

        let reopened = spend_kit_tests::reopen_checkpoint(&harness, "durable-reopen-terms");
        let (subject, _) = setup_with_harness(reopened.clone(), true, false).await;
        assert_eq!(reopened.store().model_spend_state().unwrap(), expected);
        let budget = crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
        {
            let shared = reopened.credentials();
            let mut credentials = shared.lock().unwrap();
            credentials.spending_tracker = budget.clone();
            credentials.connection_file_path = connection;
        }
        let runner = opted_in(&subject, true).await;
        withdraw_credential(&subject, prior["params"]["credential_id"].as_str().unwrap());
        price(&subject, 3.0);
        assert_wait(runner.call("route.account_for", &params).await);
        no_admission(&subject, id);
        assert_eq!(owner.calls.lock().unwrap().len(), 1);

        budget.observe_catalog(&capable(), Some(true), &owner.consumer);
        let (ty, answer) = runner.call("route.account_for", &params).await;
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}: {answer}");
        let new = &calls[1]["params"];
        assert_eq!(new["request_id"], prior["params"]["request_id"]);
        assert_ne!(new["credential_id"], prior["params"]["credential_id"]);
        assert!(new["est_cost_nanos"].as_u64() > prior["params"]["est_cost_nanos"].as_u64());
        assert!(new.get("hold_id").is_none());
        if has_prior {
            assert_eq!(new["strict_placement"], true);
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(
                answer["detail"]["reason"], "spending_placement_changed",
                "{answer}"
            );
            no_admission(&subject, id);
        } else {
            assert_eq!(new["strict_placement"], true);
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(
                answer["result"]["budget_hold"]["hold_id"],
                "fixture-current-terms"
            );
            assert_eq!(
                answer["result"]["account"]["credential_id"],
                new["credential_id"]
            );
        }
    }
}

#[tokio::test]
async fn a_definite_owner_removal_ends_the_old_question() {
    let (subject, _) = setup(true, true).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, true).await;
    let owner = tracker(&subject, vec![UNANSWERED, Reply::Now(allow())]).await;
    let budget = tracked(&subject);
    let params = request("fixture-unanswered-owner-removed");
    assert_wait(runner.call("route.account_for", &params).await);
    budget.observe_catalog(&json!([]), Some(true), &owner.consumer);
    budget.observe_catalog(&capable(), Some(true), &owner.consumer);
    price(&subject, 3.0);

    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_ne!(
        calls[1]["params"]["est_cost_nanos"],
        calls[0]["params"]["est_cost_nanos"]
    );
}
