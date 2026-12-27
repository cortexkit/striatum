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

#[tokio::test]
async fn an_unsent_attempt_in_between_keeps_the_unpriced_placement() {
    let (subject, _) = setup_with_rates(true, [None; 2], &[]).await;
    let runner = opted_in(&subject, false).await;
    let modules = unpriced_tests::owner_with(&[
        cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY,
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
    let runner = opted_in(&subject, false).await;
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
    let runner = opted_in(&subject, false).await;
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
    let runner = opted_in(&subject, false).await;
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
    for changed_login in [true, false] {
        let (subject, _) = setup(true, !changed_login).await;
        let runner = opted_in(&subject, false).await;
        price(&subject, 2.0);
        let mut fresh_hold = allow();
        fresh_hold["hold_id"] = json!("fixture-new-placement-hold");
        let owner = tracker(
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

async fn obsolete_hold_does_not_authorize_changed_terms(changed_login: bool, released: bool) {
    let (subject, _) = setup(true, !changed_login).await;
    let runner = opted_in(&subject, false).await;
    price(&subject, 2.0);
    let mut fresh_hold = allow();
    fresh_hold["hold_id"] = json!("fixture-fresh-after-release");
    let (answer_fifth, fifth) = tokio::sync::oneshot::channel();
    let owner = tracker(
        &subject,
        vec![
            Reply::Never,
            Reply::Now(allow()),
            Reply::Now(json!({"released":released})),
            Reply::Now(allow()),
            Reply::Wait(fifth),
            Reply::Now(fresh_hold.clone()),
        ],
    )
    .await;
    let id = "fixture-obsolete-placement";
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
    let release = json!({"method":"budget.release", "params":{"hold_id":HOLD}});
    let (ty, moved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{moved}");
    assert_eq!(moved["code"], "account_selection_unavailable", "{moved}");
    assert_eq!(
        *owner.calls.lock().unwrap(),
        [original.clone(), original.clone(), release.clone()]
    );
    no_admission(&subject, id);

    let changed_terms = |question: &Value| {
        assert_eq!(question["method"], "budget.verdict");
        assert_eq!(question["params"]["request_id"], id);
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

    tokio::join!(
        async {
            let (ty, stale) = runner.call("route.account_for", &params).await;
            let repeated = owner.calls.lock().unwrap()[3].clone();
            assert_eq!(
            ty, FrameType::Error,
            "obsolete hold was attached after released={released}, changed_login={changed_login}: {stale}; original question: {original}; retry: {repeated}"
        );
            no_admission(&subject, id);
            if released {
                changed_terms(&repeated);
            } else {
                assert_eq!(
                    repeated, original,
                    "fresh terms sent before release was confirmed"
                );
                assert_eq!(owner.calls.lock().unwrap()[4], release);
            }

            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(
                answer["result"]["budget_hold"]["hold_id"],
                fresh_hold["hold_id"]
            );
            let last = owner.calls.lock().unwrap().last().unwrap().clone();
            changed_terms(&last);
            if changed_login {
                assert_eq!(
                    answer["result"]["account"]["credential_id"],
                    last["params"]["credential_id"]
                );
            }
        },
        async {
            // A second release is required after an unconfirmed one. After the
            // owner claimed success it may instead be asked directly for a new hold.
            let next = loop {
                if let Some(call) = owner.calls.lock().unwrap().get(4).cloned() {
                    break call;
                }
                owner.received.notified().await;
            };
            let reply = if next["method"] == "budget.release" {
                assert_eq!(next, release);
                json!({"released":true})
            } else if released {
                fresh_hold.clone()
            } else {
                allow()
            };
            answer_fifth.send(reply).unwrap();
        }
    );
}

#[tokio::test]
async fn unconfirmed_release_does_not_let_another_login_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(true, false).await;
}

#[tokio::test]
async fn unconfirmed_release_does_not_let_a_higher_price_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(false, false).await;
}

#[tokio::test]
async fn release_claiming_success_does_not_let_another_login_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(true, true).await;
}

#[tokio::test]
async fn release_claiming_success_does_not_let_a_higher_price_take_the_obsolete_hold() {
    obsolete_hold_does_not_authorize_changed_terms(false, true).await;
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
    let runner = opted_in(&subject, false).await;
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
async fn reopening_without_strict_placement_asks_for_current_terms() {
    let (subject, _) = setup(true, true).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, false).await;
    let owner = tracker(&subject, vec![UNANSWERED, Reply::Now(allow())]).await;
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
async fn a_definite_owner_removal_ends_the_old_question() {
    let (subject, _) = setup(true, true).await;
    price(&subject, 2.0);
    let runner = opted_in(&subject, false).await;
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
