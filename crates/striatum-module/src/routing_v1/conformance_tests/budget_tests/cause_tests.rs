use super::*;

fn assert_translatable(detail: &Value) {
    let definitions = include_str!("../../budget/spending-causes.json");
    let list: cortexkit_causes::CauseList = serde_json::from_str(definitions).unwrap();
    list.check().unwrap();
    assert_eq!(list.to_json(), definitions);
    let causes = cortexkit_causes::Causes::from_detail(detail).unwrap();
    causes.check().unwrap();
    assert_eq!(causes.as_slice().len(), 1);
    list.allows(causes.first()).unwrap();
}

fn pending() -> Value {
    json!({"decision":"pending", "limit":limit(), "card_id":"sample-card-pending"})
}

#[tokio::test]
async fn spending_legacy_refusals_and_holds_keep_their_full_wire_shape() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for (name, reason, card) in [
        ("pending", None, Some("sample-card-pending")),
        ("implicit-limit", None, None),
        ("explicit-limit", Some("limit_reached"), None),
        ("unsynced", Some("totals_unsynced"), None),
        ("unknown", Some("future_reason"), None),
    ] {
        let (subject, old) = setup(true, false).await;
        let harness = subject.harness();
        let mut total = limit();
        if let Some(reason) = reason {
            total["reason"] = json!(reason);
        }
        if reason == Some("totals_unsynced") {
            total["spent_nanos"] = json!(0);
        }
        let mut detail = json!({"limit":total});
        if let Some(card) = card {
            detail["card_id"] = json!(card);
        }
        let mut verdict = detail.clone();
        verdict["decision"] = json!(if card.is_some() { "pending" } else { "refuse" });
        let owner = Provider::register(
            &harness,
            running_owner(),
            vec![Some(verdict.clone()), Some(allow()), Some(verdict)],
        )
        .await;
        let (ty, direct) = old
            .call("route.account_for", &request("fixture-legacy-direct"))
            .await;
        assert_eq!(ty, FrameType::Error, "{name}: {direct}");
        assert_eq!(
            direct,
            json!({"code":"spend_limit_reached",
                "message":"The configured spending limit was reached.", "detail":detail}),
            "{name}"
        );

        let (_, params) = start_continuation(&old, "fixture-legacy-hold").await;
        let (ty, held) = old.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{name}: {held}");
        assert_eq!(
            held,
            json!({"result":{"kind":"hold","routing_code":"spend_limit_reached",
                "detail":detail,"until_ms":EXPIRES}}),
            "{name}"
        );
        assert_eq!(old.call("route.account_for", &params).await.1, held);
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn held_amount_and_spending_cause_follow_independent_readers_even_on_replay() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    let (subject, old) = setup(true, false).await;
    let harness = subject.harness();
    let amount = "open-spend-limit/v1";
    let causes = "causes/v1";
    let both = bind_reader(&harness, fixture::RUNNER_ONE, &[amount, causes]).await;
    let cause_only = bind_reader(&harness, fixture::RUNNER_ONE, &[causes]).await;
    let amount_only = bind_reader(&harness, fixture::RUNNER_ONE, &[amount]).await;
    let neither = bind_reader(&harness, fixture::RUNNER_ONE, &[FINAL_ON_RESUME]).await;
    let mut detailed = pending();
    detailed["limit"]["held_nanos"] = json!(600_000);
    let readers = [
        (&old, false, false),
        (&both, true, true),
        (&cause_only, false, true),
        (&amount_only, true, false),
        (&neither, false, false),
    ];
    let mut answers = vec![Some(detailed.clone()); readers.len()];
    answers.extend([Some(allow()), Some(detailed.clone())]);
    let owner = Provider::register(&harness, running_owner(), answers).await;
    let expected = |amount: bool, cause: bool| {
        let mut detail = json!({"limit":limit(),"card_id":"sample-card-pending"});
        if amount {
            detail["limit"]["held_nanos"] = json!(600_000);
        }
        if cause {
            detail["causes"] = json!([{"code":"spending_approval_pending","group":"wait"}]);
        }
        detail
    };
    for (route, amount, cause) in readers {
        let (ty, answer) = route
            .call("route.account_for", &request("fixture-held-card"))
            .await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["detail"], expected(amount, cause));
    }
    // The first reader cannot see the breakdown. It must still be stored for
    // a later reader, without leaking either field to the next older one.
    let (_, params) = start_continuation(&old, "fixture-held-replay").await;
    for (route, amount, cause) in readers {
        let (ty, answer) = route.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["detail"], expected(amount, cause));
    }
    assert_eq!(owner.calls.lock().unwrap().len(), readers.len() + 2);

    // AI Model Routing 0.1.1 reads the normalized question and returns the stored
    // answer verbatim after an undo. It cannot filter fields for a runner.
    use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueRequest};
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let stored = harness
        .store()
        .account_read(|tx| tx.continuation(&principal, "fixture-move"))
        .unwrap()
        .unwrap();
    let old_question: ContinueRequest = serde_json::from_str(&stored.body_json).unwrap();
    assert!(old_question.same_question(&serde_json::from_value(params).unwrap()));
    let old_answer: Value = serde_json::from_str(&stored.answer_json).unwrap();
    serde_json::from_value::<ContinueAnswer>(old_answer.clone()).unwrap();
    assert_eq!(
        old_answer,
        json!({"kind":"hold","routing_code":"spend_limit_reached",
        "detail":expected(false, false),"until_ms":EXPIRES})
    );
}

#[tokio::test]
async fn spending_detail_only_changes_on_the_route_that_requested_causes() {
    let (subject, old) = setup(true, false).await;
    let harness = subject.harness();
    let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
    let other = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v10"]).await;
    let owner = Provider::register(&harness, running_owner(), vec![Some(pending()); 6]).await;
    let recorded = include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-spend-limit-v1.1/caller-bearing-with-decision-pause-then-approve.pending.reply.json"));
    let expected: Value = serde_json::from_slice(recorded).unwrap();
    for bearing in [false, true] {
        let mut params = request(if bearing {
            "with-caller"
        } else {
            "without-caller"
        });
        if bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        for (route, enabled) in [(&old, false), (&reader, true), (&other, false)] {
            let (ty, mut reply) = route.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{reply}");
            if enabled {
                assert_translatable(&reply["detail"]);
                assert_eq!(
                    reply["detail"].as_object_mut().unwrap().remove("causes"),
                    Some(json!([{"code":"spending_approval_pending","group":"wait"}]))
                );
            }
            assert_eq!(reply, expected);
        }
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn unavailable_totals_do_not_claim_that_a_limit_was_reached() {
    let (subject, old) = setup(true, true).await;
    let harness = subject.harness();
    let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
    let mut total = limit();
    total["reason"] = json!("totals_unsynced");
    total["spent_nanos"] = json!(0);
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(json!({"decision":"refuse","limit":total})); 2],
    )
    .await;
    for (route, enabled) in [(&reader, true), (&old, false)] {
        let (ty, message) = route
            .call("route.account_for", &request("fixture-totals"))
            .await;
        assert_eq!(ty, FrameType::Error, "{message}");
        assert_eq!(message["code"], "spend_limit_reached");
        let mut detail = json!({"limit":total});
        if enabled {
            detail["causes"] = json!([{"code":"spending_totals_unavailable","group":"connection"}]);
        }
        assert_eq!(message["detail"], detail);
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn only_a_confirmed_spending_limit_names_a_future_period() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for (reason, at, code, group, has_time) in [
        ("limit_reached", EXPIRES, "spending_limit", "limit", true),
        (
            "limit_reached",
            EXPIRES - 10_000,
            "spending_limit",
            "limit",
            false,
        ),
        ("limit_reached", 1 << 53, "spending_limit", "limit", false),
        (
            "future_reason",
            EXPIRES,
            "spending_check_refused",
            "other",
            false,
        ),
        (
            "totals_unsynced",
            EXPIRES,
            "spending_totals_unavailable",
            "connection",
            false,
        ),
    ] {
        let (subject, _) = setup(true, false).await;
        let harness = subject.harness();
        let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
        let mut total = limit();
        total["reason"] = json!(reason);
        total["resets_at_ms"] = json!(at);
        let owner = Provider::register(
            &harness,
            running_owner(),
            vec![
                Some(allow()),
                Some(json!({"decision":"refuse", "limit":total})),
            ],
        )
        .await;
        let (_, params) = start_continuation(&reader, "fixture-limit-period").await;
        let (ty, answer) = reader.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let mut expected = json!({"code":code,"group":group});
        if has_time {
            expected["values"] = json!({"until":at});
        }
        let held = &answer["result"];
        assert_translatable(&held["detail"]);
        assert_eq!(held["detail"]["causes"], json!([expected]), "{answer}");
        assert_eq!(held["until_ms"], at);
        assert_eq!(held["detail"]["limit"], total);
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn replaying_a_spending_hold_uses_the_current_routes_reader() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    for first_reads in [false, true] {
        let (subject, old) = setup(true, false).await;
        let harness = subject.harness();
        let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
        let owner = Provider::register(
            &harness,
            running_owner(),
            vec![
                Some(allow()),
                Some(json!({"decision":"refuse", "limit":limit()})),
            ],
        )
        .await;
        let (_, params) = start_continuation(&old, "fixture-resumed").await;
        for enabled in [first_reads, !first_reads, first_reads] {
            let route = if enabled { &reader } else { &old };
            let (ty, mut held) = route.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{held}");
            if enabled {
                assert_eq!(
                    held["result"]["detail"]
                        .as_object_mut()
                        .unwrap()
                        .remove("causes"),
                    Some(
                        json!([{"code":"spending_limit","group":"limit","values":{"until":EXPIRES}}])
                    )
                );
            }
            assert_eq!(
                held["result"],
                json!({"kind":"hold","routing_code":"spend_limit_reached",
                "detail":{"limit":limit()},"until_ms":EXPIRES})
            );
        }
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
    }
}
