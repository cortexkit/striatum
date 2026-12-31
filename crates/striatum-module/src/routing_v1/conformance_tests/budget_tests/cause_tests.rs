use super::*;
use cortexkit_role_budget::SpendLimitReached;
use cortexkit_role_routing::{
    account_continue::{ContinueAnswer, ContinueRequest},
    errors::Refusal,
};

const PENDING_CAUSE: &str = r#"[{"code":"spending_approval_pending","group":"wait"}]"#;
const LIMIT_CAUSE: &str =
    r#"[{"code":"spending_limit","group":"limit","values":{"until":1900000000000}}]"#;

fn assert_spending_pair(before: &Value, after: &mut Value, canonical: &str) {
    use cortexkit_causes::Causes;

    // The strict spending reader can expect its re-encoding to match. Exercise
    // the shared detail type without assuming a downstream reader uses it.
    for detail in [before, &*after] {
        let reader: SpendLimitReached = serde_json::from_value(detail.clone()).unwrap();
        assert_eq!(serde_json::to_value(reader).unwrap(), *detail);
    }
    let array = after.as_object_mut().unwrap().remove("causes").unwrap();
    assert_eq!(array, serde_json::from_str::<Value>(canonical).unwrap());
    let entries: Causes = serde_json::from_value(array).unwrap();
    entries.check().unwrap();
    assert!(entries.first().started.is_none());
    crate::causes::registered_list()
        .allows(entries.first())
        .unwrap();
    assert_eq!(serde_json::to_string(&entries).unwrap(), canonical);
    assert_eq!(&*after, before);
}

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
    let mut samples = Vec::new();
    for (name, reason, card, canonical) in [
        ("pending", None, Some("sample-card-pending"), PENDING_CAUSE),
        ("implicit-limit", None, None, LIMIT_CAUSE),
        ("explicit-limit", Some("limit_reached"), None, LIMIT_CAUSE),
        (
            "unsynced",
            Some("totals_unsynced"),
            None,
            r#"[{"code":"spending_totals_unavailable","group":"connection"}]"#,
        ),
        (
            "declined",
            Some("declined"),
            None,
            r#"[{"code":"spending_declined","group":"permission"}]"#,
        ),
        (
            "unknown",
            Some("future_reason"),
            None,
            r#"[{"code":"spending_check_refused","group":"other"}]"#,
        ),
    ] {
        let (subject, old) = setup(true, false).await;
        let harness = subject.harness();
        let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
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
            vec![
                Some(verdict.clone()),
                Some(verdict.clone()),
                Some(allow()),
                Some(verdict),
            ],
        )
        .await;
        let direct_params = request("fixture-legacy-direct");
        let (ty, direct_old) = old.call_raw("route.account_for", &direct_params).await;
        let direct: Value = serde_json::from_slice(&direct_old).unwrap();
        assert_eq!(ty, FrameType::Error, "{name}: {direct}");
        let message = if name == "declined" {
            "The cost of this request was not allowed."
        } else {
            "The configured spending limit was reached."
        };
        assert_eq!(
            direct,
            json!({"code":"spend_limit_reached",
                "message":message, "detail":detail}),
            "{name}"
        );
        let (ty, direct_new) = reader.call_raw("route.account_for", &direct_params).await;
        assert_eq!(ty, FrameType::Error, "{name}");
        let before: Refusal = serde_json::from_slice(&direct_old).unwrap();
        let after: Refusal = serde_json::from_slice(&direct_new).unwrap();
        assert_eq!(after.code, before.code, "{name}");
        assert_eq!(after.message, before.message, "{name}");
        assert_eq!(after.wait_until_ms(), before.wait_until_ms(), "{name}");
        let mut direct_after: Value = serde_json::from_slice(&direct_new).unwrap();
        assert_spending_pair(&direct["detail"], &mut direct_after["detail"], canonical);
        assert_eq!(direct_after, direct, "{name}");

        let (_, params) = start_continuation(&old, "fixture-legacy-hold").await;
        let (ty, held_old) = old.call_raw("route.account_for", &params).await;
        let held: Value = serde_json::from_slice(&held_old).unwrap();
        assert_eq!(ty, FrameType::Response, "{name}: {held}");
        assert_eq!(
            held,
            json!({"result":{"kind":"hold","routing_code":"spend_limit_reached",
                "detail":detail,"until_ms":EXPIRES}}),
            "{name}"
        );
        let (ty, held_new) = reader.call_raw("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{name}");
        let mut new_body: Value = serde_json::from_slice(&held_new).unwrap();
        let (ContinueAnswer::Hold(before), ContinueAnswer::Hold(after)) = (
            serde_json::from_value(held["result"].clone()).unwrap(),
            serde_json::from_value(new_body["result"].clone()).unwrap(),
        ) else {
            panic!("expected a hold for both readers: {name}");
        };
        assert_eq!(after.routing_code, before.routing_code, "{name}");
        assert_eq!(after.until_ms, before.until_ms, "{name}");
        assert_spending_pair(
            &held["result"]["detail"],
            &mut new_body["result"]["detail"],
            canonical,
        );
        assert_eq!(new_body, held, "{name}");
        assert_eq!(
            old.call_raw("route.account_for", &params).await,
            (FrameType::Response, held_old.clone())
        );
        assert_eq!(owner.calls.lock().unwrap().len(), 4);
        samples.push(json!({"case":name,
            "direct":{"frame":"ERROR","legacy":String::from_utf8(direct_old).unwrap(),
                "causes_v1":String::from_utf8(direct_new).unwrap()},
            "hold":{"frame":"RESPONSE","legacy":String::from_utf8(held_old).unwrap(),
                "causes_v1":String::from_utf8(held_new).unwrap()}
        }));
    }
    if let Some(path) = std::env::var_os("CAPTURE_SPENDING_CAUSE_PAIRS") {
        std::fs::write(path, serde_json::to_vec_pretty(&samples).unwrap()).unwrap();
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

    // The 0.1.1 replay path checks the saved question and returns the saved
    // answer without projecting it for the reader. Check these stored shapes
    // with the shared routing decoder, not a running 0.1.1 module.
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
async fn replaying_a_malformed_spending_hold_only_hides_unnegotiated_fields() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    let (subject, old) = setup(true, false).await;
    let harness = subject.harness();
    let amount = "open-spend-limit/v1";
    let causes = "causes/v1";
    let both = bind_reader(&harness, fixture::RUNNER_ONE, &[amount, causes]).await;
    let cause_only = bind_reader(&harness, fixture::RUNNER_ONE, &[causes]).await;
    let amount_only = bind_reader(&harness, fixture::RUNNER_ONE, &[amount]).await;
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (_, params) = start_continuation(&old, "fixture-malformed-hold").await;
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let mut total = limit();
    total["reason"] = json!(17);
    total["future_limit"] = json!("opaque limit metadata");
    let opaque = json!({"causes": ["opaque nested value"], "held_nanos": 11});
    let existing_cause = json!([{"code":"spending_approval_pending","group":"wait"}]);
    for (id, legacy_detail, saved_causes, saved_amount) in [
        (
            "fixture-malformed-limit",
            json!({"limit":total,"opaque":opaque}),
            Some(existing_cause.clone()),
            Some(600_000),
        ),
        (
            "fixture-missing-limit",
            json!({"card_id":"fixture-card","opaque":opaque}),
            Some(existing_cause),
            None,
        ),
        (
            "fixture-scalar-limit",
            json!({"limit":"opaque limit"}),
            None,
            None,
        ),
        ("fixture-scalar-detail", json!("opaque detail"), None, None),
    ] {
        let hold = |show_amount, show_causes| {
            let mut detail = legacy_detail.clone();
            if let Some(held) = saved_amount.filter(|_| show_amount) {
                detail["limit"]["held_nanos"] = json!(held);
            }
            if let Some(causes) = saved_causes.as_ref().filter(|_| show_causes) {
                detail["causes"] = causes.clone();
            }
            json!({"kind":"hold","routing_code":"spend_limit_reached",
                "detail":detail,"until_ms":EXPIRES})
        };
        let saved = hold(true, true);
        serde_json::from_value::<ContinueAnswer>(saved.clone()).unwrap();
        assert!(serde_json::from_value::<SpendLimitReached>(saved["detail"].clone()).is_err());

        let mut params = params.clone();
        params["selection_id"] = json!(id);
        let question: ContinueRequest = serde_json::from_value(params.clone()).unwrap();
        let row = striatum_store::V1Recorded {
            body_json: serde_json::to_string(&question).unwrap(),
            answer_json: serde_json::to_string(&saved).unwrap(),
        };
        crate::account_writer::execute(
            harness.store(),
            striatum_store::AccountCommandKind::Repair,
            {
                let row = row.clone();
                let principal = principal.clone();
                move |tx| {
                    tx.record_continuation(
                        &principal,
                        id,
                        &row,
                        &question.run_id,
                        &question.admission_id,
                        &question.previous_decision_id,
                        None,
                    )
                }
            },
        )
        .unwrap();

        for (route, amount, causes) in [
            (&old, false, false),
            (&cause_only, false, true),
            (&amount_only, true, false),
            (&both, true, true),
        ] {
            assert_eq!(
                route.call("route.account_for", &params).await,
                (FrameType::Response, json!({"result":hold(amount, causes)})),
                "{id}, amount={amount}, causes={causes}"
            );
        }
        assert_eq!(
            harness
                .store()
                .account_read(|tx| tx.continuation(&principal, id))
                .unwrap(),
            Some(row),
        );
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn replay_keeps_zero_distinct_from_an_older_row_with_no_breakdown() {
    let _clock = crate::InjectedClock::set(EXPIRES - 10_000);
    let (subject, old) = setup(true, false).await;
    let harness = subject.harness();
    let both = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &["causes/v1", "open-spend-limit/v1"],
    )
    .await;
    let mut total = limit();
    total["held_nanos"] = json!(0);
    let verdict = json!({"decision":"refuse", "limit":total});
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(verdict.clone()), Some(allow()), Some(verdict)],
    )
    .await;
    let expected_causes: Value = serde_json::from_str(LIMIT_CAUSE).unwrap();
    let direct = both
        .call("route.account_for", &request("fixture-zero"))
        .await;
    assert_eq!(
        direct,
        (
            FrameType::Error,
            json!({"code":"spend_limit_reached",
        "message":"The configured spending limit was reached.",
        "detail":{"limit":total,"causes":expected_causes}})
        )
    );

    let (_, mut params) = start_continuation(&old, "fixture-zero-hold").await;
    let mut invalid = params.clone();
    invalid["routing_held_nanos"] = json!(123);
    assert_eq!(
        both.call("route.account_for", &invalid).await,
        (
            FrameType::Error,
            json!({"code":"invalid_request",
            "message":"routing_held_nanos is not a member of this request",
            "detail":{"field":"routing_held_nanos"}})
        )
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let original = json!({"kind":"hold","routing_code":"spend_limit_reached",
        "detail":{"limit":limit()},"until_ms":EXPIRES});
    let new_reply = (
        FrameType::Response,
        json!({"result":{"kind":"hold",
        "routing_code":"spend_limit_reached","detail":{"limit":total,"causes":expected_causes},
        "until_ms":EXPIRES}}),
    );
    let legacy_reply = (FrameType::Response, json!({"result":original}));
    assert_eq!(both.call("route.account_for", &params).await, new_reply);
    assert_eq!(old.call("route.account_for", &params).await, legacy_reply);
    assert_eq!(both.call("route.account_for", &params).await, new_reply);

    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let stored = harness
        .store()
        .account_read(|tx| tx.continuation(&principal, "fixture-move"))
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored.answer_json).unwrap(),
        original
    );
    serde_json::from_str::<ContinueAnswer>(&stored.answer_json).unwrap();
    let mut old_question: ContinueRequest = serde_json::from_str(&stored.body_json).unwrap();
    assert!(old_question.same_question(&serde_json::from_value(params.clone()).unwrap()));
    let mut body: Value = serde_json::from_str(&stored.body_json).unwrap();
    assert_eq!(
        body.as_object_mut().unwrap().remove("routing_held_nanos"),
        Some(json!(0))
    );
    assert_eq!(body, serde_json::to_value(&old_question).unwrap());

    // Seed the shape written by a router that did not record the breakdown.
    old_question.selection_id = "fixture-legacy-move".into();
    params["selection_id"] = json!(old_question.selection_id);
    let row = striatum_store::V1Recorded {
        body_json: serde_json::to_string(&old_question).unwrap(),
        answer_json: stored.answer_json,
    };
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Repair,
        move |tx| {
            tx.record_continuation(
                &principal,
                &old_question.selection_id,
                &row,
                &old_question.run_id,
                &old_question.admission_id,
                &old_question.previous_decision_id,
                None,
            )
        },
    )
    .unwrap();
    let mut upgraded_reply = legacy_reply.1.clone();
    upgraded_reply["result"]["detail"]["causes"] = expected_causes;
    assert_eq!(
        both.call("route.account_for", &params).await,
        (FrameType::Response, upgraded_reply)
    );
    assert_eq!(old.call("route.account_for", &params).await, legacy_reply);
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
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
async fn no_verdict_does_not_create_a_spending_refusal_even_for_a_cause_reader() {
    let (subject, old) = setup(true, true).await;
    let harness = subject.harness();
    let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
    const UNREADABLE: &[u8] = br#"{"result":{"decision":"refuse","limit":{"scope":"overall","period":"day","limit_nanos":10,"spent_nanos":10,"resets_at_ms":1900000000000,"reason":17}}}"#;
    let owner = Provider::script(
        &harness,
        running_owner(),
        vec![
            Reply::Refuse("spend_limit_reached"),
            Reply::Refuse("spend_limit_reached"),
            Reply::Wire(UNREADABLE),
            Reply::Wire(UNREADABLE),
        ],
    )
    .await;
    for (route, id) in [
        (&old, "fixture-owner-refusal-old"),
        (&reader, "fixture-owner-refusal-new"),
        (&old, "fixture-owner-unreadable-old"),
        (&reader, "fixture-owner-unreadable-new"),
    ] {
        let (ty, answer) = route.call("route.account_for", &request(id)).await;
        assert_eq!(ty, FrameType::Response, "{id}: {answer}");
        assert_eq!(answer["result"]["account"]["method"], "apikey", "{id}");
        assert!(answer.get("detail").is_none(), "{id}: {answer}");
        assert!(answer["result"].get("causes").is_none(), "{id}: {answer}");
        assert!(
            answer["result"].get("budget_hold").is_none(),
            "{id}: {answer}"
        );
    }
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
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
        (
            "limit_reached",
            (1 << 53) - 1,
            "spending_limit",
            "limit",
            true,
        ),
        ("limit_reached", 1 << 53, "spending_limit", "limit", false),
        (
            "declined",
            EXPIRES,
            "spending_declined",
            "permission",
            false,
        ),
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
