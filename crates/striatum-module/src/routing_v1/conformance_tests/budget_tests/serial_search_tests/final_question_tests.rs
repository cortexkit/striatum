use super::*;

const C: &str = "credential-3";

fn final_ask(params: &Value, credential: &str) {
    assert_eq!(params["request_id"], ID);
    assert_eq!(params["credential_id"], credential);
    assert_eq!(params["strict_placement"], true);
    assert!(params.get("card").is_none(), "{params}");
}

fn pending() -> Value {
    json!({"decision":"pending", "limit":own_limit(A)["limit"], "card_id":"fixture-final-card"})
}

fn different_limit(key: &str, nanos: u64) -> Value {
    let mut reply = own_limit(key);
    reply["limit"]["limit_nanos"] = json!(nanos);
    reply["limit"]["spent_nanos"] = json!(nanos);
    reply
}

pub(super) async fn reopen(harness: &Harness) -> (KitSubject, Route) {
    let reopened = spend_kit_tests::reopen_checkpoint(harness, "final-question-reopen");
    let (fresh, runner) = setup_with_harness(reopened.clone(), true, false).await;
    set_key_roster(&fresh, false).await;
    reopened.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    (fresh, runner)
}

pub(super) async fn computer_pair() -> (KitSubject, Route) {
    let (subject, runner) = setup(true, false).await;
    set_key_roster(&subject, false).await;
    (subject, runner)
}

pub(super) async fn set_key_roster(subject: &KitSubject, extra: bool) {
    let mut catalog = fixture::continue_catalog();
    catalog
        .accounts
        .retain(|account| matches!(account.credential_id.as_str(), A | B));
    catalog
        .models
        .iter_mut()
        .find(|model| model.route_key() == fixture::HOLD_FIRST)
        .unwrap()
        .priced_per_token = true;
    for account in &mut catalog.accounts {
        account.method = "apikey".into();
    }
    if extra {
        let mut third = catalog.accounts[0].clone();
        third.account_id = "account-3".into();
        third.credential_id = C.into();
        catalog.accounts.push(third);
    }
    subject.configure_catalog(&catalog).await.unwrap();
    configure_search(subject, true);
}

fn prefer_third_key(harness: &Harness) {
    harness.replace_settings(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"] =
            json!({"strategy":"ordered", "order":["account-3","account-2","account-1"]});
    });
}

fn rates(subject: &KitSubject, rate: f64) {
    pricing_tests::set_rates(
        subject,
        [Some(rate); 2],
        &[("rate.input", rate), ("rate.output", rate)],
    );
}

#[tokio::test]
async fn final_question_is_durable_before_the_send_and_its_allow_wins() {
    for caller_bearing in [false, true] {
        grant_after_final_answer(caller_bearing).await;
    }
}

async fn grant_after_final_answer(caller_bearing: bool) {
    for (second_refuses, target) in [(B, A), (A, B)] {
        let trace = writer_entry_trace::Trace::default();
        let _trace = trace.install();
        let (subject, runner) = computer_pair().await;
        let harness = subject.harness();
        let witness = harness.clone();
        let owner = Provider::script(
            &harness,
            strict_owner(),
            vec![
                Reply::Now(own_limit(A)),
                Reply::Now(own_limit(second_refuses)),
                Reply::Apply(Box::new(move |call| {
                    final_ask(&call["params"], target);
                    let row =
                        record(&witness, ID).expect("final question must commit before dispatch");
                    assert_eq!(
                        serde_json::to_value(&row.record.outstanding.body).unwrap(),
                        call["params"]
                    );
                    assert_eq!(row.record.wider_refused.is_some(), target == B);
                    Reply::Now(allow())
                })),
            ],
        )
        .await;
        let params = on_account_surface(request(ID), caller_bearing);
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["account"]["credential_id"], target);
        assert_eq!(
            runner.call("route.account_for", &params).await,
            (ty, answer)
        );
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        verify_question(&calls[0]["params"], ID, A);
        verify_question(&calls[1]["params"], ID, B);
        assert_eq!(search_writes(&trace), 2);
        assert!(record(&harness, ID).is_none());
    }
}

#[tokio::test]
async fn first_wider_limit_and_silence_replay_the_same_unstored_final_question() {
    for caller_bearing in [false, true] {
        retry_unstored_final_answer(caller_bearing).await;
    }
}

async fn retry_unstored_final_answer(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let trace = writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let last = different_limit(B, 300);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(B)),
            Reply::Never,
            Reply::Now(last.clone()),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_check_unavailable", "{answer}");
    assert!(answer["detail"].get("limit").is_none());
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["limit"], last["limit"]);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[0]["params"], ID, A);
    final_ask(&calls[1]["params"], A);
    assert_eq!(calls[1], calls[2]);
    assert_eq!(search_writes(&trace), 0);
    assert!(record(&harness, ID).is_none());
}

#[tokio::test]
async fn replayed_final_refusal_counts_after_the_sweep_and_requires_the_exhaustion_capability() {
    for caller_bearing in [false, true] {
        refuse_after_final_answer(caller_bearing).await;
    }
}

async fn refuse_after_final_answer(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let last = different_limit(A, 300);
    let (finish, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Now(own_limit(B)),
            Reply::Wait(waiting),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 3).await;
        harness.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 9_000});
        });
        finish.send(last.clone()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"]["limit"], last["limit"]);
    assert!(answer["detail"].get("keys_exhausted").is_none());
    let sent = {
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        verify_question(&calls[0]["params"], ID, A);
        verify_question(&calls[1]["params"], ID, B);
        // When the Tracker refuses even without card: never, the fresh
        // refusal is for the first key, not the last key in the search.
        final_ask(&calls[2]["params"], A);
        calls[2].clone()
    };
    let (fresh, _) = reopen(&harness).await;
    let harness = fresh.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(last.clone()), Some(own_limit(B))],
    )
    .await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"]["limit"], last["limit"]);
    assert_eq!(answer["detail"]["keys_exhausted"], true);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], sent);
    verify_question(&calls[1]["params"], ID, B);
    no_admission(&fresh, ID);
}

#[tokio::test]
async fn forbidding_cards_rechecks_keys_in_order_and_reports_the_first_refusal() {
    for caller_bearing in [false, true] {
        refuse_until_reset(caller_bearing).await;
    }
}

async fn refuse_until_reset(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let first = own_limit(A);
    let second = different_limit(B, 200);
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(first.clone()), Some(second.clone())],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["limit"], first["limit"]);
    assert_eq!(answer["detail"]["keys_exhausted"], true);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    let (fresh, _) = reopen(&harness).await;
    let harness = fresh.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let mut fresh_allow = allow();
    fresh_allow["hold_id"] = json!("fixture-after-reset-hold");
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(first.clone()), Some(second), Some(fresh_allow)],
    )
    .await;
    let (ty, unchanged) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{unchanged}");
    assert_eq!(unchanged["detail"]["limit"], first["limit"]);
    let mut changed_card = params.clone();
    changed_card.as_object_mut().unwrap().remove("card");
    let (_, conflict) = runner.call("route.account_for", &changed_card).await;
    assert_eq!(conflict["code"], "admission_conflict", "{conflict}");
    let _later = crate::InjectedClock::set(now + 60_001);
    let (ty, resumed) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{resumed}");
    assert_eq!(resumed["result"]["account"]["credential_id"], A);
    assert_eq!(
        resumed["result"]["budget_hold"]["hold_id"],
        "fixture-after-reset-hold"
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
    verify_question(&calls[2]["params"], ID, A);
}

#[tokio::test]
async fn pending_final_question_at_either_stage_survives_retention_and_reopen() {
    for caller_bearing in [false, true] {
        restore_pending_final_answer(caller_bearing).await;
    }
}

async fn restore_pending_final_answer(caller_bearing: bool) {
    for tried_alternate in [false, true] {
        let (subject, runner) = computer_pair().await;
        let harness = subject.harness();
        let mut replies = vec![Reply::Now(own_limit(if tried_alternate { A } else { B }))];
        if tried_alternate {
            replies.push(Reply::Now(own_limit(B)));
        }
        let (finish, waiting) = tokio::sync::oneshot::channel();
        replies.push(Reply::Wait(waiting));
        let owner = Provider::script(&harness, strict_owner(), replies).await;
        let params = on_account_surface(request(ID), caller_bearing);
        let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
            wait_for_calls(&owner, if tried_alternate { 3 } else { 2 }).await;
            assert_eq!(record(&harness, ID).is_some(), tried_alternate);
            harness.replace_settings(|config| {
                config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 9_000});
            });
            finish.send(pending()).unwrap();
        });
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["detail"]["card_id"], "fixture-final-card");
        let sent = owner.calls.lock().unwrap().last().unwrap().clone();
        final_ask(&sent["params"], A);
        let saved = record(&harness, ID).unwrap();
        assert_eq!(saved.record.first_refused.is_some(), tried_alternate);
        let (fresh, runner) = reopen(&harness).await;
        let harness = fresh.harness();
        assert_eq!(
            crate::account_writer::prune_key_searches(
                harness.store(),
                crate::now_ms() as i64 + 1,
                8
            )
            .unwrap(),
            0
        );
        assert_eq!(record(&harness, ID), Some(saved));
        let owner = Provider::register(&harness, strict_owner(), vec![Some(pending())]).await;
        let (_, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(
            answer["detail"]["card_id"], "fixture-final-card",
            "{answer}"
        );
        assert_eq!(*owner.calls.lock().unwrap(), vec![sent]);
        let mut replacement = strict_owner();
        replacement[0]["module_id"] = json!("fixture-replacement-budget");
        let owner = Provider::script(&harness, replacement, vec![]).await;
        let (_, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        assert!(owner.calls.lock().unwrap().is_empty());
        no_admission(&fresh, ID);
    }
}

#[tokio::test]
async fn a_fenced_alternate_leaves_only_the_unstored_final_question() {
    for caller_bearing in [false, true] {
        fenced_alternate(caller_bearing).await;
    }
}

async fn fenced_alternate(caller_bearing: bool) {
    let trace = writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let (finish, waiting) = tokio::sync::oneshot::channel();
    let last = different_limit(A, 300);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Wait(waiting), Reply::Now(last.clone())],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 1).await;
        let now = crate::now_ms() as i64;
        crate::account_writer::record_transient_account_route_fence(
            harness.store(),
            &striatum_store::AccountRouteFence {
                provider: fixture::SUBSCRIPTION_PROVIDER.into(),
                credential_id: B.into(),
                model: "model-c".into(),
                until_ms: now + 60_000,
                recorded_at: now,
                decision_id: "fixture-search-backoff".into(),
            },
        )
        .unwrap();
        finish.send(own_limit(A)).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["limit"], last["limit"]);
    assert!(answer["detail"].get("keys_exhausted").is_none());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    verify_question(&calls[0]["params"], ID, A);
    final_ask(&calls[1]["params"], A);
    assert!(record(&harness, ID).is_none());
    assert_eq!(search_writes(&trace), 0);
    no_admission(&subject, ID);
}

#[tokio::test]
async fn settings_that_remove_a_final_target_leave_its_actual_refusal() {
    for caller_bearing in [false, true] {
        removed_final_target(caller_bearing).await;
    }
}

async fn removed_final_target(caller_bearing: bool) {
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let (finish, waiting) = tokio::sync::oneshot::channel();
    let first = own_limit(A);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Now(first.clone()), Reply::Wait(waiting)],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 2).await;
        withdraw_credential(&subject, A);
        harness.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 9_000});
        });
        finish.send(own_limit(B)).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["limit"], first["limit"]);
    assert!(answer["detail"].get("keys_exhausted").is_none());
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    no_admission(&subject, ID);
}

#[tokio::test]
async fn cancellation_removes_an_unanswered_search_but_waits_on_an_open_card() {
    for caller_bearing in [false, true] {
        cancel_search(caller_bearing).await;
    }
}

async fn cancel_search(caller_bearing: bool) {
    for (restart, card, confirm) in [
        (false, false, false),
        (true, false, false),
        (false, true, true),
        (true, true, true),
        (false, true, false),
        (true, true, false),
    ] {
        let (subject, runner) = computer_pair().await;
        let harness = subject.harness();
        let confirmation = json!({"withdrawn":confirm});
        let mut replies = vec![Reply::Now(own_limit(A))];
        if card {
            replies.extend([Reply::Now(own_limit(B)), Reply::Now(pending())]);
            if !restart {
                replies.push(Reply::Now(confirmation.clone()));
            }
        } else {
            replies.push(Reply::Never);
        }
        let owner = Provider::script(&harness, strict_owner(), replies).await;
        let (ty, answer) = {
            let _deadline = (!card).then(RealVerdictDeadline::keep);
            runner
                .call(
                    "route.account_for",
                    &on_account_surface(request(ID), caller_bearing),
                )
                .await
        };
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(
            answer["detail"]["card_id"].as_str(),
            card.then_some("fixture-final-card")
        );
        assert!(record(&harness, ID).is_some());
        let (subject, runner, owner, initial_calls) = if restart {
            let (fresh, runner) = reopen(&harness).await;
            let owner = Provider::register(
                &fresh.harness(),
                strict_owner(),
                card.then_some(Some(confirmation)).into_iter().collect(),
            )
            .await;
            (fresh, runner, owner, 0)
        } else {
            (subject, runner, owner, if card { 3 } else { 2 })
        };
        let (ty, release) = runner
            .call("route.account_release", &json!({"admission_id":ID}))
            .await;
        assert_eq!(ty, FrameType::Response, "{release}");
        assert_eq!(
            release["result"]["release"]["released"], confirm,
            "{release}"
        );
        assert!(release["result"]["release"]["state"].is_null(), "{release}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), initial_calls + usize::from(card), "{calls:?}");
        if card {
            assert_eq!(
                calls.last().unwrap(),
                &json!({"method":"budget.withdraw", "params":{"request_id":ID}})
            );
        }
        assert_eq!(record(&subject.harness(), ID).is_some(), card && !confirm);
    }
}

#[tokio::test]
async fn restarted_card_can_only_be_repeated_or_withdrawn_at_its_issuer() {
    for caller_bearing in [false, true] {
        restart_card_at_issuer(caller_bearing).await;
    }
}

async fn restart_card_at_issuer(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let trace = writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(own_limit(A)), Some(own_limit(B)), Some(pending())],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["detail"]["card_id"], "fixture-final-card");
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
    final_ask(&calls[2]["params"], A);
    assert_eq!(*owner.call_targets.lock().unwrap(), [BUDGET_MODULE; 3]);
    let saved = record(&harness, ID).unwrap();
    assert_eq!(saved.record.issuer, BUDGET_MODULE);
    // The alternate and final sends each write once. Saving the pending issuer
    // after its reply is the third write.
    assert_eq!(search_writes(&trace), 3);

    let (fresh, runner) = reopen(&harness).await;
    let harness = fresh.harness();
    let mut listing = strict_owner();
    listing[0]["module_id"] = json!("fixture-unrelated-issuer");
    let unrelated = Provider::script(&harness, listing, vec![]).await;
    let (ty, retry) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{retry}");
    assert_eq!(retry["code"], "account_selection_unavailable");
    let release = json!({"admission_id":ID});
    let (ty, reply) = runner.call("route.account_release", &release).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["release"]["released"], false);
    assert!(unrelated.calls.lock().unwrap().is_empty());
    assert_eq!(record(&harness, ID), Some(saved));
    assert_eq!(search_writes(&trace), 3);

    let restored = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(pending()), Some(json!({"withdrawn":true}))],
    )
    .await;
    let (ty, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["detail"]["card_id"], "fixture-final-card");
    let (ty, reply) = runner.call("route.account_release", &release).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["release"]["released"], true);
    assert_eq!(
        *restored.calls.lock().unwrap(),
        [
            calls[2].clone(),
            json!({"method":"budget.withdraw", "params":{"request_id":ID}}),
        ]
    );
    assert_eq!(*restored.call_targets.lock().unwrap(), [BUDGET_MODULE; 2]);
    assert!(record(&harness, ID).is_none());
    no_admission(&fresh, ID);
}

#[tokio::test]
async fn restart_before_the_same_key_pending_save_still_asks_strictly() {
    for caller_bearing in [false, true] {
        restart_before_pending_save(caller_bearing).await;
    }
}

async fn restart_before_pending_save(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let db = rusqlite::Connection::open(harness.store_path()).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_search_insert BEFORE INSERT ON spending_key_search
                      BEGIN SELECT RAISE(ABORT, 'fixture interrupted pending save'); END;",
    )
    .unwrap();
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(own_limit(B)), Some(pending())],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert!(answer["detail"]["card_id"].is_null(), "{answer}");
    let first_card = owner.calls.lock().unwrap()[1]["params"].clone();
    final_ask(&first_card, A);
    assert!(record(&harness, ID).is_none());
    assert!(
        crate::account_state::published_spending_records(harness.store())
            .unwrap()
            .approvals()
            .is_empty()
    );
    let (fresh, _) = reopen(&harness).await;
    let harness = fresh.harness();
    harness.replace_settings(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"] =
            json!({"strategy":"ordered", "order":["account-2","account-1"]});
    });
    let runner = strict_runner(&fresh).await;
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Apply(Box::new(move |call| {
            verify_question(&call["params"], ID, B);
            let ask = cortexkit_role_budget::decode_verdict_ask(&call["params"]).unwrap();
            let open = cortexkit_role_budget::decode_verdict_ask(&first_card).unwrap();
            assert!(!ask.strict_placement_is_covered_by(Some(&open)));
            Reply::Now(json!({"decision":"placement_mismatch"}))
        }))],
    )
    .await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(
        answer["detail"]["reason"], "spending_placement_changed",
        "{answer}"
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    assert!(record(&harness, ID).is_none());
    no_admission(&fresh, ID);
}

#[tokio::test]
async fn reordered_and_repriced_restart_repeats_b_before_grant_return_or_search() {
    for caller_bearing in [false, true] {
        restart_after_repricing(caller_bearing).await;
    }
}

async fn restart_after_repricing(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    for (allow_b, increase_rate) in [(false, true), (true, false), (true, true)] {
        let (subject, runner) = computer_pair().await;
        set_key_roster(&subject, true).await;
        rates(&subject, 1.0);
        let harness = subject.harness();
        let owner = Provider::script(
            &harness,
            strict_owner(),
            vec![Reply::Now(own_limit(A)), Reply::Never],
        )
        .await;
        let params = on_account_surface(request(ID), caller_bearing);
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        let calls = owner.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 2);
        verify_question(&calls[0]["params"], ID, A);
        verify_question(&calls[1]["params"], ID, B);
        let sent = calls[1].clone();
        let (fresh, runner) = reopen(&harness).await;
        set_key_roster(&fresh, true).await;
        rates(&fresh, if increase_rate { 9.0 } else { 1.0 });
        let harness = fresh.harness();
        prefer_third_key(&harness);
        let mut replies = vec![Reply::Apply(Box::new(move |call| {
            assert_eq!(call, &sent);
            Reply::Now(if allow_b { allow() } else { own_limit(B) })
        }))];
        if !allow_b {
            replies.push(Reply::Apply(Box::new(move |call| {
                verify_question(&call["params"], ID, C);
                Reply::Now(allow())
            })));
        } else if increase_rate {
            let witness = harness.clone();
            replies.push(Reply::Apply(Box::new(move |call| {
                assert_eq!(
                    call,
                    &json!({"method":"budget.release", "params":{"hold_id":HOLD}})
                );
                assert_eq!(
                    record(&witness, ID).unwrap().record.outcome,
                    KeySearchOutcome::AccountSelectionUnavailable {
                        excluded_hold_id: Some(HOLD.into()),
                    }
                );
                Reply::Now(json!({"released":true}))
            })));
            let mut fresh_allow = allow();
            fresh_allow["hold_id"] = json!("fixture-after-reprice-hold");
            replies.push(Reply::Now(fresh_allow));
        }
        let owner = Provider::script(&harness, strict_owner(), replies).await;
        let (ty, answer) = runner.call("route.account_for", &params).await;
        if allow_b && increase_rate {
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
            no_admission(&fresh, ID);
            let (ty, resumed) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{resumed}");
            assert_eq!(resumed["result"]["account"]["credential_id"], C);
            assert_eq!(
                resumed["result"]["budget_hold"]["hold_id"],
                "fixture-after-reprice-hold"
            );
            verify_question(&owner.calls.lock().unwrap()[2]["params"], ID, C);
        } else {
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(
                answer["result"]["account"]["credential_id"],
                if allow_b { B } else { C }
            );
            assert!(record(&harness, ID).is_none());
        }
        assert_eq!(
            owner.calls.lock().unwrap().len(),
            match (allow_b, increase_rate) {
                (true, false) => 1,
                (true, true) => 3,
                (false, _) => 2,
            }
        );
    }
}

#[tokio::test]
async fn silent_wider_final_question_reopens_at_the_same_key_and_card_mode() {
    for caller_bearing in [false, true] {
        restart_silent_final_answer(caller_bearing).await;
    }
}

async fn restart_silent_final_answer(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Now(different_limit(A, 200)),
            Reply::Never,
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_check_unavailable", "{answer}");
    assert!(answer["detail"]["limit"].is_null());
    no_admission(&subject, ID);
    let sent = owner.calls.lock().unwrap()[2].clone();
    final_ask(&sent["params"], B);
    let (fresh, runner) = reopen(&harness).await;
    let harness = fresh.harness();
    let owner = Provider::register(&harness, strict_owner(), vec![Some(pending())]).await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(
        answer["detail"]["card_id"], "fixture-final-card",
        "{answer}"
    );
    assert_eq!(*owner.calls.lock().unwrap(), vec![sent]);
    no_admission(&fresh, ID);
}
