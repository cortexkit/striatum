use super::*;

const CONTROL: &str = "fixture-delay-control";

fn assert_refusal(reply: (FrameType, Value), code: &str) -> Value {
    let (ty, body) = reply;
    assert_eq!(ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    body
}

async fn recv(mut replies: mpsc::Receiver<Frame>) -> (FrameType, Value) {
    let frame = replies.recv().await.unwrap();
    (
        frame.header.ty,
        serde_json::from_slice(&frame.body).unwrap(),
    )
}

#[tokio::test]
async fn overlapping_stored_repeats_charge_only_the_winner_and_ignore_a_late_refusal() {
    for caller_bearing in [false, true] {
        overlapping_repeats(caller_bearing).await;
    }
}

async fn overlapping_repeats(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, _) = computer(false, true).await;
    let harness = subject.harness();
    let reader = || bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]);
    let first = reader().await;
    let second = reader().await;
    let changed = reader().await;
    let trace = writer_entry_trace::Trace::default();
    let _tracing = trace.install();
    let (allow_repeat, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Deferred(own_limit(B)),
            Reply::Wait(waiting),
            Reply::FlushDeferred(own_limit(A)),
        ],
    )
    .await;
    let reads = harness
        .store()
        .trace_admission_group_reads_for_test()
        .unwrap();
    reads.take();
    let params = on_account_surface(request(ID), caller_bearing);
    let (timed_out, ()) = tokio::join!(
        first.call("route.account_for", &params),
        owner.expire_call(2),
    );
    assert_refusal(timed_out, "spend_check_unavailable");
    let (ordinary, _) = reads.take();
    assert!(
        ordinary.is_empty(),
        "key search read admission SQL: {ordinary:?}"
    );
    let saved = record(&harness, ID).unwrap();
    assert!(saved.record.card_permitted);
    assert_eq!(saved.record.issuer, BUDGET_MODULE);
    assert_eq!(search_writes(&trace), 1);

    let mut no_card = params.clone();
    no_card["card"] = json!("never");
    assert_refusal(
        first.call("route.account_for", &no_card).await,
        "admission_conflict",
    );
    assert_eq!(record(&harness, ID), Some(saved.clone()));
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let _held_replies = HeldReplyTimeout::extend();
    let _retry_clock = crate::InjectedClock::set(now + 1_000);
    let repeated = harness
        .dispatch(first.request_frame("route.account_for", &params))
        .await;
    wait_for_calls(&owner, 3).await;
    let durable_repeat = record(&harness, ID).unwrap();
    let mut repeated_record = (*saved.record).clone();
    repeated_record.outstanding.sent_at_ms = now + 1_000;
    assert_eq!(*durable_repeat.record, repeated_record);
    assert_eq!(search_writes(&trace), 2);

    let exact = harness
        .dispatch(second.request_frame("route.account_for", &params))
        .await;
    let mut different = params.clone();
    different["initial_input_bytes"] = json!(8192);
    let contender = harness
        .dispatch(changed.request_frame("route.account_for", &different))
        .await;
    let budget = crate::routing_v1::budget::Budget::for_connection(&harness.credentials()).unwrap();
    let key = (format!("reserved:{}", fixture::RUNNER_ONE), ID.to_owned());
    tokio::time::timeout(Duration::from_secs(2), async {
        while budget.flight_users_for_test(&key) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both contenders should wait for the in-flight repeat");
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
    assert_eq!(record(&harness, ID), Some(durable_repeat));
    allow_repeat.send(allow()).unwrap();

    let (ty, grant) = recv(repeated).await;
    assert_eq!(ty, FrameType::Response, "{grant}");
    assert_eq!(grant["result"]["account"]["credential_id"], B);
    assert_eq!(grant["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(recv(exact).await, (ty, grant.clone()));
    let contender = recv(contender).await;
    if caller_bearing {
        // The allocator's replay treats the input size as advisory. The v1
        // replay table compares it as part of the original request body.
        assert_eq!(contender, (ty, grant.clone()));
    } else {
        assert_refusal(contender, "admission_conflict");
    }
    assert!(record(&harness, ID).is_none());
    // The writer must consume the search before inserting either replay row.
    // Caller-bearing admission uses only the allocator's row.
    assert_eq!(
        harness.store().v1_admission(&key.0, ID).unwrap().is_some(),
        !caller_bearing
    );
    assert_eq!(search_writes(&trace), 2);

    // The control verdict flushes the old B refusal only after the grant is
    // committed. It is also an independent, uncharged question about A.
    let mut control = on_account_surface(request(CONTROL), caller_bearing);
    control["requested_account"] = json!({"credential_id": A});
    control["card"] = json!("never");
    let reply = assert_refusal(
        first.call("route.account_for", &control).await,
        "spend_limit_reached",
    );
    assert_eq!(reply["detail"]["limit"]["id"], A);
    assert_eq!(
        first.call("route.account_for", &params).await,
        (ty, grant.clone())
    );
    assert!(record(&harness, ID).is_none());
    assert_eq!(search_writes(&trace), 2);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
    assert_eq!(calls[2], calls[1]);
    verify_question(&calls[3]["params"], CONTROL, A);
    assert_eq!(*owner.call_targets.lock().unwrap(), [BUDGET_MODULE; 4]);

    harness
        .store()
        .account_read(|tx| {
            let placed = tx.admission(&key.0, ID)?.unwrap();
            assert_eq!(placed.credential_id, B);
            assert!(placed.charged);
            assert_eq!(placed.pin_id, grant["result"]["pin"]["id"]);
            let pin = tx
                .affinity(&key.0, &placed.conversation_hash, &placed.provider)?
                .unwrap();
            assert_eq!(pin.pin_id, placed.pin_id);
            assert_eq!(pin.credential_id, B);
            assert!(tx.admission(&key.0, CONTROL)?.is_none());
            assert!(tx.demand(&placed.provider, "account-1", None)?.is_empty());
            let charges = tx.demand(&placed.provider, "account-2", None)?;
            assert_eq!(charges.len(), 1);
            assert_eq!(charges[0].request_bytes, placed.request_bytes);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn restart_after_close_retries_only_the_saved_hold_return_at_its_issuer() {
    for caller_bearing in [false, true] {
        retry_hold_return_after_close(caller_bearing).await;
    }
}

async fn retry_hold_return_after_close(caller_bearing: bool) {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let (ready, waiting) = tokio::sync::oneshot::channel();
    let returns = json!({"method":"budget.release", "params":{"hold_id":HOLD}});
    let trace = writer_entry_trace::Trace::default();
    let _tracing = trace.install();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Wait(waiting),
            Reply::Now(json!({"released":false})),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (reply, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 2).await;
        assert_eq!(search_writes(&trace), 1);
        withdraw_credential(&subject, B);
        ready.send(allow()).unwrap();
    });
    let refused = assert_refusal(reply, "account_selection_unavailable");
    let calls = owner.calls.lock().unwrap().clone();
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
    assert_eq!(calls[2..], [returns.clone()]);
    assert_eq!(*owner.call_targets.lock().unwrap(), [BUDGET_MODULE; 3]);
    let closed = record(&harness, ID).unwrap();
    assert_eq!(
        closed.record.outcome,
        KeySearchOutcome::AccountSelectionUnavailable {
            excluded_hold_id: Some(HOLD.into()),
        }
    );
    assert_eq!(search_writes(&trace), 2);

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let harness = fresh.harness();
    let mut listing = strict_owner();
    listing[0]["module_id"] = json!("fixture-not-the-hold-issuer");
    let wrong = Provider::script(&harness, listing, vec![]).await;
    assert_eq!(
        runner.call("route.account_for", &params).await,
        (FrameType::Error, refused.clone())
    );
    assert!(wrong.calls.lock().unwrap().is_empty());

    let restored = Provider::register(
        &harness,
        unused_release_owner(strict_owner()),
        vec![Some(json!({"released":true})), Some(json!({"decision":"allow", "hold_id":"fixture-return-confirmed-hold", "hold_expires_at_ms":EXPIRES}))],
    )
    .await;
    assert_eq!(
        runner.call("route.account_for", &params).await,
        (FrameType::Error, refused)
    );
    assert_eq!(*restored.calls.lock().unwrap(), [returns]);
    assert_eq!(*restored.call_targets.lock().unwrap(), [BUDGET_MODULE]);
    let returned = record(&harness, ID).unwrap();
    assert_ne!(returned.revision, closed.revision);
    assert_eq!(
        returned.record.outcome,
        KeySearchOutcome::AccountSelectionUnavailable {
            excluded_hold_id: None
        }
    );
    assert_eq!(search_writes(&trace), 3);
    no_admission(&fresh, ID);
    harness
        .store()
        .account_read(|tx| {
            for account in ["account-1", "account-2"] {
                assert!(tx
                    .demand(fixture::SUBSCRIPTION_PROVIDER, account, None)?
                    .is_empty());
            }
            Ok(())
        })
        .unwrap();
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], B);
    assert_eq!(
        granted["result"]["budget_hold"]["hold_id"],
        "fixture-return-confirmed-hold"
    );
    let calls = restored.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    verify_question(&calls[1]["params"], ID, B);
}
