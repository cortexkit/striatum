use super::*;
use crate::routing_v1::conformance_tests::Harness;
use striatum_store::{AccountAdmissionRow, AccountAffinityRow, AccountCommandKind, AccountPinRow};

#[test]
fn only_object_grants_provide_admission_evidence() {
    let body = json!({"decision_id": "historical-decision", "provider": "media-vendor"});
    let answer = json!({"admission": {"id": "historical-admission", "state": "reserved"}});
    let grant = V1Recorded {
        body_json: body.to_string(),
        answer_json: answer.to_string(),
    };
    assert_eq!(granted_admission_body(&grant), Some(body));
    assert_eq!(
        standing_answer(grant.clone(), &grant.body_json).unwrap(),
        answer
    );

    for invalid in ["{", "null", "[]", "\"text\"", "true", "1"] {
        let bad_answer = V1Recorded {
            answer_json: invalid.into(),
            ..grant.clone()
        };
        assert_eq!(
            granted_admission_body(&bad_answer),
            None,
            "answer: {invalid}"
        );
        let bad_body = V1Recorded {
            body_json: invalid.into(),
            ..grant.clone()
        };
        assert_eq!(granted_admission_body(&bad_body), None, "body: {invalid}");
    }

    for marker in [Value::Null, json!(false), json!({"message": "no key"})] {
        let refusal = V1Recorded {
            answer_json: json!({(STORED_NO_OTHER_KEY): marker}).to_string(),
            ..grant.clone()
        };
        assert_eq!(granted_admission_body(&refusal), None, "marker: {marker}");
    }
}

#[test]
fn malformed_stored_keys_exhausted_is_not_an_unflagged_refusal() {
    for invalid in [
        Value::Null,
        json!(false),
        json!("true"),
        json!(1),
        json!([]),
        json!({}),
    ] {
        let row = V1Recorded {
            body_json: "{}".into(),
            answer_json:
                json!({(STORED_NO_OTHER_KEY): {"message": "no key", "keys_exhausted": invalid}})
                    .to_string(),
        };
        let refusal = standing_answer(row, "{}").unwrap_err();
        assert_eq!(
            refusal.code,
            RefusalCode::AccountSelectionUnavailable,
            "keys_exhausted: {invalid}"
        );
    }
}

const PRINCIPAL: &str = "reserved:example-media";
const NOW: i64 = 1_800_000_000_000;
const MESSAGE: &str = "There is no other key for this media job.";

fn request(id: &str) -> Value {
    json!({
        "provider": "media-vendor", "model": "remote", "conversation_key": "job",
        "admission_id": id, "decision_id": "media-decision",
        "other_key": {"admission_id": "original", "limited_keys": ["opaque-key"]}
    })
}

fn parsed(params: &Value) -> AccountForRequest {
    parse_admission_request(params, &[MEDIA_OTHER_KEY, "account_for_card"]).unwrap()
}

fn normalized(request: &AccountForRequest) -> String {
    serde_json::to_string(&request.normalized()).unwrap()
}

fn record(harness: &Harness, params: &Value, media_caller: bool) -> AdmissionRecord {
    let request = parsed(params);
    AdmissionRecord {
        principal: PRINCIPAL.into(),
        media_caller,
        body_json: normalized(&request),
        request,
        bound_tier: None,
        first_catalog_pending: false,
        limits: AccountLimits::new(
            harness.operator_config(),
            None,
            &Caller::unverified(PRINCIPAL),
        ),
        consumer: None,
        plain_replay: false,
        answer_mutation: None,
    }
}

fn finish(
    harness: &Harness,
    record: AdmissionRecord,
    reply: OpReply,
) -> Result<OpReply, AdmissionError> {
    crate::account_writer::execute_with_error(
        harness.store(),
        AccountCommandKind::Admit,
        move |tx| record.finish(tx, reply.clone(), NOW, None),
    )
}

fn no_key_reply(exhausted: bool) -> OpReply {
    let detail = if exhausted {
        json!({"keys_exhausted": true})
    } else {
        json!({})
    };
    OpReply::typed(NO_OTHER_KEY, MESSAGE, detail)
}

fn assert_no_other_key(refusal: Refusal, exhausted: bool) {
    assert_eq!(refusal.code.as_str(), NO_OTHER_KEY);
    assert_eq!(refusal.message, MESSAGE);
    assert_eq!(
        refusal.detail.get("keys_exhausted").cloned(),
        exhausted.then(|| json!(true))
    );
    assert_eq!(refusal.detail.len(), usize::from(exhausted));
}

#[test]
fn committed_no_other_key_replays_across_reopen_with_normalized_identity() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let harness = Harness::new("no-other-key-replay");
    let store = harness.store();
    crate::account_state::initialize(store).unwrap();
    let before = crate::account_state::snapshot(store).unwrap();
    let cases = [("missing-original", false), ("spent-keys", true)];
    for (id, exhausted) in cases {
        let params = request(id);
        let reply = finish(
            &harness,
            record(&harness, &params, true),
            no_key_reply(exhausted),
        )
        .unwrap();
        assert_no_other_key(op_refusal(reply), exhausted);
    }
    let after = crate::account_state::snapshot(store).unwrap();
    assert_eq!(before.admissions, after.admissions);
    assert_eq!(before.inflight, after.inflight);
    assert_eq!(before.waiters, after.waiters);
    assert_eq!(before.blocks, after.blocks);
    assert_eq!(reservation_rows(store), (0, 0, 0, 0));

    // Take both committed databases, including any rows still in the WAL,
    // before dropping the harness and reopening without its working state.
    let saved = cortexkit_test_support::ScratchDir::new("no-other-key-checkpoint");
    for name in ["store.db", "history.db"] {
        rusqlite::Connection::open(harness.store_path().with_file_name(name))
            .unwrap()
            .execute("VACUUM INTO ?1", [saved.join(name).to_str().unwrap()])
            .unwrap();
    }
    drop(harness);
    let descriptor = striatum_store::dev_descriptor(
        crate::DEFAULT_MODULE_ID,
        saved.join("store.db").to_string_lossy(),
    );
    let reopened = striatum_store::SqliteRouteStateStore::open(&descriptor).unwrap();
    for (id, exhausted) in cases {
        let params = request(id);
        let first = reopened.v1_admission(PRINCIPAL, id).unwrap().unwrap();
        assert!(granted_admission_body(&first).is_none());

        let mut replay = params.clone();
        replay["mode"] = json!("admit");
        replay["card"] = json!("never");
        let replay = parsed(&replay);
        let answer = crate::account_writer::execute(&reopened, AccountCommandKind::Replay, {
            let first = first.clone();
            let id = id.to_owned();
            move |tx| {
                Ok(
                    standing_answer(first.clone(), &normalized(&replay)).and_then(|answer| {
                        replay_admission_tx(
                            tx,
                            answer,
                            ReplayRule::Known(None),
                            &replay,
                            PRINCIPAL,
                            &id,
                        )
                    }),
                )
            }
        })
        .unwrap();
        assert_no_other_key(answer.unwrap_err(), exhausted);

        for change in ["original", "list", "remove"] {
            let mut changed = params.clone();
            match change {
                "original" => changed["other_key"]["admission_id"] = json!("another-original"),
                "list" => changed["other_key"]["limited_keys"][0] = json!("another-key"),
                _ => {
                    changed.as_object_mut().unwrap().remove("other_key");
                }
            }
            let conflict =
                standing_answer(first.clone(), &normalized(&parsed(&changed))).unwrap_err();
            assert_eq!(conflict.code, RefusalCode::AdmissionConflict);
        }
        assert_eq!(
            reopened
                .v1_admission(PRINCIPAL, id)
                .unwrap()
                .unwrap()
                .answer_json,
            first.answer_json
        );
    }
}

fn reservation_rows(store: &striatum_store::SqliteRouteStateStore) -> (i64, i64, i64, i64) {
    store
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM account_admission),
                                (SELECT count(*) FROM account_pin),
                                (SELECT count(*) FROM account_affinity),
                                (SELECT count(*) FROM pending_account_hold)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
        })
        .unwrap()
}

fn grant() -> OpReply {
    OpReply::Result(json!({
        "admission": {"state": "reserved"},
        "account": {"provider": "media-vendor", "account_id": "pay-per-use", "credential_id": "opaque-key", "method": "apikey"},
        "pin": {"id": "new-pin", "generation": 1,
                "affinity_expires_at": "2027-01-15T08:03:00Z",
                "admission_valid_until": "2027-01-15T08:01:00Z",
                "lease_valid_until": "2027-01-15T08:02:00Z"},
        "reason": {"code": "headroom", "decision_id": "allocator-decision", "policy_version": 1}
    }))
}

fn reserve(
    tx: &mut crate::account_state::AccountCommand<'_>,
    id: &str,
) -> striatum_core::RouteStateResult<()> {
    let pin = AccountPinRow {
        pin_id: "new-pin".into(),
        principal: PRINCIPAL.into(),
        conversation_hash: "example-conversation-hash".into(),
        provider: "media-vendor".into(),
        pin_generation: 1,
        affinity_model: "remote".into(),
        account_id: "pay-per-use".into(),
        credential_id: "opaque-key".into(),
        pin_mode: "conversation_lease".into(),
        previous_pin_id: None,
        decision_id: "allocator-decision".into(),
        created_at: NOW,
    };
    tx.insert_pin(&pin)?;
    assert!(tx.put_affinity(
        &AccountAffinityRow {
            principal: pin.principal.clone(),
            conversation_hash: pin.conversation_hash.clone(),
            provider: pin.provider.clone(),
            affinity_model: pin.affinity_model.clone(),
            pin_id: pin.pin_id.clone(),
            pin_generation: pin.pin_generation,
            account_id: pin.account_id.clone(),
            credential_id: pin.credential_id.clone(),
            credential_binding_revision: 1,
            policy_version: 1,
            initial_demand_bytes: 64,
            created_at: NOW,
            last_used_at: NOW,
            expires_at: NOW + 180_000,
            lease_valid_until: Some(NOW + 120_000),
        },
        None
    )?);
    let OpReply::Result(reply) = grant() else {
        unreachable!()
    };
    tx.insert_admission(&AccountAdmissionRow {
        principal: pin.principal,
        admission_id: id.into(),
        request_fingerprint: "request".into(),
        request_mode: "admit".into(),
        decision_id: pin.decision_id,
        conversation_hash: pin.conversation_hash,
        provider: pin.provider,
        model: pin.affinity_model,
        account_id: pin.account_id,
        credential_id: pin.credential_id,
        pin_id: pin.pin_id,
        pin_generation: pin.pin_generation,
        state: "reserved".into(),
        charged: true,
        request_bytes: 64,
        request_bytes_estimated: false,
        committed_at: NOW,
        admission_valid_until: NOW + 60_000,
        lease_valid_until: NOW + 120_000,
        reply_json: reply.to_string(),
        replay_cost_fact: None,
        run_id: None,
        started_at: None,
        started_late: false,
        released_at: None,
        finished_at: None,
        last_observed_at: None,
    })
}

#[test]
fn ordinary_media_loser_undoes_its_pin_affinity_and_reservation() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let h = Harness::new("ordinary-media-loser");
    let mut params = request("raced");
    let first = record(&h, &params, true);
    finish(&h, first.clone(), no_key_reply(false)).unwrap();
    let Err(AdmissionError::Refusal(refusal)) = finish(&h, first.clone(), no_key_reply(true))
    else {
        panic!("a matching loser must finish the writer command as an error")
    };
    assert_no_other_key(refusal, false);

    let store = h.store();
    let before = crate::account_state::snapshot(store).unwrap();
    let (writer_entered, entered) = std::sync::mpsc::channel();
    let (unblock, writer_unblocked) = std::sync::mpsc::channel();
    let barrier = store
        .enqueue_account_command(AccountCommandKind::Admit, move |_| {
            writer_entered.send(()).unwrap();
            writer_unblocked.recv().unwrap();
            Ok(())
        })
        .unwrap();
    entered
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();

    let sibling = |id| {
        let record = record(&h, &request(id), true);
        store
            .enqueue_account_state_command_with_error(
                AccountCommandKind::Admit,
                move |sql, state| {
                    let tx = crate::account_state::AccountCommand::new(sql, state);
                    record.finish(&tx, no_key_reply(false), NOW, None)
                },
            )
            .unwrap()
    };
    let earlier = sibling("earlier-sibling");
    params.as_object_mut().unwrap().remove("other_key");
    let ordinary = record(&h, &params, true);
    let loser = store
        .enqueue_account_state_command_with_error(AccountCommandKind::Admit, move |sql, state| {
            let _clock = crate::InjectedClock::set(NOW as u64);
            let mut tx = crate::account_state::AccountCommand::new(sql, state);
            // The loser is past preflight. Its allocation writes must be undone
            // when the replay table reports that a refusal already owns the ID.
            reserve(&mut tx, "raced")?;
            ordinary.finish(&tx, grant(), NOW + 1, None)
        })
        .unwrap();
    let later = sibling("later-sibling");
    unblock.send(()).unwrap();
    barrier.wait().unwrap();
    let result = loser.wait();
    let Err(AdmissionError::Refusal(conflict)) = result else {
        panic!("a standing refusal must roll back a new allocation: {result:?}")
    };
    assert_eq!(conflict.code, RefusalCode::AdmissionConflict);
    assert_no_other_key(op_refusal(earlier.wait().unwrap()), false);
    assert_no_other_key(op_refusal(later.wait().unwrap()), false);
    assert_eq!(store.account_writer_batch_sizes_for_test().last(), Some(&3));
    for id in ["earlier-sibling", "later-sibling"] {
        assert!(store.v1_admission(PRINCIPAL, id).unwrap().is_some());
    }
    let after = crate::account_state::snapshot(store).unwrap();
    assert_eq!(before.admissions, after.admissions);
    assert_eq!(before.inflight, after.inflight);
    assert_eq!(reservation_rows(h.store()), (0, 0, 0, 0));

    let row = h.store().v1_admission(PRINCIPAL, "raced").unwrap().unwrap();
    assert_no_other_key(standing_answer(row, &first.body_json).unwrap_err(), false);
}

#[test]
fn failed_or_rolled_back_refusal_can_retry_the_same_id() {
    let h = Harness::new("no-other-key-write-failure");
    let store = h.store();
    let params = request("can-retry");
    let record = record(&h, &params, true);
    store
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_refusal BEFORE INSERT ON routing_v1_admission
         BEGIN SELECT RAISE(ABORT, 'forced refusal write failure'); END;",
            )
        })
        .unwrap();
    let Err(AdmissionError::Store(error)) = finish(&h, record.clone(), no_key_reply(true)) else {
        panic!("a failed insert must not return a no_other_key answer")
    };
    assert!(error.to_string().contains("forced refusal write failure"));
    assert!(store
        .v1_admission(PRINCIPAL, "can-retry")
        .unwrap()
        .is_none());
    store
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_refusal"))
        .unwrap();

    let rolled_back = record.clone();
    let result =
        crate::account_writer::execute_with_error(store, AccountCommandKind::Admit, move |tx| {
            assert_no_other_key(
                op_refusal(rolled_back.finish(tx, no_key_reply(true), NOW, None)?),
                true,
            );
            Err::<(), _>(AdmissionError::Store(
                striatum_core::RouteStateStoreError::other("forced rollback after finish"),
            ))
        });
    assert!(matches!(result, Err(AdmissionError::Store(_))));
    assert!(store
        .v1_admission(PRINCIPAL, "can-retry")
        .unwrap()
        .is_none());
    assert_eq!(reservation_rows(store), (0, 0, 0, 0));

    let transient = OpReply::typed(
        "account_selection_unavailable",
        "listing not ready",
        json!({}),
    );
    assert_eq!(
        finish(&h, record.clone(), transient.clone()).unwrap(),
        transient
    );
    assert!(store
        .v1_admission(PRINCIPAL, "can-retry")
        .unwrap()
        .is_none());
    assert_no_other_key(
        op_refusal(finish(&h, record, no_key_reply(false)).unwrap()),
        false,
    );
    assert!(store
        .v1_admission(PRINCIPAL, "can-retry")
        .unwrap()
        .is_some());
}

#[test]
fn standing_grant_is_a_rollback_for_media_but_not_for_runner() {
    let h = Harness::new("standing-grant");
    let mut params = request("grant");
    params.as_object_mut().unwrap().remove("other_key");
    let first = record(&h, &params, true);
    let OpReply::Result(answer) = finish(&h, first.clone(), grant()).unwrap() else {
        panic!("the first grant must commit")
    };
    let row = h.store().v1_admission(PRINCIPAL, "grant").unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&row.answer_json).unwrap(),
        answer
    );
    assert_eq!(
        granted_admission_body(&row).unwrap()["decision_id"],
        "media-decision"
    );
    let changed = normalized(&parsed(&request("grant")));
    assert_eq!(
        standing_answer(row, &changed).unwrap_err().code,
        RefusalCode::AdmissionConflict
    );

    let Err(AdmissionError::Replay(replay)) = finish(&h, first, grant()) else {
        panic!("a matching media loser must roll back, even when it answers with a grant")
    };
    assert_eq!(replay, answer);
    assert_eq!(
        finish(&h, record(&h, &params, false), grant()).unwrap(),
        OpReply::Result(answer)
    );
}
