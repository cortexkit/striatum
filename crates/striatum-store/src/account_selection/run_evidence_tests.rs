use super::*;
use crate::{AccountCommandKind, V1Recorded};
use cortexkit_test_support::ScratchDir;
use serde_json::json;

fn descriptor(scratch: &ScratchDir, mode: &str) -> crate::StorageDescriptor {
    crate::dev_descriptor("run-evidence", scratch.path().join(mode).to_string_lossy())
}

fn write<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    mode: &str,
    command: impl FnMut(&AccountTx<'_>) -> RouteStateResult<T> + Send + 'static,
) -> RouteStateResult<T> {
    if mode == "writer" {
        store.account_command(AccountCommandKind::Repair, command)
    } else {
        store.account_transaction(command)
    }
}

fn admission(
    tx: &AccountTx<'_>,
    principal: &str,
    id: &str,
    run: &str,
    state: &str,
) -> RouteStateResult<()> {
    let pin = format!("pin-{principal}-{id}");
    let decision = format!("decision-{principal}-{id}");
    tx.insert_pin(&AccountPinRow {
        pin_id: pin.clone(),
        principal: principal.into(),
        conversation_hash: id.into(),
        provider: "example-provider".into(),
        pin_generation: 1,
        affinity_model: "example-model".into(),
        account_id: "account-a".into(),
        credential_id: "key-a".into(),
        pin_mode: "run_frozen".into(),
        previous_pin_id: None,
        decision_id: decision.clone(),
        created_at: 1,
    })?;
    tx.insert_admission(&AccountAdmissionRow {
        principal: principal.into(),
        admission_id: id.into(),
        request_fingerprint: "question".into(),
        request_mode: "admit".into(),
        decision_id: decision,
        conversation_hash: id.into(),
        provider: "example-provider".into(),
        model: "example-model".into(),
        account_id: "account-a".into(),
        credential_id: "key-a".into(),
        pin_id: pin,
        pin_generation: 1,
        state: state.into(),
        charged: true,
        request_bytes: 10,
        request_bytes_estimated: false,
        committed_at: 1,
        admission_valid_until: 2,
        lease_valid_until: 3,
        reply_json: "{}".into(),
        replay_cost_fact: None,
        run_id: Some(run.into()),
        started_at: Some(2),
        started_late: false,
        released_at: None,
        finished_at: (state == "finished").then_some(4),
        last_observed_at: None,
    })
}

fn question(run: &str, admission: &str, answer: &str) -> V1Recorded {
    V1Recorded {
        body_json: json!({
            "run_id": run,
            "admission_id": admission,
            "exhausted": {"account":"account-a", "credential_id": "key-a", "limit_window":"billing_exhausted"},
            "routing_held_nanos": 123,
            "routing_card_owner": "sample-issuer",
        }).to_string(),
        answer_json: json!({"kind": answer}).to_string(),
    }
}

fn observe(
    tx: &AccountTx<'_>,
    id: &str,
    principal: &str,
    admission: &str,
    kind: &str,
    body: Value,
    effects: Value,
) -> RouteStateResult<()> {
    tx.insert_observation(&AccountObservationRow {
        observation_id: id.into(),
        principal: principal.into(),
        runner: "runner-a".into(),
        event_id: format!("event-{id}"),
        kind: kind.into(),
        admission_id: Some(admission.into()),
        bound: true,
        observation_json: body.to_string(),
        effects_json: effects.to_string(),
        received_at: 5,
    })
}

fn seed(tx: &AccountTx<'_>) -> RouteStateResult<()> {
    for (principal, id, run, state) in [
        ("principal-a", "closed", "run-a", "finished"),
        ("principal-a", "covered", "run-a", "started"),
        ("principal-a", "marker-only", "run-a", "started"),
        ("principal-a", "uncovered", "run-a", "started"),
        ("principal-a", "other-run", "run-b", "started"),
        ("principal-b", "covered", "run-a", "started"),
    ] {
        admission(tx, principal, id, run, state)?;
    }
    for (selection, admission, answer, block_written, offer) in [
        (
            "first",
            "covered",
            "offer",
            true,
            Some(("offered", "reservation", 50)),
        ),
        ("retry", "covered", "hold", false, None),
        ("refusal", "covered", "refuse", false, None),
        ("no-block", "marker-only", "hold", false, None),
    ] {
        tx.record_continuation(
            "principal-a",
            selection,
            ContinuationRecord::Billing {
                record: &question("run-a", admission, answer),
                marker: &BillingContinuationMarker {
                    credential_id: "key-a".into(),
                    block_written,
                },
            },
            "run-a",
            admission,
            "prior-decision",
            offer,
        )?;
    }
    tx.record_continuation(
        "principal-a",
        "unmarked",
        &question("run-a", "covered", "hold"),
        "run-a",
        "covered",
        "prior-decision",
        None,
    )?;

    let signed_out =
        |run: &str| json!({"run_id":run, "exhausted":{"credential_id":"key-signed-out"}});
    let trusted_effect = json!([{"effect":"signed_out_fence"}]);
    for (id, principal, run, effects) in [
        ("trusted", "principal-a", "run-a", trusted_effect.clone()),
        (
            "wrong-sign-in-run",
            "principal-a",
            "no-open-run",
            trusted_effect.clone(),
        ),
        (
            "wrong-sign-in-principal",
            "principal-c",
            "run-a",
            trusted_effect,
        ),
        (
            "advisory",
            "principal-a",
            "run-a",
            json!([{"effect":"advisory"}]),
        ),
    ] {
        let mut body = signed_out(run);
        // A claimed effect and a billing marker in the report body are not router evidence.
        body["effects"] = json!([{"effect":"signed_out_fence"}]);
        body["routing_billing"] = json!({"credential_id":"key-a", "block_written":true});
        observe(tx, id, principal, "closed", "signed_out", body, effects)?;
    }

    let minimal = json!({"provider_code":"billing_exhausted"});
    for (id, principal, admission, body) in [
        ("covered", "principal-a", "covered", minimal.clone()),
        (
            "same-run-other-admission",
            "principal-a",
            "uncovered",
            minimal.clone(),
        ),
        ("other-run", "principal-a", "other-run", minimal.clone()),
        ("other-principal", "principal-b", "covered", minimal.clone()),
        ("closed-billing", "principal-a", "closed", minimal.clone()),
        (
            "wrong-billing-run",
            "principal-a",
            "uncovered",
            json!({"provider_code":"billing_exhausted","run_id":"run-b"}),
        ),
        (
            "different-key",
            "principal-a",
            "covered",
            json!({"provider_code":"billing_exhausted","run_id":"run-a","credential_id":"key-b"}),
        ),
        (
            "non-billing-advisory",
            "principal-a",
            "uncovered",
            json!({"provider_code":"credit_insufficient","run_id":"run-a","routing_billing":{"credential_id":"key-a","block_written":true}}),
        ),
    ] {
        observe(
            tx,
            id,
            principal,
            admission,
            "credential_refused",
            body,
            json!([]),
        )?;
    }
    observe(
        tx,
        "delayed",
        "principal-a",
        "marker-only",
        "credential_refused",
        json!({
            "provider_code":"billing_exhausted", "run_id":"run-a", "credential_id":"key-a"
        }),
        json!([{"effect":"credential_refused", "provider":"example-provider", "credential_id":"key-a"}]),
    )?;
    Ok(())
}

#[test]
fn run_evidence_is_restored_after_reopen_in_both_writer_modes() {
    let scratch = ScratchDir::new("run-evidence-reopen");
    for mode in ["direct", "writer"] {
        let descriptor = descriptor(&scratch, mode);
        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        write(&store, mode, seed).unwrap();
        let before = store.account_read(AdmissionRunEvidenceRows::load).unwrap();
        drop(store);

        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        let (legacy, rows) = store
            .account_read(|tx| {
                Ok((
                    tx.load_admission_group()?,
                    AdmissionRunEvidenceRows::load(tx)?,
                ))
            })
            .unwrap();
        assert_eq!(
            rows.billing_continuations, before.billing_continuations,
            "{mode}"
        );
        assert_eq!(rows.trusted_signed_out, before.trusted_signed_out, "{mode}");
        assert_eq!(rows.billing_refusals, before.billing_refusals, "{mode}");

        let markers: BTreeSet<_> = rows
            .billing_continuations
            .iter()
            .map(|row| {
                assert_eq!(row.principal, "principal-a");
                assert_eq!(row.run_id, "run-a");
                assert_eq!(row.marker.credential_id, "key-a");
                (
                    row.selection_id.as_str(),
                    row.admission_id.as_str(),
                    row.marker.block_written,
                )
            })
            .collect();
        assert_eq!(
            markers,
            BTreeSet::from([
                ("first", "covered", true),
                ("refusal", "covered", false),
                ("retry", "covered", false),
                ("no-block", "marker-only", false),
            ])
        );
        assert_eq!(
            legacy.signed_out.len(),
            4,
            "legacy signed-out rows are unchanged"
        );
        assert_eq!(
            rows.trusted_signed_out,
            [TrustedSignedOutObservationRow {
                observation_id: "trusted".into(),
                principal: "principal-a".into(),
                admission_id: "closed".into(),
                run_id: "run-a".into(),
                credential_id: "key-signed-out".into(),
            }]
        );
        let refusals: BTreeSet<_> = rows
            .billing_refusals
            .iter()
            .map(|row| {
                (
                    row.observation_id.as_str(),
                    row.principal.as_str(),
                    row.admission_id.as_str(),
                    row.run_id.as_str(),
                    row.credential_id.as_str(),
                )
            })
            .collect();
        assert_eq!(
            refusals,
            BTreeSet::from([
                (
                    "same-run-other-admission",
                    "principal-a",
                    "uncovered",
                    "run-a",
                    "key-a"
                ),
                ("other-run", "principal-a", "other-run", "run-b", "key-a"),
                (
                    "other-principal",
                    "principal-b",
                    "covered",
                    "run-a",
                    "key-a"
                ),
                ("different-key", "principal-a", "covered", "run-a", "key-b"),
                ("delayed", "principal-a", "marker-only", "run-a", "key-a"),
            ])
        );

        let hold = store
            .account_read(|tx| tx.continuation("principal-a", "retry"))
            .unwrap()
            .unwrap();
        let hold_question: Value = serde_json::from_str(&hold.body_json).unwrap();
        assert_eq!(hold_question["routing_held_nanos"], 123);
        assert_eq!(hold_question["routing_card_owner"], "sample-issuer");
        assert_eq!(
            hold.answer_json,
            question("run-a", "covered", "hold").answer_json
        );
    }
}

#[test]
fn run_evidence_cannot_be_smuggled_or_survive_rollback() {
    let scratch = ScratchDir::new("run-evidence-validation");
    for mode in ["direct", "writer"] {
        let store = SqliteRouteStateStore::open(&descriptor(&scratch, mode)).unwrap();
        let error = write(&store, mode, |tx| {
            let mut plain = question("run-a", "a", "hold");
            let mut body: Value = serde_json::from_str(&plain.body_json).unwrap();
            body[BILLING_MARKER_MEMBER] = json!({"credential_id":"key-a", "block_written":true});
            plain.body_json = body.to_string();
            assert!(tx
                .record_continuation(
                    "principal-a",
                    "forged",
                    &plain,
                    "run-a",
                    "a",
                    "prior-decision",
                    None
                )
                .is_err());

            let stored = question("run-a", "a", "hold");
            for (run, original, key) in [
                ("run-b", "a", "key-a"),
                ("run-a", "b", "key-a"),
                ("run-a", "a", "key-b"),
            ] {
                assert!(tx
                    .record_continuation(
                        "principal-a",
                        "mismatch",
                        ContinuationRecord::Billing {
                            record: &stored,
                            marker: &BillingContinuationMarker {
                                credential_id: key.into(),
                                block_written: true
                            },
                        },
                        run,
                        original,
                        "prior-decision",
                        None
                    )
                    .is_err());
            }
            tx.record_continuation(
                "principal-a",
                "aborted",
                ContinuationRecord::Billing {
                    record: &stored,
                    marker: &BillingContinuationMarker {
                        credential_id: "key-a".into(),
                        block_written: true,
                    },
                },
                "run-a",
                "a",
                "prior-decision",
                None,
            )?;
            Err::<(), _>(err("abort after a valid answer"))
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("abort after a valid answer"),
            "{error}"
        );
        store
            .account_read(|tx| {
                assert!(
                    AdmissionRunEvidenceRows::load(tx)?
                        .billing_continuations
                        .is_empty(),
                    "{mode}"
                );
                assert!(tx.continuation("principal-a", "aborted")?.is_none());
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn run_evidence_does_not_bind_old_reports_to_a_later_admission() {
    let scratch = ScratchDir::new("run-evidence-unbound");
    for mode in ["direct", "writer"] {
        let descriptor = descriptor(&scratch, mode);
        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        write(&store, mode, |tx| {
            tx.insert_observation(&AccountObservationRow {
                observation_id: "old-unbound".into(),
                principal: "principal-a".into(),
                runner: "runner-a".into(),
                event_id: "event-old-unbound".into(),
                kind: "credential_refused".into(),
                admission_id: Some("later".into()),
                bound: false,
                observation_json: json!({"provider_code":"billing_exhausted"}).to_string(),
                effects_json: "[]".into(),
                received_at: 0,
            })
        })
        .unwrap();
        write(&store, mode, |tx| {
            admission(tx, "principal-a", "later", "run-a", "started")?;
            observe(
                tx,
                "bound",
                "principal-a",
                "later",
                "credential_refused",
                json!({
                    "provider_code":"billing_exhausted"
                }),
                json!([]),
            )
        })
        .unwrap();
        drop(store);

        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        let rows = store.account_read(AdmissionRunEvidenceRows::load).unwrap();
        let ids: Vec<_> = rows
            .billing_refusals
            .iter()
            .map(|row| row.observation_id.as_str())
            .collect();
        assert_eq!(ids, ["bound"], "{mode}");
        assert_eq!(rows.billing_refusals[0].credential_id, "key-a", "{mode}");
    }
}

fn run_only_report(
    id: &str,
    principal: &str,
    run: Value,
    credential: Value,
) -> AccountObservationRow {
    AccountObservationRow {
        observation_id: id.into(),
        principal: principal.into(),
        runner: "runner-a".into(),
        event_id: format!("event-{id}"),
        kind: "credential_refused".into(),
        admission_id: None,
        bound: false,
        observation_json: json!({
            "provider_code": "billing_exhausted", "run_id": run, "credential_id": credential,
            "observed_at_ms": 1,
        })
        .to_string(),
        effects_json: "[]".into(),
        received_at: 5,
    }
}

fn run_only_marker(
    tx: &AccountTx<'_>,
    selection: &str,
    admission: &str,
    block_written: bool,
) -> RouteStateResult<()> {
    tx.record_continuation(
        "principal-a",
        selection,
        ContinuationRecord::Billing {
            record: &question("run-a", admission, "hold"),
            marker: &BillingContinuationMarker {
                credential_id: "key-a".into(),
                block_written,
            },
        },
        "run-a",
        admission,
        "prior-decision",
        None,
    )
    .map(|_| ())
}

#[test]
fn run_only_billing_refusal_reopens_only_router_marked_exact_reports() {
    let scratch = ScratchDir::new("run-only-billing-reopen");
    for mode in ["direct", "writer"] {
        let desc = descriptor(&scratch, mode);
        let old = SqliteRouteStateStore::open_at_version_for_test(&desc, 119).unwrap();
        let spoof = r#"{ "provider_code":"billing_exhausted", "run_id":"run-a", "credential_id":"key-a", "run_only_billing_refusal":true }"#;
        old.account_transaction(|tx| {
            tx.conn.execute(
                "INSERT INTO account_observation
                 (observation_id,principal,runner,event_id,kind,bound,observation_json,effects_json,received_at)
                 VALUES ('old','principal-a','runner-a','event-old','credential_refused',0,?1,'[]',999)",
                [spoof],
            ).map_err(err)?;
            Ok(())
        }).unwrap();
        drop(old);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, mode, |tx| {
            for (principal, id, run, state) in [
                ("principal-a", "marker-source", "run-a", "finished"),
                ("principal-a", "replacement", "run-a", "started"),
                ("principal-a", "other-run", "run-b", "started"),
                ("principal-b", "foreign", "run-a", "started"),
            ] {
                admission(tx, principal, id, run, state)?;
            }
            let report = |id| run_only_report(id, "principal-a", json!("run-a"), json!("key-a"));
            tx.insert_observation(&report("before-marker"))?;
            run_only_marker(tx, "false-only", "marker-source", false)?;
            let mark = |row: &AccountObservationRow| {
                tx.insert_observation((row, ObservationEvidence::RunOnlyBillingRefusal))
            };
            mark(&report("genuine"))?;
            tx.insert_observation(&report("later-unmarked"))?;
            for (id, principal, run, key) in [
                ("foreign", "principal-b", json!("run-a"), json!("key-a")),
                ("other-run", "principal-a", json!("run-b"), json!("key-a")),
                ("wrong-key", "principal-a", json!("run-a"), json!("key-b")),
                ("empty-run", "principal-a", json!(""), json!("key-a")),
                ("empty-key", "principal-a", json!("run-a"), json!("")),
                ("non-string-run", "principal-a", json!(1), json!("key-a")),
                ("non-string-key", "principal-a", json!("run-a"), json!(true)),
            ] {
                mark(&run_only_report(id, principal, run, key))?;
            }
            let mut named = report("named-but-unbound");
            named.admission_id = Some("missing".into());
            mark(&named)?;
            let mut non_billing = report("non-billing");
            non_billing.observation_json =
                r#"{"provider_code":"other","run_id":"run-a","credential_id":"key-a"}"#.into();
            mark(&non_billing)?;

            let mut duplicate = report("repeat-old");
            duplicate.event_id = "event-old".into();
            assert!(mark(&duplicate).is_err());
            let mut duplicate = report("repeat-genuine");
            duplicate.event_id = "event-genuine".into();
            assert!(mark(&duplicate).is_err());
            Ok(())
        })
        .unwrap();
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        store
            .account_read(|tx| {
                let rows = AdmissionRunEvidenceRows::load(tx)?;
                assert!(rows.billing_refusals.is_empty(), "{mode}");
                assert_eq!(
                    rows.run_only_billing_refusals,
                    [RunOnlyBillingRefusalObservationRow {
                        observation_id: "genuine".into(),
                        principal: "principal-a".into(),
                        run_id: "run-a".into(),
                        credential_id: "key-a".into(),
                    }],
                    "{mode}"
                );
                let old = tx
                    .observation_by_event("principal-a", "runner-a", "event-old")?
                    .unwrap();
                assert_eq!(old.observation_json, spoof, "{mode}");
                let row = tx
                    .observation_by_event("principal-a", "runner-a", "event-genuine")?
                    .unwrap();
                assert!(!row.bound && row.admission_id.is_none(), "{mode}");
                assert_eq!(row.effects_json, "[]", "{mode}");
                assert_eq!(
                    row.observation_json,
                    run_only_report("genuine", "principal-a", json!("run-a"), json!("key-a"))
                        .observation_json,
                    "{mode}"
                );
                Ok(())
            })
            .unwrap();

        // The global block supersedes the report for the entire run, even if
        // the block was written by a different admission from the false marker.
        write(&store, mode, |tx| {
            run_only_marker(tx, "wrote-block", "replacement", true)
        })
        .unwrap();
        assert!(
            store
                .account_read(AdmissionRunEvidenceRows::load)
                .unwrap()
                .run_only_billing_refusals
                .is_empty(),
            "{mode}"
        );
    }
}

#[test]
fn run_only_billing_refusal_and_event_receipt_roll_back_together() {
    let scratch = ScratchDir::new("run-only-billing-rollback");
    for mode in ["direct", "writer"] {
        let desc = descriptor(&scratch, mode);
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, mode, |tx| {
            admission(tx, "principal-a", "a", "run-a", "started")?;
            run_only_marker(tx, "false-only", "a", false)
        })
        .unwrap();
        let error = write(&store, mode, |tx| {
            tx.insert_observation((
                &run_only_report("aborted", "principal-a", json!("run-a"), json!("key-a")),
                ObservationEvidence::RunOnlyBillingRefusal,
            ))?;
            assert_eq!(
                AdmissionRunEvidenceRows::load(tx)?
                    .run_only_billing_refusals
                    .len(),
                1
            );
            Err::<(), _>(err("abort marked report"))
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("abort marked report"),
            "{mode}: {error}"
        );
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        store
            .account_read(|tx| {
                let rows = AdmissionRunEvidenceRows::load(tx)?;
                assert_eq!(rows.billing_continuations.len(), 1, "{mode}");
                assert!(rows.run_only_billing_refusals.is_empty(), "{mode}");
                assert!(
                    tx.observation_by_event("principal-a", "runner-a", "event-aborted")?
                        .is_none(),
                    "{mode}"
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn run_only_billing_refusal_load_uses_sparse_and_keyed_indexes() {
    let scratch = ScratchDir::new("run-only-billing-plans");
    let store = SqliteRouteStateStore::open(&descriptor(&scratch, "plans")).unwrap();
    store
        .with_reader_for_test(|conn| {
            let plan = collect(
                conn,
                &format!("EXPLAIN QUERY PLAN {}", run_only_billing_refusals_sql()),
                [],
                |row| row.get::<_, String>(3),
            )?;
            assert!(
                plan.iter().any(|step| step
                    .contains("SCAN o USING INDEX account_observation_run_only_billing_refusal")),
                "{plan:?}"
            );
            let keyed_seek = |step: &str, prefix: &str, index: &str| {
                step.starts_with(prefix)
                    && step.contains(index)
                    && step.contains("(principal=? AND run_id=?)")
            };
            assert!(
                plan.iter().any(|step| keyed_seek(
                    step,
                    "SEARCH a ",
                    "account_admission_started_by_run"
                )),
                "{plan:?}"
            );
            let markers = plan
                .iter()
                .filter(|step| keyed_seek(step, "SEARCH m ", "account_continue_billing_by_run"))
                .count();
            assert_eq!(markers, 2, "{plan:?}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn run_evidence_fails_closed_for_damaged_markers_only() {
    let scratch = ScratchDir::new("run-evidence-damaged");
    for mode in ["direct", "writer"] {
        let store = SqliteRouteStateStore::open(&descriptor(&scratch, mode)).unwrap();
        write(&store, mode, |tx| {
            let historical = V1Recorded {
                body_json: "{\"old_question\":".into(),
                answer_json: "{}".into(),
            };
            tx.record_continuation(
                "principal-a",
                "legacy",
                &historical,
                "run-a",
                "a",
                "prior-decision",
                None,
            )
        })
        .unwrap();
        assert!(store
            .account_read(AdmissionRunEvidenceRows::load)
            .unwrap()
            .billing_continuations
            .is_empty());

        let stored = question("run-a", "a", "hold");
        let question: Value = serde_json::from_str(&stored.body_json).unwrap();
        let valid_marker = json!({"credential_id":"key-a", "block_written":true});
        let marked = |marker: Value| {
            let mut question = question.clone();
            question[BILLING_MARKER_MEMBER] = marker;
            question
        };
        for (case, body) in [
            ("null", marked(Value::Null).to_string()),
            (
                "malformed",
                marked(json!({"credential_id":"key-a"})).to_string(),
            ),
            (
                "wrong-key",
                marked(json!({"credential_id":"key-b", "block_written":true})).to_string(),
            ),
            ("wrong-run", {
                let mut question = marked(valid_marker.clone());
                question["run_id"] = json!("run-b");
                question.to_string()
            }),
            (
                "truncated",
                "{\"routing_billing\":{\"credential_id\":".into(),
            ),
        ] {
            write(&store, mode, move |tx| {
                // Only a damaged store can contain these rows; the writer rejects them.
                tx.conn.execute(
                    "INSERT INTO account_continue (principal,selection_id,request_json,answer_json,run_id,admission_id,previous_decision_id)
                     VALUES ('principal-a','damaged',?1,'{}','run-a','a','prior-decision')
                     ON CONFLICT (principal,selection_id) DO UPDATE SET request_json=excluded.request_json",
                    [&body],
                ).map_err(err)?;
                Ok(())
            }).unwrap();
            let error = store
                .account_read(AdmissionRunEvidenceRows::load)
                .unwrap_err();
            assert_eq!(
                error.kind,
                StoreErrorKind::Damaged,
                "{mode} {case}: {error}"
            );
            assert!(
                error.text.contains("selection damaged"),
                "{mode} {case}: {error}"
            );
        }
    }
}

#[test]
fn run_evidence_observation_loads_use_keyed_indexes() {
    let scratch = ScratchDir::new("run-evidence-plans");
    let store = SqliteRouteStateStore::open(&descriptor(&scratch, "plans")).unwrap();
    store.with_reader_for_test(|conn| {
        let plan = |sql: &str| collect(conn, &format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get::<_, String>(3));
        let sign_in = plan(&trusted_signed_out_sql())?;
        for index in ["account_observation_signed_out", "account_admission_started_by_run"] {
            assert!(sign_in.iter().any(|step| step.contains(index)), "{sign_in:?}");
        }
        let billing = plan(BILLING_REFUSALS_SQL)?;
        assert!(billing.iter().any(|step| step.contains("SEARCH o USING INDEX account_observation_by_admission (principal=? AND admission_id=?)")), "{billing:?}");
        let closed = plan(&closed_billing_refusals_sql())?;
        for seek in [
            "SCAN account_admission USING COVERING INDEX account_admission_started_by_run",
            "SEARCH m USING INDEX account_continue_billing_by_run (principal=? AND run_id=?)",
            "SEARCH a USING INDEX sqlite_autoindex_account_admission_1 (principal=? AND admission_id=?)",
            "SEARCH o USING INDEX account_observation_by_admission (principal=? AND admission_id=?)",
        ] {
            assert!(closed.iter().any(|step| step.contains(seek)), "missing {seek}: {closed:?}");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn dormant_run_evidence_loads_use_sparse_indexes_and_keyed_observation_seeks() {
    let scratch = ScratchDir::new("dormant-run-evidence-plans");
    let store = SqliteRouteStateStore::open(&descriptor(&scratch, "plans")).unwrap();
    store.with_reader_for_test(|conn| {
        for (sql, required) in [
            (trust_query(""), &["account_observation_signed_out"][..]),
            (run_only_billing_refusals_query(true), &["account_observation_run_only_billing_refusal"]),
            (closed_billing_refusals_query(true), &[
                "SCAN m USING INDEX account_continue_billing_by_run",
                "SEARCH o USING INDEX account_observation_by_admission (principal=? AND admission_id=?)",
            ]),
            (PRE_START_BILLING_REFUSALS_SQL.to_owned(), &[
                "account_admission_open",
                "SEARCH o USING INDEX account_observation_by_admission (principal=? AND admission_id=?)",
            ]),
        ] {
            let plan = collect(conn, &format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get::<_, String>(3))?;
            for step in required {
                assert!(plan.iter().any(|entry| entry.contains(step)), "missing {step}: {plan:?}");
            }
        }
        Ok(())
    }).unwrap();
}
