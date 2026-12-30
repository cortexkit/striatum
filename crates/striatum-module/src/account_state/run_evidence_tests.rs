use super::*;
use crate::account_writer as writer;
use cortexkit_test_support::ScratchDir;
use serde_json::json;
use striatum_core::route_state_store::CredentialRefusal;
use striatum_store::{AccountCommandKind, BillingContinuationMarker, ObservationEvidence};

mod dormant_tests;
mod generated_tests;

const PRINCIPAL: &str = "runner-a";
const RUN: &str = "run-a";
const KEY: &str = "key-a";
const NOW: i64 = 10_000_000;

fn write<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    queued: bool,
    mut f: impl FnMut(&mut AccountCommand<'_>) -> RouteStateResult<T> + Send + 'static,
) -> RouteStateResult<T> {
    if queued {
        writer::execute(store, AccountCommandKind::Repair, f)
    } else {
        store.account_transaction(|tx| f(&mut AccountCommand::new(tx, None)))
    }
}

fn open_admission(
    tx: &mut AccountCommand<'_>,
    principal: &str,
    id: &str,
    credential: &str,
    run: Option<&str>,
) -> RouteStateResult<()> {
    let (pin, row) = admission_tests::pinned_admission_for_route(
        principal,
        id,
        "provider-a",
        "model-a",
        "account-a",
        credential,
        NOW,
    );
    tx.insert_pin(&pin)?;
    tx.insert_admission(&row)?;
    if let Some(run) = run {
        assert!(tx.mark_admission_started(principal, id, Some(run), NOW, false)?);
    }
    Ok(())
}

fn answer(
    tx: &mut AccountCommand<'_>,
    selection: &str,
    admission: &str,
    credential: &str,
    window: &str,
    kind: &str,
    block_written: Option<bool>,
) -> RouteStateResult<()> {
    let record = V1Recorded {
        body_json: json!({
            "run_id": RUN, "admission_id": admission,
            "exhausted": {"account": "account-a", "credential_id": credential, "limit_window": window},
        })
        .to_string(),
        answer_json: json!({"kind": kind}).to_string(),
    };
    let marker = block_written.map(|block_written| BillingContinuationMarker {
        credential_id: credential.into(),
        block_written,
    });
    let record = match &marker {
        Some(marker) => ContinuationRecord::Billing {
            record: &record,
            marker,
        },
        None => ContinuationRecord::Plain(&record),
    };
    let offer = (kind == "offer").then_some(("decision-offer", "offered", NOW + 100));
    tx.record_continuation(
        PRINCIPAL,
        selection,
        record,
        RUN,
        admission,
        "decision-a",
        offer,
    )
}

fn bound_report(
    tx: &mut AccountCommand<'_>,
    id: &str,
    admission: &str,
    kind: &str,
    body: serde_json::Value,
    effects: &str,
    bind_later: bool,
) -> RouteStateResult<()> {
    tx.insert_observation(&AccountObservationRow {
        observation_id: id.into(),
        principal: PRINCIPAL.into(),
        runner: "runner-a".into(),
        event_id: id.into(),
        kind: kind.into(),
        admission_id: Some(admission.into()),
        bound: !bind_later,
        received_at: NOW + 1,
        observation_json: body.to_string(),
        effects_json: if bind_later { "[]" } else { effects }.into(),
    })?;
    if bind_later {
        let original = tx.admission(PRINCIPAL, admission)?;
        tx.set_observation_effects(id, true, effects, original.as_ref())?;
    }
    Ok(())
}

fn evidence(store: &SqliteRouteStateStore, queued: bool) -> run_evidence::RunEvidence {
    let loaded = store.account_read(AccountState::load).unwrap().run_evidence;
    if queued {
        assert_eq!(snapshot(store).unwrap().run_evidence, loaded);
    }
    loaded
}

fn run_only_report(id: &str, credential: &str, received_at: i64) -> AccountObservationRow {
    AccountObservationRow {
        observation_id: id.into(),
        principal: PRINCIPAL.into(),
        runner: PRINCIPAL.into(),
        event_id: id.into(),
        kind: "credential_refused".into(),
        admission_id: None,
        bound: false,
        received_at,
        observation_json: json!({
            "run_id": RUN,
            "credential_id": credential,
            "provider_code": "billing_exhausted",
            "run_only_billing_refusal": true,
        })
        .to_string(),
        effects_json: "[]".into(),
    }
}

#[test]
fn queued_run_only_billing_refusal_mirrors_commit_rollback_and_retention() {
    run_only_billing_refusal_lifecycle(true);
}

#[test]
fn direct_run_only_billing_refusal_survives_durable_reopen() {
    run_only_billing_refusal_lifecycle(false);
}

#[test]
fn run_has_started_reports_missing_working_state() {
    let scratch = ScratchDir::new("module-run-without-working-state");
    let desc =
        striatum_store::dev_descriptor("run-only", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, false, |tx| {
        open_admission(tx, PRINCIPAL, "a1", KEY, Some(RUN))?;
        let error = tx.run_has_started(PRINCIPAL, RUN).unwrap_err();
        assert!(error.to_string().contains("admission state is not loaded"));
        Ok(())
    })
    .unwrap();
}

fn run_only_billing_refusal_lifecycle(queued: bool) {
    const OTHER_KEY: &str = "key-b";
    let scratch = ScratchDir::new("module-run-only-billing-refusal");
    let desc =
        striatum_store::dev_descriptor("run-only", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, queued, |tx| {
        open_admission(tx, PRINCIPAL, "a1", KEY, Some(RUN))?;
        open_admission(tx, PRINCIPAL, "a2", KEY, Some(RUN))?;
        open_admission(tx, PRINCIPAL, "reserved", KEY, None)?;
        open_admission(tx, "runner-b", "other", KEY, Some(RUN))?;
        for (selection, credential) in [("exclude-a", KEY), ("exclude-b", OTHER_KEY)] {
            answer(
                tx,
                selection,
                "a1",
                credential,
                "billing_exhausted",
                "hold",
                Some(false),
            )?;
        }
        tx.insert_observation(&run_only_report("unmarked", KEY, NOW + 1))
    })
    .unwrap();
    let seeded = evidence(&store, queued);
    assert!(seeded.has_run_billing_marker(PRINCIPAL, RUN, KEY));
    assert!(!seeded.has_run_billing_marker(PRINCIPAL, RUN, "unrelated-key"));
    assert!(!seeded.has_run_billing_marker(PRINCIPAL, "another-run", KEY));
    assert!(!seeded.has_run_billing_marker("runner-b", RUN, KEY));
    assert!(!seeded.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));

    write(&store, queued, |tx| {
        tx.insert_observation((
            &run_only_report("first", KEY, NOW + 2),
            ObservationEvidence::RunOnlyBillingRefusal,
        ))?;
        tx.set_observation_effects("first", false, "[]", None)?;
        bound_report(
            tx,
            "bound",
            "a2",
            "credential_refused",
            json!({"provider_code": "billing_exhausted"}),
            "[]",
            true,
        )
    })
    .unwrap();
    if queued {
        assert!(
            snapshot(&store)
                .unwrap()
                .run_evidence
                .has_run_only_billing_refusal(PRINCIPAL, RUN, KEY),
            "the first marked report is missing from published run evidence"
        );
    }
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    let first = evidence(&store, queued);
    assert!(
        first.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY),
        "the first marked report is missing from reopened run evidence"
    );
    assert!(!first.has_run_only_billing_refusal(PRINCIPAL, "another-run", KEY));
    assert!(!first.has_run_only_billing_refusal("runner-b", RUN, KEY));
    assert!(!first.has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));

    let rejected = write(&store, queued, move |tx| -> RouteStateResult<()> {
        tx.insert_observation((
            &run_only_report("second-key", OTHER_KEY, NOW + 3),
            ObservationEvidence::RunOnlyBillingRefusal,
        ))?;
        if queued {
            assert!(tx
                .run_evidence()?
                .has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));
        }
        Err(RouteStateStoreError::other("reject after the report"))
    });
    assert!(rejected
        .unwrap_err()
        .to_string()
        .contains("reject after the report"));
    assert_eq!(evidence(&store, queued), first);

    let cutoff = NOW + 86_400_000;
    write(&store, queued, move |tx| {
        tx.insert_observation((
            &run_only_report("second-key", OTHER_KEY, NOW + 3),
            ObservationEvidence::RunOnlyBillingRefusal,
        ))?;
        assert!(tx.mark_admission_finished(PRINCIPAL, "a1", NOW + 4)?);
        if queued {
            assert!(tx.run_has_started(PRINCIPAL, RUN)?);
        }
        assert_eq!(tx.prune_account_observations(cutoff, 128)?, 1);
        Ok(())
    })
    .unwrap();
    let partially_closed = evidence(&store, queued);
    assert!(partially_closed.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
    assert!(partially_closed.has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));
    let mut pruned_copy = partially_closed.clone();
    pruned_copy.remove_observation(&"first".into());
    assert!(!pruned_copy.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
    assert!(pruned_copy.has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));

    write(&store, queued, move |tx| {
        answer(
            tx,
            "block-a",
            "a1",
            KEY,
            "billing_exhausted",
            "hold",
            Some(true),
        )?;
        if queued {
            assert!(!tx
                .run_evidence()?
                .has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
        }
        assert_eq!(tx.prune_account_observations(cutoff, 128)?, 1);
        Ok(())
    })
    .unwrap();
    let superseded = evidence(&store, queued);
    assert!(superseded.has_run_billing_marker(PRINCIPAL, RUN, KEY));
    assert!(!superseded.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
    assert!(superseded.has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));
    assert!(superseded.has_billing_refusal(PRINCIPAL, RUN, "a2", KEY));
    assert!(!superseded.has_billing_refusal(PRINCIPAL, RUN, "a2", OTHER_KEY));

    write(&store, queued, move |tx| {
        assert!(tx.mark_admission_finished(PRINCIPAL, "a2", NOW + 5)?);
        if queued {
            assert!(!tx.run_has_started(PRINCIPAL, RUN)?);
            assert!(tx.run_has_started("runner-b", RUN)?);
        }
        Ok(())
    })
    .unwrap();
    let closed = evidence(&store, queued);
    assert!(!closed.has_run_only_billing_refusal(PRINCIPAL, RUN, OTHER_KEY));
    assert!(closed.has_run_billing_marker(PRINCIPAL, RUN, OTHER_KEY));
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(evidence(&store, queued), closed);
    write(&store, queued, move |tx| {
        assert_eq!(tx.prune_account_observations(cutoff, 128)?, 2);
        Ok(())
    })
    .unwrap();
    assert_eq!(evidence(&store, queued), closed);
}

#[test]
fn run_evidence_publishes_all_answers_rolls_back_and_reopens() {
    let scratch = ScratchDir::new("module-run-evidence-reopen");
    for (mode, queued) in [("direct", false), ("queued", true)] {
        let desc = striatum_store::dev_descriptor(
            "run-evidence",
            scratch.path().join(mode).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, queued, |tx| {
            open_admission(tx, PRINCIPAL, "a1", KEY, Some(RUN))?;
            open_admission(tx, PRINCIPAL, "offered", "key-c", None)?;
            answer(
                tx,
                "offer",
                "a1",
                KEY,
                "billing_exhausted",
                "offer",
                Some(true),
            )?;
            assert!(tx.mark_admission_finished(PRINCIPAL, "a1", NOW + 1)?);
            open_admission(tx, PRINCIPAL, "a2", "key-b", Some(RUN))?;
            answer(
                tx,
                "hold",
                "a2",
                "key-b",
                "billing_exhausted",
                "hold",
                Some(false),
            )?;
            answer(
                tx,
                "refuse",
                "a2",
                "key-c",
                "billing_exhausted",
                "refuse",
                Some(false),
            )?;
            answer(tx, "quota", "a2", "key-quota", "five_hour", "hold", None)?;
            open_admission(tx, PRINCIPAL, "a3", "key-d", Some(RUN))?;
            Ok(())
        })
        .unwrap();

        let failure = write(&store, queued, move |tx| -> RouteStateResult<()> {
            answer(
                tx,
                "rolled-back",
                "a3",
                "key-d",
                "billing_exhausted",
                "hold",
                Some(false),
            )?;
            if queued {
                assert!(tx
                    .run_evidence()?
                    .billing_exclusions(PRINCIPAL, RUN)
                    .contains("key-d"));
            } else {
                assert!(tx.run_evidence().is_err());
            }
            Err(RouteStateStoreError::other(
                "reject the command after inserting the marker",
            ))
        });
        assert!(failure.is_err());

        let refusal = CredentialRefusal {
            provider_id: "provider-a".into(),
            credential_id: KEY.into(),
            code: "billing_exhausted".into(),
        };
        writer::record_credential_entitlement_fence(&store, &refusal, None, NOW + 1).unwrap();
        assert!(!writer::clear_blocks_for_login(&store, KEY, &[], NOW + 2)
            .unwrap()
            .is_empty());
        let before = evidence(&store, queued);
        assert_eq!(
            before.billing_exclusions(PRINCIPAL, RUN),
            [KEY, "key-b", "key-c"].map(str::to_owned).into()
        );
        assert!(before.billing_exclusions(PRINCIPAL, "other-run").is_empty());
        assert!(before.billing_exclusions("other-runner", RUN).is_empty());
        assert!(before.has_billing_marker(PRINCIPAL, RUN, "a1", KEY));
        assert!(!before.has_billing_marker(PRINCIPAL, RUN, "a2", KEY));
        assert!(before.billing_block_written(PRINCIPAL, RUN, None, KEY));
        assert!(!before.billing_block_written(PRINCIPAL, RUN, Some("a2"), KEY));
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        assert_eq!(evidence(&store, queued), before, "{mode}");
    }
}

#[test]
fn direct_pruning_one_billing_answer_keeps_the_other_answers_exclusion() {
    let scratch = ScratchDir::new("direct-run-evidence-duplicate");
    let desc =
        striatum_store::dev_descriptor("run-evidence", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, false, |tx| {
        open_admission(tx, PRINCIPAL, "admission", KEY, Some(RUN))?;
        for selection in ["first", "second"] {
            answer(
                tx,
                selection,
                "admission",
                KEY,
                "billing_exhausted",
                "hold",
                Some(false),
            )?;
        }
        assert!(tx.mark_admission_finished(PRINCIPAL, "admission", NOW + 1)?);
        Ok(())
    })
    .unwrap();
    let prune = |store: &SqliteRouteStateStore| {
        store
            .account_transaction(|tx| tx.prune_account_continuations(NOW + 2, 1))
            .unwrap()
    };
    assert_eq!(prune(&store), 1);
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(
        evidence(&store, false).billing_exclusions(PRINCIPAL, RUN),
        [KEY.to_owned()].into()
    );
    assert_eq!(prune(&store), 1);
    assert!(evidence(&store, false)
        .billing_exclusions(PRINCIPAL, RUN)
        .is_empty());
}

#[test]
fn billing_marker_run_is_unambiguous_and_counts_each_selection() {
    let mut index = run_evidence::RunEvidence::default();
    let marker = BillingContinuationMarker {
        credential_id: KEY.into(),
        block_written: false,
    };
    let block = BillingContinuationMarker {
        block_written: true,
        ..marker.clone()
    };
    let other_key = BillingContinuationMarker {
        credential_id: "key-b".into(),
        ..marker.clone()
    };
    index.record_billing(PRINCIPAL, RUN, "a1", "first", "account-a", &marker);
    index.record_billing(PRINCIPAL, RUN, "a1", "second", "account-a", &block);
    index.record_billing(
        PRINCIPAL,
        "other-run",
        "a1",
        "other-key",
        "account-a",
        &other_key,
    );
    index.record_billing(
        PRINCIPAL,
        "other-run",
        "a2",
        "other-id",
        "account-a",
        &marker,
    );
    index.record_billing(
        "runner-b",
        "other-run",
        "a1",
        "other-owner",
        "account-a",
        &marker,
    );
    assert_eq!(index.billing_marker_run(PRINCIPAL, "a1", KEY), Some(RUN));
    assert_eq!(
        index.billing_marker_run(PRINCIPAL, "a1", "key-b"),
        Some("other-run")
    );
    assert_eq!(index.billing_marker_run(PRINCIPAL, "none", KEY), None);
    assert_eq!(index.billing_marker_run("runner-c", "a1", KEY), None);

    index.record_billing(
        PRINCIPAL,
        "other-run",
        "a1",
        "ambiguous",
        "account-b",
        &marker,
    );
    assert_eq!(index.billing_marker_run(PRINCIPAL, "a1", KEY), None);
    assert!(index.billing_marker_matches_account(PRINCIPAL, RUN, "a1", KEY, "account-a"));
    assert!(!index.billing_marker_matches_account(PRINCIPAL, RUN, "a1", KEY, "account-b"));
    assert!(!index.billing_marker_matches_account(PRINCIPAL, RUN, "a1", "key-b", "account-a"));
    assert!(!index.billing_marker_matches_account(PRINCIPAL, RUN, "a2", KEY, "account-a"));
    assert!(!index.billing_marker_matches_account("runner-b", RUN, "a1", KEY, "account-a"));
    assert!(index.billing_marker_matches_account(PRINCIPAL, "other-run", "a1", KEY, "account-b"));

    let deleted = |selection: &str, run: &str| striatum_store::PrunedContinuation {
        rowid: 0,
        principal: PRINCIPAL.into(),
        selection_id: selection.into(),
        admission_id: "a1".into(),
        run_id: run.into(),
        previous_decision_id: "decision-a".into(),
        decision_id: None,
        used: false,
    };
    index.prune_continuations(&[deleted("first", RUN)]);
    assert!(index.billing_marker_matches_account(PRINCIPAL, RUN, "a1", KEY, "account-a"));
    assert_eq!(index.billing_marker_run(PRINCIPAL, "a1", KEY), None);
    index.prune_continuations(&[deleted("ambiguous", "other-run")]);
    assert_eq!(index.billing_marker_run(PRINCIPAL, "a1", KEY), Some(RUN));
    index.prune_continuations(&[deleted("second", RUN)]);
    assert!(!index.billing_marker_matches_account(PRINCIPAL, RUN, "a1", KEY, "account-a"));
    assert_eq!(index.billing_marker_run(PRINCIPAL, "a1", KEY), None);
    assert_eq!(
        index.billing_marker_run(PRINCIPAL, "a1", "key-b"),
        Some("other-run")
    );
}

#[test]
fn closed_bound_billing_refusal_survives_queued_close_and_reopen() {
    closed_bound_billing_refusal_lifecycle(true);
}

#[test]
fn closed_bound_billing_refusal_survives_direct_close_and_reopen() {
    closed_bound_billing_refusal_lifecycle(false);
}

fn closed_bound_billing_refusal_lifecycle(queued: bool) {
    let scratch = ScratchDir::new("closed-bound-billing-lifetime");
    for (mode, report_before_marker) in [("report-first", true), ("marker-first", false)] {
        let desc = striatum_store::dev_descriptor(
            "closed-bound-billing",
            scratch.path().join(mode).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let report = move |tx: &mut AccountCommand<'_>| {
            bound_report(
                tx,
                "independent",
                "a1",
                "credential_refused",
                json!({"provider_code": "billing_exhausted"}),
                "[]",
                report_before_marker,
            )
        };
        write(&store, queued, move |tx| {
            open_admission(tx, PRINCIPAL, "a1", KEY, Some(RUN))?;
            if report_before_marker {
                report(tx)?;
            }
            answer(
                tx,
                "false-marker",
                "a1",
                KEY,
                "billing_exhausted",
                "hold",
                Some(false),
            )?;
            if !report_before_marker {
                report(tx)?;
            }
            open_admission(tx, PRINCIPAL, "a2", KEY, Some(RUN))
        })
        .unwrap();
        let before = evidence(&store, queued);
        assert!(before.has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));

        write(&store, queued, |tx| {
            assert!(tx.mark_admission_finished(PRINCIPAL, "a1", NOW + 2)?);
            Ok(())
        })
        .unwrap();
        if queued {
            assert!(
                snapshot(&store)
                    .unwrap()
                    .run_evidence
                    .has_billing_refusal(PRINCIPAL, RUN, "a1", KEY),
                "closing only a1 dropped the published report ({mode})"
            );
        }

        let cutoff = NOW + 86_400_000;
        if queued {
            assert_eq!(
                writer::prune_account_admissions(&store, cutoff, 128, cutoff).unwrap(),
                0
            );
        } else {
            write(&store, false, move |tx| {
                assert_eq!(tx.prune_account_admissions(cutoff, 128, cutoff)?, 0);
                Ok(())
            })
            .unwrap();
        }
        write(&store, queued, move |tx| {
            assert_eq!(tx.prune_account_observations(cutoff, 128)?, 0);
            Ok(())
        })
        .unwrap();
        drop(store);

        let store = SqliteRouteStateStore::open(&desc).unwrap();
        let reloaded = evidence(&store, queued);
        assert!(reloaded.has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));
        assert!(!reloaded.has_billing_refusal(PRINCIPAL, RUN, "a2", KEY));
        assert_eq!(reloaded.billing_marker_run(PRINCIPAL, "a1", KEY), Some(RUN));

        let failure = write(&store, queued, move |tx| -> RouteStateResult<()> {
            assert!(tx.mark_admission_finished(PRINCIPAL, "a2", NOW + 3)?);
            if queued {
                assert!(!tx
                    .run_evidence()?
                    .has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));
            }
            Err(RouteStateStoreError::other("reject the final close"))
        });
        assert!(failure
            .unwrap_err()
            .to_string()
            .contains("reject the final close"));
        assert_eq!(evidence(&store, queued), reloaded);

        write(&store, queued, |tx| {
            assert!(tx.mark_admission_finished(PRINCIPAL, "a2", NOW + 3)?);
            Ok(())
        })
        .unwrap();
        let closed = evidence(&store, queued);
        assert!(!closed.has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));
        assert!(closed.has_billing_marker(PRINCIPAL, RUN, "a1", KEY));
        write(&store, queued, move |tx| {
            assert_eq!(tx.prune_account_observations(cutoff, 128)?, 1);
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn closed_bound_billing_refusal_publishes_only_after_report_commit() {
    let scratch = ScratchDir::new("closed-bound-billing-late-report");
    let desc = striatum_store::dev_descriptor(
        "closed-bound-billing",
        scratch.path().join("db").to_string_lossy(),
    );
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, true, |tx| {
        open_admission(tx, PRINCIPAL, "a1", KEY, Some(RUN))?;
        answer(
            tx,
            "false-marker",
            "a1",
            KEY,
            "billing_exhausted",
            "hold",
            Some(false),
        )?;
        open_admission(tx, PRINCIPAL, "a2", KEY, Some(RUN))?;
        assert!(tx.mark_admission_finished(PRINCIPAL, "a1", NOW + 2)?);
        Ok(())
    })
    .unwrap();
    let cutoff = NOW + 86_400_000;
    assert_eq!(
        writer::prune_account_admissions(&store, cutoff, 128, cutoff).unwrap(),
        0,
        "admission retention dropped the source before its first report could bind"
    );
    let report = |tx: &mut AccountCommand<'_>| {
        bound_report(
            tx,
            "delayed",
            "a1",
            "credential_refused",
            json!({"provider_code": "billing_exhausted", "run_id": RUN, "credential_id": KEY}),
            "[]",
            true,
        )
    };
    let failure = write(&store, true, move |tx| -> RouteStateResult<()> {
        report(tx)?;
        assert!(tx
            .run_evidence()?
            .has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));
        Err(RouteStateStoreError::other("reject the bound report"))
    });
    assert!(failure
        .unwrap_err()
        .to_string()
        .contains("reject the bound report"));
    assert!(!evidence(&store, true).has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));

    write(&store, true, report).unwrap();
    let committed = evidence(&store, true);
    assert!(committed.has_billing_refusal(PRINCIPAL, RUN, "a1", KEY));
    assert!(!committed.has_billing_refusal(PRINCIPAL, RUN, "a2", KEY));
    write(&store, true, move |tx| {
        assert_eq!(tx.prune_account_observations(cutoff, 128)?, 0);
        let receipt = tx
            .observation_by_event(PRINCIPAL, "runner-a", "delayed")?
            .unwrap();
        assert!(receipt.bound);
        assert_eq!(receipt.admission_id.as_deref(), Some("a1"));
        Ok(())
    })
    .unwrap();
}

#[test]
fn run_evidence_prunes_individual_markers_and_keeps_uncovered_reports() {
    let scratch = ScratchDir::new("module-run-evidence-prune");
    let desc =
        striatum_store::dev_descriptor("run-evidence", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, true, |tx| {
        open_admission(tx, PRINCIPAL, "a1", "key-sign-in", Some(RUN))?;
        open_admission(tx, PRINCIPAL, "a2", KEY, Some(RUN))?;
        open_admission(tx, PRINCIPAL, "a3", KEY, Some(RUN))?;
        bound_report(
            tx,
            "trusted",
            "a1",
            "signed_out",
            json!({"run_id": RUN, "exhausted": {"credential_id": "key-sign-in"}}),
            r#"[{"effect":"signed_out_fence"}]"#,
            false,
        )?;
        assert!(tx.mark_admission_finished(PRINCIPAL, "a1", NOW + 2)?);

        answer(
            tx,
            "blocked",
            "a2",
            KEY,
            "billing_exhausted",
            "hold",
            Some(true),
        )?;
        answer(
            tx,
            "retry",
            "a2",
            KEY,
            "billing_exhausted",
            "refuse",
            Some(false),
        )?;
        answer(
            tx,
            "no-block",
            "a3",
            KEY,
            "billing_exhausted",
            "hold",
            Some(false),
        )?;
        for (admission, id) in [
            ("a2", "covered"),
            ("a3", "uncovered-1"),
            ("a3", "uncovered-2"),
        ] {
            // The started admission supplies the optional run and credential fields.
            bound_report(
                tx,
                id,
                admission,
                "credential_refused",
                json!({"provider_code": "billing_exhausted"}),
                "[]",
                true,
            )?;
        }
        bound_report(
            tx,
            "report-only",
            "a3",
            "credential_refused",
            json!({"provider_code": "billing_exhausted", "credential_id": "report-only-key"}),
            "[]",
            true,
        )?;
        Ok(())
    })
    .unwrap();
    let before = evidence(&store, true);
    assert_eq!(
        before.trusted_signed_out_exclusions(PRINCIPAL, RUN),
        ["key-sign-in".into()].into()
    );
    assert!(before
        .trusted_signed_out_exclusions("other-runner", RUN)
        .is_empty());
    assert!(before
        .trusted_signed_out_exclusions(PRINCIPAL, "other-run")
        .is_empty());
    assert_eq!(
        before.billing_exclusions(PRINCIPAL, RUN),
        [KEY.to_owned()].into()
    );
    assert!(!before.has_billing_refusal(PRINCIPAL, RUN, "a2", KEY));
    assert!(before.has_billing_refusal(PRINCIPAL, RUN, "a3", KEY));
    assert!(before.has_billing_refusal(PRINCIPAL, RUN, "a3", "report-only-key"));
    let mut pruned_copy = before.clone();
    pruned_copy.remove_observation(&"uncovered-1".into());
    assert!(pruned_copy.has_billing_refusal(PRINCIPAL, RUN, "a3", KEY));
    pruned_copy.remove_observation(&"uncovered-2".into());
    assert!(!pruned_copy.has_billing_refusal(PRINCIPAL, RUN, "a3", KEY));

    let cutoff = NOW + 86_400_000;
    assert_eq!(
        writer::prune_account_observations(&store, cutoff, 128).unwrap(),
        1
    );
    assert_eq!(evidence(&store, true), before);
    assert!(store
        .plan_account_continuations(cutoff, 128)
        .unwrap()
        .is_empty());
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(evidence(&store, true), before);
    write(&store, true, |tx| {
        assert!(tx.mark_admission_finished(PRINCIPAL, "a2", NOW + 3)?);
        assert!(tx.mark_admission_finished(PRINCIPAL, "a3", NOW + 4)?);
        Ok(())
    })
    .unwrap();
    let closed = evidence(&store, true);
    assert!(closed
        .trusted_signed_out_exclusions(PRINCIPAL, RUN)
        .is_empty());
    assert!(!closed.has_billing_refusal(PRINCIPAL, RUN, "a3", KEY));

    let blocked = store
        .account_read(AdmissionRunEvidenceRows::load)
        .unwrap()
        .billing_continuations
        .into_iter()
        .find(|row| row.selection_id == "blocked")
        .unwrap()
        .rowid;
    let planned = store.plan_account_continuations(cutoff, 128).unwrap();
    assert_eq!(planned.len(), 2);
    assert!(!planned.contains(&blocked));
    write(&store, true, move |tx| {
        // A stale plan must not delete the block marker while the matching exclusion remains.
        assert_eq!(tx.delete_account_continuations(cutoff, &[blocked])?, 0);
        assert_eq!(tx.delete_account_continuations(cutoff, &planned)?, 2);
        assert!(tx
            .run_evidence()?
            .billing_block_written(PRINCIPAL, RUN, Some("a2"), KEY));
        assert!(tx
            .run_evidence()?
            .billing_exclusions(PRINCIPAL, RUN)
            .contains(KEY));
        Ok(())
    })
    .unwrap();
    assert_eq!(
        evidence(&store, true).billing_exclusions(PRINCIPAL, RUN),
        [KEY.to_owned()].into()
    );
    assert_eq!(
        store.plan_account_continuations(cutoff, 128).unwrap(),
        [blocked]
    );
    write(&store, true, move |tx| {
        assert_eq!(tx.delete_account_continuations(cutoff, &[blocked])?, 1);
        assert!(!tx
            .run_evidence()?
            .billing_block_written(PRINCIPAL, RUN, Some("a2"), KEY));
        Ok(())
    })
    .unwrap();
    assert!(evidence(&store, true)
        .billing_exclusions(PRINCIPAL, RUN)
        .is_empty());
}
