use super::*;
use crate::account_writer as writer;
use cortexkit_test_support::ScratchDir;
use serde_json::json;
use striatum_core::route_state_store::CredentialRefusal;
use striatum_store::{AccountCommandKind, BillingContinuationMarker};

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
    tx.sql_for_test().insert_pin(&pin)?;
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
        tx.set_observation_effects(id, true, effects)?;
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
    let mut planned = store.plan_account_continuations(cutoff, 128).unwrap();
    assert_eq!(planned.len(), 3);
    assert!(planned.contains(&blocked));
    planned.retain(|rowid| *rowid != blocked);
    write(&store, true, move |tx| {
        assert_eq!(tx.delete_account_continuations(cutoff, &[blocked])?, 1);
        assert!(!tx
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
    write(&store, true, move |tx| {
        assert_eq!(tx.delete_account_continuations(cutoff, &planned)?, 2);
        Ok(())
    })
    .unwrap();
    assert!(evidence(&store, true)
        .billing_exclusions(PRINCIPAL, RUN)
        .is_empty());
}
