use super::*;

const FIRST: &str = "fixture-source";
const LATER: &str = "fixture-later";
const SIGN_IN_KEY: &str = "fixture-signed-out-key";
const BOUND_KEY: &str = "fixture-delayed-report-key";

fn seed_gap(tx: &mut AccountCommand<'_>) -> RouteStateResult<()> {
    open_admission(tx, PRINCIPAL, FIRST, KEY, Some(RUN))?;
    answer(
        tx,
        "exclude",
        FIRST,
        KEY,
        "billing_exhausted",
        "hold",
        Some(false),
    )?;
    tx.insert_observation((
        &run_only_report("attested", KEY, NOW + 2),
        ObservationEvidence::RunOnlyBillingRefusal,
    ))?;
    for (id, name, effects) in [
        ("trusted", SIGN_IN_KEY, r#"[{"effect":"signed_out_fence"}]"#),
        ("advisory", "fixture-advisory-key", "[]"),
    ] {
        bound_report(
            tx,
            id,
            FIRST,
            "signed_out",
            json!({"run_id":RUN, "exhausted":{"credential_id":name}}),
            effects,
            false,
        )?;
    }
    open_admission(tx, PRINCIPAL, LATER, BOUND_KEY, None)?;
    assert!(tx.mark_admission_finished(PRINCIPAL, FIRST, NOW + 3)?);
    // Both reports bind in the gap: one to a closed source with an existing
    // marker and the other to a reservation whose run has not been reported.
    bound_report(
        tx,
        "closed-source",
        FIRST,
        "credential_refused",
        json!({"provider_code":"billing_exhausted"}),
        "[]",
        true,
    )?;
    bound_report(
        tx,
        "reserved-source",
        LATER,
        "credential_refused",
        json!({"provider_code":"billing_exhausted"}),
        "[]",
        true,
    )?;
    bound_report(
        tx,
        "wrong-run",
        LATER,
        "credential_refused",
        json!({"provider_code":"billing_exhausted", "run_id":"fixture-wrong-run", "credential_id":KEY}),
        "[]",
        true,
    )?;
    Ok(())
}

fn assert_hidden(evidence: &run_evidence::RunEvidence) {
    assert!(evidence
        .trusted_signed_out_exclusions(PRINCIPAL, RUN)
        .is_empty());
    assert!(!evidence.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
    assert!(!evidence.has_billing_refusal(PRINCIPAL, RUN, FIRST, KEY));
    assert!(!evidence.has_billing_refusal(PRINCIPAL, RUN, LATER, BOUND_KEY));
}

fn assert_reactivated(evidence: &run_evidence::RunEvidence) {
    assert_eq!(
        evidence.trusted_signed_out_exclusions(PRINCIPAL, RUN),
        [SIGN_IN_KEY.into()].into()
    );
    assert!(evidence.has_run_only_billing_refusal(PRINCIPAL, RUN, KEY));
    assert!(evidence.has_billing_refusal(PRINCIPAL, RUN, FIRST, KEY));
    assert!(evidence.has_billing_refusal(PRINCIPAL, RUN, LATER, BOUND_KEY));
    assert!(!evidence.has_billing_refusal(PRINCIPAL, RUN, LATER, KEY));
}

fn dormant(store: &SqliteRouteStateStore) -> run_evidence::Dormant {
    let loaded = store
        .account_read(AccountState::load)
        .unwrap()
        .dormant_run_evidence;
    assert_eq!(snapshot(store).unwrap().dormant_run_evidence, loaded);
    loaded
}

#[test]
fn reopen_inside_gap_recovers_retained_reports_on_start_and_rollback_preserves_the_gap() {
    let scratch = ScratchDir::new("dormant-run-evidence-reopen");
    let desc =
        striatum_store::dev_descriptor("run-evidence", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, true, seed_gap).unwrap();
    let in_gap = evidence(&store, true);
    let retained = dormant(&store);
    assert_ne!(retained, run_evidence::Dormant::default());
    assert_hidden(&in_gap);
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(evidence(&store, true), in_gap);
    assert_eq!(dormant(&store), retained);
    write(&store, true, |tx| {
        open_admission(tx, "fixture-other-runner", "same-run-id", KEY, Some(RUN))?;
        open_admission(tx, PRINCIPAL, "other-run", KEY, Some("fixture-other-run"))?;
        assert_hidden(tx.run_evidence()?);
        Ok(())
    })
    .unwrap();
    let before_start = evidence(&store, true);
    let rejected = write(&store, true, |tx| -> RouteStateResult<()> {
        assert!(tx.mark_admission_started(PRINCIPAL, LATER, Some(RUN), NOW + 4, false)?);
        assert_reactivated(tx.run_evidence()?);
        Err(RouteStateStoreError::other(
            "rollback the later admission start",
        ))
    })
    .unwrap_err();
    assert!(rejected
        .to_string()
        .contains("rollback the later admission start"));
    assert_eq!(evidence(&store, true), before_start);
    assert_eq!(dormant(&store), retained);

    write(&store, true, |tx| {
        assert!(tx.mark_admission_started(PRINCIPAL, LATER, Some(RUN), NOW + 5, false)?);
        Ok(())
    })
    .unwrap();
    let active = evidence(&store, true);
    assert_reactivated(&active);
    assert_eq!(dormant(&store), run_evidence::Dormant::default());
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(evidence(&store, true), active);
    write(&store, true, |tx| {
        assert!(tx.mark_admission_finished(PRINCIPAL, LATER, NOW + 6)?);
        assert_hidden(tx.run_evidence()?);
        Ok(())
    })
    .unwrap();
    assert_hidden(&evidence(&store, true));
}

#[test]
fn observation_retention_in_a_gap_removes_reports_before_the_later_start() {
    let scratch = ScratchDir::new("dormant-run-evidence-retention");
    let desc =
        striatum_store::dev_descriptor("run-evidence", scratch.path().join("db").to_string_lossy());
    let store = SqliteRouteStateStore::open(&desc).unwrap();
    write(&store, true, seed_gap).unwrap();
    write(&store, true, |tx| {
        // The recent close protects trusted sign-out even though the row is old.
        // A recent admission close gives bound refusals no such protection.
        assert_eq!(tx.prune_account_observations(NOW + 2, 128)?, 4);
        assert_eq!(tx.prune_account_observations(NOW + 4, 128)?, 2);
        Ok(())
    })
    .unwrap();
    let pruned = evidence(&store, true);
    assert_hidden(&pruned);
    assert_eq!(dormant(&store), run_evidence::Dormant::default());
    drop(store);

    let store = SqliteRouteStateStore::open(&desc).unwrap();
    assert_eq!(evidence(&store, true), pruned);
    write(&store, true, |tx| {
        assert!(tx.mark_admission_started(PRINCIPAL, LATER, Some(RUN), NOW + 5, false)?);
        let run = tx.run_evidence()?;
        assert!(run.has_billing_marker(PRINCIPAL, RUN, FIRST, KEY));
        assert_hidden(run);
        Ok(())
    })
    .unwrap();
    assert_hidden(&evidence(&store, true));
}
