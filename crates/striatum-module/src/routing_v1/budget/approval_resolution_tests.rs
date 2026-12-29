use std::sync::{mpsc, Arc};

use striatum_core::route_state_store::{RouteStateStoreError, StoreErrorKind};
use striatum_store::{AccountCommandKind, ApprovalIssuer, ApprovalIssuerKey, STATE_DIVERGED};

use super::{spending_records_tests::fixture, Budget};
use crate::account_state::AccountCommand;

fn card(id: &str, admission: &str) -> ApprovalIssuer {
    ApprovalIssuer {
        key: ApprovalIssuerKey {
            issuer: "fixture-owner".into(),
            principal: "runner:fixture".into(),
            admission_id: admission.into(),
            card_id: id.into(),
        },
        spending_request_id: Some("fixture-request".into()),
        run_admission_id: None,
        resolved: false,
    }
}

#[test]
fn a_replayed_writer_batch_resolves_only_the_card_that_remained_unique() {
    let (_scratch, store) = fixture();
    let known = card("first-card", "first-admission");
    let in_writer = known.clone();
    crate::account_writer::execute(&store, AccountCommandKind::Repair, move |tx| {
        tx.save_approval_issuer(&in_writer)?;
        Ok(())
    })
    .unwrap();
    let budget = Budget::restore(&store).unwrap();
    let stamp = budget.0.lock().unwrap().approvals.stamp(
        &known.key.principal,
        &known.key.issuer,
        known.spending_request_id.as_deref().unwrap(),
    );
    let resolution = stamp.resolution(&budget, None).unwrap();
    let (entered, wait) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let blocked = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            entered.send(()).unwrap();
            gate.recv().unwrap();
            Ok(())
        })
        .unwrap();
    wait.recv().unwrap();

    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let checks = Arc::clone(&count);
    let resolve = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |tx, state| {
            checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            resolution.write(&mut AccountCommand::new(tx, state))
        })
        .unwrap();
    let (diverged, wait) = mpsc::channel();
    let (retry, gate) = mpsc::channel();
    let mut diverged = Some(diverged);
    let last = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            if let Some(diverged) = diverged.take() {
                diverged.send(()).unwrap();
                gate.recv().unwrap();
                return Err(RouteStateStoreError::new(
                    StoreErrorKind::Diverged,
                    STATE_DIVERGED,
                ));
            }
            Ok(())
        })
        .unwrap();
    resume.send(()).unwrap();
    wait.recv().unwrap();
    let rows = || {
        store
            .account_read(|tx| Ok(tx.load_spending_records()?.approvals().len()))
            .unwrap()
    };
    assert_eq!(rows(), 1, "the first batch has not committed");
    // Another reply arrived while the first batch was still uncommitted.
    // Even without a saved row for it yet, the old cardless answer can no
    // longer identify which card it answered.
    budget
        .0
        .lock()
        .unwrap()
        .approvals
        .restore_missing(card("other-card", "other-admission"), false);
    retry.send(()).unwrap();
    blocked.wait().unwrap();
    assert!(!resolve.wait().unwrap());
    last.wait().unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert_eq!(rows(), 1);
}
