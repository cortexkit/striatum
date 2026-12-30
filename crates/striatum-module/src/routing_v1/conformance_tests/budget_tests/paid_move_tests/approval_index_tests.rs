use super::super::wait_answer_tests::tracked;
use super::*;
use striatum_store::{AccountCommandKind, ApprovalIssuer, ApprovalIssuerKey};

#[tokio::test]
async fn unrelated_grant_and_card_do_not_examine_approval_history() {
    let without_history = examined_rows(0).await;
    let with_history = examined_rows(96).await;
    assert_eq!(
        with_history, without_history,
        "rows examined at grant and card arrival"
    );
}

async fn examined_rows(history: usize) -> (usize, usize) {
    let (subject, runner) = setup(true, true).await;
    let owner = tracker(&subject, vec![Reply::Now(no_hold()), Reply::Now(card())]).await;
    let h = subject.harness();
    crate::account_state::initialize(h.store()).unwrap();
    crate::account_writer::execute(h.store(), AccountCommandKind::Repair, move |tx| {
        for i in 0..history {
            tx.save_approval_issuer(&ApprovalIssuer {
                key: ApprovalIssuerKey {
                    issuer: BUDGET_MODULE.into(),
                    principal: principal(),
                    admission_id: format!("fixture-history-{i}"),
                    card_id: format!("fixture-history-card-{i}"),
                },
                spending_request_id: Some(format!("fixture-history-{i}")),
                run_admission_id: None,
                resolved: i % 2 == 0,
            })?;
        }
        Ok(())
    })
    .unwrap();
    h.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(h.store()).unwrap();
    let budget = tracked(&subject);
    budget.replace_catalog(&searching_owner(), &owner.consumer);
    let before = budget.approval_rows_examined_for_test();
    granted(&runner, Reassign, &request("fixture-unrelated-grant")).await;
    let granted_rows = budget.approval_rows_examined_for_test() - before;
    let before = budget.approval_rows_examined_for_test();
    assert_eq!(
        refused(&runner, Reassign, &request("fixture-unrelated-card")).await["card_id"],
        "fixture-card"
    );
    let card_rows = budget.approval_rows_examined_for_test() - before;
    assert_eq!(calls(&owner).len(), 2);
    (granted_rows, card_rows)
}
