use super::approval_resolution_tests::approvals;
use super::recovered_hold_tests::records;
use super::*;
use crate::retention::{run_retention_pass, PassBudget, RetentionWindows};

const DAY: i64 = 86_400_000;

#[tokio::test]
async fn retention_prunes_resolved_cards_and_recovered_holds_only_after_replays() {
    let start_ms = crate::now_ms();
    let _clock = crate::InjectedClock::set(start_ms);
    let (subject, runner) = setup(true, false).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(
                json!({"decision":"allow", "hold_id":HOLD, "hold_expires_at_ms":start_ms + 60_000}),
            ),
            Reply::Now(refuse()),
            Reply::Now(has_released()),
        ],
    )
    .await;
    let (_, original) = start(&runner, Continue).await;
    let saved = runner.call("route.account_for", &original).await;
    assert_eq!(saved.1["result"]["detail"]["card_id"], "fixture-card");
    let denied = again(Continue, &original, 1);
    assert!(refused(&runner, Continue, &denied).await["card_id"].is_null());
    assert!(approvals(&subject)[0].resolved);
    assert_eq!(records(&subject).len(), 1);

    let h = subject.harness();
    let store = h.store();
    let windows = RetentionWindows::default();
    let budget = PassBudget {
        pause: Duration::ZERO,
        ..PassBudget::default()
    };
    run_retention_pass(store, &windows, start_ms as i64, &budget);
    assert_eq!(runner.call("route.account_for", &original).await, saved);
    assert_eq!(approvals(&subject).len(), 1);
    assert_eq!(records(&subject).len(), 1);
    assert_eq!(calls(&owner).len(), 4);

    let (frame, end) = runner.call("route.account_observe", &json!({
        "kind":"run_finished", "event_id":"fixture-retention-end", "admission_id":RUN, "run_id":RUN,
    })).await;
    assert_eq!(frame, FrameType::Response, "{end}");
    let report = run_retention_pass(store, &windows, start_ms as i64 + 8 * DAY, &budget);
    assert!(report.account_continuations > 0);
    assert!(
        approvals(&subject).is_empty(),
        "the last reply naming the resolved card was pruned"
    );
    assert_eq!(
        records(&subject).len(),
        1,
        "the allocator admission still exists"
    );
    let report = run_retention_pass(store, &windows, start_ms as i64 + 31 * DAY, &budget);
    assert!(report.account_admissions > 0);
    assert!(
        records(&subject).is_empty(),
        "the last admission was pruned"
    );
    crate::account_state::assert_published_equals_fresh_load(store, "spending retention");
}
