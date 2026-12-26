//! The settings screen's requests hold a blocking thread only while they work,
//! never while they wait for another thread or for their turn.

use std::future::Future;
use std::time::Duration;

use super::*;

/// Far longer than these requests take. It only ends a test whose requests wait
/// for each other.
const STUCK: Duration = Duration::from_secs(60);

/// Run `requests` where one thread has to do all blocking work.
fn on_one_blocking_thread(requests: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let finished = runtime.block_on(async { tokio::time::timeout(STUCK, requests).await });
    // Dropping the runtime would wait for the thread of a stuck request.
    runtime.shutdown_background();
    assert!(finished.is_ok(), "the requests wait for each other");
}

fn has_picks(page: &Value) -> bool {
    by_difficulty(&task(page, SUMMARY)["ranges"])
        .iter()
        .any(Value::is_string)
}

#[test]
fn two_pages_and_a_selection_finish_together() {
    on_one_blocking_thread(async {
        let (harness, owner) = opened(|_| {}).await;
        let (first, second) = (direct(&harness).await, direct(&harness).await);
        let (saved, other, selected) = tokio::join!(
            call(&first, json!({})),
            call(&second, json!({})),
            select(&owner, 40, 0, json!({})),
        );
        assert!(has_picks(&saved) && has_picks(&other));
        assert_eq!(selected, FrameType::Response);
    });
}

/// A level first needs the strongest score, then the picks of the draft, then
/// those of the saved settings when no earlier page left them.
#[test]
fn a_change_that_needs_three_evaluations_finishes() {
    on_one_blocking_thread(async {
        let (harness, _) = opened(|_| {}).await;
        let route = direct(&harness).await;
        let saved = call(&route, json!({})).await;
        capture::clear();
        let change = json!({"kind": "quick_setup", "level": "balanced"});
        let draft = call(
            &route,
            json!({"base": saved["base"], "edits": [], "change": change}),
        )
        .await;
        assert!(has_picks(&draft));
        assert!(!draft["edits"].as_array().unwrap().is_empty(), "{draft}");
        assert!(draft["changes"].is_object(), "{draft}");
    });
}

#[test]
fn requests_waiting_for_their_turn_leave_the_thread_to_a_selection() {
    on_one_blocking_thread(async {
        let (harness, owner) = opened(|_| {}).await;
        let (viewer, simulator) = (direct(&harness).await, direct(&harness).await);
        let base = held(&harness.config_path_for_test()).unwrap();
        let open = json!({});
        let job = json!({"base": Draft::unedited(&base).base(), "edits": [],
            "task": SUMMARY, "iq": 40, "eq": 20});

        let turn = super::super::turn().await;
        let mut waiting = std::pin::pin!(async {
            tokio::join!(
                viewer.call(OP, &open),
                simulator.call("route.settings_simulate", &job),
            )
        });
        let early = tokio::time::timeout(Duration::from_millis(300), &mut waiting).await;
        assert!(early.is_err(), "the requests didn't wait for their turn");
        assert_eq!(select(&owner, 40, 0, json!({})).await, FrameType::Response);

        drop(turn);
        let ((page, _), (simulation, _)) = waiting.await;
        assert_eq!(page, FrameType::Response);
        assert_eq!(simulation, FrameType::Response);
    });
}
