use super::*;

macro_rules! reply_fixture {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/budget-owner-v1.2/",
            $name,
            ".reply.json"
        ))
    };
}

const ALLOW: &[u8] = reply_fixture!("repeat-allow");
const ALLOW_NO_HOLD: &[u8] = reply_fixture!("allow-no-hold");
const REFUSE: &[u8] = reply_fixture!("refuse");
const PENDING: &[u8] = reply_fixture!("pending");
const ZERO_ESTIMATE: &[u8] = reply_fixture!("zero-estimate");
const RELEASE: &[u8] = reply_fixture!("release");
const CAPTURE_TIME: u64 = 1_767_268_800_000;
const HOLD_EXPIRES: u64 = 1_767_270_600_000;

#[tokio::test]
async fn published_owner_verdict_replies_are_unwrapped_by_account_for() {
    let _clock = crate::InjectedClock::set(CAPTURE_TIME);
    let _ = crate::logging::take_operator_warnings();
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::script(
        &subject.harness(),
        running_owner(),
        [ALLOW, ALLOW_NO_HOLD, ZERO_ESTIMATE, REFUSE, PENDING]
            .into_iter()
            .map(Reply::Wire)
            .collect(),
    )
    .await;

    for (name, hold) in [
        ("allow", Some("example-hold")),
        ("allow-no-hold", None),
        ("zero-estimate", Some("example-zero-hold")),
    ] {
        let (ty, answer) = runner.call("route.account_for", &request(name)).await;
        assert_eq!(ty, FrameType::Response, "{name}: {answer}");
        let offer = &answer["result"];
        assert_eq!(offer["account"]["method"], "apikey", "{name}: {answer}");
        assert_eq!(
            offer.get("budget_hold").cloned(),
            hold.map(
                |hold| json!({"hold_id":hold,"expires_at_ms":HOLD_EXPIRES,"owner":BUDGET_MODULE})
            ),
            "{name}: {answer}"
        );
    }
    for (name, bytes) in [("refuse", REFUSE), ("pending", PENDING)] {
        let (ty, answer) = runner.call("route.account_for", &request(name)).await;
        assert_eq!(ty, FrameType::Error, "{name}: {answer}");
        assert_eq!(answer["code"], "spend_limit_reached", "{name}: {answer}");
        let captured: Value = serde_json::from_slice(bytes).unwrap();
        let mut detail = json!({"limit": captured["result"]["limit"]});
        if name == "pending" {
            detail["card_id"] = json!("example-card");
        }
        assert_eq!(answer["detail"], detail, "{name}: {answer}");
        no_admission(&subject, name);
    }
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5, "{calls:?}");
    assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
    let warnings = crate::logging::take_operator_warnings();
    assert!(
        warnings
            .iter()
            .all(|line| !line.contains("budget/v1 owner unavailable")),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn published_owner_release_reply_completes_a_rolled_back_account_for() {
    let _held_replies = HeldReplyTimeout::extend();
    let _clock = crate::InjectedClock::set(CAPTURE_TIME);
    let (subject, runner) = setup(true, false).await;
    let (verdict_ready, ready) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![Reply::WaitWire(ready, ALLOW), Reply::Wire(RELEASE)],
    )
    .await;
    let id = "published-owner-release";
    let params = request(id);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        tokio::time::timeout(Duration::from_secs(30), owner.received.notified())
            .await
            .unwrap();
        let chosen = owner.calls.lock().unwrap()[0]["params"]["credential_id"]
            .as_str()
            .unwrap()
            .to_owned();
        withdraw_credential(&subject, &chosen);
        verdict_ready.send(()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    no_admission(&subject, id);
    tokio::time::timeout(Duration::from_secs(30), owner.received.notified())
        .await
        .unwrap();
    let records = subject
        .harness()
        .store()
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    assert!(records.release_is_excluded(BUDGET_MODULE, "example-hold"));
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":"example-hold"}})
    );
}
