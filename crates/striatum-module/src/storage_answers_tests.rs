use super::*;
use subc_protocol::FrameType;

const FAULTS: [StorageFault; 5] = [
    StorageFault::DiskFull,
    StorageFault::Locked,
    StorageFault::OtherProcess,
    StorageFault::NoAccess,
    StorageFault::Disk,
];

#[test]
fn an_answer_that_passes_through_twice_stays_the_same() {
    for fault in FAULTS {
        assert_eq!(passing(sentence(fault)), Some(sentence(fault)), "{fault:?}");
    }
    assert_eq!(passing(UNNAMED), Some(UNNAMED));
}

#[test]
fn damage_and_faults_in_routing_are_not_worth_a_retry() {
    for error in [
        "route-state store: storage backend: database disk image is malformed",
        "route-state store: storage backend: no such table: account_pin",
        sentence(StorageFault::Damaged),
    ] {
        assert!(body(error).is_none(), "{error}");
    }
}

/// The older operations build their refusals in many places and send them
/// through one function.
#[tokio::test]
async fn an_older_operation_says_that_the_fault_can_pass() {
    async fn sent(message: &str) -> Value {
        let (writer, mut frames) = tokio::sync::mpsc::channel(1);
        crate::route_transport::send_route_error(&writer, 1, 7, 1, 9, "store_error", message)
            .await
            .unwrap();
        let frame = frames.recv().await.unwrap();
        assert_eq!(frame.header.ty, FrameType::Error);
        serde_json::from_slice(&frame.body).unwrap()
    }
    let refused = sent("set_decision_outcome: route-state store: database or disk is full").await;
    assert_eq!(
        refused,
        json!({
            "code": "routing_not_ready",
            "message": "The disk is full, so routing can't save its decision.",
            "detail": {"retryable": true, "retry_after_ms": 5000, "cause": "store_unavailable"},
        })
    );
    let refused = sent("set_decision_outcome: no such table: x").await;
    assert_eq!(refused["code"], "store_error");
}
