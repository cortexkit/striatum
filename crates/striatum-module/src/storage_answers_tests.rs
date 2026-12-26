use super::*;
use subc_protocol::FrameType;

const FAULTS: [StorageFault; 5] = [
    StorageFault::DiskFull,
    StorageFault::Locked,
    StorageFault::OtherProcess,
    StorageFault::NoAccess,
    StorageFault::Disk,
];

fn failure(kind: StoreErrorKind, text: &str) -> StoreFailure {
    RouteStateStoreError::new(kind, text).into()
}

/// The wording of an error is free, and it can quote another one's.
#[test]
fn the_kind_of_an_error_decides_the_answer_and_its_text_does_not() {
    for fault in FAULTS {
        let body = failure(fault.into(), "worded in some other way")
            .within("reading the catalog")
            .body();
        assert_eq!(body.code, "routing_not_ready", "{fault:?}");
        assert_eq!(body.message, sentence(fault), "{fault:?}");

        let quoted = format!(
            "undecodable answer: {}, database is locked",
            sentence(fault)
        );
        let body = failure(StoreErrorKind::Other, &quoted).body();
        assert_eq!(body.code, "store_error", "{fault:?}");
        assert_eq!(body.message, format!("route-state store: {quoted}"));
        assert!(body.detail.is_none(), "{fault:?}");
    }
}

#[test]
fn damage_and_faults_in_routing_are_not_worth_a_retry() {
    for kind in [
        StoreErrorKind::Damaged,
        StoreErrorKind::Diverged,
        StoreErrorKind::NewerSchema,
        StoreErrorKind::RefusedInput,
        StoreErrorKind::Other,
    ] {
        assert!(passing(kind).is_none(), "{kind:?}");
    }
}

/// An account request keeps one code for both, and the pause only for a fault
/// that passes.
#[test]
fn an_account_refusal_names_the_pause_only_for_a_passing_fault() {
    let worded = |failure: &StoreFailure| format!("in other words: {failure}");
    let busy = failure(StoreErrorKind::Busy, "x").account_refusal(worded);
    assert_eq!(busy.code, RefusalCode::AccountSelectionUnavailable);
    assert_eq!(busy.message, sentence(StorageFault::Locked));
    assert_eq!(busy.detail, detail());
    let fault = failure(StoreErrorKind::Other, "x").account_refusal(worded);
    assert_eq!(fault.code, RefusalCode::AccountSelectionUnavailable);
    assert_eq!(fault.message, "in other words: route-state store: x");
    assert!(fault.detail.is_empty());
}

/// Operations outside the routing contract send the answer that the failure
/// makes.
#[tokio::test]
async fn an_older_operation_says_that_the_fault_can_pass() {
    async fn sent(failure: StoreFailure) -> Value {
        let (writer, mut frames) = tokio::sync::mpsc::channel(1);
        crate::route_transport::send_route_error_body(&writer, 1, 7, 1, 9, failure.body())
            .await
            .unwrap();
        let frame = frames.recv().await.unwrap();
        assert_eq!(frame.header.ty, FrameType::Error);
        serde_json::from_slice(&frame.body).unwrap()
    }
    let refused = sent(
        failure(StoreErrorKind::Full, "database or disk is full").within("set_decision_outcome"),
    )
    .await;
    assert_eq!(
        refused,
        json!({
            "code": "routing_not_ready",
            "message": "The disk is full, so routing can't save its decision.",
            "detail": {"retryable": true, "retry_after_ms": 5000, "cause": "store_unavailable"},
        })
    );
    let refused =
        sent(failure(StoreErrorKind::Other, "no such table: x").within("set_decision_outcome"))
            .await;
    assert_eq!(
        refused,
        json!({
            "code": "store_error",
            "message": "set_decision_outcome: route-state store: no such table: x",
        })
    );
}
