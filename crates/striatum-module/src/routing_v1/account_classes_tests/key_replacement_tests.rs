use super::*;

#[tokio::test]
async fn sign_in_version_change_keeps_credential_billing_refusal() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup("synthetic", false);
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let selected = caller
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":30}}),
        )
        .await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    let reported = caller
        .call(
            "route.report",
            &json!({"decision_id":selected.1["result"]["decision_id"],
            "outcome":"refused", "credential_id":"oauth:test", "runner_code":"billing_exhausted"}),
        )
        .await;
    assert_eq!(reported.0, FrameType::Response, "{}", reported.1);
    let fences = harness.store().credential_entitlement_fences().unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].credential_id, "oauth:test");
    assert_eq!(fences[0].code, "billing_exhausted");

    let mut rows = credentials.listed_credentials().to_vec();
    rows.iter_mut()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .record_version += 1;
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "refreshed-oauth-token".into(),
            credentials: rows,
            ..Default::default()
        },
        NOW,
    );
    harness.set_credentials(credentials);

    let mut request = account_request("synthetic", "refreshed-token");
    request["requested_account"] = json!({"credential_id":"oauth:test"});
    let blocked = runner.call("route.account_for", &request).await;
    assert_eq!(blocked.0, FrameType::Error, "{}", blocked.1);
    assert_eq!(
        harness.store().credential_entitlement_fences().unwrap(),
        fences
    );
}
