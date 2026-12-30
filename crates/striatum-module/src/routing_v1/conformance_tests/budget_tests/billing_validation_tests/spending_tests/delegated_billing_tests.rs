use super::*;

#[tokio::test]
async fn delegated_paid_continuation_can_only_offer_a_key_on_the_bound_provider() {
    use crate::managed_settings::test_daemon::ID;

    const CONSUMER: &str = "prefrontal.example";
    const BARRED: &str = "other-paid-provider";
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    publish(&subject, &[FIRST], Some(2.0)).await;
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] = json!({
            "owner":fixture::CONSUMER.trim_start_matches("reserved:"), "mode":"demand"
        });
    });
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        json!({"delegated_providers":[fixture::SUBSCRIPTION_PROVIDER]}),
    );
    let consumer = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let selected = answer(
        consumer
            .call(
                "route.select",
                &json!({"consumer":CONSUMER,"pin":fixture::HOLD_FIRST,"requirements":{"iq":50}}),
            )
            .await,
    );
    let binding = harness
        .store()
        .bound_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(binding.binding.project_id.as_deref(), Some(ID));
    assert!(!binding.facts.project_nonpayable, "{selected}");
    let runner = first_wait_tests::opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        owner_capabilities(),
        vec![
            Reply::Now(allow_with_limits()),
            Reply::Now(allow_with_limits()),
        ],
    )
    .await;
    let mut admission = request(RUN);
    admission["decision_id"] = selected["decision_id"].clone();
    let (original, mut question) = start_continuation_from(&runner, RUN, &admission).await;
    assert_eq!(original["account"]["credential_id"], FIRST, "{original}");
    question["previous_decision_id"] = selected["decision_id"].clone();
    question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);

    let mut roster = catalog(&[FIRST, B, C]);
    roster
        .accounts
        .iter_mut()
        .find(|row| row.credential_id == C)
        .unwrap()
        .provider = BARRED.into();
    publish_roster(&subject, &roster).await;
    quote(&subject, Some(2.0));
    let offer = assert_offer(ask(&runner, &question).await, B);
    let calls = trace(&owner);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_extension(&calls[1], &question, B);
    let moved = harness
        .store()
        .bound_decision(offer["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(moved.binding.provider, fixture::SUBSCRIPTION_PROVIDER);
    assert_eq!(moved.binding.project_id.as_deref(), Some(ID));
    assert!(!moved.facts.project_nonpayable);
}
