use super::*;
use cortexkit_role_routing::{
    account_continue::BILLING_EXHAUSTED, capabilities::ACCOUNT_CONTINUE_BILLING,
};

const SPARE: &str = "fixture-spare";
const RUN: &str = "fixture-paid-reset-run";

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

#[tokio::test]
async fn billing_replacement_exclusions_also_filter_quota_sign_in_and_saved_resets() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::with_catalog(
        &[FIRST, SECOND, SPARE],
        |catalog| {
            catalog.models[0].priced_per_token = true;
        },
        |catalog| {
            for row in &mut catalog.accounts {
                row.method = "apikey".into();
            }
        },
    )
    .await;
    rig.harness
        .edit_config(|config| config["providers"][PROVIDER]["subscription"] = json!(false));
    rig.use_up_as_read(SPARE).await;
    let mut admission = rig.request(RUN);
    admission["warm_credential"] = json!(credential(FIRST));
    let admitted = rig.ask(&admission).await;
    given(&admitted, FIRST);
    rig.start(RUN).await;
    let mut question = json!({"mode":"continue", "run_id":RUN,"admission_id":RUN,"conversation_key":RUN,
        "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],"selection_id":"billing-refusal",
        "exhausted":{"credential_id":credential(FIRST),"account":FIRST,"limit_window":BILLING_EXHAUSTED,"observed_at_ms":NOW}});
    let offered = result(
        crate::routing_v1::describe::with_candidate_capabilities(
            &[ACCOUNT_CONTINUE_BILLING],
            rig.ask(&question),
        )
        .await,
    );
    assert_eq!(offered["kind"], "offer", "{offered}");
    assert_eq!(offered["account"], SECOND);
    rig.no_question();
    rig.observe(json!({"event_id":"use-paid-offer", "kind":"admission_started", "admission_id":RUN,"run_id":RUN,
        "served_account_id":SECOND,"credential_id":credential(SECOND)})).await;

    let _later = crate::InjectedClock::set(NOW + MINUTE);
    let positive = json!([{"id":"fixture-credit", "label":"Paid credit", "funding":"purchased", "basis":"reported",
        "expiresAt":account_selection::rfc3339((NOW + HOUR) as i64), "remaining":{"minor":100,"exponent":2,"unit":"USD"}}]);
    rig.read(Reading {
        spend: positive.clone(),
        ..Reading::new(FIRST, NOW + MINUTE, 20.0)
    });
    crate::account_writer::clear_blocks_for_login(
        rig.harness.store(),
        &credential(FIRST),
        &[],
        (NOW + MINUTE) as i64,
    )
    .unwrap();
    question["previous_decision_id"] = offered["decision_id"].clone();
    question["selection_id"] = json!("quota-after-billing");
    question["exhausted"] = json!({"credential_id":credential(SECOND),"account":SECOND,
        "limit_window":"seven_day","observed_at_ms":NOW + MINUTE,"resets_at_ms":RESET});
    let mut quota_retry = question.clone();

    // Both the topped-up key and the spare have a saved reset. Only the
    // spare may appear in the request that consumes one for this run.
    rig.read(Reading {
        spend: positive,
        five_hours: json!({"usedPercent":100.0}),
        ..Reading::new(FIRST, NOW + MINUTE, 20.0)
    });
    rig.read(Reading {
        saved: 0,
        ..Reading::new(SECOND, NOW + MINUTE, 100.0)
    });
    let waiting = result(rig.ask(&question).await);
    assert_eq!(waiting["kind"], "hold", "{waiting}");
    assert_eq!(waiting["detail"]["waiting_for"], "saved_reset", "{waiting}");
    let asked = rig.question();
    assert!(asked.question.credential_refs.contains(&credential(SPARE)));
    assert!(!asked.question.credential_refs.contains(&credential(FIRST)));
    rig.answer(&asked, USED());

    question["selection_id"] = json!("signed-out-after-billing");
    question["exhausted"]["limit_window"] = json!("signed_out");
    question["exhausted"]
        .as_object_mut()
        .unwrap()
        .remove("resets_at_ms");
    rig.switch("by_hand");
    let _reset = crate::InjectedClock::set(NOW + MINUTE + 10_000);
    let waiting = result(rig.ask(&question).await);
    assert_eq!(waiting["kind"], "hold", "{waiting}");
    assert_eq!(waiting["until_ms"], RESET, "{waiting}");
    rig.no_question();
    rig.read(Reading::new(SPARE, NOW + MINUTE + 9_000, 0.0));
    quota_retry["selection_id"] = json!("quota-spare-ready");
    let offer = result(rig.ask(&quota_retry).await);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], SPARE, "{offer}");
    question["selection_id"] = json!("signed-out-spare-ready");
    let offer = result(rig.ask(&question).await);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], SPARE, "{offer}");
}
