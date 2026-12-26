use super::*;

#[tokio::test]
async fn a_scoped_run_can_end_while_its_inherited_hold_is_being_extended() {
    let (subject, _) = three_keys().await;
    let runner = scoped_head(&subject, "fixture-racing-head").await;
    check_late_extension(&subject, &runner).await;
}

#[tokio::test]
async fn two_scoped_reassignments_extend_only_their_own_runs_holds() {
    let (subject, _) = setup(true, false).await;
    let first = scoped_head(&subject, "fixture-first-head").await;
    let second = scoped_head(&subject, "fixture-second-head").await;
    let mut other = allow();
    other["hold_id"] = json!("fixture-second-hold");
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(allow()),
            Reply::Now(other),
            Reply::Now(refuse()),
            Reply::Now(refuse()),
        ],
    )
    .await;

    let a = started(&first).await;
    let b = started(&second).await;
    assert_ne!(a["pin"]["id"], b["pin"]["id"]);
    assert_ne!(a["budget_hold"]["hold_id"], b["budget_hold"]["hold_id"]);
    for (runner, own) in [(&first, &a), (&second, &b)] {
        key_refused(runner, own).await;
        refused(
            runner,
            Reassign,
            &under_pin("fixture-moved", "reassign", own),
        )
        .await;
    }
    let asked = calls(&owner);
    assert_eq!(asked.len(), 4, "{asked:?}");
    assert_eq!(asked[0]["params"]["request_id"], RUN);
    assert_eq!(asked[1]["params"]["request_id"], RUN);
    for (call, own) in [(&asked[2], &a), (&asked[3], &b)] {
        checks_new_key(call, own);
        assert_eq!(
            call["params"]["hold_id"], own["budget_hold"]["hold_id"],
            "{call}"
        );
    }
    assert_ne!(
        asked[2]["params"]["request_id"],
        asked[3]["params"]["request_id"]
    );
}

#[tokio::test]
async fn an_unscoped_pair_shaped_id_is_the_full_spending_id() {
    const PAIR: &str = r#"["fixture-scope","fixture-id"]"#;
    let (subject, runner) = setup(true, false).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(allow()),
            Reply::Now(allow()),
            Reply::Now(refuse()),
        ],
    )
    .await;
    let first = granted(&runner, Reassign, &request(PAIR)).await;
    for observation in [
        json!({"kind":"admission_started","event_id":"fixture-pair-started","admission_id":PAIR,"run_id":"fixture-pair-run"}),
        json!({"kind":"credential_refused","event_id":"fixture-pair-refused","admission_id":PAIR,"provider_code":"billing_exhausted","credential_id":first["account"]["credential_id"]}),
    ] {
        let (frame, answer) = runner.call("route.account_observe", &observation).await;
        assert_eq!(frame, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["observation"]["bound"], true, "{answer}");
    }
    restart(&subject, &owner);
    let mut moved = under_pin("fixture-pair-moved", "reassign", &first);
    moved["conversation_key"] = json!(PAIR);
    refused(&runner, Reassign, &moved).await;
    let asked = calls(&owner);
    assert_eq!(asked.len(), 3, "{asked:?}");
    assert_eq!(asked[0]["params"]["request_id"], PAIR);
    assert_eq!(asked[1]["params"]["request_id"], PAIR);
    assert!(asked[1]["params"].get("credential_id").is_none());
    checks_new_key(&asked[2], &first);
    assert_eq!(asked[2]["params"]["hold_id"], HOLD);
}
