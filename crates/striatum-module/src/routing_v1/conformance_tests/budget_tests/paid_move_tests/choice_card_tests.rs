use super::super::first_wait_tests::{choice, opted_in, wait};
use super::approval_resolution_tests::approvals;
use super::recovered_hold_tests::reopen;
use super::*;

#[tokio::test]
async fn a_kept_placement_is_not_separate_from_an_older_card() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
            Reply::Now(wait(json!(1731))),
            Reply::Now(no_hold()),
            SILENT,
            Reply::Now(allow()),
            Reply::Now(card()),
            Reply::Now(wait(json!(1999))),
        ],
    )
    .await;
    let (_, mut placement) = start(&runner, Reassign).await;
    let issued = choice(
        runner.call("route.account_for", &placement).await,
        Some(1731),
    );
    placement["choice"] = issued.clone();
    assert_eq!(
        choice(
            runner.call("route.account_for", &placement).await,
            Some(1000)
        ),
        issued
    );

    let mut extension = placement.clone();
    extension["admission_id"] = json!("fixture-distinct-move");
    extension.as_object_mut().unwrap().remove("choice");
    assert_eq!(
        refused(&runner, Reassign, &extension).await["card_id"],
        "fixture-card"
    );
    let asked = calls(&owner);
    assert_eq!(asked.len(), 7, "{asked:?}");
    assert_eq!(asked[4]["params"]["request_id"], RUN);
    assert!(asked[4]["params"].get("hold_id").is_none());
    looks_for_hold(&asked[5]);
    assert_ne!(asked[6]["params"]["request_id"], RUN);
    assert_eq!(asked[6]["params"]["hold_id"], HOLD);
    let before = approvals(&subject);
    assert_eq!(before.len(), 1);

    let reply = runner.call("route.account_for", &placement).await;
    assert_eq!(
        calls(&owner),
        asked,
        "the kept placement is not an extension"
    );
    assert_eq!(choice(reply, Some(1000)), issued);
    assert_eq!(approvals(&subject), before);
    no_admission(&subject, placement["admission_id"].as_str().unwrap());
}

async fn restored_card_returned_for_a_new_quote(
    tail: Vec<Reply>,
) -> (KitSubject, Route, Provider, Value, [Value; 2]) {
    let (subject, _) = setup(true, false).await;
    set_input_rate(&subject, 2.0);
    let runner = opted_in(&subject).await;
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(wait(json!(1999))),
            Reply::Now(wait(json!(1731))),
            Reply::Now(card()),
        ],
    )
    .await;
    let (_, params) = start(&runner, Reassign).await;
    set_input_rate(&subject, 4.0);
    let distinct = choice(runner.call("route.account_for", &params).await, Some(1999));
    set_input_rate(&subject, 2.0);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    set_input_rate(&subject, 3.0);
    assert_eq!(
        refused(&runner, Reassign, &params).await["card_id"],
        "fixture-card"
    );
    let asked = calls(&first);
    assert_eq!(asked.len(), 4, "{asked:?}");
    assert_ne!(
        asked[2]["params"]["request_id"],
        asked[3]["params"]["request_id"]
    );
    let before = approvals(&subject);
    assert_eq!(before.len(), 1);
    assert_eq!(
        before[0].spending_request_id.as_deref(),
        asked[3]["params"]["request_id"].as_str()
    );

    let (fresh, _) = reopen(&subject, false).await;
    set_input_rate(&fresh, 2.0);
    let runner = opted_in(&fresh).await;
    let owner = Provider::script_tracking_bindings(
        &fresh.harness(),
        wait_answer_tests::capable(),
        [Reply::Now(allow()), Reply::Now(card())]
            .into_iter()
            .chain(tail)
            .collect(),
    )
    .await;
    assert_eq!(
        refused(&runner, Reassign, &params).await["card_id"],
        "fixture-card"
    );
    let repeated = calls(&owner);
    assert_eq!(repeated.len(), 2, "{repeated:?}");
    looks_for_hold(&repeated[0]);
    assert_eq!(
        repeated[1]["params"]["request_id"],
        asked[2]["params"]["request_id"]
    );
    assert_eq!(
        approvals(&fresh),
        before,
        "the older card keeps its durable question ID"
    );
    (fresh, runner, owner, params, [issued, distinct])
}

#[tokio::test]
async fn a_restored_card_returned_for_the_new_quote_blocks_its_echo() {
    let (subject, runner, owner, mut params, [issued, _]) =
        restored_card_returned_for_a_new_quote(vec![Reply::Now(no_hold())]).await;
    let before = approvals(&subject);
    let asked = calls(&owner);
    params["choice"] = issued.clone();
    let reply = runner.call("route.account_for", &params).await;
    assert_eq!(
        calls(&owner),
        asked,
        "the issuer returned this card for the echoed question"
    );
    assert_eq!(choice(reply, Some(1000)), issued);
    assert_eq!(approvals(&subject), before);
    no_admission(&subject, params["admission_id"].as_str().unwrap());
}

#[tokio::test]
async fn silence_on_a_separate_quote_does_not_return_the_older_card() {
    let (subject, runner, owner, mut params, [_, distinct]) =
        restored_card_returned_for_a_new_quote(vec![SILENT]).await;
    let before = approvals(&subject);
    set_input_rate(&subject, 4.0);
    params["choice"] = distinct.clone();
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        distinct
    );
    let asked = calls(&owner);
    assert_eq!(asked.len(), 3, "{asked:?}");
    assert_ne!(
        asked[1]["params"]["request_id"],
        asked[2]["params"]["request_id"]
    );
    assert_eq!(asked[2]["params"]["hold_id"], HOLD);
    assert_eq!(approvals(&subject), before);
    no_admission(&subject, params["admission_id"].as_str().unwrap());
}

#[tokio::test]
async fn an_observed_card_alias_does_not_block_another_run_of_the_same_principal() {
    let (subject, runner, owner, ..) = restored_card_returned_for_a_new_quote(vec![
        Reply::Now(wait(json!(1731))),
        Reply::Now(wait(json!(1999))),
    ])
    .await;
    let before = approvals(&subject);
    let id = "fixture-unrelated-card-run";
    let mut params = request(id);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1999)),
        issued
    );
    let asked = calls(&owner);
    assert_eq!(asked.len(), 4, "{asked:?}");
    assert!(asked[2..]
        .iter()
        .all(|call| call["params"]["request_id"] == id));
    assert_eq!(approvals(&subject), before);
    no_admission(&subject, id);
}
