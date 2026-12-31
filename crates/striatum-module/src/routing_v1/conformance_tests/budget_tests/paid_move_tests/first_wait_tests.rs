use super::super::first_wait_tests::{choice, opted_in, wait};
use super::recovered_hold_tests::{records, sees};
use super::*;

#[tokio::test]
async fn the_unchanged_continuation_echo_commits_once_after_a_paid_allow() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(allow()),
            Reply::Now(wait(json!(1731))),
            Reply::Now(allow()),
        ],
    )
    .await;
    let (_, mut params) = start(&runner, Continue).await;
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued;
    let reply = runner.call("route.account_for", &params).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(reply.1["result"]["kind"], "offer");
    assert_eq!(runner.call("route.account_for", &params).await, reply);
    assert_eq!(calls(&owner).len(), 4);
}

#[tokio::test]
async fn a_lookup_wait_stops_the_move_and_an_extension_wait_preserves_the_recovered_hold() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in FORMS {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject).await;
        let (resume, extension) = tokio::sync::oneshot::channel();
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            wait_answer_tests::capable(),
            vec![
                Reply::Now(no_hold()),
                Reply::Now(wait(json!(1731))),
                Reply::Now(allow()),
                Reply::Wait(extension),
            ],
        )
        .await;
        let (first, params) = start(&runner, form).await;
        assert!(first.get("budget_hold").is_none());
        choice(runner.call("route.account_for", &params).await, Some(1731));
        assert_eq!(calls(&owner).len(), 2);
        looks_for_hold(&calls(&owner)[1]);
        assert!(records(&subject).is_empty());

        let (reply, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            sees(&owner, 4).await;
            let calls = calls(&owner);
            looks_for_hold(&calls[2]);
            checks_new_key(&calls[3], &first);
            assert_eq!(calls[3]["params"]["hold_id"], HOLD);
            let recovered = records(&subject);
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].hold_id.as_deref(), Some(HOLD));
            resume.send(wait(json!(299))).unwrap();
        });
        choice(reply, Some(299));
        assert_eq!(calls(&owner).len(), 4);
        assert_eq!(records(&subject).len(), 1);
        if form != Continue {
            no_admission(&subject, params["admission_id"].as_str().unwrap());
        }
    }
}

#[tokio::test]
async fn renew_waits_under_the_original_run_id_on_both_surfaces() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(wait(json!(1731))),
            Reply::Now(wait(json!(1731))),
        ],
    )
    .await;
    let first = started(&runner).await;
    let mut previous = None;
    for caller_bearing in [false, true] {
        let id = format!("fixture-renew-wait-{caller_bearing}");
        let mut params = under_pin(&id, "renew", &first);
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
        assert_ne!(previous.replace(issued.clone()), Some(issued));
        no_admission(&subject, &id);
    }
    let calls = calls(&owner);
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|call| call["params"]["request_id"] == RUN));
}

#[tokio::test]
async fn an_unpriced_lookup_wait_chooses_a_form_that_covers_the_extension() {
    use cortexkit_role_budget::{
        BUDGET_RUN_ESTIMATE_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY,
        BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
    };

    for accepts_omitted_extension in [false, true] {
        let (subject, _) = pricing_tests::setup_with_rates(false, [None; 2], &[]).await;
        let runner = opted_in(&subject).await;
        let mut capabilities = vec![
            BUDGET_RUN_ESTIMATE_CAPABILITY,
            BUDGET_STRICT_PLACEMENT_CAPABILITY,
            BUDGET_UNPRICED_CAPABILITY,
        ];
        if accepts_omitted_extension {
            capabilities.push(BUDGET_UNPRICED_EXTEND_CAPABILITY);
        }
        let a = Provider::script_tracking_bindings(
            &subject.harness(),
            unpriced_tests::owner_with(&capabilities),
            vec![
                Reply::Now(no_hold()),
                Reply::Now(wait(json!(1731))),
                Reply::Now(allow()),
                Reply::Now(wait(json!(1731))),
            ],
        )
        .await;
        let (_, params) = start(&runner, Continue).await;
        let lookup = choice(runner.call("route.account_for", &params).await, Some(1731));
        let extension = choice(runner.call("route.account_for", &params).await, Some(1731));
        assert_eq!(lookup, extension);
        let asked = calls(&a);
        assert_eq!(asked.len(), 4, "{asked:?}");
        assert_eq!(asked[3]["params"]["hold_id"], HOLD);
        assert_eq!(
            asked[3]["params"]["est_cost_nanos"].as_u64(),
            (!accepts_omitted_extension).then_some(1)
        );
    }
}
