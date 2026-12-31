use super::super::spend_kit_tests::reopen_checkpoint;
use super::super::wait_answer_tests::{assert_wait, capable, opted_in};
use super::*;
use striatum_store::RecoveredRunHold;

const OTHER: &str = "fixture-recovery-replacement";

pub(super) fn records(subject: &KitSubject) -> Vec<RecoveredRunHold> {
    subject
        .harness()
        .store()
        .account_read(|tx| {
            Ok(tx
                .load_spending_records()?
                .recovered()
                .values()
                .cloned()
                .collect())
        })
        .unwrap()
}

pub(super) async fn reopen(subject: &KitSubject, wait: bool) -> (KitSubject, Route) {
    let h = reopen_checkpoint(&subject.harness(), "recovered-run-hold");
    let (fresh, legacy) = setup_with_harness(h.clone(), true, false).await;
    h.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(h.store()).unwrap();
    let route = if wait {
        opted_in(&fresh, true).await
    } else {
        legacy
    };
    (fresh, route)
}

pub(super) async fn owner(subject: &KitSubject, module: &str, answers: Vec<Reply>) -> Provider {
    let mut list = capable();
    list[0]["module_id"] = json!(module);
    Provider::script_tracking_bindings(&subject.harness(), list, answers).await
}

pub(super) async fn sees(owner: &Provider, count: usize) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let wake = owner.received.notified();
            if calls(owner).len() >= count {
                break;
            }
            wake.await;
        }
    })
    .await
    .unwrap();
}

fn assert_recovered(subject: &KitSubject) {
    assert_eq!(
        records(subject),
        [RecoveredRunHold {
            run: (principal(), RUN.into()),
            issuer: BUDGET_MODULE.into(),
            hold_id: Some(HOLD.into()),
            inherited: false,
        }]
    );
}

fn reject_inserts(subject: &KitSubject, reject: bool) {
    let sql = if reject {
        "CREATE TRIGGER reject_run_hold BEFORE INSERT ON spending_recovered_run_hold
         BEGIN SELECT RAISE(FAIL, 'fixture recovered hold save failure'); END;"
    } else {
        "DROP TRIGGER reject_run_hold"
    };
    subject
        .harness()
        .store()
        .with_writer_for_test(|conn| conn.execute_batch(sql))
        .unwrap();
}

pub(super) fn assert_issuer((ty, body): (FrameType, Value), wait: bool) {
    if wait {
        assert_wait((ty, body));
    } else {
        assert_eq!(ty, FrameType::Error, "{body}");
        assert_eq!(body["code"], "account_selection_unavailable", "{body}");
        assert_eq!(body["detail"]["cause"], "spending_owner_changed", "{body}");
    }
}

#[tokio::test]
async fn recovery_commits_before_the_extension_and_pins_the_issuer_across_two_reopens() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in FORMS {
        for wait in [false, true] {
            let (subject, legacy) = setup(true, false).await;
            let runner = if wait {
                opted_in(&subject, true).await
            } else {
                legacy
            };
            let (found, lookup) = tokio::sync::oneshot::channel();
            let (deny, extension) = tokio::sync::oneshot::channel();
            let a = owner(
                &subject,
                BUDGET_MODULE,
                vec![
                    Reply::Now(no_hold()),
                    Reply::Wait(lookup),
                    Reply::Wait(extension),
                ],
            )
            .await;
            let (first, params) = start(&runner, form).await;
            assert!(first.get("budget_hold").is_none());
            tokio::join!(refused(&runner, form, &params), async {
                sees(&a, 2).await;
                looks_for_hold(&calls(&a)[1]);
                assert!(
                    records(&subject).is_empty(),
                    "the lookup must not write before sending"
                );
                found.send(allow()).unwrap();
                sees(&a, 3).await;
                assert_recovered(&subject);
                assert_eq!(calls(&a)[2]["params"]["hold_id"], HOLD);
                deny.send(refuse()).unwrap();
            });
            // A second insert, even an idempotent INSERT with ON CONFLICT,
            // would trip the trigger on either reopened copy.
            reject_inserts(&subject, true);
            let (fresh, route) = reopen(&subject, wait).await;
            let b = owner(&fresh, OTHER, vec![]).await;
            let params = again(form, &params, 1);
            assert_issuer(route.call("route.account_for", &params).await, wait);
            assert!(calls(&b).is_empty());
            assert_recovered(&fresh);

            let (fresh, route) = reopen(&fresh, wait).await;
            let a = owner(
                &fresh,
                BUDGET_MODULE,
                vec![Reply::Now(allow()), Reply::Now(allow())],
            )
            .await;
            let params = again(form, &params, 2);
            granted(&route, form, &params).await;
            let asked = calls(&a);
            assert_eq!(asked.len(), 2, "{asked:?}");
            looks_for_hold(&asked[0]);
            assert_eq!(asked[1]["params"]["hold_id"], HOLD);
            assert_recovered(&fresh);
        }
    }
}

#[tokio::test]
async fn failed_first_recovery_save_blocks_in_process_but_not_after_a_crash() {
    for crash in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let a = owner(
            &subject,
            BUDGET_MODULE,
            vec![Reply::Now(no_hold()), Reply::Now(allow())],
        )
        .await;
        let (_, params) = start(&runner, Reassign).await;
        reject_inserts(&subject, true);
        assert_wait(runner.call("route.account_for", &params).await);
        assert_eq!(calls(&a).len(), 2, "failed save sends no extension");
        assert!(records(&subject).is_empty());
        let saved = subject
            .harness()
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        assert!(saved.exclusions().is_empty());
        assert_eq!(releases(&a), 0);
        no_admission(&subject, "fixture-moved");

        if crash {
            let (fresh, route) = reopen(&subject, true).await;
            reject_inserts(&fresh, false);
            let b = owner(
                &fresh,
                OTHER,
                vec![Reply::Now(no_hold()), Reply::Now(no_hold())],
            )
            .await;
            granted(&route, Reassign, &params).await;
            assert_eq!(calls(&b).len(), 2);
            looks_for_hold(&calls(&b)[0]);
            assert!(calls(&b)[1]["params"].get("hold_id").is_none());
            assert!(records(&fresh).is_empty());
        } else {
            let b = owner(&subject, OTHER, vec![]).await;
            assert_wait(runner.call("route.account_for", &params).await);
            assert!(calls(&b).is_empty());
            reject_inserts(&subject, false);
            let a = owner(
                &subject,
                BUDGET_MODULE,
                vec![Reply::Now(allow()), Reply::Now(allow())],
            )
            .await;
            granted(&runner, Reassign, &params).await;
            assert_recovered(&subject);
            assert_eq!(calls(&a).last().unwrap()["params"]["hold_id"], HOLD);
        }
    }
}

#[tokio::test]
async fn a_paid_allow_leaves_its_hold_with_the_run_when_the_grant_write_fails() {
    for renew in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let mut replies = vec![Reply::Now(no_hold())];
        if !renew {
            replies.push(Reply::Now(no_hold()));
        }
        replies.push(Reply::Now(allow()));
        let a = owner(&subject, BUDGET_MODULE, replies).await;
        let params = if renew {
            under_pin("fixture-moved", "renew", &started(&runner).await)
        } else {
            start(&runner, Reassign).await.1
        };
        subject
            .harness()
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_move BEFORE INSERT ON account_admission
             WHEN NEW.admission_id = 'fixture-moved'
             BEGIN SELECT RAISE(FAIL, 'fixture grant write failure'); END;",
                )
            })
            .unwrap();
        let (ty, body) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{body}");
        assert_recovered(&subject);
        no_admission(&subject, "fixture-moved");
        let asked = calls(&a);
        assert_eq!(asked.len(), if renew { 2 } else { 3 }, "{asked:?}");
        if !renew {
            looks_for_hold(&asked[1]);
        }
        assert_eq!(asked.last().unwrap()["params"]["request_id"], RUN);
        assert!(asked.last().unwrap()["params"]["credential_id"].is_string());

        let (fresh, route) = reopen(&subject, true).await;
        let b = owner(&fresh, OTHER, vec![]).await;
        assert_wait(route.call("route.account_for", &params).await);
        assert!(calls(&b).is_empty());
    }
}

#[tokio::test]
async fn a_lower_price_at_grant_still_covers_a_run_hold_extension() {
    let (subject, _) = setup(true, false).await;
    let subject = Arc::new(subject);
    set_input_rate(&subject, 3.0);
    let repriced = subject.clone();
    let (runner, owner) = strict_pair(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(allow()),
            Reply::Apply(Box::new(move |_| {
                set_input_rate(&repriced, 2.0);
                Reply::Now(allow())
            })),
        ],
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    granted(&runner, Continue, &params).await;
    let asked = calls(&owner);
    assert_eq!(asked.len(), 3, "{asked:?}");
    looks_for_hold(&asked[1]);
    assert_eq!(asked[2]["params"]["hold_id"], HOLD);
    assert_eq!(asked[2]["params"]["est_cost_nanos"], 3_072_000);
}

#[tokio::test]
async fn a_vetoed_paid_offer_can_extend_its_recovered_hold_at_the_new_price() {
    let (subject, _) = setup(true, false).await;
    let subject = Arc::new(subject);
    set_input_rate(&subject, 2.0);
    let repriced = subject.clone();
    let (runner, owner) = strict_pair(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
            Reply::Apply(Box::new(move |_| {
                set_input_rate(&repriced, 3.0);
                Reply::Now(allow())
            })),
            Reply::Now(allow()),
            Reply::Now(allow()),
        ],
    )
    .await;
    let (first, params) = start(&runner, Continue).await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .unwrap()
            .contains("price changed"),
        "{answer}"
    );
    assert_eq!(records(&subject)[0].hold_id.as_deref(), Some(HOLD));
    assert_eq!(releases(&owner), 0);

    let (ty, answer) = runner.call("route.account_for", &params).await;
    let asked = calls(&owner);
    assert_eq!(asked.len(), 5, "{asked:?}");
    looks_for_hold(&asked[1]);
    checks_new_key(&asked[2], &first);
    // The record of the hold has no expiry, so routing looks it up again.
    looks_for_hold(&asked[3]);
    assert_eq!(asked[4]["params"]["hold_id"], HOLD);
    assert!(
        asked[4]["params"]["est_cost_nanos"].as_u64().unwrap()
            > asked[2]["params"]["est_cost_nanos"].as_u64().unwrap()
    );
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
}

/// Admission ids belong to one runner, but the Spending Tracker matches the bare
/// id. So another runner's question can be answered with the hold of a live run.
#[tokio::test]
async fn a_vetoed_grant_of_another_runner_leaves_the_runs_hold_usable_at_a_new_price() {
    for forgotten in [false, true] {
        let (subject, _) = setup(true, false).await;
        let subject = Arc::new(subject);
        set_input_rate(&subject, 2.0);
        let repriced = subject.clone();
        let (runner, owner) = strict_pair(
            &subject,
            vec![
                Reply::Now(allow()),
                Reply::Apply(Box::new(move |_| {
                    set_input_rate(&repriced, 3.0);
                    Reply::Now(allow())
                })),
                Reply::Now(allow()),
                Reply::Now(allow()),
            ],
        )
        .await;
        let (_, params) = start(&runner, Continue).await;

        let other = subject
            .harness()
            .bind(reserved(fixture::RUNNER_TWO), None)
            .await;
        if forgotten {
            // Only the stored grant shows that the hold is in use.
            let shared = subject.harness().credentials();
            shared
                .lock()
                .unwrap()
                .spending_tracker
                .forget_holds_for_test();
        }
        let (ty, answer) = other.call("route.account_for", &request(RUN)).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert!(
            answer["message"]
                .as_str()
                .unwrap()
                .contains("price changed"),
            "{answer}"
        );

        granted(&runner, Continue, &params).await;
        let asked = calls(&owner);
        // A run whose hold was forgotten looks for it before it extends it.
        assert_eq!(asked.len(), if forgotten { 4 } else { 3 }, "{asked:?}");
        let extension = &asked.last().unwrap()["params"];
        assert_eq!(extension["hold_id"], HOLD);
        assert!(
            extension["est_cost_nanos"].as_u64().unwrap()
                > asked[1]["params"]["est_cost_nanos"].as_u64().unwrap()
        );
    }
}

#[tokio::test]
async fn changed_proposal_does_not_lose_the_hold_named_by_a_paid_allow() {
    let _held_replies = HeldReplyTimeout::extend();
    for renew in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let (allow_paid, paid) = tokio::sync::oneshot::channel();
        let mut replies = vec![Reply::Now(no_hold())];
        if !renew {
            replies.push(Reply::Now(no_hold()));
        }
        replies.push(Reply::Wait(paid));
        let a = owner(&subject, BUDGET_MODULE, replies).await;
        let params = if renew {
            under_pin("fixture-moved", "renew", &started(&runner).await)
        } else {
            start(&runner, Reassign).await.1
        };
        let count = if renew { 2 } else { 3 };
        let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
            sees(&a, count).await;
            let asked = calls(&a);
            let login = asked[count - 1]["params"]["credential_id"]
                .as_str()
                .unwrap();
            withdraw_credential(&subject, login);
            allow_paid.send(allow()).unwrap();
        });
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(calls(&a).len(), count);
        assert!(subject
            .harness()
            .store()
            .account_read(|tx| tx.admission(&principal(), "fixture-moved"))
            .unwrap()
            .is_none());
        assert_recovered(&subject);
    }
}

#[tokio::test]
async fn an_open_renewal_binds_its_predecessor_and_its_end_keeps_the_hold_for_that_run() {
    for used in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = opted_in(&subject, true).await;
        let a = owner(
            &subject,
            BUDGET_MODULE,
            vec![Reply::Now(no_hold()), Reply::Now(allow())],
        )
        .await;
        let (first, continuation) = start(&runner, Continue).await;
        let renew = under_pin("fixture-renewed", "renew", &first);
        let grant = granted(&runner, Reassign, &renew).await;
        assert_eq!(grant["budget_hold"]["hold_id"], HOLD);
        assert!(
            records(&subject).is_empty(),
            "the grant already records the hold"
        );
        assert_eq!(calls(&a)[1]["params"]["request_id"], RUN);

        let (fresh, route) = reopen(&subject, true).await;
        let b = owner(&fresh, OTHER, vec![]).await;
        assert_wait(route.call("route.account_for", &continuation).await);
        assert!(calls(&b).is_empty());
        assert!(records(&fresh).is_empty());

        let a = owner(&fresh, BUDGET_MODULE, vec![]).await;
        if used {
            let (ty, body) = route.call("route.account_observe", &json!({"kind":"admission_started",
                "event_id":"fixture-renewal-started", "admission_id":"fixture-renewed", "run_id":"fixture-successor-run"})).await;
            assert_eq!(ty, FrameType::Response, "{body}");
            finish(&route, "fixture-renewed", "fixture-renewal-finished").await;
        } else {
            let (ty, body) = route
                .call(
                    "route.account_release",
                    &json!({"admission_id":"fixture-renewed"}),
                )
                .await;
            assert_eq!(ty, FrameType::Response, "{body}");
            assert_eq!(body["result"]["release"]["released"], true, "{body}");
        }
        assert!(calls(&a).is_empty());
        let retained = records(&fresh);
        assert_eq!(retained.len(), 1, "{retained:?}");
        assert_eq!(retained[0].run, (principal(), RUN.into()));
        assert_eq!(retained[0].issuer, BUDGET_MODULE);
        assert_eq!(retained[0].hold_id.as_deref(), Some(HOLD));

        let (fresh, route) = reopen(&fresh, true).await;
        let b = owner(&fresh, OTHER, vec![]).await;
        assert_wait(route.call("route.account_for", &continuation).await);
        assert!(calls(&b).is_empty());
        let a = owner(&fresh, BUDGET_MODULE, vec![]).await;
        finish(&route, RUN, "fixture-original-finished").await;
        assert!(
            calls(&a).is_empty(),
            "no release for a hold known only from a restored row"
        );
        assert_eq!(records(&fresh), retained);
    }
}

#[tokio::test]
async fn ending_an_unused_admission_does_not_release_a_hold_known_only_from_a_restored_row() {
    let (subject, runner) = setup(true, false).await;
    let a = owner(&subject, BUDGET_MODULE, vec![Reply::Now(no_hold())]).await;
    let answer = granted(&runner, Reassign, &request(RUN)).await;
    assert!(answer.get("budget_hold").is_none());
    assert_eq!(calls(&a).len(), 1);
    crate::account_writer::execute(
        &subject.harness().store(),
        striatum_store::AccountCommandKind::Repair,
        |tx| {
            tx.insert_recovered_run_hold(&RecoveredRunHold {
                run: (principal(), RUN.into()),
                issuer: BUDGET_MODULE.into(),
                hold_id: Some(HOLD.into()),
                inherited: true,
            })
        },
    )
    .unwrap();
    let (fresh, route) = reopen(&subject, true).await;
    let a = owner(&fresh, BUDGET_MODULE, vec![]).await;
    let (ty, answer) = route
        .call("route.account_release", &json!({"admission_id": RUN}))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["release"]["released"], true, "{answer}");
    assert!(calls(&a).is_empty());
    assert_eq!(records(&fresh), records(&subject));
}

#[tokio::test]
async fn an_unused_renewal_does_not_pass_its_own_hold_to_another_providers_run() {
    const OTHER: &str = "fixture-other-provider";
    let (subject, runner) = setup(true, true).await;
    let mut catalog = fixture::continue_catalog();
    let metered = catalog
        .models
        .iter_mut()
        .find(|model| model.route_key() == fixture::HOLD_FIRST)
        .unwrap();
    metered.priced_per_token = true;
    let mut other = metered.clone();
    other.provider = OTHER.into();
    catalog.runners[0].route_keys.push(other.route_key());
    catalog.models.push(other);
    catalog.accounts.truncate(1);
    catalog.accounts[0].method = "apikey".into();
    let mut other = catalog.accounts[0].clone();
    other.account_id = "fixture-other-account".into();
    other.credential_id = "fixture-other-credential".into();
    other.provider = OTHER.into();
    other.serves = vec![OTHER.into()];
    catalog.accounts.push(other);
    subject.configure_catalog(&catalog).await.unwrap();
    let owner = tracker(
        &subject,
        [no_hold(), no_hold(), allow(), has_released()]
            .map(Reply::Now)
            .into(),
    )
    .await;
    let active = started(&runner).await;
    assert!(active.get("budget_hold").is_none(), "{active}");
    let id = "fixture-other-pin";
    let mut params = request(id);
    params["provider"] = json!(OTHER);
    params["conversation_key"] = json!(RUN);
    let pin = granted(&runner, Reassign, &params).await;
    assert_eq!(pin["account"]["credential_id"], "fixture-other-credential");
    finish(&runner, id, "fixture-other-pin-finished").await;

    let renewal = "fixture-own-hold-renewal";
    let mut params = under_pin(renewal, "renew", &pin);
    params["provider"] = json!(OTHER);
    let answer = granted(&runner, Reassign, &params).await;
    assert_eq!(answer["budget_hold"]["hold_id"], HOLD);
    let asked = calls(&owner);
    assert_eq!(asked.len(), 3, "{asked:?}");
    assert_eq!(asked[2]["params"]["request_id"], renewal);
    finish(&runner, renewal, "fixture-other-renewal-unused").await;
    assert_eq!(releases(&owner), 1);
    assert!(records(&subject).is_empty());
}
