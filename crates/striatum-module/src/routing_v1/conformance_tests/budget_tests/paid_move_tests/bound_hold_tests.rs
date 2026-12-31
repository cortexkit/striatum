use super::super::wait_answer_tests::assert_wait;
use super::recovered_hold_tests::{assert_issuer, owner, records, reopen, sees};
use super::*;

const H2: &str = "fixture-next-hold";

fn names_hold(id: &str, expires: u64) -> Value {
    json!({"decision":"allow", "hold_id":id, "hold_expires_at_ms":expires})
}

fn bound(subject: &KitSubject, run: &str, hold: Option<&str>, inherited: bool) {
    let rows = records(subject);
    let row = rows
        .iter()
        .find(|row| row.run == (principal(), run.into()))
        .unwrap_or_else(|| panic!("missing binding for {run}: {rows:?}"));
    assert_eq!(row.issuer, BUDGET_MODULE);
    assert_eq!(row.hold_id.as_deref(), hold);
    assert_eq!(row.inherited, inherited);
}

#[tokio::test]
async fn bound_hold_lookup_commits_replacement_before_extending_it() {
    let _held_replies = HeldReplyTimeout::extend();
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let _first_owner = owner(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
        let (_, params) = start(&runner, form).await;
        let (fresh, route) = reopen(&subject, false).await;
        let (send, receive) = tokio::sync::oneshot::channel();
        let h2 = names_hold(H2, crate::now_ms() + 60_000);
        let a = owner(
            &fresh,
            BUDGET_MODULE,
            vec![Reply::Now(h2.clone()), Reply::Wait(receive)],
        )
        .await;
        let (answer, ()) = tokio::join!(granted(&route, form, &params), async {
            sees(&a, 2).await;
            let asked = calls(&a);
            looks_for_hold(&asked[0]);
            assert_eq!(asked[1]["params"]["hold_id"], H2);
            bound(&fresh, RUN, Some(H2), false);
            fresh
                .harness()
                .store()
                .reload_account_state_for_test()
                .unwrap();
            crate::account_writer::execute(
                fresh.harness().store(),
                striatum_store::AccountCommandKind::Repair,
                |tx| {
                    // The row wins for spending, but neither hold can be excluded
                    // while the original grant remains open.
                    assert!(tx.hold_in_use(&principal(), BUDGET_MODULE, HOLD));
                    assert!(tx.hold_in_use(&principal(), BUDGET_MODULE, H2));
                    Ok(())
                },
            )
            .unwrap();
            send.send(h2).unwrap();
        });
        assert_eq!(calls(&a).len(), 2);
        if form != Continue {
            assert_eq!(answer["budget_hold"]["hold_id"], H2);
        }
    }
}

#[tokio::test]
async fn bound_hold_unanswered_lookup_does_not_send_the_stored_hold() {
    let (subject, runner) = setup(true, false).await;
    let _first_owner = owner(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    let (_, params) = start(&runner, Reassign).await;
    seed_binding(&subject, false);
    let (fresh, route) = reopen(&subject, true).await;
    let a = owner(&fresh, BUDGET_MODULE, vec![SILENT]).await;
    assert_wait(route.call("route.account_for", &params).await);
    let asked = calls(&a);
    assert_eq!(asked.len(), 1, "{asked:?}");
    looks_for_hold(&asked[0]);
    bound(&fresh, RUN, Some(HOLD), false);
    no_admission(&fresh, "fixture-moved");
}

fn seed_binding(subject: &KitSubject, inherited: bool) {
    crate::account_writer::execute(
        subject.harness().store(),
        striatum_store::AccountCommandKind::Repair,
        move |tx| {
            tx.insert_recovered_run_hold(&striatum_store::RecoveredRunHold {
                run: (principal(), RUN.into()),
                issuer: BUDGET_MODULE.into(),
                hold_id: Some(HOLD.into()),
                inherited,
            })
        },
    )
    .unwrap();
}

#[tokio::test]
async fn a_wait_from_before_a_binding_change_keeps_its_delay_and_the_new_binding() {
    let _held_replies = HeldReplyTimeout::extend();
    use super::super::first_wait_tests::{choice, opted_in, wait};

    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject).await;
    let (send, receive) = tokio::sync::oneshot::channel();
    let a = owner(
        &subject,
        BUDGET_MODULE,
        vec![Reply::Now(allow()), Reply::Wait(receive)],
    )
    .await;
    let first = started(&runner).await;
    seed_binding(&subject, false);
    let id = "fixture-stale-wait";
    let renewal = under_pin(id, "renew", &first);
    let (reply, ()) = tokio::join!(runner.call("route.account_for", &renewal), async {
        sees(&a, 2).await;
        crate::account_writer::execute(
            subject.harness().store(),
            striatum_store::AccountCommandKind::Repair,
            |tx| {
                let expected = tx.run_binding(&(principal(), RUN.into())).unwrap().row;
                assert!(tx.replace_recovered_run_hold(&expected, Some(H2.into()), false)?);
                Ok(())
            },
        )
        .unwrap();
        send.send(wait(json!(1731))).unwrap();
    });
    choice(reply, Some(1731));
    bound(&subject, RUN, Some(H2), false);
    no_admission(&subject, id);
    assert_eq!(calls(&a).len(), 2);
}

#[tokio::test]
async fn bound_hold_stale_renewal_cannot_refill_a_cleared_binding() {
    let _held_replies = HeldReplyTimeout::extend();
    use crate::account_selection::admission::after_roster_prepared;

    for inside_writer in [false, true] {
        let now = crate::now_ms();
        let _clock = crate::InjectedClock::set(now);
        let (subject, runner) = setup(true, false).await;
        let (send, receive) = tokio::sync::oneshot::channel();
        let a = owner(
            &subject,
            BUDGET_MODULE,
            vec![
                Reply::Now(names_hold(HOLD, now + 1000)),
                Reply::Wait(receive),
            ],
        )
        .await;
        let first = started(&runner).await;
        seed_binding(&subject, false);
        let _after = crate::InjectedClock::set(now + 1000);
        let harness = subject.harness();
        let clear = move || {
            crate::account_writer::execute(
                harness.store(),
                striatum_store::AccountCommandKind::Repair,
                |tx| {
                    let run = (principal(), RUN.into());
                    let expected = tx.run_binding(&run).unwrap().row;
                    assert!(tx.replace_recovered_run_hold(&expected, None, false)?);
                    Ok(())
                },
            )
            .unwrap();
        };
        let renewal = under_pin("fixture-stale-renewal", "renew", &first);
        let (reply, ()) = tokio::join!(runner.call("route.account_for", &renewal), async {
            sees(&a, 2).await;
            if inside_writer {
                // This executes after the paid reply passes Budget's check,
                // but before the new admission runs in the writer.
                after_roster_prepared("fixture-stale-renewal", clear);
            } else {
                clear();
            }
            send.send(names_hold(H2, now + 60_000)).unwrap();
        });
        assert_issuer(reply, false);
        bound(&subject, RUN, None, false);
        no_admission(&subject, "fixture-stale-renewal");
        let asked = calls(&a);
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert_eq!(asked[1]["params"]["request_id"], RUN);
        assert!(asked[1]["params"]["credential_id"].is_string());
    }
}

#[tokio::test]
async fn bound_hold_renewal_replacement_requires_expiry_or_an_own_hold_after_reopen() {
    for (known, inherited, expired, expect_grant) in [
        (true, false, false, false),
        (true, false, true, true),
        (true, true, true, true),
        (false, true, false, false),
        (false, false, false, true),
    ] {
        let now = crate::now_ms();
        let _clock = crate::InjectedClock::set(now);
        let (subject, runner) = setup(true, false).await;
        let first = if known {
            names_hold(HOLD, now + 1000)
        } else {
            no_hold()
        };
        let _first_owner = owner(&subject, BUDGET_MODULE, vec![Reply::Now(first)]).await;
        let first = started(&runner).await;
        seed_binding(&subject, inherited);
        let (subject, runner) = if known {
            (subject, runner)
        } else {
            reopen(&subject, false).await
        };
        let _after = expired.then(|| crate::InjectedClock::set(now + 1000));
        let a = owner(
            &subject,
            BUDGET_MODULE,
            vec![Reply::Now(names_hold(H2, now + 60_000))],
        )
        .await;
        let params = under_pin("fixture-renewal", "renew", &first);
        if expect_grant {
            let grant = granted(&runner, Reassign, &params).await;
            assert_eq!(grant["budget_hold"]["hold_id"], H2);
            bound(&subject, RUN, Some(H2), false);
        } else {
            assert_issuer(runner.call("route.account_for", &params).await, false);
            no_admission(&subject, "fixture-renewal");
            bound(&subject, RUN, Some(HOLD), inherited);
        }
        let asked = calls(&a);
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert_eq!(asked[0]["params"]["request_id"], RUN);
        assert!(asked[0]["params"]["credential_id"].is_string());
        assert!(asked[0]["params"].get("hold_id").is_none());
    }
}

#[tokio::test]
async fn bound_hold_renewal_replacement_rolls_back_with_a_failed_grant() {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = setup(true, false).await;
    let a = owner(
        &subject,
        BUDGET_MODULE,
        vec![
            Reply::Now(names_hold(HOLD, now + 1000)),
            Reply::Now(names_hold(H2, now + 60_000)),
        ],
    )
    .await;
    let first = started(&runner).await;
    seed_binding(&subject, false);
    let _after = crate::InjectedClock::set(now + 1000);
    subject
        .harness()
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_renewal BEFORE INSERT ON account_admission
         WHEN NEW.admission_id = 'fixture-rolled-back-renewal'
         BEGIN SELECT RAISE(FAIL, 'fixture failed renewal'); END;",
            )
        })
        .unwrap();
    let params = under_pin("fixture-rolled-back-renewal", "renew", &first);
    let (ty, failed) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{failed}");
    assert_eq!(failed["code"], "account_selection_unavailable", "{failed}");
    assert_eq!(calls(&a).len(), 2);
    no_admission(&subject, "fixture-rolled-back-renewal");
    bound(&subject, RUN, Some(HOLD), false);
}

#[tokio::test]
async fn bound_hold_renewal_does_not_replace_a_lapsed_hold_after_repricing() {
    use super::super::first_wait_tests::{choice, opted_in, wait};
    use super::super::pricing_tests::{set_rates, setup_with_rates};

    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, _) = setup_with_rates(
        false,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let subject = Arc::new(subject);
    let runner = opted_in(&subject).await;
    let a = Provider::script_tracking_bindings(
        &subject.harness(),
        super::super::wait_answer_tests::capable(),
        vec![
            Reply::Now(names_hold(HOLD, now + 1000)),
            Reply::Now(wait(json!(1731))),
            Reply::Now(names_hold(H2, now + 60_000)),
        ],
    )
    .await;
    let first = started(&runner).await;
    seed_binding(&subject, false);
    let _after = crate::InjectedClock::set(now + 1000);
    let id = "fixture-repriced-renewal";
    let mut params = under_pin(id, "renew", &first);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let repriced = subject.clone();
    super::super::choice_commit_tests::after_preparation(id, move || {
        set_rates(
            &repriced,
            [Some(9.0), Some(5.0)],
            &[("rate.input", 9.0), ("rate.output", 5.0)],
        );
    });
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        issued
    );
    assert_eq!(calls(&a).len(), 3);
    no_admission(&subject, id);
    bound(&subject, RUN, Some(HOLD), false);
}

#[tokio::test]
async fn bound_hold_failed_change_sends_no_paid_question_and_retries_lookup() {
    let (subject, runner) = setup(true, false).await;
    let _first_owner = owner(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    let (_, params) = start(&runner, Reassign).await;
    seed_binding(&subject, false);
    let (fresh, route) = reopen(&subject, false).await;
    let harness = fresh.harness();
    let sql = |sql| {
        harness
            .store()
            .with_writer_for_test(|conn| conn.execute_batch(sql))
            .unwrap()
    };
    sql(
        "CREATE TRIGGER reject_run_hold_change BEFORE UPDATE ON spending_recovered_run_hold
        BEGIN SELECT RAISE(FAIL, 'fixture failed hold change'); END;",
    );
    let next = names_hold(H2, crate::now_ms() + 60_000);
    let a = owner(
        &fresh,
        BUDGET_MODULE,
        vec![
            Reply::Now(next.clone()),
            Reply::Now(next.clone()),
            Reply::Now(next),
        ],
    )
    .await;
    let (ty, failed) = route.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{failed}");
    assert_eq!(failed["code"], "account_selection_unavailable", "{failed}");
    assert_ne!(
        failed["detail"]["cause"], "spending_owner_changed",
        "{failed}"
    );
    assert_eq!(calls(&a).len(), 1);
    no_admission(&fresh, "fixture-moved");
    bound(&fresh, RUN, Some(HOLD), false);
    sql("DROP TRIGGER reject_run_hold_change");
    granted(&route, Reassign, &params).await;
    let asked = calls(&a);
    assert_eq!(asked.len(), 3, "{asked:?}");
    looks_for_hold(&asked[0]);
    looks_for_hold(&asked[1]);
    assert_eq!(asked[2]["params"]["hold_id"], H2);
    bound(&fresh, RUN, Some(H2), false);
}

#[tokio::test]
async fn bound_hold_empty_lookup_blocks_silence_and_is_inherited_after_a_paid_allow() {
    let (subject, runner) = setup(true, false).await;
    let _first_owner = owner(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    let (_, params) = start(&runner, Reassign).await;
    let (fresh, _) = reopen(&subject, false).await;
    let route = strict_runner(&fresh).await;
    let a = owner(&fresh, BUDGET_MODULE, vec![Reply::Now(no_hold()), SILENT]).await;
    assert_issuer(route.call("route.account_for", &params).await, false);
    let asked = calls(&a);
    assert_eq!(asked.len(), 2, "{asked:?}");
    looks_for_hold(&asked[0]);
    assert_eq!(asked[1]["params"]["request_id"], RUN);
    assert!(asked[1]["params"].get("hold_id").is_none());
    no_admission(&fresh, "fixture-moved");
    bound(&fresh, RUN, None, false);

    let credentials = fresh.harness().credentials();
    let connection = credentials.lock().unwrap().connection_file_path.take();
    assert!(connection.is_some());
    assert_issuer(route.call("route.account_for", &params).await, false);
    assert_eq!(
        calls(&a).len(),
        2,
        "an offline attempt must not ask the owner"
    );
    credentials.lock().unwrap().connection_file_path = connection;

    let (fresh, _) = reopen(&fresh, false).await;
    let route = strict_runner(&fresh).await;
    let b = owner(&fresh, "fixture-other-issuer", vec![]).await;
    assert_issuer(route.call("route.account_for", &params).await, false);
    assert!(calls(&b).is_empty());
    let a = owner(
        &fresh,
        BUDGET_MODULE,
        vec![Reply::Now(no_hold()), Reply::Now(no_hold())],
    )
    .await;
    let answer = granted(&route, Reassign, &params).await;
    assert!(answer.get("budget_hold").is_none());
    assert_eq!(calls(&a).len(), 2);
    bound(&fresh, "fixture-moved", None, false);
}
