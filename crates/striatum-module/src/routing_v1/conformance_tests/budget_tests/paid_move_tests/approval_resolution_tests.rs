use super::super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;
use striatum_store::ApprovalIssuer;

const OTHER: &str = "fixture-replacement-owner";

pub(super) fn approvals(subject: &KitSubject) -> Vec<ApprovalIssuer> {
    subject
        .harness()
        .store()
        .account_read(|tx| {
            Ok(tx
                .load_spending_records()?
                .approvals()
                .values()
                .cloned()
                .collect())
        })
        .unwrap()
}

async fn replacement(subject: &KitSubject) -> Provider {
    let mut list = capable();
    list[0]["module_id"] = json!(OTHER);
    Provider::script_tracking_bindings(&subject.harness(), list, vec![]).await
}

async fn reopen(subject: &KitSubject, one: bool) -> (KitSubject, Route) {
    let copy =
        super::super::spend_kit_tests::copy_checkpoint(&subject.harness(), "approval-resolution");
    let harness = Harness::from_template("approval-resolution", &copy.join("store.db"));
    let (fresh, _) = setup_with_harness(harness, true, one).await;
    let h = fresh.harness();
    h.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(h.store()).unwrap();
    let route = opted_in(&fresh, true).await;
    (fresh, route)
}

#[tokio::test]
async fn cardless_allow_dispatched_before_card_keeps_binding_after_reopen() {
    let _held_replies = HeldReplyTimeout::extend();
    let _clock = crate::InjectedClock::set(EXPIRES - 1);
    let (subject, runner) = setup(true, true).await;
    let (allow_x, x) = tokio::sync::oneshot::channel();
    let owner = tracker(&subject, vec![Reply::Now(no_hold()), Reply::Wait(x)]).await;
    let first = started(&runner).await;
    let request_x = under_pin("fixture-renew-x", "renew", &first);
    let request_y = under_pin("fixture-renew-y", "renew", &first);
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &request_x), async {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let notified = owner.received.notified();
                if calls(&owner).len() == 2 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
        let opened = tracker(&subject, vec![Reply::Now(card())]).await;
        assert_eq!(
            refused(&runner, Reassign, &request_y).await["card_id"],
            "fixture-card"
        );
        assert_eq!(calls(&opened)[0]["params"]["request_id"], RUN);
        tracked(&subject).replace_catalog(&searching_owner(), &owner.consumer);
        allow_x.send(no_hold()).unwrap();
    });
    assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
    assert!(calls(&owner)[1..]
        .iter()
        .all(|call| call["params"]["request_id"] == RUN));
    let records = approvals(&subject);
    assert!(records
        .iter()
        .any(|row| row.key.admission_id == "fixture-renew-y" && !row.resolved));

    let (fresh, runner) = reopen(&subject, true).await;
    let owner_b = replacement(&fresh).await;
    assert_wait(
        runner
            .call(
                "route.account_for",
                &under_pin("fixture-renew-z", "renew", &first),
            )
            .await,
    );
    assert!(calls(&owner_b).is_empty());
}

#[tokio::test]
async fn paid_renewal_allow_resolves_card_instead_of_inheriting_it() {
    let (subject, runner) = setup(true, true).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(no_hold()),
        ],
    )
    .await;
    let first = started(&runner).await;
    let x = under_pin("fixture-card-renewal", "renew", &first);
    let y = under_pin("fixture-resolving-renewal", "renew", &first);
    refused(&runner, Reassign, &x).await;
    assert_eq!(approvals(&subject).len(), 1);
    granted(&runner, Reassign, &y).await;
    assert!(approvals(&subject).is_empty());
    assert!(calls(&owner)[1..]
        .iter()
        .all(|call| call["params"]["request_id"] == RUN));
}

#[tokio::test]
async fn a_resolved_card_reply_cannot_admit_the_next_reassignment() {
    for wait in [false, true] {
        let (subject, _) = three_keys().await;
        let mut no_hold = no_hold();
        if wait {
            no_hold["limits"] = json!("none");
        }
        // The second hold lookup resolves the known card. The next question
        // then gets a contradictory pending reply for that same card.
        let script = [no_hold.clone(), no_hold.clone(), card(), no_hold, card()]
            .map(Reply::Now)
            .into();
        let (runner, owner) = if wait {
            let owner =
                Provider::script_tracking_bindings(&subject.harness(), capable(), script).await;
            (opted_in(&subject, true).await, owner)
        } else {
            strict_pair(&subject, script).await
        };
        let (first, params) = start(&runner, Reassign).await;
        assert_eq!(
            refused(&runner, Reassign, &params).await["card_id"],
            "fixture-card"
        );
        assert_eq!(approvals(&subject).len(), 1);
        let carded = calls(&owner)[2]["params"]["credential_id"].clone();
        withdraw_credential(&subject, carded.as_str().unwrap());

        let id = "fixture-moved-again";
        let next = under_pin(id, "reassign", &first);
        let (ty, answer) = runner.call("route.account_for", &next).await;
        if wait {
            assert!(tracked(&subject).may_go_on_without_verdict());
            assert_wait((ty, answer));
        } else {
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
            assert_eq!(
                answer["detail"]["cause"], "spending_owner_changed",
                "{answer}"
            );
        }
        no_admission(&subject, id);
        assert!(approvals(&subject).is_empty(), "the card is still resolved");
        let asked = calls(&owner);
        assert_eq!(asked.len(), 5, "{asked:?}");
        looks_for_hold(&asked[1]);
        looks_for_hold(&asked[3]);
        checks_new_key(&asked[4], &first);
        assert_eq!(asked[4]["params"]["request_id"], RUN);
        assert_ne!(asked[4]["params"]["credential_id"], carded, "{asked:?}");
    }
}

#[tokio::test]
async fn paid_fork_allow_excluded_in_writer_does_not_resolve_or_allocate() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (allow_fork, paid) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Now(no_hold()), Reply::Now(card()), Reply::Wait(paid)],
    )
    .await;
    start_continuation(&runner, "fixture-fork-parent").await;
    let id = "fixture-excluded-fork";
    let mut child = request(id);
    child["fork_of"] = json!({"admission_id":"fixture-fork-parent"});
    child["hold_wait_max_s"] = json!(0);
    refused(&runner, Reassign, &child).await;
    let store = subject.harness().store().clone();
    let inventory = || {
        store.with_writer_for_test(|conn| conn.query_row(
        "SELECT (SELECT count(*) FROM account_decision), (SELECT count(*) FROM account_pin),
                (SELECT count(*) FROM account_affinity), (SELECT count(*) FROM probe_authorization)", [],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?)),
    )).unwrap()
    };
    let before = inventory();
    let (result, ()) = tokio::join!(runner.call("route.account_for", &child), async {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let notified = owner.received.notified();
                if calls(&owner).len() == 3 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
        let work = principal();
        let store = store.clone();
        crate::account_selection::admission::after_roster_prepared(id, move || {
            crate::account_writer::execute(
                &store,
                striatum_store::AccountCommandKind::Repair,
                move |tx| {
                    tx.exclude_release(&striatum_store::ReleaseExclusion {
                        issuer: BUDGET_MODULE.into(),
                        hold_id: HOLD.into(),
                        principal: work.clone(),
                        request_id: id.into(),
                        admission_id: id.into(),
                        written_at_ms: 1,
                        retain_until_ms: 1_800_001,
                    })?;
                    Ok(())
                },
            )
            .unwrap();
        });
        allow_fork.send(allow()).unwrap();
    });
    assert_wait(result);
    assert_eq!(calls(&owner).len(), 3);
    let rows = approvals(&subject);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].resolved);
    assert_eq!(inventory(), before);
    no_admission(&subject, id);
    assert!(crate::account_state::open_preflight_admission(
        &store,
        &principal(),
        id,
        crate::now_ms() as i64
    )
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn paid_continuation_price_veto_commits_only_the_replay_resolution() {
    let (subject, runner) = setup(true, false).await;
    set_input_rate(&subject, 2.0);
    let owner = tracker(
        &subject,
        vec![Reply::Now(allow()), Reply::Now(card()), Reply::Now(allow())],
    )
    .await;
    let (_, original) = start(&runner, Continue).await;
    let held = runner.call("route.account_for", &original).await;
    assert_eq!(held.1["result"]["detail"]["card_id"], "fixture-card");
    let next = again(Continue, &original, 1);
    let id = crate::routing_v1::budget::continuation_id(
        &principal(),
        next["selection_id"].as_str().unwrap(),
    );
    let store = subject.harness().store().clone();
    let before = store
        .with_writer_for_test(|conn| {
            conn.query_row("SELECT count(*) FROM account_decision", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .unwrap();
    set_input_rate(&subject, 3.0);
    let denied = runner.call("route.account_for", &next).await;
    login_changed(&denied);
    assert!(denied.1["message"].as_str().unwrap().contains("price"));
    let rows = approvals(&subject);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].resolved);
    assert_eq!(runner.call("route.account_for", &original).await, held);
    assert_eq!(calls(&owner)[1], calls(&owner)[2]);
    assert_eq!(
        store
            .with_writer_for_test(|conn| conn.query_row(
                "SELECT count(*) FROM account_decision",
                [],
                |row| row.get::<_, i64>(0)
            ))
            .unwrap(),
        before
    );
    no_admission(&subject, &id);
    assert!(crate::account_state::open_preflight_admission(
        &store,
        &principal(),
        &id,
        crate::now_ms() as i64
    )
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn lookup_resolution_retains_a_replay_but_does_not_restore_its_binding() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
        ],
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    let saved = runner.call("route.account_for", &params).await;
    assert_eq!(saved.1["result"]["detail"]["card_id"], "fixture-card");
    assert!(!approvals(&subject)[0].resolved);
    granted(&runner, Continue, &again(Continue, &params, 1)).await;
    let seen = calls(&owner);
    looks_for_hold(&seen[1]);
    looks_for_hold(&seen[2]);
    assert_eq!(seen.len(), 4);
    let rows = approvals(&subject);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].resolved);

    let (fresh, runner) = reopen(&subject, false).await;
    let mut modules = capable();
    modules[0]["module_id"] = json!(OTHER);
    let b =
        Provider::script_tracking_bindings(&fresh.harness(), modules, vec![Reply::Now(refuse())])
            .await;
    assert_eq!(runner.call("route.account_for", &params).await, saved);
    refused(&runner, Continue, &again(Continue, &params, 2)).await;
    assert_eq!(calls(&b).len(), 1);
}

#[tokio::test]
async fn failed_lookup_resolution_stops_extension_and_failed_refusal_resolution_keeps_refusal() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(no_hold()),
            Reply::Now(refuse()),
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
        ],
    )
    .await;
    let (_, params) = start(&runner, Continue).await;
    refused(&runner, Continue, &params).await;
    subject
        .harness()
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
        "CREATE TRIGGER reject_resolution BEFORE UPDATE OF resolved ON spending_approval_issuer
         WHEN NEW.resolved = 1 BEGIN SELECT RAISE(FAIL, 'fixture resolution failure'); END;",
    )
        })
        .unwrap();
    assert_wait(
        runner
            .call("route.account_for", &again(Continue, &params, 1))
            .await,
    );
    assert_eq!(
        calls(&owner).len(),
        3,
        "a failed resolution must not send a paid verdict"
    );
    assert!(!approvals(&subject)[0].resolved);
    assert!(refused(&runner, Continue, &again(Continue, &params, 2)).await["card_id"].is_null());
    assert!(!approvals(&subject)[0].resolved);
    subject
        .harness()
        .store()
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_resolution"))
        .unwrap();
    granted(&runner, Continue, &again(Continue, &params, 3)).await;
    assert!(approvals(&subject)[0].resolved);
}

#[tokio::test]
async fn named_resolution_does_not_remove_another_card_of_the_same_question() {
    let _clock = crate::InjectedClock::set(EXPIRES - 1);
    let (subject, runner) = setup(true, true).await;
    let owner = tracker(
        &subject,
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(
                json!({"decision":"pending", "limit":limit(), "card_id":"fixture-other-card"}),
            ),
            Reply::Now(no_hold()),
            Reply::Now(json!({"decision":"refuse", "limit":limit(), "card_id":"fixture-card"})),
        ],
    )
    .await;
    let first = started(&runner).await;
    let renew = |id| under_pin(id, "renew", &first);
    refused(&runner, Reassign, &renew("fixture-card-a")).await;
    refused(&runner, Reassign, &renew("fixture-card-b")).await;
    granted(&runner, Reassign, &renew("fixture-ambiguous-allow")).await;
    assert_eq!(
        approvals(&subject)
            .iter()
            .map(|row| row.key.card_id.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        ["fixture-card", "fixture-other-card"].into_iter().collect()
    );
    assert!(refused(&runner, Reassign, &renew("fixture-named-refusal")).await["card_id"].is_null());
    let remaining = approvals(&subject);
    assert!(!remaining.is_empty());
    assert!(remaining
        .iter()
        .all(|row| row.key.card_id == "fixture-other-card" && !row.resolved));
    assert!(calls(&owner)[1..]
        .iter()
        .all(|call| call["params"]["request_id"] == RUN));
}

#[tokio::test]
async fn late_pending_does_not_reopen_the_resolved_continuation_card() {
    let _held_replies = HeldReplyTimeout::extend();
    let _clock = crate::InjectedClock::set(EXPIRES - 1);
    let (subject, _) = setup(true, false).await;
    let (send_pending, pending) = tokio::sync::oneshot::channel();
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Wait(pending),
        ],
    )
    .await;
    let (run, params) = start(&runner, Continue).await;
    let saved = runner.call("route.account_for", &params).await;
    assert_eq!(saved.1["result"]["detail"]["card_id"], "fixture-card");
    let late = under_pin("fixture-late-renew", "renew", &run);
    let (reply, ()) = tokio::join!(runner.call("route.account_for", &late), async {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let notified = owner.received.notified();
                if calls(&owner).len() == 3 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
        let resolving = Provider::script_tracking_bindings(
            &subject.harness(),
            capable(),
            vec![Reply::Now(refuse())],
        )
        .await;
        assert!(
            refused(&runner, Continue, &again(Continue, &params, 2)).await["card_id"].is_null()
        );
        assert_eq!(calls(&resolving)[0]["params"]["request_id"], RUN);
        tracked(&subject).replace_catalog(&capable(), &owner.consumer);
        send_pending.send(card()).unwrap();
    });
    assert_wait(reply);
    assert_eq!(runner.call("route.account_for", &params).await, saved);
    let rows = approvals(&subject);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].resolved);
}

async fn upgrade_with_historical_card() -> (KitSubject, Route, Value, (FrameType, Value)) {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let _issuer = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
        ],
    )
    .await;
    let (_, original) = start(&runner, Continue).await;
    let saved = runner.call("route.account_for", &original).await;
    assert_eq!(saved.1["result"]["detail"]["card_id"], "fixture-card");
    granted(&runner, Continue, &again(Continue, &original, 1)).await;
    assert!(subject
        .harness()
        .store()
        .pending_continuation_cards()
        .unwrap()
        .is_empty());

    let checkpoint = super::super::spend_kit_tests::copy_checkpoint(
        &subject.harness(),
        "before-card-history-upgrade",
    );
    let old_dir = cortexkit_test_support::ScratchDir::new("card-history-v120");
    let path = old_dir.path().join("store.db");
    let descriptor = striatum_store::dev_descriptor("striatum", path.to_string_lossy());
    let old =
        striatum_store::SqliteRouteStateStore::open_at_version_for_test(&descriptor, 120).unwrap();
    old.with_writer_for_test(|conn| {
        conn.execute(
            "ATTACH DATABASE ?1 AS fixture",
            [checkpoint.join("store.db").to_string_lossy().as_ref()],
        )?;
        conn.execute_batch(
            "INSERT INTO account_selection_salt SELECT * FROM fixture.account_selection_salt;
            INSERT INTO model_route_decisions SELECT * FROM fixture.model_route_decisions;
            INSERT INTO account_decision SELECT * FROM fixture.account_decision;
            INSERT INTO account_pin SELECT * FROM fixture.account_pin;
            INSERT INTO account_affinity SELECT * FROM fixture.account_affinity;
            INSERT INTO account_admission SELECT * FROM fixture.account_admission;
            INSERT INTO account_continue SELECT * FROM fixture.account_continue ORDER BY rowid;
            DETACH fixture;",
        )
    })
    .unwrap();
    drop(old);

    let h = Harness::from_template("card-history-upgrade", &path);
    let (fresh, _) = setup_with_harness(h, true, false).await;
    let h = fresh.harness();
    h.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(h.store()).unwrap();
    let runner = opted_in(&fresh, true).await;
    (fresh, runner, original, saved)
}

#[tokio::test]
async fn upgrade_120_recovers_a_card_hidden_by_a_later_continuation_offer() {
    let (fresh, runner, original, saved) = upgrade_with_historical_card().await;
    let other = replacement(&fresh).await;
    assert_eq!(runner.call("route.account_for", &original).await, saved);
    assert_wait(
        runner
            .call("route.account_for", &again(Continue, &original, 2))
            .await,
    );
    assert!(calls(&other).is_empty());
    let rows = approvals(&fresh);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].resolved && rows[0].spending_request_id.is_none());

    let owner = Provider::script_tracking_bindings(
        &fresh.harness(),
        capable(),
        vec![
            Reply::Now(no_hold()),
            Reply::Now(no_hold()),
            Reply::Now(card()),
            Reply::Now(refuse()),
        ],
    )
    .await;
    granted(&runner, Continue, &again(Continue, &original, 2)).await;
    assert!(approvals(&fresh)[0].spending_request_id.is_none());
    refused(&runner, Continue, &again(Continue, &original, 3)).await;
    assert_eq!(
        approvals(&fresh)[0].spending_request_id.as_deref(),
        Some(RUN)
    );
    refused(&runner, Continue, &again(Continue, &original, 4)).await;
    assert!(approvals(&fresh)[0].resolved);
    assert_eq!(runner.call("route.account_for", &original).await, saved);
    assert_eq!(calls(&owner).len(), 4);
}

#[tokio::test]
async fn upgrade_120_echo_asks_the_issuer_despite_a_historical_card() {
    let mut verdict = allow();
    verdict["card_id"] = json!("fixture-card");
    let (fresh, runner, next, reply, _) = echo_with_historical_card(verdict).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(reply.1["result"]["kind"], "offer", "{}", reply.1);
    assert_eq!(runner.call("route.account_for", &next).await, reply);
    let (fresh, _) = reopen(&fresh, false).await;
    let restarted = upgrade_choice_reader(&fresh).await;
    assert_eq!(restarted.call("route.account_for", &next).await, reply);
}

async fn upgrade_choice_reader(subject: &KitSubject) -> Route {
    let mut capabilities = super::super::first_wait_tests::DECLARATIONS.to_vec();
    capabilities.push("causes/v1");
    bind_reader(&subject.harness(), fixture::RUNNER_ONE, &capabilities).await
}

#[tokio::test]
async fn upgrade_120_echo_accepts_a_refusal_naming_a_historical_card() {
    let mut verdict = refuse();
    verdict["card_id"] = json!("fixture-card");
    let (_, runner, next, reply, _) = echo_with_historical_card(verdict).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(reply.1["result"]["kind"], "hold", "{}", reply.1);
    assert_eq!(reply.1["result"]["routing_code"], "spend_limit_reached");
    assert_eq!(runner.call("route.account_for", &next).await, reply);
}

#[tokio::test]
async fn upgrade_120_echo_does_not_authorize_an_open_historical_card() {
    use super::super::first_wait_tests::choice;

    let (_, _, next, reply, asked) = echo_with_historical_card(card()).await;
    assert_eq!(choice(reply, Some(1000)), next["choice"]);
    assert_eq!(asked, 2, "the open card is not permission to extend a hold");
}

async fn echo_with_historical_card(
    verdict: Value,
) -> (KitSubject, Route, Value, (FrameType, Value), usize) {
    use super::super::first_wait_tests::{choice, wait};

    let (fresh, _, original, saved) = upgrade_with_historical_card().await;
    set_input_rate(&fresh, 2.0);
    let runner = upgrade_choice_reader(&fresh).await;
    let rows = approvals(&fresh);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].resolved && rows[0].spending_request_id.is_none());
    let owner = Provider::script_tracking_bindings(
        &fresh.harness(),
        capable(),
        vec![
            Reply::Now(wait(json!(1731))),
            Reply::Now(verdict),
            Reply::Now(allow()),
        ],
    )
    .await;
    let mut next = again(Continue, &original, 2);
    let issued = choice(runner.call("route.account_for", &next).await, Some(1731));
    next["choice"] = issued;
    let reply = runner.call("route.account_for", &next).await;
    let asked = calls(&owner);
    assert!(asked.len() > 1, "echo never reached its issuer: {reply:?}");
    let question = |mut call: Value| {
        // The allocation probe creates a new diagnostic ID for the same spending question.
        call["params"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        call
    };
    assert_eq!(question(asked[0].clone()), question(asked[1].clone()));
    assert_eq!(runner.call("route.account_for", &original).await, saved);
    (fresh, runner, next, reply, asked.len())
}
