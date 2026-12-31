use super::first_wait_tests::{choice, opted_in, wait};
use super::pricing_tests::{set_rates, setup_with_rates};
use super::*;

fn trace_choice_reads(store: &striatum_store::SqliteRouteStateStore) -> impl Fn() -> [usize; 4] {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let rows = store.trace_admission_group_reads_for_test().unwrap();
    let keys = Arc::new(AtomicUsize::new(0));
    let keys_read = keys.clone();
    let public = Arc::new(AtomicUsize::new(0));
    let public_read = public.clone();
    store
        .with_writer_mut_for_test(|conn| {
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                // The key lookup prepares a fresh statement, with one read of
                // the TEMP counter's writes column, on each invocation.
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "catalog_facts_writes",
                        column_name: "writes"
                    }
                ) {
                    keys_read.fetch_add(1, Ordering::Relaxed);
                }
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "routing_v1_admission",
                        column_name: "body_json"
                    }
                ) {
                    public_read.fetch_add(1, Ordering::Relaxed);
                }
                Authorization::Allow
            }))?;
            Ok(())
        })
        .unwrap();
    move || {
        let (_, keyed) = rows.take();
        let table_reads = |table| {
            keyed
                .iter()
                .filter(|text| striatum_store::group_reads::reads_tables(text, &[table]))
                .count()
        };
        [
            keys.swap(0, Ordering::Relaxed),
            table_reads("account_admission"),
            table_reads("account_continue"),
            public.swap(0, Ordering::Relaxed),
        ]
    }
}

fn price(subject: &KitSubject, input: f64) {
    set_rates(
        subject,
        [Some(input), Some(5.0)],
        &[("rate.input", input), ("rate.output", 5.0)],
    );
}

#[tokio::test]
async fn repricing_an_echo_sends_nothing_even_with_a_remembered_refusal() {
    for caller_bearing in [false, true] {
        let (subject, _) = setup_with_rates(
            true,
            [Some(2.0), Some(5.0)],
            &[("rate.input", 2.0), ("rate.output", 5.0)],
        )
        .await;
        let runner = opted_in(&subject).await;
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            wait_answer_tests::capable(),
            vec![
                Reply::Now(wait(json!(1731))),
                Reply::Now(json!({"decision":"refuse", "limit":limit()})),
                Reply::Refuse("unavailable"),
            ],
        )
        .await;
        let id = "fixture-repriced-echo";
        let mut params = request(id);
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
        params["choice"] = issued.clone();
        let (frame, refusal) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], "spend_limit_reached", "{refusal}");
        price(&subject, 9.0);
        assert_eq!(
            choice(runner.call("route.account_for", &params).await, Some(1000)),
            issued
        );
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
        price(&subject, 2.0);
        let (frame, silent) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Error, "{silent}");
        assert_eq!(silent, refusal);
        assert_eq!(owner.calls.lock().unwrap().len(), 3);
        no_admission(&subject, id);
    }
}

#[tokio::test]
async fn a_bound_amount_rejected_by_the_owner_is_not_retried_without_it() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let modules = unpriced_tests::owner_with(&[
        cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
    ]);
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        modules,
        vec![
            Reply::Now(wait(json!(1731))),
            Reply::RefuseWire(include_bytes!(
                "../../../../fixtures/budget-unpriced-v1/refusal-malformed.json"
            )),
        ],
    )
    .await;
    let id = "fixture-exact-form-echo";
    let mut params = request(id);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        issued
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 1);
    assert_eq!(
        calls[1]["params"]["est_cost_nanos"],
        calls[0]["params"]["est_cost_nanos"]
    );
    no_admission(&subject, id);
}

#[tokio::test]
async fn a_silent_echo_of_an_omitted_price_keeps_the_exact_form() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let modules = unpriced_tests::owner_with(&[
        cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
    ]);
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        modules,
        vec![
            Reply::RefuseWire(include_bytes!(
                "../../../../fixtures/budget-unpriced-v1/refusal-malformed.json"
            )),
            Reply::Now(wait(json!(1731))),
            Reply::Refuse("unavailable"),
            Reply::Now(wait(json!(1999))),
        ],
    )
    .await;
    let id = "fixture-omitted-choice";
    let mut params = request(id);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        issued
    );
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1999)),
        issued
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert!(calls[0]["params"]["est_cost_nanos"].as_u64().unwrap() > 1);
    assert!(calls[1..]
        .iter()
        .all(|call| call["params"].get("est_cost_nanos").is_none()));
    assert_eq!(
        calls[2], calls[3],
        "the unanswered form is repeated exactly"
    );
    no_admission(&subject, id);
}

#[tokio::test]
async fn a_price_change_before_commit_excludes_the_unused_hold_of_an_echo() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(wait(json!(1731))),
            Reply::Now(allow()),
            Reply::Now(json!({"released":true})),
        ],
    )
    .await;
    let id = "fixture-unused-choice-allow";
    let mut params = request(id);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let subject = Arc::new(subject);
    let repriced = subject.clone();
    super::choice_commit_tests::after_preparation(id, move || price(&repriced, 9.0));
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        issued
    );
    no_admission(&subject, id);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while owner.calls.lock().unwrap().len() < 3 {
            owner.received.notified().await;
        }
    })
    .await
    .unwrap();
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[2]["method"], "budget.release");
    assert_eq!(calls[2]["params"], json!({"hold_id":HOLD}));
    let records = subject
        .harness()
        .store()
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    assert_eq!(records.exclusions().len(), 1);
}

#[tokio::test]
async fn repricing_during_a_cold_echo_open_vetoes_the_verdict_frame() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
    )
    .await;
    let mut params = request("fixture-open-repriced-echo");
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let other = Provider::script_with_open_gate(
        &subject.harness(),
        modules,
        vec![Reply::Now(wait(json!(1999)))],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        let (_, _, resume) = opens.recv().await.unwrap();
        price(&subject, 9.0);
        resume.send(()).unwrap();
    });
    assert_eq!(choice(answer, Some(1000)), issued);
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert!(other.calls.lock().unwrap().is_empty());
    no_admission(&subject, "fixture-open-repriced-echo");
}

#[tokio::test]
async fn an_independent_extension_neither_uses_nor_withdraws_an_older_card() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject).await;
    let older_card =
        json!({"decision":"pending", "limit":limit(), "card_id":"fixture-other-extension-card"});
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(wait(json!(1731))),
            Reply::Now(older_card.clone()),
            Reply::Now(older_card),
            Reply::Now(wait(json!(1999))),
        ],
    )
    .await;
    let (_, mut new) = start_continuation(&runner, "fixture-choice-extension-run").await;
    let mut old = new.clone();
    old["selection_id"] = json!("fixture-older-extension");
    let issued = choice(runner.call("route.account_for", &new).await, Some(1731));
    new["choice"] = issued.clone();
    let recorded = runner.call("route.account_for", &old).await;
    assert_eq!(recorded.0, FrameType::Response, "{}", recorded.1);
    let harness = subject.harness();
    let records = || {
        harness
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap()
    };
    let before = records();
    assert_eq!(before.approvals().len(), 1);
    assert_eq!(
        choice(runner.call("route.account_for", &new).await, Some(1000)),
        issued
    );
    // The request that got the older card can still be saving it. Until that is
    // done, a repeat is told to come back and asks the owner nothing.
    let settled = loop {
        let answer = runner.call("route.account_for", &new).await;
        if answer.1["detail"]["retry_after_ms"] != 1000 {
            break answer;
        }
        assert_eq!(owner.calls.lock().unwrap().len(), 4);
        tokio::task::yield_now().await;
    };
    assert_eq!(choice(settled, Some(1999)), issued);
    assert_eq!(records().approvals(), before.approvals());
    assert_eq!(runner.call("route.account_for", &old).await, recorded);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5, "{calls:?}");
    assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
    assert_ne!(
        calls[2]["params"]["request_id"],
        calls[1]["params"]["request_id"]
    );
    for repeated in &calls[3..] {
        assert_eq!(
            repeated["params"]["request_id"],
            calls[1]["params"]["request_id"]
        );
        assert_eq!(repeated["params"]["hold_id"], HOLD);
    }
}

#[tokio::test]
async fn a_dispatch_probe_replays_a_concurrent_grant_or_refuses_its_conflict() {
    for (caller_bearing, conflicting) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        guarded_admission_replay(
            "fixture-racing-choice",
            caller_bearing,
            conflicting,
            |_, _| {},
        )
        .await;
    }
}

pub(in super::super) async fn guarded_admission_replay(
    id: &str,
    caller_bearing: bool,
    conflicting: bool,
    checkpoint: impl Fn(&striatum_store::SqliteRouteStateStore, &str),
) {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let parallel = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
    )
    .await;
    let mut params = request(id);
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    let mut new = params.clone();
    if conflicting {
        new["conversation_key"] = json!("fixture-conflicting-conversation");
    }
    params["choice"] = choice(runner.call("route.account_for", &params).await, Some(1731));
    let harness = subject.harness();
    checkpoint(harness.store(), "first verdict");
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let second = Provider::script_with_open_gate(
        &subject.harness(),
        modules,
        vec![],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let (echoed, committed) = tokio::join!(runner.call("route.account_for", &params), async {
        let (_, _, resume) = opens.recv().await.unwrap();
        // A request without an attached Budget can commit while the
        // echo is still waiting for its connection to open.
        let credentials = subject.harness().credentials();
        let connection = credentials.lock().unwrap().connection_file_path.take();
        let committed = parallel.call("route.account_for", &new).await;
        credentials.lock().unwrap().connection_file_path = connection;
        checkpoint(harness.store(), "concurrent grant");
        resume.send(()).unwrap();
        committed
    });
    checkpoint(harness.store(), "guarded replay");
    assert_eq!(committed.0, FrameType::Response, "{}", committed.1);
    if conflicting {
        assert_eq!(echoed.0, FrameType::Error, "{}", echoed.1);
        assert_eq!(echoed.1["code"], "admission_conflict", "{}", echoed.1);
    } else {
        assert_eq!(echoed, committed);
    }
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert!(second.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_neutral_catalog_publication_during_open_still_sends_the_echo() {
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
    )
    .await;
    let mut params = request("fixture-neutral-catalog-echo");
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let second = Provider::script_with_open_gate(
        &subject.harness(),
        modules,
        vec![Reply::Now(wait(json!(1999)))],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let harness = subject.harness();
    let old = harness.store().get_selection_catalog().unwrap();
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        let (_, _, resume) = opens.recv().await.unwrap();
        let mut unrelated = old.facts[0].clone();
        unrelated.model_id = "fixture-unrelated-model".into();
        harness
            .store()
            .upsert_fact(&unrelated, FactSource::Override)
            .unwrap();
        resume.send(()).unwrap();
    });
    assert_eq!(choice(answer, Some(1999)), issued);
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert_eq!(second.calls.lock().unwrap().len(), 1);
    assert_ne!(
        harness.store().get_selection_catalog().unwrap().generation,
        old.generation
    );
}

#[tokio::test]
async fn a_catalog_read_failure_after_open_does_not_send_the_echo() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
    )
    .await;
    let mut params = request("fixture-catalog-read-failure");
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let second = Provider::script_with_open_gate(
        &subject.harness(),
        modules,
        vec![],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let harness = subject.harness();
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        let (_, _, resume) = opens.recv().await.unwrap();
        // Force a cache miss whose catalog query cannot be prepared.
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "ALTER TABLE model_facts RENAME TO fixture_unreadable_facts;
             UPDATE temp.catalog_facts_writes SET writes = writes + 1;",
                )
            })
            .unwrap();
        resume.send(()).unwrap();
    });
    assert_eq!(choice(answer, Some(1000)), issued);
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert!(second.calls.lock().unwrap().is_empty());
    assert!(harness.store().get_selection_catalog().is_err());
}

#[tokio::test]
async fn an_echo_whose_open_used_the_verdict_deadline_sends_no_frame() {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let first = Provider::script_tracking_bindings(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
    )
    .await;
    let id = "fixture-cold-echo-deadline";
    let mut params = request(id);
    let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
    params["choice"] = issued.clone();
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let second = Provider::script_with_open_gate(
        &subject.harness(),
        modules,
        vec![],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let (answer, open) = tokio::join!(runner.call("route.account_for", &params), async {
        let (_, _, resume) = opens.recv().await.unwrap();
        Provider::advance_past_deadline().await;
        resume
    });
    let _ = open.send(());
    assert_eq!(choice(answer, Some(1000)), issued);
    assert_eq!(first.calls.lock().unwrap().len(), 1);
    assert!(second.calls.lock().unwrap().is_empty());
    no_admission(&subject, id);
}

#[tokio::test]
async fn choice_repeats_add_only_the_catalog_key_and_keyed_writer_replay_reads() {
    for (caller_bearing, continuation, normal, guarded) in [
        (false, false, [1, 1, 0, 0], [2, 1, 0, 1]),
        (true, false, [1, 1, 0, 0], [2, 2, 0, 0]),
        (false, true, [2, 0, 1, 0], [3, 0, 2, 0]),
    ] {
        let (subject, _) = setup(true, !continuation).await;
        let runner = opted_in(&subject).await;
        let mut script = vec![];
        if continuation {
            script.push(Reply::Now(allow()));
        }
        script.extend([Reply::Now(wait(json!(1731))), Reply::Now(wait(json!(1999)))]);
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            wait_answer_tests::capable(),
            script,
        )
        .await;
        let mut params = if continuation {
            start_continuation(&runner, "fixture-census-run").await.1
        } else {
            request("fixture-census-admit")
        };
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let harness = subject.harness();
        let store = harness.store();
        // Production loads the account snapshot before serving requests; count only request reads.
        crate::account_state::initialize(store).unwrap();
        let snapshot = store.get_selection_catalog().unwrap();
        let reads = trace_choice_reads(store);
        let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
        assert_eq!(reads(), normal, "ordinary verdict: {params}");
        params["choice"] = issued.clone();
        assert_eq!(
            choice(runner.call("route.account_for", &params).await, Some(1999)),
            issued
        );
        assert_eq!(reads(), guarded, "guarded echo: {params}");
        assert!(
            Arc::ptr_eq(&snapshot, &store.get_selection_catalog().unwrap()),
            "an unchanged key must reuse the catalog rows"
        );
        assert_eq!(
            owner.calls.lock().unwrap().len(),
            if continuation { 3 } else { 2 }
        );
    }
}
