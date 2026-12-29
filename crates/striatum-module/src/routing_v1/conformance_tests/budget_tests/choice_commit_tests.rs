use super::first_wait_tests::{choice, opted_in, wait};
use super::pricing_tests::setup_with_rates;
use super::*;

pub(super) fn after_preparation(id: &str, action: impl FnOnce() + Send + 'static) {
    crate::account_selection::admission::after_roster_prepared(
        &format!("choice-commit-prepared:{id}"),
        action,
    );
}

struct Repeat {
    subject: Arc<KitSubject>,
    runner: Route,
    owner: Provider,
    params: Value,
    issued: Value,
}

impl Repeat {
    async fn new(id: &str, caller_bearing: bool, answer: Value) -> Self {
        let (subject, _) = setup_with_rates(
            true,
            [Some(2.0), Some(5.0)],
            &[("rate.input", 2.0), ("rate.output", 5.0)],
        )
        .await;
        Self::with_subject(subject, id, caller_bearing, answer).await
    }

    async fn with_subject(
        subject: KitSubject,
        id: &str,
        caller_bearing: bool,
        answer: Value,
    ) -> Self {
        let runner = opted_in(&subject).await;
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            wait_answer_tests::capable(),
            vec![Reply::Now(wait(json!(1731))), Reply::Now(answer)],
        )
        .await;
        let mut params = request(id);
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let issued = choice(runner.call("route.account_for", &params).await, Some(1731));
        params["choice"] = issued.clone();
        Self {
            subject: Arc::new(subject),
            runner,
            owner,
            params,
            issued,
        }
    }

    fn after_prepare(&self, action: impl FnOnce() + Send + 'static) {
        after_preparation(self.params["admission_id"].as_str().unwrap(), action);
    }

    async fn reply(&self) -> (FrameType, Value) {
        self.runner.call("route.account_for", &self.params).await
    }

    async fn vetoed(&self) {
        assert_eq!(choice(self.reply().await, Some(1000)), self.issued);
        no_admission(&self.subject, self.params["admission_id"].as_str().unwrap());
        assert_eq!(self.owner.calls.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn an_unchanged_paid_echo_commits_and_replays_its_hold_on_both_surfaces() {
    for (id, caller_bearing) in [
        ("fixture-plain-commit", false),
        ("fixture-caller-commit", true),
    ] {
        let repeat = Repeat::new(id, caller_bearing, allow()).await;
        let reply = repeat.reply().await;
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        assert_eq!(reply.1["result"]["budget_hold"]["hold_id"], HOLD);
        assert_eq!(repeat.reply().await, reply);
        let records = repeat
            .subject
            .harness()
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap();
        assert!(records.exclusions().is_empty());
        assert_eq!(repeat.owner.calls.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn the_unchanged_choice_commit_checks_publications_without_sql() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let id = "fixture-commit-sql";
    let repeat = Repeat::new(id, false, json!({"decision":"allow"})).await;
    let harness = repeat.subject.harness();
    let trace = harness
        .store()
        .trace_admission_group_reads_for_test()
        .unwrap();
    let before = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    for (stage, count) in [("checking", before.clone()), ("checked", after.clone())] {
        crate::account_selection::admission::after_roster_prepared(
            &format!("choice-commit-{stage}:{id}"),
            move || count.store(trace.statement_count(), Ordering::Relaxed),
        );
    }
    let (frame, answer) = repeat.reply().await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    let before = before.load(Ordering::Relaxed);
    let after = after.load(Ordering::Relaxed);
    assert_ne!(before, 0, "the writer and its trace must reach the veto");
    assert_eq!(
        after, before,
        "checking the unchanged quote ran a SQL statement"
    );
}

#[tokio::test]
async fn a_neutral_settings_publication_rechecks_once_without_asking_again() {
    let repeat = Repeat::new("fixture-neutral-commit", false, json!({"decision":"allow"})).await;
    let harness = repeat.subject.harness();
    repeat.after_prepare(move || {
        harness.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":4000});
        });
    });
    let prepared_again = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = prepared_again.clone();
    repeat.after_prepare(move || observed.store(true, std::sync::atomic::Ordering::Relaxed));
    let (frame, reply) = repeat.reply().await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert!(prepared_again.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(reply["result"]["limits"]["output_tokens"], 4000);
    assert_eq!(repeat.owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_second_settings_replacement_vetoes_even_after_a_neutral_replacement() {
    let repeat = Repeat::new("fixture-second-veto", true, json!({"decision":"allow"})).await;
    for included in [false, true] {
        let harness = repeat.subject.harness();
        repeat.after_prepare(move || {
            harness.replace_settings(|config| {
                if included {
                    config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] =
                        json!(true);
                } else {
                    config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":4000});
                }
            });
        });
    }
    repeat.vetoed().await;
}

#[tokio::test]
async fn a_credentials_publication_cannot_hide_a_changed_rate_behind_rounding() {
    let repeat = Repeat::new("fixture-rate-veto", false, json!({"decision":"allow"})).await;
    let subject = repeat.subject.clone();
    let fact = subject
        .harness()
        .store()
        .get_selection_catalog()
        .unwrap()
        .facts
        .iter()
        .find(|fact| {
            fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
        })
        .unwrap()
        .clone();
    repeat.after_prepare(move || {
        // The small rate change doesn't turn an unchanged reservation amount
        // into evidence that the unit price stayed the same.
        let rate = 2.0 - 0.000_000_01;
        super::pricing_tests::publish_plane_rates(
            &subject,
            fact,
            &[("rate.input", rate), ("rate.output", 5.0)],
        );
    });
    repeat.vetoed().await;
    let original = repeat.owner.calls.lock().unwrap()[0]["params"]["est_cost_nanos"].clone();
    let control = Provider::script_tracking_bindings(
        &repeat.subject.harness(),
        wait_answer_tests::capable(),
        vec![Reply::Now(wait(json!(1999)))],
    )
    .await;
    let _ = choice(
        repeat
            .runner
            .call("route.account_for", &request("fixture-rounding-control"))
            .await,
        Some(1999),
    );
    assert_eq!(
        control.calls.lock().unwrap()[0]["params"]["est_cost_nanos"],
        original
    );
}

#[tokio::test]
async fn the_writer_detects_catalog_changes_under_the_same_version() {
    let repeat = Repeat::new("fixture-catalog-veto", false, json!({"decision":"allow"})).await;
    let harness = repeat.subject.harness();
    let fact = harness
        .store()
        .get_selection_catalog()
        .unwrap()
        .facts
        .iter()
        .find(|fact| {
            fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
        })
        .unwrap()
        .clone();
    for note in ["fixture first publication", "fixture second publication"] {
        let harness = harness.clone();
        let mut fact = fact.clone();
        fact.notes = Some(note.to_owned());
        repeat.after_prepare(move || {
            harness
                .store()
                .upsert_fact(&fact, FactSource::Override)
                .unwrap()
        });
    }
    repeat.vetoed().await;
}

#[tokio::test]
async fn the_writer_checks_each_profile_publication_even_for_equal_quotes() {
    let repeat = Repeat::new("fixture-profile-veto", false, json!({"decision":"allow"})).await;
    for _ in 0..2 {
        repeat.after_prepare(|| {
            crate::task_profile_refresh::publish_snapshot_for_test(Default::default())
        });
    }
    repeat.vetoed().await;
}

#[tokio::test]
async fn losing_strict_placement_on_the_issuing_endpoint_vetoes_a_no_hold_allow() {
    let repeat = Repeat::new("fixture-transport-veto", false, json!({"decision":"allow"})).await;
    let transport = wait_answer_tests::tracked(&repeat.subject);
    let consumer = repeat.owner.consumer.clone();
    repeat.after_prepare(move || {
        transport.observe_catalog(
            &unpriced_tests::owner_with(&[
                cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY,
                cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY,
            ]),
            Some(true),
            &consumer,
        );
    });
    repeat.vetoed().await;
}

#[tokio::test]
async fn a_different_issuers_approval_in_the_writer_vetoes_the_echo() {
    let id = "fixture-other-issuer-veto";
    let repeat = Repeat::new(id, false, json!({"decision":"allow"})).await;
    let harness = repeat.subject.harness();
    repeat.after_prepare(move || {
        crate::account_writer::execute(
            harness.store(),
            striatum_store::AccountCommandKind::Repair,
            move |tx| {
                tx.save_approval_issuer(&striatum_store::ApprovalIssuer {
                    key: striatum_store::ApprovalIssuerKey {
                        issuer: "fixture-other-issuer".to_owned(),
                        principal: format!("reserved:{}", fixture::RUNNER_ONE),
                        admission_id: id.to_owned(),
                        card_id: "fixture-other-card".to_owned(),
                    },
                    spending_request_id: Some(id.to_owned()),
                    run_admission_id: None,
                    resolved: false,
                })
            },
        )
        .unwrap();
    });
    repeat.vetoed().await;
}

#[tokio::test]
async fn a_command_prepared_before_a_price_window_closes_cannot_commit_after_it() {
    let peak = time_window_tests::WEEKDAY_PEAK;
    let _clock = crate::InjectedClock::set(peak);
    let (subject, _) = setup_with_rates(
        true,
        [Some(2.0), Some(5.0)],
        &[("rate.input", 2.0), ("rate.output", 5.0)],
    )
    .await;
    let credentials = subject.harness().credentials();
    {
        let mut credentials = credentials.lock().unwrap();
        let plane = credentials.billing_catalog.clone().with_test_catalog(
            &time_window_tests::schedules_reply(fixture::SUBSCRIPTION_PROVIDER),
        );
        credentials.publish_billing_catalog(plane);
    }
    let repeat = Repeat::with_subject(
        subject,
        "fixture-window-veto",
        false,
        json!({"decision":"allow"}),
    )
    .await;
    repeat.after_prepare(move || {
        // The schedule's 01:00–04:00 UTC span ends two hours after the quote.
        crate::routing_clock::INJECTED_NOW_MS.set(Some(peak + 2 * 3_600_000));
    });
    repeat.vetoed().await;
}

#[tokio::test]
async fn a_busy_credentials_publisher_does_not_hold_up_the_writer() {
    let id = "fixture-busy-commit";
    let repeat = Repeat::new(id, false, json!({"decision":"allow"})).await;
    let harness = repeat.subject.harness();
    let neutral = harness.clone();
    repeat.after_prepare(move || {
        neutral.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":4000});
        });
    });
    let credentials = harness.credentials();
    let (worker, handle) = std::sync::mpsc::channel();
    repeat.after_prepare(move || {
        let (entered, checking) = std::sync::mpsc::channel();
        crate::account_selection::admission::after_roster_prepared(
            &format!("choice-commit-checking:{id}"),
            move || entered.send(()).unwrap(),
        );
        let (proceeded, progress) = std::sync::mpsc::channel();
        let next = std::thread::spawn(move || {
            checking.recv_timeout(Duration::from_secs(5)).unwrap();
            harness
                .store()
                .enqueue_account_command(
                    striatum_store::AccountCommandKind::Maintenance,
                    |_| Ok(()),
                )
                .unwrap()
                .wait()
                .unwrap();
            let _ = proceeded.send(());
        });
        let (ready, waiting) = std::sync::mpsc::channel();
        worker
            .send(std::thread::spawn(move || {
                let publishing = credentials.lock().unwrap();
                ready.send(()).unwrap();
                let did_proceed = progress.recv_timeout(Duration::from_secs(5)).is_ok();
                drop(publishing);
                next.join().unwrap();
                did_proceed
            }))
            .unwrap();
        waiting.recv_timeout(Duration::from_secs(2)).unwrap();
    });
    repeat.vetoed().await;
    assert!(
        handle.recv().unwrap().join().unwrap(),
        "writer did not finish while the publisher held its lock"
    );
}

#[tokio::test]
async fn an_existing_grant_wins_over_the_echo_commit_veto() {
    for conflicting in [false, true] {
        let repeat = Repeat::new(
            "fixture-replayed-commit",
            false,
            json!({"decision":"allow"}),
        )
        .await;
        let parallel = opted_in(&repeat.subject).await;
        let mut competing = repeat.params.clone();
        competing.as_object_mut().unwrap().remove("choice");
        if conflicting {
            competing["conversation_key"] = json!("fixture-other-conversation");
        }
        let result = Arc::new(Mutex::new(None));
        let saved = result.clone();
        let harness = repeat.subject.harness();
        repeat.after_prepare(move || {
            let granted = parallel.account_for_direct(&competing).unwrap();
            *saved.lock().unwrap() = Some(granted);
            harness.replace_settings(|config| {
                config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(true);
            });
        });
        let (frame, answer) = repeat.reply().await;
        if conflicting {
            assert_eq!(frame, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "admission_conflict", "{answer}");
        } else {
            assert_eq!(frame, FrameType::Response, "{answer}");
            assert_eq!(answer["result"], result.lock().unwrap().take().unwrap());
        }
        assert_eq!(repeat.owner.calls.lock().unwrap().len(), 2);
    }
}
