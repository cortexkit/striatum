use super::{
    final_question_tests::{computer_pair, reopen, set_key_roster},
    *,
};

#[path = "provisional_lifecycle_tests.rs"]
mod provisional_lifecycle_tests;

const SOURCE: &str = "fixture-source";
const ALTERNATE: &str = "fixture-alternate";
const C: &str = "credential-3";

fn alternate_allow() -> Value {
    json!({"decision":"allow", "hold_id":"fixture-alternate-hold", "hold_expires_at_ms":EXPIRES})
}

fn answer((ty, reply): (FrameType, Value)) -> Value {
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

fn set_linked_rates(subject: &KitSubject) {
    pricing_tests::set_rates(
        subject,
        [Some(2.0); 2],
        &[("rate.input", 2.0), ("rate.output", 2.0)],
    );
}

pub(super) async fn source_request(subject: &KitSubject) -> Value {
    set_linked_rates(subject);
    let harness = subject.harness();
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["pay_per_token"] = json!(true);
    });
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let selected = answer(
        consumer
            .call(
                "route.select",
                &json!({
                    "consumer": fixture::SUMMARY, "pin": fixture::HOLD_FIRST,
                    "requirements": {"iq": 50}, "task_ref": "fixture-linked-key",
                }),
            )
            .await,
    );
    assert!(selected["decision_id"].is_string(), "{selected}");
    let mut params = request(SOURCE);
    params["decision_id"] = selected["decision_id"].clone();
    params
}

fn linked(source: &Value, id: &str, limited: Value) -> Value {
    let mut params = source.clone();
    params["admission_id"] = json!(id);
    params["other_key"] = json!({"admission_id": SOURCE, "limited_keys": limited});
    params
}

async fn admit_source(runner: &Route, source: &Value, caller_bearing: bool) -> Value {
    let params = on_account_surface(source.clone(), caller_bearing);
    answer(runner.call("route.account_for", &params).await)
}

async fn start(runner: &Route, id: &str) {
    let (ty, reply) = runner
        .call(
            "route.account_observe",
            &json!({
                "kind": "admission_started", "event_id": format!("fixture-start-{id}"),
                "admission_id": id, "run_id": "fixture-linked-run",
            }),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
}

fn current(harness: &Harness) -> (String, String, Option<String>) {
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            let row = tx.admission(&principal, SOURCE)?.unwrap();
            let affinity = tx
                .affinity(&principal, &row.conversation_hash, &row.provider)?
                .unwrap();
            let login = tx.parent_used_account(
                &principal,
                &row.conversation_hash,
                &row.provider,
                tx.now_ms(),
            )?;
            Ok((affinity.pin_id, affinity.credential_id, login))
        },
    )
    .unwrap()
}

fn assert_latest(harness: &Harness, expected: &str) {
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let row = harness
        .store()
        .account_read(|tx| tx.admission(&principal, SOURCE))
        .unwrap()
        .unwrap();
    let stored = harness
        .store()
        .account_read(|tx| {
            tx.latest_admission_for_conversation(
                &principal,
                &row.conversation_hash,
                &row.provider,
                None,
            )
        })
        .unwrap()
        .unwrap();
    let indexed = crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            Ok(tx.latest_indexed_admission(&principal, &row.conversation_hash, &row.provider))
        },
    )
    .unwrap();
    assert_eq!(stored.admission_id, expected);
    assert_eq!(indexed.as_deref(), Some(expected));
}

async fn source_for_search(subject: &KitSubject, with_decision: bool) -> Value {
    if with_decision {
        source_request(subject).await
    } else {
        set_linked_rates(subject);
        request(SOURCE)
    }
}

async fn search_during_run(
    caller_bearing: bool,
    with_decision: bool,
    verdicts: Vec<Value>,
    expected_keys: &[&str],
) -> (FrameType, Value) {
    let (subject, runner) = computer_pair().await;
    set_key_roster(&subject, true).await;
    let harness = subject.harness();
    let source = source_for_search(&subject, with_decision).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        std::iter::once(allow()).chain(verdicts).map(Some).collect(),
    )
    .await;
    let grant = admit_source(&runner, &source, caller_bearing).await;
    assert_eq!(grant["account"]["credential_id"], A, "{grant}");
    start(&runner, SOURCE).await;
    let params = linked(&source, ALTERNATE, json!([A]));
    let reply = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        1 + expected_keys.len(),
        "caller_bearing={caller_bearing}, with_decision={with_decision}: {reply:?}; {calls:?}"
    );
    for (call, key) in calls[1..].iter().zip(expected_keys) {
        assert_eq!(call["method"], "budget.verdict");
        verify_question(&call["params"], ALTERNATE, key);
    }
    reply
}

#[tokio::test]
async fn linked_search_skips_an_own_limit_and_grants_the_next_key_without_a_card() {
    for caller_bearing in [false, true] {
        for with_decision in [true, false] {
            let grant = answer(
                search_during_run(
                    caller_bearing,
                    with_decision,
                    vec![own_limit(B), alternate_allow()],
                    &[B, C],
                )
                .await,
            );
            assert_eq!(grant["account"]["credential_id"], C, "{grant}");
        }
    }
}

#[tokio::test]
async fn linked_search_reports_exhaustion_when_both_alternates_hit_their_own_limits() {
    for caller_bearing in [false, true] {
        for with_decision in [true, false] {
            let (ty, refused) = search_during_run(
                caller_bearing,
                with_decision,
                vec![own_limit(B), own_limit(C)],
                &[B, C],
            )
            .await;
            assert_eq!(ty, FrameType::Error, "{refused}");
            assert_eq!(refused["code"], "no_other_key", "{refused}");
            assert_eq!(refused["detail"], json!({"keys_exhausted": true}));
        }
    }
}

#[tokio::test]
async fn linked_search_stops_at_a_wider_limit_without_asking_about_the_next_key() {
    for caller_bearing in [false, true] {
        for with_decision in [true, false] {
            let mut wider = own_limit(B);
            wider["limit"]["scope"] = json!("project");
            wider["limit"]["id"] = json!("fixture-project");
            let (ty, refused) = search_during_run(
                caller_bearing,
                with_decision,
                vec![wider.clone(), alternate_allow()],
                &[B],
            )
            .await;
            assert_eq!(ty, FrameType::Error, "{refused}");
            assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
            assert_eq!(refused["detail"]["limit"], wider["limit"]);
            assert!(refused["detail"].get("keys_exhausted").is_none());
        }
    }
}

#[tokio::test]
async fn linked_search_refuses_mismatched_selection_decisions_before_asking_tracker() {
    for caller_bearing in [false, true] {
        for with_decision in [true, false] {
            check_mismatched_selection_decisions(caller_bearing, with_decision).await;
        }
    }
}

async fn check_mismatched_selection_decisions(caller_bearing: bool, with_decision: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_for_search(&subject, with_decision).await;
    let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
    let grant = admit_source(&runner, &source, caller_bearing).await;
    assert_eq!(grant["account"]["credential_id"], A, "{grant}");
    start(&runner, SOURCE).await;
    let mut params = linked(&source, ALTERNATE, json!([A]));
    params["decision_id"] = json!("fixture-different-selection");
    let mut refused = vec![params.clone()];
    if with_decision {
        params.as_object_mut().unwrap().remove("decision_id");
        refused.push(params);
    }
    for params in refused {
        let (ty, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "invalid_request", "{reply}");
        assert_eq!(
            reply["detail"]["field"], "other_key.admission_id",
            "{reply}"
        );
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_raised_own_limit_reopens_a_finished_linked_search() {
    for caller_bearing in [false, true] {
        let _clock = crate::InjectedClock::set(crate::now_ms());
        let (subject, runner) = computer_pair().await;
        set_key_roster(&subject, true).await;
        let harness = subject.harness();
        let source = source_request(&subject).await;
        let third = "credential-3";
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![
                Some(allow()),
                Some(own_limit(B)),
                Some(own_limit(third)),
                Some(own_limit(B)),
                Some(alternate_allow()),
            ],
        )
        .await;
        assert_eq!(
            answer(
                runner
                    .call(
                        "route.account_for",
                        &on_account_surface(source.clone(), caller_bearing),
                    )
                    .await,
            )["account"]["credential_id"],
            A
        );
        let params = linked(&source, ALTERNATE, json!([A]));
        let (ty, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], "no_other_key", "{refused}");
        assert_eq!(refused["detail"]["keys_exhausted"], true);
        assert_eq!(
            record(&harness, ALTERNATE).unwrap().record.outcome,
            KeySearchOutcome::Refused
        );

        let grant = answer(runner.call("route.account_for", &params).await);
        assert_eq!(grant["account"]["credential_id"], third, "{grant}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 5);
        for (call, key) in calls[1..].iter().zip([B, third, B, third]) {
            verify_question(&call["params"], ALTERNATE, key);
        }
    }
}

#[tokio::test]
async fn linked_grant_preserves_source_pin_and_replays_after_source_ends() {
    for caller_bearing in [false, true] {
        check_linked_grant_replay(caller_bearing).await;
    }
}

async fn check_linked_grant_replay(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(allow()), Some(alternate_allow())],
    )
    .await;
    let kept = admit_source(&runner, &source, caller_bearing).await;
    assert_eq!(kept["account"]["credential_id"], A, "{kept}");
    let baseline = current(&harness);
    assert_eq!(baseline.1, A);
    assert!(baseline.2.is_some());

    let params = linked(&source, ALTERNATE, json!([A]));
    let grant = answer(runner.call("route.account_for", &params).await);
    assert_eq!(grant["account"]["credential_id"], B, "{grant}");
    assert_ne!(grant["pin"]["id"], kept["pin"]["id"]);
    assert_eq!(
        grant["pin"]["generation"].as_u64(),
        kept["pin"]["generation"].as_u64().map(|n| n + 1)
    );
    assert_eq!(current(&harness), baseline);
    assert_latest(&harness, SOURCE);
    verify_question(&owner.calls.lock().unwrap()[1]["params"], ALTERNATE, B);
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    assert!(
        harness
            .store()
            .v1_admission(&principal, ALTERNATE)
            .unwrap()
            .is_some(),
        "the linked grant must record its public answer"
    );

    let (fresh, runner) = reopen(&harness).await;
    let harness = fresh.harness();
    assert_eq!(
        current(&harness),
        baseline,
        "an unstarted grant is not the newest placement"
    );
    assert_latest(&harness, SOURCE);
    let released = answer(
        runner
            .call("route.account_release", &json!({"admission_id":SOURCE}))
            .await,
    );
    assert_eq!(released["release"]["released"], true, "{released}");
    assert!(
        harness
            .store()
            .v1_admission(&principal, ALTERNATE)
            .unwrap()
            .is_some(),
        "the linked grant's public answer survives reopening and source release"
    );
    assert_eq!(
        answer(runner.call("route.account_for", &params).await),
        grant
    );
    let conflict = runner
        .call(
            "route.account_for",
            &linked(&source, ALTERNATE, json!([A, B])),
        )
        .await;
    assert_eq!(conflict.0, FrameType::Error, "{}", conflict.1);
    assert_eq!(conflict.1["code"], "admission_conflict", "{}", conflict.1);
    start(&runner, ALTERNATE).await;
    assert_eq!(current(&harness).1, B);
    assert_latest(&harness, ALTERNATE);

    // Supersede the pin without another admission, so the latest-admission
    // lookup has to distinguish a started, off-pin grant from an unused one.
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            let row = tx.admission(&principal, SOURCE)?.unwrap();
            let mut newer = tx
                .affinity(&principal, &row.conversation_hash, &row.provider)?
                .unwrap();
            let expected = (newer.pin_id.clone(), newer.pin_generation);
            newer.pin_id = "pin:fixture-newer".into();
            newer.pin_generation += 1;
            newer.account_id = row.account_id;
            newer.credential_id = row.credential_id;
            assert!(tx.put_affinity(&newer, Some((&expected.0, expected.1)))?);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(current(&harness).1, A);
    assert_latest(&harness, ALTERNATE);
    let (fresh, _) = reopen(&harness).await;
    assert_eq!(current(&fresh.harness()).1, A);
    assert_latest(&fresh.harness(), ALTERNATE);
}

#[tokio::test]
async fn linked_source_refusals_precede_candidate_checks() {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
    answer(runner.call("route.account_for", &source).await);
    let mixed = on_account_surface(linked(&source, ALTERNATE, json!([A])), true);
    let (ty, refusal) = runner.call("route.account_for", &mixed).await;
    assert_eq!(ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "invalid_request", "{refusal}");
    assert_eq!(refusal["detail"]["field"], "caller", "{refusal}");
    let ask = linked(&source, ALTERNATE, json!([B]));
    let mut missing = ask.clone();
    missing["other_key"]["admission_id"] = json!("fixture-unknown");
    let foreign = bind_reader(&harness, fixture::RUNNER_TWO, &[]).await;
    let unknown = runner.call("route.account_for", &missing).await;
    assert_eq!(unknown.0, FrameType::Error);
    assert_eq!(unknown.1["code"], "no_other_key", "{}", unknown.1);
    assert!(unknown.1["detail"].get("keys_exhausted").is_none());
    let foreign = foreign.call("route.account_for", &ask).await;
    assert_eq!(foreign, unknown);
    let mut incompatible = ask.clone();
    incompatible["conversation_key"] = json!("fixture-different-conversation");
    for (params, field) in [
        (&incompatible, "other_key.admission_id"),
        (&ask, "other_key.limited_keys"),
    ] {
        let refusal = runner.call("route.account_for", params).await;
        assert_eq!(refusal.0, FrameType::Error);
        assert_eq!(refusal.1["code"], "invalid_request", "{}", refusal.1);
        assert_eq!(refusal.1["detail"]["field"], field, "{}", refusal.1);
    }
    for limited in [
        json!([]),
        json!([A, A]),
        json!([A, ""]),
        json!((0..65)
            .map(|id| format!("fixture-{id}"))
            .collect::<Vec<_>>()),
    ] {
        let refusal = runner
            .call("route.account_for", &linked(&source, ALTERNATE, limited))
            .await;
        assert_eq!(refusal.0, FrameType::Error);
        assert_eq!(refusal.1["code"], "invalid_request", "{}", refusal.1);
        assert_eq!(
            refusal.1["detail"]["field"], "other_key.limited_keys",
            "{}",
            refusal.1
        );
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn restricted_sources_do_not_gain_paid_keys_when_a_linked_request_is_retried() {
    for caller_bearing in [false, true] {
        check_restricted_sources(caller_bearing).await;
    }
}

async fn check_restricted_sources(caller_bearing: bool) {
    for kind in ["project", "panel-spare", "covered-only"] {
        let (subject, runner) = computer_pair().await;
        let harness = subject.harness();
        let mut source = source_request(&subject).await;
        let mut decision = harness
            .store()
            .bound_decision(source["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let id = format!("fixture-restricted-{kind}");
        decision.binding.decision_id.clone_from(&id);
        decision.binding.allowed_account_class =
            striatum_core::accounts::AllowedAccountClass::NotPayPerToken;
        decision.facts.service_tier = None;
        decision.facts.project_nonpayable = kind != "covered-only";
        decision.facts.panel_spare_nonpayable = kind == "panel-spare";
        if kind == "project" {
            decision.binding.project_id = Some("fixture-nonpaying-project".into());
        }
        if kind == "covered-only" {
            decision.facts.cost_restriction = Some(striatum_store::CostRestriction::NothingExtra);
        }
        harness
            .store()
            .v1_record_selection(&striatum_store::SelectionWrite {
                ledger: &striatum_core::DecisionInput {
                    decision_id: Some(id.clone()),
                    decision_kind: "single".into(),
                    consumer: Some(decision.binding.consumer.clone()),
                    target_agent: decision.binding.consumer.clone(),
                    requirements_json: "{}".into(),
                    score_json: "{}".into(),
                    rejected_json: "[]".into(),
                    ..Default::default()
                },
                selected_harness: Some(&decision.binding.runner_module),
                provider_identity: None,
                binding: &decision.binding,
                facts: &decision.facts,
                answer_json: "{}",
            })
            .unwrap();
        source["decision_id"] = json!(id);
        harness.replace_settings(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(true);
        });
        {
            let shared = harness.credentials();
            let mut credentials = shared.lock().unwrap();
            let mut rows = credentials.listed_credentials().to_vec();
            rows.iter_mut()
                .find(|row| row.id == A)
                .unwrap()
                .charge_basis = cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;
            credentials.apply_listing(
                &ScopedCredentialListing {
                    view: "fixture-covered-source".into(),
                    credentials: rows,
                    ..Default::default()
                },
                crate::now_ms(),
            );
        }
        let owner = Provider::script(&harness, strict_owner(), vec![]).await;
        let source_params = on_account_surface(source.clone(), caller_bearing);
        let grant = answer(runner.call("route.account_for", &source_params).await);
        assert_eq!(grant["account"]["credential_id"], A, "{kind}: {grant}");
        assert!(grant.get("budget_hold").is_none(), "{kind}: {grant}");
        start(&runner, SOURCE).await;
        let params = linked(&source, ALTERNATE, json!([A]));
        let (ty, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{kind}: {refused}");
        assert!(owner.calls.lock().unwrap().is_empty(), "{kind}");

        let (fresh, runner) = reopen(&harness).await;
        let harness = fresh.harness();
        set_linked_rates(&fresh);
        harness.replace_settings(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
        });
        let restored = Provider::script(&harness, strict_owner(), vec![]).await;
        assert_eq!(
            runner.call("route.account_for", &params).await,
            (ty, refused),
            "{kind}"
        );
        assert!(restored.calls.lock().unwrap().is_empty(), "{kind}");
        no_admission(&fresh, ALTERNATE);
    }
}

#[tokio::test]
async fn linked_legacy_owner_gets_one_question_and_no_card() {
    for caller_bearing in [false, true] {
        check_linked_legacy_owner(caller_bearing).await;
    }
}

async fn check_linked_legacy_owner(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(allow()), Some(own_limit(B))],
    )
    .await;
    admit_source(&runner, &source, caller_bearing).await;
    let reply = runner
        .call("route.account_for", &linked(&source, ALTERNATE, json!([A])))
        .await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "no_other_key", "{}", reply.1);
    assert_eq!(reply.1["detail"]["keys_exhausted"], true, "{}", reply.1);
    assert!(reply.1["detail"].get("limit").is_none());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["params"]["credential_id"], B);
    assert_eq!(calls[1]["params"]["card"], "never");
    assert!(calls[1]["params"].get("strict_placement").is_none());
    let saved = record(&harness, ALTERNATE).expect("the first linked question must be durable");
    assert_eq!(saved.record.outstanding.body.credential_id, B);
}

#[tokio::test]
async fn unanswered_first_linked_question_survives_restart_after_the_source_ends() {
    for caller_bearing in [false, true] {
        check_unanswered_first_linked_question(caller_bearing).await;
    }
}

async fn check_unanswered_first_linked_question(caller_bearing: bool) {
    let (subject, _) = computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &[WAIT, "account-final-on-resume/v1"],
    )
    .await;
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![
            Some(allow()),
            Some(json!({"unreadable": true})),
            Some(json!({"unreadable": true})),
        ],
    )
    .await;
    admit_source(&runner, &source, caller_bearing).await;
    start(&runner, SOURCE).await;
    let params = linked(&source, ALTERNATE, json!([A]));
    let first = runner.call("route.account_for", &params).await;
    assert_eq!(first.0, FrameType::Error, "{}", first.1);
    assert_eq!(first.1["code"], "spend_check_unavailable", "{}", first.1);
    answer(runner.call("route.account_observe", &json!({"kind":"run_finished", "event_id":"fixture-finish-source", "admission_id":SOURCE, "run_id":"fixture-linked-run"})).await);
    let second = runner.call("route.account_for", &params).await;
    assert_eq!(second.0, FrameType::Error, "{}", second.1);
    assert_eq!(second.1["code"], "spend_check_unavailable", "{}", second.1);
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1], calls[2]);
    let saved = record(&harness, ALTERNATE).expect("the first linked question must be durable");
    assert_eq!(saved.record.outstanding.body.credential_id, B);

    let (fresh, runner) = reopen(&harness).await;
    let restored =
        Provider::register(&fresh.harness(), strict_owner(), vec![Some(own_limit(B))]).await;
    let stopped = runner.call("route.account_for", &params).await;
    assert_eq!(stopped.0, FrameType::Error, "{}", stopped.1);
    assert_eq!(stopped.1["code"], "no_other_key", "{}", stopped.1);
    assert!(stopped.1["detail"].get("keys_exhausted").is_none());
    assert_eq!(
        restored.calls.lock().unwrap().as_slice(),
        [calls[1].clone()]
    );
    no_admission(&fresh, ALTERNATE);
}

#[tokio::test]
async fn linked_lapse_after_reload_releases_once_without_touching_source() {
    writer_witness().await;
}

pub(in crate::routing_v1) async fn writer_witness() {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(allow()), Some(alternate_allow())],
    )
    .await;
    answer(runner.call("route.account_for", &source).await);
    start(&runner, SOURCE).await;
    let baseline = current(&harness);
    answer(
        runner
            .call("route.account_for", &linked(&source, ALTERNATE, json!([A])))
            .await,
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let (fresh, runner) = reopen(&harness).await;
    let harness = fresh.harness();
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(json!({"released":true}))],
    )
    .await;
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let row = || {
        harness
            .store()
            .account_read(|tx| tx.admission(&principal, ALTERNATE))
            .unwrap()
            .unwrap()
    };
    let committed = row();
    let demand = || {
        harness
            .store()
            .account_read(|tx| tx.demand(&committed.provider, &committed.account_id, None))
            .unwrap()
    };
    assert!(committed.charged);
    assert_eq!(demand().len(), 1);
    let deadline = committed.admission_valid_until;
    let lapsed =
        crate::account_writer::tick_with_lapsed_grants(harness.store(), deadline + 1).unwrap();
    assert_eq!(lapsed.len(), 1);
    assert_eq!(row().state, "released");
    assert!(demand().is_empty());
    assert!(owner.calls.lock().unwrap().is_empty());
    let budget = crate::routing_v1::budget::Budget::for_connection(&harness.credentials()).unwrap();
    for grant in lapsed {
        budget.return_lapsed(harness.store(), grant).await;
    }
    assert_eq!(
        owner.calls.lock().unwrap().as_slice(),
        [json!({"method":"budget.release", "params":{"hold_id":"fixture-alternate-hold"}})]
    );
    assert!(
        crate::account_writer::tick_with_lapsed_grants(harness.store(), deadline + 2)
            .unwrap()
            .is_empty()
    );
    start(&runner, ALTERNATE).await;
    assert_eq!(row().state, "released");
    assert_eq!(current(&harness), baseline);
}

#[tokio::test]
async fn sixty_four_listed_keys_prove_only_the_keys_they_cover() {
    for caller_bearing in [false, true] {
        check_sixty_four_listed_keys(caller_bearing).await;
    }
}

async fn check_sixty_four_listed_keys(caller_bearing: bool) {
    for (count, asks) in [(64, false), (65, true)] {
        let (subject, runner) = computer_pair().await;
        let mut catalog = fixture::continue_catalog();
        let mut key = catalog.accounts.remove(0);
        key.method = "apikey".into();
        catalog.accounts = (1..=count)
            .map(|n| {
                let mut row = key.clone();
                row.credential_id = format!("credential-{n}");
                row.account_id = format!("account-{n}");
                row
            })
            .collect();
        catalog
            .models
            .iter_mut()
            .find(|model| model.route_key() == fixture::HOLD_FIRST)
            .unwrap()
            .priced_per_token = true;
        subject.configure_catalog(&catalog).await.unwrap();
        configure_search(&subject, true);
        let harness = subject.harness();
        let source = source_request(&subject).await;
        let last = "credential-65";
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![Some(allow()), Some(own_limit(last))],
        )
        .await;
        let grant = admit_source(&runner, &source, caller_bearing).await;
        assert_eq!(grant["account"]["credential_id"], A, "{grant}");
        let keys = (1..=64)
            .map(|n| format!("credential-{n}"))
            .collect::<Vec<_>>();
        let reply = runner
            .call(
                "route.account_for",
                &linked(&source, ALTERNATE, json!(keys)),
            )
            .await;
        assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
        assert_eq!(reply.1["code"], "no_other_key", "{}", reply.1);
        assert_eq!(reply.1["detail"], json!({"keys_exhausted": true}));
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1 + usize::from(asks));
        if asks {
            verify_question(&calls[1]["params"], ALTERNATE, last);
        }
    }
}

#[tokio::test]
async fn omitting_the_sources_key_restriction_does_not_widen_a_linked_admission() {
    for caller_bearing in [false, true] {
        check_omitted_key_restriction(caller_bearing).await;
    }
}

async fn check_omitted_key_restriction(caller_bearing: bool) {
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let mut source = source_request(&subject).await;
    source["requested_account"] = json!({"credential_id": A});
    let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
    admit_source(&runner, &source, caller_bearing).await;
    let (fresh, runner) = reopen(&harness).await;
    let restored = Provider::register(&fresh.harness(), strict_owner(), vec![]).await;
    let mut params = linked(&source, ALTERNATE, json!([A]));
    params.as_object_mut().unwrap().remove("requested_account");
    let reply = runner.call("route.account_for", &params).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "no_other_key", "{}", reply.1);
    assert_eq!(reply.1["detail"], json!({"keys_exhausted": true}));
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    assert!(restored.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn durable_linked_question_replays_exactly_after_source_ends() {
    for caller_bearing in [false, true] {
        check_durable_linked_question_replay(caller_bearing).await;
    }
}

async fn check_durable_linked_question_replay(caller_bearing: bool) {
    let (subject, _) = computer_pair().await;
    set_key_roster(&subject, true).await;
    let harness = subject.harness();
    let runner = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &[WAIT, "account-final-on-resume/v1"],
    )
    .await;
    let source = source_request(&subject).await;
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![
            Some(allow()),
            Some(own_limit(B)),
            Some(json!({"unreadable": true})),
        ],
    )
    .await;
    admit_source(&runner, &source, caller_bearing).await;
    start(&runner, SOURCE).await;
    let params = linked(&source, ALTERNATE, json!([A]));
    let reply = runner.call("route.account_for", &params).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "spend_check_unavailable", "{}", reply.1);
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[1]["params"], ALTERNATE, B);
    verify_question(&calls[2]["params"], ALTERNATE, "credential-3");
    let stored = record(&harness, ALTERNATE).unwrap();
    assert_eq!(
        stored
            .record
            .source
            .as_ref()
            .unwrap()
            .baseline
            .credential_id,
        A
    );
    assert_eq!(stored.record.source.as_ref().unwrap().limited_keys, [A]);
    answer(runner.call("route.account_observe", &json!({"kind":"run_finished", "event_id":"fixture-finish-durable-source", "admission_id":SOURCE, "run_id":"fixture-linked-run"})).await);

    let (fresh, _) = reopen(&harness).await;
    set_key_roster(&fresh, true).await;
    set_linked_rates(&fresh);
    let harness = fresh.harness();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    let restored = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(alternate_allow()), Some(json!({"released":true}))],
    )
    .await;
    let runner = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &[WAIT, "account-final-on-resume/v1"],
    )
    .await;
    let (ty, stopped) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{stopped}");
    assert_eq!(stopped["code"], "no_other_key", "{stopped}");
    assert!(stopped["detail"].get("keys_exhausted").is_none());
    no_admission(&fresh, ALTERNATE);
    wait_for_release_dispatch(&restored.received, &restored.calls).await;
    assert_eq!(
        restored.calls.lock().unwrap().as_slice(),
        [
            calls[2].clone(),
            json!({"method":"budget.release","params":{"hold_id":"fixture-alternate-hold"}})
        ]
    );
}

#[tokio::test]
async fn upgrading_tracker_does_not_change_a_saved_linked_question() {
    for caller_bearing in [false, true] {
        check_upgraded_tracker(caller_bearing).await;
    }
}

async fn check_upgraded_tracker(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, runner) = computer_pair().await;
    let harness = subject.harness();
    let source = source_request(&subject).await;
    let old = Provider::script(
        &harness,
        searching_owner(),
        vec![Reply::Now(allow()), Reply::Never],
    )
    .await;
    admit_source(&runner, &source, caller_bearing).await;
    start(&runner, SOURCE).await;
    let params = linked(&source, ALTERNATE, json!([A]));
    assert_eq!(
        runner.call("route.account_for", &params).await.0,
        FrameType::Error
    );
    let sent = old.calls.lock().unwrap()[1].clone();
    assert!(sent["params"].get("strict_placement").is_none());
    assert!(record(&harness, ALTERNATE).is_some());
    pricing_tests::set_rates(
        &subject,
        [Some(9.0); 2],
        &[("rate.input", 9.0), ("rate.output", 9.0)],
    );
    let new = Provider::register(&harness, strict_owner(), vec![Some(own_limit(B))]).await;
    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(*new.calls.lock().unwrap(), [sent]);
    assert_eq!(ty, FrameType::Error, "{refused}");
    no_admission(&subject, ALTERNATE);
}

#[tokio::test]
async fn restart_on_both_sides_of_the_search_grant_commit_keeps_terms_and_charge() {
    for caller_bearing in [false, true] {
        check_search_grant_commit_across_restarts(caller_bearing).await;
    }
}

async fn check_search_grant_commit_across_restarts(caller_bearing: bool) {
    for (off_pin, with_decision) in [(false, true), (true, true), (true, false)] {
        let (subject, runner) = computer_pair().await;
        if off_pin {
            set_key_roster(&subject, true).await;
        }
        let harness = subject.harness();
        let source = source_for_search(&subject, with_decision).await;
        let expected = if off_pin { "credential-3" } else { B };
        let witness = harness.clone();
        let mut replies = if off_pin {
            vec![Reply::Now(allow()), Reply::Now(own_limit(B))]
        } else {
            vec![Reply::Now(own_limit(A))]
        };
        replies.push(Reply::Apply(Box::new(move |call| {
            verify_question(&call["params"], ALTERNATE, expected);
            let saved = record(&witness, ALTERNATE).expect("the grant question is durable");
            assert_eq!(
                serde_json::to_value(&saved.record.outstanding.body).unwrap(),
                call["params"]
            );
            Reply::Now(alternate_allow())
        })));
        replies.push(Reply::StrictRepeat {
            previous: Some(replies.len() - 1),
            covered: alternate_allow(),
        });
        let owner = Provider::script_tracking_bindings(&harness, strict_owner(), replies).await;
        let (params, baseline) = if off_pin {
            admit_source(&runner, &source, caller_bearing).await;
            start(&runner, SOURCE).await;
            (
                linked(&source, ALTERNATE, json!([A])),
                Some(current(&harness)),
            )
        } else {
            let mut params = on_account_surface(source, caller_bearing);
            params["admission_id"] = json!(ALTERNATE);
            (params, None)
        };
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER reject_test_grant BEFORE INSERT ON account_admission
             BEGIN SELECT RAISE(ABORT, 'fixture interrupted grant'); END;",
                )
            })
            .unwrap();
        let (ty, failed) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{failed}");
        assert_eq!(failed["code"], "account_selection_unavailable", "{failed}");
        no_admission(&subject, ALTERNATE);
        let outstanding = record(&harness, ALTERNATE).unwrap();
        assert_eq!(outstanding.record.outcome, KeySearchOutcome::Outstanding);
        if !with_decision {
            let source = outstanding.record.source.as_ref().unwrap();
            assert!(serde_json::to_value(source)
                .unwrap()
                .get("decision_id")
                .is_none());
        }

        let (fresh, runner) = reopen(&harness).await;
        set_key_roster(&fresh, off_pin).await;
        set_linked_rates(&fresh);
        let fresh_harness = fresh.harness();
        fresh_harness
            .store()
            .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_test_grant;"))
            .unwrap();
        assert_eq!(record(&fresh_harness, ALTERNATE), Some(outstanding));
        let connection = harness
            .credentials()
            .lock()
            .unwrap()
            .connection_file_path
            .clone();
        {
            let shared = fresh_harness.credentials();
            let mut credentials = shared.lock().unwrap();
            credentials.connection_file_path = connection;
            credentials
                .spending_tracker
                .replace_catalog(&strict_owner(), &owner.consumer);
        }
        let trace = writer_entry_trace::Trace::default();
        let _trace = trace.install();
        let committed = answer(runner.call("route.account_for", &params).await);
        assert_eq!(committed["account"]["credential_id"], expected);
        assert_eq!(
            committed["budget_hold"]["hold_id"],
            "fixture-alternate-hold"
        );
        assert!(record(&fresh_harness, ALTERNATE).is_none());
        assert_eq!(search_writes(&trace), 1);
        let calls = owner.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), if off_pin { 4 } else { 3 });
        assert_eq!(calls[calls.len() - 2], calls[calls.len() - 1]);

        let (reopened, runner) = reopen(&fresh_harness).await;
        let after = reopened.harness();
        assert_eq!(
            answer(runner.call("route.account_for", &params).await),
            committed
        );
        assert!(record(&after, ALTERNATE).is_none());
        assert_eq!(*owner.calls.lock().unwrap(), calls);
        let principal = format!("reserved:{}", fixture::RUNNER_ONE);
        after
            .store()
            .account_read(|tx| {
                let row = tx.admission(&principal, ALTERNATE)?.unwrap();
                assert_eq!(row.credential_id, expected);
                assert!(row.charged);
                let demand = tx.demand(&row.provider, &row.account_id, None)?;
                assert_eq!(demand.len(), 1);
                assert_eq!(demand[0].request_bytes, row.request_bytes);
                let other = if off_pin { "account-2" } else { "account-1" };
                assert!(tx.demand(&row.provider, other, None)?.is_empty());
                let pin = tx
                    .affinity(&principal, &row.conversation_hash, &row.provider)?
                    .unwrap();
                if let Some((id, key, _)) = &baseline {
                    assert_eq!((&pin.pin_id, &pin.credential_id), (id, key));
                } else {
                    assert_eq!(
                        (&pin.pin_id, &pin.credential_id),
                        (&row.pin_id, &row.credential_id)
                    );
                }
                Ok(())
            })
            .unwrap();
        if !with_decision {
            set_key_roster(&reopened, true).await;
            set_linked_rates(&reopened);
            start(&runner, ALTERNATE).await;
            assert_eq!(current(&after).0, committed["pin"]["id"]);
            assert_latest(&after, ALTERNATE);

            let mut renew = request(SOURCE);
            renew["admission_id"] = json!("fixture-renew-alternate");
            renew["mode"] = json!("renew");
            renew["expected_pin"] = json!({
                "id": committed["pin"]["id"], "generation": committed["pin"]["generation"],
            });
            let renewed = answer(runner.call("route.account_for", &renew).await);
            assert_eq!(renewed["account"], committed["account"]);
            assert_eq!(renewed["pin"]["id"], committed["pin"]["id"]);
        }
    }
}
