use super::{replacement_tests::catalog, *};

const NOW: u64 = 1_800_000_000_000;
const FIRST: &str = "fixture-answer-first";
const WAITING: &str = "fixture-answer-waiting";
const FULL: &str = "fixture-answer-full";
const OUTSIDE: &str = "fixture-answer-outside";
const SIGN_IN: &str = "fixture-answer-sign-in";
const EMPTY: &str = "fixture-answer-empty";
const BILLING_BLOCK: &str = "fixture-answer-billing-block";
const GENERIC_BLOCK: &str = "fixture-answer-generic-block";
const NO_COMPATIBLE: &str = "no compatible account is available";

fn expect(reply: Value, kind: &str, code: &str, detail: Value, until: Option<u64>) {
    assert_eq!(reply["kind"], kind, "{reply}");
    assert_eq!(reply["routing_code"], code, "{reply}");
    assert_eq!(reply["detail"], detail, "{reply}");
    assert_eq!(
        reply.get("until_ms").cloned(),
        until.map(|at| json!(at)),
        "{reply}"
    );
}

async fn start(runner: &Route, body: Value, run: &str) -> Value {
    let id = body["admission_id"].as_str().unwrap();
    let admitted = answer(runner.call("route.account_for", &body).await);
    answer(runner.call("route.account_observe", &json!({
        "kind":"admission_started", "event_id":format!("start-{id}"), "admission_id":id, "run_id":run,
    })).await);
    json!({"mode":"continue", "admission_id":id, "run_id":run,"conversation_key":body["conversation_key"],
        "previous_decision_id":body.get("decision_id").unwrap_or(&admitted["reason"]["decision_id"]),
        "selection_id":format!("continue-{id}"), "exhausted":{"credential_id":admitted["account"]["credential_id"],
        "account":admitted["account"]["account_id"],"limit_window":BILLING_EXHAUSTED,"observed_at_ms":crate::now_ms()}})
}

fn candidates(keys: &[&str]) -> Value {
    json!({"view_digest":"fixture-answer-candidates","accounts":keys.iter().map(|key| {
        json!({"account_id":key,"credential_id":key})
    }).collect::<Vec<_>>()})
}

fn pool_hold(reply: Value, until: Option<u64>) {
    expect(
        reply,
        "hold",
        "account_pool_exhausted",
        json!(NO_COMPATIBLE),
        until,
    );
}

fn backoff(harness: &Harness, key: &str, until: u64) {
    crate::account_writer::record_transient_account_route_fence(
        harness.store(),
        &striatum_store::AccountRouteFence {
            provider: fixture::SUBSCRIPTION_PROVIDER.into(),
            credential_id: key.into(),
            model: "model-c".into(),
            until_ms: until as i64,
            recorded_at: NOW as i64,
            decision_id: format!("fixture-backoff-{key}"),
        },
    )
    .unwrap();
}

fn block_key(harness: &Harness, key: &str, code: &str) {
    crate::account_writer::record_credential_entitlement_fence(
        harness.store(),
        &striatum_core::route_state_store::CredentialRefusal {
            provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
            credential_id: key.into(),
            code: code.into(),
        },
        None,
        NOW as i64,
    )
    .unwrap();
}

fn empty_balance(harness: &Harness, key: &str) {
    let view = harness
        .credentials()
        .lock()
        .unwrap()
        .listing_version()
        .unwrap()
        .0
        .to_owned();
    crate::ACCOUNT_QUOTA
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .roster
        .as_mut()
        .unwrap()
        .view = view;
    replacement_tests::credit(key, NOW, NOW + 60_000, 0);
}

#[tokio::test]
async fn earliest_billing_wait_ignores_empty_blocked_and_unoffered_keys() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let mut admission = request(RUN);
    admission["candidates"] = candidates(&[
        FIRST,
        WAITING,
        FULL,
        EMPTY,
        BILLING_BLOCK,
        GENERIC_BLOCK,
        SIGN_IN,
    ]);
    let question = start(&runner, admission, RUN).await;
    assert_eq!(question["exhausted"]["credential_id"], FIRST);

    let mut listing = catalog(&[
        FIRST,
        WAITING,
        FULL,
        OUTSIDE,
        EMPTY,
        BILLING_BLOCK,
        GENERIC_BLOCK,
        SIGN_IN,
    ]);
    listing
        .accounts
        .iter_mut()
        .find(|row| row.credential_id == SIGN_IN)
        .unwrap()
        .method = "oauth".into();
    subject.configure_catalog(&listing).await.unwrap();
    let harness = subject.harness();
    harness.edit_config(|config| {
        config["concurrency"] = json!({"enforcement_enabled":true,
            "providers":{fixture::SUBSCRIPTION_PROVIDER:{"limit":1}}});
    });
    let mut occupant = request("fixture-answer-occupant");
    occupant["candidates"] = candidates(&[FULL]);
    assert_eq!(
        start(&runner, occupant, "fixture-occupant-run").await["exhausted"]["credential_id"],
        FULL
    );
    let until = NOW + 10_000;
    backoff(&harness, WAITING, until);
    for (delta, key) in [FIRST, OUTSIDE, EMPTY, BILLING_BLOCK, GENERIC_BLOCK, SIGN_IN]
        .into_iter()
        .enumerate()
    {
        backoff(&harness, key, NOW + 1_000 + delta as u64);
    }
    empty_balance(&harness, EMPTY);
    block_key(&harness, BILLING_BLOCK, BILLING_EXHAUSTED);
    block_key(&harness, GENERIC_BLOCK, "credential_refused");

    // The full account's capacity hold is longer than WAITING's backoff.
    pool_hold(answer(ask(&runner, &question).await), Some(until));
    marker(&harness, &question, true);

    // With that key now refused, the capacity hold is the first usable wake.
    block_key(&harness, WAITING, "credential_refused");
    let mut again = question;
    again["selection_id"] = json!("fixture-answer-only-capacity");
    expect(
        answer(ask(&runner, &again).await),
        "hold",
        "concurrency_full",
        json!(NO_COMPATIBLE),
        Some(NOW + 30_000),
    );
}

#[tokio::test]
async fn an_empty_metered_key_cannot_continue_on_a_paid_plan_extra() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, false, false).await;
    let harness = subject.harness();
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let runner = strict_runner(&subject).await;
    let modules = running_owner();
    let tracker = Provider::register(
        &harness,
        modules.clone(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    let connection = {
        let shared = harness.credentials();
        let credentials = shared.lock().unwrap();
        (
            credentials.spending_tracker.clone(),
            credentials.connection_file_path.clone(),
        )
    };
    let question = start(&runner, request(RUN), RUN).await;
    assert_eq!(question["exhausted"]["credential_id"], FIRST);

    let mut listing = catalog(&[FIRST, "account-1"]);
    let plan = listing.accounts.last_mut().unwrap();
    plan.method = "oauth".into();
    plan.credential_id = "credential-1".into();
    subject.configure_catalog(&listing).await.unwrap();
    spend_kit_tests::restore_connection(&harness, Some(connection.clone()));
    credit_conversation_tests::readings(100.0);
    pool_hold(answer(ask(&runner, &question).await), None);
    marker(&harness, &question, true);
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);

    let replacement = catalog(&[WAITING]).accounts.remove(0);
    listing.accounts.push(replacement);
    subject.configure_catalog(&listing).await.unwrap();
    spend_kit_tests::restore_connection(&harness, Some(connection));
    let mut again = question;
    again["selection_id"] = json!("fixture-billing-metered-replacement");
    let offered = answer(ask(&runner, &again).await);
    assert_eq!(offered["kind"], "offer", "{offered}");
    assert_eq!(offered["credential_id"], WAITING, "{offered}");
    assert!(offered.get("paid_credits").is_none(), "{offered}");
    let calls = tracker.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[1]["params"]["credential_id"], WAITING, "{calls:?}");
    assert_eq!(calls[1]["params"]["hold_id"], HOLD, "{calls:?}");
}

#[tokio::test]
async fn all_replacements_under_credential_refusal_blocks_have_no_wake_time() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let question = start(&runner, request(RUN), RUN).await;
    subject
        .configure_catalog(&catalog(&[FIRST, BILLING_BLOCK, GENERIC_BLOCK]))
        .await
        .unwrap();
    let harness = subject.harness();
    block_key(&harness, BILLING_BLOCK, BILLING_EXHAUSTED);
    block_key(&harness, GENERIC_BLOCK, "credential_refused");
    backoff(&harness, BILLING_BLOCK, NOW + 10_000);
    backoff(&harness, GENERIC_BLOCK, NOW + 20_000);
    pool_hold(answer(ask(&runner, &question).await), None);
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_writer_refuses_when_selection_is_disabled() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let question = started_billing(&runner).await;
    let config = crate::config_overrides::live_config(&harness.config_path_for_test());
    let policy = config.allocator_policy(fixture::SUBSCRIPTION_PROVIDER);
    let now = account_selection::now_ms();
    // Current public settings always enable selection. Exercise the writer's
    // disabled branch with the same account inputs the public handler uses.
    let ctx = account_selection::Ctx {
        store: harness.store(),
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags: crate::config_overrides::AccountSelectionFlags { enabled: false },
        policy: &policy,
        now_ms: now,
        classes: Some(
            account_selection::ClassContext::load(
                harness.store(),
                &harness.credentials(),
                config,
                crate::ACCOUNT_QUOTA.get(),
                now,
            )
            .unwrap(),
        ),
    };
    let parsed = serde_json::from_value(question.clone()).unwrap();
    expect(
        account_selection::continue_account(&parsed, &principal(), fixture::RUNNER_ONE, None, &ctx)
            .unwrap(),
        "refuse",
        "account_selection_disabled",
        json!("account selection is disabled"),
        None,
    );
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_holds_when_account_inputs_are_unobserved() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let question = started_billing(&runner).await;
    subject.configure_catalog(&catalog(&[])).await.unwrap();
    harness
        .credentials()
        .lock()
        .unwrap()
        .publish_billing_catalog(Default::default());
    expect(
        answer(ask(&runner, &question).await),
        "hold",
        "account_selection_unavailable",
        json!({}),
        None,
    );
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_refuses_disjoint_candidates_without_borrowing_an_unoffered_wait() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let mut body = request(RUN);
    body["candidates"] = candidates(&[FIRST]);
    let question = start(&runner, body, RUN).await;
    subject
        .configure_catalog(&catalog(&[OUTSIDE]))
        .await
        .unwrap();
    let harness = subject.harness();
    backoff(&harness, OUTSIDE, NOW + 10_000);

    let reply = answer(ask(&runner, &question).await);
    let detail = &reply["detail"];
    assert_eq!(detail["reason"], "candidates_disjoint", "{reply}");
    assert!(detail.to_string().contains(FIRST), "{reply}");
    assert!(detail.to_string().contains(OUTSIDE), "{reply}");
    assert_eq!(reply["kind"], "refuse", "{reply}");
    assert_eq!(reply["routing_code"], "account_unservable", "{reply}");
    assert!(reply.get("until_ms").is_none(), "{reply}");
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_refuses_an_unavailable_bound_tier_and_unreadable_tier_records_no_evidence() {
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let owner = harness.bind(reserved(fixture::CONSUMER), None).await;
    let picked = answer(
        owner
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,
        "pin":fixture::HOLD_FIRST,"requirements":{"iq":50},"task_ref":"fixture-answer-tier"}),
            )
            .await,
    );
    let decision = picked["decision_id"].as_str().unwrap();
    let mut body = request(RUN);
    body["decision_id"] = json!(decision);
    let mut question = start(&runner, body, RUN).await;

    harness
        .store()
        .record_service_tier(decision, "future-tier", &[])
        .unwrap();
    expect(
        answer(ask(&runner, &question).await),
        "refuse",
        "account_unservable",
        json!({"reason":"stored_state_invalid"}),
        None,
    );
    assert_no_evidence(&harness, &question);

    // The chosen model has no quote for this stored tier.
    harness
        .store()
        .record_service_tier(decision, "fast", &[])
        .unwrap();
    question["selection_id"] = json!("fixture-answer-bound-tier");
    let reply = answer(ask(&runner, &question).await);
    assert_eq!(
        reply["detail"]["reason"], "bound_tier_unavailable",
        "{reply}"
    );
    assert_eq!(reply["kind"], "refuse", "{reply}");
    assert_eq!(reply["routing_code"], "account_unservable", "{reply}");
    assert!(reply.get("until_ms").is_none(), "{reply}");
    marker(&harness, &question, true);
}

#[tokio::test]
async fn billing_on_a_retired_model_excludes_the_key_on_another_model_in_the_run() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let original = start(&runner, request(RUN), RUN).await;
    let observed = answer(runner.call("route.account_observe", &json!({
        "kind":"model_retired", "event_id":"fixture-answer-retirement", "admission_id":RUN,
        "provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c","provider_code":"ModelDeprecated","status":410,
    })).await);
    assert_eq!(observed["observation"]["bound"], true, "{observed}");
    let retired = answer(ask(&runner, &original).await);
    assert_eq!(retired["kind"], "refuse", "{retired}");
    assert_eq!(retired["routing_code"], "account_unservable", "{retired}");
    assert_eq!(
        retired["detail"]["reason"],
        striatum_core::REASON_DEPRECATED_UPSTREAM,
        "{retired}"
    );
    assert!(retired.get("until_ms").is_none(), "{retired}");
    let harness = subject.harness();
    marker(&harness, &original, true);
    assert!(!crate::account_writer::clear_blocks_for_login(
        harness.store(),
        FIRST,
        &[],
        NOW as i64 + 1
    )
    .unwrap()
    .is_empty());

    let alternate = |keys: &[&str]| {
        let mut catalog = catalog(keys);
        let model = catalog
            .models
            .iter_mut()
            .find(|model| model.route_key() == fixture::HOLD_FIRST)
            .unwrap();
        model.model = "fixture-alternate-model".into();
        catalog
    };
    let _clock = crate::InjectedClock::set(NOW + 1);
    subject
        .configure_catalog(&alternate(&[WAITING]))
        .await
        .unwrap();
    let mut admission = request("fixture-alternate-admission");
    admission["model"] = json!("fixture-alternate-model");
    let next = start(&runner, admission.clone(), RUN).await;
    assert_eq!(next["exhausted"]["credential_id"], WAITING);
    subject
        .configure_catalog(&alternate(&[FIRST, WAITING]))
        .await
        .unwrap();
    admission["admission_id"] = json!("fixture-alternate-control");
    admission["conversation_key"] = json!("fixture-alternate-control");
    admission["candidates"] = candidates(&[FIRST]);
    let control = answer(runner.call("route.account_for", &admission).await);
    assert_eq!(control["account"]["credential_id"], FIRST, "{control}");
    pool_hold(answer(ask(&runner, &next).await), None);
}

#[tokio::test]
async fn billing_hold_uses_an_eligible_quota_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let question = start(&runner, request(RUN), RUN).await;
    subject
        .configure_catalog(&catalog(&[FIRST, WAITING, EMPTY]))
        .await
        .unwrap();
    empty_balance(&subject.harness(), EMPTY);
    subject
        .block_account(EMPTY, Some(NOW + 5_000))
        .await
        .unwrap();
    subject
        .block_account(WAITING, Some(NOW + 20_000))
        .await
        .unwrap();
    pool_hold(answer(ask(&runner, &question).await), Some(NOW + 20_000));
    marker(&subject.harness(), &question, true);
}

#[tokio::test]
async fn billing_hold_uses_an_eligible_route_fence_deadline() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    subject.configure_catalog(&catalog(&[FIRST])).await.unwrap();
    let question = start(&runner, request(RUN), RUN).await;
    subject
        .configure_catalog(&catalog(&[FIRST, WAITING]))
        .await
        .unwrap();
    let harness = subject.harness();
    let until = NOW + 60_000;
    crate::account_writer::record_account_route_fence(
        harness.store(),
        &striatum_store::AccountRouteFence {
            provider: fixture::SUBSCRIPTION_PROVIDER.into(),
            credential_id: WAITING.into(),
            model: "model-c".into(),
            until_ms: until as i64,
            recorded_at: NOW as i64,
            decision_id: "fixture-answer-route-fence".into(),
        },
    )
    .unwrap();
    pool_hold(answer(ask(&runner, &question).await), Some(until));
    marker(&harness, &question, true);
}
