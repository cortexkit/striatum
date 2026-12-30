use super::*;
use crate::routing_v1::account_classes_tests as classes;
use striatum_core::accounts::AllowedAccountClass;
use striatum_core::route_state_store::ChosenBy;
use striatum_store::{DecisionFacts, DecisionKind, SelectionWrite, V1Decision};

fn ledger(id: &str, consumer: &str) -> striatum_core::DecisionInput {
    striatum_core::DecisionInput {
        decision_id: Some(id.to_owned()),
        decision_kind: "single".into(),
        consumer: Some(consumer.into()),
        target_agent: consumer.into(),
        requirements_json: "{}".into(),
        score_json: "{}".into(),
        rejected_json: "[]".into(),
        ..Default::default()
    }
}

fn bind(harness: &Harness, id: &str, provider: &str, model: &str, runner: &str, limited: bool) {
    let consumer = "prefrontal.example";
    let now = crate::now_ms() as i64;
    harness
        .store()
        .v1_record_selection(&SelectionWrite {
            ledger: &striatum_core::DecisionInput {
                model_chosen_by: Some(ChosenBy::Routing),
                ..ledger(id, consumer)
            },
            selected_harness: Some(runner),
            provider_identity: None,
            binding: &V1Decision {
                decision_id: id.into(),
                principal: "reserved:class-owner".into(),
                consumer: consumer.into(),
                allowed_account_class: AllowedAccountClass::NotPayPerToken,
                project_id: Some("project-one".into()),
                provider: provider.into(),
                model: model.into(),
                variant: None,
                runner_module: runner.into(),
                affinity: None,
                created_at_ms: now,
                expires_at_ms: now + 600_000,
            },
            facts: &DecisionFacts {
                cost_restriction: None,
                kind: DecisionKind::Model,
                chosen_by: ChosenBy::Routing,
                service_tier: None,
                login_not_required: false,
                respects_keep_free: false,
                project_nonpayable: limited,
                panel_spare_nonpayable: false,
                hold_wait_max_s: None,
                estimated_task_usd: None,
                task: None,
            },
            answer_json: "{}",
        })
        .unwrap();
}

fn admission(id: &str, decision: &str, legacy: bool) -> Value {
    let mut request = json!({"provider":"synthetic", "model":"model", "conversation_key":"fixture-run",
        "admission_id":id, "initial_input_bytes":4096});
    if legacy {
        request["caller"] = json!({"runner":classes::RUNNER});
        request["model_decision_id"] = json!(decision);
    } else {
        request["decision_id"] = json!(decision);
    }
    request
}

fn listing(
    harness: &Harness,
    credentials: &crate::broca_credentials::BrocaCredentials,
    keep: impl Fn(&str) -> bool,
) {
    let mut credentials = credentials.clone();
    let view = cortexkit_claustrum_client::ScopedCredentialListing {
        view: "changed-credentials".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .filter(|row| keep(&row.id))
            .cloned()
            .collect(),
        ..Default::default()
    };
    credentials.apply_listing(&view, crate::now_ms());
    harness.set_credentials(credentials);
}

fn assert_no_eligible(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "account_unservable", "{}", reply.1);
    assert_eq!(
        reply.1["detail"]["reason"], "no_eligible_account",
        "{}",
        reply.1
    );
}

#[tokio::test]
async fn project_payment_blocks_changed_keys_on_both_envelopes_before_budget() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    for (legacy, tracker) in [(false, false), (true, false), (false, true), (true, true)] {
        let (harness, credentials) = classes::setup("synthetic", false);
        let runner = harness.bind(reserved(classes::RUNNER), None).await;
        bind(
            &harness,
            "restricted",
            "synthetic",
            "model",
            classes::RUNNER,
            true,
        );
        let first = admission("first", "restricted", legacy);
        let (ty, granted) = runner.call("route.account_for", &first).await;
        assert_eq!(ty, FrameType::Response, "{granted}");
        assert_eq!(
            granted["result"]["account"]["credential_id"], "oauth:test",
            "{granted}"
        );
        let (ty, started) = runner
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
            "admission_id":"first", "run_id":"fixture-run", "event_id":"fixture-started"}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{started}");

        listing(&harness, &credentials, |id| id == "apikey:test");
        let owner = if tracker {
            Some(Provider::register(&harness, running_owner(), vec![]).await)
        } else {
            None
        };
        let principal = format!("reserved:{}", classes::RUNNER);
        for mode in ["admit", "reassign"] {
            let mut denied = admission(mode, "restricted", legacy);
            if legacy {
                denied["project_nonpayable"] = json!(false);
            }
            denied["mode"] = json!(mode);
            denied["candidates"] = json!({"view_digest":"only-key", "accounts":[{"account_id":"apikey-account", "credential_id":"apikey:test"}]});
            if mode != "admit" {
                denied["expected_pin"] = json!({"id":granted["result"]["pin"]["id"], "generation":granted["result"]["pin"]["generation"]});
            }
            let reply = runner.call("route.account_for", &denied).await;
            assert_no_eligible(&reply);
            assert!(harness
                .store()
                .v1_admission(&principal, mode)
                .unwrap()
                .is_none());
            assert!(crate::account_state::open_preflight_admission(
                harness.store(),
                &principal,
                mode,
                classes::NOW as i64
            )
            .unwrap()
            .is_none());
        }
        let (ty, replay) = runner.call("route.account_for", &first).await;
        assert_eq!(ty, FrameType::Response, "{replay}");
        assert_eq!(replay["result"]["account"], granted["result"]["account"]);
        assert_eq!(replay["result"]["reason"], granted["result"]["reason"]);
        assert_eq!(replay["result"]["pin"], granted["result"]["pin"]);
        if let Some(owner) = owner {
            assert!(owner.calls.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn project_payment_keeps_the_covered_wait_when_metered_fallback_is_enabled() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, credentials) = classes::setup("synthetic", false);
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    bind(
        &harness,
        "restricted",
        "synthetic",
        "model",
        classes::RUNNER,
        true,
    );
    harness.edit_config(|config| {
        config["providers"]["synthetic"]["accounts"] = json!({"metered_fallback":true});
    });
    classes::oauth_reading(100.0);
    listing(&harness, &credentials, |id| id == "oauth:test");
    let covered = runner
        .call(
            "route.account_for",
            &admission("covered", "restricted", false),
        )
        .await;
    assert_eq!(covered.0, FrameType::Error, "{}", covered.1);
    assert!(
        covered.1["detail"]["retry_after_s"].is_number(),
        "{}",
        covered.1
    );

    listing(&harness, &credentials, |_| true);
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let mixed = runner
        .call(
            "route.account_for",
            &admission("mixed", "restricted", false),
        )
        .await;
    assert_eq!(covered.0, mixed.0, "{}", mixed.1);
    assert_eq!(covered.1["code"], mixed.1["code"], "{}", mixed.1);
    assert_eq!(
        covered.1["detail"]["retry_after_s"], mixed.1["detail"]["retry_after_s"],
        "{}",
        mixed.1
    );
    assert!(owner.calls.lock().unwrap().is_empty());

    bind(
        &harness,
        "ordinary",
        "synthetic",
        "model",
        classes::RUNNER,
        false,
    );
    let mut ordinary = admission("ordinary", "ordinary", false);
    ordinary["project_nonpayable"] = json!(true);
    let (ty, unsupported) = runner.call("route.account_for", &ordinary).await;
    assert_eq!(ty, FrameType::Error, "{unsupported}");
    assert_eq!(unsupported["code"], "invalid_request", "{unsupported}");
    assert_eq!(
        unsupported["detail"]["field"], "project_nonpayable",
        "{unsupported}"
    );
    ordinary
        .as_object_mut()
        .unwrap()
        .remove("project_nonpayable");
    let (ty, granted) = runner.call("route.account_for", &ordinary).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(
        granted["result"]["account"]["credential_id"], "apikey:test",
        "{granted}"
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn project_payment_retention_does_not_turn_a_bound_selection_into_a_legacy_one() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, _) = classes::setup("synthetic", false);
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    bind(
        &harness,
        "restricted",
        "synthetic",
        "model",
        classes::RUNNER,
        true,
    );
    harness
        .store()
        .record_decision(&ledger("ledger-only", "prefrontal.example"))
        .unwrap();
    let pruned = crate::account_writer::prune_v1_decisions(
        harness.store(),
        classes::NOW as i64 + 600_001,
        10,
    )
    .unwrap();
    assert_eq!(pruned.decisions, 1);
    assert!(harness
        .store()
        .bound_decision("restricted")
        .unwrap()
        .is_none());
    assert!(harness
        .store()
        .get_decision_by_id("restricted")
        .unwrap()
        .is_some());
    for (id, legacy, code) in [
        ("restricted", false, "unknown_decision"),
        ("restricted", true, "unknown_decision"),
        ("ledger-only", false, "unknown_decision"),
        ("ledger-only", true, "admitted"),
    ] {
        let reply = runner
            .call(
                "route.account_for",
                &admission(&format!("{id}-{legacy}"), id, legacy),
            )
            .await;
        if code == "admitted" {
            assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        } else {
            assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
            assert_eq!(reply.1["code"], code, "{}", reply.1);
        }
    }
}

fn kit_admission(id: &str, limited: bool) -> Value {
    let mut params = request(id);
    params["conversation_key"] = json!("fixture-run");
    if limited {
        params["decision_id"] = json!("restricted");
    }
    params
}

async fn start_kit_run(runner: &Route, params: &Value) -> Value {
    let (ty, reply) = runner.call("route.account_for", params).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let start = json!({"kind":"admission_started", "admission_id":params["admission_id"],
        "run_id":"fixture-run", "event_id":"fixture-started"});
    let (ty, started) = runner.call("route.account_observe", &start).await;
    assert_eq!(ty, FrameType::Response, "{started}");
    reply["result"].clone()
}

fn kit_bind(harness: &Harness) {
    bind(
        harness,
        "restricted",
        fixture::SUBSCRIPTION_PROVIDER,
        "model-c",
        fixture::RUNNER_ONE,
        true,
    );
}

fn assert_no_kit_grant(harness: &Harness, id: &str) {
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    assert!(harness
        .store()
        .v1_admission(&principal, id)
        .unwrap()
        .is_none());
    assert!(harness
        .store()
        .account_read(|tx| tx.admission(&principal, id))
        .unwrap()
        .is_none());
}

mod project_payment_continuity_tests;
mod retained_admission_replay_tests;

#[tokio::test]
async fn project_payment_cannot_admit_on_a_plan_extra_after_tracker_recovery() {
    let (subject, runner) = setup(false, false).await;
    let harness = subject.harness();
    kit_bind(&harness);
    credit_conversation_tests::readings(100.0);

    let modules = wait_answer_tests::capable();
    let tracker =
        Provider::script_tracking_bindings(&harness, modules.clone(), vec![Reply::Now(allow())])
            .await;
    let budget = wait_answer_tests::tracked(&subject);
    let mut offline = modules.clone();
    offline[0]["state"] = json!("stopped");
    for (catalog, id) in [
        (&offline, "fixture-extra-project-offline"),
        (&modules, "fixture-extra-project-online"),
    ] {
        budget.observe_catalog(catalog, Some(true), &tracker.consumer);
        let params = kit_admission(id, true);
        let (kind, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(kind, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "account_pool_reserve_limited", "{reply}");
        assert_no_kit_grant(&harness, id);
        assert!(tracker.calls.lock().unwrap().is_empty());
    }
    let (kind, control) = runner
        .call(
            "route.account_for",
            &request("fixture-extra-project-control"),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{control}");
    assert_eq!(control["result"]["paid_credits"], true, "{control}");
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn project_payment_renewal_and_fork_never_draw_paid_extras_from_a_warm_login() {
    for paid_credits in [true, false] {
        let (subject, runner) = setup(false, true).await;
        let harness = subject.harness();
        kit_bind(&harness);
        let first = start_kit_run(&runner, &kit_admission("original", true)).await;
        assert_eq!(first["account"]["account_id"], "account-1", "{first}");

        let covered_fork = {
            let mut child = kit_admission("covered-fork", true);
            child["conversation_key"] = json!("covered-fork");
            child["fork_of"] = json!({"admission_id":"original"});
            runner.call("route.account_for", &child).await
        };
        assert_eq!(covered_fork.0, FrameType::Response, "{}", covered_fork.1);
        assert_eq!(covered_fork.1["result"]["account"], first["account"]);

        subject
            .configure_continue_credentials(&fixture::continue_credentials())
            .await
            .unwrap();
        harness.edit_config(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"]["paid_credits"] =
                json!(paid_credits);
        });
        credit_conversation_tests::readings(10.0);
        let owner = Provider::register(&harness, running_owner(), vec![]).await;
        let renewed = {
            let mut renew = account_change_tests::under_pin("protected-renewal", "renew", &first);
            renew["decision_id"] = json!("restricted");
            runner.call("route.account_for", &renew).await
        };
        assert_eq!(renewed.0, FrameType::Error, "{}", renewed.1);
        assert_eq!(renewed.1["code"], "account_pool_exhausted", "{}", renewed.1);

        let mut child = kit_admission("paid-fork", true);
        child["conversation_key"] = json!("paid-fork");
        child["fork_of"] = json!({"admission_id":"original"});
        let refused = runner.call("route.account_for", &child).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);

        let moved = runner
            .call("route.account_for", &kit_admission("warm-admit", true))
            .await;
        assert_eq!(moved.0, FrameType::Response, "{}", moved.1);
        assert_eq!(
            moved.1["result"]["account"]["account_id"], "account-2",
            "{}",
            moved.1
        );
        assert!(owner.calls.lock().unwrap().is_empty());
        assert_no_kit_grant(&harness, "protected-renewal");
        assert_no_kit_grant(&harness, "paid-fork");
    }
}

fn kit_charge_basis(harness: &Harness, account_one: cortexkit_claustrum_client::ChargeBasis) {
    kit_charge_basis_for(
        harness,
        &format!("fixture-charge-basis-{account_one:?}"),
        |account| (account == "account-1").then_some(account_one),
    );
}

fn kit_charge_basis_for(
    harness: &Harness,
    view: &str,
    basis: impl Fn(&str) -> Option<cortexkit_claustrum_client::ChargeBasis>,
) {
    use cortexkit_claustrum_client::ChargeBasis;
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    for row in rows
        .iter_mut()
        .filter(|row| row.auth_method.as_deref() == Some("apikey"))
    {
        row.charge_basis = row
            .account_id
            .as_deref()
            .and_then(&basis)
            .unwrap_or(ChargeBasis::Unknown);
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

#[tokio::test]
async fn project_payment_uses_a_covered_key_but_refuses_it_when_coverage_is_lost() {
    use cortexkit_claustrum_client::ChargeBasis;
    let (subject, runner) = setup(true, false).await;
    let harness = subject.harness();
    kit_bind(&harness);
    kit_charge_basis(&harness, ChargeBasis::SubscriptionIncluded);
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    let first = start_kit_run(&runner, &kit_admission("original", true)).await;
    assert_eq!(first["account"]["account_id"], "account-1", "{first}");

    kit_charge_basis(&harness, ChargeBasis::Unknown);
    let mut renew = account_change_tests::under_pin("no-longer-covered", "renew", &first);
    renew["decision_id"] = json!("restricted");
    assert_no_eligible(&runner.call("route.account_for", &renew).await);
    let mut fork = kit_admission("key-fork", true);
    fork["fork_of"] = json!({"admission_id":"original"});
    fork["conversation_key"] = json!("key-fork");
    assert_no_eligible(&runner.call("route.account_for", &fork).await);
    assert_no_eligible(
        &runner
            .call("route.account_for", &kit_admission("key-warm", true))
            .await,
    );
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn project_payment_refuses_bought_credit_even_on_a_covered_key() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    kit_bind(&harness);
    kit_charge_basis(
        &harness,
        cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded,
    );
    let now = crate::account_selection::now_ms();
    publish_kit_credit_readings(now, &[kit_credit_reading(1, Some(1_300))]);
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    let reply = runner
        .call("route.account_for", &kit_admission("bought-credit", true))
        .await;
    assert_credit_refusal(&reply, &[credit_exclusion(1, false, None)], None);
    assert!(reply.1["message"]
        .as_str()
        .unwrap()
        .contains("Bought credit would pay"));
    assert_no_kit_grant(&harness, "bought-credit");
    assert!(owner.calls.lock().unwrap().is_empty());
}

fn kit_credit_reading(account: u32, balance: Option<u32>) -> Value {
    let mut pool = json!({"id":"purchased", "label":"Purchased credits", "funding":"purchased", "basis":"reported"});
    if let Some(balance) = balance {
        pool["remaining"] = json!({"minor":balance,"exponent":2,"unit":"USD"});
    }
    json!({"provider":QUOTA_SOURCE, "apiProvider":fixture::SUBSCRIPTION_PROVIDER, "source":"vault",
        "account":format!("account-{account}"), "credentialRef":format!("credential-{account}"), "spend":[pool]})
}

fn publish_kit_credit_readings(now: i64, readings: &[Value]) {
    let stamp = crate::account_selection::rfc3339(now);
    let mut readings = readings.to_vec();
    for row in &mut readings {
        row["fetchedAt"] = json!(stamp);
    }
    account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        QUOTA_SOURCE,
        &serde_json::to_vec(&json!({"result":readings})).unwrap(),
        now,
    )
    .unwrap();
}

fn credit_exclusion(account: u32, unread: bool, reset: Option<i64>) -> Value {
    let mut row = json!({"account_id":format!("account-{account}"), "credential_id":format!("credential-{account}"),
        "reason":"bought_credit_withheld", "reset_at_ms":reset});
    if unread {
        row["quota"] = json!("unknown");
    }
    row
}

fn assert_credit_refusal(reply: &(FrameType, Value), exclusions: &[Value], retry: Option<i64>) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "account_pool_exhausted", "{}", reply.1);
    let detail = &reply.1["detail"];
    assert_eq!(detail["exclusions"], json!(exclusions), "{}", reply.1);
    assert_eq!(detail["decision_id"], Value::Null, "{}", reply.1);
    assert_eq!(detail["reset_at_ms"], json!(retry), "{}", reply.1);
    let retry_seconds = retry.map(|at| {
        at.abs_diff(crate::account_selection::now_ms())
            .div_ceil(1000)
    });
    assert_eq!(detail["retry_after_s"], json!(retry_seconds), "{}", reply.1);
    let message = reply.1["message"].as_str().unwrap();
    assert!(
        message.contains("routing decision does not permit"),
        "{}",
        reply.1
    );
    assert!(!message.contains("change the setting"), "{}", reply.1);
}

fn offer_kit_keys(request: &mut Value, accounts: &[u32]) {
    let rows = accounts
        .iter()
        .map(|account| {
            json!({"account_id":format!("account-{account}"),
        "credential_id":format!("credential-{account}")})
        })
        .collect::<Vec<_>>();
    request["candidates"] = json!({"view_digest":"offered-keys", "accounts":rows});
}

#[tokio::test]
async fn project_payment_credit_evidence_keeps_unknown_and_known_plan_recovery_separate() {
    use cortexkit_claustrum_client::ChargeBasis;
    let (subject, runner) = setup(true, false).await;
    let harness = subject.harness();
    kit_bind(&harness);
    kit_charge_basis_for(&harness, "covered-fixture-keys", |account| {
        matches!(account, "account-1" | "account-2").then_some(ChargeBasis::SubscriptionIncluded)
    });
    // Let the person's policy allow this task; the decision still cannot pay.
    harness.edit_config(|config| {
        config["purchased_credit_for"][fixture::SUBSCRIPTION_PROVIDER] =
            json!(["prefrontal.example"]);
    });
    let now = (crate::account_selection::now_ms() / 1000 + 1) * 1000;
    let _clock = crate::InjectedClock::set(now as u64);
    let reset = now + 3_600_000;
    let recheck = now + 15 * 60_000;
    let reading = |used| {
        let mut row = kit_credit_reading(1, Some(1_300));
        row["usage"] = json!({"primary":{"usedPercent":used,"windowMinutes":300,
            "resetsAt":crate::account_selection::rfc3339(reset)}});
        row
    };
    let unknown = kit_credit_reading(2, None);
    publish_kit_credit_readings(now - 1000, &[reading(10.0), unknown.clone()]);
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    let mut original = kit_admission("original", true);
    offer_kit_keys(&mut original, &[1, 2]);
    let first = start_kit_run(&runner, &original).await;
    assert_eq!(first["account"]["credential_id"], "credential-1", "{first}");
    publish_kit_credit_readings(now, &[reading(100.0), unknown]);

    let mut unknown_only = kit_admission("unknown-credit", true);
    offer_kit_keys(&mut unknown_only, &[2]);
    let reply = runner.call("route.account_for", &unknown_only).await;
    assert_credit_refusal(&reply, &[credit_exclusion(2, true, None)], None);
    assert!(
        reply.1["message"]
            .as_str()
            .unwrap()
            .contains("no confirmed reading"),
        "{}",
        reply.1
    );

    let mut mixed = kit_admission("mixed-credit", true);
    offer_kit_keys(&mut mixed, &[1, 2]);
    assert_credit_refusal(
        &runner.call("route.account_for", &mixed).await,
        &[
            credit_exclusion(1, false, Some(reset)),
            credit_exclusion(2, true, None),
        ],
        Some(recheck),
    );

    let mut renew = account_change_tests::under_pin("credit-renewal", "renew", &first);
    renew["decision_id"] = json!("restricted");
    let mut fork = kit_admission("credit-fork", true);
    fork["fork_of"] = json!({"admission_id":"original"});
    fork["conversation_key"] = json!("credit-fork");
    for (id, params) in [("credit-renewal", renew), ("credit-fork", fork)] {
        assert_credit_refusal(
            &runner.call("route.account_for", &params).await,
            &[credit_exclusion(1, false, Some(reset))],
            Some(recheck),
        );
        assert_no_kit_grant(&harness, id);
    }
    assert_no_kit_grant(&harness, "unknown-credit");
    assert_no_kit_grant(&harness, "mixed-credit");
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn project_payment_does_not_count_an_uncovered_zero_rate_key_as_free() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, credentials) = classes::setup("synthetic", false);
    let mut fact = classes::account_fact("synthetic");
    fact.input_rate = Some(0.0);
    fact.cost_per_m_tok_out = Some(0.0);
    fact.billing_plane.as_mut().unwrap().rates = ["rate.input", "rate.output"]
        .into_iter()
        .map(|name| {
            (
                name.into(),
                striatum_core::billing::BillingRate::Priced { rate: 0.0 },
            )
        })
        .collect();
    harness.install_facts(&[fact.clone()]);
    classes::catalog_fact(&harness, &fact);
    let mut credentials = credentials;
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact]),
    );
    listing(&harness, &credentials, |id| id == "apikey:test");
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let owner = Provider::register(&harness, running_owner(), vec![]).await;

    bind(
        &harness,
        "restricted",
        "synthetic",
        "model",
        classes::RUNNER,
        true,
    );
    assert_no_eligible(
        &runner
            .call(
                "route.account_for",
                &admission("zero-restricted", "restricted", false),
            )
            .await,
    );
    bind(
        &harness,
        "ordinary",
        "synthetic",
        "model",
        classes::RUNNER,
        false,
    );
    let (ty, granted) = runner
        .call(
            "route.account_for",
            &admission("zero-ordinary", "ordinary", false),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(
        granted["result"]["account"]["credential_id"], "apikey:test",
        "{granted}"
    );
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn project_payment_continuation_copies_the_bound_limit_without_its_ledger_row() {
    let (subject, runner) = setup(false, true).await;
    let harness = subject.harness();
    kit_bind(&harness);
    let first = start_kit_run(&runner, &kit_admission("original", true)).await;
    harness
        .store()
        .forget_ledger_row_for_test("restricted")
        .unwrap();
    subject
        .configure_continue_credentials(&fixture::continue_credentials())
        .await
        .unwrap();
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    let now = crate::now_ms();
    let continuation = json!({"mode":"continue", "run_id":"fixture-run", "admission_id":"original",
        "conversation_key":"fixture-run", "previous_decision_id":"restricted", "selection_id":"replacement",
        "exhausted":{"credential_id":first["account"]["credential_id"],"account":first["account"]["account_id"],
            "limit_window":"five_hour", "observed_at_ms":now, "resets_at_ms":now+300_000}});
    let (ty, reply) = runner.call("route.account_for", &continuation).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["kind"], "offer", "{reply}");
    assert_ne!(
        reply["result"]["account"], first["account"]["account_id"],
        "{reply}"
    );
    let id = reply["result"]["decision_id"].as_str().unwrap();
    assert!(
        harness
            .store()
            .bound_decision(id)
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn project_review_retention_keeps_running_continuation_decisions() {
    use crate::retention::{run_retention_pass, PassBudget, RetentionWindows};

    for (legacy, restricted) in [(true, false), (true, true), (false, false), (false, true)] {
        let _clock = crate::InjectedClock::set(classes::NOW);
        let (subject, runner) = setup(false, true).await;
        let harness = subject.harness();
        let store = harness.store();
        for id in ["fixture-predecessor", "fixture-unused"] {
            bind(
                &harness,
                id,
                fixture::SUBSCRIPTION_PROVIDER,
                "model-c",
                fixture::RUNNER_ONE,
                restricted,
            );
        }
        let mut admit = kit_admission("original", false);
        if legacy {
            admit["caller"] = json!({"runner":fixture::RUNNER_ONE});
            admit["model_decision_id"] = json!("fixture-predecessor");
        } else {
            admit["decision_id"] = json!("fixture-predecessor");
        }
        let first = start_kit_run(&runner, &admit).await;
        assert_eq!(first["account"]["account_id"], "account-1", "{first}");
        let principal = format!("reserved:{}", fixture::RUNNER_ONE);
        let started: (String, String) = store
            .with_writer_for_test(|conn| {
                conn.query_row(
                    "SELECT state, model_decision_id FROM account_admission
                     WHERE principal = ?1 AND admission_id = 'original'",
                    [&principal],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(started.0, "started");
        assert_eq!(started.1, "fixture-predecessor");
        assert_eq!(
            store
                .v1_admission(&principal, "original")
                .unwrap()
                .is_none(),
            legacy
        );

        let previous = store
            .bound_decision("fixture-predecessor")
            .unwrap()
            .unwrap();
        let past_cutoff = previous.binding.expires_at_ms + 7 * 24 * 60 * 60_000 + 1;
        let pass = run_retention_pass(
            store,
            &RetentionWindows::default(),
            past_cutoff,
            &PassBudget {
                pause: std::time::Duration::ZERO,
                ..Default::default()
            },
        );
        assert_eq!(pass.v1_decisions, 1, "{pass:?}");
        assert!(store.bound_decision("fixture-unused").unwrap().is_none());
        assert!(store
            .get_decision_by_id("fixture-unused")
            .unwrap()
            .is_some());
        assert_eq!(
            store.bound_decision("fixture-predecessor").unwrap(),
            Some(previous.clone())
        );

        subject
            .configure_continue_credentials(&fixture::continue_credentials())
            .await
            .unwrap();
        let owner = Provider::register(&harness, running_owner(), vec![]).await;
        let now = crate::now_ms();
        let request = json!({"mode":"continue", "run_id":"fixture-run", "admission_id":"original",
            "conversation_key":"fixture-run", "previous_decision_id":"fixture-predecessor", "selection_id":"fixture-move",
            "exhausted":{"credential_id":first["account"]["credential_id"], "account":first["account"]["account_id"],
                "limit_window":"five_hour", "observed_at_ms":now, "resets_at_ms":now+300_000}});
        let mut unsupported = request.clone();
        unsupported["caller"] = json!({"runner":fixture::RUNNER_ONE});
        let (frame, refusal) = runner.call("route.account_for", &unsupported).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], "invalid_request", "{refusal}");
        assert_eq!(refusal["detail"]["field"], "caller", "{refusal}");

        let mut pruned = request.clone();
        pruned["previous_decision_id"] = json!("fixture-unused");
        pruned["selection_id"] = json!("fixture-wrong-predecessor");
        let (frame, refusal) = runner.call("route.account_for", &pruned).await;
        assert_eq!(frame, FrameType::Response, "{refusal}");
        assert_eq!(refusal["result"]["kind"], "refuse", "{refusal}");
        assert_eq!(
            refusal["result"]["routing_code"], "unknown_decision",
            "{refusal}"
        );
        assert_eq!(
            refusal["result"]["detail"], "previous decision is unknown",
            "{refusal}"
        );

        let (frame, answer) = runner.call("route.account_for", &request).await;
        assert_eq!(frame, FrameType::Response, "{answer}");
        let offer = &answer["result"];
        assert_eq!(offer["kind"], "offer", "{offer}");
        assert_eq!(offer["account"], "account-2", "{offer}");
        let next = store
            .bound_decision(offer["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(next.facts, previous.facts);
        assert_eq!(next.facts.project_nonpayable, restricted);
        assert_eq!(next.binding.project_id, previous.binding.project_id);
        assert_eq!(
            runner.call("route.account_for", &request).await,
            (frame, answer)
        );
        assert!(owner.calls.lock().unwrap().is_empty());
        eprintln!("running (legacy admit={legacy}, restricted={restricted}): pruned id refused unknown_decision; retained id offered account-2 and replayed; caller in continue is unsupported");
    }
}

#[tokio::test]
async fn project_payment_never_treats_unreadable_facts_as_permission() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, credentials) = classes::setup("synthetic", false);
    listing(&harness, &credentials, |id| id == "apikey:test");
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    bind(
        &harness,
        "restricted",
        "synthetic",
        "model",
        classes::RUNNER,
        true,
    );
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE routing_v1_decision SET facts_json = '{}' WHERE decision_id = 'restricted'",
                [],
            )
        })
        .unwrap();
    let owner = Provider::register(&harness, running_owner(), vec![]).await;
    for legacy in [true, false] {
        let reply = runner
            .call(
                "route.account_for",
                &admission(&format!("broken-{legacy}"), "restricted", legacy),
            )
            .await;
        assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
        assert_eq!(
            reply.1["code"], "account_selection_unavailable",
            "{}",
            reply.1
        );
    }
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[test]
fn project_payment_does_not_authorize_static_runner_credentials_when_selection_is_disabled() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, _) = classes::setup("synthetic", false);
    bind(
        &harness,
        "restricted",
        "synthetic",
        "model",
        classes::RUNNER,
        true,
    );
    bind(
        &harness,
        "ordinary",
        "synthetic",
        "model",
        classes::RUNNER,
        false,
    );
    let policy = harness.operator_config().allocator_policy("synthetic");
    let ctx = || account_selection::Ctx {
        store: harness.store(),
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags: crate::config_overrides::AccountSelectionFlags { enabled: false },
        policy: &policy,
        now_ms: classes::NOW as i64,
        classes: None,
    };
    let principal = format!("reserved:{}", classes::RUNNER);
    for (id, expected) in [
        ("restricted", "account_unservable"),
        ("ordinary", "account_selection_disabled"),
    ] {
        let body = admission(id, id, true);
        let decision = account_selection::RequestDecision::of_request(
            "route.account_for",
            &body,
            harness.store(),
        );
        let mut parsed = account_selection::admission::parse_account_for(&body)
            .ok()
            .unwrap();
        parsed.decision = decision;
        let attested = account_selection::admission::account_for_parsed(
            parsed,
            &principal,
            ctx(),
            None,
            None,
            None,
        );
        let raw =
            serde_json::to_vec(&json!({"method":"route.account_for", "params":body})).unwrap();
        let legacy = account_selection::handle("route.account_for", &raw, &principal, &ctx());
        assert_eq!(attested.code(), Some(expected));
        assert_eq!(legacy.code(), Some(expected));
    }
}
