use super::*;
use crate::managed_settings::test_daemon::ID;
use crate::routing_v1::account_classes_tests as classes;

mod project_panel_payment_tests;
mod project_payment_parity_tests;
mod project_review_retention_tests;

const CONSUMER: &str = "prefrontal.mason";
const PLAN: &str = "synthetic";
const KEY: &str = "example-metered";
const PLAN_PIN: &str = "synthetic/model";
const KEY_PIN: &str = "example-metered/model";

fn demand() -> Value {
    json!({"consumer":CONSUMER, "requirements":{"iq":0,"context_window":1}})
}

fn delegate(harness: &Harness) {
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] = json!({"owner":classes::OWNER,"mode":"demand"});
    });
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn limit_bit(harness: &Harness, selected: &Value) -> bool {
    harness
        .store()
        .bound_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap()
        .facts
        .project_nonpayable
}

fn charge_refusal(reply: (FrameType, Value), code: &str, denied: Option<&str>) {
    let (frame, refusal) = reply;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], code, "{refusal}");
    assert_eq!(refusal["detail"]["reason"], "project_settings", "{refusal}");
    assert!(refusal["detail"].get("reset_at_ms").is_none(), "{refusal}");
    assert!(
        refusal["message"]
            .as_str()
            .unwrap()
            .contains("could add a charge"),
        "{refusal}"
    );
    let causes = refusal["detail"]["causes"].as_array().unwrap();
    let cause = causes
        .iter()
        .find(|cause| cause["code"] == "project_provider_not_allowed")
        .unwrap();
    assert_eq!(
        cause["values"]["provider"]["id"].as_str(),
        denied,
        "{refusal}"
    );
}

fn two_providers(zero_key: bool) -> Arc<Harness> {
    use cortexkit_claustrum_client::ScopedCredentialListing;
    use striatum_core::billing::BillingRate;

    let (harness, mut credentials) = classes::setup(PLAN, false);
    let plan = classes::account_fact(PLAN);
    let mut included = plan.clone();
    included.billing_plane.as_mut().unwrap().auth_method = "oauth".into();
    included.billing_plane.as_mut().unwrap().kind = "subscription".into();
    let mut key = classes::account_fact(KEY);
    key.auth_methods = Some(vec!["apikey".into()]);
    if zero_key {
        key.input_rate = Some(0.0);
        key.cost_per_m_tok_out = Some(0.0);
        let rates = &mut key.billing_plane.as_mut().unwrap().rates;
        for field in ["rate.input", "rate.output"] {
            rates.insert(field.into(), BillingRate::Priced { rate: 0.0 });
        }
    }
    harness.install_facts(&[plan.clone(), key.clone()]);
    classes::catalog_fact(&harness, &key);
    let mut rows = credentials.listed_credentials().to_vec();
    let api = rows.iter_mut().find(|row| row.id == "apikey:test").unwrap();
    api.provider_ids = vec![KEY.into()];
    api.serves = vec![KEY.into()];
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "plan-and-key".into(),
            credentials: rows,
            ..Default::default()
        },
        classes::NOW,
    );
    credentials.refresh_serving_methods(
        &Default::default(),
        &[plan.clone(), key.clone()],
        classes::NOW as i64,
        &[],
    );
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[plan, included, key]),
    );
    super::super::publish_fixture_providers(&mut credentials, classes::RUNNER, &[PLAN, KEY], true);
    harness.set_credentials(credentials);
    delegate(&harness);
    classes::oauth_reading(10.0);
    harness
}

#[tokio::test]
async fn project_payment_cannot_turn_a_plan_pin_or_slot_into_a_key() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(false);
    harness.edit_config(|config| {
        config["consumers"]["plan-slot"]["pin"] = json!({"model":PLAN_PIN});
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(classes::OWNER), None).await;
    let mut preferred = demand();
    preferred["prefer"] = json!([PLAN_PIN]);
    assert_eq!(
        result(unscoped.call("route.select", &preferred).await)["route"]["provider"],
        PLAN
    );
    charge_refusal(
        caller.call("route.select", &preferred).await,
        "no_route",
        Some(PLAN),
    );
    let mut request = demand();
    request["pin"] = json!(PLAN_PIN);
    request["pin_fallback"] = json!("route");
    assert_eq!(
        result(unscoped.call("route.select", &request).await)["route"]["provider"],
        PLAN
    );
    charge_refusal(
        caller.call("route.select", &request).await,
        "no_route",
        Some(PLAN),
    );

    let mut slot = demand();
    slot["pin_slot"] = json!("plan-slot");
    slot["pin_fallback"] = json!("route");
    charge_refusal(
        caller.call("route.select", &slot).await,
        "no_route",
        Some(PLAN),
    );

    request["pin"] = json!(KEY_PIN);
    assert!(!limit_bit(
        &harness,
        &result(caller.call("route.select", &request).await)
    ));
    assert_eq!(daemon.gets(ID), 1);
}

#[tokio::test]
async fn project_payment_zero_rate_key_neither_authorizes_payment_nor_counts_as_nonpayable() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(true);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(classes::OWNER), None).await;
    let mut request = demand();
    request["pin"] = json!(KEY_PIN);
    assert_eq!(
        result(unscoped.call("route.select", &request).await)["route"]["provider"],
        KEY
    );
    charge_refusal(
        caller.call("route.select", &request).await,
        "pin_unavailable",
        None,
    );
}

#[tokio::test]
async fn project_payment_allows_a_personal_paid_ladder_but_not_an_unlisted_paid_fallback() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(false);
    {
        use cortexkit_claustrum_client::ScopedCredentialListing;
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        let account = rows.iter_mut().find(|row| row.id == "oauth:test").unwrap();
        account.id = "apikey:other".into();
        account.auth_method = Some("apikey".into());
        account.credential_type = "apikey".into();
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "two-metered-routes".into(),
                credentials: rows,
                ..Default::default()
            },
            classes::NOW,
        );
    }
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["mode"] = json!("ladder");
        config["consumers"][CONSUMER]["ladder"] = json!([PLAN_PIN, KEY_PIN]);
        config["providers"][KEY]["pin_only"] = json!(true);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(classes::OWNER), None).await;
    assert_eq!(
        result(unscoped.call("route.select", &demand()).await)["route"]["provider"],
        PLAN
    );
    let redirected = result(caller.call("route.select", &demand()).await);
    assert_eq!(redirected["route"]["provider"], KEY);
    assert!(!limit_bit(&harness, &redirected));

    let mut request = demand();
    request["pin"] = json!(PLAN_PIN);
    request["pin_fallback"] = json!("route");
    let fallback = result(caller.call("route.select", &request).await);
    assert_eq!(fallback["route"]["provider"], KEY);
    assert_eq!(fallback["detail"]["pin_reason"], "project_settings");
    assert!(!limit_bit(&harness, &fallback));

    harness.replace_settings(|config| config["consumers"][CONSUMER]["ladder"] = json!([PLAN_PIN]));
    let (frame, refusal) = caller.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["detail"]["reason"], "project_settings", "{refusal}");
}

#[tokio::test]
async fn project_payment_an_excluded_sibling_does_not_veto_the_allowed_base() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(false);
    let mut key = classes::account_fact(KEY);
    key.auth_methods = Some(vec!["apikey".into()]);
    let mut sibling = key.clone();
    sibling.variant = Some("high".into());
    harness.install_facts(&[classes::account_fact(PLAN), key, sibling]);
    harness.edit_config(|config| {
        config["providers"][KEY]["pin_only"] = json!(false);
        config["models"]["example-metered/model/high"] = json!({"pin_only":true});
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let narrowed = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let mut request = demand();
    request["prefer"] = json!([KEY_PIN]);
    let baseline = result(ordinary.call("route.select", &request).await);
    assert_eq!(baseline["route"]["provider"], KEY);
    let selected = result(narrowed.call("route.select", &request).await);
    assert_eq!(selected["route"], baseline["route"]);
    assert!(!limit_bit(&harness, &selected));
}

#[tokio::test]
async fn project_payment_paid_baseline_cannot_authorize_a_winners_pin_only_key() {
    check_covered_base(false).await;
}

#[tokio::test]
async fn project_payment_a_paid_sibling_cannot_authorize_the_covered_base() {
    check_covered_base(true).await;
}

async fn check_covered_base(with_paid_sibling: bool) {
    use cortexkit_claustrum_client::ScopedCredentialListing;
    use striatum_core::route_state_store::{FactSource, RouteStateStore};

    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(false);
    if with_paid_sibling {
        let mut sibling = classes::account_fact(PLAN);
        sibling.variant = Some("high".into());
        sibling.scores.elo = 1.0;
        harness
            .store()
            .upsert_fact(&sibling, FactSource::Override)
            .unwrap();
    }
    harness.edit_config(|config| {
        if with_paid_sibling {
            config["models"]["synthetic/model/high"] = json!({"pin_only":false});
        }
        // The plan is automatic, but its uncovered API key needs a pin.
        config["providers"][PLAN]
            .as_object_mut()
            .unwrap()
            .remove("pin_only");
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let mut request = demand();
    request["prefer"] = json!([KEY_PIN]);
    let baseline = result(ordinary.call("route.select", &request).await);
    assert_eq!(baseline["route"]["provider"], KEY);
    let chosen = result(caller.call("route.select", &request).await);
    assert_eq!(chosen["route"]["provider"], PLAN);

    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut key = credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == "apikey:test")
            .unwrap()
            .clone();
        key.provider_ids = vec![PLAN.into()];
        key.serves = vec![PLAN.into()];
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "metered-key-after-plan".into(),
                credentials: vec![key],
                ..Default::default()
            },
            classes::NOW,
        );
    }
    let budget = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (frame, refused) = runner.call("route.account_for", &json!({"provider":PLAN,"model":"model",
        "decision_id":chosen["decision_id"],"admission_id":"pin-only-key","conversation_key":"fixture"})).await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "account_unservable", "{refused}");
    assert_eq!(
        refused["detail"]["reason"], "no_eligible_account",
        "{refused}"
    );
    assert!(budget.calls.lock().unwrap().is_empty());
    assert!(limit_bit(&harness, &chosen));
}

#[tokio::test]
async fn project_payment_outage_waits_only_for_work_that_can_pay() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = two_providers(false);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let runner = bind_reader(
        &harness,
        classes::RUNNER,
        &[
            FINAL_ON_RESUME,
            cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER,
        ],
    )
    .await;
    let mut paid = demand();
    paid["prefer"] = json!([KEY_PIN]);
    let key = result(ordinary.call("route.select", &paid).await);
    assert_eq!(key["route"]["provider"], KEY);
    let plan = result(caller.call("route.select", &demand()).await);
    assert_eq!(plan["route"]["provider"], PLAN);
    assert!(limit_bit(&harness, &plan));
    let modules = wait_answer_tests::capable();
    let tracker =
        Provider::script_tracking_bindings(&harness, modules.clone(), vec![Reply::Now(allow())])
            .await;
    let budget = harness
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .clone();
    let mut stopped = modules.clone();
    stopped[0]["state"] = json!("stopped");
    budget.observe_catalog(&stopped, Some(true), &tracker.consumer);
    let admission = |id: &str, choice: &Value| {
        json!({
            "provider":choice["route"]["provider"], "model":"model", "decision_id":choice["decision_id"],
            "admission_id":id, "conversation_key":id,
        })
    };
    let check = admission("paid-control", &key);
    wait_answer_tests::assert_wait(runner.call("route.account_for", &check).await);
    let covered = result(
        runner
            .call("route.account_for", &admission("plan", &plan))
            .await,
    );
    assert_eq!(covered["account"]["credential_id"], "oauth:test");
    assert!(covered.get("budget_hold").is_none());

    // Let the same key serve both providers after the plan login disappears.
    // The job selected on the plan must not request a paid key when that
    // plan disappears, even after the Spending Tracker comes back.
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut api = credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == "apikey:test")
            .unwrap()
            .clone();
        api.provider_ids.push(PLAN.into());
        api.serves.push(PLAN.into());
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "only-metered".into(),
                credentials: vec![api],
                ..Default::default()
            },
            classes::NOW,
        );
    }
    let denied = admission("no-paid-fallback", &plan);
    for offline in [true, false] {
        if !offline {
            budget.observe_catalog(&modules, Some(true), &tracker.consumer);
        }
        let (kind, answer) = runner.call("route.account_for", &denied).await;
        assert_eq!(kind, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_unservable", "{answer}");
        assert_eq!(
            answer["detail"]["reason"], "no_eligible_account",
            "{answer}"
        );
        assert!(tracker.calls.lock().unwrap().is_empty());
    }
    let granted = result(runner.call("route.account_for", &check).await);
    assert_eq!(granted["budget_hold"]["hold_id"], HOLD);
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn project_payment_binding_survives_mixed_keys_and_a_plan_exhausting_after_select() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, credentials) = classes::setup(PLAN, false);
    delegate(&harness);
    harness.edit_config(|config| {
        config["providers"][PLAN]["accounts"] = json!({"metered_fallback":true});
    });
    classes::oauth_reading(10.0);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let decision_count = || {
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.query_row("SELECT count(*) FROM model_route_decisions", [], |row| {
                    row.get::<_, i64>(0)
                })
            })
            .unwrap()
    };
    let before = decision_count();
    let decision = result(caller.call("route.select", &demand()).await);
    assert_eq!(
        decision_count(),
        before + 1,
        "comparison must not add decisions"
    );
    assert_eq!(decision["route"]["provider"], PLAN);
    let mut request = json!({"provider":PLAN,"model":"model","admission_id":"first",
        "decision_id":decision["decision_id"],"conversation_key":"warm-plan","initial_input_bytes":4096});
    let first = result(runner.call("route.account_for", &request).await);
    assert_eq!(first["account"]["credential_id"], "oauth:test");
    result(
        runner
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
        "admission_id":"first","run_id":"warm-plan","event_id":"started"}),
            )
            .await,
    );
    classes::oauth_reading(100.0);
    let budget = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    for mode in ["admit", "reassign"] {
        request["admission_id"] = json!(mode);
        request["mode"] = json!(mode);
        request["conversation_key"] = json!("cold-after-selection");
        if mode == "reassign" {
            let mut keys = credentials.clone();
            let rows = credentials
                .listed_credentials()
                .iter()
                .filter(|row| row.id == "apikey:test")
                .cloned()
                .collect();
            keys.apply_listing(
                &cortexkit_claustrum_client::ScopedCredentialListing {
                    view: "replaced-login".into(),
                    credentials: rows,
                    ..Default::default()
                },
                classes::NOW,
            );
            harness.set_credentials(keys);
            request["conversation_key"] = json!("warm-plan");
            request["expected_pin"] =
                json!({"id":first["pin"]["id"],"generation":first["pin"]["generation"]});
        }
        let (frame, refusal) = runner.call("route.account_for", &request).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        let expected = if mode == "admit" {
            "account_pool_reserve_limited"
        } else {
            "account_unservable"
        };
        assert_eq!(refusal["code"], expected, "{refusal}");
        assert!(harness
            .store()
            .v1_admission(&format!("reserved:{}", classes::RUNNER), mode)
            .unwrap()
            .is_none());
    }
    let (frame, continuation) = runner.call("route.account_for", &json!({
        "mode":"continue", "run_id":"warm-plan", "admission_id":"first", "conversation_key":"warm-plan",
        "previous_decision_id":decision["decision_id"], "selection_id":"no-paid-continuation",
        "exhausted":{"credential_id":"oauth:test","account":"oauth-account","limit_window":"five_hour",
            "observed_at_ms":classes::NOW,"resets_at_ms":classes::NOW+3_600_000}
    })).await;
    assert_eq!(frame, FrameType::Response, "{continuation}");
    assert_eq!(continuation["result"]["kind"], "refuse", "{continuation}");
    assert_eq!(
        continuation["result"]["routing_code"], "account_unservable",
        "{continuation}"
    );
    assert!(budget.calls.lock().unwrap().is_empty());
    assert!(limit_bit(&harness, &decision));
}

#[tokio::test]
async fn project_payment_requires_the_runner_declaration_only_for_nonpayable_logins() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, mut credentials) = classes::setup(PLAN, false);
    delegate(&harness);
    classes::oauth_reading(10.0);
    credentials.runner_declarations.remove(classes::RUNNER);
    super::super::publish_fixture_providers(&mut credentials, classes::RUNNER, &[PLAN], false);
    harness.set_credentials(credentials);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(classes::OWNER), None).await;
    assert!(!limit_bit(
        &harness,
        &result(unscoped.call("route.select", &demand()).await)
    ));
    charge_refusal(
        caller.call("route.select", &demand()).await,
        "no_route",
        None,
    );

    harness.publish_runner_serves(
        classes::RUNNER,
        &json!({"generation":"keyless", "entries":[
            {"provider":PLAN,"models":["model"],"login":"none"}
        ]}),
    );
    let selected = result(caller.call("route.select", &demand()).await);
    let decision = harness
        .store()
        .bound_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(decision.facts.login_not_required);
    assert!(decision.facts.project_nonpayable);
}

#[test]
fn project_payment_comparisons_keep_allocator_answers_separate_in_both_orders() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    for paid_extras in [false, true] {
        let (harness, credentials) = classes::setup(PLAN, false);
        harness.edit_config(|config| {
            config["providers"][PLAN]["accounts"] = json!({
                "metered_fallback":!paid_extras, "paid_credits":paid_extras,
            });
        });
        classes::oauth_reading(100.0);
        if paid_extras {
            use cortexkit_claustrum_client::ScopedCredentialListing;
            let mut credentials = credentials;
            let rows = credentials
                .listed_credentials()
                .iter()
                .filter(|row| row.id == "oauth:test")
                .cloned()
                .collect();
            credentials.apply_listing(
                &ScopedCredentialListing {
                    view: "plan-with-credits".into(),
                    credentials: rows,
                    ..Default::default()
                },
                classes::NOW,
            );
            harness.set_credentials(credentials);
            let now = classes::NOW as i64;
            account_quota::apply_provider_reply(
                &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(), "test-source",
                &serde_json::to_vec(&json!({"result":[{"provider":"test-source","apiProvider":PLAN,
                    "source":"vault","account":"oauth-account","fetchedAt":crate::account_selection::rfc3339(now),
                    "usage":{"primary":{"usedPercent":100.0,"windowMinutes":300,"resetsAt":crate::account_selection::rfc3339(now+3_600_000)}},
                    "spend":[{"id":"credits","spendable":true,"remaining":{"minor":5000,"exponent":2,"unit":"USD"}}]}]})).unwrap(), now
            ).unwrap();
        }
        let base = crate::account_selection::ClassContext::load(
            harness.store(),
            &harness.credentials(),
            harness.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            classes::NOW as i64,
        )
        .unwrap();
        let fact = classes::account_fact(PLAN);
        for order in [[true, false], [false, true]] {
            for nonpayable in order {
                let mut trial = base.for_project_comparison();
                if nonpayable {
                    trial.select_without_payment();
                    assert!(trial.select_has_covered_login(&fact, false));
                }
                assert_eq!(
                    trial.selection_payment(&fact, false, "comparison"),
                    (!nonpayable).then_some((true, !paid_extras)),
                    "paid extras: {paid_extras}, order: {order:?}"
                );
            }
            assert_eq!(
                base.selection_payment(&fact, false, "same-context"),
                Some((true, !paid_extras))
            );
        }
    }
}
