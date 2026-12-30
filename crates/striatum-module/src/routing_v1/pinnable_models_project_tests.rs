use super::{json, reserved, Arc, FrameType, Harness, Route, Value};
use crate::routing_v1::{
    account_classes_tests as classes, conformance_tests::publish_fixture_models,
};
use cortexkit_claustrum_client::ScopedCredentialListing;
use striatum_core::billing::BillingRate;

const CONSUMER: &str = "prefrontal.mason";
const PLAN: &str = "synthetic";
const PAID: &str = "fixture-metered";
const OUTSIDE: &str = "fixture-other-plan";
const PROJECT: &str = "pin-list-project";

#[derive(Clone, Copy, Debug)]
enum PlanState {
    Ready,
    Busy,
    Exhausted { reset: Option<u64>, can_hold: bool },
}

fn fixture(plan_state: PlanState) -> Arc<Harness> {
    let (harness, mut credentials) = classes::setup(PLAN, false);
    let facts: Vec<_> = (0..5)
        .flat_map(|i| {
            let plan = [PLAN, OUTSIDE].map(|provider| {
                let mut fact = classes::account_fact(provider);
                fact.model_id = format!("fixture-covered-{i}");
                fact.auth_methods = Some(vec!["oauth".into()]);
                let plane = fact.billing_plane.as_mut().unwrap();
                plane.auth_method = "oauth".into();
                plane.kind = "subscription".into();
                fact
            });
            let metered = [false, true].map(|zero| {
                let mut fact = classes::account_fact(PAID);
                fact.model_id = format!("fixture-{}-{i}", if zero { "zero-rate" } else { "paid" });
                fact.auth_methods = Some(vec!["apikey".into()]);
                if zero {
                    fact.input_rate = Some(0.0);
                    fact.cost_per_m_tok_out = Some(0.0);
                    let rates = &mut fact.billing_plane.as_mut().unwrap().rates;
                    for field in ["rate.input", "rate.output"] {
                        rates.insert(field.into(), BillingRate::Priced { rate: 0.0 });
                    }
                }
                fact
            });
            plan.into_iter().chain(metered)
        })
        .collect();
    harness.install_facts(&facts);
    for fact in &facts {
        classes::catalog_fact(&harness, fact);
    }
    harness.edit_config(|cfg| {
        cfg["consumers"][CONSUMER] = json!({"owner":classes::OWNER,"mode":"demand"});
        cfg["providers"][OUTSIDE]["subscription"] = json!(true);
        if matches!(plan_state, PlanState::Busy) {
            cfg["concurrency"] =
                json!({"enforcement_enabled":true,"providers":{(PLAN):{"limit":1}}});
        }
        if matches!(plan_state, PlanState::Exhausted { .. }) {
            cfg["providers"][PLAN]["accounts"]["hold_when_reset_within"] = json!("30s");
        }
    });
    let mut listing = credentials.listed_credentials().to_vec();
    for row in &mut listing {
        if row.auth_method.as_deref() == Some("apikey") {
            row.provider_ids = vec![PAID.into()];
            row.serves = vec![PAID.into()];
        } else {
            row.provider_ids.push(OUTSIDE.into());
            row.serves.push(OUTSIDE.into());
        }
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "fixture-project-logins".into(),
            credentials: listing,
            ..Default::default()
        },
        classes::NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, classes::NOW as i64, &[]);
    // Fusiform sends all models for a provider and login method on one plane.
    // The single-model test helper would leave only the last model's rates.
    let mut billing = crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts);
    for (provider, method, kind) in [
        (PLAN, "oauth", "subscription"),
        (OUTSIDE, "oauth", "subscription"),
        (PAID, "apikey", "upstream"),
    ] {
        let models: serde_json::Map<_, _> = facts.iter().filter(|fact| fact.provider_id == provider)
            .map(|fact| {
                let output = if fact.model_id.contains("zero-rate") { 0 } else { 9 };
                (format!("{provider}/{}", fact.model_id), json!({
                    "rate.input":{"state":"stated_zero"},
                    "rate.output":{"state":"priced","currency":"USD","units":output,"exponent":0},
                }))
            }).collect();
        billing = billing.with_test_plane(
            json!({
                "plane":{"provider_id":provider,"auth_method":method,"kind":kind}, "models":models,
            })
            .to_string()
            .as_bytes(),
        );
    }
    credentials.publish_billing_catalog(billing);
    publish_fixture_models(&mut credentials, classes::RUNNER, &facts, true);
    harness.set_credentials(credentials);
    match plan_state {
        PlanState::Ready | PlanState::Busy => classes::oauth_reading(10.0),
        PlanState::Exhausted { reset, .. } => exhaust(&harness, reset),
    }
    crate::account_state::initialize(harness.store()).unwrap();
    harness
}

async fn occupy_plan(harness: &Arc<Harness>, state: PlanState) {
    if matches!(state, PlanState::Busy) {
        let runner = harness.bind(reserved(classes::RUNNER), None).await;
        let (frame, occupied) = runner.call("route.account_for", &json!({
            "provider":PLAN,"model":"fixture-covered-0","admission_id":"occupied",
            "conversation_key":"fixture-running-plan",
            "candidates":{"view_digest":"plan-only","accounts":[{"account_id":"oauth-account","credential_id":"oauth:test"}]},
        })).await;
        assert_eq!(frame, FrameType::Response, "{occupied}");
        assert_eq!(occupied["result"]["account"]["credential_id"], "oauth:test");
    }
}

fn exhaust(harness: &Harness, reset: Option<u64>) {
    use striatum_core::accounts::{
        ConfirmationSource, Fence, FenceScope, GeneralWindow, ResetTime,
    };
    let now = classes::NOW as i64;
    let mut window = json!({"usedPercent":100.0,"windowMinutes":300});
    if let Some(reset) = reset {
        window["resetsAt"] = json!(crate::account_selection::rfc3339(reset as i64));
    }
    let mut quota = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_provider_reply(&mut quota, "fixture-plan-quota", &json!({
        "result":[{"provider":"fixture-plan-quota","apiProvider":PLAN,"account":"oauth-account",
            "source":"vault","fetchedAt":crate::account_selection::rfc3339(now),"usage":{"primary":window}}],
        "completeProviders":["fixture-plan-quota"],
    }).to_string().into_bytes(), now).unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = quota;
    let scope = FenceScope::General(GeneralWindow::FiveHour);
    let fence = Fence {
        account_id: "oauth-account".into(),
        pool: Some(scope.into()),
        recovery_set: Vec::new(),
        observed_at_ms: classes::NOW as i64,
        reset: reset.map_or(ResetTime::Missing, |at| ResetTime::At(at as i64)),
        retry_hint_ms: None,
        source: ConfirmationSource::BrocaAccountLimit,
    };
    harness
        .store()
        .account_transaction(|tx| {
            tx.insert_fence(&striatum_store::AccountFenceRow {
                fence_id: "fixture-plan-quota".into(),
                provider: PLAN.into(),
                account_id: fence.account_id.clone(),
                scope_json: serde_json::to_string(&scope).unwrap(),
                fence_json: serde_json::to_string(&fence).unwrap(),
                source: "broca_limit_exhausted".into(),
                observed_at: classes::NOW as i64,
                principal: "test".into(),
                admission_id: None,
                observation_id: None,
                created_at: classes::NOW as i64,
                cleared_at: None,
                cleared_reason: None,
            })
        })
        .unwrap();
}

async fn select(route: &Route, provider: &str, model: &str) -> (FrameType, Value) {
    route
        .call(
            "route.select",
            &json!({"consumer":CONSUMER,"pin":format!("{provider}/{model}"),
        "requirements":{"iq":0},"detail":true}),
        )
        .await
}

async fn page(caller: &Route, limit: u8, cursor: Option<&Value>) -> (FrameType, Value) {
    let mut params = json!({"consumer":CONSUMER,"query":"fixture","limit":limit});
    if let Some(cursor) = cursor {
        params["cursor"] = cursor.clone();
    }
    caller.call("route.pinnable_models", &params).await
}

#[tokio::test]
async fn delegated_inventory_matches_every_plain_pin_under_project_payment_limits() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    for state in [
        PlanState::Ready,
        PlanState::Busy,
        PlanState::Exhausted {
            reset: None,
            can_hold: false,
        },
        PlanState::Exhausted {
            reset: Some(classes::NOW + 120_000),
            can_hold: false,
        },
        PlanState::Exhausted {
            reset: Some(classes::NOW + 15_000),
            can_hold: true,
        },
    ] {
        let subject = fixture(state);
        occupy_plan(&subject, state).await;
        let daemon = subject.project_daemon().await;
        daemon.set(PROJECT, json!({"delegated_providers":[PLAN, PAID]}));
        let caller = subject.bind(reserved(classes::OWNER), Some(PROJECT)).await;
        let (frame, listed) = page(&caller, 50, None).await;
        assert_eq!(frame, FrameType::Response, "{state:?}: {listed}");
        assert_eq!(daemon.gets(PROJECT), 1);
        let rows = listed["result"]["models"].as_array().unwrap();
        assert_eq!(rows.len(), 20, "{state:?}: {listed}");

        let reference = fixture(state);
        occupy_plan(&reference, state).await;
        let daemon = reference.project_daemon().await;
        daemon.set(PROJECT, json!({"delegated_providers":[PLAN, PAID]}));
        let live = reference
            .bind(reserved(classes::OWNER), Some(PROJECT))
            .await;
        let plain = reference.bind(reserved(classes::OWNER), None).await;
        for row in rows {
            let provider = row["provider"].as_str().unwrap();
            let model = row["model"].as_str().unwrap();
            let (frame, selected) = select(&live, provider, model).await;
            let expected = frame == FrameType::Response;
            assert_eq!(row["pinnable"], expected, "{state:?}: {row} vs {selected}");
            if expected {
                assert_eq!(selected["result"]["route"]["provider"], provider);
                assert_eq!(selected["result"]["route"]["model"], model);
                let billing = super::live_billing(&reference, &selected["result"]);
                use cortexkit_role_routing::pinnable_models::Billing;
                assert_eq!(
                    row["billing"],
                    json!(
                        if billing == striatum_core::billing::RouteBilling::Subscription {
                            Billing::Subscription
                        } else {
                            Billing::PerToken
                        }
                    )
                );
            } else {
                assert_eq!(frame, FrameType::Error, "{selected}");
                assert_eq!(row["cause"]["code"], selected["code"], "{state:?}: {row}");
                assert_eq!(
                    row["cause"]["detail"], selected["detail"],
                    "{state:?}: {row}"
                );
            }
            if provider == OUTSIDE || model.contains("zero-rate") {
                assert!(!expected, "{state:?}: {row}");
                assert_eq!(selected["code"], "pin_unavailable");
                assert_eq!(selected["detail"]["reason"], "project_settings");
                if model.contains("zero-rate") {
                    assert!(selected["message"]
                        .as_str()
                        .unwrap()
                        .contains("could add a charge"));
                    assert_eq!(select(&plain, provider, model).await.0, FrameType::Response);
                } else if matches!(state, PlanState::Ready) {
                    assert_eq!(select(&plain, provider, model).await.0, FrameType::Response);
                }
            } else if provider == PAID || matches!(state, PlanState::Ready) {
                assert!(expected, "{state:?}: {row}");
            } else if matches!(state, PlanState::Busy) {
                assert_eq!(
                    selected["detail"]["reason"], "concurrency_full",
                    "{selected}"
                );
                assert_eq!(selected["detail"]["reset_at_ms"], classes::NOW + 30_000);
            } else if let PlanState::Exhausted {
                can_hold: false,
                reset,
            } = state
            {
                assert!(
                    !expected,
                    "An exhausted plan unexpectedly served {model} in {state:?}: {selected}"
                );
                assert_ne!(
                    selected["detail"]["reason"], "project_settings",
                    "{selected}"
                );
                if let Some(reset) = reset {
                    assert_eq!(selected["detail"]["reset_at_ms"], reset, "{selected}");
                }
            }
        }
    }
}

#[tokio::test]
async fn unreadable_delegated_settings_refuse_search_like_a_pinned_select() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = fixture(PlanState::Ready);
    let daemon = harness.project_daemon().await;
    let caller = harness.bind(reserved(classes::OWNER), Some(PROJECT)).await;
    let (frame, listed) = page(&caller, 20, None).await;
    let (live_frame, live) = select(&caller, PLAN, "fixture-covered-0").await;
    assert_eq!(frame, FrameType::Error, "{listed}");
    assert_eq!(live_frame, FrameType::Error, "{live}");
    assert_eq!(listed["code"], "routing_not_ready");
    assert_eq!(listed["code"], live["code"]);
    assert_eq!(listed["detail"], live["detail"]);
    assert_eq!(listed["detail"]["reason"], "project_settings");
    assert_eq!(daemon.gets(PROJECT), 1);
    let plain = harness.bind(reserved(classes::OWNER), None).await;
    assert_eq!(page(&plain, 20, None).await.0, FrameType::Response);
    let (frame, ordinary) = caller
        .call(
            "route.pinnable_models",
            &json!({"consumer":"mason","query":"fixture"}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{ordinary}");
}

#[tokio::test]
async fn changing_the_project_provider_rule_invalidates_a_cursor_even_if_rows_do_not_change() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = fixture(PlanState::Ready);
    let daemon = harness.project_daemon().await;
    daemon.set(PROJECT, json!({"delegated_providers":[PLAN, PAID]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(PROJECT)).await;
    let (frame, first) = page(&caller, 1, None).await;
    assert_eq!(frame, FrameType::Response, "{first}");
    let cursor = &first["result"]["next_cursor"];
    assert!(cursor.is_string(), "{first}");
    assert_eq!(page(&caller, 1, Some(cursor)).await.0, FrameType::Response);

    daemon.set(
        PROJECT,
        json!({"delegated_providers":[PLAN, PAID, "unused-fixture-provider"]}),
    );
    daemon.changed(PROJECT).await;
    let (frame, outdated) = page(&caller, 1, Some(cursor)).await;
    assert_eq!(frame, FrameType::Error, "{outdated}");
    assert_eq!(outdated["code"], "invalid_request");
    assert_eq!(outdated["detail"]["field"], "cursor");
    let (frame, fresh) = page(&caller, 1, None).await;
    assert_eq!(frame, FrameType::Response, "{fresh}");
    assert_eq!(fresh["result"]["models"], first["result"]["models"]);
    assert_eq!(
        fresh["result"]["catalog_version"],
        first["result"]["catalog_version"]
    );
}
