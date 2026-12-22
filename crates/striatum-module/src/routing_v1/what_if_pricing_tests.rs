use super::*;
use striatum_core::{
    model_router::RouteTaskProfiles,
    subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool},
    task_profile::{ProfileLevel, TaskProfile, TokenVector},
};

#[path = "what_if_free_before_reset_tests.rs"]
mod free_before_reset;

const SCENARIO: &str =
    include_str!("../../../striatum-core/tests/fixtures/overqualification-cost-replay.json");

fn setup(banked: bool) -> (std::sync::Arc<Harness>, impl Drop, Value) {
    let fixture: Value = serde_json::from_str(SCENARIO).unwrap();
    let harness = Harness::new("what-if-pricing");
    let facts: Vec<_> = fixture["models"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(rank, row)| {
            let provider = row["provider"].as_str().unwrap();
            let model = row["model"].as_str().unwrap();
            let mut fact = super::super::conformance_tests::catalog_fact(
                &cortexkit_role_routing_conformance::CatalogModel {
                    provider: provider.into(),
                    model: model.into(),
                    family: None,
                    iq: 100,
                    context_window: 200_000,
                    max_output_tokens: 32_000,
                    tool_calls: true,
                    modalities: vec![],
                    structured_output: false,
                    priced_per_token: true,
                },
                rank,
            );
            fact.scores.elo = row["elo"].as_f64().unwrap();
            fact.scores.eq = 1500.0;
            fact.scores.speed = row["speed"].as_f64().unwrap();
            fact.cost_per_m_tok_out = row["output"].as_f64();
            fact.input_rate = row["input"].as_f64();
            fact.cache_read_rate = row["cache_read"].as_f64();
            fact
        })
        .collect();
    harness.install_facts(&facts);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca"}]);
        for row in fixture["models"].as_array().unwrap() {
            config["providers"][row["provider"].as_str().unwrap()] = json!({
                "pin_only":false, "subscription":true,
                "subscription_multiplier":row["multiplier"], "models":[row["model"]],
            });
        }
    });
    let guard = crate::subscription_economics::test_pools(scenario_pools(&fixture, banked));
    (harness, guard, fixture)
}

fn scenario_pools(
    fixture: &Value,
    banked: bool,
) -> std::collections::HashMap<String, SubscriptionPool> {
    fixture["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let provider = row["provider"].as_str().unwrap();
            (
                provider.into(),
                SubscriptionPool {
                    provider: provider.into(),
                    now_ms: crate::now_ms() as i64,
                    plans: vec![SubscriptionPlan {
                        tier: Some("scenario".into()),
                        plan: None,
                        measured: None,
                        fee_usd: 200.0,
                        accounts: row["used"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|used| QuotaAccount {
                                weekly_used: used.as_f64().unwrap(),
                                weekly_remaining_fraction: 0.5,
                                hours_to_reset: 84.0,
                                short_walled: false,
                                short_windows: vec![],
                                banked_resets: if banked { 2 } else { 0 },
                                banked_expires_at_ms: Some(2_000_000),
                                banked_credit_expiries_ms: vec![],
                                banked_kind_expiries_ms: Vec::new(),
                                scoped_windows: Vec::new(),
                                prepaid_credits: false,
                            })
                            .collect(),
                    }],
                    ..Default::default()
                },
            )
        })
        .collect()
}

fn profiles(consumer: &str, fixture: &Value) -> RouteTaskProfiles {
    let tokens = &fixture["task_tokens"][consumer];
    fixture["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let scale = row["task_scale"]
                .as_f64()
                .or_else(|| row["task_scale"][consumer].as_f64())
                .unwrap();
            (
                format!(
                    "{}/{}",
                    row["provider"].as_str().unwrap(),
                    row["model"].as_str().unwrap()
                ),
                TaskProfile {
                    tokens: TokenVector {
                        fresh_input: tokens["freshInput"].as_f64().unwrap() * scale,
                        cached_read: tokens["cachedRead"].as_f64().unwrap() * scale,
                        output_excluding_reasoning: tokens["outputExcludingReasoning"]
                            .as_f64()
                            .unwrap()
                            * scale,
                        reasoning: tokens["reasoning"].as_f64().unwrap() * scale,
                        ..Default::default()
                    },
                    level: ProfileLevel::OwnCell,
                    task_count: 30,
                    own_task_count: 30,
                    own_weight: 1.0,
                    keeps_tokenizer: true,
                },
            )
        })
        .collect()
}

const KIMI_PROVIDER: &str = "kimi-code-plan-global";
const KIMI_ROUTE: &str = "kimi-code-plan-global/k3.1-pro";
const KIMI_CREDENTIAL: &str = "apikey:kimi-for-coding";
const KIMI_NOW: i64 = 1_795_100_907_000;
const KIMI_PLAN: &str = "kimi-code-plan-global/allegro";

fn kimi_fact() -> striatum_core::ModelFact {
    let mut fact = super::super::conformance_tests::catalog_fact(
        &cortexkit_role_routing_conformance::CatalogModel {
            provider: KIMI_PROVIDER.into(),
            model: "k3.1-pro".into(),
            family: None,
            iq: 100,
            context_window: 200_000,
            max_output_tokens: 32_000,
            tool_calls: true,
            modalities: vec![],
            structured_output: false,
            priced_per_token: true,
        },
        3,
    );
    fact.scores.elo = 1_900.0;
    fact.scores.eq = 1_500.0;
    fact.scores.speed = 100.0;
    fact.cost_per_m_tok_out = Some(5.0);
    fact.input_rate = Some(1.0);
    fact.cache_read_rate = Some(0.1);
    fact.auth_methods = Some(vec!["apikey".into()]);
    fact
}

fn install_key_only_kimi(
    harness: &std::sync::Arc<Harness>,
) -> cortexkit_claustrum_client::ScopedCredentialListing {
    let mut facts = harness.store().get_facts().unwrap();
    facts.push(kimi_fact());
    harness.install_facts(&facts);
    harness.edit_config(|config| {
        config["providers"][KIMI_PROVIDER] = json!({
            "pin_only":false, "subscription":true,
            "subscription_multiplier":20, "models":["k3.1-pro"],
        });
        let owner = fixture::CONSUMER.trim_start_matches("reserved:");
        for consumer in ["prefrontal.mason", "prefrontal.sidekick", "basal.codemode"] {
            config["consumers"][consumer] = json!({"owner":owner});
        }
    });
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap().clone();
    let rows = credentials
        .listed_credentials()
        .iter()
        .cloned()
        .map(|mut row| {
            if row.provider_ids.iter().any(|id| id == KIMI_PROVIDER) {
                row.id = KIMI_CREDENTIAL.into();
                row.account_id = None;
                row.credential_type = "apikey".into();
                row.auth_method = Some("apikey".into());
                row.plan_tier = Some("pro_500".into());
            }
            row
        })
        .collect();
    let listing = cortexkit_claustrum_client::ScopedCredentialListing {
        view: "kimi-key-only".into(),
        credentials: rows,
        ..Default::default()
    };
    credentials.apply_listing(&listing, KIMI_NOW as u64);
    credentials.set_watch_confirmed(Some(&listing.view));
    credentials.refresh_serving_methods(&Default::default(), &facts, KIMI_NOW, &[]);
    drop(shared);
    harness.set_credentials(credentials);
    listing
}

fn kimi_state(
    listing: &cortexkit_claustrum_client::ScopedCredentialListing,
    with_reading: bool,
) -> crate::account_quota::AccountQuotaState {
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_roster_listing(&mut state, listing, KIMI_NOW).unwrap();
    if with_reading {
        crate::account_quota::apply_usage_reply(
            &mut state,
            &serde_json::to_vec(&json!({"result":[kimi_reading()]})).unwrap(),
            KIMI_NOW,
        )
        .unwrap();
    }
    state
}

fn kimi_reading() -> Value {
    let mut reading: Value = serde_json::from_str(
        r#"{"provider":"kimi-for-coding","apiProvider":"kimi-code-plan-global","account":null,"credentialRef":"apikey:kimi-for-coding","source":"vault","usage":{"primary":{"usedPercent":6.21,"resetsAt":"2026-11-19T18:08:27Z","windowMinutes":10080},"secondary":{"usedPercent":0.0,"resetsAt":"2026-11-19T17:08:27Z","windowMinutes":300}}}"#,
    ).unwrap();
    reading["fetchedAt"] = json!(crate::account_selection::rfc3339(KIMI_NOW));
    reading
}

fn publish_kimi_state(state: crate::account_quota::AccountQuotaState) {
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
}

fn kimi_lookup(
    consumer: &str,
    fixture: &Value,
) -> impl Fn(&str, f64, &[striatum_core::ModelFact]) -> crate::select::TaskProfileLookup + Sync {
    let profile_consumer = if consumer == "prefrontal.mason" {
        "mason"
    } else {
        "sidekick"
    };
    let mut profiles = profiles(profile_consumer, fixture);
    let tokens = &fixture["task_tokens"][profile_consumer];
    profiles.insert(
        KIMI_ROUTE.into(),
        TaskProfile {
            tokens: TokenVector {
                fresh_input: tokens["freshInput"].as_f64().unwrap(),
                cached_read: tokens["cachedRead"].as_f64().unwrap(),
                output_excluding_reasoning: tokens["outputExcludingReasoning"].as_f64().unwrap(),
                reasoning: tokens["reasoning"].as_f64().unwrap(),
                ..Default::default()
            },
            level: ProfileLevel::OwnCell,
            task_count: 30,
            own_task_count: 30,
            own_weight: 1.0,
            keeps_tokenizer: true,
        },
    );
    let lookup = move |_: &str, _: f64, facts: &[striatum_core::ModelFact]| {
        crate::select::TaskProfileLookup {
            profiles: facts
                .iter()
                .filter_map(|fact| {
                    profiles
                        .get(&format!("{}/{}", fact.provider_id, fact.model_id))
                        .map(|profile| {
                            (
                                striatum_core::fact_to_route(fact).route_key,
                                profile.clone(),
                            )
                        })
                })
                .collect(),
            providers_without_cache_write_reports: Default::default(),
        }
    };
    lookup
}

async fn kimi_sweep(operator: &Route, consumer: &str, fixture: &Value, iqs: Vec<f64>) -> Value {
    let lookup = kimi_lookup(consumer, fixture);
    let request = json!({"consumer":consumer,"iqs":iqs});
    operator
        .what_if_with_profiles(&request, &lookup)
        .await
        .unwrap()
}

fn route_task_pricing<'a>(answer: &'a Value, index: usize, route: &str) -> &'a Value {
    &answer["results"][index]["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["route"] == route)
        .unwrap_or_else(|| panic!("{route} is not adequate: {}", answer["results"][index]))
        ["task_pricing"]
}

fn route_pressure(answer: &Value, index: usize, route: &str) -> f64 {
    route_task_pricing(answer, index, route)["pressure"]
        .as_f64()
        .unwrap()
}

#[tokio::test]
async fn account_status_and_what_if_use_the_polled_key_only_monthly_window() {
    const SNAPSHOT: &str = include_str!("../../fixtures/synthetic-insula-usage-opencode-go.json");
    let mut snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
    let provider = snapshot["result"][0]["apiProvider"]
        .as_str()
        .unwrap()
        .to_owned();
    let credential = snapshot["result"][0]["credentialRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let now = crate::account_quota::parse_rfc3339_ms("2026-11-27T13:41:27Z").unwrap();
    let _clock = crate::InjectedClock::set(now as u64);
    let harness = Harness::new("key-only-quota");
    let mut fact = kimi_fact();
    fact.provider_id.clone_from(&provider);
    fact.model_id = "muse-spark".into();
    let route_key = format!("{}/{}", fact.provider_id, fact.model_id);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca"}]);
        config["providers"][&provider] = json!({"subscription":true,"models":[fact.model_id]});
        config["consumers"]["prefrontal.mason"] = json!({
            "owner":fixture::CONSUMER.trim_start_matches("reserved:"),"mode":"demand",
        });
    });
    harness.install_facts(std::slice::from_ref(&fact));
    let listing = cortexkit_claustrum_client::ScopedCredentialListing {
        view: "key-only".into(),
        credentials: vec![cortexkit_claustrum_client::ListedCredential {
            id: credential.clone(),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            provider_ids: vec![provider.clone()],
            credential_type: "apikey".into(),
            auth_method: Some("apikey".into()),
            plan_tier: Some("go".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        credentials.apply_listing(&listing, now as u64);
        credentials.set_watch_confirmed(Some(&listing.view));
        credentials.refresh_serving_methods(&Default::default(), &[fact], now, &[]);
    }
    let accounts = crate::ACCOUNT_QUOTA.get().unwrap();
    crate::account_quota::apply_roster_listing(&mut accounts.lock().unwrap(), &listing, now)
        .unwrap();

    let route = operator(&harness).await;
    let status_params = json!({"provider":provider,"account_id":credential});
    let profile_key = route_key.clone();
    let profiles =
        move |_: &str, _: f64, _: &[striatum_core::ModelFact]| crate::select::TaskProfileLookup {
            profiles: [(
                profile_key.clone(),
                TaskProfile {
                    tokens: TokenVector {
                        fresh_input: 1_000.0,
                        output_excluding_reasoning: 500.0,
                        ..Default::default()
                    },
                    level: ProfileLevel::OwnCell,
                    task_count: 30,
                    own_task_count: 30,
                    own_weight: 1.0,
                    keeps_tokenizer: true,
                },
            )]
            .into(),
            providers_without_cache_write_reports: Default::default(),
        };
    let mut statuses = Vec::new();
    let mut pressure = Vec::new();
    for used in [0.0, 80.0, 100.0] {
        snapshot["result"][0]["usage"]["tertiary"]["usedPercent"] = json!(used);
        crate::quota_events::store_test_snapshot(
            harness.store().clone(),
            accounts.clone(),
            serde_json::to_vec(&snapshot).unwrap(),
        )
        .await;
        let (ty, reply) = route.call("route.account_status", &status_params).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        statuses.push(reply["result"].clone());
        if used < 100.0 {
            let pools = crate::subscription_economics::test_account_pools(
                &accounts.lock().unwrap(),
                &Value::Null,
                now,
            );
            let _pools = crate::subscription_economics::test_pools(pools);
            let answer = route
                .what_if_with_profiles(
                    &json!({"consumer":"prefrontal.mason","iqs":[50]}),
                    &profiles,
                )
                .await
                .unwrap();
            pressure.push(
                answer["results"][0]["adequate"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["route"] == route_key)
                    .and_then(|row| row["task_pricing"]["pressure"].as_f64()),
            );
        }
    }
    assert!(
        statuses[0]["limit_state"] == "available"
            && pressure[0].zip(pressure[1]).is_some_and(|(idle, used)| used > idle),
        "expected key headroom and rising pressure from monthly usage alone; status: {}; pressures: {pressure:?}",
        statuses[0]
    );
    assert_eq!(statuses[0]["windows"].as_array().unwrap().len(), 3);
    for (index, (kind, minutes, reset)) in [
        ("five_hour", json!(300), "2026-11-27T17:29:35Z"),
        ("weekly", json!(10080), "2026-11-30T00:00:00Z"),
        ("monthly", Value::Null, "2026-12-22T14:17:08Z"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            statuses[0]["windows"][index],
            json!({
                "kind":kind,"used_percent":0.0,"resets_at":reset,"window_minutes":minutes,
            })
        );
    }
    assert_eq!(statuses[2]["limit_state"], "limited");
    assert_eq!(
        statuses[2]["reason"],
        json!({"code":"within_reserve","window":"monthly"})
    );
    assert_eq!(statuses[2]["windows"][2]["used_percent"], 100.0);
}

fn kimi_join_report() -> Value {
    json!({"latest": [{
        "quota_provider": "kimi-for-coding",
        "plan": KIMI_PLAN,
        "routing_eligible": false,
        "multiplier": 3.60,
        "last_eligible": {
            "day": "2026-11-14",
            "interval_end_ms": crate::account_quota::parse_rfc3339_ms("2026-11-15T00:00:00Z").unwrap(),
            "multiplier": 4.40
        },
        "plan_prices": [{
            "credential_ref": KIMI_CREDENTIAL,
            "monthly_nanos": 99_000_000_000i64,
            "plan": KIMI_PLAN
        }]
    }]})
}

fn kimi_join_pool(
    state: &crate::account_quota::AccountQuotaState,
    report: &Value,
) -> SubscriptionPool {
    crate::subscription_economics::test_account_pools_with_report(
        state,
        report,
        &Value::Null,
        KIMI_NOW,
    )
    .remove(KIMI_PROVIDER)
    .unwrap()
}

#[tokio::test]
async fn kimi_join_mason_what_if_uses_last_eligible_multiplier() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup(false);
    let listing = install_key_only_kimi(&harness);
    harness.edit_config(|config| {
        config["providers"][KIMI_PROVIDER]["subscription_multiplier"] = json!(3.0);
    });
    let state = kimi_state(&listing, true);
    let mut pools = scenario_pools(&fixture, false);
    pools.insert(
        KIMI_PROVIDER.into(),
        kimi_join_pool(&state, &kimi_join_report()),
    );
    drop(scenario);
    let _pools = crate::subscription_economics::test_pools(pools);
    publish_kimi_state(state);
    let operator = operator(&harness).await;
    let answer = kimi_sweep(
        &operator,
        "prefrontal.mason",
        &fixture,
        (50..=70).map(f64::from).collect(),
    )
    .await;
    if std::env::var_os("STRIATUM_KIMI_SWEEP").is_some() {
        let picks: Vec<_> = answer["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|result| &result["pick"]["route"])
            .collect();
        let price = route_task_pricing(&answer, 0, KIMI_ROUTE);
        println!(
            "KIMI_JOIN_SWEEP={}",
            json!({"picks":picks,
            "valueSource":price["valueSource"],"valueMultiplier":price["valueMultiplier"]})
        );
    }
    for index in 0..=20 {
        let price = route_task_pricing(&answer, index, KIMI_ROUTE);
        assert_eq!(price["valueSource"], "astrocyte last eligible 2026-11-14");
        assert_eq!(price["valueMultiplier"], 4.40);
    }
}

#[test]
fn kimi_join_fee_uses_matching_monthly_nanos() {
    let harness = Harness::new("kimi-join-fee");
    let state = kimi_state(&install_key_only_kimi(&harness), true);
    let mut report = kimi_join_report();
    report["latest"][0]["plan_prices"]
        .as_array_mut()
        .unwrap()
        .insert(
            0,
            json!({
                "account_ref": "different-account", "credential_ref": KIMI_CREDENTIAL,
                "monthly_nanos": 123_000_000_000i64, "plan": KIMI_PLAN
            }),
        );
    assert_eq!(kimi_join_pool(&state, &report).plans[0].fee_usd, 99.0);
}

#[test]
fn kimi_join_account_ref_is_authoritative_and_mixed_matches_are_ambiguous() {
    let harness = Harness::new("kimi-join-account");
    let state = kimi_state(&install_key_only_kimi(&harness), true);
    let mut report = kimi_join_report();
    let mut competitor = report["latest"][0].clone();
    competitor["plan"] = json!("different-plan");
    competitor["plan_prices"][0]["plan"] = json!("different-plan");
    competitor["plan_prices"][0]["account_ref"] = json!("different-account");
    report["latest"][0]["plan_prices"][0] = json!({
        "plan": KIMI_PLAN, "account_ref": KIMI_CREDENTIAL, "monthly_nanos": 99_000_000_000i64
    });
    report["latest"].as_array_mut().unwrap().push(competitor);
    let pool = kimi_join_pool(&state, &report);
    assert_eq!(pool.plans[0].plan.as_deref(), Some(KIMI_PLAN));
    assert_eq!(pool.plans[0].fee_usd, 99.0);

    report["latest"][1]["plan_prices"][0]
        .as_object_mut()
        .unwrap()
        .remove("account_ref");
    assert!(kimi_join_pool(&state, &report).plans[0].plan.is_none());
}

#[test]
fn kimi_join_ignores_another_credential() {
    let harness = Harness::new("kimi-join-credential");
    let state = kimi_state(&install_key_only_kimi(&harness), true);
    let mut report = kimi_join_report();
    let matching_row = report["latest"][0].clone();
    report["latest"][0]["plan_prices"][0]["credential_ref"] = json!("apikey:other");
    assert!(kimi_join_pool(&state, &report).plans[0].plan.is_none());

    report["latest"].as_array_mut().unwrap().push(matching_row);
    assert_eq!(
        kimi_join_pool(&state, &report).plans[0].plan.as_deref(),
        Some(KIMI_PLAN)
    );
}

#[tokio::test]
async fn live_route_select_and_what_if_price_kimis_expiring_week_at_zero() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup(false);
    let listing = install_key_only_kimi(&harness);
    let mut state = kimi_state(&listing, false);
    for (at, used) in [(KIMI_NOW - 3_600_000, 5.21), (KIMI_NOW, 6.21)] {
        let mut reading = kimi_reading();
        reading["fetchedAt"] = json!(crate::account_selection::rfc3339(at));
        reading["usage"]["primary"]["usedPercent"] = json!(used);
        crate::account_quota::apply_usage_reply(
            &mut state,
            &serde_json::to_vec(&json!({"result":[reading]})).unwrap(),
            at,
        )
        .unwrap();
    }
    drop(scenario);
    let _pools = crate::subscription_economics::test_pools_with_recent_pace(
        &state,
        scenario_pools(&fixture, false),
        KIMI_NOW,
    );
    publish_kimi_state(state);
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let live_score = async || {
        let (frame, reply) = consumer
            .call(
                "route.select",
                &json!({
                    "consumer":"prefrontal.mason","requirements":{"iq":50},"pin":KIMI_ROUTE
                }),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        let id = reply["result"]["decision_id"].as_str().unwrap();
        rusqlite::Connection::open(harness.store_path())
            .unwrap()
            .query_row(
                "SELECT score_json FROM model_route_decisions WHERE id = ?1",
                [id],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
    };
    let before_sweep = live_score().await;
    let score: Value = serde_json::from_str(&before_sweep).unwrap();
    assert_eq!(score["objective"]["taskPricing"]["finalCostUsd"], 0.0);
    let operator = operator(&harness).await;
    let answer = operator
        .what_if_with_profiles(
            &json!({"consumer":"prefrontal.mason","iqs":[50]}),
            &kimi_lookup("prefrontal.mason", &fixture),
        )
        .await
        .unwrap();
    let kimi = answer["results"][0]["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["route"] == KIMI_ROUTE)
        .unwrap();
    assert_eq!(kimi["task_pricing"]["finalCostUsd"], 0.0);
    assert_eq!(kimi["free_before_reset"]["free_before_reset"], true);
    assert_eq!(kimi["free_before_reset"]["pace_points_per_hour"], 1.0);
    assert_eq!(answer["results"][0]["pick"]["route"], KIMI_ROUTE);
    assert_eq!(live_score().await.as_bytes(), before_sweep.as_bytes());
}

#[tokio::test]
async fn live_route_select_prices_kimis_expiring_week() {
    let now = 1_795_104_000_000; // 2026-11-19 16:00 UTC
    let _clock = crate::InjectedClock::set(now as u64);
    let (harness, scenario, fixture) = setup(false);
    let listing = install_key_only_kimi(&harness);
    let mut state = kimi_state(&listing, false);
    let mut reading = kimi_reading();
    reading["fetchedAt"] = json!(crate::account_selection::rfc3339(now));
    crate::account_quota::apply_usage_reply(
        &mut state,
        &serde_json::to_vec(&json!({"result":[reading]})).unwrap(),
        now,
    )
    .unwrap();
    let mut pools = scenario_pools(&fixture, false);
    pools.extend(crate::subscription_economics::test_account_pools(
        &state,
        &Value::Null,
        now,
    ));
    drop(scenario);
    let _pools = crate::subscription_economics::test_pools(pools);
    publish_kimi_state(state);

    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (frame, reply) = consumer
        .call(
            "route.select",
            &json!({"consumer":"prefrontal.mason","requirements":{"iq":50},"pin":KIMI_ROUTE,"detail":true}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let selection = &reply["result"];
    assert_eq!(selection["route"]["provider"], KIMI_PROVIDER);
    assert_eq!(selection["route"]["model"], "k3.1-pro");
    let price = &selection["detail"]["score"]["objective"]["taskPricing"];
    let pressure = price["pressure"].as_f64().expect("live task pricing");
    assert!(
        (pressure - 0.015).abs() < 0.001,
        "Kimi pressure: {pressure}"
    );
    assert_eq!(price["pressure"], price["weeklyPressure"]);
    assert!(price.get("shortWindowPressure").is_none());
    assert!(price.get("pacing").is_none());
    let stored = super::super::profile_tests::task_pricing(
        &harness,
        selection["decision_id"].as_str().unwrap(),
    );
    assert_eq!(stored, *price);
}

#[tokio::test]
async fn credential_ref_kimi_reading_drives_mason_and_effort_preview_sweeps() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, before_pools, fixture) = setup(false);
    // A low-cost competitor can win while Kimi's quota is under pressure.
    let mut competitor = crate::tests::fact("ollama-cloud", "deepseek-v4-flash:0731");
    competitor.family = Some("deepseek".into());
    competitor.scores = striatum_core::ModelScores {
        elo: 1610.0,
        eq: 1494.2,
        speed: 113.0,
    };
    competitor.context_window = Some(1_000_000.0);
    competitor.cost_tier = Some(0.0);
    competitor.cost_per_m_tok_out = Some(0.28);
    competitor.supports_vision = Some(false);
    harness
        .store()
        .upsert_fact(&competitor, striatum_core::FactSource::Override)
        .unwrap();
    let listing = install_key_only_kimi(&harness);
    let operator = operator(&harness).await;
    let levels: Vec<f64> = (0..=100).map(|level| level as f64).collect();
    publish_kimi_state(kimi_state(&listing, false));
    let mut before = BTreeMap::new();
    for consumer in ["prefrontal.mason", "prefrontal.sidekick", "basal.codemode"] {
        before.insert(
            consumer,
            kimi_sweep(&operator, consumer, &fixture, levels.clone()).await,
        );
    }
    drop(before_pools);

    let after_state = kimi_state(&listing, true);
    let kimi_pool = crate::subscription_economics::test_account_pools(
        &after_state,
        &json!({"prices":[]}),
        KIMI_NOW,
    );
    assert!(kimi_pool.contains_key(KIMI_PROVIDER), "{kimi_pool:?}");
    let account = &kimi_pool[KIMI_PROVIDER].plans[0].accounts[0];
    let weekly_pressure = striatum_core::subscription::plan_pressure(
        account.weekly_remaining_fraction,
        (100.0 - account.weekly_used) / 100.0,
    );
    assert!(
        weekly_pressure > 0.02 && weekly_pressure < 0.021,
        "{weekly_pressure}"
    );
    publish_kimi_state(after_state);
    let mut pools = scenario_pools(&fixture, false);
    pools.extend(kimi_pool);
    let _after_pools = crate::subscription_economics::test_pools(pools);
    let mut changes = Vec::new();
    let mut sweep = Vec::new();
    for (consumer, before) in before {
        let after = kimi_sweep(&operator, consumer, &fixture, levels.clone()).await;
        for (index, level) in levels.iter().enumerate() {
            assert_eq!(route_pressure(&before, index, KIMI_ROUTE), 1.0);
            let pressure = route_pressure(&after, index, KIMI_ROUTE);
            let pricing = route_task_pricing(&after, index, KIMI_ROUTE);
            assert_eq!(pricing["pressure"], pricing["weeklyPressure"]);
            assert!(pricing.get("shortWindowPressure").is_none());
            assert!(
                pressure > 0.0 && pressure < 1.0,
                "{consumer} IQ{level}: {pressure}"
            );
            let before_pick = before["results"][index]["pick"]["route"].clone();
            let after_pick = after["results"][index]["pick"]["route"].clone();
            if before_pick != after_pick {
                changes.push(json!({"consumer":consumer,"level":level,
                    "before":before_pick,"after":after_pick}));
            }
            sweep.push(json!({"consumer":consumer,"level":level,
                "beforePick":before_pick,"afterPick":after_pick,
                "beforePressure":1.0,"afterPressure":pressure}));
        }
    }
    assert!(!changes.is_empty(), "the fixture must expose changed picks");
    if std::env::var_os("STRIATUM_KIMI_SWEEP").is_some() {
        println!(
            "KIMI_CREDENTIAL_REF_SWEEP={}",
            json!({"rows":sweep,"changes":changes})
        );
    }
}

#[tokio::test]
async fn what_if_pricing_patch_reproduces_cost_scaled_after_table_without_live_writes() {
    // A frozen clock preserves the replay's half-week quota horizon for the
    // entire sweep, including the unpatched control after the experiment.
    let _clock = crate::InjectedClock::set(1_000_000);
    let (harness, _pools, fixture) = setup(false);
    let operator = operator(&harness).await;
    let before_rows = rows(&harness);
    let before_config = harness.operator_config();
    let before_files: BTreeMap<_, _> = std::fs::read_dir(harness.store_path().parent().unwrap())
        .unwrap()
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            (path.extension().and_then(|x| x.to_str()) == Some("jsonc"))
                .then(|| (path.clone(), std::fs::read(path).unwrap()))
        })
        .collect();
    let writes = harness.store().account_write_transaction_count_for_test();
    for consumer in ["mason", "sidekick"] {
        let profiles = profiles(consumer, &fixture);
        let lookup = move |_: &str, _: f64, facts: &[striatum_core::ModelFact]| {
            crate::select::TaskProfileLookup {
                profiles: facts
                    .iter()
                    .filter_map(|fact| {
                        profiles
                            .get(&format!("{}/{}", fact.provider_id, fact.model_id))
                            .map(|profile| {
                                (
                                    striatum_core::fact_to_route(fact).route_key,
                                    profile.clone(),
                                )
                            })
                    })
                    .collect(),
                providers_without_cache_write_reports: Default::default(),
            }
        };
        let request = json!({"consumer":consumer,"iqs":[10,20,30,40,50,60,70,80,90,100]});
        let control = operator
            .what_if_with_profiles(&request, &lookup)
            .await
            .unwrap();
        let mut request = request.clone();
        request["pricing_patch"] = json!({"overqualification":"cost_scaled"});
        let after = operator
            .what_if_with_profiles(&request, &lookup)
            .await
            .unwrap();
        for (index, row) in after["results"].as_array().unwrap().iter().enumerate() {
            let expected = if index < 6 && (consumer == "mason" || index > 0) {
                "google/antigravity-gemini-3.8-flash"
            } else {
                "anthropic/claude-opus-5-5"
            };
            assert_eq!(
                row["pick"]["route"],
                expected,
                "{consumer} IQ{}: {row}",
                10 * (index + 1)
            );
            assert_eq!(
                control["results"][index]["pick"]["route"], "anthropic/claude-opus-5-5",
                "{consumer} control: {control}"
            );
        }
        request.as_object_mut().unwrap().remove("pricing_patch");
        assert_eq!(
            control["results"],
            operator
                .what_if_with_profiles(&request, &lookup)
                .await
                .unwrap()["results"]
        );
    }
    assert_eq!(before_rows, rows(&harness));
    assert_eq!(
        writes,
        harness.store().account_write_transaction_count_for_test()
    );
    assert!(
        std::sync::Arc::ptr_eq(&before_config, &harness.operator_config()),
        "preview must not replace the live cache"
    );
    for (path, bytes) in before_files {
        assert_eq!(bytes, std::fs::read(path).unwrap());
    }
}

#[tokio::test]
async fn what_if_banked_capacity_patch_is_provider_scoped_and_does_not_publish() {
    let _clock = crate::InjectedClock::set(1_000_000);
    let (harness, _pools, fixture) = setup(true);
    let operator = operator(&harness).await;
    let profiles = profiles("mason", &fixture);
    let lookup = move |_: &str, _: f64, facts: &[striatum_core::ModelFact]| {
        crate::select::TaskProfileLookup {
            profiles: facts
                .iter()
                .filter_map(|fact| {
                    profiles
                        .get(&format!("{}/{}", fact.provider_id, fact.model_id))
                        .map(|profile| {
                            (
                                striatum_core::fact_to_route(fact).route_key,
                                profile.clone(),
                            )
                        })
                })
                .collect(),
            providers_without_cache_write_reports: Default::default(),
        }
    };
    let before = rows(&harness);
    let live = harness.operator_config();
    let request = json!({"consumer":"mason","iqs":[10]});
    let control = operator
        .what_if_with_profiles(&request, &lookup)
        .await
        .unwrap();
    let mut patched = request.clone();
    patched["pricing_patch"] =
        json!({"overqualification":"cost_scaled", "banked_resets":{"openai":"capacity"}});
    let after = operator
        .what_if_with_profiles(&patched, &lookup)
        .await
        .unwrap();
    let price = |answer: &Value, provider: &str| {
        answer["results"][0]["adequate"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["route"].as_str().unwrap().starts_with(provider))
            .unwrap()["cost_usd"]
            .as_f64()
            .unwrap_or_else(|| panic!("missing task dollars: {answer}"))
    };
    assert!(price(&after, "openai/") < price(&control, "openai/"));
    assert_eq!(price(&after, "anthropic/"), price(&control, "anthropic/"));
    assert_eq!(after["results"][0]["pick"]["route"], "openai/gpt-6.1-sol");
    assert_eq!(
        control["results"],
        operator
            .what_if_with_profiles(&request, &lookup)
            .await
            .unwrap()["results"]
    );
    assert_eq!(before, rows(&harness));
    assert!(std::sync::Arc::ptr_eq(&live, &harness.operator_config()));
    assert!(!harness
        .operator_config()
        .pricing()
        .banked_resets_capacity
        .contains("openai"));
}

/// Task prices follow the iq band, so the cheapest adequate model can change at
/// every tenth point, and one band has no profile for one model.
#[tokio::test]
async fn task_preview_agrees_when_prices_change_by_iq_band() {
    let _clock = crate::InjectedClock::set(1_000_000);
    let (harness, _pools, fixture) = setup(false);
    for consumer in ["mason", "sidekick"] {
        let profiles = profiles(consumer, &fixture);
        let missing = profiles.keys().min().unwrap().clone();
        let lookup = move |_: &str, iq: f64, facts: &[striatum_core::ModelFact]| {
            let band = usize::from(striatum_core::task_profile::iq_bucket(iq).unwrap());
            crate::select::TaskProfileLookup {
                profiles: facts
                    .iter()
                    .enumerate()
                    .filter_map(|(at, fact)| {
                        let key = format!("{}/{}", fact.provider_id, fact.model_id);
                        let mut profile = profiles
                            .get(&key)
                            .filter(|_| band != 3 || key != missing)?
                            .clone();
                        let scale = 1.0 + ((band + at) * 7 % 5) as f64 * 3.0;
                        profile.tokens.fresh_input *= scale;
                        profile.tokens.output_excluding_reasoning *= scale;
                        Some((striatum_core::fact_to_route(fact).route_key, profile))
                    })
                    .collect(),
                providers_without_cache_write_reports: Default::default(),
            }
        };
        for patch in [json!({}), json!({"overqualification":"cost_scaled"})] {
            let rows = crate::routing_v1::task_preview_tests::agree_with_profiles(
                &harness,
                json!({"consumer":consumer, "pricing_patch":patch}),
                &lookup,
            )
            .await;
            assert!(crate::routing_v1::task_preview_tests::distinct(&rows) > 1);
        }
    }
}
