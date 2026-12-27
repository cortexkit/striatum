use super::*;
use crate::account_quota::{apply_usage_reply, AccountQuotaState};
use cortexkit_claustrum_client::ScopedCredentialListing;
use striatum_core::subscription::free_before_reset::HOUR_MS;

const GROK_PROVIDER: &str = "xai";
const GROK_ROUTE: &str = "xai/grok-4.7";
const SECOND_GROK_LOGIN: &str = "second-grok-login";

fn grok_fact() -> striatum_core::ModelFact {
    let mut fact = kimi_fact();
    fact.provider_id = GROK_PROVIDER.into();
    fact.model_id = "grok-4.7".into();
    fact.cost_per_m_tok_out = Some(20.0);
    fact.input_rate = Some(5.0);
    fact.cache_read_rate = Some(1.0);
    fact
}

fn install_grok(harness: &std::sync::Arc<Harness>) {
    let mut facts = harness.store().get_facts().unwrap();
    facts.push(grok_fact());
    harness.install_facts(&facts);
    harness.edit_config(|config| {
        config["providers"][GROK_PROVIDER] = json!({
            "pin_only":false, "subscription":true,
            "subscription_multiplier":1, "models":["grok-4.7"],
        });
    });
}

fn grok_reading(at: i64, reset: i64, used: f64, short: Option<(i64, f64)>) -> Value {
    let date = crate::account_selection::rfc3339;
    let mut reading = json!({
        "provider":GROK_PROVIDER,"apiProvider":GROK_PROVIDER,"account":"catalog-account-xai-apikey",
        "source":"vault","fetchedAt":date(at),
        "usage":{"primary":{"usedPercent":used,"windowMinutes":10080,"resetsAt":date(reset)}}
    });
    if let Some((reset, used)) = short {
        reading["usage"]["secondary"] =
            json!({"usedPercent":used,"windowMinutes":300,"resetsAt":date(reset)});
    }
    reading
}

fn push(state: &mut AccountQuotaState, at: i64, entry: Value) {
    apply_usage_reply(
        state,
        &serde_json::to_vec(&json!({"result":[entry]})).unwrap(),
        at,
    )
    .unwrap();
}

fn add_second_grok_login(listing: &mut ScopedCredentialListing) {
    let mut second = listing
        .credentials
        .iter()
        .find(|row| row.provider_ids.iter().any(|id| id == GROK_PROVIDER))
        .unwrap()
        .clone();
    second.id = "second-grok-credential".into();
    second.account_id = Some(SECOND_GROK_LOGIN.into());
    listing.credentials.push(second);
}

fn publish_listing(harness: &Harness, listing: &ScopedCredentialListing) {
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    assert!(credentials.apply_listing(listing, KIMI_NOW as u64));
    credentials.set_watch_confirmed(Some(&listing.view));
    let facts = harness.store().get_facts().unwrap();
    credentials.refresh_serving_methods(&Default::default(), &facts, KIMI_NOW, &[]);
}

#[tokio::test]
async fn live_route_select_spends_an_expiring_week_only_with_surplus_quota() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let harness = Harness::new("live-expiring-week");
    let grok = grok_fact();
    let mut chatgpt = kimi_fact();
    chatgpt.provider_id = "openai".into();
    chatgpt.model_id = "gpt-6.1-sol".into();
    chatgpt.cost_per_m_tok_out = Some(10.0);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca"}]);
        config["consumers"]["prefrontal.mason"]["mode"] = json!("demand");
        config["providers"][GROK_PROVIDER] = json!({
            "subscription":true,"subscription_multiplier":1,"models":[grok.model_id],
        });
        config["providers"]["openai"] = json!({
            "subscription":true,"subscription_multiplier":34.5,"models":[chatgpt.model_id],
        });
    });
    harness.install_facts(&[grok, chatgpt]);
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let grok_reset = KIMI_NOW + 29 * HOUR_MS / 2;
    let earlier = KIMI_NOW - 2 * HOUR_MS;
    for (earlier_used, winner) in [(52.0, "openai"), (60.0, GROK_PROVIDER)] {
        let mut state = AccountQuotaState::default();
        push(
            &mut state,
            earlier,
            grok_reading(earlier, grok_reset, earlier_used, None),
        );
        push(
            &mut state,
            KIMI_NOW,
            grok_reading(KIMI_NOW, grok_reset, 60.0, None),
        );
        let date = crate::account_selection::rfc3339;
        push(
            &mut state,
            KIMI_NOW,
            json!({
                "provider":"openai","apiProvider":"openai","account":"catalog-account-openai-apikey",
                "source":"vault","fetchedAt":date(KIMI_NOW),
                "usage":{"primary":{"usedPercent":90.0,"windowMinutes":10080,"resetsAt":date(KIMI_NOW + 48 * HOUR_MS)}}
            }),
        );
        let _pools = crate::subscription_economics::test_pools_with_recent_pace(
            &state,
            Default::default(),
            KIMI_NOW,
        );
        publish_kimi_state(state);
        let (frame, reply) = consumer
            .call(
                "route.select",
                &json!({"consumer":"prefrontal.mason","requirements":{"iq":50},"detail":true}),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        assert_eq!(
            reply["result"]["route"]["provider"], winner,
            "weekly use two hours earlier: {earlier_used}%"
        );
    }
}

#[tokio::test]
async fn live_route_select_only_prices_a_pooled_tier_at_zero_if_both_logins_qualify() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let mut listing = install_key_only_kimi(&harness);
    add_second_grok_login(&mut listing);
    listing.view = "pooled-grok".into();
    publish_listing(&harness, &listing);
    drop(scenario);

    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let reset = KIMI_NOW + 12 * HOUR_MS;
    let earlier = KIMI_NOW - 2 * HOUR_MS;
    for (second_earlier, free) in [(52.0, false), (60.0, true)] {
        let mut state = kimi_state(&listing, false);
        for (at, second_used) in [(earlier, second_earlier), (KIMI_NOW, 60.0)] {
            let first = grok_reading(at, reset, 60.0, None);
            let mut second = grok_reading(at, reset, second_used, None);
            second["account"] = json!(SECOND_GROK_LOGIN);
            let reply = serde_json::to_vec(&json!({"result":[first, second]})).unwrap();
            apply_usage_reply(&mut state, &reply, at).unwrap();
        }
        let _pools = crate::subscription_economics::test_pools_with_recent_pace(
            &state,
            scenario_pools(&fixture),
            KIMI_NOW,
        );
        publish_kimi_state(state);
        let (frame, reply) = consumer.call("route.select", &json!({
            "consumer":"prefrontal.mason","requirements":{"iq":50},"pin":GROK_ROUTE,"detail":true,
        })).await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        let price = &reply["result"]["detail"]["score"]["objective"]["subscriptionPricing"];
        assert_eq!(price["availablePoints"], 80.0, "{price}");
        assert_eq!(
            price["planPressure"].as_f64().unwrap() == 0.0,
            free,
            "{price}"
        );
    }
}

#[tokio::test]
async fn live_route_select_ignores_only_unusable_logins_without_a_reading_for_free_pricing() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let mut listing = install_key_only_kimi(&harness);
    add_second_grok_login(&mut listing);
    drop(scenario);
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let reset = KIMI_NOW + 12 * HOUR_MS;
    for (second_login_state, expected_pressure) in [
        ("active", 12.0 / 168.0 / 0.4_f64.powi(2)),
        ("disabled", 0.0),
    ] {
        listing.credentials.last_mut().unwrap().state = second_login_state.into();
        listing.view = format!("pooled-grok-{second_login_state}");
        publish_listing(&harness, &listing);
        let mut state = kimi_state(&listing, false);
        for at in [KIMI_NOW - 2 * HOUR_MS, KIMI_NOW] {
            push(&mut state, at, grok_reading(at, reset, 60.0, None));
        }
        let _pools = crate::subscription_economics::test_pools_with_recent_pace(
            &state,
            scenario_pools(&fixture),
            KIMI_NOW,
        );
        publish_kimi_state(state);
        let (frame, reply) = consumer.call("route.select", &json!({
            "consumer":"prefrontal.mason","requirements":{"iq":50},"pin":GROK_ROUTE,"detail":true,
        })).await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        let price = &reply["result"]["detail"]["score"]["objective"]["subscriptionPricing"];
        assert_eq!(price["availablePoints"], 40.0, "{price}");
        let pressure = price["planPressure"].as_f64().unwrap();
        assert!(
            (pressure - expected_pressure).abs() < 1e-12,
            "{second_login_state}: {price}"
        );
    }
}

fn candidate<'a>(row: &'a Value, route: &str) -> &'a Value {
    row["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .find(|candidate| candidate["route"] == route)
        .unwrap_or_else(|| panic!("{route} not adequate: {row}"))
}

#[tokio::test]
async fn what_if_explains_an_observed_reset_even_without_enough_pace() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let listing = install_key_only_kimi(&harness);
    drop(scenario);
    let mut state = kimi_state(&listing, false);
    let no_reading = sweep(&harness, &fixture, state.clone()).await;
    assert!(candidate(&no_reading, GROK_ROUTE)
        .get("free_before_reset")
        .is_none());

    push(
        &mut state,
        KIMI_NOW,
        grok_reading(KIMI_NOW, KIMI_NOW + HOUR_MS, 60.0, None),
    );
    let single_reading = sweep(&harness, &fixture, state).await;
    let reset = &candidate(&single_reading, GROK_ROUTE)["free_before_reset"];
    assert_eq!(reset["window"], "primary");
    assert_eq!(reset["plan_is_free"], false);
    assert_eq!(reset["free_before_reset"], false);
    assert!(reset["pace_points_per_hour"].is_null());
}

async fn sweep(
    harness: &std::sync::Arc<Harness>,
    fixture: &Value,
    state: AccountQuotaState,
) -> Value {
    let _pools = crate::subscription_economics::test_pools_with_recent_pace(
        &state,
        scenario_pools(fixture),
        KIMI_NOW,
    );
    publish_kimi_state(state);
    let lookup = kimi_lookup("prefrontal.mason", fixture);
    let base_id = |key| {
        striatum_core::RouteId::with_capacity(
            striatum_core::CapacityId::from_legacy_key(key)
                .unwrap()
                .to_owned_id(),
            None,
        )
    };
    let kimi = base_id(KIMI_ROUTE);
    let grok = base_id(GROK_ROUTE);
    let with_grok = move |workload: &str, iq: f64, routes: &[striatum_core::RouteId<&str>]| {
        let mut prices = lookup(workload, iq, routes);
        if let Some(profile) = prices.profiles.get(&kimi).cloned() {
            prices.profiles.insert(grok.clone(), profile);
        }
        prices
    };
    crate::routing_v1::task_preview_tests::agree_with_profiles(
        harness,
        json!({"consumer":"prefrontal.mason"}),
        &with_grok,
    )
    .await;
    operator(harness)
        .await
        .what_if_with_profiles(
            &json!({"consumer":"prefrontal.mason","iqs":[50]}),
            &with_grok,
        )
        .await
        .unwrap()["results"][0]
        .clone()
}

#[tokio::test]
async fn quota_events_with_reset_jitter_show_pace_in_what_if() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let listing = install_key_only_kimi(&harness);
    harness.edit_config(|config| {
        config["consumers"]["prefrontal.mason"]["mode"] = json!("demand");
    });
    drop(scenario);

    let accounts = std::sync::Arc::new(std::sync::Mutex::new(kimi_state(&listing, false)));
    let minute = 60_000;
    let reset = KIMI_NOW + HOUR_MS;
    let samples = [
        (KIMI_NOW - 75 * minute, reset, 15.0),
        (KIMI_NOW - 30 * minute, reset + 1_000, 18.0),
        (KIMI_NOW, reset + 2_000, 20.0),
    ];
    crate::quota_events::store_test_samples(
        harness.store().clone(),
        accounts.clone(),
        samples
            .into_iter()
            .enumerate()
            .map(|(index, (at, reset, used))| {
                let mut sample = grok_reading(at, reset, used, None);
                sample["epoch"] = json!("grok-epoch");
                sample["seq"] = json!(index + 1);
                (at, sample)
            }),
    );

    let state = accounts.lock().unwrap().clone();
    let row = sweep(&harness, &fixture, state).await;
    let grok = candidate(&row, GROK_ROUTE);
    let price = &grok["free_before_reset"];
    assert_eq!(price["pace_points_per_hour"], 4.0, "{price}");
    assert_eq!(price["free_before_reset"], true);
    assert_eq!(grok["task_pricing"]["finalCostUsd"], 0.0);
}

#[tokio::test]
async fn grok_overtakes_a_cheaper_route_and_free_ties_spend_the_soonest_reset() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let listing = install_key_only_kimi(&harness);
    harness.edit_config(|config| {
        config["consumers"]["prefrontal.mason"]["mode"] = json!("demand");
        config["panels"]["audit"] = json!({"top_k":1,"by":"cost","extra":0,"floor":0});
    });
    drop(scenario);
    let grok_reset = KIMI_NOW + HOUR_MS;
    let old = KIMI_NOW - HOUR_MS;
    for kimi_reset in [None, Some(KIMI_NOW + 2 * HOUR_MS), Some(grok_reset)] {
        let (expected_route, expected_provider) = if kimi_reset == Some(grok_reset) {
            (KIMI_ROUTE, KIMI_PROVIDER)
        } else {
            (GROK_ROUTE, GROK_PROVIDER)
        };
        let mut state = kimi_state(&listing, false);
        for (at, grok_used, kimi_used) in [(old, 15.0, 5.0), (KIMI_NOW, 16.0, 6.0)] {
            push(
                &mut state,
                at,
                grok_reading(at, grok_reset, grok_used, None),
            );
            if at == KIMI_NOW || kimi_reset.is_some() {
                let mut reading = kimi_reading();
                reading["fetchedAt"] = json!(crate::account_selection::rfc3339(at));
                reading["usage"]["primary"]["usedPercent"] = json!(kimi_used);
                if let Some(reset) = kimi_reset {
                    reading["usage"]["primary"]["resetsAt"] =
                        json!(crate::account_selection::rfc3339(reset));
                }
                push(&mut state, at, reading);
            }
        }
        let row = sweep(&harness, &fixture, state.clone()).await;
        let grok = candidate(&row, GROK_ROUTE);
        let kimi = candidate(&row, KIMI_ROUTE);
        let price = &grok["free_before_reset"];
        assert!(
            grok["task_pricing"]["listCostUsd"].as_f64().unwrap()
                > kimi["task_pricing"]["listCostUsd"].as_f64().unwrap()
        );
        assert_eq!(price["window"], "primary");
        assert_eq!(price["pace_points_per_hour"], 1.0);
        assert_eq!(price["hours_to_reset"], 1.0);
        assert_eq!(price["projected_leftover_points"], 83.0);
        assert_eq!(price["free_before_reset"], true);
        assert_eq!(grok["task_pricing"]["finalCostUsd"], 0.0);
        assert_eq!(
            kimi["free_before_reset"]["free_before_reset"],
            kimi_reset.is_some()
        );
        assert_eq!(
            row["pick"]["route"], expected_route,
            "Kimi reset: {kimi_reset:?}; pick: {}; Grok: {grok}; Kimi: {kimi}",
            row["pick"]
        );

        let _pools = crate::subscription_economics::test_pools_with_recent_pace(
            &state,
            scenario_pools(&fixture),
            KIMI_NOW,
        );
        let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
        let (frame, reply) = consumer
            .call(
                "route.select",
                &json!({"consumer":"prefrontal.mason","requirements":{"iq":50}}),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        assert_eq!(
            reply["result"]["route"]["provider"], expected_provider,
            "Kimi reset: {kimi_reset:?}"
        );
        let (frame, panel) = consumer
            .call(
                "route.select_panel",
                &json!({
                    "class":"audit","consumer":"prefrontal.mason","seed":"fixed",
                    "available_routes":[GROK_ROUTE,KIMI_ROUTE],
                }),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{panel}");
        assert_eq!(
            panel["result"]["seats"][0]["answer"]["route"]["provider"], expected_provider,
            "Kimi reset: {kimi_reset:?}; {panel}"
        );
    }
}

#[tokio::test]
async fn what_if_prices_missing_short_corrected_or_non_surplus_pace_and_binding_short_window() {
    let _clock = crate::InjectedClock::set(KIMI_NOW as u64);
    let (harness, scenario, fixture) = setup();
    install_grok(&harness);
    let listing = install_key_only_kimi(&harness);
    harness.edit_config(|config| {
        config["consumers"]["prefrontal.mason"]["mode"] = json!("demand");
    });
    drop(scenario);
    for (label, earlier, latest, hours, short) in [
        ("no weekly reading", None, None, 1, false),
        ("one reading", None, Some(16.0), 1, false),
        (
            "half an hour",
            Some((HOUR_MS / 2, 15.0)),
            Some(16.0),
            1,
            false,
        ),
        (
            "usage corrected down",
            Some((HOUR_MS, 17.0)),
            Some(16.0),
            1,
            false,
        ),
        (
            "exactly 5 points left",
            Some((HOUR_MS, 45.0)),
            Some(70.0),
            1,
            false,
        ),
        (
            "on pace to use the full budget",
            Some((HOUR_MS, 40.0)),
            Some(70.0),
            1,
            false,
        ),
        (
            "more than 24 hours",
            Some((HOUR_MS, 15.0)),
            Some(16.0),
            25,
            false,
        ),
        (
            "binding short window",
            Some((HOUR_MS, 15.0)),
            Some(16.0),
            1,
            true,
        ),
    ] {
        let mut state = kimi_state(&listing, true);
        let reset = KIMI_NOW + hours * HOUR_MS;
        let short_reset = KIMI_NOW + HOUR_MS;
        if let Some((age, used)) = earlier {
            let at = KIMI_NOW - age;
            push(
                &mut state,
                at,
                grok_reading(at, reset, used, short.then_some((short_reset, 60.0))),
            );
        }
        if let Some(used) = latest {
            push(
                &mut state,
                KIMI_NOW,
                grok_reading(KIMI_NOW, reset, used, short.then_some((short_reset, 80.0))),
            );
        }
        let row = sweep(&harness, &fixture, state).await;
        let grok = candidate(&row, GROK_ROUTE);
        let price = &grok["task_pricing"];
        if latest.is_some() {
            assert_eq!(
                grok["free_before_reset"]["free_before_reset"], short,
                "{label}: {grok}"
            );
        } else {
            assert!(grok.get("free_before_reset").is_none(), "{label}: {grok}");
        }
        assert!(
            price["finalCostUsd"].as_f64().unwrap() > 0.0,
            "{label}: {grok}"
        );
        if short {
            assert_eq!(price["weeklyPressure"], 0.0);
            assert_eq!(price["pressure"], price["shortWindowPressure"]);
            assert_eq!(
                grok["free_before_reset"]["binding_short_windows"][0]["projected_leftover_points"],
                0.0
            );
        }
    }
}
