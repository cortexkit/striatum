use super::super::super::conformance_tests::Route;
use super::*;
use striatum_core::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};

const FIRST_RESET: u64 = RECOVERY_NOW + 1_800_000;
const RETRY_HINT: u64 = RECOVERY_NOW + 900_000;

async fn recovery_fixture(accounts: &[&str]) -> (std::sync::Arc<Harness>, Route) {
    let (harness, route) = configured().await;
    let mut catalog = fixture::catalog();
    let template = catalog.accounts[0].clone();
    catalog
        .accounts
        .retain(|account| account.provider != fixture::SUBSCRIPTION_PROVIDER);
    for &name in accounts {
        let mut account = template.clone();
        account.account_id = name.into();
        account.credential_id = format!("credential-{name}");
        catalog.accounts.push(account);
    }
    install_catalog(&harness, &catalog);
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["below_bar"] = json!("refuse");
    });
    for mut fact in harness.store().get_facts().unwrap() {
        fact.scores.elo = if fact_to_route(&fact).route_key == ACCOUNT_ROUTE {
            2000.0
        } else {
            400.0
        };
        harness
            .store()
            .upsert_fact(
                &fact,
                striatum_core::route_state_store::FactSource::Override,
            )
            .unwrap();
    }
    (harness, route)
}

async fn reserve_fixture() -> (std::sync::Arc<Harness>, Route, impl Drop) {
    let (harness, route) = recovery_fixture(&["quartz", "agate", "flint"]).await;
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["keep_free_percent"] = json!(30);
    });
    let accounts = [(100.0, true), (100.0, true), (90.0, false)]
        .into_iter()
        .map(|(weekly_used, short_walled)| QuotaAccount {
            weekly_used,
            weekly_remaining_fraction: 1.0,
            hours_to_reset: 1.0,
            short_walled,
            short_windows: vec![],
            scoped_windows: vec![],
            banked_resets: 0,
            banked_expires_at_ms: None,
            banked_credit_expiries_ms: vec![],
            banked_kind_expiries_ms: vec![],
            prepaid_credits: false,
        })
        .collect();
    let provider = fixture::SUBSCRIPTION_PROVIDER;
    let pools = crate::subscription_economics::test_pools(HashMap::from([(
        provider.into(),
        SubscriptionPool {
            provider: provider.into(),
            now_ms: RECOVERY_NOW as i64,
            plans: vec![SubscriptionPlan {
                tier: None,
                plan: None,
                measured: None,
                fee_usd: 200.0,
                accounts,
            }],
            ..Default::default()
        },
    )]));
    (harness, route, pools)
}

fn set_account_resets(reserve_reset: Option<u64>) {
    let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    let mut count = 0;
    for reading in state.readings.readings.values_mut() {
        let (short_used, short_reset, weekly_used, weekly_reset) =
            match reading.entry["account"].as_str() {
                Some("quartz") => (100.0, ACCOUNT_RESET, 100.0, FIRST_RESET + 600_000),
                Some("agate") => (100.0, ACCOUNT_RESET, 100.0, FIRST_RESET + 300_000),
                Some("flint") => (10.0, ACCOUNT_RESET, 90.0, reserve_reset.unwrap_or_default()),
                _ => continue,
            };
        count += 1;
        reading.received_at_ms = RECOVERY_NOW as i64;
        reading.entry["fetchedAt"] = json!(crate::account_selection::rfc3339(RECOVERY_NOW as i64));
        for (window, used, reset) in [
            ("primary", short_used, short_reset),
            ("secondary", weekly_used, weekly_reset),
        ] {
            let window = reading.entry["usage"][window].as_object_mut().unwrap();
            window.insert("usedPercent".into(), json!(used));
            if reserve_reset.is_some() {
                window.insert(
                    "resetsAt".into(),
                    json!(crate::account_selection::rfc3339(reset as i64)),
                );
            } else {
                window.remove("resetsAt");
            }
        }
    }
    assert_eq!(count, 3);
}

async fn refusal_with_routes(route: &Route, available: &[&str]) -> Value {
    let (frame, reply) = route
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY, "requirements":{"iq":100},
                "available_routes":available, "hold_wait_max_s":0}),
        )
        .await;
    assert_eq!(frame, subc_protocol::FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    reply
}

async fn refusal(route: &Route) -> Value {
    let reply = refusal_with_routes(route, &[ACCOUNT_ROUTE, WALL_ROUTE]).await;
    assert_eq!(reply["detail"]["reason"], "all_inadequate", "{reply}");
    reply
}

fn adequate_route<'a>(refusal: &'a Value, cause: &str) -> &'a Value {
    let group = refusal["detail"]["blockingCauses"]
        .as_array()
        .unwrap()
        .iter()
        .find(|group| group["reason"] == cause)
        .unwrap_or_else(|| panic!("missing {cause}: {refusal}"));
    let routes = group["adequateRoutes"].as_array().unwrap();
    assert_eq!(routes.len(), 1, "{refusal}");
    assert_eq!(routes[0]["routeKey"], ACCOUNT_ROUTE, "{refusal}");
    &routes[0]
}

fn assert_known_reset(reply: &Value, reset: u64) {
    assert_eq!(
        (
            adequate_route(reply, "subscription_reserve")["resetAtMs"].as_f64(),
            reply["detail"]["reset_at_ms"].as_u64(),
        ),
        (Some(reset as f64), Some(RETRY_HINT)),
        "expected the actual account reset and the capped retry hint"
    );
}

#[tokio::test]
async fn all_inadequate_reports_the_first_account_reset_and_a_capped_retry() {
    let _clock = crate::InjectedClock::set(RECOVERY_NOW);
    let (harness, route, _pools) = reserve_fixture().await;
    set_account_resets(Some(FIRST_RESET));
    assert_known_reset(&refusal(&route).await, FIRST_RESET);

    let credential_id = "credential-agate";
    let fingerprint = match harness
        .credentials()
        .lock()
        .unwrap()
        .listing_fingerprint(credential_id)
    {
        crate::broca_credentials::ListingLookup::Listed(fingerprint) => fingerprint,
        _ => panic!("fixture credential must be listed"),
    };
    harness
        .store()
        .record_account_eligibility(&striatum_store::AccountEligibilityFact {
            provider: fixture::SUBSCRIPTION_PROVIDER.into(),
            credential_id: credential_id.into(),
            model: String::new(),
            listing_fingerprint: Some(fingerprint),
            code: "ineligible".into(),
            observed_at: RECOVERY_NOW as i64,
        })
        .unwrap();
    // The account "quartz" gets room when the later of its two full windows
    // resets, which is before "flint" is back under its keep-free line.
    set_account_resets(Some(FIRST_RESET + 1_800_000));
    assert_known_reset(&refusal(&route).await, FIRST_RESET + 600_000);
}

#[tokio::test]
async fn all_inadequate_omits_account_times_until_a_reset_is_known() {
    let _clock = crate::InjectedClock::set(RECOVERY_NOW);
    let (_harness, route, _pools) = reserve_fixture().await;
    set_account_resets(None);
    let reply = refusal(&route).await;
    assert!(adequate_route(&reply, "subscription_reserve")
        .get("resetAtMs")
        .is_none());
    assert!(reply["detail"].get("reset_at_ms").is_none());

    set_account_resets(Some(FIRST_RESET));
    assert_known_reset(&refusal(&route).await, FIRST_RESET);
}

#[tokio::test]
async fn all_inadequate_omits_account_times_while_the_route_is_switched_off() {
    let _clock = crate::InjectedClock::set(RECOVERY_NOW);
    let (harness, route, _pools) = reserve_fixture().await;
    set_account_resets(Some(FIRST_RESET));
    harness.edit_config(|config| config["models"][ACCOUNT_ROUTE]["pin_only"] = json!(true));
    let reply = refusal_with_routes(&route, &[ACCOUNT_ROUTE]).await;
    assert!(adequate_route(&reply, "excluded_by_operator")
        .get("resetAtMs")
        .is_none());
    assert!(reply["detail"].get("reset_at_ms").is_none());

    harness.edit_config(|config| config["models"][ACCOUNT_ROUTE]["pin_only"] = json!(false));
    assert_known_reset(&refusal(&route).await, FIRST_RESET);
}

const SHORT_PAUSE: u64 = RECOVERY_NOW + 20_000;
const FAR_RESET: u64 = RECOVERY_NOW + 2 * 86_400_000;

async fn mixed_recovery_refusal(available: &[&str], route_cooldown: bool) -> Value {
    let _clock = crate::InjectedClock::set(RECOVERY_NOW);
    let (harness, route) = recovery_fixture(&["jasper", "onyx"]).await;
    {
        let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        let reading = state
            .readings
            .readings
            .values_mut()
            .find(|reading| reading.entry["account"] == "jasper")
            .unwrap();
        reading.entry["usage"]["secondary"]["usedPercent"] = json!(100.0);
        reading.entry["usage"]["secondary"]["resetsAt"] =
            json!(crate::account_selection::rfc3339(FAR_RESET as i64));
    }
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: fixture::SUBSCRIPTION_PROVIDER.into(),
            credential_id: "credential-onyx".into(),
            model: ACCOUNT_ROUTE.split_once('/').unwrap().1.into(),
            until_ms: SHORT_PAUSE as i64,
            decision_id: String::new(),
            recorded_at: RECOVERY_NOW as i64,
        })
        .unwrap();
    if route_cooldown {
        // A shorter model-level cooldown exposes the scoring refusal without
        // delaying the first account that can serve after its pause.
        recovery_wall(&harness, ACCOUNT_ROUTE, RECOVERY_NOW + 5_000);
    }
    refusal_with_routes(&route, available).await
}

#[tokio::test]
async fn accounts_blocked_retries_at_the_short_pause_not_the_far_quota_reset() {
    let reply = mixed_recovery_refusal(&[ACCOUNT_ROUTE], false).await;
    assert_eq!(reply["detail"]["reason"], "accounts_blocked", "{reply}");
    assert_eq!(reply["detail"]["reset_at_ms"], SHORT_PAUSE, "{reply}");
}

#[tokio::test]
async fn all_inadequate_retries_at_the_short_pause_not_the_far_quota_reset() {
    let reply = mixed_recovery_refusal(&[ACCOUNT_ROUTE, WALL_ROUTE], true).await;
    assert_eq!(reply["detail"]["reason"], "all_inadequate", "{reply}");
    assert_eq!(reply["detail"]["reset_at_ms"], SHORT_PAUSE, "{reply}");
    assert!(adequate_route(&reply, "not_available")
        .get("resetAtMs")
        .is_none());
}
