use super::{reserved, setup_for_method, FrameType, ScopedCredentialListing, RUNNER};
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    combined_mode_band_tests::{
        api_plane_for, read_catalog, Sample, ASTRA_CURRENT, SOL_CURRENT, SOL_DATED_AFTER,
        SOL_DATED_BEFORE,
    },
};
use serde_json::{json, Value};

use super::super::conformance_tests::{publish_runner_serves, Route};

const AT_BAND: u64 = 272_000;
const ABOVE_BAND: u64 = AT_BAND + 1;

async fn setup(samples: &[Sample], with_combined: bool) -> Route {
    let (harness, mut credentials) =
        setup_for_method(&["pro_500"], true, true, "apikey", "openai.responses");
    let mut listing = ScopedCredentialListing {
        view: "combined-mode-band-reader".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    };
    for key in &mut listing.credentials {
        key.credential_type = "apikey".into();
    }
    credentials.apply_listing(&listing, crate::now_ms());

    // The current Sol and Astra replies were separate reads. Preserve the
    // first reply's cursor and join the rows and their login declarations.
    let mut reply = samples[0].reply(with_combined);
    for sample in &samples[1..] {
        let next = sample.reply(with_combined);
        reply["models"][sample.route] = next["models"][sample.route].clone();
        reply["login_methods"]
            .as_array_mut()
            .unwrap()
            .extend(next["login_methods"].as_array().unwrap().iter().cloned());
    }
    let models: Vec<_> = samples
        .iter()
        .map(|sample| sample.route.strip_prefix("openai/").unwrap())
        .collect();
    // The captures contain rates only. Complete the rows identically so the
    // worker's tool and runner requirements can be checked in both arms.
    for row in reply["models"].as_object_mut().unwrap().values_mut() {
        row["existence"] = json!("present");
        row["capability.tool_call"] = json!(true);
        row["limit.context"] = json!(1_000_000);
        row["wire.family"] = json!("openai.responses");
    }
    let snapshot = read_catalog(&reply);
    credentials.publish_billing_catalog(
        credentials
            .billing_catalog
            .clone()
            .with_test_catalog(&serde_json::to_vec(&reply).unwrap())
            .with_test_plane(&api_plane_for(&reply)),
    );
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"combined-rates", "entries":[{"provider":"openai", "models":models}]}),
    );
    harness.set_credentials(credentials);
    apply_mapped_catalog(
        harness.store(),
        &snapshot,
        Some(&harness.credentials()),
        None,
    )
    .unwrap();
    harness.edit_config(|config| {
        config["providers"]["openai"] = json!({"subscription":false, "models":models});
        // Metered routes default to pin-only. Admit just the sample models to
        // automatic selection so an unpinned request can compare them.
        for sample in samples {
            config["models"][sample.route] = json!({"elo":1800, "eq":1800, "pin_only":false});
        }
    });
    harness.bind(reserved("tier-owner"), None).await
}

async fn select_price(
    route: &Route,
    pin: Option<&str>,
    expected: &str,
    tier: &str,
    input_tokens: u64,
) -> Value {
    let mut request = json!({
        "consumer":"mason", "requirements":{"iq":30, "input_tokens":input_tokens},
        "service_tier":tier,
    });
    if let Some(pin) = pin {
        request["pin"] = json!(pin);
    }
    let (frame, reply) = route.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Response, "{request}: {reply}");
    let answer = &reply["result"];
    let (provider, model) = expected.split_once('/').unwrap();
    assert_eq!(
        answer["route"],
        json!({"provider":provider, "model":model}),
        "{request}: {reply}"
    );
    assert_eq!(answer["service_tier_chosen"], tier, "{request}: {reply}");
    assert_eq!(answer["price"]["basis"], "metered", "{request}: {reply}");
    answer["price"].clone()
}

fn assert_rates(price: &Value, expected: [f64; 4]) {
    let rates = &price["rates_per_mtok"];
    for (role, expected) in ["input", "output", "cache_read", "cache_write"]
        .into_iter()
        .zip(expected)
    {
        assert_eq!(rates[role].as_f64(), Some(expected), "{role}: {price}");
    }
}

#[tokio::test]
async fn api_key_combined_rates_keep_current_picks_and_tiers_but_change_long_quotes() {
    let _clock = crate::InjectedClock::set(1_797_422_733_981);
    let samples = [SOL_CURRENT, ASTRA_CURRENT];
    let without = setup(&samples, false).await;
    let with = setup(&samples, true).await;

    // Per-million input, output, cache-read and cache-write. Without the
    // combined keys, long nonstandard requests fall back to base mode rates,
    // not to the Standard tier's above-context rates.
    for (tier, long_without, long_with) in [
        (
            "standard",
            [[4.0, 15.0, 0.2, 5.0], [16.0, 60.0, 0.8, 20.0]],
            [[4.0, 15.0, 0.2, 5.0], [16.0, 60.0, 0.8, 20.0]],
        ),
        (
            "fast",
            [[4.0, 20.0, 0.2, 5.0], [16.0, 80.0, 0.8, 20.0]],
            [[8.0, 30.0, 0.4, 10.0], [32.0, 120.0, 1.6, 40.0]],
        ),
        (
            "ultrafast",
            [[6.0, 30.0, 0.3, 7.5], [24.0, 120.0, 1.2, 30.0]],
            [[12.0, 45.0, 0.6, 15.0], [48.0, 180.0, 2.4, 60.0]],
        ),
    ] {
        for (i, sample) in samples.iter().enumerate() {
            let model = sample.route;
            let pin = Some(model);
            let normal = select_price(&without, pin, model, tier, AT_BAND).await;
            assert_eq!(normal, select_price(&with, pin, model, tier, AT_BAND).await);

            let old = select_price(&without, pin, model, tier, ABOVE_BAND).await;
            let new = select_price(&with, pin, model, tier, ABOVE_BAND).await;
            assert_rates(&old, long_without[i]);
            assert_rates(&new, long_with[i]);
            if tier == "standard" {
                assert_eq!(old, new);
                if model == SOL_CURRENT.route {
                    let short = &normal["rates_per_mtok"]["cache_write_ttl"];
                    let long = &new["rates_per_mtok"]["cache_write_ttl"];
                    assert_eq!(short["30m"].as_f64(), Some(2.5));
                    assert_eq!(short["12h"].as_f64(), Some(5.0));
                    assert_eq!(long["30m"].as_f64(), Some(5.0));
                    assert_eq!(long["12h"].as_f64(), Some(10.0));
                }
            } else {
                assert_eq!(normal, old);
                assert!(new["rates_per_mtok"].get("cache_write_ttl").is_none());
            }
        }

        // An unpinned request actually chooses between the two API-key routes.
        let sol = SOL_CURRENT.route;
        assert_eq!(
            select_price(&without, None, sol, tier, AT_BAND).await,
            select_price(&with, None, sol, tier, AT_BAND).await,
        );
        assert_rates(
            &select_price(&without, None, sol, tier, ABOVE_BAND).await,
            long_without[0],
        );
        assert_rates(
            &select_price(&with, None, sol, tier, ABOVE_BAND).await,
            long_with[0],
        );
    }
}

#[tokio::test]
async fn api_key_sol_dated_quotes_change_ultrafast_but_not_standard_or_fast() {
    // The catalog has already resolved each era. Keep the routing clock fixed
    // so the only price changes come from the supplied catalog replies.
    let _clock = crate::InjectedClock::set(1_797_422_733_981);
    let mut standard_and_fast = Vec::new();
    for (sample, resolved_at, base, band) in [
        (
            SOL_DATED_BEFORE,
            1_801_439_999_999_u64,
            [6.0, 30.0, 0.3, 7.5],
            [12.0, 45.0, 0.6, 15.0],
        ),
        (
            SOL_DATED_AFTER,
            1_801_440_000_001,
            [12.0, 60.0, 0.6, 15.0],
            [24.0, 90.0, 1.2, 30.0],
        ),
    ] {
        assert_eq!(sample.reply(true)["resolved_at_ms"], resolved_at);
        let sol = sample.route;
        let samples = [sample];
        let without = setup(&samples, false).await;
        let with = setup(&samples, true).await;
        let mut stable = Vec::new();
        for tier in ["standard", "fast", "ultrafast"] {
            let normal = select_price(&without, None, sol, tier, AT_BAND).await;
            assert_eq!(normal, select_price(&with, None, sol, tier, AT_BAND).await);
            if tier == "ultrafast" {
                assert_rates(&normal, base);
                assert_eq!(
                    normal,
                    select_price(&without, None, sol, tier, ABOVE_BAND).await
                );
                assert_rates(
                    &select_price(&with, None, sol, tier, ABOVE_BAND).await,
                    band,
                );
            } else {
                stable.push(normal);
            }
        }
        standard_and_fast.push(stable);
    }
    assert_eq!(standard_and_fast[0], standard_and_fast[1]);
}
