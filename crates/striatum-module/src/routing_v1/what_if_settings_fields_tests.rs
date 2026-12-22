//! `quality_at_100` and `automatic_for` through the real `route.select`,
//! `route.what_if`, `route.consumer_models` and panel handlers.

use super::*;

const STRONG: &str = "example-provider/model-a";
const MIDDLE: &str = "example-subscription/model-c";

fn near(value: &Value, expected: f64) {
    let actual = value.as_f64().unwrap_or_else(|| panic!("{value}"));
    assert!(
        (actual - expected).abs() < 0.001,
        "expected {expected}, got {actual}"
    );
}

fn grade(harness: &Harness) {
    harness.edit_config(|config| {
        for (route, elo) in [
            (STRONG, 2300),
            (MIDDLE, 2000),
            ("example-provider/model-b", 1100),
            ("example-subscription/model-d", 1100),
        ] {
            config["models"][route]["elo"] = json!(elo);
        }
    });
}

fn routes(row: &Value) -> Vec<&str> {
    let mut routes: Vec<_> = row["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .map(|candidate| candidate["route"].as_str().unwrap())
        .collect();
    routes.sort_unstable();
    routes
}

#[tokio::test]
async fn quality_at_100_moves_the_bar_in_previews_live_picks_and_their_records() {
    let (harness, consumer) = configured().await;
    grade(&harness);
    let operator = operator(&harness).await;
    let request = json!({"consumer": fixture::SUMMARY, "requirements": {"iq": 100}});
    let decide = |reply: (FrameType, Value)| {
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        let decision = harness
            .store()
            .get_decision_by_id(reply.1["result"]["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let score: Value = serde_json::from_str(&decision.score_json).unwrap();
        (
            decision.selected_route_key.unwrap(),
            score,
            decision.anchor_version,
        )
    };

    let before = evaluate(&operator, json!({"iqs": [50, 100]})).await;
    let rows = before["results"].as_array().unwrap();
    assert!(rows.iter().all(|row| row.get("quality_scale").is_none()));
    near(&rows[0]["bar"]["elo"], 1_804.543);
    near(&rows[1]["bar"]["elo"], 2_300.0);
    assert_eq!(routes(&rows[1]), [STRONG]);
    let (route, score, anchor) = decide(consumer.call("route.select", &request).await);
    assert_eq!(route, STRONG);
    assert!(score.get("qualityScale").is_none(), "{score}");

    harness.edit_config(|config| config["quality_at_100"] = json!(2000));
    let after = evaluate(&operator, json!({"iqs": [50, 100]})).await;
    for (row, bar) in after["results"]
        .as_array()
        .unwrap()
        .iter()
        .zip([1_569.168, 2_000.0])
    {
        near(&row["bar"]["elo"], bar);
        assert_eq!(row["top_routable"], rows[0]["top_routable"]);
        assert_eq!(row["top_routable"]["elo"], 2300.0);
        assert_eq!(row["quality_scale"]["elo"], 2000.0);
        assert_eq!(row["quality_scale"]["eq"], row["top_routable"]["eq"]);
        assert_eq!(routes(row), [STRONG, MIDDLE]);
    }
    let (route, score, changed_anchor) = decide(consumer.call("route.select", &request).await);
    assert_eq!(route, after["results"][1]["pick"]["route"]);
    near(&score["metrics"]["elo"]["target"], 2_000.0);
    assert_eq!(score["qualityScale"]["elo"], 2000.0);
    assert_eq!(score["qualityScale"]["demandExponent"], 0.35);
    assert_eq!(anchor, changed_anchor);
}

#[tokio::test]
async fn a_refused_decision_records_the_scale_its_bar_was_drawn_on() {
    let (harness, consumer) = configured().await;
    grade(&harness);
    harness.edit_config(|config| {
        config["quality_at_100"] = json!(2000);
        config["consumers"][fixture::SUMMARY]["below_bar"] = json!("refuse");
        for route in [STRONG, MIDDLE] {
            config["models"][route]["not_for"] = json!([fixture::SUMMARY]);
        }
        config["models"]["example-provider/model-b"]["elo"] = json!(2300);
    });
    // The one strong route left is out of quota but still sets the bar, so the
    // weak one is below it.
    harness
        .store()
        .update_route_state(
            "example-provider/model-b",
            "example-provider/model-b",
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some(crate::now_ms() as f64 + 3_600_000.0),
                observed_at_ms: Some(crate::now_ms() as i64),
                wall_class: Some(striatum_core::RouteWallClass::Quota),
                last_error: Some("quota exhausted".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let (ty, reply) = consumer
        .call(
            "route.select",
            &json!({"consumer": fixture::SUMMARY, "requirements": {"iq": 100}, "hold_wait_max_s": 0}),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    let score: String = Connection::open(harness.store_path())
        .unwrap()
        .query_row(
            "SELECT score_json FROM model_route_decisions WHERE selected_route_key IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let score: Value = serde_json::from_str(&score).unwrap();
    assert_eq!(score["qualityScale"]["elo"], 2000.0, "{reply}: {score}");
}

#[tokio::test]
async fn automatic_for_opens_a_paid_provider_to_the_named_task_only() {
    // `null` leaves the built-in rule for pay-per-use keys in charge.
    for pin_only in [Value::Null, json!(true)] {
        let (harness, consumer) = configured().await;
        let set = |automatic_for: Option<Value>| {
            harness.edit_config(|config| {
                config["consumers"]["example_later"] =
                    json!({"owner": fixture::CONSUMER.trim_start_matches("reserved:")});
                config["providers"]["example-subscription"]["not_for"] =
                    json!([fixture::SUMMARY, "example_later"]);
                let mut rules = json!({});
                if !pin_only.is_null() {
                    rules["pin_only"] = pin_only.clone();
                }
                if let Some(names) = &automatic_for {
                    rules["automatic_for"] = names.clone();
                }
                config["providers"]["example-provider"] = rules;
            });
        };
        let select = |name: &str, pin: bool| {
            let mut request = json!({"consumer": name, "requirements": {"iq": 0}});
            if pin {
                request["pin"] = json!(STRONG);
            }
            request
        };
        set(None);
        let (ty, reply) = consumer
            .call("route.select", &select(fixture::SUMMARY, false))
            .await;
        assert_eq!(ty, FrameType::Error, "{pin_only}: {reply}");

        set(Some(json!([fixture::SUMMARY])));
        let (ty, live) = consumer
            .call("route.select", &select(fixture::SUMMARY, false))
            .await;
        assert_eq!(ty, FrameType::Response, "{pin_only}: {live}");
        let picked = &live["result"]["route"];
        assert_eq!(picked["provider"], "example-provider");
        let operator = operator(&harness).await;
        let preview = evaluate(&operator, json!({"iqs": [0]})).await;
        assert_eq!(
            preview["results"][0]["pick"]["route"],
            format!("example-provider/{}", picked["model"].as_str().unwrap())
        );
        // A task installed later still has to name the paid model.
        let (ty, reply) = consumer
            .call("route.select", &select("example_later", false))
            .await;
        assert_eq!(ty, FrameType::Error, "{pin_only}: {reply}");
        let (ty, reply) = consumer
            .call("route.select", &select("example_later", true))
            .await;
        assert_eq!(ty, FrameType::Response, "{pin_only}: {reply}");
        let later = evaluate(&operator, json!({"consumer": "example_later", "iqs": [0]})).await;
        let row = &later["results"][0];
        assert_eq!(row["pick"], Value::Null, "{later}");
        let setting = if pin_only.is_null() {
            "built_in"
        } else {
            "/providers/example-provider/pin_only"
        };
        assert!(row["excluded"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["route"] == STRONG && entry["setting"] == setting));
        // The same change as a preview patch on one model.
        let patched = evaluate(
            &operator,
            json!({"consumer": "example_later", "iqs": [0], "policy_patch": {"models": {
                "example-provider/model-b": {"automatic_for": ["example_later"]}
            }}}),
        )
        .await;
        assert_eq!(
            patched["results"][0]["pick"]["route"], "example-provider/model-b",
            "{patched}"
        );
    }
}

#[tokio::test]
async fn a_lifted_subscription_route_is_listed_with_its_subscription() {
    let (harness, consumer) = configured().await;
    harness.edit_config(|config| {
        config["providers"]["example-subscription"] =
            json!({"pin_only": true, "subscription": true, "automatic_for": [fixture::SUMMARY]});
    });
    let (ty, reply) = consumer
        .call(
            "route.consumer_models",
            &json!({"consumer": fixture::SUMMARY}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let models = reply["result"]["models"].as_array().unwrap();
    let entry = models
        .iter()
        .find(|entry| entry["provider"] == "example-subscription")
        .unwrap();
    assert_eq!(entry["excluded"], false, "{entry}");
    assert_eq!(entry["billing"], "subscription", "{entry}");
}

#[tokio::test]
async fn panels_seat_a_pin_only_provider_when_automatic_for_names_the_caller() {
    let (harness, _, _) = panel_harness().await;
    let operator = operator(&harness).await;
    for (rules, seats) in [
        (json!({"pin_only": true}), 0),
        (
            json!({"pin_only": true, "automatic_for": ["example-other"]}),
            0,
        ),
        (
            json!({"pin_only": true, "automatic_for": [fixture::SUMMARY]}),
            3,
        ),
    ] {
        harness.edit_config(|config| config["providers"]["example-provider"] = rules.clone());
        let preview =
            dry_panels(&operator, json!({"class": "audit", "seed": "s"}), json!({})).await;
        assert_eq!(
            dry_seats(&preview["panels"][0]).len(),
            seats,
            "{rules}: {preview}"
        );
    }
}
