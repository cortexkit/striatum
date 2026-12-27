//! A paid key that a person allowed takes a job only when no plan can do it:
//! not while a plan's model pauses for a moment, and not where a plan has only
//! models that the catalog keeps from this kind of work.

use super::new_customer_tests::{computer_with, customer, Customer, METERED, NOW, PLAN_BY_METHOD};
use super::*;
use striatum_core::{RouteStateUpdate, RouteWallClass};

const LOOKUP: &str = "prefrontal.sidekick";
const KEY: &str = "openai/gpt-6-luna";
const PLAN: &str = "kimi-code-plan-global";
const SMALL: &str = "kimi-code-plan-global/k3";
const ALLOWED: &str = r#"{"providers": {"openai": {"pin_only": false}}}"#;
const PAUSE_MS: u64 = 5_000;

/// Its plan has a small model for lookups.
fn kimi(settings: &'static str) -> Arc<Harness> {
    let customer = Customer {
        allows_paid_key: settings,
        ..customer("Kimi", PLAN, "apikey", PLAN, PLAN_BY_METHOD)
    };
    computer_with(&customer, |catalog| {
        let start = format!("{PLAN}/");
        for (key, row) in catalog["models"].as_object_mut().unwrap() {
            if key.starts_with(&start) {
                row["workload.lookup.excluded"] = json!(key != SMALL);
            }
        }
    })
}

/// The catalog keeps every model of its plan from lookups.
fn google(settings: &'static str, edit: impl FnOnce(&mut Value)) -> Arc<Harness> {
    let unknown = (
        cortexkit_claustrum_client::ChargeBasis::Unknown,
        cortexkit_claustrum_client::ChargeBasisSource::Unknown,
    );
    let customer = Customer {
        allows_paid_key: settings,
        ..customer("Google", "google", "antigravity", "google", unknown)
    };
    computer_with(&customer, edit)
}

fn wall(class: RouteWallClass, until: u64) -> RouteStateUpdate {
    let until = Some(until as f64);
    let quota = matches!(class, RouteWallClass::Quota);
    RouteStateUpdate {
        observed_at_ms: Some(NOW as i64),
        unscoped_wall: true,
        wall_class: Some(class),
        provider_retry: true,
        cooldown_until: until.filter(|_| !quota),
        quota_exhausted_until: until.filter(|_| quota),
        ..Default::default()
    }
}

/// Close every model of one provider, or one model.
fn close(harness: &Harness, models: &str, class: RouteWallClass) {
    let update = wall(class, NOW + PAUSE_MS);
    let store = harness.store();
    let mut closed = 0;
    for fact in store.get_facts().unwrap() {
        let route = striatum_core::fact_route_keys(&fact);
        if route.id.legacy_route_key() == models || fact.provider_id == models {
            store
                .update_route_state(
                    &route.id.legacy_route_key(),
                    &route.id.capacity().legacy_capacity_key(),
                    &update,
                )
                .unwrap();
            closed += 1;
        }
    }
    assert!(closed > 0, "{models}");
    store.reload_account_state_for_test().unwrap();
}

/// The model that a lookup gets, or the refusal. The preview and the settings
/// page's simulation must say the same.
async fn look_up(harness: &Arc<Harness>, extra: Value) -> Result<(String, Value), Value> {
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let mut request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}, "detail": true});
    let named = !extra.as_object().unwrap().is_empty();
    request
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let (frame, reply) = caller.call("route.select", &request).await;
    let answer = if frame == FrameType::Response {
        let route = &reply["result"]["route"];
        let text = |field: &str| route[field].as_str().unwrap().to_owned();
        Ok((
            format!("{}/{}", text("provider"), text("model")),
            reply["result"]["detail"].clone(),
        ))
    } else {
        Err(reply)
    };
    if named {
        return answer;
    }
    let person = harness.bind(json!({"kind": "direct"}), None).await;
    let sweep = json!({"consumer": LOOKUP, "iqs": [30, 0, 60, 90, 100]});
    let (frame, preview) = person.call("route.what_if", &sweep).await;
    assert_eq!(frame, FrameType::Response, "{preview}");
    let row = &preview["result"]["results"][0];
    let (_, page) = person.call("route.settings_page", &json!({})).await;
    let simulate = json!({"base": page["result"]["base"], "edits": [], "task": LOOKUP,
        "iq": 30, "eq": 0});
    let (frame, simulated) = person.call("route.settings_simulate", &simulate).await;
    assert_eq!(frame, FrameType::Response, "{simulated}");
    let simulated = &simulated["result"]["pick"];
    match &answer {
        Ok((model, detail)) => {
            let route = row["pick"]["route"].as_str().unwrap();
            assert!(route.starts_with(model.as_str()), "{model}: {row}");
            assert_eq!(simulated["model"], *model);
            assert_eq!(
                row["pick"]["workload_mark_lifted"],
                detail["reasoning"]["workload_mark_lifted"]
            );
        }
        Err(refusal) => {
            assert!(row["pick"].is_null(), "{refusal} / {row}");
            assert!(simulated.is_null(), "{refusal} / {simulated}");
            assert_eq!(row["refusal"]["code"], refusal["code"], "{row}");
        }
    }
    answer
}

async fn model(harness: &Arc<Harness>) -> String {
    look_up(harness, json!({})).await.unwrap().0
}

async fn waits(harness: &Arc<Harness>) {
    let refused = look_up(harness, json!({})).await.unwrap_err();
    assert_eq!(refused["code"], "no_route", "{refused}");
    assert_eq!(
        refused["detail"]["reset_at_ms"],
        NOW + PAUSE_MS,
        "{refused}"
    );
}

/// Start a run on the model that a lookup gets, which must be this one.
async fn start_run(harness: &Arc<Harness>, model: &str) {
    let (provider, model) = model.split_once('/').unwrap();
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}});
    let (_, selected) = caller.call("route.select", &request).await;
    assert_eq!(selected["result"]["route"]["model"], model, "{selected}");
    let runner = harness.bind(reserved("broca"), None).await;
    let admission = json!({
        "provider": provider, "model": model, "conversation_key": "example-run",
        "decision_id": selected["result"]["decision_id"], "admission_id": "example-run",
    });
    let (frame, admitted) = runner.call("route.account_for", &admission).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
}

#[tokio::test]
async fn a_plans_paused_model_is_waited_for_instead_of_a_paid_key() {
    for login_pauses in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let harness = kimi(ALLOWED);
        assert_eq!(model(&harness).await, SMALL);
        if login_pauses {
            start_run(&harness, SMALL).await;
            let runner = harness.bind(reserved("broca"), None).await;
            let overloaded = json!({"kind": "transient_backoff", "event_id": "overloaded",
                "admission_id": "example-run", "retry_at_ms": NOW + PAUSE_MS});
            let (frame, reply) = runner.call("route.account_observe", &overloaded).await;
            assert_eq!(frame, FrameType::Response, "{reply}");
        } else {
            close(&harness, SMALL, RouteWallClass::Transient);
        }
        waits(&harness).await;
        let _later = crate::InjectedClock::set(NOW + PAUSE_MS + 1_000);
        assert_eq!(model(&harness).await, SMALL, "{login_pauses}");
    }
}

#[tokio::test]
async fn a_plan_out_of_quota_leaves_the_job_to_the_paid_key_at_once() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    close(&harness, SMALL, RouteWallClass::Quota);
    let large = model(&harness).await;
    assert!(large.starts_with(PLAN) && large != SMALL, "{large}");
    close(&harness, PLAN, RouteWallClass::Quota);
    let (model, detail) = look_up(&harness, json!({})).await.unwrap();
    assert_eq!(model, KEY);
    assert_eq!(detail["reasoning"]["workload_mark_lifted"], Value::Null);
}

#[tokio::test]
async fn a_plans_large_model_comes_before_the_small_one_of_a_paid_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = google(ALLOWED, |_| {});
    let (picked, detail) = look_up(&harness, json!({})).await.unwrap();
    assert!(picked.starts_with("google/"), "{picked}");
    assert_eq!(detail["reasoning"]["workload_mark_lifted"], true);
    let explanation = detail["explanation"].to_string();
    assert!(
        explanation.contains("no other model could do it"),
        "{explanation}"
    );
    let key = detail["rejected"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["routeKey"] == KEY)
        .unwrap();
    assert_eq!(key["reason"], "after_plans");

    close(&harness, "google", RouteWallClass::Transient);
    waits(&harness).await;
    let harness = google(ALLOWED, |_| {});
    close(&harness, "google", RouteWallClass::Quota);
    assert_eq!(model(&harness).await, KEY);

    // While the key's models pause, the plan's model isn't kept waiting either.
    let harness = google(ALLOWED, |_| {});
    close(&harness, "openai", RouteWallClass::Transient);
    assert_eq!(model(&harness).await, picked);
}

#[tokio::test]
async fn a_mark_set_on_this_computer_keeps_the_large_model_from_the_job() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = google(ALLOWED, |catalog| {
        let mut marks = Vec::new();
        for (key, row) in catalog["models"].as_object().unwrap() {
            if key.starts_with("google/") {
                marks.push(json!({
                    "key": row["model.canonical_id"].as_str().unwrap_or(key),
                    "fact": "workload.lookup.excluded", "published": true, "local": true,
                    "set_at_ms": NOW, "reason": "example",
                }));
            }
        }
        catalog["overrides"] = json!(marks);
    });
    assert_eq!(model(&harness).await, KEY);
}

#[tokio::test]
async fn a_price_comparison_a_name_and_an_order_decide_as_before() {
    let _clock = crate::InjectedClock::set(NOW);
    const BY_PRICE: &str =
        r#"{"providers": {"openai": {"pin_only": false}}, "paid_keys": "by_price"}"#;
    const ORDER: &str = r#"{"providers": {"openai": {"pin_only": false}},
        "consumers": {"prefrontal.sidekick": {"mode": "ladder", "ladder": ["openai/gpt-6-luna"]}}}"#;
    for settings in [BY_PRICE, ORDER] {
        let harness = google(settings, |_| {});
        assert_eq!(model(&harness).await, KEY, "{settings}");
        let harness = kimi(settings);
        close(&harness, SMALL, RouteWallClass::Transient);
        assert_eq!(model(&harness).await, KEY, "{settings}");
    }
    let harness = google(ALLOWED, |_| {});
    let (named, _) = look_up(&harness, json!({"pin": KEY})).await.unwrap();
    assert_eq!(named, KEY);
}

/// Without a plan, every pick is paid and there is nothing to look for.
#[tokio::test]
async fn a_key_without_a_plan_does_the_job() {
    let _clock = crate::InjectedClock::set(NOW);
    let customer = Customer {
        allows_paid_key: ALLOWED,
        ..customer("no plan", "xai", "apikey", "xai", METERED)
    };
    let harness = computer_with(&customer, |_| {});
    assert_eq!(model(&harness).await, KEY);
}

/// A plan whose accounts have as many jobs as they may can't take another one.
#[tokio::test]
async fn a_full_plan_leaves_the_job_to_the_paid_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {PLAN: {"limit": 1}}});
    });
    start_run(&harness, SMALL).await;
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}});
    let (frame, reply) = caller.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["route"]["provider"], "openai", "{reply}");
}
