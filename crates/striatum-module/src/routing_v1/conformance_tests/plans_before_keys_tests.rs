//! A paid key that a person allowed takes a job only when no plan can do it:
//! not while a plan's model pauses for a moment, and not where a plan has only
//! models that the catalog keeps from this kind of work.

use super::new_customer_tests::{computer_with, customer, Customer, METERED, NOW, PLAN_BY_METHOD};
use super::*;
use crate::settings_page::test_support_tests::{view, MODULE};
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

/// Deliver the harness's current settings to the settings page as the daemon does.
fn deliver_settings(harness: &Harness) {
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    crate::settings_page::hold(&path, MODULE, &view(2, Some(&text), None));
}

/// Compare an ordinary lookup with the preview and settings simulation. Only
/// the live call takes the extra fields used by these tests, such as a preferred
/// route or caller slot counts.
async fn look_up(harness: &Arc<Harness>, extra: Value) -> Result<(String, Value), Value> {
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let mut request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}, "detail": true});
    let ordinary_lookup = extra.as_object().unwrap().is_empty();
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
    if !ordinary_lookup {
        return answer;
    }
    let person = harness.bind(json!({"kind": "direct"}), None).await;
    let sweep = json!({"consumer": LOOKUP, "iqs": [30, 0, 60, 90, 100]});
    let (frame, preview) = person.call("route.what_if", &sweep).await;
    assert_eq!(frame, FrameType::Response, "{preview}");
    let row = &preview["result"]["results"][0];
    let (frame, page) = person.call("route.settings_page", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "settings page: {page}");
    assert!(page["result"]["base"].is_object(), "settings page: {page}");
    let simulate = json!({"base": page["result"]["base"], "edits": [], "task": LOOKUP,
        "iq": 30, "eq": 0});
    let (frame, simulated) = person.call("route.settings_simulate", &simulate).await;
    assert_eq!(frame, FrameType::Response, "{simulated}");
    let simulated = &simulated["result"];
    match &answer {
        Ok((model, detail)) => {
            let route = row["pick"]["route"].as_str().unwrap();
            assert!(route.starts_with(model.as_str()), "{model}: {row}");
            assert_eq!(simulated["pick"]["model"], *model);
            assert_eq!(
                row["pick"]["workload_mark_lifted"],
                detail["reasoning"]["workload_mark_lifted"]
            );
        }
        Err(refusal) => {
            assert!(row["pick"].is_null(), "{refusal} / {row}");
            assert!(simulated["pick"].is_null(), "{refusal} / {simulated}");
            assert_eq!(row["refusal"]["code"], refusal["code"], "{row}");
            if refusal["detail"]["reason"] == "concurrency_full" {
                assert_eq!(simulated["refused"]["code"], "out_of_quota", "{simulated}");
                assert_eq!(
                    row["refusal"]["detail"]["reason"], "concurrency_full",
                    "{row}"
                );
                assert_eq!(
                    row["refusal"]["detail"]["reset_at_ms"], refusal["detail"]["reset_at_ms"],
                    "{row}"
                );
            }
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
        explanation.contains("no other suitable model is available now"),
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

#[tokio::test]
async fn a_full_plan_does_not_leave_the_job_to_the_paid_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {PLAN: {"limit": 1}}});
    });
    deliver_settings(&harness);
    start_run(&harness, SMALL).await;
    for extra in [json!({}), json!({"prefer":[KEY]})] {
        let refusal = look_up(&harness, extra).await.unwrap_err();
        assert_eq!(refusal["code"], "no_route", "{refusal}");
        assert_eq!(refusal["detail"]["reason"], "concurrency_full", "{refusal}");
        assert_eq!(refusal["detail"]["reset_at_ms"], NOW + 30_000, "{refusal}");
        assert!(refusal["detail"]["paid_choice"].is_null(), "{refusal}");
    }
    assert_eq!(look_up(&harness, json!({"pin":KEY})).await.unwrap().0, KEY);

    close(&harness, PLAN, RouteWallClass::Quota);
    assert_eq!(model(&harness).await, KEY);
}

#[tokio::test]
async fn a_full_plan_still_takes_work_exempt_from_account_caps() {
    let _clock = crate::InjectedClock::set(NOW);
    for (enforced, priority) in [(true, "interactive"), (false, "worker")] {
        let harness = kimi(ALLOWED);
        harness.edit_config(|config| {
            config["concurrency"] = json!({"providers": {PLAN: {"limit": 1}},
                "enforcement_enabled":enforced});
            config["consumer_priorities"] = json!({LOOKUP:priority});
        });
        start_run(&harness, SMALL).await;
        let (picked, _) = look_up(&harness, json!({"prefer":[KEY]})).await.unwrap();
        assert_eq!(picked, SMALL, "enforced={enforced}, priority={priority}");
    }
}

#[tokio::test]
async fn caller_slots_queue_a_plan_instead_of_charging_for_an_automatic_lookup() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    let slot = |key: &str| json!({"key": key, "limit": 1, "running": 1, "queued": 2});
    let (other, detail) = look_up(&harness, json!({"concurrency_slots":[slot(SMALL)]}))
        .await
        .unwrap();
    assert!(
        other.starts_with(PLAN) && other != SMALL,
        "{other}: {detail}"
    );
    assert_eq!(detail["reasoning"]["workload_mark_lifted"], true);
    assert!(!detail["explanation"].to_string().contains("queued on"));

    let full: Vec<Value> = harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .filter(|fact| fact.provider_id == PLAN)
        .map(|fact| slot(&fact.route_id().capacity().legacy_capacity_key()))
        .collect();
    for extra in [
        json!({"concurrency_slots":full}),
        json!({"concurrency_slots":full,"prefer":[KEY]}),
    ] {
        let (queued, detail) = look_up(&harness, extra).await.unwrap();
        assert_eq!(queued, SMALL);
        assert!(
            detail["explanation"]
                .to_string()
                .contains(&format!("queued on {SMALL} (1/1)")),
            "{detail}"
        );
        assert!(
            detail["rejected"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| { row["routeKey"] == KEY && row["reason"] == "after_plans" }),
            "{detail}"
        );
    }
    assert_eq!(
        look_up(&harness, json!({"concurrency_slots":full,"pin":KEY}))
            .await
            .unwrap()
            .0,
        KEY
    );
}

#[tokio::test]
async fn a_full_account_model_cap_does_not_hide_a_larger_plan_model_with_room() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {PLAN: {"limit": 1, "scope":"account_model"}}});
    });
    deliver_settings(&harness);
    start_run(&harness, SMALL).await;
    let (other, detail) = look_up(&harness, json!({})).await.unwrap();
    assert!(
        other.starts_with(PLAN) && other != SMALL,
        "{other}: {detail}"
    );
    assert_eq!(detail["reasoning"]["workload_mark_lifted"], true);
    let explanation = detail["explanation"].to_string();
    assert!(
        explanation.contains("no other suitable model is available now"),
        "{explanation}"
    );
}

/// Start a run on this model by naming it. The catalog keeps some models from
/// lookups, but not when a request names one.
async fn occupy(harness: &Arc<Harness>, model: &str) {
    let (provider, name) = model.split_once('/').unwrap();
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}, "pin": model});
    let (frame, selected) = caller.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Response, "{selected}");
    let runner = harness.bind(reserved("broca"), None).await;
    let admission = json!({
        "provider": provider, "model": name, "conversation_key": "example-run",
        "decision_id": selected["result"]["decision_id"], "admission_id": "example-run",
    });
    let (frame, admitted) = runner.call("route.account_for", &admission).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
}

#[tokio::test]
async fn a_full_plan_with_only_marked_models_still_takes_work_exempt_from_account_caps() {
    let _clock = crate::InjectedClock::set(NOW);
    for (enforced, priority) in [
        (true, "interactive"),
        (false, "worker"),
        (false, "interactive"),
        (true, "worker"),
    ] {
        let harness = google(ALLOWED, |_| {});
        let (large, _) = look_up(&harness, json!({})).await.unwrap();
        harness.edit_config(|config| {
            config["concurrency"] = json!({"providers": {"google": {"limit": 1}},
                "enforcement_enabled": enforced});
            config["consumer_priorities"] = json!({LOOKUP: priority});
        });
        deliver_settings(&harness);
        occupy(&harness, &large).await;
        for extra in [json!({}), json!({"prefer": [KEY]})] {
            let case = format!("enforced={enforced}, priority={priority}, {extra}");
            let answer = look_up(&harness, extra).await;
            if enforced && priority == "worker" {
                let refusal = answer.unwrap_err();
                assert_eq!(refusal["detail"]["reason"], "concurrency_full", "{case}");
            } else {
                let (picked, detail) = answer.unwrap();
                assert_eq!(picked, large, "{case}");
                assert_eq!(detail["reasoning"]["workload_mark_lifted"], true, "{case}");
            }
        }
    }
}

#[tokio::test]
async fn a_free_model_takes_the_job_when_a_preferred_key_would_pass_a_full_marked_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    const FREE: &str = "openai/gpt-5.6-sol";
    let harness = google(ALLOWED, |catalog| {
        let row = &mut catalog["models"][FREE];
        for rate in ["rate.input", "rate.output"] {
            row[rate] = json!({"state": "stated_zero"});
        }
        row["workload.lookup.excluded"] = json!(false);
    });
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {"google": {"limit": 1}}});
    });
    let preferred = json!({"prefer": [KEY]});
    let answer = || look_up(&harness, preferred.clone());
    let automatic = json!({"detail": true});
    assert_eq!(look_up(&harness, automatic).await.unwrap().0, FREE);
    assert_eq!(answer().await.unwrap().0, KEY);
    occupy(&harness, "google/antigravity-claude-sonnet-5-5").await;
    let (picked, detail) = answer().await.unwrap();
    assert_eq!(picked, FREE, "{detail}");
    assert_eq!(detail["reasoning"]["workload_mark_lifted"], Value::Null);
    let explanation = detail["explanation"].to_string();
    assert!(!explanation.contains("the catalog keeps"), "{explanation}");
}

/// `prefer` asks for a model outright as long as nobody queues for the plan.
#[tokio::test]
async fn a_preferred_key_is_used_while_a_plan_has_room_or_only_pauses() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    let preferred = json!({"prefer": [KEY]});
    let picked = look_up(&harness, preferred.clone()).await.unwrap().0;
    assert_eq!(picked, KEY, "with room");
    close(&harness, SMALL, RouteWallClass::Transient);
    waits(&harness).await;
    let picked = look_up(&harness, preferred).await.unwrap().0;
    assert_eq!(picked, KEY, "paused");
}

#[tokio::test]
async fn a_panel_does_not_buy_a_seat_that_a_busy_plan_covers() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = kimi(ALLOWED);
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {PLAN: {"limit": 1}}});
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":30});
    });
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"class":"audit","consumer":"prefrontal.athena","seed":"example"});
    let seat = |row: &Value| row["answer"]["route"]["provider"].clone();
    let (frame, first) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{first}");
    assert_eq!(seat(&first["result"]["seats"][0]), PLAN, "{first}");

    start_run(&harness, SMALL).await;
    let (frame, full) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{full}");
    assert_eq!(full["result"]["seats"], json!([]), "{full}");
    assert!(
        full["result"]["shortfall"]
            .to_string()
            .contains("concurrency_full"),
        "{full}"
    );

    let replace = json!({"replace":{"panel_id":first["result"]["panel_id"],"slot":0}});
    let (frame, replacement) = caller.call("route.select_panel", &replace).await;
    assert_eq!(frame, FrameType::Response, "{replacement}");
    assert!(replacement["result"]["seat"].is_null(), "{replacement}");
    assert!(
        replacement["result"]["detail"]
            .to_string()
            .contains("concurrency_full"),
        "{replacement}"
    );

    close(&harness, PLAN, RouteWallClass::Quota);
    let (frame, exhausted) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{exhausted}");
    assert_eq!(
        seat(&exhausted["result"]["seats"][0]),
        "openai",
        "{exhausted}"
    );
}
