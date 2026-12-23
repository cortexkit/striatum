//! When the catalog's own marks, which keep a model from a kind of work, give
//! way: only for a request that no other model can serve.

use super::new_customer_tests::{computer_with, CUSTOMERS, NOW};
use super::*;
use striatum_core::{RouteStateUpdate, RouteWallClass};

const LOOKUP: &str = "prefrontal.sidekick";
/// The only model of the ChatGPT sign-in without a mark for lookups.
const UNMARKED: &str = "openai/gpt-6-luna";

fn customer(name: &str, edit: impl FnOnce(&mut Value)) -> Arc<Harness> {
    let customer = CUSTOMERS.iter().find(|customer| customer.name == name);
    computer_with(customer.unwrap(), edit)
}

async fn look_up(harness: &Arc<Harness>) -> (FrameType, Value) {
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"consumer": LOOKUP, "requirements": {"iq": 30}, "detail": true});
    caller.call("route.select", &request).await
}

async fn preview(harness: &Arc<Harness>) -> Value {
    let person = harness.bind(json!({"kind": "direct"}), None).await;
    let request = json!({"consumer": LOOKUP, "iqs": [30]});
    let (frame, reply) = person.call("route.what_if", &request).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    reply["result"]["results"][0].clone()
}

#[tokio::test]
async fn a_lifted_mark_is_named_in_the_decision_and_every_preview() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = customer("Google Antigravity sign-in", |_| {});
    let (frame, reply) = look_up(&harness).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let detail = &reply["result"]["detail"];
    assert_eq!(
        detail["reasoning"]["workload_mark_lifted"], true,
        "{detail}"
    );
    let explanation = detail["explanation"].to_string();
    assert!(
        explanation.contains("no other model could do it"),
        "{explanation}"
    );
    let input: String = rusqlite::Connection::open(harness.store_path())
        .unwrap()
        .query_row(
            "SELECT requirements_json FROM model_route_decisions",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let input: Value = serde_json::from_str(&input).unwrap();
    assert_eq!(input["workload_mark_lifted"], true, "{input}");
    assert_eq!(input["workload_exclusions"], Value::Null, "{input}");

    let row = preview(&harness).await;
    assert_eq!(row["pick"]["workload_mark_lifted"], true, "{row}");
    assert!(!row["adequate"].as_array().unwrap().is_empty(), "{row}");
    let excluded = row["excluded"].to_string();
    assert!(!excluded.contains("workload_excluded"), "{excluded}");

    let person = harness.bind(json!({"kind": "direct"}), None).await;
    let (_, reply) = person.call("route.settings_page", &json!({})).await;
    let tasks = reply["result"]["tasks"].as_array().unwrap();
    let mut open: Vec<&Value> = tasks.iter().collect();
    let task = loop {
        let task = open.pop().expect("the page lists the lookup task");
        if task["id"] == LOOKUP {
            break task;
        }
        open.extend(task["children"].as_array().into_iter().flatten());
    };
    assert!(!task["ranges"].as_array().unwrap().is_empty(), "{task}");
    assert_eq!(task["refused"]["percent"], 0.0, "{task}");
}

#[tokio::test]
async fn a_mark_set_on_this_computer_is_never_lifted() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = customer("Google Antigravity sign-in", |catalog| {
        let mut marks = Vec::new();
        for (key, row) in catalog["models"].as_object().unwrap() {
            let model = row["model.canonical_id"].as_str().unwrap_or(key);
            marks.push(json!({
                "key": model, "fact": "workload.lookup.excluded", "published": true,
                "local": true, "set_at_ms": NOW, "reason": "example",
            }));
        }
        catalog["overrides"] = json!(marks);
    });
    let (frame, reply) = look_up(&harness).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    let row = preview(&harness).await;
    assert_eq!(row["pick"], Value::Null, "{row}");
    assert!(
        row["excluded"].to_string().contains("workload_excluded"),
        "{row}"
    );
}

#[tokio::test]
async fn a_short_pause_is_waited_for_but_a_used_up_quota_is_not() {
    let _clock = crate::InjectedClock::set(NOW);
    let soon = Some((NOW + 60_000) as f64);
    let wall = |class| RouteStateUpdate {
        observed_at_ms: Some(NOW as i64),
        unscoped_wall: true,
        wall_class: Some(class),
        provider_retry: true,
        ..Default::default()
    };
    let rate_limited = RouteStateUpdate {
        cooldown_until: soon,
        ..wall(RouteWallClass::Transient)
    };
    let used_up = RouteStateUpdate {
        quota_exhausted_until: soon,
        ..wall(RouteWallClass::Quota)
    };
    let pauses = [
        ("paused after a rate limit", false, rate_limited),
        ("out of quota", true, used_up),
    ];
    for (name, lifted, update) in pauses {
        let harness = customer("ChatGPT sign-in", |_| {});
        let (_, reply) = look_up(&harness).await;
        let model = &reply["result"]["route"]["model"];
        assert_eq!(format!("openai/{}", model.as_str().unwrap()), UNMARKED);
        assert_eq!(
            reply["result"]["detail"]["reasoning"]["workload_mark_lifted"],
            Value::Null
        );
        harness
            .store()
            .update_route_state(UNMARKED, UNMARKED, &update)
            .unwrap();
        harness.store().reload_account_state_for_test().unwrap();
        let (frame, reply) = look_up(&harness).await;
        let row = preview(&harness).await;
        if lifted {
            assert_eq!(frame, FrameType::Response, "{name}: {reply}");
            assert_eq!(row["pick"]["workload_mark_lifted"], true, "{name}: {row}");
        } else {
            assert_eq!(frame, FrameType::Error, "{name}: {reply}");
            assert_eq!(
                reply["detail"]["reset_at_ms"],
                NOW + 60_000,
                "{name}: {reply}"
            );
            assert_eq!(row["pick"], Value::Null, "{name}: {row}");
        }
    }
}

#[tokio::test]
async fn an_empty_panel_is_seated_without_the_marks() {
    let _clock = crate::InjectedClock::set(NOW);
    let mark = |catalog: &mut Value| {
        for row in catalog["models"].as_object_mut().unwrap().values_mut() {
            row["workload.reason.excluded"] = json!(true);
        }
    };
    let harness = customer("Claude sign-in", mark);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let request = json!({"class": "audit", "consumer": "prefrontal.athena", "seed": "fixed"});
    let (frame, reply) = caller.call("route.select_panel", &request).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let seats = reply["result"]["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{reply}");
}

#[tokio::test]
async fn a_model_without_a_mark_that_is_full_is_waited_for() {
    const PLAN: &str = "kimi-code-plan-global";
    let _clock = crate::InjectedClock::set(NOW);
    let harness = customer("Kimi plan key and an allowed OpenAI key", |catalog| {
        for (key, row) in catalog["models"].as_object_mut().unwrap() {
            row["workload.lookup.excluded"] = json!(key != &format!("{PLAN}/k3"));
        }
    });
    harness.edit_config(|config| {
        config["concurrency"] = json!({"providers": {PLAN: {"limit": 1}}});
    });
    let (_, reply) = look_up(&harness).await;
    assert_eq!(reply["result"]["route"]["model"], "k3", "{reply}");
    let runner = harness.bind(reserved("broca"), None).await;
    let admission = json!({
        "provider": PLAN, "model": "k3", "conversation_key": "example-run",
        "decision_id": reply["result"]["decision_id"], "admission_id": "example-run",
    });
    let (frame, admitted) = runner.call("route.account_for", &admission).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");

    let (frame, reply) = look_up(&harness).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["detail"]["reason"], "concurrency_full", "{reply}");
}
