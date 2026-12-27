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
        explanation.contains("no other suitable model is available now"),
        "{explanation}"
    );
    let id: String = rusqlite::Connection::open(harness.store_path())
        .unwrap()
        .query_row("SELECT id FROM model_route_decisions", [], |row| row.get(0))
        .unwrap();
    // The excluded models are part of the detail kept apart from the row.
    let decision = harness
        .store()
        .get_decision_with_detail(&id)
        .unwrap()
        .unwrap();
    let input: Value = serde_json::from_str(&decision.requirements_json).unwrap();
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
            crate::causes::common::tests::paired(
                "selection_paused",
                reply,
                json!([
                    {"code":"model_paused","group":"wait","values":{"provider":{"id":"openai"},"delay":60000}}
                ]),
                false,
            );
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
async fn an_empty_panel_keeps_the_marks_only_while_an_unmarked_model_pauses() {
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
    for (name, lifted, update) in [
        ("paused after a rate limit", false, rate_limited),
        ("out of quota", true, used_up),
    ] {
        let harness = customer("ChatGPT sign-in", |catalog| {
            for (key, row) in catalog["models"].as_object_mut().unwrap() {
                row["workload.reason.excluded"] = json!(key != UNMARKED);
            }
        });
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":1, "by":"iq", "extra":0, "floor":0});
        });
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let request = json!({"class": "audit", "consumer": "prefrontal.athena", "seed": "fixed"});
        let seated = || async {
            let (frame, reply) = caller.call("route.select_panel", &request).await;
            assert_eq!(frame, FrameType::Response, "{name}: {reply}");
            reply["result"].clone()
        };
        let model = |answer: &Value| {
            let route = &answer["seats"][0]["answer"]["route"]["model"];
            route.as_str().map(|model| format!("openai/{model}"))
        };
        let answer = seated().await;
        assert_eq!(model(&answer).as_deref(), Some(UNMARKED), "{answer}");
        harness
            .store()
            .update_route_state(UNMARKED, UNMARKED, &update)
            .unwrap();
        harness.store().reload_account_state_for_test().unwrap();
        let answer = seated().await;
        if lifted {
            let model = model(&answer).expect("a marked model takes the seat");
            assert_ne!(model, UNMARKED, "{name}: {answer}");
        } else {
            assert_eq!(model(&answer), None, "{name}: {answer}");
            let causes = answer["shortfall"]["detail"]["causes"].as_array().unwrap();
            // The answer calls a pause a used-up quota too, so it can't be what
            // the panel decides by.
            assert!(
                causes.iter().any(|cause| {
                    cause["model"].as_str().unwrap().starts_with(UNMARKED)
                        && cause["reason"] == "quota_exhausted"
                }),
                "{name}: {answer}"
            );
        }
    }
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

/// A saved reset comes after every model that could do the job, also one that
/// the catalog keeps from this kind of work.
#[tokio::test]
async fn a_lifted_mark_comes_before_a_saved_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    for others_used_up in [false, true] {
        let harness = customer("Claude sign-in", |catalog| {
            for (key, row) in catalog["models"].as_object_mut().unwrap() {
                row["workload.lookup.excluded"] = json!(!key.contains("haiku"));
            }
        });
        harness.edit_config(|config| {
            config["consumer_priorities"] = json!({LOOKUP: "worker"});
        });
        let resets = Arc::clone(
            &crate::ACCOUNT_QUOTA
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .saved_resets,
        );
        let mut questions = resets.asker().unwrap();
        resets.observe_usage(&json!({"savedResetUse": {"claude": "when_work_stops"}}));
        let window = |used: f64, minutes: u64| {
            json!({"usedPercent": used, "windowMinutes": minutes,
                "resetsAt": account_selection::rfc3339((NOW + 4 * 3_600_000) as i64)})
        };
        let week = if others_used_up { 100.0 } else { 20.0 };
        account_quota::apply_provider_reply(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            "claude",
            &serde_json::to_vec(&json!({"result": [{
                "provider": "claude", "apiProvider": "anthropic",
                "account": "00000000-0000-4000-8000-000000000001",
                "credentialRef": "oauth:anthropic", "source": "vault",
                "fetchedAt": account_selection::rfc3339(NOW as i64 - 1_000),
                "savedResets": {"availableCount": 1},
                "usage": {"primary": window(10.0, 300), "secondary": window(week, 10_080),
                    "extraRateWindows": [{"id": "haiku", "window": window(100.0, 10_080)}]},
            }]}))
            .unwrap(),
            NOW as i64,
        )
        .unwrap();
        let (frame, reply) = look_up(&harness).await;
        if others_used_up {
            assert_eq!(reply["detail"]["waiting_for"], "saved_reset", "{reply}");
            crate::causes::common::tests::paired(
                "selection_saved_reset",
                reply,
                json!([
                    {"code":"reset_in_progress","group":"wait"}
                ]),
                false,
            );
            let asked = questions.try_recv().unwrap();
            assert_eq!(asked.question.model_window_ids, ["haiku"]);
        } else {
            assert_eq!(frame, FrameType::Response, "{reply}");
            assert_eq!(
                reply["result"]["detail"]["reasoning"]["workload_mark_lifted"], true,
                "{reply}"
            );
        }
        assert!(questions.try_recv().is_err());
    }
}
