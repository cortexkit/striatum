//! The letters of a model's id never decide anything.
//!
//! Each flow runs twice through the real handlers: with every model id in small
//! letters, and with the same ids in capitals. Both runs must answer alike once
//! the ids are written alike. That also catches a place that changes the letters
//! where no other test looks.

use cortexkit_role_routing_conformance::fixture;

use super::super::conformance_tests::{install_catalog, install_panel_families};
use super::super::what_if_tests::rows;
use super::*;
use crate::settings_page::test_support_tests::{set_edit, view, MODULE};

/// Each step's name, the kind of its reply and the reply itself.
type Steps = Vec<(String, FrameType, Value)>;

/// The answers of one run, with every id in small letters again and without the
/// random ids and digests.
struct Run {
    /// Ids in small letters.
    ids: Vec<String>,
    steps: Steps,
}

impl Run {
    async fn step(&mut self, name: &str, route: &Route, method: &str, params: Value) -> Value {
        let (ty, reply) = route.call(method, &params).await;
        let mut text = reply.to_string();
        for id in &self.ids {
            // Paths in the settings write a slash in a key as `~1`.
            for id in [id.clone(), id.replace('/', "~1")] {
                text = text.replace(&id.to_ascii_uppercase(), &id);
            }
        }
        let mut plain: Value = serde_json::from_str(&text).unwrap();
        without_random_ids(&mut plain);
        self.steps.push((name.to_owned(), ty, plain));
        reply
    }

    /// A step that must succeed in both runs.
    async fn ok(&mut self, name: &str, route: &Route, method: &str, params: Value) -> Value {
        let reply = self.step(name, route, method, params).await;
        let ty = self.steps.last().unwrap().1;
        assert_eq!(ty, FrameType::Response, "{name}: {reply}");
        reply["result"].clone()
    }

    /// A step that must be refused in both runs.
    async fn refused(&mut self, name: &str, route: &Route, method: &str, params: Value) {
        let reply = self.step(name, route, method, params).await;
        let ty = self.steps.last().unwrap().1;
        assert_eq!(ty, FrameType::Error, "{name}: {reply}");
    }
}

/// Decision, pin and observation ids are random and digests cover the ids'
/// letters. All of them hold a long run of hexadecimal digits.
fn without_random_ids(value: &mut Value) {
    match value {
        Value::String(text) => {
            let random = text
                .split(|c: char| !c.is_ascii_hexdigit())
                .any(|run| run.len() >= 12);
            if random {
                *text = "(random)".into();
            }
        }
        Value::Array(items) => items.iter_mut().for_each(without_random_ids),
        Value::Object(members) => {
            // How long the answer took.
            members.retain(|name, _| !matches!(name.as_str(), "elapsed_ms" | "snapshot_ms"));
            members.values_mut().for_each(without_random_ids);
        }
        _ => {}
    }
}

fn assert_alike(small: &Run, capitals: &Run) {
    assert_eq!(small.steps.len(), capitals.steps.len());
    let differences: Vec<_> = small
        .steps
        .iter()
        .zip(&capitals.steps)
        .filter_map(|(small, capitals)| {
            let place = difference(&small.2, &capitals.2)?;
            Some(format!("{}: {place}", small.0))
        })
        .collect();
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    // Two runs in which every step is refused would say nothing.
    let answered = small
        .steps
        .iter()
        .filter(|step| step.1 == FrameType::Response);
    assert!(answered.count() * 2 > small.steps.len());
}

/// Where two replies first differ, and how.
fn difference(left: &Value, right: &Value) -> Option<String> {
    let inside = |name: &str, left: &Value, right: &Value| {
        difference(left, right).map(|place| format!("{name}/{place}"))
    };
    match (left, right) {
        (Value::Object(a), Value::Object(b)) if a.keys().eq(b.keys()) => a
            .iter()
            .find_map(|(name, value)| inside(name, value, &b[name])),
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => a
            .iter()
            .zip(b)
            .enumerate()
            .find_map(|(index, (a, b))| inside(&index.to_string(), a, b)),
        _ => (left != right).then(|| format!(" {left} in small letters, {right} in capitals")),
    }
}

/// No row holds an id in small letters when the catalog writes it in capitals.
fn assert_stored_as_in_the_catalog(harness: &Harness, ids: &[String]) {
    for (table, rows) in rows(harness) {
        for row in rows {
            let row = format!("{row:?}");
            for id in ids {
                assert!(!row.contains(id.as_str()), "{table} holds {id}: {row}");
            }
        }
    }
}

async fn preview(run: &mut Run, world: &World, name: &str) {
    run.ok(
        name,
        &world.operator,
        "route.what_if",
        json!({"consumer":"mason", "iqs":[0, 30, 90]}),
    )
    .await;
}

/// Choices, admissions, their reports and the previews in between.
async fn account_flow(capitals: bool) -> Run {
    let _clock = crate::InjectedClock::set(NOW);
    let ids: Vec<String> = [
        "hf:a-org/glm-5.3",
        "hf:b-org/qwen4-max",
        "hf:c-org/kimi-k3",
        "hf:d-org/minimax-m4",
    ]
    .map(str::to_owned)
    .into();
    let named: Vec<String> = ids
        .iter()
        .map(|id| {
            if capitals {
                id.to_ascii_uppercase()
            } else {
                id.clone()
            }
        })
        .collect();
    let [a, b, c, d] = [0, 1, 2, 3].map(|index| named[index].as_str());
    let mut run = Run {
        ids: ids.clone(),
        steps: Vec::new(),
    };
    let world = world(&[a, b, c, d], &[PLAN, SPARE, KEY]).await;
    let (owner, runner) = (&world.owner, &world.runner);
    world.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"] =
            json!({"strategy":"ordered", "order":[PLAN.1, SPARE.1]});
        config["model_limits"] = json!({key(a):{"context_tokens":60_000}});
        config["models"][key(d)] = json!({"pin_only":true});
        config["models"][key(b)] = json!({"speed_multiplier":1.5});
        config["concurrency"] = json!({"enforcement_enabled":true, "models":{key(c):{"limit":1}}});
    });

    run.ok(
        "offered",
        owner,
        "route.head_choices",
        json!({"runner_module":RUNNER}),
    )
    .await;
    preview(&mut run, &world, "preview").await;
    let automatic = json!({"consumer":"mason", "requirements":{"iq":30}, "detail":true});
    run.ok("automatic", owner, "route.select", automatic.clone())
        .await;
    let mut admitted = Vec::new();
    for (index, model) in named.iter().enumerate() {
        let consumer = if index == 3 { "codemode" } else { "mason" };
        let chosen = run
            .ok("choose", owner, "route.select", pin(consumer, model))
            .await;
        run.ok(
            "explain the choice",
            owner,
            "route.explain",
            json!({"decision_id":chosen["decision_id"]}),
        )
        .await;
        let id = format!("chat-{index}");
        let mut body = request(model, &id);
        body["decision_id"] = chosen["decision_id"].clone();
        if index == 1 {
            body["caller"] = json!({"runner":RUNNER});
        }
        let answer = run
            .ok("admit", runner, "route.account_for", body.clone())
            .await;
        run.ok("repeat", runner, "route.account_for", body).await;
        run.ok(
            "start",
            runner,
            "route.account_observe",
            json!({"event_id":format!("{id}-start"), "kind":"admission_started",
                "admission_id":id, "run_id":format!("run-{id}")}),
        )
        .await;
        admitted.push(answer);
    }

    // The third model's cap is used up on both logins of the plan.
    run.ok("fill", runner, "route.account_for", request(c, "fill"))
        .await;
    run.refused("full", runner, "route.account_for", request(c, "full"))
        .await;
    run.refused("choose full", owner, "route.select", pin("mason", c))
        .await;
    preview(&mut run, &world, "preview while full").await;

    let mut renewal = request(a, "renewed");
    renewal["conversation_key"] = json!("talk-chat-0");
    renewal["mode"] = json!("renew");
    renewal["expected_pin"] =
        json!({"id":admitted[0]["pin"]["id"], "generation":admitted[0]["pin"]["generation"]});
    run.ok("renew", runner, "route.account_for", renewal).await;
    let mut fork = request(b, "fork");
    fork["fork_of"] = json!({"admission_id":"chat-1"});
    run.ok("fork", runner, "route.account_for", fork).await;
    let offer = run
        .ok(
            "continue",
            runner,
            "route.account_for",
            json!({"mode":"continue", "run_id":"run-chat-1", "admission_id":"chat-1",
                "conversation_key":"talk-chat-1", "selection_id":"move",
                "previous_decision_id":admitted[1]["reason"]["decision_id"],
                "exhausted":{"credential_id":PLAN.0, "account":PLAN.1,
                    "limit_window":"five_hour", "observed_at_ms":NOW,
                    "resets_at_ms":NOW + 300_000}}),
        )
        .await;
    assert_eq!(offer["kind"], "offer", "{offer}");
    preview(&mut run, &world, "preview after the move").await;

    run.ok(
        "finish",
        runner,
        "route.account_observe",
        json!({"event_id":"chat-2-end", "kind":"run_finished", "admission_id":"chat-2",
            "run_id":"run-chat-2"}),
    )
    .await;
    let report = |name: &'static str, body: Value| (name, body);
    for (name, body) in [
        report(
            "limit",
            json!({"kind":"account_limit_exhausted", "admission_id":"chat-0",
                "limit_window":"credit", "retry_at_ms":NOW + 600_000}),
        ),
        report(
            "served",
            json!({"kind":"attempt", "admission_id":"chat-0", "run_id":"run-chat-0"}),
        ),
        report(
            "not on this login",
            json!({"kind":"scoped_not_found", "admission_id":"chat-0", "credential_id":PLAN.0,
                "view_digest":"example-vault"}),
        ),
        report(
            "retired",
            json!({"kind":"model_retired", "admission_id":"chat-3", "provider":PROVIDER,
                "model":d, "provider_code":"ModelDeprecated", "status":410}),
        ),
        report(
            "pause",
            json!({"kind":"transient_backoff", "admission_id":"renewed",
                "retry_at_ms":NOW + 900_000}),
        ),
    ] {
        let mut body = body;
        body["event_id"] = json!(name);
        run.ok(name, runner, "route.account_observe", body).await;
        for (index, model) in named.iter().enumerate() {
            let after = format!("{name}: {index}");
            run.step(&after, owner, "route.select", pin("mason", model))
                .await;
            let id = format!("{name}-{index}");
            run.step(&after, runner, "route.account_for", request(model, &id))
                .await;
        }
        preview(&mut run, &world, name).await;
    }
    run.refused(
        "retired for good",
        owner,
        "route.select",
        pin("codemode", d),
    )
    .await;

    world.harness.edit_config(|config| {
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] =
            json!([format!("{}:high", key(b)), key(c), key(a)]);
    });
    run.step("ladder", owner, "route.select", automatic).await;
    preview(&mut run, &world, "preview of the ladder").await;
    run.step(
        "ladder choices",
        &world.operator,
        "route.ladder_choices",
        json!({"consumer":"mason"}),
    )
    .await;
    run.step(
        "account choices",
        &world.operator,
        "route.account_choices",
        json!({}),
    )
    .await;
    if capitals {
        assert_stored_as_in_the_catalog(&world.harness, &ids);
    }
    crate::account_state::assert_published_equals_fresh_load(world.harness.store(), "parity");
    run
}

#[tokio::test]
async fn account_flows_answer_alike_for_ids_in_small_letters_and_in_capitals() {
    let small = account_flow(false).await;
    let capitals = account_flow(true).await;
    assert_alike(&small, &capitals);
}

/// Panels, sweeps, head choices and the settings page with a draft.
async fn page_flow(capitals: bool) -> Run {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("model-case-pages");
    let mut catalog = fixture::catalog();
    let original = catalog.models[0].clone();
    let mut ids = Vec::new();
    catalog.models = ["claude", "gpt", "gemini", "grok", "qwen"]
        .iter()
        .enumerate()
        .map(|(index, family)| {
            let mut model = original.clone();
            let id = format!("example/panel-{index}");
            model.model = if capitals {
                id.to_ascii_uppercase()
            } else {
                id.clone()
            };
            ids.push(id);
            model.family = Some((*family).into());
            model.iq = 90 - index as u8;
            model.context_window = 200_000;
            model.max_output_tokens = 32_000;
            model
        })
        .collect();
    let routes: Vec<_> = catalog
        .models
        .iter()
        .map(|model| model.route_key())
        .collect();
    for runner in &mut catalog.runners {
        runner.route_keys = routes.clone();
    }
    install_catalog(&harness, &catalog);
    install_panel_families(&harness, &catalog);
    harness.edit_config(|config| {
        config["panels"]["audit"] =
            json!({"top_k":2, "by":"iq", "extra":1, "extra_by":"eq", "floor":0});
        config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        config["models"][&routes[0]] = json!({"not_for":[fixture::SUMMARY]});
        config["concurrency"] = json!({"models":{&routes[1]:{"limit":3}}});
    });
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    crate::settings_page::hold(&path, MODULE, &view(1, Some(&text), None));

    let mut run = Run {
        ids,
        steps: Vec::new(),
    };
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let consumer = fixture::SUMMARY;
    let panel = run
        .ok(
            "panel",
            &owner,
            "route.select_panel",
            json!({"class":"audit", "consumer":consumer, "seed":"fixed"}),
        )
        .await;
    assert_eq!(panel["seats"].as_array().unwrap().len(), 3, "{panel}");
    run.step(
        "panel of some models",
        &owner,
        "route.select_panel",
        json!({"class":"audit", "consumer":consumer, "seed":"fixed",
            "available_routes":routes[2..]}),
    )
    .await;
    run.step(
        "replaced seat",
        &owner,
        "route.select_panel",
        json!({"replace":{"panel_id":panel["panel_id"], "slot":0}}),
    )
    .await;
    run.ok(
        "previewed panel",
        &operator,
        "route.what_if",
        json!({"consumer":consumer, "panel":{"class":"audit", "seed":"fixed"}}),
    )
    .await;
    run.ok(
        "sweep",
        &operator,
        "route.what_if",
        json!({"consumer":consumer, "iqs":[0, 50, 100]}),
    )
    .await;
    for exclude in &routes[..2] {
        run.step(
            "choice without a model",
            &owner,
            "route.select",
            json!({"consumer":consumer, "requirements":{"iq":30}, "exclude":[exclude]}),
        )
        .await;
    }
    let page = run
        .ok("page", &operator, "route.settings_page", json!({}))
        .await;
    let entry = format!("/models/{}", routes[1].replace('/', "~1"));
    run.ok(
        "draft",
        &operator,
        "route.settings_page",
        json!({"base":page["base"],
            "edits":[set_edit(&entry, json!({"not_for":[consumer]}))]}),
    )
    .await;
    run
}

#[tokio::test]
async fn panels_and_pages_answer_alike_for_ids_in_small_letters_and_in_capitals() {
    let small = page_flow(false).await;
    let capitals = page_flow(true).await;
    assert_alike(&small, &capitals);
}
