//! How long the page takes on production-size data, and where the time goes.

use std::time::Instant;

use super::super::super::request_cpu_bench::{build_fixture, cpu_us, RequestFixture, FIXTURE_NOW};
use super::super::super::task_preview::{preview, DemandPoint, TaskRequest};
use super::super::super::task_preview_tests::varied_production;
use super::*;

/// The fixture's 800 models and 40 accounts with `served` models per provider
/// left runnable, tasks like those of a computer with every module installed,
/// and two weeks of recorded requests.
fn production(served: usize) -> RequestFixture {
    let fixture = varied_production();
    furnish(&fixture.harness, 10, served, 18);
    fixture
}

/// The counts of our largest user: 516 models of which about 150 can run, 12
/// tasks, and 7 accounts on the plan with the most of them. The models have
/// families and windows, so that the panels fill their seats.
fn largest_user() -> RequestFixture {
    let fixture = build_fixture(516, 31);
    let harness = &fixture.harness;
    vary(harness);
    let families = ["claude", "gpt", "gemini", "grok", "qwen", "deepseek"];
    for (at, mut fact) in harness.store().get_facts().unwrap().into_iter().enumerate() {
        if fact.score_provenance == striatum_core::ScoreProvenance::Unscored {
            continue;
        }
        fact.family = Some(families[at % families.len()].into());
        fact.context_window = Some(1_000_000.0);
        fact.max_output_tokens = Some(32_000);
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
    }
    furnish(harness, 7, 22, 5);
    // Current runners say what each of their harnesses can do, and routing then
    // looks at every harness on its own.
    let runner = &fixture.catalog.runners[0];
    let starts = json!({"starts_sessions": true, "capabilities": ["one_off"]});
    let limits: serde_json::Map<_, _> = runner
        .harnesses
        .iter()
        .flatten()
        .map(|name| (name.clone(), starts.clone()))
        .collect();
    let declaration = json!({"runner": {
        "harnesses": runner.harnesses,
        "default_harness": runner.default_harness,
        "harness_limits": limits,
    }});
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .insert(
            runner.module.clone(),
            super::super::super::runners::parse_declaration(&declaration)
                .unwrap()
                .unwrap(),
        );
    fixture
}

/// Models for the classification tasks, each with a grade of its own, so that
/// the tried order changes as often as it can.
const DECISION_MODELS: usize = 12;

fn decision_model(at: usize) -> (String, String) {
    (format!("cpu-provider-{}", at % 4), format!("decide-{at}"))
}

fn install_decision_models(harness: &Harness) {
    let mut served = Vec::new();
    for at in 0..DECISION_MODELS {
        let (provider, model) = decision_model(at);
        let mut fact = crate::tests::fact(&provider, &model);
        fact.model_type = Some("decision".into());
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
        served.push(json!({
            "model": format!("{provider}/{model}"), "max_questions": 8, "max_items": 1,
            "egress_host": "example.test",
            "price": {"input_per_mtok_usd": 0.1, "output_per_mtok_usd": 0},
        }));
    }
    let owner = owned()["owner"].as_str().unwrap().to_owned();
    harness
        .credentials()
        .lock()
        .unwrap()
        .classifier_models
        .insert(owner, serde_json::from_value(json!(served)).unwrap());
}

fn furnish(harness: &Harness, providers: usize, served: usize, others: usize) {
    install_decision_models(harness);
    install_catalog_snapshot_for_timing(harness);
    let mut consumers = vec![
        "prefrontal.athena".to_owned(),
        "prefrontal.lab".into(),
        "prefrontal.mason".into(),
        "prefrontal.sidekick".into(),
        "prefrontal.wake".into(),
        "broca.classifier".into(),
    ];
    consumers.extend((0..4).map(|at| format!("broca.classifier.task-{at}")));
    consumers.extend((0..others).map(|at| format!("example-module-{}.task-{at}", at % 5)));
    harness.edit_config(|config| {
        for consumer in &consumers {
            config["consumers"][consumer] = owned();
        }
        config["runners"][0]["routes"] = (0..providers)
            .flat_map(|provider| {
                (0..served).map(move |model| format!("cpu-provider-{provider}/model-{model}"))
            })
            .collect::<Vec<_>>()
            .into();
        config["models"] = json!({});
    });
    hold(harness);
    harness
        .store()
        .with_writer_for_test(|conn| {
            let mut insert = conn.prepare(
                "INSERT INTO model_route_decisions (id, target_agent, consumer, requirements_json,
                 explanation_json, score_json, rejected_json, anchor_version, created_at)
                 VALUES (?1, ?2, ?2, ?3, '[]', '{}', '[]', 1, ?4)",
            )?;
            for at in 0..20_000_i64 {
                let consumer = &consumers[at as usize % consumers.len()];
                let demand = json!({"iq": (at * 7) % 101, "eq": (at % 5) * 20, "questions": null})
                    .to_string();
                insert.execute(rusqlite::params![
                    format!("timing-{at}"),
                    consumer,
                    demand,
                    FIXTURE_NOW as i64 - (at % 13) * 86_400_000
                ])?;
            }
            Ok(())
        })
        .unwrap();
}

fn install_catalog_snapshot_for_timing(harness: &Harness) {
    let facts = harness.store().get_facts().unwrap();
    let mut models: serde_json::Map<_, _> = facts
        .iter()
        .map(|fact| {
            (
                format!("{}/{}", fact.provider_id, fact.model_id),
                json!({"existence": "present", "model.name": format!("Example {}", fact.model_id)}),
            )
        })
        .collect();
    for at in 0..DECISION_MODELS {
        let (provider, model) = decision_model(at);
        let row = &mut models[&format!("{provider}/{model}")];
        row["model.kind"] = json!("decision");
        row["quality.grade.decision"] = json!(20 + at * 7);
        row["rate.input"] = json!({"state": "priced", "currency": "USD", "exponent": 9,
            "units": (at + 1) * 50_000_000});
    }
    let bytes = json!({"catalog_version": 1040, "resolved_at_ms": 5, "models": models,
        "quality_scores": {"graded_by": "operator", "graded_at_ms": 1}});
    harness.credentials().lock().unwrap().catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(serde_json::to_vec(&bytes).unwrap()).unwrap(),
    );
}

#[tokio::test]
#[ignore = "release report: cargo test --release settings_page_timing -- --ignored --nocapture"]
async fn settings_page_timing() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    for served in [15, 50, 80] {
        let fixture = production(served);
        let harness = &fixture.harness;
        let route = direct(harness).await;
        let cold = Instant::now();
        let saved = call(&route, json!({})).await;
        let cold = cold.elapsed().as_secs_f64() * 1000.0;
        let click = json!({"base": saved["base"], "edits": [],
            "change": {"kind": "quality_scale", "top_score": 1900}});
        for (label, params, keep) in [
            ("as saved", json!({}), true),
            ("click on open page", click.clone(), true),
            ("click without capture", click, false),
        ] {
            let mut walls = Vec::new();
            let mut bytes = 0;
            for _ in 0..9 {
                if !keep {
                    capture::clear();
                }
                let start = Instant::now();
                let (ty, body) = route.call_raw(OP, &params).await;
                walls.push(start.elapsed().as_secs_f64() * 1000.0);
                assert_eq!(ty, FrameType::Response);
                bytes = body.len();
            }
            walls.sort_by(f64::total_cmp);
            println!(
                "settings_page {label}: runnable={} tasks={} p50={:.1} ms max={:.1} ms bytes={bytes}",
                saved["models"].as_array().unwrap().len(),
                saved["models"][0]["tasks"].as_object().unwrap().len(),
                walls[4],
                walls[8],
            );
        }
        println!("settings_page first call: {cold:.1} ms");
        stages(harness, &route).await;
    }
}

/// The processor time of one page, over all its threads, and a digest of each
/// reply, so that two builds can be compared.
#[tokio::test]
#[ignore = "release CPU report: cargo test --release settings_page_cpu -- --ignored --nocapture"]
async fn settings_page_cpu() {
    use sha2::Digest;
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let samples = std::env::var("STRIATUM_CPU_PAGE_SAMPLES").map_or(10, |n| n.parse().unwrap());
    let fixture = largest_user();
    let harness = &fixture.harness;
    let route = direct(harness).await;
    let saved = call(&route, json!({})).await;
    println!(
        "settings_page_cpu models={} runnable={} tasks={}",
        saved["models"].as_array().unwrap().len(),
        saved["models"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|model| model["state"] == "ready")
            .count(),
        saved["models"][0]["tasks"].as_object().unwrap().len(),
    );
    // Without picks the classification tasks would cost next to nothing.
    println!(
        "settings_page_cpu classification ranges={}",
        task(&saved, "broca.classifier.task-0")["ranges"]
            .as_array()
            .unwrap()
            .len()
    );
    for panel in saved["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|task| task["panels"].as_array().into_iter().flatten())
    {
        println!(
            "settings_page_cpu panel {} seats={} missing={}",
            panel["class"],
            panel["seats"].as_array().unwrap().len(),
            panel["missing"]
        );
    }
    let base = &saved["base"];
    let click = json!({"base": base, "edits": [],
        "change": {"kind": "quality_scale", "top_score": 1900}});
    let job = json!({"base": base, "edits": [], "task": "prefrontal.mason", "iq": 70, "eq": 20});
    let panel = json!({"base": base, "edits": [], "task": "prefrontal.athena",
        "class": "audit", "iq": 70, "eq": 20});
    let decision = json!({"base": base, "edits": [], "task": "broca.classifier.task-0",
        "iq": 70, "eq": 20});
    let simulate = "route.settings_simulate";
    for (label, op, params) in [
        ("as saved", OP, json!({})),
        ("draft", OP, click),
        ("simulated job", simulate, job),
        ("simulated panel", simulate, panel),
        ("simulated classification", simulate, decision),
    ] {
        let mut body = Vec::new();
        let wall = Instant::now();
        let start = cpu_us();
        for _ in 0..samples {
            let (ty, reply) = route.call_raw(op, &params).await;
            assert_eq!(
                ty,
                FrameType::Response,
                "{}",
                String::from_utf8_lossy(&reply)
            );
            body = reply.to_vec();
        }
        println!(
            "settings_page_cpu {label}: {:.1} ms wall={:.1} ms bytes={} sha256={:x}",
            (cpu_us() - start) as f64 / samples as f64 / 1000.0,
            wall.elapsed().as_secs_f64() * 1000.0 / samples as f64,
            body.len(),
            sha2::Sha256::digest(&body),
        );
    }
}

/// One page, stage by stage.
async fn stages(harness: &Arc<Harness>, route: &Route) {
    let path = harness.config_path_for_test();
    let credentials = harness.credentials();
    let deps = Deps {
        quota_cache: harness.quota_cache_for_test(),
        store: harness.store(),
        settings: crate::request_settings::RequestSettings::read(&path),
        broca_credentials: &credentials,
    };
    let caller = route.caller_for_test();
    let mut last = Instant::now();
    let mut lap = |stage: &str| {
        println!(
            "settings_page stage {stage}: {:.1} ms",
            last.elapsed().as_secs_f64() * 1000.0
        );
        last = Instant::now();
    };
    let draft = open_draft(&json!({}), &path, false).unwrap();
    let finding = page_finding(&credentials).await;
    let state = page_catalog(&credentials, &finding).state;
    lap("draft and state");
    let accounts = crate::account_selection::Sweep::capture(deps.store)
        .unwrap()
        .sharing_answers();
    let shown = Arc::new(Shown::read(&draft, &accounts, &deps, state).unwrap());
    lap("accounts, catalog and prices");
    let jobs = jobs::read(&deps).map(Arc::new);
    lap("recorded demands");
    let answers = tasks::evaluate(&shown, jobs.clone(), &caller, &OwnedDeps::from(&deps))
        .await
        .unwrap();
    lap("tasks and panels, on threads");
    let view = View::new(&draft, &shown.known.subjects);
    let work = shown.tasks.iter().find(|task| task.is_work()).unwrap();
    let demands = jobs.as_ref().unwrap().of(work, &shown.tasks);
    let point = |iq: u8, eq: u8| DemandPoint {
        iq: f64::from(iq),
        eq: Some(f64::from(eq)),
    };
    let ranges: Vec<_> = (0..=100).map(|iq| point(iq, 20)).collect();
    let all: Vec<_> = ranges
        .iter()
        .copied()
        .chain(demands.iter().map(|demand| point(demand.iq, demand.eq)))
        .collect();
    for points in [&[][..], &ranges[..1], &ranges, &all] {
        for _ in 0..3 {
            preview(
                TaskRequest {
                    consumer: &work.id,
                    live: shown.config.clone(),
                    operator: shown.config.clone(),
                    accounts: &shown.accounts,
                    inputs: &shown.inputs,
                    runner: None,
                    points,
                    out_of_quota: &BTreeSet::new(),
                    cost_at: None,
                },
                &caller,
                &deps,
                &select::live_profile_lookup,
            )
            .await
            .unwrap();
        }
        lap(&format!("3 previews of {} points", points.len()));
    }
    let models = models::rows(&shown, &view, &answers);
    lap("cells of the models");
    let plans = plans::rows(&shown, &view, &deps);
    lap("plans and accounts");
    let tasks = tasks::rows(&shown, &view, &answers);
    lap("task rows");
    let sizes = [
        ("models", serde_json::to_vec(&models).unwrap().len()),
        ("plans", serde_json::to_vec(&plans).unwrap().len()),
        ("tasks", serde_json::to_vec(&tasks).unwrap().len()),
    ];
    lap("serialization");
    println!("settings_page bytes {sizes:?}");
}
