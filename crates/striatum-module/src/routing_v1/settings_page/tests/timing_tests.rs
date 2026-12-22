//! How long the page takes on production-size data, and where the time goes.

use std::time::Instant;

use super::super::super::request_cpu_bench::{RequestFixture, FIXTURE_NOW};
use super::super::super::task_preview::{preview, DemandPoint, TaskRequest};
use super::super::super::task_preview_tests::varied_production;
use super::*;

/// The fixture's 800 models and 40 accounts with `served` models per provider
/// left runnable, tasks like those of a computer with every module installed,
/// and two weeks of recorded requests.
fn production(served: usize) -> RequestFixture {
    let fixture = varied_production();
    let harness = &fixture.harness;
    install_catalog_snapshot_for_timing(harness);
    let mut consumers = vec![
        "prefrontal.athena".to_owned(),
        "prefrontal.lab".into(),
        "prefrontal.mason".into(),
        "prefrontal.sidekick".into(),
        "prefrontal.wake".into(),
        "broca.classifier".into(),
    ];
    consumers.extend((0..18).map(|at| format!("example-module-{}.task-{at}", at % 5)));
    harness.edit_config(|config| {
        for consumer in &consumers {
            config["consumers"][consumer] = owned();
        }
        config["runners"][0]["routes"] = (0..10)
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
                let demand = json!({"iq": (at * 7) % 101, "eq": (at % 5) * 20}).to_string();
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
    fixture
}

fn install_catalog_snapshot_for_timing(harness: &Harness) {
    let facts = harness.store().get_facts().unwrap();
    let models: serde_json::Map<_, _> = facts
        .iter()
        .map(|fact| {
            (
                format!("{}/{}", fact.provider_id, fact.model_id),
                json!({"existence": "present", "model.name": format!("Example {}", fact.model_id)}),
            )
        })
        .collect();
    let bytes = json!({"catalog_version": 1040, "resolved_at_ms": 5, "models": models});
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

/// One page, stage by stage.
async fn stages(harness: &Arc<Harness>, route: &Route) {
    let path = harness.config_path_for_test();
    let credentials = harness.credentials();
    let deps = Deps {
        quota_cache: harness.quota_cache_for_test(),
        store: harness.store(),
        routing_config_path: &path,
        operator_config_path: &path,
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
    let state = page_catalog(&credentials).await.state;
    lap("draft and state");
    let accounts = crate::account_selection::Sweep::capture(deps.store)
        .unwrap()
        .sharing_answers();
    let shown = Arc::new(Shown::read(&draft, &accounts, &deps, state).unwrap());
    lap("accounts, catalog and prices");
    let jobs = jobs::read(&deps).await;
    lap("recorded demands");
    let answers = tasks::evaluate(&shown, jobs.as_ref(), &caller, &deps)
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
