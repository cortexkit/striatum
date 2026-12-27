//! The hourly read of what changed, and the rebuild after a new model list.

use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

/// A login for each provider, so that applying a catalog imports its models.
fn log_in(credentials: &crate::SharedBrocaCredentials, view: &str, rows: &[(&str, &[&str])]) {
    let credentials_listed = rows
        .iter()
        .map(|(provider, serves)| ListedCredential {
            id: format!("login-{provider}"),
            account_id: Some(format!("account-{provider}")),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            credential_type: "oauth".into(),
            auth_method: Some("oauth".into()),
            provider_ids: vec![(*provider).into()],
            serves: serves.iter().map(|vendor| (*vendor).into()).collect(),
            ..Default::default()
        })
        .collect();
    credentials.lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: credentials_listed,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

fn catalog_model(output_rate: u64) -> serde_json::Value {
    let rate = |units| serde_json::json!({"state":"priced", "currency":"USD", "units":units, "exponent":0});
    serde_json::json!({
        "existence": "present", "model.type": "chat", "model.lineage": "gpt",
        "rate.input": rate(1), "rate.output": rate(output_rate),
    })
}

/// Apply a model list the way the catalog loop does.
fn apply_catalog(
    rig: &Rig,
    credentials: &crate::SharedBrocaCredentials,
    version: i64,
    models: serde_json::Value,
) {
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        serde_json::to_vec(&serde_json::json!({
            "catalog_version": version, "resolved_at_ms": version, "models": models,
        }))
        .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_catalog_snapshot(
        &rig.store,
        &snapshot,
        Some(&rig.config),
        Some(credentials),
        "test catalog",
    )
    .unwrap();
}

fn decide(rig: &Rig, id: &str, task: &str, model: (&str, Option<&str>), requirements: &str) {
    rig.store
        .record_decision_with_task_ref(
            &DecisionInput {
                decision_id: Some(id.into()),
                consumer: Some("mason".into()),
                target_agent: "mason".into(),
                selected_model_id: Some(model.0.into()),
                selected_variant: model.1.map(str::to_owned),
                requirements_json: requirements.into(),
                ..Default::default()
            },
            None,
            None,
            Some(task),
        )
        .unwrap();
}

/// Let the loop's timers run, then wait for what its job publishes. The job
/// runs on a thread of its own, which stopped time doesn't wait for.
async fn after(pass: Duration, done: impl Fn() -> bool) -> bool {
    tokio::time::pause();
    tokio::time::sleep(pass).await;
    tokio::time::resume();
    for _ in 0..1_000 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[tokio::test(start_paused = true)]
async fn a_model_from_a_new_catalog_gets_its_figures_before_the_next_hourly_read() {
    let (rig, cache, credentials, refresh) = start_refresh_loop("new-catalog-model");
    log_in(&credentials, "logins", &[("openai", &[])]);
    let used_at = crate::now_ms() as i64 - 2 * TASK_CLOSE_MS;
    for i in 0..20 {
        let id = format!("t-{i}");
        decide(&rig, &id, &id, ("gpt-6-sol", None), r#"{"iq":75.0}"#);
        rig.usage(&id, &id, "openai", "gpt-6-sol", 1_000.0, used_at);
    }
    let first = cache.snapshot();
    apply_catalog(
        &rig,
        &credentials,
        1,
        serde_json::json!({"openai/gpt-6-sol": catalog_model(2)}),
    );
    refreshed(cache, &first).await;
    let sol = crate::tests::fact("openai", "gpt-6-sol");
    let luna = crate::tests::fact("openai", "gpt-6-luna");
    let shortlist = [sol.clone(), luna];
    assert_eq!(
        cache.snapshot().lookup_facts("mason", 75.0, &[sol]).len(),
        1
    );

    apply_catalog(
        &rig,
        &credentials,
        2,
        serde_json::json!({
            "openai/gpt-6-sol": catalog_model(2), "openai/gpt-6-luna": catalog_model(1),
        }),
    );
    let priced = after(Duration::from_secs(10), || {
        cache
            .snapshot()
            .lookup_facts("mason", 75.0, &shortlist)
            .len()
            == 2
    })
    .await;
    refresh.abort();
    assert!(
        priced,
        "a shortlist with the new model still has no figures 10 seconds after its catalog"
    );
}

#[tokio::test(start_paused = true)]
async fn only_a_change_that_profiles_depend_on_publishes_them_again() {
    let (rig, cache, credentials, refresh) = start_refresh_loop("relevant-changes");
    log_in(&credentials, "logins", &[("openai", &[])]);
    let used_at = crate::now_ms() as i64 - 2 * TASK_CLOSE_MS;
    for i in 0..20 {
        let id = format!("t-{i}");
        decide(&rig, &id, &id, ("gpt-6-sol", None), r#"{"iq":75.0}"#);
        rig.usage(&id, &id, "openai", "gpt-6-sol", 1_000.0, used_at);
    }
    let first = cache.snapshot();
    let mut model = catalog_model(2);
    apply_catalog(
        &rig,
        &credentials,
        1,
        serde_json::json!({"openai/gpt-6-sol": model}),
    );
    refreshed(cache, &first).await;

    let known = cache.snapshot();
    let republished = || !Arc::ptr_eq(&known, &cache.snapshot());
    model["limit.context"] = 123_456.into();
    apply_catalog(
        &rig,
        &credentials,
        2,
        serde_json::json!({"openai/gpt-6-sol": model}),
    );
    assert!(
        !after(Duration::from_secs(10), republished).await,
        "a context window is no part of a profile"
    );
    model["rate.output"] = catalog_model(3)["rate.output"].clone();
    apply_catalog(
        &rig,
        &credentials,
        3,
        serde_json::json!({"openai/gpt-6-sol": model}),
    );
    assert!(after(Duration::from_secs(10), republished).await, "a rate");

    let known = cache.snapshot();
    let republished = || !Arc::ptr_eq(&known, &cache.snapshot());
    std::fs::write(
        &rig.config,
        r#"{"models":{"openai/gpt-6-sol":{"cost_per_mtok_out":9.0}}}"#,
    )
    .unwrap();
    crate::config_overrides::settle_live_config(&rig.config);
    assert!(
        after(Duration::from_secs(10), republished).await,
        "a rate in the settings"
    );

    let borrower = crate::tests::fact("openai-platform", "gpt-6-sol");
    log_in(
        &credentials,
        "more logins",
        &[("openai", &[]), ("openai-platform", &["openai"])],
    );
    let borrowed = after(Duration::from_secs(10), || {
        let shortlist = std::slice::from_ref(&borrower);
        !cache
            .snapshot()
            .lookup_facts("mason", 75.0, shortlist)
            .is_empty()
    });
    assert!(
        borrowed.await,
        "a provider that borrows another one's models"
    );
    refresh.abort();
}

/// The profiles of a full read, built without the kept samples in between.
fn reference(rig: &Rig, now: i64) -> ProfileSnapshot {
    let rows = rig.store.closed_task_usage(now).unwrap();
    let observed: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            Some(ModelKey {
                provider: row.provider_id.clone()?,
                model: row.selected_model_id.clone()?,
                variant: row.selected_variant.clone(),
            })
        })
        .collect();
    let ModelInputs {
        mut facts,
        settings,
        aliases,
        efforts,
    } = ModelInputs::read(&rig.store, &rig.config, None).unwrap();
    expand_variants(&mut facts, &observed, &efforts, &aliases);
    settings.apply(&mut facts);
    let tasks = closed_tasks(&rows, &facts);
    let index = TaskProfileIndex::new(&tasks);
    let mut snapshot = build_cells(&tasks, &facts, |fact, workload, bucket| {
        index.compute_profile(fact, workload, bucket)
    });
    snapshot.providers_without_cache_write_reports = rig
        .store
        .provider_token_reporting(now)
        .unwrap()
        .into_iter()
        .filter(|provider| !provider.reports_cache_write)
        .map(|provider| provider.provider_id)
        .collect();
    snapshot
}

fn same(actual: &ProfileSnapshot, expected: &ProfileSnapshot) -> bool {
    actual.cells == expected.cells
        && actual.providers_without_cache_write_reports
            == expected.providers_without_cache_write_reports
}

/// Run a pass that must succeed. `None` when it found nothing to publish.
fn pass(rig: &Rig, pass: Pass, kept: &mut Option<Kept>, now: i64) -> Option<ProfileSnapshot> {
    pass.run(kept, &rig.store, &rig.config, now, None).unwrap()
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % end
    }

    fn pick<'a, T>(&mut self, values: &'a [T]) -> &'a T {
        &values[self.below(values.len() as u64) as usize]
    }
}

struct HistoryTask {
    workload: &'static str,
    /// The provider and decision of its latest run.
    provider: &'static str,
    decision: String,
    last_used: i64,
}

const HOUR_MS: i64 = 60 * 60 * 1_000;
const HISTORY_MODELS: &[(&str, Option<&str>)] = &[
    ("gpt-6-sol", None),
    ("gpt-6-sol", Some("high")),
    ("gpt-6-luna", Some("low")),
    // No facts at first; a later model list brings them.
    ("gpt-7-sol", None),
];

/// A history that grows with the clock, and what has happened in it.
struct History {
    rig: Rig,
    random: Random,
    tasks: Vec<HistoryTask>,
    ids: usize,
    reopened: usize,
    returned: usize,
    changed_model: usize,
    changed_provider: usize,
}

impl History {
    fn new(seed: u64) -> Self {
        let rig = Rig::new(&format!("generated-steps-{seed}"));
        for provider in ["silent", "reporting"] {
            rig.model(provider, "gpt-6-sol");
            rig.model(provider, "gpt-6-luna");
        }
        Self {
            rig,
            random: Random(seed),
            tasks: Vec::new(),
            ids: 0,
            reopened: 0,
            returned: 0,
            changed_model: 0,
            changed_provider: 0,
        }
    }

    fn id(&mut self) -> String {
        self.ids += 1;
        format!("id-{:06}", self.ids)
    }

    fn decide(&mut self, task: usize, workload: &str) -> String {
        let id = self.id();
        let model = *self.random.pick(HISTORY_MODELS);
        let requirements = *self.random.pick(&[
            r#"{"iq":75.0}"#,
            r#"{"iq":75.0}"#,
            r#"{"iq":41.0}"#,
            r#"{"iq":150.0}"#,
            "{}",
        ]);
        self.rig
            .store
            .record_decision_with_task_ref(
                &DecisionInput {
                    decision_id: Some(id.clone()),
                    consumer: Some(workload.into()),
                    target_agent: "worker".into(),
                    selected_model_id: Some(model.0.into()),
                    selected_variant: model.1.map(str::to_owned),
                    requirements_json: requirements.into(),
                    ..Default::default()
                },
                None,
                None,
                // Both workloads use the same references.
                Some(&format!("task-{}", task / 2)),
            )
            .unwrap();
        id
    }

    fn use_task(&mut self, task: usize, at: i64) {
        let id = self.id();
        let HistoryTask {
            provider, decision, ..
        } = &self.tasks[task];
        let count = |random: &mut Random| Some(random.below(5_000) as f64);
        let unreported = self.random.below(5) == 0;
        let observation = UsageObservation {
            id,
            route_key: format!("{provider}/any"),
            capacity_key: format!("{provider}/any"),
            provider_id: (*provider).into(),
            input_tokens: count(&mut self.random).filter(|_| !unreported),
            cached_read_tokens: count(&mut self.random),
            cache_write_tokens: count(&mut self.random).filter(|_| *provider == "reporting"),
            output_tokens: self.random.below(5_000) as f64,
            reasoning_tokens: count(&mut self.random),
            account_key: None,
            observed_at: at as f64,
        };
        self.rig
            .store
            .seed_report_usage(&observation, decision)
            .unwrap();
        self.tasks[task].last_used = self.tasks[task].last_used.max(at);
    }

    /// What happens between two passes.
    fn grow(&mut self, previous: i64, now: i64) {
        for _ in 0..=self.random.below(3) {
            let at = now - self.random.below((now - previous) as u64) as i64;
            let known = self.tasks.len();
            if known == 0 || self.random.below(3) != 0 {
                let workload = ["alpha", "beta"][known % 2];
                let decision = self.decide(known, workload);
                self.tasks.push(HistoryTask {
                    workload,
                    provider: self.random.pick(&["silent", "silent", "reporting"]),
                    decision,
                    last_used: at,
                });
                self.use_task(known, at);
                continue;
            }
            // Mostly a recent task, which is often still open.
            let back = if self.random.below(3) == 0 { known } else { 12 };
            let task = known - 1 - self.random.below(back.min(known) as u64) as usize;
            let idle = at - self.tasks[task].last_used;
            if idle > PROFILE_WINDOW_MS {
                self.returned += 1;
            } else if idle > TASK_CLOSE_MS {
                self.reopened += 1;
            }
            if self.random.below(4) == 0 {
                self.changed_model += 1;
                self.tasks[task].decision = self.decide(task, self.tasks[task].workload);
            }
            if self.random.below(6) == 0 {
                self.changed_provider += 1;
                self.tasks[task].provider = "reporting";
            }
            self.use_task(task, at);
        }
    }
}

#[test]
fn hourly_passes_over_a_generated_history_match_a_full_read_every_time() {
    for seed in [3, 17, 4242] {
        let mut history = History::new(seed);
        let mut kept = None;
        let mut now = NOW;
        let (mut full, mut hourly, mut rebuilt, mut expired, mut missed) = (0, 0, 0, 0, 0);
        while now < NOW + PROFILE_WINDOW_MS + 15 * TASK_CLOSE_MS {
            let previous = now;
            // Sometimes the computer sleeps through several passes.
            let hours = if history.random.below(8) == 0 {
                missed += 1;
                2 + history.random.below(30) as i64
            } else {
                1
            };
            now += hours * HOUR_MS + history.random.below(2_000) as i64;
            history.grow(previous, now);
            let next = Pass::hourly(kept.as_ref(), now);
            let window_start = now - PROFILE_WINDOW_MS;
            expired += history
                .tasks
                .iter()
                .filter(|task| {
                    (previous - PROFILE_WINDOW_MS + 1..=window_start).contains(&task.last_used)
                })
                .count();
            match next {
                Pass::Full => full += 1,
                _ => hourly += 1,
            }
            let rig = &history.rig;
            let snapshot = pass(rig, next, &mut kept, now).unwrap();
            assert!(
                same(&snapshot, &reference(rig, now)),
                "seed {seed}, {next:?} at {now}"
            );
            if history.random.below(12) == 0 {
                // A new model list: other rates and families, and once a model
                // that earlier tasks already ran on.
                let provider = *history.random.pick(&["silent", "reporting"]);
                let model = *history
                    .random
                    .pick(&["gpt-6-sol", "gpt-6-luna", "gpt-7-sol"]);
                let mut fact = history.rig.model(provider, model);
                fact.input_rate = Some(1.0 + history.random.below(9) as f64);
                fact.family = Some(format!("family-{}", history.random.below(2)));
                let rig = &history.rig;
                rig.store.upsert_fact(&fact, FactSource::Override).unwrap();
                if let Some(snapshot) = pass(rig, Pass::Models, &mut kept, now) {
                    rebuilt += 1;
                    assert!(
                        same(&snapshot, &reference(rig, now)),
                        "seed {seed}, rebuild at {now}"
                    );
                }
            }
        }
        let snapshot = refresh(&history.rig.store, &history.rig.config, now, None).unwrap();
        assert!(!snapshot.cells.is_empty(), "seed {seed} has profiles");
        assert_eq!(
            snapshot.providers_without_cache_write_reports,
            HashSet::from(["silent".into()])
        );
        for (event, count) in [
            ("full reads", full),
            ("hourly passes", hourly / 10),
            ("rebuilds", rebuilt),
            ("missed hours", missed),
            ("tasks out of the window", expired),
            ("reopened tasks", history.reopened),
            ("tasks back in the window", history.returned),
            ("tasks with another model", history.changed_model),
            ("tasks with another provider", history.changed_provider),
        ] {
            assert!(count > 0, "seed {seed} never has {event}");
        }
    }
}

/// Twenty closed tasks on one model, and one more for each name in `extra`.
fn closed_history(label: &str, extra: &[&str]) -> (Rig, ModelFact) {
    let rig = Rig::new(label);
    let sol = rig.model("openai", "gpt-6-sol");
    for i in 0..20 {
        rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
    }
    for key in extra {
        rig.task(key, "openai", &sol.model_id, 75.0, 1_000.0);
    }
    (rig, sol)
}

#[test]
fn the_daily_full_read_corrects_what_hourly_passes_cannot_see() {
    type Change = fn(&Rig);
    const OLD_REPORT: &str = "report-out-of-the-window";
    let changes: [(&str, Change); 4] = [
        ("late-usage", |rig| {
            let at = NOW - 3 * TASK_CLOSE_MS;
            // Two, because profiles leave out the most expensive task.
            for (id, task) in [("late-0", "t-0"), ("late-1", "t-1")] {
                rig.usage(id, task, "openai", "gpt-6-sol", 9_000.0, at);
            }
        }),
        ("second-model", |rig| {
            decide(rig, "second", "t-0", ("gpt-6-luna", None), r#"{"iq":75.0}"#);
        }),
        ("deleted-rows", |rig| {
            rusqlite::Connection::open(rig.dir.join("routing.sqlite"))
                .unwrap()
                .execute("DELETE FROM model_route_usage WHERE id = 't-0'", [])
                .unwrap();
        }),
        // Its report is older than the window an hour later.
        (OLD_REPORT, |_| {}),
    ];
    for (label, change) in changes {
        let (rig, _) = closed_history(label, &["one-more"]);
        if label == OLD_REPORT {
            rig.store
                .seed_report_usage(
                    &UsageObservation {
                        id: "old-report".into(),
                        route_key: "openai/gpt-6-sol".into(),
                        capacity_key: "openai/gpt-6-sol".into(),
                        provider_id: "openai".into(),
                        input_tokens: None,
                        cached_read_tokens: None,
                        cache_write_tokens: Some(5.0),
                        output_tokens: 1.0,
                        reasoning_tokens: None,
                        account_key: None,
                        observed_at: (NOW - PROFILE_WINDOW_MS + HOUR_MS / 2) as f64,
                    },
                    "",
                )
                .unwrap();
        }
        let mut kept = None;
        let first = pass(&rig, Pass::Full, &mut kept, NOW).unwrap();
        assert!(!first.cells.is_empty());
        change(&rig);
        let mut now = NOW;
        for _ in 0..23 {
            now += HOUR_MS;
            assert_eq!(Pass::hourly(kept.as_ref(), now), Pass::Changes, "{label}");
            let hourly = pass(&rig, Pass::Changes, &mut kept, now).unwrap();
            assert!(same(&hourly, &first), "{label}: no hourly pass sees it");
        }
        now += HOUR_MS;
        let expected = reference(&rig, now);
        assert!(!same(&first, &expected), "{label} changes the profiles");
        let daily = Pass::hourly(kept.as_ref(), now);
        assert_eq!(daily, Pass::Full, "{label}");
        let daily = pass(&rig, daily, &mut kept, now).unwrap();
        assert!(
            same(&daily, &expected),
            "{label}: the daily read corrects it"
        );
    }
}

#[test]
fn a_failed_hourly_pass_keeps_the_snapshot_and_the_next_one_catches_up() {
    // One failure before anything is read, one after the changes were read.
    for (label, fail, repair) in [
        (
            "failed-usage-read",
            "ALTER TABLE model_route_usage RENAME TO moved",
            "ALTER TABLE moved RENAME TO model_route_usage",
        ),
        (
            "failed-facts-read",
            "UPDATE model_facts SET auth_methods_json = '7'",
            "UPDATE model_facts SET auth_methods_json = NULL",
        ),
    ] {
        let (rig, sol) = closed_history(label, &["first-hour", "second-hour"]);
        // These two close in the hours after the first read; the task that
        // comes back does so in the hour whose pass fails.
        for (task, hour) in [("first-hour", 0), ("second-hour", 1)] {
            let at = NOW - TASK_CLOSE_MS + hour * HOUR_MS + HOUR_MS / 2;
            let id = format!("{task}-more");
            rig.usage(&id, task, "openai", &sol.model_id, 5_000.0, at);
        }
        let cache = ProfileCache::default();
        let mut kept = None;
        let run = |kept: &mut Option<Kept>, now| {
            let next = Pass::hourly(kept.as_ref(), now);
            let done = run_pass(next, &cache, kept, &rig.store, &rig.config, now, None);
            (next, done)
        };
        assert_eq!(run(&mut kept, NOW), (Pass::Full, Ok(true)));
        let held = cache.snapshot();
        rig.usage(
            "back",
            "t-0",
            "openai",
            &sol.model_id,
            5_000.0,
            NOW + HOUR_MS / 2,
        );

        let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        raw.execute_batch(fail).unwrap();
        let (next, failed) = run(&mut kept, NOW + HOUR_MS);
        assert_eq!(next, Pass::Changes);
        assert!(failed.is_err(), "{label}");
        assert!(Arc::ptr_eq(&held, &cache.snapshot()), "{label}");
        assert_eq!(kept.as_ref().unwrap().samples.len(), 20, "{label}");

        raw.execute_batch(repair).unwrap();
        let now = NOW + 2 * HOUR_MS;
        assert_eq!(run(&mut kept, now), (Pass::Changes, Ok(true)), "{label}");
        assert!(same(&cache.snapshot(), &reference(&rig, now)), "{label}");
        assert_eq!(kept.as_ref().unwrap().samples.len(), 21, "{label}");
    }
}

#[test]
fn a_clock_set_back_or_a_long_gap_starts_from_a_full_read() {
    let (rig, _) = closed_history("pass-choice", &[]);
    let mut kept = None;
    assert_eq!(Pass::hourly(kept.as_ref(), NOW), Pass::Full);
    pass(&rig, Pass::Full, &mut kept, NOW).unwrap();
    for (now, expected) in [
        (NOW - 1, Pass::Full),
        (NOW + HOUR_MS, Pass::Changes),
        (NOW + 23 * HOUR_MS, Pass::Changes),
        // The timer may fire a moment early.
        (NOW + 24 * HOUR_MS - 1_000, Pass::Full),
        (NOW + 90 * HOUR_MS, Pass::Full),
    ] {
        assert_eq!(Pass::hourly(kept.as_ref(), now), expected, "{now}");
    }
}

#[test]
fn a_kept_task_takes_less_than_a_hundred_bytes() {
    let rows = |count: usize| -> Vec<ClosedTaskUsage> {
        (0..count)
            .map(|i| ClosedTaskUsage {
                workload: "mason".into(),
                task_ref: format!("task-{i}"),
                provider_id: Some("openai".into()),
                selected_model_id: Some("gpt-6-sol".into()),
                selected_variant: None,
                iq_bucket: Some(7),
                multi_model: false,
                multi_provider: false,
                totals: striatum_store::TaskTokenTotals {
                    fresh_input: Some(1.0),
                    cached_read: None,
                    cache_write: None,
                    output_excluding_reasoning: Some(1.0),
                    reasoning: None,
                },
                closed_at_ms: i as i64,
            })
            .collect()
    };
    let mut samples = Samples::new(rows(1_000));
    assert!(samples.sample_bytes() < 1_000 * 100);
    // Hourly updates must not leave spare room behind either.
    // 500 tasks closed again, and of the others 400 are still in the window.
    samples.update(rows(500), &[], 599);
    assert_eq!(samples.len(), 900);
    assert!(samples.sample_bytes() < 900 * 100);
}

/// Print what each pass costs on the store of the live-sized comparison.
pub(super) fn measure_passes(rig: &Rig) {
    let cpu_ms = |run: &mut dyn FnMut()| {
        let ((), work) = striatum_store::job_timing::blocking(run)();
        work.cpu_ns as f64 / 1e6
    };
    let now = NOW + HOUR_MS;
    let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
    let mut kept = None;
    let full = cpu_ms(&mut || {
        pass(rig, Pass::Full, &mut kept, NOW).unwrap();
    });
    let tasks = kept.as_ref().unwrap().samples.len();
    // A day of ordinary usage: a hundred tasks that closed in the last hour, and
    // 350 earlier ones that are in use again.
    raw.execute_batch(&format!(
        "WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<99)
         INSERT INTO model_route_decisions(id,task_id,target_agent,consumer,selected_workload,requirements_json,selected_route_key,selected_model_id,selected_variant,score_json,rejected_json,anchor_version,created_at)
         SELECT 'new-'||x,'new-'||x,target_agent,consumer,selected_workload,requirements_json,selected_route_key,selected_model_id,selected_variant,'{{}}','[]',1,created_at
           FROM n JOIN model_route_decisions d ON d.id='d-'||x;
         WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<6899)
          INSERT INTO model_route_usage(id,task_id,task_workload,route_key,capacity_key,provider_id,input_tokens,cached_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,observed_at)
          SELECT 'new-'||x,'new-'||(x%100),task_workload,route_key,capacity_key,provider_id,input_tokens,cached_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,{closed}-x
           FROM n JOIN model_route_usage u ON u.id='u-'||(x%100);
         WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<23999)
          INSERT INTO model_route_usage(id,task_id,task_workload,route_key,capacity_key,provider_id,input_tokens,cached_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,observed_at)
          SELECT 'open-'||x,task_id,task_workload,route_key,capacity_key,provider_id,input_tokens,cached_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,{now}-x*3000
           FROM n JOIN model_route_usage u ON u.id='u-'||(1000+x%350);",
        closed = now - TASK_CLOSE_MS,
    ))
    .unwrap();
    let before = kept.clone();
    let mut hourly = Vec::new();
    for _ in 0..5 {
        kept.clone_from(&before);
        hourly.push(cpu_ms(&mut || {
            pass(rig, Pass::Changes, &mut kept, now).unwrap();
        }));
    }
    let after = kept.as_ref().unwrap();
    assert_eq!(after.samples.len(), tasks + 100 - 350);
    let rebuild = |kept: &mut Option<Kept>| -> Vec<f64> {
        (0..5)
            .map(|_| {
                kept.as_mut().unwrap().built_with = [0; 32];
                cpu_ms(&mut || {
                    pass(rig, Pass::Models, kept, now).unwrap();
                })
            })
            .collect()
    };
    let rebuilt = rebuild(&mut kept);
    let unchanged = cpu_ms(&mut || {
        assert!(pass(rig, Pass::Models, &mut kept, now).is_none());
    });
    let rows = rig.store.closed_task_usage(now).unwrap();
    let many = (0..60_000).map(|i| ClosedTaskUsage {
        task_ref: format!("many-{i}"),
        ..rows[i % rows.len()].clone()
    });
    let samples = Samples::new(many.collect());
    let bytes = samples.sample_bytes();
    kept.as_mut().unwrap().samples = samples;
    let rebuilt_many = rebuild(&mut kept);
    eprintln!("profile passes, thread cpu_ms: full={full:.1} hourly={hourly:.1?} rebuild={rebuilt:.1?} unchanged_list={unchanged:.1}; with 60000 tasks: rebuild={rebuilt_many:.1?} sample_bytes={bytes}");
}
