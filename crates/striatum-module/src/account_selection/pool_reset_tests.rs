use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use cortexkit_test_support::ScratchDir;
use striatum_core::accounts::PoolFloor;
use striatum_core::RouteStateStore;

const NOW: i64 = 1_800_000_000_000;
const M: i64 = 1_800_259_200_123;
const F: i64 = 1_800_604_800_000;
const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-opus-5-5";

fn window(minutes: u32, kind: Option<&str>, used: f64, reset: Option<i64>) -> QuotaWindow {
    QuotaWindow {
        used_percent: used,
        measured_percent: None,
        raw_utilization: None,
        resets_at: reset.map_or(ResetTime::Missing, ResetTime::At),
        window_minutes: minutes,
        window_kind: kind.map(str::to_owned),
        source: ObservationSource::Poll,
    }
}

fn reading(at: i64, windows: Vec<QuotaWindow>) -> QuotaReading {
    QuotaReading {
        observed_at_ms: Some(at),
        error_class: None,
        stale: None,
        five_hour: None,
        seven_day: None,
        general_windows: Some(windows),
        scoped: ScopedList::Missing,
        pool_windows: None,
        unmetered_pools: Vec::new(),
    }
}

fn week(used: f64, reset: Option<i64>) -> QuotaWindow {
    window(10080, None, used, reset)
}

fn statement(reading: &QuotaReading, policy: &AllocatorPolicy, kept: f64) -> Windows {
    let mut windows = Windows::default();
    windows.read(
        reading,
        None,
        MODEL,
        ModelFamily::Opus,
        None,
        CallerKind::Broca,
        NOW,
        policy,
        policy,
        kept,
        false,
    );
    windows
}

fn verify(accounts: impl IntoIterator<Item = (&'static str, Windows)>, expected: Value) {
    let mut accounts: Vec<_> = accounts.into_iter().collect();
    for _ in 0..2 {
        let grouped = accounts
            .iter()
            .map(|(id, evidence)| {
                // A fresh collection gives each input order its own accumulator.
                (
                    *id,
                    Account {
                        eligible: true,
                        windows: evidence.clone(),
                        ..Default::default()
                    },
                )
            })
            .collect();
        assert_eq!(json!(snapshot(grouped)), expected);
        accounts.reverse();
    }
}

fn dated(accounts: u64, reset: i64, name: &str) -> Value {
    json!({"accounts":accounts,"resets_at_ms":reset,"limit_window":name})
}

#[test]
fn simultaneous_windows_use_the_later_reset_before_comparing_accounts() {
    let policy = AllocatorPolicy::default();
    for (short, long, name) in [(M, F, "seven_day"), (F, M, "five_hour")] {
        let blocked = statement(
            &reading(
                NOW,
                vec![
                    window(300, None, 100.0, Some(short)),
                    week(100.0, Some(long)),
                ],
            ),
            &policy,
            0.0,
        );
        verify([("run", blocked.clone())], dated(1, F, name));
        let spare = statement(&reading(NOW, vec![week(100.0, Some(M))]), &policy, 0.0);
        verify(
            [
                ("run", blocked),
                ("spare", spare),
                ("unmeasured", Windows::default()),
            ],
            dated(3, M, "seven_day"),
        );
    }
}

#[test]
fn equal_account_resets_follow_the_shared_builders_window_order() {
    let policy = AllocatorPolicy::default();
    let short = statement(
        &reading(NOW, vec![window(300, None, 100.0, Some(M))]),
        &policy,
        0.0,
    );
    let week = statement(&reading(NOW, vec![week(100.0, Some(M))]), &policy, 0.0);
    verify(
        [("week-first", week), ("short-second", short)],
        dated(2, M, "five_hour"),
    );
}

#[test]
fn reserves_floors_and_kept_share_date_the_window_they_bind() {
    let mut policy = AllocatorPolicy {
        reserve_seven_day: 1.0,
        broca_floor_points: 10.0,
        soft_quota_remaining_percent: Some(50.0),
        ..Default::default()
    };
    let week_at = |reset| reading(NOW, vec![week(99.0, reset)]);
    for (reserve_reset, expected) in [(Some(M), M), (None, F)] {
        let reserve = statement(&week_at(reserve_reset), &policy, 0.0);
        let sibling = statement(&reading(NOW, vec![week(100.0, Some(F))]), &policy, 0.0);
        verify(
            [("reserved", reserve.clone()), ("used", sibling)],
            dated(2, expected, "seven_day"),
        );
        if reserve_reset.is_none() {
            verify([("reserved", reserve)], json!({"accounts":1}));
        }
    }
    policy.reserve_seven_day = 0.0;
    assert!(!statement(&week_at(Some(M)), &policy, 0.0).has_blocker());
    verify(
        [("kept", statement(&week_at(Some(M)), &policy, 1.0))],
        dated(1, M, "seven_day"),
    );
    policy.pool_floors.push(PoolFloor {
        key: PoolKey::general(GeneralWindow::SevenDay),
        remaining_percent: 2.0,
    });
    verify(
        [("floor", statement(&week_at(Some(M)), &policy, 0.0))],
        dated(1, M, "seven_day"),
    );
}

#[test]
fn standing_evidence_requires_agreement_even_with_a_headroom_reading() {
    let policy = AllocatorPolicy {
        reserve_seven_day: 0.0,
        ..Default::default()
    };
    for (reading_reset, fence_reset, used, expected) in [
        (M, Some(M), 100.0, dated(1, M, "seven_day")),
        (M, Some(M), 50.0, dated(1, M, "seven_day")),
        (M, Some(F), 50.0, json!({"accounts":1})),
        (M, Some(F), 100.0, json!({"accounts":1})),
        (M, None, 100.0, json!({"accounts":1})),
        (M, Some(NOW - 1), 100.0, json!({"accounts":1})),
    ] {
        let mut evidence = statement(
            &reading(NOW, vec![week(used, Some(reading_reset))]),
            &policy,
            0.0,
        );
        evidence.standing(
            Some(PoolKey::general(GeneralWindow::SevenDay)),
            Some("seven_day"),
            future(fence_reset, NOW, ResetsAtSource::Header),
        );
        verify([("one", evidence)], expected);
    }
}

#[test]
fn stale_unknown_and_duplicate_windows_do_not_invent_a_date() {
    let policy = AllocatorPolicy::default();
    let build = |at, windows| statement(&reading(at, windows), &policy, 0.0);
    let boundary = NOW - policy.excluded_band_ms;
    verify(
        [("fresh", build(boundary + 1, vec![week(100.0, Some(M))]))],
        dated(1, M, "seven_day"),
    );
    for undated in [
        build(boundary, vec![week(100.0, Some(M))]),
        build(NOW, vec![week(100.0, Some(M)), week(12.0, Some(M))]),
        build(NOW, vec![window(20, None, 100.0, Some(M))]),
    ] {
        verify([("undated", undated.clone())], json!({"accounts":1}));
        verify(
            [
                ("undated", undated),
                ("sibling", build(NOW, vec![week(100.0, Some(F))])),
            ],
            dated(2, F, "seven_day"),
        );
    }
    let mut old = build(boundary - 1, vec![week(100.0, Some(M))]);
    old.standing(
        Some(PoolKey::general(GeneralWindow::SevenDay)),
        Some("seven_day"),
        future(Some(F), NOW, ResetsAtSource::Header),
    );
    verify([("standing", old)], dated(1, F, "seven_day"));
}

#[test]
fn passed_readings_open_unless_the_reserve_binds_even_at_zero() {
    let reading = reading(NOW, vec![week(100.0, Some(NOW))]);
    let mut policy = AllocatorPolicy::default();
    assert!(!statement(&reading, &policy, 0.0).has_blocker());
    policy.reserve_seven_day = 100.0;
    verify(
        [("no-room", statement(&reading, &policy, 0.0))],
        json!({"accounts":1}),
    );
}

#[test]
fn scoped_and_monthly_windows_keep_their_own_periods() {
    let mut reading = reading(NOW, vec![window(0, Some("monthly"), 100.0, Some(M))]);
    let scoped = |scope_id: &str, reset| ScopedWindow {
        scope_id: scope_id.into(),
        window_minutes: 10080,
        used_percent: 100.0,
        measured_percent: None,
        resets_at: ResetTime::At(reset),
    };
    reading.scoped = ScopedList::Listed(vec![scoped("sonnet", F + 5), scoped("opus", F)]);
    let policy = AllocatorPolicy::default();
    verify(
        [("scoped", statement(&reading, &policy, 0.0))],
        dated(1, F, "seven_day"),
    );
    reading.scoped = ScopedList::Listed(vec![scoped("sonnet", F)]);
    verify(
        [("monthly", statement(&reading, &policy, 0.0))],
        dated(1, M, "monthly"),
    );
}

fn login(account: &str, credential: &str, method: &str) -> ListedCredential {
    ListedCredential {
        id: credential.into(),
        account_id: Some(account.into()),
        refresh_adapter: (method == "oauth").then(|| "claude".into()),
        provider_ids: vec![PROVIDER.into()],
        credential_type: method.into(),
        auth_method: Some(method.into()),
        categories: vec!["llm-provider".into()],
        state: "active".into(),
        ..Default::default()
    }
}

fn fixture(
    rows: Vec<ListedCredential>,
    readings: &[(&str, &str, Value)],
    listed_at: i64,
) -> ClassContext {
    let scratch = ScratchDir::new("pool-reset-evidence");
    let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "pool-reset-evidence",
        scratch.path().join("routing.db").to_string_lossy(),
    ))
    .unwrap();
    let fact = crate::tests::fact(PROVIDER, MODEL);
    store
        .upsert_fact(&fact, striatum_core::FactSource::Override)
        .unwrap();
    let config_file = scratch.path().join("routing.jsonc");
    crate::test_config::write(
        &config_file,
        r#"{"providers":{"anthropic":{"subscription":true}}}"#,
    )
    .unwrap();
    let config = crate::config_overrides::live_config(&config_file);
    let credentials = crate::broca_credentials::SharedBrocaCredentials::default();
    let accounts = account_quota::SharedAccountQuota::default();
    let listing = ScopedCredentialListing {
        view: "pool-reset-test-view".into(),
        credentials: rows,
        ..Default::default()
    };
    {
        let mut quota = accounts.lock().unwrap();
        account_quota::apply_roster_listing(&mut quota, &listing, listed_at);
        for (account, credential, usage) in readings {
            quota.readings.readings.insert(("fixture-usage".into(), (*account).into()), account_quota::StoredReading {
                provider: "fixture-usage".into(), account_id: (*account).into(),
                entry: json!({"provider":"fixture-usage", "apiProvider":PROVIDER,
                    "account":account,"credentialRef":credential,"fetchedAt":rfc3339(NOW), "usage":usage}),
                received_at_ms: NOW, tombstoned_at_ms: None,
            });
        }
        let mut credentials = credentials.lock().unwrap();
        credentials.apply_listing(&listing, listed_at as u64);
        credentials.refresh_serving_methods(&quota, &[fact], NOW, &[]);
    }
    ClassContext::load(&store, &credentials, config, Some(&accounts), NOW).unwrap()
}

fn params() -> AccountForParams {
    serde_json::from_value(
        json!({"provider":PROVIDER,"model":MODEL,"caller":{"runner":"broca"},
        "admission_id":"request-one","conversation_key":"fixture-chat"}),
    )
    .unwrap()
}

fn precise(at: i64) -> String {
    let seconds = rfc3339(at);
    format!("{}.{:03}Z", seconds.trim_end_matches('Z'), at % 1000)
}

fn fence(account: &str, window: GeneralWindow, reset: Option<i64>) -> Fence {
    Fence {
        account_id: account.into(),
        pool: Some(PoolKey::general(window)),
        recovery_set: Vec::new(),
        observed_at_ms: NOW,
        reset: reset.map_or(ResetTime::Missing, ResetTime::At),
        retry_hint_ms: None,
        source: ConfirmationSource::BrocaAccountLimit,
    }
}

fn collected(
    classes: &ClassContext,
    params: &AccountForParams,
    fences: &[Fence],
    report: Option<Report<'_>>,
    tier: Option<ServiceTier>,
    expected: Value,
    allows: impl Fn(&str, &str) -> bool,
) {
    let mut class = RouteClass {
        rows: classes.credentials.listed_credentials().iter().collect(),
        subscription: true,
    };
    for _ in 0..2 {
        assert_eq!(
            json!(collect(
                classes,
                Request {
                    params,
                    class: Some(&class),
                    policy: &AllocatorPolicy::default(),
                    tier,
                    fences: Some(fences),
                    report,
                    keep_free_percent: 0.0,
                    running_account: None,
                    at_limit: None,
                    last_percent: None,
                    apply_size: true,
                },
                &allows
            )),
            expected
        );
        class.rows.reverse();
    }
}

#[test]
fn original_class_counts_seats_not_logins_and_preserves_known_mode_restrictions() {
    let classes = fixture(
        vec![
            login("a", "oauth:anthropic:first", "oauth"),
            login("a", "oauth:anthropic:alternate", "oauth"),
            login("b", "oauth:anthropic:second", "oauth"),
            login("blocked", "oauth:anthropic:no-model", "oauth"),
        ],
        &[],
        NOW,
    );
    let (_, _, class) = classes.build_route_roster_with_class(
        PROVIDER,
        MODEL,
        false,
        true,
        super::class_context::RosterPayment::Ordinary,
        false,
    );
    let class = class.unwrap().reborrow(&classes);
    assert_eq!(class.rows.len(), 4);
    let fences = [
        fence("a", GeneralWindow::SevenDay, Some(F)),
        fence("b", GeneralWindow::SevenDay, Some(M)),
        fence("blocked", GeneralWindow::FiveHour, Some(M - 1)),
    ];
    let mut params = params();
    params.preferred_existing_account = serde_json::from_value(json!({"account_id":"a"})).unwrap();
    params.service_tier = ServiceTier::parse("priority");
    let standard = ServiceTier::parse("standard");
    collected(
        &classes,
        &params,
        &fences,
        None,
        standard,
        dated(2, M, "seven_day"),
        |id, _| id != "blocked",
    );
    params.requested_account = params.preferred_existing_account.clone();
    collected(
        &classes,
        &params,
        &fences,
        None,
        standard,
        dated(2, M, "seven_day"),
        |id, _| id != "blocked",
    );
    collected(
        &classes,
        &params,
        &fences,
        None,
        standard,
        dated(1, F, "seven_day"),
        |id, _| id == "a",
    );
    params.requested_account = None;
    params.candidates = serde_json::from_value(json!({"view_digest":"offered", "accounts":[
        {"account_id":"b", "credential_id":"oauth:anthropic:second"}
    ]}))
    .unwrap();
    collected(
        &classes,
        &params,
        &fences,
        None,
        standard,
        dated(1, M, "seven_day"),
        |_, _| true,
    );
    collected(
        &classes,
        &params,
        &fences,
        None,
        standard,
        Value::Null,
        |_, _| false,
    );
}

#[test]
fn lifted_and_past_fences_are_judged_before_the_builder() {
    let classes = fixture(
        vec![
            login("a", "oauth:anthropic:first", "oauth"),
            login("b", "oauth:anthropic:second", "oauth"),
        ],
        &[(
            "b",
            "oauth:anthropic:second",
            json!({"primary":{"usedPercent":0,"windowMinutes":300,"resetsAt":rfc3339(F)},
            "secondary":{"usedPercent":100,"windowMinutes":10080,"resetsAt":precise(M)}}),
        )],
        NOW,
    );
    let a = fence("a", GeneralWindow::SevenDay, Some(F));
    let mut past = fence("b", GeneralWindow::FiveHour, Some(NOW - 1));
    collected(
        &classes,
        &params(),
        &[a.clone(), past.clone()],
        None,
        None,
        dated(2, F, "seven_day"),
        |_, _| true,
    );
    // The later reading lifts the short window; the week can now win.
    past.observed_at_ms = NOW - 1_000;
    collected(
        &classes,
        &params(),
        &[a, past],
        None,
        None,
        dated(2, M, "seven_day"),
        |_, _| true,
    );
}

#[test]
fn runner_report_is_one_observation_and_provider_credit_is_a_named_window() {
    let classes = fixture(
        vec![
            login("a", "oauth:anthropic:first", "oauth"),
            login("b", "oauth:anthropic:second", "oauth"),
        ],
        &[],
        NOW,
    );
    let pool = PoolKey::general(GeneralWindow::SevenDay);
    let mut stored = fence("a", GeneralWindow::SevenDay, None);
    stored.retry_hint_ms = Some(M);
    let report = Report {
        account: "a",
        credential: "oauth:anthropic:first",
        window: "seven_day",
        pool: Some(&pool),
        observed_at_ms: NOW,
        provider_reset: Some(M as u64),
        set_back: false,
        still_exhausted: true,
    };
    for (report, date) in [
        (report, dated(2, M, "seven_day")),
        (
            Report {
                provider_reset: None,
                ..report
            },
            json!({"accounts":2}),
        ),
        (
            Report {
                provider_reset: Some((NOW - 1) as u64),
                still_exhausted: false,
                ..report
            },
            json!({"accounts":2}),
        ),
        (
            Report {
                set_back: true,
                still_exhausted: false,
                ..report
            },
            Value::Null,
        ),
        (
            Report {
                window: "credit",
                pool: None,
                ..report
            },
            dated(2, M, "credit"),
        ),
        (
            Report {
                window: "credit",
                pool: None,
                provider_reset: None,
                ..report
            },
            json!({"accounts":2}),
        ),
        (
            Report {
                window: "unspecified",
                pool: None,
                ..report
            },
            json!({"accounts":2}),
        ),
    ] {
        let fences = if report.window == "seven_day" {
            std::slice::from_ref(&stored)
        } else {
            &[]
        };
        collected(
            &classes,
            &params(),
            fences,
            Some(report),
            None,
            date,
            |_, _| true,
        );
    }
}

#[test]
fn preparation_can_use_an_original_account_origin_without_loading_fences() {
    let mut classes = fixture(vec![login("a", "oauth:anthropic:first", "oauth")], &[], NOW);
    let mut stored = json!(fence("a", GeneralWindow::Reported(43200), Some(M)));
    stored["limit_window"] = json!("monthly");
    classes.replace_rechecks(vec![striatum_store::FenceRecheck {
        evidence: stored.to_string(),
        ..origin("account", "a", "oauth:anthropic:first", true)
    }]);
    let class = RouteClass {
        rows: classes.credentials.listed_credentials().iter().collect(),
        subscription: true,
    };
    let params = params();
    let policy = AllocatorPolicy::default();
    assert_eq!(
        json!(collect(
            &classes,
            Request {
                params: &params,
                class: Some(&class),
                policy: &policy,
                tier: None,
                fences: None,
                report: None,
                keep_free_percent: 0.0,
                running_account: None,
                at_limit: None,
                last_percent: None,
                apply_size: true
            },
            |_, _| true
        )),
        dated(1, M, "monthly")
    );
}

#[test]
fn a_named_credit_origin_is_distinct_from_a_key_billing_wall() {
    let rows = vec![
        login("a", "apikey:anthropic:metered", "apikey"),
        login("b", "oauth:anthropic:second", "oauth"),
    ];
    let mut classes = fixture(rows, &[], NOW);
    let mut block = origin("non_quota_route", "a", "apikey:anthropic:metered", false);
    block.evidence = json!([F, NOW, "credit", null]).to_string();
    classes.replace_rechecks(vec![block.clone()]);
    collected(
        &classes,
        &params(),
        &[],
        None,
        None,
        json!({"accounts":2}),
        |_, _| true,
    );
    let report = Report {
        account: "a",
        credential: "apikey:anthropic:metered",
        window: "credit",
        pool: None,
        observed_at_ms: NOW,
        provider_reset: Some(M as u64),
        set_back: false,
        still_exhausted: true,
    };
    collected(
        &classes,
        &params(),
        &[],
        Some(report),
        None,
        dated(2, M, "credit"),
        |_, _| true,
    );
    block.evidence = json!([F, NOW]).to_string();
    classes.replace_rechecks(vec![block]);
    collected(&classes, &params(), &[], None, None, Value::Null, |_, _| {
        true
    });
}

#[test]
fn a_route_origin_needs_evidence_of_the_same_reported_pool() {
    let credential = "oauth:anthropic:first";
    let mut classes = fixture(vec![login("a", credential, "oauth")], &[], NOW);
    let pool = PoolKey::general(GeneralWindow::SevenDay);
    let other_pool = PoolKey {
        name: Some("fixture-pool".into()),
        ..pool.clone()
    };
    let report = Report {
        account: "a",
        credential,
        window: "seven_day",
        pool: Some(&pool),
        observed_at_ms: NOW,
        provider_reset: Some(M as u64),
        set_back: false,
        still_exhausted: true,
    };
    let block = origin("non_quota_route", "a", credential, false);
    for (evidence, expected) in [
        (
            json!([F, NOW, "seven_day", {"used_percent":60.0,"pool":pool}]),
            dated(1, M, "seven_day"),
        ),
        (
            json!([F, NOW, "seven_day", {"used_percent":60.0,"pool":other_pool}]),
            json!({"accounts":1}),
        ),
        (json!([F, NOW, "seven_day"]), json!({"accounts":1})),
        (json!([F, NOW]), Value::Null),
    ] {
        classes.replace_rechecks(vec![striatum_store::FenceRecheck {
            evidence: evidence.to_string(),
            ..block.clone()
        }]);
        collected(
            &classes,
            &params(),
            &[],
            Some(report),
            None,
            expected,
            |_, _| true,
        );
    }
}

#[test]
fn unknown_roster_tier_and_credit_do_not_guess_a_count() {
    let rows = || {
        vec![
            login("a", "oauth:anthropic:first", "oauth"),
            login("key", "apikey:anthropic:metered", "apikey"),
        ]
    };
    let mut classes = fixture(rows(), &[], NOW);
    let fences = [fence("a", GeneralWindow::SevenDay, Some(F))];
    let params = params();
    assert!(collect(
        &classes,
        Request {
            params: &params,
            class: None,
            policy: &AllocatorPolicy::default(),
            tier: None,
            fences: Some(&fences),
            report: None,
            keep_free_percent: 0.0,
            running_account: None,
            at_limit: None,
            last_percent: None,
            apply_size: true
        },
        |_, _| true
    )
    .is_none());
    let stale_listing = fixture(rows(), &[], NOW - 25 * 60 * 60_000);
    collected(
        &stale_listing,
        &params,
        &fences,
        None,
        None,
        Value::Null,
        |_, _| true,
    );
    let priority = ServiceTier::parse("priority").expect("non-standard fixture tier");
    collected(
        &classes,
        &params,
        &fences,
        None,
        Some(priority),
        Value::Null,
        |_, _| true,
    );
    classes.withheld_credit.insert(
        "apikey:anthropic:metered".into(),
        BoughtCredit {
            unread: true,
            plan_pays_again_at: Some(M),
        },
    );
    collected(
        &classes,
        &params,
        &fences,
        None,
        None,
        Value::Null,
        |_, _| true,
    );
    collected(
        &classes,
        &params,
        &fences,
        None,
        None,
        dated(1, F, "seven_day"),
        |id, _| id != "key",
    );
}

#[test]
fn a_withheld_key_counts_only_when_its_full_plan_window_can_pay_again() {
    for (used, provider_reset, expected) in [
        (100, Some(M), dated(2, M, "seven_day")),
        (100, None, dated(2, F, "seven_day")),
        (20, Some(M), dated(1, F, "seven_day")),
    ] {
        let mut classes = fixture(
            vec![
                login("a", "oauth:anthropic:first", "oauth"),
                login("key", "apikey:anthropic:metered", "apikey"),
            ],
            &[(
                "key",
                "apikey:anthropic:metered",
                json!({"secondary":{"usedPercent":used,
                "windowMinutes":10080,"resetsAt":provider_reset.map(precise)}}),
            )],
            NOW,
        );
        classes.withheld_credit.insert(
            "apikey:anthropic:metered".into(),
            BoughtCredit {
                unread: false,
                plan_pays_again_at: Some(M - 7_000),
            },
        );
        collected(
            &classes,
            &params(),
            &[fence("a", GeneralWindow::SevenDay, Some(F))],
            None,
            None,
            expected,
            |_, _| true,
        );
    }
}

fn origin(
    kind: &str,
    account: &str,
    credential: &str,
    quota: bool,
) -> striatum_store::FenceRecheck {
    striatum_store::FenceRecheck {
        kind: kind.into(),
        account_id: Some(account.into()),
        credential_id: Some(credential.into()),
        provider: PROVIDER.into(),
        model: Some(MODEL.into()),
        evidence_at: NOW,
        quota,
        origin_key: "[]".into(),
        evidence: "{}".into(),
        console_credit_micros_at_refusal: None,
        size_class: None,
        principal: None,
        admission_id: None,
        classified: true,
        next_recheck_at: NOW + 60_000,
        reset_check_at: None,
        last_claimed_at: Some(NOW),
        claim_owner: Some("fixture-selection".into()),
        early_billing_probe: false,
        cleared_models: Vec::new(),
    }
}

#[test]
fn a_claimed_quota_probe_counts_but_sign_in_billing_size_and_transient_blocks_do_not() {
    let mut signed_out = login("signed-out", "oauth:anthropic:signed-out", "oauth");
    signed_out.condition = Some(cortexkit_claustrum_client::ListedCredentialCondition {
        reason: "needs_reauth".into(),
        since_ms: NOW as u64,
    });
    let mut classes = fixture(
        vec![
            login("a", "oauth:anthropic:first", "oauth"),
            login("pause", "oauth:anthropic:paused", "oauth"),
            login("billing", "apikey:anthropic:billing", "apikey"),
            login("size", "oauth:anthropic:small", "oauth"),
            signed_out,
        ],
        &[],
        NOW,
    );
    classes.refusals.push(
        striatum_core::route_state_store::CredentialEntitlementFence {
            provider_id: PROVIDER.into(),
            credential_id: "apikey:anthropic:billing".into(),
            code: "BILLING_ERROR".into(),
            listing_fingerprint: None,
            observed_at_ms: NOW,
            console_credit_micros_at_refusal: Some(0),
        },
    );
    let size_class = striatum_core::accounts::input_size_class(0);
    classes
        .size_refusals
        .push(striatum_store::AccountSizeRefusal {
            provider: PROVIDER.into(),
            credential_id: "oauth:anthropic:small".into(),
            model: MODEL.into(),
            size_class,
            expires_at: F,
            observed_at: NOW,
        });
    let fence = fence("a", GeneralWindow::SevenDay, Some(F));
    classes.replace_rechecks(vec![
        origin("transient_route", "pause", "oauth:anthropic:paused", false),
        striatum_store::FenceRecheck {
            size_class: Some(i64::from(size_class)),
            ..origin("non_quota_size", "size", "oauth:anthropic:small", false)
        },
        striatum_store::FenceRecheck {
            evidence: json!(fence).to_string(),
            ..origin("account", "a", "oauth:anthropic:first", true)
        },
    ]);
    let fences = [
        fence,
        super::tests::fence("pause", GeneralWindow::SevenDay, Some(M)),
    ];
    collected(
        &classes,
        &params(),
        &fences,
        None,
        None,
        dated(1, F, "seven_day"),
        |_, _| true,
    );
    collected(
        &classes,
        &params(),
        &fences[1..],
        None,
        None,
        Value::Null,
        |_, _| true,
    );
}
