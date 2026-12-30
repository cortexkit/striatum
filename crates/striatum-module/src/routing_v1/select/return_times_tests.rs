use super::*;

fn one_plan() -> (Arc<Harness>, Value, String) {
    let (harness, selection) = key_fixture("apikey");
    let plan = credential("apikey", COVERED);
    relist(&harness, "fixture-one-plan", |rows| {
        rows.retain(|row| row.id == plan);
    });
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .insert(
            RUNNER.into(),
            crate::routing_v1::runners::parse_declaration(&json!({"runner":{
                "starts_sessions":true,"follows_account_choice":true,
                "harnesses":["claude-code","direct-api"],"default_harness":"direct-api"
            }}))
            .unwrap()
            .unwrap(),
        );
    harness.edit_config(|config| {
        config["consumers"]["fixture-panel"] = json!({"owner":"example-consumer"});
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    (harness, restricted(&selection), plan)
}

async fn covered_replies(
    caller: &Route,
    runner: &Route,
    selection: &Value,
    plan: &str,
    id: &str,
) -> [(FrameType, Value); 3] {
    let mut request = restricted(&admission(PROVIDER, id, false));
    offer_only(&mut request, &[plan]);
    let panel = json!({"class":"audit","consumer":"fixture-panel","seed":"fixed","harness":"direct-api","runners":[RUNNER],
        "cost":"nothing_extra","available_routes":["anthropic-platform/claude"]});
    [
        caller.call("route.select", selection).await,
        runner.call("route.account_for", &request).await,
        caller.call("route.select_panel", &panel).await,
    ]
}

fn return_times(replies: &[(FrameType, Value); 3]) -> [Option<u64>; 3] {
    let [select, admit, panel] = replies;
    [
        select.1["detail"]["reset_at_ms"].as_u64(),
        admit.1["detail"]["reset_at_ms"].as_u64(),
        panel.1["result"]["shortfall"]["detail"]["causes"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|cause| cause["reset_at_ms"].as_u64()),
    ]
}

async fn backoff(runner: &Route, plan: &str, until: u64) {
    let mut source = restricted(&admission(PROVIDER, "provider-failed", false));
    offer_only(&mut source, &[plan]);
    assert_grant(
        &ask(runner, &source).await,
        plan,
        Some("nothing_extra"),
        true,
    );
    observe(
        runner,
        "provider-failed",
        json!({"kind":"admission_started"}),
    )
    .await;
    observe(
        runner,
        "provider-failed",
        json!({"kind":"transient_backoff","retry_at_ms":until,"served_account_id":plan}),
    )
    .await;
}

#[tokio::test]
async fn covered_handlers_can_return_after_provider_backoff_ends() {
    const END: u64 = NOW + 30_000;
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection, plan) = one_plan();
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        backoff(&runner, &plan, END).await;

        let before = covered_replies(&caller, &runner, &selection, &plan, "before-backoff").await;
        let _due = crate::InjectedClock::set(END);
        let due = covered_replies(&caller, &runner, &selection, &plan, "at-backoff").await;
        let _after = crate::InjectedClock::set(END + 1);
        let after = covered_replies(&caller, &runner, &selection, &plan, "after-backoff").await;
        assert_eq!(
            return_times(&before),
            [Some(END); 3],
            "before: {before:?}; due: {due:?}; after: {after:?}"
        );
        assert_eq!(due[1].0, FrameType::Response, "{due:?}");
        assert_grant(&due[1].1["result"], &plan, Some("nothing_extra"), true);
        // An account-wide backoff expires by itself. A credential-scoped
        // cooldown, tested separately, needs a single recovery request.
        assert_eq!(after[1].0, FrameType::Response, "{after:?}");
        assert_grant(&after[1].1["result"], &plan, Some("nothing_extra"), true);
        for (now, replies) in [(END, due), (END + 1, after)] {
            let times = return_times(&replies);
            let [select, admit, panel] = &replies;
            assert!(
                (select.0 == FrameType::Response || times[0].is_some_and(|at| at > now))
                    && (admit.0 == FrameType::Response || times[1].is_some_and(|at| at > now))
                    && (panel.1["result"]["seats"]
                        .as_array()
                        .is_some_and(|seats| !seats.is_empty())
                        || times[2].is_some_and(|at| at > now)),
                "{replies:?}"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn covered_handlers_keep_the_longer_of_quota_and_provider_backoff() {
    const PAUSE: u64 = NOW + 5_000;
    const WINDOW: u64 = NOW + 60_000;
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection, plan) = one_plan();
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(WINDOW))]);
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        backoff(&runner, &plan, PAUSE).await;
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 100, Some(WINDOW))]);

        let mut before_window = Vec::new();
        for at in [NOW, PAUSE, PAUSE + 1, WINDOW - 1] {
            let _at = crate::InjectedClock::set(at);
            let id = format!("two-blocks-{at}");
            before_window.push(covered_replies(&caller, &runner, &selection, &plan, &id).await);
        }
        for at in [WINDOW, WINDOW + 1] {
            let _at = crate::InjectedClock::set(at);
            let id = format!("two-blocks-{at}");
            let replies = covered_replies(&caller, &runner, &selection, &plan, &id).await;
            assert_usage_retry(&replies, at, 3);
        }
        for replies in before_window {
            assert_eq!(return_times(&replies), [Some(WINDOW); 3], "{replies:?}");
        }
    })
    .await;
}

fn assert_usage_retry(replies: &[(FrameType, Value); 3], now: u64, delay_s: u64) {
    let [select, admit, panel] = replies;
    assert_eq!(select.0, FrameType::Error, "{replies:?}");
    assert_eq!(admit.0, FrameType::Error, "{replies:?}");
    assert_eq!(panel.1["result"]["seats"], json!([]), "{replies:?}");
    assert_eq!(
        admit.1["code"], "account_selection_unavailable",
        "{replies:?}"
    );
    assert_eq!(admit.1["detail"]["retry_after_s"], delay_s, "{replies:?}");
    assert_eq!(
        return_times(replies),
        [
            Some(now + delay_s * 1_000),
            None,
            Some(now + delay_s * 1_000)
        ],
        "{replies:?}"
    );
}

#[tokio::test]
async fn loaded_usage_without_a_reading_for_the_covered_provider_backs_off() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection, plan) = one_plan();
        key_readings(
            &harness,
            "fixture-other-provider",
            &[("fixture-other-login", NOW, 20, Some(RESET))],
        );
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let replies = covered_replies(
            &caller,
            &runner,
            &selection,
            &plan,
            "usage-provider-missing",
        )
        .await;
        assert_usage_retry(&replies, NOW, 60);
    })
    .await;
}

#[tokio::test]
async fn covered_handlers_back_off_after_usage_poll_failure() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection, plan) = one_plan();
        crate::ACCOUNT_QUOTA
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .last_insula_error = Some("fixture usage poll failed".into());
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let replies =
            covered_replies(&caller, &runner, &selection, &plan, "usage-reader-failed").await;
        assert_usage_retry(&replies, NOW, 60);
    })
    .await;
}

#[tokio::test]
async fn covered_handlers_retry_quickly_only_before_loading_or_just_after_staleness() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (before, selection, plan) = one_plan();
        let harness = super::super::rule_sources::reopen(&before);
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let missing = covered_replies(&caller, &runner, &selection, &plan, "no-usage").await;
        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW - 3_600_000, 20, Some(RESET))],
        );
        let old = covered_replies(&caller, &runner, &selection, &plan, "old-usage").await;
        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW - 5 * 60_000, 20, Some(RESET))],
        );
        let just_aged =
            covered_replies(&caller, &runner, &selection, &plan, "just-stale-usage").await;
        harness.set_quota_cache_for_test(crate::QuotaCache {
            source: crate::quota_cache::QuotaSource::for_test(Some(false)),
            ..Default::default()
        });
        let absent = covered_replies(&caller, &runner, &selection, &plan, "source-absent").await;
        assert_usage_retry(&missing, NOW, 3);
        assert_usage_retry(&old, NOW, 60);
        assert_usage_retry(&just_aged, NOW, 3);
        assert_eq!(
            absent[1].1["detail"]["reason"], "none_without_extra_cost",
            "{absent:?}"
        );
        assert!(
            absent[1].1["detail"]["retry_after_s"].is_null(),
            "{absent:?}"
        );
        assert_eq!(return_times(&absent), [None; 3], "{absent:?}");
    })
    .await;
}
