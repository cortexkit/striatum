//! A plan whose provider refuses calls for a used-up month while the account's
//! usage reading shows only a five-hour and a weekly window with headroom.

use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

const RUNNER: &str = "broca";
const HEAD: &str = "class-owner";
const PLAN: &str = "example-plan";
const OTHER: &str = "example-spare";
const ACCOUNT: &str = "example-plan-account";
const LOGIN: &str = "apikey:example-plan";
const AT: i64 = 1_795_700_000_000;
const MINUTE: i64 = 60_000;
/// A model whose plan reports a weekly window for its family alone.
const FAMILY_MODEL: &str = "claude-fable-5-2";
/// Another model of the same plan, outside that family.
const SIBLING: &str = "sibling";
const SUBJECT: &str = "ck.box_test.event.broca.route_fact.v1";

struct Plan {
    harness: Arc<Harness>,
    model: String,
    runner: Route,
    head: Route,
}

fn plan_facts(model: &str) -> [striatum_core::ModelFact; 3] {
    [(PLAN, model), (PLAN, SIBLING), (OTHER, "model")].map(|(provider, model)| {
        let mut fact = super::super::account_classes_tests::account_fact(provider);
        fact.model_id = model.into();
        fact.auth_methods = Some(vec!["apikey".into()]);
        fact.billing_plane.as_mut().unwrap().kind = "subscription".into();
        fact
    })
}

/// List both plans' sign-ins and what the runner serves, as of `at`. Routing
/// stops trusting either once it is minutes old.
fn list_sign_ins(harness: &Harness, model: &str, at: i64) {
    let facts = plan_facts(model);
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "plan-sign-ins".into(),
            credentials: [PLAN, OTHER]
                .into_iter()
                .map(|provider| ListedCredential {
                    id: format!("apikey:{provider}"),
                    account_id: Some(format!("{provider}-account")),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec![provider.into()],
                    serves: vec![provider.into()],
                    credential_type: "apikey".into(),
                    auth_method: Some("apikey".into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        at as u64,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, at, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    credentials.publish_plan_prices(&json!({"prices": []}));
    super::super::conformance_tests::publish_fixture_providers(
        &mut credentials,
        RUNNER,
        &[PLAN, OTHER],
        true,
    );
    harness.set_credentials(credentials);
}

async fn plan(model: &str) -> Plan {
    let harness = Harness::new("used-up-month");
    let facts = plan_facts(model);
    harness.install_facts(&facts);
    for fact in &facts {
        super::super::account_classes_tests::catalog_fact(&harness, fact);
    }
    list_sign_ins(&harness, model, AT);
    harness.edit_config(|config| {
        for provider in [PLAN, OTHER] {
            config["providers"][provider]["subscription"] = json!(true);
        }
        config["runners"] = json!([{"module":RUNNER,"via_vault":true}]);
        config["consumers"] = json!({
            "mason":{"owner":HEAD,"mode":"demand"},
            "sage":{"owner":HEAD,"mode":"ladder",
                "ladder":[format!("{PLAN}/{model}"), format!("{OTHER}/model")]}});
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    let head = harness.bind(reserved(HEAD), None).await;
    Plan {
        harness,
        model: model.into(),
        runner,
        head,
    }
}

/// Publish the plan's reading: 9 % of five hours and 3 % of the week used,
/// with `extra` merged into its usage.
fn publish_reading(at: i64, extra: &Value) {
    let mut usage = json!({
        "primary":{"usedPercent":9.0,"windowKind":"five_hour","windowMinutes":300},
        "secondary":{"usedPercent":3.0,"windowKind":"weekly","windowMinutes":10080}});
    for (name, window) in extra.as_object().unwrap() {
        usage[name] = window.clone();
    }
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "example-source",
        &serde_json::to_vec(&json!({"result":[{"provider":"example-source",
            "apiProvider":PLAN, "account":ACCOUNT, "source":"vault",
            "fetchedAt":crate::account_selection::rfc3339(at), "usage":usage}],
            "completeProviders":["example-source"]}))
        .unwrap(),
        at,
    )
    .unwrap();
}

impl Plan {
    /// A fresh sign-in listing and a fresh usage reading, as of `at`.
    fn refresh(&self, at: i64, usage: &Value) {
        list_sign_ins(&self.harness, &self.model, at);
        publish_reading(at, usage);
    }

    fn pin(&self) -> String {
        format!("{PLAN}/{}", self.model)
    }

    async fn admit(&self, id: &str, model: &str) -> (FrameType, Value) {
        self.runner
            .call(
                "route.account_for",
                &json!({"provider":PLAN, "model":model, "conversation_key":id,
                    "admission_id":id, "hold_wait_max_s":0}),
            )
            .await
    }

    fn blocks(&self) -> Vec<striatum_store::AccountPoolFenceRow> {
        self.harness
            .store()
            .account_read(|tx| tx.active_pool_fences(PLAN))
            .unwrap()
    }

    async fn select(&self, consumer: &str, pin: Option<&str>) -> (FrameType, Value) {
        let mut request = json!({"consumer":consumer, "requirements":{"iq":30}});
        if let Some(pin) = pin {
            request["pin"] = json!(pin);
        }
        self.head.call("route.select", &request).await
    }

    async fn report(&self, admission: &str, window: Option<&str>, at: i64) {
        result(
            self.runner
                .call("route.account_observe", &limit(admission, window, at))
                .await,
        );
    }
}

/// The runner's report that the provider refused `admission` for a used-up
/// limit. It names no reset time.
fn limit(admission: &str, window: Option<&str>, at: i64) -> Value {
    let mut body = json!({"event_id":format!("limit-{admission}"),
        "kind":"account_limit_exhausted", "admission_id":admission,
        "served_account_id":ACCOUNT, "credential_id":LOGIN, "observed_at_ms":at});
    if let Some(window) = window {
        body["limit_window"] = json!(window);
    }
    body
}

/// The weekly window a reading carries for one model family alone.
fn family_week() -> Value {
    json!({"extraRateWindows":[{"id":"Fable","title":"7 Day (Fable)","window":{
        "usedPercent":5.0,"windowKind":"weekly","windowMinutes":10080}}]})
}

fn route_of(reply: &(FrameType, Value)) -> &str {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"]["route"]["provider"].as_str().unwrap()
}

/// Both surfaces keep the plan's account out and say why, and work that is
/// not tied to the plan goes to the other provider.
async fn assert_month_blocks(plan: &Plan, id: &str) {
    assert_eq!(plan.blocks().len(), 1, "{id}: the block stands");
    for model in [plan.model.as_str(), SIBLING] {
        let refused = plan.admit(&format!("{id}-{model}"), model).await;
        assert_eq!(refused.0, FrameType::Error, "{id} {model}: {}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
        assert_eq!(
            refused.1["detail"]["limit_window"], "monthly",
            "{}",
            refused.1
        );
    }
    let pinned = plan.select("mason", Some(&plan.pin())).await;
    assert_eq!(pinned.0, FrameType::Error, "{id}: {}", pinned.1);
    assert_eq!(pinned.1["code"], "pin_unavailable", "{}", pinned.1);
    assert_eq!(
        pinned.1["detail"]["reason"], "quota_exhausted",
        "{}",
        pinned.1
    );
    assert_eq!(
        pinned.1["detail"]["limit_window"], "monthly",
        "{}",
        pinned.1
    );
    for consumer in ["mason", "sage"] {
        let moved = plan.select(consumer, None).await;
        assert_eq!(route_of(&moved), OTHER, "{id} {consumer}: {}", moved.1);
    }
}

#[tokio::test]
async fn a_used_up_month_outlives_five_hour_and_weekly_headroom() {
    for (model, usage) in [("model", json!({})), (FAMILY_MODEL, family_week())] {
        let _clock = crate::InjectedClock::set(AT as u64);
        let plan = plan(model).await;
        plan.refresh(AT, &usage);
        for consumer in ["mason", "sage"] {
            assert_eq!(route_of(&plan.select(consumer, None).await), PLAN);
        }
        result(plan.admit("job", model).await);

        // The runner's report arrives on the bus, as it does in production.
        let handler = plan.harness.fact_handler();
        let (bus, mut cursor) = bus(&handler).await;
        cursor.expect_finished = false;
        let limit =
            json!({"op":"route.account_observe", "params":limit("job", Some("monthly"), AT)});
        let bytes = serde_json::to_vec(&limit).unwrap();
        super::digest_tests::consume_notice(
            &handler,
            &bus,
            &mut cursor,
            SUBJECT,
            "limit-job",
            digest_headers(ContentDigest::of_bytes(&bytes)),
            &bytes,
        )
        .await;
        assert_eq!((cursor.acks, cursor.terms), (1, 0));

        assert_month_blocks(&plan, "reported").await;
        for minutes in [1, 2, 14] {
            let now = AT + minutes * MINUTE;
            let _now = crate::InjectedClock::set(now as u64);
            plan.refresh(now, &usage);
            assert_month_blocks(&plan, &format!("{model}-{minutes}")).await;
        }
    }
}

/// The settings page's task preview reads the same block. Its picks stay the
/// same when the plan is assumed to be out of quota as well.
#[tokio::test]
async fn a_task_preview_moves_off_a_plan_with_a_used_up_month() {
    use super::super::task_preview::{DemandPoint, Readiness};
    use super::super::task_preview_tests::agree_over_grid;
    let _clock = crate::InjectedClock::set(AT as u64);
    let plan = plan("model").await;
    plan.refresh(AT, &json!({}));
    let operator = plan.harness.bind(json!({"kind":"direct"}), None).await;
    let points = [0.0, 100.0].map(|iq| DemandPoint { iq, eq: None });
    for consumer in ["mason", "sage"] {
        let rows = agree_over_grid(&plan.harness, json!({"consumer":consumer})).await;
        let picked = rows[0]["pick"]["route"].as_str().unwrap();
        assert!(picked.starts_with(PLAN), "{consumer}: {picked}");
    }
    result(plan.admit("job", "model").await);
    plan.report("job", Some("monthly"), AT).await;
    assert_eq!(plan.blocks().len(), 1);
    // Inside the first fifteen minutes no job may test the block again.
    let now = AT + 14 * MINUTE;
    let _now = crate::InjectedClock::set(now as u64);
    plan.refresh(now, &json!({}));
    for consumer in ["mason", "sage"] {
        let rows = agree_over_grid(&plan.harness, json!({"consumer":consumer})).await;
        assert!(rows
            .iter()
            .all(|row| row["pick"]["route"] == "example-spare/model"));
        let real = operator.task_preview(consumer, &points, &[], None).await;
        let assumed = operator
            .task_preview(consumer, &points, &[PLAN], None)
            .await;
        assert_eq!(real.outcomes, assumed.outcomes, "{consumer}");
        for answer in [&real, &assumed] {
            for candidate in &answer.candidates {
                assert_eq!(
                    matches!(candidate.readiness, Readiness::OutOfQuota { .. }),
                    candidate.provider == PLAN,
                    "{consumer}: {candidate:?}"
                );
            }
            if consumer == "sage" {
                let states: Vec<_> = answer
                    .ladder
                    .iter()
                    .flatten()
                    .map(|entry| matches!(entry.state, Readiness::OutOfQuota { .. }))
                    .collect();
                assert_eq!(states, [true, false]);
            }
        }
    }
}

#[tokio::test]
async fn only_a_monthly_window_with_headroom_ends_the_block() {
    type Shape = fn(f64) -> Value;
    let shapes: [(&str, Shape); 4] = [
        ("named window with a length", |used| {
            json!({"extraRateWindows":[{"id":"example-monthly","title":"Monthly","window":{
                "usedPercent":used,"windowKind":"monthly","windowMinutes":43_200}}]})
        }),
        ("named window without a length", |used| {
            json!({"extraRateWindows":[{"id":"example-monthly","windowKind":"monthly",
                "window":{"usedPercent":used}}]})
        }),
        ("named window of 31 days without a kind", |used| {
            json!({"extraRateWindows":[{"id":"example-billing","window":{
                "usedPercent":used,"windowMinutes":44_640}}]})
        }),
        (
            "account window without a length",
            |used| json!({"tertiary":{"usedPercent":used,"windowKind":"monthly"}}),
        ),
    ];
    for (name, usage) in shapes {
        let _clock = crate::InjectedClock::set(AT as u64);
        let plan = plan("model").await;
        plan.refresh(AT, &json!({}));
        result(plan.admit("job", "model").await);
        plan.report("job", Some("monthly"), AT).await;
        // A reading that shows the month used up also holds the recovery
        // test back, which would otherwise come due after fifteen minutes.
        for minutes in [1, 16] {
            let now = AT + minutes * MINUTE;
            let _now = crate::InjectedClock::set(now as u64);
            plan.refresh(now, &usage(100.0));
            assert_month_blocks(&plan, &format!("{name} full {minutes}")).await;
        }
        let now = AT + 17 * MINUTE;
        let _now = crate::InjectedClock::set(now as u64);
        plan.refresh(now, &usage(40.0));
        let admitted = plan.admit("next-month", "model").await;
        assert_eq!(admitted.0, FrameType::Response, "{name}: {}", admitted.1);
        assert!(plan.blocks().is_empty(), "{name}: the block is retired");
        assert_eq!(
            route_of(&plan.select("mason", Some(&plan.pin())).await),
            PLAN
        );
    }
}

#[tokio::test]
async fn reports_naming_another_window_or_none_keep_their_recovery_rules() {
    for (window, cleared_by_headroom) in [
        (None, true),
        (Some("five_hour"), true),
        (Some("seven_day"), true),
        // Not contract window names: routing knows no length for them, so no
        // window of the reading speaks for them.
        (Some("weekly"), false),
        (Some("daily"), false),
    ] {
        let _clock = crate::InjectedClock::set(AT as u64);
        let plan = plan("model").await;
        plan.refresh(AT, &json!({}));
        result(plan.admit("job", "model").await);
        plan.report("job", window, AT).await;
        assert_eq!(plan.blocks().len(), 1, "{window:?}");
        let refused = plan.admit("refused", "model").await;
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);

        let now = AT + MINUTE;
        let _now = crate::InjectedClock::set(now as u64);
        plan.refresh(now, &json!({}));
        let next = plan.admit("next", "model").await;
        assert_eq!(
            next.0 == FrameType::Response,
            cleared_by_headroom,
            "{window:?}: {}",
            next.1
        );
        assert_eq!(plan.blocks().is_empty(), cleared_by_headroom, "{window:?}");
    }
}

#[tokio::test]
async fn an_undated_month_costs_one_job_every_fifteen_minutes() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let plan = plan("model").await;
    plan.refresh(AT, &json!({}));
    result(plan.admit("job", "model").await);
    plan.report("job", Some("monthly"), AT).await;
    let mut tested = Vec::new();
    for minute in 1..=46 {
        let now = AT + minute * MINUTE;
        let _now = crate::InjectedClock::set(now as u64);
        plan.refresh(now, &json!({}));
        for id in ["first", "second"] {
            let id = format!("{id}-{minute}");
            if plan.admit(&id, "model").await.0 == FrameType::Response {
                // The test is a real job, and its own refusal is the answer.
                plan.report(&id, Some("monthly"), now).await;
                tested.push(minute);
            }
        }
        assert_eq!(plan.blocks().len(), 1);
    }
    assert_eq!(tested, [15, 30, 45]);
}

#[tokio::test]
async fn the_job_that_tests_a_used_up_month_moves_only_by_selecting_again() {
    for consumer in ["mason", "sage"] {
        let _clock = crate::InjectedClock::set(AT as u64);
        let plan = plan("model").await;
        plan.refresh(AT, &json!({}));
        result(plan.admit("job", "model").await);
        plan.report("job", Some("monthly"), AT).await;

        let due = AT + 15 * MINUTE;
        let _due = crate::InjectedClock::set(due as u64);
        plan.refresh(due, &json!({}));
        let selected = plan.select(consumer, None).await;
        assert_eq!(route_of(&selected), PLAN, "{consumer} tests the plan");
        let decision = &selected.1["result"]["decision_id"];
        let model = &selected.1["result"]["route"]["model"];
        result(
            plan.runner
                .call(
                    "route.account_for",
                    &json!({"provider":PLAN, "model":model, "decision_id":decision,
                        "conversation_key":"test", "admission_id":"test"}),
                )
                .await,
        );
        result(
            plan.runner
                .call(
                    "route.account_observe",
                    &json!({"event_id":"start-test", "kind":"admission_started",
                        "admission_id":"test", "run_id":"run"}),
                )
                .await,
        );
        plan.report("test", Some("monthly"), due).await;

        // The contract continues a run only after a five-hour or weekly limit.
        let continued = plan
            .runner
            .call(
                "route.account_for",
                &json!({"mode":"continue", "run_id":"run", "admission_id":"test",
                    "conversation_key":"test", "previous_decision_id":decision,
                    "selection_id":"continue-test", "exhausted":{"credential_id":LOGIN,
                        "account":ACCOUNT, "limit_window":"monthly", "observed_at_ms":due}}),
            )
            .await;
        assert_eq!(continued.1["code"], "invalid_request", "{}", continued.1);
        assert_eq!(
            continued.1["detail"]["field"], "exhausted.limit_window",
            "{}",
            continued.1
        );
        assert_month_blocks(&plan, "tested").await;
    }
}
