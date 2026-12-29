use std::collections::BTreeMap;
use std::sync::Arc;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::model_identity::CapacityLookup;
use striatum_core::model_router::{select_model_route, ModelRouteStateSnapshot, RouteRuntimeState};
use striatum_core::{
    FactSource, ModelFact, RouteStateStore, SelectModelRouteInput, SelectedModelRoute,
};
use striatum_store::{ClosedTaskUsage, TaskTokenTotals};
use subc_protocol::FrameType;

use super::super::{consumers, efforts, panels_tests, select, task_preview, Deps, Refusal};
use super::{install_catalog, reserved, Harness, Route};

const CATALOG: &str = "gradebook";
const KEY: &str = "apikey:gradebook:serving-key";
const TEAM_RUNNER: &str = "team-runner";
const NESTED_RUNNER: &str = "nested-runner";

fn facts(provider: &str) -> [ModelFact; 3] {
    [
        panels_tests::in_memory_fact(provider, "team", Some("small")),
        panels_tests::in_memory_fact(provider, "team", Some("large")),
        panels_tests::in_memory_fact(provider, "team/small", None),
    ]
}

fn assert_selection(selected: SelectedModelRoute, expected: (&str, &str, Option<&str>, &str)) {
    let wire = serde_json::to_value(&selected).unwrap();
    assert_eq!(
        (
            selected.model.provider_id.as_str(),
            selected.model.model_id.as_str(),
            selected.prompt_params.variant.as_deref(),
            wire["capacityKey"].as_str().unwrap(),
        ),
        expected,
    );
}

#[test]
fn automatic_selection_applies_in_memory_walls_and_pressure_to_their_own_routes() {
    let [small, large, nested] = facts("p");
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: [
            (
                small.route_id().to_owned_id(),
                RouteRuntimeState {
                    failure_backoff_until: Some(3_500.0),
                    ..Default::default()
                },
            ),
            (
                nested.route_id().to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(2_500.0),
                    ..Default::default()
                },
            ),
        ]
        .into(),
        by_capacity: [
            (
                small.route_id().capacity().to_owned_id(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(1_500.0),
                    quota_pressure: Some(0.8),
                    ..Default::default()
                },
            ),
            (
                nested.route_id().capacity().to_owned_id(),
                RouteRuntimeState {
                    quota_pressure: Some(0.2),
                    ..Default::default()
                },
            ),
        ]
        .into(),
        ..Default::default()
    };
    let pick = |snapshot: &ModelRouteStateSnapshot| {
        let facts = vec![small.clone(), large.clone(), nested.clone()];
        let mut available_models = striatum_core::RouteSet::default();
        for fact in &facts {
            available_models.insert_row(fact.route_id());
        }
        select_model_route(SelectModelRouteInput {
            target_agent: "selection-regression".into(),
            target_is_head: false,
            requirements: striatum_core::ModelRequirements { iq: 10.0, eq: 0.0 },
            available_models,
            facts,
            runtime_snapshot: Some(snapshot.clone()),
            exclude_route_keys: vec![],
            operator_exclude_keys: vec![],
            computed_operator_exclusions: vec![],
            required_capabilities: None,
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        })
    };
    let rejected = |rows: Vec<striatum_core::model_router::RejectedRoute>| {
        rows.into_iter()
            .map(|row| (row.route_id, row.reason))
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        rejected(pick(&snapshot).unwrap_err().rejected),
        BTreeMap::from([
            (small.route_id().to_owned_id(), "quota_exhausted".into()),
            (large.route_id().to_owned_id(), "quota_exhausted".into()),
            (nested.route_id().to_owned_id(), "cooldown_active".into()),
        ]),
    );
    snapshot.now = 2_000.0;
    let selected = pick(&snapshot).unwrap();
    assert_eq!(
        rejected(selected.rejected.clone()),
        BTreeMap::from([
            (small.route_id().to_owned_id(), "backoff_active".into()),
            (nested.route_id().to_owned_id(), "cooldown_active".into()),
        ]),
    );
    assert_selection(selected, ("p", "team", Some("large"), "p/team"));

    // Both capacities can now run; only their different pressure can change
    // the winner. The exact backoff on small remains active in both picks.
    snapshot.now = 3_000.0;
    assert_selection(
        pick(&snapshot).unwrap(),
        ("p", "team/small", None, "p/team/small"),
    );
    snapshot
        .by_capacity
        .get_mut(small.route_id().capacity() as &dyn CapacityLookup)
        .unwrap()
        .quota_pressure = Some(0.1);
    assert_selection(
        pick(&snapshot).unwrap(),
        ("p", "team", Some("large"), "p/team"),
    );
}

struct ServingFixture {
    harness: Arc<Harness>,
    owner: Route,
    credentials: crate::SharedBrocaCredentials,
}

impl ServingFixture {
    async fn new() -> Self {
        let harness = Harness::new("selection-identities");
        let mut catalog = fixture::catalog();
        let mut base = catalog.models[0].clone();
        base.provider = CATALOG.into();
        base.model = "team".into();
        base.priced_per_token = true;
        base.family = Some("team-family".into());
        let mut nested = base.clone();
        nested.model = "team/small".into();
        nested.family = Some("nested-family".into());
        catalog.models = vec![base, nested];

        catalog.accounts.truncate(1);
        let account = &mut catalog.accounts[0];
        account.provider = "p".into();
        account.account_id = "serving-account".into();
        account.credential_id = KEY.into();
        account.method = "apikey".into();
        account.serves = vec![CATALOG.into()];
        catalog.runners.truncate(2);
        for (runner, (module, capacity)) in catalog
            .runners
            .iter_mut()
            .zip([(TEAM_RUNNER, "p/team"), (NESTED_RUNNER, "p/team/small")])
        {
            runner.module = module.into();
            runner.route_keys = vec![capacity.into()];
            runner.harnesses = None;
            runner.default_harness = None;
            runner.starts_sessions = true;
        }
        install_catalog(&harness, &catalog);
        super::super::conformance_tests::install_panel_families(&harness, &catalog);
        harness.edit_config(|config| {
            config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal","mode":"demand"});
            config["providers"]["p"]["pin_only"] = json!(false);
            config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        });
        let credentials = harness.credentials();
        {
            let mut view = credentials.lock().unwrap();
            for module in [TEAM_RUNNER, NESTED_RUNNER] {
                view.runner_declarations
                    .get_mut(module)
                    .unwrap()
                    .follows_account_choice = true;
            }
            let rate = json!({"state":"priced","currency":"USD","units":1,"exponent":0});
            // Both capacities share the same published billing plane and rate;
            // the task profile, not list price, should switch the automatic pick.
            let plane = json!({
                "plane":{"provider_id":CATALOG,"auth_method":"apikey","kind":"upstream"},
                "models":{
                    "gradebook/team":{"rate.output":rate},
                    "gradebook/team/small":{"rate.output":rate},
                },
            });
            let billing = view
                .billing_catalog
                .clone()
                .with_test_plane(&serde_json::to_vec(&plane).unwrap());
            view.publish_billing_catalog(billing);
        }
        let owner = harness.bind(reserved("prefrontal"), None).await;
        Self {
            harness,
            owner,
            credentials,
        }
    }

    fn deps(&self) -> Deps<'_> {
        Deps {
            quota_cache: self.harness.quota_cache_for_test(),
            store: self.harness.store(),
            settings: crate::request_settings::RequestSettings::read(
                &self.harness.config_path_for_test(),
            ),
            broca_credentials: &self.credentials,
        }
    }

    fn inputs(&self, deps: &Deps<'_>, facts: Vec<ModelFact>) -> select::RequestInputs {
        let config = self.harness.operator_config();
        let mut shared = select::RequestInputs::for_page(
            deps,
            config.clone(),
            consumers::effective(&config),
            deps.store.get_selection_catalog().unwrap(),
            facts,
        );
        assert_eq!(
            shared.catalog_targets.get("p").map(String::as_str),
            Some(CATALOG)
        );
        Arc::make_mut(&mut shared.efforts.models).insert(
            "p/team".into(),
            efforts::test_graded("small", &["small", "large"]),
        );
        shared
    }

    async fn evaluate(
        &self,
        inputs: &select::RequestInputs,
        extra: Value,
    ) -> Result<Value, Refusal> {
        let deps = self.deps();
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let mut params = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":0}});
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let view = select::Evaluation {
            accounts: &accounts,
            inputs,
            iq: 0.0,
            eq: None,
            evidence: Default::default(),
            effort_diagnostics: Default::default(),
            task: None,
        };
        select::evaluate(
            &params,
            &self.owner.caller_for_test(),
            &deps,
            &view,
            &select::live_profile_lookup,
        )
        .await
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let (kind, reply) = self.owner.call(method, &params).await;
        assert_eq!(kind, FrameType::Response, "{method} {params}: {reply}");
        reply["result"].clone()
    }

    fn assert_bound(
        &self,
        answer: &Value,
        model: &str,
        effort: Option<&str>,
        runner: &str,
        key: &str,
    ) {
        assert_eq!(
            (
                &answer["route"]["provider"],
                &answer["route"]["model"],
                &answer["route"]["variant"]
            ),
            (&json!("p"), &json!(model), &json!(effort)),
            "{answer}",
        );
        let id = answer["decision_id"].as_str().unwrap();
        let store = self.harness.store();
        let ledger = store.get_decision_by_id(id).unwrap().unwrap();
        assert_eq!(ledger.selected_route_key.as_deref(), Some(key));
        assert_eq!(ledger.selected_variant.as_deref(), effort);
        let bound = store.bound_decision(id).unwrap().unwrap();
        assert_eq!(bound.binding.runner_module, runner);
        assert!(!bound.facts.login_not_required);
        assert_eq!(
            answer["runner"]["auth"],
            json!({"pool":"p","credential_id":KEY})
        );
    }
}

#[tokio::test]
async fn selection_lists_disambiguate_capacity_effort_and_unknown_alias_names() {
    let fixture = ServingFixture::new().await;
    let deps = fixture.deps();
    let [graded, _, nested] = facts(CATALOG);
    let shared = fixture.inputs(&deps, vec![graded, nested]);
    let evaluate = |extra| fixture.evaluate(&shared, extra);
    let small = json!({"provider":"p","model":"team","variant":"small"});
    let nested = json!({"provider":"p","model":"team/small"});

    for (extra, variant) in [
        (
            json!({"eligible_routes":[&small],"available_routes":["p/missing","p/team"],"exclude":["p/team/small"]}),
            json!("small"),
        ),
        (
            json!({"eligible_routes":[&nested],"available_routes":["p/team/small"],"exclude":["p/team","unknown/missing"]}),
            Value::Null,
        ),
        (
            json!({"pin":"p/team:small","eligible_routes":[&small]}),
            json!("small"),
        ),
        (
            json!({"pin":"p/team/small","eligible_routes":[&nested]}),
            Value::Null,
        ),
    ] {
        let answer = evaluate(extra.clone()).await.unwrap();
        assert_eq!(answer["route"], "p/team/small", "{extra}: {answer}");
        assert_eq!(answer["variant"], variant, "{extra}: {answer}");
    }

    for extra in [
        json!({"eligible_routes":[&small],"available_routes":["p/team/small"]}),
        json!({"eligible_routes":[&nested],"available_routes":["p/team"]}),
        json!({"eligible_routes":[&small],"runners":[NESTED_RUNNER]}),
        json!({"eligible_routes":[&nested],"runners":[TEAM_RUNNER]}),
        json!({"available_routes":["p/missing"]}),
    ] {
        let refused = evaluate(extra.clone()).await.unwrap_err();
        assert_eq!(refused.code.as_str(), "no_route", "{extra}: {refused:?}");
    }
    for field in ["exclude", "prefer", "available_routes"] {
        let refused = evaluate(json!({field:["p/team:small"]})).await.unwrap_err();
        assert_eq!(refused.code.as_str(), "invalid_request", "{refused:?}");
        assert_eq!(refused.detail["field"], field);
    }
    for field in ["available_routes", "exclude"] {
        let provider_only = evaluate(json!({field:["p"]})).await.unwrap_err();
        assert_eq!(provider_only.code.as_str(), "invalid_request");
        assert_eq!(provider_only.detail["field"], field);
    }
    assert!(select::route_keys::available_capacities(&["p".into()]).is_empty());
    let refused = evaluate(json!({"pin":"p/team:small","eligible_routes":[nested]}))
        .await
        .unwrap_err();
    assert_eq!(refused.code.as_str(), "pin_unavailable", "{refused:?}");
    assert_eq!(refused.detail["reason"], "not_available");

    // The operator's setting, unlike the request exclusion above, also
    // removes the model whose id starts with team/.
    fixture.harness.edit_config(|config| {
        config["models"]["p/team"]["pin_only"] = json!(true);
    });
    let deps = fixture.deps();
    let blocked = fixture.inputs(&deps, facts(CATALOG).into());
    let refused = fixture
        .evaluate(&blocked, json!({"available_routes":["p/team/small"]}))
        .await
        .unwrap_err();
    assert_eq!(refused.code.as_str(), "no_route", "{refused:?}");
}

fn profile_snapshot(
    facts: &[ModelFact],
    output: [f64; 3],
) -> crate::task_profile_refresh::ProfileSnapshot {
    let mut tasks = Vec::new();
    for (row, (fact, tokens)) in facts.iter().zip(output).enumerate() {
        for task in 0..30 {
            tasks.push(ClosedTaskUsage {
                workload: fixture::SUMMARY.into(),
                task_ref: format!("sample-{row}-{task}"),
                provider_id: Some(fact.provider_id.clone()),
                selected_model_id: Some(fact.model_id.clone()),
                selected_variant: fact.variant.clone(),
                iq_bucket: Some(0),
                multi_model: false,
                multi_provider: false,
                totals: TaskTokenTotals {
                    fresh_input: Some(0.0),
                    cached_read: Some(0.0),
                    cache_write: Some(0.0),
                    output_excluding_reasoning: Some(tokens),
                    reasoning: Some(0.0),
                },
                closed_at_ms: super::NOW - 60_000,
            });
        }
    }
    crate::task_profile_refresh::build_snapshot(&tasks, facts)
}

#[tokio::test]
async fn automatic_alias_choice_uses_distinct_profiles_and_grades_for_colliding_rows() {
    let fixture = ServingFixture::new().await;
    let deps = fixture.deps();
    let mut source = facts(CATALOG);
    source[0].scores.elo = 1_450.0;
    source[1].scores.elo = 1_600.0;
    source[2].scores.elo = 1_950.0;
    let mut shared = fixture.inputs(&deps, source.into());
    let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
    let served_facts = facts("p");
    let point = task_preview::DemandPoint {
        iq: 0.0,
        eq: Some(0.0),
    };
    for (outputs, preferred) in [
        ([100.0, 4_000.0, 4_000.0], 0),
        ([4_000.0, 4_000.0, 100.0], 2),
        ([4_000.0, 100.0, 4_000.0], 1),
    ] {
        let graded = served_facts[preferred]
            .variant
            .as_deref()
            .unwrap_or("small");
        Arc::make_mut(&mut shared.efforts.models).insert(
            "p/team".into(),
            efforts::test_graded(graded, &["small", "large"]),
        );
        let snapshot = profile_snapshot(&served_facts, outputs);
        let preview = task_preview::preview(
            task_preview::TaskRequest {
                consumer: fixture::SUMMARY,
                accounts: &accounts,
                inputs: &shared,
                runner: None,
                points: &[point],
                out_of_quota: &Default::default(),
                cost_at: Some(point),
            },
            &fixture.owner.caller_for_test(),
            &deps,
            &move |workload, iq, routes| select::profiles_from(&snapshot, workload, iq, routes),
        )
        .await
        .unwrap();
        let route = &preview.at(0).as_ref().unwrap().route;
        let expected = &served_facts[preferred];
        assert_eq!(
            (
                route.provider.as_str(),
                route.model.as_str(),
                route.variant.as_deref()
            ),
            ("p", expected.model_id.as_str(), expected.variant.as_deref()),
            "{preview:?}",
        );
        let candidate = |model: &str, catalog_key: &str| {
            preview
                .candidates
                .iter()
                .find(|row| {
                    row.provider == "p" && row.model == model && row.route_key == catalog_key
                })
                .unwrap()
        };
        // The small effort and slash model render alike, so both model and key
        // are needed to identify each row of the preview.
        let small = candidate("team", "p/team/small");
        let large = candidate("team", "p/team/large");
        let nested = candidate("team/small", "p/team/small");
        assert!(
            small.reach.as_ref().unwrap().iq < large.reach.as_ref().unwrap().iq
                && large.reach.as_ref().unwrap().iq < nested.reach.as_ref().unwrap().iq,
            "{preview:?}"
        );
        let cost = [small, large, nested][preferred]
            .cost
            .as_ref()
            .unwrap()
            .task_usd
            .unwrap();
        assert!((cost - 0.0001).abs() < 1e-10, "{preview:?}");
    }
}

#[tokio::test]
async fn pinnable_inventory_keeps_alias_pairs_but_omits_their_speed_twins() {
    use super::super::pinnable_models::{search, Request};
    use std::collections::BTreeSet;

    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let subject = ServingFixture::new().await;
    let reference = ServingFixture::new().await;
    for fixture in [&subject, &reference] {
        let mut twin = panels_tests::in_memory_fact(CATALOG, "team/turbo", None);
        twin.mode_of = Some(striatum_core::model_facts::SpeedTwin {
            mode: striatum_core::model_facts::SpeedTwinMode::Fast,
            model_id: "team".into(),
        });
        fixture
            .harness
            .store()
            .upsert_fact(&twin, FactSource::Override)
            .unwrap();
        crate::account_state::initialize(fixture.harness.store()).unwrap();
    }
    let deps = subject.deps();
    let caller = subject.owner.caller_for_test();
    let layers = crate::tier_settings::Layers::default();
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    loop {
        let page = search(
            Request {
                consumer: fixture::SUMMARY,
                query: "team",
                limit: Some(1),
                cursor: cursor.as_deref(),
            },
            &caller,
            &deps,
            &layers,
        )
        .await
        .unwrap();
        for row in page.rows {
            assert!(seen.insert((row.id.provider().to_owned(), row.id.model().to_owned())));
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(
        seen,
        [
            (CATALOG, "team"),
            (CATALOG, "team/small"),
            ("p", "team"),
            ("p", "team/small")
        ]
        .into_iter()
        .map(|(provider, model)| (provider.to_owned(), model.to_owned()))
        .collect()
    );

    let answer = reference
        .call(
            "route.select",
            json!({
                "consumer":fixture::SUMMARY, "requirements":{"iq":0}, "pin":"p/team/turbo",
            }),
        )
        .await;
    assert_eq!(answer["route"]["provider"], "p");
    assert_eq!(answer["route"]["model"], "team");
}

#[tokio::test]
async fn alias_panel_refill_and_speed_pin_keep_the_serving_model_and_account() {
    let fixture = ServingFixture::new().await;
    let store = fixture.harness.store();
    efforts::seed_for_test(
        fixture.harness.store_path(),
        "gradebook/team",
        efforts::test_graded("small", &["small", "large"]),
    );
    let mut twin = panels_tests::in_memory_fact(CATALOG, "team/turbo", None);
    twin.mode_of = Some(striatum_core::model_facts::SpeedTwin {
        mode: striatum_core::model_facts::SpeedTwinMode::Fast,
        model_id: "team".into(),
    });
    store.upsert_fact(&twin, FactSource::Override).unwrap();
    fixture.harness.edit_config(|config| {
        config["models"]["gradebook/team"]["elo"] = json!(2_100.0);
        config["models"]["gradebook/team/small"]["elo"] = json!(1_800.0);
        config["models"]["gradebook/team/turbo"]["elo"] = json!(2_500.0);
    });

    let pin = fixture
        .call(
            "route.select",
            json!({
                "consumer":fixture::SUMMARY,"requirements":{"iq":0},"pin":"p/team/turbo:large",
            }),
        )
        .await;
    fixture.assert_bound(&pin, "team", Some("large"), TEAM_RUNNER, "p/team/large");
    assert_eq!(pin["pin_outcome"], "pinned");

    let panel = fixture
        .call(
            "route.select_panel",
            json!({
                "consumer":fixture::SUMMARY, "class":"audit", "seed":"fixed",
                "available_routes":["p/team", "p/team/small", "p/team/turbo", "p/unknown"],
            }),
        )
        .await;
    assert_eq!(panel["seats"].as_array().unwrap().len(), 1, "{panel}");
    fixture.assert_bound(
        &panel["seats"][0]["answer"],
        "team",
        Some("small"),
        TEAM_RUNNER,
        "p/team/small",
    );

    let refill = fixture
        .call(
            "route.select_panel",
            json!({
                "replace":{"panel_id":panel["panel_id"],"slot":0}, "exclude":["p/team","p/unknown"],
            }),
        )
        .await;
    fixture.assert_bound(
        &refill["seat"]["answer"],
        "team/small",
        None,
        NESTED_RUNNER,
        "p/team/small",
    );
}
