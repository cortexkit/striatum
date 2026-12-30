//! What `route.select` answers for a key-pool provider.
//!
//! A key-pool provider (`key_pool`) is one an API key names but the catalog
//! does not: its routes are the rows it borrows from the one catalog provider
//! its active keys `serves`. Legacy and routing/v1 select admit those routes;
//! v1 names the pool and credential by public id in the runner's auth hint.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use cortexkit_role_routing_conformance::wire::select::{
    check_answer, parse_select_request, SelectAnswer,
};
use cortexkit_role_routing_conformance::CatalogModel;
use serde_json::{json, Value};
use striatum_core::billing::{BillingPlane, BillingRate};
use striatum_core::ModelFact;
use striatum_store::{FusiformCatalogCursor, FusiformFactUpdate};
use subc_protocol::FrameType;

use super::conformance_tests::{catalog_fact, reserved, Harness};
use crate::broca_credentials::BrocaCredentials;

mod block_reads_tests;
mod credential_refused_tests;
mod restricted_cost_tests;

mod account_writer {
    use super::*;
    use std::sync::atomic::Ordering;

    async fn ok(
        route: &super::super::conformance_tests::Route,
        method: &str,
        params: Value,
    ) -> Value {
        let reply = route.call(method, &params).await;
        assert_eq!(reply.0, FrameType::Response, "{method}: {}", reply.1);
        reply.1["result"].clone()
    }

    #[tokio::test]
    async fn handler_and_background_coverage_has_no_outside_writer_changes() {
        let now = 1_800_000_000_000;
        let _clock = crate::InjectedClock::set(now);
        let harness = harness_with_routed_accounts(Some(&["apikey"]));
        let owner = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        let operator = harness.bind(json!({"kind":"direct"}), None).await;
        let coordination = harness.bind(reserved("prefrontal"), None).await;
        let store = harness.store();
        let outside = store.outside_account_writer_count_for_test();
        let history_reads = store.watch_history_reads_for_test().unwrap();
        assert!(
            store
                .with_history_reader_for_test(|conn| conn.query_row(
                    "SELECT count(*) FROM archive.account_hold",
                    [],
                    |row| row.get::<_, i64>(0),
                ))
                .is_err(),
            "the trace must catch a history read"
        );
        assert!(history_reads.swap(0, Ordering::Relaxed) > 0);
        let selected = ok(&owner, "route.select", json!({"consumer":"mason","requirements":{"iq":30},"pin":format!("{POOL}/{POOL_MODEL_SHORT}"),"affinity":"writer-coverage"})).await;
        let affinities: i64 = store
            .with_reader_for_test(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM routing_v1_affinity WHERE decision_id=?1",
                    [selected["decision_id"].as_str().unwrap()],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            affinities, 1,
            "selection coverage must include a real account affinity write"
        );
        let admission = json!({"provider":POOL,"model":POOL_MODEL_SHORT,"decision_id":selected["decision_id"],"conversation_key":"writer-coverage","admission_id":"writer-coverage"});
        let admitted = ok(&runner, "route.account_for", admission.clone()).await;
        assert_eq!(ok(&runner, "route.account_for", admission).await, admitted);
        ok(&runner, "route.account_observe", json!({"kind":"admission_started","event_id":"writer-start","admission_id":"writer-coverage","run_id":"writer-run"})).await;
        harness
            .store()
            .pool_wall(
                POOL,
                "apikey:pool-vendor:main",
                striatum_store::PoolWallKind::RateLimited,
                now as i64 + 60_000,
                "rate_limited",
                now as i64,
            )
            .unwrap();
        ok(&runner, "route.account_for", json!({"mode":"continue","run_id":"writer-run","admission_id":"writer-coverage","conversation_key":"writer-coverage","previous_decision_id":selected["decision_id"],"selection_id":"writer-continuation",
            "exhausted":{"credential_id":admitted["account"]["credential_id"],"account":admitted["account"]["account_id"],"limit_window":"five_hour","observed_at_ms":now,"resets_at_ms":now+300_000}})).await;
        ok(&runner, "route.account_observe", json!({"kind":"run_finished","event_id":"writer-finish","admission_id":"writer-coverage","run_id":"writer-run"})).await;
        ok(
            &runner,
            "route.account_release",
            json!({"admission_id":"writer-coverage"}),
        )
        .await;
        ok(
            &owner,
            "route.report",
            json!({"decision_id":selected["decision_id"],"outcome":"completed"}),
        )
        .await;
        ok(
            &operator,
            "route.clear_credential_fences",
            json!({"credentialId":"apikey:pool-vendor:main"}),
        )
        .await;

        let plain = ok(
            &owner,
            "route.select",
            json!({"consumer":"mason","requirements":{"iq":30},"pin":PLAIN}),
        )
        .await;
        let plain_admission = ok(&runner, "route.account_for", json!({"provider":BORROWED,"model":"model-a","decision_id":plain["decision_id"],"conversation_key":"writer-plain","admission_id":"writer-plain"})).await;
        let plain_key = plain_admission["account"]["credential_id"].clone();
        ok(&runner, "route.account_observe", json!({"event_id":"writer-ineligible","kind":"scoped_not_found","admission_id":"writer-plain","credential_id":plain_key,"view_digest":"key-pool-listing"})).await;
        assert!(!store.account_eligibility().unwrap().is_empty());
        ok(&runner, "route.account_observe", json!({"event_id":"writer-credit","kind":"account_limit_exhausted","admission_id":"writer-plain","limit_window":"credit"})).await;
        ok(&operator, "route.clear_cooldown", json!({"routeKey":PLAIN})).await;
        ok(&runner, "route.account_observe", json!({"event_id":"writer-credential","kind":"credential_refused","admission_id":"writer-plain","provider_code":"ENTITLEMENT_ERROR"})).await;
        assert!(!store.credential_entitlement_fences().unwrap().is_empty());
        ok(&owner, "route.report", json!({"decision_id":plain["decision_id"],"outcome":"refused","credential_id":plain_key,"runner_code":"size_shaped_429","request_input_tokens":169_000,"reset_at_ms":now+60_000})).await;
        assert!(store
            .fence_rechecks()
            .unwrap()
            .iter()
            .any(|origin| origin.kind == "size" || origin.kind == "non_quota_size"));
        let credentials = harness.credentials();
        let original_listing = credentials.lock().unwrap().listed_credentials().to_vec();
        let mut replaced_listing = original_listing.clone();
        for row in &mut replaced_listing {
            row.plan_tier = Some("writer-replaced-plan".into());
        }
        for (view, rows) in [
            ("writer-replaced", replaced_listing),
            ("writer-restored", original_listing),
        ] {
            credentials.lock().unwrap().apply_listing(
                &ScopedCredentialListing {
                    view: view.into(),
                    credentials: rows,
                    ..Default::default()
                },
                now,
            );
            ok(
                &owner,
                "route.select",
                json!({"consumer":"mason","requirements":{"iq":30},"pin":PLAIN}),
            )
            .await;
            assert!(store.account_eligibility().unwrap().is_empty());
            assert!(store.credential_entitlement_fences().unwrap().is_empty());
        }
        let mut persisted = None;
        let roster = striatum_store::PersistedVaultRoster {
            view: "writer-roster".into(),
            roster_json: "{}".into(),
            fetched_at: now as i64,
        };
        crate::account_quota::persist_roster_if_changed(store, roster.clone(), &mut persisted)
            .await
            .unwrap();
        let roster_commands =
            store.account_command_count_for_test(striatum_store::AccountCommandKind::Maintenance);
        crate::account_quota::persist_roster_if_changed(store, roster, &mut persisted)
            .await
            .unwrap();
        assert_eq!(
            store.account_command_count_for_test(striatum_store::AccountCommandKind::Maintenance),
            roster_commands
        );
        let mut quota = crate::quota_events::bench::QuotaBurst::new(store.clone(), 1).await;
        quota.next().await;
        assert_eq!(quota.applied_bodies(), 2);
        for provider_wide in [false, true] {
            ok(&coordination, "route.record_cooldown", json!({"routeKey":PLAIN,"capacityKey":PLAIN,"cooldownUntil":now+60_000,"providerWide":provider_wide,"lastError":"HTTP 503 provider maintenance"})).await;
        }

        let snapshot = crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&json!({
            "catalog_version":100,"resolved_at_ms":now,
            "models":{format!("{BORROWED}/writer-new-model"):{"existence":"present","capability.tool_call":true},PLAIN:{"existence":"present"},POOL_ROUTE:{"existence":"present"}}
        })).unwrap()).unwrap();
        crate::fusiform_catalog::apply_mapped_catalog(
            store,
            &snapshot,
            Some(&harness.credentials()),
            Some(BORROWED),
        )
        .unwrap();
        // Catalogue inserts leave model_route_state.cooldown_until and
        // quota_exhausted_until null; provider blocking comes from the snapshot.
        let inherited = striatum_core::RouteStateStore::build_snapshot(store.as_ref(), now as f64)
            .unwrap()
            .route_state(striatum_core::RouteId::from_parts(
                BORROWED,
                "writer-new-model",
                None,
            ))
            .and_then(|row| row.cooldown_until)
            .is_some_and(|until| until > now as f64);
        assert!(
            inherited,
            "the catalogue insert must create inherited route state"
        );
        ok(&operator, "route.clear_cooldown", json!({"routeKey":PLAIN})).await;
        crate::fusiform_catalog::report_unserved_routes(
            store,
            &Arc::new(std::sync::Mutex::new(
                crate::fusiform_catalog::CatalogReachHealth::new(600_000),
            )),
        )
        .unwrap();
        assert_eq!(
            store.account_command_count_for_test(striatum_store::AccountCommandKind::Tick),
            0
        );
        assert_eq!(
            history_reads.load(Ordering::Relaxed),
            0,
            "routing handlers must not read history"
        );
        store.stop_watching_history_reads_for_test().unwrap();
        crate::account_writer::tick(store, now as i64 + 120_000).unwrap();
        let budget = crate::retention::PassBudget {
            batch_rows: 64,
            detail_batch_rows: 64,
            max_detail_batches: 1,
            max_batches_per_table: 1,
            max_shadow_purge_batches: 1,
            pause: Duration::ZERO,
        };
        let report = crate::retention::run_retention_pass(
            store,
            &crate::retention::RetentionWindows::default(),
            now as i64 + 40 * 86_400_000,
            &budget,
        );
        assert!(
            report.account_admissions + report.account_continuations > 0,
            "{report:?}"
        );
        assert_eq!(store.outside_account_writer_count_for_test(), outside);
        assert!(store.history_tables_in_state_empty_for_test().unwrap());
    }
}

/// The catalog provider whose rows the key pool borrows.
const BORROWED: &str = "catalog-provider";
/// The key-pool provider: no catalog rows of its own.
const POOL: &str = "pool-provider";
/// The catalog provider's own route.
const PLAIN: &str = "catalog-provider/model-a";
/// A second catalog provider that the key pool borrows from. It sells nothing
/// of its own; every row it has comes from the pool key's `serves`.
const POOL_VENDOR: &str = "pool-vendor";
/// The one route `POOL_VENDOR` sells, which the key pool borrows and is the
/// cheapest route of all.
const POOL_ROUTE: &str = "pool-vendor/model-pool";
/// The model the pool provider's own route carries, borrowed from `POOL_ROUTE`.
/// A pin or a ladder entry names this route on the pool provider itself.
const POOL_MODEL_SHORT: &str = "model-pool";

fn model(route_key: &str, iq: u8) -> CatalogModel {
    let (provider, model) = route_key.split_once('/').unwrap();
    CatalogModel {
        provider: provider.into(),
        model: model.into(),
        family: None,
        iq,
        context_window: 200_000,
        max_output_tokens: 32_000,
        tool_calls: true,
        modalities: Default::default(),
        structured_output: false,
        priced_per_token: true,
    }
}

/// The catalog's rows: the catalog provider's own, and the row the key pool
/// borrows from `POOL_VENDOR`.
pub(super) fn catalog_models() -> Vec<CatalogModel> {
    // The key pool's route is both the ablest and (by the pricing below) the
    // cheapest, so it wins wherever it is allowed to decide and is the only
    // route a high demand can use.
    vec![model(POOL_ROUTE, 100), model(PLAIN, 30)]
}

/// One routing fact per catalog row, each with a billing plane.
fn routing_facts() -> Vec<ModelFact> {
    catalog_models()
        .iter()
        .enumerate()
        .map(|(rank, model)| {
            let mut fact = catalog_fact(model, rank);
            fact.billing_plane = Some(BillingPlane {
                provider_id: fact.provider_id.clone(),
                auth_method: "apikey".into(),
                kind: "upstream".into(),
                selection_reason: "test credential".into(),
                rates: [(
                    "rate.output".to_owned(),
                    BillingRate::Priced {
                        rate: fact.cost_per_m_tok_out.unwrap(),
                    },
                )]
                .into_iter()
                .collect(),
            });
            fact.auth_methods = Some(vec!["apikey".into()]);
            // The key pool's route is the cheaper of the two, so cost alone
            // would choose it wherever nothing stops it.
            if fact.model_id.ends_with("model-pool") {
                fact.cost_tier = Some(0.5);
                fact.cost_per_m_tok_out = Some(0.5);
                if let Some(plane) = fact.billing_plane.as_mut() {
                    plane
                        .rates
                        .insert("rate.output".to_owned(), BillingRate::Priced { rate: 0.5 });
                }
            }
            fact
        })
        .collect()
}

fn key(id: &str, providers: &[&str], serves: &[&str]) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        account_id: (!providers.contains(&POOL)).then(|| format!("{id}-workspace")),
        categories: vec!["llm-provider".into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        provider_ids: providers.iter().map(|p| (*p).into()).collect(),
        serves: serves.iter().map(|p| (*p).into()).collect(),
        state: "active".into(),
        ..Default::default()
    }
}

/// Routing with a catalog provider, its own key, and a key pool: the pool key
/// names the pool provider and `serves` the catalog provider whose rows the
/// pool borrows.
fn harness() -> Arc<Harness> {
    harness_with_routed_accounts(None)
}

fn harness_with_routed_accounts(methods: Option<&[&str]>) -> Arc<Harness> {
    harness_with_pool_keys(methods, &[])
}

fn harness_with_pool_keys(
    methods: Option<&[&str]>,
    additional_keys: &[ListedCredential],
) -> Arc<Harness> {
    configure_pool_keys(Harness::new("key-pool"), methods, additional_keys)
}

fn configure_pool_keys(
    harness: Arc<Harness>,
    methods: Option<&[&str]>,
    additional_keys: &[ListedCredential],
) -> Arc<Harness> {
    configure_pool_facts(harness, methods, additional_keys, &routing_facts())
}

fn configure_pool_facts(
    harness: Arc<Harness>,
    methods: Option<&[&str]>,
    additional_keys: &[ListedCredential],
    facts: &[ModelFact],
) -> Arc<Harness> {
    harness.install_facts(facts);
    let updates: Vec<_> = facts
        .iter()
        .map(|fact| FusiformFactUpdate {
            provider_id: fact.provider_id.clone(),
            model_id: fact.model_id.clone(),
            auth_methods: fact.auth_methods.clone(),
            login_methods_documented: fact.login_methods_documented,
            present: true,
            context_window: fact.context_window,
            max_output_tokens: fact.max_output_tokens,
            cost_tier: fact.cost_tier,
            cost_per_mtok_out: fact.cost_per_m_tok_out,
            input_rate: None,
            cache_read_rate: None,
            cache_write_rate: None,
            reasoning_rate: None,
            supports_vision: fact.supports_vision,
            supports_tool_use: fact.supports_tool_use,
            reasoning_efforts: None,
            catalog_efforts: None,
            canonical_id: None,
            upstream_status: None,
            model_type: None,
            model_kind: None,
            mode_of: None,
            named_only: false,
            lineage: fact.family.clone(),
        })
        .collect();
    harness
        .store()
        .apply_fusiform_catalog(
            &updates,
            FusiformCatalogCursor {
                catalog_version: 1,
                resolved_at_ms: 1,
                trust_id: None,
            },
        )
        .unwrap();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "key-pool-listing".into(),
            credentials: [
                vec![
                    key("apikey:catalog:main", &[BORROWED], &[BORROWED]),
                    key("apikey:pool-vendor:main", &[POOL], &[POOL_VENDOR]),
                ],
                additional_keys.to_vec(),
            ]
            .concat(),
            ..Default::default()
        },
        crate::now_ms(),
    );
    credentials.refresh_serving_methods(&Default::default(), facts, crate::now_ms() as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(facts),
    );
    credentials.publish_plan_prices(&json!({ "prices": [] }));
    if let Some(methods) = methods {
        credentials.runner_declarations.insert(
            "zeta-runner".into(),
            super::runners::parse_declaration(&json!({"runner": {
                "follows_account_choice": true
            }}))
            .unwrap()
            .unwrap(),
        );
        credentials.runner_routed_accounts.insert(
            "zeta-runner".into(),
            methods.iter().map(|method| (*method).into()).collect(),
        );
        credentials.wire_apis = facts
            .iter()
            .map(|fact| {
                (
                    format!("{}/{}", fact.provider_id, fact.model_id),
                    "anthropic.messages".into(),
                )
            })
            .collect();
        credentials.publish_billing_catalog(
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(facts)
                .with_wire_apis(&credentials.wire_apis),
        );
    }
    super::conformance_tests::publish_fixture_providers(
        &mut credentials,
        "zeta-runner",
        &[BORROWED, POOL, POOL_VENDOR],
        false,
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"] = json!([{ "module": "zeta-runner" }]);
        config["consumers"]["mason"]["below_bar"] = json!("refuse");
        config["providers"][POOL]["pin_only"] = json!(false);
    });
    harness
}

fn select(consumer: &str) -> Value {
    json!({ "consumer": consumer, "requirements": { "iq": 30 } })
}

#[tokio::test]
async fn inventory_fails_if_a_pool_view_cannot_be_read() {
    use super::{source_inventory::SourceInventory, Deps};

    let harness = harness();
    crate::account_state::initialize(harness.store()).unwrap();
    let route = harness.bind(reserved("example-consumer"), None).await;
    let caller = route.caller_for_test();
    let creds = harness.credentials();
    let quota = Default::default();
    let deps = Deps {
        store: harness.store(),
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
        quota_cache: &quota,
        broca_credentials: &creds,
    };
    let layers = Default::default();
    let injected = striatum_core::RouteStateStoreError::other("injected pool read failure");
    let mut failed_reads = 0;
    let result = SourceInventory::prepare_with_pool_reader(
        "mason",
        &caller,
        &deps,
        &layers,
        |pool, target, now, blocks| {
            if pool == POOL {
                assert_eq!(target, POOL_VENDOR);
                failed_reads += 1;
                Err(injected.clone())
            } else {
                deps.store.read_pool_key_view(pool, target, now, blocks)
            }
        },
    )
    .await;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("a pool without its lease view produced an inventory"),
    };
    assert_eq!(failed_reads, 1);
    let expected = super::store_refusal(injected);
    assert_eq!(error.code, expected.code);
    assert_eq!(error.message, expected.message);
    assert_eq!(error.detail, expected.detail);

    let source = SourceInventory::prepare("mason", &caller, &deps, &layers)
        .await
        .unwrap();
    assert!(source
        .candidates()
        .iter()
        .any(|row| row.id.provider() == POOL));
}

fn answered_route(reply: &(FrameType, Value)) -> String {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    let route = &reply.1["result"]["route"];
    format!(
        "{}/{}",
        route["provider"].as_str().unwrap(),
        route["model"].as_str().unwrap()
    )
}

/// Lease a pool key as `route.select` does for a runner that doesn't admit API
/// keys itself.
fn lease_for(
    harness: &Harness,
    session: &str,
) -> Result<crate::key_pool::PoolGrant, crate::key_pool::PoolRefusal> {
    let credentials = harness.credentials();
    let facts = striatum_core::RouteStateStore::get_facts(harness.store().as_ref()).unwrap();
    let catalog_targets = credentials.lock().unwrap().catalog_targets(&facts);
    crate::key_pool::acquire(
        &crate::key_pool::PoolCtx {
            config: Some(&harness.operator_config()),
            store: harness.store(),
            credentials: &credentials,
            catalog_targets: &catalog_targets,
            now_ms: crate::now_ms() as i64,
        },
        POOL,
        POOL_MODEL_SHORT,
        None,
        session,
    )
}

fn assert_pool_answer(reply: &(FrameType, Value), request: &Value) {
    assert_eq!(answered_route(reply), format!("{POOL}/{POOL_MODEL_SHORT}"));
    let answer: SelectAnswer = serde_json::from_value(reply.1["result"].clone()).unwrap();
    check_answer(&parse_select_request(request).unwrap(), &answer).unwrap();
    assert_eq!(answer.runner.model, answer.route);
    assert_eq!(
        reply.1["result"]["runner"]["auth"],
        json!({
            "pool": POOL, "credential_id": "apikey:pool-vendor:main"
        })
    );
}

#[tokio::test]
async fn key_pool_public_cases_keep_route_auth_pin_and_admission_contracts() {
    use striatum_core::route_state_store::CredentialRefusal;

    const NOW: i64 = 1_800_000_000_000;
    let mut cases = Vec::new();
    for (name, methods, pinned, fenced) in [
        (
            "runner-owned-pool-auth",
            Some(&["apikey"][..]),
            false,
            false,
        ),
        (
            "unlisted-method-fallback",
            Some(&["oauth"][..]),
            false,
            false,
        ),
        ("missing-group-fallback", None, false, false),
        ("pinned-pool-route", Some(&["apikey"][..]), true, false),
        (
            "pinned-pool-fenced-sibling",
            Some(&["oauth"][..]),
            true,
            true,
        ),
    ] {
        let _clock = crate::InjectedClock::set(NOW as u64);
        let _inputs = striatum_store::replay::Inputs::new(NOW).install();
        let sibling = key("apikey:pool-vendor:second", &[POOL], &[POOL_VENDOR]);
        let additional = if fenced { vec![sibling] } else { Vec::new() };
        let harness = harness_with_pool_keys(methods, &additional);
        harness.edit_config(clear_pool_exclusions);
        if fenced {
            let mut credentials = BrocaCredentials::default();
            credentials.apply_listing(
                &ScopedCredentialListing {
                    view: "key-pool-listing".into(),
                    credentials: vec![key("apikey:pool-vendor:main", &[POOL], &[POOL_VENDOR])],
                    ..Default::default()
                },
                NOW as u64,
            );
            crate::credential_fences::record(
                harness.store(),
                &Arc::new(std::sync::Mutex::new(credentials)),
                &CredentialRefusal {
                    provider_id: POOL.into(),
                    credential_id: "apikey:pool-vendor:main".into(),
                    code: "ENTITLEMENT_ERROR".into(),
                },
                NOW,
            )
            .unwrap();
        }
        let owner = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        let pool_route = format!("{POOL}/{POOL_MODEL_SHORT}");
        let mut request = select("mason");
        if pinned {
            request["pin"] = json!(pool_route);
        }
        let selected = owner.call("route.select", &request).await;
        assert_eq!(selected.0, FrameType::Response, "{name}: {selected:?}");
        assert_eq!(answered_route(&selected), pool_route, "{name}");
        let answer: SelectAnswer = serde_json::from_value(selected.1["result"].clone()).unwrap();
        check_answer(&parse_select_request(&request).unwrap(), &answer).unwrap();
        assert_eq!(answer.runner.model, answer.route);
        assert_eq!(answer.runner.model.model, POOL_MODEL_SHORT);
        let runner_owned = methods.is_some_and(|methods| methods.contains(&"apikey"));
        let credential = if fenced {
            "apikey:pool-vendor:second"
        } else {
            "apikey:pool-vendor:main"
        };
        let auth = if runner_owned {
            json!({"pool":POOL})
        } else {
            json!({"pool":POOL,"credential_id":credential})
        };
        assert_eq!(selected.1["result"]["runner"]["auth"], auth, "{name}");
        if pinned {
            assert_eq!(selected.1["result"]["pin_outcome"], "pinned", "{name}");
        }
        let mut launches = vec![json!({
            "kind":"routing-v1-select", "method":"route.select", "params":request,
            "frame_type":format!("{:?}", selected.0), "reply":selected.1,
        })];
        if runner_owned {
            let admit = json!({
                "mode":"admit", "provider":answer.route.provider, "model":answer.route.model,
                "pool":answer.runner.auth.as_ref().unwrap().pool,
                "requested_account":{"credential_id":credential},
                "conversation_key":"pooled-conversation", "admission_id":"pooled-admit",
                "decision_id":answer.decision_id,
            });
            let admitted = runner.call("route.account_for", &admit).await;
            assert_eq!(admitted.0, FrameType::Response, "{name}: {admitted:?}");
            assert_eq!(admitted.1["result"]["account"]["provider"], POOL);
            assert_eq!(admitted.1["result"]["account"]["credential_id"], credential);
            launches.push(json!({
                "kind":"routing-v1-account-for", "method":"route.account_for", "params":admit,
                "frame_type":format!("{:?}", admitted.0), "reply":admitted.1,
            }));
        }
        cases.push(super::replay_tests::normalize_paths(
            json!({"name":name,"launches":launches}),
            &harness,
        ));
    }
    {
        let _clock = crate::InjectedClock::set(NOW as u64);
        let _inputs = striatum_store::replay::Inputs::new(NOW).install();
        let (harness, mut credentials) = super::account_classes_tests::setup(POOL_VENDOR, false);
        let mut rows = credentials.listed_credentials().to_vec();
        rows.push(key("apikey:pool-vendor:main", &[POOL], &[POOL_VENDOR]));
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "subscription-and-pool".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW as u64,
        );
        let mut fact = crate::tests::fact(POOL_VENDOR, "model");
        fact.auth_methods = Some(vec!["oauth".into(), "apikey".into()]);
        credentials.refresh_serving_methods(&Default::default(), &[fact], NOW, &[]);
        super::conformance_tests::publish_fixture_providers(
            &mut credentials,
            "class-runner",
            &[POOL_VENDOR, POOL],
            true,
        );
        harness.set_credentials(credentials);
        let owner = harness.bind(reserved("class-owner"), None).await;
        let runner = harness.bind(reserved("class-runner"), None).await;
        let mut launches = Vec::new();
        for (kind, provider) in [("subscription", POOL_VENDOR), ("pool", POOL)] {
            let pin = format!("{provider}/model");
            let mut request = select("mason");
            request["pin"] = json!(pin);
            let selected = owner.call("route.select", &request).await;
            assert_eq!(answered_route(&selected), pin);
            let answer: SelectAnswer =
                serde_json::from_value(selected.1["result"].clone()).unwrap();
            check_answer(&parse_select_request(&request).unwrap(), &answer).unwrap();
            assert_eq!(answer.runner.model, answer.route);
            assert_eq!(answer.runner.model.model, "model");
            if provider == POOL {
                assert_eq!(
                    selected.1["result"]["runner"]["auth"],
                    json!({"pool":POOL,"credential_id":"apikey:pool-vendor:main"})
                );
            } else {
                assert!(answer.runner.auth.is_none());
            }
            launches.push(json!({
                "kind":format!("{kind}-routing-v1-select"), "method":"route.select", "params":request,
                "frame_type":format!("{:?}", selected.0), "reply":selected.1,
            }));
            if provider == POOL_VENDOR {
                let admit = json!({
                    "mode":"admit", "provider":provider, "model":"model",
                    "conversation_key":"subscription-conversation", "admission_id":"subscription-admit",
                    "decision_id":answer.decision_id,
                });
                let admitted = runner.call("route.account_for", &admit).await;
                assert_eq!(admitted.0, FrameType::Response, "{admitted:?}");
                assert_eq!(admitted.1["result"]["account"]["method"], "oauth");
                assert_eq!(
                    admitted.1["result"]["account"]["credential_id"],
                    "oauth:test"
                );
                launches.push(json!({
                    "kind":"subscription-routing-v1-account-for", "method":"route.account_for", "params":admit,
                    "frame_type":format!("{:?}", admitted.0), "reply":admitted.1,
                }));
            }
        }
        cases.push(super::replay_tests::normalize_paths(
            json!({"name":"same-vendor-model-subscription-and-pool", "launches":launches}),
            &harness,
        ));
    }
    assert_eq!(cases.len(), 6);
    for case in cases {
        let mut ids = std::collections::BTreeSet::new();
        for launch in case["launches"].as_array().unwrap() {
            let result = &launch["reply"]["result"];
            assert_eq!(launch["frame_type"], "Response");
            if launch["method"] == "route.select" {
                assert!(ids.insert(result["decision_id"].as_str().unwrap()));
                assert_eq!(result["expires_at_ms"], NOW + 600_000);
                assert_eq!(result["context_window"], 200000);
                assert_eq!(result["max_output_tokens"], 32_000);
                assert_eq!(result["limits"]["output_tokens"], 32_000);
                if case["name"] == "same-vendor-model-subscription-and-pool" {
                    assert_eq!(
                        result["limits"]["source"]["output_tokens"]["from"],
                        "fallback"
                    );
                }
                let route = format!(
                    "{}/{}",
                    result["route"]["provider"].as_str().unwrap(),
                    result["route"]["model"].as_str().unwrap()
                );
                let reason = if launch["params"].get("pin").is_some() {
                    "the request's pin"
                } else {
                    "the lowest-cost route that meets the requirements"
                };
                assert_eq!(
                    result["explanation"],
                    format!(
                        "{route} on {} for consumer mason, chosen by {reason}.",
                        result["runner"]["module"].as_str().unwrap()
                    )
                );
            } else {
                assert_eq!(result["admission"]["id"], launch["params"]["admission_id"]);
                assert_eq!(result["admission"]["state"], "reserved");
                assert_eq!(
                    result["reason"]["decision_id"],
                    launch["params"]["decision_id"]
                );
                assert_eq!(result["reason"]["code"], "cold_scored");
                assert_eq!(result["reason"]["policy_version"], "2");
                assert_eq!(result["reason"]["quota_age_band"], "unknown");
                assert_eq!(result["pin"]["id"], "pin_f5622ffb78ee799df2443cb7");
                assert_eq!(result["pin"]["mode"], "admit");
                assert_eq!(result["pin"]["generation"], 1);
                assert_eq!(result["pin"]["admission_valid_until_ms"], NOW + 60_000);
                assert_eq!(result["pin"]["lease_valid_until_ms"], NOW + 120_000);
                assert_eq!(result["pin"]["affinity_expires_at_ms"], NOW + 604_800_000);
            }
        }
    }
}

/// With no pin and no ladder, the key pool's route is the cheapest adequate
/// one. Operator policy that keeps such a provider out of the automatic order
/// is cleared first, so the only thing left that can keep it out of a v1 answer
/// is the pool's standing policy. The current select must retain that route.
#[tokio::test]
async fn the_automatic_order_answers_the_cheaper_pool_route() {
    let harness = harness();
    // Clear every exclusion naming the key-pool provider, so its borrowed
    // route is a normal automatic candidate.
    harness.edit_config(clear_pool_exclusions);
    let route = harness.bind(reserved("example-consumer"), None).await;

    let v1 = route.call("route.select", &select("mason")).await;
    assert_pool_answer(&v1, &select("mason"));
}

/// Remove every operator exclusion entry whose spec names the key-pool
/// provider or one of its routes, at any depth of the configuration.
fn clear_pool_exclusions(value: &mut Value) {
    match value {
        Value::Array(entries) => {
            entries.retain(|entry| {
                entry.as_str().is_none_or(|spec| {
                    let spec = spec.trim_start_matches('-').trim();
                    let model = spec.split_once('/').map_or(spec, |(_, model)| model);
                    !(spec.starts_with(POOL)
                        || spec.starts_with(POOL_VENDOR)
                        || spec.starts_with(&format!("-{POOL}"))
                        || (model == POOL_MODEL_SHORT && spec.contains(POOL)))
                })
            });
            for entry in entries.iter_mut() {
                clear_pool_exclusions(entry);
            }
        }
        Value::Object(map) => {
            for entry in map.values_mut() {
                clear_pool_exclusions(entry);
            }
        }
        _ => {}
    }
}

/// The first adequate ladder entry wins, including a key-pool route.
#[tokio::test]
async fn a_ladder_answers_its_first_key_pool_entry() {
    let harness = harness();
    harness.edit_config(|config| {
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] =
            json!([format!("{POOL}/{POOL_MODEL_SHORT}"), PLAIN]);
    });
    let route = harness.bind(reserved("example-consumer"), None).await;
    let v1 = route.call("route.select", &select("mason")).await;
    assert_pool_answer(&v1, &select("mason"));
}

#[tokio::test]
async fn a_ladder_of_only_key_pool_entries_answers_on_v1() {
    let harness = harness();
    harness.edit_config(|config| {
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] = json!([format!("{POOL}/{POOL_MODEL_SHORT}")]);
    });
    let route = harness.bind(reserved("example-consumer"), None).await;
    let v1 = route.call("route.select", &select("mason")).await;
    assert_pool_answer(&v1, &select("mason"));
}

/// A pool route can be the only adequate automatic candidate.
#[tokio::test]
async fn only_a_key_pool_route_adequate_answers_on_v1() {
    let harness = harness();
    harness.edit_config(|config| {
        clear_pool_exclusions(config);
        // The catalog provider's own route is not for mason any more, so the
        // key pool's route is the only one left that can serve the request.
        config["models"][PLAIN]["not_for"] = json!(["mason"]);
    });
    let route = harness.bind(reserved("example-consumer"), None).await;

    let v1 = route.call("route.select", &select("mason")).await;
    assert_pool_answer(&v1, &select("mason"));
}

#[tokio::test]
async fn a_v1_pin_on_a_key_pool_route_is_served() {
    let harness = harness();
    let route = harness.bind(reserved("example-consumer"), None).await;
    let mut pinned = select("mason");
    pinned["pin"] = json!(format!("{POOL}/model-pool"));
    let reply = route.call("route.select", &pinned).await;
    assert_pool_answer(&reply, &pinned);
    assert_eq!(reply.1["result"]["pin_outcome"], "pinned");
}

static WALL_ON_ACQUIRE: std::sync::Mutex<std::collections::BTreeSet<usize>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

pub(super) fn before_select_lease(
    store: &striatum_store::SqliteRouteStateStore,
    provider: &str,
    now: i64,
) {
    if provider == POOL {
        restricted_cost_tests::quota_before_panel_acquire(store, now);
    }
    let wall = provider == POOL
        && WALL_ON_ACQUIRE
            .lock()
            .unwrap()
            .remove(&(std::ptr::from_ref(store) as usize));
    if wall {
        striatum_store::SqliteRouteStateStore::pool_wall_with_listing(
            store,
            POOL,
            "apikey:pool-vendor:main",
            striatum_store::PoolWallKind::RateLimited,
            now + 60_000,
            "concurrent rate limit",
            now,
            None,
        )
        .unwrap();
    }
}

#[tokio::test]
async fn exhausted_key_pool_does_not_record_a_selected_decision() {
    let now = 1_800_000_000_000_u64;
    let _clock = crate::InjectedClock::set(now);
    let harness = harness();
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let mut request = select("mason");
    request["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    // Preflight sees an open key. The lease attempt sees the rate limit
    // published after scoring finished.
    let store = Arc::as_ptr(harness.store()) as usize;
    WALL_ON_ACQUIRE.lock().unwrap().insert(store);
    let (ty, reply) = caller.call("route.select", &request).await;
    assert!(
        !WALL_ON_ACQUIRE.lock().unwrap().remove(&store),
        "select never reached the pool lease attempt: {reply}"
    );
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "pin_unavailable", "{reply}");
    let rows = harness
        .store()
        .list_decisions(&striatum_store::DecisionListFilter {
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert!(
        rows.iter().all(|row| row.selected_route_key.is_none()),
        "{rows:?}"
    );
}

#[tokio::test]
async fn a_covered_legacy_pick_does_not_reuse_an_affinity_lease_on_a_metered_sibling() {
    use cortexkit_claustrum_client::ChargeBasis;
    use striatum_core::key_pool::PoolKey;
    use striatum_store::{PoolAcquire, PoolAcquireOutcome};

    const NOW: u64 = 1_800_000_000_000;
    const METERED: &str = "apikey:pool-vendor:metered-sibling";
    const COVERED: &str = "apikey:pool-vendor:main";
    let _clock = crate::InjectedClock::set(NOW);
    let harness = harness_with_pool_keys(
        None,
        &[ListedCredential {
            charge_basis: ChargeBasis::MeteredApi,
            ..key(METERED, &[POOL], &[POOL_VENDOR])
        }],
    );
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        rows.iter_mut()
            .find(|row| row.id == COVERED)
            .unwrap()
            .charge_basis = ChargeBasis::SubscriptionIncluded;
        assert!(credentials.apply_listing(
            &ScopedCredentialListing {
                view: "mixed-legacy-pool".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW
        ));
    }
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let principal = caller.caller_for_test().principal.clone();
    let session = format!("v1:{}:{principal}:fixture-affinity", principal.len());
    let lease = harness
        .store()
        .pool_acquire(&PoolAcquire {
            provider: POOL,
            session_id: &session,
            keys: &[PoolKey::new(METERED, None, "active")],
            now_ms: NOW as i64 - 100,
            lease_ms: 1_000,
            affinity_idle_ms: 60_000,
        })
        .unwrap();
    assert!(matches!(lease, PoolAcquireOutcome::Leased(lease) if lease.credential_id == METERED));
    let mut request = select("mason");
    request["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    request["affinity"] = json!("fixture-affinity");

    // The covered key was open during selection. At lease time it is blocked,
    // leaving only the metered key that the session previously used.
    let store = Arc::as_ptr(harness.store()) as usize;
    WALL_ON_ACQUIRE.lock().unwrap().insert(store);
    let (frame, refused) = caller.call("route.select", &request).await;
    assert!(!WALL_ON_ACQUIRE.lock().unwrap().remove(&store), "{refused}");
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "pin_unavailable", "{refused}");
    let states = harness
        .store()
        .pool_key_states(POOL, NOW as i64 + 1_000)
        .unwrap();
    assert!(
        states.get(METERED).is_none_or(|key| key.in_flight == 0),
        "{states:?}"
    );
}

#[tokio::test]
async fn captured_pool_uses_a_free_key_but_not_one_that_needs_a_probe() {
    use super::select::pin_trials::tests::trial_for;
    use striatum_core::route_state_store::CredentialRefusal;
    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    let sibling = key("apikey:pool-vendor:second", &[POOL], &[POOL_VENDOR]);
    let harness = harness_with_pool_keys(None, &[sibling]);
    let credentials = harness.credentials();
    let fence = |credential: &str| {
        crate::credential_fences::record(
            harness.store(),
            &credentials,
            &CredentialRefusal {
                provider_id: POOL.into(),
                credential_id: credential.into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            NOW as i64 - 7_200_000,
        )
        .unwrap();
    };
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let pin = striatum_core::RouteId::from_parts(POOL, POOL_MODEL_SHORT, None);
    fence("apikey:pool-vendor:main");
    let usable = trial_for(&harness, &caller, "mason", pin).await.unwrap();
    assert_eq!(usable.route.as_view(), pin);
    assert_eq!(
        usable.billing,
        striatum_core::billing::RouteBilling::PayPerToken
    );
    fence("apikey:pool-vendor:second");
    let blocked = trial_for(&harness, &caller, "mason", pin)
        .await
        .unwrap_err();
    assert_eq!(blocked.refusal.code.as_str(), "pin_unavailable");
    assert!(!blocked.refusal.detail.contains_key("reset_at_ms"));
    let live = caller
        .call(
            "route.select",
            &json!({"consumer":"mason","pin":pin.legacy_pin(),"requirements":{"iq":0}}),
        )
        .await;
    assert_eq!(answered_route(&live), pin.legacy_pin());
}

#[tokio::test]
async fn pooled_pins_skip_a_fenced_key_but_refuse_when_every_key_is_fenced() {
    use striatum_core::route_state_store::CredentialRefusal;
    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    for pin_kind in ["explicit", "slot", "project"] {
        let sibling = key("apikey:pool-vendor:second", &[POOL], &[POOL_VENDOR]);
        let harness = harness_with_pool_keys(None, &[sibling.clone()]);
        let mut credentials = BrocaCredentials::default();
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "key-pool-listing".into(),
                credentials: vec![
                    key("apikey:catalog:main", &[BORROWED], &[BORROWED]),
                    key("apikey:pool-vendor:main", &[POOL], &[POOL_VENDOR]),
                    sibling,
                ],
                ..Default::default()
            },
            NOW,
        );
        let credentials = Arc::new(std::sync::Mutex::new(credentials));
        crate::credential_fences::record(
            harness.store(),
            &credentials,
            &CredentialRefusal {
                provider_id: POOL.into(),
                credential_id: "apikey:pool-vendor:main".into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            NOW as i64,
        )
        .unwrap();
        assert_eq!(
            crate::credential_fences::live(harness.store(), &credentials)
                .unwrap()
                .len(),
            1
        );
        let mut request = select("mason");
        let pin = format!("{POOL}/{POOL_MODEL_SHORT}");
        match pin_kind {
            "explicit" => request["pin"] = json!(pin),
            "slot" => {
                request["pin_slot"] = json!("synthesizer");
                harness.edit_config(|config| {
                    config["consumers"]["synthesizer"]["pin"] = json!({"model":pin})
                });
            }
            "project" => harness.edit_config(|config| {
                config["consumers"]["mason"]["projects"]["pool-project"] = json!({"pin":pin})
            }),
            _ => unreachable!(),
        }
        let route = harness
            .bind(reserved("example-consumer"), Some("pool-project"))
            .await;
        let reply = route.call("route.select", &request).await;
        assert_eq!(answered_route(&reply), pin, "{pin_kind}");
        assert_eq!(
            reply.1["result"]["runner"]["auth"]["credential_id"], "apikey:pool-vendor:second",
            "{pin_kind}: {reply:?}"
        );
        let answer: SelectAnswer = serde_json::from_value(reply.1["result"].clone()).unwrap();
        let request =
            cortexkit_role_routing_conformance::wire::select::parse_select_request_serving(
                &request,
                super::describe::CAPABILITIES,
            )
            .unwrap();
        check_answer(&request, &answer).unwrap();
        crate::credential_fences::record(
            harness.store(),
            &credentials,
            &CredentialRefusal {
                provider_id: POOL.into(),
                credential_id: "apikey:pool-vendor:second".into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            NOW as i64,
        )
        .unwrap();
        let mut request = select("mason");
        request["pin"] = json!(pin);
        let refused = route.call("route.select", &request).await;
        assert_eq!(refused.0, FrameType::Error, "all keys fenced: {refused:?}");
        assert_eq!(refused.1["code"], "pin_unavailable");
    }
}

#[tokio::test]
async fn a_non_pool_provider_never_gets_runner_auth() {
    let harness = harness();
    let route = harness.bind(reserved("example-consumer"), None).await;
    let mut request = select("mason");
    request["pin"] = json!(PLAIN);
    let reply = route.call("route.select", &request).await;
    assert_eq!(answered_route(&reply), PLAIN);
    let answer: SelectAnswer = serde_json::from_value(reply.1["result"].clone()).unwrap();
    check_answer(&parse_select_request(&request).unwrap(), &answer).unwrap();
    assert!(answer.runner.auth.is_none());
    assert!(reply.1["result"]["runner"].get("auth").is_none());
}

#[tokio::test]
async fn an_unlisted_sign_in_method_still_requires_the_select_credential() {
    let harness = harness_with_routed_accounts(Some(&["oauth"]));
    let route = harness.bind(reserved("example-consumer"), None).await;
    let mut request = select("mason");
    request["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    let reply = route.call("route.select", &request).await;
    assert_pool_answer(&reply, &request);
}

#[tokio::test]
async fn a_routed_apikey_runner_admits_renews_and_releases_the_pool_credential() {
    use cortexkit_role_routing_conformance::wire::{
        account::AccountForAnswer, observe::AccountObserveAnswer, wire::read_reply,
    };
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let owner = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    let mut request = select("mason");
    request["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    let selected = owner.call("route.select", &request).await;
    assert_eq!(
        answered_route(&selected),
        format!("{POOL}/{POOL_MODEL_SHORT}")
    );
    let answer: SelectAnswer = serde_json::from_value(selected.1["result"].clone()).unwrap();
    check_answer(&parse_select_request(&request).unwrap(), &answer).unwrap();
    assert_eq!(answer.runner.model, answer.route);
    assert_eq!(selected.1["result"]["runner"]["auth"], json!({"pool":POOL}));

    // Under §§5.2 and 9.1, account_for names the decision's route. The vendor
    // whose models the pool borrows owns none of its accounts.
    let mut admit = json!({
        "mode":"admit", "provider":answer.route.provider, "model":answer.route.model,
        "pool":answer.runner.auth.as_ref().unwrap().pool,
        "requested_account":{"credential_id":"apikey:pool-vendor:main"},
        "conversation_key":"pooled-conversation", "admission_id":"pooled-admit",
        "decision_id":answer.decision_id,
    });
    for (field, value) in [("provider", POOL_VENDOR), ("model", "vendor-only-model")] {
        let mut wrong_route = admit.clone();
        wrong_route[field] = json!(value);
        let refused = runner.call("route.account_for", &wrong_route).await;
        assert_eq!(refused.0, FrameType::Error, "{refused:?}");
        assert_eq!(refused.1["code"], "unknown_decision", "{refused:?}");
    }
    let first = runner.call("route.account_for", &admit).await;
    assert_eq!(first.0, FrameType::Response, "{first:?}");
    let typed: AccountForAnswer = read_reply(&serde_json::to_vec(&first.1).unwrap()).unwrap();
    assert_eq!(first.1["result"]["account"]["provider"], POOL);
    assert_eq!(
        first.1["result"]["account"]["account_id"],
        "apikey:pool-vendor:main"
    );
    assert_eq!(first.1["result"]["account"]["method"], "apikey");
    assert_eq!(
        first.1["result"]["account"]["credential_id"],
        "apikey:pool-vendor:main"
    );
    assert_eq!(runner.call("route.account_for", &admit).await, first);
    assert!(!typed.pin.id.is_empty());
    admit["mode"] = json!("renew");
    admit.as_object_mut().unwrap().remove("requested_account");
    admit["admission_id"] = json!("pooled-renew");
    admit["expected_pin"] = json!({"id":typed.pin.id, "generation":typed.pin.generation});
    let renewed = runner.call("route.account_for", &admit).await;
    assert_eq!(renewed.0, FrameType::Response, "{renewed:?}");
    let _: AccountForAnswer = read_reply(&serde_json::to_vec(&renewed.1).unwrap()).unwrap();
    for member in ["id", "generation"] {
        assert_eq!(
            renewed.1["result"]["pin"][member],
            first.1["result"]["pin"][member]
        );
    }
    assert_eq!(renewed.1["result"]["account"], first.1["result"]["account"]);
    let released = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id":"pooled-finished", "kind":"run_finished", "admission_id":"pooled-renew"
            }),
        )
        .await;
    assert_eq!(released.0, FrameType::Response, "{released:?}");
    let _: AccountObserveAnswer = read_reply(&serde_json::to_vec(&released.1).unwrap()).unwrap();
    assert_eq!(released.1["result"]["observation"]["bound"], true);
    harness
        .store()
        .account_transaction(|tx| {
            let first = tx
                .admission("reserved:zeta-runner", "pooled-admit")?
                .unwrap();
            let renewed = tx
                .admission("reserved:zeta-runner", "pooled-renew")?
                .unwrap();
            assert_eq!(first.state, "reserved");
            assert_eq!(renewed.state, "finished");
            let affinity = tx
                .affinity(&first.principal, &first.conversation_hash, POOL)?
                .unwrap();
            assert_eq!(affinity.lease_valid_until, Some(renewed.lease_valid_until));
            Ok(())
        })
        .unwrap();
    let last = runner.call("route.account_observe", &json!({
        "event_id":"pooled-original-finished", "kind":"run_finished", "admission_id":"pooled-admit"
    })).await;
    assert_eq!(last.0, FrameType::Response, "{last:?}");
    harness
        .store()
        .account_transaction(|tx| {
            let row = tx
                .admission("reserved:zeta-runner", "pooled-admit")?
                .unwrap();
            assert_eq!(row.state, "finished");
            let affinity = tx
                .affinity(&row.principal, &row.conversation_hash, POOL)?
                .unwrap();
            assert!(affinity
                .lease_valid_until
                .is_none_or(|until| until <= crate::now_ms() as i64));
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn a_pooled_apikey_backoff_blocks_new_admissions_without_releasing_the_pin() {
    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    let admit = json!({
        "mode":"admit", "provider":POOL, "model":POOL_MODEL_SHORT, "pool":POOL,
        "conversation_key":"first", "admission_id":"first",
    });
    let first = runner.call("route.account_for", &admit).await;
    assert_eq!(first.0, FrameType::Response, "{first:?}");
    let backoff = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id":"pool-backoff", "kind":"transient_backoff", "admission_id":"first",
                "retry_at_ms":NOW + 3_600_000,
            }),
        )
        .await;
    assert_eq!(backoff.0, FrameType::Response, "{backoff:?}");
    assert_eq!(backoff.1["result"]["observation"]["bound"], true);
    let mut next = admit;
    next["admission_id"] = json!("next");
    next["conversation_key"] = json!("next");
    let refused = runner.call("route.account_for", &next).await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["code"], "account_pool_exhausted", "{refused:?}");
    assert_eq!(refused.1["detail"]["reset_at_ms"], NOW + 3_600_000);
    harness
        .store()
        .account_transaction(|tx| {
            let row = tx.admission("reserved:zeta-runner", "first")?.unwrap();
            let affinity = tx
                .affinity(&row.principal, &row.conversation_hash, POOL)?
                .unwrap();
            assert_eq!(
                affinity.pin_id,
                first.1["result"]["pin"]["id"].as_str().unwrap()
            );
            assert!(affinity.lease_valid_until.unwrap() > NOW as i64);
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn pooled_keys_without_account_ids_support_optional_runner_candidates() {
    use cortexkit_role_routing_conformance::wire::{account::AccountForAnswer, wire::read_reply};
    let harness = harness_with_pool_keys(
        Some(&["apikey"]),
        &[key("apikey:pool-vendor:second", &[POOL], &[POOL_VENDOR])],
    );
    let owner = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    let mut selection = select("mason");
    selection["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    let selected = owner.call("route.select", &selection).await;
    assert_eq!(selected.0, FrameType::Response, "{selected:?}");
    let mut request = json!({
        "mode":"admit", "provider":POOL, "model":POOL_MODEL_SHORT, "pool":POOL,
        "conversation_key":"no-candidates", "admission_id":"no-candidates",
        "decision_id":selected.1["result"]["decision_id"],
    });
    let first = runner.call("route.account_for", &request).await;
    assert_eq!(first.0, FrameType::Response, "{first:?}");
    let _: AccountForAnswer = read_reply(&serde_json::to_vec(&first.1).unwrap()).unwrap();
    let credential = first.1["result"]["account"]["credential_id"]
        .as_str()
        .unwrap();
    assert!(["apikey:pool-vendor:main", "apikey:pool-vendor:second"].contains(&credential));
    assert_eq!(first.1["result"]["account"]["account_id"], credential);

    let offered = if credential == "apikey:pool-vendor:main" {
        "apikey:pool-vendor:second"
    } else {
        "apikey:pool-vendor:main"
    };
    request["admission_id"] = json!("offered-key");
    request["conversation_key"] = json!("offered-key");
    request["candidates"] = json!({
        "view_digest":"runner-readable-keys",
        "accounts":[{"account_id":offered, "credential_id":offered}]
    });
    let narrowed = runner.call("route.account_for", &request).await;
    assert_eq!(narrowed.0, FrameType::Response, "{narrowed:?}");
    let _: AccountForAnswer = read_reply(&serde_json::to_vec(&narrowed.1).unwrap()).unwrap();
    assert_eq!(narrowed.1["result"]["account"]["account_id"], offered);
    assert_eq!(narrowed.1["result"]["account"]["credential_id"], offered);

    // A runner's candidates can narrow the pool's available credentials, but
    // cannot add a credential absent from the pool.
    request["admission_id"] = json!("unlisted-key");
    request["conversation_key"] = json!("unlisted-key");
    request["candidates"]["accounts"] = json!([{
        "account_id":"apikey:pool-vendor:absent", "credential_id":"apikey:pool-vendor:absent"
    }]);
    let refused = runner.call("route.account_for", &request).await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
}

#[tokio::test]
async fn a_slow_billing_plane_answers_routing_not_ready_within_the_v1_bound() {
    let harness = harness();
    harness.set_credentials(BrocaCredentials::default());
    let route = harness.bind(reserved("example-consumer"), None).await;
    let started = Instant::now();
    let reply = route.call("route.select", &select("mason")).await;
    let waited = started.elapsed();
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "routing_not_ready", "{}", reply.1);
    assert_eq!(
        reply.1["detail"],
        json!({
            "retryable":true, "retry_after_ms":1000,
            "causes":[{"code":"prices_pending", "group":"wait"}]
        }),
        "{}",
        reply.1
    );
    assert!(
        waited < Duration::from_secs(2),
        "the typed refusal must beat a caller's 3 s timeout, waited {waited:?}"
    );
}

/// A legacy launch claims its route's probe only when it launches, after
/// selection scored the route. If another request claimed that probe in
/// between, the launch is told when to retry, so selection can try another
/// route or answer a timed wait, never an untimed refusal.
#[test]
fn a_legacy_launch_that_loses_its_route_probe_is_told_when_to_retry() {
    let now = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(now);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let store = harness.store();
    crate::account_state::initialize(store).unwrap();
    let now = now as i64;
    striatum_core::RouteStateStore::record_provider_cooldown(
        store.as_ref(),
        "launch-provider",
        "launch-provider/model",
        "launch-provider/model",
        &striatum_core::route_state_store::RouteStateUpdate {
            observed_at_ms: Some(now - 2 * 3_600_000),
            cooldown_until: Some((now + 3_600_000) as f64),
            last_error: Some("provider capacity".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let credentials = harness.credentials();
    let context = crate::account_selection::ClassContext::load(
        store,
        &credentials,
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        now,
    )
    .unwrap();
    // Another request claims the due probe after the context was read.
    let origins = store.fence_rechecks().unwrap();
    assert_eq!(origins.len(), 1, "{origins:?}");
    assert!(crate::account_writer::execute(
        store,
        striatum_store::AccountCommandKind::Maintenance,
        move |tx| tx.grant_fence_rechecks(&origins, now, Some("winner")),
    )
    .unwrap());
    let result = context.claim_launch_credential(
        store,
        "launch-provider",
        "model",
        false,
        false,
        Some("loser"),
    );
    // Compared through Debug, so the check also compiles against a refusal
    // type that carries only a code and a message, and fails there.
    let shown = format!("{result:?}");
    assert_eq!(
        shown,
        format!("Err(Lost {{ retry_at: {} }})", now + 3_600_000),
        "the winner's one-hour interval is the retry time"
    );
}

/// A pool wall and an unused live continuation must survive replacing the SQL
/// copy with the sweep's captured pool clocks and offer ledger.
#[tokio::test]
async fn s8c_pool_wall_and_open_offer_match_the_sql_reference() {
    let now = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(now);
    let harness = Harness::new("key-pool-sql-reference");
    // Reproduce the catalog for s8c-pool-wall-open-offer-sql-base.json.
    crate::tests::install_archived_catalog_fixture(harness.store());
    let harness = configure_pool_keys(harness, Some(&["apikey"]), &[]);
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let request = json!({"consumer":"mason","iqs":[0,30,100]});
    let (ty, plain) = operator.call("route.what_if", &request).await;
    assert_eq!(ty, FrameType::Response, "{plain}");
    assert!(
        plain["result"]["results"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["pick"]["route"] == format!("{POOL}/{POOL_MODEL_SHORT}")),
        "{plain}"
    );
    harness
        .store()
        .pool_wall(
            POOL,
            "apikey:pool-vendor:main",
            striatum_store::PoolWallKind::RateLimited,
            now as i64 + 60_000,
            "rate_limited",
            now as i64,
        )
        .unwrap();
    super::what_if_tests::seed_open_offer(
        &harness,
        POOL,
        POOL_MODEL_SHORT,
        "apikey:pool-vendor:main",
        "apikey:pool-vendor:main",
    );
    harness.store().reload_account_state_for_test().unwrap();
    let before = super::what_if_tests::rows(&harness);
    let trace = harness.store().trace_account_reads_for_test().unwrap();
    trace.take();
    let snapshots = crate::account_state::SNAPSHOT_COUNT.load(std::sync::atomic::Ordering::Relaxed);
    let batches = harness.store().account_writer_batch_sizes_for_test();
    let (ty, reply) = operator.call("route.what_if", &request).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let mut answer = reply["result"].clone();
    answer.as_object_mut().unwrap().remove("snapshot_ms");
    answer.as_object_mut().unwrap().remove("elapsed_ms");
    let reads = trace.take();
    if std::env::var_os("STRIATUM_SWEEP_SQL_ORACLE").is_none() {
        assert_eq!(
            crate::account_state::SNAPSHOT_COUNT.load(std::sync::atomic::Ordering::Relaxed)
                - snapshots,
            1
        );
        assert!(reads.reader.is_empty(), "{:?}", reads.reader);
        assert!(reads.writer.is_empty(), "{:?}", reads.writer);
    }
    assert!(
        answer["concurrency"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["provider"] == POOL
                && row["account_id"] == "apikey:pool-vendor:main"
                && row["cap_counts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|count| count["scope"] == "account" && count["holds_in_flight"] == 2)),
        "{answer}"
    );
    assert_ne!(answer["results"], plain["result"]["results"]);
    assert_eq!(before, super::what_if_tests::rows(&harness));
    assert_eq!(
        batches,
        harness.store().account_writer_batch_sizes_for_test()
    );
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/s8c-pool-wall-open-offer-sql-base.json");
    // The recording predates the billing and setting fields; compare without them.
    let mut answer = answer;
    super::what_if_tests::project_route_settings_v1(&mut answer);
    if std::env::var_os("STRIATUM_RECORD_SWEEP").is_some() {
        std::fs::write(path, serde_json::to_string_pretty(&answer).unwrap() + "\n").unwrap();
    } else {
        let recorded: Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(answer, recorded);
    }
}

#[tokio::test]
async fn history_mover_batches_do_not_reload_account_state() {
    use striatum_core::RouteStateStore;
    let now = 1_800_000_000_000i64;
    let _clock = crate::InjectedClock::set(now as u64);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let owner = harness.bind(reserved("example-consumer"), None).await;
    let selected = owner
        .call(
            "route.select",
            &json!({"consumer":"mason","requirements":{"iq":30},"pin":PLAIN}),
        )
        .await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    let store = harness.store();
    crate::account_writer::tick(store, now).unwrap();
    let reloads = striatum_store::block_reconcile_reloads();
    for index in 0..100 {
        let row = striatum_core::route_state_store::QuotaReadingLogRow {
            account_key: "p/acct".into(),
            window_key: "primary".into(),
            observed_at: now - 7_200_000 + index,
            used_percent: 10.0,
            raw_used_percent: None,
            resets_at: None,
            window_minutes: None,
            banked_credit_count: None,
            fetched_at: None,
            stale: None,
        };
        assert_eq!(store.append_quota_readings(&[row]).unwrap(), 1);
        assert_eq!(store.move_history_batch(now).unwrap(), 1);
        crate::account_writer::tick(store, now).unwrap();
    }
    assert_eq!(store.get_quota_readings("p/acct").unwrap().len(), 100);
    assert_eq!(striatum_store::block_reconcile_reloads(), reloads);
}
