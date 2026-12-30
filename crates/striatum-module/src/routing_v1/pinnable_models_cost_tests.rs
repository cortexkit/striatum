use std::time::Instant;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use cortexkit_role_routing::service_tier::ServiceTier;
use serde_json::json;
use striatum_core::route_state_store::FactSource;
use striatum_core::RouteStateStore;
use striatum_store::group_reads::{GroupReads, StatementCounts};

use super::equivalence_tests::deps;
use super::*;
use crate::routing_v1::conformance_tests::{publish_runner_serves, reserved, test_serves, Route};
use crate::routing_v1::pin_search_trace::{Event, Trace};
use crate::routing_v1::request_cpu_bench::{
    representative_fixture, FixtureCounts, RequestFixture, FIXTURE_NOW,
};
use crate::routing_v1::row_details::Disposition;
use crate::tier_settings::Layers;

const CONSUMER: &str = "pinnable-census";
const DELEGATED: &str = "prefrontal.mason";
const OWNER: &str = "census-owner";
const RUNNER: &str = "census-runner";
const POOL: &str = "cpu-pool-0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Usable,
    AccountBlocked,
    Mixed,
    Delegated,
}

impl Case {
    fn consumer(self) -> &'static str {
        if self == Self::Delegated {
            DELEGATED
        } else {
            CONSUMER
        }
    }
}

fn validate_sql_trace(store: &crate::SharedStore, trace: &GroupReads) {
    fn readers(store: &crate::SharedStore, trace: &GroupReads, left: usize) {
        if left > 0 {
            store
                .with_reader_for_test(|conn| {
                    trace.take_statement_counts();
                    assert_eq!(
                        conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))?,
                        1
                    );
                    assert_eq!(
                        trace.take_statement_counts().unwrap(),
                        StatementCounts {
                            reader_reads: 1,
                            ..Default::default()
                        }
                    );
                    readers(store, trace, left - 1);
                    Ok(())
                })
                .unwrap();
        }
    }
    // Hold each checkout while exercising the next of the four default readers.
    readers(store, trace, 4);
    store
        .with_writer_for_test(|conn| {
            trace.take_statement_counts();
            assert_eq!(
                conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))?,
                1
            );
            conn.execute_batch(
                "CREATE TEMP TABLE census_trace_test (n INTEGER); DROP TABLE census_trace_test;",
            )?;
            assert_eq!(
                trace.take_statement_counts().unwrap(),
                StatementCounts {
                    writer_reads: 1,
                    writes: 2,
                    ..Default::default()
                }
            );
            Ok(())
        })
        .unwrap();
}

fn key(provider: &str, serves: &str) -> ListedCredential {
    let suffix = if provider == POOL {
        "census-pool"
    } else {
        "census"
    };
    ListedCredential {
        id: format!("apikey:{serves}:{suffix}"),
        account_id: (provider != POOL).then(|| format!("census-{provider}")),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        provider_ids: vec![provider.into()],
        serves: vec![serves.into()],
        ..Default::default()
    }
}

fn fixture(small: bool, case: Case) -> RequestFixture {
    let fixture = representative_fixture(FixtureCounts {
        subscription_rules: 10,
        exclusion_rules: 103,
        runner_route_rules: 0,
        catalog_facts: 836,
        listed_credentials: 39,
    });
    let store = fixture.store();
    let mut facts = store.get_facts().unwrap();
    assert_eq!(facts.len(), 836);
    // Both sizes keep every provider. The key pool serves one of those
    // providers' models at the small size and all 80 at the full size;
    // search lists each under both the original provider and the pool name.
    if small {
        facts.retain(|fact| {
            let keep = fact.model_id == "model-0"
                || (fact.provider_id == "cpu-provider-1"
                    && (1..=8).any(|i| fact.model_id == format!("model-{i}")));
            if !keep {
                store
                    .delete_fact(&fact.route_id().legacy_route_key())
                    .unwrap();
            }
            keep
        });
        assert_eq!(facts.len(), 19);
    }
    fixture.edit_config(|config| {
        config["consumers"] = json!({ (case.consumer()): {"owner":OWNER, "pay_per_token":true} });
        config["runners"] = json!([{"module":RUNNER}]);
        config["providers"] = json!({});
        config["models"] = json!({});
        config["purchased_credit_for"] = json!({"cpu-provider-1":[case.consumer()]});
        if case == Case::Mixed {
            config["models"]["cpu-provider-1/model-1"]["not_for"] = json!([CONSUMER]);
        }
    });
    for fact in &mut facts {
        fact.auth_methods = Some(vec!["apikey".into()]);
        // Rank a route from each payment setting in the first 25 results at
        // either inventory size, so those pages need the same preparations.
        if fact.model_id == "model-0" && fact.provider_id == "cpu-provider-1" {
            fact.scores.elo = 12_000.0;
        } else if fact.model_id == "model-0" && fact.provider_id == "cpu-provider-0" {
            fact.scores.elo = 11_000.0;
        }
        store.upsert_fact(fact, FactSource::Override).unwrap();
        crate::routing_v1::efforts::seed_for_test(
            fixture.harness.store_path(),
            &fact.route_id().capacity().legacy_capacity_key(),
            crate::routing_v1::efforts::test_graded("low", &["low"]),
        );
    }
    let mut credentials = crate::broca_credentials::BrocaCredentials::api_test_credentials(&facts);
    let listing = (0..11)
        .map(|i| {
            let provider = format!("cpu-provider-{i}");
            key(&provider, &provider)
        })
        .chain([key(POOL, "cpu-provider-0")])
        .collect();
    assert!(credentials.apply_listing(
        &ScopedCredentialListing {
            view: "census-logins".into(),
            credentials: listing,
            ..Default::default()
        },
        FIXTURE_NOW
    ));
    credentials.refresh_serving_methods(&Default::default(), &facts, FIXTURE_NOW as i64, &[]);
    let mut routes = Vec::new();
    for fact in &facts {
        let route = fact.route_id();
        if case != Case::Mixed || route.capacity().legacy_capacity_key() != "cpu-provider-1/model-3"
        {
            routes.push(route.capacity().legacy_capacity_key());
        }
        if fact.provider_id == "cpu-provider-0" {
            routes.push(format!("{POOL}/{}", fact.model_id));
        }
        if case == Case::AccountBlocked
            || (case == Case::Mixed
                && route.capacity().legacy_capacity_key() == "cpu-provider-1/model-4")
        {
            fence(store, &fact.provider_id, &fact.model_id);
            if fact.provider_id == "cpu-provider-0" {
                fence(store, POOL, &fact.model_id);
            }
        }
    }
    credentials.runner_declarations.insert(
        RUNNER.into(),
        crate::routing_v1::runners::parse_declaration(
            &json!({"runner":{"follows_account_choice":false}}),
        )
        .unwrap()
        .unwrap(),
    );
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &test_serves(&routes, None, "census"),
    );
    fixture.harness.set_credentials(credentials);
    if case == Case::Mixed {
        store
            .replace_operator_quality_snapshot(
                false,
                &Default::default(),
                &[("cpu-provider-1/model-2".into(), "model-2".into())].into(),
            )
            .unwrap();
        store
            .pool_wall(
                POOL,
                &key(POOL, "cpu-provider-0").id,
                striatum_store::PoolWallKind::RateLimited,
                FIXTURE_NOW as i64 + 600_000,
                "rate_limited",
                FIXTURE_NOW as i64,
            )
            .unwrap();
    }
    crate::account_state::initialize(store).unwrap();
    fixture
}

fn fence(store: &crate::SharedStore, provider: &str, model: &str) {
    let serves = if provider == POOL {
        "cpu-provider-0"
    } else {
        provider
    };
    store
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: provider.into(),
            credential_id: key(provider, serves).id,
            model: model.into(),
            until_ms: FIXTURE_NOW as i64 + 600_000,
            decision_id: format!("census/{provider}/{model}"),
            recorded_at: FIXTURE_NOW as i64,
        })
        .unwrap();
}

async fn sample(
    fixture: &RequestFixture,
    caller: &Route,
    case: Case,
    limit: usize,
    sql: &GroupReads,
) -> (Page, Vec<usize>, StatementCounts) {
    let credentials = fixture.credentials();
    let quota = Default::default();
    let deps = deps(&fixture.harness, &quota, &credentials);
    let caller = caller.caller_for_test();
    let trace = Trace::start();
    sql.take_statement_counts();
    let start = Instant::now();
    let page = search(
        Request {
            consumer: case.consumer(),
            query: "",
            limit: Some(limit),
            cursor: None,
        },
        &caller,
        &deps,
    )
    .await
    .unwrap();
    let counts = trace.counts();
    let statements = sql.take_statement_counts().unwrap();
    assert!(
        statements.reader_reads > 0,
        "the SQLite trace did not see input reads"
    );
    assert_eq!(statements.writes, 0);
    println!("{case:?} limit={limit} base={} price={} account={} effort={} tier={} prep={} sql={statements:?} elapsed_us={} counts={counts:?}", counts[Event::BaseTrial as usize], counts[Event::PinPricing as usize], counts[Event::AccountCheck as usize], counts[Event::EffortTrial as usize], counts[Event::TierTrial as usize], counts[Event::Preparation as usize], start.elapsed().as_micros());
    (page, counts.to_vec(), statements)
}

async fn assert_mixed_refusals(fixture: &RequestFixture, caller: &Route) {
    let quota = Default::default();
    let credentials = fixture.credentials();
    let deps = deps(&fixture.harness, &quota, &credentials);
    let caller = caller.caller_for_test();
    let layers = Layers::default();
    let mut inventory = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    for (provider, model, reason) in [
        ("cpu-provider-1", "model-1", Some("excluded")),
        ("cpu-provider-1", "model-2", Some("decommissioned")),
        ("cpu-provider-1", "model-3", Some("not_available")),
        ("cpu-provider-1", "model-4", None),
        (POOL, "model-0", None),
    ] {
        let pin = RouteId::from_parts(provider, model, None);
        let refused = inventory.trial(pin, None).unwrap().unwrap_err().refusal;
        if let Some(reason) = reason {
            assert_eq!(refused.detail["reason"], reason, "{pin:?}: {refused:?}");
        } else if provider == POOL {
            assert_eq!(
                refused.code.as_str(),
                "pin_unavailable",
                "{pin:?}: {refused:?}"
            );
            assert_eq!(refused.detail["reason"], "backoff", "{pin:?}: {refused:?}");
        } else {
            assert_eq!(
                refused.code.as_str(),
                "pin_unavailable",
                "{pin:?}: {refused:?}"
            );
        }
    }
}

#[tokio::test]
async fn usable_inventory_work_is_bounded_by_shared_inputs_and_page_details() {
    check_cost(Case::Usable).await;
}

#[tokio::test]
async fn account_blocked_inventory_work_is_bounded_by_shared_inputs() {
    check_cost(Case::AccountBlocked).await;
}

#[tokio::test]
async fn mixed_inventory_work_is_bounded_by_shared_inputs() {
    check_cost(Case::Mixed).await;
}

#[tokio::test]
async fn delegated_inventory_work_is_bounded_by_shared_payment_attempts() {
    check_cost(Case::Delegated).await;
}

async fn check_cost(case: Case) {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let mut results = Vec::new();
    let mut wide_results = Vec::new();
    for (small, expected_pairs) in [(true, 20), (false, 916)] {
        let fixture = fixture(small, case);
        let project = (case == Case::Delegated).then_some("fixture-cost-project");
        let daemon = if let Some(project) = project {
            let daemon = fixture.harness.project_daemon().await;
            // Both the pool and two directly serving providers need trials;
            // the other providers must not disappear from the candidate index.
            daemon.set(
                project,
                json!({"delegated_providers":[POOL,"cpu-provider-0","cpu-provider-1"]}),
            );
            Some(daemon)
        } else {
            None
        };
        let caller = fixture.harness.bind(reserved(OWNER), project).await;
        let sql = fixture.store().trace_sql_statements_for_test().unwrap();
        validate_sql_trace(fixture.store(), sql);
        let (page, counts, statements) = sample(&fixture, &caller, case, 1, sql).await;
        let count = |event| counts[event as usize];
        assert_eq!(count(Event::BaseTrial), expected_pairs, "{case:?}");
        assert_eq!(count(Event::Inputs), 1);
        assert_eq!(count(Event::Sweep), 1);
        assert_eq!(count(Event::PoolView), 1);
        assert_eq!(count(Event::CandidateIndex), 1);
        assert_eq!(count(Event::Sort), 1);
        assert_eq!(count(Event::MultiCandidateScore), 0);
        if let (Some(daemon), Some(project)) = (&daemon, project) {
            assert_eq!(daemon.gets(project), 1);
            assert!(count(Event::Preparation) <= 1 + 6 * (1 + ServiceTier::ALL.len()));
            assert!((1..expected_pairs).contains(&count(Event::BaseUsable)));
        } else {
            assert!(count(Event::Preparation) <= 2 * (1 + ServiceTier::ALL.len()));
        }
        assert_eq!(count(Event::PinPricing), count(Event::AccountCheck));
        if case == Case::AccountBlocked {
            assert!(page.rows.is_empty());
            assert_eq!(count(Event::BaseUsable), 0);
            assert_eq!(count(Event::AccountCheck), expected_pairs);
        } else {
            assert_eq!(page.rows.len(), 1);
            assert!(page.next_cursor.is_some());
        }
        if case == Case::Usable {
            let (wide, wide_counts, wide_sql) = sample(&fixture, &caller, case, 25, sql).await;
            assert_eq!(wide.rows.len(), expected_pairs.min(25));
            for (page, counts) in [(&page, &counts), (&wide, &wide_counts)] {
                assert_eq!(counts[Event::BaseTrial as usize], expected_pairs);
                assert_eq!(counts[Event::BaseUsable as usize], expected_pairs);
                assert_eq!(counts[Event::EffortTrial as usize], page.rows.len());
                assert_eq!(
                    counts[Event::TierTrial as usize],
                    (ServiceTier::ALL.len() + 1) * page.rows.len()
                );
                assert!(page.rows.iter().all(|row| matches!(&row.disposition, Disposition::Usable { variants, service_tiers, .. } if variants == &["low"] && service_tiers == &[ServiceTier::Standard])));
            }
            wide_results.push((wide_counts, wide_sql));
        } else if case == Case::Mixed {
            assert!((1..expected_pairs).contains(&count(Event::BaseUsable)));
            assert_mixed_refusals(&fixture, &caller).await;
        }
        results.push((counts, statements));
    }
    let (lo, lo_sql) = &results[0];
    let (hi, hi_sql) = &results[1];
    assert_eq!(lo_sql, hi_sql, "{case:?}");
    assert_eq!(
        &lo[..Event::BaseTrial as usize],
        &hi[..Event::BaseTrial as usize],
        "{case:?}"
    );
    for event in [Event::PinPricing, Event::AccountCheck] {
        assert!(
            hi[event as usize] > lo[event as usize] && lo[event as usize] > 0,
            "{case:?}: {event:?}"
        );
    }
    if case == Case::Usable {
        let (lo, lo_sql) = &wide_results[0];
        let (hi, hi_sql) = &wide_results[1];
        assert_eq!(lo_sql, hi_sql, "wide page");
        assert_eq!(
            &lo[..Event::BaseTrial as usize],
            &hi[..Event::BaseTrial as usize],
            "wide page"
        );
    }
}
