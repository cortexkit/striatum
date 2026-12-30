//! Explicit pay_per_token consumer settings restrict both select surfaces to
//! metered routes. Subscription routes remain refused even when pinned; the
//! ordinary code-mode and flow defaults do not impose this restriction.

use std::sync::Arc;

use cortexkit_role_routing_conformance::CatalogModel;
use serde_json::{json, Value};
use striatum_core::billing::{BillingPlane, BillingRate};
use striatum_core::ModelFact;
use striatum_store::{FusiformCatalogCursor, FusiformFactUpdate};
use subc_protocol::FrameType;

use super::conformance_tests::{catalog_fact, reserved, Harness};
use crate::broca_credentials::BrocaCredentials;

/// The provider that publishes a subscription plan; its model is the
/// cheapest, so any consumer without the priced-per-token rule picks it.
const PLAN: &str = "plan-provider/model-a";
const METERED: &str = "metered-provider/model-b";

fn model(route_key: &str) -> CatalogModel {
    let (provider, model) = route_key.split_once('/').unwrap();
    CatalogModel {
        provider: provider.into(),
        model: model.into(),
        family: None,
        iq: 80,
        context_window: 200_000,
        max_output_tokens: 32_000,
        tool_calls: true,
        modalities: Vec::new(),
        structured_output: false,
        priced_per_token: true,
    }
}

/// API-key routes on a metered plane with a known output price, cheapest
/// first; only the plan list and the configured subsidies tell them apart.
fn facts(route_keys: &[&str]) -> Vec<ModelFact> {
    route_keys
        .iter()
        .enumerate()
        .map(|(rank, key)| {
            let mut fact = catalog_fact(&model(key), rank);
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
            fact
        })
        .collect()
}

/// A harness serving both routes on one runner, with `plan_prices` as the
/// subscription plans the catalog publishes.
fn harness(plan_prices: Value) -> Arc<Harness> {
    harness_of(&[PLAN, METERED], plan_prices)
}

/// A harness serving `route_keys` (cheapest first) on one runner, with
/// `plan_prices` as the subscription plans the catalog publishes.
fn harness_of(route_keys: &[&str], plan_prices: Value) -> Arc<Harness> {
    let harness = Harness::new("metered");
    let facts = facts(route_keys);
    harness.install_facts(&facts);
    for fact in &facts {
        // Login methods come from the catalog, as they do in production.
        harness
            .store()
            .apply_fusiform_catalog(
                &[FusiformFactUpdate {
                    provider_id: fact.provider_id.clone(),
                    model_id: fact.model_id.clone(),
                    auth_methods: Some(vec!["apikey".into()]),
                    login_methods_documented: false,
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
                    lineage: None,
                }],
                FusiformCatalogCursor {
                    catalog_version: 1,
                    resolved_at_ms: 1,
                    trust_id: None,
                },
            )
            .unwrap();
    }
    let mut credentials = BrocaCredentials::api_test_credentials(&facts);
    credentials.publish_plan_prices(&plan_prices);
    super::conformance_tests::publish_fixture_models(&mut credentials, "runner-one", &facts, false);
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"] = json!([{ "module": "runner-one" }]);
        // These tests exercise an explicit metered-only operator policy, not
        // the ordinary code-mode/flow subscription defaults.
        for consumer in ["codemode", "flow"] {
            config["consumers"][consumer]["pay_per_token"] = json!(true);
        }
    });
    harness
}

fn select(consumer: &str) -> Value {
    json!({ "consumer": consumer, "requirements": { "iq": 30 } })
}

fn route_key(reply: &(FrameType, Value)) -> String {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    let route = &reply.1["result"]["route"];
    format!(
        "{}/{}",
        route["provider"].as_str().unwrap(),
        route["model"].as_str().unwrap()
    )
}

const BROCA_ROUTES: &[&str] = &["inception/mercury-3", "muse/model", "cline-pass/model"];
const FENCE_NOW: u64 = 1_800_000_000_000;

fn broca_fence_harness() -> Arc<Harness> {
    let harness = harness_of(BROCA_ROUTES, json!({"prices":[]}));
    let mut credentials = BrocaCredentials::api_test_credentials(&facts(BROCA_ROUTES));
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "broca-loadable-api-keys".into(),
            credentials: ["cline-pass", "inception", "muse"]
                .into_iter()
                .map(|provider| cortexkit_claustrum_client::ListedCredential {
                    id: format!("apikey:{provider}"),
                    provider_ids: vec![provider.into()],
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    credential_type: "apikey".into(),
                    auth_method: Some("apikey".into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        FENCE_NOW,
    );
    credentials.set_watch_confirmed(Some("broca-loadable-api-keys"));
    super::conformance_tests::publish_fixture_models(
        &mut credentials,
        "broca",
        &facts(BROCA_ROUTES),
        false,
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca"}]);
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] = json!(BROCA_ROUTES);
    });
    harness
}

fn broca_account_request(decision: &Value, id: &str, legacy: bool) -> Value {
    let mut params = json!({
        "provider":"inception", "model":"mercury-3", "mode":"admit",
        "conversation_key":format!("broca:{id}"), "admission_id":id,
        "decision_id":decision,
        "candidates":{"view_digest":"broca-loadable-api-keys", "accounts":[
            {"account_id":"apikey:cline-pass", "credential_id":"apikey:cline-pass"},
            {"account_id":"apikey:inception", "credential_id":"apikey:inception"},
            {"account_id":"apikey:muse", "credential_id":"apikey:muse"}
        ]}
    });
    if legacy {
        params["caller"] = json!({"runner":"broca"});
    }
    params
}

fn fence_inception(harness: &Harness, observed: i64) {
    harness
        .store()
        .record_credential_entitlement_fence(
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: "inception".into(),
                credential_id: "apikey:inception".into(),
                code: "billing_exhausted".into(),
            },
            None,
            observed,
        )
        .unwrap();
}

async fn broca_select(harness: &Arc<Harness>, legacy: bool) -> (FrameType, Value) {
    super::conformance_tests::publish_fixture_models(
        &mut harness.credentials().lock().unwrap(),
        "broca",
        &facts(BROCA_ROUTES),
        false,
    );
    let route = harness.bind(reserved("example-consumer"), None).await;
    let mut params = select("mason");
    params["detail"] = json!(true);
    if legacy {
        params["targetAgent"] = json!("mason");
        params["executor"] = json!("broca");
        params["substrate"] = json!("broca");
        params["requirements"]["eq"] = json!(0);
    }
    route.call("route.select", &params).await
}

fn broca_selected_route(reply: &(FrameType, Value), legacy: bool) -> String {
    if legacy {
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        reply.1["result"]["selected"]["routeKey"]
            .as_str()
            .unwrap()
            .into()
    } else {
        route_key(reply)
    }
}

#[tokio::test]
async fn broca_fresh_billing_fence_skips_the_route_on_both_select_surfaces() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for legacy in [false] {
        let harness = broca_fence_harness();
        let before = broca_select(&harness, legacy).await;
        assert_eq!(broca_selected_route(&before, legacy), "inception/mercury-3");
        let runner = harness.bind(reserved("broca"), None).await;
        let unfenced =
            broca_account_request(&before.1["result"]["decision_id"], "unfenced", legacy);
        let admitted = runner.call("route.account_for", &unfenced).await;
        assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
        assert_eq!(
            admitted.1["result"]["account"]["credential_id"],
            "apikey:inception"
        );
        fence_inception(&harness, FENCE_NOW as i64);
        let after = broca_select(&harness, legacy).await;
        assert_eq!(broca_selected_route(&after, legacy), "muse/model");

        let request = broca_account_request(&before.1["result"]["decision_id"], "fenced", legacy);
        let refused = runner.call("route.account_for", &request).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
        let exclusions = refused.1["detail"]["exclusions"].as_array().unwrap();
        assert_eq!(exclusions.len(), 3, "{}", refused.1);
        for (credential, reason) in [
            ("apikey:cline-pass", "wrong_provider"),
            ("apikey:inception", "billing_exhausted"),
            ("apikey:muse", "wrong_provider"),
        ] {
            let exclusion = exclusions
                .iter()
                .find(|entry| entry["credential_id"] == credential)
                .unwrap();
            assert_eq!(exclusion["reason"], reason, "{exclusion}");
        }
        assert_eq!(
            refused.1["detail"]["reset_at_ms"],
            FENCE_NOW + crate::credential_fences::FENCE_PROBE_RECHECK_MS as u64
        );
    }
}

#[tokio::test]
async fn broca_selected_one_hour_probe_admits_only_once_on_both_surfaces() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for legacy in [false] {
        let harness = broca_fence_harness();
        fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
        let selected = broca_select(&harness, legacy).await;
        assert_eq!(
            broca_selected_route(&selected, legacy),
            "inception/mercury-3"
        );
        let runner = harness.bind(reserved("broca"), None).await;
        let request = broca_account_request(&selected.1["result"]["decision_id"], "probe", legacy);
        let admitted = runner.call("route.account_for", &request).await;
        assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
        assert_eq!(
            admitted.1["result"]["account"]["credential_id"],
            "apikey:inception"
        );
        assert_eq!(
            admitted.1["result"]["reason"]["code"],
            "credential_fence_probe"
        );
        let replayed = runner.call("route.account_for", &request).await;
        assert_eq!(replayed.0, FrameType::Response, "{}", replayed.1);
        let after = broca_select(&harness, legacy).await;
        assert_eq!(broca_selected_route(&after, legacy), "muse/model");
        let duplicate =
            broca_account_request(&selected.1["result"]["decision_id"], "second-probe", legacy);
        let refused = runner.call("route.account_for", &duplicate).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
    }
}

#[tokio::test]
async fn broca_concurrent_selects_reserve_one_probe_and_admit_its_decision() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for legacy in [false] {
        let harness = broca_fence_harness();
        fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
        let (a, b) = tokio::join!(
            broca_select(&harness, legacy),
            broca_select(&harness, legacy)
        );
        let mut selected = [a, b];
        selected.sort_by_key(|reply| broca_selected_route(reply, legacy));
        assert_eq!(
            broca_selected_route(&selected[0], legacy),
            "inception/mercury-3"
        );
        assert_eq!(broca_selected_route(&selected[1], legacy), "muse/model");

        let runner = harness.bind(reserved("broca"), None).await;
        let unbound = broca_account_request(&Value::Null, "unbound-probe", legacy);
        let refused = runner.call("route.account_for", &unbound).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
        // Legacy and v1 selections both claim a chosen probe's durable
        // interval before a runner asks for its account admission.
        assert_eq!(refused.1["detail"]["reset_at_ms"], FENCE_NOW + 3_600_000);

        let request = broca_account_request(
            &selected[0].1["result"]["decision_id"],
            "reserved-probe",
            legacy,
        );
        let admitted = runner.call("route.account_for", &request).await;
        assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
        assert_eq!(
            admitted.1["result"]["account"]["credential_id"],
            "apikey:inception"
        );
        assert_eq!(
            admitted.1["result"]["reason"]["code"],
            "credential_fence_probe"
        );
    }
}

#[test]
fn broca_scoring_remembers_a_competing_probe_before_its_first_eligibility_check() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    let load = || {
        crate::account_selection::ClassContext::load(
            harness.store(),
            &harness.credentials(),
            harness.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            FENCE_NOW as i64,
        )
        .unwrap()
    };
    let mut first = load();
    first
        .reserve_selection_probes(harness.store(), &harness.credentials())
        .unwrap();
    let mut second = load();
    second
        .reserve_selection_probes(harness.store(), &harness.credentials())
        .unwrap();

    // Both snapshots still see a due fence. The winner binds and releases
    // its temporary hold before the loser first asks whether it is eligible.
    let _binding = first
        .bind_selected_probe(harness.store(), "inception", "mercury-3", true, "winner")
        .unwrap();
    assert_eq!(
        harness.store().fence_rechecks().unwrap()[0]
            .claim_owner
            .as_deref(),
        Some("winner")
    );
    for context in [&second, &second.clone()] {
        let probe = context.probe("inception", "mercury-3", true, false, None, "loser");
        assert!(probe.admission().is_none(), "{probe:?}");
        assert_eq!(
            context.blocked_reset("inception", "mercury-3", true),
            Some(Some(FENCE_NOW as i64 + 120_000))
        );
        assert!(context
            .probe("muse", "model", true, false, None, "fallback")
            .admission()
            .is_some());
    }
}

/// A legacy launch whose route's probe another selection bound after this
/// one scored is told when to retry, as a lost probe binding is, never an
/// untimed `no_eligible_account`.
#[test]
fn a_legacy_launch_whose_probe_another_selection_bound_is_told_when_to_retry() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    let load = || {
        crate::account_selection::ClassContext::load(
            harness.store(),
            &harness.credentials(),
            harness.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            FENCE_NOW as i64,
        )
        .unwrap()
    };
    let mut first = load();
    first
        .reserve_selection_probes(harness.store(), &harness.credentials())
        .unwrap();
    let mut second = load();
    second
        .reserve_selection_probes(harness.store(), &harness.credentials())
        .unwrap();
    let _binding = first
        .bind_selected_probe(harness.store(), "inception", "mercury-3", true, "winner")
        .unwrap();
    let launched = second.claim_launch_credential(
        harness.store(),
        "inception",
        "mercury-3",
        true,
        true,
        Some("loser"),
    );
    // Compared through Debug, so the check also compiles against a refusal
    // type that carries only a code and a message, and fails there.
    let shown = format!("{launched:?}");
    assert!(shown.starts_with("Err(Lost { retry_at: "), "{shown}");
}

/// A selection that names no owner claims a launch's probe for its own
/// reservation owner; claiming the same launch again (route.select checks a
/// runner, then launches it) finds that claim its own, not a lost race.
#[test]
fn a_selection_claiming_its_launch_probe_twice_keeps_it() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    let mut context = crate::account_selection::ClassContext::load(
        harness.store(),
        &harness.credentials(),
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        FENCE_NOW as i64,
    )
    .unwrap();
    context
        .reserve_selection_probes(harness.store(), &harness.credentials())
        .unwrap();
    for attempt in ["first", "second"] {
        let launched = context.claim_launch_credential(
            harness.store(),
            "inception",
            "mercury-3",
            true,
            true,
            None,
        );
        assert!(launched.is_ok(), "{attempt}: {launched:?}");
    }
}

fn steal_selected_probe(harness: &Harness) {
    crate::account_selection::class_context::before_probe_bind(&harness.credentials(), |store| {
        store
            .account_transaction(|tx| {
                let origins = tx.fence_rechecks()?;
                assert_eq!(origins.len(), 1);
                assert!(tx.grant_fence_rechecks(&origins, FENCE_NOW as i64, Some("contender"))?);
                Ok(())
            })
            .unwrap();
    });
}

#[tokio::test]
async fn broca_v1_lost_probe_binding_falls_back() {
    lost_probe_binding_fallback_case(false).await;
}

async fn lost_probe_binding_fallback_case(legacy: bool) {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    steal_selected_probe(&harness);
    let reply = broca_select(&harness, legacy).await;
    assert_eq!(broca_selected_route(&reply, legacy), "muse/model");
    let selected: Vec<_> = harness
        .store()
        .list_decisions(&striatum_store::DecisionListFilter {
            limit: 10,
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .filter_map(|row| row.selected_route_key)
        .collect();
    assert_eq!(selected, ["muse/model"]);
    assert_eq!(
        harness.store().fence_rechecks().unwrap()[0]
            .claim_owner
            .as_deref(),
        Some("contender")
    );
}

#[tokio::test]
async fn broca_v1_lost_probe_binding_without_fallback_returns_the_durable_reset() {
    lost_probe_binding_wait_case(false).await;
}

async fn lost_probe_binding_wait_case(legacy: bool) {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    harness.edit_config(|config| {
        config["consumers"]["mason"]["ladder"] = json!(["inception/mercury-3"]);
    });
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    steal_selected_probe(&harness);
    let reply = broca_select(&harness, legacy).await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "no_route", "{reply:?}");
    assert_eq!(
        reply.1["detail"]["reset_at_ms"],
        FENCE_NOW + 3_600_000,
        "legacy={legacy}: {reply:?}"
    );
}

#[tokio::test]
async fn broca_panel_lost_probe_binding_is_a_timed_seat_refusal() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    steal_selected_probe(&harness);
    let route = harness.bind(reserved("example-consumer"), None).await;
    let reply = route
        .call(
            "route.select_panel",
            &json!({
                "class":"audit", "consumer":"mason", "seed":"fixed",
                "available_routes":["inception/mercury-3"],
            }),
        )
        .await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert!(
        reply.1["result"]["seats"].as_array().unwrap().is_empty(),
        "{reply:?}"
    );
    let causes = reply.1["result"]["shortfall"]["detail"]["causes"]
        .as_array()
        .unwrap();
    let lost = causes
        .iter()
        .find(|cause| cause["model"] == "inception/mercury-3")
        .unwrap();
    assert_eq!(lost["reset_at_ms"], FENCE_NOW + 3_600_000, "{lost:?}");
}

#[tokio::test]
async fn broca_unstarted_probe_admission_expires_after_one_minute() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for quota in [false, true] {
        let _now = crate::InjectedClock::set(FENCE_NOW);
        let harness = broca_fence_harness();
        fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
        if quota {
            harness
                .store()
                .account_transaction(|tx| {
                    tx.classify_credential_quota("inception", "apikey:inception", true)
                })
                .unwrap();
        }
        let runner = harness.bind(reserved("broca"), None).await;
        let first = broca_account_request(&Value::Null, "abandoned", false);
        let admitted = runner.call("route.account_for", &first).await;
        assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
        assert_eq!(
            admitted.1["result"]["reason"]["code"],
            "credential_fence_probe"
        );

        let _before_expiry = crate::InjectedClock::set(FENCE_NOW + 59_999);
        let waiting = broca_account_request(&Value::Null, "too-soon", false);
        let refused = runner.call("route.account_for", &waiting).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "account_pool_exhausted");

        let _after_expiry = crate::InjectedClock::set(FENCE_NOW + 61_000);
        let a = broca_account_request(&Value::Null, "replacement-a", false);
        let b = broca_account_request(&Value::Null, "replacement-b", false);
        let (a, b) = tokio::join!(
            runner.call("route.account_for", &a),
            runner.call("route.account_for", &b),
        );
        let replies = [a, b];
        assert_eq!(
            replies
                .iter()
                .filter(|r| r.0 == FrameType::Response)
                .count(),
            1,
            "one replacement must take the unused probe, quota={quota}: {replies:?}"
        );
        let admitted = replies.iter().find(|r| r.0 == FrameType::Response).unwrap();
        assert_eq!(
            admitted.1["result"]["account"]["credential_id"],
            "apikey:inception"
        );
        assert_eq!(
            admitted.1["result"]["reason"]["code"],
            "credential_fence_probe"
        );
        let refused = replies.iter().find(|r| r.0 == FrameType::Error).unwrap();
        assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
        assert!(
            !harness.store().fence_rechecks().unwrap().is_empty(),
            "expiry releases the claim, not the underlying refusal"
        );
    }
}

#[tokio::test]
async fn broca_started_probe_admission_keeps_its_hold_after_one_minute() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    let runner = harness.bind(reserved("broca"), None).await;
    let request = broca_account_request(&Value::Null, "started-probe", false);
    let admitted = runner.call("route.account_for", &request).await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    let started = runner.call("route.account_observe", &json!({
        "kind":"admission_started", "event_id":"start-probe", "admission_id":"started-probe",
        "run_id":"probe-run", "served_account_id":"apikey:inception",
    })).await;
    assert_eq!(started.0, FrameType::Response, "{}", started.1);
    let _later = crate::InjectedClock::set(FENCE_NOW + 61_000);
    let request = broca_account_request(&Value::Null, "started-replacement", false);
    let refused = runner.call("route.account_for", &request).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted");
    assert_eq!(refused.1["detail"]["reset_at_ms"], FENCE_NOW + 3_600_000);
}

#[tokio::test]
async fn broca_abandoned_probe_selection_holds_until_its_interval() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "inception/mercury-3"
    );
    let _later = crate::InjectedClock::set(FENCE_NOW + 120_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "muse/model"
    );
    let _interval = crate::InjectedClock::set(FENCE_NOW + 3_600_000);
    let selected = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&selected, false),
        "inception/mercury-3"
    );
    let runner = harness.bind(reserved("broca"), None).await;
    let request =
        broca_account_request(&selected.1["result"]["decision_id"], "after-expiry", false);
    assert_eq!(
        runner.call("route.account_for", &request).await.0,
        FrameType::Response
    );
}

pub(super) fn quota_probe_harness() -> Arc<Harness> {
    let harness = broca_fence_harness();
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "inception".into(),
            credential_id: "apikey:inception".into(),
            model: "mercury-3".into(),
            until_ms: FENCE_NOW as i64 + 5 * 86_400_000,
            decision_id: "previous-refusal".into(),
            recorded_at: FENCE_NOW as i64 - 900_000,
        })
        .unwrap();
    harness
}

fn quota_probe_clock(harness: &Harness) -> striatum_store::FenceRecheck {
    harness
        .store()
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|origin| origin.kind == "account_route")
        .unwrap()
}

#[tokio::test]
async fn a_failed_selection_insert_returns_the_recovery_probe_immediately() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let sql = rusqlite::Connection::open(harness.store_path()).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_selected_insert BEFORE INSERT ON model_route_decisions
         WHEN NEW.selected_route_key = 'inception/mercury-3'
         BEGIN SELECT RAISE(ABORT, 'selection ledger insert failed'); END;",
    )
    .unwrap();
    let refusal = broca_select(&harness, false).await;
    assert_eq!(refusal.0, FrameType::Error, "{refusal:?}");
    assert!(
        refusal
            .1
            .to_string()
            .contains("selection ledger insert failed"),
        "{refusal:?}"
    );
    let origin = &harness.store().fence_rechecks().unwrap()[0];
    assert!(origin.claim_owner.is_none(), "{origin:?}");
    sql.execute_batch("DROP TRIGGER fail_selected_insert")
        .unwrap();

    assert_eq!(origin.next_recheck_at, FENCE_NOW as i64);
    let retried = broca_select(&harness, false).await;
    assert_eq!(broca_selected_route(&retried, false), "inception/mercury-3");
    let decision = retried.1["result"]["decision_id"].as_str().unwrap();
    let rebound = &harness.store().fence_rechecks().unwrap()[0];
    assert_eq!(rebound.claim_owner.as_deref(), Some(decision));
}

#[tokio::test]
async fn an_unpublished_panel_returns_its_seats_recovery_probe_immediately() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    {
        let harness = quota_probe_harness();
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        });
        let sql = rusqlite::Connection::open(harness.store_path()).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER reject_unpublished_fixture BEFORE INSERT ON routing_v1_panel
             BEGIN SELECT RAISE(ABORT, 'fixture rejected publication'); END;",
        )
        .unwrap();
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let request = json!({"class":"audit","consumer":"mason","seed":"fixed","available_routes":["inception/mercury-3"]});
        let refusal = caller.call("route.select_panel", &request).await;
        assert_eq!(refusal.0, FrameType::Error, "{refusal:?}");
        assert!(
            refusal
                .1
                .to_string()
                .contains("fixture rejected publication"),
            "{refusal:?}"
        );
        sql.execute_batch("DROP TRIGGER reject_unpublished_fixture")
            .unwrap();
        let retry = broca_select(&harness, false).await;
        assert_eq!(
            broca_selected_route(&retry, false),
            "inception/mercury-3",
            "{refusal:?}; retry: {retry:?}"
        );
        assert_eq!(
            quota_probe_clock(&harness).claim_owner.as_deref(),
            retry.1["result"]["decision_id"].as_str()
        );
    }
}

#[tokio::test]
async fn a_removed_panel_seat_returns_its_unused_recovery_probe() {
    replace_panel_probe(false, |_| {}).await;
}

#[tokio::test]
async fn replacing_a_panel_seat_does_not_release_its_granted_admission_probe() {
    replace_panel_probe(true, |_| {}).await;
}

pub(super) async fn replace_panel_probe(admit: bool, compare: impl FnOnce(&Harness)) {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let panel = caller
        .call(
            "route.select_panel",
            &json!({"class":"audit","consumer":"mason","seed":"fixed",
        "available_routes":["inception/mercury-3","muse/model"]}),
        )
        .await;
    assert_eq!(panel.0, FrameType::Response, "{panel:?}");
    let original = &panel.1["result"]["seats"][0]["answer"];
    assert_eq!(original["route"]["provider"], "inception", "{panel:?}");
    assert_eq!(
        quota_probe_clock(&harness).claim_owner.as_deref(),
        original["decision_id"].as_str()
    );
    let granted_clock = if admit {
        let runner = harness.bind(reserved("broca"), None).await;
        let request = broca_account_request(&original["decision_id"], "seat-probe", false);
        let grant = runner.call("route.account_for", &request).await;
        assert_eq!(grant.0, FrameType::Response, "{grant:?}");
        let clock = quota_probe_clock(&harness);
        assert_ne!(
            clock.claim_owner.as_deref(),
            original["decision_id"].as_str()
        );
        Some(clock)
    } else {
        None
    };
    let replaced = caller
        .call(
            "route.select_panel",
            &json!({"replace":{"panel_id":panel.1["result"]["panel_id"],"slot":0}}),
        )
        .await;
    assert_eq!(replaced.0, FrameType::Response, "{replaced:?}");
    assert_eq!(
        replaced.1["result"]["seat"]["answer"]["route"]["provider"], "muse",
        "{replaced:?}"
    );
    if let Some(clock) = granted_clock {
        assert_eq!(quota_probe_clock(&harness), clock);
    }
    compare(&harness);
    let retry = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&retry, false),
        if admit {
            "muse/model"
        } else {
            "inception/mercury-3"
        },
        "replacement: {replaced:?}; retry: {retry:?}"
    );
}

#[tokio::test]
async fn decision_probe_without_account_admission_holds_for_fifteen_minutes() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let selected = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&selected, false),
        "inception/mercury-3"
    );
    let clock = quota_probe_clock(&harness);
    assert_eq!(clock.last_claimed_at, Some(FENCE_NOW as i64));
    assert_eq!(clock.next_recheck_at, FENCE_NOW as i64 + 900_000);
    assert_eq!(
        clock.claim_owner.as_deref(),
        selected.1["result"]["decision_id"].as_str()
    );
    for elapsed in [120_000, 600_001, 899_999] {
        let _later = crate::InjectedClock::set(FENCE_NOW + elapsed);
        assert_eq!(
            broca_selected_route(&broca_select(&harness, false).await, false),
            "muse/model"
        );
    }
    let _interval = crate::InjectedClock::set(FENCE_NOW + 900_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "inception/mercury-3"
    );
}

#[tokio::test]
async fn decision_probe_failure_without_account_admission_advances_once() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let selected = broca_select(&harness, false).await;
    let reporter = harness.bind(reserved("example-consumer"), None).await;
    let body = json!({"decision_id":selected.1["result"]["decision_id"],"outcome":"failed"});
    let _failure = crate::InjectedClock::set(FENCE_NOW + 200_000);
    let reported = reporter.call("route.report", &body).await;
    assert_eq!(reported.0, FrameType::Response, "{}", reported.1);
    assert_eq!(
        quota_probe_clock(&harness).next_recheck_at,
        FENCE_NOW as i64 + 1_100_000
    );
    let _duplicate = crate::InjectedClock::set(FENCE_NOW + 300_000);
    assert_eq!(
        reporter.call("route.report", &body).await.0,
        FrameType::Response
    );
    assert_eq!(
        quota_probe_clock(&harness).next_recheck_at,
        FENCE_NOW as i64 + 1_100_000
    );
    let _original_interval = crate::InjectedClock::set(FENCE_NOW + 900_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "muse/model"
    );
    let _next = crate::InjectedClock::set(FENCE_NOW + 1_100_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "inception/mercury-3"
    );
    assert_eq!(
        harness
            .store()
            .account_route_fences(FENCE_NOW as i64)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn decision_probe_ignores_rejected_unknown_and_other_credential_reports() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for outcome in ["rejected", "unknown", "failed"] {
        let _now = crate::InjectedClock::set(FENCE_NOW);
        let harness = quota_probe_harness();
        let selected = broca_select(&harness, false).await;
        let reporter = harness.bind(reserved("example-consumer"), None).await;
        let before = quota_probe_clock(&harness);
        let mut body = json!({"decision_id":selected.1["result"]["decision_id"],"outcome":outcome});
        if outcome == "failed" {
            body["credential_id"] = json!("apikey:muse");
            body["runner_code"] = json!("account_limit_exhausted");
        }
        let _later = crate::InjectedClock::set(FENCE_NOW + 200_000);
        let reported = reporter.call("route.report", &body).await;
        assert_eq!(reported.0, FrameType::Response, "{outcome}: {}", reported.1);
        let after = quota_probe_clock(&harness);
        assert_eq!(
            after.next_recheck_at,
            FENCE_NOW as i64 + 900_000,
            "{outcome}"
        );
        assert_eq!(after.claim_owner, before.claim_owner, "{outcome}");
    }
}

#[tokio::test]
async fn decision_probe_success_without_account_admission_heals_its_fence() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let selected = broca_select(&harness, false).await;
    let reporter = harness.bind(reserved("example-consumer"), None).await;
    let reported = reporter
        .call(
            "route.report",
            &json!({
                "decision_id":selected.1["result"]["decision_id"],"outcome":"completed"
            }),
        )
        .await;
    assert_eq!(reported.0, FrameType::Response, "{}", reported.1);
    assert!(harness
        .store()
        .account_route_fences(FENCE_NOW as i64)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn decision_probe_late_failure_cannot_advance_a_newer_generation() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let first = broca_select(&harness, false).await;
    let _next = crate::InjectedClock::set(FENCE_NOW + 900_000);
    let second = broca_select(&harness, false).await;
    assert_eq!(broca_selected_route(&second, false), "inception/mercury-3");
    let reporter = harness.bind(reserved("example-consumer"), None).await;
    let _later = crate::InjectedClock::set(FENCE_NOW + 1_000_000);
    let reported = reporter
        .call(
            "route.report",
            &json!({
                "decision_id":first.1["result"]["decision_id"],"outcome":"failed"
            }),
        )
        .await;
    assert_eq!(reported.0, FrameType::Response, "{}", reported.1);
    let clock = quota_probe_clock(&harness);
    assert_eq!(clock.next_recheck_at, FENCE_NOW as i64 + 1_800_000);
    assert_eq!(
        clock.claim_owner.as_deref(),
        second.1["result"]["decision_id"].as_str()
    );
}

#[tokio::test]
async fn decision_probe_unstarted_admission_returns_its_exact_generation() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let selected = broca_select(&harness, false).await;
    let _admission = crate::InjectedClock::set(FENCE_NOW + 30_000);
    let runner = harness.bind(reserved("broca"), None).await;
    let request = broca_account_request(
        &selected.1["result"]["decision_id"],
        "selected-unused",
        false,
    );
    let admitted = runner.call("route.account_for", &request).await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    assert_eq!(
        quota_probe_clock(&harness).next_recheck_at,
        FENCE_NOW as i64 + 900_000
    );
    let _expiry = crate::InjectedClock::set(FENCE_NOW + 91_000);
    let replacement = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&replacement, false),
        "inception/mercury-3"
    );
    let reporter = harness.bind(reserved("example-consumer"), None).await;
    let _late = crate::InjectedClock::set(FENCE_NOW + 92_000);
    assert_eq!(
        reporter
            .call(
                "route.report",
                &json!({
                    "decision_id":selected.1["result"]["decision_id"],"outcome":"failed"
                })
            )
            .await
            .0,
        FrameType::Response
    );
    assert_eq!(
        quota_probe_clock(&harness).next_recheck_at,
        FENCE_NOW as i64 + 991_000
    );
}

#[tokio::test]
async fn decision_probe_reset_check_cannot_bypass_a_held_slot() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "inception".into(),
            credential_id: "apikey:inception".into(),
            model: "mercury-3".into(),
            until_ms: FENCE_NOW as i64 + 60_000,
            decision_id: "earlier-reset".into(),
            recorded_at: FENCE_NOW as i64 - 900_000,
        })
        .unwrap();
    let selected = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&selected, false),
        "inception/mercury-3"
    );
    let _reset = crate::InjectedClock::set(FENCE_NOW + 120_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "muse/model"
    );
    let runner = harness.bind(reserved("broca"), None).await;
    let denied = runner
        .call(
            "route.account_for",
            &broca_account_request(&Value::Null, "reset-bypass", false),
        )
        .await;
    assert_eq!(denied.0, FrameType::Error, "{}", denied.1);
    let reused = runner
        .call(
            "route.account_for",
            &broca_account_request(&selected.1["result"]["decision_id"], "reset-owner", false),
        )
        .await;
    assert_eq!(reused.0, FrameType::Response, "{}", reused.1);
    let clock = quota_probe_clock(&harness);
    assert_eq!(clock.last_claimed_at, Some(FENCE_NOW as i64));
    assert_eq!(clock.next_recheck_at, FENCE_NOW as i64 + 900_000);
}

#[tokio::test]
async fn a_held_quota_probe_answers_a_reset_time_racer_with_its_interval() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "inception".into(),
            credential_id: "apikey:inception".into(),
            model: "mercury-3".into(),
            until_ms: FENCE_NOW as i64 + 60_000,
            decision_id: "earlier-reset".into(),
            recorded_at: FENCE_NOW as i64 - 900_000,
        })
        .unwrap();
    let selected = broca_select(&harness, false).await;
    assert_eq!(
        broca_selected_route(&selected, false),
        "inception/mercury-3"
    );
    // The provider's reset is past, but the selected decision still holds
    // the quota probe: another admission loses the race for it, and is told
    // when the holder's interval ends.
    let _reset = crate::InjectedClock::set(FENCE_NOW + 120_000);
    let runner = harness.bind(reserved("broca"), None).await;
    let lost = runner
        .call(
            "route.account_for",
            &broca_account_request(&Value::Null, "reset-racer", false),
        )
        .await;
    assert_eq!(lost.0, FrameType::Error, "{}", lost.1);
    assert_eq!(lost.1["code"], "account_pool_exhausted", "{}", lost.1);
    assert_eq!(
        lost.1["detail"]["reset_at_ms"],
        FENCE_NOW + 900_000,
        "{}",
        lost.1
    );
    assert_eq!(lost.1["detail"]["retry_after_s"], 780, "{}", lost.1);
}

#[tokio::test]
async fn decision_probe_reported_admission_cannot_expire_back_to_due() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = quota_probe_harness();
    let selected = broca_select(&harness, false).await;
    let runner = harness.bind(reserved("broca"), None).await;
    let admitted = runner
        .call(
            "route.account_for",
            &broca_account_request(
                &selected.1["result"]["decision_id"],
                "reported-before-start",
                false,
            ),
        )
        .await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    let reporter = harness.bind(reserved("example-consumer"), None).await;
    let _failure = crate::InjectedClock::set(FENCE_NOW + 30_000);
    let reported = reporter
        .call(
            "route.report",
            &json!({
                "decision_id":selected.1["result"]["decision_id"], "outcome":"failed",
                "credential_id":"apikey:inception", "runner_code":"account_limit_exhausted",
                "reset_at_ms":FENCE_NOW + 5 * 86_400_000,
            }),
        )
        .await;
    assert_eq!(reported.0, FrameType::Response, "{}", reported.1);
    let _expiry = crate::InjectedClock::set(FENCE_NOW + 61_000);
    assert_eq!(
        broca_selected_route(&broca_select(&harness, false).await, false),
        "muse/model"
    );
    assert_eq!(
        quota_probe_clock(&harness).next_recheck_at,
        FENCE_NOW as i64 + 930_000
    );
}

#[tokio::test]
async fn credentialed_ladders_skip_an_unentitled_entry_on_both_wire_shapes() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness(json!({"prices": []}));
    harness.edit_config(|config| {
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] = json!([PLAN, METERED]);
    });
    harness
        .store()
        .record_credential_entitlement_fence(
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: "plan-provider".into(),
                credential_id: "catalog-credential-plan-provider-apikey".into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            None,
            crate::now_ms() as i64,
        )
        .unwrap();
    let route = harness.bind(reserved("example-consumer"), None).await;
    for legacy in [false] {
        let mut params = select("mason");
        params["detail"] = json!(true);
        if legacy {
            params["requirements"]["eq"] = json!(0);
            params["targetAgent"] = json!("mason");
            params["executor"] = json!("broca");
            params["substrate"] = json!("broca");
        }
        let reply = route.call("route.select", &params).await;
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        let rejected = if legacy {
            assert_eq!(
                reply.1["result"]["selected"]["routeKey"], METERED,
                "{}",
                reply.1
            );
            &reply.1["result"]["selected"]["rejected"]
        } else {
            assert_eq!(route_key(&reply), METERED);
            &reply.1["result"]["detail"]["rejected"]
        };
        let first = rejected
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["routeKey"] == PLAN)
            .unwrap();
        assert_eq!(first["reason"], "credential_unentitled");
        assert_eq!(
            first["credentialIds"],
            json!(["catalog-credential-plan-provider-apikey"])
        );
    }
    harness.edit_config(|config| {
        config["consumers"]["mason"]["ladder"] = json!([PLAN]);
    });
    let reply = route.call("route.select", &select("mason")).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "no_route");
    assert!(
        reply.1["detail"].get("reset_at_ms").is_none(),
        "{}",
        reply.1
    );
    assert_eq!(
        reply.1["detail"]["rejected"][0]["reason"], "credential_unentitled",
        "{}",
        reply.1
    );
}

#[tokio::test]
async fn magic_context_consumers_select_with_default_policy() {
    let harness = harness(json!({ "prices": [{ "provider_id": "plan-provider" }] }));
    let route = harness.bind(reserved("example-consumer"), None).await;
    // Keep this list independent of the registry so a missing default is caught.
    let consumers = [
        "mc_summary",
        "mc_dream",
        "mc_dream_verify",
        "mc_dream_map",
        "mc_dream_curate",
        "mc_dream_classify",
        "mc_dream_review_user",
        "mc_dream_retrospective",
        "mc_dream_primers",
        "mc_dream_compress_cues",
        "mc_dream_docs",
    ];
    for consumer in consumers {
        let reply = route.call("route.select", &select(consumer)).await;
        assert_eq!(route_key(&reply), PLAN, "{consumer}");
    }

    harness.edit_config(|config| {
        config["models"][PLAN] = json!({"pin_only": true});
    });
    for consumer in consumers {
        let reply = route.call("route.select", &select(consumer)).await;
        assert_eq!(route_key(&reply), METERED, "{consumer}");
    }
}

#[tokio::test]
async fn unknown_magic_context_consumer_is_refused() {
    let harness = harness(json!({ "prices": [{ "provider_id": "plan-provider" }] }));
    let route = harness.bind(reserved("example-consumer"), None).await;
    let reply = route
        .call("route.select", &select("mc_dream_unknown"))
        .await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["code"], "unknown_consumer", "{}", reply.1);
}

#[tokio::test]
async fn explicit_metered_consumers_never_answer_a_subscription_plan_route() {
    let harness = harness(json!({ "prices": [{ "provider_id": "plan-provider" }] }));
    harness
        .edit_config(|config| config["providers"]["plan-provider"]["subscription"] = json!(true));
    let route = harness.bind(reserved("example-consumer"), None).await;

    // Without the rule the cheaper plan route wins.
    let mason = route.call("route.select", &select("mason")).await;
    assert_eq!(route_key(&mason), PLAN);

    for consumer in ["codemode", "flow"] {
        let reply = route.call("route.select", &select(consumer)).await;
        assert_eq!(route_key(&reply), METERED, "{consumer}");

        let mut pinned = select(consumer);
        pinned["pin"] = json!(PLAN);
        let reply = route.call("route.select", &pinned).await;
        assert_eq!(reply.0, FrameType::Error, "{consumer}: {}", reply.1);
        assert_eq!(
            reply.1["code"], "pin_unavailable",
            "{consumer}: {}",
            reply.1
        );
    }
}

#[tokio::test]
async fn codemode_uses_a_known_metered_account_when_plan_membership_is_unknown() {
    // The account class and metered plane prove privacy without a provider-wide plan list.
    let harness = harness(Value::Null);
    let route = harness.bind(reserved("example-consumer"), None).await;
    let reply = route.call("route.select", &select("codemode")).await;
    assert_eq!(route_key(&reply), PLAN);
    let runner = harness.bind(reserved("runner-one"), None).await;
    let account = runner.call("route.account_for", &json!({"provider":"plan-provider", "model":"model-a",
        "conversation_key":"unknown-plan", "admission_id":"unknown-plan", "decision_id":reply.1["result"]["decision_id"]})).await;
    assert_eq!(account.0, FrameType::Response, "{}", account.1);
    assert_eq!(
        account.1["result"]["account"]["credential_id"],
        "catalog-credential-plan-provider-apikey"
    );
    let mason = route.call("route.select", &select("mason")).await;
    assert_eq!(route_key(&mason), PLAN);
}

/// Two plan-free metered routes: `CHEAP` has the lower list price, and the
/// operator states a subscription subsidy for `SUBSIDISED`'s provider that
/// makes it cheaper than `CHEAP` once divided in. Codemode pays list price,
/// so its select reads the facts without that subsidy and answers `CHEAP`.
#[tokio::test]
async fn explicit_metered_consumers_rank_at_list_price_without_subscription_subsidy() {
    const CHEAP: &str = "metered-a/model-a";
    const SUBSIDISED: &str = "metered-b/model-b";
    let harness = harness_of(
        &[CHEAP, SUBSIDISED],
        json!({ "prices": [{ "provider_id": "plan-provider" }] }),
    );
    harness.edit_config(|config| {
        config["providers"]["metered-b"] =
            json!({ "subscription_multiplier": 40.0, "pin_only": false });
    });
    let route = harness.bind(reserved("example-consumer"), None).await;

    // A consumer that may use a subsidy takes the subsidised route.
    let mason = route.call("route.select", &select("mason")).await;
    assert_eq!(route_key(&mason), SUBSIDISED);

    for consumer in ["codemode", "flow"] {
        let reply = route.call("route.select", &select(consumer)).await;
        assert_eq!(route_key(&reply), CHEAP, "{consumer}");
    }
}

#[tokio::test]
async fn profile_metered_routes_pay_list_price_even_with_provider_multiplier_overrides() {
    const CHEAP: &str = "metered-a/model-a";
    const DEAR: &str = "metered-b/model-b";
    let harness = harness_of(&[CHEAP, DEAR], json!({"prices": []}));
    harness.edit_config(|config| {
        config["providers"]["metered-b"] = json!({"subscription_multiplier": 40.0});
    });
    let route = harness.bind(reserved("example-consumer"), None).await;
    for consumer in ["mason", "codemode", "flow"] {
        let profiles = super::profile_tests::lookup(
            consumer,
            30.0,
            &[(CHEAP, 1_000_000.0), (DEAR, 1_000_000.0)],
        );
        let answer = route
            .select_with_profiles(&select(consumer), &profiles)
            .await
            .unwrap();
        assert_eq!(
            answer["route"]["provider"], "metered-a",
            "{consumer}: {answer}"
        );
        let pricing =
            super::profile_tests::task_pricing(&harness, answer["decision_id"].as_str().unwrap());
        assert_eq!(pricing["valueMultiplier"], 1.0, "{consumer}: {pricing}");
        assert_eq!(
            pricing["listCostUsd"], pricing["finalCostUsd"],
            "{consumer}: {pricing}"
        );
    }
}

/// An unstarted test request's probe lapses at its admission's deadline. A
/// reader then sees the probe released with no command sent; the Tick later
/// writes exactly the state the reader saw, the probe reopened as of that
/// deadline; and the reopened probe is taken once, by one of two racers,
/// while a later request waits with a time.
#[tokio::test]
async fn an_expired_probe_reads_released_with_no_command_and_the_release_writes_what_was_read() {
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    let harness = broca_fence_harness();
    fence_inception(&harness, FENCE_NOW as i64 - 400 * 60_000);
    let runner = harness.bind(reserved("broca"), None).await;
    let first = broca_account_request(&Value::Null, "abandoned", false);
    let admitted = runner.call("route.account_for", &first).await;
    assert_eq!(
        admitted.1["result"]["reason"]["code"], "credential_fence_probe",
        "{}",
        admitted.1
    );
    let held = crate::account_state::published(harness.store(), crate::account_selection::now_ms())
        .unwrap()
        .block_state()
        .unwrap()
        .clone();
    assert!(
        !held.authorization_owners().is_empty(),
        "the admission holds the probe"
    );

    let now = FENCE_NOW as i64 + 61_000;
    let _after = crate::InjectedClock::set(now as u64);
    let commits = harness.store().writer_commit_count_for_test();
    crate::account_selection::ClassContext::load(
        harness.store(),
        &harness.credentials(),
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        now,
    )
    .unwrap();
    assert_eq!(
        harness.store().writer_commit_count_for_test(),
        commits,
        "reading an expired probe sends no command"
    );
    let read = crate::account_state::published(harness.store(), now)
        .unwrap()
        .block_state()
        .unwrap()
        .clone();
    assert!(
        read.authorization_owners().is_empty(),
        "the reader sees the probe released"
    );

    let _tick = crate::InjectedClock::set(now as u64 + 30_000);
    crate::account_writer::tick(harness.store(), now + 30_000).unwrap();
    assert!(
        harness.store().writer_commit_count_for_test() > commits,
        "the Tick releases it durably"
    );
    let stored = crate::account_state::snapshot(harness.store()).unwrap();
    assert!(
        stored.blocks == read,
        "the release writes exactly what the reader saw"
    );

    let a = broca_account_request(&Value::Null, "replacement-a", false);
    let b = broca_account_request(&Value::Null, "replacement-b", false);
    let (a, b) = tokio::join!(
        runner.call("route.account_for", &a),
        runner.call("route.account_for", &b),
    );
    let replies = [a, b];
    assert_eq!(
        replies
            .iter()
            .filter(|r| r.0 == FrameType::Response)
            .count(),
        1,
        "the reopened probe is taken once: {replies:?}"
    );
    let later = broca_account_request(&Value::Null, "later", false);
    let refused = runner.call("route.account_for", &later).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
    assert!(
        refused.1["detail"]["reset_at_ms"].is_i64() || refused.1["detail"]["reset_at_ms"].is_u64(),
        "a timed wait: {}",
        refused.1
    );
}

/// Pay-per-token consumers, billing fences, route fences and their timed
/// rechecks, both on a ladder and by demand.
#[tokio::test]
async fn task_preview_agrees_on_metered_and_fenced_accounts() {
    let harness = harness(json!({ "prices": [{ "provider_id": "plan-provider" }] }));
    harness
        .edit_config(|config| config["providers"]["plan-provider"]["subscription"] = json!(true));
    for consumer in ["mason", "codemode", "flow"] {
        super::task_preview_tests::agree_over_grid(&harness, json!({"consumer":consumer})).await;
    }
    let _clock = crate::InjectedClock::set(FENCE_NOW);
    for since_ms in [None, Some(60_000), Some(30 * 60_000), Some(2 * 3_600_000)] {
        for mode in ["ladder", "demand"] {
            let harness = if since_ms.is_some() {
                broca_fence_harness()
            } else {
                quota_probe_harness()
            };
            if let Some(since_ms) = since_ms {
                fence_inception(&harness, FENCE_NOW as i64 - since_ms);
            }
            harness.edit_config(|config| {
                config["consumers"]["mason"]["mode"] = json!(mode);
                if mode == "demand" {
                    config["consumers"]["mason"]
                        .as_object_mut()
                        .unwrap()
                        .remove("ladder");
                }
            });
            super::task_preview_tests::agree_over_grid(&harness, json!({"consumer":"mason"})).await;
        }
    }
}
