use super::*;
use crate::account_selection::rfc3339;
use crate::routing_v1::{
    conformance_tests::{reserved, Harness, Route},
    describe,
};
use cortexkit_claustrum_client::{ChargeBasis, ListedCredential, ScopedCredentialListing};
use std::sync::Arc;
use subc_protocol::FrameType;

#[path = "restricted_admissions_tests.rs"]
mod admissions;
#[path = "restricted_concurrency_tests.rs"]
mod concurrency;

const NOW: u64 = 1_800_000_000_000;
const RESET: u64 = NOW + 600_000;
const COVERED: &str = "fixture-plan-key";
const METERED: &str = "fixture-metered-key";
const UNKNOWN: &str = "fixture-unknown-key";

fn credential(method: &str, id: &str) -> String {
    format!("{method}:anthropic:{id}")
}

async fn refused(caller: &Route, request: &Value, code: &str) -> Value {
    let (kind, body) = caller.call("route.select", request).await;
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    assert!(body.get("result").is_none(), "{body}");
    body["detail"].clone()
}

async fn selected(caller: &Route, request: &Value) -> Value {
    let (kind, body) = caller.call("route.select", request).await;
    assert_eq!(kind, FrameType::Response, "{body}");
    body["result"].clone()
}

pub(in crate::routing_v1) async fn select_typed_with_fallback(
    harness: &Harness,
    route: &Route,
    params: &Value,
) -> Result<Value, Refusal> {
    let caller = route.caller_for_test();
    let credentials = harness.credentials();
    let deps = Deps {
        store: harness.store(),
        quota_cache: harness.quota_cache_for_test(),
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
        broca_credentials: &credentials,
    };
    let shared = RequestInputs::read(&deps, None)?;
    let (layers, status) = super::super::super::scoped_settings(
        None,
        &caller,
        &deps,
        &shared.operator_config,
        Some(&shared.project_views),
    )
    .await?;
    let mut inputs = prepare_selection(
        params, &caller, &deps, &shared, &layers, None, None, None, false,
    )
    .await?;
    // The parser requires a wire pin or slot with fallback. Exercise the
    // selector's invariant directly after the settings pin has been resolved.
    inputs.request.pin_fallback = Some(PinFallback::Route);
    let request = inputs.request.clone();
    select_with_tier_fallback(
        params,
        &caller,
        &deps,
        &live_profile_lookup,
        &request,
        &layers,
        status,
        false,
        &shared,
        &mut inputs,
        Run::live(Default::default()),
    )
    .await
    .map(Answer::wire)
}

fn listing(harness: &Harness, provider: &str, method: &str, state: &str, basis: ChargeBasis) {
    let listing = ScopedCredentialListing {
        view: format!("fixture-cost-{provider}-{state}-{basis:?}"),
        credentials: [
            (COVERED, basis),
            (METERED, ChargeBasis::MeteredApi),
            (UNKNOWN, ChargeBasis::Unknown),
        ]
        .into_iter()
        .map(|(id, charge_basis)| ListedCredential {
            id: credential(method, id),
            account_id: Some(credential(method, id)),
            state: if id == COVERED { state } else { "active" }.into(),
            categories: vec![if method == "gateway" {
                "llm-gateway"
            } else {
                "llm-provider"
            }
            .into()],
            credential_type: "apikey".into(),
            auth_method: Some(method.into()),
            provider_ids: vec![provider.into()],
            serves: vec!["anthropic".into()],
            charge_basis,
            ..Default::default()
        })
        .collect(),
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    harness
        .credentials()
        .lock()
        .unwrap()
        .apply_listing(&listing, NOW);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
}

pub(in crate::routing_v1) fn key_readings(
    harness: &Harness,
    provider: &str,
    entries: &[(&str, u64, u64, Option<u64>)],
) {
    readings_by_provider(
        harness,
        entries
            .iter()
            .map(|&(id, fetched, used, reset)| (provider, id, fetched, used, reset)),
    );
}

pub(in crate::routing_v1) fn readings_by_provider<'a>(
    harness: &Harness,
    entries: impl IntoIterator<Item = (&'a str, &'a str, u64, u64, Option<u64>)>,
) {
    readings_with_primary_reset(harness, entries, NOW + 60_000);
}

fn readings_with_primary_reset<'a>(
    harness: &Harness,
    entries: impl IntoIterator<Item = (&'a str, &'a str, u64, u64, Option<u64>)>,
    primary_reset: u64,
) {
    let entries: Vec<_> = entries
        .into_iter()
        .map(|(provider, id, fetched, used, reset)| {
            let mut week = json!({"windowMinutes":10080,"usedPercent":used});
            if let Some(reset) = reset {
                week["resetsAt"] = json!(rfc3339(reset as i64));
            }
            json!({"provider":"fixture-quota", "apiProvider":provider,
            "account":id, "credentialRef":id, "source":"vault", "fetchedAt":rfc3339(fetched as i64),
            "usage":{"primary":{"windowMinutes":300,"usedPercent":7,
                "resetsAt":rfc3339(primary_reset as i64)},"secondary":week}})
        })
        .collect();
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: entries
            .iter()
            .cloned()
            .map(|entry| serde_json::from_value(entry).unwrap())
            .collect(),
        refreshed_at_ms: NOW,
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "fixture-quota",
        &serde_json::to_vec(&json!({"result":entries,"completeProviders":["fixture-quota"]}))
            .unwrap(),
        NOW as i64,
    )
    .unwrap();
}

fn key_fixture(method: &str) -> (Arc<Harness>, Value) {
    let harness = crate::routing_v1::gateway_tests::fixture();
    let (provider, runner_harness) = if method == "gateway" {
        ("anthropic-gw-acme", "claude-code")
    } else {
        ("anthropic-platform", "direct-api")
    };
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let module = credentials
            .runner_declarations
            .keys()
            .find(|module| *module != "broca")
            .unwrap()
            .clone();
        credentials
            .runner_routed_accounts
            .insert(module.clone(), vec!["apikey".into()]);
        crate::routing_v1::conformance_tests::declare_fixture_decision_accounts(
            &mut credentials,
            &module,
        );
    }
    harness.edit_config(|config| {
        config["providers"][provider]["pin_only"] = json!(false);
        config["providers"][provider]["accounts"]["metered_fallback"] = json!(true);
    });
    listing(
        &harness,
        provider,
        method,
        "active",
        ChargeBasis::SubscriptionIncluded,
    );
    (
        harness,
        json!({"consumer":"mason","requirements":{"iq":0},"harness":runner_harness,
        "eligible_routes":[{"provider":provider,"model":"claude"}]}),
    )
}

#[tokio::test]
async fn mixed_plan_keys_require_current_allowance_and_record_the_rule() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for method in ["apikey", "gateway"] {
            let (harness, ordinary) = key_fixture(method);
            let provider = ordinary["eligible_routes"][0]["provider"].as_str().unwrap();
            let covered = credential(method, COVERED);
            let metered = credential(method, METERED);
            let caller = harness.bind(reserved("example-consumer"), None).await;
            let mut request = ordinary.clone();
            request["cost"] = json!("nothing_extra");

            key_readings(&harness, provider, &[(&covered, NOW, 20, Some(RESET))]);
            let answer = selected(&caller, &request).await;
            assert_eq!(answer["cost"], "nothing_extra", "{answer}");
            assert_eq!(answer["route"]["provider"], provider);
            assert!(answer.get("paid_credits").is_none());
            let id = answer["decision_id"].as_str().unwrap();
            let bound = harness.store().bound_decision(id).unwrap().unwrap();
            assert_eq!(
                bound.facts.cost_restriction,
                Some(CostRestriction::NothingExtra)
            );
            assert!(!bound.facts.login_not_required);
            let ledger = harness.store().unbound_decision(id).unwrap().unwrap();
            assert_eq!(
                ledger.facts.cost_restriction,
                Some(CostRestriction::NothingExtra)
            );
            assert!(answer.get("cost_restriction").is_none());

            let mut pin = request.clone();
            pin.as_object_mut().unwrap().remove("eligible_routes");
            pin["pin"] = json!(format!("{provider}/claude:high"));
            let pinned = selected(&caller, &pin).await;
            assert_eq!(pinned["route"]["variant"], "high", "{pinned}");
            assert_eq!(pinned["cost"], "nothing_extra", "{pinned}");

            key_readings(
                &harness,
                provider,
                &[(&covered, NOW - 3_600_000, 20, Some(RESET))],
            );
            let (detail, control) = tokio::join!(
                refused(&caller, &request, "no_route"),
                selected(&caller, &ordinary),
            );
            assert_eq!(detail["reason"], "accounts_blocked");
            assert_eq!(detail["reset_at_ms"], NOW + 60_000, "{detail}");
            assert!(control.get("cost").is_none());

            key_readings(
                &harness,
                provider,
                &[
                    (&covered, NOW, 100, Some(RESET)),
                    (&metered, NOW, 100, Some(RESET - 30_000)),
                ],
            );
            let detail = refused(&caller, &request, "no_route").await;
            assert_eq!(detail["reason"], "quota_or_cooldown");
            assert_eq!(detail["reset_at_ms"], RESET);

            listing(
                &harness,
                provider,
                method,
                "needs_reauth",
                ChargeBasis::SubscriptionIncluded,
            );
            refused(&caller, &request, "auth_required").await;
            listing(
                &harness,
                provider,
                method,
                "active",
                ChargeBasis::MeteredApi,
            );
            let detail = refused(&caller, &request, "no_route").await;
            assert_eq!(detail["reason"], "none_without_extra_cost");
            assert!(detail.get("reset_at_ms").is_none(), "{detail}");
        }
    })
    .await;
}

#[tokio::test]
async fn covered_select_keeps_the_quoted_price_and_cost_cap() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut request) = key_fixture("apikey");
    let catalog = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":42,"resolved_at_ms":NOW,
            "models":{"anthropic/claude":{"existence":"present","model.type":"chat",
                "rate.input":{"state":"priced","currency":"USD","units":4,"exponent":0}}}
        }))
        .unwrap(),
    )
    .unwrap();
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut fact = crate::routing_v1::account_classes_tests::account_fact("anthropic");
        fact.model_id = "claude".into();
        fact.billing_plane.as_mut().unwrap().rates.insert(
            "rate.input".into(),
            striatum_core::billing::BillingRate::Priced { rate: 4.0 },
        );
        let planes = crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact])
            .with_wire_apis(&credentials.wire_apis);
        credentials.publish_billing_catalog(planes);
        credentials.catalog_snapshot = Some(catalog);
    }
    key_readings(
        &harness,
        "anthropic-platform",
        &[(&credential("apikey", COVERED), NOW, 20, Some(RESET))],
    );
    let caller = harness.bind(reserved("example-consumer"), None).await;
    request["requirements"]["input_tokens"] = json!(1_000);
    request["requirements"]["max_cost_usd"] = json!(1);
    let ordinary = selected(&caller, &request).await;
    assert!(
        ordinary["price"]["rates_per_mtok"]["input"]
            .as_f64()
            .is_some_and(|price| price > 0.0),
        "{ordinary}"
    );
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        request["cost"] = json!("nothing_extra");
        let covered = selected(&caller, &request).await;
        assert_eq!(covered["price"], ordinary["price"], "{covered}");
        request["requirements"]["max_cost_usd"] = json!(0.00001);
        assert_eq!(
            refused(&caller, &request, "no_route").await["reason"],
            "all_inadequate"
        );
    })
    .await;
}

#[tokio::test]
async fn select_cost_is_closed_except_on_enabled_language_model_requests() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, ordinary) = key_fixture("apikey");
    let caller = harness.bind(reserved("example-consumer"), None).await;
    describe::without_capability(COST_NOTHING_EXTRA, async {
        for cost in [Value::Null, json!("nothing_extra")] {
            let mut request = ordinary.clone();
            request["cost"] = cost;
            assert_eq!(
                refused(&caller, &request, "invalid_request").await["field"],
                "cost"
            );
        }
    })
    .await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let mut request = ordinary.clone();
        for cost in [json!("extra"), json!(false), json!([])] {
            request["cost"] = cost;
            assert_eq!(refused(&caller, &request, "invalid_request").await["field"], "cost");
        }
        request["cost"] = Value::Null;
        assert!(selected(&caller, &request).await.get("cost").is_none());

        crate::routing_v1::consumers::replace_catalog(&json!([{
            "module_id":"example-consumer","nonce_verified":true,"role_declarations":{
                "routing/v1":{"consumers":[
                    {"name":"example-consumer.search","kind":"search","selectors":["example-consumer"]},
                    {"name":"example-consumer.media","kind":"image","selectors":["example-consumer"]}
                ]}
            }
        }]));
        for (consumer, kind) in [("example-consumer.search", "search"), ("example-consumer.media", "image")] {
            for value in [Value::Null, json!("nothing_extra")] {
                for explicit in [false, true] {
                    let mut request = json!({"consumer":consumer,"cost":value,"requirements":{"iq":0}});
                    if explicit {
                        request["kind"] = json!(kind);
                    }
                    assert_eq!(refused(&caller, &request, "invalid_request").await["field"], "cost");
                }
            }
        }
    }).await;
}

#[tokio::test]
async fn restricted_select_skips_a_keyless_placement_without_bypassing_runner_restrictions() {
    const KEYLESS: &str = "fixture-keyless-runner";
    const PROVIDER: &str = "anthropic-platform";
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut request) = key_fixture("apikey");
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":KEYLESS}, {"module":"broca"}]);
    });
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials
            .runner_routed_accounts
            .insert("broca".into(), vec!["apikey".into()]);
        for module in [KEYLESS, "broca"] {
            crate::routing_v1::conformance_tests::declare_fixture_decision_accounts(
                &mut credentials,
                module,
            );
        }
    }
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .insert(
            KEYLESS.into(),
            crate::routing_v1::runners::parse_declaration(
                &json!({"runner":{"follows_account_choice":false}}),
            )
            .unwrap()
            .unwrap(),
        );
    harness.publish_runner_serves(
        KEYLESS,
        &json!({"generation":"keyless-cost-fixture", "entries":[
            {"provider":PROVIDER,"models":["claude"],"login":"none"}
        ]}),
    );
    key_readings(
        &harness,
        PROVIDER,
        &[(&credential("apikey", COVERED), NOW, 20, Some(RESET))],
    );
    request.as_object_mut().unwrap().remove("harness");
    let caller = harness.bind(reserved("example-consumer"), None).await;
    assert_eq!(
        selected(&caller, &request).await["runner"]["module"],
        KEYLESS
    );
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        request["cost"] = json!("nothing_extra");
        let answer = selected(&caller, &request).await;
        assert_eq!(answer["runner"]["module"], "broca", "{answer}");
        request["runners"] = json!([KEYLESS]);
        let detail = refused(&caller, &request, "no_route").await;
        assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
        request["pin"] = json!("anthropic-platform/claude");
        request["pin_fallback"] = json!("route");
        assert_eq!(
            refused(&caller, &request, "pin_unavailable").await["reason"],
            "costs_extra"
        );
    })
    .await;
}
