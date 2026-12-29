use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::json;
use striatum_core::{FactSource, RouteStateStore};

use super::*;
use crate::routing_v1::{
    account_classes_tests::{account_fact, oauth_reading, setup, NOW, OWNER, RUNNER},
    conformance_tests::{publish_fixture_models, publish_runner_serves, reserved, Harness, Route},
    provider_refusal, Deps,
};

const PROVIDER: &str = "synthetic";

async fn rows(
    harness: &Harness,
    caller: &Route,
    consumer: &str,
    pairs: &[(&str, &str)],
) -> Vec<Row> {
    crate::account_state::initialize(harness.store()).unwrap();
    let quota = Default::default();
    let credentials = harness.credentials();
    let deps = Deps {
        store: harness.store(),
        quota_cache: &quota,
        broca_credentials: &credentials,
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
    };
    let caller = caller.caller_for_test();
    let layers = Default::default();
    let mut inventory = SourceInventory::prepare(consumer, &caller, &deps, &layers)
        .await
        .unwrap();
    pairs
        .iter()
        .map(|&(provider, model)| {
            let id = CapacityId::from_parts(provider, model);
            let candidate = inventory
                .candidates()
                .iter()
                .find(|candidate| candidate.id.as_view() == id)
                .unwrap_or_else(|| panic!("missing {provider}/{model}"))
                .clone();
            let base = inventory
                .trial(RouteId::with_capacity(id, None), None)
                .unwrap();
            project(&mut inventory, &candidate, base).unwrap()
        })
        .collect()
}

fn usable(row: &Row) -> (RouteBilling, &[String], Option<&str>, Vec<&'static str>) {
    let Disposition::Usable {
        billing,
        variants,
        default_variant,
        service_tiers,
    } = &row.disposition
    else {
        panic!("expected a usable row, got {row:?}");
    };
    (
        *billing,
        variants,
        default_variant.as_deref(),
        service_tiers.iter().map(ServiceTier::as_str).collect(),
    )
}

fn blocked(row: &Row) -> (Option<RouteBilling>, &Cause) {
    let Disposition::Blocked { billing, cause } = &row.disposition else {
        panic!("expected a blocked row, got {row:?}");
    };
    (*billing, cause)
}

#[test]
fn tier_intersection_excludes_holds_and_fallbacks_but_effort_billing_does_not_change_base() {
    let id = CapacityId::from_parts(PROVIDER, "neon");
    let choice = |effort, billing, tier, account_held| UsablePin {
        route: RouteId::from_parts(PROVIDER.to_owned(), "neon".to_owned(), effort),
        billing,
        tier,
        account_held,
    };
    let base = choice(
        Some("low".to_owned()),
        RouteBilling::Subscription,
        None,
        true,
    );
    let mut tested = Vec::new();
    let details = usable_details(
        id,
        base,
        vec!["high".into(), "low".into(), "refused".into()],
        |pin, tier| {
            let effort = pin.variant();
            tested.push((effort.map(str::to_owned), tier));
            match (tier, effort) {
                (None, Some("high" | "low"))
                | (Some(ServiceTier::Standard | ServiceTier::Priority), _)
                | (Some(ServiceTier::Fast), None | Some("low")) => Ok(Ok(choice(
                    effort.map(str::to_owned),
                    RouteBilling::PayPerToken,
                    tier,
                    false,
                ))),
                (Some(ServiceTier::Fast), Some("high")) => Ok(Ok(choice(
                    Some("high".into()),
                    RouteBilling::PayPerToken,
                    tier,
                    true,
                ))),
                (Some(ServiceTier::Ultrafast), None) => Ok(Ok(choice(
                    None,
                    RouteBilling::PayPerToken,
                    Some(ServiceTier::Fast),
                    false,
                ))),
                _ => Ok(Err(BlockedPin {
                    refusal: provider_refusal("no_route", "The requested pin is unavailable."),
                    billing: None,
                })),
            }
        },
    )
    .unwrap();
    let row = Row {
        id: id.to_owned_id(),
        display_name: None,
        disposition: details,
    };
    assert_eq!(
        usable(&row),
        (
            RouteBilling::Subscription,
            &["high".to_owned(), "low".to_owned()][..],
            Some("low"),
            vec!["priority", "standard"]
        )
    );
    assert!(tested.contains(&(Some("high".into()), Some(ServiceTier::Fast))));
    assert!(tested.contains(&(None, Some(ServiceTier::Ultrafast))));
    assert!(!tested
        .iter()
        .any(|(effort, tier)| effort.as_deref() == Some("refused") && tier.is_some()));
}

#[tokio::test]
async fn literal_model_shadows_a_published_default_without_losing_its_own_row() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    oauth_reading(10.0);
    let mut high = account_fact(PROVIDER);
    high.model_id = "model:high".into();
    harness
        .store()
        .upsert_fact(&high, FactSource::Override)
        .unwrap();
    let mut base = account_fact(PROVIDER);
    let mut low = base.clone();
    low.variant = Some("low".into());
    base.prompt_defaults
        .get_or_insert_with(Default::default)
        .variant = Some("high".into());
    for row in [&base, &low] {
        harness
            .store()
            .upsert_fact(row, FactSource::Override)
            .unwrap();
    }
    credentials.catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(&json!({"catalog_version":1,"resolved_at_ms":NOW,"models":{
                "synthetic/model":{"existence":"present","model.name":"Example Model"},
                "synthetic/model:high":{"existence":"present"}
            }}))
            .unwrap(),
        )
        .unwrap(),
    );
    harness.set_credentials(credentials);
    crate::routing_v1::efforts::seed_for_test(
        harness.store_path(),
        "synthetic/model",
        crate::routing_v1::efforts::test_graded("high", &["low", "high", "low"]),
    );
    let caller = harness.bind(reserved(OWNER), None).await;
    let page = rows(
        &harness,
        &caller,
        "mason",
        &[(PROVIDER, "model"), (PROVIDER, "model:high")],
    )
    .await;
    assert_eq!(page[0].display_name.as_deref(), Some("Example Model"));
    assert_eq!(
        usable(&page[0]),
        (
            RouteBilling::Subscription,
            &["low".to_owned()][..],
            None,
            vec!["standard"]
        )
    );
    assert_eq!(
        page[1].id.as_view(),
        CapacityId::from_parts(PROVIDER, "model:high")
    );
    assert_eq!(page[1].display_name, None);
    assert_eq!(
        usable(&page[1]),
        (RouteBilling::Subscription, &[][..], None, vec!["standard"])
    );
}

#[tokio::test]
async fn billing_follows_the_effective_choice_and_only_unambiguous_prepricing_classes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    oauth_reading(10.0);
    let caller = harness.bind(reserved(OWNER), None).await;
    let pair = [(PROVIDER, "model")];
    assert_eq!(
        usable(&rows(&harness, &caller, "mason", &pair).await[0]).0,
        RouteBilling::Subscription
    );
    assert_eq!(
        usable(&rows(&harness, &caller, "codemode", &pair).await[0]).0,
        RouteBilling::PayPerToken
    );

    harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["metered_fallback"] = json!(true);
        config["models"]["synthetic/model"]["not_for"] = json!(["mason"]);
    });
    let mixed = rows(&harness, &caller, "mason", &pair).await;
    let (billing, cause) = blocked(&mixed[0]);
    assert_eq!(billing, None);
    assert_eq!(cause.code.as_str(), "pin_unavailable");
    assert_eq!(cause.detail["reason"], "excluded");

    let listing = |method: Option<&str>| ScopedCredentialListing {
        view: format!("billing-{}", method.unwrap_or("empty")),
        credentials: credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.auth_method.as_deref() == method)
            .cloned()
            .collect(),
        ..Default::default()
    };
    let [plan, metered, empty] = [
        listing(Some("oauth")),
        listing(Some("apikey")),
        listing(None),
    ];
    for (listing, expected) in [
        (empty, None),
        (plan, Some(RouteBilling::Subscription)),
        (metered, Some(RouteBilling::PayPerToken)),
    ] {
        assert!(credentials.apply_listing(&listing, NOW));
        harness.set_credentials(credentials.clone());
        let projected = rows(&harness, &caller, "mason", &pair).await;
        assert_eq!(blocked(&projected[0]).0, expected);
    }
}

#[tokio::test]
async fn priced_class_survives_the_final_account_refusal_on_a_mixed_route() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    oauth_reading(10.0);
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["metered_fallback"] = json!(true);
    });
    for credential_id in ["oauth:test", "apikey:test"] {
        harness
            .store()
            .record_account_route_fence(&striatum_store::AccountRouteFence {
                provider: PROVIDER.into(),
                credential_id: credential_id.into(),
                model: "model".into(),
                until_ms: NOW as i64 + 600_000,
                decision_id: format!("route-limit-{credential_id}"),
                recorded_at: NOW as i64,
            })
            .unwrap();
    }
    let caller = harness.bind(reserved(OWNER), None).await;
    let page = rows(&harness, &caller, "mason", &[(PROVIDER, "model")]).await;
    let (billing, cause) = blocked(&page[0]);
    assert_eq!(billing, Some(RouteBilling::Subscription), "{page:?}");
    let (frame, refusal) = caller
        .call(
            "route.select",
            &json!({"consumer":"mason","pin":"synthetic/model","requirements":{"iq":0}}),
        )
        .await;
    assert_eq!(frame, subc_protocol::FrameType::Error, "{refusal}");
    assert_eq!(cause.code.as_str(), refusal["code"]);
    assert_eq!(json!(cause.detail), refusal["detail"]);
}

#[tokio::test]
async fn exhausted_and_unreachable_plan_rows_keep_subscription_and_exact_causes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    oauth_reading(100.0);
    let caller = harness.bind(reserved(OWNER), None).await;
    let plan = ScopedCredentialListing {
        view: "plan-only".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.auth_method.as_deref() == Some("oauth"))
            .cloned()
            .collect(),
        ..Default::default()
    };
    assert!(credentials.apply_listing(&plan, NOW));
    let from_plan = |model: &str| {
        let mut fact = account_fact(PROVIDER);
        fact.model_id = model.to_owned();
        fact.auth_methods = Some(vec!["oauth".into()]);
        let plane = fact.billing_plane.as_mut().unwrap();
        plane.auth_method = "oauth".into();
        plane.kind = "subscription".into();
        fact
    };
    let model = from_plan("model");
    let mut retired = from_plan("retired");
    retired.decommissioned = true;
    let absent = from_plan("absent");
    for fact in [&model, &retired, &absent] {
        harness
            .store()
            .upsert_fact(fact, FactSource::Override)
            .unwrap();
    }
    publish_fixture_models(
        &mut credentials,
        RUNNER,
        &[model.clone(), retired.clone()],
        true,
    );
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[model, retired, absent]),
    );
    harness.set_credentials(credentials);
    let pairs = [
        (PROVIDER, "model"),
        (PROVIDER, "retired"),
        (PROVIDER, "absent"),
    ];
    for (row, (_, model)) in rows(&harness, &caller, "mason", &pairs)
        .await
        .iter()
        .zip(pairs)
    {
        let (billing, cause) = blocked(row);
        assert_eq!(billing, Some(RouteBilling::Subscription), "{row:?}");
        let pin = format!("{PROVIDER}/{model}");
        let (frame, refusal) = caller
            .call(
                "route.select",
                &json!({"consumer":"mason","pin":pin,"requirements":{"iq":0}}),
            )
            .await;
        assert_eq!(frame, subc_protocol::FrameType::Error, "{refusal}");
        assert_eq!(cause.code.as_str(), refusal["code"]);
        assert_eq!(json!(cause.detail), refusal["detail"]);
        if model == "model" {
            assert!(!cause.detail["causes"].as_array().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn keyless_routes_deliver_only_standard_and_remain_free_when_blocked() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(PROVIDER, false);
    assert!(credentials.apply_listing(
        &ScopedCredentialListing {
            view: "keyless-only".into(),
            ..Default::default()
        },
        NOW
    ));
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({
            "generation":"keyless", "entries":[{"provider":PROVIDER,"models":["model"],"login":"none"}]
        }),
    );
    harness.set_credentials(credentials);
    let caller = harness.bind(reserved(OWNER), None).await;
    let pair = [(PROVIDER, "model")];
    let page = rows(&harness, &caller, "mason", &pair).await;
    assert_eq!(
        usable(&page[0]),
        (RouteBilling::Free, &[][..], None, vec!["standard"])
    );
    harness.edit_config(|config| config["models"]["synthetic/model"]["not_for"] = json!(["mason"]));
    let page = rows(&harness, &caller, "mason", &pair).await;
    assert_eq!(blocked(&page[0]).0, Some(RouteBilling::Free));
}

#[tokio::test]
async fn gateway_row_uses_metered_billing_and_its_catalog_targets_name() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = crate::routing_v1::gateway_tests::fixture();
    harness.credentials().lock().unwrap().catalog_snapshot = Some(crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":41,"resolved_at_ms":NOW,"models":{
            "anthropic/claude":{"existence":"present","model.type":"chat","model.name":"Example Gateway Model","capability.tool_call":true}
        }})).unwrap(),
    ).unwrap());
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let page = rows(
        &harness,
        &caller,
        "mason",
        &[("anthropic-gw-acme", "claude")],
    )
    .await;
    assert_eq!(usable(&page[0]).0, RouteBilling::PayPerToken);
    assert_eq!(
        page[0].display_name.as_deref(),
        Some("Example Gateway Model")
    );
}

#[tokio::test]
async fn exact_tiers_can_use_bought_credit_when_included_quota_is_exhausted() {
    use crate::account_quota::{apply_provider_reply, apply_roster_listing};
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) =
        crate::routing_v1::service_tier_tests::setup(&["pro_200"], false, false);
    let mut listing = ScopedCredentialListing {
        view: "bought-credit".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    };
    listing.credentials[0].refresh_adapter = Some("codex".into());
    assert!(credentials.apply_listing(&listing, NOW));
    harness.set_credentials(credentials);
    {
        let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        apply_roster_listing(&mut state, &listing, NOW as i64);
        let timestamp = |ms| crate::account_selection::rfc3339(ms as i64);
        apply_provider_reply(&mut state, "codex", &serde_json::to_vec(&json!({"result":[{
            "provider":"codex","apiProvider":"openai","account":"account-0",
            "credentialRef":"oauth:0","source":"vault","fetchedAt":timestamp(NOW),
            "usage":{
                "primary":{"usedPercent":5.0,"windowMinutes":300,"resetsAt":timestamp(NOW + 3_600_000)},
                "secondary":{"usedPercent":100.0,"windowMinutes":10080,"resetsAt":timestamp(NOW + 86_400_000)}
            },
            "spend":[{"id":"credits","label":"Credits","funding":"purchased","basis":"reported","spendable":true,"remaining":{"minor":5000,"exponent":2,"unit":"USD"}}]
        }],"completeProviders":["codex"]})).unwrap(), NOW as i64).unwrap();
    }
    let caller = harness.bind(reserved("tier-owner"), None).await;
    let pair = [("openai", "gpt-6.1-sol")];
    harness.edit_config(|config| config["purchased_credit_for"] = json!({"openai":[]}));
    let page = rows(&harness, &caller, "mason", &pair).await;
    assert_eq!(blocked(&page[0]).0, Some(RouteBilling::Subscription));
    harness.edit_config(|config| config["purchased_credit_for"] = json!({"openai":["mason"]}));
    let page = rows(&harness, &caller, "mason", &pair).await;
    assert_eq!(usable(&page[0]).3, ["fast", "standard"]);
}
