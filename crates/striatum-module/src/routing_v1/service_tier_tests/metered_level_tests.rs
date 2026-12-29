//! Pay-per-token accounts use a service level when the catalog publishes the
//! level's per-token rates for the login and the runner may send the level for
//! the account's own provider. They need no subscription plan; a key the
//! settings mark as plan-covered still does.

use super::*;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};

const WIRE: &str = "openai.responses";
/// A provider with no catalog rows of its own, whose keys borrow the catalog
/// provider's rows and so its published levels.
const ALIAS: &str = "example-reseller";
/// Published per-million-token input and output rates for each exact level.
/// Standard is $2 input and $10 output.
const LEVELS: [(&str, u64, u64); 3] = [("priority", 5, 30), ("flex", 1, 5), ("spot", 1, 3)];

fn key(id: &str, provider: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        account_id: Some(format!("account-{id}")),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![provider.into()],
        serves: vec!["openai".into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    }
}

/// The runner may send Priority, Flex and Spot for exactly these account
/// providers on the shared request format.
fn permit(providers: &[&str]) -> Value {
    Value::Object(
        providers
            .iter()
            .map(|provider| {
                (
                    (*provider).to_owned(),
                    json!({WIRE:{"levels":["priority", "flex", "spot"], "served":"reported"}}),
                )
            })
            .collect(),
    )
}

struct Fixture<'a> {
    rows: Vec<ListedCredential>,
    permitted: &'a [&'a str],
    /// Mark the catalog provider's routes as plan-covered in the settings.
    plan_marked: bool,
    /// A published level rate to leave out of the catalog.
    omit: Option<&'a str>,
}

fn fixture(spec: Fixture<'_>) -> Arc<Harness> {
    let (harness, mut credentials) = setup_for_method(&["unused"], true, true, "apikey", WIRE);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "metered-levels".into(),
            credentials: spec.rows,
            ..Default::default()
        },
        NOW,
    );
    let mut fact = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| fact.provider_id == "openai" && fact.model_id == MODEL)
        .unwrap();
    if let Some(plane) = &mut fact.billing_plane {
        plane.kind = "upstream".into();
    }
    let facts = [fact];

    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    let model = &mut catalog["models"][format!("openai/{MODEL}")];
    for (level, input, output) in LEVELS {
        for (dimension, dollars) in [("input", input), ("output", output)] {
            let mut rate = model[format!("rate.{dimension}.mode.fast")].clone();
            rate["units"] = json!(dollars * 1_000_000_000);
            model[format!("rate.{dimension}.mode.{level}")] = rate;
        }
    }
    if let Some(omit) = spec.omit {
        model.as_object_mut().unwrap().remove(omit).unwrap();
    }
    let bytes = serde_json::to_vec(&catalog).unwrap();
    let snapshot = decode_catalog_get(&bytes).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    harness.install_facts(&facts);
    credentials.catalog_snapshot = Some(snapshot);
    // The API-key plane states Standard only, as an upstream plane that strips
    // mode rates does; the levels come from the ordinary catalog.
    let plane = serde_json::to_vec(&json!({
        "plane":{"provider_id":"openai", "auth_method":"apikey", "kind":"upstream"},
        "models":{(format!("openai/{MODEL}")):{
            "rate.input":{"state":"priced","currency":"USD","units":2,"exponent":0},
            "rate.output":{"state":"priced","currency":"USD","units":10,"exponent":0},
        }},
    }))
    .unwrap();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&bytes)
            .with_test_plane(&plane)
            .with_wire_apis(&credentials.wire_apis),
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    credentials.runner_service_tiers.insert(
        RUNNER.into(),
        runners::service_tiers_from_describe(&json!({
            "capabilities":["service_tier"],
            "service_tiers":{WIRE:{"levels":["fast"], "served":"reported"}},
            "service_tiers_by_provider":permit(spec.permitted),
        }))
        .unwrap(),
    );
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"metered-levels", "entries":[
            {"provider":"openai", "models":[MODEL]}, {"provider":ALIAS, "models":[MODEL]},
        ]}),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["providers"]["openai"]["subscription"] = json!(spec.plan_marked);
    });
    harness
}

async fn levels(harness: &Arc<Harness>, provider: &str) -> Value {
    let caller = harness.bind(reserved("occipital"), None).await;
    let (kind, reply) = caller
        .call("route.head_choices", &json!({"runner_module":RUNNER}))
        .await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    reply["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|choice| choice["provider"] == provider && choice["model"] == MODEL)
        .unwrap_or_else(|| panic!("missing {provider}/{MODEL}: {reply}"))["service_tiers"]
        .clone()
}

fn pinned(provider: &str, level: Option<&str>) -> Value {
    let mut request = json!({
        "consumer":"mason", "requirements":{"iq":30}, "pin":format!("{provider}/{MODEL}"),
    });
    if let Some(level) = level {
        request["service_tier"] = json!(level);
    }
    request
}

fn admission(provider: &str, id: &str, level: Option<&str>, decision: Option<&Value>) -> Value {
    let mut request = json!({
        "provider":provider, "model":MODEL, "conversation_key":id, "admission_id":id,
    });
    if let Some(level) = level {
        request["service_tier"] = json!(level);
    }
    if let Some(decision) = decision {
        request["decision_id"] = decision.clone();
    }
    request
}

/// Selection, bound admission and unbound exact admission all choose `level`
/// on `credential`.
async fn assert_level_served(
    harness: &Arc<Harness>,
    provider: &str,
    level: &str,
    credential: &str,
) {
    let route = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, selected) = route
        .call("route.select", &pinned(provider, Some(level)))
        .await;
    assert_eq!(kind, FrameType::Response, "{level}: {selected}");
    assert_eq!(selected["result"]["service_tier_chosen"], level);
    let decision = &selected["result"]["decision_id"];
    for (id, request) in [
        (
            "bound",
            admission(provider, &format!("bound-{level}"), None, Some(decision)),
        ),
        (
            "exact",
            admission(provider, &format!("exact-{level}"), Some(level), None),
        ),
    ] {
        let (kind, admitted) = runner.call("route.account_for", &request).await;
        assert_eq!(kind, FrameType::Response, "{id} {level}: {admitted}");
        assert_eq!(admitted["result"]["service_tier_chosen"], level, "{id}");
        assert_eq!(
            admitted["result"]["account"]["credential_id"], credential,
            "{id}"
        );
    }
}

/// An unsupported exact level is never replaced by Standard: selection
/// refuses it and unbound admission names the missing level.
async fn assert_level_refused(harness: &Arc<Harness>, provider: &str, level: &str) {
    let route = harness.bind(reserved("tier-owner"), None).await;
    let (kind, refused) = route
        .call("route.select", &pinned(provider, Some(level)))
        .await;
    assert_eq!(kind, FrameType::Error, "{level}: {refused}");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, refused) = runner
        .call(
            "route.account_for",
            &admission(provider, &format!("refused-{level}"), Some(level), None),
        )
        .await;
    assert_eq!(kind, FrameType::Error, "{level}: {refused}");
    assert_eq!(refused["code"], "account_unservable", "{level}");
    let legacy = crate::causes::common::tests::paired(
        "requested_tier_unavailable",
        refused.clone(),
        json!([{"code":"requested_speed_unavailable","group":"input"}]),
        false,
    );
    assert_eq!(
        legacy["detail"],
        json!({"reason":"requested_tier_unavailable"}),
        "{level}"
    );
}

#[tokio::test]
async fn metered_key_offers_and_admits_published_exact_levels_without_a_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:direct", "openai")],
        permitted: &["openai"],
        plan_marked: false,
        omit: None,
    });
    // Fast is published too, but the runner's map for this provider omits it.
    assert_eq!(
        levels(&harness, "openai").await,
        json!(["flex", "priority", "spot", "standard"])
    );
    for (level, _, _) in LEVELS {
        assert_level_served(&harness, "openai", level, "apikey:openai:direct").await;
    }
    // Without a requested level, automatic selection stays on Standard.
    let route = harness.bind(reserved("tier-owner"), None).await;
    let (kind, automatic) = route.call("route.select", &pinned("openai", None)).await;
    assert_eq!(kind, FrameType::Response, "{automatic}");
    assert!(automatic["result"].get("service_tier_chosen").is_none());
}

#[tokio::test]
async fn restricted_tiers_exact_priority_does_not_grant_the_metered_key() {
    use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

    let _clock = crate::InjectedClock::set(NOW);
    let credential = "apikey:openai:direct";
    let harness = fixture(Fixture {
        rows: vec![key(credential, "openai")],
        permitted: &["openai"],
        plan_marked: false,
        omit: None,
    });
    super::super::conformance_tests::declare_fixture_decision_accounts(
        &mut harness.credentials().lock().unwrap(),
        RUNNER,
    );
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        assert_level_served(&harness, "openai", "priority", credential).await;
        let route = harness.bind(reserved("tier-owner"), None).await;
        let mut selection = pinned("openai", Some("priority"));
        selection["cost"] = json!("nothing_extra");
        let selected = route.call("route.select", &selection).await;
        assert_eq!(selected.0, FrameType::Error, "{selected:?}");
        assert_eq!(selected.1["code"], "pin_unavailable", "{selected:?}");

        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut request = admission("openai", "covered-priority", Some("priority"), None);
        request["cost"] = json!("nothing_extra");
        let admitted = runner.call("route.account_for", &request).await;
        assert_eq!(admitted.0, FrameType::Error, "{admitted:?}");
        assert_eq!(admitted.1["code"], "account_unservable", "{admitted:?}");
        assert_eq!(
            admitted.1["detail"]["reason"], "none_without_extra_cost",
            "{admitted:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn metered_alias_key_uses_the_borrowed_catalog_levels() {
    let _clock = crate::InjectedClock::set(NOW);
    // The catalog provider's plan mark does not cover a borrowing provider's key.
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:alias", ALIAS)],
        permitted: &[ALIAS],
        plan_marked: true,
        omit: None,
    });
    assert_eq!(
        levels(&harness, ALIAS).await,
        json!(["flex", "priority", "spot", "standard"])
    );
    for (level, _, _) in LEVELS {
        assert_level_served(&harness, ALIAS, level, "apikey:openai:alias").await;
    }
}

#[tokio::test]
async fn runner_permission_for_another_provider_on_the_same_wire_admits_no_level() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:alias", ALIAS)],
        permitted: &["openai"],
        plan_marked: false,
        omit: None,
    });
    assert_eq!(levels(&harness, ALIAS).await, json!(["standard"]));
    for (level, _, _) in LEVELS {
        assert_level_refused(&harness, ALIAS, level).await;
    }
}

#[tokio::test]
async fn key_marked_plan_covered_needs_a_plan_rate_not_published_rates() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:direct", "openai")],
        permitted: &["openai"],
        plan_marked: true,
        omit: None,
    });
    assert_eq!(levels(&harness, "openai").await, json!(["standard"]));
    for (level, _, _) in LEVELS {
        assert_level_refused(&harness, "openai", level).await;
    }
}

#[tokio::test]
async fn metered_level_missing_a_published_rate_is_not_offered() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:direct", "openai")],
        permitted: &["openai"],
        plan_marked: false,
        omit: Some("rate.output.mode.flex"),
    });
    assert_eq!(
        levels(&harness, "openai").await,
        json!(["priority", "spot", "standard"])
    );
    assert_level_refused(&harness, "openai", "flex").await;
    assert_level_served(&harness, "openai", "priority", "apikey:openai:direct").await;
}

#[tokio::test]
async fn metered_report_prices_the_reported_level_and_flex_spot_at_standard_until_reported() {
    let _clock = crate::InjectedClock::set(NOW);
    for omit in [None, Some("rate.output.mode.flex")] {
        let harness = fixture(Fixture {
            rows: vec![key("apikey:openai:direct", "openai")],
            permitted: &["openai"],
            plan_marked: false,
            omit,
        });
        let route = harness.bind(reserved("tier-owner"), None).await;
        // One million output tokens, so each cost is the output rate in dollars.
        let cases = if omit.is_none() {
            vec![
                (
                    "priority",
                    "priority",
                    Some("priority"),
                    Some(30.0),
                    "confirmed",
                ),
                (
                    "priority",
                    "priority",
                    None,
                    Some(30.0),
                    "unconfirmed_estimate",
                ),
                ("flex", "flex", Some("flex"), Some(5.0), "confirmed"),
                ("flex", "flex", None, Some(10.0), "unconfirmed_estimate"),
                ("spot", "spot", None, Some(10.0), "unconfirmed_estimate"),
                ("spot", "spot", Some("standard"), Some(10.0), "confirmed"),
                (
                    "spot",
                    "spot",
                    Some("provider-special"),
                    None,
                    "served_unpriced",
                ),
            ]
        } else {
            // Standard is not a substitute for a level with no published price.
            vec![("priority", "flex", None, None, "unconfirmed_estimate")]
        };
        for (selected, applied, served, cost, status) in cases {
            let (kind, decision) = route
                .call("route.select", &pinned("openai", Some(selected)))
                .await;
            assert_eq!(kind, FrameType::Response, "{decision}");
            let id = decision["result"]["decision_id"].as_str().unwrap();
            let mut usage = json!({
                "input_tokens":0, "output_tokens":1_000_000, "reasoning_tokens":0,
                "cached_input_tokens":0, "cache_write_tokens":0, "service_tier_applied":applied,
            });
            if let Some(served) = served {
                usage["service_tier_served"] = json!(served);
            }
            let (kind, report) = route
                .call(
                    "route.report",
                    &json!({"decision_id":id, "outcome":"completed", "usage":usage}),
                )
                .await;
            assert_eq!(kind, FrameType::Response, "{report}");
            let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
            let stored: (String, Option<String>, String, Option<f64>) = connection
                .query_row(
                    "SELECT service_tier_applied, service_tier_served, service_tier_price_status, service_tier_cost_usd FROM model_route_usage WHERE id=?1",
                    [format!("routing-v1-report:{id}")],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(
                stored,
                (
                    applied.into(),
                    served.map(str::to_owned),
                    status.into(),
                    cost
                ),
                "{selected} {applied} {served:?}"
            );
        }
    }
}

/// The cap allows what the input costs at Standard, but not at the level that
/// the request asks for.
#[tokio::test]
async fn a_dollar_cap_is_checked_with_the_price_of_the_chosen_level() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:direct", "openai")],
        permitted: &["openai"],
        plan_marked: false,
        omit: None,
    });
    let route = harness.bind(reserved("tier-owner"), None).await;
    // A thousand input tokens cost $0.002 at Standard and $0.005 at Priority.
    let capped = |level: Option<&str>, cap: f64| {
        let mut request = pinned("openai", level);
        request["requirements"]["input_tokens"] = json!(1_000);
        request["requirements"]["max_cost_usd"] = json!(cap);
        request
    };
    for (level, cap, rate) in [(None, 0.004, 2.0), (Some("priority"), 0.005, 5.0)] {
        let (kind, reply) = route.call("route.select", &capped(level, cap)).await;
        assert_eq!(kind, FrameType::Response, "{level:?}: {reply}");
        assert_eq!(
            reply["result"]["price"]["rates_per_mtok"]["input"].as_f64(),
            Some(rate),
            "{level:?}: {reply}"
        );
    }
    let (kind, reply) = route
        .call("route.select", &capped(Some("priority"), 0.004))
        .await;
    assert_eq!(kind, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert!(
        reply["message"].as_str().unwrap().contains("max_cost_usd"),
        "{reply}"
    );
}

/// A provider prices each call by its own prompt size, and a report states only
/// what all calls of a run add up to.
#[tokio::test]
async fn report_above_a_price_step_stays_an_estimate_at_the_short_prompt_price() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(Fixture {
        rows: vec![key("apikey:openai:direct", "openai")],
        permitted: &["openai"],
        plan_marked: false,
        omit: None,
    });
    let route = harness.bind(reserved("tier-owner"), None).await;
    let publish = |steps: &[(&str, u64)]| {
        let mut model = json!({});
        for (key, dollars) in [
            ("rate.input", 2),
            ("rate.output", 10),
            ("rate.cache_read", 1),
            ("rate.input.mode.priority", 5),
            ("rate.output.mode.priority", 30),
        ]
        .iter()
        .chain(steps)
        {
            model[*key] = json!({"state":"priced","currency":"USD","units":dollars,"exponent":0});
        }
        let plane = serde_json::to_vec(&json!({
            "plane":{"provider_id":"openai", "auth_method":"apikey", "kind":"upstream"},
            "models":{(format!("openai/{MODEL}")):model},
        }))
        .unwrap();
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let billing = credentials
            .billing_catalog
            .clone()
            .with_test_plane(&plane)
            .with_wire_apis(&credentials.wire_apis);
        credentials.publish_billing_catalog(billing);
    };
    let no_steps: &[(&str, u64)] = &[];
    let steps: &[(&str, u64)] = &[
        ("rate.input.above_context.200000", 4),
        ("rate.input.above_context.400000", 8),
        ("rate.input.above_context.200000.mode.priority", 10),
    ];
    // Each run also has a thousand output tokens.
    for (steps, served, fresh, cached, cost, status) in [
        // A model without a step has one price for every size.
        (no_steps, "standard", 400_001, 0, 0.810_002, "confirmed"),
        (steps, "standard", 200_000, 0, 0.41, "confirmed"),
        (
            steps,
            "standard",
            200_001,
            0,
            0.410_002,
            "unconfirmed_estimate",
        ),
        // Cached input is part of the prompt too.
        (
            steps,
            "standard",
            150_000,
            50_001,
            0.360_001,
            "unconfirmed_estimate",
        ),
        (
            steps,
            "standard",
            400_001,
            0,
            0.810_002,
            "unconfirmed_estimate",
        ),
        (steps, "priority", 200_000, 0, 1.03, "confirmed"),
        (
            steps,
            "priority",
            200_001,
            0,
            1.030_005,
            "unconfirmed_estimate",
        ),
    ] {
        publish(steps);
        let (kind, decision) = route
            .call("route.select", &pinned("openai", Some("priority")))
            .await;
        assert_eq!(kind, FrameType::Response, "{decision}");
        let id = decision["result"]["decision_id"].as_str().unwrap();
        let (kind, report) = route
            .call(
                "route.report",
                &json!({"decision_id":id, "outcome":"completed", "usage":{
                    "input_tokens":fresh, "output_tokens":1_000, "reasoning_tokens":0,
                    "cached_input_tokens":cached, "cache_write_tokens":0,
                    "service_tier_applied":"priority", "service_tier_served":served,
                }}),
            )
            .await;
        assert_eq!(kind, FrameType::Response, "{report}");
        let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
        let (stored_status, stored_cost): (String, f64) = connection
            .query_row(
                "SELECT service_tier_price_status, service_tier_cost_usd FROM model_route_usage WHERE id=?1",
                [format!("routing-v1-report:{id}")],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored_status, status, "{served} {fresh}+{cached}");
        assert!(
            (stored_cost - cost).abs() < 1e-9,
            "{served} {fresh}+{cached}: {stored_cost}"
        );
    }
}
