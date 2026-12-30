use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_role_routing::service_tier::ServiceTier;
use serde_json::{json, Value};
use striatum_core::billing::RouteBilling;
use striatum_core::route_state_store::FactSource;
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::*;
use crate::routing_v1::conformance_tests::{publish_runner_serves, reserved, Harness, Route};
use crate::routing_v1::row_details::Disposition;
use crate::tier_settings::Layers;

#[path = "pinnable_models_project_tests.rs"]
mod project_tests;

const NOW: u64 = 1_800_000_000_000;
const CONSUMER: &str = "mason";
const OWNER: &str = "pin-owner";
const RUNNER: &str = "pin-runner";

pub(super) fn deps<'a>(
    harness: &'a Harness,
    quota: &'a crate::SharedQuotaCache,
    credentials: &'a crate::SharedBrocaCredentials,
) -> Deps<'a> {
    Deps {
        store: harness.store(),
        quota_cache: quota,
        broca_credentials: credentials,
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
    }
}

pub(super) async fn select(
    caller: &Route,
    pin: RouteId<&str>,
    tier: Option<ServiceTier>,
    user_pin: bool,
) -> (FrameType, Value) {
    let mut request = json!({
        "consumer": CONSUMER, "requirements": {"iq": 0},
        "pin": pin.legacy_pin(), "detail": true,
    });
    if user_pin {
        request["pin_origin"] = json!("user");
    }
    if let Some(tier) = tier {
        request["service_tier"] = json!(tier.as_str());
    }
    caller.call("route.select", &request).await
}

fn live_billing(reference: &Harness, answer: &Value) -> RouteBilling {
    let bound = reference
        .store()
        .bound_decision(answer["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    if bound.facts.login_not_required {
        RouteBilling::Free
    } else if answer["detail"]["score"]["objective"]["subscriptionCovered"] == true {
        RouteBilling::Subscription
    } else {
        RouteBilling::PayPerToken
    }
}

fn compare_base(
    pin: RouteId<&str>,
    trial: Result<UsablePin, BlockedPin>,
    (frame, live): &(FrameType, Value),
    reference: &Harness,
) -> Option<(Option<String>, RouteBilling)> {
    match trial {
        Ok(choice) => {
            assert_eq!(*frame, FrameType::Response, "{pin:?}: {live}");
            let answer = &live["result"];
            let route = choice.route.as_view();
            assert_eq!(route.capacity(), pin.capacity());
            assert_eq!(answer["route"]["provider"], route.capacity().provider());
            assert_eq!(answer["route"]["model"], route.capacity().model());
            assert_eq!(
                answer["route"]["variant"],
                json!(route.variant()),
                "{pin:?}"
            );
            assert_eq!(
                answer["service_tier_chosen"],
                json!(choice.tier.map(|tier| tier.as_str()))
            );
            assert_eq!(choice.billing, live_billing(reference, answer));
            Some((route.variant().map(str::to_owned), choice.billing))
        }
        Err(blocked) => {
            assert_eq!(*frame, FrameType::Error, "{pin:?}: {live}");
            assert_eq!(
                live["code"],
                blocked.refusal.code.as_str(),
                "{pin:?}: {live}"
            );
            assert_eq!(live["detail"], json!(blocked.refusal.detail), "{pin:?}");
            None
        }
    }
}

async fn compare_tiers(
    trials: &mut SourceInventory<'_>,
    pin: RouteId<&str>,
    live: &Route,
    user_pin: bool,
    held: bool,
) -> BTreeSet<&'static str> {
    let mut delivered = BTreeSet::new();
    for &tier in ServiceTier::ALL {
        let (frame, answer) = select(live, pin, Some(tier), user_pin).await;
        let route = &answer["result"]["route"];
        let reference_delivers = frame == FrameType::Response
            && answer["result"]["service_tier_chosen"] == tier.as_str()
            && route["provider"] == pin.capacity().provider()
            && route["model"] == pin.capacity().model()
            && pin
                .variant()
                .is_none_or(|effort| route["variant"] == effort)
            && !held;
        let actual = trials.trial(pin, Some(tier)).unwrap().is_ok_and(|choice| {
            choice.tier == Some(tier)
                && !choice.account_held
                && pin
                    .variant()
                    .is_none_or(|effort| choice.route.variant() == Some(effort))
        });
        assert_eq!(actual, reference_delivers, "{pin:?} {tier:?}: {answer}");
        if reference_delivers {
            delivered.insert(tier.as_str());
        }
    }
    delivered
}

async fn read_page(
    harness: &Harness,
    route: &Route,
    query: &str,
    limit: usize,
    cursor: Option<&str>,
) -> Page {
    let quota = Default::default();
    let credentials = harness.credentials();
    search(
        Request {
            consumer: CONSUMER,
            query,
            limit: Some(limit),
            cursor,
        },
        &route.caller_for_test(),
        &deps(harness, &quota, &credentials),
    )
    .await
    .unwrap()
}

pub(super) fn catalog_fixture() -> Arc<Harness> {
    use striatum_core::model_facts::{SpeedTwin, SpeedTwinMode};

    let harness = Harness::new("pinnable-equivalence");
    for row in harness.store().get_catalog_facts().unwrap() {
        harness
            .store()
            .delete_fact(&row.fact.route_id().legacy_route_key())
            .unwrap();
    }
    harness.edit_config(|config| {
        config["consumers"] = json!({ (CONSUMER): {"owner":OWNER,"workload":"code"} });
        config["runners"] = json!([{"module":RUNNER,"via_vault":true}]);
        config["models"]["quartz/Neon/mini"]["pin_only"] = json!(true);
        config["models"]["quartz/neon/mini"]["pin_only_for"] = json!([CONSUMER]);
        config["models"]["quartz/no-task"]["not_for"] = json!([CONSUMER]);
        config["models"]["quartz/other-task"]["only_for"] = json!(["other-task"]);
    });
    let facts: Vec<_> = [
        ("Neon/mini", None),
        ("Neon/mini:high", None),
        ("neon/mini", Some("low")),
        ("retired", None),
        ("no-task", None),
        ("other-task", None),
        ("no-runner", None),
        ("no-grade", None),
        ("Neon/mini-fast", None),
    ]
    .into_iter()
    .map(|(model, variant)| {
        let mut fact = crate::tests::fact("quartz", model);
        fact.variant = variant.map(str::to_owned);
        fact.named_only = model == "Neon/mini";
        if model == "Neon/mini-fast" {
            fact.mode_of = Some(SpeedTwin {
                mode: SpeedTwinMode::Fast,
                model_id: "Neon/mini".into(),
            });
        }
        if model == "neon/mini" {
            fact.scores.elo = 100.0;
        }
        fact
    })
    .collect();
    harness.install_facts(&facts);
    harness
        .store()
        .replace_operator_quality_snapshot(
            false,
            &BTreeMap::new(),
            &[("quartz/retired".into(), "retired".into())].into(),
        )
        .unwrap();
    let key = facts.iter().find(|f| f.model_id == "no-grade").unwrap();
    harness
        .store()
        .upsert_fact(key, FactSource::Unscored)
        .unwrap();
    for (model, grade, offered) in [
        ("Neon/mini", "low", &["low", "high"][..]),
        ("neon/mini", "low", &["low", "medium"][..]),
    ] {
        let mut published = crate::routing_v1::efforts::test_graded(grade, offered);
        published
            .workloads
            .entry("code".into())
            .or_default()
            .minimum = Some("high".into());
        crate::routing_v1::efforts::seed_for_test(
            harness.store_path(),
            &format!("quartz/{model}"),
            published,
        );
    }
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"keyless", "entries":[{
            "provider":"quartz", "models":facts.iter().filter(|fact|fact.model_id != "no-runner").map(|fact|&fact.model_id).collect::<Vec<_>>(), "login":"none"
        }]}),
    );
    drop(credentials);
    crate::account_state::initialize(harness.store()).unwrap();
    harness
}

#[tokio::test]
async fn pages_and_trials_match_live_pins_over_the_exact_keyless_inventory() {
    let _clock = crate::InjectedClock::set(NOW);
    let subject = catalog_fixture();
    let caller = subject.bind(reserved(OWNER), None).await;
    let expected = [
        ("Neon/mini", &["low"][..], None),
        ("Neon/mini:high", &[][..], None),
        ("neon/mini", &["low", "medium"][..], None),
        ("retired", &[][..], Some("decommissioned")),
        ("no-task", &[][..], Some("excluded")),
        ("other-task", &[][..], Some("excluded")),
        ("no-runner", &[][..], Some("not_available")),
        ("no-grade", &[][..], Some("not_available")),
    ];
    let mut cursor = None;
    let mut rows = BTreeMap::new();
    loop {
        let page = read_page(&subject, &caller, "quartz", 3, cursor.as_deref()).await;
        for row in page.rows {
            assert!(rows.insert(row.id.clone(), row).is_none());
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(
        rows.keys().map(|id| id.as_view()).collect::<BTreeSet<_>>(),
        expected
            .iter()
            .map(|(model, _, _)| CapacityId::from_parts("quartz", *model))
            .collect()
    );

    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let caller = caller.caller_for_test();
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    let reference = catalog_fixture();
    let live = reference.bind(reserved(OWNER), None).await;
    let reference_commits = reference.store().writer_commit_count_for_test();
    for (model, efforts, reason) in expected {
        let id = CapacityId::from_parts("quartz", model);
        let base = RouteId::with_capacity(id, None);
        let live_base = select(&live, base, None, false).await;
        let row = &rows[&id.to_owned_id()];
        assert_eq!(trials.effort_candidates(id), efforts, "{model}");
        let actual = compare_base(
            base,
            trials.trial(base, None).unwrap(),
            &live_base,
            &reference,
        );
        if let Some(reason) = reason {
            assert!(actual.is_none(), "{model}: unexpectedly chose {actual:?}");
            let Disposition::Blocked { cause, .. } = &row.disposition else {
                panic!("expected a blocked row: {model}")
            };
            assert_eq!(cause.code.as_str(), live_base.1["code"]);
            assert_eq!(json!(cause.detail), live_base.1["detail"]);
            assert_eq!(cause.detail["reason"], reason, "{model}");
            continue;
        }
        let (default, billing) = actual.unwrap();
        assert_eq!(billing, RouteBilling::Free);
        if model == "neon/mini" {
            assert_eq!(default.as_deref(), Some("low"));
        }
        let mut accepted = Vec::new();
        let mut tiers = compare_tiers(&mut trials, base, &live, false, false).await;
        assert_eq!(tiers, ["standard"].into());
        for &effort in efforts {
            let pin = RouteId::with_capacity(id, Some(effort));
            let live_effort = select(&live, pin, None, false).await;
            let actual = compare_base(
                pin,
                trials.trial(pin, None).unwrap(),
                &live_effort,
                &reference,
            );
            if actual.is_some_and(|(chosen, _)| chosen.as_deref() == Some(effort)) {
                accepted.push(effort);
                let at_effort = compare_tiers(&mut trials, pin, &live, false, false).await;
                tiers = tiers.intersection(&at_effort).copied().collect();
            }
        }
        let default = default
            .as_deref()
            .filter(|variant| accepted.contains(variant));
        assert_usable(row, billing, &accepted, default, &tiers);
    }
    assert!(reference.store().writer_commit_count_for_test() > reference_commits);
}

#[tokio::test]
async fn configured_tier_and_downgrade_are_distinct_from_delivering_a_tier() {
    use crate::routing_v1::service_tier_tests::setup;

    let _clock = crate::InjectedClock::set(NOW);
    let make = || {
        let (harness, _) = setup(&["pro_200"], true, false);
        harness.edit_config(|config| config["providers"]["openai"]["service_tier"] = json!("fast"));
        crate::account_state::initialize(harness.store()).unwrap();
        harness
    };
    let subject = make();
    let reference = make();
    let caller = subject.bind(reserved("tier-owner"), None).await;
    let live = reference.bind(reserved("tier-owner"), None).await;
    let pin = RouteId::from_parts("openai", "gpt-6.1-sol", None);
    let page = read_page(&subject, &caller, "gpt-6.1-sol", 25, None).await;
    let caller = caller.caller_for_test();
    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    let live_base = select(&live, pin, None, false).await;
    assert_eq!(live_base.1["result"]["service_tier_chosen"], "fast");
    compare_base(
        pin,
        trials.trial(pin, None).unwrap(),
        &live_base,
        &reference,
    )
    .unwrap();
    let downgrade = select(&live, pin, Some(ServiceTier::Ultrafast), false).await;
    assert_eq!(downgrade.0, FrameType::Response, "{}", downgrade.1);
    assert_eq!(downgrade.1["result"]["service_tier_chosen"], "fast");
    let tiers = compare_tiers(&mut trials, pin, &live, false, false).await;
    assert_eq!(tiers, ["fast", "standard"].into());
    let row = page
        .rows
        .iter()
        .find(|row| row.id.as_view() == *pin.capacity())
        .unwrap();
    assert_usable(row, RouteBilling::Subscription, &[], None, &tiers);
}

#[tokio::test]
async fn bought_credit_is_applied_before_each_exact_tier_trial() {
    use crate::routing_v1::service_tier_tests::credit_order_tests::fixture;

    let _clock = crate::InjectedClock::set(NOW);
    let subject = fixture([(100.0, true), (100.0, false)]).await;
    let reference = fixture([(100.0, true), (100.0, false)]).await;
    for harness in [&subject, &reference] {
        crate::account_state::initialize(harness.store()).unwrap();
        harness.edit_config(|config| config["purchased_credit_for"]["openai"] = json!([CONSUMER]));
    }
    let caller = subject.bind(reserved("tier-owner"), None).await;
    let live = reference.bind(reserved("tier-owner"), None).await;
    let pin = RouteId::from_parts("openai", "gpt-6.1-sol", None);
    let page = read_page(&subject, &caller, "gpt-6.1-sol", 25, None).await;
    let caller = caller.caller_for_test();
    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    let live_base = select(&live, pin, None, false).await;
    let (_, billing) = compare_base(
        pin,
        trials.trial(pin, None).unwrap(),
        &live_base,
        &reference,
    )
    .unwrap();
    let tiers = compare_tiers(&mut trials, pin, &live, false, false).await;
    assert!(tiers.contains("fast"));
    let row = page
        .rows
        .iter()
        .find(|row| row.id.as_view() == *pin.capacity())
        .unwrap();
    assert_usable(row, billing, &[], None, &tiers);
}

#[tokio::test]
async fn a_live_pin_that_waits_for_an_account_is_pinnable_but_has_no_delivered_tiers() {
    use crate::routing_v1::account_classes_tests::{exhaust_oauth_until, setup, OWNER};

    let _clock = crate::InjectedClock::set(NOW);
    let make = || {
        let (harness, _) = setup("synthetic", false);
        exhaust_oauth_until(&harness, "synthetic", (NOW + 15_000) as i64);
        harness.edit_config(|config| {
            config["providers"]["synthetic"]["accounts"]["hold_when_reset_within"] = json!("30s");
        });
        crate::account_state::initialize(harness.store()).unwrap();
        harness
    };
    let subject = make();
    let reference = make();
    let caller = subject.bind(reserved(OWNER), None).await;
    let live = reference.bind(reserved(OWNER), None).await;
    let page = read_page(&subject, &caller, "synthetic model", 25, None).await;
    let caller = caller.caller_for_test();
    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    let pin = RouteId::from_parts("synthetic", "model", None);
    let live_base = select(&live, pin, None, false).await;
    let trial = trials.trial(pin, None).unwrap().unwrap();
    assert!(trial.account_held, "{trial:?}");
    let (_, billing) = compare_base(pin, Ok(trial), &live_base, &reference).unwrap();
    let standard = select(&live, pin, Some(ServiceTier::Standard), false).await;
    assert_eq!(standard.0, FrameType::Error, "{}", standard.1);
    assert_eq!(standard.1["code"], "pin_unavailable");
    let tiers = compare_tiers(&mut trials, pin, &live, false, true).await;
    assert!(tiers.is_empty());
    let row = page
        .rows
        .iter()
        .find(|row| row.id.as_view() == *pin.capacity())
        .unwrap();
    assert_usable(row, billing, &[], None, &tiers);
}

#[tokio::test]
async fn two_stamped_project_layers_match_their_live_configured_tiers() {
    use crate::routing_v1::service_tier_tests::setup;

    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup(&["pro_200"], true, false);
    let (reference, _) = setup(&["pro_200"], true, false);
    for harness in [&subject, &reference] {
        crate::account_state::initialize(harness.store()).unwrap();
    }
    let subject_daemon = subject.project_daemon().await;
    let reference_daemon = reference.project_daemon().await;
    for (project, tier) in [("tier-project-a", "fast"), ("tier-project-b", "standard")] {
        for daemon in [&subject_daemon, &reference_daemon] {
            daemon.set(
                project,
                json!({"consumers":{(CONSUMER):{"service_tier":tier}}}),
            );
        }
        let caller = subject
            .bind(reserved("tier-owner"), Some(project))
            .await
            .caller_for_test();
        let live = reference.bind(reserved("tier-owner"), Some(project)).await;
        let quota = Default::default();
        let credentials = subject.credentials();
        let deps = deps(&subject, &quota, &credentials);
        let (layers, _) = crate::routing_v1::scoped_settings(
            None,
            &caller,
            &deps,
            &subject.operator_config(),
            None,
        )
        .await
        .unwrap();
        let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
            .await
            .unwrap();
        let pin = RouteId::from_parts("openai", "gpt-6.1-sol", None);
        let live_base = select(&live, pin, None, false).await;
        assert_eq!(live_base.1["result"]["service_tier_chosen"], tier);
        compare_base(
            pin,
            trials.trial(pin, None).unwrap(),
            &live_base,
            &reference,
        )
        .unwrap();
        assert_eq!(subject_daemon.gets(project), 1);
        assert_eq!(reference_daemon.gets(project), 1);
    }
}

#[tokio::test]
async fn consumer_defaults_and_ownership_use_the_live_refusals() {
    let _clock = crate::InjectedClock::set(NOW);
    let make = || {
        let harness = catalog_fixture();
        harness.edit_config(|config| {
            config["consumers"][CONSUMER]["tool_capabilities"] = json!(["test:editing/v1"]);
            config["runners"]
                .as_array_mut()
                .unwrap()
                .push(json!({"module":"capable-runner", "via_vault":true}));
        });
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        credentials.runner_declarations.insert(
            "capable-runner".into(),
            crate::routing_v1::runners::parse_declaration(
                &json!({"runner":{"tool_capabilities":["test:editing/v1"]}}),
            )
            .unwrap()
            .unwrap(),
        );
        publish_runner_serves(
            &mut credentials,
            "capable-runner",
            &json!({"generation":"one-model", "entries":[{
                "provider":"quartz", "models":["Neon/mini"], "login":"none"
            }]}),
        );
        drop(credentials);
        harness
    };
    let subject = make();
    let reference = make();
    let pin = RouteId::from_parts("quartz", "Neon/mini:high", None);
    let live_owner = reference.bind(reserved(OWNER), None).await;
    let live_other = reference.bind(reserved("other-owner"), None).await;
    let owner = subject.bind(reserved(OWNER), None).await.caller_for_test();
    let other = subject
        .bind(reserved("other-owner"), None)
        .await
        .caller_for_test();
    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &owner, &deps, &layers)
        .await
        .unwrap();
    let live = select(&live_owner, pin, None, false).await;
    assert!(compare_base(pin, trials.trial(pin, None).unwrap(), &live, &reference).is_none());
    let refused = search(
        Request {
            consumer: CONSUMER,
            query: "quartz",
            limit: None,
            cursor: None,
        },
        &other,
        &deps,
    )
    .await
    .unwrap_err();
    let (frame, live) = select(&live_other, pin, None, false).await;
    assert_eq!(frame, FrameType::Error, "{live}");
    assert_eq!(refused.code.as_str(), live["code"]);
    assert_eq!(json!(refused.detail), live["detail"]);
}

#[tokio::test]
async fn effort_billing_and_tiers_match_live_select_without_overwriting_base_billing() {
    use crate::routing_v1::{runners, service_tier_tests::setup};

    let _clock = crate::InjectedClock::set(NOW);
    let base = RouteId::from_parts("openai", "gpt-6.1-sol", None);
    let high = RouteId::with_capacity(*base.capacity(), Some("xhigh"));
    let low = RouteId::with_capacity(*base.capacity(), Some("low"));
    let make = || {
        let (harness, mut credentials) = setup(&["pro_200"], true, false);
        let fact = harness
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|fact| fact.route_id() == base)
            .unwrap();
        for variant in [high, low] {
            let mut fact = fact.clone();
            fact.variant = variant.variant().map(str::to_owned);
            if variant == low {
                fact.auth_methods = Some(Vec::new());
            }
            harness
                .store()
                .upsert_fact(&fact, FactSource::Override)
                .unwrap();
        }
        crate::routing_v1::efforts::seed_for_test(
            harness.store_path(),
            &base.legacy_pin(),
            crate::routing_v1::efforts::test_graded("xhigh", &["low", "xhigh"]),
        );
        credentials.runner_declarations.insert(
            RUNNER.into(),
            runners::parse_declaration(&json!({"runner":{"follows_account_choice":false}}))
                .unwrap()
                .unwrap(),
        );
        publish_runner_serves(
            &mut credentials,
            RUNNER,
            &json!({"generation":"keyless-effort", "entries":[{
                "provider":"openai", "models":["gpt-6.1-sol"], "login":"none"
            }]}),
        );
        harness.set_credentials(credentials);
        harness.edit_config(|config| {
            config["runners"] = json!([
                {"module":RUNNER, "routes":[low.legacy_route_key()]},
                {"module":"tier-runner", "via_vault":true, "routes":[base.legacy_route_key(), high.legacy_route_key()]}
            ]);
        });
        crate::account_state::initialize(harness.store()).unwrap();
        harness
    };
    let subject = make();
    let reference = make();
    let caller = subject.bind(reserved("tier-owner"), None).await;
    let live = reference.bind(reserved("tier-owner"), None).await;
    let page = read_page(&subject, &caller, "gpt-6.1-sol", 25, None).await;
    let caller = caller.caller_for_test();
    let quota = Default::default();
    let credentials = subject.credentials();
    let deps = deps(&subject, &quota, &credentials);
    let layers = Layers::default();
    let mut trials = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    assert_eq!(trials.effort_candidates(*base.capacity()), ["low", "xhigh"]);
    let mut common = BTreeSet::new();
    for (pin, expected_billing, expected_tiers) in [
        (base, RouteBilling::Subscription, &["fast", "standard"][..]),
        (high, RouteBilling::Subscription, &["fast", "standard"][..]),
        (low, RouteBilling::Free, &["fast", "standard"][..]),
    ] {
        let live_answer = select(&live, pin, None, false).await;
        let (effort, billing) = compare_base(
            pin,
            trials.trial(pin, None).unwrap(),
            &live_answer,
            &reference,
        )
        .unwrap();
        assert_eq!(billing, expected_billing);
        assert_eq!(effort.as_deref(), pin.variant().or(Some("xhigh")));
        let tiers = compare_tiers(&mut trials, pin, &live, false, false).await;
        assert_eq!(tiers, expected_tiers.iter().copied().collect(), "{pin:?}");
        common = if pin == base {
            tiers
        } else {
            common.intersection(&tiers).copied().collect()
        };
    }
    let row = page
        .rows
        .iter()
        .find(|row| row.id.as_view() == *base.capacity())
        .unwrap();
    assert_usable(
        row,
        RouteBilling::Subscription,
        &["low", "xhigh"],
        Some("xhigh"),
        &common,
    );
}

fn assert_usable(
    row: &Row,
    billing: RouteBilling,
    variants: &[&str],
    default: Option<&str>,
    tiers: &BTreeSet<&str>,
) {
    let Disposition::Usable {
        billing: actual_billing,
        variants: actual_variants,
        default_variant,
        service_tiers,
    } = &row.disposition
    else {
        panic!("expected a usable row: {:?}", row.id);
    };
    assert_eq!(*actual_billing, billing, "{:?}", row.id);
    assert_eq!(actual_variants, variants, "{:?}", row.id);
    assert_eq!(default_variant.as_deref(), default, "{:?}", row.id);
    assert_eq!(
        service_tiers
            .iter()
            .map(|tier| tier.as_str())
            .collect::<Vec<_>>(),
        tiers.iter().copied().collect::<Vec<_>>(),
        "{:?}",
        row.id
    );
}
