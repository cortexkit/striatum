use std::collections::BTreeMap;

use serde_json::{json, Value};
use striatum_core::{model_facts::SpeedTwinMode, FactSource, RouteStateStore};
use subc_protocol::FrameType;

use super::*;
use crate::routing_v1::account_classes_tests::{oauth_reading, setup, NOW, OWNER, RUNNER};
use crate::routing_v1::conformance_tests::{publish_fixture_models, reserved, Harness, Route};

const PROVIDER: &str = "synthetic";
const CONSUMER: &str = "mason";

fn deps<'a>(
    harness: &'a Harness,
    credentials: &'a crate::SharedBrocaCredentials,
    quota: &'a crate::SharedQuotaCache,
) -> Deps<'a> {
    Deps {
        store: harness.store(),
        settings: crate::request_settings::RequestSettings::read(&harness.config_path_for_test()),
        quota_cache: quota,
        broca_credentials: credentials,
    }
}

fn id(model: &str) -> CapacityId<&str> {
    CapacityId::from_parts(PROVIDER, model)
}

async fn select(route: &Route, consumer: &str, model: &str) -> (FrameType, Value) {
    let pin = id(model).legacy_capacity_key();
    route
        .call(
            "route.select",
            &json!({"consumer":consumer,"requirements":{"iq":0},"pin":pin}),
        )
        .await
}

async fn prepare_failure(harness: &Harness, route: &Route, consumer: &str) -> Refusal {
    let creds = harness.credentials();
    let quota = Default::default();
    let deps = deps(harness, &creds, &quota);
    let caller = route.caller_for_test();
    match SourceInventory::prepare(consumer, &caller, &deps, &Layers::default()).await {
        Err(error) => error,
        Ok(_) => panic!("source preparation unexpectedly succeeded"),
    }
}

fn assert_same_refusal(actual: &Refusal, reference: (FrameType, Value)) {
    assert_eq!(reference.0, FrameType::Error, "{}", reference.1);
    assert_eq!(actual.code.as_str(), reference.1["code"]);
    assert_eq!(json!(actual.detail), reference.1["detail"]);
}

#[test]
fn inventory_uses_exact_prepared_pairs_and_catalog_twin_relationships() {
    let fact = crate::tests::fact;
    let base = fact("catalog", "Neon/mini");
    let mut unscored = base.clone();
    unscored.variant = Some("ungraded".into());
    unscored.scores.elo = f64::MAX;
    unscored.score_provenance = ScoreProvenance::Unscored;
    let mut sibling = base.clone();
    sibling.variant = Some("high".into());
    sibling.scores.elo = 12_345.0;
    let mut retired = fact("catalog", "Neon/mini:high");
    retired.decommissioned = true;
    let mut variant_only = fact("catalog", "neon/mini");
    variant_only.variant = Some("max".into());
    variant_only.scores.elo = f64::INFINITY;
    let unmarked_alias = fact("alias", "Neon/mini-fast");
    assert!(unmarked_alias.mode_of.is_none());
    let mut twin = fact("catalog", "Neon/mini-fast");
    twin.mode_of = Some(SpeedTwin {
        mode: SpeedTwinMode::Fast,
        model_id: "Neon/mini".into(),
    });
    let targets = [("alias".into(), "catalog".into())].into();
    let display = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":1,"resolved_at_ms":1,"models":{
            "catalog/Neon/mini":{"existence":"present","model.name":"Neon Mini"},
            "alias/Neon/mini":{"existence":"present","model.name":"Not the catalog name"}
        }}))
        .unwrap(),
    )
    .unwrap();
    let (candidates, literals) = inventory(
        &[
            base,
            sibling,
            unscored,
            retired,
            variant_only,
            twin.clone(),
            unmarked_alias,
            fact("alias", "Neon/mini"),
        ],
        &[twin],
        &targets,
        Some(&display),
    );
    let rows: BTreeMap<_, _> = candidates
        .iter()
        .map(|row| (row.id.as_view(), row))
        .collect();
    let expected = [
        CapacityId::from_parts("alias", "Neon/mini"),
        CapacityId::from_parts("catalog", "Neon/mini"),
        CapacityId::from_parts("catalog", "Neon/mini:high"),
        CapacityId::from_parts("catalog", "neon/mini"),
    ];
    assert_eq!(candidates.len(), expected.len());
    assert_eq!(rows.keys().copied().collect::<Vec<_>>(), expected);
    assert_eq!(
        rows[&expected[0]].display_name.as_deref(),
        Some("Neon Mini")
    );
    assert_eq!(rows[&expected[1]].quality, Some(12_345.0));
    assert_eq!(rows[&expected[3]].quality, None);
    assert_eq!(literals, [expected[2].to_owned_id()].into());
}

#[tokio::test]
async fn inventory_uses_the_captured_catalog_and_omits_shadowed_efforts() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    crate::account_state::initialize(harness.store()).unwrap();
    for model in ["model:high", "model:retired"] {
        let mut row = crate::tests::fact(PROVIDER, model);
        row.decommissioned = model.ends_with(":retired");
        harness
            .store()
            .upsert_fact(&row, FactSource::Override)
            .unwrap();
    }
    super::super::efforts::seed_for_test(
        harness.store_path(),
        "synthetic/model",
        super::super::efforts::test_graded("low", &["max", "high", "low", "low"]),
    );
    let route = harness.bind(reserved(OWNER), None).await;
    let creds = harness.credentials();
    let quota = Default::default();
    let deps = deps(&harness, &creds, &quota);
    let caller = route.caller_for_test();
    let layers = Layers::default();
    let source = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
        .await
        .unwrap();
    assert_eq!(
        source.catalog_version(),
        harness.store().catalog_fingerprint().unwrap()
    );
    assert_eq!(source.effort_candidates(id("model")), ["low", "max"]);
    assert!(source.effort_candidates(id("model:high")).is_empty());
    assert_eq!(
        source
            .candidates()
            .iter()
            .map(|candidate| candidate.id.model())
            .collect::<std::collections::BTreeSet<_>>(),
        ["model", "model:high", "model:retired"].into(),
    );
}

#[tokio::test]
async fn unread_input_blocks_inventory_but_not_a_working_live_pin() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut ready) = setup(PROVIDER, false);
    oauth_reading(10.0);
    let owner = harness.bind(reserved(OWNER), None).await;
    // The enabled runner can already serve the pin while the others are unread.
    ready.awaiting_runners = true;
    harness.set_credentials(ready.clone());
    let blocked = prepare_failure(&harness, &owner, CONSUMER).await;
    assert_eq!(blocked.code.as_str(), "routing_not_ready");
    assert_eq!(
        json!(blocked.detail),
        json!({"retryable":true,"retry_after_ms":1000})
    );
    let reference = select(&owner, CONSUMER, "model").await;
    assert_eq!(reference.0, FrameType::Response, "{}", reference.1);

    let mut never_listed = crate::BrocaCredentials::default();
    never_listed.publish_billing_catalog(ready.billing_catalog.clone());
    harness.set_credentials(never_listed);
    let blocked = prepare_failure(&harness, &owner, CONSUMER).await;
    assert_eq!(blocked.code.as_str(), "routing_not_ready");
    assert_eq!(
        json!(blocked.detail),
        json!({"retryable":true,"retry_after_ms":1000,
        "causes":[{"code":"logins_loading","group":"wait"}]})
    );
}

#[tokio::test]
async fn admission_kind_and_declared_placement_fail_the_inventory() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    crate::account_state::initialize(harness.store()).unwrap();
    let stranger = harness.bind(reserved("other-owner"), None).await;
    let denied = prepare_failure(&harness, &stranger, CONSUMER).await;
    assert_eq!(denied.code.as_str(), "consumer_not_owned");
    assert_same_refusal(&denied, select(&stranger, CONSUMER, "model").await);
    let unknown = prepare_failure(&harness, &stranger, "nonexistent-task").await;
    assert_eq!(unknown.code.as_str(), "unknown_consumer");

    super::super::describe::with_candidate_capabilities(&["consumer_declarations"], async {
        super::super::consumers::replace_catalog(&json!([{
            "module_id":"example-task", "nonce_verified":true,
            "role_declarations":{"routing/v1":{"consumers":[
                {"name":"example-task.lookup","kind":"search"},
                {"name":"example-task.query","kind":"llm","placement":"caller_runner","selectors":["class-runner"]}
            ]}}
        }]));
        let owner = harness.bind(reserved("example-task"), None).await;
        let denied = prepare_failure(&harness, &stranger, "example-task.lookup").await;
        assert_eq!(denied.code.as_str(), "consumer_not_owned");
        let wrong_kind = prepare_failure(&harness, &owner, "example-task.lookup").await;
        assert_eq!(wrong_kind.code.as_str(), "invalid_request");
        assert_eq!(wrong_kind.detail["field"], "consumer");
        // The wire select dispatches the same request to the search engine.
        // Inventory refuses the consumer itself, before there is a model to pin.
        let wire = select(&owner, "example-task.lookup", "model").await;
        assert_eq!(wire.0, FrameType::Error, "{}", wire.1);
        assert_eq!(wire.1["code"], "invalid_request");
        assert_ne!(wire.1["detail"]["field"], "consumer");

        let placement = prepare_failure(&harness, &owner, "example-task.query").await;
        assert_eq!(placement.detail["reason"], "caller_runner_unresolved");
        assert_same_refusal(&placement, select(&owner, "example-task.query", "model").await);
    })
    .await;
}

#[tokio::test]
async fn no_runner_for_a_model_is_a_row_refusal_with_the_live_detail() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut ready) = setup(PROVIDER, false);
    crate::account_state::initialize(harness.store()).unwrap();
    oauth_reading(10.0);
    harness.install_facts(&[
        crate::tests::fact(PROVIDER, "absent"),
        crate::tests::fact(PROVIDER, "elsewhere"),
    ]);
    let route = harness.bind(reserved(OWNER), None).await;
    let caller = route.caller_for_test();
    let layers = Layers::default();
    let quota = Default::default();
    // Cover a pin that the only enabled runner cannot serve, both when that
    // runner can serve a different model and when no model is reachable.
    for model in ["model", "unlisted"] {
        publish_fixture_models(
            &mut ready,
            RUNNER,
            &[crate::tests::fact(PROVIDER, model)],
            true,
        );
        harness.set_credentials(ready.clone());
        let creds = harness.credentials();
        let deps = deps(&harness, &creds, &quota);
        let mut source = SourceInventory::prepare(CONSUMER, &caller, &deps, &layers)
            .await
            .unwrap();
        for model in ["absent", "elsewhere", "absent"] {
            let blocked = source
                .trial(RouteId::with_capacity(id(model), None), None)
                .unwrap()
                .unwrap_err();
            assert_same_refusal(&blocked.refusal, select(&route, CONSUMER, model).await);
            assert_eq!(
                blocked.refusal.detail["pin"],
                id(model).legacy_capacity_key()
            );
        }
    }
}

#[tokio::test]
async fn billing_not_loaded_and_catalog_withdrawal_fail_before_inventory() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, ready) = setup(PROVIDER, false);
    let owner = harness.bind(reserved(OWNER), None).await;
    let mut no_billing = ready.clone();
    no_billing.billing_catalog = Default::default();
    harness.set_credentials(no_billing);
    let refused = prepare_failure(&harness, &owner, CONSUMER).await;
    assert_eq!(refused.code.as_str(), "routing_not_ready");
    assert_same_refusal(&refused, select(&owner, CONSUMER, "model").await);

    harness.set_credentials(ready);
    crate::catalog_trust::note_refusal(&harness.credentials(), "catalog_withdrawn").await;
    let refused = prepare_failure(&harness, &owner, CONSUMER).await;
    assert_eq!(refused.code.as_str(), "catalog_withdrawn");
}

#[tokio::test]
async fn stamped_lookup_retries_and_acknowledges_like_select_but_trials_do_not_call_it() {
    use crate::managed_settings::test_daemon;
    use subc_protocol::config::{ConfigApplyResult, ConfigGetReply, ConfigStatus};

    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup(PROVIDER, false);
    crate::account_state::initialize(harness.store()).unwrap();
    oauth_reading(10.0);
    let daemon = harness.project_daemon().await;
    let consumer = "mason";
    let user = json!({"consumers":{"mason":{"owner":OWNER,"mode":"demand"}}});
    for (project, tier) in [
        ("inventory-project", "standard"),
        ("select-project", "standard"),
        ("other-project", "fast"),
    ] {
        let layer = json!({"consumers":{"mason":{"service_tier":tier}}});
        let mut view = test_daemon::project_view(&user, project, &layer);
        view.generation = 3;
        view.attempt = Some(5);
        view.status = ConfigStatus::Pending;
        daemon.deliver(project, ConfigGetReply::new(None, Some(view)));
        daemon.refuse_busy_for(project, 2);
    }
    let scoped = harness
        .bind(reserved(OWNER), Some("inventory-project"))
        .await;
    let caller = scoped.caller_for_test();
    let creds = harness.credentials();
    let quota = Default::default();
    let deps = deps(&harness, &creds, &quota);
    let config = operator_config(&deps);
    let layers = stamped_layers(&caller, &deps).await.unwrap();
    assert_eq!(
        layers.resolve(&config, consumer, PROVIDER, "model", None),
        Some(ServiceTier::Standard)
    );
    assert_eq!(daemon.gets("inventory-project"), 3);

    let mut source = SourceInventory::prepare(consumer, &caller, &deps, &layers)
        .await
        .unwrap();
    source
        .trial(RouteId::with_capacity(id("model"), None), None)
        .unwrap()
        .unwrap();
    assert_eq!(daemon.gets("inventory-project"), 3);
    assert_eq!(daemon.reports().len(), 1);

    let reference = harness.bind(reserved(OWNER), Some("select-project")).await;
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        select(&reference, consumer, "model"),
    )
    .await
    .expect("the live reference must finish its project lookup and selection");
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(daemon.gets("select-project"), 3);

    let other = harness
        .bind(reserved(OWNER), Some("other-project"))
        .await
        .caller_for_test();
    let other_layers = stamped_layers(&other, &deps).await.unwrap();
    assert_eq!(
        other_layers.resolve(&config, consumer, PROVIDER, "model", None),
        Some(ServiceTier::Fast)
    );
    let reports = daemon.reports();
    assert_eq!(reports.len(), 3);
    for (report, project) in
        reports
            .iter()
            .zip(["inventory-project", "select-project", "other-project"])
    {
        assert_eq!(report.project_id.as_deref(), Some(project));
        assert_eq!(
            (report.generation, report.attempt, &report.result),
            (3, 5, &ConfigApplyResult::Ack)
        );
    }
}
