use super::super::test_daemon::{self, Advertise, Daemon, ID};
use super::*;
use crate::{tier_settings::Tier, DEFAULT_MODULE_ID};
use subc_protocol::config::{ConfigApplyResult, ConfigGetReply};

const THRESHOLD: &str = "/consecutive_terminal_failure_threshold";
const TIER: &str = "/consumers/example.worker/service_tier";

fn fleet(document: &Value) -> ConfigLayerSnapshot {
    let mut snapshot = ConfigLayerSnapshot::file(
        DEFAULT_MODULE_ID,
        ConfigLayer::Fleet,
        "unused",
        Some(serde_json::to_vec(document).unwrap()),
    );
    snapshot.path = None;
    snapshot
}

async fn report(daemon: &Daemon, attempt: u64) -> subc_protocol::config::ConfigAppliedRequest {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(report) = daemon.reports().into_iter().find(|r| r.attempt == attempt) {
                break report;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("routing did not report applying the settings view")
}

#[tokio::test]
async fn fleet_settings_can_be_added_changed_overridden_and_removed_live() {
    let dir = ScratchDir::new("managed-fleet");
    let path = dir.path().join("striatum.jsonc");
    let (daemon, _connection) = Daemon::connect(&path, json!({}), Advertise::Hello).await;
    let read = || {
        config_overrides::live_config(&path)
            .failure_backoff()
            .consecutive_terminal_failure_threshold
    };
    assert_eq!(read(), 3);

    for (generation, fleet_value, user_value, expected) in [
        (2, Some(12), None, 12),
        (3, Some(8), None, 8),
        (4, Some(8), Some(4), 4),
        (5, Some(8), None, 8),
        (6, None, None, 3),
    ] {
        let mut layers = Vec::new();
        if let Some(value) = fleet_value {
            layers.push(fleet(
                &json!({"consecutive_terminal_failure_threshold": value}),
            ));
        }
        let user = user_value.map_or(
            json!({}),
            |value| json!({"consecutive_terminal_failure_threshold": value}),
        );
        layers.push(ConfigLayerSnapshot::file(
            DEFAULT_MODULE_ID,
            ConfigLayer::User,
            path.to_str().unwrap(),
            Some(serde_json::to_vec(&user).unwrap()),
        ));
        let source = if user_value.is_some() {
            Layer::User
        } else if fleet_value.is_some() {
            Layer::Fleet
        } else {
            Layer::Default
        };
        let mut view = ConfigView::new(
            generation,
            json!({"consecutive_terminal_failure_threshold": expected}),
            BTreeMap::from([(THRESHOLD.into(), source)]),
            layers,
            ConfigStatus::Active,
        );
        view.attempt = Some(generation);
        daemon.set_global(view);
        daemon.global_changed().await;
        let applied = report(&daemon, generation).await;
        assert_eq!(
            applied.result,
            ConfigApplyResult::Ack,
            "{:?}",
            applied.reasons
        );
        assert_eq!(read(), expected);
    }
}

#[tokio::test]
async fn project_delivery_does_not_make_fleet_settings_scoped() {
    let dir = ScratchDir::new("managed-project-fleet");
    let path = dir.path().join("striatum.jsonc");
    let (daemon, _connection) = Daemon::connect(&path, json!({}), Advertise::Hello).await;
    // The project view can arrive before the corresponding global view.
    let document = json!({"consumers":{"example.worker":{"service_tier":"fast"}}});
    let mut view = ConfigView::new(
        2,
        document.clone(),
        BTreeMap::from([(TIER.into(), Layer::Fleet)]),
        vec![fleet(&document)],
        ConfigStatus::Pending,
    );
    view.project_id = Some(ID.into());
    view.attempt = Some(2);
    daemon.deliver(ID, ConfigGetReply::new(None, Some(view)));
    let view = project_view(&path, ID).await.expect("fleet project view");
    assert!(!view.applied);
    assert!(view.names.is_empty() && view.consumers.is_empty());
    assert_eq!(report(&daemon, 2).await.result, ConfigApplyResult::Ack);
}

#[test]
fn project_review_uses_the_fleet_snapshot_without_a_project_id() {
    let fleet = fleet(&json!({"consecutive_terminal_failure_threshold": 12}));
    let mut user = snapshot("{}");
    user.project_id = Some(ID.into());
    let mut project = ConfigLayerSnapshot::file(
        DEFAULT_MODULE_ID,
        ConfigLayer::Project,
        "/isolated/project/striatum.jsonc",
        Some(br#"{"consumers":{"example.worker":{"service_tier":"fast"}}}"#.to_vec()),
    );
    project.project_id = Some(ID.into());
    let reply = review(
        &review_schema(),
        DEFAULT_MODULE_ID,
        ConfigReviewRequest::new(0, vec![fleet, user, project], None),
    );
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    for (path, layer) in [(THRESHOLD, Layer::Fleet), (TIER, Layer::Project)] {
        let field = reply
            .fields
            .iter()
            .find(|field| field.path == path)
            .unwrap();
        assert_eq!(field.project_id.as_deref(), Some(ID));
        assert_eq!(field.new_source, layer);
    }
}

#[tokio::test]
async fn project_delivery_skips_unknown_layers_but_checks_their_identities() {
    let dir = ScratchDir::new("managed-project-future-layer");
    let path = dir.path().join("striatum.jsonc");
    let (daemon, _connection) = Daemon::connect(&path, json!({}), Advertise::Hello).await;
    let document = json!({"consumers":{"example.worker":{"service_tier":"fast"}}});
    let mut view = test_daemon::project_view(&json!({}), ID, &document);
    let mut future = fleet(&json!({}));
    future.layer = ConfigLayer::Unknown("future-layer".into());
    view.layers.insert(0, future);
    daemon.deliver(ID, ConfigGetReply::new(Some(view.clone()), None));
    let applied = project_view(&path, ID)
        .await
        .expect("known project settings");
    assert_eq!(
        applied.consumers["example.worker"].service_tier,
        Some(Tier::Fast)
    );

    view.status = ConfigStatus::Pending;
    for (attempt, module, project) in [
        (2, "other-module", ID),
        (3, DEFAULT_MODULE_ID, "other-project"),
    ] {
        view.generation = attempt;
        view.attempt = Some(attempt);
        view.layers[0].module_id = module.into();
        view.layers[0].project_id = Some(project.into());
        daemon.deliver(ID, ConfigGetReply::new(None, Some(view.clone())));
        daemon.changed(ID).await;
        let rejected = report(&daemon, attempt).await;
        assert_eq!(rejected.result, ConfigApplyResult::Nack);
        assert!(rejected.reasons[0].contains("layer identities"));
    }
}
