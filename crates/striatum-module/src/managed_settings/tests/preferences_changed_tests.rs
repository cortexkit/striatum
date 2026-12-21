use super::super::test_daemon::{self, Advertise, Daemon, ID};
use super::*;
use crate::preferences_changed::Wake;
use crate::tier_settings::Tier;
use subc_protocol::config::{ConfigApplyResult, ConfigGetReply};
use tokio::{sync::watch, time::timeout};

const CONSUMER: &str = "example.worker";

fn settings(tier: &str) -> Value {
    json!({"consumers": {CONSUMER: {"service_tier": tier}}})
}

async fn observe(changes: &mut watch::Receiver<()>) {
    timeout(std::time::Duration::from_secs(2), changes.changed())
        .await
        .expect("effective routing change did not notify the publisher")
        .unwrap();
}

async fn deliver_global(daemon: &Daemon, effective: Value, attempt: u64) -> ConfigApplyResult {
    let mut view = ConfigView::new(
        attempt,
        effective,
        Default::default(),
        vec![],
        ConfigStatus::Active,
    );
    view.attempt = Some(attempt);
    daemon.set_global(view);
    daemon.global_changed().await;
    timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(report) = daemon.reports().into_iter().find(|r| r.attempt == attempt) {
                break report.result;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("routing did not report applying global preferences")
}

#[tokio::test]
async fn managed_preferences_wake_only_after_applied_global_change() {
    let dir = ScratchDir::new("global-preferences-wake");
    let path = dir.join("routing.jsonc");
    let (wake, mut changes) = Wake::for_test();
    let (daemon, _connection) = Daemon::connect_reporting(
        crate::DEFAULT_MODULE_ID,
        &path,
        settings("standard"),
        Advertise::Hello,
        wake,
    )
    .await;
    assert!(!changes.has_changed().unwrap(), "initial global load");

    // The global effective document can include fleet defaults with no local
    // file edit; what matters is the tier routing can read after publication.
    let (ack, ()) = tokio::join!(deliver_global(&daemon, settings("fast"), 1), async {
        observe(&mut changes).await;
        assert_eq!(
            config_overrides::live_config(&path).service_tier(CONSUMER, "provider", "model"),
            Some(Tier::Fast.value()),
        );
    },);
    assert_eq!(ack, ConfigApplyResult::Ack);

    assert_eq!(
        deliver_global(&daemon, settings("fast"), 2).await,
        ConfigApplyResult::Ack
    );
    assert!(
        !changes.has_changed().unwrap(),
        "new attempt, same preferences"
    );
    let mut equivalent = settings("fast");
    equivalent["providers"] = json!({});
    assert_eq!(
        deliver_global(&daemon, equivalent, 3).await,
        ConfigApplyResult::Ack
    );
    assert!(
        !changes.has_changed().unwrap(),
        "explicit defaults changed only the document"
    );
    assert_eq!(
        deliver_global(&daemon, settings("not-a-tier"), 4).await,
        ConfigApplyResult::Nack
    );
    assert!(!changes.has_changed().unwrap(), "rejected settings");
}

#[tokio::test]
async fn managed_preferences_wake_only_after_applied_cached_project_change() {
    let dir = ScratchDir::new("project-preferences-wake");
    let path = dir.join("routing.jsonc");
    let user = settings("standard");
    let (wake, mut changes) = Wake::for_test();
    let (daemon, _connection) = Daemon::connect_reporting(
        crate::DEFAULT_MODULE_ID,
        &path,
        user.clone(),
        Advertise::Hello,
        wake,
    )
    .await;
    daemon.set(ID, settings("fast"));
    assert!(project_view(&path, ID).await.is_some());
    assert!(!changes.has_changed().unwrap(), "initial project load");

    let mut view = test_daemon::project_view(&user, ID, &settings("ultrafast"));
    for source in view.sources.values_mut() {
        if *source == Layer::Project {
            *source = Layer::Workspace;
        }
    }
    view.layers.last_mut().unwrap().layer = ConfigLayer::Workspace;
    daemon.deliver(ID, ConfigGetReply::new(Some(view), None));
    daemon.changed(ID).await;
    observe(&mut changes).await;
    let cached = super::super::cached_project_view(&path, ID).unwrap();
    assert_eq!(
        project_tier(&path, &cached, CONSUMER, "provider"),
        Some(Tier::Ultrafast.value())
    );

    daemon.set(ID, settings("ultrafast"));
    daemon.changed(ID).await;
    assert!(project_view(&path, ID).await.is_some());
    assert!(
        !changes.has_changed().unwrap(),
        "identical projected preferences"
    );
    daemon.set(ID, settings("not-a-tier"));
    daemon.changed(ID).await;
    let cached = project_view(&path, ID).await.unwrap();
    assert_eq!(
        project_tier(&path, &cached, CONSUMER, "provider"),
        Some(Tier::Ultrafast.value())
    );
    assert!(!changes.has_changed().unwrap(), "rejected project settings");
}
