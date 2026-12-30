use super::super::projects::DelegatedProject;
use super::super::test_daemon::{self, Advertise, Connection, Daemon, ID};
use super::*;
use crate::preferences_changed::Wake;
use crate::project_settings::{DelegatedProviders, Overrides};
use crate::tier_settings::Tier;
use subc_protocol::config::{ConfigApplyResult, ConfigGetReply, ConfigLeftOut};
use tokio::time::advance;

const POINTER: &str = "/delegated_providers";
const CONSUMER: &str = "example.worker";

fn rule(settings: Value) -> Value {
    json!({"delegated_providers": settings})
}

fn allow(ids: &[&str]) -> DelegatedProviders {
    DelegatedProviders::Allow(ids.iter().map(|id| (*id).into()).collect())
}

fn view(project: &str, layer: Value) -> ConfigView {
    test_daemon::project_view(&json!({}), project, &layer)
}

fn pending(layer: Value) -> ConfigView {
    let mut view = view(ID, layer);
    view.generation = 3;
    view.attempt = Some(8);
    view.status = ConfigStatus::Pending;
    view
}

fn read(view: &ConfigView) -> DelegatedProviders {
    Overrides::read(&json!({}), view)
        .unwrap()
        .delegated_providers
}

async fn setup() -> (ScratchDir, PathBuf, Daemon, Connection) {
    let dir = ScratchDir::new("delegated-views");
    let path = dir.join("routing.jsonc");
    let (daemon, connection) = Daemon::connect(&path, json!({}), Advertise::Hello).await;
    (dir, path, daemon, connection)
}

async fn lookup(path: &Path, project: &str) -> DelegatedProject {
    RequestViews::default()
        .lookup(path, project)
        .await
        .delegated
}

async fn current(path: &Path, project: &str) -> Arc<Overrides> {
    let DelegatedProject::Current(view) = lookup(path, project).await else {
        panic!("expected a current project view for {project}");
    };
    view
}

fn omit_row(path: &str, layer: ConfigLayer) -> ConfigLeftOut {
    ConfigLeftOut::new(path, layer, "future-code", "The setting was left out.")
}

#[test]
fn delegated_rule_checks_sources_and_left_out_before_assuming_no_restriction() {
    use DelegatedProviders::{Omitted, Unusable};

    let original = view(
        ID,
        rule(json!(["9:gateway", "example", "example-2", "example"])),
    );
    let expected = allow(&["9:gateway", "example", "example-2"]);
    assert_eq!(read(&original), expected);
    let mut nested = original.clone();
    nested.sources.remove(POINTER);
    nested
        .sources
        .insert(format!("{POINTER}/0"), Layer::Project);
    assert_eq!(read(&nested), expected);
    assert_eq!(read(&view(ID, rule(json!([])))), allow(&[]));

    for bad in [
        json!(false),
        json!(null),
        json!([7]),
        json!([""]),
        json!(["example/model"]),
        json!(["a b"]),
        json!(["a\u{85}b"]),
    ] {
        assert_eq!(read(&view(ID, rule(bad))), Unusable);
    }
    let mut inherited = original.clone();
    inherited.sources.insert(POINTER.into(), Layer::Workspace);
    assert_eq!(read(&inherited), Omitted);
    inherited.sources.remove(POINTER);
    assert_eq!(read(&inherited), Unusable);
    let mut wire = serde_json::to_value(&original).unwrap();
    wire["sources"][POINTER] = json!("future-layer");
    assert_eq!(read(&serde_json::from_value(wire).unwrap()), Unusable);

    for layer in [json!({}), rule(json!(["example"]))] {
        let mut current = view(ID, layer);
        for pointer in ["", POINTER, "/delegated_providers/0"] {
            current.left_out = vec![omit_row(pointer, ConfigLayer::Project)];
            assert_eq!(read(&current), Unusable, "{pointer:?}");
        }
        current.left_out = vec![
            omit_row("/delegated_provider", ConfigLayer::Project),
            omit_row("/consumers/example.worker", ConfigLayer::Project),
            omit_row(POINTER, ConfigLayer::Workspace),
        ];
        assert_ne!(read(&current), Unusable);
        current.more_left_out = Some(1);
        assert_eq!(read(&current), Unusable);
    }
}

#[tokio::test(start_paused = true)]
async fn delegated_views_only_confirm_a_fresh_miss_and_keep_ordinary_fallbacks() {
    let (_dir, path, daemon, _connection) = setup().await;
    let expected = allow(&["example"]);
    daemon.set(ID, rule(json!(["example"])));
    assert_eq!(current(&path, ID).await.delegated_providers, expected);
    daemon.remove_project(ID);
    daemon.changed(ID).await;

    let request = RequestViews::default();
    assert!(!request.get(&path, ID).await.unwrap().applied);
    let DelegatedProject::Current(copy) = request.lookup(&path, ID).await.delegated else {
        panic!("ordinary fallback discarded the delegated view");
    };
    assert_eq!(copy.delegated_providers, expected);
    assert_eq!(daemon.gets(ID), 2);

    advance(Duration::from_secs(29)).await;
    assert_eq!(current(&path, ID).await.delegated_providers, expected);
    assert_eq!(daemon.gets(ID), 3);
    daemon.delay(ID);
    advance(Duration::from_secs(1)).await;
    assert_eq!(current(&path, ID).await.delegated_providers, expected);
    daemon.remove_project(ID);
    advance(Duration::from_secs(1)).await;
    assert_eq!(current(&path, ID).await.delegated_providers, expected);
    advance(Duration::from_secs(30)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Absent));
    for _ in 0..3 {
        assert!(matches!(lookup(&path, ID).await, DelegatedProject::Absent));
        assert!(!project_view(&path, ID).await.unwrap().applied);
    }
    assert_eq!(daemon.gets(ID), 6, "burst did not fetch a second miss");

    daemon.delay(ID);
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    daemon.remove_project(ID);
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));

    // A positive view starts a new confirmation window, even after absence.
    daemon.set(ID, rule(json!(["example-2"])));
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example-2"])
    );
    daemon.remove_project(ID);
    daemon.changed(ID).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example-2"])
    );
    assert!(!project_view(&path, ID).await.unwrap().applied);
}

#[tokio::test(start_paused = true)]
async fn delegated_views_restart_the_absence_window_after_a_timeout() {
    let (_dir, path, daemon, _connection) = setup().await;
    let started = tokio::time::Instant::now();
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert_eq!(daemon.gets(ID), 1);

    // At t=15 the service stops answering. A timeout is not evidence that
    // the project was continuously unknown during that time.
    daemon.delay(ID);
    advance(Duration::from_secs(15)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert_eq!(daemon.gets(ID), 2);

    daemon.remove_project(ID);
    advance(
        Duration::from_secs(31)
            .checked_sub(started.elapsed())
            .unwrap(),
    )
    .await;
    assert!(
        matches!(lookup(&path, ID).await, DelegatedProject::Waiting),
        "the fresh miss at t=31 starts a new window"
    );
    assert!(!project_view(&path, ID).await.unwrap().applied);
    assert_eq!(daemon.gets(ID), 3, "the ordinary lookup reused the miss");

    advance(Duration::from_secs(29)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Absent));
    assert_eq!(daemon.gets(ID), 5, "confirmation was a fresh fetch at t=61");

    daemon.delay(ID);
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert_eq!(daemon.gets(ID), 6, "the cached outage still waits");

    daemon.remove_project(ID);
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert_eq!(
        daemon.gets(ID),
        7,
        "a new miss after the outage starts over"
    );
}

#[tokio::test(start_paused = true)]
async fn delegated_views_restart_the_absence_window_even_when_a_busy_retry_answers() {
    let (_dir, path, daemon, _connection) = setup().await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));

    advance(Duration::from_secs(31)).await;
    daemon.refuse_busy_for(ID, 1);
    let request = RequestViews::default();
    assert!(!request.get(&path, ID).await.unwrap().applied);
    assert!(
        matches!(
            request.lookup(&path, ID).await.delegated,
            DelegatedProject::Waiting
        ),
        "the miss after the busy response starts a new window"
    );
    assert_eq!(daemon.gets(ID), 3, "busy was followed by a fresh fetch");

    advance(Duration::from_secs(29)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Absent));

    daemon.set(ID, rule(json!(["example"])));
    daemon.refuse_busy_for(ID, 1);
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example"])
    );
    assert!(project_view(&path, ID).await.unwrap().applied);
    assert_eq!(daemon.gets(ID), 7, "a valid view on retry applies at once");
}

#[tokio::test(start_paused = true)]
async fn delegated_views_without_a_registry_or_with_busy_and_missing_replies_wait() {
    let dir = ScratchDir::new("no-project-registry");
    let path = dir.join("routing.jsonc");
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert!(project_view(&path, ID).await.is_none());

    let (_dir, path, daemon, _connection) = setup().await;
    daemon.refuse_busy_for(ID, 3);
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert_eq!(daemon.gets(ID), 3);
    advance(Duration::from_secs(31)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    assert!(!project_view(&path, ID).await.unwrap().applied);
    assert_eq!(
        daemon.gets(ID),
        4,
        "cached unknown_project is not a new miss"
    );
    daemon.delay(ID);
    advance(Duration::from_secs(31)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    daemon.set(ID, rule(json!([])));
    advance(Duration::from_secs(1)).await;
    assert_eq!(current(&path, ID).await.delegated_providers, allow(&[]));
}

#[tokio::test(start_paused = true)]
async fn delegated_views_keep_the_unusable_mark_through_failures_and_unconfirmed_misses() {
    let (_dir, path, daemon, _connection) = setup().await;
    daemon.set(ID, rule(json!(["example"])));
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example"])
    );

    let mut current_view = view(
        ID,
        json!({"consumers": {CONSUMER: {"service_tier":"fast"}}}),
    );
    current_view.status = ConfigStatus::Active;
    current_view.generation = 1;
    current_view.left_out = vec![omit_row(POINTER, ConfigLayer::Project)];
    let mut reply = ConfigGetReply::new(Some(current_view), None);
    reply.declaration_pending = Some(Default::default());
    daemon.deliver(ID, reply);
    daemon.changed(ID).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Unusable
    );
    assert_eq!(
        project_view(&path, ID).await.unwrap().consumers[CONSUMER].service_tier,
        Some(Tier::Fast)
    );

    daemon.remove_project(ID);
    daemon.changed(ID).await;
    assert!(!project_view(&path, ID).await.unwrap().applied);
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Unusable
    );
    daemon.delay(ID);
    advance(Duration::from_secs(30)).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Unusable
    );
    assert!(project_view(&path, ID).await.is_none());

    daemon.remove_project(ID);
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Unusable
    );
    advance(Duration::from_secs(30)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Absent));
    daemon.refuse(ID);
    advance(Duration::from_secs(1)).await;
    assert!(matches!(lookup(&path, ID).await, DelegatedProject::Waiting));
    daemon.set(ID, rule(json!(["example-2"])));
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example-2"])
    );
}

#[tokio::test(start_paused = true)]
async fn delegated_views_keep_active_catch_up_and_unconfirmed_pending_after_lost_ack() {
    let (_dir, path, daemon, _connection) = setup().await;
    let mut active = view(
        ID,
        json!({"consumers": {CONSUMER: {"service_tier":"fast"}}}),
    );
    active.generation = 2;
    active.attempt = Some(6);
    active.status = ConfigStatus::Active;
    daemon.drop_report_replies(true);
    daemon.deliver(ID, ConfigGetReply::new(Some(active.clone()), None));
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Omitted
    );
    assert_eq!(daemon.reports()[0].result, ConfigApplyResult::Ack);

    active.attempt = None;
    let configured = pending(json!({
        "consumers": {CONSUMER: {"service_tier":"ultrafast"}},
        "delegated_providers": ["example"]
    }));
    daemon.deliver(
        ID,
        ConfigGetReply::new(Some(active.clone()), Some(configured.clone())),
    );
    advance(Duration::from_secs(1)).await;
    for phase in 0..3 {
        let DelegatedProject::Overlap { active, pending } = lookup(&path, ID).await else {
            panic!("lost pending pair in phase {phase}");
        };
        assert_eq!(active.consumers[CONSUMER].service_tier, Some(Tier::Fast));
        assert_eq!(active.delegated_providers, DelegatedProviders::Omitted);
        assert_eq!(pending.delegated_providers, allow(&["example"]));
        assert_eq!(
            daemon.report_attempts(),
            2,
            "cached overlap does not retry the ack"
        );
        if phase == 1 {
            daemon.delay(ID);
            advance(Duration::from_secs(1)).await;
            assert!(
                project_view(&path, ID).await.is_none(),
                "ordinary cold failure"
            );
        }
    }

    daemon.deliver(
        "no-active",
        ConfigGetReply::new(
            None,
            Some({
                let mut view = configured.clone();
                view.project_id = Some("no-active".into());
                view.layers.last_mut().unwrap().project_id = Some("no-active".into());
                view
            }),
        ),
    );
    assert!(matches!(
        lookup(&path, "no-active").await,
        DelegatedProject::Waiting
    ));

    daemon.drop_report_replies(false);
    daemon.deliver(ID, ConfigGetReply::new(Some(active), Some(configured)));
    advance(Duration::from_secs(1)).await;
    let applied = current(&path, ID).await;
    assert_eq!(
        applied.consumers[CONSUMER].service_tier,
        Some(Tier::Ultrafast)
    );
    assert_eq!(applied.delegated_providers, allow(&["example"]));
}

#[tokio::test(start_paused = true)]
async fn delegated_views_keep_both_rules_or_recover_the_matching_active_after_rejection() {
    let (_dir, path, daemon, _connection) = setup().await;
    let mut unconfirmed = pending(json!({"consumers": {CONSUMER: {"service_tier":"not-a-tier"}}}));
    let mut active = view(ID, rule(json!(["example"])));
    daemon.deliver(
        ID,
        ConfigGetReply::new(Some(active.clone()), Some(unconfirmed)),
    );
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example"])
    );
    assert_eq!(daemon.reports()[0].result, ConfigApplyResult::Nack);

    daemon.drop_report_replies(true);
    unconfirmed = pending(rule(json!(false)));
    daemon.deliver(
        ID,
        ConfigGetReply::new(Some(active.clone()), Some(unconfirmed)),
    );
    daemon.changed(ID).await;
    let DelegatedProject::Overlap {
        active: current,
        pending: proposed,
    } = lookup(&path, ID).await
    else {
        panic!("a usable active rule cannot bypass an unusable pending rule");
    };
    assert_eq!(current.delegated_providers, allow(&["example"]));
    assert_eq!(proposed.delegated_providers, DelegatedProviders::Unusable);
    assert_eq!(daemon.reports()[1].result, ConfigApplyResult::Ack);

    active
        .left_out
        .push(omit_row(POINTER, ConfigLayer::Project));
    unconfirmed = pending(rule(json!(["example-2"])));
    daemon.deliver(ID, ConfigGetReply::new(Some(active), Some(unconfirmed)));
    daemon.changed(ID).await;
    let DelegatedProject::Overlap { active, pending } = lookup(&path, ID).await else {
        panic!("a usable pending rule cannot bypass an unusable active rule");
    };
    assert_eq!(active.delegated_providers, DelegatedProviders::Unusable);
    assert_eq!(pending.delegated_providers, allow(&["example-2"]));
}

#[tokio::test(start_paused = true)]
async fn delegated_views_ignore_malformed_slots_but_accept_both_current_statuses() {
    let (_dir, path, daemon, _connection) = setup().await;
    for (index, (status, generation, attempt, pending_slot)) in [
        (ConfigStatus::Active, 0, None, false),
        (ConfigStatus::Unstamped, 1, None, false),
        (ConfigStatus::Unstamped, 0, Some(1), false),
        (ConfigStatus::Unstamped, 0, None, true),
        (ConfigStatus::Pending, 1, Some(1), false),
        (ConfigStatus::Pending, 1, None, true),
        (ConfigStatus::Pending, 0, Some(1), true),
        (ConfigStatus::Active, 1, Some(1), true),
        (
            ConfigStatus::Unknown("future-status".into()),
            1,
            None,
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let project = format!("malformed-{index}");
        let mut malformed = view(&project, rule(json!([])));
        malformed.status = status;
        malformed.generation = generation;
        malformed.attempt = attempt;
        let reply = if pending_slot {
            ConfigGetReply::new(Some(view(&project, rule(json!([])))), Some(malformed))
        } else {
            ConfigGetReply::new(Some(malformed), None)
        };
        daemon.deliver(&project, reply);
        assert!(
            matches!(lookup(&path, &project).await, DelegatedProject::Waiting),
            "{project}"
        );
    }
    assert!(daemon.reports().is_empty());

    daemon.set(ID, rule(json!(["example"])));
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example"])
    );
    daemon.deliver(
        ID,
        ConfigGetReply::new(
            Some(view("other", rule(json!([])))),
            Some(pending(rule(json!([])))),
        ),
    );
    daemon.changed(ID).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example"])
    );
    assert!(
        daemon.reports().is_empty(),
        "another project's view cannot be acknowledged"
    );

    let mut plain = view(ID, json!({}));
    plain.layers.clear();
    plain.status = ConfigStatus::Active;
    plain.generation = 1;
    let mut reply = ConfigGetReply::new(Some(plain.clone()), None);
    reply.declaration_pending = Some(Default::default());
    daemon.deliver(ID, reply.clone());
    daemon.changed(ID).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Omitted
    );

    plain.left_out.push(omit_row(POINTER, ConfigLayer::Project));
    reply.active = Some(plain);
    daemon.deliver(ID, reply);
    daemon.changed(ID).await;
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        DelegatedProviders::Unusable
    );
}

#[tokio::test(start_paused = true)]
async fn delegated_view_wake_compares_content_and_observes_recovery() {
    let dir = ScratchDir::new("delegated-preferences-wake");
    let path = dir.join("routing.jsonc");
    let (wake, mut changes) = Wake::for_test();
    let (daemon, _connection) = Daemon::connect_reporting(
        crate::DEFAULT_MODULE_ID,
        &path,
        json!({}),
        Advertise::Hello,
        wake,
    )
    .await;
    daemon.set(ID, rule(json!(["example", "example-2"])));
    assert_eq!(
        current(&path, ID).await.delegated_providers,
        allow(&["example", "example-2"])
    );
    assert!(!changes.has_changed().unwrap(), "cold success");
    let captured = RequestViews::default();
    assert!(captured.get(&path, ID).await.unwrap().applied);

    for (value, signal) in [
        (rule(json!(["example-2", "example", "example"])), false),
        (rule(json!(["example-2"])), true),
        (json!({}), true),
        (rule(json!(false)), true),
        (json!({}), true),
        (json!({}), false),
    ] {
        let expected = read(&view(ID, value.clone()));
        daemon.set(ID, value);
        daemon.changed(ID).await;
        assert_eq!(current(&path, ID).await.delegated_providers, expected);
        assert_eq!(changes.has_changed().unwrap(), signal, "{expected:?}");
        changes.borrow_and_update();
    }
    let DelegatedProject::Current(saved) = captured.lookup(&path, ID).await.delegated else {
        panic!("a request lost its snapshot during a settings refresh");
    };
    assert_eq!(saved.delegated_providers, allow(&["example", "example-2"]));

    let other = "registering";
    assert!(matches!(
        lookup(&path, other).await,
        DelegatedProject::Waiting
    ));
    assert!(!changes.has_changed().unwrap());
    daemon.no_overrides(other);
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        current(&path, other).await.delegated_providers,
        DelegatedProviders::Omitted
    );
    assert!(
        changes.has_changed().unwrap(),
        "recovery even without a rule"
    );
}
