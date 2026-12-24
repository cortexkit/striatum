//! The base a draft starts from, the envelopes of its edits, and edits made
//! outside the page.

use std::sync::Arc;
use std::time::Duration;

use cortexkit_test_support::ScratchDir;
use serde_json::{json, Value};
use subc_client_rs::config::ConfigStatus;

use super::test_support_tests::*;
use super::*;

fn open(text: &str, edits: &[Edit]) -> Result<Draft, Refusal> {
    let saved = saved(text);
    let base = Draft::unedited(&saved).base().clone();
    Draft::open(&saved, &base, edits)
}

fn problem(text: &str, edits: &[Edit]) -> (EditProblem, String) {
    match open(text, edits) {
        Err(Refusal::InvalidEdits { reason, path, .. }) => (reason, path),
        Err(other) => panic!("another refusal: {other:?}"),
        Ok(draft) => panic!("accepted as {}", super::test_support_tests::edits(&draft)),
    }
}

#[test]
fn a_stale_base_is_refused_with_the_current_one() {
    let saved = saved(FIXTURE);
    let current = Draft::unedited(&saved).base().clone();
    assert_eq!(current.generation, 7);
    let other_text = Draft::unedited(&super::test_support_tests::saved("{}"))
        .base()
        .digest
        .clone();
    for stale in [
        Base {
            generation: 6,
            ..current.clone()
        },
        Base {
            digest: other_text,
            ..current.clone()
        },
        Base {
            digest: None,
            ..current.clone()
        },
    ] {
        let refusal = Draft::open(&saved, &stale, &[]).err().unwrap();
        let body = subc_protocol::ErrorBody::from(refusal);
        assert_eq!(body.code, "settings_changed");
        assert_eq!(body.detail.unwrap()["base"], json!(current));
    }
    // Before stamping every view has generation 0; only the digest differs.
    let bases = ["{}", "{ }"].map(|text| {
        let view = view(0, Some(text), None);
        let config = crate::config_overrides::compile_unpublished(&view.effective).unwrap();
        Arc::new(Saved::new(MODULE, &view, Arc::new(config)).unwrap())
    });
    let base = |saved| Draft::unedited(saved).base().clone();
    assert!(Draft::open(&bases[0], &base(&bases[0]), &[]).is_ok());
    assert!(Draft::open(&bases[0], &base(&bases[1]), &[]).is_err());
}

#[test]
fn a_computer_without_a_settings_file_starts_from_an_empty_one() {
    let saved = saved_layers(None, None);
    let draft = Draft::unedited(&saved);
    assert_eq!(
        json!(draft.base()),
        json!({"generation": 7, "digest": null})
    );
    let next = draft
        .change(
            &subjects(),
            &change(
                json!({"kind": "rule", "target": "acme/small", "task": "solo", "state": "never"}),
            ),
        )
        .unwrap();
    assert_eq!(
        edits(&next),
        json!({"/models/acme~1small/not_for": ["solo"]})
    );
    delivered(None, None, next.edits());
    let again = Draft::open(&saved, draft.base(), next.edits()).unwrap();
    assert_eq!(again.edits(), next.edits());
}

#[test]
fn every_part_of_an_edits_envelope_is_checked() {
    let good = set_edit("/retention/account_observation_days", json!(14));
    let changed = |change: &dyn Fn(&mut Edit)| {
        let mut edit = good.clone();
        change(&mut edit);
        problem(FIXTURE, &[edit]).0
    };
    assert_eq!(
        changed(&|edit| edit.module_id = "another".into()),
        EditProblem::WrongModule
    );
    assert_eq!(
        changed(&|edit| edit.layer = "project".into()),
        EditProblem::WrongScope
    );
    assert_eq!(
        changed(&|edit| edit.project_id = Some("p".into())),
        EditProblem::WrongScope
    );
    assert_eq!(
        changed(&|edit| edit.workspace_id = Some("w".into())),
        EditProblem::WrongScope
    );
    assert_eq!(changed(&|edit| edit.set = None), EditProblem::WrongAction);
    assert_eq!(
        changed(&|edit| edit.remove = Some(true)),
        EditProblem::WrongAction
    );
    assert_eq!(
        changed(&|edit| {
            edit.set = None;
            edit.remove = Some(false);
        }),
        EditProblem::WrongAction
    );
    for path in ["", "retention", "/retention~2"] {
        assert_eq!(
            changed(&|edit| edit.path = path.into()),
            EditProblem::InvalidPath
        );
    }
    assert_eq!(
        problem(FIXTURE, &[good.clone(), good.clone()]).0,
        EditProblem::OverlappingPaths
    );
    // A longer name is not below a shorter one that it starts with.
    let apart = [
        set_edit("/models/acme~1small/elo", json!(1500)),
        set_edit("/models/acme~1smaller/elo", json!(1500)),
    ];
    open(FIXTURE, &apart).unwrap();
    assert_eq!(
        problem(
            FIXTURE,
            &[
                apart[0].clone(),
                set_edit("/quality_at_100", json!(9)),
                set_edit("/models/acme~1small", json!({})),
            ]
        ),
        (
            EditProblem::OverlappingPaths,
            "/models/acme~1small/elo".into()
        )
    );
    assert_eq!(
        problem(
            FIXTURE,
            &[set_edit("/retention/account_observation_days", json!("x"))]
        ),
        (
            EditProblem::SettingsRefused,
            "/retention/account_observation_days".into()
        )
    );
    assert_eq!(
        problem(FIXTURE, &[set_edit("/head_agents/0", json!("x"))]).0,
        EditProblem::NotEditable
    );
}

#[test]
fn edits_that_change_nothing_are_dropped() {
    let mut remove = set_edit("/models/acme~1small/not_for", json!([]));
    remove.set = None;
    remove.remove = Some(true);
    let draft = open(
        FIXTURE,
        &[
            set_edit("/retention/account_observation_days", json!(30.0)),
            remove,
        ],
    )
    .unwrap();
    assert_eq!(edits(&draft), json!({}));
}

#[test]
fn edits_from_the_advanced_tab_survive_and_are_listed_apart() {
    let advanced = [
        set_edit("/retention", json!({"account_observation_days": 14})),
        set_edit("/models/acme~1small", json!({"elo": 1500})),
    ];
    let rule = |task: &str, state: &str| {
        change(json!({"kind": "rule", "target": "acme/small", "task": task, "state": state}))
    };
    let subjects = subjects();
    let next = open(FIXTURE, &advanced)
        .unwrap()
        .change(&subjects, &rule("solo", "never"))
        .unwrap();
    assert_eq!(
        edits(&next),
        json!({
            "/retention": {"account_observation_days": 14},
            // The page wrote below this path, so one edit holds both.
            "/models/acme~1small": {"elo": 1500, "not_for": ["tools", "solo"]},
        })
    );
    assert_eq!(
        json!(next.changes(&subjects).other),
        json!([
            {"path": "/models/acme~1small/elo", "before": null, "after": 1500},
            {"path": "/retention/account_observation_days", "before": 30, "after": 14},
        ])
    );
    let back = next.change(&subjects, &rule("solo", "inherit")).unwrap();
    assert_eq!(
        edits(&back),
        json!({
            "/retention": {"account_observation_days": 14},
            "/models/acme~1small": {"elo": 1500},
        })
    );
}

#[test]
fn a_change_inside_an_entry_the_advanced_tab_removed_gives_one_edit() {
    let mut remove = set_edit("/models/acme~1large", json!({}));
    remove.set = None;
    remove.remove = Some(true);
    let draft = open(FIXTURE, &[remove]).unwrap();
    let subjects = subjects();
    let other = json!(draft.changes(&subjects).other);
    assert_eq!(
        other,
        json!([{"path": "/models/acme~1large/elo", "before": 1800, "after": null}])
    );
    let next = draft
        .change(
            &subjects,
            &change(
                json!({"kind": "rule", "target": "acme/large", "task": "solo", "state": "never"}),
            ),
        )
        .unwrap();
    assert_eq!(
        edits(&next),
        json!({"/models/acme~1large": {"not_for": ["tools", "solo"]}})
    );
}

#[tokio::test]
async fn only_an_applied_view_becomes_the_base() {
    use crate::managed_settings::test_daemon::{Advertise, Daemon};

    let scratch = ScratchDir::new("settings-page-base");
    let path = scratch.join("striatum.jsonc");
    std::fs::write(&path, "{}").unwrap();
    assert_eq!(held(&path).err().unwrap(), Refusal::NotReady);
    let (daemon, _connection) = Daemon::connect(&path, json!({}), Advertise::Hello).await;
    let wait = |generation: u64| {
        let path = path.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(saved) = held(&path) {
                        if saved.base.generation == generation && saved.text.is_some() {
                            break saved;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the applied view was not held")
        }
    };
    daemon.set_global(view(8, Some(FIXTURE), None));
    daemon.global_changed().await;
    let applied = wait(8).await;
    assert_eq!(applied.text.as_deref(), Some(FIXTURE));
    assert_eq!(applied.user["head_agents"], json!(["someone"]));
    assert!(Arc::ptr_eq(
        &applied.config,
        &crate::config_overrides::live_config(&path)
    ));

    let mut bad = view(9, Some("{}"), None);
    bad.effective = json!({"catalog": {"poll_ms": 0}});
    bad.attempt = Some(1);
    daemon.set_global(bad);
    daemon.global_changed().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while daemon.reports().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("routing did not report the refused view");
    assert!(!daemon.reports()[0].result.is_ack());
    assert!(Arc::ptr_eq(&applied, &held(&path).unwrap()));

    let mut next = view(10, Some("{}"), None);
    next.status = ConfigStatus::Active;
    daemon.set_global(next);
    daemon.global_changed().await;
    assert_eq!(wait(10).await.user, Value::Object(Default::default()));
}

/// A view's layers are matched by name, so a value set for all computers is
/// read although the locked protocol crate has no variant for that layer.
#[test]
fn the_layer_for_all_computers_is_read_and_unknown_layers_are_ignored() {
    let fleet = json!({"quality_at_100": 2100});
    let mut view = view(3, Some("{}"), Some(&fleet));
    let mut unknown = view.layers[0].clone();
    unknown.layer = "somewhere".to_owned().into();
    unknown.bytes = Some(b"not json".to_vec());
    view.layers.push(unknown);
    let config = Arc::new(crate::config_overrides::compile_unpublished(&view.effective).unwrap());
    let saved = Saved::new(MODULE, &view, config).unwrap();
    assert_eq!(saved.fleet, Some(fleet));
    assert_eq!(saved.user, json!({}));
}

#[test]
fn the_page_says_what_is_wrong_with_settings_that_routing_cannot_use() {
    let scratch = ScratchDir::new("settings-page-problem");
    let path = scratch.join("striatum.jsonc");
    crate::managed_settings::set_problem(
        &path,
        Some(crate::managed_settings::Problem::rejected(
            &path,
            &["catalog.poll_ms must be positive".into()],
        )),
    );
    let body = subc_protocol::ErrorBody::from(held(&path).err().unwrap());
    crate::managed_settings::set_problem(&path, None);
    assert_eq!(body.code, "routing_not_ready");
    assert!(
        body.message.contains("catalog.poll_ms must be positive"),
        "{}",
        body.message
    );
    assert!(!body.message.contains("second"), "{}", body.message);
    assert_eq!(held(&path).err().unwrap(), Refusal::NotReady);
}
