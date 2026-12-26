//! Fixture settings, and a stand-in for the daemon that applies a draft's
//! edits on its own.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{json, Value};
use striatum_core::billing::BillingPlane;
use subc_client_rs::config::{
    ConfigLayer, ConfigLayerSnapshot, ConfigReviewRequest, ConfigStatus, ConfigView, Layer,
    LayerValue, Schema, ValidationContext,
};

use super::*;
use crate::config_overrides::{compile_unpublished, LiveConfig};

pub(crate) const MODULE: &str = "striatum";

/// The shape of a real settings file, with invented providers and tasks.
pub(super) const FIXTURE: &str = r#"{
  // Tasks
  "consumers": {
    "tasks": {"service_tier": "standard"},
    "tasks.build": {"below_bar": "refuse", "iq": 40},
    "tasks.review": {"mode": "ladder", "ladder": ["acme/large:high", "acme/small"]},
    "tasks.fixed": {"pin": {"model": "acme/large"}},
  },
  "head_agents": ["someone"],
  "providers": {
    "acme": {
      "not_for": ["tools"],
      "keep_free_percent": 10,
      "accounts": {"strategy": "hybrid", "order": ["b", "a"]},
    },
    "tolled": {"prompt_cache": false}, // pay-per-use
  },
  "models": {
    // Slashes and tildes are part of these ids.
    "acme/large": {"elo": 1800, "pin_only_for": ["tasks.build"]},
    "acme/vendor/de~ep": {"only_for": ["tasks"]},
    "tolled/one": {"cost_per_mtok_out": 3.5},
  },
  "accounts": {"weekly_reserve_percent": 2},
  "panels": {"spec": {"top_k": 2, "by": "eq", "extra": 1, "extra_by": "random"}},
  "retention": {"account_observation_days": 30},
}
"#;

pub(super) fn paid() -> Billing {
    Billing {
        plane: Some(BillingPlane {
            provider_id: "tolled".into(),
            auth_method: "apikey".into(),
            kind: "api".into(),
            selection_reason: "test".into(),
            rates: BTreeMap::new(),
        }),
        key_plan_covered: false,
        free: false,
        plan_class: None,
    }
}

pub(super) fn subjects() -> Subjects {
    Subjects {
        tasks: [
            "tasks.build",
            "tasks.review",
            "tasks.fixed",
            "tools.scan",
            "tools.scan.deep",
            "tools.map",
            "solo",
            "prefrontal.athena",
            "prefrontal.lab",
        ]
        .into_iter()
        .map(|name| (name.to_owned(), None))
        .chain([(
            "tasks.declared".to_owned(),
            Some(vec!["acme/small".to_owned()]),
        )])
        .collect(),
        models: ["acme/large", "acme/small", "acme/vendor/de~ep"]
            .into_iter()
            .map(|model| (model.to_owned(), Billing::default()))
            .chain([
                ("tolled/one".to_owned(), paid()),
                ("tolled/two".to_owned(), paid()),
            ])
            .collect(),
        plans: BTreeMap::from([
            ("acme".to_owned(), Billing::default()),
            ("tolled".to_owned(), paid()),
        ]),
        unread: BTreeSet::new(),
    }
}

/// What the daemon merges from the layers.
fn merged(user: Option<&str>, fleet: Option<&Value>) -> (Value, BTreeMap<String, Layer>) {
    let schema = Schema::new(crate::managed_settings::emitted_schema().clone()).unwrap();
    let layers: Vec<_> = fleet
        .map(|fleet| LayerValue::new(Layer::Fleet, fleet.clone()))
        .into_iter()
        .chain(user.map(|text| {
            LayerValue::new(
                Layer::User,
                crate::managed_settings::parse_layer_document(text).unwrap(),
            )
        }))
        .collect();
    let tuple = schema
        .review_tuple(&layers, &ValidationContext::new(MODULE, None))
        .unwrap();
    (tuple.effective, tuple.sources)
}

fn user_layer(text: Option<&str>) -> ConfigLayerSnapshot {
    ConfigLayerSnapshot::file(
        MODULE,
        ConfigLayer::User,
        "/isolated/striatum.jsonc",
        text.map(|text| text.as_bytes().to_vec()),
    )
}

pub(crate) fn view(generation: u64, user: Option<&str>, fleet: Option<&Value>) -> ConfigView {
    let (effective, sources) = merged(user, fleet);
    let mut layers = vec![user_layer(user)];
    if let Some(fleet) = fleet {
        let mut layer = ConfigLayerSnapshot::file(
            MODULE,
            ConfigLayer::from("fleet".to_owned()),
            "",
            Some(fleet.to_string().into_bytes()),
        );
        layer.path = None;
        layers.insert(0, layer);
    }
    ConfigView::new(generation, effective, sources, layers, ConfigStatus::Active)
}

pub(super) fn saved_layers(user: Option<&str>, fleet: Option<&Value>) -> Arc<Saved> {
    let view = view(7, user, fleet);
    let config = compile_unpublished(&view.effective).unwrap();
    Arc::new(Saved::new(MODULE, &view, Arc::new(config)).unwrap())
}

pub(super) fn saved(user: &str) -> Arc<Saved> {
    saved_layers(Some(user), None)
}

pub(super) fn draft(user: &str) -> Draft {
    Draft::unedited(&saved(user))
}

/// Edit the saved text with the functions the daemon's plan uses, put it
/// through routing's own `config.review`, and compile what the daemon would
/// deliver. Nothing here reads the draft's own result.
pub(super) fn delivered(text: Option<&str>, fleet: Option<&Value>, edits: &[Edit]) -> LiveConfig {
    let mut text = text.unwrap_or("{}").to_owned();
    for edit in edits {
        let keys: Vec<String> = edit.path[1..]
            .split('/')
            .map(|key| key.replace("~1", "/").replace("~0", "~"))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match (&edit.set, edit.remove) {
            (Some(value), None) => subc_jsonc::set_member(&mut text, &keys, value).unwrap(),
            (None, Some(true)) => assert!(
                subc_jsonc::remove_member(&mut text, &keys).unwrap(),
                "{} removes nothing",
                edit.path
            ),
            _ => panic!("not an edit: {edit:?}"),
        }
    }
    static SCHEMA: std::sync::OnceLock<Schema> = std::sync::OnceLock::new();
    let schema = SCHEMA
        .get_or_init(|| Schema::new(crate::managed_settings::emitted_schema().clone()).unwrap());
    crate::managed_settings::review_layers(
        schema,
        MODULE,
        ConfigReviewRequest::new(7, vec![user_layer(Some(&text))], None),
    )
    .unwrap_or_else(|refusal| panic!("{refusal:?}\n{text}"));
    let layers: Vec<_> = fleet
        .map(|fleet| LayerValue::new(Layer::Fleet, fleet.clone()))
        .into_iter()
        .chain([LayerValue::new(
            Layer::User,
            crate::managed_settings::parse_layer_document(&text).unwrap(),
        )])
        .collect();
    let tuple = schema
        .review_tuple(&layers, &ValidationContext::new(MODULE, None))
        .unwrap();
    compile_unpublished(&tuple.effective).unwrap()
}

/// A state read through the call selection uses. A plan is read through a
/// model of it that no setting names.
pub(super) fn selected(
    config: &LiveConfig,
    subjects: &Subjects,
    target: &Target,
    task: &str,
) -> CellState {
    let (route, billing) = match target {
        Target::Model(model) => (model.clone(), subjects.models.get(model)),
        Target::Plan(plan) => (format!("{plan}/unnamed"), subjects.plans.get(plan)),
    };
    let billing = billing.cloned().unwrap_or_default();
    let allowed = |pinned| {
        if striatum_store::is_classification(task) {
            // Decision models are chosen without the rule for paid use.
            return config.route_allowed(task, &route, pinned);
        }
        config.route_allowed_on_plane(
            task,
            &route,
            pinned,
            billing.plane.as_ref(),
            billing.key_plan_covered,
        )
    };
    match (allowed(true), allowed(false)) {
        (false, _) => CellState::Never,
        (true, true) => CellState::Automatic,
        (true, false) => CellState::Named,
    }
}

pub(super) fn change(value: Value) -> Change {
    Change::parse(value).unwrap()
}

/// The edits as `path: value`, with a removal as `null`. Null is never a
/// valid settings value.
pub(super) fn edits(draft: &Draft) -> Value {
    draft
        .edits()
        .iter()
        .map(|edit| (edit.path.clone(), edit.set.clone().unwrap_or(Value::Null)))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

pub(super) fn reason(result: Result<Draft, Refusal>) -> ChangeProblem {
    match result {
        Err(Refusal::InvalidChange { reason, .. }) => reason,
        Err(other) => panic!("another refusal: {other:?}"),
        Ok(draft) => panic!("not refused: {}", edits(&draft)),
    }
}

pub(crate) fn set_edit(path: &str, value: Value) -> Edit {
    serde_json::from_value(
        json!({"module_id": MODULE, "layer": "user", "path": path, "set": value}),
    )
    .unwrap()
}
