//! A list of edits applied to the saved user settings.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Map, Value};
use subc_client_rs::config::{Layer, LayerValue, Schema, ValidationContext};

use super::saved::Saved;
use super::{Base, EditProblem, Refusal};
use crate::config_overrides::{self, LiveConfig};
use crate::managed_settings::{emitted_schema, parse_layer_document};

/// One edit as the daemon's `config.plan` takes it. A value of the wrong shape
/// is kept, so the refusal can say what is wrong with the edit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Edit {
    pub module_id: String,
    pub layer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub path: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub set: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remove: Option<bool>,
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// Settings compiled from a user document that was not saved.
pub(super) struct Compiled {
    pub effective: Value,
    pub config: LiveConfig,
}

/// The saved settings with a complete, checked list of edits on top.
#[derive(Clone)]
pub(crate) struct Draft {
    pub(super) saved: Arc<Saved>,
    edits: Vec<Edit>,
    pub(super) user: Value,
    pub(super) effective: Value,
    config: Arc<LiveConfig>,
    /// The plans that this request's quick setup kept at 0 although a share was
    /// asked for. No edit says so, so the draft has to.
    pub(super) kept_at_zero: BTreeSet<String>,
}

impl Draft {
    pub(crate) fn saved(&self) -> Self {
        Self::unedited(&self.saved)
    }

    /// The saved settings without edits.
    pub(crate) fn unedited(saved: &Arc<Saved>) -> Self {
        Self {
            saved: Arc::clone(saved),
            edits: Vec::new(),
            user: saved.user.clone(),
            effective: saved.effective.clone(),
            config: Arc::clone(&saved.config),
            kept_at_zero: BTreeSet::new(),
        }
    }

    /// The saved settings with the edits a request carries.
    pub(crate) fn open(saved: &Arc<Saved>, base: &Base, edits: &[Edit]) -> Result<Self, Refusal> {
        // An install that isn't stamped keeps generation 0, so there only the
        // digest tells two versions of the file apart.
        if *base != saved.base {
            return Err(Refusal::SettingsChanged {
                base: saved.base.clone(),
            });
        }
        check_envelopes(&saved.module_id, edits)?;
        let text = apply(saved.text.as_deref(), edits)?;
        let user = match &text {
            Some(text) => parse_layer_document(text).map_err(|error| not_editable("", error))?,
            None => json!({}),
        };
        Self::with_user(saved, edits, user)
    }

    /// The draft whose user settings are `user`. `kept` holds the edits it
    /// grew from: one that covers more than a single setting keeps its path.
    pub(super) fn with_user(
        saved: &Arc<Saved>,
        kept: &[Edit],
        user: Value,
    ) -> Result<Self, Refusal> {
        let kept: BTreeMap<&str, &Edit> =
            kept.iter().map(|edit| (edit.path.as_str(), edit)).collect();
        let mut edits = Vec::new();
        for (path, value) in difference(&saved.user, &user, &kept) {
            edits.push(Edit {
                module_id: saved.module_id.clone(),
                layer: "user".into(),
                workspace_id: None,
                project_id: None,
                path,
                remove: value.is_none().then_some(true),
                set: value,
            });
        }
        edits.sort_by(|a, b| a.path.cmp(&b.path));
        if edits.is_empty() {
            return Ok(Self::unedited(saved));
        }
        // The daemon edits the file's text. Do the same, so what is checked
        // here is the text it will review.
        let text = apply(saved.text.as_deref(), &edits)?.expect("an edited file has text");
        let edited = parse_layer_document(&text).map_err(|error| not_editable("", error))?;
        if !same(&edited, &user) {
            return Err(not_editable(
                "",
                "the edits don't produce the wanted settings".into(),
            ));
        }
        let compiled = review(saved, &edited, Some(&text)).map_err(|(path, reasons)| {
            Refusal::InvalidEdits {
                reason: EditProblem::SettingsRefused,
                path,
                reasons,
            }
        })?;
        Ok(Self {
            saved: Arc::clone(saved),
            edits,
            user: edited,
            effective: compiled.effective,
            config: Arc::new(compiled.config),
            kept_at_zero: BTreeSet::new(),
        })
    }

    pub(crate) fn base(&self) -> &Base {
        &self.saved.base
    }

    /// The complete edits, sorted by path: ready for `config.plan`, and empty
    /// when nothing differs from the saved settings.
    pub(crate) fn edits(&self) -> &[Edit] {
        &self.edits
    }

    /// Whether there is anything to say about this draft: it differs from the
    /// saved settings, or it left out something that was asked for.
    pub(crate) fn has_changes(&self) -> bool {
        !self.edits.is_empty() || !self.kept_at_zero.is_empty()
    }

    /// The settings as they would apply, for evaluation only.
    pub(crate) fn config(&self) -> &Arc<LiveConfig> {
        &self.config
    }

    /// Whether the top-level setting `key` comes from the value set for all
    /// computers.
    pub(super) fn from_fleet(&self, key: &str) -> bool {
        self.saved.from_fleet(&self.user, key)
    }
}

fn not_editable(path: &str, reason: String) -> Refusal {
    Refusal::InvalidEdits {
        reason: EditProblem::NotEditable,
        path: path.into(),
        reasons: vec![reason],
    }
}

fn check_envelopes(module_id: &str, edits: &[Edit]) -> Result<(), Refusal> {
    let refuse = |edit: &Edit, reason| {
        Err(Refusal::InvalidEdits {
            reason,
            path: edit.path.clone(),
            reasons: Vec::new(),
        })
    };
    let mut paths = BTreeSet::new();
    for edit in edits {
        if edit.module_id != module_id {
            return refuse(edit, EditProblem::WrongModule);
        }
        if edit.layer != "user" || edit.workspace_id.is_some() || edit.project_id.is_some() {
            return refuse(edit, EditProblem::WrongScope);
        }
        if !matches!(
            (&edit.set, edit.remove),
            (Some(_), None) | (None, Some(true))
        ) {
            return refuse(edit, EditProblem::WrongAction);
        }
        let Some(keys) = keys(&edit.path) else {
            return refuse(edit, EditProblem::InvalidPath);
        };
        if !paths.insert(keys) {
            return refuse(edit, EditProblem::OverlappingPaths);
        }
    }
    // Sorted by key, a path comes directly before the paths it contains.
    for (outer, inner) in paths.iter().zip(paths.iter().skip(1)) {
        if inner.starts_with(outer) {
            return Err(Refusal::InvalidEdits {
                reason: EditProblem::OverlappingPaths,
                path: path(inner),
                reasons: Vec::new(),
            });
        }
    }
    Ok(())
}

/// The object keys a JSON pointer names. The whole document has no key, and an
/// invalid escape makes the pointer invalid.
pub(super) fn keys(pointer: &str) -> Option<Vec<String>> {
    pointer
        .strip_prefix('/')?
        .split('/')
        .map(|part| {
            let mut key = String::new();
            let mut rest = part.chars();
            while let Some(character) = rest.next() {
                key.push(match character {
                    '~' => match rest.next() {
                        Some('0') => '~',
                        Some('1') => '/',
                        _ => return None,
                    },
                    character => character,
                });
            }
            Some(key)
        })
        .collect()
}

pub(super) fn path<S: AsRef<str>>(keys: &[S]) -> String {
    keys.iter().fold(String::new(), |path, key| {
        config_overrides::settings_shape::pointer(&path, key.as_ref())
    })
}

/// Apply edits to the user file's text as the daemon's plan does.
fn apply(text: Option<&str>, edits: &[Edit]) -> Result<Option<String>, Refusal> {
    if edits.is_empty() {
        return Ok(text.map(str::to_owned));
    }
    let mut text = text.unwrap_or("{}").to_owned();
    for edit in edits {
        let keys = keys(&edit.path).ok_or_else(|| Refusal::InvalidEdits {
            reason: EditProblem::InvalidPath,
            path: edit.path.clone(),
            reasons: Vec::new(),
        })?;
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match &edit.set {
            Some(value) => subc_jsonc::set_member(&mut text, &keys, value),
            None => subc_jsonc::remove_member(&mut text, &keys).map(|_| ()),
        }
        .map_err(|error| not_editable(&edit.path, error))?;
    }
    Ok(Some(text))
}

/// Check a user document the way `config.review` checks a candidate file, and
/// compile the settings that would apply. `text` is the document as written.
pub(super) fn review(
    saved: &Saved,
    user: &Value,
    text: Option<&str>,
) -> Result<Compiled, (String, Vec<String>)> {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    let schema = SCHEMA.get_or_init(|| {
        Schema::new(emitted_schema().clone()).expect("the declared settings schema is valid")
    });
    let layers: Vec<LayerValue> = saved
        .fleet
        .iter()
        .map(|fleet| LayerValue::new(Layer::Fleet, fleet.clone()))
        .chain([LayerValue::new(Layer::User, user.clone())])
        .collect();
    let tuple = schema
        .review_tuple(
            &layers,
            &ValidationContext::new(saved.module_id.as_str(), None),
        )
        .map_err(|error| (error.path.clone(), vec![error.to_string()]))?;
    let refused = |reason: String| (String::new(), vec![reason]);
    if let Some(text) = text {
        // Repeated keys don't survive decoding, so read the text as well.
        config_overrides::validate_review_document(text)
            .map_err(|(mut paths, reason)| (paths.pop().unwrap_or_default(), vec![reason]))?;
    }
    let config = config_overrides::compile_unpublished(&tuple.effective).map_err(refused)?;
    Ok(Compiled {
        effective: tuple.effective,
        config,
    })
}

/// Whether two values set the same thing: `14` and `14.0` do.
pub(super) fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a == b || a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, value)| b.get(key).is_some_and(|other| same(value, other)))
        }
        (a, b) => a == b,
    }
}

/// The edits that turn `old` into `new`, each at the path of one setting. The
/// paths in `kept` stay whole, so an edit made elsewhere comes back as one edit
/// that also holds what was changed inside it.
pub(super) fn difference(
    old: &Value,
    new: &Value,
    kept: &BTreeMap<&str, &Edit>,
) -> Vec<(String, Option<Value>)> {
    let mut found = Vec::new();
    compare(Some(old), Some(new), &mut Vec::new(), kept, &mut found);
    found
}

fn compare(
    old: Option<&Value>,
    new: Option<&Value>,
    at: &mut Vec<String>,
    kept: &BTreeMap<&str, &Edit>,
    found: &mut Vec<(String, Option<Value>)>,
) {
    if match (old, new) {
        (Some(old), Some(new)) => same(old, new),
        (old, new) => old.is_none() && new.is_none(),
    } {
        return;
    }
    let pointer = path(at);
    let Some(new) = new else {
        found.push((pointer, None));
        return;
    };
    let empty = Map::new();
    let members = match (old, new) {
        (Some(Value::Object(old)), Value::Object(new)) => Some((old, new)),
        (None, Value::Object(new)) if !new.is_empty() => Some((&empty, new)),
        _ => None,
    };
    // The page itself removes an entry when its last field goes. Adding a field
    // again must not depend on that removal, so such an entry is compared field
    // by field like any other.
    let whole = kept
        .get(pointer.as_str())
        .is_some_and(|edit| edit.set.is_some() || !old.is_some_and(|old| page_only(at, old)));
    match members {
        Some((old, new)) if !whole => {
            let names: BTreeSet<&String> = old.keys().chain(new.keys()).collect();
            for name in names {
                at.push(name.clone());
                compare(old.get(name), new.get(name), at, kept, found);
                at.pop();
            }
        }
        _ => found.push((pointer, Some(new.clone()))),
    }
}

/// Whether every setting in `value` is one the page changes.
fn page_only(at: &mut Vec<String>, value: &Value) -> bool {
    if is_page_field(at) {
        return true;
    }
    match value {
        Value::Object(members) if !members.is_empty() => members.iter().all(|(name, member)| {
            at.push(name.clone());
            let only = page_only(at, member);
            at.pop();
            only
        }),
        _ => false,
    }
}

/// Whether the page changes the setting at these keys itself. Everything else
/// in a draft comes from the Advanced tab.
pub(super) fn is_page_field(keys: &[String]) -> bool {
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    match keys[..] {
        ["quality_at_100" | "paid_keys"] => true,
        ["models" | "providers", _, field] if super::rules::is_rule_field(field) => true,
        ["providers", _, "keep_free_percent"] => true,
        ["accounts", field] | ["providers", _, "accounts", field] => {
            matches!(field, "strategy" | "order")
        }
        ["consumers", _, field] => {
            matches!(field, "mode" | "ladder" | "below_bar" | "service_tier")
        }
        ["panels", _, "top_k"] => true,
        _ => false,
    }
}
