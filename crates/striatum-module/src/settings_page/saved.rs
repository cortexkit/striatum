//! The user settings that apply now, as the daemon last delivered them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{json, Value};
use subc_client_rs::config::ConfigView;

use super::{Base, Refusal};
use crate::config_overrides::{self, LiveConfig};
use crate::managed_settings::{parse_layer_document, problem};

/// One applied global settings view, with what a draft needs of it.
pub(crate) struct Saved {
    pub(super) module_id: String,
    pub(super) base: Base,
    /// The user file's text, or `None` when there is no file.
    pub(super) text: Option<String>,
    pub(super) user: Value,
    /// Values set for all computers, below this computer's own settings.
    pub(super) fleet: Option<Value>,
    pub(super) effective: Value,
    pub(super) config: Arc<LiveConfig>,
}

impl Saved {
    /// `config` is the snapshot compiled from this same view.
    pub(super) fn new(
        module_id: &str,
        view: &ConfigView,
        config: Arc<LiveConfig>,
    ) -> Result<Self, String> {
        // Match the wire names: a layer this build has no variant for still
        // has one, and layers with other names are ignored.
        let layer = |name: &str| {
            view.layers.iter().find(|layer| {
                layer.layer.as_str() == name
                    && layer.module_id == module_id
                    && layer.project_id.is_none()
                    && layer.workspace_id.is_none()
            })
        };
        let text = |name: &str| {
            layer(name)
                .and_then(|layer| layer.bytes.clone())
                .map(String::from_utf8)
                .transpose()
                .map_err(|error| format!("{name} settings: {error}"))
        };
        let user_text = text("user")?;
        let user = match &user_text {
            Some(text) => parse_layer_document(text)?,
            None => json!({}),
        };
        let fleet = text("fleet")?
            .map(|text| parse_layer_document(&text))
            .transpose()?;
        if !user.is_object() || fleet.as_ref().is_some_and(|fleet| !fleet.is_object()) {
            return Err("a settings layer is not an object".into());
        }
        Ok(Self {
            module_id: module_id.into(),
            base: Base {
                generation: view.generation,
                digest: layer("user")
                    .and_then(|layer| layer.digest.as_ref())
                    .map(|digest| digest.as_str().to_owned()),
            },
            text: user_text,
            user,
            fleet,
            effective: view.effective.clone(),
            config,
        })
    }

    /// Whether this computer takes the whole top-level setting `key` from the
    /// value set for all computers, given its own settings `user`. The daemon
    /// uses one or the other, never a mix, and an own empty object counts.
    pub(super) fn from_fleet(&self, user: &Value, key: &str) -> bool {
        user.get(key).is_none() && self.in_fleet(key)
    }

    pub(super) fn in_fleet(&self, key: &str) -> bool {
        self.fleet
            .as_ref()
            .is_some_and(|fleet| fleet.get(key).is_some())
    }
}

/// The applied view by settings path, or `None` when routing's settings can't
/// be edited from the page.
type Views = HashMap<PathBuf, Option<Arc<Saved>>>;

fn views() -> &'static Mutex<Views> {
    static VIEWS: OnceLock<Mutex<Views>> = OnceLock::new();
    VIEWS.get_or_init(Default::default)
}

/// Remember an applied view as the base for drafts. Call it only after the
/// view's settings went live, so a draft never starts from refused settings.
pub(crate) fn hold(path: &Path, module_id: &str, view: &ConfigView) {
    let saved = Saved::new(module_id, view, config_overrides::live_config(path))
        .map(Arc::new)
        // The older view no longer describes the settings that apply.
        .inspect_err(|error| {
            tracing::warn!(%error, "the applied routing settings can't be edited from the settings page");
        })
        .ok();
    views().lock().unwrap().insert(path.into(), saved);
}

/// Routing reads its settings from the file, because the daemon doesn't manage
/// them on this connection. No view will come, so waiting for one is pointless.
pub(crate) fn hold_nothing(path: &Path) {
    views().lock().unwrap().insert(path.into(), None);
}

/// The settings a draft starts from, or why there are none.
pub(crate) fn held(path: &Path) -> Result<Arc<Saved>, Refusal> {
    match views().lock().unwrap().get(path) {
        Some(Some(saved)) => Ok(Arc::clone(saved)),
        Some(None) => Err(Refusal::NotEditable),
        None => Err(match problem(path) {
            Some(problem) => Refusal::SettingsNotUsable(problem),
            None => Refusal::NotReady,
        }),
    }
}
