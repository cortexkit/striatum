//! The settings one request runs under, from its first question to its answer.

use std::{path::Path, sync::Arc};

use crate::config_overrides::{live_config, LiveConfig};

/// Read once when a request starts and handed to everything that works on it.
/// New settings can be saved while the request waits for its project's settings
/// or for the Spending Tracker; reading them again would then mix two versions
/// in one answer.
#[derive(Clone)]
pub(crate) struct RequestSettings {
    path: Arc<Path>,
    config: Arc<LiveConfig>,
}

impl RequestSettings {
    pub(crate) fn read(path: &Path) -> Self {
        Self {
            path: path.into(),
            config: live_config(path),
        }
    }

    pub(crate) fn config(&self) -> &Arc<LiveConfig> {
        &self.config
    }

    /// Names the settings where a project's settings, the store's catalog or a
    /// draft of the settings page belong to them.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// The settings that apply now, when they are no longer these.
    pub(crate) fn replaced(&self) -> Option<Self> {
        let config = live_config(&self.path);
        (!Arc::ptr_eq(&config, &self.config)).then(|| Self {
            path: Arc::clone(&self.path),
            config,
        })
    }
}
