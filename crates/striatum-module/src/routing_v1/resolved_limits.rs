use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use cortexkit_role_routing::limits::ResolvedLimits;
use striatum_store::V1Decision;

use super::Caller;
use crate::account_selection::{normalize, ClassContext};
use crate::config_overrides::{LiveConfig, ModelLimits};

/// Settings at the start of the account request, shared by admission and any
/// writer retry. The caller supplies the catalog facts when resolving an answer.
#[derive(Clone)]
pub(crate) struct AccountLimits {
    user: Arc<LiveConfig>,
    scoped: Option<Arc<ModelLimits>>,
    alfonso: Option<String>,
}

impl AccountLimits {
    pub(super) fn new(
        user: Arc<LiveConfig>,
        scoped: Option<Arc<ModelLimits>>,
        caller: &Caller,
    ) -> Self {
        Self {
            user,
            scoped,
            alfonso: caller.attributed_alfonso().map(str::to_owned),
        }
    }

    pub(crate) fn resolve(
        &self,
        classes: Option<&ClassContext>,
        provider: &str,
        model: &str,
        method: &str,
        consumer: Option<&str>,
    ) -> ResolvedLimits {
        let provider = normalize(provider);
        let model = classes.map_or(model.trim(), |classes| {
            classes.catalog_spelling(&provider, model)
        });
        let (context, output) = classes.map_or((None, None), |classes| {
            classes.catalog_limits_for_account(&provider, model, method)
        });
        // Account requests have no consumer field. Without a bound selection,
        // resolve only the rules that do not name a workload.
        self.user
            .model_limits()
            .resolve(
                &provider,
                model,
                context,
                output,
                consumer.unwrap_or_default(),
                self.alfonso.as_deref(),
                self.scoped.as_deref(),
            )
            .into()
    }
}

pub(super) async fn project_model_limits(
    path: &Path,
    project: Option<&str>,
) -> Option<Arc<ModelLimits>> {
    crate::managed_settings::project_view(path, project?)
        .await
        .map(|view| view.model_limits.clone())
}

#[derive(Clone)]
pub(crate) struct CallerBearingLimits {
    limits: AccountLimits,
    inherit_project_from_selection: Option<PathBuf>,
    runner: Option<String>,
}

impl CallerBearingLimits {
    pub(crate) fn under(&self, user: &Arc<LiveConfig>) -> Self {
        let mut current = self.clone();
        current.limits.user = Arc::clone(user);
        current
    }

    pub(crate) async fn new(user: Arc<LiveConfig>, path: &Path, caller: &Caller) -> Self {
        let project = caller.stamped_project();
        let scoped = project_model_limits(path, project).await;
        Self {
            limits: AccountLimits::new(user, scoped, caller),
            inherit_project_from_selection: project.is_none().then(|| path.to_owned()),
            runner: caller.attested_module().map(str::to_owned),
        }
    }

    pub(crate) fn bind(
        &self,
        selection: Option<&V1Decision>,
        provider: &str,
        model: &str,
    ) -> Option<AdmissionLimits> {
        let selection = selection.filter(|selection| {
            self.runner.as_deref() == Some(selection.runner_module.as_str())
                && super::accounts::same_name(provider, &selection.provider)
                && model == selection.model
        });
        let mut limits = self.limits.clone();
        if let Some((path, project)) = self
            .inherit_project_from_selection
            .as_ref()
            .zip(selection.and_then(|selection| selection.project_id.as_deref()))
        {
            // The allocator already read the selection to prepare the roster.
            // Use the project view routing last saw, or omit limits rather
            // than send caps calculated without the applicable project rules.
            let Some(view) = crate::managed_settings::cached_project_view(path, project) else {
                log_missing_project_view(project);
                return None;
            };
            limits.scoped = Some(view.model_limits.clone());
        }
        Some(AdmissionLimits {
            limits,
            consumer: selection.map(|selection| selection.consumer.clone()),
        })
    }
}

#[derive(Clone)]
pub(crate) struct AdmissionLimits {
    pub(crate) limits: AccountLimits,
    pub(crate) consumer: Option<String>,
}

impl AdmissionLimits {
    pub(crate) fn resolve(
        &self,
        classes: Option<&ClassContext>,
        provider: &str,
        model: &str,
        method: &str,
    ) -> ResolvedLimits {
        self.limits
            .resolve(classes, provider, model, method, self.consumer.as_deref())
    }
}

fn log_missing_project_view(project: &str) {
    static LOGGED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);
    if LOGGED.lock().unwrap().insert(project.to_owned()) {
        crate::info_operator(format!(
            "[routing] omitting account limits for project {project:?}: no cached project settings"
        ));
    }
}

pub(crate) fn recorded_limits(
    reply: &serde_json::Value,
) -> Result<Option<ResolvedLimits>, serde_json::Error> {
    reply
        .get("limits")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
}
