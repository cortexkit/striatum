use std::sync::Arc;

use cortexkit_role_routing::limits::ResolvedLimits;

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
        self.resolve_catalog(provider, model, consumer, |provider, model| {
            classes.map_or((None, None), |classes| {
                classes.catalog_limits_for_account(provider, model, method)
            })
        })
    }

    pub(super) fn resolve_catalog(
        &self,
        provider: &str,
        model: &str,
        consumer: Option<&str>,
        catalog: impl FnOnce(&str, &str) -> (Option<u64>, Option<u64>),
    ) -> ResolvedLimits {
        let provider = normalize(provider);
        let model = normalize(model);
        let (context, output) = catalog(&provider, &model);
        // Account requests have no consumer field. Without a bound selection,
        // resolve only the rules that do not name a workload.
        self.user
            .model_limits()
            .resolve(
                &provider,
                &model,
                context,
                output,
                consumer.unwrap_or_default(),
                self.alfonso.as_deref(),
                self.scoped.as_deref(),
            )
            .into()
    }
}
