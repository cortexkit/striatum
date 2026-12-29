use striatum_core::ModelFact;

use super::{ClassContext, RouteClass};

impl ClassContext {
    /// Logins that can serve this route within a plan. Allowance and other
    /// admission checks still apply to each login.
    pub(crate) fn nothing_extra_class(
        &self,
        fact: &ModelFact,
        priced_per_token: bool,
    ) -> RouteClass<'_> {
        if priced_per_token || self.media_route {
            return RouteClass {
                rows: Vec::new(),
                subscription: false,
            };
        }

        let rows = self.credentials.listed_credentials();
        let continuation = self
            .continuation_credential
            .as_deref()
            .map(|id| self.method(id));
        // The ordinary class drops plan logins during metered fallback. Use the
        // serving index so even an exhausted plan login remains visible.
        let rows: Vec<_> = self
            .serving_index
            .fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            )
            .selection
            .iter()
            .filter_map(|serving| {
                let row = &rows[serving.index];
                if !serving.covered
                    || continuation.is_some_and(|method| {
                        method == "unknown" || row.auth_method.as_deref() != Some(method)
                    })
                {
                    return None;
                }
                // A subscription mark may remove coverage but can't prove who
                // pays. Use the Vault's credential type to identify sign-ins:
                // different auth methods can belong to the same type.
                let covered = if serving.metered {
                    crate::plan_coverage::key_plan_covered(row)
                } else {
                    row.credential_type == "oauth"
                };
                covered.then_some(row)
            })
            .collect();
        RouteClass {
            subscription: !rows.is_empty(),
            rows,
        }
    }
}

#[cfg(test)]
#[path = "coverage_identity_tests.rs"]
mod tests;
