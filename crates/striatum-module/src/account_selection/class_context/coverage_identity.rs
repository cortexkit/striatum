use striatum_core::ModelFact;

use super::{ClassContext, RouteClass};

impl ClassContext {
    pub(in crate::account_selection) fn nothing_extra_allocation_class(
        &self,
        fact: &ModelFact,
        priced_per_token: bool,
    ) -> RouteClass<'_> {
        let mut class = self.nothing_extra_class(fact, priced_per_token);
        if priced_per_token || self.media_route {
            return class;
        }
        let key = fact.route_id().capacity().legacy_capacity_key();
        let borrowed = self.catalog.targets.contains_key(&fact.provider_id);
        let specs = &self.config.compiled_routing_policy().subscription;
        let method = self
            .continuation_credential
            .as_deref()
            .map(|id| self.method(id));
        // The serving index only contains active rows. Include a signed-out
        // plan login in allocator diagnostics so a metered credential cannot
        // hide the need to sign in again. The plan login still needs reauth.
        class
            .rows
            .extend(self.credentials.listed_credentials().iter().filter(|row| {
                if row.state == "active"
                    || method
                        .is_some_and(|id| id == "unknown" || row.auth_method.as_deref() != Some(id))
                    || !crate::plan_coverage::row_plan_covered(specs, &key, row, borrowed)
                    || (!crate::plan_coverage::key_plan_covered(row)
                        && (row.credential_type != "oauth"
                            || row
                                .auth_method
                                .as_deref()
                                .is_some_and(striatum_core::billing::is_api_metered_auth_method)))
                {
                    return false;
                }
                let mut active = (*row).clone();
                active.state = "active".into();
                crate::broca_credentials::credential_serves_fact(
                    &active,
                    fact,
                    &self.catalog.auth,
                    &self.credentials,
                )
            }));
        class.subscription = !class.rows.is_empty();
        class
    }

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
