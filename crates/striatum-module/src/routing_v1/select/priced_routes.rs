//! Every route with the billing, accounts and runners selection sees, for a
//! screen that shows more than one task.

use super::*;
use crate::account_selection::{ClassContext, Sweep};
use crate::routing_v1::runners::{Registry, RunnerPolicies};
use striatum_core::billing::{plan_pays, RouteBilling};

pub(in crate::routing_v1) struct PricedRoute {
    pub fact: ModelFact,
    pub billing: RouteBilling,
    /// A key or gateway that serves it is covered by a plan (see
    /// [`crate::plan_coverage`]).
    pub key_plan_covered: bool,
    /// A runner that starts chat work can use it with a sign-in or key here, or
    /// needs neither.
    pub served: bool,
    /// The same for the runner of decision tasks.
    pub served_for_decisions: bool,
    pub keyless: bool,
    /// It costs nothing, see [`crate::plan_coverage::free_routes`].
    pub free: bool,
}

pub(in crate::routing_v1) struct PricedRoutes {
    pub routes: Vec<PricedRoute>,
    pub classes: ClassContext,
}

impl RequestInputs {
    /// Price every route the way a selection for an ordinary task does.
    pub(in crate::routing_v1) fn priced_routes(
        &self,
        deps: &Deps<'_>,
        accounts: &Sweep,
    ) -> Result<PricedRoutes, Refusal> {
        let crate::PreparedSelectionInputs {
            catalog_snapshot,
            now,
            mut facts,
            mut snapshot,
            quota_signal_json,
        } = self.prepare_for_sweep(deps, Some(accounts), None)?;
        let priced = crate::select::price_selection_inputs_for_sweep(
            &mut facts,
            &mut snapshot,
            quota_signal_json,
            &SelectionPolicySources {
                live_config: &self.live_config,
                operator_config: &self.operator_config,
                operator_config_path: deps.settings.path(),
                catalog_targets: &self.catalog_targets,
            },
            &catalog_snapshot,
            deps.store,
            deps.broca_credentials,
            true,
            false,
            false,
            Some(accounts),
        )
        .map_err(store_refusal)?;
        let classes = priced
            .classes
            .ok_or_else(|| store_refusal("the accounts could not be read"))?;
        let policy = crate::config_policy::ConsumerPolicy::default();
        let (config, credentials) = (&self.operator_config, &classes.credentials);
        let chat = Registry::build_for_task(
            RunnerPolicies::for_consumer(config, &policy),
            credentials,
            &facts,
            now as u64,
            None,
            &cortexkit_role_routing::select::Requirements::iq(0),
        );
        // Decision tasks run on the module that asks. A settings client can't ask
        // on its behalf, so name it, as the choices for an order do.
        let decisions = Registry::classifier_for_consumer(
            crate::legacy_wire::BROCA,
            config,
            &policy,
            credentials,
            &facts,
            now as u64,
        );
        let runners = [chat.task_policies(), decisions.task_policies()];
        let served =
            |registry: &Registry, runners: &[RunnerPolicy], route: striatum_core::RouteId<&str>| {
                runners.iter().any(|runner| registry.can_run(runner, route))
            };
        let keyless = keyless::routes(&facts, &chat, &runners[0], None, |runner, route| {
            chat.can_run(runner, route)
        });
        let covered = crate::plan_coverage::key_plan_covered_routes(
            credentials,
            &facts,
            &self.catalog_targets,
            None,
        );
        let free = crate::plan_coverage::free_routes(&facts, &keyless, |fact| {
            plan_pays(
                fact.billing_plane.as_ref(),
                classes.class(fact, false).subscription,
            )
        });
        let routes = facts
            .into_iter()
            .map(|mut fact| {
                let route = fact.route_id();
                let keyless =
                    keyless.contains(&route as &dyn striatum_core::model_identity::RouteLookup);
                let class = classes.class(&fact, false);
                let signed_in = !class.rows.is_empty();
                let billing = if keyless {
                    RouteBilling::Free
                } else {
                    RouteBilling::from_priced_fact(
                        &fact,
                        plan_pays(fact.billing_plane.as_ref(), class.subscription),
                    )
                };
                let key_plan_covered = covered.contains_exact(route)
                    && !(keyless && self.catalog_targets.contains_key(&fact.provider_id));
                let served = [
                    keyless || (signed_in && served(&chat, &runners[0], route)),
                    served(&decisions, &runners[1], route),
                ];
                let free = free.contains(&route as &dyn striatum_core::model_identity::RouteLookup);
                if keyless {
                    // Without a login there is no account to bill.
                    fact.billing_plane = None;
                }
                PricedRoute {
                    billing,
                    key_plan_covered,
                    served: served[0],
                    served_for_decisions: served[1],
                    keyless,
                    free,
                    fact,
                }
            })
            .collect();
        Ok(PricedRoutes { routes, classes })
    }
}
