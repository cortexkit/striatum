//! Say in a refused job that a paid key is waiting for a person's decision.

use striatum_core::billing::{plan_pays, RouteBilling};

use super::*;
use crate::settings_page::{waits_for_answer, Billing};

impl Selection<'_> {
    /// Name the plans whose key could take this job if the person allowed it,
    /// in the detail and in one more sentence of the message.
    pub(super) fn with_paid_choice(
        &self,
        mut refusal: Refusal,
    ) -> (Refusal, Option<cortexkit_causes::Cause>) {
        let (mut plans, otherwise_usable) = self.undecided_paid_plans();
        // A yes wouldn't help a key whose last credit is withheld.
        let withheld: Vec<_> = plans
            .iter()
            .filter(|plan| self.any_model_of(plan, purchased_credit::is_withheld))
            .copied()
            .collect();
        plans.retain(|plan| !withheld.contains(plan));
        if plans.is_empty() {
            let refusal = match withheld.first() {
                Some(plan) if refusal.wait_until_ms().is_none() => {
                    let unread = self.any_model_of(plan, purchased_credit::is_unread);
                    purchased_credit::name_setting(refusal, plan, unread)
                }
                _ => refusal,
            };
            return (refusal, None);
        }
        let named: Vec<String> = plans.iter().map(|plan| format!("\"{plan}\"")).collect();
        let sentence = if named.len() == 1 {
            format!(
                "The pay-per-use key for {} could take this job, but it is used only when a model is named",
                named[0]
            )
        } else {
            format!(
                "The pay-per-use keys for {} could take this job, but they are used only when a model is named",
                named.join(", ")
            )
        };
        let stop = if refusal.message.ends_with('.') {
            ""
        } else {
            "."
        };
        refusal.message = format!(
            "{}{stop} {sentence}; this can be allowed in the AI Model Routing settings.",
            refusal.message
        );
        let mut causes_for = plans.intersection(&otherwise_usable);
        let cause = causes_for.next().and_then(|provider| {
            let provider = causes_for.next().is_none().then_some(*provider);
            crate::causes::selection::for_provider(
                &crate::causes::selection::PAID_NOT_ALLOWED,
                provider,
            )
        });
        refusal
            .detail
            .insert("paid_choice".into(), json!({ "plans": plans }));
        (refusal, cause)
    }

    fn any_model_of(
        &self,
        plan: &str,
        holds: impl Fn(&ModelRouteStateSnapshot, striatum_core::CapacityId<&str>) -> bool,
    ) -> bool {
        self.facts
            .iter()
            .filter(|fact| fact.provider_id == plan)
            .any(|fact| holds(self.snapshot, *fact.route_id().capacity()))
    }

    /// The pay-per-use plans nobody has decided about that have a model for
    /// this request. Empty for a request that names its model, and when the
    /// rules allow a subscription that can do such work: that one does it, and
    /// it is only empty or paused now.
    fn undecided_paid_plans(&self) -> (BTreeSet<&str>, BTreeSet<&str>) {
        let named = self.request.pin.is_some()
            || self.request.pin_slot.is_some()
            || self.project_pin.is_some();
        let Some(classes) = self.classes.filter(|_| !named) else {
            return Default::default();
        };
        let config = self.sources.operator_config;
        // Most refusals have no key that waits for an answer, so look for one
        // before the accounts of every route are read, which costs more.
        let (waiting, otherwise_usable) = self.waiting_for_answer();
        if waiting.is_empty() {
            return Default::default();
        }
        let subscription = |fact: &ModelFact| {
            !self
                .keyless_routes
                .contains(&fact.route_id() as &dyn RouteLookup)
                && plan_pays(
                    fact.billing_plane.as_ref(),
                    classes.class(fact, false).subscription,
                )
        };
        let classifier = self.classifier_order.is_some();
        let subscription_allowed = self.facts.iter().any(|fact| {
            let key = fact_route_key(fact);
            !fact.named_only
                // Most subscriptions serve only chat models. For a decision they
                // count only with a model that could take this very request.
                && (!classifier || self.statically_available.contains(&fact.route_id() as &dyn RouteLookup))
                && !fact.decommissioned
                && !fact.is_deprecated_upstream()
                && striatum_core::model_facts::llm_classification_rejection(fact, classifier).is_none()
                && config.route_allowed_on_plane(
                    self.consumer,
                    &key,
                    false,
                    self.cost(fact, &key),
                    self.key_plan_covered.contains_exact(fact.route_id()),
                )
                && subscription(fact)
        });
        if subscription_allowed {
            return Default::default();
        }
        // The settings page gives a plan one billing class for all its models.
        // It asks only about pay-per-use plans, so a plan that a subscription
        // covers in part, or that costs nothing, has no question to link to.
        let plans = waiting
            .into_iter()
            .filter(|plan| {
                let of_plan = || self.facts.iter().filter(|fact| fact.provider_id == *plan);
                !of_plan().any(subscription)
                    && of_plan().any(|fact| {
                        !self
                            .keyless_routes
                            .contains(&fact.route_id() as &dyn RouteLookup)
                            && RouteBilling::from_priced_fact(fact, false)
                                == RouteBilling::PayPerToken
                            && !classes.class(fact, false).rows.is_empty()
                    })
            })
            .collect();
        (plans, otherwise_usable)
    }

    /// The plans with a route that a runner and a key can serve, that meets the
    /// request, and that only the missing answer keeps back.
    fn waiting_for_answer(&self) -> (BTreeSet<&str>, BTreeSet<&str>) {
        // A task that follows an order gets nothing beside it, except for
        // decision models: those that the order leaves out come after it. An
        // order from the settings names its models, so no answer is needed for
        // those.
        let classifier = self.classifier_order.is_some();
        let ordered = (self.laddered() && !classifier).then(|| {
            self.ladder
                .iter()
                .flatten()
                .filter(|_| !self.consumer_policy.operator_ladder())
                .filter_map(|entry| self.ladder_step(entry))
                .flat_map(|step| step.routes.into_exact())
                .collect::<HashSet<RouteId>>()
        });
        let free = |model: &str| {
            striatum_core::CapacityId::from_legacy_key(model).is_some_and(|capacity| {
                self.facts.iter().any(|fact| {
                    *fact.route_id().capacity() == capacity
                        && self.cost(fact, &fact_route_key(fact)) == RouteCost::Free
                })
            })
        };
        let waiting: RouteSet = self
            .facts
            .iter()
            .filter(|fact| !fact.named_only)
            .filter_map(|fact| {
                let key = fact_route_key(fact);
                if !self.available.contains_exact(fact.route_id())
                    || ordered.as_ref().is_some_and(|routes| {
                        !routes.contains(&fact.route_id() as &dyn RouteLookup)
                    })
                    || (self.consumer_policy.operator_ladder()
                        && self
                            .ladder
                            .iter()
                            .flatten()
                            .any(|entry| entry.target.names_route(fact.route_id())))
                {
                    return None;
                }
                let billing = Billing {
                    plane: fact.billing_plane.clone(),
                    key_plan_covered: self.key_plan_covered.contains_exact(fact.route_id()),
                    free: self.cost(fact, &key) == RouteCost::Free,
                    plan_class: None,
                };
                let config = self.sources.operator_config;
                waits_for_answer(config, self.consumer, &key, &billing, &free)
                    .then(|| fact.route_id())
            })
            .collect();
        if waiting.is_empty() {
            return Default::default();
        }
        // What else could keep a route from this request, such as a missing
        // capability or an exclusion the caller sent. The rule that a paid model
        // must be named is left out, as if this request named one; quota is no
        // reason either way.
        let mut input =
            self.pass()
                .input_with_policy(&waiting, Default::default(), true, |_, _| {});
        let variants = self.catalog_scoring(&mut input, false, None, None, false);
        let rejections = self.eligible_rejections(&input.facts, &variants);
        let admission = striatum_core::model_router::admit_routes_with_score_policy(
            &input.facts,
            None,
            striatum_core::provider_model_spec::ExclusionPolicy {
                operator: &input.operator_exclude_keys,
                computed_operator: &input.computed_operator_exclusions,
                caller: &input.exclude_route_keys,
            },
            self.consumer_exclude,
            input.required_capabilities,
            &input.available_models,
            &input.requirements,
            &self.pass().routing_config(),
            &rejections,
            classifier,
        );
        let admitted: HashSet<_> = admission
            .admitted
            .iter()
            .map(|entry| entry.route.id().as_view())
            .filter(|route| waiting.contains_exact(*route))
            .collect();
        let adequate: HashSet<_> = admission
            .admitted
            .iter()
            .filter(|entry| entry.adequacy.clears_adequacy_floor())
            .map(|entry| entry.route.id().as_view())
            .collect();
        let mut plans = BTreeSet::new();
        let mut otherwise_usable = BTreeSet::new();
        for fact in self
            .facts
            .iter()
            .filter(|fact| admitted.contains(&fact.route_id()))
        {
            plans.insert(fact.provider_id.as_str());
            let key = fact.route_id();
            // The legacy prompt about paying ignores account blocks. Consent
            // is not the only remedy if this candidate has a known block.
            if self.causes_enabled()
                && adequate.contains(&key)
                && self.usable.contains_exact(key)
                && !self.account_blocks.contains_key(&key as &dyn RouteLookup)
                && self.rejections.exact_reason(key).is_none()
                && !self.capacity_for(false).is_full(key.capacity())
            {
                otherwise_usable.insert(fact.provider_id.as_str());
            }
        }
        (plans, otherwise_usable)
    }
}
