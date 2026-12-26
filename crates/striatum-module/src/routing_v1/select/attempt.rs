//! The candidates of one selection at one service tier: what is worked out
//! before a pin or a demand is looked at.

use super::*;
use cortexkit_role_routing::service_tier::ServiceTier;

pub(super) struct Attempt {
    pub facts: Vec<ModelFact>,
    pub snapshot: ModelRouteStateSnapshot,
    pub priced: crate::select::PricedSelection,
    /// The tier the settings give each model, when the request names none.
    pub configured_tiers: std::collections::BTreeMap<String, ServiceTier>,
    pub keyless_routes: HashSet<String>,
    pub other_harness_routes: HashSet<String>,
    pub statically_available: HashSet<String>,
    pub available: HashSet<String>,
    /// The available routes that an account can serve right now.
    pub usable: HashSet<String>,
    pub rejections: HashMap<String, String>,
    pub runtime_unavailable: HashSet<String>,
    pub account_blocks: HashMap<String, AccountBlock>,
    pub subscription_keys: HashSet<String>,
    pub key_plan_covered: HashSet<String>,
    /// The routes that cost nothing, see [`crate::plan_coverage::free_routes`].
    pub free_routes: HashSet<String>,
    /// The caller's cap excluded every model that costs something.
    pub paid_over_cap: bool,
}

/// Give back the account view that a live attempt took from its selection.
pub(super) fn take_classes(
    attempt: &mut std::sync::Arc<Attempt>,
) -> Option<account_selection::ClassContext> {
    std::sync::Arc::get_mut(attempt)?.priced.classes.take()
}

/// A route's quota wall folds what Usage Limits read about any account of the
/// provider. The account allocator knows more: another sign-in without usable
/// figures, or an API key that this request may pay with. While it has an
/// account for the route, the readings only weigh in on the ranking.
struct ReadingWalls<'a> {
    deps: &'a Deps<'a>,
    config: &'a crate::config_overrides::LiveConfig,
    now: f64,
    purchased_credit: purchased_credit::Rule<'a>,
    reported: std::cell::OnceCell<Option<ModelRouteStateSnapshot>>,
    windows: std::cell::OnceCell<Vec<striatum_core::ProviderUsage>>,
}

impl ReadingWalls<'_> {
    /// Whether anything closes the route, so that it's worth looking further.
    fn stand(&self, snapshot: &ModelRouteStateSnapshot, fact: &ModelFact) -> bool {
        let capacity = fact_route_keys(fact).id.capacity().legacy_capacity_key();
        snapshot.by_capacity.get(&capacity).is_some_and(|state| {
            state
                .quota_exhausted_until
                .is_some_and(|until| until > self.now)
                || state
                    .subscription_pool
                    .as_ref()
                    .is_some_and(|pool| !pool.available(0.0, true))
        })
    }

    /// Open a route that quota readings closed, because the allocator has an
    /// account for it. A block that a report stored for the route itself stays.
    /// `subscription`: that account is a plan's.
    fn open(&self, snapshot: &mut ModelRouteStateSnapshot, fact: &ModelFact, subscription: bool) {
        let capacity = fact_route_keys(fact).id.capacity().legacy_capacity_key();
        let Some(state) = snapshot.by_capacity.get_mut(&capacity) else {
            return;
        };
        if state
            .quota_exhausted_until
            .is_some_and(|until| until > self.now)
            && !self.reported(&capacity)
        {
            state.quota_exhausted_until = None;
            state.needs_purchased_credit = false;
            state.purchased_credit_unread = false;
        }
        if let Some(pool) = state.subscription_pool.as_mut().filter(|_| subscription) {
            // The owner's own sessions may use a share that is kept free, so
            // this asks whether any account has anything left at all.
            if !pool.available(0.0, true) {
                for plan in &mut std::sync::Arc::make_mut(pool).plans {
                    plan.accounts.clear();
                }
            }
        }
    }

    fn reported(&self, capacity: &str) -> bool {
        self.reported
            .get_or_init(|| {
                crate::account_state::published(self.deps.store, self.now as i64)
                    .and_then(|state| state.route_state_snapshot(self.now))
                    .ok()
            })
            .as_ref()
            .is_none_or(|reported| {
                reported.by_capacity.get(capacity).is_some_and(|state| {
                    state
                        .quota_exhausted_until
                        .is_some_and(|until| until > self.now)
                })
            })
    }

    /// Whether the quota readings of `logins` alone, each a credential and its
    /// account, close the route to this request. A reading that names no login
    /// may be about one of them.
    fn close(&self, fact: &ModelFact, logins: &[(&str, &str)]) -> bool {
        let windows = self.windows.get_or_init(|| {
            let cache = self.deps.quota_cache.lock();
            cache.map_or_else(|_| Vec::new(), |cache| cache.windows.clone())
        });
        let own: Vec<_> = windows
            .iter()
            .filter(
                |reading| match (&reading.credential_ref, &reading.account) {
                    (Some(credential), _) => logins.iter().any(|(id, _)| id == credential),
                    (None, Some(account)) => logins.iter().any(|(_, owner)| owner == account),
                    (None, None) => true,
                },
            )
            .cloned()
            .collect();
        let mut snapshot = ModelRouteStateSnapshot {
            now: self.now,
            ..Default::default()
        };
        crate::select::merge_live_quota_overlay(
            &mut snapshot,
            &own,
            std::slice::from_ref(fact),
            self.config,
            |entry, capacity| self.purchased_credit.decide(entry, capacity),
        );
        let capacity = fact_route_keys(fact).id.capacity().legacy_capacity_key();
        snapshot.by_capacity.get(&capacity).is_some_and(|state| {
            state
                .quota_exhausted_until
                .is_some_and(|until| until > self.now)
        })
    }
}

/// Whether a runner can run a route on an account that has the route's tier.
pub(super) struct AtTier<'a> {
    registry: &'a crate::routing_v1::runners::Registry,
    facts: &'a [ModelFact],
    classes: Option<&'a account_selection::ClassContext>,
    service_tier: Option<ServiceTier>,
    configured_tiers: &'a std::collections::BTreeMap<String, ServiceTier>,
    catalog: std::sync::OnceLock<tier_catalog::TierCatalog<'a>>,
}

impl<'a> AtTier<'a> {
    pub fn new(
        registry: &'a crate::routing_v1::runners::Registry,
        facts: &'a [ModelFact],
        classes: Option<&'a account_selection::ClassContext>,
        service_tier: Option<ServiceTier>,
        configured_tiers: &'a std::collections::BTreeMap<String, ServiceTier>,
    ) -> Self {
        Self {
            registry,
            facts,
            classes,
            service_tier,
            configured_tiers,
            catalog: Default::default(),
        }
    }

    pub fn runs(&self, runner: &RunnerPolicy, route_key: &str, capacity_key: &str) -> bool {
        self.registry.runs(runner, route_key, capacity_key)
            && self
                .service_tier
                .or_else(|| self.configured_tiers.get(capacity_key).copied())
                .filter(|tier| !tier.is_standard())
                .is_none_or(|tier| {
                    self.classes.is_some_and(|classes| {
                        self.catalog
                            .get_or_init(|| tier_catalog::TierCatalog::new(self.facts))
                            .get(capacity_key)
                            .is_some_and(|fact| {
                                self.registry.get(runner).is_some_and(|runner| {
                                    !runner.keyless(route_key, capacity_key)
                                        && classes.tier_runner_serves(runner, fact, tier.as_str())
                                })
                            })
                    })
                })
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    service_tier: Option<ServiceTier>,
    own_login: OwnLogin<'_>,
    tier_trace: &mut TierTrace,
    tier_settings: &crate::tier_settings::Layers,
    evaluation: Option<&Evaluation<'_>>,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    unpriceable: &price_answer::Unpriceable,
) -> Result<Attempt, Refusal> {
    let live_config = &shared.live_config;
    let operator_config = &shared.operator_config;
    let catalog_targets = &shared.catalog_targets;
    let request = &inputs.request;
    let consumer = &request.consumer;
    let consumer_policy = &inputs.consumer_policy;
    let legacy_consumer = select_policy::Consumer::from_id(consumer);
    let priced_per_token = inputs.priced_per_token;
    let now = inputs.now;
    let mut facts = inputs.facts.to_vec();
    let mut snapshot = ModelRouteStateSnapshot::clone(&inputs.snapshot);
    let registry = &inputs.registry;
    let runners = &inputs.runners;
    // Start from pre-tier facts and account evidence, never the affinity
    // attempt's tier-filtered account lists or sticky credential.
    let mut priced = crate::select::PricedSelection {
        routing_config: inputs.priced.routing_config.clone(),
        provenance: inputs.priced.provenance.clone(),
        entitlement_fences: inputs.priced.entitlement_fences.clone(),
        subscription_plan_providers: inputs.priced.subscription_plan_providers.clone(),
        // A single-attempt selection can use the original context, including
        // its already-built indexes. Only tier retries need a pristine clone.
        classes: if service_tier.is_none() {
            inputs.priced.classes.take()
        } else {
            inputs.priced.classes.clone()
        },
    };
    let classifier = crate::routing_v1::classifier::matches_consumer(consumer);
    let tier_consumer = tier_consumer(params, request);
    if !inputs.opened.is_empty() {
        if let Some(classes) = &mut priced.classes {
            saved_reset::lift_quota_walls(&mut snapshot, inputs.opened.at_limit().is_empty(), {
                let classes = &*classes;
                facts
                    .iter()
                    .filter(|fact| classes.serves_with(fact, priced_per_token, &inputs.opened))
            });
            classes.opened.clone_from(&inputs.opened);
        }
    }
    let configured_tiers = if service_tier.is_none() {
        priced
            .classes
            .as_mut()
            .map(|classes| {
                let tiers = tier_settings.tier_resolver(operator_config, tier_consumer);
                classes.apply_configured_service_tiers(
                    &mut facts,
                    |fact| tiers.resolve(&fact.provider_id, &fact.model_id),
                    runners,
                    registry,
                    priced_per_token,
                )
            })
            .unwrap_or_default()
    } else {
        Default::default()
    };
    if let Some(tier) = service_tier {
        let Some(classes) = &mut priced.classes else {
            tier_trace.rejections.push(json!({"check": "account"}));
            return Err(Refusal::no_route(NoRouteReason::NoAvailableModel, None));
        };
        tier_trace.rejections = classes.apply_service_tier(
            &mut facts,
            tier.as_str(),
            runners,
            registry,
            priced_per_token,
            own_login,
            inputs.judges_used_up,
        );
    }
    let at_tier = AtTier::new(
        registry,
        &inputs.facts,
        priced.classes.as_ref(),
        service_tier,
        &configured_tiers,
    );
    let runs = |runner: &RunnerPolicy, route_key: &str, capacity_key: &str| {
        at_tier.runs(runner, route_key, capacity_key)
    };
    let eligible_catalog_empty = request.eligible_routes.is_some()
        && !facts
            .iter()
            .any(|fact| eligible_routes::includes_model(request.eligible_routes.as_deref(), fact));
    let keyless_routes = keyless::routes(
        &facts,
        registry,
        runners,
        consumer_policy.runner.as_deref(),
        &runs,
    );
    keyless::clear_account_state(&keyless_routes, &mut facts, &mut snapshot);
    let available_fact = |fact: &ModelFact| {
        eligible_routes::includes_model(request.eligible_routes.as_deref(), fact)
            && request.available_routes.as_ref().is_none_or(|routes| {
                routes.contains(&fact.route_id().capacity().legacy_capacity_key())
            })
    };
    let runner_rejections: HashMap<String, String> = facts
        .iter()
        .filter_map(|fact| {
            let route = fact_route_keys(fact);
            let legacy_route = route.id.legacy_route_key();
            let legacy_capacity = route.id.capacity().legacy_capacity_key();
            (!runners
                .iter()
                .any(|runner| runs(runner, &legacy_route, &legacy_capacity))
                && runners.iter().any(|runner| {
                    registry.no_runner_account(runner, &legacy_route, &legacy_capacity)
                }))
            .then_some((legacy_route, "no_runner_account".into()))
        })
        .collect();
    let requirements = &request.requirements;
    let mut context_fit = context_fit::ContextFit::new(
        live_config.model_limits(),
        tier_settings.model_limits.as_deref(),
        priced.classes.as_ref(),
        consumer,
        caller,
    );
    let reachable = context_fit.reachable(
        &mut facts,
        available_fact,
        runners,
        registry,
        (!classifier)
            .then_some(requirements.context_window)
            .flatten(),
        requirements.max_output_tokens,
    );
    let modalities = requirements.modalities.as_deref().unwrap_or_default();
    let vision = modalities.contains(&Modality::Image);
    let audio = modalities.contains(&Modality::Audio);
    let pdf = modalities.contains(&Modality::Pdf);
    // There is no routing fact that can confirm structured-output support.
    let unconfirmable = requirements.structured_output == Some(true);
    let mut capable: Vec<&ModelFact> = reachable
        .iter()
        .copied()
        .filter(|(_, output)| {
            requirements
                .max_output_tokens
                .is_none_or(|floor| *output >= floor)
        })
        .map(|(fact, _)| fact)
        .filter(|_| !unconfirmable)
        .filter(|_| classifier || requirements.questions.is_none())
        .filter(|fact| {
            (!audio || shared.supports_catalog_input(fact, "audio"))
                && (!pdf || shared.supports_catalog_input(fact, "pdf"))
        })
        .filter(|fact| {
            !classifier
                || deps.broca_credentials.lock().is_ok_and(|credentials| {
                    // Classifier placements all belong to one module. Check
                    // the same listing that supplied the prepared runners.
                    runners.first().is_some_and(|runner| {
                        crate::routing_v1::classifier::meets_capabilities(
                            &credentials,
                            &runner.module,
                            fact,
                            requirements,
                            now as i64,
                        )
                    })
                })
        })
        .filter(|fact| {
            requirements.tools != Some(ToolsRequirement::Required)
                || fact.supports_tool_use == Some(true)
        })
        .collect();
    let mut paid_over_cap = false;
    if let Some(cap) = &requirements.max_cost_usd {
        paid_over_cap = price_answer::apply_max_cost(
            &mut capable,
            deps.broca_credentials.lock().ok().as_deref(),
            cap.as_f64(),
            requirements.input_tokens.unwrap_or(0),
            unpriceable,
            |fact| {
                // Chat checks vision and context in the scorer. A route that
                // would fail those checks cannot establish a cost-only refusal.
                if !classifier
                    && ((vision && fact.supports_vision != Some(true))
                        || requirements.context_window.is_some_and(|floor| {
                            floor > 0 && fact.context_window.is_none_or(|size| size < floor as f64)
                        }))
                {
                    return false;
                }
                let route = fact_route_keys(fact);
                striatum_core::model_facts::llm_classification_rejection(fact, classifier).is_none()
                    && runners.iter().any(|runner| {
                        runs(
                            runner,
                            &route.id.legacy_route_key(),
                            &route.id.capacity().legacy_capacity_key(),
                        )
                    })
            },
        )?;
    }
    if capable.is_empty() && !reachable.is_empty() {
        return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
    }
    if capable.is_empty() && runner_rejections.is_empty() && !eligible_catalog_empty {
        if !classifier && !unconfirmable && !audio && !pdf && requirements.questions.is_none() {
            let credentials = deps
                .broca_credentials
                .lock()
                .map_err(store_refusal)?
                .snapshot();
            return Err(crate::routing_v1::runners::empty_reachable(
                request,
                request.pin.as_deref().or(inputs.slot_pin.as_deref()),
                registry,
                runners,
                &facts
                    .iter()
                    .filter(|fact| available_fact(fact))
                    .collect::<Vec<_>>(),
                &credentials,
                now as u64,
            ));
        }
        return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
    }

    // A route served on a different harness can explain why the requested
    // harness has no candidates, but cannot be selected there.
    let other_harness_routes: HashSet<String> = capable
        .iter()
        .filter_map(|fact| {
            let route = fact_route_keys(fact);
            let legacy_route = route.id.legacy_route_key();
            let legacy_capacity = route.id.capacity().legacy_capacity_key();
            (!runners
                .iter()
                .any(|runner| registry.can_run(runner, &legacy_route, &legacy_capacity)))
            .then_some(legacy_route)
        })
        .collect();
    let statically_available: HashSet<String> = capable
        .iter()
        .map(|fact| fact_route_key(fact))
        .filter(|key| !other_harness_routes.contains(key))
        .collect();
    let available: HashSet<String> = capable
        .iter()
        .filter_map(|fact| {
            let route = fact_route_keys(fact);
            let legacy_route = route.id.legacy_route_key();
            let legacy_capacity = route.id.capacity().legacy_capacity_key();
            runners
                .iter()
                .any(|runner| runs(runner, &legacy_route, &legacy_capacity))
                .then_some(legacy_route)
        })
        .collect();
    if available.is_empty()
        && runner_rejections.is_empty()
        && !eligible_catalog_empty
        && other_harness_routes.is_empty()
    {
        return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
    }
    if let Some(classes) = &priced.classes {
        classes.apply_eligibility(
            &mut snapshot,
            facts
                .iter()
                .filter(|fact| !keyless_routes.contains(&fact_route_key(fact))),
            priced_per_token,
            false,
        );
    }
    let candidates = select_policy::prepare_candidates(
        &facts,
        &mut snapshot,
        available,
        runner_rejections,
        select_policy::CandidateSource::Vault {
            credentials: deps.broca_credentials,
            fences: &priced.entitlement_fences,
            stale: &[],
            defer_pool_pin: false,
            keyless_routes: Some(&keyless_routes),
        },
        classifier,
        legacy_consumer,
        priced_per_token,
        None,
        priced.subscription_plan_providers.as_ref(),
        operator_config.as_ref(),
        catalog_targets,
        priced.classes.as_ref(),
    );
    let mut rejections = candidates.rejected;
    let mut available = candidates.available;
    for (key, refused) in unpriceable {
        available.remove(key);
        rejections.insert(key.clone(), refused.reason().into());
    }
    let mut usable = available.clone();
    let mut runtime_unavailable: HashSet<String> = statically_available
        .difference(&available)
        .filter(|key| !rejections.contains_key(*key))
        .cloned()
        .collect();
    let mut account_blocks = HashMap::new();
    if let Some(classes) = &priced.classes {
        let walls = ReadingWalls {
            deps,
            config: live_config,
            now,
            purchased_credit: purchased_credit::Rule {
                config: operator_config,
                credentials: deps.broca_credentials,
                listed: inputs.purchased_credit_provider.as_deref(),
                view: Default::default(),
            },
            reported: Default::default(),
            windows: Default::default(),
        };
        let used_up_keys = std::cell::OnceCell::new();
        for fact in &facts {
            if keyless_routes.contains(&fact_route_key(fact)) {
                continue;
            }
            let admission = classes.admission(&fact.provider_id, &fact.model_id, priced_per_token);
            let withheld = walls.purchased_credit.withholds(fact).then(|| {
                let class = classes.class(fact, priced_per_token);
                classes.only_bought_credit(class.rows, &fact.provider_id, &fact.model_id)
            });
            if let Some(credit) = withheld.flatten() {
                purchased_credit::close_route(&mut snapshot, fact, credit);
            } else if admission.is_ok() && walls.stand(&snapshot, fact) {
                let class = classes.class(fact, priced_per_token);
                // The allocator doesn't know a key's balances, so one without
                // money left must not open the route.
                let opens = if class.subscription {
                    classes.admits_beyond(
                        fact,
                        &class.rows,
                        used_up_keys.get_or_init(|| classes.keys_with_used_up_balance()),
                    )
                } else {
                    !walls.close(fact, &classes.login_accounts(&class))
                };
                if opens {
                    walls.open(&mut snapshot, fact, class.subscription);
                }
            }
            if let Err(block) = admission {
                let key = fact_route_key(fact);
                if usable.remove(&key) && !rejections.contains_key(&key) {
                    runtime_unavailable.insert(key);
                }
                if let Some(block) = block {
                    account_blocks.insert(fact_route_key(fact), block);
                }
            }
        }
    }

    // An evaluation records nothing.
    if evaluation.is_none() {
        // V1 keeps account walls out of scoring so pinned and ladder requests can
        // still inspect holds. Its ledger must nevertheless record the same timed
        // account exclusions that removed routes from automatic selection.
        let mut account_snapshot = snapshot.clone();
        for fact in &facts {
            let route = fact_route_keys(fact);
            if let Some(block) = account_blocks.get(&route.id.legacy_route_key()) {
                let state = account_snapshot
                    .by_capacity
                    .entry(route.id.capacity().legacy_capacity_key())
                    .or_default();
                if block.out_of_quota() {
                    state.quota_exhausted_until = block.reset_at_ms.map(|reset| reset as f64);
                    state.quota_pressure = Some(1.0);
                } else {
                    state.failure_backoff_until = block.reset_at_ms.map(|reset| reset as f64);
                }
            }
        }
        priced.provenance = priced.provenance.with_account_snapshot(&account_snapshot);
    }
    let free_routes = crate::plan_coverage::free_routes(&facts, &keyless_routes, |fact| {
        let key = fact_route_key(fact);
        striatum_core::billing::plan_pays(
            fact.billing_plane.as_ref(),
            candidates.subscription_keys.contains(&key)
                || candidates.key_plan_covered.contains(&key),
        )
    });
    Ok(Attempt {
        free_routes,
        facts,
        snapshot,
        priced,
        configured_tiers,
        keyless_routes,
        other_harness_routes,
        statically_available,
        available,
        usable,
        rejections,
        runtime_unavailable,
        account_blocks,
        subscription_keys: candidates.subscription_keys,
        key_plan_covered: candidates.key_plan_covered,
        paid_over_cap,
    })
}
