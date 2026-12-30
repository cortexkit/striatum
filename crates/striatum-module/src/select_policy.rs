//! Apply consumer exclusions and select pinned models without quality ranking.

use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use striatum_core::model_facts::ModelRequirements;
use striatum_core::model_identity::RouteLookup;
use striatum_core::model_router::{SelectModelRouteInput, SelectedModelRoute};
use striatum_core::{
    AvailabilityRejections, CapacityId, RequestEntry, RouteId, RouteSet, RoutingConfig,
};

use striatum_core::model_facts::{fact_route_keys, ModelFact};

/// Normalized selection inputs. Wire adapters supply reachability and hard-pin
/// admission, but share requirements, entity rules, ordering and scoring here.
#[derive(Clone, Copy)]
pub(crate) struct SelectionPass<'a> {
    pub consumer: &'a str,
    pub target_agent: &'a str,
    pub requirements: ModelRequirements,
    pub required_capabilities: Option<striatum_core::model_router::RequiredCapabilities>,
    pub facts: &'a [ModelFact],
    pub exclude: &'a [RequestEntry],
    pub operator_exclude: &'a [String],
    pub subscription_keys: &'a RouteSet,
    /// Routes a key or gateway serves whose vault cost setting makes it plan-covered.
    pub key_plan_covered: &'a RouteSet,
    /// Routes that cost nothing.
    pub free_routes: &'a std::collections::HashSet<RouteId>,
    pub priced_per_token: bool,
    pub config: &'a RoutingConfig,
    pub min_band: Option<f64>,
    pub prefer_prompt_cache: bool,
    pub providers_without_prompt_cache: &'a [String],
    pub operator_config: &'a crate::config_overrides::LiveConfig,
    pub policy_memo: &'a crate::config_overrides::SelectionPolicyMemo,
}

impl<'a> SelectionPass<'a> {
    pub fn routing_config(&self) -> RoutingConfig {
        let policy = self.operator_config.consumer_policy(
            if self.consumer.is_empty() {
                self.target_agent
            } else {
                self.consumer
            },
            &crate::config_policy::ConsumerPolicy::default(),
            &std::collections::BTreeMap::new(),
        );
        RoutingConfig {
            allow_best_effort: policy.below_bar.unwrap_or_default()
                == crate::config_policy::BelowBarPolicy::BestEffort,
            ..*self.config
        }
    }

    pub fn input(
        &self,
        available: &RouteSet,
        snapshot: striatum_core::ModelRouteStateSnapshot,
    ) -> SelectModelRouteInput<'static> {
        self.input_with_policy(available, snapshot, false, |_, _| {})
    }

    pub fn input_with_policy(
        &self,
        available: &RouteSet,
        mut snapshot: striatum_core::ModelRouteStateSnapshot,
        pinned: bool,
        mut annotate: impl FnMut(&mut striatum_core::ModelRouteStateSnapshot, &ModelFact),
    ) -> SelectModelRouteInput<'static> {
        let subscription_keys = self.subscription_keys.clone();
        let priced_per_token = self.priced_per_token;
        // The grouped global view is materialized from pin_only rules. For an
        // operator ladder, read provider/model rules directly with pin admission
        // so exclusions other than pin_only and pin_only_for still apply.
        // Callers build the view for this consumer, so automatic_for is applied.
        let operator_exclude_keys = if pinned {
            Vec::new()
        } else {
            self.operator_exclude.to_vec()
        };
        let computed_operator_exclusions = self.policy_memo.exclusions(
            self.operator_config,
            self.consumer,
            self.facts,
            pinned,
            self.key_plan_covered,
            self.free_routes,
        );
        let facts = self
            .facts
            .iter()
            .map(|fact| {
                annotate(&mut snapshot, fact);
                fact.clone()
            })
            .collect();
        self.scoring_input(
            available.clone(),
            snapshot,
            facts,
            operator_exclude_keys,
            computed_operator_exclusions,
            move |route| subscription_covered(priced_per_token, &subscription_keys, route),
        )
    }

    pub fn pin_input(
        &self,
        available: RouteSet,
        snapshot: striatum_core::ModelRouteStateSnapshot,
        facts: Vec<ModelFact>,
    ) -> SelectModelRouteInput<'a> {
        let (priced_per_token, subscription_keys) = (self.priced_per_token, self.subscription_keys);
        self.scoring_input(
            available,
            snapshot,
            facts,
            Vec::new(),
            Vec::new(),
            move |route| subscription_covered(priced_per_token, subscription_keys, route),
        )
    }

    fn scoring_input<'s>(
        &self,
        available_models: RouteSet,
        snapshot: striatum_core::ModelRouteStateSnapshot,
        facts: Vec<ModelFact>,
        operator_exclude_keys: Vec<String>,
        computed_operator_exclusions: Vec<RouteId>,
        is_subscription: impl Fn(RouteId<&str>) -> bool + 's,
    ) -> SelectModelRouteInput<'s> {
        SelectModelRouteInput {
            target_agent: self.target_agent.to_owned(),
            target_is_head: self.operator_config.is_head_agent(self.target_agent),
            requirements: self.requirements,
            available_models,
            facts,
            runtime_snapshot: Some(snapshot),
            exclude_route_keys: self.exclude.to_vec(),
            operator_exclude_keys,
            computed_operator_exclusions,
            required_capabilities: self.required_capabilities,
            is_subscription_route: Some(Box::new(move |route| {
                is_subscription(route.id().as_view())
            })),
            min_best_effort_adequacy: self.min_band,
            prefer_prompt_cache: self.prefer_prompt_cache,
            providers_without_prompt_cache: self
                .providers_without_prompt_cache
                .iter()
                .cloned()
                .collect(),
            providers_without_cache_write_reports: Default::default(),
        }
    }
}

/// Score the explicitly requested effort while retaining model-level availability.
pub(crate) fn apply_explicit_variant(input: &mut SelectModelRouteInput<'_>, variant: Option<&str>) {
    let Some(variant) = variant else { return };
    for fact in &mut input.facts {
        let route = fact_route_keys(fact);
        if input.available_models.contains(route.id) {
            fact.variant = Some(variant.into());
            let defaults = fact.prompt_defaults.get_or_insert_with(Default::default);
            defaults.variant = Some(variant.into());
            defaults.reasoning_effort = None;
        }
    }
}

pub(crate) enum CandidateSource<'a> {
    Vault {
        credentials: &'a crate::broca_credentials::SharedBrocaCredentials,
        /// The fences selection enforces: live fences except the stale ones a
        /// probe may admit.
        fences: &'a [striatum_core::route_state_store::CredentialEntitlementFence],
        /// The stale fences a probe may admit. Key-pool providers (those with
        /// no catalog rows of their own) are still judged against every live
        /// fence including these: the pool leases no probed key, so a stale
        /// fence there holds until an operator lifts it.
        stale: &'a [striatum_core::route_state_store::CredentialEntitlementFence],
        /// Legacy pool pins report per-key lease failures through the pool's
        /// existing refusal adapter. Automatic and v1 selection reject here.
        defer_pool_pin: bool,
        keyless_routes: Option<&'a std::collections::HashSet<RouteId>>,
    },
}

pub(crate) struct Candidates {
    pub available: RouteSet,
    pub subscription_keys: RouteSet,
    /// Routes an API key serves whose vault cost setting makes it plan-covered
    /// (see [`crate::plan_coverage`]); the built-in pin-only rule reads it.
    pub key_plan_covered: RouteSet,
    pub rejected: AvailabilityRejections,
}

/// A ladder tries its configured entries in order. Credential refusals stay in
/// the explanation even when a later entry succeeds; they are never a hold.
pub(crate) fn select_in_order(
    available: &RouteSet,
    policy: &crate::config_policy::ConsumerPolicy,
    facts: &[ModelFact],
    ladder: &[Option<LadderEntry>],
    mut attempt: impl FnMut(
        &RouteSet,
        Option<&str>,
        Option<&RouteTarget>,
    )
        -> Result<SelectedModelRoute, striatum_core::model_router::NoRouteError>,
) -> Result<SelectedModelRoute, striatum_core::model_router::NoRouteError> {
    use crate::config_policy::ConsumerMode;
    if policy.mode != Some(ConsumerMode::Ladder) {
        return attempt(available, None, None);
    }
    let mut rejected = Vec::new();
    let mut last = None;
    let mut concurrency_error = None;
    let mut concurrency_reset = None;
    let mut earliest_reset = None;
    for entry in ladder.iter().flatten() {
        let only = routes_matching(available, facts, &entry.target);
        match attempt(&only, entry.variant(), Some(&entry.target)) {
            Ok(mut selected) => {
                selected.rejected.retain(|entry| {
                    !rejected
                        .iter()
                        .any(|prior: &striatum_core::model_router::RejectedRoute| {
                            prior.route_id == entry.route_id
                        })
                });
                selected.rejected.extend(rejected);
                return Ok(selected);
            }
            Err(error) => {
                if error.reason == striatum_core::model_router::RouteFailureReason::ConcurrencyFull
                {
                    if let Some(reset) = error.earliest_reset {
                        if concurrency_reset
                            .as_ref()
                            .is_none_or(|(previous, _)| reset < *previous)
                        {
                            concurrency_reset = Some((reset, error.earliest_reset_route.clone()));
                        }
                    }
                    concurrency_error = Some(error.clone());
                }
                if let Some(reset) = error.earliest_reset {
                    if earliest_reset
                        .as_ref()
                        .is_none_or(|(previous, _)| reset < *previous)
                    {
                        earliest_reset = Some((reset, error.earliest_reset_route.clone()));
                    }
                }
                rejected.extend(
                    error
                        .rejected
                        .iter()
                        .filter(|row| entry.owns_refusal(&entry.target, row.route_id.as_view()))
                        .cloned(),
                );
                last = Some(error);
            }
        }
    }
    let mut error = concurrency_error
        .or(last)
        .unwrap_or_else(|| attempt(&RouteSet::default(), None, None).unwrap_err());
    error.rejected = rejected;
    if error.reason == striatum_core::model_router::RouteFailureReason::ConcurrencyFull {
        earliest_reset = concurrency_reset;
    }
    if let Some((reset, route)) = earliest_reset {
        error.earliest_reset = Some(reset);
        error.earliest_reset_route = route;
    }
    Err(error)
}

/// The candidate/credential pass shared by both wire shapes. Reachability is
/// supplied by the runner adapter; host reachability is the host's own list.
/// Permanent credential refusals are not quota walls and cannot produce a hold.
#[allow(clippy::too_many_arguments)]
pub(crate) trait PolicySource {
    fn compiled_policy(
        &self,
    ) -> std::borrow::Cow<'_, striatum_core::launch_policy::CompiledRoutingPolicy>;
}

impl PolicySource for crate::config_overrides::LiveConfig {
    fn compiled_policy(
        &self,
    ) -> std::borrow::Cow<'_, striatum_core::launch_policy::CompiledRoutingPolicy> {
        std::borrow::Cow::Borrowed(self.compiled_routing_policy())
    }
}

impl PolicySource for striatum_core::launch_policy::ModelRoutingPolicyInput {
    fn compiled_policy(
        &self,
    ) -> std::borrow::Cow<'_, striatum_core::launch_policy::CompiledRoutingPolicy> {
        // Compatibility wrapper compiles per call; request paths must pass their LiveConfig.
        std::borrow::Cow::Owned(
            striatum_core::launch_policy::CompiledRoutingPolicy::compile(self.clone()),
        )
    }
}

pub(crate) fn prepare_candidates(
    facts: &[ModelFact],
    snapshot: &mut striatum_core::ModelRouteStateSnapshot,
    available: RouteSet,
    mut rejected: AvailabilityRejections,
    source: CandidateSource<'_>,
    classifier: bool,
    consumer: Option<Consumer>,
    priced_per_token: bool,
    allowed_providers: Option<&[String]>,
    subscription_plan_providers: Option<&std::collections::HashSet<String>>,
    policy: &impl PolicySource,
    catalog_targets: &std::collections::BTreeMap<String, String>,
    classes: Option<&crate::account_selection::ClassContext>,
) -> Candidates {
    use striatum_core::model_router::CredentialRefusalMark;
    let policy = policy.compiled_policy();
    let specs = &policy.subscription;
    let mut subscription_keys = RouteSet::default();
    let mut key_plan_covered = RouteSet::default();
    let filters;
    match source {
        CandidateSource::Vault {
            credentials,
            fences,
            stale,
            defer_pool_pin,
            keyless_routes,
        } => {
            let full: Vec<striatum_core::route_state_store::CredentialEntitlementFence> =
                fences.iter().chain(stale.iter()).cloned().collect();
            let guard = credentials.lock().ok();
            let empty_credentials = crate::broca_credentials::BrocaCredentials::default();
            let credential_data = guard.as_deref().unwrap_or(&empty_credentials);
            let rows = guard
                .as_ref()
                .map_or(&[][..], |guard| guard.listed_credentials());
            let mut catalog_providers: crate::broca_credentials::AuthCatalog =
                facts.iter().collect();
            catalog_providers
                .providers
                .retain(|provider| !catalog_targets.contains_key(provider));
            // Which providers a login serves doesn't depend on the model.
            let provider_logins: Vec<_> = rows
                .iter()
                .filter(|row| {
                    row.state == "active"
                        && row.categories.iter().any(|category| {
                            matches!(category.as_str(), "llm-provider" | "llm-gateway")
                        })
                })
                .map(|row| {
                    let providers =
                        crate::broca_credentials::credential_providers(row, &catalog_providers);
                    (row, providers)
                })
                .collect();
            let mut metered_accounts = std::collections::HashSet::new();
            for fact in facts {
                let route = fact_route_keys(fact);
                if keyless_routes
                    .is_some_and(|routes| routes.contains(&route.id as &dyn RouteLookup))
                {
                    continue;
                }
                let provider_rows: Vec<_> = provider_logins
                    .iter()
                    .filter(|(_, providers)| providers.contains(&fact.provider_id))
                    .map(|(row, _)| *row)
                    .collect();
                let serving: Vec<_> = provider_rows
                    .iter()
                    .copied()
                    .filter(|row| {
                        crate::broca_credentials::credential_serves_fact(
                            row,
                            fact,
                            &catalog_providers,
                            credential_data,
                        )
                    })
                    .collect();
                if serving.is_empty() {
                    snapshot
                        .route_state_or_default(route.id)
                        .statically_routable = Some(false);
                }
                let borrowed = catalog_targets.contains_key(&fact.provider_id);
                let resolved = classes.map_or_else(
                    || {
                        crate::account_selection::class_context::resolve_class(
                            rows,
                            fact,
                            &catalog_providers,
                            credential_data,
                            specs,
                            borrowed,
                            priced_per_token,
                            false,
                            |_| true,
                        )
                    },
                    |classes| classes.static_credential_class(fact, priced_per_token),
                );
                // A covered login on a borrowed route must not clear the
                // built-in pin-only rule when selection would use a metered login.
                if (!borrowed || resolved.subscription)
                    && serving
                        .iter()
                        .any(|row| crate::plan_coverage::key_plan_covered(row))
                {
                    key_plan_covered.insert_row(route.id);
                }
                if priced_per_token && !resolved.rows.is_empty() && !resolved.subscription {
                    metered_accounts.insert(route.id.to_owned_id());
                }
                if resolved.subscription {
                    subscription_keys.insert_row(route.id);
                }
                let class: Vec<_> = serving
                    .iter()
                    .copied()
                    .filter(|row| resolved.rows.iter().any(|allowed| allowed.id == row.id))
                    .collect();
                let identities: Vec<_> = class
                    .iter()
                    .map(|row| (row.id.clone(), row.account_id.clone()))
                    .collect();
                let pool_fact = borrowed;
                // Pool facts are judged against every live fence: the pool
                // leases no probed key, so exempting a stale fence here would
                // only record a selection the launch then refuses.
                let judged = if pool_fact { &full } else { fences };
                let refused =
                    crate::credential_fences::unentitled(judged, &fact.provider_id, &identities);
                if class.is_empty() || (!refused.is_empty() && !(defer_pool_pin && pool_fact)) {
                    snapshot
                        .by_capacity
                        .entry(route.id.capacity().to_owned_id())
                        .or_default()
                        .credential_refusal = Some(CredentialRefusalMark {
                        reason: if class.is_empty() {
                            "no_eligible_account"
                        } else {
                            crate::credential_fences::rejection_reason(
                                judged,
                                &fact.provider_id,
                                &refused,
                            )
                        },
                        credential_ids: if class.is_empty() {
                            provider_rows.iter().map(|row| row.id.clone()).collect()
                        } else {
                            refused
                        },
                    });
                }
            }
            let mut admission_facts = guard.as_ref().map_or_else(
                || facts.to_vec(),
                |guard| guard.admission_facts(facts, priced_per_token, snapshot.now as u64),
            );
            // Explicit payment-class policy needs the vault's payment methods
            // on the admission copy, without changing catalog facts.
            if priced_per_token {
                admission_facts = with_vault_methods(&admission_facts, rows);
            }
            let mut policy_rejections = candidate_rejections_priced(
                &admission_facts,
                consumer,
                priced_per_token,
                allowed_providers,
                subscription_plan_providers,
                Some(&metered_accounts),
            );
            if let Some(keyless) = keyless_routes {
                policy_rejections.retain(|route, _| !keyless.contains(route));
            }
            filters = policy_rejections;
        }
    }
    for (route, reason) in filters {
        rejected.insert_row(route.as_view(), reason);
    }
    for fact in facts {
        if let Some(reason) =
            striatum_core::model_facts::llm_classification_rejection(fact, classifier)
        {
            rejected.insert_chat_classification(fact.route_id(), reason);
        }
    }
    Candidates {
        available,
        subscription_keys,
        key_plan_covered,
        rejected,
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Consumer {
    Mason,
    Sidekick,
    Athena,
    Lab,
    Core,
    Codemode,
    Flow,
}

impl Consumer {
    /// Every request class, in declaration order.
    pub(crate) const ALL: [Consumer; 7] = [
        Consumer::Mason,
        Consumer::Sidekick,
        Consumer::Athena,
        Consumer::Lab,
        Consumer::Core,
        Consumer::Codemode,
        Consumer::Flow,
    ];

    /// The request class named by a consumer's root, if it names one.
    pub(crate) fn from_id(id: &str) -> Option<Consumer> {
        Self::ALL
            .into_iter()
            .find(|consumer| crate::config_policy::consumer_matches(consumer.id(), id))
    }

    pub(crate) const fn id(self) -> &'static str {
        match self {
            Consumer::Mason => "prefrontal.mason",
            Consumer::Sidekick => "prefrontal.sidekick",
            Consumer::Athena => "prefrontal.athena",
            Consumer::Lab => "prefrontal.lab",
            Consumer::Core => "prefrontal.wake",
            Consumer::Codemode => "basal.codemode",
            Consumer::Flow => "basal.flow",
        }
    }

    pub(crate) const fn exclusion_group(self) -> &'static str {
        match self {
            Consumer::Mason => "mason",
            Consumer::Sidekick => "sidekick",
            Consumer::Athena => "athena",
            Consumer::Lab => "lab",
            Consumer::Core => "core",
            Consumer::Codemode => "codemode",
            Consumer::Flow => "flow",
        }
    }
}

pub(crate) fn explain_dotted_exclusions(
    mut result: Result<SelectedModelRoute, striatum_core::model_router::NoRouteError>,
    config: &crate::config_overrides::LiveConfig,
    consumer: &str,
) -> Result<SelectedModelRoute, striatum_core::model_router::NoRouteError> {
    let quality_refusal = matches!(
        &result,
        Err(error) if error.reason == striatum_core::model_router::RouteFailureReason::NoAdequateRoute
    );
    let rejected = match &mut result {
        Ok(selected) => &mut selected.rejected,
        Err(error) => &mut error.rejected,
    };
    for rejection in rejected {
        if rejection.is_named_only() {
            // A settings rule that refuses even a pin is the stronger cause:
            // naming the model would not help while that rule stands.
            if let Some(detail) = config.route_policy_refusal_with_pin(
                consumer,
                &rejection.route_id.legacy_route_key(),
                true,
            ) {
                rejection.detail = Some(detail);
            }
            continue;
        }
        if rejection.reason == "excluded_by_operator" || rejection.reason == "not_available" {
            let key = rejection.route_id.legacy_route_key();
            if let Some(detail) = config.dotted_rule_refusal(consumer, &key) {
                rejection.detail = Some(detail);
            } else if quality_refusal {
                if let Some(detail) = config.route_policy_refusal(consumer, &key) {
                    rejection.detail = Some(detail);
                }
            }
        }
    }
    result
}

/// Whether this selection runs priced per token. An explicit
/// `pay_per_token` on the consumer is the authority; the consumer's name does
/// not imply a payment class.
pub(crate) fn priced_per_token(
    policy: &crate::config_policy::ConsumerPolicy,
    _consumer: Option<Consumer>,
) -> bool {
    policy.pay_per_token == Some(true)
}

/// Copy vault payment methods onto an admission-only fact list. Used when a
/// consumer is priced per token by its flag, so the metered filter can see
/// methods the catalog row itself does not list.
fn with_vault_methods(
    facts: &[ModelFact],
    rows: &[cortexkit_claustrum_client::ListedCredential],
) -> Vec<ModelFact> {
    let mut methods_by_provider: HashMap<String, std::collections::BTreeSet<String>> =
        HashMap::new();
    for row in rows {
        if row.state != "active"
            || !row
                .categories
                .iter()
                .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
        {
            continue;
        }
        let Some(method) = row.auth_method.clone().filter(|method| !method.is_empty()) else {
            continue;
        };
        for provider in &row.provider_ids {
            methods_by_provider
                .entry(provider.clone())
                .or_default()
                .insert(method.clone());
        }
    }
    facts
        .iter()
        .cloned()
        .map(|mut fact| {
            if let Some(methods) = methods_by_provider.get(&fact.provider_id) {
                let auth = fact.auth_methods.get_or_insert_with(Vec::new);
                for method in methods {
                    if !auth.contains(method) {
                        auth.push(method.clone());
                    }
                }
            }
            fact
        })
        .collect()
}

/// Why the ordered pass chose the route it did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrderBasis {
    RequestPin,
    ProjectPin,
    Continuing,
    Mode,
}

/// A pin refusal, or the scorer's refusal after pins and a continuing model
/// have been tried.
#[derive(Debug)]
pub(crate) enum OrderFailure<PinE, ScoreE> {
    Pin(PinE),
    Score(ScoreE),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RouteTarget {
    Capacity(CapacityId),
    Rows(Arc<HashSet<RouteId>>),
    /// When a difficulty relies on grades, only the route that earned the grade can run.
    Exact(RouteId),
    Automatic(RouteId),
    /// A classifier task's raw entry can also express operator intent.
    ClassifierOrder {
        exact: Arc<HashSet<RouteId>>,
        capacity_only: Arc<HashSet<RouteId>>,
        operator: bool,
    },
}

impl RouteTarget {
    pub(crate) fn names_route(&self, route: RouteId<&str>) -> bool {
        match self {
            Self::Capacity(capacity) => capacity.as_view() == *route.capacity(),
            Self::Rows(rows) => rows.contains(&route as &dyn RouteLookup),
            Self::ClassifierOrder {
                exact,
                capacity_only,
                ..
            } => {
                let route = &route as &dyn RouteLookup;
                exact.contains(route) || capacity_only.contains(route)
            }
            Self::Exact(exact) => exact.as_view() == route,
            Self::Automatic(row) => {
                row.as_view() == route
                    || (row.variant().is_none() && row.capacity().as_view() == *route.capacity())
            }
        }
    }

    pub(crate) fn capacity(&self) -> Option<CapacityId<&str>> {
        match self {
            Self::Capacity(capacity) => Some(capacity.as_view()),
            _ => None,
        }
    }

    pub(crate) fn operator_named(&self) -> bool {
        matches!(self, Self::ClassifierOrder { operator: true, .. })
    }
}

enum SettingsName<'a> {
    OperatorCapacity(CapacityId<&'a str>),
    Raw {
        value: &'a str,
        operator_capacity: Option<CapacityId<&'a str>>,
        parsed_base: Option<CapacityId<&'a str>>,
    },
}

#[derive(Default)]
struct MatchedRows {
    exact: HashSet<RouteId>,
    capacity_only: HashSet<RouteId>,
}

impl MatchedRows {
    fn add(&mut self, route: RouteId<&str>, name: &str, exact: &str, capacity: Option<&str>) {
        if exact == name {
            self.exact.insert(route.to_owned_id());
        } else if capacity == Some(name) {
            self.capacity_only.insert(route.to_owned_id());
        }
    }

    fn into_target(mut self) -> RouteTarget {
        self.exact.extend(self.capacity_only);
        RouteTarget::Rows(Arc::new(self.exact))
    }
}

#[derive(Default)]
struct NameMatches {
    literal: MatchedRows,
    parsed_base: Option<MatchedRows>,
    has_operator_capacity: bool,
}

/// A raw settings name may denote both a full model and a different model's
/// effort. Keep exact matches separate while resolving it: automatic classifier
/// order suppresses only those, not all the efforts a raw capacity can name.
fn routes_named(facts: &[ModelFact], name: SettingsName<'_>) -> NameMatches {
    let operator_name;
    let (value, operator_capacity, prefer_capacity, parsed_name) = match name {
        SettingsName::OperatorCapacity(capacity) => {
            operator_name = capacity.legacy_capacity_key();
            (operator_name.as_str(), Some(capacity), true, None)
        }
        SettingsName::Raw {
            value,
            operator_capacity,
            parsed_base,
        } => (
            value,
            operator_capacity,
            false,
            parsed_base.map(|capacity| capacity.legacy_capacity_key()),
        ),
    };
    let mut matches = NameMatches {
        parsed_base: parsed_name.as_ref().map(|_| MatchedRows::default()),
        ..Default::default()
    };
    for route in facts.iter().map(ModelFact::route_id) {
        if operator_capacity == Some(*route.capacity()) {
            matches.has_operator_capacity = true;
            if prefer_capacity {
                break;
            }
        }
        let exact = route.legacy_route_key();
        let capacity = (!prefer_capacity && (exact != value || parsed_name.is_some()))
            .then(|| route.capacity().legacy_capacity_key());
        matches
            .literal
            .add(route, value, &exact, capacity.as_deref());
        if let Some((rows, parsed_name)) = matches.parsed_base.as_mut().zip(parsed_name.as_deref())
        {
            rows.add(route, parsed_name, &exact, capacity.as_deref());
        }
    }
    matches
}

/// Resolve settings before availability narrows the catalog. In particular,
/// an unavailable whole model must not fall through to a same-spelled effort.
pub(crate) struct LadderEntry {
    pub(crate) target: RouteTarget,
    pub(crate) pin: Option<cortexkit_role_routing::select::RouteRef>,
    prepass: Option<RouteTarget>,
    recovery: RouteTarget,
}

impl LadderEntry {
    pub(crate) fn resolve(
        entry: &str,
        facts: &[ModelFact],
        operator: bool,
        classifier: bool,
    ) -> Option<Self> {
        let parsed = crate::work_model_pin::parse_pin(entry, facts);
        if operator && !classifier {
            let pin = parsed?;
            let capacity = CapacityId::from_parts(pin.provider.as_str(), pin.model.as_str());
            let base = RouteId::with_capacity(capacity, None).to_owned_id();
            let matches = routes_named(facts, SettingsName::OperatorCapacity(capacity));
            let (target, recovery) = if matches.has_operator_capacity {
                (
                    RouteTarget::Capacity(capacity.to_owned_id()),
                    RouteTarget::Exact(base),
                )
            } else {
                let rows = RouteTarget::Rows(Arc::new(matches.literal.exact));
                (rows.clone(), rows)
            };
            Some(Self {
                prepass: Some(target.clone()),
                target,
                pin: Some(pin),
                recovery,
            })
        } else {
            let capacity = parsed
                .as_ref()
                .map(|pin| CapacityId::from_parts(pin.provider.as_str(), pin.model.as_str()));
            let operator_capacity = operator.then_some(capacity).flatten();
            let parsed_base = capacity
                .filter(|_| !operator && parsed.as_ref().is_some_and(|pin| pin.variant.is_some()));
            let NameMatches {
                literal,
                parsed_base,
                has_operator_capacity,
            } = routes_named(
                facts,
                SettingsName::Raw {
                    value: entry,
                    operator_capacity,
                    parsed_base,
                },
            );
            // The account-recovery gate used only the parsed pin's base spelling,
            // not the rest of the efforts a raw ladder entry can select.
            let recovery = if operator {
                match operator_capacity {
                    Some(capacity) if has_operator_capacity => {
                        RouteTarget::Exact(RouteId::with_capacity(capacity, None).to_owned_id())
                    }
                    Some(_) => RouteTarget::Rows(Arc::new(literal.exact.clone())),
                    None => RouteTarget::Rows(Arc::default()),
                }
            } else {
                RouteTarget::Rows(Arc::new(if parsed.is_some() {
                    parsed_base.as_ref().unwrap_or(&literal).exact.clone()
                } else {
                    HashSet::new()
                }))
            };
            let target = if classifier {
                RouteTarget::ClassifierOrder {
                    exact: Arc::new(literal.exact),
                    capacity_only: Arc::new(literal.capacity_only),
                    operator,
                }
            } else {
                literal.into_target()
            };
            // The account-aware pass uses the parsed model but does not force
            // a declared effort. The fallback order still tries the literal name.
            let prepass = parsed
                .as_ref()
                .map(|_| parsed_base.map_or_else(|| target.clone(), MatchedRows::into_target));
            Some(Self {
                target,
                pin: operator.then_some(parsed).flatten(),
                prepass,
                recovery,
            })
        }
    }

    pub(crate) fn variant(&self) -> Option<&str> {
        self.pin.as_ref().and_then(|pin| pin.variant.as_deref())
    }

    pub(crate) fn prepass(&self) -> Option<&RouteTarget> {
        self.prepass.as_ref()
    }

    pub(crate) fn owns_refusal(&self, target: &RouteTarget, route: RouteId<&str>) -> bool {
        target.names_route(route)
            || self.pin.as_ref().is_some_and(|pin| {
                pin.variant.as_deref().is_some_and(|effort| {
                    route
                        == RouteId::from_parts(
                            pin.provider.as_str(),
                            pin.model.as_str(),
                            Some(effort),
                        )
                })
            })
    }

    pub(crate) fn permits_recovery(&self, route: RouteId<&str>) -> bool {
        self.recovery.names_route(route)
    }
}

/// Only an available no-effort row can bring its sibling efforts into the attempt.
pub(crate) fn routes_matching(
    available: &RouteSet,
    facts: &[ModelFact],
    target: &RouteTarget,
) -> RouteSet {
    if let RouteTarget::Exact(route) = target {
        let mut only = RouteSet::default();
        if available.contains_exact(route.as_view()) {
            only.insert_exact(route.as_view());
        }
        return only;
    }
    let rows = available
        .exact()
        .map(RouteId::as_view)
        .filter(|&route| target.names_route(route));
    // Capacity-only inputs do not assert that a base catalog row exists.
    let bases = available
        .capacities()
        .map(|capacity| RouteId::with_capacity(capacity.as_view(), None))
        .filter(|&base| {
            !available.contains_exact(base)
                && target.names_route(base)
                && facts.iter().any(|fact| fact.route_id() == base)
        });
    rows.chain(bases).collect()
}

/// Request pin, then project pin, then a continuing model, then `mode`.
///
/// A present pin is a one-entry ladder: it does not fall through. `continuing`
/// holds the usable routes of the conversation's model. It is kept only while
/// `score` still accepts one of them; otherwise `mode` runs.
/// `mode` is the consumer's ladder or demand, supplied by the caller so a
/// ladder can keep the refusals `select_in_order` records.
pub(crate) fn select_ordered<T, PinE, ScoreE>(
    request_pin: Option<&str>,
    project_pin: Option<&str>,
    continuing: Option<RouteSet>,
    mut admit_pin: impl FnMut(&str) -> Result<T, PinE>,
    mut score: impl FnMut(&RouteSet) -> Result<T, ScoreE>,
    mode: impl FnOnce() -> Result<T, ScoreE>,
) -> Result<(T, OrderBasis), OrderFailure<PinE, ScoreE>> {
    if let Some(pin) = request_pin {
        return admit_pin(pin)
            .map(|selected| (selected, OrderBasis::RequestPin))
            .map_err(OrderFailure::Pin);
    }
    if let Some(pin) = project_pin {
        return admit_pin(pin)
            .map(|selected| (selected, OrderBasis::ProjectPin))
            .map_err(OrderFailure::Pin);
    }
    if let Some(only) = continuing.filter(|only| !only.is_empty()) {
        if let Ok(selected) = score(&only) {
            return Ok((selected, OrderBasis::Continuing));
        }
    }
    mode()
        .map(|selected| (selected, OrderBasis::Mode))
        .map_err(OrderFailure::Score)
}

/// The runner for a chosen route: the consumer's `runner` when it names one,
/// otherwise the first entry in array order that can run the route.
///
/// Module ids are not sorted, and session data does not choose the runner.
pub(crate) fn choose_runner<'a>(
    runners: &'a [crate::config_policy::RunnerPolicy],
    consumer_runner: Option<&str>,
    route: RouteId<&str>,
    runs: impl Fn(&crate::config_policy::RunnerPolicy, RouteId<&str>) -> bool,
) -> Option<&'a crate::config_policy::RunnerPolicy> {
    if let Some(module) = consumer_runner.filter(|module| !module.is_empty()) {
        return runners
            .iter()
            .find(|runner| runner.module == *module && runs(runner, route));
    }
    runners.iter().find(|runner| runs(runner, route))
}

/// Whether selection prices `route` as paid from subscription quota: it is
/// on the subscription list, and this selection is not priced per token.
pub(crate) fn subscription_covered(
    priced_per_token: bool,
    subscription_keys: &RouteSet,
    route: RouteId<&str>,
) -> bool {
    !priced_per_token && subscription_keys.contains(route)
}

/// Admission uses these route-local refusals after exclusions and before scoring,
/// including for pins. Neither an explicit model nor a quota retry lifts them.
#[cfg(test)]
pub(crate) fn candidate_rejections(
    facts: &[ModelFact],
    consumer: Option<Consumer>,
    allowed_providers: Option<&[String]>,
    subscription_plan_providers: Option<&std::collections::HashSet<String>>,
) -> HashMap<String, String> {
    candidate_rejections_priced(
        facts,
        consumer,
        false,
        allowed_providers,
        subscription_plan_providers,
        None,
    )
    .into_iter()
    .map(|(route, reason)| (route.legacy_route_key(), reason))
    .collect()
}

pub(crate) fn candidate_rejections_priced(
    facts: &[ModelFact],
    consumer: Option<Consumer>,
    priced_per_token: bool,
    allowed_providers: Option<&[String]>,
    subscription_plan_providers: Option<&std::collections::HashSet<String>>,
    metered_accounts: Option<&std::collections::HashSet<RouteId>>,
) -> HashMap<RouteId, String> {
    facts
        .iter()
        .filter_map(|fact| {
            let detail = if allowed_providers
                .is_some_and(|allowed| !allowed.contains(&fact.provider_id))
            {
                Some(format!("allowed_providers filter denies provider {}", fact.provider_id))
            } else if priced_per_token
                && !(fact.auth_methods.as_ref().is_some_and(|methods| methods.iter().any(|method| striatum_core::billing::is_api_metered_auth_method(method)))
                    && fact.billing_plane.as_ref().is_some_and(|plane| plane.is_api_metered())
                    && metered_accounts.map_or_else(
                        || subscription_plan_providers.is_some_and(|providers| !providers.contains(&fact.provider_id)),
                        |routes| routes.contains(&fact.route_id() as &dyn RouteLookup)))
            {
                Some(format!(
                    "consumer {} requires a priced-per-token account, known metered auth methods and a metered billing plane with a known output price",
                    consumer.map_or("pay_per_token", Consumer::exclusion_group)
                ))
            } else {
                None
            };
            detail.map(|detail| (fact.route_id().to_owned_id(), detail))
        })
        .collect()
}

pub(crate) fn describe_filter_refusal(
    mut error: striatum_core::model_router::NoRouteError,
) -> striatum_core::model_router::NoRouteError {
    use striatum_core::model_router::RouteFailureReason;
    if error.reason == RouteFailureReason::NoAvailableModel {
        let details: std::collections::BTreeSet<_> = error
            .rejected
            .iter()
            .filter_map(|route| route.detail.as_deref())
            .filter(|detail| {
                detail.starts_with("allowed_providers filter") || detail.starts_with("consumer ")
            })
            .collect();
        if !details.is_empty() {
            error.message = format!(
                "{}; no candidates remain after selection filters: {}",
                error.message,
                details.into_iter().collect::<Vec<_>>().join("; ")
            );
        }
    }
    error
}

pub(crate) fn deserialize_allowed_providers<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let ids = Vec::<String>::deserialize(deserializer)
        .map_err(|error| D::Error::custom(format!("allowed_providers: {error}")))?;
    let distinct: std::collections::HashSet<_> = ids.iter().collect();
    if ids.is_empty()
        || distinct.len() != ids.len()
        || ids.iter().any(|id| {
            id.trim().is_empty() || id.contains('/') || id.chars().any(char::is_whitespace)
        })
    {
        return Err(D::Error::custom(
            "allowed_providers must be a non-empty array of distinct non-empty provider ids",
        ));
    }
    Ok(Some(ids))
}

#[cfg(test)]
mod candidate_tests {
    use super::*;
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
    use std::collections::{BTreeMap, HashSet};
    use std::sync::{Arc, Mutex};
    use striatum_core::route_state_store::CredentialEntitlementFence;
    use striatum_core::{ModelRouteStateSnapshot, ModelRoutingPolicyInput};

    fn row(id: &str, kind: &str, method: &str) -> ListedCredential {
        ListedCredential {
            id: id.into(),
            credential_type: kind.into(),
            auth_method: Some(method.into()),
            provider_ids: vec!["example".into()],
            categories: vec!["llm-provider".into()],
            state: "active".into(),
            account_id: Some(id.into()),
            ..Default::default()
        }
    }

    fn prepare(
        rows: Vec<ListedCredential>,
        fences: &[CredentialEntitlementFence],
        policy: ModelRoutingPolicyInput,
    ) -> (Candidates, ModelRouteStateSnapshot) {
        let mut credentials = crate::broca_credentials::BrocaCredentials::default();
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "candidate-facts".into(),
                credentials: rows,
                ..Default::default()
            },
            1000,
        );
        let credentials = Arc::new(Mutex::new(credentials));
        let mut snapshot = ModelRouteStateSnapshot {
            now: 1000.0,
            ..Default::default()
        };
        let result = prepare_candidates(
            &[
                crate::tests::fact("example", "model"),
                crate::tests::fact("other", "model"),
            ],
            &mut snapshot,
            RouteSet::from_capacities([
                striatum_core::CapacityId::from_parts("example", "model").to_owned_id()
            ]),
            Default::default(),
            CandidateSource::Vault {
                credentials: &credentials,
                fences,
                stale: &[],
                defer_pool_pin: false,
                keyless_routes: None,
            },
            false,
            Some(Consumer::Mason),
            false,
            None,
            None,
            &policy,
            &BTreeMap::new(),
            None,
        );
        (result, snapshot)
    }

    #[test]
    fn snapshot_candidate_preparation_keeps_eligibility_route_local() {
        use striatum_core::model_router::{
            admit_routes, resolve_legacy_route_states, LegacyRouteState, RouteRuntimeState,
        };
        use striatum_core::provider_model_spec::ExclusionPolicy;
        let mut effort = crate::tests::fact("p", "team");
        effort.variant = Some("small".into());
        let model = crate::tests::fact("p", "team/small");
        let mut original = ModelRouteStateSnapshot {
            now: 1_000.0,
            legacy_routes: HashMap::from([(
                "p/team/small".into(),
                LegacyRouteState {
                    capacity_key: "p".into(),
                    provider_id: "p".into(),
                    model_id: "different".into(),
                    variant: None,
                    state: RouteRuntimeState {
                        cooldown_until: Some(5_000.0),
                        quota_exhausted_until: Some(6_000.0),
                        failure_backoff_until: Some(7_000.0),
                        ..Default::default()
                    },
                },
            )]),
            ..Default::default()
        };
        resolve_legacy_route_states(&mut original, &[effort.clone(), model.clone()]);
        let credentials = Arc::new(Mutex::new(
            crate::broca_credentials::BrocaCredentials::default(),
        ));
        let mut snapshot = original.clone();
        prepare_candidates(
            std::slice::from_ref(&model),
            &mut snapshot,
            RouteSet::default(),
            Default::default(),
            CandidateSource::Vault {
                credentials: &credentials,
                fences: &[],
                stale: &[],
                defer_pool_pin: false,
                keyless_routes: None,
            },
            false,
            Some(Consumer::Mason),
            false,
            None,
            None,
            &ModelRoutingPolicyInput::default(),
            &BTreeMap::new(),
            None,
        );
        assert_eq!(snapshot.by_route.len(), 1);
        let state = snapshot.route_state(model.route_id()).unwrap();
        assert_eq!(
            *state,
            RouteRuntimeState {
                statically_routable: Some(false),
                ..Default::default()
            }
        );
        assert_eq!(snapshot.unresolved_routes, original.unresolved_routes);
        let historical = snapshot.unresolved_route_state(model.route_id()).unwrap();
        assert_eq!(snapshot.route_state(effort.route_id()), Some(historical));
        assert_eq!(
            (
                historical.statically_routable,
                historical.cooldown_until,
                historical.quota_exhausted_until,
                historical.failure_backoff_until
            ),
            (None, Some(5_000.0), Some(6_000.0), Some(7_000.0))
        );

        // Clear the credential refusal to see each historical deadline in scoring.
        snapshot
            .capacity_state_mut(*model.route_id().capacity())
            .unwrap()
            .credential_refusal = None;
        let unrelated = crate::tests::fact("p", "unrelated");
        let facts = [model, effort, unrelated];
        let available = facts.iter().map(ModelFact::route_id).collect();
        for (now, reason) in [
            (1_000.0, "cooldown_active"),
            (5_000.0, "quota_exhausted"),
            (6_000.0, "backoff_active"),
        ] {
            snapshot.now = now;
            let admission = admit_routes(
                &facts,
                Some(&snapshot),
                ExclusionPolicy::none(),
                None,
                &available,
                &striatum_core::ModelRequirements { iq: 0.0, eq: 0.0 },
                &Default::default(),
            );
            assert_eq!(admission.admitted.len(), 1);
            assert_eq!(
                admission.admitted[0].route.id().as_view(),
                facts[2].route_id()
            );
            assert_eq!(admission.rejected.len(), 2);
            for fact in &facts[..2] {
                assert!(admission.rejected.iter().any(|row| {
                    row.route_id.as_view() == fact.route_id() && row.reason == reason
                }));
            }
        }
    }

    #[test]
    fn availability_identity_chat_classification_reaches_sibling_but_not_colliding_model() {
        for (blocked_effort, requested_effort, chat_sibling) in
            [("low", "high", false), ("high", "low", true)]
        {
            let mut specialist = crate::tests::fact("p", "m");
            specialist.variant = Some(blocked_effort.into());
            specialist.model_type = Some("embedding".into());
            let collision = crate::tests::fact("p", &format!("m/{blocked_effort}"));
            let mut facts = vec![specialist, collision];
            if chat_sibling {
                let mut chat = crate::tests::fact("p", "m");
                chat.variant = Some(requested_effort.into());
                facts.push(chat);
            }
            let credentials = Arc::new(Mutex::new(
                crate::broca_credentials::BrocaCredentials::default(),
            ));
            let mut snapshot = ModelRouteStateSnapshot::default();
            let candidates = prepare_candidates(
                &facts,
                &mut snapshot,
                facts.iter().map(ModelFact::route_id).collect(),
                Default::default(),
                CandidateSource::Vault {
                    credentials: &credentials,
                    fences: &[],
                    stale: &[],
                    defer_pool_pin: false,
                    keyless_routes: None,
                },
                false,
                None,
                false,
                None,
                None,
                &ModelRoutingPolicyInput::default(),
                &BTreeMap::new(),
                None,
            );
            let run = |pin: &str| {
                crate::work_model_pin::select_with_availability(
                    pin,
                    SelectModelRouteInput {
                        facts: facts.clone(),
                        available_models: candidates.available.clone(),
                        target_agent: "fixture".into(),
                        target_is_head: false,
                        requirements: ModelRequirements { iq: 0.0, eq: 0.0 },
                        runtime_snapshot: None,
                        exclude_route_keys: vec![],
                        computed_operator_exclusions: Vec::new(),
                        operator_exclude_keys: vec![],
                        required_capabilities: None,
                        is_subscription_route: None,
                        min_best_effort_adequacy: None,
                        prefer_prompt_cache: false,
                        providers_without_prompt_cache: Default::default(),
                        providers_without_cache_write_reports: Default::default(),
                    },
                    &striatum_core::DEFAULT_ROUTING_CONFIG,
                    None,
                    None,
                    &BTreeMap::new(),
                    &candidates.rejected,
                    false,
                    false,
                )
            };
            let refused = run(&format!("p/m:{requested_effort}"))
                .err()
                .expect("model is not chat-eligible");
            assert_eq!(refused.code, "not_chat_model:embedding");
            assert_eq!(refused.message, "p/m: not_chat_model:embedding");
            let selected = run(&format!("p/m/{blocked_effort}"))
                .unwrap_or_else(|refused| panic!("{}", refused.message));
            assert_eq!(selected.route_id.as_view(), facts[1].route_id());
        }
    }

    #[test]
    fn subscription_uses_the_vault_type_per_account_without_an_auth_file() {
        let (candidates, _) = prepare(
            vec![row("opaque-a", "oauth", "oauth")],
            &[],
            Default::default(),
        );
        assert!(candidates
            .subscription_keys
            .contains(RouteId::from_parts("example", "model", None)));
        let (candidates, _) = prepare(
            vec![row("opaque-b", "apikey", "oauth")],
            &[],
            Default::default(),
        );
        assert!(
            candidates.subscription_keys.is_empty(),
            "auth method is not the vault credential type"
        );
        let (candidates, _) = prepare(
            vec![row("opaque-b", "apikey", "apikey")],
            &[],
            ModelRoutingPolicyInput {
                subscription: vec!["example".into()],
                ..Default::default()
            },
        );
        assert!(candidates
            .subscription_keys
            .contains(RouteId::from_parts("example", "model", None)));
    }

    #[test]
    fn losing_subscription_accounts_never_authorizes_a_metered_key() {
        let fence = CredentialEntitlementFence {
            provider_id: "example".into(),
            credential_id: "login".into(),
            code: "ENTITLEMENT_ERROR".into(),
            listing_fingerprint: None,
            observed_at_ms: 999,
            console_credit_micros_at_refusal: None,
        };
        let (candidates, snapshot) = prepare(
            vec![
                row("login", "oauth", "oauth"),
                row("key", "apikey", "apikey"),
            ],
            &[fence],
            Default::default(),
        );
        assert!(candidates
            .subscription_keys
            .contains(RouteId::from_parts("example", "model", None)));
        let mark = snapshot.by_capacity
            [&striatum_core::CapacityId::from_parts("example".to_owned(), "model".to_owned())]
            .credential_refusal
            .as_ref()
            .unwrap();
        assert_eq!(mark.reason, "credential_unentitled");
        assert_eq!(mark.credential_ids, ["login"]);
    }

    #[test]
    fn a_model_name_stands_for_its_variants_and_no_longer_model_id() {
        let mut facts = ["team", "team", "team/small", "teams"]
            .map(|model| crate::tests::fact("example", model));
        facts[1].variant = Some("high".into());
        let available: RouteSet = facts.iter().map(ModelFact::route_id).collect();
        for (name, routes) in [
            ("example/team", &["example/team", "example/team/high"][..]),
            ("example/team/high", &["example/team/high"][..]),
            ("example/team/small", &["example/team/small"][..]),
        ] {
            let expected: HashSet<String> = routes.iter().map(|key| (*key).to_owned()).collect();
            assert_eq!(
                routes_matching(
                    &available,
                    &facts,
                    &LadderEntry::resolve(name, &facts, false, false)
                        .unwrap()
                        .target
                )
                .exact()
                .map(RouteId::legacy_route_key)
                .collect::<HashSet<_>>(),
                expected,
                "{name}"
            );
        }
        assert!(routes_matching(
            &available,
            &facts,
            &LadderEntry::resolve("example", &facts, false, false)
                .unwrap()
                .target
        )
        .is_empty());
    }

    #[test]
    fn a_provider_without_an_account_set_is_not_eligible() {
        let (_, snapshot) = prepare(Vec::new(), &[], Default::default());
        assert_eq!(
            snapshot.by_capacity
                [&striatum_core::CapacityId::from_parts("example".to_owned(), "model".to_owned())]
                .credential_refusal
                .as_ref()
                .unwrap()
                .reason,
            "no_eligible_account"
        );
    }

    #[test]
    fn empty_provider_ids_resolve_only_one_catalog_vendor_from_serves() {
        let mut credential = row("chatgpt:openai", "oauth", "oauth");
        credential.provider_ids.clear();
        credential.serves = vec!["example".into()];
        let (candidates, snapshot) = prepare(vec![credential.clone()], &[], Default::default());
        assert!(candidates
            .subscription_keys
            .contains(RouteId::from_parts("example", "model", None)));
        assert!(snapshot
            .by_capacity
            .get(&striatum_core::CapacityId::from_parts(
                "example".to_owned(),
                "model".to_owned()
            ))
            .and_then(|state| state.credential_refusal.as_ref())
            .is_none());
        credential.serves.push("other".into());
        let (_, snapshot) = prepare(vec![credential.clone()], &[], Default::default());
        assert_eq!(
            snapshot.by_capacity
                [&striatum_core::CapacityId::from_parts("example".to_owned(), "model".to_owned())]
                .credential_refusal
                .as_ref()
                .unwrap()
                .reason,
            "no_eligible_account"
        );
        credential.id = "example".into();
        credential.serves = vec!["absent-vendor".into()];
        let (_, snapshot) = prepare(vec![credential], &[], Default::default());
        assert_eq!(
            snapshot.by_capacity
                [&striatum_core::CapacityId::from_parts("example".to_owned(), "model".to_owned())]
                .credential_refusal
                .as_ref()
                .unwrap()
                .reason,
            "no_eligible_account"
        );
    }
}

#[cfg(test)]
mod order_unit_tests {
    use super::{choose_runner, select_ordered, OrderBasis, OrderFailure};
    use crate::config_policy::RunnerPolicy;
    use striatum_core::{RouteId, RouteSet};

    fn runners(modules: &[&str]) -> Vec<RunnerPolicy> {
        modules
            .iter()
            .map(|module| RunnerPolicy {
                harness: None,
                module: (*module).to_owned(),
                routes: None,
                tool_capabilities: Vec::new(),
                via_vault: false,
            })
            .collect()
    }

    #[test]
    fn order_is_request_pin_then_project_pin_then_continuing_then_mode() {
        let continuing = || Some([RouteId::from_parts("c", "m", None)].into_iter().collect());
        let admit = |pin: &str| Ok::<_, &str>(format!("pin:{pin}"));
        let score = |set: &RouteSet| Ok::<_, &str>(format!("score:{}", set.exact().count()));
        let mode = || Ok::<_, &str>("mode".to_owned());

        let (chosen, basis) =
            select_ordered(Some("a/m"), Some("b/m"), continuing(), admit, score, mode).unwrap();
        assert_eq!(
            (chosen, basis),
            ("pin:a/m".to_owned(), OrderBasis::RequestPin)
        );

        let admit = |pin: &str| Ok::<_, &str>(format!("pin:{pin}"));
        let score = |set: &RouteSet| Ok::<_, &str>(format!("score:{}", set.exact().count()));
        let mode = || Ok::<_, &str>("mode".to_owned());
        let (chosen, basis) =
            select_ordered(None, Some("b/m"), continuing(), admit, score, mode).unwrap();
        assert_eq!(
            (chosen, basis),
            ("pin:b/m".to_owned(), OrderBasis::ProjectPin)
        );

        let admit = |pin: &str| Ok::<_, &str>(format!("pin:{pin}"));
        let score = |set: &RouteSet| Ok::<_, &str>(format!("score:{}", set.exact().count()));
        let mode = || Ok::<_, &str>("mode".to_owned());
        let (chosen, basis) = select_ordered(None, None, continuing(), admit, score, mode).unwrap();
        assert_eq!(basis, OrderBasis::Continuing);
        assert_eq!(chosen, "score:1");

        let admit = |pin: &str| Ok::<_, &str>(format!("pin:{pin}"));
        let score = |set: &RouteSet| Ok::<_, &str>(format!("score:{}", set.exact().count()));
        let mode = || Ok::<_, &str>("mode".to_owned());
        let (chosen, basis) = select_ordered(None, None, None, admit, score, mode).unwrap();
        assert_eq!((chosen, basis), ("mode".to_owned(), OrderBasis::Mode));
    }

    #[test]
    fn a_continuing_model_that_is_no_longer_allowed_falls_through_to_mode() {
        let (chosen, basis) = select_ordered(
            None,
            None,
            Some([RouteId::from_parts("a", "m", None)].into_iter().collect()),
            |_: &str| Ok::<_, &str>("pin"),
            |_: &RouteSet| Err("not allowed"),
            || Ok::<_, &str>("mode"),
        )
        .unwrap();
        assert_eq!((chosen, basis), ("mode", OrderBasis::Mode));
    }

    #[test]
    fn a_request_pin_does_not_fall_through() {
        let error = select_ordered(
            Some("a/m"),
            Some("b/m"),
            None,
            |_: &str| Err("refused"),
            |_: &RouteSet| Ok::<_, &str>("score"),
            || Ok::<_, &str>("mode"),
        )
        .unwrap_err();
        assert!(matches!(error, OrderFailure::Pin("refused")));
    }

    #[test]
    fn runner_choice_uses_the_consumer_then_array_order_not_module_id_order() {
        let listed = runners(&["zeta-runner", "alpha-runner"]);
        let runs = |_: &RunnerPolicy, _: RouteId<&str>| true;
        assert_eq!(
            choose_runner(&listed, None, RouteId::from_parts("p", "m", None), runs)
                .unwrap()
                .module,
            "zeta-runner"
        );
        assert_eq!(
            choose_runner(
                &listed,
                Some("alpha-runner"),
                RouteId::from_parts("p", "m", None),
                runs
            )
            .unwrap()
            .module,
            "alpha-runner"
        );
        // A runner the route cannot use is skipped when the consumer named none.
        let runs = |runner: &RunnerPolicy, _: RouteId<&str>| runner.module == "alpha-runner";
        assert_eq!(
            choose_runner(&listed, None, RouteId::from_parts("p", "m", None), runs)
                .unwrap()
                .module,
            "alpha-runner"
        );
    }
}

#[cfg(test)]
#[path = "select_policy/ladder_tests.rs"]
mod ladder_tests;
