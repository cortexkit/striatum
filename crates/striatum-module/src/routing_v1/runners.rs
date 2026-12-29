//! One effective view of operator runner policy and verified runner facts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_role_llm_runner::serves::absent_reasons;
use cortexkit_role_routing::head_choices::EmptyReason;
use serde::Serialize;
use striatum_core::RouteStateStore;
use striatum_core::{make_route_key, provider_model_spec::CompiledSpecs, ModelFact};

use crate::{
    broca_credentials::{credential_serves_fact, AuthCatalog, BrocaCredentials},
    config_policy::RunnerPolicy,
};

mod admission;
mod catalog_attestations;
mod decision_accounts;
mod describe_cache;
pub(crate) mod enrollment;
mod harness_choice;
mod serves_cache;
pub(crate) use harness_choice::empty_reachable;
pub(crate) use harness_choice::{TaskNeeds, TaskRunnerDiagnostics};
mod harness_facts;
#[cfg(test)]
mod harness_facts_tests;
pub(crate) mod placements;
#[cfg(test)]
mod placements_tests;
#[cfg(test)]
#[path = "runners/watch_tests.rs"]
mod watch_tests;
#[cfg(test)]
pub(crate) use admission::fetch_describe;
pub(crate) use admission::{refresh_admission_tiers, tier_view_unknown, AdmissionDescribes};
use catalog_attestations::CatalogAttestations;
#[cfg(test)]
pub(crate) use decision_accounts::fixture_role as fixture_decision_role;
pub(crate) use decision_accounts::DecisionAccounts;
pub(in crate::routing_v1) use decision_accounts::{pooled_api_key_route, POOL_LOGIN_METHOD};
pub(crate) use describe_cache::DescribeCache;
pub(crate) use harness_facts::RunnerDeclaration;
use serves_cache::{IndexedEntry, ListStatus};
pub(crate) use serves_cache::{ListAbsences, RunnerServes};

pub(crate) enum PickerLists {
    Pending,
    /// Every relevant program is explicitly absent. An unknown runner reason
    /// still rules out diagnosing a login or settings problem.
    ProgramAbsent(Option<EmptyReason>),
    /// At least one harness has a current list. `any_entry` says whether one of
    /// those lists names a provider at all.
    Ready {
        any_entry: bool,
    },
    Unknown,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct EffectiveRunner {
    #[serde(flatten)]
    pub policy: RunnerPolicy,
    pub follows_account_choice: bool,
    #[serde(skip)]
    pub routed_accounts: Vec<String>,
    #[serde(skip)]
    unrouted_pools: Option<std::sync::Arc<std::collections::HashSet<striatum_core::CapacityId>>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub harnesses: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_harness: Option<String>,
    #[serde(skip_serializing_if = "is_true")]
    pub starts_sessions: bool,
    #[serde(skip)]
    wire_declaration: Option<RunnerDeclaration>,
    #[serde(skip)]
    route_policy: Option<std::sync::Arc<CompiledSpecs>>,
    #[serde(skip)]
    reachable_models: std::collections::HashSet<striatum_core::CapacityId>,
    #[serde(skip)]
    statically_reachable_models: std::collections::HashSet<striatum_core::CapacityId>,
    #[serde(skip)]
    keyless_models: std::collections::HashSet<striatum_core::CapacityId>,
    #[serde(skip)]
    serves_status: BTreeMap<Option<String>, ListStatus>,
    #[serde(skip)]
    no_account_models: std::collections::HashSet<striatum_core::CapacityId>,
    #[serde(skip)]
    harness_choices: Option<Vec<harness_choice::Candidate>>,
    #[serde(skip)]
    placement_baseline: Option<Box<EffectiveRunner>>,
    #[serde(skip)]
    shared_placement_key: bool,
}

pub(crate) fn can_offer_account(
    module: &str,
    follows_account_choice: bool,
    row: &cortexkit_claustrum_client::ListedCredential,
) -> bool {
    // Broca's subscription candidates require a vault provider account id;
    // API-key and company-gateway candidates instead fall back to the
    // credential id, because Broca offers each key as its own account. Insula's
    // credentialRef join cannot supply metadata to Broca's separate listing.
    // Replace the module-specific rule with a runner declaration capability
    // such as candidates_require_provider_account when the contract exposes it.
    // This temporary compatibility bridge uses the legacy wire's runner name
    // until the declaration can advertise that candidate requirement.
    module != crate::legacy_wire::BROCA
        || !follows_account_choice
        || matches!(row.auth_method.as_deref(), Some("apikey" | "gateway"))
        || row.account_id.is_some()
}

fn is_true(value: &bool) -> bool {
    *value
}

impl EffectiveRunner {
    pub(crate) fn picker_lists(
        &self,
        credentials: &BrocaCredentials,
        selected: Option<&str>,
        now_ms: u64,
    ) -> PickerLists {
        let absences = credentials.runner_list_absences.get(&self.policy.module);
        let serves = credentials.runner_serves.get(&self.policy.module);
        let (mut current, mut any_entry) = (false, false);
        let mut all_absent = true;
        let (mut not_installed, mut unknown_reason) = (false, false);
        for (harness, status) in &self.serves_status {
            let relevant = match selected {
                Some(selected) => Some(selected) == harness.as_deref(),
                None => self.wire_declaration.as_ref().is_none_or(|declaration| {
                    offers_starting_harness(declaration, harness.as_deref())
                }),
            };
            if !relevant {
                continue;
            }
            if matches!(status, ListStatus::Ready) {
                current = true;
                any_entry |= serves.is_some_and(|serves| serves.lists_any(harness.as_deref()));
                let reason = harness.as_deref().and_then(|name| {
                    serves.and_then(|serves| serves.absent_reason(name, now_ms as i64))
                });
                match reason {
                    Some(absent_reasons::NOT_INSTALLED) => not_installed = true,
                    Some(absent_reasons::SWITCHED_OFF) => {}
                    Some(_) => unknown_reason = true,
                    None => all_absent = false,
                }
            } else if absences.is_some_and(|absences| absences.pending(harness, now_ms as i64)) {
                return PickerLists::Pending;
            } else {
                all_absent = false;
            }
        }
        if !current {
            PickerLists::Unknown
        } else if all_absent {
            PickerLists::ProgramAbsent((!unknown_reason).then_some(if not_installed {
                EmptyReason::ProgramNotInstalled
            } else {
                EmptyReason::ProgramSwitchedOff
            }))
        } else {
            PickerLists::Ready { any_entry }
        }
    }

    pub(crate) fn reaches_picker_model(&self, capacity: striatum_core::CapacityId<&str>) -> bool {
        self.reachable_models
            .contains(&capacity as &dyn striatum_core::model_identity::CapacityLookup)
    }

    pub(super) fn wire_declaration(&self) -> Option<&RunnerDeclaration> {
        self.wire_declaration.as_ref()
    }

    pub(crate) fn has_keyless_model(&self, capacity: striatum_core::CapacityId<&str>) -> bool {
        self.keyless_models
            .contains(&capacity as &dyn striatum_core::model_identity::CapacityLookup)
    }
    pub(crate) fn selection_harness(&self, requested: Option<&str>) -> Option<String> {
        if let Some(requested) = requested {
            return self
                .harnesses
                .iter()
                .find(|harness| harness.as_str() == requested)
                .cloned();
        }
        self.default_harness
            .clone()
            .or_else(|| match self.harnesses.as_slice() {
                [only] => Some(only.clone()),
                _ => None,
            })
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Registry {
    pub entries: Vec<EffectiveRunner>,
}

/// Session selection keeps placements distinct; module-scoped operations keep
/// reading the first configured entry, as they did before harness placements.
pub(crate) trait RunnerKey {
    fn matches(&self, runner: &EffectiveRunner) -> bool;
}

impl RunnerKey for str {
    fn matches(&self, runner: &EffectiveRunner) -> bool {
        self == runner.policy.module
    }
}

impl RunnerKey for String {
    fn matches(&self, runner: &EffectiveRunner) -> bool {
        self.as_str() == runner.policy.module
    }
}

impl RunnerKey for RunnerPolicy {
    fn matches(&self, runner: &EffectiveRunner) -> bool {
        self.module == runner.policy.module
            && self.harness == runner.policy.harness
            && (!runner.shared_placement_key || self.routes == runner.policy.routes)
    }
}

fn placement_routes(
    config: Option<&crate::config_overrides::LiveConfig>,
    policy: &RunnerPolicy,
) -> Option<Arc<CompiledSpecs>> {
    config
        .and_then(|config| config.runner_routes(policy).cloned())
        .or_else(|| {
            // Project intersections are not part of the published user config.
            policy
                .routes
                .as_deref()
                .map(|routes| Arc::new(placements::compile(routes)))
        })
}

fn offers_starting_harness(declaration: &RunnerDeclaration, harness: Option<&str>) -> bool {
    harness.is_none()
        || !declaration
            .limits_for_harness(harness)
            .is_ok_and(|limits| limits.starts_sessions == Some(false))
}

/// Collect fresh lists for the selected harness, or for all starting harnesses
/// when the caller has not selected one. Account admission without a decision
/// also uses harnesses that attach to an existing session rather than starting one.
fn serving_entries<'a>(
    credentials: &'a BrocaCredentials,
    module: &str,
    declaration: Option<&RunnerDeclaration>,
    selected: Option<&str>,
    now_ms: u64,
    include_non_starting: bool,
) -> BTreeMap<&'a str, Vec<&'a IndexedEntry>> {
    let mut by_provider = BTreeMap::<_, Vec<_>>::new();
    if let (Some(declaration), Some(serves)) = (declaration, credentials.runner_serves.get(module))
    {
        for (harness, entries) in serves.lists(now_ms as i64) {
            if !match (harness, declaration.harnesses.as_deref()) {
                (Some(name), Some(names)) => names.iter().any(|known| known == name),
                (None, None) => true,
                _ => false,
            } {
                continue;
            }
            if selected.is_some_and(|selected| Some(selected) != harness) {
                continue;
            }
            if !include_non_starting
                && selected.is_none()
                && !offers_starting_harness(declaration, harness)
            {
                continue;
            }
            for entry in entries {
                by_provider
                    .entry(entry.provider.as_str())
                    .or_default()
                    .push(entry);
            }
        }
    }
    by_provider
}

fn has_usable_login(
    config: Option<&crate::config_overrides::LiveConfig>,
    credentials: &BrocaCredentials,
    catalog: &AuthCatalog,
    module: &str,
    follows_account_choice: bool,
    fact: &ModelFact,
    sign_in_required: Option<&BTreeSet<String>>,
    unoffered: &mut bool,
) -> bool {
    let eligible = |row: &cortexkit_claustrum_client::ListedCredential| {
        row.auth_method.as_deref().is_some_and(|method| {
            fact.billing_plane
                .as_ref()
                .is_none_or(|plane| method == plane.auth_method)
        })
    };
    let mut usable = |row: &cortexkit_claustrum_client::ListedCredential| {
        if !eligible(row) || sign_in_required.is_some_and(|ids| ids.contains(&row.id)) {
            return false;
        }
        let offers = can_offer_account(module, follows_account_choice, row);
        *unoffered |= !offers;
        offers
    };
    if let Some(config) = config {
        return crate::serving_index::ServingIndex::runner_fact(config, credentials, fact, catalog)
            .runner
            .iter()
            .any(|row| usable(&credentials.listed_credentials()[row.index]));
    }
    credentials
        .listed_credentials()
        .iter()
        .filter(|row| credential_serves_fact(row, fact, catalog, credentials))
        .any(usable)
}

pub(crate) struct RunnerPolicies<'a> {
    policies: Vec<RunnerPolicy>,
    config: Option<&'a crate::config_overrides::LiveConfig>,
    consumer: Option<&'a crate::config_policy::ConsumerPolicy>,
    auto_enroll: bool,
    sign_in_required: Option<&'a BTreeMap<String, BTreeSet<String>>>,
}

impl<'a> RunnerPolicies<'a> {
    pub(crate) fn for_consumer(
        config: &'a crate::config_overrides::LiveConfig,
        consumer: &'a crate::config_policy::ConsumerPolicy,
    ) -> Self {
        Self {
            policies: config.v1_runners(),
            config: Some(config),
            consumer: Some(consumer),
            auto_enroll: true,
            sign_in_required: None,
        }
    }

    fn enrolled(&self, credentials: &BrocaCredentials, now_ms: u64) -> Vec<RunnerPolicy> {
        let global = if self.auto_enroll {
            enrollment::policies_at(&self.policies, credentials, now_ms as i64)
        } else {
            self.policies.clone()
        };
        let policies = self
            .consumer
            .and_then(|consumer| consumer.runners.as_ref())
            .map_or(global.clone(), |entries| {
                entries
                    .iter()
                    .filter(|entry| global.iter().any(|allowed| allowed.module == entry.module))
                    .cloned()
                    .collect()
            });
        policies
            .into_iter()
            .filter(|policy| {
                enrollment::declaration_available_at(&policy.module, credentials, now_ms as i64)
            })
            .collect()
    }
}

impl<'a> From<&'a crate::config_overrides::LiveConfig> for RunnerPolicies<'a> {
    fn from(config: &'a crate::config_overrides::LiveConfig) -> Self {
        Self {
            policies: config.v1_runners(),
            config: Some(config),
            consumer: None,
            auto_enroll: true,
            sign_in_required: None,
        }
    }
}

impl From<Vec<RunnerPolicy>> for RunnerPolicies<'_> {
    fn from(policies: Vec<RunnerPolicy>) -> Self {
        // Compatibility source compiles per call; request paths must pass their LiveConfig.
        Self {
            policies,
            config: None,
            consumer: None,
            auto_enroll: false,
            sign_in_required: None,
        }
    }
}

/// What all runners of one build are worked out from, and what the harnesses of
/// one module have in common. Which models a harness runs comes from its own
/// list alone. Whether a login here can pay for such a model doesn't depend on
/// the harness, so it's asked once for a module.
struct Reach<'a> {
    config: Option<&'a crate::config_overrides::LiveConfig>,
    sign_in_required: Option<&'a BTreeMap<String, BTreeSet<String>>>,
    credentials: &'a BrocaCredentials,
    catalog: AuthCatalog,
    rows: Vec<ReachRow<'a>>,
    now_ms: u64,
    /// By module and whether it follows the choice of an account, one answer for
    /// each row that some harness needed it for.
    logins: std::cell::RefCell<BTreeMap<(String, bool), LoginAnswers>>,
}

struct ReachRow<'a> {
    fact: &'a ModelFact,
    route: String,
}

type LoginAnswers = Vec<Option<LoginReach>>;

#[derive(Clone, Copy)]
struct LoginReach {
    usable: bool,
    /// A login would serve, but the runner can't offer its account.
    unoffered: bool,
}

impl<'a> Reach<'a> {
    fn new(
        source: &RunnerPolicies<'a>,
        credentials: &'a BrocaCredentials,
        facts: &'a [ModelFact],
        now_ms: u64,
    ) -> Self {
        #[cfg(test)]
        crate::test_thread_state::lifecycle_probe(|probe| {
            if let Some(logins) = &probe.reach_logins {
                let free = logins.try_lock().is_ok();
                probe.reach_lock_free.lock().unwrap().push(free);
            }
        });
        Self {
            config: source.config,
            sign_in_required: source.sign_in_required,
            credentials,
            catalog: facts.iter().collect(),
            rows: facts
                .iter()
                .map(|fact| ReachRow {
                    fact,
                    route: make_route_key(
                        &fact.provider_id,
                        &fact.model_id,
                        fact.variant.as_deref(),
                    ),
                })
                .collect(),
            now_ms,
            logins: Default::default(),
        }
    }

    /// The harness that a session starts on when the request names none.
    fn starting_harness<'b>(&'b self, module: &str, requested: Option<&'b str>) -> Option<&'b str> {
        requested.or_else(|| {
            let declaration = self
                .credentials
                .runner_declarations
                .get(module)?
                .as_contract();
            declaration.default_harness.as_deref().or_else(|| {
                match declaration.harnesses.as_deref() {
                    Some([only]) => Some(only.as_str()),
                    _ => None,
                }
            })
        })
    }

    fn login(&self, module: &str, follows_account_choice: bool, position: usize) -> LoginReach {
        let mut logins = self.logins.borrow_mut();
        let answers = logins
            .entry((module.to_owned(), follows_account_choice))
            .or_insert_with(|| vec![None; self.rows.len()]);
        *answers[position].get_or_insert_with(|| {
            #[cfg(test)]
            LOGIN_CHECKS.with(|checks| checks.set(checks.get() + 1));
            let fact = self.rows[position].fact;
            let mut unoffered = false;
            let usable = has_usable_login(
                self.config,
                self.credentials,
                &self.catalog,
                module,
                follows_account_choice,
                fact,
                self.sign_in_required
                    .and_then(|rows| rows.get(&fact.provider_id)),
                &mut unoffered,
            );
            LoginReach { usable, unoffered }
        })
    }

    /// What `policy`'s module can run on the harness `selected`, or on all
    /// harnesses that start sessions.
    fn runner(&self, mut policy: RunnerPolicy, selected: Option<&str>) -> EffectiveRunner {
        let (credentials, now_ms) = (self.credentials, self.now_ms);
        let wire_declaration = credentials.runner_declarations.get(&policy.module);
        let declaration = wire_declaration.map(RunnerDeclaration::as_contract);
        let follows_account_choice =
            declaration.map_or(policy.via_vault, |d| d.follows_account_choice);
        let starts_sessions =
            wire_declaration.is_none_or(|d| match d.limits_for_harness(selected) {
                Ok(limits) => limits.starts_sessions == Some(true),
                Err(error) => {
                    report_harness_limits_once(&policy.module, &error);
                    d.starts_sessions
                }
            });
        let listing_usable = credentials.listing_serves_selection(now_ms);
        let serves = credentials.runner_serves.get(&policy.module);
        let serves_status = match declaration.and_then(|d| d.harnesses.as_ref()) {
            Some(harnesses) => harnesses.iter().cloned().map(Some).collect::<Vec<_>>(),
            None => vec![None],
        }
        .into_iter()
        .map(|harness| {
            let status = serves.map_or(ListStatus::Missing, |serves| {
                serves.status(harness.as_deref(), now_ms as i64)
            });
            (harness, status)
        })
        .collect();
        let entries = serving_entries(
            credentials,
            &policy.module,
            wire_declaration,
            selected,
            now_ms,
            false,
        );
        let mut statically_reachable_models = std::collections::HashSet::new();
        let mut reachable_models = std::collections::HashSet::new();
        let mut keyless_models = std::collections::HashSet::new();
        let mut no_account_models = std::collections::HashSet::new();
        for (position, row) in self.rows.iter().enumerate() {
            let fact = row.fact;
            let Some(entries) = entries.get(fact.provider_id.as_str()) else {
                continue;
            };
            // The current fact is already a catalog member, including
            // when it was expanded from a vault provider alias.
            let (mut keyless, mut needs_login) = (false, false);
            for entry in entries {
                match entry.placement(&fact.model_id) {
                    Some(true) => keyless = true,
                    Some(false) => needs_login = true,
                    None => {}
                }
            }
            if !keyless && !needs_login {
                continue;
            }
            let route = fact.route_id();
            let key = route.capacity();
            if keyless {
                keyless_models.insert(key.to_owned_id());
            }
            let login = (needs_login && !keyless)
                .then(|| self.login(&policy.module, follows_account_choice, position));
            if keyless || login.is_some_and(|login| login.usable) {
                statically_reachable_models.insert(key.to_owned_id());
                // A vault listing past its limit can still define the
                // quality range used for ranking, but cannot authorize a
                // new send. Keyless models don't use the listing.
                if keyless || listing_usable {
                    reachable_models.insert(key.to_owned_id());
                }
            } else if login.is_some_and(|login| login.unoffered) {
                no_account_models.insert(key.to_owned_id());
            }
        }
        no_account_models.retain(|model| !statically_reachable_models.contains(model));
        let route_policy = placement_routes(self.config, &policy);
        let routes = self
            .rows
            .iter()
            .filter(|row| {
                reachable_models.contains(row.fact.route_id().capacity()
                    as &dyn striatum_core::model_identity::CapacityLookup)
                    && route_policy
                        .as_ref()
                        .is_none_or(|specs| specs.resolve(&row.route, false))
            })
            .map(|row| row.route.clone())
            .collect();
        policy.routes = Some(routes);
        let routed_accounts = credentials
            .runner_routed_accounts
            .get(&policy.module)
            .filter(|_| declaration.is_some_and(|d| d.follows_account_choice))
            .cloned()
            .unwrap_or_default();
        if let Some(declaration) = declaration {
            policy.tool_capabilities = declaration.tool_capabilities.clone();
        }
        EffectiveRunner {
            policy,
            follows_account_choice,
            routed_accounts,
            unrouted_pools: None,
            harnesses: declaration
                .and_then(|d| d.harnesses.clone())
                .unwrap_or_default(),
            default_harness: declaration.and_then(|d| d.default_harness.clone()),
            starts_sessions,
            wire_declaration: wire_declaration.cloned(),
            route_policy,
            reachable_models,
            statically_reachable_models,
            keyless_models,
            serves_status,
            no_account_models,
            harness_choices: None,
            placement_baseline: None,
            shared_placement_key: false,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How often a build asked whether a login here can pay for a model.
    static LOGIN_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Registry {
    /// Use the same enrollment, serves and login join as selection, but treat
    /// reported sign-in loss as unavailable without applying quota blocks.
    pub(crate) fn for_reachability(
        config: &crate::config_overrides::LiveConfig,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
        sign_in_required: &BTreeMap<String, BTreeSet<String>>,
    ) -> Self {
        Self::build(
            RunnerPolicies {
                sign_in_required: Some(sign_in_required),
                ..RunnerPolicies::from(config)
            },
            credentials,
            facts,
            now_ms,
        )
    }

    pub(super) fn has_keyless_routes(&self) -> bool {
        self.entries
            .iter()
            .any(|runner| !runner.keyless_models.is_empty())
    }

    /// A preview has no selecting module, so only the task's registered owner
    /// can supply its decision models. This does not grant selection authority.
    pub(crate) fn classifier_for_preview(
        consumers: &super::consumers::Registry,
        consumer: &str,
        config: &crate::config_overrides::LiveConfig,
        policy: &crate::config_policy::ConsumerPolicy,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
    ) -> Self {
        consumers
            .owner(consumer)
            .map_or_else(Self::default, |owner| {
                Self::classifier_for_consumer(owner, config, policy, credentials, facts, now_ms)
            })
    }

    pub(crate) fn classifier_for_consumer(
        module: &str,
        config: &crate::config_overrides::LiveConfig,
        consumer: &crate::config_policy::ConsumerPolicy,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
    ) -> Self {
        let mut registry = Self::classifier(module, credentials, facts, now_ms);
        // Settings may narrow the caller's (or preview owner's) runner, never
        // replace it with a different module.
        // Selection and ladder choices check the legacy single-module setting
        // after building the registry.
        if consumer.runners.is_none() || consumer.runner.is_some() {
            return registry;
        }
        let Some(original) = registry.entries.pop() else {
            return registry;
        };
        let policies: Vec<_> = RunnerPolicies::for_consumer(config, consumer)
            .enrolled(credentials, now_ms)
            .into_iter()
            .filter(|policy| policy.module == module)
            .collect();
        registry.entries = policies
            .iter()
            .map(|policy| {
                let mut runner = original.clone();
                runner.route_policy = placement_routes(Some(config), policy);
                runner.policy.harness.clone_from(&policy.harness);
                runner.policy.routes.as_mut().unwrap().retain(|route| {
                    runner
                        .route_policy
                        .as_ref()
                        .is_none_or(|specs| specs.resolve(route, false))
                });
                runner
            })
            .collect();
        registry.keep_distinct_placement_keys(&policies);
        registry
    }

    pub(crate) fn classifier(
        module: &str,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
    ) -> Self {
        if !credentials.classifier_models.contains_key(module)
            || !enrollment::declaration_available_at(module, credentials, now_ms as i64)
        {
            return Self::default();
        }
        super::classifier::report_missing_rows(credentials, module, now_ms as i64);
        let models: std::collections::HashSet<_> = facts
            .iter()
            .filter(|fact| {
                super::classifier::meets_capabilities(
                    credentials,
                    module,
                    fact,
                    &cortexkit_role_routing::select::Requirements::iq(0),
                    now_ms as i64,
                )
            })
            .map(|fact| fact.route_id().capacity().to_owned_id())
            .collect();
        let reachable = if credentials.listing_serves_selection(now_ms) {
            models.clone()
        } else {
            std::collections::HashSet::new()
        };
        let mut reported: Vec<_> = reachable.iter().collect();
        reported.sort_by(|a, b| striatum_core::model_identity::compare_legacy_capacity_keys(a, b));
        let mut routes: Vec<_> = reported
            .into_iter()
            .map(striatum_core::CapacityId::legacy_capacity_key)
            .collect();
        routes.dedup();
        Self {
            entries: vec![EffectiveRunner {
                policy: RunnerPolicy {
                    module: module.into(),
                    harness: None,
                    routes: Some(routes),
                    tool_capabilities: Vec::new(),
                    via_vault: true,
                },
                follows_account_choice: true,
                routed_accounts: vec!["apikey".into()],
                unrouted_pools: None,
                harnesses: Vec::new(),
                default_harness: None,
                starts_sessions: true,
                wire_declaration: None,
                route_policy: None,
                reachable_models: reachable,
                statically_reachable_models: models,
                keyless_models: Default::default(),
                serves_status: BTreeMap::new(),
                no_account_models: Default::default(),
                harness_choices: None,
                placement_baseline: None,
                shared_placement_key: false,
            }],
        }
    }

    pub(crate) fn build<'a>(
        policies: impl Into<RunnerPolicies<'a>>,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
    ) -> Self {
        Self::build_resolved(policies.into(), credentials, facts, now_ms, None, false)
    }

    pub(crate) fn build_for_harness<'a>(
        policies: impl Into<RunnerPolicies<'a>>,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
        harness: Option<&str>,
    ) -> Self {
        Self::build_resolved(policies.into(), credentials, facts, now_ms, harness, false)
    }

    /// Session selection resolves defaults; a picker without a harness sees
    /// the union of the runner's starting harnesses.
    pub(crate) fn build_for_selection<'a>(
        policies: impl Into<RunnerPolicies<'a>>,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
        harness: Option<&str>,
    ) -> Self {
        Self::build_resolved(policies.into(), credentials, facts, now_ms, harness, true)
    }

    fn build_resolved(
        source: RunnerPolicies<'_>,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
        now_ms: u64,
        harness: Option<&str>,
        resolve_default: bool,
    ) -> Self {
        let policies = source.enrolled(credentials, now_ms);
        let reach = Reach::new(&source, credentials, facts, now_ms);
        let entries = policies
            .into_iter()
            .map(|policy| {
                let selected = if resolve_default {
                    reach.starting_harness(&policy.module, harness)
                } else {
                    harness
                };
                reach.runner(policy, selected)
            })
            .collect();
        Self { entries }
    }

    pub(crate) fn policies(&self) -> Vec<RunnerPolicy> {
        self.entries
            .iter()
            // Non-starting runners remain available through get() for
            // route.account_for, but cannot be selected to start sessions.
            .filter(|runner| runner.starts_sessions)
            .map(|runner| runner.policy.clone())
            .collect()
    }

    pub(crate) fn get(&self, key: &(impl RunnerKey + ?Sized)) -> Option<&EffectiveRunner> {
        self.entries.iter().find(|runner| key.matches(runner))
    }

    fn keep_distinct_placement_keys(&mut self, source: &[RunnerPolicy]) {
        // Inheriting a global harness can resolve a bare project entry and an
        // explicit entry to the same pair. Keep their configured route lists as
        // keys even if they currently reach the same models (or none).
        for (i, (runner, policy)) in self.entries.iter_mut().zip(source).enumerate() {
            if source.iter().enumerate().any(|(j, other)| {
                i != j && other.module == policy.module && other.harness == policy.harness
            }) {
                runner.shared_placement_key = true;
                runner.policy.routes.clone_from(&policy.routes);
            }
        }
    }

    pub(crate) fn runs(
        &self,
        key: &(impl RunnerKey + ?Sized),
        route: striatum_core::RouteId<&str>,
    ) -> bool {
        self.get(key).is_some_and(|runner| {
            // Variants share their model's transport and credential reach, but
            // operator route rules still judge the exact requested variant.
            runner.matches_route(route, |runner| &runner.reachable_models)
        })
    }

    pub(crate) fn can_run(
        &self,
        key: &(impl RunnerKey + ?Sized),
        route: striatum_core::RouteId<&str>,
    ) -> bool {
        self.get(key).is_some_and(|runner| {
            runner.matches_route(route, |runner| &runner.statically_reachable_models)
        })
    }

    pub(crate) fn no_runner_account(
        &self,
        key: &(impl RunnerKey + ?Sized),
        route: striatum_core::RouteId<&str>,
    ) -> bool {
        self.get(key)
            .is_some_and(|runner| runner.matches_route(route, |runner| &runner.no_account_models))
    }
}

pub(crate) fn effective(deps: &super::Deps<'_>) -> Registry {
    let mut facts = deps.store.get_facts().unwrap_or_default();
    let Ok(credentials) = deps
        .broca_credentials
        .lock()
        .map(|credentials| credentials.snapshot())
    else {
        return Registry::default();
    };
    let targets = credentials.catalog_targets(&facts);
    striatum_core::score_alias::append_alias_rows(&mut facts, &targets);
    Registry::build(
        super::operator_config(deps).as_ref(),
        &credentials,
        &facts,
        crate::now_ms(),
    )
}

pub(super) fn unbound_route_is_keyless(
    deps: &super::Deps<'_>,
    module: &str,
    provider: &str,
    model: &str,
) -> bool {
    unbound_route_is_keyless_with(
        &deps.broca_credentials,
        module,
        provider,
        model,
        crate::now_ms(),
        || deps.store.get_facts().ok(),
    )
}

fn unbound_route_is_keyless_with(
    shared: &crate::SharedBrocaCredentials,
    module: &str,
    provider: &str,
    model: &str,
    now: u64,
    read_facts: impl FnOnce() -> Option<Vec<ModelFact>>,
) -> bool {
    let Ok(credentials) = shared.lock().map(|guard| guard.snapshot()) else {
        return false;
    };
    let entries = serving_entries(
        &credentials,
        module,
        credentials.runner_declarations.get(module),
        None,
        now,
        true,
    );
    let Some(entries) = entries
        .get(provider)
        .filter(|entries| entries.iter().any(|entry| entry.keyless))
    else {
        return false;
    };
    let Some(facts) = read_facts() else {
        return false;
    };
    let aliases = credentials.catalog_targets(&facts);
    let catalog_provider = aliases.get(provider).map_or(provider, String::as_str);
    let model = crate::account_selection::catalog_spelling(&facts, catalog_provider, model);
    let model = model.as_str();
    if !facts
        .iter()
        .any(|fact| fact.provider_id == catalog_provider && fact.model_id == model)
    {
        return false;
    }
    // An unbound request names no harness. Only refuse if every serving
    // harness agrees the model needs no login. A bound request uses its decision.
    let mut found_keyless = false;
    for entry in entries {
        match entry.placement(model) {
            Some(false) => return false,
            Some(true) => found_keyless = true,
            None => {}
        }
    }
    found_keyless
}

#[cfg(test)]
mod compiled_registry_tests {
    use super::*;
    use crate::routing_v1::request_cpu_bench::{self as bench, FixtureCounts};

    #[test]
    fn snapshot_runner_tables_equal_vec_source_on_live_fixture_and_harnesses() {
        let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
        let fixture = bench::representative_fixture(FixtureCounts {
            subscription_rules: 10,
            exclusion_rules: 103,
            runner_route_rules: 0,
            catalog_facts: 836,
            listed_credentials: 39,
        });
        for with_rules in [false, true] {
            if with_rules {
                fixture.harness.edit_config(|config| {
                    config["runners"][0]["routes"] = serde_json::json!([
                        "cpu-provider-0/model-0",
                        "cpu-provider-0/model-0/variant",
                        "cpu-provider-0",
                        "cpu-provider-1",
                        "cpu-provider-1/model-1",
                    ]);
                });
            }
            let config = fixture.operator_config();
            let shared = fixture.credentials();
            let credentials = shared.lock().unwrap();
            let facts = fixture.store().get_facts().unwrap();
            let harnesses: BTreeSet<_> = credentials
                .runner_declarations
                .values()
                .flat_map(|runner| runner.harnesses.iter().flatten().cloned())
                .chain(["default".into(), "alternate".into()])
                .collect();
            for harness in
                std::iter::once(None).chain(harnesses.iter().map(|harness| Some(harness.as_str())))
            {
                for selection in [false, true] {
                    let from_config = if selection {
                        Registry::build_for_selection(
                            config.as_ref(),
                            &credentials,
                            &facts,
                            bench::FIXTURE_NOW,
                            harness,
                        )
                    } else {
                        Registry::build_for_harness(
                            config.as_ref(),
                            &credentials,
                            &facts,
                            bench::FIXTURE_NOW,
                            harness,
                        )
                    };
                    let from_vec = if selection {
                        Registry::build_for_selection(
                            config.v1_runners(),
                            &credentials,
                            &facts,
                            bench::FIXTURE_NOW,
                            harness,
                        )
                    } else {
                        Registry::build_for_harness(
                            config.v1_runners(),
                            &credentials,
                            &facts,
                            bench::FIXTURE_NOW,
                            harness,
                        )
                    };
                    assert_eq!(
                        serde_json::to_value(&from_config.entries).unwrap(),
                        serde_json::to_value(&from_vec.entries).unwrap()
                    );
                    for policy in config.v1_runners() {
                        for fact in &facts {
                            let capacity = *fact.route_id().capacity();
                            for variant in [None, Some("variant/extra")] {
                                let route =
                                    striatum_core::RouteId::with_capacity(capacity, variant);
                                assert_eq!(
                                    from_config.runs(&policy.module, route),
                                    from_vec.runs(&policy.module, route)
                                );
                                assert_eq!(
                                    from_config.can_run(&policy.module, route),
                                    from_vec.can_run(&policy.module, route)
                                );
                                assert_eq!(
                                    from_config.no_runner_account(&policy.module, route,),
                                    from_vec.no_runner_account(&policy.module, route)
                                );
                                assert_eq!(
                                    from_config
                                        .get(&policy.module)
                                        .map(|runner| runner.keyless(route)),
                                    from_vec
                                        .get(&policy.module)
                                        .map(|runner| runner.keyless(route)),
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Read runner facts with the shared routing role declaration validator.
pub(crate) fn parse_declaration(
    slot: &serde_json::Value,
) -> Result<Option<RunnerDeclaration>, String> {
    super::consumers::declared::parse(slot)
        .map(|declaration| declaration.runner.map(RunnerDeclaration::read))
        .map_err(|error| error.to_string())
}

fn report_harness_limits_once(
    module: &str,
    error: &cortexkit_role_routing::declarations::HarnessLimitsError,
) {
    use std::sync::Mutex;
    static REPORTED: Mutex<BTreeSet<(String, String)>> = Mutex::new(BTreeSet::new());
    if let Ok(mut reported) = REPORTED.lock() {
        if reported.insert((module.into(), error.to_string())) {
            crate::warn_operator(format!(
                "[striatum] runner {module}: {error}; using runner-level limits for all harnesses"
            ));
        }
    }
}

fn verified_present_entry(entry: &serde_json::Value) -> bool {
    catalog_entry_present(entry)
        && (entry["nonce_verified"] == true || entry["first_party"] == true)
}

/// Whether the service counts the module as present. That is the shared
/// library's rule, so ask it. The rows here are JSON, and the rule depends on
/// nothing but the state, so only the state is read as the library's type.
pub(super) fn catalog_entry_present(entry: &serde_json::Value) -> bool {
    use serde::Deserialize;
    use subc_client_rs::{CatalogEntry, CatalogState};

    let Ok(state) = entry
        .get("state")
        .map(CatalogState::deserialize)
        .transpose()
    else {
        return false;
    };
    let mut module = CatalogEntry::new("", Vec::new(), Vec::new());
    module.state = state;
    module.is_present()
}

pub(crate) fn observe_quota_module(modules: &serde_json::Value, cache: &crate::SharedQuotaCache) {
    let Some(entries) = modules.as_array() else {
        return;
    };
    let present = entries.iter().any(|entry| {
        entry["module_id"].as_str() == Some(crate::quota_consumer::QUOTA_MODULE_ID)
            && catalog_entry_present(entry)
    });
    if let Ok(cache) = cache.lock() {
        cache.source.observe_catalog(present);
    }
}

/// Read the current trusted declarations. DescribeCache retains absent configured
/// runners briefly; a present row that loses trust or withdraws facts is not retained.
pub(crate) fn declarations_from_catalog(
    modules: &serde_json::Value,
) -> std::collections::BTreeMap<String, RunnerDeclaration> {
    modules
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            if !verified_present_entry(entry) {
                return None;
            }
            let module = entry.get("module_id")?.as_str()?;
            let slot = entry
                .get("role_declarations")?
                .get(cortexkit_role_routing::ROLE_DECLARATIONS_KEY)?;
            match parse_declaration(slot) {
                Ok(Some(declaration)) => {
                    if let Some(error) = declaration.harness_limits_error() {
                        report_harness_limits_once(module, error);
                    }
                    Some((module.to_owned(), declaration))
                }
                Ok(None) => None,
                Err(error) => {
                    crate::warn_operator(format!(
                        "[striatum] ignored invalid runner declaration from {module}: {error}"
                    ));
                    None
                }
            }
        })
        .collect()
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RunnerServiceTiers {
    pub(crate) legacy: cortexkit_role_llm_runner::service_tier::ServiceTiers,
    pub(crate) by_provider: Option<cortexkit_role_llm_runner::service_tier::ProviderServiceTiers>,
}

pub(crate) fn service_tiers_from_describe(value: &serde_json::Value) -> Option<RunnerServiceTiers> {
    use cortexkit_role_llm_runner::service_tier as contract;

    let value = value.get("result").unwrap_or(value);
    if !value
        .get("capabilities")?
        .as_array()?
        .iter()
        .any(|capability| capability == "service_tier")
    {
        return None;
    }
    let legacy = serde_json::from_value(value.get("service_tiers")?.clone()).ok()?;
    contract::check_service_tiers(&legacy).ok()?;
    let by_provider = match value.get("service_tiers_by_provider") {
        None => None,
        Some(raw) => {
            let tiers = serde_json::from_value(raw.clone()).ok()?;
            contract::check_service_tiers_by_provider(&tiers).ok()?;
            Some(tiers)
        }
    };
    Some(RunnerServiceTiers {
        legacy,
        by_provider,
    })
}

pub(crate) fn routed_accounts_from_describe(value: &serde_json::Value) -> Option<Vec<String>> {
    let value = value.get("result").unwrap_or(value);
    if !value
        .get("capabilities")?
        .as_array()?
        .iter()
        .any(|capability| capability == "routed_accounts")
    {
        return None;
    }
    let methods: Vec<String> =
        serde_json::from_value(value.get("routed_accounts")?.clone()).ok()?;
    cortexkit_role_llm_runner::describe::check_routed_accounts(&methods).ok()?;
    Some(methods)
}

pub(crate) fn tier_discovery_modules(
    modules: &serde_json::Value,
    declarations: &std::collections::BTreeMap<String, RunnerDeclaration>,
    policies: &[RunnerPolicy],
) -> BTreeSet<String> {
    modules
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            if !verified_present_entry(entry) {
                return None;
            }
            let module = entry.get("module_id")?.as_str()?;
            // A configured vault runner can serve accounts without a routing
            // declaration. Its own role.describe must still advertise the tier.
            (declarations.contains_key(module)
                || policies
                    .iter()
                    .any(|policy| policy.module == module && policy.via_vault))
            .then(|| module.to_owned())
        })
        .collect()
}

pub(crate) async fn refresh_loop(
    connection_file: std::path::PathBuf,
    credentials: crate::SharedBrocaCredentials,
    config_path: std::path::PathBuf,
    quota_cache: crate::SharedQuotaCache,
    supply_wake: crate::preferences_changed::Wake,
) {
    use subc_client_rs::{ConsumerOptions, SubcConsumer};
    let mut attestations = CatalogAttestations::default();
    let mut cache = DescribeCache::with_supply(supply_wake);
    let mut classifiers = super::classifier::DescribeCache::default();
    let (wake, logins, budget) = {
        let credentials = credentials.lock().expect("credentials lock");
        (
            credentials.runner_catalog_wake.clone(),
            credentials.runner_logins_wake.clone(),
            credentials.spending_tracker.clone(),
        )
    };
    let mut backoff = WATCH_RETRY_MIN;
    loop {
        let connected = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            SubcConsumer::connect(&connection_file, ConsumerOptions::default()),
        )
        .await;
        if let Ok(Ok(consumer)) = connected {
            let consumer = Arc::new(consumer);
            let (updates, mut changes) = tokio::sync::watch::channel(CatalogWatchState::default());
            let watch = watch_catalog(&consumer, &updates);
            let refresh = async {
                let mut discovery = Discovery {
                    consumer: &consumer,
                    connection_file: &connection_file,
                    credentials: &credentials,
                    config_path: &config_path,
                    quota_cache: &quota_cache,
                    attestations: &mut attestations,
                    cache: &mut cache,
                    classifiers: &mut classifiers,
                    targets: BTreeSet::new(),
                    retries: BTreeMap::new(),
                    confirmations: decision_accounts::Confirmations::default(),
                };
                loop {
                    let revision = changes.borrow_and_update().revision;
                    if !discovery.refresh_pass().await {
                        break;
                    }
                    let mut deadline = tokio::time::Instant::now() + WATCH_BACKSTOP;
                    loop {
                        match wait_for_catalog_refresh(
                            &mut changes,
                            revision,
                            &wake,
                            &logins,
                            &mut deadline,
                            discovery.next_retry(),
                        )
                        .await
                        {
                            Refresh::Catalog => {
                                discovery.expect_new_lists();
                                break;
                            }
                            Refresh::Backstop => break,
                            Refresh::Logins => discovery.follow_new_logins(),
                            Refresh::Describe => {
                                if !discovery.retry_describes().await {
                                    return;
                                }
                            }
                            Refresh::Reconnect => return,
                        }
                    }
                }
            };
            tokio::pin!(watch, refresh);
            tokio::select! {
                // A failed pass rebuilds the consumer, including its watch.
                _ = &mut refresh => {},
                // Finish publication before replacing a closed watch's consumer.
                _ = &mut watch => refresh.await,
            }
            // Budget calls share this consumer only until discovery replaces it.
            budget.clear_consumer();
            if updates.borrow().revision != 0 {
                backoff = WATCH_RETRY_MIN;
            }
        } else if let Ok(mut credentials) = credentials.lock() {
            cache.missed_all(&mut credentials, crate::now_ms() as i64);
            classifiers.expire(&mut credentials, crate::now_ms() as i64);
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {},
            _ = wake.notified() => {},
        }
        backoff = (backoff * 2).min(WATCH_RETRY_MAX);
    }
}

// Leave time for the catalog read and serialized describes before views expire.
const WATCH_BACKSTOP: std::time::Duration =
    std::time::Duration::from_millis(describe_cache::LAST_GOOD_MS as u64 / 2);
const WATCH_FALLBACK: std::time::Duration = std::time::Duration::from_secs(30);
const WATCH_RETRY_MIN: std::time::Duration = std::time::Duration::from_secs(1);
const WATCH_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(30);
/// The longest wait between two questions after the vault's list changed. With
/// doubled waits from the shortest one on, a runner is asked for half a minute.
const LOGINS_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(16);

#[derive(Clone, Copy, Default)]
struct CatalogWatchState {
    revision: u64,
    healthy: bool,
    rebuild: bool,
}

async fn watch_catalog(
    consumer: &subc_client_rs::SubcConsumer,
    updates: &tokio::sync::watch::Sender<CatalogWatchState>,
) {
    let mut backoff = WATCH_RETRY_MIN;
    loop {
        if let Ok(mut subscription) = consumer.catalog_watch().await {
            let mut generation = None;
            while let Ok(Some(event)) = subscription.next().await {
                if generation != Some(event.generation) {
                    generation = Some(event.generation);
                    backoff = WATCH_RETRY_MIN;
                    updates.send_modify(|state| {
                        state.healthy = true;
                        state.revision = state.revision.wrapping_add(1);
                    });
                }
            }
            // Once a feed has worked, its termination may mean the daemon
            // restarted. Replace the connection and re-read before trusting it.
            if generation.is_some() {
                updates.send_modify(|state| {
                    state.healthy = false;
                    state.rebuild = true;
                });
                return;
            }
        }
        updates.send_modify(|state| state.healthy = false);
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(WATCH_RETRY_MAX);
    }
}

enum Refresh {
    Catalog,
    /// Nothing changed, but the last answers get old.
    Backstop,
    Logins,
    Describe,
    Reconnect,
}

async fn wait_for_catalog_refresh(
    changes: &mut tokio::sync::watch::Receiver<CatalogWatchState>,
    revision: u64,
    wake: &tokio::sync::Notify,
    logins: &tokio::sync::Notify,
    deadline: &mut tokio::time::Instant,
    retry: Option<tokio::time::Instant>,
) -> Refresh {
    loop {
        let state = *changes.borrow_and_update();
        if state.rebuild {
            return Refresh::Reconnect;
        }
        // Only one latest revision is retained while a pass runs. Mark it seen
        // at the start of the next pass, never at the end of the current one.
        if state.revision != revision {
            return Refresh::Catalog;
        }
        if !state.healthy {
            *deadline = (*deadline).min(tokio::time::Instant::now() + WATCH_FALLBACK);
        }
        tokio::select! {
            _ = tokio::time::sleep_until(*deadline) => return Refresh::Backstop,
            _ = wake.notified() => return Refresh::Catalog,
            _ = logins.notified() => return Refresh::Logins,
            _ = async { tokio::time::sleep_until(retry.unwrap()).await }, if retry.is_some() => return Refresh::Describe,
            result = changes.changed() => if result.is_err() { return Refresh::Reconnect; },
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum DescribeTarget {
    Classifier(String),
    Tiers(String),
}

struct DescribeRetry {
    due: tokio::time::Instant,
    delay: std::time::Duration,
    cause: RetryCause,
}

impl DescribeRetry {
    fn soon(cause: RetryCause) -> Self {
        Self::with_delay(cause, WATCH_RETRY_MIN)
    }

    fn with_delay(cause: RetryCause, delay: std::time::Duration) -> Self {
        Self {
            due: tokio::time::Instant::now() + delay,
            delay,
            cause,
        }
    }

    /// The retry after an answer that gives a reason for one, or `None`.
    fn after(previous: Option<&Self>, cause: Option<RetryCause>) -> Option<Self> {
        // A good answer doesn't end the questions about new logins: those go
        // on until the longest delay is reached.
        let cause = cause.or_else(|| {
            previous
                .filter(|retry| {
                    retry.cause == RetryCause::LoginsChanged && retry.delay < LOGINS_RETRY_MAX
                })
                .map(|retry| retry.cause)
        })?;
        Some(match previous.filter(|retry| retry.cause == cause) {
            Some(retry) => Self::with_delay(cause, (retry.delay * 2).min(cause.longest_delay())),
            None => Self::soon(cause),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryCause {
    /// The answer is missing or can't be used.
    Failed,
    /// The answer is good, but the runner hasn't read all its lists yet.
    ListsNotReady,
    /// The answer is good, but the vault's list changed a moment ago, and the
    /// runner may still answer from the old one. Nothing tells routing when a
    /// runner has taken in a change.
    LoginsChanged,
}

impl RetryCause {
    /// A harness that never gets ready must not cost more than the regular
    /// passes, so its runner is asked less and less often.
    fn longest_delay(self) -> std::time::Duration {
        match self {
            Self::Failed => WATCH_RETRY_MAX,
            Self::ListsNotReady => WATCH_BACKSTOP,
            Self::LoginsChanged => LOGINS_RETRY_MAX,
        }
    }
}

struct Discovery<'a> {
    consumer: &'a Arc<subc_client_rs::SubcConsumer>,
    connection_file: &'a std::path::Path,
    credentials: &'a crate::SharedBrocaCredentials,
    config_path: &'a std::path::Path,
    quota_cache: &'a crate::SharedQuotaCache,
    attestations: &'a mut CatalogAttestations,
    cache: &'a mut DescribeCache,
    classifiers: &'a mut super::classifier::DescribeCache,
    /// Everything the last pass asked.
    targets: BTreeSet<DescribeTarget>,
    retries: BTreeMap<DescribeTarget, DescribeRetry>,
    confirmations: decision_accounts::Confirmations,
}

impl Discovery<'_> {
    async fn refresh_pass(&mut self) -> bool {
        striatum_store::job_timing::run("runner_declarations", self.read_catalog()).await
    }

    async fn read_catalog(&mut self) -> bool {
        let result = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let catalog = self
                .consumer
                .catalog_snapshot(None)
                .await
                .map_err(|error| error.to_string())?;
            let modules =
                serde_json::to_value(catalog.modules).map_err(|error| error.to_string())?;
            Ok::<_, String>((modules, catalog.catalog_complete))
        })
        .await;
        let Ok(Ok((mut modules, complete))) = result else {
            if let Ok(mut credentials) = self.credentials.lock() {
                credentials.spending_tracker.catalog_unavailable();
                self.cache
                    .missed_all(&mut credentials, crate::now_ms() as i64);
                self.classifiers
                    .expire(&mut credentials, crate::now_ms() as i64);
            }
            return false;
        };
        // The spend check needs installed owners, including stopped ones, and
        // a declaration must come from this snapshot, not an earlier attestation.
        if let Ok(credentials) = self.credentials.lock() {
            credentials
                .spending_tracker
                .observe_catalog(&modules, complete, self.consumer);
        }
        self.attestations.apply(&mut modules);
        observe_quota_module(&modules, self.quota_cache);
        super::consumers::replace_catalog(&modules);
        let policies = crate::config_overrides::live_config(self.config_path).v1_runners();
        let targets: BTreeSet<_> = self
            .credentials
            .lock()
            .map(|mut credentials| {
                let now = crate::now_ms() as i64;
                let tiers = self
                    .cache
                    .catalog(&modules, &policies, &mut credentials, now);
                placements::declarations_changed(&credentials.runner_declarations);
                let classifiers = self.classifiers.catalog(&modules, &mut credentials, now);
                classifiers
                    .into_iter()
                    .map(DescribeTarget::Classifier)
                    .chain(tiers.into_iter().map(DescribeTarget::Tiers))
                    .collect()
            })
            .unwrap_or_default();
        self.retries.retain(|target, _| targets.contains(target));
        self.targets.clone_from(&targets);
        for target in targets {
            if self.retries.get(&target).is_none_or(|retry| {
                retry.cause != RetryCause::Failed || retry.due <= tokio::time::Instant::now()
            }) {
                if !self.describe(target, &policies).await {
                    return false;
                }
            }
        }
        self.cache.complete_pass();
        if let Ok(mut credentials) = self.credentials.lock() {
            if credentials.awaiting_runners {
                credentials.awaiting_runners = false;
            }
        }
        true
    }

    /// A runner that changed, for example by a restart, may finish its lists
    /// soon, so the wait for them starts again with the shortest delay.
    fn expect_new_lists(&mut self) {
        self.retries
            .retain(|_, retry| retry.cause != RetryCause::ListsNotReady);
    }

    /// Ask every runner again soon. One that is failing already has its retry,
    /// and its next good answer comes after this change anyway.
    fn follow_new_logins(&mut self) {
        for target in &self.targets {
            if self
                .retries
                .get(target)
                .is_none_or(|retry| retry.cause != RetryCause::Failed)
            {
                self.retries.insert(
                    target.clone(),
                    DescribeRetry::soon(RetryCause::LoginsChanged),
                );
            }
        }
    }

    fn next_retry(&self) -> Option<tokio::time::Instant> {
        self.retries.values().map(|retry| retry.due).min()
    }

    async fn retry_describes(&mut self) -> bool {
        let now = tokio::time::Instant::now();
        let targets: Vec<_> = self
            .retries
            .iter()
            .filter(|(_, retry)| retry.due <= now)
            .map(|(target, _)| target.clone())
            .collect();
        let policies = crate::config_overrides::live_config(self.config_path).v1_runners();
        for target in targets {
            if !self.describe(target, &policies).await {
                return false;
            }
        }
        true
    }

    async fn describe(&mut self, target: DescribeTarget, policies: &[RunnerPolicy]) -> bool {
        let retry = match &target {
            DescribeTarget::Classifier(module) => {
                let result = super::classifier::fetch_describe(
                    self.consumer,
                    self.connection_file,
                    module,
                    policies,
                    self.credentials,
                )
                .await;
                if result
                    .as_ref()
                    .is_err_and(|error| error.needs_catalog_reconnect())
                {
                    return false;
                }
                let success = self.credentials.lock().is_ok_and(|mut credentials| {
                    let revoked = matches!(result, Ok(None));
                    if revoked {
                        self.classifiers.revoke(module, &mut credentials);
                    }
                    let valid = self.classifiers.reply(
                        module,
                        result.as_ref().ok().and_then(Option::as_ref),
                        &mut credentials,
                        crate::now_ms() as i64,
                    );
                    revoked || valid
                });
                (!success).then_some(RetryCause::Failed)
            }
            DescribeTarget::Tiers(module) => {
                let describe = admission::fetch_describe_result(
                    self.consumer,
                    module,
                    policies,
                    self.credentials,
                )
                .await;
                if matches!(
                    describe,
                    Err(enrollment::DescribeError::TargetChangedNeverSent)
                ) {
                    // The route opened to a different target than the catalog
                    // advertised. Re-read the catalog before sending a describe.
                    return false;
                }
                let describe = describe.ok().flatten();
                let retry =
                    self.credentials
                        .lock()
                        .map_or(Some(RetryCause::Failed), |mut credentials| {
                            let now = crate::now_ms() as i64;
                            let success = self.cache.reply(
                                module,
                                describe.as_ref().map(|describe| &describe.value),
                                &mut credentials,
                                now,
                            );
                            if let Some(describe) = &describe {
                                describe.observe_attested(module, &mut credentials, now);
                            }
                            if !success {
                                return Some(RetryCause::Failed);
                            }
                            let declared = credentials
                                .runner_declarations
                                .get(module)
                                .and_then(|declaration| declaration.harnesses.as_deref());
                            credentials
                                .runner_serves
                                .get(module)
                                .is_some_and(|serves| serves.awaits_list(declared))
                                .then_some(RetryCause::ListsNotReady)
                        });
                if let Some(describe) = describe.filter(|describe| describe.attested.is_none()) {
                    self.confirmations.managed_reply(
                        self.consumer,
                        self.credentials,
                        module,
                        describe,
                    );
                }
                retry
            }
        };
        // Only a catalog exchange failure replaces the shared consumer. A
        // describe miss retries just that endpoint, and the age of its last
        // good answer keeps counting.
        match DescribeRetry::after(self.retries.get(&target), retry) {
            Some(retry) => self.retries.insert(target, retry),
            None => self.retries.remove(&target),
        };
        true
    }
}
