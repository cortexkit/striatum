//! Account answers that several tasks of one evaluation share.
//!
//! The settings page asks for every task which accounts could serve each model.
//! Most tasks get the same answer, and working it out is most of the cost of a
//! preview. An evaluation that covers many tasks can therefore keep the answers
//! with its private [`Sweep`](super::Sweep). They live as long as the sweep and
//! its forks. A live selection has no sweep, so it never reads or adds one.
//!
//! Only answers that are pure readings of a [`ClassContext`] are kept here.
//! Building a context also repairs the sweep's private account state, so a
//! context is reused only together with the state it leaves behind (see
//! `routing_v1::select::prepared`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use striatum_core::accounts::AllocationContext;
use striatum_core::{CredentialRefusalMark, ModelFact};

use super::class_context::ProbeHoldKey;
use super::*;

/// What one evaluation holds still, and the answers found under it.
#[derive(Default)]
pub(crate) struct SharedAnswers {
    /// The first context's clock and quota readings, for all later ones. With
    /// each task on its own millisecond no two contexts would be equal.
    now_ms: OnceLock<i64>,
    quota: OnceLock<Arc<AccountQuotaState>>,
    pub(super) probes: Option<Arc<Vec<probe_reservations::Held>>>,
    groups: Mutex<Vec<Arc<Group>>>,
}

impl SharedAnswers {
    pub(super) fn captured(
        now: i64,
        quota: Arc<AccountQuotaState>,
        probes: Vec<probe_reservations::Held>,
    ) -> Self {
        Self {
            now_ms: OnceLock::from(now),
            quota: OnceLock::from(quota),
            probes: Some(Arc::new(probes)),
            groups: Default::default(),
        }
    }

    pub(super) fn fresh(&self) -> Self {
        Self {
            now_ms: self.now_ms.clone(),
            quota: self.quota.clone(),
            probes: self.probes.clone(),
            groups: Default::default(),
        }
    }

    pub(super) fn now_ms(&self, now_ms: i64) -> i64 {
        *self.now_ms.get_or_init(|| now_ms)
    }

    pub(super) fn quota(
        &self,
        read: impl FnOnce() -> Arc<AccountQuotaState>,
    ) -> Arc<AccountQuotaState> {
        self.quota.get_or_init(read).clone()
    }

    fn group(&self, inputs: AnswerInputs) -> Arc<Group> {
        let mut groups = self.groups.lock().unwrap();
        if let Some(group) = groups
            .iter()
            .find(|group| group.inputs.difference(&inputs).is_none())
        {
            return Arc::clone(group);
        }
        let group = Arc::new(Group {
            inputs,
            admission: Default::default(),
            marks: Default::default(),
            tiers: Default::default(),
            blocks: Default::default(),
            fence_resets: Default::default(),
            rosters: Default::default(),
            allocations: Default::default(),
        });
        groups.push(Arc::clone(&group));
        group
    }
}

/// The answers of contexts with equal inputs.
pub(super) struct Group {
    inputs: AnswerInputs,
    admission: Answers<Result<(), Option<AccountBlock>>>,
    marks: Answers<Option<CredentialRefusalMark>>,
    tiers: Answers<BTreeSet<Option<String>>>,
    blocks: Answers<Option<AccountBlock>>,
    fence_resets: Answers<Option<i64>>,
    rosters: Answers<FencedRoster>,
    allocations: Answers<AllocationContext>,
}

/// A route's roster and the accounts its fences took out of it.
type FencedRoster = (RosterBuild, BTreeMap<String, i64>);

/// The inputs that belong to one question.
#[derive(Clone, PartialEq, Eq, Hash)]
struct RouteKey {
    capacity: striatum_core::CapacityId,
    priced_per_token: bool,
    /// The accounts left by the task's service tier. The outer `None` means
    /// that no tier filter applies, the inner one that it leaves no list.
    tier_accounts: Option<Option<Vec<String>>>,
}

/// Each answer with the catalog row it was found for. Tasks can hold different
/// rows of the same model, for example at another tier's prices.
struct Answers<T>(Mutex<HashMap<RouteKey, ByRow<T>>>);

type ByRow<T> = Vec<(Option<ModelFact>, Arc<OnceLock<T>>)>;

impl<T> Default for Answers<T> {
    fn default() -> Self {
        Self(Default::default())
    }
}

impl<T: Clone> Answers<T> {
    fn get(&self, key: RouteKey, fact: Option<&ModelFact>, find: impl FnOnce() -> T) -> T {
        let answer = {
            let mut answers = self.0.lock().unwrap();
            let rows = answers.entry(key).or_default();
            match rows.iter().find(|(row, _)| row.as_ref() == fact) {
                Some((_, answer)) => answer.clone(),
                None => {
                    let answer = Arc::<OnceLock<T>>::default();
                    rows.push((fact.cloned(), answer.clone()));
                    answer
                }
            }
        };
        // Found without the lock: a thread waits at most for the one answer it
        // needs, never for another thread's whole catalog.
        answer.get_or_init(find).clone()
    }
}

/// Every part of a [`ClassContext`] that an answer can depend on, besides what
/// [`RouteKey`] and the catalog row state.
struct AnswerInputs {
    credentials: crate::broca_credentials::BrocaCredentials,
    config: Arc<crate::config_overrides::LiveConfig>,
    now_ms: i64,
    quota_module_absent: bool,
    account_ids: crate::broca_credentials::CredentialAccounts,
    rechecks: Vec<striatum_store::FenceRecheck>,
    probe_authorizations: Vec<striatum_store::ProbeAuthorization>,
    refusals: Vec<striatum_core::route_state_store::CredentialEntitlementFence>,
    fences: BTreeMap<String, Vec<Fence>>,
    eligibility: Vec<striatum_store::AccountEligibilityFact>,
    size_refusals: Vec<striatum_store::AccountSizeRefusal>,
    route_fences: Vec<striatum_store::AccountRouteFence>,
    transient_route_fences: Vec<striatum_store::AccountRouteFence>,
    pool_walls: BTreeSet<(String, String)>,
    catalog: Arc<AccountCatalog>,
    vendorless_quota: quota_route::VendorlessQuota,
    continuation_credential: Option<String>,
    media_route: bool,
    probe_owner: Option<String>,
    probe_scope: Weak<Mutex<crate::broca_credentials::BrocaCredentials>>,
    /// Probes that requests hold right now, and the ones this context noted.
    reservations: Vec<probe_reservations::Held>,
    probe_holds: HashMap<ProbeHoldKey, i64>,
}

impl AnswerInputs {
    /// The first member in which two contexts differ.
    fn difference(&self, other: &Self) -> Option<&'static str> {
        let same_catalog = Arc::ptr_eq(&self.catalog, &other.catalog);
        [
            (
                "credentials",
                self.credentials.same_snapshot(&other.credentials),
            ),
            ("config", Arc::ptr_eq(&self.config, &other.config)),
            ("now_ms", self.now_ms == other.now_ms),
            (
                "quota_module_absent",
                self.quota_module_absent == other.quota_module_absent,
            ),
            ("account_ids", self.account_ids == other.account_ids),
            ("rechecks", self.rechecks == other.rechecks),
            (
                "probe_authorizations",
                self.probe_authorizations == other.probe_authorizations,
            ),
            ("refusals", self.refusals == other.refusals),
            ("fences", self.fences == other.fences),
            ("eligibility", self.eligibility == other.eligibility),
            ("size_refusals", self.size_refusals == other.size_refusals),
            ("route_fences", self.route_fences == other.route_fences),
            (
                "transient_route_fences",
                self.transient_route_fences == other.transient_route_fences,
            ),
            ("pool_walls", self.pool_walls == other.pool_walls),
            (
                "catalog",
                same_catalog || self.catalog.auth == other.catalog.auth,
            ),
            (
                "targets",
                same_catalog || self.catalog.targets == other.catalog.targets,
            ),
            (
                "vendorless_quota",
                self.vendorless_quota == other.vendorless_quota,
            ),
            (
                "continuation_credential",
                self.continuation_credential == other.continuation_credential,
            ),
            ("media_route", self.media_route == other.media_route),
            ("probe_owner", self.probe_owner == other.probe_owner),
            ("probe_scope", self.probe_scope.ptr_eq(&other.probe_scope)),
            ("reservations", self.reservations == other.reservations),
            ("probe_holds", self.probe_holds == other.probe_holds),
        ]
        .into_iter()
        .find(|(member, same)| !same && !left_out(member))
        .map(|(member, _)| member)
    }
}

/// Lets a test show that members of the key are needed: a run that leaves them
/// out, as a list with commas, gives one context another's answer.
#[cfg(test)]
fn left_out(member: &str) -> bool {
    std::env::var("STRIATUM_SHARED_ANSWERS_WITHOUT")
        .is_ok_and(|names| names.split(',').any(|name| name == member))
}
#[cfg(not(test))]
fn left_out(_member: &str) -> bool {
    false
}

impl ClassContext {
    /// Whether an account could take work on this model now, and otherwise what
    /// blocks them, as far as a block is known.
    pub(crate) fn admission(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
    ) -> Result<(), Option<AccountBlock>> {
        let find = || {
            let probe = self.probe(
                provider,
                model,
                priced_per_token,
                false,
                None,
                "demand-preflight",
            );
            if matches!(probe.outcome, Outcome::Admit(_)) {
                Ok(())
            } else {
                Err(self.blocked_account(provider, model, priced_per_token))
            }
        };
        self.shared(
            |group| &group.admission,
            (provider, model, priced_per_token),
            find,
        )
    }

    /// The answer for one route from the group's `answers`, or worked out anew
    /// for a context that shares none.
    fn shared<T: Clone>(
        &self,
        answers: impl Fn(&Group) -> &Answers<T>,
        (provider, model, priced_per_token): (&str, &str, bool),
        find: impl FnOnce() -> T,
    ) -> T {
        match self.group() {
            Some(group) => answers(group).get(
                self.route_key(provider, model, priced_per_token),
                self.fact_for(provider, model),
                find,
            ),
            None => find(),
        }
    }

    pub(super) fn shared_mark(
        &self,
        fact: &ModelFact,
        priced_per_token: bool,
        find: impl FnOnce() -> Option<CredentialRefusalMark>,
    ) -> Option<CredentialRefusalMark> {
        let Some(group) = self.group() else {
            return find();
        };
        let key = self.route_key(&fact.provider_id, &fact.model_id, priced_per_token);
        group.marks.get(key, Some(fact), find)
    }

    pub(super) fn shared_tiers(
        &self,
        provider: &str,
        model: &str,
        find: impl FnOnce() -> BTreeSet<Option<String>>,
    ) -> BTreeSet<Option<String>> {
        self.shared(|group| &group.tiers, (provider, model, false), find)
    }

    pub(super) fn shared_block(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        find: impl FnOnce() -> Option<AccountBlock>,
    ) -> Option<AccountBlock> {
        self.shared(
            |group| &group.blocks,
            (provider, model, priced_per_token),
            || {
                #[cfg(test)]
                count_block(&self.config);
                find()
            },
        )
    }

    pub(super) fn shared_fence_reset(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        find: impl FnOnce() -> Option<i64>,
    ) -> Option<i64> {
        self.shared(
            |group| &group.fence_resets,
            (provider, model, priced_per_token),
            find,
        )
    }

    pub(super) fn shared_roster(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        find: impl FnOnce() -> FencedRoster,
    ) -> FencedRoster {
        self.shared(
            |group| &group.rosters,
            (provider, model, priced_per_token),
            find,
        )
    }

    pub(super) fn shared_allocation(
        &self,
        provider: &str,
        model: &str,
        find: impl FnOnce() -> AllocationContext,
    ) -> AllocationContext {
        self.shared(|group| &group.allocations, (provider, model, false), find)
    }

    fn route_key(&self, provider: &str, model: &str, priced_per_token: bool) -> RouteKey {
        use striatum_core::{model_identity::CapacityLookup, CapacityId};

        let capacity = CapacityId::from_parts(provider, model);
        RouteKey {
            capacity: capacity.to_owned_id(),
            priced_per_token: priced_per_token && !left_out("priced_per_token"),
            tier_accounts: self
                .tier_accounts
                .as_ref()
                .filter(|_| !left_out("tier_accounts"))
                .map(|accounts| accounts.get(&capacity as &dyn CapacityLookup).cloned()),
        }
    }

    pub(super) fn group(&self) -> Option<&Arc<Group>> {
        let shared = self.shared_answers.as_ref()?;
        Some(
            self.indexes
                .answers
                .get_or_init(|| shared.group(self.answer_inputs())),
        )
    }

    /// Lists every field, so that a new one must be placed here before this
    /// compiles.
    fn answer_inputs(&self) -> AnswerInputs {
        let Self {
            // Part of the question: see `RouteKey` and `Answers`.
            engine_fact: _,
            tier_accounts: _,
            // Only changes how the tier list above is built.
            restricted_selection: _,
            // The same for the whole evaluation: `SharedAnswers::quota`.
            quota: _,
            shared_answers,
            // Work that `config`, `credentials` and `catalog` give for a row, and
            // other values derived from the fields below.
            serving_index: _,
            class_memo: _,
            // Its probe holds are read below; the rest is derived.
            indexes: _,
            // Only live selections reserve probes. The owner that lets one use
            // its own reservation is `probe_owner`.
            selection_probes: _,
            // Only live selections open accounts beyond their readings.
            opened: _,
            // Only account requests withhold credit, and they share no answers.
            withheld_credit: _,
            // Only a refused account request reads it, and none of the answers.
            catalog_start: _,
            rechecks,
            probe_authorizations,
            account_ids,
            credentials,
            config,
            refusals,
            quota_module_absent,
            fences,
            now_ms,
            eligibility,
            size_refusals,
            route_fences,
            transient_route_fences,
            pool_walls,
            catalog,
            vendorless_quota,
            continuation_credential,
            media_route,
            probe_scope,
            probe_owner,
            holds_due_probes: _, // Each sweep fixes its policy before sharing answers.
            selection_nonpayable: _,
            nonpayable_routes: _,
        } = self;
        AnswerInputs {
            credentials: credentials.snapshot(),
            config: Arc::clone(config),
            now_ms: *now_ms,
            quota_module_absent: *quota_module_absent,
            account_ids: account_ids.clone(),
            rechecks: rechecks.clone(),
            probe_authorizations: probe_authorizations.clone(),
            refusals: refusals.clone(),
            fences: fences.clone(),
            eligibility: eligibility.clone(),
            size_refusals: size_refusals.clone(),
            route_fences: route_fences.clone(),
            transient_route_fences: transient_route_fences.clone(),
            pool_walls: pool_walls.clone(),
            catalog: Arc::clone(catalog),
            vendorless_quota: vendorless_quota.clone(),
            continuation_credential: continuation_credential.clone(),
            media_route: *media_route,
            probe_owner: probe_owner.clone(),
            probe_scope: probe_scope.clone(),
            reservations: shared_answers
                .as_ref()
                .and_then(|shared| shared.probes.as_deref())
                .map_or_else(
                    || probe_reservations::held(probe_scope, *now_ms),
                    Vec::clone,
                ),
            probe_holds: self.probe_holds().clone(),
        }
    }
}

/// How often the block of a route's accounts was worked out, by settings.
#[cfg(test)]
static BLOCKS_FOUND: Mutex<BTreeMap<usize, usize>> = Mutex::new(BTreeMap::new());

#[cfg(test)]
fn count_block(config: &Arc<crate::config_overrides::LiveConfig>) {
    *BLOCKS_FOUND
        .lock()
        .unwrap()
        .entry(Arc::as_ptr(config) as usize)
        .or_default() += 1;
}

#[cfg(test)]
pub(crate) fn take_blocks_found(config: &Arc<crate::config_overrides::LiveConfig>) -> usize {
    let key = Arc::as_ptr(config) as usize;
    BLOCKS_FOUND.lock().unwrap().remove(&key).unwrap_or(0)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
#[path = "shared_answers_tests.rs"]
mod tests;
