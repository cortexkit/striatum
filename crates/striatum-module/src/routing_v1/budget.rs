//! Spending checks sit between two allocator commands, never inside one.

mod admission_probe;
mod admit;
mod allocator_pass;
mod approval_resolution;
#[cfg(test)]
mod approval_resolution_tests;
mod approvals;
mod bound_hold;
mod choice_attempt;
mod choice_commit;
mod choice_digest;
pub(crate) use approval_resolution::{
    load_card_replays, recorded_card_replay, ApprovalReplays, CardIdentity,
};
pub(crate) use approvals::execute_continuation;
#[cfg(test)]
mod dispute_tests;
mod disputes;
mod estimate;
mod finish_grant;
mod first_wait;
mod kept_questions;
pub(super) mod key_search;
#[cfg(test)]
pub(crate) mod key_search_tests;
#[cfg(test)]
mod key_tests;
mod model_spend;
mod moves;
mod pending_cards;
mod price_check;
mod record_writer;
mod recovered_holds;
#[cfg(test)]
mod recovered_holds_tests;
mod release;
pub(crate) use release::LapsedGrant;
#[cfg(test)]
mod release_order_tests;
mod return_hold;
#[cfg(test)]
mod spending_records_tests;
mod standing;
mod stored_answer;
pub(crate) use stored_answer::{
    marked_extra, placed_hold, same_hold, saved_hold, stored_hold, End, PAID_CREDITS, PLACED_HOLD,
};
mod superseded;
mod tracker_damage;
mod transport;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use cortexkit_role_budget::{CardPolicy, EstCovers, Kind, SpendLimitReached, VerdictRequest};
use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueRequest};
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal, RefusalCode};
use return_hold::{Exposure, ReturnHold};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::ModelFact;

use self::disputes::Disputes;
use self::kept_questions::{KeptQuestions, Scope as KeptScope};
#[cfg(test)]
use self::moves::HoldRejected;
use self::moves::{extension_id, normalized_tier, only_looks_for_hold, EndWatch, EndWatches, Move};
#[cfg(test)]
use self::pending_cards::PendingCard;
use self::pending_cards::PendingCards;
use self::release::{ApprovedTerms, Releases};
use self::tracker_damage::spend_check_unavailable;
use super::accounts::{self, AdmissionError};
use super::{consumers, spending_choice, Caller};
use crate::account_selection::OpReply;
use crate::causes;
use crate::fusiform_catalog::{PlaneCatalog, RouteTimeWindows};
use crate::request_settings::RequestSettings;
use crate::route_binding::AttributedAgent;

pub(crate) type Key = (String, String);
type Flight = tokio::sync::Mutex<()>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Surface {
    RoutingV1,
    CallerBearing,
    Continuation,
}

pub(crate) trait AllocationReply {
    fn refused(refusal: Refusal) -> Self;
    fn is_error(&self) -> bool;
    fn placed(&self, continuation: bool) -> bool;
    fn names_hold(&self, hold: &BudgetHold) -> bool;
}

impl AllocationReply for Result<Value, Refusal> {
    fn refused(refusal: Refusal) -> Self {
        Err(refusal)
    }

    fn is_error(&self) -> bool {
        self.is_err()
    }

    fn placed(&self, continuation: bool) -> bool {
        self.as_ref()
            .is_ok_and(|value| !continuation || value["kind"] == "offer")
    }

    fn names_hold(&self, hold: &BudgetHold) -> bool {
        self.as_ref().is_ok_and(|value| protects_hold(value, hold))
    }
}

impl AllocationReply for OpReply {
    fn refused(refusal: Refusal) -> Self {
        let body = super::refusal_body(refusal);
        Self::Error {
            code: body.code,
            message: body.message,
            detail: body.detail,
        }
    }

    fn is_error(&self) -> bool {
        matches!(self, Self::Error { .. })
    }

    fn placed(&self, _: bool) -> bool {
        matches!(self, Self::Result(_))
    }

    fn names_hold(&self, hold: &BudgetHold) -> bool {
        matches!(self, Self::Result(value) if protects_hold(value, hold))
    }
}

fn protects_hold(value: &Value, hold: &BudgetHold) -> bool {
    hold_in(value).map_or(true, |recorded| {
        recorded
            .as_ref()
            .is_some_and(|recorded| same_hold(recorded, hold))
    })
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Budget(Arc<Mutex<State>>, transport::Transport);

#[derive(Debug, Default)]
struct State {
    flights: HashMap<Key, Weak<Flight>>,
    /// The questions about which the Spending Tracker asks the person right now,
    /// with an approval card. The person answers exactly that question, so it is
    /// repeated unchanged. A refusal without a card needs no entry: budget/v1
    /// checks a repeated question again, so a raised limit admits the same run.
    standing: HashMap<Key, Standing>,
    standing_by_run: HashMap<Key, HashSet<Key>>,
    holds: HashMap<Key, RunHold>,
    unsaved_holds: HashMap<Key, BudgetHold>,
    paid_recoveries: HashMap<Key, recovered_holds::PaidRecovery>,
    superseded_holds: superseded::Holds,
    /// Runs whose hold a reassignment is looking for right now.
    moving: EndWatches,
    continuation_pending: HashMap<Key, Standing>,
    approvals: approvals::Approvals,
    kept_questions: KeptQuestions,
    search_choices: HashMap<Key, key_search::WaitingChoice>,
    search_questions: HashMap<Key, key_search::RememberedQuestion>,
    releases: Releases,
    refused: HashMap<Key, LastRefusal>,
    pending_cards: PendingCards,
    disputes: Disputes,
    unpriced: HashSet<(String, String)>,
}

/// More refused runs than a computer has at once. Only runs whose end nobody
/// reports can add up to it.
const MAX_REFUSED: usize = 4_096;

/// The latest answer about an admission, when it was a refusal. It holds while
/// the Spending Tracker is silent, until the period it is about ends.
#[derive(Debug)]
struct LastRefusal {
    limit: SpendLimitReached,
    card_issuer: Option<String>,
    selection: Option<String>,
    request_id: String,
    card_expires_at_ms: Option<u64>,
    /// The run that a renewal or reassignment asked for, as in [`PendingCard`].
    run: Option<Key>,
    asked_at_ms: u64,
    /// The log says once per run that this answer stood in for a missing one.
    logged: bool,
}

#[derive(Clone, Debug)]
struct RunHold {
    hold: BudgetHold,
    /// With `spend-check-wait/v1`, a lookup can find a hold and then wait before
    /// admitting the move. Keep its issuer until the hold has been announced.
    recovered_from: Option<transport::Endpoint>,
    /// The module that placed the hold under this admission's own id. `None`
    /// for a hold that this admission shares with the run it belongs to: its
    /// end must not release money that the run still needs.
    placed_by: Option<String>,
    /// Routing found or placed the hold for a move, and no move has gone on
    /// with it since. A runner that never heard of it can't give it back.
    unannounced: bool,
    /// Once the hold has been found for a run or shared with a successor, its
    /// placement is no longer an unused reservation even if that run never starts.
    run_owned: bool,
}

#[derive(Clone, Debug)]
struct Standing {
    terms: QuestionTerms,
    owner: String,
    card_id: Option<String>,
    selection: Option<String>,
    limit_resets_at_ms: u64,
}

#[derive(Clone, Debug)]
struct QuestionTerms {
    proposal: Proposal,
    request: VerdictRequest,
    /// The question went out without the estimate that `request` holds.
    unpriced: bool,
    estimate: Estimate,
    paid: Option<first_wait::PaidTerms>,
    /// A recovery lookup can find the run's hold but cannot authorize a move
    /// to another login. A card already open for the old login cannot either.
    recovery: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct Pass {
    decision_id: String,
    // The allocator passes this through several layers by value. Keep the
    // quote and commit checks on the heap rather than in every stack frame.
    phase: Arc<Phase>,
    // Keep search restrictions off the stack of every allocation pass.
    search: Option<Arc<key_search::Allocation>>,
}

#[derive(Clone, Debug)]
enum Phase {
    Propose {
        output: Arc<Mutex<Option<Proposal>>>,
        admission_body: Arc<OnceLock<String>>,
        standing: Option<Proposal>,
        paid_credits: Arc<AtomicBool>,
        credit_at_ms: u64,
        run: Arc<Mutex<Option<ServedRun>>>,
        inheritance: Option<InheritanceProbe>,
        changed_owner: Option<Refusal>,
        plans_only: bool,
        /// Only find out what would be placed now, to compare it with an open
        /// question. Nothing is admitted, not even work that needs no money.
        probe: bool,
        key_search_probe: bool,
        /// The card of `standing` holds only for the terms it was opened for,
        /// so the allocator has to say what they are now.
        needs_live_terms: bool,
        choice_probe: bool,
        choice_inputs: Option<choice_attempt::ProbeInputs>,
        approval_retry: Option<approvals::Retry>,
    },
    Commit {
        proposal: Proposal,
        choice: Option<Arc<choice_commit::Check>>,
        hold: Option<BudgetHold>,
        /// The hold was placed under this admission's own id, not shared with
        /// the run that it is for.
        places_hold: bool,
        estimate: Estimate,
        price_check: Option<price_check::Check>,
        hold_check: Option<release::CommitHoldCheck>,
        approval_check: Option<approvals::GrantCheck>,
        approval_resolution: Option<approval_resolution::GrantResolution>,
        /// The run that the pin serves now, to compare with the proposal's.
        run: Arc<Mutex<Option<ServedRun>>>,
        /// Whether the work would draw on credit now, to compare as well.
        paid_credits: Arc<AtomicBool>,
        changed: Arc<Mutex<Option<Change>>>,
    },
    /// What a continuation answers without offering a login.
    Continue(
        ContinueAnswer,
        Option<String>,
        Option<approvals::PendingSave>,
    ),
}

#[derive(Clone, Debug)]
struct Proposal {
    requires_verdict: bool,
    decision_id: String,
    credential_id: String,
    account_id: String,
    route: choice_digest::RouteTerms,
    fingerprint: String,
    chosen_tier: Option<String>,
    admission_body: Option<String>,
    select_id: Option<String>,
    /// What the selection's answer said one task costs.
    select_task_usd: Option<f64>,
    fact: Option<Arc<ModelFact>>,
    /// Read from the same snapshot as the quote. A later publication cannot
    /// make a fallback estimate from an earlier snapshot safe to compare.
    login_prices_loaded: bool,
    input_tokens: u64,
    first_step: Option<crate::account_selection::admission::first_step::FirstStep>,
    /// Peak-hour schedules for the route, evaluated at the admission instant.
    time_windows: RouteTimeWindows,
    run: Option<ServedRun>,
    inherited: Option<InheritedHold>,
    /// A subscription pays this request from bought credit.
    on_credit: bool,
    uses_paid_credits: bool,
    /// The answer says that the work is paid on top of a plan.
    paid_extra: bool,
    credit_step: Option<estimate::CreditStep>,
}

#[derive(Default)]
pub(crate) struct PriceInputs<'a> {
    pub(crate) fact: Option<ModelFact>,
    pub(crate) time_windows: RouteTimeWindows,
    pub(crate) catalog: Option<&'a PlaneCatalog>,
    pub(crate) credit_rates: Option<(f64, f64, Option<f64>)>,
    pub(crate) first_step: Option<crate::account_selection::admission::first_step::FirstStep>,
}

#[derive(Clone, Debug)]
struct InheritanceProbe {
    original: Key,
    budget: Budget,
    spend_check_wait: bool,
    found: Arc<Mutex<Result<Option<InheritedHold>, Refusal>>>,
}

#[derive(Clone, Debug)]
struct InheritedHold {
    hold: BudgetHold,
}

/// The live run whose shared pin a renewal or reassignment asks about. The
/// Spending Tracker matches priced spend to the id this run was admitted
/// under, so a hold placed under the new admission's own id would never be
/// matched and would count the same money a second time.
#[derive(Clone, Debug)]
pub(crate) struct ServedRun {
    pub(crate) admission_id: String,
    /// What that admission is stored under.
    pub(crate) key: String,
    /// The run stays on the sign-in that it was admitted on, and nothing is
    /// charged there that wasn't before. A run whose plan starts to charge extra
    /// needs an answer of its own about that, as one that moves to another key.
    pub(crate) stays: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Estimate {
    pub(crate) rule: &'static str,
    /// Absent when the Spending Tracker was asked without an amount, because no
    /// price is known.
    pub(crate) nanos: Option<u64>,
    output_tokens: Option<f64>,
}

pub(crate) fn proposal_input_tokens(tokens: Option<u64>, bytes: u64) -> u64 {
    tokens.unwrap_or_else(|| bytes.div_ceil(4))
}

/// The admission that needs a spending answer, and the settings it runs under.
pub(crate) struct Question<'a> {
    pub(crate) renewal: bool,
    pub(crate) connected: bool,
    pub(crate) store: &'a striatum_store::SqliteRouteStateStore,
    pub(crate) credentials: &'a crate::SharedBrocaCredentials,
    pub(crate) surface: Surface,
    pub(crate) original: Key,
    /// The id of this move of the run, for [`Surface::Continuation`].
    pub(crate) selection: Option<&'a str>,
    /// Renewals, reassignments and continuations can share a live run's hold.
    pub(crate) on_pin: bool,
    pub(crate) continuation_question: Option<&'a ContinueRequest>,
    /// The request with any echoed spending choice removed.
    pub(crate) params: &'a Value,
    pub(crate) caller: &'a Caller,
    /// Sent on a new verdict request as is. `Some(CardPolicy::Never)` asks the
    /// Spending Tracker to refuse at the limit instead of opening an approval
    /// card; every other request sends `None`, leaving its verdict body
    /// unchanged.
    pub(crate) card: Option<CardPolicy>,
    pub(crate) settings: &'a RequestSettings,
    pub(crate) choice: Option<&'a cortexkit_role_routing::errors::SpendingChoice>,
}

pub(crate) enum Attempt<R> {
    Answered(R),
    /// The settings were replaced while the spending answer was awaited, so the
    /// proposal it answers may no longer be what routing would choose. Nothing
    /// was admitted. The request has to start again under `settings` and hand
    /// `verdict` back to [`Budget::admit`].
    SettingsChanged {
        settings: RequestSettings,
        verdict: Box<Reached>,
    },
}

/// The spending answer to a proposal that is made again under new settings. It
/// keeps the admission's turn, so that no repeat of the request gets between.
pub(crate) struct Reached {
    original: Key,
    turn: Arc<tokio::sync::OwnedMutexGuard<()>>,
    allowed: Option<Box<Allowed>>,
    search: Option<key_search::Progress>,
}

impl Reached {
    pub(super) fn searching_keys(&self) -> bool {
        self.search.is_some()
    }
}

/// Keep the hold open while checking a new proposal after a settings change.
/// A repeat under the same request id can return the existing hold, so the
/// proposal must still match the question that placed it.
struct Allowed {
    binding: bound_hold::Stamp,
    run_hold_pin: Option<Arc<release::ExtensionPin>>,
    endpoint: transport::Endpoint,
    generation: Option<u64>,
    hold: ReturnHold,
    /// Releasing it closes no hold that another admission needs.
    releasable: bool,
    recovery_run: Option<Key>,
    recovery_flight: Option<Arc<()>>,
    watch: Option<EndWatch>,
    proposal: Proposal,
    asked: VerdictRequest,
    asked_unpriced: bool,
    unpriced: bool,
    estimate: Estimate,
    resolution: Option<approval_resolution::Resolution>,
}

impl Proposal {
    /// The run that its question is about.
    fn run_id(&self) -> Option<&str> {
        self.run.as_ref().map(|run| run.admission_id.as_str())
    }

    fn placement_run(&self, caller: &Caller) -> Option<cortexkit_role_budget::PlacementRun> {
        Some(cortexkit_role_budget::PlacementRun::new(
            caller.attested_module()?,
            self.first_step.as_ref()?.run_id.as_deref()?,
        ))
    }
}

const CODE: &str = "spend_limit_reached";
const MESSAGE: &str = "The configured spending limit was reached.";
const DECLINED_MESSAGE: &str = "The cost of this request was not allowed.";

/// Whether work on a login of this kind can cost money for each use. The kind is
/// `unknown` for a login that has just left the vault's list, and that can have
/// been a key, so the spending limit is asked about it as well.
fn may_pay_by_use(method: Option<&str>) -> bool {
    method.is_none_or(|method| {
        method == "unknown" || striatum_core::billing::is_api_metered_auth_method(method)
    })
}

/// A metered key's bought balance is its ordinary way to pay, not a plan extra.
pub(crate) fn is_paid_extra(uses_paid_credits: bool, method: &str) -> bool {
    uses_paid_credits && !method.is_empty() && !may_pay_by_use(Some(method))
}

/// Whether work on the chosen login can draw money, regardless of its quote.
/// A plan may cover an API key too, unless the next request draws bought credit.
pub(crate) fn pays_for_use(
    method: Option<&str>,
    uses_paid_credits: bool,
    subscription_covers: impl FnOnce() -> bool,
) -> bool {
    uses_paid_credits
        || may_pay_by_use(method)
            && (!method.is_some_and(striatum_core::billing::is_api_metered_auth_method)
                || !subscription_covers())
}

fn for_reader(mut detail: SpendLimitReached, caller: &Caller) -> Value {
    // Older runners discard the whole detail if either object contains a field
    // they don't recognize. A runner may know one extension but not the other.
    if !caller.reads_open_spend_limit {
        detail.limit.held_nanos = None;
    }
    detail.causes = None;
    let causes = if caller.reads_causes {
        causes::merge(causes::spending::for_limit(&detail), None)
    } else {
        None
    };
    causes::attach_to_detail(Some(json!(detail)), causes.as_ref())
        .expect("spending detail is always present")
}

fn refusal(detail: &SpendLimitReached, caller: &Caller) -> Refusal {
    let declined = detail.limit.reason == Some(cortexkit_role_budget::RefuseReason::Declined);
    Refusal::with(
        RefusalCode::parse(CODE),
        if declined { DECLINED_MESSAGE } else { MESSAGE },
        &for_reader(detail.clone(), caller),
    )
}

/// A stored hold may be replayed over a different channel. Project it only
/// after reading the recorded answer, never into the persisted detail.
pub(super) fn project_hold(answer: &mut Value, caller: &Caller) {
    if answer["kind"] == "hold" && answer["routing_code"] == CODE {
        if let Ok(limit) = <SpendLimitReached as serde::Deserialize>::deserialize(&answer["detail"])
        {
            answer["detail"] = for_reader(limit, caller);
        } else if let Some(detail) = answer.get_mut("detail").and_then(Value::as_object_mut) {
            // An unreadable detail can't supply new causes, but its optional
            // fields still belong only to readers that asked for them.
            if !caller.reads_causes {
                detail.remove("causes");
            }
            if !caller.reads_open_spend_limit {
                if let Some(limit) = detail.get_mut("limit").and_then(Value::as_object_mut) {
                    limit.remove("held_nanos");
                }
            }
        }
    }
}

/// What no longer matches the question that the Spending Tracker answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Login,
    Tier,
    /// What the work costs, or whether a plan pays for it.
    Price,
    Run,
}

impl From<Change> for Refusal {
    fn from(change: Change) -> Self {
        let message = match change {
            Change::Login => "The chosen login changed while routing was checking the spending limit. Retry the admission.",
            Change::Tier => "The chosen service tier changed while routing was checking the spending limit. Retry the admission.",
            Change::Price => "The expected price changed while routing was checking the spending limit. Retry the admission.",
            Change::Run => "The run on the chosen login ended or changed while routing was checking the spending limit. Retry the admission.",
        };
        Self::new(RefusalCode::parse("account_selection_unavailable"), message)
    }
}

fn spending_scope(caller: &Caller) -> (Option<&str>, Option<&str>) {
    let agent = caller.attributed_agent().map(|agent| match agent {
        AttributedAgent::AgentId(id) | AttributedAgent::OnBehalfOfAgent(id) => id.as_str(),
    });
    let project = caller
        .scope
        .as_ref()
        .and_then(|scope| scope.project_id.as_deref());
    (agent, project)
}

fn spending_owner_changed(spend_check_wait: bool) -> Refusal {
    if spend_check_wait {
        Refusal::new(
            RefusalCode::SpendCheckUnavailable,
            "Routing could not check the spending limit. Retry the same account request.",
        )
    } else {
        Refusal::with(
            RefusalCode::AccountSelectionUnavailable,
            "Routing cannot check this run with its spending tracker.",
            &json!({"cause":"spending_owner_changed"}),
        )
    }
}

fn admission_conflict() -> Refusal {
    Refusal::new(
        RefusalCode::parse("admission_conflict"),
        "The admission id was already used with different parameters.",
    )
}

pub(crate) fn continuation_id(principal: &str, selection: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(principal.len().to_le_bytes());
    hash.update(principal);
    hash.update(selection);
    format!("continue-{:x}", hash.finalize())
}

/// Whether `route.account_for` checks spending before it answers `params`: for
/// every mode that can offer a sign-in, except `continue`, which has its own
/// question about the paused run.
pub(crate) fn asks_before_answering(params: &Value) -> bool {
    params["mode"]
        .as_str()
        .is_none_or(|mode| matches!(mode, "admit" | "renew" | "reassign"))
}

pub(super) fn hold_in(reply: &Value) -> serde_json::Result<Option<BudgetHold>> {
    reply
        .get("budget_hold")
        .map(BudgetHold::deserialize)
        .transpose()
}

impl Budget {
    pub(crate) fn restore(
        store: &Arc<striatum_store::SqliteRouteStateStore>,
    ) -> Result<Self, striatum_core::RouteStateStoreError> {
        let spend =
            model_spend::ModelSpend::restored(store.model_spend_state()?, Arc::clone(store));
        let spending_records = store.account_read(|tx| tx.load_spending_records())?;
        crate::account_state::initialize(store)?;
        let mut state = State::default();
        for row in spending_records.approvals().values() {
            state.approvals.restore(row.clone());
        }
        approval_resolution::backfill(store, &mut state, &spending_records)?;
        Ok(Self(
            Arc::new(Mutex::new(state)),
            transport::Transport::with_model_spend(spend),
        ))
    }

    pub(crate) fn for_connection(credentials: &crate::SharedBrocaCredentials) -> Option<Self> {
        let credentials = credentials.lock().ok()?;
        credentials.connection_file_path.as_ref()?;
        Some(credentials.spending_tracker.clone())
    }

    pub(crate) fn for_account(
        credentials: &crate::SharedBrocaCredentials,
        store: &striatum_store::SqliteRouteStateStore,
    ) -> Option<(Self, bool)> {
        let credentials = credentials.lock().ok()?;
        let connected = credentials.connection_file_path.is_some();
        let budget = &credentials.spending_tracker;
        // Without a connection, only recorded work needs the spending veto.
        (connected || {
            let state = budget.0.lock().unwrap();
            state.approvals.any()
                || !state.unsaved_holds.is_empty()
                || crate::account_state::published_spending_records(store)
                    .is_some_and(|records| !records.recovered().is_empty())
        })
        .then(|| (budget.clone(), connected))
    }

    pub(crate) fn for_choice(
        credentials: &crate::SharedBrocaCredentials,
        store: &striatum_store::SqliteRouteStateStore,
    ) -> Option<(Self, bool)> {
        Self::for_account(credentials, store).or_else(|| {
            let budget = credentials.lock().ok()?.spending_tracker.clone();
            let remembers_refusal = !budget.0.lock().unwrap().refused.is_empty();
            remembers_refusal.then_some((budget, false))
        })
    }

    pub(super) fn for_stored_key_search(
        credentials: &crate::SharedBrocaCredentials,
        store: &striatum_store::SqliteRouteStateStore,
        original: &Key,
    ) -> Option<(Self, bool)> {
        if !key_search::enabled(credentials) {
            return None;
        }
        let credentials = credentials.lock().ok()?;
        if !matches!(
            key_search::read(store, original),
            Ok(Some(_)) | Err(AdmissionError::Refusal(_))
        ) && credentials
            .spending_tracker
            .remembered_search(original)
            .is_none()
        {
            return None;
        }
        Some((
            credentials.spending_tracker.clone(),
            credentials.connection_file_path.is_some(),
        ))
    }

    pub(super) fn observe_catalog(
        &self,
        modules: &Value,
        complete: Option<bool>,
        consumer: &Arc<subc_client_rs::SubcConsumer>,
    ) {
        self.1.replace_catalog(modules, complete, consumer);
        self.sync_kept_generation();
    }

    pub(super) fn catalog_unavailable(&self) {
        self.1.forget_withdrawal_issuers();
        self.1.model_spend().retry_save();
    }

    #[cfg(test)]
    pub(crate) fn replace_catalog(
        &self,
        modules: &Value,
        consumer: &Arc<subc_client_rs::SubcConsumer>,
    ) {
        self.observe_catalog(modules, None, consumer);
    }

    pub(super) fn may_go_on_without_verdict(&self) -> bool {
        self.1.model_spend().may_go_on()
    }

    #[cfg(test)]
    pub(super) fn with_checkpoint_for_test(
        confirmed: striatum_store::ModelSpendState,
        write: impl Fn(&striatum_store::ModelSpendState) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self(
            Default::default(),
            transport::Transport::with_model_spend(
                model_spend::ModelSpend::with_checkpoint_for_test(confirmed, write),
            ),
        )
    }

    #[cfg(test)]
    pub(super) fn before_final_send_for_test(&self, action: impl FnOnce() + Send + 'static) {
        self.1.set_before_final_send(action);
    }

    #[cfg(test)]
    pub(super) fn before_withdrawal_send_for_test(&self, action: impl FnOnce() + Send + 'static) {
        self.1.set_before_withdrawal_send(action);
    }

    pub(super) fn clear_consumer(&self) {
        self.1.clear_consumer();
    }

    #[cfg(test)]
    pub(super) fn forget_holds_for_test(&self) {
        self.0.lock().unwrap().holds.clear();
    }

    /// Fill the disputes with others until the newest is one too many, and
    /// return how many are left.
    #[cfg(test)]
    pub(super) fn overfill_disputes_for_test(&self) -> usize {
        let mut state = self.0.lock().unwrap();
        for other in 0..disputes::MAX_DISPUTES {
            let placement = ("fixture-other".to_owned(), format!("fixture-other-{other}"));
            state.dispute(
                placement,
                "fixture-other-owner",
                None,
                false,
                crate::now_ms(),
            );
        }
        state.disputes.len()
    }

    #[cfg(test)]
    pub(super) fn has_waiter_for_test(&self, key: &Key) -> bool {
        // The admission holds one reference. Its end takes a second one
        // before waiting for the verdict, even when no grant exists yet.
        self.0
            .lock()
            .unwrap()
            .flights
            .get(key)
            .is_some_and(|flight| flight.strong_count() > 1)
    }

    #[cfg(test)]
    pub(super) fn owner_for_test(&self) -> Option<String> {
        self.1.owner_for_test()
    }

    #[cfg(test)]
    pub(super) fn flight_users_for_test(&self, original: &Key) -> usize {
        self.0
            .lock()
            .unwrap()
            .flights
            .get(original)
            .map_or(0, Weak::strong_count)
    }

    fn flight(&self, original: &Key) -> Arc<Flight> {
        let mut state = self.0.lock().unwrap();
        state.flights.retain(|_, flight| flight.strong_count() != 0);
        state
            .flights
            .get(original)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let flight = Arc::new(Flight::default());
                state
                    .flights
                    .insert(original.clone(), Arc::downgrade(&flight));
                flight
            })
    }
}
