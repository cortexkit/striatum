//! Spending checks sit between two allocator commands, never inside one.

mod admission_probe;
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
mod superseded;
mod tracker_damage;
mod transport;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use cortexkit_role_budget::{
    CardPolicy, EstCovers, Kind, SpendLimitReached, Verdict, VerdictAsk, VerdictReply,
    VerdictRequest,
};
use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::{
    ContinueAnswer, ContinueHold, ContinueRefusal, ContinueRequest,
};
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal, RefusalCode};
use return_hold::{Exposure, ReturnHold};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::ModelFact;

use self::disputes::Disputes;
use self::kept_questions::{KeptQuestions, Scope as KeptScope};
use self::moves::{
    extension_id, normalized_tier, only_looks_for_hold, recovery_question, EndWatch, EndWatches,
    HoldRejected, Move,
};
use self::pending_cards::{PendingCard, PendingCards};
use self::release::{ApprovedTerms, Releases};
use self::tracker_damage::spend_check_unavailable;
use super::accounts::AdmissionError;
use super::Caller;
use crate::account_selection::OpReply;
use crate::causes;
use crate::fusiform_catalog::{PlaneCatalog, RouteTimeWindows};
use crate::request_settings::RequestSettings;
use crate::route_binding::AttributedAgent;
use crate::task_profile_refresh::{self, ProfileSnapshot};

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

impl State {
    fn standings_for_run(&self, run: &Key) -> impl Iterator<Item = &Standing> {
        self.continuation_pending
            .get(run)
            .into_iter()
            .chain(self.standing.get(run))
            .chain(
                self.standing_by_run
                    .get(run)
                    .into_iter()
                    .flatten()
                    .filter_map(|admission| self.standing.get(admission)),
            )
    }

    fn has_other_owner(
        &self,
        run: &Key,
        now: u64,
        spend_check_wait: bool,
        mut differs: impl FnMut(&str) -> bool,
    ) -> bool {
        self.holds
            .get(run)
            .is_some_and(|known| differs(known.hold.owner()))
            || self.standings_for_run(run).any(|prior| {
                (!spend_check_wait || prior.limit_resets_at_ms > now) && differs(&prior.owner)
            })
            || self.pending_cards.has_other_owner(run, &mut differs)
            || self.recovered_owner_differs(run, &mut differs)
            || self.superseded_holds.has_other_owner(run, now, differs)
    }

    fn remember_standing(&mut self, admission: Key, standing: Standing) {
        self.forget_standing(&admission);
        // A run can end after the card is past its withdrawal deadline. Keep
        // its admissions indexed until their replay questions are retired.
        if let Some(run) = standing.terms.proposal.run_id() {
            self.standing_by_run
                .entry((admission.0.clone(), run.to_owned()))
                .or_default()
                .insert(admission.clone());
        }
        self.standing.insert(admission, standing);
    }

    fn forget_standing(&mut self, admission: &Key) {
        let Some(standing) = self.standing.remove(admission) else {
            return;
        };
        if let Some(run) = standing.terms.proposal.run_id() {
            let key = (admission.0.clone(), run.to_owned());
            if let Some(admissions) = self.standing_by_run.get_mut(&key) {
                admissions.remove(admission);
                if admissions.is_empty() {
                    self.standing_by_run.remove(&key);
                }
            }
        }
    }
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

    fn asked_first_step(&self, request: &VerdictRequest, estimate: Estimate) -> Option<u64> {
        self.first_step.as_ref()?;
        (request.strict_placement == Some(true)
            && request.est_covers.is_none()
            && request.hold_id.is_none()
            && estimate.rule != estimate::UNPRICED_MINIMUM_RULE
            && estimate.rule != estimate::FALLBACK_CATALOG_RATE_RULE
            && estimate.nanos == Some(request.est_cost_nanos))
        .then_some(request.est_cost_nanos)
    }
}

impl Proposal {
    /// Quote the live proposal if the earlier strict question covers it.
    /// Compare amounts in the earlier question's form: for a step or a whole
    /// run, or absent when no price was known.
    fn covered_quote(
        &self,
        card: &QuestionTerms,
        agent_id: Option<&str>,
        project_id: Option<&str>,
        now: u64,
        choice_form: Option<bool>,
        whole_run: Option<estimate::Quote>,
        profiles: Option<&ProfileSnapshot>,
        caller: &Caller,
    ) -> Result<Option<estimate::Quote>, &str> {
        if self.paid_extra != card.proposal.paid_extra {
            return Ok(None);
        }
        let covers_run = whole_run.is_some();
        let quote = match whole_run {
            Some(quote) => quote,
            None => {
                self.step_quote_with_output(now, profiles, card.estimate.output_tokens, || {})?
            }
        };
        let nanos = quote.estimate.nanos;
        // A tracker that needs an amount was sent the minimum in place of an
        // unknown price. A price that is still unknown is compared the same way.
        let named_minimum = !card.unpriced
            && card.request.est_cost_nanos == estimate::UNPRICED_MINIMUM_NANOS
            && (card.estimate.rule == estimate::UNPRICED_MINIMUM_RULE
                || card.estimate.nanos.is_none());
        let mut request = VerdictRequest::new(
            &card.request.request_id,
            card.request.kind,
            nanos.unwrap_or(estimate::UNPRICED_MINIMUM_NANOS),
        )
        .with_strict_placement();
        if covers_run {
            request = request.with_est_covers(EstCovers::Run);
        } else if card.request.run.is_some() {
            request.run = self.placement_run(caller);
        }
        request.credential_id = Some(self.credential_id.clone());
        request.agent_id = agent_id.map(str::to_owned);
        request.project_id = project_id.map(str::to_owned);
        Ok(transport::as_sent(
            &request,
            choice_form.unwrap_or(nanos.is_none() && !named_minimum),
        )
        .strict_placement_is_covered_by(Some(&transport::as_sent(&card.request, card.unpriced)))
        .then_some(quote))
    }
}

impl Allowed {
    /// Why the hold doesn't cover the new proposal. The card policy makes no
    /// difference to an answer that opened no card.
    fn mismatch(
        &self,
        proposal: &Proposal,
        request: &VerdictRequest,
        unpriced: bool,
    ) -> Option<Change> {
        if self.proposal.credential_id != proposal.credential_id
            || self.proposal.account_id != proposal.account_id
        {
            return Some(Change::Login);
        }
        if self.proposal.chosen_tier != proposal.chosen_tier {
            return Some(Change::Tier);
        }
        if self.proposal.run_id() != proposal.run_id() {
            return Some(Change::Run);
        }
        if self.proposal.paid_extra != proposal.paid_extra {
            return Some(Change::Price);
        }
        let mut asked = self.asked.clone();
        asked.card = request.card;
        (asked != *request || self.asked_unpriced != unpriced).then_some(Change::Price)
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

/// How long work waits before it asks whether the update was installed.
const UPDATE_RETRY_S: u64 = 60;

/// The module that has to be updated before a paid placement is safe.
#[derive(Clone, Copy)]
enum Outdated {
    /// The Spending Tracker is too old to look for a run's hold or to compare a
    /// placement with an earlier one. It could take the search for a changed
    /// question and close the card that the run has open, and its answer could
    /// be about another key.
    SpendingTracker,
    /// The runner couldn't stop a resumed run on the final refusal that a
    /// strict placement can get.
    Runner,
}

fn update_needed(outdated: Outdated, retry_ms: Option<u64>) -> Refusal {
    let (module, cause) = match outdated {
        Outdated::SpendingTracker => ("Spending Tracker", causes::spending::TRACKER_UPDATE.code),
        Outdated::Runner => ("runner", causes::spending::RUNNER_UPDATE.code),
    };
    let mut detail = json!({
        "code": "account_selection_unavailable",
        "cause": cause,
        "decision_id": null,
        "exclusions": [],
    });
    let mut message = format!("The {module} needs an update before routing can check the spending limit of the key that this run would use. Update it on the Modules page");
    if let Some(retry_ms) = retry_ms {
        detail["retry_after_s"] = json!(retry_ms / 1000);
        detail["retry_after_ms"] = json!(retry_ms);
        message.push_str("; the run then goes on by itself");
    }
    message.push('.');
    Refusal::with(RefusalCode::AccountSelectionUnavailable, message, &detail)
}

/// The Spending Tracker's earlier answer under this request id was for another
/// login or cost. A repeat gets the same answer, so this must not look like a
/// limit or a pause: only a new request is checked afresh.
fn placement_changed() -> Refusal {
    let mut refusal = Refusal::account_unservable(
        AccountUnservableReason::SpendingPlacementChanged,
        vec![],
        vec![],
    );
    refusal.message = "The spending check made earlier for this request was for another login or cost, so nothing was sent. Start a new request to have it checked again.".into();
    refusal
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

fn missing_quote(tier: &str) -> Refusal {
    Refusal::with(
        RefusalCode::parse("account_selection_unavailable"),
        format!(
            "Routing has no complete {tier} price quote for the chosen login. Retry the admission."
        ),
        &json!({"service_tier":tier}),
    )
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

fn try_plans<R: AllocationReply>(
    allocate: impl Fn(Pass) -> R,
    retry: &approvals::Retry,
) -> Option<R> {
    let reply = allocate(Pass {
        search: None,
        decision_id: crate::account_selection::new_id("acd"),
        phase: Arc::new(Phase::Propose {
            output: Arc::default(),
            admission_body: Arc::new(OnceLock::new()),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: crate::now_ms(),
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: true,
            probe: false,
            key_search_probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: Some(retry.clone()),
        }),
    });
    if !reply.is_error() {
        retry.grant_check(None).committed();
    }
    (!reply.is_error()).then_some(reply)
}

/// What an observation or a release says about the spending of an admission that
/// ends with it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum End {
    /// A run used it, and the run's runner looks after the hold that the stored
    /// answer names. The runner doesn't know any other hold from routing.
    Used { named: Option<BudgetHold> },
    /// No run ever used it. `placed` is the hold that it placed itself and
    /// nobody else needs, for a routing that was started since and remembers
    /// none. `named` is the hold in its stored answer, whoever placed it.
    Unused {
        placed: Option<BudgetHold>,
        named: Option<BudgetHold>,
    },
    /// The runner returns an unused linked grant's hold before releasing its admission.
    RunnerReleased,
    /// There is no such admission. Its request may still wait for a verdict.
    Unknown,
}

const END: &str = "spending_end";

impl End {
    fn named(&self) -> Option<&BudgetHold> {
        match self {
            Self::Used { named } | Self::Unused { named, .. } => named.as_ref(),
            Self::Unknown | Self::RunnerReleased => None,
        }
    }

    /// The writer's answer is the only way out of its command. The mark is taken
    /// off again before anybody else reads the answer.
    pub(crate) fn mark(self, result: &mut Value) {
        result[END] = json!(self);
    }

    pub(crate) fn take(result: &mut Value) -> Option<Self> {
        let mark = result.as_object_mut()?.remove(END)?;
        serde_json::from_value(mark).ok()
    }
}

/// The hold that an admission's stored answer names.
pub(crate) fn stored_hold(reply_json: &str) -> serde_json::Result<Option<BudgetHold>> {
    hold_in(&stored_reply(reply_json)?)
}

pub(crate) fn same_hold(left: &BudgetHold, right: &BudgetHold) -> bool {
    left.hold_id == right.hold_id && left.owner() == right.owner()
}

/// Beside `budget_hold` in the stored answer of a renewal or reassignment that
/// placed the hold itself. The answers on the wire don't carry it.
pub(crate) const PLACED_HOLD: &str = "budget_hold_placed";

/// `true` in the stored and the sent answer of a choice that is paid on top of a
/// plan, and absent otherwise.
pub(crate) const PAID_CREDITS: &str = "paid_credits";

/// The hold that a stored answer marked with [`PAID_CREDITS`] names, or `None`
/// for an answer without the mark. A marked one without a hold can come from a
/// tracker that was silent, not only from one without a limit.
pub(crate) fn marked_extra(reply_json: &str) -> Option<Option<BudgetHold>> {
    // Hardly any answer has the mark, and parsing them all would cost more.
    if !reply_json.contains(PAID_CREDITS) {
        return None;
    }
    let reply: Value = serde_json::from_str(reply_json).ok()?;
    (reply[PAID_CREDITS] == true).then_some(hold_in(&reply).ok()?)
}

/// The hold that an admission placed itself, from its stored answer. `None` for
/// a renewal or reassignment that shares the hold of its run: its end must not
/// release money that the run may still need.
pub(crate) fn placed_hold(request_mode: &str, reply_json: &str) -> Option<BudgetHold> {
    // An unreadable hold can only expire at its owner. Never guess where to
    // send a release based on a partial record.
    let reply = stored_reply(reply_json).ok()?;
    // A new admission has no run that it could share a hold with.
    (request_mode == "admit" || reply[PLACED_HOLD] == true)
        .then(|| hold_in(&reply).ok().flatten())
        .flatten()
}

/// A renewal or reassignment can name a hold placed under another admission.
pub(crate) fn saved_hold(
    request_mode: &str,
    reply_json: &str,
) -> serde_json::Result<Option<(BudgetHold, bool)>> {
    let reply = stored_reply(reply_json)?;
    let shared = matches!(request_mode, "renew" | "reassign") && reply[PLACED_HOLD] != true;
    Ok(hold_in(&reply)?.map(|hold| (hold, shared)))
}

fn stored_reply(reply_json: &str) -> serde_json::Result<Value> {
    // Most answers name no hold, and parsing them all would cost more.
    if !reply_json.contains("budget_hold") {
        return Ok(Value::Null);
    }
    serde_json::from_str(reply_json)
}

pub(super) fn hold_in(reply: &Value) -> serde_json::Result<Option<BudgetHold>> {
    reply
        .get("budget_hold")
        .map(BudgetHold::deserialize)
        .transpose()
}

impl Pass {
    fn grant_resolution(&self) -> Option<&approval_resolution::GrantResolution> {
        match self.phase.as_ref() {
            Phase::Commit {
                approval_resolution,
                ..
            } => approval_resolution.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn resolve_before_allocation(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        if let Some(resolution) = self.grant_resolution() {
            // Queue order decides whether the paid allow still names a usable
            // hold. In particular a release committed earlier in this batch
            // must leave the approval unresolved.
            let Phase::Commit { hold_check, .. } = self.phase.as_ref() else {
                unreachable!()
            };
            resolution.write(tx, hold_check.as_ref())?;
        }
        Ok(())
    }

    pub(crate) fn note_grant_veto(&self, error: &AdmissionError) {
        if let Some(resolution) = self.grant_resolution() {
            if matches!(error, AdmissionError::Budget | AdmissionError::Refusal(_)) {
                resolution.veto.store(true, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn resolved_despite_veto(&self) -> bool {
        self.grant_resolution()
            .is_some_and(|resolution| resolution.vetoed())
    }

    pub(crate) fn settle_resolution<T>(&self, result: &Result<T, AdmissionError>) {
        if let Some(resolution) = self.grant_resolution() {
            resolution.settled(result);
        }
    }

    pub(crate) fn note_paid_credits(&self, uses_paid_credits: bool) {
        if let Phase::Propose { paid_credits, .. } | Phase::Commit { paid_credits, .. } =
            self.phase.as_ref()
        {
            paid_credits.store(uses_paid_credits, Ordering::Relaxed);
        }
    }

    /// The Spending Tracker refused to pay credit for this request.
    pub(crate) fn plans_only(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Propose {
                plans_only: true,
                ..
            }
        )
    }

    /// The run that the answered question was about.
    pub(crate) fn asked_run(&self) -> Option<&ServedRun> {
        match self.phase.as_ref() {
            Phase::Commit { proposal, .. } => proposal.run.as_ref(),
            _ => None,
        }
    }

    /// Whether routing remembers `hold` as the open one of the run that asks
    /// for money under `spending_id`.
    pub(crate) fn is_hold_of_run(&self, spending_id: &str, hold: &BudgetHold) -> bool {
        let Phase::Propose {
            inheritance: Some(probe),
            ..
        } = self.phase.as_ref()
        else {
            return false;
        };
        let run = (probe.original.0.clone(), spending_id.to_owned());
        let state = probe.budget.0.lock().unwrap();
        state.holds.get(&run).is_some_and(|known| {
            same_hold(&known.hold, hold) && known.hold.expires_at_ms > crate::now_ms()
        })
    }

    pub(crate) fn note_run(&self, served: Option<ServedRun>) {
        if let Phase::Propose { run, .. } | Phase::Commit { run, .. } = self.phase.as_ref() {
            *run.lock().unwrap() = served;
        }
    }

    /// Called by the writer after it has validated the predecessor. Even an
    /// expired hold identifies the module that answered for this live run.
    pub(crate) fn note_saved_hold(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
        saved: impl FnOnce() -> serde_json::Result<Option<(BudgetHold, bool)>>,
        spending_id: Option<&str>,
    ) {
        let Phase::Propose {
            inheritance: Some(probe),
            changed_owner,
            ..
        } = self.phase.as_ref()
        else {
            return;
        };
        if changed_owner.is_some() {
            return;
        }
        let run = spending_id.map_or_else(
            || probe.original.clone(),
            |id| (probe.original.0.clone(), id.to_owned()),
        );
        let now = crate::now_ms();
        let endpoint = std::cell::LazyCell::new(|| probe.budget.1.endpoint().ok());
        let differs = |issuer: &str| {
            endpoint
                .as_ref()
                .is_some_and(|owner| owner.module() != issuer)
        };
        let state = &probe.budget.0;
        let known = {
            let state = state.lock().unwrap();
            if state.has_other_owner(&run, now, probe.spend_check_wait, differs)
                || endpoint
                    .as_ref()
                    .is_some_and(|owner| tx.run_has_other_hold_issuer(&run, owner.module()))
            {
                *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
                return;
            }
            state.holds.contains_key(&run) || tx.run_binding(&run).is_some()
        };
        if known {
            return;
        }
        // Only a missing hold allows a lookup. A malformed one may belong to
        // another tracker, even if the current tracker knows the same ID.
        let Ok(saved) = saved() else {
            *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
            return;
        };
        if let Some((hold, _)) = saved {
            if differs(hold.owner()) {
                *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
                return;
            }
            *probe.found.lock().unwrap() = Ok(Some(InheritedHold { hold }));
        }
    }

    pub(crate) fn owner_refusal(&self) -> Option<Refusal> {
        let Phase::Propose {
            changed_owner,
            inheritance,
            choice_probe,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        if *choice_probe {
            return None;
        }
        changed_owner.clone().or_else(|| {
            inheritance
                .as_ref()
                .and_then(|probe| probe.found.lock().unwrap().as_ref().err().cloned())
        })
    }

    pub(crate) fn rolled_back(&self) -> bool {
        match self.phase.as_ref() {
            Phase::Propose {
                output,
                key_search_probe,
                ..
            } => {
                *key_search_probe
                    || output.lock().unwrap().is_some()
                    || self.owner_refusal().is_some()
            }
            Phase::Commit { changed, .. } => changed.lock().unwrap().is_some(),
            Phase::Continue(..) => false,
        }
    }

    pub(crate) fn admission_body(&self, body: &str) -> Option<Refusal> {
        if let Some(refusal) = self
            .search
            .as_ref()
            .and_then(|search| search.check_body(body))
        {
            return Some(refusal);
        }
        let Phase::Propose {
            output,
            admission_body,
            standing,
            needs_live_terms,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        if let Some(prior) = standing {
            if prior.admission_body.as_deref() != Some(body) {
                return Some(admission_conflict());
            }
            if !needs_live_terms {
                // A paused admission asks the card's original question even when
                // the roster no longer has a suitable login. An allow still has
                // to pass the allocator again before any spend can start.
                *output.lock().unwrap() = Some(prior.clone());
                return Some(Change::Login.into());
            }
        }
        let _ = admission_body.set(body.to_owned());
        None
    }

    pub(crate) fn decision_id(&self) -> &str {
        &self.decision_id
    }

    pub(crate) fn estimate(&self) -> Option<Estimate> {
        match self.phase.as_ref() {
            Phase::Commit { estimate, .. } => Some(*estimate),
            _ => None,
        }
    }

    pub(crate) fn hold(&self) -> Option<&BudgetHold> {
        match self.phase.as_ref() {
            Phase::Commit { hold, .. } => hold.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn check_exclusion(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        if let Phase::Commit {
            hold_check: Some(check),
            ..
        } = self.phase.as_ref()
        {
            check.run(tx)?;
        }
        Ok(())
    }

    pub(crate) fn reset_exclusion_check(&self) {
        if let Phase::Commit {
            hold_check: Some(check),
            ..
        } = self.phase.as_ref()
        {
            check.reset();
        }
    }

    /// Whether the admission placed [`Self::hold`] itself.
    pub(crate) fn places_hold(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Commit {
                places_hold: true,
                ..
            }
        )
    }

    pub(crate) fn continuation_answer(&self) -> Option<ContinueAnswer> {
        match self.phase.as_ref() {
            Phase::Continue(answer, ..) => Some(answer.clone()),
            _ => None,
        }
    }

    pub(crate) fn card_issuer(&self) -> Option<&str> {
        match self.phase.as_ref() {
            Phase::Continue(_, owner, _) => owner.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn pending_save(&self) -> Option<approvals::PendingSave> {
        match self.phase.as_ref() {
            Phase::Continue(_, _, pending) => pending.clone(),
            _ => None,
        }
    }

    pub(crate) fn retry_approval(&self) -> Option<Refusal> {
        let Phase::Propose {
            approval_retry: Some(retry),
            run,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        retry.check(
            run.lock()
                .unwrap()
                .as_ref()
                .map(|run| run.admission_id.as_str()),
        )
    }

    pub(crate) fn retry_approval_for(&self, run: &str) -> Option<Refusal> {
        match self.phase.as_ref() {
            Phase::Propose {
                approval_retry: Some(retry),
                ..
            } => retry.check(Some(run)),
            _ => None,
        }
    }

    pub(crate) fn check_approvals(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        match self.phase.as_ref() {
            Phase::Propose {
                approval_retry: Some(retry),
                run,
                ..
            } => {
                let run = run
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|run| (retry.work.0.clone(), run.admission_id.clone()));
                retry.grant_check(run).apply(tx)?;
            }
            Phase::Commit {
                approval_check: Some(approval_check),
                ..
            } => approval_check.apply(tx)?,
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn check<'a>(
        &self,
        result: &Value,
        fingerprint: &str,
        select_id: Option<&str>,
        select_task_usd: Option<f64>,
        route_terms: (&str, &str, Option<&str>),
        input_tokens: u64,
        nonpayable: bool,
        subscription_covers: impl FnOnce(&str) -> bool,
        price_inputs: impl FnOnce(Option<u64>) -> PriceInputs<'a>,
    ) -> Result<(), AdmissionError> {
        // A replay didn't run the allocator, and its standing answer needs
        // neither another verdict nor a new ledger entry.
        if result["reason"]["decision_id"] != self.decision_id {
            return Ok(());
        }
        if nonpayable {
            match self.phase.as_ref() {
                Phase::Commit { .. } => return Err(AdmissionError::Budget),
                _ if !self.is_choice_probe() => return Ok(()),
                _ => {}
            }
        }
        let account = &result["account"];
        let credential_id = account["credential_id"].as_str().unwrap_or_default();
        let account_id = account["account_id"].as_str().unwrap_or_default();
        let chosen_tier = result["service_tier_chosen"].as_str();
        let method = account["method"].as_str();
        let metered = may_pay_by_use(method);
        match self.phase.as_ref() {
            Phase::Propose {
                output,
                admission_body,
                paid_credits,
                credit_at_ms,
                run,
                inheritance,
                probe,
                choice_probe,
                approval_retry,
                ..
            } => {
                if let Some(refusal) = self.owner_refusal() {
                    return Err(AdmissionError::Refusal(refusal));
                }
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                let pays = !nonpayable
                    && pays_for_use(method, uses_paid_credits, || {
                        subscription_covers(credential_id)
                    });
                if !probe && !pays {
                    return Ok(());
                }
                let credit_at_ms = (!nonpayable
                    && uses_paid_credits
                    && !method.is_some_and(striatum_core::billing::is_api_metered_auth_method))
                .then_some(*credit_at_ms);
                let PriceInputs {
                    mut fact,
                    time_windows,
                    catalog,
                    credit_rates,
                    first_step,
                } = price_inputs(credit_at_ms);
                let (provider, model, requested_model) = route_terms;
                let explicitly_free = credit_at_ms.is_none()
                    && normalized_tier(chosen_tier) == "standard"
                    && fact.as_ref().is_some_and(estimate::is_explicitly_free);
                if let Some(retry) = approval_retry
                    .as_ref()
                    .filter(|retry| retry.offline && !choice_probe && self.search.is_none())
                {
                    retry
                        .paid
                        .store(pays && !explicitly_free, Ordering::Relaxed);
                    return Ok(());
                }
                if !probe && explicitly_free {
                    return Ok(());
                }
                if let (None, Some(tier), Some(fact), Some(catalog)) =
                    (credit_at_ms, chosen_tier, &mut fact, catalog)
                {
                    estimate::attach_mode_rates(fact, catalog, tier);
                }
                *output.lock().unwrap() = Some(Proposal {
                    requires_verdict: pays && !explicitly_free,
                    decision_id: self.decision_id.clone(),
                    credential_id: credential_id.into(),
                    account_id: account_id.into(),
                    route: choice_digest::RouteTerms::new(provider, model, requested_model, method),
                    fingerprint: fingerprint.into(),
                    chosen_tier: chosen_tier.map(str::to_owned),
                    admission_body: admission_body.get().cloned(),
                    select_id: select_id.map(str::to_owned),
                    select_task_usd,
                    fact: fact.map(Arc::new),
                    login_prices_loaded: catalog.is_some_and(PlaneCatalog::is_loaded),
                    input_tokens,
                    first_step,
                    time_windows,
                    run: run.lock().unwrap().clone(),
                    inherited: inheritance
                        .as_ref()
                        .and_then(|probe| probe.found.lock().unwrap().as_mut().ok()?.take()),
                    on_credit: !metered,
                    uses_paid_credits,
                    paid_extra: is_paid_extra(uses_paid_credits, method.unwrap_or_default()),
                    credit_step: credit_at_ms.map(|at_ms| estimate::CreditStep {
                        at_ms,
                        rates: credit_rates,
                    }),
                });
                Err(AdmissionError::Budget)
            }
            Phase::Commit {
                proposal,
                choice,
                run,
                paid_credits,
                changed,
                price_check,
                ..
            } => {
                let live = run.lock().unwrap().clone();
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                let old_tier = proposal.chosen_tier.as_deref();
                let search_check = self
                    .search
                    .as_deref()
                    .and_then(key_search::Allocation::price_check);
                let price_check = search_check.or(price_check.as_ref());
                let tier_changed = if price_check.is_some_and(price_check::Check::normalizes_tier) {
                    normalized_tier(chosen_tier) != normalized_tier(old_tier)
                } else {
                    chosen_tier != old_tier
                };
                let change = if credential_id != proposal.credential_id
                    || account_id != proposal.account_id
                    || fingerprint != proposal.fingerprint
                {
                    Some(Change::Login)
                } else if tier_changed {
                    Some(Change::Tier)
                } else if live.as_ref().map(|run| run.admission_id.as_str()) != proposal.run_id() {
                    // The hold is the run's. Once it has ended, somebody else
                    // gives that hold back, and this work would spend without one.
                    Some(Change::Run)
                } else if is_paid_extra(uses_paid_credits, method.unwrap_or_default())
                    != proposal.paid_extra
                {
                    Some(Change::Price)
                } else if let Some(choice) = choice.as_ref().filter(|_| search_check.is_none()) {
                    let (provider, model, requested_model) = route_terms;
                    (choice_digest::RouteTerms::new(provider, model, requested_model, method)
                        != proposal.route
                        || input_tokens != proposal.input_tokens
                        || uses_paid_credits != proposal.uses_paid_credits
                        || !pays_for_use(method, uses_paid_credits, || {
                            subscription_covers(credential_id)
                        })
                        || (choice.checks_run_price()
                            && select_task_usd != proposal.select_task_usd))
                        .then_some(Change::Price)
                } else if let Some(check) = price_check {
                    (nonpayable
                        || !check.covers(
                            proposal,
                            price_check::Live {
                                route: route_terms,
                                method,
                                tier: chosen_tier,
                                input_tokens,
                                select_task_usd,
                                paid_credits: uses_paid_credits,
                            },
                            || subscription_covers(credential_id),
                            price_inputs,
                        ))
                    .then_some(Change::Price)
                } else {
                    None
                };
                let rejected = change.is_some();
                *changed.lock().unwrap() = change;
                if rejected {
                    Err(AdmissionError::Budget)
                } else {
                    Ok(())
                }
            }
            Phase::Continue(..) => Err(AdmissionError::Budget),
        }
    }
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

    fn remember_refusal(
        &self,
        original: &Key,
        request_id: &str,
        limit: &SpendLimitReached,
        card_expires_at_ms: Option<u64>,
        card_issuer: Option<&str>,
        selection: Option<&str>,
        run: Option<Key>,
        now: u64,
    ) {
        let mut state = self.0.lock().unwrap();
        let logged = state
            .refused
            .get(original)
            .is_some_and(|refused| refused.logged);
        state.refused.insert(
            original.clone(),
            LastRefusal {
                limit: limit.clone(),
                card_issuer: card_issuer.map(str::to_owned),
                selection: selection.map(str::to_owned),
                request_id: request_id.to_owned(),
                card_expires_at_ms,
                run,
                asked_at_ms: now,
                logged,
            },
        );
        if state.refused.len() > MAX_REFUSED {
            let oldest = state
                .refused
                .iter()
                .min_by_key(|(_, refused)| refused.asked_at_ms)
                .map(|(admission, _)| admission.clone());
            if let Some(oldest) = oldest {
                state.refused.remove(&oldest);
            }
        }
    }

    /// What the Spending Tracker last said about this admission, if that was a
    /// refusal. Its silence is no permission: it holds for the run whatever
    /// login, price or model the run asks for now, until the limit's next period.
    fn last_refusal(
        &self,
        original: &Key,
        now: u64,
        spend_check_wait: bool,
    ) -> Option<SpendLimitReached> {
        let (limit, first) = {
            let mut state = self.0.lock().unwrap();
            let refused = state.refused.get_mut(original).filter(|refused| {
                // The period can end while the owner question is in flight.
                !spend_check_wait || refused.limit.limit.resets_at_ms > now
            })?;
            refused.asked_at_ms = now;
            let first = !std::mem::replace(&mut refused.logged, true);
            let mut limit = refused.limit.clone();
            if refused.card_expires_at_ms.is_some_and(|at| at <= now) {
                limit.card_id = None;
            }
            (limit, first)
        };
        if first {
            let answer = if limit.card_id.is_some() {
                "is still waiting for your approval"
            } else {
                "is still stopped by its spending limit"
            };
            crate::warn_operator(format!(
                "[striatum] WARN: the Spending Tracker didn't answer, so its last answer stays: run {:?} {answer}. Routing asks again whenever the run does, and lets it go on after an approval or when the limit starts anew at {}",
                original.1,
                crate::account_selection::rfc3339(limit.limit.resets_at_ms as i64),
            ));
        }
        Some(limit)
    }

    /// `reached` is the answer from the attempt that the settings change ended.
    /// A request starts again once: with it, this attempt always answers.
    #[inline(never)]
    pub(crate) fn admit<'a, R: AllocationReply + Send + 'a>(
        &'a self,
        question: Question<'a>,
        reached: Option<Box<Reached>>,
        allocate_current: impl Fn(&RequestSettings, Pass) -> R + Sync + 'a,
    ) -> std::pin::Pin<Box<impl std::future::Future<Output = Attempt<R>> + 'a>> {
        // The large future's construction slot must not stay on its caller's
        // stack while polling enters the allocator.
        Box::pin(self.admit_inner(question, reached, allocate_current))
    }

    async fn admit_inner<R: AllocationReply + Send>(
        &self,
        question: Question<'_>,
        reached: Option<Box<Reached>>,
        allocate_current: impl Fn(&RequestSettings, Pass) -> R + Sync,
    ) -> Attempt<R> {
        let Question {
            renewal,
            connected,
            store,
            credentials,
            surface,
            original,
            selection,
            on_pin,
            continuation_question,
            params,
            caller,
            card,
            settings,
            choice,
        } = question;
        let advancing = reached
            .as_ref()
            .is_some_and(|reached| reached.search.is_some());
        let echo = choice
            .filter(|_| !advancing)
            .map(|choice| choice_attempt::Echo {
                choice,
                original: &original,
                params,
                selection,
                caller,
            });
        let retry_choice = || echo.map(|echo| Attempt::Answered(R::refused(echo.retry())));
        let unavailable = |otherwise: &dyn Fn() -> Refusal| {
            echo.map_or_else(otherwise, |echo| echo.unavailable(self))
        };
        let hold_rejected = |rejected| {
            if let Some(echo) = echo.filter(|_| !matches!(rejected, moves::HoldRejected::RunEnded))
            {
                Attempt::Answered(R::refused(echo.unavailable(self)))
            } else {
                self.refuse_run_hold(&original, caller, rejected)
            }
        };
        let continuation = surface == Surface::Continuation;
        let spending_unsettled = caller.spending_unsettled
            && !caller
                .attested_module()
                .is_some_and(super::consumers::is_media_provider);
        let billing = continuation_question.is_some_and(|request| {
            request.exhausted.limit_window
                == cortexkit_role_routing::account_continue::BILLING_EXHAUSTED
        });
        let kept_scope = (!continuation || continuation_question.is_some()).then_some(KeptScope {
            original: &original,
            continuation: continuation_question,
        });
        let restarted = reached.is_some();
        let replaced_settings = || {
            (!restarted && echo.is_none())
                .then(|| settings.replaced())
                .flatten()
        };
        // Serialize budget work for one run, not the allocator. Other requests may
        // use the writer and the same budget owner while a verdict is pending.
        let (turn, mut allowed, mut search) = match reached {
            Some(reached) => (reached.turn, reached.allowed, reached.search),
            None => (
                Arc::new(self.flight(&original).lock_owned().await),
                None,
                None,
            ),
        };
        let search_enabled = !continuation && key_search::enabled(credentials);
        // Requests with other_key go through the routing v1 parser and source checks.
        let linked =
            search_enabled && surface == Surface::RoutingV1 && params.get("other_key").is_some();
        let stated_card_never = super::accounts::requested_card(params).is_some();
        let card = if linked {
            Some(CardPolicy::Never)
        } else {
            card
        };
        if search_enabled && !restarted {
            search = match key_search::read(store, &original) {
                Ok(entry) => entry
                    .map(|entry| key_search::Progress::loaded(entry, crate::now_ms()))
                    .or_else(|| self.remembered_search(&original)),
                Err(AdmissionError::Refusal(refusal)) => {
                    return Attempt::Answered(R::refused(refusal))
                }
                Err(_) => return Attempt::Answered(R::refused(key_search::unavailable(caller))),
            };
            if let Some(progress) = &mut search {
                progress.prepare_retry(
                    crate::now_ms(),
                    self.approval_blocks(store, &original, None, None),
                );
            }
        }
        let card = search
            .as_ref()
            .map_or(card, key_search::Progress::card_policy);
        let continue_search = |progress, settings: &RequestSettings| Attempt::SettingsChanged {
            settings: settings.replaced().unwrap_or_else(|| settings.clone()),
            verdict: Box::new(Reached {
                original: original.clone(),
                turn: turn.clone(),
                allowed: None,
                search: Some(progress),
            }),
        };
        let search_allocation = search
            .as_ref()
            .map(|progress| {
                let mut allocation = progress.allocation(None, progress.only());
                if !advancing {
                    progress.validate(&mut allocation, stated_card_never);
                }
                allocation
            })
            .or_else(|| linked.then(key_search::Allocation::linked))
            .map(Arc::new);
        let live_settings = echo.and_then(|_| settings.replaced());
        let settings = live_settings.as_ref().unwrap_or(settings);
        let allocate = |pass: Pass| {
            let pass = match &search_allocation {
                Some(restriction) => pass.with_search(restriction.clone()),
                None => pass,
            };
            allocate_current(settings, pass)
        };
        let settle = |progress, stop_after, for_free| {
            Box::pin(self.settle_unavailable_key(key_search::Settlement {
                store,
                turn: &turn,
                original: &original,
                caller,
                connected,
                spending_unsettled,
                stop_after,
                for_free,
                echo,
                progress,
            }))
        };
        macro_rules! settle_unused {
            ($cleanup:expr) => {
                if let Err(error) = $cleanup.await {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.release_refusal(&original, caller, Some(error)),
                        |echo| echo.unavailable(self),
                    )));
                }
            };
        }
        macro_rules! settle_resolution {
            ($write:expr) => {
                if let Err(error) = $write.await {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.approval_save_failed(&original, caller, error),
                        |echo| echo.unavailable(self),
                    )));
                }
            };
        }
        macro_rules! save_recovered {
            ($write:expr) => {
                match $write.await {
                    Ok(crate::account_state::RecoveryWrite::Saved) => true,
                    Ok(crate::account_state::RecoveryWrite::Recorded) => false,
                    Ok(crate::account_state::RecoveryWrite::RunEnded) => {
                        return self.refuse_run_hold(
                            &original,
                            caller,
                            moves::HoldRejected::RunEnded,
                        );
                    }
                    Ok(crate::account_state::RecoveryWrite::Conflict) => {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.approval_owner_changed(&original, caller)
                        })));
                    }
                    Err(error) => {
                        return Attempt::Answered(R::refused(echo.map_or_else(
                            || self.approval_save_failed(&original, caller, error),
                            |echo| echo.unavailable(self),
                        )))
                    }
                }
            };
        }
        let now = crate::now_ms();
        let admission_probe::Probed {
            previous,
            card_owner,
            own_card,
            kept_generation,
            mut existing_hold,
            mut proposal,
            inheritance,
            dispatch_probe,
            free_retry,
            free_search,
            approval_retry,
        } = match self
            .probe_admission(
                store,
                &turn,
                &original,
                caller,
                selection,
                continuation,
                billing,
                connected,
                on_pin,
                kept_scope,
                search.is_some() || linked,
                &mut allowed,
                echo,
                now,
                &allocate,
            )
            .await
        {
            Ok(probed) => probed,
            Err(answer) => {
                if linked
                    && search.is_none()
                    && answer.is_error()
                    && search_allocation.as_ref().is_some_and(|allocation| {
                        allocation.source().is_some() && key_search::matched(allocation)
                    })
                {
                    return Attempt::Answered(R::refused(key_search::no_other_key(
                        search_allocation.as_ref().is_some_and(|allocation| {
                            allocation
                                .exhausted
                                .load(std::sync::atomic::Ordering::Relaxed)
                        }),
                    )));
                }
                if let Some((progress, allocation)) =
                    search.as_ref().zip(search_allocation.as_deref())
                {
                    if key_search::closed_matches(allocation) {
                        let expired = progress
                            .retry(now, self.approval_blocks(store, &original, None, None))
                            == key_search::Retry::ExpiredReturn;
                        let returned = match Box::pin(
                            self.return_closed_search(store, &turn, &original, None),
                        )
                        .await
                        {
                            Ok(returned) => returned,
                            Err(error) => {
                                return Attempt::Answered(R::refused(self.release_refusal(
                                    &original,
                                    caller,
                                    Some(error),
                                )))
                            }
                        };
                        if expired && returned {
                            let restored = key_search::read(store, &original)
                                .ok()
                                .flatten()
                                .map(|entry| key_search::Progress::loaded(entry, now));
                            if let Some(resumed) = restored
                                .or_else(|| progress.revision.is_none().then(|| progress.clone()))
                            {
                                return continue_search(resumed.resumed(now), settings);
                            }
                        }
                    } else if key_search::matched(allocation) && answer.is_error() {
                        let source_ineligible = allocation.source_ineligible();
                        if source_ineligible && !progress.has_open_question() {
                            return Attempt::Answered(R::refused(key_search::no_other_key(false)));
                        }
                        if progress.has_open_question() {
                            return match settle(progress.clone(), source_ineligible, false).await {
                                Ok(_) if source_ineligible => {
                                    Attempt::Answered(R::refused(key_search::no_other_key(false)))
                                }
                                Ok(progress) => continue_search(progress, settings),
                                Err(refusal) => Attempt::Answered(R::refused(refusal)),
                            };
                        }
                        if !progress.is_finished_refused() {
                            if let Some(final_question) = progress.final_question(card) {
                                return continue_search(final_question, settings);
                            }
                        }
                        settle_resolution!(Box::pin(self.finish_refused_search(
                            store,
                            &turn,
                            &original,
                            progress.clone(),
                            echo
                        )));
                        return Attempt::Answered(
                            progress.finish(caller, (!progress.is_final()).then_some(allocation)),
                        );
                    }
                }
                return Attempt::Answered(answer);
            }
        };
        if let Some((pass, progress)) = free_search.zip(search.as_ref()) {
            let settled = if progress.has_open_question() {
                match settle(progress.clone(), false, true).await {
                    Ok(progress) => progress,
                    Err(refusal) => return Attempt::Answered(R::refused(refusal)),
                }
            } else {
                progress.clone()
            };
            if let Some(echo) = echo {
                return Attempt::Answered(R::refused(echo.retry()));
            }
            // A paid limit on the saved key doesn't rule out using that same
            // key without charge. The writer checks it is still free.
            let allocation = settled
                .allocation(None, Some(&proposal.credential_id))
                .for_free(&settled);
            let reply = allocate_current(settings, pass.with_search(Arc::new(allocation)));
            if reply.placed(continuation) {
                approval_retry.grant_check(None).committed();
                self.forget_search(&original);
            }
            return Attempt::Answered(reply);
        }
        if linked && search.is_none() {
            search = self.linked_progress(
                &proposal,
                search_allocation.as_deref(),
                caller,
                connected,
                stated_card_never,
            );
            if search.is_none() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
        }
        // An open card takes precedence over a newly available alternate key.
        let open_ordinary_card = search.is_none()
            && previous.is_none()
            && crate::account_state::published_spending_records(store).is_some_and(|records| {
                records
                    .approvals_for_work(&original, None)
                    .any(|row| !row.resolved)
            });
        // If the card might have named a run, wait for the issuer's description.
        let reconstructing_placement =
            open_ordinary_card && proposal.placement_run(caller).is_some();
        if search.is_none()
            && search_enabled
            && !on_pin
            && previous.is_none()
            && !open_ordinary_card
            && proposal.requires_verdict
            && !proposal.on_credit
            && proposal.run.is_none()
        {
            if let (Ok(endpoint), _) = self.1.verdict_endpoint(caller.spend_check_wait) {
                if connected && endpoint.accepts_strict_placement() {
                    if let Some(progress) = key_search::Progress::first(
                        &proposal,
                        endpoint.module(),
                        card,
                        stated_card_never,
                    ) {
                        let alternatives = Pass::key_search_probe().with_search(Arc::new(
                            progress.allocation(Some(&proposal.credential_id), None),
                        ));
                        let _ = allocate_current(settings, alternatives.clone());
                        if alternatives
                            .take_proposal()
                            .is_some_and(|next| next.requires_verdict)
                        {
                            search = Some(progress);
                        }
                    }
                }
            }
        }
        let after_search_refusal = search
            .as_ref()
            .is_some_and(key_search::Progress::after_refusal);
        let final_search_question = search.as_ref().is_some_and(key_search::Progress::is_final);
        let saved_question = search
            .as_ref()
            .and_then(key_search::Progress::repeated_question);
        let search_run_form = search
            .as_ref()
            .and_then(key_search::Progress::placement_run_form);
        let saved_first_step = saved_question.and_then(|question| question.first_step_nanos);
        let saved_output = saved_question.and_then(|question| question.asked_output());
        let saved_request = match saved_question.map(key_search::saved_request).transpose() {
            Ok(saved) => saved,
            Err(_) => return Attempt::Answered(R::refused(key_search::unavailable(caller))),
        };
        let replay = previous
            .as_ref()
            .filter(|prior| !billing && !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        let strict_card = previous.as_ref().filter(|prior| {
            saved_request.is_none() && !billing && prior.request.strict_placement.is_some()
        });
        let kept_placement =
            replay.filter(|prior| kept_generation.is_some() && prior.request.hold_id.is_none());
        if let Some(mut pass) = free_retry.filter(|_| !proposal.requires_verdict) {
            // A settings change can make the new placement free. Let it commit
            // only after settling the hold from the previous paid proposal.
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if let Some(echo) = echo {
                // A request repeating a spending choice asks for that paid
                // placement, not a new free one.
                return Attempt::Answered(R::refused(echo.retry()));
            }
            if let Phase::Propose { probe, .. } = Arc::make_mut(&mut pass.phase) {
                *probe = false;
            }
            let reply = allocate(pass);
            if reply.placed(continuation) {
                approval_retry.grant_check(None).committed();
                self.forget_kept(kept_scope);
            }
            return Attempt::Answered(reply);
        }
        let inherited = proposal.inherited.take();
        if final_search_question && card.is_some() {
            let progress = search.as_ref().expect("only a search has a final question");
            return Attempt::Answered(progress.finish(caller, None));
        }
        let (agent_id, project_id) = spending_scope(caller);
        if let Some((saved, _)) = &saved_request {
            if saved.credential_id.as_deref() != Some(proposal.credential_id.as_str())
                || saved.agent_id.as_deref() != agent_id
                || saved.project_id.as_deref() != project_id
            {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            // A plain admission names the allocator's decision. A bound
            // admission names its selection instead, leaving the decision new.
            if proposal.select_id.is_none() {
                if let Some(decision_id) = &saved.decision_id {
                    proposal.decision_id.clone_from(decision_id);
                }
            }
        }
        if search_allocation
            .as_ref()
            .is_some_and(|allocation| allocation.excluded.contains(&proposal.credential_id))
        {
            return Attempt::Answered(R::refused(key_search::unavailable(caller)));
        }
        // A billing question checks the key the allocator would offer now.
        // Leave an older card with its issuer, but don't send its question
        // unless its terms still describe this move.
        let previous = previous.as_ref().filter(|prior| {
            !billing
                || prior.matches_billing_move(
                    &proposal,
                    existing_hold.as_ref(),
                    agent_id,
                    project_id,
                    now,
                )
        });
        let choice_form = if let Some((request, omitted)) = &saved_request {
            if !self.matches_search_choice(&original, search.as_ref().unwrap(), echo) {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            echo.map(|_| choice_attempt::Form::sent(request, *omitted))
        } else if let Some(echo) = echo {
            match Box::pin(self.prepare_choice(
                store,
                &turn,
                echo,
                &proposal,
                continuation,
                connected,
                now,
                || {
                    inheritance
                        .as_ref()
                        .is_some_and(|found| found.lock().unwrap().is_err())
                },
                own_card.as_ref(),
                card_owner.as_deref(),
                previous,
            ))
            .await
            {
                Ok(omitted) => Some(omitted),
                Err(choice_attempt::ChoiceBlocked::Refused(refusal)) => {
                    return Attempt::Answered(R::refused(refusal));
                }
                Err(choice_attempt::ChoiceBlocked::TrackerUpdate) => {
                    return self.wait_for_update(
                        Outdated::SpendingTracker,
                        continuation,
                        billing,
                        proposal,
                        allocate,
                    );
                }
            }
        } else {
            None
        };
        let choice_omits = choice_form.map(|form| form.omitted);
        let prior_output = previous
            .filter(|prior| !prior.recovery)
            .and_then(|prior| prior.estimate.output_tokens);

        let live_on_credit = proposal.on_credit;
        let live = (strict_card.is_some() || kept_placement.is_some()).then(|| proposal.clone());
        if let Some(prior) = previous.as_ref().filter(|_| !billing) {
            if !continuation && prior.proposal.fingerprint != proposal.fingerprint {
                settle_unused!(self.release_unused(store, &turn, &original, allowed));
                return Attempt::Answered(R::refused(admission_conflict()));
            }
            // Ask the card's original question, even if a different login has
            // become the best placement since the card was opened.
            let recovery = prior.recovery;
            let prior = prior.proposal.clone();
            proposal.decision_id.clone_from(&prior.decision_id);
            if (!continuation || extension_replay.is_some())
                && !(recovery && kept_generation.is_some())
            {
                proposal = prior;
            } else if !recovery {
                proposal.credential_id = prior.credential_id;
                proposal.account_id = prior.account_id;
                proposal.chosen_tier = prior.chosen_tier;
                proposal.uses_paid_credits = prior.uses_paid_credits;
                proposal.paid_extra = prior.paid_extra;
            }
        }
        let run_key = proposal
            .run
            .as_ref()
            .map(|run| (original.0.clone(), run.admission_id.clone()));
        let mut run_hold = run_key
            .as_ref()
            .and_then(|run| self.0.lock().unwrap().live_run_hold(store, run));
        // The run that the paid login takes over, and this move of it.
        let moving = if continuation {
            selection.map(|selection| (original.clone(), Move::Continuation { selection }))
        } else {
            let moves = proposal.run.as_ref().is_some_and(|run| !run.stays);
            run_key.clone().filter(|_| moves).map(|run| {
                let admission = original.1.as_str();
                (run, Move::Reassignment { admission })
            })
        };
        if let Some(run) = moving.as_ref().map(|(run, _)| run).or(run_key.as_ref()) {
            self.0.lock().unwrap().disputes.run_is_live(run, now);
        }
        let saved_owner = inherited
            .as_ref()
            .map(|saved| saved.hold.owner().to_owned());
        let kept_generation = kept_generation.filter(|_| previous.is_some());
        let replay = previous.filter(|prior| !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        let (endpoint, mut attempt_generation) = self
            .1
            .verdict_endpoint(caller.spend_check_wait || search.is_some());
        if reconstructing_placement
            && !endpoint
                .as_ref()
                .is_ok_and(|owner| self.1.has_complete_description(owner))
        {
            return Attempt::Answered(R::refused(spending_owner_changed(caller.spend_check_wait)));
        }
        if let Some(progress) = &search {
            if !endpoint
                .as_ref()
                .is_ok_and(|owner| progress.endpoint_matches(owner))
                || !connected
                || !proposal.requires_verdict
                || saved_request.as_ref().is_some_and(|(asked, omitted)| {
                    !endpoint
                        .as_ref()
                        .is_ok_and(|owner| owner.accepts_unchanged(asked, *omitted))
                })
            {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
        }
        // A catalog change during allocation must not re-stamp a question from
        // an ended installation as though it had been sent to the new one.
        attempt_generation = kept_generation.or(attempt_generation);
        let held_owner = [existing_hold.as_ref(), run_hold.as_ref()]
            .map(|known| known.map(|known| known.hold.owner().to_owned()));
        let owner_changed = |owner: &str, carried: Option<&str>| {
            let differs = |issuer: &str| issuer != owner;
            let state = self.0.lock().unwrap();
            carried.is_some_and(differs)
                || saved_owner.as_deref().is_some_and(differs)
                || card_owner.as_deref().is_some_and(differs)
                || held_owner.iter().flatten().any(|issuer| differs(issuer))
                || state
                    .approvals
                    .other_issuer(&original, run_key.as_ref(), owner)
                || state.has_other_owner(&original, now, caller.spend_check_wait, differs)
                || crate::account_state::published_run_has_other_hold_issuer(
                    store, &original, owner,
                )
                || run_key.as_ref().is_some_and(|run| {
                    state.has_other_owner(run, now, caller.spend_check_wait, differs)
                        || crate::account_state::published_run_has_other_hold_issuer(
                            store, run, owner,
                        )
                })
        };
        if endpoint.as_ref().is_ok_and(|owner| {
            owner_changed(
                owner.module(),
                allowed.as_ref().map(|prior| prior.hold.hold.owner()),
            )
        }) {
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_owner_changed(&original, caller)
            })));
        }
        let watched_run = moving.as_ref().map(|(run, _)| run).or(run_key.as_ref());
        let binding = Mutex::new(watched_run.map_or_else(bound_hold::Stamp::default, |run| {
            self.0.lock().unwrap().stamp_binding(store, run)
        }));
        let check_send = |issuer: &str| {
            !self.approval_blocks(store, &original, watched_run, Some(issuer))
                && !watched_run
                    .is_some_and(|run| self.hold_owner_changed(store, run, &original, issuer))
        };
        let reproposed_reply = Mutex::new(None);
        let older_card_returned = AtomicBool::new(false);
        let resolves_own_question = |resolution: &approval_resolution::Resolution| {
            echo.is_none()
                || own_card.as_ref().is_some_and(|(issuer, id)| {
                    let card = resolution.card();
                    *issuer == card.issuer && *id == card.card
                })
        };
        let earlier_card_in_reply =
            |owner: Option<&transport::Endpoint>, observation: &transport::Observation| match (
                echo,
                owner,
                observation.explicit_card.as_deref(),
            ) {
                (Some(echo), Some(owner), Some(card)) => self.returned_older_card(
                    store,
                    echo,
                    watched_run,
                    own_card.as_ref(),
                    owner.module(),
                    card,
                    choice_attempt::CardReply::Definitive,
                ),
                _ => false,
            };
        let check_choice =
            |owner: &transport::Endpoint, request: &VerdictRequest, ask: &VerdictAsk| {
                let Some(echo) = echo else {
                    return Ok(());
                };
                let pass = dispatch_probe
                    .as_ref()
                    .expect("choice dispatch probe")
                    .for_dispatch();
                let propose = || {
                    let current = settings.replaced().unwrap_or_else(|| settings.clone());
                    (allocate_current(&current, pass.clone()), current)
                };
                let (reply, current) = if tokio::runtime::Handle::current().runtime_flavor()
                    == tokio::runtime::RuntimeFlavor::MultiThread
                {
                    // Catalog and writer calls can block. Dispatch still
                    // checks the original verdict deadline after the probe.
                    tokio::task::block_in_place(propose)
                } else {
                    propose()
                };
                let Some(live) = pass.take_proposal() else {
                    if pass.did_replay() {
                        *reproposed_reply.lock().unwrap() = Some(reply);
                    }
                    return Err(transport::CHOICE_CHANGED);
                };
                let matched = echo.live_form(&live, Some(owner), crate::now_ms(), prior_output);
                if matched != choice_form
                    || current.replaced().is_some()
                    || (!only_looks_for_hold(request)
                        && matched
                            != Some(choice_attempt::Form::sent(
                                request,
                                matches!(ask, VerdictAsk::Unpriced(_)),
                            )))
                {
                    return Err(transport::CHOICE_CHANGED);
                }
                let hold = binding
                    .lock()
                    .unwrap()
                    .effective
                    .as_ref()
                    .and_then(|bound| bound.row.hold_id.clone());
                if !self.choice_separate(
                    store,
                    echo,
                    &live,
                    watched_run,
                    owner.module(),
                    own_card.as_ref(),
                    hold.as_deref(),
                    (!only_looks_for_hold(request)).then_some(request),
                ) {
                    return Err(transport::CHOICE_CHANGED);
                }
                Ok(())
            };
        let search = search.map(Mutex::new);
        let unit_rates = search
            .as_ref()
            .and_then(|_| proposal.standard_token_rates());
        let sent_terms = std::sync::OnceLock::<key_search::QuoteTerms>::new();
        let save_question: &transport::SaveQuestion<'_> = &|endpoint, ask| {
            let search = search.as_ref().expect("only a search saves its questions");
            let (turn, original) = (&turn, &original);
            let pricing = sent_terms.get().copied().unwrap_or_default();
            Box::pin(async move {
                key_search::save_send(
                    self,
                    search,
                    store,
                    turn,
                    original,
                    &endpoint,
                    &ask,
                    echo.is_some(),
                    pricing,
                )
                .await?;
                self.remember_search(original, &search.lock().unwrap(), echo);
                if let Some(echo) = echo {
                    self.keep_search_token(original, &search.lock().unwrap(), echo.choice.clone());
                }
                Ok(())
            })
        };
        let hooks = transport::VerdictHooks {
            before_send: search.as_ref().map(|_| save_question),
            spending_unsettled,
            reconstructing_placement,
            search_run_is_bound: search_run_form.is_some(),
            check_choice: echo
                .filter(|_| saved_request.is_none())
                .map(|_| &check_choice as &_),
            can_send: &|issuer, request| {
                check_send(issuer)
                    && watched_run.is_none_or(|run| {
                        let state = self.0.lock().unwrap();
                        binding
                            .lock()
                            .unwrap()
                            .agrees_with(&state.stamp_binding(store, run))
                            && request.hold_id.as_ref().is_none_or(|hold| {
                                state
                                    .live_run_hold(store, run)
                                    .is_some_and(|known| known.hold.hold_id == *hold)
                            })
                    })
            },
            stamp_approval: &|issuer, request| {
                Some(
                    self.0
                        .lock()
                        .unwrap()
                        .approvals
                        .stamp(&original.0, issuer, request),
                )
            },
            read_reply: &|issuer, request, reply| {
                if let (
                    Some(echo),
                    Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. },
                ) = (echo, &reply.verdict)
                {
                    if self.returned_older_card(
                        store,
                        echo,
                        watched_run,
                        own_card.as_ref(),
                        issuer,
                        card_id,
                        choice_attempt::CardReply::Pending,
                    ) {
                        older_card_returned.store(true, Ordering::Relaxed);
                        return Err(());
                    }
                }
                self.card_arrived(
                    store,
                    &original,
                    watched_run,
                    issuer,
                    &request.request_id,
                    reply,
                    caller.spend_check_wait,
                )
            },
        };
        if endpoint
            .as_ref()
            .is_ok_and(|owner| !check_send(owner.module()))
        {
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_owner_changed(&original, caller)
            })));
        }
        let watch = watched_run.map(|run| self.0.lock().unwrap().watch_end(run));
        let kept_watch = caller
            .spend_check_wait
            .then(|| {
                watch.clone().or_else(|| {
                    run_key
                        .as_ref()
                        .map(|run| self.0.lock().unwrap().watch_end(run))
                })
            })
            .flatten();
        let mut verdict_window = transport::VerdictWindow::start();
        let deadline = verdict_window.deadline;
        // A known hold is extended, unless the answer that is already here asked
        // under the run's own id.
        let extended = if continuation {
            existing_hold.as_ref()
        } else {
            run_hold.as_ref()
        }
        .filter(|_| moving.is_some())
        .filter(|_| {
            allowed
                .as_ref()
                .is_none_or(|allowed| allowed.asked.hold_id.is_some())
        })
        .map(|run| run.hold.hold_id.clone());
        let replay_terms_changed = extension_replay.is_some_and(|prior| {
            prior.request.agent_id.as_deref() != agent_id
                || prior.request.project_id.as_deref() != project_id
                || extended
                    .as_ref()
                    .is_some_and(|hold| Some(hold) != prior.request.hold_id.as_ref())
        });
        let mut recovering = match &previous {
            Some(prior) => prior.recovery,
            None => moving.is_some() && extended.is_none() && allowed.is_none(),
        };
        // A renewal that changes nothing only gets the run's hold back. It
        // names the price of the current step, not the terms of the first
        // question, so comparing them would stop a healthy run.
        let renews = moving.is_none() && proposal.run.is_some();
        let placement_id = match &moving {
            Some((run, _)) => run.1.as_str(),
            None => proposal.run_id().unwrap_or(&original.1),
        }
        .to_owned();
        // Both sides have to know the strict form: the tracker to compare, and
        // the runner on this very route to stop for good on a mismatch.
        let outdated = endpoint.as_ref().ok().and_then(|owner| {
            if !owner.accepts_strict_placement() {
                Some(Outdated::SpendingTracker)
            } else {
                (!caller.account_final_on_resume && search.is_none()).then_some(Outdated::Runner)
            }
        });
        let strict = endpoint.is_ok() && outdated.is_none();
        if let Ok(owner) = &endpoint {
            let wait = if allowed.is_some() {
                None
            } else if !linked && caller.spend_check_wait && owner.inconsistent_limits() {
                // After a lost reply only the owner can tell whether a repeat
                // would reuse another login's reservation. A limits-aware
                // owner must also know how to compare the original terms.
                Some(Outdated::SpendingTracker)
            } else if recovering && !owner.accepts_run_estimate() {
                Some(Outdated::SpendingTracker)
            } else if echo.is_none()
                && kept_generation.is_some()
                && previous
                    .as_ref()
                    .is_some_and(|prior| !owner.accepts_unchanged(&prior.request, prior.unpriced))
            {
                Some(Outdated::SpendingTracker)
            } else {
                match previous
                    .as_ref()
                    .map(|prior| (&prior.request, prior.unpriced))
                {
                    Some((asked, _)) if asked.hold_id.is_some() || only_looks_for_hold(asked) => {
                        None
                    }
                    Some((asked, unpriced)) if asked.strict_placement.is_some() => outdated
                        .or_else(|| {
                            (echo.is_none() && !owner.accepts_unchanged(asked, unpriced))
                                .then_some(Outdated::SpendingTracker)
                        }),
                    Some(_) => outdated.filter(|_| moving.is_some()),
                    // The checks of a move follow once its hold is looked for.
                    None => outdated.filter(|_| {
                        moving.is_none()
                            && !renews
                            && self
                                .0
                                .lock()
                                .unwrap()
                                .disputes
                                .contains(&original, owner.module())
                    }),
                }
            };
            if let Some(outdated) = wait {
                return self.wait_for_update(outdated, continuation, billing, proposal, allocate);
            }
        }
        let compare_card = strict_card.zip(live.as_ref()).filter(|_| strict);
        let card_quote = compare_card.and_then(|(card, live)| {
            card.request
                .est_covers
                .as_ref()
                .and_then(|_| live.whole_run_quote(now))
        });
        let quote_run = replay.is_none()
            && extended.is_none()
            && !search_run_form.as_ref().is_some_and(Option::is_some)
            && allowed.as_ref().map_or_else(
                || {
                    !continuation
                        && proposal.run.is_none()
                        && endpoint
                            .as_ref()
                            .is_ok_and(|owner| owner.accepts_run_estimate())
                },
                // Recheck the same scope when settings changed during the call.
                |prior| prior.asked.est_covers.is_some(),
            );
        let run_quote = quote_run
            .then(|| {
                compare_card
                    .map_or(&proposal, |(_, live)| live)
                    .whole_run_quote(now)
            })
            .flatten();
        let prices_step = (compare_card.is_some() && card_quote.is_none())
            || (replay.is_none() && run_quote.is_none());
        let profiles = task_profile_refresh::cache().published_snapshot();
        // After a restart a pending card may exist only at the Tracker. Quoting
        // before login prices or the usage history load can turn an unchanged
        // retry into a permanent refusal. A loaded catalog with no price is
        // different: keep the ordinary unpriced spending check.
        if saved_request.is_none()
            && echo.is_none()
            && strict
            && !renews
            && extended.is_none()
            && (replay.is_none() || strict_card.is_some())
        {
            let missing = if !live.as_ref().unwrap_or(&proposal).login_prices_loaded {
                Some("login prices")
            } else if prices_step && profiles.is_none() {
                Some("the usage history for step prices")
            } else {
                None
            };
            if let Some(missing) = missing {
                settle_unused!(self.release_unused(store, &turn, &original, allowed));
                return Attempt::Answered(R::refused(choice_attempt::prices_pending(missing)));
            }
        }
        let covered_quote =
            if let (true, Some(card), Some(live)) = (strict, strict_card, live.as_ref()) {
                match live.covered_quote(
                    card,
                    agent_id,
                    project_id,
                    now,
                    choice_omits,
                    card_quote,
                    profiles.as_deref(),
                    caller,
                ) {
                    Ok(Some(quote)) => {
                        // The hold stays under the id of the run that was asked about.
                        proposal = Proposal {
                            decision_id: proposal.decision_id,
                            run: proposal.run,
                            ..live.clone()
                        };
                        Some(quote)
                    }
                    Ok(None) => {
                        return self.refuse_placement(
                            &original,
                            &card.request,
                            card_owner.as_deref().or_else(|| {
                                endpoint.as_ref().ok().map(transport::Endpoint::module)
                            }),
                            moving.is_some(),
                            proposal.decision_id,
                            continuation,
                            allocate,
                        );
                    }
                    Err(tier) => return Attempt::Answered(R::refused(missing_quote(tier))),
                }
            } else {
                None
            };
        let prior_question = (saved_request.clone(), replay);
        let asked_output = if saved_request.is_some() {
            saved_output
        } else {
            replay
                .map(|prior| prior.estimate)
                .or_else(|| allowed.as_ref().map(|prior| prior.estimate))
                .and_then(|estimate| estimate.output_tokens)
        };
        let (mut request, mut unpriced, mut estimate, new_quote) = match prior_question {
            (Some((request, unpriced)), _) => {
                let estimate = Estimate {
                    rule: estimate::UNPRICED_MINIMUM_RULE,
                    nanos: (!unpriced).then_some(request.est_cost_nanos),
                    output_tokens: saved_output,
                };
                (request, unpriced, estimate, None)
            }
            (None, Some(prior)) => (prior.request.clone(), prior.unpriced, prior.estimate, None),
            (None, None) => {
                // Budget matches priced spend to the original run id. Under
                // budget/v1's repeat rule, a no-hold allow is checked again, but
                // an allow that placed a hold (even if we timed out) replays it.
                // So a renewal that keeps its sign-in repeats the run's own
                // question and adds nothing. A move whose run has no hold asks
                // under the run's id too, where the run's spend is matched.
                let request_id = placement_id;
                // A known hold gets a framed move id instead of this run id.
                if extended.is_none()
                    && (request_id.is_empty()
                        || request_id.len() > 128
                        || !request_id.bytes().all(|byte| (0x21..=0x7e).contains(&byte)))
                {
                    settle_unused!(self.release_unused(store, &turn, &original, allowed));
                    return Attempt::Answered(R::refused(Refusal::invalid_request(
                        "admission_id",
                        "a spending admission id must be 1–128 printable ASCII bytes",
                    )));
                }
                let (quote, whole_run) = match run_quote {
                    Some(quote) => (quote, true),
                    None => {
                        match self.step_quote(&proposal, now, profiles.as_deref(), asked_output) {
                            Ok(quote) => (quote, false),
                            Err(tier) => {
                                let refusal = missing_quote(tier);
                                settle_unused!(
                                    self.release_unused(store, &turn, &original, allowed)
                                );
                                return Attempt::Answered(R::refused(refusal));
                            }
                        }
                    }
                };
                let estimate = quote.estimate;
                let nanos = estimate.nanos.unwrap_or(estimate::UNPRICED_MINIMUM_NANOS);
                let mut request = VerdictRequest::new(request_id, Kind::Model, nanos);
                if whole_run {
                    request = request.with_est_covers(EstCovers::Run);
                }
                request.decision_id = Some(
                    if surface == Surface::RoutingV1 {
                        proposal.select_id.as_ref().unwrap_or(&proposal.decision_id)
                    } else {
                        &proposal.decision_id
                    }
                    .clone(),
                );
                request.credential_id = Some(proposal.credential_id.clone());
                request.agent_id = agent_id.map(str::to_owned);
                request.project_id = project_id.map(str::to_owned);
                request.hold_id = extended;
                if !whole_run && request.hold_id.is_none() {
                    request.run = search_run_form
                        .clone()
                        .or_else(|| allowed.as_ref().map(|prior| prior.asked.run.clone()))
                        .unwrap_or_else(|| {
                            if choice_form
                                .map(|form| form.placement_run)
                                .unwrap_or_else(|| {
                                    endpoint
                                        .as_ref()
                                        .is_ok_and(|owner| owner.accepts_placement_run())
                                })
                            {
                                proposal.placement_run(caller)
                            } else {
                                None
                            }
                        });
                }
                request.card = if search.is_some() && !final_search_question {
                    Some(CardPolicy::Never)
                } else if final_search_question {
                    None
                } else {
                    card
                };
                (request, estimate.nanos.is_none(), estimate, Some(quote))
            }
        };
        // An unanswered question can still open a card, so use the current
        // continuation's choice without changing the saved terms or request id.
        // An open card keeps the original question.
        if continuation && kept_generation.is_some() && replay.is_some() {
            request.card = card;
        }
        if let Some(omitted) = choice_omits {
            unpriced = omitted;
        }
        // A replay can come back on a route with a different declaration set.
        // Capture the paid terms even if this caller cannot receive a choice.
        let mut paid = replay
            .filter(|prior| prior.request.strict_placement.is_none())
            .and_then(|prior| prior.paid.clone())
            .or_else(|| {
                let quote = new_quote.or(covered_quote).or_else(|| {
                    request
                        .est_covers
                        .as_ref()
                        .and_then(|_| proposal.whole_run_quote(now))
                        .or_else(|| {
                            proposal
                                .step_quote_with_output(
                                    now,
                                    profiles.as_deref(),
                                    asked_output,
                                    || {},
                                )
                                .ok()
                        })
                })?;
                Some(
                    first_wait::PaidTerms::new(
                        &proposal,
                        quote,
                        now,
                        choice_digest::Scope {
                            agent: request.agent_id.as_deref(),
                            project: request.project_id.as_deref(),
                        },
                        endpoint
                            .as_ref()
                            .is_ok_and(transport::Endpoint::omits_estimate_for_all_placements),
                    )
                    .with_placement_run(request.run.is_some()),
                )
            });
        if let (Some(terms), Some(omitted)) = (&mut paid, choice_omits) {
            terms.keep_lookup_form(omitted);
        }
        let wait_refusal =
            |terms: Option<&first_wait::PaidTerms>, retry_after_ms, lookup, unpriced| {
                if let Some(echo) = echo {
                    return super::spending_choice::unsettled(retry_after_ms, echo.choice.clone());
                }
                terms
                    .filter(|_| spending_unsettled)
                    .and_then(|terms| {
                        terms.refusal(
                            &original,
                            params,
                            selection,
                            lookup,
                            unpriced,
                            retry_after_ms,
                        )
                    })
                    .unwrap_or_else(|| self.approval_owner_changed(&original, caller))
            };

        // An answer under the run's own id can be about an older key, so look
        // for the hold first and let a question of its own check the new key.
        let mut recovered = None;
        let mut lookup_allowed = false;
        let mut pending = None;
        if let Some((run, _)) = moving.as_ref().filter(|_| recovering) {
            let expected = binding.lock().unwrap().clone();
            let repeated_lookup = previous.as_ref().filter(|prior| {
                expected.effective.is_none() || only_looks_for_hold(&prior.request)
            });
            let (question, mut unpriced_question) = match repeated_lookup {
                Some(prior) => (prior.request.clone(), prior.unpriced),
                None => (recovery_question(&run.1, &request), false),
            };
            let lookup_paid = repeated_lookup.and_then(|prior| prior.paid.as_ref());
            let _extension = if let (Ok(endpoint), Some(hold)) = (&endpoint, &question.hold_id) {
                let Some(pin) = self.pin_extension(store, endpoint.module(), hold) else {
                    return Attempt::Answered(R::refused(unavailable(&|| {
                        self.release_refusal(&original, caller, None)
                    })));
                };
                Some(pin)
            } else {
                None
            };
            let (owner, reply, mut observation) = Box::pin(self.1.guarded_verdict(
                endpoint.clone(),
                &question,
                &mut unpriced_question,
                deadline,
                echo.is_some() || kept_generation.is_some() || question.strict_placement.is_some(),
                attempt_generation,
                hooks,
            ))
            .await;
            if observation.unavailable.as_deref() == Some(transport::CHOICE_CHANGED)
                || older_card_returned.load(Ordering::Relaxed)
                || earlier_card_in_reply(owner.as_ref(), &observation)
            {
                return reproposed_reply
                    .lock()
                    .unwrap()
                    .take()
                    .map(Attempt::Answered)
                    .or_else(retry_choice)
                    .expect("only a choice can veto the send");
            }
            if let Some(Verdict::Wait { retry_after_ms, .. }) =
                reply.as_ref().map(|reply| &reply.verdict)
            {
                observation.wait_for_final_save(deadline).await;
                self.sync_kept_generation();
                self.forget_kept(kept_scope);
                return Attempt::Answered(R::refused(wait_refusal(
                    lookup_paid.or(paid.as_ref()),
                    *retry_after_ms,
                    only_looks_for_hold(&question),
                    unpriced_question,
                )));
            }
            pending = observation.approval.take();
            let lookup_allow = matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            );
            let accepted_generation = observation.learning.accepted_generation;
            let current_lookup = owner
                .as_ref()
                .is_some_and(|endpoint| self.1.is_current(endpoint))
                && !self.superseded_allow(caller, accepted_generation);
            if let (
                Some(endpoint),
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms,
                }),
            ) = (&owner, reply.as_ref().map(|reply| &reply.verdict))
            {
                let hold = BudgetHold::new(id, hold_expires_at_ms.unwrap_or_default())
                    .with_owner(endpoint.module());
                let terms = ApprovedTerms::new(&proposal, &request, unpriced);
                if let Some(refusal) = self
                    .refuse_released_allow(
                        store, &turn, &original, caller, endpoint, &question, &hold, &terms, false,
                    )
                    .await
                {
                    return Attempt::Answered(R::refused(
                        echo.map_or(refusal, |echo| echo.unavailable(self)),
                    ));
                }
            }
            let resolution = lookup_allow
                .then(|| self.verdict_resolution(&owner, &reply, &mut observation))
                .flatten()
                .filter(resolves_own_question);
            let found = match reply.as_ref().map(|reply| &reply.verdict) {
                Some(Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                }) if current_lookup => {
                    let Some(endpoint) = owner.as_ref() else {
                        unreachable!("checked lookup issuer")
                    };
                    let hold = match (hold_id, hold_expires_at_ms) {
                        (Some(id), Some(expires)) => {
                            Some(BudgetHold::new(id, *expires).with_owner(endpoint.module()))
                        }
                        (None, None) => None,
                        _ => {
                            return self.refuse_run_hold(
                                &original,
                                caller,
                                moves::HoldRejected::OtherOwner,
                            )
                        }
                    };
                    Ok((hold, owner))
                }
                Some(Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                }) => {
                    // A superseded first discovery still binds its run, but
                    // cannot change a binding or authorize any later question.
                    if let (None, Some(endpoint), Some(id), Some(expires)) =
                        (&expected.effective, &owner, hold_id, hold_expires_at_ms)
                    {
                        settle_unused!(self.discard_superseded_hold(
                            store,
                            endpoint,
                            ReturnHold::new(
                                BudgetHold::new(id, *expires).with_owner(endpoint.module()),
                                Exposure::MayHaveBeenSent
                            ),
                            &original,
                            &question,
                            Some(run),
                            watch.as_ref(),
                            &turn,
                            ApprovedTerms::new(&proposal, &request, unpriced),
                        ));
                    }
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
                _ => Err((owner, reply, observation)),
            };
            match found {
                Ok((hold, owner)) => {
                    if owner
                        .as_ref()
                        .is_some_and(|owner| !check_send(owner.module()))
                    {
                        if let Some(resolution) = resolution {
                            settle_resolution!(self.save_resolution(store, &turn, resolution));
                        }
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.approval_owner_changed(&original, caller)
                        })));
                    }
                    let Some(endpoint) = owner.as_ref() else {
                        unreachable!("checked lookup issuer")
                    };
                    let saved = if let (None, Some(first)) = (&expected.effective, &hold) {
                        if !expected.agrees_with(&self.0.lock().unwrap().stamp_binding(store, run))
                        {
                            return hold_rejected(moves::HoldRejected::OtherOwner);
                        }
                        let saved = save_recovered!(self.save_run_hold(
                            store,
                            &turn,
                            run,
                            &original,
                            first,
                            watch.as_ref()
                        ));
                        if let Err(rejected) = self.keep_for_run(
                            store,
                            run,
                            first,
                            Some(endpoint.clone()),
                            watch.as_ref(),
                        ) {
                            return hold_rejected(rejected);
                        }
                        saved
                    } else {
                        save_recovered!(self.change_lookup_binding(
                            store,
                            &turn,
                            run,
                            &expected,
                            endpoint,
                            hold.as_ref(),
                            watch.as_ref()
                        ))
                    };
                    if saved {
                        verdict_window.saved_record();
                    }
                    let kept = {
                        let state = self.0.lock().unwrap();
                        let current = state.stamp_binding(store, run);
                        let settled = hold.as_ref().map_or_else(
                            || {
                                current
                                    .effective
                                    .as_ref()
                                    .is_none_or(|bound| bound.row.hold_id.is_none())
                            },
                            |hold| {
                                current
                                    .effective
                                    .as_ref()
                                    .is_some_and(|bound| bound.matches(hold))
                            },
                        );
                        (settled && self.1.is_current(endpoint)).then(|| {
                            *binding.lock().unwrap() = current;
                            state.live_run_hold(store, run)
                        })
                    };
                    let Some(kept) = kept else {
                        return hold_rejected(moves::HoldRejected::OtherOwner);
                    };
                    lookup_allowed = true;
                    if attempt_generation.is_some() {
                        // A readable reply from one of several owners can itself select
                        // the tracked owner. The next send still checks this generation.
                        attempt_generation = accepted_generation.or(attempt_generation);
                    }
                    recovering = false;
                    let found_hold = hold.as_ref().map(|hold| hold.hold_id.clone());
                    request.hold_id = found_hold.clone();
                    if continuation {
                        existing_hold = kept;
                    } else {
                        run_hold = kept;
                    }
                    if let Some(resolution) = resolution {
                        settle_resolution!(
                            verdict_window.save(self.save_resolution(store, &turn, resolution))
                        );
                    }
                    if let Some(echo) = echo {
                        if !self.choice_separate(
                            store,
                            echo,
                            &proposal,
                            Some(run),
                            endpoint.module(),
                            own_card.as_ref(),
                            found_hold.as_deref(),
                            None,
                        ) {
                            return Attempt::Answered(R::refused(echo.retry()));
                        }
                    }
                    // The run's ID may already name a placement on the old key.
                    // Only ask if the owner can compare the placement terms.
                    if let Some(outdated) = outdated.filter(|_| found_hold.is_none()) {
                        return self.wait_for_update(
                            outdated,
                            continuation,
                            billing,
                            proposal,
                            allocate,
                        );
                    }
                    self.note_allowed(
                        &original.0,
                        &question,
                        owner.as_ref().map(transport::Endpoint::module),
                        found_hold.as_deref(),
                    );
                    self.forget_recovery(&original, &question.request_id);
                    self.sync_kept_generation();
                    if caller.spend_check_wait {
                        self.forget_kept(kept_scope);
                    }
                    if self
                        .1
                        .endpoint()
                        .is_ok_and(|owner| owner_changed(owner.module(), None))
                    {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            spending_owner_changed(caller.spend_check_wait)
                        })));
                    }
                }
                Err(unanswered) => {
                    if let Some(prior) = lookup_paid {
                        paid = Some(prior.clone());
                    }
                    request = question;
                    unpriced = unpriced_question;
                    recovered = Some(unanswered);
                }
            }
        }

        let places = replay.is_none() && recovered.is_none() && request.hold_id.is_none();
        if places
            && saved_request.is_none()
            && !renews
            // Compare an answer that is already here with the question it got.
            && allowed.as_ref().map_or(strict, |allowed| {
                allowed.asked.strict_placement.is_some()
            })
        {
            request = request.with_strict_placement();
        }
        if let Some((run, step)) = moving
            .as_ref()
            .filter(|_| replay.is_none() && request.hold_id.is_some())
        {
            request.request_id = extension_id(
                run,
                *step,
                &request,
                estimate.nanos,
                proposal.chosen_tier.as_deref(),
                proposal.uses_paid_credits,
            );
        }
        let quoted_estimate = estimate;
        let mut first_step_nanos = if saved_request.is_some() {
            saved_first_step
        } else {
            proposal.asked_first_step(&request, quoted_estimate)
        };
        let _ = sent_terms.set(key_search::QuoteTerms {
            unit_rates,
            first_step_nanos,
            output_tokens: quoted_estimate.output_tokens,
        });
        let asked_unpriced = unpriced;
        let carried_generation = allowed.as_ref().and_then(|allowed| allowed.generation);
        let carried_binding = allowed.as_ref().map(|allowed| allowed.binding.clone());
        let mut run_hold_pin = allowed
            .as_ref()
            .and_then(|allowed| allowed.run_hold_pin.clone());
        let carried_allow = allowed.is_some();
        let carried_ask = allowed.as_ref().map(|allowed| allowed.asked.clone());
        let carried_run = allowed
            .as_ref()
            .and_then(|allowed| allowed.proposal.run_id())
            .map(|id| (original.0.clone(), id.to_owned()));
        let carried_watch = allowed.as_ref().and_then(|allowed| allowed.watch.clone());
        let mut recovery_flight = allowed
            .as_ref()
            .and_then(|allowed| allowed.recovery_flight.clone());

        let carried_unused = allowed.as_ref().is_some_and(|allowed| allowed.releasable);
        let exposure = allowed.as_ref().map_or_else(
            || {
                Exposure::placement(
                    &request,
                    &original,
                    !continuation && !renews && watched_run.is_none() && echo.is_none(),
                    (saved_request.is_none()
                        && replay.is_none()
                        && !open_ordinary_card
                        && !reconstructing_placement)
                        || (saved_request.is_some()
                            && search
                                .as_ref()
                                .is_some_and(|search| search.lock().unwrap().revision.is_some())),
                )
            },
            |allowed| allowed.hold.exposure,
        );
        let mut carried_resolution = None;
        let checks_with_tracker = endpoint.is_ok();
        let (endpoint, mut reply, mut observation) = match (allowed, recovered) {
            (Some(allowed), _) => {
                let terms = ApprovedTerms::new(&allowed.proposal, &allowed.asked, allowed.unpriced);
                if let Some(refusal) = self
                    .refuse_released_allow(
                        store,
                        &turn,
                        &original,
                        caller,
                        &allowed.endpoint,
                        &allowed.asked,
                        &allowed.hold.hold,
                        &terms,
                        allowed.releasable,
                    )
                    .await
                {
                    return Attempt::Answered(R::refused(refusal));
                }
                let change = (!self.superseded_allow(caller, allowed.generation))
                    .then(|| allowed.mismatch(&proposal, &request, unpriced))
                    .flatten();
                if let Some(change) = change {
                    settle_unused!(self.release_unused(store, &turn, &original, Some(allowed)));
                    return Attempt::Answered(R::refused(change.into()));
                }
                let allowed = *allowed;
                carried_resolution = allowed.resolution;
                unpriced = allowed.unpriced;
                estimate = allowed.estimate;
                first_step_nanos = allowed.hold.hold.first_step_nanos;
                let hold = Verdict::Allow {
                    hold_id: Some(allowed.hold.hold.hold_id),
                    hold_expires_at_ms: Some(allowed.hold.hold.expires_at_ms),
                };
                (
                    Some(allowed.endpoint),
                    Some(VerdictReply::new(hold)),
                    transport::Observation::default(),
                )
            }
            (None, Some(answer)) => answer,
            (None, None) => {
                #[cfg(test)]
                self.1.before_final_send();
                let _extension = if let (Ok(endpoint), Some(hold)) = (&endpoint, &request.hold_id) {
                    let Some(pin) = self.pin_extension(store, endpoint.module(), hold) else {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.release_refusal(&original, caller, None)
                        })));
                    };
                    Some(pin)
                } else {
                    None
                };
                Box::pin(self.1.guarded_verdict(
                    endpoint,
                    &request,
                    &mut unpriced,
                    deadline,
                    saved_request.is_some()
                        || echo.is_some()
                        || kept_placement.is_some()
                        || extension_replay.is_some()
                        || replay.is_some_and(|prior| {
                            prior.request.strict_placement.is_some() || prior.request.run.is_some()
                        }),
                    attempt_generation,
                    hooks,
                ))
                .await
            }
        };
        if observation.unavailable.as_deref() == Some(transport::CHOICE_CHANGED)
            || older_card_returned.load(Ordering::Relaxed)
            || earlier_card_in_reply(endpoint.as_ref(), &observation)
        {
            return reproposed_reply
                .lock()
                .unwrap()
                .take()
                .map(Attempt::Answered)
                .or_else(retry_choice)
                .expect("only a choice can veto the send");
        }
        if let Some(Verdict::Wait { retry_after_ms, .. }) =
            reply.as_ref().map(|reply| &reply.verdict)
        {
            observation.wait_for_final_save(deadline).await;
            self.sync_kept_generation();
            self.forget_kept(kept_scope);
            let refusal = wait_refusal(paid.as_ref(), *retry_after_ms, false, unpriced);
            if let Some(search) = &search {
                if after_search_refusal {
                    self.keep_search_choice(&original, &search.lock().unwrap(), &refusal);
                } else {
                    self.forget_search(&original);
                }
            }
            return Attempt::Answered(R::refused(refusal));
        }
        let damage_causes = observation.damage_causes.take();
        let with_damage =
            |refusal| tracker_damage::with_causes(refusal, caller, damage_causes.as_ref());
        if after_search_refusal && reply.is_none() {
            return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                caller,
                damage_causes.as_ref(),
            )));
        }
        if observation.unavailable.as_deref() == Some(transport::PLACEMENT_DESCRIPTION_CHANGED) {
            return Attempt::Answered(R::refused(spending_owner_changed(caller.spend_check_wait)));
        }
        if observation.requires_tracker_update() {
            return self.wait_for_update(
                Outdated::SpendingTracker,
                continuation,
                billing,
                proposal,
                allocate,
            );
        }
        // A reply about a resolved card is not permission to proceed without a verdict.
        if observation.resolved_approval {
            return Attempt::Answered(R::refused(unavailable(&|| {
                with_damage(self.release_refusal(&original, caller, None))
            })));
        }
        if pending.is_none() {
            pending = observation.approval.take();
        }
        if let (Some(save), Some(owner), Some(Verdict::Pending { card_id, limit })) = (
            &pending,
            &endpoint,
            reply.as_ref().map(|reply| &reply.verdict),
        ) {
            save.verify_terms(Standing {
                terms: QuestionTerms {
                    proposal: proposal.clone(),
                    request: request.clone(),
                    unpriced,
                    estimate: quoted_estimate,
                    paid: paid.clone(),
                    recovery: recovering,
                },
                owner: owner.module().to_owned(),
                card_id: Some(card_id.clone()),
                selection: selection.map(str::to_owned),
                limit_resets_at_ms: limit.resets_at_ms,
            });
        }
        let mut resolution = carried_resolution
            .or_else(|| self.verdict_resolution(&endpoint, &reply, &mut observation))
            .filter(resolves_own_question);
        let unexpected_card = matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Ask { .. })
        );
        let readable =
            observation.learning.accepted_generation.is_some() || observation.learning.superseded;
        let failed_after_save = reply.is_none() && verdict_window.failed_after_save(&observation);
        if readable {
            self.sync_kept_generation();
        }
        let accepted_generation = if carried_allow {
            carried_generation
        } else {
            observation.learning.accepted_generation
        };
        let stale_allow = matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Allow { .. })
        ) && (self.superseded_allow(caller, accepted_generation)
            || ((echo.is_some() || search.is_some())
                && endpoint
                    .as_ref()
                    .is_some_and(|endpoint| !self.1.is_current(endpoint))));
        let mut paid_binding = watched_run.map(|run| {
            let asked = carried_ask.as_ref().unwrap_or(&request);
            bound_hold::Paid {
                stamp: carried_binding.unwrap_or_else(|| binding.lock().unwrap().clone()),
                hold: None,
                exact: asked.hold_id.is_none() && asked.request_id == run.1,
                renewal: renewal && renews && carried_run.as_ref().is_none_or(|old| old == run),
            }
        });
        // A superseded allow can't become a grant by falling through to the
        // usual outage policy, including when it was the earlier lookup.
        let superseded = stale_allow
            || (lookup_allowed && self.superseded_allow(caller, attempt_generation))
            || (kept_generation.is_some() && observation.superseded_before_send);
        let approved_terms = ApprovedTerms::new(
            &proposal,
            carried_ask.as_ref().unwrap_or(&request),
            unpriced,
        );
        if let (
            Some(endpoint),
            Some(Verdict::Allow {
                hold_id: Some(id),
                hold_expires_at_ms,
            }),
        ) = (&endpoint, reply.as_ref().map(|reply| &reply.verdict))
        {
            let hold = BudgetHold::new(id, hold_expires_at_ms.unwrap_or_default())
                .with_owner(endpoint.module());
            if let Some(refusal) = self
                .refuse_released_allow(
                    store,
                    &turn,
                    &original,
                    caller,
                    endpoint,
                    carried_ask.as_ref().unwrap_or(&request),
                    &hold,
                    &approved_terms,
                    if carried_allow {
                        carried_unused
                    } else {
                        watched_run.is_none()
                    },
                )
                .await
            {
                return Attempt::Answered(R::refused(
                    echo.map_or(refusal, |echo| echo.unavailable(self)),
                ));
            }
            let asked = carried_ask.as_ref().unwrap_or(&request);
            if watched_run.is_some() && hold_expires_at_ms.is_none() {
                return hold_rejected(moves::HoldRejected::OtherOwner);
            }
            if let Some(paid) = &mut paid_binding {
                if hold_expires_at_ms.is_some() {
                    paid.hold = Some(hold.clone());
                }
            }
            if let (false, Some(run), Some(paid)) = (stale_allow, watched_run, &paid_binding) {
                let current = self.0.lock().unwrap().stamp_binding(store, run);
                if !paid.stamp.agrees_with(&current)
                    || paid.update(run, current.effective.as_ref()).is_err()
                    || (carried_allow && carried_run.as_ref().is_some_and(|old| old != run))
                {
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
                if run_hold_pin.is_none() {
                    // This is the run's hold even if its grant is refused.
                    // Keep a release queued after acceptance from excluding it
                    // before the writer can record the grant or binding.
                    let Some(pin) = self.pin_extension(store, hold.owner(), &hold.hold_id) else {
                        return hold_rejected(moves::HoldRejected::Excluded);
                    };
                    run_hold_pin = Some(Arc::new(pin));
                }
            }
            if let Some(run) = watched_run.filter(|run| {
                !stale_allow
                    && recovery_flight.is_none()
                    && asked.hold_id.is_none()
                    && asked.request_id == run.1
                    && hold_expires_at_ms.is_some()
                    && paid_binding.as_ref().is_some_and(|paid| {
                        paid.stamp
                            .effective
                            .as_ref()
                            .is_none_or(|bound| bound.row.hold_id.is_none())
                    })
            }) {
                match self.accept_paid_recovery(
                    store,
                    run,
                    &original,
                    &hold,
                    endpoint,
                    watch.as_ref(),
                    paid_binding.as_ref().map(|paid| &paid.stamp),
                ) {
                    Ok(flight) => recovery_flight = Some(flight),
                    Err(rejected) => {
                        if matches!(rejected, moves::HoldRejected::RunEnded) {
                            if let Some(resolution) = resolution.take() {
                                settle_resolution!(self.save_resolution(store, &turn, resolution));
                            }
                        }
                        return hold_rejected(rejected);
                    }
                }
            }
        }
        if !stale_allow
            && matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            )
        {
            if let (Some(run), Some(paid)) = (watched_run, &paid_binding) {
                if !paid
                    .stamp
                    .agrees_with(&self.0.lock().unwrap().stamp_binding(store, run))
                {
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
            }
        }
        observation.wait_for_final_save(deadline).await;
        if stale_allow {
            resolution = None;
            if let (
                Some(endpoint),
                Some(VerdictReply {
                    verdict:
                        Verdict::Allow {
                            hold_id: Some(id),
                            hold_expires_at_ms: Some(expires),
                        },
                    ..
                }),
            ) = (&endpoint, reply.take())
            {
                if !paid_binding
                    .as_ref()
                    .is_some_and(|paid| paid.stamp.effective.is_some())
                {
                    settle_unused!(self.discard_superseded_hold(
                        store,
                        endpoint,
                        ReturnHold::new(
                            BudgetHold::new(id, expires).with_owner(endpoint.module()),
                            exposure
                        ),
                        &original,
                        carried_ask.as_ref().unwrap_or(&request),
                        if carried_allow {
                            if continuation {
                                Some(&original)
                            } else {
                                carried_run.as_ref()
                            }
                        } else {
                            moving.as_ref().map(|(run, _)| run).or(run_key.as_ref())
                        },
                        carried_watch.as_ref().or(watch.as_ref()),
                        &turn,
                        approved_terms.clone(),
                    ));
                }
            }
        }
        let mut failed_refusal_save = false;
        if matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Refuse { .. })
        ) {
            if let Some(resolution) = resolution.take() {
                // A failed resolution must not turn a readable refusal into permission.
                failed_refusal_save = self
                    .save_resolution(store, &turn, resolution)
                    .await
                    .is_err();
            }
        }
        let answered_owner = endpoint.as_ref().map(transport::Endpoint::module);
        let current = self.1.endpoint().ok();
        let approval_conflict = answered_owner.is_some_and(|issuer| {
            if matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            ) {
                return !check_send(issuer);
            }
            self.0
                .lock()
                .unwrap()
                .approvals
                .other_issuer(&original, watched_run, issuer)
        });
        let mut change = approval_conflict
            || current.as_ref().is_some_and(|owner| {
                let allowed_owner = reply.as_ref().and_then(|reply| match &reply.verdict {
                    Verdict::Allow {
                        hold_id: Some(_),
                        hold_expires_at_ms: Some(_),
                    }
                    | Verdict::Pending { .. }
                    | Verdict::Ask { .. } => answered_owner,
                    _ => None,
                });
                owner_changed(owner.module(), allowed_owner)
            });
        if failed_refusal_save {
            change = false;
        }
        // A pending continuation stores its answer and issuer together. Other
        // cards must settle here before spending logic can rely on their reply.
        if let Some(save) = pending
            .as_ref()
            .filter(|_| !continuation || change || unexpected_card)
        {
            match verdict_window
                .save(async {
                    if let Some(search) = search
                        .as_ref()
                        .filter(|_| final_search_question && !unexpected_card)
                    {
                        self.save_search_card(store, &turn, &original, search, save)
                            .await
                    } else {
                        self.save_card(store, &turn, save).await
                    }
                })
                .await
            {
                Err(error) => {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.release_refusal(&original, caller, Some(error)),
                        |echo| echo.unavailable(self),
                    )))
                }
                Ok(false) => {
                    // The card resolved while its pending reply waited for the writer.
                    return Attempt::Answered(R::refused(
                        self.release_refusal(&original, caller, None),
                    ));
                }
                Ok(true) => change |= save.owner_refusal().is_some(),
            }
        }
        if unexpected_card {
            if let (Some(owner), Some(reply)) = (answered_owner, reply.take()) {
                self.withdraw_approval(
                    store,
                    &turn,
                    &original.0,
                    owner,
                    &request.request_id,
                    reply.card_expires_at_ms,
                )
                .await;
            }
        }
        if change
            && !failed_after_save
            && !matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Pending { .. } | Verdict::Ask { .. })
            )
        {
            if let Some(resolution) = resolution.take() {
                settle_resolution!(self.save_resolution(store, &turn, resolution));
            }
            if let (
                false,
                Some(endpoint),
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms: Some(expires),
                }),
            ) = (
                stale_allow,
                &endpoint,
                reply.as_ref().map(|reply| &reply.verdict),
            ) {
                settle_unused!(self.discard_superseded_hold(
                    store,
                    endpoint,
                    ReturnHold::new(
                        BudgetHold::new(id, *expires).with_owner(endpoint.module()),
                        exposure
                    ),
                    &original,
                    carried_ask.as_ref().unwrap_or(&request),
                    moving.as_ref().map(|(run, _)| run).or(run_key.as_ref()),
                    carried_watch.as_ref().or(watch.as_ref()),
                    &turn,
                    approved_terms.clone(),
                ));
            }
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                    caller,
                    damage_causes.as_ref(),
                )));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                with_damage(self.approval_owner_changed(&original, caller))
            })));
        }
        if caller.spend_check_wait && (readable || reply.is_some()) {
            self.forget_kept(kept_scope);
        }
        if billing && echo.is_none() && checks_with_tracker && reply.is_none() {
            if request.strict_placement.is_some()
                && observation.unavailable.as_deref() == Some(transport::CANNOT_READ_STRICT)
            {
                return self.wait_for_update(
                    Outdated::SpendingTracker,
                    continuation,
                    billing,
                    proposal,
                    allocate,
                );
            }
            // The live replacement needs its own verdict. Silence must not
            // reuse an earlier denial or discard an approval that's still
            // pending with its Tracker.
            if let (true, false, Some(scope), Some(sent)) = (
                caller.spend_check_wait,
                readable,
                kept_scope,
                &observation.question,
            ) {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            let refusal = if caller.spend_check_wait {
                spend_check_unavailable(caller, damage_causes.as_ref())
            } else {
                Refusal::new(
                    RefusalCode::AccountSelectionUnavailable,
                    "Routing could not check the spending limit. Retry the same account request.",
                )
            };
            return Attempt::Answered(R::refused(refusal));
        }
        let placement = (original.0.clone(), request.request_id.clone());
        let placement_owner = answered_owner.or(current.as_ref().map(transport::Endpoint::module));
        let mismatch = match reply.as_ref().map(|reply| &reply.verdict) {
            Some(Verdict::PlacementMismatch) => true,
            Some(Verdict::Allow { .. } | Verdict::Refuse { .. } | Verdict::Pending { .. }) => false,
            // Silence doesn't take a mismatch back, as it takes back no other
            // refusal. A renewal wasn't part of the dispute.
            _ => {
                request.hold_id.is_none()
                    && !renews
                    && self
                        .0
                        .lock()
                        .unwrap()
                        .disputes
                        .is_open(&placement, placement_owner)
            }
        };
        if mismatch {
            if search.is_some() && !caller.account_final_on_resume {
                self.remember_placement_dispute(&original, &request, placement_owner, false, false);
                return self.wait_for_update(Outdated::Runner, false, false, proposal, allocate);
            }
            return self.refuse_placement(
                &original,
                &request,
                placement_owner,
                moving.is_some(),
                proposal.decision_id,
                continuation,
                allocate,
            );
        }
        if failed_after_save {
            if let (false, Some(scope), Some(sent)) = (
                readable,
                kept_scope.filter(|_| caller.spend_check_wait),
                &observation.question,
            ) {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_save_failed(
                &original,
                caller,
                striatum_core::route_state_store::RouteStateStoreError::other(
                    "spending verdict did not settle within the time left after saving spending state",
                ),
            )
            })));
        }
        // An older tracker that took over during the call can't have checked
        // the placement. That isn't the silence of an absent one.
        if !superseded
            && reply.is_none()
            && request.strict_placement.is_some()
            && self
                .1
                .endpoint()
                .is_ok_and(|owner| !owner.accepts_strict_placement())
        {
            return self.wait_for_update(
                Outdated::SpendingTracker,
                continuation,
                billing,
                proposal,
                allocate,
            );
        }
        if let Some(Verdict::Allow {
            hold_id,
            hold_expires_at_ms,
        }) = reply.as_ref().map(|reply| &reply.verdict)
        {
            if extension_replay.is_some()
                && (replay_terms_changed
                    || hold_id
                        .as_ref()
                        .is_some_and(|hold| Some(hold) != request.hold_id.as_ref()))
            {
                if let Some(resolution) = resolution.take() {
                    settle_resolution!(self.save_resolution(store, &turn, resolution));
                }
                let mut state = self.0.lock().unwrap();
                state.refused.remove(&original);
                state.pending_cards.remove(&original, &request.request_id);
                if continuation {
                    state.continuation_pending.remove(&original);
                } else {
                    state.forget_standing(&original);
                }
                return Attempt::Answered(R::refused(Change::Price.into()));
            }
            if let Some(prior) = kept_placement.filter(|_| strict_card.is_none()) {
                let live = live
                    .as_ref()
                    .expect("a kept placement checks the live terms");
                if let Some(refusal) = prior.placement_moved(live, agent_id, project_id, now) {
                    if let Some(resolution) = resolution.take() {
                        settle_resolution!(self.save_resolution(store, &turn, resolution));
                    }
                    // This is the old placement's hold, not an allowance for
                    // the newly chosen login or price. A live run still owns
                    // its own hold even when this particular move fails.
                    if let (Some(endpoint), Some(hold_id), Some(expires)) =
                        (&endpoint, hold_id, hold_expires_at_ms)
                    {
                        if let Some(run) = watched_run.filter(|run| request.request_id == run.1) {
                            let hold =
                                BudgetHold::new(hold_id, *expires).with_owner(endpoint.module());
                            save_recovered!(self.save_run_hold(
                                store,
                                &turn,
                                run,
                                &original,
                                &hold,
                                watch.as_ref()
                            ));
                        }
                        if moving.is_none() && run_key.is_none() && request.request_id == original.1
                        {
                            settle_unused!(self.exclude_unused(
                                store,
                                &turn,
                                &original,
                                &request.request_id,
                                Some(endpoint.clone()),
                                ReturnHold::new(
                                    BudgetHold::new(hold_id, *expires)
                                        .with_owner(endpoint.module()),
                                    exposure
                                ),
                                Some(approved_terms.clone())
                            ));
                        }
                    }
                    self.0.lock().unwrap().refused.remove(&original);
                    return Attempt::Answered(R::refused(refusal));
                }
            }
        }
        if let (
            Some(run),
            Some(endpoint),
            Some(VerdictReply {
                verdict:
                    Verdict::Allow {
                        hold_id: Some(id),
                        hold_expires_at_ms: Some(expires),
                    },
                ..
            }),
        ) = (watched_run, &endpoint, &reply)
        {
            let hold = BudgetHold::new(id, *expires).with_owner(endpoint.module());
            let accepted = if request.hold_id.is_none() && request.request_id == run.1 {
                self.0
                    .lock()
                    .unwrap()
                    .check_arriving_hold(store, run, &hold, watch.as_ref())
            } else {
                self.keep_for_run(store, run, &hold, None, watch.as_ref())
                    .map(|kept| {
                        if continuation {
                            existing_hold = Some(kept);
                        } else {
                            run_hold = Some(kept);
                        }
                    })
            };
            match accepted {
                Ok(()) => {}
                Err(rejected) => {
                    if matches!(rejected, moves::HoldRejected::RunEnded) {
                        if let Some(resolution) = resolution.take() {
                            settle_resolution!(self.save_resolution(store, &turn, resolution));
                        }
                    }
                    return hold_rejected(rejected);
                }
            }
        }
        if estimate.nanos.is_none() && !unpriced {
            estimate = Estimate {
                rule: estimate::UNPRICED_MINIMUM_RULE,
                nanos: Some(estimate::UNPRICED_MINIMUM_NANOS),
                ..estimate
            };
        }
        if let (Some((run, _)), Some(reply), Some(owner)) = (&moving, &reply, answered_owner) {
            // An extension's id names its key, so only the run's own id can
            // have a card for another one.
            recovering |= previous.is_none()
                && request.hold_id.is_none()
                && request.request_id == run.1
                && matches!(reply.verdict, Verdict::Pending { .. })
                && self
                    .0
                    .lock()
                    .unwrap()
                    .is_older_card(&original, &request, reply, owner);
        }
        let (verdict, mut card_expires_at_ms) = reply.map_or((None, None), |reply| {
            (Some(reply.verdict), reply.card_expires_at_ms)
        });
        if (linked || after_search_refusal || (search.is_some() && stale_allow))
            && verdict.is_none()
        {
            return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                caller,
                damage_causes.as_ref(),
            )));
        }
        if !failed_refusal_save && !change {
            if let (Some(search), Some(Verdict::Refuse { .. })) = (&search, &verdict) {
                let mut progress = search.lock().unwrap().clone();
                let own = match key_search::limit_refusal(verdict.as_ref(), &proposal.credential_id)
                    .map(|limit| progress.refused(&proposal.credential_id, limit))
                    .transpose()
                {
                    Ok(own) => own,
                    Err(_) => {
                        return Attempt::Answered(R::refused(key_search::unavailable(caller)))
                    }
                };
                if final_search_question && !(own == Some(true) && progress.rechecking_final()) {
                    settle_resolution!(Box::pin(
                        self.finish_refused_search(store, &turn, &original, progress, echo)
                    ));
                } else if let Some(own) = own {
                    if !own {
                        return match progress.final_question(card) {
                            Some(final_question) => continue_search(final_question, settings),
                            None => {
                                settle_resolution!(Box::pin(self.finish_refused_search(
                                    store,
                                    &turn,
                                    &original,
                                    progress.clone(),
                                    echo
                                )));
                                Attempt::Answered(progress.finish(caller, None))
                            }
                        };
                    }
                    self.clear_search_choice(&original);
                    let progress = progress.after_own_refusal();
                    if linked && !progress.strict() {
                        settle_resolution!(Box::pin(self.finish_refused_search(
                            store,
                            &turn,
                            &original,
                            progress.clone(),
                            echo
                        )));
                        return Attempt::Answered(progress.finish_legacy(
                            caller,
                            &proposal,
                            settings,
                            &allocate_current,
                        ));
                    }
                    return continue_search(progress, settings);
                }
            }
        }
        let single_placement_exhausted = if search_enabled
            && !on_pin
            && !change
            && search.is_none()
            && caller.reads_spend_keys_exhausted
        {
            match (
                answered_owner,
                key_search::limit_refusal(verdict.as_ref(), &proposal.credential_id),
            ) {
                (Some(issuer), Some(limit @ key_search::LimitRefusal::Own(_))) => {
                    key_search::Progress::first(&proposal, issuer, card, stated_card_never)
                        .is_some_and(|mut progress| {
                            if progress.refused(&proposal.credential_id, limit).is_err() {
                                return false;
                            }
                            let proof = progress.allocation(Some(&proposal.credential_id), None);
                            let current = settings.replaced();
                            let _ = allocate_current(
                                current.as_ref().unwrap_or(settings),
                                Pass::key_search_probe().with_search(Arc::new(proof.clone())),
                            );
                            proof.exhausted.load(Ordering::Relaxed)
                        })
                }
                _ => false,
            }
        } else {
            false
        };
        if let (Some(endpoint), Some(verdict)) = (&endpoint, &verdict) {
            let mut state = self.0.lock().unwrap();
            match verdict {
                Verdict::Allow { .. } => {}
                Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. } => {
                    let prior_expiry = state
                        .pending_cards
                        .deadline(&original, &request.request_id, endpoint.module(), card_id)
                        .or_else(|| {
                            let refused = state.refused.get(&original)?;
                            (refused.request_id == request.request_id
                                && refused.limit.card_id.as_ref() == Some(card_id))
                            .then_some(refused.card_expires_at_ms)
                            .flatten()
                        });
                    card_expires_at_ms = prior_expiry.or(card_expires_at_ms);
                    state.pending_cards.insert(
                        original.clone(),
                        request.request_id.clone(),
                        PendingCard {
                            card_id: card_id.clone(),
                            owner: endpoint.module().to_owned(),
                            hold_id: request.hold_id.clone(),
                            run: run_key.clone(),
                            expires_at_ms: card_expires_at_ms,
                        },
                    );
                    state.pending_cards.forget_expired(crate::now_ms());
                }
                _ => {
                    state.pending_cards.remove(&original, &request.request_id);
                }
            }
        }
        let answered = match &verdict {
            Some(Verdict::Refuse { limit }) => Some(SpendLimitReached::new(limit.clone())),
            Some(Verdict::Pending { limit, card_id }) => {
                Some(SpendLimitReached::new(limit.clone()).with_card_id(card_id))
            }
            _ => None,
        };
        let has_answer = answered.is_some() || matches!(verdict, Some(Verdict::Allow { .. }));
        let prior_refusal = change.then(|| self.approval_owner_changed(&original, caller));
        let pending_owner = endpoint
            .as_ref()
            .filter(|_| matches!(verdict, Some(Verdict::Pending { .. })))
            .map(|endpoint| endpoint.module().to_owned());
        let limit = if let Some(limit) = answered {
            if continuation && !change {
                if let Some(save) = &pending {
                    let mut hold = ContinueHold::new(CODE, json!(limit));
                    hold.until_ms = Some(limit.limit.resets_at_ms);
                    let answer = allocate(Pass {
                        search: None,
                        decision_id: proposal.decision_id.clone(),
                        phase: Arc::new(Phase::Continue(
                            ContinueAnswer::Hold(hold),
                            pending_owner.clone(),
                            Some(save.clone()),
                        )),
                    });
                    match verdict_window
                        .save(self.save_card(store, &turn, save))
                        .await
                    {
                        Err(error) => {
                            return Attempt::Answered(R::refused(self.release_refusal(
                                &original,
                                caller,
                                Some(error),
                            )))
                        }
                        Ok(false) => return Attempt::Answered(answer),
                        Ok(true) => {}
                    }
                    if let Some(refusal) = save.owner_refusal().filter(|_| answer.is_error()) {
                        return Attempt::Answered(R::refused(
                            self.last_refusal(&original, crate::now_ms(), caller.spend_check_wait)
                                .map_or(refusal, |limit| self::refusal(&limit, caller)),
                        ));
                    }
                    self.remember_refusal(
                        &original,
                        &request.request_id,
                        &limit,
                        card_expires_at_ms,
                        pending_owner.as_deref(),
                        selection,
                        run_key.clone(),
                        now,
                    );
                    if let Some(owner) = pending_owner {
                        self.0.lock().unwrap().continuation_pending.insert(
                            original,
                            Standing {
                                terms: QuestionTerms {
                                    proposal,
                                    request,
                                    unpriced,
                                    estimate: quoted_estimate,
                                    paid,
                                    recovery: recovering,
                                },
                                owner,
                                card_id: limit.card_id.clone(),
                                selection: selection.map(str::to_owned),
                                limit_resets_at_ms: limit.limit.resets_at_ms,
                            },
                        );
                    }
                    return Attempt::Answered(answer);
                }
            }
            self.remember_refusal(
                &original,
                &request.request_id,
                &limit,
                card_expires_at_ms,
                pending_owner.as_deref(),
                selection,
                run_key.clone(),
                now,
            );
            Some(limit)
        } else if has_answer {
            None
        } else {
            echo.is_none()
                .then(|| self.last_refusal(&original, crate::now_ms(), caller.spend_check_wait))
                .flatten()
        };
        if let Some(echo) = echo.filter(|_| !has_answer) {
            if let (false, Some(scope), Some(sent)) = (readable, kept_scope, &observation.question)
            {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(echo.unavailable(self)));
        }
        if !has_answer && limit.is_none() {
            // The period of a card's limit is over, so its question is a first
            // one again: nothing keeps this run from going on without an answer.
            let mut state = self.0.lock().unwrap();
            if continuation {
                state.continuation_pending.remove(&original);
            } else {
                state.forget_standing(&original);
            }
        }
        if let Some(limit) = limit {
            // An unpriced extension may have sent the fallback minimum. The
            // card still stands for an unknown price, not a quoted minimum.
            let estimate = if request.hold_id.is_some() {
                quoted_estimate
            } else {
                estimate
            };
            if change {
                if let Some(owner) = pending_owner {
                    let mut state = self.0.lock().unwrap();
                    let standing = Standing {
                        terms: QuestionTerms {
                            proposal,
                            request,
                            unpriced,
                            estimate,
                            paid,
                            recovery: recovering,
                        },
                        owner,
                        card_id: limit.card_id.clone(),
                        selection: selection.map(str::to_owned),
                        limit_resets_at_ms: limit.limit.resets_at_ms,
                    };
                    if continuation {
                        state.continuation_pending.insert(original, standing);
                    } else {
                        state.remember_standing(original, standing);
                    }
                }
                return Attempt::Answered(R::refused(with_damage(
                    prior_refusal
                        .unwrap_or_else(|| spending_owner_changed(caller.spend_check_wait)),
                )));
            }
            if continuation {
                let mut state = self.0.lock().unwrap();
                let issuer = pending_owner.clone().or_else(|| {
                    state
                        .continuation_pending
                        .get(&original)
                        .map(|prior| prior.owner.clone())
                });
                if let Some(owner) = pending_owner {
                    state.continuation_pending.insert(
                        original,
                        Standing {
                            terms: QuestionTerms {
                                proposal: proposal.clone(),
                                request,
                                unpriced,
                                estimate,
                                paid,
                                recovery: recovering,
                            },
                            owner,
                            card_id: limit.card_id.clone(),
                            selection: selection.map(str::to_owned),
                            limit_resets_at_ms: limit.limit.resets_at_ms,
                        },
                    );
                } else if has_answer {
                    state.continuation_pending.remove(&original);
                }
                drop(state);
                let mut hold = ContinueHold::new(CODE, json!(limit));
                hold.until_ms = Some(limit.limit.resets_at_ms);
                return Attempt::Answered(allocate(Pass {
                    search: None,
                    decision_id: proposal.decision_id,
                    phase: Arc::new(Phase::Continue(ContinueAnswer::Hold(hold), issuer, None)),
                }));
            }
            // Without a new answer nothing changes: the runner asks again soon,
            // and that attempt starts under the new settings.
            if let Some(settings) = (has_answer && !failed_refusal_save && search.is_none())
                .then(replaced_settings)
                .flatten()
            {
                // An open card asks about a login that the old settings chose.
                // A missing withdrawal reply or an answer that won the race
                // leaves the original owner responsible for that question.
                if let Some(owner) = pending_owner.as_deref() {
                    let disputed = self
                        .0
                        .lock()
                        .unwrap()
                        .disputes
                        .contains(&(original.0.clone(), request.request_id.clone()), owner);
                    let withdrawn = !disputed
                        && self
                            .withdraw_approval(
                                store,
                                &turn,
                                &original.0,
                                owner,
                                &request.request_id,
                                card_expires_at_ms,
                            )
                            .await;
                    if !withdrawn {
                        self.0.lock().unwrap().remember_standing(
                            original,
                            Standing {
                                terms: QuestionTerms {
                                    proposal,
                                    request,
                                    unpriced,
                                    estimate,
                                    paid,
                                    recovery: recovering,
                                },
                                owner: owner.to_owned(),
                                card_id: limit.card_id.clone(),
                                selection: selection.map(str::to_owned),
                                limit_resets_at_ms: limit.limit.resets_at_ms,
                            },
                        );
                        let error = if self
                            .1
                            .endpoint()
                            .is_ok_and(|current| current.module() != owner)
                        {
                            with_damage(spending_owner_changed(caller.spend_check_wait))
                        } else {
                            refusal(&limit, caller)
                        };
                        return Attempt::Answered(R::refused(error));
                    }
                    self.0
                        .lock()
                        .unwrap()
                        .pending_cards
                        .remove(&original, &request.request_id);
                }
                self.withdraw_question(store, &turn, &original).await;
                return Attempt::SettingsChanged {
                    settings,
                    verdict: Box::new(Reached {
                        search: None,
                        original,
                        turn,
                        allowed: None,
                    }),
                };
            }
            // A run in progress stays on an account that charges credit, for its
            // prompt cache. Once paying is refused, a plan that can take over
            // is better than a stop.
            if let Some(reply) =
                (search.is_none() && echo.is_none() && proposal.on_credit && !failed_refusal_save)
                    .then(|| try_plans(&allocate, &approval_retry))
                    .flatten()
            {
                self.forget_kept(kept_scope);
                self.withdraw_question(store, &turn, &original).await;
                return Attempt::Answered(reply);
            }
            let mut answer = refusal(&limit, caller);
            if single_placement_exhausted
                || (final_search_question
                    && caller.reads_spend_keys_exhausted
                    && search.as_ref().is_some_and(|search| {
                        search.lock().unwrap().final_exhausted(
                            verdict.as_ref(),
                            &proposal,
                            settings,
                            &allocate_current,
                        )
                    }))
            {
                answer.detail.insert("keys_exhausted".into(), true.into());
            }
            let mut state = self.0.lock().unwrap();
            if let Some(owner) = pending_owner {
                state.remember_standing(
                    original,
                    Standing {
                        terms: QuestionTerms {
                            proposal,
                            request,
                            unpriced,
                            estimate,
                            paid,
                            recovery: recovering,
                        },
                        owner,
                        card_id: limit.card_id.clone(),
                        selection: selection.map(str::to_owned),
                        limit_resets_at_ms: limit.limit.resets_at_ms,
                    },
                );
            } else if has_answer {
                state.forget_standing(&original);
            }
            return Attempt::Answered(R::refused(answer));
        }
        if change {
            return Attempt::Answered(R::refused(with_damage(spending_owner_changed(
                caller.spend_check_wait,
            ))));
        }
        if !has_answer && self.approval_blocks(store, &original, watched_run, None) {
            return Attempt::Answered(R::refused(with_damage(
                self.release_refusal(&original, caller, None),
            )));
        }
        if !has_answer
            && watched_run.is_some_and(|run| {
                self.0
                    .lock()
                    .unwrap()
                    .stamp_binding(store, run)
                    .effective
                    .is_some_and(|binding| binding.row.hold_id.is_none())
            })
        {
            return Attempt::Answered(R::refused(with_damage(
                self.approval_owner_changed(&original, caller),
            )));
        }
        if !has_answer
            && caller.spend_check_wait
            && (superseded || !self.may_go_on_without_verdict())
        {
            let on_credit = if kept_generation.is_some() {
                live_on_credit
            } else {
                proposal.on_credit
            };
            if !continuation && on_credit {
                if let Some(reply) = try_plans(&allocate, &approval_retry) {
                    self.forget_kept(kept_scope);
                    return Attempt::Answered(reply);
                }
            }
            if let (false, Some(scope), Some(sent)) = (readable, kept_scope, &observation.question)
            {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(spend_check_unavailable(
                caller,
                damage_causes.as_ref(),
            )));
        }
        let allowed = matches!(&verdict, Some(Verdict::Allow { .. }));
        let returned_hold_id = match &verdict {
            Some(Verdict::Allow { hold_id, .. }) => hold_id.clone(),
            _ => None,
        };
        let hold = match (verdict, &endpoint) {
            (
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms: Some(expires),
                }),
                Some(endpoint),
            ) => {
                let mut hold = BudgetHold::new(id, expires).with_owner(endpoint.module());
                if let Some(nanos) =
                    first_step_nanos.filter(|_| !unpriced && request.strict_placement == Some(true))
                {
                    hold = hold.with_first_step_nanos(nanos);
                }
                Some(hold)
            }
            _ => None,
        };
        // Releasing an extension of the still-running original hold would close
        // that hold, not just undo this continuation. The same holds for a
        // renewal that repeated the run's question, and for every hold that a move
        // gets: it is the run's, also when the move fails.
        let releasable = hold
            .as_ref()
            .map(|hold| &hold.hold_id)
            .or_else(|| search.as_ref().and(returned_hold_id.as_ref()))
            .is_some_and(|id| request.hold_id.as_ref() != Some(id))
            && run_key.is_none()
            && moving.is_none();
        let recovery_run = watched_run.filter(|_| recovery_flight.is_some());
        if let Some(settings) = (search.is_none() || !has_answer)
            .then(replaced_settings)
            .flatten()
        {
            let allowed = endpoint.zip(hold).map(|(endpoint, hold)| {
                Box::new(Allowed {
                    binding: paid_binding
                        .as_ref()
                        .map_or_else(bound_hold::Stamp::default, |paid| paid.stamp.clone()),
                    run_hold_pin,
                    endpoint,
                    generation: accepted_generation,
                    hold: ReturnHold::new(hold, exposure),
                    releasable,
                    recovery_run: recovery_run.cloned(),
                    recovery_flight,
                    watch,
                    proposal,
                    asked: request,
                    asked_unpriced,
                    unpriced,
                    estimate,
                    resolution: resolution.take(),
                })
            });
            if let Some(resolution) = resolution.take() {
                settle_resolution!(self.save_resolution(store, &turn, resolution));
            }
            return Attempt::SettingsChanged {
                settings,
                verdict: Box::new(Reached {
                    search: None,
                    original,
                    turn,
                    allowed,
                }),
            };
        }
        let search_grant = search.as_ref().filter(|_| has_answer).map(|search| {
            let progress = search.lock().unwrap();
            progress
                .allocation(None, Some(&proposal.credential_id))
                .for_commit(&progress, &request, unpriced)
        });
        let returned_hold = returned_hold_id.zip(endpoint.as_ref()).map(|(id, issuer)| {
            ReturnHold::new(
                hold.clone()
                    .unwrap_or_else(|| BudgetHold::new(id, 0).with_owner(issuer.module())),
                exposure,
            )
        });
        self.finish_grant(
            finish_grant::Grant {
                store,
                settings,
                search: search_grant,
                choice: echo.filter(|_| saved_request.is_none()).map(|echo| {
                    choice_commit::Request {
                        echo,
                        credentials,
                        generation: accepted_generation,
                        omitted: unpriced,
                        asked_output,
                    }
                }),
                turn: &turn,
                original: original.clone(),
                caller,
                continuation,
                endpoint,
                price_check: extension_replay
                    .map(|prior| prior.estimate)
                    .or_else(|| (billing && has_answer).then_some(quoted_estimate))
                    .map(|estimate| price_check::Check::extension(estimate.nanos, asked_output))
                    .or_else(|| {
                        if !allowed {
                            return None;
                        }
                        if !unpriced && estimate.rule != estimate::UNPRICED_MINIMUM_RULE {
                            return Some(price_check::Check::priced(
                                &proposal,
                                &request,
                                asked_output,
                            ));
                        }
                        // The Tracker allowed a question that had no price,
                        // even if it sent the minimum amount instead. Compare
                        // the grant with what was known when the question was
                        // asked: a price or payer that became known since then
                        // was never approved. A replayed card or a renewal is
                        // different. It repeats an earlier question on purpose,
                        // and its yes stands even if a price is known by now.
                        (!renews && replay.is_none() && request.hold_id.is_none())
                            .then(price_check::Check::unpriced)
                    }),
                proposal,
                request,
                returned_hold,
                hold,
                estimate,
                run_hold,
                existing_hold,
                saved_owner: saved_owner.as_deref(),
                card_owner: card_owner.as_deref(),
                has_answer,
                releasable,
                resolution,
                paid_binding,
                run_key: run_key.clone(),
                watched_run,
                moving: moving.is_some(),
                kept_scope,
                recovery_run,
                recovery_flight,
                watch: watch.as_ref(),
                approved_terms,
                unavailable: observation.unavailable,
            },
            &allocate_current,
        )
        .await
    }

    /// The Spending Tracker allowed `request`, which may be about a request id
    /// that is disputed.
    fn note_allowed(
        &self,
        principal: &str,
        request: &VerdictRequest,
        owner: Option<&str>,
        hold: Option<&str>,
    ) {
        if let Some(owner) = owner.filter(|_| request.hold_id.is_none()) {
            let placement = (principal.to_owned(), request.request_id.clone());
            let strict = request.strict_placement.is_some();
            self.0
                .lock()
                .unwrap()
                .disputes
                .allowed(&placement, owner, hold, strict);
        }
    }

    /// The earlier answer to `request` is for other terms. Forget the question
    /// of `original`, but neither withdraw its card nor give a hold back: they
    /// belong to those terms.
    fn refuse_placement<R: AllocationReply>(
        &self,
        original: &Key,
        request: &VerdictRequest,
        owner: Option<&str>,
        for_live_run: bool,
        decision_id: String,
        continuation: bool,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        self.remember_placement_dispute(original, request, owner, for_live_run, continuation);
        let refusal = placement_changed();
        Attempt::Answered(if continuation {
            allocate(Pass {
                search: None,
                decision_id,
                phase: Arc::new(Phase::Continue(
                    ContinueAnswer::Refuse(ContinueRefusal::new(
                        refusal.code.as_str(),
                        json!(refusal.detail),
                    )),
                    None,
                    None,
                )),
            })
        } else {
            R::refused(causes::accounts::attach(
                refusal,
                causes::accounts::unservable(&AccountUnservableReason::SpendingPlacementChanged),
            ))
        })
    }

    fn remember_placement_dispute(
        &self,
        original: &Key,
        request: &VerdictRequest,
        owner: Option<&str>,
        for_live_run: bool,
        continuation: bool,
    ) {
        let mut state = self.0.lock().unwrap();
        state.refused.remove(original);
        state.pending_cards.remove(original, &request.request_id);
        if continuation {
            state.continuation_pending.remove(original);
        } else {
            state.forget_standing(original);
        }
        if let Some(owner) = owner {
            state.dispute(
                (original.0.clone(), request.request_id.clone()),
                owner,
                request.hold_id.clone(),
                for_live_run,
                crate::now_ms(),
            );
        }
    }

    /// Have paid work wait until the modules can check it safely.
    fn wait_for_update<R: AllocationReply>(
        &self,
        outdated: Outdated,
        continuation: bool,
        billing: bool,
        proposal: Proposal,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        let retry_ms = (!(billing && matches!(outdated, Outdated::SpendingTracker)))
            .then_some(UPDATE_RETRY_S * 1000);
        let refusal = update_needed(outdated, retry_ms);
        if !continuation {
            let cause = refusal
                .detail
                .get("cause")
                .and_then(Value::as_str)
                .and_then(causes::spending::update_cause);
            return Attempt::Answered(R::refused(causes::accounts::attach(refusal, cause)));
        }
        let mut detail = refusal.detail;
        detail.insert("message".into(), json!(refusal.message));
        let mut hold = ContinueHold::new(refusal.code.as_str(), json!(detail));
        hold.until_ms = retry_ms.map(|delay| crate::now_ms().saturating_add(delay));
        Attempt::Answered(allocate(Pass {
            search: None,
            decision_id: proposal.decision_id,
            phase: Arc::new(Phase::Continue(ContinueAnswer::Hold(hold), None, None)),
        }))
    }

    /// The question that looked for the run's hold was allowed. Its card is
    /// closed, and what it once refused says nothing about an open card.
    fn forget_recovery(&self, original: &Key, request_id: &str) {
        let mut state = self.0.lock().unwrap();
        let state = &mut *state;
        state.pending_cards.remove(original, request_id);
        let recovery = |prior: Option<&Standing>| prior.is_some_and(|prior| prior.terms.recovery);
        if recovery(state.continuation_pending.get(original)) {
            state.continuation_pending.remove(original);
        }
        if recovery(state.standing.get(original)) {
            state.forget_standing(original);
        }
        if let Some(refused) = state
            .refused
            .get_mut(original)
            .filter(|refused| refused.request_id == request_id)
        {
            refused.limit.card_id = None;
        }
    }

    /// An answer about an ended run can't prove the hold is unused. It stays
    /// with the owner, which also knows about any usage matched to it.
    fn refuse_run_hold<R: AllocationReply>(
        &self,
        original: &Key,
        caller: &Caller,
        rejected: HoldRejected,
    ) -> Attempt<R> {
        if matches!(rejected, HoldRejected::Excluded | HoldRejected::OtherOwner) {
            return Attempt::Answered(R::refused(self.release_refusal(original, caller, None)));
        }
        {
            let mut state = self.0.lock().unwrap();
            state.forget_standing(original);
            state.refused.remove(original);
        }
        Attempt::Answered(R::refused(Change::Run.into()))
    }
}
