//! Spending checks sit between two allocator commands, never inside one.

#[cfg(test)]
mod dispute_tests;
mod disputes;
mod estimate;
#[cfg(test)]
mod key_tests;
mod moves;
mod pending_cards;
mod transport;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use cortexkit_role_budget::{
    CardPolicy, EstCovers, Kind, SpendLimitReached, Verdict, VerdictReply, VerdictRequest,
};
use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueHold, ContinueRefusal};
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal, RefusalCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::ModelFact;

use self::disputes::Disputes;
use self::moves::{
    extension_id, normalized_tier, only_looks_for_hold, recovery_question, EndWatch, EndWatches,
    Move, RunEnded,
};
use self::pending_cards::{PendingCard, PendingCards};
use super::accounts::AdmissionError;
use super::Caller;
use crate::account_selection::OpReply;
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
}

impl AllocationReply for OpReply {
    fn refused(refusal: Refusal) -> Self {
        Self::typed(
            refusal.code.as_str(),
            refusal.message,
            json!(refusal.detail),
        )
    }

    fn is_error(&self) -> bool {
        matches!(self, Self::Error { .. })
    }

    fn placed(&self, _: bool) -> bool {
        matches!(self, Self::Result(_))
    }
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
    /// Runs whose hold a reassignment is looking for right now.
    moving: EndWatches,
    continuation_pending: HashMap<Key, Standing>,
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
    /// The module that placed the hold under this admission's own id. `None`
    /// for a hold that this admission shares with the run it belongs to: its
    /// end must not release money that the run still needs.
    placed_by: Option<String>,
    /// Routing found or placed the hold for a move, and no move has gone on
    /// with it since. A runner that never heard of it can't give it back.
    unannounced: bool,
}

#[derive(Clone, Debug)]
struct Standing {
    proposal: Proposal,
    request: VerdictRequest,
    owner: String,
    /// The question went out without the estimate that `request` holds.
    unpriced: bool,
    estimate: Estimate,
    /// An approval only finds the hold of a run that moves. It says nothing
    /// about the key that the run moves to, because the question named none or
    /// the card was already open for another one.
    recovery: bool,
}

impl State {
    fn remember_standing(&mut self, admission: Key, standing: Standing) {
        self.forget_standing(&admission);
        // A run can end after the card is past its withdrawal deadline. Keep
        // its admissions indexed until their replay questions are retired.
        if let Some(run) = standing.proposal.run_id() {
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
        if let Some(run) = standing.proposal.run_id() {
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
    phase: Phase,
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
        plans_only: bool,
        /// Only find out what would be placed now, to compare it with an open
        /// question. Nothing is admitted, not even work that needs no money.
        probe: bool,
        /// The card of `standing` holds only for the terms it was opened for,
        /// so the allocator has to say what they are now.
        needs_live_terms: bool,
    },
    Commit {
        proposal: Proposal,
        hold: Option<BudgetHold>,
        /// The hold was placed under this admission's own id, not shared with
        /// the run that it is for.
        places_hold: bool,
        estimate: Estimate,
        extension_check: Option<ExtensionCheck>,
        /// The run that the pin serves now, to compare with the proposal's.
        run: Arc<Mutex<Option<ServedRun>>>,
        /// Whether the work would draw on credit now, to compare as well.
        paid_credits: Arc<AtomicBool>,
        changed: Arc<Mutex<Option<Change>>>,
    },
    /// What a continuation answers without offering a login.
    Continue(ContinueAnswer),
}

#[derive(Clone, Debug)]
struct Proposal {
    decision_id: String,
    credential_id: String,
    account_id: String,
    fingerprint: String,
    chosen_tier: Option<String>,
    admission_body: Option<String>,
    select_id: Option<String>,
    /// What the selection's answer said one task costs.
    select_task_usd: Option<f64>,
    fact: Option<ModelFact>,
    input_tokens: u64,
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
    pub(crate) input_tokens: u64,
    pub(crate) time_windows: RouteTimeWindows,
    pub(crate) catalog: Option<&'a PlaneCatalog>,
    pub(crate) credit_rates: Option<(f64, f64)>,
}

#[derive(Clone, Debug)]
struct ExtensionCheck {
    now: u64,
    nanos: Option<u64>,
}

#[derive(Clone, Debug)]
struct InheritanceProbe {
    original: Key,
    state: Arc<Mutex<State>>,
    found: Arc<Mutex<Option<InheritedHold>>>,
}

#[derive(Clone, Debug)]
struct InheritedHold {
    run: Key,
    hold: BudgetHold,
    watch: EndWatch,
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
}

/// The admission that needs a spending answer, and the settings it runs under.
pub(crate) struct Question<'a> {
    pub(crate) surface: Surface,
    pub(crate) original: Key,
    /// The id of this move of the run, for [`Surface::Continuation`].
    pub(crate) selection: Option<&'a str>,
    /// The request names the pin of earlier work, which may still run. Such work
    /// can move to another key, or start to cost money on the one it has.
    pub(crate) under_pin: bool,
    pub(crate) caller: &'a Caller,
    /// Sent on a new verdict request as is. `Some(CardPolicy::Never)` asks the
    /// Spending Tracker to refuse at the limit instead of opening an approval
    /// card; every other request sends `None`, leaving its verdict body
    /// unchanged.
    pub(crate) card: Option<CardPolicy>,
    pub(crate) settings: &'a RequestSettings,
}

pub(crate) enum Attempt<R> {
    Answered(R),
    /// The settings were replaced while the spending answer was awaited, so the
    /// proposal it answers may no longer be what routing would choose. Nothing
    /// was admitted. The request has to start again under `settings` and hand
    /// `verdict` back to [`Budget::admit`].
    SettingsChanged {
        settings: RequestSettings,
        verdict: Reached,
    },
}

/// The spending answer to a proposal that is made again under new settings. It
/// keeps the admission's turn, so that no repeat of the request gets between.
pub(crate) struct Reached {
    turn: tokio::sync::OwnedMutexGuard<()>,
    allowed: Option<Box<Allowed>>,
}

/// Keep the hold open while checking a new proposal after a settings change.
/// A repeat under the same request id can return the existing hold, so the
/// proposal must still match the question that placed it.
struct Allowed {
    endpoint: transport::Endpoint,
    hold: BudgetHold,
    /// Releasing it closes no hold that another admission needs.
    releasable: bool,
    /// The hold of the run that the question was about, as it was before.
    run_hold: Option<RunHold>,
    proposal: Proposal,
    asked: VerdictRequest,
    asked_unpriced: bool,
    unpriced: bool,
    estimate: Estimate,
}

impl Proposal {
    /// The run that its question is about.
    fn run_id(&self) -> Option<&str> {
        self.run.as_ref().map(|run| run.admission_id.as_str())
    }
}

impl Proposal {
    /// Whether the question of an open card also covers this proposal, by the
    /// contract's own comparison. An amount is compared in the form that the
    /// card has: for a step or a whole run, or none when no price was known.
    fn is_covered_by(
        &self,
        card: &Standing,
        agent_id: Option<&str>,
        project_id: Option<&str>,
        now: u64,
    ) -> Result<bool, &str> {
        let whole_run = card
            .request
            .est_covers
            .as_ref()
            .and_then(|_| self.whole_run_estimate(now));
        let covers_run = whole_run.is_some();
        let nanos = match whole_run {
            Some(estimate) => estimate,
            None => self.step_estimate(now, || {})?,
        }
        .nanos;
        // A tracker that needs an amount was sent the minimum in place of an
        // unknown price. A price that is still unknown is compared the same way.
        let named_minimum = card.estimate.rule == estimate::UNPRICED_MINIMUM_RULE;
        let mut request = VerdictRequest::new(
            &card.request.request_id,
            card.request.kind,
            nanos.unwrap_or(estimate::UNPRICED_MINIMUM_NANOS),
        )
        .with_strict_placement();
        if covers_run {
            request = request.with_est_covers(EstCovers::Run);
        }
        request.credential_id = Some(self.credential_id.clone());
        request.agent_id = agent_id.map(str::to_owned);
        request.project_id = project_id.map(str::to_owned);
        // The contract's terms don't say what pays. An approval of a plan's extra
        // covers neither the plan's included use nor a key, and theirs doesn't
        // cover the extra, even if the amount is the same or lower.
        Ok(self.paid_extra == card.proposal.paid_extra
            && transport::as_sent(&request, nanos.is_none() && !named_minimum)
                .strict_placement_is_covered_by(Some(&transport::as_sent(
                    &card.request,
                    card.unpriced,
                ))))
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

/// Whether work on a login of this kind can cost money for each use. The kind is
/// `unknown` for a login that has just left the vault's list, and that can have
/// been a key, so the spending limit is asked about it as well.
fn may_pay_by_use(method: Option<&str>) -> bool {
    method.is_none_or(|method| {
        method == "unknown" || striatum_core::billing::is_api_metered_auth_method(method)
    })
}

/// Whether work on a login of this kind is paid by a plan, as far as routing
/// knows. A login of unknown kind can be a key, so no paid extra is claimed for it.
fn is_plan_login(method: &str) -> bool {
    !method.is_empty() && !may_pay_by_use(Some(method))
}

/// Whether work that draws credit is paid on top of a plan. A key's bought API
/// balance is its ordinary way to pay, not an extra.
pub(crate) fn is_paid_extra(uses_paid_credits: bool, method: &str) -> bool {
    uses_paid_credits && is_plan_login(method)
}

fn refusal(detail: &SpendLimitReached) -> Refusal {
    Refusal::with(RefusalCode::parse(CODE), MESSAGE, detail)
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

fn update_needed(outdated: Outdated) -> Refusal {
    let (module, cause) = match outdated {
        Outdated::SpendingTracker => ("Spending Tracker", "spending_tracker_update_needed"),
        Outdated::Runner => ("runner", "runner_update_needed"),
    };
    Refusal::with(
        RefusalCode::AccountSelectionUnavailable,
        format!("The {module} needs an update before routing can check the spending limit of the key that this run would use. Update it on the Modules page; the run then goes on by itself."),
        &json!({
            "code": "account_selection_unavailable",
            "cause": cause,
            "retry_after_s": UPDATE_RETRY_S,
            "retry_after_ms": UPDATE_RETRY_S * 1000,
            "decision_id": null,
            "exclusions": [],
        }),
    )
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
    /// There is no such admission. Its request may still wait for a verdict.
    Unknown,
}

const END: &str = "spending_end";

impl End {
    fn named(&self) -> Option<&BudgetHold> {
        match self {
            Self::Used { named } | Self::Unused { named, .. } => named.as_ref(),
            Self::Unknown => None,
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
pub(crate) fn stored_hold(reply_json: &str) -> Option<BudgetHold> {
    hold_in(stored_reply(reply_json)?)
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
    (reply[PAID_CREDITS] == true).then(|| hold_in(reply))
}

/// The hold that an admission placed itself, from its stored answer. `None` for
/// a renewal or reassignment that shares the hold of its run: its end must not
/// release money that the run may still need.
pub(crate) fn placed_hold(request_mode: &str, reply_json: &str) -> Option<BudgetHold> {
    let reply = stored_reply(reply_json)?;
    // A new admission has no run that it could share a hold with.
    (request_mode == "admit" || reply[PLACED_HOLD] == true)
        .then(|| hold_in(reply))
        .flatten()
}

/// A renewal or reassignment can name a hold placed under another admission.
pub(crate) fn inherited_hold(request_mode: &str, reply_json: &str) -> Option<BudgetHold> {
    if !matches!(request_mode, "renew" | "reassign") {
        return None;
    }
    let reply = stored_reply(reply_json)?;
    (reply[PLACED_HOLD] != true)
        .then(|| hold_in(reply))
        .flatten()
}

fn stored_reply(reply_json: &str) -> Option<Value> {
    // Most answers name no hold, and parsing them all would cost more.
    if !reply_json.contains("budget_hold") {
        return None;
    }
    serde_json::from_str(reply_json).ok()
}

fn hold_in(mut reply: Value) -> Option<BudgetHold> {
    serde_json::from_value(reply["budget_hold"].take()).ok()
}

impl Pass {
    pub(crate) fn note_paid_credits(&self, uses_paid_credits: bool) {
        if let Phase::Propose { paid_credits, .. } | Phase::Commit { paid_credits, .. } =
            &self.phase
        {
            paid_credits.store(uses_paid_credits, Ordering::Relaxed);
        }
    }

    /// The Spending Tracker refused to pay credit for this request.
    pub(crate) fn plans_only(&self) -> bool {
        matches!(
            self.phase,
            Phase::Propose {
                plans_only: true,
                ..
            }
        )
    }

    /// The run that the answered question was about.
    pub(crate) fn asked_run(&self) -> Option<&ServedRun> {
        match &self.phase {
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
        } = &self.phase
        else {
            return false;
        };
        let run = (probe.original.0.clone(), spending_id.to_owned());
        let state = probe.state.lock().unwrap();
        state.holds.get(&run).is_some_and(|known| {
            known.hold.hold_id == hold.hold_id && known.hold.expires_at_ms > crate::now_ms()
        })
    }

    pub(crate) fn note_run(&self, served: Option<ServedRun>) {
        if let Phase::Propose { run, .. } | Phase::Commit { run, .. } = &self.phase {
            *run.lock().unwrap() = served;
        }
    }

    /// Called by the writer after it has validated the predecessor. The stored
    /// key can include a session reference that is not part of the spending id.
    pub(crate) fn note_inherited_hold(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
        principal: &str,
        admission_key: &str,
        spending_id: Option<&str>,
    ) {
        let Phase::Propose {
            inheritance: Some(probe),
            ..
        } = &self.phase
        else {
            return;
        };
        let run = spending_id.map_or_else(
            || probe.original.clone(),
            |id| (probe.original.0.clone(), id.to_owned()),
        );
        let now = crate::now_ms();
        if probe
            .state
            .lock()
            .unwrap()
            .holds
            .get(&run)
            .is_some_and(|known| known.hold.expires_at_ms > now)
        {
            return;
        }
        if let Some(hold) = tx
            .inherited_budget_hold(principal, admission_key)
            .filter(|hold| hold.expires_at_ms > now)
        {
            // Watch while the writer still has the open record, so an end
            // committed before the proposal is used cannot revive the hold.
            let watch = probe.state.lock().unwrap().watch_end(&run);
            *probe.found.lock().unwrap() = Some(InheritedHold { run, hold, watch });
        }
    }

    pub(crate) fn rolled_back(&self) -> bool {
        match &self.phase {
            Phase::Propose { output, .. } => output.lock().unwrap().is_some(),
            Phase::Commit { changed, .. } => changed.lock().unwrap().is_some(),
            Phase::Continue(_) => false,
        }
    }

    pub(crate) fn admission_body(&self, body: &str) -> Option<Refusal> {
        let Phase::Propose {
            output,
            admission_body,
            standing,
            needs_live_terms,
            ..
        } = &self.phase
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
        match &self.phase {
            Phase::Commit { estimate, .. } => Some(*estimate),
            _ => None,
        }
    }

    pub(crate) fn hold(&self) -> Option<&BudgetHold> {
        match &self.phase {
            Phase::Commit { hold, .. } => hold.as_ref(),
            _ => None,
        }
    }

    /// Whether the admission placed [`Self::hold`] itself.
    pub(crate) fn places_hold(&self) -> bool {
        matches!(
            self.phase,
            Phase::Commit {
                places_hold: true,
                ..
            }
        )
    }

    pub(crate) fn continuation_answer(&self) -> Option<ContinueAnswer> {
        match &self.phase {
            Phase::Continue(answer) => Some(answer.clone()),
            _ => None,
        }
    }

    /// Ask for credit rates only when the allocator uses a subscription's
    /// bought credit. Rechecks use the same pricing instant as the proposal.
    pub(crate) fn check<'a>(
        &self,
        result: &Value,
        fingerprint: &str,
        select_id: Option<&str>,
        select_task_usd: Option<f64>,
        subscription_covers: impl FnOnce(&str) -> bool,
        price_inputs: impl FnOnce(Option<u64>) -> PriceInputs<'a>,
    ) -> Result<(), AdmissionError> {
        // A replay didn't run the allocator, and its standing answer needs
        // neither another verdict nor a new ledger entry.
        if result["reason"]["decision_id"] != self.decision_id {
            return Ok(());
        }
        let account = &result["account"];
        let credential_id = account["credential_id"].as_str().unwrap_or_default();
        let account_id = account["account_id"].as_str().unwrap_or_default();
        let chosen_tier = result["service_tier_chosen"].as_str();
        let method = account["method"].as_str();
        let metered = may_pay_by_use(method);
        // API keys and gateways can draw included quota instead of paying per token.
        let pays_for_use = |uses_paid_credits| {
            uses_paid_credits
                || metered
                    && (!method.is_some_and(striatum_core::billing::is_api_metered_auth_method)
                        || !subscription_covers(credential_id))
        };
        match &self.phase {
            Phase::Propose {
                output,
                admission_body,
                paid_credits,
                credit_at_ms,
                run,
                inheritance,
                probe,
                ..
            } => {
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                if !probe && !pays_for_use(uses_paid_credits) {
                    return Ok(());
                }
                // Known API keys keep their ordinary metered price, including
                // when they pay from bought API balance. A missing login
                // method cannot identify an extra rate.
                let credit_at_ms = (uses_paid_credits
                    && !method.is_some_and(striatum_core::billing::is_api_metered_auth_method))
                .then_some(*credit_at_ms);
                let PriceInputs {
                    mut fact,
                    input_tokens,
                    time_windows,
                    catalog,
                    credit_rates,
                } = price_inputs(credit_at_ms);
                if credit_at_ms.is_none()
                    && !probe
                    && normalized_tier(chosen_tier) == "standard"
                    && fact.as_ref().is_some_and(estimate::is_explicitly_free)
                {
                    return Ok(());
                }
                if let (None, Some(tier), Some(fact), Some(catalog)) =
                    (credit_at_ms, chosen_tier, &mut fact, catalog)
                {
                    estimate::attach_mode_rates(fact, catalog, tier);
                }
                *output.lock().unwrap() = Some(Proposal {
                    decision_id: self.decision_id.clone(),
                    credential_id: credential_id.into(),
                    account_id: account_id.into(),
                    fingerprint: fingerprint.into(),
                    chosen_tier: chosen_tier.map(str::to_owned),
                    admission_body: admission_body.get().cloned(),
                    select_id: select_id.map(str::to_owned),
                    select_task_usd,
                    fact,
                    input_tokens,
                    time_windows,
                    run: run.lock().unwrap().clone(),
                    inherited: inheritance
                        .as_ref()
                        .and_then(|probe| probe.found.lock().unwrap().take()),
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
                run,
                paid_credits,
                changed,
                extension_check,
                ..
            } => {
                let live = run.lock().unwrap().clone();
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                let old_tier = proposal.chosen_tier.as_deref();
                let tier_changed = if extension_check.is_some() {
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
                    // The plan reached its limit, or was reset, while the
                    // question was out. The answer is about the other case.
                    Some(Change::Price)
                } else if let Some(check) = extension_check {
                    if uses_paid_credits != proposal.uses_paid_credits
                        || !pays_for_use(uses_paid_credits)
                    {
                        Some(Change::Price)
                    } else {
                        let credit_at_ms = proposal.credit_step.map(|step| step.at_ms);
                        let PriceInputs {
                            mut fact,
                            input_tokens,
                            time_windows,
                            catalog,
                            credit_rates,
                        } = price_inputs(credit_at_ms);
                        if let (None, Some(tier), Some(fact), Some(catalog)) =
                            (credit_at_ms, chosen_tier, &mut fact, catalog)
                        {
                            estimate::attach_mode_rates(fact, catalog, tier);
                        }
                        let free = credit_at_ms.is_none()
                            && normalized_tier(chosen_tier) == "standard"
                            && fact.as_ref().is_some_and(estimate::is_explicitly_free);
                        let live = Proposal {
                            fact,
                            input_tokens,
                            time_windows,
                            chosen_tier: chosen_tier.map(str::to_owned),
                            credit_step: credit_at_ms.map(|at_ms| estimate::CreditStep {
                                at_ms,
                                rates: credit_rates,
                            }),
                            ..proposal.clone()
                        };
                        (free
                            || !live
                                .step_estimate(check.now, || {})
                                .is_ok_and(|estimate| estimate.nanos == check.nanos))
                        .then_some(Change::Price)
                    }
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
            Phase::Continue(_) => Err(AdmissionError::Budget),
        }
    }
}

impl Budget {
    pub(crate) fn for_connection(credentials: &crate::SharedBrocaCredentials) -> Option<Self> {
        let credentials = credentials.lock().ok()?;
        credentials.connection_file_path.as_ref()?;
        Some(credentials.spending_tracker.clone())
    }

    pub(crate) fn replace_catalog(
        &self,
        modules: &Value,
        consumer: &Arc<subc_client_rs::SubcConsumer>,
    ) {
        self.1.replace_catalog(modules, consumer);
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
            state.dispute(placement, None, false, crate::now_ms());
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

    /// No runner is left to release the hold of an admission that ended unused,
    /// perhaps because the answer that named the hold got lost, and an open hold
    /// counts as spent when it expires.
    ///
    /// Whether anything was withdrawn or given back.
    pub(crate) async fn end_run(&self, original: Key, end: End) -> bool {
        // A cancellation can arrive before the verdict that opens the card or
        // places the hold. An admission granted meanwhile is as unused as one
        // that was there before.
        let flight = self.flight(&original);
        let _attempt = flight.lock().await;
        let (cards, hold) = {
            let mut state = self.0.lock().unwrap();
            state.note_end(&original, end.named());
            // A pending extension identifies the owner of the run's hold even
            // after its card is no longer useful for withdrawal.
            let pending_extension = state
                .holds
                .get(&original)
                .filter(|_| matches!(end, End::Used { .. }))
                .and_then(|run| {
                    state
                        .continuation_pending
                        .get(&original)
                        .into_iter()
                        .chain(state.standing.get(&original))
                        .chain(
                            state
                                .standing_by_run
                                .get(&original)
                                .into_iter()
                                .flatten()
                                .filter_map(|admission| state.standing.get(admission)),
                        )
                        .find(|pending| pending.request.hold_id.as_ref() == Some(&run.hold.hold_id))
                        .map(|pending| (Some(pending.owner.clone()), run.hold.hold_id.clone()))
                });
            state.forget_standing(&original);
            if let Some(admissions) = state.standing_by_run.remove(&original) {
                for admission in admissions {
                    state.standing.remove(&admission);
                }
            }
            state.continuation_pending.remove(&original);
            state.refused.retain(|admission, refused| {
                *admission != original && refused.run.as_ref() != Some(&original)
            });
            state.pending_cards.forget_expired(crate::now_ms());
            state.disputes.run_ended(&original);
            // Somebody else may use what is under a disputed id.
            let disputed = state.disputes.contains(&original);
            let asked_for_run = state.pending_cards.admissions_asking_for(&original);
            let mut cards = state.pending_cards.take(&original);
            for admission in asked_for_run {
                state.forget_standing(&admission);
                cards.extend(state.pending_cards.take(&admission));
            }
            let hold = if !matches!(end, End::Used { .. }) {
                let ended = state.holds.remove(&original);
                match (ended, end) {
                    (Some(ended), _) => {
                        let hold_id = ended.hold.hold_id;
                        // A renewal or reassignment may have been admitted on
                        // this hold already, and its run can go on. Then giving
                        // the hold back becomes the task of that one's end.
                        let heir = state
                            .holds
                            .values_mut()
                            .find(|run| run.hold.hold_id == hold_id);
                        match heir {
                            Some(heir) => {
                                heir.placed_by = heir.placed_by.take().or(ended.placed_by);
                                None
                            }
                            None => ended.placed_by.map(|owner| (Some(owner), hold_id)),
                        }
                    }
                    // Routing was restarted since the grant. The stored answer
                    // doesn't say which module placed the hold.
                    (
                        None,
                        End::Unused {
                            placed: Some(hold), ..
                        },
                    ) if hold.expires_at_ms > crate::now_ms()
                        && !state
                            .holds
                            .values()
                            .any(|run| run.hold.hold_id == hold.hold_id) =>
                    {
                        Some((None, hold.hold_id))
                    }
                    _ => None,
                }
            } else {
                let hold = state
                    .holds
                    .get(&original)
                    .and_then(|run| {
                        cards
                            .values()
                            .find(|card| card.hold_id.as_ref() == Some(&run.hold.hold_id))
                            .map(|card| (Some(card.owner.clone()), run.hold.hold_id.clone()))
                    })
                    .or(pending_extension);
                if hold.is_some() {
                    state.holds.remove(&original);
                }
                hold.or_else(|| {
                    let ended = state.take_unannounced(&original, end.named())?;
                    Some((ended.placed_by, ended.hold.hold_id))
                })
            };
            (cards, hold.filter(|_| !disputed))
        };
        let mut returned = false;
        if let Some((owner, hold_id)) = hold {
            if let Some(endpoint) = self.1.endpoint_for(owner.as_deref()) {
                returned = self.give_back(endpoint, &hold_id).await;
            }
        }
        self.withdraw_cards(&original.0, cards).await || returned
    }

    /// Give a hold back, unless the Spending Tracker said that it was placed for
    /// other terms than routing asked for.
    async fn give_back(&self, endpoint: transport::Endpoint, hold_id: &str) -> bool {
        let disputed = self.0.lock().unwrap().disputes.covers_hold(hold_id);
        !disputed && self.1.release(endpoint, hold_id).await
    }

    /// Whether the Spending Tracker took any of the cards back. One that was
    /// answered already stays as it is.
    async fn withdraw_cards(&self, principal: &str, cards: HashMap<String, PendingCard>) -> bool {
        let mut any = false;
        for (request_id, card) in cards {
            let placement = (principal.to_owned(), request_id.clone());
            if self.0.lock().unwrap().disputes.contains(&placement) {
                continue;
            }
            if self
                .1
                .withdraw(&card.owner, request_id.clone(), card.expires_at_ms)
                .await
                .is_some_and(|reply| reply.withdrawn)
            {
                any = true;
                crate::info_operator(format!(
                    "[striatum] INFO: withdrew spending card {:?} for request {request_id:?}",
                    card.card_id
                ));
            }
        }
        any
    }

    /// Forget the question of `original` and withdraw its cards.
    async fn withdraw_question(&self, original: &Key) {
        let cards = {
            let mut state = self.0.lock().unwrap();
            state.forget_standing(original);
            if let Some(refused) = state.refused.get_mut(original) {
                refused.limit.card_id = None;
            }
            state.pending_cards.forget_expired(crate::now_ms());
            state.pending_cards.take(original)
        };
        self.withdraw_cards(&original.0, cards).await;
    }

    fn remember_refusal(
        &self,
        original: &Key,
        request_id: &str,
        limit: &SpendLimitReached,
        card_expires_at_ms: Option<u64>,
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
    /// login, price or model the run asks for now, because only the Spending
    /// Tracker knows whether the person or a new period changed the answer.
    fn last_refusal(&self, original: &Key, now: u64) -> Option<SpendLimitReached> {
        let (limit, first) = {
            let mut state = self.0.lock().unwrap();
            let refused = state.refused.get_mut(original)?;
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

    /// Give back the hold of a request that starts again and doesn't ask.
    pub(crate) async fn abandon(&self, reached: Reached) {
        self.release_unused(reached.allowed).await;
    }

    async fn release_unused(&self, allowed: Option<Box<Allowed>>) {
        if let Some(allowed) = allowed.filter(|allowed| allowed.releasable) {
            self.give_back(allowed.endpoint, &allowed.hold.hold_id)
                .await;
        }
    }

    /// Whether nobody else gives back the hold from an answer about a run that
    /// ended meanwhile. The end of an unused run can give its hold back before
    /// the question is answered. The answer then placed a new hold under the
    /// ended run's id.
    fn left_behind(&self, run_hold: Option<&RunHold>, hold: &BudgetHold) -> bool {
        let state = self.0.lock().unwrap();
        run_hold
            .into_iter()
            .chain(state.holds.values())
            .all(|run| run.hold.hold_id != hold.hold_id)
    }

    /// `reached` is the answer from the attempt that the settings change ended.
    /// A request starts again once: with it, this attempt always answers.
    pub(crate) async fn admit<R: AllocationReply>(
        &self,
        question: Question<'_>,
        reached: Option<Reached>,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        let Question {
            surface,
            original,
            selection,
            under_pin,
            caller,
            card,
            settings,
        } = question;
        let continuation = surface == Surface::Continuation;
        let restarted = reached.is_some();
        let replaced_settings = || (!restarted).then(|| settings.replaced()).flatten();
        // Serialize budget work for one run, not the allocator. Other requests may
        // use the writer and the same budget owner while a verdict is pending.
        let (turn, allowed) = match reached {
            Some(reached) => (reached.turn, reached.allowed),
            None => (self.flight(&original).lock_owned().await, None),
        };
        let now = crate::now_ms();
        let (previous, mut existing_hold) = {
            let mut state = self.0.lock().unwrap();
            state.pending_cards.forget_expired(now);
            state.holds.retain(|_, run| run.hold.expires_at_ms > now);
            state
                .refused
                .retain(|_, refused| refused.limit.limit.resets_at_ms > now);
            (
                if continuation {
                    state.continuation_pending.get(&original)
                } else {
                    state.standing.get(&original)
                }
                .cloned(),
                state.holds.get(&original).cloned(),
            )
        };
        let replay = previous.as_ref().filter(|prior| !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        // An approval covers what its card said. So a strict placement is asked
        // about again only while the work would still get those terms.
        let strict_card = previous
            .as_ref()
            .filter(|prior| prior.request.strict_placement.is_some());
        let candidate = Arc::new(Mutex::new(None));
        let pass = Pass {
            // A continuation or strict card checks the live roster before
            // asking again. A missing login can leave a refusal in the ledger,
            // so that check must not consume the card's original decision id.
            // Other pending admissions replay the proposal without a lookup.
            decision_id: previous
                .as_ref()
                .filter(|_| !continuation && strict_card.is_none())
                .map(|prior| &prior.proposal)
                .or(allowed.as_ref().map(|allowed| &allowed.proposal))
                .map_or_else(
                    || crate::account_selection::new_id("acd"),
                    |proposal| proposal.decision_id.clone(),
                ),
            phase: Phase::Propose {
                output: candidate.clone(),
                admission_body: Arc::new(OnceLock::new()),
                standing: previous
                    .as_ref()
                    .filter(|_| !continuation)
                    .map(|prior| prior.proposal.clone()),
                paid_credits: Arc::default(),
                credit_at_ms: allowed
                    .as_ref()
                    .and_then(|prior| prior.proposal.credit_step)
                    .map_or(now, |step| step.at_ms),
                run: Arc::default(),
                inheritance: (continuation || under_pin && strict_card.is_none()).then(|| {
                    InheritanceProbe {
                        original: original.clone(),
                        state: self.0.clone(),
                        found: Arc::default(),
                    }
                }),
                plans_only: false,
                probe: extension_replay.is_some() || strict_card.is_some(),
                needs_live_terms: strict_card.is_some(),
            },
        };
        let reply = allocate(pass);
        let proposed = candidate.lock().unwrap().take();
        let Some(mut proposal) = proposed.filter(|_| reply.is_error()) else {
            self.release_unused(allowed).await;
            return Attempt::Answered(reply);
        };
        let inherited = proposal.inherited.take();
        let live = strict_card.map(|_| proposal.clone());
        if let Some(prior) = &previous {
            if !continuation && prior.proposal.fingerprint != proposal.fingerprint {
                self.release_unused(allowed).await;
                return Attempt::Answered(R::refused(admission_conflict()));
            }
            // Ask the card's original question, even if a different login has
            // become the best placement since the card was opened.
            let recovery = prior.recovery;
            let prior = prior.proposal.clone();
            proposal.decision_id.clone_from(&prior.decision_id);
            if !continuation || extension_replay.is_some() {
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
            .and_then(|run| self.0.lock().unwrap().holds.get(run).cloned());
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
        let inherited_watch = if let Some(saved) =
            inherited.filter(|saved| moving.as_ref().is_some_and(|(run, _)| *run == saved.run))
        {
            let kept = {
                let mut state = self.0.lock().unwrap();
                if saved.watch.get().is_some() {
                    Err(Change::Run)
                } else {
                    let now = crate::now_ms();
                    let live = state
                        .holds
                        .get(&saved.run)
                        .filter(|held| held.hold.expires_at_ms > now);
                    Ok(live.cloned().or_else(|| {
                        if saved.hold.expires_at_ms <= now {
                            return None;
                        }
                        // The saved answer already named this hold. It gives the
                        // extension something to check, not permission to move.
                        let shared = RunHold {
                            hold: saved.hold,
                            placed_by: None,
                            unannounced: false,
                        };
                        state.holds.insert(saved.run, shared.clone());
                        Some(shared)
                    }))
                }
            };
            match kept {
                Ok(kept) if continuation => existing_hold = kept,
                Ok(kept) => run_hold = kept,
                Err(change) => {
                    self.release_unused(allowed).await;
                    return Attempt::Answered(R::refused(change.into()));
                }
            }
            Some(saved.watch)
        } else {
            None
        };
        let watch = inherited_watch.or_else(|| {
            run_key
                .as_ref()
                .filter(|_| moving.is_some() && run_hold.is_none())
                .map(|run| self.0.lock().unwrap().watch_end(run))
        });
        let endpoint = self.1.endpoint();
        let deadline = transport::verdict_deadline();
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
        let (agent_id, project_id) = spending_scope(caller);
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
        // Both sides have to know the strict form: the tracker to compare, and
        // the runner on this very route to stop for good on a mismatch.
        let outdated = endpoint.as_ref().ok().and_then(|owner| {
            if !owner.accepts_strict_placement() {
                Some(Outdated::SpendingTracker)
            } else {
                (!caller.account_final_on_resume).then_some(Outdated::Runner)
            }
        });
        let strict = endpoint.is_ok() && outdated.is_none();
        if let Ok(owner) = &endpoint {
            let wait = if allowed.is_some() {
                None
            } else if recovering && !owner.accepts_run_estimate() {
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
                            (!owner.accepts_unchanged(asked, unpriced))
                                .then_some(Outdated::SpendingTracker)
                        }),
                    Some(_) => outdated.filter(|_| moving.is_some()),
                    // The checks of a move follow once its hold is looked for.
                    None => outdated.filter(|_| {
                        moving.is_none()
                            && !renews
                            && self.0.lock().unwrap().disputes.contains(&original)
                    }),
                }
            };
            if let Some(outdated) = wait {
                return self.wait_for_update(outdated, continuation, proposal, allocate);
            }
        }
        if let (true, Some(card), Some(live)) = (strict, strict_card, live) {
            match live.is_covered_by(card, agent_id, project_id, now) {
                Ok(true) => {
                    // The hold stays under the id of the run that was asked about.
                    proposal = Proposal {
                        decision_id: proposal.decision_id,
                        run: proposal.run,
                        ..live
                    };
                }
                Ok(false) => {
                    return self.refuse_placement(
                        &original,
                        &card.request,
                        moving.is_some(),
                        proposal.decision_id,
                        continuation,
                        allocate,
                    );
                }
                Err(tier) => return Attempt::Answered(R::refused(missing_quote(tier))),
            }
        }
        let (mut request, mut unpriced, mut estimate) = match replay {
            Some(prior) => (prior.request.clone(), prior.unpriced, prior.estimate),
            _ => {
                // Budget matches priced spend to the original run id. Under
                // budget/v1's repeat rule, a no-hold allow is checked again, but
                // an allow that placed a hold (even if we timed out) replays it.
                // So a renewal that keeps its sign-in repeats the run's own
                // question and adds nothing. A move whose run has no hold asks
                // under the run's id too, where the run's spend is matched.
                let request_id = match &moving {
                    Some((run, _)) => run.1.clone(),
                    None => proposal
                        .run_id()
                        .map_or_else(|| original.1.clone(), str::to_owned),
                };
                // A known hold gets a framed move id instead of this run id.
                if extended.is_none()
                    && (request_id.is_empty()
                        || request_id.len() > 128
                        || !request_id.bytes().all(|byte| (0x21..=0x7e).contains(&byte)))
                {
                    self.release_unused(allowed).await;
                    return Attempt::Answered(R::refused(Refusal::invalid_request(
                        "admission_id",
                        "a spending admission id must be 1–128 printable ASCII bytes",
                    )));
                }
                let quote_run = extended.is_none()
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
                let quote = quote_run
                    .then(|| proposal.whole_run_estimate(now))
                    .flatten();
                let (estimate, whole_run) = match quote {
                    Some(estimate) => (estimate, true),
                    None => match self.step_estimate(&proposal, now) {
                        Ok(estimate) => (estimate, false),
                        Err(tier) => {
                            let refusal = missing_quote(tier);
                            self.release_unused(allowed).await;
                            return Attempt::Answered(R::refused(refusal));
                        }
                    },
                };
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
                request.card = card;
                (request, estimate.nanos.is_none(), estimate)
            }
        };

        // An answer under the run's own id can be about an older key, so look
        // for the hold first and let a question of its own check the new key.
        let mut recovered = None;
        if let Some((run, _)) = moving.as_ref().filter(|_| recovering) {
            let (question, mut unpriced_question) = match &previous {
                Some(prior) => (prior.request.clone(), prior.unpriced),
                None => (recovery_question(&run.1, &request), false),
            };
            let (owner, reply) = self
                .1
                .verdict(
                    endpoint.clone(),
                    &question,
                    &mut unpriced_question,
                    deadline,
                    question.strict_placement.is_some(),
                )
                .await;
            let found = match reply.as_ref().map(|reply| &reply.verdict) {
                Some(Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                }) => Ok(hold_id
                    .as_ref()
                    .zip(*hold_expires_at_ms)
                    .map(|(id, expires)| BudgetHold::new(id, expires))),
                _ => Err((owner, reply)),
            };
            match found {
                Ok(hold) => {
                    recovering = false;
                    self.note_allowed(
                        &original.0,
                        &question,
                        hold.as_ref().map(|hold| hold.hold_id.as_str()),
                    );
                    self.forget_recovery(&original, &question.request_id);
                    match (hold, &endpoint) {
                        (Some(hold), Ok(endpoint)) => {
                            let owner = endpoint.module();
                            match self.keep_for_run(run, &hold, owner, watch.as_ref()) {
                                Ok(kept) => {
                                    request.hold_id = Some(kept.hold.hold_id.clone());
                                    if continuation {
                                        existing_hold = Some(kept);
                                    } else {
                                        run_hold = Some(kept);
                                    }
                                }
                                Err(ended) => {
                                    return self
                                        .refuse_ended_run(&original, endpoint, &hold, ended)
                                        .await;
                                }
                            }
                        }
                        // Nothing is held for the run. `request` stays the first
                        // placement under the run's own id, for the new key.
                        // Another decision may have placed a hold meanwhile, so
                        // only a strict placement is safe.
                        _ => {
                            if let Some(outdated) = outdated {
                                return self.wait_for_update(
                                    outdated,
                                    continuation,
                                    proposal,
                                    allocate,
                                );
                            }
                        }
                    }
                }
                Err(unanswered) => {
                    request = question;
                    unpriced = unpriced_question;
                    recovered = Some(unanswered);
                }
            }
        }

        let places = replay.is_none() && recovered.is_none() && request.hold_id.is_none();
        if places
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
        let asked_unpriced = unpriced;
        let (endpoint, reply) = match (allowed, recovered) {
            (Some(mut allowed), _) => {
                let change = allowed.mismatch(&proposal, &request, unpriced);
                if let Some(change) = change {
                    allowed.releasable |= allowed.proposal.run_id() != proposal.run_id()
                        && self.left_behind(allowed.run_hold.as_ref(), &allowed.hold);
                    self.release_unused(Some(allowed)).await;
                    return Attempt::Answered(R::refused(change.into()));
                }
                let allowed = *allowed;
                unpriced = allowed.unpriced;
                estimate = allowed.estimate;
                let hold = Verdict::Allow {
                    hold_id: Some(allowed.hold.hold_id),
                    hold_expires_at_ms: Some(allowed.hold.expires_at_ms),
                };
                (Some(allowed.endpoint), Some(VerdictReply::new(hold)))
            }
            (None, Some(answer)) => answer,
            (None, None) => {
                self.1
                    .verdict(
                        endpoint,
                        &request,
                        &mut unpriced,
                        deadline,
                        extension_replay.is_some()
                            || replay.is_some_and(|prior| prior.request.strict_placement.is_some()),
                    )
                    .await
            }
        };
        let placement = (original.0.clone(), request.request_id.clone());
        let mismatch = match reply.as_ref().map(|reply| &reply.verdict) {
            Some(Verdict::PlacementMismatch) => true,
            Some(Verdict::Allow { hold_id, .. }) => {
                self.note_allowed(&original.0, &request, hold_id.as_deref());
                false
            }
            Some(Verdict::Refuse { .. } | Verdict::Pending { .. }) => false,
            // Silence doesn't take a mismatch back, as it takes back no other
            // refusal. A renewal wasn't part of the dispute.
            _ => {
                request.hold_id.is_none()
                    && !renews
                    && self.0.lock().unwrap().disputes.is_open(&placement)
            }
        };
        if mismatch {
            return self.refuse_placement(
                &original,
                &request,
                moving.is_some(),
                proposal.decision_id,
                continuation,
                allocate,
            );
        }
        // An older tracker that took over during the call can't have checked
        // the placement. That isn't the silence of an absent one.
        if reply.is_none()
            && request.strict_placement.is_some()
            && self
                .1
                .endpoint()
                .is_ok_and(|owner| !owner.accepts_strict_placement())
        {
            return self.wait_for_update(
                Outdated::SpendingTracker,
                continuation,
                proposal,
                allocate,
            );
        }
        if let Some(Verdict::Allow { hold_id, .. }) = reply.as_ref().map(|reply| &reply.verdict) {
            if extension_replay.is_some()
                && (replay_terms_changed
                    || hold_id
                        .as_ref()
                        .is_some_and(|hold| Some(hold) != request.hold_id.as_ref()))
            {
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
        }
        if let (
            Some((run, _)),
            Some(endpoint),
            Some(VerdictReply {
                verdict:
                    Verdict::Allow {
                        hold_id: Some(id),
                        hold_expires_at_ms: Some(expires),
                    },
                ..
            }),
        ) = (&moving, &endpoint, &reply)
        {
            let hold = BudgetHold::new(id, *expires);
            match self.keep_for_run(run, &hold, endpoint.module(), watch.as_ref()) {
                Ok(kept) if continuation => existing_hold = Some(kept),
                Ok(kept) => run_hold = Some(kept),
                Err(ended) => {
                    return self
                        .refuse_ended_run(&original, endpoint, &hold, ended)
                        .await;
                }
            }
        }
        if estimate.nanos.is_none() && !unpriced {
            estimate = Estimate {
                rule: estimate::UNPRICED_MINIMUM_RULE,
                nanos: Some(estimate::UNPRICED_MINIMUM_NANOS),
            };
        }
        if let (Some((run, _)), Some(reply)) = (&moving, &reply) {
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
                    .is_older_card(&original, &request, reply);
        }
        let (verdict, mut card_expires_at_ms) = reply.map_or((None, None), |reply| {
            (Some(reply.verdict), reply.card_expires_at_ms)
        });
        if let (Some(endpoint), Some(verdict)) = (&endpoint, &verdict) {
            let mut state = self.0.lock().unwrap();
            if matches!(verdict, Verdict::Allow { .. }) {
                state.refused.remove(&original);
            }
            match verdict {
                Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. } => {
                    let prior_expiry = state
                        .pending_cards
                        .deadline(&original, &request.request_id, card_id)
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
        let pending_owner = endpoint
            .as_ref()
            .filter(|_| matches!(verdict, Some(Verdict::Pending { .. })))
            .map(|endpoint| endpoint.module().to_owned());
        let limit = if let Some(limit) = answered {
            self.remember_refusal(
                &original,
                &request.request_id,
                &limit,
                card_expires_at_ms,
                run_key.clone(),
                now,
            );
            Some(limit)
        } else if has_answer {
            None
        } else {
            self.last_refusal(&original, crate::now_ms())
        };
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
        if let Some(mut limit) = limit {
            // Older Model Runner versions discard the entire refusal if a
            // limit contains an unknown field. Keep the breakdown internally
            // but send only the total until runners can read the extra field.
            limit.limit.held_nanos = None;
            // An unpriced extension may have sent the fallback minimum. The
            // card still stands for an unknown price, not a quoted minimum.
            let estimate = if request.hold_id.is_some() {
                quoted_estimate
            } else {
                estimate
            };
            if continuation {
                let mut state = self.0.lock().unwrap();
                if let Some(owner) = pending_owner {
                    state.continuation_pending.insert(
                        original,
                        Standing {
                            proposal: proposal.clone(),
                            request,
                            owner,
                            unpriced,
                            estimate,
                            recovery: recovering,
                        },
                    );
                } else if has_answer {
                    state.continuation_pending.remove(&original);
                }
                drop(state);
                let mut hold = ContinueHold::new(CODE, json!(limit));
                hold.until_ms = Some(limit.limit.resets_at_ms);
                return Attempt::Answered(allocate(Pass {
                    decision_id: proposal.decision_id,
                    phase: Phase::Continue(ContinueAnswer::Hold(hold)),
                }));
            }
            // Without a new answer nothing changes: the runner asks again soon,
            // and that attempt starts under the new settings.
            if let Some(settings) = has_answer.then(replaced_settings).flatten() {
                // An open card asks about a login that the old settings chose.
                self.withdraw_question(&original).await;
                return Attempt::SettingsChanged {
                    settings,
                    verdict: Reached {
                        turn,
                        allowed: None,
                    },
                };
            }
            // A run in progress stays on an account that charges credit, for its
            // prompt cache. Once paying is refused, a plan that can take over
            // is better than a stop.
            if proposal.on_credit {
                let reply = allocate(Pass {
                    decision_id: crate::account_selection::new_id("acd"),
                    phase: Phase::Propose {
                        output: Arc::default(),
                        admission_body: Arc::new(OnceLock::new()),
                        standing: None,
                        paid_credits: Arc::default(),
                        credit_at_ms: now,
                        run: Arc::default(),
                        inheritance: None,
                        plans_only: true,
                        probe: false,
                        needs_live_terms: false,
                    },
                });
                if !reply.is_error() {
                    self.withdraw_question(&original).await;
                    return Attempt::Answered(reply);
                }
            }
            let answer = refusal(&limit);
            let mut state = self.0.lock().unwrap();
            if let Some(owner) = pending_owner {
                state.remember_standing(
                    original,
                    Standing {
                        proposal,
                        request,
                        owner,
                        unpriced,
                        estimate,
                        recovery: recovering,
                    },
                );
            } else if has_answer {
                state.forget_standing(&original);
            }
            return Attempt::Answered(R::refused(answer));
        }
        let hold = match verdict {
            Some(Verdict::Allow {
                hold_id: Some(id),
                hold_expires_at_ms: Some(expires),
            }) => Some(BudgetHold::new(id, expires)),
            _ => None,
        };
        // Releasing an extension of the still-running original hold would close
        // that hold, not just undo this continuation. The same holds for a
        // renewal that repeated the run's question, and for every hold that a move
        // gets: it is the run's, also when the move fails.
        let releasable = hold
            .as_ref()
            .is_some_and(|hold| request.hold_id.as_ref() != Some(&hold.hold_id))
            && run_key.is_none()
            && moving.is_none();
        if let Some(settings) = replaced_settings() {
            let allowed = endpoint.zip(hold).map(|(endpoint, hold)| {
                Box::new(Allowed {
                    endpoint,
                    hold,
                    releasable,
                    run_hold,
                    proposal,
                    asked: request,
                    asked_unpriced,
                    unpriced,
                    estimate,
                })
            });
            return Attempt::SettingsChanged {
                settings,
                verdict: Reached { turn, allowed },
            };
        }
        let owner = endpoint
            .as_ref()
            .map(|endpoint| endpoint.module().to_owned());
        let changed = Arc::new(Mutex::new(None));
        let live_run: Arc<Mutex<Option<ServedRun>>> = Arc::default();
        let answer = allocate(Pass {
            decision_id: proposal.decision_id.clone(),
            phase: Phase::Commit {
                proposal,
                hold: hold.clone(),
                // A continuation's hold belongs to its run, whose id is
                // `original` here.
                places_hold: hold.is_some()
                    && !continuation
                    && request.hold_id.is_none()
                    && request.request_id == original.1,
                estimate,
                extension_check: extension_replay.map(|prior| ExtensionCheck {
                    now,
                    nanos: prior.estimate.nanos,
                }),
                run: live_run.clone(),
                paid_credits: Arc::default(),
                changed: changed.clone(),
            },
        });
        if !answer.placed(continuation) {
            let changed = changed.lock().unwrap().take();
            let live = live_run.lock().unwrap().take();
            let run_changed = changed.is_some()
                && live.map(|run| run.admission_id) != run_key.map(|(_, run)| run);
            if run_changed
                || changed == Some(Change::Price)
                || (moving.is_some() && changed.is_some())
            {
                // A card for the other run's question, for another login or for
                // another price answers no later one.
                let mut state = self.0.lock().unwrap();
                if continuation {
                    state.continuation_pending.remove(&original);
                } else {
                    state.forget_standing(&original);
                }
            }
            if let (Some(endpoint), Some(hold)) = (endpoint, &hold) {
                if releasable || (run_changed && self.left_behind(run_hold.as_ref(), hold)) {
                    self.give_back(endpoint, &hold.hold_id).await;
                }
            }
            // A changed placement needs its own verdict. The runner decides
            // whether to try again after this admission failed.
            return Attempt::Answered(changed.map_or(answer, |change| R::refused(change.into())));
        }
        let mut state = self.0.lock().unwrap();
        if continuation {
            state.continuation_pending.remove(&original);
        } else {
            state.forget_standing(&original);
        }
        if let Some(hold) = hold {
            // A question that names no hold gets the one under its request id.
            // An extension leaves the hold with the admission that placed it.
            let placed_by = |admission: &Key, kept: Option<&RunHold>| {
                if request.hold_id.is_none() {
                    owner.clone().filter(|_| request.request_id == admission.1)
                } else {
                    kept.filter(|kept| kept.hold.hold_id == hold.hold_id)
                        .and_then(|kept| kept.placed_by.clone())
                }
            };
            if let Some(run) = run_key {
                let kept = RunHold {
                    hold: hold.clone(),
                    placed_by: placed_by(&run, run_hold.as_ref()),
                    unannounced: false,
                };
                state.holds.insert(run, kept);
            }
            let previous = existing_hold.filter(|_| continuation);
            let kept = RunHold {
                placed_by: placed_by(&original, previous.as_ref()),
                hold: hold.clone(),
                unannounced: false,
            };
            state.holds.insert(original, kept);
        } else if let Some(found) = run_hold.filter(|run| moving.is_some() && run.unannounced) {
            // The extension got no answer, so this answer names no hold. The
            // moved run still needs the one of the run that it goes on from.
            let kept = RunHold {
                placed_by: None,
                ..found
            };
            state.holds.insert(original, kept);
        }
        Attempt::Answered(answer)
    }

    /// The Spending Tracker allowed `request`, which may be about a request id
    /// that is disputed.
    fn note_allowed(&self, principal: &str, request: &VerdictRequest, hold: Option<&str>) {
        if request.hold_id.is_none() {
            let placement = (principal.to_owned(), request.request_id.clone());
            let strict = request.strict_placement.is_some();
            self.0
                .lock()
                .unwrap()
                .disputes
                .allowed(&placement, hold, strict);
        }
    }

    /// The earlier answer to `request` is for other terms. Forget the question
    /// of `original`, but neither withdraw its card nor give a hold back: they
    /// belong to those terms.
    fn refuse_placement<R: AllocationReply>(
        &self,
        original: &Key,
        request: &VerdictRequest,
        for_live_run: bool,
        decision_id: String,
        continuation: bool,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        {
            let mut state = self.0.lock().unwrap();
            state.refused.remove(original);
            state.pending_cards.remove(original, &request.request_id);
            if continuation {
                state.continuation_pending.remove(original);
            } else {
                state.forget_standing(original);
            }
            state.dispute(
                (original.0.clone(), request.request_id.clone()),
                request.hold_id.clone(),
                for_live_run,
                crate::now_ms(),
            );
        }
        let refusal = placement_changed();
        Attempt::Answered(if continuation {
            allocate(Pass {
                decision_id,
                phase: Phase::Continue(ContinueAnswer::Refuse(ContinueRefusal::new(
                    refusal.code.as_str(),
                    json!(refusal.detail),
                ))),
            })
        } else {
            R::refused(refusal)
        })
    }

    /// Have paid work wait until the modules can check it safely.
    fn wait_for_update<R: AllocationReply>(
        &self,
        outdated: Outdated,
        continuation: bool,
        proposal: Proposal,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        let refusal = update_needed(outdated);
        if !continuation {
            return Attempt::Answered(R::refused(refusal));
        }
        let mut detail = refusal.detail;
        detail.insert("message".into(), json!(refusal.message));
        let mut hold = ContinueHold::new(refusal.code.as_str(), json!(detail));
        hold.until_ms = Some(crate::now_ms().saturating_add(UPDATE_RETRY_S * 1000));
        Attempt::Answered(allocate(Pass {
            decision_id: proposal.decision_id,
            phase: Phase::Continue(ContinueAnswer::Hold(hold)),
        }))
    }

    /// The question that looked for the run's hold was allowed. Its card is
    /// closed, and what it once refused says nothing about an open card.
    fn forget_recovery(&self, original: &Key, request_id: &str) {
        let mut state = self.0.lock().unwrap();
        let state = &mut *state;
        state.pending_cards.remove(original, request_id);
        let recovery = |prior: Option<&Standing>| prior.is_some_and(|prior| prior.recovery);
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

    /// The run ended while a move of it waited for the Spending Tracker, so
    /// nobody is left to go on with the hold.
    async fn refuse_ended_run<R: AllocationReply>(
        &self,
        original: &Key,
        endpoint: &transport::Endpoint,
        hold: &BudgetHold,
        ended: RunEnded,
    ) -> Attempt<R> {
        {
            let mut state = self.0.lock().unwrap();
            state.forget_standing(original);
            state.refused.remove(original);
        }
        if ended.left_behind {
            self.give_back(endpoint.clone(), &hold.hold_id).await;
        }
        Attempt::Answered(R::refused(Change::Run.into()))
    }
}
