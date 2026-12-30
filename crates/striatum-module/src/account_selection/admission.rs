//! Admission requests, preflight, and commit.
//! Keep advisory planning and durable replay/commit on the same request model.

use super::*;
use crate::routing_v1::budget::AllocationReply;
use cortexkit_role_routing::{cost::Cost, service_tier::ServiceTier};
use striatum_core::make_capacity_key;
use striatum_store::{AdmissionReplayRow, COST_RESTRICTION_MEMBER};

pub(crate) mod cost;
use cost::CostFact;
mod replay_cost;

/// Hash only admission identity, using a typed struct's fixed-order JSON encoding.
/// Each accepted request field is classified here:
/// - `provider`: in; selects the provider (normalized like selection).
/// - `model`: in; selects the model and its family.
/// - `affinity_model`: in; selects the affinity family, defaulting to `model`.
/// - `conversation_key`: in; selects the conversation's affinity.
/// - `caller.runner`: in as caller kind; Broca and plugins have different pin rules.
/// - `caller.harness`: out; descriptive runner metadata, not admission identity.
/// - `admission_id`: out; already the lookup key, namespaced by principal.
/// - `mode`: in; distinguishes admission, renewal and reassignment.
/// - `expected_pin`: in; identifies the pin/generation being renewed or reassigned.
/// - `initial_input_bytes`: out; advisory demand estimate may change on retry.
/// - `initial_input_estimated`: out; describes that advisory estimate.
/// - `model_decision_id`: out; provenance of model choice, not the chosen model.
/// - `cost`: in only when the request itself supplied a restriction.
/// - `candidates` (including `view_digest`, `accounts`, `account_id` and
///   `credential_id`): out; the runner's vault/roster view may change on retry.
/// - `requested_account` (`account_id`, `credential_id`): in as the effective
///   account reference; an explicit operator override changes the admission.
/// - `preferred_existing_account` (`account_id`, `credential_id`): in as the
///   effective reference; importing a local pin changes the requested affinity.
/// - `hold_wait_max_s`: out; advisory wait budget, not admission identity.
/// - `pool`: in when present; it decides which pool blocks apply. A body
///   without it hashes exactly as it did before the member existed.
/// - `service_tier`: in when present; changing the requested service tier is a
///   different admission. Omission preserves existing fingerprints.
/// - `warm_credential`: in when present; changing the first-admission hint
///   changes identity, while omission preserves existing fingerprints.
/// Unknown fields are ignored by parsing, so quota hints, digests and timestamps
/// outside this schema cannot change identity either.
///
/// Replay returns the stored decision even if its account vanished from the new
/// candidates. The runner's credential read handles it like any revoked credential.
/// This encoding was introduced before production enabled account serving
/// (`account_selection.enabled`). With that flag off, handlers refuse admissions;
/// the former shadow mode recorded hypothetical decisions but created no admission rows.
/// Thus production has no whole-request fingerprints to migrate. This relies on
/// serving never having been enabled, not on the 60 s reservation start window:
/// expired admission rows remain stored and would still use their old hash.
///
/// Model names are hashed in small letters although they are compared exactly
/// everywhere else: stored fingerprints were made that way, and a repeated
/// request must still match its own. `is_same_request` tells models apart that
/// differ in nothing but that.
pub(super) fn fingerprint(params: &AccountForParams) -> String {
    let hashed_name = |name: &str| name.trim().to_ascii_lowercase();
    #[derive(Serialize)]
    struct AdmissionIdentity<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        fork_of: Option<&'a ForkParams>,
        provider: String,
        model: String,
        affinity_model: String,
        conversation_key: &'a str,
        caller: CallerKind,
        mode: RequestMode,
        expected_pin: &'a Option<PinRef>,
        requested_account: Option<AccountRef>,
        preferred_existing_account: Option<AccountRef>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pool: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_conversation_key: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
        #[serde(skip_serializing_if = "Option::is_none")]
        warm_credential: Option<&'a str>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        head_turn: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        cost: Option<Cost>,
    }
    let identity = AdmissionIdentity {
        fork_of: params.fork_of.as_ref(),
        provider: normalize(&params.provider),
        model: hashed_name(&params.model),
        affinity_model: hashed_name(params.affinity_model()),
        conversation_key: &params.conversation_key,
        caller: params.caller_kind(),
        mode: params.mode,
        expected_pin: &params.expected_pin,
        requested_account: params
            .requested_account
            .as_ref()
            .and_then(AccountRefParams::to_ref),
        preferred_existing_account: params
            .preferred_existing_account
            .as_ref()
            .and_then(AccountRefParams::to_ref),
        pool: params.pool.as_deref(),
        parent_conversation_key: params.parent_conversation_key.as_deref(),
        service_tier: params.service_tier,
        warm_credential: params.warm_credential.as_deref(),
        head_turn: params.head_turn,
        cost: params.explicit_cost,
    };
    let encoded = serde_json::to_vec(&identity).expect("admission identity is serializable");
    hex(&Sha256::digest(&encoded))
}

// ---------------------------------------------------------------------------
// Stored rows as allocator inputs
// ---------------------------------------------------------------------------

fn conversation_affinity(row: &AccountAffinityRow, now_ms: i64) -> ConversationAffinity {
    ConversationAffinity {
        pin_id: row.pin_id.clone(),
        account_id: row.account_id.clone(),
        credential_id: row.credential_id.clone(),
        affinity_model: row.affinity_model.clone(),
        pin_generation: row.pin_generation,
        expires_at_ms: row.expires_at,
        lease_active: row.lease_valid_until.is_some_and(|until| until > now_ms),
    }
}

pub(super) fn admission_probe_owner(principal: &str, admission: &str) -> String {
    json!(["account_admission", principal, admission]).to_string()
}

/// Use the caller's explicit quota pool, or the known pool for this model route if mapped.
pub(super) fn request_pool(named: Option<&str>, provider: &str, model: &str) -> Option<String> {
    named.map(str::to_string).or_else(|| {
        striatum_core::quota_extract::antigravity_pool_for_capacity(&make_capacity_key(
            &normalize(provider),
            model,
        ))
        .map(str::to_string)
    })
}

/// A malformed pool name is refused with the member it came from named.
pub(super) fn invalid_pool(pool: Option<&str>) -> Option<OpReply> {
    let error = validate_pool_name(pool?).err()?;
    Some(OpReply::typed(
        "invalid_request",
        format!("`pool`: {error}"),
        json!({ "code": "invalid_request", "field": "pool" }),
    ))
}
/// The demand the allocator can charge to `roster`'s accounts. Each account's
/// admissions are read from its [`demand_floor`] on, so a decision never
/// loads history the allocator would ignore; admissions of accounts outside
/// the roster are never read, because the allocator only prices roster
/// accounts.
#[cfg(test)]
pub(super) fn load_demand(
    tx: &striatum_store::AccountTx<'_>,
    provider: &str,
    roster: Option<&Roster>,
    policy: &AllocatorPolicy,
    context: &striatum_core::accounts::AllocationContext,
    now: EpochMs,
) -> RouteStateResult<Vec<AdmissionDemand>> {
    demand_with(
        |provider, account, floor| tx.demand(provider, account, floor),
        provider,
        roster,
        roster,
        policy,
        context,
        now,
    )
}

/// [`load_demand`] over any source of `ACCOUNT_DEMAND_SQL` rows: SQL, or the
/// account state, which keeps the same rows in memory. `allocator_roster` is
/// the roster the allocator will score, whose quota readings may have been
/// set aside for a due probe.
pub(super) fn demand_with(
    mut read: impl FnMut(
        &str,
        &str,
        Option<i64>,
    ) -> RouteStateResult<Vec<striatum_store::AccountDemandRow>>,
    provider: &str,
    roster: Option<&Roster>,
    allocator_roster: Option<&Roster>,
    policy: &AllocatorPolicy,
    context: &striatum_core::accounts::AllocationContext,
    now: EpochMs,
) -> RouteStateResult<Vec<AdmissionDemand>> {
    // One read per account; a repeated account keeps its lowest floor.
    let mut floors: BTreeMap<&str, EpochMs> = BTreeMap::new();
    for view in roster.map_or(&[][..], |roster| &roster.accounts) {
        let scored = allocator_roster
            .and_then(|roster| {
                roster
                    .accounts
                    .iter()
                    .find(|scored| scored.account_id == view.account_id)
            })
            .unwrap_or(view);
        let floor = demand_floor(view, scored, policy, context, now);
        floors
            .entry(view.account_id.as_str())
            .and_modify(|kept| *kept = (*kept).min(floor))
            .or_insert(floor);
    }
    let mut demand = Vec::new();
    for (account_id, floor) in floors {
        demand.extend(
            read(provider, account_id, Some(floor))?
                .into_iter()
                .filter_map(|row| {
                    let state = match row.state.as_str() {
                        "reserved" => AdmissionState::Reserved,
                        "started" => AdmissionState::Started,
                        "released" => AdmissionState::Released,
                        "expired" => AdmissionState::Expired,
                        "finished" => AdmissionState::Finished,
                        _ => return None,
                    };
                    Some(AdmissionDemand {
                        account_id: row.account_id,
                        state,
                        committed_at_ms: row.committed_at,
                        request_bytes: row.request_bytes,
                    })
                }),
        );
    }
    Ok(demand)
}

/// The commit time an admission charged to `view` must be after to still
/// count in the allocator.
///
/// The allocator charges an account's non-released admissions committed
/// after its observation point less `reflection_lag_ms`: an older one is
/// already reflected in the reading. The observation point is the quota
/// reading's time, or, for an account it places on paid credits, the credit
/// reading's time, because it then sets the quota reading aside. Credit
/// placement needs `paid_credits` and a spendable credit reading; when both
/// hold, the earlier of the two times bounds the read. Whether the allocator
/// then actually enters credit mode isn't checked here: the earlier floor reads
/// every row either outcome can count. `scored` is the view the allocator
/// scores: when it carries no quota reading time, the work of the last hours
/// counts. Nothing before that counts for any account: a reading that old
/// scores nothing.
fn demand_floor(
    view: &AccountView,
    scored: &AccountView,
    policy: &AllocatorPolicy,
    context: &striatum_core::accounts::AllocationContext,
    now: EpochMs,
) -> EpochMs {
    let recent = now.saturating_sub(striatum_core::accounts::RECENT_WORK_MS);
    let read_at = |view: &AccountView| view.quota.as_ref()?.observed_at_ms;
    let credit = context
        .credits
        .get(&view.account_id)
        .filter(|credit| policy.paid_credits && credit.spendable);
    let observed_at = match credit {
        Some(credit) => read_at(scored).map(|at| at.min(credit.observed_at_ms)),
        None => read_at(view),
    };
    observed_at.map_or(recent, |at| {
        at.saturating_sub(policy.reflection_lag_ms).max(recent)
    })
}
fn load_exclusions(
    tx: &(impl BlockReads + ?Sized),
    principal: &str,
    admission_id: &str,
) -> RouteStateResult<Vec<PrincipalExclusion>> {
    Ok(tx
        .admission_exclusions(principal, admission_id)?
        .into_iter()
        .map(|row| PrincipalExclusion {
            principal: row.principal,
            credential_id: row.credential_id,
            runner_view_digest: row.runner_view_digest,
            roster_view_digest: row.roster_view_digest,
            recorded_at_ms: row.recorded_at,
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Decision records
// ---------------------------------------------------------------------------

fn family_name(family: ModelFamily) -> String {
    wire_str(&family)
}

fn refusal_code(code: RefusalCode) -> &'static str {
    match code {
        RefusalCode::AccountSelectionUnavailable => "account_selection_unavailable",
        RefusalCode::AccountSelectionUnsupported => "account_selection_unsupported",
        RefusalCode::AccountNotAuthorized => "account_not_authorized",
        RefusalCode::AccountReauthRequired => "auth_required",
        RefusalCode::AccountQuotaUnknown => "account_quota_unknown",
        RefusalCode::AccountPoolReserveLimited => "account_pool_reserve_limited",
        RefusalCode::AccountPoolExhausted => "account_pool_exhausted",
    }
}

/// `(outcome, code, account_id, credential_id)` for the decision log.
fn outcome_columns(decision: &Decision) -> (&'static str, String, Option<String>, Option<String>) {
    match &decision.outcome {
        Outcome::Admit(admission) => (
            "admit",
            wire_str(&admission.reason),
            Some(admission.account_id.clone()),
            Some(admission.credential_id.clone()),
        ),
        Outcome::Hold(hold) => (
            "hold",
            "account_hold".to_string(),
            Some(hold.account_id.clone()),
            Some(hold.credential_id.clone()),
        ),
        Outcome::Refuse(refusal) => ("refuse", refusal_code(refusal.code).to_string(), None, None),
    }
}

pub(super) struct RecordInput<'a> {
    pub(super) decision_id: &'a str,
    pub(super) mode: &'a str,
    pub(super) trigger: &'a str,
    pub(super) principal: &'a str,
    pub(super) admission_id: Option<&'a str>,
    pub(super) request_mode: Option<&'a str>,
    pub(super) decision: &'a Decision,
    pub(super) decision_json: Value,
    pub(super) context: Value,
    pub(super) now_ms: i64,
}

pub(super) fn decision_record(input: RecordInput<'_>) -> AccountDecisionRecord {
    let (outcome, code, account_id, credential_id) = outcome_columns(input.decision);
    let explanation = &input.decision.explanation;
    AccountDecisionRecord {
        decision_id: input.decision_id.to_string(),
        mode: input.mode.to_string(),
        trigger: input.trigger.to_string(),
        principal: input.principal.to_string(),
        admission_id: input.admission_id.map(str::to_owned),
        request_mode: input.request_mode.map(str::to_owned),
        provider: explanation.provider.clone(),
        model: explanation.model.clone(),
        family: family_name(explanation.family),
        outcome: outcome.to_string(),
        code,
        account_id,
        credential_id,
        policy_version: explanation.policy_version,
        decision_json: input.decision_json.to_string(),
        context_json: Some(input.context.to_string()),
        created_at: input.now_ms,
    }
}

/// Per-account exclusions as a refusal reports them: one entry per account
/// and reason, `{"account_id", "reason", ...}`, with a reserve exclusion split
/// into one entry per window it names (`"window": "seven_day"`). The share kept
/// for a person's own chats adds its `keep_free_percent`.
fn wire_exclusions(decision: &Decision) -> Vec<Value> {
    let mut out = Vec::new();
    for note in &decision.explanation.accounts {
        for reason in &note.exclusions {
            let Value::Object(mut fields) = wire(reason) else {
                continue;
            };
            if let Some(Value::Array(windows)) = fields.remove("windows") {
                for window in windows {
                    let mut entry = fields.clone();
                    entry.insert("account_id".into(), json!(note.account_id));
                    if let Some(kept) = note.keep_free_percent.filter(|_| window == "seven_day") {
                        entry.insert("keep_free_percent".into(), json!(kept));
                    }
                    entry.insert("window".into(), window);
                    out.push(Value::Object(entry));
                }
                continue;
            }
            fields.insert("account_id".into(), json!(note.account_id));
            out.push(Value::Object(fields));
        }
    }
    out
}

/// `wire_exclusions` plus the accounts a route fence closed. The allocator
/// skips those accounts without a note, so without this a refusal would not
/// explain them. Each has the time routing may try it again.
fn refusal_exclusions(
    decision: &Decision,
    route_fenced: &BTreeMap<String, i64>,
    roster: &RosterBuild,
    params: &AccountForParams,
) -> Vec<Value> {
    let mut out = wire_exclusions(decision);
    let skipped = roster
        .roster
        .iter()
        .flat_map(|roster| &roster.accounts)
        .filter(|view| {
            !decision
                .explanation
                .accounts
                .iter()
                .any(|note| note.account_id == view.account_id)
                && view.credentials.iter().any(|credential| {
                    params.offers_pair(&view.account_id, &credential.credential_id)
                })
        });
    for view in skipped {
        if let Some(until) = route_fenced.get(&view.account_id) {
            out.push(
                json!({"account_id": view.account_id, "reason": "route_fenced",
                "reset_at_ms": until}),
            );
        }
    }
    out
}

// ---------------------------------------------------------------------------
// route.account_for
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RequestMode {
    #[default]
    Admit,
    Renew,
    Reassign,
}

impl RequestMode {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            RequestMode::Admit => "admit",
            RequestMode::Renew => "renew",
            RequestMode::Reassign => "reassign",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct CallerParams {
    pub(super) runner: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct PinRef {
    pub(super) id: String,
    pub(super) generation: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct CandidateParams {
    pub(super) account_id: String,
    pub(super) credential_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct CandidatesParams {
    pub(super) view_digest: String,
    #[serde(default)]
    pub(super) accounts: Vec<CandidateParams>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct AccountRefParams {
    #[serde(default)]
    pub(super) account_id: Option<String>,
    #[serde(default)]
    pub(super) credential_id: Option<String>,
}

impl AccountRefParams {
    fn to_ref(&self) -> Option<AccountRef> {
        match (&self.account_id, &self.credential_id) {
            (Some(account_id), _) => Some(AccountRef::AccountId(account_id.clone())),
            (None, Some(credential_id)) => Some(AccountRef::CredentialId(credential_id.clone())),
            (None, None) => None,
        }
    }
}

/// The parameters `route.account_for` accepts. Field names are the wire
/// names, snake_case like the rest of the account-selection schema.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AccountForParams {
    #[serde(default)]
    pub(super) fork_of: Option<ForkParams>,
    #[serde(skip)]
    pub(super) continuation_input: Option<continuation::Inputs>,
    #[serde(default)]
    pub(super) head_turn: bool,
    #[serde(skip)]
    pub(crate) call: Option<call_log::AccountCall>,
    #[serde(skip)]
    pub(crate) budget: Option<crate::routing_v1::budget::Pass>,
    /// Accounts opened beyond their readings, after the ordinary evaluation of
    /// this request found none.
    #[serde(skip)]
    pub(crate) opened: saved_reset::Opened,
    /// Validated request input, kept apart from the rule inherited from storage.
    #[serde(skip)]
    explicit_cost: Option<Cost>,
    #[serde(skip)]
    pub(super) cost_restriction: Option<CostFact>,
    #[serde(skip)]
    derived_cost: Option<cost::DerivedCostSlot>,
    #[serde(skip)]
    named_decision_field: Option<&'static str>,
    #[serde(skip)]
    pub(crate) keyless: bool,
    /// Holds the resolved parent login across saved-reset retries when there
    /// is no call record to share it.
    #[serde(skip)]
    pub(super) fork_reset_login: Option<saved_reset::ForkLoginSlot>,
    /// The decision named by `model_decision_id`, as it was read for the whole
    /// request.
    #[serde(skip)]
    pub(crate) decision: RequestDecision,
    #[serde(skip)]
    pub(crate) media: Option<media_admission::Request>,
    #[serde(default)]
    pub(super) service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    #[serde(skip)]
    pub(super) service_tier_chosen: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    #[serde(skip)]
    pub(super) bound_tier: Option<BoundTier>,
    /// For a request that [keeps its login](Self::keeps_login): listed logins
    /// its own decision can never use (its account class, model reach or bound
    /// service tier rule them out), with the reason. Work on one of them is
    /// refused, never moved.
    #[serde(skip)]
    pub(super) unqualified_logins: BTreeMap<String, fork::Unqualified>,
    /// For a renewal: whether the run that it extends still runs.
    #[serde(skip)]
    pub(super) renewed_run: renewal::RenewedRun,
    /// Routing generated `admission_id` itself (a continuation's reservation),
    /// so no earlier admission can hold it and the writer skips its keyed
    /// existence check.
    #[serde(skip)]
    pub(super) admission_id_generated: bool,
    #[serde(default)]
    pub(super) parent_conversation_key: Option<String>,
    #[serde(default)]
    pub(super) hold_ok: Option<bool>,
    #[serde(default)]
    pub(super) request_input_tokens: Option<u64>,
    pub(super) provider: String,
    pub(super) model: String,
    #[serde(skip)]
    requested_model: Option<String>,
    #[serde(default)]
    pub(super) affinity_model: Option<String>,
    pub(super) conversation_key: String,
    pub(super) caller: CallerParams,
    pub(super) admission_id: String,
    #[serde(default)]
    pub(super) mode: RequestMode,
    #[serde(default)]
    expected_pin: Option<PinRef>,
    #[serde(default)]
    pub(super) initial_input_bytes: u64,
    #[serde(default)]
    pub(super) initial_input_estimated: bool,
    /// Identifies the selection whose stored payment class constrains this
    /// admission, regardless of later edits to the consumer's pay_per_token flag.
    #[serde(default)]
    pub(super) model_decision_id: Option<String>,
    /// Broca's caller-bearing requests name the same binding `decision_id`;
    /// it fills `model_decision_id` when that is absent. Not a serde alias:
    /// the v1 wrapper sends `model_decision_id` beside a continuation's own
    /// `decision_id`, and an alias would refuse that body as a duplicate.
    /// Keep the original value for the caller-bearing reply.
    #[serde(default)]
    pub(super) decision_id: Option<String>,
    #[serde(default)]
    pub(super) candidates: Option<CandidatesParams>,
    #[serde(default)]
    pub(super) requested_account: Option<AccountRefParams>,
    /// A plugin's one-time import of its existing local pin.
    #[serde(default)]
    pub(super) preferred_existing_account: Option<AccountRefParams>,
    #[serde(default)]
    warm_credential: Option<String>,
    #[serde(default)]
    pub(super) hold_wait_max_s: Option<u64>,
    /// The quota pool the requested model draws on, as the runner names it;
    /// absent means the account is one pool.
    #[serde(default)]
    pub(super) pool: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ForkParams {
    pub(super) admission_id: String,
}

impl AccountForParams {
    fn requires_covered_allowance(&self) -> bool {
        // A no-charge spare uses the same allowance evidence as covered-only
        // work without changing the caller's saved cost rule for the pin.
        self.cost_restriction.is_some() || self.decision.panel_spare_nonpayable()
    }

    pub(super) fn search_source(&self) -> Option<&striatum_store::KeySearchSource> {
        self.budget.as_ref()?.search_allocation()?.source()
    }

    pub(crate) fn set_hold_wait_max_s(&mut self, seconds: u64) {
        self.hold_wait_max_s = Some(seconds);
    }

    pub(crate) fn set_named_decision(&mut self, decision: &RequestDecision) {
        self.decision = decision.clone();
        self.cost_restriction = self.explicit_cost.map(CostFact::explicit).or_else(|| {
            let id = self.model_decision_id.as_deref()?;
            let rule = decision.if_read()?.facts().cost_restriction?;
            Some(CostFact::inherited(id, rule))
        });
    }

    pub(super) fn recorded_decision_json(&self, decision: &Decision) -> Value {
        let mut value = wire(decision);
        if let (Some(_), Some(fact)) = (decision.admission(), &self.cost_restriction) {
            value[COST_RESTRICTION_MEMBER] = json!(fact);
        }
        if let Some(agent) = self
            .call
            .as_ref()
            .and_then(|call| call.spending_attribution.attributed_agent.as_ref())
        {
            value["attributed_agent"] = json!(agent);
        }
        value
    }

    /// A fork runs on its parent's login and a renewal on the login its work
    /// already uses. Neither is placed anywhere else.
    pub(super) fn keeps_login(&self) -> bool {
        self.fork_of.is_some() || self.extends_running_work()
    }

    pub(super) fn may_not_pay(&self) -> bool {
        self.requires_covered_allowance() || self.decision.project_nonpayable()
    }

    /// Affinity is a placement preference; only a caller's pin bars a move.
    #[allow(dead_code)]
    pub(super) fn may_search_spending_keys(&self) -> bool {
        self.mode == RequestMode::Admit
            && !self.keeps_login()
            && !self.admission_id_generated
            && self.media.is_none()
            && self.requested_account.is_none()
            && !self.may_not_pay()
    }

    /// A renewal, unless its run is known to be over.
    pub(super) fn extends_running_work(&self) -> bool {
        self.mode == RequestMode::Renew
            && !matches!(self.renewed_run, renewal::RenewedRun::Over { .. })
    }

    /// The request moves a run in the middle of its work to another login.
    pub(super) fn moves_a_run(&self) -> bool {
        // Only a continuation gets its admission id from routing.
        self.admission_id_generated
    }

    /// The percent of each account's week that a person keeps from this work,
    /// as the settings are now, not as they were when the model was chosen. A
    /// renewal starts nothing, so nothing is kept from it.
    pub(super) fn keep_free_percent(&self, classes: Option<&ClassContext>) -> f64 {
        let respects = self.mode != RequestMode::Renew
            && self
                .decision
                .if_read()
                .is_some_and(|decision| decision.facts().respects_keep_free);
        classes.filter(|_| respects).map_or(0.0, |classes| {
            classes
                .config
                .pricing()
                .keep_free_percent(&normalize(&self.provider))
        })
    }

    /// The accounts that this request can be placed on: the runner's list, or
    /// the pin's own login alone for a renewal whose run is over.
    pub(super) fn offered(&self) -> Option<&CandidatesParams> {
        match &self.renewed_run {
            renewal::RenewedRun::Over { own: Some(own) } => Some(own),
            _ => self.candidates.as_ref(),
        }
    }

    pub(crate) fn scope_fork_parent(&mut self, key: impl FnOnce(&str) -> String) {
        if let Some(parent) = &mut self.fork_of {
            parent.admission_id = key(&parent.admission_id);
        }
    }
    pub(crate) fn from_v1(
        request: &cortexkit_role_routing::account::AccountForRequest,
        admission_key: String,
        runner: String,
        hold_wait_max_s: u64,
        extras: &Value,
    ) -> Result<Self, OpReply> {
        // Only the legacy-only optional extensions need decoding. The public
        // request has already been parsed and validated by the v1 contract.
        let optional = |name: &str| extras.get(name).cloned().unwrap_or(Value::Null);
        let parsed = Self {
            fork_of: serde_json::from_value(optional("fork_of"))
                .map_err(|e| invalid(e.to_string()))?,
            continuation_input: None,
            head_turn: request.head_turn,
            call: None,
            budget: None,
            opened: Default::default(),
            explicit_cost: request.cost,
            cost_restriction: None,
            derived_cost: None,
            named_decision_field: request.decision_id.as_ref().map(|_| "decision_id"),
            keyless: false,
            fork_reset_login: None,
            decision: RequestDecision::default(),
            media: None,
            service_tier: request.service_tier,
            service_tier_chosen: None,
            bound_tier: None,
            unqualified_logins: BTreeMap::new(),
            renewed_run: Default::default(),
            admission_id_generated: false,
            parent_conversation_key: serde_json::from_value(optional("parent_conversation_key"))
                .map_err(|e| invalid(e.to_string()))?,
            hold_ok: serde_json::from_value(optional("hold_ok"))
                .map_err(|e| invalid(e.to_string()))?,
            request_input_tokens: serde_json::from_value(optional("request_input_tokens"))
                .map_err(|e| invalid(e.to_string()))?,
            provider: request.provider.clone(),
            model: request.model.clone(),
            requested_model: None,
            affinity_model: request.affinity_model.clone(),
            conversation_key: request.conversation_key.clone(),
            caller: CallerParams { runner },
            admission_id: admission_key,
            mode: match request.mode().as_str() {
                "renew" => RequestMode::Renew,
                "reassign" => RequestMode::Reassign,
                _ => RequestMode::Admit,
            },
            expected_pin: request.expected_pin.as_ref().map(|pin| PinRef {
                id: pin.id.clone(),
                generation: pin.generation,
            }),
            initial_input_bytes: request.initial_input_bytes.unwrap_or(0),
            initial_input_estimated: request.initial_input_estimated.unwrap_or(false),
            model_decision_id: request.decision_id.clone(),
            decision_id: None,
            candidates: request
                .candidates
                .as_ref()
                .map(|candidates| CandidatesParams {
                    view_digest: candidates.view_digest.clone(),
                    accounts: candidates
                        .accounts
                        .iter()
                        .map(|account| CandidateParams {
                            account_id: account.account_id.clone(),
                            credential_id: account.credential_id.clone(),
                        })
                        .collect(),
                }),
            requested_account: request
                .requested_account
                .as_ref()
                .map(|account| AccountRefParams {
                    account_id: account.account_id.clone(),
                    credential_id: account.credential_id.clone(),
                }),
            preferred_existing_account: None,
            warm_credential: request.warm_credential.clone(),
            hold_wait_max_s: Some(hold_wait_max_s),
            pool: serde_json::from_value(optional("pool")).map_err(|e| invalid(e.to_string()))?,
        };
        parsed.validate()?;
        Ok(parsed)
    }

    fn validate(&self) -> Result<(), OpReply> {
        if let Some(parent) = &self.fork_of {
            if self.mode != RequestMode::Admit
                || parent.admission_id.trim().is_empty()
                || self.requested_account.is_some()
                || self.warm_credential.is_some()
                || self.parent_conversation_key.is_some()
                || self.candidates.is_some()
            {
                return Err(fork_invalid());
            }
        }
        if self.admission_id.trim().is_empty() {
            return Err(because(
                "admission_id_required",
                invalid("`admission_id` is required and must not be empty"),
            ));
        }
        if self.conversation_key.trim().is_empty() {
            return Err(because(
                "conversation_key_required",
                invalid("`conversation_key` must not be empty"),
            ));
        }
        if self.provider.trim().is_empty() || self.model.trim().is_empty() {
            return Err(because(
                "provider_model_required",
                invalid("`provider` and `model` must not be empty"),
            ));
        }
        if let Some(reply) = invalid_pool(self.pool.as_deref()) {
            return Err(because("pool_name", reply));
        }
        if self.mode != RequestMode::Admit && self.expected_pin.is_none() {
            checking("expected_pin_required");
            return Err(invalid(format!(
                "mode `{}` requires `expected_pin` as {{id, generation}}",
                self.mode.as_str()
            )));
        }
        Ok(())
    }

    pub(super) fn caller_kind(&self) -> CallerKind {
        if self
            .caller
            .runner
            .eq_ignore_ascii_case(crate::legacy_wire::BROCA)
        {
            CallerKind::Broca
        } else {
            CallerKind::Plugin
        }
    }

    pub(super) fn affinity_model(&self) -> &str {
        self.affinity_model.as_deref().unwrap_or(&self.model)
    }

    /// Bring the model names into the catalog's spelling, which every stored
    /// row and every published block uses. All lookups after it are exact.
    pub(super) fn use_catalog_spelling(&mut self, classes: Option<&ClassContext>) {
        if self.requested_model.is_none() {
            self.requested_model = Some(self.model.clone());
        }
        let provider = normalize(&self.provider);
        for name in std::iter::once(&mut self.model).chain(&mut self.affinity_model) {
            *name = classes
                .map_or(name.trim(), |classes| {
                    classes.catalog_spelling(&provider, name)
                })
                .to_owned();
        }
    }

    pub(super) fn pin_to_renew(&self) -> Option<(&str, u64)> {
        let pin = self.expected_pin.as_ref()?;
        (self.mode == RequestMode::Renew).then_some((pin.id.as_str(), pin.generation))
    }

    pub(super) fn offers_pair(&self, account: &str, credential: &str) -> bool {
        self.offered().is_none_or(|candidates| {
            candidates.accounts.iter().any(|candidate| {
                candidate.account_id == account && candidate.credential_id == credential
            })
        })
    }

    /// The allocator's request. `import_allowed` is true only when routing
    /// holds no affinity for this conversation, the one time an import hint
    /// may be considered.
    pub(super) fn request(&self, principal: &str, import_allowed: bool) -> AccountRequest {
        AccountRequest {
            principal: principal.to_string(),
            provider: self.provider.clone(),
            model: self.model.clone(),
            affinity_model: self.affinity_model().to_string(),
            conversation_key: self.conversation_key.clone(),
            // Broca falls back to `broca:<run_id>` when a direct caller sent no
            // conversation key; such a run has no affinity across sends.
            conversation_key_source: if self
                .conversation_key
                .starts_with(crate::legacy_wire::BROCA_RUN_KEY_PREFIX)
            {
                ConversationKeySource::BrocaRunFallback
            } else {
                ConversationKeySource::Caller
            },
            caller: self.caller_kind(),
            // A model other than the affinity model was reached through
            // internal safety recovery, which is not direct work.
            via_safety_recovery: self.model != self.affinity_model(),
            initial_input_bytes: self.initial_input_bytes,
            initial_input_estimated: self.initial_input_estimated,
            candidates: self.candidates.as_ref().map(|candidates| RunnerCandidates {
                view_digest: candidates.view_digest.clone(),
                accounts: candidates
                    .accounts
                    .iter()
                    .map(|candidate| CandidateRef {
                        account_id: candidate.account_id.clone(),
                        credential_id: candidate.credential_id.clone(),
                    })
                    .collect(),
            }),
            requested_account: self
                .requested_account
                .as_ref()
                .and_then(AccountRefParams::to_ref),
            preferred_existing_account: if import_allowed {
                self.preferred_existing_account
                    .as_ref()
                    .and_then(AccountRefParams::to_ref)
                    // An explicit pin remains routing policy, not a warming
                    // preference. Both one-time hints use the allocator's
                    // import checks rather than pretending to be a live pin.
                    .or_else(|| {
                        (self.mode == RequestMode::Admit && self.requested_account.is_none())
                            .then(|| self.warm_credential.clone().map(AccountRef::CredentialId))
                            .flatten()
                    })
            } else {
                None
            },
            hold_wait_max_s: self.hold_wait_max_s.unwrap_or(DEFAULT_HOLD_WAIT_S),
            pool: request_pool(self.pool.as_deref(), &self.provider, &self.model),
        }
    }
}

pub(crate) fn parse_account_for(params: &Value) -> Result<AccountForParams, OpReply> {
    let explicit_cost = cost::caller_cost(params, &crate::routing_v1::describe::capabilities())
        .map_err(|refusal| {
            admission_error(crate::routing_v1::accounts::AdmissionError::Refusal(
                refusal,
            ))
        })?;
    if !params["card"].is_null() && crate::routing_v1::accounts::requested_card(params).is_none() {
        return Err(OpReply::typed(
            "invalid_request",
            "card must be never",
            json!({"field":"card"}),
        ));
    }
    let mut parsed: AccountForParams = serde_json::from_value(params.clone())
        .map_err(|error| invalid(format!("invalid route.account_for params: {error}")))?;
    parsed.explicit_cost = explicit_cost;
    parsed.named_decision_field = if parsed.model_decision_id.is_some() {
        Some("model_decision_id")
    } else {
        parsed.decision_id.as_ref().map(|_| "decision_id")
    };
    if parsed.model_decision_id.is_none() {
        parsed.model_decision_id = parsed.decision_id.clone();
    }
    parsed.validate()?;
    Ok(parsed)
}

fn fork_invalid() -> OpReply {
    OpReply::typed(
        "invalid_request",
        "fork_of must name an earlier granted admission for this principal and provider",
        json!({"field":"fork_of"}),
    )
}

pub(super) fn resolve_candidate_accounts(parsed: &mut AccountForParams, classes: &ClassContext) {
    let seats = &classes.credentials.seat_accounts;
    for candidate in parsed
        .candidates
        .iter_mut()
        .flat_map(|candidates| &mut candidates.accounts)
    {
        if let Some(account) = classes
            .quota
            .carried_account(&candidate.credential_id, &candidate.account_id)
        {
            candidate.account_id = account.to_owned();
        }
        candidate.account_id =
            seats.incoming_one(&candidate.account_id, Some(&candidate.credential_id));
    }
    if let Some(requested) = &mut parsed.requested_account {
        if let Some(account) = &requested.account_id {
            requested.account_id =
                Some(seats.incoming_one(account, requested.credential_id.as_deref()));
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn account_for(
    params: &Value,
    principal: &str,
    ctx: &Ctx<'_>,
    call: Option<call_log::AccountCall>,
    budget: Option<crate::routing_v1::budget::Pass>,
    limits: Option<&crate::routing_v1::resolved_limits::CallerBearingLimits>,
    decision: &RequestDecision,
    choice: Option<&cortexkit_role_routing::errors::SpendingChoice>,
) -> OpReply {
    account_for_with_restriction(
        params, principal, ctx, call, budget, limits, decision, None, choice,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn account_for_with_restriction(
    params: &Value,
    principal: &str,
    ctx: &Ctx<'_>,
    call: Option<call_log::AccountCall>,
    budget: Option<crate::routing_v1::budget::Pass>,
    limits: Option<&crate::routing_v1::resolved_limits::CallerBearingLimits>,
    decision: &RequestDecision,
    inherited_cost: Option<CostFact>,
    choice: Option<&cortexkit_role_routing::errors::SpendingChoice>,
) -> OpReply {
    checking("account_for_parse");
    let mut parsed = match parse_account_for(params) {
        Ok(parsed) => parsed,
        Err(reply) => return reply,
    };
    parsed.call = call;
    parsed.set_named_decision(decision);
    if let Some(inherited) = inherited_cost {
        parsed.cost_restriction.get_or_insert(inherited);
    }
    parsed.track_derived_cost(Default::default);
    parsed.budget = budget;
    let (parsed_call, parsed_budget) = (parsed.call.clone(), parsed.budget.clone());
    let fork_reset_login =
        (parsed_call.is_none() && parsed.fork_of.is_some()).then(std::sync::Arc::default);
    parsed.fork_reset_login.clone_from(&fork_reset_login);
    // Legacy callers keep their context; admission sets this request's probe
    // owner on its own copy.
    let own_ctx = || Ctx {
        store: ctx.store,
        accounts: ctx.accounts,
        flags: ctx.flags.clone(),
        policy: ctx.policy,
        now_ms: ctx.now_ms,
        classes: ctx.classes.clone(),
    };
    let admission_id = parsed.admission_id.clone();
    let mode = parsed.mode;
    // The raw body cannot recover a rule inherited from a stored decision.
    let cost_restriction = parsed.cost_restriction.clone();
    let derived_cost = parsed.derived_cost.clone();
    let repeat = |opened: saved_reset::Opened| {
        let mut again = parse_account_for(params)?;
        again.call.clone_from(&parsed_call);
        again.budget.clone_from(&parsed_budget);
        again.decision = decision.clone();
        again.cost_restriction.clone_from(&cost_restriction);
        again.derived_cost.clone_from(&derived_cost);
        again.recover_derived_cost();
        again.fork_reset_login.clone_from(&fork_reset_login);
        again.opened = opened;
        Ok::<_, OpReply>(again)
    };
    let search_probe = parsed
        .budget
        .as_ref()
        .is_some_and(|pass| pass.is_key_search_probe());
    let reply = account_for_parsed(parsed, principal, own_ctx(), None, limits, choice);
    let reply = saved_reset::instead_of(
        reply.outcome(),
        |refusal| {
            !search_probe && choice.is_none() && refusal.code().is_some_and(saved_reset::concerns)
        },
        || {
            ctx.classes
                .as_ref()
                .is_some_and(|classes| classes.quota.saved_resets.can_help())
        },
        |opened| {
            repeat(opened).map_or(saved_reset::Next::Refuse, |again| {
                saved_reset::after_refusal(again, ctx)
            })
        },
        |opened| {
            account_for_parsed(repeat(opened)?, principal, own_ctx(), None, limits, None).outcome()
        },
        |retry_at_ms| saved_reset::wait_reply(retry_at_ms, ctx.now_ms),
    )
    .unwrap_or_else(|refusal| refusal);
    match (limits, reply) {
        (Some(_), OpReply::Result(result)) => crate::routing_v1::accounts::caller_bearing_answer(
            &result,
            &admission_id,
            cortexkit_role_routing::account::AccountMode::parse(mode.as_str()),
        )
        .map(OpReply::Result)
        .unwrap_or_else(|refusal| {
            admission_error(crate::routing_v1::accounts::AdmissionError::Refusal(
                refusal,
            ))
        }),
        (_, reply) => reply,
    }
}

/// Takes the request's context by value: it was built for this one request,
/// so setting the probe owner in place avoids copying the whole class context
/// (and losing the lazily built indexes a copy starts without).
pub(crate) fn account_for_parsed(
    mut parsed: AccountForParams,
    principal: &str,
    mut ctx: Ctx<'_>,
    finish: Option<crate::routing_v1::accounts::AdmissionRecord>,
    limits: Option<&crate::routing_v1::resolved_limits::CallerBearingLimits>,
    choice: Option<&cortexkit_role_routing::errors::SpendingChoice>,
) -> OpReply {
    if let Some(call) = &parsed.call {
        call.clear_fork_reset_login();
    }
    if let Some(slot) = &parsed.fork_reset_login {
        *slot.lock().unwrap() = None;
    }
    if !ctx.flags.enabled {
        match parsed.decision.get() {
            Ok(_) if parsed.decision.project_nonpayable() => return project_payment_unservable(),
            Err(error) => return store_error(error),
            Ok(_) => {}
        }
        return OpReply::typed(
            DISABLED_CODE,
            format!(
                "{ACCOUNT_FOR_OP} is not served: account selection is disabled in routing policy"
            ),
            json!({ "code": DISABLED_CODE }),
        );
    }
    let provider = normalize(&parsed.provider);
    if let Some(classes) = &mut ctx.classes {
        classes.probe_owner = parsed.model_decision_id.clone();
    }
    let ctx = &ctx;
    let mut request_fingerprint = fingerprint(&parsed);
    if let Some(source) = parsed.search_source() {
        request_fingerprint = format!(
            "other_key:{}:{request_fingerprint}",
            serde_json::json!([source.admission_id, source.limited_keys])
        );
    }
    parsed.use_catalog_spelling(ctx.classes.as_ref());
    // A caller can retry with the old spelling after its credential has
    // refreshed. Keep its original fingerprint for exact replays.
    // Runners name a seat by the vault's workspace id and the seat's
    // credential. Each pair names routing's seat key for that sign-in.
    if let Some(classes) = &ctx.classes {
        resolve_candidate_accounts(&mut parsed, classes);
    }
    if let Some(source) = parsed.search_source().cloned() {
        super::other_key::constrain(&mut parsed, &source);
    }
    checking("admission_replay");
    let admission_id = parsed.admission_id.clone();
    let decision_id = parsed.decision_id.clone();
    let model = parsed.model.clone();
    let at_dispatch = parsed
        .budget
        .as_ref()
        .is_some_and(|pass| pass.at_choice_dispatch());
    let search_probe = parsed
        .budget
        .as_ref()
        .is_some_and(|pass| pass.is_key_search_probe());
    // An admission the published state holds open replays at once. Any other
    // id goes on: the writer command checks it against SQL by key before
    // allocating, and a refusal before the writer checks it here, so a closed
    // admission always replays its stored answer.
    let replay_request = replay_cost::ReplayRequest::of(&parsed);
    if !at_dispatch {
        match crate::account_state::open_preflight_replay(
            ctx.store,
            principal,
            &admission_id,
            ctx.now_ms,
        ) {
            Ok(Some(row)) => {
                if let Some(pass) = parsed
                    .budget
                    .as_ref()
                    .filter(|pass| pass.is_choice_commit())
                {
                    pass.mark_replay();
                }
                return replay_command(
                    ctx,
                    principal,
                    ReplaySource::Known(row),
                    &model,
                    request_fingerprint,
                    finish,
                    decision_id,
                    replay_request,
                );
            }
            Ok(None) => {}
            Err(error) => return store_error(error),
        }
    }
    let local_probe = choice.filter(|_| parsed.budget.is_none()).map(|_| {
        let pass = crate::routing_v1::budget::Pass::choice_probe();
        parsed.budget = Some(pass.clone());
        pass
    });
    let mut finish = finish;
    let media_renewal =
        (parsed.media.is_some() && parsed.pin_to_renew().is_some()).then(|| parsed.clone());
    let mut prepared_reset = None;
    let budget_refusal = parsed.budget.as_ref().and_then(|pass| {
        finish
            .is_none()
            .then(|| pass.admission_body(&request_fingerprint))
            .flatten()
            .or_else(|| pass.retry_approval())
    });
    let attempt = match budget_refusal {
        Some(refusal) => Err(admission_error(
            crate::routing_v1::accounts::AdmissionError::Refusal(refusal),
        )),
        None => prepare_and_admit(
            parsed,
            principal,
            ctx,
            provider,
            request_fingerprint.clone(),
            &mut finish,
            limits,
            &mut prepared_reset,
            true,
        ),
    };
    if local_probe.as_ref().is_some_and(|pass| pass.has_proposal()) {
        return replay_command(
            ctx,
            principal,
            ReplaySource::Choice {
                admission_id,
                choice: choice.expect("local choice probe").clone(),
            },
            &model,
            request_fingerprint,
            finish,
            decision_id,
            replay_request,
        );
    }
    match attempt {
        Ok(reply) => reply,
        Err(refusal) if at_dispatch => refusal,
        Err(refusal) => {
            match crate::account_state::closed_admission(ctx.store, principal, &admission_id) {
                Ok(Some(row)) => replay_command(
                    ctx,
                    principal,
                    ReplaySource::Known(row),
                    &model,
                    request_fingerprint,
                    finish,
                    decision_id,
                    replay_request,
                ),
                Ok(None) => {
                    // Preparation can refuse without reaching allocation. A
                    // media pin still has to pass the writer's authorization
                    // before a credential or tier refusal can describe it.
                    if let Some(params) = media_renewal {
                        if let Some(reply) = media_admission::check_renewal_before_refusing(
                            ctx.store, principal, params, None,
                        ) {
                            return reply;
                        }
                    }
                    match prepared_reset.filter(|_| !search_probe) {
                        Some(prepared) => prepared.reset.attach(
                            refusal,
                            &prepared.params,
                            ctx.classes.as_ref(),
                            &ctx.classes.as_ref().map_or_else(
                                || ctx.policy.clone(),
                                |classes| {
                                    seated_policy(classes, &normalize(&prepared.params.provider))
                                },
                            ),
                            None,
                            None,
                            None,
                            None,
                            |_, _| true,
                        ),
                        None => refusal,
                    }
                }
                Err(error) => store_error(error),
            }
        }
    }
}

enum ReplaySource {
    Known(AdmissionReplayRow),
    Choice {
        admission_id: String,
        choice: cortexkit_role_routing::errors::SpendingChoice,
    },
}

/// A closed admission is immutable. Check any other admission by key in the
/// writer so this sees every preceding grant, even one in the same batch.
#[allow(clippy::too_many_arguments)]
fn replay_command(
    ctx: &Ctx<'_>,
    principal: &str,
    source: ReplaySource,
    model: &str,
    request_fingerprint: String,
    finish: Option<crate::routing_v1::accounts::AdmissionRecord>,
    decision_id: Option<String>,
    replay_request: replay_cost::ReplayRequest,
) -> OpReply {
    let principal = principal.to_owned();
    let now = ctx.now_ms;
    let (observed_match, model) = match &source {
        ReplaySource::Known(row) => (
            Some(is_same_request(
                &row.row,
                &request_fingerprint,
                model,
                ctx.classes.as_ref(),
            )),
            None,
        ),
        ReplaySource::Choice { .. } => (None, Some(model.to_owned())),
    };
    let classes = if finish.is_some() || model.is_some() {
        ctx.classes.clone()
    } else {
        None
    };
    crate::account_writer::execute_with_error(
        ctx.store,
        striatum_store::AccountCommandKind::Replay,
        move |tx| {
            let row = match &source {
                ReplaySource::Known(row)
                    if matches!(row.row.state.as_str(), "released" | "finished") =>
                {
                    row.clone()
                }
                ReplaySource::Known(row) => tx
                    .admission_for_replay(&principal, &row.row.admission_id)?
                    .ok_or_else(|| RouteStateStoreError::other("admission disappeared; retry"))?,
                ReplaySource::Choice {
                    admission_id,
                    choice,
                } => {
                    let Some(row) = tx.admission_for_replay(&principal, admission_id)? else {
                        return Ok(admission_error(
                            crate::routing_v1::accounts::AdmissionError::Refusal(
                                crate::routing_v1::spending_choice::retry(choice),
                            ),
                        ));
                    };
                    row
                }
            };
            let same_request = observed_match.unwrap_or_else(|| {
                is_same_request(
                    &row.row,
                    &request_fingerprint,
                    model.as_deref().expect("model for choice replay"),
                    classes.as_ref(),
                )
            });
            let (reply, replayed_move) =
                replay(tx, &principal, row, same_request, &replay_request, now)?;
            let reply = finish_reply(tx, reply, finish.as_ref(), now, classes.as_ref())?;
            Ok(echo_requested_decision(
                reply,
                decision_id.as_deref(),
                replayed_move,
            ))
        },
    )
    .unwrap_or_else(admission_error)
}

pub(super) fn admission_error(error: crate::routing_v1::accounts::AdmissionError) -> OpReply {
    match error {
        crate::routing_v1::accounts::AdmissionError::Store(error) if error.text == STALE_VAULT_ACCOUNT => {
            OpReply::typed("account_selection_unavailable", "The vault account identity changed while routing prepared this admission; retry shortly.",
                json!({"reason": STALE_VAULT_ACCOUNT, "retry_after_s": 1}))
        }
        crate::routing_v1::accounts::AdmissionError::Store(error) => store_error(error),
        crate::routing_v1::accounts::AdmissionError::Preview(reply) => reply,
        crate::routing_v1::accounts::AdmissionError::Refusal(refusal) => {
            <OpReply as crate::routing_v1::budget::AllocationReply>::refused(refusal)
        }
        crate::routing_v1::accounts::AdmissionError::Replay(answer) => OpReply::Result(answer),
        crate::routing_v1::accounts::AdmissionError::Budget => OpReply::typed(
            "account_selection_unavailable",
            "The paid login must be checked before it can be admitted.",
            json!({}),
        ),
    }
}

const STALE_VAULT_ACCOUNT: &str = "vault_account_rekeyed";

pub(crate) fn needs_rekey_retry(reply: &OpReply) -> bool {
    matches!(reply, OpReply::Error { code, detail: Some(detail), .. }
        if code == "account_selection_unavailable" && detail["reason"] == STALE_VAULT_ACCOUNT)
}

fn retired_model_refusal(provider: &str, model: &str) -> OpReply {
    OpReply::typed(
        "account_unservable",
        format!(
            "{} is deprecated upstream",
            make_capacity_key(provider, model)
        ),
        json!({"reason":striatum_core::REASON_DEPRECATED_UPSTREAM}),
    )
}

/// A level other than Standard can't be judged before routing has read what the
/// models, the plans and the runner offer. Taking "not read" for "not offered"
/// would end work for good that only has to wait a moment after a start.
pub(super) fn refuse_unread_tier_inputs(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
    tier: Option<&str>,
) -> Result<(), OpReply> {
    check_tier_inputs(parsed, ctx.classes.as_ref(), ctx.now_ms, tier)
}

pub(super) fn check_tier_inputs(
    parsed: &AccountForParams,
    classes: Option<&ClassContext>,
    now_ms: i64,
    tier: Option<&str>,
) -> Result<(), OpReply> {
    let unobserved = tier.filter(|tier| *tier != "standard").and_then(|_| {
        classes.and_then(|classes| {
            crate::service_tiers::unobserved_account_input(&classes.credentials).or_else(|| {
                crate::routing_v1::runners::tier_view_unknown(
                    &classes.credentials,
                    &parsed.caller.runner,
                    now_ms,
                )
                .then_some("routing just started and hasn't read the runner's service tiers yet")
            })
        })
    });
    let Some(reason) = unobserved else {
        return Ok(());
    };
    Err(because(
        "service_tier_input_unobserved",
        OpReply::typed(
            "account_selection_unavailable",
            "Routing has just started and hasn't yet loaded what it needs to judge this service tier. Retry in 3 seconds; a bound decision keeps its tier.",
            service_tier_refusal_detail(parsed, reason, Some(3_000)),
        ),
    ))
}

/// Prepare the roster and run the admission command. `Err` is a refusal made
/// before the writer, which the caller must check against a closed admission
/// of the same id before answering.
fn prepare_and_admit(
    mut parsed: AccountForParams,
    principal: &str,
    ctx: &Ctx<'_>,
    provider: String,
    request_fingerprint: String,
    finish: &mut Option<crate::routing_v1::accounts::AdmissionRecord>,
    limits: Option<&crate::routing_v1::resolved_limits::CallerBearingLimits>,
    prepared_reset: &mut Option<PreparationReset>,
    retry_ended_run: bool,
) -> Result<OpReply, OpReply> {
    let published = crate::account_state::published(ctx.store, ctx.now_ms).map_err(store_error)?;
    // A media renewal can name a live grant that is not the current pin.
    // Only the writer can identify that grant and check its deadlines.
    if parsed.depends_on_expected_pin()
        && !(parsed.media.is_some() && parsed.pin_to_renew().is_some())
    {
        let affinity = published.conversation_affinity(principal, &provider, |salt| {
            conversation_hash(salt, principal, &parsed.conversation_key)
        });
        let displaced = renewal::displaced(&parsed, affinity.as_ref(), |current, pin| {
            published.live_admission_on_older_pin(current, pin)
        })
        .map_err(store_error)?;
        let pin = parsed.verified_pin(
            displaced
                .as_ref()
                .and_then(|plan| plan.off_pin.as_ref())
                .or(affinity.as_ref()),
            ctx.now_ms,
        )?;
        let source = CostFact::from_pin(pin).map_err(store_error)?;
        parsed.cost_restriction = parsed.with_derived_cost(source)?;
        parsed.remember_derived_cost();
        if let Some(plan) = &displaced {
            parsed.renewed_run = renewal::attached_run(plan);
        }
    }
    if let Some(refusal) = parsed
        .keyless_refusal()
        .filter(|_| parsed.fork_of.is_none())
    {
        return Err(refusal);
    }
    if parsed.mode == RequestMode::Renew && parsed.renewed_run.running().is_none() {
        parsed.renewed_run = renewal::renewed_run(&parsed, principal, ctx, &provider, &published);
    }
    if let Some(pass) = &parsed.budget {
        let run = if parsed.mode == RequestMode::Reassign {
            parsed.expected_pin.as_ref().and_then(|pin| {
                published
                    .run_on_pin(principal, &provider, (&pin.id, pin.generation), |salt| {
                        conversation_hash(salt, principal, &parsed.conversation_key)
                    })?
                    .running
            })
        } else {
            parsed.renewed_run.running().map(str::to_owned)
        };
        if let Some(refusal) = run.and_then(|key| {
            pass.retry_approval_for(&crate::routing_v1::accounts::sent_admission_id(
                principal, key,
            ))
        }) {
            return Err(admission_error(
                crate::routing_v1::accounts::AdmissionError::Refusal(refusal),
            ));
        }
    }
    if !parsed.extends_running_work()
        && published
            .block_state()
            .is_some_and(|blocks| blocks.model_is_retired(&provider, &parsed.model))
    {
        return Err(retired_model_refusal(&provider, &parsed.model));
    }
    if parsed.keeps_login() {
        let (mut again, record) = (parsed.clone(), finish.clone());
        let reply = fork::prepare_and_admit(
            parsed,
            principal,
            ctx,
            provider.clone(),
            request_fingerprint.clone(),
            finish,
            limits,
        )?;
        if let Some(reply) = reply {
            return Ok(reply);
        }
        *finish = record;
        // The writer saw the run end. Reread the pin and run rather than
        // reusing the old assessment. If work changed again, let the runner
        // retry instead of preparing the same request indefinitely.
        if !retry_ended_run {
            return Err(OpReply::typed(
                "account_selection_unavailable",
                "The run ended while routing prepared its renewal. Retry in 1 second.",
                json!({"code":"account_selection_unavailable", "retry_after_s":1}),
            ));
        }
        again.renewed_run = renewal::RenewedRun::Unknown;
        return prepare_and_admit(
            again,
            principal,
            ctx,
            provider,
            request_fingerprint,
            finish,
            limits,
            prepared_reset,
            false,
        );
    }
    checking("roster_prepare");
    let requested_tier = parsed.service_tier;
    if let Some(search) = parsed
        .budget
        .as_ref()
        .and_then(|pass| pass.search_allocation())
    {
        // This is an allocation constraint, not a change to the caller's
        // request or fingerprint. A replacement keeps the originally asked tier.
        parsed.service_tier = Some(
            search
                .source()
                .map(|source| source.tier.as_str())
                .or(search.chosen_tier.as_deref())
                .and_then(ServiceTier::parse)
                .unwrap_or(ServiceTier::Standard),
        );
    }
    let decision = parsed.decision.get().map_err(store_error)?;
    let tier = decision
        .and_then(|decision| decision.facts().service_tier.as_ref())
        .map(|bound| bound.tier.as_str())
        .or_else(|| parsed.service_tier.map(|tier| tier.as_str()));
    refuse_unread_tier_inputs(&parsed, ctx, tier)?;
    let keep_route_fenced = parsed.fork_of.is_none();
    let (prepared, original) = prepare_roster_with_class(&parsed, ctx, keep_route_fenced);
    let (mut roster, mut route_fenced, class, bound_tier) = match prepared {
        Ok(prepared) => prepared,
        Err(reply) => return Err(reply),
    };
    let check_held_test = |params: &AccountForParams, reply| match &ctx.classes {
        _ if params.cost_restriction.is_some() => reply,
        Some(classes) => classes.account_test_check_refusal(
            params,
            &provider,
            class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly,
            ctx.policy,
            reply,
        ),
        None => reply,
    };
    let reset_bound = bound_tier
        .as_ref()
        .filter(|bound| bound.tier.is_standard())
        .cloned();
    let mut finish_preparation_refusal =
        |params: AccountForParams, reply, original, bound, tier| {
            let reply = check_held_test(&params, reply);
            if pool_refusal(&reply) {
                // A saved reply for a closed admission can replace this refusal.
                *prepared_reset = Some(PreparationReset {
                    params,
                    reset: AdmissionReset {
                        original,
                        bound,
                        tier,
                    },
                });
            }
            Err(reply)
        };
    checking("service_tier");
    parsed.bound_tier = bound_tier
        .filter(|bound| !bound.tier.is_standard())
        .map(|mut bound| {
            bound.route_fenced.clone_from(&route_fenced);
            bound
        });
    let mut route_refusal = None;
    parsed.service_tier_chosen = if let Some(bound) = &parsed.bound_tier {
        if !roster
            .roster
            .iter()
            .flat_map(|r| &r.accounts)
            .filter(|account| !route_fenced.contains_key(&account.account_id))
            .any(|account| {
                account.credentials.iter().any(|credential| {
                    parsed.offers_pair(&account.account_id, &credential.credential_id)
                })
            })
        {
            let refusal =
                bound_tier_empty_refusal(&parsed, ctx, principal, &provider, class, &roster);
            if !may_hold_observation_backoff(&parsed, ctx, &roster, &route_fenced) {
                let tier = bound.tier;
                return finish_preparation_refusal(
                    parsed,
                    refusal,
                    original,
                    reset_bound,
                    Some(tier),
                );
            }
            route_refusal = Some(refusal);
        }
        Some(bound.tier)
    } else {
        let running = published.running_login(principal, &provider, |salt| {
            conversation_hash(salt, principal, &parsed.conversation_key)
        });
        let own = parsed.renewed_run.own_login().map(str::to_owned);
        match prepare_service_tier(
            &mut parsed,
            ctx,
            &mut roster,
            class,
            None,
            &mut route_fenced,
            false,
            match (&own, &running) {
                // Another login with room must not decide the level of this one.
                (Some(login), _) => OwnLogin::Only(login),
                (None, Some(login)) => OwnLogin::Running(login),
                (None, None) => OwnLogin::None,
            },
        ) {
            Ok(tier) => tier,
            Err(reply) => {
                let tier = reset_bound
                    .as_ref()
                    .map(|bound| bound.tier)
                    .or(parsed.service_tier);
                // This helper already chose the refusal and its retry fields.
                if pool_refusal(&reply) {
                    *prepared_reset = Some(PreparationReset {
                        params: parsed,
                        reset: AdmissionReset {
                            original,
                            bound: reset_bound,
                            tier,
                        },
                    });
                }
                return Err(reply);
            }
        }
    };
    let tier = parsed.service_tier_chosen;
    parsed.service_tier = requested_tier;
    let search = parsed
        .budget
        .as_ref()
        .and_then(|pass| pass.search_allocation());
    let mut spending_keys = None;
    if let Some(search) = search {
        let mut excluded = search.excluded_keys();
        if let Some(source) = search.source() {
            excluded.extend(
                published.billing_exclusions_for_admission(principal, &source.admission_id),
            );
        }
        let wanted = search
            .source()
            .map(|source| source.tier.as_str())
            .or(search.chosen_tier.as_deref())
            .and_then(ServiceTier::parse)
            .unwrap_or(ServiceTier::Standard);
        let candidates = ctx
            .classes
            .as_ref()
            .filter(|_| tier.unwrap_or(ServiceTier::Standard) == wanted)
            .and_then(|classes| {
                continuation::paid_candidates::SearchCandidates::prepare(
                    &parsed,
                    classes,
                    &roster,
                    search.first.as_deref().or_else(|| {
                        search
                            .source()
                            .filter(|_| search.is_first_linked())
                            .map(|source| source.baseline.credential_id.as_str())
                    }),
                    &excluded,
                )
            });
        let Some(mut candidates) = candidates else {
            return Err(OpReply::typed(
                "account_selection_unavailable",
                "No eligible paid key for the spending check.",
                Value::Null,
            ));
        };
        search.exhausted.store(
            candidates.exhausted(
                search
                    .source()
                    .map_or(&[], |source| source.limited_keys.as_slice()),
                &search.own_limits,
                ctx.now_ms.max(0) as u64,
            ),
            std::sync::atomic::Ordering::Relaxed,
        );
        if let Some(only) = &search.only {
            candidates.paid.restrict(|id| id == only);
        }
        spending_keys = Some(candidates.paid);
    }
    parsed.continuation_input = Some(continuation::Inputs::prepare(
        &parsed,
        principal,
        ctx.classes.as_ref(),
        class,
    ));
    if let Some(reply) = route_fence_refusal(
        &roster,
        &route_fenced,
        &parsed,
        ctx.now_ms,
        ctx.classes.as_ref(),
    ) {
        let reply = because("route_fence", reply);
        if !may_hold_observation_backoff(&parsed, ctx, &roster, &route_fenced) {
            return finish_preparation_refusal(parsed, reply, original, reset_bound, tier);
        }
        route_refusal.get_or_insert(reply);
    }
    #[cfg(test)]
    run_after_roster_hook(&parsed.admission_id);
    if route_refusal.is_none()
        && !roster.roster.as_ref().is_some_and(|roster| {
            roster.accounts.iter().any(|account| {
                !route_fenced.contains_key(&account.account_id)
                    && parsed.offered().is_none_or(|candidates| {
                        candidates.accounts.iter().any(|candidate| {
                            candidate.account_id == account.account_id
                                && account.credentials.iter().any(|credential| {
                                    credential.credential_id == candidate.credential_id
                                })
                        })
                    })
            })
        })
    {
        if let Some(classes) = ctx.classes.as_ref() {
            let model = parsed.model.as_str();
            if finish
                .as_ref()
                .is_some_and(|record| record.first_catalog_pending)
                && classes.fact_for(&provider, model).is_none()
            {
                let reason = "routing hasn't loaded its first model catalog yet";
                return Err(because(
                    "first_catalog_pending",
                    OpReply::typed(
                        "account_selection_unavailable",
                        "Routing hasn't loaded its first model catalog yet. Retry in 3 seconds.",
                        service_tier_refusal_detail(&parsed, reason, Some(3_000)),
                    ),
                ));
            }
            if let Some(reply) = empty_roster_refusal(
                classes,
                &provider,
                model,
                class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly,
                &route_fenced,
                ctx.now_ms,
                Some(&parsed),
            ) {
                return finish_preparation_refusal(parsed, reply, original, reset_bound, tier);
            }
            if let Some(reply) = disjoint_candidates_refusal(&parsed, ctx, &roster, class) {
                return Err(reply);
            }
            if roster
                .roster
                .as_ref()
                .is_none_or(|roster| roster.accounts.is_empty())
            {
                // No eligible set is available to prove a stable disagreement.
                // Keep temporary exclusions on the existing retry path.
                let accounts: BTreeSet<_> = classes.facts()
                    .filter(|fact| fact.provider_id == provider && fact.model_id == parsed.model)
                    .flat_map(|fact| classes.request_class(fact, class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly, parsed.decision.project_nonpayable()).rows)
                    .map(|row| classes.account_id(row).to_owned()).collect();
                return Err(because("candidates_filter", OpReply::typed(
                    "account_selection_unavailable",
                    "The runner's candidate list leaves out every account that can serve this model, so routing admitted none. Each exclusion names an account the runner didn't offer. Offer those accounts as candidates, or send no candidate list to let routing choose.",
                    json!({"code":"account_selection_unavailable", "retry_after_s":null, "decision_id":null,
                        "exclusions":accounts.into_iter().map(|account| json!({"account_id":account,"reason":"not_in_runner_candidates"})).collect::<Vec<_>>()}),
                )));
            }
        } else if roster
            .roster
            .as_ref()
            .is_none_or(|roster| roster.accounts.is_empty())
        {
            // Without class context the vault/quota roster names nothing usable
            // for this provider/model: no filtering by eligibility, size or
            // candidates happens here, so an empty roster means no credential
            // of the right kind serves it. That is `auth_required`, untimed:
            // the runner needs a login it does not have.
            checking("missing_model_credentials");
            return Err(OpReply::typed(
                "auth_required",
                format!("routing selects no accounts for provider `{provider}`"),
                json!({
                    "code": "auth_required",
                    "retry_after_s": null,
                    "decision_id": null,
                    "exclusions": [],
                }),
            ));
        }
    }
    // The roster is read before the transaction: no lock or fetch happens
    // while the selection transaction is open.
    if let Some(pass) = &parsed.budget {
        pass.prepare_choice_commit(ctx.classes.as_ref());
    }
    let mut command_ctx = ctx.command_context();
    command_ctx.reply_limits =
        limits.and_then(|limits| limits.bind(parsed.decision.binding(), &provider, &parsed.model));
    let principal = principal.to_owned();
    let finish = finish.take();
    let admission_id = parsed.admission_id.clone();
    let parsed = std::sync::Arc::new(parsed);
    let writer_params = parsed.clone();
    let writer_provider = provider.clone();
    let reset = AdmissionReset {
        original,
        bound: reset_bound,
        tier,
    };
    let reply = crate::account_writer::execute_with_error(
        ctx.store,
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            let mut details = ServeDetails::default();
            let mut spending_keys = spending_keys.clone();
            if let Some(keys) = &mut spending_keys {
                keys.exclude_current_fences(tx, &writer_provider)?;
            }
            details.paid_candidates = spending_keys.as_ref();
            if let Some(pass) = &writer_params.budget {
                pass.reset_exclusion_check();
                if !pass.is_choice_commit() {
                    pass.resolve_before_allocation(tx)?;
                }
                if let Some(record) = finish.as_ref().filter(|_| pass.at_choice_dispatch()) {
                    record.choice_dispatch_replay(
                        tx,
                        pass,
                        &principal,
                        &writer_params.admission_id,
                        &writer_params.decision,
                    )?;
                    details.public_replay_checked = true;
                }
            }
            // Expired probes and offers the selection read as released are
            // released before the admission decides.
            if !writer_params.budget.as_ref().is_some_and(|pass| {
                pass.is_choice_probe() || pass.is_choice_commit() || pass.is_key_search_probe()
            }) {
                tx.release_expired(command_ctx.now_ms)?;
                tx.release_expired_continuations(command_ctx.now_ms)?;
            }
            let search_probe = writer_params
                .budget
                .as_ref()
                .is_some_and(|pass| pass.is_key_search_probe());
            details.reset = (!search_probe && spending_keys.is_none()).then_some(&reset);
            let result = serve_with_details(
                tx,
                &command_ctx,
                &principal,
                &writer_params,
                &writer_provider,
                &roster,
                keep_route_fenced.then_some(&route_fenced),
                route_refusal.as_ref(),
                None,
                &request_fingerprint,
                &mut details,
            );
            // The spending check matches its proposed account allocation by
            // allocation decision ID. Echo the model selection ID only in the reply.
            let reply = match result {
                Err(error)
                    if writer_params
                        .budget
                        .as_ref()
                        .is_some_and(|pass| pass.resolved_despite_veto()) =>
                {
                    return Ok((admission_error(error), None));
                }
                result => result?,
            };
            check_plan_reply(&reply, &writer_params)?;
            if search_probe && reply.code().is_none() {
                // This allocation will roll back. Only an admission read from
                // the ledger or one committed by the writer can grant a key.
                return Err(crate::routing_v1::accounts::AdmissionError::Budget);
            }
            if writer_params.budget.as_ref().is_some_and(|pass| {
                // An empty search is not a request refusal. Roll the command
                // back too: the capacity gate may have queued a waiter.
                search_probe
                    || (pass.search_allocation().is_some() && reply.code().is_some())
                    || pass.at_choice_dispatch()
                    || (pass.is_choice_probe() && reply.code().is_some())
            }) {
                return Err(crate::routing_v1::accounts::AdmissionError::Preview(
                    echo_requested_decision(
                        reply,
                        writer_params.decision_id.as_deref(),
                        details.replayed_move,
                    ),
                ));
            }
            let reply = finish_reply(
                tx,
                reply,
                finish.as_ref(),
                command_ctx.now_ms,
                command_ctx.classes.as_ref(),
            )?;
            Ok((
                echo_requested_decision(
                    reply,
                    writer_params.decision_id.as_deref(),
                    details.replayed_move,
                ),
                details.pin_diagnostic,
            ))
        },
    );
    if let Some(pass) = &parsed.budget {
        pass.settle_resolution(&reply);
    }
    let reply = match reply {
        Ok((reply, Some(mut diagnostic))) => {
            match &reply {
                OpReply::Result(result) => {
                    diagnostic["admission_id"] = json!(admission_id);
                    diagnostic["new_credential_id"] = result["account"]["credential_id"].clone();
                    crate::info_operator(format!("routing moved a bound-tier pin: {diagnostic}"));
                }
                OpReply::Error { .. } => {
                    crate::account_refusal_log::pinned_ineligibility(diagnostic)
                }
            }
            reply
        }
        Ok((reply, None)) => reply,
        Err(error) => {
            if striatum_store::AccountCommandError::store_error(&error).is_some() {
                if let Some(search) = parsed
                    .budget
                    .as_ref()
                    .and_then(|pass| pass.search_allocation())
                {
                    search
                        .writer_failed
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
            }
            admission_error(error)
        }
    };
    // The account handler reads the log reason from its own thread-local
    // trace, so record the wait here after the writer returns.
    Ok(check_held_test(&parsed, reply))
}

pub(super) use grant::{check_plan_reply, echo_requested_decision, finish_reply};

#[cfg(test)]
type RosterHook = Box<dyn FnOnce() + Send>;

/// Test hooks that `account_for` runs once, for the named admission, after its
/// roster is prepared and before an empty roster is explained. A test uses one
/// to run a competing admission at exactly that point instead of hoping two
/// concurrent requests interleave there.
#[cfg(test)]
static AFTER_ROSTER_HOOKS: std::sync::Mutex<Vec<(String, RosterHook)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn after_roster_prepared(admission_id: &str, hook: impl FnOnce() + Send + 'static) {
    AFTER_ROSTER_HOOKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((admission_id.to_owned(), Box::new(hook)));
}

/// Run and remove the test hook registered under `key` (an admission id, or
/// another stage's key such as `v1-replay-checked:<admission id>`).
#[cfg(test)]
pub(crate) fn run_after_roster_hook(admission_id: &str) {
    // Take the hook out before running it: it may run another admission,
    // which reaches this point too.
    let hook = {
        let mut hooks = AFTER_ROSTER_HOOKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        hooks
            .iter()
            .position(|(id, _)| id == admission_id)
            .map(|at| hooks.remove(at).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// The account class the request's routing decision allows. A request without
/// a decision may use any class but pay-per-token-only.
pub(super) fn decision_class(
    parsed: &AccountForParams,
) -> Result<striatum_core::accounts::AllowedAccountClass, OpReply> {
    if let Some(source) = parsed.search_source() {
        return serde_json::from_str(&source.payment_class).map_err(|_| {
            OpReply::error(
                "account_selection_unavailable",
                "Routing cannot read the original account's payment class.",
            )
        });
    }
    match parsed.decision.get().map_err(store_error)? {
        Some(decision) => Ok(decision.allowed_account_class()),
        None if parsed.model_decision_id.is_none() => {
            Ok(striatum_core::accounts::AllowedAccountClass::NotPayPerToken)
        }
        None => {
            checking("unknown_decision");
            Err(OpReply::error(
                "unknown_decision",
                "selection decision does not exist",
            ))
        }
    }
}

pub(super) type PreparedRoster = (
    RosterBuild,
    BTreeMap<String, i64>,
    striatum_core::accounts::AllowedAccountClass,
    Option<BoundTier>,
);

pub(super) type PreparedRouteClass = class_context::IndexedRouteClass;

pub(super) fn prepare_roster_with_class(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
    keep_route_fenced: bool,
) -> (Result<PreparedRoster, OpReply>, Option<PreparedRouteClass>) {
    prepare_roster_capturing_class(parsed, ctx, keep_route_fenced, RosterPayment::Ordinary)
}

pub(super) fn prepare_quota_continuation_roster(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
) -> (Result<PreparedRoster, OpReply>, Option<PreparedRouteClass>) {
    let payment = parsed
        .continuation_input
        .as_ref()
        .map_or(RosterPayment::Ordinary, RosterPayment::QuotaContinuation);
    prepare_roster_capturing_class(parsed, ctx, false, payment)
}

fn prepare_roster_capturing_class(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
    keep_route_fenced: bool,
    payment: RosterPayment<'_>,
) -> (Result<PreparedRoster, OpReply>, Option<PreparedRouteClass>) {
    let mut original = None;
    let prepared = prepare_roster_for_payment(parsed, ctx, keep_route_fenced, payment, |class| {
        original = Some(class);
    });
    (prepared, original)
}

pub(super) fn project_payment_unservable() -> OpReply {
    unservable_refusal(
        cortexkit_role_routing::errors::AccountUnservableReason::NoEligibleAccount,
        Vec::new(),
        Vec::new(),
    )
}

pub(super) fn prepare_roster(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
    keep_route_fenced: bool,
) -> Result<PreparedRoster, OpReply> {
    prepare_roster_for_payment(
        parsed,
        ctx,
        keep_route_fenced,
        RosterPayment::Ordinary,
        |_| {},
    )
}

pub(super) fn prepare_billing_roster(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
) -> Result<PreparedRoster, OpReply> {
    prepare_roster_for_payment(
        parsed,
        ctx,
        true,
        RosterPayment::BillingContinuation,
        |_| {},
    )
}

fn prepare_roster_for_payment(
    parsed: &AccountForParams,
    ctx: &Ctx<'_>,
    keep_route_fenced: bool,
    payment: RosterPayment<'_>,
    capture: impl FnOnce(PreparedRouteClass),
) -> Result<PreparedRoster, OpReply> {
    let needs_allowance = parsed.requires_covered_allowance();
    let payment = if needs_allowance {
        RosterPayment::NothingExtra
    } else {
        payment
    };
    let provider = normalize(&parsed.provider);
    let class = decision_class(parsed)?;
    let priced = class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;
    let project_nonpayable = parsed.decision.project_nonpayable();
    let mut route_fenced = BTreeMap::new();
    let mut roster = match ctx.classes.as_ref() {
        Some(classes) => {
            if project_nonpayable && !needs_allowance {
                if let Some(fact) = classes.fact_for(&provider, &parsed.model) {
                    let route = classes.request_class(fact, priced, true);
                    if route.rows.is_empty()
                        && classes
                            .credentials
                            .listed_credentials()
                            .iter()
                            .any(|row| classes.serves_decision_class(row, fact, false))
                    {
                        return Err(project_payment_unservable());
                    }
                }
            }
            let (roster, fenced, original) = classes.build_route_roster_with_class(
                &provider,
                &parsed.model,
                priced,
                true,
                payment,
                project_nonpayable,
            );
            if let Some(original) = original {
                capture(original);
            }
            route_fenced = fenced;
            roster
        }
        None if project_nonpayable => return Err(project_payment_unservable()),
        None => roster_for_model(ctx, &provider, Some(&parsed.model)),
    };
    if !keep_route_fenced {
        roster.skip_route_fenced(&route_fenced);
    }
    let bound_tier = BoundTier::prepare(parsed, ctx, &provider)?;
    if project_nonpayable && !needs_allowance {
        if let Some(refusal) = ctx.classes.as_ref().and_then(|classes| {
            project_credit_roster_refusal(
                classes,
                &provider,
                parsed,
                priced,
                bound_tier.as_ref(),
                ctx.now_ms,
            )
        }) {
            return Err(refusal);
        }
    }
    if let (Some(bound), Some(roster)) = (&bound_tier, &mut roster.roster) {
        for account in &mut roster.accounts {
            account
                .credentials
                .retain(|credential| bound.supports(&credential.credential_id));
        }
        roster
            .accounts
            .retain(|account| !account.credentials.is_empty());
    }
    if let Some(classes) = &ctx.classes {
        classes.restrict_size(
            &mut roster,
            &provider,
            &parsed.model,
            parsed
                .request_input_tokens
                .unwrap_or_else(|| parsed.initial_input_bytes.div_ceil(4)),
        );
        let offered = |account: &str, credential: &str| {
            parsed.offered().is_none_or(|candidates| {
                candidates.accounts.iter().any(|candidate| {
                    candidate.account_id == account && candidate.credential_id == credential
                })
            })
        };
        let covered = if needs_allowance
            && classes
                .credentials
                .listed_credentials()
                .iter()
                .any(|row| row.condition.is_some())
        {
            restricted_allocation::covered_offers(
                classes,
                &provider,
                &parsed.model,
                class,
                &roster,
                offered,
            )
        } else {
            BTreeSet::new()
        };
        let detail = classes.filter_login_conditions(&mut roster, |account, credential| {
            offered(account, credential) && (covered.is_empty() || covered.contains(credential))
        });
        if let Some(detail) = detail.filter(|_| route_fenced.is_empty()) {
            if restricted_allocation::only_metered_offers(classes, &provider, parsed, |_| true) {
                return Err(restricted_allocation::admission_refusal(
                    striatum_core::accounts::CostRefusal::NoCoverage,
                    ctx.now_ms,
                ));
            }
            return Err(because("login_condition", OpReply::typed(
                "auth_required",
                "The vault lists a provider condition that requires action on the offered logins.",
                detail.detail(),
            )));
        }
    }
    Ok((roster, route_fenced, class, bound_tier))
}

/// Check a cold worker launch without reserving an account or creating affinity.
/// The runner still performs the usual atomic admission when it starts sending.
#[cfg(test)]
pub(crate) fn preflight_model(
    ctx: &Ctx<'_>,
    provider: &str,
    model: &str,
) -> Result<(), (String, String)> {
    preflight_model_for_class(ctx, provider, model, false)
}
#[cfg(test)]
pub(crate) fn preflight_model_for_class(
    ctx: &Ctx<'_>,
    provider: &str,
    model: &str,
    priced_per_token: bool,
) -> Result<(), (String, String)> {
    preflight_model_for_class_with_reset(
        ctx,
        ctx.classes.as_ref(),
        provider,
        model,
        priced_per_token,
        None,
    )
    .map_err(|refusal| (refusal.code, refusal.message))
}
pub(crate) struct PreflightRefusal {
    pub code: String,
    pub message: String,
    pub reset_at_ms: Option<i64>,
    /// An ordinary backoff deadline, not a provider quota reset.
    pub transient_retry_at_ms: Option<i64>,
    /// Only for no-extra-cost preflight: a plan-covered login with allowance
    /// would serve but for a temporary backoff.
    pub returns_soon: bool,
}

/// Keep dated account evidence separate from the legacy diagnostic message.
///
/// `private` replaces the published account state for a preview that assumes
/// limits nobody reported.
pub(crate) fn preflight_model_for_class_with_reset(
    ctx: &Ctx<'_>,
    classes: Option<&ClassContext>,
    provider: &str,
    model: &str,
    priced_per_token: bool,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
) -> Result<(), PreflightRefusal> {
    preflight_account(
        ctx,
        classes,
        provider,
        model,
        priced_per_token,
        private,
        None,
        None,
    )
    .map(drop)
}

/// A read-only check for the exact route of a restricted selection. It shares
/// the same per-login gate as the writer but never reserves a recovery test.
pub(crate) fn preflight_without_extra_cost(
    ctx: &Ctx<'_>,
    fact: &striatum_core::ModelFact,
    priced_per_token: bool,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
) -> Result<(), PreflightRefusal> {
    preflight_restricted(ctx, fact, priced_per_token, private, None).map(drop)
}

/// A cap counts slots by account, but only a login that can actually serve
/// restricted work can make that account a candidate for another slot.
pub(crate) fn concurrency_accounts_without_extra_cost(
    ctx: &Ctx<'_>,
    fact: &striatum_core::ModelFact,
    priced_per_token: bool,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
    keep_free_percent: f64,
) -> Result<Vec<(String, bool)>, PreflightRefusal> {
    let mut accounts = BTreeMap::new();
    for login in preflight_restricted(
        ctx,
        fact,
        priced_per_token,
        private,
        Some(keep_free_percent),
    )? {
        accounts
            .entry(login.account)
            .and_modify(|kept| *kept &= login.kept)
            .or_insert(login.kept);
    }
    Ok(accounts.into_iter().collect())
}

fn preflight_restricted(
    ctx: &Ctx<'_>,
    fact: &striatum_core::ModelFact,
    priced_per_token: bool,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
    project_logins_with_reserve: Option<f64>,
) -> Result<Vec<restricted_allocation::EligibleLogin>, PreflightRefusal> {
    preflight_account(
        ctx,
        ctx.classes.as_ref(),
        &fact.provider_id,
        &fact.model_id,
        priced_per_token,
        private,
        Some(fact),
        project_logins_with_reserve,
    )
}

#[allow(clippy::too_many_arguments)]
fn preflight_account(
    ctx: &Ctx<'_>,
    classes: Option<&ClassContext>,
    provider: &str,
    model: &str,
    priced_per_token: bool,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
    restricted_fact: Option<&striatum_core::ModelFact>,
    project_logins_with_reserve: Option<f64>,
) -> Result<Vec<restricted_allocation::EligibleLogin>, PreflightRefusal> {
    if !ctx.flags.enabled {
        if restricted_fact.is_some() {
            return Err(PreflightRefusal {
                code: "account_selection_unavailable".into(),
                message: "account allocation is disabled".into(),
                reset_at_ms: None,
                transient_retry_at_ms: None,
                returns_soon: false,
            });
        }
        return Ok(Vec::new());
    }
    let roster = classes.map_or_else(
        || roster_for_model(ctx, provider, Some(model)),
        |classes| match restricted_fact {
            Some(fact) => {
                classes
                    .build_roster_for_fact(
                        Some(fact),
                        provider,
                        model,
                        priced_per_token,
                        false,
                        RosterPayment::NothingExtra,
                        classes.selection_blocks_payment(fact),
                    )
                    .0
            }
            None => classes.roster_for(provider, model, priced_per_token),
        },
    );
    let policy = classes.map_or_else(
        || ctx.policy.clone(),
        |classes| seated_policy(classes, provider),
    );
    // Providers outside the account allocator retain their normal credential
    // admission. Restricted preflight lets the allocator diagnose a stale
    // roster before interpreting an empty list as absent credentials.
    if let Some(empty) = roster
        .roster
        .as_ref()
        .filter(|roster| roster.accounts.is_empty())
    {
        if classes.is_some() {
            if restricted_fact.is_none()
                || ctx.now_ms - empty.fetched_at_ms < policy.roster_max_age_ms
            {
                return Err(PreflightRefusal {
                    code: "no_eligible_account".into(),
                    message: format!(
                        "{}: no eligible account",
                        make_capacity_key(provider, model)
                    ),
                    reset_at_ms: classes.filter(|_| restricted_fact.is_none()).and_then(
                        |classes| {
                            classes
                                .blocked_reset(provider, model, priced_per_token)
                                .flatten()
                        },
                    ),
                    transient_retry_at_ms: None,
                    returns_soon: false,
                });
            }
        } else if restricted_fact.is_none() {
            return Ok(Vec::new());
        }
    }
    let request = synthetic_request(provider, model, "worker-model-preflight".into());
    let mut inputs = classes.map_or_else(Default::default, |classes| {
        classes.allocation_context(provider, model)
    });
    inputs.project_nonpayable |= classes
        .zip(restricted_fact)
        .is_some_and(|(classes, fact)| classes.selection_blocks_payment(fact));
    // Demand comes from the published account state; a private projection
    // has none and reads SQL.
    let state = if let Some(private) = private {
        Some(private.clone())
    } else if ctx.store.is_private_account_copy() {
        None
    } else {
        Some(
            crate::account_state::published_at(ctx.store, ctx.now_ms).map_err(|error| {
                PreflightRefusal {
                    code: "account_selection_unavailable".into(),
                    message: error.to_string(),
                    reset_at_ms: None,
                    transient_retry_at_ms: None,
                    returns_soon: false,
                }
            })?,
        )
    };
    let unavailable = |error: RouteStateStoreError| PreflightRefusal {
        code: "account_selection_unavailable".into(),
        message: error.to_string(),
        reset_at_ms: None,
        transient_retry_at_ms: None,
        returns_soon: false,
    };
    // Fences come from the same published state as the demand, so one
    // decision never mixes two generations.
    let fences = match &state {
        Some(state)
            if classes.is_some_and(|classes| classes.holds_due_probes)
                || state.blocks.enabled() =>
        {
            load_fences(
                &crate::account_state::Published::State {
                    state: std::sync::Arc::clone(state),
                    now_ms: ctx.now_ms,
                },
                provider,
            )
        }
        _ => crate::account_state::published(ctx.store, ctx.now_ms)
            .and_then(|blocks| load_fences(&blocks, provider)),
    }
    .map_err(unavailable)?;
    let admissions = match &state {
        Some(state) => demand_with(
            |provider, account, floor| Ok(state.admissions.demand(provider, account, floor)),
            provider,
            roster.roster.as_ref(),
            roster.roster.as_ref(),
            &policy,
            &inputs,
            ctx.now_ms,
        ),
        None => ctx.store.account_read(|tx| {
            demand_with(
                |provider, account, floor| tx.demand(provider, account, floor),
                provider,
                roster.roster.as_ref(),
                roster.roster.as_ref(),
                &policy,
                &inputs,
                ctx.now_ms,
            )
        }),
    }
    .map_err(unavailable)?;
    let allocator_state = AllocatorState {
        roster: roster.roster.clone(),
        affinity: None,
        fences: fences.clone(),
        principal_exclusions: Vec::new(),
        admissions,
        operator_override: None,
        policy: policy.clone(),
    };
    let mut transient_retry_at_ms = None;
    let mut allowance_reset_at_ms = None;
    let decision = if let Some(fact) = restricted_fact {
        let logins = restricted_allocation::Logins::new(
            classes,
            Some(fact),
            priced_per_token,
            request.pool.as_deref(),
            &inputs,
            class_context::AllowanceBlocks {
                fences: &fences,
                rechecks: classes.map_or(&[], |classes| classes.rechecks.as_slice()),
                principal: None,
                admission_id: None,
                size_class: None,
                at_limit_opened_at: classes.and_then(|classes| classes.opened.at_limit_opened_at),
                continuation_wall: None,
            },
        );
        let decision = logins.decide(&request, &allocator_state, ctx.now_ms, &inputs);
        if decision
            .as_ref()
            .map_or(true, |covered| covered.decision.admission().is_none())
        {
            transient_retry_at_ms =
                logins.transient_retry_at(&request, &allocator_state, ctx.now_ms, &inputs);
        }
        let covered = decision.map_err(|refusal| PreflightRefusal {
            transient_retry_at_ms,
            returns_soon: transient_retry_at_ms.is_some(),
            ..restricted_allocation::select_refusal(refusal)
        })?;
        allowance_reset_at_ms = covered.allowance_reset_at_ms;
        let decision = covered.decision;
        if let Some(kept) = project_logins_with_reserve.filter(|_| decision.admission().is_some()) {
            return Ok(logins.admissible_logins(
                &request,
                &allocator_state,
                ctx.now_ms,
                &inputs,
                kept,
            ));
        }
        decision
    } else {
        striatum_core::accounts::decide_with_context(
            &request,
            &allocator_state,
            ctx.now_ms,
            &inputs,
        )
    };
    match &decision.outcome {
        Outcome::Admit(_) => Ok(Vec::new()),
        Outcome::Hold(hold) => Err(PreflightRefusal {
            code: "quota_exhausted".into(),
            message: format!(
                "{}: quota_exhausted until {}",
                make_capacity_key(provider, model),
                rfc3339(hold.reset_at_ms)
            ),
            reset_at_ms: Some(hold.reset_at_ms)
                .into_iter()
                .chain(allowance_reset_at_ms)
                .min(),
            transient_retry_at_ms,
            returns_soon: transient_retry_at_ms.is_some(),
        }),
        Outcome::Refuse(refusal) => {
            let code = refusal_code(refusal.code).to_string();
            let timed = matches!(
                refusal.code,
                RefusalCode::AccountPoolExhausted | RefusalCode::AccountPoolReserveLimited
            );
            if restricted_fact.is_some() {
                // Only windows that blocked a login in this decision can
                // supply a return time.
                let reset_at_ms = timed
                    .then(|| {
                        pool_recovery(
                            &decision,
                            roster.roster.as_ref(),
                            &fences,
                            &policy,
                            model,
                            ctx.now_ms,
                            false,
                        )
                        .future_reset_at
                        .into_iter()
                        .chain(allowance_reset_at_ms)
                        .min()
                    })
                    .flatten();
                return Err(PreflightRefusal {
                    message: format!("{}: {code}", make_capacity_key(provider, model)),
                    code,
                    reset_at_ms,
                    transient_retry_at_ms,
                    returns_soon: transient_retry_at_ms.is_some(),
                });
            }
            // A retry includes jitter/margin and is not itself a provider reset.
            // Name the published reset only for quota refusals with dated evidence.
            let family = ctx.policy.family_for_model(model);
            let resets = roster
                .roster
                .iter()
                .flat_map(|roster| &roster.accounts)
                .filter_map(|account| account.quota.as_ref())
                .flat_map(|quota| {
                    let mut dates: Vec<i64> = quota
                        .required_windows()
                        .into_iter()
                        .filter_map(|window| quota.window(window))
                        .filter_map(|window| window.resets_at.at_ms())
                        .collect();
                    if let ScopedList::Listed(windows) = &quota.scoped {
                        dates.extend(
                            windows
                                .iter()
                                .filter(|window| {
                                    ctx.policy.family_for_scope(window) == Some(family)
                                })
                                .filter_map(|window| window.resets_at.at_ms()),
                        );
                    }
                    dates
                })
                .chain(
                    fences
                        .iter()
                        .filter(|fence| {
                            fence.applies_to(
                                model,
                                family,
                                request.pool.as_deref(),
                                &policy.model_pools,
                            )
                        })
                        .filter_map(|fence| fence.reset.at_ms()),
                );
            let reset_at_ms = if timed {
                resets.filter(|date| *date > ctx.now_ms).min()
            } else {
                None
            };
            let clearing = if timed {
                reset_at_ms
                    .map(|date| format!(" until {}", rfc3339(date)))
                    .unwrap_or_else(|| "; clearing time unknown".into())
            } else {
                String::new()
            };
            Err(PreflightRefusal {
                message: format!("{}: {code}{clearing}", make_capacity_key(provider, model)),
                code,
                reset_at_ms: classes.map_or(reset_at_ms, |classes| {
                    classes
                        .blocked_reset(provider, model, priced_per_token)
                        .flatten()
                }),
                transient_retry_at_ms: None,
                returns_soon: false,
            })
        }
    }
}

/// The whole admission inside one write transaction: idempotency, the
/// compare-and-set, the decision and its commit. The transaction commits
/// before the reply leaves, so a reply always describes a durable decision.
/// How long a request whose probe claim was refused while every clock
/// looked due waits before asking again.
const LOST_PROBE_RETRY_MS: i64 = 1_000;
const MAX_STICKY_BACKOFF_MS: i64 = 15 * 60_000;

fn short_backoff(until: i64, now: i64) -> bool {
    until > now && until <= now.saturating_add(MAX_STICKY_BACKOFF_MS)
}

// Let the admission transaction check for an established pin when preflight
// would otherwise refuse because every offered login is fenced.
fn may_hold_observation_backoff(
    params: &AccountForParams,
    ctx: &Ctx<'_>,
    roster: &RosterBuild,
    route_fenced: &BTreeMap<String, i64>,
) -> bool {
    params.fork_of.is_none()
        && ctx.classes.as_ref().is_some_and(|classes| {
            roster
                .roster
                .iter()
                .flat_map(|roster| &roster.accounts)
                .any(|view| {
                    route_fenced.contains_key(&view.account_id)
                        && view.credentials.iter().any(|credential| {
                            params.offers_pair(&view.account_id, &credential.credential_id)
                                && classes.rechecks.iter().any(|origin| {
                                    origin.kind == "observation"
                                        && short_backoff(origin.due_at(), ctx.now_ms)
                                        && origin.applies(
                                            &params.provider,
                                            &view.account_id,
                                            &credential.credential_id,
                                            &params.model,
                                        )
                                })
                        })
                })
        })
}

/// When a request whose claim on `origins` was refused may try again: the
/// latest time any of them opens. A slot another request holds stays closed
/// until its claim's interval ends, even where a provider reset is already
/// due, so that interval is the retry time; quota origins share one periodic
/// check. A claim refused while every clock looks due (its evidence changed
/// under it) is retried shortly rather than answered without a time.
/// `owner` is the decision that may already own the probe.
pub(crate) fn lost_probe_retry_at(
    origins: &[striatum_store::FenceRecheck],
    owner: Option<&str>,
    now: i64,
) -> i64 {
    future_probe_retry_at(origins, owner, now).unwrap_or(now.saturating_add(LOST_PROBE_RETRY_MS))
}

fn future_probe_retry_at(
    origins: &[striatum_store::FenceRecheck],
    owner: Option<&str>,
    now: i64,
) -> Option<i64> {
    let quota_until = striatum_store::FenceRecheck::quota_group_at(origins, owner);
    origins
        .iter()
        .map(|origin| probe_origin_retry(origin, owner, quota_until))
        .filter(|until| *until > now)
        .max()
}

fn probe_origin_retry(
    origin: &striatum_store::FenceRecheck,
    owner: Option<&str>,
    quota_until: i64,
) -> i64 {
    let owned = owner.is_some() && origin.claim_owner.as_deref() == owner;
    if origin.quota {
        quota_until
    } else if origin.claim_owner.is_some() && !owned {
        origin.due_at().max(origin.next_recheck_at)
    } else {
        origin.due_at()
    }
}

#[cfg(test)]
pub(super) fn serve(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    roster: &RosterBuild,
    request_fingerprint: &str,
) -> RouteStateResult<OpReply> {
    serve_with_details(
        tx,
        ctx,
        principal,
        params,
        provider,
        roster,
        None,
        None,
        None,
        request_fingerprint,
        &mut ServeDetails::default(),
    )
    .map_err(|error| match error {
        crate::routing_v1::accounts::AdmissionError::Store(error) => error,
        _ => RouteStateStoreError::other("test admission unexpectedly required a spending check"),
    })
}

#[derive(Default)]
pub(super) struct ServeDetails<'a> {
    choice_checked: bool,
    pin_diagnostic: Option<Value>,
    pub(super) replayed_move: bool,
    pub(super) paid_candidates: Option<&'a continuation::paid_candidates::PaidCandidates>,
    pub(super) budget_select_id: Option<&'a str>,
    pub(super) public_replay_checked: bool,
    pub(super) continuation_retry_scope: Option<&'a dyn Fn(&str) -> bool>,
    pub(super) continuation_wall: Option<(&'a str, Option<i64>)>,
    pub(super) other_paid_wake: Option<i64>,
    /// The share applied to alternatives, if the request reached allocation.
    pub(super) effective_keep_free_percent: Option<f64>,
    // Continuation serves an inner admission but builds its own snapshot.
    reset: Option<&'a AdmissionReset>,
}

impl ServeDetails<'_> {
    pub(super) fn after_choice_check() -> Self {
        Self {
            choice_checked: true,
            ..Self::default()
        }
    }
}

struct PreparationReset {
    params: AccountForParams,
    reset: AdmissionReset,
}

struct AdmissionReset {
    original: Option<PreparedRouteClass>,
    bound: Option<BoundTier>,
    tier: Option<ServiceTier>,
}

fn pool_refusal(reply: &OpReply) -> bool {
    matches!(
        reply.code(),
        Some("account_pool_exhausted" | "account_pool_reserve_limited")
    )
}

impl AdmissionReset {
    #[allow(clippy::too_many_arguments)]
    fn attach(
        &self,
        mut reply: OpReply,
        params: &AccountForParams,
        classes: Option<&ClassContext>,
        policy: &AllocatorPolicy,
        fences: Option<&[Fence]>,
        pin: Option<&AccountAffinityRow>,
        running_account: Option<&str>,
        keep_free_percent: Option<f64>,
        allows_credential: impl Fn(&str, &str) -> bool,
    ) -> OpReply {
        if !pool_refusal(&reply) {
            return reply;
        }
        let Some((classes, class)) = classes.zip(self.original.as_ref()) else {
            return reply;
        };
        let class = class.reborrow(classes);
        let renew = matches!(params.renewed_run, renewal::RenewedRun::Over { .. });
        let bound = params.bound_tier.as_ref().or(self.bound.as_ref());
        let tier = bound.map(|bound| bound.tier).or(self.tier);
        // A selected but unbound level can also have logins excluded by quota. Its
        // admission roster keeps only currently usable logins at that tier.
        let tier_support = tier
            .filter(|tier| !tier.is_standard() && bound.is_none())
            .map(|tier| pool_reset::unbound_tier_logins(classes, &class, params, tier));
        let reset = pool_reset::collect(
            classes,
            pool_reset::Request {
                params,
                class: Some(&class),
                policy,
                tier,
                fences,
                report: None,
                keep_free_percent: keep_free_percent
                    .unwrap_or_else(|| params.keep_free_percent(Some(classes))),
                running_account,
                at_limit: Some(&params.opened.at_limit),
                last_percent: Some(&params.opened.last_percent),
                apply_size: !params.keeps_login(),
            },
            |account, credential| {
                (!renew
                    || pin.map_or_else(
                        || params.renewed_run.own_login() == Some(credential),
                        |pin| pin.account_id == account && pin.credential_id == credential,
                    ))
                    && bound.is_none_or(|bound| bound.supports(credential))
                    && tier_support
                        .as_ref()
                        .is_none_or(|allowed| allowed.contains(credential))
                    && allows_credential(account, credential)
            },
        );
        if let (
            Some(reset),
            OpReply::Error {
                detail: Some(Value::Object(detail)),
                ..
            },
        ) = (reset, &mut reply)
        {
            detail.insert("pool_reset".into(), json!(reset));
        }
        reply
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn serve_with_details(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    roster: &RosterBuild,
    route_fenced: Option<&BTreeMap<String, i64>>,
    route_refusal: Option<&OpReply>,
    continuation_pin_view: Option<std::sync::Arc<AccountView>>,
    request_fingerprint: &str,
    details: &mut ServeDetails<'_>,
) -> Result<OpReply, crate::routing_v1::accounts::AdmissionError> {
    match evaluate_admission(
        tx,
        ctx,
        principal,
        params,
        provider,
        roster,
        route_fenced,
        route_refusal,
        continuation_pin_view,
        request_fingerprint,
        details,
        None,
    )? {
        Evaluation::Reply(reply) => Ok(reply),
        Evaluation::NoOtherKey if params.search_source().is_some() => Ok(OpReply::typed(
            "no_other_key",
            "Routing found no eligible alternate key for this run",
            Value::Null,
        )),
        Evaluation::NoOtherKey => unreachable!("ordinary admission has its own refusals"),
    }
}

enum Evaluation {
    Reply(OpReply),
    NoOtherKey,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_other_key(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    roster: &RosterBuild,
    route_fenced: &BTreeMap<String, i64>,
    conversation_hash: &str,
    request_fingerprint: &str,
) -> Result<Option<OpReply>, crate::routing_v1::accounts::AdmissionError> {
    Ok(
        match evaluate_admission(
            tx,
            ctx,
            principal,
            params,
            provider,
            roster,
            Some(route_fenced),
            None,
            None,
            request_fingerprint,
            &mut ServeDetails::default(),
            Some(conversation_hash),
        )? {
            Evaluation::NoOtherKey => None,
            Evaluation::Reply(reply) => Some(reply),
        },
    )
}

/// A media alternate-key search scores its inherited roster without using
/// conversation affinity. It reads the current pin only to freeze a grant's
/// promotion baseline after a key has been selected.
#[allow(clippy::too_many_arguments)]
fn evaluate_admission(
    tx: &mut crate::account_state::AccountCommand<'_>,
    ctx: &CommandContext,
    principal: &str,
    params: &AccountForParams,
    provider: &str,
    roster: &RosterBuild,
    route_fenced: Option<&BTreeMap<String, i64>>,
    route_refusal: Option<&OpReply>,
    continuation_pin_view: Option<std::sync::Arc<AccountView>>,
    request_fingerprint: &str,
    details: &mut ServeDetails<'_>,
    search_conversation: Option<&str>,
) -> Result<Evaluation, crate::routing_v1::accounts::AdmissionError> {
    if let Some(call) = &params.call {
        call.reset();
    }
    if let Some(slot) = &params.fork_reset_login {
        *slot.lock().unwrap() = None;
    }
    checking("admission_transaction");
    let now = ctx.now_ms;
    let policy = ctx.provider_policy(provider);
    // An admission not open in memory may be closed in SQL: check by key here,
    // before allocating, so a closed admission replays its stored answer.
    let existing = if search_conversation.is_some() {
        // Public replay was checked before enqueue; the replay insert decides
        // any race, without reading another row or replaying a pin here.
        None
    } else if params.admission_id_generated || details.public_replay_checked {
        tx.open_admission_for_replay(principal, &params.admission_id)?
    } else {
        tx.admission_for_replay(principal, &params.admission_id)?
    };
    if let Some(existing) = existing {
        let same_request = is_same_request(
            &existing.row,
            request_fingerprint,
            &params.model,
            ctx.classes.as_ref(),
        );
        let (reply, replayed_move) = replay(
            tx,
            principal,
            existing,
            same_request,
            &replay_cost::ReplayRequest::of(params),
            now,
        )?;
        if let Some(pass) = params
            .budget
            .as_ref()
            .filter(|_| !details.public_replay_checked)
        {
            pass.mark_replay();
        }
        details.replayed_move = replayed_move;
        return Ok(Evaluation::Reply(reply));
    }
    if let Some(pass) = params
        .budget
        .as_ref()
        .filter(|pass| pass.is_choice_commit() && !details.choice_checked)
    {
        pass.check_choice_commit(tx)?;
    }
    if !params.extends_running_work() && tx.model_is_retired(provider, &params.model)? {
        // A report may have committed between request preparation and this admit.
        if search_conversation.is_some() {
            return Ok(Evaluation::NoOtherKey);
        }
        return Ok(Evaluation::Reply(retired_model_refusal(
            provider,
            &params.model,
        )));
    }
    let (salt, hash, affinity_row) = match search_conversation {
        Some(hash) => (None, hash.to_owned(), None),
        None => {
            let salt = tx.salt(now, fresh_salt)?;
            let hash = conversation_hash(&salt, principal, &params.conversation_key);
            let affinity = tx.affinity(principal, &hash, provider)?;
            (Some(salt), hash, affinity)
        }
    };
    let renewal_plan = if let Some(plan) =
        renewal::displaced(params, affinity_row.as_ref(), |current, pin| {
            tx.live_admission_on_older_pin(current, pin)
        })? {
        plan
    } else {
        match media_admission::renewal::plan(
            tx,
            params,
            principal,
            &hash,
            provider,
            affinity_row.as_ref(),
        )? {
            Ok(plan) => plan,
            Err(reply) => return Ok(Evaluation::Reply(reply)),
        }
    };
    let mut pinned_params;
    let params = if renewal_plan.off_pin.is_some() {
        pinned_params = params.clone();
        pinned_params.renewed_run = if params.media.is_some() {
            renewal::RenewedRun::Unknown
        } else {
            renewal::attached_run(&renewal_plan)
        };
        renewal_plan.constrain(&mut pinned_params);
        if let Err(reply) =
            renewal_plan.check_frozen_tier(&pinned_params, ctx, provider, tx.now_ms())
        {
            return Ok(Evaluation::Reply(reply));
        }
        &pinned_params
    } else {
        params
    };
    let affinity_row = renewal_plan.off_pin.clone().or(affinity_row);
    let mut fork_parent = fork::resolve(tx, principal, params, provider)?;
    if params.fork_of.is_some() && fork_parent.is_none() {
        return Ok(Evaluation::Reply(fork_invalid()));
    }
    let media_renewal_request = params.media.is_some() && params.pin_to_renew().is_some();
    let verified = if params.depends_on_expected_pin() && !media_renewal_request {
        match params.verified_pin(affinity_row.as_ref(), now) {
            Ok(pin) => CostFact::from_pin(pin)?,
            Err(reply) => return Ok(Evaluation::Reply(reply)),
        }
    } else if let Some(parent) = &fork_parent {
        cost::pin_rule(&parent.pin_id)?.map(|rule| CostFact {
            rule,
            source: cost::CostSource::ParentAdmission {
                id: parent.admission_id.clone(),
            },
        })
    } else {
        None
    };
    let mut resolved = None;
    if params.has_derived_cost_source() && !media_renewal_request {
        let effective = match params.with_derived_cost(verified) {
            Ok(effective) => effective,
            Err(reply) => return Ok(Evaluation::Reply(reply)),
        };
        if params.media.is_some() && effective.is_some() {
            return Ok(Evaluation::Reply(OpReply::refused(
                cortexkit_role_routing::errors::Refusal::invalid_request(
                    if params.fork_of.is_some() {
                        "fork_of"
                    } else {
                        "expected_pin"
                    },
                    "Media jobs cannot use a covered-only pin",
                ),
            )));
        }
        if (params.depends_on_expected_pin() || params.cost_restriction.is_some())
            && effective.as_ref().map(|fact| fact.rule)
                != params.cost_restriction.as_ref().map(|fact| fact.rule)
        {
            // Roster preparation used a verified rule. An initial fork has
            // no such snapshot; its roster already includes its parent's login.
            return Err(RouteStateStoreError::other(
                "the source's cost restriction changed during admission preparation",
            )
            .into());
        }
        if effective != params.cost_restriction {
            let mut parsed = params.clone();
            parsed.cost_restriction = effective;
            resolved = Some(parsed);
        }
    }
    let params = resolved.as_ref().unwrap_or(params);
    params.remember_derived_cost();
    if let Some(refusal) = params.keyless_refusal() {
        return Ok(Evaluation::Reply(refusal));
    }
    let restricted = params.requires_covered_allowance();
    let current_rule = affinity_row
        .as_ref()
        .map(|row| cost::pin_rule(&row.pin_id))
        .transpose()?
        .flatten();
    if media_renewal_request && current_rule.is_some() {
        return Ok(Evaluation::Reply(OpReply::refused(
            cortexkit_role_routing::errors::Refusal::invalid_request(
                "expected_pin",
                "Media jobs cannot renew a covered-only pin",
            ),
        )));
    }
    let effective_rule = params.cost_restriction.as_ref().map(|fact| fact.rule);
    let changed_rule_pin = affinity_row
        .as_ref()
        .filter(|_| current_rule != effective_rule);
    let generation_wait = |tx: &crate::account_state::AccountCommand<'_>, decision: &Decision| {
        pin_generation::wait(tx, changed_rule_pin, decision)
    };
    if let Some(refusal) = fork_parent
        .as_ref()
        .and_then(|parent| fork::unqualified_refusal(params, &parent.credential_id))
    {
        return Ok(Evaluation::Reply(refusal));
    }
    if let Some(parent) = fork_parent.as_ref().filter(|_| restricted) {
        let login = CandidateRef {
            account_id: parent.account_id.clone(),
            credential_id: parent.credential_id.clone(),
        };
        if let Some(call) = &params.call {
            call.note_fork_reset_login(login);
        } else if let Some(slot) = &params.fork_reset_login {
            *slot.lock().unwrap() = Some(login);
        }
    }
    if params.decision.project_nonpayable() {
        if let Some(refusal) = fork_parent.as_ref().and_then(|parent| {
            fork::project_login_refusal(
                ctx.classes.as_ref(),
                provider,
                &params.model,
                &parent.credential_id,
                now,
                params.decision.panel_spare_nonpayable(),
            )
        }) {
            return Ok(Evaluation::Reply(refusal));
        }
    }
    let established = match affinity_row.as_ref() {
        Some(affinity) => tx.pin_has_started(affinity)?,
        None => false,
    };
    if let Some(reply) = route_refusal.filter(|_| !established) {
        return Ok(Evaluation::Reply(match &details.reset {
            Some(reset) => reset.attach(
                reply.clone(),
                params,
                ctx.classes.as_ref(),
                &policy,
                None,
                affinity_row.as_ref(),
                None,
                None,
                |_, _| true,
            ),
            None => reply.clone(),
        }));
    }
    let paid_roster = details
        .paid_candidates
        .filter(|_| !restricted)
        .map(|candidates| {
            let mut roster = roster.clone();
            candidates.retain(&mut roster);
            roster
        });
    let roster = paid_roster.as_ref().unwrap_or(roster);
    let billing_excluded = run_exclusions::for_placement(
        tx,
        params,
        principal,
        &hash,
        provider,
        affinity_row.as_ref(),
    )?;
    let filtered_roster = run_exclusions::filter(roster, &billing_excluded);
    let roster = filtered_roster.as_ref().unwrap_or(roster);
    // When the runner named the accounts, avoiding the paused ones here could
    // leave none, and the refusal would no longer say why. They stay in, and
    // the claim of the recovery test below refuses them with the pause's end.
    let transient_pauses = ctx
        .classes
        .as_ref()
        .filter(|_| {
            // Billing needs the wait for each eligible key. The account-wide
            // pause can combine clocks belonging to other keys on the account.
            !restricted
                && details.paid_candidates.is_none()
                && !established
                && params.offered().is_none()
                && !params.keeps_login()
        })
        .map(|classes| classes.transient_pauses(roster, provider, &params.model))
        .unwrap_or_default();
    let renewal = params.extends_running_work();
    if let Some(refusal) = affinity_row
        .as_ref()
        .filter(|_| renewal)
        .and_then(|pin| fork::unqualified_refusal(params, &pin.credential_id))
    {
        return Ok(Evaluation::Reply(refusal));
    }
    if params.mode == RequestMode::Renew && params.decision.project_nonpayable() {
        if let Some(refusal) = affinity_row.as_ref().and_then(|pin| {
            fork::project_login_refusal(
                ctx.classes.as_ref(),
                provider,
                &params.model,
                &pin.credential_id,
                now,
                params.decision.panel_spare_nonpayable(),
            )
        }) {
            return Ok(Evaluation::Reply(refusal));
        }
    }
    let quota_without_source = ctx
        .classes
        .as_ref()
        .and_then(ClassContext::quota_without_source);
    if details.paid_candidates.is_none() && search_conversation.is_none() {
        refresh_blocks(
            tx,
            provider,
            roster
                .roster
                .as_ref()
                .map_or(&[][..], |roster| &roster.accounts),
            now,
            &policy,
            quota_without_source,
        )?;
    }
    // The allocation context comes first: whether an account may go on paid
    // credits decides how much of its demand history the allocator can use.
    let mut inputs = ctx
        .classes
        .as_ref()
        .map_or_else(Default::default, |classes| {
            classes.allocation_context(provider, &params.model)
        });
    inputs.hold_ok = params.hold_ok;
    inputs.project_nonpayable = params.decision.project_nonpayable();
    inputs.renewal = renewal;
    inputs.renewal_without_run = matches!(params.renewed_run, renewal::RenewedRun::Over { .. });
    inputs.reassigning = params.mode == RequestMode::Reassign;
    inputs.continuation_pin_view = continuation_pin_view;
    inputs.last_percent.clone_from(&params.opened.last_percent);
    inputs.at_limit.clone_from(&params.opened.at_limit);
    if let Some(candidates) = details.paid_candidates {
        inputs
            .credit_expiry_by_credential
            .clone_from(candidates.expiries());
    } else if let (Some(classes), Some(roster)) = (&ctx.classes, &roster.roster) {
        inputs.credit_expiry_by_credential = classes.expiring_org_credits(roster);
    }
    if let (Some(parent), Some(salt)) = (&params.parent_conversation_key, &salt) {
        let hash = conversation_hash(salt, principal, parent);
        inputs.parent_account_id = if params.media.is_some() {
            tx.media_parent_used_account(principal, &hash, provider, now)?
        } else {
            tx.parent_used_account(principal, &hash, provider, now)?
        };
    }
    let blocks = if search_conversation.is_some() {
        block_recovery::preview_blocks(
            tx,
            provider,
            roster
                .roster
                .as_ref()
                .map_or(&[], |roster| roster.accounts.as_slice()),
            now,
            &policy,
            quota_without_source,
        )?
    } else {
        load_blocks(tx, provider)?
    };
    let bound_pool = request_pool(params.pool.as_deref(), provider, &params.model);
    let mut origins = tx.admission_fence_rechecks(provider)?;
    let standing_origins = restricted.then(|| origins.clone());
    if details.paid_candidates.is_some() {
        origins.retain(|origin| !matches!(origin.kind.as_str(), "credential" | "pool_billing"));
    }
    let owns_route_probe = |origin: &striatum_store::FenceRecheck| {
        params
            .model_decision_id
            .as_ref()
            .is_some_and(|id| origin.claim_owner.as_ref() == Some(id))
    };
    let passive_capacity_quota = |origin: &striatum_store::FenceRecheck| {
        !owns_route_probe(origin)
            && origin.holds_capacity_quota(
                striatum_core::CapacityId::from_parts(provider, params.model.as_str()),
                now,
            )
    };
    // A direct chat has no selecting decision to reserve its recovery test.
    // Only the catalog's sole base route can corroborate that cooldown.
    // A previous decision or a run already in progress may have selected
    // a different variant before the catalog changed.
    let direct_cooldown = |origin: &striatum_store::FenceRecheck| {
        origin.kind == "route"
            && params.model_decision_id.is_none()
            && params.mode == RequestMode::Admit
            && params.fork_of.is_none()
            && ctx.classes.as_ref().is_some_and(|classes| {
                classes.engine_fact.is_none() && classes.catalog.only_base(provider, &params.model)
            })
            && origin.is_base_cooldown(provider, &params.model)
    };
    origins.retain(|origin| {
        origin.applies_to_probe_route(None)
            || owns_route_probe(origin)
            || passive_capacity_quota(origin)
            || direct_cooldown(origin)
    });
    let fork_retry = fork_parent
        .as_mut()
        .filter(|_| !restricted)
        .and_then(|parent| {
            // The decision's own exact claim permits the fork to test its source.
            // Keep the passive capacity wall for a different or unnamed decision.
            let blocking: Vec<_> = origins
                .iter()
                .filter(|origin| origin.applies_to_probe_route(None) || !owns_route_probe(origin))
                .cloned()
                .collect();
            fork::apply_blocking_origins(parent, &blocking, provider, params, now)
        });
    inputs.fork_parent = fork_parent;
    origins.retain(|origin| {
        origin.kind != "account"
            || blocks.iter().any(|(id, fence)| {
                origin.origin_key == json!([id]).to_string()
                    && fence.applies_to(
                        &params.model,
                        policy.family_for_model(&params.model),
                        bound_pool.as_deref(),
                        &policy.model_pools,
                    )
            })
    });
    // Which probe clocks (the fence_recheck rows that schedule each block's
    // recovery test) apply to this admission was decided from the working
    // state, and neither the admission nor its claim names the rows that
    // ruled a clock out. Check those rows against SQL first.
    tx.check_decision_inputs(&[provider, ""])?;
    // So does which credentials its principal's exclusions rule out.
    tx.check_admission_exclusions(principal, &params.admission_id)?;
    let targets = |origin: &striatum_store::FenceRecheck, account: &str, credential: &str| {
        ctx.classes.as_ref().map_or_else(
            || {
                let named = origin
                    .credential_id
                    .as_deref()
                    .filter(|id| {
                        origin.quota
                            && roster.roster.as_ref().is_some_and(|roster| {
                                roster.accounts.iter().any(|view| {
                                    view.account_id == account
                                        && view
                                            .credentials
                                            .iter()
                                            .any(|record| record.credential_id == *id)
                                })
                            })
                    })
                    .unwrap_or(credential);
                origin.applies(provider, account, named, &params.model)
            },
            |classes| classes.origin_targets(origin, provider, account, credential, &params.model),
        )
    };
    if let (Some(_), Some(roster)) = (quota_without_source, &roster.roster) {
        // The prepared classes may still name a probe for a block just
        // cleared by its reset. Only an origin still standing can need a test.
        inputs.credential_probe_notes.retain(|credential, _| {
            roster.accounts.iter().any(|account| {
                account
                    .credentials
                    .iter()
                    .any(|row| row.credential_id == *credential)
                    && origins
                        .iter()
                        .any(|origin| targets(origin, &account.account_id, credential))
            })
        });
    }
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    ) as i64;
    let mut skipped_until = route_fenced.cloned().unwrap_or_default();
    for (account, until) in transient_pauses {
        inputs.route_fenced.insert(account.clone());
        skipped_until.entry(account).or_insert(until);
    }
    inputs.pauses.clone_from(&skipped_until);
    inputs.plans_only = params
        .budget
        .as_ref()
        .is_some_and(|budget| budget.plans_only());
    inputs.mid_run = affinity_row.as_ref().is_some_and(|pin| {
        tx.live_run_on_pin(principal, &hash, provider, &pin.account_id)
            .is_some()
    });
    inputs.finishes_work = inputs.mid_run || params.moves_a_run();
    inputs.keep_free_percent = params.keep_free_percent(ctx.classes.as_ref());
    if let Some(route_fenced) = route_fenced {
        inputs.route_fenced.extend(route_fenced.keys().cloned());
        if let Some(pin) = affinity_row.as_ref().filter(|_| established) {
            let applicable = || {
                origins.iter().filter(|origin| {
                    targets(origin, &pin.account_id, &pin.credential_id)
                        && origin.principal.as_deref().is_none_or(|id| id == principal)
                        && origin
                            .admission_id
                            .as_deref()
                            .is_none_or(|id| id == params.admission_id)
                        && origin.size_class.is_none_or(|class| class == size)
                })
            };
            if let Some(until) = applicable()
                .filter(|origin| origin.kind == "observation")
                .map(striatum_store::FenceRecheck::due_at)
                .filter(|until| *until > now)
                .max()
            {
                inputs.route_fenced.insert(pin.account_id.clone());
                skipped_until.entry(pin.account_id.clone()).or_insert(until);
                if short_backoff(until, now)
                    && applicable()
                        .filter(|origin| {
                            !matches!(
                                origin.kind.as_str(),
                                "observation" | "transient_route" | "principal"
                            )
                        })
                        .all(|origin| {
                            ctx.classes.as_ref().is_some_and(|classes| {
                                classes.origin_due(origin, &pin.account_id, &params.model)
                            })
                        })
                {
                    inputs.pinned_backoff_until_ms = Some(until);
                }
            }
        }
    }
    let quota_due = |account: &str, credential: &str| {
        !restricted
            && details.paid_candidates.is_none()
            && striatum_store::FenceRecheck::quota_group_due(
                origins.iter().filter(|origin| {
                    targets(origin, account, credential)
                        && origin.principal.is_none()
                        && origin.size_class.is_none_or(|class| class == size)
                }),
                now,
                params.model_decision_id.as_deref(),
            )
    };
    let block_fences: Vec<_> = blocks.iter().map(|(_, fence)| fence.clone()).collect();
    let binding_reading = |origin: &striatum_store::FenceRecheck, account: &str| {
        ctx.classes.as_ref().map_or_else(
            || {
                let reading = roster
                    .roster
                    .as_ref()
                    .and_then(|roster| {
                        roster
                            .accounts
                            .iter()
                            .find(|view| view.account_id == account)
                    })
                    .and_then(|view| view.quota.as_ref());
                quota_reading_binds_origin(origin, account, &block_fences, reading, now, &policy)
            },
            |classes| classes.origin_has_binding_reading(origin, account),
        )
    };
    let mut probe_roster = roster.roster.clone();
    if let Some(roster) = &mut probe_roster {
        for account in &mut roster.accounts {
            let fresh = origins
                .iter()
                .filter(|origin| {
                    origin.quota
                        && account.credentials.iter().any(|credential| {
                            targets(origin, &account.account_id, &credential.credential_id)
                        })
                })
                .any(|origin| binding_reading(origin, &account.account_id));
            if !fresh
                && !(inputs.project_nonpayable
                    && can_draw_paid_credits(&inputs, &account.account_id))
                && origins.iter().any(|origin| {
                    origin.quota
                        && account.credentials.iter().any(|credential| {
                            targets(origin, &account.account_id, &credential.credential_id)
                                && quota_due(&account.account_id, &credential.credential_id)
                        })
                })
            {
                // A stale reading is not an independent wall against the very
                // probe that will recheck its retained quota evidence.
                account.quota = None;
            }
        }
    }
    // Read after the probe roster: an account whose reading is set aside for
    // a due probe is scored without that reading's time.
    let admissions = if params.keeps_login() {
        Vec::new()
    } else {
        demand_with(
            |provider, account, floor| tx.demand(provider, account, floor),
            provider,
            roster.roster.as_ref(),
            probe_roster.as_ref(),
            &policy,
            &inputs,
            now,
        )?
    };
    if matches!(
        policy.strategy,
        AccountStrategy::RoundRobin | AccountStrategy::Hybrid
    ) {
        for view in roster.roster.iter().flat_map(|roster| &roster.accounts) {
            inputs.runs.insert(
                view.account_id.clone(),
                tx.account_runs(provider, &view.account_id)?,
            );
        }
    }
    let mut fences = block_fences.clone();
    fences.retain(|fence| {
        if params.keeps_login()
            || (inputs.project_nonpayable && can_draw_paid_credits(&inputs, &fence.account_id))
        {
            return true;
        }
        let due = origins.iter().find(|origin| {
            origin.kind == "account"
                && origin.account_id.as_deref() == Some(&fence.account_id)
                && origin.evidence_at == fence.observed_at_ms
                && quota_due(&fence.account_id, "")
                && !binding_reading(origin, &fence.account_id)
        });
        if due.is_some_and(|origin| origin.quota) {
            inputs.due_quota_probe_fences.push(fence.clone());
        }
        due.is_none()
    });
    let mut state = AllocatorState {
        roster: probe_roster,
        affinity: affinity_row
            .as_ref()
            .filter(|_| params.search_source().is_none())
            .map(|row| conversation_affinity(row, now)),
        fences,
        principal_exclusions: load_exclusions(&*tx, principal, &params.admission_id)?,
        admissions,
        operator_override: None,
        policy: policy.clone(),
    };
    if let (true, Some(pin), Some(roster)) =
        (inputs.renewal_without_run, &affinity_row, &mut state.roster)
    {
        // The answer names the pin's own login, never another one of its account.
        for account in &mut roster.accounts {
            if account.account_id == pin.account_id {
                account
                    .credentials
                    .retain(|record| record.credential_id == pin.credential_id);
            }
        }
    }
    let request = params.request(
        principal,
        search_conversation.is_none() && affinity_row.is_none(),
    );
    let restricted_allocation = standing_origins.as_ref().map(|origins| {
        let classes = ctx.classes.as_ref();
        restricted_allocation::Logins::new(
            classes,
            classes.and_then(|classes| classes.fact_for(provider, &params.model)),
            roster.context["priced_per_token"]
                .as_bool()
                .unwrap_or(false),
            bound_pool.as_deref(),
            &inputs,
            class_context::AllowanceBlocks {
                fences: &block_fences,
                rechecks: origins,
                principal: Some(principal),
                admission_id: Some(&params.admission_id),
                size_class: Some(size),
                at_limit_opened_at: params.opened.at_limit_opened_at,
                continuation_wall: details.continuation_wall,
            },
        )
    });
    let provisional = search_conversation.is_some() || params.search_source().is_some();
    let baseline = if search_conversation.is_some() {
        tx.affinity(principal, &hash, provider)?
    } else {
        None
    };
    let grant_pin = baseline.as_ref().or(affinity_row.as_ref());
    let mut reserved_probe = false;
    let mut lost_probe_fences = BTreeMap::<String, i64>::new();
    let note_lost_probe =
        |lost_probe_fences: &mut BTreeMap<String, i64>, account: &str, until: i64| {
            if details.paid_candidates.is_some() {
                // Either offered key can replace the key that ran out of credit.
                // Wait only until the first of those keys can be tried again.
                lost_probe_fences
                    .entry(account.to_owned())
                    .and_modify(|at| *at = (*at).min(until))
                    .or_insert(until);
            } else {
                lost_probe_fences.insert(account.to_owned(), until);
            }
        };
    let mut lost_probe_windows = BTreeMap::new();
    let mut gate = concurrency_gate::Gate::new(ctx, params);
    let decision_id = params
        .budget
        .as_ref()
        .map_or_else(|| new_id("acd"), |pass| pass.decision_id().to_owned());
    let mut prospective = None;

    // Keep an otherwise eligible covered decision when the concurrency gate
    // removes its login. The allowance check cannot explain the empty roster.
    let mut full_covered = None;
    let mut allowance_reset_at_ms = None;
    let mut decision = loop {
        let mut decision = if let Some(logins) = &restricted_allocation {
            if established && !renewal && params.fork_of.is_none() {
                if let Some(hold) = logins.transient_hold(&request, &state, now, &inputs) {
                    break hold;
                }
            }
            let decision = match logins.decide(&request, &state, now, &inputs) {
                Ok(covered) => {
                    allowance_reset_at_ms = covered.allowance_reset_at_ms;
                    covered.decision
                }
                Err(refusal) => match full_covered.take() {
                    Some(_) if gate.exhausted(&mut state) => continue,
                    Some(decision) => break decision,
                    None => {
                        return Ok(Evaluation::Reply(logins.wait_refusal(
                            &request,
                            params,
                            &state,
                            now,
                            &inputs,
                            refusal,
                            &lost_probe_fences,
                        )));
                    }
                },
            };
            if renewal
                || !decision
                    .admission()
                    .is_some_and(|grant| logins.needs_probe(&grant.credential_id))
            {
                match decision.outcome {
                    Outcome::Admit(_) => match gate.check(
                        tx, ctx, params, principal, &hash, provider, &decision, &mut state,
                    ) {
                        concurrency_gate::Check::Next if !renewal => {
                            full_covered = Some(decision);
                            continue;
                        }
                        _ => break decision,
                    },
                    _ if gate.exhausted(&mut state) && !renewal => continue,
                    _ => break decision,
                }
            }
            decision
        } else {
            details.paid_candidates.map_or_else(
                || striatum_core::accounts::decide_with_context(&request, &state, now, &inputs),
                |candidates| candidates.decide(&request, &state, now, &inputs),
            )
        };
        if renewal {
            // Nothing new is sent, so a renewal tests no block. Only one that
            // comes after its work gave up its place in a limit on simultaneous
            // runs needs a place again, and it never tries another account.
            if !renewal_plan.attached {
                gate.check(
                    tx, ctx, params, principal, &hash, provider, &decision, &mut state,
                );
            }
            break decision;
        }
        let Outcome::Admit(admission) = &decision.outcome else {
            if let (Some(parent), Some(until), Outcome::Hold(hold)) =
                (&inputs.fork_parent, fork_retry, &decision.outcome)
            {
                if until > hold.reset_at_ms {
                    break fork::hold_after_lost_probe(decision, parent, until, now);
                }
            }
            if gate.exhausted(&mut state) {
                continue;
            }
            break decision;
        };
        let credential = admission.credential_id.clone();
        let mut applicable: Vec<_> = origins
            .iter()
            .filter(|origin| {
                origin.kind != "principal"
                    || state.principal_exclusions.iter().any(|exclusion| {
                        exclusion.credential_id == credential
                            && exclusion.recorded_at_ms == origin.evidence_at
                            && state.roster.as_ref().is_none_or(|roster| {
                                roster.view_digest == exclusion.roster_view_digest
                            })
                            && request.candidates.as_ref().is_none_or(|candidates| {
                                candidates.view_digest == exclusion.runner_view_digest
                            })
                    })
            })
            .filter(|origin| {
                ctx.classes
                    .as_ref()
                    .is_none_or(|classes| !classes.origin_recovered(origin, &admission.account_id))
            })
            .filter(|origin| {
                targets(origin, &admission.account_id, &credential)
                    && origin.principal.as_deref().is_none_or(|id| id == principal)
                    && origin
                        .admission_id
                        .as_deref()
                        .is_none_or(|id| id == params.admission_id)
                    && origin.size_class.is_none_or(|class| {
                        class
                            == striatum_core::accounts::input_size_class(
                                params
                                    .request_input_tokens
                                    .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
                            ) as i64
                    })
            })
            .cloned()
            .collect();
        if applicable.is_empty() {
            match gate.check(
                tx, ctx, params, principal, &hash, provider, &decision, &mut state,
            ) {
                concurrency_gate::Check::Next => {
                    full_covered = restricted_allocation.is_some().then_some(decision);
                    continue;
                }
                concurrency_gate::Check::Room | concurrency_gate::Check::Full => break decision,
            }
        }
        let owns_probe = |origin: &striatum_store::FenceRecheck| {
            params.model_decision_id.is_some() && origin.claim_owner == params.model_decision_id
        };
        let non_quota_due = |origin: &striatum_store::FenceRecheck| {
            ctx.classes
                .as_ref()
                .map_or(origin.due_at() <= now || owns_probe(origin), |classes| {
                    classes.origin_due(origin, &admission.account_id, &params.model)
                })
        };
        if details.paid_candidates.is_some() && applicable.iter().any(|origin| origin.quota) {
            // A paid replacement can wait for an independent quota wall, but
            // is not a recovery trial for that wall.
            if let Some(until) = applicable
                .iter()
                .filter_map(|origin| {
                    if origin.quota {
                        origin.reset_check_at
                    } else {
                        (!non_quota_due(origin)).then(|| origin.due_at())
                    }
                })
                .filter(|at| *at > now)
                .max()
            {
                note_lost_probe(&mut lost_probe_fences, &admission.account_id, until);
            }
            if let Some(roster) = &mut state.roster {
                for account in &mut roster.accounts {
                    account
                        .credentials
                        .retain(|record| record.credential_id != credential);
                }
            }
            continue;
        }
        let blocking_transient_until = applicable
            .iter()
            .filter(|origin| {
                origin.kind == "transient_route" && origin.due_at() > now && !owns_probe(origin)
            })
            .map(|origin| origin.due_at())
            .max();
        if params.fork_of.is_none()
            && established
            && state.affinity.as_ref().is_some_and(|affinity| {
                affinity.account_id == admission.account_id && affinity.credential_id == credential
            })
            && blocking_transient_until.is_some()
            && applicable
                .iter()
                .filter(|origin| origin.kind != "transient_route")
                .all(non_quota_due)
        {
            // Use the transaction-current origins: another request may have
            // claimed a transient probe since this roster was prepared. The
            // selecting decision's own claim must reach atomic consumption.
            let affinity = state.affinity.as_ref().unwrap();
            let until = blocking_transient_until.unwrap();
            let seconds = (until.saturating_sub(now).max(0) as u64).div_ceil(1_000);
            decision.outcome = Outcome::Hold(striatum_core::accounts::Hold {
                account_id: affinity.account_id.clone(),
                credential_id: affinity.credential_id.clone(),
                pin_id: affinity.pin_id.clone(),
                pin_generation: affinity.pin_generation,
                reset_at_ms: until,
                base_retry_after_s: seconds,
                retry_after_s: seconds,
                basis: striatum_core::accounts::HoldBasis::ConfirmedFence,
            });
            decision.explanation.affinity = striatum_core::accounts::AffinityNote::Held {
                account_id: affinity.account_id.clone(),
            };
            break decision;
        }
        // Before the probe claim: a full account consumes no probe. After the
        // short hold above, which is the allocator's own answer and comes first.
        match gate.check(
            tx, ctx, params, principal, &hash, provider, &decision, &mut state,
        ) {
            concurrency_gate::Check::Room => {}
            concurrency_gate::Check::Next => {
                full_covered = restricted_allocation.is_some().then_some(decision);
                continue;
            }
            concurrency_gate::Check::Full => break decision,
        }
        // Do not claim a credential probe for a grant that must wait for an
        // earlier admission's reservation or lease.
        if route_refusal.is_none() {
            if let Some(reply) = generation_wait(tx, &decision)? {
                return Ok(Evaluation::Reply(reply));
            }
        }
        if let Some(classes) = &ctx.classes {
            classes.mark_early_billing_probes(&mut applicable);
        }
        let mut claim = || -> Result<_, crate::routing_v1::accounts::AdmissionError> {
            let ready = applicable.iter().all(|origin| {
                if restricted && !class_context::covered_recovery_probe(origin) {
                    return false;
                }
                if passive_capacity_quota(origin) {
                    return false;
                }
                if origin.quota {
                    let fresh = binding_reading(origin, &admission.account_id);
                    return !fresh
                        && striatum_store::FenceRecheck::quota_group_due(
                            &applicable,
                            now,
                            params.model_decision_id.as_deref(),
                        );
                }
                non_quota_due(origin)
            });
            let owner = params.model_decision_id.as_deref();
            if !ready {
                return Ok(striatum_store::CredentialProbeClaim::Blocked);
            }
            let Some(claim) = tx.prepare_admission_probe_claim(&applicable, now, owner)? else {
                return Ok(striatum_store::CredentialProbeClaim::Blocked);
            };
            if route_refusal.is_none() {
                prospective = Some(check_admission(
                    tx,
                    ctx,
                    principal,
                    params,
                    provider,
                    &hash,
                    grant_pin,
                    changed_rule_pin,
                    &decision_id,
                    &decision,
                    admission,
                    request_fingerprint,
                    roster,
                    details.budget_select_id,
                    provisional,
                    &renewal_plan,
                )?);
                tx.apply_admission_probe_claim(
                    claim,
                    now,
                    owner,
                    &admission_probe_owner(principal, &params.admission_id),
                )?;
            }
            Ok(striatum_store::CredentialProbeClaim::Claimed)
        };
        let claimed = if let Some(classes) = &ctx.classes {
            probe_reservations::claim(
                &classes.probe_scope,
                provider,
                &credential,
                classes.probe_owner.as_deref(),
                now,
                claim,
            )?
        } else {
            probe_reservations::ProbeClaim::Store(claim()?)
        };
        let claimed = match claimed {
            probe_reservations::ProbeClaim::Store(claimed) => claimed,
            probe_reservations::ProbeClaim::ReservedUntil(until) => {
                if let Some(parent) = &inputs.fork_parent {
                    break fork::hold_after_lost_probe(decision, parent, until, now);
                }
                reserved_probe = true;
                // Use the hold that refused this claim, not a second look:
                // its holder may claim the probe and drop the hold before an
                // empty roster is explained below.
                if let Some(classes) = &ctx.classes {
                    classes.note_probe_reserved(provider, &credential, until);
                }
                note_lost_probe(&mut lost_probe_fences, &admission.account_id, until);
                lost_probe_windows.remove(&admission.account_id);
                inputs.credential_probe_notes.remove(&credential);
                if let Some(roster) = &mut state.roster {
                    for account in &mut roster.accounts {
                        account
                            .credentials
                            .retain(|record| record.credential_id != credential);
                    }
                }
                continue;
            }
        };
        match claimed {
            striatum_store::CredentialProbeClaim::Claimed => break decision,
            striatum_store::CredentialProbeClaim::Unfenced => {
                // The claim above only answers `Claimed` or `Blocked`. Nothing
                // here would change the allocator's next pick, so retrying
                // would spin inside the account writer; fail the command.
                return Err(RouteStateStoreError::other(
                    "credential probe claim answered `Unfenced`, which admission cannot act on",
                )
                .into());
            }
            striatum_store::CredentialProbeClaim::Blocked => {
                // Another request can claim the probe after scoring prepared
                // this roster. Preserve the actual fence and its retry time
                // (see `lost_probe_retry_at`); removing only the credential
                // misreports missing candidates.
                let owner = params.model_decision_id.as_deref();
                let until = if details.paid_candidates.is_some() {
                    future_probe_retry_at(&applicable, owner, now)
                } else {
                    Some(lost_probe_retry_at(&applicable, owner, now))
                };
                if let Some(until) = until {
                    if let Some(parent) = &inputs.fork_parent {
                        break fork::hold_after_lost_probe(decision, parent, until, now);
                    }
                    note_lost_probe(&mut lost_probe_fences, &admission.account_id, until);
                    let quota_until =
                        striatum_store::FenceRecheck::quota_group_at(&applicable, owner);
                    let window = limit_window::earliest_evidence(
                        applicable
                            .iter()
                            .filter(|origin| {
                                probe_origin_retry(origin, owner, quota_until) == until
                            })
                            .map(|origin| {
                                (origin.reset_check_at, limit_window::origin_window(origin))
                            }),
                    );
                    lost_probe_windows.insert(admission.account_id.clone(), window);
                    if applicable.iter().all(|origin| {
                        matches!(origin.kind.as_str(), "observation" | "transient_route")
                    }) {
                        inputs.pauses.insert(admission.account_id.clone(), until);
                    }
                }
                inputs.credential_probe_notes.remove(&credential);
                if let Some(roster) = &mut state.roster {
                    for account in &mut roster.accounts {
                        account
                            .credentials
                            .retain(|record| record.credential_id != credential);
                    }
                }
            }
        }
    };
    if provisional && (gate.refused() || decision.admission().is_none()) {
        // A spending refusal won't be retried by a waiter, and must not
        // leave any admission or allocator decision behind.
        return Ok(Evaluation::NoOtherKey);
    }
    let keep_free_percent = if decision.explanation.kept_share_waived {
        0.0
    } else {
        inputs.keep_free_percent
    };
    details.effective_keep_free_percent = Some(keep_free_percent);
    let final_refusal = |reply| match &details.reset {
        Some(reset) => reset.attach(
            reply,
            params,
            ctx.classes.as_ref(),
            &policy,
            Some(&block_fences),
            affinity_row.as_ref(),
            affinity_row
                .as_ref()
                .filter(|_| inputs.mid_run)
                .map(|pin| pin.account_id.as_str()),
            Some(keep_free_percent),
            |_, credential| {
                if billing_excluded.contains(credential) {
                    return false;
                }
                !state.principal_exclusions.iter().any(|exclusion| {
                    exclusion.principal == principal
                        && exclusion.credential_id == credential
                        && now - exclusion.recorded_at_ms
                            < policy
                                .principal_exclusion_max_ms
                                .min(striatum_core::fence_lifetimes::NON_QUOTA_FENCE_MAX_MS)
                        && state
                            .roster
                            .as_ref()
                            .is_none_or(|roster| roster.view_digest == exclusion.roster_view_digest)
                        && request.candidates.as_ref().is_none_or(|candidates| {
                            candidates.view_digest == exclusion.runner_view_digest
                        })
                })
            },
        ),
        None => reply,
    };
    if let Some(reply) = route_refusal {
        if !matches!(&decision.outcome, Outcome::Hold(hold) if hold.basis == striatum_core::accounts::HoldBasis::TransientBackoff)
        {
            return Ok(Evaluation::Reply(final_refusal(reply.clone())));
        }
    }
    let prepared_refusal = if !restricted
        && details.paid_candidates.is_none()
        && (!matches!(decision.outcome, Outcome::Admit(_))
            || matches!(
                decision.explanation.affinity,
                striatum_core::accounts::AffinityNote::Invalidated {
                    reason: striatum_core::accounts::InvalidationReason::IdentityWithdrawn,
                    ..
                }
            )) {
        prepared_bound_refusal(
            params,
            ctx.classes.as_ref(),
            provider,
            roster.context["priced_per_token"]
                .as_bool()
                .unwrap_or(false),
            now,
        )
    } else {
        None
    };
    // Credit was held back for a paused account with free quota, which can come
    // back before any quota resets.
    let prepared_until = (!restricted)
        .then(|| {
            prepared_reset(prepared_refusal.as_ref(), now)
                .into_iter()
                .chain(decision.explanation.free_again_at_ms)
                .min()
        })
        .flatten();
    if details.paid_candidates.is_some() && !matches!(decision.outcome, Outcome::Admit(_)) {
        // The returned code may describe a full account or just one short
        // hold. Keep other eligible keys' clocks, including quota walls that
        // prevented a key from reaching the probe or concurrency gate.
        let quota = pool_recovery(
            &decision,
            state.roster.as_ref(),
            &state.fences,
            &policy,
            &params.model,
            now,
            false,
        );
        details.other_paid_wake = lost_probe_fences
            .values()
            .copied()
            .filter(|at| *at > now)
            .chain(quota.future_reset_at)
            .min();
    }
    if let Some(pin) = affinity_row
        .as_ref()
        .filter(|_| params.bound_tier.is_some())
    {
        details.pin_diagnostic = bound_pin_diagnostic(
            params,
            pin,
            &decision,
            &lost_probe_fences,
            prepared_refusal.as_ref(),
        );
    }
    if gate.refused() {
        return Ok(Evaluation::Reply(gate.refuse(
            tx, ctx, params, principal, &hash, provider, &decision, roster,
        )?));
    }
    if let Some(reply) = generation_wait(tx, &decision)? {
        return Ok(Evaluation::Reply(reply));
    }
    let in_retry_scope = |id: &str| {
        details
            .continuation_retry_scope
            .is_none_or(|allows| allows(id))
    };
    // An account the class context left out because another selection holds
    // its probe reserved is a lost race as well.
    if !restricted
        && details.paid_candidates.is_none()
        && !params.keeps_login()
        && !matches!(decision.outcome, Outcome::Admit(_))
    {
        if let Some(classes) = &ctx.classes {
            for (account, until) in classes.reserved_probe_accounts_scoped(
                provider,
                &params.model,
                params,
                in_retry_scope,
            ) {
                lost_probe_fences.entry(account).or_insert(until);
            }
        }
    }
    if details.paid_candidates.is_none()
        && !matches!(decision.outcome, Outcome::Admit(_))
        && !lost_probe_fences.is_empty()
    {
        let mut remaining = state.roster.clone();
        if let Some(roster) = &mut remaining {
            roster
                .accounts
                .retain(|account| !account.credentials.is_empty());
        }
        let remaining = RosterBuild {
            roster: remaining,
            context: roster.context.clone(),
        };
        if let Some(reply) = route_fence_refusal(&remaining, &lost_probe_fences, params, now, None)
        {
            let window = match &reply {
                OpReply::Error {
                    detail: Some(detail),
                    ..
                } => limit_window::earliest(
                    detail["exclusions"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|row| row["reset_at_ms"] == detail["reset_at_ms"])
                        .map(|row| {
                            row["account_id"]
                                .as_str()
                                .and_then(|account| lost_probe_windows.get(account))
                                .copied()
                                .flatten()
                                .unwrap_or((None, None))
                        }),
                ),
                _ => None,
            };
            return Ok(Evaluation::Reply(final_refusal(because(
                "route_fence",
                limit_window::pool_reply(reply, window, provider, now),
            ))));
        }
    }
    if details.paid_candidates.is_none()
        && reserved_probe
        && !matches!(decision.outcome, Outcome::Admit(_))
    {
        if let Some(classes) = &ctx.classes {
            if let Some(reply) = empty_roster_refusal_scoped(
                classes,
                provider,
                &params.model,
                roster.context["priced_per_token"]
                    .as_bool()
                    .unwrap_or(false),
                &BTreeMap::new(),
                now,
                Some(params),
                in_retry_scope,
            ) {
                // A reserved probe is a lost race too: the timed rule below
                // applies, whatever the emptied roster's own code says.
                return Ok(Evaluation::Reply(final_refusal(
                    match lost_probe_fences.values().copied().min() {
                        Some(lost) => {
                            let (decision_id, exclusions, reset) = match &reply {
                                OpReply::Error {
                                    detail: Some(detail),
                                    ..
                                } => (
                                    detail["decision_id"].clone(),
                                    detail["exclusions"].clone(),
                                    detail["reset_at_ms"].as_i64(),
                                ),
                                _ => (Value::Null, json!([]), None),
                            };
                            let exclusions = if exclusions.is_null() {
                                json!([])
                            } else {
                                exclusions
                            };
                            lost_probe_refusal(
                                reset.map_or(lost, |reset| reset.min(lost)),
                                now,
                                decision_id,
                                exclusions,
                            )
                        }
                        None => reply,
                    },
                )));
            }
        }
    }
    if let Some(call) = params.call.as_ref().filter(|_| !gate.enforced()) {
        call.evaluate(
            tx, ctx, params, principal, &hash, &decision, &state, &inputs,
        );
    }
    // Admission charges its prompt once and renewal charges nothing. A
    // reassignment that would have retained its login need not charge its
    // prompt again just because it records a new cost rule.
    let charged = match params.mode {
        RequestMode::Admit => true,
        RequestMode::Renew => false,
        RequestMode::Reassign => decision
            .admission()
            .is_some_and(|grant| matches!(grant.affinity, AffinityOutcome::New { .. })),
    };
    if let Outcome::Admit(admission) = &decision.outcome {
        if prospective.is_none() {
            prospective = Some(check_admission(
                tx,
                ctx,
                principal,
                params,
                provider,
                &hash,
                grant_pin,
                changed_rule_pin,
                &decision_id,
                &decision,
                admission,
                request_fingerprint,
                roster,
                details.budget_select_id,
                provisional,
                &renewal_plan,
            )?);
        }
    }
    if let Some(rolled) = prospective
        .as_mut()
        .and_then(|grant| grant.rolled_affinity.take())
    {
        let Outcome::Admit(admission) = &mut decision.outcome else {
            unreachable!("only an admission can roll its pin");
        };
        admission.affinity = rolled;
    }
    let exclusions = || refusal_exclusions(&decision, &skipped_until, roster, params);
    let mut context = json!({ "roster": roster.context });
    if let Some(estimate) = params.budget.as_ref().and_then(|pass| pass.estimate()) {
        context["spend_estimate"] = json!({"rule":estimate.rule});
        if let Some(nanos) = estimate.nanos {
            context["spend_estimate"]["cost_nanos"] = json!(nanos);
        }
    }
    let mut search_terms = None;
    if let (Some(input), Outcome::Admit(admitted)) = (&params.continuation_input, &decision.outcome)
    {
        let mut input = input.clone();
        input.auth_method = ctx
            .classes
            .as_ref()
            .map_or("oauth", |classes| classes.method(&admitted.credential_id))
            .into();
        search_terms = input.search_terms();
        context["continuation_input"] = json!(input);
    }
    if let Some(credential) = &params.warm_credential {
        let result = if affinity_row.is_some() {
            json!({"kind":"ignored", "reason":"existing_affinity"})
        } else if params.requested_account.is_some() {
            json!({"kind":"ignored", "reason":"explicit_pin"})
        } else {
            wire(&decision.explanation.import)
        };
        context["warm_credential"] = json!({"credential_id":credential, "result":result});
    }
    if ctx
        .classes
        .as_ref()
        .is_some_and(|classes| classes.media_route)
    {
        // Persist the admission's media origin; the same provider can also
        // serve LLM runs, whose success is reported through route.report.
        context["media_admission"] = json!(true);
    }
    tx.insert_decision(&decision_record(RecordInput {
        decision_id: &decision_id,
        mode: DECISION_MODE_SERVE,
        trigger: "request",
        principal,
        admission_id: Some(&params.admission_id),
        request_mode: Some(params.mode.as_str()),
        decision: &decision,
        decision_json: params.recorded_decision_json(&decision),
        context,
        now_ms: now,
    }))?;
    if let Some(tier) = params.service_tier_chosen {
        tx.record_account_service_tier(
            &decision_id,
            params.service_tier.map(|tier| tier.as_str()),
            tier.as_str(),
        )?;
    }
    match &decision.outcome {
        Outcome::Admit(admission) => {
            // Check before inserting the reservation, which would make the
            // conversation look like it already held a slot.
            let taken = if renewal_plan.attached { None } else { gate.slot_taken(
                tx,
                ctx,
                params,
                principal,
                &hash,
                provider,
                &admission.account_id,
            ) };
            let reply = commit_admission(
                tx,
                principal,
                params,
                provider,
                &hash,
                grant_pin,
                &decision_id,
                &decision,
                admission,
                request_fingerprint,
                prospective.expect("the chosen admission was checked"),
                charged,
                provisional,
                &renewal_plan,
            )?;
            if let Some(terms) = search_terms {
                tx.set_search_terms(principal, &params.admission_id, terms);
            }
            // Taking a slot on a count it waits on ends the conversation's
            // wait; a slot elsewhere leaves it waiting.
            if let (Some(count), OpReply::Result(_)) = (&taken, &reply) {
                tx.took_slot(&(principal.to_owned(), hash.clone()), count);
            }
            Ok(reply)
        }
        Outcome::Hold(hold) => {
            if let Some(reset_at_ms) =
                allowance_reset_at_ms.filter(|at| hold.pin_id.is_empty() && *at < hold.reset_at_ms)
            {
                return Ok(Evaluation::Reply(final_refusal(restricted_allocation::admission_refusal(
                    striatum_core::accounts::CostRefusal::Allowance {
                        reset_at_ms: Some(reset_at_ms),
                    },
                    now,
                ))));
            }
            // Keep the hold on an existing pin. When there is no pin to keep,
            // another allowed login may come off its preflight block sooner.
            if let Some(until) =
                prepared_until.filter(|until| hold.pin_id.is_empty() && *until < hold.reset_at_ms)
            {
                return Ok(Evaluation::Reply(final_refusal(lost_probe_refusal(
                    until,
                    now,
                    json!(decision_id),
                    json!(exclusions()),
                ))));
            }
            tx.insert_hold(&AccountHoldRow {
                decision_id: decision_id.clone(),
                principal: principal.to_string(),
                conversation_hash: hash.clone(),
                provider: provider.to_string(),
                pin_id: hold.pin_id.clone(),
                pin_generation: hold.pin_generation,
                account_id: hold.account_id.clone(),
                credential_id: hold.credential_id.clone(),
                basis: wire_str(&hold.basis),
                reset_at: hold.reset_at_ms,
                retry_after_s: hold.retry_after_s,
                created_at: now,
            })?;
            let refresh_adapter = refresh_adapter_for(roster, &hold.account_id);
            let mut detail = json!({
                "code": "account_hold",
                "retry_after_s": hold.retry_after_s,
                "decision_id": decision_id,
                "account": {
                    "provider": provider,
                    "account_id": hold.account_id,
                    "credential_id": hold.credential_id,
                    "refresh_adapter": refresh_adapter,
                    "method": ctx.classes.as_ref().map_or("oauth", |classes| classes.method(&hold.credential_id)),
                },
                "pin": { "id": hold.pin_id, "generation": hold.pin_generation },
                "reset_at": rfc3339(hold.reset_at_ms),
                "basis": wire(&hold.basis),
                "exclusions": wire_exclusions(&decision),
            });
            if hold.basis == striatum_core::accounts::HoldBasis::TransientBackoff {
                detail["transient_retry_at_ms"] = json!(hold.reset_at_ms);
            }
            if details.paid_candidates.is_some() {
                detail["reset_at_ms"] = json!(hold.reset_at_ms);
            }
            if !params.moves_a_run() {
                use crate::causes::accounts;
                let delay = u64::try_from(hold.reset_at_ms.saturating_sub(now)).ok();
                detail = accounts::detail(detail, accounts::wait(&accounts::ACCOUNT_PAUSED, delay));
            }
            Ok(OpReply::typed(
                "account_hold",
                format!(
                    "account {} is in a short hold; retry after {} s",
                    hold.account_id, hold.retry_after_s
                ),
                fork::hold_detail(params, detail),
            ))
        }
        Outcome::Refuse(refusal) => {
            checking("allocator_filters");
            // The caller sees the allocator's own contract code. The store
            // keeps that code too (`outcome_columns`), so this mapping must
            // not change the recorded decision, only the reply. The contract
            // has no `account_selection_unsupported`, so map it by cause.
            // The allocator emits it in three places: an empty provider
            // slice of a present roster, a cold roster whose accounts all
            // fail model reach, and a hard-filtered operator override that
            // fails reach (the override never runs here). The first two
            // both mean no credential of the right kind serves this
            // provider/model, which is `auth_required`: the runner needs a
            // login it does not have. It is untimed and must never read as
            // a transient retry. The one temporary case is probe
            // contention: the probe loop below removed every credential
            // after another admission claimed the probe, and a re-read may
            // admit, so that stays `account_selection_unavailable`.
            let mut code = refusal_code(refusal.code);
            if code == "account_selection_unsupported" {
                // The probe loop removes credentials, not accounts: an
                // account left with none counts as removed.
                let probe_emptied = roster
                    .roster
                    .as_ref()
                    .is_some_and(|roster| !roster.accounts.is_empty())
                    && state.roster.as_ref().is_none_or(|roster| {
                        roster
                            .accounts
                            .iter()
                            .all(|account| account.credentials.is_empty())
                    });
                code = if probe_emptied {
                    "account_selection_unavailable"
                } else {
                    "auth_required"
                };
            }
            let timed = matches!(
                code,
                "account_pool_exhausted" | "account_pool_reserve_limited"
            );
            let explain_quota = timed && !params.moves_a_run();
            let recovery = pool_recovery(
                &decision,
                state.roster.as_ref(),
                &state.fences,
                &ctx.policy,
                &params.model,
                now,
                explain_quota,
            );
            // Restricted work and moves onto a paid login do not report
            // a quota recheck as a provider reset.
            let reset = if restricted {
                recovery
                    .future_reset_at
                    .into_iter()
                    .chain(allowance_reset_at_ms)
                    .min()
            } else if details.paid_candidates.is_some() {
                recovery.future_reset_at
            } else {
                recovery.retry_at
            };
            if let Some(reply) = restricted_allocation.as_ref().and_then(|logins| {
                logins.transient_refusal(&request, params, &state, now, &inputs, reset)
            }) {
                return Ok(Evaluation::Reply(final_refusal(reply)));
            }
            if let Some(until) =
                prepared_until.filter(|until| reset.is_none_or(|reset| *until < reset))
            {
                return Ok(Evaluation::Reply(final_refusal(lost_probe_refusal(
                    until,
                    now,
                    json!(decision_id),
                    json!(exclusions()),
                ))));
            }
            // A request that lost a probe race to another request is never
            // refused untimed, whatever refused the accounts it had left: the
            // probe it lost is retried at a known time, and an untimed code
            // such as `auth_required` would make the runner stop for a login.
            if let Some(lost) = lost_probe_fences.values().copied().min() {
                return Ok(Evaluation::Reply(final_refusal(lost_probe_refusal(
                    reset.map_or(lost, |reset| reset.min(lost)),
                    now,
                    json!(decision_id),
                    json!(exclusions()),
                ))));
            }
            let retry_after_s = refusal
                .retry_after_s
                .filter(|_| timed || code == "account_selection_unavailable");
            let allowance_retry = allowance_reset_at_ms.filter(|_| timed).map(|at| {
                striatum_core::accounts::evidence::base_retry_after_s(at.saturating_sub(now))
                    .saturating_add(policy.pool_retry_margin_s)
            });
            let mut detail = json!({
                "code": code,
                // The allocator names a time for this code only while the
                // vault's list of logins is missing or too old.
                "retry_after_s": retry_after_s.into_iter().chain(allowance_retry).min(),
                "decision_id": decision_id,
                "exclusions": exclusions(),
                "reset_at_ms": timed.then_some(reset).flatten(),
            });
            if code == "account_pool_exhausted" {
                if let Some(window) = limit_window::decision_window(
                    &decision,
                    state.roster.as_ref(),
                    &state.fences,
                    ctx.classes.as_ref(),
                    &ctx.policy,
                    &params.model,
                    now,
                    reset,
                ) {
                    detail["limit_window"] = json!(window);
                }
            }
            if explain_quota {
                use crate::causes::{accounts, local_cause, selection};
                if limit_window::detail_window(&detail) == Some("credit") {
                    detail = accounts::detail(
                        detail,
                        selection::for_provider(&accounts::CREDIT_EXHAUSTED, Some(provider)),
                    );
                } else {
                    let entries = recovery.blocks.into_iter().filter_map(|block| match block {
                        QuotaBlock::Reserved => local_cause(&selection::QUOTA_RESERVED, []),
                        QuotaBlock::Exhausted(when) => {
                            selection::quota_exhausted(Some(provider), when, now.max(0) as u64)
                        }
                    });
                    detail = accounts::detail(detail, entries);
                }
            }
            Ok(final_refusal(OpReply::typed(
                code,
                format!("no account admitted: {code}"),
                detail,
            )))
        }
    }.map(Evaluation::Reply)
}

fn can_draw_paid_credits(
    inputs: &striatum_core::accounts::policy::AllocationContext,
    account: &str,
) -> bool {
    inputs.older_credit.contains_key(account)
        || inputs
            .credits
            .get(account)
            .is_some_and(|credit| credit.spendable)
}

/// Whether a request with the id of `existing` asks the same as it did. A
/// fingerprint has model names in small letters, so it takes two models that
/// differ in nothing else for one. The catalog tells them apart, and it still
/// takes another spelling of one model for that model. `model` is in the
/// catalog's spelling.
fn is_same_request(
    existing: &AccountAdmissionRow,
    request_fingerprint: &str,
    model: &str,
    classes: Option<&ClassContext>,
) -> bool {
    existing.request_fingerprint == request_fingerprint
        && !classes.is_some_and(|classes| {
            classes.are_distinct_models(&existing.provider, &existing.model, model)
        })
}

/// A duplicate admission id with the same identity replays without charging;
/// different identity fields are a conflict. The flag marks a replay of a
/// used continuation rather than of the original admission.
fn replay(
    tx: &mut crate::account_state::AccountCommand<'_>,
    principal: &str,
    existing: AdmissionReplayRow,
    same_request: bool,
    request: &replay_cost::ReplayRequest,
    now: i64,
) -> RouteStateResult<(OpReply, bool)> {
    use replay_cost::Comparison;
    let comparison = if same_request {
        request.compare(tx, &existing, now)?
    } else {
        Comparison::Conflict
    };
    let existing = existing.row;
    if let Some(refusal) = comparison.refusal() {
        return Ok((refusal, false));
    }
    if matches!(comparison, Comparison::Conflict) {
        checking("admission_fingerprint");
        return Ok((
            OpReply::typed(
                "admission_conflict",
                format!(
                    "admission {} was already decided with different parameters",
                    existing.admission_id
                ),
                json!({
                    "code": "admission_conflict",
                    "retry_after_s": null,
                    "decision_id": existing.decision_id,
                    "exclusions": [],
                }),
            ),
            false,
        ));
    }
    let stored_rule = cost::pin_rule(&existing.pin_id)?;
    let mut state = existing.state.clone();
    if state == "reserved"
        && now >= existing.admission_valid_until
        && striatum_store::attached_renewal_owner(&existing.reply_json).is_none()
    {
        tx.mark_admission_expired(principal, &existing.admission_id)?;
        state = "expired".into();
    }
    let mut reply: Value = serde_json::from_str(&existing.reply_json).map_err(|error| {
        RouteStateStoreError::other(format!("stored admission reply undecodable: {error}"))
    })?;
    let mut replayed_move = false;
    if existing.request_mode == "admit" && state == "started" {
        if let Some(current) = tx.latest_used_continuation(principal, &existing.admission_id)? {
            cost::check_decision_rule(stored_rule, cost::pin_rule(&current.pin_id)?)?;
            replayed_move = true;
            reply = serde_json::from_str(&current.reply_json).map_err(|error| {
                RouteStateStoreError::other(format!(
                    "stored continuation reply undecodable: {error}"
                ))
            })?;
            reply["admission"]["id"] = json!(existing.admission_id);
            if let Some(cost) = request.explicit_cost {
                reply["cost"] = json!(cost);
            }
        }
    }
    reply["admission"]["state"] = json!(state);
    media_admission::hide_metadata(&mut reply);
    Ok((OpReply::Result(reply), replayed_move))
}

pub(super) fn pin_conflict(current: Option<&AccountAffinityRow>, expected: &PinRef) -> OpReply {
    checking("pin_mismatch");
    OpReply::typed(
        "pin_generation_conflict",
        format!(
            "expected pin {} generation {} is not the conversation's current pin",
            expected.id, expected.generation
        ),
        json!({
            "code": "pin_generation_conflict",
            "retry_after_s": null,
            "decision_id": null,
            "exclusions": [],
            "current_pin": current.map(|row| json!({
                "id": row.pin_id,
                "generation": row.pin_generation,
                "account_id": row.account_id,
                "credential_id": row.credential_id,
            })),
        }),
    )
}

// ---------------------------------------------------------------------------
// Preflight request
// ---------------------------------------------------------------------------

/// A synthetic new cold session for `model`, decided by the worker-launch
/// preflight (`preflight_model`) and never recorded.
pub(super) fn synthetic_request(provider: &str, model: &str, key: String) -> AccountRequest {
    AccountRequest {
        principal: PREFLIGHT_PRINCIPAL.to_string(),
        provider: provider.to_string(),
        model: model.to_string(),
        affinity_model: model.to_string(),
        conversation_key: key,
        conversation_key_source: ConversationKeySource::Caller,
        // Broca is the first caller account selection will serve, and its
        // frozen runs need the stricter spendable floor.
        caller: CallerKind::Broca,
        via_safety_recovery: false,
        initial_input_bytes: 0,
        initial_input_estimated: true,
        candidates: None,
        requested_account: None,
        preferred_existing_account: None,
        hold_wait_max_s: DEFAULT_HOLD_WAIT_S,
        pool: request_pool(None, provider, model),
    }
}
mod grant;
mod pin_generation;
use grant::{check_admission, commit_admission};
pub(super) mod restricted_allocation;
mod run_exclusions;
