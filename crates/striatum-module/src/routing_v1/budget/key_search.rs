use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_role_budget::{
    decode_verdict_ask, RefuseReason, Scope, SpendLimit, Verdict, VerdictAsk,
};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountCommandKind, ApprovalIssuer, KeySearchChange, KeySearchEntry, KeySearchLoad,
    KeySearchOutcome, KeySearchQuestion, KeySearchRecord, KeySearchRefusal, KeySearchWrite,
    SearchRevision, SpendingRunKey, SqliteRouteStateStore,
};
use tokio::sync::OwnedMutexGuard;

use super::{price_check, CardPolicy, VerdictRequest};
use super::{record_writer, AccountUnservableReason, AdmissionError, Pass, Phase, Refusal};
use super::{AllocationReply, Budget, Caller, Key, Proposal, RefusalCode, SpendLimitReached};

mod settlement;
pub(super) use settlement::Settlement;

// The Spending Tracker contract doesn't specify a lifetime. Deployed Trackers expire unused
// holds after 30 minutes; allow for the answer window and clock skew.
pub(super) const UNKNOWN_HOLD_LIFETIME_MS: u64 = 35 * 60_000;
pub(super) const RETURN_EXPIRY_GRACE_MS: u64 = 60_000;
const OPEN_CARD_REFRESH_MS: u64 = 5 * 60_000;

pub(super) fn saved_request(
    question: &KeySearchQuestion,
) -> RouteStateResult<(VerdictRequest, bool)> {
    match restore(question)? {
        VerdictAsk::Priced(request) => Ok((request, false)),
        VerdictAsk::Unpriced(body) => {
            let mut request = VerdictRequest::new(
                body.request_id,
                body.kind,
                super::estimate::UNPRICED_MINIMUM_NANOS,
            );
            request.agent_id = body.agent_id;
            request.project_id = body.project_id;
            request.credential_id = body.credential_id;
            request.decision_id = body.decision_id;
            request.hold_id = body.hold_id;
            request.card = body.card;
            request.strict_placement = body.strict_placement;
            request.run = body.run;
            Ok((request, true))
        }
        _ => Err(RouteStateStoreError::other(
            "unsupported saved spending question",
        )),
    }
}

pub(in crate::routing_v1) fn enabled(_credentials: &crate::SharedBrocaCredentials) -> bool {
    #[cfg(test)]
    return _credentials
        .lock()
        .is_ok_and(|credentials| credentials.spending_key_search);
    #[cfg(not(test))]
    true
}

pub(in crate::routing_v1) fn no_other_key(exhausted: bool) -> Refusal {
    super::super::accounts::no_other_key(
        "Routing found no eligible alternate key for this run".into(),
        exhausted,
    )
}

fn exhausted(allocation: Option<&Allocation>) -> bool {
    allocation.is_some_and(|allocation| allocation.exhausted.load(Ordering::Relaxed))
}

fn fingerprint(body: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(body.as_bytes()))
}

#[derive(Clone, Debug)]
pub(crate) struct Allocation {
    pub(crate) chosen_tier: Option<String>,
    pub(crate) first: Option<String>,
    pub(crate) only: Option<String>,
    pub(crate) excluded: BTreeSet<String>,
    pub(crate) own_limits: BTreeMap<String, u64>,
    pub(crate) exhausted: Arc<AtomicBool>,
    pub(crate) writer_failed: Arc<AtomicBool>,
    matched_body: Arc<AtomicBool>,
    source_ineligible: Arc<AtomicBool>,
    fingerprint: String,
    linked: Option<Arc<std::sync::OnceLock<striatum_store::KeySearchSource>>>,
    stop: Option<Refusal>,
    commit: Option<Commit>,
}

#[derive(Clone, Debug)]
struct Commit {
    revision: Option<SearchRevision>,
    price_check: Option<price_check::Check>,
}

impl Allocation {
    pub(super) fn linked() -> Self {
        Self {
            chosen_tier: None,
            first: None,
            only: None,
            excluded: BTreeSet::new(),
            own_limits: BTreeMap::new(),
            exhausted: Arc::default(),
            writer_failed: Arc::default(),
            matched_body: Arc::default(),
            source_ineligible: Arc::default(),
            fingerprint: String::new(),
            linked: Some(Arc::default()),
            stop: None,
            commit: None,
        }
    }

    pub(crate) fn source(&self) -> Option<&striatum_store::KeySearchSource> {
        self.linked.as_ref()?.get()
    }

    pub(crate) fn is_first_linked(&self) -> bool {
        self.linked.is_some() && self.fingerprint.is_empty()
    }

    pub(in crate::routing_v1) fn bind_source(&self, source: striatum_store::KeySearchSource) {
        if let Some(linked) = &self.linked {
            let _ = linked.set(source);
        }
    }

    pub(in crate::routing_v1) fn reject_source(&self) {
        self.source_ineligible.store(true, Ordering::Relaxed);
    }

    pub(super) fn source_ineligible(&self) -> bool {
        self.source_ineligible.load(Ordering::Relaxed)
    }

    pub(in crate::routing_v1) fn closed_refusal(&self) -> Option<Refusal> {
        self.stop
            .clone()
            .filter(|stop| stop.code == RefusalCode::AccountSelectionUnavailable)
    }

    pub(crate) fn excluded_keys(&self) -> BTreeSet<String> {
        let mut excluded = self.excluded.clone();
        if let Some(source) = self.source() {
            excluded.extend(source.limited_keys.iter().cloned());
        }
        excluded
    }

    pub(super) fn for_commit(
        mut self,
        progress: &Progress,
        asked: &VerdictRequest,
        omitted: bool,
    ) -> Self {
        let question = progress.outstanding.as_deref();
        self.commit = Some(Commit {
            revision: progress.revision,
            price_check: Some(price_check::Check::search(
                asked,
                omitted,
                question.and_then(|ask| ask.asked_rate_bits),
                question.and_then(KeySearchQuestion::asked_output),
            )),
        });
        self
    }

    pub(super) fn price_check(&self) -> Option<&price_check::Check> {
        self.commit.as_ref()?.price_check.as_ref()
    }

    pub(crate) fn is_free_commit(&self) -> bool {
        self.commit
            .as_ref()
            .is_some_and(|commit| commit.price_check.is_none())
    }

    pub(super) fn for_free(mut self, progress: &Progress) -> Self {
        self.commit = Some(Commit {
            revision: progress.revision,
            price_check: None,
        });
        self
    }

    pub(crate) fn revision(&self) -> Option<SearchRevision> {
        self.commit.as_ref()?.revision
    }

    pub(super) fn check_body(&self, body: &str) -> Option<Refusal> {
        if !self.fingerprint.is_empty() && self.fingerprint != fingerprint(body) {
            return Some(super::admission_conflict());
        }
        self.matched_body.store(true, Ordering::Relaxed);
        // A linked retry rechecks its source even if it is only returning a hold.
        self.stop.clone().filter(|stop| {
            self.source().is_none() || stop.code != RefusalCode::AccountSelectionUnavailable
        })
    }
}

/// A request holds the per-admission mutex across allocator passes, keeping
/// this progress until the next question. Persist the body the transport sends.
#[derive(Clone)]
pub(super) struct Progress {
    fingerprint: String,
    card_permitted: bool,
    stated_card_never: bool,
    issuer: String,
    chosen_tier: Option<String>,
    source: Option<striatum_store::KeySearchSource>,
    strict: bool,
    first_refused: Option<KeySearchRefusal>,
    last_refused: Option<KeySearchRefusal>,
    wider_refused: Option<KeySearchRefusal>,
    own_limits: BTreeMap<String, u64>,
    pub(super) revision: Option<SearchRevision>,
    outstanding: Option<Arc<KeySearchQuestion>>,
    // Keep the first question's run form across advances and finished searches.
    placement_run: Option<Option<cortexkit_role_budget::PlacementRun>>,
    final_key: Option<String>,
    retry_final: Option<Arc<KeySearchQuestion>>,
    closed: bool,
    return_needed: bool,
    return_expires_at_ms: Option<u64>,
    memory_return: Option<super::BudgetHold>,
    finished_refused: bool,
    // Even when the settled ask only lived in memory, its successor concerns
    // another key and must survive a restart.
    force_save: bool,
    repeating: bool,
    pub(super) expired_when_loaded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Retry {
    Repeat,
    Finished,
    Recheck,
    Resume,
    Return,
    ExpiredReturn,
}

fn unused_hold_expired(
    question: Option<&KeySearchQuestion>,
    known_expiry: Option<u64>,
    returning: bool,
    now: u64,
) -> bool {
    known_expiry
        .map(|expiry| expiry.saturating_add(RETURN_EXPIRY_GRACE_MS))
        .or_else(|| {
            let question = question?;
            (returning || question.body.strict_placement == Some(true))
                .then(|| question.sent_at_ms.saturating_add(UNKNOWN_HOLD_LIFETIME_MS))
        })
        .is_some_and(|deadline| deadline <= now)
}

impl Progress {
    pub(super) fn first(
        proposal: &Proposal,
        issuer: &str,
        card: Option<CardPolicy>,
        stated_card_never: bool,
    ) -> Option<Self> {
        Some(Self {
            fingerprint: fingerprint(proposal.admission_body.as_deref()?),
            card_permitted: card.is_none(),
            stated_card_never,
            issuer: issuer.to_owned(),
            chosen_tier: proposal.chosen_tier.clone(),
            source: None,
            strict: true,
            first_refused: None,
            last_refused: None,
            wider_refused: None,
            own_limits: BTreeMap::new(),
            revision: None,
            outstanding: None,
            placement_run: None,
            final_key: None,
            retry_final: None,
            closed: false,
            return_needed: false,
            return_expires_at_ms: None,
            memory_return: None,
            finished_refused: false,
            force_save: false,
            repeating: false,
            expired_when_loaded: false,
        })
    }

    pub(super) fn linked_first(
        proposal: &Proposal,
        endpoint: &super::transport::Endpoint,
        source: striatum_store::KeySearchSource,
        stated_card_never: bool,
    ) -> Option<Self> {
        let mut progress = Self::first(
            proposal,
            endpoint.module(),
            Some(CardPolicy::Never),
            stated_card_never,
        )?;
        progress.source = Some(source);
        progress.strict = endpoint.accepts_strict_placement();
        Some(progress)
    }

    pub(super) fn is_linked(&self) -> bool {
        self.source.is_some()
    }

    pub(super) fn strict(&self) -> bool {
        self.strict
    }

    pub(super) fn loaded(entry: KeySearchEntry, now: u64) -> Self {
        let record = &entry.record;
        Self {
            fingerprint: record.request_fingerprint.clone(),
            card_permitted: record.card_permitted,
            stated_card_never: record.stated_card_never,
            issuer: record.issuer.clone(),
            chosen_tier: record.chosen_tier.clone(),
            source: record.source.clone(),
            strict: record.outstanding.body.strict_placement == Some(true),
            first_refused: record.first_refused.clone(),
            last_refused: record.last_refused.clone(),
            wider_refused: record.wider_refused.clone(),
            own_limits: record.own_limits.clone(),
            revision: Some(entry.revision),
            outstanding: Some(Arc::new(record.outstanding.clone())),
            placement_run: Some(placement_run(&record.outstanding)),
            final_key: record
                .outstanding
                .body
                .card
                .is_none()
                .then(|| record.outstanding.body.credential_id.clone()),
            retry_final: record.retry_final.as_deref().cloned().map(Arc::new),
            closed: matches!(
                record.outcome,
                KeySearchOutcome::AccountSelectionUnavailable { .. }
            ),
            return_needed: matches!(
                record.outcome,
                KeySearchOutcome::AccountSelectionUnavailable {
                    excluded_hold_id: Some(_)
                }
            ),
            return_expires_at_ms: record.return_expires_at_ms,
            memory_return: None,
            finished_refused: record.outcome == KeySearchOutcome::Refused,
            force_save: false,
            repeating: true,
            expired_when_loaded: record.own_limits.values().any(|reset| *reset <= now),
        }
    }

    pub(super) fn allocation(&self, first: Option<&str>, only: Option<&str>) -> Allocation {
        let mut excluded = BTreeSet::new();
        if only.is_none() {
            excluded.extend(self.own_limits.keys().cloned());
            excluded.extend(first.map(str::to_owned));
        }
        Allocation {
            chosen_tier: self.chosen_tier.clone(),
            first: first.map(str::to_owned),
            only: only.map(str::to_owned),
            excluded,
            own_limits: self.own_limits.clone(),
            exhausted: Arc::default(),
            writer_failed: Arc::default(),
            matched_body: Arc::default(),
            source_ineligible: Arc::default(),
            fingerprint: self.fingerprint.clone(),
            linked: self
                .source
                .clone()
                .map(|source| Arc::new(std::sync::OnceLock::from(source))),
            stop: None,
            commit: None,
        }
    }

    pub(super) fn validate(&self, allocation: &mut Allocation, stated_card_never: bool) {
        // The admission fingerprint does not include card policy. Compare what
        // the caller actually sent, not the current setting's default.
        allocation.stop = if self.stated_card_never != stated_card_never {
            Some(super::admission_conflict())
        } else if self.closed {
            Some(cannot_grant())
        } else {
            None
        };
    }

    pub(super) fn card_policy(&self) -> Option<CardPolicy> {
        (!self.card_permitted).then_some(CardPolicy::Never)
    }

    pub(super) fn retry(&self, now: u64, open_card: bool) -> Retry {
        let expired = !open_card
            && unused_hold_expired(
                self.outstanding.as_deref(),
                self.return_expires_at_ms,
                self.return_needed,
                now,
            );
        if self.return_needed {
            if expired {
                Retry::ExpiredReturn
            } else {
                Retry::Return
            }
        } else if self.closed {
            Retry::Resume
        } else if self.finished_refused {
            match &self.wider_refused {
                Some(wider) if !open_card && wider.limit.resets_at_ms <= now => Retry::Resume,
                None if !self.is_final() && !open_card => Retry::Recheck,
                _ => Retry::Finished,
            }
        } else if expired || self.outstanding.is_none() {
            Retry::Resume
        } else {
            Retry::Repeat
        }
    }

    pub(super) fn prepare_retry(&mut self, now: u64, open_card: bool) {
        match self.retry(now, open_card) {
            Retry::Recheck => {
                self.resume(now);
                self.clear_own_limits();
                self.force_save = true;
            }
            Retry::Resume => self.resume(now),
            _ => {}
        }
    }

    fn clear_own_limits(&mut self) {
        self.own_limits.clear();
        self.first_refused = None;
        self.last_refused = None;
        self.expired_when_loaded = false;
    }

    fn resume(&mut self, now: u64) {
        self.outstanding = None;
        self.final_key = None;
        self.retry_final = None;
        self.repeating = false;
        self.closed = false;
        self.return_needed = false;
        self.return_expires_at_ms = None;
        self.memory_return = None;
        self.finished_refused = false;
        self.wider_refused = self
            .wider_refused
            .take()
            .filter(|wider| wider.limit.resets_at_ms > now);
        self.trim_own_limits(now, None);
        self.expired_when_loaded = false;
    }

    fn trim_own_limits(&mut self, now: u64, keep: Option<&str>) {
        self.own_limits
            .retain(|key, reset| *reset > now || Some(key.as_str()) == keep);
        if self
            .first_refused
            .as_ref()
            .is_some_and(|first| !self.own_limits.contains_key(&first.credential_id))
        {
            self.first_refused = self
                .last_refused
                .clone()
                .filter(|last| self.own_limits.contains_key(&last.credential_id));
        }
    }

    pub(super) fn resumed(mut self, now: u64) -> Self {
        self.resume(now);
        self
    }

    pub(super) fn endpoint_matches(&self, endpoint: &super::transport::Endpoint) -> bool {
        self.issuer == endpoint.module() && (!self.strict || endpoint.accepts_strict_placement())
    }

    pub(super) fn placement_run_form(&self) -> Option<Option<cortexkit_role_budget::PlacementRun>> {
        self.placement_run.clone()
    }

    pub(super) fn refused(
        &mut self,
        credential: &str,
        limit: LimitRefusal<'_>,
    ) -> RouteStateResult<bool> {
        let (limit, own) = match limit {
            LimitRefusal::Own(limit) => (limit, true),
            LimitRefusal::Wider(limit) => (limit, false),
        };
        let detail = serde_json::to_value(limit)
            .and_then(serde_json::from_value)
            .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
        let refused = KeySearchRefusal {
            credential_id: credential.to_owned(),
            limit: detail,
        };
        if own {
            self.own_limits
                .insert(credential.to_owned(), limit.resets_at_ms);
            self.first_refused.get_or_insert_with(|| refused.clone());
            self.last_refused = Some(refused);
        } else {
            self.wider_refused = Some(refused);
        }
        Ok(own)
    }

    /// There is no other key to ask, or the owner refused a wider limit.
    pub(super) fn finish<R: AllocationReply>(
        &self,
        caller: &Caller,
        allocation: Option<&Allocation>,
    ) -> R {
        R::refused(self.finish_reason(caller, allocation))
    }

    pub(super) fn finish_reason(
        &self,
        caller: &Caller,
        allocation: Option<&Allocation>,
    ) -> Refusal {
        let expired = self.has_expired_limit();
        if self.is_linked() && self.wider_refused.is_none() && !expired {
            return no_other_key(exhausted(allocation));
        }
        let refused = self
            .wider_refused
            .as_ref()
            .or_else(|| self.retry_final.as_ref().and(self.first_refused.as_ref()))
            .or_else(|| {
                (self.finished_refused && self.is_final())
                    .then_some(self.last_refused.as_ref())
                    .flatten()
            })
            .or_else(|| expired.then_some(self.last_refused.as_ref()).flatten())
            .or(self.first_refused.as_ref());
        let Some(limit) = refused.and_then(|refused| {
            let mut value = serde_json::to_value(&refused.limit).ok()?;
            // The store represents absent optional limits with nulls. The
            // spending contract represents them by omitting those fields.
            value.as_object_mut()?.retain(|_, field| !field.is_null());
            serde_json::from_value(value).ok()
        }) else {
            return unavailable(caller);
        };
        let mut refusal = super::refusal(&SpendLimitReached::new(limit), caller);
        if !self.is_linked()
            && self.wider_refused.is_none()
            && !expired
            && allocation.is_some_and(|allocation| allocation.exhausted.load(Ordering::Relaxed))
            && caller.reads_spend_keys_exhausted
        {
            refusal.detail.insert("keys_exhausted".into(), true.into());
        }
        refusal
    }

    pub(super) fn has_expired_limit(&self) -> bool {
        self.expired_when_loaded
            || self
                .own_limits
                .values()
                .any(|reset| *reset <= crate::now_ms())
    }

    pub(super) fn final_question(&self, card: Option<CardPolicy>) -> Option<Self> {
        if self.is_final() || self.rechecking_final() || !self.card_permitted || card.is_some() {
            return None;
        }
        let target = self
            .wider_refused
            .as_ref()
            .or(self.first_refused.as_ref())?;
        let mut next = self.clone().next();
        next.final_key = Some(target.credential_id.clone());
        Some(next)
    }

    pub(super) fn is_final(&self) -> bool {
        self.final_key.is_some()
    }

    pub(super) fn rechecking_final(&self) -> bool {
        self.retry_final.is_some()
    }

    pub(super) fn after_own_refusal(mut self) -> Self {
        if self.rechecking_final() {
            self.final_key = None;
        }
        self.next()
    }

    pub(super) fn only(&self) -> Option<&str> {
        self.repeated_question()
            .map(|question| question.body.credential_id.as_str())
            .or(self.final_key.as_deref())
            .or_else(|| {
                self.wider_refused
                    .as_ref()
                    .map(|wider| wider.credential_id.as_str())
            })
    }

    pub(super) fn repeated_question(&self) -> Option<&KeySearchQuestion> {
        self.outstanding.as_deref().filter(|_| self.repeating)
    }

    pub(super) fn stamp_question(
        &self,
        mut question: KeySearchQuestion,
        now: u64,
    ) -> Result<KeySearchQuestion, &'static str> {
        if self
            .placement_run
            .as_ref()
            .is_some_and(|run| *run != placement_run(&question))
        {
            return Err("key_search_placement_run_changed");
        }
        if let Some(sent) = self.repeated_question() {
            if sent.body != question.body {
                return Err("key_search_question_changed");
            }
            // A repeat may recover an allowance for the original quote, not
            // today's catalog rates or usual output count.
            question = sent.clone();
        }
        question.sent_at_ms = now;
        Ok(question)
    }

    pub(super) fn has_open_question(&self) -> bool {
        self.repeated_question().is_some() && !self.finished_refused && !self.closed
    }

    pub(super) fn is_finished_refused(&self) -> bool {
        self.finished_refused
    }

    pub(super) fn final_exhausted<R: AllocationReply>(
        &self,
        verdict: Option<&Verdict>,
        proposal: &Proposal,
        settings: &super::RequestSettings,
        allocate: &impl Fn(&super::RequestSettings, Pass) -> R,
    ) -> bool {
        let Some(limit @ LimitRefusal::Own(_)) = limit_refusal(verdict, &proposal.credential_id)
        else {
            return false;
        };
        let mut proof = self.clone();
        if proof.refused(&proposal.credential_id, limit).is_err() {
            return false;
        }
        let allocation = proof.allocation(None, Some(&proposal.credential_id));
        let _ = allocate(
            settings,
            Pass::key_search_probe().with_search(Arc::new(allocation.clone())),
        );
        allocation.exhausted.load(Ordering::Relaxed)
    }

    pub(super) fn finish_legacy<R: AllocationReply>(
        &self,
        caller: &Caller,
        proposal: &Proposal,
        settings: &super::RequestSettings,
        allocate: &impl Fn(&super::RequestSettings, Pass) -> R,
    ) -> R {
        // A Tracker without strict placement gets one question. This probe
        // checks whether every matching key is listed or at its own limit;
        // it cannot send another question or reserve a key.
        let allocation = self.allocation(None, Some(&proposal.credential_id));
        let _ = allocate(
            settings,
            Pass::key_search_probe().with_search(Arc::new(allocation.clone())),
        );
        self.finish(caller, Some(&allocation))
    }

    pub(super) fn after_refusal(&self) -> bool {
        self.first_refused.is_some()
            || self.wider_refused.is_some()
            || self.rechecking_final()
            || (!self.card_permitted && (self.force_save || self.revision.is_some()))
    }

    pub(super) fn next(mut self) -> Self {
        if let Some(sent) = self
            .repeated_question()
            .filter(|_| !self.rechecking_final())
        {
            let asked_key = sent.body.credential_id.clone();
            self.trim_own_limits(crate::now_ms(), Some(&asked_key));
        }
        self.repeating = false;
        self
    }

    fn change(&self, outstanding: KeySearchQuestion) -> Option<KeySearchChange> {
        Some(match self.revision {
            Some(expected) => KeySearchChange::Advance {
                expected,
                own_limits: self.own_limits.clone(),
                first_refused: self.first_refused.clone(),
                wider_refused: self.wider_refused.clone(),
                outstanding,
                retry_final: self.retry_final.as_deref().cloned().map(Box::new),
            },
            None if self.force_save || self.is_linked() => {
                KeySearchChange::Create(Box::new(self.record(outstanding)))
            }
            None if self.first_refused.is_some() && !self.is_final() => {
                KeySearchChange::Create(Box::new(self.record(outstanding)))
            }
            None => return None,
        })
    }

    fn finish_refused(&mut self) -> Option<KeySearchChange> {
        self.outstanding.as_ref()?;
        if self.finished_refused {
            return None;
        }
        self.finished_refused = true;
        if let Some(question) = self.retry_final.take() {
            if self.wider_refused.is_none() {
                self.final_key = Some(question.body.credential_id.clone());
                self.outstanding = Some(question);
                self.last_refused.clone_from(&self.first_refused);
            }
        }
        Some(KeySearchChange::FinishRefused {
            expected: self.revision?,
            own_limits: self.own_limits.clone(),
            first_refused: self.first_refused.clone(),
            wider_refused: self.wider_refused.clone(),
            last_refused: self.last_refused.clone(),
        })
    }

    fn record(&self, outstanding: KeySearchQuestion) -> KeySearchRecord {
        KeySearchRecord {
            request_fingerprint: self.fingerprint.clone(),
            card_permitted: self.card_permitted,
            stated_card_never: self.stated_card_never,
            own_limits: self.own_limits.clone(),
            first_refused: self.first_refused.clone(),
            wider_refused: self.wider_refused.clone(),
            last_refused: None,
            return_expires_at_ms: None,
            issuer: self.issuer.clone(),
            chosen_tier: self.chosen_tier.clone(),
            source: self.source.clone(),
            outstanding,
            retry_final: self.retry_final.as_deref().cloned().map(Box::new),
            outcome: KeySearchOutcome::Outstanding,
        }
    }

    fn pending_change(&self, approval: ApprovalIssuer) -> Option<KeySearchChange> {
        let question = self.outstanding.as_deref()?.clone();
        if !self.is_final() {
            return None;
        }
        Some(match self.revision {
            Some(expected) => KeySearchChange::SavePending { expected, approval },
            None => KeySearchChange::CreatePending {
                record: Box::new(self.record(question)),
                approval,
            },
        })
    }
}

impl Pass {
    pub(crate) fn key_search_probe() -> Self {
        Self {
            search: None,
            decision_id: crate::account_selection::new_id("acd"),
            phase: Arc::new(Phase::Propose {
                output: Arc::default(),
                admission_body: Arc::default(),
                standing: None,
                paid_credits: Arc::default(),
                credit_at_ms: crate::now_ms(),
                run: Arc::default(),
                inheritance: None,
                changed_owner: None,
                plans_only: false,
                probe: true,
                key_search_probe: true,
                needs_live_terms: true,
                choice_probe: false,
                choice_inputs: None,
                approval_retry: None,
            }),
        }
    }

    pub(super) fn with_search(mut self, search: Arc<Allocation>) -> Self {
        if let Phase::Propose {
            probe,
            key_search_probe,
            needs_live_terms,
            ..
        } = Arc::make_mut(&mut self.phase)
        {
            *probe = !search.is_free_commit();
            *key_search_probe = !search.is_free_commit();
            *needs_live_terms = true;
        }
        self.search = Some(search);
        self
    }

    pub(crate) fn search_allocation(&self) -> Option<&Allocation> {
        self.search.as_deref()
    }

    pub(crate) fn is_key_search_probe(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Propose {
                key_search_probe: true,
                ..
            }
        )
    }
}

pub(in crate::routing_v1) fn unavailable(caller: &Caller) -> Refusal {
    unavailable_with_causes(caller, None)
}

pub(super) fn unavailable_with_causes(
    caller: &Caller,
    causes: Option<&serde_json::Value>,
) -> Refusal {
    if caller.spend_check_wait && caller.account_final_on_resume {
        super::spend_check_unavailable(caller, causes)
    } else {
        Refusal::new(
            RefusalCode::AccountSelectionUnavailable,
            "Routing could not check the spending limit. Retry the same account request.",
        )
    }
}

pub(super) fn cannot_grant() -> Refusal {
    super::Change::Login.into()
}

/// Treat an allocator refusal as the end of a search only after matching the
/// request body to the one that began the search.
pub(super) fn matched(allocation: &Allocation) -> bool {
    allocation.matched_body.load(Ordering::Relaxed) && allocation.stop.is_none()
}

pub(super) fn closed_matches(allocation: &Allocation) -> bool {
    allocation.matched_body.load(Ordering::Relaxed)
        && allocation
            .stop
            .as_ref()
            .is_some_and(|stop| stop.code == RefusalCode::AccountSelectionUnavailable)
}

impl Budget {
    pub(super) fn linked_progress(
        &self,
        proposal: &Proposal,
        allocation: Option<&Allocation>,
        caller: &Caller,
        connected: bool,
        stated_card_never: bool,
    ) -> Option<Progress> {
        if !connected || !proposal.requires_verdict {
            return None;
        }
        let endpoint = self.1.verdict_endpoint(caller.spend_check_wait).0.ok()?;
        Progress::linked_first(
            proposal,
            &endpoint,
            allocation?.source()?.clone(),
            stated_card_never,
        )
    }

    pub(in crate::routing_v1) fn for_linked(
        credentials: &crate::SharedBrocaCredentials,
    ) -> Option<(Self, bool)> {
        let credentials = credentials.lock().ok()?;
        Some((
            credentials.spending_tracker.clone(),
            credentials.connection_file_path.is_some(),
        ))
    }

    pub(super) async fn save_search_card(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        progress: &Mutex<Progress>,
        pending: &super::approvals::PendingSave,
    ) -> RouteStateResult<bool> {
        let approval = pending.issuer_row();
        let change = progress.lock().unwrap().pending_change(approval.clone());
        let Some(change) = change else {
            return self.save_card(store, turn, pending).await;
        };
        if let KeySearchChange::SavePending { expected, .. } = change {
            if crate::account_state::published_spending_records(store).is_some_and(|records| {
                pending.repeats_saved_limit(&records)
                    && matches!(records.key_search(original), Some(KeySearchLoad::OutstandingOrClosed(entry))
                        if entry.revision == expected
                            && entry.record.outcome == KeySearchOutcome::Outstanding
                            && entry.record.issuer == approval.key.issuer
                            && entry.record.outstanding.body.card.is_none()
                            && approval.spending_request_id.as_ref() == Some(&entry.record.outstanding.body.request_id))
            }) && !crate::account_state::published_card_resolution(store, &(&approval.key).into()) {
                return Ok(true);
            }
        }
        let card = pending.clone();
        queue_write(
            store,
            turn,
            original.clone(),
            change,
            crate::now_ms() as i64,
            move |result| {
                if matches!(result, Ok(KeySearchWrite::Saved(_))) {
                    card.search_committed();
                }
            },
        )
        .await?;
        Ok(!crate::account_state::published_card_resolution(
            store,
            &(&pending.issuer_row().key).into(),
        ))
    }

    pub(super) fn remembered_search(&self, original: &Key) -> Option<Progress> {
        let mut progress = self
            .0
            .lock()
            .unwrap()
            .search_questions
            .get(original)?
            .progress
            .clone();
        progress.repeating = true;
        progress.expired_when_loaded = progress.has_expired_limit();
        Some(progress)
    }

    pub(super) fn remember_search(
        &self,
        original: &Key,
        progress: &Progress,
        echo: Option<super::choice_attempt::Echo<'_>>,
    ) {
        let mut state = self.0.lock().unwrap();
        if progress.revision.is_some() {
            state.search_questions.remove(original);
            return;
        }
        if state.search_questions.len() >= super::MAX_REFUSED {
            if let Some(oldest) = state
                .search_questions
                .iter()
                .min_by_key(|(_, entry)| entry.at)
                .map(|(key, _)| key.clone())
            {
                state.search_questions.remove(&oldest);
            }
        }
        state.search_questions.insert(
            original.clone(),
            RememberedQuestion {
                progress: progress.clone(),
                choice: echo.map(|echo| echo.choice.clone()),
                at: crate::now_ms(),
            },
        );
    }

    pub(super) fn forget_search(&self, original: &Key) {
        let mut state = self.0.lock().unwrap();
        state.search_questions.remove(original);
        state.search_choices.remove(original);
    }

    pub(super) async fn finish_refused_search(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        mut progress: Progress,
        echo: Option<super::choice_attempt::Echo<'_>>,
    ) -> RouteStateResult<()> {
        if let Some(change) = progress.finish_refused() {
            write(
                store,
                turn,
                original.clone(),
                change,
                crate::now_ms() as i64,
            )
            .await?;
        } else if progress.finished_refused {
            self.remember_search(original, &progress, echo);
        }
        Ok(())
    }

    pub(super) async fn cancel_key_search(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
    ) {
        // A pending reply can have arrived even when its writer command failed.
        // Don't discard its question until withdrawal or resolution is confirmed.
        if self
            .0
            .lock()
            .unwrap()
            .approvals
            .blocks(original, None, None)
        {
            return;
        }
        self.forget_search(original);
        let Some(records) = crate::account_state::published_spending_records(store) else {
            return;
        };
        let Some(KeySearchLoad::OutstandingOrClosed(entry)) = records.key_search(original) else {
            return;
        };
        if records.approvals().values().any(|row| {
            !row.resolved && row.key.principal == original.0 && row.key.admission_id == original.1
        }) {
            return;
        }
        let _ = write(
            store,
            turn,
            original.clone(),
            KeySearchChange::Delete {
                expected: entry.revision,
            },
            crate::now_ms() as i64,
        )
        .await;
    }

    pub(super) fn matches_search_choice(
        &self,
        original: &Key,
        progress: &Progress,
        echo: Option<super::choice_attempt::Echo<'_>>,
    ) -> bool {
        let state = self.0.lock().unwrap();
        if progress.revision.is_none() {
            return state
                .search_questions
                .get(original)
                .is_none_or(|remembered| {
                    remembered.choice.as_ref() == echo.map(|echo| echo.choice)
                });
        }
        if let Some(waiting) = state
            .search_choices
            .get(original)
            .filter(|waiting| Some(waiting.revision) == progress.revision)
        {
            return echo.is_some_and(|echo| echo.choice == &waiting.choice);
        }
        !progress
            .outstanding
            .as_ref()
            .is_some_and(|question| question.carried_choice)
            || echo.is_some()
    }

    pub(super) fn keep_search_choice(
        &self,
        original: &Key,
        progress: &Progress,
        refusal: &Refusal,
    ) {
        let Some(choice) = refusal
            .detail
            .get("choice")
            .and_then(serde_json::Value::as_str)
            .and_then(|choice| cortexkit_role_routing::errors::SpendingChoice::new(choice).ok())
        else {
            return;
        };
        self.keep_search_token(original, progress, choice);
    }

    pub(super) fn keep_search_token(
        &self,
        original: &Key,
        progress: &Progress,
        choice: cortexkit_role_routing::errors::SpendingChoice,
    ) {
        let Some(revision) = progress.revision else {
            return;
        };
        let mut state = self.0.lock().unwrap();
        if state.search_choices.len() >= super::MAX_REFUSED {
            let oldest = state
                .search_choices
                .iter()
                .min_by_key(|(_, waiting)| waiting.at)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                state.search_choices.remove(&oldest);
            }
        }
        state.search_choices.insert(
            original.clone(),
            WaitingChoice {
                revision,
                choice,
                at: crate::now_ms(),
            },
        );
    }

    pub(super) fn clear_search_choice(&self, original: &Key) {
        self.0.lock().unwrap().search_choices.remove(original);
    }

    pub(super) async fn return_closed_search(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        previous: Option<super::transport::Endpoint>,
    ) -> RouteStateResult<bool> {
        let now = crate::now_ms();
        let open_card = self.approval_blocks(store, original, None, None);
        if let Some(progress) = self.remembered_search(original) {
            if let Some(hold) = &progress.memory_return {
                let returned = progress.retry(now, open_card) == Retry::ExpiredReturn
                    || self
                        .return_excluded_search_hold(hold.owner(), &hold.hold_id, previous)
                        .await;
                if returned {
                    self.forget_search(original);
                }
                return Ok(returned);
            }
        }
        let Some(records) = crate::account_state::published_spending_records(store) else {
            return Ok(false);
        };
        let Some(KeySearchLoad::OutstandingOrClosed(entry)) = records.key_search(original) else {
            return Ok(false);
        };
        if entry.record.outcome
            == (KeySearchOutcome::AccountSelectionUnavailable {
                excluded_hold_id: None,
            })
        {
            return Ok(true);
        }
        let progress = Progress::loaded(entry.clone(), now);
        if progress.retry(now, open_card) != Retry::ExpiredReturn {
            let Some(row) = records.key_search_return(original) else {
                return Ok(false);
            };
            if !self
                .return_excluded_search_hold(&row.issuer, &row.hold_id, previous)
                .await
            {
                return Ok(false);
            }
        }
        // A release can be acknowledged or become unnecessary at expiry.
        // Record either result before asking on new terms.
        write(
            store,
            turn,
            original.clone(),
            KeySearchChange::ConfirmReturn {
                expected: entry.revision,
            },
            crate::now_ms() as i64,
        )
        .await?;
        Ok(true)
    }

    pub(super) fn remember_search_return(&self, original: &Key, hold: super::BudgetHold) {
        if let Some(entry) = self.0.lock().unwrap().search_questions.get_mut(original) {
            entry.progress.closed = true;
            entry.progress.return_needed = true;
            entry.progress.return_expires_at_ms =
                Some(hold.expires_at_ms).filter(|expiry| *expiry != 0);
            entry.progress.memory_return = Some(hold);
        }
    }
}

pub(super) struct RememberedQuestion {
    progress: Progress,
    choice: Option<cortexkit_role_routing::errors::SpendingChoice>,
    at: u64,
}

impl std::fmt::Debug for RememberedQuestion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RememberedQuestion").finish_non_exhaustive()
    }
}

pub(super) struct WaitingChoice {
    revision: SearchRevision,
    choice: cortexkit_role_routing::errors::SpendingChoice,
    at: u64,
}

impl std::fmt::Debug for WaitingChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaitingChoice").finish_non_exhaustive()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn save_send(
    budget: &Budget,
    progress: &Mutex<Progress>,
    store: &SqliteRouteStateStore,
    turn: &Arc<OwnedMutexGuard<()>>,
    original: &Key,
    endpoint: &super::transport::Endpoint,
    ask: &VerdictAsk,
    carried_choice: bool,
    pricing: QuoteTerms,
) -> Result<(), &'static str> {
    let question =
        capture(ask, carried_choice, pricing).map_err(|_| "unrecordable_key_search_question")?;
    let (question, change) = {
        let mut progress = progress.lock().unwrap();
        if !progress.endpoint_matches(endpoint) {
            return Err("key_search_issuer_changed");
        }
        let now = crate::now_ms();
        let question = progress.stamp_question(question, now)?;
        if progress.finished_refused && progress.is_final() && progress.wider_refused.is_none() {
            // Limits can be raised without notice. Once the final question is
            // sent again, only refusals in this sweep can exclude other keys.
            progress.clear_own_limits();
            progress.retry_final = Some(Arc::new(question.clone()));
        }
        if let Some(saved) =
            unchanged_open_question(budget, store, original, &progress, &question, now)
        {
            (saved, None)
        } else {
            let change = progress.change(question.clone());
            (question, change)
        }
    };
    let Some(change) = change else {
        let mut progress = progress.lock().unwrap();
        progress
            .placement_run
            .get_or_insert_with(|| placement_run(&question));
        progress.outstanding = Some(Arc::new(question));
        progress.finished_refused = false;
        return Ok(());
    };
    let Ok(KeySearchWrite::Saved(revision)) = write(
        store,
        turn,
        original.clone(),
        change,
        crate::now_ms() as i64,
    )
    .await
    else {
        return Err("key_search_write_failed");
    };
    let mut progress = progress.lock().unwrap();
    progress.revision = Some(revision);
    progress.finished_refused = false;
    progress
        .placement_run
        .get_or_insert_with(|| placement_run(&question));
    progress.outstanding = Some(Arc::new(question));
    Ok(())
}

fn unchanged_open_question(
    budget: &Budget,
    store: &SqliteRouteStateStore,
    original: &Key,
    progress: &Progress,
    question: &KeySearchQuestion,
    now: u64,
) -> Option<KeySearchQuestion> {
    if !progress.has_open_question() || !progress.is_final() {
        return None;
    }
    let records = crate::account_state::published_spending_records(store)?;
    let KeySearchLoad::OutstandingOrClosed(entry) = records.key_search(original)? else {
        return None;
    };
    let saved = &entry.record.outstanding;
    if progress.revision != Some(entry.revision)
        || now.checked_sub(saved.sent_at_ms)? >= OPEN_CARD_REFRESH_MS
    {
        return None;
    }
    // An unanswered question needs its exact last-send time to expire safely.
    // An open card is exempt from that expiry and from pruning, but only once
    // its approval and this exact search state have both reached the store.
    let state = budget.0.lock().unwrap();
    if !records.approvals_for_work(original, None).any(|row| {
        !row.resolved
            && row.key.issuer == progress.issuer
            && row.spending_request_id.as_ref() == Some(&question.body.request_id)
            && state.approvals.knows_search_limit(row)
    }) {
        return None;
    }
    let mut repeated = question.clone();
    repeated.sent_at_ms = saved.sent_at_ms;
    (progress.record(repeated.clone()) == *entry.record).then_some(repeated)
}

fn placement_run(question: &KeySearchQuestion) -> Option<cortexkit_role_budget::PlacementRun> {
    let run = question.body.run.as_ref()?;
    Some(cortexkit_role_budget::PlacementRun::new(
        &run.runner,
        &run.run_id,
    ))
}

#[allow(dead_code)]
#[derive(Debug)]
pub(super) enum LimitRefusal<'a> {
    Own(&'a SpendLimit),
    Wider(&'a SpendLimit),
}

/// Only a decoded refusal about spending, not an outage or an approval, can
/// choose the next question. The ID is the credential in the question sent.
#[allow(dead_code)]
pub(super) fn limit_refusal<'a>(
    verdict: Option<&'a Verdict>,
    credential_id: &str,
) -> Option<LimitRefusal<'a>> {
    let Some(Verdict::Refuse { limit }) = verdict else {
        return None;
    };
    if !matches!(limit.reason, None | Some(RefuseReason::LimitReached)) {
        return None;
    }
    Some(
        if limit.scope == Scope::SignIn && limit.id.as_deref() == Some(credential_id) {
            LimitRefusal::Own(limit)
        } else {
            LimitRefusal::Wider(limit)
        },
    )
}

#[derive(Clone, Copy, Default)]
pub(super) struct QuoteTerms {
    pub(super) unit_rates: Option<super::estimate::TokenRates>,
    pub(super) first_step_nanos: Option<u64>,
    pub(super) output_tokens: Option<f64>,
}

/// Capture the transport's final priced or unpriced body, not the proposal
/// used to build it. The opaque token supplied to resume a spending wait is
/// carried separately; only its presence belongs in the search record.
#[allow(dead_code)]
pub(super) fn capture(
    ask: &VerdictAsk,
    carried_choice: bool,
    pricing: QuoteTerms,
) -> RouteStateResult<KeySearchQuestion> {
    let asked_rate_bits = match ask {
        VerdictAsk::Priced(body) if body.est_covers == Some(super::EstCovers::Run) => pricing
            .unit_rates
            .map(|rates| [rates.input.to_bits(), rates.output.to_bits()]),
        _ => None,
    };
    let first_step_nanos = pricing.first_step_nanos.filter(|nanos| {
        matches!(ask, VerdictAsk::Priced(body) if body.est_covers.is_none() && body.est_cost_nanos == *nanos)
    });
    let body = match ask {
        VerdictAsk::Priced(body) => serde_json::to_value(body),
        VerdictAsk::Unpriced(body) => serde_json::to_value(body),
        _ => {
            return Err(RouteStateStoreError::other(
                "unsupported spending question form",
            ))
        }
    }
    .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
    let body: striatum_store::KeySearchQuestionBody = serde_json::from_value(body)
        .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
    let asked_output_bits = pricing
        .output_tokens
        .filter(|_| body.est_covers.is_none())
        .map(f64::to_bits);
    Ok(KeySearchQuestion {
        body,
        carried_choice,
        sent_at_ms: 0,
        asked_rate_bits,
        first_step_nanos,
        asked_output_bits,
    })
}

#[allow(dead_code)]
pub(super) fn restore(question: &KeySearchQuestion) -> RouteStateResult<VerdictAsk> {
    let params = serde_json::to_value(&question.body)
        .map_err(|error| RouteStateStoreError::other(error.to_string()))?;
    decode_verdict_ask(&params).map_err(|error| RouteStateStoreError::other(error.to_string()))
}

#[allow(dead_code)]
pub(super) fn read(
    store: &SqliteRouteStateStore,
    key: &SpendingRunKey,
) -> Result<Option<KeySearchEntry>, AdmissionError> {
    let records = crate::account_state::published_spending_records(store)
        .ok_or_else(|| RouteStateStoreError::other("account writer is not initialized"))?;
    match records.key_search(key) {
        Some(KeySearchLoad::OutstandingOrClosed(entry)) => Ok(Some(entry.clone())),
        Some(KeySearchLoad::Unreadable) => {
            Err(AdmissionError::Refusal(Refusal::account_unservable(
                AccountUnservableReason::StoredStateInvalid,
                vec![],
                vec![],
            )))
        }
        None => Ok(None),
    }
}

/// Do not send a question until its write has committed. Even if the task
/// waiting on the writer is cancelled, the writer keeps the admission turn.
#[allow(dead_code)]
pub(super) async fn write(
    store: &SqliteRouteStateStore,
    turn: &Arc<OwnedMutexGuard<()>>,
    key: SpendingRunKey,
    change: KeySearchChange,
    now_ms: i64,
) -> RouteStateResult<KeySearchWrite> {
    queue_write(store, turn, key, change, now_ms, |_| {}).await
}

async fn queue_write(
    store: &SqliteRouteStateStore,
    turn: &Arc<OwnedMutexGuard<()>>,
    key: SpendingRunKey,
    change: KeySearchChange,
    now_ms: i64,
    after: impl FnOnce(&RouteStateResult<KeySearchWrite>) + Send + 'static,
) -> RouteStateResult<KeySearchWrite> {
    let allocator_key = if change.creates_search() {
        let (principal, admission_id) = super::super::accounts::allocator_admission_identity(
            &key.0, &key.1,
        )
        .ok_or_else(|| RouteStateStoreError::other("invalid spending key search identity"))?;
        Some((principal.into_owned(), admission_id.into_owned()))
    } else {
        None
    };
    record_writer::queue(
        store,
        AccountCommandKind::Admit,
        turn,
        move |tx| tx.write_key_search(&key, allocator_key.as_ref(), &change, now_ms),
        after,
    )?
    .await
    .map_err(|error| RouteStateStoreError::other(error.to_string()))?
}
